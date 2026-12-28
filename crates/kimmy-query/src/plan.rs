//! Rule-based index selection.
//!
//! No cost model. Extract the equality and range predicates the filter imposes,
//! find the index whose leading fields those predicates cover best, and turn
//! that into a key range. If nothing covers anything, fall back to a collection
//! scan.
//!
//! # The safety rule
//!
//! An index answers **"which documents might match"**. Only the filter decides
//! membership, so the caller must re-apply the full filter to every candidate.
//!
//! It follows that a computed range may be **too wide but never too narrow**. A
//! wide range costs time; a narrow one silently drops matching documents. Every
//! decision below resolves that way — unusable operators are ignored rather
//! than guessed at, and anything uncertain widens the range.

use std::cmp::Ordering;
use std::collections::HashMap;

use bson::Bson;
use kimmy_core::key_ranges::KeyRanges;
use kimmy_core::{IndexMeta, PartialOp, canonical_cmp, keyenc, matching, same_type_group};

use crate::filter::{Condition, Filter};

/// How an index scan delivers a query's sort order without an in-memory sort.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct IndexSortOrder {
    /// Walk encoded index keys in reverse (`true`) or forward (`false`).
    pub reverse: bool,
    /// Break ties on identical index keys by `_id` descending (`true`) or
    /// `_id` ascending (`false`).
    pub tie_descending: bool,
}

/// A chosen access path.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct IndexPlan {
    pub index_id: u32,
    pub index_name: String,
    /// Inclusive `(lower, upper)` bounds on the encoded index key.
    ///
    /// One entry for a contiguous range — an equality prefix, with or without
    /// a range on the next field. Several for `$in`, which becomes a **union
    /// of equality probes**: one entry per distinct value, in key order. The
    /// executor scans each and unions the candidates, deduplicating by
    /// document key — one document can appear under several probes when an
    /// array holds two of the listed values. The probes all begin with the
    /// equalities before the `$in`, which are held once (ADR-320).
    pub ranges: KeyRanges,
    /// How many index fields the filter constrained. Reported by `explain`.
    pub fields_used: usize,
    /// Whether both ends of a range were intersected into the bounds.
    ///
    /// Intersecting is only sound while no document contributes several keys —
    /// which the planner concluded from a metadata read that is stale by the
    /// time anything scans. A plan carrying `true` must go through
    /// `index_candidates_unless_multikey`, which re-checks the flag in the
    /// same snapshot as the scan, rather than the plain candidate scan.
    ///
    /// Always `false` for a `$in` union: equality probes select exact keys,
    /// which is sound on a multikey index — nothing is intersected.
    pub both_bounds: bool,
    /// Whether every range pins a **complete** index key: an equality on each
    /// of the index's fields, or a `$in` on its last field behind equalities
    /// on the rest.
    ///
    /// Index entries sort by `(key, document key)`, so the entries under one
    /// complete key are already in document-key order and hold each document
    /// at most once. An exact plan's candidates can therefore be streamed in
    /// `_id` order straight off the index — one probe as one run, several as
    /// a merge — where an inexact range (a prefix of a compound index, or any
    /// `$gt`/`$lt`) spans many keys whose document keys interleave, and has to
    /// be put in order by the executor.
    pub exact: bool,
    /// Set by [`choose_for_sort`] when this index can deliver the query's
    /// requested sort order directly, including its `_id` tie-break, so the
    /// executor can stream matches and stop after `skip + limit`.
    ///
    /// Only set when the planner saw `!index.multikey`; the storage scan
    /// re-checks both `multikey` and absence of unkeyed documents in the same
    /// read snapshot and returns `None` to fall back to in-memory sorting if
    /// either changed concurrently.
    pub sort_order: Option<IndexSortOrder>,
}

/// Greater than the first byte of any encoded component.
///
/// Type tags occupy `0x01..=0xF0`, and a descending component inverts them into
/// `0x0F..=0xFE`, so `0xFF` exceeds every possible continuation. Appending it
/// makes an upper bound cover every key sharing the prefix, including those
/// with further components after it.
const ABOVE_ANY_CONTINUATION: u8 = 0xFF;

/// What the filter constrains one field to.
#[derive(Default, Clone, Debug)]
struct Bounds {
    eq: Option<Bson>,
    /// The tightest lower bound of every `$gt` and `$gte` on the field.
    lower: Option<Bson>,
    /// The tightest upper bound of every `$lt` and `$lte` on the field.
    upper: Option<Bson>,
    /// The values of a `$in`, when one is present.
    in_values: Option<Vec<Bson>>,
}

/// Keep whichever of the held bound and `value` admits less.
///
/// `tighter` is the direction that narrows: `Greater` for a lower bound,
/// `Less` for an upper one. Whether the operator excludes its value does not
/// matter here: the key range is inclusive either way, and the recheck removes
/// a document sitting exactly on an exclusive end, so `$gt: 5` and `$gte: 5`
/// read the same keys and the one already held is kept.
///
/// # Why this is sound across types
///
/// Every matching document satisfies **every** conjunct, so the range each
/// bound yields on its own already holds all of them, and keeping one of the
/// given bounds can never produce a range narrower than that. Which one is
/// kept decides only how wide the range is, never which documents are in it,
/// so bounds of different types need no special case. The comparison is
/// `canonical_cmp`, which `keyenc` encodes byte for byte, so "admits less"
/// here is "admits fewer keys" in the scan: `{$gt: 5}` with `{$gt: "a"}`
/// keeps `"a"`, since strings sort above numbers.
///
/// A further shortcut, concluding that a lower and an upper bound of
/// different types admit nothing, is not taken. It is sound only when the
/// types are compared by the filter's **type groups** (`same_type_group` in
/// `kimmy-core`) and only on an index that has never seen an array, whose plan
/// must still re-check that flag in the scan's snapshot. Keyed on the key
/// order's type **ranks** it is wrong even there: `{$gt: MinKey, $lte: MaxKey}`
/// matches a `MaxKey`. Nor is the group the filter's for `MinKey` and `MaxKey`
/// themselves: as a bound each is ordered against every type, a missing field
/// (keyed as null) included, so `[MinKey..]` and `[..MaxKey]` cover every key.
/// On a multikey index it is wrong either way, since an array can satisfy two
/// groups with two elements. `kimmy-storage/tests/bound_intersection.rs`
/// compares every pair against a scan and fails on the rank-keyed version.
fn tighten(held: &mut Option<Bson>, value: &Bson, tighter: Ordering) {
    let replace = match held {
        None => true,
        Some(bound) => canonical_cmp(value, bound) == tighter,
    };
    if replace {
        *held = Some(value.clone());
    }
}

/// Pick an index for this filter and sort, or `None` to scan.
///
/// Extends [`choose`] for sorted `find`: an index whose leading equality
/// prefix fixes a subset of the sort keys and whose remaining fields match the
/// remaining sort keys in order (all same direction for a forward scan, or all
/// flipped for a reverse scan) carries `sort_order: Some(...)`, allowing the
/// executor to stream candidates in sort order and stop after `skip + limit`.
///
/// # Soundness rules
///
/// - **Multikey indexes are excluded from index-ordered sorts.** An index that
///   has seen an array writes both element keys and the whole-array key, whose
///   B-tree order does not match `shape::compare`'s least/greatest-element
///   order. The storage scan re-checks `multikey` (and that the unkeyed run is
///   empty) in the same snapshot and returns `None` if either changed after
///   planning.
/// - **Partial indexes require filter containment**, even for empty-filter
///   sorts (`usable_partial` rejects them when the filter does not prove their
///   predicate).
/// - **Sort paths reading an array position (`a.0`) are not index-ordered**,
///   preserving the ambiguous-position refusal in `shape::sort_keys`.
/// - **Sort keys after `_id` are not index-ordered.** Unindexed sorting still
///   evaluates post-`_id` sort keys on every document (and refuses parallel
///   arrays with `400`), so dropping keys after `_id` would break index
///   invariance.
/// - **Tie-breaking matches `with_id_tiebreak` exactly.** Every index field
///   after the equality prefix must be covered by the sort (or `_id` must
///   appear immediately after the sort keys in the index), so an uncovered
///   trailing index field never breaks ties ahead of `_id`.
/// - **Selective filter indexes are never traded for an unfiltered sort scan.**
///   Candidates rank by `(fields_used > 0, fields_used, sort_order.is_some(),
///   native_tie_direction)`, preferring single-pass forward/reverse scans over
///   opposite-tie-direction scans when otherwise tied.
pub fn choose_for_sort(
    filter: &Filter,
    sort: &[crate::shape::SortKey],
    indexes: &[IndexMeta],
) -> Option<IndexPlan> {
    if indexes.is_empty() {
        return None;
    }
    if sort.is_empty() {
        return choose(filter, indexes);
    }

    let predicates = extract(filter);
    let proven = containment_predicates(filter);
    let effective_sort = normalize_sort(sort);
    let sort_eligible = effective_sort.is_some() && !sort.iter().any(|k| reads_a_position(&k.path));

    let mut best: Option<IndexPlan> = None;
    for index in indexes {
        if !usable_partial(index, &proven) {
            continue;
        }
        let eq_prefix_len = equality_prefix_len(index, &predicates);
        let sort_order = match effective_sort.as_deref() {
            Some(effective_sort) if sort_eligible && !index.multikey => {
                match_sort_order(index, eq_prefix_len, effective_sort)
            }
            _ => None,
        };
        let plan = match plan_for(index, &predicates) {
            Some(mut plan) => {
                plan.sort_order = sort_order;
                plan
            }
            None if sort_order.is_some() => IndexPlan {
                index_id: index.id,
                index_name: index.name.clone(),
                ranges: vec![(Vec::new(), vec![ABOVE_ANY_CONTINUATION])].into(),
                fields_used: 0,
                both_bounds: false,
                exact: false,
                sort_order,
            },
            None => continue,
        };
        let rank = |p: &IndexPlan| {
            (
                p.fields_used > 0,
                p.fields_used,
                p.sort_order.is_some(),
                p.sort_order.is_some_and(|s| s.reverse == s.tie_descending),
            )
        };
        if best.as_ref().is_none_or(|b| rank(&plan) > rank(b)) {
            best = Some(plan);
        }
    }
    best
}

/// Normalize a sort specification to the total order `find` delivers:
/// append `_id` ascending if `_id` is not present and drop duplicate paths
/// keeping the first. Returns `None` if any sort key appears after `_id`,
/// because unindexed sorting still evaluates post-`_id` keys (and may refuse
/// parallel arrays with `400`).
pub fn normalize_sort(sort: &[crate::shape::SortKey]) -> Option<Vec<(&str, bool)>> {
    let mut out: Vec<(&str, bool)> = Vec::with_capacity(sort.len() + 1);
    let mut has_id = false;
    for key in sort {
        if has_id {
            return None;
        }
        if out.iter().any(|(path, _)| *path == key.path.as_str()) {
            continue;
        }
        out.push((key.path.as_str(), key.descending));
        if key.path == crate::shape::ID_FIELD {
            has_id = true;
        }
    }
    if !has_id {
        out.push((crate::shape::ID_FIELD, false));
    }
    Some(out)
}

/// How many leading fields of `index` have an equality predicate usable by
/// [`plan_for`].
fn equality_prefix_len(index: &IndexMeta, predicates: &HashMap<String, Bounds>) -> usize {
    let mut len = 0;
    for field in &index.fields {
        match predicates.get(&field.path).and_then(|b| b.eq.as_ref()) {
            Some(Bson::Null) if reads_a_position(&field.path) => break,
            Some(_) => len += 1,
            None => break,
        }
    }
    len
}

/// Whether `index` (with its leading `eq_prefix_len` fields pinned by equality
/// predicates) can deliver `effective_sort` in exact order, including `_id`
/// tie-breaking.
fn match_sort_order(
    index: &IndexMeta,
    eq_prefix_len: usize,
    effective_sort: &[(&str, bool)],
) -> Option<IndexSortOrder> {
    let pinned = &index.fields[..eq_prefix_len];
    let remaining_fields = &index.fields[eq_prefix_len..];

    // Strip non-`_id` sort keys pinned constant by the equality prefix.
    let mut lead: Vec<(&str, bool)> = Vec::with_capacity(effective_sort.len());
    let mut id_desc = false;
    for &(path, desc) in effective_sort {
        if path == crate::shape::ID_FIELD {
            id_desc = desc;
            break;
        }
        if pinned.iter().any(|f| f.path == path) {
            continue;
        }
        lead.push((path, desc));
    }

    // Shape A: every remaining index field is covered by `lead`, so ties on
    // the full encoded index key break directly by `_id` (`doc_key`).
    if remaining_fields.len() == lead.len() {
        if lead.is_empty() {
            return Some(IndexSortOrder { reverse: false, tie_descending: id_desc });
        }
        if remaining_fields.iter().zip(&lead).all(|(f, &(p, _))| f.path == p) {
            if remaining_fields.iter().zip(&lead).all(|(f, &(_, d))| f.descending == d) {
                return Some(IndexSortOrder { reverse: false, tie_descending: id_desc });
            }
            if remaining_fields.iter().zip(&lead).all(|(f, &(_, d))| f.descending != d) {
                return Some(IndexSortOrder { reverse: true, tie_descending: id_desc });
            }
        }
        return None;
    }

    // Shape B: the index explicitly carries `_id` immediately after `lead`,
    // making the prefix unique so trailing fields never break ties.
    if remaining_fields.len() > lead.len()
        && remaining_fields[lead.len()].path == crate::shape::ID_FIELD
    {
        let mut with_id = lead;
        with_id.push((crate::shape::ID_FIELD, id_desc));
        let prefix = &remaining_fields[..with_id.len()];
        if prefix.iter().zip(&with_id).all(|(f, &(p, _))| f.path == p) {
            if prefix.iter().zip(&with_id).all(|(f, &(_, d))| f.descending == d) {
                return Some(IndexSortOrder { reverse: false, tie_descending: false });
            }
            if prefix.iter().zip(&with_id).all(|(f, &(_, d))| f.descending != d) {
                return Some(IndexSortOrder { reverse: true, tie_descending: true });
            }
        }
    }

    None
}

/// Pick an index for this filter, or `None` to scan.
pub fn choose(filter: &Filter, indexes: &[IndexMeta]) -> Option<IndexPlan> {
    if indexes.is_empty() {
        return None;
    }
    let predicates = extract(filter);
    if predicates.is_empty() {
        return None;
    }

    // Worked out once, not per index: what the query lets us *prove*, in the
    // partial-filter vocabulary.
    let proven = containment_predicates(filter);

    let mut best: Option<IndexPlan> = None;
    for index in indexes {
        // A partial index holds only some of the collection, so it may answer
        // only a query provably contained by its filter. Unproven means scan:
        // using it anyway would return a subset, which is the silent
        // document loss this whole design is arranged to prevent.
        if !usable_partial(index, &proven) {
            continue;
        }
        if let Some(plan) = plan_for(index, &predicates)
            && best.as_ref().is_none_or(|b| plan.fields_used > b.fields_used)
        {
            best = Some(plan);
        }
    }
    best
}

/// A direct primary-key lookup.
///
/// `_id` is not in the secondary-index candidate set — the documents table
/// *is* the primary key — so before this existed, `find({_id: 5})` scanned the
/// whole collection while `GET /docs/{id}` answered the same question with one
/// read. Any client filtering on `_id` through `find` paid it, including the
/// MCP `find` tool, where an agent has no reason to know a second route is the
/// fast one.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PrimaryKeyPlan {
    /// Encoded document keys to fetch, in key order and deduplicated.
    ///
    /// Key order because the executor skips a `after` prefix by comparison and
    /// relies on candidates arriving sorted, exactly as the index path does.
    pub keys: Vec<Vec<u8>>,
}

/// Resolve a filter that pins `_id` into document keys, or `None` to plan
/// normally.
///
/// # Why every value goes through `DocId`
///
/// A stored document key is `keyenc::encode(DocId::try_from_bson(id).to_bson())`,
/// and that conversion **normalizes**: `Int32(5)` and `Int64(5)` both become
/// `Int64(5)`. Encoding a filter's raw `Bson` instead would build a different
/// key for `{_id: 5}` depending on how the JSON happened to parse, find
/// nothing, and report it as "no such document" — a candidate set that is *too
/// narrow*, which is the one error this module's safety rule forbids. Routing
/// through the same function the write path uses makes probe and stored key
/// agree by construction rather than by argument.
///
/// # Why a rejected value falls back rather than being dropped
///
/// `try_from_bson` refuses types that cannot be a primary key — `Double`, a
/// `Decimal128` NaN or infinity, null. Those are not merely unhelpful: filter
/// equality is **cross-type within the numeric group**, so `{_id: 5.0}` really
/// does match a document stored under `Int64(5)`. Dropping such a value would
/// lose that document silently, so any value this cannot normalize abandons
/// the fast path for the whole filter and lets the collection scan answer it.
///
/// A finite `Decimal128` is an id, normalized as the write path normalizes it
/// (an integral one in `i64` range is that `Int64`, any other is one key per
/// value, whatever its spelling), so it probes the key its document is under.
pub fn choose_primary_key(filter: &Filter) -> Option<PrimaryKeyPlan> {
    let predicates = extract(filter);
    let bounds = predicates.get(crate::shape::ID_FIELD)?;

    // Equality first, as `plan_for` does: a single probe beats a union when
    // both constrain the same field.
    let values: Vec<&Bson> = match (&bounds.eq, &bounds.in_values) {
        (Some(eq), _) => vec![eq],
        (None, Some(values)) => values.iter().collect(),
        (None, None) => return None,
    };
    // An empty `$in` matches nothing, and a plan with no keys would read as a
    // lookup that found nothing rather than as one that was never made. Both
    // answer "no documents", but only the scan says so for a reason a reader
    // can check.
    if values.is_empty() {
        return None;
    }

    let mut keys = Vec::with_capacity(values.len());
    for value in values {
        let id = kimmy_core::DocId::try_from_bson(value).ok()?;
        keys.push(keyenc::encode(&id.to_bson()).ok()?);
    }
    keys.sort();
    keys.dedup();
    Some(PrimaryKeyPlan { keys })
}

/// Whether a partial index may be used for a query proving `proven`.
///
/// `true` for an ordinary index, always. A partial index whose stored filter
/// cannot be parsed is refused rather than trusted — it was validated at
/// creation, so an unparseable one means the metadata is not what this build
/// understands, and guessing is exactly what must not happen here.
fn usable_partial(index: &IndexMeta, proven: &[(String, PartialOp)]) -> bool {
    match index.partial() {
        None => true,
        Some(Ok(filter)) => filter.covered_by(proven),
        Some(Err(_)) => false,
    }
}

/// The predicates a query imposes, expressed in the partial-filter language.
///
/// Only what must hold for **every** matching document, so disjunctions
/// contribute nothing — the same rule [`extract`] follows, for the same reason.
///
/// Two exclusions carry the safety of this whole feature:
///
/// - **`{a: null}` contributes nothing.** It matches an explicit null *and* a
///   missing field, so it cannot prove `a` exists — and a sparse-style index
///   does not hold the documents missing it.
/// - **Any predicate whose operand is null contributes nothing**, for the same
///   reason one step removed: null is where the query language's treatment of
///   absence and the index's stop agreeing.
///
/// Everything else is safe because a comparison matches an absent field only
/// when the bound is `MinKey`, `MaxKey` or (for `$gte` and `$lte`) null, and
/// [`PartialOp::implies`] asks the operator itself whether it holds on a
/// missing field before it takes it to prove the field is there.
fn containment_predicates(filter: &Filter) -> Vec<(String, PartialOp)> {
    let mut out = Vec::new();
    gather_containment(filter, &mut out);
    out
}

fn gather_containment(filter: &Filter, out: &mut Vec<(String, PartialOp)>) {
    match filter {
        Filter::And(branches) => {
            for branch in branches {
                gather_containment(branch, out);
            }
        }
        Filter::Field { path, conditions } => {
            for condition in conditions {
                // A null operand proves nothing about presence.
                let op = match condition {
                    Condition::Exists(true) => Some(PartialOp::Exists),
                    Condition::Eq(Bson::Null) => None,
                    Condition::Eq(v) => Some(PartialOp::Eq(v.clone())),
                    Condition::Gt(Bson::Null)
                    | Condition::Gte(Bson::Null)
                    | Condition::Lt(Bson::Null)
                    | Condition::Lte(Bson::Null) => None,
                    Condition::Gt(v) => Some(PartialOp::Gt(v.clone())),
                    Condition::Gte(v) => Some(PartialOp::Gte(v.clone())),
                    Condition::Lt(v) => Some(PartialOp::Lt(v.clone())),
                    Condition::Lte(v) => Some(PartialOp::Lte(v.clone())),
                    // $ne, $nin, $in, $not, $regex, $size, $all, $elemMatch,
                    // $type, $exists: false — none of them narrow to a shape
                    // the containment check can use, and a guess here is the
                    // failure mode.
                    _ => None,
                };
                if let Some(op) = op {
                    out.push((path.clone(), op));
                }
            }
        }
        // An expression proves nothing the partial-filter vocabulary can state, nor
        // does a schema.
        Filter::Or(_)
        | Filter::Nor(_)
        | Filter::AlwaysTrue
        | Filter::Expr(_)
        | Filter::JsonSchema(_)
        | Filter::SampleRate(_) => {}
    }
}

/// Collect the predicates that must hold for *every* matching document.
///
/// Only conjunctions contribute. A disjunction's branches need not all hold, so
/// narrowing on one of them would drop documents the other branch matches —
/// they are skipped entirely rather than approximated.
fn extract(filter: &Filter) -> HashMap<String, Bounds> {
    let mut out = HashMap::new();
    collect(filter, &mut out);
    out
}

fn collect(filter: &Filter, out: &mut HashMap<String, Bounds>) {
    match filter {
        Filter::And(branches) => {
            for branch in branches {
                collect(branch, out);
            }
        }
        Filter::Field { path, conditions } => {
            let slot = out.entry(path.clone()).or_default();
            for condition in conditions {
                match condition {
                    // `$eq: null` is usable: a missing field is indexed as
                    // null, so its entry exists and will be found.
                    Condition::Eq(v) => {
                        slot.eq.get_or_insert(v.clone());
                    }
                    // Every bound on the path narrows, whichever clause it
                    // came from and in whatever order: the range is their
                    // intersection, the tightest lower and the tightest upper.
                    // Keeping the first one seen instead made the range read
                    // depend on clause order, which parsing rearranges.
                    Condition::Gt(v) | Condition::Gte(v) => {
                        tighten(&mut slot.lower, v, Ordering::Greater);
                    }
                    Condition::Lt(v) | Condition::Lte(v) => {
                        tighten(&mut slot.upper, v, Ordering::Less);
                    }
                    // `$in` is a disjunction of equalities on one field, so —
                    // unlike `$or` — every match still satisfies "the field is
                    // one of these", which a union of point probes can answer.
                    Condition::In(values) => {
                        slot.in_values.get_or_insert_with(|| values.to_vec());
                    }
                    // Everything else — $ne, $nin, $not, $exists, $regex,
                    // $size, $all, $elemMatch — either cannot narrow a range or
                    // needs care to do so safely. Ignoring them only costs
                    // selectivity, since the filter is re-applied anyway.
                    _ => {}
                }
            }
        }
        // A disjunction constrains nothing that must universally hold, and an
        // `$expr` names no field it puts bounds on: `{$gt: ["$a", "$b"]}` is
        // a relation between two values that an index on either cannot see.
        // It is always the scan's, or the residual re-check's, to answer. A
        // `$jsonSchema` is the same: it describes the whole document, not a key range.
        Filter::Or(_)
        | Filter::Nor(_)
        | Filter::AlwaysTrue
        | Filter::Expr(_)
        | Filter::JsonSchema(_)
        | Filter::SampleRate(_) => {}
    }
}

/// Whether a path has a segment a read takes for an array position (`a.0`, `a.b.1.c`).
///
/// An index on such a path does not hold the null a filter reads from the field-name reading of
/// a position inside the array: `{"a.0": null}` matches `{a: [{b: 1}]}` (the element at `0` lacks
/// the field `0`), whose key under `a.0` is the element, not null. The reference answers such a
/// query from its index and returns less than a scan does (q7s3g 133; deviation D3); this plan
/// never offers fewer candidates than the scan, so it does not use the index for a predicate a
/// null satisfies.
fn reads_a_position(path: &str) -> bool {
    kimmy_core::path::segments(path)
        .into_iter()
        .any(|s| kimmy_core::path::read_position(s).is_some())
}

/// The probes of a `$in` on the field behind the equalities of `prefix`: one for each distinct
/// value, in key order, so that the union scans the index monotonically. Deduplicated on the
/// *encoded* value, so `[5, 5.0]` — one value in two numeric spellings — probes once, the same
/// way the index itself collapses them. `None` if a value has no key.
///
/// No encoding is a prefix of another, so the order of the values' encodings is that of the
/// whole keys, and the prefix is encoded and held once however many values there are (ADR-320).
fn probes(prefix: &[(Bson, bool)], values: &[Bson], descending: bool) -> Option<KeyRanges> {
    if values.is_empty() {
        return Some(KeyRanges::default());
    }
    let shared = keyenc::encode_compound_ordered(prefix).ok()?;
    let mut distinct = std::collections::BTreeSet::new();
    for value in values {
        distinct.insert(keyenc::encode_compound_ordered(&[(value, descending)]).ok()?);
    }
    let ends = distinct.into_iter().map(|key| (key.clone(), past_prefix(key))).collect();
    Some(KeyRanges::after(shared, ends))
}

/// Build a plan for one index, if the predicates cover its leading fields.
fn plan_for(index: &IndexMeta, predicates: &HashMap<String, Bounds>) -> Option<IndexPlan> {
    // How many leading fields have an equality predicate. An equality with null on a field whose
    // path reads a position ends the prefix before it (see `reads_a_position`).
    let mut prefix: Vec<(Bson, bool)> = Vec::new();
    for field in &index.fields {
        match predicates.get(&field.path).and_then(|b| b.eq.clone()) {
            Some(Bson::Null) if reads_a_position(&field.path) => break,
            Some(value) => prefix.push((value, field.descending)),
            None => break,
        }
    }

    // The field just past the equality prefix may carry a `$in` or a range.
    //
    // `$in` is checked first: a set of equality probes is tighter than a range
    // when both constrain the same field, and — being equalities — the probes
    // are sound on a multikey index, which a two-sided range is not.
    if let Some(field) = index.fields.get(prefix.len())
        && let Some(bounds) = predicates.get(&field.path)
        // A `$in` holding null on a field that reads a position is dropped whole.
        && let Some(values) = bounds.in_values.as_ref().filter(|values| {
            !(reads_a_position(&field.path) && values.iter().any(|v| matches!(v, Bson::Null)))
        })
    {
        // An empty `$in` yields an empty union — zero probes, zero candidates — which
        // is the right answer to a filter nothing can match.
        let ranges = probes(&prefix, values, field.descending)?;
        return Some(IndexPlan {
            index_id: index.id,
            index_name: index.name.clone(),
            ranges,
            fields_used: prefix.len() + 1,
            both_bounds: false,
            // Every probe is a complete key exactly when the `$in` lands on
            // the index's last field.
            exact: prefix.len() + 1 == index.fields.len(),
            sort_order: None,
        });
    }

    let mut lower = prefix.clone();
    let mut upper = prefix.clone();
    let mut used = prefix.len();
    let mut both_bounds = false;
    let mut ranged = false;

    // A bound of null on a field that reads a position is not used: `$gte` and `$lte` of null
    // hold for a lacking field (see `reads_a_position`). A dropped bound only widens the range.
    let ranged_field = index.fields.get(prefix.len()).and_then(|field| {
        let bounds = predicates.get(&field.path)?;
        let positioned = reads_a_position(&field.path);
        let usable =
            |b: &Option<Bson>| b.clone().filter(|v| !(positioned && matches!(v, Bson::Null)));
        let (low, high) = (usable(&bounds.lower), usable(&bounds.upper));
        (low.is_some() || high.is_some()).then_some((field, low, high))
    });
    if let Some((field, low_bound, high_bound)) = ranged_field {
        // Whether BOTH ends of the range may be used hangs on one fact
        // about the data, not the query: does any document contribute more
        // than one key?
        //
        // A field can hold an array — a *multikey* index — and Mongo
        // semantics let **different elements** satisfy each end of a range.
        // `{a: [2, 0]}` matches `{$gte: 1, $lte: 1}` because 2 satisfies
        // the lower bound and 0 the upper, even though neither satisfies
        // both. Intersecting the bounds into a single key range would
        // exclude that document entirely — a range that is too narrow, and
        // therefore silently wrong.
        //
        // So: a multikey index uses one bound, keeping the range a superset
        // the recheck trims. An index that has never seen an array — the
        // write path tracks this, see `IndexMeta::multikey` — has exactly
        // one key per document per field, and a scalar satisfies both
        // bounds iff that key lies in the intersection. Both bounds, and
        // the scan stops where the range does.
        //
        // A descending field inverts its encoded bytes, which reverses
        // order: the value-space lower bound caps the key-space *top*, and
        // the upper bound its bottom. Getting this swap backwards produces
        // a range that is too narrow — which is why, until it had its own
        // property test, the range was dropped here rather than risked.
        let desc = field.descending;
        match (&low_bound, &high_bound) {
            (Some(lo), Some(hi)) if !index.multikey => {
                let (key_low, key_high) = if desc { (hi, lo) } else { (lo, hi) };
                lower.push((key_low.clone(), desc));
                upper.push((key_high.clone(), desc));
                both_bounds = true;
            }
            // One usable end — or a multikey index, where only one may be
            // used. The value-space lower bound is preferred, landing on
            // whichever key-space end the encoding sends it to.
            (Some(v), _) => match desc {
                true => upper.push((v.clone(), true)),
                false => lower.push((v.clone(), false)),
            },
            (None, Some(v)) => match desc {
                true => lower.push((v.clone(), true)),
                false => upper.push((v.clone(), false)),
            },
            (None, None) => unreachable!("checked above"),
        }
        used += 1;
        ranged = true;
    }

    if used == 0 {
        return None;
    }

    let mut lower_bytes = keyenc::encode_compound_ordered(&lower).ok()?;
    let mut upper_bytes = keyenc::encode_compound_ordered(&upper).ok()?;
    // An unbounded lower end starts at the prefix itself; an unbounded upper
    // end must reach past every continuation of it.
    if lower_bytes.is_empty() {
        lower_bytes = Vec::new();
    }
    upper_bytes.push(ABOVE_ANY_CONTINUATION);

    Some(IndexPlan {
        index_id: index.id,
        index_name: index.name.clone(),
        ranges: vec![(lower_bytes, upper_bytes)].into(),
        fields_used: used,
        both_bounds,
        // Only an equality on every field pins one key; a range component,
        // or a prefix that stops short, leaves the rest of the key free.
        exact: !ranged && used == index.fields.len(),
        sort_order: None,
    })
}

/// An exact, zero-document-read count plan over a secondary index.
///
/// Unlike [`IndexPlan`] — which may be wider than the filter because the
/// executor rechecks every candidate against the document — every entry in
/// [`Self::ranges`] is guaranteed to match the full filter when the index is
/// not multikey and holds no unkeyed entries (both re-verified by the storage
/// scan inside the same read snapshot).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CoveredCountPlan {
    pub index_id: u32,
    pub index_name: String,
    /// Disjoint, sorted half-open `[lower, upper)` encoded index key ranges
    /// (`lower <= k < upper`). Empty when the filter is provably unsatisfiable
    /// (such as an empty `$in` or contradictory range bounds).
    pub ranges: KeyRanges,
    /// Number of leading index fields constrained by the filter.
    pub fields_used: usize,
}

#[derive(Clone, Debug)]
struct RangeBound {
    value: Bson,
    inclusive: bool,
}

#[derive(Clone, Debug)]
enum CoveredPredicate {
    Eq(Bson),
    In(Vec<Bson>),
    Range { lower: Option<RangeBound>, upper: Option<RangeBound> },
}

/// Scalar BSON types whose `keyenc` encoding is bijective with
/// `matching::value_equals` (excludes `Null`, `Undefined`, `DbPointer`,
/// `Array`, `Document`, `RegularExpression`, `MinKey`, `MaxKey`,
/// `JavaScriptCode`, and `JavaScriptCodeWithScope`).
fn is_lossless_eq_scalar(value: &Bson) -> bool {
    matches!(
        value,
        Bson::Int32(_)
            | Bson::Int64(_)
            | Bson::Double(_)
            | Bson::Decimal128(_)
            | Bson::String(_)
            | Bson::Symbol(_)
            | Bson::Boolean(_)
            | Bson::ObjectId(_)
            | Bson::DateTime(_)
            | Bson::Timestamp(_)
            | Bson::Binary(_)
    )
}

/// Scalar BSON types valid as a covered range bound (`$gt`/`$gte`/`$lt`/`$lte`):
/// the lossless equality scalar set minus `NaN` (`Double::is_nan` and decimal `NaN`).
fn is_lossless_range_scalar(value: &Bson) -> bool {
    is_lossless_eq_scalar(value) && !matching::is_nan(value)
}

/// Flatten top-level `$and` clauses into `(field_path, condition)` pairs.
/// Returns `false` if any clause is outside the covered-count comparison subset
/// (`Eq`, `In`, `Gt`, `Gte`, `Lt`, `Lte`).
fn flatten_covered_clauses<'a>(
    filter: &'a Filter,
    out: &mut Vec<(&'a str, &'a Condition)>,
) -> bool {
    match filter {
        Filter::AlwaysTrue => true,
        Filter::And(branches) => branches.iter().all(|b| flatten_covered_clauses(b, out)),
        Filter::Field { path, conditions } => {
            if conditions.is_empty() {
                return false;
            }
            for cond in conditions {
                match cond {
                    Condition::Eq(_)
                    | Condition::In(_)
                    | Condition::Gt(_)
                    | Condition::Gte(_)
                    | Condition::Lt(_)
                    | Condition::Lte(_) => out.push((path.as_str(), cond)),
                    _ => return false,
                }
            }
            true
        }
        Filter::Or(_)
        | Filter::Nor(_)
        | Filter::Expr(_)
        | Filter::JsonSchema(_)
        | Filter::SampleRate(_) => false,
    }
}

/// Tighten a covered range lower bound (`Gt` beats `Gte` on equal values).
/// Returns `false` if the bounds belong to different BSON comparison type groups.
fn tighten_covered_lower(held: &mut Option<RangeBound>, value: &Bson, inclusive: bool) -> bool {
    match held {
        None => {
            *held = Some(RangeBound { value: value.clone(), inclusive });
            true
        }
        Some(cur) => {
            if !same_type_group(&cur.value, value) {
                return false;
            }
            match canonical_cmp(value, &cur.value) {
                Ordering::Greater => {
                    *cur = RangeBound { value: value.clone(), inclusive };
                }
                Ordering::Equal => {
                    cur.inclusive &= inclusive;
                }
                Ordering::Less => {}
            }
            true
        }
    }
}

/// Tighten a covered range upper bound (`Lt` beats `Lte` on equal values).
/// Returns `false` if the bounds belong to different BSON comparison type groups.
fn tighten_covered_upper(held: &mut Option<RangeBound>, value: &Bson, inclusive: bool) -> bool {
    match held {
        None => {
            *held = Some(RangeBound { value: value.clone(), inclusive });
            true
        }
        Some(cur) => {
            if !same_type_group(&cur.value, value) {
                return false;
            }
            match canonical_cmp(value, &cur.value) {
                Ordering::Less => {
                    *cur = RangeBound { value: value.clone(), inclusive };
                }
                Ordering::Equal => {
                    cur.inclusive &= inclusive;
                }
                Ordering::Greater => {}
            }
            true
        }
    }
}

/// Extract per-field covered predicates from `filter`. Returns `None` if the
/// filter is unfiltered, contains any unsupported operator or non-lossless
/// scalar operand, or combines incompatible predicates on the same field.
fn extract_covered_predicates(filter: &Filter) -> Option<HashMap<&str, CoveredPredicate>> {
    let mut clauses = Vec::new();
    if !flatten_covered_clauses(filter, &mut clauses) || clauses.is_empty() {
        return None;
    }

    let mut by_field: HashMap<&str, CoveredPredicate> = HashMap::new();
    for (path, cond) in clauses {
        match cond {
            Condition::Eq(v) => {
                if !is_lossless_eq_scalar(v) {
                    return None;
                }
                match by_field.get(path) {
                    None => {
                        by_field.insert(path, CoveredPredicate::Eq(v.clone()));
                    }
                    Some(CoveredPredicate::Eq(existing))
                        if canonical_cmp(existing, v) == Ordering::Equal => {}
                    _ => return None,
                }
            }
            Condition::In(values) => {
                if !values.iter().all(is_lossless_eq_scalar) {
                    return None;
                }
                if by_field.contains_key(path) {
                    return None;
                }
                by_field.insert(path, CoveredPredicate::In(values.to_vec()));
            }
            Condition::Gt(v) | Condition::Gte(v) => {
                if !is_lossless_range_scalar(v) {
                    return None;
                }
                let inclusive = matches!(cond, Condition::Gte(_));
                match by_field.get_mut(path) {
                    None => {
                        by_field.insert(
                            path,
                            CoveredPredicate::Range {
                                lower: Some(RangeBound { value: v.clone(), inclusive }),
                                upper: None,
                            },
                        );
                    }
                    Some(CoveredPredicate::Range { lower, upper }) => {
                        if let Some(u) = upper
                            && !same_type_group(&u.value, v)
                        {
                            return None;
                        }
                        if !tighten_covered_lower(lower, v, inclusive) {
                            return None;
                        }
                    }
                    _ => return None,
                }
            }
            Condition::Lt(v) | Condition::Lte(v) => {
                if !is_lossless_range_scalar(v) {
                    return None;
                }
                let inclusive = matches!(cond, Condition::Lte(_));
                match by_field.get_mut(path) {
                    None => {
                        by_field.insert(
                            path,
                            CoveredPredicate::Range {
                                lower: None,
                                upper: Some(RangeBound { value: v.clone(), inclusive }),
                            },
                        );
                    }
                    Some(CoveredPredicate::Range { lower, upper }) => {
                        if let Some(l) = lower
                            && !same_type_group(&l.value, v)
                        {
                            return None;
                        }
                        if !tighten_covered_upper(upper, v, inclusive) {
                            return None;
                        }
                    }
                    _ => return None,
                }
            }
            _ => return None,
        }
    }

    Some(by_field)
}

/// The exact inclusive minimum value of the BSON comparison type group of
/// `sample` (for numbers, `-Infinity`, excluding `NaN`).
fn type_group_min_value(sample: &Bson) -> Option<Bson> {
    match sample {
        Bson::Int32(_) | Bson::Int64(_) | Bson::Double(_) | Bson::Decimal128(_) => {
            Some(Bson::Double(f64::NEG_INFINITY))
        }
        Bson::String(_) | Bson::Symbol(_) => Some(Bson::String(String::new())),
        Bson::Binary(_) => Some(Bson::Binary(bson::Binary {
            subtype: bson::spec::BinarySubtype::Generic,
            bytes: Vec::new(),
        })),
        Bson::ObjectId(_) => Some(Bson::ObjectId(bson::oid::ObjectId::from_bytes([0x00; 12]))),
        Bson::Boolean(_) => Some(Bson::Boolean(false)),
        Bson::DateTime(_) => Some(Bson::DateTime(bson::DateTime::from_millis(i64::MIN))),
        Bson::Timestamp(_) => Some(Bson::Timestamp(bson::Timestamp { time: 0, increment: 0 })),
        _ => None,
    }
}

/// Either an exact inclusive maximum value for the BSON type group, or the
/// ascending `keyenc` tag byte of an unbounded-max type group (`String`/`Symbol`
/// or `Binary`).
enum TypeGroupMax {
    Value(Bson),
    OpenTag(u8),
}

fn type_group_max(sample: &Bson) -> Option<TypeGroupMax> {
    match sample {
        Bson::Int32(_) | Bson::Int64(_) | Bson::Double(_) | Bson::Decimal128(_) => {
            Some(TypeGroupMax::Value(Bson::Double(f64::INFINITY)))
        }
        Bson::String(_) | Bson::Symbol(_) => Some(TypeGroupMax::OpenTag(keyenc::TAG_STRING)),
        Bson::Binary(_) => Some(TypeGroupMax::OpenTag(keyenc::TAG_BINARY)),
        Bson::ObjectId(_) => {
            Some(TypeGroupMax::Value(Bson::ObjectId(bson::oid::ObjectId::from_bytes([0xFF; 12]))))
        }
        Bson::Boolean(_) => Some(TypeGroupMax::Value(Bson::Boolean(true))),
        Bson::DateTime(_) => {
            Some(TypeGroupMax::Value(Bson::DateTime(bson::DateTime::from_millis(i64::MAX))))
        }
        Bson::Timestamp(_) => Some(TypeGroupMax::Value(Bson::Timestamp(bson::Timestamp {
            time: u32::MAX,
            increment: u32::MAX,
        }))),
        _ => None,
    }
}

/// Append `ABOVE_ANY_CONTINUATION` (`0xFF`) to `key` to form the exclusive upper
/// bound past `key` and every compound continuation sharing `key` as a prefix.
fn past_prefix(mut key: Vec<u8>) -> Vec<u8> {
    key.push(ABOVE_ANY_CONTINUATION);
    key
}

/// Build the half-open `[start, end)` key range for a single-field covered range
/// behind `prefix`. Returns `Some(None)` when the range is provably empty,
/// `Some(Some((start, end)))` for a non-empty range, or `None` on encoding error.
fn build_covered_range(
    prefix: &[(Bson, bool)],
    descending: bool,
    lower: Option<&RangeBound>,
    upper: Option<&RangeBound>,
) -> Option<Option<(Vec<u8>, Vec<u8>)>> {
    let sample = lower.map(|b| &b.value).or_else(|| upper.map(|b| &b.value))?;

    // Clamp open lower end to the exact type-group minimum (for numbers, `-Inf`,
    // excluding `NaN`).
    let lo = match lower {
        Some(b) => b.clone(),
        None => RangeBound { value: type_group_min_value(sample)?, inclusive: true },
    };

    // Clamp open upper end to either the exact type-group maximum value or the
    // open type tag (`String`/`Binary`).
    enum UpperEnd {
        Value(RangeBound),
        OpenTag(u8),
    }
    let hi = match upper {
        Some(b) => UpperEnd::Value(b.clone()),
        None => match type_group_max(sample)? {
            TypeGroupMax::Value(v) => UpperEnd::Value(RangeBound { value: v, inclusive: true }),
            TypeGroupMax::OpenTag(tag) => UpperEnd::OpenTag(tag),
        },
    };

    if let UpperEnd::Value(hi_bound) = &hi {
        if !same_type_group(&lo.value, &hi_bound.value) {
            return None;
        }
        match canonical_cmp(&lo.value, &hi_bound.value) {
            Ordering::Greater => return Some(None),
            Ordering::Equal if !(lo.inclusive && hi_bound.inclusive) => return Some(None),
            _ => {}
        }
    }

    let encode_with = |value: &Bson| -> Option<Vec<u8>> {
        let mut components = prefix.to_vec();
        components.push((value.clone(), descending));
        keyenc::encode_compound_ordered(&components).ok()
    };

    let (start, end) = if !descending {
        // Ascending: value-space lower -> key-space start; value-space upper -> key-space end.
        let lo_bytes = encode_with(&lo.value)?;
        let start = if lo.inclusive { lo_bytes } else { past_prefix(lo_bytes) };
        let end = match &hi {
            UpperEnd::Value(hi_bound) => {
                let hi_bytes = encode_with(&hi_bound.value)?;
                if hi_bound.inclusive { past_prefix(hi_bytes) } else { hi_bytes }
            }
            UpperEnd::OpenTag(tag) => {
                let mut bytes = keyenc::encode_compound_ordered(prefix).ok()?;
                bytes.push(tag + 1);
                bytes
            }
        };
        (start, end)
    } else {
        // Descending: bytes are bitwise-inverted, so value-space upper maps to
        // key-space start and value-space lower maps to key-space end.
        let start = match &hi {
            UpperEnd::Value(hi_bound) => {
                let hi_bytes = encode_with(&hi_bound.value)?;
                if hi_bound.inclusive { hi_bytes } else { past_prefix(hi_bytes) }
            }
            UpperEnd::OpenTag(tag) => {
                let mut bytes = keyenc::encode_compound_ordered(prefix).ok()?;
                bytes.push(!tag);
                bytes
            }
        };
        let lo_bytes = encode_with(&lo.value)?;
        let end = if lo.inclusive { past_prefix(lo_bytes) } else { lo_bytes };
        (start, end)
    };

    if start >= end {
        return Some(None);
    }
    Some(Some((start, end)))
}

/// Try to plan an exact, zero-document-read covered count over `index`.
fn covered_plan_for(
    index: &IndexMeta,
    predicates: &HashMap<&str, CoveredPredicate>,
) -> Option<CoveredCountPlan> {
    if index.multikey {
        return None;
    }

    // Consume leading equality prefix fields `0..k`.
    let mut prefix: Vec<(Bson, bool)> = Vec::new();
    for field in &index.fields {
        match predicates.get(field.path.as_str()) {
            Some(CoveredPredicate::Eq(v)) => prefix.push((v.clone(), field.descending)),
            _ => break,
        }
    }

    // Shape 1a: every filter field is consumed by the leading equality prefix.
    if prefix.len() == predicates.len() {
        let encoded = keyenc::encode_compound_ordered(&prefix).ok()?;
        let upper = past_prefix(encoded.clone());
        return Some(CoveredCountPlan {
            index_id: index.id,
            index_name: index.name.clone(),
            ranges: vec![(encoded, upper)].into(),
            fields_used: prefix.len(),
        });
    }

    // Otherwise, exactly one field must remain, matching `index.fields[prefix.len()]`.
    if prefix.len() + 1 != predicates.len() {
        return None;
    }
    let next_field = index.fields.get(prefix.len())?;
    let next_pred = predicates.get(next_field.path.as_str())?;

    match next_pred {
        // Shape 1b: equality prefix `0..k` + `$in` on field `k`.
        CoveredPredicate::In(values) => {
            let ranges = probes(&prefix, values, next_field.descending)?;
            Some(CoveredCountPlan {
                index_id: index.id,
                index_name: index.name.clone(),
                ranges,
                fields_used: prefix.len() + 1,
            })
        }
        // Shape 2: equality prefix `0..k` + range (`$gt`/`$gte`/`$lt`/`$lte`) on field `k`.
        CoveredPredicate::Range { lower, upper } => {
            let range = build_covered_range(
                &prefix,
                next_field.descending,
                lower.as_ref(),
                upper.as_ref(),
            )?;
            let ranges = range.into_iter().collect::<Vec<_>>().into();
            Some(CoveredCountPlan {
                index_id: index.id,
                index_name: index.name.clone(),
                ranges,
                fields_used: prefix.len() + 1,
            })
        }
        CoveredPredicate::Eq(_) => unreachable!("equality prefix loop already consumed Eq"),
    }
}

/// Plan an exact, index-covered count (zero `DOCS` reads) for `filter`, or
/// return `None` when a document recheck is required.
///
/// # Soundness invariants
///
/// 1. Only conjunctions of simple scalar comparisons (`Eq`, `In`, `Gt`, `Gte`,
///    `Lt`, `Lte`) over lossless scalar types (`keyenc` bijective with
///    `matching`) are accepted; `Null`, `Undefined`, `Array`, `Document`,
///    `MinKey`, `MaxKey`, regex/code types, and `NaN` in ranges are rejected.
/// 2. Every clause in the filter must be consumed by the chosen index's leading
///    fields `0..=k` with zero residual predicates.
/// 3. Partial indexes must pass [`usable_partial`] containment in addition to
///    full clause coverage.
/// 4. Multikey indexes are excluded here and re-checked (alongside index
///    definition identity and absence of unkeyed sentinel entries) inside the
///    storage read snapshot.
pub fn plan_covered_count(filter: &Filter, indexes: &[IndexMeta]) -> Option<CoveredCountPlan> {
    if indexes.is_empty() {
        return None;
    }
    let predicates = extract_covered_predicates(filter)?;
    let proven = containment_predicates(filter);

    let mut best: Option<(CoveredCountPlan, usize, bool)> = None;
    for index in indexes {
        if !usable_partial(index, &proven) {
            continue;
        }
        let Some(plan) = covered_plan_for(index, &predicates) else {
            continue;
        };
        // All covering indexes consume the exact same number of fields
        // (`predicates.len()`). Prefer narrower indexes (shorter keys) and
        // non-partial indexes on ties.
        let key = (
            std::cmp::Reverse(index.fields.len()),
            index.partial_filter.is_none(),
            std::cmp::Reverse(index.id),
        );
        if best.as_ref().is_none_or(|(b, b_len, b_non_partial)| {
            key > (std::cmp::Reverse(*b_len), *b_non_partial, std::cmp::Reverse(b.index_id))
        }) {
            best = Some((plan, index.fields.len(), index.partial_filter.is_none()));
        }
    }
    best.map(|(plan, _, _)| plan)
}

/// An exact single-key, covered-filter plan over a secondary index for `find`
/// (ADR-293).
///
/// Every filter clause is an equality on a lossless scalar covering **all**
/// fields of a single non-multikey index (zero range predicates, zero `$in`,
/// zero residual predicates). Because `INDEX_ENTRIES` keys are
/// `(coll_id, index_id, key, doc_key)`, all entries under this single complete
/// `key` are strictly ordered by `doc_key` (`_id` ascending) and every live
/// document under that key is guaranteed to match the filter without decoding
/// the BSON document — provided the storage snapshot re-verifies
/// `!index.multikey` and absence of `UNKEYED` sentinel entries.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CoveredExactFindPlan {
    pub index_id: u32,
    pub index_name: String,
    /// Single encoded complete index key (all fields of `index_id` in order).
    pub key: Vec<u8>,
    /// Number of index fields constrained (`== index.fields.len()`).
    pub fields_used: usize,
}

/// Plan a bounded, exact single-key covered `find` over a secondary index, or
/// return `None` when a document filter recheck or multi-key merge is required.
///
/// Reuses [`extract_covered_predicates`] and [`usable_partial`] with the strict
/// requirement: a single non-multikey index whose full field list is pinned by
/// equality predicates (`prefix.len() == predicates.len() == index.fields.len()`),
/// yielding one exact key whose entries are already in `_id` ascending order.
pub fn plan_covered_exact_find(
    filter: &Filter,
    indexes: &[IndexMeta],
) -> Option<CoveredExactFindPlan> {
    if indexes.is_empty() {
        return None;
    }
    let predicates = extract_covered_predicates(filter)?;
    if !predicates.values().all(|p| matches!(p, CoveredPredicate::Eq(_))) {
        return None;
    }
    let proven = containment_predicates(filter);

    let mut best: Option<(CoveredExactFindPlan, bool)> = None;
    for index in indexes {
        if index.multikey
            || index.fields.len() != predicates.len()
            || !usable_partial(index, &proven)
        {
            continue;
        }
        let mut prefix: Vec<(Bson, bool)> = Vec::with_capacity(index.fields.len());
        for field in &index.fields {
            match predicates.get(field.path.as_str()) {
                Some(CoveredPredicate::Eq(v)) => prefix.push((v.clone(), field.descending)),
                _ => break,
            }
        }
        if prefix.len() != index.fields.len() {
            continue;
        }
        let Ok(key) = keyenc::encode_compound_ordered(&prefix) else {
            continue;
        };
        let plan = CoveredExactFindPlan {
            index_id: index.id,
            index_name: index.name.clone(),
            key,
            fields_used: index.fields.len(),
        };
        let non_partial = index.partial_filter.is_none();
        let rank = (non_partial, std::cmp::Reverse(plan.index_id));
        if best
            .as_ref()
            .is_none_or(|(b, b_non_partial)| rank > (*b_non_partial, std::cmp::Reverse(b.index_id)))
        {
            best = Some((plan, non_partial));
        }
    }
    best.map(|(plan, _)| plan)
}

#[cfg(test)]
mod tests {
    use bson::doc;
    use kimmy_core::IndexField;

    use super::*;

    fn index(id: u32, fields: Vec<IndexField>) -> IndexMeta {
        IndexMeta {
            id,
            name: IndexMeta::default_name(&fields),
            fields,
            unique: false,
            enforcement: Default::default(),
            multikey: false,
            expire_after_secs: None,
            partial_filter: None,
            created: None,
        }
    }

    /// The same index, but one that has seen an array.
    fn multikey(id: u32, fields: Vec<IndexField>) -> IndexMeta {
        IndexMeta { multikey: true, ..index(id, fields) }
    }

    /// The single contiguous range of a non-union plan.
    fn bounds(p: &IndexPlan) -> (Vec<u8>, Vec<u8>) {
        assert_eq!(p.ranges.len(), 1, "expected one contiguous range, got {:?}", p.ranges);
        let (lower, upper) = p.ranges.at(0);
        (lower.into_owned(), upper.into_owned())
    }

    fn plan(query: bson::Document, indexes: &[IndexMeta]) -> Option<IndexPlan> {
        choose(&crate::filter::parse(&query).unwrap(), indexes)
    }

    // -----------------------------------------------------------------------
    // The primary-key fast path
    // -----------------------------------------------------------------------

    fn pk(query: bson::Document) -> Option<PrimaryKeyPlan> {
        choose_primary_key(&crate::filter::parse(&query).unwrap())
    }

    /// The trap this whole conversion exists for.
    ///
    /// A stored key is encoded from a `DocId`, which folds `Int32` into
    /// `Int64`. Encoding the filter's raw `Bson` instead would build a
    /// different key depending on how the JSON happened to parse, match
    /// nothing, and report a stored document as absent — a candidate set that
    /// is *too narrow*, which is the one error this module forbids.
    #[test]
    fn an_int32_and_an_int64_id_probe_the_same_key() {
        let as_i32 = pk(doc! { "_id": 5i32 }).expect("an equality on _id");
        let as_i64 = pk(doc! { "_id": 5i64 }).expect("an equality on _id");
        assert_eq!(as_i32.keys, as_i64.keys, "the width of the integer must not change the key");

        // And the key really is the one the storage layer stores under, not
        // merely self-consistent: same function, same normalization.
        let expected =
            keyenc::encode(&kimmy_core::DocId::Int64(5).to_bson()).expect("encoding a doc id");
        assert_eq!(as_i32.keys, vec![expected]);
    }

    /// A value that cannot be a primary key abandons the fast path entirely.
    ///
    /// Not merely conservative: filter equality is cross-type *within* the
    /// numeric group, so `{_id: 5.0}` really does match a document stored
    /// under `Int64(5)`. Probing only what normalizes would lose it silently,
    /// so the whole filter falls back to a scan that can still find it.
    #[test]
    fn a_value_that_cannot_be_an_id_falls_back_to_a_scan() {
        assert_eq!(pk(doc! { "_id": 5.0 }), None, "a double may still equal a stored integer");
        assert_eq!(pk(doc! { "_id": bson::Bson::Null }), None);
        assert_eq!(pk(doc! { "_id": true }), None);
    }

    /// One unusable value in an `$in` abandons the path for all of them.
    #[test]
    fn a_mixed_in_list_falls_back_rather_than_dropping_the_awkward_value() {
        assert!(pk(doc! { "_id": { "$in": [1i64, 2i64] } }).is_some(), "both are usable");
        assert_eq!(
            pk(doc! { "_id": { "$in": [1i64, 2.5] } }),
            None,
            "dropping 2.5 would silently narrow the answer"
        );
    }

    #[test]
    fn an_in_list_becomes_sorted_deduplicated_probes() {
        let plan = pk(doc! { "_id": { "$in": [3i64, 1i64, 3i64, 2i64] } }).expect("a union");
        assert_eq!(plan.keys.len(), 3, "the repeat is one probe, not two");
        let mut sorted = plan.keys.clone();
        sorted.sort();
        assert_eq!(plan.keys, sorted, "the executor skips an `after` prefix by comparison");
    }

    /// A disjunction constrains nothing that must universally hold.
    ///
    /// Taking `_id` out of an `$or` would answer only one of its branches and
    /// drop every document matching the others.
    #[test]
    fn an_id_inside_an_or_is_not_a_primary_key_lookup() {
        assert_eq!(pk(doc! { "$or": [{ "_id": 1i64 }, { "status": "new" }] }), None);
        assert_eq!(pk(doc! { "$nor": [{ "_id": 1i64 }] }), None);
    }

    #[test]
    fn a_range_or_absence_on_id_is_not_a_lookup() {
        // Ranges are a scan of the documents table, not a set of probes. Worth
        // having one day; out of scope here, and saying so is cheaper than a
        // wrong answer.
        assert_eq!(pk(doc! { "_id": { "$gt": 1i64 } }), None);
        assert_eq!(pk(doc! { "_id": { "$ne": 1i64 } }), None);
        assert_eq!(pk(doc! { "status": "new" }), None);
        assert_eq!(pk(doc! { "_id": { "$in": [] } }), None, "an empty $in matches nothing");
    }

    /// An `_id` equality alongside other predicates still takes the fast path.
    ///
    /// The filter is re-applied to every candidate, so extra conditions cost
    /// nothing here — narrowing to one document first is the point.
    #[test]
    fn other_predicates_do_not_prevent_the_lookup() {
        let plan = pk(doc! { "_id": 5i64, "status": "new" }).expect("still pinned to one _id");
        assert_eq!(plan.keys.len(), 1);
    }

    /// A `Decimal128` operand probes the key the write path files its value
    /// under: an integral one is the `Int64`, any other is its value's one
    /// key, and a NaN or an infinity, which no id can be, falls back to a scan.
    #[test]
    fn a_decimal128_id_probes_the_key_its_value_is_stored_under() {
        let dec = |text: &str| bson::Bson::Decimal128(text.parse().unwrap());
        let stored = |v: bson::Bson| {
            keyenc::encode(&kimmy_core::DocId::try_from_bson(&v).unwrap().to_bson()).unwrap()
        };
        assert_eq!(
            pk(doc! { "_id": dec("5.00") }).unwrap().keys,
            vec![stored(bson::Bson::Int64(5))]
        );
        assert_eq!(pk(doc! { "_id": dec("5.50") }).unwrap().keys, vec![stored(dec("5.5"))]);
        assert_eq!(pk(doc! { "_id": dec("55E-1") }).unwrap().keys, vec![stored(dec("5.5"))]);
        let both = pk(doc! { "_id": { "$in": [dec("5.0"), 5i64, dec("0.1")] } }).unwrap();
        assert_eq!(both.keys.len(), 2, "5.0 and 5 are one probe");
        for refused in [dec("NaN"), dec("Infinity"), dec("-Infinity")] {
            assert_eq!(pk(doc! { "_id": refused.clone() }), None, "{refused}");
        }
    }

    /// Every id type that can be a primary key resolves.
    #[test]
    fn every_usable_id_type_probes() {
        assert!(pk(doc! { "_id": "abc" }).is_some(), "string");
        assert!(pk(doc! { "_id": bson::oid::ObjectId::new() }).is_some(), "object id");
        assert!(
            pk(doc! { "_id": bson::Binary {
                subtype: bson::spec::BinarySubtype::Generic,
                bytes: vec![1, 2, 3],
            } })
            .is_some(),
            "binary"
        );
    }

    #[test]
    fn an_equality_predicate_selects_a_matching_index() {
        let idx = [index(0, vec![IndexField::ascending("qty")])];
        let p = plan(doc! { "qty": 5 }, &idx).expect("should use the index");
        assert_eq!(p.index_id, 0);
        assert_eq!(p.fields_used, 1);
    }

    #[test]
    fn no_index_is_chosen_when_nothing_matches() {
        let idx = [index(0, vec![IndexField::ascending("qty")])];
        assert!(plan(doc! { "other": 5 }, &idx).is_none());
        assert!(plan(doc! {}, &idx).is_none());
        assert!(plan(doc! { "qty": 5 }, &[]).is_none());
    }

    #[test]
    fn a_tie_between_indexes_goes_to_the_first_listed() {
        // Found by mutation testing: `>` → `>=` in `choose` survived the
        // suite. Either winner answers the query correctly, which is why
        // nothing caught it — but the choice decides what `explain` names and
        // must not depend on which comparison operator someone typed. First
        // listed wins, and index order in metadata is stable.
        let idx = [
            index(7, vec![IndexField::ascending("a")]),
            index(9, vec![IndexField::ascending("a")]),
        ];
        let p = plan(doc! { "a": 1 }, &idx).unwrap();
        assert_eq!(p.index_id, 7, "a tie must go to the first listed index");
    }

    #[test]
    fn the_index_covering_most_fields_wins() {
        let idx = [
            index(0, vec![IndexField::ascending("a")]),
            index(1, vec![IndexField::ascending("a"), IndexField::ascending("b")]),
        ];
        let p = plan(doc! { "a": 1, "b": 2 }, &idx).unwrap();
        assert_eq!(p.index_id, 1);
        assert_eq!(p.fields_used, 2);
    }

    #[test]
    fn a_compound_index_needs_its_leading_field() {
        // Constraining only the second field cannot narrow the key range.
        let idx = [index(0, vec![IndexField::ascending("a"), IndexField::ascending("b")])];
        assert!(plan(doc! { "b": 2 }, &idx).is_none());
        assert!(plan(doc! { "a": 1 }, &idx).is_some());
    }

    #[test]
    fn a_range_on_the_field_after_the_prefix_is_used() {
        let idx = [index(0, vec![IndexField::ascending("a"), IndexField::ascending("n")])];
        let p = plan(doc! { "a": 1, "n": { "$gt": 5, "$lt": 10 } }, &idx).unwrap();
        assert_eq!(p.fields_used, 2);
        let (lower, upper) = bounds(&p);
        assert!(lower < upper);
    }

    #[test]
    fn a_bare_range_uses_the_leading_field() {
        let idx = [index(0, vec![IndexField::ascending("n")])];
        let p = plan(doc! { "n": { "$gte": 5 } }, &idx).unwrap();
        assert_eq!(p.fields_used, 1);
    }

    #[test]
    fn a_multikey_index_uses_only_one_end_of_a_range() {
        // Different elements of an array may satisfy each bound — `{a: [2, 0]}`
        // matches `{$gte: 1, $lte: 1}`. Intersecting both bounds would exclude
        // it, so once an index has seen an array, only the lower bound narrows
        // the range and the upper end stays open.
        let idx = [multikey(0, vec![IndexField::ascending("a")])];
        let two_sided = plan(doc! { "a": { "$gte": 1, "$lte": 1 } }, &idx).unwrap();
        let lower_only = plan(doc! { "a": { "$gte": 1 } }, &idx).unwrap();
        assert_eq!(
            two_sided, lower_only,
            "a two-sided range over a multikey index must not narrow further than its lower \
             bound alone"
        );
        assert!(!two_sided.both_bounds, "a multikey plan must not claim both bounds");

        // With no lower bound, the upper one is used instead.
        let upper_only = plan(doc! { "a": { "$lte": 1 } }, &idx).unwrap();
        assert_ne!(bounds(&upper_only).1, bounds(&lower_only).1);
    }

    #[test]
    fn an_index_that_has_never_seen_an_array_uses_both_ends() {
        // The selectivity the multikey flag exists to buy back: a scalar
        // satisfies both bounds iff its single key lies in the intersection,
        // so the scan can stop where the range does.
        let idx = [index(0, vec![IndexField::ascending("a")])];
        let two_sided = plan(doc! { "a": { "$gte": 1, "$lte": 5 } }, &idx).unwrap();
        let lower_only = plan(doc! { "a": { "$gte": 1 } }, &idx).unwrap();

        assert_eq!(bounds(&two_sided).0, bounds(&lower_only).0, "the lower bound is shared");
        assert!(
            bounds(&two_sided).1 < bounds(&lower_only).1,
            "the upper bound must actually close the range"
        );
        assert!(two_sided.both_bounds, "the plan must say it intersected, so the scan is checked");
        // One-sided ranges did not intersect anything and need no check.
        assert!(!lower_only.both_bounds);
        assert!(!plan(doc! { "a": { "$lte": 5 } }, &idx).unwrap().both_bounds);
    }

    #[test]
    fn both_bounds_apply_after_an_equality_prefix() {
        // The compound shape: `{a: 1, n: {$gte: 5, $lte: 9}}` over an index on
        // (a, n) must close the range on n, not fall back to scanning all of
        // `a == 1`.
        let idx = [index(0, vec![IndexField::ascending("a"), IndexField::ascending("n")])];
        let p = plan(doc! { "a": 1, "n": { "$gte": 5, "$lte": 9 } }, &idx).unwrap();
        assert_eq!(p.fields_used, 2);
        assert!(p.both_bounds);

        let wide = plan(doc! { "a": 1, "n": { "$gte": 5 } }, &idx).unwrap();
        assert!(bounds(&p).1 < bounds(&wide).1, "the range on n must be closed");
    }

    #[test]
    fn a_disjunction_alone_selects_no_index() {
        // Narrowing on one branch would drop documents the other branch
        // matches.
        let idx = [index(0, vec![IndexField::ascending("a")])];
        assert!(plan(doc! { "$or": [ { "a": 1 }, { "b": 2 } ] }, &idx).is_none());
    }

    #[test]
    fn an_expr_alone_selects_no_index() {
        let idx = [
            index(1, vec![IndexField::ascending("spent")]),
            index(2, vec![IndexField::ascending("budget")]),
        ];
        assert!(plan(doc! { "$expr": { "$gt": ["$spent", "$budget"] } }, &idx).is_none());
        // Even when the expression is a constant comparison on one indexed
        // field: the planner does not read into expressions.
        assert!(plan(doc! { "$expr": { "$gt": ["$spent", 100] } }, &idx).is_none());
        // Nor does it pin a primary key.
        assert!(pk(doc! { "$expr": { "$eq": ["$_id", 5] } }).is_none());
    }

    #[test]
    fn a_conjunction_containing_an_expr_still_uses_the_indexable_conjunct() {
        let idx = [index(1, vec![IndexField::ascending("account")])];
        let p = plan(doc! { "account": "acme", "$expr": { "$gt": ["$spent", "$budget"] } }, &idx)
            .expect("the equality on account should plan");
        assert_eq!(p.index_id, 1);
        assert_eq!(p.fields_used, 1);
        // The same through an explicit `$and`.
        let p = plan(
            doc! { "$and": [ { "account": "acme" }, { "$expr": { "$gt": ["$spent", "$budget"] } } ] },
            &idx,
        )
        .expect("the equality on account should plan");
        assert_eq!(p.index_id, 1);
    }

    #[test]
    fn a_conjunction_containing_a_disjunction_still_uses_the_conjunct() {
        // `a == 1` must hold for every match, so narrowing on it is safe.
        let idx = [index(0, vec![IndexField::ascending("a")])];
        let p = plan(doc! { "a": 1, "$or": [ { "b": 1 }, { "c": 2 } ] }, &idx).unwrap();
        assert_eq!(p.fields_used, 1);
    }

    #[test]
    fn operators_that_cannot_narrow_are_ignored() {
        // `$in` is absent from this list now: it narrows, as a union of
        // point probes.
        let idx = [index(0, vec![IndexField::ascending("a")])];
        for query in [
            doc! { "a": { "$ne": 1 } },
            doc! { "a": { "$exists": true } },
            doc! { "a": { "$regex": "^x" } },
            doc! { "a": { "$size": 2 } },
        ] {
            assert!(plan(query.clone(), &idx).is_none(), "{query:?} must not narrow");
        }
    }

    #[test]
    fn mod_is_residual_and_leaves_a_sibling_equality_planned() {
        // `$mod` describes a remainder, not a range, so it never narrows;
        // beside an equality the index is still used and `$mod` is left to
        // the re-check every candidate goes through.
        let idx = [index(0, vec![IndexField::ascending("a")])];
        assert!(plan(doc! { "a": { "$mod": [4, 0] } }, &idx).is_none());
        assert!(pk(doc! { "_id": { "$mod": [4, 0] } }).is_none());
        let p = plan(doc! { "a": 8, "b": { "$mod": [4, 0] } }, &idx).expect("the equality plans");
        assert_eq!(p.fields_used, 1);
    }

    #[test]
    fn bit_tests_are_residual_and_never_answered_from_an_index() {
        // A bit test selects no key range and proves nothing about a partial
        // index, so it neither plans alone nor narrows a sibling equality.
        let idx = [index(0, vec![IndexField::ascending("a")])];
        for op in ["$bitsAllSet", "$bitsAnySet", "$bitsAllClear", "$bitsAnyClear"] {
            assert!(plan(doc! { "a": { op: 5 } }, &idx).is_none(), "{op}");
            assert!(plan(doc! { "a": { op: [0, 2] } }, &idx).is_none(), "{op}");
            assert!(pk(doc! { "_id": { op: 5 } }).is_none(), "{op}");
            let p = plan(doc! { "a": 8, "b": { op: 5 } }, &idx).expect("the equality plans");
            assert_eq!(p.fields_used, 1, "{op}");
            // Beside a range on the same field the range is all the plan has.
            let p = plan(doc! { "a": { "$gte": 1, op: 5 } }, &idx).expect("the range plans");
            assert_eq!(p.fields_used, 1, "{op}");
        }
        // And it is not a containment fact for a partial index.
        let filter = crate::filter::parse(&doc! { "a": { "$bitsAllSet": 5 } }).unwrap();
        assert!(containment_predicates(&filter).is_empty());
    }

    #[test]
    fn a_json_schema_is_residual_and_never_answered_from_an_index() {
        let idx = [index(0, vec![IndexField::ascending("a")])];
        let schema = || doc! { "$jsonSchema": { "properties": { "a": { "minimum": 1 } } } };
        assert!(plan(schema(), &idx).is_none());
        assert!(pk(schema()).is_none());
        // Beside an equality the equality plans and the schema is left to the
        // re-check; beside a range it does not narrow the range.
        let mut both = schema();
        both.insert("a", 8);
        let p = plan(both, &idx).expect("the equality plans");
        assert_eq!(p.fields_used, 1);
        let mut ranged = schema();
        ranged.insert("a", doc! { "$gte": 1 });
        assert_eq!(plan(ranged, &idx).expect("the range plans").fields_used, 1);
        // Under $or, $nor it proves and narrows nothing.
        assert!(plan(doc! { "$nor": [schema()] }, &idx).is_none());
        assert!(plan(doc! { "$or": [schema(), { "a": 1 }] }, &idx).is_none());
        // And it is not a containment fact for a partial index.
        let filter = crate::filter::parse(&schema()).unwrap();
        assert!(containment_predicates(&filter).is_empty());
    }

    #[test]
    fn a_descending_range_swaps_which_end_each_bound_narrows() {
        // Descending encoding inverts bytes, reversing order — so the
        // value-space lower bound must cap the key-space *top*. The proof is
        // in the encoded keys: with `n >= 5`, the key for n=7 must fall
        // inside the plan's range and the key for n=3 outside it.
        let idx = [index(0, vec![IndexField::descending("n")])];
        let key_of = |n: i32| keyenc::encode_compound_ordered(&[(Bson::Int32(n), true)]).unwrap();

        let p = plan(doc! { "n": { "$gte": 5 } }, &idx).unwrap();
        assert_eq!(p.fields_used, 1, "the range must be planned, not dropped");
        let (lower, upper) = bounds(&p);
        let in_range = |k: &Vec<u8>| k >= &lower && k <= &upper;
        assert!(in_range(&key_of(7)), "7 satisfies n >= 5");
        assert!(in_range(&key_of(5)), "the bound itself is inclusive");
        assert!(!in_range(&key_of(3)), "3 does not satisfy n >= 5");

        // And the mirror: `n <= 5` keeps 3, excludes 7.
        let p = plan(doc! { "n": { "$lte": 5 } }, &idx).unwrap();
        let (lower, upper) = bounds(&p);
        let in_range = |k: &Vec<u8>| k >= &lower && k <= &upper;
        assert!(in_range(&key_of(3)));
        assert!(!in_range(&key_of(7)));
    }

    #[test]
    fn a_two_sided_descending_range_uses_both_ends() {
        let idx = [index(0, vec![IndexField::descending("n")])];
        let key_of = |n: i32| keyenc::encode_compound_ordered(&[(Bson::Int32(n), true)]).unwrap();

        let p = plan(doc! { "n": { "$gte": 5, "$lte": 9 } }, &idx).unwrap();
        assert!(p.both_bounds, "a scalar-only descending index must intersect");
        let (lower, upper) = bounds(&p);
        let in_range = |k: &Vec<u8>| k >= &lower && k <= &upper;
        for n in 5..=9 {
            assert!(in_range(&key_of(n)), "{n} is inside [5, 9]");
        }
        assert!(!in_range(&key_of(4)), "below the range");
        assert!(!in_range(&key_of(10)), "above the range");
    }

    #[test]
    fn a_multikey_descending_index_still_uses_only_one_end() {
        // The multikey rule is about the data, not the direction: different
        // array elements can satisfy each bound regardless of how the key is
        // encoded.
        let idx = [multikey(0, vec![IndexField::descending("n")])];
        let two_sided = plan(doc! { "n": { "$gte": 5, "$lte": 9 } }, &idx).unwrap();
        assert!(!two_sided.both_bounds);
        let lower_only = plan(doc! { "n": { "$gte": 5 } }, &idx).unwrap();
        assert_eq!(
            two_sided, lower_only,
            "multikey must not narrow past the value-space lower bound"
        );
    }

    #[test]
    fn a_descending_range_after_an_equality_prefix_is_planned() {
        // The compound shape the old fallback dropped: `{a: 1, n: {$gt: 5}}`
        // over (a asc, n desc) used only the equality prefix.
        let idx = [index(0, vec![IndexField::ascending("a"), IndexField::descending("n")])];
        let p = plan(doc! { "a": 1, "n": { "$gt": 5 } }, &idx).unwrap();
        assert_eq!(p.fields_used, 2, "the descending range must be used");
    }

    #[test]
    fn a_descending_equality_field_is_still_usable() {
        let idx = [index(0, vec![IndexField::descending("a")])];
        assert_eq!(plan(doc! { "a": 1 }, &idx).unwrap().fields_used, 1);
    }

    #[test]
    fn eq_null_is_usable_because_missing_fields_index_as_null() {
        let idx = [index(0, vec![IndexField::ascending("a")])];
        assert!(plan(doc! { "a": Bson::Null }, &idx).is_some());
    }

    #[test]
    fn the_upper_bound_reaches_past_longer_keys() {
        // A one-field equality on a two-field index must still find documents
        // whose key carries a second component.
        let idx = [index(0, vec![IndexField::ascending("a"), IndexField::ascending("b")])];
        let p = plan(doc! { "a": 1 }, &idx).unwrap();

        let longer = keyenc::encode_compound_ordered(&[
            (Bson::Int32(1), false),
            (Bson::String("zzz".into()), false),
        ])
        .unwrap();
        let (lower, upper) = bounds(&p);
        assert!(longer >= lower && longer <= upper, "a longer key must fall in range");
    }

    #[test]
    fn equal_values_across_numeric_types_produce_the_same_bounds() {
        let idx = [index(0, vec![IndexField::ascending("n")])];
        let a = plan(doc! { "n": 5i32 }, &idx).unwrap();
        let b = plan(doc! { "n": 5.0 }, &idx).unwrap();
        assert_eq!(a.ranges, b.ranges);
    }

    #[test]
    fn a_plan_is_exact_only_when_every_field_is_pinned() {
        // The flag the executor streams on. Wrong in the `true` direction and
        // an index-backed `find` hands back candidates out of `_id` order,
        // which a cursor would then page wrongly; wrong in the `false`
        // direction and it merely does more work. So the `true` cases are the
        // ones that must be precise.
        let single = [index(0, vec![IndexField::ascending("a")])];
        let compound = [index(0, vec![IndexField::ascending("a"), IndexField::ascending("b")])];

        assert!(plan(doc! { "a": 1 }, &single).unwrap().exact, "one field, one equality");
        assert!(plan(doc! { "a": { "$in": [1, 2] } }, &single).unwrap().exact, "probes");
        assert!(plan(doc! { "a": 1, "b": 2 }, &compound).unwrap().exact, "both pinned");
        assert!(
            plan(doc! { "a": 1, "b": { "$in": [2, 3] } }, &compound).unwrap().exact,
            "a $in on the last field behind an equality prefix"
        );

        assert!(!plan(doc! { "a": { "$gte": 1 } }, &single).unwrap().exact, "a range");
        assert!(
            !plan(doc! { "a": { "$gte": 1, "$lte": 5 } }, &single).unwrap().exact,
            "a two-sided range is still a range"
        );
        assert!(!plan(doc! { "a": 1 }, &compound).unwrap().exact, "a prefix leaves b free");
        assert!(
            !plan(doc! { "a": { "$in": [1, 2] } }, &compound).unwrap().exact,
            "probes on a prefix leave b free"
        );
        assert!(
            !plan(doc! { "a": 1, "b": { "$gt": 2 } }, &compound).unwrap().exact,
            "an equality prefix with a range after it"
        );
    }

    #[test]
    fn a_dollar_in_becomes_a_union_of_point_probes() {
        let idx = [index(0, vec![IndexField::ascending("a")])];
        let p = plan(doc! { "a": { "$in": [3, 7, 5] } }, &idx).expect("$in should be planned");
        assert_eq!(p.ranges.len(), 3, "one probe per value");
        assert_eq!(p.fields_used, 1);
        assert!(!p.both_bounds, "equality probes intersect nothing");
        // In key order, so the union scans the index monotonically.
        let probe_lowers: Vec<_> = p.ranges.iter().map(|(lo, _)| lo.into_owned()).collect();
        let mut sorted = probe_lowers.clone();
        sorted.sort();
        assert_eq!(probe_lowers, sorted);

        // Each probe must cover exactly its value: the key for 5 falls in one
        // probe's range and the key for 4 in none.
        let key_of = |n: i32| keyenc::encode_compound_ordered(&[(Bson::Int32(n), false)]).unwrap();
        let hit = |k: &Vec<u8>| p.ranges.iter().any(|(lo, hi)| **k >= *lo && **k <= *hi);
        assert!(hit(&key_of(5)));
        assert!(!hit(&key_of(4)));
    }

    #[test]
    fn duplicate_in_values_probe_once() {
        // `[5, 5.0]` is one value in two numeric spellings, and the index
        // collapses them to one key — so the plan must too, or the union
        // would scan the same range twice.
        let idx = [index(0, vec![IndexField::ascending("a")])];
        let p = plan(doc! { "a": { "$in": [5, 5.0, 5i64] } }, &idx).unwrap();
        assert_eq!(p.ranges.len(), 1, "one distinct value, one probe");
    }

    #[test]
    fn an_empty_in_list_plans_an_empty_union() {
        // `{a: {$in: []}}` matches nothing; zero probes answer it without
        // touching a single document.
        let idx = [index(0, vec![IndexField::ascending("a")])];
        let p = plan(doc! { "a": { "$in": [] } }, &idx).expect("still a plan");
        assert!(p.ranges.is_empty());
    }

    #[test]
    fn a_dollar_in_after_an_equality_prefix_probes_within_it() {
        // `{a: 1, b: {$in: [2, 3]}}` over (a, b): each probe carries the
        // prefix, so the union stays inside a == 1.
        let idx = [index(0, vec![IndexField::ascending("a"), IndexField::ascending("b")])];
        let p = plan(doc! { "a": 1, "b": { "$in": [2, 3] } }, &idx).unwrap();
        assert_eq!(p.ranges.len(), 2);
        assert_eq!(p.fields_used, 2);

        let key = |a: i32, b: i32| {
            keyenc::encode_compound_ordered(&[(Bson::Int32(a), false), (Bson::Int32(b), false)])
                .unwrap()
        };
        let hit = |k: &Vec<u8>| p.ranges.iter().any(|(lo, hi)| **k >= *lo && **k <= *hi);
        assert!(hit(&key(1, 2)));
        assert!(hit(&key(1, 3)));
        assert!(!hit(&key(2, 2)), "a different prefix value must fall outside every probe");
        assert!(!hit(&key(1, 4)), "a value not listed must fall outside every probe");
    }

    /// The ranges of a `$in` behind equalities, as they are when each whole key is encoded on its
    /// own, sorted and held once: whatever the directions, the types and the order of the list,
    /// for the plan of a read and for that of a count.
    #[test]
    fn the_probes_behind_a_prefix_are_the_whole_keys_in_order() {
        let mixed = [
            Bson::String("b".into()),
            Bson::Int32(7),
            Bson::String(String::new()),
            Bson::Double(7.0),
            Bson::Boolean(true),
            Bson::Int64(-3),
            Bson::String("b\0".into()),
            Bson::String("ba".into()),
            Bson::Double(0.5),
            Bson::Int32(7),
        ];
        let prefixes: [Vec<Bson>; 4] = [
            vec![],
            vec![Bson::String("x\0y".into())],
            vec![Bson::Int32(1), Bson::String("t".into())],
            vec![Bson::String(String::new()), Bson::Boolean(false)],
        ];
        let mut compared = 0;
        for prefix in &prefixes {
            for directions in 0..1u32 << (prefix.len() + 1) {
                let descending = |at: usize| directions >> at & 1 == 1;
                let name = |at: usize| format!("f{at}");
                let field = |at: usize| match descending(at) {
                    true => IndexField::descending(name(at)),
                    false => IndexField::ascending(name(at)),
                };
                // A field after the `$in`, so that a probe is a range of keys as well.
                for more in [0, 1] {
                    let idx = [index(0, (0..=prefix.len() + more).map(field).collect())];
                    let mut query: bson::Document =
                        prefix.iter().enumerate().map(|(at, v)| (name(at), v.clone())).collect();
                    query.insert(name(prefix.len()), doc! { "$in": mixed.to_vec() });

                    let mut whole: Vec<(Vec<u8>, Vec<u8>)> = mixed
                        .iter()
                        .map(|value| {
                            let components: Vec<(Bson, bool)> = prefix
                                .iter()
                                .chain([value])
                                .enumerate()
                                .map(|(at, v)| (v.clone(), descending(at)))
                                .collect();
                            let lower = keyenc::encode_compound_ordered(&components).unwrap();
                            (lower.clone(), [&lower[..], &[0xFF]].concat())
                        })
                        .collect();
                    whole.sort();
                    whole.dedup();
                    assert_eq!(whole.len(), 8, "7 is listed three times");

                    let filter = crate::filter::parse(&query).unwrap();
                    let read = choose(&filter, &idx).unwrap();
                    assert_eq!(read.exact, more == 0);
                    assert_eq!(read.fields_used, prefix.len() + 1);
                    let count = plan_covered_count(&filter, &idx).unwrap();
                    for ranges in [&read.ranges, &count.ranges] {
                        let told: Vec<_> = ranges
                            .iter()
                            .map(|(lower, upper)| (lower.into_owned(), upper.into_owned()))
                            .collect();
                        assert_eq!(told, whole, "{query} over {:?}", idx[0].fields);
                        compared += 1;
                    }
                }
            }
        }
        assert_eq!(compared, 4 * (2 + 4 + 8 + 8));
    }

    #[test]
    fn an_equality_on_the_same_field_beats_its_in() {
        // `{a: 5, a: {$in: [1, 2]}}` cannot be written literally in BSON, but
        // `$eq` alongside `$in` can. The equality is consumed by the prefix,
        // and the plan must be the single-point one, not a union.
        let idx = [index(0, vec![IndexField::ascending("a")])];
        let p = plan(doc! { "a": { "$eq": 5, "$in": [1, 2, 5] } }, &idx).unwrap();
        assert_eq!(p.ranges.len(), 1, "the equality prefix answers this alone");
    }

    // ---- Several bounds on one path: the intersection, whatever the order ----

    /// `{$and: [{a: first}, {a: second}]}` and the same two clauses swapped.
    fn both_orders(first: Bson, second: Bson) -> [bson::Document; 2] {
        [
            doc! { "$and": [ { "a": first.clone() }, { "a": second.clone() } ] },
            doc! { "$and": [ { "a": second }, { "a": first } ] },
        ]
    }

    /// Assert that both orders of two clauses plan exactly as `alone` does.
    fn plans_as(first: Bson, second: Bson, alone: bson::Document, indexes: &[IndexMeta]) {
        let expected = plan(alone.clone(), indexes).expect("the single clause plans");
        for query in both_orders(first, second) {
            assert_eq!(
                plan(query.clone(), indexes),
                Some(expected.clone()),
                "{query} should read the range {alone} reads"
            );
        }
    }

    fn ascending_and_descending(multikey_flag: bool) -> Vec<[IndexMeta; 1]> {
        [IndexField::ascending("a"), IndexField::descending("a")]
            .into_iter()
            .map(|f| [IndexMeta { multikey: multikey_flag, ..index(0, vec![f]) }])
            .collect()
    }

    #[test]
    fn two_lower_bounds_keep_the_higher() {
        for multikey_flag in [false, true] {
            for idx in ascending_and_descending(multikey_flag) {
                plans_as(
                    doc! { "$gt": 5 }.into(),
                    doc! { "$gt": 0 }.into(),
                    doc! { "a": { "$gt": 5 } },
                    &idx,
                );
                plans_as(
                    doc! { "$gte": 5 }.into(),
                    doc! { "$gt": 4.5 }.into(),
                    doc! { "a": { "$gte": 5 } },
                    &idx,
                );
            }
        }
    }

    #[test]
    fn two_upper_bounds_keep_the_lower() {
        for multikey_flag in [false, true] {
            for idx in ascending_and_descending(multikey_flag) {
                plans_as(
                    doc! { "$lt": 5 }.into(),
                    doc! { "$lt": 9 }.into(),
                    doc! { "a": { "$lt": 5 } },
                    &idx,
                );
                plans_as(
                    doc! { "$lte": 5 }.into(),
                    doc! { "$lt": 5.5 }.into(),
                    doc! { "a": { "$lte": 5 } },
                    &idx,
                );
            }
        }
    }

    #[test]
    fn both_ends_intersect_across_clauses() {
        // `{$gt: 0, $lt: 9}` and `{$gt: 3, $lt: 20}` on an index that has
        // never seen an array: `[3, 9]`. On a multikey one the upper end is
        // not used at all, and the lower is still the higher of the two.
        for idx in ascending_and_descending(false) {
            for query in
                both_orders(doc! { "$gt": 0, "$lt": 9 }.into(), doc! { "$gt": 3, "$lt": 20 }.into())
            {
                let expected = plan(doc! { "a": { "$gt": 3, "$lt": 9 } }, &idx).unwrap();
                assert!(expected.both_bounds);
                assert_eq!(plan(query, &idx), Some(expected));
            }
        }
        for idx in ascending_and_descending(true) {
            plans_as(
                doc! { "$gt": 0, "$lt": 9 }.into(),
                doc! { "$gt": 3, "$lt": 20 }.into(),
                doc! { "a": { "$gt": 3 } },
                &idx,
            );
        }
    }

    #[test]
    fn an_exclusive_and_an_inclusive_bound_on_one_value_read_the_same_range() {
        // The key range is inclusive either way, so neither is tighter.
        for multikey_flag in [false, true] {
            for idx in ascending_and_descending(multikey_flag) {
                plans_as(
                    doc! { "$gt": 5 }.into(),
                    doc! { "$gte": 5 }.into(),
                    doc! { "a": { "$gte": 5 } },
                    &idx,
                );
                plans_as(
                    doc! { "$lt": 5.0 }.into(),
                    doc! { "$lte": 5_i64 }.into(),
                    doc! { "a": { "$lte": 5 } },
                    &idx,
                );
            }
        }
    }

    #[test]
    fn bounds_of_different_types_keep_the_later_in_key_order() {
        // A number sorts below a string, so `"a"` is the higher lower bound
        // and `5` the lower upper bound. Either range still holds every
        // document both clauses match: a scalar cannot satisfy two type
        // groups at once, and an array that does it with two elements is on
        // a multikey index, which uses one end only.
        for multikey_flag in [false, true] {
            for idx in ascending_and_descending(multikey_flag) {
                plans_as(
                    doc! { "$gt": 5 }.into(),
                    doc! { "$gt": "a" }.into(),
                    doc! { "a": { "$gt": "a" } },
                    &idx,
                );
                plans_as(
                    doc! { "$lt": 5 }.into(),
                    doc! { "$lt": "a" }.into(),
                    doc! { "a": { "$lt": 5 } },
                    &idx,
                );
            }
        }
    }

    #[test]
    fn an_equality_beats_any_range_on_its_path() {
        for idx in ascending_and_descending(false) {
            plans_as(5.into(), doc! { "$gt": 0 }.into(), doc! { "a": 5 }, &idx);
            plans_as(5.into(), doc! { "$gt": 9 }.into(), doc! { "a": 5 }, &idx);
        }
    }

    #[test]
    fn an_in_beats_any_range_on_its_path() {
        for idx in ascending_and_descending(false) {
            plans_as(
                doc! { "$in": [1, 5] }.into(),
                doc! { "$gt": 3 }.into(),
                doc! { "a": { "$in": [1, 5] } },
                &idx,
            );
        }
    }

    #[test]
    fn an_empty_intersection_plans_a_range_that_holds_no_key() {
        // `$gt: 10` and `$lt: 5`: nothing can match. On an index that has
        // never seen an array the range runs from 10 down to 5, which holds
        // no key — and the plan still says it intersected, so the scan
        // re-checks the multikey flag in its own snapshot.
        let idx = [index(0, vec![IndexField::ascending("a")])];
        for query in both_orders(doc! { "$gt": 10 }.into(), doc! { "$lt": 5 }.into()) {
            let p = plan(query, &idx).unwrap();
            assert!(p.both_bounds);
            let (lower, upper) = bounds(&p);
            assert!(lower > upper, "an empty intersection must be an empty range");
            for v in [0, 5, 7, 10, 11] {
                let key = keyenc::encode(&Bson::Int32(v)).unwrap();
                assert!(!(key >= lower && key <= upper), "{v} lies in an empty range");
            }
        }
        // A multikey index cannot conclude that: `{a: [11, 0]}` matches both.
        let idx = [multikey(0, vec![IndexField::ascending("a")])];
        plans_as(
            doc! { "$gt": 10 }.into(),
            doc! { "$lt": 5 }.into(),
            doc! { "a": { "$gt": 10 } },
            &idx,
        );
    }

    #[test]
    fn a_range_after_an_equality_prefix_is_intersected_too() {
        let idx = [index(0, vec![IndexField::ascending("b"), IndexField::ascending("a")])];
        let expected = plan(doc! { "b": 1, "a": { "$gt": 5, "$lt": 9 } }, &idx).unwrap();
        for query in [
            doc! { "b": 1, "$and": [ { "a": { "$gt": 0, "$lt": 9 } }, { "a": { "$gt": 5 } } ] },
            doc! { "$and": [ { "a": { "$gt": 5 } }, { "b": 1 }, { "a": { "$lt": 9, "$gt": 0 } } ] },
        ] {
            assert_eq!(plan(query, &idx), Some(expected.clone()));
        }
    }

    #[test]
    fn a_clause_holding_an_expr_does_not_widen_the_range() {
        // The shape a review found reading 6 entries at one commit and 8 at
        // the next: parsing moves the clause holding `$expr` after the other,
        // so with the first bound winning, `$gt: 0` decided the range.
        let idx = [multikey(0, vec![IndexField::ascending("a")])];
        let narrow = doc! { "$gt": 5, "$elemMatch": { "$expr": { "$gte": ["$x", 0] } } };
        plans_as(narrow.into(), doc! { "$gt": 0 }.into(), doc! { "a": { "$gt": 5 } }, &idx);
    }
}

/// ADR-183: a partial index is used only for a query whose every match it
/// holds, judged through the planner's own `containment_predicates`.
///
/// **A `Decimal128` included, on every side** (ADR-238): the canonical order
/// places a decimal by its exact value, so `implies` is sound for a decimal
/// document value, a decimal query operand and a decimal partial-filter bound,
/// and a partial index holds exactly what its filter `selects`. Through schema
/// 4 the order ranked a decimal equal to every number, `Eq(5)` and `Eq(6)` both
/// held on one, and only ADR-185's widening of what the index held made the
/// end-to-end property sound; these corpora left decimals out for that reason.
/// They hold them now, and `partial_containment.rs` is the end-to-end
/// differential over many more.
#[cfg(test)]
mod containment_is_sound {
    use super::*;
    use bson::{Binary, Document, doc, spec::BinarySubtype};

    fn values() -> Vec<Option<Bson>> {
        vec![
            None,
            Some(Bson::Null),
            Some(5.into()),
            Some(6.into()),
            Some(Bson::Int64(5)),
            Some(7.5.into()),
            Some("x".into()),
            Some("".into()),
            Some(Bson::Array(vec![])),
            Some(Bson::Array(vec![1.into(), 2.into()])),
            Some(Bson::Array(vec![Bson::Array(vec![1.into(), 2.into()])])),
            Some(Bson::Array(vec![5.into()])),
            Some(Bson::Array(vec![1.into(), "x".into()])),
            Some(Bson::Array(vec![Bson::Null])),
            Some(doc! {"a": 1}.into()),
            Some(Bson::Array(vec![doc! {"a": 1}.into()])),
            Some(Bson::Binary(Binary { subtype: BinarySubtype::Generic, bytes: vec![1, 2] })),
            Some(true.into()),
            Some(Bson::DateTime(bson::DateTime::from_millis(1_000))),
            // Decimals (ADR-238): equal to 5 in another cohort, between the
            // integers, on each side of the double 0.1, past every double,
            // a special, and inside an array and a document.
            Some(dec("5.0")),
            Some(dec("5.5")),
            Some(dec("0.1")),
            Some(Bson::Double(0.1)),
            Some(dec("0.1000000000000000055511151231257828")),
            Some(dec("1E+400")),
            Some(dec("NaN")),
            Some(Bson::Array(vec![dec("1"), dec("6")])),
            Some(doc! {"a": dec("1.00")}.into()),
        ]
    }

    fn dec(text: &str) -> Bson {
        Bson::Decimal128(text.parse().unwrap())
    }

    fn doc_with(k: &Option<Bson>) -> Document {
        let mut d = doc! {"_id": 1};
        if let Some(v) = k {
            d.insert("k", v.clone());
        }
        d
    }

    fn filters() -> Vec<Document> {
        let bin = Bson::Binary(Binary { subtype: BinarySubtype::Generic, bytes: vec![1, 2] });
        vec![
            doc! {"k": 5},
            doc! {"k": [1, 2]},
            doc! {"k": null},
            doc! {"k": {"$exists": true}},
            doc! {"k": {"$gt": 5}},
            doc! {"k": {"$gte": 5}},
            doc! {"k": {"$lt": 5}},
            doc! {"k": {"$lte": 5}},
            doc! {"k": "x"},
            doc! {"k": {"a": 1}},
            doc! {"k": {"$gt": [1]}},
            doc! {"k": {"$lt": "z"}},
            doc! {"k": bin},
            doc! {"k.a": 1},
            doc! {"k": [5]},
            // Decimal bounds (ADR-238).
            doc! {"k": dec("5.00")},
            doc! {"k": {"$gt": dec("5.0")}},
            doc! {"k": {"$gte": dec("5.5")}},
            doc! {"k": {"$lt": dec("0.1")}},
            doc! {"k": {"$lte": dec("0.1")}},
            doc! {"k.a": dec("1")},
        ]
    }

    fn queries() -> Vec<Document> {
        let mut q = filters();
        q.extend([
            doc! {"k": 6},
            doc! {"k": {"$gt": 6}},
            doc! {"k": {"$gt": "a"}},
            doc! {"k": {"$lt": 3}},
            doc! {"k": {"$gte": [1]}},
            doc! {"k": "a"},
            // Decimal operands against integer and decimal bounds, at and
            // either side of each.
            doc! {"k": dec("6")},
            doc! {"k": dec("5.000000000000000000000000000000001")},
            doc! {"k": {"$gt": dec("5.5")}},
            doc! {"k": {"$gte": dec("5")}},
            doc! {"k": {"$lt": Bson::Double(0.1)}},
            doc! {"k": {"$lt": dec("0.0999")}},
            doc! {"k": {"$lte": dec("0.1000000000000000055511151231257827")}},
            doc! {"k": {"$gt": dec("1E+400")}},
            doc! {"k.a": 1.0},
        ]);
        q
    }

    /// Whether `filter`'s index may be used for `query` and then misses `doc`.
    fn misses(filter: &Document, query: &Document, doc: &Document) -> bool {
        let index = kimmy_core::PartialFilter::parse(filter).unwrap();
        let query = crate::filter::parse(query).unwrap();
        index.covered_by(&containment_predicates(&query))
            && crate::filter::matches(&query, doc).unwrap()
            && !index.selects(doc)
    }

    #[test]
    fn no_filter_is_used_for_a_query_it_does_not_contain() {
        let holds = |d: &Document| kimmy_core::holds_decimal128(&Bson::Document(d.clone()));
        let (mut used, mut decimal_bound_used, mut decimal_matched) = (0usize, 0usize, 0usize);
        for f in filters() {
            let index = kimmy_core::PartialFilter::parse(&f).unwrap();
            for q in queries() {
                let parsed = crate::filter::parse(&q).unwrap();
                if !index.covered_by(&containment_predicates(&parsed)) {
                    continue;
                }
                used += 1;
                decimal_bound_used += usize::from(holds(&f));
                for v in values() {
                    let d = doc_with(&v);
                    assert!(!misses(&f, &q, &d), "index {f} used for {q} misses {d}");
                    decimal_matched +=
                        usize::from(holds(&d) && crate::filter::matches(&parsed, &d).unwrap());
                }
            }
        }
        assert!(used > 100, "premise: the corpus lets the planner use a partial index: {used}");
        assert!(decimal_bound_used > 20, "premise: a decimal bound is used: {decimal_bound_used}");
        // The floor was 150. The Decimal128 NaN of the corpus no longer answers the eight
        // upper-bound queries (a NaN is ordered against no number in a comparison, q7s3a0187 and
        // q7s3a0222), so the count is 145 (observed); the soundness loop above is unchanged.
        assert!(decimal_matched > 140, "premise: decimal documents match: {decimal_matched}");
    }

    #[test]
    fn the_uses_that_missed_documents_before_adr_183_do_not() {
        // Each found by a differential through this planner: a partial index
        // used for a query, missing a document the query returns.
        let arr = |v: Vec<Bson>| Bson::Array(v);
        let cases: Vec<(Document, Document, Bson)> = vec![
            // Whole-array equality.
            (doc! {"k": [1, 2]}, doc! {"k": [1, 2]}, arr(vec![1.into(), 2.into()])),
            (doc! {"k": [5]}, doc! {"k": [5]}, arr(vec![5.into()])),
            // `$exists` on an empty array.
            (doc! {"k": {"$exists": true}}, doc! {"k": {"$exists": true}}, arr(vec![])),
            // Containment across type brackets.
            (doc! {"k": {"$gt": 5}}, doc! {"k": [1, 2]}, arr(vec![1.into(), 2.into()])),
            (doc! {"k": {"$gt": 5}}, doc! {"k": {"$gt": [1]}}, arr(vec![1.into(), 2.into()])),
            (doc! {"k": {"$gt": 5}}, doc! {"k": {"$gt": [1]}}, arr(vec![5.into()])),
            (doc! {"k": {"$gt": 5}}, doc! {"k": [5]}, arr(vec![5.into()])),
            (doc! {"k": {"$gt": 5}}, doc! {"k": {"$gte": [1]}}, arr(vec![1.into(), 2.into()])),
            (doc! {"k": {"$gt": 5}}, doc! {"k": {"$gte": [1]}}, arr(vec![5.into()])),
            (doc! {"k": {"$gte": 5}}, doc! {"k": [1, 2]}, arr(vec![1.into(), 2.into()])),
            (doc! {"k": {"$gte": 5}}, doc! {"k": {"$gt": [1]}}, arr(vec![1.into(), 2.into()])),
            (doc! {"k": {"$gte": 5}}, doc! {"k": {"$gte": [1]}}, arr(vec![1.into(), 2.into()])),
            // Array bounds.
            (doc! {"k": {"$gt": [1]}}, doc! {"k": [1, 2]}, arr(vec![1.into(), 2.into()])),
            (doc! {"k": {"$gt": [1]}}, doc! {"k": {"$gt": [1]}}, arr(vec![1.into(), 2.into()])),
            (doc! {"k": {"$gt": [1]}}, doc! {"k": {"$gt": [1]}}, arr(vec![5.into()])),
            (doc! {"k": {"$gt": [1]}}, doc! {"k": {"$gt": [1]}}, arr(vec![1.into(), "x".into()])),
            (doc! {"k": {"$gt": [1]}}, doc! {"k": {"$gt": [1]}}, arr(vec![doc! {"a": 1}.into()])),
            (doc! {"k": {"$gt": [1]}}, doc! {"k": [5]}, arr(vec![5.into()])),
        ];
        assert_eq!(cases.len(), 18);
        for (filter, query, k) in cases {
            let d = doc! {"_id": 1, "k": k};
            assert!(!misses(&filter, &query, &d), "index {filter} used for {query} misses {d}");
        }
    }
}

#[cfg(test)]
mod sort_plan_tests {
    use bson::doc;
    use kimmy_core::IndexField;

    use super::*;

    fn index(id: u32, fields: Vec<IndexField>) -> IndexMeta {
        IndexMeta {
            id,
            name: IndexMeta::default_name(&fields),
            fields,
            unique: false,
            enforcement: Default::default(),
            multikey: false,
            expire_after_secs: None,
            partial_filter: None,
            created: None,
        }
    }

    fn multikey(id: u32, fields: Vec<IndexField>) -> IndexMeta {
        IndexMeta { multikey: true, ..index(id, fields) }
    }

    fn sort_plan(
        query: bson::Document,
        sort: bson::Document,
        indexes: &[IndexMeta],
    ) -> Option<IndexPlan> {
        let filter = crate::filter::parse(&query).unwrap();
        let sort_keys = crate::shape::parse_sort(&sort).unwrap();
        choose_for_sort(&filter, &sort_keys, indexes)
    }

    fn field(path: &str, descending: bool) -> IndexField {
        IndexField { path: path.into(), descending }
    }

    #[test]
    fn sort_plan_matches_forward_and_reverse_single_field() {
        let indexes = [index(1, vec![field("createdAt", false)])];

        let asc = sort_plan(doc! {}, doc! { "createdAt": 1 }, &indexes).expect("asc plan");
        assert_eq!(asc.fields_used, 0);
        assert_eq!(asc.sort_order, Some(IndexSortOrder { reverse: false, tie_descending: false }));

        let desc = sort_plan(doc! {}, doc! { "createdAt": -1 }, &indexes).expect("desc plan");
        assert_eq!(desc.fields_used, 0);
        assert_eq!(desc.sort_order, Some(IndexSortOrder { reverse: true, tie_descending: false }));

        let desc_id_desc = sort_plan(doc! {}, doc! { "createdAt": -1, "_id": -1 }, &indexes)
            .expect("desc with _id desc");
        assert_eq!(
            desc_id_desc.sort_order,
            Some(IndexSortOrder { reverse: true, tie_descending: true })
        );

        let asc_id_desc = sort_plan(doc! {}, doc! { "createdAt": 1, "_id": -1 }, &indexes)
            .expect("asc with _id desc");
        assert_eq!(
            asc_id_desc.sort_order,
            Some(IndexSortOrder { reverse: false, tie_descending: true })
        );
    }

    #[test]
    fn sort_plan_handles_compound_esr_and_mixed_directions() {
        let indexes =
            [index(1, vec![field("tenant", false), field("score", true), field("name", false)])];

        // Equality prefix on `tenant`, exact match on remaining directions.
        let fwd = sort_plan(doc! { "tenant": "acme" }, doc! { "score": -1, "name": 1 }, &indexes)
            .expect("esr forward");
        assert_eq!(fwd.fields_used, 1);
        assert_eq!(fwd.sort_order, Some(IndexSortOrder { reverse: false, tie_descending: false }));

        // Uniformly flipped remaining directions => reverse scan.
        let rev = sort_plan(doc! { "tenant": "acme" }, doc! { "score": 1, "name": -1 }, &indexes)
            .expect("esr reverse");
        assert_eq!(rev.fields_used, 1);
        assert_eq!(rev.sort_order, Some(IndexSortOrder { reverse: true, tie_descending: false }));

        // Non-uniform flip => still uses index for `tenant`, but cannot satisfy sort.
        let mixed =
            sort_plan(doc! { "tenant": "acme" }, doc! { "score": -1, "name": -1 }, &indexes)
                .expect("esr filter only");
        assert_eq!(mixed.fields_used, 1);
        assert_eq!(mixed.sort_order, None);

        // Sort naming the equality-pinned field first still works because `tenant` is constant.
        let pinned_in_sort = sort_plan(
            doc! { "tenant": "acme" },
            doc! { "tenant": -1, "score": -1, "name": 1 },
            &indexes,
        )
        .expect("pinned sort key stripped");
        assert_eq!(
            pinned_in_sort.sort_order,
            Some(IndexSortOrder { reverse: false, tie_descending: false })
        );
    }

    #[test]
    fn sort_plan_handles_range_and_in_on_sort_field() {
        let indexes =
            [index(1, vec![field("tenant", false), field("cat", false), field("ts", true)])];

        // `$in` on `cat` with sort starting at `cat`: union probes are sorted by `cat`.
        let in_sorted = sort_plan(
            doc! { "tenant": "a", "cat": { "$in": ["x", "y"] } },
            doc! { "cat": 1, "ts": -1 },
            &indexes,
        )
        .expect("in sorted");
        assert_eq!(in_sorted.fields_used, 2);
        assert_eq!(in_sorted.ranges.len(), 2);
        assert_eq!(
            in_sorted.sort_order,
            Some(IndexSortOrder { reverse: false, tie_descending: false })
        );

        // `$in` on `cat` with sort skipping `cat` => cannot satisfy sort!
        let in_skip = sort_plan(
            doc! { "tenant": "a", "cat": { "$in": ["x", "y"] } },
            doc! { "ts": -1 },
            &indexes,
        )
        .expect("in filter only");
        assert_eq!(in_skip.fields_used, 2);
        assert_eq!(in_skip.sort_order, None);

        // Range on trailing sort field still delivers sort order.
        let two_field = [index(2, vec![field("tenant", false), field("ts", true)])];
        let ranged = sort_plan(
            doc! { "tenant": "a", "ts": { "$gte": 10, "$lte": 50 } },
            doc! { "ts": -1 },
            &two_field,
        )
        .expect("ranged sort");
        assert_eq!(ranged.fields_used, 2);
        assert!(ranged.both_bounds);
        assert_eq!(
            ranged.sort_order,
            Some(IndexSortOrder { reverse: false, tie_descending: false })
        );
    }

    #[test]
    fn sort_plan_rejects_uncovered_trailing_field_multikey_partial_and_positions() {
        // Compound index `{ a: 1, b: 1 }` must not answer `sort: { a: 1 }` because `b` would
        // break ties on `a` ahead of `_id`.
        let compound = [index(1, vec![field("a", false), field("b", false)])];
        assert_eq!(sort_plan(doc! {}, doc! { "a": 1 }, &compound), None);

        // Unless `_id` sits immediately after `a` in the index.
        let with_id = [index(2, vec![field("a", false), field("_id", false), field("b", false)])];
        let p = sort_plan(doc! {}, doc! { "a": 1 }, &with_id).expect("explicit _id covers ties");
        assert_eq!(p.sort_order, Some(IndexSortOrder { reverse: false, tie_descending: false }));

        // Multikey index is never chosen for index-ordered sort.
        let mk = [multikey(3, vec![field("tags", false)])];
        assert_eq!(sort_plan(doc! {}, doc! { "tags": 1 }, &mk), None);
        let mk_filtered = sort_plan(doc! { "tags": "rust" }, doc! { "tags": 1 }, &mk)
            .expect("multikey still answers filter");
        assert_eq!(mk_filtered.sort_order, None);

        // Partial index is never chosen on an empty filter.
        let partial = [IndexMeta {
            partial_filter: Some(doc! { "active": true }),
            ..index(4, vec![field("ts", true)])
        }];
        assert_eq!(sort_plan(doc! {}, doc! { "ts": -1 }, &partial), None);
        let partial_ok = sort_plan(doc! { "active": true }, doc! { "ts": -1 }, &partial)
            .expect("partial index proven by filter");
        assert_eq!(
            partial_ok.sort_order,
            Some(IndexSortOrder { reverse: false, tie_descending: false })
        );

        // Positioned sort path falls back so 16746 is checked on documents.
        let pos = [index(5, vec![field("a.0", false)])];
        assert_eq!(sort_plan(doc! {}, doc! { "a.0": 1 }, &pos), None);
    }

    #[test]
    fn sort_plan_prefers_selective_filter_and_breaks_ties_by_sort_order() {
        let status_only = index(1, vec![field("status", false)]);
        let status_ts = index(2, vec![field("status", false), field("ts", true)]);
        let ts_only = index(3, vec![field("ts", true)]);

        // Same `fields_used` (1): ESR index wins over filter-only index.
        let chosen = sort_plan(
            doc! { "status": "open" },
            doc! { "ts": -1 },
            &[status_only.clone(), status_ts.clone()],
        )
        .expect("esr wins");
        assert_eq!(chosen.index_id, status_ts.id);
        assert!(chosen.sort_order.is_some());

        // Filter index (fields_used = 1) beats unfiltered sort index (fields_used = 0).
        let selective = sort_plan(
            doc! { "status": "open" },
            doc! { "ts": -1 },
            &[status_only, ts_only.clone()],
        )
        .expect("selective wins");
        assert_eq!(selective.index_id, 1);
        assert_eq!(selective.sort_order, None);

        // No filter index: unfiltered sort index beats collection scan.
        let fallback_sort =
            sort_plan(doc! { "status": "open" }, doc! { "ts": -1 }, &[ts_only]).expect("sort scan");
        assert_eq!(fallback_sort.index_id, 3);
        assert_eq!(fallback_sort.fields_used, 0);
        assert!(fallback_sort.sort_order.is_some());
    }

    #[test]
    fn sort_plan_rejects_sort_keys_after_id() {
        let ts_idx = [index(1, vec![field("ts", false)])];
        let ax_idx = [index(2, vec![field("a.x", false)])];

        // Unfiltered sort with keys after `_id`: must not index-order.
        assert_eq!(sort_plan(doc! {}, doc! { "ts": 1, "_id": 1, "p": 1, "q": 1 }, &ts_idx), None);

        // Filtered equality prefix with keys after `_id`: filter index may be kept,
        // but `sort_order` must be `None` so in-memory sorting checks post-`_id` keys.
        let filtered = sort_plan(doc! { "ts": 10i64 }, doc! { "_id": 1, "p": 1, "q": 1 }, &ts_idx)
            .expect("filter index still usable");
        assert_eq!(filtered.sort_order, None);

        // Even a single key after `_id` (e.g., paired with an earlier single-element array field)
        // must disable index-ordered sorting.
        assert_eq!(sort_plan(doc! {}, doc! { "a.x": 1, "_id": 1, "p": 1 }, &ax_idx), None);

        // Duplicate key after `_id` (passed directly as `SortKey`s) also disables index-ordered
        // sorting.
        let dup_after_id = [
            crate::shape::SortKey::new("ts", false),
            crate::shape::SortKey::new("_id", false),
            crate::shape::SortKey::new("ts", false),
        ];
        assert_eq!(choose_for_sort(&Filter::AlwaysTrue, &dup_after_id, &ts_idx), None);
    }

    #[test]
    fn sort_plan_prefers_native_tie_direction_over_flip_ties() {
        let ts_asc = index(1, vec![field("ts", false)]);
        let ts_desc = index(2, vec![field("ts", true)]);

        // For `sort: { ts: -1 }` (implicit `_id: 1`):
        // - `{ ts: 1 }` requires `reverse: true, tie_descending: false` (flip_ties).
        // - `{ ts: -1 }` runs `reverse: false, tie_descending: false` (single-pass forward).
        // Even when `{ ts: 1 }` is listed first, `{ ts: -1 }` must win.
        let chosen = sort_plan(doc! {}, doc! { "ts": -1 }, &[ts_asc.clone(), ts_desc.clone()])
            .expect("native direction wins");
        assert_eq!(chosen.index_id, ts_desc.id);
        assert_eq!(
            chosen.sort_order,
            Some(IndexSortOrder { reverse: false, tie_descending: false })
        );

        // Symmetric check for `sort: { ts: 1, _id: -1 }`:
        // - `{ ts: 1 }` requires `reverse: false, tie_descending: true` (flip_ties).
        // - `{ ts: -1 }` runs `reverse: true, tie_descending: true` (single-pass reverse).
        let chosen_rev = sort_plan(doc! {}, doc! { "ts": 1, "_id": -1 }, &[ts_asc, ts_desc])
            .expect("native reverse direction wins");
        assert_eq!(chosen_rev.index_id, 2);
        assert_eq!(
            chosen_rev.sort_order,
            Some(IndexSortOrder { reverse: true, tie_descending: true })
        );
    }

    // -----------------------------------------------------------------------
    // Covered count planning
    // -----------------------------------------------------------------------

    fn covered(query: bson::Document, indexes: &[IndexMeta]) -> Option<CoveredCountPlan> {
        plan_covered_count(&crate::filter::parse(&query).unwrap(), indexes)
    }

    #[test]
    fn covered_count_plans_exact_eq_in_and_ranges_and_rejects_residuals() {
        let idx_a = index(1, vec![field("a", false)]);
        let idx_ab = index(2, vec![field("a", false), field("b", false)]);
        let idx_ab_desc = index(3, vec![field("a", false), field("b", true)]);

        // Single equality prefers narrower index `(a)` over `(a, b)`.
        let p = covered(doc! { "a": 5 }, &[idx_ab.clone(), idx_a.clone()]).expect("covered");
        assert_eq!(p.index_id, 1);
        assert_eq!(p.fields_used, 1);
        assert_eq!(p.ranges.len(), 1);

        // Prefix-only equality on compound index when only `(a, b)` exists.
        let p = covered(doc! { "a": 5 }, std::slice::from_ref(&idx_ab)).expect("prefix covered");
        assert_eq!(p.index_id, 2);
        assert_eq!(p.fields_used, 1);
        assert_eq!(p.ranges.len(), 1);

        // Residual clause on unindexed field is rejected.
        assert_eq!(covered(doc! { "a": 5, "c": 1 }, &[idx_a.clone(), idx_ab.clone()]), None);

        // Non-contiguous trailing field is rejected.
        let idx_abc = index(4, vec![field("a", false), field("b", false), field("c", false)]);
        assert_eq!(covered(doc! { "a": 5, "c": 1 }, &[idx_abc]), None);

        // `$in` deduplicates cross-type numeric duplicates (`3`, `3i64`, `3.0`).
        let p = covered(
            doc! { "a": { "$in": [3i32, 3i64, 3.0f64, 7i32] } },
            std::slice::from_ref(&idx_a),
        )
        .expect("covered $in");
        assert_eq!(p.ranges.len(), 2, "numeric duplicates must collapse to one probe");

        // Empty `$in` yields a covered plan with zero ranges (-> count 0).
        let p =
            covered(doc! { "a": { "$in": [] } }, std::slice::from_ref(&idx_a)).expect("empty $in");
        assert!(p.ranges.is_empty());

        // Contradictory range bounds yield empty ranges (-> count 0).
        let p = covered(doc! { "a": { "$gt": 5, "$lt": 3 } }, std::slice::from_ref(&idx_a))
            .expect("empty");
        assert!(p.ranges.is_empty());
        let p = covered(doc! { "a": { "$gte": 5, "$lt": 5 } }, std::slice::from_ref(&idx_a))
            .expect("empty");
        assert!(p.ranges.is_empty());
        let p = covered(doc! { "a": { "$gt": 5, "$lte": 5 } }, std::slice::from_ref(&idx_a))
            .expect("empty");
        assert!(p.ranges.is_empty());
        // Single-point inclusive range `[$gte: 5, $lte: 5]` is non-empty.
        let p = covered(doc! { "a": { "$gte": 5, "$lte": 5 } }, std::slice::from_ref(&idx_a))
            .expect("point");
        assert_eq!(p.ranges.len(), 1);

        // Compound equality prefix + descending range.
        let p = covered(doc! { "a": 1, "b": { "$gt": 10, "$lte": 20 } }, &[idx_ab_desc])
            .expect("compound desc range");
        assert_eq!(p.fields_used, 2);
        assert_eq!(p.ranges.len(), 1);
        assert!(p.ranges.at(0).0 < p.ranges.at(0).1);
    }

    #[test]
    fn covered_count_rejects_unsafe_types_nan_ranges_multikey_and_operators() {
        let idx_a = index(1, vec![field("a", false)]);
        let mk_a = multikey(2, vec![field("a", false)]);
        let only_a = std::slice::from_ref(&idx_a);

        // Unfiltered `{}` is handled by `live_count`, not covered index count.
        assert_eq!(covered(doc! {}, only_a), None);
        // Multikey index is never eligible.
        assert_eq!(covered(doc! { "a": 1 }, &[mk_a]), None);

        // Forbidden operand types: Null, Document, Array, MinKey, MaxKey, Regex.
        assert_eq!(covered(doc! { "a": Bson::Null }, only_a), None);
        assert_eq!(covered(doc! { "a": { "$in": [1, Bson::Null] } }, only_a), None);
        assert_eq!(covered(doc! { "a": { "$eq": { "x": 1 } } }, only_a), None);
        assert_eq!(covered(doc! { "a": { "$eq": [1, 2] } }, only_a), None);
        assert_eq!(covered(doc! { "a": Bson::MinKey }, only_a), None);
        assert_eq!(covered(doc! { "a": Bson::MaxKey }, only_a), None);
        assert_eq!(covered(doc! { "a": { "$gt": Bson::MinKey } }, only_a), None);
        assert_eq!(covered(doc! { "a": { "$lte": Bson::MaxKey } }, only_a), None);
        assert_eq!(covered(doc! { "a": { "$gte": Bson::Null } }, only_a), None);

        // NaN is allowed in `Eq`/`In`, forbidden in ranges.
        assert!(covered(doc! { "a": f64::NAN }, only_a).is_some());
        assert!(covered(doc! { "a": { "$in": [f64::NAN, 1] } }, only_a).is_some());
        assert_eq!(covered(doc! { "a": { "$gt": f64::NAN } }, only_a), None);
        assert_eq!(covered(doc! { "a": { "$lte": f64::NAN } }, only_a), None);
        let dec_nan: bson::Decimal128 = "NaN".parse().unwrap();
        assert!(covered(doc! { "a": dec_nan }, only_a).is_some());
        assert_eq!(covered(doc! { "a": { "$gte": dec_nan } }, only_a), None);

        // Cross-type-group range bounds bail safely.
        assert_eq!(covered(doc! { "a": { "$gt": 5, "$lt": "z" } }, only_a), None);

        // Disallowed operators: `$ne`, `$exists`, `$type`, `$or`, `$nor`, `$not`, `$regex`.
        assert_eq!(covered(doc! { "a": { "$ne": 1 } }, only_a), None);
        assert_eq!(covered(doc! { "a": { "$exists": true } }, only_a), None);
        assert_eq!(covered(doc! { "a": { "$type": "int" } }, only_a), None);
        assert_eq!(covered(doc! { "$or": [{ "a": 1 }, { "a": 2 }] }, only_a), None);
        assert_eq!(covered(doc! { "a": { "$not": { "$eq": 1 } } }, only_a), None);
        assert_eq!(covered(doc! { "a": { "$regex": "^foo" } }, only_a), None);
    }

    #[test]
    fn covered_count_respects_partial_index_containment() {
        let partial = IndexMeta {
            partial_filter: Some(doc! { "a": { "$gt": 0 } }),
            ..index(1, vec![field("a", false)])
        };
        let only_partial = std::slice::from_ref(&partial);
        // Contained by partial filter AND fully covered by index fields -> eligible.
        assert!(covered(doc! { "a": 5 }, only_partial).is_some());
        assert!(covered(doc! { "a": { "$gte": 10 } }, only_partial).is_some());
        // Not contained by partial filter -> rejected.
        assert_eq!(covered(doc! { "a": -1 }, only_partial), None);
        assert_eq!(covered(doc! { "a": { "$lt": 5 } }, only_partial), None);
    }

    #[test]
    fn covered_count_range_bounds_match_canonical_keys_in_both_directions() {
        // Verify that one-sided and two-sided clamped ranges accept and exclude
        // exact boundary keys (including NaN exclusion on numbers, open type-tag
        // boundaries on strings/binaries, and exact min/max clamping on ObjectId
        // and Timestamp) for both ascending and descending key and trailing fields.
        for desc in [false, true] {
            for tail_desc in [false, true] {
                let idx = index(1, vec![field("k", desc), field("tail", tail_desc)]);
                let only_idx = std::slice::from_ref(&idx);
                let encode_key = |v: Bson, tail: Bson| {
                    keyenc::encode_compound_ordered(&[(v, desc), (tail, tail_desc)]).unwrap()
                };
                let in_range = |plan: &CoveredCountPlan, v: Bson, tail: Bson| {
                    let k = encode_key(v, tail);
                    plan.ranges.iter().any(|(lo, hi)| *k >= *lo && *k < *hi)
                };
                // A descending `MinKey` tail starts with `!TAG_MIN_KEY == 0xFE`,
                // exercising the tightest possible byte below `ABOVE_ANY_CONTINUATION (0xFF)`.
                let max_tail = Bson::MinKey;
                let zero = Bson::Int32(0);

                // Numeric one-sided `$lt: 5`: must include `-Inf`, `-1`, `4.9`, and
                // MUST exclude `NaN`, `5`, `5.0`, `Null`, `"a"`.
                let lt5 = covered(doc! { "k": { "$lt": 5 } }, only_idx).unwrap();
                assert!(
                    !in_range(&lt5, Bson::Double(f64::NAN), zero.clone()),
                    "desc={desc} tail_desc={tail_desc}: NaN excluded"
                );
                assert!(
                    in_range(&lt5, Bson::Double(f64::NEG_INFINITY), max_tail.clone()),
                    "desc={desc} tail_desc={tail_desc}: -Inf included"
                );
                assert!(
                    in_range(&lt5, Bson::Int32(-1), Bson::Int32(99)),
                    "desc={desc} tail_desc={tail_desc}: -1 included"
                );
                assert!(
                    in_range(&lt5, Bson::Double(4.9), max_tail.clone()),
                    "desc={desc} tail_desc={tail_desc}: 4.9 included"
                );
                assert!(
                    !in_range(&lt5, Bson::Int32(5), zero.clone()),
                    "desc={desc} tail_desc={tail_desc}: 5 excluded"
                );
                assert!(
                    !in_range(&lt5, Bson::Double(5.0), max_tail.clone()),
                    "desc={desc} tail_desc={tail_desc}: 5.0 excluded"
                );
                assert!(
                    !in_range(&lt5, Bson::Null, zero.clone()),
                    "desc={desc} tail_desc={tail_desc}: Null excluded"
                );
                assert!(
                    !in_range(&lt5, Bson::String("a".into()), zero.clone()),
                    "desc={desc} tail_desc={tail_desc}: String excluded"
                );

                // Numeric `$gt: 5` with trailing key component: must exclude `(5, any tail)`
                // including `tail = MinKey` (whose descending byte is `0xFE < 0xFF`).
                let gt5 = covered(doc! { "k": { "$gt": 5 } }, only_idx).unwrap();
                assert!(
                    !in_range(&gt5, Bson::Double(f64::NAN), zero.clone()),
                    "desc={desc} tail_desc={tail_desc}: NaN excluded"
                );
                assert!(
                    !in_range(&gt5, Bson::Int32(5), Bson::Int32(i32::MIN)),
                    "desc={desc} tail_desc={tail_desc}: (5, MIN) excluded"
                );
                assert!(
                    !in_range(&gt5, Bson::Int32(5), max_tail.clone()),
                    "desc={desc} tail_desc={tail_desc}: (5, MinKey) excluded"
                );
                assert!(
                    in_range(&gt5, Bson::Double(5.1), zero.clone()),
                    "desc={desc} tail_desc={tail_desc}: 5.1 included"
                );
                assert!(
                    in_range(&gt5, Bson::Double(f64::INFINITY), max_tail.clone()),
                    "desc={desc} tail_desc={tail_desc}: +Inf included"
                );
                assert!(
                    !in_range(&gt5, Bson::String("a".into()), zero.clone()),
                    "desc={desc} tail_desc={tail_desc}: String excluded"
                );

                // String one-sided `$gt: "b"`: must include `"ba"`, `"z"`, exclude `"b"` (any tail),
                // `"a"`, numbers, and documents.
                let gtb = covered(doc! { "k": { "$gt": "b" } }, only_idx).unwrap();
                assert!(
                    !in_range(&gtb, Bson::String("a".into()), zero.clone()),
                    "desc={desc} tail_desc={tail_desc}: 'a' excluded"
                );
                assert!(
                    !in_range(&gtb, Bson::String("b".into()), max_tail.clone()),
                    "desc={desc} tail_desc={tail_desc}: 'b' excluded"
                );
                assert!(
                    in_range(&gtb, Bson::String("ba".into()), max_tail.clone()),
                    "desc={desc} tail_desc={tail_desc}: 'ba' included"
                );
                assert!(
                    in_range(&gtb, Bson::String("zzz".into()), zero.clone()),
                    "desc={desc} tail_desc={tail_desc}: 'zzz' included"
                );
                assert!(
                    !in_range(&gtb, Bson::Int32(99), zero.clone()),
                    "desc={desc} tail_desc={tail_desc}: number excluded"
                );
                assert!(
                    !in_range(&gtb, Bson::Document(doc! {}), zero.clone()),
                    "desc={desc} tail_desc={tail_desc}: document excluded"
                );

                // Binary one-sided ranges (subtypes 0x00 and 0xFF, 0xFF payload bytes).
                let bin = |subtype: u8, bytes: Vec<u8>| {
                    Bson::Binary(bson::Binary {
                        subtype: bson::spec::BinarySubtype::from(subtype),
                        bytes,
                    })
                };
                let bin_empty_0 = bin(0x00, vec![]);
                let bin_empty_ff = bin(0xFF, vec![]);
                let bin_one_0 = bin(0x00, vec![0x00]);
                let bin_one_ff = bin(0xFF, vec![0xFF]);
                let bin_two_ff = bin(0xFF, vec![0xFF, 0xFF]);

                let bin_gt = covered(doc! { "k": { "$gt": bin_one_0.clone() } }, only_idx).unwrap();
                assert!(!in_range(&bin_gt, bin_empty_0.clone(), zero.clone()));
                assert!(!in_range(&bin_gt, bin_empty_ff.clone(), zero.clone()));
                assert!(!in_range(&bin_gt, bin_one_0.clone(), max_tail.clone()));
                assert!(in_range(&bin_gt, bin_one_ff.clone(), max_tail.clone()));
                assert!(in_range(&bin_gt, bin_two_ff.clone(), max_tail.clone()));
                assert!(!in_range(&bin_gt, Bson::Array(vec![]), zero.clone()));
                assert!(!in_range(
                    &bin_gt,
                    Bson::ObjectId(bson::oid::ObjectId::from_bytes([0x00; 12])),
                    zero.clone()
                ));

                let bin_lt =
                    covered(doc! { "k": { "$lt": bin_one_ff.clone() } }, only_idx).unwrap();
                assert!(in_range(&bin_lt, bin_empty_0.clone(), max_tail.clone()));
                assert!(in_range(&bin_lt, bin_empty_ff.clone(), max_tail.clone()));
                assert!(in_range(&bin_lt, bin_one_0.clone(), max_tail.clone()));
                assert!(!in_range(&bin_lt, bin_one_ff.clone(), max_tail.clone()));
                assert!(!in_range(&bin_lt, bin_two_ff.clone(), zero.clone()));
                assert!(!in_range(&bin_lt, Bson::Array(vec![]), zero.clone()));

                let bin_lt_min =
                    covered(doc! { "k": { "$lt": bin_empty_0.clone() } }, only_idx).unwrap();
                assert!(bin_lt_min.ranges.is_empty());

                // ObjectId one-sided ranges covering `[0x00; 12]` and `[0xFF; 12]`.
                let oid_min = Bson::ObjectId(bson::oid::ObjectId::from_bytes([0x00; 12]));
                let oid_mid = Bson::ObjectId(bson::oid::ObjectId::from_bytes([0x80; 12]));
                let oid_max = Bson::ObjectId(bson::oid::ObjectId::from_bytes([0xFF; 12]));

                let oid_gt = covered(doc! { "k": { "$gt": oid_min.clone() } }, only_idx).unwrap();
                assert!(!in_range(&oid_gt, oid_min.clone(), max_tail.clone()));
                assert!(in_range(&oid_gt, oid_mid.clone(), max_tail.clone()));
                assert!(in_range(&oid_gt, oid_max.clone(), max_tail.clone()));
                assert!(!in_range(&oid_gt, bin_two_ff.clone(), zero.clone()));
                assert!(!in_range(&oid_gt, Bson::Boolean(false), zero.clone()));

                let oid_lt = covered(doc! { "k": { "$lt": oid_max.clone() } }, only_idx).unwrap();
                assert!(in_range(&oid_lt, oid_min.clone(), max_tail.clone()));
                assert!(in_range(&oid_lt, oid_mid.clone(), max_tail.clone()));
                assert!(!in_range(&oid_lt, oid_max.clone(), max_tail.clone()));
                assert!(!in_range(&oid_lt, bin_empty_0.clone(), zero.clone()));
                assert!(!in_range(&oid_lt, Bson::Boolean(false), zero.clone()));

                assert!(
                    covered(doc! { "k": { "$lt": oid_min } }, only_idx).unwrap().ranges.is_empty()
                );
                assert!(
                    covered(doc! { "k": { "$gt": oid_max } }, only_idx).unwrap().ranges.is_empty()
                );

                // Timestamp one-sided ranges covering `(0, 0)` and `(u32::MAX, u32::MAX)`.
                let ts_min = Bson::Timestamp(bson::Timestamp { time: 0, increment: 0 });
                let ts_mid = Bson::Timestamp(bson::Timestamp { time: 100, increment: 1 });
                let ts_max =
                    Bson::Timestamp(bson::Timestamp { time: u32::MAX, increment: u32::MAX });

                let ts_gt = covered(doc! { "k": { "$gt": ts_min.clone() } }, only_idx).unwrap();
                assert!(!in_range(&ts_gt, ts_min.clone(), max_tail.clone()));
                assert!(in_range(&ts_gt, ts_mid.clone(), max_tail.clone()));
                assert!(in_range(&ts_gt, ts_max.clone(), max_tail.clone()));
                assert!(!in_range(
                    &ts_gt,
                    Bson::DateTime(bson::DateTime::from_millis(i64::MAX)),
                    zero.clone()
                ));
                assert!(!in_range(&ts_gt, Bson::MaxKey, zero.clone()));

                let ts_lt = covered(doc! { "k": { "$lt": ts_max.clone() } }, only_idx).unwrap();
                assert!(in_range(&ts_lt, ts_min.clone(), max_tail.clone()));
                assert!(in_range(&ts_lt, ts_mid.clone(), max_tail.clone()));
                assert!(!in_range(&ts_lt, ts_max.clone(), max_tail.clone()));
                assert!(!in_range(
                    &ts_lt,
                    Bson::DateTime(bson::DateTime::from_millis(0)),
                    zero.clone()
                ));

                assert!(
                    covered(doc! { "k": { "$lt": ts_min } }, only_idx).unwrap().ranges.is_empty()
                );
                assert!(
                    covered(doc! { "k": { "$gt": ts_max } }, only_idx).unwrap().ranges.is_empty()
                );
            }
        }
    }

    #[test]
    fn covered_exact_find_plans_single_complete_key_and_rejects_partial_prefix_range_in_multikey() {
        let idx_a = index(1, vec![field("a", false)]);
        let idx_ab = index(2, vec![field("a", false), field("b", true)]);
        let idx_mk = multikey(3, vec![field("m", false)]);
        let mut idx_partial = index(4, vec![field("p", false)]);
        idx_partial.partial_filter = Some(doc! { "p": { "$gt": 0 } });
        let indexes = vec![idx_a.clone(), idx_ab.clone(), idx_mk, idx_partial];

        let exact = |q: bson::Document, idxs: &[IndexMeta]| {
            plan_covered_exact_find(&crate::filter::parse(&q).unwrap(), idxs)
        };

        // Single-field exact equality matches idx_a.
        let p = exact(doc! { "a": "hot" }, &indexes).expect("covered exact");
        assert_eq!(p.index_id, 1);
        assert_eq!(p.fields_used, 1);
        assert_eq!(
            p.key,
            keyenc::encode_compound_ordered(&[(Bson::String("hot".into()), false)]).unwrap()
        );

        // Compound exact equality matches idx_ab (regardless of filter field order).
        let p2 = exact(doc! { "b": 7i64, "a": "x" }, &indexes).expect("compound exact");
        assert_eq!(p2.index_id, 2);
        assert_eq!(p2.fields_used, 2);
        assert_eq!(
            p2.key,
            keyenc::encode_compound_ordered(&[
                (Bson::String("x".into()), false),
                (Bson::Int64(7), true),
            ])
            .unwrap()
        );

        // Prefix-only query on compound index (when no single-field index exists) is rejected
        // because entries under a prefix are ordered by trailing field, not `_id`.
        assert!(exact(doc! { "a": "x" }, std::slice::from_ref(&idx_ab)).is_none());

        // Range, `$in`, residual predicates, null, array, document, empty filter, and multikey
        // are all rejected.
        assert!(exact(doc! { "a": { "$gte": "a" } }, &indexes).is_none());
        assert!(exact(doc! { "a": { "$in": ["x", "y"] } }, &indexes).is_none());
        assert!(exact(doc! { "a": "x", "extra": 1 }, &indexes).is_none());
        assert!(exact(doc! { "a": Bson::Null }, &indexes).is_none());
        assert!(exact(doc! { "a": [1, 2] }, &indexes).is_none());
        assert!(exact(doc! { "a": { "nested": 1 } }, &indexes).is_none());
        assert!(exact(doc! {}, &indexes).is_none());
        assert!(exact(doc! { "m": 1 }, &indexes).is_none());

        // Partial index is used only when the filter proves containment.
        assert!(exact(doc! { "p": 5 }, &indexes).is_some());
        assert!(exact(doc! { "p": 0 }, &indexes).is_none());
        assert!(exact(doc! { "p": -1 }, &indexes).is_none());
    }
}
