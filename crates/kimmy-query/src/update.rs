//! Update operators.
//!
//! An update document is either a set of `$`-prefixed operators or a whole
//! replacement document — never a mix, because the two mean very different
//! things and guessing would silently discard fields.

use bson::{Bson, Document};
use kimmy_core::cmp::canonical_cmp;
use kimmy_core::decimal::arith;
use kimmy_core::decimal::{Raw, decode_raw, pack_raw};
use kimmy_core::limits::MAX_DOCUMENT_BYTES;
use kimmy_core::matching::Listed;
use kimmy_core::{DocId, Error, Result, deadline};
use std::borrow::Cow;
use std::cmp::Ordering;
use std::collections::{BTreeSet, HashMap, HashSet};
use std::sync::Arc;

use crate::aggregate::group_key;
use crate::expr::{Expr, Holding};
use crate::filter::{self, ArrayPosition, Filter, type_name_of as type_name};
use crate::path::{self, FEW_REMOVALS};
use crate::shape::{self, SortKey, goes_through};
use crate::update_pipeline::UpdatePipeline;
use crate::update_places::{Places, places_of};

/// What an update document asks for.
#[derive(Clone, Debug, PartialEq)]
pub enum Update {
    /// Replace the document wholesale, preserving `_id`.
    Replace(Document),
    /// Apply operators in order.
    Operators(Vec<Operation>),
    /// An array of aggregation stages run over the document (ADR-265).
    Pipeline(UpdatePipeline),
}

#[derive(Clone, Debug, PartialEq)]
pub struct Operation {
    pub path: String,
    pub kind: OpKind,
    /// The `arrayFilters` entries this path's `$[<identifier>]` segments name,
    /// resolved at parse time so that applying the operation needs nothing
    /// but the document. Empty for a path with no named positional segment. Each is shared
    /// with the other paths that name it: thousands of paths can name one long filter (ADR-320).
    pub array_filters: Vec<Arc<ArrayFilter>>,
}

/// One entry of a request's `arrayFilters`: the identifier that `$[<identifier>]`
/// segments refer to it by, and what an array element must satisfy to be
/// addressed through it.
#[derive(Clone, Debug, PartialEq)]
pub struct ArrayFilter {
    pub identifier: String,
    /// The filter with its identifier prefix removed, evaluated per element by
    /// [`filter::matches_element`].
    pub filter: Filter,
}

#[derive(Clone, Debug, PartialEq)]
pub enum OpKind {
    Set(Operand),
    /// Set only when an upsert inserts; a no-op on an existing document.
    SetOnInsert(Operand),
    Unset,
    Inc(Bson),
    Mul(Bson),
    /// `$bit`: bitwise `and`, `or` and `xor` of an integer field, in the order
    /// written. Each operand is an `Int32` or an `Int64`.
    Bit(Vec<(BitOp, Bson)>),
    /// Set only if the new value is smaller than the current one.
    Min(Bson),
    /// Set only if the new value is larger than the current one.
    Max(Bson),
    Push(Bson),
    /// Append several values (`$push` with `$each`), then reshape the array.
    PushEach(PushEach),
    /// Append only values not already present.
    AddToSet(Vec<Bson>),
    /// Remove every element equal to this value.
    Pull(Bson),
    /// Remove every element that satisfies this condition, parsed once with the
    /// update (`$pull` with an all-operator document; see [`pull_is_condition`]).
    PullWhere(Filter),
    /// Remove every element that is a document the query matches (`$pull` with a
    /// document naming fields; see [`parse_pull`]).
    PullQuery(Filter),
    /// Remove every element equal to any of these values.
    PullAll(Listed),
    /// Remove the first (`-1`) or last (`1`) element.
    Pop(i32),
    Rename(String),
    CurrentDate,
}

impl OpKind {
    /// Whether the operator can take a field out of the document.
    fn removes(&self) -> bool {
        matches!(self, OpKind::Unset | OpKind::Rename(_))
    }

    /// The operator's name as it appears in an update document.
    fn name(&self) -> &'static str {
        match self {
            OpKind::Set(_) => "$set",
            OpKind::SetOnInsert(_) => "$setOnInsert",
            OpKind::Unset => "$unset",
            OpKind::Inc(_) => "$inc",
            OpKind::Mul(_) => "$mul",
            OpKind::Bit(_) => "$bit",
            OpKind::Min(_) => "$min",
            OpKind::Max(_) => "$max",
            OpKind::Push(_) | OpKind::PushEach(_) => "$push",
            OpKind::AddToSet(_) => "$addToSet",
            OpKind::Pull(_) | OpKind::PullWhere(_) | OpKind::PullQuery(_) => "$pull",
            OpKind::PullAll(_) => "$pullAll",
            OpKind::Pop(_) => "$pop",
            OpKind::Rename(_) => "$rename",
            OpKind::CurrentDate => "$currentDate",
        }
    }
}

/// What a value takes in memory from which a set keeps it packed: at most a few such values are in
/// a request, and each is unpacked for every document it is written to.
const PACKED_FROM: usize = 256 * 1024;

/// The elements or fields of a value from which it is worth looking whether it must be copied.
const LONG: usize = 1_000;

/// The value of a `$set`. It is held beside the document that it is written into, for as long as
/// the request runs, and as a tree of values a list of short lists takes a hundred times its
/// length. So a large one is held as BSON bytes, and is a tree in the document alone.
#[derive(Clone, Debug, PartialEq)]
pub enum Operand {
    Plain(Bson),
    /// A document with the value as its one field.
    Packed(bson::RawDocumentBuf),
}

impl From<Bson> for Operand {
    fn from(value: Bson) -> Self {
        if !matches!(value, Bson::Array(_) | Bson::Document(_)) {
            return Self::Plain(value);
        }
        let held = crate::budget::held_bytes_bson(&value);
        if held < PACKED_FROM {
            return Self::Plain(value);
        }
        // What has no BSON form stays as it is, and is refused where it is written.
        let whole = bson::doc! { "": value };
        match bson::RawDocumentBuf::try_from(&whole) {
            Ok(packed) if packed.as_bytes().len() < held / 4 => {
                // The encoder leaves room for as much again.
                let mut bytes = packed.into_bytes();
                bytes.shrink_to_fit();
                Self::Packed(bson::RawDocumentBuf::from_bytes(bytes).expect("it was encoded here"))
            }
            _ => Self::Plain(whole.into_iter().next().expect("one field").1),
        }
    }
}

impl Operand {
    /// The value, made anew where it is packed.
    pub fn value(&self) -> Cow<'_, Bson> {
        match self {
            Self::Plain(value) => Cow::Borrowed(value),
            Self::Packed(packed) => {
                let value = packed.get("").ok().flatten().expect("the one field");
                Cow::Owned(kimmy_core::record::value_of(value).expect("it was encoded here"))
            }
        }
    }
}

/// One bitwise operation of a `$bit` specification.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BitOp {
    And,
    Or,
    Xor,
}

/// `$push` with `$each` and its modifiers.
///
/// Applied in MongoDB's order — insert at `position`, then `sort`, then
/// `slice` — which is what makes `{$each: [x], $sort: {t: 1}, $slice: -100}`
/// a capped, ordered history in one operator.
#[derive(Clone, Debug, PartialEq)]
pub struct PushEach {
    pub values: Vec<Bson>,
    /// Where the values go; `None` appends. Negative counts from the end.
    pub position: Option<i64>,
    pub sort: Option<ArraySort>,
    /// Keep the first `n` (positive) or last `n` (negative) elements; `0`
    /// empties the array.
    pub slice: Option<i64>,
}

/// How `$push`'s `$sort` orders the array.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ArraySort {
    /// Whole elements, in canonical order.
    Whole { descending: bool },
    /// Elements are documents; order them by these fields. An element that
    /// is not a document sorts as though every field were missing.
    ByFields(Vec<SortKey>),
}

impl ArraySort {
    /// Every element has a place in the canonical order, a `Decimal128` among
    /// the numbers by its exact value, so no array is refused.
    fn sort(&self, items: &mut [Bson]) {
        match self {
            ArraySort::Whole { descending } => {
                items.sort_by(|a, b| {
                    let ordering = canonical_cmp(a, b);
                    if *descending { ordering.reverse() } else { ordering }
                });
            }
            ArraySort::ByFields(keys) => {
                let empty = Document::new();
                fn as_document<'a>(value: &'a Bson, empty: &'a Document) -> &'a Document {
                    match value {
                        Bson::Document(doc) => doc,
                        _ => empty,
                    }
                }
                // The keys are read once per element, as a path into the element that is
                // never refused and compares what it ends at whole (q7s3j 194-209).
                let element_keys: Vec<Vec<&Bson>> = items
                    .iter()
                    .map(|item| shape::element_sort_keys(keys, as_document(item, &empty)))
                    .collect();
                let mut order: Vec<usize> = (0..items.len()).collect();
                order.sort_by(|a, b| {
                    shape::compare_keys(keys, &element_keys[*a], &element_keys[*b])
                });
                let mut taken: Vec<Bson> =
                    items.iter_mut().map(|slot| std::mem::replace(slot, Bson::Null)).collect();
                for (slot, at) in items.iter_mut().zip(order) {
                    *slot = std::mem::replace(&mut taken[at], Bson::Null);
                }
            }
        }
    }
}

/// The primary key field, which updates may not move.
const ID_FIELD: &str = "_id";

// ---------------------------------------------------------------------------
// Parsing
// ---------------------------------------------------------------------------

/// Parse a pipeline update, `[{$set: ..}, {$unset: ..}, ..]`, together with the request's
/// `arrayFilters`, which a pipeline update has no use for and which are refused
/// (ADR-265). A positional `$` has nothing to name in one either.
pub fn parse_pipeline(stages: &[Bson], array_filters: &[Document]) -> Result<Update> {
    parse_pipeline_owned(stages.to_vec(), array_filters)
}

/// [`parse_pipeline`], which takes the stages: a long one is not in memory twice.
pub fn parse_pipeline_owned(stages: Vec<Bson>, array_filters: &[Document]) -> Result<Update> {
    if !array_filters.is_empty() {
        return Err(Error::InvalidUpdate(
            "arrayFilters apply to update operators, not to a pipeline update: address array \
             elements with $map and $filter in an expression"
                .into(),
        ));
    }
    Ok(Update::Pipeline(UpdatePipeline::parse_owned(stages)?))
}

pub fn parse(doc: &Document) -> Result<Update> {
    parse_with_filters(doc, &[])
}

/// Parse an update together with the request's `arrayFilters`.
///
/// A path may contain `$[]` (every element) and `$[<identifier>]` (the
/// elements a filter selects) segments. Each filter document names exactly
/// one identifier — every top-level field starts with it — and is evaluated
/// against each element with that prefix removed: `{"line.qty": {$gt: 5}}`
/// tests `{qty: {$gt: 5}}` against each element, and a bare `{"line": {$gt:
/// 5}}` tests the element itself, which is how an array of scalars is
/// addressed. Every identifier a path uses must have a filter, and every
/// filter must be used by some path: a filter nothing refers to is nearly
/// always a misspelt identifier, and applying the update regardless would
/// change elements the caller never selected.
pub fn parse_with_filters(doc: &Document, array_filters: &[Document]) -> Result<Update> {
    parse_owned(doc.clone(), array_filters)
}

/// [`parse_with_filters`] of a document that nobody needs afterwards: the update has its values, and
/// is not a second copy of them.
pub fn parse_owned(mut doc: Document, array_filters: &[Document]) -> Result<Update> {
    // One date for every `$$NOW` of the update and its `arrayFilters` (ADR-253).
    let _clock = crate::expr::RequestClock::open();
    let has_operators = doc.keys().any(|k| k.starts_with('$'));
    let has_plain = doc.keys().any(|k| !k.starts_with('$'));

    if has_operators && has_plain {
        return Err(Error::InvalidUpdate(
            "an update cannot mix operators with replacement fields".into(),
        ));
    }
    if !has_operators {
        if !array_filters.is_empty() {
            return Err(Error::InvalidUpdate(
                "arrayFilters apply to update operators, not to a replacement document".into(),
            ));
        }
        return Ok(Update::Replace(doc));
    }

    let filters = parse_array_filters(array_filters)?;
    let named: HashMap<&str, &Arc<ArrayFilter>> =
        filters.iter().map(|f| (f.identifier.as_str(), f)).collect();
    let mut used = BTreeSet::new();

    let mut operations = Vec::new();
    for (key, value) in doc.iter_mut() {
        let op = &key[1..];
        let Bson::Document(targets) = value else {
            return Err(Error::InvalidUpdate(format!("${op} requires a document")));
        };
        for (target_path, arg) in targets.iter_mut() {
            // `_id` itself may be named: a matched document is judged by the result
            // (see `settle_matched_id`), an inserted one by `settle_inserted_id`. A path
            // below it is refused, whatever the document holds (q7s2r.out r0177).
            if under_id(target_path) {
                return Err(Error::InvalidUpdate("_id is immutable and cannot be updated".into()));
            }
            // Before anything goes along the path: a write makes a document for each name of it.
            let names = |path: &str| {
                kimmy_core::limits::check_path_names(path)
                    .map_err(|why| Error::InvalidUpdate(format!("${op}: {why}")))
            };
            names(target_path)?;
            let kind = parse_op(op, arg)?;
            if let OpKind::Rename(target) = &kind {
                names(target)?;
            }
            let identifiers = positional_identifiers(target_path)?;
            if let OpKind::Rename(target) = &kind
                && (has_positional(target_path) || has_positional(target))
            {
                // A rename names two fixed places; "wherever the filter
                // matches" is not a place a value can be moved from or to.
                return Err(Error::InvalidUpdate(
                    "$rename cannot use positional segments in its source or destination".into(),
                ));
            }
            let mut op_filters = Vec::new();
            for identifier in identifiers {
                let Some(found) = named.get(identifier.as_str()) else {
                    return Err(Error::InvalidUpdate(format!(
                        "the update path {target_path:?} uses identifier {identifier:?}, but \
                         arrayFilters has no filter for it"
                    )));
                };
                used.insert(identifier);
                op_filters.push(Arc::clone(found));
            }
            operations.push(Operation {
                path: target_path.clone(),
                kind,
                array_filters: op_filters,
            });
        }
    }

    if let Some(unused) = filters.iter().find(|f| !used.contains(&f.identifier)) {
        return Err(Error::InvalidUpdate(format!(
            "arrayFilters names identifier {:?}, which no update path uses",
            unused.identifier
        )));
    }

    reject_conflicting_paths(&operations)?;
    Ok(Update::Operators(operations))
}

/// Whether an operation writes a path with a digit segment that is spelled other than as the
/// index it reads as (`01`, `00`): the only spelling that two writes can share without sharing
/// the text, so the only one the document has to be asked about.
fn has_padded_index(op: &Operation) -> bool {
    let padded = |path: &str| {
        path::segments(path)
            .iter()
            .skip(1)
            .any(|segment| path::array_index(segment).is_some_and(|i| i.to_string() != *segment))
    };
    padded(&op.path) || matches!(&op.kind, OpKind::Rename(target) if padded(target))
}

/// Whether a path has any `$`, `$[]` or `$[<identifier>]` segment.
pub(crate) fn has_positional(path: &str) -> bool {
    path::segments(path).iter().any(|segment| *segment == "$" || segment.starts_with("$["))
}

/// Whether a path has a `$` segment, which reads the position the filter
/// matched.
pub(crate) fn has_matched_position(path: &str) -> bool {
    path::segments(path).contains(&"$")
}

impl Update {
    /// Whether any path has a `$` segment, which is resolved against the
    /// element the filter matched ([`apply_matched`]).
    pub fn uses_matched_position(&self) -> bool {
        match self {
            Update::Replace(_) | Update::Pipeline(_) => false,
            Update::Operators(ops) => ops.iter().any(|op| has_matched_position(&op.path)),
        }
    }

    /// What the operations are applied to where `doc` must stay as it is: a copy of it. A replacement reads nothing of it
    /// but the `_id`, and is given no more, so that the document is not in memory twice.
    ///
    /// It can lack values of `doc`, so nothing but the operations may read it: not the filter, for one. That is why only
    /// [`applied_at`] has it.
    fn starts_from(&self, doc: &Document) -> Document {
        match self {
            Update::Replace(_) => {
                doc.get(ID_FIELD).map(|id| (ID_FIELD.to_string(), id.clone())).into_iter().collect()
            }
            Update::Operators(ops) => {
                // Nothing reads a field that a `$set` writes whole: no other operation of the update
                // may go near it. A long one stays out of the copy, with its place kept.
                let long = |value: &Bson| {
                    matches!(value, Bson::Array(items) if items.len() >= LONG)
                        || matches!(value, Bson::Document(fields) if fields.len() >= LONG)
                };
                let written = |op: &&Operation| {
                    matches!(op.kind, OpKind::Set(_))
                        && op.path != ID_FIELD
                        && !op.path.contains('.')
                        && doc.get(&op.path).is_some_and(long)
                };
                let written: HashSet<&str> =
                    ops.iter().filter(written).map(|op| op.path.as_str()).collect();
                if written.is_empty() {
                    return doc.clone();
                }
                let kept = |(name, value): (&String, &Bson)| {
                    let left_out = written.contains(name.as_str());
                    (name.clone(), if left_out { Bson::Null } else { value.clone() })
                };
                doc.iter().map(kept).collect()
            }
            Update::Pipeline(_) => doc.clone(),
        }
    }

    /// Whether an operator update is given less than all of `doc`.
    #[cfg(test)]
    pub(crate) fn copies_less_than(&self, doc: &Document) -> bool {
        matches!(self, Update::Operators(_)) && self.starts_from(doc) != *doc
    }

    /// The first path this update writes that is not confined to the matched
    /// element of `array` and not unrelated to it (ADR-256), or `None`.
    ///
    /// A write is allowed when it lies under `array.$` (the element the
    /// filter matched) or shares no prefix with `array`. It is not allowed
    /// when its path is `array` itself or an ancestor of it, which can
    /// replace or reorder the elements, or when it descends from `array`
    /// without `$` as the next segment (`items.0.qty`, `items.$[].qty`,
    /// `items.$[f].qty`), which can change which element the filter matched.
    /// `$rename` counts both of its paths, and a replacement document counts
    /// as writing everything.
    pub fn first_write_outside_matched(&self, array: &str) -> Option<String> {
        let ops = match self {
            Update::Replace(_) => return Some("the replacement document".to_string()),
            Update::Pipeline(_) => return Some("the update pipeline".to_string()),
            Update::Operators(ops) => ops,
        };
        let array = path::segments(array);
        let confined = |written: &str| {
            let written = path::segments(written);
            let shared = written.iter().zip(&array).take_while(|(w, a)| w == a).count();
            if shared < written.len() && shared < array.len() {
                return true;
            }
            written.len() > array.len() && written[array.len()] == "$"
        };
        ops.iter().find_map(|op| {
            let target = match &op.kind {
                OpKind::Rename(to) => Some(to.as_str()),
                _ => None,
            };
            [Some(op.path.as_str()), target]
                .into_iter()
                .flatten()
                .find(|written| !confined(written))
                .map(str::to_string)
        })
    }
}

/// Check a path's positional segments and return the identifiers they name,
/// in order of first use and without repeats. `$[]` names none.
fn positional_identifiers(path: &str) -> Result<Vec<String>> {
    let mut identifiers: Vec<String> = Vec::new();
    let mut dollars = 0;
    let mut after_array_positional = false;
    for (position, segment) in path::segments(path).iter().enumerate() {
        if *segment == "$" {
            dollars += 1;
            if position == 0 {
                return Err(Error::InvalidUpdate(format!(
                    "path {path:?} begins with a positional segment, but a document is not an \
                     array"
                )));
            }
            if dollars > 1 {
                return Err(Error::InvalidUpdate(format!(
                    "the path {path:?} has more than one `$` positional operator; a path may \
                     have one"
                )));
            }
            if after_array_positional {
                return Err(Error::InvalidUpdate(format!(
                    "the `$` positional operator in {path:?} comes after a `$[]` or \
                     `$[<identifier>]` segment; `$` must come before any of them"
                )));
            }
            continue;
        }
        let Some(inner) = segment.strip_prefix("$[") else {
            continue;
        };
        let Some(identifier) = inner.strip_suffix(']') else {
            return Err(Error::InvalidUpdate(format!(
                "malformed positional segment {segment:?} in path {path:?}"
            )));
        };
        if position == 0 {
            return Err(Error::InvalidUpdate(format!(
                "path {path:?} begins with a positional segment, but a document is not an array"
            )));
        }
        after_array_positional = true;
        if identifier.is_empty() {
            continue;
        }
        check_identifier(identifier)?;
        if !identifiers.iter().any(|known| known == identifier) {
            identifiers.push(identifier.to_string());
        }
    }
    Ok(identifiers)
}

/// MongoDB's rule for an identifier: a lowercase letter, then letters and
/// digits. Kept so that a filter written for MongoDB is accepted unchanged and
/// one written here is accepted there.
fn check_identifier(identifier: &str) -> Result<()> {
    let mut chars = identifier.chars();
    let well_formed = chars.next().is_some_and(|c| c.is_ascii_lowercase())
        && chars.all(|c| c.is_ascii_alphanumeric());
    if well_formed {
        Ok(())
    } else {
        Err(Error::InvalidUpdate(format!(
            "array filter identifier {identifier:?} must start with a lowercase letter and \
             contain only letters and digits"
        )))
    }
}

/// Parse the request's `arrayFilters` documents.
///
/// Their `$regex` conditions share one budget, the one a single filter has:
/// every entry is held for the whole update.
fn parse_array_filters(docs: &[Document]) -> Result<Vec<Arc<ArrayFilter>>> {
    let _budget = filter::RegexBudget::open();
    let mut out: Vec<Arc<ArrayFilter>> = Vec::new();
    let mut named: HashSet<String> = HashSet::new();
    for doc in docs {
        let mut identifier = None;
        let mut expressions = Vec::new();
        let stripped = strip_identifier(doc, &mut identifier, &mut expressions)?;
        // A `$expr` names its identifier as `$$name`, so it can be the only
        // thing in an entry that does: the names it reads settle the identifier
        // when the fields did not, and must be the one they named when they did.
        for expression in &expressions {
            let read = Expr::free_variables(expression)?;
            if read.is_empty() {
                return Err(Error::InvalidUpdate(format!(
                    "an $expr in an arrayFilters entry must read the element as $$<identifier>, \
                     as in {{\"$expr\": {{\"$gt\": [\"$$line.qty\", 5]}}}}; a field of the \
                     document ($field, $$ROOT, $$CURRENT) is not readable there; got {expression}"
                )));
            }
            for name in read {
                match &identifier {
                    Some(seen) if *seen != name => {
                        return Err(Error::InvalidUpdate(format!(
                            "an arrayFilters entry names one identifier, but this one names both \
                             {seen:?} and {name:?}"
                        )));
                    }
                    Some(_) => {}
                    None => identifier = Some(name),
                }
            }
        }
        let Some(identifier) = identifier else {
            return Err(Error::InvalidUpdate(format!(
                "an arrayFilters entry must name an identifier in every field, as in \
                 {{\"line.qty\": ...}}; got {doc}"
            )));
        };
        check_identifier(&identifier)?;
        if !named.insert(identifier.clone()) {
            return Err(Error::InvalidUpdate(format!(
                "arrayFilters has more than one filter for identifier {identifier:?}"
            )));
        }
        let filter = filter::parse_with_vars(&stripped, std::slice::from_ref(&identifier))?;
        out.push(Arc::new(ArrayFilter { identifier, filter }));
    }
    Ok(out)
}

/// Rewrite a filter document with the identifier prefix removed from every
/// field, recording the identifier and refusing a second one. `{"line.qty":
/// 1}` becomes `{"qty": 1}`; a bare `{"line": 1}` becomes `{"": 1}`, the empty
/// path that [`filter::matches_element`] reads as the element itself.
/// `$and`/`$or`/`$nor` are rewritten through; `$expr` is kept as written and
/// its expression recorded in `expressions`, for the names it reads (ADR-209);
/// no other `$`-operator has a meaning at the top of an array filter.
fn strip_identifier(
    doc: &Document,
    identifier: &mut Option<String>,
    expressions: &mut Vec<Bson>,
) -> Result<Document> {
    let mut out = Document::new();
    for (key, value) in doc {
        if let Some(op) = key.strip_prefix('$') {
            if op == "expr" {
                expressions.push(value.clone());
                out.insert(key.clone(), value.clone());
                continue;
            }
            if !matches!(op, "and" | "or" | "nor") {
                return Err(Error::InvalidUpdate(format!(
                    "an arrayFilters entry takes field conditions, $expr and $and/$or/$nor, \
                     not ${op}"
                )));
            }
            let Bson::Array(branches) = value else {
                return Err(Error::InvalidUpdate(format!("${op} requires an array")));
            };
            let mut rewritten = Vec::with_capacity(branches.len());
            for branch in branches {
                let Bson::Document(branch) = branch else {
                    return Err(Error::InvalidUpdate(format!("${op} requires documents")));
                };
                rewritten.push(Bson::Document(strip_identifier(branch, identifier, expressions)?));
            }
            out.insert(key.clone(), Bson::Array(rewritten));
            continue;
        }
        let (prefix, rest) = key.split_once('.').unwrap_or((key.as_str(), ""));
        match identifier {
            Some(seen) if seen != prefix => {
                return Err(Error::InvalidUpdate(format!(
                    "an arrayFilters entry names one identifier, but this one names both \
                     {seen:?} and {prefix:?}"
                )));
            }
            Some(_) => {}
            None => *identifier = Some(prefix.to_string()),
        }
        out.insert(rest, value.clone());
    }
    Ok(out)
}

/// Every path an operation writes: its own, and for a `$rename` its
/// destination as well, since a rename clears one field and writes another.
pub(crate) fn written_paths(op: &Operation) -> Vec<&str> {
    match &op.kind {
        OpKind::Rename(target) => vec![op.path.as_str(), target.as_str()],
        _ => vec![op.path.as_str()],
    }
}

/// Refuse an update in which two writes share a path, or one writes inside
/// the other (ADR-205).
///
/// Applied one after the other, the two would leave a result that depends on
/// which ran first, and the order is the order of the keys in the request
/// body, which a client's JSON encoder may not preserve. A request whose
/// meaning depends on an accident of encoding is one the server cannot
/// honour, so it is refused at parse time rather than answered. Every pair of
/// operations is checked, including two paths under one operator, and the
/// error names the two in the order they were written.
///
/// A positional segment is compared as written: `items.$[a].qty` and
/// `items.$[b].qty` do not overlap here, because which elements each reaches
/// depends on the document. [`apply_to`] checks the places they reach, in
/// each document. A digit segment is compared as written too:
/// `a.1` and `a.01` are one element where `a` is an array and two fields where
/// it is a document or is missing (q7s2u, q7s2v, q7s2y), which only the
/// document can tell, so [`refuse_shared_places`] reads them by its value there.
fn reject_conflicting_paths(operations: &[Operation]) -> Result<()> {
    crate::update_places::refuse_overlap(operations, None, |_| true).map(drop)
}

/// The refusal for two writes that overlap at `first` and `second`, which
/// name the field the conflict is at and the path inside it, in either order.
pub(crate) fn conflict(
    earlier: &Operation,
    later: &Operation,
    first: &str,
    second: &str,
    where_: &str,
) -> Error {
    let (at, updating) =
        if first.len() <= second.len() { (first, second) } else { (second, first) };
    Error::InvalidUpdate(format!(
        "{} on {:?} conflicts with {} on {:?}{where_}: updating the path {updating:?} would \
         create a conflict at {at:?}; an update may write each path once",
        earlier.kind.name(),
        earlier.path,
        later.kind.name(),
        later.path,
    ))
}

/// Whether a target path is `_id` or anything beneath it.
///
/// The exact match alone was not enough. `_id` holds a scalar in almost every
/// document, and a write at `"_id.x"` once replaced a scalar with a document
/// to make room (`path::set` still does, for the stages that share it; the
/// update's own `path::set_checked` refuses it) — so `{$set: {"_id.x": 1}}`
/// turned `_id: 7` into `_id: {x: 1}`,
/// past a check that only knew the literal name. That relocates the document
/// out from under every index entry and oplog record that named it, silently.
/// Found by the fuzz harness's `_id`-is-preserved assertion (ADR-111).
fn under_id(path: &str) -> bool {
    path.strip_prefix(ID_FIELD).is_some_and(|rest| rest.starts_with('.'))
}

fn touches_id(path: &str) -> bool {
    path == ID_FIELD || path.strip_prefix(ID_FIELD).is_some_and(|rest| rest.starts_with('.'))
}

/// `value`, which leaves a `null` in its place.
fn take(value: &mut Bson) -> Bson {
    std::mem::replace(value, Bson::Null)
}

fn parse_op(op: &str, arg: &mut Bson) -> Result<OpKind> {
    let numeric = |arg: &Bson| -> Result<Bson> {
        match arg {
            Bson::Int32(_) | Bson::Int64(_) | Bson::Double(_) | Bson::Decimal128(_) => {
                Ok(arg.clone())
            }
            _ => Err(Error::InvalidUpdate(format!("${op} requires a number"))),
        }
    };

    Ok(match op {
        "set" => OpKind::Set(take(arg).into()),
        "setOnInsert" => OpKind::SetOnInsert(take(arg).into()),
        "unset" => OpKind::Unset,
        "inc" => OpKind::Inc(numeric(arg)?),
        "mul" => OpKind::Mul(numeric(arg)?),
        "bit" => OpKind::Bit(parse_bit(arg)?),
        // `$min`, `$max`, `$pull` and `$pullAll` compare their operand with
        // what is stored through the canonical order, which places a
        // `Decimal128` by its exact value, so they take any operand.
        "min" => OpKind::Min(take(arg)),
        "max" => OpKind::Max(take(arg)),
        "push" => match modifier_document(arg) {
            Ok(modifiers) => OpKind::PushEach(parse_push_each(modifiers)?),
            Err(value) => OpKind::Push(value),
        },
        "addToSet" => match modifier_document(arg) {
            Ok(modifiers) => OpKind::AddToSet(parse_add_to_set_each(modifiers)?),
            Err(value) => OpKind::AddToSet(vec![value]),
        },
        "pull" => parse_pull(arg)?,
        "pullAll" => match arg {
            Bson::Array(values) => OpKind::PullAll(std::mem::take(values).into()),
            _ => return Err(Error::InvalidUpdate("$pullAll requires an array of values".into())),
        },
        "pop" => match arg {
            Bson::Int32(1) | Bson::Int64(1) => OpKind::Pop(1),
            Bson::Int32(-1) | Bson::Int64(-1) => OpKind::Pop(-1),
            // A double is a direction when it is exactly 1 or -1 (q7s2j.out j1388, j1394).
            Bson::Double(d) if *d == 1.0 => OpKind::Pop(1),
            Bson::Double(d) if *d == -1.0 => OpKind::Pop(-1),
            _ => return Err(Error::InvalidUpdate("$pop requires 1 or -1".into())),
        },
        "rename" => match arg {
            Bson::String(target) => OpKind::Rename(target.clone()),
            _ => return Err(Error::InvalidUpdate("$rename requires a field name".into())),
        },
        "currentDate" => OpKind::CurrentDate,
        other => {
            return Err(Error::UnsupportedOperator { operator: format!("${other}"), reason: None });
        }
    })
}

/// Whether a `$pull` operand is an operator condition rather than a value to match.
///
/// A document every key of which starts with `$` is a condition, evaluated for
/// each element with the filter matcher. A document with no `$` key, the empty
/// document too, is a query on each element (see [`parse_pull`]); any other
/// operand (a scalar, an array) is a value, removed by canonical equality. A
/// document with some `$` keys and some not is refused by [`parse_pull`]
/// (q7s2q.out q0194 line 1317).
fn pull_is_condition(operand: &Bson) -> bool {
    matches!(operand, Bson::Document(d) if !d.is_empty() && d.keys().all(|k| k.starts_with('$')))
}

/// `$pull`: a condition for an all-operator document or a regular expression,
/// a query on each element for a document naming fields (q7s2j.out j1254),
/// a value otherwise.
fn parse_pull(arg: &mut Bson) -> Result<OpKind> {
    if let Bson::RegularExpression(_) = arg {
        let mut pattern = Document::new();
        pattern.insert("$regex", arg.clone());
        return Ok(OpKind::PullWhere(filter::parse_condition_document(&pattern)?));
    }
    // The empty document too: a query every document element satisfies
    // (q7s2q.out q0240 line 1593).
    if let Bson::Document(doc) = arg
        && doc.keys().all(|k| !k.starts_with('$'))
    {
        return Ok(OpKind::PullQuery(filter::parse_pull_query(doc)?));
    }
    if pull_is_condition(arg)
        && let Bson::Document(doc) = arg
    {
        return Ok(OpKind::PullWhere(filter::parse_condition_document(doc)?));
    }
    if let Bson::Document(doc) = arg
        && let Some(operator) = doc.keys().find(|k| k.starts_with('$'))
        && let Some(plain) = doc.keys().find(|k| !k.starts_with('$'))
    {
        return Err(Error::InvalidUpdate(format!(
            "$pull cannot mix operators with plain fields in one document (found {operator:?} \
             and {plain:?}); write the operators alone, as a condition on each element, or the \
             fields alone, as a query on each document element"
        )));
    }
    Ok(OpKind::Pull(take(arg)))
}

/// `$bit`'s specification: a non-empty document of `and`, `or` and `xor`, each
/// with an `Int32` or `Int64` operand. A double is refused even where it holds
/// an integral value: a bitwise operand is a bit pattern, and which pattern a
/// double stands for is not something to guess.
fn parse_bit(arg: &Bson) -> Result<Vec<(BitOp, Bson)>> {
    let Bson::Document(spec) = arg else {
        return Err(Error::InvalidUpdate(format!(
            "$bit needs a document of and, or and xor operations per field, as in \
             {{\"and\": 5}}; found {}",
            type_name(arg)
        )));
    };
    if spec.is_empty() {
        return Err(Error::InvalidUpdate(
            "$bit needs at least one of and, or and xor, as in {\"or\": 5}".into(),
        ));
    }
    let mut steps = Vec::with_capacity(spec.len());
    for (key, operand) in spec {
        let op = match key.as_str() {
            "and" => BitOp::And,
            "or" => BitOp::Or,
            "xor" => BitOp::Xor,
            other => {
                return Err(Error::InvalidUpdate(format!(
                    "$bit does not know the operation {other:?}; use and, or or xor"
                )));
            }
        };
        if !matches!(operand, Bson::Int32(_) | Bson::Int64(_)) {
            return Err(Error::InvalidUpdate(format!(
                "$bit {key} needs an integer operand (int or long), found {}",
                type_name(operand)
            )));
        }
        steps.push((op, operand.clone()));
    }
    Ok(steps)
}

/// The argument as a modifier document, or, where it is none, taken as the value that it is.
///
/// A document with any `$`-prefixed key is read as modifiers rather than as a
/// value to push: pushing `{$each: [1]}` literally is never what a caller
/// meant, and reading it as a value would hide a typo in a modifier name.
fn modifier_document(arg: &mut Bson) -> std::result::Result<&mut Document, Bson> {
    if !matches!(arg, Bson::Document(doc) if doc.keys().any(|k| k.starts_with('$'))) {
        return Err(take(arg));
    }
    let Bson::Document(doc) = arg else { unreachable!("it was looked at above") };
    Ok(doc)
}

/// The values of a modifier document's `$each`, which every modifier needs.
fn each_values(op: &str, modifiers: &mut Document) -> Result<Vec<Bson>> {
    match modifiers.get_mut("$each") {
        Some(Bson::Array(items)) => Ok(std::mem::take(items)),
        Some(_) => Err(Error::InvalidUpdate(format!("${op}: $each requires an array"))),
        None => Err(Error::InvalidUpdate(format!(
            "${op}: a modifier document requires $each (an array of values)"
        ))),
    }
}

/// Parse `{$each, $position, $sort, $slice}` for `$push`.
fn parse_push_each(modifiers: &mut Document) -> Result<PushEach> {
    let mut each = PushEach {
        values: each_values("push", modifiers)?,
        position: None,
        sort: None,
        slice: None,
    };
    for (key, value) in &*modifiers {
        match key.as_str() {
            "$each" => {}
            "$position" => each.position = Some(integer("$push: $position", value)?),
            "$slice" => each.slice = Some(integer("$push: $slice", value)?),
            "$sort" => each.sort = Some(parse_array_sort(value)?),
            other => {
                return Err(Error::InvalidUpdate(format!("$push: unrecognized clause {other:?}")));
            }
        }
    }
    Ok(each)
}

/// Parse `{$each}` for `$addToSet`, which takes no other modifier: a set has
/// no order to sort or position in, and no end to slice from.
fn parse_add_to_set_each(modifiers: &mut Document) -> Result<Vec<Bson>> {
    if let Some(other) = modifiers.keys().find(|k| *k != "$each") {
        return Err(Error::InvalidUpdate(format!("$addToSet: unrecognized clause {other:?}")));
    }
    each_values("addToSet", modifiers)
}

/// `1`, `-1`, or a `{field: direction}` document.
fn parse_array_sort(value: &Bson) -> Result<ArraySort> {
    match value {
        Bson::Int32(1) | Bson::Int64(1) | Bson::Double(1.0) => {
            Ok(ArraySort::Whole { descending: false })
        }
        Bson::Int32(-1) | Bson::Int64(-1) | Bson::Double(-1.0) => {
            Ok(ArraySort::Whole { descending: true })
        }
        // A decimal direction by its value, as `1.0` and `-1.0` are.
        Bson::Decimal128(d) if kimmy_core::decimal::whole_number(d) == Some(1) => {
            Ok(ArraySort::Whole { descending: false })
        }
        Bson::Decimal128(d) if kimmy_core::decimal::whole_number(d) == Some(-1) => {
            Ok(ArraySort::Whole { descending: true })
        }
        Bson::Document(spec) if !spec.is_empty() => {
            let keys = shape::parse_sort(spec).map_err(|e| match e {
                Error::InvalidQuery(msg) => Error::InvalidUpdate(format!("$push: $sort: {msg}")),
                other => other,
            })?;
            Ok(ArraySort::ByFields(keys))
        }
        _ => Err(Error::InvalidUpdate(
            "$push: $sort requires 1, -1, or a {field: direction} document".into(),
        )),
    }
}

/// A whole number, in any of the numeric BSON types JSON may have produced.
fn integer(what: &str, value: &Bson) -> Result<i64> {
    match value {
        Bson::Int32(n) => Ok(i64::from(*n)),
        Bson::Int64(n) => Ok(*n),
        // JSON has one number type, so `-3` may arrive as `-3.0`.
        Bson::Double(d) if d.fract() == 0.0 && d.abs() < 9_007_199_254_740_992.0 => Ok(*d as i64),
        // A decimal by its exact value: an integer in `i64`, as an `Int64` is.
        Bson::Decimal128(d) => kimmy_core::decimal::integer_part(d)
            .filter(|part| part.whole && part.in_range)
            .map(|part| part.value)
            .ok_or_else(|| Error::InvalidUpdate(format!("{what} requires an integer"))),
        _ => Err(Error::InvalidUpdate(format!("{what} requires an integer"))),
    }
}

// ---------------------------------------------------------------------------
// Application
// ---------------------------------------------------------------------------

/// Apply an update to an existing document in place.
///
/// `$setOnInsert` is skipped: it speaks only to the document an upsert creates,
/// for which [`apply_on_insert`] is the entry point.
///
/// `now_ms` is passed in rather than read from the clock so that `$currentDate`
/// stays deterministic in tests and consistent with the write's own timestamp.
pub fn apply(update: &Update, doc: &mut Document, now_ms: i64) -> Result<()> {
    apply_to(update, doc, now_ms, Target::Existing)
}

/// Apply an update to an existing document that `filter` matched, resolving a
/// `$` segment to the element the filter matched ([`filter::position`]).
///
/// The position is read from `doc` itself, so each document an update visits
/// has its own. An update with no `$` segment is [`apply`] and the filter is
/// not consulted.
pub fn apply_matched(
    update: &Update,
    filter: &Filter,
    doc: &mut Document,
    now_ms: i64,
) -> Result<()> {
    let at = position_of(update, Some(filter), doc)?;
    apply_to_at(update, doc, now_ms, Target::Existing, at.as_ref())
}

/// What `update` makes of `doc`, which `filter` matched and which stays as it is: what [`apply_matched`] makes of a copy
/// of it. A long value that the update writes over is not copied.
pub fn applied(update: &Update, filter: &Filter, doc: &Document, now_ms: i64) -> Result<Document> {
    let at = position_of(update, Some(filter), doc)?;
    applied_at(update, doc, now_ms, at.as_ref())
}

/// The position that `$` stands for in `doc`, the document as it is stored: the filter may look at a field that the
/// update writes. `None` for an update without one.
pub(crate) fn position_of(
    update: &Update,
    filter: Option<&Filter>,
    doc: &Document,
) -> Result<Option<ArrayPosition>> {
    match filter {
        Some(filter) if update.uses_matched_position() => filter::position(filter, doc),
        _ => Ok(None),
    }
}

/// [`applied`], with the position that `$` stands for.
pub(crate) fn applied_at(
    update: &Update,
    doc: &Document,
    now_ms: i64,
    at: Option<&ArrayPosition>,
) -> Result<Document> {
    let mut next = update.starts_from(doc);
    apply_to_at(update, &mut next, now_ms, Target::Existing, at)?;
    Ok(next)
}

/// Apply an update to the document an upsert is about to insert.
///
/// `doc` arrives already seeded from the filter's equalities. `$setOnInsert`
/// runs first, then every other operator, so `{$setOnInsert: {created: t},
/// $inc: {n: 1}}` creates `{created: t, n: 1}` and later matches only count.
pub fn apply_on_insert(update: &Update, doc: &mut Document, now_ms: i64) -> Result<()> {
    apply_to(update, doc, now_ms, Target::Inserted)
}

/// Which kind of document an update is being applied to.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Target {
    Existing,
    Inserted,
}

fn apply_to(update: &Update, doc: &mut Document, now_ms: i64, target: Target) -> Result<()> {
    apply_to_at(update, doc, now_ms, target, None)
}

/// Every update of every document goes through here, and a document that matched
/// leaves through [`settle_matched_id`]: the one place its `_id` is judged. The
/// routes (`update`, `find_and_modify`, `multi`, a pipeline update) reach it by
/// [`applied`], as [`apply`] and [`apply_matched`] do, and have no other way to a post-image.
pub(crate) fn apply_to_at(
    update: &Update,
    doc: &mut Document,
    now_ms: i64,
    target: Target,
    at: Option<&ArrayPosition>,
) -> Result<()> {
    let stored_id = (target == Target::Existing).then(|| doc.get(ID_FIELD).cloned());
    apply_update_at(update, doc, now_ms, target, at)?;
    if let Some(stored_id) = stored_id {
        settle_matched_id(update, stored_id, doc)?;
    }
    Ok(())
}

/// The `_id` of a document that matched, once the update has run, judged by the result.
///
/// An operator update leaves it as it was, in value and type, compared as stored (`$set: {_id: 1}` over `1` is no change, over `1i64` or `1.0` it is a refusal:
/// q7s2r.out r0137-r0148, r0163-r0176, r0191-r0194). A replacement keeps it as the same
/// `DocId`, stored as the body wrote it (r0183-r0188), and so does a pipeline update
/// (q7s2s.jsonl 1-2, 5-6, 11-12, 29-30, 41-42, 53-54). A result that dropped it, as `$unset`
/// and a rename do, is refused (r0149-r0152); a pipeline that drops it has had the stored
/// one put back before this runs (r0195; q7s2s.jsonl 51-62).
fn settle_matched_id(update: &Update, stored: Option<Bson>, doc: &Document) -> Result<()> {
    let now = doc.get(ID_FIELD);
    let kept = match (update, stored.as_ref(), now) {
        (_, None, None) => true,
        // The same document id, stored as written: a replacement (r0185) and a pipeline
        // update, which may leave `1` as `1i64` (UNRECORDED for a pipeline).
        (Update::Replace(_) | Update::Pipeline(_), Some(was), Some(is)) => {
            matches!(
                (DocId::try_from_bson(was), DocId::try_from_bson(is)),
                (Ok(was), Ok(is)) if was == is
            )
        }
        (Update::Replace(_), ..) => false,
        (_, Some(was), Some(is)) => was == is,
        _ => false,
    };
    if kept {
        return Ok(());
    }
    let show = |id: Option<&Bson>| id.map_or_else(|| "none".to_string(), ToString::to_string);
    Err(Error::InvalidUpdate(format!(
        "_id is immutable and cannot be updated: the document's is {}, and the update would \
         make it {}",
        show(stored.as_ref()),
        show(now)
    )))
}

fn apply_update_at(
    update: &Update,
    doc: &mut Document,
    now_ms: i64,
    target: Target,
    at: Option<&ArrayPosition>,
) -> Result<()> {
    let operations = match update {
        Update::Replace(replacement) => {
            // `_id` belongs to the document's identity, not its contents, and
            // it is stored first, where every write path puts it: a
            // replacement that left it last would be a different document,
            // byte for byte, from the same fields stored by a `PUT`, and
            // would count as a change every time it was sent (ADR-208).
            //
            // The body may name an `_id`, and then it must be the one the
            // document has: the stored one, or the filter's in an upsert's
            // seed. An equal one of another numeric type is stored as written.
            // A body that names none keeps the document's, and in an upsert
            // with no filter `_id` the body's is the one inserted (q7s2b.out
            // lines 133, 138, 142; q7s2d.out lines 122-168).
            //
            // "The same `_id`" is the same `DocId`, as a pipeline update reads
            // it: `1`, `1i64` and `Decimal128("1")` are one id, and a value
            // that is no id at all (a double) is refused, so the document can
            // never be stored under a key the store cannot read.
            let id = match (doc.get(ID_FIELD), replacement.get(ID_FIELD)) {
                (Some(held), Some(named)) => {
                    // A name that is no id (a double) is refused by the id-type rule first,
                    // wherever the document's own `_id` came from: `_id: 5.0` over a filter's
                    // `_id: 5` is not "a change of `_id` to 5" (q7s2o0599, o0606; o0592 is the
                    // same refusal where the filter names none).
                    let is = DocId::try_from_bson(named)?;
                    let same = DocId::try_from_bson(held).is_ok_and(|was| was == is);
                    if !same {
                        return Err(Error::InvalidUpdate(format!(
                            "_id is immutable and cannot be updated: the replacement names _id \
                             {named}, and the document's is {held}"
                        )));
                    }
                    Some(named)
                }
                // Only the document an upsert inserts takes the body's `_id`; a
                // stored one has its own, and is not given one.
                (None, Some(named)) if target == Target::Inserted => {
                    DocId::try_from_bson(named)?;
                    Some(named)
                }
                (None, Some(named)) => {
                    return Err(Error::InvalidUpdate(format!(
                        "_id is immutable and cannot be updated: the replacement names _id \
                         {named}, and the document has none"
                    )));
                }
                (held, None) => held,
            };
            let mut next = Document::new();
            if let Some(id) = id {
                next.insert(ID_FIELD, id.clone());
            }
            for (key, value) in replacement {
                if key != ID_FIELD {
                    next.insert(key.clone(), value.clone());
                }
            }
            *doc = next;
            return Ok(());
        }
        Update::Pipeline(pipeline) => return pipeline.apply(doc),
        Update::Operators(ops) => ops,
    };

    // Two phases. The places every operation's positional path reaches are found
    // in the document as it was before the update, and compared with the
    // places of the others, before anything is written: which elements an array
    // filter selects cannot depend on what an operation written before it did,
    // and an update refused for two writes that meet leaves the document as it
    // found it (ADR-205).
    let applies =
        |op: &Operation| target == Target::Inserted || !matches!(op.kind, OpKind::SetOnInsert(_));
    if target == Target::Inserted
        && operations.iter().any(|op| applies(op) && has_matched_position(&op.path))
    {
        return Err(Error::InvalidUpdate(
            "the `$` positional operator cannot be used when an upsert inserts a document: the \
             filter matched no existing document, so there is no element for it to name"
                .into(),
        ));
    }
    // The document an upsert inserts may take the id the operators give it, if the
    // filter gave none (see `settle_inserted_id`); a matched one is judged by
    // `settle_matched_id`, which `apply_to_at` runs for every update.
    let names_id = target == Target::Inserted
        && operations.iter().any(|op| applies(op) && touches_id(&op.path));
    let seeded_id = if names_id { doc.get(ID_FIELD).cloned() } else { None };
    let places = places_of(operations, doc, at, applies)?;
    if operations.iter().any(|op| has_positional(&op.path) || has_padded_index(op)) {
        refuse_shared_places(operations, doc, at, applies)?;
    }
    // Places too many to hold are found again in this copy as they are written.
    let before =
        if places.iter().any(Places::are_found_again) { doc.clone() } else { Document::new() };

    // Then `$setOnInsert`, only for an inserted document, and everything else.
    let mut made = Made::default();
    // Few fields are taken out one by one, many of them together (`path::Removals`).
    if operations.iter().filter(|op| applies(op) && op.kind.removes()).count() > FEW_REMOVALS {
        made.removals = Some(path::Removals::default());
    }
    let on_insert = |op: &Operation| matches!(op.kind, OpKind::SetOnInsert(_));
    let passes: [&dyn Fn(&Operation) -> bool; 2] = [&on_insert, &|op| !on_insert(op)];
    for pass in passes {
        for (op, places) in operations.iter().zip(&places) {
            if !applies(op) || !pass(op) {
                continue;
            }
            made.settle_removals_before(op, doc)?;
            // One value written to many places is as large as it is written often.
            made.repeated = has_positional(&op.path);
            places.each(&before, at, &mut |path| apply_one(op, path, doc, now_ms, &mut made))?;
        }
    }
    made.settle_removals(doc)?;
    path::settle_created(doc, &made.created);
    if names_id {
        settle_inserted_id(doc, seeded_id)?;
    }
    Ok(())
}

/// The id of the document an upsert inserts, once its operators have run. An id
/// the filter gave is held to: the update may name it, to the same value of the
/// same type, and nothing else (q7s2o.out o0692-o0725). Where the filter gave
/// none the operators' id stands, and is stored first, where every document
/// keeps it (o0736-o0757).
fn settle_inserted_id(doc: &mut Document, seeded: Option<Bson>) -> Result<()> {
    let now = doc.get(ID_FIELD).cloned();
    if let Some(was) = seeded
        && now.as_ref() != Some(&was)
    {
        let found = now.map_or_else(|| "none".to_string(), |id| id.to_string());
        return Err(Error::InvalidUpdate(format!(
            "_id is immutable and cannot be updated: the filter gives _id {was}, and the update \
             would make it {found}"
        )));
    }
    if doc.contains_key(ID_FIELD) && doc.keys().next().map(String::as_str) != Some(ID_FIELD) {
        let mut next = Document::new();
        if let Some(id) = doc.remove(ID_FIELD) {
            next.insert(ID_FIELD, id);
        }
        next.extend(std::mem::take(doc));
        *doc = next;
    }
    Ok(())
}

/// Refuse the update when two operations write to one place of the document, or one inside a
/// place of the other.
///
/// The parser has refused every pair whose paths overlap as written. What it
/// cannot see is two positional paths, or a positional and a plain one, that
/// reach the same element: `items.$[a].qty` and `items.$[].qty` both reach
/// every element `a` selects, and `items.1.qty` and `items.$[].qty` meet at
/// the second. Run only when some operation has a positional path; returns
/// the steps taken.
fn refuse_shared_places(
    operations: &[Operation],
    doc: &Document,
    at: Option<&ArrayPosition>,
    applies: impl Fn(&Operation) -> bool,
) -> Result<usize> {
    crate::update_places::refuse_overlap(operations, Some((doc, at)), applies)
}

/// What the operations of one update have added to its document so far, held to the size a
/// document may have **as it is written**: no two operations write to one place and none removes
/// what another wrote, so all of it is in the document that would be stored.
#[derive(Default)]
struct Made {
    created: path::Created,
    /// The bytes of the values written at the places of positional paths: one value of the
    /// request is written to every element such a path reaches. A value written once is no
    /// larger than the request or the document it came from, and is not counted.
    values: usize,
    /// What those values take in memory, which for one of small fields is many times its bytes.
    values_held: usize,
    /// The memory of all of it, counted to what the request's expressions hold.
    held: Holding,
    /// Whether the operation being applied has a positional path.
    repeated: bool,
    /// The fields the operations of one operator remove, if the update removes many: taken out
    /// before an operation of another operator is applied, so that it reads the document as if
    /// each had gone at its turn. The operations of `$unset` read nothing. Those of `$rename` read
    /// their own two places, which no other operation of the update writes to, and the ways to them
    /// through documents, and show in a refusal only a value that is no document and has none renamed
    /// out of it. The two places of one `$rename` can meet, and then its field is not one to take out
    /// (see [`Made::rename`]).
    removals: Option<path::Removals>,
    removing: Option<std::mem::Discriminant<OpKind>>,
}

/// What a key that an update created takes at the most, its name aside: a document made for it,
/// and its place in the list of what was created.
fn created_key_bytes() -> usize {
    crate::budget::doc_frame(1) + 4 * std::mem::size_of::<(usize, Box<str>)>()
}

impl Made {
    fn set(&mut self, doc: &mut Document, path: &str, value: Bson) -> Result<()> {
        if self.repeated {
            let of = crate::expr::extent(&value);
            self.values = self.values.saturating_add(of.bytes);
            self.values_held = self.values_held.saturating_add(of.held());
        }
        self.check()?;
        path::set_checked(doc, path, value, &mut self.created).map_err(Error::InvalidUpdate)?;
        // A position past the end of an array fills it with nulls up to there.
        self.check()
    }

    /// Move `value`, which is at `from`, to `to`: it is taken out first, and then written.
    ///
    /// The parser lets the two places be one, or one inside the other, and a collection whose
    /// documents are merged whole takes that. Then what is written is where the source was, so the
    /// source cannot be taken out later.
    fn rename(&mut self, doc: &mut Document, from: &str, to: &str, value: Bson) -> Result<()> {
        match &mut self.removals {
            None => {
                path::unset_checked(doc, from);
            }
            // It goes with all that is at the target.
            Some(_) if goes_through(from, to) => {}
            Some(removals) if from != to && !goes_through(to, from) => removals.unset(doc, from)?,
            Some(removals) => {
                // What a value counts for is that of a positional path, which no `$rename` has.
                debug_assert!(!self.repeated);
                removals.move_inside(doc, from, to, value, &mut self.created)?;
                return self.check();
            }
        }
        self.set(doc, to, value)
    }

    fn remove(&mut self, doc: &mut Document, path: &str) -> Result<()> {
        match &mut self.removals {
            Some(removals) => removals.unset(doc, path),
            None => {
                path::unset_checked(doc, path);
                Ok(())
            }
        }
    }

    fn settle_removals_before(&mut self, op: &Operation, doc: &mut Document) -> Result<()> {
        let operator = Some(std::mem::discriminant(&op.kind));
        if self.removing != operator {
            self.settle_removals(doc)?;
            self.removing = operator;
        }
        Ok(())
    }

    fn settle_removals(&mut self, doc: &mut Document) -> Result<()> {
        self.removals.as_mut().map_or(Ok(()), |removals| removals.settle(doc))
    }

    fn check(&mut self) -> Result<()> {
        let (bytes, max) = (self.values.saturating_add(self.created.bytes()), MAX_DOCUMENT_BYTES);
        if bytes > max {
            return Err(Error::DocumentTooLarge { bytes, max });
        }
        let (keys, nulls) = self.created.counts();
        let held = self
            .values_held
            .saturating_add(self.created.bytes())
            .saturating_add(keys.saturating_mul(created_key_bytes()))
            .saturating_add(crate::budget::slots(nulls));
        if held > self.held.bytes() {
            self.held.hold_to(held)?;
        }
        Ok(())
    }
}

/// One operation at one place: `path` is the operation's own, or what its positional segments
/// make of it there.
///
/// Positions stay valid across those applications because `$unset` leaves a
/// null hole rather than shifting the elements after it.
fn apply_one(
    op: &Operation,
    path: &str,
    doc: &mut Document,
    now_ms: i64,
    made: &mut Made,
) -> Result<()> {
    if matches!(
        op.kind,
        OpKind::Pull(_)
            | OpKind::PullWhere(_)
            | OpKind::PullQuery(_)
            | OpKind::PullAll(_)
            | OpKind::Pop(_)
    ) {
        refuse_untraversable(doc, op, path)?;
    }
    // The value an operator computes from is read where its write goes: documents by key,
    // arrays by position only. `path::resolve` reads a position as a field of the elements
    // too and fans out, which made `$inc` of `a.3` over `{a: [{"3": 5}]}` compute from 5 and
    // write 6 at position 3.
    //
    // It is not copied: an array can be nearly all of a document, and the caller already holds
    // the document before the update beside the one that is changed here. An operator that builds
    // on an array, and a rename, take the value out of the document and write it back.
    let current = path::get_checked(doc, path);

    let invalid = |msg: String| Error::InvalidUpdate(msg);
    let mut set = |doc: &mut Document, value: Bson| made.set(doc, path, value);

    match &op.kind {
        // Reached only from `apply_on_insert`, which is what makes it a set.
        OpKind::Set(value) | OpKind::SetOnInsert(value) => {
            set(doc, value.value().into_owned())?;
        }

        OpKind::Unset => made.remove(doc, path)?,

        OpKind::Inc(delta) => {
            // An absent field takes the operand as it is, so `$inc` on a new counter
            // works, and `-0.0` is created as `-0.0`, not as `0 + -0.0` (q7s2k.out
            // k0010).
            let Some(base) = current else {
                return set(doc, delta.clone());
            };
            let result = arithmetic(base, delta, Arith::Add, path)?;
            if !same_double(base, &result) && !same_decimal(base, &result) {
                set(doc, result)?;
            }
        }

        OpKind::Mul(factor) => {
            let base = current.unwrap_or(&Bson::Int32(0));
            let result = arithmetic(base, factor, Arith::Mul, path)?;
            if !same_double(base, &result) {
                set(doc, result)?;
            }
        }

        OpKind::Bit(steps) => {
            // An absent field starts at zero, so `or` and `xor` create it.
            let result = bitwise(current.unwrap_or(&Bson::Int32(0)), steps, path)?;
            set(doc, result)?;
        }

        OpKind::Min(candidate) => {
            let replace = match current {
                Some(existing) => canonical_cmp(candidate, existing) == Ordering::Less,
                // A missing field takes the value outright.
                None => true,
            };
            if replace {
                set(doc, candidate.clone())?;
            } else {
                refuse_untraversable(doc, op, path)?;
            }
        }

        OpKind::Max(candidate) => {
            let replace = match current {
                Some(existing) => canonical_cmp(candidate, existing) == Ordering::Greater,
                None => true,
            };
            if replace {
                set(doc, candidate.clone())?;
            } else {
                refuse_untraversable(doc, op, path)?;
            }
        }

        OpKind::Push(value) => {
            let mut items = take_array(doc, "an array operator", path)?.unwrap_or_default();
            // Room for the one element, and not for as many again.
            items.reserve_exact(1);
            items.push(value.clone());
            set(doc, Bson::Array(items))?;
        }

        OpKind::PushEach(each) => {
            let mut items = take_array(doc, "an array operator", path)?.unwrap_or_default();
            items.reserve_exact(each.values.len());
            // A position past either end clamps to that end, as in Mongo.
            let at = match each.position {
                None => items.len(),
                Some(p) if p >= 0 => usize::try_from(p).unwrap_or(usize::MAX).min(items.len()),
                Some(p) => items
                    .len()
                    .saturating_sub(usize::try_from(p.unsigned_abs()).unwrap_or(usize::MAX)),
            };
            items.splice(at..at, each.values.iter().cloned());
            if let Some(sort) = &each.sort {
                sort.sort(&mut items);
            }
            if let Some(n) = each.slice {
                slice(&mut items, n);
            }
            set(doc, Bson::Array(items))?;
        }

        OpKind::AddToSet(values) => {
            let mut items = take_array(doc, "an array operator", path)?.unwrap_or_default();
            // Members are identified as `$group` identifies a bucket, by the
            // key bytes (ADR-186). The key and the canonical order agree on
            // every value, a `Decimal128` included; the key is the hashable
            // form of that one identity.
            let mut keys: HashSet<Vec<u8>> = items.iter().map(group_key).collect();
            for value in values {
                if keys.insert(group_key(value)) {
                    items.push(value.clone());
                }
            }
            set(doc, Bson::Array(items))?;
        }

        OpKind::Pull(value) => {
            // Pulling from a missing field is a no-op, not an error; from a scalar it
            // is, because the caller believes the field is an array and it is not.
            let Some(items) = take_array(doc, "$pull", path)? else { return Ok(()) };
            deadline::tick_n(items.len())?;
            let kept: Vec<Bson> = items
                .into_iter()
                .filter(|item| canonical_cmp(item, value) != Ordering::Equal)
                .collect();
            set(doc, Bson::Array(kept))?;
        }

        OpKind::PullWhere(condition) => {
            let Some(items) = take_array(doc, "$pull", path)? else { return Ok(()) };
            let mut kept = Vec::with_capacity(items.len());
            for item in items {
                if !filter::matches_pull_element(condition, &item)? {
                    kept.push(item);
                }
            }
            set(doc, Bson::Array(kept))?;
        }

        OpKind::PullQuery(query) => {
            let Some(items) = take_array(doc, "$pull", path)? else { return Ok(()) };
            let mut kept = Vec::with_capacity(items.len());
            for item in items {
                if !filter::matches_pull_query(query, &item)? {
                    kept.push(item);
                }
            }
            set(doc, Bson::Array(kept))?;
        }

        OpKind::PullAll(values) => {
            // Each listed value is matched as `$pull` matches a literal —
            // canonical equality, so `2` removes `2.0`. Pulling from a missing
            // field is a no-op; pulling from a scalar is an error, because the
            // caller believes the field is an array and it is not.
            let Some(items) = take_array(doc, "$pullAll", path)? else { return Ok(()) };
            deadline::tick_n(items.len())?;
            let kept: Vec<Bson> =
                items.into_iter().filter(|item| !values.has_canonical(item)).collect();
            set(doc, Bson::Array(kept))?;
        }

        OpKind::Pop(direction) => {
            // A value that is not an array is refused (code 14), a missing one is
            // no change (q7s2j.out j0793-j0817).
            let Some(mut items) = take_array(doc, "$pop", path)? else {
                return Ok(());
            };
            if !items.is_empty() {
                if *direction == 1 {
                    items.pop();
                } else {
                    items.remove(0);
                }
            }
            set(doc, Bson::Array(items))?;
        }

        OpKind::Rename(target) => {
            match rename_source(doc, path) {
                // A source that is not there is nothing to move, and nothing
                // else is looked at, the destination included (q7s2e.out lines
                // 5-46, q7s2f.out lines 37, 42, 69).
                Source::Missing => return Ok(()),
                // A value that is there inside an array element cannot be moved.
                Source::InArray { prefix } => {
                    return Err(invalid(format!(
                        "$rename: the source field cannot be an array element: {:?} goes through \
                         the array {prefix:?}",
                        path
                    )));
                }
                // A path that goes through a value it cannot enter is refused
                // whether or not anything lies beyond it (q7s2f.out lines 5-63).
                Source::Blocked { part, held } => {
                    return Err(invalid(traverse_refusal("$rename", &part, path, held)));
                }
                Source::Found => {}
            }
            // The destination is judged only for a source that is there: a rename of
            // a missing field onto `_id` is no change (q7s2o.out o0700, o0755).
            if touches_id(target) {
                return Err(invalid("_id is immutable and cannot be renamed onto".into()));
            }
            match rename_way(doc, target) {
                Way::Clear => {}
                Way::Array { prefix, .. } => {
                    return Err(invalid(format!(
                        "$rename: the destination field cannot be an array element: \
                         {target:?} goes through the array {prefix:?}"
                    )));
                }
                // Refused here, before the source is cleared. That keeps a
                // document updated in place as it was for this refusal
                // alone: an update with several operators writes as it
                // goes, and callers apply it to a copy.
                Way::Scalar { prefix } => {
                    let part = prefix.rsplit('.').next().unwrap_or(&prefix);
                    let below = target[prefix.len() + 1..].split('.').next().unwrap_or("");
                    let held = path::get_checked(doc, &prefix).map(ToString::to_string);
                    return Err(invalid(format!(
                        "cannot create field '{below}' in element {{{part}: {}}}",
                        held.unwrap_or_default()
                    )));
                }
            }
            if let Some(value) = path::get_checked_mut(doc, path) {
                let value = std::mem::replace(value, Bson::Null);
                made.rename(doc, path, target, value)?;
            }
        }

        OpKind::CurrentDate => {
            set(doc, Bson::DateTime(bson::DateTime::from_millis(now_ms)))?;
        }
    }
    Ok(())
}

/// Whether an arithmetic result is a double equal to the double stored, which the
/// reference does not write: a stored zero keeps its sign (`-0.0 * -1` leaves
/// `-0.0`), and a NaN is never equal, so it is written (q7s2k.out k0235, k0260,
/// k0677-k0710, k0686).
fn same_double(stored: &Bson, result: &Bson) -> bool {
    matches!((stored, result), (Bson::Double(old), Bson::Double(new)) if old == new)
}

/// Whether an `$inc` result is a `Decimal128` numerically equal to the `Decimal128` stored, which
/// the reference does not write: the stored value stays as it is, bytes included (`5000` plus
/// `0E-2` leaves `5000`, `1.50` plus `0` leaves `1.50`, `-0` plus `0` leaves `-0`, a stored
/// decimal `5` plus the integer `0` leaves `5`; q7s5c.out E1-E5, E8, q7s5b.out D5). A result of
/// another type is written (an `Int32` or a `Double` plus a decimal zero is a decimal: E6, E7),
/// and a NaN is never equal. Two infinities of the same sign are equal: that is the implementation's rule,
/// not a recorded answer. `$mul` is not covered: no recording of it.
fn same_decimal(stored: &Bson, result: &Bson) -> bool {
    let (Bson::Decimal128(old), Bson::Decimal128(new)) = (stored, result) else {
        return false;
    };
    // A stored word the arithmetic cannot produce (a non-canonical coefficient) is rewritten in the
    // canonical form, as it was: it cannot come from the reference, so it is no recorded case.
    if pack_raw(decode_raw(old)) != *old {
        return false;
    }
    match (decode_raw(old), decode_raw(new)) {
        (a @ Raw::Finite { .. }, b @ Raw::Finite { .. }) => arith::sub(&a, &b).is_zero(),
        (Raw::Inf { negative: x }, Raw::Inf { negative: y }) => x == y,
        _ => false,
    }
}

/// What lies in the way of a `$rename` destination in a document: the first
/// value on the path, above its last segment, that is not a sub-document.
enum Way {
    /// A sub-document at every step, or nothing at some step.
    Clear,
    /// An array at `prefix`.
    Array { prefix: String },
    /// A scalar at `prefix`, with a segment still to go through it.
    Scalar { prefix: String },
}

fn rename_way(doc: &Document, path: &str) -> Way {
    let segments = path::segments(path);
    let mut level = doc;
    for (at, segment) in segments[..segments.len() - 1].iter().enumerate() {
        let prefix = || segments[..=at].join(".");
        match level.get(*segment) {
            None => return Way::Clear,
            Some(Bson::Document(child)) => level = child,
            Some(Bson::Array(_)) => {
                return Way::Array { prefix: prefix() };
            }
            Some(_) => return Way::Scalar { prefix: prefix() },
        }
    }
    Way::Clear
}

/// Where a `$rename` source leads in a document.
enum Source<'a> {
    /// Nothing is there: a missing key, an index past the end, a missing leaf.
    Missing,
    /// A value is there, reached through an array by an index.
    InArray { prefix: String },
    /// The path goes through a value it cannot enter, an array by a name or a
    /// scalar or `null` by any segment: `part` is the segment that names it
    /// and `held` the value.
    Blocked { part: String, held: &'a Bson },
    /// A value is there, reached through documents alone.
    Found,
}

/// Walk a `$rename` source: documents by key, arrays by numeric index. A step
/// that finds nothing ends the walk as [`Source::Missing`] before anything
/// further is judged, so an index past the end is a no-op however the path
/// goes on.
fn rename_source<'a>(doc: &'a Document, path: &str) -> Source<'a> {
    let segments = path::segments(path);
    let Some(mut value) = doc.get(segments[0]) else { return Source::Missing };
    let mut array: Option<String> = None;
    for (at, segment) in segments.iter().enumerate().skip(1) {
        let named = segments[at - 1];
        let next = match value {
            Bson::Document(child) => child.get(*segment),
            Bson::Array(items) => match path::array_index(segment) {
                Some(index) => {
                    array.get_or_insert_with(|| segments[..at].join("."));
                    items.get(index)
                }
                None => {
                    return Source::Blocked { part: named.to_string(), held: value };
                }
            },
            other => return Source::Blocked { part: named.to_string(), held: other },
        };
        let Some(next) = next else { return Source::Missing };
        value = next;
    }
    match array {
        Some(prefix) => Source::InArray { prefix },
        None => Source::Found,
    }
}

/// The refusal for a `$rename` source that goes through a value it cannot
/// enter, naming the part of the path that names it.
fn traverse_refusal(operator: &str, part: &str, path: &str, held: &Bson) -> String {
    format!(
        "{operator} cannot use the part ({part} of {path}) to traverse the element \
         ({{{part}: {held}}})"
    )
}

/// Refuse an operation whose path goes through a value it cannot enter (a scalar
/// or `null` by any segment, an array by a field name), where a missing step is
/// no change. The array operators and a `$min` or `$max` that leaves the field
/// as it is write nothing there, and the reference refuses them all the same
/// (q7s2j.out j0800-j0864, q7s2i.out i0418).
fn refuse_untraversable(doc: &Document, op: &Operation, path: &str) -> Result<()> {
    match rename_source(doc, path) {
        Source::Blocked { part, held } => {
            Err(Error::InvalidUpdate(traverse_refusal(op.kind.name(), &part, path, held)))
        }
        _ => Ok(()),
    }
}

/// `$bit` over the stored value: each step in turn, the result an `Int32`
/// while the stored value and every operand are, an `Int64` once any is one
/// (the rule `$inc` follows, without its widening: two 32-bit results never
/// leave 32 bits). Only an integer, or an absent field read as `0`, has bits.
fn bitwise(base: &Bson, steps: &[(BitOp, Bson)], path: &str) -> Result<Bson> {
    let (mut value, mut wide) = match base {
        Bson::Int32(n) => (i64::from(*n), false),
        Bson::Int64(n) => (*n, true),
        other => {
            return Err(Error::InvalidUpdate(format!(
                "cannot apply $bit to field {path:?} of type {}: it must be an int or a long",
                type_name(other)
            )));
        }
    };
    for (op, operand) in steps {
        let operand = match operand {
            Bson::Int32(n) => i64::from(*n),
            Bson::Int64(n) => {
                wide = true;
                *n
            }
            // `parse_bit` admits only integers; refuse rather than guess.
            other => {
                return Err(Error::InvalidUpdate(format!(
                    "$bit needs an integer operand, found {}",
                    type_name(other)
                )));
            }
        };
        value = match op {
            BitOp::And => value & operand,
            BitOp::Or => value | operand,
            BitOp::Xor => value ^ operand,
        };
    }
    // Sign-extended 32-bit operands give a result that fits 32 bits whenever
    // every input did, so the narrowing cannot fail for a narrow result.
    Ok(match (wide, i32::try_from(value)) {
        (false, Ok(n)) => Bson::Int32(n),
        _ => Bson::Int64(value),
    })
}

enum Arith {
    Add,
    Mul,
}

impl Arith {
    fn name(&self) -> &'static str {
        match self {
            Arith::Add => "$inc",
            Arith::Mul => "$mul",
        }
    }
}

/// Apply arithmetic, keeping the narrowest integer type that holds the result.
///
/// A `Decimal128` on either side makes the result one (ADR-252), exact and
/// rounded once; see [`decimal_arithmetic`].
fn arithmetic(base: &Bson, operand: &Bson, op: Arith, path: &str) -> Result<Bson> {
    if matches!(base, Bson::Decimal128(_)) || matches!(operand, Bson::Decimal128(_)) {
        return decimal_arithmetic(base, operand, &op, path);
    }
    let both_int = matches!(base, Bson::Int32(_) | Bson::Int64(_))
        && matches!(operand, Bson::Int32(_) | Bson::Int64(_));

    if both_int {
        let a = as_i64(base).expect("checked int");
        let b = as_i64(operand).expect("checked int");
        let result = match op {
            Arith::Add => a.checked_add(b),
            Arith::Mul => a.checked_mul(b),
        };
        // On overflow, widening to a double loses precision silently; refusing
        // is the honest outcome.
        return match result {
            // The narrowest type that holds the result: two int32s stay an
            // int32 until the result no longer fits one, and anything with an
            // int64 operand is an int64.
            Some(v) => match (base, operand) {
                (Bson::Int32(_), Bson::Int32(_)) => {
                    Ok(i32::try_from(v).map_or(Bson::Int64(v), Bson::Int32))
                }
                _ => Ok(Bson::Int64(v)),
            },
            None => Err(Error::InvalidUpdate(format!(
                "arithmetic on field {path:?} overflowed a 64-bit integer"
            ))),
        };
    }

    let a = as_f64(base).ok_or_else(|| {
        Error::InvalidUpdate(format!("cannot apply arithmetic to non-numeric field {path:?}"))
    })?;
    let b = as_f64(operand).ok_or_else(|| {
        Error::InvalidUpdate("cannot apply arithmetic with a non-numeric operand".to_string())
    })?;
    Ok(Bson::Double(match op {
        Arith::Add => a + b,
        Arith::Mul => a * b,
    }))
}

/// `$inc` and `$mul` where the stored value or the operand is a `Decimal128`.
///
/// - An integer enters exactly. A stored double enters by R1 (its exact binary
///   value rounded once to 34 digits), exact or not: the value the database
///   already holds and compares by.
/// - **A double operand meeting a stored decimal must convert exactly.** An
///   operand double is almost always the parse of decimal text, and widening
///   it would store its binary noise in a decimal field (`$inc 0.01` on `19.99`
///   would store `20.00000000000000000020816681711722`), so it is refused with
///   the spelling that does what was meant. `0.5`, `0.25`, `2.0`, the
///   integers, the infinities and a NaN are exact and are applied.
/// - An overflow from finite inputs is refused, as an `Int64` overflow is; an
///   infinite input gives its IEEE result. Underflow is gradual and accepted.
fn decimal_arithmetic(base: &Bson, operand: &Bson, op: &Arith, path: &str) -> Result<Bson> {
    let stored = match base {
        Bson::Int32(n) => arith::from_i64(i64::from(*n)),
        Bson::Int64(n) => arith::from_i64(*n),
        Bson::Double(d) => arith::from_binary64(d.to_bits()).0,
        Bson::Decimal128(d) => decode_raw(d),
        _ => {
            return Err(Error::InvalidUpdate(format!(
                "cannot apply arithmetic to non-numeric field {path:?}"
            )));
        }
    };
    let given = match operand {
        Bson::Int32(n) => arith::from_i64(i64::from(*n)),
        Bson::Int64(n) => arith::from_i64(*n),
        Bson::Double(d) => {
            let (raw, inexact) = arith::from_binary64(d.to_bits());
            if inexact && matches!(base, Bson::Decimal128(_)) {
                return Err(Error::InvalidUpdate(format!(
                    "{} on field {path:?}: the double {d:?} is not exactly a decimal (it is \
                     {}\u{2026}); send {{\"$numberDecimal\": \"{d:?}\"}}",
                    op.name(),
                    pack_raw(raw),
                )));
            }
            raw
        }
        Bson::Decimal128(d) => decode_raw(d),
        _ => {
            return Err(Error::InvalidUpdate(
                "cannot apply arithmetic with a non-numeric operand".to_string(),
            ));
        }
    };
    let result = match op {
        Arith::Add => arith::add(&stored, &given),
        Arith::Mul => arith::mul(&stored, &given),
    };
    let infinite_input = matches!(stored, Raw::Inf { .. }) || matches!(given, Raw::Inf { .. });
    if matches!(result, Raw::Inf { .. }) && !infinite_input {
        return Err(Error::InvalidUpdate(format!(
            "arithmetic on field {path:?} overflowed a Decimal128"
        )));
    }
    Ok(Bson::Decimal128(pack_raw(result)))
}

fn as_i64(value: &Bson) -> Option<i64> {
    match value {
        Bson::Int32(v) => Some(i64::from(*v)),
        Bson::Int64(v) => Some(*v),
        _ => None,
    }
}

fn as_f64(value: &Bson) -> Option<f64> {
    match value {
        Bson::Int32(v) => Some(f64::from(*v)),
        Bson::Int64(v) => Some(*v as f64),
        Bson::Double(v) => Some(*v),
        _ => None,
    }
}

/// Keep the first `n` elements, or the last `-n` when `n` is negative.
fn slice(items: &mut Vec<Bson>, n: i64) {
    if n >= 0 {
        items.truncate(usize::try_from(n).unwrap_or(usize::MAX));
    } else {
        let keep = usize::try_from(n.unsigned_abs()).unwrap_or(usize::MAX);
        if keep < items.len() {
            items.drain(..items.len() - keep);
        }
    }
}

/// The array at `path`, taken out of `doc` for `operator` to change and write back: `None` where
/// nothing is there, and refused where the value is not an array, because the caller believes it is
/// one.
///
/// It is the array itself and not a copy, and an empty one is left in its place. So an update that
/// is refused after this leaves a document without it, which is why updates are applied to a copy.
fn take_array(doc: &mut Document, operator: &str, path: &str) -> Result<Option<Vec<Bson>>> {
    match path::get_checked_mut(doc, path) {
        None => Ok(None),
        Some(Bson::Array(items)) => Ok(Some(std::mem::take(items))),
        Some(_) => Err(Error::InvalidUpdate(format!(
            "cannot apply {operator} to non-array field {path:?}"
        ))),
    }
}

#[cfg(test)]
mod tests {
    use bson::doc;

    use super::*;

    const NOW: i64 = 1_700_000_000_000;

    fn applied(update: Document, mut doc: Document) -> Document {
        let parsed = parse(&update).unwrap_or_else(|e| panic!("parse failed: {e}"));
        apply(&parsed, &mut doc, NOW).unwrap_or_else(|e| panic!("apply failed: {e}"));
        doc
    }

    fn apply_err(update: Document, mut doc: Document) -> String {
        let parsed = match parse(&update) {
            Ok(p) => p,
            Err(e) => return e.to_string(),
        };
        apply(&parsed, &mut doc, NOW).unwrap_err().to_string()
    }

    /// A long array is nearly all of what its document takes in memory, and whoever applies an
    /// update holds the document as it was besides. The text of an element is at one place in
    /// memory, so a copy of the array would have it at another.
    #[test]
    fn an_array_is_changed_and_a_field_renamed_without_a_copy_of_the_value() {
        let text = "an element that stays";
        let at = |doc: &Document, list: &str| match path::get_checked(doc, list) {
            Some(Bson::Array(items)) => items
                .iter()
                .find_map(|item| item.as_str().filter(|found| *found == text).map(str::as_ptr))
                .unwrap_or_else(|| panic!("{list}: {items:?}")),
            other => panic!("{list}: {other:?}"),
        };
        for (update, list) in [
            (doc! {"$push": {"a.0.l": "z"}}, "a.0.l"),
            (doc! {"$push": {"a.0.l": {"$each": ["z", "b"], "$position": 0}}}, "a.0.l"),
            (doc! {"$push": {"a.0.l": {"$each": ["z"], "$sort": 1, "$slice": 3}}}, "a.0.l"),
            (doc! {"$addToSet": {"a.0.l": {"$each": ["z", "y"]}}}, "a.0.l"),
            (doc! {"$pull": {"a.0.l": "y"}}, "a.0.l"),
            (doc! {"$pull": {"a.0.l": {"$gt": "x"}}}, "a.0.l"),
            (doc! {"$pull": {"a.0.l": {"q": 1}}}, "a.0.l"),
            (doc! {"$pullAll": {"a.0.l": ["y", "w"]}}, "a.0.l"),
            (doc! {"$pop": {"a.0.l": 1}}, "a.0.l"),
            (doc! {"$pop": {"a.0.l": -1}}, "a.0.l"),
            (doc! {"$rename": {"l": "o.l"}}, "o.l"),
        ] {
            let list_of = || vec!["w", text, "y"];
            let mut doc = doc! {"_id": 1, "l": list_of(), "a": [{"l": list_of()}]};
            let before = at(&doc, if list == "o.l" { "l" } else { list });
            apply(&parse(&update).unwrap(), &mut doc, NOW).unwrap();
            assert_eq!(at(&doc, list), before, "{update}");
        }
    }

    #[test]
    fn the_array_filters_of_one_update_hold_their_regex_patterns_under_one_budget() {
        // Three entries of one Unicode word class repeated 15 times each: about
        // 2.4 MiB held for the whole update, past the 2 MiB one filter may hold;
        // two fit.
        let w = kimmy_core::regex::UNICODE_WORD_CLASS;
        let entry = |id: &str| doc! { format!("{id}.s"): { "$regex": format!("{w}{{15}}{id}") } };
        let two = doc! { "$set": { "a.$[x].s": 1, "b.$[y].s": 1 } };
        parse_with_filters(&two, &[entry("x"), entry("y")]).unwrap();
        let three = doc! { "$set": { "a.$[x].s": 1, "b.$[y].s": 1, "c.$[z].s": 1 } };
        let err = parse_with_filters(&three, &[entry("x"), entry("y"), entry("z")])
            .unwrap_err()
            .to_string();
        assert!(err.contains("more than 2 MiB together"), "{err}");
    }

    #[test]
    fn set_writes_scalars_and_nested_paths() {
        assert_eq!(applied(doc! { "$set": { "a": 2 } }, doc! { "a": 1 }), doc! { "a": 2 });
        assert_eq!(applied(doc! { "$set": { "a.b": 1 } }, doc! {}), doc! { "a": { "b": 1 } });
    }

    #[test]
    fn unset_removes_a_field() {
        assert_eq!(
            applied(doc! { "$unset": { "a": "" } }, doc! { "a": 1, "b": 2 }),
            doc! { "b": 2 }
        );
    }

    #[test]
    fn inc_starts_a_missing_field_from_zero() {
        assert_eq!(applied(doc! { "$inc": { "n": 5 } }, doc! {}), doc! { "n": 5 });
        assert_eq!(applied(doc! { "$inc": { "n": 5 } }, doc! { "n": 1 }), doc! { "n": 6 });
        assert_eq!(applied(doc! { "$inc": { "n": -2 } }, doc! { "n": 1 }), doc! { "n": -1 });
    }

    /// The double a field holds in `doc`, from its bits, so that `-0.0` is not `0.0`.
    fn bits_of(doc: &Document, field: &str) -> u64 {
        match doc.get(field) {
            Some(Bson::Double(d)) => d.to_bits(),
            other => panic!("a double wanted, found {other:?}"),
        }
    }

    /// k0010 (q7s2k.out line 59): `$inc` of `-0.0` over a missing field creates it as
    /// `-0.0`, not as the `0.0` that `0 + -0.0` is.
    #[test]
    fn inc_of_a_missing_field_stores_the_operand_as_it_is() {
        let out = applied(doc! { "$inc": { "n": -0.0 } }, doc! {});
        assert_eq!(bits_of(&out, "n"), (-0.0_f64).to_bits());
        let out = applied(doc! { "$inc": { "n": 0.0 } }, doc! {});
        assert_eq!(bits_of(&out, "n"), 0.0_f64.to_bits());
        assert_eq!(applied(doc! { "$inc": { "n": 7_i64 } }, doc! {}), doc! { "n": 7_i64 });
        assert_eq!(applied(doc! { "$inc": { "n": 2.5 } }, doc! {}), doc! { "n": 2.5 });
    }

    /// A double the arithmetic leaves equal to the stored one is not written, so a stored
    /// zero keeps its sign: k0677 (q7s2k.out line 4061), k0680 (4079), k0685 (4109), k0702
    /// (4211), k0710 (4259), and `$inc` of `-0.0` over a stored `0.0`, k0260 (1559), and
    /// over `-0.0`, k0235 (1409). A result that differs, or a NaN, is written (k0686, 4115).
    #[test]
    fn a_result_equal_to_the_stored_double_leaves_it_as_it_was() {
        let neg = (-0.0_f64).to_bits();
        let pos = 0.0_f64.to_bits();
        for (update, stored, kept) in [
            (doc! { "$mul": { "n": -1 } }, -0.0, neg),
            (doc! { "$mul": { "n": i32::MIN } }, -0.0, neg),
            (doc! { "$mul": { "n": -0.0 } }, -0.0, neg),
            (doc! { "$mul": { "n": -1 } }, 0.0, pos),
            (doc! { "$mul": { "n": i32::MIN } }, 0.0, pos),
            (doc! { "$mul": { "n": -0.0 } }, 0.0, pos),
            (doc! { "$inc": { "n": -0.0 } }, 0.0, pos),
            (doc! { "$inc": { "n": -0.0 } }, -0.0, neg),
        ] {
            let out = applied(update.clone(), doc! { "n": stored });
            assert_eq!(bits_of(&out, "n"), kept, "{update} over {stored:?}");
        }
        let out = applied(doc! { "$mul": { "n": f64::NAN } }, doc! { "n": -0.0 });
        assert!(matches!(out.get("n"), Some(Bson::Double(d)) if d.is_nan()));
        let out = applied(doc! { "$inc": { "n": 1 } }, doc! { "n": -0.0 });
        assert_eq!(out, doc! { "n": 1.0 });
    }

    #[test]
    fn arithmetic_keeps_integers_integral() {
        // Silently widening to a double would lose precision on large ids.
        let out = applied(doc! { "$inc": { "n": 1 } }, doc! { "n": 9_007_199_254_740_992i64 });
        assert_eq!(out.get_i64("n").unwrap(), 9_007_199_254_740_993);
    }

    #[test]
    fn arithmetic_keeps_the_narrowest_integer_type_that_holds_the_result() {
        let n = |update: Document, doc: Document| applied(update, doc).get("n").cloned().unwrap();
        // int32 with int32 stays int32, for both operators and for an absent field.
        assert_eq!(n(doc! { "$inc": { "n": 1 } }, doc! { "n": 5 }), Bson::Int32(6));
        assert_eq!(n(doc! { "$mul": { "n": 3 } }, doc! { "n": 4 }), Bson::Int32(12));
        assert_eq!(n(doc! { "$inc": { "n": 7 } }, doc! {}), Bson::Int32(7));
        assert_eq!(n(doc! { "$mul": { "n": 7 } }, doc! {}), Bson::Int32(0));
        assert_eq!(n(doc! { "$inc": { "n": 0 } }, doc! { "n": 5 }), Bson::Int32(5));
        // Past the int32 range it becomes an int64, in both directions.
        assert_eq!(
            n(doc! { "$inc": { "n": 1 } }, doc! { "n": i32::MAX }),
            Bson::Int64(i64::from(i32::MAX) + 1)
        );
        assert_eq!(
            n(doc! { "$inc": { "n": -1 } }, doc! { "n": i32::MIN }),
            Bson::Int64(i64::from(i32::MIN) - 1)
        );
        assert_eq!(
            n(doc! { "$mul": { "n": 2 } }, doc! { "n": i32::MAX }),
            Bson::Int64(i64::from(i32::MAX) * 2)
        );
        // An int64 on either side gives an int64, even when the result fits an int32.
        assert_eq!(n(doc! { "$inc": { "n": 1i64 } }, doc! { "n": 5 }), Bson::Int64(6));
        assert_eq!(n(doc! { "$inc": { "n": 1 } }, doc! { "n": 5i64 }), Bson::Int64(6));
        assert_eq!(n(doc! { "$inc": { "n": 1i64 } }, doc! {}), Bson::Int64(1));
        assert_eq!(n(doc! { "$mul": { "n": 2 } }, doc! { "n": 5i64 }), Bson::Int64(10));
        // Any double gives a double.
        assert_eq!(n(doc! { "$inc": { "n": 1.0 } }, doc! { "n": 5 }), Bson::Double(6.0));
        assert_eq!(n(doc! { "$mul": { "n": 2 } }, doc! { "n": 2.5 }), Bson::Double(5.0));
    }

    #[test]
    fn arithmetic_promotes_to_double_when_either_side_is_one() {
        assert_eq!(applied(doc! { "$inc": { "n": 0.5 } }, doc! { "n": 1 }), doc! { "n": 1.5 });
    }

    #[test]
    fn integer_overflow_is_refused_rather_than_silently_widened() {
        let err = apply_err(doc! { "$inc": { "n": 1 } }, doc! { "n": i64::MAX });
        assert!(err.contains("overflow"), "unhelpful error: {err}");
    }

    #[test]
    fn arithmetic_on_a_non_numeric_field_is_an_error() {
        let err = apply_err(doc! { "$inc": { "s": 1 } }, doc! { "s": "text" });
        assert!(err.contains("non-numeric"), "unhelpful error: {err}");
    }

    #[test]
    fn mul_multiplies() {
        assert_eq!(applied(doc! { "$mul": { "n": 3 } }, doc! { "n": 4 }), doc! { "n": 12 });
        // A missing field is treated as zero, as in Mongo.
        assert_eq!(applied(doc! { "$mul": { "n": 3 } }, doc! {}), doc! { "n": 0 });
    }

    #[test]
    fn min_and_max_only_move_in_one_direction() {
        assert_eq!(applied(doc! { "$min": { "n": 1 } }, doc! { "n": 5 }), doc! { "n": 1 });
        assert_eq!(applied(doc! { "$min": { "n": 9 } }, doc! { "n": 5 }), doc! { "n": 5 });
        assert_eq!(applied(doc! { "$max": { "n": 9 } }, doc! { "n": 5 }), doc! { "n": 9 });
        assert_eq!(applied(doc! { "$max": { "n": 1 } }, doc! { "n": 5 }), doc! { "n": 5 });
        // A missing field takes the value outright.
        assert_eq!(applied(doc! { "$min": { "n": 3 } }, doc! {}), doc! { "n": 3 });
    }

    #[test]
    fn push_appends_and_creates_missing_arrays() {
        assert_eq!(applied(doc! { "$push": { "a": 2 } }, doc! { "a": [1] }), doc! { "a": [1, 2] });
        assert_eq!(applied(doc! { "$push": { "a": 1 } }, doc! {}), doc! { "a": [1] });
    }

    #[test]
    fn push_each_appends_several() {
        assert_eq!(
            applied(doc! { "$push": { "a": { "$each": [2, 3] } } }, doc! { "a": [1] }),
            doc! { "a": [1, 2, 3] }
        );
    }

    #[test]
    fn push_slice_keeps_one_end_or_empties() {
        let push = |slice: i32| doc! { "$push": { "a": { "$each": [4, 5], "$slice": slice } } };
        let base = doc! { "a": [1, 2, 3] };
        assert_eq!(applied(push(2), base.clone()), doc! { "a": [1, 2] });
        assert_eq!(applied(push(-2), base.clone()), doc! { "a": [4, 5] });
        assert_eq!(applied(push(0), base.clone()), doc! { "a": [] });
        // A slice wider than the array keeps everything.
        assert_eq!(applied(push(10), base.clone()), doc! { "a": [1, 2, 3, 4, 5] });
        assert_eq!(applied(push(-10), base), doc! { "a": [1, 2, 3, 4, 5] });
        // JSON has one number type, so an integral double is an integer.
        assert_eq!(
            applied(
                doc! { "$push": { "a": { "$each": [], "$slice": -1.0 } } },
                doc! { "a": [1, 2] }
            ),
            doc! { "a": [2] }
        );
    }

    #[test]
    fn push_sort_by_a_field_through_an_array_compares_the_value_whole_and_descending_reverses_it() {
        // q7s3m0035 and q7s3m0036 (an empty `$each` and a `$sort` only), over
        // `[{s: 3}, {s: [0, 5]}, {s: [1, 2]}]`: the key is compared as a whole value, a number
        // before any array and arrays element by element, and descending is the reverse of
        // ascending. (A find or an aggregation `$sort` reduces the array to its least or
        // greatest element instead; that rule is not this one.)
        let a = doc! { "a": [doc! { "s": [0, 5] }, doc! { "s": 3 }, doc! { "s": [1, 2] }] };
        let asc =
            applied(doc! { "$push": { "a": { "$each": [], "$sort": { "s": 1 } } } }, a.clone());
        assert_eq!(
            asc,
            doc! { "a": [doc! { "s": 3 }, doc! { "s": [0, 5] }, doc! { "s": [1, 2] }] }
        );
        let desc = applied(doc! { "$push": { "a": { "$each": [], "$sort": { "s": -1 } } } }, a);
        assert_eq!(
            desc,
            doc! { "a": [doc! { "s": [1, 2] }, doc! { "s": [0, 5] }, doc! { "s": 3 }] }
        );
    }

    #[test]
    fn push_sort_orders_scalars_and_subdocuments() {
        assert_eq!(
            applied(doc! { "$push": { "a": { "$each": [2], "$sort": 1 } } }, doc! { "a": [3, 1] }),
            doc! { "a": [1, 2, 3] }
        );
        assert_eq!(
            applied(doc! { "$push": { "a": { "$each": [2], "$sort": -1 } } }, doc! { "a": [3, 1] }),
            doc! { "a": [3, 2, 1] }
        );
        // Documents sort by the named field, with a missing field as null —
        // so a stray scalar element sorts first rather than failing.
        let out = applied(
            doc! { "$push": { "a": { "$each": [{ "s": 5 }, 9], "$sort": { "s": -1 } } } },
            doc! { "a": [{ "s": 7 }, { "s": 3 }] },
        );
        assert_eq!(out, doc! { "a": [{ "s": 7 }, { "s": 5 }, { "s": 3 }, 9] });
        // Several keys, dotted paths, mixed direction.
        let out = applied(
            doc! { "$push": { "a": { "$each": [], "$sort": { "g": 1, "v.n": -1 } } } },
            doc! { "a": [{ "g": 2, "v": { "n": 1 } }, { "g": 1, "v": { "n": 1 } }, { "g": 1, "v": { "n": 2 } }] },
        );
        assert_eq!(
            out,
            doc! { "a": [{ "g": 1, "v": { "n": 2 } }, { "g": 1, "v": { "n": 1 } }, { "g": 2, "v": { "n": 1 } }] }
        );
        // Sorting is by canonical order, so 2 and 2.0 tie and 10 follows 9.
        assert_eq!(
            applied(
                doc! { "$push": { "a": { "$each": [10], "$sort": 1 } } },
                doc! { "a": [9, 2.0, 2] }
            ),
            doc! { "a": [2.0, 2, 9, 10] }
        );
    }

    #[test]
    fn push_position_inserts_from_either_end() {
        let push =
            |position: i32| doc! { "$push": { "a": { "$each": [9, 8], "$position": position } } };
        let base = doc! { "a": [1, 2, 3] };
        assert_eq!(applied(push(0), base.clone()), doc! { "a": [9, 8, 1, 2, 3] });
        assert_eq!(applied(push(1), base.clone()), doc! { "a": [1, 9, 8, 2, 3] });
        assert_eq!(applied(push(-1), base.clone()), doc! { "a": [1, 2, 9, 8, 3] });
        // Beyond either end clamps rather than erroring.
        assert_eq!(applied(push(50), base.clone()), doc! { "a": [1, 2, 3, 9, 8] });
        assert_eq!(applied(push(-50), base.clone()), doc! { "a": [9, 8, 1, 2, 3] });
        // A missing field is an empty array; every position is its start.
        assert_eq!(applied(push(2), doc! {}), doc! { "a": [9, 8] });
    }

    #[test]
    fn push_modifiers_apply_as_position_then_sort_then_slice() {
        // The capped-history idiom: append, order, keep the newest three.
        let out = applied(
            doc! { "$push": { "h": {
                "$each": [{ "t": 5, "e": "e" }, { "t": 2, "e": "b" }],
                "$sort": { "t": 1 },
                "$slice": -3,
            } } },
            doc! { "h": [{ "t": 1, "e": "a" }, { "t": 3, "e": "c" }, { "t": 4, "e": "d" }] },
        );
        assert_eq!(
            out,
            doc! { "h": [{ "t": 3, "e": "c" }, { "t": 4, "e": "d" }, { "t": 5, "e": "e" }] }
        );
        // Position, then sort, then slice — the position is observable only
        // through the slice when there is no sort, and not at all with one.
        assert_eq!(
            applied(
                doc! { "$push": { "a": { "$each": [0], "$position": 0, "$slice": 2 } } },
                doc! { "a": [1, 2, 3] }
            ),
            doc! { "a": [0, 1] }
        );
        assert_eq!(
            applied(
                doc! { "$push": { "a": { "$each": [0], "$position": 0, "$sort": -1, "$slice": 2 } } },
                doc! { "a": [1, 2, 3] }
            ),
            doc! { "a": [3, 2] }
        );
        // An empty $each still sorts and slices what is there.
        assert_eq!(
            applied(
                doc! { "$push": { "a": { "$each": [], "$sort": 1, "$slice": 2 } } },
                doc! { "a": [3, 1, 2] }
            ),
            doc! { "a": [1, 2] }
        );
    }

    #[test]
    fn push_modifiers_require_each_and_reject_strangers() {
        let err = apply_err(doc! { "$push": { "a": { "$slice": -3 } } }, doc! {});
        assert!(err.contains("requires $each"), "unhelpful error: {err}");
        let err = apply_err(doc! { "$push": { "a": { "$each": 1 } } }, doc! {});
        assert!(err.contains("$each requires an array"), "unhelpful error: {err}");
        let err = apply_err(doc! { "$push": { "a": { "$each": [1], "$slise": 1 } } }, doc! {});
        assert!(err.contains("unrecognized clause \"$slise\""), "unhelpful error: {err}");
        // A plain field alongside modifiers is neither a value nor a modifier.
        let err = apply_err(doc! { "$push": { "a": { "$each": [1], "x": 1 } } }, doc! {});
        assert!(err.contains("unrecognized clause \"x\""), "unhelpful error: {err}");
        for bad in [
            doc! { "$push": { "a": { "$each": [1], "$slice": 1.5 } } },
            doc! { "$push": { "a": { "$each": [1], "$slice": "3" } } },
            doc! { "$push": { "a": { "$each": [1], "$position": true } } },
            doc! { "$push": { "a": { "$each": [1], "$sort": 2 } } },
            doc! { "$push": { "a": { "$each": [1], "$sort": {} } } },
            doc! { "$push": { "a": { "$each": [1], "$sort": { "t": "asc" } } } },
        ] {
            assert!(parse(&bad).is_err(), "accepted {bad}");
        }
        // A document without modifiers is still a value to push.
        assert_eq!(
            applied(doc! { "$push": { "a": { "x": 1 } } }, doc! { "a": [] }),
            doc! { "a": [{ "x": 1 }] }
        );
    }

    #[test]
    fn add_to_set_takes_each_and_nothing_else() {
        assert_eq!(
            applied(doc! { "$addToSet": { "a": { "$each": [2, 3] } } }, doc! { "a": [1, 2] }),
            doc! { "a": [1, 2, 3] }
        );
        let err = apply_err(doc! { "$addToSet": { "a": { "$each": [1], "$slice": 1 } } }, doc! {});
        assert!(err.contains("unrecognized clause \"$slice\""), "unhelpful error: {err}");
    }

    #[test]
    fn push_onto_a_non_array_is_an_error() {
        let err = apply_err(doc! { "$push": { "a": 1 } }, doc! { "a": "scalar" });
        assert!(err.contains("non-array"), "unhelpful error: {err}");
    }

    #[test]
    fn add_to_set_skips_duplicates() {
        assert_eq!(
            applied(doc! { "$addToSet": { "a": 2 } }, doc! { "a": [1, 2] }),
            doc! { "a": [1, 2] }
        );
        assert_eq!(
            applied(doc! { "$addToSet": { "a": 3 } }, doc! { "a": [1, 2] }),
            doc! { "a": [1, 2, 3] }
        );
        // Equality is numeric, so 2 and 2.0 are the same member.
        assert_eq!(
            applied(doc! { "$addToSet": { "a": 2.0 } }, doc! { "a": [1, 2] }),
            doc! { "a": [1, 2] }
        );
    }

    #[test]
    fn pull_removes_every_matching_element() {
        assert_eq!(
            applied(doc! { "$pull": { "a": 2 } }, doc! { "a": [1, 2, 3, 2] }),
            doc! { "a": [1, 3] }
        );
        // Pulling from a missing field is a no-op.
        assert_eq!(applied(doc! { "$pull": { "a": 2 } }, doc! { "b": 1 }), doc! { "b": 1 });
    }

    #[test]
    fn pull_all_removes_every_listed_value() {
        assert_eq!(
            applied(doc! { "$pullAll": { "a": [1, 3] } }, doc! { "a": [1, 2, 3, 1, 4, 3] }),
            doc! { "a": [2, 4] }
        );
        // Equality is canonical, so 2 removes 2.0 and a document matches whole.
        assert_eq!(
            applied(doc! { "$pullAll": { "a": [2, {"k": 1}] } }, doc! { "a": [2.0, {"k": 1}, 5] }),
            doc! { "a": [5] }
        );
        // A value that is not present changes nothing.
        assert_eq!(
            applied(doc! { "$pullAll": { "a": [9] } }, doc! { "a": [1, 2] }),
            doc! { "a": [1, 2] }
        );
    }

    #[test]
    fn pull_all_from_a_missing_field_is_a_no_op() {
        assert_eq!(applied(doc! { "$pullAll": { "a": [1] } }, doc! { "b": 1 }), doc! { "b": 1 });
    }

    #[test]
    fn pull_all_from_a_non_array_is_an_error() {
        let err = apply_err(doc! { "$pullAll": { "a": [1] } }, doc! { "a": 1 });
        assert!(err.contains("non-array"), "unhelpful error: {err}");
    }

    #[test]
    fn pull_all_requires_an_array_argument() {
        // `{$pullAll: {a: 1}}` is the shape of a `$pull`; accepting it would
        // make the two operators interchangeable by accident.
        let err = parse(&doc! { "$pullAll": { "a": 1 } }).unwrap_err().to_string();
        assert!(err.contains("array"), "unhelpful error: {err}");
    }

    #[test]
    fn pop_removes_from_either_end() {
        assert_eq!(
            applied(doc! { "$pop": { "a": 1 } }, doc! { "a": [1, 2, 3] }),
            doc! { "a": [1, 2] }
        );
        assert_eq!(
            applied(doc! { "$pop": { "a": -1 } }, doc! { "a": [1, 2, 3] }),
            doc! { "a": [2, 3] }
        );
        // Popping an empty array is a no-op rather than an error.
        assert_eq!(applied(doc! { "$pop": { "a": 1 } }, doc! { "a": [] }), doc! { "a": [] });
    }

    #[test]
    fn pop_rejects_directions_other_than_one() {
        assert!(parse(&doc! { "$pop": { "a": 2 } }).is_err());
    }

    /// A double that is `1` or `-1` is a direction, j1388 (q7s2j.out line 8366) and j1394
    /// (line 8403); any other number is not: `0` (j1406, line 8477), `2` (j1412, 8514),
    /// `1.5` (j1430, 8625). UNRECORDED: `2.0`, `-0.0`, `NaN`, the infinities.
    #[test]
    fn pop_takes_a_double_that_is_one_or_minus_one() {
        assert_eq!(
            applied(doc! { "$pop": { "a": 1.0 } }, doc! { "a": [1, 2, 3] }),
            doc! { "a": [1, 2] }
        );
        assert_eq!(
            applied(doc! { "$pop": { "a": -1.0 } }, doc! { "a": [1, 2, 3] }),
            doc! { "a": [2, 3] }
        );
        for bad in [0.0, -0.0, 1.5, 2.0, -2.0, f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
            assert!(parse(&doc! { "$pop": { "a": bad } }).is_err(), "{bad}");
        }
        for bad in [0, 2, -2] {
            assert!(parse(&doc! { "$pop": { "a": bad } }).is_err(), "{bad}");
        }
    }

    #[test]
    fn rename_moves_a_field() {
        assert_eq!(applied(doc! { "$rename": { "a": "b" } }, doc! { "a": 1 }), doc! { "b": 1 });
        // Renaming a missing field is a no-op.
        assert_eq!(applied(doc! { "$rename": { "a": "b" } }, doc! { "c": 1 }), doc! { "c": 1 });
    }

    #[test]
    fn current_date_uses_the_supplied_timestamp() {
        let out = applied(doc! { "$currentDate": { "at": true } }, doc! {});
        assert_eq!(out.get_datetime("at").unwrap().timestamp_millis(), NOW);
    }

    #[test]
    fn several_operators_apply_together() {
        let out = applied(
            doc! { "$set": { "a": 1 }, "$inc": { "n": 1 }, "$push": { "tags": "x" } },
            doc! { "n": 5, "tags": [] },
        );
        assert_eq!(out.get_i32("a").unwrap(), 1);
        assert_eq!(out.get_i32("n").unwrap(), 6);
        assert_eq!(out.get_array("tags").unwrap().len(), 1);
    }

    // -----------------------------------------------------------------------
    // Replacement form and _id protection
    // -----------------------------------------------------------------------

    #[test]
    fn a_document_without_operators_is_a_replacement() {
        let out = applied(doc! { "x": 1 }, doc! { "_id": 7, "a": 1, "b": 2 });
        assert_eq!(out, doc! { "_id": 7, "x": 1 });
        // `_id` first, where every write path stores it, whether or not the
        // replacement names it, and wherever it names it (ADR-208).
        let keys = |d: &Document| d.keys().cloned().collect::<Vec<_>>();
        assert_eq!(keys(&out), ["_id", "x"]);
        let out = applied(doc! { "x": 1, "_id": 7, "y": 2 }, doc! { "_id": 7, "a": 1 });
        assert_eq!(keys(&out), ["_id", "x", "y"]);
        assert_eq!(out.get_i32("_id").unwrap(), 7);
    }

    #[test]
    fn a_replacement_naming_a_different_id_is_refused() {
        // _id is identity, not content: a replace must not relocate the
        // document (q7s2d.out lines 122, 143, 153, 158).
        let err = apply_err(doc! { "_id": 999, "x": 1 }, doc! { "_id": 7, "a": 1 });
        assert!(err.contains("_id is immutable"), "{err}");
    }

    #[test]
    fn mixing_operators_and_replacement_fields_is_rejected() {
        let err = parse(&doc! { "$set": { "a": 1 }, "b": 2 }).unwrap_err().to_string();
        assert!(err.contains("cannot mix"), "unhelpful error: {err}");
    }

    /// An operator may name `_id`; a matched document is judged by the result, so the
    /// operators that leave it as stored apply and no write is made (q7s2r.out lines
    /// are those of the plain variant: r0137 2101, r0163 2257, r0165 2269, r0169 2293,
    /// r0173 2317, r0175 2329). Every update here is a refusal in the old reading.
    #[test]
    fn a_matched_document_takes_an_operator_that_leaves_its_id_as_it_is() {
        let stored = || doc! { "_id": 1, "a": 1 };
        for update in [
            doc! { "$set": { "_id": 1 } },
            doc! { "$min": { "_id": 1 } },
            doc! { "$max": { "_id": 1 } },
            doc! { "$inc": { "_id": 0 } },
            doc! { "$mul": { "_id": 1 } },
            doc! { "$bit": { "_id": { "or": 0 } } },
            // `$setOnInsert` is for an insert: skipped, whatever it holds (r0159 2233, r0161 2245).
            doc! { "$setOnInsert": { "_id": 1 } },
            doc! { "$setOnInsert": { "_id": 2 } },
            // A rename of a field that is not there moves nothing (r0155 2209).
            doc! { "$rename": { "y": "_id" } },
        ] {
            assert_eq!(applied(update.clone(), stored()), stored(), "{update}");
        }
        // Beside a real change, r0179 line 2353.
        assert_eq!(
            applied(doc! { "$set": { "_id": 1, "a": 2 } }, stored()),
            doc! { "_id": 1, "a": 2 }
        );
    }

    /// The result decides: another value, another type of the same number, a lost `_id`
    /// and a write below it are refused with the document as it was (q7s2r.out r0139 2113,
    /// r0141 2125, r0143 2137, r0145 2149, r0147 2161, r0149 2173, r0151 2185, r0153 2197,
    /// r0157 2221, r0167 2281, r0171 2305, r0177 2341, r0181 2365).
    #[test]
    fn a_matched_document_refuses_an_operator_that_changes_its_id() {
        let stored = || doc! { "_id": 1, "a": 1 };
        let decimal = Bson::Decimal128("1".parse().unwrap());
        for update in [
            doc! { "$set": { "_id": 1_i64 } },
            doc! { "$set": { "_id": 1.0 } },
            doc! { "$set": { "_id": decimal } },
            doc! { "$set": { "_id": 2 } },
            doc! { "$set": { "_id": "1" } },
            doc! { "$unset": { "_id": "" } },
            doc! { "$rename": { "_id": "y" } },
            doc! { "$rename": { "a": "_id" } },
            doc! { "$max": { "_id": 5 } },
            doc! { "$inc": { "_id": 1 } },
            doc! { "$set": { "_id.x": 1 } },
            doc! { "$set": { "a": 2, "_id": 2 } },
        ] {
            let message = apply_err(update.clone(), stored());
            assert!(message.contains("_id is immutable"), "{update}: {message}");
        }
    }

    /// `$rename _id -> _id` is refused too (r0157 2221, a refusal of its own there).
    #[test]
    fn a_rename_of_the_id_onto_itself_is_refused() {
        assert!(!apply_err(doc! { "$rename": { "_id": "_id" } }, doc! { "_id": 1 }).is_empty());
    }

    /// A replacement keeps the same `DocId`, stored as the body wrote it (r0183 2377,
    /// r0185 2389), and another is refused (r0187 2401); a body with no `_id` keeps the
    /// stored one (r0189).
    #[test]
    fn a_replacement_of_a_matched_document_keeps_the_same_doc_id() {
        let stored = || doc! { "_id": 1, "a": 1 };
        assert_eq!(applied(doc! { "_id": 1, "z": 1 }, stored()), doc! { "_id": 1, "z": 1 });
        let out = applied(doc! { "_id": 1_i64, "z": 1 }, stored());
        assert_eq!(out.get("_id"), Some(&Bson::Int64(1)));
        assert_eq!(applied(doc! { "z": 1 }, stored()), doc! { "_id": 1, "z": 1 });
        assert!(apply_err(doc! { "_id": 2, "z": 1 }, stored()).contains("_id is immutable"));
    }

    #[test]
    fn operators_may_not_touch_id() {
        // Naming `_id` parses; what a matched document may do with it is judged by the
        // result (see `a_matched_document_takes_an_operator...`). An `$unset` is refused.
        assert!(parse(&doc! { "$set": { "_id": 1 } }).is_ok());
        assert!(
            apply_err(doc! { "$unset": { "_id": "" } }, doc! { "_id": 1 }).contains("immutable")
        );
        assert!(parse(&doc! { "$rename": { "a": "_id" } }).is_ok_and(|u| {
            let mut d = doc! { "_id": 1, "a": 2 };
            apply(&u, &mut d, NOW).is_err()
        }));
    }

    #[test]
    fn operators_may_not_reach_under_id_either() {
        // `_id.x` is not `_id`, so the exact check let it through — and a write
        // there once replaced a scalar `_id` with a document to make room for
        // `x` (`path::set` still does, for the stages that share it), which
        // changes the document's identity. Every operator goes
        // through the same check, so `$unset` and `$rename` are pinned too.
        assert!(parse(&doc! { "$set": { "_id.x": 1 } }).is_err());
        assert!(parse(&doc! { "$unset": { "_id.x": "" } }).is_err());
        assert!(parse(&doc! { "$inc": { "_id.0": 1 } }).is_err());
        assert!(parse(&doc! { "$rename": { "a": "_id.x" } }).is_ok_and(|u| {
            let mut d = doc! { "_id": 1, "a": 2 };
            apply(&u, &mut d, NOW).is_err()
        }));
        // A field that merely starts with the letters is an ordinary field.
        assert!(parse(&doc! { "$set": { "_identity": 1 } }).is_ok());
    }

    #[test]
    fn unknown_operators_are_rejected() {
        assert!(parse(&doc! { "$frobnicate": { "a": 1 } }).is_err());
    }

    #[test]
    fn operators_require_a_document_argument() {
        assert!(parse(&doc! { "$set": 1 }).is_err());
    }

    // -----------------------------------------------------------------------
    // Positional paths: `$[]` and `$[<identifier>]` with arrayFilters
    // -----------------------------------------------------------------------

    fn applied_with(update: Document, filters: Vec<Document>, mut doc: Document) -> Document {
        let parsed =
            parse_with_filters(&update, &filters).unwrap_or_else(|e| panic!("parse failed: {e}"));
        apply(&parsed, &mut doc, NOW).unwrap_or_else(|e| panic!("apply failed: {e}"));
        doc
    }

    fn apply_err_with(update: Document, filters: Vec<Document>, mut doc: Document) -> String {
        let parsed = match parse_with_filters(&update, &filters) {
            Ok(p) => p,
            Err(e) => return e.to_string(),
        };
        apply(&parsed, &mut doc, NOW).unwrap_err().to_string()
    }

    fn order() -> Document {
        doc! {
            "_id": 1,
            "items": [
                { "sku": "a", "qty": 1, "shipped": false },
                { "sku": "b", "qty": 5, "shipped": false },
                { "sku": "c", "qty": 9, "shipped": false },
            ]
        }
    }

    /// The `shipped` flag of each line item, in order.
    fn shipped(order: &Document) -> Vec<bool> {
        order
            .get_array("items")
            .unwrap()
            .iter()
            .map(|line| line.as_document().unwrap().get_bool("shipped").unwrap())
            .collect()
    }

    #[test]
    fn a_filtered_identifier_reaches_one_element() {
        // The line-item case the feature exists for: mark one line shipped
        // without rewriting the document.
        let out = applied_with(
            doc! { "$set": { "items.$[line].shipped": true } },
            vec![doc! { "line.sku": "b" }],
            order(),
        );
        assert_eq!(shipped(&out), vec![false, true, false]);
    }

    #[test]
    fn every_matching_element_is_updated() {
        let out = applied_with(
            doc! { "$set": { "items.$[line].shipped": true } },
            vec![doc! { "line.qty": { "$gt": 2 } }],
            order(),
        );
        assert_eq!(shipped(&out), vec![false, true, true]);
    }

    #[test]
    fn a_filter_may_combine_several_conditions_on_the_element() {
        // Two fields of the same element, as `$elemMatch` would test them.
        let out = applied_with(
            doc! { "$set": { "items.$[line].shipped": true } },
            vec![doc! { "line.qty": { "$gt": 2 }, "line.sku": "c" }],
            order(),
        );
        assert_eq!(shipped(&out), vec![false, false, true]);

        // And through `$or`, which is rewritten branch by branch.
        let out = applied_with(
            doc! { "$set": { "items.$[line].shipped": true } },
            vec![doc! { "$or": [ { "line.sku": "a" }, { "line.qty": 9 } ] }],
            order(),
        );
        assert_eq!(shipped(&out), vec![true, false, true]);
    }

    #[test]
    fn a_bare_identifier_addresses_scalar_elements() {
        assert_eq!(
            applied_with(
                doc! { "$inc": { "grades.$[g]": 10 } },
                vec![doc! { "g": { "$gte": 80 } }],
                doc! { "grades": [70, 80, 90] },
            ),
            doc! { "grades": [70, 90, 100] }
        );
        // Equality against the element itself.
        assert_eq!(
            applied_with(
                doc! { "$set": { "tags.$[t]": "B" } },
                vec![doc! { "t": "b" }],
                doc! { "tags": ["a", "b", "b"] },
            ),
            doc! { "tags": ["a", "B", "B"] }
        );
    }

    #[test]
    fn all_positional_updates_every_element() {
        assert_eq!(
            applied_with(
                doc! { "$inc": { "grades.$[]": 5 } },
                vec![],
                doc! { "grades": [1, 2, 3] },
            ),
            doc! { "grades": [6, 7, 8] }
        );
        let out = applied_with(doc! { "$set": { "items.$[].shipped": true } }, vec![], order());
        assert_eq!(shipped(&out), vec![true, true, true]);
    }

    #[test]
    fn no_matching_element_leaves_the_document_alone() {
        // Not an error: "ship the lines with sku z" on an order without one
        // is a legitimate no-op. The write still counts as `modified`, which
        // is the register's documented meaning of that field.
        let out = applied_with(
            doc! { "$set": { "items.$[line].shipped": true } },
            vec![doc! { "line.sku": "z" }],
            order(),
        );
        assert_eq!(out, order());
    }

    #[test]
    fn nested_identifiers_address_inner_arrays() {
        let doc = doc! {
            "orders": [
                { "id": 1, "items": [ { "sku": "a", "qty": 1 }, { "sku": "b", "qty": 2 } ] },
                { "id": 2, "items": [ { "sku": "a", "qty": 3 }, { "sku": "b", "qty": 4 } ] },
            ]
        };
        let out = applied_with(
            doc! { "$set": { "orders.$[o].items.$[i].qty": 0 } },
            vec![doc! { "o.id": 2 }, doc! { "i.sku": "b" }],
            doc,
        );
        assert_eq!(
            out,
            doc! {
                "orders": [
                    { "id": 1, "items": [ { "sku": "a", "qty": 1 }, { "sku": "b", "qty": 2 } ] },
                    { "id": 2, "items": [ { "sku": "a", "qty": 3 }, { "sku": "b", "qty": 0 } ] },
                ]
            }
        );
    }

    #[test]
    fn inc_mul_min_max_and_current_date_work_through_a_positional_path() {
        let out = applied_with(
            doc! {
                "$inc": { "items.$[line].qty": 1 },
                "$mul": { "items.$[line].price": 2 },
                "$max": { "items.$[line].seen": 7 },
                "$currentDate": { "items.$[line].at": true },
            },
            vec![doc! { "line.sku": "b" }],
            doc! { "items": [ { "sku": "a", "qty": 1 }, { "sku": "b", "qty": 5, "price": 3 } ] },
        );
        let line = out.get_array("items").unwrap()[1].as_document().unwrap();
        assert_eq!(line.get_i32("qty").unwrap(), 6);
        assert_eq!(line.get_i32("price").unwrap(), 6);
        assert_eq!(line.get_i32("seen").unwrap(), 7);
        assert_eq!(line.get_datetime("at").unwrap().timestamp_millis(), NOW);
        // The unselected line is exactly as it was.
        assert_eq!(
            out.get_array("items").unwrap()[0],
            Bson::Document(doc! { "sku": "a", "qty": 1 })
        );
    }

    #[test]
    fn unset_of_a_matched_element_leaves_a_null_hole() {
        // Compacting would renumber the elements after it, so an element that
        // is unset becomes null, as in MongoDB.
        assert_eq!(
            applied_with(
                doc! { "$unset": { "grades.$[g]": "" } },
                vec![doc! { "g": { "$lt": 60 } }],
                doc! { "grades": [90, 50, 70] },
            ),
            doc! { "grades": [90, Bson::Null, 70] }
        );
        // Unsetting a field *of* a matched element removes the field.
        let out = applied_with(
            doc! { "$unset": { "items.$[line].shipped": "" } },
            vec![doc! { "line.sku": "a" }],
            order(),
        );
        assert_eq!(
            out.get_array("items").unwrap()[0],
            Bson::Document(doc! { "sku": "a", "qty": 1 })
        );
    }

    #[test]
    fn array_operators_apply_inside_a_matched_subdocument() {
        let doc = doc! {
            "items": [
                { "sku": "a", "tags": ["x", "y"] },
                { "sku": "b", "tags": ["x", "z"] },
            ]
        };
        let filters = || vec![doc! { "line.sku": "b" }];
        let out = applied_with(doc! { "$pull": { "items.$[line].tags": "x" } }, filters(), doc);
        let out = applied_with(doc! { "$push": { "items.$[line].tags": "w" } }, filters(), out);
        let out = applied_with(doc! { "$addToSet": { "items.$[line].tags": "z" } }, filters(), out);
        assert_eq!(
            out,
            doc! {
                "items": [
                    { "sku": "a", "tags": ["x", "y"] },
                    { "sku": "b", "tags": ["z", "w"] },
                ]
            }
        );
        // The three in one update write one path three times, and are refused.
        let err = parse_with_filters(
            &doc! {
                "$pull": { "items.$[line].tags": "x" },
                "$push": { "items.$[line].tags": "w" },
            },
            &filters(),
        )
        .unwrap_err()
        .to_string();
        assert!(err.contains("would create a conflict"), "{err}");
        // `$pop` and `$push` with `$each` go through the same path.
        let out = applied_with(
            doc! { "$pop": { "items.$[].tags": -1 } },
            vec![],
            doc! { "items": [ { "tags": [1, 2] }, { "tags": [3, 4] } ] },
        );
        assert_eq!(out, doc! { "items": [ { "tags": [2] }, { "tags": [4] } ] });
    }

    #[test]
    fn a_positional_segment_needs_an_array_to_select_from() {
        let err = apply_err_with(
            doc! { "$set": { "items.$[line].shipped": true } },
            vec![doc! { "line.sku": "a" }],
            doc! { "items": "not an array" },
        );
        assert!(err.contains("must be an array"), "unhelpful error: {err}");

        let err = apply_err_with(
            doc! { "$set": { "items.$[].shipped": true } },
            vec![],
            doc! { "other": 1 },
        );
        assert!(err.contains("must exist"), "unhelpful error: {err}");

        // The same rule one level down: an element without the inner array.
        let err = apply_err_with(
            doc! { "$set": { "orders.$[].items.$[].qty": 0 } },
            vec![],
            doc! { "orders": [ { "items": [ { "qty": 1 } ] }, { "id": 2 } ] },
        );
        assert!(err.contains("\"orders.1.items\" must exist"), "unhelpful error: {err}");
    }

    #[test]
    fn an_identifier_without_a_filter_is_rejected() {
        let err =
            apply_err_with(doc! { "$set": { "items.$[line].shipped": true } }, vec![], order());
        assert!(err.contains("no filter for it"), "unhelpful error: {err}");
    }

    #[test]
    fn a_filter_without_an_identifier_is_rejected() {
        let err = apply_err_with(
            doc! { "$set": { "items.$[line].shipped": true } },
            vec![doc! { "line.sku": "a" }, doc! { "other.sku": "b" }],
            order(),
        );
        assert!(err.contains("no update path uses"), "unhelpful error: {err}");
        // Including on a path without positional segments at all.
        let err = apply_err_with(doc! { "$set": { "n": 1 } }, vec![doc! { "x.y": 1 }], order());
        assert!(err.contains("no update path uses"), "unhelpful error: {err}");
    }

    #[test]
    fn a_filter_document_names_exactly_one_identifier() {
        let err = apply_err_with(
            doc! { "$set": { "items.$[a].shipped": true, "items.$[b].shipped": true } },
            vec![doc! { "a.sku": "a", "b.sku": "b" }],
            order(),
        );
        assert!(err.contains("names both"), "unhelpful error: {err}");

        let err = apply_err_with(
            doc! { "$set": { "items.$[a].shipped": true } },
            vec![doc! { "a.sku": "a" }, doc! { "a.sku": "b" }],
            order(),
        );
        assert!(err.contains("more than one filter"), "unhelpful error: {err}");

        let err = apply_err_with(
            doc! { "$set": { "items.$[a].shipped": true } },
            vec![doc! { "$and": [] }],
            order(),
        );
        assert!(err.contains("must name an identifier"), "unhelpful error: {err}");
    }

    #[test]
    fn identifiers_follow_the_naming_rule() {
        for bad in ["Line", "1st", "a-b"] {
            let path = format!("items.$[{bad}].shipped");
            let err = apply_err_with(doc! { "$set": { path: true } }, vec![], order());
            assert!(err.contains("lowercase letter"), "{bad:?}: unhelpful error: {err}");
        }
        let err = apply_err_with(doc! { "$set": { "items.$[line": true } }, vec![], order());
        assert!(err.contains("malformed"), "unhelpful error: {err}");
    }

    #[test]
    fn a_path_cannot_begin_with_a_positional_segment() {
        let err = apply_err_with(doc! { "$set": { "$[].x": 1 } }, vec![], order());
        assert!(err.contains("not an array"), "unhelpful error: {err}");
    }

    #[test]
    fn the_dollar_positional_operator_needs_the_query_to_have_matched_an_array() {
        let err = apply_err_with(doc! { "$set": { "items.$.shipped": true } }, vec![], order());
        assert!(err.contains("matched an element"), "unhelpful error: {err}");
    }

    #[test]
    fn rename_refuses_positional_paths() {
        let err = apply_err_with(doc! { "$rename": { "items.$[].sku": "code" } }, vec![], order());
        assert!(err.contains("$rename"), "unhelpful error: {err}");
        let err = apply_err_with(doc! { "$rename": { "a": "items.$[].a" } }, vec![], order());
        assert!(err.contains("$rename"), "unhelpful error: {err}");
    }

    #[test]
    fn array_filters_do_not_apply_to_a_replacement() {
        let err = apply_err_with(doc! { "x": 1 }, vec![doc! { "a.b": 1 }], order());
        assert!(err.contains("replacement"), "unhelpful error: {err}");
    }

    #[test]
    fn only_logical_operators_are_accepted_at_the_top_of_a_filter() {
        let err = apply_err_with(
            doc! { "$set": { "items.$[line].shipped": true } },
            vec![doc! { "$where": "1" }],
            order(),
        );
        assert!(err.contains("$where"), "unhelpful error: {err}");
    }

    #[test]
    fn a_dotted_condition_on_a_scalar_element_sees_an_absent_field() {
        // `{"e.x": {$exists: false}}` selects scalars, which have no `x`;
        // `{"e.x": {$gt: 0}}` selects nothing among them.
        assert_eq!(
            applied_with(
                doc! { "$set": { "mixed.$[e]": 0 } },
                vec![doc! { "e.x": { "$exists": false } }],
                doc! { "mixed": [ 7, { "x": 1 } ] },
            ),
            doc! { "mixed": [ 0, { "x": 1 } ] }
        );
        assert_eq!(
            applied_with(
                doc! { "$set": { "mixed.$[e]": 0 } },
                vec![doc! { "e.x": { "$gt": 0 } }],
                doc! { "mixed": [ 7, { "x": 1 } ] },
            ),
            doc! { "mixed": [ 7, 0 ] }
        );
    }

    /// An arrayFilters entry takes `$expr` (ADR-209): the element is `$$line`,
    /// the identifier the entry's other conditions use, and a line below its own
    /// minimum is flagged where the others are not.
    #[test]
    fn an_array_filter_takes_expr_over_two_fields_of_the_element() {
        let order = doc! { "_id": 1, "lines": [
            { "sku": "gasket", "qty": 2, "min": 5 },
            { "sku": "bolt", "qty": 10, "min": 5 },
        ] };
        let short = doc! { "$expr": { "$lt": ["$$short.qty", "$$short.min"] } };
        assert_eq!(
            applied_with(
                doc! { "$set": { "lines.$[short].flag": "below-min" } },
                vec![short.clone()],
                order.clone(),
            ),
            doc! { "_id": 1, "lines": [
                { "sku": "gasket", "qty": 2, "min": 5, "flag": "below-min" },
                { "sku": "bolt", "qty": 10, "min": 5 },
            ] }
        );
        // Inside each of the three groupings, beside a field condition.
        for entry in [
            doc! { "$and": [ short.clone(), { "short.sku": "gasket" } ] },
            doc! { "$or": [ short.clone(), { "short.sku": "none" } ] },
            doc! { "$nor": [ { "$expr": { "$gte": ["$$short.qty", "$$short.min"] } } ] },
            doc! { "short.sku": "gasket", "$expr": { "$lt": ["$$short.qty", "$$short.min"] } },
        ] {
            let got = applied_with(
                doc! { "$set": { "lines.$[short].flag": 1 } },
                vec![entry.clone()],
                order.clone(),
            );
            assert_eq!(
                got.get_array("lines").unwrap()[0].as_document().unwrap().get("flag"),
                Some(&Bson::Int32(1)),
                "{entry}"
            );
            assert!(
                !got.get_array("lines").unwrap()[1].as_document().unwrap().contains_key("flag"),
                "{entry}"
            );
        }
    }

    /// A scalar element is `$$n` like any other, and an array of scalars needs
    /// no field to read.
    #[test]
    fn an_expr_in_an_array_filter_reads_a_scalar_element() {
        assert_eq!(
            applied_with(
                doc! { "$set": { "xs.$[n]": 0 } },
                vec![doc! { "$expr": { "$gt": [{ "$mod": ["$$n", 2] }, 0] } }],
                doc! { "xs": [1, 2, 3, 4] },
            ),
            doc! { "xs": [0, 2, 0, 4] }
        );
    }

    /// Names the expression binds itself are not identifiers: `$$t` is the
    /// `$filter`'s own, `$$line` the entry's.
    #[test]
    fn the_names_an_expr_binds_itself_are_not_the_identifier() {
        let tagged = doc! { "$expr": { "$gt": [ { "$size": { "$filter": {
        "input": "$$line.tags", "as": "t", "cond": { "$eq": ["$$t", "x"] } } } }, 0 ] } };
        assert_eq!(
            applied_with(
                doc! { "$set": { "lines.$[line].hit": true } },
                vec![tagged],
                doc! { "lines": [ { "tags": ["x", "y"] }, { "tags": ["y"] } ] },
            ),
            doc! { "lines": [ { "tags": ["x", "y"], "hit": true }, { "tags": ["y"] } ] }
        );
    }

    /// An array inside the expression is read (ADR-215), so an `$expr` that
    /// names the element only inside one still names its identifier, and a
    /// field of the document inside one is still refused.
    #[test]
    fn an_expr_naming_the_element_only_inside_an_array_finds_the_identifier() {
        let either = doc! { "$expr": { "$in": ["gasket", ["$$line.sku", "$$line.alt"]] } };
        assert_eq!(
            applied_with(
                doc! { "$set": { "lines.$[line].hit": true } },
                vec![either],
                doc! { "lines": [
                    { "sku": "bolt", "alt": "gasket" },
                    { "sku": "nut", "alt": "washer" },
                    { "sku": "gasket" },
                ] },
            ),
            doc! { "lines": [
                { "sku": "bolt", "alt": "gasket", "hit": true },
                { "sku": "nut", "alt": "washer" },
                { "sku": "gasket", "hit": true },
            ] }
        );
        let update = doc! { "$set": { "lines.$[line].hit": true } };
        let entry = doc! { "$expr": { "$in": ["$$line.sku", ["$wanted"]] } };
        let err =
            parse_with_filters(&update, std::slice::from_ref(&entry)).unwrap_err().to_string();
        assert!(err.contains("which it cannot read"), "{err}");
    }

    /// One identifier per entry, as for field conditions: an `$expr` naming a
    /// second one, or a different one from the fields', is refused with both
    /// names, wherever each is written.
    #[test]
    fn an_expr_naming_a_second_identifier_is_refused() {
        let update = doc! { "$set": { "lines.$[short].flag": 1 } };
        for entry in [
            doc! { "short.qty": 1, "$expr": { "$gt": ["$$other.qty", 0] } },
            doc! { "$expr": { "$gt": ["$$short.qty", "$$other.qty"] } },
            doc! { "$and": [ { "short.qty": 1 }, { "$or": [ { "$expr": { "$gt": ["$$other.qty", 0] } } ] } ] },
            doc! { "$and": [ { "$expr": { "$gt": ["$$short.qty", 0] } }, { "$expr": { "$gt": ["$$other.qty", 0] } } ] },
        ] {
            let err =
                parse_with_filters(&update, std::slice::from_ref(&entry)).unwrap_err().to_string();
            assert!(
                err.contains("names both") && err.contains("short") && err.contains("other"),
                "{entry}: {err}"
            );
        }
    }

    /// Everything an `$expr` can get wrong about the element's name is a `400`
    /// at parse, before a document is read.
    #[test]
    fn an_expr_that_does_not_read_the_element_as_a_name_is_refused() {
        let update = doc! { "$set": { "lines.$[short].flag": 1 } };
        let refused = |entry: Document, needle: &str| {
            let err =
                parse_with_filters(&update, std::slice::from_ref(&entry)).unwrap_err().to_string();
            assert!(err.contains(needle), "{entry}: {err}");
        };
        // Nothing read: a constant is not a condition on the element.
        refused(doc! { "$expr": true }, "must read the element");
        refused(doc! { "short.qty": 1, "$expr": { "$gt": [1, 0] } }, "must read the element");
        // The document: the element has one spelling, `$$short`.
        refused(doc! { "short.qty": 1, "$expr": { "$gt": ["$qty", 0] } }, "is not readable there");
        refused(doc! { "$expr": { "$gt": ["$$short.qty", "$min"] } }, "which it cannot read");
        refused(doc! { "$expr": { "$gt": ["$$short.qty", "$$ROOT.min"] } }, "which it cannot read");
        refused(doc! { "$expr": { "$eq": ["$$CURRENT", "$$short"] } }, "which it cannot read");
        // Even where the document read is under a binder of the expression's own.
        refused(
            doc! { "$expr": { "$let": { "vars": { "m": "$min" }, "in": { "$gt": ["$$short.qty", "$$m"] } } } },
            "which it cannot read",
        );
        // An expression that is not one.
        refused(doc! { "$expr": { "$nope": ["$$short.qty"] } }, "$nope");
        // An unbound uppercase name is a system variable this build does not
        // have, never a second identifier, while the entry's names are collected.
        refused(
            doc! { "$expr": { "$gt": ["$$short.qty", "$$CLUSTER_TIME"] } },
            "a system variable this build does not have",
        );
        // `$$DESCEND` and its two are variables only inside `$redact`.
        refused(
            doc! { "$expr": { "$gt": ["$$short.qty", "$$DESCEND"] } },
            "valid only inside a $redact expression",
        );
        // Under an `$elemMatch` the entry's name is not bound: that body is a
        // filter over the elements of another array.
        refused(
            doc! { "short.subs": { "$elemMatch": { "$expr": { "$gt": ["$$short.qty", 0] } } } },
            "unknown variable $$short",
        );
        // The same entry's refusal, other `$` operators: still refused.
        refused(doc! { "$where": "1" }, "$where");
    }

    /// An entry's `$expr` is read once for its names, whatever their number: one
    /// that binds thousands of its own is accepted, and one that names thousands
    /// of identifiers is refused naming two, both at once.
    #[test]
    fn an_expr_with_thousands_of_names_is_read_once() {
        let k = 2000;
        let mut vars = Document::new();
        for i in 0..k {
            vars.insert(format!("v{i}"), i);
        }
        let mut names: Vec<Bson> = (0..k).map(|i| Bson::String(format!("$$v{i}"))).collect();
        names.push(Bson::String("$$line.qty".into()));
        let bound = doc! { "$expr": { "$gt": [
        { "$let": { "vars": vars, "in": { "$add": names } } }, 0 ] } };
        let update = doc! { "$set": { "lines.$[line].flag": 1 } };
        parse_with_filters(&update, &[bound]).unwrap();

        let many: Vec<Bson> = (0..k).map(|i| Bson::String(format!("$$w{i}"))).collect();
        let err = parse_with_filters(&update, &[doc! { "$expr": { "$add": many } }])
            .unwrap_err()
            .to_string();
        assert!(err.contains("names both"), "{err}");
    }

    /// An entry whose only name is one no path uses is the unused-filter
    /// refusal, and a path whose identifier no entry names is the missing one.
    #[test]
    fn an_expr_entry_is_held_to_the_identifiers_the_paths_use() {
        let entry = doc! { "$expr": { "$gt": ["$$typo.qty", 0] } };
        let err = parse_with_filters(&doc! { "$set": { "lines.$[short].flag": 1 } }, &[entry])
            .unwrap_err()
            .to_string();
        assert_eq!(
            err,
            "invalid update: the update path \"lines.$[short].flag\" uses identifier \"short\", \
             but arrayFilters has no filter for it"
        );
        // And the entry for a name no path uses is the unused-filter refusal.
        let err = parse_with_filters(
            &doc! { "$set": { "lines.$[short].flag": 1 } },
            &[
                doc! { "$expr": { "$gt": ["$$short.qty", 0] } },
                doc! { "$expr": { "$gt": ["$$typo.qty", 0] } },
            ],
        )
        .unwrap_err()
        .to_string();
        assert_eq!(
            err,
            "invalid update: arrayFilters names identifier \"typo\", which no update path uses"
        );
    }

    /// An `$expr` that cannot be evaluated against an element fails the update
    /// where it decides, naming the document (ADR-206 holds per element); where
    /// a cheaper condition of the entry has decided, or a branch of an `$or` is
    /// true, it is never evaluated, whichever order the entry is written in.
    #[test]
    fn an_expr_that_cannot_be_evaluated_fails_the_update_only_where_it_decides() {
        let update = doc! { "$set": { "lines.$[line].seen": true } };
        let bad = doc! { "$gt": [{ "$add": ["$$line.qty", 1] }, 0] };
        let lines = |a: Bson, b: Bson| doc! { "_id": 9, "lines": [ { "kind": "a", "qty": a }, { "kind": "b", "qty": b } ] };

        // The text qty is on a line the field condition excludes: nothing fails.
        for entry in [
            doc! { "line.kind": "a", "$expr": bad.clone() },
            doc! { "$and": [ { "$expr": bad.clone() }, { "line.kind": "a" } ] },
        ] {
            let got = applied_with(
                update.clone(),
                vec![entry.clone()],
                lines(Bson::Int32(1), Bson::String("x".into())),
            );
            let seen = |i: usize| {
                got.get_array("lines").unwrap()[i].as_document().unwrap().get("seen").cloned()
            };
            assert_eq!((seen(0), seen(1)), (Some(Bson::Boolean(true)), None), "{entry}");
        }
        // A branch of an `$or` that is true on every line decides before the
        // expression, written first or last.
        for entry in [
            doc! { "$or": [ { "$expr": bad.clone() }, { "line.kind": { "$exists": true } } ] },
            doc! { "$or": [ { "line.kind": { "$exists": true } }, { "$expr": bad.clone() } ] },
        ] {
            let got = applied_with(
                update.clone(),
                vec![entry.clone()],
                lines(Bson::String("x".into()), Bson::String("y".into())),
            );
            let seen = |i: usize| {
                got.get_array("lines").unwrap()[i].as_document().unwrap().get("seen").cloned()
            };
            assert_eq!(
                (seen(0), seen(1)),
                (Some(Bson::Boolean(true)), Some(Bson::Boolean(true))),
                "{entry}"
            );
        }
        // The text qty is on a line nothing else decides: the update fails.
        for entry in [
            doc! { "line.kind": "b", "$expr": bad.clone() },
            doc! { "$expr": bad.clone() },
            doc! { "$and": [ { "$expr": bad.clone() }, { "line.kind": "b" } ] },
        ] {
            let err = apply_err_with(
                update.clone(),
                vec![entry.clone()],
                lines(Bson::Int32(1), Bson::String("x".into())),
            );
            assert_eq!(
                err,
                "invalid query: $expr cannot be evaluated for an array element of the document \
                 with _id 9: $add needs numbers, found a string",
                "{entry}"
            );
        }
    }

    /// The `$regex` conditions of every entry are held under one budget, an
    /// `$expr` entry's included: the expression language compiles no pattern,
    /// so an `$expr` adds nothing to it, and an entry holding one beside a
    /// `$regex` still counts that one.
    #[test]
    fn an_expr_entry_still_counts_its_regex_conditions_against_the_shared_budget() {
        let w = kimmy_core::regex::UNICODE_WORD_CLASS;
        let entry = |id: &str| doc! { format!("{id}.s"): { "$regex": format!("{w}{{15}}{id}") } };
        let with_expr = |id: &str| {
            doc! { "$and": [
                { "$expr": { "$gt": [format!("$${id}.n"), 0] } },
                entry(id),
            ] }
        };
        let three = doc! { "$set": { "a.$[x].s": 1, "b.$[y].s": 1, "c.$[z].s": 1 } };
        parse_with_filters(&three, &[with_expr("x"), entry("y"), with_expr("z")]).unwrap_err();
        let two = doc! { "$set": { "a.$[x].s": 1, "b.$[y].s": 1 } };
        parse_with_filters(&two, &[with_expr("x"), with_expr("y")]).unwrap();
    }

    // -----------------------------------------------------------------------
    // $setOnInsert
    // -----------------------------------------------------------------------

    fn inserted(update: Document, mut seed: Document) -> Document {
        let parsed = parse(&update).unwrap_or_else(|e| panic!("parse failed: {e}"));
        apply_on_insert(&parsed, &mut seed, NOW).unwrap_or_else(|e| panic!("apply failed: {e}"));
        seed
    }

    #[test]
    fn set_on_insert_writes_only_the_inserted_document() {
        let update = doc! { "$setOnInsert": { "created_at": 100 }, "$inc": { "n": 1 } };
        // The upsert path: the filter's seed, then $setOnInsert, then the rest.
        assert_eq!(
            inserted(update.clone(), doc! { "_id": "hits" }),
            doc! { "_id": "hits", "created_at": 100, "n": 1 }
        );
        // The match path: the field is left exactly as it was — present or not.
        assert_eq!(
            applied(update.clone(), doc! { "_id": "hits", "created_at": 1, "n": 1 }),
            doc! { "_id": "hits", "created_at": 1, "n": 2 }
        );
        assert_eq!(applied(update, doc! { "n": 1 }), doc! { "n": 2 });
        // Alone, on an existing document, it is a no-op rather than an error.
        assert_eq!(applied(doc! { "$setOnInsert": { "a": 1 } }, doc! { "b": 2 }), doc! { "b": 2 });
    }

    #[test]
    fn set_on_insert_reaches_nested_and_dotted_paths() {
        assert_eq!(
            inserted(doc! { "$setOnInsert": { "meta.created": 1, "tags": ["new"] } }, doc! {}),
            doc! { "meta": { "created": 1 }, "tags": ["new"] }
        );
        // Nested into a seeded subdocument rather than replacing it.
        assert_eq!(
            inserted(doc! { "$setOnInsert": { "meta.created": 1 } }, doc! { "meta": { "k": 0 } }),
            doc! { "meta": { "k": 0, "created": 1 } }
        );
        assert_eq!(
            applied(doc! { "$setOnInsert": { "meta.created": 1 } }, doc! { "meta": { "k": 0 } }),
            doc! { "meta": { "k": 0 } }
        );
    }

    #[test]
    fn set_on_insert_runs_before_the_other_operators() {
        // $inc sees the value $setOnInsert put there, on insert only.
        assert_eq!(
            inserted(doc! { "$setOnInsert": { "n": 10 }, "$inc": { "m": 1 } }, doc! {}),
            doc! { "n": 10, "m": 1 }
        );
    }

    #[test]
    fn set_on_insert_may_not_share_a_path_with_another_operator() {
        for bad in [
            doc! { "$setOnInsert": { "a": 1 }, "$set": { "a": 2 } },
            doc! { "$set": { "a": 2 }, "$setOnInsert": { "a": 1 } },
            doc! { "$setOnInsert": { "a": 1 }, "$inc": { "a": 2 } },
            doc! { "$setOnInsert": { "a": 1 }, "$unset": { "a": "" } },
            // A prefix in either direction is the same field.
            doc! { "$setOnInsert": { "a": { "b": 1 } }, "$set": { "a.b": 2 } },
            doc! { "$setOnInsert": { "a.b": 1 }, "$set": { "a": {} } },
            doc! { "$setOnInsert": { "a": 1, "a.b": 2 } },
            // A rename writes its destination.
            doc! { "$setOnInsert": { "b": 1 }, "$rename": { "a": "b" } },
        ] {
            let err = parse(&bad).unwrap_err().to_string();
            assert!(err.contains("conflicts"), "{bad}: {err}");
        }
        // Sharing a prefix of the *name* is not sharing a path.
        assert!(parse(&doc! { "$setOnInsert": { "ab": 1 }, "$set": { "a": 2 } }).is_ok());
        assert!(parse(&doc! { "$setOnInsert": { "a.b": 1 }, "$set": { "a.c": 2 } }).is_ok());
    }

    /// The refusal for an update whose paths overlap, as the parser gives it.
    fn conflict_err(update: Document) -> String {
        match parse(&update) {
            Ok(parsed) => panic!("{update} parsed as {parsed:?}, expected a conflict"),
            Err(e) => e.to_string(),
        }
    }

    #[test]
    fn two_operators_may_not_write_one_path_in_either_order() {
        // Applied in the order written, each pair below left one result for
        // one key order and another for the other: `$set` then `$inc` on
        // `a: 0` left 6, the reverse left 1.
        for (first, second) in [("$set", "$inc"), ("$set", "$mul"), ("$min", "$max")] {
            for (a, b) in [(first, second), (second, first)] {
                let update = doc! { a: { "a": 1 }, b: { "a": 5 } };
                let err = conflict_err(update.clone());
                assert_eq!(
                    err,
                    format!(
                        "invalid update: {a} on \"a\" conflicts with {b} on \"a\": updating the \
                         path \"a\" would create a conflict at \"a\"; an update may write each \
                         path once"
                    ),
                    "{update}"
                );
            }
        }
        let err = conflict_err(doc! { "$push": { "tags": "x" }, "$pull": { "tags": "y" } });
        assert!(err.contains("$push on \"tags\" conflicts with $pull on \"tags\""), "{err}");
        let err = conflict_err(doc! { "$currentDate": { "t": true }, "$unset": { "t": "" } });
        assert!(err.contains("$currentDate") && err.contains("$unset"), "{err}");
    }

    #[test]
    fn a_path_inside_another_written_path_is_a_conflict() {
        let err = conflict_err(doc! { "$set": { "a": 1 }, "$unset": { "a.b": "" } });
        assert!(
            err.contains("$set on \"a\" conflicts with $unset on \"a.b\"")
                && err.contains("updating the path \"a.b\" would create a conflict at \"a\""),
            "{err}"
        );
        let err = conflict_err(doc! { "$inc": { "a.b": 1 }, "$set": { "a": {} } });
        assert!(
            err.contains("updating the path \"a.b\" would create a conflict at \"a\""),
            "{err}"
        );
        // Two paths under one operator are two writes too.
        let err = conflict_err(doc! { "$set": { "a": { "b": 1 }, "a.b": 2 } });
        assert!(err.contains("$set on \"a\" conflicts with $set on \"a.b\""), "{err}");
    }

    #[test]
    fn a_rename_writes_both_its_source_and_its_destination() {
        let err = conflict_err(doc! { "$rename": { "a": "b" }, "$set": { "b": 1 } });
        assert!(err.contains("$rename on \"a\" conflicts with $set on \"b\""), "{err}");
        let err = conflict_err(doc! { "$set": { "a.x": 1 }, "$rename": { "a": "b" } });
        assert!(err.contains("$set on \"a.x\" conflicts with $rename on \"a\""), "{err}");
        let err = conflict_err(doc! { "$rename": { "a": "c", "b": "c.d" } });
        assert!(err.contains("$rename on \"a\" conflicts with $rename on \"b\""), "{err}");
    }

    #[test]
    fn a_rename_whose_source_lies_under_its_destination_still_meets_an_earlier_write() {
        // The `$set` claims `a.b` first; the rename's own source `a.c` must not
        // take the place of that claim inside `a`, or its destination `a`
        // would no longer meet `a.b`.
        let err = conflict_err(doc! { "$set": { "a.b": 1 }, "$rename": { "a.c": "a" } });
        assert!(err.contains("$set on \"a.b\" conflicts with $rename"), "{err}");
        assert!(err.contains("would create a conflict at \"a\""), "{err}");
    }

    #[test]
    fn a_rename_that_overlaps_only_its_own_path_is_not_a_conflict() {
        for spec in [
            doc! { "$rename": { "a": "a.b" } },
            doc! { "$rename": { "a.b": "a" } },
            doc! { "$rename": { "a": "a" } },
        ] {
            assert!(parse_with_filters(&spec, &[]).is_ok(), "{spec}");
        }
    }

    #[test]
    fn a_numeric_top_level_field_is_compared_as_written() {
        // The document itself is never an array, so `01` and `1` are two fields.
        assert_eq!(
            applied(doc! { "$set": { "01": 1, "1": 2 } }, doc! {}),
            doc! { "01": 1, "1": 2 }
        );
        // `a.01` beside `a.1` parses, and is judged against the document: one element of an
        // array (refused), two fields of a document or of one that is missing (q7s2y).
        let update = doc! { "$set": { "a.01": 1, "a.1": 2 } };
        let err = apply_err(update.clone(), doc! { "a": [10, 20, 30] });
        assert!(
            err.contains("in this document") && err.contains("would create a conflict at \"a.1\""),
            "{err}"
        );
        for (held, keys) in
            [(doc! { "a": { "k": 1 } }, vec!["k", "01", "1"]), (doc! {}, vec!["01", "1"])]
        {
            let stored = applied(update.clone(), held);
            let inner = stored.get_document("a").unwrap();
            assert_eq!(inner.keys().map(String::as_str).collect::<Vec<_>>(), keys);
            assert_eq!(inner.get("01"), Some(&Bson::Int32(1)));
            assert_eq!(inner.get("1"), Some(&Bson::Int32(2)));
        }
    }

    #[test]
    fn writes_to_separate_paths_still_apply_together() {
        assert_eq!(
            applied(doc! { "$set": { "a": 1 }, "$inc": { "b": 5 } }, doc! { "a": 0, "b": 1 }),
            doc! { "a": 1, "b": 6 }
        );
        assert_eq!(
            applied(
                doc! { "$set": { "a.b": 1 }, "$unset": { "a.c": "" } },
                doc! { "a": { "c": 2 } }
            ),
            doc! { "a": { "b": 1 } }
        );
        // A shared prefix of the name is not a shared path.
        assert_eq!(
            applied(doc! { "$set": { "ab": 1 }, "$inc": { "a": 1 } }, doc! {}),
            doc! { "ab": 1, "a": 1 }
        );
        assert_eq!(
            applied(doc! { "$rename": { "a": "b" }, "$set": { "c": 1 } }, doc! { "a": 7 }),
            doc! { "b": 7, "c": 1 }
        );
    }

    #[test]
    fn positional_paths_conflict_at_parse_when_they_overlap_as_written() {
        let filters = vec![doc! { "l.sku": "b" }];
        for update in [
            doc! { "$set": { "items.$[l].qty": 0 }, "$inc": { "items.$[l].qty": 1 } },
            doc! { "$set": { "items.$[l]": {} }, "$inc": { "items.$[l].qty": 1 } },
            doc! { "$set": { "items": [] }, "$inc": { "items.$[l].qty": 1 } },
        ] {
            let err = parse_with_filters(&update, &filters).unwrap_err().to_string();
            assert!(err.contains("would create a conflict"), "{update}: {err}");
        }
        let err = parse(&doc! { "$set": { "items.$[]": 0 }, "$unset": { "items.$[].qty": "" } })
            .unwrap_err()
            .to_string();
        assert!(err.contains("would create a conflict at \"items.$[]\""), "{err}");
    }

    #[test]
    fn positional_paths_that_reach_one_element_conflict_in_that_document() {
        // `l` selects the second line, which `$[]` reaches too.
        let err = apply_err_with(
            doc! { "$set": { "items.$[l].qty": 0 }, "$inc": { "items.$[].qty": 1 } },
            vec![doc! { "l.sku": "b" }],
            order(),
        );
        assert_eq!(
            err,
            "invalid update: $set on \"items.$[l].qty\" conflicts with $inc on \
             \"items.$[].qty\" in this document: updating the path \"items.1.qty\" would \
             create a conflict at \"items.1.qty\"; an update may write each path once"
        );
        // Written the other way round, the refusal names them that way round.
        let err = apply_err_with(
            doc! { "$inc": { "items.$[].qty": 1 }, "$set": { "items.$[l].qty": 0 } },
            vec![doc! { "l.sku": "b" }],
            order(),
        );
        assert!(err.contains("$inc on \"items.$[].qty\" conflicts with $set"), "{err}");
        // A plain index path meets a positional one at that element.
        let err = apply_err_with(
            doc! { "$set": { "items.2.qty": 0 }, "$inc": { "items.$[].qty": 1 } },
            vec![],
            order(),
        );
        assert!(err.contains("would create a conflict at \"items.2.qty\""), "{err}");
        // A whole element against a field inside it.
        let err = apply_err_with(
            doc! { "$set": { "items.$[l]": {} }, "$unset": { "items.$[].qty": "" } },
            vec![doc! { "l.qty": { "$gt": 4 } }],
            order(),
        );
        assert!(
            err.contains(
                "updating the path \"items.1.qty\" would create a conflict at \"items.1\""
            ),
            "{err}"
        );
        // Two filters that both select the third line.
        let err = apply_err_with(
            doc! { "$set": { "items.$[a].shipped": true }, "$unset": { "items.$[b].shipped": "" } },
            vec![doc! { "a.qty": { "$gt": 4 } }, doc! { "b.sku": "c" }],
            order(),
        );
        assert!(err.contains("would create a conflict at \"items.2.shipped\""), "{err}");
    }

    #[test]
    fn positional_paths_that_reach_separate_elements_apply_together() {
        // The same update as above, on a document where `l` selects nothing.
        let out = applied_with(
            doc! { "$set": { "items.$[l].qty": 0 }, "$inc": { "items.$[].qty": 1 } },
            vec![doc! { "l.sku": "z" }],
            order(),
        );
        let qty: Vec<i32> = out
            .get_array("items")
            .unwrap()
            .iter()
            .map(|line| line.as_document().unwrap().get_i32("qty").unwrap())
            .collect();
        assert_eq!(qty, vec![2, 6, 10]);
        // Two filters that select different lines, on one field.
        let out = applied_with(
            doc! { "$set": { "items.$[a].shipped": true }, "$unset": { "items.$[b].shipped": "" } },
            vec![doc! { "a.sku": "a" }, doc! { "b.sku": "c" }],
            order(),
        );
        let lines = out.get_array("items").unwrap();
        assert!(lines[0].as_document().unwrap().get_bool("shipped").unwrap());
        assert!(!lines[2].as_document().unwrap().contains_key("shipped"));
        // A positional path and a plain one beside it.
        let out = applied_with(
            doc! { "$set": { "items.$[].shipped": true, "total": 15 } },
            vec![],
            order(),
        );
        assert_eq!(shipped(&out), vec![true, true, true]);
        assert_eq!(out.get_i32("total").unwrap(), 15);
    }

    #[test]
    fn set_on_insert_is_checked_on_insert_against_the_paths_it_reaches() {
        // On a match `$setOnInsert` writes nothing, so nothing conflicts; on
        // an insert it writes, and its element is checked like any other.
        let update = parse_with_filters(
            &doc! { "$setOnInsert": { "items.$[l].qty": 0 }, "$inc": { "items.$[].qty": 1 } },
            &[doc! { "l.sku": "b" }],
        )
        .unwrap();
        let mut matched = order();
        apply(&update, &mut matched, NOW).unwrap();
        let mut seeded = order();
        let err = apply_on_insert(&update, &mut seeded, NOW).unwrap_err().to_string();
        assert!(err.contains("$setOnInsert on \"items.$[l].qty\" conflicts with $inc"), "{err}");
    }

    #[test]
    fn array_filters_select_against_the_document_before_the_update() {
        // Applied operation by operation, `l` was evaluated after `$inc` had
        // made the line's qty 3, selected it, and the pair conflicted; the
        // other order evaluated `l` first, selected nothing, and applied.
        let filters = || vec![doc! { "m.qty": 2 }, doc! { "l.qty": 3 }];
        let start = || doc! { "items": [ { "qty": 2 } ] };
        let one = applied_with(
            doc! { "$inc": { "items.$[m].qty": 1 }, "$set": { "items.$[l].qty": 0 } },
            filters(),
            start(),
        );
        let other = applied_with(
            doc! { "$set": { "items.$[l].qty": 0 }, "$inc": { "items.$[m].qty": 1 } },
            filters(),
            start(),
        );
        assert_eq!(one, doc! { "items": [ { "qty": 3 } ] });
        assert_eq!(one, other);

        // With no conflict at all: `m` reads the sku as it was, so the line
        // whose sku the same update renames to "b" is not selected, in
        // either order.
        let filters = || vec![doc! { "m.sku": "b" }];
        let start = || doc! { "items": [ { "sku": "a", "qty": 1 } ] };
        let one = applied_with(
            doc! { "$set": { "items.0.sku": "b" }, "$inc": { "items.$[m].qty": 1 } },
            filters(),
            start(),
        );
        let other = applied_with(
            doc! { "$inc": { "items.$[m].qty": 1 }, "$set": { "items.0.sku": "b" } },
            filters(),
            start(),
        );
        assert_eq!(one, doc! { "items": [ { "sku": "b", "qty": 1 } ] });
        assert_eq!(one, other);
    }

    #[test]
    fn an_update_refused_in_a_document_leaves_it_as_it_was() {
        // Through the public entry point: every path is claimed before any
        // is written, so the `$set` and `$inc` written before the `$unset`
        // that meets `$inc` are not applied either.
        let update = parse_with_filters(
            &doc! {
                "$set": { "total": 15 },
                "$inc": { "items.$[].qty": 1 },
                "$unset": { "items.1.qty": "" },
            },
            &[],
        )
        .unwrap();
        let mut doc = order();
        let err = apply(&update, &mut doc, NOW).unwrap_err().to_string();
        assert!(err.contains("would create a conflict at \"items.1.qty\""), "{err}");
        assert_eq!(doc, order(), "nothing was written");
        let mut doc = order();
        apply_on_insert(&update, &mut doc, NOW).unwrap_err();
        assert_eq!(doc, order(), "nothing was written on insert either");
    }

    #[test]
    fn an_index_segment_is_one_path_however_it_is_spelled() {
        // The path language reads `01` as index 1, so each was a second write
        // to `a.1`, and the result followed the key order. A sign makes `+1` a
        // field name, so it is no spelling of that index.
        // Where `a` is an array (q7s2y 1 to 16, 25 to 29): refused, in the document.
        for spelling in ["a.01", "a.001"] {
            for update in [
                doc! { "$set": { "a.1": 5 }, "$inc": { spelling: 1 } },
                doc! { "$inc": { spelling: 1 }, "$set": { "a.1": 5 } },
            ] {
                let err = apply_err(update.clone(), doc! { "a": [10, 20, 30] });
                assert!(
                    err.contains("in this document")
                        && err.contains("would create a conflict at \"a.1\""),
                    "{update}: {err}"
                );
            }
        }
        // A path and its own prefix conflict as written, whatever holds the field.
        let err = conflict_err(doc! { "$set": { "a": [] }, "$inc": { "a.01.n": 1 } });
        assert!(err.contains("updating the path \"a.01.n\" would create a conflict at \"a\""));
        // Against a positional path, in the document.
        let err = apply_err_with(
            doc! { "$inc": { "items.$[].qty": 1 }, "$set": { "items.01.qty": 0 } },
            vec![],
            order(),
        );
        assert!(err.contains("in this document") && err.contains("at \"items.1.qty\""), "{err}");
        // Spelled that way alone, it is not refused, and different indexes
        // whose spellings share a prefix are different paths.
        assert_eq!(
            applied(doc! { "$set": { "a.01": 5 } }, doc! { "a": [10, 20] }),
            doc! {
                "a": [10, 5]
            }
        );
        assert_eq!(
            applied(doc! { "$set": { "a.1": 5 }, "$inc": { "a.10": 1 } }, doc! { "a": [10, 20] })
                .get_array("a")
                .unwrap()[1],
            Bson::Int32(5)
        );
    }

    #[test]
    fn a_rename_onto_an_element_conflicts_with_a_positional_path_reaching_it() {
        let mut start = order();
        start.insert("x", 7);
        let err = apply_err_with(
            doc! { "$rename": { "x": "items.1.qty" }, "$inc": { "items.$[].qty": 1 } },
            vec![],
            start.clone(),
        );
        assert!(
            err.contains(
                "$rename on \"x\" conflicts with $inc on \"items.$[].qty\" in this document"
            ) && err.contains("at \"items.1.qty\""),
            "{err}"
        );
        // Onto a field no positional path reaches there is no conflict, but a
        // rename into an array element is refused all the same (q7s2.out
        // line 111).
        let err = apply_err_with(
            doc! { "$rename": { "x": "items.1.note" }, "$inc": { "items.$[].qty": 1 } },
            vec![],
            start,
        );
        assert!(err.contains("destination field cannot be an array element"), "{err}");
    }

    #[test]
    fn a_conflict_found_on_insert_names_the_pair_in_written_order() {
        // `$setOnInsert` runs first on an insert, but the refusal names the
        // two operations in the order the update wrote them.
        let update = parse_with_filters(
            &doc! { "$inc": { "items.$[].qty": 1 }, "$setOnInsert": { "items.$[l].qty": 0 } },
            &[doc! { "l.sku": "b" }],
        )
        .unwrap();
        let mut seeded = order();
        let err = apply_on_insert(&update, &mut seeded, NOW).unwrap_err().to_string();
        assert!(err.contains("$inc on \"items.$[].qty\" conflicts with $setOnInsert"), "{err}");
    }

    #[test]
    fn claiming_concrete_paths_costs_a_bounded_number_of_lookups_per_path() {
        // Three operations over every element of a 20,000-element array:
        // 60,000 concrete paths. Compared pairwise, that is 1.8e9
        // comparisons; followed together, each path costs a step into its
        // element and one to the field there, and each operation one to
        // `items`.
        let n = 20_000;
        let items: Vec<Bson> = (0..n).map(|i| Bson::Document(doc! { "k": i })).collect();
        let doc = doc! { "items": items };
        let update = parse(
            &doc! { "$set": { "items.$[].a": 1 }, "$inc": { "items.$[].b": 1 }, "$unset": { "items.$[].k": "" } },
        )
        .unwrap();
        let Update::Operators(operations) = &update else { unreachable!() };
        let mut paths = 0;
        for places in places_of(operations, &doc, None, |_| true).unwrap() {
            let count = &mut |_: &str| {
                paths += 1;
                Ok(())
            };
            places.each(&doc, None, count).unwrap();
        }
        assert_eq!(paths, 3 * n as usize);
        let steps = refuse_shared_places(operations, &doc, None, |_| true).unwrap();
        assert_eq!(steps, 2 * paths + 3);
        // And a conflict at the last element is still found.
        let update = parse_with_filters(
            &doc! { "$set": { "items.$[].a": 1 }, "$inc": { "items.$[l].a": 1 } },
            &[doc! { "l.k": n - 1 }],
        )
        .unwrap();
        let mut target = doc.clone();
        let err = apply(&update, &mut target, NOW).unwrap_err().to_string();
        assert!(err.contains(&format!("at \"items.{}.a\"", n - 1)), "{err}");
    }

    /// `$setOnInsert` of `_id` parses, and on a document that matched it is skipped, whatever
    /// it holds: q7s2r.out r0159 (line 2233) and r0161 (line 2245). It is for an insert, where
    /// the filter's id decides (see `settle_inserted_id`).
    #[test]
    fn set_on_insert_of_id_is_skipped_on_a_matched_document() {
        assert!(parse(&doc! { "$setOnInsert": { "_id": 1 } }).is_ok());
        for id in [1, 2] {
            assert_eq!(
                applied(doc! { "$setOnInsert": { "_id": id } }, doc! { "_id": 1, "a": 1 }),
                doc! { "_id": 1, "a": 1 }
            );
        }
    }

    fn dec(text: &str) -> Bson {
        Bson::Decimal128(text.parse().unwrap())
    }

    // -- $bit ----------------------------------------------------------------

    #[test]
    fn bit_applies_and_or_xor() {
        assert_eq!(
            applied(doc! { "$bit": { "n": { "and": 6 } } }, doc! { "n": 12 }),
            doc! { "n": 4 }
        );
        assert_eq!(
            applied(doc! { "$bit": { "n": { "or": 3 } } }, doc! { "n": 12 }),
            doc! { "n": 15 }
        );
        assert_eq!(
            applied(doc! { "$bit": { "n": { "xor": 5 } } }, doc! { "n": 12 }),
            doc! { "n": 9 }
        );
        // Negative values are two's complement.
        assert_eq!(
            applied(doc! { "$bit": { "n": { "and": 255 } } }, doc! { "n": -1 }),
            doc! { "n": 255 }
        );
        // Several fields, and a nested path.
        assert_eq!(
            applied(
                doc! { "$bit": { "a": { "or": 1 }, "b.c": { "xor": 1 } } },
                doc! { "a": 2, "b": { "c": 3 } }
            ),
            doc! { "a": 3, "b": { "c": 2 } }
        );
    }

    #[test]
    fn bit_applies_the_operations_of_one_spec_in_the_order_written() {
        let out =
            applied(doc! { "$bit": { "n": { "or": 8, "and": 12, "xor": 5 } } }, doc! { "n": 3 });
        // (3 | 8) = 11; 11 & 12 = 8; 8 ^ 5 = 13.
        assert_eq!(out, doc! { "n": 13 });
        let out =
            applied(doc! { "$bit": { "n": { "xor": 5, "and": 12, "or": 8 } } }, doc! { "n": 3 });
        // (3 ^ 5) = 6; 6 & 12 = 4; 4 | 8 = 12.
        assert_eq!(out, doc! { "n": 12 });
    }

    #[test]
    fn bit_types_its_result_as_inc_types_integer_sums() {
        let ty = |d: Document| d.get("n").cloned().unwrap();
        // Two int32 stay int32, even with the high bit set.
        assert_eq!(
            ty(applied(doc! { "$bit": { "n": { "or": i32::MIN } } }, doc! { "n": 1_i32 })),
            Bson::Int32(i32::MIN | 1)
        );
        // An int64 operand or a stored int64 gives int64.
        assert_eq!(
            ty(applied(doc! { "$bit": { "n": { "and": 3_i64 } } }, doc! { "n": 7_i32 })),
            Bson::Int64(3)
        );
        assert_eq!(
            ty(applied(doc! { "$bit": { "n": { "and": 3_i32 } } }, doc! { "n": 7_i64 })),
            Bson::Int64(3)
        );
        assert_eq!(
            ty(applied(doc! { "$bit": { "n": { "or": 1_i64 << 40 } } }, doc! { "n": 1_i32 })),
            Bson::Int64((1_i64 << 40) | 1)
        );
        // A later int64 operand widens the whole result.
        assert_eq!(
            ty(applied(
                doc! { "$bit": { "n": { "and": 1_i32, "or": 0_i64 } } },
                doc! { "n": 7_i32 }
            )),
            Bson::Int64(1)
        );
        // Negative int32s: -1 & -2 stays int32.
        assert_eq!(
            ty(applied(doc! { "$bit": { "n": { "and": -2_i32 } } }, doc! { "n": -1_i32 })),
            Bson::Int32(-2)
        );
    }

    #[test]
    fn bit_creates_a_missing_field_from_zero() {
        assert_eq!(applied(doc! { "$bit": { "n": { "and": 7 } } }, doc! {}), doc! { "n": 0 });
        assert_eq!(applied(doc! { "$bit": { "n": { "or": 7 } } }, doc! {}), doc! { "n": 7 });
        assert_eq!(
            applied(doc! { "$bit": { "n": { "xor": 7 } } }, doc! { "m": 1 }),
            doc! { "m": 1, "n": 7 }
        );
        assert_eq!(
            applied(doc! { "$bit": { "a.b": { "or": 7_i64 } } }, doc! {}),
            doc! { "a": { "b": 7_i64 } }
        );
    }

    #[test]
    fn bit_that_changes_nothing_leaves_the_document_equal() {
        // The storage layer reports "no change" by comparing the bytes
        // before and after, as for `$inc: 0`.
        let before = doc! { "n": 12_i32 };
        assert_eq!(applied(doc! { "$bit": { "n": { "and": -1 } } }, before.clone()), before);
        assert_eq!(applied(doc! { "$bit": { "n": { "or": 0 } } }, before.clone()), before);
        assert_eq!(applied(doc! { "$bit": { "n": { "xor": 0 } } }, before.clone()), before);
        assert_eq!(applied(doc! { "$bit": { "n": { "or": 4 } } }, before.clone()), before);
        // A wider operand changes the type, as `$inc` by an int64 zero does.
        assert_ne!(applied(doc! { "$bit": { "n": { "or": 0_i64 } } }, before.clone()), before);
    }

    #[test]
    fn bit_refuses_what_it_cannot_apply() {
        for (update, doc, needle) in [
            (doc! { "$bit": { "n": { "and": 1 } } }, doc! { "n": 1.5 }, "\"n\" of type double"),
            (doc! { "$bit": { "n": { "and": 1 } } }, doc! { "n": 2.0 }, "of type double"),
            (doc! { "$bit": { "n": { "and": 1 } } }, doc! { "n": "x" }, "of type string"),
            (doc! { "$bit": { "n": { "and": 1 } } }, doc! { "n": [1] }, "of type array"),
            (doc! { "$bit": { "n": { "and": 1 } } }, doc! { "n": Bson::Null }, "of type null"),
            (doc! { "$bit": { "n": { "and": 1 } } }, doc! { "n": dec("5") }, "of type decimal"),
            (doc! { "$bit": { "n": { "and": 1.0 } } }, doc! { "n": 1 }, "integer operand"),
            (doc! { "$bit": { "n": { "or": dec("1") } } }, doc! { "n": 1 }, "integer operand"),
            (doc! { "$bit": { "n": { "xor": "1" } } }, doc! { "n": 1 }, "integer operand"),
            (doc! { "$bit": { "n": { "nand": 1 } } }, doc! { "n": 1 }, "use and, or or xor"),
            (doc! { "$bit": { "n": { "and": 1, "not": 1 } } }, doc! { "n": 1 }, "\"not\""),
            (doc! { "$bit": { "n": {} } }, doc! { "n": 1 }, "at least one of and, or and xor"),
            (doc! { "$bit": { "n": 5 } }, doc! { "n": 1 }, "$bit needs a document"),
            (doc! { "$bit": { "n": [1] } }, doc! { "n": 1 }, "$bit needs a document"),
        ] {
            let message = apply_err(update.clone(), doc);
            assert!(message.contains(needle), "{update}: {message}");
        }
        // An operation that fails leaves the document as it was.
        let mut d = doc! { "a": 1, "n": 1.5 };
        let parsed = parse(&doc! { "$bit": { "a": { "or": 2 }, "n": { "or": 1 } } }).unwrap();
        assert!(apply(&parsed, &mut d, NOW).is_err());
    }

    #[test]
    fn bit_takes_part_in_the_path_conflict_check() {
        let message = conflict_err(doc! { "$bit": { "n": { "or": 1 } }, "$inc": { "n": 1 } });
        assert!(message.contains("$bit") && message.contains("$inc"), "{message}");
        let message = conflict_err(doc! { "$set": { "a": {} }, "$bit": { "a.n": { "or": 1 } } });
        assert!(message.contains("$bit"), "{message}");
        assert!(parse(&doc! { "$bit": { "a": { "or": 1 }, "b": { "or": 1 } } }).is_ok());
    }

    #[test]
    fn bit_works_through_positional_paths() {
        let out = applied_with(
            doc! { "$bit": { "items.$[].f": { "or": 1 } } },
            vec![],
            doc! { "items": [{ "f": 2 }, { "f": 4 }] },
        );
        assert_eq!(out, doc! { "items": [{ "f": 3 }, { "f": 5 }] });
        let out = applied_with(
            doc! { "$bit": { "items.$[line].f": { "xor": 1 } } },
            vec![doc! { "line.k": "x" }],
            doc! { "items": [{ "k": "x", "f": 2 }, { "k": "y", "f": 4 }] },
        );
        assert_eq!(out, doc! { "items": [{ "k": "x", "f": 3 }, { "k": "y", "f": 4 }] });
    }

    // -- $pull with a condition ----------------------------------------------

    fn results() -> Document {
        doc! { "results": [
            { "score": 8, "item": "A" },
            { "score": 8, "item": "B" },
            { "score": 8 },
            { "score": 7, "item": "C" },
        ] }
    }

    #[test]
    fn pull_with_an_all_operator_document_is_a_condition() {
        assert_eq!(
            applied(doc! { "$pull": { "v": { "$gte": 6 } } }, doc! { "v": [0, 5, 6, 7, 2.5, 9.5] }),
            doc! { "v": [0, 5, 2.5] }
        );
        assert_eq!(
            applied(doc! { "$pull": { "v": { "$gt": 1, "$lt": 5 } } }, doc! { "v": [1, 2, 4, 5] }),
            doc! { "v": [1, 5] }
        );
        assert_eq!(
            applied(doc! { "$pull": { "v": { "$in": [1, 2] } } }, doc! { "v": [1, 2, 3, 2.0] }),
            doc! { "v": [3] }
        );
        assert_eq!(
            applied(doc! { "$pull": { "v": { "$regex": "^a" } } }, doc! { "v": ["ab", "ba", 5] }),
            doc! { "v": ["ba", 5] }
        );
        assert_eq!(
            applied(doc! { "$pull": { "v": { "$bitsAllSet": 4 } } }, doc! { "v": [1, 4, 6, "4"] }),
            doc! { "v": [1, "4"] }
        );
    }

    /// A top-level `$elemMatch` removes no document element: q7s2q.out q0221 (line 1479)
    /// over the documents, q0311 (2019) over the mix, q0356 (2289) over documents holding
    /// arrays, q0401 (2559) over sub-documents, and j1296 of q7s2j.out.
    #[test]
    fn pull_elem_match_leaves_the_documents() {
        let a_is_1 = || bson::bson!({ "$elemMatch": { "a": 1 } });
        let with_arrays = bson::bson!([{ "a": [1, 2] }, { "a": [3] }, { "a": [] }, { "a": 1 }]);
        let sub_documents =
            bson::bson!([{ "a": { "b": 1 } }, { "a": { "b": 2 } }, { "a": { "b": 1, "c": 1 } }]);
        for stored in [q_documents(), q_mixed(), with_arrays, sub_documents] {
            assert_eq!(pulled(a_is_1(), stored.clone()), stored);
        }
        assert_eq!(
            pulled(bson::bson!({ "$elemMatch": { "$gt": 1 } }), pull_documents()),
            pull_documents()
        );
        // The same on a collection of results, whose arrays the recording does not hold.
        let out =
            applied(doc! { "$pull": { "results": { "$elemMatch": { "score": 8 } } } }, results());
        assert_eq!(out, results());
        let out = applied(
            doc! { "$pull": { "results": { "$elemMatch": { "score": { "$gte": 8 }, "item": "B" } } } },
            results(),
        );
        assert_eq!(out, results());
    }

    /// The array a `$pull` of `operand` leaves of `before` at the field `f`.
    fn pulled(operand: Bson, before: Bson) -> Bson {
        let out = applied(doc! { "$pull": { "f": operand } }, doc! { "f": before });
        out.get("f").cloned().expect("the field stays")
    }

    fn ints(values: &[i32]) -> Bson {
        Bson::Array(values.iter().map(|v| Bson::Int32(*v)).collect())
    }

    /// The array every recorded `$pull` case starts from where the elements
    /// are documents.
    fn pull_documents() -> Bson {
        bson::bson!([{ "a": 1, "b": 5 }, { "a": 2, "b": 6 }, { "a": 1, "b": 7 }])
    }

    /// A mix of an integer, an array, a document, a null and a string.
    fn pull_mixed() -> Bson {
        bson::bson!([1, [2], { "a": 3 }, null, "s"])
    }

    /// Removing an element equal to a whole document is `$pullAll`, which compares the
    /// whole value: `{a: 1}` removes no `{a: 1, b: 5}` (q7s2j.out j1344, line 8094, and
    /// j1341, line 8076) and `{a: 1, b: 5}` removes that element alone (j1350, line 8131;
    /// j1347, line 8113). A `$pull` of the same document is a query and removes by fields.
    /// A `$pull` of `{$eq: {k: 2}}` or `{$in: [{k: 2}]}` removes only the element equal to the
    /// document, its field order counting, where a plain `{k: 2}` removes every document with `k`
    /// 2 (q7s2z 1 to 12, run by the `update_table` test).
    #[test]
    fn pull_all_is_the_whole_element_form_that_pull_by_document_replaced() {
        let pull_all = |listed: Bson, before: Bson| -> Bson {
            let out = applied(doc! { "$pullAll": { "f": [listed] } }, doc! { "f": before });
            out.get("f").cloned().expect("the field stays")
        };
        assert_eq!(pull_all(bson::bson!({ "a": 1 }), pull_documents()), pull_documents());
        assert_eq!(
            pull_all(bson::bson!({ "a": 1, "b": 5 }), pull_documents()),
            bson::bson!([{ "a": 2, "b": 6 }, { "a": 1, "b": 7 }]),
        );
        assert_eq!(
            pull_all(
                bson::bson!({ "a": 1, "b": 5 }),
                bson::bson!([{ "a": 1, "b": 2 }, { "b": 2, "a": 1 }])
            ),
            bson::bson!([{ "a": 1, "b": 2 }, { "b": 2, "a": 1 }]),
        );
    }

    /// A document operand with no `$` key is a query on each element: a
    /// document element it matches by those fields is removed, whatever else
    /// it holds and in whatever order. q7s2j.out, reference 6.0.5.
    #[test]
    fn pull_by_document_is_a_query_on_each_element() {
        // j1254, q7s2j.out lines 7539-7544.
        assert_eq!(
            pulled(bson::bson!({ "a": 1 }), pull_documents()),
            bson::bson!([{ "a": 2, "b": 6 }]),
        );
        // j1251, lines 7521-7526: both elements hold a: 1, in two field orders.
        assert_eq!(
            pulled(bson::bson!({ "a": 1 }), bson::bson!([{ "a": 1, "b": 2 }, { "b": 2, "a": 1 }])),
            bson::bson!([]),
        );
        // j1260, lines 7576-7581: every field named must match.
        assert_eq!(
            pulled(bson::bson!({ "a": 1, "b": 7 }), pull_documents()),
            bson::bson!([{ "a": 1, "b": 5 }, { "a": 2, "b": 6 }]),
        );
        // j1266, lines 7613-7618: the order the fields are named in does not matter.
        assert_eq!(
            pulled(bson::bson!({ "b": 7, "a": 1 }), pull_documents()),
            bson::bson!([{ "a": 1, "b": 5 }, { "a": 2, "b": 6 }]),
        );
        // j0709, lines 4250-4255: a field holding an array matches by an element of it.
        assert_eq!(
            pulled(bson::bson!({ "a": 1 }), bson::bson!([{ "a": [1, 2] }, { "a": [3] }])),
            bson::bson!([{ "a": [3] }]),
        );
    }

    /// A field of the query may carry operators: j1270 (lines 7638-7643) and
    /// j1272 (lines 7650-7655).
    #[test]
    fn pull_by_document_takes_operators_on_its_fields() {
        assert_eq!(
            pulled(bson::bson!({ "a": { "$gte": 2 } }), pull_mixed()),
            bson::bson!([1, [2], null, "s"]),
        );
        assert_eq!(
            pulled(bson::bson!({ "a": { "$gte": 2 } }), pull_documents()),
            bson::bson!([{ "a": 1, "b": 5 }, { "a": 1, "b": 7 }]),
        );
    }

    /// Only a document element is tested: scalars, arrays and nulls stay,
    /// j1252 (lines 7527-7532), j1253 (7533-7538) and j1255 (7545-7550).
    /// An array element that holds documents stays too (q7s2y y0075, y0083, y0091).
    #[test]
    fn pull_by_document_leaves_the_elements_that_are_not_documents() {
        assert_eq!(pulled(bson::bson!({ "a": 1 }), pull_mixed()), pull_mixed());
        assert_eq!(pulled(bson::bson!({ "a": 1 }), ints(&[1, 1, 2, 1])), ints(&[1, 1, 2, 1]));
        let arrays = bson::bson!([[1, 2], [2, 1], [1, 2]]);
        assert_eq!(pulled(bson::bson!({ "a": 1 }), arrays.clone()), arrays);
    }

    /// A regular expression operand is a pattern the elements are matched
    /// against: a string it matches is removed and nothing else is,
    /// j1312 (lines 7897-7902) and j1310 (lines 7885-7890).
    #[test]
    fn pull_by_document_reads_a_regular_expression_as_a_pattern() {
        let re = || {
            Bson::RegularExpression(bson::Regex {
                pattern: "^s".to_string().try_into().expect("valid pattern"),
                options: String::new().try_into().expect("valid options"),
            })
        };
        assert_eq!(pulled(re(), pull_mixed()), bson::bson!([1, [2], { "a": 3 }, null]));
        assert_eq!(pulled(re(), pull_documents()), pull_documents());
        assert_eq!(pulled(re(), ints(&[1, 1, 2, 1])), ints(&[1, 1, 2, 1]));
    }

    /// `{$elemMatch: {...}}` as the whole operand reads an element that is an
    /// array: the scalars in an array of scalars stay, j1292 (lines 7774-7779)
    /// and j1295 (lines 7792-7797), and the arrays one of whose members
    /// satisfies the body go, j1294 (7786-7791) and j1297 (7804-7809).
    #[test]
    fn pull_by_document_reads_an_elem_match_as_a_search_of_an_array_element() {
        let operand = || bson::bson!({ "$elemMatch": { "$gt": 1 } });
        let longs =
            Bson::Array(vec![Bson::Int32(1), Bson::Int32(2), Bson::Double(2.0), Bson::Int64(3)]);
        assert_eq!(pulled(operand(), longs.clone()), longs);
        assert_eq!(pulled(operand(), ints(&[1, 1, 2, 1])), ints(&[1, 1, 2, 1]));
        assert_eq!(pulled(operand(), pull_mixed()), bson::bson!([1, { "a": 3 }, null, "s"]));
        assert_eq!(pulled(operand(), pull_documents()), pull_documents());
        assert_eq!(pulled(operand(), bson::bson!([[1, 2], [2, 1], [1, 2]])), bson::bson!([]));
    }

    /// The arrays of q7s2q.out, the recorded fixtures of cases q0151-q0426.
    fn q_scalars() -> Bson {
        bson::bson!([1, 2, 3, 2, "a", null, 2.0])
    }
    fn q_documents() -> Bson {
        bson::bson!([{ "a": 1, "b": 2 }, { "a": 2 }, { "a": 1, "b": 3 }, { "b": 2, "a": 1 }])
    }
    fn q_arrays() -> Bson {
        bson::bson!([[1, 2], [2, 3], [1], []])
    }
    fn q_mixed() -> Bson {
        bson::bson!([1, { "a": 1 }, [1], "s", null, { "a": [1, 2] }])
    }

    /// The empty document is a query every document element satisfies, and no other
    /// element does: q7s2q.out q0240 (line 1593) over the documents, q0330 (2133) over the
    /// mix, q0195 (1323) over the scalars, q0285 (1863) over the arrays.
    #[test]
    fn pull_by_document_reads_the_empty_document_as_every_document() {
        let operand = || bson::bson!({});
        assert_eq!(pulled(operand(), q_documents()), bson::bson!([]));
        assert_eq!(pulled(operand(), q_mixed()), bson::bson!([1, [1], "s", null]));
        assert_eq!(pulled(operand(), q_scalars()), q_scalars());
        assert_eq!(pulled(operand(), q_arrays()), q_arrays());
    }

    /// A top-level `$elemMatch` pulls an element that is an array when a member satisfies
    /// its body, and never a document or a scalar element: q7s3i.jsonl cases 127, 128, 130
    /// (over `[[1,2],[3]]`), 140 and 143 (over `[{b:1},5,[6],null]`, where `[6]` goes), 132
    /// and 145 (an empty body pulls none), 96-108 and 148-159 (documents), 109-121 (scalars)
    /// and, as a query on the fields, 160.
    #[test]
    fn pull_elem_match_pulls_only_the_array_elements_a_member_satisfies() {
        let gt = || bson::bson!({ "$elemMatch": { "$gt": 1 } });
        let arrays = || bson::bson!([[1, 2], [3]]);
        assert_eq!(pulled(gt(), arrays()), bson::bson!([]));
        assert_eq!(
            pulled(bson::bson!({ "$elemMatch": { "$gt": 1, "$lt": 3 } }), arrays()),
            bson::bson!([[3]])
        );
        assert_eq!(
            pulled(bson::bson!({ "$elemMatch": { "$exists": true } }), arrays()),
            bson::bson!([])
        );
        let mixed = || bson::bson!([{ "b": 1 }, 5, [6], null]);
        let without = bson::bson!([{ "b": 1 }, 5, null]);
        assert_eq!(pulled(gt(), mixed()), without);
        assert_eq!(pulled(bson::bson!({ "$elemMatch": { "$exists": true } }), mixed()), without);
        assert_eq!(pulled(bson::bson!({ "$elemMatch": {} }), arrays()), arrays());
        assert_eq!(pulled(bson::bson!({ "$elemMatch": {} }), mixed()), mixed());
        let docs = || bson::bson!([{ "b": 1, "c": [1, 2] }, { "b": 2 }, { "b": 3, "c": [] }]);
        for body in [
            bson::bson!({ "$elemMatch": { "b": 1 } }),
            bson::bson!({ "$elemMatch": { "$gt": 1 } }),
            bson::bson!({ "$elemMatch": {} }),
            bson::bson!({ "$elemMatch": { "$or": [{ "b": 1 }, { "b": 3 }] } }),
        ] {
            assert_eq!(pulled(body.clone(), docs()), docs(), "{body}");
        }
        let scalars = bson::bson!([1, 2, 3]);
        assert_eq!(pulled(gt(), scalars.clone()), scalars);
        let nested = bson::bson!([{ "b": [{ "c": 1 }, { "c": 2 }] }, { "b": [{ "c": 3 }] }]);
        assert_eq!(
            pulled(bson::bson!({ "b": { "$elemMatch": { "c": 1 } } }), nested),
            bson::bson!([{ "b": [{ "c": 3 }] }])
        );
    }

    /// `$and`, `$or` and `$nor` are queries on the document elements, and no other element
    /// satisfies them, a `$nor` included: q7s2q.out q0234-q0236 (lines 1557-1569) over the
    /// documents, q0189-q0191 (1281-1299) over the scalars, q0279-q0281 (1821-1839) over the
    /// arrays, q0324-q0326 (2097-2109) over the mix.
    #[test]
    fn pull_by_document_reads_the_logical_operators_as_queries_on_documents() {
        let or = || bson::bson!({ "$or": [{ "a": 1 }, { "a": 2 }] });
        let and = || bson::bson!({ "$and": [{ "a": 1 }, { "b": 2 }] });
        let nor = || bson::bson!({ "$nor": [{ "a": 1 }] });
        // q0234, q0235, q0236.
        assert_eq!(pulled(or(), q_documents()), bson::bson!([]));
        assert_eq!(pulled(and(), q_documents()), bson::bson!([{ "a": 2 }, { "a": 1, "b": 3 }]));
        assert_eq!(
            pulled(nor(), q_documents()),
            bson::bson!([{ "a": 1, "b": 2 }, { "a": 1, "b": 3 }, { "b": 2, "a": 1 }])
        );
        // q0189-q0191 and q0279-q0281: nothing else is removed, a `$nor` included.
        for operand in [or(), and(), nor()] {
            assert_eq!(pulled(operand.clone(), q_scalars()), q_scalars(), "{operand}");
            assert_eq!(pulled(operand.clone(), q_arrays()), q_arrays(), "{operand}");
        }
        // q0324: both documents with `a: 1`, one of them with `a: [1, 2]`, go; q0325 and
        // q0326: no document matches the `$and`, and both match `a: 1`, so the `$nor`
        // pulls nothing.
        assert_eq!(pulled(or(), q_mixed()), bson::bson!([1, [1], "s", null]));
        assert_eq!(pulled(and(), q_mixed()), q_mixed());
        assert_eq!(pulled(nor(), q_mixed()), q_mixed());
        // An operator inside a logical clause is not a query, and is refused: q0192 (line 1305),
        // q0193, q0237.
        for operand in [
            doc! { "$or": [{ "$gt": 2 }, { "$lt": 2 }] },
            doc! { "$and": [{ "$gt": 1 }, { "$lt": 3 }] },
        ] {
            let message = apply_err(doc! { "$pull": { "f": operand.clone() } }, doc! { "f": [1] });
            assert!(message.contains("$gt"), "{operand}: {message}");
        }
    }

    /// `$ne` and `$nin` hold for a document element, which has no such value, and so remove
    /// every one: q7s2q.out q0212 (line 1425), q0213 (1431); over the scalars q0167 (1155),
    /// q0168 (1161) they remove what is not listed.
    #[test]
    fn pull_by_condition_treats_a_document_element_as_a_value_that_is_not_listed() {
        assert_eq!(pulled(bson::bson!({ "$ne": 2 }), q_documents()), bson::bson!([]));
        assert_eq!(pulled(bson::bson!({ "$nin": [1, 2] }), q_documents()), bson::bson!([]));
        assert_eq!(pulled(bson::bson!({ "$ne": 2 }), q_scalars()), bson::bson!([2, 2, 2.0]));
        assert_eq!(
            pulled(bson::bson!({ "$nin": [1, 2] }), q_scalars()),
            bson::bson!([1, 2, 2, 2.0])
        );
    }

    #[test]
    fn pull_with_a_mixed_document_is_refused() {
        // q7s2q.out q0194 (line 1317): code 2, `unknown operator: a`. The two orders of a
        // mix and a mix with a logical operator are UNRECORDED.
        for operand in [
            doc! { "$gt": 1, "a": 1 },
            doc! { "$gte": 6, "score": 8 },
            doc! { "score": 8, "$lt": 3 },
            doc! { "a": 1, "$elemMatch": { "b": 1 } },
        ] {
            let message = apply_err(doc! { "$pull": { "r": operand.clone() } }, results());
            assert!(
                message.contains("$pull cannot mix operators with plain fields"),
                "{operand}: {message}"
            );
        }
    }

    fn one_op(operator: &str, path: &str, operand: impl Into<Bson>) -> Document {
        let mut inner = Document::new();
        inner.insert(path, operand);
        let mut update = Document::new();
        update.insert(operator, inner);
        update
    }

    /// The three array operators over a path that goes through a value they
    /// cannot enter: a scalar or `null` by any segment, an array by a field
    /// name. The reference refuses each as a traverse (code 28) whether or
    /// not anything lies beyond it. `$pop` rows of q7s2j.out; the `$pull`
    /// rows (j0577-j0720, lines 3458-4316) and the `$pullAll` rows
    /// (j0721-j0792, lines 4322-4748) hold the same shapes.
    #[test]
    fn array_operators_below_a_value_they_cannot_enter_are_refused() {
        let docs = || bson::bson!([{ "a": 1 }, { "a": 2 }]);
        let nested = || bson::bson!([[1, 2], [3]]);
        let keyed = || bson::bson!({ "0": [1, 2], "1": 3 });
        let shapes: Vec<(&str, &str, Bson)> = vec![
            ("j0800 f.a over f=5, q7s2j.out 4796", "f.a", Bson::Int32(5)),
            ("j0801 f.0 over f=5, 4802", "f.0", Bson::Int32(5)),
            ("j0812 f.a over f=null", "f.a", Bson::Null),
            (
                "j0828 f.a.b over f={a:[1,2],b:2}, 4964",
                "f.a.b",
                bson::bson!({ "a": [1, 2], "b": 2 }),
            ),
            ("j0836 f.a over f=[1,2], 5012", "f.a", bson::bson!([1, 2])),
            ("j0839 f.0.a over f=[1,2], 5030", "f.0.a", bson::bson!([1, 2])),
            ("j0842 f.a over f=[{a:1},{a:2}], 5048", "f.a", docs()),
            ("j0848 f.a over f=[[1,2],[3]], 5084", "f.a", nested()),
            ("j0851 f.0.a over f=[[1,2],[3]], 5102", "f.0.a", nested()),
            ("j0863 f.0.a over f={0:[1,2],1:3}, 5174", "f.0.a", keyed()),
        ];
        for (label, path, stored) in shapes {
            for update in [
                one_op("$pop", path, 1),
                one_op("$pull", path, bson::bson!({ "$gt": 1 })),
                one_op("$pullAll", path, bson::bson!([1, 9])),
            ] {
                let message = apply_err(update.clone(), doc! { "f": stored.clone() });
                assert!(message.contains("cannot use the part"), "{label}: {update}: {message}");
            }
        }
    }

    /// An operator computes from the value at the place it writes: a path segment that is
    /// a position reads an element and never a field of the elements, as the write
    /// addresses it. `$inc` of `a.3` over `{a: [{"3": 5}]}` read 5 from the field and wrote
    /// 6 at position 3; it writes 1 there (q7s3j.jsonl case 21; `$mul` 31, `$bit` 61,
    /// `$push` 71-72, `$addToSet` 81-82, `$max` 52, `$pull` 92, `$pop` 102). The whole
    /// table of 150 is `update_digit_tests.rs`.
    #[test]
    fn an_operator_reads_where_it_writes_and_not_a_field_named_like_the_position() {
        let field = |v: Bson| doc! { "a": [{ "1": v }] };
        let cases: Vec<(&str, Document, Document, Document)> = vec![
            (
                "$inc a.3",
                doc! { "$inc": { "a.3": 1 } },
                doc! { "a": [{ "3": 5 }] },
                doc! { "a": [{ "3": 5 }, Bson::Null, Bson::Null, 1] },
            ),
            (
                "$push a.1",
                doc! { "$push": { "a.1": 7 } },
                field(bson::bson!([1])),
                doc! { "a": [{ "1": [1] }, [7]] },
            ),
            (
                "$addToSet a.1",
                doc! { "$addToSet": { "a.1": 8 } },
                field(bson::bson!([7])),
                doc! { "a": [{ "1": [7] }, [8]] },
            ),
            (
                "$min a.1 (10 over the field 9)",
                doc! { "$min": { "a.1": 10 } },
                field(Bson::Int32(9)),
                doc! { "a": [{ "1": 9 }, 10] },
            ),
            (
                "$max a.1 (3 over the field 9)",
                doc! { "$max": { "a.1": 3 } },
                field(Bson::Int32(9)),
                doc! { "a": [{ "1": 9 }, 3] },
            ),
            (
                "$mul a.1",
                doc! { "$mul": { "a.1": 2 } },
                field(Bson::Int32(5)),
                doc! { "a": [{ "1": 5 }, 0] },
            ),
            (
                "$bit a.1",
                doc! { "$bit": { "a.1": { "or": 1 } } },
                field(Bson::Int32(4)),
                doc! { "a": [{ "1": 4 }, 1] },
            ),
            // Nothing at the position: a pull or a pop has nothing to take from.
            (
                "$pull a.1",
                doc! { "$pull": { "a.1": 1 } },
                field(bson::bson!([1, 2])),
                field(bson::bson!([1, 2])),
            ),
            (
                "$pullAll a.1",
                doc! { "$pullAll": { "a.1": [1] } },
                field(bson::bson!([1, 2])),
                field(bson::bson!([1, 2])),
            ),
            (
                "$pop a.1",
                doc! { "$pop": { "a.1": 1 } },
                field(bson::bson!([1, 2])),
                field(bson::bson!([1, 2])),
            ),
        ];
        for (label, update, stored, want) in cases {
            assert_eq!(applied(update, stored), want, "{label}");
        }
    }

    /// The read and the write of a path through nested arrays are one place: `a.0.1` is
    /// the second member of the first element, not the field `0` of a later element
    /// (q7s3j.jsonl cases 24, 30, 34, 40, 64, 70 record the nested forms over a document
    /// and an array element).
    #[test]
    fn the_read_and_the_write_of_a_path_through_nested_arrays_are_one_place() {
        assert_eq!(
            applied(doc! { "$inc": { "a.0.1": 1 } }, doc! { "a": [[5, 6], { "0": [1, 2] }] }),
            doc! { "a": [[5, 7], { "0": [1, 2] }] }
        );
        assert_eq!(
            applied(doc! { "$inc": { "a.0.1": 1 } }, doc! { "a": [[], { "0": [1, 2] }] }),
            doc! { "a": [[Bson::Null, 1], { "0": [1, 2] }] }
        );
    }

    /// A path with nothing at it is no change, and a path that reaches an
    /// array through documents and indexes works: q7s2j.out j0793-j0798
    /// (lines 4754-4795), j0818 (4904), j0824 (4940), j0831 (4982), j0857
    /// (5138), j0860 (5156), j0861 (5162), j0864 (5180).
    #[test]
    fn array_operators_leave_a_missing_path_alone_and_reach_arrays_by_index() {
        for path in ["f", "f.a", "f.0", "f.1", "f.0.a", "f.a.b"] {
            for update in [
                one_op("$pop", path, 1),
                one_op("$pull", path, bson::bson!({ "$gt": 1 })),
                one_op("$pullAll", path, bson::bson!([1, 9])),
            ] {
                assert_eq!(applied(update, doc! { "b": 1 }), doc! { "b": 1 }, "{path} over absent");
            }
        }
        let empty = || doc! { "f": {} };
        assert_eq!(applied(one_op("$pop", "f.a", 1), empty()), empty(), "j0818");
        assert_eq!(applied(one_op("$pop", "f.0", 1), doc! { "f": [] }), doc! { "f": [] }, "j0831");
        assert_eq!(
            applied(one_op("$pop", "f.a", 1), doc! { "f": { "a": [1, 2], "b": 2 } }),
            doc! { "f": { "a": [1], "b": 2 } },
            "j0824"
        );
        assert_eq!(
            applied(one_op("$pop", "f.0.a", 1), doc! { "f": [{ "a": [1, 2] }, { "a": [3] }] }),
            doc! { "f": [{ "a": [1] }, { "a": [3] }] },
            "j0857"
        );
        let keyed = || doc! { "f": { "0": [1, 2], "1": 3 } };
        assert_eq!(applied(one_op("$pop", "f.a", 1), keyed()), keyed(), "j0860");
        assert_eq!(
            applied(one_op("$pop", "f.0", 1), keyed()),
            doc! { "f": { "0": [1], "1": 3 } },
            "j0861"
        );
        assert_eq!(applied(one_op("$pop", "f.a.b", 1), keyed()), keyed(), "j0864");
    }

    /// `$pop` of a path that holds something that is not an array is refused
    /// (code 14), as `$pull` and `$pullAll` are: a string, `null`, a document,
    /// an element of an array, a field of an element. q7s2j.out j0805 (line
    /// 4826), j0811 (4862), j0817 (4898), j0837 (5018), j0845 (5066); the
    /// `$pop` of q7s2m.out m0122 (line 728), whose other operator is fine.
    #[test]
    fn pop_of_a_value_that_is_not_an_array_is_refused() {
        for (label, path, stored) in [
            ("j0805", "f", Bson::String("s".into())),
            ("j0811", "f", Bson::Null),
            ("j0817", "f", Bson::Document(Document::new())),
            ("j0837", "f.0", bson::bson!([1, 2])),
            ("j0845", "f.0.a", bson::bson!([{ "a": 1 }, { "a": 2 }])),
        ] {
            let message = apply_err(one_op("$pop", path, 1), doc! { "f": stored });
            assert!(message.contains("non-array"), "{label}: {message}");
        }
        let message = apply_err(
            doc! { "$unset": { "a.b": 1 }, "$pop": { "a.c": 1 } },
            doc! { "a": { "b": 5, "c": 6 } },
        );
        assert!(message.contains("non-array"), "m0122: {message}");
    }

    /// `$min` and `$max` that would leave the field as it is still refuse a
    /// path through an array by a field name, as a write there is refused:
    /// q7s2i.out i0418 (line 2504), `$min 3` at `f.a` over `[{a:1},{a:2}]`.
    #[test]
    fn min_through_an_array_by_a_field_name_is_refused_even_when_it_would_not_write() {
        let stored = || doc! { "f": [{ "a": 1 }, { "a": 2 }] };
        for update in [one_op("$min", "f.a", 3), one_op("$max", "f.a", 0)] {
            let message = apply_err(update.clone(), stored());
            assert!(message.contains("cannot"), "{update}: {message}");
        }
    }

    #[test]
    fn pull_with_a_non_document_operand_is_unchanged() {
        assert_eq!(
            applied(doc! { "$pull": { "tags": "a" } }, doc! { "tags": ["a", "b", "a"] }),
            doc! { "tags": ["b"] }
        );
        assert_eq!(
            applied(doc! { "$pull": { "v": 2 } }, doc! { "v": [1, 2.0, 3] }),
            doc! { "v": [1, 3] }
        );
        // An array operand removes the elements equal to that array.
        assert_eq!(
            applied(doc! { "$pull": { "v": [1, 2] } }, doc! { "v": [[1, 2], [1], 3] }),
            doc! { "v": [[1], 3] }
        );
    }

    #[test]
    fn pull_condition_errors_are_found_when_the_update_is_parsed() {
        // Before any document or element is looked at.
        for (operand, needle) in [
            (doc! { "$nope": 1 }, "unsupported operator"),
            (doc! { "$in": 5 }, "$in requires an array"),
            (doc! { "$bitsAllSet": -1 }, "non-negative"),
            (doc! { "$gte": 1, "$regex": "(" }, ""),
        ] {
            let message = parse(&doc! { "$pull": { "v": operand.clone() } })
                .expect_err(&format!("{operand} must not parse"))
                .to_string();
            assert!(message.contains(needle), "{operand}: {message}");
        }
    }

    /// A `$not` at the top of the operand is refused, whatever it holds: q7s2q.out q0177
    /// (line 1215), q0222 (1485), q0267, q0312, q0357, q0402, code 2, `unknown top level
    /// operator: $not`.
    #[test]
    fn pull_refuses_a_not_at_the_top_of_the_operand() {
        for operand in
            [doc! { "$not": { "$gt": 1 } }, doc! { "$not": { "score": 8 } }, doc! { "$not": 5 }]
        {
            let message = parse(&doc! { "$pull": { "r": operand.clone() } })
                .expect_err(&format!("{operand} must not parse"))
                .to_string();
            assert!(message.contains("unknown top level operator: $not"), "{operand}: {message}");
        }
    }

    #[test]
    fn pull_leaves_a_missing_field_alone_and_refuses_a_non_array_in_both_forms() {
        for operand in [bson::Bson::Document(doc! { "$gte": 1 }), bson::Bson::Int32(5)] {
            assert_eq!(
                applied(doc! { "$pull": { "v": operand.clone() } }, doc! { "b": 1 }),
                doc! { "b": 1 },
                "a missing field is a no-op"
            );
            for stored in [bson::Bson::Int32(5), bson::Bson::String("x".into()), bson::Bson::Null] {
                let message = apply_err(
                    doc! { "$pull": { "v": operand.clone() } },
                    doc! { "v": stored.clone() },
                );
                assert_eq!(
                    message, "invalid update: cannot apply $pull to non-array field \"v\"",
                    "{operand} on {stored}"
                );
            }
        }
        let message = apply_err(doc! { "$pullAll": { "v": [1] } }, doc! { "v": 5 });
        assert_eq!(message, "invalid update: cannot apply $pullAll to non-array field \"v\"");
    }

    #[test]
    fn pull_condition_works_through_a_positional_path_and_conflicts_like_pull() {
        let out = applied_with(
            doc! { "$pull": { "items.$[line].tags": { "$in": ["x", "y"] } } },
            vec![doc! { "line.k": 1 }],
            doc! { "items": [{ "k": 1, "tags": ["x", "z"] }, { "k": 2, "tags": ["x"] }] },
        );
        assert_eq!(out, doc! { "items": [{ "k": 1, "tags": ["z"] }, { "k": 2, "tags": ["x"] }] });
        let message = conflict_err(doc! { "$push": { "t": "x" }, "$pull": { "t": { "$gt": 1 } } });
        assert!(message.contains("$pull"), "{message}");
    }

    #[test]
    fn pull_all_still_compares_operator_documents_as_plain_documents() {
        let out = applied(
            doc! { "$pullAll": { "v": [{ "$gte": 6 }] } },
            doc! { "v": [7, { "$gte": 6 }, 1] },
        );
        assert_eq!(out, doc! { "v": [7, 1] });
    }
}

#[cfg(test)]
mod decimal128 {
    use super::*;
    use bson::doc;

    fn dec(text: &str) -> Bson {
        Bson::Decimal128(text.parse().unwrap())
    }

    /// `doc` after `update`, which must parse and apply.
    fn after(update: Document, mut doc: Document) -> Document {
        let parsed = parse(&update).unwrap_or_else(|e| panic!("refused {update}: {e}"));
        apply(&parsed, &mut doc, 0).unwrap_or_else(|e| panic!("{update} failed: {e}"));
        doc
    }

    #[test]
    fn min_and_max_compare_a_decimal128_by_its_exact_value() {
        // `$set` takes any value, as ever.
        let d = after(doc! { "$set": { "amount": dec("9.99") } }, doc! { "_id": 1 });
        assert_eq!(d.get("amount"), Some(&dec("9.99")));

        // A stored decimal against a number operand (design 2.2: `$max: {v: 5}`
        // on `Decimal128("1.5")` sets 5; it used to leave it, ranked equal).
        let v = |d: Document| d.get("v").cloned().unwrap();
        assert_eq!(v(after(doc! { "$max": { "v": 5 } }, doc! { "v": dec("1.5") })), Bson::Int32(5));
        assert_eq!(v(after(doc! { "$min": { "v": 5 } }, doc! { "v": dec("1.5") })), dec("1.5"));
        assert_eq!(v(after(doc! { "$min": { "v": 1 } }, doc! { "v": dec("1.5") })), Bson::Int32(1));
        assert_eq!(v(after(doc! { "$max": { "v": 1 } }, doc! { "v": dec("1.5") })), dec("1.5"));

        // A decimal operand against a stored number, both ways, and an equal
        // value in another type leaves the stored one as it is.
        assert_eq!(v(after(doc! { "$max": { "v": dec("2.5") } }, doc! { "v": 2 })), dec("2.5"));
        assert_eq!(v(after(doc! { "$min": { "v": dec("2.5") } }, doc! { "v": 2 })), Bson::Int32(2));
        assert_eq!(v(after(doc! { "$min": { "v": dec("1.99") } }, doc! { "v": 2 })), dec("1.99"));
        assert_eq!(
            v(after(doc! { "$max": { "v": dec("2.00") } }, doc! { "v": 2 })),
            Bson::Int32(2)
        );
        assert_eq!(
            v(after(doc! { "$min": { "v": dec("2.00") } }, doc! { "v": 2.0 })),
            Bson::Double(2.0)
        );
        // 0.1 the decimal is below 0.1 the double, whose exact value is above a tenth.
        assert_eq!(v(after(doc! { "$min": { "v": dec("0.1") } }, doc! { "v": 0.1 })), dec("0.1"));
        assert_eq!(
            v(after(doc! { "$max": { "v": dec("0.1") } }, doc! { "v": 0.1 })),
            Bson::Double(0.1)
        );
        // Past every double, and a NaN below every number.
        assert_eq!(
            v(after(doc! { "$max": { "v": dec("1E+400") } }, doc! { "v": f64::MAX })),
            dec("1E+400")
        );
        assert_eq!(v(after(doc! { "$min": { "v": dec("NaN") } }, doc! { "v": -1 })), dec("NaN"));
        // Nested in a document operand, compared field by field.
        assert_eq!(
            v(after(doc! { "$max": { "v": { "n": dec("1.5") } } }, doc! { "v": { "n": 1 } })),
            Bson::Document(doc! { "n": dec("1.5") })
        );
        assert_eq!(
            v(after(doc! { "$max": { "v": { "n": dec("0.5") } } }, doc! { "v": { "n": 1 } })),
            Bson::Document(doc! { "n": 1 })
        );
    }

    #[test]
    fn pull_and_pull_all_remove_by_exact_value() {
        // Design 2.2: `$pull: {t: 5}` on `[Decimal128("1"), 2]` keeps the decimal;
        // it used to remove it, ranked equal to 5.
        let t = |d: Document| d.get_array("t").unwrap().clone();
        assert_eq!(
            t(after(doc! { "$pull": { "t": 5 } }, doc! { "t": [dec("1"), 2] })),
            vec![dec("1"), Bson::Int32(2)]
        );
        // A decimal operand removes every element equal to its value, in any
        // type and spelling, and nothing else: it used to be refused, and before
        // that it emptied the array of its numbers.
        let stored =
            || doc! { "t": [1, 1.0, dec("1.00"), 2, dec("0.1"), 0.1, "1", [1], { "n": 1 }] };
        assert_eq!(
            t(after(doc! { "$pull": { "t": dec("1") } }, stored())),
            vec![
                Bson::Int32(2),
                dec("0.1"),
                Bson::Double(0.1),
                Bson::String("1".into()),
                Bson::Array(vec![Bson::Int32(1)]),
                Bson::Document(doc! { "n": 1 }),
            ]
        );
        assert_eq!(t(after(doc! { "$pull": { "t": dec("0.10") } }, stored())).len(), 8);
        assert!(!t(after(doc! { "$pull": { "t": dec("0.10") } }, stored())).contains(&dec("0.1")));
        assert_eq!(t(after(doc! { "$pull": { "t": 0.1 } }, stored())).len(), 8);
        assert!(t(after(doc! { "$pull": { "t": 0.1 } }, stored())).contains(&dec("0.1")));
        // Inside a document or array operand, compared by contents.
        assert_eq!(t(after(doc! { "$pull": { "t": { "n": dec("1.0") } } }, stored())).len(), 8);
        assert_eq!(t(after(doc! { "$pull": { "t": [dec("1E0")] } }, stored())).len(), 8);

        assert_eq!(
            t(after(doc! { "$pullAll": { "t": [dec("2.0"), dec("0.1")] } }, stored())),
            vec![
                Bson::Int32(1),
                Bson::Double(1.0),
                dec("1.00"),
                Bson::Double(0.1),
                Bson::String("1".into()),
                Bson::Array(vec![Bson::Int32(1)]),
                Bson::Document(doc! { "n": 1 }),
            ]
        );
        // A value equal to nothing stored removes nothing.
        assert_eq!(t(after(doc! { "$pullAll": { "t": [dec("3"), dec("1.000000000000000000000000000000001")] } }, stored())).len(), 9);
    }

    #[test]
    fn add_to_set_identifies_members_as_group_does_against_stored_elements() {
        // A stored `Decimal128` is a member only of its own value: the 5 is
        // added beside a stored `Decimal128("1")` (ADR-186).
        let mut d = doc! { "_id": 1, "t": [dec("1")] };
        let add = parse(&doc! { "$addToSet": { "t": 5 } }).unwrap();
        apply(&add, &mut d, 0).unwrap();
        assert_eq!(d.get_array("t").unwrap(), &vec![dec("1"), Bson::Int32(5)]);
        // One number in another width is still the same member.
        let mut d = doc! { "_id": 1, "t": [1] };
        let add = parse(&doc! { "$addToSet": { "t": 1.0 } }).unwrap();
        apply(&add, &mut d, 0).unwrap();
        assert_eq!(d.get_array("t").unwrap(), &vec![Bson::Int32(1)]);
        // Members of one `$each` are de-duplicated against each other too, and
        // the first of each kind stays: the integer 2, not the double.
        let mut d = doc! { "_id": 1, "t": [] };
        let add = parse(&doc! { "$addToSet": { "t": { "$each": [f64::NAN, f64::NAN, 2, 2.0] } } })
            .unwrap();
        apply(&add, &mut d, 0).unwrap();
        let t = d.get_array("t").unwrap();
        assert_eq!(t.len(), 2, "{t:?}");
        assert!(matches!(t[0], Bson::Double(n) if n.is_nan()), "{t:?}");
        assert_eq!(t[1], Bson::Int32(2), "{t:?}");
        // Duplicates already stored are never rewritten.
        let mut d = doc! { "_id": 1, "t": [1, 1.0] };
        let add = parse(&doc! { "$addToSet": { "t": 2 } }).unwrap();
        apply(&add, &mut d, 0).unwrap();
        assert_eq!(
            d.get_array("t").unwrap(),
            &vec![Bson::Int32(1), Bson::Double(1.0), Bson::Int32(2)]
        );
    }

    #[test]
    fn add_to_set_takes_a_decimal128_operand_and_identifies_it_by_its_value() {
        let add = |update: Document, stored: Vec<Bson>| {
            let mut d = doc! { "_id": 1, "t": stored };
            let parsed = parse(&update).unwrap_or_else(|e| panic!("refused {update}: {e}"));
            apply(&parsed, &mut d, 0).unwrap();
            d.get_array("t").unwrap().clone()
        };
        let one = || doc! { "$addToSet": { "t": dec("1") } };
        // An equal number is the same member, whichever is stored.
        assert_eq!(add(one(), vec![Bson::Int32(1)]), vec![Bson::Int32(1)]);
        assert_eq!(add(one(), vec![Bson::Double(1.0)]), vec![Bson::Double(1.0)]);
        // So is an equal decimal, whatever its spelling.
        assert_eq!(add(one(), vec![dec("1")]), vec![dec("1")]);
        assert_eq!(add(one(), vec![dec("1.0")]), vec![dec("1.0")]);
        // A different value is a new member, and 0.1 the decimal is not 0.1 the double.
        assert_eq!(add(one(), vec![Bson::Int32(2)]), vec![Bson::Int32(2), dec("1")]);
        let tenth = || doc! { "$addToSet": { "t": dec("0.1") } };
        assert_eq!(add(tenth(), vec![Bson::Double(0.1)]), vec![Bson::Double(0.1), dec("0.1")]);
        // Inside `$each`, and in a document or array operand.
        let each = doc! { "$addToSet": { "t": { "$each": [dec("1"), dec("1.0"), 1, 2] } } };
        assert_eq!(add(each, vec![]), vec![dec("1"), Bson::Int32(2)]);
        let nested = doc! { "$addToSet": { "t": { "n": dec("1") } } };
        assert_eq!(add(nested, vec![]), vec![Bson::Document(doc! { "n": dec("1") })]);
        let array = doc! { "$addToSet": { "t": [dec("1")] } };
        assert_eq!(add(array, vec![]), vec![Bson::Array(vec![dec("1")])]);
    }

    #[test]
    fn push_sort_places_a_decimal128_by_its_value() {
        // Whole elements, and documents sorted by a field: either way a decimal
        // element takes its place among the numbers. It used to refuse the
        // update.
        let d = doc! { "_id": 1, "xs": [3, dec("2.5")], "ds": [{ "n": 3 }, { "n": dec("2.5") }] };
        let whole = doc! { "$push": { "xs": { "$each": [dec("0.1"), 0.1, 2], "$sort": 1 } } };
        assert_eq!(
            after(whole, d.clone()).get_array("xs").unwrap(),
            &vec![dec("0.1"), Bson::Double(0.1), Bson::Int32(2), dec("2.5"), Bson::Int32(3)]
        );
        let descending = doc! { "$push": { "xs": { "$each": [dec("3.5")], "$sort": -1 } } };
        assert_eq!(
            after(descending, d.clone()).get_array("xs").unwrap(),
            &vec![dec("3.5"), Bson::Int32(3), dec("2.5")]
        );
        let by_field = doc! { "$push": { "ds": { "$each": [{ "n": 2 }, { "n": dec("2.75") }], "$sort": { "n": 1 } } } };
        let ns: Vec<Bson> = after(by_field, d)
            .get_array("ds")
            .unwrap()
            .iter()
            .map(|e| e.as_document().unwrap().get("n").unwrap().clone())
            .collect();
        assert_eq!(ns, vec![Bson::Int32(2), dec("2.5"), dec("2.75"), Bson::Int32(3)]);
    }

    /// `$push`'s `$position`, `$slice` and `$sort` take a decimal of whole
    /// value as they take the double of it. They used to refuse it.
    #[test]
    fn push_modifiers_read_a_decimal_as_the_double_of_its_value() {
        let stored = || doc! { "_id": 1, "xs": [3, 1, 2] };
        for (decimal, double) in [
            (
                doc! { "$push": { "xs": { "$each": [9], "$position": dec("1") } } },
                doc! { "$push": { "xs": { "$each": [9], "$position": 1.0 } } },
            ),
            (
                doc! { "$push": { "xs": { "$each": [9], "$slice": dec("-2.00") } } },
                doc! { "$push": { "xs": { "$each": [9], "$slice": -2.0 } } },
            ),
            (
                doc! { "$push": { "xs": { "$each": [0], "$sort": dec("1") } } },
                doc! { "$push": { "xs": { "$each": [0], "$sort": 1.0 } } },
            ),
            (
                doc! { "$push": { "xs": { "$each": [0], "$sort": dec("-1.0") } } },
                doc! { "$push": { "xs": { "$each": [0], "$sort": -1.0 } } },
            ),
            // Past 2^53, where a double is refused, a decimal is an exact
            // integer, as an `Int64` is.
            (
                doc! { "$push": { "xs": { "$each": [9], "$position": dec("9007199254740993") } } },
                doc! { "$push": { "xs": { "$each": [9], "$position": 9_007_199_254_740_993_i64 } } },
            ),
        ] {
            assert_eq!(after(decimal.clone(), stored()), after(double, stored()), "{decimal}");
        }
        for bad in [
            doc! { "$push": { "xs": { "$each": [9], "$position": dec("1.5") } } },
            doc! { "$push": { "xs": { "$each": [9], "$slice": dec("NaN") } } },
            doc! { "$push": { "xs": { "$each": [9], "$sort": dec("2") } } },
        ] {
            assert!(parse(&bad).is_err(), "{bad}");
        }
    }
}
