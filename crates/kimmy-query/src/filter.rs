//! Filter parsing and evaluation.
//!
//! A filter document is parsed into an AST once and then evaluated, rather than
//! being walked as BSON on every document. The AST is also what the index
//! planner reads to find usable predicates, so parsing is not just an
//! optimisation — it is the shared representation.

use bson::{Bson, Document};
use kimmy_core::matching::{self, Listed, any_element};
use kimmy_core::path::Walk;
use kimmy_core::{Error, Result, deadline};
use std::cell::{Cell, RefCell};
use std::cmp::Ordering;
use std::collections::HashMap;

use crate::budget::{heap_block, in_hand_heap, kept_doc_heap, kept_heap, with_margin};
use crate::expr::{self, Expr, all_of, any_of};
use crate::path;
use kimmy_core::json_schema::Schema;

pub use kimmy_core::regex::{
    REGEX_CACHE_LIMIT_BYTES, REGEX_CONDITIONS_LIMIT, REGEX_PATTERN_LIMIT_BYTES,
    REGEX_TOTAL_LIMIT_BYTES, RegexBudget, RegexPattern, SearchScope, check_regex_options,
    regex_compilations,
};
pub use kimmy_core::type_names::{TYPE_NAMES, type_name_of};

/// A parsed filter.
#[derive(Clone, Debug, PartialEq)]
pub enum Filter {
    /// Matches everything. The parse of `{}`.
    AlwaysTrue,
    And(Branches),
    Or(Branches),
    Nor(Vec<Filter>),
    /// All conditions on one field path must hold.
    Field {
        path: String,
        conditions: Vec<Condition>,
    },
    /// `{$expr: <expression>}` — an aggregation expression evaluated against
    /// the whole document, matching when the result is truthy.
    ///
    /// This is the one clause that can compare two fields of the same
    /// document, and it borrows the expression language wholesale rather than
    /// growing a field-reference syntax of its own (ADR-106). The planner
    /// never reads it: an expression names no field it could put bounds on.
    Expr(Box<Expr>),
    /// `{$jsonSchema: <schema>}` — matches the documents the schema accepts.
    ///
    /// Like `$expr` it is a clause on the whole document, and the planner
    /// never reads it: a schema names no key range an index could answer.
    JsonSchema(Schema),
    /// `{$sampleRate: <rate>}` — matches a document when a draw from `[0, 1)` is below the
    /// rate, so about that share of the documents it is tried on, a different share each time.
    ///
    /// A clause on the whole document at the top level of a filter only (not in an
    /// `$elemMatch`, under a field or in an `arrayFilters` entry), as in the reference. The
    /// planner never reads it. The draw is [`expr::random_draw`], the source `$rand` reads.
    SampleRate(f64),
}

impl Filter {
    /// Whether this filter matches every document unconditionally: `{}` or an
    /// `$and` whose branches are all unfiltered.
    pub fn is_unfiltered(&self) -> bool {
        match self {
            Filter::AlwaysTrue => true,
            Filter::And(branches) => branches.iter().all(Filter::is_unfiltered),
            _ => false,
        }
    }

    /// Whether matching draws a random number anywhere in the filter: a `$sampleRate`, or an
    /// `$expr` holding `$rand`. Such a filter is not a function of the document, so what it
    /// decides for one document may not be reused for another (a `$lookup` sub-pipeline's
    /// leading `$match` is applied once to the foreign documents when it is not).
    pub fn draws_random(&self) -> bool {
        match self {
            Filter::SampleRate(_) => true,
            Filter::AlwaysTrue | Filter::JsonSchema(_) => false,
            Filter::And(branches) | Filter::Or(branches) => {
                branches.iter().any(Filter::draws_random)
            }
            Filter::Nor(branches) => branches.iter().any(Filter::draws_random),
            Filter::Field { conditions, .. } => conditions.iter().any(condition_draws_random),
            Filter::Expr(e) => e.draws_random(),
        }
    }

    /// Whether every document reference in this filter reads only `_id` (or
    /// constants). Used by change-stream and webhook filtering so delete events
    /// (which carry only `documentKey` and no pre-image) are filtered when the
    /// predicate depends only on `_id`, and passed through otherwise.
    pub fn reads_only_id(&self) -> bool {
        match self {
            Filter::AlwaysTrue => true,
            Filter::And(branches) | Filter::Or(branches) => {
                branches.iter().all(Filter::reads_only_id)
            }
            Filter::Nor(branches) => branches.iter().all(Filter::reads_only_id),
            Filter::Field { path, conditions } => {
                (path == "_id" || path.starts_with("_id."))
                    && conditions.iter().all(condition_reads_only_id)
            }
            Filter::Expr(e) => e.reads_only_id(),
            Filter::JsonSchema(_) | Filter::SampleRate(_) => false,
        }
    }

    /// The memory that the filter takes for as long as it is kept, in bytes: the values in it, which
    /// are a multiple of their text, and the patterns with what they keep once they have searched.
    /// It is an estimate, worked out as [`crate::budget::held_bytes`] is, and
    /// `tests/kept_filter_memory.rs` holds it to what filters take.
    pub fn held_bytes(&self) -> usize {
        with_margin(std::mem::size_of::<Filter>() + self.heap_bytes())
    }

    /// What it holds beside its own place.
    fn heap_bytes(&self) -> usize {
        use std::mem::size_of;
        let nested = |of: &[Filter]| of.iter().map(Filter::heap_bytes).sum::<usize>();
        match self {
            Filter::AlwaysTrue | Filter::SampleRate(_) => 0,
            Filter::And(branches) | Filter::Or(branches) => {
                heap_block(branches.items.capacity() * size_of::<Filter>())
                    + heap_block(branches.written.capacity() * size_of::<usize>())
                    + nested(&branches.items)
            }
            Filter::Nor(branches) => {
                heap_block(branches.capacity() * size_of::<Filter>()) + nested(branches)
            }
            Filter::Field { path, conditions } => {
                heap_block(path.capacity())
                    + heap_block(conditions.capacity() * size_of::<Condition>())
                    + conditions.iter().map(condition_heap).sum::<usize>()
            }
            Filter::Expr(e) => heap_block(size_of::<Expr>()) + e.heap_bytes(),
            // The document, and the copies of values that the parsed form has.
            Filter::JsonSchema(schema) => {
                schema.held_bytes() + 2 * kept_doc_heap(schema.document())
            }
        }
    }

    /// Verify that this filter AST (including any embedded `$expr` trees) stays
    /// within `max_depth` nesting levels and `max_nodes` total AST nodes.
    pub fn check_complexity(&self, max_depth: usize, max_nodes: usize) -> Result<()> {
        let mut nodes = 0usize;
        self.check_complexity_in(max_depth, max_nodes, 1, &mut nodes)
    }

    fn check_complexity_in(
        &self,
        max_depth: usize,
        max_nodes: usize,
        depth: usize,
        nodes: &mut usize,
    ) -> Result<()> {
        if depth > max_depth {
            return Err(Error::InvalidQuery(format!(
                "filter exceeds maximum nesting depth of {max_depth}"
            )));
        }
        *nodes = nodes.saturating_add(1);
        if *nodes > max_nodes {
            return Err(Error::InvalidQuery(format!(
                "filter exceeds maximum complexity of {max_nodes} nodes"
            )));
        }
        let next = depth + 1;
        match self {
            Filter::AlwaysTrue | Filter::JsonSchema(_) | Filter::SampleRate(_) => Ok(()),
            Filter::And(branches) | Filter::Or(branches) => {
                for branch in branches {
                    branch.check_complexity_in(max_depth, max_nodes, next, nodes)?;
                }
                Ok(())
            }
            Filter::Nor(branches) => {
                for branch in branches {
                    branch.check_complexity_in(max_depth, max_nodes, next, nodes)?;
                }
                Ok(())
            }
            Filter::Field { conditions, .. } => {
                for cond in conditions {
                    check_condition_complexity(cond, max_depth, max_nodes, next, nodes)?;
                }
                Ok(())
            }
            Filter::Expr(e) => e.check_complexity(max_depth, max_nodes, next, nodes),
        }
    }
}

/// No more than [`Filter::held_bytes`] of the filter that `doc` parses into, without parsing it:
/// the values that the filter keeps as they are written, those of a comparison, an equality and a
/// list, also inside `$and`, `$or` and `$nor`. All else counts for nothing, because of some the
/// filter keeps nothing: `$bitsAllSet` with a list of positions is a number, `$exists` a boolean.
pub fn held_at_least(doc: &Document) -> usize {
    with_margin(std::mem::size_of::<Filter>() + values_at_least(doc))
}

/// [`held_at_least`] of the values alone.
fn values_at_least(doc: &Document) -> usize {
    let listed = |items: &[Bson]| {
        // A member that is a pattern is kept compiled, and counts for nothing here.
        let values = items.iter().filter(|item| !is_regex_shaped(item));
        values.map(|v| std::mem::size_of::<Bson>() + in_hand_heap(v)).sum::<usize>()
    };
    let of_field = |value: &Bson| match value {
        Bson::RegularExpression(_) => 0,
        Bson::Document(of) if of.keys().next().is_some_and(|k| k.starts_with('$')) => of
            .iter()
            .map(|(op, arg)| match (op.as_str(), arg) {
                ("$eq" | "$ne" | "$gt" | "$gte" | "$lt" | "$lte", v) => in_hand_heap(v),
                ("$in" | "$nin", Bson::Array(items)) => listed(items),
                // An `$all` of `$elemMatch` members is not a list of values.
                ("$all", Bson::Array(items)) if !items.iter().any(is_elem_match_member) => {
                    listed(items)
                }
                _ => 0,
            })
            .sum(),
        v => in_hand_heap(v),
    };
    doc.iter()
        .map(|(key, value)| match (key.as_str(), value) {
            ("$and" | "$or" | "$nor", Bson::Array(branches)) => {
                branches.iter().filter_map(Bson::as_document).map(values_at_least).sum()
            }
            (key, _) if key.starts_with('$') => 0,
            (_, value) => of_field(value),
        })
        .sum()
}

/// [`Filter::heap_bytes`] of a condition.
fn condition_heap(condition: &Condition) -> usize {
    use std::mem::size_of;
    let listed = |of: &Listed| {
        heap_block(of.slot_bytes())
            + heap_block(of.order_bytes())
            + of.iter().map(kept_heap).sum::<usize>()
    };
    let members = |of: &Members| {
        listed(&of.values)
            + heap_block(of.patterns.capacity() * size_of::<RegexPattern>())
            + of.patterns.iter().map(|pattern| pattern.held_bytes()).sum::<usize>()
    };
    let boxed = |of: &Condition| heap_block(size_of::<Condition>()) + condition_heap(of);
    match condition {
        Condition::AlwaysTrue
        | Condition::Exists(_)
        | Condition::Size(_)
        | Condition::Mod { .. }
        | Condition::Bits { .. } => 0,
        Condition::Both(a, b) => boxed(a) + boxed(b),
        Condition::Eq(v)
        | Condition::Ne(v)
        | Condition::Gt(v)
        | Condition::Gte(v)
        | Condition::Lt(v)
        | Condition::Lte(v) => kept_heap(v),
        Condition::In(list) | Condition::Nin(list) | Condition::All(list) => listed(list),
        Condition::InPatterns(of) | Condition::AllPatterns(of) => members(of),
        Condition::Type(names) => {
            heap_block(names.capacity() * size_of::<String>())
                + names.iter().map(|name| heap_block(name.capacity())).sum::<usize>()
        }
        Condition::Regex(pattern) => pattern.held_bytes(),
        Condition::ElemMatch(inner) => heap_block(size_of::<Filter>()) + inner.heap_bytes(),
        Condition::Not(inner) => boxed(inner),
    }
}

fn condition_reads_only_id(condition: &Condition) -> bool {
    match condition {
        // `$elemMatch` may contain an `$expr` referencing fields other than `_id`.
        Condition::ElemMatch(inner) => !filter_has_expr(inner),
        Condition::Not(inner) => condition_reads_only_id(inner),
        Condition::Both(a, b) => condition_reads_only_id(a) && condition_reads_only_id(b),
        Condition::AlwaysTrue
        | Condition::Eq(_)
        | Condition::Ne(_)
        | Condition::Gt(_)
        | Condition::Gte(_)
        | Condition::Lt(_)
        | Condition::Lte(_)
        | Condition::In(_)
        | Condition::Nin(_)
        | Condition::InPatterns(_)
        | Condition::Exists(_)
        | Condition::Type(_)
        | Condition::Regex(_)
        | Condition::All(_)
        | Condition::AllPatterns(_)
        | Condition::Size(_)
        | Condition::Mod { .. }
        | Condition::Bits { .. } => true,
    }
}

fn check_condition_complexity(
    condition: &Condition,
    max_depth: usize,
    max_nodes: usize,
    depth: usize,
    nodes: &mut usize,
) -> Result<()> {
    if depth > max_depth {
        return Err(Error::InvalidQuery(format!(
            "filter exceeds maximum nesting depth of {max_depth}"
        )));
    }
    *nodes = nodes.saturating_add(1);
    if *nodes > max_nodes {
        return Err(Error::InvalidQuery(format!(
            "filter exceeds maximum complexity of {max_nodes} nodes"
        )));
    }
    match condition {
        Condition::ElemMatch(inner) => {
            inner.check_complexity_in(max_depth, max_nodes, depth + 1, nodes)
        }
        Condition::Not(inner) => {
            check_condition_complexity(inner, max_depth, max_nodes, depth + 1, nodes)
        }
        Condition::Both(a, b) => {
            check_condition_complexity(a, max_depth, max_nodes, depth + 1, nodes)?;
            check_condition_complexity(b, max_depth, max_nodes, depth + 1, nodes)
        }
        Condition::AlwaysTrue
        | Condition::Eq(_)
        | Condition::Ne(_)
        | Condition::Gt(_)
        | Condition::Gte(_)
        | Condition::Lt(_)
        | Condition::Lte(_)
        | Condition::In(_)
        | Condition::Nin(_)
        | Condition::InPatterns(_)
        | Condition::Exists(_)
        | Condition::Type(_)
        | Condition::Regex(_)
        | Condition::All(_)
        | Condition::AllPatterns(_)
        | Condition::Size(_)
        | Condition::Mod { .. }
        | Condition::Bits { .. } => Ok(()),
    }
}

fn condition_draws_random(condition: &Condition) -> bool {
    match condition {
        Condition::ElemMatch(inner) => inner.draws_random(),
        Condition::Not(inner) => condition_draws_random(inner),
        Condition::Both(a, b) => condition_draws_random(a) || condition_draws_random(b),
        // Written out, so that a condition that holds a filter or an expression must say here
        // whether it draws.
        Condition::AlwaysTrue
        | Condition::Eq(_)
        | Condition::Ne(_)
        | Condition::Gt(_)
        | Condition::Gte(_)
        | Condition::Lt(_)
        | Condition::Lte(_)
        | Condition::In(_)
        | Condition::Nin(_)
        | Condition::InPatterns(_)
        | Condition::Exists(_)
        | Condition::Type(_)
        | Condition::Regex(_)
        | Condition::All(_)
        | Condition::AllPatterns(_)
        | Condition::Size(_)
        | Condition::Mod { .. }
        | Condition::Bits { .. } => false,
    }
}

/// The clauses of an `$and` or `$or`, in the order they are evaluated, and
/// where each was written.
///
/// The parser puts the clauses that hold no `$expr` first (ADR-206). The
/// written place is kept for the one reader that depends on it, the position
/// of the positional `$` ([`matches_at`]). Two lists are equal when they hold
/// the same clauses in the same evaluation order.
#[derive(Clone, Debug)]
pub struct Branches {
    items: Vec<Filter>,
    /// `written[i]` is the place `items[i]` had in the written list.
    written: Vec<usize>,
}

impl Branches {
    /// `clauses`, written in this order, with those that hold no `$expr` first.
    fn cheap_first(clauses: Vec<Filter>) -> Self {
        let mut order: Vec<usize> = (0..clauses.len()).collect();
        order.sort_by_key(|&i| filter_has_expr(&clauses[i]));
        let mut slots: Vec<Option<Filter>> = clauses.into_iter().map(Some).collect();
        let items = order.iter().map(|&i| slots[i].take().expect("each place once")).collect();
        Branches { items, written: order }
    }

    /// The clauses in the order they were written.
    fn in_written_order(&self) -> impl Iterator<Item = &Filter> {
        let mut by_place: Vec<usize> = (0..self.items.len()).collect();
        by_place.sort_by_key(|&i| self.written[i]);
        by_place.into_iter().map(|i| &self.items[i])
    }
}

impl From<Vec<Filter>> for Branches {
    /// Clauses already in the order to evaluate them, taken as written.
    fn from(items: Vec<Filter>) -> Self {
        let written = (0..items.len()).collect();
        Branches { items, written }
    }
}

impl PartialEq for Branches {
    fn eq(&self, other: &Self) -> bool {
        self.items == other.items
    }
}

impl std::ops::Deref for Branches {
    type Target = [Filter];
    fn deref(&self) -> &[Filter] {
        &self.items
    }
}

impl<'a> IntoIterator for &'a Branches {
    type Item = &'a Filter;
    type IntoIter = std::slice::Iter<'a, Filter>;
    fn into_iter(self) -> Self::IntoIter {
        self.items.iter()
    }
}

#[derive(Clone, Debug, PartialEq)]
pub enum Condition {
    /// Imposes no constraint. Produced by the `$options` that sits beside a `$regex`, which the
    /// pattern has already read; a `$options` with no `$regex` is refused.
    AlwaysTrue,
    /// Both must hold. Only produced when negating a multi-operator `$not`.
    Both(Box<Condition>, Box<Condition>),
    Eq(Bson),
    Ne(Bson),
    Gt(Bson),
    Gte(Bson),
    Lt(Bson),
    Lte(Bson),
    In(Listed),
    Nin(Listed),
    /// An `$in` that holds at least one regular expression: the field, or an element of it,
    /// equals one of the values or matches one of the patterns. A `$nin` of such a list is
    /// this under `Not`. Never answered from an index: the planner reads only `In`.
    InPatterns(Members),
    Exists(bool),
    Type(Vec<String>),
    /// `$regex`, compiled when the filter was parsed.
    Regex(RegexPattern),
    /// `$all` of values: the `$and` of an equality on the path for each, so each is held by
    /// the field as `$eq` reads it (the field, or an element of it, equals it; a missing field
    /// equals `null`), and the members may be held by different values of the path.
    All(Listed),
    /// An `$all` that holds at least one regular expression: every value is present, as for
    /// [`Condition::All`], and every pattern matches a string the field holds (or an element
    /// of it), each as a clause of its own. Never answered from an index.
    AllPatterns(Members),
    /// At least one array element must match the inner filter.
    ElemMatch(Box<Filter>),
    Size(i64),
    /// `{$mod: [divisor, remainder]}` — the value, truncated to an integer,
    /// leaves `remainder` when divided by `divisor`. Numeric values only.
    Mod {
        divisor: i64,
        remainder: i64,
    },
    /// `$bitsAllSet`, `$bitsAnySet`, `$bitsAllClear` and `$bitsAnyClear`: the
    /// value, read as a 64-bit two's complement integer, tested against a mask.
    /// Whole numbers only; never answered from an index.
    Bits {
        test: BitTest,
        mask: u64,
    },
    Not(Box<Condition>),
}

/// The members of an `$in` or `$all` list, the regular expressions taken apart from the
/// values: a value is compared, a pattern is matched against strings.
#[derive(Clone, Debug, PartialEq)]
pub struct Members {
    pub values: Listed,
    pub patterns: Vec<RegexPattern>,
}

/// Which way a [`Condition::Bits`] reads the bits its mask names.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BitTest {
    /// Every masked bit is 1. Holds for every number when the mask is empty.
    AllSet,
    /// At least one masked bit is 1. Holds for nothing when the mask is empty.
    AnySet,
    /// Every masked bit is 0. Holds for every number when the mask is empty.
    AllClear,
    /// At least one masked bit is 0. Holds for nothing when the mask is empty.
    AnyClear,
}

impl BitTest {
    /// The operator's name as a filter spells it.
    fn name(self) -> &'static str {
        match self {
            BitTest::AllSet => "$bitsAllSet",
            BitTest::AnySet => "$bitsAnySet",
            BitTest::AllClear => "$bitsAllClear",
            BitTest::AnyClear => "$bitsAnyClear",
        }
    }

    /// Whether `value`'s bits satisfy the test against `mask`.
    fn holds(self, value: u64, mask: u64) -> bool {
        match self {
            BitTest::AllSet => value & mask == mask,
            BitTest::AnySet => value & mask != 0,
            BitTest::AllClear => value & mask == 0,
            BitTest::AnyClear => value & mask != mask,
        }
    }
}

// ---------------------------------------------------------------------------
// Parsing
// ---------------------------------------------------------------------------

/// Maximum raw BSON nesting depth for a subscription filter (change stream or webhook).
pub const MAX_SUBSCRIPTION_FILTER_BSON_DEPTH: usize = 32;

/// Maximum AST nesting depth for a subscription filter (including embedded `$expr` trees).
pub const MAX_SUBSCRIPTION_FILTER_DEPTH: usize = 16;

/// Maximum raw BSON nesting depth inside a `$expr` clause of a subscription filter.
/// Checked before parsing so constant folding cannot hide deep nesting.
pub const MAX_SUBSCRIPTION_EXPR_DEPTH: usize = 16;

/// Maximum total AST nodes in a subscription filter (and raw BSON nodes in any `$expr`).
pub const MAX_SUBSCRIPTION_FILTER_NODES: usize = 256;

/// Parse and validate a subscription filter for change streams and webhooks,
/// enforcing depth and complexity bounds upfront on both the filter structure
/// and any embedded `$expr` expressions.
pub fn parse_subscription_filter(doc: &Document) -> Result<Filter> {
    parse_subscription_filter_owned(doc.clone())
}

/// [`parse_subscription_filter`] of a document that nobody needs afterwards ([`parse_owned`]).
pub fn parse_subscription_filter_owned(doc: Document) -> Result<Filter> {
    let mut expr_nodes = 0usize;
    check_raw_filter_bounds(&doc, 1, &mut expr_nodes)?;
    let parsed = parse_owned(doc)?;
    parsed.check_complexity(MAX_SUBSCRIPTION_FILTER_DEPTH, MAX_SUBSCRIPTION_FILTER_NODES)?;
    Ok(parsed)
}

fn check_raw_filter_bounds(doc: &Document, depth: usize, expr_nodes: &mut usize) -> Result<()> {
    if depth > MAX_SUBSCRIPTION_FILTER_BSON_DEPTH {
        return Err(Error::InvalidQuery(format!(
            "filter exceeds maximum nesting depth of {MAX_SUBSCRIPTION_FILTER_BSON_DEPTH}"
        )));
    }
    for (key, value) in doc {
        if key == "$expr" {
            check_raw_expr_bounds(value, 1, expr_nodes)?;
        } else {
            check_raw_bson_value_depth(value, depth + 1, expr_nodes)?;
        }
    }
    Ok(())
}

fn check_raw_bson_value_depth(value: &Bson, depth: usize, expr_nodes: &mut usize) -> Result<()> {
    if depth > MAX_SUBSCRIPTION_FILTER_BSON_DEPTH {
        return Err(Error::InvalidQuery(format!(
            "filter exceeds maximum nesting depth of {MAX_SUBSCRIPTION_FILTER_BSON_DEPTH}"
        )));
    }
    match value {
        Bson::Document(d) => check_raw_filter_bounds(d, depth, expr_nodes),
        Bson::Array(items) => {
            for item in items {
                check_raw_bson_value_depth(item, depth + 1, expr_nodes)?;
            }
            Ok(())
        }
        _ => Ok(()),
    }
}

fn check_raw_expr_bounds(value: &Bson, depth: usize, nodes: &mut usize) -> Result<()> {
    if depth > MAX_SUBSCRIPTION_EXPR_DEPTH {
        return Err(Error::InvalidQuery(format!(
            "$expr exceeds maximum nesting depth of {MAX_SUBSCRIPTION_EXPR_DEPTH}"
        )));
    }
    *nodes = nodes.saturating_add(1);
    if *nodes > MAX_SUBSCRIPTION_FILTER_NODES {
        return Err(Error::InvalidQuery(format!(
            "$expr exceeds maximum complexity of {MAX_SUBSCRIPTION_FILTER_NODES} nodes"
        )));
    }
    match value {
        Bson::Document(d) => {
            for v in d.values() {
                check_raw_expr_bounds(v, depth + 1, nodes)?;
            }
            Ok(())
        }
        Bson::Array(items) => {
            for item in items {
                check_raw_expr_bounds(item, depth + 1, nodes)?;
            }
            Ok(())
        }
        _ => Ok(()),
    }
}

/// Parse a filter document into a [`Filter`].
///
/// Every `$regex` the filter holds is charged to one budget
/// ([`REGEX_CONDITIONS_LIMIT`], [`REGEX_TOTAL_LIMIT_BYTES`]), or to the
/// budget of the enclosing pipeline when one is being parsed.
pub fn parse(doc: &Document) -> Result<Filter> {
    parse_owned(doc.clone())
}

/// [`parse`] of a document that nobody needs afterwards. The filter has its values, and is not a
/// second copy of them: a list of half a million short lists is some hundred megabytes.
pub fn parse_owned(mut doc: Document) -> Result<Filter> {
    parse_scoped(&mut doc, Scope::NONE)
}

/// Which names a parse binds for its `$expr` clauses, and what they mean.
#[derive(Clone, Copy)]
struct Scope<'a> {
    vars: &'a [String],
    /// The one name is an `arrayFilters` element (ADR-209): an expression may not
    /// read the document, and an `$elemMatch` body binds nothing. Otherwise the
    /// names are a `$lookup` sub-pipeline's `let` variables, which an expression
    /// reads beside the document.
    element: bool,
    /// The filter is the body of an `$elemMatch`, or a clause under one: not the top level of
    /// a document's filter, where `$sampleRate` may stand.
    nested: bool,
}

impl Scope<'_> {
    const NONE: Scope<'static> = Scope { vars: &[], element: false, nested: false };
}

/// [`parse`] for a `$match` in a `$lookup` sub-pipeline: the names in `vars` are the
/// `let` variables in scope (this `$lookup`'s and any enclosing one's), which a
/// `$expr` anywhere in the filter, an `$elemMatch` body included, reads as `$$name`
/// beside the document's fields. A bare `"$$name"` string value is still a string
/// here; the pipeline parser refuses it before this runs.
pub fn parse_in_scope(doc: &Document, vars: &[String]) -> Result<Filter> {
    parse_scoped(&mut doc.clone(), Scope { vars, element: false, nested: false })
}

/// [`parse`] for an `arrayFilters` entry (ADR-209): the element is bound to
/// the one name in `vars`, which a `$expr` in the entry reads as `$$name`.
///
/// Only a `$expr` at the entry's own level, or under its `$and`, `$or` and
/// `$nor`, sees the name; a `$elemMatch` body is a filter over the elements
/// of another array, parsed with nothing bound. An expression that reads the
/// document (a field, `$$ROOT`, `$$CURRENT`) is refused there, so that the
/// element has one spelling.
pub fn parse_with_vars(doc: &Document, vars: &[String]) -> Result<Filter> {
    parse_scoped(&mut doc.clone(), Scope { vars, element: true, nested: false })
}

/// The values of `doc` go into the filter, and what is left of it is of no use.
fn parse_scoped(doc: &mut Document, scope: Scope<'_>) -> Result<Filter> {
    let _budget = RegexBudget::open();
    let _clock = expr::RequestClock::open();
    let mut clauses = Vec::new();

    for (key, value) in doc.iter_mut() {
        if let Some(op) = key.strip_prefix('$') {
            clauses.push(parse_logical(op, value, scope)?);
        } else {
            clauses.push(Filter::Field {
                path: key.clone(),
                conditions: parse_conditions(key, value, scope)?,
            });
        }
    }

    Ok(match clauses.len() {
        0 => Filter::AlwaysTrue,
        1 => clauses.pop().expect("length checked"),
        _ => conjunction(clauses),
    })
}

/// `$and` of `clauses`, with the clauses that hold no `$expr` first.
///
/// Every list the matcher evaluates is put in that order when it is built —
/// the clauses of an `$and`, `$or` or `$nor`, a field's conditions — so that
/// evaluation, which stops at the first clause that decides, reaches an
/// expression only when nothing cheaper has answered (ADR-206). The order is
/// decided once here rather than for every document. The order is not what
/// makes the answer independent of the written order: the matcher keeps an
/// expression's error until no clause has decided, whatever came first.
pub fn conjunction(clauses: Vec<Filter>) -> Filter {
    Filter::And(Branches::cheap_first(clauses))
}

/// `items` with those `has_expr` marks moved to the end, keeping each
/// group's order.
fn cheap_first<T>(items: Vec<T>, has_expr: fn(&T) -> bool) -> Vec<T> {
    let (cheap, expensive): (Vec<T>, Vec<T>) = items.into_iter().partition(|i| !has_expr(i));
    cheap.into_iter().chain(expensive).collect()
}

fn parse_logical(op: &str, value: &mut Bson, scope: Scope<'_>) -> Result<Filter> {
    let branches = |value: &mut Bson| -> Result<Vec<Filter>> {
        let Bson::Array(items) = value else {
            return Err(Error::InvalidQuery(format!("${op} requires an array")));
        };
        if items.is_empty() {
            return Err(Error::InvalidQuery(format!("${op} requires a non-empty array")));
        }
        let parsed = items
            .iter_mut()
            .map(|item| match item {
                Bson::Document(d) => parse_scoped(d, scope),
                _ => Err(Error::InvalidQuery(format!("${op} entries must be documents"))),
            })
            .collect::<Result<Vec<_>>>()?;
        Ok(parsed)
    };

    Ok(match op {
        "and" => Filter::And(Branches::cheap_first(branches(value)?)),
        "or" => Filter::Or(Branches::cheap_first(branches(value)?)),
        "nor" => Filter::Nor(cheap_first(branches(value)?, filter_has_expr)),
        // The expression parser reports its own errors — an unknown operator,
        // a wrong arity — in the same error type as the rest of this module,
        // so a caller sees one kind of `400` whichever half of the filter was
        // malformed.
        "expr" => {
            let expr = Expr::parse_with_vars(value, scope.vars)?;
            if scope.element
                && let Some(element) = scope.vars.first()
                && expr.reads_document()
            {
                return Err(Error::InvalidQuery(format!(
                    "an $expr in an arrayFilters entry reads the element as $${element}, as in \
                     $${element}.qty; a field, $$ROOT and $$CURRENT name the document, which \
                     it cannot read"
                )));
            }
            Filter::Expr(Box::new(expr))
        }
        "jsonSchema" => Filter::JsonSchema(Schema::parse(value)?),
        "sampleRate" => {
            if scope.element {
                return Err(Error::InvalidQuery(
                    "Cannot use an expression without a top-level field name in arrayFilters"
                        .into(),
                ));
            }
            if scope.nested {
                return Err(Error::InvalidQuery(
                    "$sampleRate can only be applied to the top-level document".into(),
                ));
            }
            Filter::SampleRate(sample_rate(value)?)
        }
        // `$not` is only meaningful applied to a field's operators; at the top
        // level Mongo rejects it too, and the clearer error is worth it.
        "not" => {
            return Err(Error::InvalidQuery(
                "$not must be applied to a field, e.g. {field: {$not: {$gt: 5}}}".into(),
            ));
        }
        other => {
            return Err(Error::UnsupportedOperator { operator: format!("${other}"), reason: None });
        }
    })
}

/// The rate of `$sampleRate`: a number from 0 to 1, a `Decimal128` as its nearest double.
fn sample_rate(value: &Bson) -> Result<f64> {
    let Some(rate) = crate::accumulators::numeric(value) else {
        return Err(Error::InvalidQuery("argument to $sampleRate must be a numeric type".into()));
    };
    // A NaN is in no range.
    if !(0.0..=1.0).contains(&rate) {
        return Err(Error::InvalidQuery(
            "numeric argument to $sampleRate must be in [0, 1]".into(),
        ));
    }
    Ok(rate)
}

/// Decide whether a field's value is an operator document or a literal.
///
/// `{a: {$gt: 1}}` is a comparison; `{a: {b: 1}}` is equality against a nested
/// document. Mongo's rule is that the *first* key decides, and mixing is an
/// error rather than a silent reinterpretation.
///
/// `path` is the field the conditions apply to, empty for an array element,
/// and only names it in a refusal.
fn parse_conditions(path: &str, value: &mut Bson, scope: Scope<'_>) -> Result<Vec<Condition>> {
    // A regular expression written as a field's value is a pattern the field is
    // matched against, as `$regex` is, with the same refusals (an invalid pattern,
    // a possessive quantifier). `{$eq: /re/}` still compares it as a value.
    if let Bson::RegularExpression(re) = value {
        return Ok(vec![regex_condition(re.pattern.as_str(), re.options.as_str())?]);
    }
    let Bson::Document(doc) = value else {
        return Ok(vec![Condition::Eq(take(value))]);
    };
    parse_document_conditions(path, doc, scope)
}

/// `value`, which leaves a `null` in its place.
fn take(value: &mut Bson) -> Bson {
    std::mem::replace(value, Bson::Null)
}

/// [`parse_conditions`] of a document, which is borrowed: a `$not` and an `$elemMatch` of
/// operators hold one inside the other, and a copy of the inner one at each level is as many
/// copies of the innermost as there are levels, all alive together (ADR-320).
fn parse_document_conditions(
    path: &str,
    doc: &mut Document,
    scope: Scope<'_>,
) -> Result<Vec<Condition>> {
    // `{}` as a value is an equality match against an empty document.
    if !doc.keys().next().is_some_and(|first| first.starts_with('$')) {
        return Ok(vec![Condition::Eq(Bson::Document(std::mem::take(doc)))]);
    }

    if let Some(plain) = doc.keys().find(|k| !k.starts_with('$')) {
        return Err(Error::InvalidQuery(format!(
            "cannot mix operators and plain fields in one condition (found {plain:?})"
        )));
    }

    // `$options` is a modifier on a sibling `$regex`, not an operator of its
    // own: with no `$regex` beside it there is nothing to modify, and it is refused
    // (q7s3b0216, q7s3b.out:6240), where it once matched every document and so
    // selected the whole collection for a multi update or a delete.
    if doc.contains_key("$options") && !doc.contains_key("$regex") {
        return Err(Error::InvalidQuery("$options needs a $regex".into()));
    }
    // It has to be read before the operators are parsed independently.
    let sibling_options = match doc.get("$options") {
        Some(Bson::String(s)) => s.clone(),
        Some(_) => return Err(Error::InvalidQuery("$options requires a string of flags".into())),
        None => String::new(),
    };

    let conditions = doc
        .iter_mut()
        .map(|(key, arg)| parse_condition(path, &key[1..], arg, &sibling_options, scope))
        .collect::<Result<Vec<_>>>()?;
    Ok(cheap_first(conditions, condition_has_expr))
}

/// Parse the body of an `$elemMatch`.
///
/// It has two shapes. `{$elemMatch: {qty: {$gt: 5}}}` matches document elements
/// by field, and is an ordinary filter. `{$elemMatch: {$gt: 5}}` matches
/// *scalar* elements directly — the operators apply to the element itself, not
/// to any field of it — which an ordinary parse would misread as a top-level
/// logical operator and reject.
///
/// `$expr` is on the document side of that split: it reads the element's
/// fields, so `{$elemMatch: {$expr: {$gt: ["$qty", "$min"]}}}` compares two
/// fields of one element. MongoDB refuses `$expr` under `$elemMatch` outright;
/// accepting it here is a strict superset, noted in `docs/deviations.md`.
fn parse_elem_match(doc: &mut Document, scope: Scope<'_>) -> Result<Filter> {
    const DOCUMENT_LEVEL: [&str; 6] =
        ["$and", "$or", "$nor", "$expr", "$jsonSchema", "$sampleRate"];
    let scalar_form = !doc.is_empty()
        && doc.keys().all(|k| k.starts_with('$') && !DOCUMENT_LEVEL.contains(&k.as_str()));

    if scalar_form {
        // The empty path is the marker that these conditions target the
        // element itself; see `matches_scalar_against`.
        return Ok(Filter::Field {
            path: String::new(),
            conditions: parse_document_conditions("", doc, scope)?,
        });
    }
    parse_scoped(doc, Scope { nested: true, ..scope })
}

fn parse_condition(
    path: &str,
    op: &str,
    arg: &mut Bson,
    sibling_options: &str,
    scope: Scope<'_>,
) -> Result<Condition> {
    let array_arg = |arg: &mut Bson| -> Result<Vec<Bson>> {
        match arg {
            Bson::Array(items) => Ok(std::mem::take(items)),
            _ => Err(Error::InvalidQuery(format!("${op} requires an array"))),
        }
    };

    Ok(match op {
        "eq" => Condition::Eq(take(arg)),
        "ne" => {
            not_regex(arg)?;
            Condition::Ne(take(arg))
        }
        "gt" => Condition::Gt(range_operand(path, arg)?),
        "gte" => Condition::Gte(range_operand(path, arg)?),
        "lt" => Condition::Lt(range_operand(path, arg)?),
        "lte" => Condition::Lte(range_operand(path, arg)?),
        "in" => {
            let list = array_arg(arg)?;
            refuse_nested_operators("in", &list)?;
            let (values, patterns) = split_members(list)?;
            if patterns.is_empty() {
                Condition::In(values.into())
            } else {
                Condition::InPatterns(Members { values: values.into(), patterns })
            }
        }
        // The exact complement of `$in`: a field that is missing or null is in it, unless
        // `null` is listed (q7s2r.out r0023 to r0027).
        "nin" => {
            let list = array_arg(arg)?;
            refuse_nested_operators("nin", &list)?;
            let (values, patterns) = split_members(list)?;
            if patterns.is_empty() {
                Condition::Nin(values.into())
            } else {
                Condition::Not(Box::new(Condition::InPatterns(Members {
                    values: values.into(),
                    patterns,
                })))
            }
        }
        "all" => {
            // An `$elemMatch` member can hold a `$all` again, so the list is not copied before it
            // is known to be one of values.
            if let Bson::Array(list) = arg
                && list.iter().any(is_elem_match_member)
            {
                return all_elem_matches(path, list, sibling_options, scope);
            }
            let list = array_arg(arg)?;
            // An empty list matches no document, not every one that holds an array
            // (q7s2r.out r0067): an `$in` of nothing, which is the same condition.
            if list.is_empty() {
                return Ok(Condition::In(Vec::new().into()));
            }
            // `$all` is a list of values to be equal to, never of operators: `{$eq: 1}` there
            // is no condition on the field, and the reference refuses it (q7s3a0021,
            // q7s3a.out:302, code 2, "no $ expressions in $all"), as it refuses an operator
            // among `$elemMatch` members (q7s2r.out r0055).
            if list.iter().any(is_operator_document) {
                return Err(Error::InvalidQuery("no $ expressions in $all".into()));
            }
            let (values, patterns) = split_members(list)?;
            if patterns.is_empty() {
                Condition::All(values.into())
            } else {
                Condition::AllPatterns(Members { values: values.into(), patterns })
            }
        }
        // `$exists` reads its argument the way an expression reads a
        // condition, so `Decimal128("0")` asks for absence as `0` does.
        "exists" => Condition::Exists(expr::truthy(arg)),
        "size" => {
            let length = match arg {
                Bson::Int32(n) => i64::from(*n),
                Bson::Int64(n) => *n,
                Bson::Double(n) if n.fract() == 0.0 => *n as i64,
                // A decimal by its value, as the double of that value is.
                Bson::Decimal128(d) => match kimmy_core::decimal::whole_number(d) {
                    Some(n) => n,
                    None => return Err(Error::InvalidQuery("$size requires an integer".into())),
                },
                _ => return Err(Error::InvalidQuery("$size requires an integer".into())),
            };
            // A length below zero is no length: refused, where it matched nothing
            // (q7s3b0132, q7s3b.out:3802, code 2, "Expected a non-negative number").
            if length < 0 {
                return Err(Error::InvalidQuery(format!(
                    "Failed to parse $size. Expected a non-negative number in: $size: {length}"
                )));
            }
            Condition::Size(length)
        }
        "mod" => parse_mod(arg)?,
        "bitsAllSet" => parse_bits(BitTest::AllSet, arg)?,
        "bitsAnySet" => parse_bits(BitTest::AnySet, arg)?,
        "bitsAllClear" => parse_bits(BitTest::AllClear, arg)?,
        "bitsAnyClear" => parse_bits(BitTest::AnyClear, arg)?,
        "type" => Condition::Type(parse_type_arg(arg)?),
        "regex" => match arg {
            Bson::String(pattern) => regex_condition(pattern, sibling_options)?,
            Bson::RegularExpression(re) => {
                // Flags written on the literal win over a sibling `$options`.
                let options = if re.options.as_str().is_empty() {
                    sibling_options
                } else {
                    re.options.as_str()
                };
                regex_condition(re.pattern.as_str(), options)?
            }
            _ => return Err(Error::InvalidQuery("$regex requires a string or regex".into())),
        },
        // Already folded into the sibling `$regex` above (`parse_conditions` refuses
        // one with no `$regex` beside it). It constrains nothing itself, but its flags
        // are still checked: a flag this database does not implement is refused
        // wherever it is written.
        "options" => {
            check_regex_options(sibling_options)?;
            Condition::AlwaysTrue
        }
        "elemMatch" => match arg {
            Bson::Document(d) => Condition::ElemMatch(Box::new(parse_elem_match(
                // An `arrayFilters` entry's `$elemMatch` body binds nothing.
                d,
                if scope.element { Scope::NONE } else { scope },
            )?)),
            _ => return Err(Error::InvalidQuery("$elemMatch requires a document".into())),
        },
        "not" => match arg {
            Bson::Document(d) => {
                // `$not` takes operators. A document with no operator key would be
                // read as an equality on a whole document, and `{$not: {score: 8}}`
                // would then remove or match nearly everything: refused, with the
                // spellings that say what was meant.
                if !d.keys().any(|k| k.starts_with('$')) {
                    return Err(Error::InvalidQuery(
                        "$not takes operators, e.g. {$not: {$gt: 5}}; to negate an equality \
                         write $ne; for an array of documents (or inside $pull) write {$not: \
                         {$elemMatch: {...}}}; for one embedded document write a dotted path, \
                         e.g. {\"r.score\": {$ne: 8}}"
                            .into(),
                    ));
                }
                // `{$not: {$gt: 1, $lt: 5}}` negates the whole conjunction, so
                // the operators are combined before the negation is applied.
                let combined = parse_document_conditions(path, d, scope)?
                    .into_iter()
                    .reduce(|a, b| Condition::Both(Box::new(a), Box::new(b)))
                    .ok_or_else(|| {
                        Error::InvalidQuery("$not requires at least one operator".into())
                    })?;
                Condition::Not(Box::new(combined))
            }
            Bson::RegularExpression(re) => {
                Condition::Not(Box::new(regex_condition(re.pattern.as_str(), re.options.as_str())?))
            }
            _ => return Err(Error::InvalidQuery("$not requires a document or regex".into())),
        },
        "jsonSchema" => {
            return Err(Error::InvalidQuery(
                "$jsonSchema applies to a whole document, so it stands at the top of a \
                 filter, as in {$jsonSchema: {properties: {age: {bsonType: \"int\"}}}}, \
                 and not under a field; to test a nested document, describe the field in \
                 the schema's properties"
                    .into(),
            ));
        }
        other => {
            return Err(Error::UnsupportedOperator { operator: format!("${other}"), reason: None });
        }
    })
}

/// Whether `value` is a regular expression in one of the shapes a filter
/// can carry: a regex literal, a document whose keys are `$regex` and
/// optionally `$options`, or a document whose only key is
/// `$regularExpression`, which is how one arrives over HTTP.
fn is_regex_shaped(value: &Bson) -> bool {
    match value {
        Bson::RegularExpression(_) => true,
        Bson::Document(d) => {
            (d.contains_key("$regex") && d.keys().all(|k| k == "$regex" || k == "$options"))
                || (d.len() == 1 && d.contains_key("$regularExpression"))
        }
        _ => false,
    }
}

/// The members of an `$in`, `$nin` or `$all` list, the regular expressions among them
/// compiled and taken apart from the values.
///
/// A regular expression is a pattern there: the field, or an element of it, matches it as
/// `$regex` matches, and it also matches a stored regex of the same pattern and flags
/// (q7s2r.out r0006 to r0022). It is one when written as a regex literal, as a document of
/// `$regex` and optionally `$options`, or as the document `$regularExpression`, which are
/// the shapes a client can send it in. A regex inside an array member is not a pattern: the
/// array is a value (r0022).
///
/// What that costs: a stored document shaped exactly `{$regex: ...}` cannot be found through
/// `$in` or `$all`; `$eq` still finds it.
fn split_members(list: Vec<Bson>) -> Result<(Vec<Bson>, Vec<RegexPattern>)> {
    if !list.iter().any(is_regex_shaped) {
        return Ok((list, Vec::new()));
    }
    let mut values = Vec::new();
    let mut patterns = Vec::new();
    for member in list {
        match pattern_member(&member)? {
            Some(pattern) => patterns.push(pattern),
            None => values.push(member),
        }
    }
    Ok((values, patterns))
}

/// The pattern a list member is, or `None` for a member that is a value.
fn pattern_member(member: &Bson) -> Result<Option<RegexPattern>> {
    if !is_regex_shaped(member) {
        return Ok(None);
    }
    match member {
        Bson::RegularExpression(re) => {
            Ok(Some(RegexPattern::new(re.pattern.as_str(), re.options.as_str())?))
        }
        Bson::Document(d) if d.contains_key("$regularExpression") => {
            match d.get("$regularExpression") {
                Some(Bson::Document(inner)) => match (inner.get("pattern"), inner.get("options")) {
                    (Some(Bson::String(pattern)), Some(Bson::String(options))) => {
                        Ok(Some(RegexPattern::new(pattern, options)?))
                    }
                    _ => Err(Error::InvalidQuery(
                        "$regularExpression requires a string pattern and a string options".into(),
                    )),
                },
                _ => Err(Error::InvalidQuery(
                    "$regularExpression requires a document of pattern and options".into(),
                )),
            }
        }
        Bson::Document(d) => {
            let sibling = match d.get("$options") {
                Some(Bson::String(s)) => s.as_str(),
                Some(_) => {
                    return Err(Error::InvalidQuery("$options requires a string of flags".into()));
                }
                None => "",
            };
            match d.get("$regex") {
                Some(Bson::String(pattern)) => Ok(Some(RegexPattern::new(pattern, sibling)?)),
                Some(Bson::RegularExpression(re)) => {
                    // Flags written on the literal win over a sibling `$options`.
                    let options =
                        if re.options.as_str().is_empty() { sibling } else { re.options.as_str() };
                    Ok(Some(RegexPattern::new(re.pattern.as_str(), options)?))
                }
                _ => Err(Error::InvalidQuery("$regex requires a string or regex".into())),
            }
        }
        _ => Ok(None),
    }
}

/// Refuse a regular expression as the operand of `$ne`.
///
/// `$ne` compares values, so `{s: {$ne: /abc/}}` held for every string, the
/// ones the pattern matches included, and over HTTP `{$ne: {$regex: "abc"}}`
/// did the same through a document. `$eq` keeps comparing a regex as a value,
/// as a regex written directly as a field's value does (`docs/deviations.md`).
fn not_regex(operand: &Bson) -> Result<()> {
    if is_regex_shaped(operand) {
        return Err(Error::InvalidQuery(format!(
            "$ne cannot take a regular expression, and {operand} is one: $ne compares values, \
             so it would hold for every string, the ones the pattern matches included; to \
             exclude the strings a pattern matches, write {{\"$not\": {{\"$regex\": \
             \"abc\"}}}}"
        )));
    }
    Ok(())
}

/// Refuse a regular expression as the operand of `$gt`, `$gte`, `$lt` or `$lte`.
///
/// A regex has no order a range could ask about: the reference refuses it (q7s3a0137, a0172, a0207
/// and a0242, q7s3a.out:5527, 7452, 9377, 11302, code 2, "Can't have RegEx as arg to predicate
/// over field 'v'"), where it was compared with the other regular expressions, `MinKey` and
/// `MaxKey` as one group. `$eq` still compares a regex as a value.
fn range_operand(path: &str, operand: &mut Bson) -> Result<Bson> {
    if matches!(operand, Bson::RegularExpression(_)) {
        return Err(Error::InvalidQuery(format!(
            "Can't have RegEx as arg to predicate over field '{path}'."
        )));
    }
    Ok(take(operand))
}

/// Refuse a member of an `$in` or `$nin` list that is a document with a `$`-led key: the
/// reference reads it as an operator nested under `$in` and refuses it, code 2, "cannot nest $
/// under $in" (q7s3f0299, q7s3f.out:5247, with `{$options: "i"}`). The refusal is generalised to
/// any `$`-led key, which is UNRECORDED. A regular expression in one of its shapes is a pattern
/// and is not refused. `$eq` of the whole document is not touched: a stored document with a
/// `$`-led key is still found by `{$eq: <that document>}`.
fn refuse_nested_operators(op: &str, list: &[Bson]) -> Result<()> {
    let nested = |member: &Bson| {
        matches!(member, Bson::Document(d) if d.keys().any(|k| k.starts_with('$')))
            && !is_regex_shaped(member)
    };
    if list.iter().any(nested) {
        return Err(Error::InvalidQuery(format!("cannot nest $ under ${op}")));
    }
    Ok(())
}

/// Whether an `$all` member is an operator document: one whose first key is an operator, and
/// that is not a regular expression in one of its shapes or a document holding an `$elemMatch`
/// (that one is read by [`is_elem_match_member`], and is a value when it has other keys).
fn is_operator_document(member: &Bson) -> bool {
    matches!(member, Bson::Document(d)
        if d.keys().next().is_some_and(|k| k.starts_with('$'))
            && !d.contains_key("$elemMatch")
            && !is_regex_shaped(member))
}

/// Whether an `$all` member is an `$elemMatch`: a document whose only key is `$elemMatch`.
/// Any other document, one with another key beside `$elemMatch` included, is a value.
fn is_elem_match_member(member: &Bson) -> bool {
    matches!(member, Bson::Document(d) if d.len() == 1 && d.contains_key("$elemMatch"))
}

/// An `$all` whose members are `$elemMatch` documents: each is the `$elemMatch` condition on
/// the same path, and the field must satisfy every one, each by an element of its own
/// (q7s2r.out r0049 to r0066).
///
/// The list is all `$elemMatch` or none: a first member that is not one, with one later, is
/// refused as "no $ expressions in $all" (r0055), and a first that is one with a member that is
/// not (a value, a document, a regex) as "$all/$elemMatch has to be consistent" (r0054, r0056,
/// r0063), the reference's own refusals.
fn all_elem_matches(
    path: &str,
    list: &mut [Bson],
    sibling_options: &str,
    scope: Scope<'_>,
) -> Result<Condition> {
    let starts_with_elem_match = list.first().is_some_and(is_elem_match_member);
    if !starts_with_elem_match {
        return Err(Error::InvalidQuery("no $ expressions in $all".into()));
    }
    if !list.iter().all(is_elem_match_member) {
        return Err(Error::InvalidQuery("$all/$elemMatch has to be consistent".into()));
    }
    let mut conditions = Vec::with_capacity(list.len());
    for member in list {
        let body = match member {
            Bson::Document(d) => d.get_mut("$elemMatch"),
            _ => None,
        };
        let Some(body) = body else {
            return Err(Error::InvalidQuery("$elemMatch requires a document".into()));
        };
        conditions.push(parse_condition(path, "elemMatch", body, sibling_options, scope)?);
    }
    Ok(conditions
        .into_iter()
        .reduce(|a, b| Condition::Both(Box::new(a), Box::new(b)))
        .expect("the list is not empty: its first member is an $elemMatch"))
}

/// `{$mod: [divisor, remainder]}`, exactly two numbers.
///
/// A double operand is truncated toward zero, as MongoDB does — `{$mod: [4.5,
/// 0]}` is `{$mod: [4, 0]}` — but one with no integer at all (NaN, infinity,
/// beyond 2^63) is refused rather than guessed at. A zero divisor is refused
/// here rather than matching nothing per document, because a filter that can
/// never match is a mistake the caller wants to hear about.
fn parse_mod(arg: &Bson) -> Result<Condition> {
    let Bson::Array(items) = arg else {
        return Err(Error::InvalidQuery("$mod requires an array of [divisor, remainder]".into()));
    };
    if items.len() != 2 {
        return Err(Error::InvalidQuery(format!(
            "$mod requires exactly two elements, [divisor, remainder], found {}",
            items.len()
        )));
    }
    let divisor = mod_operand(&items[0], "divisor")?;
    let remainder = mod_operand(&items[1], "remainder")?;
    if divisor == 0 {
        return Err(Error::InvalidQuery("$mod divisor cannot be 0".into()));
    }
    Ok(Condition::Mod { divisor, remainder })
}

fn mod_operand(value: &Bson, what: &str) -> Result<i64> {
    match value {
        Bson::Int32(n) => Ok(i64::from(*n)),
        Bson::Int64(n) => Ok(*n),
        Bson::Double(d) => truncate_to_i64(*d).ok_or_else(|| {
            Error::InvalidQuery(format!(
                "$mod {what} must be representable as a 64-bit integer, found {d}"
            ))
        }),
        // Truncated toward zero, as a double is, by its exact value.
        Bson::Decimal128(d) => truncate_decimal(d).ok_or_else(|| {
            Error::InvalidQuery(format!(
                "$mod {what} must be representable as a 64-bit integer, found {d}"
            ))
        }),
        other => Err(Error::InvalidQuery(format!(
            "$mod {what} must be a number, found {}",
            type_name_of(other)
        ))),
    }
}

/// A number that is a whole value in `i64`, of any numeric type: an integer,
/// or a double or decimal with no fraction that fits. `None` for every other
/// value, a NaN, an infinity and a number past 64 bits included.
fn whole_i64(value: &Bson) -> Option<i64> {
    match value {
        Bson::Int32(n) => Some(i64::from(*n)),
        Bson::Int64(n) => Some(*n),
        Bson::Double(d) if d.fract() == 0.0 => truncate_to_i64(*d),
        Bson::Decimal128(d) => kimmy_core::decimal::integer_part(d)
            .filter(|part| part.whole && part.in_range)
            .map(|part| part.value),
        _ => None,
    }
}

/// The argument of `$bitsAllSet`, `$bitsAnySet`, `$bitsAllClear` and
/// `$bitsAnyClear`: a mask, or the positions of the bits it holds.
///
/// A mask is a non-negative whole number that fits in 63 bits (an `Int32`, an
/// `Int64`, or a double or decimal with that value). Positions are an array of
/// whole numbers in `0..=63`, bit 0 the least significant; an empty array is
/// the empty mask, as `0` is. A BinData mask is refused: the bytes would need
/// a byte order and a width this database has not chosen, and a refusal now
/// can be relaxed later where a guess could not. Anything else is refused
/// too, never ignored (a negative mask has no bits that are the caller's to
/// name; a fractional one names none).
fn parse_bits(test: BitTest, arg: &Bson) -> Result<Condition> {
    let op = test.name();
    let mask = match arg {
        Bson::Array(positions) => {
            let mut mask = 0u64;
            for (at, position) in positions.iter().enumerate() {
                match whole_i64(position) {
                    Some(p) if (0..=63).contains(&p) => mask |= 1u64 << p,
                    Some(p) => {
                        return Err(Error::InvalidQuery(format!(
                            "{op} bit positions must be between 0 and 63, found {p} at \
                             position {at}"
                        )));
                    }
                    None => {
                        return Err(Error::InvalidQuery(format!(
                            "{op} bit positions must be whole numbers between 0 and 63, found \
                             {} at position {at}",
                            type_name_of(position)
                        )));
                    }
                }
            }
            mask
        }
        Bson::Binary(_) => {
            return Err(Error::InvalidQuery(format!(
                "{op}: BinData bitmasks are not supported; use an integer mask or an array of \
                 bit positions"
            )));
        }
        number @ (Bson::Int32(_) | Bson::Int64(_) | Bson::Double(_) | Bson::Decimal128(_)) => {
            match whole_i64(number) {
                Some(n) if n >= 0 => n as u64,
                Some(n) => {
                    return Err(Error::InvalidQuery(format!(
                        "{op} requires a non-negative bitmask, found {n}"
                    )));
                }
                None => {
                    return Err(Error::InvalidQuery(format!(
                        "{op} requires a bitmask that is a whole number fitting in 63 bits, \
                         found {number}"
                    )));
                }
            }
        }
        other => {
            return Err(Error::InvalidQuery(format!(
                "{op} requires a non-negative integer bitmask or an array of bit positions, \
                 found {}",
                type_name_of(other)
            )));
        }
    };
    Ok(Condition::Bits { test, mask })
}

/// A decimal truncated toward zero, when that is an `i64`: the double's rule,
/// on the exact value.
fn truncate_decimal(d: &bson::Decimal128) -> Option<i64> {
    kimmy_core::decimal::integer_part(d).filter(|part| part.in_range).map(|part| part.value)
}

/// A double truncated toward zero, when that is an `i64`.
fn truncate_to_i64(d: f64) -> Option<i64> {
    // `as` saturates, so the range is checked first: 2^63 is exactly
    // representable as a double and is one past the largest i64.
    let t = d.trunc();
    (d.is_finite() && (-9_223_372_036_854_775_808.0..9_223_372_036_854_775_808.0).contains(&t))
        .then_some(t as i64)
}

/// What the alias `number` stands for: the four numeric types. It has no
/// numeric code, and no value reports it, so it is expanded when the filter is
/// parsed and the evaluator only ever sees concrete names.
const NUMBER_TYPES: [&str; 4] = ["double", "int", "long", "decimal"];

/// The argument of `$type`: an alias, a code, or an array of them.
///
/// A code is a whole number, of any numeric type: a double or a decimal that is whole is the
/// code it equals, as an integer is (`{$type: 2.0}` is `{$type: 2}`, q7s3f0253 to f0262,
/// q7s3b0123 and b0097); a fractional or non-finite one is no code and is refused.
fn parse_type_arg(arg: &Bson) -> Result<Vec<String>> {
    let one = |value: &Bson| -> Result<Vec<String>> {
        match value {
            Bson::String(s) if s == "number" => {
                Ok(NUMBER_TYPES.iter().map(|n| (*n).to_string()).collect())
            }
            Bson::String(s) if TYPE_NAMES.contains(&s.as_str()) || s == WITH_SCOPE => {
                Ok(vec![s.clone()])
            }
            Bson::String(s) => Err(Error::InvalidQuery(format!(
                "unknown $type alias {s:?}; the aliases are number, {WITH_SCOPE} and {}",
                TYPE_NAMES.join(", ")
            ))),
            Bson::Int32(_) | Bson::Int64(_) | Bson::Double(_) | Bson::Decimal128(_) => {
                match whole_i64(value) {
                    Some(code) => type_name_for_code(code).map(|name| vec![name]),
                    None => {
                        Err(Error::InvalidQuery(format!("Invalid numerical type code: {value}")))
                    }
                }
            }
            _ => Err(Error::InvalidQuery("$type requires a string alias or type code".into())),
        }
    };
    match arg {
        Bson::Array(items) if items.is_empty() => {
            Err(Error::InvalidQuery("$type requires at least one alias or type code".into()))
        }
        Bson::Array(items) => {
            // Each type once: a value is asked about each name in the list.
            let mut names = Vec::new();
            for name in items.iter().map(one).collect::<Result<Vec<_>>>()?.into_iter().flatten() {
                if !names.contains(&name) {
                    names.push(name);
                }
            }
            Ok(names)
        }
        other => one(other),
    }
}

/// A `$regex` condition, once its flags are known and its pattern compiles.
fn regex_condition(pattern: &str, options: &str) -> Result<Condition> {
    Ok(Condition::Regex(RegexPattern::new(pattern, options)?))
}

/// The name `$type` code 15 stands for: a value that is code with a scope, and no other. Also the
/// alias `javascriptWithScope`.
const WITH_SCOPE: &str = "javascriptWithScope";

/// The type a code stands for. Code 13 (`javascript`) is code and code 15 is code with a scope,
/// each only itself (q7s3f0240, f0242, f0264 and f0265: the one matches the code value and not
/// the one with a scope, the other the reverse); 12 (`dbPointer`) and 14 (`symbol`) are the
/// legacy types, a symbol held by a document (f0241) and a pointer that no client can store
/// (f0239).
fn type_name_for_code(code: i64) -> Result<String> {
    Ok(match code {
        1 => "double",
        2 => "string",
        3 => "object",
        4 => "array",
        5 => "binData",
        6 => "undefined",
        7 => "objectId",
        8 => "bool",
        9 => "date",
        10 => "null",
        11 => "regex",
        12 => "dbPointer",
        13 => "javascript",
        14 => "symbol",
        15 => WITH_SCOPE,
        16 => "int",
        17 => "timestamp",
        18 => "long",
        19 => "decimal",
        -1 => "minKey",
        127 => "maxKey",
        other => {
            return Err(Error::InvalidQuery(format!("Invalid numerical type code: {other}")));
        }
    }
    .to_string())
}

// ---------------------------------------------------------------------------
// Evaluation
// ---------------------------------------------------------------------------

/// Test a document against a parsed filter.
///
/// `Err` when a `$expr` the evaluation reached cannot be evaluated against
/// this document — `{$add: ["$qty", 1]}` where `qty` is a string — and every
/// caller fails its request with it (ADR-206). The error names the document's
/// `_id` when it has one, and the evaluator's reason, which names the operator
/// and the type it could not take.
///
/// **A document fails exactly when the answer for it depends on a `$expr`
/// that cannot be evaluated** (ADR-206). An `$and` (an implicit one
/// included) is false if any clause is false, whatever the others say; an
/// `$or` is true if any branch is true; `$nor` is the inverse of `$or`, and
/// `$elemMatch` is true if any element matches. Only when no clause decides
/// does an expression that could not be evaluated fail the document. So the
/// outcome is the same in any order the clauses are written, and the same
/// whichever access path offered the document: an index can only leave out a
/// document that a clause without `$expr` already excludes.
///
/// Within each of them the clauses that hold no `$expr` are evaluated first,
/// and evaluation stops at the first clause that decides, so an expression is
/// not evaluated where a cheaper clause has already answered.
pub fn matches(filter: &Filter, doc: &Document) -> Result<bool> {
    matches_with(filter, doc, &[])
}

/// [`matches`] for a filter parsed by [`parse_in_scope`]: `vars` are the `$lookup`
/// `let` bindings a `$expr` in it reads as `$$name`. With none bound it is exactly
/// [`matches`].
pub fn matches_with(filter: &Filter, doc: &Document, vars: &[expr::Binding<'_>]) -> Result<bool> {
    evaluate(filter, doc, vars).map_err(|e| unevaluable(e, doc.get("_id"), ""))
}

/// The element of an array a filter matched, for the positional `$` of an
/// update path and of a find projection (ADR-256).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ArrayPosition {
    /// The array's path in the document: the outermost array the matched
    /// field's path runs through, so `items` for `items.sku` and for
    /// `items.tags`.
    pub path: String,
    /// The index of the first element that satisfied the condition.
    pub index: usize,
}

/// [`matches`], and where in an array the document matched.
///
/// The boolean is [`matches`]'s own answer, computed first and unchanged; the
/// position is looked for only in a document that matched, by a second walk
/// over the same filter that shares [`condition_matches`] with it. Nothing the
/// ordinary matcher does depends on this function.
///
/// The position is **the last array field the filter matched on**, and in it
/// **the first element that satisfied the condition**, the rule the reference
/// language states for its `$`. Clauses are visited in the order they were
/// written, so a later clause on another array replaces an earlier one's
/// position, and several conditions on one array path (kept in the order the
/// filter evaluates them) leave the first element
/// that satisfies the last of them. An element is tested as [`matches`] tests
/// it, one level into the array. An `$or` of equalities on one array path is one `$in` of their
/// values and records the smallest index of an element equal to any (q7s2ab); beside another
/// condition on that array it decides the position. Any other `$or` records from the first
/// branch, in the order written, that holds and does not draw a random number (a branch
/// that does cannot be asked again after the match, and is passed over, so a
/// document that matched only through it gives no position); the reference
/// passes no match details to the branches of an `$or`, so this is an
/// extension (deviations register). `$nor`,
/// `$not`, `$ne`, `$nin`, `$exists`, `$size`, `$all` and `$expr` record
/// nothing, because what they report is not an element that satisfied
/// anything. `None` means the document matched without an array element being
/// the reason.
pub fn matches_at(filter: &Filter, doc: &Document) -> Result<(bool, Option<ArrayPosition>)> {
    if !matches(filter, doc)? {
        return Ok((false, None));
    }
    Ok((true, position(filter, doc)?))
}

/// The element of an array that `filter` matched in `doc`, which it has matched already: the
/// part of [`matches_at`] after the match. A caller that has matched the document (the
/// positional `$` of an update, a positional projection) asks this and not `matches_at`, which
/// would match again, and a `$sampleRate` or a `$rand` in the filter would draw again and
/// could decide the other way.
pub fn position(filter: &Filter, doc: &Document) -> Result<Option<ArrayPosition>> {
    let mut at = None;
    record_position(filter, doc, &mut at).map_err(|e| unevaluable(e, doc.get("_id"), ""))?;
    Ok(at)
}

fn record_position(filter: &Filter, doc: &Document, at: &mut Option<ArrayPosition>) -> Result<()> {
    match filter {
        Filter::AlwaysTrue
        | Filter::Nor(_)
        | Filter::Expr(_)
        | Filter::JsonSchema(_)
        | Filter::SampleRate(_) => {}
        Filter::And(branches) => {
            // An `$or` beside another condition on the same array decides the position, whatever
            // the order they are written in (q7s2ab 49 to 54); on another array the later
            // clause is the last array matched on, as written.
            let mut from_or = None;
            for branch in branches.in_written_order() {
                let before = at.clone();
                record_position(branch, doc, at)?;
                if matches!(branch, Filter::Or(_)) && *at != before {
                    from_or = at.clone();
                }
            }
            if let (Some(chosen), Some(now)) = (from_or, at.as_ref())
                && chosen.path == now.path
            {
                *at = Some(chosen);
            }
        }
        Filter::Or(branches) => {
            // An `$or` whose branches are all one equality on the same array path is one `$in`
            // of their values: the position is the smallest index of an element equal to any of
            // them, whatever the order the branches are written in (q7s2ab 1 to 36).
            if let Some(smallest) = smallest_equal_element(branches.in_written_order(), doc)? {
                *at = Some(smallest);
                return Ok(());
            }
            // The first branch, in the order written, that holds. A branch that cannot be
            // evaluated for this document (an `$expr` that fails on it) did not decide the
            // match, as `matches` itself defers it, and the next is tried; an error that is
            // about the request and not the value (the deadline, the node's stop, the
            // memory budget, a broken invariant) is not "did not decide" and goes up. A branch
            // that draws a random number cannot be asked again, and is passed over.
            for branch in branches.in_written_order().filter(|b| !b.draws_random()) {
                match evaluate(branch, doc, &[]) {
                    Ok(true) => {
                        record_position(branch, doc, at)?;
                        break;
                    }
                    Ok(false) => {}
                    Err(e) if e.is_deferrable() => {}
                    Err(e) => return Err(e),
                }
            }
        }
        Filter::Field { path, conditions } => {
            for condition in conditions {
                if let Some(found) = condition_position(condition, doc, path)? {
                    *at = Some(found);
                }
            }
        }
    }
    Ok(())
}

/// The smallest index, over the branches of an `$or`, of the first element each equality names,
/// when every branch is one equality on the same path: `None` for any other shape of branch, which
/// records as the first branch that holds does.
fn smallest_equal_element<'a>(
    branches: impl Iterator<Item = &'a Filter>,
    doc: &Document,
) -> Result<Option<ArrayPosition>> {
    let mut path_of: Option<&str> = None;
    let mut smallest: Option<ArrayPosition> = None;
    for branch in branches {
        let Filter::Field { path, conditions } = branch else { return Ok(None) };
        let [condition @ Condition::Eq(_)] = conditions.as_slice() else { return Ok(None) };
        if path_of.is_some_and(|first| first != path.as_str()) {
            return Ok(None);
        }
        path_of = Some(path.as_str());
        if let Some(found) = condition_position(condition, doc, path)?
            && smallest.as_ref().is_none_or(|best| found.index < best.index)
        {
            smallest = Some(found);
        }
    }
    Ok(smallest)
}

/// The first element of the outermost array on `path` that satisfies
/// `condition`, for a condition that is about elements. An error that is about the request and
/// not the element (the deadline, the node's stop, a size refusal) goes up, as `$or`'s does.
fn condition_position(
    condition: &Condition,
    doc: &Document,
    path: &str,
) -> Result<Option<ArrayPosition>> {
    if !matches!(
        condition,
        Condition::Eq(_)
            | Condition::Gt(_)
            | Condition::Gte(_)
            | Condition::Lt(_)
            | Condition::Lte(_)
            | Condition::In(_)
            | Condition::InPatterns(_)
            | Condition::Type(_)
            | Condition::Regex(_)
            | Condition::ElemMatch(_)
            | Condition::Mod { .. }
            | Condition::Bits { .. }
            // `$exists: true` records the first element where the rest of the path yields a
            // value (q7s3i 181-184).
            | Condition::Exists(true)
    ) {
        return Ok(None);
    }
    let segments = path::segments(path);
    let mut current = doc;
    for (at, segment) in segments.iter().enumerate() {
        match current.get(*segment) {
            Some(Bson::Document(inner)) => current = inner,
            Some(Bson::Array(items)) => {
                let rest = segments[at + 1..].join(".");
                for (index, item) in items.iter().enumerate() {
                    if element_satisfies(condition, item, &rest)? {
                        return Ok(Some(ArrayPosition { path: segments[..=at].join("."), index }));
                    }
                }
                return Ok(None);
            }
            _ => return Ok(None),
        }
    }
    Ok(None)
}

/// Whether one element of the array, with `rest` of the path below it, makes
/// `condition` hold, as the matcher decides it.
///
/// With `rest` empty the matcher applies a condition to the array's value and
/// to each of its elements, and goes no deeper: an element that is itself an
/// array is one value, and its members are not tried. [`item_holds`] is that
/// per-element step, from the predicates [`condition_matches`] applies. With a
/// path below the element, the values under it are the matcher's own
/// ([`path::read_document`]) and the condition is evaluated over them whole.
///
/// An element that cannot be evaluated (an `$expr` in an `$elemMatch` body that fails on it) did
/// not satisfy the condition, as `matches` defers it; any other error goes up.
fn element_satisfies(condition: &Condition, item: &Bson, rest: &str) -> Result<bool> {
    let held = if rest.is_empty() {
        item_holds(condition, item)
    } else {
        match item {
            Bson::Document(inner) => {
                condition_matches(condition, &path::read_document(inner, rest), &[])
            }
            _ => return Ok(false),
        }
    };
    match held {
        Err(e) if e.is_deferrable() => Ok(false),
        other => other,
    }
}

/// Whether `condition` holds for one array element standing for the array,
/// for the conditions that are about elements: what [`condition_matches`]
/// decides for that element when it tests the array's elements one by one.
fn item_holds(condition: &Condition, item: &Bson) -> Result<bool> {
    charge(1)?;
    Ok(match condition {
        Condition::Eq(expected) => matching::value_equals(item, expected),
        Condition::Gt(bound) => matching::value_compares(item, bound, &[Ordering::Greater]),
        Condition::Gte(bound) => {
            matching::value_compares(item, bound, &[Ordering::Greater, Ordering::Equal])
        }
        Condition::Lt(bound) => matching::value_compares(item, bound, &[Ordering::Less]),
        Condition::Lte(bound) => {
            matching::value_compares(item, bound, &[Ordering::Less, Ordering::Equal])
        }
        Condition::In(options) => options.has(item),
        Condition::InPatterns(members) => {
            members.values.has(item) || any_of(&members.patterns, |re| regex_holds(re, item))?
        }
        Condition::Type(names) => type_holds(names, item),
        Condition::Regex(re) => regex_holds(re, item)?,
        Condition::Mod { divisor, remainder } => mod_holds(*divisor, *remainder, item),
        Condition::Bits { test, mask } => bits_holds(*test, *mask, item),
        // An element is a value: with nothing of the path below it, it is there.
        Condition::Exists(true) => true,
        // The element is one member of the array that `$elemMatch` reads.
        Condition::ElemMatch(inner) => elem_match_member(inner, item, &[])?,
        // Not about elements: `condition_position` does not ask.
        _ => false,
    })
}

/// The refusal for a `$expr` that could not be evaluated, against the
/// document with `_id` when it has one, or against something `within` it.
fn unevaluable(e: Error, id: Option<&Bson>, within: &str) -> Error {
    // A broken invariant is not the document's fault and keeps its own kind,
    // and so its own status (ADR-211).
    if !e.is_deferrable() {
        return e;
    }
    let reason = match e {
        Error::InvalidQuery(reason) => reason,
        other => other.to_string(),
    };
    let at = match id {
        Some(id) => format!(" for {within}the document with _id {id}"),
        None if within.is_empty() => String::new(),
        None => format!(" for {}", within.trim_end_matches(" of ")),
    };
    Error::InvalidQuery(format!("$expr cannot be evaluated{at}: {reason}"))
}

/// Whether any `$expr` in the filter, an `$elemMatch` body's included, names one of
/// `names` as a variable. Conservative as [`Expr::reads_variable`] is, and
/// exhaustive for the same reason.
pub fn reads_variable(filter: &Filter, names: &[String]) -> bool {
    fn condition(c: &Condition, names: &[String]) -> bool {
        match c {
            Condition::ElemMatch(inner) => reads_variable(inner, names),
            Condition::Not(inner) => condition(inner, names),
            Condition::Both(a, b) => condition(a, names) || condition(b, names),
            Condition::AlwaysTrue
            | Condition::Eq(_)
            | Condition::Ne(_)
            | Condition::Gt(_)
            | Condition::Gte(_)
            | Condition::Lt(_)
            | Condition::Lte(_)
            | Condition::In(_)
            | Condition::Nin(_)
            | Condition::InPatterns(_)
            | Condition::Exists(_)
            | Condition::Type(_)
            | Condition::Regex(_)
            | Condition::All(_)
            | Condition::AllPatterns(_)
            | Condition::Size(_)
            | Condition::Bits { .. }
            | Condition::Mod { .. } => false,
        }
    }
    match filter {
        Filter::AlwaysTrue => false,
        Filter::And(branches) | Filter::Or(branches) => {
            branches.iter().any(|f| reads_variable(f, names))
        }
        Filter::Nor(branches) => branches.iter().any(|f| reads_variable(f, names)),
        Filter::Field { conditions, .. } => conditions.iter().any(|c| condition(c, names)),
        Filter::Expr(e) => e.reads_variable(names),
        Filter::JsonSchema(_) | Filter::SampleRate(_) => false,
    }
}

/// Whether a filter holds a `$expr` anywhere it is evaluated from.
pub(crate) fn filter_has_expr(filter: &Filter) -> bool {
    match filter {
        Filter::AlwaysTrue => false,
        Filter::And(branches) | Filter::Or(branches) => branches.iter().any(filter_has_expr),
        Filter::Nor(branches) => branches.iter().any(filter_has_expr),
        Filter::Field { conditions, .. } => conditions.iter().any(condition_has_expr),
        Filter::Expr(_) => true,
        Filter::JsonSchema(_) | Filter::SampleRate(_) => false,
    }
}

/// Whether a condition holds a `$expr`, which only an `$elemMatch` can.
fn condition_has_expr(condition: &Condition) -> bool {
    match condition {
        Condition::ElemMatch(inner) => filter_has_expr(inner),
        Condition::Not(inner) => condition_has_expr(inner),
        Condition::Both(a, b) => condition_has_expr(a) || condition_has_expr(b),
        _ => false,
    }
}

/// Count `n` clauses read or values compared toward the deadline, some tens at a time: a filter of
/// a few clauses on a few values does not look at the clock.
fn charge(n: usize) -> Result<()> {
    const AT_ONCE: usize = 64;
    thread_local! {
        static OWED: Cell<usize> = const { Cell::new(0) };
    }
    let owed = OWED.get().saturating_add(n);
    OWED.set(if owed < AT_ONCE { owed } else { 0 });
    if owed < AT_ONCE { Ok(()) } else { deadline::tick_n(owed) }
}

// `all_of` and `any_of` are the expression language's own `$and` and `$or`
// (`expr::all_of`), so a filter clause and an argument inside one `$expr` read
// an error by the same truth table (ADR-206, ADR-211). Each list reaches them
// in the order the parser left it in: cheap first, the clauses that can fail
// still in the order written.
//
// Each clause is counted toward the deadline where it is read, and a condition with the values it
// is made on (`charge`): the work of a filter is its clauses times those, and a small filter of a
// thousand clauses over an array of a million elements is minutes of it.
fn evaluate(filter: &Filter, doc: &Document, vars: &[expr::Binding<'_>]) -> Result<bool> {
    charge(1)?;
    match filter {
        Filter::AlwaysTrue => Ok(true),
        Filter::And(branches) => all_of(branches, |f| evaluate(f, doc, vars)),
        Filter::Or(branches) => any_of(branches, |f| evaluate(f, doc, vars)),
        Filter::Nor(branches) => Ok(!any_of(branches, |f| evaluate(f, doc, vars))?),
        Filter::Field { path, conditions } => {
            let values = path::read_document(doc, path);
            all_of(conditions, |c| condition_matches(c, &values, vars))
        }
        Filter::Expr(e) => expr_matches(e, doc, vars),
        Filter::JsonSchema(schema) => schema.check(doc),
        Filter::SampleRate(rate) => Ok(expr::random_draw() < *rate),
    }
}

/// Evaluate an `$expr` clause against a document.
///
/// Truthiness is the expression language's — `false`, `null`, `0` and a
/// missing field are false, everything else including `""` and `[]` is true —
/// because the value came out of that language and `$cond` already reads it
/// this way.
///
/// **An evaluation error is the caller's error, not "no match"** (ADR-206).
/// `{$expr: {$gt: [{$add: ["$name", 1]}, 0]}}` on a document whose `name` is
/// a string has no truth value, and reading it as false made a document with
/// bad data look like one that did not satisfy the filter: the result could
/// not be told from a correct one. It used to be read that way because this
/// function answered a `bool` to every caller.
fn expr_matches(e: &Expr, doc: &Document, vars: &[expr::Binding<'_>]) -> Result<bool> {
    #[cfg(test)]
    EXPR_EVALUATIONS.with(|n| n.set(n.get() + 1));
    let value = if vars.is_empty() {
        e.eval(doc)
    } else {
        e.eval_in(&expr::Scope::with_bindings(doc, vars))
    };
    value.map(|v| expr::truthy(&v))
}

#[cfg(test)]
thread_local! {
    /// How many `$expr` clauses this thread has evaluated, for the tests that
    /// hold the matcher to evaluating cheap clauses first.
    static EXPR_EVALUATIONS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// `$expr` clauses this thread has evaluated so far.
#[cfg(test)]
pub(crate) fn expr_evaluations() -> usize {
    EXPR_EVALUATIONS.with(std::cell::Cell::get)
}

/// `$type` on one value.
fn type_holds(names: &[String], value: &Bson) -> bool {
    names.iter().any(|n| match n.as_str() {
        // Each of the two is only itself, whether written as the alias or as the code
        // (q7s3f0240, f0242, f0264, f0265); `type_name_of` calls both "javascript".
        "javascript" => matches!(value, Bson::JavaScriptCode(_)),
        WITH_SCOPE => matches!(value, Bson::JavaScriptCodeWithScope(_)),
        name => name == type_name_of(value),
    })
}

/// `$regex` on one value (and a regex written as a field's value, which is the same
/// condition): a string that matches the pattern, or a stored regex value of the same
/// pattern and flags, compared as the reference compares them: the pattern text equal and the
/// flag strings equal **as written** (`mi` is not `im`). Any other type does not match.
fn regex_holds(re: &RegexPattern, value: &Bson) -> Result<bool> {
    Ok(match value {
        Bson::String(s) => re.is_match(s)?,
        Bson::RegularExpression(stored) => {
            stored.pattern.as_str() == re.pattern() && stored.options.as_str() == re.options()
        }
        _ => false,
    })
}

/// `$mod` on one value, numeric only. The value is truncated to an integer
/// first, so 8.5 satisfies `[4, 0]`, and the remainder keeps the dividend's
/// sign: `-7` satisfies `[3, -1]`, not `[3, 2]`, both as MongoDB does.
fn mod_holds(divisor: i64, remainder: i64, value: &Bson) -> bool {
    let n = match value {
        Bson::Int32(n) => i64::from(*n),
        Bson::Int64(n) => *n,
        Bson::Double(d) => match truncate_to_i64(*d) {
            Some(n) => n,
            None => return false,
        },
        Bson::Decimal128(d) => match truncate_decimal(d) {
            Some(n) => n,
            None => return false,
        },
        _ => return false,
    };
    // `i64::MIN % -1` overflows; its remainder is zero.
    n.checked_rem(divisor).unwrap_or(0) == remainder
}

/// A bit test on one value, read as 64 bits of two's complement, so a negative
/// number has its high bits set. A value that is not a whole number that fits
/// (a string, a null, a fraction, BinData) matches nothing.
fn bits_holds(test: BitTest, mask: u64, value: &Bson) -> bool {
    match whole_i64(value) {
        Some(n) => test.holds(n as u64, mask),
        None => false,
    }
}

/// Evaluate one condition against the values found at a path.
///
/// `values` is empty when the path is absent, which several operators treat
/// specially. Only `$elemMatch` can fail for what the document holds, through a `$expr` in its
/// body; any condition can end at the deadline.
fn condition_matches(
    condition: &Condition,
    values: &Walk<'_>,
    vars: &[expr::Binding<'_>],
) -> Result<bool> {
    charge(1 + values.reach())?;
    Ok(match condition {
        // The operators a partial filter may also carry are evaluated in
        // `kimmy_core::matching`, once, for both (ADR-181).
        Condition::Exists(want) => matching::exists(values, *want),
        Condition::Eq(expected) => matching::equals(values, expected),
        Condition::Ne(expected) => !matching::equals(values, expected),

        Condition::Gt(bound) => matching::compares(values, bound, &[Ordering::Greater]),
        Condition::Gte(bound) => {
            matching::compares(values, bound, &[Ordering::Greater, Ordering::Equal])
        }
        Condition::Lt(bound) => matching::compares(values, bound, &[Ordering::Less]),
        Condition::Lte(bound) => {
            matching::compares(values, bound, &[Ordering::Less, Ordering::Equal])
        }

        Condition::In(options) => options.any_equals(values),
        Condition::Nin(options) => !options.any_equals(values),
        Condition::InPatterns(members) => {
            members.values.any_equals(values)
                || any_of(&members.patterns, |re| values.try_any(|v| regex_holds(re, v)))?
        }

        Condition::Type(names) => any_element(values, |v| type_holds(names, v)),

        Condition::Regex(re) => values.try_any(|v| regex_holds(re, v))?,

        // Array-shaped operators inspect the array itself rather than its
        // elements, so they must not go through `any_element`.
        Condition::Size(want) => values.values.iter().any(|(v, _)| match v {
            Bson::Array(items) => items.len() as i64 == *want,
            _ => false,
        }),

        // `$all` is the `$and` of one equality per member, each as `$eq` reads it on the path
        // (q7s3a0001 to a0035, q7s3b0140 to b0154): the members may be held by different
        // values, `arr.a` over `[{a: 1}, {a: 2}]`, and a missing field holds `null`.
        Condition::All(required) => required.all_equal(values),
        Condition::AllPatterns(members) => {
            members.values.all_equal(values)
                && all_of(&members.patterns, |re| values.try_any(|v| regex_holds(re, v)))?
        }

        Condition::ElemMatch(inner) => {
            // One of the arrays can lie inside another where a path was read in two ways, and
            // so can the arrays a body inside this one finds in each: what is found out about
            // one is kept until this condition is decided.
            let _kept = values.forked.then(Searched::keep);
            any_of(values.values.iter().map(|(v, _)| *v), |v| match v {
                Bson::Array(items) => elem_match_array(inner, v, items, vars),
                _ => Ok(false),
            })?
        }

        // Element-wise like the comparisons, and numeric only: a string never
        // has a remainder (`mod_holds`).
        Condition::Mod { divisor, remainder } => {
            any_element(values, |v| mod_holds(*divisor, *remainder, v))
        }

        // The value read as 64 bits of two's complement (`bits_holds`).
        Condition::Bits { test, mask } => any_element(values, |v| bits_holds(*test, *mask, v)),

        Condition::Not(inner) => !condition_matches(inner, values, vars)?,

        Condition::AlwaysTrue => true,
        Condition::Both(a, b) => {
            all_of(&[a.as_ref(), b.as_ref()], |c| condition_matches(c, values, vars))?
        }
    })
}

/// What the `$elemMatch` bodies have answered for the arrays they were asked about, while one is
/// kept: by the address of the body and of the array, both borrowed for as long. An error is the
/// reason of an [`Error::InvalidQuery`], the one kind that waits for the other members
/// ([`Error::is_deferrable`]).
///
/// A path of digits can lead to an array and to one inside it, a body with such a path in it
/// again to two inside each, and so on: the ways to an array are exponential in how many bodies
/// are inside each other, and the bodies times the arrays are few.
type Answers = HashMap<(usize, usize), std::result::Result<bool, String>>;

thread_local! {
    static SEARCHED: RefCell<Option<Answers>> = const { RefCell::new(None) };
}

/// Keeps what is found out about each array until it is dropped, if nothing around it does.
struct Searched {
    outermost: bool,
}

impl Searched {
    fn keep() -> Self {
        SEARCHED.with_borrow_mut(|kept| {
            let outermost = kept.is_none();
            kept.get_or_insert_default();
            Searched { outermost }
        })
    }
}

impl Drop for Searched {
    fn drop(&mut self) {
        if self.outermost {
            SEARCHED.set(None);
        }
    }
}

/// Whether a member of `array`, whose members are `items`, satisfies the body of an `$elemMatch`.
fn elem_match_array(
    inner: &Filter,
    array: &Bson,
    items: &[Bson],
    vars: &[expr::Binding<'_>],
) -> Result<bool> {
    let key = (std::ptr::from_ref(inner).addr(), std::ptr::from_ref(array).addr());
    let known = SEARCHED.with_borrow(|kept| kept.as_ref().map(|kept| kept.get(&key).cloned()));
    if let Some(Some(answer)) = known {
        return answer.map_err(Error::InvalidQuery);
    }
    let answer = any_of(items, |item| elem_match_member(inner, item, vars));
    if known.is_some() {
        let answer = match &answer {
            Ok(held) => Ok(*held),
            Err(Error::InvalidQuery(reason)) => Err(reason.clone()),
            // The end of the request, and not an answer about this array.
            Err(_) => return answer,
        };
        SEARCHED.with_borrow_mut(|kept| kept.get_or_insert_default().insert(key, answer));
    }
    answer
}

/// [`evaluate`] for a member of an array that is an array itself, which the document form of an
/// `$elemMatch` reads as the document of its positions. That document is only made for what needs
/// one whole; the rest reads the array where it is.
fn evaluate_positions(
    filter: &Filter,
    members: &[Bson],
    vars: &[expr::Binding<'_>],
) -> Result<bool> {
    charge(1)?;
    match filter {
        Filter::AlwaysTrue => Ok(true),
        Filter::And(branches) => all_of(branches, |f| evaluate_positions(f, members, vars)),
        Filter::Or(branches) => any_of(branches, |f| evaluate_positions(f, members, vars)),
        Filter::Nor(branches) => Ok(!any_of(branches, |f| evaluate_positions(f, members, vars))?),
        Filter::Field { path, conditions } => {
            let values = path::read_positions(members, path);
            all_of(conditions, |c| condition_matches(c, &values, vars))
        }
        Filter::Expr(_) | Filter::JsonSchema(_) | Filter::SampleRate(_) => {
            evaluate(filter, &position_document(members), vars)
        }
    }
}

/// An array read as a document: `[a, b]` is `{"0": a, "1": b}`, what an `$elemMatch` on fields
/// tests an array element by.
fn position_document(members: &[Bson]) -> Document {
    members.iter().enumerate().map(|(at, member)| (at.to_string(), member.clone())).collect()
}

/// Test one array element against a filter, for the update language's
/// `$[<identifier>]` segments (`update::parse_with_filters`).
///
/// The filter arrives with the identifier prefix already removed, so a
/// condition on the empty path is a condition on the element itself —
/// `{"line": {$gt: 5}}` became `{"": {$gt: 5}}` — and a condition on any other
/// path reads a field of a document element. A scalar element has no fields,
/// so a dotted condition sees an absent path there, exactly as a document
/// without the field would: `$exists: false` holds, `$gt` does not.
///
/// A `$expr` in the entry reads the element as `$$<identifier>` (ADR-209),
/// whatever its type: `identifier` is the name it was parsed with, and is
/// bound to `element` while it evaluates. Nothing else is bound, and the
/// parser refused an expression that reads the document, so the scope's root
/// is an empty document nothing reads.
///
/// `Err` as for [`matches`], when a `$expr` cannot be evaluated against the
/// element, or, under an `$elemMatch` on a field of the element, against an
/// element of that field. `id` is the `_id` of the document the element is
/// in, for the message.
pub fn matches_element(
    filter: &Filter,
    identifier: &str,
    element: &Bson,
    id: Option<&Bson>,
) -> Result<bool> {
    element_matches(filter, identifier, element)
        .map_err(|e| unevaluable(e, id, "an array element of "))
}

fn element_matches(filter: &Filter, identifier: &str, element: &Bson) -> Result<bool> {
    charge(1)?;
    match filter {
        Filter::AlwaysTrue => Ok(true),
        Filter::And(branches) => all_of(branches, |f| element_matches(f, identifier, element)),
        Filter::Or(branches) => any_of(branches, |f| element_matches(f, identifier, element)),
        Filter::Nor(branches) => {
            Ok(!any_of(branches, |f| element_matches(f, identifier, element))?)
        }
        Filter::Field { path, conditions } => {
            if path.is_empty() {
                return all_of(conditions, |c| condition_matches(c, &Walk::single(element), &[]));
            }
            // The element is the identifier's value, read as a field value is: an array element
            // is traversed and a position read (`{"x.0": {$gt: 0}}` selects `[1, 2]` and `[3]`:
            // q7s3g 175, 229, 256), and a scalar has no fields, so the path is absent.
            let values = path::read_value(element, path::Root::Field, path);
            all_of(conditions, |c| condition_matches(c, &values, &[]))
        }
        Filter::Expr(e) => {
            #[cfg(test)]
            EXPR_EVALUATIONS.with(|n| n.set(n.get() + 1));
            let root = Document::new();
            let bindings = [(identifier, element)];
            e.eval_in(&expr::Scope::with_bindings(&root, &bindings)).map(|v| expr::truthy(&v))
        }
        // A schema describes a document; any other element satisfies none.
        Filter::JsonSchema(schema) => match element {
            Bson::Document(d) => schema.check(d),
            _ => Ok(false),
        },
        // Refused when an `arrayFilters` entry is parsed, so never reached.
        Filter::SampleRate(_) => Ok(false),
    }
}

/// Parse the condition document of an update's `$pull`: every key an operator,
/// as in the body of an `$elemMatch` over scalars (`{$gte: 6}`,
/// `{$in: [1, 2]}`, `{$elemMatch: {score: 8}}`). Parsed once per update, so an
/// unknown operator or a bad argument is refused before any element is tested.
pub fn parse_condition_document(doc: &Document) -> Result<Filter> {
    // The reference refuses a `$not` at the top of the operand, whatever it holds
    // (q7s2q.out q0177 line 1215, code 2).
    if doc.contains_key("$not") {
        return Err(Error::InvalidQuery(
            "unknown top level operator: $not. If you are trying to negate an entire \
             expression, use $nor"
                .into(),
        ));
    }
    let _budget = RegexBudget::open();
    parse_elem_match(&mut doc.clone(), Scope::NONE)
}

/// Parse the document operand of an update's `$pull` that names fields (no key
/// starts with `$`): a query, as a filter is, tested against each element that
/// is a document.
pub fn parse_pull_query(doc: &Document) -> Result<Filter> {
    parse(doc)
}

/// Whether one array element satisfies a query parsed by [`parse_pull_query`]:
/// a document element is matched as a stored document is, any other element
/// (a scalar, an array, `null`) does not match; so does an array element that holds documents
/// (q7s2y y0075, y0083, y0091: `$pull` of `{k: 2}` leaves `[{k: 2}]`; q7s2j.out j1255 records
/// arrays of scalars).
pub fn matches_pull_query(filter: &Filter, element: &Bson) -> Result<bool> {
    match element {
        Bson::Document(d) => {
            matches(filter, d).map_err(|e| unevaluable(e, None, "an array element of "))
        }
        _ => Ok(false),
    }
}

/// Whether one member of an array satisfies the body of an `$elemMatch`. **`find` and `$pull` read
/// a member the same way, through this function** (q7s3g0243: `{$elemMatch: {$gt: 1}}` over
/// `[[1, [2, 3]], [4]]` pulls `[4]` only, as `find` matches `[4]` only).
///
/// The body is either operators on the member itself (`{$gt: 5}`: the value form, parsed to a
/// condition on the empty path) or a filter on its fields (the document form).
///
/// **One code path for `find` and `$pull`:** both call this function, so an `$all` inside a value
/// form body reaches the one `Condition::All` arm of `element_condition` for a document or an array
/// member (each listed value must equal the member as one whole value: q7s3f0322, q7s3f0323,
/// q7s3l0001 to 0020 for `find`; q7s2aa 1 to 10 for `$pull`), and a scalar member reads it through
/// `condition_matches`, where a one-value walk gives the same whole-value equality.
fn elem_match_member(inner: &Filter, item: &Bson, vars: &[expr::Binding<'_>]) -> Result<bool> {
    let value_form = matches!(inner, Filter::Field { path, .. } if path.is_empty());
    match item {
        // The value form takes each member as one value, a document too, with no traversal into
        // it (q7s3b 169-171, q7s3g 148, q7s3f 301-341).
        Bson::Document(_) if value_form => matches_scalar_against(inner, item, vars, true),
        Bson::Document(d) => evaluate(inner, d, vars),
        // A member that is an array is one value: the conditions are made on it whole and do
        // not look into it (q7s2r.out r0040, r0052, r0057, r0058).
        Bson::Array(_) if value_form => matches_scalar_against(inner, item, vars, true),
        // The document form reads an array member as the document of its positions,
        // `{"0": first, "1": second, ...}` (q7s3f 18, 19, 332, 334, 335; q7s3g 143, 147), and
        // the empty body holds for it as for a document.
        Bson::Array(members) => evaluate_positions(inner, members, vars),
        // The empty body holds for a document or an array member and for no other (r0059).
        _ if matches!(inner, Filter::AlwaysTrue) => Ok(false),
        // A scalar member is tested by wrapping it so that `{$elemMatch: {$gt: 5}}` works on an
        // array of numbers.
        scalar => matches_scalar_against(inner, scalar, vars, false),
    }
}

/// Whether one array element satisfies a condition parsed by
/// [`parse_condition_document`], as `$pull` asks of each element.
///
/// The conditions are tested against the element itself, as an `$elemMatch`
/// over scalars tests them. A top-level `$elemMatch` searches an array element
/// for a member that satisfies its body; a document or a scalar element holds
/// nothing to search and does not match. A document-level clause (`$and`,
/// `$or`, `$nor`, `$expr`) is matched against a document element and holds for
/// no scalar. `Err` only when a `$expr` cannot be evaluated against the element.
pub fn matches_pull_element(filter: &Filter, element: &Bson) -> Result<bool> {
    pull_element_matches(filter, element).map_err(|e| unevaluable(e, None, "an array element of "))
}

fn pull_element_matches(filter: &Filter, element: &Bson) -> Result<bool> {
    charge(1)?;
    fn condition(c: &Condition, element: &Bson) -> Result<bool> {
        match c {
            // An array element is searched for a member that satisfies the body. A
            // document or a scalar is not searched: it holds nothing to find
            // (q7s2j.out lines 7774-7779, 7792-7797, q7s2q.out q0221 line 1479).
            Condition::ElemMatch(inner) => match element {
                Bson::Array(members) => {
                    any_of(members, |member| elem_match_member(inner, member, &[]))
                }
                _ => Ok(false),
            },
            Condition::Not(inner) => Ok(!condition(inner, element)?),
            Condition::Both(a, b) => all_of(&[a.as_ref(), b.as_ref()], |c| condition(c, element)),
            other => condition_matches(other, &Walk::single(element), &[]),
        }
    }
    match filter {
        Filter::Field { path, conditions } if path.is_empty() => {
            all_of(conditions, |c| condition(c, element))
        }
        // A clause on a document (`$and`, `$or`, `$nor`, `$expr`, `$jsonSchema`) is tested
        // on a document element, and no other element satisfies it, a `$nor` included
        // (q7s2q.out q0191 line 1299, q0326 line 2109).
        other => match element {
            Bson::Document(d) => evaluate(other, d, &[]),
            _ => Ok(false),
        },
    }
}

/// Evaluate a filter whose conditions target the element itself, used by
/// `$elemMatch` over an array of scalars.
fn matches_scalar_against(
    filter: &Filter,
    scalar: &Bson,
    vars: &[expr::Binding<'_>],
    opaque: bool,
) -> Result<bool> {
    charge(1)?;
    match filter {
        Filter::AlwaysTrue => Ok(true),
        Filter::And(branches) => {
            all_of(branches, |f| matches_scalar_against(f, scalar, vars, opaque))
        }
        Filter::Or(branches) => {
            any_of(branches, |f| matches_scalar_against(f, scalar, vars, opaque))
        }
        Filter::Nor(branches) => {
            Ok(!any_of(branches, |f| matches_scalar_against(f, scalar, vars, opaque))?)
        }
        Filter::Field { path, conditions } => {
            // A scalar element has no fields, so only an empty path applies.
            if !path.is_empty() {
                return Ok(false);
            }
            if opaque {
                return all_of(conditions, |c| element_condition(c, scalar, vars));
            }
            all_of(conditions, |c| condition_matches(c, &Walk::single(scalar), vars))
        }
        // An expression reads fields, and a scalar has none to read: nothing
        // is evaluated, so there is nothing to fail.
        Filter::Expr(_) => Ok(false),
        // A scalar is not a document, which is all a schema describes.
        Filter::JsonSchema(_) => Ok(false),
        // Refused inside an `$elemMatch` when the filter is parsed, so never reached.
        Filter::SampleRate(_) => Ok(false),
    }
}

/// One condition of an `$elemMatch` body on an element that is an array, which is one value:
/// the comparisons, `$in`, `$type`, `$regex`, `$mod` and the bit tests are made on the array as
/// it is and not on its members, which is what makes `{$elemMatch: {$gt: 1}}` hold for `[2, 3]`
/// and for no `[[2, 3]]`; the conditions about an array (`$size`, `$elemMatch`, `$exists`) read
/// it as they read a field. An `$all` is asked of the member as one whole value: each listed
/// value must **equal** the member, so `{$all: [1]}` holds for a member `1` and not for a member
/// `[1, 2]`, `{$all: [[1, 2]]}` holds for a member equal to `[1, 2]`, and `{$all: [1, 2]}` holds
/// for none (q7s3f0322, q7s3f0323, q7s3l0001 to 0020).
fn element_condition(
    condition: &Condition,
    element: &Bson,
    vars: &[expr::Binding<'_>],
) -> Result<bool> {
    Ok(match condition {
        Condition::Eq(_)
        | Condition::Gt(_)
        | Condition::Gte(_)
        | Condition::Lt(_)
        | Condition::Lte(_)
        | Condition::In(_)
        | Condition::InPatterns(_)
        | Condition::Type(_)
        | Condition::Regex(_)
        | Condition::Mod { .. }
        | Condition::Bits { .. } => item_holds(condition, element)?,
        Condition::Ne(expected) => !matching::value_equals(element, expected),
        Condition::Nin(options) => !options.has(element),
        Condition::All(required) => required.all_value_equal(element),
        Condition::Not(inner) => !element_condition(inner, element, vars)?,
        Condition::Both(a, b) => {
            all_of(&[a.as_ref(), b.as_ref()], |c| element_condition(c, element, vars))?
        }
        _ => condition_matches(condition, &Walk::single(element), vars)?,
    })
}

#[cfg(test)]
mod tests {
    use bson::doc;

    use super::*;

    fn hits(query: Document, d: Document) -> bool {
        let filter = parse(&query).unwrap_or_else(|e| panic!("parse failed: {e}"));
        matches(&filter, &d).unwrap_or_else(|e| panic!("evaluation failed: {e}"))
    }

    // -----------------------------------------------------------------------
    // Equality and the null/missing rule
    // -----------------------------------------------------------------------

    #[test]
    fn implicit_equality() {
        assert!(hits(doc! { "a": 1 }, doc! { "a": 1 }));
        assert!(!hits(doc! { "a": 1 }, doc! { "a": 2 }));
        assert!(!hits(doc! { "a": 1 }, doc! { "b": 1 }));
    }

    #[test]
    fn an_empty_filter_matches_everything() {
        assert!(hits(doc! {}, doc! {}));
        assert!(hits(doc! {}, doc! { "a": 1 }));
    }

    #[test]
    fn equality_spans_numeric_types() {
        // Storing 5 as an int and querying 5.0 must still match.
        assert!(hits(doc! { "a": 5.0 }, doc! { "a": 5i32 }));
        assert!(hits(doc! { "a": 5i64 }, doc! { "a": 5.0 }));
    }

    #[test]
    fn null_matches_both_explicit_null_and_a_missing_field() {
        // The single most surprising Mongo rule, and the easiest to get wrong.
        assert!(hits(doc! { "a": Bson::Null }, doc! { "a": Bson::Null }));
        assert!(hits(doc! { "a": Bson::Null }, doc! { "b": 1 }));
        assert!(!hits(doc! { "a": Bson::Null }, doc! { "a": 1 }));
    }

    #[test]
    fn exists_distinguishes_null_from_missing() {
        assert!(hits(doc! { "a": { "$exists": true } }, doc! { "a": Bson::Null }));
        assert!(!hits(doc! { "a": { "$exists": true } }, doc! { "b": 1 }));
        assert!(hits(doc! { "a": { "$exists": false } }, doc! { "b": 1 }));
        assert!(!hits(doc! { "a": { "$exists": false } }, doc! { "a": Bson::Null }));
    }

    #[test]
    fn ne_matches_a_missing_field() {
        assert!(hits(doc! { "a": { "$ne": 1 } }, doc! { "b": 1 }));
        assert!(!hits(doc! { "a": { "$ne": 1 } }, doc! { "a": 1 }));
    }

    #[test]
    fn a_nested_document_value_is_an_equality_match_not_an_operator() {
        assert!(hits(doc! { "a": { "b": 1 } }, doc! { "a": { "b": 1 } }));
        // Whole-document equality is order sensitive, as in Mongo.
        assert!(!hits(doc! { "a": { "b": 1 } }, doc! { "a": { "b": 1, "c": 2 } }));
    }

    // -----------------------------------------------------------------------
    // Comparisons
    // -----------------------------------------------------------------------

    #[test]
    fn range_operators() {
        let d = doc! { "n": 5 };
        assert!(hits(doc! { "n": { "$gt": 4 } }, d.clone()));
        assert!(!hits(doc! { "n": { "$gt": 5 } }, d.clone()));
        assert!(hits(doc! { "n": { "$gte": 5 } }, d.clone()));
        assert!(hits(doc! { "n": { "$lt": 6 } }, d.clone()));
        assert!(hits(doc! { "n": { "$lte": 5 } }, d.clone()));
    }

    #[test]
    fn multiple_operators_on_one_field_must_all_hold() {
        let q = doc! { "n": { "$gt": 1, "$lt": 10 } };
        assert!(hits(q.clone(), doc! { "n": 5 }));
        assert!(!hits(q.clone(), doc! { "n": 0 }));
        assert!(!hits(q, doc! { "n": 20 }));
    }

    #[test]
    fn comparisons_do_not_cross_type_groups() {
        // Mongo does not report that a string is greater than a number, even
        // though the canonical sort order places it later.
        assert!(!hits(doc! { "a": { "$gt": 1 } }, doc! { "a": "text" }));
        assert!(!hits(doc! { "a": { "$lt": "m" } }, doc! { "a": 5 }));
        assert!(hits(doc! { "a": { "$gt": "a" } }, doc! { "a": "b" }));
    }

    #[test]
    fn in_and_nin() {
        assert!(hits(doc! { "a": { "$in": [1, 2, 3] } }, doc! { "a": 2 }));
        assert!(!hits(doc! { "a": { "$in": [1, 2, 3] } }, doc! { "a": 9 }));
        assert!(hits(doc! { "a": { "$nin": [1, 2] } }, doc! { "a": 9 }));
        // A missing field is "not in" any list of non-null values.
        assert!(hits(doc! { "a": { "$nin": [1, 2] } }, doc! { "b": 1 }));
    }

    // -----------------------------------------------------------------------
    // Arrays
    // -----------------------------------------------------------------------

    #[test]
    fn equality_matches_any_element_of_an_array() {
        assert!(hits(doc! { "tags": "b" }, doc! { "tags": ["a", "b", "c"] }));
        assert!(!hits(doc! { "tags": "z" }, doc! { "tags": ["a", "b"] }));
    }

    #[test]
    fn equality_also_matches_the_whole_array() {
        assert!(hits(doc! { "tags": ["a", "b"] }, doc! { "tags": ["a", "b"] }));
        assert!(!hits(doc! { "tags": ["b", "a"] }, doc! { "tags": ["a", "b"] }));
    }

    #[test]
    fn comparisons_apply_to_array_elements() {
        assert!(hits(doc! { "n": { "$gt": 8 } }, doc! { "n": [1, 5, 9] }));
        assert!(!hits(doc! { "n": { "$gt": 10 } }, doc! { "n": [1, 5, 9] }));
    }

    #[test]
    fn size_counts_array_elements() {
        assert!(hits(doc! { "a": { "$size": 3 } }, doc! { "a": [1, 2, 3] }));
        assert!(!hits(doc! { "a": { "$size": 2 } }, doc! { "a": [1, 2, 3] }));
        // $size inspects the array itself, so a scalar never matches.
        assert!(!hits(doc! { "a": { "$size": 1 } }, doc! { "a": 1 }));
    }

    #[test]
    fn all_requires_every_listed_value() {
        assert!(hits(doc! { "a": { "$all": [1, 3] } }, doc! { "a": [1, 2, 3] }));
        assert!(!hits(doc! { "a": { "$all": [1, 9] } }, doc! { "a": [1, 2, 3] }));
    }

    #[test]
    fn elem_match_requires_one_element_to_satisfy_everything() {
        let q = doc! { "items": { "$elemMatch": { "qty": { "$gt": 5 }, "sku": "a" } } };
        // One element satisfies both conditions.
        assert!(hits(q.clone(), doc! { "items": [ { "sku": "a", "qty": 9 } ] }));
        // Conditions satisfied, but by *different* elements — must not match.
        assert!(!hits(q, doc! { "items": [ { "sku": "a", "qty": 1 }, { "sku": "b", "qty": 9 } ] }));
    }

    #[test]
    fn elem_match_works_on_arrays_of_scalars() {
        // The operators apply to the element itself rather than to a field of
        // it, so a single element must satisfy the whole range.
        let q = doc! { "n": { "$elemMatch": { "$gt": 5, "$lt": 10 } } };
        assert!(hits(q.clone(), doc! { "n": [1, 7, 20] }));
        // 1 and 20 straddle the range but neither is inside it.
        assert!(!hits(q.clone(), doc! { "n": [1, 20] }));
        assert!(!hits(q, doc! { "n": 7 }));
    }

    #[test]
    fn separate_conditions_may_be_satisfied_by_different_elements() {
        // Without $elemMatch, Mongo allows the split — the contrast with the
        // test above is the whole point of the operator.
        let q = doc! { "items.sku": "a", "items.qty": 9 };
        assert!(hits(q, doc! { "items": [ { "sku": "a", "qty": 1 }, { "sku": "b", "qty": 9 } ] }));
    }

    // -----------------------------------------------------------------------
    // Logical operators
    // -----------------------------------------------------------------------

    #[test]
    fn logical_operators() {
        let d = doc! { "a": 1, "b": 2 };
        assert!(hits(doc! { "$and": [ { "a": 1 }, { "b": 2 } ] }, d.clone()));
        assert!(!hits(doc! { "$and": [ { "a": 1 }, { "b": 9 } ] }, d.clone()));
        assert!(hits(doc! { "$or": [ { "a": 9 }, { "b": 2 } ] }, d.clone()));
        assert!(!hits(doc! { "$or": [ { "a": 9 }, { "b": 9 } ] }, d.clone()));
        assert!(hits(doc! { "$nor": [ { "a": 9 }, { "b": 9 } ] }, d.clone()));
        assert!(!hits(doc! { "$nor": [ { "a": 1 } ] }, d));
    }

    #[test]
    fn top_level_fields_are_implicitly_anded() {
        assert!(hits(doc! { "a": 1, "b": 2 }, doc! { "a": 1, "b": 2 }));
        assert!(!hits(doc! { "a": 1, "b": 2 }, doc! { "a": 1, "b": 3 }));
    }

    #[test]
    fn not_negates_a_field_condition() {
        assert!(hits(doc! { "n": { "$not": { "$gt": 5 } } }, doc! { "n": 1 }));
        assert!(!hits(doc! { "n": { "$not": { "$gt": 5 } } }, doc! { "n": 9 }));
        // $not also matches when the field is absent.
        assert!(hits(doc! { "n": { "$not": { "$gt": 5 } } }, doc! { "other": 1 }));
    }

    #[test]
    fn not_negates_the_whole_conjunction() {
        // NOT (n > 1 AND n < 10): true outside the range, false inside it.
        let q = doc! { "n": { "$not": { "$gt": 1, "$lt": 10 } } };
        assert!(!hits(q.clone(), doc! { "n": 5 }));
        assert!(hits(q.clone(), doc! { "n": 0 }));
        assert!(hits(q, doc! { "n": 50 }));
    }

    // -----------------------------------------------------------------------
    // Types and regex
    // -----------------------------------------------------------------------

    #[test]
    fn type_accepts_aliases_and_numeric_codes() {
        assert!(hits(doc! { "a": { "$type": "string" } }, doc! { "a": "x" }));
        assert!(hits(doc! { "a": { "$type": 2 } }, doc! { "a": "x" }));
        assert!(!hits(doc! { "a": { "$type": "int" } }, doc! { "a": "x" }));
        assert!(hits(doc! { "a": { "$type": ["int", "string"] } }, doc! { "a": 1i32 }));
        // int and long are distinct types even though they compare equal.
        assert!(hits(doc! { "a": { "$type": "long" } }, doc! { "a": 1i64 }));
        assert!(!hits(doc! { "a": { "$type": "int" } }, doc! { "a": 1i64 }));
    }

    fn literal(pattern: &str, options: &str) -> Bson {
        Bson::RegularExpression(bson::Regex {
            pattern: pattern.to_string().try_into().expect("valid pattern"),
            options: options.to_string().try_into().expect("valid options"),
        })
    }

    #[test]
    fn a_regex_as_a_field_value_also_matches_a_stored_regex_of_the_same_pattern_and_flags() {
        let hits =
            |query: Document, stored: Document| matches(&parse(&query).unwrap(), &stored).unwrap();
        // The pattern form and the `$regex` form are one condition; both match a string that
        // the pattern matches and a stored regex equal to it, its flags written as the query's.
        for query in
            [doc! { "s": literal("ab", "im") }, doc! { "s": { "$regex": "ab", "$options": "im" } }]
        {
            assert!(hits(query.clone(), doc! { "s": "xABx" }), "{query}");
            assert!(hits(query.clone(), doc! { "s": literal("ab", "im") }), "{query}");
            // The flags are compared as written: `mi` is not `im`, as in the reference.
            assert!(!hits(query.clone(), doc! { "s": literal("ab", "mi") }), "{query}");
            // Another pattern, other flags, and any other type do not match.
            assert!(!hits(query.clone(), doc! { "s": literal("abc", "im") }), "{query}");
            assert!(!hits(query.clone(), doc! { "s": literal("ab", "i") }), "{query}");
            assert!(!hits(query.clone(), doc! { "s": 5 }), "{query}");
        }
        // In an array, an element that is the regex matches.
        assert!(hits(doc! { "s": literal("ab", "") }, doc! { "s": [1, literal("ab", "")] }));
        assert!(!hits(doc! { "s": literal("ab", "") }, doc! { "s": [1, literal("ba", "")] }));
        // `$not` and `$ne` read it the same way round.
        assert!(!hits(
            doc! { "s": { "$not": { "$regex": "ab" } } },
            doc! { "s": literal("ab", "") }
        ));
    }

    /// What the recording of a position alone does with the errors of an `$elemMatch` body
    /// (`record_position` is private and `matches_at` runs `matches` first, which meets the same
    /// errors in the same order, so only a call to it shows what the recording does with them).
    #[test]
    fn the_recording_of_an_elem_match_passes_up_every_error_but_a_deferrable_one() {
        let d = doc! { "_id": 5, "items": [ { "n": 1, "s": "x" }, { "n": 2, "s": 4 } ] };
        let record = |query: Document| -> Result<Option<ArrayPosition>> {
            let filter = parse(&query).unwrap();
            let mut at = None;
            record_position(&filter, &d, &mut at)?;
            Ok(at)
        };
        let body = |expr: Document| doc! { "items": { "$elemMatch": { "n": { "$gte": 1 }, "$expr": expr } } };
        // An `$expr` that holds: the first element.
        let found = record(body(doc! { "$gte": ["$n", 1] })).unwrap();
        assert_eq!(found, Some(ArrayPosition { path: "items".into(), index: 0 }));
        // One that cannot be evaluated for the first element (a string plus one) did not
        // decide: the second element is the position.
        let found = record(body(doc! { "$gt": [{ "$add": ["$s", 1] }, 0] })).unwrap();
        assert_eq!(found, Some(ArrayPosition { path: "items".into(), index: 1 }));
        // A refusal for the size of a value is not about the element: it goes up.
        let err = record(body(doc! { "$gt": [{ "$size": { "$range": [0, 1_000_000_000] } }, 0] }))
            .unwrap_err();
        assert!(matches!(err, Error::ValueTooLarge { .. }), "{err:?}");
        // And so does the deadline.
        let _expired = kimmy_core::deadline::Deadline::scope(Some(std::time::Duration::ZERO));
        let err = record(body(doc! { "$gte": ["$n", 1] })).unwrap_err();
        assert!(matches!(err, Error::DeadlineExceeded), "{err:?}");
    }

    #[test]
    fn a_regex_against_a_stored_regex_gives_the_references_recorded_answers() {
        // The reference's (6.0.5) answers, recorded over this collection (`q8p-ref.rec`, P2).
        // Id 11 was written `/ab/s` and the reference's shell stored it as `/ab/`, so that is
        // what it is here; `$in`, `$nin` and `$all` with a regex are in `tests/patterns_in_lists.rs`,
        // and `$ne` with a regex is refused here, as in the reference.
        let docs = vec![
            doc! { "_id": 1, "s": "aaab" },
            doc! { "_id": 2, "s": literal("ab", "") },
            doc! { "_id": 3, "s": literal("ab", "i") },
            doc! { "_id": 4, "s": literal("ab", "im") },
            doc! { "_id": 5, "s": literal("abc", "") },
            doc! { "_id": 6, "s": ["x", literal("ab", "")] },
            doc! { "_id": 7, "s": "zzz" },
            doc! { "_id": 8, "s": "xABx" },
            doc! { "_id": 9, "s": literal("^a", "") },
            doc! { "_id": 10, "s": 5 },
            doc! { "_id": 11, "s": literal("ab", "") },
        ];
        let ids = |condition: Bson| -> Vec<i32> {
            let filter = parse(&doc! { "s": condition }).unwrap();
            docs.iter()
                .filter(|d| matches(&filter, d).unwrap())
                .map(|d| d.get_i32("_id").unwrap())
                .collect()
        };
        let cases: Vec<(&str, Bson, Vec<i32>)> = vec![
            ("literal /ab/", literal("ab", ""), vec![1, 2, 6, 11]),
            ("literal /ab/i", literal("ab", "i"), vec![1, 3, 8]),
            ("literal /ab/im", literal("ab", "im"), vec![1, 4, 8]),
            (
                "$regex ab $options im",
                doc! { "$regex": "ab", "$options": "im" }.into(),
                vec![1, 4, 8],
            ),
            // The flags as written: `mi` is not the stored `im`.
            ("$regex ab $options mi", doc! { "$regex": "ab", "$options": "mi" }.into(), vec![1, 8]),
            ("$regex ab", doc! { "$regex": "ab" }.into(), vec![1, 2, 6, 11]),
            ("$regex /ab/", doc! { "$regex": literal("ab", "") }.into(), vec![1, 2, 6, 11]),
            (
                "$regex /ab/ with $options i",
                doc! { "$regex": literal("ab", ""), "$options": "i" }.into(),
                vec![1, 3, 8],
            ),
            ("literal /^a/", literal("^a", ""), vec![1, 9]),
            ("$not /ab/", doc! { "$not": literal("ab", "") }.into(), vec![3, 4, 5, 7, 8, 9, 10]),
            ("$eq /ab/", doc! { "$eq": literal("ab", "") }.into(), vec![2, 6, 11]),
            ("$regex ab $options si", doc! { "$regex": "ab", "$options": "si" }.into(), vec![1, 8]),
        ];
        for (label, condition, expected) in cases {
            assert_eq!(ids(condition), expected, "{label}");
        }
    }

    fn refused(query: Document) -> String {
        match parse(&query) {
            Err(Error::InvalidQuery(message)) => message,
            other => panic!("{query:?} must be refused as an invalid query, got {other:?}"),
        }
    }

    #[test]
    fn an_unknown_type_alias_is_refused_naming_it() {
        for alias in ["boolean", "Int", "nosuchtype", "number ", ""] {
            let message = refused(doc! { "a": { "$type": alias } });
            assert!(message.contains(&format!("{alias:?}")), "{message}");
        }
        // Inside an array the bad one is named, whatever its neighbours are.
        let message = refused(doc! { "a": { "$type": ["string", "nosuch"] } });
        assert!(message.contains("nosuch"), "{message}");
        // The numeric spelling was already refused, and stays refused.
        assert!(refused(doc! { "a": { "$type": 999 } }).contains("999"));
        assert!(refused(doc! { "a": { "$type": 2.5 } }).contains("2.5"));
    }

    #[test]
    fn an_empty_all_matches_no_document() {
        // r0067 (q7s2r.out line 1298): not every document whose field is an array.
        let arrays = [doc! { "tags": ["a", "b"] }, doc! { "tags": [] }];
        for q in [
            doc! { "tags": { "$all": [] } },
            doc! { "a.b": { "$all": [] } },
            doc! { "$or": [ { "x": 1 }, { "tags": { "$all": [] } } ] },
            doc! { "items": { "$elemMatch": { "tags": { "$all": [] } } } },
            doc! { "grid": { "$elemMatch": { "$all": [] } } },
        ] {
            parse(&q).unwrap_or_else(|e| panic!("{q}: {e}"));
        }
        for d in &arrays {
            assert!(!hits(doc! { "tags": { "$all": [] } }, d.clone()));
            assert!(hits(doc! { "tags": { "$not": { "$all": [] } } }, d.clone()));
        }
        assert!(!hits(doc! { "tags": { "$all": [] } }, doc! { "tags": "a" }));
        assert!(!hits(doc! { "tags": { "$all": [] } }, doc! {}));
        // One value or more is unchanged.
        assert!(hits(doc! { "tags": { "$all": ["a"] } }, doc! { "tags": ["a", "b"] }));
        assert!(!hits(doc! { "tags": { "$all": ["a", "c"] } }, doc! { "tags": ["a", "b"] }));
    }

    #[test]
    fn an_empty_type_list_is_refused() {
        refused(doc! { "a": { "$type": [] } });
    }

    #[test]
    fn every_name_a_value_reports_is_a_type_alias() {
        // The table validated against is `type_name_of`'s, not the code
        // table's: `symbol` and `dbPointer` have no code and still match.
        let samples: Vec<Bson> = vec![
            Bson::Double(1.0),
            Bson::String("s".into()),
            Bson::Document(doc! {}),
            Bson::Array(vec![]),
            Bson::Binary(bson::Binary {
                subtype: bson::spec::BinarySubtype::Generic,
                bytes: vec![],
            }),
            Bson::Undefined,
            Bson::ObjectId(bson::oid::ObjectId::new()),
            Bson::Boolean(true),
            Bson::DateTime(bson::DateTime::now()),
            Bson::Null,
            literal("a", "i"),
            Bson::JavaScriptCode("1".into()),
            Bson::JavaScriptCodeWithScope(bson::JavaScriptCodeWithScope {
                code: "1".into(),
                scope: doc! {},
            }),
            Bson::Int32(1),
            Bson::Timestamp(bson::Timestamp { time: 1, increment: 1 }),
            Bson::Int64(1),
            Bson::Decimal128("1".parse().unwrap()),
            Bson::MinKey,
            Bson::MaxKey,
            Bson::Symbol("s".into()),
        ];
        let mut seen = std::collections::BTreeSet::new();
        for value in &samples {
            // Code with a scope is the alias `javascriptWithScope`, which `type_name_of` does
            // not report: it calls both forms of code "javascript", which holds for code alone.
            let name = type_name_of(value);
            seen.insert(name);
            let name = if matches!(value, Bson::JavaScriptCodeWithScope(_)) {
                "javascriptWithScope"
            } else {
                name
            };
            let filter = parse(&doc! { "a": { "$type": name } })
                .unwrap_or_else(|e| panic!("{name} must parse: {e}"));
            assert!(
                matches(&filter, &doc! { "a": value.clone() }).unwrap(),
                "{name} must match itself"
            );
        }
        // `dbPointer` cannot be built through the public API; it is in the
        // table all the same, and parses.
        seen.insert("dbPointer");
        assert!(parse(&doc! { "a": { "$type": "dbPointer" } }).is_ok());
        let table: std::collections::BTreeSet<&str> = TYPE_NAMES.iter().copied().collect();
        assert_eq!(seen, table, "the alias table and the names values report must be one set");
        // And every name a code spells is in it.
        for code in [1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 16, 17, 18, 19, -1, 127] {
            let name = type_name_for_code(code).unwrap();
            assert!(table.contains(name.as_str()), "{name}");
        }
    }

    #[test]
    fn number_matches_the_four_numeric_types_and_nothing_else() {
        let q = doc! { "a": { "$type": "number" } };
        for numeric in [
            Bson::Int32(4),
            Bson::Int64(9_007_199_254_740_993),
            Bson::Double(2.5),
            Bson::Decimal128("1.25".parse().unwrap()),
        ] {
            assert!(hits(q.clone(), doc! { "a": numeric.clone() }), "{numeric:?}");
        }
        for other in [
            Bson::String("many".into()),
            Bson::Boolean(true),
            Bson::Null,
            Bson::Document(doc! { "n": 1 }),
        ] {
            assert!(!hits(q.clone(), doc! { "a": other.clone() }), "{other:?}");
        }
        // One level into an array, like every other `$type`: an element.
        assert!(hits(q.clone(), doc! { "a": [3, "boxed"] }));
        assert!(!hits(q.clone(), doc! { "a": [["deeper", 3]] }));
        assert!(!hits(q, doc! { "a": ["x", "y"] }));
    }

    #[test]
    fn number_is_the_same_filter_as_listing_the_four() {
        let by_alias = parse(&doc! { "a": { "$type": "number" } }).unwrap();
        let listed =
            parse(&doc! { "a": { "$type": ["int", "long", "double", "decimal"] } }).unwrap();
        for value in [
            Bson::Int32(1),
            Bson::Int64(1),
            Bson::Double(1.0),
            Bson::Decimal128("1".parse().unwrap()),
            Bson::String("1".into()),
            Bson::Boolean(false),
        ] {
            let d = doc! { "a": value };
            assert_eq!(matches(&by_alias, &d).unwrap(), matches(&listed, &d).unwrap(), "{d:?}");
        }
    }

    #[test]
    fn number_mixes_with_other_aliases_and_codes() {
        let q = doc! { "a": { "$type": ["number", "string"] } };
        assert!(hits(q.clone(), doc! { "a": 1 }));
        assert!(hits(q.clone(), doc! { "a": "x" }));
        assert!(!hits(q, doc! { "a": true }));
        // A code and the alias in one list.
        let q = doc! { "a": { "$type": [8, "number"] } };
        assert!(hits(q.clone(), doc! { "a": true }));
        assert!(hits(q, doc! { "a": 2.5 }));
        // Naming one of the four still means that one.
        assert!(!hits(doc! { "a": { "$type": "int" } }, doc! { "a": 1i64 }));
        assert!(!hits(doc! { "a": { "$type": "bool" } }, doc! { "a": 1 }));
    }

    #[test]
    fn an_unknown_regex_flag_is_refused_naming_it() {
        for flags in ["I", "g", "ix ", "l"] {
            let message = refused(doc! { "s": { "$regex": "s", "$options": flags } });
            assert!(message.contains("flag"), "{message}");
        }
        assert!(refused(doc! { "s": { "$regex": "s", "$options": "iI" } }).contains("'I'"));
        // The literal's own flags, and a `$options` beside a `$regex`, are checked too.
        refused(doc! { "s": { "$regex": literal("s", "g") } });
        refused(doc! { "s": { "$regex": "s", "$options": "I" } });
        refused(doc! { "s": { "$not": literal("s", "g") } });
    }

    #[test]
    fn the_five_regex_flags_and_none_are_accepted() {
        assert!(hits(doc! { "s": { "$regex": "^AB", "$options": "i" } }, doc! { "s": "abc" }));
        assert!(hits(doc! { "s": { "$regex": "a b", "$options": "x" } }, doc! { "s": "ab" }));
        assert!(hits(doc! { "s": { "$regex": "^b", "$options": "m" } }, doc! { "s": "a\nb" }));
        assert!(hits(doc! { "s": { "$regex": "a.b", "$options": "s" } }, doc! { "s": "a\nb" }));
        assert!(hits(doc! { "s": { "$regex": "^AB", "$options": "imsx" } }, doc! { "s": "abc" }));
        // `u` is accepted, as the reference accepts it, and changes nothing.
        assert!(hits(doc! { "s": { "$regex": "^ab", "$options": "u" } }, doc! { "s": "abc" }));
        assert!(hits(doc! { "s": { "$regex": "^AB", "$options": "imsxu" } }, doc! { "s": "abc" }));
        assert!(!hits(
            doc! { "s": { "$regex": "^\\d$", "$options": "u" } },
            doc! { "s": "\u{663}" }
        ));
        assert!(hits(doc! { "s": { "$regex": "^ab", "$options": "" } }, doc! { "s": "abc" }));
        assert!(hits(doc! { "s": { "$regex": "^ab", "$options": "" } }, doc! { "s": "abc" }));
    }

    #[test]
    fn regex_matches_strings() {
        assert!(hits(doc! { "s": { "$regex": "^ab" } }, doc! { "s": "abc" }));
        assert!(!hits(doc! { "s": { "$regex": "^ab" } }, doc! { "s": "xabc" }));
        // A non-string can never match a regex.
        assert!(!hits(doc! { "s": { "$regex": "1" } }, doc! { "s": 1 }));
    }

    #[test]
    fn regex_digit_word_and_space_classes_are_ascii() {
        // The reference's: `\\w` is not `é`, `\\d` not an Arabic-Indic digit, `\\s` not a
        // no-break space; case-insensitive matching is still Unicode.
        let on = |pattern: &str, text: &str| {
            hits(doc! { "s": { "$regex": pattern } }, doc! { "s": text })
        };
        assert!(on("^\\w+$", "cafe_9"));
        assert!(!on("^\\w+$", "café"));
        assert!(!on("^\\d$", "\u{663}"));
        assert!(on("^\\D$", "\u{663}"));
        assert!(!on("\\s", "\u{a0}"));
        assert!(on("^\\S$", "\u{a0}"));
        assert!(on("\\bx", "\u{e9}x"));
        assert!(hits(doc! { "s": { "$regex": "É", "$options": "i" } }, doc! { "s": "é" }));
        assert!(hits(doc! { "s": { "$regex": "k", "$options": "i" } }, doc! { "s": "\u{212a}" }));
    }

    #[test]
    fn a_possessive_quantifier_is_refused_in_every_place_a_pattern_is_written() {
        // The reference never gives back what `a*+` took; this engine would, so the
        // pattern is a `400` naming the construct, wherever it is written.
        for pattern in ["a*+a", "^a++$", "x?+", "x{1,3}+"] {
            let message = refused(doc! { "s": { "$regex": pattern } });
            assert!(message.contains("possessive quantifiers"), "{pattern}: {message}");
            assert!(message.contains(&format!("{pattern:?}")), "{message}");
        }
        refused(doc! { "s": { "$regex": literal("a*+a", "i") } });
        refused(doc! { "s": { "$not": literal("a++", "") } });
        refused(doc! { "$or": [{ "s": { "$regex": "ok" } }, { "t": { "$regex": "a*+" } }] });
        refused(doc! { "$jsonSchema": { "properties": { "s": { "pattern": "a*+a" } } } });
        // A group between the two quantifiers, and a lazy one, are patterns.
        parse(&doc! { "s": { "$regex": "(?:a*)+a" } }).unwrap();
        parse(&doc! { "s": { "$regex": "a+?a" } }).unwrap();
    }

    #[test]
    fn a_regex_written_as_a_fields_value_matches_as_a_pattern() {
        // The reference matches `{s: /a/}` against "aaab" as `$regex` does; only
        // `{s: {$eq: /a/}}` compares the regex as a value.
        let implicit = |re: Bson| doc! { "s": re };
        assert!(hits(implicit(literal("a", "")), doc! { "s": "aaab" }));
        assert!(hits(implicit(literal("^a+b$", "")), doc! { "s": "aaab" }));
        assert!(!hits(implicit(literal("^b", "")), doc! { "s": "aaab" }));
        assert!(!hits(implicit(literal("a", "")), doc! { "s": 5 }));
        assert!(!hits(implicit(literal("a", "")), doc! {}));
        // Its flags are the pattern's.
        assert!(hits(implicit(literal("^AAA", "i")), doc! { "s": "aaab" }));
        assert!(!hits(implicit(literal("^AAA", "")), doc! { "s": "aaab" }));
        // Over an array, any element matches, as `$regex` does.
        assert!(hits(implicit(literal("^c", "")), doc! { "s": ["a", "cat"] }));
        // The same under a dotted path, a nested `$and`, and an `$elemMatch`.
        assert!(hits(doc! { "a.s": literal("b", "") }, doc! { "a": { "s": "abc" } }));
        assert!(hits(doc! { "$and": [{ "s": literal("b", "") }] }, doc! { "s": "abc" }));
        assert!(hits(
            doc! { "xs": { "$elemMatch": { "s": literal("b", "") } } },
            doc! { "xs": [{ "s": "abc" }] }
        ));
        // `$eq` compares it as a value, so it is not a string match.
        assert!(!hits(doc! { "s": { "$eq": literal("a", "") } }, doc! { "s": "aaab" }));
        // The pattern is the same as `$regex` writes: one parse, one answer.
        assert_eq!(
            parse(&implicit(literal("^a", "i"))).unwrap(),
            parse(&doc! { "s": { "$regex": literal("^a", "i") } }).unwrap()
        );
        // The refusals are `$regex`'s: an invalid pattern, a possessive
        // quantifier and an unsupported construct.
        for pattern in ["(unclosed", "a*+a", "^a++$", r"(a)\1", "a(?=b)"] {
            refused(implicit(literal(pattern, "")));
            refused(doc! { "$or": [{ "t": 1 }, { "s": literal(pattern, "") }] });
        }
        // `$in` reads it as a pattern too (`tests/patterns_in_lists.rs`).
        assert!(hits(doc! { "s": { "$in": [literal("a", "")] } }, doc! { "s": "aaab" }));
    }

    #[test]
    fn regex_honours_sibling_options() {
        // $options is a modifier on $regex, not an operator in its own right;
        // parsing them independently would silently drop the flags.
        assert!(hits(doc! { "s": { "$regex": "^AB", "$options": "i" } }, doc! { "s": "abc" }));
        assert!(!hits(doc! { "s": { "$regex": "^AB" } }, doc! { "s": "abc" }));
    }

    #[test]
    fn an_invalid_regex_is_refused_naming_the_fault_in_every_place_one_is_written() {
        // A string pattern, a literal, a literal under `$not`, and each with
        // the kind of pattern the engine cannot use: an unclosed group, and a
        // backreference and a lookahead, which it does not support.
        for pattern in ["(unclosed", r"(a)\1", "a(?=b)"] {
            let message = refused(doc! { "s": { "$regex": pattern } });
            assert!(message.contains(&format!("{pattern:?}")), "{message}");
            refused(doc! { "s": { "$regex": pattern, "$options": "i" } });
            refused(doc! { "s": { "$regex": literal(pattern, "") } });
            refused(doc! { "s": { "$regex": literal(pattern, "i") } });
            refused(doc! { "s": { "$not": literal(pattern, "") } });
        }
        // The reason is in the message, and only its last line.
        let message = refused(doc! { "s": { "$regex": "(unclosed" } });
        assert!(message.contains("unclosed group") && !message.contains('\n'), "{message}");
        // A pattern that compiles is untouched.
        assert!(hits(doc! { "s": { "$regex": "^a(b|c)+$" } }, doc! { "s": "abcb" }));
    }

    #[test]
    fn a_regex_as_the_operand_of_ne_is_refused() {
        for shape in [
            literal("abc", ""),
            literal("^a", "i"),
            Bson::Document(doc! { "$regex": "abc" }),
            Bson::Document(doc! { "$regex": "abc", "$options": "i" }),
            Bson::Document(doc! { "$regularExpression": { "pattern": "abc", "options": "" } }),
        ] {
            for q in [
                doc! { "s": { "$ne": shape.clone() } },
                doc! { "s": { "$not": { "$ne": shape.clone() } } },
                doc! { "s": { "$elemMatch": { "$ne": shape.clone() } } },
            ] {
                let message = refused(q.clone());
                assert!(
                    message.starts_with("$ne cannot take a regular expression")
                        && message.contains("$not"),
                    "{q}: {message}"
                );
            }
        }
        // Any other document is still a value to `$ne`, and `$eq` still
        // compares a regex as a value.
        let d = doc! { "s": { "$regex": "x", "other": 1 }, "r": literal("abc", "") };
        assert!(!hits(doc! { "s": { "$ne": { "$regex": "x", "other": 1 } } }, d.clone()));
        assert!(hits(doc! { "s": { "$ne": { "a": 1 } } }, d.clone()));
        assert!(hits(doc! { "r": { "$eq": literal("abc", "") } }, d));
    }

    #[test]
    fn an_all_of_elem_matches_needs_an_element_for_each() {
        // Every member is an `$elemMatch`: the field holds an element for each (the
        // recording is in `tests/patterns_in_lists.rs`).
        let d = doc! { "items": [ { "qty": 5, "sku": "b" }, { "qty": 1, "sku": "a" } ] };
        assert!(hits(
            doc! { "items": { "$all": [ { "$elemMatch": { "qty": 5 } }, { "$elemMatch": { "sku": "a" } } ] } },
            d.clone()
        ));
        assert!(!hits(
            doc! { "items": { "$all": [ { "$elemMatch": { "qty": 5 } }, { "$elemMatch": { "sku": "z" } } ] } },
            d.clone()
        ));
        // A document with another key beside `$elemMatch` is a value.
        let odd = doc! { "items": [ { "$elemMatch": { "qty": 5 }, "x": 1 } ] };
        assert!(hits(
            doc! { "items": { "$all": [ { "$elemMatch": { "qty": 5 }, "x": 1 } ] } },
            odd
        ));
        // A list of `$elemMatch` and anything else is refused, as the reference refuses it.
        for q in [
            doc! { "items": { "$all": [ { "$elemMatch": { "qty": 5 } }, 2 ] } },
            doc! { "items": { "$all": [ { "$elemMatch": { "qty": 5 } }, { "qty": 5 } ] } },
            doc! { "items": { "$all": [ { "$elemMatch": { "qty": 5 } }, literal("x", "") ] } },
            doc! { "items": { "$not": { "$all": [ { "$elemMatch": { "qty": 5 } }, "plain" ] } } },
        ] {
            assert_eq!(refused(q.clone()), "$all/$elemMatch has to be consistent", "{q}");
        }
        for q in [
            doc! { "items": { "$all": [ "plain", { "$elemMatch": { "qty": 5 } } ] } },
            doc! { "items": { "$all": [ 1, { "$elemMatch": { "qty": 5 } } ] } },
        ] {
            assert_eq!(refused(q.clone()), "no $ expressions in $all", "{q}");
        }
    }

    #[test]
    fn in_still_compares_documents_that_are_not_regex_shaped() {
        // A stored document may hold a key beginning with `$`: `$eq` of the whole document finds
        // it, and an `$in` or `$nin` member with a `$`-led key is refused (q7s3f0299), a regex
        // in one of its shapes excepted.
        let d =
            doc! { "s": { "$regex": "x", "other": 1 }, "t": { "$options": "i" }, "u": { "a": 1 } };
        for q in [
            doc! { "s": { "$in": [ { "$regex": "x", "other": 1 } ] } },
            doc! { "t": { "$nin": [ { "$options": "i" } ] } },
            doc! { "t": { "$in": [ 1, { "$gt": 1 } ] } },
        ] {
            let message = refused(q.clone());
            assert!(message.contains("cannot nest $ under"), "{message}");
        }
        for q in [
            doc! { "s": { "$eq": { "$regex": "x", "other": 1 } } },
            doc! { "t": { "$eq": { "$options": "i" } } },
            doc! { "u": { "$in": [ { "a": 1 }, "abc" ] } },
            doc! { "u": { "$all": [ { "a": 1 } ] } },
        ] {
            assert!(hits(q.clone(), d.clone()), "{q} must match {d}");
        }
        assert!(!hits(doc! { "u": { "$nin": [ { "a": 1 } ] } }, d.clone()));
        // A regex is still an ordinary value to `$eq`, as it is written directly
        // as a field's value.
        assert!(hits(
            doc! { "r": { "$eq": literal("abc", "") } },
            doc! { "r": literal("abc", "") }
        ));
    }

    #[test]
    fn the_pattern_itself_refuses_an_unknown_flag_naming_it() {
        // `RegexPattern::new` is the check a `$regex` meets, whether the flag
        // came from `$options` or a literal; a lone `$options` has its own.
        for flag in ['z', 'I', 'g'] {
            match RegexPattern::new("a", &format!("i{flag}")) {
                Err(Error::InvalidQuery(message)) => assert_eq!(
                    message,
                    format!("unknown $regex flag {flag:?}; the flags are i, m, s, x and u")
                ),
                other => panic!("flag {flag:?} must be refused, got {other:?}"),
            }
        }
    }

    /// `n` distinct `$regex` clauses on `s` under one `$or`.
    fn or_of(n: usize, pattern: impl Fn(usize) -> String) -> Document {
        let clauses: Vec<Bson> =
            (0..n).map(|i| Bson::Document(doc! { "s": { "$regex": pattern(i) } })).collect();
        doc! { "$or": clauses }
    }

    #[test]
    fn a_pattern_compiling_past_the_one_pattern_limit_is_refused_naming_it() {
        // A Unicode word class is some 55 KiB compiled; twenty of them fit
        // in 1 MiB and a hundred do not. `regex`'s own limit, 10 MiB, let
        // two hundred and nine through at 11 MiB held for the life of the
        // request. (`\w` itself is ASCII and compiles small.)
        let w = kimmy_core::regex::UNICODE_WORD_CLASS;
        for pattern in [format!("{w}{{100}}"), format!("{w}{{209}}"), r"(?i)\p{L}{30}".to_string()]
        {
            let message = refused(doc! { "s": { "$regex": pattern.as_str() } });
            assert!(
                message.contains(&format!("$regex pattern {pattern:?} cannot be used"))
                    && message.contains("more than 1 MiB, the limit for one pattern"),
                "{message}"
            );
        }
        for pattern in
            [format!("{w}{{20}}"), "[a-z]{50}".to_string(), r"^\w+@\w+\.com$".to_string()]
        {
            parse(&doc! { "s": { "$regex": pattern.as_str(), "$options": "i" } }).unwrap();
        }
        // `\w{209}` is 209 ASCII classes, a few kilobytes.
        parse(&doc! { "s": { "$regex": r"\w{209}" } }).unwrap();
    }

    #[test]
    fn one_filter_holds_at_most_thirty_two_regex_conditions() {
        parse(&or_of(REGEX_CONDITIONS_LIMIT, |i| format!("^a{i}"))).unwrap();
        let message = refused(or_of(REGEX_CONDITIONS_LIMIT + 1, |i| format!("^a{i}")));
        assert!(message.contains("at most 32 $regex conditions"), "{message}");
        // Wherever they are written: under `$not` and inside `$elemMatch` too.
        let mut q = or_of(REGEX_CONDITIONS_LIMIT, |i| format!("^a{i}"));
        q.insert("t", doc! { "$not": literal("x", "") });
        refused(q);
        let mut q = or_of(REGEX_CONDITIONS_LIMIT, |i| format!("^a{i}"));
        q.insert("u", doc! { "$elemMatch": { "v": { "$regex": "y" } } });
        refused(q);
        // The budget is the filter's, not the thread's: the next one starts
        // from nothing, and a pattern built outside a parse is not counted.
        parse(&or_of(REGEX_CONDITIONS_LIMIT, |i| format!("^a{i}"))).unwrap();
        for i in 0..=REGEX_CONDITIONS_LIMIT {
            RegexPattern::new(&format!("^a{i}"), "").unwrap();
        }
    }

    #[test]
    fn one_filter_holds_at_most_two_mib_of_compiled_patterns() {
        // Each Unicode word class repeated 20 times compiles to just over 1 MiB:
        // one fits, two do not. Repeated 12 times it is about 0.64 MiB: three
        // fit, four do not.
        let w = kimmy_core::regex::UNICODE_WORD_CLASS;
        let pattern = |i: usize| format!("{w}{{20}}{i}");
        parse(&or_of(1, pattern)).unwrap();
        let message = refused(or_of(2, pattern));
        assert!(
            message.contains("compile to more than 2 MiB together, the limit for one filter")
                && message.contains(&format!("{:?} is the one past it", pattern(1))),
            "{message}"
        );
        let pattern = |i: usize| format!("{w}{{12}}{i}");
        parse(&or_of(3, pattern)).unwrap();
        refused(or_of(4, pattern));
        // The reviewer's shape: forty patterns of 11 MiB each, 446 MiB held,
        // from a 1.4 KB filter. Refused at the first.
        refused(or_of(40, |_| format!("{w}{{209}}")));
    }

    #[test]
    fn a_regex_condition_cannot_be_built_with_an_unchecked_flag_or_pattern() {
        // `Condition` is a public type, and a regex condition built by hand
        // used to carry an unchecked flag to the matcher, which had to read it
        // as a no-match. Its pattern is now built only through the same check
        // the parser makes.
        for (pattern, options) in [("a", "z"), ("a", "I"), ("(unclosed", ""), ("(?=a)", "")] {
            assert!(
                matches!(RegexPattern::new(pattern, options), Err(Error::InvalidQuery(_))),
                "{pattern:?} under {options:?} must be refused"
            );
        }
        let re = RegexPattern::new("^a", "i").unwrap();
        let filter = Filter::Field { path: "s".into(), conditions: vec![Condition::Regex(re)] };
        assert!(matches(&filter, &doc! { "s": "Abc" }).unwrap());
    }

    #[test]
    fn regex_conditions_compare_by_pattern_and_flags() {
        let re = |p: &str, o: &str| RegexPattern::new(p, o).unwrap();
        assert_eq!(re("^a", "i"), re("^a", "i"));
        assert_ne!(re("^a", "i"), re("^a", ""));
        assert_ne!(re("^a", "i"), re("^b", "i"));
        // One filter parsed twice is equal to itself, compiled programs and all.
        let q = doc! { "s": { "$regex": literal("^a", "i") } };
        assert_eq!(parse(&q).unwrap(), parse(&q).unwrap());
        assert_ne!(
            parse(&q).unwrap(),
            parse(&doc! { "s": { "$regex": literal("^a", "") } }).unwrap()
        );
        // A clone shares the compiled program and still matches.
        let cloned = re("^a", "i").clone();
        assert!(
            cloned.is_match("AB").unwrap() && cloned.pattern() == "^a" && cloned.options() == "i"
        );
        // The debug form names the pattern and flags, not the program.
        assert_eq!(
            format!("{:?}", re("^a", "i")),
            r#"RegexPattern { pattern: "^a", options: "i" }"#
        );
    }

    #[test]
    fn a_regex_is_compiled_once_at_parse_and_never_while_matching() {
        // Every shape a `$regex` reaches the matcher in: on a field, on a
        // nested path through an array, beside `$options`, as a literal, under
        // `$not`, inside an `$elemMatch` over documents and over scalars, and
        // in an `$or` branch.
        let queries = [
            doc! { "s": { "$regex": "^a.*z$" } },
            doc! { "s": { "$regex": "^A", "$options": "i" } },
            doc! { "s": { "$regex": literal("b+", "") } },
            doc! { "tags": { "$regex": "^t[0-3]$" } },
            doc! { "items.name": { "$regex": "x$" } },
            doc! { "s": { "$not": literal("^a", "") } },
            doc! { "s": { "$not": { "$regex": "^a", "$options": "i" } } },
            doc! { "items": { "$elemMatch": { "name": { "$regex": "^n" } } } },
            doc! { "tags": { "$elemMatch": { "$regex": "1$" } } },
            doc! { "$or": [ { "s": { "$regex": "q" } }, { "n": 3 } ] },
        ];
        let docs: Vec<Document> = (0..200)
            .map(|i| {
                doc! {
                    "_id": i,
                    "s": if i % 2 == 0 { format!("a{i}z") } else { format!("b{i}") },
                    "n": i % 5,
                    "tags": ["x", format!("t{}", i % 7)],
                    "items": [ { "name": format!("n{i}x") }, { "name": "other" } ],
                }
            })
            .collect();
        for q in queries {
            let before = regex_compilations();
            let filter = parse(&q).unwrap();
            assert_eq!(regex_compilations() - before, 1, "{q} compiles its pattern once at parse");

            let before = regex_compilations();
            let mut hits = 0;
            for d in &docs {
                hits += usize::from(matches(&filter, d).unwrap());
            }
            // Cloning a filter compiles nothing either.
            let copy = filter.clone();
            hits += usize::from(matches(&copy, &docs[0]).unwrap());
            assert_eq!(
                regex_compilations() - before,
                0,
                "{q} compiled a regex while matching {} documents",
                docs.len()
            );
            assert!(hits > 0, "premise: {q} matched something");
        }
    }

    #[test]
    fn options_must_be_a_string() {
        for options in [Bson::Int32(1), Bson::Boolean(true), Bson::Null, Bson::Array(vec![])] {
            let message = refused(doc! { "s": { "$regex": "a", "$options": options.clone() } });
            assert!(message.contains("$options requires a string"), "{message}");
            // Alone, and beside a literal, it is refused the same way.
            refused(doc! { "s": { "$options": options.clone() } });
            refused(doc! { "s": { "$regex": literal("a", ""), "$options": options } });
        }
    }

    // -----------------------------------------------------------------------
    // Parse errors
    // -----------------------------------------------------------------------

    #[test]
    fn unknown_operators_are_rejected() {
        assert!(parse(&doc! { "a": { "$nope": 1 } }).is_err());
        assert!(parse(&doc! { "$nope": [] }).is_err());
    }

    #[test]
    fn malformed_logical_operators_are_rejected() {
        assert!(parse(&doc! { "$and": 1 }).is_err());
        assert!(parse(&doc! { "$and": [] }).is_err());
        assert!(parse(&doc! { "$or": [1, 2] }).is_err());
    }

    #[test]
    fn mixing_operators_and_fields_is_rejected() {
        // Silently picking one reading would make the query mean something the
        // author did not write.
        assert!(parse(&doc! { "a": { "$gt": 1, "plain": 2 } }).is_err());
    }

    #[test]
    fn top_level_not_is_rejected_with_a_useful_message() {
        let err = parse(&doc! { "$not": { "a": 1 } }).unwrap_err().to_string();
        assert!(err.contains("$not"), "unhelpful error: {err}");
    }

    /// `$not` takes operators. A document with none was read as an equality on a whole
    /// document, so `{$not: {score: 8}}` matched nearly everything: refused now.
    #[test]
    fn not_with_a_document_that_has_no_operator_is_refused() {
        for filter in [
            doc! { "r": { "$not": { "score": 8 } } },
            doc! { "r": { "$not": { "score": 8, "item": "B" } } },
            doc! { "r": { "$not": { "a.b": 1 } } },
        ] {
            let err = parse(&filter).unwrap_err().to_string();
            assert!(
                err.contains("$not takes operators")
                    && err.contains("$ne")
                    && err.contains("$elemMatch")
                    && err.contains("{\"r.score\": {$ne: 8}}"),
                "{filter}: {err}"
            );
        }
        // The operator forms are unchanged, a regex too, and `$elemMatch` says what was meant.
        assert!(hits(
            doc! { "r": { "$not": { "$elemMatch": { "score": 8 } } } },
            doc! { "r": [{ "score": 1 }] }
        ));
        assert!(!hits(
            doc! { "r": { "$not": { "$elemMatch": { "score": 8 } } } },
            doc! { "r": [{ "score": 8 }] }
        ));
        assert!(hits(doc! { "n": { "$not": { "$ne": 5 } } }, doc! { "n": 5 }));
        assert!(parse(&doc! { "s": { "$not": { "$regex": "a" } } }).is_ok());
        // The empty document is a document with no operator too.
        assert!(
            parse(&doc! { "r": { "$not": {} } })
                .unwrap_err()
                .to_string()
                .contains("$not takes operators")
        );
        // A mix of operator and plain keys is refused by the parser of the conditions.
        assert!(parse(&doc! { "r": { "$not": { "$gt": 1, "score": 8 } } }).is_err());
    }

    #[test]
    fn nested_paths_match_through_documents_and_arrays() {
        assert!(hits(doc! { "a.b": 1 }, doc! { "a": { "b": 1 } }));
        assert!(hits(doc! { "a.b": 2 }, doc! { "a": [ { "b": 1 }, { "b": 2 } ] }));
        assert!(hits(doc! { "a.0": 10 }, doc! { "a": [10, 20] }));
    }

    // -----------------------------------------------------------------------
    // $mod
    // -----------------------------------------------------------------------

    #[test]
    fn mod_matches_a_remainder() {
        assert!(hits(doc! { "n": { "$mod": [4, 0] } }, doc! { "n": 8 }));
        assert!(!hits(doc! { "n": { "$mod": [4, 0] } }, doc! { "n": 9 }));
        assert!(hits(doc! { "n": { "$mod": [4, 1] } }, doc! { "n": 9i64 }));
        assert!(hits(doc! { "n": { "$mod": [4i64, 1i64] } }, doc! { "n": 9 }));
    }

    #[test]
    fn mod_truncates_doubles_toward_zero_on_both_sides() {
        // 8.5 becomes 8, and a double operand becomes its integer part.
        assert!(hits(doc! { "n": { "$mod": [4, 0] } }, doc! { "n": 8.5 }));
        assert!(hits(doc! { "n": { "$mod": [4.9, 0.7] } }, doc! { "n": 8 }));
        assert!(hits(doc! { "n": { "$mod": [4, -3] } }, doc! { "n": -7.9 }));
    }

    #[test]
    fn mod_remainder_keeps_the_dividends_sign() {
        // -7 = 3 * -2 + -1, as in C and MongoDB, not -7 = 3 * -3 + 2.
        assert!(hits(doc! { "n": { "$mod": [3, -1] } }, doc! { "n": -7 }));
        assert!(!hits(doc! { "n": { "$mod": [3, 2] } }, doc! { "n": -7 }));
        // A negative divisor leaves the sign with the dividend too.
        assert!(hits(doc! { "n": { "$mod": [-3, 1] } }, doc! { "n": 7 }));
    }

    #[test]
    fn mod_never_matches_a_non_number() {
        assert!(!hits(doc! { "n": { "$mod": [4, 0] } }, doc! { "n": "8" }));
        assert!(!hits(doc! { "n": { "$mod": [4, 0] } }, doc! { "n": Bson::Null }));
        assert!(!hits(doc! { "n": { "$mod": [4, 0] } }, doc! { "other": 8 }));
        assert!(!hits(doc! { "n": { "$mod": [4, 0] } }, doc! { "n": f64::NAN }));
        // But `$not` inverts it, so a non-number then matches.
        assert!(hits(doc! { "n": { "$not": { "$mod": [4, 0] } } }, doc! { "n": "8" }));
    }

    #[test]
    fn mod_applies_to_array_elements() {
        // Element-wise, like the comparison operators.
        assert!(hits(doc! { "n": { "$mod": [5, 0] } }, doc! { "n": [1, 10, 3] }));
        assert!(!hits(doc! { "n": { "$mod": [5, 0] } }, doc! { "n": [1, 11, 3] }));
        assert!(hits(doc! { "n": { "$mod": [5, 0] } }, doc! { "n": [1, "x", 15] }));
    }

    #[test]
    fn mod_does_not_overflow_on_the_smallest_integer() {
        assert!(hits(doc! { "n": { "$mod": [-1, 0] } }, doc! { "n": i64::MIN }));
    }

    #[test]
    fn mod_rejects_a_zero_divisor_and_a_malformed_argument() {
        let zero = parse(&doc! { "n": { "$mod": [0, 1] } }).unwrap_err().to_string();
        assert!(zero.contains("divisor"), "unhelpful error: {zero}");
        // 0.4 truncates to 0 and is refused for the same reason.
        assert!(parse(&doc! { "n": { "$mod": [0.4, 1] } }).is_err());
        assert!(parse(&doc! { "n": { "$mod": 4 } }).is_err());
        assert!(parse(&doc! { "n": { "$mod": [4] } }).is_err());
        assert!(parse(&doc! { "n": { "$mod": [4, 0, 1] } }).is_err());
        assert!(parse(&doc! { "n": { "$mod": ["4", 0] } }).is_err());
        assert!(parse(&doc! { "n": { "$mod": [4, f64::NAN] } }).is_err());
        assert!(parse(&doc! { "n": { "$mod": [4, 1.0e19] } }).is_err());
    }

    // -----------------------------------------------------------------------
    // $expr
    // -----------------------------------------------------------------------

    #[test]
    fn expr_compares_two_fields_of_the_same_document() {
        // The case no other filter operator can express: the right-hand side
        // is a field, not a constant.
        let q = doc! { "$expr": { "$gt": ["$spent", "$budget"] } };
        assert!(hits(q.clone(), doc! { "spent": 120, "budget": 100 }));
        assert!(!hits(q.clone(), doc! { "spent": 80, "budget": 100 }));
        assert!(!hits(q, doc! { "spent": 100, "budget": 100 }));
    }

    #[test]
    fn expr_evaluates_arithmetic() {
        let q = doc! { "$expr": { "$gt": [ { "$multiply": ["$qty", "$price"] }, 100 ] } };
        assert!(hits(q.clone(), doc! { "qty": 3, "price": 40 }));
        assert!(!hits(q.clone(), doc! { "qty": 2, "price": 40 }));
        // Integer times double is a double, and 2.5 * 50 is over the line.
        assert!(hits(q, doc! { "qty": 2.5, "price": 50 }));
    }

    #[test]
    fn expr_reads_a_missing_field_as_null() {
        // Null is what the expression language makes of absence, so the same
        // null rules apply: it equals null, and arithmetic on it is null,
        // which is not greater than anything.
        assert!(hits(doc! { "$expr": { "$eq": ["$a", Bson::Null] } }, doc! { "b": 1 }));
        assert!(hits(doc! { "$expr": { "$eq": ["$a", Bson::Null] } }, doc! { "a": Bson::Null }));
        assert!(!hits(doc! { "$expr": { "$eq": ["$a", Bson::Null] } }, doc! { "a": 1 }));
        assert!(!hits(doc! { "$expr": { "$gt": [ { "$add": ["$a", 1] }, 0 ] } }, doc! { "b": 1 }));
        // Two missing fields are equal to each other.
        assert!(hits(doc! { "$expr": { "$eq": ["$a", "$b"] } }, doc! { "c": 1 }));
    }

    #[test]
    fn expr_comparisons_use_the_canonical_order_not_type_groups() {
        // The one place a filter document compares across type groups: the
        // expression language ranks null below numbers below strings, so a
        // missing field is *less than* zero here. `{a: {$lt: 0}}` would not
        // match either document — and that contrast is documented.
        assert!(hits(doc! { "$expr": { "$lt": ["$a", 0] } }, doc! { "b": 1 }));
        assert!(hits(doc! { "$expr": { "$gt": ["$a", 1] } }, doc! { "a": "text" }));
        assert!(!hits(doc! { "a": { "$gt": 1 } }, doc! { "a": "text" }));
    }

    #[test]
    fn expr_does_not_match_array_elements() {
        // A filter comparison looks inside an array; an expression compares
        // the array itself. `{n: 5}` finds the element, `$expr` does not.
        assert!(hits(doc! { "n": 5 }, doc! { "n": [1, 5, 9] }));
        assert!(!hits(doc! { "$expr": { "$eq": ["$n", 5] } }, doc! { "n": [1, 5, 9] }));
        // And the array as a whole ranks *above* every number in the
        // canonical order, so the two readings can disagree in either
        // direction: the filter finds 1 below 100, the expression does not.
        assert!(hits(doc! { "n": { "$lt": 100 } }, doc! { "n": [1, 5, 9] }));
        assert!(!hits(doc! { "$expr": { "$lt": ["$n", 100] } }, doc! { "n": [1, 5, 9] }));
        // Whole-array equality is element by element, in order.
        assert!(hits(doc! { "$expr": { "$eq": ["$n", [1, 5, 9]] } }, doc! { "n": [1, 5, 9] }));
        assert!(!hits(doc! { "$expr": { "$eq": ["$n", [9, 5, 1]] } }, doc! { "n": [1, 5, 9] }));
    }

    #[test]
    fn expr_applies_truthiness_to_a_bare_field_reference() {
        let q = doc! { "$expr": "$active" };
        assert!(hits(q.clone(), doc! { "active": true }));
        assert!(hits(q.clone(), doc! { "active": 1 }));
        assert!(hits(q.clone(), doc! { "active": "yes" }));
        // The empty string and the empty array are truthy, as in MongoDB.
        assert!(hits(q.clone(), doc! { "active": "" }));
        assert!(hits(q.clone(), doc! { "active": [] }));
        assert!(!hits(q.clone(), doc! { "active": false }));
        assert!(!hits(q.clone(), doc! { "active": 0 }));
        assert!(!hits(q.clone(), doc! { "active": 0.0 }));
        assert!(!hits(q.clone(), doc! { "active": Bson::Null }));
        assert!(!hits(q, doc! { "other": 1 }));
    }

    #[test]
    fn a_stored_decimal128_zero_is_false_in_expr_and_as_an_exists_flag() {
        let dec = |text: &str| Bson::Decimal128(text.parse().unwrap());
        let q = doc! { "$expr": "$active" };
        for zero in ["0", "-0", "0.000", "0E-6176"] {
            assert!(!hits(q.clone(), doc! { "active": dec(zero) }), "{zero}");
            // `$exists` reads its argument by the same rule: a zero asks for
            // absence.
            assert!(hits(doc! { "a": { "$exists": dec(zero) } }, doc! { "b": 1 }), "{zero}");
            assert!(!hits(doc! { "a": { "$exists": dec(zero) } }, doc! { "a": 1 }), "{zero}");
        }
        for other in ["1", "-0.001", "NaN", "Infinity"] {
            assert!(hits(q.clone(), doc! { "active": dec(other) }), "{other}");
            assert!(hits(doc! { "a": { "$exists": dec(other) } }, doc! { "a": 1 }), "{other}");
        }
    }

    #[test]
    fn expr_reads_the_field_paths_inside_an_array() {
        // ADR-215: `["$a", "$b"]` is the two fields' values, not two strings.
        let q = doc! { "$expr": { "$in": ["$x", ["$a", "$b"]] } };
        assert!(hits(q.clone(), doc! { "x": 2, "a": 1, "b": 2 }));
        assert!(!hits(q.clone(), doc! { "x": 3, "a": 1, "b": 2 }));
        assert!(!hits(q, doc! { "x": "$a", "a": 1, "b": 2 }));
        // `$literal` keeps the strings.
        let q = doc! { "$expr": { "$in": ["$x", { "$literal": ["$a"] }] } };
        assert!(hits(q.clone(), doc! { "x": "$a", "a": 1 }));
        assert!(!hits(q, doc! { "x": 1, "a": 1 }));
    }

    #[test]
    fn expr_accepts_a_literal() {
        assert!(hits(doc! { "$expr": true }, doc! {}));
        assert!(!hits(doc! { "$expr": false }, doc! { "a": 1 }));
    }

    #[test]
    fn expr_nests_inside_logical_operators_and_beside_fields() {
        let d = doc! { "spent": 120, "budget": 100, "status": "open" };
        let q = doc! { "$or": [ { "status": "closed" }, { "$expr": { "$gt": ["$spent", "$budget"] } } ] };
        assert!(hits(q.clone(), d.clone()));
        assert!(!hits(q, doc! { "spent": 80, "budget": 100, "status": "open" }));

        // Top-level siblings are implicitly `$and`-ed, `$expr` included.
        let q = doc! { "status": "open", "$expr": { "$gt": ["$spent", "$budget"] } };
        assert!(hits(q.clone(), d.clone()));
        assert!(!hits(q, doc! { "spent": 120, "budget": 100, "status": "closed" }));

        let q = doc! { "$nor": [ { "$expr": { "$gt": ["$spent", "$budget"] } } ] };
        assert!(!hits(q.clone(), d));
        assert!(hits(q, doc! { "spent": 80, "budget": 100 }));

        // Negation is the expression language's own `$not`.
        let q = doc! { "$expr": { "$not": [ { "$gt": ["$spent", "$budget"] } ] } };
        assert!(hits(q, doc! { "spent": 80, "budget": 100 }));
    }

    #[test]
    fn expr_inside_elem_match_sees_the_element() {
        // The document form of `$elemMatch` is an ordinary filter over each
        // element, so an expression there reads the element's fields.
        let q = doc! { "lines": { "$elemMatch": { "$expr": { "$gt": ["$qty", "$min"] } } } };
        assert!(hits(
            q.clone(),
            doc! { "lines": [ { "qty": 1, "min": 5 }, { "qty": 9, "min": 5 } ] }
        ));
        assert!(!hits(q.clone(), doc! { "lines": [ { "qty": 1, "min": 5 } ] }));
        // A scalar element has no fields for the expression to read.
        assert!(!hits(q, doc! { "lines": [1, 2, 3] }));
    }

    /// `$$ROOT` was a parse-time refusal in a filter until the expression scope
    /// (ADR-105) bound it everywhere. It names whatever document the filter is
    /// being applied to — which inside `$elemMatch` is the element, not the
    /// document that contains it.
    #[test]
    fn expr_reads_the_document_under_consideration_through_root() {
        let q = doc! { "$expr": { "$gt": ["$$ROOT.spent", "$budget"] } };
        assert!(hits(q.clone(), doc! { "spent": 120, "budget": 100 }));
        assert!(!hits(q, doc! { "spent": 80, "budget": 100 }));

        let q = doc! { "lines": { "$elemMatch": { "$expr": { "$gt": ["$$ROOT.qty", 5] } } } };
        assert!(hits(q.clone(), doc! { "qty": 0, "lines": [ { "qty": 9 } ] }));
        assert!(!hits(q, doc! { "qty": 9, "lines": [ { "qty": 1 } ] }));
    }

    /// The evaluation error for `query` against `d`, as every caller gets it.
    fn unevaluable(query: Document, d: Document) -> String {
        let filter = parse(&query).unwrap_or_else(|e| panic!("parse failed: {e}"));
        match matches(&filter, &d) {
            Ok(answer) => panic!("{query} on {d} answered {answer}, expected an error"),
            Err(e) => e.to_string(),
        }
    }

    #[test]
    fn expr_fails_on_a_type_violation_rather_than_not_matching() {
        // Adding to a string has no value, so the clause has no truth value:
        // read as false, the document looked like one that did not qualify.
        let q = doc! { "$expr": { "$gt": [ { "$add": ["$qty", 1] }, 10 ] } };
        assert_eq!(
            unevaluable(q.clone(), doc! { "_id": 3, "qty": "twelve" }),
            "invalid query: $expr cannot be evaluated for the document with _id 3: $add needs \
             numbers, found a string"
        );
        // Without an `_id` (a pipeline's derived document) it says no more.
        assert_eq!(
            unevaluable(q.clone(), doc! { "qty": "twelve" }),
            "invalid query: $expr cannot be evaluated: $add needs numbers, found a string"
        );
        // A clean false is still a document that does not match, and null
        // still propagates through arithmetic rather than failing.
        let filter = parse(&q).unwrap();
        assert!(!matches(&filter, &doc! { "_id": 1, "qty": 5 }).unwrap());
        assert!(matches(&filter, &doc! { "_id": 2, "qty": 12 }).unwrap());
        assert!(!matches(&filter, &doc! { "_id": 4 }).unwrap());
        assert!(!matches(&filter, &doc! { "_id": 5, "qty": Bson::Null }).unwrap());
    }

    #[test]
    fn expr_errors_wherever_the_evaluation_reaches_it() {
        let bad = doc! { "$add": ["$qty", 1] };
        let d = || doc! { "_id": 1, "status": "open", "qty": "x" };
        for q in [
            doc! { "$expr": { "$gt": [bad.clone(), 0] } },
            doc! { "status": "open", "$expr": { "$gt": [bad.clone(), 0] } },
            doc! { "$or": [ { "status": "closed" }, { "$expr": { "$gt": [bad.clone(), 0] } } ] },
            doc! { "$nor": [ { "$expr": { "$gt": [bad.clone(), 0] } } ] },
            doc! { "$and": [ { "$expr": { "$gt": [bad.clone(), 0] } } ] },
            // `$cond` evaluates only the branch it takes; this one takes it.
            doc! { "$expr": { "$cond": [true, bad.clone(), false] } },
        ] {
            let err = unevaluable(q.clone(), d());
            assert!(err.contains("$add needs numbers, found a string"), "{q}: {err}");
        }
        // Inside `$elemMatch` the expression reads the element, and an element
        // it cannot be evaluated against fails the request the same way.
        let q = doc! { "lines": { "$elemMatch": { "$expr": { "$gt": [bad.clone(), 0] } } } };
        let err = unevaluable(q, doc! { "_id": 2, "lines": [ { "qty": -5 }, { "qty": "x" } ] });
        assert!(err.contains("_id 2") && err.contains("$add needs numbers"), "{err}");
        let q =
            doc! { "a": { "$not": { "$elemMatch": { "$expr": { "$gt": [bad.clone(), 0] } } } } };
        assert!(unevaluable(q, doc! { "a": [ { "qty": "x" } ] }).contains("$add"));
    }

    #[test]
    fn a_clause_that_decides_the_answer_spares_an_expression_that_cannot_be_evaluated() {
        // A document fails only when its answer depends on the expression: a
        // false clause of an `$and`, or a true branch of an `$or`, decides it
        // whatever the expression would have said, and wherever it is written.
        let bad = doc! { "$gt": [ { "$add": ["$qty", 1] }, 0 ] };
        let d = doc! { "_id": 1, "status": "open", "qty": "x" };
        let answer = |q: Document| matches(&parse(&q).unwrap(), &d).unwrap();
        for (q, expected) in [
            (doc! { "status": "closed", "$expr": bad.clone() }, false),
            (doc! { "$expr": bad.clone(), "status": "closed" }, false),
            (doc! { "$and": [ { "$expr": bad.clone() }, { "status": "closed" } ] }, false),
            (doc! { "$or": [ { "status": "open" }, { "$expr": bad.clone() } ] }, true),
            (doc! { "$or": [ { "$expr": bad.clone() }, { "status": "open" } ] }, true),
            (doc! { "$nor": [ { "$expr": bad.clone() }, { "status": "open" } ] }, false),
            // Between two expressions, the one that can be evaluated decides.
            (doc! { "$and": [ { "$expr": bad.clone() }, { "$expr": false } ] }, false),
            (doc! { "$or": [ { "$expr": bad.clone() }, { "$expr": true } ] }, true),
            // `$cond` evaluates only the branch it takes.
            (doc! { "$expr": { "$cond": [false, { "$add": ["$qty", 1] }, false] } }, false),
        ] {
            assert_eq!(answer(q.clone()), expected, "{q}");
        }
        // An element that matches decides an `$elemMatch`, whichever element
        // could not be evaluated, and in either order.
        let q = doc! { "lines": { "$elemMatch": { "$expr": bad.clone() } } };
        let filter = parse(&q).unwrap();
        for lines in [
            bson::bson!([{ "qty": "x" }, { "qty": 5 }]),
            bson::bson!([{ "qty": 5 }, { "qty": "x" }]),
        ] {
            assert!(matches(&filter, &doc! { "lines": lines.clone() }).unwrap(), "{lines}");
        }
        // Inside `$elemMatch` too, a cheap condition decides first.
        let q = doc! { "lines": { "$elemMatch": { "$expr": bad.clone(), "sku": "z" } } };
        let d = doc! { "lines": [ { "sku": "a", "qty": "x" } ] };
        assert!(!matches(&parse(&q).unwrap(), &d).unwrap());
        // An element a scalar `$elemMatch` reads has no fields: nothing is
        // evaluated, so nothing fails.
        let q = doc! { "lines": { "$elemMatch": { "$expr": bad } } };
        assert!(!matches(&parse(&q).unwrap(), &doc! { "lines": [1, 2] }).unwrap());
    }

    #[test]
    fn an_expression_that_decides_nothing_alone_still_fails_the_document() {
        let bad = doc! { "$gt": [ { "$add": ["$qty", 1] }, 0 ] };
        let d = || doc! { "_id": 1, "status": "open", "qty": "x" };
        for q in [
            doc! { "$and": [ { "$expr": bad.clone() }, { "$expr": true } ] },
            doc! { "$or": [ { "$expr": bad.clone() }, { "$expr": false } ] },
            doc! { "$expr": bad.clone(), "status": "open" },
            doc! { "$nor": [ { "status": "closed" }, { "$expr": bad.clone() } ] },
        ] {
            assert!(unevaluable(q.clone(), d()).contains("$add needs numbers"), "{q}");
        }
    }

    #[test]
    fn filter_clauses_and_one_expression_answer_alike() {
        // The same question asked with filter clauses and inside one `$expr`
        // gets the same answer, or the same error, in every order: the two
        // levels share one three-valued `$and`/`$or` (ADR-211).
        let d = doc! { "_id": 3, "qty": "twelve", "kind": "a", "n": 0 };
        // Each part as a filter clause and as an expression argument. A
        // true or false part is written both without `$expr`, which the
        // parser moves first, and with it, which stays in the order written.
        let parts = [
            (doc! { "kind": "a" }, bson::bson!({ "$eq": ["$kind", "a"] })),
            (doc! { "kind": "b" }, bson::bson!({ "$eq": ["$kind", "b"] })),
            (doc! { "$expr": { "$eq": ["$kind", "a"] } }, bson::bson!({ "$eq": ["$kind", "a"] })),
            (doc! { "$expr": { "$eq": ["$kind", "b"] } }, bson::bson!({ "$eq": ["$kind", "b"] })),
            (doc! { "$expr": { "$add": ["$qty", 1] } }, bson::bson!({ "$add": ["$qty", 1] })),
            (doc! { "$expr": { "$divide": [1, "$n"] } }, bson::bson!({ "$divide": [1, "$n"] })),
        ];
        // Every sequence of one to three parts, repeats included.
        let mut sequences: Vec<Vec<usize>> = Vec::new();
        let mut frontier: Vec<Vec<usize>> = vec![vec![]];
        for _ in 0..3 {
            frontier = frontier
                .iter()
                .flat_map(|s| (0..parts.len()).map(move |i| [s.as_slice(), &[i]].concat()))
                .collect();
            sequences.extend(frontier.iter().cloned());
        }
        assert_eq!(sequences.len(), 6 + 36 + 216);
        let outcome = |q: Document| match matches(&parse(&q).unwrap(), &d) {
            Ok(b) => Ok(b),
            Err(e) => Err(e.to_string()),
        };
        let mut errors = 0;
        for seq in &sequences {
            for op in ["$and", "$or"] {
                let clauses: Vec<Document> = seq.iter().map(|&i| parts[i].0.clone()).collect();
                let args: Vec<Bson> = seq.iter().map(|&i| parts[i].1.clone()).collect();
                let by_clauses = outcome(doc! { op: clauses });
                let by_expr = outcome(doc! { "$expr": { op: args } });
                assert_eq!(by_clauses, by_expr, "{op} over {seq:?}");
                errors += usize::from(by_expr.is_err());
            }
        }
        assert!(errors > 0 && errors < 2 * sequences.len(), "{errors} of {}", sequences.len());
    }

    #[test]
    fn clauses_without_an_expression_are_evaluated_first() {
        // Not only the answer but the work: where a clause without `$expr`
        // decides, the expression is never evaluated, wherever it is written.
        // Counted on parsed filters, so the parser's ordering is what is held.
        let gt = doc! { "$gt": ["$qty", 1] };
        let d = doc! { "_id": 1, "kind": "a", "qty": 5, "lines": [ { "sku": "a", "qty": 5 } ] };
        for (q, expected) in [
            (doc! { "$expr": gt.clone(), "kind": "c" }, false),
            (doc! { "$and": [ { "$expr": gt.clone() }, { "kind": "c" } ] }, false),
            (doc! { "$or": [ { "$expr": gt.clone() }, { "kind": "a" } ] }, true),
            (doc! { "$nor": [ { "$expr": gt.clone() }, { "kind": "a" } ] }, false),
            // A field's conditions: the `$elemMatch` holding the expression
            // goes after `$size`, which decides.
            (doc! { "lines": { "$elemMatch": { "$expr": gt.clone() }, "$size": 0 } }, false),
            // An `$elemMatch` body.
            (doc! { "lines": { "$elemMatch": { "$expr": gt.clone(), "sku": "z" } } }, false),
        ] {
            let filter = parse(&q).unwrap();
            let before = expr_evaluations();
            assert_eq!(matches(&filter, &d).unwrap(), expected, "{q}");
            assert_eq!(expr_evaluations() - before, 0, "{q} evaluated its expression");
        }
        // Where nothing cheaper decides, the expression is evaluated, once.
        let filter = parse(&doc! { "$expr": gt, "kind": "a" }).unwrap();
        let before = expr_evaluations();
        assert!(matches(&filter, &d).unwrap());
        assert_eq!(expr_evaluations() - before, 1);
    }

    #[test]
    fn a_broken_invariant_is_neither_set_aside_nor_reworded() {
        // A `$$x` nothing bound at evaluation is a bug in the caller: a true
        // `$or` branch beside it does not hide it, and it keeps its own kind
        // rather than becoming the document's `400` (ADR-211).
        let unbound = || {
            Filter::Expr(Box::new(
                Expr::parse_with_vars(&Bson::String("$$x".into()), &["x".to_string()]).unwrap(),
            ))
        };
        let d = doc! { "_id": 1 };
        for filter in [
            Filter::Or(vec![unbound(), Filter::AlwaysTrue].into()),
            Filter::And(vec![unbound(), parse(&doc! { "_id": 2 }).unwrap()].into()),
            unbound(),
        ] {
            let e = matches(&filter, &d).unwrap_err();
            assert!(matches!(e, Error::Internal(_)), "{filter:?}: {e}");
            assert_eq!(e.to_string(), "internal error: variable $$x is not bound");
        }
    }

    #[test]
    fn an_element_filter_fails_on_an_expression_it_cannot_evaluate() {
        // An `arrayFilters` entry's `$expr` reads the element as `$$line`; one it
        // cannot evaluate is an error, not "not selected", naming the document
        // the element is in.
        let filter = parse_with_vars(
            &doc! { "$expr": { "$gt": [ { "$add": ["$$line.qty", 1] }, 0 ] } },
            &["line".to_string()],
        )
        .unwrap();
        let id = Bson::Int32(7);
        let err = matches_element(&filter, "line", &Bson::Document(doc! { "qty": "x" }), Some(&id))
            .unwrap_err();
        assert_eq!(
            err.to_string(),
            "invalid query: $expr cannot be evaluated for an array element of the document with \
             _id 7: $add needs numbers, found a string"
        );
        let err = matches_element(&filter, "line", &Bson::Document(doc! { "qty": "x" }), None)
            .unwrap_err();
        assert_eq!(
            err.to_string(),
            "invalid query: $expr cannot be evaluated for an array element: $add needs numbers, \
             found a string"
        );
        assert!(
            matches_element(&filter, "line", &Bson::Document(doc! { "qty": 1 }), None).unwrap()
        );
        // A scalar element is evaluated like any other: it has no `qty`, which
        // is null, and null does not exceed zero.
        assert!(!matches_element(&filter, "line", &Bson::Int32(1), None).unwrap());
    }

    #[test]
    fn an_element_filter_does_not_evaluate_an_expression_a_cheaper_clause_decides() {
        // The same ordering the document filters have (ADR-206), counted on an
        // entry's parsed filter: `kind` is stripped of its identifier, as the
        // update parser leaves it.
        let vars = ["line".to_string()];
        let gt = doc! { "$gt": ["$$line.qty", 1] };
        let element = Bson::Document(doc! { "kind": "b", "qty": 5 });
        for entry in [
            doc! { "$expr": gt.clone(), "kind": "a" },
            doc! { "$and": [ { "$expr": gt.clone() }, { "kind": "a" } ] },
            doc! { "$nor": [ { "$expr": gt.clone() }, { "kind": "b" } ] },
        ] {
            let filter = parse_with_vars(&entry, &vars).unwrap();
            let before = expr_evaluations();
            assert!(!matches_element(&filter, "line", &element, None).unwrap(), "{entry}");
            assert_eq!(expr_evaluations() - before, 0, "{entry} evaluated its expression");
        }
        // Where nothing cheaper decides, it is evaluated, once.
        let filter = parse_with_vars(&doc! { "$expr": gt, "kind": "b" }, &vars).unwrap();
        let before = expr_evaluations();
        assert!(matches_element(&filter, "line", &element, None).unwrap());
        assert_eq!(expr_evaluations() - before, 1);
    }

    #[test]
    fn expr_parse_errors_are_the_filter_parsers_errors() {
        // An unknown expression operator and a wrong arity both surface as the
        // filter parser's own error variants, not as a distinct kind.
        assert!(matches!(
            parse(&doc! { "$expr": { "$nope": 1 } }),
            Err(Error::UnsupportedOperator { .. })
        ));
        assert!(matches!(parse(&doc! { "$expr": { "$gt": ["$a"] } }), Err(Error::InvalidQuery(_))));
        // A `$$name` nothing binds is still refused before a document is read.
        // `$$ROOT` and `$$CURRENT` are not such a name: the expression scope
        // (ADR-105) binds them everywhere, so a filter's `$expr` takes them too.
        assert!(parse(&doc! { "$expr": "$$nope" }).is_err());
        assert!(parse(&doc! { "$expr": { "$gt": ["$$ROOT.a", 1] } }).is_ok());
        // `$expr` is not a field operator.
        assert!(parse(&doc! { "a": { "$expr": { "$gt": ["$a", 1] } } }).is_err());
    }

    fn dec(text: &str) -> Bson {
        Bson::Decimal128(text.parse().unwrap())
    }

    // -----------------------------------------------------------------------
    // $bitsAllSet, $bitsAnySet, $bitsAllClear, $bitsAnyClear
    // -----------------------------------------------------------------------

    const BITS: [&str; 4] = ["$bitsAllSet", "$bitsAnySet", "$bitsAllClear", "$bitsAnyClear"];

    fn bits(op: &str, arg: impl Into<Bson>, value: impl Into<Bson>) -> bool {
        hits(doc! { "a": { op: arg.into() } }, doc! { "a": value.into() })
    }

    #[test]
    fn bits_operators_test_a_mask_of_an_integer() {
        // 10 is 0b1010.
        assert!(bits("$bitsAllSet", 10, 14));
        assert!(!bits("$bitsAllSet", 10, 12));
        assert!(bits("$bitsAnySet", 5, 14));
        assert!(!bits("$bitsAnySet", 5, 10));
        assert!(bits("$bitsAllClear", 5, 10));
        assert!(!bits("$bitsAllClear", 5, 14));
        assert!(bits("$bitsAnyClear", 5, 14));
        assert!(!bits("$bitsAnyClear", 5, 15));
        // Int64 values and masks; bit 40 is past 32 bits.
        assert!(bits("$bitsAllSet", 1i64 << 40, (1i64 << 40) | 1));
        assert!(!bits("$bitsAllSet", 1i64 << 40, 1i64));
    }

    #[test]
    fn bits_positions_name_the_same_bits_as_a_mask() {
        assert!(bits("$bitsAllSet", vec![1, 3], 10));
        assert!(!bits("$bitsAllSet", vec![1, 2], 10));
        assert!(bits("$bitsAnySet", vec![0, 1], 10));
        assert!(bits("$bitsAllClear", vec![0, 2], 10));
        assert!(bits("$bitsAnyClear", vec![1, 2], 10));
        // Whole numbers of any numeric type name a position, and 63 is the top.
        assert!(bits("$bitsAllSet", vec![Bson::Double(1.0), Bson::Int64(3)], 10));
        assert!(bits("$bitsAllSet", vec![63], i64::MIN));
        assert!(!bits("$bitsAllSet", vec![63], i64::MAX));
    }

    #[test]
    fn a_mask_may_be_a_whole_double_or_decimal() {
        assert!(bits("$bitsAllSet", 10.0, 14));
        assert!(bits("$bitsAllSet", dec("10"), 14));
        assert!(bits("$bitsAllSet", dec("1.0E+1"), 14));
        assert!(bits("$bitsAllSet", 0.0, 14));
        // 2^62 is the largest power of two a double mask can carry.
        assert!(bits("$bitsAllSet", 4_611_686_018_427_387_904.0, 1i64 << 62));
    }

    #[test]
    fn an_empty_mask_or_position_list() {
        for empty in [Bson::Int32(0), Bson::Array(vec![])] {
            assert!(bits("$bitsAllSet", empty.clone(), 7));
            assert!(bits("$bitsAllClear", empty.clone(), 7));
            assert!(!bits("$bitsAnySet", empty.clone(), 7));
            assert!(!bits("$bitsAnyClear", empty.clone(), 7));
            // Every number, but only a number.
            assert!(bits("$bitsAllSet", empty.clone(), 0));
            assert!(!bits("$bitsAllSet", empty, "7"));
        }
    }

    #[test]
    fn a_negative_value_is_read_as_64_bit_twos_complement() {
        // -1 is all ones; -2 is all ones but bit 0.
        assert!(bits("$bitsAllSet", vec![0, 31, 32, 63], -1));
        assert!(bits("$bitsAllSet", vec![1, 63], -2));
        assert!(bits("$bitsAllClear", vec![0], -2));
        assert!(bits("$bitsAnyClear", 1, -2));
        assert!(!bits("$bitsAnyClear", 1, -1));
        // An Int32 -1 is sign-extended, not 32 ones.
        assert!(bits("$bitsAllSet", 1i64 << 40, Bson::Int32(-1)));
        assert!(bits("$bitsAllSet", i64::MAX, -1));
    }

    #[test]
    fn a_value_with_no_bits_to_read_does_not_match() {
        for op in BITS {
            for value in [
                Bson::String("5".into()),
                Bson::Null,
                Bson::Boolean(true),
                Bson::Double(5.5),
                Bson::Double(f64::NAN),
                Bson::Double(f64::INFINITY),
                Bson::Double(1e30),
                dec("5.5"),
                dec("1E+30"),
                Bson::Binary(bson::Binary {
                    subtype: bson::spec::BinarySubtype::Generic,
                    bytes: vec![5],
                }),
                Bson::Document(doc! { "x": 5 }),
            ] {
                // Under `$not` too, as the negation of no match.
                assert!(!bits(op, 5, value.clone()), "{op} on {value:?}");
                assert!(hits(doc! { "a": { "$not": { op: 5 } } }, doc! { "a": value }));
            }
            assert!(!hits(doc! { "a": { op: 5 } }, doc! { "b": 5 }), "{op} on a missing field");
        }
    }

    #[test]
    fn a_whole_double_or_decimal_value_has_the_bits_of_its_integer() {
        assert!(bits("$bitsAllSet", 10, 10.0));
        assert!(bits("$bitsAllSet", 10, dec("10")));
        assert!(bits("$bitsAllSet", vec![63], -9_223_372_036_854_775_808.0));
        assert!(bits("$bitsAllSet", vec![0], -1.0));
    }

    #[test]
    fn bits_in_an_array_match_when_any_element_does() {
        let hit = |op: &str, mask: i32, arr: Vec<Bson>| {
            hits(doc! { "a": { op: mask } }, doc! { "a": arr })
        };
        assert!(hit("$bitsAllSet", 4, vec![Bson::Int32(1), Bson::Int32(6)]));
        assert!(!hit("$bitsAllSet", 4, vec![Bson::Int32(1), Bson::Int32(2)]));
        // A string among the elements is skipped, not an error.
        assert!(hit("$bitsAllSet", 4, vec![Bson::String("x".into()), Bson::Int32(4)]));
        assert!(!hit("$bitsAnySet", 4, vec![]));
        assert!(hit("$bitsAnyClear", 4, vec![Bson::Int32(4), Bson::Int32(0)]));
    }

    #[test]
    fn bits_work_under_not_and_elem_match() {
        assert!(hits(doc! { "a": { "$not": { "$bitsAllSet": 5 } } }, doc! { "a": 4 }));
        assert!(!hits(doc! { "a": { "$not": { "$bitsAllSet": 5 } } }, doc! { "a": 5 }));
        assert!(hits(doc! { "a": { "$not": { "$bitsAllSet": 5 } } }, doc! { "b": 1 }));
        assert!(hits(
            doc! { "a": { "$not": { "$bitsAnySet": 1, "$bitsAnyClear": 2 } } },
            doc! { "a": 4 }
        ));
        // Several in one condition: both must hold.
        assert!(hits(doc! { "a": { "$bitsAllSet": 1, "$bitsAllClear": 2 } }, doc! { "a": 5 }));
        assert!(!hits(doc! { "a": { "$bitsAllSet": 1, "$bitsAllClear": 2 } }, doc! { "a": 7 }));
        // Over scalar elements, and over a field of document elements.
        assert!(hits(doc! { "a": { "$elemMatch": { "$bitsAllSet": 4 } } }, doc! { "a": [1, 6] }));
        assert!(!hits(doc! { "a": { "$elemMatch": { "$bitsAllSet": 4 } } }, doc! { "a": [1, 2] }));
        assert!(hits(
            doc! { "a": { "$elemMatch": { "f": { "$bitsAnySet": 2 } } } },
            doc! { "a": [{ "f": 1 }, { "f": 3 }] }
        ));
    }

    #[test]
    fn a_bad_bits_argument_is_refused_naming_the_operator() {
        let big = 9_223_372_036_854_775_808.0; // 2^63
        let binary = Bson::Binary(bson::Binary {
            subtype: bson::spec::BinarySubtype::Generic,
            bytes: vec![0b101],
        });
        for op in BITS {
            for (arg, needle) in [
                (binary.clone(), "BinData bitmasks are not supported"),
                (Bson::Int32(-1), "non-negative"),
                (Bson::Int64(-5), "non-negative"),
                (Bson::Double(-1.0), "non-negative"),
                (dec("-3"), "non-negative"),
                (Bson::Double(1.5), "whole number"),
                (dec("2.5"), "whole number"),
                (Bson::Double(f64::NAN), "whole number"),
                (Bson::Double(f64::INFINITY), "whole number"),
                (Bson::Double(big), "63 bits"),
                (dec("9223372036854775808"), "63 bits"),
                (Bson::String("5".into()), "found string"),
                (Bson::Null, "found null"),
                (Bson::Boolean(true), "found bool"),
                (Bson::Document(doc! { "a": 1 }), "found object"),
                (Bson::Array(vec![Bson::Int32(64)]), "between 0 and 63, found 64"),
                (Bson::Array(vec![Bson::Int32(-1)]), "between 0 and 63, found -1"),
                (Bson::Array(vec![Bson::Int32(1), Bson::Int32(99)]), "found 99 at position 1"),
                (Bson::Array(vec![Bson::Double(1.5)]), "whole numbers"),
                (Bson::Array(vec![Bson::String("1".into())]), "found string"),
                (Bson::Array(vec![binary.clone()]), "found binData"),
            ] {
                let message = refused(doc! { "a": { op: arg.clone() } });
                assert!(
                    message.starts_with(op) && message.contains(needle),
                    "{op} {arg:?}: {message}"
                );
                // Refused under `$not` and `$elemMatch` too.
                refused(doc! { "a": { "$not": { op: arg.clone() } } });
                refused(doc! { "a": { "$elemMatch": { op: arg } } });
            }
        }
    }

    #[test]
    fn bits_stay_out_of_the_filters_an_index_could_answer() {
        // The planner reads `Field` conditions by variant and ignores the
        // rest; a bit test is a residual predicate, so it is neither a bound
        // nor a containment fact. Checked in `plan.rs`; here, that it is its
        // own condition and not an equality in disguise.
        let f = parse(&doc! { "a": { "$bitsAllSet": 5 } }).unwrap();
        assert_eq!(
            f,
            Filter::Field {
                path: "a".into(),
                conditions: vec![Condition::Bits { test: BitTest::AllSet, mask: 5 }]
            }
        );
    }

    // -----------------------------------------------------------------------
    // The condition of `$pull`
    // -----------------------------------------------------------------------

    fn pull_cond(condition: Document) -> Filter {
        parse_condition_document(&condition).unwrap_or_else(|e| panic!("parse failed: {e}"))
    }

    fn pulls(condition: Document, element: impl Into<Bson>) -> bool {
        matches_pull_element(&pull_cond(condition), &element.into())
            .unwrap_or_else(|e| panic!("evaluation failed: {e}"))
    }

    #[test]
    fn a_pull_condition_tests_the_element_itself() {
        assert!(pulls(doc! { "$gte": 6 }, 7));
        assert!(!pulls(doc! { "$gte": 6 }, 5));
        assert!(pulls(doc! { "$gt": 1, "$lt": 5 }, 3));
        assert!(!pulls(doc! { "$gt": 1, "$lt": 5 }, 5));
        assert!(pulls(doc! { "$in": [1, 2] }, 2));
        assert!(pulls(doc! { "$regex": "^a" }, "abc"));
        assert!(!pulls(doc! { "$regex": "^a" }, 5));
        assert!(pulls(doc! { "$bitsAllSet": 4 }, 6));
        assert!(!pulls(doc! { "$bitsAllSet": 4 }, "6"));
        assert!(pulls(doc! { "$type": "string" }, "x"));
        assert!(pulls(doc! { "$eq": { "a": 1 } }, doc! { "a": 1 }));
    }

    #[test]
    fn a_pull_elem_match_searches_an_array_element_and_no_other() {
        // q7s2q.out q0221 (line 1479), q0175 (1233), q0266 (1749), q0265 (1743), q7s2j.out
        // j1292-j1297: a document or a scalar element is not searched, an array element is.
        let c = || doc! { "$elemMatch": { "score": 8 } };
        assert!(!pulls(c(), doc! { "score": 8, "item": "B" }));
        assert!(!pulls(c(), 8));
        let body = || doc! { "$elemMatch": { "$gte": 6, "$lt": 8 } };
        assert!(!pulls(body(), 7));
        assert!(pulls(body(), bson::bson!([1, 7])));
        assert!(!pulls(body(), bson::bson!([1, 8])));
        assert!(!pulls(doc! { "$elemMatch": { "a": 1 } }, bson::bson!([1, 2])));
        // q7s3i.jsonl cases 127, 130 and 143: an array element is pulled when a member
        // satisfies the body, and 141, 133, 131: not when none does or the body names fields.
        assert!(pulls(doc! { "$elemMatch": { "$gt": 1 } }, bson::bson!([1, 2])));
        assert!(pulls(doc! { "$elemMatch": { "$exists": true } }, bson::bson!([6])));
        assert!(!pulls(doc! { "$elemMatch": { "$gt": 1, "$lt": 3 } }, bson::bson!([6])));
        assert!(!pulls(
            doc! { "$elemMatch": { "$or": [{ "b": 1 }, { "b": 3 }] } },
            bson::bson!([1, 2])
        ));
        assert!(!pulls(doc! { "$elemMatch": { "b": Bson::Null } }, bson::bson!([1, 2])));
        // Cases 132 and 145: an empty body asks for a document member, and a scalar is none.
        assert!(!pulls(doc! { "$elemMatch": {} }, bson::bson!([1, 2])));
        assert!(!pulls(doc! { "$elemMatch": {} }, bson::bson!([6])));
    }

    #[test]
    fn a_pull_condition_is_refused_at_parse_time() {
        let err = |d: Document| parse_condition_document(&d).unwrap_err();
        assert!(matches!(err(doc! { "$nope": 1 }), Error::UnsupportedOperator { .. }));
        // q7s2q.out q0177 (line 1215): code 2, `unknown top level operator: $not`.
        assert!(
            matches!(err(doc! { "$not": { "$gt": 1 } }), Error::InvalidQuery(m) if m.contains("unknown top level operator: $not"))
        );
        assert!(matches!(err(doc! { "$in": 1 }), Error::InvalidQuery(_)));
        assert!(matches!(err(doc! { "$bitsAllSet": -1 }), Error::InvalidQuery(_)));
        assert!(matches!(err(doc! { "$regex": "(" }), Error::InvalidQuery(_)));
    }
}

#[cfg(test)]
mod decimal128 {
    use super::*;
    use bson::doc;

    fn dec(text: &str) -> Bson {
        Bson::Decimal128(text.parse().unwrap())
    }

    /// Whether `filter`, which must parse, matches `doc`.
    fn hit(filter: Document, d: &Document) -> bool {
        let parsed = parse(&filter).unwrap_or_else(|e| panic!("{filter} refused: {e}"));
        matches(&parsed, d).unwrap()
    }

    /// The stored side, design 2.2: a stored `Decimal128` is found only by an
    /// equal number, and `$ne` against any other number keeps it. It used to
    /// match every number by equality and be excluded by `$ne` from all of
    /// them.
    #[test]
    fn a_stored_decimal128_is_compared_by_its_exact_value() {
        let d = doc! { "v": dec("1.5") };
        assert!(hit(doc! { "v": { "$eq": 1.5 } }, &d), "1.5 is exactly binary");
        assert!(hit(doc! { "v": 1.5 }, &d));
        assert!(!hit(doc! { "v": { "$eq": 999_999 } }, &d));
        assert!(!hit(doc! { "v": 1 }, &d));
        assert!(hit(doc! { "v": { "$ne": 999_999 } }, &d));
        assert!(!hit(doc! { "v": { "$gte": 999_999 } }, &d));
        assert!(!hit(doc! { "v": { "$lte": -999_999 } }, &d));
        assert!(!hit(doc! { "v": { "$in": [42] } }, &d));
        assert!(hit(doc! { "v": { "$nin": [42] } }, &d));
        assert!(hit(doc! { "v": { "$gt": 1, "$lt": 2 } }, &d));
        assert!(!hit(doc! { "v": "1.5" }, &d), "type groups still hold");

        let tenth = doc! { "v": dec("0.1") };
        assert!(!hit(doc! { "v": { "$eq": 0.1 } }, &tenth), "0.1 the double is above a tenth");
        assert!(hit(doc! { "v": { "$lt": 0.1 } }, &tenth));
        assert!(hit(doc! { "v": { "$ne": 0.1 } }, &tenth));
    }

    /// The bare equality caller (`parse_conditions`): a field's value, a
    /// document or an array literal holding a decimal, an `_id`, and a
    /// document-form `$elemMatch` body. Each used to be refused.
    #[test]
    fn a_decimal128_is_an_equality_operand_and_compares_exactly() {
        let d = doc! {
            "_id": dec("2.5"),
            "v": 1.5,
            "w": dec("0.1"),
            "n": { "a": 2 },
            "xs": [1, [dec("3.0")]],
            "ls": [{ "q": 7 }, { "q": dec("8.5") }],
        };
        assert!(hit(doc! { "v": dec("1.5") }, &d));
        assert!(hit(doc! { "v": dec("1.50") }, &d));
        assert!(!hit(doc! { "v": dec("1.51") }, &d));
        assert!(hit(doc! { "w": dec("0.10") }, &d), "a cohort is one value");
        assert!(!hit(doc! { "w": 0.1 }, &d));
        assert!(hit(doc! { "n": { "a": dec("2.0") } }, &d), "inside a document literal");
        assert!(!hit(doc! { "n": { "a": dec("2.5") } }, &d));
        assert!(hit(doc! { "xs": [dec("1"), [3]] }, &d), "inside an array literal");
        assert!(hit(doc! { "xs": [dec("3")] }, &d), "an element of the array");
        assert!(!hit(doc! { "xs": [dec("1"), [4]] }, &d));
        assert!(hit(doc! { "_id": dec("2.50") }, &d));
        assert!(!hit(doc! { "_id": 2 }, &d));
        assert!(hit(doc! { "ls": { "$elemMatch": { "q": dec("8.50") } } }, &d));
        assert!(!hit(doc! { "ls": { "$elemMatch": { "q": dec("8.4") } } }, &d));
        assert!(hit(doc! { "$and": [{ "v": 1.5 }, { "v": dec("1.5") }] }, &d));
        assert!(!hit(doc! { "$and": [{ "v": 1.5 }, { "v": dec("1.6") }] }, &d));
    }

    /// The operator caller (`parse_condition`): every operator that compares
    /// its operand, a decimal operand against stored numbers of every type.
    /// Each used to be refused.
    #[test]
    fn a_decimal128_is_an_operator_operand_and_compares_exactly() {
        let one = doc! { "v": 1 };
        let half = doc! { "v": 1.5 };
        let tenth = doc! { "v": 0.1 };
        let big = doc! { "v": 9_007_199_254_740_993_i64 };
        let arr = doc! { "v": [1, 2.5] };
        assert!(hit(doc! { "v": { "$eq": dec("1.0") } }, &one));
        assert!(!hit(doc! { "v": { "$eq": dec("1.0") } }, &half));
        assert!(hit(doc! { "v": { "$ne": dec("1.0") } }, &half));
        assert!(!hit(doc! { "v": { "$ne": dec("1.0") } }, &one));
        assert!(hit(doc! { "v": { "$gt": dec("1.4999999999999999999999999999999") } }, &half));
        assert!(!hit(doc! { "v": { "$gt": dec("1.5") } }, &half));
        assert!(hit(doc! { "v": { "$gte": dec("1.5") } }, &half));
        assert!(hit(doc! { "v": { "$lt": dec("1.5000000000000000000000000000001") } }, &half));
        assert!(!hit(doc! { "v": { "$lt": dec("1.5") } }, &half));
        assert!(hit(doc! { "v": { "$lte": dec("1.5") } }, &half));
        // A decimal operand against the double 0.1: below it, not equal.
        assert!(hit(doc! { "v": { "$gt": dec("0.1") } }, &tenth));
        assert!(!hit(doc! { "v": { "$lte": dec("0.1") } }, &tenth));
        // Beyond 2^53, where a double cannot tell the integers apart.
        assert!(hit(doc! { "v": { "$eq": dec("9007199254740993") } }, &big));
        assert!(!hit(doc! { "v": { "$eq": dec("9007199254740992") } }, &big));
        assert!(hit(doc! { "v": { "$gt": dec("9007199254740992") } }, &big));
        assert!(hit(doc! { "v": { "$in": [dec("7"), dec("1.00")] } }, &one));
        assert!(!hit(doc! { "v": { "$in": [dec("7"), dec("1.01")] } }, &one));
        assert!(hit(doc! { "v": { "$nin": [dec("7"), dec("1.01")] } }, &one));
        assert!(!hit(doc! { "v": { "$nin": [dec("1E0")] } }, &one));
        assert!(hit(doc! { "v": { "$all": [dec("2.50"), dec("1")] } }, &arr));
        assert!(!hit(doc! { "v": { "$all": [dec("2.5"), dec("2")] } }, &arr));
        assert!(hit(doc! { "v": { "$not": { "$gt": dec("1.5") } } }, &half));
        assert!(!hit(doc! { "v": { "$not": { "$gte": dec("1.5") } } }, &half));
        assert!(hit(doc! { "v": { "$elemMatch": { "$gt": dec("2"), "$lt": dec("2.6") } } }, &arr));
        assert!(!hit(doc! { "v": { "$elemMatch": { "$gt": dec("2.5") } } }, &arr));
        // Comparisons still stay within a type group.
        assert!(!hit(doc! { "v": { "$gt": dec("1") } }, &doc! { "v": "a" }));
        assert!(!hit(doc! { "v": { "$lt": dec("1") } }, &doc! { "v": Bson::Null }));
    }

    #[test]
    fn type_and_exists_find_a_stored_decimal128_as_ever() {
        let stored = doc! { "v": dec("1.5") };
        assert!(hit(doc! { "v": { "$type": "decimal" } }, &stored));
        assert!(hit(doc! { "v": { "$exists": true } }, &stored));
    }

    /// `$size` takes a decimal of whole value and `$mod` truncates a decimal
    /// operand and a stored decimal toward zero, each as the double of the
    /// same value is read. They used to refuse the operand and never match a
    /// stored decimal.
    #[test]
    fn size_and_mod_read_a_decimal_as_the_double_of_its_value() {
        let pair = doc! { "v": [1, 2] };
        assert!(hit(doc! { "v": { "$size": dec("2") } }, &pair));
        assert!(hit(doc! { "v": { "$size": dec("2.00") } }, &pair));
        assert!(!hit(doc! { "v": { "$size": dec("3") } }, &pair));
        for bad in [dec("2.5"), dec("NaN"), dec("Infinity")] {
            assert!(parse(&doc! { "v": { "$size": bad.clone() } }).is_err(), "{bad}");
        }
        // `$mod` operands, truncated as a double's are.
        assert!(hit(doc! { "v": { "$mod": [dec("2"), dec("0")] } }, &doc! { "v": 4 }));
        assert!(hit(doc! { "v": { "$mod": [dec("4.5"), 0] } }, &doc! { "v": 8 }));
        assert!(hit(doc! { "v": { "$mod": [4.5, 0] } }, &doc! { "v": 8 }), "the double's rule");
        for bad in [dec("NaN"), dec("-Infinity"), dec("1E+19")] {
            let err = parse(&doc! { "v": { "$mod": [bad.clone(), 0] } }).unwrap_err().to_string();
            assert!(err.contains("must be representable as a 64-bit integer"), "{bad}: {err}");
        }
        // A stored decimal, truncated as a stored double is.
        let even = doc! { "v": { "$mod": [2, 0] } };
        for (stored, want) in [
            (dec("4"), true),
            (dec("4.00"), true),
            (dec("5"), false),
            (dec("4.5"), true),
            (dec("-4"), true),
            (dec("NaN"), false),
            (dec("1E+30"), false),
        ] {
            assert_eq!(hit(even.clone(), &doc! { "v": stored.clone() }), want, "{stored}");
        }
        assert!(hit(even.clone(), &doc! { "v": 4.5 }), "the double's rule");
    }
}

/// A `$match` in a `$lookup` sub-pipeline reading `let` names through `$expr` (ADR-222).
#[cfg(test)]
mod scoped {
    use bson::doc;

    use super::*;

    fn names() -> Vec<String> {
        vec!["v".to_string()]
    }

    fn hit(filter: &Document, d: &Document, v: Bson) -> Result<bool> {
        let parsed = parse_in_scope(filter, &names())?;
        matches_with(&parsed, d, &[("v", &v)])
    }

    #[test]
    fn an_expr_reads_the_name_beside_the_documents_fields() {
        let f = doc! {"$expr": {"$eq": ["$k", "$$v"]}};
        assert!(hit(&f, &doc! {"k": 5}, Bson::Int64(5)).unwrap());
        assert!(!hit(&f, &doc! {"k": 5}, Bson::Int64(6)).unwrap());
        // Under the logical operators, with the cheap clause deciding first.
        let f = doc! {"$or": [{"kind": "a"}, {"$expr": {"$gt": ["$k", "$$v"]}}]};
        assert!(hit(&f, &doc! {"kind": "a", "k": 0}, Bson::Int64(9)).unwrap());
        assert!(hit(&f, &doc! {"kind": "b", "k": 10}, Bson::Int64(9)).unwrap());
        assert!(!hit(&f, &doc! {"kind": "b", "k": 1}, Bson::Int64(9)).unwrap());
    }

    /// An `$elemMatch` body evaluates its `$expr` over the element with the same
    /// names bound, for a document element and, as ever, never for a scalar one.
    #[test]
    fn an_elem_match_body_reads_the_name_over_the_element() {
        let f = doc! {"lines": {"$elemMatch": {"$expr": {"$eq": ["$q", "$$v"]}}}};
        let d = doc! {"lines": [{"q": 1}, {"q": 5}]};
        assert!(hit(&f, &d, Bson::Int64(5)).unwrap());
        assert!(!hit(&f, &d, Bson::Int64(7)).unwrap());
    }

    #[test]
    fn a_name_not_in_scope_is_refused_and_a_plain_parse_binds_nothing() {
        let f = doc! {"$expr": {"$eq": ["$k", "$$nope"]}};
        assert!(parse_in_scope(&f, &names()).is_err());
        let f = doc! {"$expr": {"$eq": ["$k", "$$v"]}};
        assert!(parse(&f).is_err());
        // The arrayFilters form is unchanged: one name, the document unreadable.
        assert!(parse_with_vars(&f, &names()).is_err());
        assert!(parse_with_vars(&doc! {"$expr": {"$gt": ["$$v", 1]}}, &names()).is_ok());
    }

    /// A filter outside a sub-pipeline binds no names: `$$x` in its `$expr` is refused,
    /// as a plain value it is the string it is, and `find` parses with `parse`.
    #[test]
    fn a_top_level_filter_reads_no_names_and_a_dollar_dollar_value_is_a_string() {
        assert!(parse(&doc! {"$expr": {"$eq": ["$k", "$$x"]}}).is_err());
        assert!(parse(&doc! {"$and": [{"a": 1}, {"$expr": {"$gt": ["$$x", 1]}}]}).is_err());
        let literal = parse(&doc! {"code": "$$x"}).unwrap();
        assert!(matches(&literal, &doc! {"code": "$$x"}).unwrap());
        assert!(!matches(&literal, &doc! {"code": "x"}).unwrap());
    }

    /// Without bindings, `matches_with` is `matches`.
    #[test]
    fn matches_with_no_names_is_matches() {
        let f = parse(&doc! {"$expr": {"$gt": ["$a", 1]}, "b": 2}).unwrap();
        for d in [doc! {"a": 2, "b": 2}, doc! {"a": 0, "b": 2}, doc! {"a": 2, "b": 3}] {
            assert_eq!(matches_with(&f, &d, &[]).unwrap(), matches(&f, &d).unwrap());
        }
    }

    #[test]
    fn reads_variable_sees_through_every_clause_form() {
        let n = names();
        let read = |d: Document| reads_variable(&parse_in_scope(&d, &n).unwrap(), &n);
        assert!(read(doc! {"$expr": {"$eq": ["$k", "$$v"]}}));
        assert!(read(doc! {"$or": [{"a": 1}, {"$expr": {"$eq": ["$k", "$$v"]}}]}));
        assert!(read(doc! {"$nor": [{"$expr": {"$eq": ["$k", "$$v"]}}]}));
        assert!(read(doc! {"l": {"$elemMatch": {"$expr": {"$eq": ["$q", "$$v"]}}}}));
        assert!(read(doc! {"l": {"$not": {"$elemMatch": {"$expr": {"$eq": ["$q", "$$v"]}}}}}));
        assert!(!read(doc! {"$expr": {"$eq": ["$k", 1]}, "a": {"$gt": 1}}));
        assert!(!read(doc! {}));
    }
}

#[cfg(test)]
mod draws_random_and_branch_equality_tests {
    use bson::doc;

    use super::*;

    fn parsed(query: Document) -> Filter {
        parse(&query).unwrap_or_else(|e| panic!("{query}: {e}"))
    }

    /// A condition that draws, held in each way a condition can hold a filter or an expression.
    fn drawing() -> Vec<(&'static str, Condition)> {
        let sample = Filter::SampleRate(0.5);
        let rand = parsed(doc! { "$expr": { "$lt": [{ "$rand": {} }, 0.5] } });
        vec![
            ("an $elemMatch holding a $sampleRate", Condition::ElemMatch(Box::new(sample.clone()))),
            ("an $elemMatch holding an $expr with $rand", Condition::ElemMatch(Box::new(rand))),
            (
                "a $not of an $elemMatch that draws",
                Condition::Not(Box::new(Condition::ElemMatch(Box::new(sample.clone())))),
            ),
        ]
    }

    fn plain() -> Vec<(&'static str, Condition)> {
        let plain = parsed(doc! { "$expr": { "$lt": ["$q", 5] } });
        vec![
            (
                "an $elemMatch holding an $expr that does not draw",
                Condition::ElemMatch(Box::new(plain)),
            ),
            (
                "an $elemMatch holding a field",
                Condition::ElemMatch(Box::new(parsed(doc! { "q": 1 }))),
            ),
            ("a $not of one", Condition::Not(Box::new(Condition::Eq(Bson::Int32(1))))),
            ("an equality", Condition::Eq(Bson::Int32(1))),
        ]
    }

    #[test]
    fn a_condition_that_holds_a_filter_or_an_expression_that_draws_draws() {
        for (what, condition) in drawing() {
            assert!(condition_draws_random(&condition), "{what}");
            // And so does the filter that holds it, in a field's conditions and under `$and`.
            let field = Filter::Field { path: "a".into(), conditions: vec![condition.clone()] };
            assert!(field.draws_random(), "{what}, in a field");
            assert!(
                conjunction(vec![parsed(doc! { "b": 1 }), field]).draws_random(),
                "{what}, under $and"
            );
        }
        for (what, condition) in plain() {
            assert!(!condition_draws_random(&condition), "{what}");
            let field = Filter::Field { path: "a".into(), conditions: vec![condition] };
            assert!(!field.draws_random(), "{what}, in a field");
        }
    }

    #[test]
    fn both_needs_only_one_of_its_two_conditions_to_draw() {
        let both = |a: Condition, b: Condition| Condition::Both(Box::new(a), Box::new(b));
        for (what, drawn) in drawing() {
            for (other, quiet) in plain() {
                assert!(
                    condition_draws_random(&both(drawn.clone(), quiet.clone())),
                    "{what}, then {other}"
                );
                assert!(
                    condition_draws_random(&both(quiet, drawn.clone())),
                    "{other}, then {what}"
                );
            }
            // Drawing in both, and in a nested `Both`.
            assert!(condition_draws_random(&both(drawn.clone(), drawn.clone())));
            let nested = both(Condition::Eq(Bson::Null), both(Condition::AlwaysTrue, drawn));
            assert!(condition_draws_random(&nested), "{what}, nested");
        }
        for (a, first) in plain() {
            for (b, second) in plain() {
                assert!(!condition_draws_random(&both(first.clone(), second)), "{a}, then {b}");
            }
        }
    }

    #[test]
    fn no_other_kind_of_condition_draws() {
        // One filter for every operator a condition is made of, parsed, so each variant that
        // `condition_draws_random` lists is held to false through the filter that holds it.
        for query in [
            doc! { "a": 1 },
            doc! { "a": { "$ne": 1 } },
            doc! { "a": { "$gt": 1, "$lt": 9 } },
            doc! { "a": { "$gte": 1, "$lte": 9 } },
            doc! { "a": { "$in": [1, 2] } },
            doc! { "a": { "$nin": [1, 2] } },
            doc! { "a": { "$exists": true } },
            doc! { "a": { "$type": "int" } },
            doc! { "a": { "$regex": "x" } },
            doc! { "a": { "$all": [1, 2] } },
            doc! { "a": { "$size": 2 } },
            doc! { "a": { "$mod": [2, 1] } },
            doc! { "a": { "$bitsAllSet": 3 } },
            doc! { "a": { "$not": { "$gt": 1, "$lt": 5 } } },
            doc! { "a": { "$elemMatch": { "b": 1 } } },
            doc! { "$and": [{ "a": 1 }, { "$or": [{ "b": 2 }, { "c": 3 }] }] },
            doc! { "$nor": [{ "a": 1 }] },
        ] {
            assert!(!parsed(query.clone()).draws_random(), "{query}");
        }
        for condition in [Condition::AlwaysTrue, Condition::Size(2), Condition::Exists(true)] {
            assert!(!condition_draws_random(&condition), "{condition:?}");
        }
        // And the ones that do, through the parser: an `$expr` holding `$rand`, under an
        // `$elemMatch`, a `$not`, an `$or`, an `$and` and a `$nor`.
        let rand = doc! { "$expr": { "$lt": [{ "$rand": {} }, 0.5] } };
        for query in [
            rand.clone(),
            doc! { "a": { "$elemMatch": rand.clone() } },
            doc! { "a": { "$not": { "$elemMatch": rand.clone() } } },
            doc! { "$or": [{ "b": 1 }, rand.clone()] },
            doc! { "$and": [{ "b": 1 }, rand.clone()] },
            doc! { "$nor": [rand.clone()] },
            doc! { "$sampleRate": 0.5 },
        ] {
            assert!(parsed(query.clone()).draws_random(), "{query}");
        }
    }

    // -----------------------------------------------------------------------
    // `Branches` equality: the same clauses in the same evaluation order
    // -----------------------------------------------------------------------

    #[test]
    fn two_parses_of_a_query_are_equal_and_two_different_queries_are_not() {
        let and = |clauses: Vec<Document>| {
            parsed(doc! { "$and": clauses.into_iter().map(Bson::Document).collect::<Vec<_>>() })
        };
        let or = |clauses: Vec<Document>| {
            parsed(doc! { "$or": clauses.into_iter().map(Bson::Document).collect::<Vec<_>>() })
        };
        let (a, b, c) = (doc! { "a": 1 }, doc! { "b": 2 }, doc! { "c": 3 });
        // Equal: the same text twice, for an `$and` and an `$or`.
        assert_eq!(and(vec![a.clone(), b.clone()]), and(vec![a.clone(), b.clone()]));
        assert!(and(vec![a.clone(), b.clone()]) == and(vec![a.clone(), b.clone()]));
        assert_eq!(or(vec![a.clone(), b.clone()]), or(vec![a.clone(), b.clone()]));
        // Different: another clause, another number of clauses, another order of evaluation,
        // and an `$and` against an `$or` of the same clauses.
        assert!(and(vec![a.clone(), b.clone()]) != and(vec![a.clone(), c.clone()]));
        assert!(and(vec![a.clone(), b.clone()]) != and(vec![a.clone(), b.clone(), c.clone()]));
        assert!(and(vec![a.clone(), b.clone()]) != and(vec![b.clone(), a.clone()]));
        assert!(and(vec![a.clone(), b.clone()]) != or(vec![a.clone(), b.clone()]));
        assert!(or(vec![a.clone()]) != or(vec![doc! { "a": 2 }]));
    }

    #[test]
    fn branches_are_equal_by_evaluation_order_and_not_by_the_order_written() {
        // `cheap_first` puts the clause holding an `$expr` after the others, so the two written
        // orders are one list in evaluation order: equal, though they were written apart, and
        // `in_written_order` still tells them apart.
        let expr = doc! { "$expr": { "$gt": ["$a", "$b"] } };
        let plain = doc! { "c": 1 };
        let written_expr_first = parsed(doc! { "$and": [expr.clone(), plain.clone()] });
        let written_plain_first = parsed(doc! { "$and": [plain.clone(), expr.clone()] });
        assert_eq!(written_expr_first, written_plain_first);
        let (Filter::And(first), Filter::And(second)) = (&written_expr_first, &written_plain_first)
        else {
            panic!("an $and");
        };
        assert!(first == second);
        let order = |branches: &Branches| {
            branches.in_written_order().map(|f| matches!(f, Filter::Expr(_))).collect::<Vec<_>>()
        };
        assert_eq!(order(first), vec![true, false]);
        assert_eq!(order(second), vec![false, true]);
        // And a list that differs in a clause is not equal to either.
        let other = parsed(doc! { "$and": [expr, doc! { "c": 2 }] });
        assert_ne!(other, written_expr_first);
        let Filter::And(third) = &other else { panic!("an $and") };
        assert!(third != first);
        assert!(!(third == second));
    }

    #[test]
    fn branches_made_of_the_same_clauses_compare_by_those_clauses() {
        let clauses = || vec![Filter::SampleRate(0.5), parsed(doc! { "a": 1 })];
        let one: Branches = clauses().into();
        let same: Branches = clauses().into();
        let different: Branches = vec![Filter::SampleRate(0.25), parsed(doc! { "a": 1 })].into();
        let shorter: Branches = vec![Filter::SampleRate(0.5)].into();
        assert!(one == same);
        assert!(!(one != same));
        assert!(one != different);
        assert!(one != shorter);
        assert!(shorter != one);
    }

    #[test]
    fn reads_only_id_distinguishes_id_predicates_from_document_predicates() {
        assert!(parse(&doc! {}).unwrap().reads_only_id());
        assert!(parse(&doc! { "_id": 42 }).unwrap().reads_only_id());
        assert!(parse(&doc! { "_id": { "$in": [1, 2, 3] } }).unwrap().reads_only_id());
        assert!(parse(&doc! { "$or": [{ "_id": 1 }, { "_id": 2 }] }).unwrap().reads_only_id());
        assert!(parse(&doc! { "$nor": [{ "_id": 1 }, { "_id": 2 }] }).unwrap().reads_only_id());
        assert!(parse(&doc! { "$expr": { "$eq": ["$_id", 42] } }).unwrap().reads_only_id());
        assert!(parse(&doc! { "$expr": { "$eq": ["$$ROOT._id", 42] } }).unwrap().reads_only_id());

        assert!(!parse(&doc! { "status": "paid" }).unwrap().reads_only_id());
        assert!(!parse(&doc! { "status": { "$exists": false } }).unwrap().reads_only_id());
        assert!(
            !parse(&doc! { "$and": [{ "_id": 1 }, { "status": "paid" }] }).unwrap().reads_only_id()
        );
        assert!(
            !parse(&doc! { "$or": [{ "_id": 1 }, { "status": "paid" }] }).unwrap().reads_only_id()
        );
        assert!(!parse(&doc! { "$expr": { "$eq": ["$status", "paid"] } }).unwrap().reads_only_id());
        assert!(
            !parse(&doc! { "$expr": { "$eq": ["$$ROOT.status", "paid"] } })
                .unwrap()
                .reads_only_id()
        );
        assert!(
            !parse(&doc! { "$expr": { "$eq": ["$$CURRENT", { "_id": 1 }] } })
                .unwrap()
                .reads_only_id()
        );
        assert!(!parse(&doc! { "$jsonSchema": { "required": ["_id"] } }).unwrap().reads_only_id());
        assert!(!parse(&doc! { "$sampleRate": 0.5 }).unwrap().reads_only_id());
    }

    #[test]
    fn subscription_filter_rejects_excessive_nesting_and_complexity() {
        // Simple valid filter + $expr passes.
        assert!(
            parse_subscription_filter(&doc! {
                "status": "paid",
                "$expr": { "$gt": [{ "$add": ["$qty", 1] }, 5] }
            })
            .is_ok()
        );

        // Deeply nested $and exceeds AST depth limit.
        let mut deep_and = doc! { "a": 1 };
        for _ in 0..=MAX_SUBSCRIPTION_FILTER_DEPTH {
            deep_and = doc! { "$and": [deep_and] };
        }
        let err = parse_subscription_filter(&deep_and).unwrap_err();
        assert!(err.to_string().contains("depth"), "unexpected error: {err}");

        // Deeply nested constant $expr (would constant-fold during parse) is still caught.
        let mut deep_const_expr = Bson::Int32(1);
        for _ in 0..=MAX_SUBSCRIPTION_EXPR_DEPTH {
            deep_const_expr = Bson::Document(doc! { "$add": [1, deep_const_expr] });
        }
        let err = parse_subscription_filter(&doc! { "$expr": deep_const_expr }).unwrap_err();
        assert!(err.to_string().contains("depth"), "unexpected error: {err}");

        // Deeply nested dynamic $expr exceeds depth limit.
        let mut deep_dyn_expr = Bson::String("$x".into());
        for _ in 0..=MAX_SUBSCRIPTION_EXPR_DEPTH {
            deep_dyn_expr = Bson::Document(doc! { "$add": [1, deep_dyn_expr] });
        }
        let err = parse_subscription_filter(&doc! { "$expr": deep_dyn_expr }).unwrap_err();
        assert!(err.to_string().contains("depth"), "unexpected error: {err}");

        // Wide $or exceeding node complexity limit is rejected.
        let clauses: Vec<Bson> = (0..=MAX_SUBSCRIPTION_FILTER_NODES)
            .map(|i| Bson::Document(doc! { "k": i as i64 }))
            .collect();
        let err = parse_subscription_filter(&doc! { "$or": clauses }).unwrap_err();
        assert!(err.to_string().contains("complexity"), "unexpected error: {err}");

        // Multiple constant-folding $expr clauses share one raw node budget so splitting
        // across $and branches cannot bypass MAX_SUBSCRIPTION_FILTER_NODES.
        let per_branch_args: Vec<Bson> = (0..80).map(Bson::Int32).collect();
        let expr_clause =
            Bson::Document(doc! { "$expr": { "$gt": [{ "$add": per_branch_args }, 0] } });
        let multi_expr = doc! { "$and": [
            expr_clause.clone(),
            expr_clause.clone(),
            expr_clause.clone(),
            expr_clause,
        ] };
        let err = parse_subscription_filter(&multi_expr).unwrap_err();
        assert!(err.to_string().contains("complexity"), "unexpected error: {err}");
    }
}
