//! The bounded filter language a partial index may carry.
//!
//! # Why it is bounded rather than general
//!
//! A partial index holds exactly the documents matching its filter, a
//! `Decimal128` at a filtered path decided by its exact value like any number
//! (ADR-238; from [ADR-185](../../../docs/decisions.md) until then, such a
//! document was held whatever the filter said, because the comparator could
//! not place it). The planner may use such an index **only for a query
//! provably contained by that filter**.
//! Get that wrong and results silently lose documents — the same failure this
//! codebase already met with multikey, and the one it is least able to notice.
//!
//! General implication between filters is not decidable, so a general partial
//! filter forces a best-effort containment check whose mistakes are silent.
//! This module makes the problem small instead: the language is restricted to
//! shapes where containment is a **decision**, never a guess.
//!
//! ```text
//! allowed          {field: {$exists: true}}
//!                  {field: <literal>}                       equality
//!                  {field: {$gt|$gte|$lt|$lte: <literal>}}
//!                  any conjunction of the above
//!
//! refused          $or $ne $nin $regex $not $elemMatch $in
//!                  a bare regex as the field's value (it is a pattern)
//!                  $exists: false
//! ```
//!
//! The refusal lands at **index creation**, where an operator is present to
//! read it and can choose a different index — rather than at query time, where
//! the only symptom would be a plan that quietly stopped applying.
//!
//! # Why `$exists: false` is refused
//!
//! It would be sound to index on, but nothing could ever *use* it: a query
//! implies "this field is absent" only by saying so, and a query that says so
//! is asking for the documents an ordinary index already answers with its null
//! entries. Allowing it would be a foot-gun with no upside.
//!
//! # Where this lives, and why
//!
//! In `kimmy-core`, beside [`crate::IndexMeta`], because both sides need it and
//! neither may depend on the other: `kimmy-storage` evaluates it on every write
//! to decide whether a document belongs in the index, and `kimmy-query` reasons
//! about containment to decide whether a plan may use it.

use std::borrow::Borrow;
use std::cmp::Ordering;
use std::collections::{HashMap, HashSet};

use bson::{Bson, Document};

use crate::cmp::canonical_cmp;
use crate::error::{Error, Result};
use crate::path;

/// What one predicate asserts about one path. The operand is a value of its own, or, in a
/// [`PartialView`], one lent by the definition.
#[derive(Clone, Debug, PartialEq)]
pub enum PartialOp<V = Bson> {
    /// The field is present. `$exists: false` is deliberately not expressible.
    Exists,
    Eq(V),
    Gt(V),
    Gte(V),
    Lt(V),
    Lte(V),
}

impl<V: Borrow<Bson>> PartialOp<V> {
    /// Whether what a path reaches satisfies this, as `find` evaluates the same operator:
    /// [`path::Walk::missing`] when the path is absent.
    pub fn selects(&self, values: &path::Walk<'_>) -> bool {
        match self {
            PartialOp::Exists => crate::matching::exists(values, true),
            PartialOp::Eq(want) => crate::matching::equals(values, want.borrow()),
            PartialOp::Gt(bound) => {
                crate::matching::compares(values, bound.borrow(), &[Ordering::Greater])
            }
            PartialOp::Gte(bound) => crate::matching::compares(
                values,
                bound.borrow(),
                &[Ordering::Greater, Ordering::Equal],
            ),
            PartialOp::Lt(bound) => {
                crate::matching::compares(values, bound.borrow(), &[Ordering::Less])
            }
            PartialOp::Lte(bound) => crate::matching::compares(
                values,
                bound.borrow(),
                &[Ordering::Less, Ordering::Equal],
            ),
        }
    }
}

impl PartialOp<&Bson> {
    fn cloned(&self) -> PartialOp {
        match *self {
            PartialOp::Exists => PartialOp::Exists,
            PartialOp::Eq(v) => PartialOp::Eq(v.clone()),
            PartialOp::Gt(v) => PartialOp::Gt(v.clone()),
            PartialOp::Gte(v) => PartialOp::Gte(v.clone()),
            PartialOp::Lt(v) => PartialOp::Lt(v.clone()),
            PartialOp::Lte(v) => PartialOp::Lte(v.clone()),
        }
    }
}

impl PartialOp {
    /// Whether this holds on one value, as `find` tests one value: the
    /// predicate `any_element` applies to a value and to each element of an
    /// array value, **without** looking inside the value itself.
    ///
    /// What [`Self::implies`] reasons with. A document matches a query
    /// predicate through some value or element `w`, and that same `w` is
    /// among what the filter predicate is tested on -- but `w`'s own elements
    /// are not, when `w` is itself an element of an array, since `find`
    /// descends one level. So implication is judged on the value alone.
    fn holds_on_value(&self, value: &Bson) -> bool {
        // The one comparison `find` makes, so that what the filter holds on a value and what
        // a query implies of it cannot drift apart.
        let compares = |bound: &Bson, accept: &[Ordering]| {
            crate::matching::value_compares(value, bound, accept)
        };
        match self {
            PartialOp::Exists => true,
            PartialOp::Eq(Bson::Null) => matches!(value, Bson::Null),
            PartialOp::Eq(want) => canonical_cmp(value, want) == Ordering::Equal,
            PartialOp::Gt(bound) => compares(bound, &[Ordering::Greater]),
            PartialOp::Gte(bound) => compares(bound, &[Ordering::Greater, Ordering::Equal]),
            PartialOp::Lt(bound) => compares(bound, &[Ordering::Less]),
            PartialOp::Lte(bound) => compares(bound, &[Ordering::Less, Ordering::Equal]),
        }
    }

    /// Whether satisfying `self` guarantees satisfying `other`, both read as
    /// `find` reads them (ADR-183).
    ///
    /// This is the whole containment question, and it is decidable precisely
    /// because the language is this small. A document satisfies `self`
    /// through some value or array element `w`; the question is whether
    /// every such `w` also satisfies `other`. Two things make that a
    /// question about `find` and not about the canonical order alone:
    ///
    /// - **A bound implies a bound only within one type bracket.** `find`
    ///   compares a value only with a bound of its own bracket, so `{$gt: 5}`
    ///   selects no string and no array. Judged on `canonical_cmp` alone, a
    ///   query `{k: [1, 2]}` or `{k: {$gt: "a"}}` was taken to imply
    ///   `{k: {$gt: 5}}`, because arrays and strings sort above numbers, and
    ///   the planner answered it from an index that holds neither.
    /// - **`{k: null}` matches a missing field**, so it implies nothing about
    ///   presence and no bound: only itself.
    ///
    /// **Sound for every value, a `Decimal128` included.** This reasons
    /// through a single value `w`, which assumes the order is transitive.
    /// `canonical_cmp` places a `Decimal128` by its exact value (ADR-238), in
    /// the number bracket beside the other numbers, so it is: `Eq(5)` and
    /// `Eq(6)` cannot both hold on one value, `Decimal128("1.0")` and `1` are
    /// one value, `Decimal128("0.1")` lies below `Double(0.1)`, and a decimal
    /// operand is a bound like any number. Before ADR-238 the order ranked a
    /// decimal equal to every number, so implication was not sound for a
    /// decimal document value, and [ADR-185](../../../docs/decisions.md)
    /// widened membership (an undecidable run every scan re-read) instead of
    /// making this sound. The widening is gone with its premise: membership is
    /// [`PartialFilter::selects`] alone.
    ///
    /// The soundness property below holds decimal document values and decimal
    /// operands on both sides, a query's and a filter's. The end-to-end property
    /// is `partial_containment.rs` in `kimmy-query`, over decimal documents,
    /// decimal query operands and decimal partial-filter bounds.
    pub fn implies(&self, other: &PartialOp) -> bool {
        use crate::cmp::same_type_group;
        use crate::matching::{is_end_key, is_nan};
        // A bound is ordered against another only within one bracket, and a NaN bound is
        // ordered against none: `{$gt: 5}` does not imply `{$gt: NaN}`, which holds for nothing.
        // A `MinKey` or `MaxKey` bound is ordered against every type, so it is no bracket's:
        // nothing is concluded between it and another bound.
        let bracket = |a: &Bson, b: &Bson| {
            same_type_group(a, b) && ![a, b].into_iter().any(|x| is_nan(x) || is_end_key(x))
        };
        match (self, other) {
            // A null equality is satisfied by absence, which satisfies only
            // another null equality.
            (PartialOp::Eq(Bson::Null), o) => matches!(o, PartialOp::Eq(Bson::Null)),
            // Anything else that holds at all implies presence, except a bound that a missing
            // field satisfies: `{$gt: MinKey}` holds for a document without the field.
            (_, PartialOp::Exists) => !self.selects(&path::Walk::missing()),
            // A known value implies whatever that value satisfies.
            (PartialOp::Eq(v), o) => o.holds_on_value(v),
            (PartialOp::Exists, _) => false,

            // Lower bounds: the tighter one implies the looser, within one
            // bracket.
            (PartialOp::Gt(a), PartialOp::Gt(b)) => {
                bracket(a, b) && canonical_cmp(a, b) != Ordering::Less
            }
            (PartialOp::Gt(a), PartialOp::Gte(b)) => {
                bracket(a, b) && canonical_cmp(a, b) != Ordering::Less
            }
            (PartialOp::Gte(a), PartialOp::Gte(b)) => {
                bracket(a, b) && canonical_cmp(a, b) != Ordering::Less
            }
            // `>= a` implies `> b` only when a is strictly past b, since a
            // itself satisfies the former and must also satisfy the latter.
            (PartialOp::Gte(a), PartialOp::Gt(b)) => {
                bracket(a, b) && canonical_cmp(a, b) == Ordering::Greater
            }

            // Upper bounds, mirrored.
            (PartialOp::Lt(a), PartialOp::Lt(b)) => {
                bracket(a, b) && canonical_cmp(a, b) != Ordering::Greater
            }
            (PartialOp::Lt(a), PartialOp::Lte(b)) => {
                bracket(a, b) && canonical_cmp(a, b) != Ordering::Greater
            }
            (PartialOp::Lte(a), PartialOp::Lte(b)) => {
                bracket(a, b) && canonical_cmp(a, b) != Ordering::Greater
            }
            (PartialOp::Lte(a), PartialOp::Lt(b)) => {
                bracket(a, b) && canonical_cmp(a, b) == Ordering::Less
            }

            // A bound in one direction says nothing about the other.
            _ => false,
        }
    }
}

/// A conjunction of predicates. Every one must hold.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct PartialFilter {
    predicates: Vec<(String, PartialOp)>,
}

impl PartialFilter {
    /// Parse a `partialFilterExpression`, refusing anything outside the
    /// language.
    pub fn parse(doc: &Document) -> Result<Self> {
        let view = PartialView::parse(doc)?;
        let owned = |(path, op): &(&str, PartialOp<&Bson>)| (path.to_string(), op.cloned());
        Ok(Self { predicates: view.predicates.iter().map(owned).collect() })
    }

    pub fn is_empty(&self) -> bool {
        self.predicates.is_empty()
    }

    pub fn predicates(&self) -> impl Iterator<Item = (&str, &PartialOp)> {
        self.predicates.iter().map(|(p, o)| (p.as_str(), o))
    }

    /// Whether `find` with this filter as its expression would return `doc`
    /// -- which is also whether `doc` belongs in the index (ADR-183), with
    /// nothing added: a `Decimal128` at a filtered path is decided here like
    /// any number (ADR-238), where ADR-185 held it whatever this said.
    ///
    /// Evaluated by [`crate::matching`], the same code `kimmy-query`'s filter
    /// evaluates these operators with, so the answer is `find`'s by
    /// construction rather than by a second implementation agreeing with it.
    /// Index maintenance asks it for membership, and TTL expiry asks it again
    /// before it deletes (ADR-181). There used to be a second rule, for
    /// membership, that compared across type brackets, never compared a whole
    /// array, and read a missing field as matching nothing; containment was
    /// judged against the one while `find` answered by the other.
    pub fn selects(&self, doc: &Document) -> bool {
        self.predicates.iter().all(|(field, op)| op.selects(&path::read_document(doc, field)))
    }

    /// Whether a query carrying `query` is provably contained by this filter.
    ///
    /// `query` maps a field to every predicate the query imposes on it, in this
    /// same language. Containment holds when **each** of this filter's
    /// predicates is implied by **some** predicate the query imposes on the
    /// same field. Anything unproven is a `false`, and the caller falls back to
    /// a scan rather than returning a subset.
    pub fn covered_by(&self, query: &[(String, PartialOp)]) -> bool {
        self.predicates.iter().all(|(field, needed)| {
            query.iter().any(|(qfield, qop)| qfield == field && qop.implies(needed))
        })
    }

    /// Back to the document form, for storage and for display.
    pub fn to_document(&self) -> Document {
        let mut out = Document::new();
        for (field, op) in &self.predicates {
            let value = match op {
                PartialOp::Exists => bson::doc! { "$exists": true }.into(),
                PartialOp::Eq(v) => v.clone(),
                PartialOp::Gt(v) => bson::doc! { "$gt": v.clone() }.into(),
                PartialOp::Gte(v) => bson::doc! { "$gte": v.clone() }.into(),
                PartialOp::Lt(v) => bson::doc! { "$lt": v.clone() }.into(),
                PartialOp::Lte(v) => bson::doc! { "$lte": v.clone() }.into(),
            };
            out.insert(field.clone(), value);
        }
        out
    }
}

/// A definition's filter as [`PartialFilter::selects`] reads it, with every operand where the
/// definition has it: to read one takes a time that follows how many predicates it has, and not how
/// long their values are.
///
/// Membership is asked for every document that is written or that an index is built over. The
/// filter `{a: [...]}` with 200,000 elements was copied each time, which was most of the work of a
/// write and minutes of a build, all of it under the writer.
#[derive(Clone, Debug)]
pub struct PartialView<'a> {
    predicates: Vec<(&'a str, PartialOp<&'a Bson>)>,
    fields: Option<Fields<'a>>,
}

/// The predicates of a [`PartialView`] by the field of a document that their path starts with.
#[derive(Clone, Debug, Default)]
struct Fields<'a> {
    /// The places of its predicates.
    named: HashMap<&'a str, Vec<usize>>,
    /// The fields with a predicate that does not hold where the field is missing.
    needed: HashSet<&'a str>,
}

impl<'a> PartialView<'a> {
    /// As [`PartialFilter::parse`], with the same refusals.
    pub fn parse(doc: &'a Document) -> Result<Self> {
        if doc.is_empty() {
            return Err(Error::InvalidQuery(
                "a partialFilterExpression cannot be empty; leave it off for an ordinary index"
                    .into(),
            ));
        }

        let mut predicates = Vec::with_capacity(doc.len());
        for (path, value) in doc {
            if path.starts_with('$') {
                return Err(Error::UnsupportedOperator {
                    operator: path.clone(),
                    reason: Some(
                        "it cannot appear in a partialFilterExpression: only a conjunction of \
                         per-field predicates is allowed, so containment stays decidable"
                            .into(),
                    ),
                });
            }
            predicates.push((path.as_str(), parse_op(path, value)?));
        }
        Ok(Self { predicates, fields: None })
    }

    /// The same filter, made ready to be asked about many documents: each is then asked about the
    /// fields it has, and not about every field that the filter names. `{a: null}` holds for a
    /// document without `a`, so the answer of a long filter of such predicates is known only when
    /// all have been looked at.
    pub fn for_many(mut self) -> Self {
        let missing = path::Walk::missing();
        let mut fields = Fields::default();
        for (at, (path, op)) in self.predicates.iter().enumerate() {
            let name = path.split('.').next().unwrap_or(path);
            fields.named.entry(name).or_default().push(at);
            if !op.selects(&missing) {
                fields.needed.insert(name);
            }
        }
        self.fields = Some(fields);
        self
    }

    /// [`PartialFilter::selects`].
    pub fn selects(&self, doc: &Document) -> bool {
        let holds =
            |(field, op): &(&str, PartialOp<&Bson>)| op.selects(&path::read_document(doc, field));
        let Some(fields) = &self.fields else { return self.predicates.iter().all(holds) };
        // It ends at the first that is missing, so it looks at one more than the document has.
        fields.needed.iter().all(|name| doc.contains_key(name))
            && doc.keys().all(|name| {
                let mut of_field = fields.named.get(name.as_str()).into_iter().flatten();
                of_field.all(|at| holds(&self.predicates[*at]))
            })
    }
}

fn parse_op<'a>(path: &str, value: &'a Bson) -> Result<PartialOp<&'a Bson>> {
    // A `Decimal128` operand is a bound like any number: `canonical_cmp`
    // places it by its exact value (ADR-238). Accepted here always, because
    // this parse is shared by a local create, a replicated or restored
    // definition and the migration's check of stored ones.
    // A regular expression written as a field's value is a pattern in a filter
    // (ADR-267), and a pattern is not in this language (`$regex` is refused), so it
    // is refused here too, rather than kept as an equality that `find` no longer
    // reads that way. `{$eq: /re/}` compares it as a value and stays allowed. No
    // stored definition holds one: until the HTTP boundary learned the Extended
    // JSON form (unreleased), a regex arrived as a nested document.
    if matches!(value, Bson::RegularExpression(_)) {
        return Err(Error::InvalidQuery(format!(
            "partialFilterExpression for {path:?} cannot take a regular expression as the \
             field's value: a bare regex is a pattern, and patterns are not part of this \
             language (write {{$eq: <regex>}} to compare it as a value)"
        )));
    }
    let Bson::Document(spec) = value else {
        // A bare value is equality, as it is everywhere else in the filter
        // language.
        return Ok(PartialOp::Eq(value));
    };

    // A document whose first key is not an operator is a literal sub-document
    // to compare against, not a nested predicate.
    let Some((first, _)) = spec.iter().next() else {
        return Ok(PartialOp::Eq(value));
    };
    if !first.starts_with('$') {
        return Ok(PartialOp::Eq(value));
    }

    if spec.len() > 1 {
        return Err(Error::InvalidQuery(format!(
            "partialFilterExpression for {path:?} takes one operator, found {}",
            spec.len()
        )));
    }
    let operand = spec.get(first).expect("key from the same document");
    // A range over a regular expression is refused by `find` (the same text), so it has no
    // membership to agree with.
    if matches!(first.as_str(), "$gt" | "$gte" | "$lt" | "$lte")
        && matches!(operand, Bson::RegularExpression(_))
    {
        return Err(Error::InvalidQuery(format!(
            "Can't have RegEx as arg to predicate over field '{path}'."
        )));
    }

    Ok(match first.as_str() {
        "$exists" => match operand {
            Bson::Boolean(true) => PartialOp::Exists,
            Bson::Boolean(false) => {
                return Err(Error::UnsupportedOperator {
                    operator: "$exists".into(),
                    reason: Some(format!(
                        "$exists: false cannot appear in a partialFilterExpression for {path:?}: \
                         no query could ever be proven to imply it, so the index would never be \
                         used"
                    )),
                });
            }
            other => {
                return Err(Error::InvalidQuery(format!(
                    "$exists takes a boolean, found {other:?}"
                )));
            }
        },
        "$eq" => PartialOp::Eq(operand),
        "$gt" => PartialOp::Gt(operand),
        "$gte" => PartialOp::Gte(operand),
        "$lt" => PartialOp::Lt(operand),
        "$lte" => PartialOp::Lte(operand),
        other => {
            return Err(Error::UnsupportedOperator {
                operator: other.to_string(),
                reason: Some(format!(
                    "it cannot appear in a partialFilterExpression for {path:?}. Allowed: \
                     $exists: true, $eq, $gt, $gte, $lt, $lte, and a bare value for equality — \
                     the language is deliberately small so a query's containment is decidable \
                     rather than guessed"
                )),
            });
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use bson::doc;

    fn parse(d: Document) -> Result<PartialFilter> {
        PartialFilter::parse(&d)
    }

    // -- the language boundary -------------------------------------------

    #[test]
    fn the_allowed_shapes_parse() {
        assert!(parse(doc! {"email": {"$exists": true}}).is_ok());
        assert!(parse(doc! {"status": "active"}).is_ok());
        assert!(parse(doc! {"status": {"$eq": "active"}}).is_ok());
        assert!(parse(doc! {"qty": {"$gt": 10}}).is_ok());
        assert!(parse(doc! {"qty": {"$gte": 10}}).is_ok());
        assert!(parse(doc! {"qty": {"$lt": 10}}).is_ok());
        assert!(parse(doc! {"qty": {"$lte": 10}}).is_ok());
        // A conjunction of them.
        assert!(parse(doc! {"status": "active", "qty": {"$gte": 1}}).is_ok());
    }

    #[test]
    fn a_bare_regex_is_a_pattern_and_is_refused_but_eq_compares_it() {
        let re = Bson::RegularExpression(bson::Regex {
            pattern: "^x".to_string().try_into().unwrap(),
            options: String::new().try_into().unwrap(),
        });
        let err = parse(doc! {"a": re.clone()}).unwrap_err().to_string();
        assert!(err.contains("regular expression") && err.contains("$eq"), "{err}");
        assert!(parse(doc! {"b": 1, "a": re.clone()}).is_err());
        assert!(parse(doc! {"a": {"$eq": re}}).is_ok());
    }

    #[test]
    fn everything_outside_the_language_is_refused_at_parse() {
        // Each of these would force a containment check that could only be a
        // best effort, and a wrong one loses documents silently.
        for bad in [
            doc! {"$or": [{"a": 1}, {"b": 2}]},
            doc! {"a": {"$ne": 1}},
            doc! {"a": {"$in": [1, 2]}},
            doc! {"a": {"$nin": [1]}},
            doc! {"a": {"$regex": "^x"}},
            doc! {"a": {"$not": {"$gt": 1}}},
            doc! {"a": {"$elemMatch": {"b": 1}}},
            doc! {"a": {"$exists": false}},
            doc! {"a": {"$gt": 1, "$lt": 5}},
            // A bit test is a residual predicate, not a shape containment can
            // decide.
            doc! {"a": {"$bitsAllSet": 5}},
            doc! {"a": {"$bitsAnySet": [0, 2]}},
            doc! {"a": {"$bitsAllClear": 5}},
            doc! {"a": {"$bitsAnyClear": 5}},
            doc! {"a": {"$mod": [4, 0]}},
            // An expression is outside the language too, so a write never has
            // to evaluate one to decide what an index holds (ADR-206).
            doc! {"$expr": {"$gt": ["$a", 1]}},
            // A schema describes the whole document, which a per-field
            // predicate cannot.
            doc! {"$jsonSchema": {"required": ["a"]}},
            doc! {"a": {"$jsonSchema": {"required": ["a"]}}},
        ] {
            assert!(parse(bad.clone()).is_err(), "should have been refused: {bad:?}");
        }
    }

    #[test]
    fn an_empty_expression_is_refused() {
        // Silently meaning "everything" would make an ordinary index look
        // partial in the metadata.
        assert!(parse(doc! {}).is_err());
    }

    #[test]
    fn a_literal_subdocument_is_equality_not_a_nested_predicate() {
        let f = parse(doc! {"addr": {"city": "London"}}).unwrap();
        assert!(f.selects(&doc! {"addr": {"city": "London"}}));
        assert!(!f.selects(&doc! {"addr": {"city": "Paris"}}));
    }

    // -- membership -------------------------------------------------------

    #[test]
    fn exists_selects_only_documents_carrying_the_field() {
        // The motivating case: unique only where the field is present.
        let f = parse(doc! {"email": {"$exists": true}}).unwrap();
        assert!(f.selects(&doc! {"_id": 1, "email": "a@b.c"}));
        assert!(!f.selects(&doc! {"_id": 2}));
        // Explicitly null is *present*, and Mongo agrees.
        assert!(f.selects(&doc! {"_id": 3, "email": Bson::Null}));
    }

    #[test]
    fn a_missing_field_satisfies_no_comparison() {
        // A missing field reads as null only for the comparisons that say so (an equality with
        // null, a `MinKey` or `MaxKey` bound, `$gte` and `$lte` of null: `matching::compares`).
        // A `$lt: 5` is none of them: were absence null here it would sort below everything
        // and pull every incomplete document into a `$lt` index.
        let f = parse(doc! {"qty": {"$lt": 5}}).unwrap();
        assert!(f.selects(&doc! {"qty": 1}));
        assert!(!f.selects(&doc! {"other": 1}));
    }

    #[test]
    fn a_conjunction_needs_every_predicate() {
        let f = parse(doc! {"status": "active", "qty": {"$gte": 10}}).unwrap();
        assert!(f.selects(&doc! {"status": "active", "qty": 10}));
        assert!(!f.selects(&doc! {"status": "active", "qty": 9}));
        assert!(!f.selects(&doc! {"status": "done", "qty": 10}));
    }

    #[test]
    fn an_array_matches_when_any_element_does() {
        let f = parse(doc! {"tags": "urgent"}).unwrap();
        assert!(f.selects(&doc! {"tags": ["slow", "urgent"]}));
        assert!(!f.selects(&doc! {"tags": ["slow"]}));
    }

    #[test]
    fn a_dotted_path_reaches_into_a_subdocument() {
        let f = parse(doc! {"user.active": true}).unwrap();
        assert!(f.selects(&doc! {"user": {"active": true}}));
        assert!(!f.selects(&doc! {"user": {"active": false}}));
        assert!(!f.selects(&doc! {"user": {}}));
    }

    #[test]
    fn membership_equates_numbers_across_types_as_find_does() {
        let f = parse(doc! {"n": 5}).unwrap();
        assert!(f.selects(&doc! {"n": 5.0}), "5 and 5.0 share an index entry");
    }

    // Where membership used to differ from `find`, and no longer can
    // (ADR-183): the one rule is `find`'s.

    #[test]
    fn a_whole_array_equal_to_the_operand_is_a_member() {
        let f = parse(doc! {"k": [1, 2]}).unwrap();
        assert!(f.selects(&doc! {"k": [1, 2]}), "the whole array");
        assert!(f.selects(&doc! {"k": [[1, 2]]}), "an element equal to it");
        assert!(!f.selects(&doc! {"k": [2, 1]}));
    }

    #[test]
    fn an_empty_array_is_present() {
        let f = parse(doc! {"k": {"$exists": true}}).unwrap();
        assert!(f.selects(&doc! {"k": []}));
    }

    #[test]
    fn a_bound_selects_only_its_own_type_bracket() {
        let f = parse(doc! {"size": {"$gt": 5}}).unwrap();
        assert!(f.selects(&doc! {"size": 10}));
        for other in [Bson::String("large".into()), doc! {"w": 1}.into(), true.into(), Bson::Null] {
            assert!(!f.selects(&doc! {"size": other.clone()}), "{other:?} is not a number");
        }
    }

    #[test]
    fn a_null_equality_selects_a_missing_field() {
        let f = parse(doc! {"deleted": null}).unwrap();
        assert!(f.selects(&doc! {"deleted": null}));
        assert!(f.selects(&doc! {"other": 1}), "absent reads as null, as in find");
    }

    // -- containment ------------------------------------------------------

    fn q(field: &str, op: PartialOp) -> Vec<(String, PartialOp)> {
        vec![(field.to_string(), op)]
    }

    #[test]
    fn an_equality_query_covers_an_exists_index() {
        // The everyday case: a sparse-style index answering a normal lookup.
        let f = parse(doc! {"email": {"$exists": true}}).unwrap();
        assert!(f.covered_by(&q("email", PartialOp::Eq("a@b.c".into()))));
        assert!(f.covered_by(&q("email", PartialOp::Gt(Bson::Int32(0)))));
    }

    #[test]
    fn a_query_on_another_field_covers_nothing() {
        let f = parse(doc! {"email": {"$exists": true}}).unwrap();
        assert!(!f.covered_by(&q("name", PartialOp::Eq("ada".into()))));
        assert!(!f.covered_by(&[]));
    }

    #[test]
    fn a_tighter_bound_covers_a_looser_one() {
        let f = parse(doc! {"qty": {"$gte": 10}}).unwrap();
        assert!(f.covered_by(&q("qty", PartialOp::Gte(Bson::Int32(50)))));
        assert!(f.covered_by(&q("qty", PartialOp::Gt(Bson::Int32(10)))));
        assert!(f.covered_by(&q("qty", PartialOp::Eq(Bson::Int32(10)))));
        // Looser, or the wrong direction: not proven, so not used.
        assert!(!f.covered_by(&q("qty", PartialOp::Gte(Bson::Int32(5)))));
        assert!(!f.covered_by(&q("qty", PartialOp::Gt(Bson::Int32(5)))));
        assert!(!f.covered_by(&q("qty", PartialOp::Lt(Bson::Int32(50)))));
        assert!(!f.covered_by(&q("qty", PartialOp::Eq(Bson::Int32(9)))));
    }

    #[test]
    fn the_strictness_of_a_bound_is_respected_at_its_edge() {
        // `>= 10` does not imply `> 10`: the document holding exactly 10
        // satisfies the query and would be missing from the index.
        let strict = parse(doc! {"qty": {"$gt": 10}}).unwrap();
        assert!(!strict.covered_by(&q("qty", PartialOp::Gte(Bson::Int32(10)))));
        assert!(strict.covered_by(&q("qty", PartialOp::Gt(Bson::Int32(10)))));
        assert!(strict.covered_by(&q("qty", PartialOp::Gte(Bson::Int32(11)))));

        let loose = parse(doc! {"qty": {"$gte": 10}}).unwrap();
        assert!(loose.covered_by(&q("qty", PartialOp::Gt(Bson::Int32(10)))));
        assert!(loose.covered_by(&q("qty", PartialOp::Gte(Bson::Int32(10)))));
    }

    #[test]
    fn upper_bounds_mirror_lower_ones() {
        let f = parse(doc! {"qty": {"$lte": 10}}).unwrap();
        assert!(f.covered_by(&q("qty", PartialOp::Lte(Bson::Int32(5)))));
        assert!(f.covered_by(&q("qty", PartialOp::Lt(Bson::Int32(10)))));
        assert!(!f.covered_by(&q("qty", PartialOp::Lte(Bson::Int32(50)))));

        let strict = parse(doc! {"qty": {"$lt": 10}}).unwrap();
        assert!(!strict.covered_by(&q("qty", PartialOp::Lte(Bson::Int32(10)))));
        assert!(strict.covered_by(&q("qty", PartialOp::Lt(Bson::Int32(10)))));
    }

    #[test]
    fn every_predicate_of_a_conjunction_must_be_covered() {
        let f = parse(doc! {"status": "active", "qty": {"$gte": 10}}).unwrap();
        let both = vec![
            ("status".to_string(), PartialOp::Eq("active".into())),
            ("qty".to_string(), PartialOp::Gte(Bson::Int32(20))),
        ];
        assert!(f.covered_by(&both));
        // Only one of the two: not proven.
        assert!(!f.covered_by(&q("status", PartialOp::Eq("active".into()))));
    }

    #[test]
    fn an_equality_on_the_wrong_value_does_not_cover() {
        let f = parse(doc! {"status": "active"}).unwrap();
        assert!(f.covered_by(&q("status", PartialOp::Eq("active".into()))));
        assert!(!f.covered_by(&q("status", PartialOp::Eq("done".into()))));
    }

    /// Values of every type bracket a filter can compare, as a field holds
    /// them: scalars, arrays whole and nested, documents, and null.
    fn corpus() -> Vec<Bson> {
        vec![
            Bson::Null,
            Bson::Int32(5),
            Bson::Int32(6),
            Bson::Int64(5),
            Bson::Double(7.5),
            Bson::Int32(-1),
            "x".into(),
            "".into(),
            "a".into(),
            Bson::Array(vec![]),
            Bson::Array(vec![1.into(), 2.into()]),
            Bson::Array(vec![Bson::Array(vec![1.into(), 2.into()])]),
            Bson::Array(vec![5.into()]),
            Bson::Array(vec![1.into(), "x".into()]),
            Bson::Array(vec![Bson::Null]),
            doc! {"a": 1}.into(),
            Bson::Array(vec![doc! {"a": 1}.into()]),
            Bson::Binary(bson::Binary {
                subtype: bson::spec::BinarySubtype::Generic,
                bytes: vec![1, 2],
            }),
            true.into(),
            Bson::DateTime(bson::DateTime::from_millis(1_000)),
            // Decimals, as document values and as operands on both sides
            // (ADR-238): one equal to `5` in another cohort, one between the
            // integers, one that is not the double of the same digits and the
            // two 34-digit decimals either side of that double, one equal to a
            // double, one equal to an `Int64` the doubles cannot hold, zeros,
            // values past every double, the specials, and decimals inside
            // arrays and documents.
            dec("5.00"),
            dec("6.5"),
            dec("0.1"),
            Bson::Double(0.1),
            dec("0.1000000000000000055511151231257827"),
            dec("0.1000000000000000055511151231257828"),
            dec("7.50"),
            Bson::Int64(9_007_199_254_740_993),
            Bson::Double(9_007_199_254_740_992.0),
            dec("9007199254740993"),
            Bson::Int32(0),
            Bson::Double(-0.0),
            dec("-0E-100"),
            dec("1E+400"),
            dec("-1E+400"),
            dec("NaN"),
            dec("-NaN"),
            Bson::Double(f64::NAN),
            dec("-Infinity"),
            dec("Infinity"),
            Bson::Array(vec![dec("1"), 2.into()]),
            Bson::Array(vec![dec("5")]),
            Bson::Array(vec![dec("6.5"), "x".into()]),
            doc! {"a": dec("1.0")}.into(),
            Bson::Array(vec![doc! {"a": dec("1")}.into()]),
        ]
    }

    fn dec(text: &str) -> Bson {
        Bson::Decimal128(text.parse().unwrap())
    }

    fn ops() -> Vec<PartialOp> {
        let mut ops = vec![PartialOp::Exists];
        for v in corpus() {
            ops.push(PartialOp::Eq(v.clone()));
            ops.push(PartialOp::Gt(v.clone()));
            ops.push(PartialOp::Gte(v.clone()));
            ops.push(PartialOp::Lt(v.clone()));
            ops.push(PartialOp::Lte(v));
        }
        ops
    }

    #[test]
    fn implication_is_sound_for_what_find_selects() {
        // The property the whole thing rests on: if a query predicate implies
        // the index predicate, every document the query matches is one the
        // index holds. Over every type bracket, because the defect it guards
        // against lived between brackets: an all-integer corpus could never
        // have failed.
        let mut docs = vec![doc! {}];
        docs.extend(corpus().into_iter().map(|v| doc! {"k": v}));
        let operand = |op: &PartialOp| match op {
            PartialOp::Exists => None,
            PartialOp::Eq(v)
            | PartialOp::Gt(v)
            | PartialOp::Gte(v)
            | PartialOp::Lt(v)
            | PartialOp::Lte(v) => Some(v.clone()),
        };
        let decimal = |op: &PartialOp| operand(op).is_some_and(|v| crate::holds_decimal128(&v));
        let (mut implied, mut both_decimal, mut decimal_witnessed) = (0usize, 0usize, 0usize);
        for qop in ops() {
            for iop in ops() {
                if !qop.implies(&iop) {
                    continue;
                }
                implied += 1;
                both_decimal += usize::from(decimal(&qop) && decimal(&iop));
                for d in &docs {
                    let values = path::read_document(d, "k");
                    let matched = qop.selects(&values);
                    assert!(
                        !matched || iop.selects(&values),
                        "{qop:?} claims to imply {iop:?}, but {d:?} matches the query and \
                         is not in the index -- this is the silent document loss"
                    );
                    if matched && crate::holds_decimal128(&Bson::Document(d.clone())) {
                        decimal_witnessed += 1;
                    }
                }
            }
        }
        // The thresholds below are ESTIMATES pending the first run: they were counted by hand
        // after a NaN stopped implying by order (R1 removed the bound-to-bound and
        // value-to-bound implications with a NaN on either side; R2 and R4 later removed those
        // of an end-key or null bound to `$exists`). When a run shows the real counts, pin them
        // here and say what moved them; a bound is never loosened to make it pass.
        // Premises: an empty search passes the assertion above, so the corpus
        // is asserted to reach implication, implication between two decimal
        // operands, and decimal documents the query matched.
        assert!(implied > 3_500, "premise: implication is reached (about 4,200 pairs): {implied}");
        assert!(
            both_decimal > 900,
            "premise: a decimal query operand implies a decimal bound (about 1,030 pairs): \
             {both_decimal}"
        );
        assert!(
            decimal_witnessed > 10_000,
            "premise: decimal documents matched an implying query (about 15,000): \
             {decimal_witnessed}"
        );
    }

    // -- round-tripping ---------------------------------------------------

    #[test]
    fn a_filter_round_trips_through_its_document_form() {
        for original in [
            doc! {"email": {"$exists": true}},
            doc! {"status": "active"},
            doc! {"qty": {"$gte": 10}},
            doc! {"status": "active", "qty": {"$lt": 100}},
        ] {
            let parsed = PartialFilter::parse(&original).unwrap();
            let reparsed = PartialFilter::parse(&parsed.to_document()).unwrap();
            assert_eq!(parsed, reparsed, "lost fidelity: {original:?}");
        }
    }
}

#[cfg(test)]
mod decimal128 {
    use super::*;
    use bson::doc;

    fn dec(text: &str) -> Bson {
        Bson::Decimal128(text.parse().unwrap())
    }

    #[test]
    fn a_decimal128_operand_parses_in_every_shape() {
        // Accepted always (ADR-238): the parse is shared by a local create, a
        // replicated or restored definition and the migration's check of
        // stored ones.
        let d = dec("1.5");
        for filter in [
            doc! { "v": d.clone() },
            doc! { "v": { "$gt": d.clone() } },
            doc! { "v": { "$eq": { "n": d.clone() } } },
            doc! { "ok": { "$exists": true }, "v": { "$lte": d.clone() } },
        ] {
            let parsed = PartialFilter::parse(&filter).unwrap_or_else(|e| panic!("{filter}: {e}"));
            assert_eq!(PartialFilter::parse(&parsed.to_document()).unwrap(), parsed, "{filter}");
        }
    }

    #[test]
    fn a_decimal128_bound_decides_by_exact_value() {
        // Not "equal to every number": the comparator places the decimal by
        // its value, so the filter selects exactly what `find` would.
        let gt = PartialFilter::parse(&doc! { "v": { "$gt": dec("1.5") } }).unwrap();
        for selected in [Bson::Int32(2), Bson::Double(1.6), dec("1.5000000000000001"), dec("2E0")] {
            assert!(gt.selects(&doc! { "v": selected.clone() }), "{selected:?} > 1.5");
        }
        for not in [Bson::Double(1.5), dec("1.50"), Bson::Int64(1), dec("-Infinity"), dec("NaN")] {
            assert!(!gt.selects(&doc! { "v": not.clone() }), "{not:?} is not > 1.5");
        }
        let eq = PartialFilter::parse(&doc! { "v": dec("1.5") }).unwrap();
        assert!(eq.selects(&doc! { "v": 1.5 }), "1.5 is exactly representable in binary");
        assert!(eq.selects(&doc! { "v": dec("1.500") }), "one cohort, one value");
        assert!(!eq.selects(&doc! { "v": 999_999 }), "no longer equal to every number");
        let tenth = PartialFilter::parse(&doc! { "v": dec("0.1") }).unwrap();
        assert!(!tenth.selects(&doc! { "v": 0.1 }), "the double 0.1 is not one tenth");
        // A query bound on the decimal is contained exactly at its edge.
        let gte = PartialFilter::parse(&doc! { "v": { "$gte": dec("1.5") } }).unwrap();
        let q = |op| vec![("v".to_string(), op)];
        assert!(gte.covered_by(&q(PartialOp::Gt(Bson::Double(1.5)))));
        assert!(gte.covered_by(&q(PartialOp::Eq(dec("1.50")))));
        assert!(!gte.covered_by(&q(PartialOp::Gte(Bson::Double(1.4999999)))));
    }
}

#[cfg(test)]
mod view {
    use bson::doc;
    use proptest::prelude::*;

    use super::*;
    use crate::matching::tests::any_value;

    /// A definition of up to six predicates, and as many documents, over the same few paths.
    fn any_filter() -> impl Strategy<Value = Document> {
        let path = proptest::sample::select(vec!["a", "b", "a.b", "a.0", "b.a.b", "c", "c.1", "."]);
        let op = proptest::sample::select(vec!["$eq", "$gt", "$gte", "$lt", "$lte", "$exists"]);
        let null = prop_oneof![3 => any_value(), 1 => Just(Bson::Null)];
        proptest::collection::vec((path, op, null), 1..7).prop_map(|predicates| {
            let mut filter = Document::new();
            for (path, op, value) in predicates {
                let value = if op == "$exists" { Bson::Boolean(true) } else { value };
                filter.insert(path, doc! { op: value });
            }
            filter
        })
    }

    fn any_document() -> impl Strategy<Value = Document> {
        let name = proptest::sample::select(vec!["a", "b", "c", "d", "a.b", ""]);
        proptest::collection::vec((name, any_value()), 0..5)
            .prop_map(|fields| fields.into_iter().map(|(k, v)| (k.to_string(), v)).collect())
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(8_000))]

        /// The filter that borrows, and the one made ready for many documents, select what each
        /// predicate of the definition selects by itself.
        #[test]
        fn a_view_selects_what_its_predicates_select_one_by_one(
            filter in any_filter(),
            docs in proptest::collection::vec(any_document(), 1..8),
        ) {
            let Ok(owned) = PartialFilter::parse(&filter) else {
                prop_assert!(PartialView::parse(&filter).is_err());
                return Ok(());
            };
            let view = PartialView::parse(&filter).unwrap();
            let ready = view.clone().for_many();
            for doc in &docs {
                let mut each = owned.predicates();
                let want = each.all(|(path, op)| op.selects(&path::read_document(doc, path)));
                prop_assert_eq!(owned.selects(doc), want);
                prop_assert_eq!(view.selects(doc), want, "{} on {}", filter, doc);
                prop_assert_eq!(ready.selects(doc), want, "ready: {} on {}", filter, doc);
            }
        }
    }

    /// A view made ready looks at the fields that a document has: 20,000 documents against
    /// 100,000 predicates that hold for a missing field are 2,000 million looks one by one.
    #[test]
    fn many_predicates_a_document_does_not_have_are_not_asked_about_it() {
        let filter: Document = (0..100_000).map(|i| (format!("f{i}"), Bson::Null)).collect();
        let ready = PartialView::parse(&filter).unwrap().for_many();
        let start = std::time::Instant::now();
        for i in 0..20_000 {
            assert!(ready.selects(&doc! { "_id": i, "f7": null }));
            assert!(!ready.selects(&doc! { "_id": i, "f7": i }));
            let took = start.elapsed();
            assert!(took.as_secs() < 10, "{took:?} for {i} documents, some 40 ms alone for all");
        }
    }
}
