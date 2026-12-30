//! How a filter operator holds on the values a path resolves to, as `find`
//! evaluates it.
//!
//! Lives in `kimmy-core` so that there is one definition. `kimmy-query`'s
//! filter evaluates these operators through it, and `kimmy-storage` needs the
//! same answer without depending on `kimmy-query`: TTL expiry re-checks an
//! index's partial filter with it before deleting (ADR-181). The same move
//! `keyenc` and [`crate::cmp`] made, for the same reason — two definitions of
//! what one expression selects is how the partial-filter defects happened.
//!
//! `walk` is what [`crate::path::read_document`] returns: the values the path
//! reaches (each with whether a position reached it), and whether some document
//! on it lacked the field. A lacking field reads as `null` for the comparisons
//! that read a missing field so (an equality with `null`, a `MinKey` or `MaxKey`
//! bound, `$gte` and `$lte` of `null`); an empty array, a scalar array element
//! and a nested array on the path reach nothing and lack nothing.

use std::cmp::Ordering;

use bson::Bson;

use crate::cmp::{canonical_cmp, same_type_group};
use crate::path::Walk;

/// Apply a predicate to each value, and — because a field holding an array
/// matches if any *element* matches — to each element of an array value as
/// well, unless a position reached that array: a leaf array reached by a
/// position is compared whole (q7s3f 41, 44, 58; q7s3g 152).
pub fn any_element(walk: &Walk<'_>, predicate: impl Fn(&Bson) -> bool) -> bool {
    walk.any(predicate)
}

/// The values an operator lists (`$in`, `$nin`, `$all`, `$pullAll`), in the order they were written
/// and in canonical order.
///
/// A list of a thousand values over an array of a million elements is a thousand million
/// comparisons if each element is asked about each listed value. [`canonical_cmp`] is a total order
/// of classes of equal values, across the types of number and through documents and arrays, so the
/// listed values equal to a value are one run of the canonical order and a binary search finds it:
/// the answer is that of the comparisons one by one, and it is asked of the same comparison.
#[derive(Clone)]
pub struct Listed {
    values: Vec<Bson>,
    /// The first of each class of equal values except the `null`s, by its position in `values`, in
    /// canonical order.
    ordered: Box<[u32]>,
    /// Whether a `null` is listed. It has a rule of its own in a filter: it equals a `null` and a
    /// missing field, and not an `undefined`.
    null: bool,
}

impl From<Vec<Bson>> for Listed {
    fn from(mut values: Vec<Bson>) -> Self {
        // A list read from the store has grown, and a filter can be kept for long.
        values.shrink_to_fit();
        let mut ordered: Vec<u32> =
            (0u32..).zip(&values).filter(|(_, v)| **v != Bson::Null).map(|(at, _)| at).collect();
        let null = ordered.len() < values.len();
        let value = |at: &u32| &values[*at as usize];
        ordered.sort_by(|a, b| canonical_cmp(value(a), value(b)));
        ordered.dedup_by(|b, a| canonical_cmp(value(a), value(b)) == Ordering::Equal);
        Listed { ordered: ordered.into(), null, values }
    }
}

impl std::ops::Deref for Listed {
    type Target = [Bson];
    fn deref(&self) -> &[Bson] {
        &self.values
    }
}

impl std::fmt::Debug for Listed {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.values.fmt(f)
    }
}

impl PartialEq for Listed {
    fn eq(&self, other: &Self) -> bool {
        self.values == other.values
    }
}

impl Listed {
    /// Which of the listed values that are not `null` equals `value`, by its place in canonical
    /// order.
    fn find(&self, value: &Bson) -> Option<usize> {
        self.ordered.binary_search_by(|at| canonical_cmp(&self.values[*at as usize], value)).ok()
    }

    /// The bytes that the order of the values takes, beside the values.
    pub fn order_bytes(&self) -> usize {
        std::mem::size_of_val(&*self.ordered)
    }

    /// The bytes of the places its values stand in, without what they hold.
    pub fn slot_bytes(&self) -> usize {
        self.values.capacity() * std::mem::size_of::<Bson>()
    }

    /// [`value_equals`] for one of the listed values.
    pub fn has(&self, value: &Bson) -> bool {
        (self.null && matches!(value, Bson::Null)) || self.find(value).is_some()
    }

    /// Whether one of the listed values equals `value` in canonical order, a `null` an `undefined`
    /// too: what `$pullAll` removes.
    pub fn has_canonical(&self, value: &Bson) -> bool {
        (self.null && matches!(value, Bson::Null | Bson::Undefined)) || self.find(value).is_some()
    }

    /// [`equals`] for one of the listed values: `$in`.
    pub fn any_equals(&self, walk: &Walk<'_>) -> bool {
        (self.null && reads_as_null(walk)) || walk.any(|v| self.has(v))
    }

    /// [`equals`] for every listed value: `$all`.
    pub fn all_equal(&self, walk: &Walk<'_>) -> bool {
        if self.null && !equals(walk, &Bson::Null) {
            return false;
        }
        let mut each = self.ordered.iter().map(|at| equals(walk, &self.values[*at as usize]));
        // One pass for each of a few. Of many, one for the first, which ends it at once where that
        // is missing, and then one pass that notes which are found.
        if self.ordered.len() <= 4 {
            return each.all(|found| found);
        }
        if each.next() == Some(false) {
            return false;
        }
        let found = std::cell::RefCell::new((vec![false; self.ordered.len()], self.ordered.len()));
        walk.any(|v| {
            let Some(at) = self.find(v) else { return false };
            let (seen, left) = &mut *found.borrow_mut();
            if !std::mem::replace(&mut seen[at], true) {
                *left -= 1;
            }
            *left == 0
        })
    }

    /// [`value_equals`] for every listed value.
    pub fn all_value_equal(&self, value: &Bson) -> bool {
        // No value equals two that differ.
        self.ordered.len() <= 1
            && (!self.null || matches!(value, Bson::Null))
            && self.ordered.iter().all(|at| value_equals(value, &self.values[*at as usize]))
    }
}

/// `{path: {$exists: want}}`: some value was reached.
pub fn exists(walk: &Walk<'_>, want: bool) -> bool {
    walk.values.is_empty() != want
}

/// Whether the path lacks the field for the document, which a comparison against `null` reads as
/// a `null`: `{a: null}` holds for it, and so does a `MinKey` or `MaxKey` bound of a range, and a
/// `$gte` or `$lte` of `null`. The one place that says so, asked by [`equals`] and by
/// [`compares`], so that what a missing field is to a comparison is decided here and nowhere
/// else.
///
/// A document lacks the field when it is absent from it (a missing parent included), when the
/// parent is a scalar or a `null`, and when an element of an array on the path is a document
/// without it (q7s3f 1-26, q7s3b 10, 24). An empty array, and an element of an array that is not a
/// document, contribute nothing and lack nothing.
pub fn reads_as_null(walk: &Walk<'_>) -> bool {
    walk.lacked
}

/// `{path: expected}`: the value, or any element of it, equals `expected`.
///
/// `{a: null}` matches an explicit null *and* a missing field, which is the
/// single most surprising Mongo rule to get wrong.
pub fn equals(walk: &Walk<'_>, expected: &Bson) -> bool {
    match expected {
        Bson::Null => reads_as_null(walk) || walk.any(|v| value_equals(v, expected)),
        expected => walk.any(|v| value_equals(v, expected)),
    }
}

/// Whether one value equals `expected`, with no look into it if it is an
/// array: the predicate [`equals`] applies to each value and to each element.
pub fn value_equals(value: &Bson, expected: &Bson) -> bool {
    match expected {
        Bson::Null => matches!(value, Bson::Null),
        expected => canonical_cmp(value, expected) == Ordering::Equal,
    }
}

/// `$gt`, `$gte`, `$lt` or `$lte` against `bound`: some value, or element,
/// orders as `accept` says against it.
///
/// Comparisons only apply within a type group; Mongo does not report that a
/// string is greater than a number, and neither does this. A `MinKey` or `MaxKey` bound is an
/// exception: it is ordered against every type. A missing field reads as `null` against it, and
/// against a `null` bound: `{$gt: MinKey}` holds for every document but the `MinKey` ones, a
/// missing field included, and `{$gte: null}` and `{$lte: null}` hold for a `null`, a `[null]`
/// and a missing field (q7s3a0168, a0238, q7s3b0075 and b0077), where `$gt` and `$lt` of `null`
/// hold for nothing.
pub fn compares(walk: &Walk<'_>, bound: &Bson, accept: &[Ordering]) -> bool {
    if reads_as_null(walk)
        && (is_end_key(bound) || matches!(bound, Bson::Null))
        && value_compares(&Bson::Null, bound, accept)
    {
        return true;
    }
    walk.any(|v| value_compares(v, bound, accept))
}

/// Whether one value orders as `accept` says against `bound`: the predicate
/// [`compares`] applies to each value and to each element.
///
/// A NaN has no order against a number: `{$lt: 5}` and `{$gt: -Infinity}` hold for no
/// NaN, and `{$gt: NaN}` for no number. It is equal to a NaN, so `$gte` and `$lte` of NaN
/// hold for the NaNs, a double's and a decimal's (q7s3a0124, a0159, a0222 and the rest of
/// the sweep over 50 values, q7s3a.out:4812 to 11907). This is the answer of a filter only:
/// a sort and an index place NaN below every number, by [`canonical_cmp`], and nothing here
/// changes that order.
///
/// A `MinKey` or `MaxKey` bound is ordered against a value of every type, `null`, a regular
/// expression and an array included (q7s3a0147, a0182, a0218 and a0253, q7s3a.out:6077, 8002,
/// 9982 and 11907, and q7s3f0132 to f0145): `{$gt: MinKey}` holds for all but a `MinKey`,
/// `{$lte: MaxKey}` for all, and `{$lt: MinKey}` and `{$gt: MaxKey}` for none. Other bounds are
/// ordered only within their own type group, where `MinKey` and `MaxKey` once shared one with
/// the regular expressions and the code types, so that `{$gt: MinKey}` held for a regular
/// expression and a `MaxKey` and for nothing else.
pub fn value_compares(value: &Bson, bound: &Bson, accept: &[Ordering]) -> bool {
    if is_end_key(bound) {
        return accept.contains(&canonical_cmp(value, bound));
    }
    match (is_nan(value), is_nan(bound)) {
        (false, false) => {
            same_type_group(value, bound) && accept.contains(&canonical_cmp(value, bound))
        }
        (true, true) => accept.contains(&Ordering::Equal),
        _ => false,
    }
}

/// Whether a value is `MinKey` or `MaxKey`.
pub fn is_end_key(value: &Bson) -> bool {
    matches!(value, Bson::MinKey | Bson::MaxKey)
}

/// Whether a value is a NaN, a double's or a decimal's.
pub fn is_nan(value: &Bson) -> bool {
    match value {
        Bson::Double(d) => d.is_nan(),
        Bson::Decimal128(d) => crate::decimal::decode(d) == crate::decimal::Decimal::Nan,
        _ => false,
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use bson::{Bson, Document, doc};

    use proptest::prelude::*;

    use super::*;
    use crate::path::read_document;

    /// A value of any type, a number often one that a value of another type equals, and an array or
    /// a document of such values.
    pub(crate) fn any_value() -> impl Strategy<Value = Bson> {
        let leaf = prop_oneof![
            3 => proptest::sample::select(values()),
            2 => crate::cmp::oracle::any_number(),
            2 => (-3i32..4).prop_flat_map(|n| proptest::sample::select(vec![
                Bson::Int32(n),
                Bson::Int64(n.into()),
                Bson::Double(n.into()),
                Bson::Decimal128(format!("{n}.0").parse().unwrap()),
            ])),
            1 => "[ab]{0,2}".prop_map(Bson::String),
        ];
        leaf.prop_recursive(2, 12, 4, |inner| {
            let field = proptest::sample::select(vec!["a", "b", "0", "1"]);
            prop_oneof![
                proptest::collection::vec(inner.clone(), 0..4).prop_map(Bson::Array),
                proptest::collection::vec((field, inner), 0..3).prop_map(|fields| {
                    let fields = fields.into_iter().map(|(k, v)| (k.to_string(), v));
                    Bson::Document(fields.collect())
                }),
            ]
        })
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(1_000))]

        /// A list of any values answers `$in`, `$nin`, `$all` and `$pullAll` as its values do one
        /// by one, for a document that holds some of them and some that are not listed.
        #[test]
        fn a_list_of_any_values_answers_as_its_values_one_by_one(
            list in proptest::collection::vec(any_value(), 0..40),
            others in proptest::collection::vec(any_value(), 0..6),
            picks in proptest::collection::vec(any::<proptest::sample::Index>(), 0..4),
        ) {
            let mut held = others;
            if !list.is_empty() {
                held.extend(picks.iter().map(|at| at.get(&list).clone()));
            }
            let listed = Listed::from(list.clone());
            let mut docs = vec![doc! {}, doc! { "a": held.clone() }];
            for v in &held {
                let same = |o: &Bson| canonical_cmp(v, o) == Ordering::Equal;
                prop_assert_eq!(listed.has(v), list.iter().any(|o| value_equals(v, o)));
                prop_assert_eq!(listed.has_canonical(v), list.iter().any(same));
                docs.push(doc! { "a": v.clone() });
                docs.push(doc! { "a": [{ "b": v.clone() }, 1] });
            }
            for doc in &docs {
                for path in ["a", "a.b", "a.0", "a.a"] {
                    let walk = read_document(doc, path);
                    let any = list.iter().any(|o| equals(&walk, o));
                    prop_assert_eq!(listed.any_equals(&walk), any, "{:?} at {}", doc, path);
                    let every = list.iter().all(|o| equals(&walk, o));
                    prop_assert_eq!(listed.all_equal(&walk), every, "{:?} at {}", doc, path);
                }
            }
        }
    }

    /// Values that are equal across types, nearly equal, and equal inside documents and arrays.
    fn values() -> Vec<Bson> {
        let dec = |s: &str| Bson::Decimal128(s.parse().unwrap());
        let re = |p: &str, o: &str| {
            Bson::RegularExpression(bson::Regex {
                pattern: p.try_into().unwrap(),
                options: o.try_into().unwrap(),
            })
        };
        vec![
            Bson::Null,
            Bson::Undefined,
            Bson::MinKey,
            Bson::MaxKey,
            Bson::Int32(1),
            Bson::Int64(1),
            Bson::Double(1.0),
            dec("1.00"),
            Bson::Double(0.1),
            dec("0.1"),
            Bson::Double(0.0),
            Bson::Double(-0.0),
            Bson::Double(f64::NAN),
            dec("NaN"),
            Bson::Double(f64::INFINITY),
            dec("Infinity"),
            Bson::Int64(9_007_199_254_740_993),
            Bson::Double(9_007_199_254_740_992.0),
            Bson::String("1".into()),
            Bson::String(String::new()),
            Bson::Symbol("1".into()),
            Bson::Boolean(false),
            Bson::Boolean(true),
            re("a", ""),
            re("a", "i"),
            Bson::Array(vec![]),
            Bson::Array(vec![Bson::Int32(1)]),
            Bson::Array(vec![Bson::Double(1.0)]),
            Bson::Array(vec![Bson::Null]),
            Bson::Array(vec![Bson::Undefined]),
            Bson::Document(doc! {}),
            Bson::Document(doc! { "a": 1 }),
            Bson::Document(doc! { "a": 1.0 }),
            Bson::Document(doc! { "a": 1, "b": 2 }),
            Bson::Document(doc! { "b": 2, "a": 1 }),
            Bson::DateTime(bson::DateTime::from_millis(1)),
            Bson::Timestamp(bson::Timestamp { time: 1, increment: 1 }),
            Bson::Binary(bson::Binary {
                subtype: bson::spec::BinarySubtype::Generic,
                bytes: vec![1],
            }),
        ]
    }

    /// What is asked of a list is what is asked of its values one by one, for every list of up to
    /// three of the values above and longer ones, against every value, alone, in an array, and
    /// beside a field that is missing.
    #[test]
    fn a_list_answers_as_its_values_one_by_one() {
        let all = values();
        let mut lists: Vec<Vec<Bson>> = vec![vec![], all.clone()];
        for (i, a) in all.iter().enumerate() {
            lists.push(vec![a.clone()]);
            lists.push(all[i..].iter().step_by(3).cloned().collect());
            for (j, b) in all.iter().enumerate() {
                lists.push(vec![a.clone(), b.clone()]);
                lists.push(vec![a.clone(), b.clone(), all[(i * 7 + j * 5) % all.len()].clone()]);
            }
        }
        let mut docs: Vec<Document> = vec![doc! {}, doc! { "a": [] }, doc! { "a": all.clone() }];
        for (i, v) in all.iter().enumerate() {
            docs.push(doc! { "a": v.clone() });
            docs.push(doc! { "a": [v.clone(), all[(i * 11 + 3) % all.len()].clone()] });
            docs.push(doc! { "a": all[i..].iter().step_by(2).cloned().collect::<Vec<_>>() });
            docs.push(doc! { "a": [{ "b": v.clone() }, { "c": 1 }], "x": 1 });
        }
        let walks: Vec<Walk<'_>> = docs
            .iter()
            .flat_map(|d| ["a", "a.b", "a.0", "a.1.b"].map(|p| read_document(d, p)))
            .collect();
        for list in lists {
            let listed = Listed::from(list.clone());
            assert_eq!(
                format!("{listed:?}"),
                format!("{list:?}"),
                "the values as they were written"
            );
            for v in &all {
                let one = |f: fn(&Bson, &Bson) -> bool| list.iter().any(|o| f(v, o));
                assert_eq!(listed.has(v), one(value_equals), "{list:?} has {v:?}");
                let same = |a: &Bson, b: &Bson| canonical_cmp(a, b) == Ordering::Equal;
                assert_eq!(listed.has_canonical(v), one(same), "{list:?} pulls {v:?}");
                let every = list.iter().all(|o| value_equals(v, o));
                assert_eq!(listed.all_value_equal(v), every, "{list:?} all {v:?}");
            }
            for walk in &walks {
                let any = list.iter().any(|o| equals(walk, o));
                assert_eq!(listed.any_equals(walk), any, "{list:?} in {walk:?}");
                let every = list.iter().all(|o| equals(walk, o));
                assert_eq!(listed.all_equal(walk), every, "{list:?} all in {walk:?}");
            }
        }
    }
}
