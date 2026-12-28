//! `$elemMatch` bodies inside each other, over paths of digits. A digit is read as a position and
//! as a field name, so such a path can lead to an array and to one inside it, and the bodies come
//! to one array in a number of ways that grows with each body around it. The answers are compared
//! with the evaluation that searches an array again each time, and reads an array that is a
//! member of an array through a document made of it.

use std::time::{Duration, Instant};

use bson::{Bson, Document, bson, doc};
use kimmy_core::path;
use proptest::prelude::*;

use crate::filter::{Condition, Filter, matches, parse};

/// The evaluation as the operators are defined, for what [`filter`] generates.
fn plainly(filter: &Filter, doc: &Document) -> bool {
    match filter {
        Filter::AlwaysTrue => true,
        Filter::And(branches) => branches.iter().all(|f| plainly(f, doc)),
        Filter::Or(branches) => branches.iter().any(|f| plainly(f, doc)),
        Filter::Nor(branches) => !branches.iter().any(|f| plainly(f, doc)),
        Filter::Field { path, conditions } => {
            let values = path::read_document(doc, path);
            conditions.iter().all(|c| holds(c, &values))
        }
        other => panic!("not generated: {other:?}"),
    }
}

fn holds(condition: &Condition, values: &path::Walk<'_>) -> bool {
    match condition {
        Condition::Eq(want) => kimmy_core::matching::equals(values, want),
        Condition::Exists(want) => kimmy_core::matching::exists(values, *want),
        Condition::Not(inner) => !holds(inner, values),
        Condition::ElemMatch(body) => values.values.iter().any(|(value, _)| match value {
            Bson::Array(items) => items.iter().any(|item| member(body, item)),
            _ => false,
        }),
        other => panic!("not generated: {other:?}"),
    }
}

fn member(body: &Filter, item: &Bson) -> bool {
    match item {
        Bson::Document(d) => plainly(body, d),
        Bson::Array(items) => {
            let of_positions: Document =
                items.iter().enumerate().map(|(at, item)| (at.to_string(), item.clone())).collect();
            plainly(body, &of_positions)
        }
        _ => without_fields(body),
    }
}

/// A member with no fields: no condition on one holds.
fn without_fields(filter: &Filter) -> bool {
    match filter {
        Filter::And(branches) => branches.iter().all(without_fields),
        Filter::Or(branches) => branches.iter().any(without_fields),
        Filter::Nor(branches) => !branches.iter().any(without_fields),
        _ => false,
    }
}

fn name() -> impl Strategy<Value = &'static str> {
    prop_oneof![6 => Just("0"), 2 => Just("1"), 1 => Just("a")]
}

fn value() -> impl Strategy<Value = Bson> {
    let leaf = prop_oneof![
        5 => (0..3i32).prop_map(Bson::Int32),
        1 => Just(Bson::Null),
        1 => Just(Bson::Array(vec![])),
    ];
    leaf.prop_recursive(10, 48, 3, |inner| {
        prop_oneof![
            3 => proptest::collection::vec(inner.clone(), 1..4).prop_map(Bson::Array),
            3 => proptest::collection::vec((name(), inner), 1..3).prop_map(|fields| {
                Bson::Document(fields.into_iter().map(|(k, v)| (k.to_string(), v)).collect())
            }),
        ]
    })
}

fn path_of_digits() -> impl Strategy<Value = String> {
    proptest::collection::vec(name(), 1..5).prop_map(|names| names.join("."))
}

/// A filter of bodies inside each other. Every body names fields: it is the document form.
fn filter() -> impl Strategy<Value = Document> {
    let leaf = (path_of_digits(), 0..5i32).prop_map(|(path, n)| match n {
        3 => doc! { path: { "$exists": true } },
        4 => doc! { path: { "$exists": false } },
        n => doc! { path: n },
    });
    leaf.prop_recursive(5, 12, 2, |inner| {
        prop_oneof![
            5 => (path_of_digits(), inner.clone())
                .prop_map(|(path, body)| doc! { path: { "$elemMatch": body } }),
            1 => (path_of_digits(), inner.clone())
                .prop_map(|(path, body)| doc! { path: { "$not": { "$elemMatch": body } } }),
            1 => (inner.clone(), inner.clone()).prop_map(|(a, b)| doc! { "$or": [a, b] }),
            1 => (inner.clone(), inner).prop_map(|(a, b)| doc! { "$nor": [a, b] }),
        ]
    })
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(6000))]

    #[test]
    fn bodies_inside_each_other_answer_as_if_every_array_was_searched_each_time(
        query in filter(), values in proptest::collection::vec(value(), 1..4),
    ) {
        let parsed = parse(&query).unwrap();
        for value in values {
            let doc = doc! { "0": value.clone(), "a": value };
            prop_assert_eq!(
                matches(&parsed, &doc).unwrap(), plainly(&parsed, &doc), "{} over {}", query, doc
            );
        }
    }
}

/// Arrays of one document with the one field `"0"`, inside each other.
fn tower(pairs: usize) -> Bson {
    (0..pairs).fold(Bson::Int32(1), |inside, _| bson!([{ "0": inside }]))
}

/// Forty bodies over sixty arrays: each finds two arrays in the one before it, which is some
/// hundred million ways to the last, and one array is searched once by each body.
#[test]
fn bodies_of_digits_inside_each_other_search_an_array_once() {
    let doc = doc! { "a": tower(60), "0": tower(60) };
    for (at, leaf, want) in [
        ("0.0.0", doc! { "z": 1 }, false),
        // The same with bodies whose `$expr` fails on every member: an error is an answer.
        ("0.0.0", doc! { "$expr": { "$toInt": "no number" } }, false),
        ("0.0.0.0.0", doc! { "z": 1 }, false),
        ("0.0.0", doc! { "z": Bson::Null }, true),
    ] {
        for bodies in [12, 20, 28, 40] {
            let query =
                (0..bodies).fold(leaf.clone(), |body, _| doc! { at: { "$elemMatch": body } });
            let query = doc! { format!("a.{at}"): { "$elemMatch": query } };
            let started = Instant::now();
            // Past the end of the tower nothing is searched, and nothing fails.
            let answer = matches(&parse(&query).unwrap(), &doc).unwrap_or(false);
            assert!(!answer || want, "{query}");
            assert!(
                started.elapsed() < Duration::from_secs(20),
                "{bodies}: {:?}",
                started.elapsed()
            );
        }
    }
}
