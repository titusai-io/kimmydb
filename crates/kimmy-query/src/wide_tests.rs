//! How often one value is written: a value of a few megabytes written to each of a few thousand
//! elements, or copied beside each of them, took all the memory of the node before the document
//! it was written into was measured. It is counted as often as it is written, before it is.
//!
//! What is refused here in a moment took from 7 to 100 GB.

use bson::{Bson, Document, doc};
use kimmy_core::{Error, Result};
use proptest::prelude::*;

use crate::aggregate::{self, Limits, Writing, write_stage_path};
use crate::expr::{document_bytes, extent};
use crate::shape::{self, SortKey};
use crate::update_pipeline::UpdatePipeline;

fn run(pipeline: &[Document], input: Vec<Document>) -> Result<Vec<Document>> {
    let mut docs = input;
    for stage in aggregate::parse(pipeline)? {
        docs = aggregate::apply(&stage, docs, &Limits::default())?;
    }
    Ok(docs)
}

#[track_caller]
fn too_large<T: std::fmt::Debug>(name: &str, got: Result<T>) {
    assert!(
        matches!(&got, Err(Error::ValueTooLarge { what, bytes, max, .. })
            if *what == "the document the stage builds" && *max == 16 << 20 && bytes > max),
        "{name}: {got:?}"
    );
}

#[test]
fn a_value_written_into_each_element_of_an_array_is_counted_at_each() {
    let range = doc! { "$set": { "v": { "$range": [0, 10_000] } } };
    let long = "n".repeat(1 << 20);
    for (name, stage) in [
        ("$set", doc! { "$set": { "v.x": "$v" } }),
        ("$addFields, two names down", doc! { "$addFields": { "v.x.y": "$v" } }),
        ("the whole input", doc! { "$set": { "v.x": "$$ROOT" } }),
        ("$project", doc! { "$project": { "v.x": "$v" } }),
        ("names that are made", doc! { "$set": { (format!("v.{long}.x")): 1 } }),
        ("names, and no value", doc! { "$set": { (format!("v.{long}.x")): "$$REMOVE" } }),
    ] {
        let pipeline = [range.clone(), stage, doc! { "$project": { "n": { "$size": "$v" } } }];
        too_large(name, run(&pipeline, vec![doc! { "_id": 1 }]));
        // The same stages in an update.
        if !name.starts_with("$project") {
            let stages: Vec<Bson> = pipeline[..2].iter().cloned().map(Bson::Document).collect();
            let mut doc = doc! { "_id": 1 };
            too_large(name, UpdatePipeline::parse(&stages).unwrap().apply(&mut doc));
        }
    }
    // In arrays in an array.
    let rows: Vec<Bson> = (0..100).map(|_| Bson::Array(vec![Bson::Int32(1); 100])).collect();
    let input = vec![doc! { "_id": 1, "v": rows, "big": "x".repeat(10_000) }];
    too_large("arrays in an array", run(&[doc! { "$set": { "v.x": "$big" } }], input));
    // A value that fits as often as it is written is written.
    let input = vec![doc! { "_id": 1, "v": vec![1; 10], "big": "x".repeat(1 << 20) }];
    let out = run(&[doc! { "$set": { "v.x": "$big" } }], input).unwrap();
    assert_eq!(out[0].get_array("v").unwrap().len(), 10);
}

/// Each output of `$fill` and `$setWindowFields` is one place, and a place past the end of an
/// array fills the array up to there.
#[test]
fn the_nulls_before_a_position_are_measured_for_each_array() {
    let names: Vec<String> = (0..40).map(|n| format!("a{n}.1500000")).collect();
    let mut input = doc! { "_id": 1 };
    let (mut fills, mut outputs) = (Document::new(), Document::new());
    for (n, name) in names.iter().enumerate() {
        input.insert(format!("a{n}"), Bson::Array(vec![]));
        fills.insert(name, doc! { "value": 1 });
        outputs.insert(name, doc! { "$sum": 1 });
    }
    for stage in [
        doc! { "$fill": { "output": fills } },
        doc! { "$setWindowFields": { "sortBy": { "_id": 1 }, "output": outputs } },
    ] {
        too_large(&stage.to_string(), run(&[stage], vec![input.clone()]));
    }
}

/// A value and a name, and the places in the value the name leads to.
fn a_value() -> impl Strategy<Value = Bson> {
    let leaf = prop_oneof![
        (0..9i32).prop_map(Bson::Int32),
        "[a-c]{0,12}".prop_map(Bson::String),
        Just(Bson::Null),
    ];
    leaf.prop_recursive(4, 40, 4, |inner| {
        let name = prop::sample::select(vec!["a", "b", "0", "long"]);
        prop_oneof![
            prop::collection::vec(inner.clone(), 0..12).prop_map(Bson::Array),
            prop::collection::vec((name, inner), 0..4).prop_map(|fields| Bson::Document(
                fields.into_iter().map(|(k, v)| (k.into(), v)).collect()
            )),
        ]
    })
}

/// The levels around the deepest `mark` in `value`, and how many there are.
fn marks(value: &Bson, mark: &Bson, level: usize) -> (usize, usize) {
    if value == mark {
        return (level, 1);
    }
    let inside: Vec<_> = match value {
        Bson::Array(items) => items.iter().map(|item| marks(item, mark, level + 1)).collect(),
        Bson::Document(doc) => doc.values().map(|v| marks(v, mark, level + 1)).collect(),
        _ => Vec::new(),
    };
    inside.into_iter().fold((0, 0), |(deepest, all), (level, n)| (deepest.max(level), all + n))
}

proptest! {
    #![proptest_config(ProptestConfig { cases: 5_000, failure_persistence: None, ..ProptestConfig::default() })]

    /// What is found by going along the name is what the write does, to the byte.
    #[test]
    fn a_write_is_known_before_it_is_made(
        held in prop::collection::vec(a_value(), 3),
        path in prop::collection::vec(prop::sample::select(vec!["a", "b", "0", "long"]), 1..5),
    ) {
        let mut doc: Document =
            ["a", "b", "0"].into_iter().map(String::from).zip(held).collect();
        let name = path.join(".");
        let mark = Bson::Document(doc! { "marked": 1.5 });
        let writing = Writing::at(&doc, &name);
        let after = writing.admit("it", document_bytes(&doc), extent(&mark), usize::MAX).unwrap();
        write_stage_path(&mut doc, &name, Some(mark.clone()));
        prop_assert_eq!(after, document_bytes(&doc), "{} in {}", name, doc);
        let (deepest, places) = marks(&Bson::Document(doc.clone()), &mark, 0);
        prop_assert_eq!(places, writing.places, "{} in {}", name, doc);
        if places > 0 {
            prop_assert_eq!(deepest, writing.above, "{} in {}", name, doc);
        }
    }
}

// ---- the sort of a document by an array ----

/// Two keys that read one array sort a document by one tuple for each of its elements. A key
/// beside them is in every tuple.
#[test]
fn a_field_beside_the_array_a_document_sorts_by_is_not_copied_for_each_element() {
    let items: Vec<Bson> =
        (0..50_000).map(|n| Bson::Document(doc! { "x": 9 - n % 7, "y": n })).collect();
    let doc = doc! { "_id": 1, "a": items, "b": "x".repeat(1 << 20) };
    let keys = ["a.x", "a.y", "b"].map(|path| SortKey::new(path, false));
    let got = shape::sort_keys(&keys, &doc).unwrap();
    assert_eq!(got[..2], [Bson::Int32(3), Bson::Int32(6)]);
    assert_eq!(&got[2], doc.get("b").unwrap());
    let sorted = run(&[doc! { "$sort": { "a.x": 1, "a.y": -1, "b": 1 } }], vec![doc.clone()]);
    assert_eq!(sorted.unwrap(), [doc]);
}

/// A field at each level of a document holds nearly all of it.
#[test]
fn the_values_a_document_sorts_by_are_counted_together() {
    let doc = (0..100).fold(doc! { "s": "x".repeat(1 << 20) }, |inside, _| doc! { "n": inside });
    let by = |fields: usize| {
        let keys: Vec<SortKey> =
            (1..=fields).map(|n| SortKey::new(vec!["n"; n].join("."), false)).collect();
        shape::sort_keys(&keys, &doc)
    };
    assert_eq!(by(60).unwrap().len(), 60);
    let refused = by(70).unwrap_err();
    assert!(
        matches!(refused, Error::ValueTooLarge { what: "the sort key of a document", .. }),
        "{refused:?}"
    );
    let sort: Document = (1..=70).map(|n| (vec!["n"; n].join("."), Bson::Int32(1))).collect();
    let err = run(&[doc! { "$sort": sort }], vec![doc.clone()]).unwrap_err();
    assert!(matches!(err, Error::ValueTooLarge { .. }), "{err:?}");
}
