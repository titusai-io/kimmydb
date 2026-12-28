//! How often one value is written: a value of a few megabytes written to each of a few thousand
//! elements, or copied beside each of them, took all the memory of the node before the document
//! it was written into was measured. It is counted as often as it is written, before it is.
//!
//! What is refused here in a moment took from 7 to 100 GB. The last part is about reading: one
//! value of a document, copied for each operand that names it.

use bson::{Bson, Document, doc};
use kimmy_core::{Error, Result};
use proptest::prelude::*;

use crate::aggregate::{self, Limits, Writing, write_stage_path};
use crate::budget::{ExpressionMemory, in_hand_bytes};
use crate::expr::held::held;
use crate::expr::{Expr, Holding, document_bytes, extent};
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

/// Only the places a value is written to count for how deep it will lie. An array on the way with
/// nothing in it takes none, however deep it is beside them.
#[test]
fn an_empty_array_on_the_way_is_no_level_above_the_value() {
    let within =
        |n: usize, inside: Bson| (0..n).fold(inside, |inside, _| Bson::Array(vec![inside]));
    let empty = within(199, Bson::Array(vec![]));
    let deep = doc! { "_id": 1, "v": [{}, empty], "w": within(100, 1.into()) };
    let out = run(&[doc! { "$set": { "v.x": "$w" } }], vec![deep.clone()]).unwrap();
    assert_eq!(out[0].get_array("v").unwrap()[0].as_document().unwrap().get("x"), deep.get("w"));
    // One that holds something takes the value there.
    let held = doc! { "_id": 1, "v": [{}, within(199, 1.into())], "w": within(100, 1.into()) };
    let refused = run(&[doc! { "$set": { "v.x": "$w" } }], vec![held]).unwrap_err();
    assert!(matches!(refused, Error::Limit(_)), "{refused:?}");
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
    let memory = ExpressionMemory::new(75 << 20);
    let _memory = memory.scope();
    let by = |fields: usize| {
        let keys: Vec<SortKey> =
            (1..=fields).map(|n| SortKey::new(vec!["n"; n].join("."), false)).collect();
        shape::sort_keys(&keys, &doc)
    };
    assert_eq!(by(60).unwrap().len(), 60);
    let refused = by(70).unwrap_err();
    assert!(matches!(refused, Error::ValueTooLarge { max, .. } if max == 75 << 20), "{refused:?}");
    let sort: Document = (1..=70).map(|n| (vec!["n"; n].join("."), Bson::Int32(1))).collect();
    let err = run(&[doc! { "$sort": sort }], vec![doc.clone()]).unwrap_err();
    assert!(matches!(err, Error::ValueTooLarge { .. }), "{err:?}");
}

// ---- what an expression holds while it is evaluated ----

/// The memory these tests give to expressions, and what a member of 400 MiB does.
const MEMORY: usize = 100 << 20;

/// The fields are 4 MiB each: seven, and a copy of each, are within [`MEMORY`], and thirty are not.
fn large() -> Document {
    let text = "x".repeat(4 << 20);
    doc! { "_id": 1, "s": &text, "v": [&text], "d": { "x": &text } }
}

/// Whether `expr` was refused for what it held. It holds nothing once it has ended.
fn held_too_much(expr: impl Into<Bson>, input: &Document) -> bool {
    let expr = expr.into();
    let memory = ExpressionMemory::new(MEMORY);
    let scope = memory.scope();
    let got = Expr::parse(&expr).unwrap().eval(input);
    assert_eq!(held(), 0, "{expr}");
    drop(scope);
    assert_eq!(memory.used(), 0, "{expr}");
    matches!(got, Err(Error::ValueTooLarge { what: "the values in hand", bytes, max, .. })
        if max == MEMORY && bytes > max)
}

/// A copy of a value that an operator would read where it is.
fn made(of: &str) -> Bson {
    doc! { "$cond": [true, of, 1] }.into()
}

/// One request can name a field of a document as often as it has room for, and each copy
/// is in hand until the operator has all of them.
#[test]
fn the_operands_of_an_expression_are_counted_together() {
    let doc = large();
    let vars = |n: usize| (0..n).map(|i| (format!("x{i}"), "$v".into())).collect::<Document>();
    type Of<'a> = Box<dyn Fn(usize) -> Document + 'a>;
    let cases: Vec<(&str, Of<'_>)> = vec![
        ("$setUnion", Box::new(|n| doc! { "$size": { "$setUnion": vec!["$v"; n] } })),
        ("$sum", Box::new(|n| doc! { "$sum": vec![made("$v"); n] })),
        ("$max", Box::new(|n| doc! { "$max": vec![made("$d"); n] })),
        ("$stdDevPop", Box::new(|n| doc! { "$stdDevPop": vec![made("$s"); n] })),
        ("$add", Box::new(|n| doc! { "$add": vec!["$v"; n] })),
        ("$concat", Box::new(|n| doc! { "$concat": vec!["$s"; n] })),
        ("$concatArrays", Box::new(|n| doc! { "$concatArrays": vec!["$v"; n] })),
        ("$mergeObjects", Box::new(|n| doc! { "$mergeObjects": vec!["$$ROOT.d"; n] })),
        ("$zip", Box::new(|n| doc! { "$zip": { "inputs": vec![made("$v"); n] } })),
        (
            "the defaults of $zip",
            Box::new(|n| {
                let inputs = vec![Bson::Array(vec![]); n];
                doc! { "$zip": { "inputs": inputs, "useLongestLength": true, "defaults": vec!["$v"; n] } }
            }),
        ),
        (
            "$let",
            Box::new(|n| {
                // Each twice, or its value would go to the one place that reads it.
                let read: Vec<Bson> =
                    (0..2 * n).map(|i| doc! { "$size": format!("$$x{}", i / 2) }.into()).collect();
                doc! { "$let": { "vars": vars(n), "in": { "$add": read } } }
            }),
        ),
    ];
    for (name, of) in cases {
        assert!(held_too_much(of(40), &doc), "{name}");
        assert!(!held_too_much(of(7), &doc), "{name}");
    }
    // A variable that is not read is not evaluated, and one is evaluated once.
    let read_one = doc! { "$let": { "vars": vars(400), "in": { "$add": vec![doc! { "$size": "$$x7" }; 400] } } };
    assert!(!held_too_much(read_one, &doc));
}

/// What is only looked at is in the document or in a variable, and nowhere else.
#[test]
fn a_field_that_is_only_read_is_not_in_hand() {
    let doc = large();
    let of = |name: &str| vec![Bson::from(name); 400];
    let mut zipped = of("$v");
    zipped.push(Bson::Array(vec![]));
    let mut nested = Bson::Int32(1);
    for _ in 0..15 {
        nested =
            doc! { "$max": ["$s", { "$size": { "$filter": { "input": "$v", "cond": nested } } }] }
                .into();
    }
    for expr in [
        doc! { "$setEquals": of("$v") },
        doc! { "$sum": of("$v") },
        doc! { "$min": of("$d") },
        doc! { "$stdDevPop": of("$s") },
        doc! { "$zip": { "inputs": zipped } },
        doc! { "$let": { "vars": { "x": "$v" }, "in": { "$max": of("$$x") } } },
        doc! { "$strLenCP": nested },
    ] {
        let before = crate::expr::held::measured();
        assert!(!held_too_much(expr.clone(), &doc));
        // The variable that is kept, and nothing else.
        let kept = usize::from(expr.contains_key("$let"));
        assert_eq!(crate::expr::held::measured() - before, kept, "{expr}");
    }
    // A variable that one place reads goes there: the next is made when it is gone.
    let vars: Document = (0..400).map(|i| (format!("x{i}"), "$v".into())).collect();
    let read: Vec<Bson> = (0..400).map(|i| doc! { "$size": format!("$$x{i}") }.into()).collect();
    assert!(!held_too_much(doc! { "$let": { "vars": vars, "in": { "$add": read } } }, &doc));
}

/// A document that takes most of the memory can be added to and turned over: the operator goes on
/// with the copy it was given and has no other beside it.
#[test]
fn an_operator_that_changes_a_document_has_one_copy_of_it() {
    let doc = doc! { "_id": 1, "v": vec![Bson::from(doc! { "a": 1 }); 100_000] };
    let all = in_hand_bytes(&doc.clone().into());
    assert!((MEMORY / 2 + MEMORY / 20..MEMORY * 9 / 10).contains(&all), "{all}");
    let more = doc! { "$mergeObjects": ["$$ROOT", { "z": "$_id" }] };
    for expr in [
        more.clone(),
        doc! { "$mergeObjects": ["$gone", "$$ROOT", { "z": "$_id" }, { "y": "$_id" }] },
        doc! { "$size": { "$objectToArray": more } },
        doc! { "$setField": { "field": "z", "input": "$$ROOT", "value": "$_id" } },
    ] {
        assert!(!held_too_much(expr.clone(), &doc), "{expr}");
    }
    // Two copies are two.
    assert!(held_too_much(doc! { "$mergeObjects": [{ "a": "$$ROOT" }, { "b": "$$ROOT" }] }, &doc));
}

/// Each expression holds one value while it evaluates the one inside it. The frames of a debug
/// build are large, and this is about the values.
#[test]
fn what_expressions_inside_each_other_hold_is_counted_together() {
    let stack = std::thread::Builder::new().stack_size(64 << 20);
    stack.spawn(hold_inside_each_other).unwrap().join().unwrap();
}

fn hold_inside_each_other() {
    let doc = large();
    let nested = |of: &dyn Fn(Bson) -> Document, leaf: Bson, n: usize| {
        (0..n).fold(leaf, |inside, _| of(inside).into())
    };
    let one = Bson::Int32(1);
    type Around = fn(Bson) -> Document;
    let cases: [(&str, Bson, Around); 15] = [
        ("an operand", one.clone(), |x| doc! { "$max": [made("$s"), x] }),
        ("an accumulator's", one.clone(), |x| doc! { "$sum": [made("$v"), x] }),
        ("an array", one.clone(), |x| doc! { "$size": [["$s", x]] }),
        ("a document", one.clone(), |x| doc! { "$type": { "a": "$s", "b": x } }),
        ("$let", one.clone(), |x| {
            let body = doc! { "$add": [{ "$size": "$$y" }, { "$size": "$$y" }, x] };
            doc! { "$let": { "vars": { "y": "$v" }, "in": body } }
        }),
        ("$map", one.clone(), |x| doc! { "$size": { "$map": { "input": made("$v"), "in": x } } }),
        ("what $map has built", one.clone(), |x| {
            let either = doc! { "$cond": [{ "$eq": ["$$this", 1] }, "$s", x] };
            doc! { "$size": { "$map": { "input": [1, 2], "in": either } } }
        }),
        ("$filter", one.clone(), |x| {
            doc! { "$size": { "$filter": { "input": made("$v"), "cond": x } } }
        }),
        ("$reduce", one.clone(), |x| {
            doc! { "$reduce": { "input": made("$v"), "initialValue": 0, "in": x } }
        }),
        ("the value of $reduce", one.clone(), |x| {
            doc! { "$reduce": { "input": [1], "initialValue": "$s", "in": x } }
        }),
        ("$setField", one.clone(), |x| {
            doc! { "$type": { "$setField": { "field": "q", "input": "$d", "value": x } } }
        }),
        ("$replaceAll", "z".into(), |x| {
            doc! { "$replaceAll": { "input": "$s", "find": "y", "replacement": x } }
        }),
        ("$regexMatch", one.clone(), |x| {
            doc! { "$regexMatch": { "input": "$s", "regex": { "$cond": [x, "a", "b"] } } }
        }),
        ("$dateToString", "UTC".into(), |x| {
            doc! { "$dateToString": { "date": "$v", "timezone": x } }
        }),
        ("$dateFromString", one.clone(), |x| {
            doc! { "$dateFromString": { "dateString": "$s", "onError": x } }
        }),
    ];
    for (name, leaf, around) in cases {
        assert!(held_too_much(nested(&around, leaf.clone(), 30), &doc), "{name}");
        assert!(!held_too_much(nested(&around, leaf, 7), &doc), "{name}");
    }
    // One that has done with a value before it goes on holds none.
    let around: Around = |x| doc! { "$convert": { "input": "$v", "to": "int", "onError": x } };
    assert!(!held_too_much(nested(&around, one.clone(), 30), &doc));
    let around: Around =
        |x| doc! { "$ifNull": [{ "$cond": [{ "$size": "$v" }, Bson::Null, 1] }, x] };
    assert!(!held_too_much(nested(&around, one, 30), &doc));
}

/// The variables of a `$lookup` are held for its whole sub-pipeline, and what its expressions
/// hold is counted with them.
#[test]
fn the_variables_of_a_lookup_are_counted_with_what_reads_them() {
    let doc = large();
    let vars = |n: usize| -> Vec<(String, Expr)> {
        (0..n).map(|i| (format!("x{i}"), Expr::parse(&"$v".into()).unwrap())).collect()
    };
    let memory = ExpressionMemory::new(MEMORY);
    let _memory = memory.scope();
    let refused = aggregate::bind_let(&vars(40), &doc, &[]).unwrap_err();
    assert!(matches!(refused, Error::ValueTooLarge { .. }), "{refused:?}");
    assert_eq!(held(), 0);
    let bound = aggregate::bind_let(&vars(12), &doc, &[]).unwrap();
    assert_eq!(held(), 12 * in_hand_bytes(doc.get("v").unwrap()));
    let sum =
        |n: usize| Expr::parse(&doc! { "$sum": vec![made("$v"); n] }.into()).unwrap().eval(&doc);
    assert!(sum(12).is_err());
    drop(bound);
    assert_eq!(held(), 0);
    sum(12).unwrap();
}

#[test]
fn what_is_held_is_given_back() {
    let text = |n: usize| Bson::from("x".repeat(n));
    let memory = ExpressionMemory::new(MEMORY);
    let _memory = memory.scope();
    let mut a = Holding::default();
    // The first of it is the thread's own, and is not drawn.
    a.hold_to(1 << 20).unwrap();
    assert_eq!((held(), memory.used()), (1 << 20, 0));
    a.hold_to(MEMORY).unwrap();
    assert_eq!((held(), memory.used()), (MEMORY, MEMORY - (1 << 20)));
    {
        // A number is not counted, and what is refused is not either.
        let mut b = Holding::default();
        b.hold(&1.into()).unwrap();
        b.hold(&text(2 << 20)).unwrap_err();
        b.hold_all(&[text(2 << 20)]).unwrap_err();
        b.hold_all(&[]).unwrap();
        assert_eq!((b.bytes(), held()), (0, MEMORY));
        // Nor is it left drawn: another request finds what there is.
        assert_eq!(memory.used(), MEMORY - (1 << 20));
        // What is counted already is not counted again.
        a.hold_to(MEMORY).unwrap();
        a.hold_to(100).unwrap();
        assert_eq!(held(), 100);
        assert!(memory.used() <= 4 << 20, "{}", memory.used());
        b.hold(&text(2 << 20)).unwrap();
        assert_eq!(held(), 100 + in_hand_bytes(&text(2 << 20)));
    }
    assert_eq!(held(), 100);
    drop(a);
    assert_eq!(held(), 0);
}

/// Two requests share the memory: what one has the other does not.
#[test]
fn the_memory_is_shared_by_the_threads_of_a_node() {
    let memory = ExpressionMemory::new(MEMORY);
    let (held_up, has_it) = std::sync::mpsc::channel();
    let (done, may_go) = std::sync::mpsc::channel::<()>();
    std::thread::scope(|threads| {
        let other = memory.clone();
        threads.spawn(move || {
            let _memory = other.scope();
            let mut held = Holding::default();
            held.hold_to(MEMORY * 3 / 4).unwrap();
            held_up.send(()).unwrap();
            may_go.recv().unwrap();
        });
        has_it.recv().unwrap();
        {
            let _memory = memory.scope();
            let mut held = Holding::default();
            held.hold_to(MEMORY / 8).unwrap();
            let refused = held.hold_to(MEMORY / 2).unwrap_err();
            let Error::MemoryBusy { setting, .. } = refused else { panic!("{refused:?}") };
            assert_eq!(setting, "aggregate.expression_memory_bytes");
        }
        done.send(()).unwrap();
    });
    assert_eq!(memory.used(), 0);
    let _memory = memory.scope();
    Holding::default().hold_to(MEMORY / 2).unwrap();
}

/// A loop that builds a value walks neither its input nor anything it has in hand at any step.
#[test]
fn an_ordinary_loop_measures_nothing() {
    let doc = doc! { "v": (0..50).collect::<Vec<i32>>() };
    let into = |body: Document, seed: Bson| {
        doc! { "$reduce": { "input": "$v", "initialValue": seed, "in": body } }
    };
    let array = into(doc! { "$concatArrays": ["$$value", ["$$this"]] }, Bson::Array(vec![]));
    let fields = into(doc! { "$mergeObjects": ["$$value", { "a": "$$this" }] }, doc! {}.into());
    let text = into(doc! { "$concat": ["$$value", { "$toString": "$$this" }] }, "".into());
    for expr in [array, fields, text] {
        let before = crate::expr::held::measured();
        Expr::parse(&expr.clone().into()).unwrap().eval(&doc).unwrap();
        assert_eq!(crate::expr::held::measured() - before, 0, "{expr}");
    }
}
