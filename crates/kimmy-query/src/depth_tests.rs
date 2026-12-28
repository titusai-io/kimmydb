//! How deep a value a query builds may be: 256 levels (`limits::MAX_QUERY_LEVELS`) of documents
//! and arrays within each other, and a `400` that says so for one more. What takes a value goes
//! down it by recursion, so one that is too deep ends the process with the stack of its thread
//! and nothing can catch that: a test of one runs in a child process, whose end fails the test
//! and not the suite.
//!
//! The levels are counted here by [`levels`], not by what is tested.

use std::process::Command;

use bson::{Bson, Document, doc};
use kimmy_core::limits::MAX_QUERY_LEVELS as MAX;
use kimmy_core::{Error, Result, path};

use crate::aggregate::{self, Limits};
use crate::budget::BufferBudget;
use crate::expr::Expr;
use crate::filter;
use crate::update_pipeline::UpdatePipeline;
use crate::{seed, shape, update};

/// The documents and arrays that lie within each other in `value`, itself included.
fn levels(value: &Bson) -> usize {
    match value {
        Bson::Document(d) => 1 + d.values().map(levels).max().unwrap_or(0),
        Bson::Array(items) => 1 + items.iter().map(levels).max().unwrap_or(0),
        _ => 0,
    }
}

fn levels_of(docs: &[Document]) -> usize {
    docs.iter().map(|d| 1 + d.values().map(levels).max().unwrap_or(0)).max().unwrap_or(0)
}

/// `leaf` inside `n` documents.
fn nested(leaf: impl Into<Bson>, n: usize) -> Bson {
    (0..n).fold(leaf.into(), |inside, _| Bson::Document(doc! {"v": inside}))
}

/// A dotted path of `n` names.
fn names(n: usize) -> String {
    vec!["a"; n].join(".")
}

fn run(pipeline: &[Document], input: Vec<Document>) -> Result<Vec<Document>> {
    let limits = Limits::default();
    let mut docs = input;
    for stage in aggregate::parse(pipeline)? {
        docs = aggregate::apply(&stage, docs, &limits)?;
    }
    Ok(docs)
}

fn eval(expr: impl Into<Bson>, input: &Document) -> Result<Bson> {
    Expr::parse(&expr.into())?.eval(input)
}

/// `got` is the refusal of a value that is too deep: the one kind of error, which is a `400`,
/// with the limit in its words.
#[track_caller]
fn refused<T>(what: &str, got: Result<T>) {
    match got {
        Err(Error::Limit(why)) => assert!(
            why.contains("deeper than 256 levels, the limit for a value in a query"),
            "{what}: {why}"
        ),
        Err(other) => panic!("{what}: refused as {other:?}"),
        Ok(_) => panic!("{what}: answered"),
    }
}

/// `got` is the refusal of a path of `MAX + 1` names: a `400`, which does not repeat the path.
#[track_caller]
fn refused_path<T>(what: &str, got: Result<T>) {
    match got {
        Err(Error::InvalidQuery(why) | Error::InvalidUpdate(why)) => assert!(
            why.contains("a dotted path may have at most 256 names, this one has 257")
                && !why.contains("a.a"),
            "{what}: {why}"
        ),
        other => panic!("{what}: {:?}", other.map(|_| "answered")),
    }
}

#[test]
fn an_expression_answers_256_levels_and_refuses_257() {
    // Each expression and the levels it puts around `$v`.
    let cases: Vec<(&str, Bson, usize)> = vec![
        ("an object literal", doc! {"a": "$v"}.into(), 1),
        ("one in another", doc! {"a": {"b": "$v"}}.into(), 2),
        ("an array literal", vec!["$v"].into(), 1),
        ("$map", doc! {"$map": {"input": [1, 2], "in": "$v"}}.into(), 1),
        ("$filter", doc! {"$filter": {"input": ["$v"], "cond": true}}.into(), 1),
        ("$zip", doc! {"$zip": {"inputs": [["$v"], [1]]}}.into(), 2),
        (
            "a default of $zip",
            doc! {"$zip": {"inputs": [[1, 2], [1]], "useLongestLength": true, "defaults": [1, "$v"]}}
                .into(),
            2,
        ),
        ("$objectToArray", doc! {"$objectToArray": {"k": "$v"}}.into(), 2),
        ("$setField", doc! {"$setField": {"field": "a", "input": {}, "value": "$v"}}.into(), 1),
        ("$mergeObjects", doc! {"$mergeObjects": [{"b": 1}, {"a": "$v"}]}.into(), 1),
        ("$concatArrays", doc! {"$concatArrays": [[1], ["$v"]]}.into(), 1),
        ("$slice", doc! {"$slice": [[1, "$v"], -1]}.into(), 1),
        ("$setUnion", doc! {"$setUnion": [[1], ["$v"]]}.into(), 1),
        ("$firstN", doc! {"$firstN": {"input": ["$v", 1], "n": 1}}.into(), 1),
        ("$let", doc! {"$let": {"vars": {"x": {"a": "$v"}}, "in": ["$$x"]}}.into(), 2),
        ("$cond", doc! {"$cond": [true, ["$v"], 1]}.into(), 1),
        (
            "$reduce",
            doc! {"$reduce": {"input": [1, 2, 3], "initialValue": "$v", "in": {"a": "$$value"}}}
                .into(),
            3,
        ),
        (
            "$reduce with $concatArrays",
            doc! {"$reduce": {"input": [1, 2], "initialValue": "$v",
                              "in": {"$concatArrays": [["$$value"]]}}}
            .into(),
            2,
        ),
    ];
    for (name, expr, adds) in cases {
        for leaf in [doc! {}.into(), Bson::Array(vec![])] {
            let input = |levels: usize| doc! {"v": nested(leaf.clone(), levels - 1)};
            let answer = eval(expr.clone(), &input(MAX - adds)).unwrap();
            assert_eq!(levels(&answer), MAX, "{name}");
            refused(name, eval(expr.clone(), &input(MAX - adds + 1)));
        }
    }
    // The pair `$arrayToObject` makes a field of is deeper than the field, so what refuses is
    // the pair.
    let field = doc! {"$arrayToObject": [[{"k": "a", "v": "$v"}]]};
    let answer = eval(field.clone(), &doc! {"v": nested(1, MAX - 2)}).unwrap();
    assert_eq!(levels(&answer), MAX - 1);
    refused("$arrayToObject", eval(field, &doc! {"v": nested(1, MAX - 1)}));
}

#[test]
fn the_levels_of_an_expression_are_refused_wherever_it_stands() {
    // Not in the answer, in an argument that the other one could decide without, and in a
    // variable: the value is not built, whoever reads it.
    let deep = |body: Document| doc! {"$reduce": {"input": {"$range": [0, 300]}, "initialValue": [], "in": body}};
    let too_deep = deep(doc! {"$concatArrays": [["$$value"]]});
    let none = Document::new();
    refused("$size", eval(doc! {"$size": too_deep.clone()}, &none));
    refused("$or", eval(doc! {"$or": [{"$eq": [too_deep.clone(), 1]}, true]}, &none));
    refused("$and", eval(doc! {"$and": [{"$eq": [too_deep.clone(), 1]}, false]}, &none));
    refused("$let", eval(doc! {"$let": {"vars": {"x": too_deep.clone()}, "in": ["$$x"]}}, &none));
    // A variable nobody reads is not evaluated.
    let unread = doc! {"$let": {"vars": {"x": too_deep}, "in": 1}};
    assert_eq!(eval(unread, &none).unwrap(), Bson::Int32(1));
}

#[test]
fn a_stage_answers_a_document_of_256_levels_and_refuses_257() {
    let everything = doc! {"documents": ["unbounded", "unbounded"]};
    let group = |acc: Document| vec![doc! {"$group": {"_id": null, "x": acc}}];
    let window = |acc: Document| {
        let mut output = acc;
        output.insert("window", everything.clone());
        vec![doc! {"$setWindowFields": {"sortBy": {"_id": 1}, "output": {"x": output}}}]
    };
    // Each stage and the levels it puts around `$v`, the document it answers included.
    let cases: Vec<(&str, Vec<Document>, usize)> = vec![
        ("$project", vec![doc! {"$project": {"x": {"a": "$v"}}}], 2),
        ("$project, dotted", vec![doc! {"$project": {"x.y.z": "$v"}}], 3),
        ("$project, a path in a path", vec![doc! {"$project": {"x": {"y.z": "$v"}}}], 3),
        ("$set", vec![doc! {"$set": {"x": ["$v"]}}], 2),
        ("$set, dotted", vec![doc! {"$set": {"x.y": "$v"}}], 2),
        ("$set, through arrays", vec![doc! {"$set": {"l.y": "$v"}}], 4),
        ("$set, onto a scalar", vec![doc! {"$set": {"_id.y": "$v"}}], 2),
        ("$addFields, the input", vec![doc! {"$addFields": {"x": "$$ROOT"}}], 2),
        ("$addFields, the input, dotted", vec![doc! {"$addFields": {"x.y": "$$ROOT"}}], 3),
        ("$replaceRoot", vec![doc! {"$replaceRoot": {"newRoot": {"a": ["$v"]}}}], 2),
        ("$replaceWith", vec![doc! {"$replaceWith": {"a": ["$v"]}}], 2),
        ("two stages", vec![doc! {"$set": {"v": ["$v"]}}, doc! {"$project": {"x": ["$v"]}}], 3),
        ("$push", group(doc! {"$push": "$v"}), 2),
        ("$push of the input", group(doc! {"$push": "$$ROOT"}), 3),
        ("$addToSet", group(doc! {"$addToSet": "$v"}), 2),
        ("$first", group(doc! {"$first": {"a": "$v"}}), 2),
        ("$max", group(doc! {"$max": {"a": "$v"}}), 2),
        ("$mergeObjects", group(doc! {"$mergeObjects": {"a": "$v"}}), 2),
        ("$firstN", group(doc! {"$firstN": {"input": "$v", "n": 2}}), 2),
        ("$maxN", group(doc! {"$maxN": {"input": "$v", "n": 2}}), 2),
        ("$top", group(doc! {"$top": {"output": ["$v"], "sortBy": {"_id": 1}}}), 2),
        ("$topN", group(doc! {"$topN": {"output": "$v", "sortBy": {"_id": 1}, "n": 2}}), 2),
        (
            "$topN of arrays",
            group(doc! {"$topN": {"output": ["$v"], "sortBy": {"_id": 1}, "n": 2}}),
            3,
        ),
        ("a $group _id", vec![doc! {"$group": {"_id": ["$v"]}}], 2),
        ("a $group _id of a field", vec![doc! {"$group": {"_id": {"a": "$v"}}}], 2),
        ("a $group _id of two", vec![doc! {"$group": {"_id": {"a": "$v", "b": 1}}}], 2),
        ("$sortByCount", vec![doc! {"$sortByCount": {"$ifNull": [["$v"], 1]}}], 2),
        (
            "$bucket",
            vec![
                doc! {"$bucket": {"groupBy": "$_id", "boundaries": [0, 9], "output": {"x": {"$push": "$v"}}}},
            ],
            2,
        ),
        (
            "$bucketAuto",
            vec![
                doc! {"$bucketAuto": {"groupBy": "$_id", "buckets": 1, "output": {"x": {"$push": "$v"}}}},
            ],
            2,
        ),
        (
            "the bounds of $bucketAuto",
            vec![doc! {"$bucketAuto": {"groupBy": "$v", "buckets": 1}}],
            2,
        ),
        ("a window's $push", window(doc! {"$push": "$v"}), 2),
        ("a window's $addToSet", window(doc! {"$addToSet": "$v"}), 2),
        ("a window's $last", window(doc! {"$last": {"a": "$v"}}), 2),
        (
            "a window's $shift",
            vec![doc! {"$setWindowFields": {"sortBy": {"_id": 1}, "output":
            {"x": {"$shift": {"output": ["$v"], "by": 0}}}}}],
            2,
        ),
        (
            "a window's output, dotted",
            vec![doc! {"$setWindowFields": {"sortBy": {"_id": 1}, "output":
            {"x.y": {"$last": "$v", "window": everything.clone()}}}}],
            2,
        ),
        ("$fill", vec![doc! {"$fill": {"output": {"x": {"value": ["$v"]}}}}], 2),
        ("$fill, dotted", vec![doc! {"$fill": {"output": {"x.y": {"value": "$v"}}}}], 2),
        ("$facet", vec![doc! {"$facet": {"f": [{"$match": {}}]}}], 3),
    ];
    for (name, pipeline, adds) in cases {
        for leaf in [doc! {}.into(), Bson::Array(vec![])] {
            let input = |levels: usize| {
                vec![doc! {"_id": 1, "v": nested(leaf.clone(), levels - 1), "l": [[{"y": 1}]]}]
            };
            let answer = run(&pipeline, input(MAX - adds))
                .unwrap_or_else(|e| panic!("{name}: refused at {MAX} levels: {e}"));
            assert_eq!(levels_of(&answer), MAX, "{name}");
            refused(name, run(&pipeline, input(MAX - adds + 1)));
        }
    }
}

#[test]
fn what_a_lookup_joins_and_the_document_it_joins_to_are_held_to_the_levels() {
    // The executor of `$lookup` and `$graphLookup` holds its matches here, then gives the array to
    // a document and has that checked.
    let of = |levels: usize| match nested(1, levels) {
        Bson::Document(d) => d,
        _ => unreachable!(),
    };
    for by_copy in [true, false] {
        let join = |levels: usize| {
            let mut held = BufferBudget::default().lease("the output of $lookup");
            let mut joined = aggregate::JoinedArray::new("the array $lookup builds", &mut held);
            match by_copy {
                true => joined.push_copy(&of(levels), None)?,
                false => joined.push_all(vec![of(levels)])?,
            }
            Ok(joined.finish())
        };
        assert_eq!(levels(&join(MAX - 1).unwrap()), MAX);
        refused("a joined document", join(MAX));
    }
    let max = Limits::default().max_document_bytes;
    aggregate::check_built_document(&of(MAX), max).unwrap();
    refused("a document a stage builds", aggregate::check_built_document(&of(MAX + 1), max));
}

#[test]
fn an_update_pipeline_builds_256_levels_and_refuses_257() {
    let update = |adds: usize| {
        let stage = doc! {"$set": {"v": nested("$v", 100)}};
        let rest = doc! {"$set": {"v": nested("$v", adds)}};
        let mut target = doc! {"_id": 1, "v": 1};
        UpdatePipeline::parse(&[stage.clone().into(), stage.into(), rest.into()])?
            .apply(&mut target)
            .map(|()| target)
    };
    // What may be stored is less, and is the storage layer's to say.
    assert_eq!(levels_of(&[update(MAX - 201).unwrap()]), MAX);
    refused("an update pipeline", update(MAX - 200));
}

#[test]
fn a_path_has_256_names_at_most_wherever_one_is_given() {
    type Case = (&'static str, fn(&str) -> Result<()>);
    fn stage(stage: Document) -> Result<()> {
        // Parsed and run, over a document that has the first names of the path and one without.
        run(&[stage], vec![doc! {"_id": 1, "a": {"a": {"b": 1}}}, doc! {"_id": 2}]).map(|_| ())
    }
    fn updating(spec: Document) -> Result<()> {
        update::parse(&spec)?;
        Ok(())
    }
    let cases: Vec<Case> = vec![
        ("a find projection", |p| shape::parse_find_projection(&doc! {p: 1}).map(|_| ())),
        ("a find projection that excludes", |p| {
            shape::parse_find_projection(&doc! {p: 0}).map(|_| ())
        }),
        ("a sort", |p| stage(doc! {"$sort": {p: 1}})),
        ("the sort of a find", |p| shape::parse_sort(&doc! {p: 1}).map(|_| ())),
        ("a field path", |p| eval(format!("${p}"), &Document::new()).map(|_| ())),
        ("a variable's path", |p| eval(format!("$$ROOT.{p}"), &Document::new()).map(|_| ())),
        ("$project", |p| stage(doc! {"$project": {p: 1}})),
        ("$project that excludes", |p| stage(doc! {"$project": {p: 0}})),
        ("$project, computed", |p| stage(doc! {"$project": {p: "$_id"}})),
        ("$set", |p| stage(doc! {"$set": {p: "$_id"}})),
        ("$set of $$REMOVE", |p| stage(doc! {"$set": {p: "$$REMOVE"}})),
        ("$set, a path in a path", |p| stage(doc! {"$set": {"a": {"a.a": {&p[6..]: 1}}}})),
        ("$unset", |p| stage(doc! {"$unset": p})),
        ("$unset of several", |p| stage(doc! {"$unset": ["b", p]})),
        ("$unwind", |p| stage(doc! {"$unwind": format!("${p}")})),
        ("includeArrayIndex", |p| {
            stage(doc! {"$unwind": {"path": "$_id", "includeArrayIndex": p}})
        }),
        ("a window's output", |p| {
            stage(doc! {"$setWindowFields": {"sortBy": {"_id": 1}, "output": {p: {"$sum": 1}}}})
        }),
        ("$fill", |p| stage(doc! {"$fill": {"output": {p: {"value": 1}}}})),
        ("a partition of $fill", |p| {
            stage(doc! {"$fill": {"partitionByFields": [p], "output": {"b": {"value": 1}}}})
        }),
        ("$densify", |p| {
            stage(doc! {"$densify": {"field": p, "range": {"step": 1, "bounds": [0, 2]}}})
        }),
        ("a partition of $densify", |p| {
            stage(doc! {"$densify": {"field": "_id", "partitionByFields": [p],
            "range": {"step": 1, "bounds": [0, 2]}}})
        }),
        ("the update $set", |p| updating(doc! {"$set": {p: 1}})),
        ("the update $unset", |p| updating(doc! {"$unset": {p: 1}})),
        ("the update $inc", |p| updating(doc! {"$inc": {p: 1}})),
        ("the update $push", |p| updating(doc! {"$push": {p: 1}})),
        ("the update $rename", |p| updating(doc! {"$rename": {p: "b"}})),
        ("the update $rename, to it", |p| updating(doc! {"$rename": {"b": p}})),
        ("an upsert's seed", |p| {
            let filter = filter::parse(&doc! {p: 1})?;
            let (mut seeded, mut claimed) = (Document::new(), Vec::new());
            seed::implied_equalities(&filter, &mut seeded, &mut claimed)
                .map_err(Error::InvalidUpdate)
        }),
        ("a write", |p| {
            path::set(&mut Document::new(), p, Bson::Int32(1)).map_err(Error::InvalidUpdate)
        }),
    ];
    for (name, of) in cases {
        of(&names(MAX)).unwrap_or_else(|e| panic!("{name}: refused at {MAX} names: {e}"));
        refused_path(name, of(&names(MAX + 1)));
    }
}

// ---------------------------------------------------------------------------
// In a child process: what would end this one
// ---------------------------------------------------------------------------

/// JavaScript code has a document of its own, its scope, whose levels are the value's.
#[test]
fn the_scope_of_code_is_a_level() {
    let code = |scope: Document| {
        Bson::JavaScriptCodeWithScope(bson::JavaScriptCodeWithScope { code: "f".into(), scope })
    };
    assert_eq!(crate::expr::extent(&Bson::JavaScriptCode("f".into())).levels, 0);
    assert_eq!(crate::expr::extent(&code(doc! {})).levels, 1);
    assert_eq!(crate::expr::extent(&code(doc! { "s": [[1]] })).levels, 3);
    // In a document, `MAX - 2` documents around the code's own scope are as deep as may be.
    let held = |n: usize| vec![doc! { "v": nested(code(doc! {}), n) }];
    let stage = [doc! { "$project": { "v": { "w": "$v" } } }];
    assert_eq!(run(&stage, held(MAX - 3)).unwrap().len(), 1);
    refused("code with scope", run(&stage, held(MAX - 2)));
}

/// `$$REMOVE` writes no value, and makes the documents around where it would be all the same.
#[test]
fn the_documents_made_around_nothing_are_levels() {
    // A document in `n` arrays: a name goes through them all.
    let held = |n: usize| {
        let v = (0..n).fold(Bson::Document(doc! {}), |inside, _| Bson::Array(vec![inside]));
        vec![doc! { "v": v }]
    };
    let stage = [doc! { "$set": { "v.a.b": "$$REMOVE" } }];
    let out = run(&stage, held(MAX - 3)).unwrap();
    assert_eq!(levels_of(&out), MAX);
    refused("$$REMOVE", run(&stage, held(MAX - 2)));
}

/// What `$fill` and `$setWindowFields` write is refused before it is written: the document is as
/// it was, and never as deep as the names and the value together.
#[test]
fn a_value_too_deep_for_its_path_is_not_written() {
    let mut doc = doc! { "_id": 1 };
    let written = aggregate::set_path(&mut doc, &names(200), nested(1, 57));
    refused("a path and a value", written);
    assert_eq!(doc, doc! { "_id": 1 });
    aggregate::set_path(&mut doc, &names(200), nested(1, 56)).unwrap();
    assert_eq!(levels_of(&[doc]), MAX);
}

/// The stack the tests below run on. A worker of the server has 2 MiB, the standard library's
/// default for a thread. This is a quarter of it, so that what passes here has room to stand on
/// the frames of a request; and it is not so small that a value of 256 levels does not fit,
/// whose walks take under 400 KiB in a release build. The frames of a debug build are several
/// times larger, and so is its stack.
const SMALL_STACK: usize = if cfg!(debug_assertions) { 4 << 20 } else { 512 << 10 };

/// Run `test`, the test of this module of that name, again in a process of its own, in which
/// `body` runs on a thread of [`SMALL_STACK`] bytes, or of as many as `KIMMY_DEPTH_STACK` says,
/// which is how the least that is enough is found. A stack that overflows there ends that
/// process, and fails this test.
fn in_a_child(test: &str, body: fn()) {
    const PROBE: &str = "KIMMY_DEPTH_PROBE";
    if std::env::var_os(PROBE).is_some() {
        let stack = std::env::var("KIMMY_DEPTH_STACK").map_or(SMALL_STACK, |s| s.parse().unwrap());
        std::thread::Builder::new().stack_size(stack).spawn(body).unwrap().join().unwrap();
        println!("DEPTH_PROBE_FINISHED");
        return;
    }
    let output = Command::new(std::env::current_exe().unwrap())
        .args(["--exact", &format!("depth_tests::{test}"), "--nocapture"])
        .env(PROBE, "1")
        .output()
        .unwrap();
    let said = String::from_utf8_lossy(&output.stdout);
    let last: Vec<&str> = said.lines().rev().take(3).collect();
    assert!(
        output.status.success() && said.contains("DEPTH_PROBE_FINISHED"),
        "the child did not finish ({}), and said last {last:?}: {}",
        output.status,
        String::from_utf8_lossy(&output.stderr)
    );
}

/// `{$reduce: ...}` over 20,000 numbers: a body that nests the value nests it as often.
fn reduced(initial: impl Into<Bson>, body: impl Into<Bson>) -> Document {
    doc! {"$reduce": {
        "input": {"$range": [0, 20_000]}, "initialValue": initial.into(), "in": body.into(),
    }}
}

/// The requests that ended a node before the levels were counted, each a few hundred bytes to a
/// few kilobytes.
#[test]
fn every_query_that_ended_a_node_is_refused() {
    in_a_child("every_query_that_ended_a_node_is_refused", || {
        let project = |v: Document| vec![doc! {"$project": {"v": v}}];
        let of_value = || reduced(1, doc! {"v": "$$value"});
        let forms = [
            ("an object literal", project(of_value())),
            ("an array literal", project(reduced(1, vec!["$$value"]))),
            (
                "$setField",
                project(reduced(
                    doc! {},
                    doc! {"$setField": {"field": "v", "input": {}, "value": "$$value"}},
                )),
            ),
            (
                "$mergeObjects",
                project(reduced(doc! {}, doc! {"$mergeObjects": [{"v": "$$value"}]})),
            ),
            (
                "$arrayToObject",
                project(reduced(doc! {}, doc! {"$arrayToObject": [[["v", "$$value"]]]})),
            ),
            (
                "$concatArrays",
                project(reduced(Bson::Array(vec![]), doc! {"$concatArrays": [["$$value"]]})),
            ),
            (
                "a result that is not returned",
                project(doc! {"$size": reduced(Bson::Array(vec![]), vec!["$$value"])}),
            ),
            ("60 $project stages", vec![doc! {"$project": {"v": nested("$v", 100)}}; 60]),
            ("60 $set stages", vec![doc! {"$set": {"v": nested("$v", 100)}}; 60]),
            (
                "1,000 $group stages",
                vec![doc! {"$group": {"_id": null, "v": {"$push": "$$ROOT"}}}; 1000],
            ),
            ("$match", vec![doc! {"$match": {"$expr": {"$ne": [of_value(), 1]}}}]),
        ];
        for (name, pipeline) in forms {
            refused(name, run(&pipeline, vec![doc! {"_id": 1}]));
        }
        let filter = filter::parse(&doc! {"$expr": {"$ne": [of_value(), 1]}}).unwrap();
        refused("a find", filter::matches(&filter, &doc! {"_id": 1}));
        let update = UpdatePipeline::parse(&[doc! {"$set": {"v": of_value()}}.into()]).unwrap();
        refused("an update pipeline", update.apply(&mut doc! {"_id": 1}));
    });
}

/// The same end by another way: a path is one string, which the limit on the nesting of a
/// request does not see, and had a document or a node of a tree for each of its names.
#[test]
fn a_path_of_any_length_is_refused() {
    in_a_child("a_path_of_any_length_is_refused", || {
        let long = names(400_000);
        let p = long.as_str();
        let too_long = |what: &str, got: Result<Vec<Document>>| {
            let why = got.expect_err(what).to_string();
            assert!(why.contains("at most 256 names, this one has 400000"), "{what}");
        };
        for stage in [
            doc! {"$project": {p: 1}},
            doc! {"$project": {p: 0}},
            doc! {"$project": {p: "$_id"}},
            doc! {"$set": {p: "$_id"}},
            doc! {"$unset": p},
            doc! {"$unwind": {"path": "$_id", "includeArrayIndex": p}},
            doc! {"$setWindowFields": {"sortBy": {"_id": 1}, "output": {p: {"$sum": 1}}}},
            doc! {"$fill": {"output": {p: {"value": 1}}}},
        ] {
            too_long(
                stage.keys().next().unwrap(),
                run(std::slice::from_ref(&stage), vec![doc! {"_id": 1}]),
            );
        }
        // A path in a path in a path: each is short, and what they are together is not.
        let nested_names =
            (0..100).fold(Bson::Int32(1), |inside, _| Bson::Document(doc! {names(200): inside}));
        let Bson::Document(spec) = nested_names else { unreachable!() };
        assert!(run(&[doc! {"$set": spec}], vec![doc! {}]).is_err());
        assert!(shape::parse_find_projection(&doc! {p: 1}).is_err());
        assert!(update::parse(&doc! {"$set": {p: 1}}).is_err());
        assert!(update::parse(&doc! {"$rename": {"q": p}}).is_err());
        let filter = filter::parse(&doc! {p: 1}).unwrap();
        assert!(seed::implied_equalities(&filter, &mut doc! {}, &mut Vec::new()).is_err());
        // One that is only read makes nothing.
        assert!(!filter::matches(&filter, &doc! {"a": {"a": 1}}).unwrap());
    });
}

/// The value of a variable is evaluated on the stack of what reads it, and the stack grows when
/// less is left than one evaluation may take: an expression as deep as a request may be, over a
/// value as deep as a query may build. Twelve variables, each read through the one before by
/// such an expression, on stacks of many sizes, so that the end of one falls in every part of an
/// evaluation.
#[test]
fn variables_read_through_each_other_over_the_deepest_value_run_on_any_stack() {
    in_a_child("variables_read_through_each_other_over_the_deepest_value_run_on_any_stack", || {
        const N: usize = 12;
        let mut body = Bson::String(format!("$$v{N}"));
        for k in (1..=N).rev() {
            let of = if k == 1 { "$v".into() } else { format!("$$v{}", k - 1) };
            let mut variable: Bson =
                doc! {"$cond": [{"$eq": [of.as_str(), of.as_str()]}, of.as_str(), 1]}.into();
            for _ in 0..47 {
                variable = doc! {"$ifNull": [variable, 1]}.into();
            }
            body = doc! {"$let": {"vars": {format!("v{k}"): variable}, "in": body}}.into();
        }
        assert!(levels(&body) <= 128, "a request may nest so deep: {}", levels(&body));
        for step in 0..32 {
            let body = body.clone();
            let stack = SMALL_STACK + step * SMALL_STACK / 32;
            let run = move || {
                let input = doc! {"v": nested(1, MAX - 1)};
                let answer = eval(body, &input).unwrap();
                assert_eq!(Some(&answer), input.get("v"));
            };
            std::thread::Builder::new().stack_size(stack).spawn(run).unwrap().join().unwrap();
        }
    });
}

/// SplitMix64: the same requests on every machine.
struct Random(u64);

/// How often the `$reduce`s of a random expression may go round: enough to nest past the limit.
const TURNS: usize = 200;

impl Random {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    fn below(&mut self, n: usize) -> usize {
        (self.next() % n as u64) as usize
    }

    /// A number that is mostly small, and now and then up to `most`.
    fn mostly_small(&mut self, most: usize) -> usize {
        1 + if self.below(3) == 0 { self.below(most) } else { self.below(4.min(most)) }
    }

    /// A field name, plain or dotted, of up to 300 names.
    fn name(&mut self) -> String {
        match self.below(4) {
            0 => names(self.mostly_small(300)),
            1 => "x.y".into(),
            2 => "l.v".into(),
            _ => "v".into(),
        }
    }

    /// A value to put inside another one.
    fn leaf(&mut self, turns: usize) -> Bson {
        match self.below(if turns < TURNS { 20 } else { 7 }) {
            0 => 1.into(),
            1 => "$$ROOT".into(),
            2 => "$_id".into(),
            3 => "$l".into(),
            4..=6 => "$v".into(),
            _ => "$$value".into(),
        }
    }

    /// An expression that builds, of at most `room` levels: a request has 128, and the stage
    /// takes a few. Its innermost value stands in it once, so that no repetition doubles it and
    /// the size limits are not what refuses. `turns` is how often a `$reduce` in it may go round,
    /// all of those within each other taken together; it is less than [`TURNS`] inside of one.
    fn expr(&mut self, room: usize, turns: usize) -> Bson {
        if room < 8 || self.below(6) == 0 {
            return self.leaf(turns);
        }
        let take = self.mostly_small(room - 7);
        match self.below(20) {
            0 | 1 => nested(self.expr(room - take, turns), take),
            2 => (0..take).fold(self.expr(room - take, turns), |e, _| Bson::Array(vec![e])),
            3 => doc! {"a": 1, self.name().replace('.', "_"): self.expr(room - 1, turns)}.into(),
            4 => doc! {"$map": {"input": [1], "in": self.expr(room - 2, turns)}}.into(),
            5 => doc! {"$filter": {"input": [self.expr(room - 3, turns)], "cond": true}}.into(),
            6..=8 => {
                let times = self.mostly_small(turns);
                doc! {"$reduce": {
                    "input": {"$range": [0, times as i32]},
                    "initialValue": self.leaf(turns),
                    "in": self.expr(room - 3, (turns / times).min(TURNS - 1)),
                }}
                .into()
            }
            9 => doc! {"$setField": {
                "field": "v", "input": {}, "value": self.expr(room - 3, turns),
            }}
            .into(),
            10 => doc! {"$mergeObjects": [{"b": 1}, {"v": self.expr(room - 4, turns)}]}.into(),
            11 => doc! {"$arrayToObject": [[["v", self.expr(room - 5, turns)]]]}.into(),
            12 => doc! {"$concatArrays": [[1], [self.expr(room - 3, turns)]]}.into(),
            13 => doc! {"$zip": {"inputs": [[self.expr(room - 5, turns)], [1, 2]]}}.into(),
            14 => doc! {"$objectToArray": {"k": self.expr(room - 2, turns)}}.into(),
            15 => doc! {"$let": {
                "vars": {"a": self.expr(room - 3, turns)}, "in": [1, "$$a"],
            }}
            .into(),
            16 => doc! {"$cond": [{"$eq": ["$v", "$v"]}, self.expr(room - 2, turns), 1]}.into(),
            17 => doc! {"$ifNull": [self.expr(room - 2, turns), 1]}.into(),
            18 => doc! {"$size": [[self.expr(room - 3, turns)]]}.into(),
            _ => doc! {"$slice": [[self.expr(room - 3, turns)], 1]}.into(),
        }
    }

    /// A stage, most often one that builds.
    fn stage(&mut self) -> Document {
        let e = self.expr(110, TURNS);
        match self.below(30) {
            0..=2 => doc! {"$project": {self.name(): ["$_id", e]}},
            3..=6 => doc! {"$set": {self.name(): e}},
            7 => doc! {"$set": {"x": {self.name(): {self.name(): e}}}},
            8 => doc! {"$replaceRoot": {"newRoot": {"v": e}}},
            9 => doc! {"$group": {"_id": null, "v": {"$push": e}}},
            10 => doc! {"$group": {"_id": {"v": e}, "v": {"$addToSet": "$v"}}},
            11 => doc! {"$group": {"_id": e, "v": {"$first": "$$ROOT"}}},
            12 => doc! {"$group": {"_id": null, "v": {"$mergeObjects": {"v": e}}}},
            13 => {
                doc! {"$group": {"_id": null, "v": {"$topN": {"n": 2, "output": e, "sortBy": {"v": 1}}}}}
            }
            14 => {
                doc! {"$bucketAuto": {"groupBy": e, "buckets": 2, "output": {"v": {"$push": "$v"}}}}
            }
            15 => doc! {"$setWindowFields": {
                "partitionBy": "$x", "sortBy": {"_id": 1}, "output": {self.name(): {"$push": e}},
            }},
            16 => doc! {"$fill": {"output": {self.name(): {"value": e}}}},
            17 => doc! {"$facet": {"v": [{"$set": {"v": e}}], "l": [{"$sort": {"v": 1}}]}},
            18 => doc! {"$unwind": {
                "path": "$v", "includeArrayIndex": self.name(), "preserveNullAndEmptyArrays": true,
            }},
            19 => doc! {"$match": {"$expr": {"$ne": [e, "$v"]}}},
            20 => doc! {"$sort": {self.name(): 1, "v": -1}},
            // It is evaluated for every level of the document, so it is a short one.
            21 => {
                let e = nested("$v", self.mostly_small(100));
                doc! {"$redact": {"$cond": [{"$eq": [e, 1]}, "$$KEEP", "$$DESCEND"]}}
            }
            22 => doc! {"$sortByCount": {"$ifNull": [e, 1]}},
            23 => doc! {"$unset": self.name()},
            24 => doc! {"$project": {self.name(): 1}},
            _ => doc! {"$set": {self.name(): nested("$v", 100)}},
        }
    }
}

/// What is done with every value a query builds: it is copied, compared, encoded and dropped.
/// Answers how many bytes they are encoded.
fn handled(docs: &[Document]) -> usize {
    let mut bytes = 0;
    for doc in docs {
        let copy = Bson::Document(doc.clone());
        assert!(kimmy_core::cmp::canonical_cmp(&copy, &copy).is_eq());
        assert!(!format!("{copy}").is_empty());
        bytes += bson::serialize_to_vec(doc).unwrap().len();
    }
    bytes
}

/// Nothing but an answer, or a refusal that is a `400`. A value over 16 MiB is another refusal,
/// which these requests do not come to.
#[track_caller]
fn refusal_of_a_request(seed: u64, err: &Error) {
    assert!(
        matches!(err, Error::Limit(_) | Error::InvalidQuery(_) | Error::InvalidUpdate(_)),
        "seed {seed}: {err:?}"
    );
}

/// Random pipelines and updates that nest what they are given: every one ends in an answer of at
/// most 256 levels or in a `400`, on a small stack.
#[test]
fn random_nested_queries_end_in_an_answer_or_a_refusal() {
    in_a_child("random_nested_queries_end_in_an_answer_or_a_refusal", || {
        let (mut answered, mut too_deep, mut deepest) = (0, 0, 0);
        for seed in 0..250 {
            println!("seed {seed}");
            let random = &mut Random(seed);
            let input = || {
                let l = Bson::Array(vec![Bson::Document(doc! {"v": 1}), 2.into()]);
                vec![doc! {"_id": 1, "v": {"v": [1]}, "l": l}, doc! {"_id": 2}]
            };
            let stages: Vec<Document> = (0..1 + random.below(8))
                .flat_map(|_| {
                    let stage = random.stage();
                    vec![stage; random.mostly_small(3)]
                })
                .collect();
            let limits = Limits::default();
            let run = |mut docs: Vec<Document>| {
                for stage in aggregate::parse(&stages)? {
                    docs = aggregate::apply(&stage, docs, &limits)?;
                    assert!(levels_of(&docs) <= MAX, "seed {seed}: {}", stage.name());
                    // A stage that adds a copy of its input doubles it: enough of those, and what
                    // is tested is the limit on the size, slowly.
                    if handled(&docs) > 8_000 {
                        break;
                    }
                }
                Ok(docs)
            };
            match run(input()) {
                Ok(out) => {
                    answered += 1;
                    deepest = deepest.max(levels_of(&out));
                }
                Err(err) => {
                    refusal_of_a_request(seed, &err);
                    too_deep += usize::from(matches!(err, Error::Limit(_)));
                }
            }
            // An update: a pipeline, and operators.
            let spec = Bson::Document(doc! {"$set": {random.name(): random.expr(110, TURNS)}});
            for mut target in input() {
                let updated = UpdatePipeline::parse(std::slice::from_ref(&spec))
                    .and_then(|update| update.apply(&mut target));
                match updated {
                    Ok(()) => assert!(levels_of(&[target]) <= MAX, "seed {seed}: the update"),
                    Err(err) => refusal_of_a_request(seed, &err),
                }
            }
            let (name, value) = (names(random.mostly_small(300)), nested(1, random.below(110)));
            // Operators write a value of the request below as many names, which is more than may
            // be stored; the storage layer refuses it, and it has to live until then.
            let mut target = doc! {"_id": 1};
            let updated = update::parse(&doc! {"$set": {name.as_str(): value.clone()}})
                .and_then(|spec| update::apply(&spec, &mut target, 0));
            match updated {
                Ok(()) => assert!(handled(&[target]) > 0),
                Err(err) => refusal_of_a_request(seed, &err),
            }
            let filter = filter::parse(&doc! {name.as_str(): value}).unwrap();
            let _ = seed::implied_equalities(&filter, &mut Document::new(), &mut Vec::new());
        }
        println!("answered {answered}, too deep {too_deep}, deepest answer {deepest}");
        // The requests are worth running only if they come near the limit from both sides.
        assert!(answered > 100 && too_deep > 30 && deepest > 200);
    });
}
