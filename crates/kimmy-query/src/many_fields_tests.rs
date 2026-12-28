//! Updates, filters and projections of many names or many values: the answer is that of one after
//! the other, and the time is not their product.
//!
//! Each of these took from seconds to minutes for a request of a few kilobytes, over one document,
//! while it held the writer of the node.

use std::time::{Duration, Instant};

use bson::{Bson, Document, doc};
use kimmy_core::deadline::looks_of;
use proptest::prelude::*;

use crate::filter;
use crate::shape;
use crate::update::{self, apply};

/// Far more than any of the work below takes, and far less than it took: the least was 13 seconds
/// in a build that is optimised.
const SOON: Duration = Duration::from_secs(8);

fn soon<T>(what: &str, work: impl FnOnce() -> T) -> T {
    let began = Instant::now();
    let out = work();
    let took = began.elapsed();
    eprintln!("{what}: {took:?}");
    assert!(took < SOON, "{what} took {took:?}");
    out
}

fn fields(n: usize) -> Document {
    (0..n).map(|i| (format!("f{i}"), Bson::Int32(i as i32))).collect()
}

fn updated(update: &Document, doc: &Document) -> Document {
    let mut out = doc.clone();
    apply(&update::parse(update).unwrap(), &mut out, 0).unwrap();
    out
}

/// The document after the names of `$unset` are taken out one after the other.
fn one_by_one(doc: &Document, names: &[String]) -> Document {
    let mut out = doc.clone();
    for name in names {
        updated_in(&mut out, &doc! { "$unset": { name: "" } });
    }
    out
}

fn updated_in(doc: &mut Document, update: &Document) {
    apply(&update::parse(update).unwrap(), doc, 0).unwrap();
}

/// `$unset` and `$rename` of any number of fields, beside operators that write next to them.
#[test]
fn fields_taken_out_together_leave_what_they_leave_one_by_one() {
    let nested = |n: usize| {
        let mut d = doc! { "_id": 1, "in": { "side": 1, "wide": fields(n) }, "last": 1 };
        d.insert(
            "list",
            vec![Bson::Document(fields(n)), Bson::Int32(7), Bson::Document(fields(3))],
        );
        d.extend(fields(n));
        d
    };
    for many in [1, 31, 32, 33, 34, 100, 300] {
        let doc = nested(many + many / 2 + 4);
        // Every other one, the last ones first, in each of the documents, and some not there.
        let mut names: Vec<String> = Vec::new();
        for i in (0..many).rev() {
            for under in ["", "in.wide.", "list.0."] {
                names.push(format!("{under}f{}", i + i / 2));
            }
        }
        names.extend(["no".into(), "in.no.no".into(), "list.1".into(), "list.9.f1".into()]);
        let unset: Document = names.iter().map(|n| (n.clone(), Bson::Int32(0))).collect();
        let want = one_by_one(&doc, &names);
        assert_eq!(updated(&doc! { "$unset": unset.clone() }, &doc), want, "{many}");
        assert_eq!(want["list"].as_array().unwrap()[1], Bson::Null);

        // Written to on both sides of the ones that go.
        let set = doc! { "in.wide.new": 1, "new.x": 2, "last": 3, "in.wide.f2": { "x": 1 } };
        let both = updated(&doc! { "$set": set.clone(), "$unset": unset }, &doc);
        assert_eq!(both, updated(&doc! { "$set": set }, &want), "{many}: with a $set");

        // `$rename`: each source is gone and each target is there, in the order they are written.
        let renames: Document = (0..many)
            .map(|i| (format!("f{}", i + i / 2), Bson::String(format!("in.wide.g{i}"))))
            .collect();
        let mut one = doc.clone();
        for (from, to) in &renames {
            updated_in(&mut one, &doc! { "$rename": { from: to.clone() } });
        }
        assert_eq!(updated(&doc! { "$rename": renames }, &doc), one, "{many}: $rename");
    }
}

/// `$rename`s one after the other, each source taken out before its target is written, and the new
/// fields put in order at the end.
fn renamed_one_by_one(doc: &Document, renames: &[(String, String)]) -> Document {
    let mut out = doc.clone();
    let mut created = crate::path::Created::new();
    for (from, to) in renames {
        let Some(value) = crate::path::get_checked(&out, from).cloned() else { continue };
        crate::path::unset_checked(&mut out, from);
        crate::path::set_checked(&mut out, to, value, &mut created).unwrap();
    }
    crate::path::settle_created(&mut out, &created);
    out
}

fn renamed(doc: &Document, renames: &[(String, String)]) -> Document {
    let names: Document = renames.iter().map(|(a, b)| (a.clone(), b.clone().into())).collect();
    updated(&doc! { "$rename": names }, doc)
}

/// The two places of a `$rename` can be one, or one inside the other: what was there goes before
/// the value is written, among any number of others.
#[test]
fn a_rename_onto_itself_its_parent_or_its_child_keeps_its_value() {
    let one = doc! { "a": { "a": 1, "b": 2 }, "c": 3 };
    let cases = [
        ("x", "x", one.clone()),
        ("x", "x.b", doc! { "b": one.clone() }),
        ("x", "x.b.c", doc! { "b": { "c": one.clone() } }),
        ("x.a", "x.a", doc! { "c": 3, "a": { "a": 1, "b": 2 } }),
        ("x.a", "x.a.b", doc! { "c": 3, "a": { "b": { "a": 1, "b": 2 } } }),
        ("x.a", "x", doc! { "a": 1, "b": 2 }),
        ("x.c", "x", doc! {}),
    ];
    for (from, to, want) in cases {
        for others in [0, 1, 30, 31, 32, 33, 34, 100, 300] {
            let mut doc = doc! { "_id": 1, "x": one.clone(), "last": 1 };
            doc.extend(fields(others));
            let mut renames: Vec<(String, String)> =
                (0..others).map(|i| (format!("f{i}"), format!("g{i}"))).collect();
            renames.insert(others / 2, (from.into(), to.into()));
            let got = renamed(&doc, &renames);
            // `==` of documents does not look at the order of their fields.
            let want = if want.is_empty() { Bson::Int32(3) } else { want.clone().into() };
            assert_eq!(format!("{:?}", got.get("x")), format!("{:?}", Some(&want)), "{others}");
            let whole = renamed_one_by_one(&doc, &renames);
            assert_eq!(format!("{got:?}"), format!("{whole:?}"), "{from} to {to}, {others} others");
        }
    }
}

#[test]
fn many_fields_are_taken_out_in_one_pass() {
    let doc = fields(120_000);
    let every_other = || (0..60_000).map(|i| format!("f{}", 2 * i));
    let unset: Document = every_other().map(|n| (n, Bson::Int32(0))).collect();
    let out = soon("$unset", || updated(&doc! { "$unset": unset.clone() }, &doc));
    assert_eq!(out.len(), 60_000);
    assert!(out.keys().enumerate().all(|(at, k)| *k == format!("f{}", 2 * at + 1)), "in order");

    let renames: Document =
        every_other().map(|n| (n.clone(), Bson::String(format!("r{n}")))).collect();
    let out = soon("$rename", || updated(&doc! { "$rename": renames }, &doc));
    assert_eq!(out.len(), 120_000);
    assert_eq!(out.keys().nth(60_000).unwrap(), "rf0");

    // Onto itself, and into itself.
    let renames: Document = every_other()
        .enumerate()
        .map(|(i, n)| (n.clone(), if i % 2 == 0 { n } else { format!("{n}.x") }.into()))
        .collect();
    let nested: Document = doc.keys().map(|n| (n.clone(), doc! { "k": 1 }.into())).collect();
    let out = soon("$rename onto itself", || updated(&doc! { "$rename": renames }, &nested));
    assert_eq!(out.len(), 120_000);
    assert_eq!(out.keys().nth(60_000).unwrap(), "f0");
    assert_eq!(out.get_document("f0").unwrap(), &doc! { "k": 1 });
    assert_eq!(out.get_document("f2").unwrap(), &doc! { "x": { "k": 1 } });

    let gone: Document = every_other().map(|n| (n, Bson::String("$$REMOVE".into()))).collect();
    let stage = vec![Bson::Document(doc! { "$set": gone })];
    let stage = update::parse_pipeline(&stage, &[]).unwrap();
    let mut out = doc.clone();
    soon("$$REMOVE", || apply(&stage, &mut out, 0).unwrap());
    assert_eq!(out.len(), 60_000);

    // The projection of another document names as many fields, of which this one has none.
    let names: Document = every_other().take(50_000).map(|n| (n, Bson::Int32(0))).collect();
    let projection = soon("a projection", || shape::parse_projection(&names).unwrap());
    let items: Vec<Bson> = (0..100_000).map(|i| Bson::Document(doc! { "x": i })).collect();
    let nested: Document = names.keys().map(|n| (format!("v.{n}"), Bson::Int32(0))).collect();
    let nested = shape::parse_projection(&nested).unwrap();
    let long = doc! { "_id": 1, "v": items };
    let out = soon("a projection of an array", || shape::project(nested.as_ref(), &long));
    assert_eq!(out, long);
    assert_eq!(shape::project(projection.as_ref(), &doc).len(), 70_000);
}

/// A list of values and an array: neither the filter nor the update is their product.
#[test]
fn a_list_is_not_compared_value_by_value_with_an_array() {
    let doc = doc! { "_id": 1, "v": (0..300_000).collect::<Vec<i32>>() };
    let list: Vec<Bson> = (0..10_000).map(|i| Bson::Double(-1.0 - f64::from(i))).collect();
    for (op, holds) in [("$in", false), ("$nin", true)] {
        let f = filter::parse(&doc! { "v": { op: list.clone() } }).unwrap();
        assert_eq!(soon(op, || filter::matches(&f, &doc).unwrap()), holds);
    }
    let all: Vec<Bson> = (0..10_000).map(|i| Bson::Double(f64::from(299_999 - i))).collect();
    let f = filter::parse(&doc! { "v": { "$all": all.clone() } }).unwrap();
    assert!(soon("$all", || filter::matches(&f, &doc).unwrap()));
    let out = soon("$pullAll", || updated(&doc! { "$pullAll": { "v": all } }, &doc));
    assert_eq!(out.get_array("v").unwrap().len(), 290_000);
}

/// Every condition of a filter is counted toward the deadline with the values it is made on, over
/// a document and over an element of a `$pull`. The least is a look for each condition on a long
/// array, and one for some tens of its elements where they are asked one by one.
#[test]
fn a_filter_looks_at_the_deadline_for_each_of_its_conditions() {
    let numbers: Vec<Bson> = (0..500).map(Bson::Int32).collect();
    let strings: Vec<Bson> = (0..500).map(|i| Bson::String(format!("s{i}"))).collect();
    let docs: Vec<Bson> = (0..500).map(|i| Bson::Document(doc! { "x": i })).collect();
    let doc = doc! { "_id": 1, "v": numbers, "s": strings, "d": docs };
    let each = |f: &dyn Fn(i32) -> Document| (0..200).map(f).collect::<Vec<_>>();
    let filters = [
        ("$nor", doc! { "$nor": each(&|n| doc! { "v": -1 - n }) }, 200),
        ("$or", doc! { "$or": each(&|n| doc! { "v": { "$gt": 1000 + n } }) }, 200),
        ("$and", doc! { "$and": each(&|n| doc! { "v": { "$ne": -1 - n } }) }, 200),
        ("$elemMatch", doc! { "v": { "$elemMatch": { "$gt": 500 } } }, 7),
        ("$elemMatch of documents", doc! { "d": { "$elemMatch": { "x": -1 } } }, 7),
        ("$not", doc! { "v": { "$not": { "$elemMatch": { "$lt": 0 } } } }, 7),
        ("$regex", doc! { "s": { "$regex": "^x" } }, 1),
        ("$in with a pattern", doc! { "s": { "$in": [regex("^x"), 1] } }, 1),
        ("$all of $elemMatch", doc! { "v": { "$all": [{ "$elemMatch": { "$lt": 0 } }] } }, 7),
        (
            "$jsonSchema",
            doc! { "$jsonSchema": {
            "properties": { "s": { "items": { "pattern": "^s" } } } } },
            7,
        ),
    ];
    for (name, f, least) in filters {
        let f = filter::parse(&f).unwrap();
        let (out, looks) = looks_of(|| filter::matches(&f, &doc));
        out.unwrap();
        assert!(looks >= least, "{name}: {looks} looks");
    }
    // An element of a `$pull` and of an array filter.
    let pull = doc! { "$pull": { "v": { "$gt": 1000 } } };
    let pull = update::parse(&pull).unwrap();
    let mut out = doc.clone();
    let (done, looks) = looks_of(|| apply(&pull, &mut out, 0));
    done.unwrap();
    assert!(looks >= 7, "$pull: {looks} looks");
}

fn regex(pattern: &str) -> Bson {
    let pattern = pattern.try_into().unwrap();
    Bson::RegularExpression(bson::Regex { pattern, options: "".try_into().unwrap() })
}

/// Names and conflicts among them: the first pair is named, as when each was held against each.
#[test]
fn the_first_of_the_conflicting_names_of_a_stage_is_found_among_many() {
    let mut names: Document = (0..30_000).map(|i| (format!("a{i}.b"), Bson::Int32(1))).collect();
    let parse = |names: &Document| crate::aggregate::parse(&[doc! { "$set": names.clone() }]);
    soon("no conflict", || parse(&names).unwrap());
    names.insert("a29999.b.c", 1);
    names.insert("a77.b.c", 1);
    let refused = soon("a conflict", || parse(&names).unwrap_err().to_string());
    assert!(refused.contains("\"a77.b\" and \"a77.b.c\""), "{refused}");

    let paths: Vec<String> = (0..30_000).map(|i| format!("a{i}.b")).collect();
    let unset = |paths: Vec<String>| crate::aggregate::parse(&[doc! { "$unset": paths }]);
    soon("no conflict in $unset", || unset(paths.clone()).unwrap());
    let refused = soon("a conflict in $unset", || {
        let more = ["a29999.b", "a77.b.c"].map(String::from);
        unset(paths.iter().cloned().chain(more).collect()).unwrap_err().to_string()
    });
    assert!(refused.contains("\"a77.b\" and \"a77.b.c\""), "{refused}");
}

/// What an upsert starts from, of a filter of many equalities at one level and at levels of their
/// own.
#[test]
fn an_upsert_starts_from_the_many_equalities_of_its_filter() {
    let named = |i: i32| if i % 2 == 0 { format!("v.a{i:05}.b") } else { format!("v.a{i:05}") };
    let mut equalities: Document = (0..30_000).rev().map(|i| (named(i), Bson::Int32(i))).collect();
    let seed = soon("a seed", || seeded(&equalities).unwrap());
    let level = seed.get_document("v").unwrap();
    assert_eq!(level.len(), 30_000);
    assert!(level.keys().is_sorted(), "a level the keys made is in name order");
    assert_eq!(level.get_document("a29998").unwrap(), &doc! { "b": 29_998 });

    equalities.insert("v.a00001.c", 1);
    let refused = soon("a seed that is refused", || seeded(&equalities).unwrap_err());
    assert!(refused.contains("'v.a00001.c' and 'v.a00001'"), "{refused}");
}

fn seeded(equalities: &Document) -> Result<Document, String> {
    let filter = filter::parse(equalities).unwrap();
    let mut out = Document::new();
    crate::seed::implied_equalities(&filter, &mut out, &mut Vec::new()).map(|()| out)
}

/// `$project` takes names that go through each other, and each is written into what the one before
/// it left: a field that was left out is not there for the next.
#[test]
fn a_name_after_one_that_is_left_out_is_written_without_it() {
    let run = |spec: Document| {
        let stage = crate::aggregate::parse(&[doc! { "$project": spec }]).unwrap().remove(0);
        let input = vec![doc! { "_id": 1, "a": { "x": 1, "y": 2 }, "b": 5 }];
        crate::aggregate::apply(&stage, input, &Default::default()).unwrap().remove(0)
    };
    let gone = "$$REMOVE";
    assert_eq!(run(doc! { "a": gone, "a.z": "$b" }), doc! { "_id": 1, "a": { "z": 5 } });
    assert_eq!(run(doc! { "a.z": gone, "a": "$a" }), doc! { "_id": 1, "a": { "x": 1, "y": 2 } });
    assert_eq!(run(doc! { "a.x": gone, "a": "$a" }), doc! { "_id": 1, "a": { "x": 1, "y": 2 } });
    assert_eq!(run(doc! { "a.x": "$b", "a": gone }), doc! { "_id": 1 });
    assert_eq!(run(doc! { "a.x.y": gone, "a.x": gone }), doc! { "_id": 1, "a": {} });
}

/// The fields that `$project` computes below one field of the input each have a place there: at
/// every parent of one, what is no document is made one. Of a field that the projection leaves out,
/// what lies on the way to the first of them is kept.
#[test]
fn every_parent_of_the_computed_fields_of_a_field_is_made_a_document() {
    let run = |spec: Document| {
        let stage = crate::aggregate::parse(&[doc! { "$project": spec }]).unwrap().remove(0);
        let input = vec![doc! { "_id": 1, "a": { "c": [5, { "k": 1 }], "b": 4 }, "q": 7 }];
        // As text: `==` of documents does not look at the order of their fields.
        crate::aggregate::apply(&stage, input, &Default::default()).unwrap().remove(0).to_string()
    };
    let named = doc! { "_id": 0, "a.b.k": 1, "a.c.k": 1, "a.b.x": "$q", "a.c.y": "$q" };
    let want = doc! { "a": { "c": [{ "y": 7 }, { "k": 1, "y": 7 }], "b": { "x": 7 } } };
    assert_eq!(run(named), want.to_string());
    let left_out = doc! { "_id": 0, "a.b.x": "$q", "a.c.y": "$q" };
    let want = doc! { "a": { "b": { "x": 7 }, "c": { "y": 7 } } };
    assert_eq!(run(left_out), want.to_string());
}

fn a_name() -> impl Strategy<Value = String> {
    let part = prop::sample::select(vec!["a", "b", "c", "a-", "a.b", "0"]);
    prop::collection::vec(part, 1..4).prop_map(|parts| parts.join("."))
}

/// Two places of one `$rename` over `x{at}`, which is a document of documents.
fn a_rename(at: usize) -> impl Strategy<Value = (String, String)> {
    let part = || prop::sample::select(vec!["", ".a", ".a.b", ".a.b.c", ".d", ".n.m", ".9", ".10"]);
    (part(), part(), any::<bool>()).prop_map(move |(from, to, away)| {
        let to = if away { format!("y{at}{to}") } else { format!("x{at}{to}") };
        (format!("x{at}{from}"), to)
    })
}

proptest! {
    /// Any `$rename`s, few or many, that the parser takes: the document is that of one after the
    /// other, in the same order.
    #[test]
    fn renames_are_as_one_after_the_other(
        mut renames in (0usize..12).prop_flat_map(|n| (0..n).map(a_rename).collect::<Vec<_>>()),
        others in prop::sample::select(vec![0usize, 25, 31, 32, 33, 40]),
        inside in any::<bool>(),
        turn in any::<prop::sample::Index>(),
    ) {
        let x = |i: usize| doc! {
            "d": i as i32, "a": { "k": 1, "b": { "c": { "z": 1 }, "e": 2 } }, "10": 3, "9": 4,
        };
        let mut doc = doc! { "_id": 1 };
        for i in 0..renames.len() {
            doc.insert(format!("x{i}"), x(i));
            doc.insert(format!("k{i}"), 0);
        }
        doc.extend(fields(others));
        doc.insert("in", fields(others));
        let way = if inside { "in." } else { "" };
        renames.extend((0..others).map(|i| (format!("{way}f{i}"), format!("{way}g{i}"))));
        if !renames.is_empty() {
            let at = turn.index(renames.len());
            renames.rotate_left(at);
        }
        // A way that leads through a number is refused, by either.
        let names: Document = renames.iter().map(|(a, b)| (a.clone(), b.clone().into())).collect();
        let mut got = doc.clone();
        let done = apply(&update::parse(&doc! { "$rename": names }).unwrap(), &mut got, 0);
        prop_assume!(done.is_ok());
        let want = renamed_one_by_one(&doc, &renames);
        prop_assert_eq!(format!("{got:?}"), format!("{want:?}"), "{:?}", &renames);
    }

    /// What `$unset` and the seed of an upsert refuse, and what the seed is, are those of one name
    /// after the other.
    #[test]
    fn the_names_of_an_unset_and_of_a_seed_are_judged_as_one_after_the_other(
        names in prop::collection::vec(a_name(), 1..7),
    ) {
        let inside = |a: &str, b: &str| a.starts_with(&format!("{b}."));
        let meets = |a: &str, b: &str| a == b || inside(a, b) || inside(b, a);

        let first = names.iter().enumerate().find_map(|(at, a)| {
            names[at + 1..].iter().find(|b| meets(a, b)).map(|b| format!("{a:?} and {b:?}"))
        });
        let got = crate::aggregate::parse(&[doc! { "$unset": names.clone() }]);
        prop_assert_eq!(got.is_err(), first.is_some(), "{:?}", &names);
        if let Some(pair) = first {
            let refused = got.unwrap_err().to_string();
            prop_assert!(refused.contains(&pair), "{:?}: {} not {}", &names, refused, pair);
        }

        let mut want = Ok(Document::new());
        for (at, name) in names.iter().enumerate() {
            if let Some(b) = names[..at].iter().find(|b| meets(name, b)) {
                let (long, short) = if b.len() > name.len() { (b, name) } else { (name, b) };
                want = Err(if b == name {
                    format!("path '{name}' is matched twice")
                } else {
                    format!("both paths '{long}' and '{short}' are matched")
                });
                break;
            }
            let out = want.as_mut().unwrap();
            crate::path::set(out, name, Bson::Int32(at as i32)).unwrap();
            crate::path::sort_levels_through(out, [name.as_str()]);
        }
        let each: Vec<Document> =
            names.iter().enumerate().map(|(at, n)| doc! { n: at as i32 }).collect();
        match (seeded(&doc! { "$and": each }), want) {
            (Ok(got), Ok(want)) => {
                // `==` of documents does not look at the order of their fields.
                prop_assert_eq!(format!("{got:?}"), format!("{want:?}"), "{:?}", &names);
            }
            (Err(got), Err(want)) => {
                prop_assert!(got.ends_with(&want), "{:?}: {} not {}", &names, got, want);
            }
            (got, want) => prop_assert!(false, "{:?}: {:?} not {:?}", &names, got, want),
        }
    }

    /// What `$set` refuses among a few names is what a comparison of each pair refuses.
    #[test]
    fn the_conflicts_of_a_stage_are_those_of_each_pair(
        names in prop::collection::vec(a_name(), 1..7),
    ) {
        let mut spec = Document::new();
        for name in &names {
            spec.insert(name.clone(), 1);
        }
        let names: Vec<&String> = spec.keys().collect();
        let mut first = None;
        'pairs: for (at, a) in names.iter().enumerate() {
            for b in &names[at + 1..] {
                if a.starts_with(&format!("{b}.")) || b.starts_with(&format!("{a}.")) {
                    first = Some(format!("{a:?} and {b:?}"));
                    break 'pairs;
                }
            }
        }
        let got = crate::aggregate::parse(&[doc! { "$set": spec.clone() }]);
        match first {
            None => prop_assert!(got.is_ok(), "{:?}: {:?}", spec, got.err()),
            Some(pair) => {
                let refused = got.unwrap_err().to_string();
                prop_assert!(refused.contains(&pair), "{:?}: {} not {}", spec, refused, pair);
            }
        }
    }
}
