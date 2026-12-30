//! The places an update writes to, held to what they were when each had a path of its own.
//!
//! Until 0.75.0 every place was a path of text, and two operations that overlap were found by the
//! text of every path and of all it is inside. That took memory by the square of a path for each
//! element of an array, so it is no longer done; what it answered has not changed. It is kept
//! here and asked beside the new one, over random documents and updates.

use std::collections::HashMap;
use std::sync::Arc;

use bson::{Bson, Document, doc};
use kimmy_core::{Error, Result};
use proptest::prelude::*;

use crate::filter::{self, ArrayPosition};
use crate::path;
use crate::update::{
    ArrayFilter, OpKind, Operation, Update, apply, conflict, has_positional, parse_with_filters,
    written_paths,
};
use crate::update_places::{places_of, refuse_overlap};

const ID_FIELD: &str = "_id";

// ---- as it was ----

struct Claims<'a> {
    operations: &'a [Operation],
    where_: &'static str,
    doc: Option<&'a Document>,
    exact: HashMap<String, usize>,
    inner: HashMap<String, (usize, String)>,
    probes: usize,
}

impl<'a> Claims<'a> {
    fn new(operations: &'a [Operation], where_: &'static str, doc: Option<&'a Document>) -> Self {
        Claims { operations, where_, doc, exact: HashMap::new(), inner: HashMap::new(), probes: 0 }
    }
    fn claim(&mut self, i: usize, path: &str) -> Result<()> {
        let path = canonical(path, self.doc);
        let prefixes: Vec<&str> = path.match_indices('.').map(|(at, _)| &path[..at]).collect();
        self.probes += 2 + prefixes.len();
        if let Some(&j) = self.exact.get(&path)
            && j != i
        {
            return Err(self.conflict(j, i, &path, &path));
        }
        if let Some((j, longer)) = self.inner.get(&path)
            && *j != i
        {
            return Err(self.conflict(*j, i, longer, &path));
        }
        for prefix in &prefixes {
            if let Some(&j) = self.exact.get(*prefix)
                && j != i
            {
                return Err(self.conflict(j, i, prefix, &path));
            }
        }
        for prefix in prefixes {
            self.inner.entry(prefix.to_string()).or_insert_with(|| (i, path.clone()));
        }
        self.exact.entry(path).or_insert(i);
        Ok(())
    }
    fn conflict(&self, earlier: usize, later: usize, theirs: &str, mine: &str) -> Error {
        conflict(&self.operations[earlier], &self.operations[later], theirs, mine, self.where_)
    }
}

fn canonical(path: &str, doc: Option<&Document>) -> String {
    let segments = path::segments(path);
    let Some(doc) = doc else { return segments.join(".") };
    let mut held: Option<&Bson> = segments.first().and_then(|head| doc.get(*head));
    let mut out = Vec::with_capacity(segments.len());
    for (at, segment) in segments.iter().enumerate() {
        if at == 0 {
            out.push((*segment).to_string());
            continue;
        }
        match (held, path::array_index(segment)) {
            (Some(Bson::Array(items)), Some(index)) => {
                out.push(index.to_string());
                held = items.get(index);
            }
            (Some(Bson::Document(inner)), _) => {
                out.push((*segment).to_string());
                held = inner.get(*segment);
            }
            _ => {
                out.push((*segment).to_string());
                held = None;
            }
        }
    }
    out.join(".")
}

fn as_written(operations: &[Operation]) -> Result<()> {
    let mut claims = Claims::new(operations, "", None);
    for (i, op) in operations.iter().enumerate() {
        for path in written_paths(op) {
            claims.claim(i, path)?;
        }
    }
    Ok(())
}

fn concrete_paths(
    operations: &[Operation],
    doc: &Document,
    at: Option<&ArrayPosition>,
) -> Result<Vec<Vec<String>>> {
    operations
        .iter()
        .map(|op| {
            if has_positional(&op.path) {
                expand_positional(&op.path, &op.array_filters, doc, at)
            } else {
                Ok(vec![op.path.clone()])
            }
        })
        .collect()
}

fn claim_concrete(
    operations: &[Operation],
    concrete: &[Vec<String>],
    doc: &Document,
) -> Result<usize> {
    let mut claims = Claims::new(operations, " in this document", Some(doc));
    for (i, (op, paths)) in operations.iter().zip(concrete).enumerate() {
        for path in paths {
            claims.claim(i, path)?;
        }
        if let OpKind::Rename(target) = &op.kind
            && !paths.is_empty()
        {
            claims.claim(i, target)?;
        }
    }
    Ok(claims.probes)
}

fn expand_positional(
    path: &str,
    filters: &[Arc<ArrayFilter>],
    doc: &Document,
    at: Option<&ArrayPosition>,
) -> Result<Vec<String>> {
    let segments = path::segments(path);
    let (head, rest) = segments.split_first().expect("non-empty path");
    let mut prefix = vec![(*head).to_string()];
    let mut out = Vec::new();
    let ctx = Expansion { filters, path, at, id: doc.get(ID_FIELD) };
    expand_into(doc.get(*head), rest, &ctx, &mut prefix, &mut out)?;
    Ok(out)
}
struct Expansion<'a> {
    filters: &'a [Arc<ArrayFilter>],
    path: &'a str,
    at: Option<&'a ArrayPosition>,
    id: Option<&'a Bson>,
}

fn expand_into(
    value: Option<&Bson>,
    segments: &[&str],
    ctx: &Expansion<'_>,
    prefix: &mut Vec<String>,
    out: &mut Vec<String>,
) -> Result<()> {
    let (filters, path, id) = (ctx.filters, ctx.path, ctx.id);
    let Some((head, rest)) = segments.split_first() else {
        out.push(prefix.join("."));
        return Ok(());
    };

    if *head == "$" {
        let here = prefix.join(".");
        let Some(at) = ctx.at else {
            return Err(Error::InvalidUpdate(format!(
                "the `$` positional operator in {path:?} needs the query to have matched an \
                 element of an array: the filter must match on an array field, and the update \
                 path must go through that same array"
            )));
        };
        if at.path != here {
            return Err(Error::InvalidUpdate(format!(
                "the `$` in {path:?} follows {here:?}, but the filter matched an element of \
                 {:?}; the update path must go through the array the filter matched on",
                at.path
            )));
        }
        let Some(Bson::Array(items)) = value else {
            return Err(Error::InvalidUpdate(format!(
                "the path {here:?} must be an array to apply \"$\" in {path:?}"
            )));
        };
        let Some(item) = items.get(at.index) else {
            return Err(Error::InvalidUpdate(format!(
                "the element {} the filter matched is not in {here:?} (in {path:?})",
                at.index
            )));
        };
        prefix.push(at.index.to_string());
        expand_into(Some(item), rest, ctx, prefix, out)?;
        prefix.pop();
        return Ok(());
    }

    if let Some(identifier) = head.strip_prefix("$[").and_then(|s| s.strip_suffix(']')) {
        // A positional segment has nothing to select from unless there is an
        // array here. Creating one, or treating a scalar as a one-element
        // array, would write somewhere the caller did not point at.
        let Some(Bson::Array(items)) = value else {
            let at = prefix.join(".");
            return Err(Error::InvalidUpdate(match value {
                None => format!("the path {at:?} must exist to apply {head:?} in {path:?}"),
                Some(_) => {
                    format!("the path {at:?} must be an array to apply {head:?} in {path:?}")
                }
            }));
        };
        let selector = match identifier {
            "" => None,
            named => {
                let found = filters.iter().find(|f| f.identifier == named).ok_or_else(|| {
                    Error::InvalidUpdate(format!("no array filter for identifier {named:?}"))
                })?;
                Some((found.identifier.as_str(), &found.filter))
            }
        };
        for (index, item) in items.iter().enumerate() {
            let selected = match selector {
                None => true,
                Some((name, f)) => filter::matches_element(f, name, item, id)?,
            };
            if selected {
                prefix.push(index.to_string());
                expand_into(Some(item), rest, ctx, prefix, out)?;
                prefix.pop();
            }
        }
        return Ok(());
    }

    // A plain segment descends when it can; when it cannot, the remaining
    // segments are carried along as they are, and the operator decides what
    // an absent path means (`$set` creates it, `$pull` ignores it).
    let next = match value {
        Some(Bson::Document(child)) => child.get(*head),
        Some(Bson::Array(items)) => path::array_index(head).and_then(|i| items.get(i)),
        _ => None,
    };
    prefix.push((*head).to_string());
    expand_into(next, rest, ctx, prefix, out)?;
    prefix.pop();
    Ok(())
}

// ---- the comparison ----

/// The filters `x` and `y` of every operation, whether its path names them or not.
fn array_filters() -> Vec<Arc<ArrayFilter>> {
    let update = parse_with_filters(
        &doc! { "$set": { "q.$[x].r.$[y]": 1 } },
        &[doc! { "x.a": { "$exists": true } }, doc! { "y": { "$ne": 1 } }],
    );
    let Ok(Update::Operators(operations)) = update else { panic!("{update:?}") };
    operations[0].array_filters.clone()
}

/// A path whose steps are mostly those the documents have.
fn a_path() -> impl Strategy<Value = String> {
    let first = prop::sample::select(vec!["a", "a", "b", "0"]);
    let step = prop::sample::select(vec![
        "$[]", "$[]", "$[x]", "$[y]", "$", "a", "b", "0", "1", "01", "00", "2",
    ]);
    (first, prop::collection::vec(step, 0..5)).prop_map(|(first, steps)| {
        let mut path = first.to_string();
        // A path has one `$`, before the other positional segments, and here at the first array.
        for (n, step) in steps.into_iter().enumerate() {
            let step = if step == "$" && n > 0 { "$[]" } else { step };
            path = format!("{path}.{step}");
        }
        path
    })
}

fn an_operation() -> impl Strategy<Value = (String, OpKind)> {
    let plain = || a_path().prop_filter("a rename's paths are plain", |p| !has_positional(p));
    prop_oneof![
        5 => a_path().prop_map(|path| (path, OpKind::Set(Bson::Int32(1).into()))),
        3 => a_path().prop_map(|path| (path, OpKind::Unset)),
        2 => (plain(), plain()).prop_map(|(from, to)| (from, OpKind::Rename(to))),
    ]
}

/// A field of the documents: an array, as a positional segment needs, or anything.
fn a_field() -> impl Strategy<Value = Bson> {
    prop_oneof![
        4 => prop::collection::vec(a_value(), 0..4).prop_map(Bson::Array),
        1 => a_value(),
    ]
}

/// Arrays of arrays and of documents, with the fields the paths name.
fn a_value() -> impl Strategy<Value = Bson> {
    let leaf = (0..3).prop_map(Bson::Int32);
    leaf.prop_recursive(4, 40, 4, |inner| {
        let name = prop::sample::select(vec!["a", "b", "0", "1", "01"]);
        prop_oneof![
            3 => prop::collection::vec(inner.clone(), 0..4).prop_map(Bson::Array),
            1 => prop::collection::vec((name, inner), 0..4)
                .prop_map(|fields| Bson::Document(fields.into_iter().map(|(k, v)| (k.into(), v)).collect())),
        ]
    })
}

fn said<T>(result: Result<T>) -> std::result::Result<T, String> {
    result.map_err(|e| e.to_string())
}

proptest! {
    #![proptest_config(ProptestConfig { cases: 20_000, failure_persistence: None, ..ProptestConfig::default() })]

    #[test]
    fn an_update_reaches_the_places_it_reached_and_is_refused_as_it_was(
        a in a_field(),
        b in a_field(),
        written in prop::collection::vec(an_operation(), 1..5),
        index in 0usize..3,
    ) {
        let doc = doc! { "_id": 1, "a": a, "b": b };
        let filters = array_filters();
        let operations: Vec<Operation> = written
            .into_iter()
            .map(|(path, kind)| Operation { path, kind, array_filters: filters.clone() })
            .collect();
        prop_assert_eq!(
            said(refuse_overlap(&operations, None, |_| true).map(drop)),
            said(as_written(&operations))
        );
        let at = ArrayPosition { path: "a".into(), index };
        let at = Some(&at);
        let was = said(concrete_paths(&operations, &doc, at));
        let is = said(places_of(&operations, &doc, at, |_| true).and_then(|places| {
            places
                .iter()
                .map(|places| {
                    let mut paths = Vec::new();
                    places.each(&doc, at, &mut |path| {
                        paths.push(path.to_string());
                        Ok(())
                    })?;
                    Ok(paths)
                })
                .collect::<Result<Vec<_>>>()
        }));
        prop_assert_eq!(&is, &was);
        if let Ok(concrete) = was {
            prop_assert_eq!(
                said(refuse_overlap(&operations, Some((&doc, at)), |_| true).map(drop)),
                said(claim_concrete(&operations, &concrete, &doc).map(drop))
            );
        }
    }
}

/// The comparison says nothing where every update is refused for one reason, or none is.
#[test]
fn the_documents_and_updates_compared_meet_every_answer() {
    use proptest::strategy::ValueTree;
    let mut runner = proptest::test_runner::TestRunner::deterministic();
    let (mut reached, mut unreached, mut met, mut inside) = (0, 0, 0, 0);
    let filters = array_filters();
    for _ in 0..8000 {
        let mut a = || a_field().new_tree(&mut runner).unwrap().current();
        let doc = doc! { "_id": 1, "a": a(), "b": a() };
        let written = prop::collection::vec(an_operation(), 1..5);
        let operations: Vec<Operation> = written
            .new_tree(&mut runner)
            .unwrap()
            .current()
            .into_iter()
            .map(|(path, kind)| Operation { path, kind, array_filters: filters.clone() })
            .collect();
        let at = ArrayPosition { path: "a".into(), index: 0 };
        let Ok(concrete) = concrete_paths(&operations, &doc, Some(&at)) else {
            unreached += 1;
            continue;
        };
        reached += usize::from(concrete.iter().any(|paths| paths.len() > 1));
        if as_written(&operations).is_ok()
            && let Err(e) = claim_concrete(&operations, &concrete, &doc)
        {
            met += 1;
            let e = e.to_string();
            let (_, paths) = e.split_once("updating the path ").unwrap();
            let (outer, rest) = paths.split_once(" would create a conflict at ").unwrap();
            inside += usize::from(!rest.starts_with(&format!("{outer};")));
        }
    }
    let seen = format!("{reached} {unreached} {met} {inside}");
    assert!(reached > 200 && unreached > 200 && met > 50 && inside > 20, "{seen}");
}

// ---- the bounds ----

/// More places than are held are found again in the document **as it was before the update**: the
/// field that the array filter reads is written by the operation before.
#[test]
fn an_update_of_more_places_than_are_held_reaches_those_it_selected() {
    let n = 70_000;
    let items: Vec<Bson> = (0..n).map(|i| Bson::Document(doc! { "k": i % 2, "n": 5 })).collect();
    let update = parse_with_filters(
        &doc! { "$set": { "l.$[].k": 7 }, "$inc": { "l.$[x].n": 1 }, "$unset": { "l.$[y].n": 1 } },
        &[doc! { "x.k": 1 }, doc! { "y.k": 0 }],
    )
    .unwrap();
    let mut doc = doc! { "_id": 1, "l": items };
    apply(&update, &mut doc, 0).unwrap();
    for (i, item) in doc.get_array("l").unwrap().iter().enumerate() {
        let want = if i % 2 == 1 {
            doc! { "k": 7, "n": 6 }
        } else {
            doc! { "k": 7 }
        };
        assert_eq!(item, &Bson::Document(want), "{i}");
    }
}

/// A value written to every element is counted at each, and refused before it is written where
/// the document would be over the size a document may have.
#[test]
fn a_value_written_to_every_element_is_counted_at_each() {
    let big = "x".repeat(1 << 20);
    let items = |of: Bson| doc! { "_id": 1, "l": vec![of; 20_000] };
    for (update, of) in [
        (doc! { "$set": { "l.$[].x": &big } }, doc! {}.into()),
        (doc! { "$set": { "l.$[]": &big } }, Bson::Null),
        (doc! { "$max": { "l.$[].x": &big } }, doc! {}.into()),
        (doc! { "$push": { "l.$[].x": &big } }, doc! {}.into()),
        (doc! { "$push": { "l.$[]": { "$each": [&big, 1] } } }, Bson::Array(vec![])),
        (doc! { "$addToSet": { "l.$[].x": &big } }, doc! { "x": [] }.into()),
        // The names are as large as a value, and so are the nulls before a position.
        (doc! { "$set": { (format!("l.$[].{big}")): 1 } }, doc! {}.into()),
        (doc! { "$inc": { (format!("l.$[].{big}.b")): 1 } }, doc! {}.into()),
        (doc! { "$set": { "l.$[].1000000": 1 } }, Bson::Array(vec![])),
    ] {
        let mut doc = items(of);
        let shown = update.keys().next().unwrap().clone();
        let update = parse_with_filters(&update, &[]).unwrap();
        let refused = apply(&update, &mut doc, 0).unwrap_err();
        let most = 24 << 20;
        assert!(
            matches!(refused, Error::DocumentTooLarge { bytes, max }
                if max == 16 << 20 && bytes > max && bytes < most),
            "{shown}: {refused:?}"
        );
    }
    // Written once, or to a few, it is as before: the size is the storage's to judge.
    let update = parse_with_filters(&doc! { "$set": { "l.$[].x": &big } }, &[]).unwrap();
    let mut few = doc! { "_id": 1, "l": vec![doc! {}; 15] };
    apply(&update, &mut few, 0).unwrap();
    assert_eq!(few.get_array("l").unwrap().len(), 15);
    // What is taken away counts for nothing, however often.
    let update = parse_with_filters(&doc! { "$unset": { "l.$[].x": 1 } }, &[]).unwrap();
    apply(&update, &mut few, 0).unwrap();
    assert_eq!(few, doc! { "_id": 1, "l": vec![doc! {}; 15] });
    // The size is over the limit by one byte and refused, and at the limit written.
    let name = 2 + 1;
    let each = (16 << 20) / 16 - name - 5;
    for (length, taken) in [(each, true), (each + 1, false)] {
        let update = doc! { "$set": { "l.$[].x": "x".repeat(length) } };
        let update = parse_with_filters(&update, &[]).unwrap();
        let mut doc = doc! { "_id": 1, "l": vec![doc! {}; 16] };
        assert_eq!(apply(&update, &mut doc, 0).is_ok(), taken, "{length}");
    }
}

/// A long path over a long array is not made for each element: here that would be 8 GB, and to
/// compare them as text several times as much.
#[test]
fn a_long_path_is_not_kept_for_each_element() {
    let n = 80_000;
    let long = "n".repeat(100_000);
    let update =
        parse_with_filters(&doc! { "$unset": { (format!("l.$[].{long}")): 1, "l.$[].b": 1 } }, &[])
            .unwrap();
    let mut doc = doc! { "_id": 1, "l": vec![doc! { "b": 1 }; n] };
    apply(&update, &mut doc, 0).unwrap();
    assert_eq!(doc, doc! { "_id": 1, "l": vec![doc! {}; n] });
    // 256 names of 8 KB: every prefix of the path, as text, would be 270 MB for the one of it, and
    // is made for no path at all.
    let name = "n".repeat(8 << 10);
    let path = vec![name.as_str(); 256].join(".");
    let update = parse_with_filters(&doc! { "$unset": { path: 1, "b": 1 } }, &[]).unwrap();
    let mut doc = doc! { "_id": 1, "b": 1 };
    apply(&update, &mut doc, 0).unwrap();
    assert_eq!(doc, doc! { "_id": 1 });
}

/// What is held is held for the whole update: two operations that each select fewer places than
/// may be held, and more together. The second is found again as it is written.
#[test]
fn the_room_for_held_places_is_the_updates_and_not_each_operations() {
    let items = |n: i32| -> Vec<Bson> { (0..n).map(|i| Bson::Document(doc! { "k": i })).collect() };
    let update =
        parse_with_filters(&doc! { "$inc": { "l.$[].k": 1, "m.$[].k": 1, "o.$[].k": 1 } }, &[])
            .unwrap();
    let Update::Operators(operations) = &update else { panic!("{update:?}") };
    let mut doc = doc! { "_id": 1, "l": items(25_000), "m": items(40_000), "o": items(40_000) };
    let places = places_of(operations, &doc, None, |_| true).unwrap();
    let again: Vec<bool> = places.iter().map(|places| places.are_found_again()).collect();
    // Each of them is under the 65,536 that are held, and the first two together.
    assert_eq!(again, [false, false, true]);
    drop(places);
    apply(&update, &mut doc, 0).unwrap();
    for (field, n) in [("l", 25_000), ("m", 40_000), ("o", 40_000)] {
        let held = doc.get_array(field).unwrap();
        assert_eq!(held.len(), n);
        assert!((1..).zip(held).all(|(want, item)| *item == Bson::Document(doc! { "k": want })));
    }
}
