//! The walk over a dotted path against the walk it replaces, which read every place once for
//! each way that the path leads to it. The number of ways doubles with each pair of digits over
//! arrays of documents whose fields are named by digits, so the old walk is only asked about
//! documents that it can answer for; for the ones it cannot, the tests bound the new one.

use std::collections::HashSet;
use std::time::{Duration, Instant};

use bson::{Bson, Document, bson, doc};
use proptest::prelude::*;

use crate::path::{
    Ambiguous16746, FILTER, MAX_READ_AGAIN, Mode, OnAmbiguous, Positions, Root, Rule, Walk,
    read_positions, resolve, resolve_with_written_positions, segments, walk, walk_document,
};

/// The walk as it was: no array is remembered. `Mode::Join` was a function of its own,
/// [`old_join`].
struct Old<'a> {
    rule: Rule,
    out: Walk<'a>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Reach {
    Field,
    Item,
    Position,
}

impl<'a> Old<'a> {
    fn document(doc: &'a Document, path: &str, rule: Rule) -> Result<Walk<'a>, Ambiguous16746> {
        let mut old = Old { rule, out: Walk::default() };
        old.in_document(doc, &segments(path))?;
        Ok(old.out)
    }

    fn below(
        root: &'a Bson,
        how: Reach,
        path: &str,
        rule: Rule,
    ) -> Result<Walk<'a>, Ambiguous16746> {
        let mut old = Old { rule, out: Walk::default() };
        old.go(root, &segments(path), how)?;
        Ok(old.out)
    }

    fn in_document(&mut self, doc: &'a Document, segs: &[&str]) -> Result<(), Ambiguous16746> {
        let Some((head, rest)) = segs.split_first() else { return Ok(()) };
        self.named(doc, head, rest)
    }

    fn go(&mut self, v: &'a Bson, segs: &[&str], how: Reach) -> Result<(), Ambiguous16746> {
        let Some((head, rest)) = segs.split_first() else {
            self.out.values.push((v, how == Reach::Position));
            return Ok(());
        };
        match v {
            Bson::Document(doc) => self.in_document(doc, segs),
            Bson::Array(items) if how != Reach::Item => self.in_array(items, head, rest),
            _ => {
                if how == Reach::Field || self.rule.mode == Mode::Key {
                    self.out.lacked = true;
                }
                Ok(())
            }
        }
    }

    fn in_array(
        &mut self,
        items: &'a [Bson],
        head: &str,
        rest: &[&str],
    ) -> Result<(), Ambiguous16746> {
        let inside = self.rule.positions.of(head).filter(|p| *p < items.len());
        let Some(at) = inside else {
            for item in items {
                match item {
                    Bson::Document(doc) => self.named(doc, head, rest)?,
                    _ if self.rule.mode == Mode::Key => self.out.lacked = true,
                    _ => {}
                }
            }
            return Ok(());
        };
        self.go(&items[at], rest, Reach::Position)?;
        if self.rule.mode == Mode::Filter {
            for item in items {
                if let Bson::Document(doc) = item {
                    self.named(doc, head, rest)?;
                }
            }
            return Ok(());
        }
        if items.iter().any(|i| matches!(i, Bson::Document(d) if d.contains_key(head))) {
            match self.rule.on_ambiguous {
                OnAmbiguous::Error => return Err(Ambiguous16746),
                OnAmbiguous::Unkeyed => self.out.ambiguous = true,
                OnAmbiguous::Ignore => {}
            }
        }
        Ok(())
    }

    fn named(
        &mut self,
        doc: &'a Document,
        head: &str,
        rest: &[&str],
    ) -> Result<(), Ambiguous16746> {
        match doc.get(head) {
            Some(next) => self.go(next, rest, Reach::Field),
            None => {
                self.out.lacked = true;
                Ok(())
            }
        }
    }
}

/// `path::resolve` as it was.
fn old_resolve<'a>(doc: &'a Document, path: &str, positions: Positions) -> Vec<&'a Bson> {
    let mut out = Vec::new();
    let segs = segments(path);
    if let Some(value) = doc.get(segs[0]) {
        old_descend(value, &segs[1..], positions, false, &mut out);
    }
    out
}

/// The local side of a `$lookup` as it was: `resolve`, but a position names a document only.
fn old_join<'a>(doc: &'a Document, path: &str) -> Vec<&'a Bson> {
    let mut out = Vec::new();
    let segs = segments(path);
    if let Some(value) = doc.get(segs[0]) {
        old_descend(value, &segs[1..], Positions::Read, true, &mut out);
    }
    out
}

fn old_descend<'a>(
    value: &'a Bson,
    segs: &[&str],
    positions: Positions,
    documents_only: bool,
    out: &mut Vec<&'a Bson>,
) {
    let Some((head, rest)) = segs.split_first() else {
        out.push(value);
        return;
    };
    match value {
        Bson::Document(doc) => {
            if let Some(next) = doc.get(*head) {
                old_descend(next, rest, positions, documents_only, out);
            }
        }
        Bson::Array(items) => {
            if let Some(index) = positions.of(head)
                && let Some(item) = items.get(index)
                && (!documents_only || matches!(item, Bson::Document(_)))
            {
                old_descend(item, rest, positions, documents_only, out);
            }
            for item in items {
                if let Bson::Document(doc) = item
                    && let Some(next) = doc.get(*head)
                {
                    old_descend(next, rest, positions, documents_only, out);
                }
            }
        }
        _ => {}
    }
}

/// Where each value lies, so that two equal values at two places are two.
fn places(values: &[(&Bson, bool)]) -> Vec<(usize, bool)> {
    values.iter().map(|(v, by)| (std::ptr::from_ref::<Bson>(v).addr(), *by)).collect()
}

fn at(values: &[&Bson]) -> Vec<usize> {
    values.iter().map(|v| std::ptr::from_ref::<Bson>(v).addr()).collect()
}

type Read<'a> = Result<Walk<'a>, Ambiguous16746>;

/// The two walks list the same values, in the same order and as often, and say the same of them.
fn assert_same(new: &Read<'_>, old: &Read<'_>, what: &str) {
    match (new, old) {
        (Ok(new), Ok(old)) => {
            assert_eq!(places(&new.values), places(&old.values), "{what}");
            assert_eq!((new.lacked, new.ambiguous), (old.lacked, old.ambiguous), "{what}");
        }
        (new, old) => assert_eq!(new, old, "{what}"),
    }
}

/// Every way there is to read `path` in `doc`, against the walks as they were.
fn assert_as_before(doc: &Document, path: &str) {
    for mode in [Mode::Filter, Mode::Key] {
        for on_ambiguous in [OnAmbiguous::Error, OnAmbiguous::Unkeyed, OnAmbiguous::Ignore] {
            for positions in [Positions::Read, Positions::Written] {
                let rule = Rule { mode, on_ambiguous, positions };
                let what = format!("{path} by {rule:?} in {doc}");
                assert_same(
                    &walk_document(doc, path, rule),
                    &Old::document(doc, path, rule),
                    &what,
                );
                for value in doc.values() {
                    for (root, how) in [(Root::Field, Reach::Field), (Root::Item, Reach::Item)] {
                        assert_same(
                            &walk(value, root, path, rule),
                            &Old::below(value, how, path, rule),
                            &what,
                        );
                    }
                }
            }
        }
    }
    let what = format!("{path} in {doc}");
    assert_eq!(at(&resolve(doc, path)), at(&old_resolve(doc, path, Positions::Read)), "{what}");
    assert_eq!(
        at(&resolve_with_written_positions(doc, path)),
        at(&old_resolve(doc, path, Positions::Written)),
        "{what}"
    );
    assert_eq!(join(doc, path), at(&old_join(doc, path)), "{what}");
}

fn join(doc: &Document, path: &str) -> Vec<usize> {
    let walked = walk_document(doc, path, Rule { mode: Mode::Join, ..FILTER }).unwrap();
    places(&walked.values).into_iter().map(|(place, _)| place).collect()
}

/// A field name, most often a digit: the names are what the two readings meet at.
fn name() -> impl Strategy<Value = &'static str> {
    prop_oneof![8 => Just("0"), 4 => Just("1"), 1 => Just("2"), 1 => Just("01"), 2 => Just("a")]
}

fn value() -> impl Strategy<Value = Bson> {
    let leaf = prop_oneof![
        4 => (0..5i32).prop_map(Bson::Int32),
        1 => Just(Bson::Null),
        1 => Just(Bson::Array(vec![])),
        1 => Just(Bson::Document(Document::new())),
    ];
    leaf.prop_recursive(8, 48, 3, |inner| {
        prop_oneof![
            3 => proptest::collection::vec(inner.clone(), 1..4).prop_map(Bson::Array),
            2 => proptest::collection::vec((name(), inner), 1..3).prop_map(|fields| {
                Bson::Document(fields.into_iter().map(|(k, v)| (k.to_string(), v)).collect())
            }),
        ]
    })
}

/// A value nested `levels` deep down one branch, an array or a document at each level with now
/// and then a neighbour: what a path of many digits can fork in many times.
fn deep(levels: usize) -> impl Strategy<Value = Bson> {
    proptest::collection::vec((0..10u8, name(), 0..3i32), 1..levels).prop_map(|levels| {
        let mut value = Bson::Int32(7);
        let mut array = false;
        for (kind, name, neighbour) in levels {
            // An array and a document by turns, and out of turn one time in ten.
            array = if kind == 0 { array } else { !array };
            value = if array {
                let mut items = vec![value];
                items.extend((0..neighbour).map(|n| bson!({ "0": n, "1": [{ "0": n }] })));
                Bson::Array(items)
            } else {
                bson!({ name: value })
            };
        }
        value
    })
}

fn path(names: std::ops::Range<usize>) -> impl Strategy<Value = String> {
    proptest::collection::vec(name(), names).prop_map(|names| format!("a.{}", names.join(".")))
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(6000))]

    #[test]
    fn a_path_reads_what_it_read_before_in_a_random_document(
        value in value(), other in value(), path in path(0..8),
    ) {
        assert_as_before(&doc! { "a": value, "0": other }, path.trim_end_matches('.'));
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(1500))]

    #[test]
    fn a_path_reads_what_it_read_before_in_a_deep_document(value in deep(24), path in path(1..16)) {
        assert_as_before(&doc! { "a": value }, &path);
    }
}

/// `pairs` arrays of one document with the one field `"0"`, inside each other, and a 1 inside.
fn tower(pairs: usize) -> Bson {
    (0..pairs).fold(Bson::Int32(1), |inside, _| bson!([{ "0": inside }]))
}

fn zeros(names: usize) -> String {
    format!("a{}", ".0".repeat(names))
}

/// Past [`MAX_READ_AGAIN`] a value is no longer listed once for every way to it. What a filter,
/// a join and a reader of the first value can tell is the same: which values there are, how each
/// was reached, which is first, and whether a document lacked the field.
#[test]
fn past_the_allowance_only_how_often_a_value_is_listed_changes() {
    let doc = doc! { "a": tower(24) };
    let path = zeros(30);
    let old = Old::document(&doc, &path, FILTER).unwrap();
    let new = walk_document(&doc, &path, FILTER).unwrap();
    assert!(old.values.len() > 4 * MAX_READ_AGAIN, "{}", old.values.len());
    assert!(new.values.len() <= 2 * MAX_READ_AGAIN, "{}", new.values.len());
    let distinct = |walk: &Walk<'_>| places(&walk.values).into_iter().collect::<HashSet<_>>();
    assert_eq!(distinct(&new), distinct(&old));
    assert_eq!(places(&new.values)[0], places(&old.values)[0]);
    assert_eq!((new.lacked, new.ambiguous), (old.lacked, old.ambiguous));
}

/// 60 names over 60 arrays had 2^36 ways to a value and more. Each reader of a path ends at once,
/// with every place that the path leads to and few listed twice.
#[test]
fn a_path_of_digits_over_a_tower_of_arrays_is_read_once() {
    let doc = doc! { "a": tower(60) };
    let started = Instant::now();
    for names in 60..=120 {
        let path = zeros(names);
        let written = Rule { positions: Positions::Written, ..FILTER };
        let joined = Rule { mode: Mode::Join, ..FILTER };
        for rule in [FILTER, written, joined] {
            let walked = walk_document(&doc, &path, rule).unwrap();
            assert!(walked.values.len() <= 2 * MAX_READ_AGAIN + 60, "{names} names");
            // A place is `down` levels below the field, and between half as many names and as
            // many lead to it.
            let distinct = walked.values.iter().map(|(v, _)| std::ptr::from_ref::<Bson>(v));
            let places = distinct.collect::<HashSet<_>>().len();
            assert_eq!(places, 121 - names, "{names} names by {rule:?}");
            assert_eq!(walked.lacked, names > 60, "{names} names by {rule:?}");
        }
        assert!(!resolve(&doc, &path).is_empty());
    }
    // 244 walks. The old one would not end one of them; a debug build ends all in seconds.
    assert!(started.elapsed() < Duration::from_secs(120), "{:?}", started.elapsed());
}

/// An array far below the two readings is long: it is read once for every length of path, not
/// once for every way to it.
#[test]
fn a_long_array_below_many_ways_is_not_read_for_each_of_them() {
    let wide: Vec<Bson> = (0..20_000).map(|n| bson!({ "0": [{ "0": n }] })).collect();
    let inside = (0..20).fold(Bson::Array(wide), |inside, _| bson!([{ "0": inside }]));
    let doc = doc! { "a": inside };
    let started = Instant::now();
    for names in 20..44 {
        let walked = walk_document(&doc, &zeros(names), FILTER).unwrap();
        assert!(walked.values.len() <= 2 * (MAX_READ_AGAIN + 40_000), "{names} names");
    }
    assert!(started.elapsed() < Duration::from_secs(120), "{:?}", started.elapsed());
}

/// The lengths of path that lead to one array differ by as much as the array is deep: 64 names
/// and more here, so that two of them are 64 apart. Each is a reading of its own.
#[test]
fn an_array_is_read_for_every_length_of_path_that_leads_to_it() {
    let doc = doc! { "a": tower(140) };
    for names in [140, 141, 170, 203, 204, 205, 260] {
        for rule in [FILTER, Rule { mode: Mode::Join, ..FILTER }] {
            let walked = walk_document(&doc, &zeros(names), rule).unwrap();
            let distinct = walked.values.iter().map(|(v, _)| std::ptr::from_ref::<Bson>(v));
            let places = distinct.collect::<HashSet<_>>().len();
            assert_eq!(places, 281 - names, "{names} names by {rule:?}");
        }
    }
}

/// An array read as the document of its positions has the fields `0`, `1` and so on, and no
/// other: not one with a zero or a sign before it.
#[test]
fn an_array_read_by_its_positions_has_the_fields_of_the_document_of_them() {
    let items = [Bson::Int32(4), bson!({ "1": 6 }), Bson::Int32(5)];
    let made: Document =
        items.iter().enumerate().map(|(at, item)| (at.to_string(), item.clone())).collect();
    for path in ["0", "1", "2", "3", "00", "01", "02", "+1", "-1", "1.1", "01.1", "1.01", "x"] {
        let read = read_positions(&items, path);
        let want = walk_document(&made, path, FILTER).unwrap();
        let values = |walk: &Walk<'_>| -> Vec<(Bson, bool)> {
            walk.values
                .iter()
                .map(|(value, by_position)| ((*value).clone(), *by_position))
                .collect()
        };
        assert_eq!(values(&read), values(&want), "{path}");
        assert_eq!(read.lacked, want.lacked, "{path}");
    }
}
