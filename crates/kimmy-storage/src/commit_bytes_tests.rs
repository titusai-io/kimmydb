//! A request that is made in several commits ends one by the bytes of its documents (ADR-086, addendum): every document
//! is written once, whatever finds it, and the counts are right when a later commit fails.

use bson::{Document, doc};
use kimmy_core::{DocId, IndexField, MergePolicy};

use crate::state_memory::of_a_match;
use crate::{
    Applied, Candidates, CollectionMeta, Engine, ModifyManyOutcome, ModifySpec, SinkMode,
    StorageError, WhenMatched,
};

const DOCS: i64 = 60;
/// What one write may take here, so that the documents of one commit may take half of it.
const SHARE: usize = 4 * 1024 * 1024;

/// `n` moved on by a thousand, with `add` in every document, or no document left. It refuses the document `fails`.
struct Move {
    removes: bool,
    add: Option<String>,
    fails: Option<i64>,
}

impl ModifySpec for Move {
    fn matches(&self, _: &Document) -> kimmy_core::Result<bool> {
        Ok(true)
    }
    fn compare(&self, _: &Document, _: &Document) -> std::cmp::Ordering {
        std::cmp::Ordering::Equal
    }
    fn apply(&self, doc: &Document) -> Result<Option<Document>, String> {
        if self.fails == doc.get_i64("_id").ok() {
            return Err("nope".into());
        }
        let mut next = doc.clone();
        next.insert("n", doc.get_i64("n").unwrap() + 1_000);
        next.extend(self.add.iter().map(|add| ("add".to_string(), add.into())));
        Ok((!self.removes).then_some(next))
    }
    fn upsert(&self) -> Option<Result<Document, String>> {
        None
    }
}

const MOVE: Move = Move { removes: false, add: None, fails: None };

/// A collection with `docs` documents, each with `text`, and an index on `g`, which all have in common, and on `n`.
fn store(
    policy: MergePolicy,
    docs: i64,
    text: &str,
) -> (Engine, CollectionMeta, tempfile::TempDir) {
    let dir = tempfile::tempdir().unwrap();
    let engine = Engine::open(&dir.path().join("kimmy.redb")).unwrap();
    engine.create_collection_with_policy("app", "docs", policy, None).unwrap();
    for field in ["g", "n"] {
        let fields = vec![IndexField::ascending(field)];
        engine.create_index("app", "docs", fields, false, Some(field.into())).unwrap();
    }
    let coll = engine.get_collection("app", "docs").unwrap();
    let batch = (0..docs).map(|i| doc! { "_id": i, "g": 1, "n": i, "text": text }).collect();
    engine.insert_many(&coll, batch).unwrap();
    engine.set_merge_state_memory(SHARE);
    (engine, coll, dir)
}

/// The document as it is in the collection, by `_id`.
fn stored(engine: &Engine, coll: &CollectionMeta, id: i64) -> Option<Document> {
    engine.get(coll, &DocId::Int64(id)).unwrap()
}

fn planned(coll: &CollectionMeta, filter: &Document) -> Candidates {
    let filter = kimmy_query::filter::parse(filter).unwrap();
    let plan = kimmy_query::plan::choose(&filter, &coll.indexes).unwrap();
    Candidates::Index {
        index_id: plan.index_id,
        ranges: plan.ranges,
        both_bounds: false,
        exact: plan.exact,
    }
}

#[test]
fn a_commit_ends_by_the_bytes_of_its_documents_and_each_is_written_once() {
    let text = "x".repeat(8 * 1024);
    for policy in [MergePolicy::Document, MergePolicy::Field] {
        for removes in [false, true] {
            for path in ["scan", "keys", "one index key", "an index range"] {
                let (engine, coll, _dir) = store(policy, DOCS, &text);
                let candidates = match path {
                    "scan" => Candidates::Scan,
                    "keys" => Candidates::Keys(
                        (0..DOCS)
                            .map(|i| crate::docs::doc_key(&DocId::Int64(i)).unwrap())
                            .collect(),
                    ),
                    "one index key" => planned(&coll, &doc! { "g": 1 }),
                    // The write moves each document on in the range that finds it.
                    _ => planned(&coll, &doc! { "n": { "$gte": 0 } }),
                };
                let what = format!("{path}, {policy:?}, removes: {removes}");
                let before = engine.commits();
                let spec = Move { removes, ..MOVE };
                let out = engine.modify_where(&coll, &candidates, &spec, None).unwrap();

                let n = DOCS as u64;
                assert_eq!((out.matched, out.modified), (n, n), "{what}");
                assert_eq!(engine.commits() - before, out.commits, "{what}");
                let one = doc! { "_id": 1i64, "g": 1, "n": 1i64, "text": &text };
                let size = bson::serialize_to_vec(&one).unwrap().len();
                let in_a_commit = (SHARE / 2).div_ceil(of_a_match(&one, size)) as u64;
                assert!((5..DOCS as u64 / 2).contains(&in_a_commit), "the premise: {in_a_commit}");
                assert!(out.commits >= n.div_ceil(in_a_commit), "{what}: {out:?}");
                // A `field` collection keeps the merge states as well, and a delete writes little.
                let most = if policy == MergePolicy::Field { 3 } else { 1 };
                assert!(out.commits <= most * n.div_ceil(in_a_commit), "{what}: {out:?}");
                for id in 0..DOCS {
                    let n = stored(&engine, &coll, id).map(|doc| doc.get_i64("n").unwrap());
                    assert_eq!(n, (!removes).then_some(id + 1_000), "{what}: {id}");
                }
                let left = planned(&coll, &doc! { "n": { "$gte": 0 } });
                let found = engine.modify_where(&coll, &left, &MOVE, None).unwrap().matched;
                assert_eq!(found, if removes { 0 } else { n }, "{what}: the index");
            }
        }
    }
}

#[test]
fn a_write_that_makes_its_documents_large_ends_its_commits_too() {
    for policy in [MergePolicy::Document, MergePolicy::Field] {
        let (engine, coll, _dir) = store(policy, DOCS, "");
        let spec = Move { add: Some("y".repeat(32 * 1024)), ..MOVE };
        let out = engine.modify_where(&coll, &Candidates::Scan, &spec, None).unwrap();
        assert_eq!((out.matched, out.modified), (DOCS as u64, DOCS as u64));
        // What they were when they matched is next to nothing.
        assert!((5..DOCS as u64 / 2).contains(&out.commits), "{policy:?}: {out:?}");
        for id in 0..DOCS {
            let doc = stored(&engine, &coll, id).unwrap();
            assert_eq!(doc.get_i64("n").unwrap(), id + 1_000, "{policy:?}");
            assert_eq!(doc.get_str("add").unwrap().len(), 32 * 1024);
        }

        // `$merge` of small documents into large ones, by `_id`.
        let small = (0..DOCS).map(|i| doc! { "_id": i, "merged": true }).collect();
        let mode = SinkMode::Merge { when_matched: WhenMatched::Merge, insert_unmatched: false };
        let before = engine.commits();
        let merged = engine.write_documents(&coll, small, mode).unwrap();
        assert_eq!((merged.counts.matched, merged.counts.merged), (DOCS as u64, DOCS as u64));
        assert!((5..DOCS as u64 / 2).contains(&merged.commits), "{policy:?}: {merged:?}");
        assert_eq!(engine.commits() - before, merged.commits);
        for id in 0..DOCS {
            let doc = stored(&engine, &coll, id).unwrap();
            assert!(doc.get_bool("merged").unwrap(), "{policy:?}");
            assert_eq!(doc.get_str("add").unwrap().len(), 32 * 1024);
        }
    }
}

#[test]
fn a_failure_behind_a_commit_that_ended_by_bytes_says_what_landed() {
    let (engine, coll, _dir) = store(MergePolicy::Document, DOCS, &"x".repeat(8 * 1024));
    let spec = Move { fails: Some(DOCS - 1), ..MOVE };
    let before = engine.commits();
    let failed = engine.modify_where(&coll, &Candidates::Scan, &spec, None).unwrap_err();
    let StorageError::PartiallyApplied { applied, .. } = failed else {
        panic!("a failure after a commit is partly applied: {failed:?}");
    };
    let Applied::Modify { matched, modified, commits, in_doubt: 0 } = applied else {
        panic!("{applied:?}")
    };
    assert_eq!((matched, commits), (modified, engine.commits() - before));
    assert!(commits >= 1 && matched > 0 && matched < DOCS as u64, "{applied:?}");
    for id in 0..DOCS {
        let moved = stored(&engine, &coll, id).unwrap().get_i64("n").unwrap() - id;
        assert_eq!(moved, if (id as u64) < matched { 1_000 } else { 0 }, "{id}, {applied:?}");
    }
}

#[test]
fn a_thousand_ordinary_documents_are_one_commit_on_a_member_of_a_gigabyte() {
    let (engine, coll, _dir) = store(MergePolicy::Field, 1_000, &"x".repeat(1_500));
    // What `kimmyd` gives a member of 1 GB.
    engine.set_merge_state_memory(112 * 1024 * 1024);
    let out = engine.modify_where(&coll, &Candidates::Scan, &MOVE, None).unwrap();
    assert_eq!(out, ModifyManyOutcome { matched: 1_000, modified: 1_000, commits: 1, ..out });
    // And one document is a commit, however little there is.
    engine.set_merge_state_memory(200 * 1024);
    let large = Move { add: Some("y".repeat(1_000)), ..MOVE };
    let out = engine.modify_where(&coll, &Candidates::Scan, &large, Some(20)).unwrap();
    assert_eq!(out.matched, 20);
    assert!(out.commits > 1 && out.commits <= 20, "{out:?}");
}
