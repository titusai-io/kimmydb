//! A request that is made in several commits ends one by the bytes of its documents (ADR-086, addendum): every document
//! is written once, whatever finds it, and the counts are right when a later commit fails. And the request ends, whatever
//! others add meanwhile.

use std::cell::Cell;
use std::sync::Arc;
use std::sync::atomic::{AtomicI64, Ordering};

use bson::{Document, doc};
use kimmy_core::{DocId, Hlc, IndexField, MergePolicy, OplogEntry, Stamp};

use crate::state_memory::of_a_match;
use crate::{
    Applied, Candidates, CollectionMeta, Engine, KeyHold, MatchHold, ModifyManyOutcome, ModifySpec,
    SinkMode, StorageError, WhenMatched,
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
        if self.fails.is_some() && self.fails == doc.get_i64("_id").ok() {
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

/// Every way in which a write of many documents finds them, in a collection of [`store`] with `n` below [`DOCS`].
const PATHS: [&str; 6] = [
    "scan",
    "keys",
    "one index key",
    "several index keys",
    "an index range",
    "an index that was dropped",
];

/// The `i`th document of a customer whose `_id`s begin with `of`.
fn id_of(of: &str, i: i64) -> DocId {
    DocId::String(format!("{of}:{i:04}"))
}

fn found_by(path: &str, engine: &Engine, coll: &CollectionMeta) -> Candidates {
    match path {
        "scan" => Candidates::Scan,
        // Those that are there, and those that others add.
        "keys" => {
            let ids = (0..2 * DOCS).map(DocId::Int64);
            let of_two = ["a", "b"].into_iter().flat_map(|of| (0..DOCS).map(move |i| id_of(of, i)));
            Candidates::Keys(
                ids.chain(of_two).map(|id| crate::docs::doc_key(&id).unwrap()).collect(),
            )
        }
        "one index key" => planned(coll, &doc! { "g": 1 }),
        "several index keys" => {
            let n = (0..DOCS).chain(1_000..1_000 + DOCS);
            planned(coll, &doc! { "n": { "$in": n.collect::<Vec<_>>() } })
        }
        "an index range" => planned(coll, &doc! { "n": { "$gte": 0 } }),
        _ => {
            let fields = vec![IndexField::ascending("gone")];
            engine.create_index("app", "docs", fields, false, Some("gone".into())).unwrap();
            let with = engine.get_collection("app", "docs").unwrap();
            let of_the_dropped = planned(&with, &doc! { "gone": bson::Bson::Null });
            engine.drop_index("app", "docs", "gone").unwrap();
            of_the_dropped
        }
    }
}

/// `other` runs on another thread in each gap between two commits of a write, up to [`GAPS`]. How many there were.
fn in_each_gap(
    engine: &Arc<Engine>,
    other: impl Fn(&Engine, i64) + Send + Sync + 'static,
) -> Arc<AtomicI64> {
    fn arm(engine: &Arc<Engine>, gap: Arc<dyn Fn(&Engine) + Send + Sync>) {
        let write = Arc::downgrade(engine);
        engine.before_next_continuing_write(move || {
            let engine = write.upgrade().unwrap();
            std::thread::scope(|s| s.spawn(|| gap(&engine)).join()).unwrap();
            arm(&engine, gap);
        });
    }
    let gaps = Arc::new(AtomicI64::new(0));
    let count = Arc::clone(&gaps);
    let gap = move |engine: &Engine| {
        let gap = count.fetch_add(1, Ordering::SeqCst);
        if gap < GAPS {
            other(engine, gap);
        }
    };
    arm(engine, Arc::new(gap));
    gaps
}

/// More than the writes below have, so that one that follows the others ends as well, and is seen to have done so.
const GAPS: i64 = 20;

#[test]
fn a_write_does_not_follow_what_others_add_behind_the_end_of_the_collection() {
    const THERE: i64 = 12;
    const CHUNK: i64 = 4;
    for policy in [MergePolicy::Document, MergePolicy::Field] {
        for removes in [false, true] {
            for path in PATHS {
                let what = format!("{path}, {policy:?}, removes: {removes}");
                let (engine, coll, _dir) = store(policy, THERE, "");
                engine.set_multi_chunk_docs(CHUNK as usize);
                let candidates = found_by(path, &engine, &coll);
                let engine = Arc::new(engine);
                let of = coll.clone();
                // As many as a commit takes, in every gap, and changed again: those look like documents that were there.
                let gaps = in_each_gap(&engine, move |engine, gap| {
                    let from = THERE + gap * CHUNK;
                    let more =
                        (from..from + CHUNK).map(|i| doc! { "_id": i, "g": 1, "n": i % DOCS });
                    let more: Vec<Document> = more.collect();
                    engine.insert_many(&of, more.clone()).unwrap();
                    for mut doc in more {
                        let id = DocId::Int64(doc.get_i64("_id").unwrap());
                        doc.insert("again", true);
                        engine.replace(&of, &id, doc, false).unwrap();
                    }
                });

                let spec = Move { removes, ..MOVE };
                let out = engine.modify_where(&coll, &candidates, &spec, None).unwrap();
                assert_eq!((out.matched, out.modified, out.commits), (12, 12, 3), "{what}");
                assert_eq!(gaps.load(Ordering::SeqCst), 3, "{what}: the last turn finds nothing");
                for id in 0..THERE {
                    let n = stored(&engine, &coll, id).map(|doc| doc.get_i64("n").unwrap());
                    assert_eq!(n, (!removes).then_some(id + 1_000), "{what}: {id}");
                }
                for id in THERE..THERE + 3 * CHUNK {
                    let doc = stored(&engine, &coll, id).unwrap();
                    assert_eq!(doc.get_i64("n").unwrap(), id, "{what}: {id} came later");
                    // The premise: the newest entry of it is no insert.
                    let stamp = engine.get_stamped(&coll, &DocId::Int64(id)).unwrap().unwrap().0;
                    let entry = engine.oplog_entry(&stamp).unwrap().unwrap();
                    assert_ne!(entry.kind, kimmy_core::OpKind::Insert, "{what}: {id}");
                }
            }
        }
    }
}

#[test]
fn a_write_leaves_out_nothing_that_was_there_whatever_happens_to_the_end_of_the_collection() {
    const THERE: i64 = 12;
    for removes in [false, true] {
        for path in PATHS {
            for deleted in [false, true] {
                let what = format!("{path}, removes: {removes}, the last one deleted: {deleted}");
                let (engine, coll, _dir) = store(MergePolicy::Document, THERE, "");
                engine.set_multi_chunk_docs(4);
                let candidates = found_by(path, &engine, &coll);
                let engine = Arc::new(engine);
                let of = coll.clone();
                in_each_gap(&engine, move |engine, gap| {
                    let last = DocId::Int64(THERE - 1);
                    if gap > 1 {
                        return;
                    }
                    if deleted {
                        assert_eq!(engine.delete(&of, &last).unwrap(), gap == 0);
                    } else {
                        let next = doc! { "_id": THERE - 1, "g": 1, "n": THERE - 1, "gap": gap };
                        engine.replace(&of, &last, next, false).unwrap();
                    }
                    engine.insert(&of, doc! { "_id": THERE + gap, "g": 1, "n": 1i64 }).unwrap();
                });

                let spec = Move { removes, ..MOVE };
                let out = engine.modify_where(&coll, &candidates, &spec, None).unwrap();
                let n = THERE as u64 - u64::from(deleted);
                assert_eq!((out.matched, out.modified, out.commits), (n, n, 3), "{what}");
                for id in 0..THERE {
                    let doc = stored(&engine, &coll, id);
                    let here = !removes && !(deleted && id == THERE - 1);
                    let n = doc.as_ref().map(|doc| doc.get_i64("n").unwrap());
                    assert_eq!(n, here.then_some(id + 1_000), "{what}: {id}");
                    if here && id == THERE - 1 {
                        assert_eq!(doc.unwrap().get_i64("gap").unwrap(), 1, "{what}: as it is now");
                    }
                }
            }
        }
    }
}

#[test]
fn a_write_does_not_follow_what_others_insert_before_a_document_that_was_there() {
    for policy in [MergePolicy::Document, MergePolicy::Field] {
        for removes in [false, true] {
            for path in PATHS {
                for customers in [&["a"][..], &["a", "b"]] {
                    let what = format!("{path}, {policy:?}, removes: {removes}, {customers:?}");
                    let (engine, coll, _dir) = store(policy, 0, "");
                    // Ten documents, and behind those of one customer, or among the last customer's, the last.
                    let each = 10 / customers.len() as i64;
                    let last = id_of("b", 0);
                    let mut there: Vec<DocId> =
                        customers.iter().flat_map(|of| (1..=each).map(|i| id_of(of, i))).collect();
                    there.push(last.clone());
                    let batch =
                        there.iter().map(|of| doc! { "_id": of.to_bson(), "g": 1, "n": 1i64 });
                    engine.insert_many(&coll, batch.collect()).unwrap();
                    engine.set_multi_chunk_docs(4);
                    let candidates = found_by(path, &engine, &coll);

                    let engine = Arc::new(engine);
                    let (of, changed) = (coll.clone(), last.clone());
                    let gaps = in_each_gap(&engine, move |engine, gap| {
                        // Each customer goes on with its own, together as many as a commit takes.
                        let from = each + 1 + gap * 4;
                        let more =
                            customers.iter().flat_map(|of| (from..from + 4).map(|i| id_of(of, i)));
                        let more = more.map(|of| doc! { "_id": of.to_bson(), "g": 1, "n": 2i64 });
                        engine.insert_many(&of, more.collect()).unwrap();
                        // One that was there is taken as it is now, whichever way it was changed.
                        if gap == 0 {
                            let next = doc! { "_id": changed.to_bson(), "g": 1, "n": 3i64 };
                            engine.replace(&of, &changed, next, false).unwrap();
                        } else if gap == 1 {
                            let key = crate::docs::doc_key(&changed).unwrap();
                            engine
                                .modify_where(&of, &Candidates::Keys(vec![key]), &MOVE, Some(1))
                                .unwrap();
                        }
                    });
                    let spec = Move { removes, ..MOVE };
                    let out = engine.modify_where(&coll, &candidates, &spec, None).unwrap();
                    assert_eq!((out.matched, out.modified, out.commits), (11, 11, 3), "{what}");
                    assert_eq!(gaps.load(Ordering::SeqCst), 2, "{what}");

                    let n = |of: &DocId| {
                        let doc = engine.get(&coll, of).unwrap();
                        doc.map(|doc| doc.get_i64("n").unwrap())
                    };
                    for of in &there {
                        // By whom it was changed besides, a thousand at a time.
                        let is = n(of).map(|n| n % 1_000);
                        let was = if *of == last { 3 } else { 1 };
                        assert_eq!(is, (!removes).then_some(was), "{what}: {of:?}");
                        assert!(removes || n(of).unwrap() > 1_000, "{what}: {of:?} was left out");
                    }
                    for of in customers {
                        for i in each + 1..each + 9 {
                            let of = id_of(of, i);
                            assert_eq!(
                                n(&of),
                                Some(2),
                                "{what}: {of:?} came after the write began"
                            );
                        }
                    }
                }
            }
        }
    }
}

/// Makes the document, by its fields where the collection has them.
struct Upsert(Document);

impl ModifySpec for Upsert {
    fn matches(&self, _: &Document) -> kimmy_core::Result<bool> {
        Ok(false)
    }
    fn compare(&self, _: &Document, _: &Document) -> std::cmp::Ordering {
        std::cmp::Ordering::Equal
    }
    fn apply(&self, _: &Document) -> Result<Option<Document>, String> {
        Ok(None)
    }
    fn upsert(&self) -> Option<Result<Document, String>> {
        Some(Ok(self.0.clone()))
    }
    fn upsert_effects(
        &self,
        made: &Document,
    ) -> Option<Result<kimmy_core::effects::UpsertEffects, String>> {
        use kimmy_core::merge_state::{Path, Value};
        let value = |of: &bson::Bson| match of {
            bson::Bson::Int32(n) => Value::Int32(*n),
            bson::Bson::Int64(n) => Value::Int64(*n),
            bson::Bson::Boolean(is) => Value::Bool(*is),
            other => panic!("{other:?}"),
        };
        let fields = made.iter().filter(|(name, _)| *name != "_id");
        let set = fields.map(|(name, of)| (Path::flat(name).unwrap(), value(of))).collect();
        Some(Ok(kimmy_core::effects::UpsertEffects { set, ..Default::default() }))
    }
}

/// A write over seven documents. When it has written four, a peer brings four of its own, and one of the seven, which
/// it did not know and made too, later, as this member did: by an upsert or by an insert. How many documents the write
/// took, and what that one is then.
fn beside_a_peer(policy: MergePolicy, upserts: bool) -> (u64, Document) {
    fn log(of: &Engine) -> Vec<OplogEntry> {
        of.entries_for_peer(Hlc::ZERO, 10_000, crate::WalkScope::Background).unwrap().entries
    }
    let make = move |engine: &Engine, coll: &CollectionMeta, doc: Document| {
        if upserts {
            let nothing = Candidates::Keys(Vec::new());
            let made = engine.find_and_modify(coll, &nothing, &Upsert(doc)).unwrap();
            assert!(made.upserted.is_some());
        } else {
            engine.insert(coll, doc).unwrap();
        }
    };
    let given = |id: i64| doc! { "_id": id, "g": 1, "n": 0i64, "there": true };
    let what = format!("{policy:?}, upserts: {upserts}");

    let (engine, coll, _dir) = store(policy, 6, "");
    let other = tempfile::tempdir().unwrap();
    let peer = Engine::open(&other.path().join("kimmy.redb")).unwrap();
    peer.apply_batch(&log(&engine)).unwrap();
    let theirs = peer.get_collection("app", "docs").unwrap();
    make(&engine, &coll, doc! { "_id": 100i64, "g": 1, "n": 1i64, "here": true });
    engine.set_multi_chunk_docs(4);
    let engine = Arc::new(engine);
    let gaps = in_each_gap(&engine, move |engine, gap| {
        assert_eq!(gap, 0, "one is enough for what is left");
        peer.advance_clock_past(&Stamp::new(engine.clock_last(), peer.node_id(), peer.epoch()));
        let from = peer.clock_last();
        peer.insert_many(&theirs, (10..14).map(given).collect()).unwrap();
        make(&peer, &theirs, given(100));
        let new: Vec<_> = log(&peer).into_iter().filter(|e| e.stamp.hlc > from).collect();
        assert!(new.iter().all(|e| e.kind == kimmy_core::OpKind::Insert), "the premise");
        engine.apply_batch(&new).unwrap();
    });
    let out = engine.modify_where(&coll, &Candidates::Scan, &MOVE, None).unwrap();
    assert_eq!((gaps.load(Ordering::SeqCst), out.commits), (1, 2), "{what}");
    for id in 10..14 {
        assert_eq!(stored(&engine, &coll, id), Some(given(id)), "{what}: the peer added it");
    }
    let both = stored(&engine, &coll, 100).unwrap();
    assert!(both.contains_key("there"), "the premise, {what}");
    (out.matched, both)
}

#[test]
fn a_write_takes_what_a_peer_joins_to_a_document_that_was_there_and_not_what_it_adds() {
    // Two upserts in a `field` collection: the fields of both stay, and what the write would do to the one that was
    // there has to be done.
    let (matched, both) = beside_a_peer(MergePolicy::Field, true);
    let fields = |name| both.get(name).cloned();
    assert_eq!((fields("here"), fields("there")), (Some(true.into()), Some(true.into())));
    assert_eq!((fields("n"), matched), (Some(1_000i64.into()), 7), "{both}");
}

#[test]
fn a_write_takes_the_newer_insert_of_a_peer_whose_record_says_that_an_older_one_is_lost() {
    // Two inserts in a `field` collection: the newer is kept whole, and nothing of the other but that it is lost. So the
    // document is not what the newer insert made, and the write takes it, as one of an `_id` that was there.
    let (matched, both) = beside_a_peer(MergePolicy::Field, false);
    assert_eq!(both, doc! { "_id": 100i64, "g": 1, "n": 1_000i64, "there": true });
    assert_eq!(matched, 7);
}

#[test]
fn a_write_passes_over_the_newer_insert_of_a_peer_that_replaced_a_document() {
    // In a `document` collection nothing says that another was there: it is lost, with all that would have been written
    // to it.
    for upserts in [false, true] {
        let (matched, both) = beside_a_peer(MergePolicy::Document, upserts);
        assert_eq!(both, doc! { "_id": 100i64, "g": 1, "n": 0i64, "there": true }, "{upserts}");
        assert_eq!(matched, 6, "upserts: {upserts}");
    }
}

#[test]
fn a_write_takes_a_document_whose_entry_is_gone() {
    let (engine, coll, _dir) = store(MergePolicy::Document, 6, "");
    engine.insert(&coll, doc! { "_id": 100i64, "g": 1, "n": 1i64 }).unwrap();
    engine.set_multi_chunk_docs(4);
    let engine = Arc::new(engine);
    let of = coll.clone();
    in_each_gap(&engine, move |engine, gap| {
        if gap > 0 {
            return;
        }
        // It cannot be told from one that was there.
        let new = doc! { "_id": 50i64, "g": 1, "n": 1i64 };
        let (_, stamp) = engine.insert_stamped(&of, new).unwrap();
        // Retention keeps the newest entry, so that has to be another.
        engine.insert(&of, doc! { "_id": 200i64, "g": 1, "n": 1i64 }).unwrap();
        let later = crate::physical_now_ms() + 600_000;
        engine.collect_garbage_at(later, crate::gc::RetentionPolicy::new(60, 60)).unwrap();
        assert!(engine.oplog_entry(&stamp).unwrap().is_none(), "the premise");
    });
    let out = engine.modify_where(&coll, &Candidates::Scan, &MOVE, None).unwrap();
    assert_eq!((out.matched, out.commits), (8, 2));
    assert_eq!(stored(&engine, &coll, 50).unwrap().get_i64("n").unwrap(), 1_001);
}

/// [`MOVE`], or a delete, with room for `room` documents at a time. It counts the keys gathered, and holds of both.
struct Room {
    inner: Move,
    room: usize,
    charged: bool,
    documents: Cell<usize>,
    keys: Cell<usize>,
    gathered: Cell<usize>,
}

impl Room {
    fn new(removes: bool, room: usize) -> Self {
        let none = Default::default;
        Self {
            inner: Move { removes, ..MOVE },
            room,
            charged: true,
            documents: none(),
            keys: none(),
            gathered: none(),
        }
    }
}

impl ModifySpec for Room {
    fn matches(&self, doc: &Document) -> kimmy_core::Result<bool> {
        self.inner.matches(doc)
    }
    fn compare(&self, a: &Document, b: &Document) -> std::cmp::Ordering {
        self.inner.compare(a, b)
    }
    fn apply(&self, doc: &Document) -> Result<Option<Document>, String> {
        self.inner.apply(doc)
    }
    fn upsert(&self) -> Option<Result<Document, String>> {
        self.inner.upsert()
    }
    fn key_hold(&self) -> Option<&dyn KeyHold> {
        Some(self)
    }
    fn match_hold(&self) -> Option<&dyn MatchHold> {
        Some(self)
    }
}

impl KeyHold for Room {
    fn take(&self, _: usize) -> kimmy_core::Result<()> {
        self.gathered.set(self.gathered.get() + 1);
        self.keys.set(self.keys.get() + 1);
        Ok(())
    }
    fn give(&self, _: usize) {
        self.keys.set(self.keys.get() - 1);
    }
    fn give_all(&self) {
        self.keys.set(0);
    }
    fn is_charged(&self) -> bool {
        self.charged
    }
}

impl MatchHold for Room {
    fn take(&self, _: &Document, _: usize) -> kimmy_core::Result<()> {
        assert_eq!(self.documents.replace(1), 0, "the first of a chunk");
        Ok(())
    }
    fn take_another(&self, _: &Document, _: usize) -> kimmy_core::Result<bool> {
        let has_room = self.documents.get() < self.room;
        self.documents.set(self.documents.get() + usize::from(has_room));
        Ok(has_room)
    }
    fn give_all(&self) {
        self.documents.set(0);
    }
}

#[test]
fn a_chunk_that_ends_for_want_of_room_writes_what_one_commit_would() {
    for removes in [false, true] {
        for (path, gathers) in
            [("scan", false), ("keys", false), ("one index key", false), ("an index range", true)]
        {
            for (room, chunk) in [(1, 1_000), (7, 1_000), (7, 20), (60, 1_000)] {
                let (engine, coll, _dir) = store(MergePolicy::Document, DOCS, "");
                engine.set_merge_state_memory(usize::MAX);
                engine.set_multi_chunk_docs(chunk);
                let key = |i| crate::docs::doc_key(&DocId::Int64(i)).unwrap();
                let candidates = match path {
                    "scan" => Candidates::Scan,
                    "keys" => Candidates::Keys((0..DOCS).map(key).collect()),
                    "one index key" => planned(&coll, &doc! { "g": 1 }),
                    // The write moves each document on in the range that finds it.
                    _ => planned(&coll, &doc! { "n": { "$gte": 0 } }),
                };
                let what = format!("{path}, removes: {removes}, {room} of {chunk}");
                let spec = Room::new(removes, room);
                let out = engine.modify_where(&coll, &candidates, &spec, None).unwrap();

                let n = DOCS as u64;
                assert_eq!((out.matched, out.modified, out.examined), (n, n, n), "{what}");
                assert_eq!(out.commits, n.div_ceil(room as u64), "{what}");
                for id in 0..DOCS {
                    let n = stored(&engine, &coll, id).map(|doc| doc.get_i64("n").unwrap());
                    assert_eq!(n, (!removes).then_some(id + 1_000), "{what}: {id}");
                }
                assert_eq!((spec.keys.get(), spec.documents.get()), (0, 0), "{what}: let go of");
                // The range is gathered once, and again for each `chunk` documents written.
                if gathers && chunk > DOCS as usize {
                    assert_eq!(spec.gathered.get(), DOCS as usize, "{what}");
                } else if gathers && !removes {
                    let every = 20_usize.div_ceil(room) * room;
                    let times = (DOCS as usize).div_ceil(every);
                    assert_eq!(spec.gathered.get(), times * DOCS as usize, "{what}");
                }
            }
        }
    }
}

#[test]
fn keys_that_are_not_charged_go_with_the_commit() {
    for charged in [true, false] {
        let (engine, coll, _dir) = store(MergePolicy::Document, DOCS, "");
        let spec = Room { charged, ..Room::new(false, 7) };
        let range = planned(&coll, &doc! { "n": { "$gte": 0 } });
        let out = engine.modify_where(&coll, &range, &spec, None).unwrap();
        let n = DOCS as usize;
        assert_eq!((out.matched, out.commits), (DOCS as u64, n.div_ceil(7) as u64), "{charged}");
        let gathers = if charged { 1 } else { n.div_ceil(7) };
        assert_eq!((spec.gathered.get(), spec.keys.get()), (gathers * n, 0), "{charged}");
    }
}

#[test]
fn a_write_that_goes_on_for_want_of_room_does_not_follow_what_others_add_either() {
    const THERE: i64 = 12;
    const ROOM: i64 = 4;
    for removes in [false, true] {
        for path in PATHS {
            let what = format!("{path}, removes: {removes}");
            let (engine, coll, _dir) = store(MergePolicy::Document, THERE, "");
            let candidates = found_by(path, &engine, &coll);
            let engine = Arc::new(engine);
            let of = coll.clone();
            let gaps = in_each_gap(&engine, move |engine, gap| {
                let from = THERE + gap * ROOM;
                let more = (from..from + ROOM).map(|i| doc! { "_id": i, "g": 1, "n": i % DOCS });
                engine.insert_many(&of, more.collect()).unwrap();
            });
            let spec = Room::new(removes, ROOM as usize);
            let out = engine.modify_where(&coll, &candidates, &spec, None).unwrap();
            assert_eq!((out.matched, out.modified, out.commits), (12, 12, 3), "{what}");
            assert_eq!(gaps.load(Ordering::SeqCst), 2, "{what}: no turn after the last commit");
        }
    }
}
