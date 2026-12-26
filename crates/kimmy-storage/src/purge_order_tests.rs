//! What a planned purge removes is decided under the writer. So these tests hand it plans that are wrong in every way, change
//! the store under it, and stop it: its collection's rows are gone at the end, and every other row is there.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::SeqCst};

use bson::doc;
use kimmy_core::{
    CollectionId, DocId, Hlc, MergePolicy, ProviderConfig, VectorConfig, VectorRecord,
};
use redb::{ReadableDatabase, ReadableTable as _, Value as _};

use crate::engine::{DROP_PURGE_CHUNK, WriterHolder};
use crate::error::StorageError;
use crate::hold_meter::test_hooks::{BACKEND_CALLS, METERED_CALLS};
use crate::leaf_order::{MOST, Most, Plan};
use crate::leaf_order_tests::{Over, Seeded, a_store, fill, in_the_file, indexed};
use crate::purge_order::{InFileOrder, documents_of, entries_of};
use crate::tables::{DOCS, INDEX_ENTRIES, IndexKey};
use crate::{CollectionMeta, Engine};

type DocKey = (u64, &'static [u8]);
type EntryKey = IndexKey<'static>;

/// Every collection of more than one leaf goes in the order of the file, a few leaves to a plan.
const SMALL_PLANS: (usize, Most) = (1, Most { leaves: 40, ..MOST });

fn planned_as(e: &Engine, how: (usize, Most)) {
    *e.purges.planned_as.lock() = Some(how);
}

/// Every document and every index entry of the store, encoded, by the collection they are of.
type Rows = BTreeMap<u64, BTreeSet<(Vec<u8>, Vec<u8>)>>;

fn rows(e: &Engine) -> Rows {
    let txn = e.db().begin_read().unwrap();
    let mut all = Rows::new();
    for row in txn.open_table(DOCS).unwrap().iter().unwrap() {
        let (key, value) = row.unwrap();
        let row = (DocKey::as_bytes(&key.value()).to_vec(), value.value().to_vec());
        all.entry(key.value().0).or_default().insert(row);
    }
    for row in txn.open_table(INDEX_ENTRIES).unwrap().iter().unwrap() {
        let key = row.unwrap().0;
        let row = (EntryKey::as_bytes(&key.value()).to_vec(), Vec::new());
        all.entry(key.value().0).or_default().insert(row);
    }
    all
}

/// What `after` is short of `before` by, or has beside it: by collection, how many rows.
fn changed(before: &Rows, after: &Rows) -> BTreeMap<u64, (usize, usize)> {
    let none = BTreeSet::new();
    let ids: BTreeSet<_> = before.keys().chain(after.keys()).copied().collect();
    let of = |rows: &Rows, id| rows.get(id).unwrap_or(&none).clone();
    ids.iter()
        .map(|id| (*id, (of(before, id), of(after, id))))
        .filter(|(_, (before, after))| before != after)
        .map(|(id, (before, after))| {
            (id, (before.difference(&after).count(), after.difference(&before).count()))
        })
        .collect()
}

/// Purge `id` to the end, in the order of `order`. How many chunks it took, and how many rows.
fn purge(e: &Engine, id: CollectionId, order: &mut InFileOrder) -> (usize, usize) {
    let (mut chunks, mut removed) = (0, 0);
    loop {
        let chunk = e.purge_step(id, order).unwrap();
        assert!(chunk.rows <= DROP_PURGE_CHUNK, "{}", chunk.rows);
        (chunks, removed) = (chunks + 1, removed + chunk.rows);
        assert!(chunks < 5_000, "it comes to no end");
        if chunk.last {
            return (chunks, removed);
        }
    }
}

/// A plan from nobody: keys of any collection, of the other table and of no table, in any order, for leaves that are some
/// table's, inside a page or outside the file.
fn a_plan_of_anything(n: &mut Seeded, keys: &[Vec<u8>], leaves: &[(u64, u64, usize)]) -> Plan {
    let key = |n: &mut Seeded| match n.below(12) {
        0 => (0..n.below(60)).map(|_| n.next() as u8).collect(),
        1 => Vec::new(),
        2 => {
            let mut key = keys[n.below(keys.len())].clone();
            let at = n.below(key.len());
            key[at] ^= 1 << n.below(8);
            key
        }
        3 => {
            let key = &keys[n.below(keys.len())];
            key[..n.below(key.len())].to_vec()
        }
        _ => keys[n.below(keys.len())].clone(),
    };
    let ends = (key(n), key(n));
    let mut last: Vec<_> = (0..1 + n.below(30)).map(|_| key(n)).collect();
    if n.below(2) == 0 {
        last.sort();
    }
    let count = 1 + n.below(60);
    let mut lies: Vec<_> = (0..count)
        .map(|_| {
            let (at, len, _) = leaves[n.below(leaves.len())];
            let nth = n.below(last.len() + 2);
            match n.below(8) {
                0 => (at + n.below(4096) as u64, len, nth),
                1 => (n.next(), n.next(), nth),
                _ => (at, len, nth),
            }
        })
        .collect();
    if n.below(2) == 0 {
        lies.sort_unstable();
    }
    Plan::of_anything(ends, last, lies)
}

/// **A plan is only an order.** Whatever it says, the purge removes its own collection's rows, all of them, and no other.
#[test]
fn a_plan_of_anything_costs_no_row() {
    let (e, first, beside, _dir) = a_store(1_000);
    planned_as(&e, SMALL_PLANS);
    let file = &**e.log.checkpoints().file();
    let leaves: Vec<_> = {
        let (from, to) = documents_of(first.id).unwrap();
        let docs = crate::leaf_order::plan::<DocKey, &'static [u8]>(
            file,
            "docs",
            (&from, &to),
            MOST,
            &mut || true,
        );
        let (from, to) = entries_of(first.id).unwrap();
        let entries = crate::leaf_order::plan::<EntryKey, ()>(
            file,
            "index_entries",
            (&from, &to),
            MOST,
            &mut || true,
        );
        docs.unwrap().lies().into_iter().chain(entries.unwrap().lies()).collect()
    };
    let (mut planned, mut by_plans) = (0, 0);
    for seed in 0..120 {
        let n = &mut Seeded(seed);
        let name = format!("gone{seed}");
        let coll = indexed(&e, &name);
        fill(&e, &coll, &[], 60);
        if seed % 3 == 0 {
            in_the_file(&e);
        }
        let before = rows(&e);
        assert_eq!(before[&coll.id.0].len(), 120);
        let mut keys: Vec<Vec<u8>> = before.values().flatten().map(|row| row.0.clone()).collect();
        keys.extend(before[&coll.id.0].iter().map(|row| row.0.clone()).cycle().take(keys.len()));
        for id in [coll.id, first.id, beside[0].id, beside[1].id] {
            for (from, to) in [documents_of(id).unwrap(), entries_of(id).unwrap()] {
                keys.extend([from, to]);
            }
        }
        assert!(e.drop_collection("shop", &name).unwrap());
        let plan = a_plan_of_anything(n, &keys, &leaves);
        let mut order = match n.below(2) {
            0 => InFileOrder::of_documents(plan),
            _ => InFileOrder::of_entries(plan),
        };
        planned += usize::from(order.planned() > 0);
        let first_chunk = e.purge_step(coll.id, &mut order).unwrap();
        by_plans += usize::from(first_chunk.rows > 0 && !first_chunk.last);
        purge(&e, coll.id, &mut order);
        assert_eq!(changed(&before, &rows(&e)), [(coll.id.0, (120, 0))].into(), "seed {seed}");
    }
    assert!(planned == 120 && by_plans > 40, "{planned} planned, {by_plans} removed rows by it");
}

/// **A plan is as old as it is.** Between any two of its chunks others write all over the tables, drop collections beside it
/// and have them purged, and checkpoints give out the pages again.
#[test]
fn a_plan_that_the_store_has_left_behind_costs_no_row() {
    let (e, coll, beside, _dir) = a_store(6_000);
    planned_as(&e, (1, MOST));
    assert!(e.drop_collection("shop", "orders").unwrap());
    in_the_file(&e);
    let mut order = InFileOrder::default();
    let (mut round, mut others) = (100_000i64, rows(&e));
    let mut stale = 0;
    loop {
        let chunk = e.purge_step(coll.id, &mut order).unwrap();
        stale += usize::from(order.planned() > 0);
        let now = rows(&e);
        let mut change = changed(&others, &now);
        if let Some(gone) = change.remove(&coll.id.0) {
            assert_eq!(gone, (chunk.rows, 0));
        }
        assert_eq!(change, BTreeMap::new(), "round {round}");
        if chunk.last {
            break;
        }
        round += 1;
        let passing = format!("passing{round}");
        let passing_by = indexed(&e, &passing);
        for (n, other) in beside.iter().chain([&passing_by]).enumerate() {
            let docs = (0..60).map(|i| {
                doc! { "_id": round * 100 + i, "f": format!("{i}-{n}"), "pad": "p".repeat(700) }
            });
            e.insert_many(other, docs.collect()).unwrap();
            for i in (0..60i64).filter(|i| i % 3 != 0) {
                e.delete(other, &DocId::Int64((round - 1) * 100 + i)).ok();
            }
        }
        assert!(e.drop_collection("shop", &passing).unwrap());
        e.purge_dropped_collection(passing_by.id).unwrap();
        in_the_file(&e);
        others = rows(&e);
    }
    assert!(stale > 6, "{stale} chunks of a plan that was made before");
    assert!(!rows(&e).contains_key(&coll.id.0));
}

/// The same with writers that never pause, so that they come between what a chunk has read and its hold of the writer.
#[test]
fn a_planned_purge_beside_writers_takes_its_own_rows_and_no_other() {
    crate::capture::equivalence::not_in_this_test();
    let (e, coll, beside, _dir) = a_store(6_000);
    planned_as(&e, (1, Most { leaves: 200, ..MOST }));
    assert!(e.drop_collection("shop", "orders").unwrap());
    let over = AtomicBool::new(false);
    let written = AtomicU64::new(0);
    let before = rows(&e);
    std::thread::scope(|threads| {
        let _over = Over(&over);
        for other in &beside {
            threads.spawn(|| {
                while !over.load(SeqCst) {
                    let id = 1_000_000 + written.fetch_add(1, SeqCst) as i64;
                    e.insert(other, doc! { "_id": id, "f": "w", "pad": "z".repeat(300) }).unwrap();
                }
            });
        }
        threads.spawn(|| {
            while !over.load(SeqCst) {
                e.checkpoint().unwrap();
            }
        });
        let (_, removed) = purge(&e, coll.id, &mut InFileOrder::default());
        assert_eq!(removed, 12_000);
    });
    let (after, written) = (rows(&e), written.into_inner() as usize);
    let lost: usize = changed(&before, &after).values().map(|(lost, _)| lost).sum();
    let new: usize = changed(&before, &after).values().map(|(_, new)| new).sum();
    assert_eq!((lost, new), (12_000, written * 2), "a document and an entry for each");
    assert!(written > 20 && !after.contains_key(&coll.id.0), "{written} written");
}

/// A plan that cannot be made: the rows go in the order of the keys, and the purge ends.
#[test]
fn without_a_plan_the_purge_goes_in_the_order_of_the_keys() {
    let (e, coll, ..) = a_store(3_000);
    planned_as(&e, (1, Most { leaves: 0, ..MOST }));
    let before = rows(&e);
    assert!(e.drop_collection("shop", "orders").unwrap());
    assert_eq!(purge(&e, coll.id, &mut InFileOrder::default()), (7, 6_000), "full chunks");
    assert_eq!(changed(&before, &rows(&e)), [(coll.id.0, (6_000, 0))].into());

    // Nor is there one of rows that no checkpoint has yet, or of none.
    planned_as(&e, SMALL_PLANS);
    let coll = indexed(&e, "again");
    fill(&e, &coll, &[], 1_500);
    assert!(e.drop_collection("shop", "again").unwrap());
    assert_eq!(purge(&e, coll.id, &mut InFileOrder::default()).1, 3_000);
    assert_eq!(purge(&e, coll.id, &mut InFileOrder::default()), (1, 0));
}

/// A collection that stands under the id keeps its rows, whatever plan there is.
#[test]
fn a_plan_does_not_reach_a_collection_that_stands() {
    let (e, coll, ..) = a_store(1_000);
    planned_as(&e, SMALL_PLANS);
    let before = rows(&e);
    let mut order = InFileOrder::default();
    let chunk = e.purge_step(coll.id, &mut order).unwrap();
    assert!(chunk.last && chunk.rows == 0 && order.planned() > 0, "premise: it was planned");
    assert_eq!(changed(&before, &rows(&e)), BTreeMap::new());
}

/// **A stop ends a planned chunk before it asks for the writer**, wherever it comes: while the plan is made, while its leaves
/// are read ahead, or at any row of them. Whoever starts next purges the rest.
#[test]
fn a_stop_at_any_point_leaves_the_rest_to_the_next_start() {
    let dir;
    let (id, others, left) = {
        let (e, coll, _, d) = a_store(1_500);
        dir = d;
        planned_as(&e, SMALL_PLANS);
        assert!(e.drop_collection("shop", "orders").unwrap());
        in_the_file(&e);
        let holds = || e.writer_hold().count[WriterHolder::Drop.slot()];
        let (mut steps, mut stops, mut order) = (0, 0, InFileOrder::default());
        loop {
            let counted = crate::walk::every_row::rows_checked(&e, || {
                // What the step will read, of a plan that it makes anew.
                e.warm_planned_chunk(coll.id, &mut InFileOrder::default()).unwrap()
            });
            let checks = counted.1;
            assert!(checks > 20, "premise: {checks} checks in a chunk's reading");
            let (before, holds_before) = (e.rows_under(coll.id).unwrap(), holds());
            for at in (1..=checks).step_by(1 + checks as usize / 40) {
                e.lift_stops_for_test();
                e.stop_walks_after_rows(at);
                let answer = e.purge_step(coll.id, &mut InFileOrder::default());
                assert!(matches!(answer, Err(StorageError::Stopping(_))), "{at}: {answer:?}");
                assert_eq!((e.rows_under(coll.id).unwrap(), holds()), (before, holds_before));
                stops += 1;
                // The stop still stands: the next one does not even plan.
                let mut order = InFileOrder::default();
                let answer = e.purge_step(coll.id, &mut order);
                assert!(matches!(answer, Err(StorageError::Stopping(_))), "{at}: {answer:?}");
                assert_eq!(order.planned(), 0);
            }
            e.lift_stops_for_test();
            steps += 1;
            e.purge_step(coll.id, &mut order).unwrap();
            if steps == 3 {
                break;
            }
        }
        assert!(stops > 60, "{stops}");
        let mut others = rows(&e);
        let left = others.remove(&coll.id.0).expect("premise: some are left").len();
        (coll.id, others, left)
    };
    let e = Engine::open(&dir.path().join("kimmy.redb")).unwrap();
    planned_as(&e, SMALL_PLANS);
    assert_eq!(e.owed_purges().unwrap(), [id]);
    assert_eq!(e.finish_purges_now().unwrap(), left);
    assert_eq!(rows(&e), others);
    assert!(e.owed_purges().unwrap().is_empty());
}

fn vectors(source: i64) -> Vec<VectorRecord> {
    (0..3)
        .map(|chunk| VectorRecord {
            source: DocId::Int64(source),
            chunk,
            source_hlc: Hlc::new(10, 0),
            source_node: kimmy_core::NodeId::from_bytes([0; 16]),
            source_epoch: kimmy_core::Epoch::ZERO,
            source_lives: Vec::new(),
            marker: false,
            set: Hlc::new(10, 0),
            source_oldest: None,
            vector: vec![1.0; 64],
            text: "text".into(),
            config: None,
            text_fp: None,
        })
        .collect()
}

fn with_vectors(e: &Engine, db: &str, name: &str, rows: i64) -> [CollectionMeta; 2] {
    let coll = e.create_collection(db, name).unwrap();
    let config = VectorConfig {
        fields: vec!["body".into()],
        provider: ProviderConfig::Byo {},
        dim: 64,
        metric: Default::default(),
        document_prefix: None,
        query_prefix: None,
        chunk: Default::default(),
    };
    e.configure_vectors(db, name, config).unwrap();
    let shadow = e.vector_collection(db, name).unwrap().unwrap();
    for from in (0..rows).step_by(100) {
        e.insert_many(&coll, (from..from + 100).map(|i| doc! { "_id": i, "v": i }).collect())
            .unwrap();
    }
    for source in 0..rows {
        e.put_vectors(&shadow, &DocId::Int64(source), &vectors(source)).unwrap();
    }
    [e.get_collection(db, name).unwrap(), shadow]
}

/// Whatever ends a collection, its purge is the same: vectors, a whole database, a stage that was not bound, and a name that
/// was moved to another collection.
#[test]
fn vectors_stages_and_whole_databases_go_in_the_order_of_the_file() {
    let (e, kept, _, _dir) = a_store(500);
    planned_as(&e, SMALL_PLANS);
    let [texts, its_vectors] = with_vectors(&e, "shop", "texts", 300);
    let [spare, spare_vectors] = with_vectors(&e, "spare", "texts", 200);
    let swapped = indexed(&e, "swapped");
    fill(&e, &swapped, &[], 500);
    let staged = |name| {
        let deadline = Hlc::new(crate::physical_now_ms() + 60_000, 0);
        let stage = e.begin_out_stage("shop", name, MergePolicy::Document, deadline, true).unwrap();
        let docs = (0..300i64).map(|i| doc! { "_id": i, "pad": "s".repeat(200) });
        e.insert_many(stage.stage_meta(), docs.collect()).unwrap();
        stage
    };
    let (bound, abandoned) = (staged("swapped"), staged("orders"));
    let its_stage = abandoned.stage_meta().id;
    in_the_file(&e);
    let mut before = rows(&e);
    let gone = [texts.id, its_vectors.id, spare.id, spare_vectors.id, swapped.id, its_stage];
    let planned = |id| {
        let mut order = InFileOrder::default();
        e.warm_planned_chunk(id, &mut order).unwrap().is_some() && order.planned() > 0
    };
    assert!(e.drop_collection("shop", "texts").unwrap());
    assert!(e.drop_database("spare").unwrap());
    e.bind_out_stage(bound).unwrap();
    assert!(e.abandon_out_stage(abandoned).unwrap());
    let mut theirs = 0;
    for id in gone {
        assert!(planned(id), "premise: {id} is large enough for a plan");
        theirs += before.remove(&id.0).expect("premise: it has rows").len();
    }
    // What a swap moved away is kept until an instant that a test does not wait for.
    let txn = e.begin_write(WriterHolder::Ddl).unwrap();
    txn.open_table(crate::tables::PURGE_NOT_BEFORE).unwrap().remove(swapped.id.0).unwrap();
    txn.commit().unwrap();
    assert_eq!(e.finish_purges_now().unwrap(), theirs);
    assert_eq!(changed(&before, &rows(&e)), BTreeMap::new());
    assert!(before.contains_key(&kept.id.0));
}

/// **The purge of a large collection reads each page once, however little is kept**, and hardly any in its holds: behind a
/// cache of a megabyte, for some seven of leaves.
#[test]
fn the_purge_of_a_large_collection_reads_each_page_once() {
    crate::capture::equivalence::not_in_this_test();
    let rows = 24_500;
    let (e, coll, _, dir) = a_store(rows);
    assert!(e.drop_collection("shop", "orders").unwrap());
    drop(e);
    let e = Engine::open_with_cache(&dir.path().join("kimmy.redb"), Some(1 << 20)).unwrap();
    let reads = || (BACKEND_CALLS.get()[0], METERED_CALLS.get()[0]);
    let before = reads();
    let (mut order, mut removed, mut planned) = (InFileOrder::default(), 0, 0);
    loop {
        let chunk = e.purge_step(coll.id, &mut order).unwrap();
        removed += chunk.rows;
        planned += usize::from(order.planned() >= crate::purge_order::LARGE);
        in_the_file(&e);
        if chunk.last {
            break;
        }
    }
    let (all, held) = (reads().0 - before.0, reads().1 - before.1);
    assert_eq!((removed, e.rows_under(coll.id).unwrap()), (rows * 2, 0));
    assert!(planned > 20, "premise: {planned} chunks of a plan");
    println!("{all} reads, {held} of them in the holds");
    assert!(all < 3_700 && held < 100, "{all} reads, {held} of them in the holds");
}

/// A small collection takes the chunks that it took without plans, and reads no more, behind the smallest cache there is.
#[test]
fn a_small_collection_costs_what_it_did() {
    crate::capture::equivalence::not_in_this_test();
    let cost = |how| {
        let (e, coll, _, dir) = a_store(3_000);
        assert!(e.drop_collection("shop", "orders").unwrap());
        drop(e);
        let e = Engine::open_with_cache(&dir.path().join("kimmy.redb"), Some(512 << 10)).unwrap();
        *e.purges.planned_as.lock() = how;
        let before = (BACKEND_CALLS.get()[0], METERED_CALLS.get()[0]);
        let done = purge(&e, coll.id, &mut InFileOrder::default());
        let reads = (BACKEND_CALLS.get()[0] - before.0, METERED_CALLS.get()[0] - before.1);
        (done, reads)
    };
    let (as_it_is, without) = (cost(None), cost(Some((1, Most { leaves: 0, ..MOST }))));
    println!("{as_it_is:?}, without a plan {without:?}");
    assert_eq!(as_it_is.0, (7, 6_000));
    assert_eq!(as_it_is.0, without.0);
    let (is, was) = (as_it_is.1, without.1);
    assert!(is.0 <= was.0 + was.0 / 20 && is.1 <= was.1 + 10, "{is:?} reads, and not {was:?}");
}
