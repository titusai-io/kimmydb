//! A collection is found by its id with one point read, whatever the number of collections, and the row found is the
//! one of the id asked for in the snapshot that was asked (`crate::collection_names`).
//!
//! Beside these, every commit any test of this crate makes is held to the invariant
//! (`CollectionNames::assert_is_the_catalogue`), so the routes that change the catalogue (a client's change, a
//! replicated one, a page, a swap, a database's drop, a sweep) are held to it by the tests that take them.

use std::collections::HashMap;
use std::sync::Arc;

use bson::doc;
use kimmy_core::vector_meta::{ChunkConfig, Metric, ProviderConfig, VectorConfig};
use kimmy_core::{CollectionId, Hlc, MergePolicy, OpKind};
use redb::ReadableTable;

use crate::collection_names::{Kept, row_reads, seam};
use crate::register_detector::commit_hooks;
use crate::{CollectionMeta, Engine, WalkScope, physical_now_ms, tables};

fn engine() -> (Engine, tempfile::TempDir) {
    let dir = tempfile::tempdir().unwrap();
    (Engine::open(&dir.path().join("kimmy.redb")).unwrap(), dir)
}

fn byo() -> VectorConfig {
    VectorConfig {
        fields: vec!["title".into()],
        provider: ProviderConfig::Byo {},
        dim: 4,
        metric: Metric::Cosine,
        document_prefix: None,
        query_prefix: None,
        chunk: ChunkConfig::default(),
    }
}

fn summaries() -> kimmy_core::SummaryConfig {
    kimmy_core::SummaryConfig {
        group_by: None,
        order_by: None,
        fields: None,
        instructions: None,
        output_schema: None,
        provider: kimmy_core::SummaryProviderConfig::OpenAi {
            model: "m".into(),
            endpoint: None,
            api_key_env: "OPENAI_API_KEY".into(),
            max_output_tokens: None,
        },
        compaction: Default::default(),
    }
}

/// What `ask` answers, and the catalogue rows the lookups in it decoded.
fn counted<T>(ask: impl FnOnce() -> T) -> (T, u64) {
    let before = row_reads::on_this_thread();
    let answer = ask();
    (answer, row_reads::on_this_thread() - before)
}

/// Each entry in the oplog costs at most one catalogue row to place, and an entry of a collection dropped since costs none,
/// with four collections or with eighty. Rows are counted, not time.
#[test]
fn an_entry_is_placed_with_one_row_however_many_collections_there_are() {
    let rows_read = |others: usize| {
        let (e, _d) = engine();
        // On both sides of the ones asked for in the catalogue's order, so a walk from either end would meet them.
        for i in 0..others {
            let side = if i % 2 == 0 { "a" } else { "z" };
            e.create_collection("app", &format!("{side}{i:04}")).unwrap();
        }
        let kept = e.create_collection("app", "kept").unwrap();
        let gone = e.create_collection("app", "m_gone").unwrap();
        for i in 0..10 {
            e.insert(&kept, doc! { "_id": i }).unwrap();
            e.insert(&gone, doc! { "_id": i }).unwrap();
        }
        e.drop_collection("app", "m_gone").unwrap();
        let entries = e.read_oplog_from(Hlc::ZERO, 10_000, WalkScope::Background).unwrap();
        let of = |id: CollectionId| {
            let mine: Vec<_> =
                entries.iter().filter(|x| x.kind == OpKind::Insert && x.collection == id).collect();
            assert_eq!(mine.len(), 10, "premise: its entries are in the log");
            counted(|| {
                mine.iter().filter(|x| e.collection_by_id(x.collection).unwrap().is_some()).count()
            })
        };
        assert!(e.collection_by_id(kept.id).unwrap().is_some_and(|row| row.name == "kept"));
        (of(kept.id), of(gone.id))
    };
    for others in [2, 78] {
        assert_eq!(rows_read(others), ((10, 10), (0, 0)), "with {others} other collections");
    }
}

/// The reads change streams and webhooks make for each entry are held to the same: one row for a document entry's
/// event, for a report of a loss record's collection, and for what the register says of the entry.
#[test]
fn what_a_stream_and_a_webhook_read_for_an_entry_is_one_row_too() {
    let (e, _d) = engine();
    for i in 0..60 {
        e.create_collection("app", &format!("a{i:04}")).unwrap();
    }
    let kept = e.create_collection("app", "kept").unwrap();
    e.insert(&kept, doc! { "_id": 1 }).unwrap();
    let entry = e.read_oplog_from(Hlc::ZERO, 10_000, WalkScope::Background).unwrap().pop().unwrap();
    assert_eq!(entry.kind, OpKind::Insert, "premise: the document's entry");
    let (shown, rows) = counted(|| e.shown_for_delivery(&entry, None).unwrap());
    assert!(shown.shown.is_some(), "the event is shown");
    assert_eq!(rows, 1, "a webhook's event");
    assert_eq!(counted(|| e.served_of(kept.id, None).unwrap()).1, 1, "a stream's scope");
    assert_eq!(counted(|| e.conflict_report(&entry).unwrap()).1, 1, "a conflict's report");
}

/// Dropped, an id finds nothing; created again, the id is the same and finds the new life.
#[test]
fn an_id_finds_the_life_that_stands() {
    let (e, _d) = engine();
    let first = e.create_collection("app", "orders").unwrap();
    let other = e.create_collection("app", "other").unwrap();
    assert_eq!(e.collection_by_id(first.id).unwrap().unwrap().created, first.created);
    e.drop_collection("app", "orders").unwrap();
    assert!(e.collection_by_id(first.id).unwrap().is_none(), "dropped");
    let second = e.create_collection("app", "orders").unwrap();
    assert_eq!(second.id, first.id, "premise: an id is derived from its name");
    assert!(second.created > first.created);
    assert_eq!(e.collection_by_id(first.id).unwrap().unwrap().created, second.created);
    assert_eq!(e.collection_by_id(other.id).unwrap().unwrap().name, "other");
}

/// A snapshot opened before a drop still holds the collection, and the name is gone from memory by the time it is
/// looked for: the snapshot answers. So it does for a drop and a creation again: the life it holds is the first one.
#[test]
fn a_snapshot_from_before_a_drop_answers_for_itself() {
    for again in [false, true] {
        let (e, _d) = engine();
        for i in 0..5 {
            e.create_collection("app", &format!("a{i}")).unwrap();
        }
        let orders = e.create_collection("app", "orders").unwrap();
        seam::after_the_snapshot(move |e| {
            e.drop_collection("app", "orders").unwrap();
            if again {
                e.create_collection("app", "orders").unwrap();
            }
        });
        let found = e.collection_by_id(orders.id).unwrap().expect("it stands in the snapshot");
        assert_eq!((found.name.as_str(), found.created), ("orders", orders.created));
        // The next lookup's snapshot is after the drop, and nothing is walked for it.
        let (now, rows) = counted(|| e.collection_by_id(orders.id).unwrap());
        assert_eq!((now.is_some(), rows), (again, u64::from(again)));
    }
}

/// The other way round: a creation the snapshot does not hold is not found in it, and no other row is.
#[test]
fn a_snapshot_from_before_a_creation_does_not_find_it() {
    let (e, _d) = engine();
    e.create_collection("app", "a").unwrap();
    seam::after_the_snapshot(|e| {
        e.create_collection("app", "orders").unwrap();
    });
    let id = CollectionId::derive("app", "orders");
    let (found, rows) = counted(|| e.collection_by_id(id).unwrap());
    assert_eq!((found.is_some(), rows), (false, 0));
    assert!(e.collection_by_id(id).unwrap().is_some());
}

/// The count is taken before the snapshot is opened, for every reader (`CollectionNames::read`): a drop that lands between the
/// two leaves a snapshot without the collection. Taken after it, the count would call the snapshot current, and the collection
/// it holds would be reported missing.
#[test]
fn a_drop_between_the_count_and_the_snapshot_is_answered_for_the_snapshot() {
    let (e, _d) = engine();
    let e = Arc::new(e);
    let id = e.create_collection("app", "orders").unwrap().id;
    seam::between_the_count_and_the_snapshot({
        let e = Arc::clone(&e);
        move || assert!(e.drop_collection("app", "orders").unwrap())
    });
    let read = e.newest_read().unwrap();
    let rows = read.open_table(tables::COLLECTIONS).unwrap();
    let stands = rows.get(("app", "orders")).unwrap().is_some();
    assert_eq!(e.row_by_id_in(&rows, read.seen(), id).unwrap().is_some(), stands);
    assert!(e.collection_by_id(id).unwrap().is_none(), "premise: dropped");
}

/// From the instant a commit is visible, before the writer is let go or anything is published, what it created is found and
/// what it turned on is reported: a worker woken by another write meets such an entry in the log.
#[test]
fn a_commit_is_never_seen_before_its_names() {
    let (e, _d) = engine();
    let e = Arc::new(e);
    let seen = Arc::new(parking_lot::Mutex::new(Vec::new()));
    let id = CollectionId::derive("app", "orders");
    {
        let (e, seen) = (Arc::clone(&e), Arc::clone(&seen));
        commit_hooks::after_each_commit(move || {
            let row = e.collection_by_id(id).unwrap();
            seen.lock().push((
                row.is_some(),
                row.is_some_and(|row| row.vector.is_some()),
                e.may_concern_vectors(id),
            ));
        });
    }
    e.create_collection("app", "orders").unwrap();
    e.configure_vectors("app", "orders", byo()).unwrap();
    e.drop_collection("app", "orders").unwrap();
    commit_hooks::clear();
    let seen = seen.lock().clone();
    assert!(
        seen.iter().any(|(stands, on, _)| *stands && !on),
        "premise: a commit of each: {seen:?}"
    );
    assert!(seen.iter().any(|(_, on, _)| *on), "premise: {seen:?}");
    assert!(seen.iter().any(|(stands, ..)| !stands), "premise: {seen:?}");
    assert!(
        seen.first().is_some_and(|(stands, ..)| *stands),
        "the creation's own commit: {seen:?}"
    );
    for (_, on, may) in &seen {
        assert!(*may || !on, "a configuration that is visible is reported: {seen:?}");
    }
}

/// A replacing `$out` changes which collection a name answers from, and no id's collection: each physical is found under its
/// own id while it stands, and the replaced one is not found at all once the swap buried it.
#[test]
fn a_swap_moves_no_id_to_another_collection() {
    let (e, _d) = engine();
    let orders = e.create_collection("app", "orders").unwrap();
    e.insert(&orders, doc! { "_id": 1, "v": "old" }).unwrap();
    let deadline = Hlc::new(physical_now_ms() + 60_000, 0);
    let mut before: Option<CollectionMeta> = None;
    for _ in 0..2 {
        let pending =
            e.begin_out_stage("app", "orders", MergePolicy::Document, deadline, true).unwrap();
        let stage = pending.stage_meta().clone();
        assert_eq!(e.collection_by_id(stage.id).unwrap().unwrap().name, stage.name);
        assert_eq!(e.collection_by_id(orders.id).unwrap().is_some(), before.is_none());
        e.bind_out_stage(pending).unwrap();
        let served = e.resolve("app", "orders").unwrap();
        assert_eq!(served.meta.id, stage.id, "premise: the name answers from the stage");
        assert_eq!(e.collection_by_id(stage.id).unwrap().unwrap().name, stage.name);
        for gone in std::iter::once(orders.id).chain(before.as_ref().map(|b| b.id)) {
            let (found, rows) = counted(|| e.collection_by_id(gone).unwrap());
            assert_eq!((found.is_none(), rows), (true, 0), "what the swap replaced");
        }
        before = Some(stage);
    }
    // The logical drop ends the physical that serves the name, and a new life of the name is found under its own id.
    e.drop_collection("app", "orders").unwrap();
    assert!(e.collection_by_id(before.unwrap().id).unwrap().is_none());
    let life = e.create_collection("app", "orders").unwrap();
    assert_eq!(e.collection_by_id(life.id).unwrap().unwrap().name, life.name);
}

/// What the background workers ask before they read anything, through each change of a configuration, a restart, and a
/// drop; and it reads no row.
#[test]
fn a_worker_is_told_which_collections_use_its_feature() {
    let (e, dir) = engine();
    let plain = e.create_collection("app", "plain").unwrap().id;
    let docs = e.create_collection("app", "docs").unwrap().id;
    let vectors_of =
        |name: &str| CollectionId::derive("app", &kimmy_core::vector_meta::shadow_name(name));
    let summaries_of =
        |name: &str| CollectionId::derive("app", &kimmy_core::summary_meta::shadow_name(name));
    let told = |e: &Engine, id| {
        let (told, rows) = counted(|| (e.may_concern_vectors(id), e.may_concern_summaries(id)));
        assert_eq!(rows, 0, "answered from memory");
        told
    };
    assert_eq!((told(&e, plain), told(&e, docs)), ((false, false), (false, false)));
    e.configure_vectors("app", "docs", byo()).unwrap();
    e.configure_summaries("app", "docs", summaries()).unwrap();
    assert!(e.collection_by_id(vectors_of("docs")).unwrap().is_some(), "premise");
    let on = |e: &Engine| {
        assert_eq!(told(e, docs), (true, true));
        assert_eq!(told(e, plain), (false, false), "another collection's configuration");
        assert_eq!(
            told(e, vectors_of("docs")),
            (false, false),
            "the embedding worker's own output"
        );
        assert!(told(e, summaries_of("docs")).1, "a peer's write of a summary heals it here");
    };
    on(&e);
    drop(e);
    let e = Engine::open(&dir.path().join("kimmy.redb")).unwrap();
    on(&e);
    e.disable_vectors("app", "docs", false).unwrap();
    assert_eq!(told(&e, docs), (false, true));
    e.disable_summaries("app", "docs", true).unwrap();
    assert_eq!(told(&e, docs), (false, false));
    e.configure_vectors("app", "docs", byo()).unwrap();
    assert_eq!(told(&e, docs), (true, false));
    e.drop_collection("app", "docs").unwrap();
    assert_eq!(told(&e, docs), (false, false), "dropped");
    e.create_collection("app", "docs").unwrap();
    assert_eq!(told(&e, docs), (false, false), "a new life has no configuration of the last");
}

/// A member that learns of the catalogue from another keeps it as its own changes would: creations, configurations and
/// drops applied from the log.
#[test]
fn a_replicated_catalogue_is_kept_as_a_local_one_is() {
    let ((a, _da), (b, _db)) = (engine(), engine());
    let orders = a.create_collection("app", "orders").unwrap();
    a.create_collection("app", "other").unwrap();
    a.configure_vectors("app", "orders", byo()).unwrap();
    let mut applied = 0;
    let mut catch_up = || {
        let log = a.read_oplog_from(Hlc::ZERO, 10_000, WalkScope::Background).unwrap();
        b.apply_batch(&log[applied..]).unwrap();
        applied = log.len();
    };
    catch_up();
    assert_eq!(b.collection_by_id(orders.id).unwrap().unwrap().name, "orders");
    assert!(b.may_concern_vectors(orders.id));
    a.drop_collection("app", "orders").unwrap();
    catch_up();
    assert_eq!(counted(|| b.collection_by_id(orders.id).unwrap().is_none()), (true, 0));
    assert!(!b.may_concern_vectors(orders.id));
    a.create_collection("app", "orders").unwrap();
    catch_up();
    assert!(b.collection_by_id(orders.id).unwrap().unwrap().vector.is_none());
}

/// What is kept says where to look and is never the answer: a name kept for an id whose row carries another id finds
/// nothing, and not the collection of that name.
#[test]
fn a_name_kept_for_the_wrong_id_finds_no_other_collection() {
    let (e, _d) = engine();
    let other = e.create_collection("app", "other").unwrap();
    let id = CollectionId::derive("app", "orders");
    e.collection_names.announce(&HashMap::from([(id, Kept::of(&other))]));
    let (found, rows) = counted(|| e.collection_by_id(id).unwrap());
    assert_eq!((found.is_none(), rows), (true, 1), "the row was read, and turned down");
    assert_eq!(e.collection_by_id(other.id).unwrap().unwrap().id, other.id);
}
