//! A row that reaches a door and is not stored is named in the removal record of its transaction (O6).
//!
//! Where a row of a vector collection arrives and loses (it is lower than the set held, or it loses by its row stamp to
//! a row of its own set), the member says so: the refusal is named in the record of the transaction and the document,
//! with the row's key, stamp, rank and (an empty set) its whole body. A named refusal commits, and it is not progress of
//! a converge repair. Public API only.

use std::sync::Arc;
use std::time::Duration;

use bson::doc;
use kimmy_core::{
    ChunkSource, DocId, Hlc, MergePolicy, OplogEntry, ProviderConfig, RefusalCause, RemovalRecord,
    VectorConfig, VectorRecord,
};
use kimmy_storage::gc::RetentionPolicy;
use kimmy_storage::{
    ChangeEvent, CollectionMeta, Engine, SnapshotProgress, WalkScope, WatchOptions, WatchScope,
};
use std::path::Path;

fn config() -> VectorConfig {
    VectorConfig {
        fields: vec!["text".into()],
        provider: ProviderConfig::Byo {},
        dim: 4,
        metric: Default::default(),
        document_prefix: None,
        query_prefix: None,
        chunk: Default::default(),
    }
}

fn later() {
    std::thread::sleep(Duration::from_millis(10));
}

struct Member {
    engine: Arc<Engine>,
    _dir: tempfile::TempDir,
}

fn member() -> Member {
    let dir = tempfile::tempdir().unwrap();
    let engine = Arc::new(Engine::open(&dir.path().join("kimmy.redb")).unwrap());
    Member { engine, _dir: dir }
}

fn everything(e: &Engine) -> Vec<OplogEntry> {
    e.entries_for_peer(Hlc::ZERO, 10_000, WalkScope::Background).unwrap().entries
}

fn orders(e: &Engine) -> CollectionMeta {
    e.get_collection("shop", "orders").unwrap()
}

fn shadow(e: &Engine) -> CollectionMeta {
    e.vector_collection("shop", "orders").unwrap().expect("premise: a vector collection")
}

fn one() -> DocId {
    DocId::Int64(1)
}

fn key(chunk: u32) -> DocId {
    VectorRecord::id(&ChunkSource::from(&one()), chunk)
}

fn texts(e: &Engine) -> Vec<String> {
    e.get_vectors(&shadow(e), &one()).unwrap().into_iter().map(|r| r.text).collect()
}

fn set_of(m: &Member, chunks: &[(u32, &str)]) {
    let read = m.engine.read_source(&orders(&m.engine), &one(), &[]).unwrap().expect("premise");
    let set = m.engine.new_vector_set();
    let records: Vec<VectorRecord> = chunks
        .iter()
        .map(|(chunk, text)| {
            let empty = text.is_empty();
            VectorRecord {
                source: one(),
                chunk: *chunk,
                source_hlc: read.stamp.hlc,
                source_node: read.stamp.node,
                source_epoch: read.stamp.epoch,
                source_lives: Vec::new(),
                marker: false,
                set,
                vector: if empty { Vec::new() } else { vec![*chunk as f32, 1.0, 0.0, 0.0] },
                text: (*text).to_string(),
                config: Some(7),
                source_oldest: read.oldest,
                text_fp: Some([9; 16]),
            }
        })
        .collect();
    assert_eq!(m.engine.put_vectors(&shadow(&m.engine), &one(), &records).unwrap(), chunks.len());
}

fn vector_entries_of(m: &Member) -> Vec<OplogEntry> {
    let id = shadow(&m.engine).id;
    everything(&m.engine)
        .into_iter()
        .filter(|e| e.collection == id && e.stamp.node == m.engine.node_id())
        .collect()
}

fn records(e: &Engine) -> Vec<RemovalRecord> {
    e.vector_removals().unwrap()
}

/// Z holds the document and the higher set (Y's one chunk). X holds a lower set `lower`, and has not told Z.
fn z_holds_the_higher_set(lower: &[(u32, &str)]) -> (Member, Member, Member) {
    let x = member();
    x.engine.create_collection_with_policy("shop", "orders", MergePolicy::Document, None).unwrap();
    x.engine.configure_vectors("shop", "orders", config()).unwrap();
    x.engine.insert(&orders(&x.engine), doc! { "_id": 1i64, "text": "the text" }).unwrap();
    let (y, z) = (member(), member());
    y.engine.apply_batch(&everything(&x.engine)).unwrap();
    z.engine.apply_batch(&everything(&x.engine)).unwrap();
    later();
    set_of(&x, lower);
    later();
    set_of(&y, &[(0, "y zero")]);
    z.engine.apply_batch(&vector_entries_of(&y)).unwrap();
    assert_eq!(texts(&z.engine), ["y zero"], "premise: Z holds the higher set");
    assert_eq!(records(&z.engine).len(), 0, "premise: nothing was removed, nothing refused yet");
    (x, y, z)
}

fn refused_ids(record: &RemovalRecord) -> Vec<DocId> {
    let mut ids: Vec<DocId> = record.removal.refused.iter().map(|row| row.id.clone()).collect();
    ids.sort_by_key(|id| id.to_string());
    ids
}

// -- RW-20 (a), (e): the entry door ---------------------------------------------------------------------------

#[test]
fn a_set_of_two_rows_lower_than_the_set_held_is_named_by_entry_once() {
    let (x, _y, z) = z_holds_the_higher_set(&[(0, "x zero"), (1, "x one")]);
    let xs = vector_entries_of(&x);
    z.engine.apply_batch(&xs).unwrap();
    assert_eq!(texts(&z.engine), ["y zero"], "premise: the lower set is not stored");
    let held = records(&z.engine);
    assert_eq!(held.len(), 1, "CLAIM: one record for the document: {held:?}");
    assert_eq!(
        (refused_ids(&held[0]), held[0].removal.rows.len()),
        (vec![key(0), key(1)], 0),
        "CLAIM: both refused rows are named, and nothing is named as removed"
    );
    for row in &held[0].removal.refused {
        let entry =
            xs.iter().find(|e| e.doc_id.as_ref() == Some(&row.id)).expect("the entry it names");
        assert_eq!(
            (row.cause, row.stamp),
            (RefusalCause::LowerThanTheSetHeld, entry.stamp),
            "CLAIM: each names its cause and the stamp it arrived under"
        );
    }
    // The same entries again: they are in the log already, and the first name is enough.
    z.engine.apply_batch(&xs).unwrap();
    assert_eq!(
        records(&z.engine).len(),
        1,
        "CLAIM: a second arrival of the same entries names nothing more"
    );
}

// -- RW-20 (c): a page, and a converge, whose every row is refused ------------------------------------------------

fn by_a_page(to: &Member, from: &Member, converging: bool) -> kimmy_storage::SnapshotApplied {
    let id = shadow(&from.engine).id;
    let mut progress = if converging {
        SnapshotProgress::of_collection_converging(id, from.engine.version_vector().unwrap())
    } else {
        SnapshotProgress::of_collection(id)
    };
    let mut total = kimmy_storage::SnapshotApplied::default();
    for _ in 0..8 {
        if progress.is_complete() {
            break;
        }
        let page = from.engine.snapshot_page(progress.after().cloned(), progress.scope()).unwrap();
        let applied =
            to.engine.apply_snapshot_page(from.engine.node_id(), &mut progress, &page).unwrap();
        total.applied += applied.applied;
        total.created += applied.created;
        total.applied_at_cut += applied.applied_at_cut;
        total.created_at_cut += applied.created_at_cut;
    }
    assert!(progress.is_complete(), "premise: the pages end");
    total
}

#[test]
fn a_page_whose_every_row_is_refused_commits_its_names() {
    let (x, _y, z) = z_holds_the_higher_set(&[(0, "x zero"), (1, "x one")]);
    by_a_page(&z, &x, false);
    let held = records(&z.engine);
    assert_eq!(
        held.iter().map(refused_ids).collect::<Vec<_>>(),
        vec![vec![key(0), key(1)]],
        "CLAIM: the page committed, and its refusals are named in one record: {held:?}"
    );
}

#[test]
fn a_converge_whose_every_row_is_refused_names_them_and_counts_no_progress() {
    let (x, _y, z) = z_holds_the_higher_set(&[(0, "x zero"), (1, "x one")]);
    let counts = by_a_page(&z, &x, true);
    let held = records(&z.engine);
    assert_eq!(
        held.iter().map(refused_ids).collect::<Vec<_>>(),
        vec![vec![key(0), key(1)]],
        "CLAIM: the converge committed, and its refusals are named: {held:?}"
    );
    assert_eq!(
        (counts.applied, counts.applied_at_cut, counts.created, counts.created_at_cut),
        (0, 0, 0, 0),
        "CLAIM: a named refusal is not progress of the repair"
    );
}

// -- RW-20 (f): an empty set is kept whole, at every door --------------------------------------------------------

fn an_empty_set_is_refused(door: impl FnOnce(&Member, &Member)) {
    let (x, _y, z) = z_holds_the_higher_set(&[(0, "")]);
    door(&z, &x);
    let held = records(&z.engine);
    assert_eq!(held.len(), 1, "CLAIM: one record: {held:?}");
    let row = &held[0].removal.refused[0];
    let whole = row.empty_set.as_ref().expect("CLAIM: a refused empty set is kept whole");
    assert_eq!(
        (row.id.clone(), whole.config, whole.text_fp, whole.is_empty_set()),
        (key(0), Some(7), Some([9; 16]), true),
        "CLAIM: with its fingerprints, so the owner's empty set later reads as current"
    );
}

#[test]
fn an_empty_set_refused_by_entry_is_kept_whole() {
    an_empty_set_is_refused(|z, x| {
        z.engine.apply_batch(&vector_entries_of(x)).unwrap();
    });
}

#[test]
fn an_empty_set_refused_by_a_page_is_kept_whole() {
    an_empty_set_is_refused(|z, x| {
        by_a_page(z, x, false);
    });
}

#[test]
fn an_empty_set_refused_by_a_converge_is_kept_whole() {
    an_empty_set_is_refused(|z, x| {
        by_a_page(z, x, true);
    });
}

// -- RW-31: retention of names, by the record's time and not the row's -----------------------------------------------

#[test]
fn retention_takes_a_record_of_names_by_its_own_time_and_keeps_the_one_above() {
    let (x, _y, z) = z_holds_the_higher_set(&[(0, "x zero"), (1, "x one")]);
    z.engine.apply_batch(&vector_entries_of(&x)).unwrap();
    let record = records(&z.engine).remove(0);
    z.engine.collect_garbage_at(record.time.wall_ms, RetentionPolicy::new(0, 0)).unwrap();
    assert_eq!(
        records(&z.engine).len(),
        1,
        "CLAIM: the cutoff is not above the record's time: it stays"
    );
    z.engine.collect_garbage_at(record.time.wall_ms + 1_000, RetentionPolicy::new(0, 0)).unwrap();
    assert_eq!(records(&z.engine).len(), 0, "CLAIM: past its time it goes");
}

// -- RW-33 (record leg): a refusal of history is struck, not named ---------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_set_made_from_text_a_drop_ended_is_refused_and_not_named() {
    let x = member();
    x.engine.create_collection_with_policy("shop", "orders", MergePolicy::Document, None).unwrap();
    x.engine.configure_vectors("shop", "orders", config()).unwrap();
    x.engine.insert(&orders(&x.engine), doc! { "_id": 1i64, "text": "the text" }).unwrap();
    let z = member();
    z.engine.apply_batch(&everything(&x.engine)).unwrap();
    later();
    // Z drops the collection and makes it again, with its vectors: its bound is now above the document's first write.
    z.engine.drop_collection("shop", "orders").unwrap();
    let purger = tokio::spawn(Arc::clone(&z.engine).run_drop_purger());
    let started = std::time::Instant::now();
    while z
        .engine
        .create_collection_with_policy("shop", "orders", MergePolicy::Document, None)
        .is_err()
    {
        assert!(started.elapsed() < Duration::from_secs(30), "premise: the drop is purged");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    purger.abort();
    z.engine.configure_vectors("shop", "orders", config()).unwrap();
    later();
    // X, which has not heard of the drop, makes a set from the document it holds: stamped after the drop, made from text
    // the drop ended.
    set_of(&x, &[(0, "x zero")]);
    let refused = z.engine.vector_source_refusals();
    z.engine.apply_batch(&vector_entries_of(&x)).unwrap();
    assert!(
        z.engine.vector_source_refusals() > refused,
        "premise: the set was refused for the text it was made from"
    );
    assert_eq!(
        records(&z.engine).len(),
        0,
        "CLAIM: a refusal of history names nothing: it has nothing to put back"
    );
}

// -- Rewind legs for refusal records ----------------------------------------------------------------------------------

/// Z's store after a backup, a restore and a rewind to `until`: the texts it holds of the document's vectors.
fn texts_after_a_rewind(z: &Member, until: Hlc) -> Vec<String> {
    let mut backup = Vec::new();
    z.engine.backup_to(&mut backup, WalkScope::Request).expect("premise: a backup");
    let dir = tempfile::tempdir().unwrap();
    let path: &Path = &dir.path().join("kimmy.redb");
    kimmy_storage::backup::restore(path, &mut backup.as_slice()).expect("premise: a restore");
    {
        let store = Engine::open(path).expect("premise: the restored store opens");
        store.rewind_to(until).expect("premise: the rewind answers");
    }
    texts(&Engine::open(path).expect("premise: the store opens after the rewind"))
}

#[test]
fn a_rewind_after_a_refusal_does_not_put_back_the_refused_set() {
    let (x, _y, z) = z_holds_the_higher_set(&[(0, "x zero"), (1, "x one")]);
    z.engine.apply_batch(&vector_entries_of(&x)).unwrap();
    later();
    let after_the_refusal = records(&z.engine)[0].time;
    assert_eq!(
        texts_after_a_rewind(&z, after_the_refusal),
        ["y zero"],
        "CLAIM: the refused rows are in the log, and the rewind does not put them back over the higher set"
    );
}

#[test]
#[ignore = "rewind does not yet read refusal records"]
fn a_rewind_to_a_time_between_the_two_sets_restores_the_one_that_was_refused() {
    let (x, y, z) = z_holds_the_higher_set(&[(0, "x zero"), (1, "x one")]);
    let xs = vector_entries_of(&x);
    let ys = vector_entries_of(&y);
    z.engine.apply_batch(&xs).unwrap();
    let between = xs.iter().map(|e| e.stamp.hlc).max().unwrap();
    assert!(ys.iter().all(|e| e.stamp.hlc > between), "premise: Y's set is above X's");
    assert_eq!(
        texts_after_a_rewind(&z, between),
        ["x zero", "x one"],
        "CLAIM: at a time before Y's set the refused set was the one held"
    );
}

// -- the guards that a name is only a name -----------------------------------------------------------------------------

/// The same write at the same stamp is not a loser: it is the winner again, and names nothing.
#[test]
fn the_same_write_again_is_not_named() {
    let (_x, y, z) = z_holds_the_higher_set(&[(0, "x zero")]);
    z.engine.apply_batch(&vector_entries_of(&y)).unwrap();
    assert_eq!(texts(&z.engine), ["y zero"], "premise: Z holds Y's set");
    assert_eq!(
        records(&z.engine).len(),
        0,
        "CLAIM: the row held at its own stamp is the same write: nothing is refused, nothing is named"
    );
}

/// The same, by a page and a converge: a page brings the row Z already holds at its own stamp.
#[test]
fn the_same_write_again_by_a_page_or_a_converge_is_not_named() {
    for converging in [false, true] {
        let (_x, y, z) = z_holds_the_higher_set(&[(0, "x zero")]);
        by_a_page(&z, &y, converging);
        assert_eq!(texts(&z.engine), ["y zero"], "premise: Z holds Y's set");
        assert_eq!(
            records(&z.engine).len(),
            0,
            "CLAIM: the row held at its own stamp is the same write, and is named by no door (converging: {converging})"
        );
    }
}

/// A refusal changes no read, so it ends no stream: only a key left empty does.
#[test]
fn a_named_refusal_ends_no_stream() {
    let (x, _y, z) = z_holds_the_higher_set(&[(0, "x zero"), (1, "x one")]);
    let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
    let ended = rt.block_on(async {
        let mut stream = z
            .engine
            .watch(WatchScope::Collection(shadow(&z.engine).id), WatchOptions::default())
            .expect("premise: the vector collection's stream opens");
        while tokio::time::timeout(Duration::from_millis(300), stream.next(&z.engine)).await.is_ok()
        {
        }
        z.engine.apply_batch(&vector_entries_of(&x)).unwrap();
        let mut ended = false;
        while let Ok(Some(event)) =
            tokio::time::timeout(Duration::from_millis(600), stream.next(&z.engine)).await
        {
            ended |= matches!(event, ChangeEvent::Invalidate { .. });
        }
        ended
    });
    assert_eq!(records(&z.engine).len(), 1, "premise: the refusal was named");
    assert!(!ended, "CLAIM: a refusal removed no key, so the stream is not ended");
}
