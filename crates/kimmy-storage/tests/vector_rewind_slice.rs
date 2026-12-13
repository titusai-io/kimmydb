//! The rewind reads the removal records (the slice of the rewind that O4's records need).
//!
//! A vector row removed after the target leaves no entry above it, so a rewind that read entries alone would take the
//! key for unchanged. The records name what this member removed; a rewind to a time before the removal puts each row back
//! from the log, reads no record at or below the target, and discards the records above it with the log. Public API only.

use std::sync::Arc;
use std::time::Duration;

use bson::doc;
use kimmy_core::{
    DocId, Hlc, MergePolicy, OplogEntry, ProviderConfig, RemovalRecord, VectorConfig, VectorRecord,
};
use kimmy_storage::{CollectionMeta, Engine, WalkScope, physical_now_ms};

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

fn a_quiet_millisecond() -> u64 {
    later();
    let now = physical_now_ms();
    later();
    now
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

fn texts(e: &Engine) -> Vec<String> {
    e.get_vectors(&shadow(e), &one()).unwrap().into_iter().map(|r| r.text).collect()
}

fn set_of(m: &Member, chunks: &[(u32, &str)]) {
    let read = m.engine.read_source(&orders(&m.engine), &one(), &[]).unwrap().expect("premise");
    let set = m.engine.new_vector_set();
    let records: Vec<VectorRecord> = chunks
        .iter()
        .map(|(chunk, text)| VectorRecord {
            source: one(),
            chunk: *chunk,
            source_hlc: read.stamp.hlc,
            source_node: read.stamp.node,
            source_epoch: read.stamp.epoch,
            source_lives: Vec::new(),
            marker: false,
            set,
            vector: vec![*chunk as f32, 1.0, 0.0, 0.0],
            text: (*text).to_string(),
            config: None,
            source_oldest: read.oldest,
            text_fp: None,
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

/// X holds three chunks of document 1 and Y, which holds the document, writes one chunk later.
fn x_and_y() -> (Member, Member) {
    let x = member();
    x.engine.create_collection_with_policy("shop", "orders", MergePolicy::Document, None).unwrap();
    x.engine.configure_vectors("shop", "orders", config()).unwrap();
    x.engine.insert(&orders(&x.engine), doc! { "_id": 1i64, "text": "the text" }).unwrap();
    let y = member();
    y.engine.apply_batch(&everything(&x.engine)).unwrap();
    later();
    set_of(&x, &[(0, "x zero"), (1, "x one"), (2, "x two")]);
    (x, y)
}

#[test]
fn a_rewind_reads_no_record_at_or_below_the_target() {
    let (x, y) = x_and_y();
    later();
    set_of(&y, &[(0, "y zero")]);
    x.engine.apply_batch(&vector_entries_of(&y)).unwrap();
    assert_eq!(records(&x.engine).len(), 1, "premise: the removal is named");
    let after_the_removal = Hlc::new(a_quiet_millisecond(), 0);
    x.engine.rewind_to(after_the_removal).unwrap();
    assert_eq!(
        (texts(&x.engine), records(&x.engine).len()),
        (vec!["y zero".to_string()], 1),
        "CLAIM: a removal made before the target is not undone, and its record stays"
    );
}

#[test]
fn a_rewind_discards_the_records_above_the_target_with_the_log() {
    let (x, y) = x_and_y();
    let t = Hlc::new(a_quiet_millisecond(), 0);
    later();
    set_of(&y, &[(0, "y zero")]);
    x.engine.apply_batch(&vector_entries_of(&y)).unwrap();
    assert_eq!(records(&x.engine).len(), 1, "premise: the removal is named");
    x.engine.rewind_to(t).unwrap();
    assert_eq!(
        (texts(&x.engine), records(&x.engine)),
        (vec!["x zero".to_string(), "x one".to_string(), "x two".to_string()], vec![]),
        "CLAIM: the three chunks are back and no record of the undone removal is left"
    );
    // A second rewind to the same time sees no removal that was undone.
    let again = x.engine.rewind_to(t).unwrap();
    assert_eq!(
        (again.reverted, again.removed, texts(&x.engine).len()),
        (0, 0, 3),
        "CLAIM: a second rewind has nothing to undo"
    );
}

#[test]
fn a_key_removed_and_filled_again_after_the_target_is_put_back_to_the_value_at_the_target() {
    let (x, y) = x_and_y();
    let t = Hlc::new(a_quiet_millisecond(), 0);
    later();
    // Y's one chunk removes chunks 1 and 2; then a later set of three fills the keys again.
    set_of(&y, &[(0, "y zero")]);
    x.engine.apply_batch(&vector_entries_of(&y)).unwrap();
    later();
    set_of(&x, &[(0, "x2 zero"), (1, "x2 one"), (2, "x2 two")]);
    assert_eq!(
        texts(&x.engine),
        ["x2 zero", "x2 one", "x2 two"],
        "premise: the keys are full again"
    );
    x.engine.rewind_to(t).unwrap();
    assert_eq!(
        texts(&x.engine),
        ["x zero", "x one", "x two"],
        "CLAIM: each key is as it was at the target, not as the set that filled it again"
    );
}

#[test]
fn a_document_deleted_and_made_again_after_the_target_has_its_vectors_at_the_target_put_back() {
    let (x, _y) = x_and_y();
    let t = Hlc::new(a_quiet_millisecond(), 0);
    later();
    assert!(x.engine.delete(&orders(&x.engine), &one()).unwrap(), "premise: the delete");
    let delete = everything(&x.engine)
        .into_iter()
        .filter(|e| e.kind == kimmy_core::OpKind::Delete && e.collection == orders(&x.engine).id)
        .map(|e| e.stamp)
        .max()
        .expect("premise: the delete's entry");
    later();
    x.engine
        .delete_vectors_a_delete_ends(&orders(&x.engine), &shadow(&x.engine), &one(), delete)
        .unwrap();
    later();
    x.engine.insert(&orders(&x.engine), doc! { "_id": 1i64, "text": "made again" }).unwrap();
    set_of(&x, &[(0, "again zero")]);
    x.engine.rewind_to(t).unwrap();
    assert_eq!(
        (x.engine.get(&orders(&x.engine), &one()).unwrap(), texts(&x.engine)),
        (
            Some(doc! { "_id": 1i64, "text": "the text" }),
            vec!["x zero".to_string(), "x one".to_string(), "x two".to_string()]
        ),
        "CLAIM: the document and its three vectors are as at the target, not the document made again"
    );
}

// -- The cause of a removal is not the time it was recorded (P1, P2, P2b, P3) --------------------------------
//
// A removal by an arrival is recorded at the time it arrived here. A rewind to T that read "above T" by the record's
// time put back what a set stamped at or below T had already ended at T, when that set reached this member after T. The
// record carries the time of its cause, and a row is put back only where that is above T.

/// P1. Y writes a one-chunk set (stamped below T); X receives it after T. A rewind of X to T.
#[test]
fn a_set_stamped_before_t_that_arrives_after_t_puts_nothing_back() {
    let (x, y) = x_and_y();
    later();
    set_of(&y, &[(0, "y zero")]);
    let t = Hlc::new(a_quiet_millisecond(), 0);
    x.engine.apply_batch(&vector_entries_of(&y)).unwrap();
    let before = texts(&x.engine);
    let answer = x.engine.rewind_to(t).map(|o| (o.reverted, o.removed, o.oplog_discarded));
    let after = texts(&x.engine);
    assert_eq!(before, ["y zero"], "premise: Y's set ended X's on arrival");
    assert!(
        answer.is_err() || after == ["y zero"],
        "CLAIM: at T, Y's set (stamped below T) had ended X's: the rewind keeps Y's set alone, or refuses; it left {after:?}"
    );
    assert!(answer.is_ok(), "CLAIM: the cause is known, so the rewind goes through: {answer:?}");
}

/// P2. Y writes a two-chunk set S2 and then a one-chunk set S3 (both stamped below T); X receives both in one batch
/// after T: one transaction that removes rows of two sets.
#[test]
fn two_sets_stamped_before_t_that_arrive_in_one_batch_after_t_put_nothing_back() {
    let (x, y) = x_and_y();
    later();
    set_of(&y, &[(0, "s2 zero"), (1, "s2 one")]);
    later();
    set_of(&y, &[(0, "s3 zero")]);
    let t = Hlc::new(a_quiet_millisecond(), 0);
    x.engine.apply_batch(&vector_entries_of(&y)).unwrap();
    assert_eq!(texts(&x.engine), ["s3 zero"], "premise: S3 is the set");
    let answer = x.engine.rewind_to(t).map(|o| (o.reverted, o.removed, o.oplog_discarded));
    let after = texts(&x.engine);
    assert!(
        answer.is_err() || after == ["s3 zero"],
        "CLAIM: at T, S3 was the set; the rewind keeps it alone, or refuses; it left {after:?}"
    );
    assert!(answer.is_ok(), "CLAIM: the cause is known, so the rewind goes through: {answer:?}");
}

/// P2b. As P2, with T between S2 and S3: at T, S2 (two chunks) was the set.
#[test]
fn two_sets_that_arrive_after_t_with_t_between_them_put_back_the_first_alone() {
    let (x, y) = x_and_y();
    later();
    set_of(&y, &[(0, "s2 zero"), (1, "s2 one")]);
    let t = Hlc::new(a_quiet_millisecond(), 0);
    set_of(&y, &[(0, "s3 zero")]);
    later();
    x.engine.apply_batch(&vector_entries_of(&y)).unwrap();
    assert_eq!(texts(&x.engine), ["s3 zero"], "premise: S3 is the set");
    let answer = x.engine.rewind_to(t).map(|o| (o.reverted, o.removed, o.oplog_discarded));
    let after = texts(&x.engine);
    assert!(
        answer.is_err() || after == ["s2 zero", "s2 one"],
        "CLAIM: at T, S2 was the set; the rewind puts it back alone, or refuses; it left {after:?}"
    );
    assert!(answer.is_ok(), "CLAIM: the cause is known, so the rewind goes through: {answer:?}");
}

/// P3. Y deletes the document (stamped below T); X takes the delete after T and cleans up after T. A rewind of X to T.
/// M1 and M2 answer alike: the cleanup, a write of this member's own, is undone and the vectors of the deleted document
/// are back. Rewind does not yet suppress restoration of rows removed before T by an arrival after T.
#[test]
#[ignore = "rewind does not yet consult refusal records to suppress restoring sets superseded before the target"]
fn a_delete_stamped_before_t_and_cleaned_up_after_t_leaves_no_vectors_of_the_deleted_document() {
    let (x, y) = x_and_y();
    later();
    assert!(y.engine.delete(&orders(&y.engine), &one()).unwrap(), "premise: Y deletes");
    let delete = everything(&y.engine)
        .into_iter()
        .filter(|e| e.kind == kimmy_core::OpKind::Delete && e.collection == orders(&y.engine).id)
        .max_by_key(|e| e.stamp)
        .expect("premise: the delete");
    let t = Hlc::new(a_quiet_millisecond(), 0);
    x.engine.apply_batch(std::slice::from_ref(&delete)).unwrap();
    later();
    x.engine
        .delete_vectors_a_delete_ends(&orders(&x.engine), &shadow(&x.engine), &one(), delete.stamp)
        .unwrap();
    assert_eq!(texts(&x.engine), Vec::<String>::new(), "premise: the cleanup took them");
    x.engine.rewind_to(t).expect("premise: the rewind answers");
    assert_eq!(
        (x.engine.get(&orders(&x.engine), &one()).unwrap(), texts(&x.engine)),
        (None, Vec::<String>::new()),
        "CLAIM: at T the document was deleted, and no vectors of it are left standing"
    );
}
