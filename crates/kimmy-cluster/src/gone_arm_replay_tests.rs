//! The replay of a restored member's own origin, where a drop is recorded under a vector shadow's id and no shadow stands
//! (ADR-231, ADR-212).
//!
//! A vector row stamped above such a record can be of a later life whose shadow has not arrived yet. It was taken as
//! history: the page was done, the replay finished, and the restored member ended without the vector rows it had written,
//! or with a chunk it had deleted. The row is left, the page stalls as for a collection that is not here yet, and the
//! ordinary pull brings what ends the wait.
//!
//! The rows here are SWG-6 (with the leg where no record is held at the first try), SWG-7, SWG-8 and SWG-9. Each backs up
//! and restores a real store and hands the member's own entries, as the other member holds them, to the function that
//! applies a replay page. The ordinary pull is hand-delivered: the other member's own entries.

use std::sync::Arc;
use std::time::Duration;

use bson::doc;
use kimmy_core::{
    CollectionId, DocId, Epoch, Hlc, OplogEntry, ProviderConfig, Stamp, VectorConfig, VectorRecord,
};
use kimmy_storage::{CollectionMeta, Engine, WalkScope};

use crate::catchup::CatchUp;
use crate::protocol::ReplayStall;
use crate::transport::{ReplayPage, Via, replay_apply};

fn engine() -> (Engine, tempfile::TempDir) {
    let dir = tempfile::tempdir().unwrap();
    (Engine::open(&dir.path().join("kimmy.redb")).unwrap(), dir)
}

fn later() {
    std::thread::sleep(Duration::from_millis(5));
}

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

fn shadow_name() -> String {
    kimmy_core::vector_meta::shadow_name("orders")
}

fn shadow_id() -> CollectionId {
    CollectionId::derive("shop", &shadow_name())
}

fn orders_of(e: &Engine) -> CollectionMeta {
    e.get_collection("shop", "orders").unwrap()
}

fn shadow_of(e: &Engine) -> Option<CollectionMeta> {
    e.get_collection("shop", &shadow_name()).ok()
}

/// What a member wrote itself.
fn own(e: &Engine) -> Vec<OplogEntry> {
    e.entries_for_peer(Hlc::ZERO, 10_000, WalkScope::Background)
        .unwrap()
        .entries
        .into_iter()
        .filter(|entry| entry.stamp.node == e.node_id())
        .collect()
}

/// Apply a whole history, which may end a window to wait for the purge of a life it dropped.
fn taken_whole(e: &Engine, history: &[OplogEntry]) {
    for _ in 0..4 {
        if e.apply_batch(history).unwrap().purge_pending == 0 {
            e.finish_purges_now().unwrap();
            return;
        }
        e.finish_purges_now().unwrap();
    }
    panic!("premise: the history goes through");
}

/// Give document `id` these chunks, as made from the version the member holds.
fn put(e: &Engine, id: i64, texts: &[&str]) {
    let source = DocId::Int64(id);
    let version = e.document_stamp(&orders_of(e), &source).unwrap().expect("premise: the document");
    let set = e.new_vector_set();
    let records: Vec<VectorRecord> = texts
        .iter()
        .enumerate()
        .map(|(chunk, text)| VectorRecord {
            source: source.clone(),
            chunk: u32::try_from(chunk).unwrap(),
            source_hlc: version.hlc,
            source_node: kimmy_core::NodeId::from_bytes([0; 16]),
            source_epoch: kimmy_core::Epoch::ZERO,
            source_lives: Vec::new(),
            marker: false,
            set,
            source_oldest: Some(version.hlc),
            vector: vec![1.0, 0.0, 0.0, 0.0],
            text: (*text).to_string(),
            config: Some(orders_of(e).vector.expect("premise: configured").fingerprint()),
            text_fp: None,
        })
        .collect();
    e.put_vectors(&shadow_of(e).expect("premise: a shadow"), &source, &records).unwrap();
}

/// The texts of the vector rows a member holds for documents 1 and 2.
fn rows_held(e: &Engine) -> Vec<String> {
    let Some(shadow) = shadow_of(e) else { return Vec::new() };
    [1i64, 2]
        .into_iter()
        .flat_map(|id| e.get_vectors(&shadow, &DocId::Int64(id)).unwrap())
        .map(|record| record.text)
        .collect()
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum BackupAt {
    /// M holds the first life's drop, so a record under the shadow's id, and nothing of the second life.
    AfterTheDrop,
    /// M holds nothing yet, so no record.
    BeforeAnything,
}

struct Restored {
    x: Engine,
    /// M, restored from the backup, its replay armed.
    m: Engine,
    catch_up: Arc<CatchUp>,
    /// M's own vector entries of the second life, which the restore lost, as X holds them.
    page: Vec<OplogEntry>,
    _dirs: [tempfile::TempDir; 4],
}

/// X's first `orders` is dropped and X makes it again with vectors, holding documents 1 and 2. `before` is what X writes
/// into the second life; M takes it, and `lost` is what M then writes under the shadow, which X takes. M's store is then
/// restored from the backup.
fn restored(
    backup_at: BackupAt,
    before: impl FnOnce(&Engine),
    lost: impl FnOnce(&Engine),
    lost_entries: usize,
) -> Restored {
    let (x, dx) = engine();
    let (m, dm) = engine();
    let mut backup = Vec::new();
    if backup_at == BackupAt::BeforeAnything {
        m.backup_to(&mut backup, WalkScope::Request).unwrap();
    }
    let first = x.create_collection("shop", "orders").unwrap();
    x.configure_vectors("shop", "orders", config()).unwrap();
    x.insert(&first, doc! { "_id": 1i64, "text": "old one" }).unwrap();
    put(&x, 1, &["old text"]);
    taken_whole(&m, &own(&x));
    later();
    assert!(x.drop_collection("shop", "orders").unwrap(), "premise: the drop on X");
    x.finish_purges_now().unwrap();
    taken_whole(&m, &own(&x));
    assert!(shadow_of(&m).is_none(), "premise: M holds no shadow");
    assert!(
        m.collection_dropped_at(shadow_id()).unwrap().is_some(),
        "premise: M holds a record under the shadow's id"
    );
    if backup_at == BackupAt::AfterTheDrop {
        m.backup_to(&mut backup, WalkScope::Request).unwrap();
    }

    later();
    let second = x.create_collection("shop", "orders").unwrap();
    x.configure_vectors("shop", "orders", config()).unwrap();
    for (id, text) in [(1i64, "new one"), (2, "new two")] {
        x.insert(&second, doc! { "_id": id, "text": text }).unwrap();
    }
    before(&x);
    taken_whole(&m, &own(&x));
    assert!(own(&m).is_empty(), "premise: M has written nothing of its own yet");
    later();
    lost(&m);
    let page = own(&m);
    assert_eq!(page.len(), lost_entries, "premise: M's own entries: {page:?}");
    assert!(
        page.iter().all(|e| e.collection == shadow_id() && e.kind.is_document()),
        "premise: all of them vector rows: {page:?}"
    );
    taken_whole(&x, &page);

    let m_node = m.node_id();
    drop(m);
    let restored = tempfile::tempdir().unwrap();
    let path = restored.path().join("kimmy.redb");
    kimmy_storage::backup::restore(&path, &mut backup.as_slice()).unwrap();
    let m = Engine::open(&path).unwrap();
    assert_eq!(m.node_id(), m_node, "premise: the same member");
    assert!(m.get_collection("shop", "orders").is_err(), "premise: the backup has no orders");
    let record = m.collection_dropped_at(shadow_id()).unwrap();
    assert_eq!(record.is_some(), backup_at == BackupAt::AfterTheDrop, "premise: the record");
    if let Some(record) = record {
        assert!(
            page.iter().all(|e| e.stamp.hlc > record.hlc),
            "premise: each row is above the record"
        );
    }
    for entry in &page {
        assert!(!m.has_oplog_entry(&entry.stamp).unwrap(), "premise: not in M's log");
    }
    let marker = tempfile::tempdir().unwrap();
    let catch_up = CatchUp::open(marker.path(), Duration::from_secs(600));
    catch_up.arm_replay(m.own_position_at_open(), None).unwrap();
    Restored { x, m, catch_up, page, _dirs: [dx, dm, restored, marker] }
}

/// The whole of what X holds of M's lost writes, handed to the replay as one page that ends it.
fn replay(world: &Restored) -> ReplayPage {
    let from = Stamp::new(Hlc::ZERO, world.m.node_id(), Epoch::ZERO);
    let last = world.page.last().expect("premise: a page").stamp;
    replay_apply(
        &world.m,
        &world.catch_up,
        &"X",
        world.x.node_id(),
        from,
        world.page.clone(),
        last,
        true,
        Via::Outbound,
    )
    .unwrap()
}

/// Whether M's witnessed position is still below the page's first row.
fn first_row_not_witnessed(world: &Restored) -> bool {
    let first = &world.page[0];
    world.m.witnessed_vector().unwrap().get(first.stamp.origin()) < first.stamp.hlc
}

/// Try the page: it must stall for a collection that is not here, the replay unfinished and the first row unwitnessed.
/// `the_try` names it in the claim, so that where a test makes two a failure says which.
fn claim_left(world: &Restored, the_try: &str) {
    let page = replay(world);
    assert_eq!(
        (page, world.catch_up.replay_answered(world.x.node_id()), first_row_not_witnessed(world)),
        (ReplayPage::Stalled(ReplayStall::UnknownCollection), false, true),
        "CLAIM, {the_try}: the page stalls, the replay is not finished and the row is not witnessed"
    );
}

/// After the ordinary pull has brought the shadow, the page again: done, and these rows are held.
fn claim_applied_after_the_pull(world: &Restored, expected: &[&str]) {
    taken_whole(&world.m, &own(&world.x));
    assert!(shadow_of(&world.m).is_some(), "premise: the pull brought the shadow");
    let page = replay(world);
    assert!(matches!(page, ReplayPage::Done { .. }), "CLAIM: the replay finishes: {page:?}");
    assert_eq!(rows_held(&world.m), expected, "CLAIM: the rows M holds");
}

fn two_rows_written_by_m(backup_at: BackupAt) -> Restored {
    restored(
        backup_at,
        |_| {},
        |m| {
            put(m, 1, &["M's one"]);
            later();
            put(m, 2, &["M's two"]);
        },
        2,
    )
}

// SWG-6

#[test]
fn a_replayed_vector_row_waits_for_its_shadow_and_is_then_applied() {
    let world = two_rows_written_by_m(BackupAt::AfterTheDrop);
    claim_left(&world, "the first try");
    claim_applied_after_the_pull(&world, &["M's one", "M's two"]);
}

/// The older backup's route: no record at the first try; the ordinary pull then brings the drop and stops to wait for the
/// purge, ahead of the next life's creation; at the second try the record is held.
#[test]
fn a_replayed_vector_row_waits_when_the_record_arrives_between_two_tries() {
    let world = two_rows_written_by_m(BackupAt::BeforeAnything);
    claim_left(&world, "the first try, no record held");
    let pulled = world.m.apply_batch(&own(&world.x)).unwrap();
    assert!(pulled.purge_pending > 0, "premise: the pull stops at the purge: {pulled:?}");
    assert!(
        world.m.collection_dropped_at(shadow_id()).unwrap().is_some(),
        "premise: the record is held now"
    );
    assert!(shadow_of(&world.m).is_none(), "premise: and no shadow");
    claim_left(&world, "the second try, the record held");
    claim_applied_after_the_pull(&world, &["M's one", "M's two"]);
}

// SWG-7, a guard on the exit: the later life has ended since.

#[test]
fn a_replayed_vector_row_of_a_life_that_has_ended_since_lets_the_replay_finish() {
    let world = two_rows_written_by_m(BackupAt::AfterTheDrop);
    later();
    assert!(world.x.drop_collection("shop", "orders").unwrap(), "premise: the second drop");
    world.x.finish_purges_now().unwrap();
    taken_whole(&world.m, &own(&world.x));
    let record = world.m.collection_dropped_at(shadow_id()).unwrap().expect("premise: a record");
    assert!(
        world.page.iter().all(|e| e.stamp.hlc < record.hlc),
        "premise: the pull brought the drop that ends the rows' life"
    );
    let page = replay(&world);
    assert!(matches!(page, ReplayPage::Done { .. }), "CLAIM: the replay finishes: {page:?}");
    assert_eq!(
        (world.catch_up.replay_answered(world.x.node_id()), rows_held(&world.m)),
        (true, Vec::<String>::new()),
        "CLAIM: the peer has answered, and no row of the ended life is held"
    );
}

// SWG-8: the member's own delete.

#[test]
fn a_replayed_delete_of_a_chunk_waits_and_then_removes_it() {
    let world = restored(
        BackupAt::AfterTheDrop,
        |x| put(x, 1, &["X's one"]),
        |m| {
            let shadow = shadow_of(m).expect("premise: a shadow");
            // The chunk is removed by its name, which is the delete entry this test replays.
            let chunk =
                kimmy_core::VectorRecord::id(&kimmy_core::ChunkSource::from(&DocId::Int64(1)), 0);
            assert!(m.delete(&shadow, &chunk).unwrap(), "premise");
        },
        1,
    );
    assert!(rows_held(&world.x).is_empty(), "premise: X took the delete");
    claim_left(&world, "the first try");
    claim_applied_after_the_pull(&world, &[]);
}

// SWG-9: a shorter rewrite logs only the replacement chunk (the stale tail is removed physically
// with a removal record, no delete entry), and replaying it removes the old tail chunk at the door.

#[test]
fn a_replayed_shorter_rewrite_waits_and_leaves_no_old_chunk() {
    let world = restored(
        BackupAt::AfterTheDrop,
        |x| put(x, 1, &["X's first half", "X's second half"]),
        |m| put(m, 1, &["M's whole"]),
        1,
    );
    assert_eq!(rows_held(&world.x), ["M's whole"], "premise: X took the shorter rewrite");
    claim_left(&world, "the first try");
    claim_applied_after_the_pull(&world, &["M's whole"]);
}
