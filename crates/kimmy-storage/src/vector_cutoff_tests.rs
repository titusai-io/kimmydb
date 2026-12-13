//! The doors for vector collections: the cutoff of the empty sets, the converge's three rules, and what a removal at a door tells.
//!
//! Rows are built by hand, as `tests/vector_sets.rs` builds them: the version a set was made from, its id and each row's
//! stamp are chosen, and `at(n)` is a time `n` milliseconds after a point a little in the past, the same for the whole
//! run. They live here and not in `tests/` because the cutoff is raised by the collector and a row sets it by
//! hand.
//!
//! The members: **X** is the sender and holds what is to be sent, **Z** is the receiver. Z holds the document's set S1
//! (chunks 0 and 1, id `at(200)`); X holds the empty set E (id `at(400)`) that ends it. Z's cutoff, where a row sets one,
//! is `at(500)`: E is at or below it, and a member that collected through it has forgotten what it ended.

use std::sync::Arc;
use std::time::Duration;

use bson::doc;
use kimmy_core::{
    ChunkSource, DocId, Epoch, Hlc, MergePolicy, NodeId, OpKind, OplogEntry, ProviderConfig,
    RefusalCause, RemovalRecord, Stamp, VectorConfig, VectorRecord,
};
use redb::ReadableTable;

use crate::{
    ChangeEvent, CollectionMeta, Engine, SnapshotApplied, SnapshotProgress, WalkScope,
    WatchOptions, WatchScope,
};

fn base() -> u64 {
    static BASE: std::sync::OnceLock<u64> = std::sync::OnceLock::new();
    *BASE.get_or_init(|| crate::physical_now_ms() - 120_000)
}

fn at(n: u64) -> Hlc {
    Hlc::new(base() + n, 0)
}

fn config(server: bool) -> VectorConfig {
    VectorConfig {
        fields: vec!["text".into()],
        provider: if server {
            ProviderConfig::Ollama {
                model: "counting".into(),
                endpoint: "http://127.0.0.1:9".into(),
            }
        } else {
            ProviderConfig::Byo {}
        },
        dim: 4,
        metric: Default::default(),
        document_prefix: None,
        query_prefix: None,
        chunk: Default::default(),
    }
}

struct Member {
    engine: Arc<Engine>,
    fingerprint: u64,
    _dir: tempfile::TempDir,
}

/// A member with `shop.orders` and its vectors configured, and nothing in it.
fn member_of(server: bool) -> Member {
    let dir = tempfile::tempdir().unwrap();
    let engine = Arc::new(Engine::open(&dir.path().join("kimmy.redb")).unwrap());
    engine.create_collection_with_policy("shop", "orders", MergePolicy::Document, None).unwrap();
    engine.configure_vectors("shop", "orders", config(server)).unwrap();
    Member { engine, fingerprint: config(server).fingerprint(), _dir: dir }
}

fn member() -> Member {
    member_of(false)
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

fn key(n: u32) -> DocId {
    VectorRecord::id(&ChunkSource::from(&one()), n)
}

fn texts(e: &Engine) -> Vec<String> {
    e.get_vectors(&shadow(e), &one()).unwrap().into_iter().map(|r| r.text).collect()
}

/// The chunk `n`'s row as stored, whoever it names.
fn row(e: &Engine, n: u32) -> Option<bson::Document> {
    e.get(&shadow(e), &key(n)).unwrap()
}

fn is_empty_set(row: &bson::Document) -> bool {
    row.get_array("vector").is_ok_and(|v| v.is_empty())
}

fn holds_an_empty_set(e: &Engine) -> bool {
    row(e, 0).is_some_and(|r| is_empty_set(&r))
}

/// What a set is made from and called: the version of the document, and the id of the set.
#[derive(Clone, Copy)]
struct SetOf {
    version: Hlc,
    id: Hlc,
}

/// A set made from the version `at(100)`, called `at(id)`.
fn s(id: u64) -> SetOf {
    SetOf { version: at(100), id: at(id) }
}

fn row_entry(m: &Member, of: SetOf, chunk: u32, text: &str, row_stamp: Hlc) -> OplogEntry {
    row_entry_for(m, &one(), of, chunk, text, row_stamp)
}

/// [`row_entry`] for the document `source`.
fn row_entry_for(
    m: &Member,
    source: &DocId,
    of: SetOf,
    chunk: u32,
    text: &str,
    row_stamp: Hlc,
) -> OplogEntry {
    let empty = text.is_empty();
    let key = VectorRecord::id(&ChunkSource::from(source), chunk);
    let record = VectorRecord {
        source: source.clone(),
        chunk,
        source_hlc: of.version,
        source_node: NodeId::from_bytes([0; 16]),
        source_epoch: Epoch::ZERO,
        source_lives: Vec::new(),
        marker: false,
        set: of.id,
        vector: if empty { Vec::new() } else { vec![chunk as f32, 1.0, 0.0, 0.0] },
        text: text.to_string(),
        config: Some(m.fingerprint),
        source_oldest: None,
        text_fp: None,
    };
    let mut body = doc! { "_id": key.to_string() };
    body.extend(bson::serialize_to_document(&record).unwrap());
    OplogEntry {
        stamp: Stamp::new(row_stamp, NodeId::from_bytes([9; 16]), Epoch::ZERO),
        kind: OpKind::Insert,
        collection: shadow(&m.engine).id,
        doc_id: Some(key),
        body: Some(bson::serialize_to_vec(&body).unwrap()),
        meta: None,
    }
}

/// A chunk of a set, as another member wrote it, at the row stamp `at(row_stamp)`.
fn chunk(m: &Member, of: SetOf, n: u32, text: &str, row_stamp: u64) -> OplogEntry {
    row_entry(m, of, n, text, at(row_stamp))
}

/// The empty set of a set's version and id.
fn empty_set(m: &Member, of: SetOf, row_stamp: u64) -> OplogEntry {
    row_entry(m, of, 0, "", at(row_stamp))
}

fn arrive(m: &Member, entries: Vec<OplogEntry>) {
    let mut entries = entries;
    entries.sort_by_key(|e| e.stamp);
    m.engine.apply_batch(&entries).expect("premise: the rows are applied");
}

fn records(e: &Engine) -> Vec<RemovalRecord> {
    e.vector_removals().unwrap()
}

/// Z holds S1 (chunks 0 and 1); the cutoff is `cutoff`, where there is one.
fn z_holding_s1(cutoff: Option<u64>) -> Member {
    let z = member();
    arrive(&z, vec![chunk(&z, s(200), 0, "s1 zero", 300), chunk(&z, s(200), 1, "s1 one", 301)]);
    assert_eq!(texts(&z.engine), ["s1 zero", "s1 one"], "premise: Z holds S1");
    if let Some(cutoff) = cutoff {
        z.engine.test_raise_empty_sets_collected_through(at(cutoff)).unwrap();
        assert_eq!(z.engine.empty_sets_collected_through().unwrap(), Some(at(cutoff)));
    }
    z
}

/// X holds the empty set E, and nothing else.
fn x_holding_e() -> Member {
    let x = member();
    arrive(&x, vec![empty_set(&x, s(400), 450)]);
    assert!(holds_an_empty_set(&x.engine), "premise: X holds E");
    x
}

fn everything(e: &Engine) -> Vec<OplogEntry> {
    e.entries_for_peer(Hlc::ZERO, 10_000, WalkScope::Background).unwrap().entries
}

/// The vector collection of `from`, taken by a snapshot's pages into `to`, as a pull does (`converging` as the repair of
/// a finding does).
fn by_a_page(to: &Member, from: &Member, converging: bool) -> SnapshotApplied {
    let id = shadow(&from.engine).id;
    let mut progress = if converging {
        SnapshotProgress::of_collection_converging(id, from.engine.version_vector().unwrap())
    } else {
        SnapshotProgress::of_collection(id)
    };
    let mut total = SnapshotApplied::default();
    for _ in 0..8 {
        if progress.is_complete() {
            break;
        }
        let page = from.engine.snapshot_page(progress.after().cloned(), progress.scope()).unwrap();
        let applied =
            to.engine.apply_snapshot_page(from.engine.node_id(), &mut progress, &page).unwrap();
        total.applied += applied.applied;
        total.created += applied.created;
        total.left += applied.left;
        total.applied_at_cut += applied.applied_at_cut;
        total.created_at_cut += applied.created_at_cut;
    }
    assert!(progress.is_complete(), "premise: the pages end");
    total
}

/// Each way a row of X comes to Z.
#[derive(Clone, Copy, Debug)]
enum Door {
    Entry,
    Page,
    Converge,
}

const DOORS: [Door; 3] = [Door::Entry, Door::Page, Door::Converge];

fn through(door: Door, to: &Member, from: &Member) {
    match door {
        Door::Entry => {
            let id = shadow(&from.engine).id;
            let entries: Vec<OplogEntry> =
                everything(&from.engine).into_iter().filter(|e| e.collection == id).collect();
            to.engine.apply_batch(&entries).unwrap();
        }
        Door::Page => {
            by_a_page(to, from, false);
        }
        Door::Converge => {
            by_a_page(to, from, true);
        }
    }
}

/// A whole-database snapshot of `from`, applied to `into`, page by page: a join.
fn join(into: &Engine, from: &Engine) {
    let mut progress = SnapshotProgress::whole_database();
    let mut after = None;
    for _ in 0..50 {
        let page = from.snapshot_page(after.take(), None).unwrap();
        into.apply_snapshot_page(from.node_id(), &mut progress, &page).unwrap();
        after = page.next.clone();
        if after.is_none() {
            return;
        }
    }
    panic!("the snapshot did not end");
}

// -- VS-46, RW-20 (f) and (g): an empty set past the cutoff, at every door ----------------------------------------------

/// The lower set goes, with its record, and the empty set IS stored as the end of it:
/// past the cutoff, an empty set that ends a held set is what every member that never collected holds. Nothing is
/// refused. The empty set takes the first chunk's key again, so that key is a replaced row and is not named, as at a
/// cleanup; the other chunk is.
#[test]
fn an_empty_set_past_the_cutoff_that_ends_a_set_is_stored_and_the_lower_set_goes() {
    for door in DOORS {
        let z = z_holding_s1(Some(500));
        let x = x_holding_e();
        through(door, &z, &x);
        assert_eq!(
            (texts(&z.engine), holds_an_empty_set(&z.engine), row(&z.engine, 1)),
            (Vec::<String>::new(), true, None),
            "CLAIM (VS-46, {door:?}): S1 is gone, with both chunks, and the empty set IS stored"
        );
        let held = records(&z.engine);
        assert_eq!(held.len(), 1, "CLAIM ({door:?}): one record for the document: {held:?}");
        let removed: Vec<DocId> = held[0].removal.rows.iter().map(|r| r.id.clone()).collect();
        assert_eq!(
            removed,
            vec![key(1)],
            "CLAIM ({door:?}): the record names the key the empty set did not take: {held:?}"
        );
        assert!(
            held[0].removal.refused.is_empty(),
            "CLAIM (VS-46, {door:?}): and nothing is refused: {held:?}"
        );
    }
}

/// VS-46, the new leg: an empty set past the cutoff that ends NOTHING here is still refused, at every door. The same
/// empty set, at a member that holds a set for it to end, is stored (the contrast).
#[test]
fn an_empty_set_past_the_cutoff_that_ends_nothing_is_still_refused_at_every_door() {
    for door in DOORS {
        let z = member();
        z.engine.test_raise_empty_sets_collected_through(at(500)).unwrap();
        let x = x_holding_e();
        through(door, &z, &x);
        assert_eq!(
            (texts(&z.engine), holds_an_empty_set(&z.engine), row(&z.engine, 0)),
            (Vec::<String>::new(), false, None),
            "CLAIM (VS-46, new leg, {door:?}): the empty set ends nothing and is not stored"
        );
        // The contrast: a member that holds the set it ends stores it.
        let y = z_holding_s1(Some(500));
        through(door, &y, &x);
        assert!(
            holds_an_empty_set(&y.engine),
            "CLAIM (VS-46, new leg, {door:?}): the same empty set that ends a set is stored"
        );
    }
}

/// RW-20 (g), clause iii: an empty set past the cutoff that ended nothing is refused and named all the same, by the
/// doors that name every refusal (an entry, a page). A converge leaves what a member that holds none of the document
/// finds not young, with no name.
#[test]
fn an_empty_set_past_the_cutoff_that_ended_nothing_is_refused_and_named() {
    for door in [Door::Entry, Door::Page] {
        let z = member();
        z.engine.test_raise_empty_sets_collected_through(at(500)).unwrap();
        let x = x_holding_e();
        through(door, &z, &x);
        assert!(!holds_an_empty_set(&z.engine), "CLAIM ({door:?}): the empty set is not stored");
        let held = records(&z.engine);
        assert_eq!(
            held.iter()
                .flat_map(|r| r.removal.refused.iter().map(|row| (row.id.clone(), row.cause)))
                .collect::<Vec<_>>(),
            vec![(key(0), RefusalCause::EmptySetPastTheCutoff)],
            "CLAIM (RW-20 (g), {door:?}): it is named, though it ended nothing: {held:?}"
        );
        assert!(
            held[0].removal.rows.is_empty(),
            "CLAIM ({door:?}): and the record names nothing removed"
        );
    }
}

/// An empty set past the cutoff that ENDS a held set is stored as the end, so that a set
/// lower than it that arrives later is refused as lower, as at every member that never collected. One door per leg, for
/// the empty set and for the lower set alike: Z holds S1 (id 200) and the cutoff is 500; E (id 400) arrives and ends S1;
/// then S0 (id 300, above S1 and below E, at a row stamp above E's) arrives. S0 must not be stored.
#[test]
fn an_empty_set_past_the_cutoff_that_ends_a_set_is_stored_so_a_lower_set_is_refused() {
    for door in [Door::Entry, Door::Page] {
        let z = z_holding_s1(Some(500));
        let x = x_holding_e();
        through(door, &z, &x);
        assert_eq!(texts(&z.engine), Vec::<String>::new(), "premise ({door:?}): S1 is gone");
        let y = member();
        arrive(&y, vec![chunk(&y, s(300), 0, "s0 zero", 460)]);
        through(door, &z, &y);
        assert_eq!(
            (texts(&z.engine), holds_an_empty_set(&z.engine)),
            (Vec::<String>::new(), true),
            "CLAIM ({door:?}): S0, lower than E, is not stored; E stands"
        );
        let refused: Vec<(DocId, RefusalCause)> = records(&z.engine)
            .iter()
            .flat_map(|r| r.removal.refused.iter().map(|row| (row.id.clone(), row.cause)))
            .collect();
        assert_eq!(
            refused,
            vec![(key(0), RefusalCause::LowerThanTheSetHeld)],
            "CLAIM ({door:?}): S0's row is named as refused for being lower than the set held"
        );
    }
}

/// The same empty set above the cutoff is stored, and the lower set goes: the cutoff is a cutoff, not a refusal.
#[test]
fn an_empty_set_above_the_cutoff_is_stored() {
    for door in DOORS {
        let z = z_holding_s1(Some(399));
        let x = x_holding_e();
        through(door, &z, &x);
        assert_eq!(
            (texts(&z.engine), holds_an_empty_set(&z.engine), row(&z.engine, 1)),
            (Vec::<String>::new(), true, None),
            "CLAIM ({door:?}): the empty set above the cutoff is stored and S1 is gone"
        );
        assert!(
            records(&z.engine).iter().all(|r| r.removal.refused.is_empty()),
            "CLAIM ({door:?}): nothing is refused"
        );
    }
}

/// The cutoff is the id the collector reached, equal included: an empty set whose id is the cutoff is refused.
#[test]
fn an_empty_set_whose_id_is_the_cutoff_is_past_it() {
    let z = member();
    z.engine.test_raise_empty_sets_collected_through(at(400)).unwrap();
    let x = x_holding_e();
    through(Door::Entry, &z, &x);
    assert!(!holds_an_empty_set(&z.engine), "CLAIM: at the cutoff is past it");
}

/// A member that has collected nothing stores every empty set, and the cutoff is not the tombstone horizon: a store opened
/// after the empty set was made has a horizon above it, and still stores it.
#[test]
fn a_member_that_collected_nothing_stores_an_empty_set_below_its_tombstone_horizon() {
    for door in DOORS {
        let z = z_holding_s1(None);
        let horizon = z.engine.tombstone_horizon().unwrap().expect("premise: a horizon");
        assert!(horizon > at(400), "premise: the horizon is above E's id: {horizon:?}");
        let x = x_holding_e();
        through(door, &z, &x);
        assert_eq!(
            (texts(&z.engine), holds_an_empty_set(&z.engine)),
            (Vec::<String>::new(), true),
            "CLAIM (VS-51, {door:?}): the cutoff is its own key, and absent it every empty set is stored"
        );
    }
}

// -- VS-14, VS-52: what a removal at a door tells ---------------------------------------------------------------------

/// Z holds the live document, as a server that makes its vectors, and S1 made from its stored version.
fn z_with_the_document_and_s1(cutoff: u64) -> (Member, Member) {
    let make = |engine_of: &Member| {
        engine_of
            .engine
            .insert(&orders(&engine_of.engine), doc! { "_id": 1i64, "text": "the text" })
            .unwrap();
        engine_of.engine.document_stamp(&orders(&engine_of.engine), &one()).unwrap().unwrap().hlc
    };
    let (z, x) = (member_of(true), member_of(true));
    let version = make(&z);
    let of = |id: u64| SetOf { version, id: at(id) };
    arrive(
        &z,
        vec![
            row_entry(&z, of(200), 0, "s1 zero", at(300)),
            row_entry(&z, of(200), 1, "s1 one", at(301)),
        ],
    );
    // The document's rows reach X as they do any member's, so that X's empty set is one of a document X holds.
    x.engine.apply_batch(&everything_but_vectors(&z.engine)).unwrap();
    arrive(&x, vec![row_entry(&x, of(400), 0, "", at(450))]);
    z.engine.test_raise_empty_sets_collected_through(at(cutoff)).unwrap();
    z.engine.clear_vector_rescan(orders(&z.engine).id).unwrap();
    assert_eq!(z.engine.vector_rescan(orders(&z.engine).id).unwrap(), None, "premise: no mark");
    (z, x)
}

fn everything_but_vectors(e: &Engine) -> Vec<OplogEntry> {
    let id = shadow(e).id;
    everything(e).into_iter().filter(|entry| entry.collection != id).collect()
}

/// A removal at a door stores the embedding mark of the document and moves the index's generation, whether or not a row of
/// the arrival is stored.
#[test]
fn a_removal_at_a_door_stores_the_embedding_mark_and_moves_the_index_generation() {
    for door in DOORS {
        let (z, x) = z_with_the_document_and_s1(500);
        let generation = z.engine.vector_generation(shadow(&z.engine).id);
        through(door, &z, &x);
        assert_eq!(
            texts(&z.engine),
            Vec::<String>::new(),
            "premise ({door:?}): S1 was removed, and the empty set that ended it is stored"
        );
        assert!(
            z.engine.vector_rescan(orders(&z.engine).id).unwrap().is_some(),
            "CLAIM (VS-14, {door:?}): the document is left without a set: its embedding mark is stored"
        );
        assert!(
            z.engine.vector_generation(shadow(&z.engine).id) > generation,
            "CLAIM (VS-14, {door:?}): the index is told: its generation moved"
        );
    }
}

/// An arrival that ends a set ends the streams on the collection with a reason, as the removal of a key does (VS-52).
#[test]
fn an_arrival_that_ends_a_set_and_is_not_stored_ends_a_stream() {
    let z = z_holding_s1(Some(500));
    let x = x_holding_e();
    let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
    let ended = rt.block_on(async {
        let mut stream = z
            .engine
            .watch(WatchScope::Collection(shadow(&z.engine).id), WatchOptions::default())
            .expect("premise: the vector collection's stream opens");
        while tokio::time::timeout(Duration::from_millis(300), stream.next(&z.engine)).await.is_ok()
        {
        }
        through(Door::Entry, &z, &x);
        let mut ended = false;
        while let Ok(Some(event)) =
            tokio::time::timeout(Duration::from_millis(600), stream.next(&z.engine)).await
        {
            ended |= matches!(event, ChangeEvent::Invalidate { .. });
        }
        ended
    });
    assert_eq!(texts(&z.engine), Vec::<String>::new(), "premise: S1 was removed");
    assert!(ended, "CLAIM: the removal left keys empty, so the stream ends with a reason");
}

// -- VS-51: the cutoff's own key ---------------------------------------------------------------------------------------

/// (a) A member that joins has collected nothing: it stores a recent empty set, and refuses a set lower than it.
#[test]
fn a_member_that_joins_stores_the_empty_set_and_refuses_a_lower_set() {
    let x = x_holding_e();
    let dir = tempfile::tempdir().unwrap();
    let n = Engine::open(&dir.path().join("kimmy.redb")).unwrap();
    join(&n, &x.engine);
    assert!(holds_an_empty_set(&n), "CLAIM (VS-51 (a)): the joiner stores the empty set");
    let lower = Member { engine: Arc::new(n), fingerprint: x.fingerprint, _dir: dir };
    arrive(&lower, vec![chunk(&lower, s(200), 0, "s1 zero", 300)]);
    assert_eq!(
        (texts(&lower.engine), holds_an_empty_set(&lower.engine)),
        (Vec::<String>::new(), true),
        "CLAIM (VS-51 (a)): and refuses a set lower than the empty set it holds"
    );
}

/// (d) A join does not adopt the key of the sender: it says what the sender collected.
#[test]
fn a_join_does_not_adopt_the_senders_cutoff() {
    let x = x_holding_e();
    x.engine.test_raise_empty_sets_collected_through(at(500)).unwrap();
    let dir = tempfile::tempdir().unwrap();
    let n = Engine::open(&dir.path().join("kimmy.redb")).unwrap();
    join(&n, &x.engine);
    assert_eq!(
        (n.empty_sets_collected_through().unwrap(), holds_an_empty_set(&n)),
        (None, true),
        "CLAIM (VS-51 (d)): the joiner holds no cutoff, and so stores the empty set the sender holds"
    );
}

/// Neither a reopen nor a restore resets it, as the tombstone horizon is reset.
#[test]
fn a_reopen_and_a_restore_keep_the_cutoff() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("kimmy.redb");
    {
        let engine = Engine::open(&path).unwrap();
        engine.create_collection("shop", "orders").unwrap();
        engine.test_raise_empty_sets_collected_through(at(500)).unwrap();
        engine.close().unwrap();
    }
    let engine = Engine::open(&path).unwrap();
    assert_eq!(
        engine.empty_sets_collected_through().unwrap(),
        Some(at(500)),
        "CLAIM (VS-51): a reopen does not reset the cutoff"
    );
    let mut backup = Vec::new();
    engine.backup_to(&mut backup, WalkScope::Request).expect("premise: a backup");
    let restored_dir = tempfile::tempdir().unwrap();
    let restored = restored_dir.path().join("kimmy.redb");
    crate::backup::restore(&restored, &mut backup.as_slice()).expect("premise: a restore");
    let restored = Engine::open(&restored).unwrap();
    assert_eq!(
        restored.empty_sets_collected_through().unwrap(),
        Some(at(500)),
        "CLAIM (VS-51 (b)): a restore keeps the cutoff"
    );
}

/// A cutoff only rises: the lower of two values does not lower it.
#[test]
fn the_cutoff_only_rises() {
    let m = member();
    m.engine.test_raise_empty_sets_collected_through(at(500)).unwrap();
    m.engine.test_raise_empty_sets_collected_through(at(300)).unwrap();
    assert_eq!(m.engine.empty_sets_collected_through().unwrap(), Some(at(500)));
}

// -- the converge's door -----------------------------------------------------------------------------------------------

/// VS-40. Z holds chunk 1 of S1 and nothing at chunk 0. A converge brings E, which is not young: the member holds a row
/// of the document, so the order decides and chunk 1 goes.
#[test]
fn a_converge_brings_an_empty_set_that_is_not_young_and_the_lower_chunk_goes() {
    let z = member();
    arrive(&z, vec![chunk(&z, s(200), 1, "s1 one", 301)]);
    assert_eq!((texts(&z.engine), row(&z.engine, 0)), (vec!["s1 one".to_string()], None));
    let x = x_holding_e();
    by_a_page(&z, &x, true);
    assert_eq!(
        (texts(&z.engine), holds_an_empty_set(&z.engine), row(&z.engine, 1)),
        (Vec::<String>::new(), true, None),
        "CLAIM (VS-40): the converge's empty set ended chunk 1, though its key held nothing and it is not young"
    );
}

/// RW-27. Z holds S0 at key 0. S2's three old rows come by a converge: all three stand.
#[test]
fn a_converge_brings_all_three_old_rows_of_a_higher_set_to_a_member_that_holds_a_row() {
    let z = member();
    arrive(&z, vec![chunk(&z, s(200), 0, "s0 zero", 300)]);
    let x = member();
    arrive(
        &x,
        vec![
            chunk(&x, s(400), 0, "s2 zero", 310),
            chunk(&x, s(400), 1, "s2 one", 311),
            chunk(&x, s(400), 2, "s2 two", 312),
        ],
    );
    by_a_page(&z, &x, true);
    assert_eq!(
        texts(&z.engine),
        ["s2 zero", "s2 one", "s2 two"],
        "CLAIM (RW-27): the set is taken whole, and S0 is gone"
    );
}

/// VS-55. Z holds nothing of the document. A set whose rows are stamped either side of the horizon is taken whole or
/// left whole, by the set's id.
#[test]
fn a_set_is_taken_whole_or_left_whole_by_its_id_and_not_by_its_rows_stamps() {
    let horizon = at(500);
    for (id, taken) in [(400u64, false), (700u64, true)] {
        let (z, x) = (member(), member());
        z.engine.test_set_tombstone_horizon(horizon).unwrap();
        x.engine.test_set_tombstone_horizon(horizon).unwrap();
        arrive(&x, vec![chunk(&x, s(id), 0, "zero", 300), chunk(&x, s(id), 1, "one", 600)]);
        by_a_page(&z, &x, true);
        assert_eq!(
            texts(&z.engine),
            if taken { vec!["zero".to_string(), "one".to_string()] } else { Vec::new() },
            "CLAIM (VS-55): the set of id {id} is {} whole",
            if taken { "taken" } else { "left" }
        );
    }
}

/// Plant the marker of a sweep owed on `m`'s vector collection, as a late drop leaves it.
fn owe_a_sweep(m: &Member) {
    let shadow_name = kimmy_core::vector_meta::shadow_name("orders");
    let txn = m.engine.begin_write(crate::WriterHolder::Ddl).unwrap();
    {
        let mut collections = txn.open_table(crate::tables::COLLECTIONS).unwrap();
        let mut row: serde_json::Value = serde_json::from_slice(
            collections
                .get(("shop", shadow_name.as_str()))
                .unwrap()
                .expect("premise: the row")
                .value(),
        )
        .unwrap();
        let owed = Stamp::new(at(10), NodeId::from_bytes([9; 16]), Epoch::ZERO);
        row.as_object_mut()
            .unwrap()
            .insert("sweep_owed".into(), serde_json::to_value(owed).unwrap());
        let bytes = serde_json::to_vec(&row).unwrap();
        collections.insert(("shop", shadow_name.as_str()), bytes.as_slice()).unwrap();
    }
    txn.commit().unwrap();
    assert!(shadow(&m.engine).sweep_owed.is_some(), "premise: the vector collection owes a sweep");
}

/// VS-54, first leg. A sweep is owed: S1 stands whole, and nothing of the higher set S2 is taken.
#[test]
fn under_a_sweep_owed_the_set_held_stands_whole_and_a_higher_set_is_not_taken() {
    let z = z_holding_s1(None);
    owe_a_sweep(&z);
    let x = member();
    arrive(
        &x,
        vec![
            chunk(&x, s(400), 0, "s2 zero", 310),
            chunk(&x, s(400), 1, "s2 one", 311),
            chunk(&x, s(400), 2, "s2 two", 312),
        ],
    );
    by_a_page(&z, &x, true);
    assert_eq!(
        (texts(&z.engine), row(&z.engine, 2)),
        (vec!["s1 zero".to_string(), "s1 one".to_string()], None),
        "CLAIM (VS-54): S1 stands whole and nothing of S2 is taken"
    );
    assert_eq!(
        records(&z.engine).len(),
        0,
        "CLAIM (RW-34): a higher row left under a sweep owed is not named"
    );
}

/// VS-54, second leg. A row of the set held, at a key that holds nothing, is left.
#[test]
fn under_a_sweep_owed_a_row_of_the_set_held_at_an_empty_key_is_left() {
    let z = member();
    arrive(&z, vec![chunk(&z, s(200), 0, "s1 zero", 300)]);
    owe_a_sweep(&z);
    let x = member();
    arrive(&x, vec![chunk(&x, s(200), 0, "s1 zero", 300), chunk(&x, s(200), 1, "s1 one", 301)]);
    by_a_page(&z, &x, true);
    assert_eq!(
        (texts(&z.engine), row(&z.engine, 1)),
        (vec!["s1 zero".to_string()], None),
        "CLAIM (VS-54): chunk 1 of the set held is left, for its key holds nothing"
    );
}

/// RW-34, second leg. A row lower than the set held, under a sweep owed, is named.
#[test]
fn under_a_sweep_owed_a_row_lower_than_the_set_held_is_named() {
    let z = member();
    arrive(&z, vec![chunk(&z, s(400), 0, "s2 zero", 310)]);
    owe_a_sweep(&z);
    let x = member();
    arrive(&x, vec![chunk(&x, s(200), 0, "s1 zero", 300), chunk(&x, s(200), 1, "s1 one", 301)]);
    let counts = by_a_page(&z, &x, true);
    let held = records(&z.engine);
    assert_eq!(texts(&z.engine), ["s2 zero"], "premise: S2 stands");
    assert_eq!(
        held.iter()
            .flat_map(|r| r.removal.refused.iter().map(|row| (row.id.clone(), row.cause)))
            .collect::<Vec<_>>()
            .len(),
        2,
        "CLAIM (RW-34): both rows of the lower set are named: {held:?}"
    );
    assert!(
        held.iter()
            .flat_map(|r| r.removal.refused.iter())
            .all(|row| row.cause == RefusalCause::LowerThanTheSetHeld),
        "CLAIM (RW-34): by the cause that they are lower"
    );
    assert_eq!(
        (counts.applied, counts.created),
        (0, 0),
        "CLAIM: a named refusal is not progress of the repair"
    );
}

/// RW-34, first leg. A row that is not young gets no name: a member that holds none of the document leaves it.
#[test]
fn a_row_that_is_not_young_is_left_and_not_named() {
    let (z, x) = (member(), member());
    z.engine.test_set_tombstone_horizon(at(500)).unwrap();
    x.engine.test_set_tombstone_horizon(at(500)).unwrap();
    arrive(&x, vec![chunk(&x, s(400), 0, "zero", 300), chunk(&x, s(400), 1, "one", 301)]);
    by_a_page(&z, &x, true);
    assert_eq!(
        (texts(&z.engine), records(&z.engine).len()),
        (Vec::<String>::new(), 0),
        "CLAIM (RW-34): nothing is taken, and nothing is named"
    );
}

/// RW-34, third leg: the higher row under a sweep owed is not named (covered with VS-54's first leg), and a row of the set
/// held at a held key is applied, and names nothing.
#[test]
fn under_a_sweep_owed_the_same_write_at_a_held_key_names_nothing() {
    let z = member();
    arrive(&z, vec![chunk(&z, s(200), 0, "s1 zero", 300)]);
    owe_a_sweep(&z);
    let x = member();
    arrive(&x, vec![chunk(&x, s(200), 0, "s1 zero", 300)]);
    by_a_page(&z, &x, true);
    assert_eq!((texts(&z.engine), records(&z.engine).len()), (vec!["s1 zero".to_string()], 0));
}

// -- The collector of empty sets ----------------------------------------------------------------------------------------

/// One retention pass of `z` as though it were `at(now)`, whose cutoff for tombstones, and so for empty sets, is that
/// time, and which collects no oplog entry (an age no entry reaches).
fn a_pass_at(z: &Member, now: u64) {
    z.engine
        .collect_garbage_at(base() + now, crate::gc::RetentionPolicy::new(u64::MAX, 0))
        .expect("premise: the pass runs");
}

/// An empty set of the document `doc`, of the set id `at(id)`, stamped `row_stamp`, as another member wrote it.
fn empty_set_of(z: &Member, doc: i64, id: u64, row_stamp: Hlc) -> OplogEntry {
    row_entry_for(z, &DocId::Int64(doc), s(id), 0, "", row_stamp)
}

fn holds_an_empty_set_of(e: &Engine, doc: i64) -> bool {
    let id = VectorRecord::id(&ChunkSource::from(&DocId::Int64(doc)), 0);
    e.get(&shadow(e), &id).unwrap().is_some_and(|r| is_empty_set(&r))
}

/// VS-45. A pass removes an empty set by its SET ID, and never by its row's stamp: document 1's has an old id and a young
/// row stamp and goes; document 2's has a young id and an old row stamp and stays. The removal writes no oplog entry and
/// no embedding mark, and it is named in one record, with the empty set kept whole. The cutoff is raised to the highest
/// id removed.
#[test]
fn a_pass_removes_an_empty_set_by_its_id_and_never_by_its_row_stamp() {
    let z = member();
    arrive(&z, vec![empty_set_of(&z, 1, 400, at(60_000)), empty_set_of(&z, 2, 60_000, at(450))]);
    assert!(
        holds_an_empty_set_of(&z.engine, 1) && holds_an_empty_set_of(&z.engine, 2),
        "premise: both empty sets are stored"
    );
    let log = everything(&z.engine).len();
    assert_eq!(z.engine.vector_rescan(orders(&z.engine).id).unwrap(), None, "premise: no mark");
    a_pass_at(&z, 50_000);
    assert_eq!(
        (holds_an_empty_set_of(&z.engine, 1), holds_an_empty_set_of(&z.engine, 2)),
        (false, true),
        "CLAIM (VS-45): the old id goes under a young row stamp, and the young id stays under an old one"
    );
    assert_eq!(everything(&z.engine).len(), log, "CLAIM (VS-45): the pass writes no oplog entry");
    assert_eq!(
        z.engine.vector_rescan(orders(&z.engine).id).unwrap(),
        None,
        "CLAIM (VS-45): and no embedding mark"
    );
    let held = records(&z.engine);
    assert_eq!(held.len(), 1, "CLAIM (VS-45): one record: {held:?}");
    let record = &held[0];
    assert_eq!(record.removal.source, DocId::Int64(1), "CLAIM: it names the document it removed");
    assert_eq!(record.removal.rows.len(), 1, "CLAIM: and one row");
    let row = &record.removal.rows[0];
    assert_eq!(row.id, VectorRecord::id(&ChunkSource::from(&DocId::Int64(1)), 0));
    let whole = row.empty_set.as_ref().expect("CLAIM (RW-12): the empty set is kept whole");
    assert_eq!(
        (whole.is_empty_set(), whole.config, whole.set),
        (true, Some(z.fingerprint), at(400)),
        "CLAIM (RW-12): with its fingerprints and its set id"
    );
    assert_eq!(
        row.cause,
        Some(record.time),
        "CLAIM: its cause is this write, the record's own time"
    );
    assert_eq!(
        z.engine.empty_sets_collected_through().unwrap(),
        Some(at(400)),
        "CLAIM (VS-45): the cutoff is the highest id removed, and not the pass's"
    );
}

/// VS-53. A and C hold S1. A client's delete on A writes the empty set; A collects it; C goes away. A converge from C,
/// which still holds S1, brings nothing: A holds nothing of the document. The horizons of A and C are `horizon`.
fn vs_53_with_the_tombstone_horizon_of_a_and_c_at(horizon: u64) {
    let (a, c) = (member(), member());
    for m in [&a, &c] {
        m.engine.test_set_tombstone_horizon(at(horizon)).unwrap();
    }
    for m in [&a, &c] {
        m.engine.insert(&orders(&m.engine), doc! { "_id": 1i64, "text": "the text" }).unwrap();
    }
    // A and C hold the same version of the document, as a member that heard it would.
    c.engine.apply_batch(&everything_but_vectors(&a.engine)).unwrap();
    let version = a.engine.document_stamp(&orders(&a.engine), &one()).unwrap().unwrap().hlc;
    let s1 = SetOf { version, id: at(200) };
    for m in [&a, &c] {
        arrive(
            m,
            vec![row_entry(m, s1, 0, "s1 zero", at(300)), row_entry(m, s1, 1, "s1 one", at(301))],
        );
        assert_eq!(texts(&m.engine), ["s1 zero", "s1 one"], "premise: the member holds S1");
    }
    a.engine
        .delete_vectors_of_a_client(&orders(&a.engine), &shadow(&a.engine), &one())
        .expect("premise: a client's delete of the vectors");
    assert!(holds_an_empty_set(&a.engine), "premise: the delete wrote the empty set on A");
    a.engine
        .collect_garbage_at(
            crate::physical_now_ms() + 3_600_000,
            crate::gc::RetentionPolicy::new(u64::MAX, 0),
        )
        .expect("premise: the pass runs");
    assert_eq!(
        (row(&a.engine, 0), row(&a.engine, 1)),
        (None, None),
        "CLAIM (VS-53): A collected the empty set, and nothing of the document is left"
    );
    by_a_page(&a, &c, true);
    assert_eq!(
        (texts(&a.engine), row(&a.engine, 0), row(&a.engine, 1)),
        (Vec::<String>::new(), None, None),
        "CLAIM (VS-53): a converge from C, which still holds S1, brings none of it back to A"
    );
}

/// VS-53 with the tombstone horizons above S1's id: they alone say that S1 is not young.
#[test]
fn a_converge_from_a_member_that_still_holds_the_set_brings_it_back_to_none_that_collected_its_end()
{
    vs_53_with_the_tombstone_horizon_of_a_and_c_at(500);
}

/// VS-53 with the horizons BELOW S1's id, as at members that opened before S1 and have collected no tombstone since (a
/// delete of vectors leaves none, and a document with no text has none to leave): only the collected empty set can say
/// that S1, which it ended, is not young.
#[test]
fn a_converge_from_a_member_that_still_holds_the_set_brings_none_of_it_back_with_low_tombstone_horizons()
 {
    vs_53_with_the_tombstone_horizon_of_a_and_c_at(100);
}

/// VS-51 (c). A pass under a clock that is ahead removes an empty set, and raises the cutoff only to the id it removed:
/// an empty set made with the time right afterwards is above it and is stored, and one at or below it is refused.
#[test]
fn a_pass_under_a_clock_ahead_raises_the_cutoff_to_the_id_it_removed_and_a_new_empty_set_is_stored()
{
    let z = member();
    arrive(&z, vec![empty_set_of(&z, 1, 400, at(450))]);
    z.engine
        .collect_garbage_at(
            crate::physical_now_ms() + 3_600_000,
            crate::gc::RetentionPolicy::new(u64::MAX, 0),
        )
        .expect("premise: the pass runs");
    assert!(!holds_an_empty_set_of(&z.engine, 1), "premise: the pass removed the empty set");
    assert_eq!(
        z.engine.empty_sets_collected_through().unwrap(),
        Some(at(400)),
        "CLAIM (VS-51 (c)): the cutoff is the id removed, an hour below the pass's own"
    );
    // An empty set made now, by a member whose clock is right: its id is above the cutoff.
    let now = Hlc::new(crate::physical_now_ms(), 0);
    let fresh = SetOf { version: at(100), id: now };
    arrive(&z, vec![row_entry_for(&z, &DocId::Int64(2), fresh, 0, "", now)]);
    assert!(
        holds_an_empty_set_of(&z.engine, 2),
        "CLAIM (VS-51 (c)): with the time right a new empty set is stored"
    );
    arrive(&z, vec![empty_set_of(&z, 3, 400, at(451))]);
    assert!(
        !holds_an_empty_set_of(&z.engine, 3),
        "CLAIM: and one at the id the pass removed is refused"
    );
}

/// VS-52, the collector's leg. The removal leaves a key empty, so the stream of the vector collection ends with a reason.
#[test]
fn a_pass_that_removes_an_empty_set_ends_the_stream_with_a_reason() {
    let z = member();
    arrive(&z, vec![empty_set_of(&z, 1, 400, at(450))]);
    let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
    let ended = rt.block_on(async {
        let mut stream = z
            .engine
            .watch(WatchScope::Collection(shadow(&z.engine).id), WatchOptions::default())
            .expect("premise: the vector collection's stream opens");
        while tokio::time::timeout(Duration::from_millis(300), stream.next(&z.engine)).await.is_ok()
        {
        }
        a_pass_at(&z, 50_000);
        let mut ended = false;
        while let Ok(Some(event)) =
            tokio::time::timeout(Duration::from_millis(600), stream.next(&z.engine)).await
        {
            ended |= matches!(event, ChangeEvent::Invalidate { .. });
        }
        ended
    });
    assert!(!holds_an_empty_set_of(&z.engine, 1), "premise: the empty set was removed");
    assert!(ended, "CLAIM (VS-52): the removal left a key empty, so the stream ends with a reason");
}

/// The collector tells the vector index: the generation of the collection moves.
#[test]
fn a_pass_that_removes_an_empty_set_moves_the_index_generation() {
    let z = member();
    arrive(&z, vec![empty_set_of(&z, 1, 400, at(450))]);
    let generation = z.engine.vector_generation(shadow(&z.engine).id);
    a_pass_at(&z, 50_000);
    assert!(
        z.engine.vector_generation(shadow(&z.engine).id) > generation,
        "CLAIM (VS-52): the index is told: its generation moved"
    );
}

/// It removes only an empty set: a set of chunks whose id is below the cutoff stays.
#[test]
fn a_pass_removes_only_empty_sets() {
    let z = z_holding_s1(None);
    a_pass_at(&z, 50_000);
    assert_eq!(
        texts(&z.engine),
        ["s1 zero", "s1 one"],
        "CLAIM: a set of chunks stays, whatever its id"
    );
    assert_eq!(
        (z.engine.empty_sets_collected_through().unwrap(), records(&z.engine).len()),
        (None, 0),
        "CLAIM: and nothing is raised or recorded"
    );
}

/// RW-12, the second leg. The record of a collected empty set is kept: a retention pass whose oplog horizon has not
/// reached it leaves it, and a backup carries it, with the cutoff, and a restore keeps both.
#[test]
fn the_record_of_a_collected_empty_set_is_kept_by_the_pass_a_backup_and_a_restore() {
    let z = member();
    arrive(&z, vec![empty_set_of(&z, 1, 400, at(450))]);
    a_pass_at(&z, 50_000);
    a_pass_at(&z, 50_001);
    let held = records(&z.engine);
    assert_eq!(held.len(), 1, "CLAIM (RW-12): the record outlives the passes: {held:?}");
    assert!(
        held[0].removal.rows[0].empty_set.is_some(),
        "CLAIM (RW-12): and still holds the empty set whole"
    );
    let mut backup = Vec::new();
    z.engine.backup_to(&mut backup, WalkScope::Request).expect("premise: a backup");
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("kimmy.redb");
    crate::backup::restore(&path, &mut backup.as_slice()).expect("premise: a restore");
    let restored = Engine::open(&path).unwrap();
    assert_eq!(
        (restored.vector_removals().unwrap(), restored.empty_sets_collected_through().unwrap()),
        (held, Some(at(400))),
        "CLAIM (RW-12): the restored member holds the record and the cutoff"
    );
}

/// A pass that stops at its budget resumes where it stopped. Nine documents hold an empty set each: documents 1 and 2
/// and 7 to 9 are below the cutoff, 3 to 6 are not. With a chunk of two rows and a budget of four, the first pass visits
/// documents 1 to 4 and removes 1 and 2, and keeps its place; the second visits 5 to 8, which it can only do if it took
/// up the place the first kept, and removes 7 and 8; the third visits 9, finishes, and removes it. The cutoff rises with
/// each pass, to the highest id the pass removed.
#[test]
fn a_pass_that_stops_at_its_budget_resumes_where_it_stopped_and_the_cutoff_rises_with_each() {
    let z = member();
    let old = |doc: i64| 100 + doc as u64;
    let kept = |doc: i64| 60_000 + doc as u64;
    let ids = [
        (1, old(1)),
        (2, old(2)),
        (3, kept(3)),
        (4, kept(4)),
        (5, kept(5)),
        (6, kept(6)),
        (7, old(7)),
        (8, old(8)),
        (9, old(9)),
    ];
    arrive(&z, ids.iter().map(|(doc, id)| empty_set_of(&z, *doc, *id, at(60_000))).collect());
    assert!(
        (1..=9).all(|doc| holds_an_empty_set_of(&z.engine, doc)),
        "premise: all nine empty sets are stored"
    );
    let cutoff = at(50_000);
    let held = |z: &Member| {
        (1..=9).filter(|doc| holds_an_empty_set_of(&z.engine, *doc)).collect::<Vec<_>>()
    };
    let through = |z: &Member| z.engine.empty_sets_collected_through().unwrap();

    assert_eq!(
        z.engine.collect_empty_sets_within(cutoff, 4, 2).unwrap(),
        2,
        "CLAIM: the first pass removes two"
    );
    assert_eq!(held(&z), vec![3, 4, 5, 6, 7, 8, 9], "CLAIM: documents 1 and 2, and no other");
    assert_eq!(
        through(&z),
        Some(at(102)),
        "CLAIM: the cutoff is the highest id the first pass removed"
    );
    assert!(
        z.engine.empty_set_scan_cursor().is_some(),
        "CLAIM: it stopped at its budget and kept its place"
    );

    assert_eq!(
        z.engine.collect_empty_sets_within(cutoff, 4, 2).unwrap(),
        2,
        "CLAIM: the second pass removes two"
    );
    assert_eq!(
        held(&z),
        vec![3, 4, 5, 6, 9],
        "CLAIM: documents 7 and 8, from where the first pass stopped"
    );
    assert_eq!(through(&z), Some(at(108)), "CLAIM: the cutoff rose again");

    assert_eq!(
        z.engine.collect_empty_sets_within(cutoff, 4, 2).unwrap(),
        1,
        "CLAIM: the third pass removes the last"
    );
    assert_eq!(held(&z), vec![3, 4, 5, 6], "CLAIM: the empty sets above the cutoff stay");
    assert_eq!(through(&z), Some(at(109)));
    assert_eq!(
        z.engine.empty_set_scan_cursor(),
        None,
        "CLAIM: a pass that reaches the end starts from the top next time"
    );
}

// -- Rewind rows over cutoff, converge, history-first O3, and resume_hlc (RW-20f3, RW-20g, RW-31l2, RW-34, RW-46, RW-47) --

/// RW-20 (f) leg 3: An empty set past the empty-set cutoff refused by a page under a later set S2;
/// rewinding to T between them leaves nothing (not S1, not the empty set) and is not refused.
#[test]
fn rw20f_leg3_refused_empty_set_past_cutoff_leaves_nothing_on_rewind() {
    let z = member();
    let x = member();
    let t0 = crate::physical_now_ms() + 10;
    let mk = |off: u64| Hlc::new(t0 + off, 0);
    // S1 (id +100, stamp +110) held on Z, empty-set cutoff raised to +300.
    arrive(
        &z,
        vec![
            row_entry(&z, SetOf { version: mk(50), id: mk(100) }, 0, "s1 zero", mk(110)),
            row_entry(&z, SetOf { version: mk(50), id: mk(100) }, 1, "s1 one", mk(111)),
        ],
    );
    z.engine.test_raise_empty_sets_collected_through(mk(300)).unwrap();
    // X holds E (id +200 <= cutoff +300, stamp +210).
    arrive(&x, vec![row_entry(&x, SetOf { version: mk(50), id: mk(200) }, 0, "", mk(210))]);
    // After T = mk(250): S2 (id +400, stamp +410) replaces S1 on Z.
    let t = mk(250);
    arrive(&z, vec![row_entry(&z, SetOf { version: mk(50), id: mk(400) }, 0, "s2 zero", mk(410))]);
    // E arrives on Z by a page (refused under S2, kept whole in VECTOR_REMOVALS).
    by_a_page(&z, &x, false);

    z.engine.rewind_to(t).expect("CLAIM: rewind goes through without refusal");
    assert!(texts(&z.engine).is_empty(), "CLAIM: S1 is NOT put back");
    assert!(!holds_an_empty_set(&z.engine), "CLAIM: empty set past cutoff is NOT left");
}

/// RW-20 (g): By a page, an empty set E past the cutoff arrives with nothing held (clause (iii)
/// refuses and names it). Then a lower set L arrives and is held, then a later set S2 (> T).
/// Rewinding to T between L and S2 leaves nothing (L is NOT put back).
#[test]
fn rw20g_page_empty_set_past_cutoff_bars_lower_set_on_rewind() {
    let z = member();
    let x = member();
    let t0 = crate::physical_now_ms() + 10;
    let mk = |off: u64| Hlc::new(t0 + off, 0);
    z.engine.test_raise_empty_sets_collected_through(mk(300)).unwrap();
    // X holds E (id +200 <= cutoff +300, stamp +210).
    arrive(&x, vec![row_entry(&x, SetOf { version: mk(50), id: mk(200) }, 0, "", mk(210))]);
    // E arrives on empty Z by a page -> clause (iii) refuses E and names it in VECTOR_REMOVALS.
    by_a_page(&z, &x, false);
    assert!(!holds_an_empty_set(&z.engine), "premise: E refused under cutoff");
    assert!(!records(&z.engine).is_empty(), "premise: clause (iii) named E");

    // Lower set L (id +100 < +200, stamp +220) arrives and is held.
    arrive(&z, vec![row_entry(&z, SetOf { version: mk(50), id: mk(100) }, 0, "lower L", mk(220))]);
    assert_eq!(texts(&z.engine), ["lower L"], "premise: L is held");
    let t = mk(250);

    // Later set S2 (id +400, stamp +410 > T) arrives and replaces L.
    arrive(&z, vec![row_entry(&z, SetOf { version: mk(50), id: mk(400) }, 0, "s2", mk(410))]);

    z.engine.rewind_to(t).expect("CLAIM: rewind goes through");
    assert!(
        texts(&z.engine).is_empty(),
        "CLAIM (RW-20g): L is NOT put back, E past cutoff leaves nothing"
    );
    assert!(!holds_an_empty_set(&z.engine));
}

/// RW-31 leg 2: R refused under H; an empty set past the cutoff ends H with a record; retention
/// horizon passes BOTH records; then a later set arrives. Rewinding to T between: nothing is left
/// and no stop.
#[test]
fn rw31_leg2_two_retention_passes_clear_refusal_and_removal_records() {
    let z = member();
    let r_src = member();
    let t0 = crate::physical_now_ms() + 10;
    let mk = |off: u64| Hlc::new(t0 + off, 0);
    // H (id +200, stamp +210) held on Z.
    arrive(&z, vec![row_entry(&z, SetOf { version: mk(50), id: mk(200) }, 0, "h", mk(210))]);
    // R (id +100 < H, stamp +205) refused by page under H -> record 1.
    arrive(
        &r_src,
        vec![row_entry(&r_src, SetOf { version: mk(50), id: mk(100) }, 0, "r", mk(205))],
    );
    by_a_page(&z, &r_src, false);
    assert_eq!(records(&z.engine).len(), 1, "premise: R's refusal named");

    // Empty set E (id +300, stamp +310) ends H -> E stored, then collected raising cutoff >= +300.
    arrive(&z, vec![row_entry(&z, SetOf { version: mk(50), id: mk(300) }, 0, "", mk(310))]);
    assert!(holds_an_empty_set(&z.engine), "premise: E stored");
    assert_eq!(
        z.engine.collect_empty_sets_within(mk(500), 100, 100).unwrap(),
        1,
        "premise: collector removes E"
    );
    let after_all_ms = records(&z.engine).iter().map(|r| r.time.wall_ms).max().unwrap();
    z.engine
        .collect_garbage_at(after_all_ms + 1_050, crate::gc::RetentionPolicy::new(1, u64::MAX))
        .unwrap();
    assert!(records(&z.engine).is_empty(), "premise: horizon passed all records");

    let t = Hlc::new(after_all_ms + 2_000, 0);
    // Later set S2 stamped above T arrives.
    arrive(
        &z,
        vec![row_entry(
            &z,
            SetOf { version: mk(50), id: Hlc::new(t.wall_ms + 100, 0) },
            0,
            "s2",
            Hlc::new(t.wall_ms + 100, 0),
        )],
    );
    z.engine.rewind_to(t).expect("CLAIM (RW-31 leg 2): no stop after both records collected");
    assert!(texts(&z.engine).is_empty(), "CLAIM: nothing left");
    assert!(!holds_an_empty_set(&z.engine));
}

/// RW-34 rewind leg: A converge row left as not young gets no name and does not stop a rewind.
#[test]
fn rw34_converge_not_young_does_not_stop_rewind() {
    let z = member();
    let x = member();
    // X holds an old set (`at(100)` — 120s in the past, NOT young on Z!).
    arrive(&x, vec![chunk(&x, s(100), 0, "old x", 150)]);
    // Z holds nothing; converge leaves X's row as not young (NO name!).
    by_a_page(&z, &x, true);
    assert!(records(&z.engine).is_empty(), "premise: not-young row gets no name");

    let t = Hlc::new(crate::physical_now_ms() + 10, 0);
    let later_hlc = Hlc::new(t.wall_ms + 50, 0);
    arrive(
        &z,
        vec![row_entry(&z, SetOf { version: later_hlc, id: later_hlc }, 0, "later z", later_hlc)],
    );
    z.engine.rewind_to(t).expect("CLAIM (RW-34): not-young row does not stop rewind");
    assert!(texts(&z.engine).is_empty());
}

/// RW-46: A held set H that is history by the parent's drop bound is removed FIRST at O3, and a
/// lower row R that is NOT history is stored in the same transaction (H gone, R stands). Kills M10.
#[test]
fn rw46_held_history_is_removed_before_o3_so_lower_live_row_is_stored() {
    let a = member();
    let now_ms = crate::physical_now_ms();
    let older_time = Hlc::new(now_ms - 5_000, 0);
    let mut h_entry = row_entry(
        &a,
        SetOf { version: Hlc::new(now_ms + 100, 0), id: Hlc::new(now_ms + 100, 0) },
        0,
        "history H",
        Hlc::new(now_ms + 100, 0),
    );
    // Set H's `source_oldest` to `older_time` (will become <= parent's drop bound).
    let mut h_doc: bson::Document =
        bson::deserialize_from_slice(h_entry.body.as_ref().unwrap()).unwrap();
    h_doc.insert("source_oldest", bson::serialize_to_bson(&Some(older_time)).unwrap());
    h_entry.body = Some(bson::serialize_to_vec(&h_doc).unwrap());
    arrive(&a, vec![h_entry]);
    assert_eq!(texts(&a.engine), ["history H"], "premise: H is held");

    // Record a drop tombstone for `shop.orders` at `older_time + 1000` (simulating a drop bound in
    // force before the sweep removes H from the shadow).
    {
        let bound_stamp = Stamp::new(
            Hlc::new(older_time.wall_ms + 1_000, 0),
            a.engine.node_id(),
            a.engine.epoch(),
        );
        a.engine
            .record_collection_drops(&[(
                kimmy_core::CollectionId::derive("shop", "orders"),
                bound_stamp,
            )])
            .unwrap();
    }
    assert_eq!(texts(&a.engine), ["history H"], "premise: H still held in shadow before O3");

    // Now a LOWER set R (version/id BELOW H, above the drop bound, `source_oldest = None` so NOT
    // history!) arrives at `a`!
    let r_entry = row_entry(
        &a,
        SetOf { version: Hlc::new(now_ms + 50, 0), id: Hlc::new(now_ms + 50, 0) },
        1,
        "live R",
        Hlc::new(now_ms + 50, 0),
    );
    arrive(&a, vec![r_entry]);
    assert_eq!(
        texts(&a.engine),
        ["live R"],
        "CLAIM (RW-46, M10): held history H was removed first and lower live row R was stored alone"
    );
}

/// RW-47: After a restart where the wall clock is behind `VECTOR_REMOVALS`' last key, the next
/// removal's record time is strictly above every earlier record's time (`resume_hlc` reads
/// `VECTOR_REMOVALS`).
#[test]
fn rw47_resume_hlc_reads_vector_removals_so_next_record_is_above_earlier_ones() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("kimmy.redb");
    let ahead = Hlc::new(crate::physical_now_ms() + 60_000, 0);
    {
        let engine = Engine::open(&path).unwrap();
        engine
            .create_collection_with_policy("shop", "orders", MergePolicy::Document, None)
            .unwrap();
        engine.configure_vectors("shop", "orders", config(false)).unwrap();
        let shadow_meta = engine.vector_collection("shop", "orders").unwrap().unwrap();
        // Plant a removal record 60s ahead of wall clock (simulating wall clock set back across restart).
        crate::vector_removal::put_by_hand(
            &engine,
            ahead,
            shadow_meta.id,
            &kimmy_core::Removal { source: one(), rows: Vec::new(), refused: Vec::new() },
        )
        .unwrap();
    }
    // Reopen (wall clock is 60s behind `ahead`) and trigger a new removal record!
    let reopened = Engine::open(&path).unwrap();
    let shadow_meta = reopened.vector_collection("shop", "orders").unwrap().unwrap();
    let set1 = reopened.new_vector_set();
    let mk = |chunk: u32, set: Hlc, text: &str| VectorRecord {
        source: one(),
        chunk,
        source_hlc: set,
        source_node: reopened.node_id(),
        source_epoch: reopened.epoch(),
        source_lives: Vec::new(),
        marker: false,
        set,
        vector: vec![chunk as f32, 1.0, 0.0, 0.0],
        text: text.into(),
        config: None,
        source_oldest: None,
        text_fp: None,
    };
    reopened.put_vectors(&shadow_meta, &one(), &[mk(0, set1, "a"), mk(1, set1, "b")]).unwrap();
    let set2 = reopened.new_vector_set();
    reopened.put_vectors(&shadow_meta, &one(), &[mk(0, set2, "c")]).unwrap();
    let recs = reopened.vector_removals().unwrap();
    assert_eq!(recs.len(), 2, "premise: planted record + new removal record");
    assert!(
        recs[1].time > ahead,
        "CLAIM (RW-47): new removal record {:?} is strictly above earlier record {:?}",
        recs[1].time,
        ahead
    );
}
