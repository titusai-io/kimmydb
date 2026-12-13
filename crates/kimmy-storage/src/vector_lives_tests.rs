//! A vector record names the lives it was made from: what a cleanup keeps of a set that names a life the
//! member has not heard of, and that a source read is of one moment.
//!
//! Members are built from real writes (a delete and two inserts of one `_id` that do not know of each other), so the
//! lives are the merge state's own; the set made from them is built by hand and arrives as rows, as another member wrote
//! it.

use std::sync::Arc;
use std::time::Duration;

use bson::doc;
use kimmy_core::{
    ChunkSource, DocId, Epoch, Hlc, MergePolicy, NodeId, OpKind, OplogEntry, ProviderConfig, Stamp,
    VectorConfig, VectorRecord,
};

use crate::{CollectionMeta, Engine, WalkScope};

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

fn orders(e: &Engine) -> CollectionMeta {
    e.get_collection("shop", "orders").unwrap()
}

fn shadow(e: &Engine) -> CollectionMeta {
    e.vector_collection("shop", "orders").unwrap().expect("premise: a vector collection")
}

fn one() -> DocId {
    DocId::Int64(1)
}

fn everything(e: &Engine) -> Vec<OplogEntry> {
    e.entries_for_peer(Hlc::ZERO, 10_000, WalkScope::Background).unwrap().entries
}

fn takes(m: &Member, entries: &[OplogEntry]) {
    m.engine.apply_batch(entries).expect("premise: the batch is applied");
}

/// What `m` wrote itself of kind `kind`, in the collection of the documents.
fn own(m: &Member, kind: OpKind) -> Vec<OplogEntry> {
    let orders = orders(&m.engine).id;
    everything(&m.engine)
        .into_iter()
        .filter(|e| e.collection == orders && e.kind == kind && e.stamp.node == m.engine.node_id())
        .collect()
}

fn the_life_of(m: &Member) -> Stamp {
    let read = m.engine.read_source(&orders(&m.engine), &one(), &[]).unwrap().expect("premise");
    assert_eq!(read.lives.len(), 1, "premise: one life stands: {read:?}");
    read.lives[0]
}

/// The set of two chunks that names `lives` and is made from the version `from`, as another member wrote it, arriving as
/// rows.
fn a_set_that_names(x: &Member, lives: Vec<Stamp>, from: Stamp) -> Vec<OplogEntry> {
    let set = Hlc::new(crate::physical_now_ms(), 7);
    [(0u32, "zero"), (1, "one")]
        .into_iter()
        .map(|(chunk, text)| {
            let key = VectorRecord::id(&ChunkSource::from(&one()), chunk);
            let record = VectorRecord {
                source: one(),
                chunk,
                source_hlc: from.hlc,
                source_node: from.node,
                source_epoch: from.epoch,
                source_lives: lives.clone(),
                marker: false,
                set,
                vector: vec![chunk as f32, 1.0, 0.0, 0.0],
                text: text.to_string(),
                config: None,
                source_oldest: None,
                text_fp: None,
            };
            let mut body = doc! { "_id": key.to_string() };
            body.extend(bson::serialize_to_document(&record).unwrap());
            OplogEntry {
                stamp: Stamp::new(
                    Hlc::new(crate::physical_now_ms(), chunk as u16),
                    NodeId::from_bytes([9; 16]),
                    Epoch::ZERO,
                ),
                kind: OpKind::Insert,
                collection: shadow(&x.engine).id,
                doc_id: Some(key),
                body: Some(bson::serialize_to_vec(&body).unwrap()),
                meta: None,
            }
        })
        .collect()
}

fn texts(e: &Engine) -> Vec<String> {
    e.get_vectors(&shadow(e), &one()).unwrap().into_iter().map(|r| r.text).collect()
}

/// The world of two alive lives. A creates the collection and the document (the first life). D, having it, deletes it
/// (d). U1 has seen d and inserts the `_id` again: a life that stands. U2 has heard of neither the document nor d, and
/// inserts it too: a life that d ends. `u2_first` says which of the two is inserted first, so which life has the newer
/// stamp. Returns X, a member that holds d and U2's life and not U1's, so that the document is a tombstone on it; and
/// the set a member that holds both lives and not d makes of them, named for its stamp: it arrives at X as rows.
struct Lives {
    x: Member,
    the_set: Vec<OplogEntry>,
}

fn two_alive_lives(u2_first: bool) -> Lives {
    let (a, d, u1, u2, x) = (member(), member(), member(), member(), member());
    a.engine.create_collection_with_policy("shop", "orders", MergePolicy::Field, None).unwrap();
    a.engine.configure_vectors("shop", "orders", config()).unwrap();
    let setup = everything(&a.engine);
    later();
    a.engine.insert(&orders(&a.engine), doc! { "_id": 1i64, "text": "the first life" }).unwrap();
    takes(&d, &everything(&a.engine));
    later();
    d.engine.delete(&orders(&d.engine), &one()).unwrap();
    let delete = own(&d, OpKind::Delete);
    assert_eq!(delete.len(), 1, "premise: d");
    takes(&u1, &everything(&a.engine));
    takes(&u1, &delete);
    takes(&u2, &setup);
    let (first, second) = if u2_first { (&u2, &u1) } else { (&u1, &u2) };
    for m in [first, second] {
        later();
        m.engine
            .insert(&orders(&m.engine), doc! { "_id": 1i64, "text": "a life that begins" })
            .unwrap();
    }
    let (l1, l2) = (the_life_of(&u1), the_life_of(&u2));
    assert!(
        (l2 < l1) == u2_first,
        "premise: the life that was inserted first has the lower stamp: {l1:?} {l2:?}"
    );
    // X holds the collection, U2's life and the delete: d ends U2's life, which had not seen it.
    takes(&x, &setup);
    takes(&x, &own(&u2, OpKind::Insert));
    takes(&x, &delete);
    let read = x.engine.read_source(&orders(&x.engine), &one(), &[]).unwrap().expect("premise");
    assert!(
        read.document.is_none() && read.lives.is_empty(),
        "premise: the document is a tombstone on X, and no life of it stands: {read:?}"
    );
    // The set a member that holds both lives and not d makes: it names both. Its version is the newest write it holds.
    let mut lives = vec![l1, l2];
    lives.sort();
    let from = lives[1];
    let the_set = a_set_that_names(&x, lives, from);
    Lives { x, the_set }
}

/// LF-d, first leg. A set that names two alive lives arrives at a member that holds the delete and one of them (ended by
/// the delete) and not the other. The cleanup after the delete keeps it: it is made from a life this member has not heard
/// of, which a delete it holds cannot have ended. The set's version is the tombstone's stamp, so a bound that reads the
/// stamp alone removes it.
#[test]
fn a_cleanup_keeps_a_set_that_names_a_life_the_member_has_not_heard_of() {
    let w = two_alive_lives(false);
    let tombstone =
        w.x.engine.read_source(&orders(&w.x.engine), &one(), &[]).unwrap().unwrap().stamp;
    assert!(
        w.the_set.iter().all(|e| {
            bson::deserialize_from_slice::<VectorRecord>(e.body.as_ref().unwrap())
                .is_ok_and(|r| r.source_stamp() <= tombstone)
        }),
        "premise: the set's version is at or below the tombstone's stamp"
    );
    takes(&w.x, &w.the_set);
    assert_eq!(texts(&w.x.engine), ["zero", "one"], "premise: X holds the set");
    let (parent, shadow) = (orders(&w.x.engine), shadow(&w.x.engine));
    w.x.engine.delete_vectors_of_a_gone_document(&parent, &shadow, &one()).unwrap();
    assert_eq!(
        texts(&w.x.engine),
        ["zero", "one"],
        "CLAIM (LF-d): the cleanup keeps a set made from a life it has not heard of"
    );
}

/// LF-d, second leg, the stamps the other way round: the life X holds is the newer, and the set's version is above the
/// tombstone's. It is kept whichever way the cleanup reads it, and stays kept when the cleanup reads lives.
#[test]
fn a_set_above_the_tombstone_that_names_an_unheard_of_life_is_kept_by_the_cleanup() {
    let w = two_alive_lives(true);
    let tombstone =
        w.x.engine.read_source(&orders(&w.x.engine), &one(), &[]).unwrap().unwrap().stamp;
    assert!(
        w.the_set.iter().all(|e| {
            bson::deserialize_from_slice::<VectorRecord>(e.body.as_ref().unwrap())
                .is_ok_and(|r| r.source_stamp() > tombstone)
        }),
        "premise: the set's version is above the tombstone's stamp"
    );
    takes(&w.x, &w.the_set);
    let (parent, shadow) = (orders(&w.x.engine), shadow(&w.x.engine));
    w.x.engine.delete_vectors_of_a_gone_document(&parent, &shadow, &one()).unwrap();
    assert_eq!(texts(&w.x.engine), ["zero", "one"], "CLAIM (LF-d, second leg): the set is kept");
}

/// What a source read gives is of one moment: the lives are the ones alive in the state whose stamp and document it
/// returns, and a write that lands while it reads is not seen by one part and not the other. Here a delete and an insert
/// of the `_id` land between the read of the record and the end of the call: the read is of the state before them, with
/// its stamp and its life.
#[test]
fn a_source_read_gives_the_lives_of_the_state_it_gives_the_stamp_of() {
    let m = member();
    m.engine.create_collection_with_policy("shop", "orders", MergePolicy::Field, None).unwrap();
    m.engine.configure_vectors("shop", "orders", config()).unwrap();
    m.engine.insert(&orders(&m.engine), doc! { "_id": 1i64, "text": "the first life" }).unwrap();
    let before = m.engine.read_source(&orders(&m.engine), &one(), &[]).unwrap().unwrap();
    assert_eq!(before.lives, [before.stamp], "premise: the one life is the version");
    later();
    let engine = Arc::clone(&m.engine);
    crate::vector_source::source_seam::run_between_the_next_reads(move || {
        let orders = orders(&engine);
        engine.delete(&orders, &one()).unwrap();
        later();
        engine.insert(&orders, doc! { "_id": 1i64, "text": "a life that begins" }).unwrap();
    });
    let read = m.engine.read_source(&orders(&m.engine), &one(), &[]).unwrap().unwrap();
    let now = m.engine.read_source(&orders(&m.engine), &one(), &[]).unwrap().unwrap();
    assert_ne!(now.lives, before.lives, "premise: the document has a new life now");
    assert_eq!(
        (read.stamp, read.lives),
        (before.stamp, before.lives),
        "CLAIM: the lives are those of the state the stamp is of"
    );
}

/// A document with two alive lives: a delete of the first, and then two members that have seen it insert the `_id` each,
/// neither knowing of the other's. `M` takes both. Returns `M` and the two lives, in stamp order.
fn two_lives_that_stand() -> (Member, Vec<Stamp>) {
    let (a, b, c, m) = (member(), member(), member(), member());
    a.engine.create_collection_with_policy("shop", "orders", MergePolicy::Field, None).unwrap();
    a.engine.configure_vectors("shop", "orders", config()).unwrap();
    a.engine.insert(&orders(&a.engine), doc! { "_id": 1i64, "text": "the first life" }).unwrap();
    later();
    a.engine.delete(&orders(&a.engine), &one()).unwrap();
    takes(&b, &everything(&a.engine));
    takes(&c, &everything(&a.engine));
    for writer in [&b, &c] {
        later();
        writer
            .engine
            .insert(&orders(&writer.engine), doc! { "_id": 1i64, "text": "a life that begins" })
            .unwrap();
    }
    takes(&m, &everything(&a.engine));
    takes(&m, &own(&b, OpKind::Insert));
    takes(&m, &own(&c, OpKind::Insert));
    let mut lives = vec![the_life_of(&b), the_life_of(&c)];
    lives.sort();
    (m, lives)
}

/// A set is made from every life alive in the state it was made from, and not the newest or the oldest of them: the
/// source read names both, and the rows the server writes from it store both.
#[test]
fn a_state_with_two_alive_lives_gives_a_set_that_names_both() {
    let (m, lives) = two_lives_that_stand();
    let read = m.engine.read_source(&orders(&m.engine), &one(), &[]).unwrap().expect("premise");
    assert_eq!(read.lives, lives, "CLAIM: the read names both lives, in stamp order: {read:?}");
    let set = Hlc::new(crate::physical_now_ms(), 3);
    let records: Vec<VectorRecord> = [(0u32, "zero"), (1, "one")]
        .into_iter()
        .map(|(chunk, text)| VectorRecord {
            source: one(),
            chunk,
            source_hlc: read.stamp.hlc,
            source_node: read.stamp.node,
            source_epoch: read.stamp.epoch,
            source_lives: read.lives.clone(),
            marker: false,
            set,
            vector: vec![chunk as f32, 1.0, 0.0, 0.0],
            text: text.to_string(),
            config: None,
            source_oldest: read.oldest,
            text_fp: None,
        })
        .collect();
    m.engine.put_vectors(&shadow(&m.engine), &one(), &records).unwrap();
    let stored: Vec<Vec<Stamp>> = m
        .engine
        .get_vectors(&shadow(&m.engine), &one())
        .unwrap()
        .into_iter()
        .map(|r| r.source_lives)
        .collect();
    assert_eq!(stored, vec![lives.clone(), lives], "CLAIM: and every row stores both");
}

// -- The ended-life test ---------------------------------------------------------------------------------------------

fn record_naming(from: Stamp, lives: Vec<Stamp>) -> VectorRecord {
    VectorRecord {
        source: one(),
        chunk: 0,
        source_hlc: from.hlc,
        source_node: from.node,
        source_epoch: from.epoch,
        source_lives: lives,
        marker: false,
        set: Hlc::new(crate::physical_now_ms(), 1),
        vector: vec![1.0, 0.0, 0.0, 0.0],
        text: "chunk".into(),
        config: None,
        source_oldest: None,
        text_fp: None,
    }
}

fn is_ended(m: &Member, record: &VectorRecord) -> bool {
    let parent = orders(&m.engine);
    let txn = m.engine.begin_write(crate::engine::WriterHolder::Embedding).unwrap();
    let ended = m.engine.record_ended_by_lives_in(&txn, &parent, record).unwrap();
    txn.abort().unwrap();
    ended
}

/// A dead life held in a tombstone ends a record naming it, even when the record's own source stamp
/// is above the tombstone's stamp; an empty lives list is never ended, and a live document does not
/// end a record naming its alive life.
#[test]
fn a_dead_life_in_a_tombstone_ends_its_records_and_a_live_life_does_not() {
    let m = member();
    m.engine.create_collection_with_policy("shop", "orders", MergePolicy::Field, None).unwrap();
    m.engine.configure_vectors("shop", "orders", config()).unwrap();
    m.engine.insert(&orders(&m.engine), doc! { "_id": 1i64, "text": "first" }).unwrap();
    let life = the_life_of(&m);
    let from = m.engine.read_source(&orders(&m.engine), &one(), &[]).unwrap().unwrap().stamp;

    assert!(
        !is_ended(&m, &record_naming(from, vec![life])),
        "CLAIM: a live document does not end a record of its alive life"
    );

    later();
    m.engine.delete(&orders(&m.engine), &one()).unwrap();
    let tombstone = m.engine.read_source(&orders(&m.engine), &one(), &[]).unwrap().unwrap();
    assert!(tombstone.document.is_none(), "premise: stored record is a tombstone");

    // Even a record whose source stamp is far above the tombstone is ended when its life is dead.
    let future_stamp = Stamp::new(
        Hlc::new(tombstone.stamp.hlc.wall_ms + 60_000, 0),
        tombstone.stamp.node,
        tombstone.stamp.epoch,
    );
    assert!(
        is_ended(&m, &record_naming(future_stamp, vec![life])),
        "CLAIM: a tombstone's merge state ends a record naming its dead life regardless of record stamp"
    );
    assert!(
        !is_ended(&m, &record_naming(tombstone.stamp, Vec::new())),
        "CLAIM: a record naming no lives is not vacuously ended"
    );
}

/// A record naming two lives where one is dead and one is alive is NOT ended: every life it names
/// must be ended.
#[test]
fn two_lives_where_only_one_is_dead_is_not_ended() {
    let (a, b) = (member(), member());
    a.engine.create_collection_with_policy("shop", "orders", MergePolicy::Field, None).unwrap();
    a.engine.configure_vectors("shop", "orders", config()).unwrap();
    let setup = everything(&a.engine);
    takes(&b, &setup);

    later();
    a.engine.insert(&orders(&a.engine), doc! { "_id": 1i64, "text": "life one" }).unwrap();
    let l1 = the_life_of(&a);
    later();
    a.engine.delete(&orders(&a.engine), &one()).unwrap();
    let delete = own(&a, OpKind::Delete);

    later();
    b.engine.insert(&orders(&b.engine), doc! { "_id": 1i64, "text": "life two" }).unwrap();
    // B has seen the delete first so L2 survives it.
    let c = member();
    takes(&c, &everything(&a.engine));
    later();
    c.engine.insert(&orders(&c.engine), doc! { "_id": 1i64, "text": "life two" }).unwrap();
    let l2 = the_life_of(&c);
    takes(&a, &everything(&c.engine));
    let _ = (b, delete);

    // On A: L1 is dead and L2 is alive.
    let read = a.engine.read_source(&orders(&a.engine), &one(), &[]).unwrap().unwrap();
    assert_eq!(read.lives, vec![l2], "premise: L2 is alive on A and L1 is dead");

    assert!(
        is_ended(&a, &record_naming(read.stamp, vec![l1])),
        "CLAIM: a record naming only the dead life L1 is ended"
    );
    assert!(
        !is_ended(&a, &record_naming(read.stamp, vec![l2])),
        "CLAIM: a record naming only the alive life L2 is not ended"
    );
    assert!(
        !is_ended(&a, &record_naming(read.stamp, vec![l1, l2])),
        "CLAIM: a record naming both a dead life and an alive life is not ended"
    );
}

/// A life absent from the stored state is ended iff its HLC is strictly below the state's horizon;
/// a life absent from the state at or above the horizon is not judged (this member lags).
#[test]
fn an_absent_life_below_the_horizon_is_ended_and_one_at_or_above_is_not() {
    let m = member();
    m.engine.set_default_join_retention(Duration::from_millis(25));
    m.engine.create_collection_with_policy("shop", "orders", MergePolicy::Field, None).unwrap();
    m.engine.configure_vectors("shop", "orders", config()).unwrap();

    m.engine.insert(&orders(&m.engine), doc! { "_id": 1i64, "text": "old life" }).unwrap();
    let old_life = the_life_of(&m);
    std::thread::sleep(Duration::from_millis(5));
    m.engine.delete(&orders(&m.engine), &one()).unwrap();

    // Advance well past the 25ms retention window and write a new life so `finish`'s join drops
    // `old_life` from `state.lives` and `state.dead`.
    std::thread::sleep(Duration::from_millis(60));
    m.engine.insert(&orders(&m.engine), doc! { "_id": 1i64, "text": "new life" }).unwrap();

    let parent = orders(&m.engine);
    let txn = m.engine.begin_write(crate::engine::WriterHolder::Embedding).unwrap();
    let state = m
        .engine
        .document_life_state_in(&txn, &parent, &one())
        .unwrap()
        .expect("premise: stored merge state");
    let horizon = state.horizon();
    assert!(
        !state.holds_life(old_life),
        "premise: old_life was dropped from state.lives past horizon {horizon:?}"
    );
    assert!(old_life.hlc < horizon, "premise: old_life is strictly below the horizon");

    let at_horizon = Stamp::new(horizon, NodeId::from_bytes([7; 16]), Epoch::ZERO);
    let above_horizon =
        Stamp::new(Hlc::new(horizon.wall_ms + 10, 0), NodeId::from_bytes([8; 16]), Epoch::ZERO);
    assert!(!state.holds_life(at_horizon), "premise: at_horizon is absent from state");
    assert!(!state.holds_life(above_horizon), "premise: above_horizon is absent from state");

    // A record naming `old_life` (absent and < horizon) is ended even with a fresh source stamp.
    let fresh_stamp =
        Stamp::new(Hlc::new(horizon.wall_ms + 100, 0), m.engine.node_id(), Epoch::ZERO);
    assert!(
        m.engine
            .record_ended_by_lives_in(&txn, &parent, &record_naming(fresh_stamp, vec![old_life]))
            .unwrap(),
        "CLAIM: an absent life below the horizon is ended"
    );
    assert!(
        !m.engine
            .record_ended_by_lives_in(&txn, &parent, &record_naming(old_life, vec![at_horizon]))
            .unwrap(),
        "CLAIM: an absent life at the horizon is not judged ended"
    );
    assert!(
        !m.engine
            .record_ended_by_lives_in(&txn, &parent, &record_naming(old_life, vec![above_horizon]))
            .unwrap(),
        "CLAIM: an absent life above the horizon is not judged ended"
    );
    assert!(
        !m.engine
            .record_ended_by_lives_in(
                &txn,
                &parent,
                &record_naming(old_life, vec![old_life, above_horizon])
            )
            .unwrap(),
        "CLAIM: one absent-below-horizon life plus one unlearned life is not ended"
    );
    txn.abort().unwrap();
}

/// The ended-life test reads inside the writer's transaction, so it sees an uncommitted delete in
/// the same transaction rather than stale pre-transaction state.
#[test]
fn the_ended_life_test_reads_inside_the_writers_transaction() {
    let m = member();
    m.engine.create_collection_with_policy("shop", "orders", MergePolicy::Field, None).unwrap();
    m.engine.configure_vectors("shop", "orders", config()).unwrap();
    m.engine.insert(&orders(&m.engine), doc! { "_id": 1i64, "text": "live" }).unwrap();
    let life = the_life_of(&m);
    let rec = record_naming(life, vec![life]);
    assert!(!is_ended(&m, &rec), "premise: live before the transaction");

    // Prepare a delete entry from a peer that ends `life`.
    let peer = member();
    takes(&peer, &everything(&m.engine));
    later();
    peer.engine.delete(&orders(&peer.engine), &one()).unwrap();
    let delete = own(&peer, OpKind::Delete);
    assert_eq!(delete.len(), 1, "premise: one delete entry");

    // Apply the delete inside a WriteTxn without committing, and ask the ended-life test in that
    // same transaction: it must observe the uncommitted tombstone.
    let parent = orders(&m.engine);
    let txn = m.engine.begin_write(crate::engine::WriterHolder::Replication).unwrap();
    m.engine
        .apply_remote_in_txn(&txn, &parent, &delete[0], crate::engine::Position::Raise)
        .unwrap();
    assert!(
        m.engine.record_ended_by_lives_in(&txn, &parent, &rec).unwrap(),
        "CLAIM: the ended-life test reads the uncommitted state inside the writer's transaction"
    );
    txn.abort().unwrap();

    // After abort, the document is still live again.
    assert!(!is_ended(&m, &rec), "premise: abort left the committed state live");
}

/// A late chunk of an old life dropped below the stored state's horizon is removed by the cleanup.
#[test]
fn a_late_chunk_of_a_life_dropped_below_the_horizon_is_removed_by_cleanup() {
    let (a, x) = (member(), member());
    a.engine.set_default_join_retention(Duration::from_millis(25));
    a.engine.create_collection_with_policy("shop", "orders", MergePolicy::Field, None).unwrap();
    a.engine.configure_vectors("shop", "orders", config()).unwrap();
    a.engine.insert(&orders(&a.engine), doc! { "_id": 1i64, "text": "old life" }).unwrap();
    let old_life = the_life_of(&a);
    let old_set = a_set_that_names(&a, vec![old_life], old_life);

    takes(&x, &everything(&a.engine));
    std::thread::sleep(Duration::from_millis(5));
    x.engine.delete(&orders(&x.engine), &one()).unwrap();
    std::thread::sleep(Duration::from_millis(60));
    // Re-insert past retention so `old_life` drops below the horizon, then delete again so X holds
    // a tombstone whose merge state has dropped `old_life` below its horizon.
    x.engine.insert(&orders(&x.engine), doc! { "_id": 1i64, "text": "new life" }).unwrap();
    std::thread::sleep(Duration::from_millis(5));
    x.engine.delete(&orders(&x.engine), &one()).unwrap();

    let parent = orders(&x.engine);
    let txn = x.engine.begin_write(crate::engine::WriterHolder::Embedding).unwrap();
    let state = x.engine.document_life_state_in(&txn, &parent, &one()).unwrap().expect("premise");
    assert!(
        !state.holds_life(old_life) && old_life.hlc < state.horizon(),
        "premise: old_life is dropped below X's horizon"
    );
    txn.abort().unwrap();

    // A late chunk of the old life arrives at X, and X runs its cleanup.
    takes(&x, &old_set);
    x.engine.delete_vectors_of_a_gone_document(&parent, &shadow(&x.engine), &one()).unwrap();
    assert!(
        texts(&x.engine).is_empty(),
        "CLAIM: after the late chunk and cleanup X holds no chunk of the life dropped below its horizon"
    );
}

// -- The cleanup marker names the lives it ended ---------------------------------------------------------------------

fn own_vector_entries(m: &Member) -> Vec<OplogEntry> {
    let shadow_id = shadow(&m.engine).id;
    let mut entries: Vec<OplogEntry> = everything(&m.engine)
        .into_iter()
        .filter(|e| {
            e.collection == shadow_id && e.stamp.node == m.engine.node_id() && e.kind.is_document()
        })
        .collect();
    entries.sort_by_key(|e| e.stamp);
    entries
}

fn first_stored_record(m: &Member) -> Option<VectorRecord> {
    let key = VectorRecord::id(&ChunkSource::from(&one()), 0);
    m.engine
        .get(&shadow(&m.engine), &key)
        .unwrap()
        .map(|doc| bson::deserialize_from_document::<VectorRecord>(doc).unwrap())
}

/// X first held S (life L1) and cleaned it up after delete d + concurrent edit W on L1, so
/// X holds a cleanup marker naming `[L1]` stamped with W's high stamp. Set N (new life L2, source
/// stamp LOWER than the marker's) arrives at X: because the marker does not name L2, N replaces
/// the marker and stands whole on X.
#[test]
fn a_set_of_a_life_not_named_by_the_held_marker_replaces_it_even_at_a_lower_stamp() {
    let (a, b, x) = (member(), member(), member());
    a.engine.create_collection_with_policy("shop", "orders", MergePolicy::Field, None).unwrap();
    a.engine.configure_vectors("shop", "orders", config()).unwrap();
    a.engine.insert(&orders(&a.engine), doc! { "_id": 1i64, "text": "life one" }).unwrap();
    let l1 = the_life_of(&a);
    takes(&b, &everything(&a.engine));
    takes(&x, &everything(&a.engine));

    later();
    a.engine.delete(&orders(&a.engine), &one()).unwrap();
    let delete = own(&a, OpKind::Delete);

    // A re-inserts after delete -> new life L2 at lower stamp T1, and makes N naming L2.
    later();
    a.engine.insert(&orders(&a.engine), doc! { "_id": 1i64, "text": "life two" }).unwrap();
    let l2 = the_life_of(&a);
    let n_from = a.engine.read_source(&orders(&a.engine), &one(), &[]).unwrap().unwrap().stamp;

    // B (without seeing delete) edits L1 at HIGHER stamp T2 > T1, and makes S naming L1.
    later();
    b.engine
        .replace(&orders(&b.engine), &one(), doc! { "_id": 1i64, "text": "old edit" }, false)
        .unwrap();
    let w_edit = own(&b, OpKind::Replace);
    let w_stamp = b.engine.read_source(&orders(&b.engine), &one(), &[]).unwrap().unwrap().stamp;
    assert!(w_stamp > n_from, "premise: marker stamp (W) is above N's source stamp");

    // X holds S (naming L1), takes delete + W, and cleans up -> X holds marker M naming [L1] at W's stamp.
    let s_entries = a_set_that_names(&x, vec![l1], w_stamp);
    takes(&x, &w_edit);
    takes(&x, &s_entries);
    takes(&x, &delete);
    let (parent, vec_coll) = (orders(&x.engine), shadow(&x.engine));
    x.engine.delete_vectors_of_a_gone_document(&parent, &vec_coll, &one()).unwrap();
    let marker = first_stored_record(&x).expect("premise: X holds the cleanup marker");
    assert!(marker.marker && marker.is_empty_set(), "premise: stored row is a cleanup marker");
    assert_eq!(marker.source_lives, vec![l1], "premise: marker names only L1");
    assert!(marker.source_stamp() > n_from, "premise: marker stamp is above N's source stamp");

    // N arrives at X (lower stamp, naming L2).
    let n_entries = a_set_that_names(&x, vec![l2], n_from);
    takes(&x, &n_entries);
    assert_eq!(
        texts(&x.engine),
        ["zero", "one"],
        "CLAIM: N replaces the marker and stands whole on X because the marker does not name L2"
    );
}

/// X holds set S (naming L1) and has NOT received the delete. The cleanup marker of another
/// member that cleaned S up (naming L1, with a lower set id than S) arrives at X: S is removed
/// from X and the marker stands. A late chunk of S arriving afterwards is refused as lower.
#[test]
fn a_marker_naming_the_held_sets_life_replaces_it_without_the_delete_and_refuses_late_chunks() {
    let (a, x) = (member(), member());
    a.engine.create_collection_with_policy("shop", "orders", MergePolicy::Field, None).unwrap();
    a.engine.configure_vectors("shop", "orders", config()).unwrap();
    a.engine.insert(&orders(&a.engine), doc! { "_id": 1i64, "text": "life one" }).unwrap();
    let l1 = the_life_of(&a);
    let from = a.engine.read_source(&orders(&a.engine), &one(), &[]).unwrap().unwrap().stamp;
    takes(&x, &everything(&a.engine));

    // S is made later (so S's set id is strictly above the delete's / tombstone's HLC!).
    later();
    let s_entries = a_set_that_names(&x, vec![l1], from);
    takes(&x, &s_entries);
    assert_eq!(texts(&x.engine), ["zero", "one"], "premise: X holds S whole");

    // A deletes and cleans up S -> A's marker M names [L1] and has set == tombstone.hlc.
    takes(&a, &s_entries);
    a.engine.delete(&orders(&a.engine), &one()).unwrap();
    let (parent_a, shadow_a) = (orders(&a.engine), shadow(&a.engine));
    a.engine.delete_vectors_of_a_gone_document(&parent_a, &shadow_a, &one()).unwrap();
    let marker_entries = own_vector_entries(&a);
    assert_eq!(marker_entries.len(), 1, "premise: A logged one cleanup marker");
    let marker_rec =
        bson::deserialize_from_slice::<VectorRecord>(marker_entries[0].body.as_ref().unwrap())
            .unwrap();
    assert!(marker_rec.marker, "premise: marker flag set");
    assert_eq!(marker_rec.source_lives, vec![l1], "premise: marker names L1");

    // X has NOT received the delete, only A's marker.
    assert!(
        x.engine.get(&orders(&x.engine), &one()).unwrap().is_some(),
        "premise: doc still live on X"
    );
    takes(&x, &marker_entries);
    assert!(texts(&x.engine).is_empty(), "CLAIM: S is gone from X");
    let held = first_stored_record(&x).expect("CLAIM: the marker stands on X");
    assert!(held.marker && held.is_empty_set(), "CLAIM: the stored row is the marker");

    // A late chunk of S (higher set id, still naming L1) arriving afterwards is refused as lower.
    let refusals_before = x.engine.vector_removals().unwrap().len();
    later();
    let late_s = a_set_that_names(&x, vec![l1], from);
    takes(&x, &late_s[..1]);
    assert!(texts(&x.engine).is_empty(), "CLAIM: late chunk of S is refused by the marker");
    let removals = x.engine.vector_removals().unwrap();
    assert!(
        removals.len() > refusals_before
            && removals
                .last()
                .unwrap()
                .removal
                .refused
                .iter()
                .any(|r| { r.cause == kimmy_core::RefusalCause::LowerThanTheSetHeld }),
        "CLAIM: the refusal is named as LowerThanTheSetHeld"
    );
}

/// A client's empty set is NOT a cleanup marker: it carries `marker == false` and is ordered by
/// source stamp then set id, not by lives.
#[test]
fn a_clients_empty_set_is_not_a_marker_and_is_ordered_by_stamp() {
    let m = member();
    m.engine.create_collection_with_policy("shop", "orders", MergePolicy::Field, None).unwrap();
    m.engine.configure_vectors("shop", "orders", config()).unwrap();
    m.engine.insert(&orders(&m.engine), doc! { "_id": 1i64, "text": "life one" }).unwrap();
    let l1 = the_life_of(&m);
    let from = m.engine.read_source(&orders(&m.engine), &one(), &[]).unwrap().unwrap().stamp;

    // Client deletes vectors -> writes a client empty set (marker = false) naming L1.
    let (parent, vec_coll) = (orders(&m.engine), shadow(&m.engine));
    m.engine.delete_vectors_of_a_client(&parent, &vec_coll, &one()).unwrap();
    let client_empty = first_stored_record(&m).expect("premise: client empty set stored");
    assert!(
        client_empty.is_empty_set() && !client_empty.marker,
        "CLAIM: client empty set is not a marker"
    );

    // A newer set of the SAME life L1 (higher set id) MUST replace the client's empty set
    // (if it were mistakenly treated as a marker, it would refuse this set!).
    later();
    let newer_s = a_set_that_names(&m, vec![l1], from);
    takes(&m, &newer_s);
    assert_eq!(
        texts(&m.engine),
        ["zero", "one"],
        "CLAIM: a newer set of the same life replaces a client's empty set"
    );
}

/// A cleanup marker must name EVERY life a record names to outrank it, and a cleanup names only
/// the lives it found ended (never an alive life or an unlearned one).
#[test]
fn a_marker_must_name_every_life_of_a_record_and_cleanup_names_only_ended_lives() {
    let (a, b, x) = (member(), member(), member());
    a.engine.create_collection_with_policy("shop", "orders", MergePolicy::Field, None).unwrap();
    a.engine.configure_vectors("shop", "orders", config()).unwrap();
    a.engine.insert(&orders(&a.engine), doc! { "_id": 1i64, "text": "life one" }).unwrap();
    let l1 = the_life_of(&a);
    takes(&b, &everything(&a.engine));
    takes(&x, &everything(&a.engine));

    later();
    a.engine.delete(&orders(&a.engine), &one()).unwrap();
    takes(&b, &everything(&a.engine));
    later();
    b.engine.insert(&orders(&b.engine), doc! { "_id": 1i64, "text": "life two" }).unwrap();
    let l2 = the_life_of(&b);

    // X holds dead_set while L1 is still live, then takes A's delete and B's re-insert (so on X,
    // L1 is dead and L2 is alive, and dead_set stands until cleanup runs).
    let dead_set = a_set_that_names(&x, vec![l1], l1);
    takes(&x, &dead_set);
    takes(&x, &everything(&b.engine));
    let x_stamp = x.engine.read_source(&orders(&x.engine), &one(), &[]).unwrap().unwrap().stamp;

    // Run delete-arm cleanup on X: removes dead_set and writes the marker naming ONLY dead L1.
    let delete_entry = own(&a, OpKind::Delete);
    x.engine
        .delete_vectors_a_delete_ends(
            &orders(&x.engine),
            &shadow(&x.engine),
            &one(),
            delete_entry[0].stamp,
        )
        .unwrap();
    let marker = first_stored_record(&x).expect("premise: cleanup wrote marker");
    assert!(marker.marker, "premise: marker flag set");
    assert_eq!(marker.source_lives, vec![l1], "CLAIM: marker names ONLY dead L1, not alive L2");

    // A record naming BOTH [L1, L2] arrives at X (even with a lower stamp than the marker):
    // because the marker names only L1 and NOT L2, the two-life record outranks the marker!
    let low_stamp = Stamp::new(Hlc::new(1, 0), l1.node, l1.epoch);
    let both_set = a_set_that_names(&x, vec![l1, l2], low_stamp);
    let _ = x_stamp;
    takes(&x, &both_set);
    assert_eq!(
        texts(&x.engine),
        ["zero", "one"],
        "CLAIM: a marker naming only L1 does not outrank a record naming [L1, L2]"
    );

    // Now delete L2 as well so BOTH L1 and L2 are dead; cleanup must name BOTH (not cut to the
    // newest), so a late chunk of the older life L1 is still refused by the marker.
    later();
    x.engine.delete(&orders(&x.engine), &one()).unwrap();
    x.engine
        .delete_vectors_of_a_gone_document(&orders(&x.engine), &shadow(&x.engine), &one())
        .unwrap();
    let both_marker = first_stored_record(&x).expect("premise: marker after both dead");
    let mut expected_both = vec![l1, l2];
    expected_both.sort();
    assert_eq!(
        both_marker.source_lives, expected_both,
        "CLAIM: marker names both dead lives, never cut to the newest"
    );
    later();
    let late_l1 = a_set_that_names(&x, vec![l1], l1);
    takes(&x, &late_l1[..1]);
    assert!(
        texts(&x.engine).is_empty(),
        "CLAIM: late chunk of the older dead life L1 is refused by the two-life marker"
    );
}

/// Under `document` policy, a cleanup's marker is ordered by source stamp then set id, not by
/// lives: a higher-version set replaces a marker and a lower-version marker does not replace a
/// higher-version set.
#[test]
fn a_document_collections_marker_is_ordered_by_stamp() {
    let (a, b) = (member(), member());
    a.engine.create_collection_with_policy("shop", "orders", MergePolicy::Document, None).unwrap();
    a.engine.configure_vectors("shop", "orders", config()).unwrap();
    a.engine.insert(&orders(&a.engine), doc! { "_id": 1i64, "text": "v1" }).unwrap();
    let v1 = a.engine.read_source(&orders(&a.engine), &one(), &[]).unwrap().unwrap().stamp;
    takes(&b, &everything(&a.engine));

    // A deletes at T1 and cleans up -> writes a `document` cleanup marker (marker=true, lives=[]).
    let s1 = a_set_that_names(&a, Vec::new(), v1);
    takes(&a, &s1);
    later();
    a.engine.delete(&orders(&a.engine), &one()).unwrap();
    a.engine
        .delete_vectors_of_a_gone_document(&orders(&a.engine), &shadow(&a.engine), &one())
        .unwrap();
    let doc_marker = own_vector_entries(&a);
    assert_eq!(doc_marker.len(), 1, "premise: A logged one document cleanup marker");

    // B replaces at T2 > T1 and stores set S2 at T2.
    later();
    b.engine
        .replace(&orders(&b.engine), &one(), doc! { "_id": 1i64, "text": "v2" }, false)
        .unwrap();
    let v2 = b.engine.read_source(&orders(&b.engine), &one(), &[]).unwrap().unwrap().stamp;
    let s2 = a_set_that_names(&b, Vec::new(), v2);
    takes(&b, &s2);
    assert_eq!(texts(&b.engine), ["zero", "one"], "premise: B holds S2");

    // A's lower-stamp marker arrives at B: under `document` it MUST be refused (S2 stands).
    takes(&b, &doc_marker);
    assert_eq!(
        texts(&b.engine),
        ["zero", "one"],
        "CLAIM: under `document`, a lower-stamp marker does not replace a higher-stamp set"
    );

    // S2 arrives at A (holding the lower-stamp marker): S2 MUST replace the marker.
    takes(&a, &s2);
    assert_eq!(
        texts(&a.engine),
        ["zero", "one"],
        "CLAIM: under `document`, a higher-stamp set replaces a lower-stamp marker"
    );
}

// -- The door asks the ended-life test before set order --------------------------------------------------------------

/// A chunk of an ended life (even with a higher source stamp) arrives at a member that holds
/// the delete and a live new life (no tombstone, so no wake). The door refuses it before set
/// order, stores nothing of the ended life, and names the refusal in the removal record.
#[test]
fn an_arriving_chunk_of_an_ended_life_is_refused_and_named_with_no_tombstone() {
    let (a, b, x) = (member(), member(), member());
    a.engine.create_collection_with_policy("shop", "orders", MergePolicy::Field, None).unwrap();
    a.engine.configure_vectors("shop", "orders", config()).unwrap();
    a.engine.insert(&orders(&a.engine), doc! { "_id": 1i64, "text": "life one" }).unwrap();
    let l1 = the_life_of(&a);
    takes(&b, &everything(&a.engine));
    takes(&x, &everything(&a.engine));

    later();
    a.engine.delete(&orders(&a.engine), &one()).unwrap();
    later();
    a.engine.insert(&orders(&a.engine), doc! { "_id": 1i64, "text": "life two" }).unwrap();
    let l2 = the_life_of(&a);
    let n_from = a.engine.read_source(&orders(&a.engine), &one(), &[]).unwrap().unwrap().stamp;

    // B (unaware of the delete) edits life one at a HIGHER stamp than L2.
    later();
    b.engine
        .replace(&orders(&b.engine), &one(), doc! { "_id": 1i64, "text": "stale edit" }, false)
        .unwrap();
    let high_stamp = b.engine.read_source(&orders(&b.engine), &one(), &[]).unwrap().unwrap().stamp;
    assert!(high_stamp > n_from, "premise: ended-life chunk carries a higher stamp than L2");

    // X holds the delete and L2 (live document, NO tombstone!), and holds N for L2.
    takes(&x, &everything(&a.engine));
    assert!(
        x.engine.get(&orders(&x.engine), &one()).unwrap().is_some(),
        "premise: doc is live on X"
    );
    let n_set = a_set_that_names(&x, vec![l2], n_from);
    takes(&x, &n_set);
    assert_eq!(texts(&x.engine), ["zero", "one"], "premise: X holds N");

    // A chunk of ended life L1 arrives with a higher stamp than N: refused and named!
    let refusals_before = x.engine.vector_removals().unwrap().len();
    let stale_l1 = a_set_that_names(&x, vec![l1], high_stamp);
    takes(&x, &stale_l1[..1]);
    assert_eq!(
        texts(&x.engine),
        ["zero", "one"],
        "CLAIM: arriving chunk of ended life L1 is not stored over N"
    );
    let records = x.engine.vector_removals().unwrap();
    assert!(
        records.len() > refusals_before
            && records
                .last()
                .unwrap()
                .removal
                .refused
                .iter()
                .any(|r| { r.cause == kimmy_core::RefusalCause::MadeFromEndedLives }),
        "CLAIM: the ended-life refusal is named in the removal record: {records:?}"
    );

    // Also when X holds NO vectors at all (still live with L2): arriving chunk of ended life L1 is
    // refused and named, and nothing stands.
    let x_empty = member();
    takes(&x_empty, &everything(&a.engine));
    assert!(
        x_empty.engine.get(&orders(&x_empty.engine), &one()).unwrap().is_some(),
        "premise: doc is live on x_empty"
    );
    let stale_l1_empty = a_set_that_names(&x_empty, vec![l1], high_stamp);
    takes(&x_empty, &stale_l1_empty[..1]);
    assert!(
        texts(&x_empty.engine).is_empty(),
        "CLAIM (empty run): arriving chunk of ended life L1 is not stored"
    );
    assert!(
        x_empty.engine.vector_removals().unwrap().iter().any(|rec| {
            rec.removal
                .refused
                .iter()
                .any(|r| r.cause == kimmy_core::RefusalCause::MadeFromEndedLives)
        }),
        "CLAIM: refusal over empty run is also named"
    );
}

/// A member holds chunks of an old life with a HIGHER stamp, then takes the delete and a
/// live new life, then a set N of the new life arrives (at a LOWER stamp). The door removes the
/// held ended-life chunks first (recording their removal), so they do not bar N, and N is stored
/// whole.
#[test]
fn a_held_chunk_of_an_ended_life_with_higher_stamp_is_removed_and_recorded_before_set_order() {
    let (a, b, x) = (member(), member(), member());
    a.engine.create_collection_with_policy("shop", "orders", MergePolicy::Field, None).unwrap();
    a.engine.configure_vectors("shop", "orders", config()).unwrap();
    a.engine.insert(&orders(&a.engine), doc! { "_id": 1i64, "text": "life one" }).unwrap();
    let l1 = the_life_of(&a);
    takes(&b, &everything(&a.engine));
    takes(&x, &everything(&a.engine));

    later();
    a.engine.delete(&orders(&a.engine), &one()).unwrap();
    later();
    a.engine.insert(&orders(&a.engine), doc! { "_id": 1i64, "text": "life two" }).unwrap();
    let l2 = the_life_of(&a);
    let n_from = a.engine.read_source(&orders(&a.engine), &one(), &[]).unwrap().unwrap().stamp;

    // B edits life one at a HIGHER stamp than L2, and X holds B's two chunks of L1.
    later();
    b.engine
        .replace(&orders(&b.engine), &one(), doc! { "_id": 1i64, "text": "high old" }, false)
        .unwrap();
    let high_stamp = b.engine.read_source(&orders(&b.engine), &one(), &[]).unwrap().unwrap().stamp;
    assert!(high_stamp > n_from, "premise: old life's set has higher stamp than N");
    let old_set = a_set_that_names(&x, vec![l1], high_stamp);
    takes(&x, &old_set);
    assert_eq!(texts(&x.engine), ["zero", "one"], "premise: X holds old life's two chunks");

    // X now receives the delete and L2 (without running cleanup: old_set still stands on X).
    takes(&x, &everything(&a.engine));
    assert_eq!(texts(&x.engine), ["zero", "one"], "premise: held ended-life chunks still stand");

    // N (just 1 chunk at key 0, naming L2, at LOWER stamp than old_set) arrives at X.
    let removals_before = x.engine.vector_removals().unwrap().len();
    let mut n_one_chunk = a_set_that_names(&x, vec![l2], n_from);
    n_one_chunk.truncate(1);
    takes(&x, &n_one_chunk);

    let stored = x.engine.get_vectors(&shadow(&x.engine), &one()).unwrap();
    assert_eq!(stored.len(), 1, "CLAIM: N replaced old_set");
    assert_eq!(
        stored[0].source_lives,
        vec![l2],
        "CLAIM: N (new life L2) stands despite having a lower stamp than held old_set"
    );
    let records = x.engine.vector_removals().unwrap();
    assert!(
        records.len() > removals_before && !records.last().unwrap().removal.rows.is_empty(),
        "CLAIM: removing the held ended-life chunk wrote a removal record: {records:?}"
    );
}

/// Local put asks the exact same ended-life test before set order: a local put of a new life's set
/// removes held ended-life chunks even when those carry a higher stamp, and a local put of an
/// ended life's chunks is not stored.
#[test]
fn a_local_put_removes_held_ended_chunks_and_refuses_ended_life_chunks() {
    let (a, b, x) = (member(), member(), member());
    a.engine.create_collection_with_policy("shop", "orders", MergePolicy::Field, None).unwrap();
    a.engine.configure_vectors("shop", "orders", config()).unwrap();
    a.engine.insert(&orders(&a.engine), doc! { "_id": 1i64, "text": "life one" }).unwrap();
    let l1 = the_life_of(&a);
    takes(&b, &everything(&a.engine));
    takes(&x, &everything(&a.engine));

    later();
    a.engine.delete(&orders(&a.engine), &one()).unwrap();
    later();
    a.engine.insert(&orders(&a.engine), doc! { "_id": 1i64, "text": "life two" }).unwrap();
    let l2 = the_life_of(&a);
    let n_from = a.engine.read_source(&orders(&a.engine), &one(), &[]).unwrap().unwrap().stamp;

    later();
    b.engine
        .replace(&orders(&b.engine), &one(), doc! { "_id": 1i64, "text": "high old" }, false)
        .unwrap();
    let high_stamp = b.engine.read_source(&orders(&b.engine), &one(), &[]).unwrap().unwrap().stamp;
    assert!(high_stamp > n_from, "premise: old life's set has higher stamp than N");

    // X holds old life's higher-stamp set, then takes the delete + L2.
    let old_set = a_set_that_names(&x, vec![l1], high_stamp);
    takes(&x, &old_set);
    takes(&x, &everything(&a.engine));

    // Local put of ended life L1 (at an even higher stamp) is refused (stores 0) AND removes the
    // held ended-life chunks (with a removal record).
    let higher_stamp =
        Stamp::new(Hlc::new(high_stamp.hlc.wall_ms + 1_000, 0), high_stamp.node, high_stamp.epoch);
    let stale_local = vec![record_naming(higher_stamp, vec![l1])];
    assert_eq!(
        x.engine.put_vectors(&shadow(&x.engine), &one(), &stale_local).unwrap(),
        0,
        "CLAIM: a local put of ended-life chunks stores nothing"
    );
    assert!(
        texts(&x.engine).is_empty(),
        "CLAIM: held ended-life chunks were removed and the ended-life put was not stored"
    );

    // Put old_set back on a fresh member in the same state, then test local put of N (lower stamp,
    // live L2): succeeds and stores N whole!
    let y = member();
    takes(&y, &everything(&b.engine).into_iter().filter(|e| e.stamp <= l1).collect::<Vec<_>>());
    let old_y = a_set_that_names(&y, vec![l1], high_stamp);
    takes(&y, &old_y);
    takes(&y, &everything(&a.engine));
    let n_local = vec![record_naming(n_from, vec![l2])];
    assert_eq!(
        y.engine.put_vectors(&shadow(&y.engine), &one(), &n_local).unwrap(),
        1,
        "CLAIM: local put of live L2 removes held higher-stamp ended-life chunks and stores N"
    );
    let stored = y.engine.get_vectors(&shadow(&y.engine), &one()).unwrap();
    assert_eq!(stored.len(), 1);
    assert_eq!(stored[0].source_lives, vec![l2]);
}

/// Delete/re-insert race heal check: build the real end state of the race where member B holds
/// only the cleanup marker for the old life while members A and C hold the new life's set N (a
/// fixed point under anti-entropy, because B refused N's entries while lagging behind the delete).
/// A client then puts the document's vectors again on A — the hardest member for the heal, because
/// A is already healthy and the damaged member B must heal purely through replication — followed
/// by a full anti-entropy exchange. Every member must end holding the new set whole.
#[test]
fn a_client_re_put_after_the_delete_reinsert_race_heals_every_member() {
    let (a, b, c, d) = (member(), member(), member(), member());
    a.engine.create_collection_with_policy("shop", "orders", MergePolicy::Field, None).unwrap();
    a.engine.configure_vectors("shop", "orders", config()).unwrap();
    a.engine.insert(&orders(&a.engine), doc! { "_id": 1i64, "text": "life one" }).unwrap();
    let l1 = the_life_of(&a);
    let base = everything(&a.engine);
    takes(&b, &base);
    takes(&c, &base);
    takes(&d, &base);

    // Realistic anti-entropy exchange: deliver only entries above the receiver's witnessed vector.
    let sync_from = |to: &Member, from: &Member| {
        let vv = to.engine.witnessed_vector().unwrap();
        let batch: Vec<OplogEntry> = everything(&from.engine)
            .into_iter()
            .filter(|e| {
                let origin = kimmy_core::Origin::new(e.stamp.node, e.stamp.epoch);
                e.stamp.hlc > vv.get(origin)
            })
            .collect();
        if !batch.is_empty() {
            takes(to, &batch);
        }
    };

    // A deletes L1 and re-inserts L2 (stamp T1). Third member D learns L2 and makes set N naming [L2]
    // (origin D, distinct from A's delete/re-insert origin).
    later();
    a.engine.delete(&orders(&a.engine), &one()).unwrap();
    later();
    a.engine.insert(&orders(&a.engine), doc! { "_id": 1i64, "text": "life two" }).unwrap();
    let l2 = the_life_of(&a);
    sync_from(&d, &a);
    let n_read = d.engine.read_source(&orders(&d.engine), &one(), &[]).unwrap().unwrap();
    let n_set_id = d.engine.new_vector_set();
    let n_records: Vec<VectorRecord> = [(0u32, "new zero"), (1, "new one")]
        .into_iter()
        .map(|(chunk, text)| VectorRecord {
            source: one(),
            chunk,
            source_hlc: n_read.stamp.hlc,
            source_node: n_read.stamp.node,
            source_epoch: n_read.stamp.epoch,
            source_lives: n_read.lives.clone(),
            marker: false,
            set: n_set_id,
            vector: vec![chunk as f32, 1.0, 0.0, 0.0],
            text: text.to_string(),
            config: None,
            source_oldest: n_read.oldest,
            text_fp: None,
        })
        .collect();
    d.engine
        .put_vectors_of_a_client(&orders(&d.engine), &shadow(&d.engine), &one(), &n_records)
        .unwrap();

    // C (lagging, unaware of A's delete) edits L1 at a HIGHER stamp T2 > T1 and puts set S naming [L1].
    later();
    c.engine
        .replace(&orders(&c.engine), &one(), doc! { "_id": 1i64, "text": "old edit" }, false)
        .unwrap();
    let s_read = c.engine.read_source(&orders(&c.engine), &one(), &[]).unwrap().unwrap();
    assert!(s_read.stamp > n_read.stamp, "premise: S has a higher source stamp than N");
    let s_set_id = c.engine.new_vector_set();
    let s_records: Vec<VectorRecord> = [(0u32, "old zero"), (1, "old one")]
        .into_iter()
        .map(|(chunk, text)| VectorRecord {
            source: one(),
            chunk,
            source_hlc: s_read.stamp.hlc,
            source_node: s_read.stamp.node,
            source_epoch: s_read.stamp.epoch,
            source_lives: s_read.lives.clone(),
            marker: false,
            set: s_set_id,
            vector: vec![chunk as f32, 0.0, 1.0, 0.0],
            text: text.to_string(),
            config: None,
            source_oldest: s_read.oldest,
            text_fp: None,
        })
        .collect();
    c.engine
        .put_vectors_of_a_client(&orders(&c.engine), &shadow(&c.engine), &one(), &s_records)
        .unwrap();

    // Drive the delete/re-insert race on B:
    // 1. B syncs from C (takes edit + S while still lacking A's delete).
    sync_from(&b, &c);
    assert_eq!(
        texts(&b.engine),
        ["old zero", "old one"],
        "premise: B holds S before seeing delete"
    );
    // 2. B takes N's vector entries (origin D) while still lacking A's delete -> B refuses N
    //    (S > N by stamp) and witnesses D's entries!
    takes(&b, &own_vector_entries(&d));
    assert_eq!(
        texts(&b.engine),
        ["old zero", "old one"],
        "premise: B refused N while still holding S without the delete"
    );
    // 3. B now syncs from A (receives delete + L2) and cleans up after the delete -> B removes S
    //    and writes ONLY the cleanup marker for L1.
    let delete_a = own(&a, OpKind::Delete);
    sync_from(&b, &a);
    b.engine
        .delete_vectors_a_delete_ends(
            &orders(&b.engine),
            &shadow(&b.engine),
            &one(),
            delete_a[0].stamp,
        )
        .unwrap();

    // Full anti-entropy exchange across A, B, C, D: race end state is a fixed point where A and C
    // (and D) hold N while B holds ONLY the cleanup marker for old life L1.
    for _ in 0..3 {
        for (to, from) in [
            (&a, &d),
            (&c, &a),
            (&c, &d),
            (&a, &c),
            (&a, &b),
            (&c, &b),
            (&d, &b),
            (&b, &a),
            (&b, &c),
            (&b, &d),
        ] {
            sync_from(to, from);
        }
    }
    let b_row = first_stored_record(&b).expect("premise: B holds the marker for L1");
    assert!(
        b_row.marker && b_row.is_empty_set() && b_row.source_lives == vec![l1],
        "premise: race end state on B — only the marker for old life L1: {b_row:?}"
    );
    assert!(texts(&b.engine).is_empty(), "premise: B holds no vector chunks in race end state");
    assert_eq!(texts(&a.engine), ["new zero", "new one"], "premise: A holds N");
    assert_eq!(texts(&c.engine), ["new zero", "new one"], "premise: C holds N");

    // Heal: a client puts the document's vectors again on A (the hardest member: A is already
    // healthy holding N, so the damaged member B must heal purely via replication).
    later();
    let heal_read = a.engine.read_source(&orders(&a.engine), &one(), &[]).unwrap().unwrap();
    assert_eq!(heal_read.lives, vec![l2], "premise: L2 is the sole alive life");
    let heal_set_id = a.engine.new_vector_set();
    let heal_records: Vec<VectorRecord> = [(0u32, "healed zero"), (1, "healed one")]
        .into_iter()
        .map(|(chunk, text)| VectorRecord {
            source: one(),
            chunk,
            source_hlc: heal_read.stamp.hlc,
            source_node: heal_read.stamp.node,
            source_epoch: heal_read.stamp.epoch,
            source_lives: heal_read.lives.clone(),
            marker: false,
            set: heal_set_id,
            vector: vec![chunk as f32, 1.0, 0.0, 0.0],
            text: text.to_string(),
            config: None,
            source_oldest: heal_read.oldest,
            text_fp: None,
        })
        .collect();
    a.engine
        .put_vectors_of_a_client(&orders(&a.engine), &shadow(&a.engine), &one(), &heal_records)
        .unwrap();

    // Full anti-entropy exchange across A, B, C, D.
    for _ in 0..2 {
        for (to, from) in [(&b, &a), (&c, &a), (&d, &a), (&a, &b), (&c, &b), (&a, &c), (&b, &c)] {
            sync_from(to, from);
        }
    }

    let expected = vec!["healed zero".to_string(), "healed one".to_string()];
    assert_eq!(
        (texts(&a.engine), texts(&b.engine), texts(&c.engine)),
        (expected.clone(), expected.clone(), expected),
        "CLAIM: every member holds the new set after a client re-put on A and full exchange"
    );
}
