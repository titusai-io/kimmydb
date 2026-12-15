//! A vector record names the lives of the document it was made from.
//!
//! Under merge policy `field` a record's source stamp is the newest write merged into the document, which can be a write
//! to a life a delete had ended, so the stamp does not say which life the record is of. A record therefore carries
//! `source_lives`: the whole stamp of every life alive in the state it was made from, the same on every record of a set.
//! Under merge policy `document` the list is empty. The server fills it from the read that gives the version, the text
//! and the oldest cell; a client never supplies it. The key is always stored, and a record that lacks it does not decode.
//!
//! Public API only; the members exchange by hand.

use std::sync::Arc;
use std::time::Duration;

use bson::doc;
use kimmy_core::{
    ChunkSource, DocId, Hlc, MergePolicy, OplogEntry, ProviderConfig, Stamp, VectorConfig,
    VectorRecord,
};
use kimmy_storage::{CollectionMeta, Engine, WalkScope};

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

/// A member with `shop.orders` under `policy`, its vectors configured, and no document.
fn member(policy: MergePolicy) -> Member {
    let dir = tempfile::tempdir().unwrap();
    let engine = Arc::new(Engine::open(&dir.path().join("kimmy.redb")).unwrap());
    engine.create_collection_with_policy("shop", "orders", policy, None).unwrap();
    engine.configure_vectors("shop", "orders", config()).unwrap();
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

fn insert_the_document(m: &Member) {
    m.engine.insert(&orders(&m.engine), doc! { "_id": 1i64, "text": "the text" }).unwrap();
}

/// The set of two chunks the server makes of document 1 as `m` stores it now: the lives are those of the read that gives
/// the stamp.
fn made_by_the_server(m: &Member) -> Vec<VectorRecord> {
    let read = m.engine.read_source(&orders(&m.engine), &one(), &[]).unwrap().expect("premise");
    let set = m.engine.new_vector_set();
    [(0u32, "zero"), (1, "one")]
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
        .collect()
}

/// The `source_lives` of every stored row of document 1's vectors, as stored, in key order, and whether each row is an
/// empty set.
fn stored_lives(m: &Member) -> Vec<(bool, Vec<bson::Bson>)> {
    (0..2u32)
        .filter_map(|n| {
            let key = VectorRecord::id(&ChunkSource::from(&one()), n);
            m.engine.get(&shadow(&m.engine), &key).unwrap()
        })
        .map(|row| {
            let empty = row.get_array("vector").is_ok_and(|v| v.is_empty());
            let lives = row.get_array("source_lives").expect("CLAIM: the key is stored").clone();
            (empty, lives)
        })
        .collect()
}

fn a_life(stamp: Stamp) -> bson::Bson {
    bson::serialize_to_bson(&stamp).unwrap()
}

// -- The form --------------------------------------------------------------------------------------------------------

/// The key is always stored, an empty list included, and a record that lacks it does not decode: it is never read as one
/// with no lives.
#[test]
fn a_vector_record_carries_its_lives_and_one_without_the_key_does_not_decode() {
    let m = member(MergePolicy::Field);
    insert_the_document(&m);
    let with = made_by_the_server(&m).remove(0);
    assert_eq!(with.source_lives.len(), 1, "premise: a field document has one life");
    let without = VectorRecord { source_lives: Vec::new(), ..with.clone() };
    for (record, lives) in [(&with, 1usize), (&without, 0)] {
        let stored = bson::serialize_to_document(record).unwrap();
        assert_eq!(
            stored.get_array("source_lives").map(|a| a.len()).ok(),
            Some(lives),
            "CLAIM: the key is stored, and holds the lives: {stored:?}"
        );
        assert_eq!(
            bson::deserialize_from_document::<VectorRecord>(stored.clone()).unwrap(),
            *record,
            "CLAIM: the form round-trips"
        );
        let mut lacking = stored;
        lacking.remove("source_lives");
        assert!(
            bson::deserialize_from_document::<VectorRecord>(lacking).is_err(),
            "CLAIM: a record without the key does not decode"
        );
    }
}

/// The lives are read with the stamp, as the stored state has them: one life under `field` however many writes it has
/// merged (the record's stamp moves, the life's does not), and none under `document`.
#[test]
fn the_server_reads_the_alive_lives_with_the_version() {
    let field = member(MergePolicy::Field);
    insert_the_document(&field);
    let first = field.engine.read_source(&orders(&field.engine), &one(), &[]).unwrap().unwrap();
    assert_eq!(
        first.lives,
        [first.stamp],
        "CLAIM: a fresh document's one life is its creation's stamp"
    );
    later();
    field
        .engine
        .replace(&orders(&field.engine), &one(), doc! { "_id": 1i64, "text": "changed" }, false)
        .unwrap();
    let edited = field.engine.read_source(&orders(&field.engine), &one(), &[]).unwrap().unwrap();
    assert!(edited.stamp > first.stamp, "premise: the record's stamp moved");
    assert_eq!(edited.lives, first.lives, "CLAIM: and the life, which is the same, did not");

    let plain = member(MergePolicy::Document);
    insert_the_document(&plain);
    let read = plain.engine.read_source(&orders(&plain.engine), &one(), &[]).unwrap().unwrap();
    assert!(read.lives.is_empty(), "CLAIM: a `document` collection has no lives: {read:?}");
}

/// A deleted document has no alive life: the lives are the state's alive ones, and a tombstone's are all ended.
#[test]
fn a_deleted_document_has_no_alive_life() {
    let m = member(MergePolicy::Field);
    insert_the_document(&m);
    m.engine.delete(&orders(&m.engine), &one()).unwrap();
    let read = m.engine.read_source(&orders(&m.engine), &one(), &[]).unwrap().expect("premise");
    assert!(read.document.is_none(), "premise: a tombstone");
    assert!(read.lives.is_empty(), "CLAIM: no life is alive: {read:?}");
}

// -- The refusals (LF-f) ---------------------------------------------------------------------------------------------

/// A put to a `field` collection that names no life is refused, and so is a put to a `document` collection that names
/// one; nothing is stored. A put that names what the collection's records name is taken.
#[test]
fn a_put_that_names_lives_its_collection_cannot_have_is_refused() {
    let field = member(MergePolicy::Field);
    insert_the_document(&field);
    let none = made_by_the_server(&field)
        .into_iter()
        .map(|r| VectorRecord { source_lives: Vec::new(), ..r })
        .collect::<Vec<_>>();
    assert!(
        field.engine.put_vectors(&shadow(&field.engine), &one(), &none).is_err(),
        "CLAIM: a record of a `field` collection with no life is refused"
    );
    assert!(stored_lives(&field).is_empty(), "CLAIM: and nothing is stored");
    let whole = made_by_the_server(&field);
    assert_eq!(
        field.engine.put_vectors(&shadow(&field.engine), &one(), &whole).unwrap(),
        2,
        "CLAIM: the server's own set is taken"
    );

    let plain = member(MergePolicy::Document);
    insert_the_document(&plain);
    let some = made_by_the_server(&plain)
        .into_iter()
        .map(|r| VectorRecord {
            source_lives: vec![Stamp::new(r.source_hlc, r.source_node, r.source_epoch)],
            marker: false,
            ..r
        })
        .collect::<Vec<_>>();
    assert!(
        plain.engine.put_vectors(&shadow(&plain.engine), &one(), &some).is_err(),
        "CLAIM: a record of a `document` collection that names a life is refused"
    );
    assert!(stored_lives(&plain).is_empty(), "CLAIM: and nothing is stored");
    let whole = made_by_the_server(&plain);
    assert_eq!(plain.engine.put_vectors(&shadow(&plain.engine), &one(), &whole).unwrap(), 2);
}

/// The records of one write name one list of lives: a set is made from one state.
#[test]
fn the_records_of_one_set_name_one_list_of_lives() {
    let m = member(MergePolicy::Field);
    insert_the_document(&m);
    let mut records = made_by_the_server(&m);
    records[1].source_lives =
        vec![Stamp::new(Hlc::new(1, 0), records[0].source_node, records[0].source_epoch)];
    assert!(
        m.engine.put_vectors(&shadow(&m.engine), &one(), &records).is_err(),
        "CLAIM: a write whose records name different lives is refused"
    );
    assert!(stored_lives(&m).is_empty(), "CLAIM: and none of it is stored");
}

/// LF-f, the `document` guard: no row a `document` collection holds names a life, whoever wrote it: the server's set, the
/// client's empty set, and a cleanup's.
#[test]
fn a_document_collections_records_name_no_life() {
    let m = member(MergePolicy::Document);
    insert_the_document(&m);
    let set = made_by_the_server(&m);
    m.engine.put_vectors(&shadow(&m.engine), &one(), &set).unwrap();
    assert_eq!(stored_lives(&m), vec![(false, vec![]), (false, vec![])], "CLAIM: the server's set");
    let (parent, shadow) = (orders(&m.engine), shadow(&m.engine));
    m.engine.delete_vectors_of_a_client(&parent, &shadow, &one()).unwrap();
    assert_eq!(stored_lives(&m), vec![(true, vec![])], "CLAIM: the client's empty set");
    // A set again, then the delete and the cleanup after it.
    later();
    let set = made_by_the_server(&m);
    m.engine.put_vectors(&shadow, &one(), &set).unwrap();
    later();
    m.engine.delete(&parent, &one()).unwrap();
    m.engine.delete_vectors_of_a_gone_document(&parent, &shadow, &one()).unwrap();
    assert_eq!(stored_lives(&m), vec![(true, vec![])], "CLAIM: the cleanup's empty set");
}

// -- Who writes them -------------------------------------------------------------------------------------------------

/// Under `field` the client's delete of a document's vectors writes its empty set naming the lives alive in the state it
/// stands in, and a cleanup after the delete writes its empty set naming the lives the state lists as ended.
#[test]
fn a_clients_empty_set_names_the_alive_lives_and_a_cleanups_the_ended_ones() {
    let m = member(MergePolicy::Field);
    insert_the_document(&m);
    let life = m.engine.read_source(&orders(&m.engine), &one(), &[]).unwrap().unwrap().lives;
    assert_eq!(life.len(), 1, "premise: one life");
    let set = made_by_the_server(&m);
    m.engine.put_vectors(&shadow(&m.engine), &one(), &set).unwrap();
    assert_eq!(
        stored_lives(&m),
        vec![(false, vec![a_life(life[0])]); 2],
        "CLAIM: the server's set names the life"
    );
    let (parent, shadow) = (orders(&m.engine), shadow(&m.engine));
    m.engine.delete_vectors_of_a_client(&parent, &shadow, &one()).unwrap();
    assert_eq!(
        stored_lives(&m),
        vec![(true, vec![a_life(life[0])])],
        "CLAIM: the client's empty set names the life alive in the state"
    );
    later();
    let set = made_by_the_server(&m);
    m.engine.put_vectors(&shadow, &one(), &set).unwrap();
    later();
    m.engine.delete(&parent, &one()).unwrap();
    m.engine.delete_vectors_of_a_gone_document(&parent, &shadow, &one()).unwrap();
    assert_eq!(
        stored_lives(&m),
        vec![(true, vec![a_life(life[0])])],
        "CLAIM: the cleanup's empty set names the life it found ended"
    );
}

// -- The wire and the backup -----------------------------------------------------------------------------------------

/// The form that travels and the form that is stored are one: a member that takes a set by entries holds the same lives,
/// and a restore of a backup holds them too.
#[test]
fn the_lives_travel_with_the_rows_and_survive_a_backup() {
    let a = member(MergePolicy::Field);
    let b = member(MergePolicy::Field);
    insert_the_document(&a);
    b.engine.apply_batch(&everything(&a.engine)).unwrap();
    later();
    let set = made_by_the_server(&a);
    a.engine.put_vectors(&shadow(&a.engine), &one(), &set).unwrap();
    let life = a.engine.read_source(&orders(&a.engine), &one(), &[]).unwrap().unwrap().lives[0];
    b.engine.apply_batch(&everything(&a.engine)).unwrap();
    assert_eq!(
        stored_lives(&b),
        vec![(false, vec![a_life(life)]); 2],
        "CLAIM: a member that takes the rows by entries holds the lives they name"
    );
    let mut backup = Vec::new();
    a.engine.backup_to(&mut backup, WalkScope::Request).expect("premise: a backup");
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("kimmy.redb");
    kimmy_storage::backup::restore(&path, &mut backup.as_slice()).expect("premise: a restore");
    let restored = Member { engine: Arc::new(Engine::open(&path).unwrap()), _dir: dir };
    assert_eq!(
        stored_lives(&restored),
        vec![(false, vec![a_life(life)]); 2],
        "CLAIM: a restored member holds the lives too"
    );
}

/// Every non-marker write into a `field` collection is refused at `put_a_set` when it names no life:
/// plain chunks, a client put, a non-marker empty set, the owner's empty set, and a replacement of
/// vectors made under another configuration. Only the cleanup's marker may omit lives.
#[test]
fn a_non_marker_field_record_naming_no_life_is_refused_at_put_a_set() {
    let m = member(MergePolicy::Field);
    insert_the_document(&m);
    let parent = orders(&m.engine);
    let vec_coll = shadow(&m.engine);
    let read = m.engine.read_source(&parent, &one(), &[]).unwrap().expect("premise: stored");
    let life = read.lives.clone();
    assert_eq!(life.len(), 1, "premise: one alive life");

    // 1. Plain chunks naming no life via `put_vectors`.
    let no_lives_chunks: Vec<VectorRecord> = made_by_the_server(&m)
        .into_iter()
        .map(|r| VectorRecord { source_lives: Vec::new(), ..r })
        .collect();
    assert!(
        m.engine.put_vectors(&vec_coll, &one(), &no_lives_chunks).is_err(),
        "CLAIM: a non-marker chunk set naming no life is refused"
    );
    assert!(stored_lives(&m).is_empty(), "CLAIM: and nothing is stored");

    // 2. Client put naming no life via `put_vectors_of_a_client`.
    assert!(
        m.engine.put_vectors_of_a_client(&parent, &vec_coll, &one(), &no_lives_chunks).is_err(),
        "CLAIM: a client put naming no life is refused"
    );
    assert!(stored_lives(&m).is_empty(), "CLAIM: and nothing is stored");

    // 3. A non-marker empty set naming no life via `put_vectors`.
    let empty_no_lives = VectorRecord::empty_set(
        one(),
        read.stamp,
        m.engine.new_vector_set(),
        read.oldest,
        Vec::new(),
        None,
        None,
    );
    assert!(
        m.engine.put_vectors(&vec_coll, &one(), &[empty_no_lives]).is_err(),
        "CLAIM: a non-marker empty set naming no life is refused"
    );
    assert!(stored_lives(&m).is_empty(), "CLAIM: and nothing is stored");

    // 4. The owner's empty set naming no life via `put_an_empty_set_of_the_owner`.
    assert!(
        m.engine
            .put_an_empty_set_of_the_owner(&vec_coll, &one(), read.stamp, Vec::new(), 7, [1; 16])
            .is_err(),
        "CLAIM: the owner's empty set naming no life is refused"
    );
    assert!(stored_lives(&m).is_empty(), "CLAIM: and nothing is stored");

    // 5. Replacing vectors made under another configuration with no lives is refused and leaves
    //    the held set intact.
    let mut old_cfg_set = made_by_the_server(&m);
    for r in &mut old_cfg_set {
        r.config = Some(1);
    }
    assert_eq!(m.engine.put_vectors(&vec_coll, &one(), &old_cfg_set).unwrap(), 2);
    assert!(
        m.engine
            .replace_vectors_made_under_another(
                &vec_coll,
                &one(),
                read.stamp,
                Vec::new(),
                2,
                [2; 16],
                kimmy_core::Unstamped::Stale,
            )
            .is_err(),
        "CLAIM: replace_vectors_made_under_another naming no life is refused"
    );
    assert_eq!(
        stored_lives(&m),
        vec![(false, vec![a_life(life[0])]); 2],
        "CLAIM: the refusal leaves the previously stored set untouched"
    );
}

/// A replicated vector record naming a life the receiver has not learned yet is taken at the
/// arrival door and held aside, not stored or served, does not stall replication, and converges
/// once both members exchange the rest of their logs. The local lives check guards local puts only,
/// never replication arrival.
#[test]
fn a_replicated_record_naming_a_life_the_receiver_has_not_learned_is_held_aside_and_converges() {
    let dir_a = tempfile::tempdir().unwrap();
    let dir_b = tempfile::tempdir().unwrap();
    let a = Member {
        engine: Arc::new(Engine::open(&dir_a.path().join("kimmy.redb")).unwrap()),
        _dir: dir_a,
    };
    let b = Member {
        engine: Arc::new(Engine::open(&dir_b.path().join("kimmy.redb")).unwrap()),
        _dir: dir_b,
    };

    // Both members share only the collection and its vector configuration; B has not seen A's
    // document insert, so B has not learned the life that A's insert creates.
    a.engine.create_collection_with_policy("shop", "orders", MergePolicy::Field, None).unwrap();
    a.engine.configure_vectors("shop", "orders", config()).unwrap();
    let ddl = everything(&a.engine);
    b.engine.apply_batch(&ddl).unwrap();

    later();
    insert_the_document(&a);
    let life_a = a.engine.read_source(&orders(&a.engine), &one(), &[]).unwrap().unwrap().lives;
    assert_eq!(life_a.len(), 1, "premise: A's insert creates one life");
    let set = made_by_the_server(&a);
    a.engine.put_vectors(&shadow(&a.engine), &one(), &set).unwrap();

    // Deliver ONLY the vector entries to B first, withholding the parent document's insert so B
    // has not learned `life_a`.
    let vec_coll_id = shadow(&a.engine).id;
    let vector_entries: Vec<OplogEntry> = everything(&a.engine)
        .into_iter()
        .filter(|e| e.collection == vec_coll_id && e.kind.is_document())
        .collect();
    assert_eq!(vector_entries.len(), 2, "premise: A logged two vector chunks");
    assert!(
        b.engine.read_source(&orders(&b.engine), &one(), &[]).unwrap().is_none(),
        "premise: B has not learned A's document or its life yet"
    );

    b.engine.apply_batch(&vector_entries).expect(
        "CLAIM: arrival applies a replicated record naming an unlearned life without stalling",
    );
    assert!(stored_lives(&b).is_empty(), "CLAIM: B stores none of the records, and serves none");
    let aside = b.engine.vector_records_aside(&shadow(&b.engine), &one()).unwrap();
    assert_eq!(
        aside.iter().map(|e| e.stamp).collect::<Vec<_>>(),
        vector_entries.iter().map(|e| e.stamp).collect::<Vec<_>>(),
        "CLAIM: B holds both records aside, as the entries they arrived as"
    );

    // Replication is not stalled: a subsequent write on A and full exchange converge both members
    // to identical document and vector state.
    later();
    a.engine.insert(&orders(&a.engine), doc! { "_id": 2i64, "text": "after" }).unwrap();
    b.engine.apply_batch(&everything(&a.engine)).unwrap();
    a.engine.apply_batch(&everything(&b.engine)).unwrap();

    let read_a = a.engine.read_source(&orders(&a.engine), &one(), &[]).unwrap().unwrap();
    let read_b = b.engine.read_source(&orders(&b.engine), &one(), &[]).unwrap().unwrap();
    assert_eq!(read_a.lives, life_a, "premise: A holds its life");
    assert_eq!(read_b.lives, read_a.lives, "CLAIM: B learned A's life after exchange");
    assert_eq!(read_b.document, read_a.document, "CLAIM: documents converged");
    assert_eq!(
        b.engine.get_vectors(&shadow(&b.engine), &one()).unwrap(),
        a.engine.get_vectors(&shadow(&a.engine), &one()).unwrap(),
        "CLAIM: vectors converged on both members"
    );
    assert!(
        b.engine.get(&orders(&b.engine), &DocId::Int64(2)).unwrap().is_some(),
        "CLAIM: later replicated writes arrived after the unlearned-life vectors (no stall)"
    );
    assert_eq!(
        stored_lives(&b),
        vec![(false, vec![a_life(life_a[0])]); 2],
        "CLAIM: B stores the records with their life intact once it learns it"
    );
    assert_eq!(b.engine.vector_rows_aside(), 0, "CLAIM: B's side is empty");
}
