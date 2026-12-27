//! The records and entries whose merge state is not stored (ADR-308): which writes give them, that every reader is told
//! what the stored state would tell it, and that members with one form and the other agree.

use bson::{Document, doc};
use kimmy_core::merge_state::{MergeState, WriterId};
use kimmy_core::{DocId, DocRecord, Epoch, Hlc, MergePolicy, NodeId, OpKind, OplogEntry, Stamp};
use proptest::prelude::*;
use redb::{ReadableDatabase, ReadableTable};

use crate::codec::{self, FRESH_FORMAT_VERSION, META_FORMAT_VERSION};
use crate::meta::CollectionMeta;
use crate::{Engine, StorageError, WalkScope};

fn open() -> (Engine, tempfile::TempDir) {
    let dir = tempfile::tempdir().unwrap();
    (Engine::open(&dir.path().join("kimmy.redb")).unwrap(), dir)
}

fn field(e: &Engine) -> CollectionMeta {
    e.create_collection_with_policy("app", "f", MergePolicy::Field, None).unwrap()
}

fn row(e: &Engine, c: &CollectionMeta, id: i64) -> Vec<u8> {
    let key = crate::docs::doc_key(&DocId::Int64(id)).unwrap();
    let txn = e.db().begin_read().unwrap();
    let docs = txn.open_table(crate::tables::DOCS).unwrap();
    docs.get((c.id.0, key.as_slice())).unwrap().expect("a row").value().to_vec()
}

/// The version of each document entry of the log, in its order.
fn entry_versions(e: &Engine) -> Vec<(OpKind, u8)> {
    let txn = e.db().begin_read().unwrap();
    let oplog = txn.open_table(crate::tables::OPLOG).unwrap();
    oplog
        .iter()
        .unwrap()
        .map(|row| {
            let (key, value) = row.unwrap();
            let entry = codec::decode_oplog_entry(key.value(), value.value()).unwrap();
            (entry.kind, value.value()[0])
        })
        .filter(|(kind, _)| kind.is_document())
        .collect()
}

fn stamp(ms: u64) -> Stamp {
    Stamp::new(Hlc::new(ms, 3), NodeId::from_bytes([5; 16]), Epoch::ZERO)
}

/// The record of a fresh insert of `document` at `stamp`, with its state.
fn fresh(stamp: Stamp, document: &Document) -> DocRecord {
    let writer = WriterId { node: stamp.node, epoch: stamp.epoch };
    let (state, _) =
        MergeState::encode_fresh_insert_compact(writer, stamp.hlc, document).expect("a state");
    DocRecord::live(stamp, bson::serialize_to_vec(document).unwrap()).with_meta(state)
}

/// The record as schema 18 stored it.
fn with_its_state(record: &DocRecord) -> Vec<u8> {
    codec::encode_doc_record_parts(&record.stamp, false, &record.body, record.meta.as_deref())
}

#[test]
fn an_insert_stores_no_state_whichever_way_it_comes_and_a_later_write_does() {
    let (e, _dir) = open();
    let f = field(&e);
    e.insert(&f, doc! { "_id": 1_i64, "a": { "b": [1, 2] } }).unwrap();
    e.insert_many(&f, (2..5_i64).map(|id| doc! { "_id": id, "n": id }).collect()).unwrap();
    for id in 1..5 {
        assert_eq!(row(&e, &f, id)[0], FRESH_FORMAT_VERSION, "document {id}");
    }
    assert_eq!(entry_versions(&e), vec![(OpKind::Insert, FRESH_FORMAT_VERSION); 4]);

    e.replace(&f, &DocId::Int64(1), doc! { "_id": 1_i64, "a": 2 }, false).unwrap();
    assert_eq!(row(&e, &f, 1)[0], META_FORMAT_VERSION, "a state with a second write is stored");
    e.delete(&f, &DocId::Int64(2)).unwrap();
    assert_eq!(row(&e, &f, 2)[0], META_FORMAT_VERSION, "and so is a tombstone's");
    e.insert(&f, doc! { "_id": 2_i64, "again": true }).unwrap();
    assert_eq!(row(&e, &f, 2)[0], META_FORMAT_VERSION, "and that of an insert over a tombstone");
    let later: Vec<_> = entry_versions(&e).split_off(4);
    assert!(later.iter().all(|(_, version)| *version == META_FORMAT_VERSION), "{later:?}");
}

/// A write to a document whose state is not stored gives the state it would have given over the stored one.
#[test]
fn a_write_over_a_record_of_either_form_gives_the_same_state() {
    let (e, _dir) = open();
    let f = field(&e);
    let key = crate::docs::doc_key(&DocId::Int64(1)).unwrap();
    e.insert(&f, doc! { "_id": 1_i64, "a": 1, "b": { "c": 2 } }).unwrap();
    let inserted = codec::decode_doc_record_with_meta(&row(&e, &f, 1)).unwrap();
    let (other, _other_dir) = open();
    let g = field(&other);
    other.apply_remote(&g, &entry_of(g.id, &inserted)).unwrap();
    // The other member holds it as schema 18 stored it.
    {
        let db = other.db();
        let txn = db.begin_write().unwrap();
        txn.open_table(crate::tables::DOCS)
            .unwrap()
            .insert((g.id.0, key.as_slice()), with_its_state(&inserted).as_slice())
            .unwrap();
        txn.commit().unwrap();
    }
    assert_eq!((row(&e, &f, 1)[0], row(&other, &g, 1)[0]), (3, 2), "premise: one of each");

    e.replace(&f, &DocId::Int64(1), doc! { "_id": 1_i64, "a": 5, "b": { "c": 2 } }, false).unwrap();
    let written = e
        .read_oplog_from(Hlc::ZERO, 100, WalkScope::Background)
        .unwrap()
        .into_iter()
        .rfind(|entry| entry.kind.is_document())
        .unwrap();
    assert!(other.apply_remote(&g, &written).unwrap());
    assert_eq!(row(&e, &f, 1), row(&other, &g, 1));
}

fn entry_of(collection: kimmy_core::CollectionId, record: &DocRecord) -> OplogEntry {
    let document = record.document().unwrap().unwrap();
    OplogEntry {
        stamp: record.stamp,
        kind: OpKind::Insert,
        collection,
        doc_id: Some(DocId::try_from_bson(document.get("_id").unwrap()).unwrap()),
        body: Some(record.body.clone()),
        meta: record.meta.clone(),
    }
}

/// What a peer sends is stored without its state only if the state is the one the document gives.
#[test]
fn a_state_that_is_not_the_documents_own_is_stored() {
    let record = fresh(stamp(100), &doc! { "_id": 1_i64, "a": 1 });
    assert_eq!(codec::encode_doc_record(&record)[0], FRESH_FORMAT_VERSION);

    let of_another_document = DocRecord {
        meta: fresh(stamp(100), &doc! { "_id": 1_i64, "a": 2 }).meta,
        ..record.clone()
    };
    let at_another_stamp = DocRecord { stamp: stamp(101), ..record.clone() };
    let deleted = DocRecord { deleted: true, ..record.clone() };
    let not_a_document = DocRecord { body: vec![1, 2, 3], ..record.clone() };
    for other in [of_another_document, at_another_stamp, deleted, not_a_document] {
        let stored = codec::encode_doc_record(&other);
        assert_eq!(stored[0], META_FORMAT_VERSION);
        assert_eq!(codec::decode_doc_record_with_meta(&stored).unwrap(), other);
    }
}

#[test]
fn a_record_that_does_not_give_the_state_it_was_stored_with_is_corrupt() {
    let record = fresh(stamp(100), &doc! { "_id": 1_i64, "a": 1_i64 });
    let stored = codec::encode_doc_record(&record);
    let entry = entry_of(kimmy_core::CollectionId(7), &record);
    let key = codec::oplog_key(&entry.stamp);
    let logged = codec::encode_oplog_entry(&entry);
    assert_eq!((stored[0], logged[0]), (FRESH_FORMAT_VERSION, FRESH_FORMAT_VERSION), "premise");
    let corrupt = |found: Result<(), StorageError>| {
        assert!(matches!(found, Err(StorageError::Corrupt(_))), "{found:?}");
    };

    // One bit of the hash, and one of the number in the body.
    for at in [1 + codec::STAMP_LEN + 1, stored.len() - 2] {
        let mut changed = stored.clone();
        changed[at] ^= 1;
        corrupt(codec::decode_doc_record_with_meta(&changed).map(drop));
    }
    let mut changed = logged.clone();
    *changed.last_mut().unwrap() ^= 1;
    corrupt(codec::decode_oplog_entry(&key, &changed).map(drop));
    let mut tombstone = stored.clone();
    tombstone[1 + codec::STAMP_LEN] = 1;
    corrupt(codec::decode_doc_record(&tombstone).map(drop));
    for len in 0..logged.len() {
        assert!(codec::decode_oplog_entry(&key, &logged[..len]).is_err(), "cut at {len}");
    }
}

fn value() -> impl Strategy<Value = bson::Bson> {
    let leaf = prop_oneof![
        any::<i32>().prop_map(bson::Bson::Int32),
        any::<i64>().prop_map(bson::Bson::Int64),
        any::<u64>().prop_map(|bits| bson::Bson::Double(f64::from_bits(bits))),
        ".{0,40}".prop_map(bson::Bson::String),
        any::<bool>().prop_map(bson::Bson::Boolean),
        Just(bson::Bson::Null),
    ];
    leaf.prop_recursive(3, 24, 5, |inner| {
        prop_oneof![
            prop::collection::vec(inner.clone(), 0..5).prop_map(bson::Bson::Array),
            prop::collection::vec(("[a-d.$]{0,3}", inner), 0..5)
                .prop_map(|fields| bson::Bson::Document(fields.into_iter().collect())),
        ]
    })
}

proptest! {
    /// Every reader is told of the short form what it is told of the long one, for any document.
    #[test]
    fn every_reader_is_told_the_same_of_both_forms(
        fields in prop::collection::vec(("[a-e.$]{0,3}", value()), 0..8),
        id in any::<i64>(),
    ) {
        let mut document = doc! { "_id": id };
        document.extend(fields.into_iter().collect::<Document>());
        let record = fresh(stamp(100), &document);
        let (short, long) = (codec::encode_doc_record(&record), with_its_state(&record));
        prop_assert_eq!((short[0], long[0]), (FRESH_FORMAT_VERSION, META_FORMAT_VERSION));
        prop_assert!(short.len() < long.len());

        let other = Stamp::new(Hlc::new(1, 0), NodeId::from_bytes([6; 16]), Epoch::ZERO);
        let asked = [stamp(99), stamp(100), stamp(101), other];
        let bits = |record: DocRecord| (record.stamp, record.deleted, record.body, record.meta);
        for raw in [&short, &long] {
            prop_assert_eq!(bits(codec::decode_doc_record_with_meta(raw).unwrap()), bits(record.clone()));
            prop_assert_eq!(codec::decode_doc_record(raw).unwrap().meta, None);
            let seen = codec::doc_record_seen_raw(raw, &asked).unwrap();
            prop_assert_eq!(&seen.covers, &vec![true, true, false, false]);
            prop_assert_eq!(&codec::doc_record_seen(&record, raw, &asked).unwrap(), &seen);
        }
        prop_assert_eq!(
            codec::doc_record_seen_raw(&short, &asked).unwrap(),
            codec::doc_record_seen_raw(&long, &asked).unwrap()
        );
        prop_assert_eq!(codec::doc_record_view(&short).unwrap(), codec::doc_record_view(&long).unwrap());
        prop_assert_eq!(codec::doc_record_state_hash(&short), codec::doc_record_state_hash(&long));
        prop_assert_eq!(codec::doc_record_header(&short).unwrap(), codec::doc_record_header(&long).unwrap());
        prop_assert_eq!(codec::doc_record_live_body(&short).unwrap(), codec::doc_record_live_body(&long).unwrap());
    }
}
