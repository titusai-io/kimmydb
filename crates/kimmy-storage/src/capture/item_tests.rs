//! The items of a payload, one by one, and the bytes of each.

use kimmy_core::{CollectionId, DocId, DocRecord, Epoch, Hlc, NodeId, OpKind, OplogEntry, Stamp};
use redb::TableHandle as _;

use super::numbers::{self, Stored};
use super::payload::{Document, Item, items};
use crate::codec;

fn encoded(item: Item<'_>) -> Vec<u8> {
    let mut out = Vec::new();
    item.encode_into(&mut out);
    assert_eq!(out.len(), item.encoded_len(), "{item:?}");
    out
}

fn is(item: Item<'_>, bytes: &[u8]) {
    assert_eq!(encoded(item), bytes, "the format of {item:?} is fixed");
    let read: Vec<_> = items(bytes).collect::<Result<_, _>>().unwrap();
    assert_eq!(read, vec![item]);
}

#[test]
fn an_entry_is_these_bytes() {
    let item = Item::Entry { key: &[7, 8], value: &[9], arrival: None };
    is(item, &[1, 2, 7, 8, 1, 9]);
}

#[test]
fn an_entry_that_arrived_is_these_bytes() {
    let item = Item::Entry { key: &[7, 8], value: &[9], arrival: Some(0x0102) };
    is(item, &[2, 2, 7, 8, 1, 9, 2, 1, 0, 0, 0, 0, 0, 0]);
}

#[test]
fn a_document_reference_is_these_bytes() {
    is(Item::Document { entry: 300, key: &[5] }, &[3, 0xac, 0x02, 1, 5]);
}

#[test]
fn a_row_put_is_these_bytes() {
    is(Item::Put { table: 20, key: &[], value: &[1, 2] }, &[4, 20, 0, 2, 1, 2]);
    let long = vec![6; 200];
    let mut bytes = vec![4, 1, 0, 0xc8, 0x01];
    bytes.extend_from_slice(&long);
    is(Item::Put { table: 1, key: &[], value: &long }, &bytes);
}

#[test]
fn a_row_deleted_is_these_bytes() {
    is(Item::Delete { table: 4, key: &[1, 2, 3] }, &[5, 4, 3, 1, 2, 3]);
}

fn stamp() -> Stamp {
    Stamp::new(Hlc::new(1_234, 5), NodeId::from_bytes([3; 16]), Epoch::ZERO)
}

/// The document that an entry gives is what `codec` stores for the same write, for every kind of id, live and deleted,
/// with a merge state and without.
#[test]
fn the_document_of_an_entry_is_the_record_that_is_stored() {
    let ids = [
        DocId::ObjectId(bson::oid::ObjectId::from_bytes([9; 12])),
        DocId::String("né".into()),
        DocId::String(String::new()),
        DocId::Int64(-2),
        DocId::Binary { subtype: 0, bytes: vec![1, 2, 3] },
        DocId::Binary { subtype: 4, bytes: vec![1; 16] },
    ];
    for id in ids {
        for meta in
            [None, Some(vec![]), Some(vec![4; 127]), Some(vec![4; 128]), Some(vec![4; 70_000])]
        {
            let live = bson::serialize_to_vec(&bson::doc! { "_id": id.to_bson(), "v": 1 }).unwrap();
            for body in [Some(live), None] {
                let entry = OplogEntry {
                    stamp: stamp(),
                    kind: if body.is_some() { OpKind::Replace } else { OpKind::Delete },
                    collection: CollectionId(77),
                    doc_id: Some(id.clone()),
                    body: body.clone(),
                    meta: meta.clone(),
                };
                let mut record = match body {
                    Some(body) => DocRecord { stamp: stamp(), deleted: false, body, meta: None },
                    None => DocRecord::tombstone_of(stamp(), &id),
                };
                record.meta = meta.clone();
                let stored = codec::encode_doc_record(&record);
                let (key, value) =
                    (codec::oplog_key(&entry.stamp), codec::encode_oplog_entry(&entry));
                let document = Document::of(&key, &value).unwrap();
                assert_eq!(document.collection, 77);
                assert_eq!(document.record(), stored, "{id:?}");
                assert!(document.is(&stored));
                for at in 0..stored.len().min(400) {
                    let mut other = stored.clone();
                    other[at] ^= 1;
                    assert!(!document.is(&other), "byte {at} of {id:?} is compared");
                }
                assert!(!document.is(&stored[..stored.len() - 1]));
                assert!(!document.is(&[stored.as_slice(), &[0]].concat()));
            }
        }
    }
}

/// The composition is part of the payload format: these bytes stay what they are when `codec` changes.
#[test]
fn the_composition_of_a_document_is_fixed() {
    let key = [0xab; 44];
    // Version 2, kind 3, collection 5, an integer id, a body of two bytes, a merge state of one.
    let mut value = vec![2, 3, 0, 0, 0, 0, 0, 0, 0, 5];
    value.extend_from_slice(&[0, 0, 0, 9, 3, 0, 0, 0, 0, 0, 0, 1, 2]);
    value.extend_from_slice(&[0, 0, 0, 2, 0xb0, 0xb1]);
    value.extend_from_slice(&[0, 0, 0, 1, 0xee]);
    let mut record = vec![2];
    record.extend_from_slice(&key);
    record.extend_from_slice(&[0, 1, 0xee, 0xb0, 0xb1]);
    assert_eq!(Document::of(&key, &value).unwrap().record(), record);

    // Version 1, the same id, no body: deleted, and `{_id: 258}`.
    let mut value = vec![1, 4, 0, 0, 0, 0, 0, 0, 0, 5];
    value.extend_from_slice(&[0, 0, 0, 9, 3, 0, 0, 0, 0, 0, 0, 1, 2]);
    value.extend_from_slice(&[0xff; 4]);
    let mut record = vec![1];
    record.extend_from_slice(&key);
    record.push(1);
    record.extend_from_slice(&[18, 0, 0, 0, 0x12, b'_', b'i', b'd', 0, 2, 1, 0, 0, 0, 0, 0, 0, 0]);
    assert_eq!(Document::of(&key, &value).unwrap().record(), record);
}

#[test]
fn an_entry_with_no_document_gives_none() {
    let entry = OplogEntry {
        stamp: stamp(),
        kind: OpKind::DropCollection,
        collection: CollectionId(77),
        doc_id: None,
        body: Some(vec![1]),
        meta: None,
    };
    assert!(
        Document::of(&codec::oplog_key(&stamp()), &codec::encode_oplog_entry(&entry)).is_none()
    );
    // The stored form of a decimal is not its form in a document: written out, when it is deleted.
    let id = DocId::try_from_bson(&bson::Bson::Decimal128("1.5".parse().unwrap())).unwrap();
    let entry = OplogEntry { kind: OpKind::Delete, doc_id: Some(id), body: None, ..entry };
    assert!(
        Document::of(&codec::oplog_key(&stamp()), &codec::encode_oplog_entry(&entry)).is_none()
    );
}

/// Every table that the source defines has a number, and so has every table that a served store holds.
#[test]
fn every_table_of_the_store_has_a_number() {
    let mut dirs = vec![std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("src")];
    let mut defined = Vec::new();
    while let Some(dir) = dirs.pop() {
        for entry in std::fs::read_dir(dir).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                dirs.push(path);
                continue;
            }
            let name = path.file_name().unwrap().to_string_lossy().to_string();
            if !name.ends_with(".rs") || name.ends_with("_tests.rs") {
                continue;
            }
            let text = std::fs::read_to_string(&path).unwrap();
            let text = text.split("#[cfg(test)]\nmod tests").next().unwrap();
            for (at, call) in text.match_indices(concat!("TableDefinition::", "new(")) {
                let rest = text[at + call.len()..].trim_start();
                let table = rest.strip_prefix('"').and_then(|rest| rest.split('"').next());
                defined.push((
                    name.clone(),
                    table.expect("a table is named by a literal").to_string(),
                ));
            }
        }
    }
    assert!(defined.len() >= 46, "the scan reads the definitions: {defined:?}");
    let without: Vec<_> =
        defined.iter().filter(|(_, table)| numbers::number_of(table).is_none()).collect();
    assert!(without.is_empty(), "give these a number in `capture::numbers`: {without:?}");

    let dir = tempfile::tempdir().unwrap();
    let engine = crate::Engine::open(&dir.path().join("kimmy.redb")).unwrap();
    let txn = redb::ReadableDatabase::begin_read(engine.db()).unwrap();
    for table in txn.list_tables().unwrap() {
        assert!(numbers::number_of(table.name()).is_some(), "{} has no number", table.name());
    }
}

/// A number is written in payloads: one that is given is never changed and never given again. A new table is added at
/// the end, here too.
#[test]
fn a_table_keeps_its_number() {
    const GIVEN: &str = "META DATABASES COLLECTIONS DOCS MISSING_THROUGH LOSS_PENDING LIVE_COUNTS LIVE_COUNTS_THROUGH \
        LIVE_DIGESTS LIVE_DIGESTS_THROUGH INDEX_ENTRIES OPLOG OPLOG_ARRIVAL OPLOG_ARRIVAL_SEQ DROP_FACTS ENDED_MARKS \
        REGISTER_DROPS INDEXES_DROPPED OPLOG_VERSIONS OPLOG_WITNESSED OPLOG_FIGURE VECTOR_REMOVALS OPLOG_HELD \
        OPLOG_UNAPPLIED UNIQUE_VIOLATIONS VECTOR_VERIFIED SNAPSHOT_PROGRESS SNAPSHOT_CARRY_STAGE EPOCH_NEWEST \
        OPLOG_COLLECTED REGISTER REGISTER_INFO REGISTER_STAGES REGISTER_POST REGISTER_NAMES COLLECTION_BASE_OPTIONS \
        REGISTER_VISIBLE OUT_LOSS_RECORDS OUT_LOSS_PENDING OUT_LATE_FROM OUT_RETAINED_VERSIONS PURGE_NOT_BEFORE \
        VECTOR_CLEANUP_DUE VECTOR_ASIDE VECTOR_ASIDE_DOCS REGISTER_REPAIR_RECORDS";
    let given: Vec<(u8, &str)> =
        GIVEN.split_whitespace().enumerate().map(|(at, name)| (at as u8 + 1, name)).collect();
    assert_eq!(numbers::TABLES, given);
    for (number, constant) in [
        (numbers::DOCS, "DOCS"),
        (numbers::OPLOG, "OPLOG"),
        (numbers::OPLOG_ARRIVAL, "OPLOG_ARRIVAL"),
        (numbers::OPLOG_ARRIVAL_SEQ, "OPLOG_ARRIVAL_SEQ"),
    ] {
        assert!(numbers::TABLES.contains(&(number, constant)));
    }
}

fn read_back<T: Stored>(value: &T::SelfType<'_>) {
    let bytes = T::as_bytes(value).as_ref().to_vec();
    let read = T::read(&bytes).unwrap_or_else(|| panic!("{value:?} is read"));
    assert_eq!(T::as_bytes(&read).as_ref(), bytes, "{value:?}");
    for len in 0..bytes.len().min(300) {
        // Shorter bytes are another value or none, and never a panic.
        let _ = T::read(&bytes[..len]);
    }
}

/// The bytes of a row are read as redb writes them, at each width of a length in front of a tuple.
#[test]
fn a_row_is_read_from_the_bytes_that_redb_writes() {
    read_back::<u64>(&u64::MAX);
    read_back::<()>(&());
    read_back::<(u64, u32)>(&(5, 6));
    for len in [0, 1, 253, 254, 255, 65_535, 65_536] {
        let bytes = vec![7u8; len];
        let text = "a".repeat(len);
        read_back::<&'static [u8]>(&bytes.as_slice());
        read_back::<&'static str>(&text.as_str());
        read_back::<(&'static str, &'static str)>(&(text.as_str(), "b"));
        read_back::<(u64, &'static [u8])>(&(1, bytes.as_slice()));
        read_back::<(u64, &'static [u8], &'static [u8])>(&(1, bytes.as_slice(), &[1, 2]));
        read_back::<(u64, u32, &'static [u8], &'static [u8])>(&(1, 2, bytes.as_slice(), &[1, 2]));
    }
    assert!(u64::read(&[0; 7]).is_none() && u64::read(&[0; 9]).is_none());
    assert!(<()>::read(&[0]).is_none());
    assert!(<&'static str>::read(&[0xff]).is_none());
    assert!(<(u64, u32)>::read(&[0; 13]).is_none());
    assert!(<(&'static str, &'static str)>::read(&[1, 0xff, b'a']).is_none());
}
