//! Replay: what it writes, that it can be repeated, and that it refuses bytes that are no payload.

use bson::doc;
use kimmy_core::{DocId, MergePolicy};
use proptest::prelude::*;
use redb::ReadableDatabase;

use super::payload::{Item, items};
use super::replay::{Replayed, replay};
use super::{Captured, Payload, Unlogged, equivalence, numbers};
use crate::Engine;
use crate::error::{Result, StorageError};

fn store() -> redb::Database {
    redb::Database::builder().create_with_backend(redb::backends::InMemoryBackend::new()).unwrap()
}

fn replayed(db: &redb::Database, payload: &[u8]) -> Result<Replayed> {
    let txn = db.begin_write().unwrap();
    let txn = Unlogged::new(txn);
    let done = replay(&txn, payload)?;
    txn.commit().unwrap();
    Ok(done)
}

fn refused(payload: &[u8]) -> String {
    match replayed(&store(), payload) {
        Err(StorageError::Corrupt(what)) => what,
        other => panic!("{payload:?} is no payload: {other:?}"),
    }
}

fn of(all: &[Item<'_>]) -> Vec<u8> {
    let mut out = Vec::new();
    for item in all {
        item.encode_into(&mut out);
    }
    out
}

/// The payloads of a store with a document and a `field` collection, two indexes, and inserts, replaces and deletes.
fn payloads() -> Vec<Payload> {
    let dir = tempfile::tempdir().unwrap();
    let mut engine = Engine::open(&dir.path().join("kimmy.redb")).unwrap();
    engine.check_captures();
    for (name, policy) in [("plain", MergePolicy::Document), ("cells", MergePolicy::Field)] {
        let coll = engine.create_collection_with_policy("shop", name, policy, None).unwrap();
        for id in 0..3i64 {
            engine.insert(&coll, doc! { "_id": id, "v": id }).unwrap();
        }
        engine.replace(&coll, &DocId::Int64(1), doc! { "_id": 1i64, "v": 9 }, false).unwrap();
        engine.delete(&coll, &DocId::Int64(2)).unwrap();
        engine
            .insert_many(&coll, (10..20i64).map(|id| doc! { "_id": id, "v": "x" }).collect())
            .unwrap();
    }
    assert_eq!(engine.capture_check().found(), Vec::<String>::new());
    engine
        .capture_check()
        .take_captured()
        .into_iter()
        .map(|captured| match captured {
            Captured::Frame(payload) => payload,
            Captured::Barrier(cause) => panic!("no barrier here: {cause:?}"),
        })
        .collect()
}

#[test]
fn replaying_twice_gives_the_same_store() {
    let payloads = payloads();
    let (once, twice) = (store(), store());
    for payload in &payloads {
        replayed(&once, &payload.bytes).unwrap();
        replayed(&twice, &payload.bytes).unwrap();
        // The same payload again, as when a node stops between the replay and what says how far it got.
        replayed(&twice, &payload.bytes).unwrap();
    }
    let same = || equivalence::difference(&once.begin_read().unwrap(), &twice).unwrap();
    assert_eq!(same(), None);
    // And all of them again, in order.
    for payload in &payloads {
        replayed(&twice, &payload.bytes).unwrap();
    }
    assert_eq!(same(), None);
}

#[test]
fn a_replay_says_what_it_wrote() {
    for payload in payloads() {
        let all: Vec<_> = items(&payload.bytes).collect::<std::result::Result<_, _>>().unwrap();
        let entries = all.iter().filter(|item| matches!(item, Item::Entry { .. })).count();
        assert_eq!(payload.items as usize, all.len());
        assert_eq!(
            replayed(&store(), &payload.bytes).unwrap(),
            Replayed { items: all.len(), entries }
        );
    }
}

const ENTRY: Item<'static> = Item::Entry { key: &[1; 44], value: &[9], arrival: None };

/// An entry whose value gives a document: version 1, collection 5, an integer id, a body of one byte.
fn entry_of_a_document() -> Vec<u8> {
    let mut value = vec![1, 1, 0, 0, 0, 0, 0, 0, 0, 5];
    value.extend_from_slice(&[0, 0, 0, 9, 3, 0, 0, 0, 0, 0, 0, 0, 1]);
    value.extend_from_slice(&[0, 0, 0, 1, 0xb0]);
    value
}

#[test]
fn bytes_that_are_no_payload_are_refused() {
    assert!(refused(&[0]).contains("unknown kind"));
    assert!(refused(&[6]).contains("unknown kind"));
    assert!(refused(&[1]).contains("ends within"));
    // A length of 4 GiB less one, of which nothing is there.
    assert!(refused(&[1, 0xff, 0xff, 0xff, 0xff, 0x0f]).contains("more than what is left"));
    assert!(refused(&[1, 0xff, 0xff, 0xff, 0xff, 0x1f]).contains("over 32 bits"));
    assert!(refused(&[1, 0x80, 0x80, 0x80, 0x80, 0x80, 0]).contains("longer than five"));
    // Tables that no number names.
    assert!(refused(&[4, 0, 0, 0]).contains("no such number"));
    assert!(refused(&[5, 200, 0]).contains("no such number"));
    // A key of `META` that is not text, a key of `OPLOG_ARRIVAL` of seven bytes, a tuple cut short.
    for item in [
        Item::Put { table: 1, key: &[0xff], value: &[] },
        Item::Put { table: numbers::OPLOG_ARRIVAL, key: &[0; 7], value: &[] },
        Item::Delete { table: numbers::DOCS, key: &[0; 7] },
        Item::Put { table: numbers::DOCS, key: &[0; 7], value: &[] },
        Item::Delete { table: 11, key: &[255, 255, 255, 255, 255] },
    ] {
        assert!(refused(&of(&[item])).contains("not one of its table"), "{item:?}");
    }
}

#[test]
fn a_document_of_an_entry_that_does_not_give_one_is_refused() {
    let value = entry_of_a_document();
    let entry = Item::Entry { key: &[1; 44], value: &value, arrival: None };
    let document = |entry| Item::Document { entry, key: &[0; 9] };
    assert!(replayed(&store(), &of(&[document(0), entry])).is_ok(), "premise: this one is right");
    assert!(refused(&of(&[document(0)])).contains("does not have"));
    assert!(refused(&of(&[entry, document(1)])).contains("does not have"));
    assert!(refused(&of(&[entry, document(u32::MAX)])).contains("does not have"));
    assert!(refused(&of(&[ENTRY, document(0)])).contains("gives none"));
    assert!(refused(&of(&[entry, document(0), document(0)])).contains("two documents"));
}

/// An error on the last item comes before the first row is written.
#[test]
fn a_payload_is_read_to_its_end_before_a_row_is_written() {
    let mut bytes = of(&[Item::Put { table: 1, key: b"k", value: b"v" }]);
    bytes.push(0);
    let db = store();
    {
        let txn = db.begin_write().unwrap();
        let txn = Unlogged::new(txn);
        assert!(replay(&txn, &bytes).is_err());
        assert_eq!(txn.list_tables().unwrap().count(), 0, "no table was opened");
        txn.abort().unwrap();
    }
}

/// A payload cut at every byte, and with every bit flipped: refused, or another payload, and never a panic.
#[test]
fn a_damaged_payload_never_panics() {
    let payloads = payloads();
    let db = store();
    let try_it = |bytes: &[u8]| {
        let txn = db.begin_write().unwrap();
        let txn = Unlogged::new(txn);
        let _ = replay(&txn, bytes);
        txn.abort().unwrap();
    };
    for payload in payloads.iter().filter(|payload| payload.bytes.len() < 1_500).take(3) {
        for len in 0..payload.bytes.len() {
            try_it(&payload.bytes[..len]);
        }
        let mut bytes = payload.bytes.clone();
        for bit in 0..bytes.len() * 8 {
            bytes[bit / 8] ^= 1 << (bit % 8);
            try_it(&bytes);
            bytes[bit / 8] ^= 1 << (bit % 8);
        }
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(2_000))]

    /// Bytes from anywhere, most of them made to begin as an item does.
    #[test]
    fn arbitrary_bytes_never_panic(
        parts in prop::collection::vec((0u8..7, 0u8..50, prop::collection::vec(any::<u8>(), 0..20)), 0..12)
    ) {
        let bytes: Vec<u8> = parts
            .into_iter()
            .flat_map(|(kind, second, rest)| [vec![kind, second], rest].concat())
            .collect();
        let db = store();
        let txn = db.begin_write().unwrap();
        let txn = Unlogged::new(txn);
        let _ = replay(&txn, &bytes);
    }
}
