//! What the recorder makes of rows, whatever wrote them.

use kimmy_core::{CollectionId, DocId, DocRecord, Epoch, Hlc, NodeId, OpKind, OplogEntry, Stamp};

use super::payload::{FRAME_LIMIT, Item, items};
use super::recorder::Recorder;
use super::{Barrier, Captured, numbers};
use crate::codec;

const META: u8 = 1;

fn stamp(at: u64) -> Stamp {
    Stamp::new(Hlc::new(at, 0), NodeId::from_bytes([3; 16]), Epoch::ZERO)
}

/// An insert of document `id` in collection 5 at `at`: the rows of `OPLOG` and of `DOCS`, each as (key, value).
type Row = (Vec<u8>, Vec<u8>);

fn insert(at: u64, id: i64, size: usize) -> (Row, Row) {
    let body = bson::serialize_to_vec(&bson::doc! { "_id": id, "v": "x".repeat(size) }).unwrap();
    let entry = OplogEntry {
        stamp: stamp(at),
        kind: OpKind::Insert,
        collection: CollectionId(5),
        doc_id: Some(DocId::Int64(id)),
        body: Some(body.clone()),
        meta: None,
    };
    let record = DocRecord { stamp: stamp(at), deleted: false, body, meta: None };
    (
        (codec::oplog_key(&stamp(at)).to_vec(), codec::encode_oplog_entry(&entry)),
        (document_key(id), codec::encode_doc_record(&record)),
    )
}

fn document_key(id: i64) -> Vec<u8> {
    let mut key = 5u64.to_le_bytes().to_vec();
    key.extend(crate::docs::doc_key(&DocId::Int64(id)).unwrap());
    key
}

fn frame(recorder: Recorder) -> Vec<u8> {
    match recorder.finish() {
        Captured::Frame(payload) => payload.bytes,
        Captured::Barrier(cause) => panic!("a barrier: {cause:?}"),
    }
}

fn read(bytes: &[u8]) -> Vec<Item<'_>> {
    items(bytes).collect::<Result<_, _>>().unwrap()
}

#[test]
fn a_document_is_a_reference_whichever_of_its_rows_comes_first() {
    let ((ek, ev), (dk, dv)) = insert(10, 1, 3);
    let entry = Item::Entry { key: &ek, value: &ev, arrival: None };
    let document = Item::Document { entry: 0, key: &dk };

    let recorder = Recorder::new();
    recorder.put(numbers::DOCS, &dk, &dv);
    recorder.put(numbers::OPLOG, &ek, &ev);
    assert_eq!(read(&frame(recorder)), [document, entry]);

    let recorder = Recorder::new();
    recorder.put(numbers::OPLOG, &ek, &ev);
    recorder.put(numbers::DOCS, &dk, &dv);
    assert_eq!(read(&frame(recorder)), [entry, document]);
}

/// The sweep of a drop writes many documents at one stamp. An entry of that stamp is matched with the one it gives.
#[test]
fn an_entry_finds_its_document_among_many_of_its_stamp() {
    let recorder = Recorder::new();
    for id in 1..=3 {
        let (_, (key, record)) = insert(10, id, 3);
        recorder.put(numbers::DOCS, &key, &record);
    }
    let ((key, value), _) = insert(10, 2, 3);
    recorder.put(numbers::OPLOG, &key, &value);
    let bytes = frame(recorder);
    let read = read(&bytes);
    assert!(matches!(read[0], Item::Put { table: numbers::DOCS, .. }));
    assert_eq!(read[1], Item::Document { entry: 0, key: &document_key(2) });
    assert!(matches!(read[2], Item::Put { table: numbers::DOCS, .. }));
}

/// One byte apart, and the row is written out. So is a second row of an entry that gave one already.
#[test]
fn a_document_that_its_entry_does_not_give_is_written_out() {
    let ((ek, ev), (dk, dv)) = insert(10, 1, 3);
    for at in 0..dv.len() {
        let mut other = dv.clone();
        other[at] ^= 1;
        let recorder = Recorder::new();
        recorder.put(numbers::DOCS, &dk, &other);
        recorder.put(numbers::OPLOG, &ek, &ev);
        let bytes = frame(recorder);
        assert_eq!(read(&bytes)[0], Item::Put { table: numbers::DOCS, key: &dk, value: &other });
    }
    // The same record in another collection.
    let mut elsewhere = dk.clone();
    elsewhere[0] ^= 1;
    let recorder = Recorder::new();
    recorder.put(numbers::OPLOG, &ek, &ev);
    recorder.put(numbers::DOCS, &elsewhere, &dv);
    recorder.put(numbers::DOCS, &dk, &dv);
    recorder.put(numbers::DOCS, &dk, &dv);
    let bytes = frame(recorder);
    assert_eq!(
        read(&bytes)[1..],
        [
            Item::Put { table: numbers::DOCS, key: &elsewhere, value: &dv },
            Item::Document { entry: 0, key: &dk },
            Item::Put { table: numbers::DOCS, key: &dk, value: &dv },
        ]
    );
}

fn arrive(recorder: &Recorder, position: u64, key: &[u8]) {
    recorder.put(numbers::OPLOG_ARRIVAL, &position.to_le_bytes(), key);
    recorder.put(numbers::OPLOG_ARRIVAL_SEQ, key, &position.to_le_bytes());
}

#[test]
fn the_arrival_rows_go_with_their_entry() {
    let ((key, value), _) = insert(10, 1, 3);
    let entry = |arrival| Item::Entry { key: &key, value: &value, arrival };
    // In the order of a replicated entry, and of a batch, whose rows are written table by table.
    let recorder = Recorder::new();
    recorder.put(numbers::OPLOG, &key, &value);
    arrive(&recorder, 7, &key);
    // A position the entry held before goes after: a row of its own.
    recorder.delete(numbers::OPLOG_ARRIVAL, &3u64.to_le_bytes());
    assert_eq!(
        read(&frame(recorder)),
        [entry(Some(7)), Item::Delete { table: numbers::OPLOG_ARRIVAL, key: &3u64.to_le_bytes() }]
    );
    let recorder = Recorder::new();
    arrive(&recorder, 7, &key);
    recorder.put(numbers::OPLOG, &key, &value);
    assert_eq!(read(&frame(recorder)), [entry(Some(7))]);
}

/// Rows that name each other wrongly, or that the transaction wrote more than once, keep their places.
#[test]
fn arrival_rows_that_are_not_only_the_entrys_are_written_out() {
    let ((key, value), _) = insert(10, 1, 3);
    let ((other, _), _) = insert(11, 2, 3);
    type Write = fn(&Recorder, &[u8], &[u8]);
    let wrong: [(&str, Write); 5] = [
        ("another entry's position", |r, key, other| {
            r.put(numbers::OPLOG_ARRIVAL, &7u64.to_le_bytes(), other);
            r.put(numbers::OPLOG_ARRIVAL_SEQ, key, &7u64.to_le_bytes());
        }),
        ("another position", |r, key, _| {
            r.put(numbers::OPLOG_ARRIVAL, &7u64.to_le_bytes(), key);
            r.put(numbers::OPLOG_ARRIVAL_SEQ, key, &8u64.to_le_bytes());
        }),
        ("a position deleted first", |r, key, _| {
            r.delete(numbers::OPLOG_ARRIVAL, &7u64.to_le_bytes());
            arrive(r, 7, key);
        }),
        ("a stamp deleted first", |r, key, _| {
            r.delete(numbers::OPLOG_ARRIVAL_SEQ, key);
            arrive(r, 7, key);
        }),
        ("a position written twice", |r, key, other| {
            r.put(numbers::OPLOG_ARRIVAL, &7u64.to_le_bytes(), other);
            arrive(r, 7, key);
        }),
    ];
    for (what, write) in wrong {
        let recorder = Recorder::new();
        recorder.put(numbers::OPLOG, &key, &value);
        write(&recorder, &key, &other);
        let bytes = frame(recorder);
        let read = read(&bytes);
        assert_eq!(read[0], Item::Entry { key: &key, value: &value, arrival: None }, "{what}");
        assert!(read.len() >= 3, "{what}: {read:?}");
    }
}

#[test]
fn a_transaction_past_the_limit_is_a_barrier() {
    assert_eq!(FRAME_LIMIT, 16 << 20);
    let put = |recorder: &Recorder, len: usize| recorder.put(META, b"k", &vec![0; len]);
    // An item of `META` is its kind, its table, the key after its length, and the value after its length.
    let over = |len: usize| 2 + 2 + 1 + len;
    let recorder = Recorder::with_limit(over(100));
    put(&recorder, 100);
    assert_eq!(frame(recorder).len(), over(100), "at the limit");
    let recorder = Recorder::with_limit(over(100));
    put(&recorder, 101);
    assert_eq!(recorder.finish(), Captured::Barrier(Barrier::OverTheLimit));
    // Past it once, and what follows is not recorded either.
    let recorder = Recorder::with_limit(over(100));
    put(&recorder, 101);
    put(&recorder, 1);
    assert_eq!(recorder.finish(), Captured::Barrier(Barrier::OverTheLimit));
}

/// The limit is on what is written to the log. A document and its entry are both recorded until they are matched, and
/// are one item after.
#[test]
fn a_document_and_its_entry_count_once() {
    let ((ek, ev), (dk, dv)) = insert(10, 1, 1_000);
    let limit = ev.len() + 100;
    let recorder = Recorder::with_limit(limit);
    recorder.put(numbers::DOCS, &dk, &dv);
    recorder.put(numbers::OPLOG, &ek, &ev);
    assert!(frame(recorder).len() <= limit);
    // A document that no entry gives is counted for what it is.
    let recorder = Recorder::with_limit(limit);
    let mut other = dv.clone();
    *other.last_mut().unwrap() ^= 1;
    recorder.put(numbers::DOCS, &dk, &other);
    recorder.put(numbers::OPLOG, &ek, &ev);
    assert_eq!(recorder.finish(), Captured::Barrier(Barrier::OverTheLimit));
    // Alone past the limit, it is dropped at once.
    let recorder = Recorder::with_limit(500);
    recorder.put(numbers::DOCS, &dk, &dv);
    assert_eq!(recorder.finish(), Captured::Barrier(Barrier::OverTheLimit));
}

#[test]
fn a_barrier_keeps_its_first_cause() {
    let recorder = Recorder::with_limit(10);
    recorder.barrier(Barrier::Rewind);
    recorder.put(META, b"k", &[0; 100]);
    recorder.barrier(Barrier::IndexDrop);
    assert_eq!(recorder.finish(), Captured::Barrier(Barrier::Rewind));
}
