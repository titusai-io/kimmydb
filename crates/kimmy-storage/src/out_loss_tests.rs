//! A swap's loss records as stored (ADR-272, decision 8): the rows of `OUT_LOSS_RECORDS` and `OUT_LOSS_PENDING`, what a backup and a
//! restore keep of them, and what a whole-database pull carries of them. Each pair is a carried case and its control in one run.

use bson::doc;
use kimmy_core::{CollectionId, DocId, Epoch, Hlc, NodeId, OpKind, OplogEntry, OutLoss, Stamp};
use redb::ReadableDatabase;

use crate::out_loss::{Carried, Record};
use crate::{Engine, SnapshotProgress, WalkScope, WriterHolder};

const DB: &str = "app";
const NAME: &str = "orders";

fn engine() -> (Engine, tempfile::TempDir) {
    let dir = tempfile::tempdir().unwrap();
    (Engine::open(&dir.path().join("kimmy.redb")).unwrap(), dir)
}

fn st(hlc: u64, origin: u8) -> Stamp {
    Stamp::new(Hlc::new(hlc, 0), NodeId::from_bytes([origin; 16]), Epoch::ZERO)
}

/// A loss record's entry under `stamp`, of the write stamped `loser` to document `id` of the identity of `app.orders`.
fn record_entry(stamp: Stamp, id: i64, loser: Stamp) -> OplogEntry {
    let loss = OutLoss {
        db: DB.into(),
        name: NAME.into(),
        physical: CollectionId::derive(DB, NAME),
        loser,
        image: Some(bson::serialize_to_vec(&doc! { "_id": id, "v": 1 }).unwrap()),
        cut: false,
        cell: None,
    };
    OplogEntry {
        stamp,
        kind: OpKind::OutLossRecord,
        collection: CollectionId::derive(DB, NAME),
        doc_id: Some(DocId::Int64(id)),
        body: Some(bson::serialize_to_vec(&loss).unwrap()),
        meta: None,
    }
}

/// Put `entry`'s record into `which` as a row, as the table stores it.
fn hold(e: &Engine, which: Carried, entry: &OplogEntry) -> Record {
    let record = Record::of_entry(entry).unwrap();
    let txn = e.begin_write(WriterHolder::Ddl).unwrap();
    match which {
        Carried::Records => {
            let mut table = txn.open_table(crate::tables::OUT_LOSS_RECORDS).unwrap();
            table.insert(record.key.as_slice(), record.value().as_slice()).unwrap();
        }
        Carried::Pending => {
            let mut table = txn.open_table(crate::tables::OUT_LOSS_PENDING).unwrap();
            table.insert(record.pending_key().as_slice(), record.value().as_slice()).unwrap();
        }
    }
    txn.commit().unwrap();
    record
}

/// The keys of the rows of `which`, with each row's own judgement asserted.
fn keys(e: &Engine, which: Carried) -> Vec<Vec<u8>> {
    let txn = e.db().begin_read().unwrap();
    crate::out_loss::carried_rows(&txn, which)
        .unwrap()
        .into_iter()
        .map(|(key, value)| {
            match which {
                Carried::Records => crate::out_loss::judge_row(&key, &value).unwrap(),
                Carried::Pending => crate::out_loss::judge_pending_row(&key, &value).unwrap(),
            };
            key
        })
        .collect()
}

fn backup_of(e: &Engine) -> Vec<u8> {
    let mut bytes = Vec::new();
    e.backup_to(&mut bytes, WalkScope::Request).unwrap();
    bytes
}

/// A row's key is the logical name, a digest of the document, the window's `K` (0 for a `document` collection), the lost write's stamp
/// and a digest of the place: the record of one lost
/// write has one key wherever it is minted, and two lost writes of one document two.
#[test]
fn a_record_is_keyed_by_its_name_document_and_lost_write_and_not_by_its_entry() {
    let one = Record::of_entry(&record_entry(st(100, 1), 7, st(50, 3))).unwrap();
    let again = Record::of_entry(&record_entry(st(200, 2), 7, st(50, 3))).unwrap();
    let other = Record::of_entry(&record_entry(st(100, 1), 7, st(51, 3))).unwrap();
    assert_eq!(one.key, again.key, "two members' records of one lost write share a key");
    assert_ne!(one.key, other.key, "another lost write of the document has its own");
    assert_eq!(&one.key[..8], CollectionId::derive(DB, NAME).0.to_be_bytes().as_slice());
    assert_eq!(&one.key[24..26], [0u8; 2].as_slice(), "a document's record is of no window");
    assert_eq!(&one.key[26..70], crate::codec::oplog_key(&st(50, 3)).as_slice());
    assert_eq!(&one.key[70..], [0u8; 16].as_slice(), "a document's record names no place");
    assert_eq!(crate::out_loss::judge_row(&one.key, &one.value()).unwrap(), one);
    assert!(crate::out_loss::judge_row(&other.key, &one.value()).is_err(), "a key must derive");
}

/// Paired: a backup keeps the records in effect and the ones held until their physical is buried, and a restore keeps exactly those. A
/// record this member holds only as an entry of its oplog, not in effect, is not restored as one, though its entry is.
#[test]
fn a_restore_keeps_the_records_in_effect_and_pending_and_not_one_held_only_as_an_entry() {
    let (a, _da) = engine();
    // the physical the waiting record's write was addressed to is alive here, so it waits on the restored store too
    a.create_collection(DB, NAME).unwrap();
    let in_effect = hold(&a, Carried::Records, &record_entry(st(100, 1), 1, st(50, 3)));
    let pending = hold(&a, Carried::Pending, &record_entry(st(101, 1), 2, st(51, 3)));
    let information = record_entry(st(102, 1), 3, st(52, 3));
    {
        let txn = a.begin_write(WriterHolder::Ddl).unwrap();
        crate::engine::append_oplog(&txn, &information).unwrap();
        txn.commit().unwrap();
    }
    let bytes = backup_of(&a);
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("restored.redb");
    crate::backup::restore(&path, &mut bytes.as_slice()).unwrap();
    let b = Engine::open(&path).unwrap();
    assert_eq!(keys(&b, Carried::Records), vec![in_effect.key.to_vec()]);
    assert_eq!(keys(&b, Carried::Pending), vec![pending.pending_key().to_vec()]);
    let held = b
        .entries_for_peer(Hlc::ZERO, 1_000, WalkScope::Request)
        .unwrap()
        .entries
        .into_iter()
        .any(|entry| entry.stamp == information.stamp);
    assert!(held, "premise: the entry held as information is restored with the oplog");
}

/// A backup whose record row does not derive its key from its record is damaged, and is refused whole.
#[test]
fn a_restore_refuses_a_record_row_whose_key_does_not_derive() {
    let (a, _da) = engine();
    let record = Record::of_entry(&record_entry(st(100, 1), 1, st(50, 3))).unwrap();
    let wrong = Record::of_entry(&record_entry(st(100, 1), 2, st(50, 3))).unwrap();
    {
        let txn = a.begin_write(WriterHolder::Ddl).unwrap();
        let mut table = txn.open_table(crate::tables::OUT_LOSS_RECORDS).unwrap();
        table.insert(wrong.key.as_slice(), record.value().as_slice()).unwrap();
        drop(table);
        txn.commit().unwrap();
    }
    let bytes = backup_of(&a);
    let dir = tempfile::tempdir().unwrap();
    let err = crate::backup::restore(&dir.path().join("restored.redb"), &mut bytes.as_slice())
        .expect_err("a damaged row refuses the backup");
    assert!(err.to_string().contains("damaged"), "{err}");
}

/// Paired: a whole-database pull carries the records the sender holds in effect, and the joiner takes each one whose entry the grant
/// covers. A record whose entry the grant does not cover, held by the same sender in the same pull, is not taken.
#[test]
fn a_join_takes_the_records_within_its_grant_and_not_one_outside_it() {
    let (a, _da) = engine();
    let coll = a.create_collection(DB, "notes").unwrap();
    let within = hold(&a, Carried::Records, &record_entry(a.next_stamp(), 1, st(50, 3)));
    a.insert(&coll, doc! { "_id": 1i64 }).unwrap();
    // an entry of an origin the sender has not seen: its vector does not cover it, and so neither does the grant
    let outside = hold(&a, Carried::Records, &record_entry(st(u64::MAX >> 20, 9), 2, st(51, 3)));
    assert!(
        a.version_vector().unwrap().get(outside.entry.stamp.origin()) < outside.entry.stamp.hlc,
        "premise: the sender's vector does not cover the outside record's entry"
    );
    let (b, _db) = engine();
    let mut progress = SnapshotProgress::whole_database();
    let mut carried = 0;
    while !progress.is_complete() {
        let page = a.snapshot_page(progress.after().cloned(), progress.scope()).unwrap();
        carried += page
            .carried
            .iter()
            .filter(|row| row.table == crate::snapshot::CARRY_OUT_LOSS_RECORDS)
            .count();
        b.apply_snapshot_page(a.node_id(), &mut progress, &page).expect("the page applies");
    }
    assert_eq!(carried, 2, "premise: the pull carries both records");
    assert_eq!(keys(&b, Carried::Records), vec![within.key.to_vec()]);
}
