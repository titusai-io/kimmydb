//! The commit paths whose rows a rule about entries would get wrong. Each is run twice: as it is, where the payload
//! has to give the store, and with a document made at replay for every entry that names one, where the check has to
//! find the row that is wrong.

use bson::doc;
use kimmy_core::{
    CollectionId, DocId, DocRecord, Epoch, Hlc, IndexField, MergePolicy, NodeId, OpKind,
    OplogEntry, Stamp,
};

use super::payload::{Item, items};
use super::recorder::faults;
use super::{Barrier, Captured, numbers};
use crate::{CollectionMeta, Engine, WalkScope, WriterHolder, codec, tables};

const DB: &str = "shop";
const NAME: &str = "orders";

struct Member {
    engine: Engine,
    _dir: tempfile::TempDir,
}

impl std::ops::Deref for Member {
    type Target = Engine;
    fn deref(&self) -> &Engine {
        &self.engine
    }
}

/// A member that checks what each of its commits records.
fn member() -> Member {
    let dir = tempfile::tempdir().unwrap();
    let mut engine = Engine::open(&dir.path().join("kimmy.redb")).unwrap();
    engine.check_captures();
    Member { engine, _dir: dir }
}

fn orders(e: &Engine) -> CollectionMeta {
    e.get_collection(DB, NAME).unwrap()
}

fn later() {
    std::thread::sleep(std::time::Duration::from_millis(5));
}

fn entries(from: &Engine) -> Vec<OplogEntry> {
    from.entries_for_peer(Hlc::ZERO, 10_000, WalkScope::Background).unwrap().entries
}

fn pull(into: &Engine, from: &Engine) {
    into.apply_batch(&entries(from)).unwrap();
}

/// Two members that hold `shop.orders` with document 1.
fn pair(policy: MergePolicy) -> (Member, Member) {
    let (a, b) = (member(), member());
    let coll = a.create_collection_with_policy(DB, NAME, policy, None).unwrap();
    a.insert(&coll, doc! { "_id": 1i64, "v": 0 }).unwrap();
    pull(&b, &a);
    assert!(b.get(&orders(&b), &DocId::Int64(1)).unwrap().is_some(), "premise: b holds it");
    (a, b)
}

/// What one payload says of documents.
#[derive(Debug, Default, PartialEq, Eq)]
struct Said {
    entries: usize,
    /// Entries that carry their arrival rows.
    arrived: usize,
    references: usize,
    documents_put: usize,
    documents_deleted: usize,
}

/// What `path` captured on `on`, all of its commits together; and that each payload is all of its commit.
fn said<T>(on: &Engine, path: impl FnOnce() -> T) -> Said {
    on.capture_check().take_captured();
    path();
    assert_eq!(on.capture_check().found(), Vec::<String>::new());
    let mut said = Said::default();
    for captured in on.capture_check().take_captured() {
        let Captured::Frame(payload) = captured else { panic!("a barrier: {captured:?}") };
        for item in items(&payload.bytes) {
            match item.unwrap() {
                Item::Entry { arrival, .. } => {
                    said.entries += 1;
                    said.arrived += usize::from(arrival.is_some());
                }
                Item::Document { .. } => said.references += 1,
                Item::Put { table: numbers::DOCS, .. } => said.documents_put += 1,
                Item::Delete { table: numbers::DOCS, .. } => said.documents_deleted += 1,
                Item::Put { table, .. } | Item::Delete { table, .. } => assert!(
                    ![numbers::OPLOG, numbers::OPLOG_ARRIVAL, numbers::OPLOG_ARRIVAL_SEQ]
                        .contains(&table),
                    "the arrival rows of these paths go with their entries"
                ),
            }
        }
    }
    said
}

/// That a document made for every entry that names one is found wrong on this path.
fn a_rule_is_found_wrong<T>(on: &Engine, path: impl FnOnce() -> T) {
    faults::inferring_documents(path);
    let found = on.capture_check().found();
    assert!(!found.is_empty(), "the document that was made up is found");
    assert!(found[0].contains("table: docs\n"), "{}", found[0]);
}

#[test]
fn a_client_write_is_its_entry_and_a_reference() {
    for policy in [MergePolicy::Document, MergePolicy::Field] {
        let a = member();
        let coll = a.create_collection_with_policy(DB, NAME, policy, None).unwrap();
        let one = Said { entries: 1, arrived: 1, references: 1, ..Said::default() };
        assert_eq!(said(&a, || a.insert(&coll, doc! { "_id": 1i64 }).unwrap()), one);
        let id = DocId::Int64(1);
        let replace = || a.replace(&coll, &id, doc! { "_id": 1i64, "v": 1 }, false).unwrap();
        assert_eq!(said(&a, replace), one, "{policy:?}");
        assert_eq!(said(&a, || a.delete(&coll, &id).unwrap()), one, "{policy:?}");
        let ten = (10..20i64).map(|id| doc! { "_id": id, "v": "x" }).collect();
        let many = said(&a, || a.insert_many(&coll, ten).unwrap());
        assert_eq!((many.entries, many.references, many.documents_put), (10, 10, 0), "{policy:?}");
    }
}

/// A write that loses to a newer one is kept by the log and stored nowhere (`keep_unapplied`).
#[test]
fn an_entry_kept_and_not_applied_writes_no_document() {
    let world = || {
        let (a, b) = pair(MergePolicy::Document);
        later();
        a.replace(&orders(&a), &DocId::Int64(1), doc! { "_id": 1i64, "v": "older" }, false)
            .unwrap();
        later();
        b.replace(&orders(&b), &DocId::Int64(1), doc! { "_id": 1i64, "v": "newer" }, false)
            .unwrap();
        (a, b)
    };
    let (a, b) = world();
    let kept = said(&b, || pull(&b, &a));
    assert_eq!(kept, Said { entries: 1, arrived: 1, ..Said::default() });
    let stamp = entries(&a).last().unwrap().stamp;
    let txn = redb::ReadableDatabase::begin_read(b.db()).unwrap();
    let unapplied = txn.open_table(tables::OPLOG_UNAPPLIED).unwrap();
    assert!(
        redb::ReadableTable::get(&unapplied, codec::oplog_key(&stamp).as_slice())
            .unwrap()
            .is_some(),
        "premise: it is marked as never applied"
    );
    let (a, b) = world();
    a_rule_is_found_wrong(&b, || pull(&b, &a));
}

/// A delete whose tombstone stands here already, with no `_id` in it: the entry joins the log and the tombstone stays.
#[test]
fn an_owed_delete_leaves_the_tombstone_as_it_is() {
    let at =
        Stamp::new(Hlc::new(crate::physical_now_ms(), 0), NodeId::from_bytes([3; 16]), Epoch::ZERO);
    let delete = |coll: CollectionId| OplogEntry {
        stamp: at,
        kind: OpKind::Delete,
        collection: coll,
        doc_id: Some(DocId::Int64(9)),
        body: None,
        meta: None,
    };
    let world = || {
        let b = member();
        let coll = b.create_collection(DB, NAME).unwrap();
        let tombstone = said(&b, || {
            let txn = b.begin_write(WriterHolder::Write).unwrap();
            crate::live_count::put_bare_tombstone(
                &txn,
                &mut txn.open_table(tables::DOCS).unwrap(),
                coll.id.0,
                &crate::docs::doc_key(&DocId::Int64(9)).unwrap(),
                &codec::encode_doc_record(&DocRecord::tombstone(at)),
                crate::vector_removal::Why::TestOnly,
            )
            .unwrap();
            txn.commit().unwrap();
        });
        assert_eq!(tombstone, Said { documents_put: 1, ..Said::default() });
        (b, coll)
    };
    let (b, coll) = world();
    let owed = said(&b, || assert!(b.apply_remote(&coll, &delete(coll.id)).unwrap()));
    assert_eq!(owed, Said { entries: 1, arrived: 1, ..Said::default() });
    let (b, coll) = world();
    a_rule_is_found_wrong(&b, || b.apply_remote(&coll, &delete(coll.id)).unwrap());
}

/// An entry of a `field` collection that the stored state covers already: appended, and the newer state stays.
#[test]
fn a_covered_field_entry_writes_no_document() {
    let world = || {
        let (a, b) = pair(MergePolicy::Field);
        for v in ["first", "second"] {
            later();
            a.replace(&orders(&a), &DocId::Int64(1), doc! { "_id": 1i64, "v": v }, false).unwrap();
        }
        let mut writes = entries(&a);
        let second = writes.pop().unwrap();
        let first = writes.pop().unwrap();
        b.apply_remote(&orders(&b), &second).unwrap();
        (b, first)
    };
    let (b, first) = world();
    let covered = said(&b, || b.apply_remote(&orders(&b), &first).unwrap());
    assert_eq!(covered, Said { entries: 1, arrived: 1, ..Said::default() });
    let (b, first) = world();
    a_rule_is_found_wrong(&b, || b.apply_remote(&orders(&b), &first).unwrap());
}

/// The report of a write that a swap lost names a document and carries the lost body. A document made of it would
/// bring the write back.
#[test]
fn a_swaps_loss_report_writes_no_document() {
    use crate::out_loss_record_tests::{identity, loss, lost, mint};
    let a = member();
    let report = said(&a, || mint(&a, loss(identity(), lost(10))).expect("a record"));
    assert_eq!(report.entries, 2, "the record, and this member's own observation of it");
    assert_eq!((report.references, report.documents_put), (0, 0));
    let a = member();
    a_rule_is_found_wrong(&a, || mint(&a, loss(identity(), lost(10))));
}

/// Two writes of a `field` document that had not heard of each other: what is stored is neither's.
#[test]
fn a_join_writes_the_document_out() {
    let world = || {
        let (a, b) = pair(MergePolicy::Field);
        later();
        a.replace(&orders(&a), &DocId::Int64(1), doc! { "_id": 1i64, "v": 0, "a": 1 }, false)
            .unwrap();
        later();
        b.replace(&orders(&b), &DocId::Int64(1), doc! { "_id": 1i64, "v": 0, "b": 2 }, false)
            .unwrap();
        (a, b)
    };
    let (a, b) = world();
    let joined = said(&b, || pull(&b, &a));
    let read = b.get(&orders(&b), &DocId::Int64(1)).unwrap().unwrap();
    assert_eq!(read, doc! { "_id": 1i64, "v": 0, "b": 2, "a": 1 }, "premise: both are in it");
    assert_eq!(joined, Said { entries: 1, arrived: 1, documents_put: 1, ..Said::default() });
    let (a, b) = world();
    a_rule_is_found_wrong(&b, || pull(&b, &a));
}

/// A page of a snapshot is state: a `field` document comes with no entry of it, and so does a tombstone.
#[test]
fn the_documents_of_a_snapshot_page_are_written_out() {
    for policy in [MergePolicy::Document, MergePolicy::Field] {
        let a = member();
        let coll = a.create_collection_with_policy(DB, NAME, policy, None).unwrap();
        for id in 1..=3i64 {
            a.insert(&coll, doc! { "_id": id }).unwrap();
        }
        a.delete(&coll, &DocId::Int64(3)).unwrap();
        let b = member();
        let mut pages = said(&b, || crate::out_loss_record_tests::pull(&a, &b));
        for id in 1..=3i64 {
            let both = [&a, &b].map(|e| e.get(&orders(e), &DocId::Int64(id)).unwrap());
            assert_eq!(both[0], both[1], "premise: the page applied");
        }
        pages.arrived = 0;
        match policy {
            MergePolicy::Field => {
                assert_eq!(pages, Said { documents_put: 3, ..Said::default() });
            }
            MergePolicy::Document => {
                assert_eq!((pages.entries, pages.references + pages.documents_put), (2, 3));
            }
        }
    }
}

/// The three transactions that are barriers from their start say so, and which they are. An index build is one only where the
/// collection is large.
#[test]
fn a_large_index_build_an_index_drop_and_a_rewind_are_barriers() {
    let a = member();
    let coll = a.create_collection(DB, NAME).unwrap();
    a.insert(&coll, doc! { "_id": 1i64, "v": 1 }).unwrap();
    let barriers = |path: &dyn Fn()| -> Vec<Barrier> {
        a.capture_check().take_captured();
        path();
        let captured = a.capture_check().take_captured().into_iter();
        captured
            .filter_map(|captured| match captured {
                Captured::Barrier(cause) => Some(cause),
                Captured::Frame(_) => None,
            })
            .collect()
    };
    let index = || {
        let fields = vec![IndexField::ascending("v")];
        a.create_index(DB, NAME, fields, false, Some("by_v".into())).unwrap();
    };
    let drop_it = || assert!(a.drop_index(DB, NAME, "by_v").unwrap());
    assert_eq!(barriers(&index), [], "a small build is a frame of the log");
    assert_eq!(barriers(&drop_it), [Barrier::IndexDrop]);
    let limit = crate::index::LOGGED_BUILD_DOCUMENTS as i64;
    a.insert_many(&coll, (2..=limit).map(|id| doc! { "_id": id, "v": id }).collect()).unwrap();
    assert_eq!(barriers(&index), [], "{limit} documents");
    drop_it();
    a.insert(&coll, doc! { "_id": 0i64, "v": 0 }).unwrap();
    assert_eq!(barriers(&index), [Barrier::IndexBuild], "one more than {limit}");
    drop_it();
    let until = entries(&a).last().unwrap().stamp.hlc;
    later();
    a.insert(&coll, doc! { "_id": -1i64 }).unwrap();
    assert_eq!(barriers(&|| drop(a.rewind_to(until).unwrap())), [Barrier::Rewind]);
    assert!(a.get(&orders(&a), &DocId::Int64(-1)).unwrap().is_none(), "premise: it was rewound");
    assert_eq!(a.capture_check().found(), Vec::<String>::new());
}

/// A transaction past the limit is dropped from the capture and commits all the same, and the next one is recorded.
#[test]
fn a_commit_past_the_frame_limit_is_a_barrier() {
    let a = member();
    let write = |rows: u8| {
        let txn = a.begin_write(WriterHolder::Ddl).unwrap();
        for row in 0..rows {
            let mut meta = txn.open_table(tables::META).unwrap();
            meta.insert(format!("row {row}").as_str(), vec![row; 1 << 20].as_slice()).unwrap();
        }
        txn.commit().unwrap();
        a.capture_check().take_captured().pop().unwrap()
    };
    assert_eq!(write(17), Captured::Barrier(Barrier::OverTheLimit));
    let Captured::Frame(payload) = write(15) else { panic!("15 MiB is within the limit") };
    assert_eq!(payload.items, 15 + 1, "the rows, and the number of the commit");
    assert_eq!(a.capture_check().found(), Vec::<String>::new());
}

/// The bytes of one insert: the payload, against the rows that redb is given.
#[test]
fn a_payload_holds_a_document_once() {
    for (policy, name) in [(MergePolicy::Document, "document"), (MergePolicy::Field, "field")] {
        for size in [200usize, 1_024] {
            let a = member();
            let coll = a.create_collection_with_policy(DB, NAME, policy, None).unwrap();
            // The second insert: the first one of a store also makes rows that the next ones only change.
            for _ in 0..2 {
                a.capture_check().take_captured();
                let id = bson::oid::ObjectId::new();
                let frame = bson::serialize_to_vec(&doc! { "_id": id, "v": "" }).unwrap().len();
                a.insert(&coll, doc! { "_id": id, "v": "x".repeat(size - frame) }).unwrap();
            }
            assert_eq!(a.capture_check().found(), Vec::<String>::new());
            let mut captured = a.capture_check().take_captured();
            let Some(Captured::Frame(payload)) = captured.pop() else { panic!("one payload") };
            assert!(captured.is_empty(), "one commit");
            let (mut rows, mut others) = (0, 0);
            let mut document = 0;
            for item in items(&payload.bytes) {
                match item.unwrap() {
                    Item::Entry { key, value, .. } => {
                        rows += key.len() + value.len() + 2 * (8 + key.len());
                        document = super::payload::Document::of(key, value).unwrap().record().len();
                    }
                    Item::Document { key, .. } => rows += key.len(),
                    Item::Put { key, value, .. } => others += key.len() + value.len(),
                    Item::Delete { key, .. } => others += key.len(),
                }
            }
            rows += document;
            eprintln!(
                "{name}, {size} bytes: payload {} in {} items; rows {} (document, entry, arrival {rows}, others {others})",
                payload.bytes.len(),
                payload.items,
                rows + others,
            );
            assert!(payload.bytes.len() < rows + others, "{name}, {size}");
            assert!(
                payload.bytes.len() < document + 700,
                "{name}, {size}: the document is there once"
            );
        }
    }
}
