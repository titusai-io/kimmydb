//! What a member that knows no such thing makes of an expiry that names the version it was decided on: an ordinary
//! delete. The name is in the merge state that goes with the delete, in a form every state already has: a delete whose
//! version vector does not cover its own stamp. A delete of a `document` collection carries no state otherwise.

use bson::doc;
use kimmy_core::merge_state::MergeState;
use kimmy_core::{DocId, DocRecord, MergePolicy, OpKind, OplogEntry};

use crate::engine::WriterHolder;
use crate::out_loss_record_tests::of_kind;
use crate::{CollectionMeta, Engine, SnapshotPage, SnapshotProgress, field_write, tables};

fn engine() -> (Engine, tempfile::TempDir) {
    let dir = tempfile::tempdir().unwrap();
    (Engine::open(&dir.path().join("kimmy.redb")).unwrap(), dir)
}

fn takes(e: &Engine, from: &Engine, page: &SnapshotPage) -> CollectionMeta {
    e.apply_snapshot_page(from.node_id(), &mut SnapshotProgress::whole_database(), page).unwrap();
    e.get_collection("shop", "orders").unwrap()
}

/// The state that names the version `saw` as what the delete at `at` was decided on.
fn names(at: kimmy_core::Stamp, saw: kimmy_core::Stamp) -> Vec<u8> {
    let (at, saw) = (field_write::m_stamp(at), field_write::m_stamp(saw));
    let mut state = MergeState::default();
    state.deletes.insert(at, [(saw.writer, saw.hlc)].into());
    state.vv = [(saw.writer, saw.hlc)].into();
    state.vv.insert(at.writer, at.hlc);
    state.encode_compact()
}

/// The entry of a delete of a `field` collection as the entry of an expiry.
fn as_expiry(entry: &OplogEntry) -> Vec<u8> {
    let mut state = field_write::load(entry.meta.as_deref()).unwrap();
    let at = field_write::m_stamp(entry.stamp);
    let saw = state.deletes.get_mut(&at).expect("premise: the state holds the delete");
    assert_eq!(saw.insert(at.writer, at.hlc), Some(at.hlc), "premise: a delete covers itself");
    // the write before it by the same member, as the lives of the state name it
    let before = state.lives.keys().next().unwrap().hlc;
    state.deletes.get_mut(&at).unwrap().insert(at.writer, before);
    state.encode_compact()
}

/// Entry by entry and page by page, in a collection of either policy: the document goes, the form stays with the entry
/// for whoever asks next, and a member behind that one takes it as well.
#[test]
fn an_expiry_that_names_its_version_is_an_ordinary_delete_to_a_member_that_does_not_know_it() {
    for policy in [MergePolicy::Document, MergePolicy::Field] {
        let (a, _da) = engine();
        let ca = a.create_collection_with_policy("shop", "orders", policy, None).unwrap();
        let id = a.insert(&ca, doc! { "_id": 1, "a": 1, "b": "text" }).unwrap();
        let (b, _db) = engine();
        let cb = takes(&b, &a, &a.snapshot_page(None, None).unwrap());
        let (c, _dc) = engine();
        let cc = takes(&c, &a, &a.snapshot_page(None, None).unwrap());
        assert!(b.get(&cb, &id).unwrap().is_some() && c.get(&cc, &id).unwrap().is_some());
        let first = of_kind(&a, OpKind::Insert).remove(0);
        std::thread::sleep(std::time::Duration::from_millis(3));
        a.delete(&ca, &id).unwrap();
        let mut expiry = of_kind(&a, OpKind::Delete).remove(0);
        expiry.meta = Some(match policy {
            MergePolicy::Document => names(expiry.stamp, first.stamp),
            _ => as_expiry(&expiry),
        });

        // by its entry
        println!("{policy:?}: {} bytes of state", expiry.meta.as_ref().unwrap().len());
        assert!(b.apply_remote(&cb, &expiry).unwrap(), "{policy:?}");
        assert!(b.get(&cb, &id).unwrap().is_none(), "{policy:?}");
        assert!(!b.apply_remote(&cb, &expiry).unwrap(), "{policy:?}: taken once");
        let kept = b.oplog_entry(&expiry.stamp).unwrap().expect("it is served onward");
        assert_eq!(kept, expiry, "{policy:?}: with the form it came in");

        // by a page, with the name as a member that knows it will send it
        let mut page = b.snapshot_page(None, None).unwrap();
        assert_eq!(page.deleted_documents.len(), 1);
        assert_eq!(page.deleted_documents[0].stamp, expiry.stamp);
        if policy == MergePolicy::Document {
            assert_eq!(page.deleted_documents[0].meta, None, "this member does not keep it");
            page.deleted_documents[0].meta = expiry.meta.clone();
        }
        takes(&c, &b, &page);
        assert!(c.get(&cc, &id).unwrap().is_none(), "{policy:?}");
        let page = c.snapshot_page(None, None).unwrap();
        assert_eq!(page.deleted_documents.len(), 1, "{policy:?}: and hands it on");

        // the document is made again above it, and an old version does not come back
        std::thread::sleep(std::time::Duration::from_millis(3));
        b.insert(&cb, doc! { "_id": 1, "a": 2 }).unwrap();
        b.apply_remote(&cb, &first).unwrap();
        assert_eq!(b.get(&cb, &DocId::Int64(1)).unwrap().unwrap().get("b"), None, "{policy:?}");
    }
}

/// A member that goes back to a build that does not know it opens a store whose tombstones hold it: a tombstone as any
/// other, handed on with what it holds, and a document made again above it stands.
#[test]
fn a_stored_tombstone_that_names_its_version_is_an_ordinary_one_to_a_member_that_does_not_know_it()
{
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("kimmy.redb");
    let (id, stamps) = {
        let e = Engine::open(&path).unwrap();
        let c =
            e.create_collection_with_policy("shop", "orders", MergePolicy::Document, None).unwrap();
        let id = e.insert(&c, doc! { "_id": 1, "a": 1 }).unwrap();
        std::thread::sleep(std::time::Duration::from_millis(3));
        e.delete(&c, &id).unwrap();
        let first = of_kind(&e, OpKind::Insert).remove(0);
        let last = of_kind(&e, OpKind::Delete).remove(0).stamp;
        let mut record = DocRecord::tombstone_of(last, &id);
        record.meta = Some(names(last, first.stamp));
        let txn = e.begin_write(WriterHolder::Replication).unwrap();
        crate::live_count::put_record(
            &txn,
            &mut txn.open_table(tables::DOCS).unwrap(),
            c.id.0,
            &crate::docs::doc_key(&id).unwrap(),
            &crate::codec::encode_doc_record(&record),
        )
        .unwrap();
        txn.commit().unwrap();
        (id, (first, last))
    };
    let e = Engine::open(&path).unwrap();
    let c = e.get_collection("shop", "orders").unwrap();
    assert!(e.get(&c, &id).unwrap().is_none());
    assert!(!e.apply_remote(&c, &stamps.0).unwrap(), "the version it ended stays away");
    assert!(e.get(&c, &id).unwrap().is_none());
    let page = e.snapshot_page(None, None).unwrap();
    assert_eq!(page.deleted_documents.len(), 1);
    assert_eq!(page.deleted_documents[0].meta, Some(names(stamps.1, stamps.0.stamp)));
    let (other, _dir) = engine();
    let at_other = takes(&other, &e, &page);
    assert!(other.get(&at_other, &id).unwrap().is_none());
    std::thread::sleep(std::time::Duration::from_millis(3));
    e.insert(&c, doc! { "_id": 1, "a": 2 }).unwrap();
    assert_eq!(e.get(&c, &id).unwrap().unwrap().get_i32("a").unwrap(), 2);
}
