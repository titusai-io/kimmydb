//! An expiry names the version it was decided on (ADR-335), and every member that hears of it ends that version and none
//! newer: by entries and by pages, in any order, in a collection of either policy. The name is in the merge state that goes
//! with the delete, in a form every state already has.

use std::sync::Arc;

use bson::{Document, doc};
use kimmy_core::merge_state::MergeState;
use kimmy_core::{DocId, DocRecord, MergePolicy, OpKind, OplogEntry, Place};

use crate::engine::WriterHolder;
use crate::out_loss_record_tests::of_kind;
use crate::{
    Candidates, CollectionMeta, Engine, ModifySpec, SnapshotPage, SnapshotProgress, field_write,
    tables,
};

const POLICIES: [MergePolicy; 2] = [MergePolicy::Document, MergePolicy::Field];

pub(crate) fn engine() -> (Engine, tempfile::TempDir) {
    let dir = tempfile::tempdir().unwrap();
    (Engine::open(&dir.path().join("kimmy.redb")).unwrap(), dir)
}

fn takes(e: &Engine, from: &Engine, page: &SnapshotPage) -> CollectionMeta {
    e.apply_snapshot_page(from.node_id(), &mut SnapshotProgress::whole_database(), page).unwrap();
    e.get_collection("shop", "orders").unwrap()
}

/// The entry of a client's delete as the entry of an expiry that was decided on what the same member had seen before it.
pub(crate) fn as_expiry(entry: &OplogEntry, saw: kimmy_core::Stamp) -> OplogEntry {
    let mut expiry = entry.clone();
    expiry.meta = Some(match &entry.meta {
        None => Place::meta(entry.stamp, saw),
        Some(meta) => {
            let mut state = MergeState::decode_compact(meta).unwrap();
            let at = field_write::m_stamp(entry.stamp);
            let seen = state.deletes.get_mut(&at).expect("the state holds the delete");
            assert_eq!(seen.insert(at.writer, at.hlc), Some(at.hlc), "a delete covers itself");
            seen.insert(at.writer, saw.hlc);
            // what the delete dropped, and an expiry keeps by name
            state.dead.clear();
            state.encode_compact()
        }
    });
    expiry
}

fn pause() {
    std::thread::sleep(std::time::Duration::from_millis(3));
}

/// A document that member A inserted, that B wrote again, and that A let expire without having heard of that.
struct Case {
    /// The collection without a document, as a page.
    before: SnapshotPage,
    a: Engine,
    ca: CollectionMeta,
    id: DocId,
    insert: OplogEntry,
    newer: OplogEntry,
    expiry: OplogEntry,
    _dirs: [tempfile::TempDir; 2],
}

fn case(policy: MergePolicy) -> Case {
    let (a, da) = engine();
    let ca = a.create_collection_with_policy("shop", "orders", policy, None).unwrap();
    let before = a.snapshot_page(None, None).unwrap();
    let id = a.insert(&ca, doc! { "_id": 1, "a": 1, "b": "text" }).unwrap();
    let insert = of_kind(&a, OpKind::Insert).remove(0);
    let (b, db) = engine();
    let cb = takes(&b, &a, &a.snapshot_page(None, None).unwrap());
    pause();
    b.replace(&cb, &id, doc! { "_id": 1, "a": 2, "b": "text" }, false).unwrap();
    let newer = of_kind(&b, OpKind::Replace).pop().unwrap();
    pause();
    a.delete(&ca, &id).unwrap();
    let expiry = as_expiry(&of_kind(&a, OpKind::Delete).remove(0), insert.stamp);
    let stamps = [&insert, &newer, &expiry].map(|entry| entry.stamp);
    assert!(stamps[0] < stamps[1] && stamps[1] < stamps[2], "premise: {policy:?} {stamps:?}");
    Case { before, a, ca, id, insert, newer, expiry, _dirs: [da, db] }
}

/// A member with the collection and no document.
fn empty_member(case: &Case) -> (Engine, CollectionMeta, tempfile::TempDir) {
    let (c, dir) = engine();
    let cc = takes(&c, &case.a, &case.before);
    (c, cc, dir)
}

fn stands(e: &Engine, c: &CollectionMeta, id: &DocId) -> Option<i32> {
    e.get(c, id).unwrap().map(|doc| doc.get_i32("a").unwrap())
}

/// Removes what it finds.
struct Remove;

impl ModifySpec for Remove {
    fn matches(&self, _: &Document) -> kimmy_core::Result<bool> {
        Ok(true)
    }
    fn compare(&self, _: &Document, _: &Document) -> std::cmp::Ordering {
        std::cmp::Ordering::Equal
    }
    fn apply(&self, _: &Document) -> Result<Option<Document>, String> {
        Ok(None)
    }
    fn upsert(&self) -> Option<Result<Document, String>> {
        None
    }
}

/// An update of one field of the document.
pub(crate) struct Set(pub(crate) &'static str, pub(crate) i64);

impl ModifySpec for Set {
    fn matches(&self, _: &bson::Document) -> kimmy_core::Result<bool> {
        Ok(true)
    }
    fn compare(&self, _: &bson::Document, _: &bson::Document) -> std::cmp::Ordering {
        std::cmp::Ordering::Equal
    }
    fn apply(&self, doc: &bson::Document) -> Result<Option<bson::Document>, String> {
        let mut next = doc.clone();
        next.insert(self.0, self.1);
        Ok(Some(next))
    }
    fn effects(
        &self,
        _: &bson::Document,
        _: &bson::Document,
    ) -> Option<Result<kimmy_core::effects::Effects, String>> {
        let mut effects = kimmy_core::effects::Effects::new();
        let path = kimmy_core::merge_state::Path::flat(self.0).unwrap();
        effects.set(path, kimmy_core::merge_state::Value::Int64(self.1));
        Some(Ok(effects))
    }
    fn upsert(&self) -> Option<Result<bson::Document, String>> {
        None
    }
}
const ORDERS: [[usize; 3]; 6] = [[0, 1, 2], [0, 2, 1], [1, 0, 2], [1, 2, 0], [2, 0, 1], [2, 1, 0]];

#[test]
fn an_expiry_ends_the_version_it_saw_and_none_newer_in_any_order_of_entries() {
    for policy in POLICIES {
        let case = case(policy);
        let entries = [&case.insert, &case.newer, &case.expiry];
        for order in ORDERS {
            let (c, cc, _dir) = empty_member(&case);
            for i in order {
                c.apply_remote(&cc, entries[i]).unwrap();
            }
            assert_eq!(stands(&c, &cc, &case.id), Some(2), "{policy:?} {order:?}");
            for entry in entries {
                assert!(!c.apply_remote(&cc, entry).unwrap(), "{policy:?} {order:?}: once more");
                let kept = c.oplog_entry(&entry.stamp).unwrap();
                assert_eq!(kept.as_ref(), Some(entry), "{policy:?} {order:?}: served onward");
            }
            assert_eq!(stands(&c, &cc, &case.id), Some(2), "{policy:?} {order:?}");
            assert_eq!(c.count(&cc, crate::WalkScope::Request).unwrap(), 1);
        }
        // without the newer version the document is gone
        for order in [[0, 2], [2, 0]] {
            let (c, cc, _dir) = empty_member(&case);
            for i in order {
                c.apply_remote(&cc, entries[i]).unwrap();
            }
            assert_eq!(stands(&c, &cc, &case.id), None, "{policy:?} {order:?}");
            assert_eq!(c.count(&cc, crate::WalkScope::Request).unwrap(), 0);
        }
    }
}

/// The page of a member that holds the expiry, and that of one that holds the newer version, in both orders; and a page of a
/// member that took the expiry by a page.
#[test]
fn a_page_carries_the_version_an_expiry_ended() {
    for policy in POLICIES {
        let case = case(policy);
        let holds = |entries: &[&OplogEntry]| {
            let (c, cc, dir) = empty_member(&case);
            for entry in entries {
                c.apply_remote(&cc, entry).unwrap();
            }
            (c, dir)
        };
        let (gone, _dg) = holds(&[&case.insert, &case.expiry]);
        let (newer, _dn) = holds(&[&case.insert, &case.newer]);
        let tombstone = |e: &Engine| {
            let page = e.snapshot_page(None, None).unwrap();
            assert_eq!(page.deleted_documents.len(), 1, "{policy:?}");
            page.deleted_documents[0].clone()
        };
        let (second, _ds) = engine();
        takes(&second, &gone, &gone.snapshot_page(None, None).unwrap());
        assert_eq!(tombstone(&second), tombstone(&gone), "{policy:?}: whole, and handed on so");
        if policy == MergePolicy::Document {
            assert_eq!(tombstone(&gone).meta, case.expiry.meta);
        }
        for from in [[&gone, &newer], [&newer, &gone], [&second, &newer], [&newer, &second]] {
            let (c, _dir) = engine();
            let mut cc = None;
            for from in from {
                cc = Some(takes(&c, from, &from.snapshot_page(None, None).unwrap()));
            }
            assert_eq!(stands(&c, &cc.unwrap(), &case.id), Some(2), "{policy:?}");
        }
        // and with an entry after the page
        let (c, _dir) = engine();
        let cc = takes(&c, &second, &second.snapshot_page(None, None).unwrap());
        assert_eq!(stands(&c, &cc, &case.id), None, "{policy:?}");
        assert!(c.apply_remote(&cc, &case.newer).unwrap(), "{policy:?}");
        assert_eq!(stands(&c, &cc, &case.id), Some(2), "{policy:?}");
    }
}

/// A document is made again after the expiry, and a client deletes it: both end what the expiry had seen, and the newer version
/// that it had not seen.
#[test]
fn a_write_after_an_expiry_and_a_clients_delete_are_what_they_were() {
    for policy in POLICIES {
        let case = case(policy);
        let (c, cc, _dir) = empty_member(&case);
        for entry in [&case.insert, &case.expiry] {
            c.apply_remote(&cc, entry).unwrap();
        }
        c.insert(&cc, doc! { "_id": 1, "a": 3 }).unwrap();
        assert!(!c.apply_remote(&cc, &case.insert).unwrap());
        assert_eq!(c.get(&cc, &case.id).unwrap(), Some(doc! { "_id": 1, "a": 3 }), "{policy:?}");
        c.apply_remote(&cc, &case.newer).unwrap();
        assert_eq!(
            stands(&c, &cc, &case.id),
            Some(3),
            "{policy:?}: the newest write of each field"
        );
        // the state holds an expiry and two lives, one of them awake by the write of another member
        pause();
        assert!(c.delete(&cc, &case.id).unwrap(), "{policy:?}");
        assert_eq!(stands(&c, &cc, &case.id), None, "{policy:?}");
        for entry in [&case.newer, &case.expiry, &case.insert] {
            c.apply_remote(&cc, entry).unwrap();
        }
        assert_eq!(
            stands(&c, &cc, &case.id),
            None,
            "{policy:?}: a client's delete ends all it saw"
        );
    }
}

/// A client deletes a document that an expiry did not end. The state is read whole for that: without its cells it would
/// look as if nothing stood.
#[test]
fn a_document_that_an_expiry_left_standing_can_be_deleted() {
    for policy in POLICIES {
        let case = case(policy);
        for by_modify in [false, true] {
            let (c, cc, _dir) = empty_member(&case);
            for entry in [&case.expiry, &case.newer] {
                c.apply_remote(&cc, entry).unwrap();
            }
            if by_modify {
                let key = crate::docs::doc_key(&case.id).unwrap();
                let spec: Arc<dyn ModifySpec + Send + Sync> = Arc::new(Remove);
                let at = Arc::new(Candidates::Keys(vec![key]));
                assert!(c.find_and_modify_first(&cc, &at, &spec).unwrap().modified);
            } else {
                assert!(c.delete(&cc, &case.id).unwrap(), "{policy:?}");
            }
            assert_eq!(stands(&c, &cc, &case.id), None, "{policy:?}");
        }
    }
}

/// A stored tombstone keeps the version through a page and through what is taken over it.
#[test]
fn a_stored_tombstone_keeps_the_version() {
    let case = case(MergePolicy::Document);
    let mut record = DocRecord::tombstone_of(case.expiry.stamp, &case.id);
    record.meta.clone_from(&case.expiry.meta);
    let txn = case.a.begin_write(WriterHolder::Replication).unwrap();
    crate::live_count::put_record(
        &txn,
        &mut txn.open_table(tables::DOCS).unwrap(),
        case.ca.id.0,
        &crate::docs::doc_key(&case.id).unwrap(),
        &crate::codec::encode_doc_record(&record),
    )
    .unwrap();
    txn.commit().unwrap();
    assert_eq!(stands(&case.a, &case.ca, &case.id), None);
    assert!(!case.a.apply_remote(&case.ca, &case.insert).unwrap());
    assert_eq!(stands(&case.a, &case.ca, &case.id), None);
    let page = case.a.snapshot_page(None, None).unwrap();
    assert_eq!(page.deleted_documents[0].meta, case.expiry.meta);
    assert!(case.a.apply_remote(&case.ca, &case.newer).unwrap());
    assert_eq!(stands(&case.a, &case.ca, &case.id), Some(2));
}
