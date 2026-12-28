//! How many bytes of index entries one commit takes. A compound index has an entry for each element
//! of an array, and each holds the document's other fields whole, so a small request can ask for
//! gigabytes, and every other write waits for the commit that writes them. A request that may be
//! made in several commits is cut; one that may not is refused; what a peer took is stored.

use bson::{Document, doc};
use kimmy_core::index_meta::IndexField;
use kimmy_core::{DocId, Error as CoreError};
use redb::{ReadableDatabase, ReadableTable};

use crate::index::{ENTRY_BYTES_ENDING_A_COMMIT, MAX_ENTRY_BYTES_OF_A_REQUEST};
use crate::{
    Candidates, CollectionMeta, DurabilityClass, Engine, ModifySpec, SinkMode, StorageError,
    WalkScope, WhenMatched, tables,
};

const TEXT: usize = 4096;

/// A document whose entries in one of [`with_indexes`] take a little more than `n` times [`TEXT`].
fn wide(id: i64, n: i32) -> Document {
    // The array itself is an entry as well.
    doc! { "_id": id, "t": "x".repeat(TEXT), "a": (0..n - 1).collect::<Vec<i32>>() }
}

fn with_indexes(count: usize) -> (Engine, CollectionMeta, tempfile::TempDir) {
    let dir = tempfile::tempdir().unwrap();
    let engine = Engine::open(&dir.path().join("kimmy.redb")).unwrap();
    engine.create_collection("lab", "c").unwrap();
    for i in 0..count {
        // Another field at the end, so that no two are the same index.
        let mut fields = vec![IndexField::ascending("t"), IndexField::ascending("a")];
        fields.push(IndexField::ascending(format!("f{i}")));
        engine.create_index("lab", "c", fields, false, None).unwrap();
    }
    let coll = engine.get_collection("lab", "c").unwrap();
    (engine, coll, dir)
}

/// Whether requests share their commits, which the durability of the node decides.
fn set_combined(engine: &Engine, combined: bool) {
    let class = if combined { DurabilityClass::Coalesced } else { DurabilityClass::Durable };
    engine.set_durability(class, std::time::Duration::from_millis(5));
    assert_eq!(engine.combiner_enabled(), combined);
}

/// The rows of the collection's indexes.
fn entries(engine: &Engine, coll: &CollectionMeta) -> usize {
    let txn = engine.db().begin_read().unwrap();
    let rows = txn.open_table(tables::INDEX_ENTRIES).unwrap();
    let of_the_indexes = |row: &(u64, u32, &[u8], &[u8])| {
        row.0 == coll.id.0 && coll.indexes.iter().any(|index| index.id == row.1)
    };
    rows.iter().unwrap().filter(|row| of_the_indexes(&row.as_ref().unwrap().0.value())).count()
}

fn is_refused(err: StorageError) {
    let StorageError::Core(CoreError::ValueTooLarge { bytes, max, .. }) = &err else {
        panic!("{err:?}");
    };
    assert_eq!(*max, MAX_ENTRY_BYTES_OF_A_REQUEST);
    assert!(*bytes > *max, "{bytes}");
    assert!(err.to_string().contains("limit of index entries that one commit may add"), "{err}");
}

/// Every document of the batch is far under what one may have.
#[test]
fn a_bulk_insert_is_held_to_the_entries_of_one_commit() {
    let each = MAX_ENTRY_BYTES_OF_A_REQUEST / TEXT / 8;
    for combined in [true, false] {
        let (engine, coll, _dir) = with_indexes(1);
        set_combined(&engine, combined);
        let batch = |n: i64| (0..n).map(|id| wide(id, each as i32)).collect::<Vec<_>>();
        let refused = engine.insert_many(&coll, batch(9)).unwrap_err();
        assert_eq!(refused.index, Some(7), "seven documents fit: {refused:?}");
        is_refused(refused.source);
        assert_eq!(engine.count(&coll, WalkScope::Request).unwrap(), 0);
        assert_eq!(entries(&engine, &coll), 0);
        // The count is the request's, and not the transaction's or the node's.
        assert_eq!(engine.insert_many(&coll, batch(7)).unwrap().len(), 7);
        assert_eq!(entries(&engine, &coll), 7 * each);
    }
}

/// One document, whose entries in each index are a quarter of what a commit takes.
#[test]
fn a_document_is_held_to_the_entries_of_all_its_indexes_together() {
    let elements = (MAX_ENTRY_BYTES_OF_A_REQUEST / TEXT / 4) as i32;
    for combined in [true, false] {
        let (engine, coll, _dir) = with_indexes(5);
        set_combined(&engine, combined);
        is_refused(engine.insert(&coll, wide(1, elements)).unwrap_err());
        assert_eq!(engine.count(&coll, WalkScope::Request).unwrap(), 0);
        engine.insert(&coll, wide(1, elements / 2)).unwrap();
        let grown = engine.replace(&coll, &DocId::Int64(1), wide(1, elements), false);
        is_refused(grown.unwrap_err());
        let up_front = engine.check_output_indexes(&coll, &[wide(2, elements)], SinkMode::Insert);
        is_refused(up_front.unwrap_err());
        assert_eq!(entries(&engine, &coll), 5 * (elements / 2) as usize);
    }
}

/// A member with little memory has a lower limit: a quarter of what one write may take there.
#[test]
fn the_entries_of_one_commit_follow_the_memory_of_the_member() {
    let elements = (MAX_ENTRY_BYTES_OF_A_REQUEST / TEXT / 4) as i32;
    for combined in [true, false] {
        let (engine, coll, _dir) = with_indexes(1);
        set_combined(&engine, combined);
        engine.set_merge_state_memory(MAX_ENTRY_BYTES_OF_A_REQUEST / 2);
        let refused = engine.insert(&coll, wide(1, elements)).unwrap_err();
        let StorageError::Core(CoreError::ValueTooLarge { max, .. }) = refused else {
            panic!("{refused:?}");
        };
        assert_eq!(max, MAX_ENTRY_BYTES_OF_A_REQUEST / 8);
        engine.insert(&coll, wide(1, elements / 4)).unwrap();
        engine.set_merge_state_memory(usize::MAX);
        engine.insert(&coll, wide(2, elements)).unwrap();
    }
}

struct Each(fn(&Document) -> Option<Document>);

impl ModifySpec for Each {
    fn matches(&self, _: &Document) -> kimmy_core::Result<bool> {
        Ok(true)
    }
    fn compare(&self, _: &Document, _: &Document) -> std::cmp::Ordering {
        std::cmp::Ordering::Equal
    }
    fn apply(&self, doc: &Document) -> std::result::Result<Option<Document>, String> {
        Ok((self.0)(doc))
    }
    fn upsert(&self) -> Option<std::result::Result<Document, String>> {
        None
    }
}

/// Requests of many documents are cut where a commit has enough, and refused nothing: each of the
/// ten documents has more than a third of what ends one.
#[test]
fn a_request_of_many_documents_is_cut_into_commits_by_its_index_entries() {
    let elements = ENTRY_BYTES_ENDING_A_COMMIT / TEXT / 3 + 1;
    let (engine, coll, _dir) = with_indexes(1);
    let output = |n: i32| (0..10).map(|id| wide(id, n)).collect::<Vec<_>>();
    let written = engine.write_documents(&coll, output(elements as i32), SinkMode::Insert).unwrap();
    assert_eq!((written.counts.inserted, written.commits), (10, 4), "3 + 3 + 3 + 1");
    assert_eq!(entries(&engine, &coll), 10 * elements);

    // The old entries go and the new ones come: two documents end a commit.
    let update = Each(|doc| {
        let mut next = doc.clone();
        next.insert("t", "y".repeat(TEXT));
        Some(next)
    });
    let changed = engine.modify_where(&coll, &Candidates::Scan, &update, None).unwrap();
    assert_eq!((changed.matched, changed.modified, changed.commits), (10, 10, 5));
    assert_eq!(entries(&engine, &coll), 10 * elements);
    let all_changed = |doc: Document| assert!(doc.get_str("t").unwrap().starts_with('y'));
    (0..10).for_each(|id| all_changed(engine.get(&coll, &DocId::Int64(id)).unwrap().unwrap()));

    // An update that leaves the indexed fields alone moves none of them.
    let beside = Each(|doc| {
        let mut next = doc.clone();
        next.insert("n", 1);
        Some(next)
    });
    let changed = engine.modify_where(&coll, &Candidates::Scan, &beside, None).unwrap();
    assert_eq!((changed.modified, changed.commits), (10, 1));

    let replace = SinkMode::Merge { when_matched: WhenMatched::Replace, insert_unmatched: false };
    let written = engine.write_documents(&coll, output(elements as i32), replace).unwrap();
    assert_eq!((written.counts.replaced, written.commits), (10, 5));

    let removed = engine.modify_where(&coll, &Candidates::Scan, &Each(|_| None), Some(9)).unwrap();
    assert_eq!((removed.matched, removed.commits), (9, 3), "not one more than was asked for");
    assert_eq!(entries(&engine, &coll), elements);
}

/// The member that took a document may not have the index, or be of an earlier release.
#[test]
fn a_document_from_a_peer_is_stored_whatever_its_index_entries_take() {
    let elements = (MAX_ENTRY_BYTES_OF_A_REQUEST / TEXT / 4) as i32;
    let (origin, there, _a) = with_indexes(0);
    let (engine, _, _b) = with_indexes(5);
    let ids = [1, 2, 3];
    origin.insert_many(&there, ids.map(|id| wide(id, elements)).to_vec()).unwrap();
    origin.replace(&there, &DocId::Int64(2), wide(2, elements + 1), false).unwrap();
    let mine = engine.witnessed_vector().unwrap();
    let start = mine.behind(&origin.version_vector().unwrap()).unwrap();
    let sent = origin.entries_for_peer(start, 1024, WalkScope::Background).unwrap().entries;
    engine.apply_batch(&sent).unwrap();
    let coll = engine.get_collection("lab", "c").unwrap();
    assert_eq!(engine.count(&coll, WalkScope::Request).unwrap(), 3);
    assert_eq!(entries(&engine, &coll), 5 * (3 * elements as usize + 1));
    // It is removed here as any other.
    for id in ids {
        assert!(engine.delete(&coll, &DocId::Int64(id)).unwrap());
    }
    assert_eq!(entries(&engine, &coll), 0);
}

/// A rewind puts back what was stored, whatever the limit of one document in one index is now: a
/// unique index too, which refuses in a rewind what it cannot key.
#[test]
fn a_rewind_puts_back_a_document_that_a_client_could_not_write_now() {
    let (origin, there, _a) = with_indexes(0);
    let (engine, _, _b) = with_indexes(0);
    // Nine entries of 8 MiB: more than the 64 MiB one document may have in an index.
    let over = doc! { "_id": 1i64, "t": "x".repeat(8 << 20), "a": (0..8).collect::<Vec<i32>>() };
    for unique in [false, true] {
        let fields = vec![IndexField::ascending("t"), IndexField::ascending("a")];
        engine.create_index("lab", "c", fields, unique, None).unwrap();
        let mut newer = over.clone();
        newer.insert("n", i32::from(unique));
        origin.replace(&there, &DocId::Int64(1), newer, true).unwrap();
        let mine = engine.witnessed_vector().unwrap();
        let start = mine.behind(&origin.version_vector().unwrap()).unwrap();
        let sent = origin.entries_for_peer(start, 1024, WalkScope::Background).unwrap().entries;
        engine.apply_batch(&sent).unwrap();
        let coll = engine.get_collection("lab", "c").unwrap();
        assert!(matches!(
            engine.replace(&coll, &DocId::Int64(1), over.clone(), false).unwrap_err(),
            StorageError::Core(CoreError::InvalidQuery(_))
        ));
        assert_eq!(entries(&engine, &coll), 9, "unique: {unique}");
        let target = engine.version_vector().unwrap().iter().map(|(_, hlc)| hlc).max().unwrap();
        engine.replace(&coll, &DocId::Int64(1), wide(1, 3), false).unwrap();
        assert_eq!(entries(&engine, &coll), 3);

        assert_eq!(engine.rewind_to(target).unwrap().reverted, 1);
        assert_eq!(entries(&engine, &coll), 9, "unique: {unique}");
        let back = engine.get(&coll, &DocId::Int64(1)).unwrap().unwrap();
        assert_eq!(back.get_str("t").unwrap().len(), 8 << 20);
        // The unique index is not made over a document it cannot key.
        assert!(engine.delete(&coll, &DocId::Int64(1)).unwrap());
        let index = coll.indexes[0].name.clone();
        engine.drop_index("lab", "c", &index).unwrap();
    }
}
