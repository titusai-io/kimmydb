//! What a client may write to a `field` collection, by what its oplog entry takes when it is sent, and what is known of
//! the documents that are larger (ADR-311).

use std::time::Duration;

use bson::{Bson, Document, doc};
use kimmy_core::effects::Effects;
use kimmy_core::limits::MAX_SENT_BYTES;
use kimmy_core::merge_state::{Path, Value};
use kimmy_core::{DocId, Error as CoreError, MergePolicy};
use redb::{ReadableDatabase, ReadableTable};

use crate::{CollectionMeta, Engine, InPlace, StorageError, codec};

const ID: DocId = DocId::Int64(1);

fn open(dir: &tempfile::TempDir) -> Engine {
    Engine::open(&dir.path().join("kimmy.redb")).unwrap()
}

fn field(e: &Engine, name: &str) -> CollectionMeta {
    e.create_collection_with_policy("shop", name, MergePolicy::Field, None).unwrap()
}

/// `{"<240 KB>": {"a": {"a": ... 1}}}`, 97 levels.
fn a_long_name_over_97_levels() -> Document {
    let mut inner = doc! { "a": 1 };
    for _ in 0..95 {
        inner = doc! { "a": inner };
    }
    doc! { "_id": 1i64, "n".repeat(240_000): inner }
}

fn numbers(n: usize) -> Document {
    (0..n).map(|i| (i.to_string(), Bson::Int32(1))).collect()
}

/// The bytes that the last write's state and document take in its oplog entry, as it is sent.
fn last_sent(e: &Engine) -> usize {
    let entries = e.entries_for_peer(kimmy_core::Hlc::ZERO, 10_000, crate::WalkScope::Request);
    let last = entries.unwrap().entries.pop().unwrap();
    last.body.map_or(0, |b| b.len()) + last.meta.map_or(0, |m| m.len())
}

#[track_caller]
fn assert_refused<T: std::fmt::Debug>(result: crate::Result<T>) -> usize {
    match result {
        Err(StorageError::Core(CoreError::MergeStateTooLarge { state, body, max })) => {
            assert_eq!(max, MAX_SENT_BYTES);
            assert!(state + body > max);
            state + body
        }
        other => panic!("not refused for its state: {other:?}"),
    }
}

/// The shapes of a document whose state is many times its size, each within 16 MiB and 100 levels.
#[test]
fn a_document_is_held_to_what_its_state_takes_and_not_to_its_own_size() {
    let dir = tempfile::tempdir().unwrap();
    let e = open(&dir);
    let c = field(&e, "c");
    let named = |n: usize, digits: usize| -> Document {
        (0..n as i32).map(|i| (format!("{i:0digits$}"), Bson::Int32(i))).collect()
    };
    let maps: Document = (0..300_000)
        .map(|i| (format!("{i:07}"), Bson::from(doc! { "qty": i, "ok": true })))
        .collect();
    let refused = [
        ("a name of 240 KB over 97 levels", a_long_name_over_97_levels(), 70),
        ("100,000 numbers under a name of 200", doc! { "n".repeat(200): named(100_000, 6) }, 68),
        ("1,000,000 numbers in a map", doc! { "data": { "items": named(1_000_000, 7) } }, 112),
        ("300,000 small maps", doc! { "data": { "items": maps } }, 100),
    ];
    for (shape, document, megabytes) in refused {
        let before = e.version_vector().unwrap();
        let sent = assert_refused(e.insert(&c, document));
        assert_eq!(sent / 1_000_000, megabytes, "{shape}: {sent}");
        assert_eq!(e.version_vector().unwrap(), before, "{shape}: no stamp was minted");
    }
    e.insert(&c, doc! { "_id": 2i64, "data": { "items": named(130_000, 6) } }).unwrap();
    assert!(last_sent(&e) < MAX_SENT_BYTES);
    // The same documents have no state beside them in a collection of the other policy.
    let d = e.create_collection_with_policy("shop", "d", MergePolicy::Document, None).unwrap();
    e.insert(&d, a_long_name_over_97_levels()).unwrap();
}

/// A name of 1 MB over 130,000 fields would take 400 GB of state. It is refused for the length of its paths alone, at
/// every door.
#[test]
fn a_state_far_over_the_limit_is_refused_without_being_built() {
    let dir = tempfile::tempdir().unwrap();
    let e = open(&dir);
    let c = field(&e, "c");
    let document = doc! { "n".repeat(1_000_000): numbers(130_000) };
    assert!(assert_refused(e.insert(&c, document.clone())) > 130_000_000_000);
    assert_refused(e.replace(&c, &ID, document.clone(), true));
    e.insert(&c, doc! { "_id": 1i64 }).unwrap();
    assert_refused(e.replace(&c, &ID, document.clone(), false));
    e.delete(&c, &ID).unwrap();
    let mut over_a_tombstone = document;
    over_a_tombstone.insert("_id", 1i64);
    assert_refused(e.insert(&c, over_a_tombstone));
}

/// Sets `pad` to a string of this length, as an update does.
struct Pad(usize);

impl crate::ModifySpec for Pad {
    fn matches(&self, _: &Document) -> kimmy_core::Result<bool> {
        Ok(true)
    }
    fn compare(&self, _: &Document, _: &Document) -> std::cmp::Ordering {
        std::cmp::Ordering::Equal
    }
    fn apply(&self, doc: &Document) -> std::result::Result<Option<Document>, String> {
        let mut next = doc.clone();
        next.insert("pad", "x".repeat(self.0));
        Ok(Some(next))
    }
    fn effects(&self, _: &Document) -> Option<std::result::Result<Effects, String>> {
        let mut effects = Effects::new();
        effects.set(Path::flat("pad").unwrap(), Value::String("x".repeat(self.0)));
        Some(Ok(effects))
    }
    fn upsert(&self) -> Option<std::result::Result<Document, String>> {
        None
    }
}

/// The two ways of an insert, alone and with others, and an update: a document that comes to the limit exactly, or one
/// byte under it, is stored, and one with a character more is not.
#[test]
fn a_write_up_to_the_limit_is_stored_and_one_over_it_is_not() {
    let wide = |id: i64, pad: usize| {
        doc! { "_id": id, "n".repeat(200_000): numbers(66), "pad": "x".repeat(pad) }
    };
    // A character of `pad` is in the state and in the document.
    let most = |measured: usize| 20_000 + (MAX_SENT_BYTES - measured) / 2;
    for combined in [true, false] {
        let dir = tempfile::tempdir().unwrap();
        let e = open(&dir);
        if combined {
            e.set_durability(crate::DurabilityClass::Coalesced, Duration::from_millis(1));
        }
        let c = field(&e, "c");
        e.insert(&c, wide(1, 20_000)).unwrap();
        let pad = most(last_sent(&e));
        assert_refused(e.insert(&c, wide(2, pad + 1)));
        e.insert(&c, wide(2, pad)).unwrap();
        assert!((MAX_SENT_BYTES - 1..=MAX_SENT_BYTES).contains(&last_sent(&e)));

        let many = |pad| e.insert_many(&c, vec![doc! { "_id": 3i64 }, wide(4, pad)]);
        let refused = many(pad + 1).unwrap_err();
        assert_eq!(refused.index, Some(1));
        assert_refused::<()>(Err(refused.source));
        assert!(e.get(&c, &DocId::Int64(3)).unwrap().is_none(), "the batch is refused whole");
        many(pad).unwrap();

        let u = field(&e, "u");
        e.insert(&u, wide(1, 0)).unwrap();
        let update = |pad| e.modify_where(&u, &crate::Candidates::Scan, &Pad(pad), None);
        update(20_000).unwrap();
        let pad = most(last_sent(&e));
        assert_refused(update(pad + 1));
        update(pad).unwrap();
        assert!((MAX_SENT_BYTES - 1..=MAX_SENT_BYTES).contains(&last_sent(&e)));
    }
}

/// A document over the limit, from before there was one, is deleted, sent again as it is, and made smaller, and
/// refused every other change.
#[test]
fn a_document_over_the_limit_can_be_deleted_and_made_smaller_and_nothing_else() {
    let dir = tempfile::tempdir().unwrap();
    let e = open(&dir);
    let c = field(&e, "c");
    let large = |id: i64| {
        doc! { "_id": id, "n".repeat(120_000): numbers(66), "pad": "x".repeat(12_000_000) }
    };
    e.lift_admission_caps_for_test();
    e.insert_many(&c, vec![large(1), large(2), large(3)]).unwrap();
    drop(e);
    let e = open(&dir);
    let c = e.get_collection("shop", "c").unwrap();

    let mut more = large(1);
    more.insert("one", 1);
    assert_refused(e.replace(&c, &ID, more, false));
    assert!(!e.replace(&c, &ID, large(1), false).unwrap().modified, "as it is");
    let mut less = large(1);
    less.insert("pad", "");
    assert!(e.replace(&c, &ID, less, false).unwrap().modified);
    assert!(last_sent(&e) < MAX_SENT_BYTES);

    assert!(e.delete(&c, &DocId::Int64(2)).unwrap());
    assert!(last_sent(&e) < MAX_SENT_BYTES);
    // By a filter, as a client's `delete` with one does.
    struct Remove;
    impl crate::ModifySpec for Remove {
        fn matches(&self, doc: &Document) -> kimmy_core::Result<bool> {
            Ok(doc.get("_id") == Some(&Bson::Int64(3)))
        }
        fn compare(&self, _: &Document, _: &Document) -> std::cmp::Ordering {
            std::cmp::Ordering::Equal
        }
        fn apply(&self, _: &Document) -> std::result::Result<Option<Document>, String> {
            Ok(None)
        }
        fn upsert(&self) -> Option<std::result::Result<Document, String>> {
            None
        }
    }
    e.modify_where(&c, &crate::Candidates::Scan, &Remove, None).unwrap();
    assert!(e.get(&c, &DocId::Int64(3)).unwrap().is_none());
}

/// What says that a row is no reason to look closer is never less than what the row takes.
#[test]
fn a_stored_row_never_takes_more_than_the_quick_look_says() {
    let dir = tempfile::tempdir().unwrap();
    let e = open(&dir);
    let c = field(&e, "c");
    let shapes = [
        doc! {},
        doc! { "n".repeat(4_000): numbers(400) },
        doc! { "n".repeat(4_000): (0..60).map(|i| (i.to_string(), Bson::Null)).collect::<Document>() },
        doc! { "": { "": { "": { "": { "": Bson::Null } } } } },
        doc! { "n".repeat(6_000): numbers(800) },
        doc! { "n".repeat(60_000): numbers(8) },
        doc! { "v": "x".repeat(300_000) },
    ];
    for (id, mut document) in (1i64..).zip(shapes) {
        document.insert("_id", id);
        let (again, body) = (document.clone(), bson::serialize_to_vec(&document).unwrap().len());
        e.insert(&c, document).unwrap();
        let key = crate::docs::doc_key(&DocId::Int64(id)).unwrap();
        let txn = e.db().begin_read().unwrap();
        let docs = txn.open_table(crate::tables::DOCS).unwrap();
        let row = docs.get((c.id.0, key.as_slice())).unwrap().unwrap();
        let at_most = codec::sent_len_at_most(row.value()).unwrap();
        assert!(at_most >= last_sent(&e), "{id}: {at_most} of {}", last_sent(&e));
        // Again over its tombstone, whose state stays in the new one.
        e.delete(&c, &DocId::Int64(id)).unwrap();
        let tombstone = last_sent(&e);
        e.insert(&c, again).unwrap();
        let at_most = tombstone + body + crate::field_write::state_of_any_insert(body);
        assert!(at_most >= last_sent(&e), "{id} again: {at_most} of {}", last_sent(&e));
    }
}

/// The measure of the documents goes on where the last ask left it, finds the one that is too large, forgets it when it
/// is deleted, and looks at no document again once all were measured.
#[test]
fn the_documents_are_measured_a_part_at_each_ask_until_all_are() {
    let dir = tempfile::tempdir().unwrap();
    let e = open(&dir);
    let (c, d) = (field(&e, "c"), field(&e, "d"));
    e.set_snapshot_room_for_test(Some(64 * 1024));
    let other = e.create_collection_with_policy("shop", "o", MergePolicy::Document, None).unwrap();
    e.insert(&other, doc! { "_id": 1i64, "pad": "x".repeat(200_000) }).unwrap();
    for id in 0..3i64 {
        e.insert(&c, doc! { "_id": id }).unwrap();
        e.insert(&d, doc! { "_id": id }).unwrap();
    }
    let ask = |budget| e.in_place_of_entries(&[], budget).unwrap();
    // No time at all is time for one document.
    for asked in 0..6 {
        assert_eq!(ask(Duration::ZERO), InPlace::Measuring, "{asked}");
    }
    assert_eq!(ask(Duration::ZERO), InPlace::Snapshot);
    e.delete(&other, &ID).unwrap();
    e.insert(&d, doc! { "_id": 9i64, "pad": "x".repeat(60_000) }).unwrap();
    assert_eq!(ask(Duration::ZERO), InPlace::Snapshot, "measured a moment ago");

    // A page that had no room for it says so to the next ask.
    let mut after = None;
    let refused = loop {
        match e.snapshot_page(after.take(), None) {
            Ok(page) => after = Some(page.next.expect("a page refuses the document")),
            Err(refused) => break refused,
        }
    };
    assert!(matches!(refused, StorageError::SnapshotRowTooLarge { .. }), "{refused}");
    let InPlace::Nothing(named) = ask(Duration::ZERO) else { panic!("the document is too large") };
    assert_eq!(named, "the document with _id Int64(9) of shop.d");
    e.delete(&d, &DocId::Int64(9)).unwrap();
    assert_eq!(ask(Duration::ZERO), InPlace::Measuring, "from the start");
    assert_eq!(ask(Duration::from_secs(60)), InPlace::Snapshot);
}
