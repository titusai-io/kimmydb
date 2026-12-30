//! What a client may write to a `field` collection, by what its oplog entry takes when it is sent (ADR-311).

use std::time::Duration;

use bson::{Bson, Document, doc};
use kimmy_core::effects::Effects;
use kimmy_core::limits::MAX_SENT_BYTES;
use kimmy_core::merge_state::{Path, Value};
use kimmy_core::{DocId, Error as CoreError, MergePolicy};

use crate::{CollectionMeta, Engine, StorageError};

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
    // The whole log: a window for a peer ends by its bytes before the last of several large entries.
    let entries = e.read_oplog_from(kimmy_core::Hlc::ZERO, usize::MAX, crate::WalkScope::Request);
    let last = entries.unwrap().pop().unwrap();
    assert!(last.kind.is_document(), "{:?}", last.kind);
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

/// An update is refused for the paths of what it leaves as well, before it builds the state, which has each of them twice.
#[test]
fn an_update_is_refused_for_its_paths_before_its_state_is_built() {
    struct Copy;
    impl crate::ModifySpec for Copy {
        fn matches(&self, _: &Document) -> kimmy_core::Result<bool> {
            Ok(true)
        }
        fn compare(&self, _: &Document, _: &Document) -> std::cmp::Ordering {
            std::cmp::Ordering::Equal
        }
        fn apply(&self, doc: &Document) -> std::result::Result<Option<Document>, String> {
            let mut next = doc.clone();
            next.insert("n".repeat(100_000), doc.get("map").unwrap().clone());
            Ok(Some(next))
        }
        fn upsert(&self) -> Option<std::result::Result<Document, String>> {
            None
        }
    }
    let dir = tempfile::tempdir().unwrap();
    let e = open(&dir);
    let c = field(&e, "c");
    e.insert(&c, doc! { "_id": 1i64, "map": numbers(600) }).unwrap();
    let counted = assert_refused(e.modify_where(&c, &crate::Candidates::Scan, &Copy, None));
    assert!((60_000_000..61_000_000).contains(&counted), "each path once: {counted}");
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
    fn effects(&self, _: &Document, _: &Document) -> Option<std::result::Result<Effects, String>> {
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

/// What says that an insert need not be measured is never less than what the insert takes.
#[test]
fn an_insert_never_takes_more_than_the_quick_look_says() {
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
        let at_most = body + crate::field_write::state_of_any_insert(body);
        assert!(at_most >= last_sent(&e), "{id}: {at_most} of {}", last_sent(&e));
        // Again over its tombstone, whose state stays in the new one.
        e.delete(&c, &DocId::Int64(id)).unwrap();
        let tombstone = last_sent(&e);
        e.insert(&c, again).unwrap();
        let at_most = tombstone + body + crate::field_write::state_of_any_insert(body);
        assert!(at_most >= last_sent(&e), "{id} again: {at_most} of {}", last_sent(&e));
    }
}

/// The names of fields that were removed stay for as long as the document lives, whatever retention has removed. A
/// delete and an insert end that: at once if what both leave is sent, and else when retention has removed the delete.
#[test]
fn only_a_delete_ends_the_names_of_fields_that_were_removed() {
    let dir = tempfile::tempdir().unwrap();
    let e = open(&dir);
    let c = field(&e, "c");
    let later = std::cell::Cell::new(crate::physical_now_ms());
    let retention = || {
        later.set(later.get() + 1_000_000_000);
        e.collect_garbage_at(later.get(), crate::RetentionPolicy::new(0, 0)).unwrap();
    };
    let wide = |c: char, fields: usize| {
        doc! { "_id": 1i64, String::from(c).repeat(100_000): numbers(fields) }
    };
    e.insert(&c, wide('a', 100)).unwrap();
    let names = last_sent(&e);
    assert!(names > 30_000_000, "premise: {names}");
    e.replace(&c, &ID, doc! { "_id": 1i64 }, false).unwrap();
    retention();
    e.replace(&c, &ID, doc! { "_id": 1i64, "v": 1 }, false).unwrap();
    assert!(last_sent(&e) > names - 200_000, "they stay: {}", last_sent(&e));
    assert_refused(e.replace(&c, &ID, wide('b', 100), false));

    e.delete(&c, &ID).unwrap();
    // A third of them are left, and what is inserted has its own three times.
    assert_refused(e.insert(&c, wide('b', 120)));
    e.insert(&c, wide('b', 90)).unwrap();
    assert!(last_sent(&e) > 36_000_000, "{}", last_sent(&e));
    e.delete(&c, &ID).unwrap();
    retention();
    e.insert(&c, wide('b', 120)).unwrap();
    e.delete(&c, &ID).unwrap();
    retention();
    e.insert(&c, doc! { "_id": 1i64 }).unwrap();
    assert!(last_sent(&e) < 1_000, "{}", last_sent(&e));
}

/// What a delete left counts for a small insert over it as well, which is not measured where nothing was before it. It is
/// refused before it has a stamp, as any other.
#[test]
fn a_small_insert_over_a_large_tombstone_is_measured() {
    let small = doc! { "_id": 1i64, "s".repeat(4_000): numbers(600) };
    let body = bson::serialize_to_vec(&small).unwrap().len();
    assert!(crate::field_write::always_admitted(0, body), "premise: {body}");
    let dir = tempfile::tempdir().unwrap();
    let e = open(&dir);
    let c = field(&e, "c");
    e.lift_admission_caps_for_test();
    for name in ["a", "b"] {
        e.insert(&c, doc! { "_id": 1i64, name.repeat(100_000): numbers(190) }).unwrap();
        e.delete(&c, &ID).unwrap();
    }
    let left = last_sent(&e);
    assert!((MAX_SENT_BYTES - 5_000_000..MAX_SENT_BYTES).contains(&left), "premise: {left}");
    drop(e);
    let e = open(&dir);
    let c = e.get_collection("shop", "c").unwrap();
    let clock = e.clock_last();
    assert_refused(e.insert(&c, small));
    assert_eq!(e.clock_last(), clock);
    e.insert(&c, doc! { "_id": 1i64 }).unwrap();
}

/// An upsert that creates its document is held to the limit where its paths alone, once each, are within it.
#[test]
fn an_upsert_is_held_to_what_its_state_takes() {
    /// Sets as many fields of one map by their paths.
    struct Create(usize);
    impl crate::ModifySpec for Create {
        fn matches(&self, _: &Document) -> kimmy_core::Result<bool> {
            Ok(false)
        }
        fn compare(&self, _: &Document, _: &Document) -> std::cmp::Ordering {
            std::cmp::Ordering::Equal
        }
        fn apply(&self, doc: &Document) -> std::result::Result<Option<Document>, String> {
            Ok(Some(doc.clone()))
        }
        fn upsert(&self) -> Option<std::result::Result<Document, String>> {
            Some(Ok(doc! { "_id": 1i64, "n".repeat(100_000): numbers(self.0) }))
        }
        fn upsert_effects(
            &self,
            _: &Document,
        ) -> Option<std::result::Result<kimmy_core::effects::UpsertEffects, String>> {
            let map = Path::flat(&"n".repeat(100_000)).unwrap();
            let field = |i: usize| (map.child(&i.to_string()).unwrap(), Value::Int32(1));
            let set = (0..self.0).map(field).collect();
            Some(Ok(kimmy_core::effects::UpsertEffects { set, ..Default::default() }))
        }
    }
    let dir = tempfile::tempdir().unwrap();
    let e = open(&dir);
    let c = field(&e, "c");
    let create = |fields| e.find_and_modify(&c, &crate::Candidates::Scan, &Create(fields));
    let before = e.version_vector().unwrap();
    assert_refused(create(400));
    assert_eq!(e.version_vector().unwrap(), before);
    create(100).unwrap();
}

/// An insert of 18 KB can take 60 MB of state. Smaller ones are not measured, so what says which those are must be right.
#[test]
fn a_small_document_with_a_large_state_is_refused_by_every_insert() {
    let names = ('0'..='z').flat_map(|a| ('0'..='z').map(move |b| format!("{a}{b}")));
    let fields: Document = names.take(2_200).map(|name| (name, Bson::Null)).collect();
    let small = doc! { "_id": 1i64, "n".repeat(9_000): fields };
    let body = bson::serialize_to_vec(&small).unwrap().len();
    assert!(body < 18_000, "premise: {body}");
    for combined in [true, false] {
        let dir = tempfile::tempdir().unwrap();
        let e = open(&dir);
        if combined {
            e.set_durability(crate::DurabilityClass::Coalesced, Duration::from_millis(1));
        }
        let c = field(&e, "c");
        assert!(assert_refused(e.insert(&c, small.clone())) > 59_000_000);
        assert_refused(e.insert_many(&c, vec![small.clone()]).map_err(|refused| refused.source));
        assert_refused(e.replace(&c, &ID, small.clone(), true));
    }
}

/// The log names the document of an entry and its collection, also once the collection is dropped.
#[test]
fn an_entry_is_named_by_its_collection_and_id() {
    let dir = tempfile::tempdir().unwrap();
    let e = open(&dir);
    let c = field(&e, "c");
    e.insert(&c, doc! { "_id": "x".repeat(500) }).unwrap();
    let entries = e.entries_for_peer(kimmy_core::Hlc::ZERO, 10_000, crate::WalkScope::Request);
    let entry = entries.unwrap().entries.pop().unwrap();
    let (collection, id) = e.name_of_entry(&entry).unwrap();
    assert_eq!(collection, "shop.c");
    assert!(id.starts_with("string _id of 500 bytes starting") && id.len() < 100, "{id}");
    e.drop_collection("shop", "c").unwrap();
    assert_eq!(e.name_of_entry(&entry).unwrap(), (collection, id));
}
