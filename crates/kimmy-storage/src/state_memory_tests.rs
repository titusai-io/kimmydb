//! What a client's write of a document of a `field` collection may take of the member's memory (ADR-318).

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering::SeqCst};

use bson::{Bson, Document, doc};
use kimmy_core::effects::Effects;
use kimmy_core::merge_state::Path;
use kimmy_core::{DocId, Error as CoreError, MergePolicy};

use crate::error::StorageError;
use crate::state_memory::{Before, at_most, before_a_large_write, takes};
use crate::{Candidates, CollectionMeta, DurabilityClass, Engine, ModifySpec};

const ID: DocId = DocId::Int64(1);

fn open(dir: &tempfile::TempDir) -> (Engine, CollectionMeta) {
    let e = Engine::open(&dir.path().join("kimmy.redb")).unwrap();
    let c = e.create_collection_with_policy("shop", "c", MergePolicy::Field, None).unwrap();
    (e, c)
}

fn numbers(n: usize) -> Document {
    let mut d = doc! { "_id": 1i64 };
    d.extend((0..n).map(|i| (format!("f{i}"), Bson::Int32(1))));
    d
}

/// An update that sets or unsets one field, or without one the removal of the document.
enum One {
    Set(&'static str),
    Unset(&'static str),
    Remove,
}

impl ModifySpec for One {
    fn matches(&self, _: &Document) -> kimmy_core::Result<bool> {
        Ok(true)
    }
    fn compare(&self, _: &Document, _: &Document) -> std::cmp::Ordering {
        std::cmp::Ordering::Equal
    }
    fn apply(&self, doc: &Document) -> std::result::Result<Option<Document>, String> {
        let mut next = doc.clone();
        match self {
            Self::Set(name) => drop(next.insert(*name, "set")),
            Self::Unset(name) => drop(next.remove(name)),
            Self::Remove => return Ok(None),
        }
        Ok(Some(next))
    }
    fn changes_a_copy(&self) -> bool {
        !matches!(self, Self::Remove)
    }
    fn effects(&self, _: &Document, _: &Document) -> Option<std::result::Result<Effects, String>> {
        let mut effects = Effects::new();
        match self {
            Self::Set(name) => {
                effects.set(
                    Path::flat(name).unwrap(),
                    kimmy_core::merge_state::Value::String("set".into()),
                );
            }
            Self::Unset(name) => {
                effects.unset(Path::flat(name).unwrap());
            }
            Self::Remove => return None,
        }
        Some(Ok(effects))
    }
    fn upsert(&self) -> Option<std::result::Result<Document, String>> {
        None
    }
}

fn update(e: &Engine, c: &CollectionMeta, one: &One) -> crate::Result<crate::ModifyManyOutcome> {
    e.modify_where(c, &Candidates::Scan, one, None)
}

#[track_caller]
fn assert_refused<T: std::fmt::Debug>(result: crate::Result<T>, share: usize) -> usize {
    match result {
        Err(StorageError::Core(CoreError::MergeStateMemory { memory, max })) if max == share => {
            memory
        }
        other => panic!("not refused for its memory: {other:?}"),
    }
}

/// What a write of the stored document takes, as it is counted.
fn counted(e: &Engine, c: &CollectionMeta) -> usize {
    e.set_merge_state_memory(1);
    let counted = assert_refused(update(e, c, &One::Unset("f1")), 1);
    e.set_merge_state_memory(usize::MAX);
    counted
}

/// A document that takes more than its share, as the join of two members' writes can leave one: it takes no field more,
/// and every write that adds none up to twice the share. Beyond that it can be deleted.
#[test]
fn a_document_over_its_share_takes_no_field_more_and_can_be_made_smaller_and_deleted() {
    let dir = tempfile::tempdir().unwrap();
    let (e, c) = open(&dir);
    e.insert(&c, numbers(500)).unwrap();
    let share = counted(&e, &c) * 2 / 3;
    e.set_merge_state_memory(share);
    let vector = e.version_vector().unwrap();
    let more = assert_refused(update(&e, &c, &One::Set("more")), share);
    assert!(share < more && more <= 2 * share, "premise: {more} over {share}");
    assert_refused(e.replace(&c, &ID, numbers(501), false), share);
    // As many fields, one of them another.
    let mut other = numbers(500);
    other.remove("f7");
    other.insert("other", 1);
    assert_refused(e.replace(&c, &ID, other, false), share);
    assert_eq!(e.version_vector().unwrap(), vector, "a refused write mints no stamp");

    assert_eq!(update(&e, &c, &One::Set("f1")).unwrap().modified, 1);
    assert_eq!(update(&e, &c, &One::Unset("f1")).unwrap().modified, 1);
    let mut smaller = numbers(10);
    assert_refused(e.replace(&c, &ID, smaller.clone(), false), share);
    smaller.remove("f1");
    assert!(e.replace(&c, &ID, smaller.clone(), false).unwrap().modified);
    assert_eq!(e.get(&c, &ID).unwrap(), Some(smaller));

    for by_filter in [true, false] {
        e.set_merge_state_memory(usize::MAX);
        e.replace(&c, &ID, numbers(500), true).unwrap();
        let share = counted(&e, &c) / 3;
        e.set_merge_state_memory(share);
        assert!(assert_refused(update(&e, &c, &One::Unset("f1")), share) > 2 * share);
        assert_refused(e.replace(&c, &ID, numbers(10), false), share);
        if by_filter {
            assert_eq!(update(&e, &c, &One::Remove).unwrap().modified, 1);
        } else {
            assert!(e.delete(&c, &ID).unwrap());
        }
        assert_eq!(e.get(&c, &ID).unwrap(), None);
        // And over its tombstone an insert is held to what it brings.
        assert_refused(e.insert(&c, numbers(500)), share);
        e.insert(&c, numbers(10)).unwrap();
        e.delete(&c, &ID).unwrap();
    }
}

/// An array over its share grows no more, and can be changed and made shorter.
#[test]
fn an_array_over_its_share_takes_no_element_more() {
    let list = |f1: i32, elements: usize| {
        doc! { "_id": 1i64, "f1": f1, "list": vec![doc! { "x": 1 }; elements] }
    };
    let dir = tempfile::tempdir().unwrap();
    let (e, c) = open(&dir);
    e.insert(&c, list(1, 2_000)).unwrap();
    let share = counted(&e, &c) * 2 / 3;
    e.set_merge_state_memory(share);
    assert_refused(e.replace(&c, &ID, list(1, 2_001), false), share);
    for smaller in [list(2, 2_000), list(2, 1_999), list(3, 10)] {
        assert!(e.replace(&c, &ID, smaller, false).unwrap().modified);
    }
}

/// An update in a `document` collection has the document in memory twice. The two may take two and a half
/// times the share, and twice if the update adds a field or an element. A replace, a delete and what a peer sends are held to nothing.
#[test]
fn an_update_of_a_document_collection_is_held_to_what_two_copies_take() {
    let list =
        |elements: usize| doc! { "_id": 1i64, "f1": 1, "list": vec![doc! { "x": 1 }; elements] };
    let dir = tempfile::tempdir().unwrap();
    let e = Engine::open(&dir.path().join("kimmy.redb")).unwrap();
    let c = e.create_collection_with_policy("shop", "d", MergePolicy::Document, None).unwrap();
    let refused = |result: crate::Result<_>, bound: usize| match result {
        Err(StorageError::Core(CoreError::UpdateMemory { memory, max })) => {
            assert_eq!(max, bound);
            memory
        }
        other => panic!("not refused for its memory: {other:?}"),
    };
    e.set_merge_state_memory(1);
    e.insert(&c, list(2_000)).unwrap();
    let takes = refused(update(&e, &c, &One::Set("f1")), 2);
    assert!(takes > 2 * 2_000 * (2 * 300 + 400), "both copies count: {takes}");

    let share = takes * 4 / 9;
    e.set_merge_state_memory(share);
    let vector = e.version_vector().unwrap();
    assert!(refused(update(&e, &c, &One::Set("more")), share * 2) > takes);
    assert_eq!(e.version_vector().unwrap(), vector, "a refused update mints no stamp");
    assert_eq!(update(&e, &c, &One::Set("f1")).unwrap().modified, 1);
    assert_eq!(update(&e, &c, &One::Unset("f1")).unwrap().modified, 1);
    e.set_merge_state_memory(takes);
    assert_eq!(update(&e, &c, &One::Set("more")).unwrap().modified, 1);

    let there = tempfile::tempdir().unwrap();
    let peer = Engine::open(&there.path().join("kimmy.redb")).unwrap();
    peer.set_merge_state_memory(1);
    let entries = e.entries_for_peer(kimmy_core::Hlc::ZERO, 100, crate::WalkScope::Request);
    peer.apply_batch(&entries.unwrap().entries).unwrap();
    assert_eq!(peer.get(&c, &ID).unwrap(), e.get(&c, &ID).unwrap());

    e.set_merge_state_memory(takes / 3);
    refused(update(&e, &c, &One::Unset("more")), takes / 3 * 5 / 2);
    assert!(e.replace(&c, &ID, list(2_001), false).unwrap().modified);
    assert_eq!(update(&e, &c, &One::Remove).unwrap().modified, 1);
    assert_eq!(e.get(&c, &ID).unwrap(), None);
}

/// A document that is new to the member, alone and in a bulk, in both classes of durability.
#[test]
fn a_new_document_is_held_to_its_share() {
    const SHARE: usize = 100_000;
    for class in [DurabilityClass::Durable, DurabilityClass::Coalesced] {
        let dir = tempfile::tempdir().unwrap();
        let (e, c) = open(&dir);
        e.set_durability(class, std::time::Duration::ZERO);
        e.set_merge_state_memory(SHARE);
        let vector = e.version_vector().unwrap();
        assert_refused(e.insert(&c, numbers(500)), SHARE);
        let bulk = e.insert_many(&c, vec![doc! { "_id": 2i64 }, numbers(500)]).unwrap_err();
        assert_eq!(bulk.index, Some(1));
        assert_refused(Err::<(), _>(bulk.source), SHARE);
        assert_eq!(
            e.version_vector().unwrap(),
            vector,
            "{class:?}: a refused write mints no stamp"
        );
        e.insert(&c, numbers(10)).unwrap();
        assert_eq!(e.get(&c, &DocId::Int64(2)).unwrap(), None, "{class:?}");
    }
}

/// What a peer sends is taken whatever it takes.
#[test]
fn what_a_peer_sends_is_not_held_to_a_share() {
    let (da, db) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let (a, c) = open(&da);
    let b = Engine::open(&db.path().join("kimmy.redb")).unwrap();
    b.set_merge_state_memory(1);
    a.insert(&c, numbers(500)).unwrap();
    update(&a, &c, &One::Set("f1")).unwrap();
    update(&a, &c, &One::Set("more")).unwrap();
    let entries = a.entries_for_peer(kimmy_core::Hlc::ZERO, 100, crate::WalkScope::Request);
    b.apply_batch(&entries.unwrap().entries).unwrap();
    assert_eq!(b.get(&c, &ID).unwrap(), a.get(&c, &ID).unwrap());
    assert!(b.get(&c, &ID).unwrap().unwrap().contains_key("more"));
    assert!(b.delete(&c, &ID).unwrap());
}

/// The quick look passes nothing that the count would refuse. And a write over a document that is there is within twice
/// what a write that brings it is counted for, so nothing is let in that cannot be changed after.
#[test]
fn the_quick_look_is_never_under_the_count_and_what_is_let_in_can_be_written() {
    let deep = |levels: usize, value: Bson| {
        (0..levels).fold(value, |inner, _| Bson::Document(doc! { "": inner }))
    };
    let short = |n: usize| -> Document {
        (0..n).map(|i| (char::from(b'0' + (i % 75) as u8).to_string(), Bson::Null)).collect()
    };
    let nulls = Bson::Array(vec![Bson::Null; 5_000]);
    let shapes = [
        doc! {},
        short(75),
        doc! { "a": deep(97, Bson::Document(short(75))) },
        doc! { "a": deep(97, nulls.clone()) },
        doc! { "a": nulls },
        doc! { "a": vec![Bson::Document(short(75)); 50] },
        doc! { "a": vec![vec![1]; 2_000] },
        doc! { "a": vec![deep(20, Bson::Array(vec![Bson::Null])); 100] },
        doc! { "a": "x".repeat(1_000_000) },
        doc! { "n".repeat(100_000): short(75) },
        numbers(3_000),
    ];
    let dir = tempfile::tempdir().unwrap();
    let (e, c) = open(&dir);
    for (n, shape) in shapes.into_iter().enumerate() {
        let id = n as i64;
        let mut document = shape;
        document.insert("_id", id);
        let body = bson::serialize_to_vec(&document).unwrap().len();
        let (fresh, grows) = takes(Before::NONE, &document, body).unwrap();
        assert!(grows && fresh <= at_most(Before::NONE, body), "{n}: {fresh}");
        e.insert(&c, document.clone()).unwrap();
        // Written again by a second write, so that each field has a stamp and a place of its own.
        document.insert("more", 1);
        e.replace(&c, &DocId::Int64(id), document.clone(), false).unwrap();
        let entries = e.read_oplog_from(kimmy_core::Hlc::ZERO, 100, crate::WalkScope::Request);
        let last = entries.unwrap().pop().unwrap();
        assert_eq!(last.doc_id, Some(DocId::Int64(id)));
        let state = last.meta.unwrap();
        let body = bson::serialize_to_vec(&document).unwrap().len();
        let before = Before { state: &state, document: Some(&document), body };
        let (again, grows) = takes(before, &document, body).unwrap();
        assert!(!grows && again <= at_most(before, body), "{n}: {again}");
        let (brought, _) = takes(Before::NONE, &document, body).unwrap();
        assert!(again <= 2 * brought, "{n}: {again} over what was {brought}");
        let over = Before { state: &state, ..Before::NONE };
        let (memory, _) = takes(over, &document, body).unwrap();
        assert!(memory <= at_most(over, body), "{n}: {memory}");
    }
}

/// Who reads a wide state without the writer waits for its turn, and a read of an ordinary one does not.
#[test]
fn a_wide_state_is_read_by_one_at_a_time() {
    let dir = tempfile::tempdir().unwrap();
    let (e, c) = open(&dir);
    let read = |id: i64| e.read_sources_meta(&c, &[DocId::Int64(id)], &[]).unwrap()[0].is_some();
    for (id, fields) in [(1, 5_000), (2, 5)] {
        let mut document = numbers(fields);
        document.insert("_id", id);
        e.insert(&c, document.clone()).unwrap();
        document.insert("more", 1);
        e.replace(&c, &DocId::Int64(id), document, false).unwrap();
    }
    let turn = e.wide_state_turn.lock();
    assert!(read(2));
    std::thread::scope(|scope| {
        let wide = scope.spawn(|| read(1));
        std::thread::sleep(std::time::Duration::from_millis(200));
        assert!(!wide.is_finished(), "it waits for its turn");
        drop(turn);
        assert!(wide.join().unwrap());
    });
}

/// What the last large write freed is given back before the next one, and an ordinary write asks for nothing.
#[test]
fn freed_memory_is_given_back_before_a_large_write_only() {
    thread_local!(static GIVEN: std::cell::Cell<usize> = const { std::cell::Cell::new(0) });
    before_a_large_write(|| GIVEN.set(GIVEN.get() + 1));
    let dir = tempfile::tempdir().unwrap();
    let (e, c) = open(&dir);
    e.set_merge_state_memory(80 << 20);
    let given = |fields: usize| {
        let id = fields as i64;
        let mut document = numbers(fields);
        document.insert("_id", id);
        e.insert(&c, document.clone()).unwrap();
        document.insert("more", 1);
        let before = GIVEN.get();
        e.replace(&c, &DocId::Int64(id), document, false).unwrap();
        GIVEN.get() - before
    };
    assert_eq!(given(20), 0);
    assert_eq!(given(2_000), 0, "counted, and small");
    assert_eq!(given(8_000), 1);

    let d = e.create_collection_with_policy("shop", "d", MergePolicy::Document, None).unwrap();
    for (elements, times) in [(20, 0), (20_000, 1)] {
        e.replace(&d, &ID, doc! { "_id": 1i64, "l": vec![doc! {}; elements] }, true).unwrap();
        let before = GIVEN.get();
        assert_eq!(update(&e, &d, &One::Set("more")).unwrap().modified, 1);
        assert_eq!(GIVEN.get() - before, times, "{elements} elements");
    }

    // One that has room for it gives back what it freed itself as well, once it has let the writer go.
    let _rooms = Rooms::of(&e);
    let before = GIVEN.get();
    assert_eq!(update(&e, &d, &One::Set("again")).unwrap().modified, 1);
    assert_eq!(GIVEN.get() - before, 2);
}

/// The room that the large writes of a store have, and what was asked of it.
#[derive(Default)]
struct Rooms {
    used: AtomicUsize,
    asked: AtomicUsize,
    none: AtomicBool,
}

struct Taken(usize, Arc<Rooms>);

impl Drop for Taken {
    fn drop(&mut self) {
        self.1.used.fetch_sub(self.0, SeqCst);
    }
}

impl Rooms {
    fn of(e: &Engine) -> Arc<Self> {
        let rooms = Arc::<Self>::default();
        let of = Arc::clone(&rooms);
        e.set_room_of_large_writes(move |bytes| {
            of.asked.fetch_add(1, SeqCst);
            assert_eq!(of.used.fetch_add(bytes, SeqCst), 0, "one document at a time");
            let room = Taken(bytes, Arc::clone(&of));
            if of.none.load(SeqCst) { Err(CoreError::DeadlineExceeded) } else { Ok(Box::new(room)) }
        });
        rooms
    }
}

/// [`One`], which looks whether there is room when it makes its result.
struct Looks<'a>(One, &'a Rooms, AtomicBool);

impl ModifySpec for Looks<'_> {
    fn matches(&self, doc: &Document) -> kimmy_core::Result<bool> {
        self.0.matches(doc)
    }
    fn compare(&self, a: &Document, b: &Document) -> std::cmp::Ordering {
        self.0.compare(a, b)
    }
    fn apply(&self, doc: &Document) -> std::result::Result<Option<Document>, String> {
        self.2.store(self.1.used.load(SeqCst) > 0, SeqCst);
        self.0.apply(doc)
    }
    fn changes_a_copy(&self) -> bool {
        self.0.changes_a_copy()
    }
    fn effects(
        &self,
        doc: &Document,
        next: &Document,
    ) -> Option<std::result::Result<Effects, String>> {
        self.0.effects(doc, next)
    }
    fn upsert(&self) -> Option<std::result::Result<Document, String>> {
        None
    }
}

/// A write that is no small one takes its room before it builds what the room is for, has it for as long as it has the
/// writer, and gives it back however it ends. Where there is none, the write is refused and has changed nothing.
#[test]
fn a_large_write_has_room_for_as_long_as_it_has_the_writer() {
    type Write = fn(&Engine, &CollectionMeta, usize) -> crate::Result<()>;
    let update_one: Write = |e, c, _| update(e, c, &One::Set("more")).map(drop);
    let replace: Write = |e, c, n| {
        let mut next = numbers(n);
        next.insert("more", 1);
        e.replace(c, &ID, next, false).map(drop)
    };
    let insert: Write = |e, c, n| e.insert(c, numbers(n)).map(drop);
    let bulk: Write =
        |e, c, n| e.insert_many(c, vec![numbers(n)]).map(drop).map_err(|bulk| bulk.source);
    let (field, document) = (MergePolicy::Field, MergePolicy::Document);
    let writes = [
        ("an update by field", field, true, update_one),
        ("a replace by field", field, true, replace),
        ("an update of a document", document, true, update_one),
        ("an insert over a tombstone", field, false, insert),
        ("inserts over a tombstone", field, false, bulk),
    ];
    for (name, policy, stands, write) in writes {
        for (n, large) in [(10, false), (12_000, true)] {
            let dir = tempfile::tempdir().unwrap();
            let e = Engine::open(&dir.path().join("kimmy.redb")).unwrap();
            e.set_merge_state_memory(80 << 20);
            let c = e.create_collection_with_policy("shop", "c", policy, None).unwrap();
            let rooms = Rooms::of(&e);
            let mut document = numbers(n);
            if policy == MergePolicy::Document {
                document.insert("l", vec![doc! {}; 2 * n]);
            }
            e.insert(&c, document.clone()).unwrap();
            if !stands {
                assert!(e.delete(&c, &ID).unwrap());
            }
            assert_eq!(rooms.asked.load(SeqCst), 0, "{name}: nothing is built for an insert");
            let vector = e.version_vector().unwrap();
            rooms.none.store(true, SeqCst);
            let done = write(&e, &c, n);
            assert_eq!(rooms.used.load(SeqCst), 0, "{name}");
            if !large {
                done.unwrap();
                assert_eq!(rooms.asked.load(SeqCst), 0, "{name}: an ordinary one asks for nothing");
                continue;
            }
            assert!(
                matches!(done, Err(StorageError::Core(CoreError::DeadlineExceeded))),
                "{name}: {done:?}"
            );
            assert_eq!(
                e.version_vector().unwrap(),
                vector,
                "{name}: a refused write mints no stamp"
            );
            rooms.none.store(false, SeqCst);
            write(&e, &c, n).unwrap();
            assert_eq!(rooms.used.load(SeqCst), 0, "{name}: it has let the writer go");
            if stands {
                let looks = Looks(One::Set("again"), &rooms, AtomicBool::new(false));
                assert_eq!(
                    e.modify_where(&c, &Candidates::Scan, &looks, None).unwrap().modified,
                    1
                );
                // The merge state is built behind the update, and the copy of a document in it.
                assert_eq!(looks.2.load(SeqCst), policy == MergePolicy::Document, "{name}");
                assert_eq!(rooms.used.load(SeqCst), 0, "{name}");
            }
            if policy == MergePolicy::Document {
                // Two in one commit have the room of one, first as they were and then as they are left.
                document.insert("_id", 2i64);
                e.insert(&c, document).unwrap();
                rooms.asked.store(0, SeqCst);
                let done = update(&e, &c, &One::Set("both")).unwrap();
                assert_eq!((done.modified, rooms.asked.load(SeqCst)), (2, 4));
                assert_eq!(rooms.used.load(SeqCst), 0, "{name}");
            }
        }
    }
}

/// Who has not got the writer yet learns from the stored bytes what the update will ask room for when it has.
#[test]
fn what_an_update_takes_is_known_before_it_has_the_writer() {
    let key = |id: &DocId| Candidates::Keys(vec![crate::docs::doc_key(id).unwrap()]);
    for policy in [MergePolicy::Field, MergePolicy::Document] {
        let dir = tempfile::tempdir().unwrap();
        let e = Engine::open(&dir.path().join("kimmy.redb")).unwrap();
        let c = e.create_collection_with_policy("shop", "c", policy, None).unwrap();
        let mut large = numbers(12_000);
        large.insert("in", doc! { "a": { "b": 1 }, "l": vec![doc! { "x": [1, 2] }; 20_000] });
        e.insert(&c, large).unwrap();
        let mut small = numbers(10);
        small.insert("_id", 2i64);
        e.insert(&c, small).unwrap();
        let known = |id: i64| e.memory_of_an_update(&c, &key(&DocId::Int64(id))).unwrap();
        assert_eq!(known(1), 0, "{policy:?}: a write that may take any asks for nothing");

        e.set_merge_state_memory(80 << 20);
        let asked = Arc::new(parking_lot::Mutex::new(Vec::new()));
        let of = Arc::clone(&asked);
        e.set_room_of_large_writes(move |bytes| {
            of.lock().push(bytes);
            Ok(Box::new(()))
        });
        // Over the state of the insert, which is not stored, and then over one that is.
        for set in [One::Set("f1"), One::Set("f2")] {
            let known = known(1);
            asked.lock().clear();
            assert_eq!(e.modify_where(&c, &key(&ID), &set, None).unwrap().modified, 1);
            let asked = asked.lock()[0];
            assert!(known.abs_diff(asked) <= asked / 50, "{policy:?}: {known}, asked {asked}");
        }
        assert_eq!((known(2), known(3)), (0, 0), "{policy:?}: a small one, and none");
        assert_eq!(e.memory_of_an_update(&c, &Candidates::Scan).unwrap(), 0);
        assert!(e.delete(&c, &ID).unwrap());
        assert_eq!(known(1), 0, "{policy:?}: deleted");
    }
}
