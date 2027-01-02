//! What is not the merge and reads a delete, where that is an expiry (ADR-335): the vectors of the document, retention, the
//! marks of held entries, a rewind, a resumed stream, a webhook and the report of a late write. Each goes by the version the
//! expiry ended and not by the time it was made.

use bson::doc;
use kimmy_core::{MergePolicy, OpKind, OplogEntry, Stamp, VectorRecord};
use redb::{ReadableDatabase, ReadableTableMetadata};

use crate::expiry_form_tests::{Set, as_expiry, engine};
use crate::vector_lives_tests::{
    Member, a_set_that_names, config, everything, later, member, one, orders, own, set_aside,
    shadow, takes, texts,
};
use crate::{Candidates, CollectionMeta, Engine, tables};

const POLICIES: [MergePolicy; 2] = [MergePolicy::Document, MergePolicy::Field];

/// What the members of a cluster wrote of one document, and the vectors made of each version.
struct World {
    /// The collection, with vectors that clients bring.
    setup: Vec<OplogEntry>,
    first: OplogEntry,
    /// Written by another member, which had seen the first; the expiry had not.
    unseen: OplogEntry,
    /// Written after that by the member that made the expiry, which had not heard of it.
    seen: OplogEntry,
    expiry: OplogEntry,
    /// The sets made of the first version, of the unseen one, and of the one seen last.
    sets: [Vec<OplogEntry>; 3],
}

fn world(policy: MergePolicy) -> World {
    let (a, b) = (member(), member());
    a.engine.create_collection_with_policy("shop", "orders", policy, None).unwrap();
    a.engine.configure_vectors("shop", "orders", config()).unwrap();
    let setup = everything(&a.engine);
    let read = |m: &Member| {
        let read = m.engine.read_source(&orders(&m.engine), &one(), &[]).unwrap().unwrap();
        a_set_that_names(m, read.lives, read.stamp)
    };
    later();
    a.engine.insert(&orders(&a.engine), doc! { "_id": 1i64, "text": "v1" }).unwrap();
    let of_first = read(&a);
    takes(&b, &everything(&a.engine));
    let write = |m: &Member, text: &str| {
        later();
        let doc = doc! { "_id": 1i64, "text": text };
        m.engine.replace(&orders(&m.engine), &one(), doc, false).unwrap();
        read(m)
    };
    let of_unseen = write(&b, "unseen");
    let of_seen = match policy {
        MergePolicy::Document => write(&a, "seen"),
        // Another field: of two writes to one field the older is beaten, whoever has seen it.
        MergePolicy::Field => {
            later();
            let at = Candidates::Scan;
            a.engine.modify_where(&orders(&a.engine), &at, &Set("seen", 1), None).unwrap();
            read(&a)
        }
    };
    later();
    a.engine.delete(&orders(&a.engine), &one()).unwrap();
    let last = |m: &Member, kind| own(m, kind).pop().unwrap();
    let seen = last(&a, OpKind::Replace);
    World {
        setup,
        first: last(&a, OpKind::Insert),
        unseen: last(&b, OpKind::Replace),
        expiry: as_expiry(&last(&a, OpKind::Delete), seen.stamp),
        seen,
        sets: [of_first, of_unseen, of_seen],
    }
}

fn with(w: &World, entries: &[&OplogEntry]) -> Member {
    let x = member();
    takes(&x, &w.setup);
    for entry in entries {
        takes(&x, std::slice::from_ref(entry));
    }
    x
}

/// What the embedding worker does when it reads the entry of a delete.
fn clean_up(x: &Member, delete: Stamp) {
    let (parent, shadow) = (orders(&x.engine), shadow(&x.engine));
    x.engine.delete_vectors_of_a_gone_document(&parent, &shadow, &one()).unwrap();
    x.engine.delete_vectors_a_delete_ends(&parent, &shadow, &one(), delete).unwrap();
}

const SET: [&str; 2] = ["zero", "one"];

/// How many rows of the document's vectors `x` holds, with the marker of a cleanup.
fn markers(x: &Member) -> usize {
    everything(&x.engine)
        .iter()
        .filter(|e| e.collection == shadow(&x.engine).id && e.stamp.node == x.engine.node_id())
        .filter_map(|e| bson::deserialize_from_slice::<VectorRecord>(e.body.as_deref()?).ok())
        .filter(|record| record.marker)
        .count()
}

/// The vectors of the version that an expiry ended go with it, and those of a late set of that version do not come back.
#[test]
fn the_vectors_of_an_expired_version_go() {
    for policy in POLICIES {
        let w = world(policy);
        let x = with(&w, &[&w.first, &w.seen]);
        takes(&x, &w.sets[2]);
        assert_eq!(texts(&x.engine), SET, "premise");
        takes(&x, std::slice::from_ref(&w.expiry));
        if policy == MergePolicy::Field {
            assert!(texts(&x.engine).is_empty(), "in the transaction that takes the expiry");
        }
        clean_up(&x, w.expiry.stamp);
        assert!(texts(&x.engine).is_empty(), "{policy:?}");
        // a marker names lives, and a newer version would bring this one back
        assert_eq!(markers(&x), usize::from(policy == MergePolicy::Document), "{policy:?}");
        // made again by a member that has not heard of the expiry
        later();
        let seen = a_set_that_names(&x, lives(&w.sets[2]), w.seen.stamp);
        for late in [&w.sets[0], &w.sets[2], &seen] {
            takes(&x, late);
            assert!(texts(&x.engine).is_empty() && set_aside(&x) == 0, "{policy:?}");
        }
    }
}

fn lives(set: &[OplogEntry]) -> Vec<Stamp> {
    bson::deserialize_from_slice::<VectorRecord>(set[0].body.as_deref().unwrap())
        .unwrap()
        .source_lives
}

/// A version that the expiry had not seen keeps its vectors, whatever comes first. Under `field` it does so though it is
/// older than the newest version that the expiry had seen: the document stands by it.
#[test]
fn the_vectors_of_a_version_an_expiry_had_not_seen_stay() {
    let w = world(MergePolicy::Field);
    assert!(w.unseen.stamp < w.seen.stamp, "premise");
    let set = |x: &Member| takes(x, &w.sets[1]);
    let entry = |x: &Member, e: &OplogEntry| takes(x, std::slice::from_ref(e));
    // the set after the document has come back, and before it
    let x = with(&w, &[&w.first, &w.seen]);
    takes(&x, &w.sets[2]);
    entry(&x, &w.expiry);
    clean_up(&x, w.expiry.stamp);
    entry(&x, &w.unseen);
    set(&x);
    assert_eq!(texts(&x.engine), SET);
    clean_up(&x, w.expiry.stamp);
    assert_eq!(texts(&x.engine), SET, "a cleanup that comes late takes nothing");

    let x = with(&w, &[&w.first, &w.seen, &w.expiry]);
    set(&x);
    assert_eq!((texts(&x.engine).len(), set_aside(&x)), (0, 2), "not heard of its version yet");
    entry(&x, &w.unseen);
    assert_eq!((texts(&x.engine).len(), set_aside(&x)), (2, 0));
    // where the version was before the expiry came
    let x = with(&w, &[&w.first, &w.unseen]);
    set(&x);
    entry(&x, &w.seen);
    entry(&x, &w.expiry);
    clean_up(&x, w.expiry.stamp);
    assert_eq!(texts(&x.engine), SET);
    // and what a client brings for the document as it stands
    let read = x.engine.read_source(&orders(&x.engine), &one(), &[]).unwrap().unwrap();
    assert!(read.document.is_some());
    let mut record: VectorRecord =
        bson::deserialize_from_slice(w.sets[1][0].body.as_deref().unwrap()).unwrap();
    record.text = "by a client".into();
    (record.source_hlc, record.source_node, record.source_epoch) =
        (read.stamp.hlc, read.stamp.node, read.stamp.epoch);
    record.source_lives = read.lives;
    record.set = x.engine.new_vector_set();
    let (parent, shadow) = (orders(&x.engine), shadow(&x.engine));
    x.engine.put_vectors_of_a_client(&parent, &shadow, &one(), &[record]).unwrap();
    clean_up(&x, w.expiry.stamp);
    assert_eq!(texts(&x.engine), ["by a client"]);
}

/// Under `document` the newer version stands above the expiry, and its vectors above the marker of the cleanup.
#[test]
fn the_vectors_of_a_newer_version_stand_above_the_marker_of_an_expiry() {
    // the expiry saw the first version, and not the one written after it
    let w = world(MergePolicy::Document);
    let mut expiry = w.expiry.clone();
    expiry.meta = Some(kimmy_core::Place::meta(expiry.stamp, w.first.stamp));
    let gone = with(&w, &[&w.first]);
    takes(&gone, &w.sets[0]);
    takes(&gone, std::slice::from_ref(&expiry));
    clean_up(&gone, expiry.stamp);
    assert_eq!((texts(&gone.engine).len(), markers(&gone)), (0, 1));
    let marker: Vec<OplogEntry> = everything(&gone.engine)
        .into_iter()
        .filter(|e| {
            e.collection == shadow(&gone.engine).id && e.stamp.node == gone.engine.node_id()
        })
        .collect();
    // a member with the newer version
    let x = with(&w, &[&w.first, &w.seen]);
    takes(&x, &w.sets[2]);
    takes(&x, &marker);
    takes(&x, std::slice::from_ref(&expiry));
    clean_up(&x, expiry.stamp);
    assert_eq!(texts(&x.engine), SET);
    // and one that hears of it after the cleanup
    takes(&gone, std::slice::from_ref(&w.seen));
    takes(&gone, &w.sets[2]);
    assert_eq!(texts(&gone.engine), SET);
    // the entry of the expiry is collected: what it ended is not known, and nothing that stands goes
    let txn = x.engine.begin_write(crate::engine::WriterHolder::Replication).unwrap();
    txn.open_table(tables::OPLOG)
        .unwrap()
        .remove(crate::codec::oplog_key(&expiry.stamp).as_slice())
        .unwrap();
    txn.commit().unwrap();
    clean_up(&x, expiry.stamp);
    assert_eq!(texts(&x.engine), SET);
}

/// A document of the collection `orders` of a store, by entries.
struct Store {
    engine: Engine,
    coll: CollectionMeta,
    _dir: tempfile::TempDir,
}

fn store(w: &World, entries: &[&OplogEntry]) -> Store {
    let (engine, _dir) = engine();
    engine.apply_batch(&w.setup).unwrap();
    for entry in entries {
        engine.apply_batch(std::slice::from_ref(entry)).unwrap();
    }
    let coll = orders(&engine);
    Store { engine, coll, _dir }
}

fn text(s: &Store) -> Option<String> {
    let doc = s.engine.get(&s.coll, &one()).unwrap()?;
    Some(doc.get_str("text").unwrap().to_string())
}

/// What an expiry carries in a `document` collection is no state of a document: retention notes no write of it as missing, and
/// its version is a stamp.
#[test]
fn what_an_expiry_carries_is_no_state_of_a_document() {
    for (policy, missing) in [(MergePolicy::Document, 0), (MergePolicy::Field, 1)] {
        let w = world(policy);
        let s = store(&w, &[&w.first, &w.seen, &w.expiry]);
        later();
        s.engine.insert(&s.coll, doc! { "_id": 1i64, "text": "again" }).unwrap();
        let now = crate::physical_now_ms() + 1_000_000_000;
        s.engine.collect_garbage_at(now, crate::RetentionPolicy::new(1_000, u64::MAX)).unwrap();
        assert!(s.engine.oplog_entry(&w.expiry.stamp).unwrap().is_none(), "premise: collected");
        let txn = s.engine.db().begin_read().unwrap();
        let rows = txn.open_table(tables::MISSING_THROUGH).unwrap().len().unwrap();
        assert_eq!(rows, missing, "{policy:?}");
        let is_a_stamp = matches!(
            crate::docs::version_of_entry(&w.expiry),
            kimmy_core::DocVersion::Stamp(at) if at == w.expiry.stamp
        );
        assert_eq!(is_a_stamp, policy == MergePolicy::Document);
    }
}

/// The mark of a held entry goes when the entry is beaten, and an expiry that had not seen it does not beat it.
#[test]
fn a_held_write_is_asked_for_though_a_later_expiry_stands() {
    let w = world(MergePolicy::Document);
    let mut expiry = w.expiry.clone();
    for (saw, dropped) in [(w.first.stamp, 0), (w.seen.stamp, 1)] {
        expiry.meta = Some(kimmy_core::Place::meta(expiry.stamp, saw));
        let s = store(&w, &[&w.first, &expiry]);
        let key = crate::codec::oplog_key(&w.seen.stamp);
        let txn = s.engine.begin_write(crate::engine::WriterHolder::Replication).unwrap();
        txn.open_table(tables::OPLOG)
            .unwrap()
            .insert(key.as_slice(), crate::codec::encode_oplog_entry(&w.seen).as_slice())
            .unwrap();
        txn.open_table(tables::OPLOG_HELD).unwrap().insert(key.as_slice(), ()).unwrap();
        assert_eq!(crate::engine::drop_superseded_covered_marks(&txn).unwrap(), dropped);
        txn.commit().unwrap();
    }
}

/// A rewind puts back the version that stood at that time, which an expiry that is later and had not seen it did not end; and
/// where the expiry stood its tombstone comes back with the version it names.
#[test]
fn a_rewind_goes_by_what_an_expiry_ended() {
    let w = world(MergePolicy::Document);
    let mut expiry = w.expiry.clone();
    expiry.meta = Some(kimmy_core::Place::meta(expiry.stamp, w.first.stamp));
    for (seen, stands) in [(true, Some("seen")), (false, None)] {
        let mut entries = vec![&w.first, &expiry];
        entries.extend(seen.then_some(&w.seen));
        let s = store(&w, &entries);
        assert_eq!(text(&s).as_deref(), stands, "premise");
        let until = expiry.stamp.hlc;
        later();
        let doc = doc! { "_id": 1i64, "text": "later" };
        s.engine.replace(&s.coll, &one(), doc, true).unwrap();
        assert_eq!(text(&s).as_deref(), Some("later"), "premise");
        s.engine.rewind_to(until).unwrap();
        assert_eq!(text(&s).as_deref(), stands);
        if !seen {
            s.engine.apply_batch(std::slice::from_ref(&w.seen)).unwrap();
            assert_eq!(text(&s).as_deref(), Some("seen"), "the tombstone names what it ended");
        }
    }
}

/// A stream that is resumed below the expiry is told of it only where no document stands. Under `field` it is shown the document
/// that stands.
#[test]
fn a_resumed_stream_is_not_told_that_a_document_went_which_stands() {
    let mut w = world(MergePolicy::Document);
    w.expiry.meta = Some(kimmy_core::Place::meta(w.expiry.stamp, w.first.stamp));
    let shown = |s: &Store, entry: &OplogEntry, boundary: Option<u64>| {
        let entry = s.engine.oplog_entry(&entry.stamp).unwrap().unwrap();
        let shown = s.engine.shown_for_delivery(&entry, boundary).unwrap();
        (shown.passed_over, shown.shown.map(|shown| shown.operation))
    };
    // the expiry was applied, and the version it had not seen came after it
    let s = store(&w, &[&w.first, &w.expiry, &w.seen]);
    assert_eq!(text(&s).as_deref(), Some("seen"));
    for boundary in [Some(u64::MAX), None] {
        assert_eq!(shown(&s, &w.expiry, boundary), (true, None), "boundary={boundary:?}");
        assert_eq!(shown(&s, &w.seen, boundary), (false, Some("replace")), "boundary={boundary:?}");
    }
    let s = store(&w, &[&w.first, &w.expiry]);
    for boundary in [Some(u64::MAX), None] {
        assert_eq!(
            shown(&s, &w.expiry, boundary),
            (false, Some("delete")),
            "boundary={boundary:?}"
        );
    }
    // recreated after the expiry: with no boundary (live delivery), the genuine delete is still sent
    later();
    s.engine.insert(&s.coll, doc! { "_id": 1i64, "text": "again" }).unwrap();
    assert_eq!(shown(&s, &w.expiry, None), (false, Some("delete")));

    let w = world(MergePolicy::Field);
    let s = store(&w, &[&w.first, &w.seen, &w.unseen, &w.expiry]);
    assert!(text(&s).is_some(), "premise");
    assert_eq!(shown(&s, &w.expiry, Some(u64::MAX)), (false, Some("replace")));
}

/// Whether a webhook leaves the delete of an expiry out: where a life stands that had not seen it, and not where the document was
/// made again after it, since the delete was one then. A client's delete is always told.
#[test]
fn an_expiry_is_outlived_by_a_life_that_had_not_seen_it() {
    let w = world(MergePolicy::Field);
    let outlived = |s: &Store| s.engine.is_an_expiry_outlived(&w.expiry).unwrap();
    let mut s = store(&w, &[&w.first, &w.seen, &w.expiry]);
    assert!(!outlived(&s), "the document is gone");
    later();
    s.engine.insert(&s.coll, doc! { "_id": 1i64, "text": "again" }).unwrap();
    assert!(!outlived(&s), "it was gone, and is made again");
    s = store(&w, &[&w.first, &w.seen, &w.unseen, &w.expiry]);
    assert!(outlived(&s));
    assert!(!s.engine.is_an_expiry_outlived(&w.unseen).unwrap());
    let delete = s.engine.delete(&s.coll, &one()).unwrap();
    assert!(delete && !outlived(&s));

    // a client's delete that had not seen the write
    let mut delete = w.expiry.clone();
    delete.meta = Some({
        let mut state =
            kimmy_core::merge_state::MergeState::decode_compact(delete.meta.as_deref().unwrap())
                .unwrap();
        let at = delete.stamp.into();
        let saw: &mut kimmy_core::merge_state::Vv = state.deletes.get_mut(&at).unwrap();
        saw.insert(at.writer, at.hlc);
        state.encode_compact()
    });
    let s = store(&w, &[&w.first, &w.seen, &w.unseen, &delete]);
    assert!(!s.engine.is_an_expiry_outlived(&delete).unwrap());

    // the same for `document` policy
    let mut wd = world(MergePolicy::Document);
    wd.expiry.meta = Some(kimmy_core::Place::meta(wd.expiry.stamp, wd.first.stamp));
    let outlived_doc = |s: &Store| s.engine.is_an_expiry_outlived(&wd.expiry).unwrap();
    let s = store(&wd, &[&wd.first, &wd.expiry]);
    assert!(!outlived_doc(&s), "document is gone");
    later();
    s.engine.insert(&s.coll, doc! { "_id": 1i64, "text": "again" }).unwrap();
    assert!(!outlived_doc(&s), "recreated after the expiry");
    let s = store(&wd, &[&wd.first, &wd.expiry, &wd.seen]);
    assert!(outlived_doc(&s), "standing version outlived the expiry");
    let mut client_del = wd.expiry.clone();
    client_del.meta = None;
    assert!(!s.engine.is_an_expiry_outlived(&client_del).unwrap(), "client delete is always told");
}

/// A read of a document's cells leaves out what an expiry has put to sleep.
#[test]
fn a_vector_is_not_made_older_by_a_life_asleep() {
    let w = world(MergePolicy::Field);
    let s = store(&w, &[&w.first, &w.seen, &w.expiry]);
    later();
    s.engine.insert(&s.coll, doc! { "_id": 1i64, "text": "again" }).unwrap();
    let again = crate::out_loss_late_tests::of_kind(&s.engine, OpKind::Insert).pop().unwrap();
    let read = s.engine.read_source(&s.coll, &one(), &["text".into()]).unwrap().unwrap();
    assert_eq!((read.lives, read.oldest), (vec![again.stamp], Some(again.stamp.hlc)));
    let txn = s.engine.db().begin_read().unwrap();
    let docs = txn.open_table(tables::DOCS).unwrap();
    assert_eq!(docs.len().unwrap(), 1);
}
