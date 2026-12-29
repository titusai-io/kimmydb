//! Spent lives (ADR-321) in the store: what is read from the lives of a state reads the same where the state no longer
//! lists them, and members that drop them hold one state. Each case runs twice, with the lives kept and dropped.

use bson::doc;
use kimmy_core::{Hlc, MergePolicy, OpKind, OplogEntry};
use redb::{ReadableDatabase, ReadableTable};

use crate::vector_lives_tests::{
    Member, a_set_that_names, config, everything, later, member, one, orders, own, set_aside,
    takes, texts, the_life_of,
};
use crate::{Engine, SnapshotProgress};

fn insert(m: &Member, n: i32) {
    later();
    m.engine.insert(&orders(&m.engine), doc! { "_id": 1i64, "text": "words", "n": n }).unwrap();
}

fn delete(m: &Member) {
    later();
    assert!(m.engine.delete(&orders(&m.engine), &one()).unwrap(), "premise: it stood");
}

fn creator(drops: bool) -> Member {
    let m = member();
    m.engine.drop_spent_lives(drops);
    m.engine.create_collection_with_policy("shop", "orders", MergePolicy::Field, None).unwrap();
    m
}

fn state(m: &Member) -> kimmy_core::merge_state::MergeState {
    let key = crate::docs::doc_key(&one()).unwrap();
    let txn = m.engine.db().begin_read().unwrap();
    let docs = txn.open_table(crate::tables::DOCS).unwrap();
    let row = docs.get((orders(&m.engine).id.0, key.as_slice())).unwrap().expect("premise: a row");
    let record = crate::codec::decode_doc_record_with_meta(row.value()).unwrap();
    crate::field_write::load(record.meta.as_deref()).unwrap()
}

/// How many lives and deletes the state of the document lists.
fn listed(m: &Member) -> (usize, usize) {
    let state = state(m);
    (state.lives.len(), state.deletes.len())
}

fn digest(m: &Member) -> u128 {
    m.engine.digest_row(orders(&m.engine).id).unwrap().expect("premise: a digest row").digest
}

/// A whole-database snapshot of `from`, joined into `into`: what a repair of a whole database does.
fn take_a_snapshot(into: &Engine, from: &Engine) {
    let mut progress = SnapshotProgress::whole_database();
    let mut after = None;
    for _ in 0..50 {
        let page = from.snapshot_page(after.take(), None).unwrap();
        into.apply_snapshot_page(from.node_id(), &mut progress, &page).unwrap();
        after = page.next.clone();
        if after.is_none() {
            return;
        }
    }
    panic!("the snapshot did not end");
}

/// The entry of the newest write of `m` of the kind.
fn last(m: &Member, kind: OpKind) -> OplogEntry {
    own(m, kind).into_iter().max_by_key(|entry| entry.stamp).expect("premise: a write")
}

#[test]
fn a_store_keeps_spent_lives_until_it_is_told_to_drop_them() {
    let m = member();
    assert!(!m.engine.drops_spent_lives());
    m.engine.create_collection_with_policy("shop", "orders", MergePolicy::Field, None).unwrap();
    for n in 0..5 {
        insert(&m, n);
        delete(&m);
    }
    assert_eq!(listed(&m), (5, 5));
    // a document that has grown shrinks at its next write
    m.engine.drop_spent_lives(true);
    insert(&m, 5);
    assert_eq!(listed(&m), (1, 5));
    assert_eq!(m.engine.get(&orders(&m.engine), &one()).unwrap().unwrap().get_i32("n").unwrap(), 5);
}

/// A document stood at the target. It was deleted and made again after it, twice, and a member that has the first of
/// it only as a state holds one entry of it, the last insert. Whether the document stood at the target cannot be told
/// from that entry, and the state may no longer list the life that did: the rewind refuses, and takes nothing away.
#[test]
fn a_rewind_does_not_take_away_a_document_whose_life_is_no_longer_listed() {
    for drops in [false, true] {
        let a = creator(drops);
        insert(&a, 1);
        let target = everything(&a.engine).iter().map(|entry| entry.stamp.hlc).max().unwrap();
        delete(&a);
        insert(&a, 2);
        delete(&a);
        let b = member();
        b.engine.drop_spent_lives(drops);
        take_a_snapshot(&b.engine, &a.engine);
        insert(&a, 3);
        takes(&b, &[last(&a, OpKind::Insert)]);
        let old = state(&b).write_stamps().any(|write| write.hlc <= target);
        assert_eq!(old, !drops, "premise: whether a write at or below the target is still listed");
        let before = b.engine.get(&orders(&b.engine), &one()).unwrap();
        assert!(before.is_some(), "premise: the document stands");

        let refused = b.engine.rewind_to(target);

        assert!(refused.is_err(), "drops {drops}: {refused:?}");
        assert_eq!(b.engine.get(&orders(&b.engine), &one()).unwrap(), before, "drops {drops}");
        // and the member that has the entries puts the document of the target back
        a.engine.rewind_to(target).unwrap();
        let back = a.engine.get(&orders(&a.engine), &one()).unwrap().expect("it stood then");
        assert_eq!(back.get_i32("n").unwrap(), 1, "drops {drops}");
    }
}

/// A document of which the member holds every entry is put back, or taken away, as before.
#[test]
fn a_rewind_to_every_moment_gives_the_document_of_that_moment() {
    for drops in [false, true] {
        let m = creator(drops);
        // the collection stands and the document does not: every life of it is of a time after this one
        let empty = everything(&m.engine).iter().map(|entry| entry.stamp.hlc).max().unwrap();
        let mut moments: Vec<(Hlc, Option<i32>)> = vec![(empty, None)];
        for n in 0..3 {
            insert(&m, n);
            moments.push((last(&m, OpKind::Insert).stamp.hlc, Some(n)));
            delete(&m);
            moments.push((last(&m, OpKind::Delete).stamp.hlc, None));
        }
        while let Some((at, n)) = moments.pop() {
            m.engine.rewind_to(at).unwrap();
            let read = m.engine.get(&orders(&m.engine), &one()).unwrap();
            assert_eq!(read.map(|d| d.get_i32("n").unwrap()), n, "drops {drops}, {at:?}");
        }
    }
}

/// Vectors made from a life that has ended come late, when the document has been made again and the state no longer
/// lists that life. They are neither stored nor held aside for a life still to come.
#[test]
fn vectors_of_a_life_that_is_no_longer_listed_do_not_come_back() {
    for drops in [false, true] {
        let m = creator(drops);
        m.engine.configure_vectors("shop", "orders", config()).unwrap();
        insert(&m, 1);
        let ended = the_life_of(&m);
        delete(&m);
        insert(&m, 2);
        assert_eq!(listed(&m).0, if drops { 1 } else { 2 }, "premise");
        let late = a_set_that_names(&m, vec![ended], ended);
        takes(&m, &late);
        assert!(texts(&m.engine).is_empty(), "drops {drops}: {:?}", texts(&m.engine));
        assert_eq!(set_aside(&m), 0, "drops {drops}: heard of, and ended");
        // of a life this member has not heard of it cannot say so
        let unheard =
            kimmy_core::Stamp::new(ended.hlc, kimmy_core::NodeId::from_bytes([7; 16]), ended.epoch);
        takes(&m, &a_set_that_names(&m, vec![unheard], unheard));
        assert_eq!(set_aside(&m), 2, "drops {drops}: kept aside");
        assert!(texts(&m.engine).is_empty(), "drops {drops}");
    }
}

/// The vectors a member holds of a life that ends in a state it takes in whole go with the life, though the state does
/// not list it.
#[test]
fn vectors_of_a_life_that_ends_in_a_state_that_does_not_list_it_are_gone() {
    for drops in [false, true] {
        let a = creator(drops);
        a.engine.configure_vectors("shop", "orders", config()).unwrap();
        insert(&a, 1);
        let ended = the_life_of(&a);
        let b = member();
        b.engine.drop_spent_lives(drops);
        takes(&b, &everything(&a.engine));
        takes(&b, &a_set_that_names(&b, vec![ended], ended));
        assert_eq!(texts(&b.engine).len(), 2, "premise: B holds the vectors of the first life");
        delete(&a);
        insert(&a, 2);
        delete(&a);
        take_a_snapshot(&b.engine, &a.engine);
        assert_eq!(listed(&b).0, if drops { 1 } else { 2 }, "premise");
        let (parent, shadow) = (orders(&b.engine), crate::vector_lives_tests::shadow(&b.engine));
        b.engine.delete_vectors_of_a_gone_document(&parent, &shadow, &one()).unwrap();
        assert!(texts(&b.engine).is_empty(), "drops {drops}: {:?}", texts(&b.engine));
    }
}

/// Members that all drop spent lives hold one state, though two of them make the document again at the same time and the
/// third deletes both lives; so do members that all keep them.
#[test]
fn members_of_one_kind_have_one_digest() {
    for drops in [false, true] {
        let a = creator(drops);
        let (b, c) = (member(), member());
        let exchange = || {
            for (into, from) in [(&a, &b), (&a, &c), (&b, &a), (&c, &a)] {
                takes(into, &everything(&from.engine));
            }
        };
        for m in [&b, &c] {
            m.engine.drop_spent_lives(drops);
            takes(m, &everything(&a.engine));
        }
        for round in 0..4 {
            insert(&a, round);
            insert(&c, round + 10);
            exchange();
            delete(&b);
            exchange();
        }
        insert(&b, 9);
        exchange();
        assert_eq!(digest(&a), digest(&b), "drops {drops}");
        assert_eq!(digest(&a), digest(&c), "drops {drops}");
        assert_eq!(listed(&a), (if drops { 1 } else { 9 }, 4), "drops {drops}");
    }
}

/// A member that drops spent lives beside one that keeps them has another digest for a document made again, and shows
/// the same document. Once both do the same, one exchange of the states makes them equal: when the first stops
/// dropping them it takes the lives back, and when the second begins it drops them too.
#[test]
fn a_digest_apart_between_the_kinds_comes_together_when_they_are_of_one_kind() {
    for both_drop in [false, true] {
        let a = creator(true);
        let b = member();
        takes(&b, &everything(&a.engine));
        insert(&a, 1);
        delete(&a);
        insert(&a, 2);
        takes(&b, &everything(&a.engine));
        assert_eq!((listed(&a), listed(&b)), ((1, 1), (2, 1)), "premise: B keeps the first life");
        assert_ne!(digest(&a), digest(&b), "premise");
        let shows = |m: &Member| m.engine.get(&orders(&m.engine), &one()).unwrap();
        assert_eq!(shows(&a), shows(&b));
        // each takes the other's state, as a repair does, and stays as it is
        take_a_snapshot(&a.engine, &b.engine);
        take_a_snapshot(&b.engine, &a.engine);
        assert_ne!(digest(&a), digest(&b), "premise: a repair does not help between the kinds");

        a.engine.drop_spent_lives(both_drop);
        b.engine.drop_spent_lives(both_drop);
        take_a_snapshot(&a.engine, &b.engine);
        take_a_snapshot(&b.engine, &a.engine);

        assert_eq!(digest(&a), digest(&b), "both drop: {both_drop}");
        assert_eq!(listed(&a), (if both_drop { 1 } else { 2 }, 1));
        assert_eq!(shows(&a), shows(&b));
    }
}

/// The answer a member stopped with is the one it starts with, once it is written, and goes when it is *no* again. A
/// restore has a new epoch, and starts without it.
#[test]
fn a_store_starts_with_the_answer_it_was_closed_with() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("kimmy.redb");
    let open = || Engine::open(&path).unwrap();
    let store = open();
    assert!(!store.drops_spent_lives(), "a new store has none");
    store.drop_spent_lives(true);
    drop(store);
    assert!(!open().drops_spent_lives(), "never written");

    let store = open();
    store.drop_spent_lives(true);
    store.persist_drops_spent_lives().unwrap();
    let mut backup = Vec::new();
    store.backup_to(&mut backup, crate::WalkScope::Request).unwrap();
    drop(store);
    let store = open();
    assert!(store.drops_spent_lives());
    store.drop_spent_lives(false);
    store.persist_drops_spent_lives().unwrap();
    drop(store);
    assert!(!open().drops_spent_lives(), "written as no");

    let restored = dir.path().join("restored.redb");
    crate::backup::restore(&restored, &mut backup.as_slice()).unwrap();
    assert!(!Engine::open(&restored).unwrap().drops_spent_lives(), "a new epoch has no answer");
}
