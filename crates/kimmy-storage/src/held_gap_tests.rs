//! What the InWindow release does when the window omits an EARLIER entry of the origin that this member still
//! holds as state (ADR-148, ADR-160, ADR-169, ADR-172). A sender serves every write it covers and still holds, a
//! superseded one among them (ADR-275); these tests pin what the receiver does with its held mark where the sender
//! covers an entry and does not hold it, as one retention has taken. The tests take it out of the sender's log by hand.

use bson::doc;
use kimmy_core::Hlc;

use crate::Engine;

fn engine() -> (Engine, tempfile::TempDir) {
    let dir = tempfile::tempdir().unwrap();
    (Engine::open(&dir.path().join("kimmy.redb")).unwrap(), dir)
}

fn later() {
    std::thread::sleep(std::time::Duration::from_millis(5));
}

/// The honest shape: `a` inserts d1 (the earlier entry), replaces d1, then inserts d2. The sender `b` took the
/// replace first, so the insert of d1 arrived superseded, and its log has since lost that entry; its window carries
/// the replace and the insert of d2, not the earlier insert. The receiver `c` holds the earlier insert and the insert of d2
/// as state (snapshot-style, under `Hold`).
#[test]
fn a_window_that_omits_a_superseded_earlier_entry_leaves_its_held_mark_and_the_documents_converge()
{
    let (a, _da) = engine();
    let (b, _db) = engine();
    let (c, _dc) = engine();
    a.create_collection("shop", "orders").unwrap();
    let creation = a.entries_for_peer(Hlc::ZERO, 10_000, crate::WalkScope::Background).unwrap();
    b.apply_batch(&creation.entries).unwrap();
    c.apply_batch(&creation.entries).unwrap();
    let coll_a = a.get_collection("shop", "orders").unwrap();
    let coll_b = b.get_collection("shop", "orders").unwrap();
    let coll_c = c.get_collection("shop", "orders").unwrap();
    later();
    let id1 = a.insert(&coll_a, doc! { "_id": 1, "v": 1 }).unwrap();
    later();
    a.replace(&coll_a, &id1, doc! { "_id": 1, "v": 2 }, false).unwrap();
    later();
    let id2 = a.insert(&coll_a, doc! { "_id": 2, "v": 3 }).unwrap();
    let all = a.entries_for_peer(Hlc::ZERO, 10_000, crate::WalkScope::Background).unwrap();
    let after: Vec<_> = all
        .entries
        .iter()
        .filter(|e| e.stamp > creation.entries.last().unwrap().stamp)
        .cloned()
        .collect();
    assert_eq!(after.len(), 3, "premise: insert d1, replace d1, insert d2");
    let (earlier, replace, last) = (after[0].clone(), after[1].clone(), after[2].clone());

    // The sender: the replace first, then the earlier insert (superseded on arrival), then the last insert.
    b.apply_batch(std::slice::from_ref(&replace)).unwrap();
    b.apply_batch(std::slice::from_ref(&earlier)).unwrap();
    b.apply_batch(std::slice::from_ref(&last)).unwrap();
    // The sender covers the superseded write and no longer holds it: taken out by hand, as retention takes an entry.
    b.collect_oplog_entry_for_test(&earlier.stamp);
    assert!(
        b.oplog_entry(&earlier.stamp).unwrap().is_none(),
        "premise: the sender covers it and does not hold it"
    );
    assert!(b.oplog_entry(&replace.stamp).unwrap().is_some());

    // The receiver holds the earlier insert and the last insert as state.
    c.apply_held_for_test(&coll_c, &earlier).unwrap();
    c.apply_held_for_test(&coll_c, &last).unwrap();
    assert_eq!(c.held_len().unwrap(), 2, "premise: two marks");

    let window = b.entries_for_peer(Hlc::ZERO, 10_000, crate::WalkScope::Background).unwrap();
    assert!(
        window.entries.iter().all(|e| e.stamp != earlier.stamp),
        "premise: the window omits the earlier entry"
    );
    c.apply_peer_batch(
        &b.witnessed_vector().unwrap(),
        &window.entries,
        window.scanned_to,
        window.exhausted,
    )
    .unwrap();

    // (a) the receiver's documents converge to the origin's.
    assert_eq!(c.get(&coll_c, &id1).unwrap(), a.get(&coll_a, &id1).unwrap());
    assert_eq!(c.get(&coll_c, &id2).unwrap(), a.get(&coll_a, &id2).unwrap());
    assert_eq!(b.get(&coll_b, &id1).unwrap(), a.get(&coll_a, &id1).unwrap());

    // (b) the marks. The last entry arrived in position and its mark is released, raising the servable vector over
    // the earlier insert. The replace (the superseder of the earlier insert) arrived in the same window, so the
    // earlier insert's mark must not outlive it below the vector: a mark there is named in every pull's `marked`
    // spans (ADR-172), the sender cannot serve an entry it witnessed away, and the member would ask again every
    // MARKS_REASK_AFTER (300 s) until retention collects the entry.
    let servable = c.version_vector().unwrap().get(a.origin());
    assert!(servable >= last.stamp.hlc, "the last entry arrived in position and raised the vector");
    let covered = c.held_marks_covered_by(&c.witnessed_vector().unwrap()).unwrap();
    assert!(
        covered.is_empty(),
        "the member would ask its peers again for an entry that was superseded: {covered:?}"
    );
    assert_eq!(c.held_len().unwrap(), 0, "a mark outlived the supersession of its entry");
}

/// The genuine gap: a covered held mark whose entry is NOT superseded is kept, and the member keeps asking for it.
/// The window omits an entry nothing replaced (a sender that does not have it); the sweep must not drop it.
#[test]
fn a_covered_held_mark_that_is_not_superseded_is_kept_and_still_asked_for() {
    let (a, _da) = engine();
    let (c, _dc) = engine();
    a.create_collection("shop", "orders").unwrap();
    let creation = a.entries_for_peer(Hlc::ZERO, 10_000, crate::WalkScope::Background).unwrap();
    c.apply_batch(&creation.entries).unwrap();
    let coll_a = a.get_collection("shop", "orders").unwrap();
    let coll_c = c.get_collection("shop", "orders").unwrap();
    later();
    a.insert(&coll_a, doc! { "_id": 1, "v": 1 }).unwrap();
    later();
    a.insert(&coll_a, doc! { "_id": 2, "v": 2 }).unwrap();
    let all = a.entries_for_peer(Hlc::ZERO, 10_000, crate::WalkScope::Background).unwrap();
    let docs: Vec<_> = all
        .entries
        .iter()
        .filter(|e| e.stamp > creation.entries.last().unwrap().stamp)
        .cloned()
        .collect();
    let (earlier, last) = (docs[0].clone(), docs[1].clone());
    c.apply_held_for_test(&coll_c, &earlier).unwrap();
    c.apply_held_for_test(&coll_c, &last).unwrap();

    c.apply_peer_batch(
        &a.witnessed_vector().unwrap(),
        std::slice::from_ref(&last),
        last.stamp.hlc,
        true,
    )
    .unwrap();

    assert!(c.version_vector().unwrap().get(a.origin()) >= last.stamp.hlc);
    assert_eq!(
        c.held_len().unwrap(),
        1,
        "the later entry was released; the unsuperseded earlier one stays"
    );
    let covered = c.held_marks_covered_by(&c.witnessed_vector().unwrap()).unwrap();
    assert_eq!(covered.len(), 1, "and the member still asks for it: {covered:?}");
    assert_eq!(covered[0].1, vec![earlier.stamp.hlc]);
}

/// The snapshot-grant path is NOT changed by the sweep: a grant releases every mark it covers, superseded or not (ADR-160), in
/// the transaction that adopts it, so no mark is left below the vector for the sweep to judge. What the sweep adds is only
/// for marks the vector reaches through a window.
#[test]
fn a_grant_releases_every_mark_it_covers_so_the_sweep_has_nothing_to_judge_after_one() {
    let (a, _da) = engine();
    let (c, _dc) = engine();
    a.create_collection("shop", "orders").unwrap();
    let creation = a.entries_for_peer(Hlc::ZERO, 10_000, crate::WalkScope::Background).unwrap();
    c.apply_batch(&creation.entries).unwrap();
    let coll_a = a.get_collection("shop", "orders").unwrap();
    let coll_c = c.get_collection("shop", "orders").unwrap();
    later();
    let id1 = a.insert(&coll_a, doc! { "_id": 1, "v": 1 }).unwrap();
    later();
    a.replace(&coll_a, &id1, doc! { "_id": 1, "v": 2 }, false).unwrap();
    let all = a.entries_for_peer(Hlc::ZERO, 10_000, crate::WalkScope::Background).unwrap();
    let docs: Vec<_> = all
        .entries
        .iter()
        .filter(|e| e.stamp > creation.entries.last().unwrap().stamp)
        .cloned()
        .collect();
    let (earlier, replace) = (docs[0].clone(), docs[1].clone());
    c.apply_held_for_test(&coll_c, &earlier).unwrap();
    c.apply_held_for_test(&coll_c, &replace).unwrap();
    assert_eq!(c.held_len().unwrap(), 2, "premise: two marks");

    c.absorb_version_vector(&a.witnessed_vector().unwrap()).unwrap();
    assert_eq!(
        c.held_len().unwrap(),
        0,
        "the grant released the superseded mark and the current one alike"
    );
    assert!(c.held_marks_covered_by(&c.witnessed_vector().unwrap()).unwrap().is_empty());
}

/// The superseder is a DELETE. A delete stands as a tombstone record under the key in `DOCS` (the same table a live
/// version lives in), so it supersedes the held insert exactly as a replace does: the mark is dropped, not asked for.
#[test]
fn a_delete_that_superseded_the_held_entry_drops_its_mark_too() {
    let (a, _da) = engine();
    let (b, _db) = engine();
    let (c, _dc) = engine();
    a.create_collection("shop", "orders").unwrap();
    let creation = a.entries_for_peer(Hlc::ZERO, 10_000, crate::WalkScope::Background).unwrap();
    b.apply_batch(&creation.entries).unwrap();
    c.apply_batch(&creation.entries).unwrap();
    let coll_a = a.get_collection("shop", "orders").unwrap();
    let coll_c = c.get_collection("shop", "orders").unwrap();
    later();
    let id1 = a.insert(&coll_a, doc! { "_id": 1, "v": 1 }).unwrap();
    later();
    assert!(a.delete(&coll_a, &id1).unwrap());
    later();
    let id2 = a.insert(&coll_a, doc! { "_id": 2, "v": 3 }).unwrap();
    let all = a.entries_for_peer(Hlc::ZERO, 10_000, crate::WalkScope::Background).unwrap();
    let after: Vec<_> = all
        .entries
        .iter()
        .filter(|e| e.stamp > creation.entries.last().unwrap().stamp)
        .cloned()
        .collect();
    assert_eq!(after.len(), 3, "premise: insert d1, delete d1, insert d2");
    let (earlier, delete, last) = (after[0].clone(), after[1].clone(), after[2].clone());

    b.apply_batch(std::slice::from_ref(&delete)).unwrap();
    b.apply_batch(std::slice::from_ref(&earlier)).unwrap();
    b.apply_batch(std::slice::from_ref(&last)).unwrap();
    // The sender covers the superseded write and no longer holds it: taken out by hand, as retention takes an entry.
    b.collect_oplog_entry_for_test(&earlier.stamp);
    assert!(
        b.oplog_entry(&earlier.stamp).unwrap().is_none(),
        "premise: the sender covers it and does not hold it"
    );

    c.apply_held_for_test(&coll_c, &earlier).unwrap();
    c.apply_held_for_test(&coll_c, &last).unwrap();
    assert_eq!(c.held_len().unwrap(), 2, "premise: two marks");

    let window = b.entries_for_peer(Hlc::ZERO, 10_000, crate::WalkScope::Background).unwrap();
    assert!(
        window.entries.iter().all(|e| e.stamp != earlier.stamp),
        "premise: the window omits the insert"
    );
    c.apply_peer_batch(
        &b.witnessed_vector().unwrap(),
        &window.entries,
        window.scanned_to,
        window.exhausted,
    )
    .unwrap();

    assert_eq!(c.get(&coll_c, &id1).unwrap(), None, "the delete won");
    assert_eq!(c.get(&coll_c, &id2).unwrap(), a.get(&coll_a, &id2).unwrap());
    assert_eq!(
        c.held_len().unwrap(),
        0,
        "the delete's tombstone superseded the held insert, so its mark is dropped"
    );
    assert!(c.held_marks_covered_by(&c.witnessed_vector().unwrap()).unwrap().is_empty());
}

/// `held_stamps_through` answers for every collection it is asked about and for no other: a webhook of a name that was bound
/// to a stage asks about the identity and each stage the name was served by, and the changes of any of them held above the
/// cap must hold back the removal's `invalidate`. A walk that read one id, or none, would let it go past them.
#[test]
fn the_stamps_held_through_a_time_are_those_of_each_collection_asked_about() {
    let (a, _da) = engine();
    let (c, _dc) = engine();
    for name in ["orders", "returns", "refunds"] {
        a.create_collection("shop", name).unwrap();
    }
    let creations = a.entries_for_peer(Hlc::ZERO, 10_000, crate::WalkScope::Background).unwrap();
    c.apply_batch(&creations.entries).unwrap();
    let after = creations.entries.last().unwrap().stamp;
    let held_of = |name: &str, id: i64| {
        let on_a = a.get_collection("shop", name).unwrap();
        let on_c = c.get_collection("shop", name).unwrap();
        later();
        a.insert(&on_a, doc! { "_id": id, "v": 1 }).unwrap();
        let entry = a
            .entries_for_peer(Hlc::ZERO, 10_000, crate::WalkScope::Background)
            .unwrap()
            .entries
            .into_iter()
            .rfind(|e| e.stamp > after && e.collection == on_a.id)
            .unwrap();
        c.apply_held_for_test(&on_c, &entry).unwrap();
        entry
    };
    let orders = held_of("orders", 1);
    let returns = held_of("returns", 2);
    let refunds = held_of("refunds", 3);
    assert_eq!(c.held_len().unwrap(), 3, "premise: three marks, one for each collection");
    let through =
        |ids: &[kimmy_core::CollectionId], t: Hlc| c.held_stamps_through(ids, t, |_| true).unwrap();
    let ids = [orders.collection, returns.collection, refunds.collection];
    assert_eq!(
        through(&ids, Hlc::new(u64::MAX, 0)),
        vec![orders.stamp, returns.stamp, refunds.stamp],
        "every collection asked about is answered, in stamp order"
    );
    assert_eq!(
        through(&ids[1..], Hlc::new(u64::MAX, 0)),
        vec![returns.stamp, refunds.stamp],
        "and the one left out is not"
    );
    assert_eq!(through(&ids[..1], Hlc::new(u64::MAX, 0)), vec![orders.stamp]);
    assert_eq!(
        through(&[ids[2], ids[0]], Hlc::new(u64::MAX, 0)),
        vec![orders.stamp, refunds.stamp],
        "the order the ids are named in does not matter"
    );
    assert!(through(&[], Hlc::new(u64::MAX, 0)).is_empty(), "no collection, no stamp");
    assert_eq!(
        through(&ids, returns.stamp.hlc),
        vec![orders.stamp, returns.stamp],
        "a stamp above the time is left out, one at it is not"
    );
}
