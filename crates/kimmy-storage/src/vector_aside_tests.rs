//! A vector record of a life this member has not heard of is held aside (`vector_aside`), shown on the delete race.
//!
//! The race is `vector_lives_tests::the_race`: A deletes the document (d) and inserts it again (L2), D's client puts set
//! N of [L2], and C, unaware of d, edits the first life L1 above N's version and its client puts set S of [L1]. A member
//! that meets S and N before d ranks S above N by stamp; without the side, N is refused or removed there, and when d
//! arrives S is cleaned up and nothing offers N again.

use kimmy_core::{ChunkSource, DocId, Epoch, Hlc, NodeId, OpKind, OplogEntry, Stamp, VectorRecord};
use redb::{ReadableDatabase, ReadableTable};

use crate::vector_lives_tests::{
    Member, Race, a_client_puts, everything, exchange_all, later, member, one, orders, own,
    own_vector_entries, shadow, sync_from, takes, texts, the_race,
};

/// The records `m` holds aside of the document, as the records they carry.
fn aside(m: &Member) -> Vec<VectorRecord> {
    m.engine
        .vector_records_aside(&shadow(&m.engine), &one())
        .unwrap()
        .into_iter()
        .map(|entry| {
            bson::deserialize_from_slice::<VectorRecord>(entry.body.as_deref().unwrap()).unwrap()
        })
        .collect()
}

fn aside_texts(m: &Member) -> Vec<String> {
    aside(m).into_iter().map(|r| r.text).collect()
}

/// The cleanup a delete owes, as the embedding worker runs it on `m`.
fn cleanup_after(m: &Member, a: &Member) {
    let delete = own(a, OpKind::Delete);
    m.engine
        .delete_vectors_a_delete_ends(
            &orders(&m.engine),
            &shadow(&m.engine),
            &one(),
            delete[0].stamp,
        )
        .unwrap();
}

fn new_set() -> Vec<String> {
    vec!["new zero".to_string(), "new one".to_string()]
}

/// The removal records of `m` name a refusal of a row of the document with `cause`.
fn names_refused(m: &Member, cause: kimmy_core::RefusalCause) -> bool {
    let shadow = shadow(&m.engine).id;
    m.engine.vector_removals().unwrap().iter().any(|record| {
        record.collection == shadow
            && record.removal.source == one()
            && record.removal.refused.iter().any(|row| row.cause == cause)
    })
}

/// The race on real engines, with no re-put. B takes C's edit and S, then D's N, then A's d and L2. N goes
/// aside and S stands while B has not heard of L2; when it does, N is stored and S, made from the life d ended, goes.
/// After a full exchange every member holds N whole, and every side is empty.
#[test]
fn the_race_leaves_every_member_with_the_new_life_s_set() {
    let Race { a, b, c, d, l2, .. } = the_race();
    sync_from(&b, &c);
    assert_eq!(texts(&b.engine), ["old zero", "old one"], "premise: B holds S before d");

    takes(&b, &own_vector_entries(&d));
    assert_eq!(texts(&b.engine), ["old zero", "old one"], "CLAIM: B still serves S");
    assert_eq!(aside_texts(&b), new_set(), "CLAIM: N is aside on B, whole");
    assert!(aside(&b).iter().all(|r| r.source_lives == vec![l2]), "premise: N names L2");
    assert_eq!(b.engine.vector_rows_aside(), 2, "CLAIM: the gauge counts N's two rows");

    sync_from(&b, &a);
    assert_eq!(texts(&b.engine), new_set(), "CLAIM: B stores N in the commit that hears of L2");
    assert!(aside(&b).is_empty(), "CLAIM: B's side is empty");
    cleanup_after(&b, &a);
    assert_eq!(texts(&b.engine), new_set(), "CLAIM: the cleanup d owes keeps N");

    exchange_all(&[&a, &b, &c, &d]);
    for (name, m) in [("A", &a), ("B", &b), ("C", &c), ("D", &d)] {
        assert_eq!(texts(&m.engine), new_set(), "CLAIM: {name} holds N whole");
        assert!(aside(m).is_empty(), "CLAIM: {name}'s side is empty");
        assert_eq!(m.engine.vector_rows_aside(), 0, "CLAIM: {name}'s gauge reads zero");
    }
}

/// The other order: B takes N first, then S. N goes aside and S is stored, compared with nothing aside. A client
/// on B itself then puts a set of L1 again (B has still not heard of d): it removes nothing aside. Once B hears of L2,
/// it holds N.
#[test]
fn a_set_stored_after_a_record_went_aside_does_not_remove_it() {
    let Race { a, b, c, d, .. } = the_race();
    takes(&b, &own_vector_entries(&d));
    assert!(texts(&b.engine).is_empty(), "CLAIM: B serves nothing of N");
    assert_eq!(aside_texts(&b), new_set(), "CLAIM: N is aside on B");

    sync_from(&b, &c);
    assert_eq!(texts(&b.engine), ["old zero", "old one"], "CLAIM: S is stored on B");
    assert_eq!(aside_texts(&b), new_set(), "CLAIM: S did not displace N");

    a_client_puts(&b, ["b zero", "b one"], 0.5);
    assert_eq!(texts(&b.engine), ["b zero", "b one"], "premise: B's own put of L1 stands");
    assert_eq!(aside_texts(&b), new_set(), "CLAIM: a local put removes nothing aside");

    sync_from(&b, &a);
    cleanup_after(&b, &a);
    assert_eq!(texts(&b.engine), new_set(), "CLAIM: B holds N once it hears of L2");
    assert!(aside(&b).is_empty(), "CLAIM: B's side is empty");
}

/// A member P that holds no state of the document takes N's rows first, then C's edit and S, then A's d and L2.
/// N's rows reach P only once (from D, here): a member with no state of the document has heard of no life, so N goes
/// aside, S does not displace it, and P holds N in the end.
#[test]
fn a_member_with_no_state_of_the_document_holds_the_record_aside() {
    let Race { a, c, d, .. } = the_race();
    let p = member();
    // The collection and its vectors, and nothing of the document.
    let setup: Vec<OplogEntry> =
        everything(&a.engine).into_iter().filter(|e| e.doc_id.is_none()).collect();
    takes(&p, &setup);
    assert!(
        p.engine.read_source(&orders(&p.engine), &one(), &[]).unwrap().is_none(),
        "premise: P holds no state of the document"
    );
    takes(&p, &own_vector_entries(&d));
    assert!(texts(&p.engine).is_empty(), "CLAIM: P stores nothing of N");
    assert_eq!(aside_texts(&p), new_set(), "CLAIM: N is aside on P");

    sync_from(&p, &c);
    assert_eq!(texts(&p.engine), ["old zero", "old one"], "premise: S is stored on P");
    assert_eq!(aside_texts(&p), new_set(), "CLAIM: N is still aside");

    // A's entries only: D's are covered, and D is never asked again.
    sync_from(&p, &a);
    cleanup_after(&p, &a);
    assert_eq!(texts(&p.engine), new_set(), "CLAIM: P holds N");
    assert!(aside(&p).is_empty(), "CLAIM: P's side is empty");
}

/// Pull a whole snapshot of `from` into `to`, page by page.
pub(crate) fn snapshot_into(to: &Member, from: &Member) {
    let mut progress = crate::SnapshotProgress::whole_database();
    let mut pages = 0;
    while !progress.is_complete() {
        let page = from.engine.snapshot_page(progress.after().cloned(), progress.scope()).unwrap();
        to.engine.apply_snapshot_page(from.engine.node_id(), &mut progress, &page).unwrap();
        pages += 1;
        assert!(pages < 10_000, "premise: the snapshot ends");
    }
}

/// A whole snapshot carries the side. B holds S and N aside; P, a new member, takes a whole snapshot of B, whose
/// grant covers D's entries, so no member sends N's entries to P again. P holds N aside, and once it takes A's d and L2
/// by entries, it holds N. Served whole and in small pages.
#[test]
fn a_whole_snapshot_carries_the_records_aside_and_a_page_cut_between_them_loses_none() {
    let Race { a, b, c, d, .. } = the_race();
    sync_from(&b, &c);
    takes(&b, &own_vector_entries(&d));
    assert_eq!(aside_texts(&b), new_set(), "premise: N is aside on B");

    for room in [None, Some(smallest_room(&b))] {
        let p = member();
        match room {
            None => snapshot_into(&p, &b),
            Some(room) => {
                let pages =
                    snapshot_paged(&p, &b, room, |_| {}).expect("premise: the room carries a key");
                assert!(pages > 2, "premise: the snapshot came in many pages: {pages}");
            }
        }
        assert_eq!(texts(&p.engine), ["old zero", "old one"], "CLAIM: P holds S ({room:?})");
        assert_eq!(
            aside_texts(&p),
            new_set(),
            "CLAIM: the snapshot carried N, aside on P ({room:?})"
        );

        sync_from(&p, &d);
        sync_from(&p, &a);
        cleanup_after(&p, &a);
        assert_eq!(texts(&p.engine), new_set(), "CLAIM: P holds N whole ({room:?})");
        assert!(aside(&p).is_empty(), "CLAIM: P's side is empty ({room:?})");
    }
}

/// The side holds one set of a document for each list of lives. Two sets of L2 go aside on B; the higher by the
/// order of sets stays and the lower is refused and named, whichever arrives first.
#[test]
fn two_sets_of_one_life_aside_collapse_to_the_higher() {
    for lower_first in [true, false] {
        let Race { a, b, c, d, .. } = the_race();
        sync_from(&b, &c);
        let lower = own_vector_entries(&d);
        // A second set of L2, made later on D: higher by the order of sets.
        crate::vector_lives_tests::later();
        a_client_puts(&d, ["newer zero", "newer one"], 1.0);
        let higher: Vec<OplogEntry> =
            own_vector_entries(&d).into_iter().filter(|e| !lower.contains(e)).collect();
        let (first, second) = if lower_first { (&lower, &higher) } else { (&higher, &lower) };
        takes(&b, first);
        takes(&b, second);
        assert_eq!(
            aside_texts(&b),
            ["newer zero", "newer one"],
            "CLAIM: only the higher set stays aside (lower first: {lower_first})"
        );
        assert!(
            names_refused(&b, kimmy_core::RefusalCause::LowerThanTheSetHeld),
            "CLAIM: the lower set is named (lower first: {lower_first})"
        );
        let counts = b.engine.vector_aside_counts();
        assert_eq!(
            (counts.held, counts.refused),
            (if lower_first { 4 } else { 2 }, 2),
            "CLAIM: each record held once, the lower set's refused (lower first: {lower_first})"
        );
        sync_from(&b, &a);
        assert_eq!(texts(&b.engine), ["newer zero", "newer one"], "CLAIM: B stores the higher set");
        assert_eq!(b.engine.vector_aside_counts().stored, 2, "CLAIM: the higher set is stored");
    }
}

/// A record aside is relayed: B keeps N's entries in its log, served onward, though it does not apply them. A
/// member that pulls only from B gets N.
#[test]
fn a_record_aside_is_served_onward_by_its_entry() {
    let Race { a, b, c, d, .. } = the_race();
    sync_from(&b, &c);
    takes(&b, &own_vector_entries(&d));
    assert_eq!(aside_texts(&b), new_set(), "premise: N is aside on B");
    let served: Vec<DocId> = everything(&b.engine)
        .into_iter()
        .filter(|e| e.stamp.node == d.engine.node_id() && e.collection == shadow(&b.engine).id)
        .filter_map(|e| e.doc_id)
        .collect();
    assert_eq!(served.len(), 2, "CLAIM: B's log serves N's two entries");

    let p = member();
    sync_from(&p, &b);
    sync_from(&p, &a);
    cleanup_after(&p, &a);
    assert_eq!(texts(&p.engine), new_set(), "CLAIM: a member that pulls from B holds N");
}

/// Under merge policy `document` no record goes aside, whatever lives it names.
#[test]
fn a_document_collection_holds_nothing_aside() {
    let (a, b) = (member(), member());
    a.engine.create_collection("shop", "orders").unwrap();
    a.engine.configure_vectors("shop", "orders", crate::vector_lives_tests::config()).unwrap();
    a.engine.insert(&orders(&a.engine), bson::doc! { "_id": 1i64, "text": "one" }).unwrap();
    let read = a.engine.read_source(&orders(&a.engine), &one(), &[]).unwrap().unwrap();
    assert!(read.lives.is_empty(), "premise: a document collection's read names no life");
    a_client_puts(&a, ["zero", "one"], 1.0);
    let setup: Vec<OplogEntry> =
        everything(&a.engine).into_iter().filter(|e| e.doc_id.is_none()).collect();
    takes(&b, &setup);
    takes(&b, &own_vector_entries(&a));
    assert!(aside(&b).is_empty(), "CLAIM: nothing aside");
    assert_eq!(texts(&b.engine), ["zero", "one"], "CLAIM: stored as before, with no document held");
}

/// Promotion is the door's. B holds N aside; then, in one batch, B takes A's d and L2 and a higher set N' of L2
/// that D made later. N' meets the door with L2 heard and is stored; at the commit N is offered to the door, which
/// refuses it as lower and names it, and it leaves the side.
#[test]
fn a_record_promoted_below_the_set_held_is_refused_named_and_leaves_the_side() {
    let Race { b, c, d, .. } = the_race();
    sync_from(&b, &c);
    takes(&b, &own_vector_entries(&d));
    assert_eq!(aside_texts(&b), new_set(), "premise: N is aside on B");
    crate::vector_lives_tests::later();
    a_client_puts(&d, ["newer zero", "newer one"], 1.0);
    sync_from(&b, &d);
    assert_eq!(texts(&b.engine), ["newer zero", "newer one"], "CLAIM: B holds N', not N");
    assert!(aside(&b).is_empty(), "CLAIM: N left the side");
    assert!(
        names_refused(&b, kimmy_core::RefusalCause::LowerThanTheSetHeld),
        "CLAIM: N is named, refused as lower"
    );
}

/// Pull a whole snapshot of `from` into `to` with each page's rows given `room` bytes, calling `between` after every
/// page but the last. Returns `None` where `room` is too small for a page to carry one key's rows.
fn snapshot_paged(
    to: &Member,
    from: &Member,
    room: usize,
    mut between: impl FnMut(usize),
) -> Option<usize> {
    from.engine.set_snapshot_room_for_test(Some(room));
    let mut progress = crate::SnapshotProgress::whole_database();
    let mut pages = 0;
    let out = loop {
        if progress.is_complete() {
            break Some(pages);
        }
        let page = match from.engine.snapshot_page(progress.after().cloned(), progress.scope()) {
            Ok(page) => page,
            Err(crate::StorageError::SnapshotRowTooLarge { .. }) => break None,
            Err(e) => panic!("premise: the page is served: {e}"),
        };
        to.engine.apply_snapshot_page(from.engine.node_id(), &mut progress, &page).unwrap();
        pages += 1;
        assert!(pages < 10_000, "premise: the snapshot ends");
        if !progress.is_complete() {
            between(pages);
        }
    };
    from.engine.set_snapshot_room_for_test(None);
    out
}

/// The smallest page room, in steps of 50 bytes, in which `from` serves a whole snapshot: one that carries a single key's
/// rows and no more.
fn smallest_room(from: &Member) -> usize {
    (100..8_000)
        .step_by(50)
        .find(|&room| snapshot_paged(&member(), from, room, |_| {}).is_some())
        .expect("premise: some room serves the snapshot")
}

/// AS-4, the page cut. B holds S at the chunks' keys and N aside at the same keys. A whole snapshot of B is served
/// with every page size from one that carries a single key's rows upward, so that a page ends at every place in the
/// walk: never inside a key. Every joiner holds S and N aside, and N once it hears of L2.
#[test]
fn as4_a_page_never_cuts_inside_a_key_whatever_its_size() {
    let Race { a, b, c, d, .. } = the_race();
    sync_from(&b, &c);
    takes(&b, &own_vector_entries(&d));
    assert_eq!(aside_texts(&b), new_set(), "premise: N is aside on B");
    let mut served = 0;
    for room in (100..4_000).step_by(50) {
        let p = member();
        let Some(pages) = snapshot_paged(&p, &b, room, |_| {}) else { continue };
        served += 1;
        assert_eq!(
            texts(&p.engine),
            ["old zero", "old one"],
            "CLAIM: P holds S (room {room}, {pages} pages)"
        );
        assert_eq!(
            aside_texts(&p),
            new_set(),
            "CLAIM: P holds N aside (room {room}, {pages} pages)"
        );
        sync_from(&p, &a);
        assert_eq!(
            texts(&p.engine),
            new_set(),
            "CLAIM: P holds N once it hears of L2 (room {room})"
        );
    }
    assert!(served > 10, "premise: many page sizes served the snapshot: {served}");
}

/// A scoped snapshot does not carry the side: it grants nothing, and an entry still brings what it leaves out. B holds
/// S and N aside; P, holding B's collections and documents, pulls B's vector collection alone, and holds S with nothing
/// aside.
#[test]
fn a_scoped_snapshot_carries_nothing_aside() {
    let Race { b, c, d, .. } = the_race();
    sync_from(&b, &c);
    takes(&b, &own_vector_entries(&d));
    assert_eq!(aside_texts(&b), new_set(), "premise: N is aside on B");
    let vectors = shadow(&b.engine).id;
    let p = member();
    let all_but_the_vectors: Vec<OplogEntry> = everything(&b.engine)
        .into_iter()
        .filter(|e| e.collection != vectors || e.doc_id.is_none())
        .collect();
    takes(&p, &all_but_the_vectors);
    let mut progress = crate::SnapshotProgress::of_collection(vectors);
    let mut pages = 0;
    while !progress.is_complete() {
        let page = b.engine.snapshot_page(progress.after().cloned(), progress.scope()).unwrap();
        p.engine.apply_snapshot_page(b.engine.node_id(), &mut progress, &page).unwrap();
        pages += 1;
        assert!(pages < 10_000, "premise: the snapshot ends");
    }
    assert_eq!(texts(&p.engine), ["old zero", "old one"], "CLAIM: P holds S");
    assert!(aside(&p).is_empty(), "CLAIM: the scoped snapshot carried nothing aside");
    assert_eq!(p.engine.vector_rows_aside(), 0);
}

/// AS-4, a document with rows aside only: B holds no stored row of the document's vectors, only N aside. The walk
/// visits the side's keys with no stored row at them.
#[test]
fn as4_a_document_with_rows_aside_only_travels_in_a_whole_snapshot() {
    let Race { a, b, d, .. } = the_race();
    takes(&b, &own_vector_entries(&d));
    assert!(texts(&b.engine).is_empty(), "premise: B stores nothing of the document's vectors");
    assert_eq!(aside_texts(&b), new_set(), "premise: N is aside on B");
    for room in [None, Some(smallest_room(&b))] {
        let p = member();
        match room {
            None => snapshot_into(&p, &b),
            Some(room) => {
                let pages =
                    snapshot_paged(&p, &b, room, |_| {}).expect("premise: the room carries a key");
                assert!(pages > 1, "premise: the snapshot came in more than one page: {pages}");
            }
        }
        assert_eq!(aside_texts(&p), new_set(), "CLAIM: the snapshot carried N ({room:?})");
        sync_from(&p, &a);
        assert_eq!(texts(&p.engine), new_set(), "CLAIM: P holds N ({room:?})");
    }
}

/// AS-4, a promotion between two pages. B holds S and N aside; P pulls B page by page, and after page `k` B hears of
/// L2, which moves N from the side to the stored rows of the same keys. Whatever `k` and the page size, P ends with N:
/// a row is in one of the two tables whenever the walk reaches its key, and the page that reaches it carries it.
#[test]
fn as4_a_promotion_between_two_pages_loses_nothing() {
    for room in [600usize, 900, 1_500, 3_000] {
        for k in 1..12 {
            let Race { a, b, c, d, .. } = the_race();
            sync_from(&b, &c);
            takes(&b, &own_vector_entries(&d));
            let p = member();
            let mut promoted = false;
            let Some(pages) = snapshot_paged(&p, &b, room, |page| {
                if page == k {
                    sync_from(&b, &a);
                    promoted = true;
                }
            }) else {
                continue;
            };
            sync_from(&p, &a);
            assert_eq!(
                texts(&p.engine),
                new_set(),
                "CLAIM: P holds N (room {room}, promoted after page {k} of {pages}: {promoted})"
            );
            assert!(aside(&p).is_empty(), "CLAIM: P's side is empty (room {room}, page {k})");
        }
    }
}

/// The empty side costs a write nothing: with no record aside anywhere, no write of a document notes it and no
/// commit reads the side. Once a record is aside, writes do.
#[test]
fn a_commit_with_nothing_aside_does_no_side_work() {
    let Race { a, b, c, d, .. } = the_race();
    let before = crate::vector_aside::side_work::done();
    sync_from(&b, &c);
    sync_from(&b, &a);
    a.engine.insert(&orders(&a.engine), bson::doc! { "_id": 2i64, "text": "two" }).unwrap();
    assert_eq!(b.engine.vector_rows_aside(), 0, "premise: nothing is aside");
    assert_eq!(
        crate::vector_aside::side_work::done(),
        before,
        "CLAIM: no side work at any write or commit"
    );

    let p = member();
    let setup: Vec<OplogEntry> =
        everything(&a.engine).into_iter().filter(|e| e.doc_id.is_none()).collect();
    takes(&p, &setup);
    takes(&p, &own_vector_entries(&d));
    assert_eq!(p.engine.vector_rows_aside(), 2, "premise: N is aside on P");
    sync_from(&p, &a);
    assert!(
        crate::vector_aside::side_work::done() > before,
        "CLAIM: a write of the document does side work now"
    );
}

/// AS-5 with no state of the document: a record aside is never judged by its stamp. It goes only after it has
/// been aside on this member longer than R and the clock bound, with no pull in flight, and is named; before that, or
/// while a pull is in flight, it stays. P's clock runs `late` ahead of the clock the records were stamped by, so they
/// arrive on P later than their stamps say: by their stamps they are older than R and the bound well before they
/// have been aside that long.
#[test]
fn a_record_aside_with_no_state_goes_only_after_r_aside_on_this_member_with_no_pull() {
    let Race { a, d, .. } = the_race();
    let p = member();
    let late: u64 = 30 * 60_000;
    p.engine.set_clock_offset_for_tests(late as i64);
    let setup: Vec<OplogEntry> =
        everything(&a.engine).into_iter().filter(|e| e.doc_id.is_none()).collect();
    takes(&p, &setup);
    let now = crate::physical_now_ms();
    takes(&p, &own_vector_entries(&d));
    assert_eq!(
        p.engine.vector_rows_aside(),
        2,
        "premise: N is aside on P, which holds no state of the document"
    );
    assert!(
        own_vector_entries(&d).iter().all(|e| e.stamp.hlc.wall_ms <= now),
        "premise: the records were stamped before P took them"
    );
    let r = orders(&p.engine).join_retention_ms.expect("premise: a field collection carries R");
    let skew = p.engine.max_clock_skew_ms.load(std::sync::atomic::Ordering::Relaxed);
    let policy = crate::RetentionPolicy::new(365 * 86_400, 365 * 86_400);

    p.engine.collect_garbage_at(now + r, policy).unwrap();
    assert_eq!(p.engine.vector_rows_aside(), 2, "CLAIM: kept at R, inside R and the clock bound");

    p.engine.collect_garbage_at(now + r + skew + 60_000, policy).unwrap();
    assert_eq!(
        p.engine.vector_rows_aside(),
        2,
        "CLAIM: kept while aside here less than R and the bound, though older than that by its stamp"
    );

    let past = now + late + r + skew + 60_000;
    p.engine.pulls_in_flight.lock().insert((a.engine.node_id(), None));
    p.engine.collect_garbage_at(past, policy).unwrap();
    assert_eq!(p.engine.vector_rows_aside(), 2, "CLAIM: kept while a pull is in flight");
    p.engine.pulls_in_flight.lock().clear();

    p.engine.collect_garbage_at(past, policy).unwrap();
    assert_eq!(
        p.engine.vector_rows_aside(),
        0,
        "CLAIM: collected past R and the bound, with no pull"
    );
    assert!(aside(&p).is_empty(), "CLAIM: the side is empty");
    assert!(
        names_refused(&p, kimmy_core::RefusalCause::MadeFromEndedLives),
        "CLAIM: the collected records are named"
    );
}

/// A collection name in `shop` whose vector collection's id sorts before its own, so a whole-database walk meets the
/// vectors before the documents they were made from.
fn a_name_whose_vectors_come_first() -> String {
    (0..1_000)
        .map(|n| format!("items{n}"))
        .find(|name| {
            let shadow = kimmy_core::vector_meta::shadow_name(name);
            kimmy_core::CollectionId::derive("shop", &shadow).0
                < kimmy_core::CollectionId::derive("shop", name).0
        })
        .expect("premise: some name's vectors sort first")
}

/// A join: a member with no state takes a vector collection's rows before its parent's, a retention pass far past
/// the document's age runs between every two pages, and the joiner still holds the vectors: they waited aside, and
/// were stored at the commit of the parent's page.
#[test]
fn a_retention_pass_between_the_pages_of_a_join_takes_nothing_aside() {
    let name = a_name_whose_vectors_come_first();
    let b = member();
    let coll = b
        .engine
        .create_collection_with_policy("shop", &name, kimmy_core::MergePolicy::Field, None)
        .unwrap();
    b.engine.configure_vectors("shop", &name, crate::vector_lives_tests::config()).unwrap();
    let coll = b.engine.get_collection("shop", &coll.name).unwrap();
    let shadow = b.engine.vector_collection("shop", &name).unwrap().unwrap();
    assert!(shadow.id.0 < coll.id.0, "premise: the vector collection is walked first");
    b.engine.insert(&coll, bson::doc! { "_id": 1i64, "text": "first" }).unwrap();
    let read = b.engine.read_source(&coll, &one(), &[]).unwrap().unwrap();
    let set = b.engine.new_vector_set();
    let records: Vec<VectorRecord> = [0u32, 1]
        .into_iter()
        .map(|chunk| VectorRecord {
            source: one(),
            chunk,
            source_hlc: read.stamp.hlc,
            source_node: read.stamp.node,
            source_epoch: read.stamp.epoch,
            source_lives: read.lives.clone(),
            marker: false,
            set,
            vector: vec![chunk as f32, 0.5, 0.5, 0.0],
            text: format!("v{chunk}"),
            config: None,
            source_oldest: read.oldest,
            text_fp: None,
        })
        .collect();
    b.engine.put_vectors_of_a_client(&coll, &shadow, &one(), &records).unwrap();
    let r = coll.join_retention_ms.unwrap();
    let policy = crate::RetentionPolicy::new(365 * 86_400, 365 * 86_400);
    let stored = |m: &Member| -> Vec<String> {
        let shadow = m.engine.vector_collection("shop", &name).unwrap().unwrap();
        m.engine.get_vectors(&shadow, &one()).unwrap().into_iter().map(|r| r.text).collect()
    };
    let room = smallest_room(&b);
    let mut aside_seen = 0;
    let p = member();
    snapshot_paged(&p, &b, room, |_| {
        aside_seen = aside_seen.max(p.engine.vector_rows_aside());
        p.engine.collect_garbage_at(crate::physical_now_ms() + 10 * r, policy).unwrap();
    })
    .expect("premise: the room serves the join");
    assert!(aside_seen > 0, "premise: the vectors waited aside between pages");
    assert_eq!(stored(&p), ["v0", "v1"], "CLAIM: the joiner holds the vectors");
    assert_eq!(p.engine.vector_rows_aside(), 0, "CLAIM: the joiner's side is empty");
    assert_eq!(
        p.engine.vector_aside_counts(),
        crate::vector_aside::AsideCounts { held: 2, stored: 2, refused: 0, collected: 0 },
        "CLAIM: two held and two stored, none collected"
    );
}

/// The highest stamp in `m`'s log: a rewind target that keeps everything `m` holds now.
fn newest(m: &Member) -> kimmy_core::Hlc {
    everything(&m.engine).iter().map(|entry| entry.stamp.hlc).max().unwrap()
}

/// A rewind on a member holding records aside. B holds only N aside, of a life it has not heard of; after the target
/// its client puts a set of L1. Rewound to the target, B stores no set of the document: N's entries, never applied,
/// are not a set B held, and a set of a life B had not heard of at the target is never stored. N stays aside, and
/// once B hears of L2 it is stored.
#[test]
fn a_rewind_never_stores_a_set_of_a_life_unheard_at_the_target() {
    let Race { a, b, d, .. } = the_race();
    takes(&b, &own_vector_entries(&d));
    assert!(texts(&b.engine).is_empty(), "premise: B stores nothing of the document's vectors");
    assert_eq!(aside_texts(&b), new_set(), "premise: N is aside on B");
    let target = newest(&b);
    crate::vector_lives_tests::later();
    a_client_puts(&b, ["b zero", "b one"], 0.5);
    assert_eq!(
        texts(&b.engine),
        ["b zero", "b one"],
        "premise: B's client put a set of L1 after the target"
    );

    b.engine.rewind_to(target).unwrap();
    assert!(texts(&b.engine).is_empty(), "CLAIM: no set of the document is stored at the target");
    assert_eq!(aside_texts(&b), new_set(), "CLAIM: N is still aside");
    assert_eq!(b.engine.vector_rows_aside(), 2, "CLAIM: the count of the side is the side");

    sync_from(&b, &a);
    assert_eq!(texts(&b.engine), new_set(), "CLAIM: B stores N once it hears of L2");
    assert!(aside(&b).is_empty(), "CLAIM: B's side is empty");
}

/// A rewind removes the records aside whose entries it removes: those stamped above the target. B holds S; after
/// the target D's client puts a second set of L2, which goes aside on B. Rewound to the target, B's side is empty.
#[test]
fn a_rewind_removes_the_records_aside_stamped_after_the_target() {
    let Race { b, c, d, .. } = the_race();
    sync_from(&b, &c);
    assert_eq!(texts(&b.engine), ["old zero", "old one"], "premise: B holds S");
    let target = newest(&b);
    let before = own_vector_entries(&d);
    crate::vector_lives_tests::later();
    a_client_puts(&d, ["newer zero", "newer one"], 1.0);
    let after: Vec<OplogEntry> =
        own_vector_entries(&d).into_iter().filter(|e| !before.contains(e)).collect();
    assert!(
        after.iter().all(|e| e.stamp.hlc > target),
        "premise: the second set is stamped above the target"
    );
    takes(&b, &after);
    assert_eq!(
        aside_texts(&b),
        ["newer zero", "newer one"],
        "premise: the second set is aside on B"
    );

    b.engine.rewind_to(target).unwrap();
    assert!(aside(&b).is_empty(), "CLAIM: the side holds nothing stamped above the target");
    assert_eq!(b.engine.vector_rows_aside(), 0, "CLAIM: the count of the side is the side");
    assert_eq!(texts(&b.engine), ["old zero", "old one"], "CLAIM: B still holds S");
}

/// A backup carries the side, and a restore starts each record's time aside again: the member that restores has
/// held nothing aside until then, and AS-5 judges a record with no state by its time aside on this member. Once the
/// restored member hears of L2 it stores N.
#[test]
fn a_restore_carries_the_side_and_starts_its_time_aside_again() {
    let Race { a, d, .. } = the_race();
    let p = member();
    let setup: Vec<OplogEntry> =
        everything(&a.engine).into_iter().filter(|e| e.doc_id.is_none()).collect();
    takes(&p, &setup);
    takes(&p, &own_vector_entries(&d));
    let held = crate::vector_aside::arrivals_for_test(&p.engine);
    assert_eq!(held.len(), 2, "premise: N is aside on P");
    std::thread::sleep(std::time::Duration::from_millis(20));

    let mut bytes = Vec::new();
    p.engine.backup_to(&mut bytes, crate::WalkScope::Request).unwrap();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("kimmy.redb");
    let before = crate::physical_now_ms();
    crate::backup::restore(&path, &mut &bytes[..]).unwrap();
    let q = crate::Engine::open(&path).unwrap();
    assert_eq!(
        q.vector_rows_aside(),
        2,
        "CLAIM: the restore carried N aside, and the count reads it"
    );
    let restored = crate::vector_aside::arrivals_for_test(&q);
    assert!(
        restored.iter().all(|&at| at >= before) && held.iter().all(|&at| at < before),
        "CLAIM: each record's time aside starts at the restore: held {held:?}, restored {restored:?}"
    );

    q.apply_batch(&everything(&a.engine)).unwrap();
    assert_eq!(texts(&q), new_set(), "CLAIM: the restored member stores N once it hears of L2");
    assert_eq!(q.vector_rows_aside(), 0, "CLAIM: its side is empty");
}

/// A member P that holds no state of the document, its clock `late` ahead of the clock N was stamped by, with N aside;
/// and the time past which a retention pass collects N.
fn n_aside_with_no_state() -> (Member, Race, u64) {
    let race = the_race();
    let p = member();
    let late: u64 = 30 * 60_000;
    p.engine.set_clock_offset_for_tests(late as i64);
    let setup: Vec<OplogEntry> =
        everything(&race.a.engine).into_iter().filter(|e| e.doc_id.is_none()).collect();
    takes(&p, &setup);
    let now = crate::physical_now_ms();
    takes(&p, &own_vector_entries(&race.d));
    assert_eq!(p.engine.vector_rows_aside(), 2, "premise: N is aside on P");
    let r = orders(&p.engine).join_retention_ms.unwrap();
    let skew = p.engine.max_clock_skew_ms.load(std::sync::atomic::Ordering::Relaxed);
    (p, race, now + late + r + skew + 60_000)
}

/// The key of the chunk `chunk` of the document `source`, in a vector collection and on the side alike.
fn chunk_key(source: &DocId, chunk: u32) -> Vec<u8> {
    crate::docs::doc_key(&VectorRecord::id(&ChunkSource::from(source), chunk)).unwrap()
}

/// A set of one chunk of the document `source`, naming one life by a member no one has heard from, as that member wrote
/// it, arriving as a row.
fn a_set_of(m: &Member, source: DocId) -> Vec<OplogEntry> {
    let now = crate::physical_now_ms();
    let stranger = NodeId::from_bytes([9; 16]);
    let key = VectorRecord::id(&ChunkSource::from(&source), 0);
    let record = VectorRecord {
        source: source.clone(),
        chunk: 0,
        source_hlc: Hlc::new(now, 1),
        source_node: stranger,
        source_epoch: Epoch::ZERO,
        source_lives: vec![Stamp::new(Hlc::new(now, 1), stranger, Epoch::ZERO)],
        marker: false,
        set: Hlc::new(now, 7),
        vector: vec![1.0, 0.0, 0.0, 0.0],
        text: "zero".to_string(),
        config: None,
        source_oldest: None,
        text_fp: None,
    };
    let mut body = bson::doc! { "_id": key.to_string() };
    body.extend(bson::serialize_to_document(&record).unwrap());
    vec![OplogEntry {
        stamp: Stamp::new(Hlc::new(now, 3), stranger, Epoch::ZERO),
        kind: OpKind::Insert,
        collection: shadow(&m.engine).id,
        doc_id: Some(key),
        body: Some(bson::serialize_to_vec(&body).unwrap()),
        meta: None,
    }]
}

/// P of [`n_aside_with_no_state`] holding aside, besides N, a set of one chunk of the document 0, which sorts before
/// N's records and names a life P has not heard of. With `with_state`, P holds a state of the document 0, so no
/// retention pass removes that record by its time aside.
fn zero_and_n_aside(with_state: bool) -> (Member, Race, u64) {
    let (p, race, past) = n_aside_with_no_state();
    let zero = DocId::Int64(0);
    if with_state {
        race.a
            .engine
            .insert(&orders(&race.a.engine), bson::doc! { "_id": 0i64, "text": "zero" })
            .unwrap();
        let written: Vec<OplogEntry> = everything(&race.a.engine)
            .into_iter()
            .filter(|e| e.doc_id.as_ref() == Some(&zero))
            .collect();
        takes(&p, &written);
        later();
    }
    takes(&p, &a_set_of(&p, zero.clone()));
    assert_eq!(
        p.engine.vector_rows_aside(),
        3,
        "premise: the document 0's record is aside with N's two"
    );
    assert_eq!(
        crate::vector_aside::chunk_keys_aside_for_test(&p.engine),
        vec![chunk_key(&zero, 0), chunk_key(&one(), 0), chunk_key(&one(), 1)],
        "premise: the document 0's record sorts first"
    );
    (p, race, past)
}

/// ADR-151: the retention pass walks the side in chunks, each its own commit, and a pass stops at its budget.
#[test]
fn a_retention_pass_over_the_side_commits_in_chunks_and_stops_at_its_budget() {
    let (p, _race, past) = zero_and_n_aside(false);
    let commits = p.engine.commits();
    assert_eq!(
        p.engine.collect_vector_aside_within(past, 100, 1).unwrap(),
        3,
        "CLAIM: all three go"
    );
    assert_eq!(
        p.engine.commits() - commits,
        2,
        "CLAIM: one commit per chunk that took anything: the document 0's record, then N"
    );
    assert_eq!(p.engine.vector_rows_aside(), 0);

    let (p, _race, past) = zero_and_n_aside(false);
    assert_eq!(
        p.engine.collect_vector_aside_within(past, 1, 1).unwrap(),
        1,
        "CLAIM: the budget stops it after the document 0's record"
    );
    assert_eq!(p.engine.vector_rows_aside(), 2, "CLAIM: N is left for the next pass");
    assert_eq!(p.engine.collect_vector_aside_within(past, 1, 1).unwrap(), 2, "CLAIM: then N goes");
    assert_eq!(p.engine.vector_rows_aside(), 0);
    assert_eq!(
        crate::vector_aside::documents_aside_for_test(&p.engine),
        0,
        "CLAIM: each document's row goes with its last record"
    );
    assert_eq!(p.engine.vector_aside_counts().collected, 3, "CLAIM: counted as collected");
}

/// ADR-151: the next pass resumes after the row the last one stopped at, not at the top and not at that row. The first
/// row is one no pass removes, so a pass that starts over, or at that row again, takes nothing with a budget of one.
#[test]
fn a_retention_pass_resumes_after_the_row_the_last_one_stopped_at() {
    let (p, _race, past) = zero_and_n_aside(true);
    assert_eq!(
        p.engine.collect_vector_aside_within(past, 1, 1).unwrap(),
        0,
        "premise: the first pass meets the document 0's record alone, and a state keeps it"
    );
    assert_eq!(
        p.engine.collect_vector_aside_within(past, 1, 1).unwrap(),
        2,
        "CLAIM: the next pass resumes after it, at N"
    );
    assert_eq!(
        crate::vector_aside::chunk_keys_aside_for_test(&p.engine),
        vec![chunk_key(&DocId::Int64(0), 0)]
    );
}

/// AS-5: each chunk reads the pulls again. A pull that begins between two chunks of a pass keeps what the chunks after
/// it meet.
#[test]
fn each_chunk_of_a_retention_pass_reads_the_pulls_again() {
    let (p, _race, past) = zero_and_n_aside(false);
    p.engine.aside_chunks_before_a_pull.store(1, std::sync::atomic::Ordering::Relaxed);
    assert_eq!(
        p.engine.collect_vector_aside_within(past, 100, 1).unwrap(),
        1,
        "CLAIM: the first chunk takes the document 0's record, and the chunks after the pull began take nothing"
    );
    assert_eq!(
        crate::vector_aside::chunk_keys_aside_for_test(&p.engine),
        vec![chunk_key(&one(), 0), chunk_key(&one(), 1)]
    );
    p.engine.aside_chunks_before_a_pull.store(0, std::sync::atomic::Ordering::Relaxed);
    p.engine.pulls_in_flight.lock().clear();
    assert_eq!(
        p.engine.collect_vector_aside_within(past, 100, 1).unwrap(),
        2,
        "CLAIM: N goes with no pull"
    );
}

/// AS-5: a set aside with no state goes whole, though a chunk of the pass ends inside it. Were its first record taken
/// alone, the second would be stored alone once the document's state arrives, and the first, whose entry this member
/// holds as applied and covered, would never come again.
#[test]
fn a_set_aside_with_no_state_goes_whole_though_a_chunk_ends_inside_it() {
    let (p, race, past) = n_aside_with_no_state();
    assert_eq!(
        p.engine.collect_vector_aside_within(past, 1, 1).unwrap(),
        2,
        "CLAIM: the chunk that meets N's first record takes its second with it"
    );
    assert_eq!(p.engine.vector_rows_aside(), 0);
    sync_from(&p, &race.a);
    let stored = texts(&p.engine);
    assert!(
        stored.is_empty() || stored == new_set(),
        "CLAIM: no part of N is stored alone: {stored:?}"
    );
}

/// AS-5: the records of a document with no state are judged by the newest arrival among them. N's first record has
/// been aside longer than R and the bound and its second has not: both stay, and both go once the second has too.
#[test]
fn a_set_aside_with_no_state_is_judged_by_its_newest_arrival() {
    let (p, _race, past) = n_aside_with_no_state();
    let first = crate::vector_aside::arrivals_for_test(&p.engine)[0];
    crate::vector_aside::set_arrival_for_test(&p.engine, 1, past - 1_000);
    assert_eq!(
        p.engine.collect_vector_aside_within(past, 100, 100).unwrap(),
        0,
        "CLAIM: the first record, past R and the bound by itself, stays with the second"
    );
    assert_eq!(p.engine.vector_rows_aside(), 2);
    let then = past - 1_000 + (past - first);
    assert_eq!(
        p.engine.collect_vector_aside_within(then, 100, 100).unwrap(),
        2,
        "CLAIM: both go once the newest is past R and the bound"
    );
}

/// AS-5: a pull stored to resume, with none in flight in memory, defers the collection as one in flight does.
#[test]
fn a_pull_stored_to_resume_keeps_the_records_aside() {
    let (p, _race, past) = n_aside_with_no_state();
    let key = [7u8; 16];
    {
        let db = p.engine.db();
        let txn = db.begin_write().unwrap();
        txn.open_table(crate::tables::SNAPSHOT_PROGRESS)
            .unwrap()
            .insert(key.as_slice(), [1u8].as_slice())
            .unwrap();
        txn.commit().unwrap();
    }
    let policy = crate::RetentionPolicy::new(365 * 86_400, 365 * 86_400);
    p.engine.collect_garbage_at(past, policy).unwrap();
    assert_eq!(p.engine.vector_rows_aside(), 2, "CLAIM: kept while a pull is stored to resume");
    {
        let db = p.engine.db();
        let txn = db.begin_write().unwrap();
        txn.open_table(crate::tables::SNAPSHOT_PROGRESS).unwrap().remove(key.as_slice()).unwrap();
        txn.commit().unwrap();
    }
    p.engine.collect_garbage_at(past, policy).unwrap();
    assert_eq!(p.engine.vector_rows_aside(), 0, "CLAIM: collected once no pull is owed");
}

/// The retention pass promotes a record whose lives were heard of by a write that offered nothing to the door.
#[test]
fn a_retention_pass_promotes_a_record_whose_lives_are_heard() {
    let Race { a, b, d, .. } = the_race();
    takes(&b, &own_vector_entries(&d));
    assert_eq!(aside_texts(&b), new_set(), "premise: N is aside on B");
    b.engine.promotion_at_commit_off.store(true, std::sync::atomic::Ordering::Relaxed);
    sync_from(&b, &a);
    b.engine.promotion_at_commit_off.store(false, std::sync::atomic::Ordering::Relaxed);
    assert_eq!(aside_texts(&b), new_set(), "premise: B heard of L2 and N is still aside");
    let policy = crate::RetentionPolicy::new(365 * 86_400, 365 * 86_400);
    b.engine.collect_garbage_at(crate::physical_now_ms(), policy).unwrap();
    assert_eq!(texts(&b.engine), new_set(), "CLAIM: the pass stored N");
    assert!(aside(&b).is_empty(), "CLAIM: the side is empty");
    assert_eq!(b.engine.vector_aside_counts().stored, 2, "CLAIM: counted as stored");
}

/// A record aside made from what a drop ended is history: the retention pass removes it.
#[test]
fn a_record_aside_that_is_history_goes_at_the_retention_pass() {
    let Race { a, d, .. } = the_race();
    let p = member();
    let setup: Vec<OplogEntry> =
        everything(&a.engine).into_iter().filter(|e| e.doc_id.is_none()).collect();
    takes(&p, &setup);
    let id = orders(&p.engine).id;
    let shadow_id = shadow(&p.engine).id;
    crate::vector_lives_tests::later();
    p.engine.drop_collection("shop", "orders").unwrap();
    p.engine.purge_dropped_collection(id).unwrap();
    p.engine.purge_dropped_collection(shadow_id).unwrap();
    p.engine
        .create_collection_with_policy("shop", "orders", kimmy_core::MergePolicy::Field, None)
        .unwrap();
    p.engine.configure_vectors("shop", "orders", crate::vector_lives_tests::config()).unwrap();
    // N's records, made before the drop, put aside as if they had arrived in the window before it: the door refuses
    // them as history once the drop is held, so they are put on the side directly.
    let shadow_now = shadow(&p.engine);
    let txn = p.engine.begin_write(crate::engine::WriterHolder::Write).unwrap();
    for entry in own_vector_entries(&d) {
        let record: VectorRecord =
            bson::deserialize_from_slice(entry.body.as_deref().unwrap()).unwrap();
        p.engine.hold_aside_in(&txn, &shadow_now, &entry, &record).unwrap();
    }
    txn.commit().unwrap();
    assert_eq!(p.engine.vector_rows_aside(), 2, "premise: N, made before the drop, is aside on P");
    let policy = crate::RetentionPolicy::new(365 * 86_400, 365 * 86_400);
    p.engine.collect_garbage_at(crate::physical_now_ms(), policy).unwrap();
    assert_eq!(p.engine.vector_rows_aside(), 0, "CLAIM: history goes");
    assert_eq!(p.engine.vector_aside_counts().collected, 2);
}

/// A drop of the vector collection, of its parent, or of the database removes what it held aside, and the documents'
/// rows with it; so does disabling the collection's vectors while the parent stands.
#[test]
fn a_drop_removes_what_its_collection_held_aside() {
    for drop in ["vectors", "collection", "database"] {
        let Race { b, d, .. } = the_race();
        takes(&b, &own_vector_entries(&d));
        assert_eq!(b.engine.vector_rows_aside(), 2, "premise: N is aside on B ({drop})");
        assert_eq!(crate::vector_aside::documents_aside_for_test(&b.engine), 1);
        let ids = [orders(&b.engine).id, shadow(&b.engine).id];
        match drop {
            "vectors" => assert!(b.engine.disable_vectors("shop", "orders", true).unwrap()),
            "collection" => assert!(b.engine.drop_collection("shop", "orders").unwrap()),
            _ => assert!(b.engine.drop_database("shop").unwrap()),
        }
        for id in ids {
            b.engine.purge_dropped_collection(id).unwrap();
        }
        assert_eq!(b.engine.vector_rows_aside(), 0, "CLAIM: the side is empty ({drop})");
        assert_eq!(
            crate::vector_aside::arrivals_for_test(&b.engine).len(),
            0,
            "CLAIM: no row is left ({drop})"
        );
        assert_eq!(
            crate::vector_aside::documents_aside_for_test(&b.engine),
            0,
            "CLAIM: no document's row is left ({drop})"
        );
    }
}

/// A commit holding a record aside whose outcome is unknown: the storage has failed, and a reopen counts the side as it
/// is.
#[test]
fn a_commit_of_unknown_outcome_leaves_the_count_to_the_reopen() {
    let Race { a, d, .. } = the_race();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("kimmy.redb");
    let engine = crate::Engine::open(&path).unwrap();
    let setup: Vec<OplogEntry> =
        everything(&a.engine).into_iter().filter(|e| e.doc_id.is_none()).collect();
    engine.apply_batch(&setup).unwrap();
    assert!(engine.arm_test_storage_failure("sync_data"));
    let failed = engine.apply_batch(&own_vector_entries(&d)).unwrap_err();
    assert!(matches!(failed, crate::StorageError::OutcomeUnknown(_)), "premise: {failed:?}");
    assert_eq!(engine.vector_aside_counts(), Default::default(), "CLAIM: nothing is counted");
    assert_eq!(engine.vector_rows_aside(), 0, "CLAIM: the gauge did not move");
    drop(engine);
    let reopened = crate::Engine::open(&path).unwrap();
    assert_eq!(
        reopened.vector_rows_aside(),
        crate::vector_aside::arrivals_for_test(&reopened).len() as u64,
        "CLAIM: the count is the side's"
    );
}

/// After a promotion the log holds each of N's entries once, as applied: the mark of never applied is gone, and the
/// entry is not appended a second time.
#[test]
fn a_promoted_record_s_entry_is_in_the_log_once_and_applied() {
    let Race { a, b, d, .. } = the_race();
    let n = own_vector_entries(&d);
    takes(&b, &n);
    let unapplied = |m: &Member, stamp: &kimmy_core::Stamp| -> bool {
        let txn = m.engine.db().begin_read().unwrap();
        txn.open_table(crate::tables::OPLOG_UNAPPLIED)
            .unwrap()
            .get(crate::codec::oplog_key(stamp).as_slice())
            .unwrap()
            .is_some()
    };
    assert!(
        n.iter().all(|e| unapplied(&b, &e.stamp)),
        "premise: N's entries are kept as never applied"
    );
    sync_from(&b, &a);
    assert_eq!(texts(&b.engine), new_set(), "premise: N is stored");
    let log = everything(&b.engine);
    for entry in &n {
        assert_eq!(
            log.iter().filter(|e| e.stamp == entry.stamp).count(),
            1,
            "CLAIM: the entry is in the log once"
        );
        assert!(!unapplied(&b, &entry.stamp), "CLAIM: the entry is applied");
    }
}

/// The side's outcomes are counted when a commit lands: two held, and two stored at the promotion.
#[test]
fn the_outcomes_are_counted_per_member() {
    let Race { a, b, d, .. } = the_race();
    takes(&b, &own_vector_entries(&d));
    assert_eq!(
        b.engine.vector_aside_counts(),
        crate::vector_aside::AsideCounts { held: 2, stored: 0, refused: 0, collected: 0 }
    );
    sync_from(&b, &a);
    assert_eq!(
        b.engine.vector_aside_counts(),
        crate::vector_aside::AsideCounts { held: 2, stored: 2, refused: 0, collected: 0 }
    );
    assert_eq!(
        a.engine.vector_aside_counts(),
        Default::default(),
        "CLAIM: another member counts its own"
    );
}

/// A promotion the door refuses by name is counted refused, though the door removed a held set first and answered as a
/// write. B stores S of [L1] and holds N of [L2] aside; it then takes A's state, in which L1 was deleted and L2 inserted
/// and deleted: the door removes S, made from an ended life, and refuses N, made from ended lives too.
#[test]
fn a_promotion_refused_by_name_after_the_door_removed_a_held_set_is_counted_refused() {
    let Race { a, b, c, d, .. } = the_race();
    sync_from(&b, &c);
    assert_eq!(
        texts(&b.engine),
        vec!["old zero".to_string(), "old one".to_string()],
        "premise: S is stored"
    );
    takes(&b, &own_vector_entries(&d));
    assert_eq!(aside_texts(&b), new_set(), "premise: N is aside");
    later();
    a.engine.delete(&orders(&a.engine), &one()).unwrap();
    sync_from(&b, &a);
    assert!(texts(&b.engine).is_empty(), "premise: S is gone and N is not stored");
    assert!(aside(&b).is_empty(), "premise: N left the side");
    assert!(
        names_refused(&b, kimmy_core::RefusalCause::MadeFromEndedLives),
        "premise: N is refused by name"
    );
    assert_eq!(
        b.engine.vector_aside_counts(),
        crate::vector_aside::AsideCounts { held: 2, stored: 0, refused: 2, collected: 0 },
        "CLAIM: counted refused, never stored"
    );
}

/// A record held at the key of a row of the side that does not decode replaces it, and the count is the side's.
#[test]
fn a_record_held_over_an_unreadable_row_keeps_the_count_the_sides() {
    let Race { a, d, .. } = the_race();
    let p = member();
    let setup: Vec<OplogEntry> =
        everything(&a.engine).into_iter().filter(|e| e.doc_id.is_none()).collect();
    takes(&p, &setup);
    let n = own_vector_entries(&d);
    let first =
        bson::deserialize_from_slice::<VectorRecord>(n[0].body.as_deref().unwrap()).unwrap();
    crate::vector_aside::plant_unreadable_for_test(
        &p.engine,
        n[0].collection,
        n[0].doc_id.as_ref().unwrap(),
        first.set,
    );
    assert_eq!(p.engine.vector_rows_aside(), 1, "premise: the planted row is counted");
    takes(&p, &n);
    assert!(p.engine.vector_aside_unreadable() >= 1, "premise: the planted row was met");
    assert_eq!(
        crate::vector_aside::side_len_for_test(&p.engine),
        2,
        "premise: N's two records, one in its place"
    );
    assert_eq!(p.engine.vector_rows_aside(), 2, "CLAIM: the count is the side's");
    assert_eq!(aside_texts(&p), new_set(), "CLAIM: N is aside whole");
}

/// The window of one delete whose replay refuses one of two sets that wait aside, the other staying: it holds only document
/// entries, no other count or generation moves for it, and it writes a removal record this member makes itself. So it is
/// not shown before its flush (ADR-303).
#[test]
fn a_window_that_settles_a_set_aside_is_not_shown_before_its_flush() {
    let Race { a, b, d, .. } = the_race();
    takes(&b, &own_vector_entries(&d));
    let of_the_second_life = own_vector_entries(&d);
    later();
    a.engine.delete(&orders(&a.engine), &one()).unwrap();
    let ends_it = own(&a, OpKind::Delete).pop().unwrap();
    later();
    a.engine.insert(&orders(&a.engine), bson::doc! { "_id": 1i64, "text": "life three" }).unwrap();
    sync_from(&d, &a);
    a_client_puts(&d, ["third zero", "third one"], 1.0);
    let of_the_third: Vec<OplogEntry> = own_vector_entries(&d)
        .into_iter()
        .filter(|entry| !of_the_second_life.contains(entry))
        .collect();
    takes(&b, &of_the_third);
    let aside = aside_texts(&b).len();
    b.engine.set_durability(
        crate::engine::DurabilityClass::Coalesced,
        std::time::Duration::from_millis(5),
    );
    let landed = b.engine.flushed_reads.landed_for_test();
    let removals = b.engine.vector_removals().unwrap().len();
    takes(&b, std::slice::from_ref(&ends_it));
    let left = aside_texts(&b).len();
    assert!(0 < left && left < aside, "premise: one set of the two was settled: {aside}, {left}");
    assert!(b.engine.vector_removals().unwrap().len() > removals, "premise: and recorded here");
    assert_eq!(b.engine.flushed_reads.landed_for_test(), landed, "CLAIM: not shown early");
}
