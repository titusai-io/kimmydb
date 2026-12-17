//! The versions of a buried physical's documents that a snapshot page brings (ADR-272, decision 8): history on arrival, so not stored,
//! and yet late writes. Each is judged as a write's arrival judges it, kept as the oplog would keep it, judged again by each later
//! event, carried onward, backed up, and collected by retention with the oplog entries of its stamp.

use kimmy_core::{DocId, Hlc, OpKind, OplogEntry, Stamp};
use redb::{ReadableDatabase, ReadableTable};

use crate::Engine;
use crate::gone_arm_guard_tests::{
    a_stage_a_database_drop_ended, bind_at, engine, flipped, identity, stage_id, unflipped, window,
    world, write_to,
};
use crate::out_loss::{Carried, Record};
use crate::snapshot::{SnapshotDoc, SnapshotPage, SnapshotTombstone};

const DB: &str = "app";

fn records(e: &Engine) -> Vec<Record> {
    let txn = e.db().begin_read().unwrap();
    crate::out_loss::carried_rows(&txn, Carried::Records)
        .unwrap()
        .into_iter()
        .map(|(key, value)| crate::out_loss::judge_row(&key, &value).unwrap())
        .collect()
}

/// The versions `e` keeps.
fn retained(e: &Engine) -> Vec<OplogEntry> {
    let txn = e.db().begin_read().unwrap();
    crate::out_retained::carried_rows(&txn)
        .unwrap()
        .into_iter()
        .map(|(key, value)| crate::out_retained::judge_row(&key, &value).unwrap())
        .collect()
}

fn told(e: &Engine) -> usize {
    // the log a consumer of this member reads: a peer is never served the observation
    e.entries_for_delivery(Hlc::ZERO, 10_000, crate::WalkScope::Background)
        .unwrap()
        .entries
        .iter()
        .filter(|entry| entry.kind == OpKind::OutReplaced)
        .count()
}

/// The one page of an empty sender that holds `docs` and `deletes`: what a sender that holds those and nothing else sends.
pub(crate) fn page_of(
    sender: &Engine,
    docs: Vec<SnapshotDoc>,
    deletes: Vec<SnapshotTombstone>,
) -> SnapshotPage {
    let mut page = sender.snapshot_page(None, None).unwrap();
    // a sender's coverage includes what it sends
    for stamp in docs.iter().map(|d| d.stamp).chain(deletes.iter().map(|d| d.stamp)) {
        page.versions.observe(stamp);
    }
    page.documents = docs;
    page.deleted_documents = deletes;
    page
}

pub(crate) fn apply(to: &Engine, from: &Engine, page: &SnapshotPage) {
    let mut progress = crate::SnapshotProgress::whole_database();
    to.apply_snapshot_page(from.node_id(), &mut progress, page).expect("the page applies");
}

fn doc_of(write: &OplogEntry) -> SnapshotDoc {
    SnapshotDoc {
        collection: write.collection,
        id: write.doc_id.clone().unwrap(),
        stamp: write.stamp,
        body: write.body.clone(),
        meta: None,
    }
}

/// A version of a buried physical a page brings, stamped above the event that buried it, is a late write: this member reports it as it
/// reports one that arrives as an entry, once, and keeps the version.
#[test]
fn a_page_version_above_the_event_is_reported_once_and_kept() {
    let w = world();
    let (m, _d, bind) = flipped(&w);
    let (s, _ds) = engine();
    let late = write_to(&w, identity(), bind.stamp.hlc.wall_ms + 5);
    let page = page_of(&s, vec![doc_of(&late)], Vec::new());

    apply(&m, &s, &page);

    let held = records(&m);
    assert_eq!(held.len(), 1, "one record");
    assert_eq!(held[0].loss.loser, late.stamp);
    assert_eq!(held[0].entry.doc_id, Some(DocId::Int64(1)));
    assert_eq!(told(&m), 1, "told once");
    assert_eq!(retained(&m).iter().map(|e| e.stamp).collect::<Vec<_>>(), vec![late.stamp]);

    apply(&m, &s, &page);
    assert_eq!(records(&m).len(), 1, "the same page mints nothing again");
    assert_eq!(told(&m), 1);
    assert_eq!(retained(&m).len(), 1, "and keeps the version once");
}

/// A member that holds `orders` bound out by a binding at `at + 200` of another stage's author's, and so supersedes the identity from
/// there, with the world's own binding yet to come below it (at `at + 100`).
struct Lowering {
    w: crate::gone_arm_guard_tests::World,
    m: Engine,
    _dir: tempfile::TempDir,
    at: u64,
}

fn lowering() -> Lowering {
    lowering_after(|_, _| ())
}

/// [`lowering`] on a member `before` has been given first: it is run on the member and the world before the member takes the stage's
/// binding, so what it writes is stamped before the binding is.
fn lowering_after(before: impl FnOnce(&Engine, &crate::gone_arm_guard_tests::World)) -> Lowering {
    let w = world();
    let (m, dir) = unflipped(&w);
    before(&m, &w);
    let (b, _db) = engine();
    let other = "orders.__stg.b1";
    let deadline = Hlc::new(crate::physical_now_ms() + 60_000, 0);
    b.create_stage(DB, other, kimmy_core::MergePolicy::Document, deadline).unwrap();
    let creation = crate::gone_arm_guard_tests::everything(&b)
        .into_iter()
        .find(|e| {
            e.kind == OpKind::CreateCollection
                && e.collection == kimmy_core::CollectionId::derive(DB, other)
        })
        .unwrap();
    window(&m, std::slice::from_ref(&creation));
    let at = crate::gone_arm_guard_tests::everything(&m)
        .iter()
        .map(|entry| entry.stamp.hlc.wall_ms)
        .max()
        .unwrap()
        + 5_000;
    let mut later = bind_at(&w, at + 200);
    later.stamp = Stamp::new(Hlc::new(at + 200, 0), b.node_id(), b.epoch());
    later.body = Some(
        bson::serialize_to_vec(&kimmy_core::CollectionBind {
            db: DB.into(),
            name: "orders".into(),
            physical: other.into(),
        })
        .unwrap(),
    );
    window(&m, std::slice::from_ref(&later));
    assert!(m.collection_dropped_at(identity()).unwrap().is_some(), "premise: buried");
    Lowering { w, m, _dir: dir, at }
}

/// A version below the event is not late when it arrives, and is kept: the event a lower binding makes later judges it again, as it
/// judges the entries of the oplog, and reports it.
#[test]
fn a_page_version_below_the_event_is_judged_again_by_a_later_event() {
    let l = lowering();
    let (s, _ds) = engine();
    let between = write_to(&l.w, identity(), l.at + 150);

    apply(&l.m, &s, &page_of(&s, vec![doc_of(&between)], Vec::new()));

    assert!(records(&l.m).is_empty(), "premise: below the binding held, not late");
    assert_eq!(retained(&l.m).len(), 1, "premise: kept");
    window(&l.m, std::slice::from_ref(&bind_at(&l.w, l.at + 100)));
    let held = records(&l.m);
    assert_eq!(held.len(), 1, "the version between the two bindings is late now");
    assert_eq!(held[0].loss.loser, between.stamp);
    assert_eq!(told(&l.m), 1);
}

/// Late is stamped above the event, so a version stamped at the event's own stamp is not late to it, whichever way it is judged.
#[test]
fn a_page_version_at_the_events_own_stamp_is_not_late_to_it() {
    let l = lowering();
    let (s, _ds) = engine();
    let at_the_event = write_to(&l.w, identity(), l.at + 100);
    apply(&l.m, &s, &page_of(&s, vec![doc_of(&at_the_event)], Vec::new()));
    assert_eq!(retained(&l.m).len(), 1, "premise: kept");

    window(&l.m, std::slice::from_ref(&bind_at(&l.w, l.at + 100)));

    assert!(records(&l.m).is_empty(), "a write at the event's stamp is not above it");
    assert_eq!(told(&l.m), 0);
}

/// The page a document repair pulls (a converging snapshot of the one collection) brings the same history, and is judged the same way:
/// the version is reported once and kept, which the whole-database pull's route does too.
#[test]
fn a_repair_page_version_above_the_event_is_reported_once_and_kept() {
    let w = world();
    let (m, _d, bind) = flipped(&w);
    let (s, _ds) = engine();
    let late = write_to(&w, identity(), bind.stamp.hlc.wall_ms + 5);
    let page = page_of(&s, vec![doc_of(&late)], Vec::new());
    let mut cut = kimmy_core::VersionVector::default();
    cut.observe(late.stamp);

    let mut progress = crate::SnapshotProgress::of_collection_converging(identity(), cut);
    m.apply_snapshot_page(s.node_id(), &mut progress, &page).expect("the page applies");

    let held = records(&m);
    assert_eq!(held.len(), 1, "one record");
    assert_eq!(held[0].loss.loser, late.stamp);
    assert_eq!(told(&m), 1, "told once");
    assert_eq!(retained(&m).iter().map(|e| e.stamp).collect::<Vec<_>>(), vec![late.stamp]);
}

/// A version of a physical that is alive here is no history: it is applied as any page document is, and nothing is kept.
#[test]
fn a_page_version_of_a_physical_alive_here_is_applied_and_not_kept() {
    let w = world();
    let (m, _d) = unflipped(&w);
    let (s, _ds) = engine();
    let newer = write_to(&w, identity(), crate::physical_now_ms() + 10_000);

    apply(&m, &s, &page_of(&s, vec![doc_of(&newer)], Vec::new()));

    assert!(retained(&m).is_empty());
    assert!(records(&m).is_empty());
}

/// A version a page brings of a collection that something other than a swap ended here (a database's drop) is history too, and is not
/// kept: only a physical a register event superseded here has late writes to judge, and a row kept for another would never be judged or
/// collected by anything that knows why.
#[test]
fn a_page_version_of_a_collection_a_database_drop_ended_is_history_and_not_kept() {
    let w = world();
    let (m, _d, drop) = a_stage_a_database_drop_ended(&w);
    let (s, _ds) = engine();
    let late = write_to(&w, stage_id(), drop.stamp.hlc.wall_ms + 5);

    apply(&m, &s, &page_of(&s, vec![doc_of(&late)], Vec::new()));

    assert!(retained(&m).is_empty(), "nothing is kept for a physical no swap buried");
    assert!(records(&m).is_empty());
    assert_eq!(told(&m), 0);
}

/// A delete a page carries that names its document is a late delete as a delete entry is: reported with no image, and kept. A delete
/// that names none (a tombstone written before tombstones kept the id) cannot be named in a record, and is not kept.
#[test]
fn a_page_delete_above_the_event_is_reported_when_it_names_its_document() {
    let w = world();
    let (m, _d, bind) = flipped(&w);
    let (s, _ds) = engine();
    let at = bind.stamp.hlc.wall_ms + 5;
    let named = SnapshotTombstone {
        collection: identity(),
        key: crate::docs::doc_key(&DocId::Int64(3)).unwrap(),
        stamp: Stamp::new(Hlc::new(at, 0), w.a.node_id(), w.a.epoch()),
        meta: None,
        id: Some(DocId::Int64(3)),
    };
    let unnamed = SnapshotTombstone {
        key: crate::docs::doc_key(&DocId::Int64(4)).unwrap(),
        stamp: Stamp::new(Hlc::new(at + 1, 0), w.a.node_id(), w.a.epoch()),
        id: None,
        ..named.clone()
    };

    apply(&m, &s, &page_of(&s, Vec::new(), vec![named.clone(), unnamed]));

    let held = records(&m);
    assert_eq!(held.len(), 1, "only the delete that names its document");
    assert_eq!((held[0].loss.loser, held[0].loss.image.clone()), (named.stamp, None));
    assert_eq!(held[0].entry.doc_id, Some(DocId::Int64(3)));
    assert_eq!(retained(&m).len(), 1);
}

/// Retention collects a kept version with the oplog entries of its stamp and no others.
#[test]
fn retention_collects_the_versions_at_or_below_what_it_collects() {
    let l = lowering();
    let (s, _ds) = engine();
    let low = write_to(&l.w, identity(), l.at + 150);
    let at = write_to(&l.w, identity(), l.at + 300);
    let just_above = write_to(&l.w, identity(), l.at + 301);
    let high = write_to(&l.w, identity(), l.at + 400);
    let page = page_of(
        &s,
        vec![doc_of(&low), doc_of(&at), doc_of(&just_above), doc_of(&high)],
        Vec::new(),
    );
    apply(&l.m, &s, &page);
    assert_eq!(retained(&l.m).len(), 4, "premise");
    let marker = crate::gone_arm_guard_tests::stamp_at(&l.w.a, l.at + 300);
    let txn = l.m.begin_write(crate::WriterHolder::Retention).unwrap();
    crate::out_retained::prune_through(&txn, marker.hlc).unwrap();
    txn.commit().unwrap();
    assert_eq!(
        retained(&l.m).iter().map(|e| e.stamp).collect::<Vec<_>>(),
        vec![just_above.stamp, high.stamp],
        "what is stamped at the horizon goes with it, and what is above it stays"
    );
}

/// The collector of the oplog prunes them in the transaction that records its horizon.
#[test]
fn the_oplog_collector_prunes_the_versions_beside_its_horizon() {
    let l = lowering();
    let (s, _ds) = engine();
    let low = write_to(&l.w, identity(), l.at + 150);
    apply(&l.m, &s, &page_of(&s, vec![doc_of(&low)], Vec::new()));
    assert_eq!(retained(&l.m).len(), 1, "premise");
    // an entry of the oplog above the version, which retention then collects
    let above = crate::gone_arm_guard_tests::everything(&l.m)
        .into_iter()
        .find(|e| e.stamp.hlc.wall_ms >= l.at + 200)
        .expect("the binding");
    l.m.remove_oplog_entries(&[crate::codec::oplog_key(&above.stamp).to_vec()]).unwrap();
    assert!(retained(&l.m).is_empty(), "the version at or below the horizon is collected");
}

/// A backup carries the versions, and a restore keeps them and judges them again: a restored member that gets a lowering event
/// reports what it kept. A damaged row is refused.
#[test]
fn a_backup_carries_the_versions_and_a_restore_judges_them_again() {
    let l = lowering();
    let (s, _ds) = engine();
    let between = write_to(&l.w, identity(), l.at + 150);
    apply(&l.m, &s, &page_of(&s, vec![doc_of(&between)], Vec::new()));
    let mut backup = Vec::new();
    l.m.backup_to(&mut backup, crate::WalkScope::Request).unwrap();
    let dest = tempfile::tempdir().unwrap();
    let path = dest.path().join("restored.redb");

    crate::backup::restore(&path, &mut backup.as_slice()).unwrap();

    let restored = Engine::open(&path).unwrap();
    assert_eq!(
        retained(&restored).iter().map(|e| e.stamp).collect::<Vec<_>>(),
        vec![between.stamp]
    );
    window(&restored, std::slice::from_ref(&bind_at(&l.w, l.at + 100)));
    assert_eq!(records(&restored).len(), 1, "judged again by the event the restored member takes");
    assert!(
        crate::out_retained::judge_row(&[0u8; 9], &[]).is_err(),
        "a row whose key is the wrong length does not judge"
    );
}

fn pull(from: &Engine, to: &Engine) {
    let mut progress = crate::SnapshotProgress::whole_database();
    while !progress.is_complete() {
        let page = from.snapshot_page(progress.after().cloned(), progress.scope()).unwrap();
        to.apply_snapshot_page(from.node_id(), &mut progress, &page).expect("the page applies");
    }
}

/// A member that holds a version that is not late to it carries it onward to a joiner that is judged by an earlier event: the joiner
/// reports it, which it could not have without the version.
#[test]
fn a_kept_version_is_carried_to_a_joiner_that_an_earlier_event_makes_late() {
    let l = lowering();
    let (s, _ds) = engine();
    let between = write_to(&l.w, identity(), l.at + 150);
    apply(&l.m, &s, &page_of(&s, vec![doc_of(&between)], Vec::new()));
    assert!(records(&l.m).is_empty(), "premise: not late to the sender");
    let (r, _dr) = unflipped(&l.w);
    window(&r, std::slice::from_ref(&bind_at(&l.w, l.at + 100)));
    assert!(records(&r).is_empty(), "premise: nothing late at the joiner yet");

    pull(&l.m, &r);

    let held = records(&r);
    assert_eq!(held.len(), 1, "the joiner reports the version");
    assert_eq!(held[0].loss.loser, between.stamp);
    assert_eq!(retained(&r).len(), 1, "and keeps it");
}

/// The entries the sender keeps as never applied that are writes to a buried physical ride the carry too, as its own history of the name.
#[test]
fn a_kept_entry_of_a_buried_physical_is_carried_to_a_joiner_that_an_earlier_event_makes_late() {
    let l = lowering();
    let between = write_to(&l.w, identity(), l.at + 150);
    window(&l.m, std::slice::from_ref(&between));
    assert!(records(&l.m).is_empty(), "premise: not late to the sender, and kept as history");
    let (r, _dr) = unflipped(&l.w);
    window(&r, std::slice::from_ref(&bind_at(&l.w, l.at + 100)));
    assert!(records(&r).is_empty(), "premise");

    pull(&l.m, &r);

    let held = records(&r);
    assert_eq!(held.len(), 1, "the joiner reports the entry");
    assert_eq!(held[0].loss.loser, between.stamp);
}

/// An entry this member keeps as never applied rides the carry only when it is a write to a physical a swap buried here: another
/// collection's history is not the joiner's to judge, and the page that would carry it is bounded.
#[test]
fn a_kept_entry_of_a_collection_no_swap_buried_does_not_ride_the_carry() {
    let l = lowering();
    let between = write_to(&l.w, identity(), l.at + 150);
    window(&l.m, std::slice::from_ref(&between));
    let gone = l.m.create_collection(DB, "gone").unwrap();
    l.m.insert(&gone, bson::doc! { "_id": 7 }).unwrap();
    l.m.drop_collection(DB, "gone").unwrap();
    let old = write_to(&l.w, gone.id, gone.created.wall_ms);
    window(&l.m, std::slice::from_ref(&old));
    let txn = l.m.db().begin_read().unwrap();
    let kept_as_never_applied = txn
        .open_table(crate::tables::OPLOG_UNAPPLIED)
        .unwrap()
        .get(crate::codec::oplog_key(&old.stamp).as_slice())
        .unwrap()
        .is_some();
    assert!(
        kept_as_never_applied,
        "premise: the write to the dropped collection is kept as never applied"
    );

    let mut rows = Vec::new();
    let mut used = 0;
    crate::out_retained::carry_kept_entries(&txn, None, usize::MAX / 2, &mut rows, &mut used, 0)
        .unwrap();

    let carried: Vec<Vec<u8>> = rows.into_iter().map(|(_, key, _)| key).collect();
    assert!(
        carried.contains(&crate::codec::oplog_key(&between.stamp).to_vec()),
        "premise: the entry of the buried physical rides it"
    );
    assert!(
        !carried.contains(&crate::codec::oplog_key(&old.stamp).to_vec()),
        "and the entry of the dropped collection does not"
    );
}

/// Neither a version nor an entry rides a page that is not within the grant: what the grant does not cover reaches the member on its
/// own route.
#[test]
fn a_version_the_grant_does_not_cover_is_not_this_pulls_to_bring() {
    let l = lowering();
    let (s, _ds) = engine();
    let between = write_to(&l.w, identity(), l.at + 150);
    apply(&l.m, &s, &page_of(&s, vec![doc_of(&between)], Vec::new()));
    let (r, _dr) = unflipped(&l.w);
    window(&r, std::slice::from_ref(&bind_at(&l.w, l.at + 100)));
    let version = retained(&l.m).remove(0);
    let none = kimmy_core::VersionVector::default();
    let txn = r.begin_write(crate::WriterHolder::Replication).unwrap();
    let wrote = crate::out_retained::merge_granted(&r, &txn, &[version], &none).unwrap();
    txn.commit().unwrap();
    assert!(!wrote);
    assert!(retained(&r).is_empty() && records(&r).is_empty());
}

/// A page's delete of a buried physical whose `_id` does not derive the tombstone's key. The site that stores a page's
/// tombstone (`record_bare_tombstone`) refuses to trust such an `_id`; the site that keeps and judges the late delete does not, and
/// mints a record for a document the delete is not of.
#[test]
fn a_page_delete_whose_id_is_not_its_keys_mints_no_record_for_another_document() {
    let w = world();
    let (m, _d, bind) = flipped(&w);
    let (s, _ds) = engine();
    let at = bind.stamp.hlc.wall_ms + 5;
    let mismatched = SnapshotTombstone {
        collection: identity(),
        key: crate::docs::doc_key(&DocId::Int64(3)).unwrap(),
        stamp: Stamp::new(Hlc::new(at, 0), w.a.node_id(), w.a.epoch()),
        meta: None,
        id: Some(DocId::Int64(4)),
    };

    apply(&m, &s, &page_of(&s, Vec::new(), vec![mismatched]));

    let named: Vec<_> = records(&m).into_iter().map(|r| r.entry.doc_id).collect();
    assert!(
        !named.contains(&Some(DocId::Int64(4))),
        "a record names document 4, which the page's delete (key of document 3) is not of: {named:?}"
    );
}

/// A later, lower event reads the kept versions of the physical only up to the stamp it judged against before. A kept row above that
/// stamp is never read: here it is damaged, so a read past the bound would fail the window.
#[test]
fn a_lower_event_never_reads_kept_versions_above_the_stamp_it_judged_before() {
    let w = world();
    let (m, _d) = crate::gone_arm_guard_tests::unflipped(&w);
    let (b, _db) = engine();
    let other = "orders.__stg.b1";
    let deadline = Hlc::new(crate::physical_now_ms() + 60_000, 0);
    b.create_stage(DB, other, kimmy_core::MergePolicy::Document, deadline).unwrap();
    let creation = crate::gone_arm_guard_tests::everything(&b)
        .into_iter()
        .find(|e| {
            e.kind == OpKind::CreateCollection
                && e.collection == kimmy_core::CollectionId::derive(DB, other)
        })
        .unwrap();
    window(&m, std::slice::from_ref(&creation));
    let at = crate::gone_arm_guard_tests::everything(&m)
        .iter()
        .map(|entry| entry.stamp.hlc.wall_ms)
        .max()
        .unwrap()
        + 5_000;
    let mut later = bind_at(&w, at + 200);
    later.stamp = Stamp::new(Hlc::new(at + 200, 0), b.node_id(), b.epoch());
    later.body = Some(
        bson::serialize_to_vec(&kimmy_core::CollectionBind {
            db: DB.into(),
            name: "orders".into(),
            physical: other.into(),
        })
        .unwrap(),
    );
    window(&m, std::slice::from_ref(&later));
    assert!(m.collection_dropped_at(identity()).unwrap().is_some(), "premise: buried");

    // a damaged kept row of the identity, stamped above the binding held (at + 200)
    let above = crate::gone_arm_guard_tests::stamp_at(&w.a, at + 900);
    {
        let txn = m.begin_write(crate::WriterHolder::Ddl).unwrap();
        txn.open_table(crate::tables::OUT_RETAINED_VERSIONS)
            .unwrap()
            .insert(crate::out_retained::key_of(identity(), &above).as_slice(), &[1u8, 2, 3][..])
            .unwrap();
        txn.commit().unwrap();
    }

    // the world's own binding, lower (at + 100): it judges what lies between the two bindings, and nothing above at + 200
    let lower = bind_at(&w, at + 100);
    let mut theirs = kimmy_core::VersionVector::default();
    theirs.observe(lower.stamp);
    let mine = m.witnessed_vector().unwrap();
    let result = m.apply_peer_window_into(
        &theirs,
        Some(&mine),
        std::slice::from_ref(&lower),
        crate::PeerWindow {
            scanned_to: lower.stamp.hlc,
            exhausted: true,
            passed_through: None,
            asked_partial: false,
        },
        &mut crate::SyncOutcome::default(),
    );
    assert!(
        result.is_ok(),
        "the lower event reads no kept row above the binding it held: {result:?}"
    );
}

/// Retention has collected the oplog through the binding and a little above it, as a member that ran a retention pass has.
fn collected_above_the_binding(
    m: &Engine,
    w: &crate::gone_arm_guard_tests::World,
    bind: &OplogEntry,
) {
    let txn = m.begin_write(crate::WriterHolder::Retention).unwrap();
    txn.open_table(crate::tables::META)
        .unwrap()
        .insert(
            crate::tables::META_OPLOG_COLLECTED_THROUGH,
            crate::codec::oplog_key(&Stamp::new(
                Hlc::new(bind.stamp.hlc.wall_ms + 1_000, 0),
                w.a.node_id(),
                w.a.epoch(),
            ))
            .as_slice(),
        )
        .unwrap();
    txn.commit().unwrap();
}

/// A page version of a buried physical stamped at or below what retention has already collected is not kept: the oplog entries of its
/// stamp are gone, and the next retention pass that collects anything would be the first to remove it.
#[test]
fn a_version_below_the_collected_horizon_is_not_kept() {
    let w = world();
    let (m, _d, bind) = flipped(&w);
    let (s, _ds) = engine();
    collected_above_the_binding(&m, &w, &bind);
    let old = write_to(&w, identity(), bind.stamp.hlc.wall_ms - 50);

    apply(&m, &s, &page_of(&s, vec![doc_of(&old)], Vec::new()));

    assert_eq!(retained(&m).len(), 0, "a version at or below what retention collected is kept");
}

/// It is still judged once: a write above the event that is also below the collected horizon is a late write, and is reported.
#[test]
fn a_version_below_the_collected_horizon_is_still_judged_once() {
    let w = world();
    let (m, _d, bind) = flipped(&w);
    let (s, _ds) = engine();
    collected_above_the_binding(&m, &w, &bind);
    let late = write_to(&w, identity(), bind.stamp.hlc.wall_ms + 5);

    apply(&m, &s, &page_of(&s, vec![doc_of(&late)], Vec::new()));

    assert_eq!(retained(&m).len(), 0, "not kept");
    assert_eq!(records(&m).len(), 1, "and reported");
}

/// The entries this member keeps as never applied that are writes to a buried physical: three versions below the binding, each kept.
fn three_kept_entries(l: &Lowering) -> Vec<OplogEntry> {
    let kept: Vec<OplogEntry> =
        (150..153).map(|ms| write_to(&l.w, identity(), l.at + ms)).collect();
    for entry in &kept {
        window(&l.m, std::slice::from_ref(entry));
    }
    kept
}

/// A page's carry reads at most 4096 rows of the entries kept as never applied, wanted or not, and names the last one it read: a log
/// with more unrelated entries than that before the entries of a buried physical carries none of them on the first page, and all of
/// them on the next.
#[test]
fn a_page_reads_at_most_4096_kept_entries_and_the_next_page_goes_on_from_the_last() {
    const CAP: usize = 4096;
    // more unrelated entries than a page reads, stamped before the kept ones: writes to a collection whose drop came later, kept as
    // history
    let l = lowering_after(|m, w| {
        let gone = m.create_collection(DB, "gone").unwrap();
        let history: Vec<OplogEntry> = (0..CAP as u16 + 64)
            .map(|i| {
                let mut old = write_to(w, gone.id, gone.created.wall_ms + 1);
                old.stamp =
                    Stamp::new(Hlc::new(gone.created.wall_ms + 1, i), w.a.node_id(), w.a.epoch());
                old
            })
            .collect();
        let dropped = crate::engine::ddl_entry(
            crate::gone_arm_guard_tests::stamp_at(&w.a, gone.created.wall_ms + 2),
            OpKind::DropCollection,
            gone.id,
            &kimmy_core::CollectionRef::new(DB, "gone"),
        )
        .unwrap();
        window(m, std::slice::from_ref(&dropped));
        window(m, &history);
    });
    let kept = three_kept_entries(&l);
    let txn = l.m.db().begin_read().unwrap();
    let kept_as_never_applied =
        redb::ReadableTableMetadata::len(&txn.open_table(crate::tables::OPLOG_UNAPPLIED).unwrap())
            .unwrap();
    assert!(
        kept_as_never_applied > (CAP + kept.len()) as u64,
        "premise: more entries precede the kept ones than a page reads"
    );

    let mut first = Vec::new();
    let mut used = 0;
    let cursor = crate::out_retained::carry_kept_entries(
        &txn,
        None,
        usize::MAX / 2,
        &mut first,
        &mut used,
        0,
    )
    .unwrap()
    .expect("the page stopped at what it read");
    assert!(first.is_empty(), "the first page carries none of the entries of the buried physical");
    assert_eq!(cursor.0, crate::snapshot::CARRY_OUT_KEPT_ENTRY);

    let mut next = Vec::new();
    let end = crate::out_retained::carry_kept_entries(
        &txn,
        Some(cursor.1.as_slice()),
        usize::MAX / 2,
        &mut next,
        &mut used,
        0,
    )
    .unwrap();
    assert!(end.is_none(), "the next page reads the rest");
    let carried: Vec<Vec<u8>> = next.into_iter().map(|(_, key, _)| key).collect();
    let wanted: Vec<Vec<u8>> =
        kept.iter().map(|entry| crate::codec::oplog_key(&entry.stamp).to_vec()).collect();
    assert_eq!(carried, wanted, "and carries each of them");
}

/// A carry cut by a page's room names the last row it took, so that the next page begins after that row and every row arrives once.
#[test]
fn a_room_that_cuts_the_kept_entries_carry_loses_no_row_and_repeats_none() {
    let l = lowering();
    let kept = three_kept_entries(&l);
    let txn = l.m.db().begin_read().unwrap();
    let mut arrived: Vec<Vec<u8>> = Vec::new();
    let mut from: Option<Vec<u8>> = None;
    for _ in 0..10 {
        let (mut rows, mut used) = (Vec::new(), 0);
        let cut = crate::out_retained::carry_kept_entries(
            &txn,
            from.as_deref(),
            1,
            &mut rows,
            &mut used,
            0,
        )
        .unwrap();
        arrived.extend(rows.into_iter().map(|(_, key, _)| key));
        match cut {
            Some((_, cursor)) => from = Some(cursor),
            None => break,
        }
    }
    let wanted: Vec<Vec<u8>> =
        kept.iter().map(|entry| crate::codec::oplog_key(&entry.stamp).to_vec()).collect();
    assert_eq!(arrived, wanted, "every kept entry arrives once, in order, over pages of one row");
}

/// The same for the kept versions a page carries from their table.
#[test]
fn a_room_that_cuts_the_kept_versions_carry_loses_no_row_and_repeats_none() {
    let l = lowering();
    let (s, _ds) = engine();
    let versions: Vec<OplogEntry> =
        (150..153).map(|ms| write_to(&l.w, identity(), l.at + ms)).collect();
    apply(&l.m, &s, &page_of(&s, versions.iter().map(doc_of).collect(), Vec::new()));
    assert_eq!(retained(&l.m).len(), 3, "premise");
    let txn = l.m.db().begin_read().unwrap();
    let mut arrived: Vec<Vec<u8>> = Vec::new();
    let mut from: Option<Vec<u8>> = None;
    for _ in 0..10 {
        let (mut rows, mut used) = (Vec::new(), 0);
        let cut =
            crate::out_retained::carry_retained(&txn, from.as_deref(), 1, &mut rows, &mut used, 0)
                .unwrap();
        arrived.extend(rows.into_iter().map(|(_, key, _)| key));
        match cut {
            Some((_, cursor)) => from = Some(cursor),
            None => break,
        }
    }
    let wanted: Vec<Vec<u8>> = versions
        .iter()
        .map(|entry| crate::out_retained::key_of(identity(), &entry.stamp).to_vec())
        .collect();
    assert_eq!(arrived, wanted, "every kept version arrives once, in order, over pages of one row");
}

/// The versions earlier pages of a pull staged are merged at the grant a chunk at a time, not all at once: a joiner pulling the kept
/// versions of a late load holds one chunk of them in memory, and every one is judged and kept.
#[test]
fn a_grant_merges_the_versions_earlier_pages_staged_a_chunk_at_a_time() {
    const CHUNK: usize = 2;
    let l = lowering();
    let (s, _ds) = engine();
    let versions: Vec<OplogEntry> =
        (150..158).map(|ms| write_to(&l.w, identity(), l.at + ms)).collect();
    apply(&l.m, &s, &page_of(&s, versions.iter().map(doc_of).collect(), Vec::new()));
    assert_eq!(retained(&l.m).len(), versions.len(), "premise");
    let (r, _dr) = unflipped(&l.w);
    window(&r, std::slice::from_ref(&bind_at(&l.w, l.at + 100)));
    l.m.set_snapshot_room_for_test(Some(900));
    r.set_register_apply_chunk_for_test(Some(CHUNK));
    let mut pages = 0;
    let mut progress = crate::SnapshotProgress::whole_database();
    while !progress.is_complete() {
        let page = l.m.snapshot_page(progress.after().cloned(), progress.scope()).unwrap();
        r.apply_snapshot_page(l.m.node_id(), &mut progress, &page).expect("the page applies");
        pages += 1;
    }
    assert!(
        pages > 2,
        "premise: the room makes the carry several pages, so earlier pages stage rows"
    );

    let chunks = r.take_staged_version_chunks_for_test();
    assert!(chunks.len() >= 2, "the staged versions are read in more than one chunk: {chunks:?}");
    assert!(
        chunks.iter().all(|rows| *rows <= CHUNK),
        "no chunk holds more than the chunk size: {chunks:?}"
    );
    assert_eq!(retained(&r).len(), versions.len(), "every version is kept");
    assert_eq!(records(&r).len(), versions.len(), "and judged: each is a late write to the joiner");
}
