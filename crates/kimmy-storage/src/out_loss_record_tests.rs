//! A swap's loss record on one member (ADR-272, decision 8): its mint, its collapse by key, its position, and its entry into the
//! member's state, told once by an `OutReplaced` observation of the member's own.
//!
//! A record is minted under this member's origin in the transaction that found the late write, and counted once that transaction
//! commits. A member mints no record it holds in effect or holds until its physical is buried. A replicated record takes effect only in
//! position: in a window it enters the state (or waits for its physical's burial); ahead of its position it is appended as information
//! and suppresses nothing until a window or a grant releases it, which enters it; a route that holds its entry out of position refuses
//! it by name. A record enters the state in effect only once the register here knows its physical and that physical is buried here, or
//! was never alive here: in the burial's own transaction, in the settle pass of a name whose physical the register comes to know, and
//! again at an open that is not halted.

use bson::doc;
use kimmy_core::{CollectionId, DocId, Epoch, Hlc, NodeId, OpKind, OplogEntry, OutLoss, Stamp};
use redb::{ReadableDatabase, ReadableTable};

use crate::engine::Position;
use crate::gone_arm_guard_tests::{everything, window};
use crate::out_loss::{Carried, Record};
use crate::{Engine, WriterHolder};

pub(crate) const DB: &str = "app";
pub(crate) const NAME: &str = "orders";
const STAGE: &str = "orders.__stg.a1";

pub(crate) fn engine_at(path: &std::path::Path) -> Engine {
    Engine::open(&path.join("kimmy.redb")).unwrap()
}

pub(crate) fn engine() -> (Engine, tempfile::TempDir) {
    let dir = tempfile::tempdir().unwrap();
    (engine_at(dir.path()), dir)
}

pub(crate) fn identity() -> CollectionId {
    CollectionId::derive(DB, NAME)
}

/// The stamp of a lost write, from an origin none of the members here is.
pub(crate) fn lost(wall_ms: u64) -> Stamp {
    Stamp::new(Hlc::new(wall_ms, 0), NodeId::from_bytes([3; 16]), Epoch::ZERO)
}

/// The record of the write stamped `loser`, addressed to `physical`, of `app.orders`.
pub(crate) fn loss(physical: CollectionId, loser: Stamp) -> OutLoss {
    OutLoss {
        db: DB.into(),
        name: NAME.into(),
        physical,
        loser,
        image: Some(bson::serialize_to_vec(&doc! { "_id": 7i64, "v": "late" }).unwrap()),
        cut: false,
        cell: None,
    }
}

/// `e` mints the record of `found` for document 7 in a transaction of its own, which commits.
pub(crate) fn mint(e: &Engine, found: OutLoss) -> Option<OplogEntry> {
    let txn = e.begin_write(WriterHolder::Replication).unwrap();
    let minted = e.mint_out_loss_in_txn(&txn, &DocId::Int64(7), found).unwrap();
    txn.commit().unwrap();
    minted
}

/// Every entry of `e`'s oplog, its own observations included (a peer is served none of them).
pub(crate) fn oplog(e: &Engine) -> Vec<OplogEntry> {
    let txn = e.db().begin_read().unwrap();
    let table = txn.open_table(crate::tables::OPLOG).unwrap();
    table
        .iter()
        .unwrap()
        .map(|row| {
            let (key, value) = row.unwrap();
            crate::codec::decode_oplog_entry(key.value(), value.value()).unwrap()
        })
        .collect()
}

pub(crate) fn of_kind(e: &Engine, kind: OpKind) -> Vec<OplogEntry> {
    oplog(e).into_iter().filter(|entry| entry.kind == kind).collect()
}

/// The records `e` holds in `which`, each row judged.
pub(crate) fn rows(e: &Engine, which: Carried) -> Vec<Record> {
    let txn = e.db().begin_read().unwrap();
    crate::out_loss::carried_rows(&txn, which)
        .unwrap()
        .into_iter()
        .map(|(key, value)| match which {
            Carried::Records => crate::out_loss::judge_row(&key, &value).unwrap(),
            Carried::Pending => crate::out_loss::judge_pending_row(&key, &value).unwrap(),
        })
        .collect()
}

/// `kimmy_out_loss_records_total{kind="late_write"}` on `e`.
pub(crate) fn late_writes(e: &Engine) -> u64 {
    e.out_loss_records().into_iter().find(|(kind, _)| *kind == "late_write").unwrap().1
}

/// The observation `e` wrote for each record that entered its state, as (document, body).
pub(crate) fn told(e: &Engine) -> Vec<(Option<DocId>, Option<Vec<u8>>)> {
    of_kind(e, OpKind::OutReplaced).into_iter().map(|entry| (entry.doc_id, entry.body)).collect()
}

/// A member that holds `orders` with document 7 in it: the identity is alive here.
pub(crate) fn holding_orders() -> (Engine, tempfile::TempDir) {
    let (e, dir) = engine();
    let orders = e.create_collection(DB, NAME).unwrap();
    e.insert(&orders, doc! { "_id": 7i64, "v": "kept" }).unwrap();
    (e, dir)
}

/// A late write found here mints one record: under this member's origin, keyed by the name, the document and the lost write, with the
/// body it was found with. It enters this member's state at once (its physical is not alive here), told by exactly one observation of
/// this member's own, and `kimmy_out_loss_records_total{kind="late_write"}` moves by one when the finding transaction commits, not
/// before. Another lost write of the same document is a record of its own.
#[test]
fn a_late_write_found_here_mints_one_record_in_effect_told_once_and_counted_at_the_commit() {
    let (a, _da) = engine();
    let found = loss(identity(), lost(50));
    let txn = a.begin_write(WriterHolder::Replication).unwrap();
    let minted = a
        .mint_out_loss_in_txn(&txn, &DocId::Int64(7), found.clone())
        .unwrap()
        .expect("a record is minted");
    assert_eq!(late_writes(&a), 0, "counted when the transaction commits, and not before");
    txn.commit().unwrap();
    assert_eq!(late_writes(&a), 1, "counted once the transaction commits");

    assert_eq!(minted.kind, OpKind::OutLossRecord);
    assert_eq!(minted.stamp.origin(), a.origin(), "minted under this member's origin");
    assert_eq!((minted.collection, minted.doc_id.clone()), (identity(), Some(DocId::Int64(7))));
    let body: OutLoss = bson::deserialize_from_slice(minted.body.as_deref().unwrap()).unwrap();
    assert_eq!(body, found, "the body is the record as found");
    assert!(everything(&a).contains(&minted), "the record's entry is served to a peer");

    let held = rows(&a, Carried::Records);
    assert_eq!(
        held,
        vec![Record::of_entry(&minted).unwrap()],
        "one record in effect, keyed by its entry's body"
    );
    assert!(rows(&a, Carried::Pending).is_empty());
    let observed = of_kind(&a, OpKind::OutReplaced);
    assert_eq!(observed.len(), 1, "exactly one observation");
    assert_eq!(
        (observed[0].collection, &observed[0].doc_id, &observed[0].body),
        (identity(), &minted.doc_id, &minted.body),
        "it names the record's name and document, and carries its body"
    );
    assert_eq!(observed[0].stamp.origin(), a.origin());
    assert!(observed[0].stamp > minted.stamp, "minted after the record");
    assert!(!everything(&a).contains(&observed[0]), "an observation is never served to a peer");

    let other = mint(&a, loss(identity(), lost(51))).expect("another lost write is another record");
    assert_eq!(rows(&a, Carried::Records).len(), 2);
    assert_eq!(told(&a).len(), 2);
    assert_eq!(late_writes(&a), 2);
    assert_ne!(Record::of_entry(&other).unwrap().key, held[0].key);
}

/// Paired, under `coalesced` durability: the commit of a finding transaction that minted a record flushes on its own, as every swap
/// mint's does; one whose mint was suppressed (the record is held) waits at the barrier as any commit does.
#[test]
fn a_finding_transaction_that_minted_a_record_commits_with_its_own_flush() {
    let (a, _da) = engine();
    a.set_durability(crate::DurabilityClass::Coalesced, std::time::Duration::from_millis(20));
    let (grouped, flushes) = (a.grouped_commits(), a.fsyncs());
    assert!(mint(&a, loss(identity(), lost(50))).is_some());
    assert_eq!(a.grouped_commits(), grouped, "the mint's commit did not wait at the barrier");
    assert_eq!(a.fsyncs(), flushes + 1, "it flushed on its own");
    assert!(mint(&a, loss(identity(), lost(50))).is_none(), "premise: held, so not minted again");
    assert_eq!(
        a.grouped_commits(),
        grouped + 1,
        "a commit that minted nothing waits at the barrier"
    );
}

/// Two members that find the same late write each mint a record of it; once each holds the other's in a window, each holds one record
/// of that key in effect, of the same body, told once, and each serves a record of that key.
#[test]
fn two_members_that_find_one_late_write_hold_one_record_of_it_each() {
    let (a, _da) = engine();
    let (b, _db) = engine();
    let from_a = mint(&a, loss(identity(), lost(50))).unwrap();
    let from_b = mint(&b, loss(identity(), lost(50))).unwrap();
    window(&a, std::slice::from_ref(&from_b));
    window(&b, std::slice::from_ref(&from_a));
    for (member, e) in [("a", &a), ("b", &b)] {
        let held = rows(e, Carried::Records);
        assert_eq!(held.len(), 1, "{member}: one record in effect");
        assert_eq!(held[0].key, Record::of_entry(&from_a).unwrap().key, "{member}");
        assert_eq!(held[0].loss, loss(identity(), lost(50)), "{member}: the same body");
        assert_eq!(told(e).len(), 1, "{member}: told once");
        let served: Vec<OplogEntry> =
            everything(e).into_iter().filter(|x| x.kind == OpKind::OutLossRecord).collect();
        assert_eq!(served.len(), 2, "{member}: both members' entries are served on");
    }
}

/// A record that reaches this member in a window enters its state and suppresses its own mint of that key: the late write found after
/// it mints nothing, and nothing is counted.
#[test]
fn a_record_taken_in_a_window_suppresses_this_members_own_mint() {
    let (a, _da) = engine();
    let (b, _db) = engine();
    let from_a = mint(&a, loss(identity(), lost(50))).unwrap();
    window(&b, std::slice::from_ref(&from_a));
    assert_eq!(rows(&b, Carried::Records), vec![Record::of_entry(&from_a).unwrap()]);
    assert_eq!(told(&b).len(), 1, "the record entered b's state, told by b's own observation");
    assert!(mint(&b, loss(identity(), lost(50))).is_none(), "b mints no record it holds in effect");
    assert_eq!(
        of_kind(&b, OpKind::OutLossRecord),
        vec![from_a],
        "b's oplog holds a's record alone"
    );
    assert_eq!(late_writes(&b), 0);
    assert_eq!(told(&b).len(), 1);
}

/// A record known only ahead of its position is information: appended, not in this member's state, and no suppression, so the member
/// mints its own. When a window releases the first one, the two collapse to one key in effect, told once.
#[test]
fn a_record_ahead_of_its_position_does_not_suppress_and_collapses_when_released() {
    let (a, _da) = engine();
    let (b, _db) = engine();
    let from_a = mint(&a, loss(identity(), lost(50))).unwrap();
    b.apply_batch(std::slice::from_ref(&from_a)).unwrap();
    assert_eq!(of_kind(&b, OpKind::OutLossRecord), vec![from_a.clone()], "appended as information");
    assert!(rows(&b, Carried::Records).is_empty() && rows(&b, Carried::Pending).is_empty());
    assert!(told(&b).is_empty(), "information is not told");
    let own = mint(&b, loss(identity(), lost(50))).expect("information does not suppress the mint");
    assert_eq!(late_writes(&b), 1);
    window(&b, std::slice::from_ref(&from_a));
    let held = rows(&b, Carried::Records);
    assert_eq!(held.len(), 1, "one key in effect");
    assert_eq!(held[0], Record::of_entry(&own).unwrap(), "the record that entered first stays");
    assert_eq!(told(&b).len(), 1, "told once");
    assert_eq!(of_kind(&b, OpKind::OutLossRecord).len(), 2, "both entries are held");
}

/// A route that holds its entry out of position never delivers a record (decision 13): it is refused by name, and nothing is appended.
#[test]
fn a_route_that_holds_its_entry_refuses_a_record_by_name() {
    let (a, _da) = engine();
    let (b, _db) = engine();
    let from_a = mint(&a, loss(identity(), lost(50))).unwrap();
    match b.apply_out_loss_entry(&from_a, Position::Hold) {
        Err(crate::StorageError::Corrupt(why)) => {
            assert!(why.contains("holds its entry out of position"), "{why}")
        }
        other => panic!("expected a refusal by name, got {other:?}"),
    }
    assert!(of_kind(&b, OpKind::OutLossRecord).is_empty(), "nothing was appended");
    assert!(rows(&b, Carried::Records).is_empty() && rows(&b, Carried::Pending).is_empty());
}

/// A record taken in a window whose physical is alive here is held until that physical is buried here: not in effect and not told.
/// The burial puts it in effect, told by exactly one observation; the record taken again later changes nothing.
#[test]
fn a_record_of_a_physical_alive_here_waits_for_its_burial_and_is_told_once() {
    let (a, _da) = engine();
    let (b, _db) = holding_orders();
    let from_a = mint(&a, loss(identity(), lost(50))).unwrap();
    window(&b, std::slice::from_ref(&from_a));
    let record = Record::of_entry(&from_a).unwrap();
    assert_eq!(
        rows(&b, Carried::Pending),
        vec![record.clone()],
        "held until its physical is buried"
    );
    assert!(rows(&b, Carried::Records).is_empty(), "not in effect");
    assert!(told(&b).is_empty(), "not told");

    assert!(b.drop_collection(DB, NAME).unwrap(), "premise: the identity is buried here");
    assert_eq!(rows(&b, Carried::Records), vec![record], "in effect at the burial");
    assert!(rows(&b, Carried::Pending).is_empty());
    assert_eq!(told(&b), vec![(from_a.doc_id.clone(), from_a.body.clone())], "told once");

    window(&b, std::slice::from_ref(&from_a));
    assert_eq!(told(&b).len(), 1, "taken again, told no more");
}

/// The same, for a stage the register buries: the record of a write addressed to the stage waits for the stage's burial, made by its
/// creator's abandon, and enters this member's state in that transaction.
#[test]
fn a_record_of_a_stage_enters_the_state_when_the_register_buries_the_stage() {
    let (a, _da) = engine();
    let (b, _db) = holding_orders();
    b.create_stage(
        DB,
        STAGE,
        kimmy_core::MergePolicy::Document,
        Hlc::new(crate::physical_now_ms() + 60_000, 0),
    )
    .unwrap();
    let from_a = mint(&a, loss(CollectionId::derive(DB, STAGE), lost(50))).unwrap();
    window(&b, std::slice::from_ref(&from_a));
    assert_eq!(rows(&b, Carried::Pending).len(), 1, "the stage is alive here");
    assert!(
        b.abandon_stage_of_this_origin(DB, STAGE, &|| true).unwrap(),
        "premise: the stage is buried"
    );
    assert_eq!(rows(&b, Carried::Records), vec![Record::of_entry(&from_a).unwrap()]);
    assert!(rows(&b, Carried::Pending).is_empty());
    assert_eq!(told(&b).len(), 1);
}

/// A record held until its physical's burial is not minted again: the late write found here while it waits mints nothing.
#[test]
fn a_record_waiting_for_its_burial_is_not_minted_again() {
    let (a, _da) = engine();
    let (b, _db) = holding_orders();
    let from_a = mint(&a, loss(identity(), lost(50))).unwrap();
    window(&b, std::slice::from_ref(&from_a));
    assert_eq!(rows(&b, Carried::Pending).len(), 1, "premise: the record waits");
    assert!(mint(&b, loss(identity(), lost(50))).is_none(), "not minted again");
    assert_eq!(of_kind(&b, OpKind::OutLossRecord), vec![from_a]);
    assert_eq!(late_writes(&b), 0);
    assert!(told(&b).is_empty());
}

/// The record is minted in the transaction that found the late write: when that transaction does not commit, there is no record, no
/// entry, no observation and no count.
#[test]
fn a_finding_transaction_that_does_not_commit_leaves_no_record() {
    let (a, _da) = engine();
    let txn = a.begin_write(WriterHolder::Replication).unwrap();
    let minted =
        a.mint_out_loss_in_txn(&txn, &DocId::Int64(7), loss(identity(), lost(50))).unwrap();
    let key = Record::of_entry(&minted.expect("minted in the transaction")).unwrap().key;
    assert!(
        crate::out_loss::holds_in_effect(&txn, &key).unwrap(),
        "premise: in effect in the transaction"
    );
    txn.abort().unwrap();
    assert!(rows(&a, Carried::Records).is_empty());
    assert!(of_kind(&a, OpKind::OutLossRecord).is_empty(), "no entry");
    assert!(told(&a).is_empty(), "no observation");
    assert_eq!(late_writes(&a), 0, "no count");
}

/// A waiting record enters the state in the burial's own transaction: the burial's transaction holds it in effect, and when that
/// transaction does not commit, the record still waits, untold, and the physical stands.
#[test]
fn a_burial_that_does_not_commit_puts_no_record_in_effect() {
    let (a, _da) = engine();
    let (b, _db) = holding_orders();
    let from_a = mint(&a, loss(identity(), lost(50))).unwrap();
    window(&b, std::slice::from_ref(&from_a));
    let record = Record::of_entry(&from_a).unwrap();
    let meta = b.get_collection(DB, NAME).unwrap();
    let txn = b.begin_write(WriterHolder::Ddl).unwrap();
    b.bury_standing_in_txn(&txn, DB, NAME, meta, Vec::new(), None, crate::ended_marks::Cause::Drop)
        .unwrap();
    assert!(
        crate::out_loss::holds_in_effect(&txn, &record.key).unwrap(),
        "in effect in the burial's transaction"
    );
    txn.abort().unwrap();
    assert_eq!(rows(&b, Carried::Pending), vec![record], "it still waits");
    assert!(rows(&b, Carried::Records).is_empty());
    assert!(told(&b).is_empty());
    assert!(b.get_collection(DB, NAME).is_ok(), "premise: the burial did not land");
}

/// Paired: an open puts in effect a waiting record whose physical the register here knows and is not alive here, told once, however
/// often the store is opened; a waiting record whose physical is alive here, or not known here, still waits.
#[test]
fn an_open_puts_in_effect_a_waiting_record_whose_physical_is_buried() {
    let dir = tempfile::tempdir().unwrap();
    let gone =
        Record::of_entry(&record_entry(100, CollectionId::derive(DB, STAGE), lost(50))).unwrap();
    let alive = Record::of_entry(&record_entry(101, identity(), lost(51))).unwrap();
    let unknown = Record::of_entry(&record_entry(
        102,
        CollectionId::derive(DB, "orders.__stg.unknown"),
        lost(52),
    ))
    .unwrap();
    {
        let e = engine_at(dir.path());
        let orders = e.create_collection(DB, NAME).unwrap();
        e.insert(&orders, doc! { "_id": 7i64 }).unwrap();
        stage_made_and_buried(&e);
        for record in [&gone, &alive, &unknown] {
            hold_waiting(&e, record);
        }
    }
    for open in 0..2 {
        let e = engine_at(dir.path());
        assert_eq!(rows(&e, Carried::Records), vec![gone.clone()], "open {open}");
        let mut waiting = vec![alive.clone(), unknown.clone()];
        waiting.sort_by_key(|record| record.pending_key());
        assert_eq!(
            rows(&e, Carried::Pending),
            waiting,
            "open {open}: alive here, or not known here"
        );
        assert_eq!(
            told(&e),
            vec![(gone.entry.doc_id.clone(), gone.entry.body.clone())],
            "open {open}: told once"
        );
    }
}

/// A whole-database pull of `from` into `to`, page by page until it completes.
pub(crate) fn pull(from: &Engine, to: &Engine) {
    let mut progress = crate::SnapshotProgress::whole_database();
    while !progress.is_complete() {
        let page = from.snapshot_page(progress.after().cloned(), progress.scope()).unwrap();
        to.apply_snapshot_page(from.node_id(), &mut progress, &page).expect("the page applies");
    }
}

/// Whether `e` holds the entry stamped `stamp` under a held mark (`OPLOG_HELD`).
pub(crate) fn marked(e: &Engine, stamp: &Stamp) -> bool {
    let txn = e.db().begin_read().unwrap();
    txn.open_table(crate::tables::OPLOG_HELD)
        .unwrap()
        .get(crate::codec::oplog_key(stamp).as_slice())
        .unwrap()
        .is_some()
}

/// The records `e` holds in `which`, as two members' tables are compared: each record's key and body, and not the entry it came in.
pub(crate) fn table(
    e: &Engine,
    which: Carried,
) -> Vec<([u8; crate::out_loss::RECORD_KEY_LEN], OutLoss)> {
    rows(e, which).into_iter().map(|record| (record.key, record.loss)).collect()
}

/// Paired with the join row of `out_loss_tests`: a record that waits at the sender for its physical's burial reaches a joiner, which
/// judges its own physical (alive there too, so it waits). Once both bury the physical, both hold it in effect, told once each, and
/// their tables are equal.
#[test]
fn a_record_waiting_at_the_sender_reaches_a_joiner_and_both_put_it_in_effect_at_the_burial() {
    let (a, _da) = engine();
    let (s, _ds) = holding_orders();
    let from_a = mint(&a, loss(identity(), lost(50))).unwrap();
    window(&s, std::slice::from_ref(&from_a));
    assert_eq!(rows(&s, Carried::Pending).len(), 1, "premise: the record waits at the sender");
    let (r, _dr) = engine();
    pull(&s, &r);
    assert!(
        r.version_vector().unwrap().get(from_a.stamp.origin()) >= from_a.stamp.hlc,
        "premise: the joiner covers the record's entry"
    );
    assert!(of_kind(&r, OpKind::OutLossRecord).is_empty(), "premise: it never received the entry");
    assert_eq!(table(&r, Carried::Pending), table(&s, Carried::Pending), "it waits at the joiner");
    assert!(told(&r).is_empty());
    assert!(s.drop_collection(DB, NAME).unwrap());
    assert!(r.drop_collection(DB, NAME).unwrap());
    assert_eq!(table(&s, Carried::Records).len(), 1, "the sender holds it in effect");
    assert_eq!(table(&r, Carried::Records), table(&s, Carried::Records), "and so does the joiner");
    assert!(rows(&r, Carried::Pending).is_empty());
    assert_eq!(told(&r).len(), 1);
}

/// A record this member holds only as information enters its state when a grant covers its entry: the pull's grant releases the mark,
/// and the record waits for its physical's burial here as one taken in a window would. A re-delivery changes nothing, and once both
/// members bury the physical their tables are equal.
#[test]
fn information_released_by_a_grant_is_entered() {
    let (a, _da) = engine();
    let (s, _ds) = holding_orders();
    let from_a = mint(&a, loss(identity(), lost(50))).unwrap();
    window(&s, std::slice::from_ref(&from_a));
    let (r, _dr) = engine();
    r.apply_batch(std::slice::from_ref(&from_a)).unwrap();
    assert!(marked(&r, &from_a.stamp), "premise: information under a mark");
    pull(&s, &r);
    assert!(!marked(&r, &from_a.stamp), "the grant released the mark");
    assert_eq!(table(&r, Carried::Pending), table(&s, Carried::Pending), "and the record waits");
    window(&r, std::slice::from_ref(&from_a));
    assert!(s.drop_collection(DB, NAME).unwrap());
    assert!(r.drop_collection(DB, NAME).unwrap());
    assert_eq!(table(&s, Carried::Records).len(), 1);
    assert_eq!(table(&r, Carried::Records), table(&s, Carried::Records));
    assert_eq!(told(&r).len(), 1, "told once");
}

/// The same with no carry: a grant absorbed on its own that covers information enters it, in effect here (its physical was never
/// alive here) and told once, without this member minting its own.
#[test]
fn information_a_grant_covers_enters_the_state_told_once() {
    let (a, _da) = engine();
    let from_a = mint(&a, loss(identity(), lost(50))).unwrap();
    let (r, _dr) = engine();
    r.apply_batch(std::slice::from_ref(&from_a)).unwrap();
    assert!(marked(&r, &from_a.stamp), "premise: information under a mark");
    let mut granted = kimmy_core::VersionVector::default();
    granted.observe(from_a.stamp);
    r.absorb_version_vector(&granted).unwrap();
    assert!(!marked(&r, &from_a.stamp), "the grant released the mark");
    assert_eq!(rows(&r, Carried::Records), vec![Record::of_entry(&from_a).unwrap()]);
    assert_eq!(told(&r), vec![(from_a.doc_id.clone(), from_a.body.clone())]);
    assert_eq!(of_kind(&r, OpKind::OutLossRecord), vec![from_a], "no record of this member's own");
    assert_eq!(late_writes(&r), 0);
}

/// Information a window releases enters this member's state, told once, without this member minting its own; the window that brings
/// it again changes nothing.
#[test]
fn information_a_window_releases_enters_told_once_without_a_mint_of_this_members_own() {
    let (a, _da) = engine();
    let from_a = mint(&a, loss(identity(), lost(50))).unwrap();
    let (b, _db) = engine();
    b.apply_batch(std::slice::from_ref(&from_a)).unwrap();
    window(&b, std::slice::from_ref(&from_a));
    assert!(!marked(&b, &from_a.stamp), "the window released the mark");
    assert_eq!(rows(&b, Carried::Records), vec![Record::of_entry(&from_a).unwrap()]);
    assert_eq!(told(&b), vec![(from_a.doc_id.clone(), from_a.body.clone())], "told once");
    assert_eq!(of_kind(&b, OpKind::OutLossRecord), vec![from_a.clone()], "no record of b's own");
    assert_eq!(late_writes(&b), 0);
    window(&b, std::slice::from_ref(&from_a));
    assert_eq!(told(&b).len(), 1);
}

/// A record with no window behind it is held under a mark and does not raise the vector this member serves from.
#[test]
fn information_is_marked_held_and_raises_no_vector() {
    let (a, _da) = engine();
    let from_a = mint(&a, loss(identity(), lost(50))).unwrap();
    let (b, _db) = engine();
    b.apply_batch(std::slice::from_ref(&from_a)).unwrap();
    assert!(marked(&b, &from_a.stamp), "held under a mark");
    assert!(
        b.version_vector().unwrap().get(from_a.stamp.origin()) < from_a.stamp.hlc,
        "the vector it serves from is not raised over it"
    );
}

/// A window that finds a record's entry held and unmarked, and the record in no table here (its mark was released without entering it),
/// enters it, told once; one held in a table already is left.
#[test]
fn a_window_that_finds_a_record_held_and_unmarked_enters_it() {
    let (a, _da) = engine();
    let from_a = mint(&a, loss(identity(), lost(50))).unwrap();
    let (b, _db) = engine();
    b.apply_batch(std::slice::from_ref(&from_a)).unwrap();
    release_without_entering(&b, &from_a.stamp);
    assert!(!marked(&b, &from_a.stamp) && rows(&b, Carried::Records).is_empty(), "premise");
    window(&b, std::slice::from_ref(&from_a));
    assert_eq!(rows(&b, Carried::Records), vec![Record::of_entry(&from_a).unwrap()]);
    assert_eq!(told(&b).len(), 1);
    window(&b, std::slice::from_ref(&from_a));
    assert_eq!(told(&b).len(), 1, "taken again, told no more");
}

/// `e` releases the mark on the entry stamped `stamp` and raises its vectors over it, as a grant released a record's mark before it
/// entered the record: a store such a release left behind.
fn release_without_entering(e: &Engine, stamp: &Stamp) {
    let txn = e.begin_write(WriterHolder::Replication).unwrap();
    txn.open_table(crate::tables::OPLOG_HELD)
        .unwrap()
        .remove(crate::codec::oplog_key(stamp).as_slice())
        .unwrap();
    crate::engine::raise_version(&txn, crate::tables::OPLOG_VERSIONS, stamp).unwrap();
    crate::engine::raise_version(&txn, crate::tables::OPLOG_WITNESSED, stamp).unwrap();
    txn.commit().unwrap();
}

/// The sweep of covered marks drops a mark only of a document write superseded at its key: a record's entry names a document but is
/// not one of its writes, so its mark stays when the vector covers it and the document holds a newer write, and the window that brings
/// the record then enters it.
#[test]
fn the_superseded_sweep_leaves_a_records_mark() {
    let (a, _da) = engine();
    let from_a = mint(&a, loss(identity(), lost(50))).unwrap();
    let (r, _dr) = engine();
    let orders = r.create_collection(DB, NAME).unwrap();
    r.advance_clock_past(&from_a.stamp);
    r.insert(&orders, doc! { "_id": 7i64, "v": "newer" }).unwrap();
    r.apply_batch(std::slice::from_ref(&from_a)).unwrap();
    assert!(marked(&r, &from_a.stamp), "premise: information under a mark");
    a.create_collection(DB, "other").unwrap();
    let next: Vec<OplogEntry> = everything(&a)
        .into_iter()
        .filter(|e| e.stamp > from_a.stamp && e.stamp.origin() == a.origin())
        .collect();
    assert!(!next.is_empty());
    window(&r, &next);
    assert!(
        r.version_vector().unwrap().get(from_a.stamp.origin()) >= from_a.stamp.hlc,
        "premise: the vector covers the record's entry"
    );
    assert!(marked(&r, &from_a.stamp), "the sweep left the record's mark");
    window(&r, std::slice::from_ref(&from_a));
    assert!(!marked(&r, &from_a.stamp));
    assert_eq!(rows(&r, Carried::Pending), vec![Record::of_entry(&from_a).unwrap()], "it waits");
}

/// A record of a physical the register here does not know waits until it knows it: it is not taken as never alive here. The stage
/// created here afterwards lives with its loss untold, and its burial tells it once.
#[test]
fn a_record_of_a_stage_not_known_here_waits_and_is_not_told_while_the_stage_lives() {
    let (a, _da) = engine();
    let (r, _dr) = holding_orders();
    let from_a = mint(&a, loss(CollectionId::derive(DB, STAGE), lost(50))).unwrap();
    window(&r, std::slice::from_ref(&from_a));
    assert_eq!(rows(&r, Carried::Pending).len(), 1, "it waits");
    assert!(rows(&r, Carried::Records).is_empty() && told(&r).is_empty(), "untold");
    r.create_stage(
        DB,
        STAGE,
        kimmy_core::MergePolicy::Document,
        Hlc::new(crate::physical_now_ms() + 60_000, 0),
    )
    .unwrap();
    assert!(r.get_collection(DB, STAGE).is_ok(), "premise: the stage lives here");
    assert!(told(&r).is_empty(), "not told while the stage lives");
    assert!(r.abandon_stage_of_this_origin(DB, STAGE, &|| true).unwrap());
    assert_eq!(rows(&r, Carried::Records), vec![Record::of_entry(&from_a).unwrap()]);
    assert_eq!(told(&r).len(), 1);
}

/// A record that waits for a physical the register here does not know enters the state when a pull brings this member to know it as a
/// physical never alive here: a stage the sender made and gave up, which this member never held.
#[test]
fn a_record_waiting_for_an_unknown_stage_enters_when_a_pull_names_the_stage_buried() {
    let (a, _da) = engine();
    let (s, _ds) = holding_orders();
    s.create_stage(
        DB,
        STAGE,
        kimmy_core::MergePolicy::Document,
        Hlc::new(crate::physical_now_ms() + 60_000, 0),
    )
    .unwrap();
    assert!(s.abandon_stage_of_this_origin(DB, STAGE, &|| true).unwrap());
    let (r, _dr) = engine();
    let from_a = mint(&a, loss(CollectionId::derive(DB, STAGE), lost(50))).unwrap();
    window(&r, std::slice::from_ref(&from_a));
    assert_eq!(rows(&r, Carried::Pending).len(), 1, "premise: it waits for a stage not known here");
    pull(&s, &r);
    assert!(r.get_collection(DB, STAGE).is_err(), "premise: the stage never lived here");
    assert_eq!(rows(&r, Carried::Records), vec![Record::of_entry(&from_a).unwrap()]);
    assert!(rows(&r, Carried::Pending).is_empty());
    assert_eq!(told(&r).len(), 1);
}

/// A store that opens halted writes nothing, so a record that waits for a physical buried here waits on until a open that is not
/// halted.
#[test]
fn a_store_that_opens_halted_puts_no_waiting_record_in_effect() {
    let dir = tempfile::tempdir().unwrap();
    let gone =
        Record::of_entry(&record_entry(100, CollectionId::derive(DB, STAGE), lost(50))).unwrap();
    {
        let e = engine_at(dir.path());
        stage_made_and_buried(&e);
        hold_waiting(&e, &gone);
        e.halt(kimmy_core::Epoch::new(Hlc::new(crate::physical_now_ms() + 1_000, 0), [6; 8]))
            .unwrap();
    }
    let e = engine_at(dir.path());
    assert!(e.halted().is_some(), "premise: it opens halted");
    assert_eq!(rows(&e, Carried::Pending), vec![gone]);
    assert!(rows(&e, Carried::Records).is_empty() && told(&e).is_empty());
}

/// `e` makes the stage `STAGE` of `orders` and gives it up: the register here knows a physical that is not alive here.
fn stage_made_and_buried(e: &Engine) {
    e.create_stage(
        DB,
        STAGE,
        kimmy_core::MergePolicy::Document,
        Hlc::new(crate::physical_now_ms() + 60_000, 0),
    )
    .unwrap();
    assert!(e.abandon_stage_of_this_origin(DB, STAGE, &|| true).unwrap());
}

/// `e` holds `record` waiting, written into the table as a store that a burial did not reach holds it.
fn hold_waiting(e: &Engine, record: &Record) {
    let txn = e.begin_write(WriterHolder::Ddl).unwrap();
    let mut table = txn.open_table(crate::tables::OUT_LOSS_PENDING).unwrap();
    table.insert(record.pending_key().as_slice(), record.value().as_slice()).unwrap();
    drop(table);
    txn.commit().unwrap();
}

/// A record's entry, stamped at `wall_ms` by another member, of the write stamped `loser` to document 7 addressed to `physical`.
fn record_entry(wall_ms: u64, physical: CollectionId, loser: Stamp) -> OplogEntry {
    OplogEntry {
        stamp: Stamp::new(Hlc::new(wall_ms, 0), NodeId::from_bytes([1; 16]), Epoch::ZERO),
        kind: OpKind::OutLossRecord,
        collection: identity(),
        doc_id: Some(DocId::Int64(7)),
        body: Some(bson::serialize_to_vec(&loss(physical, loser)).unwrap()),
        meta: None,
    }
}

/// A burial at the sender while the carry walks its waiting rows moves a row from the waiting table to the one in effect: every record
/// still reaches the joiner, and the tables agree.
#[test]
fn a_burial_at_the_sender_between_pages_loses_no_record_at_the_joiner() {
    for drop_after_pending_rows in [0usize, 1, 5, 25] {
        let (a, _da) = engine();
        let (s, _ds) = holding_orders();
        let mut minted = Vec::new();
        for i in 0..30u64 {
            minted.push(mint(&a, loss(identity(), lost(50 + i))).unwrap());
        }
        window(&s, &minted);
        assert_eq!(rows(&s, Carried::Pending).len(), 30, "premise");
        s.set_snapshot_room_for_test(Some(1_400));
        let (r, _dr) = engine();
        let mut progress = crate::SnapshotProgress::whole_database();
        let mut pending_seen = 0usize;
        let mut dropped = false;
        let mut pages = 0;
        while !progress.is_complete() {
            let page = s.snapshot_page(progress.after().cloned(), progress.scope()).unwrap();
            pending_seen += page
                .carried
                .iter()
                .filter(|row| row.table == crate::snapshot::CARRY_OUT_LOSS_PENDING)
                .count();
            r.apply_snapshot_page(s.node_id(), &mut progress, &page).expect("the page applies");
            pages += 1;
            if !dropped && pending_seen >= drop_after_pending_rows.max(1) {
                assert!(s.drop_collection(DB, NAME).unwrap());
                dropped = true;
            }
            assert!(pages < 500);
        }
        assert!(dropped, "premise: the burial happened mid-walk ({drop_after_pending_rows})");
        let held = rows(&r, Carried::Records).len() + rows(&r, Carried::Pending).len();
        assert_eq!(held, 30, "every record reaches the joiner ({drop_after_pending_rows})");
        if r.get_collection(DB, NAME).is_ok() {
            assert!(r.drop_collection(DB, NAME).unwrap());
        }
        assert_eq!(
            table(&r, Carried::Records),
            table(&s, Carried::Records),
            "equal tables ({drop_after_pending_rows})"
        );
        assert_eq!(told(&r).len(), 30);
    }
}

/// The same key from two minters: the entry the receiver holds as information is entered as the grant releases it, ahead of the one the
/// grant carries, which then finds the key held. Told once, tables equal by key and body.
#[test]
fn two_entries_of_one_key_at_a_grant_are_told_once_and_the_receivers_own_stays() {
    let (a, _da) = engine();
    let (b, _db) = engine();
    let from_a = mint(&a, loss(identity(), lost(50))).unwrap();
    let from_b = mint(&b, loss(identity(), lost(50))).unwrap();
    assert_ne!(from_a.stamp, from_b.stamp);
    let (s, _ds) = engine();
    window(&s, &[from_b.clone(), from_a.clone()]);
    assert_eq!(rows(&s, Carried::Records).len(), 1, "premise: one record at the sender");
    let (r, _dr) = engine();
    r.apply_batch(std::slice::from_ref(&from_a)).unwrap();
    assert!(marked(&r, &from_a.stamp));
    pull(&s, &r);
    assert_eq!(told(&r).len(), 1, "told once");
    assert_eq!(table(&r, Carried::Records), table(&s, Carried::Records));
    assert_eq!(
        rows(&r, Carried::Records)[0].entry.stamp,
        from_a.stamp,
        "the entry this member held as information enters first, ahead of the carried one"
    );
    window(&r, &[from_a.clone(), from_b.clone()]);
    assert_eq!(told(&r).len(), 1, "told once after re-delivery");
}

/// Records over many pages, waiting and in effect mixed: all arrive.
#[test]
fn records_carried_over_many_pages_all_arrive() {
    let (a, _da) = engine();
    let (s, _ds) = holding_orders();
    let mut minted = Vec::new();
    for i in 0..40u64 {
        let physical =
            if i % 2 == 0 { identity() } else { CollectionId::derive(DB, "orders.__stg.unknown") };
        minted.push(mint(&a, loss(physical, lost(50 + i))).unwrap());
    }
    window(&s, &minted);
    assert_eq!(rows(&s, Carried::Pending).len(), 40, "premise: identity alive, stage unknown");
    s.set_snapshot_room_for_test(Some(1_400));
    let (r, _dr) = engine();
    let mut progress = crate::SnapshotProgress::whole_database();
    let mut pages = 0;
    while !progress.is_complete() {
        let page = s.snapshot_page(progress.after().cloned(), progress.scope()).unwrap();
        let page: crate::snapshot::SnapshotPage =
            bson::deserialize_from_slice(&bson::serialize_to_vec(&page).unwrap()).unwrap();
        r.apply_snapshot_page(s.node_id(), &mut progress, &page).expect("the page applies");
        pages += 1;
        assert!(pages < 500);
    }
    assert!(pages > 3, "premise: many pages");
    assert_eq!(table(&r, Carried::Pending), table(&s, Carried::Pending));
}

/// Paired with the grant rows above: a record the sender holds in effect and the receiver holds only as information, the same entry,
/// is entered at the receiver by the grant, and the two tables are equal.
#[test]
fn a_record_in_effect_at_the_sender_and_information_at_the_receiver_is_one_record_in_each_after_the_grant()
 {
    let (a, _da) = engine();
    let from_a = mint(&a, loss(identity(), lost(50))).unwrap();
    let (s, _ds) = engine();
    window(&s, std::slice::from_ref(&from_a));
    assert_eq!(rows(&s, Carried::Records).len(), 1, "premise: in effect at the sender");
    let (r, _dr) = engine();
    r.apply_batch(std::slice::from_ref(&from_a)).unwrap();
    assert!(marked(&r, &from_a.stamp), "premise: information at the receiver");
    pull(&s, &r);
    assert!(!marked(&r, &from_a.stamp), "the grant released the mark");
    assert_eq!(table(&r, Carried::Records), table(&s, Carried::Records));
    assert!(rows(&r, Carried::Pending).is_empty());
    assert_eq!(told(&r).len(), 1, "told once");
}

/// `e` holds `entry` as information, under a mark, as an entry ahead of its position is held.
fn hold_as_information(e: &Engine, entry: &OplogEntry) {
    let txn = e.begin_write(WriterHolder::Replication).unwrap();
    crate::engine::append_oplog_at(&txn, entry, Position::Hold).unwrap();
    txn.commit().unwrap();
}

/// The sweep of covered marks leaves the mark of a `field` collection's loss entry, as it leaves a swap's record's: the entry names a
/// document that holds a newer write, but is no write of it, and the path that releases it is the one that enters it.
#[test]
fn the_superseded_sweep_leaves_a_field_collections_loss_entrys_mark() {
    use kimmy_core::MergePolicy;
    let (a, _da) = engine();
    let (b, _db) = engine();
    let (m0, _dm) = engine();
    let (r, _dr) = engine();
    let at = |e: &Engine| e.get_collection(DB, NAME).unwrap();
    a.create_collection_with_policy(DB, NAME, MergePolicy::Field, None).unwrap();
    a.insert(&at(&a), doc! { "_id": 7i64, "k": 0 }).unwrap();
    let made = everything(&a);
    for e in [&b, &m0, &r] {
        e.apply_batch(&made).unwrap();
    }
    let own = |e: &Engine| -> Vec<OplogEntry> {
        everything(e).into_iter().filter(|entry| entry.stamp.origin() == e.origin()).collect()
    };
    std::thread::sleep(std::time::Duration::from_millis(5));
    b.replace(&at(&b), &DocId::Int64(7), doc! { "_id": 7i64, "k": 0, "s": 5 }, false).unwrap();
    let theirs = own(&b).pop().unwrap();
    std::thread::sleep(std::time::Duration::from_millis(5));
    a.replace(&at(&a), &DocId::Int64(7), doc! { "_id": 7i64, "k": 0, "s": { "u": 1 } }, false)
        .unwrap();
    let ours = own(&a).pop().unwrap();
    m0.apply_batch(&[ours, theirs]).unwrap();
    let report = own(&m0)
        .into_iter()
        .find(|entry| entry.kind.is_loss_record())
        .expect("premise: the clash is reported by a loss entry");
    r.advance_clock_past(&report.stamp);
    r.replace(&at(&r), &DocId::Int64(7), doc! { "_id": 7i64, "k": 0, "v": "newer" }, false)
        .unwrap();
    hold_as_information(&r, &report);
    assert!(marked(&r, &report.stamp), "premise: information under a mark");
    m0.create_collection(DB, "other").unwrap();
    let next: Vec<OplogEntry> = own(&m0).into_iter().filter(|e| e.stamp > report.stamp).collect();
    assert!(!next.is_empty());
    window(&r, &next);
    assert!(
        r.version_vector().unwrap().get(report.stamp.origin()) >= report.stamp.hlc,
        "premise: the vector covers the loss entry"
    );
    assert!(marked(&r, &report.stamp), "the sweep left the loss entry's mark");
}
