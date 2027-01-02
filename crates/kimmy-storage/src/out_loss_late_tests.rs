//! A swap's late writes found by the member that holds them (ADR-272, decision 8): a write that arrives above the event that superseded
//! its physical here, and the writes held when that event arrives, each reported once by a record this member mints, in the
//! transaction that found it, with the image every minter cuts alike.

use bson::doc;
use kimmy_core::{DocId, OpKind, OplogEntry, OutLoss};
use redb::{ReadableDatabase, ReadableTable};

use crate::Engine;
use crate::gone_arm_guard_tests::{bind_at, flipped, identity, unflipped, window, world, write_to};
use crate::out_loss::{Carried, Record};

const DB: &str = "app";

/// The records `e` holds in `which`, as (document, lost write's stamp wall, body).
pub(crate) fn records(e: &Engine, which: Carried) -> Vec<Record> {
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

pub(crate) fn of_kind(e: &Engine, kind: OpKind) -> Vec<OplogEntry> {
    let txn = e.db().begin_read().unwrap();
    let table = txn.open_table(crate::tables::OPLOG).unwrap();
    table
        .iter()
        .unwrap()
        .map(|row| {
            let (key, value) = row.unwrap();
            crate::codec::decode_oplog_entry(key.value(), value.value()).unwrap()
        })
        .filter(|entry| entry.kind == kind)
        .collect()
}

pub(crate) fn late_writes(e: &Engine) -> u64 {
    e.out_loss_records().into_iter().find(|(kind, _)| *kind == "late_write").unwrap().1
}

/// A wall time above everything `m` holds: its own writes and the stage's creation.
pub(crate) fn above_all_of(m: &Engine) -> u64 {
    crate::gone_arm_guard_tests::everything(m)
        .iter()
        .map(|entry| entry.stamp.hlc.wall_ms)
        .max()
        .unwrap()
        + 1
}

/// The record `e` holds in effect of the lost write `write`, of document 1 of `app.orders`.
pub(crate) fn the_record_of(
    write: &OplogEntry,
    image: Option<bson::Document>,
    cut: bool,
) -> OutLoss {
    OutLoss {
        db: DB.into(),
        name: "orders".into(),
        physical: write.collection,
        loser: write.stamp,
        image: image.map(|image| bson::serialize_to_vec(&image).unwrap()),
        cut,
        cell: None,
    }
}

/// A write that arrives above the binding that bound its physical out here is history, and late: this member mints its record, in
/// effect at once (the physical is buried here), told once and counted once. The same write again mints nothing.
#[test]
fn a_late_write_that_arrives_after_the_binding_is_reported_once() {
    let w = world();
    let (m, _d, bind) = flipped(&w);
    let late = write_to(&w, identity(), bind.stamp.hlc.wall_ms + 5);
    window(&m, std::slice::from_ref(&late));
    let held = records(&m, Carried::Records);
    assert_eq!(held.len(), 1, "one record");
    assert_eq!(held[0].loss, the_record_of(&late, Some(doc! { "_id": 1_i64, "v": "late" }), false));
    assert_eq!(held[0].entry.stamp.origin(), m.origin(), "minted by this member");
    assert_eq!(held[0].entry.doc_id, Some(DocId::Int64(1)));
    assert_eq!(of_kind(&m, OpKind::OutReplaced).len(), 1, "told once");
    assert_eq!(late_writes(&m), 1, "counted once");
    window(&m, std::slice::from_ref(&late));
    assert_eq!(of_kind(&m, OpKind::OutLossRecord).len(), 1, "the same write mints nothing again");
    assert_eq!(late_writes(&m), 1);
}

/// A write stamped below the binding is not late, whichever route takes it: no record.
#[test]
fn a_write_below_the_binding_is_not_reported() {
    let w = world();
    let (m, _d) = unflipped(&w);
    let early = write_to(&w, identity(), above_all_of(&m));
    window(&m, std::slice::from_ref(&early));
    let bind = bind_at(&w, early.stamp.hlc.wall_ms + 5);
    window(&m, std::slice::from_ref(&bind));
    assert!(
        m.collection_dropped_at(identity()).unwrap().is_some(),
        "premise: the identity is buried"
    );
    assert!(records(&m, Carried::Records).is_empty() && records(&m, Carried::Pending).is_empty());
    assert_eq!(late_writes(&m), 0);
}

/// A write of document `id` to `app.orders` by an origin of its own (not the stage's author, whose binding then reaches a member in
/// any order against it), stamped at `wall_ms`, whose post-image is `body`.
fn write_by_another(wall_ms: u64, id: i64, body: bson::Document) -> OplogEntry {
    OplogEntry {
        stamp: kimmy_core::Stamp::new(
            kimmy_core::Hlc::new(wall_ms, 0),
            kimmy_core::NodeId::from_bytes([5; 16]),
            kimmy_core::Epoch::ZERO,
        ),
        kind: OpKind::Replace,
        collection: identity(),
        doc_id: Some(DocId::Int64(id)),
        body: Some(bson::serialize_to_vec(&body).unwrap()),
        meta: None,
    }
}

/// The writes this member holds when the binding arrives are judged by it: the one stamped above it is late and reported, in the
/// binding's transaction, with the image cut as every minter cuts it; the one below it is not.
#[test]
fn the_writes_held_when_the_binding_arrives_are_judged_by_it() {
    let w = world();
    let (m, _d) = unflipped(&w);
    let at = above_all_of(&m);
    let below = write_by_another(at + 1, 1, doc! { "_id": 1_i64, "v": "below" });
    let big = "x".repeat(kimmy_core::merge_state::MAX_LOSS_CUT);
    let above = write_by_another(at + 10, 2, doc! { "_id": 2_i64, "big": big, "v": 1 });
    window(&m, &[below.clone(), above.clone()]);
    assert!(
        records(&m, Carried::Records).is_empty(),
        "premise: nothing is late before the binding"
    );
    let bind = bind_at(&w, at + 5);
    window(&m, std::slice::from_ref(&bind));
    assert!(
        m.collection_dropped_at(identity()).unwrap().is_some(),
        "premise: the identity is buried"
    );
    assert!(!m.scan_owed(identity()).unwrap(), "the oplog holds every write: no walk is owed");
    let held = records(&m, Carried::Records);
    assert_eq!(held.len(), 1, "the write above the binding alone");
    assert_eq!(held[0].loss, the_record_of(&above, Some(doc! { "_id": 2_i64 }), true));
    assert_eq!(of_kind(&m, OpKind::OutReplaced).len(), 1);
    assert_eq!(late_writes(&m), 1);
}

/// A member holding `early` writes below the binding that is yet to arrive and `late` writes above it, each to a document of its own
/// (the early ones are documents 10 and up, the late ones 100 and up), all collected from the oplog by retention, and the binding
/// applied: the physical is buried, its rows stored, and a walk of them owed. Returns the member, its directory, the wall time of
/// the binding and the late writes.
fn member_owing_a_walk(
    w: &crate::gone_arm_guard_tests::World,
    early: i64,
    late: i64,
) -> (Engine, tempfile::TempDir, u64, Vec<OplogEntry>) {
    let (m, d) = unflipped(w);
    let at = above_all_of(&m);
    let bound = at + 1_000;
    let mut writes = Vec::new();
    let mut lates = Vec::new();
    for i in 0..early {
        writes.push(write_by_another(
            at + 1 + i as u64,
            10 + i,
            doc! { "_id": 10 + i, "v": "early" },
        ));
    }
    for i in 0..late {
        let entry =
            write_by_another(bound + 10 + i as u64, 100 + i, doc! { "_id": 100 + i, "v": "late" });
        lates.push(entry.clone());
        writes.push(entry);
    }
    window(&m, &writes);
    for entry in &writes {
        m.collect_oplog_entry_for_test(&entry.stamp);
    }
    m.set_oplog_collected_through_for_test(&writes.last().unwrap().stamp);
    window(&m, std::slice::from_ref(&bind_at(w, bound)));
    assert!(
        m.collection_dropped_at(identity()).unwrap().is_some(),
        "premise: the identity is buried"
    );
    (m, d, bound, lates)
}

/// The stamps of the writes `e` holds a record in effect of, ascending.
fn reported(e: &Engine) -> Vec<kimmy_core::Stamp> {
    let mut stamps: Vec<_> = records(e, Carried::Records).iter().map(|r| r.loss.loser).collect();
    stamps.sort();
    stamps
}

fn stamps_of(writes: &[OplogEntry]) -> Vec<kimmy_core::Stamp> {
    let mut stamps: Vec<_> = writes.iter().map(|entry| entry.stamp).collect();
    stamps.sort();
    stamps
}

/// Walk `physical` to the end a chunk of `rows` rows at a time, the chunks it took.
fn walk_to_the_end(e: &Engine, rows: usize) -> usize {
    let mut chunks = 0;
    while !e.scan_chunk(identity(), rows).unwrap() {
        chunks += 1;
        assert!(chunks < 1_000, "the walk does not end");
    }
    chunks + 1
}

/// A late write retention has collected from the oplog before the binding arrives is found in the row the physical stores: the
/// newest version of its document, reported as the write it is, by the walk the binding owes and not by the binding's own transaction.
#[test]
fn a_late_write_retention_collected_is_found_in_the_stored_row_by_the_walk() {
    let w = world();
    let (m, _d, _, lates) = member_owing_a_walk(&w, 1, 1);
    assert!(m.scan_owed(identity()).unwrap(), "a walk is owed");
    assert!(
        records(&m, Carried::Records).is_empty(),
        "the settle pass reads no stored row: nothing is reported yet"
    );
    walk_to_the_end(&m, 50);
    assert!(!m.scan_owed(identity()).unwrap(), "the last chunk clears the mark");
    let held = records(&m, Carried::Records);
    assert_eq!(held.len(), 1, "the late write, and not the early one");
    assert_eq!(
        held[0].loss,
        the_record_of(&lates[0], Some(doc! { "_id": 100_i64, "v": "late" }), false)
    );
}

/// The walk is chunks: it stops after the rows it was given, leaves its cursor in the physical's row, and each chunk reports only the
/// late rows it visited, each once.
#[test]
fn the_walk_judges_a_chunk_of_rows_at_a_time_and_each_late_row_once() {
    let w = world();
    let (m, _d, _, lates) = member_owing_a_walk(&w, 3, 5);
    assert_eq!(crate::out_loss::walk_cursor_for_test(&m, identity()), Some(Vec::new()));
    assert!(!m.scan_chunk(identity(), 4).unwrap(), "four of nine rows: more owed");
    let cursor = crate::out_loss::walk_cursor_for_test(&m, identity()).expect("a cursor");
    assert!(!cursor.is_empty(), "the cursor says where the chunk left off");
    let first = reported(&m).len();
    assert!(first < lates.len(), "the first chunk reached {first} of {} late rows", lates.len());
    assert!(!m.scan_chunk(identity(), 4).unwrap(), "eight of nine rows: the ninth is still owed");
    assert!(m.scan_chunk(identity(), 4).unwrap(), "the ninth, and no more");
    assert_eq!(reported(&m), stamps_of(&lates), "every late row and no other, once each");
    assert_eq!(of_kind(&m, OpKind::OutReplaced).len(), lates.len());
    assert_eq!(late_writes(&m), lates.len() as u64);
    assert!(crate::out_loss::walk_cursor_for_test(&m, identity()).is_none(), "nothing is owed");
    walk_to_the_end(&m, 4);
    assert_eq!(late_writes(&m), lates.len() as u64, "a walk again mints nothing more");
}

/// A restart in the middle of the walk takes it from the cursor the last chunk left, not from the start.
#[test]
fn a_restart_resumes_the_walk_from_its_cursor() {
    let w = world();
    let (m, d, _, lates) = member_owing_a_walk(&w, 3, 5);
    assert!(!m.scan_chunk(identity(), 4).unwrap());
    let before = crate::out_loss::walk_cursor_for_test(&m, identity()).expect("a cursor");
    let minted = late_writes(&m);
    drop(m);
    let r = Engine::open(&d.path().join("kimmy.redb")).unwrap();
    assert!(r.scan_owed(identity()).unwrap(), "the walk is still owed after the restart");
    assert_eq!(crate::out_loss::walk_cursor_for_test(&r, identity()), Some(before.clone()));
    assert!(!r.scan_chunk(identity(), 1).unwrap());
    let after = crate::out_loss::walk_cursor_for_test(&r, identity()).expect("a cursor");
    assert!(after > before, "the chunk after the restart went on from the cursor");
    walk_to_the_end(&r, 4);
    assert_eq!(reported(&r), stamps_of(&lates));
    assert_eq!(
        late_writes(&r) + minted,
        lates.len() as u64,
        "each row's record minted once over both runs"
    );
}

/// While a walk is owed the physical's purge is held, whatever the deferral says (none is set): a purge chunk removes nothing, and
/// when the walk is done the purge takes the rows.
#[test]
fn the_purge_is_held_while_a_walk_is_owed() {
    let w = world();
    let (m, _d, _, _) = member_owing_a_walk(&w, 1, 1);
    assert!(m.purge_deferred_until(identity()).unwrap().is_none(), "premise: no deferral stands");
    let rows = m.rows_under(identity()).unwrap();
    assert!(rows > 0, "premise: rows are held for the purger");
    assert_eq!(m.purge_dropped_collection(identity()).unwrap(), 0, "the mark holds the purge");
    assert_eq!(m.rows_under(identity()).unwrap(), rows);
    walk_to_the_end(&m, 50);
    assert!(
        m.purge_dropped_collection(identity()).unwrap() > 0,
        "the purge takes it once the walk is done"
    );
    assert_eq!(m.rows_under(identity()).unwrap(), 0);
    assert_eq!(records(&m, Carried::Records).len(), 1, "and what the walk found stays");
}

/// An event that arrives between a purge chunk's look and its transaction owes the walk to that chunk too: it removes nothing.
#[test]
fn a_purge_chunk_that_waits_for_the_writer_while_an_event_arrives_removes_nothing() {
    let w = world();
    let (m, _d) = unflipped(&w);
    let at = above_all_of(&m);
    let late = write_by_another(at + 1_010, 100, doc! { "_id": 100_i64, "v": "late" });
    window(&m, std::slice::from_ref(&late));
    m.collect_oplog_entry_for_test(&late.stamp);
    m.set_oplog_collected_through_for_test(&late.stamp);
    // the chunk looks, finds nothing owed and nothing deferred, and waits at the gate
    m.close_purge_gate();
    std::thread::scope(|scope| {
        let chunk = scope.spawn(|| m.purge_chunk(identity()).unwrap());
        std::thread::sleep(std::time::Duration::from_millis(300));
        window(&m, std::slice::from_ref(&bind_at(&w, at + 1_000)));
        assert!(m.scan_owed(identity()).unwrap(), "premise: the event owes the walk");
        m.open_purge_gate();
        assert_eq!(chunk.join().unwrap(), 0, "the chunk removed nothing");
    });
    assert!(m.rows_under(identity()).unwrap() > 0);
}

/// The purger walks a physical's rows before it takes it: with a chunk of two rows and nine rows held, the rows are gone, and each
/// late one was reported first.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_purger_walks_the_rows_before_it_purges_them() {
    let w = world();
    let (m, _d, _, lates) = member_owing_a_walk(&w, 3, 5);
    m.set_scan_chunk_rows(2);
    let m = std::sync::Arc::new(m);
    let purger = tokio::spawn(std::sync::Arc::clone(&m).run_drop_purger());
    m.prioritise_purge(identity());
    let until = std::time::Instant::now() + std::time::Duration::from_secs(10);
    while m.rows_under(identity()).unwrap() > 0 && std::time::Instant::now() < until {
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    purger.abort();
    assert_eq!(m.rows_under(identity()).unwrap(), 0, "the purger took the rows");
    assert_eq!(reported(&m), stamps_of(&lates), "and had reported every late one first");
    assert!(!m.scan_owed(identity()).unwrap());
}

/// A store that opens without the late-from table (a restored one: a backup does not carry it) owes every swapped name's physical a
/// walk, and walks nothing at open; the purger's walk then reports what the source had not judged yet. A late write that arrives at
/// the restored member is reported there.
#[test]
fn a_restored_member_owes_the_walk_and_walks_nothing_at_open() {
    let w = world();
    let (m, d, bound, lates) = member_owing_a_walk(&w, 1, 2);
    assert!(records(&m, Carried::Records).is_empty(), "premise: the source has judged no row yet");
    let mut bytes = Vec::new();
    m.backup_to(&mut bytes, crate::WalkScope::Request).unwrap();
    let path = d.path().join("restored.redb");
    crate::backup::restore(&path, &mut &bytes[..]).unwrap();
    let r = Engine::open(&path).unwrap();
    assert!(r.scan_owed(identity()).unwrap(), "the restored member owes the walk");
    assert!(
        records(&r, Carried::Records).is_empty() && of_kind(&r, OpKind::OutReplaced).is_empty(),
        "and walked nothing at open"
    );
    let arriving = write_by_another(bound + 500, 7, doc! { "_id": 7_i64 });
    window(&r, std::slice::from_ref(&arriving));
    assert_eq!(
        reported(&r),
        stamps_of(std::slice::from_ref(&arriving)),
        "a write that arrives is judged at once"
    );
    walk_to_the_end(&r, 3);
    let mut all = stamps_of(&lates);
    all.push(arriving.stamp);
    all.sort();
    assert_eq!(reported(&r), all, "and the walk reports the rows");
}

/// An event that lowers the stamp a physical's writes are late from starts the walk again: the rows between the two stamps, behind a
/// cursor that is past them, are judged.
#[test]
fn an_event_that_lowers_the_stamp_starts_the_walk_again() {
    let w = world();
    let (m, _d) = unflipped(&w);
    let at = above_all_of(&m);
    let between: Vec<_> = (0..3)
        .map(|i| write_by_another(at + 600 + i, 10 + i as i64, doc! { "_id": 10 + i as i64 }))
        .collect();
    let above: Vec<_> = (0..4)
        .map(|i| write_by_another(at + 2_000 + i, 100 + i as i64, doc! { "_id": 100 + i as i64 }))
        .collect();
    let writes: Vec<_> = between.iter().chain(&above).cloned().collect();
    window(&m, &writes);
    for entry in &writes {
        m.collect_oplog_entry_for_test(&entry.stamp);
    }
    m.set_oplog_collected_through_for_test(&writes.last().unwrap().stamp);
    window(&m, std::slice::from_ref(&bind_at(&w, at + 1_000)));
    assert!(!m.scan_chunk(identity(), 6).unwrap(), "premise: the walk is past the first rows");
    assert_eq!(reported(&m).len(), 2, "premise: two of the four above the binding are judged");
    window(&m, std::slice::from_ref(&bind_at(&w, at + 500)));
    assert_eq!(
        crate::out_loss::walk_cursor_for_test(&m, identity()),
        Some(Vec::new()),
        "the lower event starts the walk from the first row"
    );
    walk_to_the_end(&m, 3);
    let mut expected = stamps_of(&between);
    expected.extend(stamps_of(&above));
    expected.sort();
    assert_eq!(reported(&m), expected);
}

/// A physical with nothing stored above the event is not read from the oplog: a row of the oplog above the event that cannot be
/// decoded does not fail the settle pass, so the digest's answer came first.
#[test]
fn a_physical_with_nothing_stored_above_the_event_is_not_read_from_the_oplog() {
    let w = world();
    let (m, _d) = unflipped(&w);
    let at = above_all_of(&m);
    let poison = kimmy_core::Stamp::new(
        kimmy_core::Hlc::new(at + 5_000, 0),
        kimmy_core::NodeId::from_bytes([9; 16]),
        kimmy_core::Epoch::ZERO,
    );
    m.poison_oplog_for_test(&poison);
    window(&m, std::slice::from_ref(&bind_at(&w, at + 1_000)));
    assert!(
        m.collection_dropped_at(identity()).unwrap().is_some(),
        "the binding settled although the oplog holds a row that cannot be read above it"
    );
}

/// An entry kept as never applied is read whatever the digest says: a write that lost to a newer one here and is above the event
/// is late, and reported, although the digest row names nothing stored above the event.
#[test]
fn a_kept_entry_above_the_event_is_reported_whatever_the_digest_says() {
    let w = world();
    let (m, _d) = unflipped(&w);
    let at = above_all_of(&m);
    let newer = write_by_another(at + 3_000, 100, doc! { "_id": 100_i64, "v": "newer" });
    let older = write_by_another(at + 2_000, 100, doc! { "_id": 100_i64, "v": "older" });
    window(&m, &[newer]);
    window(&m, std::slice::from_ref(&older));
    {
        let txn = m.begin_write(crate::WriterHolder::Ddl).unwrap();
        txn.open_table(crate::tables::LIVE_DIGESTS)
            .unwrap()
            .insert(identity().0, crate::live_digest::DigestRow::default().encode().as_slice())
            .unwrap();
        txn.commit().unwrap();
    }
    window(&m, std::slice::from_ref(&bind_at(&w, at + 1_000)));
    assert!(
        reported(&m).contains(&older.stamp),
        "the kept entry is read from the log whatever the digest says"
    );
}

/// A write applied to a physical a register event superseded here, which is still alive here (the new physical is not), is late:
/// its record waits for the physical's burial, untold.
#[test]
fn a_late_write_applied_to_a_superseded_physical_still_alive_here_waits() {
    let (m, _d) = crate::gone_arm_guard_tests::engine();
    let orders = m.create_collection(DB, "orders").unwrap();
    m.insert(&orders, doc! { "_id": 1_i64, "v": "old" }).unwrap();
    let superseded = kimmy_core::Stamp::new(
        kimmy_core::Hlc::new(crate::physical_now_ms(), 0),
        kimmy_core::NodeId::from_bytes([6; 16]),
        kimmy_core::Epoch::ZERO,
    );
    crate::out_loss::note_late_from_for_test(&m, identity(), &superseded, DB, "orders");
    let late = write_by_another(superseded.hlc.wall_ms + 5, 3, doc! { "_id": 3_i64 });
    let outcome = window(&m, std::slice::from_ref(&late));
    assert_eq!(outcome.applied, 1, "premise: applied to the physical, alive here");
    let waiting = records(&m, Carried::Pending);
    assert_eq!(waiting.len(), 1, "it waits for the burial");
    assert_eq!(waiting[0].loss, the_record_of(&late, Some(doc! { "_id": 3_i64 }), false));
    assert!(of_kind(&m, OpKind::OutReplaced).is_empty(), "untold");
}

/// A backup does not carry where a physical's late writes start: the open of the restored store judges every swapped name again, so
/// a late write that arrives after the restore is reported there, once.
#[test]
fn a_late_write_that_reaches_a_restored_member_is_reported_once() {
    let w = world();
    let (m, d, bind) = flipped(&w);
    let mut bytes = Vec::new();
    m.backup_to(&mut bytes, crate::WalkScope::Request).unwrap();
    let path = d.path().join("restored.redb");
    crate::backup::restore(&path, &mut &bytes[..]).unwrap();
    let r = Engine::open(&path).unwrap();
    let late = write_to(&w, identity(), bind.stamp.hlc.wall_ms + 5);
    window(&r, std::slice::from_ref(&late));
    let held = records(&r, Carried::Records);
    assert_eq!(held.len(), 1, "one record");
    assert_eq!(held[0].loss, the_record_of(&late, Some(doc! { "_id": 1_i64, "v": "late" }), false));
    assert_eq!(of_kind(&r, OpKind::OutReplaced).len(), 1, "told once");
}

/// A late delete is reported with no image: the write it is has none.
#[test]
fn a_late_delete_is_reported_with_no_image() {
    let w = world();
    let (m, _d, bind) = flipped(&w);
    let mut delete = write_to(&w, identity(), bind.stamp.hlc.wall_ms + 5);
    delete.kind = OpKind::Delete;
    delete.body = None;
    window(&m, std::slice::from_ref(&delete));
    let held = records(&m, Carried::Records);
    assert_eq!(held.len(), 1, "one record");
    assert_eq!(held[0].loss, the_record_of(&delete, None, false));
    // an expiry in a `document` collection carries the version it ended, which is no state of a `field` document
    let (m, _d, bind) = flipped(&w);
    let mut delete = OplogEntry {
        kind: OpKind::Delete,
        body: None,
        ..write_to(&w, identity(), bind.stamp.hlc.wall_ms + 5)
    };
    delete.meta = Some(kimmy_core::Place::meta(delete.stamp, bind.stamp));
    window(&m, std::slice::from_ref(&delete));
    let held = records(&m, Carried::Records);
    assert_eq!(held.len(), 1, "one record");
    assert_eq!(held[0].loss, the_record_of(&delete, None, false));
}

/// An event that lowers the stamp a physical's writes are late from judges the writes held between the two: a write below the
/// binding that arrived first is not late, and is once a binding below it arrives, from another stage's author.
#[test]
fn a_binding_below_the_one_held_makes_the_writes_between_them_late() {
    let w = world();
    let (m, _d) = unflipped(&w);
    let (b, _db) = crate::gone_arm_guard_tests::engine();
    let other = "orders.__stg.b1";
    let deadline = kimmy_core::Hlc::new(crate::physical_now_ms() + 60_000, 0);
    b.create_stage(DB, other, kimmy_core::MergePolicy::Document, deadline).unwrap();
    let creation = crate::gone_arm_guard_tests::everything(&b)
        .into_iter()
        .find(|e| {
            e.kind == OpKind::CreateCollection
                && e.collection == kimmy_core::CollectionId::derive(DB, other)
        })
        .unwrap();
    window(&m, std::slice::from_ref(&creation));
    let at = above_all_of(&m);
    let mut later = bind_at(&w, at + 200);
    later.stamp = kimmy_core::Stamp::new(kimmy_core::Hlc::new(at + 200, 0), b.node_id(), b.epoch());
    later.body = Some(
        bson::serialize_to_vec(&kimmy_core::CollectionBind {
            db: DB.into(),
            name: "orders".into(),
            physical: other.into(),
        })
        .unwrap(),
    );
    window(&m, std::slice::from_ref(&later));
    assert_eq!(
        m.resolve(DB, "orders").unwrap().physical,
        other,
        "premise: the later binding is in effect"
    );
    let between = write_by_another(at + 150, 4, doc! { "_id": 4_i64 });
    window(&m, std::slice::from_ref(&between));
    assert!(records(&m, Carried::Records).is_empty(), "premise: below the binding held, not late");
    window(&m, std::slice::from_ref(&bind_at(&w, at + 100)));
    let held = records(&m, Carried::Records);
    assert_eq!(held.len(), 1, "the write between the two bindings is late now");
    assert_eq!(held[0].loss, the_record_of(&between, Some(doc! { "_id": 4_i64 }), false));
}

/// A write and the binding that makes it late, taken in one transaction in either order, are judged together: the write is reported
/// once, by the hook or by the settle pass that ends the transaction.
#[test]
fn a_write_and_the_binding_that_makes_it_late_taken_together_are_reported_once() {
    for write_first in [true, false] {
        let w = world();
        let (m, _d) = unflipped(&w);
        let at = above_all_of(&m);
        let above = write_by_another(at + 2_000, 100, doc! { "_id": 100_i64, "v": "late" });
        let bind = bind_at(&w, at + 1_000);
        let batch = if write_first { [above.clone(), bind] } else { [bind, above.clone()] };
        window(&m, &batch);
        assert!(m.collection_dropped_at(identity()).unwrap().is_some(), "premise: buried");
        assert_eq!(reported(&m), vec![above.stamp], "write first: {write_first}");
        assert_eq!(of_kind(&m, OpKind::OutReplaced).len(), 1);
    }
}

/// A write this transaction has applied and not yet committed is found when the event is judged in the same transaction: the digest row
/// the oplog read is skipped by does not hold it yet, and the transaction's own record of what it will write there does.
#[test]
fn a_write_taken_in_the_transaction_that_judges_the_event_is_found() {
    let w = world();
    let (m, _d) = unflipped(&w);
    let at = above_all_of(&m);
    let above = write_by_another(at + 2_000, 100, doc! { "_id": 100_i64, "v": "late" });
    let orders = m.get_collection(DB, "orders").unwrap();
    let answer = kimmy_core::register_function::Answer {
        superseded: std::collections::BTreeMap::from([(
            "orders".to_string(),
            Some(kimmy_core::Stamp::new(
                kimmy_core::Hlc::new(at + 1_000, 0),
                w.a.node_id(),
                w.a.epoch(),
            )),
        )]),
        ..Default::default()
    };
    let txn = m.begin_write(crate::WriterHolder::Replication).unwrap();
    m.apply_remote_in_txn(&txn, &orders, &above, crate::engine::Position::Raise).unwrap();
    m.judge_superseded_in(&txn, DB, "orders", &answer, crate::out_loss::Judging::Event).unwrap();
    txn.commit().unwrap();
    let waiting = records(&m, Carried::Pending);
    assert_eq!(waiting.len(), 1, "the write is late, and its record waits for the burial");
    assert_eq!(waiting[0].loss.loser, above.stamp);
}
