//! The window of `K` of a `field` document's loss records (ADR-272, decision 8, `K` of each kind): for one document and one `K`, the
//! records in effect are one cell of each lost write before a second of any, the newest writes first, judged where a record enters the
//! table, on every route, and never again. A key the window leaves out is refused (no row, no observation, counted); one that enters a
//! full window evicts what it no longer keeps, with no tombstone; so the members, whatever order the records reach them in, end with the
//! same rows, and a key that was refused or evicted is refused again if it comes back.

use bson::doc;
use kimmy_core::merge_state::{LossAt, LossValue, Path, Value};
use kimmy_core::{CollectionId, DocId, Hlc, MergePolicy, OpKind, OplogEntry, OutLoss, Stamp};

use crate::Engine;
use crate::gone_arm_guard_tests::{bind_at, everything, window, world_of};
use crate::out_loss::Carried;
use crate::out_loss_record_tests::{
    DB, NAME, engine, identity, late_writes, lost, mint, of_kind, pull, rows, table, told,
};

const K: u16 = 4;

fn at(name: &str) -> LossAt {
    LossAt::Field(Path::flat(name).unwrap())
}

/// The record of the cell `at` of `physical` lost by the write at `wall`, of window `cap`.
fn cell_of(physical: CollectionId, wall: u64, at: &LossAt, cap: u16) -> OutLoss {
    let value = LossValue::Value(Value::Int64(wall as i64));
    OutLoss::of_cell(DB, NAME, physical, lost(wall), cap, at, Some(&value))
}

fn cell(wall: u64) -> OutLoss {
    cell_of(identity(), wall, &at("v"), K)
}

/// The walls of the writes `e` holds a record in effect of, ascending.
fn held(e: &Engine) -> Vec<u64> {
    let mut walls: Vec<u64> =
        rows(e, Carried::Records).iter().map(|r| r.loss.loser.hlc.wall_ms).collect();
    walls.sort_unstable();
    walls
}

fn dropped(e: &Engine, reason: &str) -> u64 {
    e.out_loss_dropped().into_iter().find(|(r, _)| *r == reason).unwrap().1
}

/// The record entries `e` minted, in the order it minted them.
fn minted_by(e: &Engine) -> Vec<OplogEntry> {
    let mut entries = of_kind(e, OpKind::OutLossRecord);
    entries.sort_by_key(|entry| entry.stamp);
    entries
}

/// Cells that reach the window ascending: each outranks the ones held, and the least is evicted once `K` are held. The eviction deletes
/// the row and keeps the observation that told it.
#[test]
fn a_document_holds_its_k_greatest_cells_and_evicts_the_least_as_a_greater_one_enters() {
    let (a, _da) = engine();
    for wall in 10..=15 {
        mint(&a, cell(wall)).expect("a cell that outranks what is held is minted");
    }
    assert_eq!(held(&a), vec![12, 13, 14, 15], "the K greatest");
    assert_eq!(told(&a).len(), 6, "every cell that entered was told, and what was told stays told");
    assert_eq!(late_writes(&a), 6);
    assert_eq!((dropped(&a, "evicted"), dropped(&a, "outranked")), (2, 0));
}

/// Cells that reach the window descending: once `K` greater ones are held, a lesser cell is made into no entry at all.
#[test]
fn a_cell_the_window_leaves_out_is_made_into_no_record_here_and_told_by_nothing() {
    let (a, _da) = engine();
    for wall in (12..=15).rev() {
        mint(&a, cell(wall)).unwrap();
    }
    let before = (minted_by(&a).len(), told(&a).len(), late_writes(&a));
    assert!(mint(&a, cell(11)).is_none(), "outranked by four");
    assert!(mint(&a, cell(10)).is_none(), "outranked by four");
    assert_eq!((minted_by(&a).len(), told(&a).len(), late_writes(&a)), before, "nothing made");
    assert_eq!(held(&a), vec![12, 13, 14, 15]);
    assert_eq!((dropped(&a, "outranked"), dropped(&a, "evicted")), (2, 0));
}

/// A window keeps one cell of each lost write before a second of any, and within a write the whole document first and then the fields by
/// name; a cell of another document, or of another `K`, is in a window of its own.
#[test]
fn a_window_is_one_document_and_one_k_and_keeps_the_document_cell_of_a_write_first() {
    let (a, _da) = engine();
    for place in ["a", "b", "c", "d"] {
        mint(&a, cell_of(identity(), 50, &at(place), K)).unwrap();
    }
    assert_eq!(held(&a), vec![50, 50, 50, 50]);
    mint(&a, cell_of(identity(), 50, &LossAt::Document, K))
        .expect("the whole document is the first place of its write: it enters and evicts `d`");
    let places = || -> Vec<LossAt> {
        let mut places: Vec<LossAt> = rows(&a, Carried::Records)
            .iter()
            .map(|r| r.loss.cell.as_ref().unwrap().parts().unwrap().0)
            .collect();
        places.sort_by_key(|at| (matches!(at, LossAt::Field(_)), at.clone()));
        places
    };
    assert_eq!(places(), vec![LossAt::Document, at("a"), at("b"), at("c")]);
    assert!(
        mint(&a, cell_of(identity(), 50, &at("e"), K)).is_none(),
        "a fifth place is outranked by four"
    );
    assert_eq!(places().len(), 4);
    // another `K` of the same document is a window of its own
    for wall in 1..=3 {
        mint(&a, cell_of(identity(), wall, &at("v"), 8)).unwrap();
    }
    assert_eq!(rows(&a, Carried::Records).len(), 7, "4 of one window and 3 of the other");
    // eight greater cells of the larger `K` do not outrank a cell of the smaller one: they are not in its window
    let (b, _db) = engine();
    for wall in 100..108 {
        mint(&b, cell_of(identity(), wall, &at("v"), 8)).unwrap();
    }
    mint(&b, cell_of(identity(), 1, &at("v"), K)).expect("a window of its own, and empty");
    assert_eq!(rows(&b, Carried::Records).len(), 9);
}

/// Two members that take the same cells in opposite orders, from two minters, hold the same rows: judged at entry over keys that never
/// shrink, the top `K` of what they have seen is the top `K` of the union whatever the order.
#[test]
fn two_members_that_take_the_cells_in_opposite_orders_hold_equal_tables() {
    let (a, _da) = engine();
    let (b, _db) = engine();
    for wall in [10, 12, 14] {
        mint(&a, cell(wall)).unwrap();
    }
    for wall in [11, 13, 15, 16] {
        mint(&b, cell(wall)).unwrap();
    }
    let (from_a, from_b) = (minted_by(&a), minted_by(&b));
    let (x, _dx) = engine();
    let (y, _dy) = engine();
    window(&x, &from_a);
    window(&x, &from_b);
    window(&y, &from_b);
    window(&y, &from_a);
    window(&a, &from_b);
    window(&b, &from_a);
    for (member, e) in [("x", &x), ("y", &y), ("a", &a), ("b", &b)] {
        assert_eq!(held(e), vec![13, 14, 15, 16], "{member}");
    }
    assert_eq!(table(&x, Carried::Records), table(&y, Carried::Records));
    assert_eq!(table(&x, Carried::Records), table(&a, Carried::Records));
    assert_eq!(table(&x, Carried::Records), table(&b, Carried::Records));
}

/// A member that took the evicted entry first and the greater ones after it ends with the same four rows as one that took them the
/// other way; and a key that this member evicted, carried back by a grant from a member that never saw the keys that evicted it, is
/// refused at entry: no row, no observation, counted.
#[test]
fn an_evicted_key_that_comes_back_is_refused() {
    let (a, _da) = engine();
    for wall in 10..=15 {
        mint(&a, cell(wall)).unwrap();
    }
    let entries = minted_by(&a);
    let (x, _dx) = engine();
    window(&x, &entries[..1]);
    assert_eq!(held(&x), vec![10]);
    window(&x, &entries[1..]);
    assert_eq!(held(&x), vec![12, 13, 14, 15], "the first entry was evicted by the later ones");
    // a member that holds only the evicted keys carries them back to `a` in a grant
    let (old, _do) = with_a_collection();
    for wall in [10, 11] {
        mint(&old, cell(wall)).unwrap();
    }
    assert_eq!(held(&old), vec![10, 11]);
    let (told_before, refused) = (told(&a).len(), dropped(&a, "outranked"));
    pull(&old, &a);
    assert_eq!(held(&a), vec![12, 13, 14, 15], "no row");
    assert_eq!(told(&a).len(), told_before, "no observation");
    assert_eq!(dropped(&a, "outranked"), refused + 2, "both refused, and counted");
}

/// More than `K` late versions of one document: the newest `K` are kept, one key each, and a member that took them in two windows holds
/// the same table.
#[test]
fn more_than_k_cells_of_one_document_leave_the_newest_k_and_one_key_each() {
    let (a, _da) = engine();
    let (b, _db) = engine();
    for wall in 1..=9 {
        mint(&a, cell(wall)).unwrap();
    }
    let entries = minted_by(&a);
    window(&b, &entries[..5]);
    window(&b, &entries[5..]);
    assert_eq!(held(&a), vec![6, 7, 8, 9]);
    assert_eq!(table(&a, Carried::Records), table(&b, Carried::Records));
}

/// A member with a collection of its own, which a pull needs a page of.
fn with_a_collection() -> (Engine, tempfile::TempDir) {
    let (e, dir) = engine();
    let notes = e.create_collection(DB, "notes").unwrap();
    e.insert(&notes, bson::doc! { "_id": 1 }).unwrap();
    (e, dir)
}

/// Records that wait for their physical's burial enter the window when the burial promotes them, each one judged there as it enters:
/// the five that waited leave the four greatest, the least having entered first and been evicted.
#[test]
fn records_that_waited_for_their_physical_are_judged_by_the_window_when_it_is_buried() {
    let (a, _da) = engine();
    for wall in [10, 20, 21, 22, 23] {
        mint(&a, cell(wall)).unwrap();
    }
    let (s, _ds) = crate::out_loss_record_tests::holding_orders();
    window(&s, &minted_by(&a));
    assert_eq!(rows(&s, Carried::Pending).len(), 5, "premise: all five wait");
    assert!(held(&s).is_empty());
    assert!(s.drop_collection(DB, NAME).unwrap());
    assert_eq!(held(&s), vec![20, 21, 22, 23]);
    assert_eq!(dropped(&s, "evicted"), 1);
    assert!(rows(&s, Carried::Pending).is_empty());
}

/// A grant carries the rows the sender holds in effect; the receiver judges each at entry. A row that its window refuses is not
/// taken, and a row that outranks the receiver's evicts them, so the tables are equal after the pull in either direction.
#[test]
fn a_carried_row_past_k_is_refused_at_a_join_and_a_greater_one_evicts() {
    let (low, _dl) = with_a_collection();
    let (high, _dh) = with_a_collection();
    for wall in [10, 11, 12, 13] {
        mint(&low, cell(wall)).unwrap();
    }
    for wall in [20, 21, 22, 23] {
        mint(&high, cell(wall)).unwrap();
    }
    let (r, _dr) = with_a_collection();
    pull(&high, &r);
    assert_eq!(held(&r), vec![20, 21, 22, 23]);
    let told_before = told(&r).len();
    pull(&low, &r);
    assert_eq!(
        held(&r),
        vec![20, 21, 22, 23],
        "the carried rows are outranked, so refused at entry"
    );
    assert_eq!(told(&r).len(), told_before, "and told by nothing");
    assert!(dropped(&r, "outranked") >= 4);
    let (s, _ds) = with_a_collection();
    pull(&low, &s);
    assert_eq!(held(&s), vec![10, 11, 12, 13]);
    pull(&high, &s);
    assert_eq!(held(&s), vec![20, 21, 22, 23], "greater rows evict the four");
    assert_eq!(table(&r, Carried::Records), table(&s, Carried::Records));
}

/// A restore puts back the table as it was backed up: a member's rows were windowed when they entered, and a restore enters nothing.
#[test]
fn a_restore_keeps_the_table_as_it_was_backed_up() {
    let (a, _da) = engine();
    for wall in 10..=15 {
        mint(&a, cell(wall)).unwrap();
    }
    let mut bytes = Vec::new();
    a.backup_to(&mut bytes, crate::WalkScope::Request).unwrap();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("restored.redb");
    crate::backup::restore(&path, &mut bytes.as_slice()).unwrap();
    let b = Engine::open(&path).unwrap();
    assert_eq!(table(&b, Carried::Records), table(&a, Carried::Records));
    assert_eq!(held(&b), vec![12, 13, 14, 15]);
}

/// The records of the document `7`, as a `document` collection's lost write makes them.
fn version(wall: u64) -> OutLoss {
    crate::out_loss_record_tests::loss(identity(), lost(wall))
}

/// The walls of the writes `e` holds a record in effect of, split into the `document` collection's and the `field` collection's.
fn held_by_kind(e: &Engine) -> (Vec<u64>, Vec<u64>) {
    let mut documents = Vec::new();
    let mut cells = Vec::new();
    for record in rows(e, Carried::Records) {
        let wall = record.loss.loser.hlc.wall_ms;
        if record.loss.cell.is_some() { cells.push(wall) } else { documents.push(wall) }
    }
    documents.sort_unstable();
    cells.sort_unstable();
    (documents, cells)
}

/// A name that a `document` collection once held and a `field` collection holds now keeps the records of both: those of the lost
/// versions of the `document` collection are not in any window, whatever their number or their stamps, and do not count in the window of
/// the `field` collection's cells of the same document, which do not evict them.
#[test]
fn a_name_that_held_a_document_collection_and_holds_a_field_one_keeps_every_version_and_k_cells() {
    for documents_first in [true, false] {
        let (a, _da) = engine();
        let versions = |a: &Engine| {
            for wall in 100..106 {
                mint(a, version(wall)).expect("a version is minted, whatever the number");
            }
        };
        let cells = |a: &Engine| {
            for wall in 10..16 {
                mint(a, cell(wall)).unwrap();
            }
        };
        if documents_first {
            versions(&a);
            cells(&a);
        } else {
            cells(&a);
            versions(&a);
        }
        let (documents, held_cells) = held_by_kind(&a);
        assert_eq!(
            documents,
            vec![100, 101, 102, 103, 104, 105],
            "every version, first {documents_first}"
        );
        assert_eq!(held_cells, vec![12, 13, 14, 15], "the K greatest cells");
        assert_eq!((dropped(&a, "evicted"), dropped(&a, "outranked")), (2, 0));
    }
}

/// The mixed table travels as it is: a join carries both kinds of row and the joiner judges the cells by the window and the versions by
/// nothing; a backup and its restore keep both.
#[test]
fn a_mixed_table_joins_and_restores_as_the_member_held_it() {
    let (a, _da) = with_a_collection();
    for wall in 100..106 {
        mint(&a, version(wall)).unwrap();
    }
    for wall in 10..16 {
        mint(&a, cell(wall)).unwrap();
    }
    let (b, _db) = with_a_collection();
    mint(&b, cell(30)).unwrap();
    mint(&b, version(99)).unwrap();
    pull(&a, &b);
    let (documents, cells) = held_by_kind(&b);
    assert_eq!(
        documents,
        vec![99, 100, 101, 102, 103, 104, 105],
        "every version, those it held and those it was sent"
    );
    assert_eq!(cells, vec![13, 14, 15, 30], "the window of the cells, judged at entry");

    let mut bytes = Vec::new();
    b.backup_to(&mut bytes, crate::WalkScope::Request).unwrap();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("restored.redb");
    crate::backup::restore(&path, &mut bytes.as_slice()).unwrap();
    let restored = Engine::open(&path).unwrap();
    assert_eq!(table(&restored, Carried::Records), table(&b, Carried::Records));
    assert_eq!(held_by_kind(&restored), held_by_kind(&b));
}

/// A lower event's scan of the oplog reads a kept entry (one never applied) twice, once from the marks of the unapplied and once from the
/// oplog range, and finds the versions a page brought as whole states. Five late single-cell writes of one document, two stored before
/// the higher binding and three kept after it; then the lower binding arrives. CLAIM: the member holds the four greatest cells, which no
/// copy of a cell is counted twice to keep out.
#[test]
fn a_lower_events_scan_that_reads_a_kept_entry_twice_still_mints_the_k_greatest() {
    let w = world_of(MergePolicy::Field);
    let (b, _db) = engine();
    let other = "orders.__stg.b1";
    let deadline = Hlc::new(crate::physical_now_ms() + 60_000, 0);
    b.create_stage(DB, other, MergePolicy::Field, deadline).unwrap();
    let other_creation = everything(&b)
        .into_iter()
        .find(|e| {
            e.kind == OpKind::CreateCollection && e.collection == CollectionId::derive(DB, other)
        })
        .unwrap();
    let (wr, _dw) = engine();
    let orders = wr.create_collection_with_policy(DB, NAME, MergePolicy::Field, None).unwrap();
    wr.insert(&orders, doc! { "_id": 1_i64, "v": 0_i64 }).unwrap();
    let early = everything(&wr);
    pause();
    let mut lates: Vec<Vec<OplogEntry>> = Vec::new();
    let mut known = everything(&wr);
    for i in 1..=5_i64 {
        wr.replace(&orders, &DocId::Int64(1), doc! { "_id": 1_i64, "v": i }, false).unwrap();
        let now = everything(&wr);
        lates.push(now.iter().filter(|e| !known.contains(e)).cloned().collect());
        known = now;
        pause();
    }
    let all: Vec<OplogEntry> = lates.iter().flatten().cloned().collect();
    let low = all.iter().map(|e| e.stamp.hlc.wall_ms).min().unwrap();
    let high = all.iter().map(|e| e.stamp.hlc.wall_ms).max().unwrap();

    let (m, _dm) = engine();
    m.apply_batch(&early).unwrap();
    m.apply_batch(std::slice::from_ref(&w.creation)).unwrap();
    window(&m, std::slice::from_ref(&other_creation));
    window(&m, &lates[0]);
    window(&m, &lates[1]);
    let mut higher = bind_at(&w, high + 200);
    higher.stamp = Stamp::new(Hlc::new(high + 200, 0), b.node_id(), b.epoch());
    higher.body = Some(
        bson::serialize_to_vec(&kimmy_core::CollectionBind {
            db: DB.into(),
            name: NAME.into(),
            physical: other.into(),
        })
        .unwrap(),
    );
    window(&m, std::slice::from_ref(&higher));
    assert!(m.collection_dropped_at(identity()).unwrap().is_some(), "premise: buried");
    window(&m, &lates[2]);
    window(&m, &lates[3]);
    window(&m, &lates[4]);
    assert!(cells(&m).is_empty(), "premise: nothing is late below the binding held");

    window(&m, std::slice::from_ref(&bind_at(&w, low - 1)));

    let want: Vec<(LossAt, Stamp)> = lates[1..].iter().map(|l| (at("v"), l[0].stamp)).collect();
    assert_eq!(cells(&m), want, "CLAIM: the four greatest of five distinct late cells");
    assert_eq!(told(&m).len(), 4, "and each is told once");
}

fn pause() {
    std::thread::sleep(std::time::Duration::from_millis(6));
}

/// The places and lost-write stamps of the cell records `e` holds in effect, ascending.
fn cells(e: &Engine) -> Vec<(LossAt, Stamp)> {
    let mut held: Vec<(LossAt, Stamp)> = rows(e, Carried::Records)
        .into_iter()
        .map(|r| (r.loss.cell.as_ref().expect("a cell record").parts().unwrap().0, r.loss.loser))
        .collect();
    held.sort();
    held
}

/// A key a member evicted is refused when it comes back by the route of a window (an entry sent again) and by the member's own mint (a
/// walk after the eviction), as it is by a grant: no row, no observation, counted as outranked.
#[test]
fn an_evicted_key_is_refused_by_the_window_route_and_by_the_members_own_mint() {
    let (a, _da) = engine();
    for wall in 10..=15 {
        mint(&a, cell(wall)).unwrap();
    }
    let entries = minted_by(&a);
    assert_eq!(held(&a), vec![12, 13, 14, 15], "premise: 10 and 11 were evicted");
    let (told_before, outranked) = (told(&a).len(), dropped(&a, "outranked"));
    window(&a, &entries[..2]);
    assert_eq!(held(&a), vec![12, 13, 14, 15], "no row by the window route");
    assert_eq!(told(&a).len(), told_before, "and no observation");
    assert_eq!(dropped(&a, "outranked"), outranked + 2, "counted, in the outranked slot");
    assert!(
        mint(&a, cell(10)).is_none(),
        "the member's own walk finds the cell again and refuses it"
    );
    assert_eq!(held(&a), vec![12, 13, 14, 15]);
    assert_eq!(told(&a).len(), told_before);
    assert_eq!(dropped(&a, "outranked"), outranked + 3);
    assert_eq!(dropped(&a, "evicted"), 2, "the eviction was counted once, when it happened");
}

/// The counter of a record that is not kept has a slot for each reason, and an eviction and a refusal move their own.
#[test]
fn the_dropped_counters_slots_are_the_reasons_a_record_is_not_kept() {
    assert_eq!(
        crate::OUT_LOSS_DROP_REASONS[crate::out_loss::Dropped::Outranked.index()],
        "outranked"
    );
    assert_eq!(crate::OUT_LOSS_DROP_REASONS[crate::out_loss::Dropped::Evicted.index()], "evicted");
    let (a, _da) = engine();
    for wall in 10..=15 {
        mint(&a, cell(wall)).unwrap();
    }
    assert_eq!(a.out_loss_dropped(), vec![("outranked", 0), ("evicted", 2)]);
    assert!(mint(&a, cell(10)).is_none());
    assert_eq!(a.out_loss_dropped(), vec![("outranked", 1), ("evicted", 2)]);
}

/// A window is graded by the oracle over the test's own writes, not by the product's function: three writes of three cells each (the
/// whole document, `a` and `b`) minted in two opposite orders by two members leave each with the rows the oracle's window names, which
/// are the three whole-document cells and then the newest write's `a`.
#[test]
fn the_cells_two_members_hold_in_opposite_orders_are_the_oracles_window() {
    let places = [LossAt::Document, at("a"), at("b")];
    let forward: Vec<OutLoss> = [20, 30, 40]
        .iter()
        .flat_map(|wall| places.iter().map(move |p| cell_of(identity(), *wall, p, K)))
        .collect();
    let backward: Vec<OutLoss> = forward.iter().rev().cloned().collect();
    let held_by = |order: &[OutLoss]| {
        let (e, _d) = engine();
        for loss in order {
            mint(&e, loss.clone());
        }
        let mut cells: Vec<(u64, (bool, String))> = rows(&e, Carried::Records)
            .iter()
            .map(|r| {
                let (place, _) = r.loss.cell.as_ref().unwrap().parts().unwrap();
                let place = match place {
                    LossAt::Document => (false, String::new()),
                    LossAt::Field(path) => (true, path.to_string()),
                };
                (r.loss.loser.hlc.wall_ms, place)
            })
            .collect();
        cells.sort();
        cells
    };
    let wrote: Vec<(u64, (bool, String))> = [20u64, 30, 40]
        .iter()
        .flat_map(|wall| {
            [(false, ""), (true, "a"), (true, "b")]
                .into_iter()
                .map(move |(field, name)| (*wall, (field, name.to_string())))
        })
        .collect();
    let graded: Vec<(u64, (bool, String))> =
        kimmy_core::out_loss_oracle::window(&wrote, K as usize).into_iter().collect();
    assert_eq!(graded.len(), 4, "premise: the oracle keeps K");
    assert_eq!(held_by(&forward), graded, "oldest first");
    assert_eq!(held_by(&backward), graded, "newest first");
}

/// A grant's merge says it wrote when a record it carried was refused, as the replicated entry's route does: the refusal moves the
/// counter, which the transaction commits, so the transaction is one that wrote.
#[test]
fn a_grant_that_only_refuses_a_carried_record_reports_that_it_wrote() {
    let (a, _da) = engine();
    for wall in 10..=15 {
        mint(&a, cell(wall)).unwrap();
    }
    let evicted: Vec<crate::out_loss::Record> = minted_by(&a)[..1]
        .iter()
        .map(|entry| crate::out_loss::Record::of_entry(entry).unwrap())
        .collect();
    let mut granted = kimmy_core::VersionVector::new();
    granted.observe(evicted[0].entry.stamp);
    let before = dropped(&a, "outranked");
    let txn = a.begin_write(crate::WriterHolder::Replication).unwrap();
    let wrote = crate::out_loss::merge_granted(&txn, &evicted, &granted).unwrap();
    txn.commit().unwrap();
    assert_eq!(dropped(&a, "outranked"), before + 1, "premise: the record was refused and counted");
    assert!(wrote, "a refusal that moved the counter is a write");
}

/// A lower binding's scan of writes of two cells each, fewer writes than `K`, reads a kept entry twice: one cell found twice is one cell,
/// or a copy of a kept entry's cell would take a second place of its own and push out the newest write's second cell.
#[test]
fn a_lower_events_scan_of_two_cell_writes_counts_each_cell_once() {
    let w = world_of(MergePolicy::Field);
    let (b, _db) = engine();
    let other = "orders.__stg.b1";
    let deadline = Hlc::new(crate::physical_now_ms() + 60_000, 0);
    b.create_stage(DB, other, MergePolicy::Field, deadline).unwrap();
    let other_creation = everything(&b)
        .into_iter()
        .find(|e| {
            e.kind == OpKind::CreateCollection && e.collection == CollectionId::derive(DB, other)
        })
        .unwrap();
    let (wr, _dw) = engine();
    let orders = wr.create_collection_with_policy(DB, NAME, MergePolicy::Field, None).unwrap();
    wr.insert(&orders, doc! { "_id": 1_i64, "v": 0_i64, "w": 0_i64 }).unwrap();
    let early = everything(&wr);
    pause();
    let mut lates: Vec<Vec<OplogEntry>> = Vec::new();
    let mut known = everything(&wr);
    for i in 1..=3_i64 {
        wr.replace(&orders, &DocId::Int64(1), doc! { "_id": 1_i64, "v": i, "w": i }, false)
            .unwrap();
        let now = everything(&wr);
        lates.push(now.iter().filter(|e| !known.contains(e)).cloned().collect());
        known = now;
        pause();
    }
    let all: Vec<OplogEntry> = lates.iter().flatten().cloned().collect();
    let low = all.iter().map(|e| e.stamp.hlc.wall_ms).min().unwrap();
    let high = all.iter().map(|e| e.stamp.hlc.wall_ms).max().unwrap();

    let (m, _dm) = engine();
    m.apply_batch(&early).unwrap();
    m.apply_batch(std::slice::from_ref(&w.creation)).unwrap();
    window(&m, std::slice::from_ref(&other_creation));
    window(&m, &lates[0]);
    let mut higher = bind_at(&w, high + 200);
    higher.stamp = Stamp::new(Hlc::new(high + 200, 0), b.node_id(), b.epoch());
    higher.body = Some(
        bson::serialize_to_vec(&kimmy_core::CollectionBind {
            db: DB.into(),
            name: NAME.into(),
            physical: other.into(),
        })
        .unwrap(),
    );
    window(&m, std::slice::from_ref(&higher));
    assert!(m.collection_dropped_at(identity()).unwrap().is_some(), "premise: buried");
    window(&m, &lates[1]);
    window(&m, &lates[2]);
    assert!(cells(&m).is_empty(), "premise: nothing is late below the binding held");

    window(&m, std::slice::from_ref(&bind_at(&w, low - 1)));

    let s = |n: usize| lates[n][0].stamp;
    let want: Vec<(LossAt, Stamp)> =
        vec![(at("v"), s(0)), (at("v"), s(1)), (at("v"), s(2)), (at("w"), s(2))];
    assert_eq!(cells(&m), want, "each write's first cell, then the newest write's second");
}
