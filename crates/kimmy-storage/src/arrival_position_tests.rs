//! An arrival position is never given out again (fault 18, part 1; plan row RA-7): once a position has named an entry, no
//! later entry is given it, whatever removed the first (retention, a rewind) and across a restart or a repair of the
//! index. Every claim reads the arrival index from its table. Claims are written as what should hold; a failure at a
//! "premise:" line says nothing about the product. The move of an applied marked entry is its leg in `log_keeps_tests`.

use std::time::Duration;

use bson::doc;
use kimmy_core::{Hlc, OplogEntry, VersionVector};
use redb::{ReadableDatabase, ReadableTable};

use crate::engine::WriterHolder;
use crate::{CollectionMeta, Engine, PeerWindow, RetentionPolicy, SyncOutcome, WalkScope, tables};

const DB: &str = "app";

fn engine() -> (Engine, tempfile::TempDir) {
    let dir = tempfile::tempdir().unwrap();
    (Engine::open(&dir.path().join("kimmy.redb")).unwrap(), dir)
}

fn reopen(engine: Engine, dir: &tempfile::TempDir) -> Engine {
    drop(engine);
    Engine::open(&dir.path().join("kimmy.redb")).unwrap()
}

fn pause() {
    std::thread::sleep(Duration::from_millis(5));
}

fn everything(from: &Engine) -> Vec<OplogEntry> {
    from.entries_for_peer(Hlc::ZERO, 100_000, WalkScope::Background).unwrap().entries
}

/// The newest write of `from`'s own in its log.
fn own_latest(from: &Engine) -> OplogEntry {
    everything(from)
        .into_iter()
        .rfind(|e| e.stamp.node == from.node_id())
        .expect("premise: a write of its own")
}

/// `entries` as one window served contiguously from the receiver's own position.
fn window(to: &Engine, entries: &[OplogEntry]) -> SyncOutcome {
    let mut theirs = VersionVector::default();
    for entry in entries {
        theirs.observe(entry.stamp);
    }
    let mine = to.witnessed_vector().unwrap();
    let mut outcome = SyncOutcome::default();
    to.apply_peer_window_into(
        &theirs,
        Some(&mine),
        entries,
        PeerWindow {
            scanned_to: entries.last().map_or(Hlc::ZERO, |e| e.stamp.hlc),
            exhausted: true,
            passed_through: None,
            asked_partial: false,
        },
        &mut outcome,
    )
    .unwrap();
    outcome
}

fn orders(e: &Engine) -> CollectionMeta {
    e.get_collection(DB, "orders").unwrap()
}

/// `on`'s own insert of document `id`, and its entry.
fn writes(on: &Engine, id: i64) -> OplogEntry {
    on.insert(&orders(on), doc! { "_id": id }).unwrap();
    own_latest(on)
}

/// The arrival index's rows, read from its table: position, and the oplog key it names.
fn arrival_rows(e: &Engine) -> Vec<(u64, Vec<u8>)> {
    let txn = e.db().begin_read().unwrap();
    let arrival = txn.open_table(tables::OPLOG_ARRIVAL).unwrap();
    arrival
        .iter()
        .unwrap()
        .map(|row| {
            let (seq, key) = row.unwrap();
            (seq.value(), key.value().to_vec())
        })
        .collect()
}

/// The highest position the index holds now. Taken before a removal, it is the highest ever given.
fn highest_given(e: &Engine) -> u64 {
    arrival_rows(e).last().expect("premise: the index holds a position").0
}

/// The position the index's own table gives the entry stamped like `entry`.
fn position_of(e: &Engine, entry: &OplogEntry) -> u64 {
    let key = crate::codec::oplog_key(&entry.stamp);
    arrival_rows(e)
        .into_iter()
        .find(|(_, named)| named.as_slice() == key.as_slice())
        .expect("premise: the entry has a row in the index")
        .0
}

/// The world: `a` holds `orders`; `b`'s insert of document 1 (`r`) is made first, and `a`'s insert of document 2
/// (`mine`) after it; `r` then reaches `a` by a served window, and lies after `mine` in arrival order though it is older.
struct World {
    a: Engine,
    da: tempfile::TempDir,
    _b: (Engine, tempfile::TempDir),
    r: OplogEntry,
    mine: OplogEntry,
}

fn world() -> World {
    let (a, da) = engine();
    a.create_collection(DB, "orders").unwrap();
    let (b, db) = engine();
    window(&b, &everything(&a));
    pause();
    let r = writes(&b, 1);
    pause();
    let mine = writes(&a, 2);
    assert!(
        r.stamp.hlc.wall_ms < mine.stamp.hlc.wall_ms,
        "premise: r is the older, by its millisecond"
    );
    window(&a, std::slice::from_ref(&r));
    assert_eq!(
        arrival_rows(&a).last().map(|(_, key)| key.clone()),
        Some(crate::codec::oplog_key(&r.stamp).to_vec()),
        "premise: r holds the last arrival row"
    );
    World { a, da, _b: (b, db), r, mine }
}

/// The product's retention pass, its clock set so that `r` expires and `mine` does not. Returns the highest position given
/// before it.
fn retention_removes_r(w: &World) -> u64 {
    let highest = highest_given(&w.a);
    w.a.collect_garbage_at(w.mine.stamp.hlc.wall_ms + 1_000, RetentionPolicy::new(1, u64::MAX))
        .unwrap();
    assert!(!w.a.has_oplog_entry(&w.r.stamp).unwrap(), "premise: retention removed r");
    assert!(w.a.has_oplog_entry(&w.mine.stamp).unwrap(), "premise: and kept mine");
    assert!(highest_given(&w.a) < highest, "premise: the last arrival row went with r");
    highest
}

/// Leg (a). Retention removes the last arrival; `a` then writes.
#[test]
fn a_write_after_retention_removed_the_last_arrival_takes_a_position_never_given() {
    let w = world();
    let highest = retention_removes_r(&w);

    let next = writes(&w.a, 3);

    assert!(
        position_of(&w.a, &next) > highest,
        "CLAIM: the write's position is above every one ever given ({highest})"
    );
}

/// Leg (b). The same, with `a` restarted between the removal and the write.
#[test]
fn a_write_after_a_restart_takes_a_position_never_given() {
    let w = world();
    let highest = retention_removes_r(&w);
    let World { a, da, _b, .. } = w;
    let a = reopen(a, &da);

    let next = writes(&a, 3);

    assert!(
        position_of(&a, &next) > highest,
        "CLAIM: the write's position is above every one ever given ({highest})"
    );
}

/// Leg (c). The same restart, at which the open repairs the index: hand-built, `mine`'s row is taken out of the position
/// half (the stamp half still names it), so the open finds the halves short and repairs from the oplog.
#[test]
fn a_write_after_the_open_repaired_the_index_takes_a_position_never_given() {
    let w = world();
    let highest = retention_removes_r(&w);
    let at = position_of(&w.a, &w.mine);
    let txn = w.a.begin_write(WriterHolder::Ddl).unwrap();
    {
        let mut arrival = txn.open_table(tables::OPLOG_ARRIVAL).unwrap();
        assert!(arrival.remove(at).unwrap().is_some(), "premise: mine's row is taken out");
    }
    txn.commit().unwrap();
    let World { a, da, mine, _b, .. } = w;

    let a = reopen(a, &da);

    assert_eq!(position_of(&a, &mine), at, "premise: the repair ran, and gave mine its row back");
    let next = writes(&a, 3);
    assert!(
        position_of(&a, &next) > highest,
        "CLAIM: the write's position is above every one ever given ({highest})"
    );
}

/// Leg (c), the other half: both of `mine`'s rows are taken out by hand, so the open's repair finds a stamp neither
/// half knows and gives it the next position. That position too is one never given.
#[test]
fn an_entry_the_open_gives_a_new_position_takes_one_never_given() {
    let w = world();
    let highest = retention_removes_r(&w);
    let at = position_of(&w.a, &w.mine);
    let key = crate::codec::oplog_key(&w.mine.stamp);
    let txn = w.a.begin_write(WriterHolder::Ddl).unwrap();
    {
        let mut arrival = txn.open_table(tables::OPLOG_ARRIVAL).unwrap();
        assert!(arrival.remove(at).unwrap().is_some(), "premise: mine's position row is taken out");
        let mut by_stamp = txn.open_table(tables::OPLOG_ARRIVAL_SEQ).unwrap();
        assert!(by_stamp.remove(key.as_slice()).unwrap().is_some(), "premise: and its stamp row");
    }
    txn.commit().unwrap();
    let World { a, da, mine, _b, .. } = w;

    let a = reopen(a, &da);

    let given = position_of(&a, &mine);
    assert!(
        given > highest,
        "CLAIM: the repair gives mine a position never given (above {highest}): it gave {given}"
    );
}

/// A removal of LOWER positions after a removal of higher ones: a rewind takes the last two arrivals, then retention takes
/// older ones below them. The high-water the rewind left is not lowered: the next write is still above every position
/// ever given.
#[test]
fn a_removal_of_lower_positions_after_higher_ones_gives_no_position_again() {
    let (a, _da) = engine();
    a.create_collection(DB, "orders").unwrap();
    let older = writes(&a, 1);
    pause();
    let target = writes(&a, 2);
    pause();
    let above = [writes(&a, 3), writes(&a, 4)];
    let highest = highest_given(&a);
    a.rewind_to(target.stamp.hlc).unwrap();
    assert!(
        above.iter().all(|e| !a.has_oplog_entry(&e.stamp).unwrap()),
        "premise: the rewind removed the two last arrivals"
    );
    let below = position_of(&a, &older);
    assert!(
        older.stamp.hlc.wall_ms < target.stamp.hlc.wall_ms,
        "premise: older is older by its ms"
    );

    a.collect_garbage_at(target.stamp.hlc.wall_ms + 1_000, RetentionPolicy::new(1, u64::MAX))
        .unwrap();

    assert!(!a.has_oplog_entry(&older.stamp).unwrap(), "premise: retention removed older");
    assert!(a.has_oplog_entry(&target.stamp).unwrap(), "premise: and kept the target");
    assert!(below < highest, "premise: what retention removed lies below what the rewind removed");
    let next = writes(&a, 5);
    assert!(
        position_of(&a, &next) > highest,
        "CLAIM: the write's position is above every one ever given ({highest})"
    );
}

/// Leg (e). A rewind removes the last arrivals; `a` then writes. (Plan 4: a rewind never lowers the high-water.)
#[test]
fn a_write_after_a_rewind_removed_the_last_arrivals_takes_a_position_never_given() {
    let (a, _da) = engine();
    a.create_collection(DB, "orders").unwrap();
    let target = writes(&a, 1);
    pause();
    let above = [writes(&a, 2), writes(&a, 3)];
    let highest = highest_given(&a);

    a.rewind_to(target.stamp.hlc).unwrap();

    assert!(
        above.iter().all(|e| !a.has_oplog_entry(&e.stamp).unwrap()),
        "premise: the rewind removed the writes above its target"
    );
    assert!(highest_given(&a) < highest, "premise: and their arrival rows");
    let next = writes(&a, 4);
    assert!(
        position_of(&a, &next) > highest,
        "CLAIM: the write's position is above every one ever given ({highest})"
    );
}
