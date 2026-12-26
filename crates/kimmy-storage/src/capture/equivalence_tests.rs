//! The check itself: what it has to find, what it must not report, and what it says.

use bson::doc;
use kimmy_core::DocId;
use redb::{ReadableDatabase, ReadableTable};

use super::recorder::faults;
use super::{Barrier, Captured, numbers};
use crate::{Engine, WriterHolder, tables};

fn engine() -> (Engine, tempfile::TempDir) {
    let dir = tempfile::tempdir().unwrap();
    let mut engine = Engine::open(&dir.path().join("kimmy.redb")).unwrap();
    engine.check_captures();
    (engine, dir)
}

fn found(engine: &Engine) -> Vec<String> {
    engine.capture_check().found()
}

/// A table left out of the capture is found, whichever it is of those an insert writes.
#[test]
fn a_table_left_out_of_the_capture_is_found() {
    let insert_writes = [
        "DOCS",
        "OPLOG",
        "OPLOG_ARRIVAL",
        "OPLOG_ARRIVAL_SEQ",
        "OPLOG_VERSIONS",
        "OPLOG_WITNESSED",
        "LIVE_COUNTS",
        "LIVE_COUNTS_THROUGH",
        "LIVE_DIGESTS",
        "LIVE_DIGESTS_THROUGH",
    ];
    for constant in insert_writes {
        let (engine, _dir) = engine();
        let coll = engine.create_collection("shop", "orders").unwrap();
        engine.insert(&coll, doc! { "_id": 1i64 }).unwrap();
        assert_eq!(found(&engine), Vec::<String>::new(), "premise: nothing is left out yet");
        let number = numbers::TABLES.iter().find(|(_, name)| *name == constant).unwrap().0;
        faults::without_table(number, || engine.insert(&coll, doc! { "_id": 2i64 }).unwrap());
        let found = found(&engine);
        assert_eq!(found.len(), 1, "{constant} is left out: {found:?}");
        let table = numbers::name_of(number).unwrap();
        assert!(found[0].contains(&format!("table: {table}\n")), "{constant}: {}", found[0]);
        // What was missed once is not reported again for what comes after it.
        engine.insert(&coll, doc! { "_id": 3i64 }).unwrap();
        assert_eq!(engine.capture_check().found().len(), 1);
    }
}

/// The report names the table, the key, both values and the call that began the transaction.
#[test]
fn a_report_says_where_the_difference_is_and_which_commit_made_it() {
    let (engine, _dir) = engine();
    let begun_at = line!() + 1;
    let txn = engine.begin_write(WriterHolder::Ddl).unwrap();
    faults::without_table(1, || {
        txn.open_table(tables::META).unwrap().insert("a row", [0xab, 0xcd].as_slice()).unwrap();
    });
    txn.commit().unwrap();
    let report = found(&engine).pop().expect("a difference");
    for part in [
        &format!("begun at: {}:{begun_at}:", file!()),
        "table: meta\n",
        "key: \"a row\"\n",
        "in the store: 2 bytes: abcd\n",
        "after replay: no such row",
    ] {
        assert!(report.contains(part), "{part:?} is in {report}");
    }
}

/// A row that the capture deletes and the store keeps is a difference too, and so is one of another value.
#[test]
fn a_row_the_store_does_not_have_is_found() {
    let (engine, _dir) = engine();
    let put = |value: &[u8]| {
        let txn = engine.begin_write(WriterHolder::Ddl).unwrap();
        txn.open_table(tables::META).unwrap().insert("a row", value).unwrap();
        txn.commit().unwrap();
    };
    put(&[1]);
    faults::without_table(1, || put(&[2]));
    let report = found(&engine).pop().expect("another value is a difference");
    assert!(
        report.contains("in the store: 1 bytes: 02")
            && report.contains("after replay: 1 bytes: 01")
    );

    let txn = engine.begin_write(WriterHolder::Ddl).unwrap();
    faults::without_table(1, || {
        txn.open_table(tables::META).unwrap().remove("a row").unwrap();
    });
    txn.commit().unwrap();
    let report = found(&engine).pop().unwrap();
    assert!(report.contains("in the store: no such row"), "{report}");
}

/// A test may write to the file behind its engine: that is not the capture's, and the next commit is still checked.
#[test]
fn a_write_behind_the_engine_is_no_difference() {
    let (engine, _dir) = engine();
    let coll = engine.create_collection("shop", "orders").unwrap();
    {
        let db = engine.db();
        let txn = db.begin_write().unwrap();
        txn.open_table(tables::META).unwrap().insert("behind", [1].as_slice()).unwrap();
        txn.commit().unwrap();
    }
    engine.insert(&coll, doc! { "_id": 1i64 }).unwrap();
    assert_eq!(found(&engine), Vec::<String>::new());
    faults::without_table(numbers::DOCS, || engine.insert(&coll, doc! { "_id": 2i64 }).unwrap());
    assert_eq!(found(&engine).len(), 1);
}

/// A large store is not read whole after each commit. A row that is missing is found at once all the same, by the number
/// of rows, and one of another value when the store is next read, with how many commits it may have come from.
#[test]
fn a_difference_in_a_large_store_is_found() {
    let (engine, _dir) = engine();
    let put = |keys: std::ops::Range<u32>, value: u8| {
        let txn = engine.begin_write(WriterHolder::Ddl).unwrap();
        {
            let mut meta = txn.open_table(tables::META).unwrap();
            for key in keys {
                meta.insert(format!("row {key:05}").as_str(), [value].as_slice()).unwrap();
            }
        }
        txn.commit().unwrap();
    };
    put(0..1, 0);
    put(0..6_400, 1);
    put(0..1, 1);
    faults::without_table(1, || put(6_400..6_401, 1));
    let report = found(&engine).pop().expect("a missing row is found at its commit");
    assert!(
        report.contains("key: \"row 06400\"") && !report.contains("one of the last"),
        "{report}"
    );

    put(0..1, 1);
    faults::without_table(1, || put(7..8, 2));
    assert_eq!(found(&engine).len(), 1, "premise: the store is not read whole yet");
    put(100..101, 1);
    assert_eq!(found(&engine).len(), 1, "premise: nor after the next commit");
    put(200..600, 1);
    let reports = found(&engine);
    assert_eq!(reports.len(), 2);
    assert!(reports[1].contains("key: \"row 00007\""), "{}", reports[1]);
    assert!(reports[1].contains("one of the last 3 commits"), "{}", reports[1]);
}

/// The last commits of a large store, which no later one reads it whole for, are read when the engine goes.
#[test]
fn a_difference_in_the_last_commits_of_a_large_store_is_found() {
    let (engine, _dir) = engine();
    let put = |keys: std::ops::Range<u32>, value: u8| {
        let txn = engine.begin_write(WriterHolder::Ddl).unwrap();
        {
            let mut meta = txn.open_table(tables::META).unwrap();
            for key in keys {
                meta.insert(format!("row {key:05}").as_str(), [value].as_slice()).unwrap();
            }
        }
        txn.commit().unwrap();
    };
    put(0..1, 0);
    put(0..6_400, 1);
    faults::without_table(1, || put(7..8, 2));
    put(100..101, 1);
    let found = engine.capture_check().found_to_the_end();
    assert_eq!(*found.lock(), Vec::<String>::new(), "premise: the store is not read whole yet");
    drop(engine);
    let found = found.lock();
    assert_eq!(found.len(), 1, "{found:?}");
    assert!(found[0].contains("key: \"row 00007\""), "{}", found[0]);
    assert!(found[0].contains("one of the last 2 commits"), "{}", found[0]);
}

/// A barrier leaves nothing to compare. What follows it is compared from the store as the barrier left it.
#[test]
fn a_commit_after_a_barrier_is_checked() {
    let (engine, _dir) = engine();
    let coll = engine.create_collection("shop", "orders").unwrap();
    engine.insert(&coll, doc! { "_id": 1i64, "v": 1 }).unwrap();
    engine.capture_check().take_captured();
    let v = kimmy_core::IndexField::ascending("v");
    engine.create_index("shop", "orders", vec![v], false, None).unwrap();
    let captured = engine.capture_check().take_captured();
    assert!(captured.contains(&Captured::Barrier(Barrier::IndexBuild)), "{captured:?}");
    let coll = engine.get_collection("shop", "orders").unwrap();
    engine.replace(&coll, &DocId::Int64(1), doc! { "_id": 1i64, "v": 2 }, false).unwrap();
    assert_eq!(found(&engine), Vec::<String>::new());
    let index = numbers::TABLES.iter().find(|(_, name)| *name == "INDEX_ENTRIES").unwrap().0;
    faults::without_table(index, || {
        engine.replace(&coll, &DocId::Int64(1), doc! { "_id": 1i64, "v": 3 }, false).unwrap()
    });
    assert!(found(&engine)[0].contains("table: index_entries"));
}

/// A frame that the log has no room for: its transaction is not committed yet, and commits whole and durable after that.
#[test]
fn a_frame_may_become_a_barrier_after_it_is_built() {
    let (engine, dir) = engine();
    let db = engine.db();
    let txn = db.begin_write().unwrap();
    let mut txn = engine.recorded(txn);
    txn.open_table(tables::META).unwrap().insert("k", [1].as_slice()).unwrap();
    let mut captured = txn.take_captured().unwrap();
    assert!(matches!(&captured, Captured::Frame(payload) if payload.items == 1), "{captured:?}");
    captured.no_room();
    assert_eq!(captured, Captured::Barrier(Barrier::NoRoom));
    txn.set_durability(redb::Durability::Immediate).unwrap();
    txn.commit().unwrap();
    drop(engine);
    let engine = Engine::open(&dir.path().join("kimmy.redb")).unwrap();
    let txn = engine.db().begin_read().unwrap();
    let meta = txn.open_table(tables::META).unwrap();
    let row = meta.get("k").unwrap().unwrap();
    assert_eq!(row.value(), [1]);

    let mut built = Captured::Barrier(Barrier::IndexBuild);
    built.no_room();
    assert_eq!(built, Captured::Barrier(Barrier::IndexBuild), "the first cause stays");
}

/// Without the check, an engine records nothing, and its transactions have no recorder.
#[test]
fn an_engine_records_nothing_unless_it_is_asked_to() {
    super::equivalence::not_in_this_test();
    let dir = tempfile::tempdir().unwrap();
    let engine = Engine::open(&dir.path().join("kimmy.redb")).unwrap();
    assert!(!engine.records_commits());
    let db = engine.db();
    let txn = db.begin_write().unwrap();
    let mut txn = engine.recorded(txn);
    txn.open_table(tables::META).unwrap().insert("k", [1].as_slice()).unwrap();
    assert_eq!(txn.take_captured(), None);
}
