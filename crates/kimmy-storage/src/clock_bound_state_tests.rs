//! Step 3, package 3.0 (U1): a snapshot page that carries a document of a `field` collection whose clock is
//! past the bound stops the snapshot at that page, never skips the document. The page is one transaction, so
//! it is rolled back whole; nothing on it is applied, the snapshot does not move and no coverage is granted;
//! the answer is `Ok` (the peer is not at fault), and the same page applies once the document is due. The same
//! holds for a document of a `document` collection: the bound covers every replicated stamp.

use bson::doc;
use kimmy_core::{DocId, MergePolicy};

use crate::{ClockRefusal, Engine, SnapshotProgress, WalkScope};

const SKEW_MS: i64 = 300_000;

/// The page with the creation of each collection it defines made long ago. The receiver's clock is moved back so
/// that the documents are past the bound, and a creation made just now would be past it too: a schema stamp past the
/// bound stops a page before its documents are read (the frame check), and these tests are about the documents.
fn with_honest_definitions(mut page: crate::SnapshotPage) -> crate::SnapshotPage {
    for state in &mut page.collections {
        let long_ago = kimmy_core::Hlc::new(crate::physical_now_ms() - 3_600_000, 0);
        state.created = long_ago;
        state.merge_policy_at = state.merge_policy_at.map(|_| long_ago);
    }
    page
}

fn engine() -> (Engine, tempfile::TempDir) {
    let dir = tempfile::tempdir().unwrap();
    (Engine::open(&dir.path().join("kimmy.redb")).unwrap(), dir)
}

#[test]
fn a_far_future_state_by_snapshot_is_refused_and_the_page_rolls_back() {
    let (a, _da) = engine();
    let ca = a.create_collection_with_policy("shop", "orders", MergePolicy::Field, None).unwrap();
    for i in 0..3i64 {
        a.insert(&ca, doc! { "_id": i, "n": i }).unwrap();
    }
    let page = with_honest_definitions(a.snapshot_page(None, None).unwrap());
    assert_eq!(page.documents.len(), 3, "premise: the page carries the three documents");

    let (b, _db) = engine();
    b.set_clock_offset_for_tests(-(SKEW_MS + 10_000));
    let mut progress = SnapshotProgress::whole_database();
    let applied = b
        .apply_snapshot_page(a.node_id(), &mut progress, &page)
        .expect("state refused: vv: the page was answered with an error, not Ok(clock_refused)");

    let stop = applied.clock_refused.as_ref().expect("state refused: vv, but nothing was refused");
    assert_eq!(stop.reason, ClockRefusal::Vv, "state refused: vv");
    assert!(!progress.is_complete(), "the snapshot did not complete: a stop, not a skip");
    let cb = b.get_collection("shop", "orders").expect("the definitions are applied first");
    assert_eq!(
        b.count(&cb, WalkScope::Request).unwrap(),
        0,
        "the page rolled back whole: B holds none of its documents"
    );
    assert_eq!(b.held_len().unwrap(), 0, "and no held mark");
    assert_eq!(b.clock_refusals().len(), 1, "counted once, by origin");

    // Due: the same page, under the same progress, applies.
    b.set_clock_offset_for_tests(0);
    let applied = b.apply_snapshot_page(a.node_id(), &mut progress, &page).unwrap();
    assert!(applied.clock_refused.is_none(), "{applied:?}");
    assert_eq!(b.count(&cb, WalkScope::Request).unwrap(), 3, "applied once due");
    assert!(progress.is_complete());
}

/// A carried delete of a `field` document past the bound STOPS THE PAGE, as a far-future page document does (C1;
/// ADR-163's addendum): the carried delete is no longer judged by the sender's coverage first, so its own bound is
/// asked (`apply_carried_field_tombstone`, U1), and the page is rolled back whole: nothing recorded, the snapshot not
/// moved; once due, the same page applies it. It was "is not taken, and comes by entries once it is due", when the gate
/// passed the delete over against the page's clamped coverage, so the bound was never asked here.
#[test]
fn a_far_future_carried_delete_of_a_field_document_stops_the_page_and_applies_once_due() {
    let (a, _da) = engine();
    let ca = a.create_collection_with_policy("shop", "orders", MergePolicy::Field, None).unwrap();
    let x = a.insert(&ca, doc! { "_id": 1 }).unwrap();
    std::thread::sleep(std::time::Duration::from_millis(3));
    a.delete(&ca, &x).unwrap();
    let page = with_honest_definitions(a.snapshot_page(None, None).unwrap());
    assert!(!page.deleted_documents.is_empty(), "premise: the page carries the delete");

    let (b, _db) = engine();
    b.set_clock_offset_for_tests(-(SKEW_MS + 10_000));
    let mut progress = SnapshotProgress::whole_database();
    let applied = b
        .apply_snapshot_page(a.node_id(), &mut progress, &page)
        .expect("the page is answered, with the stop");

    assert!(applied.clock_refused.is_some(), "a stop of the page: {applied:?}");
    assert!(!progress.is_complete(), "the snapshot did not move");
    if let Ok(cb) = b.get_collection("shop", "orders") {
        assert_eq!(
            crate::docs::record_stamp(&b, &cb, &DocId::Int64(1)).unwrap(),
            None,
            "nothing was recorded for the document"
        );
    }

    b.set_clock_offset_for_tests(0);
    let applied = b.apply_snapshot_page(a.node_id(), &mut progress, &page).unwrap();
    assert!(applied.clock_refused.is_none() && progress.is_complete(), "{applied:?}");
    let cb = b.get_collection("shop", "orders").unwrap();
    assert!(
        crate::docs::record_stamp(&b, &cb, &DocId::Int64(1)).unwrap().is_some(),
        "once due, the same page applies the delete"
    );
}

/// The audit of every route that writes a document record (and so a tombstone or a merge state) is in
/// `q7-step3-u1-plan.md`; this is its tripwire. A file of production code that builds a `DocRecord` is a route
/// a stamp or a state can enter by, and U1 holds only the routes it names to the bound. A new one fails here
/// until it is placed in the table (through the choke point, or
/// shown to carry no remote stamp or state) and added below.
#[test]
fn every_file_that_writes_a_document_record_is_a_route_the_audit_names() {
    let known: std::collections::BTreeSet<&str> = [
        // A test seam only (`test-hooks`, which only `[dev-dependencies]` turn on), never a product route: a live record
        // over a live one under the document's own stored stamp; no remote stamp or state, the count unmoved.
        // The four drop seams (`test-hooks` only) WRITE NOTHING, and so add no file here: S-db in engine.rs, S-floor in
        // docs.rs, S-sweep and S-shadow in late_drop.rs, all four held in lib.rs (`drop_seams`), which builds no
        // document record and is not named.
        "engine.rs",
        "docs.rs", // local writes, the document policy's apply, and the field apply behind the choke point
        "late_drop.rs", // a drop's bare tombstones, stamped by the (collection-level) drop entry
        "modify.rs", // a local update's write
        "rewind.rs", // a local rewind of this member's own records
        "vector_rewind.rs", // a local rewind of this member's own vector records
        "snapshot.rs", // the bare tombstone (document policy only: a field tombstone is joined behind the choke point)
    ]
    .into_iter()
    .collect();
    let mut found = std::collections::BTreeSet::new();
    let src = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
    for entry in std::fs::read_dir(&src).unwrap() {
        let path = entry.unwrap().path();
        let name = path.file_name().unwrap().to_string_lossy().to_string();
        if !name.ends_with(".rs") || name.ends_with("_tests.rs") {
            continue;
        }
        let text = std::fs::read_to_string(&path).unwrap();
        let production = text.split("#[cfg(test)]\nmod tests {").next().unwrap();
        if production.contains("DocRecord::tombstone(") || production.contains("DocRecord::live(") {
            found.insert(name);
        }
    }
    let found: std::collections::BTreeSet<&str> = found.iter().map(String::as_str).collect();
    assert_eq!(
        found, known,
        "a file that writes a document record is not in the audit of U1's routes: place it in \
         q7-step3-u1-plan.md and here"
    );
}

/// A snapshot page's documents of a `document` collection are bounded like a field collection's: the page stops, is
/// rolled back whole, and applies once the document is due. Before, they were applied and their stamps witnessed.
#[test]
fn a_far_future_document_of_a_document_collection_by_snapshot_is_refused_and_the_page_rolls_back() {
    let (a, _da) = engine();
    let ca = a.create_collection_with_policy("shop", "notes", MergePolicy::Document, None).unwrap();
    for i in 0..3i64 {
        a.insert(&ca, doc! { "_id": i, "n": i }).unwrap();
    }
    let page = with_honest_definitions(a.snapshot_page(None, None).unwrap());
    assert_eq!(page.documents.len(), 3, "premise: the page carries the three documents");

    let (b, _db) = engine();
    b.set_clock_offset_for_tests(-(SKEW_MS + 10_000));
    let mut progress = SnapshotProgress::whole_database();
    let applied = b.apply_snapshot_page(a.node_id(), &mut progress, &page).unwrap();

    let stop = applied.clock_refused.as_ref().expect("a document past the bound is refused");
    assert_eq!(stop.reason, ClockRefusal::Stamp);
    assert!(!progress.is_complete(), "a stop, not a skip");
    let cb = b.get_collection("shop", "notes").expect("the definitions are applied first");
    assert_eq!(b.count(&cb, WalkScope::Request).unwrap(), 0, "the page rolled back whole");
    assert_eq!(
        b.witnessed_vector().unwrap().get(a.origin()),
        kimmy_core::Hlc::ZERO,
        "nothing the page carried was witnessed"
    );

    b.set_clock_offset_for_tests(0);
    let applied = b.apply_snapshot_page(a.node_id(), &mut progress, &page).unwrap();
    assert!(applied.clock_refused.is_none(), "{applied:?}");
    assert_eq!(b.count(&cb, WalkScope::Request).unwrap(), 3, "applied once due");
}
