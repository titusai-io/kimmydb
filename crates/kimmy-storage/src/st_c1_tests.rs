//! C1. A snapshot page's carried
//! DOCUMENT delete is applied whether or not the sender's coverage names its stamp, and is refused only where its stamp is
//! beyond this member's clock bound, which stops the page:
//! - C1-1: a member that took a delete bare, above its own vector, serves a whole snapshot: no receiver claims the older
//!   delete the bare one replaced while it holds the document live;
//! - C1-2 and C1-2b: an uncovered delete past the clock bound stops the page, over nothing and over a live document;
//! - C1-3: over nothing, it is held as a span (4d-3's), reached by the uncovered route;
//! - C1-4: the delete's own entry still lands, once;
//! - C1-5: the same in a `field` collection; C1-6: under `Converge`.
//!
//! C1-7, that a collection's drop keeps ADR-163's gate, is ADR-163's own snapshot.rs row
//! `a_whole_database_page_ignores_a_denial_its_senders_coverage_does_not_name`.
//!
//! Claims are written as what should hold; a failure at a "premise:" line says nothing about the product.

use bson::doc;
use kimmy_core::{DocId, Hlc, MergePolicy, OpKind, OplogEntry, Stamp, VersionVector};

use crate::snapshot::{SNAPSHOT_PAGE, SnapshotProgress};
use crate::sync::{PeerWindow, SyncOutcome};
use crate::{Engine, WalkScope};

/// How far a receiver's clock is moved back so that a delete made just now is past its bound (as
/// `clock_bound_state_tests` does).
const SKEW_MS: i64 = 300_000;

fn engine() -> (Engine, tempfile::TempDir) {
    let dir = tempfile::tempdir().unwrap();
    (Engine::open(&dir.path().join("kimmy.redb")).unwrap(), dir)
}

/// What a peer is served of `from`.
fn served(from: &Engine) -> Vec<OplogEntry> {
    from.entries_for_peer(Hlc::ZERO, 100_000, WalkScope::Background).unwrap().entries
}

fn later() {
    std::thread::sleep(std::time::Duration::from_millis(5));
}

fn orders(e: &Engine) -> crate::CollectionMeta {
    e.get_collection("shop", "orders").unwrap()
}

fn one() -> DocId {
    DocId::Int64(1)
}

fn live(e: &Engine) -> bool {
    e.get(&orders(e), &one()).unwrap().is_some()
}

/// The stamp of the record `e` stores for document 1, live or a tombstone.
fn record(e: &Engine) -> Option<Stamp> {
    crate::docs::record_stamp(e, &orders(e), &one()).unwrap()
}

fn claims(e: &Engine, write: &Stamp) -> bool {
    e.witnessed_vector().unwrap().get(write.origin()) >= write.hlc
}

/// The newest delete of document 1 in `e`'s own log.
fn its_delete(e: &Engine) -> Stamp {
    served(e)
        .into_iter()
        .filter(|x| x.kind == OpKind::Delete && x.doc_id.as_ref() == Some(&one()))
        .map(|x| x.stamp)
        .max()
        .expect("premise: a delete of document 1")
}

/// `to` takes `from`'s whole snapshot, page by page.
fn take_whole(to: &Engine, from: &Engine) {
    let mut progress = SnapshotProgress::whole_database();
    let mut pages_applied = 0;
    while !progress.is_complete() {
        let page = from.snapshot_page(progress.after().cloned(), progress.scope()).unwrap();
        let applied = crate::test_pull::counted(
            &mut pages_applied,
            8,
            to.apply_snapshot_page(from.node_id(), &mut progress, &page).unwrap(),
        );
        assert!(
            applied.clock_refused.is_none(),
            "premise: no page is stopped by the clock: {applied:?}"
        );
    }
}

/// `entries` taken by `b` in a window a peer served (a pull's).
fn window(b: &Engine, entries: &[OplogEntry]) {
    let mut theirs = VersionVector::default();
    for entry in entries {
        theirs.observe(entry.stamp);
    }
    let mine = b.witnessed_vector().unwrap();
    b.apply_peer_window_into(
        &theirs,
        Some(&mine),
        entries,
        PeerWindow {
            scanned_to: entries.last().map_or(Hlc::ZERO, |e| e.stamp.hlc),
            exhausted: true,
            passed_through: None,
            asked_partial: false,
        },
        &mut SyncOutcome::default(),
    )
    .unwrap();
}

/// C1's world: A holds more rows than a page,
/// document 1 sorting first; B and M2 take them. A deletes document 1 (d1); later B, which has not heard d1, deletes it
/// too (w). A takes ONE page of B's whole snapshot, said to be: a snapshot that stopped between two pages. So A stores w
/// bare over d1, and A's own vector covers d1 and not w. M2 holds the document live and has heard neither delete.
struct World {
    a: Engine,
    b: Engine,
    m2: Engine,
    _dirs: Vec<tempfile::TempDir>,
    d1: Stamp,
    w: Stamp,
}

fn world(policy: MergePolicy) -> World {
    let ((a, da), (b, db), (m2, dm)) = (engine(), engine(), engine());
    a.create_collection_with_policy("shop", "orders", policy, None).unwrap();
    for id in 1..=(SNAPSHOT_PAGE as i64 + 40) {
        a.insert(&orders(&a), doc! { "_id": id }).unwrap();
    }
    let rows = served(&a);
    b.apply_batch(&rows).unwrap();
    m2.apply_batch(&rows).unwrap();
    assert!(live(&b) && live(&m2), "premise: B and M2 hold document 1");
    later();
    assert!(a.delete(&orders(&a), &one()).unwrap(), "premise: A deletes (d1)");
    let d1 = its_delete(&a);
    later();
    assert!(b.delete(&orders(&b), &one()).unwrap(), "premise: B deletes (w)");
    let w = its_delete(&b);
    assert!(w.hlc > d1.hlc, "premise: B's delete is the newer");

    let page = b.snapshot_page(None, None).unwrap();
    assert!(page.next.is_some(), "premise: B's snapshot has another page");
    assert!(
        page.deleted_documents.iter().any(|tombstone| tombstone.stamp == w),
        "premise: its first page carries w"
    );
    let mut progress = SnapshotProgress::whole_database();
    a.apply_snapshot_page(b.node_id(), &mut progress, &page).unwrap();
    assert!(!progress.is_complete(), "premise: A's snapshot from B stops after one page");
    assert!(
        record(&a) == Some(w) && !live(&a) && !a.has_oplog_entry(&w).unwrap(),
        "premise: A stores w, with no entry of it"
    );
    assert!(
        a.version_vector().unwrap().get(w.origin()) < w.hlc
            && a.version_vector().unwrap().get(d1.origin()) >= d1.hlc,
        "premise: A's own vector covers d1 and not w"
    );
    assert!(
        live(&m2) && !claims(&m2, &d1) && !claims(&m2, &w),
        "premise: M2 has heard neither delete"
    );
    World { a, b, m2, _dirs: vec![da, db, dm], d1, w }
}

/// The page that carries document 1's delete, `field` or `document`, for C1-2's receiver; one page, the last. The
/// creation of each collection it defines is made long ago, so that only the delete is past the receiver's bound.
fn one_page_with_a_delete(a: &Engine, policy: MergePolicy) -> (crate::SnapshotPage, Stamp) {
    a.create_collection_with_policy("shop", "orders", policy, None).unwrap();
    a.insert(&orders(a), doc! { "_id": 1i64 }).unwrap();
    later();
    assert!(a.delete(&orders(a), &one()).unwrap(), "premise: A deletes document 1");
    let deleted = its_delete(a);
    let mut page = a.snapshot_page(None, None).unwrap();
    for state in &mut page.collections {
        let long_ago = Hlc::new(crate::physical_now_ms() - 3_600_000, 0);
        state.created = long_ago;
        state.merge_policy_at = state.merge_policy_at.map(|_| long_ago);
    }
    assert!(page.next.is_none(), "premise: the page is the snapshot's last");
    assert!(
        page.deleted_documents.iter().any(|tombstone| tombstone.stamp == deleted),
        "premise: the page carries the delete"
    );
    (page, deleted)
}

// -- C1-1 ------------------------------------------------------------------------------------------------------------------

/// C1-1, the probe turned over: M2 takes A's whole snapshot, whose page carries w above A's own coverage. CLAIMS: M2 does
/// not claim d1 while it holds the document live; and M2, as A, does not hold the document.
#[test]
fn a_whole_snapshot_whose_delete_its_sender_does_not_cover_leaves_no_false_claim() {
    let x = world(MergePolicy::Document);

    take_whole(&x.m2, &x.a);

    let (claimed, alive) = (claims(&x.m2, &x.d1), live(&x.m2));
    assert!(
        !(claimed && alive),
        "CLAIM: M2 does not claim A's delete while it holds the document live (claims {claimed}, live {alive})"
    );
    assert!(!alive, "CLAIM: M2, as A, does not hold the document");
}

// -- C1-2, C1-2b: the clock bound --------------------------------------------------------------------------------------------

/// Extra margin past `SKEW_MS` so slow setup under heavy load cannot let the
/// wall clock catch up to the delete before `apply_snapshot_page` runs.
const PAST_BOUND_MARGIN_MS: i64 = 3_600_000;

/// C1-2: a receiver that never held the document takes a last page whose delete is past its clock bound (its clock moved
/// back: the stamp is beyond the bound, and above the page's coverage, which is clamped to the bound). CLAIMS: the page is
/// refused whole (the refusal reported, the snapshot not moved, nothing recorded, no coverage of A granted); once due, the
/// same page applies.
#[test]
fn an_uncovered_delete_past_the_clock_bound_stops_the_page() {
    let ((a, _da), (b, _db)) = (engine(), engine());
    let (page, deleted) = one_page_with_a_delete(&a, MergePolicy::Document);
    b.set_clock_offset_for_tests(-(SKEW_MS + PAST_BOUND_MARGIN_MS));
    let mut progress = SnapshotProgress::whole_database();

    let applied = b.apply_snapshot_page(a.node_id(), &mut progress, &page).unwrap();

    assert!(
        applied.clock_refused.is_some(),
        "CLAIM: the page is stopped by the bound, and says so: {applied:?}"
    );
    assert!(!progress.is_complete(), "CLAIM: the snapshot does not move");
    assert_eq!(
        b.get_collection("shop", "orders").ok().and_then(|cb| crate::docs::record_stamp(
            &b,
            &cb,
            &one()
        )
        .unwrap()),
        None,
        "CLAIM: nothing is recorded for the document"
    );
    assert_eq!(
        b.witnessed_vector().unwrap().get(a.origin()),
        Hlc::ZERO,
        "CLAIM: no coverage of A is granted"
    );
    b.set_clock_offset_for_tests(0);
    let applied = b.apply_snapshot_page(a.node_id(), &mut progress, &page).unwrap();
    assert!(
        applied.clock_refused.is_none() && progress.is_complete() && record(&b) == Some(deleted),
        "CLAIM: once due, the same page applies, and the delete is recorded: {applied:?}"
    );
}

/// C1-2b: the same, over a document the receiver holds live. CLAIMS: the page is refused whole, and the document stands.
#[test]
fn an_uncovered_delete_past_the_clock_bound_over_a_live_document_stops_the_page() {
    let ((a, _da), (b, _db)) = (engine(), engine());
    let (page, _) = one_page_with_a_delete(&a, MergePolicy::Document);
    let held: Vec<OplogEntry> =
        served(&a).into_iter().filter(|x| x.kind != OpKind::Delete).collect();
    b.apply_batch(&held).unwrap();
    assert!(live(&b), "premise: the receiver holds the document live");
    let before = b.witnessed_vector().unwrap().get(a.origin());
    b.set_clock_offset_for_tests(-(SKEW_MS + PAST_BOUND_MARGIN_MS));
    let mut progress = SnapshotProgress::whole_database();

    let applied = b.apply_snapshot_page(a.node_id(), &mut progress, &page).unwrap();

    assert!(
        applied.clock_refused.is_some(),
        "CLAIM: the page is stopped by the bound, and says so: {applied:?}"
    );
    assert!(!progress.is_complete(), "CLAIM: the snapshot does not move");
    assert!(live(&b), "CLAIM: the document stands");
    assert_eq!(
        b.witnessed_vector().unwrap().get(a.origin()),
        before,
        "CLAIM: no coverage of A is granted"
    );
}

// -- C1-3, C1-4 ----------------------------------------------------------------------------------------------------------------

/// C1-3: a receiver that holds NOTHING takes A's whole snapshot, whose page carries w above A's coverage: the uncovered
/// route. CLAIMS: it stores w as a tombstone, and holds a span as state at w's stamp. (`>=` asks only that the span
/// reaches w; NR-26 (d) and (e) in `st_repair_tests` pin it AT the stamp.)
#[test]
fn an_uncovered_delete_over_nothing_is_recorded_and_held_as_a_span() {
    let x = world(MergePolicy::Document);
    let (m3, _dm3) = engine();

    take_whole(&m3, &x.a);

    assert_eq!(record(&m3), Some(x.w), "CLAIM: the receiver stores w as a tombstone");
    assert!(
        m3.state_held().unwrap().get(x.w.origin()) >= x.w.hlc,
        "CLAIM: and holds a span as state at w's stamp: {:?}",
        m3.state_held().unwrap()
    );
}

/// C1-4, guard: after M2 took A's whole snapshot, w's own entry reaches M2 in a window from B. CLAIMS: M2 holds w's entry
/// once, and not the document.
#[test]
fn the_uncovered_deletes_own_entry_still_lands_once() {
    let x = world(MergePolicy::Document);
    take_whole(&x.m2, &x.a);
    let entry: Vec<OplogEntry> = served(&x.b).into_iter().filter(|e| e.stamp == x.w).collect();
    assert_eq!(entry.len(), 1, "premise: B serves w's entry");

    window(&x.m2, &entry);

    let held = served(&x.m2).into_iter().filter(|e| e.stamp == x.w).count();
    assert_eq!(held, 1, "CLAIM: M2 holds w's entry once");
    assert!(!live(&x.m2), "CLAIM: and not the document");
}

// -- C1-5, C1-6 ----------------------------------------------------------------------------------------------------------------

/// C1-5: C1-1's world in a `field` collection. CLAIMS as C1-1's: the carried state is joined.
#[test]
fn a_field_snapshots_uncovered_delete_is_joined() {
    let x = world(MergePolicy::Field);

    take_whole(&x.m2, &x.a);

    let (claimed, alive) = (claims(&x.m2, &x.d1), live(&x.m2));
    assert!(
        !(claimed && alive),
        "CLAIM: M2 does not claim A's delete while it holds the document live (claims {claimed}, live {alive})"
    );
    assert!(!alive, "CLAIM: M2, as A, does not hold the document");
}

/// C1-6: M2 converges the collection from A (`Converge`), whose page carries w above A's coverage over the document M2
/// holds live, which w out-stamps. CLAIM: it is applied: M2 does not hold the document.
#[test]
fn a_converge_pages_uncovered_delete_over_a_live_document_is_applied() {
    let x = world(MergePolicy::Document);
    let id = orders(&x.a).id;
    let mut progress = SnapshotProgress::of_collection_converging(id, VersionVector::new());
    let mut pages_applied = 0;
    while !progress.is_complete() {
        let page = x.a.snapshot_page(progress.after().cloned(), Some(id)).unwrap();
        let applied = crate::test_pull::counted(
            &mut pages_applied,
            8,
            x.m2.apply_snapshot_page(x.a.node_id(), &mut progress, &page).unwrap(),
        );
        assert!(
            applied.clock_refused.is_none(),
            "premise: no page is stopped by the clock: {applied:?}"
        );
    }

    assert!(!live(&x.m2), "CLAIM: the uncovered delete is applied: M2 does not hold the document");
}
