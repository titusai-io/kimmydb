//! Retention and an event held parked (ADR-272, decision 3; ADR-160). A binding that reaches a member ahead of its position is kept in
//! REGISTER_INFO, with its entry in the oplog under a held mark, until a grant covers it and it takes effect. Retention removes an entry by
//! its age, and its mark with it; a parked event's entry is the one thing the release reads, so an entry whose stamp has a row in
//! REGISTER_INFO is not collected while the row is there.
//!
//! Each test parks a binding on a member, runs retention far past the window, and asks what is left. The premises are asserted: an
//! ordinary entry of the same age, held or not, is removed by the same pass, so a pass that removed nothing proves nothing.

use bson::doc;
use kimmy_core::{
    CollectionBind, CollectionId, Hlc, MergePolicy, OpKind, OplogEntry, Stamp, VersionVector,
};

use crate::{Engine, RetentionPolicy, WalkScope, WriterHolder, physical_now_ms};

const DB: &str = "app";
const STAGE: &str = "orders.__stg.a1";

/// The retention window of the passes below, in seconds, and how far past the binding's stamp they run.
const WINDOW_SECS: u64 = 3_600;
const PAST_MS: u64 = 2 * WINDOW_SECS * 1_000;

fn engine() -> (Engine, tempfile::TempDir) {
    let dir = tempfile::tempdir().unwrap();
    (Engine::open(&dir.path().join("kimmy.redb")).unwrap(), dir)
}

fn everything(from: &Engine) -> Vec<OplogEntry> {
    from.entries_for_peer(Hlc::ZERO, 10_000, WalkScope::Background).unwrap().entries
}

fn later() {
    std::thread::sleep(std::time::Duration::from_millis(5));
}

fn bind_of(a: &Engine, wall_ms: u64, physical: &str) -> OplogEntry {
    OplogEntry {
        stamp: Stamp::new(Hlc::new(wall_ms, 0), a.node_id(), a.epoch()),
        kind: OpKind::BindCollection,
        collection: CollectionId::derive(DB, "orders"),
        doc_id: None,
        body: Some(
            bson::serialize_to_vec(&CollectionBind {
                db: DB.into(),
                name: "orders".into(),
                physical: physical.into(),
            })
            .unwrap(),
        ),
        meta: None,
    }
}

fn in_effect(b: &Engine) -> usize {
    let txn = b.begin_write(WriterHolder::Ddl).unwrap();
    let n = crate::register::timeline(&txn, DB, "orders").unwrap().events().len();
    txn.abort().unwrap();
    n
}

fn parked(b: &Engine) -> usize {
    let txn = b.begin_write(WriterHolder::Ddl).unwrap();
    let n = crate::register::parked(&txn, DB, "orders").unwrap().events().len();
    txn.abort().unwrap();
    n
}

/// A member holding a binding as information, and beside it an ordinary document entry held as state (a snapshot page's), both of one age
/// and both far below the entry the member wrote last.
struct Case {
    b: Engine,
    bind: OplogEntry,
    /// The ordinary held entry: a document's insert, in the oplog under a held mark, in no register row.
    ordinary: OplogEntry,
    /// An ordinary entry in position, of the same age: the stage's creation.
    creation: OplogEntry,
    _dirs: [tempfile::TempDir; 2],
}

fn case() -> Case {
    let (a, da) = engine();
    let deadline = Hlc::new(physical_now_ms() + 60_000, 0);
    a.create_stage(DB, STAGE, MergePolicy::Document, deadline).unwrap();
    let items_a = a.create_collection(DB, "items").unwrap();
    a.insert(&items_a, doc! { "_id": 1, "v": 1 }).unwrap();
    let all = everything(&a);
    let creation = all
        .iter()
        .find(|e| {
            e.kind == OpKind::CreateCollection && e.collection == CollectionId::derive(DB, STAGE)
        })
        .cloned()
        .unwrap();
    let items_creation = all
        .iter()
        .find(|e| {
            e.kind == OpKind::CreateCollection && e.collection == CollectionId::derive(DB, "items")
        })
        .cloned()
        .unwrap();
    let ordinary = all
        .iter()
        .find(|e| e.kind.is_document() && e.collection == CollectionId::derive(DB, "items"))
        .cloned()
        .unwrap();
    let above = all.iter().map(|e| e.stamp.hlc.wall_ms).max().unwrap();
    let bind = bind_of(&a, above + 1, STAGE);

    let (b, db) = engine();
    b.apply_batch(&[creation.clone(), items_creation]).unwrap();
    let items = b.get_collection(DB, "items").unwrap();
    b.apply_held_for_test(&items, &ordinary).unwrap();
    b.apply_batch(std::slice::from_ref(&bind)).unwrap();
    assert_eq!(
        (in_effect(&b), parked(&b), b.held_marks().unwrap()),
        (0, 1, 2),
        "premise: the binding is information only, and two entries are held"
    );
    // The member's own last write, stamped above the binding: the newest entry, which retention never takes whatever its age, so that the
    // binding's entry is not spared as the tail.
    later();
    b.insert(&items, doc! { "_id": 2, "v": 2 }).unwrap();
    let newest = everything(&b).iter().map(|e| e.stamp).max().unwrap();
    assert!(newest > bind.stamp, "premise: the binding is not the newest entry");
    Case { b, bind, ordinary, creation, _dirs: [da, db] }
}

fn pass(c: &Case) -> crate::GcOutcome {
    let now_ms = c.bind.stamp.hlc.wall_ms + PAST_MS;
    c.b.collect_garbage_at(now_ms, RetentionPolicy::new(WINDOW_SECS, WINDOW_SECS)).unwrap()
}

fn held_entry(c: &Case, entry: &OplogEntry) -> bool {
    c.b.oplog_entry(&entry.stamp).unwrap().is_some()
}

fn grant_over(stamp: Stamp) -> VersionVector {
    let mut granted = VersionVector::default();
    granted.observe(stamp);
    granted
}

/// The premise of every test here: the pass is past the window of the entries below, and takes the ordinary ones.
fn assert_the_pass_took_the_ordinary_entries(c: &Case) {
    assert!(
        !held_entry(c, &c.creation),
        "premise: an ordinary entry of the same age was removed by the pass"
    );
    assert!(
        !held_entry(c, &c.ordinary),
        "premise: so was an ordinary entry held as state, which only a REGISTER_INFO row spares"
    );
}

/// The reachability of the defect: the entry of a parked event is older than the window when coverage reaches it.
#[test]
fn a_parked_events_entry_and_its_mark_outlive_the_window_and_the_grant_releases_it() {
    let c = case();
    let outcome = pass(&c);
    assert!(outcome.oplog_removed >= 2, "premise: the pass removed entries: {outcome:?}");
    assert_the_pass_took_the_ordinary_entries(&c);
    assert!(held_entry(&c, &c.bind), "the parked event's entry is still in the oplog");
    assert_eq!(c.b.held_marks().unwrap(), 1, "and so is its mark, and no other");
    assert_eq!(parked(&c.b), 1, "the event is still only information");

    c.b.absorb_version_vector(&grant_over(c.bind.stamp))
        .expect("the grant releases the event without an error");
    assert_eq!(c.b.held_marks().unwrap(), 0, "the grant released the mark");
    assert_eq!(in_effect(&c.b), 1, "and the binding is in effect");
    assert_eq!(parked(&c.b), 0, "no longer information");
}

/// The exemption is the register row's and not the hold's: an entry held as state with no row of REGISTER_INFO goes, whatever its mark.
#[test]
fn an_ordinary_held_entry_of_the_same_age_is_still_collected_and_takes_its_mark() {
    let c = case();
    pass(&c);
    assert!(held_entry(&c, &c.bind), "premise: the parked event's entry was spared");
    assert!(!held_entry(&c, &c.ordinary), "the ordinary held entry was collected");
    assert_eq!(
        c.b.held_marks().unwrap(),
        1,
        "and its mark went with it: only the parked event's mark is left"
    );
}

/// Once the event is released its row is gone, and its entry is an entry like any other.
#[test]
fn a_released_events_entry_ages_out_on_the_next_pass() {
    let c = case();
    pass(&c);
    c.b.absorb_version_vector(&grant_over(c.bind.stamp)).unwrap();
    assert_eq!(parked(&c.b), 0, "premise: the event was released and its row is gone");
    assert!(held_entry(&c, &c.bind), "premise: the release left the entry where it was");

    let outcome = pass(&c);
    assert_eq!(
        outcome.oplog_removed, 2,
        "the next pass collects the released binding and the former tail (now behind CollectionReplaced)"
    );
    assert!(!held_entry(&c, &c.bind), "the released event's entry aged out");
    assert_eq!(in_effect(&c.b), 1, "and the binding stays in effect");
}
