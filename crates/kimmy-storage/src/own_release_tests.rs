//! No release on an arrival crosses an event of the same origin that this member holds parked (ADR-148, amended): releasing a
//! held mark raises both vectors to its stamp, and from below a parked event to above it that would be a claim of the origin
//! across an event the member does not act on.
//!
//! **The parked events here are the member's own, and made by hand.** A binding is valid only from the origin of its stage's
//! creation, so the member creates both stages itself and each binding is built with its own stamp. A batch with no window
//! stops behind a parked event of the same origin, so the higher binding is parked first.

use kimmy_core::{
    CollectionBind, CollectionId, Hlc, MergePolicy, OpKind, OplogEntry, Stamp, VersionVector,
};

use crate::meta::CollectionMeta;
use crate::{Engine, PeerWindow, SyncOutcome, WalkScope, WriterHolder, physical_now_ms};

const DB: &str = "app";
const STAGE: &str = "orders.__stg.a1";
const STAGE2: &str = "orders.__stg.a2";

fn everything(from: &Engine) -> Vec<OplogEntry> {
    from.entries_for_peer(Hlc::ZERO, 10_000, WalkScope::Background).unwrap().entries
}

/// `entries` to `to` as one window that carries them, from a sender whose vector is theirs.
fn window(to: &Engine, entries: &[OplogEntry]) {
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
    assert!(!outcome.stopped(), "premise: the window is taken whole: {outcome:?}");
    to.finish_purges_now().unwrap();
}

/// The member, with two stages it created, and two bindings of its own origin that it does not hold yet: `low` below `high`.
/// Everything the member's own clock stamps is made before the two bindings' stamps are chosen, so that they are above all of it.
struct Own {
    member: Engine,
    items: CollectionMeta,
    low: OplogEntry,
    high: OplogEntry,
    _dir: tempfile::TempDir,
}

fn own() -> Own {
    let dir = tempfile::tempdir().unwrap();
    let member = Engine::open(&dir.path().join("kimmy.redb")).unwrap();
    let deadline = Hlc::new(physical_now_ms() + 60_000, 0);
    member.create_stage(DB, STAGE, MergePolicy::Document, deadline).unwrap();
    member.create_stage(DB, STAGE2, MergePolicy::Document, deadline).unwrap();
    let items = member.create_collection(DB, "items").unwrap();
    let above =
        everything(&member).iter().map(|e| e.stamp.hlc.wall_ms).max().expect("premise: creations");
    let bind = |wall_ms: u64, physical: &str| OplogEntry {
        stamp: Stamp::new(Hlc::new(wall_ms, 0), member.node_id(), member.epoch()),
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
    };
    let low = bind(above + 1, STAGE);
    let high = bind(above + 2, STAGE2);
    assert_eq!(low.stamp.origin(), member.origin(), "premise: the member's own origin");
    assert!(
        member.version_vector().unwrap().get(member.origin()) < low.stamp.hlc,
        "premise: the member claims its own origin only below the lower binding"
    );
    Own { member, items, low, high, _dir: dir }
}

fn in_effect(member: &Engine) -> usize {
    let txn = member.begin_write(WriterHolder::Ddl).unwrap();
    let n = crate::register::timeline(&txn, DB, "orders").unwrap().events().len();
    txn.abort().unwrap();
    n
}

fn parked(member: &Engine) -> usize {
    let txn = member.begin_write(WriterHolder::Ddl).unwrap();
    let n = crate::register::parked(&txn, DB, "orders").unwrap().events().len();
    txn.abort().unwrap();
    n
}

/// What a window to `member` sends as held of its own origin: the witnessed vector. Covering a parked binding, it would
/// have a window release it only where a peer vouched, whatever is parked below.
fn sends_as_held(member: &Engine) -> Hlc {
    member.witnessed_vector().unwrap().get(member.origin())
}

/// How far the member's servable vector claims its own origin.
fn claimed(member: &Engine) -> Hlc {
    member.version_vector().unwrap().get(member.origin())
}

/// E10.
#[test]
fn a_window_does_not_release_a_parked_event_above_another_of_its_origin() {
    let own = own();
    let member = &own.member;
    member.apply_batch(std::slice::from_ref(&own.high)).unwrap();
    member.apply_batch(std::slice::from_ref(&own.low)).unwrap();
    assert_eq!(
        (in_effect(member), parked(member), member.held_marks().unwrap()),
        (0, 2, 2),
        "premise: both are parked"
    );
    assert!(claimed(member) < own.low.stamp.hlc, "premise: the claim is below the lower one");
    assert!(
        sends_as_held(member) < own.low.stamp.hlc,
        "premise: and so is what a window sends as held"
    );

    window(member, std::slice::from_ref(&own.high));

    assert_eq!(
        (in_effect(member), parked(member), member.held_marks().unwrap()),
        (0, 2, 2),
        "nothing is released above a parked event of the origin"
    );
    assert!(claimed(member) < own.low.stamp.hlc, "and nothing is claimed across it");
}

/// The parked `low`, and above it an ordinary held entry of the same origin: a document, held as state and not in position.
fn parked_with_a_held_entry_above(own: &Own) -> OplogEntry {
    let member = &own.member;
    let above = OplogEntry {
        stamp: Stamp::new(
            Hlc::new(own.high.stamp.hlc.wall_ms + 1, 0),
            member.node_id(),
            member.epoch(),
        ),
        kind: OpKind::Insert,
        collection: own.items.id,
        doc_id: Some(kimmy_core::DocId::String("held".into())),
        body: Some(bson::serialize_to_vec(&bson::doc! { "_id": "held" }).unwrap()),
        meta: None,
    };
    member.apply_batch(std::slice::from_ref(&own.low)).unwrap();
    member.apply_held_for_test(&own.items, &above).unwrap();
    assert_eq!(
        (parked(member), member.held_marks().unwrap()),
        (1, 2),
        "premise: one binding parked, and a held mark above it"
    );
    assert!(claimed(member) < own.low.stamp.hlc, "premise: still below");
    assert!(
        sends_as_held(member) < own.low.stamp.hlc,
        "premise: and so is what a window sends as held"
    );
    above
}

/// E19: a window from a server that holds the higher entry and lacks the parked one.
#[test]
fn a_window_that_lacks_the_parked_event_releases_no_mark_above_it() {
    let own = own();
    let member = &own.member;
    let above = parked_with_a_held_entry_above(&own);

    window(member, std::slice::from_ref(&above));

    assert_eq!((parked(member), member.held_marks().unwrap()), (1, 2), "the mark stays");
    assert!(claimed(member) < own.low.stamp.hlc, "and nothing is claimed across the parked one");
}

/// E20, the control: the window carries the parked event ahead of the entry.
#[test]
fn a_window_that_carries_the_parked_event_releases_both_in_order() {
    let own = own();
    let member = &own.member;
    let above = parked_with_a_held_entry_above(&own);

    window(member, &[own.low.clone(), above.clone()]);

    assert_eq!(
        (in_effect(member), parked(member), member.held_marks().unwrap()),
        (1, 0, 0),
        "both are released, the binding first"
    );
    assert!(claimed(member) >= above.stamp.hlc, "and claimed");
}
