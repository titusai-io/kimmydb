//! A creation entry that a standing collection of the name adopts, whose validator this member refuses: whether this member keeps
//! the entry, so that a third member that pulls from it is offered the creation.
//!
//! Today both returns leave before the append (the refusal is answered and the entry is not kept), so the third member is not offered
//! the creation by this member. The row that says what is wanted is ignored until that is changed; the row beside it holds today's
//! answer.

use std::sync::atomic::Ordering::SeqCst;

use kimmy_core::{Hlc, OpKind, OplogEntry, ValidatorSpec};

use crate::{Engine, WalkScope};

const DB: &str = "app";

fn engine() -> (Engine, tempfile::TempDir) {
    let dir = tempfile::tempdir().unwrap();
    (Engine::open(&dir.path().join("kimmy.redb")).unwrap(), dir)
}

fn everything(from: &Engine) -> Vec<OplogEntry> {
    from.entries_for_peer(Hlc::ZERO, 10_000, WalkScope::Background).unwrap().entries
}

/// A makes `orders` with a validator; B already holds a plain `orders`. B takes A's creation with its validator refused.
/// Answers the creation, and B's engine.
fn the_creation_refused_at_b() -> (OplogEntry, Engine, tempfile::TempDir, tempfile::TempDir, Engine)
{
    let (b, db) = engine();
    b.create_collection(DB, "orders").unwrap();
    let (a, da) = engine();
    let spec = ValidatorSpec {
        schema: bson::doc! { "bsonType": "object" },
        action: Default::default(),
        level: Default::default(),
    };
    a.create_collection_with_validator(DB, "orders", spec).unwrap();
    let creation = everything(&a)
        .into_iter()
        .find(|e| e.kind == OpKind::CreateCollection)
        .expect("premise: the creation is an entry");
    b.refuse_the_next_adopted_validator.store(true, SeqCst);
    let outcome = b.apply_batch(std::slice::from_ref(&creation)).unwrap();
    assert!(!b.refuse_the_next_adopted_validator.load(SeqCst), "premise: the seam fired");
    assert_eq!(outcome.ddl_refused, 1, "premise: answered refused: {outcome:?}");
    (creation, b, db, da, a)
}

#[test]
fn today_a_creation_refused_for_its_validator_is_not_kept_by_the_member_that_refused_it() {
    let (creation, b, _db, _da, _a) = the_creation_refused_at_b();
    assert!(
        !b.has_oplog_entry(&creation.stamp).unwrap(),
        "today the creation is answered refused and not appended"
    );
    // so a third member that pulls from B is not offered it
    let offered = everything(&b).iter().any(|e| e.stamp == creation.stamp);
    assert!(!offered, "premise: B offers no creation of A's");
}

#[test]
#[ignore = "the append of a creation adopted by a standing collection whose validator is refused"]
fn a_creation_adopted_by_a_standing_collection_with_its_validator_refused_is_kept_and_offered() {
    let (creation, b, _db, _da, _a) = the_creation_refused_at_b();
    assert!(b.has_oplog_entry(&creation.stamp).unwrap(), "B keeps the creation");
    assert!(
        everything(&b).iter().any(|e| e.stamp == creation.stamp),
        "and offers it to a third member"
    );
}
