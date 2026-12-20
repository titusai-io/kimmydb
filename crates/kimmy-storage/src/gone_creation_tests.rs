//! A replicated `CreateCollection` meets a collection that goes while it is being applied: a drop commits between what
//! the apply read and what it writes. The creation must not be taken as done on the strength of what was read. Either
//! the apply stops at it, unwitnessed and unappended, and the same creation offered again is judged from its top; or,
//! where a drop at or after the creation is recorded, it is history, appended and served on. A snapshot page that meets
//! the same stops with its progress not moved, and the same page asked for again is judged from its top.
//!
//! `CLAIM:` is what must hold. A failure at a `premise:` line says the test's world was not built, and nothing about
//! the product. A drop called **planted** carries a stamp built by the test: no route in the product is known to make
//! it, and it stands for any drop older than the life a page delivers that commits while the page restores it.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use bson::doc;
use kimmy_core::register_state::Put;
use kimmy_core::{
    CollectionCreate, CollectionId, DocId, Hlc, MergePolicy, NodeId, OpKind, OplogEntry,
    RegisterEvent, Stamp, ValidationAction, ValidationLevel, ValidatorSpec, VersionVector,
};

use crate::meta::{CollectionMeta, IndexField};
use crate::sync::race_hooks::{self, Race};
use crate::sync::{SyncOutcome, defines_a_later_life};
use crate::validator::Validated;
use crate::{Engine, PeerWindow, SnapshotProgress, StorageError, WalkScope};

fn engine() -> (Arc<Engine>, tempfile::TempDir) {
    let dir = tempfile::tempdir().unwrap();
    (Arc::new(Engine::open(&dir.path().join("kimmy.redb")).unwrap()), dir)
}

fn later() {
    std::thread::sleep(std::time::Duration::from_millis(5));
}

fn orders_id() -> CollectionId {
    CollectionId::derive("shop", "orders")
}

fn spec() -> ValidatorSpec {
    ValidatorSpec {
        schema: doc! { "bsonType": "object" },
        action: ValidationAction::Error,
        level: ValidationLevel::Strict,
    }
}

fn entries(e: &Engine) -> Vec<OplogEntry> {
    e.entries_for_peer(Hlc::ZERO, 10_000, WalkScope::Background).unwrap().entries
}

fn orders(e: &Engine) -> Option<CollectionMeta> {
    e.get_collection("shop", "orders").ok()
}

fn holds(e: &Engine, id: i64) -> bool {
    orders(e).is_some_and(|c| e.get(&c, &DocId::Int64(id)).unwrap().is_some())
}

/// `None`: no collection. `Some(None)`: a collection with no validator.
fn validator(e: &Engine) -> Option<Option<ValidatorSpec>> {
    orders(e).map(|c| c.validator)
}

fn covers(e: &Engine, entry: &OplogEntry) -> bool {
    e.witnessed_vector().unwrap().get(entry.stamp.origin()) >= entry.stamp.hlc
}

fn appended(e: &Engine, entry: &OplogEntry) -> bool {
    e.oplog_entry(&entry.stamp).unwrap().is_some()
}

fn served(e: &Engine, entry: &OplogEntry) -> bool {
    entries(e).iter().any(|held| held.stamp == entry.stamp)
}

/// What B holds of the name before A's creation reaches it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Held {
    Nothing,
    /// A first life, made elsewhere, with nothing filed under it: a drop of it leaves nothing to purge.
    Empty,
    /// The same with one document, `1`.
    ADocument,
}

struct World {
    x: Arc<Engine>,
    a: Arc<Engine>,
    b: Arc<Engine>,
    /// A's creation of `shop.orders`, with a validator unless the test asks for none.
    creation: OplogEntry,
    /// A's write of document `2` into it.
    write: OplogEntry,
    _dirs: [tempfile::TempDir; 3],
}

/// X makes the first life and B takes it, as `held` says. A, which never heard of it, makes `shop.orders` with a
/// validator (or with `with`) under `policy` and writes document `2`. With `a_ahead`, A's clock is sixty seconds ahead,
/// so that a drop B stamps afterwards is stamped below A's creation.
fn world_of(held: Held, a_ahead: bool, policy: MergePolicy, with: Option<ValidatorSpec>) -> World {
    let (x, dx) = engine();
    let (a, da) = engine();
    let (b, db) = engine();
    if held != Held::Nothing {
        let first = x.create_collection("shop", "orders").unwrap();
        if held == Held::ADocument {
            x.insert(&first, doc! { "_id": 1 }).unwrap();
        }
        b.apply_batch(&entries(&x)).unwrap();
        assert!(orders(&b).is_some(), "premise: B holds the first life");
        assert_eq!(holds(&b, 1), held == Held::ADocument, "premise: and its document, if any");
        later();
    }
    if a_ahead {
        a.witness_hlc(Hlc::new(crate::engine::physical_now_ms() + 60_000, 0));
    }
    a.create_collection_with_policy("shop", "orders", policy, with.clone()).unwrap();
    let on_a = orders(&a).unwrap();
    a.insert(&on_a, doc! { "_id": 2 }).unwrap();
    let of_a = entries(&a);
    let creation = of_a
        .iter()
        .find(|e| e.kind == OpKind::CreateCollection && e.collection == orders_id())
        .expect("premise: A's creation")
        .clone();
    let write = of_a
        .iter()
        .find(|e| e.kind == OpKind::Insert && e.doc_id == Some(DocId::Int64(2)))
        .expect("premise: A's write")
        .clone();
    assert_eq!(validator(&a), Some(with), "premise: A's life has the validator asked for, or none");
    if let Some(standing) = orders(&b) {
        assert!(standing.created < creation.stamp.hlc, "premise: B's life is older than A's");
    }
    World { x, a, b, creation, write, _dirs: [dx, da, db] }
}

fn world(held: Held, a_ahead: bool) -> World {
    world_of(held, a_ahead, MergePolicy::Document, Some(spec()))
}

fn world_without_a_validator(held: Held, a_ahead: bool) -> World {
    world_of(held, a_ahead, MergePolicy::Document, None)
}

/// Arm `competitor` at `race` against B, and say afterwards whether it ran.
fn during(
    race: Race,
    b: &Arc<Engine>,
    competitor: impl FnOnce(&Arc<Engine>) + 'static,
) -> Arc<AtomicBool> {
    let ran = Arc::new(AtomicBool::new(false));
    let (flag, on_b) = (Arc::clone(&ran), Arc::clone(b));
    race_hooks::at(race, move || {
        flag.store(true, Ordering::SeqCst);
        competitor(&on_b);
    });
    ran
}

fn offer(b: &Engine, entry: &OplogEntry) -> SyncOutcome {
    b.apply_batch(std::slice::from_ref(entry)).unwrap()
}

fn local_drop(b: &Engine) {
    assert!(b.drop_collection("shop", "orders").unwrap(), "premise: the local drop buries");
}

fn local_database_drop(b: &Engine) {
    assert!(b.drop_database("shop").unwrap(), "premise: the local database drop");
}

/// A drop of the name with a stamp the test built (planted).
fn planted_drop(b: &Engine, stamp: Stamp) {
    assert!(
        b.drop_collection_inner("shop", "orders", Some(stamp)).unwrap(),
        "premise: the planted drop buries what stands"
    );
}

fn nothing_to_purge(b: &Engine) {
    assert!(
        !b.purge_pending(orders_id()).unwrap(),
        "premise: the dropped life left nothing to purge"
    );
}

fn dropped_at(b: &Engine) -> Hlc {
    b.collection_dropped_at(orders_id()).unwrap().expect("premise: B holds the drop").hlc
}

/// The first apply must have stopped at the creation, having taken nothing of it.
fn claim_the_apply_stopped(w: &World, taken: &SyncOutcome, what: &str) {
    assert_eq!(
        (
            taken.stopped(),
            taken.stopped_at() == Some(w.creation.stamp),
            taken.unknown.is_none(),
            covers(&w.b, &w.creation),
            appended(&w.b, &w.creation),
        ),
        (true, true, true, false, false),
        "CLAIM: {what}: the apply stops at the creation: (it stopped, it says it stopped at the creation, it reports no \
         unknown collection, B's witnessed vector covers the creation, B has appended it); the apply: {taken:?}"
    );
}

/// The purge runs, the same creation is offered again, A's write follows, and B must end as A.
fn claim_the_creation_is_judged_again(w: &World, what: &str) {
    w.b.finish_purges_now().unwrap();
    let again = offer(&w.b, &w.creation);
    assert!(!again.stopped(), "CLAIM: {what}: the same creation offered again is taken: {again:?}");
    offer(&w.b, &w.write);
    w.b.finish_purges_now().unwrap();
    assert_eq!(
        (
            orders(&w.b).is_some(),
            holds(&w.b, 2),
            validator(&w.b) == validator(&w.a),
            served(&w.b, &w.creation),
        ),
        (true, true, true, true),
        "CLAIM: {what}: B ends with A's collection: (it stands, it holds A's write, its validator is A's, B serves the \
         creation on); B's validator: {:?}",
        validator(&w.b)
    );
}

/// A drop at or after the creation makes it history, and the one apply says so.
fn claim_history_in_this_apply(w: &World, taken: &SyncOutcome, what: &str) {
    assert_eq!(
        (
            taken.stopped(),
            appended(&w.b, &w.creation),
            served(&w.b, &w.creation),
            orders(&w.b).is_some(),
        ),
        (false, true, true, false),
        "CLAIM: {what}: history in this apply: (it stopped, B has appended the creation, B serves it on, a collection \
         stands); the apply: {taken:?}"
    );
}

#[test]
fn a_local_drop_while_a_creations_validator_is_set_leaves_the_creation_to_be_judged_again() {
    let w = world(Held::Empty, true);
    let ran = during(Race::Validator, &w.b, |b| {
        local_drop(b);
        nothing_to_purge(b);
    });
    let (taken, log) = crate::log_capture::logged(|| offer(&w.b, &w.creation));
    assert!(ran.load(Ordering::SeqCst), "premise: the drop ran inside the setter's window");
    assert!(
        dropped_at(&w.b) < w.creation.stamp.hlc,
        "premise: the drop is older than the creation"
    );
    claim_the_apply_stopped(&w, &taken, "a local drop under the setter");
    assert_eq!(
        (
            log.contains("a replicated creation was overtaken while it was applied"),
            log.contains("waits for the drop purger"),
        ),
        (true, false),
        "CLAIM: the stop says what it is in the log: (its own line, the purge wait's line); logged:\n{log}"
    );
    claim_the_creation_is_judged_again(&w, "a local drop under the setter");
}

#[test]
fn a_local_database_drop_while_a_creations_validator_is_set_leaves_it_to_be_judged_again() {
    let w = world(Held::Empty, true);
    let ran = during(Race::Validator, &w.b, |b| {
        local_database_drop(b);
        nothing_to_purge(b);
    });
    let taken = offer(&w.b, &w.creation);
    assert!(ran.load(Ordering::SeqCst), "premise: the drop ran inside the setter's window");
    let database = w.b.database_dropped_at("shop").unwrap().expect("premise: the database's drop");
    assert!(database.hlc < w.creation.stamp.hlc, "premise: it is older than the creation");
    claim_the_apply_stopped(&w, &taken, "a local database drop under the setter");
    claim_the_creation_is_judged_again(&w, "a local database drop under the setter");
}

/// A guard: with a replicated drop older than the creation committed in the same window, one apply of the creation
/// still ends with A's collection and its validator.
#[test]
fn a_replicated_drop_while_a_creations_validator_is_set_keeps_the_new_life() {
    let (x, _dx) = engine();
    let (a, _da) = engine();
    let (b, _db) = engine();
    let first = x.create_collection("shop", "orders").unwrap();
    x.insert(&first, doc! { "_id": 1 }).unwrap();
    b.apply_batch(&entries(&x)).unwrap();
    a.apply_batch(&entries(&x)).unwrap();
    later();
    x.drop_collection("shop", "orders").unwrap();
    let drop_entry = entries(&x)
        .into_iter()
        .find(|e| e.kind == OpKind::DropCollection && e.collection == orders_id())
        .expect("premise: the drop's entry");
    a.apply_batch(std::slice::from_ref(&drop_entry)).unwrap();
    a.finish_purges_now().unwrap();
    later();
    a.create_collection_with_policy("shop", "orders", MergePolicy::Document, Some(spec())).unwrap();
    let on_a = orders(&a).unwrap();
    a.insert(&on_a, doc! { "_id": 2 }).unwrap();
    let creation = entries(&a)
        .into_iter()
        .find(|e| {
            e.kind == OpKind::CreateCollection
                && e.collection == orders_id()
                && e.stamp.node == a.node_id()
        })
        .expect("premise: A's creation");
    let write = entries(&a)
        .into_iter()
        .find(|e| e.kind == OpKind::Insert && e.doc_id == Some(DocId::Int64(2)))
        .expect("premise: A's write");

    let theirs = drop_entry.clone();
    let ran = during(Race::Validator, &b, move |b| {
        offer(b, &theirs);
    });
    let taken = offer(&b, &creation);
    assert!(ran.load(Ordering::SeqCst), "premise: the drop ran inside the setter's window");
    assert!(dropped_at(&b) < creation.stamp.hlc, "premise: the drop is older than the creation");
    b.finish_purges_now().unwrap();
    offer(&b, &write);
    b.finish_purges_now().unwrap();
    assert_eq!(
        (
            taken.stopped(),
            orders(&b).is_some(),
            holds(&b, 2),
            validator(&b) == validator(&a),
            served(&b, &creation),
        ),
        (false, true, true, true, true),
        "CLAIM: (it stopped, it stands, it holds A's write, its validator is A's, B serves the creation on)"
    );
}

/// A guard: the drop is at or after the creation, so the creation is history at once.
#[test]
fn a_drop_stamped_after_a_creation_while_its_validator_is_set_makes_it_history() {
    let w = world(Held::Empty, false);
    later();
    let ran = during(Race::Validator, &w.b, |b| {
        local_drop(b);
        nothing_to_purge(b);
    });
    let taken = offer(&w.b, &w.creation);
    assert!(ran.load(Ordering::SeqCst), "premise: the drop ran inside the setter's window");
    assert!(dropped_at(&w.b) > w.creation.stamp.hlc, "premise: the drop is after the creation");
    claim_history_in_this_apply(&w, &taken, "a drop after the creation, under the setter");
}

/// A guard: a tie in one `Hlc` is the drop's.
#[test]
fn a_drop_at_a_creations_time_while_its_validator_is_set_makes_it_history() {
    let w = world(Held::Empty, false);
    let planted = Stamp::new(w.creation.stamp.hlc, w.x.node_id(), w.creation.stamp.epoch);
    let ran = during(Race::Validator, &w.b, move |b| {
        planted_drop(b, planted);
        nothing_to_purge(b);
    });
    let taken = offer(&w.b, &w.creation);
    assert!(ran.load(Ordering::SeqCst), "premise: the drop ran inside the setter's window");
    assert_eq!(dropped_at(&w.b), w.creation.stamp.hlc, "premise: the drop ties with the creation");
    claim_history_in_this_apply(&w, &taken, "a drop at the creation's time, under the setter");
}

/// A guard: the database's drop is a drop as the collection's own is.
#[test]
fn a_database_drop_stamped_after_a_creation_while_its_validator_is_set_makes_it_history() {
    let w = world(Held::Empty, false);
    later();
    let ran = during(Race::Validator, &w.b, |b| {
        local_database_drop(b);
        nothing_to_purge(b);
    });
    let taken = offer(&w.b, &w.creation);
    assert!(ran.load(Ordering::SeqCst), "premise: the drop ran inside the setter's window");
    let database = w.b.database_dropped_at("shop").unwrap().expect("premise: the database's drop");
    assert!(database.hlc > w.creation.stamp.hlc, "premise: it is after the creation");
    claim_history_in_this_apply(&w, &taken, "a database drop after the creation, under the setter");
}

/// The setter judges the copy it read before the drop, finds the creation's validator already there, and writes
/// nothing: its answer says nothing about whether that collection still stands.
#[test]
fn a_validator_already_on_the_older_life_does_not_get_the_creation_appended_over_a_drop() {
    let w = world(Held::Empty, true);
    // Planted: what another apply of this creation leaves on the older life before it appends: the validator at the
    // creation's stamp, committed, with nothing appended or witnessed.
    w.b.set_validator_inner(
        "shop",
        "orders",
        Some(spec()),
        Validated::FromCreation(w.creation.stamp),
        &|_| Ok(false),
    )
    .unwrap();
    assert_eq!(
        (
            validator(&w.b) == Some(Some(spec())),
            covers(&w.b, &w.creation),
            appended(&w.b, &w.creation),
        ),
        (true, false, false),
        "premise: the validator is on the older life, and nothing of the creation is taken"
    );
    let ran = during(Race::Validator, &w.b, |b| {
        local_drop(b);
        nothing_to_purge(b);
    });
    let taken = offer(&w.b, &w.creation);
    assert!(ran.load(Ordering::SeqCst), "premise: the drop ran inside the setter's window");
    assert!(
        dropped_at(&w.b) < w.creation.stamp.hlc,
        "premise: the drop is older than the creation"
    );
    claim_the_apply_stopped(&w, &taken, "a validator already on the older life");
    claim_the_creation_is_judged_again(&w, "a validator already on the older life");
}

#[test]
fn a_drop_of_a_collection_made_while_a_creation_applied_leaves_it_to_be_judged_again() {
    let w = world(Held::Nothing, true);
    assert!(orders(&w.b).is_none(), "premise: B holds no collection of the name");
    let dropped_inside = Arc::new(AtomicBool::new(false));
    let inner = Arc::clone(&dropped_inside);
    let creation = w.creation.stamp.hlc;
    let ran = during(Race::ReplicatedCreate, &w.b, move |b| {
        let theirs = b.create_collection("shop", "orders").unwrap();
        assert!(theirs.created < creation, "premise: the other creation is the older");
        let on_b = Arc::clone(b);
        // Armed last: arming clears what the thread has recorded of absorbed races.
        race_hooks::at(Race::Validator, move || {
            inner.store(true, Ordering::SeqCst);
            local_drop(&on_b);
            nothing_to_purge(&on_b);
        });
    });
    let taken = offer(&w.b, &w.creation);
    assert!(ran.load(Ordering::SeqCst), "premise: the other creation ran inside the arm's window");
    assert!(
        dropped_inside.load(Ordering::SeqCst),
        "premise: the drop ran inside the setter's window"
    );
    assert!(
        dropped_at(&w.b) < w.creation.stamp.hlc,
        "premise: the drop is older than the creation"
    );
    claim_the_apply_stopped(&w, &taken, "a collection made meanwhile, then dropped");
    claim_the_creation_is_judged_again(&w, "a collection made meanwhile, then dropped");
}

/// With a document in the dropped life, the purge's end makes the collection again from the creation's options, which
/// carry no validator; the creation offered again puts it there.
#[test]
fn a_creation_a_drop_raced_puts_its_validator_on_the_collection_the_purge_makes_again() {
    let w = world(Held::ADocument, true);
    let ran = during(Race::Validator, &w.b, |b| {
        local_drop(b);
        assert!(b.purge_pending(orders_id()).unwrap(), "premise: the document waits to be purged");
    });
    let taken = offer(&w.b, &w.creation);
    assert!(ran.load(Ordering::SeqCst), "premise: the drop ran inside the setter's window");
    assert!(
        dropped_at(&w.b) < w.creation.stamp.hlc,
        "premise: the drop is older than the creation"
    );
    claim_the_apply_stopped(&w, &taken, "a drop with a document to purge");
    w.b.finish_purges_now().unwrap();
    assert_eq!(
        validator(&w.b),
        Some(None),
        "CLAIM: after the purge the collection stands, made again from its row, with no validator yet"
    );
    claim_the_creation_is_judged_again(&w, "a drop with a document to purge");
}

#[test]
fn a_creation_stamped_after_a_drop_defines_a_later_life() {
    let w = world(Held::Nothing, false);
    let entry = &w.creation;
    let below =
        Stamp::new(Hlc::new(entry.stamp.hlc.wall_ms - 1, 0), w.x.node_id(), entry.stamp.epoch);
    // The same `Hlc` from a node that sorts below every other: the whole stamp of the creation is the greater, and
    // the `Hlc` alone ties.
    let tie = Stamp::new(entry.stamp.hlc, NodeId::from_bytes([0; 16]), entry.stamp.epoch);
    assert!(entry.stamp > tie, "premise: by whole stamps the creation is above");
    assert_eq!(
        (defines_a_later_life(entry, below), defines_a_later_life(entry, tie)),
        (true, false),
        "CLAIM: (a creation above the drop is of a later life, one at the drop's time is)"
    );
}

/// The arm found no collection, and another creation of the name, under other options, committed before it took the
/// writer: the options of the later creation are the name's, here as everywhere.
#[test]
fn a_collection_made_while_a_creation_applied_takes_that_creations_options() {
    let w = world_of(Held::Nothing, true, MergePolicy::Field, Some(spec()));
    let on_a = orders(&w.a).unwrap();
    assert!(
        on_a.merge_policy == MergePolicy::Field
            && on_a.join_retention_ms.is_some()
            && on_a.loss_limits.is_some(),
        "premise: A's life is a field collection with its retention and limits"
    );
    let creation = w.creation.stamp.hlc;
    let ran = during(Race::ReplicatedCreate, &w.b, move |b| {
        let theirs =
            b.create_collection_with_policy("shop", "orders", MergePolicy::Document, None).unwrap();
        assert!(theirs.created < creation, "premise: the other creation is the older");
    });
    let taken = offer(&w.b, &w.creation);
    assert!(ran.load(Ordering::SeqCst), "premise: the other creation ran inside the arm's window");
    assert!(
        race_hooks::was_absorbed(Race::ReplicatedCreate),
        "premise: the arm found the collection made"
    );
    assert_eq!(
        (taken.stopped(), appended(&w.b, &w.creation)),
        (false, true),
        "CLAIM: the creation is taken in this apply: (it stopped, B has appended it)"
    );
    let on_b = orders(&w.b).unwrap();
    assert_eq!(
        (on_b.merge_policy, on_b.join_retention_ms, on_b.loss_limits),
        (on_a.merge_policy, on_a.join_retention_ms, on_a.loss_limits),
        "CLAIM: B ends with the later creation's policy, retention and limits"
    );
    assert_eq!(validator(&w.b), validator(&w.a), "CLAIM: and with its validator");
}

/// Inside `DdlAppend`'s window the setter has committed; the creation's entry is not yet appended.
fn the_setter_has_committed(b: &Engine) {
    assert_eq!(validator(b), Some(Some(spec())), "premise: the setter has committed");
}

#[test]
fn a_local_drop_after_a_creations_validator_is_set_leaves_the_creation_unappended() {
    let w = world(Held::Empty, true);
    let ran = during(Race::DdlAppend, &w.b, |b| {
        the_setter_has_committed(b);
        local_drop(b);
        nothing_to_purge(b);
    });
    let taken = offer(&w.b, &w.creation);
    assert!(ran.load(Ordering::SeqCst), "premise: the drop ran ahead of the append");
    assert!(
        dropped_at(&w.b) < w.creation.stamp.hlc,
        "premise: the drop is older than the creation"
    );
    claim_the_apply_stopped(&w, &taken, "a local drop ahead of the append");
    claim_the_creation_is_judged_again(&w, "a local drop ahead of the append");
}

#[test]
fn a_database_drop_after_a_creations_validator_is_set_leaves_the_creation_unappended() {
    let w = world(Held::Empty, true);
    let ran = during(Race::DdlAppend, &w.b, |b| {
        the_setter_has_committed(b);
        local_database_drop(b);
        nothing_to_purge(b);
    });
    let taken = offer(&w.b, &w.creation);
    assert!(ran.load(Ordering::SeqCst), "premise: the drop ran ahead of the append");
    let database = w.b.database_dropped_at("shop").unwrap().expect("premise: the database's drop");
    assert!(database.hlc < w.creation.stamp.hlc, "premise: it is older than the creation");
    claim_the_apply_stopped(&w, &taken, "a database drop ahead of the append");
    claim_the_creation_is_judged_again(&w, "a database drop ahead of the append");
}

/// With no validator to set, the arm's own read is what the creation was judged by: the append is held to it too.
#[test]
fn a_drop_ahead_of_the_append_of_a_creation_with_no_validator_leaves_it_unappended() {
    let w = world_without_a_validator(Held::Empty, true);
    let ran = during(Race::DdlAppend, &w.b, |b| {
        assert!(orders(b).is_some(), "premise: the collection stands ahead of the append");
        local_drop(b);
        nothing_to_purge(b);
    });
    let taken = offer(&w.b, &w.creation);
    assert!(ran.load(Ordering::SeqCst), "premise: the drop ran ahead of the append");
    assert!(
        dropped_at(&w.b) < w.creation.stamp.hlc,
        "premise: the drop is older than the creation"
    );
    claim_the_apply_stopped(&w, &taken, "no validator, a drop ahead of the append");
    claim_the_creation_is_judged_again(&w, "no validator, a drop ahead of the append");
}

/// The same where the arm found the collection only as it took the writer, another creation of the name having made it.
#[test]
fn a_drop_ahead_of_the_append_over_a_collection_made_meanwhile_leaves_the_creation_unappended() {
    let w = world_without_a_validator(Held::Nothing, true);
    assert!(orders(&w.b).is_none(), "premise: B holds no collection of the name");
    let dropped_inside = Arc::new(AtomicBool::new(false));
    let inner = Arc::clone(&dropped_inside);
    let creation = w.creation.stamp.hlc;
    let ran = during(Race::ReplicatedCreate, &w.b, move |b| {
        let theirs = b.create_collection("shop", "orders").unwrap();
        assert!(theirs.created < creation, "premise: the other creation is the older");
        let on_b = Arc::clone(b);
        // Armed last: arming clears what the thread has recorded of absorbed races.
        race_hooks::at(Race::DdlAppend, move || {
            inner.store(true, Ordering::SeqCst);
            local_drop(&on_b);
            nothing_to_purge(&on_b);
        });
    });
    let taken = offer(&w.b, &w.creation);
    assert!(ran.load(Ordering::SeqCst), "premise: the other creation ran inside the arm's window");
    assert!(dropped_inside.load(Ordering::SeqCst), "premise: the drop ran ahead of the append");
    assert!(
        race_hooks::was_absorbed(Race::ReplicatedCreate),
        "premise: the arm found the collection made"
    );
    assert!(
        dropped_at(&w.b) < w.creation.stamp.hlc,
        "premise: the drop is older than the creation"
    );
    claim_the_apply_stopped(&w, &taken, "made meanwhile, a drop ahead of the append");
    claim_the_creation_is_judged_again(&w, "made meanwhile, a drop ahead of the append");
}

/// A collection of the name stands at the append, and it is not the one the validator was set on.
#[test]
fn a_collection_made_again_after_a_creations_validator_is_set_is_not_the_one_it_was_set_on() {
    let w = world(Held::ADocument, true);
    let ran = during(Race::DdlAppend, &w.b, |b| {
        the_setter_has_committed(b);
        local_drop(b);
        b.finish_purges_now().unwrap();
        assert_eq!(
            validator(b),
            Some(None),
            "premise: the purge's end made the collection again, with no validator"
        );
    });
    let taken = offer(&w.b, &w.creation);
    assert!(ran.load(Ordering::SeqCst), "premise: the drop ran ahead of the append");
    assert!(
        dropped_at(&w.b) < w.creation.stamp.hlc,
        "premise: the drop is older than the creation"
    );
    claim_the_apply_stopped(&w, &taken, "the name made again ahead of the append");
    claim_the_creation_is_judged_again(&w, "the name made again ahead of the append");
}

/// A guard: a drop at or after the creation, ahead of the append, leaves the creation history, to be appended at once.
#[test]
fn a_drop_stamped_after_a_creation_ahead_of_its_append_lets_it_be_appended_at_once() {
    let w = world(Held::Empty, true);
    // Planted: B's clock is passed over the creation, so that its client's drop is stamped above it.
    w.b.witness_hlc(w.creation.stamp.hlc);
    let ran = during(Race::DdlAppend, &w.b, |b| {
        the_setter_has_committed(b);
        local_drop(b);
        nothing_to_purge(b);
    });
    let taken = offer(&w.b, &w.creation);
    assert!(ran.load(Ordering::SeqCst), "premise: the drop ran ahead of the append");
    assert!(dropped_at(&w.b) > w.creation.stamp.hlc, "premise: the drop is after the creation");
    claim_history_in_this_apply(&w, &taken, "a drop after the creation, ahead of the append");
}

/// A guard: the tie, ahead of the append.
#[test]
fn a_drop_at_a_creations_time_ahead_of_its_append_lets_it_be_appended_at_once() {
    let w = world(Held::Empty, false);
    let planted = Stamp::new(w.creation.stamp.hlc, w.x.node_id(), w.creation.stamp.epoch);
    let ran = during(Race::DdlAppend, &w.b, move |b| {
        the_setter_has_committed(b);
        planted_drop(b, planted);
        nothing_to_purge(b);
    });
    let taken = offer(&w.b, &w.creation);
    assert!(ran.load(Ordering::SeqCst), "premise: the drop ran ahead of the append");
    assert_eq!(dropped_at(&w.b), w.creation.stamp.hlc, "premise: the drop ties with the creation");
    claim_history_in_this_apply(&w, &taken, "a drop at the creation's time, ahead of the append");
}

/// One entry delivered in a window, as a pull brings it: in position, so that a register event it carries takes effect.
fn in_a_window(b: &Engine, entry: &OplogEntry) -> crate::error::Result<SyncOutcome> {
    let mut theirs = VersionVector::default();
    theirs.observe(entry.stamp);
    let mine = b.witnessed_vector().unwrap();
    let mut outcome = SyncOutcome::default();
    b.apply_peer_window_into(
        &theirs,
        Some(&mine),
        std::slice::from_ref(entry),
        PeerWindow {
            scanned_to: entry.stamp.hlc,
            exhausted: true,
            passed_through: None,
            asked_partial: false,
        },
        &mut outcome,
    )?;
    Ok(outcome)
}

/// The transaction that appends a creation also puts the register's event in effect and settles the name, and that can
/// rewrite the very row the creation was judged by: here a recreation of the name takes the index of the collection it
/// replaces. The row is tested before any of it. Tested after, it would be found changed by what the same transaction
/// had just done, and the creation would stop on every delivery.
#[test]
fn a_recreation_whose_own_append_rewrites_its_row_is_taken_when_its_creation_comes_again() {
    let (a, _da) = engine();
    let (b, _db) = engine();
    b.create_collection("shop", "orders").unwrap();
    let on_item = IndexField { path: "item".into(), descending: false };
    b.create_index("shop", "orders", vec![on_item], false, Some("by_item".into())).unwrap();
    // The creation of a recreation of the name, as the member that recreates it mints it.
    let stamp =
        Stamp::new(Hlc::new(crate::engine::physical_now_ms() + 60_000, 0), a.node_id(), a.epoch());
    let physical = kimmy_core::recreation_name("orders", &stamp);
    let creation = crate::engine::ddl_entry(
        stamp,
        OpKind::CreateCollection,
        CollectionId::derive("shop", &physical),
        &CollectionCreate {
            db: "shop".into(),
            name: physical.clone(),
            merge_policy: MergePolicy::Document,
            validator: Some(spec()),
            join_retention_ms: None,
            loss_limits: None,
            stage: None,
            indexes: Vec::new(),
            validator_changed: None,
            append_only: false,
        },
    )
    .unwrap();

    // The first delivery makes the physical, in a transaction of its own, and the append's transaction then fails after
    // the settle (injected): the physical stands, and nothing of the entry is taken.
    race_hooks::fail_after_the_next_settle();
    let first = in_a_window(&b, &creation);
    assert!(first.is_err(), "premise: the first append fails after the settle: {first:?}");
    let made = b.get_collection("shop", &physical).expect("premise: the physical stands");
    assert!(
        made.indexes.is_empty() && !appended(&b, &creation) && !covers(&b, &creation),
        "premise: the append's transaction left nothing"
    );

    // The creation comes again and finds its collection standing.
    let again = in_a_window(&b, &creation).unwrap();
    assert_eq!(
        (again.stopped(), appended(&b, &creation)),
        (false, true),
        "CLAIM: the creation that comes again is taken: (it stopped, B has appended it); the apply: {again:?}"
    );
    let answers = b.resolve("shop", "orders").unwrap();
    assert_eq!(
        (answers.physical == physical, answers.meta.indexes.len()),
        (true, 1),
        "CLAIM: the name answers from the recreation, which took the index"
    );
}

// ---- the snapshot page ----

/// What A gives its life of `shop.orders` for a page to carry.
#[derive(Clone, Copy, Debug, Default)]
struct Shape {
    validator: bool,
    index: bool,
    vectors: bool,
    /// Vectors turned off again: the page carries a turn-off.
    vectors_off: bool,
    /// Document `2`.
    write: bool,
}

struct Paged {
    a: Arc<Engine>,
    b: Arc<Engine>,
    /// A stamp above B's standing life and below A's, for a drop (planted).
    planted: Stamp,
    _dirs: [tempfile::TempDir; 3],
}

fn vector_config() -> kimmy_core::VectorConfig {
    kimmy_core::VectorConfig {
        fields: vec!["text".into()],
        provider: kimmy_core::ProviderConfig::Byo {},
        dim: 4,
        metric: Default::default(),
        document_prefix: None,
        query_prefix: None,
        chunk: Default::default(),
    }
}

/// B holds the first life as `held` says; A, which never heard of it, makes its own as `shape` says.
fn paged(held: Held, shape: Shape) -> Paged {
    let (x, dx) = engine();
    let (a, da) = engine();
    let (b, db) = engine();
    let first = x.create_collection("shop", "orders").unwrap();
    if held == Held::ADocument {
        x.insert(&first, doc! { "_id": 1 }).unwrap();
    }
    b.apply_batch(&entries(&x)).unwrap();
    let standing = orders(&b).expect("premise: B holds the first life").created;
    later();
    a.create_collection_with_policy(
        "shop",
        "orders",
        MergePolicy::Document,
        shape.validator.then(spec),
    )
    .unwrap();
    if shape.index {
        let on_item = IndexField { path: "item".into(), descending: false };
        a.create_index("shop", "orders", vec![on_item], false, Some("by_item".into())).unwrap();
    }
    if shape.vectors || shape.vectors_off {
        a.configure_vectors("shop", "orders", vector_config()).unwrap();
    }
    if shape.vectors_off {
        assert!(a.disable_vectors("shop", "orders", false).unwrap(), "premise: A's turn-off");
    }
    if shape.write {
        let on_a = orders(&a).unwrap();
        a.insert(&on_a, doc! { "_id": 2 }).unwrap();
    }
    let page_life = orders(&a).unwrap().created;
    let planted = Stamp::new(Hlc::new(standing.wall_ms + 1, 0), x.node_id(), first_epoch(&x));
    assert!(
        standing < planted.hlc && planted.hlc < page_life,
        "premise: the planted stamp is above B's life and below A's"
    );
    Paged { a, b, planted, _dirs: [dx, da, db] }
}

fn first_epoch(x: &Engine) -> kimmy_core::Epoch {
    entries(x).first().expect("premise: X's creation").stamp.epoch
}

/// What of A's life a member holds.
#[derive(Debug, PartialEq)]
struct Holding {
    validator: Option<Option<ValidatorSpec>>,
    indexes: Vec<String>,
    vectors: Option<bool>,
    /// The stamps of the last change of the validator and of the vector configuration, a turn-off included.
    validator_changed: Option<Stamp>,
    vector_changed: Option<Stamp>,
    write: bool,
}

fn holding(e: &Engine) -> Holding {
    let meta = orders(e);
    Holding {
        validator: validator(e),
        indexes: meta
            .as_ref()
            .map(|c| c.indexes.iter().map(|i| i.name.clone()).collect())
            .unwrap_or_default(),
        vectors: meta.as_ref().map(|c| c.vector.is_some()),
        validator_changed: meta.as_ref().and_then(|c| c.validator_changed),
        vector_changed: meta.as_ref().and_then(|c| c.vector_changed),
        write: holds(e, 2),
    }
}

/// Where a pull stands, in a form two readings of it can be compared by.
fn position(progress: &SnapshotProgress) -> String {
    format!(
        "after {:?}, {} pages, complete {}",
        progress.after(),
        progress.pages(),
        progress.is_complete()
    )
}

/// How the pull of A's pages into B went, the page during which `interrupted` first ran set apart.
#[derive(Debug, Default)]
struct Pull {
    /// That page: (the progress moved, the answer names a purge wait, the apply failed), and the answer in full.
    interrupted: Option<((bool, bool, bool), String)>,
    /// Pages that left the progress where it was and named no purge wait.
    stalls: usize,
}

/// Pull until complete. A purge wait is met by running the purger.
fn pull(
    a: &Engine,
    b: &Engine,
    progress: &mut SnapshotProgress,
    interrupted: &AtomicBool,
    stop_at_the_interrupted_page: bool,
) -> Pull {
    let mut seen = Pull::default();
    let mut asked = 0;
    let mut pages_applied = 0;
    while !progress.is_complete() {
        asked += 1;
        assert!(asked <= 40, "CLAIM: the pull ends; so far {seen:?}");
        let page = a.snapshot_page(progress.after().cloned(), progress.scope()).unwrap();
        let before = position(progress);
        let ran_before = interrupted.load(Ordering::SeqCst);
        let answer = crate::test_pull::counted(
            &mut pages_applied,
            8,
            b.apply_snapshot_page(a.node_id(), progress, &page),
        );
        let moved = position(progress) != before;
        let (waits, failed) = match &answer {
            Ok(done) => (done.purge_pending.is_some(), false),
            Err(StorageError::CollectionPurging { .. }) => (true, true),
            Err(_) => (false, true),
        };
        if !moved && !waits && !failed {
            seen.stalls += 1;
        }
        if !ran_before && interrupted.load(Ordering::SeqCst) {
            seen.interrupted = Some(((moved, waits, failed), format!("{answer:?}")));
            if stop_at_the_interrupted_page {
                return seen;
            }
        }
        if waits {
            b.finish_purges_now().unwrap();
        } else if let Err(error) = answer {
            panic!("CLAIM: a page applies, or waits for a purge: {error}; so far {seen:?}");
        }
    }
    seen
}

/// The page during which the drop ran must stop: its progress not moved, no purge wait named (there may be none to
/// wait on), no failure. The same pull then ends with A's collection as A holds it.
fn claim_the_page_stops_and_is_judged_again(
    w: &Paged,
    mut progress: SnapshotProgress,
    ran: &AtomicBool,
    what: &str,
) {
    let first = pull(&w.a, &w.b, &mut progress, ran, true);
    assert!(ran.load(Ordering::SeqCst), "premise: the drop ran inside a page");
    let (came_to, answer) = first.interrupted.expect("premise: the interrupted page");
    assert_eq!(
        dropped_at(&w.b),
        w.planted.hlc,
        "premise: B holds the planted drop, older than the page's life"
    );
    assert_eq!(
        came_to,
        (false, false, false),
        "CLAIM: {what}: the page stops: (its progress moved, it names a purge wait, it failed); B then holds {:?}; the \
         answer: {answer}",
        holding(&w.b)
    );
    w.b.finish_purges_now().unwrap();
    pull(&w.a, &w.b, &mut progress, ran, false);
    w.b.finish_purges_now().unwrap();
    assert_eq!(
        holding(&w.b),
        holding(&w.a),
        "CLAIM: {what}: the pull ends with A's collection as A holds it"
    );
}

/// The planted drop, at `race`, inside a page of A's life.
fn planted_during(race: Race, w: &Paged) -> Arc<AtomicBool> {
    let planted = w.planted;
    during(race, &w.b, move |b| {
        planted_drop(b, planted);
        nothing_to_purge(b);
    })
}

const WITH_A_VALIDATOR: Shape =
    Shape { validator: true, index: false, vectors: false, vectors_off: false, write: true };

#[test]
fn a_collections_page_stops_where_a_drop_takes_the_collection_under_the_validator_setter() {
    let w = paged(Held::Empty, WITH_A_VALIDATOR);
    let ran = planted_during(Race::Validator, &w);
    let progress = SnapshotProgress::of_collection(orders_id());
    claim_the_page_stops_and_is_judged_again(&w, progress, &ran, "a scoped page, the setter");
}

#[test]
fn a_whole_database_page_stops_where_a_drop_takes_the_collection_under_the_validator_setter() {
    let w = paged(Held::Empty, WITH_A_VALIDATOR);
    let ran = planted_during(Race::Validator, &w);
    let progress = SnapshotProgress::whole_database();
    claim_the_page_stops_and_is_judged_again(&w, progress, &ran, "a whole page, the setter");
}

/// The drop commits once the vector configuration has: the validator step's own read finds nothing.
#[test]
fn a_page_stops_where_a_drop_takes_the_collection_ahead_of_the_validator_step() {
    let w = paged(Held::Empty, Shape { vectors: true, ..WITH_A_VALIDATOR });
    let ran = planted_during(Race::VectorsCommitted, &w);
    let progress = SnapshotProgress::of_collection(orders_id());
    claim_the_page_stops_and_is_judged_again(&w, progress, &ran, "ahead of the validator step");
}

/// The drop commits at `race` in the index step. A page that goes on over it comes next to the vector step, and the
/// purge ends ahead of that, so that the step finds the name standing again: made from its row, with no index.
fn a_page_stops_for_the_index_step(race: Race, what: &str) {
    let w = paged(Held::ADocument, Shape { index: true, ..WITH_A_VALIDATOR });
    let (planted, on_b) = (w.planted, Arc::clone(&w.b));
    let ran = during(race, &w.b, move |b| {
        planted_drop(b, planted);
        assert!(b.purge_pending(orders_id()).unwrap(), "premise: the document waits to be purged");
        // Armed from inside the first, to run later in the same page, if the page goes on that far.
        race_hooks::at(Race::RestoreIndexed, move || {
            // A page that stops never comes here, and the hook is met only when the page is asked for again, over the
            // collection that asking has by then made: there is no purge to end there, and nothing is done.
            if orders(&on_b).is_some() {
                return;
            }
            on_b.finish_purges_now().unwrap();
            assert!(
                orders(&on_b).is_some_and(|c| c.indexes.is_empty() && c.validator.is_none()),
                "premise: the purge's end made the collection again, with no index"
            );
        });
    });
    let progress = SnapshotProgress::of_collection(orders_id());
    claim_the_page_stops_and_is_judged_again(&w, progress, &ran, what);
}

#[test]
fn a_page_stops_where_a_drop_takes_the_collection_before_an_index_is_read() {
    a_page_stops_for_the_index_step(Race::RestoreDefinitions, "before an index is read");
}

#[test]
fn a_page_stops_where_a_drop_takes_the_collection_while_an_index_is_built() {
    a_page_stops_for_the_index_step(Race::IndexCreation, "while an index is built");
}

/// A life with vectors and with no index and no validator: the vector step's first read is the first to find the
/// collection gone, and no later step reads it again.
#[test]
fn a_page_stops_where_a_drop_takes_the_collection_ahead_of_the_vector_step() {
    let w = paged(Held::Empty, Shape { vectors: true, ..Shape::default() });
    let ran = planted_during(Race::RestoreDefinitions, &w);
    let progress = SnapshotProgress::of_collection(orders_id());
    claim_the_page_stops_and_is_judged_again(&w, progress, &ran, "ahead of the vector step");
}

#[test]
fn a_page_stops_where_a_drop_takes_the_collection_under_a_vector_configuration() {
    let w = paged(Held::Empty, Shape { vectors: true, ..Shape::default() });
    let ran = planted_during(Race::VectorConfiguration, &w);
    let progress = SnapshotProgress::of_collection(orders_id());
    claim_the_page_stops_and_is_judged_again(&w, progress, &ran, "under a vector configuration");
}

#[test]
fn a_page_stops_where_a_drop_takes_the_collection_under_a_vector_turn_off() {
    let w = paged(Held::Empty, Shape { vectors_off: true, ..Shape::default() });
    let ran = planted_during(Race::VectorRemoval, &w);
    let progress = SnapshotProgress::of_collection(orders_id());
    claim_the_page_stops_and_is_judged_again(&w, progress, &ran, "under a vector turn-off");
}

/// The validator step looks for its collection through the register, which can read a name as absent over a collection
/// that stands. Nothing was dropped, and a page that stopped there would stop there every time it was asked for.
#[test]
fn a_page_goes_on_where_the_register_reads_a_standing_collections_name_as_absent() {
    let (a, _da) = engine();
    let (b, _db) = engine();
    let standing = b.create_collection("shop", "orders").unwrap().created;
    later();
    a.create_collection_with_policy("shop", "orders", MergePolicy::Document, Some(spec())).unwrap();
    let page_life = orders(&a).unwrap().created;
    // Planted: a drop of the name in effect in B's register, older than A's life, with nothing buried for it.
    let planted = Stamp::new(Hlc::new(standing.wall_ms + 1, 0), a.node_id(), a.epoch());
    assert!(planted.hlc < page_life, "premise: the planted drop is older than A's life");
    let txn = b.begin_write(crate::engine::WriterHolder::Ddl).unwrap();
    let put = crate::register::put(&txn, "shop", "orders", planted, RegisterEvent::LogicalDrop);
    assert_eq!(put.unwrap(), Put::Stored, "premise: the planted event is stored");
    txn.commit().unwrap();
    assert!(orders(&b).is_some(), "premise: the collection stands");
    assert!(b.resolve("shop", "orders").is_err(), "premise: the name reads as absent");

    let mut progress = SnapshotProgress::of_collection(orders_id());
    let page = a.snapshot_page(None, progress.scope()).unwrap();
    assert!(
        page.collections.iter().any(|state| state.validator_changed.is_some()),
        "premise: the page carries a change of the validator"
    );
    let done = b.apply_snapshot_page(a.node_id(), &mut progress, &page).unwrap();
    assert_eq!(
        (done.overtaken, progress.pages()),
        (None, 1),
        "CLAIM: the page goes on: (the collection it says it stopped for, pages taken)"
    );
}

/// The drops the product itself makes inside a page.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum TheDrop {
    /// X's drop, which A took before it made the name again.
    ReplicatedTakenByA,
    /// X's drop, which A never heard of; A's clock is ahead.
    ReplicatedNeverHeardByA,
    /// B's own client's drop; A never heard of the first life and its clock is ahead.
    Local,
}

/// B holds the first life, with a document; A makes `orders` with a validator and writes document `2`; the drop runs
/// at the validator's seam of a page.
fn a_product_drop_inside_a_page(drop: TheDrop, whole: bool) {
    let (x, _dx) = engine();
    let (a, _da) = engine();
    let (b, _db) = engine();
    let first = x.create_collection("shop", "orders").unwrap();
    x.insert(&first, doc! { "_id": 1 }).unwrap();
    b.apply_batch(&entries(&x)).unwrap();
    assert!(holds(&b, 1), "premise: B holds the first life");
    let drop_entry = (drop != TheDrop::Local).then(|| {
        if drop == TheDrop::ReplicatedTakenByA {
            a.apply_batch(&entries(&x)).unwrap();
        }
        later();
        x.drop_collection("shop", "orders").unwrap();
        let found = entries(&x)
            .into_iter()
            .find(|e| e.kind == OpKind::DropCollection && e.collection == orders_id())
            .expect("premise: the drop's entry");
        if drop == TheDrop::ReplicatedTakenByA {
            a.apply_batch(std::slice::from_ref(&found)).unwrap();
            a.finish_purges_now().unwrap();
        }
        later();
        found
    });
    if drop != TheDrop::ReplicatedTakenByA {
        a.witness_hlc(Hlc::new(crate::engine::physical_now_ms() + 60_000, 0));
    }
    a.create_collection_with_policy("shop", "orders", MergePolicy::Document, Some(spec())).unwrap();
    let on_a = orders(&a).unwrap();
    a.insert(&on_a, doc! { "_id": 2 }).unwrap();

    let ran = during(Race::Validator, &b, move |b| match drop_entry {
        Some(entry) => {
            offer(b, &entry);
        }
        None => local_drop(b),
    });
    let mut progress = if whole {
        SnapshotProgress::whole_database()
    } else {
        SnapshotProgress::of_collection(orders_id())
    };
    let seen = pull(&a, &b, &mut progress, &ran, false);
    assert!(ran.load(Ordering::SeqCst), "premise: the drop ran inside a page");
    b.finish_purges_now().unwrap();
    if drop == TheDrop::Local {
        assert!(
            dropped_at(&b) >= on_a.created,
            "premise: the page passes B's clock over A's life first, so the client's drop is the newer"
        );
        assert!(
            seen.stalls <= 1 && orders(&b).is_none(),
            "CLAIM: the pull completes, stops at most once, and nothing is made again: {seen:?}, {:?}",
            holding(&b)
        );
        a.apply_batch(&entries(&b)).unwrap();
        a.finish_purges_now().unwrap();
        assert!(orders(&a).is_none(), "CLAIM: and A, taking B's drop, ends the same");
    } else {
        assert!(dropped_at(&b) < on_a.created, "premise: the drop is older than A's life");
        assert_eq!(
            holding(&b),
            holding(&a),
            "CLAIM: the older drop leaves B with A's life, its validator and its write"
        );
    }
}

#[test]
fn a_replicated_drop_the_sender_took_inside_a_collections_page_keeps_the_pages_life() {
    a_product_drop_inside_a_page(TheDrop::ReplicatedTakenByA, false);
}

#[test]
fn a_replicated_drop_the_sender_took_inside_a_whole_database_page_keeps_the_pages_life() {
    a_product_drop_inside_a_page(TheDrop::ReplicatedTakenByA, true);
}

#[test]
fn a_replicated_drop_the_sender_never_heard_inside_a_collections_page_keeps_the_pages_life() {
    a_product_drop_inside_a_page(TheDrop::ReplicatedNeverHeardByA, false);
}

#[test]
fn a_replicated_drop_the_sender_never_heard_inside_a_whole_database_page_keeps_the_pages_life() {
    a_product_drop_inside_a_page(TheDrop::ReplicatedNeverHeardByA, true);
}

#[test]
fn a_clients_drop_inside_a_collections_page_ends_the_pages_life_for_good() {
    a_product_drop_inside_a_page(TheDrop::Local, false);
}

#[test]
fn a_clients_drop_inside_a_whole_database_page_ends_the_pages_life_for_good() {
    a_product_drop_inside_a_page(TheDrop::Local, true);
}
