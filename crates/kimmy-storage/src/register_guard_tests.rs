//! Guards of four readers of what a drop or a binding left, written on today's tree and green on it: the purges owed after a
//! restart, a rewind across a flip on a member that joined, the floor a flip hands the physical it makes visible after a database's
//! drop, and a stream resumed across a flip. They hold the answers while the readers of the drop tables change.

use bson::doc;
use kimmy_core::{
    CollectionBind, CollectionId, CollectionRef, Enforcement, Hlc, IndexCreate, IndexField,
    IndexMeta, MergePolicy, OpKind, OplogEntry, ResumeToken, Stamp, VersionVector,
};

use crate::watch::{ChangeEvent, WatchOptions, WatchScope};
use crate::{Engine, PeerWindow, SnapshotProgress, SyncOutcome, WalkScope, physical_now_ms};

const DB: &str = "app";
const STAGE: &str = "orders.__stg.a1";

fn engine() -> (Engine, tempfile::TempDir) {
    let dir = tempfile::tempdir().unwrap();
    (Engine::open(&dir.path().join("kimmy.redb")).unwrap(), dir)
}

fn reopen(e: Engine, dir: &tempfile::TempDir) -> Engine {
    drop(e);
    Engine::open(&dir.path().join("kimmy.redb")).unwrap()
}

fn everything(from: &Engine) -> Vec<OplogEntry> {
    from.entries_for_peer(Hlc::ZERO, 10_000, WalkScope::Background).unwrap().entries
}

fn window(b: &Engine, entries: &[OplogEntry]) -> SyncOutcome {
    let mut theirs = VersionVector::default();
    for entry in entries {
        theirs.observe(entry.stamp);
    }
    let mine = b.witnessed_vector().unwrap();
    let mut outcome = SyncOutcome::default();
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
        &mut outcome,
    )
    .unwrap();
    outcome
}

fn identity() -> CollectionId {
    CollectionId::derive(DB, "orders")
}

fn stage_id() -> CollectionId {
    CollectionId::derive(DB, STAGE)
}

fn stamp_at(by: &Engine, wall_ms: u64) -> Stamp {
    Stamp::new(Hlc::new(wall_ms, 0), by.node_id(), by.epoch())
}

/// Wait until the clock has passed `wall_ms`, so that what is made next is stamped above it.
fn pass(wall_ms: u64) {
    while physical_now_ms() <= wall_ms + 1 {
        std::thread::sleep(std::time::Duration::from_millis(1));
    }
}

fn the_stage_made_by(a: &Engine) -> OplogEntry {
    let deadline = Hlc::new(physical_now_ms() + 60_000, 0);
    a.create_stage(DB, STAGE, MergePolicy::Document, deadline).unwrap();
    everything(a)
        .into_iter()
        .find(|e| e.kind == OpKind::CreateCollection && e.collection == stage_id())
        .unwrap()
}

fn bind_by(a: &Engine, wall_ms: u64) -> OplogEntry {
    OplogEntry {
        stamp: stamp_at(a, wall_ms),
        kind: OpKind::BindCollection,
        collection: identity(),
        doc_id: None,
        body: Some(
            bson::serialize_to_vec(&CollectionBind {
                db: DB.into(),
                name: "orders".into(),
                physical: STAGE.into(),
            })
            .unwrap(),
        ),
        meta: None,
    }
}

fn database_drop_by(a: &Engine, wall_ms: u64) -> OplogEntry {
    crate::engine::ddl_entry(
        stamp_at(a, wall_ms),
        OpKind::DropCollection,
        kimmy_core::database_drop_id(DB),
        &CollectionRef::new(DB, kimmy_core::DATABASE_DROP_NAME),
    )
    .unwrap()
}

/// A member that holds `orders` with a document and the stage `a` made, and has applied a binding of the stage above both.
fn flipped_member(a: &Engine, creation: &OplogEntry) -> (Engine, tempfile::TempDir, OplogEntry) {
    let (m, d) = engine();
    let orders = m.create_collection(DB, "orders").unwrap();
    m.insert(&orders, doc! { "_id": 1, "v": "old" }).unwrap();
    m.apply_batch(std::slice::from_ref(creation)).unwrap();
    let wall = [orders.created.wall_ms, creation.stamp.hlc.wall_ms, physical_now_ms()]
        .into_iter()
        .max()
        .unwrap()
        + 1;
    let bind = bind_by(a, wall);
    window(&m, std::slice::from_ref(&bind));
    assert_eq!(m.resolve(DB, "orders").unwrap().physical, STAGE, "premise: the flip is visible");
    (m, d, bind)
}

/// Every page of `sender`, whole-database, into `joiner`.
fn join(joiner: &Engine, sender: &Engine) {
    let mut progress = SnapshotProgress::whole_database();
    for _ in 0..50 {
        if progress.is_complete() {
            joiner.finish_purges_now().unwrap();
            return;
        }
        let page = sender.snapshot_page(progress.after().cloned(), progress.scope()).unwrap();
        let applied = joiner.apply_snapshot_page(sender.node_id(), &mut progress, &page).unwrap();
        if applied.purge_pending.is_some() {
            joiner.finish_purges_now().unwrap();
        }
    }
    panic!("the pull did not complete");
}

// ---- Purges owed, found after a restart ---------------------------------------------------------------------------------------------

#[test]
fn a_purge_owed_for_a_bound_out_identity_is_found_after_a_restart() {
    let (a, _da) = engine();
    let creation = the_stage_made_by(&a);
    let (m, d, _bind) = flipped_member(&a, &creation);
    assert_eq!(
        m.owed_purges().unwrap(),
        vec![identity()],
        "premise: the flip leaves the identity's rows owed"
    );
    let m = reopen(m, &d);
    assert_eq!(m.owed_purges().unwrap(), vec![identity()], "found after a restart");
    m.finish_purges_now().unwrap();
    assert!(m.owed_purges().unwrap().is_empty(), "and owed no more once it ran");
}

#[test]
fn a_purge_owed_for_a_database_dropped_collection_is_found_after_a_restart() {
    let (a, _da) = engine();
    let (m, d) = engine();
    let orders = m.create_collection(DB, "orders").unwrap();
    m.insert(&orders, doc! { "_id": 1, "v": "old" }).unwrap();
    let drop = database_drop_by(&a, orders.created.wall_ms.max(physical_now_ms()) + 1);
    window(&m, std::slice::from_ref(&drop));
    assert!(m.get_collection(DB, "orders").is_err(), "premise: the database's drop buried it");
    assert_eq!(m.owed_purges().unwrap(), vec![identity()], "premise: its rows are owed");
    let m = reopen(m, &d);
    assert_eq!(m.owed_purges().unwrap(), vec![identity()], "found after a restart");
}

// ---- A rewind across a flip ------------------------------------------------------------------------------------------------------

#[test]
fn a_rewind_to_before_a_flip_is_refused_on_a_member_that_joined_after_it() {
    let (a, _da) = engine();
    let creation = the_stage_made_by(&a);
    let (f, _df, bind) = flipped_member(&a, &creation);
    let (j, _dj) = engine();
    join(&j, &f);
    assert_eq!(
        j.resolve(DB, "orders").unwrap().physical,
        STAGE,
        "premise: the joiner serves the stage"
    );
    assert!(
        everything(&j).iter().all(|e| e.kind != OpKind::BindCollection),
        "premise: no binding entry in the joiner's oplog, so the register came with the join"
    );
    let before_the_flip = Hlc::new(bind.stamp.hlc.wall_ms - 1, 0);
    assert!(
        creation.stamp.hlc <= before_the_flip,
        "premise: an earlier event (the stage's creation) is below the target"
    );
    let refused = j.rewind_to(before_the_flip);
    assert!(refused.is_err(), "the rewind across the flip is refused: {refused:?}");
    assert_eq!(j.resolve(DB, "orders").unwrap().physical, STAGE, "and nothing was written");
}

// ---- The floor a flip hands on, after a database's drop ------------------------------------------------------------------------------

/// A replicated creation of the index `x` addressed to `collection`, stamped at `wall_ms` by `by`.
fn index_entry_of(by: &Engine, collection: &str, wall_ms: u64) -> OplogEntry {
    let index = IndexMeta {
        id: IndexMeta::derive_id("x"),
        name: "x".into(),
        fields: vec![IndexField::ascending("t")],
        unique: false,
        enforcement: Enforcement::Local,
        multikey: false,
        expire_after_secs: None,
        partial_filter: None,
        created: None,
    };
    OplogEntry {
        stamp: stamp_at(by, wall_ms),
        kind: OpKind::CreateIndex,
        collection: CollectionId::derive(DB, collection),
        doc_id: None,
        body: Some(
            bson::serialize_to_vec(&IndexCreate {
                db: DB.into(),
                collection: collection.into(),
                index,
            })
            .unwrap(),
        ),
        meta: None,
    }
}

#[test]
fn after_a_flip_that_follows_a_database_drop_a_definition_at_or_below_the_drop_is_history_on_the_new_physical()
 {
    let (a, _da) = engine();
    let (m, _d) = engine();
    let first = m.create_collection(DB, "orders").unwrap();
    let drop = database_drop_by(&a, first.created.wall_ms.max(physical_now_ms()) + 1);
    window(&m, std::slice::from_ref(&drop));
    assert!(
        m.get_collection(DB, "orders").is_err(),
        "premise: the database's drop buried the first life"
    );
    pass(drop.stamp.hlc.wall_ms);
    let second = m.create_collection(DB, "orders").unwrap();
    assert!(second.created > drop.stamp.hlc, "premise: the second life is above the drop");
    let creation = the_stage_made_by(&a);
    assert!(creation.stamp > drop.stamp, "premise: the stage is above the drop");
    m.apply_batch(std::slice::from_ref(&creation)).unwrap();
    let wall = [second.created.wall_ms, creation.stamp.hlc.wall_ms, physical_now_ms()]
        .into_iter()
        .max()
        .unwrap()
        + 1;
    window(&m, std::slice::from_ref(&bind_by(&a, wall)));
    assert_eq!(m.resolve(DB, "orders").unwrap().physical, STAGE, "premise: the flip");
    let floor = m.get_collection(DB, STAGE).unwrap().definition_floor;
    assert!(
        floor.is_some_and(|floor| floor >= drop.stamp.hlc),
        "the new physical's definition floor is at or above the database's drop: {floor:?}"
    );
    // addressed to the name, which the new physical serves (an entry addressed to the stage is refused on the name)
    let at_the_drop = index_entry_of(&a, "orders", drop.stamp.hlc.wall_ms);
    window(&m, std::slice::from_ref(&at_the_drop));
    assert!(
        m.get_collection(DB, STAGE).unwrap().index("x").is_none(),
        "a definition at the drop is history on the new physical"
    );
    let above = index_entry_of(&a, "orders", wall + 1);
    window(&m, std::slice::from_ref(&above));
    assert!(
        m.get_collection(DB, STAGE).unwrap().index("x").is_some(),
        "control: one above the floor is applied"
    );
}

// ---- A stream resumed across a flip --------------------------------------------------------------------------------------------------

/// Another member's token for its own insert into `orders`: `e` makes the collection and the document, its stream reads it.
async fn token_of_another_member(e: &Engine) -> ResumeToken {
    let orders = e.create_collection(DB, "orders").unwrap();
    let mut stream = e.watch(WatchScope::Collection(identity()), WatchOptions::default()).unwrap();
    e.insert(&orders, doc! { "_id": 1, "v": "seen" }).unwrap();
    loop {
        let event = tokio::time::timeout(std::time::Duration::from_secs(5), stream.next(e))
            .await
            .expect("premise: the stream delivers")
            .expect("premise: the stream is open");
        if let ChangeEvent::Change { entry, token, .. } = event
            && entry.kind == OpKind::Insert
        {
            return token;
        }
    }
}

fn resume(e: &Engine, token: &ResumeToken) -> crate::Result<crate::watch::ChangeStream> {
    e.watch(
        WatchScope::Collection(identity()),
        WatchOptions { resume_after: Some(token.clone()), start_at: None, ..Default::default() },
    )
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stream_resumed_across_a_flip_by_a_token_from_before_it_is_refused_and_one_from_after_it_is_not()
 {
    let (a, _da) = engine();
    let creation = the_stage_made_by(&a);
    let (e1, _d1) = engine();
    let before = token_of_another_member(&e1).await;
    let (m, _d, bind) = flipped_member(&a, &creation);
    assert!(before.to_stamp() < bind.stamp, "premise: the token is from before the flip");
    let refused = resume(&m, &before);
    assert!(
        matches!(&refused, Err(crate::StorageError::Core(kimmy_core::Error::ResumeTokenExpired))),
        "refused: {:?}",
        refused.as_ref().err()
    );
    pass(bind.stamp.hlc.wall_ms);
    let (e2, _d2) = engine();
    let after = token_of_another_member(&e2).await;
    assert!(after.to_stamp() > bind.stamp, "premise: the token is from after the flip");
    // the token is from another member whose entries this one has not taken, so the resume may wait; what it must not be is expired
    let resumed = resume(&m, &after);
    assert!(
        !matches!(&resumed, Err(crate::StorageError::Core(kimmy_core::Error::ResumeTokenExpired))),
        "control: a token from after the flip is not refused as from the buried life: {:?}",
        resumed.as_ref().err()
    );
}
