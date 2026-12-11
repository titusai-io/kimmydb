//! Guards of the creation check and the existence half of the divergence check: what a member that has heard of an ending does when
//! a peer that has not still holds the ended physical, and what it reports of a peer's life of a name it has buried. Written on
//! today's tree. Each says whether it is a guard (green and to stay) or a pin of today's answer (to change with the readers' move).

use bson::doc;
use kimmy_core::{
    CollectionBind, CollectionId, CollectionRef, Hlc, MergePolicy, OpKind, OplogEntry, Stamp,
    VersionVector,
};

use crate::divergence::{LocalState, PeerAnswer, compare};
use crate::{Engine, PeerWindow, SnapshotProgress, SyncOutcome, WalkScope, physical_now_ms};

const DB: &str = "app";
const STAGE: &str = "orders.__stg.a1";

fn engine() -> (Engine, tempfile::TempDir) {
    let dir = tempfile::tempdir().unwrap();
    (Engine::open(&dir.path().join("kimmy.redb")).unwrap(), dir)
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

fn id_of(name: &str) -> CollectionId {
    CollectionId::derive(DB, name)
}

fn local_state(e: &Engine) -> LocalState {
    LocalState {
        collections: e.all_collection_ids().unwrap(),
        probe: None,
        dropped: e.collection_tombstones().unwrap(),
    }
}

fn answer_of(e: &Engine) -> PeerAnswer {
    PeerAnswer {
        collections: e.all_collection_ids().unwrap(),
        probe_count: None,
        incarnations: e.collection_incarnations().unwrap(),
    }
}

fn pass(wall_ms: u64) {
    while physical_now_ms() <= wall_ms + 1 {
        std::thread::sleep(std::time::Duration::from_millis(1));
    }
}

fn stamp_at(by: &Engine, wall_ms: u64) -> Stamp {
    Stamp::new(Hlc::new(wall_ms, 0), by.node_id(), by.epoch())
}

fn bind_by(a: &Engine, wall_ms: u64) -> OplogEntry {
    OplogEntry {
        stamp: stamp_at(a, wall_ms),
        kind: OpKind::BindCollection,
        collection: id_of("orders"),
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

fn the_stage_made_by(a: &Engine) -> OplogEntry {
    let deadline = Hlc::new(physical_now_ms() + 60_000, 0);
    a.create_stage(DB, STAGE, MergePolicy::Document, deadline).unwrap();
    everything(a)
        .into_iter()
        .find(|e| e.kind == OpKind::CreateCollection && e.collection == id_of(STAGE))
        .unwrap()
}

fn pull(receiver: &Engine, sender: &Engine, progress: SnapshotProgress) -> SnapshotProgress {
    let mut progress = progress;
    for _ in 0..50 {
        if progress.is_complete() {
            return progress;
        }
        let page = sender.snapshot_page(progress.after().cloned(), progress.scope()).unwrap();
        let applied = receiver.apply_snapshot_page(sender.node_id(), &mut progress, &page).unwrap();
        if applied.purge_pending.is_some() {
            receiver.finish_purges_now().unwrap();
        }
    }
    panic!("the pull did not complete");
}

// ---- The existence half --------------------------------------------------------------------------------------------------------

/// A collection that never ended, on a peer, is reported missing: the control of the rows below.
#[test]
fn a_peers_life_of_a_collection_that_never_ended_is_reported_missing() {
    let (m, _dm) = engine();
    let (p, _dp) = engine();
    p.create_collection(DB, "items").unwrap();
    let findings = compare(&local_state(&m), &answer_of(&p));
    assert_eq!(findings.existence, [id_of("items")].into_iter().collect());
}

/// A peer's life created above a plain drop is still reported: it is a later life this member has not made.
#[test]
fn a_peers_life_created_above_a_plain_drop_is_still_reported() {
    let (m, _dm) = engine();
    m.create_collection(DB, "items").unwrap();
    assert!(m.drop_collection(DB, "items").unwrap());
    let dropped_at = m.collection_dropped_at(id_of("items")).unwrap().unwrap();
    pass(dropped_at.hlc.wall_ms);
    let (p, _dp) = engine();
    p.create_collection(DB, "items").unwrap();
    assert!(
        p.collection_incarnations().unwrap()[&id_of("items")] > dropped_at.hlc,
        "premise: the peer's life is above the drop"
    );
    let findings = compare(&local_state(&m), &answer_of(&p));
    assert_eq!(findings.existence, [id_of("items")].into_iter().collect());
}

/// A peer's life of the identity that this member bound out, a life created BELOW the binding: no finding (it is the life the
/// binding ended).
#[test]
fn a_peers_life_below_a_binding_record_raises_no_finding() {
    let (a, _da) = engine();
    let creation = the_stage_made_by(&a);
    let (p, _dp) = engine();
    p.create_collection(DB, "orders").unwrap();
    let (m, _dm) = engine();
    m.create_collection(DB, "orders").unwrap();
    m.apply_batch(std::slice::from_ref(&creation)).unwrap();
    pass(creation.stamp.hlc.wall_ms);
    window(&m, std::slice::from_ref(&bind_by(&a, physical_now_ms() + 1)));
    assert_eq!(m.resolve(DB, "orders").unwrap().physical, STAGE, "premise: the flip");
    assert!(compare(&local_state(&m), &answer_of(&p)).existence.is_empty());
}

/// TODAY'S ANSWER, a pin: a peer's life of the identity created ABOVE the binding's record is reported, since the stamp is
/// compared with the record. Once a binding's record is a register mark the answer is none (the row beside this one, ignored until then).
#[test]
fn a_peers_life_above_a_binding_record_is_reported_today() {
    let (a, _da) = engine();
    let creation = the_stage_made_by(&a);
    let (m, _dm) = engine();
    m.create_collection(DB, "orders").unwrap();
    m.apply_batch(std::slice::from_ref(&creation)).unwrap();
    pass(creation.stamp.hlc.wall_ms);
    let bind = bind_by(&a, physical_now_ms() + 1);
    window(&m, std::slice::from_ref(&bind));
    assert_eq!(m.resolve(DB, "orders").unwrap().physical, STAGE, "premise: the flip");
    pass(bind.stamp.hlc.wall_ms);
    let (p, _dp) = engine();
    p.create_collection(DB, "orders").unwrap();
    assert!(
        p.collection_incarnations().unwrap()[&id_of("orders")] > bind.stamp.hlc,
        "premise: the peer's life is above the binding"
    );
    let findings = compare(&local_state(&m), &answer_of(&p));
    assert_eq!(findings.existence, [id_of("orders")].into_iter().collect());
}

#[test]
#[ignore = "the rule that lands with the readers' move: a peer's life dated above a register mark raises no finding"]
fn a_peers_life_above_a_register_mark_raises_no_finding() {
    let (a, _da) = engine();
    let creation = the_stage_made_by(&a);
    let (m, _dm) = engine();
    m.create_collection(DB, "orders").unwrap();
    m.apply_batch(std::slice::from_ref(&creation)).unwrap();
    pass(creation.stamp.hlc.wall_ms);
    let bind = bind_by(&a, physical_now_ms() + 1);
    window(&m, std::slice::from_ref(&bind));
    pass(bind.stamp.hlc.wall_ms);
    let (p, _dp) = engine();
    p.create_collection(DB, "orders").unwrap();
    assert!(compare(&local_state(&m), &answer_of(&p)).existence.is_empty());
}

// ---- A peer that has not heard of an ending -------------------------------------------------------------------------------------

/// A stage that a database's drop ended on this member, held alive by a lagging peer: its whole page and its scoped page make
/// nothing here and store nothing, and a member that joins from this member holds none either.
#[test]
fn a_lagging_peers_pages_do_not_make_a_stage_a_database_drop_ended() {
    let (a, _da) = engine();
    let creation = the_stage_made_by(&a);
    let (lagger, _dl) = engine();
    lagger.apply_batch(std::slice::from_ref(&creation)).unwrap();
    lagger.create_collection(DB, "kept").unwrap();
    let (m, _dm) = engine();
    m.apply_batch(std::slice::from_ref(&creation)).unwrap();
    pass(creation.stamp.hlc.wall_ms);
    let drop = database_drop_by(&a, physical_now_ms() + 1);
    window(&m, std::slice::from_ref(&drop));
    assert!(m.get_collection(DB, STAGE).is_err(), "premise: the stage is ended here");
    assert!(lagger.get_collection(DB, STAGE).is_ok(), "premise: the lagger still holds it");
    let holds_nothing_of_it = |e: &Engine, what: &str| {
        assert!(e.get_collection(DB, STAGE).is_err(), "{what}: the stage is not made");
        assert!(
            e.all_collection_ids().unwrap().iter().all(|id| *id != id_of(STAGE)),
            "{what}: and no collection stands under its id"
        );
    };
    pull(&m, &lagger, SnapshotProgress::whole_database());
    holds_nothing_of_it(&m, "a whole page");
    pull(&m, &lagger, SnapshotProgress::of_collection(id_of(STAGE)));
    holds_nothing_of_it(&m, "a scoped page");
    let (j, _dj) = engine();
    pull(&j, &m, SnapshotProgress::whole_database());
    holds_nothing_of_it(&j, "a joiner");
    let _ = doc! {};
}
