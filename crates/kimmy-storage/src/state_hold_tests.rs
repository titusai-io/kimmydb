//! Step 3, item (3.3): the hole a state-only apply leaves (`state_held`). The recorder is raise-only, keyed by
//! the origin's node and epoch, and the one the grant uses still declines to record over what the servable
//! vector already covers.

use kimmy_core::{Epoch, Hlc, NodeId, Origin, Stamp, VersionVector};
use redb::ReadableDatabase;

use crate::engine::WriterHolder;
use crate::{Engine, RetentionPolicy, ServeVerdict, tables};

fn engine() -> (Engine, tempfile::TempDir) {
    let dir = tempfile::tempdir().unwrap();
    (Engine::open(&dir.path().join("kimmy.redb")).unwrap(), dir)
}

fn origin(node: u8, epoch: u64) -> Origin {
    Origin { node: NodeId::from_bytes([node; 16]), epoch: Epoch::from_u64(epoch) }
}

fn record_at(e: &Engine, origin: Origin, wall_ms: u64) -> bool {
    let txn = e.begin_write(WriterHolder::Replication).unwrap();
    let raised = Engine::record_state_held_at_in_txn(&txn, origin, Hlc::new(wall_ms, 0)).unwrap();
    txn.commit().unwrap();
    raised
}

#[test]
fn a_hole_only_rises_and_is_keyed_by_node_and_epoch() {
    let (e, _d) = engine();
    let (first, second) = (origin(7, 1), origin(7, 2));
    assert!(record_at(&e, first, 100), "a new row is a raise");
    assert!(!record_at(&e, first, 50), "a lower stamp raises nothing");
    assert_eq!(e.state_held().unwrap().get(first), Hlc::new(100, 0), "and does not lower the row");
    assert!(record_at(&e, first, 200));
    assert!(record_at(&e, second, 10), "another epoch of the same node is its own row");
    let held = e.state_held().unwrap();
    assert_eq!((held.get(first), held.get(second)), (Hlc::new(200, 0), Hlc::new(10, 0)));
}

#[test]
fn the_grants_recorder_still_declines_over_what_the_servable_vector_covers() {
    let (e, _d) = engine();
    let o = origin(9, 0);
    let stamp = Stamp::new(Hlc::new(100, 0), o.node, o.epoch);
    {
        let txn = e.begin_write(WriterHolder::Replication).unwrap();
        crate::engine::raise_version(&txn, crate::tables::OPLOG_VERSIONS, &stamp).unwrap();
        txn.commit().unwrap();
    }
    let txn = e.begin_write(WriterHolder::Replication).unwrap();
    assert!(!Engine::record_state_held_in_txn(&txn, &stamp).unwrap(), "covered: no hole");
    let above = Stamp::new(Hlc::new(200, 0), o.node, o.epoch);
    assert!(Engine::record_state_held_in_txn(&txn, &above).unwrap(), "above servable: a hole");
    txn.commit().unwrap();
    assert_eq!(e.state_held().unwrap().get(o), Hlc::new(200, 0));
}

// -- what stands in place of entries that no frame holds (ADR-311) ---------------------------------------------------------

/// `e` takes what `origin` wrote up to `wall_ms` as state: for history, or in place of entries of which the oldest is at
/// `since`.
fn takes(e: &Engine, origin: Origin, wall_ms: u64, since: Option<u64>) -> bool {
    let txn = e.begin_write(WriterHolder::Replication).unwrap();
    if let Some(since) = since {
        txn.applies_in_place_of_entries(Hlc::new(since, 0));
    }
    let hlc = Hlc::new(wall_ms, 0);
    let stamp = Stamp::new(hlc, origin.node, origin.epoch);
    let raised = Engine::record_state_held_at_in_txn(&txn, origin, hlc).unwrap();
    crate::engine::raise_version(&txn, tables::OPLOG_VERSIONS, &stamp).unwrap();
    txn.commit().unwrap();
    raised
}

/// What `e` answers a peer that holds what `origin` wrote up to `wall_ms`.
fn tells(e: &Engine, origin: Origin, wall_ms: u64) -> ServeVerdict {
    let mut held = VersionVector::new();
    held.insert(origin, Hlc::new(wall_ms, 0));
    e.serve_verdict(&held).unwrap()
}

fn in_place(since: u64) -> ServeVerdict {
    ServeVerdict::InPlaceOfEntries { since: Hlc::new(since, 0) }
}

#[test]
fn a_peer_is_told_what_stands_in_place_of_entries_from_history() {
    let (e, _d) = engine();
    let o = origin(7, 1);
    let is = |wants: [(u64, ServeVerdict); 4]| {
        for (holds, verdict) in wants {
            assert_eq!(tells(&e, o, holds), verdict, "a peer that holds up to {holds}");
        }
    };
    let (history, serve) = (ServeVerdict::StateHeld, ServeVerdict::Serve);
    assert!(takes(&e, o, 100, Some(90)));
    is([(0, in_place(90)), (99, in_place(90)), (100, serve), (150, serve)]);
    // A later write of another entry, and one that is older than what is known.
    assert!(takes(&e, o, 200, Some(150)));
    is([(0, in_place(90)), (99, in_place(90)), (199, in_place(90)), (200, serve)]);
    assert!(takes(&e, o, 210, Some(80)));
    is([(0, in_place(80)), (99, in_place(80)), (209, in_place(80)), (210, serve)]);
    assert!(!takes(&e, o, 205, Some(70)), "it holds that already");
    // History below: up to there, and no further.
    assert!(takes(&e, o, 120, None), "the vectors are what they were, and what is told is not");
    is([(0, history), (119, history), (120, in_place(80)), (210, serve)]);
    assert!(!takes(&e, o, 110, None));
    is([(0, history), (119, history), (120, in_place(80)), (210, serve)]);
    // And above: all of it.
    assert!(takes(&e, o, 300, None));
    is([(0, history), (209, history), (299, history), (300, serve)]);
    // What is held as history stays that, whatever comes later.
    assert!(takes(&e, o, 400, Some(350)));
    is([(0, history), (299, history), (300, in_place(350)), (400, serve)]);

    // Of two origins, a peer is told of the one that it lacks, and history first.
    let other = origin(8, 0);
    assert!(takes(&e, other, 500, None));
    is([(300, history), (400, history), (0, history), (500, history)]);
    let mut held = VersionVector::new();
    held.insert(o, Hlc::new(400, 0));
    held.insert(other, Hlc::new(500, 0));
    assert_eq!(e.serve_verdict(&held).unwrap(), serve);
    held.insert(o, Hlc::new(300, 0));
    assert_eq!(e.serve_verdict(&held).unwrap(), in_place(350));
    let third = origin(6, 0);
    assert!(takes(&e, third, 20, Some(10)));
    assert_eq!(e.serve_verdict(&held).unwrap(), in_place(10), "the oldest that it can lack");
}

/// It is history from when retention would have removed the entries, had they come.
#[test]
fn what_stands_in_place_of_entries_is_history_once_retention_would_have_removed_them() {
    let (e, _d) = engine();
    let (old, new) = (origin(7, 1), origin(8, 0));
    let now = crate::physical_now_ms();
    assert!(takes(&e, old, now - 1_000, Some(now - 60_000)));
    assert!(takes(&e, new, now, Some(now - 30_000)));
    let holds_the_other = |other: Origin| {
        let mut held = VersionVector::new();
        held.insert(other, Hlc::new(now, 0));
        e.serve_verdict(&held).unwrap()
    };
    let pass = |at: u64| e.collect_garbage_at(at, RetentionPolicy::new(60, 3_600)).unwrap();
    pass(now);
    assert_eq!(holds_the_other(new), in_place(now - 60_000), "none is older than retention");
    pass(now + 1);
    assert_eq!(holds_the_other(new), ServeVerdict::StateHeld);
    assert_eq!(holds_the_other(old), in_place(now - 30_000), "the other is as it was");
    pass(now + 30_001);
    assert_eq!(holds_the_other(old), ServeVerdict::StateHeld);
}

/// A release that does not know the row raises only the other. What it took is not told apart from then on, and is history.
#[test]
fn what_an_older_release_took_as_state_is_history() {
    let (e, _d) = engine();
    let o = origin(7, 1);
    assert!(takes(&e, o, 100, Some(90)));
    let txn = e.begin_write(WriterHolder::Replication).unwrap();
    {
        let mut meta = txn.open_table(tables::META).unwrap();
        let key = format!("{}{o}", tables::META_STATE_HELD_PREFIX);
        let at = Hlc::new(200, 0);
        meta.insert(key.as_str(), at.to_bytes().as_slice()).unwrap();
        let stamp = Stamp::new(at, o.node, o.epoch);
        drop(meta);
        crate::engine::raise_version(&txn, tables::OPLOG_VERSIONS, &stamp).unwrap();
    }
    txn.commit().unwrap();
    assert_eq!(tells(&e, o, 0), ServeVerdict::StateHeld);
    assert_eq!(tells(&e, o, 150), ServeVerdict::StateHeld);
    assert!(takes(&e, o, 300, Some(250)));
    assert_eq!(tells(&e, o, 150), ServeVerdict::StateHeld, "and stays that");
    assert_eq!(tells(&e, o, 200), in_place(250));
}

/// A rewind removes entries that this member held beside what stands in place of others, so nothing is told apart after it.
#[test]
fn nothing_stands_in_place_of_entries_after_a_rewind() {
    let (e, _d) = engine();
    let o = origin(7, 1);
    assert!(takes(&e, o, 100, Some(90)));
    let txn = e.begin_write(WriterHolder::Repair).unwrap();
    let schema = crate::migrate::SCHEMA_VERSION;
    Engine::lower_vectors_in(&txn, schema, Hlc::new(500, 0), None).unwrap();
    txn.commit().unwrap();
    let mut through = VersionVector::new();
    through.insert(o, Hlc::new(100, 0));
    let txn = e.db().begin_read().unwrap();
    assert!(Engine::state_in_place_in(&txn, &through).unwrap().is_empty());
}

/// The pages of a pull say how what they bring is held, each as the peer said in the contact that brought it.
#[test]
fn a_snapshot_is_held_as_what_the_peer_said_it_is() {
    let (b, _d) = engine();
    let c = b.create_collection("shop", "orders").unwrap();
    for id in 0..1_200i64 {
        b.insert(&c, bson::doc! { "_id": id }).unwrap();
    }
    let since = Hlc::new(5, 0);
    for (said, verdict) in [
        (vec![Some(since)], ServeVerdict::InPlaceOfEntries { since }),
        (vec![None], ServeVerdict::StateHeld),
        // The last page is what raises the vector.
        (vec![Some(since), None], ServeVerdict::StateHeld),
    ] {
        let (a, _d) = engine();
        let mut progress = crate::SnapshotProgress::whole_database();
        let mut pages = 0;
        while !progress.is_complete() {
            let page = b.snapshot_page(progress.after().cloned(), None).unwrap();
            progress.set_in_place_since(said[pages.min(said.len() - 1)]);
            a.apply_snapshot_page(b.node_id(), &mut progress, &page).unwrap();
            pages += 1;
        }
        assert!(pages > 1, "premise: {pages}");
        assert_eq!(a.serve_verdict(&VersionVector::new()).unwrap(), verdict, "{said:?}");
        assert_eq!(a.serve_verdict(&b.version_vector().unwrap()).unwrap(), ServeVerdict::Serve);
    }
}
