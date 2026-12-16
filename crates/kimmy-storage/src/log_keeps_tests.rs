//! A member's log keeps every write its vectors come to cover (ADR-275): what the mark of an entry never applied here
//! does, and who passes such an entry over. Every arrival is a window served from the receiver's own position unless a
//! test says it is built by hand. Claims are written as what should hold; a failure at a "premise:" line says nothing
//! about the product.
//!
//! The world most of these share ([`lost`]): one document, written by two members that have not heard each other. The
//! member under test takes the newer write first, so the older one loses on it.

use std::sync::Arc;
use std::time::Duration;

use bson::doc;
use kimmy_core::merge_state::{
    LossKey, LossKind, LossValue, MStamp, MergeState, Path, Value, WriterId,
};
use kimmy_core::{
    CollectionId, DocId, DocRecord, Hlc, MergePolicy, OpKind, OplogEntry, Stamp, VersionVector,
};
use redb::{ReadableDatabase, ReadableTable, ReadableTableMetadata};

use crate::engine::WriterHolder;
use crate::gc::RetentionPolicy;
use crate::sync::race_hooks::{self, Race};
use crate::{
    ChangeEvent, ChangeStream, CollectionMeta, Engine, PeerWindow, ServeWalk, SyncOutcome,
    WalkPath, WalkScope, WatchOptions, WatchScope, codec, physical_now_ms, tables,
};

const DB: &str = "app";

fn engine() -> (Engine, tempfile::TempDir) {
    let dir = tempfile::tempdir().unwrap();
    (Engine::open(&dir.path().join("kimmy.redb")).unwrap(), dir)
}

fn reopen(engine: Engine, dir: &tempfile::TempDir) -> Engine {
    drop(engine);
    Engine::open(&dir.path().join("kimmy.redb")).unwrap()
}

fn pause() {
    std::thread::sleep(Duration::from_millis(5));
}

fn everything(from: &Engine) -> Vec<OplogEntry> {
    from.entries_for_peer(Hlc::ZERO, 100_000, WalkScope::Background).unwrap().entries
}

/// The newest write of `from`'s own in its log.
fn own_latest(from: &Engine) -> OplogEntry {
    everything(from)
        .into_iter()
        .rfind(|e| e.stamp.node == from.node_id())
        .expect("premise: a write of its own")
}

/// `entries` as one window served contiguously from the receiver's own position.
fn window(to: &Engine, entries: &[OplogEntry]) -> SyncOutcome {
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
    outcome
}

fn orders(e: &Engine) -> CollectionMeta {
    e.get_collection(DB, "orders").unwrap()
}

fn one() -> DocId {
    DocId::Int64(1)
}

fn replace_one(on: &Engine, text: &str) -> OplogEntry {
    on.replace(&orders(on), &one(), doc! { "_id": 1i64, "text": text }, false).unwrap();
    own_latest(on)
}

fn text_of(e: &Engine) -> Option<String> {
    e.get(&orders(e), &one()).unwrap().map(|d| d.get_str("text").unwrap().to_string())
}

/// Whether the log holds the entry stamped `stamp` marked as never applied. Read from the table.
fn marked(e: &Engine, stamp: &Stamp) -> bool {
    let txn = e.db().begin_read().unwrap();
    let table = txn.open_table(tables::OPLOG_UNAPPLIED).unwrap();
    table.get(codec::oplog_key(stamp).as_slice()).unwrap().is_some()
}

fn marks(e: &Engine) -> u64 {
    let txn = e.db().begin_read().unwrap();
    txn.open_table(tables::OPLOG_UNAPPLIED).unwrap().len().unwrap()
}

fn position(e: &Engine, stamp: &Stamp) -> u64 {
    e.arrival_of(stamp).unwrap().expect("premise: the entry has an arrival position")
}

fn is_the_last_arrival(e: &Engine, stamp: &Stamp) -> bool {
    let at = position(e, stamp);
    let txn = e.db().begin_read().unwrap();
    let arrival = txn.open_table(tables::OPLOG_ARRIVAL).unwrap();
    arrival.last().unwrap().is_some_and(|(last, _)| last.value() == at)
}

/// Everything `stream` hands out until nothing more comes.
async fn drain(engine: &Engine, stream: &mut ChangeStream) -> Vec<ChangeEvent> {
    let mut out = Vec::new();
    while let Ok(Some(event)) =
        tokio::time::timeout(Duration::from_millis(500), stream.next(engine)).await
    {
        let ended = matches!(event, ChangeEvent::Invalidate { .. });
        out.push(event);
        if ended {
            break;
        }
    }
    out
}

/// The stamps among `events`; an end of the stream is a failure.
fn stamps(events: &[ChangeEvent]) -> Vec<Stamp> {
    events
        .iter()
        .map(|event| match event {
            ChangeEvent::Change { entry, .. } => entry.stamp,
            other => panic!("the stream ended: {other:?}"),
        })
        .collect()
}

fn from_start(e: &Engine, scope: WatchScope) -> ChangeStream {
    e.watch(scope, WatchOptions { start_at: Some(Hlc::ZERO), ..Default::default() }).unwrap()
}

/// What a stream of `scope` that replays from the start is handed.
async fn replayed(e: &Engine, scope: WatchScope) -> Vec<Stamp> {
    let mut stream = from_start(e, scope);
    stamps(&drain(e, &mut stream).await)
}

/// The member under test (`s`), the writer of the older write (`a`) and what each write was.
struct Lost {
    a: Engine,
    _da: tempfile::TempDir,
    s: Engine,
    ds: tempfile::TempDir,
    /// The older write, not yet delivered to `s`.
    u: OplogEntry,
    /// The newer write, which `s` holds.
    v: OplogEntry,
}

/// Two members and `s` hold document 1; `a` writes it (`u`: a replace, or a delete), then `b` does (`v`); `s` takes `v`.
fn before_the_older_write_arrives(u_is_a_delete: bool) -> Lost {
    let (a, da) = engine();
    a.create_collection(DB, "orders").unwrap();
    a.insert(&orders(&a), doc! { "_id": 1i64, "text": "base" }).unwrap();
    let (b, _db) = engine();
    window(&b, &everything(&a));
    let (s, ds) = engine();
    window(&s, &everything(&a));
    pause();
    let u = if u_is_a_delete {
        assert!(a.delete(&orders(&a), &one()).unwrap(), "premise: the delete");
        own_latest(&a)
    } else {
        replace_one(&a, "u")
    };
    pause();
    let v = replace_one(&b, "v");
    assert!(u.stamp < v.stamp, "premise: u is the older write");
    window(&s, std::slice::from_ref(&v));
    assert_eq!(text_of(&s).as_deref(), Some("v"), "premise: s stores v");
    Lost { a, _da: da, s, ds, u, v }
}

/// [`before_the_older_write_arrives`], and then `s` takes `u`, which loses.
fn lost(u_is_a_delete: bool) -> Lost {
    let world = before_the_older_write_arrives(u_is_a_delete);
    window(&world.s, std::slice::from_ref(&world.u));
    assert_eq!(text_of(&world.s).as_deref(), Some("v"), "premise: u lost");
    world
}

// -- It is logged, and no consumer is handed it ----------------------------------------------------------------------

#[tokio::test]
async fn a_write_that_lost_has_a_position_and_is_handed_to_no_stream() {
    for u_is_a_delete in [false, true] {
        let world = before_the_older_write_arrives(u_is_a_delete);
        let mut live = world.s.watch(WatchScope::Cluster, WatchOptions::default()).unwrap();

        window(&world.s, std::slice::from_ref(&world.u));

        assert!(
            world.s.arrival_of(&world.u.stamp).unwrap().is_some(),
            "CLAIM: u has an arrival position"
        );
        assert!(marked(&world.s, &world.u.stamp), "CLAIM: and is marked as never applied");
        assert_eq!(
            stamps(&drain(&world.s, &mut live).await),
            [],
            "CLAIM: a live stream is handed nothing for u"
        );
        for scope in [WatchScope::Cluster, WatchScope::Collection(orders(&world.s).id)] {
            let handed = replayed(&world.s, scope.clone()).await;
            assert!(handed.contains(&world.v.stamp), "premise: the replay reaches v ({scope:?})");
            assert!(
                !handed.contains(&world.u.stamp),
                "CLAIM: a replay from the start is not handed u ({scope:?})"
            );
        }
        let s = reopen(world.s, &world.ds);
        assert!(
            !replayed(&s, WatchScope::Cluster).await.contains(&world.u.stamp),
            "CLAIM: nor after a restart"
        );
    }
}

/// Hand-built: a row of the arrival index is taken out, so that the next open repairs the index from the oplog.
#[tokio::test]
async fn a_repair_of_the_arrival_index_leaves_a_lost_write_marked() {
    let world = lost(false);
    let at = position(&world.s, &world.v.stamp);
    let txn = world.s.begin_write(WriterHolder::Ddl).unwrap();
    {
        let mut arrival = txn.open_table(tables::OPLOG_ARRIVAL).unwrap();
        arrival.remove(at).unwrap();
    }
    txn.commit().unwrap();

    let s = reopen(world.s, &world.ds);

    let positions = s.read_arrival_from(0, 1_000).unwrap();
    assert!(
        positions.iter().any(|e| e.stamp == world.v.stamp),
        "premise: the repair ran, and gave v its row back"
    );
    let handed = replayed(&s, WatchScope::Cluster).await;
    assert!(handed.contains(&world.v.stamp), "premise: the replay reaches v");
    assert!(!handed.contains(&world.u.stamp), "CLAIM: the repaired store hands nobody u");
}

#[tokio::test]
async fn a_write_answered_as_history_is_handed_to_no_stream() {
    let world = before_the_older_write_arrives(false);
    assert!(world.s.drop_collection(DB, "orders").unwrap(), "premise: s drops the collection");
    world.s.finish_purges_now().unwrap();

    window(&world.s, std::slice::from_ref(&world.u));

    assert!(marked(&world.s, &world.u.stamp), "CLAIM: the history write is logged, marked");
    let handed = replayed(&world.s, WatchScope::Cluster).await;
    assert!(handed.contains(&world.v.stamp), "premise: the replay reaches v");
    assert!(!handed.contains(&world.u.stamp), "CLAIM: and no stream is handed it");
}

/// A stream resumed from another member's token reads from below the position this member stood at when it resumed,
/// and on past it. A lost write lies on each side, and neither is handed.
#[tokio::test]
async fn a_stream_resumed_from_another_members_token_is_handed_no_lost_write() {
    let (a, _da) = engine();
    a.create_collection(DB, "orders").unwrap();
    a.insert(&orders(&a), doc! { "_id": 1i64, "text": "base" }).unwrap();
    let (b, _db) = engine();
    let (r, _dr) = engine();
    let (s, _ds) = engine();
    for to in [&b, &r, &s] {
        window(to, &everything(&a));
    }
    // r's token, taken before any of what follows.
    let mut on_r = from_start(&r, WatchScope::Cluster);
    let token = drain(&r, &mut on_r)
        .await
        .into_iter()
        .filter_map(|event| match event {
            ChangeEvent::Change { token, .. } => Some(token),
            _ => None,
        })
        .next_back()
        .expect("premise: r's token");
    pause();
    let first = replace_one(&a, "first");
    let second = replace_one(&a, "second");
    pause();
    let v = replace_one(&b, "v");
    window(&s, std::slice::from_ref(&v));
    window(&s, std::slice::from_ref(&first));
    let mut resumed = s
        .watch(
            WatchScope::Cluster,
            WatchOptions { resume_after: Some(token), ..Default::default() },
        )
        .unwrap();

    window(&s, std::slice::from_ref(&second));

    assert!(marked(&s, &first.stamp) && marked(&s, &second.stamp), "premise: both lost");
    let handed = stamps(&drain(&s, &mut resumed).await);
    assert!(handed.contains(&v.stamp), "premise: the resumed stream reaches v");
    assert!(!handed.contains(&first.stamp), "CLAIM: not the one below where the member stood");
    assert!(!handed.contains(&second.stamp), "CLAIM: nor the one past it");
}

/// The window webhook delivery reads: it passes a marked entry over, and its end still passes it.
#[test]
fn the_delivery_window_passes_a_lost_write_over_and_ends_past_it() {
    let world = lost(false);
    assert!(is_the_last_arrival(&world.s, &world.u.stamp), "premise: u came last");
    let window = world.s.entries_for_delivery(Hlc::ZERO, 1_000, WalkScope::Background).unwrap();

    let sent: Vec<Stamp> = window.entries.iter().map(|e| e.stamp).collect();
    assert!(sent.contains(&world.v.stamp), "premise: v is delivered");
    assert!(!sent.contains(&world.u.stamp), "CLAIM: u is not");
    assert!(window.exhausted, "CLAIM: the window reached the end of the log");
    assert!(
        world
            .s
            .entries_for_peer(Hlc::ZERO, 1_000, WalkScope::Background)
            .unwrap()
            .entries
            .iter()
            .any(|e| e.stamp == world.u.stamp),
        "CLAIM: a peer's window carries it"
    );
}

#[test]
fn a_served_window_carries_a_lost_write_by_the_key_walk_and_the_index_needs_no_repair() {
    let world = lost(false);
    let s = &world.s;
    let count =
        |path: WalkPath| s.serve_counters().snapshot().paths[ServeWalk::Serve.slot()][path.slot()];
    let before = [
        WalkPath::Keys,
        WalkPath::FallbackLength,
        WalkPath::FallbackMissingBody,
        WalkPath::FallbackError,
    ]
    .map(count);

    let served = s
        .serve_entries_to_peer(Hlc::ZERO, 1_000, Some(&VersionVector::default()), &[], None)
        .unwrap();

    let after = [
        WalkPath::Keys,
        WalkPath::FallbackLength,
        WalkPath::FallbackMissingBody,
        WalkPath::FallbackError,
    ]
    .map(count);
    assert!(served.entries.iter().any(|e| e.stamp == world.u.stamp), "CLAIM: the window carries u");
    assert_eq!(
        [after[0] - before[0], after[1] - before[1], after[2] - before[2], after[3] - before[3]],
        [1, 0, 0, 0],
        "CLAIM: read by the key walk, with no fallback"
    );
    let txn = s.db().begin_read().unwrap();
    let rows = txn.open_table(tables::OPLOG).unwrap().len().unwrap();
    assert_eq!(
        (
            txn.open_table(tables::OPLOG_ARRIVAL).unwrap().len().unwrap(),
            txn.open_table(tables::OPLOG_ARRIVAL_SEQ).unwrap().len().unwrap()
        ),
        (rows, rows),
        "CLAIM: one row of each arrival table for each entry, so an open has nothing to repair"
    );
}

// -- A marked entry that is applied --------------------------------------------------------------------------------

/// Hand-built: the stored record of document 1 is removed, so that what lost to it no longer does. (No product route
/// to this is traced; a collected tombstone or a rewind would be its kin.)
fn forget_the_record(s: &Engine) {
    let key = crate::docs::doc_key(&one()).unwrap();
    let coll = orders(s);
    let txn = s.begin_write(WriterHolder::Ddl).unwrap();
    {
        let mut docs = txn.open_table(tables::DOCS).unwrap();
        crate::live_count::remove_record(
            &txn,
            &mut docs,
            coll.id.0,
            &key,
            crate::vector_removal::Case::NoRecord(crate::vector_removal::Why::TestOnly),
        )
        .unwrap();
    }
    txn.commit().unwrap();
}

/// A reader that read past where `u` lay is handed `u` once it is applied; so is a reader still behind it, once, and
/// that one is not ended. `u_came_last` says whether `u` holds the last arrival row when it is applied.
async fn an_applied_entry_that_was_marked_moves(u_came_last: bool) {
    let world = lost(false);
    if !u_came_last {
        world.a.insert(&orders(&world.a), doc! { "_id": 2i64 }).unwrap();
        window(&world.s, std::slice::from_ref(&own_latest(&world.a)));
    }
    let s = &world.s;
    assert_eq!(is_the_last_arrival(s, &world.u.stamp), u_came_last, "premise: where u lies");
    let old = position(s, &world.u.stamp);
    let mut past = from_start(s, WatchScope::Cluster);
    let read = stamps(&drain(s, &mut past).await);
    assert!(
        read.contains(&world.v.stamp) && !read.contains(&world.u.stamp),
        "premise: this reader is past u"
    );
    let mut behind = from_start(s, WatchScope::Cluster);
    forget_the_record(s);

    window(s, std::slice::from_ref(&world.u));

    assert_eq!(text_of(s).as_deref(), Some("u"), "premise: delivered again, u wins");
    assert!(!marked(s, &world.u.stamp), "CLAIM: it is not marked any more");
    assert!(position(s, &world.u.stamp) > old, "CLAIM: it takes a new arrival position at the end");
    assert!(is_the_last_arrival(s, &world.u.stamp), "CLAIM: the end of the index");
    assert_eq!(
        stamps(&drain(s, &mut past).await),
        [world.u.stamp],
        "CLAIM: the reader past it is handed it"
    );
    let seen = stamps(&drain(s, &mut behind).await);
    assert!(seen.contains(&world.v.stamp), "premise: the reader behind reads on");
    assert_eq!(
        seen.iter().filter(|stamp| **stamp == world.u.stamp).count(),
        1,
        "CLAIM: the reader behind is handed it once, and is not ended"
    );
}

#[tokio::test]
async fn a_marked_entry_that_is_applied_takes_a_new_position() {
    an_applied_entry_that_was_marked_moves(false).await;
}

#[tokio::test]
async fn a_marked_entry_that_held_the_last_position_does_not_get_it_back() {
    an_applied_entry_that_was_marked_moves(true).await;
}

/// Fault 18 (plan row RA-7), a marked entry's leg: `u`, marked, holds the last arrival row; retention removes it and
/// keeps `v`; the member writes. A marked entry's position was given like any other (the record of part (2) leaves
/// marked entries out; the high-water does not).
#[test]
fn after_a_marked_entry_at_the_end_is_removed_a_write_takes_a_position_never_given() {
    let world = lost(false);
    let s = &world.s;
    assert!(
        marked(s, &world.u.stamp) && is_the_last_arrival(s, &world.u.stamp),
        "premise: u, marked, holds the last arrival row"
    );
    let highest = position(s, &world.u.stamp);
    assert!(world.u.stamp.hlc.wall_ms < world.v.stamp.hlc.wall_ms, "premise: u is older by its ms");
    s.collect_garbage_at(world.v.stamp.hlc.wall_ms + 1_000, RetentionPolicy::new(1, u64::MAX))
        .unwrap();
    assert!(!s.has_oplog_entry(&world.u.stamp).unwrap(), "premise: retention removed u");
    assert!(s.has_oplog_entry(&world.v.stamp).unwrap(), "premise: and kept v");

    s.insert(&orders(s), doc! { "_id": 3i64 }).unwrap();

    let next = own_latest(s);
    assert!(
        position(s, &next.stamp) > highest,
        "CLAIM: the write's position is above every one ever given ({highest})"
    );
}

/// Fault 18 (plan row RA-7, the move's leg): KL-6 (b)'s world. `u`, held marked at the last position, is applied and
/// moves to a new last position; retention then removes it and keeps `v`; the member restarts and writes. The position
/// the write takes is above every one ever given, `u`'s new one included. Read from the index's tables.
#[test]
fn after_a_moved_entry_is_removed_a_restarted_member_gives_no_position_again() {
    let world = lost(false);
    let s = &world.s;
    assert!(is_the_last_arrival(s, &world.u.stamp), "premise: u holds the last arrival row");
    forget_the_record(s);
    window(s, std::slice::from_ref(&world.u));
    assert!(
        !marked(s, &world.u.stamp) && is_the_last_arrival(s, &world.u.stamp),
        "premise: u is applied and moved to the end"
    );
    let highest = position(s, &world.u.stamp);
    assert!(world.u.stamp.hlc.wall_ms < world.v.stamp.hlc.wall_ms, "premise: u is older by its ms");
    s.collect_garbage_at(world.v.stamp.hlc.wall_ms + 1_000, RetentionPolicy::new(1, u64::MAX))
        .unwrap();
    assert!(!s.has_oplog_entry(&world.u.stamp).unwrap(), "premise: retention removed u");
    assert!(s.has_oplog_entry(&world.v.stamp).unwrap(), "premise: and kept v");
    let s = reopen(world.s, &world.ds);

    s.insert(&orders(&s), doc! { "_id": 3i64 }).unwrap();

    let next = own_latest(&s);
    assert!(is_the_last_arrival(&s, &next.stamp), "premise: the write holds the last arrival row");
    assert!(
        position(&s, &next.stamp) > highest,
        "CLAIM: the write's position is above every one ever given ({highest})"
    );
}

/// Fault 18, part 2: a retention pass whose removals at or ahead of a reader are of marked entries alone tells
/// no reader, as no reader was ever handed a marked entry. A cluster stream (the embedding worker reads one) open at the
/// tail before `u` arrived is not ended, and a resume from a token it gave before the pass is accepted: the worker has
/// nothing to rescan. Kills "the record includes marked entries".
#[tokio::test]
async fn a_removal_of_marked_entries_alone_ends_and_refuses_no_reader() {
    let world = before_the_older_write_arrives(false);
    let s = &world.s;
    let mut live = s.watch(WatchScope::Cluster, WatchOptions::default()).unwrap();
    pause();
    s.insert(&orders(s), doc! { "_id": 2i64 }).unwrap();
    let token = match drain(s, &mut live).await.last() {
        Some(ChangeEvent::Change { token, .. }) => token.clone(),
        other => panic!("premise: the live stream is handed 2: {other:?}"),
    };
    window(s, std::slice::from_ref(&world.u));
    assert!(
        marked(s, &world.u.stamp) && is_the_last_arrival(s, &world.u.stamp),
        "premise: u, marked, holds the last arrival row"
    );
    assert!(world.u.stamp.hlc.wall_ms < world.v.stamp.hlc.wall_ms, "premise: u is older by its ms");
    s.collect_garbage_at(world.v.stamp.hlc.wall_ms + 1_000, RetentionPolicy::new(1, u64::MAX))
        .unwrap();
    assert!(
        !s.has_oplog_entry(&world.u.stamp).unwrap() && s.has_oplog_entry(&world.v.stamp).unwrap(),
        "premise: retention removed u, and kept v"
    );
    pause();
    s.insert(&orders(s), doc! { "_id": 3i64 }).unwrap();
    let three = own_latest(s);

    let after = drain(s, &mut live).await;
    assert!(
        after.iter().all(|event| !matches!(event, ChangeEvent::Invalidate { .. })),
        "CLAIM: the live stream is not ended: {after:?}"
    );
    assert_eq!(stamps(&after), [three.stamp], "CLAIM: and is handed 3");
    let mut resumed = s
        .watch(
            WatchScope::Cluster,
            WatchOptions { resume_after: Some(token), start_at: None, ..Default::default() },
        )
        .expect("CLAIM: a resume from the token it gave before the pass is accepted");
    let again = drain(s, &mut resumed).await;
    assert!(
        again.iter().all(|event| !matches!(event, ChangeEvent::Invalidate { .. })),
        "CLAIM: the resumed stream is not ended: {again:?}"
    );
    assert_eq!(stamps(&again), [three.stamp], "CLAIM: and is handed 3");
}

/// Hand-built: a delete held marked, and then a tombstone standing at its stamp with no event of it, as a snapshot
/// page's bare tombstone stands. The delete delivered again is the one the log is owed.
#[tokio::test]
async fn a_marked_delete_whose_tombstone_stands_is_unmarked_and_handed() {
    let world = lost(true);
    let s = &world.s;
    assert!(marked(s, &world.u.stamp), "premise: the delete is held marked");
    let old = position(s, &world.u.stamp);
    let coll = orders(s);
    let key = crate::docs::doc_key(&one()).unwrap();
    let txn = s.begin_write(WriterHolder::Ddl).unwrap();
    {
        let mut docs = txn.open_table(tables::DOCS).unwrap();
        crate::live_count::put_record(
            &txn,
            &mut docs,
            coll.id.0,
            &key,
            &codec::encode_doc_record(&DocRecord::tombstone(world.u.stamp)),
        )
        .unwrap();
    }
    txn.commit().unwrap();
    let mut past = from_start(s, WatchScope::Cluster);
    drain(s, &mut past).await;

    window(s, std::slice::from_ref(&world.u));

    assert!(!marked(s, &world.u.stamp), "CLAIM: it is unmarked");
    assert!(position(s, &world.u.stamp) > old, "CLAIM: and moved");
    assert_eq!(
        stamps(&drain(s, &mut past).await),
        [world.u.stamp],
        "CLAIM: and the stream is handed the delete"
    );
}

/// Hand-built record removal; the page itself is the product's apply of a snapshot document.
#[tokio::test]
async fn a_page_that_applies_a_marked_entry_moves_it_and_holds_it_no_further() {
    let world = lost(false);
    let s = &world.s;
    let old = position(s, &world.u.stamp);
    let mut past = from_start(s, WatchScope::Cluster);
    drain(s, &mut past).await;
    forget_the_record(s);

    s.apply_held_for_test(&orders(s), &world.u).unwrap();

    assert_eq!(text_of(s).as_deref(), Some("u"), "premise: the page's state is applied");
    assert!(!marked(s, &world.u.stamp), "CLAIM: it is unmarked");
    assert!(position(s, &world.u.stamp) > old, "CLAIM: and moved");
    assert_eq!(
        s.held_len().unwrap(),
        0,
        "CLAIM: and not held as state: the vectors cover it already"
    );
    assert_eq!(
        stamps(&drain(s, &mut past).await),
        [world.u.stamp],
        "CLAIM: and a stream is handed it"
    );
}

#[tokio::test]
async fn an_entry_applied_and_then_superseded_is_never_marked() {
    let world = before_the_older_write_arrives(false);
    // `a` applied u itself; v supersedes it there, and u is then delivered to it again.
    window(&world.a, std::slice::from_ref(&world.v));
    assert_eq!(text_of(&world.a).as_deref(), Some("v"), "premise: v superseded u");

    window(&world.a, std::slice::from_ref(&world.u));

    assert!(!marked(&world.a, &world.u.stamp), "CLAIM: it stays unmarked");
    assert!(
        replayed(&world.a, WatchScope::Cluster).await.contains(&world.u.stamp),
        "CLAIM: and a replay from the start still hands it"
    );
}

/// Hand-built: a mark standing on a key the log does not hold.
#[tokio::test]
async fn a_fresh_append_clears_a_mark_left_on_its_key() {
    let world = lost(false);
    let s = &world.s;
    world.a.insert(&orders(&world.a), doc! { "_id": 2i64 }).unwrap();
    let w = own_latest(&world.a);
    let txn = s.begin_write(WriterHolder::Ddl).unwrap();
    {
        let mut unapplied = txn.open_table(tables::OPLOG_UNAPPLIED).unwrap();
        unapplied.insert(codec::oplog_key(&w.stamp).as_slice(), ()).unwrap();
    }
    txn.commit().unwrap();

    let outcome = window(s, std::slice::from_ref(&w));

    assert_eq!(outcome.applied, 1, "premise: it is appended and applied");
    assert!(replayed(s, WatchScope::Cluster).await.contains(&w.stamp), "CLAIM: it is handed");
}

// -- A staging write ------------------------------------------------------------------------------------------------

#[tokio::test]
async fn a_staging_write_superseded_on_arrival_is_marked() {
    const STAGE: &str = "orders.__stg.a1";
    let (a, _da) = engine();
    a.create_stage(DB, STAGE, MergePolicy::Document, Hlc::new(physical_now_ms() + 60_000, 0))
        .unwrap();
    let creation = everything(&a);
    let coll = a.get_collection(DB, STAGE).unwrap();
    pause();
    a.insert(&coll, doc! { "_id": 1i64 }).unwrap();
    let insert = own_latest(&a);
    pause();
    a.replace(&coll, &one(), doc! { "_id": 1i64, "v": 1 }, false).unwrap();
    let e1 = own_latest(&a);
    pause();
    a.replace(&coll, &one(), doc! { "_id": 1i64, "v": 2 }, false).unwrap();
    let e2 = own_latest(&a);
    let (b, _db) = engine();
    b.apply_batch(&creation).unwrap();
    window(&b, std::slice::from_ref(&insert));
    window(&b, std::slice::from_ref(&e2));

    window(&b, std::slice::from_ref(&e1));

    assert!(marked(&b, &e1.stamp), "CLAIM: the superseded staged row is logged, marked");
    // The stage's own stream: a database or cluster stream is handed no row of a stage that serves no name.
    let handed = replayed(&b, WatchScope::Collection(coll.id)).await;
    assert!(handed.contains(&e2.stamp), "premise: the replay reaches the newer row");
    assert!(!handed.contains(&e1.stamp), "CLAIM: and no stream or worker is handed it");
}

// -- What a kept history write does onward (a guard) -----------------------------------------------------------------

#[test]
fn a_kept_write_of_a_dropped_life_brings_nothing_back_where_the_drop_is_held() {
    let (a, _da) = engine();
    a.create_collection(DB, "orders").unwrap();
    let creation = everything(&a);
    let (q, _dq) = engine();
    window(&q, &creation);
    pause();
    a.insert(&orders(&a), doc! { "_id": 7i64 }).unwrap();
    let w = own_latest(&a);
    pause();
    assert!(q.drop_collection(DB, "orders").unwrap(), "premise: the drop");
    let drop = everything(&q)
        .into_iter()
        .find(|e| e.kind == OpKind::DropCollection)
        .expect("premise: its entry");
    let id = w.collection;
    let (x, _dx) = engine();
    window(&x, &creation);
    window(&x, std::slice::from_ref(&drop));
    x.finish_purges_now().unwrap();
    window(&x, std::slice::from_ref(&w));
    assert!(marked(&x, &w.stamp), "premise: x answers it as history and keeps it");
    let kept =
        everything(&x).into_iter().find(|e| e.stamp == w.stamp).expect("premise: x serves it");

    // A member that holds the drop.
    let (p, _dp) = engine();
    window(&p, &creation);
    window(&p, std::slice::from_ref(&drop));
    p.finish_purges_now().unwrap();
    window(&p, std::slice::from_ref(&kept));
    assert!(p.get_collection(DB, "orders").is_err(), "CLAIM: no collection comes back");
    assert_eq!(p.rows_under(id).unwrap(), 0, "CLAIM: nor a document of the dropped life");
    assert!(marked(&p, &w.stamp), "CLAIM: the write is kept, marked");

    // And one that has not heard it applies the write, and the drop takes it when it comes.
    let (r, _dr) = engine();
    window(&r, &creation);
    window(&r, std::slice::from_ref(&kept));
    assert!(
        r.get(&orders(&r), &DocId::Int64(7)).unwrap().is_some(),
        "premise: it is applied there"
    );
    window(&r, std::slice::from_ref(&drop));
    r.finish_purges_now().unwrap();
    assert!(r.get_collection(DB, "orders").is_err(), "CLAIM: the drop buries it");
    assert_eq!(r.rows_under(id).unwrap(), 0, "CLAIM: and its document goes");
}

// -- A long run of them ---------------------------------------------------------------------------------------------

/// More marked entries in a row than a stream's batch holds. The stream resumes from just ahead of them, so that no
/// wake-up is waiting for it, and nothing is written after it opens.
#[tokio::test]
async fn a_run_of_lost_writes_longer_than_a_batch_does_not_hold_a_stream() {
    const RUN: usize = 1_100;
    let (a, _da) = engine();
    a.create_collection(DB, "orders").unwrap();
    a.insert(&orders(&a), doc! { "_id": 1i64, "text": "base" }).unwrap();
    let (b, _db) = engine();
    window(&b, &everything(&a));
    let (s, _ds) = engine();
    window(&s, &everything(&a));
    pause();
    let older: Vec<OplogEntry> = (0..RUN).map(|n| replace_one(&a, &format!("older {n}"))).collect();
    pause();
    let v = replace_one(&b, "v");
    window(&s, std::slice::from_ref(&v));
    let mut first = from_start(&s, WatchScope::Cluster);
    let token = drain(&s, &mut first)
        .await
        .into_iter()
        .find_map(|event| match event {
            ChangeEvent::Change { entry, token, .. } if entry.stamp == v.stamp => Some(token),
            _ => None,
        })
        .expect("premise: v's token");
    pause();
    a.insert(&orders(&a), doc! { "_id": 2i64 }).unwrap();
    let after = own_latest(&a);
    let mut run = older.clone();
    run.push(after.clone());
    window(&s, &run);
    assert!(
        marked(&s, &older[0].stamp) && marked(&s, &older[RUN - 1].stamp),
        "premise: the run is marked"
    );
    assert_eq!(marks(&s), RUN as u64, "premise: and nothing else");

    let mut resumed = s
        .watch(
            WatchScope::Cluster,
            WatchOptions { resume_after: Some(token), ..Default::default() },
        )
        .unwrap();

    assert_eq!(
        stamps(&drain(&s, &mut resumed).await),
        [after.stamp],
        "CLAIM: it is handed the applied write behind the run, with no further write"
    );
}

// -- The other keepers of the log -----------------------------------------------------------------------------------

#[tokio::test]
async fn a_restored_member_keeps_its_marks() {
    let world = lost(false);
    let mut backup = Vec::new();
    world.s.backup_to(&mut backup, WalkScope::Request).unwrap();
    let dest = tempfile::tempdir().unwrap();
    let path = dest.path().join("kimmy.redb");

    crate::backup::restore(&path, &mut backup.as_slice()).unwrap();
    let m = Engine::open(&path).unwrap();

    assert!(marked(&m, &world.u.stamp), "CLAIM: the mark is restored");
    let handed = replayed(&m, WatchScope::Cluster).await;
    assert!(handed.contains(&world.v.stamp), "premise: the replay reaches v");
    assert!(!handed.contains(&world.u.stamp), "CLAIM: a replay hands nothing for it");
    assert!(
        everything(&m).iter().any(|e| e.stamp == world.u.stamp),
        "CLAIM: and a served window carries it"
    );
}

#[test]
fn retention_removes_a_mark_with_its_entry() {
    let world = lost(false);
    world.a.insert(&orders(&world.a), doc! { "_id": 2i64 }).unwrap();
    window(&world.s, std::slice::from_ref(&own_latest(&world.a)));
    assert_eq!(marks(&world.s), 1, "premise: one mark, on u");

    world
        .s
        .collect_garbage_at(physical_now_ms() + 1_000, RetentionPolicy::new(0, u64::MAX))
        .unwrap();

    assert!(!world.s.has_oplog_entry(&world.u.stamp).unwrap(), "premise: retention took u");
    assert_eq!(marks(&world.s), 0, "CLAIM: no mark is left without its entry");
}

/// `s` took the newest write, `v`, first: `u`, at the target, and `later`, above it, both lost on it. `r` took `u` before
/// `v`. A rewind to `u` takes `v` back on both, and each puts back `u`: what the cluster held at the target. `s` goes on
/// covering `u`, so no peer would send it again. The lost entry above the target undid nothing, and is only removed.
#[test]
fn a_rewind_puts_back_a_marked_entry_at_its_target_and_counts_none_above_it() {
    let (a, _da) = engine();
    a.create_collection(DB, "orders").unwrap();
    a.insert(&orders(&a), doc! { "_id": 1i64, "text": "v0" }).unwrap();
    let (b, _db) = engine();
    let (c, _dc) = engine();
    let (s, _ds) = engine();
    let (r, _dr) = engine();
    for to in [&b, &c, &s, &r] {
        window(to, &everything(&a));
    }
    pause();
    let u = replace_one(&a, "u");
    pause();
    let later = replace_one(&c, "later");
    pause();
    let v = replace_one(&b, "v");
    window(&s, std::slice::from_ref(&v));
    window(&s, std::slice::from_ref(&u));
    window(&s, std::slice::from_ref(&later));
    window(&r, std::slice::from_ref(&u));
    window(&r, std::slice::from_ref(&v));
    assert!(marked(&s, &u.stamp) && marked(&s, &later.stamp), "premise: both lost on s");
    assert!(!marked(&r, &u.stamp), "premise: r applied u");
    assert!(u.stamp.hlc < later.stamp.hlc && later.stamp.hlc < v.stamp.hlc, "premise: the order");

    let outcome = s.rewind_to(u.stamp.hlc).unwrap();
    r.rewind_to(u.stamp.hlc).unwrap();

    assert_eq!(
        text_of(&r).as_deref(),
        Some("u"),
        "premise: where u was applied, the rewind puts it back"
    );
    assert_eq!(text_of(&s).as_deref(), Some("u"), "CLAIM: and where it had lost, the same");
    assert!(
        s.version_vector().unwrap().get(u.stamp.origin()) >= u.stamp.hlc,
        "CLAIM: s covers the entry it put back"
    );
    assert_eq!(outcome.oplog_discarded, 1, "CLAIM: v alone is reported discarded: {outcome:?}");
    assert!(
        !s.has_oplog_entry(&later.stamp).unwrap(),
        "CLAIM: the marked entry above the target is removed"
    );
    assert!(
        s.has_oplog_entry(&u.stamp).unwrap() && !marked(&s, &u.stamp),
        "CLAIM: the one put back is not marked"
    );
    assert_eq!(marks(&s), 0, "CLAIM: and no mark is left");
}

/// A relayed loss record for document 1 of `orders`, by `from`, stamped `wall + 1` (the loser's stamp is `wall`).
fn loss_entry(from: &Engine, wall: u64) -> OplogEntry {
    let key = LossKey::field(
        LossKind::Clash,
        Path::flat("x").unwrap(),
        MStamp {
            hlc: Hlc::new(wall, 0),
            writer: WriterId { node: from.node_id(), epoch: from.epoch() },
        },
    );
    OplogEntry {
        stamp: Stamp::new(Hlc::new(wall + 1, 0), from.node_id(), from.epoch()),
        kind: OpKind::LossRecord,
        collection: CollectionId::derive(DB, "orders"),
        doc_id: Some(one()),
        body: Some(MergeState::encode_loss_record(&key, &LossValue::Value(Value::Int64(7)))),
        meta: None,
    }
}

/// Whether any record is parked for document 1 of `orders`.
fn parked(e: &Engine) -> bool {
    let key = crate::docs::doc_key(&one()).unwrap();
    let txn = e.begin_write(WriterHolder::Ddl).unwrap();
    let any = crate::loss_pending::any(&txn, CollectionId::derive(DB, "orders").0, &key).unwrap();
    txn.abort().unwrap();
    any
}

fn loss_pending_is_built(e: &Engine) -> bool {
    let txn = e.db().begin_read().unwrap();
    let meta = txn.open_table(tables::META).unwrap();
    meta.get(tables::META_LOSS_PENDING_BUILT).unwrap().is_some()
}

/// Hand-built last step: the marker that the pending records were rebuilt is removed, as a restore leaves it out.
#[test]
fn the_pending_records_are_not_rebuilt_from_a_record_judged_history() {
    let (a, _da) = engine();
    a.create_collection_with_policy(DB, "orders", MergePolicy::Field, None).unwrap();
    let (m, dm) = engine();
    window(&m, &everything(&a));
    let loss = loss_entry(&a, physical_now_ms());
    pause();
    assert!(m.drop_collection(DB, "orders").unwrap(), "premise: the drop");
    m.finish_purges_now().unwrap();
    pause();
    m.create_collection_with_policy(DB, "orders", MergePolicy::Field, None).unwrap();
    window(&m, std::slice::from_ref(&loss));
    assert!(marked(&m, &loss.stamp), "premise: judged history, and logged marked");
    assert!(!parked(&m), "premise: nothing pending for it");
    let txn = m.begin_write(WriterHolder::Ddl).unwrap();
    {
        let mut meta = txn.open_table(tables::META).unwrap();
        meta.remove(tables::META_LOSS_PENDING_BUILT).unwrap();
    }
    txn.commit().unwrap();

    let m = reopen(m, &dm);

    assert!(loss_pending_is_built(&m), "premise: the rebuild ran");
    assert!(!parked(&m), "CLAIM: nothing is pending for a record this member judged history");
}

/// Hand-built: no product route is traced that hands a loss record to a standing collection that is not `field` (here a
/// member made the name itself, as a `document` collection). It is ignored, and covered, so it is kept.
#[test]
fn a_loss_record_a_document_collection_ignores_is_kept_marked() {
    let (a, _da) = engine();
    let (m, _dm) = engine();
    m.create_collection(DB, "orders").unwrap();
    pause();
    let loss = loss_entry(&a, physical_now_ms());

    let outcome = window(&m, std::slice::from_ref(&loss));

    assert_eq!(outcome.superseded, 1, "premise: taken, and not applied: {outcome:?}");
    assert!(marked(&m, &loss.stamp), "CLAIM: it is logged, marked");
}

// -- A held mark, and the batch's memo -------------------------------------------------------------------------------

/// An entry held as state arrives in a window after this member dropped its collection: it is history, and it has
/// arrived, so its held mark is released and the vectors cover it.
#[test]
fn a_held_entry_that_arrives_as_history_is_released() {
    let (a, _da) = engine();
    a.create_collection(DB, "orders").unwrap();
    let creation = everything(&a);
    pause();
    a.insert(&orders(&a), doc! { "_id": 1i64 }).unwrap();
    let inserted = own_latest(&a);
    let (m, _dm) = engine();
    window(&m, &creation);
    m.apply_held_for_test(&orders(&m), &inserted).unwrap();
    assert_eq!(m.held_len().unwrap(), 1, "premise: held as state");
    let covered =
        |m: &Engine| m.version_vector().unwrap().get(inserted.stamp.origin()) >= inserted.stamp.hlc;
    assert!(!covered(&m), "premise: and above the vector");
    pause();
    assert!(m.drop_collection(DB, "orders").unwrap(), "premise: the drop");
    m.finish_purges_now().unwrap();
    assert_eq!(m.held_len().unwrap(), 1, "premise: still held");

    let outcome = window(&m, std::slice::from_ref(&inserted));

    assert_eq!(outcome.superseded, 1, "premise: answered as history: {outcome:?}");
    assert_eq!((m.held_len().unwrap(), covered(&m)), (0, true), "CLAIM: the held mark is released");
}

/// A member on which a window's first entry is history it already holds, so that it is judged before the writer, which
/// it does not take, and is left in the batch's memo with `other` standing. `other` is in its second life there.
struct TwoLives {
    a: Engine,
    m: Engine,
    z: Engine,
    of_the_first_life: OplogEntry,
    _dirs: [tempfile::TempDir; 3],
}

/// `a` makes `orders` under `policy` with document 1, and `other`, which it drops and makes again; `m` takes all of it,
/// and `z` what came before the second life.
fn a_member_with_the_second_life_of_other(policy: MergePolicy) -> TwoLives {
    let (a, da) = engine();
    a.create_collection_with_policy(DB, "orders", policy, None).unwrap();
    a.insert(&orders(&a), doc! { "_id": 1i64 }).unwrap();
    a.create_collection(DB, "other").unwrap();
    let other = a.get_collection(DB, "other").unwrap();
    a.insert(&other, doc! { "_id": 1i64 }).unwrap();
    let of_the_first_life = own_latest(&a);
    pause();
    assert!(a.drop_collection(DB, "other").unwrap(), "premise: the first life ends");
    a.finish_purges_now().unwrap();
    let first_part = everything(&a);
    pause();
    a.create_collection(DB, "other").unwrap();
    let second_creation: Vec<OplogEntry> = everything(&a)
        .into_iter()
        .filter(|e| !first_part.iter().any(|f| f.stamp == e.stamp))
        .collect();
    let (m, dm) = engine();
    window(&m, &first_part);
    m.finish_purges_now().unwrap();
    window(&m, &second_creation);
    assert!(m.get_collection(DB, "other").is_ok(), "premise: the second life stands on m");
    let (z, dz) = engine();
    window(&z, &first_part);
    z.finish_purges_now().unwrap();
    TwoLives { a, m, z, of_the_first_life, _dirs: [da, dm, dz] }
}

/// `z` drops `orders`, and `m` hears it. Returns the drop's entry.
fn orders_is_dropped(world: &TwoLives) -> OplogEntry {
    pause();
    assert!(world.z.drop_collection(DB, "orders").unwrap(), "premise: orders dropped");
    let dropped = everything(&world.z)
        .into_iter()
        .find(|e| {
            e.kind == OpKind::DropCollection && e.collection == CollectionId::derive(DB, "orders")
        })
        .expect("premise: its entry");
    window(&world.m, std::slice::from_ref(&dropped));
    world.m.finish_purges_now().unwrap();
    dropped
}

/// Deliver `[the held history, second, a write of other]` to `m`, dropping `other` at `race`, between `second`'s
/// judgement and the writer it takes. Returns `m`, what the batch did, and the write.
fn a_window_in_which_other_is_dropped_at(
    race: Race,
    world: TwoLives,
    second: OplogEntry,
) -> (Arc<Engine>, SyncOutcome, OplogEntry, [tempfile::TempDir; 3]) {
    let TwoLives { a, m, z: _z, of_the_first_life, _dirs } = world;
    pause();
    let other = a.get_collection(DB, "other").unwrap();
    a.insert(&other, doc! { "_id": 2i64 }).unwrap();
    let write = own_latest(&a);
    assert!(
        of_the_first_life.stamp < second.stamp && second.stamp < write.stamp,
        "premise: the window's order"
    );
    pause();
    let m = Arc::new(m);
    let competitor = Arc::clone(&m);
    race_hooks::at(race, move || {
        assert!(competitor.drop_collection(DB, "other").unwrap());
    });

    let outcome = window(&m, &[of_the_first_life, second, write.clone()]);

    assert!(
        m.get_collection(DB, "other").is_err(),
        "premise: other was dropped ahead of the writer"
    );
    (m, outcome, write, _dirs)
}

#[test]
fn what_follows_a_parked_loss_record_is_judged_under_the_writer() {
    let world = a_member_with_the_second_life_of_other(MergePolicy::Field);
    let dropped = orders_is_dropped(&world);
    let loss = loss_entry(&world.a, dropped.stamp.hlc.wall_ms + 1);

    let (m, outcome, write, _dirs) =
        a_window_in_which_other_is_dropped_at(Race::ParkRun, world, loss);

    assert!(parked(&m), "premise: the record was parked");
    assert_eq!(
        outcome.applied, 0,
        "CLAIM: the write is not applied into the dropped collection: {outcome:?}"
    );
    assert!(marked(&m, &write.stamp), "CLAIM: it is history, judged under the writer, and kept");
}

#[test]
fn what_follows_a_kept_history_write_is_judged_under_the_writer() {
    let world = a_member_with_the_second_life_of_other(MergePolicy::Document);
    pause();
    world.a.insert(&orders(&world.a), doc! { "_id": 5i64 }).unwrap();
    let late = own_latest(&world.a);
    let dropped = orders_is_dropped(&world);
    assert!(late.stamp.hlc < dropped.stamp.hlc, "premise: written before the drop");

    let (m, outcome, write, _dirs) =
        a_window_in_which_other_is_dropped_at(Race::HistoryRun, world, late.clone());

    assert!(marked(&m, &late.stamp), "premise: the history write was kept, and took the writer");
    assert_eq!(
        outcome.applied, 0,
        "CLAIM: the write is not applied into the dropped collection: {outcome:?}"
    );
    assert!(marked(&m, &write.stamp), "CLAIM: it is history, judged under the writer, and kept");
}
