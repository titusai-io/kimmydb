//! Retention's removals are told to the readers by arrival (fault 18, part 2; plan 4 and 4.1, rows RA-4 and RA-8). A
//! reader with something removed at or ahead of its position, by a pass it was not allowed to read over, is refused or
//! ended (`ConsumerLagged`), never silently passed over; a removal made before a chain began is one it may read over, at
//! every later resume too (K1-A).
//!
//! The world is red 2's (`tests/retention_arrival.rs`): `r` is another member's write, older than a write this member
//! made before `r` reached it, so it lies after the newer one in arrival order, and the product's retention pass removes
//! it and keeps the newer one: a hole above the oldest row still held. Claims are written as what should hold; a failure
//! at a "premise:" line says nothing about the product.

use std::sync::Arc;
use std::time::Duration;

use bson::doc;
use kimmy_core::{Hlc, OpKind, OplogEntry, ResumeToken, VersionVector};
use redb::{ReadableDatabase, ReadableTable};

use crate::sync::race_hooks::{self, Race};
use crate::{
    ChangeEvent, ChangeStream, CollectionMeta, Engine, PeerWindow, RetentionPolicy, SyncOutcome,
    WalkScope, WatchOptions, WatchScope, tables,
};

const DB: &str = "shop";
const KEEP_TOMBSTONES_SECS: u64 = 31_536_000;

fn engine() -> (Engine, tempfile::TempDir) {
    let dir = tempfile::tempdir().unwrap();
    (Engine::open(&dir.path().join("kimmy.redb")).unwrap(), dir)
}

/// A pause long enough that the next write is stamped in a later millisecond.
fn later() {
    std::thread::sleep(Duration::from_millis(20));
}

fn everything(e: &Engine) -> Vec<OplogEntry> {
    e.entries_for_peer(Hlc::ZERO, 10_000, WalkScope::Background).unwrap().entries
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

/// `on`'s own insert of document `id`, and its entry.
fn writes(on: &Engine, id: i64) -> OplogEntry {
    on.insert(&orders(on), doc! { "_id": id }).unwrap();
    everything(on)
        .into_iter()
        .rfind(|e| e.kind == OpKind::Insert && e.stamp.node == on.node_id())
        .expect("premise: the insert's entry")
}

/// The arrival index's positions, read from its table.
fn positions(e: &Engine) -> Vec<u64> {
    let txn = e.db().begin_read().unwrap();
    let arrival = txn.open_table(tables::OPLOG_ARRIVAL).unwrap();
    arrival.iter().unwrap().map(|row| row.unwrap().0.value()).collect()
}

fn from_start(e: &Engine) -> ChangeStream {
    e.watch(WatchScope::Cluster, WatchOptions { start_at: Some(Hlc::ZERO), ..Default::default() })
        .unwrap()
}

fn resumed(e: &Engine, token: ResumeToken) -> crate::Result<ChangeStream> {
    e.watch(
        WatchScope::Cluster,
        WatchOptions { resume_after: Some(token), start_at: None, ..Default::default() },
    )
}

/// The token of the last thing `e`'s own stream from the start hands out: `e`'s token for everything it holds.
async fn the_last_token_of(e: &Engine) -> ResumeToken {
    let mut stream = from_start(e);
    let mut token = None;
    while let Ok(Some(ChangeEvent::Change { token: at, .. })) =
        tokio::time::timeout(Duration::from_millis(500), stream.next(e)).await
    {
        token = Some(at);
    }
    token.expect("premise: the stream handed something")
}

/// A token of `e`'s own stream from the start that covers everything `e` holds: one made AFTER the stream has handed over
/// the batch that reached the tail. A stream merges what a batch's read covers into its tokens only once that batch is
/// handed over (`ChangeStream::next`), so every token of the first batch carries the vector from before it, empty for a
/// stream from the start. So the stream is read to the tail, `e` makes another collection, and the token of its creation
/// is taken: no document, so it asks a member it is resumed on to hold nothing more than what the stream showed (unit
/// ST, N1).
async fn a_token_past_the_tail_of(e: &Engine) -> ResumeToken {
    let mut stream = from_start(e);
    while let Ok(Some(_)) = tokio::time::timeout(Duration::from_millis(500), stream.next(e)).await {
    }
    e.create_collection(DB, "other").unwrap();
    let mut token = None;
    while let Ok(Some(ChangeEvent::Change { token: at, .. })) =
        tokio::time::timeout(Duration::from_millis(500), stream.next(e)).await
    {
        token = Some(at);
    }
    token.expect("premise: the write past the tail is handed over")
}

struct World {
    a: Arc<Engine>,
    da: tempfile::TempDir,
    b: (Engine, tempfile::TempDir),
    /// `b`'s insert of document 1, made before anything `a` writes below, and not yet on `a`.
    r: OplogEntry,
    /// `b`'s token from before `r`, which lacks it.
    lacks_r: ResumeToken,
}

/// `a` holds `orders`, and so does `b`; `b` takes a token of its own stream, then inserts document 1 (`r`), which `a`
/// does not yet hold.
async fn world() -> World {
    let (a, da) = engine();
    let (b, db) = engine();
    a.create_collection(DB, "orders").unwrap();
    window(&b, &everything(&a));
    let lacks_r = the_last_token_of(&b).await;
    later();
    let r = writes(&b, 1);
    later();
    World { a: Arc::new(a), da, b: (b, db), r, lacks_r }
}

/// `r` reaches `a` by a served window, and lies after `before` in `a`'s arrival order though it is older.
fn r_arrives_after(w: &World, before: &OplogEntry) {
    assert!(w.r.stamp.hlc.wall_ms < before.stamp.hlc.wall_ms, "premise: r is the older");
    window(&w.a, std::slice::from_ref(&w.r));
    let arrived = w.a.read_arrival_from(0, 10_000).unwrap();
    assert_eq!(
        arrived.last().map(|e| e.stamp),
        Some(w.r.stamp),
        "premise: r is the last to arrive"
    );
}

/// The product's retention pass on `e`, its clock set so that entries stamped before `kept`'s millisecond expire.
fn retention_up_to(e: &Engine, kept: &OplogEntry) {
    e.collect_garbage_at(
        kept.stamp.hlc.wall_ms + 1_000,
        RetentionPolicy::new(1, KEEP_TOMBSTONES_SECS),
    )
    .unwrap();
    assert!(e.has_oplog_entry(&kept.stamp).unwrap(), "premise: the newer write is kept");
}

/// `a`'s pass that removes `r`, keeping `kept`: a hole above the oldest row still held (premises read from the
/// tables). Answers the hole's position.
fn the_pass_removes_r(w: &World, kept: &OplogEntry) -> u64 {
    let at = w.a.arrival_of(&w.r.stamp).unwrap().expect("premise: r has a position");
    retention_up_to(&w.a, kept);
    assert!(!w.a.has_oplog_entry(&w.r.stamp).unwrap(), "premise: r is removed");
    let held = positions(&w.a);
    assert!(
        held.first().is_some_and(|oldest| *oldest < at) && !held.contains(&at),
        "premise: a hole at r's position {at}, above the oldest row held: {held:?}"
    );
    at
}

/// `a`'s write 2, `r` after it, `a`'s write 3, and the pass that removes `r`: a hole made before any reader below
/// opens. Answers 2's entry and the hole's position.
fn a_hole_before_the_open(w: &World) -> (OplogEntry, u64) {
    let mine = writes(&w.a, 2);
    r_arrives_after(w, &mine);
    later();
    writes(&w.a, 3);
    let hole = the_pass_removes_r(w, &mine);
    (mine, hole)
}

/// The `_id` of the next document event and its token, `None` for an end. Panics at a premise where nothing comes.
async fn next_id(e: &Engine, stream: &mut ChangeStream) -> (Option<i64>, Option<ResumeToken>) {
    loop {
        let event = tokio::time::timeout(Duration::from_secs(5), stream.next(e))
            .await
            .expect("premise: an event or an end within five seconds")
            .expect("premise: the stream goes on");
        match event {
            ChangeEvent::Invalidate { .. } => return (None, None),
            ChangeEvent::Change { entry, token, .. } => {
                if entry.kind.is_document() {
                    let id = entry.doc_id.as_ref().expect("premise: an id").to_bson().as_i64();
                    return (Some(id.expect("premise: an integer id")), Some(token));
                }
            }
        }
    }
}

/// The ids `stream` hands out until it hands `last` or ends (`None`).
async fn until(e: &Engine, stream: &mut ChangeStream, last: i64) -> Vec<Option<i64>> {
    let mut seen = Vec::new();
    loop {
        let (id, _) = next_id(e, stream).await;
        seen.push(id);
        if id.is_none() || id == Some(last) {
            return seen;
        }
    }
}

/// Everything `stream` hands out until nothing more comes for half a second: the ids, `None` for an end.
async fn drained(e: &Engine, stream: &mut ChangeStream) -> Vec<Option<i64>> {
    let mut seen = Vec::new();
    while let Ok(event) = tokio::time::timeout(Duration::from_millis(500), stream.next(e)).await {
        match event.expect("premise: the stream goes on") {
            ChangeEvent::Invalidate { .. } => {
                seen.push(None);
                return seen;
            }
            ChangeEvent::Change { entry, .. } if entry.kind.is_document() => {
                seen.push(entry.doc_id.as_ref().and_then(|id| id.to_bson().as_i64()));
            }
            ChangeEvent::Change { .. } => {}
        }
    }
    seen
}

/// The claim of every row in which `r` was removed ahead of a reader: before it hands `last`, it hands `r` (1) or ends.
fn r_or_an_end_before(seen: &[Option<i64>], last: i64) -> bool {
    seen.iter().take_while(|id| **id != Some(last)).any(|id| *id == Some(1) || id.is_none())
}

// -- RA-4: the record is read in the batch's own transaction -------------------------------------------------------

/// A tail stream, then `a`'s write 2, `r` after it, and `a`'s write 3. The pass that removes `r` commits inside the
/// stream's first replay read: after the stream's check of the retained range, before the batch's own transaction.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_removal_between_the_streams_check_and_its_batch_is_told() {
    let w = world().await;
    let mut stream = w.a.watch(WatchScope::Cluster, WatchOptions::default()).unwrap();
    let mine = writes(&w.a, 2);
    r_arrives_after(&w, &mine);
    later();
    writes(&w.a, 3);
    let (remover, kept) = (Arc::clone(&w.a), mine.clone());
    w.a.during_next_replay_read(move || retention_up_to(&remover, &kept));

    let seen = until(&w.a, &mut stream, 3).await;

    assert!(!w.a.has_oplog_entry(&w.r.stamp).unwrap(), "premise: the pass at the seam removed r");
    assert!(
        r_or_an_end_before(&seen, 3),
        "CLAIM: r (1) is sent, or the stream ends, before 3: {seen:?}"
    );
}

// -- RA-8: a reader that chooses its start -------------------------------------------------------------------------

/// (a) A `from_start` stream opened over a hole made before it opened is handed everything held, and is not ended.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stream_from_the_start_reads_over_a_hole_made_before_it_opened() {
    let w = world().await;
    a_hole_before_the_open(&w);
    let mut stream = from_start(&w.a);

    let seen = drained(&w.a, &mut stream).await;

    assert_eq!(seen, [Some(2), Some(3)], "CLAIM: handed 2 and 3, and not ended");
}

/// (e) That stream is handed 2, which lies below the hole; nothing further is removed; a resume from 2's token is
/// accepted, and handed every later entry held. (e2, in the store) The same across a restart: the worker's stored
/// position is such a token.
async fn a_resume_below_an_old_hole(restart: bool) {
    let w = world().await;
    let (mine, hole) = a_hole_before_the_open(&w);
    let mut stream = from_start(&w.a);
    let (id, token) = next_id(&w.a, &mut stream).await;
    assert_eq!(id, Some(2), "premise: 2 is handed first");
    let token = token.expect("premise: a token");
    drop(stream);
    let below = w.a.arrival_of(&mine.stamp).unwrap().expect("premise: 2 is held");
    assert!(below < hole, "premise: the hole lies above 2");
    let World { a, da, .. } = w;
    let a = if restart {
        let Ok(alone) = Arc::try_unwrap(a) else { panic!("premise: no other holder of a") };
        drop(alone);
        Arc::new(Engine::open(&da.path().join("kimmy.redb")).unwrap())
    } else {
        a
    };

    let mut stream = resumed(&a, token).expect("CLAIM: the resume is accepted");

    assert_eq!(drained(&a, &mut stream).await, [Some(3)], "CLAIM: handed 3, and not ended");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_resume_from_a_token_below_a_hole_made_before_its_chain_began_is_accepted() {
    a_resume_below_an_old_hole(false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_resume_below_an_old_hole_is_accepted_after_a_restart() {
    a_resume_below_an_old_hole(true).await;
}

/// (e3) The same as (e), for a chain begun from ANOTHER member's token: `b`'s, taken after `r`, which it covers. The
/// chain's token for 2 is `a`'s own; a resume from it is accepted and handed 3.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_resume_in_a_chain_begun_from_another_members_token_reads_over_an_older_hole() {
    let w = world().await;
    let covers_r = a_token_past_the_tail_of(&w.b.0).await;
    assert!(
        covers_r
            .issued
            .as_ref()
            .is_some_and(|i| i.delivered.get(w.r.stamp.origin()) >= w.r.stamp.hlc),
        "premise: b's token covers r"
    );
    a_hole_before_the_open(&w);
    let mut chain = resumed(&w.a, covers_r).expect("premise: a resume from b's token is accepted");
    let (id, token) = next_id(&w.a, &mut chain).await;
    assert_eq!(id, Some(2), "premise: the chain is handed 2 first");
    let token = token.expect("premise: a token");
    assert!(
        token.issued.as_ref().is_some_and(|i| i.by == w.a.origin()),
        "premise: the token for 2 is a's own"
    );
    drop(chain);

    let mut stream = resumed(&w.a, token).expect("CLAIM: the resume is accepted");

    assert_eq!(drained(&w.a, &mut stream).await, [Some(3)], "CLAIM: handed 3, and not ended");
}

/// (c) A resume from ANOTHER member's token that lacks `r`: the pass that removes `r` commits after the open's refusals
/// by stamp and before its search for where it starts (a seam).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_removal_between_a_foreign_resumes_refusals_and_its_start_is_told() {
    let w = world().await;
    assert!(
        w.lacks_r
            .issued
            .as_ref()
            .is_some_and(|i| i.delivered.get(w.r.stamp.origin()) < w.r.stamp.hlc),
        "premise: b's token lacks r"
    );
    let mine = writes(&w.a, 2);
    r_arrives_after(&w, &mine);
    later();
    writes(&w.a, 3);
    let (remover, kept, token) = (Arc::clone(&w.a), mine.clone(), w.lacks_r.clone());

    let (opened, ()) = race_hooks::race(
        Race::ResumeStart,
        move || retention_up_to(&remover, &kept),
        || resumed(&w.a, token),
    );

    assert!(!w.a.has_oplog_entry(&w.r.stamp).unwrap(), "premise: the pass at the seam removed r");
    // A refusal is one of the answers the claim allows.
    if let Ok(mut stream) = opened {
        let seen = until(&w.a, &mut stream, 3).await;
        assert!(
            r_or_an_end_before(&seen, 3),
            "CLAIM: the resume is refused, or r (1) is sent, or the stream ends, before 3: {seen:?}"
        );
    }
}

/// (d) A `from_start` stream opened after a first pass took the prefix: `r` then lies after `a`'s 2, `a` writes 3, and
/// a second pass, made after the stream opened and before it reads, removes `r` ahead of it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_removal_ahead_of_a_stream_from_the_start_made_after_it_opened_is_told() {
    let w = world().await;
    let mine = writes(&w.a, 2);
    w.a.collect_garbage_at(
        w.r.stamp.hlc.wall_ms + 1_000,
        RetentionPolicy::new(1, KEEP_TOMBSTONES_SECS),
    )
    .unwrap();
    r_arrives_after(&w, &mine);
    later();
    writes(&w.a, 3);
    let mut stream = from_start(&w.a);
    assert_eq!(
        w.a.arrival_of(&mine.stamp).unwrap(),
        positions(&w.a).first().copied(),
        "premise: the first pass took everything below 2, so the stream starts at 2"
    );

    the_pass_removes_r(&w, &mine);

    let seen = until(&w.a, &mut stream, 3).await;
    assert!(
        r_or_an_end_before(&seen, 3),
        "CLAIM: r (1) is sent, or the stream ends, before 3: {seen:?}"
    );
}

// -- The record keeps the highest removed since every pass ---------------------------------------------------------

/// Two passes after a stream's own: the first removes `r`, AHEAD of the stream; the second, later, removes less, all
/// of it behind the stream. The record must still say, for the stream's pass, that a position at or ahead of it went:
/// a record that kept only the latest pass's position, or dropped a row for a later one that removed less, would let
/// the stream read past `r`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_later_pass_that_removed_less_does_not_hide_an_earlier_removal_ahead() {
    let w = world().await;
    let mut stream = w.a.watch(WatchScope::Cluster, WatchOptions::default()).unwrap();
    let two = writes(&w.a, 2);
    later();
    let three = writes(&w.a, 3);
    assert_eq!(next_id(&w.a, &mut stream).await.0, Some(2), "premise: 2 is handed");
    assert_eq!(next_id(&w.a, &mut stream).await.0, Some(3), "premise: then 3");
    r_arrives_after(&w, &three);
    later();
    writes(&w.a, 4);
    let ahead = w.a.arrival_of(&w.r.stamp).unwrap().expect("premise: r has a position");
    let behind = w.a.arrival_of(&two.stamp).unwrap().expect("premise: 2 has a position");
    assert!(behind < ahead, "premise: 2 lies behind the stream, r ahead of it");

    retention_up_to(&w.a, &two);
    assert!(!w.a.has_oplog_entry(&w.r.stamp).unwrap(), "premise: the first pass removed r");
    retention_up_to(&w.a, &three);
    assert!(
        !w.a.has_oplog_entry(&two.stamp).unwrap(),
        "premise: the second removed 2, behind the stream"
    );

    let seen = until(&w.a, &mut stream, 4).await;
    assert!(
        r_or_an_end_before(&seen, 4),
        "CLAIM: r (1) is sent, or the stream ends, before 4: {seen:?}"
    );
}
