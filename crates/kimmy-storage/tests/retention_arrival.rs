//! Retention removes oplog entries by stamp; change streams read them by arrival.
//!
//! `r` is another member's write, older than a write this member made before `r` reached it: it arrives late, by
//! ordinary replication, and lies after the newer one in arrival order. The product's own retention pass, run with its
//! clock set ahead, then removes `r` and keeps the newer write. A reader by arrival must be refused, ended, or sent
//! what it lacks: never silently passed over. Claims are written as what should hold; a failure at a "premise:" line
//! says nothing about the product.

use std::time::Duration;

use bson::doc;
use kimmy_core::{Hlc, OpKind, OplogEntry, ResumeToken};
use kimmy_storage::{
    ChangeEvent, ChangeStream, CollectionMeta, Engine, RetentionPolicy, WalkScope, WatchOptions,
    WatchScope,
};

const KEEP_TOMBSTONES_SECS: u64 = 31_536_000;

fn engine() -> (Engine, tempfile::TempDir) {
    let dir = tempfile::tempdir().unwrap();
    let engine = Engine::open(&dir.path().join("kimmy.redb")).unwrap();
    (engine, dir)
}

/// A restart: the member closed and opened again over its own store.
fn restarted(w: World) -> World {
    let World { a, path, coll, r, _b, _dirs } = w;
    drop(a);
    let a = Engine::open(&path).unwrap();
    World { a, path, coll, r, _b, _dirs }
}

fn later() {
    std::thread::sleep(Duration::from_millis(20));
}

fn everything(e: &Engine) -> Vec<OplogEntry> {
    e.entries_for_peer(Hlc::ZERO, 10_000, WalkScope::Background).unwrap().entries
}

struct World {
    a: Engine,
    /// Where A's store is, for a restart.
    path: std::path::PathBuf,
    coll: CollectionMeta,
    /// Another member's insert of document 1, made before anything A writes below, and not yet on A.
    r: OplogEntry,
    _b: Engine,
    _dirs: [tempfile::TempDir; 2],
}

fn world() -> World {
    let (a, da) = engine();
    let (b, db) = engine();
    let coll = a.create_collection("shop", "orders").unwrap();
    b.apply_batch(&everything(&a)).unwrap();
    later();
    let on_b = b.get_collection("shop", "orders").unwrap();
    b.insert(&on_b, doc! { "_id": 1i64 }).unwrap();
    let r = everything(&b)
        .into_iter()
        .find(|e| e.kind == OpKind::Insert && e.stamp.node == b.node_id())
        .expect("premise: B's insert");
    later();
    let path = da.path().join("kimmy.redb");
    World { a, path, coll, r, _b: b, _dirs: [da, db] }
}

fn tail_stream(w: &World) -> ChangeStream {
    w.a.watch(WatchScope::Collection(w.coll.id), WatchOptions::default()).unwrap()
}

/// A's own insert of document `id`, and its entry.
fn writes(w: &World, id: i64) -> OplogEntry {
    w.a.insert(&w.coll, doc! { "_id": id }).unwrap();
    everything(&w.a)
        .into_iter()
        .rfind(|e| e.kind == OpKind::Insert && e.stamp.node == w.a.node_id())
        .expect("premise: A's insert")
}

/// `r` reaches A, and lies after `before` in A's arrival order though it is older.
fn r_arrives_after(w: &World, before: &OplogEntry) {
    assert!(w.r.stamp.hlc < before.stamp.hlc, "premise: r is the older");
    w.a.apply_batch(std::slice::from_ref(&w.r)).unwrap();
    let arrived = w.a.read_arrival_from(0, 10_000).unwrap();
    assert_eq!(
        arrived.last().map(|e| e.stamp),
        Some(w.r.stamp),
        "premise: r is the last to arrive"
    );
}

/// The `_id` of the next document event, `None` for an invalidate. Panics at a premise where nothing comes.
async fn next_id(a: &Engine, stream: &mut ChangeStream) -> (Option<i64>, Option<ResumeToken>) {
    loop {
        let event = tokio::time::timeout(Duration::from_secs(5), stream.next(a))
            .await
            .expect("premise: an event or an invalidate within five seconds")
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

/// The stream has read to the tail and is waiting.
async fn at_the_tail(a: &Engine, stream: &mut ChangeStream) {
    let more = tokio::time::timeout(Duration::from_millis(300), stream.next(a)).await;
    assert!(more.is_err(), "premise: nothing more yet: {more:?}");
}

/// The product's retention pass, its clock set so that entries stamped before `kept`'s millisecond expire.
fn retention_up_to(w: &World, kept: &OplogEntry) {
    let outcome =
        w.a.collect_garbage_at(
            kept.stamp.hlc.wall_ms + 1_000,
            RetentionPolicy::new(1, KEEP_TOMBSTONES_SECS),
        )
        .unwrap();
    assert!(outcome.oplog_removed > 0, "premise: the pass removed entries: {outcome:?}");
    assert!(!w.a.has_oplog_entry(&w.r.stamp).unwrap(), "premise: r is removed");
    assert!(w.a.has_oplog_entry(&kept.stamp).unwrap(), "premise: and the newer write is kept");
}

/// A caught-up, live stream. Retention removes the LAST arrival. What is written next must still be sent.
async fn the_next_write(collect: bool) {
    let w = world();
    let mut stream = tail_stream(&w);
    let mine = writes(&w, 2);
    r_arrives_after(&w, &mine);
    assert_eq!(next_id(&w.a, &mut stream).await.0, Some(2), "premise: A's write is sent");
    assert_eq!(next_id(&w.a, &mut stream).await.0, Some(1), "premise: then r");
    at_the_tail(&w.a, &mut stream).await;
    if collect {
        retention_up_to(&w, &mine);
        let arrived = w.a.read_arrival_from(0, 10_000).unwrap();
        assert_eq!(
            arrived.last().map(|e| e.stamp),
            Some(mine.stamp),
            "premise: the last arrival row went"
        );
    }
    writes(&w, 3);
    writes(&w, 4);
    let sent = next_id(&w.a, &mut stream).await.0;
    assert_eq!(sent, Some(3), "CLAIM: the next thing the stream sends is the next write, 3");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_live_stream_is_sent_the_write_made_after_retention_removed_the_last_arrival() {
    the_next_write(true).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn control_a_live_stream_with_no_retention_pass() {
    the_next_write(false).await;
}

/// A client that resumes on the member it left, with that member's own token. `r` arrived after the token's entry.
async fn the_own_resume(collect: bool, restart: bool) {
    let w = world();
    let mut stream = tail_stream(&w);
    let mine = writes(&w, 2);
    let (sent, token) = next_id(&w.a, &mut stream).await;
    assert_eq!(sent, Some(2), "premise: A's write is sent");
    let token = token.expect("premise: a token");
    drop(stream);
    let issued = token.issued.clone().expect("premise: an issued token");
    assert!(issued.delivered.get(w.r.stamp.origin()) < w.r.stamp.hlc, "premise: it lacks r");
    r_arrives_after(&w, &mine);
    later();
    writes(&w, 3);
    if collect {
        retention_up_to(&w, &mine);
    }
    let w = if restart { restarted(w) } else { w };
    let resumed = w.a.watch(
        WatchScope::Collection(w.coll.id),
        WatchOptions { resume_after: Some(token), start_at: None, ..Default::default() },
    );
    // A refusal is one of the answers the claim allows.
    if let Ok(mut stream) = resumed {
        let sent = next_id(&w.a, &mut stream).await.0;
        assert!(
            sent == Some(1) || sent.is_none(),
            "CLAIM: the resume is refused, or ends, or sends r (1) first: it sent {sent:?}"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_resume_from_a_members_own_token_is_refused_or_sent_what_retention_removed() {
    the_own_resume(true, false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn control_a_resume_with_no_retention_pass() {
    the_own_resume(false, false).await;
}

/// An open stream that is behind: the removal is made after the open's refusals and before the stream reaches `r`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_open_stream_behind_is_told_of_what_retention_removed_ahead_of_it() {
    let w = world();
    let mut stream = tail_stream(&w);
    let mine = writes(&w, 2);
    assert_eq!(next_id(&w.a, &mut stream).await.0, Some(2), "premise: A's write is sent");
    at_the_tail(&w.a, &mut stream).await;
    r_arrives_after(&w, &mine);
    later();
    writes(&w, 3);
    retention_up_to(&w, &mine);
    let sent = next_id(&w.a, &mut stream).await.0;
    assert!(
        sent == Some(1) || sent.is_none(),
        "CLAIM: the stream sends r (1) or ends: it sent {sent:?}"
    );
}

/// The same resume after the member has been restarted: what it remembers of positions and removals is stored.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_resume_after_a_restart_is_refused_or_sent_what_retention_removed() {
    the_own_resume(true, true).await;
}

/// A stream's first batch holds two writes of this member and then `r`, which came late. The first is handed over, a
/// retention pass removes `r` alone of the three, the second is handed over, and the client leaves with its token and
/// resumes. The token was made after the removal; what it was handed from was read before it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_token_of_a_batch_read_before_a_removal_does_not_pass_it_over() {
    let w = world();
    let mut stream = tail_stream(&w);
    let first = writes(&w, 2);
    let second = writes(&w, 3);
    r_arrives_after(&w, &second);
    assert_eq!(next_id(&w.a, &mut stream).await.0, Some(2), "premise: the first is sent");
    retention_up_to(&w, &first);
    assert!(w.a.has_oplog_entry(&second.stamp).unwrap(), "premise: and the second is kept");
    let (sent, token) = next_id(&w.a, &mut stream).await;
    assert_eq!(sent, Some(3), "premise: the second is handed over");
    let token = token.expect("premise: a token");
    drop(stream);
    let issued = token.issued.clone().expect("premise: an issued token");
    assert!(issued.delivered.get(w.r.stamp.origin()) < w.r.stamp.hlc, "premise: it lacks r");
    let resumed = w.a.watch(
        WatchScope::Collection(w.coll.id),
        WatchOptions { resume_after: Some(token), start_at: None, ..Default::default() },
    );
    if let Ok(mut stream) = resumed {
        later();
        writes(&w, 4);
        let sent = next_id(&w.a, &mut stream).await.0;
        assert!(
            sent == Some(1) || sent.is_none(),
            "CLAIM: the resume is refused, or ends, or sends r (1) first: it sent {sent:?}"
        );
    }
}
