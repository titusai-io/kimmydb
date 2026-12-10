//! Unit ST, pair 4d-3 (ST plan, draft 13e: 1.2's `document` apply that wins for a covered entry, 1.3's bare tombstone held
//! as state, 3.5.8's own token; rows NR-26, NR-27 and NR-11 of 4.5, with the manager's rulings on the tester's 4d-3 prep):
//! - NR-26: a snapshot that stops part-way leaves a bare tombstone; a resume over it is refused, and nothing is ended;
//! - NR-27: a member whose own witnessed vector claimed a write it lacked ends its streams when the repair gives the write
//!   back; a lagging member and an owed delete do not;
//! - NR-11: a member's own token, after a restore, is another member's: it waits; after a rewind that discarded its stamp,
//!   it is refused.
//!
//! Claims are written as what should hold; a failure at a "premise:" line says nothing about the product.

use std::sync::Arc;

use bson::doc;
use kimmy_core::{
    DocId, Hlc, MergePolicy, NodeId, OpKind, OplogEntry, ResumeToken, Stamp, VersionVector,
};
use redb::ReadableDatabase;

use crate::snapshot::{SNAPSHOT_PAGE, SnapshotProgress};
use crate::sync::{PeerWindow, SyncOutcome};
use crate::watch::{ChangeEvent, ChangeStream, InvalidateReason, WatchOptions, WatchScope};
use crate::{Engine, WalkScope, codec, tables};

fn engine() -> (Engine, tempfile::TempDir) {
    let dir = tempfile::tempdir().unwrap();
    (Engine::open(&dir.path().join("kimmy.redb")).unwrap(), dir)
}

fn engines(n: usize) -> (Vec<Arc<Engine>>, Vec<tempfile::TempDir>) {
    (0..n)
        .map(|_| {
            let (e, d) = engine();
            (Arc::new(e), d)
        })
        .unzip()
}

/// What a peer is served of `from`.
fn served(from: &Engine) -> Vec<OplogEntry> {
    from.entries_for_peer(Hlc::ZERO, 100_000, WalkScope::Background).unwrap().entries
}

/// `of`'s own entries.
fn own(of: &Engine) -> Vec<OplogEntry> {
    served(of).into_iter().filter(|e| e.stamp.node == of.node_id()).collect()
}

fn later() {
    std::thread::sleep(std::time::Duration::from_millis(5));
}

fn orders(e: &Engine) -> crate::CollectionMeta {
    e.get_collection("shop", "orders").unwrap()
}

fn one() -> DocId {
    DocId::Int64(1)
}

fn live(e: &Engine) -> bool {
    e.get(&orders(e), &one()).unwrap().is_some()
}

/// Document 1's `v`, where it stands.
fn v(e: &Engine) -> Option<String> {
    e.get(&orders(e), &one()).unwrap().and_then(|d| d.get_str("v").ok().map(str::to_string))
}

/// Whether `e`'s witnessed vector claims `write`.
fn claims(e: &Engine, write: &Stamp) -> bool {
    e.witnessed_vector().unwrap().get(write.origin()) >= write.hlc
}

/// Whether the log holds the entry stamped `stamp` marked as never applied here (K1). Read from the table.
fn marked(e: &Engine, stamp: &Stamp) -> bool {
    let txn = e.db().begin_read().unwrap();
    let table = txn.open_table(tables::OPLOG_UNAPPLIED).unwrap();
    table.get(codec::oplog_key(stamp).as_slice()).unwrap().is_some()
}

/// A collection stream of `orders` on `e`: at its tail, or resumed after `token`.
fn open(e: &Engine, token: Option<ResumeToken>) -> crate::Result<ChangeStream> {
    let id = kimmy_core::CollectionId::derive("shop", "orders");
    e.watch(WatchScope::Collection(id), WatchOptions { resume_after: token, ..Default::default() })
}

async fn drain(stream: &mut ChangeStream, e: &Engine) -> Vec<ChangeEvent> {
    let mut out = Vec::new();
    while let Ok(Some(event)) =
        tokio::time::timeout(std::time::Duration::from_millis(700), stream.next(e)).await
    {
        let ends = matches!(event, ChangeEvent::Invalidate { .. });
        out.push(event);
        if ends {
            break;
        }
    }
    out
}

fn not_yet(outcome: &crate::Result<ChangeStream>) -> Option<Vec<NodeId>> {
    outcome.as_ref().err().and_then(crate::watch::not_yet_of)
}

fn expired(outcome: &crate::Result<ChangeStream>) -> bool {
    matches!(outcome, Err(crate::StorageError::Core(kimmy_core::Error::ResumeTokenExpired)))
}

fn describe(outcome: &crate::Result<ChangeStream>) -> String {
    match outcome {
        Ok(_) => "OPENED".to_string(),
        Err(e) => format!("refused: {e:?}"),
    }
}

/// The token of the event `events` handed for the entry stamped `stamp`.
fn token_of(events: &[ChangeEvent], stamp: &Stamp) -> ResumeToken {
    events
        .iter()
        .find_map(|event| match event {
            ChangeEvent::Change { entry, token, .. } if entry.stamp == *stamp => {
                Some(token.clone())
            }
            _ => None,
        })
        .unwrap_or_else(|| panic!("premise: the stream sent the entry: {events:?}"))
}

/// Whether `token` covers `write`: what its stream had delivered before it reaches `write`'s stamp.
fn covers(token: &ResumeToken, write: &Stamp) -> bool {
    token.issued.as_ref().is_some_and(|issued| issued.delivered.get(write.origin()) >= write.hlc)
}

/// The token of the last change `events` handed.
fn last_token(events: &[ChangeEvent]) -> ResumeToken {
    events
        .iter()
        .rev()
        .find_map(|event| match event {
            ChangeEvent::Change { token, .. } => Some(token.clone()),
            _ => None,
        })
        .unwrap_or_else(|| panic!("premise: the stream sent a change: {events:?}"))
}

fn ends(events: &[ChangeEvent]) -> bool {
    events.iter().any(|event| matches!(event, ChangeEvent::Invalidate { .. }))
}

fn sends(events: &[ChangeEvent], stamp: &Stamp) -> bool {
    events
        .iter()
        .any(|event| matches!(event, ChangeEvent::Change { entry, .. } if entry.stamp == *stamp))
}

/// `entries` taken by `b` in a window a peer served (a pull's).
fn window(b: &Engine, entries: &[OplogEntry]) {
    let mut theirs = VersionVector::default();
    for entry in entries {
        theirs.observe(entry.stamp);
    }
    let mine = b.witnessed_vector().unwrap();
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
        &mut SyncOutcome::default(),
    )
    .unwrap();
}

/// `entries` given to `b` by a repair's replay: the route with no pull behind it (`apply_peer_batch_into`), where a
/// replay and a push land. NR-27 (i)'s repair takes this route.
fn replayed(b: &Engine, entries: &[OplogEntry]) {
    let mut theirs = VersionVector::default();
    for entry in entries {
        theirs.observe(entry.stamp);
    }
    b.apply_peer_batch_into(
        &theirs,
        entries,
        entries.last().map_or(Hlc::ZERO, |e| e.stamp.hlc),
        true,
        &mut SyncOutcome::default(),
    )
    .unwrap();
}

// -- NR-26: the unfinished snapshot (a bare tombstone held as state) ------------------------------------------------------

/// NR-26's world, `document`, as far as the client leaving (the tester's probe 57de26f6, in storage): M0 holds more rows
/// than a page; M1 and M2 take them. A client's tail stream on M0 is shown the insert of document 1 (which sorts first):
/// `token` is that event's. M2 takes the insert; M0 deletes document 1, then inserts a document that sorts last, and the
/// stream is shown both: `shown_delete` is the later insert's token, which COVERS the delete (an event's token is minted
/// from what the stream had delivered before that event), NR-26 (d)'s client. M1 has neither write of document 1.
struct Unfinished {
    m: Vec<Arc<Engine>>,
    _dirs: Vec<tempfile::TempDir>,
    insert: OplogEntry,
    delete: Stamp,
    token: ResumeToken,
    shown_delete: ResumeToken,
}

impl Unfinished {
    fn m0(&self) -> &Engine {
        &self.m[0]
    }
    fn m1(&self) -> &Engine {
        &self.m[1]
    }
    fn m2(&self) -> &Engine {
        &self.m[2]
    }
}

async fn a_document_shown_on_m0_then_deleted() -> Unfinished {
    let (m, dirs) = engines(3);
    let (m0, m1, m2) = (&m[0], &m[1], &m[2]);
    m0.create_collection_with_policy("shop", "orders", MergePolicy::Document, None).unwrap();
    for id in 2..=(SNAPSHOT_PAGE as i64 + 40) {
        m0.insert(&orders(m0), doc! { "_id": id }).unwrap();
    }
    let rows = served(m0);
    m1.apply_batch(&rows).unwrap();
    m2.apply_batch(&rows).unwrap();
    let mut stream = open(m0, None).expect("premise: the client's tail stream opens on M0");
    later();
    m0.insert(&orders(m0), doc! { "_id": 1i64, "v": "shown" }).unwrap();
    let insert = own(m0).pop().unwrap();
    assert!(insert.kind == OpKind::Insert, "premise: M0's last entry is the insert");
    let token = token_of(&drain(&mut stream, m0).await, &insert.stamp);
    assert_eq!(
        token.issued.as_ref().map(|issued| issued.by),
        Some(m0.origin()),
        "premise: the client's token is M0's"
    );
    m2.apply_batch(std::slice::from_ref(&insert)).unwrap();
    later();
    assert!(m0.delete(&orders(m0), &one()).unwrap(), "premise: M0 deletes document 1");
    let delete = own(m0).pop().unwrap();
    assert!(delete.kind == OpKind::Delete, "premise: M0's last entry is the delete");
    let shown = drain(&mut stream, m0).await;
    assert!(
        sends(&shown, &delete.stamp),
        "premise: the client's stream is shown the delete: {shown:?}"
    );
    later();
    m0.insert(&orders(m0), doc! { "_id": SNAPSHOT_PAGE as i64 + 1_000 }).unwrap();
    let past = own(m0).pop().unwrap();
    let shown_delete = token_of(&drain(&mut stream, m0).await, &past.stamp);
    drop(stream);
    assert!(covers(&shown_delete, &delete.stamp), "premise: the later token covers the delete");
    assert!(!live(m1) && !claims(m1, &insert.stamp), "premise: M1 holds nothing of document 1");
    Unfinished { m, _dirs: dirs, insert, delete: delete.stamp, token, shown_delete }
}

/// M1 takes ONE page of M0's whole snapshot (handed over here, said to be: a snapshot that stopped between two pages),
/// so the delete lands as a bare tombstone; then the insert, in a window from M2, which has not heard the delete. Premises
/// (the world only): the page carries the delete and the snapshot is unfinished; M1 has no entry of the delete and no
/// document; the insert lost and was KEPT, marked not applied (K1), so M1 claims it; M1 does not claim the delete.
fn m1_takes_one_page_and_then_the_insert(w: &Unfinished) {
    let (m0, m1) = (w.m0(), w.m1());
    let page = m0.snapshot_page(None, None).unwrap();
    assert!(page.next.is_some(), "premise: the snapshot has another page");
    assert!(
        page.deleted_documents.iter().any(|tombstone| tombstone.stamp == w.delete),
        "premise: the first page carries the delete"
    );
    let mut progress = SnapshotProgress::whole_database();
    m1.apply_snapshot_page(m0.node_id(), &mut progress, &page).unwrap();
    assert!(!progress.is_complete(), "premise: the snapshot stops after it, unfinished");
    assert!(
        !m1.has_oplog_entry(&w.delete).unwrap() && !live(m1),
        "premise: a bare tombstone: M1 has no entry of the delete and no document"
    );
    window(m1, &served(w.m2()));
    assert!(
        marked(m1, &w.insert.stamp) && !live(m1),
        "premise: the insert lost to the tombstone and was KEPT, marked not applied (K1)"
    );
    assert!(
        claims(m1, &w.insert.stamp) && !claims(m1, &w.delete),
        "premise: M1 claims the insert and not the delete"
    );
}

/// NR-26 (a), T1: the client resumes on M1 after the page and the kept insert. CLAIM: refused, `410`: the bare tombstone
/// is a span M1 holds as state, and the client's token does not cover it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_resume_over_a_bare_tombstone_an_unfinished_snapshot_left_is_refused() {
    let w = a_document_shown_on_m0_then_deleted().await;
    m1_takes_one_page_and_then_the_insert(&w);

    let resumed = open(w.m1(), Some(w.token.clone()));

    assert!(
        expired(&resumed),
        "CLAIM: the resume over the bare tombstone is refused, 410: {}",
        describe(&resumed)
    );
}

/// NR-26 (b), T4 (shipped fault 17): the client resumes on M1 BEFORE the page, and again after the page and the kept
/// insert. CLAIMS: the first waits, "not yet", naming M0 (N1: M1 holds nothing of H); the retry is refused, `410`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_resume_before_the_page_waits_and_the_retry_over_the_bare_tombstone_is_refused() {
    let w = a_document_shown_on_m0_then_deleted().await;

    let before = open(w.m1(), Some(w.token.clone()));

    assert_eq!(
        not_yet(&before),
        Some(vec![w.m0().node_id()]),
        "CLAIM: before the page, the resume waits, naming M0: {}",
        describe(&before)
    );
    drop(before);
    m1_takes_one_page_and_then_the_insert(&w);

    let retry = open(w.m1(), Some(w.token.clone()));

    assert!(
        expired(&retry),
        "CLAIM: the retry after the page and the kept insert is refused, 410: {}",
        describe(&retry)
    );
}

/// NR-26 (c): a tail stream opened on M1 BEFORE the page. CLAIM: the page and the kept insert raise no mark: the stream
/// is not ended, and it goes on to send a later write of M1's own.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_bare_tombstone_an_unfinished_snapshot_left_ends_no_stream() {
    let w = a_document_shown_on_m0_then_deleted().await;
    let m1 = w.m1();
    let mut tail = open(m1, None).expect("premise: a tail stream opens on M1 before the page");
    let quiet = drain(&mut tail, m1).await;
    assert!(quiet.is_empty(), "premise: nothing is sent before the page: {quiet:?}");
    m1_takes_one_page_and_then_the_insert(&w);
    later();
    m1.insert(&orders(m1), doc! { "_id": 1_000_000i64 }).unwrap();
    let after = own(m1).pop().unwrap();

    let events = drain(&mut tail, m1).await;

    assert!(
        !ends(&events),
        "CLAIM: no mark: the stream opened before the page is not ended: {events:?}"
    );
    assert!(sends(&events, &after.stamp), "CLAIM: it goes on, and sends a later write: {events:?}");
}

/// NR-26 (d), guard: a client SHOWN the delete on M0, whose token covers it, resumes on M1 after the page and the kept
/// insert. CLAIM: it waits, "not yet", naming M0 (M1 lacks M0's later write), and is not refused: the span is no reason
/// to refuse a token that covers the write the span holds.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_client_shown_the_delete_resumes_over_its_bare_tombstone_and_waits() {
    let w = a_document_shown_on_m0_then_deleted().await;
    m1_takes_one_page_and_then_the_insert(&w);

    let resumed = open(w.m1(), Some(w.shown_delete.clone()));

    assert_eq!(
        not_yet(&resumed),
        Some(vec![w.m0().node_id()]),
        "CLAIM: the client shown the delete waits, naming M0, and is not refused: {}",
        describe(&resumed)
    );
}

/// NR-26 (e)'s world: as NR-26's, but M0 inserts document 1 and deletes it at the NEXT tick of its clock: both in one
/// write scope (`write_batch`, the bulk path), whose stamps are minted under one writer. `HlcClock::tick` gives the
/// successor of its last stamp while the wall has not passed that stamp, so M0's clock is first led a minute ahead of the
/// wall (`advance_clock_past`, as a replay of its own origin does), well inside the five-minute bound, and the two
/// stamps are consecutive however slowly the machine runs: no try depends on two writes falling in one millisecond. M2
/// takes the insert and not the delete. A client's tail stream on M2 is shown the insert, and then a later write of M2's
/// own, which M2's clock, led past the delete in the same way, stamps above it, as it would stand in time; so the
/// client's token covers the insert and not the delete: its delivered vector at M0 is exactly ONE TICK below the delete.
async fn a_client_one_tick_below_the_delete() -> Unfinished {
    const AHEAD_MS: u64 = 60_000;
    let (m, dirs) = engines(3);
    let (m0, m1, m2) = (&m[0], &m[1], &m[2]);
    m0.create_collection_with_policy("shop", "orders", MergePolicy::Document, None).unwrap();
    for id in 2..=(SNAPSHOT_PAGE as i64 + 40) {
        m0.insert(&orders(m0), doc! { "_id": id }).unwrap();
    }
    let rows = served(m0);
    m1.apply_batch(&rows).unwrap();
    m2.apply_batch(&rows).unwrap();
    let coll = orders(m0);
    let ahead = Hlc::new(crate::engine::physical_now_ms() + AHEAD_MS, 0);
    m0.advance_clock_past(&Stamp::new(ahead, m0.node_id(), m0.epoch()));
    m0.write_batch(crate::engine::WriterHolder::Bulk, |scope| {
        scope.insert(&coll, doc! { "_id": 1i64, "v": "shown" })?;
        assert!(scope.delete(&coll, &one())?, "premise: M0 deletes document 1");
        Ok(())
    })
    .unwrap();
    let mut mine = own(m0);
    let delete = mine.pop().unwrap();
    let insert = mine.pop().unwrap();
    assert!(
        insert.kind == OpKind::Insert && delete.kind == OpKind::Delete,
        "premise: M0's last two entries are the insert and the delete"
    );
    assert!(
        delete.stamp.origin() == insert.stamp.origin()
            && insert.stamp.hlc.wall_ms == ahead.wall_ms
            && delete.stamp.hlc == insert.stamp.hlc.successor(),
        "premise: M0's insert and delete took consecutive ticks of its led clock: {:?}, then {:?}",
        insert.stamp,
        delete.stamp
    );
    let mut stream = open(m2, None).expect("premise: the client's tail stream opens on M2");
    m2.apply_batch(std::slice::from_ref(&insert)).unwrap();
    let shown = drain(&mut stream, m2).await;
    assert!(
        sends(&shown, &insert.stamp),
        "premise: the client is shown the insert on M2: {shown:?}"
    );
    later();
    let past_the_delete = Hlc::new(delete.stamp.hlc.wall_ms + 5, 0);
    m2.advance_clock_past(&Stamp::new(past_the_delete, m2.node_id(), m2.epoch()));
    m2.insert(&orders(m2), doc! { "_id": SNAPSHOT_PAGE as i64 + 2_000 }).unwrap();
    let later_write = own(m2).pop().unwrap();
    assert!(
        later_write.stamp.hlc > delete.stamp.hlc,
        "premise: M2's later write is stamped above the delete"
    );
    let token = token_of(&drain(&mut stream, m2).await, &later_write.stamp);
    drop(stream);
    assert_eq!(
        token.issued.as_ref().map(|issued| issued.delivered.get(delete.stamp.origin())),
        Some(insert.stamp.hlc),
        "premise: the client's token covers the insert, one tick below the delete, and not the delete"
    );
    assert!(!live(m1) && !claims(m1, &insert.stamp), "premise: M1 holds nothing of document 1");
    Unfinished { m, _dirs: dirs, insert, delete: delete.stamp, shown_delete: token.clone(), token }
}

/// NR-26 (e): the client of (e)'s world, its token one tick below the delete, resumes on M1 after the page and the kept
/// insert. CLAIM: refused, `410`: the span at the delete's stamp is above what the token covers, by one tick.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_resume_one_tick_below_a_bare_tombstone_is_refused() {
    let w = a_client_one_tick_below_the_delete().await;
    m1_takes_one_page_and_then_the_insert(&w);

    let resumed = open(w.m1(), Some(w.token.clone()));

    assert!(
        expired(&resumed),
        "CLAIM: the resume one tick below the bare tombstone is refused, 410: {}",
        describe(&resumed)
    );
}

// -- NR-27: the repaired member, and its two guards ------------------------------------------------------------------------

/// NR-27 (i), `document`, the divergence PLANTED and said to be: under K1 no healthy member's witnessed vector claims a
/// write it lacks. A makes document 1, which every member takes. P writes s' (`v: older`); Q, later, writes u (`v:
/// newer`). A client's tail stream on M1 is shown u; later, A inserts document 2 (e2), which M1 takes and the stream is
/// shown too, so the client leaves with e2's token, which COVERS u (an event's token is minted from what the stream had
/// delivered before that event, so u's own token does not). M2 takes s' and e2 in windows, and its witnessed vector is
/// made to claim u, which it lacks (`claim_witnessed_for_test`). The client resumes on M2 and is sent s'. Then the repair
/// gives u back to M2 by a replay (`apply_peer_batch_into`, the route with no pull behind it). Premises: the client's
/// token covers u; M2 claims u and lacks it, and stores s'; the resumed stream is sent s', and the client's last token
/// covers u; u won on M2 and took a new arrival. CLAIMS: the stream on M2 ENDS `StateApplied` in the repair's commit (its
/// first event after it); a resume on M2 with the client's last token is refused, `410`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stream_on_a_member_that_claimed_a_write_it_lacked_ends_when_the_repair_gives_it_back() {
    let (m, _dirs) = engines(5);
    let (a, p, q, m1, m2) = (&m[0], &m[1], &m[2], &m[3], &m[4]);
    a.create_collection_with_policy("shop", "orders", MergePolicy::Document, None).unwrap();
    a.insert(&orders(a), doc! { "_id": 1i64, "v": "made" }).unwrap();
    let made = served(a);
    for other in [p, q, m1, m2] {
        other.apply_batch(&made).unwrap();
    }
    later();
    p.replace(&orders(p), &one(), doc! { "_id": 1i64, "v": "older" }, false).unwrap();
    let older = own(p).pop().unwrap();
    later();
    q.replace(&orders(q), &one(), doc! { "_id": 1i64, "v": "newer" }, false).unwrap();
    let u = own(q).pop().unwrap();
    let mut client = open(m1, None).expect("premise: the client's tail stream opens on M1");
    m1.apply_batch(std::slice::from_ref(&u)).unwrap();
    let shown = drain(&mut client, m1).await;
    assert!(sends(&shown, &u.stamp), "premise: the client is shown u on M1: {shown:?}");
    later();
    a.insert(&orders(a), doc! { "_id": 2i64, "v": "e2" }).unwrap();
    let e2 = own(a).pop().unwrap();
    m1.apply_batch(std::slice::from_ref(&e2)).unwrap();
    let token = token_of(&drain(&mut client, m1).await, &e2.stamp);
    drop(client);
    assert!(covers(&token, &u.stamp), "premise: the client's token covers u");
    window(m2, std::slice::from_ref(&older));
    window(m2, std::slice::from_ref(&e2));
    m2.claim_witnessed_for_test(&u.stamp);
    assert!(
        claims(m2, &u.stamp) && !m2.has_oplog_entry(&u.stamp).unwrap(),
        "premise: M2's witnessed vector claims u, which M2 lacks (planted)"
    );
    assert_eq!(v(m2).as_deref(), Some("older"), "premise: M2 stores s'");
    let mut resumed = open(m2, Some(token)).expect("premise: the client resumes on M2");
    let sent = drain(&mut resumed, m2).await;
    assert!(sends(&sent, &older.stamp), "premise: the resumed stream is sent s': {sent:?}");
    let last = last_token(&sent);
    assert!(covers(&last, &u.stamp), "premise: the client's last token covers u");
    replayed(m2, std::slice::from_ref(&u));
    assert!(
        v(m2).as_deref() == Some("newer") && m2.arrival_of(&u.stamp).unwrap().is_some(),
        "premise: u won on M2 and took a new arrival"
    );

    let after = drain(&mut resumed, m2).await;

    assert!(
        matches!(
            after.first(),
            Some(ChangeEvent::Invalidate { reason: InvalidateReason::StateApplied })
        ),
        "CLAIM: the stream on M2 ends StateApplied in the repair's commit: {after:?}"
    );
    let again = open(m2, Some(last));
    assert!(
        expired(&again),
        "CLAIM: a resume on M2 with the client's last token is refused, 410: {}",
        describe(&again)
    );
}

/// NR-27 (ii), guard, V1's world (FS-13's route), `document`: a HEALTHY member that lags. P writes e1 (document 2), which
/// M1 takes; then a client's tail stream opens on M1 (its token comes to cover e1, which it was not shown) and is shown
/// Q's later write w of document 1. M2 takes w and not e1, and the client resumes there. Then e1 reaches M2 in a window.
/// Premises: the client's token covers e1; M2's witnessed vector does not claim e1, and claims w. CLAIMS: the stream goes
/// on (no invalidate), and e1 is sent.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_lagging_member_that_takes_a_covered_write_after_a_resume_sends_it_and_goes_on() {
    let (m, _dirs) = engines(5);
    let (a, p, q, m1, m2) = (&m[0], &m[1], &m[2], &m[3], &m[4]);
    a.create_collection_with_policy("shop", "orders", MergePolicy::Document, None).unwrap();
    a.insert(&orders(a), doc! { "_id": 1i64, "v": "made" }).unwrap();
    let made = served(a);
    for other in [p, q, m1, m2] {
        other.apply_batch(&made).unwrap();
    }
    later();
    p.insert(&orders(p), doc! { "_id": 2i64, "v": "e1" }).unwrap();
    let e1 = own(p).pop().unwrap();
    m1.apply_batch(std::slice::from_ref(&e1)).unwrap();
    let mut client = open(m1, None).expect("premise: the client's tail stream opens on M1");
    later();
    q.replace(&orders(q), &one(), doc! { "_id": 1i64, "v": "w" }, false).unwrap();
    let w = own(q).pop().unwrap();
    m1.apply_batch(std::slice::from_ref(&w)).unwrap();
    let token = token_of(&drain(&mut client, m1).await, &w.stamp);
    drop(client);
    assert!(
        token
            .issued
            .as_ref()
            .is_some_and(|issued| issued.delivered.get(e1.stamp.origin()) >= e1.stamp.hlc),
        "premise: the client's token covers e1"
    );
    m2.apply_batch(std::slice::from_ref(&w)).unwrap();
    assert!(
        !claims(m2, &e1.stamp) && claims(m2, &w.stamp),
        "premise: M2 lags: it does not claim e1, and claims w"
    );
    let mut resumed = open(m2, Some(token)).expect("premise: the client resumes on M2");
    let _ = drain(&mut resumed, m2).await;
    window(m2, std::slice::from_ref(&e1));

    let after = drain(&mut resumed, m2).await;

    assert!(!ends(&after), "CLAIM: the stream goes on: {after:?}");
    assert!(sends(&after, &e1.stamp), "CLAIM: e1 is sent: {after:?}");
}

/// NR-27 (iii), guard: AN OWED DELETE RAISES NO MARK. M0 inserts and deletes document 1; M1, which never held it, takes
/// M0's whole snapshot, so the delete lands as a bare tombstone and the last page's grant covers its stamp. A tail stream
/// opens on M1. Then the delete's own entry arrives, HAND-DELIVERED (said to be: no traced route brings it after the
/// grant), and is taken (docs.rs's `owed` branch): covered, it wins nothing. Premises: a bare tombstone, M1 claims the
/// delete and has no entry of it; then the entry is in M1's log. CLAIMS: the stream is not ended, and goes on to send a
/// later write.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_owed_delete_taken_after_its_bare_tombstone_ends_no_stream() {
    let (m, _dirs) = engines(2);
    let (m0, m1) = (&m[0], &m[1]);
    m0.create_collection_with_policy("shop", "orders", MergePolicy::Document, None).unwrap();
    m0.insert(&orders(m0), doc! { "_id": 1i64, "v": "made" }).unwrap();
    later();
    assert!(m0.delete(&orders(m0), &one()).unwrap(), "premise: M0 deletes document 1");
    let delete = own(m0).pop().unwrap();
    let mut progress = SnapshotProgress::whole_database();
    let mut pages_applied = 0;
    while !progress.is_complete() {
        let page = m0.snapshot_page(progress.after().cloned(), progress.scope()).unwrap();
        crate::test_pull::counted(
            &mut pages_applied,
            8,
            m1.apply_snapshot_page(m0.node_id(), &mut progress, &page).unwrap(),
        );
    }
    assert!(
        !live(m1) && !m1.has_oplog_entry(&delete.stamp).unwrap() && claims(m1, &delete.stamp),
        "premise: a bare tombstone, which the grant covers, and no entry of the delete"
    );
    let mut tail = open(m1, None).expect("premise: a tail stream opens on M1");
    m1.apply_batch(std::slice::from_ref(&delete)).unwrap();
    assert!(m1.has_oplog_entry(&delete.stamp).unwrap(), "premise: the owed delete is taken");
    later();
    m1.insert(&orders(m1), doc! { "_id": 2i64 }).unwrap();
    let after = own(m1).pop().unwrap();

    let events = drain(&mut tail, m1).await;

    assert!(
        !ends(&events),
        "CLAIM: the owed delete raises no mark: the stream is not ended: {events:?}"
    );
    assert!(sends(&events, &after.stamp), "CLAIM: it goes on, and sends a later write: {events:?}");
}

// -- NR-11: an own token after a restore, and after a rewind ---------------------------------------------------------------

/// NR-11 (a): N makes document 1, which P takes; N is backed up. A client's tail stream on N is shown N's write w2
/// (document 2) and leaves. P takes w2. N is restored from the backup, which predates w2. Premises: the restored N has a
/// new origin of the same node, and lacks w2; the token was issued by the old origin. CLAIMS: the resume on the restored
/// N waits, "not yet", naming N's own node (the old origin's: the same node, which reads strangely and is right); once w2
/// comes back in a window from P, the same token is served.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_own_token_after_a_restore_waits_for_what_it_was_shown() {
    let (m, _dirs) = engines(2);
    let (n, p) = (&m[0], &m[1]);
    n.create_collection_with_policy("shop", "orders", MergePolicy::Document, None).unwrap();
    n.insert(&orders(n), doc! { "_id": 1i64 }).unwrap();
    p.apply_batch(&served(n)).unwrap();
    let mut backup = Vec::new();
    n.backup_to(&mut backup, WalkScope::Request).unwrap();
    let old = n.origin();
    let mut client = open(n, None).expect("premise: the client's tail stream opens on N");
    later();
    n.insert(&orders(n), doc! { "_id": 2i64 }).unwrap();
    let w2 = own(n).pop().unwrap();
    let token = token_of(&drain(&mut client, n).await, &w2.stamp);
    drop(client);
    p.apply_batch(&served(n)).unwrap();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("kimmy.redb");
    crate::backup::restore(&path, &mut backup.as_slice()).unwrap();
    let restored = Engine::open(&path).unwrap();
    assert!(
        restored.origin() != old && restored.node_id() == n.node_id(),
        "premise: the restored N has a new origin of the same node"
    );
    assert!(!claims(&restored, &w2.stamp), "premise: the restored N lacks w2");
    assert_eq!(
        token.issued.as_ref().map(|issued| issued.by),
        Some(old),
        "premise: the token was issued by N's old origin"
    );

    let waiting = open(&restored, Some(token.clone()));

    assert_eq!(
        not_yet(&waiting),
        Some(vec![restored.node_id()]),
        "CLAIM: the restored N waits, naming its own node: {}",
        describe(&waiting)
    );
    window(&restored, &served(p));
    assert!(claims(&restored, &w2.stamp), "premise: w2 came back to the restored N");
    let served_now = open(&restored, Some(token));
    assert!(
        served_now.is_ok(),
        "CLAIM: w2 taken, the same token is served: {}",
        describe(&served_now)
    );
}

/// NR-11 (b): N writes w1 and w2; a client's tail stream on N is shown w2 and leaves. N is rewound to w1, which discards
/// w2, and reopened. Premises: the reopened N has a new origin and no entry of w2. CLAIM: the resume is refused, `410`
/// (the rewind's refusal, read before N1).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_own_token_whose_stamp_a_rewind_discarded_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("kimmy.redb");
    let (old, token, w2) = {
        let n = Engine::open(&path).unwrap();
        n.create_collection_with_policy("shop", "orders", MergePolicy::Document, None).unwrap();
        n.insert(&orders(&n), doc! { "_id": 1i64 }).unwrap();
        let w1 = own(&n).pop().unwrap();
        let mut client = open(&n, None).expect("premise: the client's tail stream opens on N");
        later();
        n.insert(&orders(&n), doc! { "_id": 2i64 }).unwrap();
        let w2 = own(&n).pop().unwrap();
        let token = token_of(&drain(&mut client, &n).await, &w2.stamp);
        drop(client);
        n.rewind_to(w1.stamp.hlc).unwrap();
        (n.origin(), token, w2)
    };
    // The rewind clears the epoch; the reopen mints the new one.
    let n = Engine::open(&path).unwrap();
    assert!(
        n.origin() != old && !n.has_oplog_entry(&w2.stamp).unwrap(),
        "premise: the reopened N has a new origin and no entry of w2"
    );

    let resumed = open(&n, Some(token));

    assert!(
        expired(&resumed),
        "CLAIM: the rewound N refuses the token, 410: {}",
        describe(&resumed)
    );
}
