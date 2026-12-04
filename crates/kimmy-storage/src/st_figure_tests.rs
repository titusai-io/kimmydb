//! Unit ST, pair 4d-1 ([MINE 33]; ST plan, draft 13e, 3.5.2 and 4.7): where a shown event has no record standing, H is
//! joined with the shown member's VERSION vector, and at each of this member's own origins (its past epochs included)
//! only up to the figure: the version vector as it would stand had the member appended no observation (A1). A page
//! advertises the sender's own origins the same way (A2). The figure is kept per origin, carried by a backup, read by a
//! restore and lowered by a rewind.
//!
//! "A delete with no record standing" is built as 4a's NR-6 (i) builds it: the delete under an open tail stream, its
//! tombstone collected before the stream reads it. Claims are written as what should hold; a failure at a "premise:"
//! line says nothing about the product.

use std::sync::Arc;

use bson::doc;
use kimmy_core::{CollectionId, DocId, Hlc, MergePolicy, NodeId, OpKind, OplogEntry, ResumeToken};
use redb::ReadableDatabase;

use crate::watch::{ChangeEvent, ChangeStream, WatchOptions, WatchScope};
use crate::{Engine, RetentionPolicy, SnapshotProgress, WalkScope};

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

/// What a peer is served of `from`: its observations are never in it.
fn served(from: &Engine) -> Vec<OplogEntry> {
    from.entries_for_peer(Hlc::ZERO, 10_000, WalkScope::Background).unwrap().entries
}

/// Every entry in `of`'s log, its observations among them.
fn logged(of: &Engine) -> Vec<OplogEntry> {
    of.read_arrival_from(0, 100_000).unwrap()
}

fn later() {
    std::thread::sleep(std::time::Duration::from_millis(5));
}

fn orders_id() -> CollectionId {
    CollectionId::derive("shop", "orders")
}

fn orders(e: &Engine) -> crate::CollectionMeta {
    e.get_collection("shop", "orders").unwrap()
}

fn x() -> DocId {
    DocId::Int64(1)
}

fn coll() -> WatchScope {
    WatchScope::Collection(orders_id())
}

fn open(e: &Engine, token: Option<ResumeToken>) -> crate::Result<ChangeStream> {
    e.watch(coll(), WatchOptions { resume_after: token, ..Default::default() })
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

fn last_token(events: &[ChangeEvent]) -> ResumeToken {
    events
        .iter()
        .rev()
        .find_map(|event| match event {
            ChangeEvent::Change { token, .. } => Some(token.clone()),
            ChangeEvent::Invalidate { .. } => None,
        })
        .expect("premise: the stream handed something")
}

/// The document stamps `events` handed, in order.
fn handed(events: &[ChangeEvent]) -> Vec<kimmy_core::Stamp> {
    events
        .iter()
        .filter_map(|event| match event {
            ChangeEvent::Change { entry, .. } if entry.kind.is_document() => Some(entry.stamp),
            _ => None,
        })
        .collect()
}

fn not_yet(outcome: &crate::Result<ChangeStream>) -> Option<Vec<NodeId>> {
    outcome.as_ref().err().and_then(crate::watch::not_yet_of)
}

/// H as the token carries it.
fn h_of(token: &ResumeToken) -> kimmy_core::VersionVector {
    token.issued.as_ref().and_then(|issued| issued.h.clone()).expect("premise: the token carries H")
}

/// `orders` (`field`) with a unique index on `email`, made on `n`, and document X; each of `others` takes them.
fn orders_with_a_unique_email(n: &Engine, others: &[&Engine]) {
    n.create_collection_with_policy("shop", "orders", MergePolicy::Field, None).unwrap();
    let email = crate::meta::IndexField { path: "email".into(), descending: false };
    n.create_index("shop", "orders", vec![email], true, Some("by_email".into())).unwrap();
    n.insert(&orders(n), doc! { "_id": 1i64, "email": "x@" }).unwrap();
    let made = served(n);
    for other in others {
        other.apply_batch(&made).unwrap();
    }
}

/// `n` deletes X under a tail stream, and the tombstone is collected, so no record of X stands on `n` (premise, read
/// raw). Answers the stream, not yet drained, and the delete's entry.
fn a_delete_with_no_record_standing(n: &Engine) -> (ChangeStream, OplogEntry) {
    let stream = open(n, None).expect("premise: the tail opens");
    assert!(n.delete(&orders(n), &x()).unwrap(), "premise: N deletes X");
    let deleted =
        served(n).into_iter().rfind(|e| e.kind == OpKind::Delete).expect("premise: the delete");
    later();
    n.collect_garbage_at(crate::physical_now_ms() + 3_600_000, RetentionPolicy::new(u64::MAX, 0))
        .unwrap();
    let key = crate::docs::doc_key(&x()).unwrap();
    let txn = n.db().begin_read().unwrap();
    let raw = txn
        .open_table(crate::tables::DOCS)
        .unwrap()
        .get((orders(n).id.0, key.as_slice()))
        .unwrap()
        .is_some();
    drop(txn);
    assert!(!raw, "premise: no record of X stands on N");
    (stream, deleted)
}

/// (v3) As [`a_delete_with_no_record_standing`], but the delete is made by `by` and taken by `n`, so that `n` writes
/// nothing of its own after it.
fn a_delete_by_another_with_no_record_standing(n: &Engine, by: &Engine) -> ChangeStream {
    let stream = open(n, None).expect("premise: the tail opens");
    assert!(by.delete(&orders(by), &x()).unwrap(), "premise: the other member deletes X");
    let deleted =
        served(by).into_iter().rfind(|e| e.kind == OpKind::Delete).expect("premise: the delete");
    n.apply_batch(std::slice::from_ref(&deleted)).unwrap();
    later();
    n.collect_garbage_at(crate::physical_now_ms() + 3_600_000, RetentionPolicy::new(u64::MAX, 0))
        .unwrap();
    let key = crate::docs::doc_key(&x()).unwrap();
    let txn = n.db().begin_read().unwrap();
    let raw = txn
        .open_table(crate::tables::DOCS)
        .unwrap()
        .get((orders(n).id.0, key.as_slice()))
        .unwrap()
        .is_some();
    drop(txn);
    assert!(!raw, "premise: no record of X stands on N");
    stream
}

/// `n` inserts document 3 under `email` "y@"; `p`, not having heard it, inserts document 2 under the same `email`;
/// `n` takes `p`'s insert, and appends a `UniqueViolation` of its own: its LAST entry. Answers the observation's entry.
fn an_observation_last(n: &Engine, p: &Engine) -> OplogEntry {
    later();
    n.insert(&orders(n), doc! { "_id": 3i64, "email": "y@" }).unwrap();
    later();
    p.insert(&orders(p), doc! { "_id": 2i64, "email": "y@" }).unwrap();
    let theirs: Vec<OplogEntry> = served(p)
        .into_iter()
        .filter(|e| e.stamp.node == p.node_id() && e.kind.is_document())
        .collect();
    n.apply_batch(&theirs).unwrap();
    let last = logged(n).pop().expect("premise: N's log");
    assert!(
        last.kind == OpKind::UniqueViolation && last.stamp.origin() == n.origin(),
        "premise: N's last entry is an observation of its own: {last:?}"
    );
    last
}

// -- NR-37: a wait on an observation (A1) -----------------------------------------------------------------------------

/// NR-37 (a): N's LAST entry is an observation (a `UniqueViolation`, which no window carries). The client is shown ON N
/// a delete with no record standing, after the observation. It resumes on M2, which has every write N's peers are
/// served and has not pulled N since (premises: M2's witnessed figure at N's origin is below the observation's stamp and
/// at or above N's last carried entry; M2 holds the rest of H). Served: the next thing sent is a further write made ON
/// M2.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_delete_shown_after_an_observation_is_served_where_every_write_is_held() {
    let (m, _dirs) = engines(3);
    let (n, p, m2) = (&m[0], &m[1], &m[2]);
    orders_with_a_unique_email(n, &[p, m2]);
    let (mut stream, _deleted) = a_delete_with_no_record_standing(n);
    let observation = an_observation_last(n, p);
    let last_carried = served(n).into_iter().rfind(|e| e.stamp.node == n.node_id()).unwrap();
    let events = drain(&mut stream, n).await;
    assert!(
        events.iter().filter_map(ChangeEvent::shown).any(|s| s.operation == "delete"),
        "premise: N shows the delete: {events:?}"
    );
    let token = last_token(&events);
    for from in [n, p] {
        m2.apply_batch(&served(from)).unwrap();
    }
    let witnessed = m2.witnessed_vector().unwrap().get(n.origin());
    assert!(
        witnessed < observation.stamp.hlc && witnessed >= last_carried.stamp.hlc,
        "premise: M2's witnessed figure at N's origin is below the observation and at N's last carried entry"
    );
    let h = h_of(&token);
    assert!(
        h.iter()
            .filter(|(origin, _)| *origin != n.origin())
            .all(|(origin, hlc)| { m2.witnessed_vector().unwrap().get(origin) >= hlc }),
        "premise: M2 holds the rest of H: {h:?}"
    );

    let resumed = open(m2, Some(token));

    assert_eq!(
        not_yet(&resumed),
        None,
        "CLAIM: served, not \"not yet\": {:?}",
        resumed.as_ref().err()
    );
    let mut resumed = resumed.expect("CLAIM: served");
    // What the replay owes first (the token's own entry, which its vector does not cover, among it) is drained and not
    // asserted: the claim is about what comes after it.
    drain(&mut resumed, m2).await;
    later();
    m2.insert(&orders(m2), doc! { "_id": 4i64, "email": "z@" }).unwrap();
    let mine = served(m2).into_iter().rfind(|e| e.stamp.node == m2.node_id()).unwrap();
    assert_eq!(
        handed(&drain(&mut resumed, m2).await),
        vec![mine.stamp],
        "CLAIM: the next thing sent is M2's further write"
    );
}

/// The resume on `m2` of a token shown on `n` with a delete with no record standing: the premises every NR-37 leg
/// asserts (at `old`, the origin N's observation was made under: M2's witnessed figure below the observation and at or
/// above `last_carried`; M2 holds the rest of H), then the CLAIM, served, and the next thing sent is M2's further write.
async fn served_on_m2(
    m2: &Engine,
    token: ResumeToken,
    old: kimmy_core::Origin,
    observation: &OplogEntry,
    last_carried: &OplogEntry,
) {
    let witnessed = m2.witnessed_vector().unwrap();
    assert!(
        witnessed.get(old) < observation.stamp.hlc && witnessed.get(old) >= last_carried.stamp.hlc,
        "premise: M2's witnessed figure at the observation's origin is below it and at N's last carried entry there"
    );
    let h = h_of(&token);
    assert!(
        h.iter()
            .filter(|(origin, _)| *origin != old)
            .all(|(origin, hlc)| witnessed.get(origin) >= hlc),
        "premise: M2 holds the rest of H: {h:?}"
    );

    let resumed = open(m2, Some(token));

    assert_eq!(
        not_yet(&resumed),
        None,
        "CLAIM: served, not \"not yet\": {:?}",
        resumed.as_ref().err()
    );
    let mut resumed = resumed.expect("CLAIM: served");
    // What the replay owes first (the token's own entry, which its vector does not cover, among it) is drained and not
    // asserted: the claim is about what comes after it.
    drain(&mut resumed, m2).await;
    later();
    m2.insert(&orders(m2), doc! { "_id": 9i64, "email": "m2@" }).unwrap();
    let mine = served(m2).into_iter().rfind(|e| e.stamp.node == m2.node_id()).unwrap();
    assert_eq!(
        handed(&drain(&mut resumed, m2).await),
        vec![mine.stamp],
        "CLAIM: the next thing sent is M2's further write"
    );
}

/// NR-37 (b): the same under an OLD origin. N is backed up AFTER its observation and restored BEFORE it shows the event
/// (premises: N's origin is new, its node the same; N's version figure at its OLD origin is the observation's stamp).
/// The same resume on M2, which has not pulled N since the observation: served.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_delete_shown_after_a_restore_over_an_observation_is_served_where_every_write_is_held() {
    let (m, _dirs) = engines(3);
    let (n, p, m2) = (&m[0], &m[1], &m[2]);
    orders_with_a_unique_email(n, &[p, m2]);
    let observation = an_observation_last(n, p);
    let old = n.origin();
    let last_carried = served(n).into_iter().rfind(|e| e.stamp.node == n.node_id()).unwrap();
    let mut backup = Vec::new();
    n.backup_to(&mut backup, WalkScope::Request).unwrap();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("kimmy.redb");
    crate::backup::restore(&path, &mut backup.as_slice()).unwrap();
    let restored = Engine::open(&path).unwrap();
    assert!(
        restored.origin() != old && restored.node_id() == n.node_id(),
        "premise: the restored N has a new origin of the same node"
    );
    assert_eq!(
        restored.version_vector().unwrap().get(old),
        observation.stamp.hlc,
        "premise: N's version figure at its old origin is the observation's stamp"
    );
    let (mut stream, _) = a_delete_with_no_record_standing(&restored);
    let events = drain(&mut stream, &restored).await;
    assert!(
        events.iter().filter_map(ChangeEvent::shown).any(|s| s.operation == "delete"),
        "premise: the restored N shows the delete: {events:?}"
    );
    let token = last_token(&events);
    for from in [&restored, &**p] {
        m2.apply_batch(&served(from)).unwrap();
    }

    served_on_m2(m2, token, old, &observation, &last_carried).await;
}

/// NR-37 (c): a REWIND lowers the figure. N's log holds an observation below a rewind's target and a real write of N's
/// above it, which the rewind removes, so the lowered vector comes to rest on the observation (premise, on the version
/// vector: it stands at the observation's stamp). N then shows the event. The same resume on M2, which has every write
/// N STILL HOLDS, never the removed one (premise: M2's witnessed figure at N's old origin is below the observation's
/// stamp, and at or above N's last carried entry that the rewind left): served.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_delete_shown_after_a_rewind_onto_an_observation_is_served_where_every_held_write_is_held()
 {
    let (n_dir, (p, p_dir), (m2, m2_dir)) = (tempfile::tempdir().unwrap(), engine(), engine());
    let n_path = n_dir.path().join("kimmy.redb");
    let (old, observation, last_carried, removed) = {
        let n = Engine::open(&n_path).unwrap();
        orders_with_a_unique_email(&n, &[&p, &m2]);
        let observation = an_observation_last(&n, &p);
        let last_carried = served(&n).into_iter().rfind(|e| e.stamp.node == n.node_id()).unwrap();
        later();
        n.insert(&orders(&n), doc! { "_id": 5i64, "email": "w@" }).unwrap();
        let removed = served(&n).into_iter().rfind(|e| e.stamp.node == n.node_id()).unwrap();
        assert!(removed.stamp.hlc > observation.stamp.hlc, "premise: w is above the observation");
        n.rewind_to(observation.stamp.hlc).unwrap();
        (n.origin(), observation, last_carried, removed)
    };
    // The rewind clears the epoch; the reopen mints the new one.
    let n = Engine::open(&n_path).unwrap();
    assert!(n.origin() != old, "premise: the reopened N writes under a new origin");
    assert!(logged(&n).iter().all(|e| e.stamp != removed.stamp), "premise: the rewind removed w");
    assert_eq!(
        n.version_vector().unwrap().get(old),
        observation.stamp.hlc,
        "premise: the lowered version vector rests on the observation at N's old origin"
    );
    let (mut stream, _) = a_delete_with_no_record_standing(&n);
    let events = drain(&mut stream, &n).await;
    assert!(
        events.iter().filter_map(ChangeEvent::shown).any(|s| s.operation == "delete"),
        "premise: N shows the delete: {events:?}"
    );
    let token = last_token(&events);
    for from in [&n, &p] {
        m2.apply_batch(&served(from)).unwrap();
    }
    assert!(
        m2.witnessed_vector().unwrap().get(old) < removed.stamp.hlc,
        "premise: M2 never took the removed write"
    );

    served_on_m2(&m2, token, old, &observation, &last_carried).await;
    drop((p_dir, m2_dir));
}

fn whole_snapshot(into: &Engine, from: &Engine) {
    let mut progress = SnapshotProgress::whole_database();
    let mut pages_applied = 0;
    while !progress.is_complete() {
        let page = from.snapshot_page(progress.after().cloned(), progress.scope()).unwrap();
        crate::test_pull::counted(
            &mut pages_applied,
            8,
            into.apply_snapshot_page(from.node_id(), &mut progress, &page).unwrap(),
        );
    }
}

/// `n` restored from a backup taken now, into `dir`: the restored engine.
fn restored_from_a_backup_of(n: &Engine, dir: &tempfile::TempDir) -> Engine {
    let mut backup = Vec::new();
    n.backup_to(&mut backup, WalkScope::Request).unwrap();
    let path = dir.path().join("kimmy.redb");
    crate::backup::restore(&path, &mut backup.as_slice()).unwrap();
    Engine::open(&path).unwrap()
}

// -- NR-38: the same through a joined member (A2) -------------------------------------------------------------------

/// The joiner `j` takes `n`'s whole snapshot while `n`'s last entry is an observation at `old`; `j` shows a delete with
/// no record standing; `t`, which has every write and has not pulled `n` since the observation (premise), serves the
/// resume. FIRST CLAIM: J's version figure at `old` is below the observation's stamp. SECOND CLAIM: served.
async fn joined_from(n: &Engine, p: &Engine, old: kimmy_core::Origin, observation: &OplogEntry) {
    let (m, _dirs) = engines(2);
    let (j, t) = (&m[0], &m[1]);
    whole_snapshot(j, n);
    let figure = j.version_vector().unwrap().get(old);
    assert!(
        figure < observation.stamp.hlc,
        "CLAIM: J's version figure at N's origin is below the observation's stamp: {figure:?} against {:?}",
        observation.stamp.hlc
    );
    let (mut stream, _) = a_delete_with_no_record_standing(j);
    let events = drain(&mut stream, j).await;
    assert!(
        events.iter().filter_map(ChangeEvent::shown).any(|s| s.operation == "delete"),
        "premise: J shows the delete: {events:?}"
    );
    let token = last_token(&events);
    for from in [n, p, &**j] {
        t.apply_batch(&served(from)).unwrap();
    }
    let witnessed = t.witnessed_vector().unwrap();
    assert!(
        witnessed.get(old) < observation.stamp.hlc,
        "premise: the third member's witnessed figure at N's origin is below the observation's stamp"
    );
    let h = h_of(&token);
    assert!(
        h.iter()
            .filter(|(origin, _)| *origin != old)
            .all(|(origin, hlc)| witnessed.get(origin) >= hlc),
        "premise: the third member holds the rest of H: {h:?}"
    );

    let resumed = open(t, Some(token));

    assert_eq!(
        not_yet(&resumed),
        None,
        "CLAIM: served, not \"not yet\": {:?}",
        resumed.as_ref().err()
    );
}

/// NR-38 (a): J joins from N by a snapshot taken while N's last entry is an observation; J shows a delete with no record
/// standing; a third member that has every write serves the resume.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_joiner_from_a_member_whose_last_entry_is_an_observation_does_not_stand_on_it() {
    let (m, _dirs) = engines(3);
    let (n, p, m2) = (&m[0], &m[1], &m[2]);
    orders_with_a_unique_email(n, &[p, m2]);
    let observation = an_observation_last(n, p);

    joined_from(n, p, n.origin(), &observation).await;
}

/// NR-38 (b): J joins from the RESTORED N of NR-37 (b): the same claims at N's OLD origin.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_joiner_from_a_restored_member_does_not_stand_on_its_old_origins_observation() {
    let (m, _dirs) = engines(3);
    let (n, p, m2) = (&m[0], &m[1], &m[2]);
    orders_with_a_unique_email(n, &[p, m2]);
    let observation = an_observation_last(n, p);
    let old = n.origin();
    let dir = tempfile::tempdir().unwrap();
    let restored = restored_from_a_backup_of(n, &dir);
    assert!(restored.origin() != old, "premise: the restored N has a new origin");

    joined_from(&restored, p, old, &observation).await;
}

// -- NR-39: the figure is never too low ([MINE 33]) -------------------------------------------------------------------

/// (v2) Before the backup, N's last entry is an observation (below w, which N makes after the backup), so that under the
/// cure a figure row stands at N's old origin, below its version vector, and the road that brings w back must move it.
/// Answers the figure as the backup will carry it: N's last carried entry of its own.
fn an_observation_before_the_backup(n: &Engine, p: &Engine) -> (OplogEntry, Hlc) {
    let observation = an_observation_last(n, p);
    let last_carried = served(n).into_iter().rfind(|e| e.stamp.node == n.node_id()).unwrap();
    (observation, last_carried.stamp.hlc)
}

/// (v2) The premise every NR-39 leg with an observation asserts, before its road runs: the restored N's version vector at
/// its old origin stands on the observation, so the figure stands below it.
fn the_figure_stands_below_the_vector(
    restored: &Engine,
    old: kimmy_core::Origin,
    observation: &OplogEntry,
) {
    assert_eq!(
        restored.version_vector().unwrap().get(old),
        observation.stamp.hlc,
        "premise: N's version vector at its origin stands on an observation (so the figure stands below it)"
    );
}

/// Deliver everything `from` holds to `into` as a window `into` pulled: in position.
fn deliver_in_window(into: &Engine, from: &Engine) {
    let window = from.entries_for_peer(Hlc::ZERO, 10_000, WalkScope::Background).unwrap();
    into.apply_peer_batch(
        &from.witnessed_vector().unwrap(),
        &window.entries,
        window.scanned_to,
        window.exhausted,
    )
    .unwrap();
}

/// N's next own write, `orders` document `id`: its entry.
fn a_write(n: &Engine, id: i64) -> OplogEntry {
    later();
    n.insert(&orders(n), doc! { "_id": id, "email": format!("{id}@") }).unwrap();
    served(n)
        .into_iter()
        .rfind(|e| e.stamp.node == n.node_id())
        .expect("premise: the write's entry")
}

/// The NR-39 tail. `n` (restored, or rewound and reopened) shows a delete with no record standing; M3 takes every write
/// `n` and `m` serve but `w` (premise: M3's witnessed figure at `old` is below `w`, and, where `as_restored` is given, at
/// or above it). CLAIM: "not yet", naming N's node, and nothing is sent; M3 takes `w`, and the same token is served.
async fn waits_for_w(
    n: &Engine,
    m: &Engine,
    m3: &Engine,
    old: kimmy_core::Origin,
    w: &OplogEntry,
    as_restored: Option<Hlc>,
    by: Option<&Engine>,
) {
    let mut stream = match by {
        Some(by) => a_delete_by_another_with_no_record_standing(n, by),
        None => a_delete_with_no_record_standing(n).0,
    };
    let events = drain(&mut stream, n).await;
    assert!(
        events.iter().filter_map(ChangeEvent::shown).any(|s| s.operation == "delete"),
        "premise: N shows the delete: {events:?}"
    );
    let token = last_token(&events);
    for from in [n, m] {
        let all_but_w: Vec<OplogEntry> =
            served(from).into_iter().filter(|e| e.stamp != w.stamp).collect();
        m3.apply_batch(&all_but_w).unwrap();
    }
    let witnessed = m3.witnessed_vector().unwrap().get(old);
    assert!(witnessed < w.stamp.hlc, "premise: M3's witnessed figure at the old origin is below w");
    if let Some(as_restored) = as_restored {
        assert!(
            witnessed >= as_restored,
            "premise: M3's witnessed figure at the old origin is at or above N's version figure as restored"
        );
    }

    let waiting = open(m3, Some(token.clone()));
    // `behind` names NODES, not origins: N's old origin and its new one are one node, so one entry is named.

    assert_eq!(
        not_yet(&waiting),
        Some(vec![n.node_id()]),
        "CLAIM: not yet, naming N's node: {:?}",
        waiting.as_ref().err()
    );
    m3.apply_batch(std::slice::from_ref(w)).unwrap();
    assert!(open(m3, Some(token)).is_ok(), "CLAIM: M3 takes w, and the same token is served");
}

/// NR-39 (a): TAKEN BACK BY A WINDOW. N is backed up; after it N makes w, and M takes w. N is restored (premises: N's
/// origin is new; N's version figure at its old origin is below w). N takes w back from M by a window (premise: the
/// figure reaches w). The client is shown on the restored N a delete with no record standing, and resumes on M3, which
/// lacks w.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_write_a_restored_member_takes_back_by_a_window_is_waited_for() {
    let (m, _dirs) = engines(4);
    let (n, mm, m3, p) = (&m[0], &m[1], &m[2], &m[3]);
    orders_with_a_unique_email(n, &[mm, m3, p]);
    let old = n.origin();
    let (observation, figure) = an_observation_before_the_backup(n, p);
    let mut backup = Vec::new();
    n.backup_to(&mut backup, WalkScope::Request).unwrap();
    let w = a_write(n, 6);
    mm.apply_batch(std::slice::from_ref(&w)).unwrap();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("kimmy.redb");
    crate::backup::restore(&path, &mut backup.as_slice()).unwrap();
    let restored = Engine::open(&path).unwrap();
    let as_restored = figure;
    assert!(
        restored.origin() != old && restored.version_vector().unwrap().get(old) < w.stamp.hlc,
        "premise: a new origin, below w at the old"
    );
    the_figure_stands_below_the_vector(&restored, old, &observation);
    deliver_in_window(&restored, mm);
    assert!(
        restored.version_vector().unwrap().get(old) >= w.stamp.hlc,
        "premise: the window took w back"
    );

    waits_for_w(&restored, mm, m3, old, &w, Some(as_restored), None).await;
}

/// NR-39 (b): BY A GRANT. w is the DELETE of a document INSERTED AFTER the backup too. N, restored, takes it by a WHOLE
/// snapshot pull from M, as a bare tombstone over nothing, which appends nothing (premises: N holds no entry of w or of
/// the insert; N's version figure at the old origin was below the insert before the pull and reaches w after it).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_delete_a_restored_member_takes_back_by_a_grant_is_waited_for() {
    let (m, _dirs) = engines(4);
    let (n, mm, m3, p) = (&m[0], &m[1], &m[2], &m[3]);
    orders_with_a_unique_email(n, &[mm, m3, p]);
    let old = n.origin();
    let (observation, figure) = an_observation_before_the_backup(n, p);
    let mut backup = Vec::new();
    n.backup_to(&mut backup, WalkScope::Request).unwrap();
    let inserted = a_write(n, 7);
    later();
    assert!(n.delete(&orders(n), &DocId::Int64(7)).unwrap(), "premise: N deletes document 7");
    let w = served(n).into_iter().rfind(|e| e.kind == OpKind::Delete).unwrap();
    mm.apply_batch(&[inserted.clone(), w.clone()]).unwrap();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("kimmy.redb");
    crate::backup::restore(&path, &mut backup.as_slice()).unwrap();
    let restored = Engine::open(&path).unwrap();
    let as_restored = figure;
    assert!(
        restored.version_vector().unwrap().get(old) < inserted.stamp.hlc,
        "premise: below the insert before the pull"
    );
    the_figure_stands_below_the_vector(&restored, old, &observation);
    whole_snapshot(&restored, mm);
    assert!(
        logged(&restored).iter().all(|e| e.stamp != w.stamp && e.stamp != inserted.stamp),
        "premise: the pull appended no entry of w or of the insert"
    );
    assert!(
        restored.version_vector().unwrap().get(old) >= w.stamp.hlc,
        "premise: the grant reaches w"
    );
    // M3 lacks the insert as well as w: it is a write of the old origin above the figure as restored.
    m3.apply_batch(std::slice::from_ref(&inserted)).unwrap();

    waits_for_w(&restored, mm, m3, old, &w, Some(as_restored), None).await;
}

/// The world of NR-39 (c) and (e): N makes w; M takes it; N's log then gets a later entry of ANOTHER origin, and a
/// retention pass on N takes w's entry (premises: no entry of N's origin at or above w is left in N's log; N's version
/// figure there is at or above w; M still holds w's entry). Answers w.
fn w_carried_past_retention(n: &Engine, mm: &Engine) -> OplogEntry {
    let w = a_write(n, 6);
    mm.apply_batch(std::slice::from_ref(&w)).unwrap();
    let theirs = a_write(mm, 8);
    n.apply_batch(std::slice::from_ref(&theirs)).unwrap();
    later();
    n.collect_garbage_at(crate::physical_now_ms() + 3_600_000, RetentionPolicy::new(0, u64::MAX))
        .unwrap();
    assert!(
        logged(n).iter().all(|e| e.stamp.origin() != w.stamp.origin() || e.stamp.hlc < w.stamp.hlc),
        "premise: retention took w's entry, and no entry of N's origin at or above it is left"
    );
    assert!(
        n.version_vector().unwrap().get(w.stamp.origin()) >= w.stamp.hlc,
        "premise: N's figure stays at w"
    );
    assert!(mm.has_oplog_entry(&w.stamp).unwrap(), "premise: M still holds w's entry");
    w
}

/// NR-39 (c): CARRIED. (c)'s world; N is then backed up and restored, and the client is shown on the restored N the
/// same event.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_write_retention_took_is_waited_for_after_a_restore() {
    let (m, _dirs) = engines(3);
    let (n, mm, m3) = (&m[0], &m[1], &m[2]);
    orders_with_a_unique_email(n, &[mm, m3]);
    let old = n.origin();
    let w = w_carried_past_retention(n, mm);
    let dir = tempfile::tempdir().unwrap();
    let restored = restored_from_a_backup_of(n, &dir);
    assert!(restored.origin() != old, "premise: a new origin");

    waits_for_w(&restored, mm, m3, old, &w, None, None).await;
}

/// NR-39 (d): A HELD MARK's RELEASE. As (a), but the restored N first takes w as STATE, by a one-collection page, which
/// grants nothing (premises: N's version figure is below w; w is marked held), and then by a window that carries it in
/// position (premise: the mark is gone).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_write_a_restored_member_held_and_then_took_in_position_is_waited_for() {
    let (m, _dirs) = engines(4);
    let (n, mm, m3, p) = (&m[0], &m[1], &m[2], &m[3]);
    // A `document` collection: a page appends its entries as state, which a `field` page does not.
    n.create_collection_with_policy("shop", "orders", MergePolicy::Document, None).unwrap();
    let email = crate::meta::IndexField { path: "email".into(), descending: false };
    n.create_index("shop", "orders", vec![email], true, Some("by_email".into())).unwrap();
    n.insert(&orders(n), doc! { "_id": 1i64, "email": "x@" }).unwrap();
    for other in [mm, m3, p] {
        other.apply_batch(&served(n)).unwrap();
    }
    let old = n.origin();
    let (observation, figure) = an_observation_before_the_backup(n, p);
    let mut backup = Vec::new();
    n.backup_to(&mut backup, WalkScope::Request).unwrap();
    let w = a_write(n, 6);
    mm.apply_batch(std::slice::from_ref(&w)).unwrap();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("kimmy.redb");
    crate::backup::restore(&path, &mut backup.as_slice()).unwrap();
    let restored = Engine::open(&path).unwrap();
    let as_restored = figure;
    the_figure_stands_below_the_vector(&restored, old, &observation);
    let mut progress = SnapshotProgress::of_collection(orders_id());
    let mut pages_applied = 0;
    while !progress.is_complete() {
        let page = mm.snapshot_page(progress.after().cloned(), progress.scope()).unwrap();
        crate::test_pull::counted(
            &mut pages_applied,
            8,
            restored.apply_snapshot_page(mm.node_id(), &mut progress, &page).unwrap(),
        );
    }
    assert!(
        restored.version_vector().unwrap().get(old) < w.stamp.hlc,
        "premise: the page granted nothing at the old origin: {:?} against {:?}",
        restored.version_vector().unwrap().get(old),
        w.stamp.hlc
    );
    assert!(
        restored.held_marks().unwrap() > 0,
        "premise: the page took w as state and marked it held"
    );
    deliver_in_window(&restored, mm);
    assert_eq!(restored.held_marks().unwrap(), 0, "premise: the window released the mark");

    waits_for_w(&restored, mm, m3, old, &w, Some(as_restored), None).await;
}

/// NR-39 (e): A REWIND KEEPS IT. (c)'s world with a rewind, to a target at or above w, in place of the backup and
/// restore (premise, said: what the rewind lowered).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_write_retention_took_is_waited_for_after_a_rewind_above_it() {
    let (n_dir, (mm, _mm_dir), (m3, _m3_dir)) = (tempfile::tempdir().unwrap(), engine(), engine());
    let n_path = n_dir.path().join("kimmy.redb");
    let (old, w) = {
        let n = Engine::open(&n_path).unwrap();
        orders_with_a_unique_email(&n, &[&mm, &m3]);
        let w = w_carried_past_retention(&n, &mm);
        n.rewind_to(w.stamp.hlc).unwrap();
        (n.origin(), w)
    };
    let n = Engine::open(&n_path).unwrap();
    assert!(n.origin() != old, "premise: the reopened N writes under a new origin");
    assert!(
        n.version_vector().unwrap().get(old) >= w.stamp.hlc,
        "premise: the rewind, to a target at or above w, lowered nothing below it"
    );

    waits_for_w(&n, &mm, &m3, old, &w, None, None).await;
}

// -- NR-6 (ii): a record whose state names no writer ([MINE 22]) -------------------------------------------------------

/// NR-6 (ii): `field`. M1 deletes X under a tail stream; its tombstone is then replaced, BY HAND (said to be: no healthy
/// writer of one is known), by one whose merge state names no writer (premises: the record a tombstone, its state's
/// vector empty). M1 sends `delete`; M2 holds the earlier H (nothing: the stream was new) and lacks the delete: "not
/// yet", naming M1.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_delete_over_a_record_whose_state_names_no_writer_waits_for_it() {
    let (m, _dirs) = engines(2);
    let (m1, m2) = (&m[0], &m[1]);
    orders_with_a_unique_email(m1, &[m2]);
    let mut stream = open(m1, None).expect("premise: the tail opens");
    assert!(m1.delete(&orders(m1), &x()).unwrap(), "premise: M1 deletes X");
    let deleted = served(m1).into_iter().rfind(|e| e.kind == OpKind::Delete).unwrap();
    let key = crate::docs::doc_key(&x()).unwrap();
    let mut planted = kimmy_core::DocRecord::field_tombstone(deleted.stamp, &x());
    planted.meta = Some(kimmy_core::merge_state::MergeState::default().encode_compact());
    m1.store_doc_record_for_test(&orders(m1), &x(), &planted);
    let txn = m1.db().begin_read().unwrap();
    let raw = txn
        .open_table(crate::tables::DOCS)
        .unwrap()
        .get((orders(m1).id.0, key.as_slice()))
        .unwrap();
    let record =
        crate::codec::decode_doc_record_with_meta(raw.expect("premise: a record stands").value())
            .unwrap();
    let state = crate::field_write::load(record.meta.as_deref()).unwrap();
    assert!(
        record.deleted && state.vv.is_empty(),
        "premise: a tombstone whose state's vector is empty"
    );
    drop(txn);
    let events = drain(&mut stream, m1).await;
    assert_eq!(
        events.iter().filter_map(ChangeEvent::shown).map(|s| s.operation).collect::<Vec<_>>(),
        vec!["delete"],
        "premise: M1 sends the delete"
    );
    let token = last_token(&events);
    assert!(
        m2.witnessed_vector().unwrap().get(m1.origin()) < deleted.stamp.hlc,
        "premise: M2 lacks the delete"
    );

    let resumed = open(m2, Some(token));

    assert_eq!(
        not_yet(&resumed),
        Some(vec![m1.node_id()]),
        "CLAIM: not yet, naming M1: {:?}",
        resumed.as_ref().err()
    );
}

// -- NR-7, the declined-drop leg: DDL processed and not appended -----------------------------------------------------

/// NR-7's declined-drop leg: B drops index `by_email` (stamp d), its last entry; then A, not having heard it, creates an
/// index of that name (c > d). The client is shown ON B a delete with no record standing, made before d. A takes B's
/// window and DECLINES d: it witnesses d and appends nothing (premises: A's `ddl_declined` counted d;
/// `version(A)[B] < H[B] = d <= witnessed(A)[B]`; A's witnessed vector covers the rest of H). Served, and the next thing
/// sent is a further write made ON A.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_resume_on_a_member_that_declined_the_last_ddl_it_witnessed_is_served() {
    let (m, _dirs) = engines(2);
    let (b, a) = (&m[0], &m[1]);
    b.create_collection_with_policy("shop", "orders", MergePolicy::Field, None).unwrap();
    b.insert(&orders(b), doc! { "_id": 1i64, "email": "x@" }).unwrap();
    a.apply_batch(&served(b)).unwrap();
    let (mut stream, _) = a_delete_with_no_record_standing(b);
    later();
    let dropped = b.drop_index_stamped("shop", "orders", "by_email").unwrap();
    let d = dropped.stamp.expect("premise: the drop is stamped");
    assert_eq!(logged(b).pop().map(|e| e.stamp), Some(d), "premise: the drop is B's last entry");
    later();
    let email = crate::meta::IndexField { path: "email".into(), descending: false };
    a.create_index("shop", "orders", vec![email], false, Some("by_email".into())).unwrap();
    let events = drain(&mut stream, b).await;
    assert!(
        events.iter().filter_map(ChangeEvent::shown).any(|s| s.operation == "delete"),
        "premise: B shows the delete: {events:?}"
    );
    let token = last_token(&events);
    let window = b.entries_for_peer(Hlc::ZERO, 10_000, WalkScope::Background).unwrap();
    let taken = a
        .apply_peer_batch(
            &b.witnessed_vector().unwrap(),
            &window.entries,
            window.scanned_to,
            window.exhausted,
        )
        .unwrap();
    assert_eq!(taken.ddl_declined, 1, "premise: A declined d and counted it: {taken:?}");
    let h = h_of(&token);
    let (version, witnessed) = (a.version_vector().unwrap(), a.witnessed_vector().unwrap());
    assert!(
        version.get(b.origin()) < d.hlc
            && h.get(b.origin()) == d.hlc
            && d.hlc <= witnessed.get(b.origin()),
        "premise: version(A)[B] < H[B] = d <= witnessed(A)[B]: {:?} {:?} {:?}",
        version.get(b.origin()),
        h.get(b.origin()),
        witnessed.get(b.origin())
    );
    assert!(witnessed.covers(&h), "premise: A's witnessed vector covers the rest of H");

    let resumed = open(a, Some(token));

    assert_eq!(
        not_yet(&resumed),
        None,
        "CLAIM: served, not \"not yet\": {:?}",
        resumed.as_ref().err()
    );
    let mut resumed = resumed.expect("CLAIM: served");
    // What the replay owes first is drained and not asserted: the claim is about what comes after it.
    drain(&mut resumed, a).await;
    later();
    a.insert(&orders(a), doc! { "_id": 4i64, "email": "a@" }).unwrap();
    let mine = served(a).into_iter().rfind(|e| e.stamp.node == a.node_id()).unwrap();
    assert_eq!(
        handed(&drain(&mut resumed, a).await),
        vec![mine.stamp],
        "CLAIM: the next thing sent is A's further write"
    );
}

/// The world of NR-39 (f) and (g) (v3; the tester's SHOULD on v2): N makes w; M takes it; then, after w, N appends an
/// OBSERVATION of its own (P inserts another document under w's `email`, and N takes it), its last entry; then an AGE
/// retention pass, at a time between w and P's insert, takes w's entry and keeps P's insert and the younger observation
/// above it (premises: w's entry gone, the observation and P's insert kept; N's version vector at its origin stands on
/// the observation; M still holds w's entry). Answers w.
fn w_under_a_kept_observation_past_retention(n: &Engine, mm: &Engine, p: &Engine) -> OplogEntry {
    let w = a_write(n, 6);
    mm.apply_batch(std::slice::from_ref(&w)).unwrap();
    std::thread::sleep(std::time::Duration::from_millis(60));
    p.insert(&orders(p), doc! { "_id": 20i64, "email": "6@" }).unwrap();
    let theirs: Vec<OplogEntry> = served(p)
        .into_iter()
        .filter(|e| e.stamp.node == p.node_id() && e.kind.is_document())
        .collect();
    n.apply_batch(&theirs).unwrap();
    let observation = logged(n).pop().expect("premise: N's log");
    assert!(
        observation.kind == OpKind::UniqueViolation
            && observation.stamp.origin() == w.stamp.origin(),
        "premise: N's last entry is an observation of its own, after w: {observation:?}"
    );
    // The cut is taken from w and P's insert, which is at least 60 ms after w, so it falls between them however late N
    // takes P's insert. A cut taken from the observation falls above P's insert when N takes it more than 60 ms late,
    // and retention then takes P's insert as well.
    let inserted = theirs.first().expect("premise: P's insert");
    let between = (w.stamp.hlc.wall_ms + inserted.stamp.hlc.wall_ms) / 2;
    n.collect_garbage_at(between, RetentionPolicy::new(0, u64::MAX)).unwrap();
    assert!(
        logged(n).iter().all(|e| e.stamp != w.stamp)
            && logged(n).iter().any(|e| e.stamp == observation.stamp),
        "premise: age retention took w's entry and kept the younger observation above it"
    );
    assert!(
        theirs.iter().all(|t| logged(n).iter().any(|e| e.stamp == t.stamp)),
        "premise: age retention kept P's insert, younger than the cut"
    );
    assert_eq!(
        n.version_vector().unwrap().get(w.stamp.origin()),
        observation.stamp.hlc,
        "premise: N's version vector at its origin stands on the observation"
    );
    assert!(mm.has_oplog_entry(&w.stamp).unwrap(), "premise: M still holds w's entry");
    w
}

/// NR-39 (f) (v3; the tester's SHOULD on v2): (f)'s world, then N is REOPENED with the open's walk of the log (the
/// rebuild an operator forces with `KIMMY_VERIFY_OPLOG_AT_OPEN=1`), which reads the kind of the rows it walks. The client
/// is shown on N a delete with no record standing, made by P (a reopen keeps N's origin, so a delete of N's own would be
/// a later write there, above w), and resumes on M3, which lacks w. The figure must stay at w: a figure
/// worked out from the log alone stands below it (w's entry is gone, the observation is not counted), and M3 would be
/// served without w.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_write_retention_took_under_a_kept_observation_is_waited_for_after_the_opens_walk() {
    let (n_dir, (mm, _mm_dir), (m3, _m3_dir), (p, _p_dir)) =
        (tempfile::tempdir().unwrap(), engine(), engine(), engine());
    let n_path = n_dir.path().join("kimmy.redb");
    let (w, verified_before) = {
        let n = Engine::open(&n_path).unwrap();
        orders_with_a_unique_email(&n, &[&mm, &m3, &p]);
        let w = w_under_a_kept_observation_past_retention(&n, &mm, &p);
        (w, n.version_vector_verified().unwrap())
    };
    let n = crate::verified::test_support::forcing(|| Engine::open(&n_path).unwrap());
    // (v4) Only the open's walk, a rewind and the open's arrival repair write that record; retention does not.
    let verified_after = n.version_vector_verified().unwrap();
    assert!(
        verified_after.is_some_and(|after| after.rows == logged(&n).len() as u64)
            && verified_after != verified_before,
        "premise: the reopen walked the log (its record is the walk's, of every row N holds): \
         {verified_before:?} then {verified_after:?}"
    );
    let old = w.stamp.origin();
    assert_eq!(n.origin(), old, "premise: a reopen keeps the origin");

    waits_for_w(&n, &mm, &m3, old, &w, None, Some(&p)).await;
}

/// NR-39 (g) (v3): (f)'s world, with a REWIND to a target at or above the observation in place of the walk at open, and
/// the reopen it needs (premise: the rewind lowered nothing below the observation). The figure must stay at w.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_write_retention_took_under_a_kept_observation_is_waited_for_after_a_rewind_above_it() {
    let (n_dir, (mm, _mm_dir), (m3, _m3_dir), (p, _p_dir)) =
        (tempfile::tempdir().unwrap(), engine(), engine(), engine());
    let n_path = n_dir.path().join("kimmy.redb");
    let (old, w) = {
        let n = Engine::open(&n_path).unwrap();
        orders_with_a_unique_email(&n, &[&mm, &m3, &p]);
        let w = w_under_a_kept_observation_past_retention(&n, &mm, &p);
        let top = n.version_vector().unwrap().get(w.stamp.origin());
        n.rewind_to(top).unwrap();
        (n.origin(), w)
    };
    let n = Engine::open(&n_path).unwrap();
    assert!(n.origin() != old, "premise: the reopened N writes under a new origin");
    assert!(
        n.version_vector().unwrap().get(old) > w.stamp.hlc,
        "premise: the rewind, to a target at or above the observation, lowered nothing below it"
    );

    waits_for_w(&n, &mm, &m3, old, &w, None, None).await;
}
