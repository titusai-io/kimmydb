//! Unit DV (DV plan, draft 5a): fault 20, a write that outlives its maker only as a snapshot page's state, comes to every
//! member through the divergence check, which compares a STALLED origin whole (D1). The rows the RUNNING LOOP drives:
//! DV-1 (the delete, equal counts), DV-2 (the update; (b) the lost insert, equal counts), DV-8 (repair off). Each sets
//! the stall time short (`ReplicationConfig::digest_stall`, read by nothing at the red) and runs B's loop against A, the
//! maker gone, past it. The world is the tester's probe's (80074eac), its helpers as in `dv_count_route_guard.rs`.
//! Claims are written as what should hold; a failure at a "premise:" line says nothing about the product.

use std::sync::Arc;
use std::time::Duration;

use bson::doc;
use kimmy_cluster::transport::{serve_with, sync_once};
use kimmy_core::{CollectionId, DocId, Hlc, MergePolicy, OpKind, Stamp};
use kimmy_storage::{CollectionMeta, Engine, SnapshotProgress, WalkScope};
use tokio::net::TcpListener;

const SECRET: &str = "a-shared-cluster-secret";
/// The document the maker deletes (DELETE form).
const GONE: i64 = 1;
/// The document the maker updates (UPDATE form).
const CHANGED: i64 = 2;
/// A document nobody touches again, so that a comparison of the collection has something equal in it.
const STILL: i64 = 5;
/// The document only A holds, in leg (b), so that the counts are equal.
const COMPENSATES: i64 = 9;

struct Member {
    engine: Arc<Engine>,
    addr: std::net::SocketAddr,
    serving: tokio::task::JoinHandle<()>,
    _dir: tempfile::TempDir,
}

async fn member() -> Member {
    let dir = tempfile::tempdir().unwrap();
    let engine = Arc::new(Engine::open(&dir.path().join("kimmy.redb")).unwrap());
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let tls = Arc::new(kimmy_cluster::tls::ClusterTls::new().expect("cluster TLS"));
    let serving = tokio::spawn(serve_with(
        Arc::clone(&engine),
        listener,
        SECRET.to_string(),
        None,
        None,
        None,
        tls,
        None,
    ));
    Member { engine, addr, serving, _dir: dir }
}

fn later() {
    std::thread::sleep(Duration::from_millis(5));
}

fn orders(e: &Engine) -> CollectionMeta {
    e.get_collection("shop", "orders").unwrap()
}

/// The `v` of document `id`, or `None` where no live document stands.
fn value(e: &Engine, id: i64) -> Option<String> {
    e.get(&orders(e), &DocId::Int64(id)).unwrap().map(|d| d.get_str("v").unwrap_or("?").to_string())
}

fn witnessed_of(e: &Engine, write: &Stamp) -> Hlc {
    e.witnessed_vector().unwrap().get(write.origin())
}

/// The stamp of the newest entry of `kind` for document `id` in the member's log.
fn stamp_of(e: &Engine, kind: OpKind, id: i64) -> Stamp {
    e.entries_for_peer(Hlc::ZERO, 100_000, WalkScope::Background)
        .unwrap()
        .entries
        .into_iter()
        .filter(|x| x.kind == kind && x.doc_id == Some(DocId::Int64(id)))
        .map(|x| x.stamp)
        .max()
        .expect("premise: the write is logged where it was made")
}

/// The transport's own pull, until `to` has witnessed all that `from` can serve.
async fn pull(to: &Member, from: &Member) {
    for _ in 0..20 {
        let theirs = from.engine.version_vector().unwrap();
        if to.engine.witnessed_vector().unwrap().behind(&theirs).is_none() {
            return;
        }
        sync_once(&to.engine, from.addr, SECRET, None).await.expect("premise: a pull");
    }
    panic!("premise: the pull reaches the sender's tail");
}

#[derive(Clone, Copy, PartialEq)]
enum Form {
    /// DV-11's and DV-6's world (unequal counts); built in their own file.
    #[allow(dead_code)]
    Delete,
    /// (this probe's leg (b)) The delete, and a compensating document W inserts that only A takes, by the same page:
    /// the two members' counts of the collection are EQUAL.
    DeleteEqual,
    Update,
}

struct World {
    w: Member,
    a: Member,
    b: Member,
    id: CollectionId,
    /// The maker's write that only A takes, and only by a page.
    write: Stamp,
}

/// W writes; B holds what stood before; A takes W's snapshot of the collection.
async fn world(form: Form) -> World {
    let (w, a, b) = (member().await, member().await, member().await);
    w.engine.create_collection_with_policy("shop", "orders", MergePolicy::Document, None).unwrap();
    let on_w = orders(&w.engine);
    let id = on_w.id;
    w.engine.insert(&on_w, doc! { "_id": STILL, "v": "still" }).unwrap();
    if form == Form::Update {
        w.engine.insert(&on_w, doc! { "_id": CHANGED, "v": "old" }).unwrap();
    }
    pull(&a, &w).await;
    pull(&b, &w).await;
    if form != Form::Update {
        // Only B takes the insert: A must hold nothing of the document when the delete reaches it.
        later();
        w.engine.insert(&on_w, doc! { "_id": GONE, "v": "here" }).unwrap();
        pull(&b, &w).await;
        assert_eq!(value(&b.engine, GONE).as_deref(), Some("here"), "premise: B holds it");
    }
    if form == Form::DeleteEqual {
        // The compensating document: after B's last pull, so only A takes it, by the page below.
        later();
        w.engine.insert(&on_w, doc! { "_id": COMPENSATES, "v": "on A only" }).unwrap();
    }
    later();
    let write = match form {
        Form::Delete | Form::DeleteEqual => {
            assert!(w.engine.delete(&on_w, &DocId::Int64(GONE)).unwrap(), "premise: W deletes");
            stamp_of(&w.engine, OpKind::Delete, GONE)
        }
        Form::Update => {
            w.engine
                .replace(&on_w, &DocId::Int64(CHANGED), doc! { "_id": CHANGED, "v": "new" }, false)
                .unwrap();
            w.engine
                .entries_for_peer(Hlc::ZERO, 100_000, WalkScope::Background)
                .unwrap()
                .entries
                .into_iter()
                .filter(|x| x.doc_id == Some(DocId::Int64(CHANGED)))
                .map(|x| x.stamp)
                .max()
                .expect("premise: W logs the update")
        }
    };

    // A takes W's snapshot of the one collection, page by page, by hand.
    let mut progress = SnapshotProgress::of_collection(id);
    let mut pages = 0;
    while !progress.is_complete() {
        let page = w.engine.snapshot_page(progress.after().cloned(), progress.scope()).unwrap();
        a.engine
            .apply_snapshot_page(w.engine.node_id(), &mut progress, &page)
            .expect("premise: A takes the page");
        pages += 1;
        assert!(pages < 8, "premise: the pull ends");
    }

    assert!(witnessed_of(&a.engine, &write) < write.hlc, "premise: A's vector does not cover it");
    assert!(witnessed_of(&b.engine, &write) < write.hlc, "premise: nor does B's");
    match form {
        Form::Delete | Form::DeleteEqual => {
            let page = a.engine.snapshot_page(None, Some(id)).unwrap();
            assert!(
                page.deleted_documents.iter().any(|t| t.stamp == write),
                "premise: A stores the delete's tombstone: {:?}",
                page.deleted_documents.iter().map(|t| t.stamp).collect::<Vec<_>>()
            );
            assert!(
                !a.engine.has_oplog_entry(&write).unwrap(),
                "premise: A holds it with no entry (bare)"
            );
            assert_eq!(value(&a.engine, GONE), None, "premise: A holds no live document");
            assert_eq!(value(&b.engine, GONE).as_deref(), Some("here"), "premise: B holds it");
        }
        Form::Update => {
            assert_eq!(value(&a.engine, CHANGED).as_deref(), Some("new"), "premise: A took it");
            assert!(a.engine.has_oplog_entry(&write).unwrap(), "premise: with an entry on A");
            assert_eq!(value(&b.engine, CHANGED).as_deref(), Some("old"), "premise: B has not");
        }
    }
    World { w, a, b, id, write }
}

/// The maker is gone for good.
fn lose_the_maker(w: Member) {
    w.serving.abort();
    drop(w);
}

/// The stall time the rows give: short, so that each row's bounded run is well past it (and far inside 10 minutes).
const STALL: Duration = Duration::from_secs(1);

/// What B's loop reported, summed over its run.
#[derive(Debug, Default)]
struct Seen {
    rounds: usize,
    digest_divergent: usize,
    planned: Vec<(kimmy_core::NodeId, CollectionId, kimmy_cluster::Repair)>,
    /// Each digest ask B sent, in order (the round report's record).
    asks: Vec<kimmy_storage::DigestAsk>,
}

/// Run B's replication loop against A alone (the stall `STALL`, the document repair `repair`) until `done` or `limit`.
async fn run_b(
    b: &Member,
    a: &Member,
    repair: bool,
    limit: Duration,
    done: impl Fn() -> bool,
) -> Seen {
    run_b_stalled(b, a, repair, STALL, limit, done).await
}

/// `run_b` with the stall time `stall`.
async fn run_b_stalled(
    b: &Member,
    a: &Member,
    repair: bool,
    stall: Duration,
    limit: Duration,
    done: impl Fn() -> bool,
) -> Seen {
    use kimmy_cluster::{ReplicationConfig, RoundReport, SeedSource, replicate};
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<RoundReport>();
    let mut config =
        ReplicationConfig::new(vec![SeedSource::Static(vec![a.addr])], SECRET.into(), b.addr);
    config.sync_interval = Duration::from_millis(100);
    config.discovery_interval = Duration::from_millis(100);
    config.divergence_repair = repair;
    config.digest_stall = stall;
    config.on_round = Some(Arc::new(move |report| {
        let _ = tx.send(report);
    }));
    let looping = tokio::spawn(replicate(Arc::clone(&b.engine), config));
    let deadline = tokio::time::Instant::now() + limit;
    let mut seen = Seen::default();
    while tokio::time::Instant::now() < deadline {
        match tokio::time::timeout_at(deadline, rx.recv()).await {
            Ok(Some(report)) => {
                seen.rounds += 1;
                seen.digest_divergent =
                    seen.digest_divergent.max(report.digest_divergent_collections);
                seen.planned.extend(report.repairs_planned);
                seen.asks.extend(report.digest_asks.into_iter().map(|(_, ask)| ask));
            }
            _ => break,
        }
        if done() {
            break;
        }
    }
    looping.abort();
    seen
}

/// B's contacts with A, by hand, with the probe of `id`, until the digest check says something of the collection (the
/// first contact learns that A answers digests): what it said.
async fn probe_once(
    b: &Member,
    a: &Member,
    id: CollectionId,
) -> Option<kimmy_storage::DigestOutcome> {
    let mut stalls = kimmy_cluster::PeerStalls::new();
    for _ in 0..4 {
        let (mine_at, mine_count) = b.engine.count_probe_reading(id).unwrap();
        let probe =
            kimmy_cluster::transport::DivergenceProbe { id, mine_count, mine_at: Some(mine_at) };
        let outcome = kimmy_cluster::transport::sync_once_with(
            &b.engine,
            a.addr,
            SECRET,
            Some(probe),
            &mut stalls,
        )
        .await
        .expect("premise: a contact");
        let said = outcome.digest.and_then(|round| {
            round.verdicts.into_iter().find(|v| v.collection == id).map(|v| v.outcome)
        });
        if said.is_some() {
            return said;
        }
    }
    None
}

fn count_of(e: &Engine) -> u64 {
    e.count(&orders(e), WalkScope::Request).unwrap()
}

/// A takes B's window once, after the maker is lost, as A's own loop would (changed vs e43c61c9, the manager's ruling).
/// B pulled the maker's insert and A never did, so B's version figure at the maker's origin stood above the plain
/// figure: an entry B can still put in a window, which is lag (D1-a (3)), and with B's loop alone it stood there for
/// good. PREMISES, asserted first: A holds no live document (its tombstone kept); neither side's version figure at o is
/// above the plain figure.
async fn a_takes_bs_window(a: &Member, b: &Member, o: kimmy_core::Origin) {
    pull(a, b).await;
    assert_eq!(
        value(&a.engine, GONE),
        None,
        "premise: A holds no live document (its tombstone kept)"
    );
    let plain = plain_at(&a.engine, &b.engine, o);
    assert!(
        a.engine.version_vector().unwrap().get(o) <= plain
            && b.engine.version_vector().unwrap().get(o) <= plain,
        "premise: neither side's version figure at o is above the plain figure"
    );
}

/// DV-1, the delete in the EQUAL-COUNTS world (draft 5: re-cut; probe-cand20-count-loop leg (b), measured RED at the
/// base). The maker lost, A takes B's window once (`a_takes_bs_window`, with its premises). PREMISES: B holds the
/// document; the compensating document is on A only; the counts are equal; before the stall time B's probe of A answers
/// `deferred BareTombstone`. After the stall time, B's loop, the document repair on. CLAIMS: B holds no such document,
/// and B's log has an entry of the delete.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn dv1_a_delete_only_a_page_carried_comes_to_the_member_that_lacks_it() {
    let World { w, a, b, id, write } = world(Form::DeleteEqual).await;
    lose_the_maker(w);
    a_takes_bs_window(&a, &b, write.origin()).await;
    assert_eq!(value(&b.engine, GONE).as_deref(), Some("here"), "premise: B holds the document");
    assert!(
        value(&a.engine, COMPENSATES).is_some() && value(&b.engine, COMPENSATES).is_none(),
        "premise: the compensating document is on A only"
    );
    assert_eq!(count_of(&a.engine), count_of(&b.engine), "premise: the counts are equal");
    let before = probe_once(&b, &a, id).await;
    assert!(
        matches!(
            before,
            Some(kimmy_storage::DigestOutcome::Deferred(kimmy_storage::Defer::BareTombstone))
        ),
        "premise: before the stall time B's probe of A answers deferred BareTombstone: {before:?}"
    );

    run_b(&b, &a, true, Duration::from_secs(40), || value(&b.engine, GONE).is_none()).await;

    assert_eq!(value(&b.engine, GONE), None, "CLAIM: B holds no such document");
    assert!(
        b.engine.has_oplog_entry(&write).unwrap(),
        "CLAIM: and B's log has an entry of the delete"
    );
}

/// DV-2 (a), the update. PREMISE: before the stall time B's probe of A answers `compared equal=true`. B's loop, the
/// document repair on. CLAIM: B holds A's document.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn dv2_an_update_only_a_page_carried_comes_to_the_member_that_lacks_it() {
    let World { w, a, b, id, write: _ } = world(Form::Update).await;
    lose_the_maker(w);
    let before = probe_once(&b, &a, id).await;
    assert!(
        matches!(before, Some(kimmy_storage::DigestOutcome::Compared { equal: true, .. })),
        "premise: before the stall time B's probe of A answers compared equal=true: {before:?}"
    );

    run_b(&b, &a, true, Duration::from_secs(40), || {
        value(&b.engine, CHANGED).as_deref() == Some("new")
    })
    .await;

    assert_eq!(value(&b.engine, CHANGED).as_deref(), Some("new"), "CLAIM: B holds A's document");
}

/// DV-2 (b), the lost INSERT. W inserts a document B never had, which only A takes, by the page; B holds one document of
/// its own that A has not (so the counts are EQUAL and the count half plans nothing: measured, an unequal count mends
/// through it at the base). PREMISES: A holds the insert, B does not; the counts are equal; both members' tombstone
/// horizons are present and below the insert's stamp. B's loop, the document repair on. CLAIM: B holds the document.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn dv2b_a_lost_insert_only_a_page_carried_comes_to_the_member_that_lacks_it() {
    const NEW: i64 = 3;
    const B_ONLY: i64 = 8;
    let (w, a, b) = (member().await, member().await, member().await);
    w.engine.create_collection_with_policy("shop", "orders", MergePolicy::Document, None).unwrap();
    let on_w = orders(&w.engine);
    let id = on_w.id;
    w.engine.insert(&on_w, doc! { "_id": STILL, "v": "still" }).unwrap();
    pull(&a, &w).await;
    pull(&b, &w).await;
    later();
    w.engine.insert(&on_w, doc! { "_id": NEW, "v": "new" }).unwrap();
    let insert = stamp_of(&w.engine, OpKind::Insert, NEW);
    let mut progress = SnapshotProgress::of_collection(id);
    while !progress.is_complete() {
        let page = w.engine.snapshot_page(progress.after().cloned(), progress.scope()).unwrap();
        a.engine
            .apply_snapshot_page(w.engine.node_id(), &mut progress, &page)
            .expect("premise: A takes the page");
    }
    lose_the_maker(w);
    b.engine.insert(&orders(&b.engine), doc! { "_id": B_ONLY, "v": "on B only" }).unwrap();
    assert!(
        value(&a.engine, NEW).is_some() && value(&b.engine, NEW).is_none(),
        "premise: A holds the insert, B not"
    );
    assert_eq!(count_of(&a.engine), count_of(&b.engine), "premise: the counts are equal");
    let (ha, hb) = (a.engine.tombstone_horizon().unwrap(), b.engine.tombstone_horizon().unwrap());
    assert!(
        ha.is_some_and(|h| h < insert.hlc) && hb.is_some_and(|h| h < insert.hlc),
        "premise: both tombstone horizons present and below the insert ({ha:?}, {hb:?}, {:?})",
        insert.hlc
    );

    run_b(&b, &a, true, Duration::from_secs(40), || value(&b.engine, NEW).is_some()).await;

    assert_eq!(value(&b.engine, NEW).as_deref(), Some("new"), "CLAIM: B holds the document");
}

/// DV-8, repair off: DV-2's world with `divergence_repair` off. CLAIMS: the finding is confirmed and counted (the
/// round's digest finding); B's document is unchanged.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn dv8_with_repair_off_the_finding_is_confirmed_and_nothing_is_changed() {
    let World { w, a, b, id: _, write: _ } = world(Form::Update).await;
    lose_the_maker(w);
    assert_eq!(
        value(&b.engine, CHANGED).as_deref(),
        Some("old"),
        "premise: B holds the older document"
    );

    let seen = run_b(&b, &a, false, Duration::from_secs(20), || false).await;

    assert!(seen.digest_divergent >= 1, "CLAIM: the finding is confirmed and counted: {seen:?}");
    assert_eq!(
        value(&b.engine, CHANGED).as_deref(),
        Some("old"),
        "CLAIM: B's document is unchanged"
    );
}

/// The PLAIN figure at `origin`: the min of the two members' witnessed vectors, read FROM THE MEMBERS (the d3 SHOULD).
fn plain_at(a: &Engine, b: &Engine, origin: kimmy_core::Origin) -> Hlc {
    a.witnessed_vector().unwrap().get(origin).min(b.witnessed_vector().unwrap().get(origin))
}

/// Whether `ask`'s cut is RAISED at `origin`: above the plain figure there.
fn raised(ask: &kimmy_storage::DigestAsk, origin: kimmy_core::Origin, plain: Hlc) -> bool {
    ask.cut.get(origin) > plain
}

/// One contact of B with A by hand, with the probe of `id` and B's own `PeerStalls` kept across contacts (the stall's
/// state lives there): what the digest check said of the collection, if anything.
async fn probe_with(
    b: &Member,
    a: &Member,
    id: CollectionId,
    stalls: &mut kimmy_cluster::PeerStalls,
) -> Option<kimmy_storage::DigestOutcome> {
    let (mine_at, mine_count) = b.engine.count_probe_reading(id).unwrap();
    let probe =
        kimmy_cluster::transport::DivergenceProbe { id, mine_count, mine_at: Some(mine_at) };
    let outcome =
        kimmy_cluster::transport::sync_once_with(&b.engine, a.addr, SECRET, Some(probe), stalls)
            .await
            .expect("premise: a contact");
    outcome.digest.and_then(|round| {
        round.verdicts.into_iter().find(|v| v.collection == id).map(|v| v.outcome)
    })
}

/// DV-3, the lacker learns of it: DV-2's world with ONLY B probing (premise: B holds no record above the cut at the
/// maker's origin). B's loop, the document repair on. CLAIMS (read from the asks): a probe after the stall time is
/// RAISED at the maker's origin; THE SECOND PROBE AFTER IT IS STILL RAISED; then B holds A's document.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn dv3_the_member_that_lacks_the_write_raises_the_cut_from_the_answer() {
    let World { w, a, b, id: _, write } = world(Form::Update).await;
    lose_the_maker(w);
    let o = write.origin();
    let plain = plain_at(&a.engine, &b.engine, o);
    assert!(
        b.engine.version_vector().unwrap().get(o) <= plain,
        "premise: B holds no record above the cut at o"
    );

    let seen = run_b(&b, &a, true, Duration::from_secs(40), || {
        value(&b.engine, CHANGED).as_deref() == Some("new")
    })
    .await;

    let first = seen.asks.iter().position(|ask| raised(ask, o, plain)).unwrap_or_else(|| {
        panic!("CLAIM: a probe after the stall time is raised at o: {} asks", seen.asks.len())
    });
    assert!(
        seen.asks.get(first + 2).is_some_and(|ask| raised(ask, o, plain)),
        "CLAIM: the second probe after the first raised one is still raised"
    );
    assert_eq!(
        value(&b.engine, CHANGED).as_deref(),
        Some("new"),
        "CLAIM: then B holds A's document"
    );
}

/// DV-5, not before the time: DV-2's world, every probe INSIDE the stall time (a stall far longer than the run; premise:
/// three or more probes). CLAIMS: no probe is raised at the maker's origin; no digest finding; no repair planned.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn dv5_nothing_is_raised_before_the_stall_time() {
    let World { w, a, b, id: _, write } = world(Form::Update).await;
    lose_the_maker(w);
    let o = write.origin();
    let plain = plain_at(&a.engine, &b.engine, o);

    let seen =
        run_b_stalled(&b, &a, true, Duration::from_secs(600), Duration::from_secs(6), || false)
            .await;

    assert!(seen.asks.len() >= 3, "premise: three or more probes: {}", seen.asks.len());
    assert!(seen.asks.iter().all(|ask| !raised(ask, o, plain)), "CLAIM: no probe is raised at o");
    assert_eq!(seen.digest_divergent, 0, "CLAIM: no digest finding");
    assert!(seen.planned.is_empty(), "CLAIM: no repair planned: {:?}", seen.planned);
}

/// DV-6, compared again: DV-11's world (UNEQUAL counts; the d5 review's SHOULD), the maker lost and A taking B's window
/// once (`a_takes_bs_window`, with its premises), after the COUNT half has mended B. PREMISE: B holds no document and
/// the delete's entry. Then B's probes of A, kept in one `PeerStalls` with the short
/// stall, past it. CLAIM: the collection is `compared equal=true`, not deferred. Then B writes a document of the
/// collection, A takes it by a window and covers it (premise), and A loses it by hand. CLAIM: the next two probes of A
/// find it (`compared equal=false`, twice).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn dv6_a_stalled_origin_is_compared_again_after_the_repair() {
    let World { w, a, b, id, write } = world(Form::Delete).await;
    lose_the_maker(w);
    a_takes_bs_window(&a, &b, write.origin()).await;
    run_b(&b, &a, false, Duration::from_secs(40), || {
        value(&b.engine, GONE).is_none() && b.engine.has_oplog_entry(&write).unwrap()
    })
    .await;
    assert!(
        value(&b.engine, GONE).is_none() && b.engine.has_oplog_entry(&write).unwrap(),
        "premise: the count half mended B (no document, the delete's entry)"
    );
    let mut stalls = kimmy_cluster::PeerStalls::new();
    stalls.set_digest_stall(STALL);
    let started = std::time::Instant::now();
    while started.elapsed() < STALL * 3 {
        probe_with(&b, &a, id, &mut stalls).await;
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    let after = probe_with(&b, &a, id, &mut stalls).await;
    assert!(
        matches!(after, Some(kimmy_storage::DigestOutcome::Compared { equal: true, .. })),
        "CLAIM: compared equal=true, not deferred: {after:?}"
    );

    const LOST: i64 = 30;
    b.engine.insert(&orders(&b.engine), doc! { "_id": LOST, "v": "B's" }).unwrap();
    let wrote = stamp_of(&b.engine, OpKind::Insert, LOST);
    pull(&a, &b).await;
    assert!(
        value(&a.engine, LOST).is_some()
            && a.engine.witnessed_vector().unwrap().get(wrote.origin()) >= wrote.hlc,
        "premise: A took B's write by a window and covers it"
    );
    a.engine.store_doc_record_for_test(
        &orders(&a.engine),
        &DocId::Int64(LOST),
        &kimmy_core::DocRecord::tombstone(Stamp::new(Hlc::new(1, 0), wrote.node, wrote.epoch)),
    );
    assert!(value(&a.engine, LOST).is_none(), "premise: A lost it by hand");
    let first = probe_with(&b, &a, id, &mut stalls).await;
    let second = probe_with(&b, &a, id, &mut stalls).await;
    assert!(
        matches!(first, Some(kimmy_storage::DigestOutcome::Compared { equal: false, .. }))
            && matches!(second, Some(kimmy_storage::DigestOutcome::Compared { equal: false, .. })),
        "CLAIM: the next two probes of A find it: {first:?}, {second:?}"
    );
}

/// DV-7 (a), a quiet origin: a converged pair, quiet over more than the stall time (premise: no side holds a record
/// above the cut at the maker's origin). CLAIM: every ask's cut is the plain one at that origin. (A guard: trivially
/// GREEN at the red.)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn dv7a_a_quiet_origin_is_not_raised() {
    let (w, a, b) = (member().await, member().await, member().await);
    w.engine.create_collection_with_policy("shop", "orders", MergePolicy::Document, None).unwrap();
    w.engine.insert(&orders(&w.engine), doc! { "_id": STILL, "v": "still" }).unwrap();
    let o = stamp_of(&w.engine, OpKind::Insert, STILL).origin();
    pull(&a, &w).await;
    pull(&b, &w).await;
    lose_the_maker(w);
    let plain = plain_at(&a.engine, &b.engine, o);
    assert!(
        a.engine.version_vector().unwrap().get(o) <= plain
            && b.engine.version_vector().unwrap().get(o) <= plain,
        "premise: no side holds a record above the cut at o"
    );

    let seen = run_b(&b, &a, true, STALL * 5, || false).await;

    assert!(!seen.asks.is_empty(), "premise: B probed");
    assert!(
        seen.asks.iter().all(|ask| !raised(ask, o, plain)),
        "CLAIM: every ask's cut is the plain one at o"
    );
}

/// `entry` taken by `to` as a peer's window of ONE entry, hand-driven (the transport's own pull runs to the sender's
/// tail): its vector rises to the entry, and no further.
fn window_of_one(to: &Engine, entry: &kimmy_core::OplogEntry) {
    let mut theirs = kimmy_core::VersionVector::default();
    theirs.observe(entry.stamp);
    to.apply_peer_batch(&theirs, std::slice::from_ref(entry), entry.stamp.hlc, true).unwrap();
}

/// `of`'s own entries above `above` at its own origin, in stamp order.
fn own_entries_above(of: &Engine, above: Hlc) -> Vec<kimmy_core::OplogEntry> {
    let origin = of.origin();
    let mut out: Vec<_> = of
        .entries_for_peer(Hlc::ZERO, 100_000, WalkScope::Background)
        .unwrap()
        .entries
        .into_iter()
        .filter(|e| e.stamp.origin() == origin && e.stamp.hlc > above)
        .collect();
    out.sort_by_key(|e| e.stamp);
    out
}

/// What a row's hand-driven probes saw: per probe, the plain figure at o read from the members just before it, the
/// cut at o of each ask it sent, and the digest check's word on the collection.
#[derive(Debug, Default)]
struct Probes {
    seen: Vec<(Hlc, Vec<Hlc>, Option<kimmy_storage::DigestOutcome>)>,
}

impl Probes {
    async fn probe(
        &mut self,
        b: &Member,
        a: &Member,
        id: CollectionId,
        o: kimmy_core::Origin,
        stalls: &mut kimmy_cluster::PeerStalls,
    ) {
        let plain = plain_at(&a.engine, &b.engine, o);
        let said = probe_with(b, a, id, stalls).await;
        let (asks, _) = stalls.take_recorded();
        self.seen.push((plain, asks.iter().map(|(_, ask)| ask.cut.get(o)).collect(), said));
    }
    /// Every ask made at the plain cut at o (never raised above it).
    fn all_plain(&self) -> bool {
        self.seen.iter().all(|(plain, cuts, _)| cuts.iter().all(|cut| cut <= plain))
    }
    /// No finding: never two `compared equal=false` in a row.
    fn no_finding(&self) -> bool {
        !self.seen.windows(2).any(|pair| {
            pair.iter().all(|(_, _, said)| {
                matches!(said, Some(kimmy_storage::DigestOutcome::Compared { equal: false, .. }))
            })
        })
    }
}

fn recording_stalls() -> kimmy_cluster::PeerStalls {
    let mut stalls = kimmy_cluster::PeerStalls::new();
    stalls.set_digest_stall(STALL);
    stalls.record(true);
    stalls
}

/// DV-4, a cut that MOVES is not stalled (draft 3's MUST). A takes a page from the LIVE maker holding writes far ahead;
/// then, between one probe and the next, A AND B EACH take the maker's next write by a window of one, over more than the
/// stall time. PREMISES, asserted at each probe, first (the plain figure, read from the members): the cut at o rose;
/// neither side's version figure at o is above it; A holds records above it. CLAIMS: every probe is made at the plain
/// cut (read from the asks), and no finding. (A guard: trivially GREEN at the red.)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn dv4_a_cut_that_moves_is_not_stalled() {
    let (w, a, b) = (member().await, member().await, member().await);
    w.engine.create_collection_with_policy("shop", "orders", MergePolicy::Document, None).unwrap();
    let on_w = orders(&w.engine);
    let id = on_w.id;
    w.engine.insert(&on_w, doc! { "_id": STILL, "v": "still" }).unwrap();
    pull(&a, &w).await;
    pull(&b, &w).await;
    let o = w.engine.origin();
    let start = plain_at(&a.engine, &b.engine, o);
    for i in 0..60i64 {
        later();
        w.engine.insert(&on_w, doc! { "_id": 100 + i, "v": "ahead" }).unwrap();
    }
    let ahead = own_entries_above(&w.engine, start);
    let top = ahead.last().unwrap().stamp.hlc;
    let mut progress = SnapshotProgress::of_collection(id);
    while !progress.is_complete() {
        let page = w.engine.snapshot_page(progress.after().cloned(), progress.scope()).unwrap();
        a.engine
            .apply_snapshot_page(w.engine.node_id(), &mut progress, &page)
            .expect("premise: A takes the page");
    }
    let mut stalls = recording_stalls();
    let mut probes = Probes::default();
    let started = std::time::Instant::now();
    let mut last = start;
    for entry in &ahead {
        if started.elapsed() > STALL * 3 {
            break;
        }
        window_of_one(&a.engine, entry);
        window_of_one(&b.engine, entry);
        let plain = plain_at(&a.engine, &b.engine, o);
        assert!(plain > last, "premise: the cut at o rose");
        last = plain;
        assert!(
            a.engine.version_vector().unwrap().get(o) <= plain
                && b.engine.version_vector().unwrap().get(o) <= plain,
            "premise: neither side's version figure at o is above the plain figure"
        );
        assert!(top > plain, "premise: A holds records above it");
        probes.probe(&b, &a, id, o, &mut stalls).await;
        tokio::time::sleep(Duration::from_millis(250)).await;
    }

    assert!(started.elapsed() > STALL, "premise: the run is longer than the stall time");
    assert!(probes.all_plain(), "CLAIM: every probe is made at the plain cut: {probes:?}");
    assert!(probes.no_finding(), "CLAIM: no finding: {probes:?}");
}

/// DV-7 (b), a quiet origin wakes. A converged pair, quiet over more than the stall time (B probing A throughout, so
/// the stall's count has run); then the maker writes, and A holds the write AS A PAGE's STATE (a one-collection page
/// from the live maker; B has not had it). PREMISES, first: neither side's version figure at o is above the plain
/// figure; B's cut figure at o unmoved. Two probes, both before any window brings it. CLAIMS: both `compared
/// equal=true`, the asks' cut plain, no finding. (A guard: trivially GREEN at the red.)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn dv7b_a_quiet_origin_that_wakes_is_not_stalled_at_once() {
    let (w, a, b) = (member().await, member().await, member().await);
    w.engine.create_collection_with_policy("shop", "orders", MergePolicy::Document, None).unwrap();
    let on_w = orders(&w.engine);
    let id = on_w.id;
    w.engine.insert(&on_w, doc! { "_id": STILL, "v": "still" }).unwrap();
    pull(&a, &w).await;
    pull(&b, &w).await;
    let o = w.engine.origin();
    let quiet = plain_at(&a.engine, &b.engine, o);
    let mut stalls = recording_stalls();
    let started = std::time::Instant::now();
    while started.elapsed() < STALL * 2 {
        probe_with(&b, &a, id, &mut stalls).await;
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
    stalls.take_recorded();
    later();
    w.engine.insert(&on_w, doc! { "_id": 50, "v": "woke" }).unwrap();
    let mut progress = SnapshotProgress::of_collection(id);
    while !progress.is_complete() {
        let page = w.engine.snapshot_page(progress.after().cloned(), progress.scope()).unwrap();
        a.engine
            .apply_snapshot_page(w.engine.node_id(), &mut progress, &page)
            .expect("premise: A takes the page");
    }
    assert!(
        value(&a.engine, 50).is_some() && value(&b.engine, 50).is_none(),
        "premise: A holds the write, B not"
    );
    let mut probes = Probes::default();
    for _ in 0..2 {
        let plain = plain_at(&a.engine, &b.engine, o);
        assert!(
            a.engine.version_vector().unwrap().get(o) <= plain
                && b.engine.version_vector().unwrap().get(o) <= plain,
            "premise: neither side's version figure at o is above the plain figure"
        );
        assert_eq!(plain, quiet, "premise: B's cut figure at o unmoved");
        probes.probe(&b, &a, id, o, &mut stalls).await;
    }

    assert!(
        probes.seen.iter().all(|(_, _, said)| matches!(
            said,
            Some(kimmy_storage::DigestOutcome::Compared { equal: true, .. })
        )),
        "CLAIM: both compared equal=true: {probes:?}"
    );
    assert!(probes.all_plain(), "CLAIM: the asks' cut plain: {probes:?}");
    assert!(probes.no_finding(), "CLAIM: no finding: {probes:?}");
}
