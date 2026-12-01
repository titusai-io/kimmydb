//! Unit DV (DV plan, draft 5a): fault 20, a write that outlives its maker only as a snapshot page's state, comes to every
//! member through the divergence check, which compares a STALLED origin whole (D1). The rows the RUNNING LOOP drives:
//! DV-1 (the delete, equal counts), DV-2 (the update; (b) the lost insert, equal counts), DV-3, DV-5, DV-7 (a), DV-8
//! (repair off). Each sets the stall time short (`ReplicationConfig::digest_stall`, read by nothing at the red, live at
//! the cure) and runs B's loop against A, the maker gone, past it. The world is the tester's probe's (80074eac), its
//! helpers as in `dv_count_route_guard.rs`. At the cure every stall-dependent row is sized by CONTACTS (the manager's
//! no-timing condition): the stall's passing is counted from the asks in the recorder ([`AskClock`]), and a wall-clock
//! bound is only a hang guard that decides no CLAIM. The hand-driven rows (DV-4, DV-6, DV-7 (b), DV-9, DV-10) are said
//! to be.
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

/// The stall time the rows give: short, so that each row's run is well past it (and far inside 10 minutes).
const STALL: Duration = Duration::from_secs(1);

/// (the manager's no-timing condition, at the cure) How many contacts a row runs PAST THE STALL, counted by the asks in
/// the recorder: the stall has elapsed once the recorder holds at least [`kimmy_cluster::transport::STALL_PROBES`] asks
/// and the newest came at least the stall time after the first. Under the cure the raise comes at the first or second
/// such contact; a build that never raises is judged after these many, however fast or slow the machine runs.
const PAST_THE_STALL: usize = 12;

/// The same bound in ROUNDS (B's contacts with A), from the round at which the recorder first showed the stall elapsed:
/// a build whose raised asks never go out (a send that fails records no ask) is judged after these many contacts.
const ROUNDS_PAST_THE_STALL: usize = 60;

/// How many hand-driven contacts a row makes past the stall (as [`PAST_THE_STALL`] counts them): a raise comes at the
/// first, and a finding takes two mismatches after it.
const PAST_THE_STALL_BY_HAND: usize = 4;

/// A wall-clock bound kept ONLY as a hang guard: a run that reaches it panics as one, and decides no CLAIM.
const HANG_GUARD: Duration = Duration::from_secs(300);

/// When each recorded ask was seen, from the first: the stall's passing, counted through the recorder.
#[derive(Debug, Default)]
struct AskClock {
    first: Option<std::time::Instant>,
    /// Per ask, the time since the first ask it was seen at.
    at: Vec<Duration>,
}

impl AskClock {
    /// `asks` more asks taken from the recorder, now.
    fn saw(&mut self, asks: usize) {
        let now = std::time::Instant::now();
        let first = *self.first.get_or_insert(now);
        self.at.extend(std::iter::repeat_n(now - first, asks));
    }
    /// How many asks came after the stall had elapsed (the third ask or later, the stall time after the first).
    fn past_the_stall(&self, stall: Duration) -> usize {
        let probes = kimmy_cluster::transport::STALL_PROBES as usize;
        self.at.iter().enumerate().filter(|(i, at)| *i + 1 > probes && **at >= stall).count()
    }
    /// Whether the recorder shows the stall elapsed: at least three asks, the newest the stall time after the first.
    fn stall_elapsed(&self, stall: Duration) -> bool {
        self.past_the_stall(stall) > 0
    }
}

/// What B's loop reported, summed over its run.
#[derive(Debug, Default)]
struct Seen {
    /// The stall time the loop's config held, read back from it before the loop took it.
    stall: Duration,
    rounds: usize,
    digest_divergent: usize,
    planned: Vec<(kimmy_core::NodeId, CollectionId, kimmy_cluster::Repair)>,
    /// Each digest ask B sent, in order (the round report's record).
    asks: Vec<kimmy_storage::DigestAsk>,
    clock: AskClock,
    /// The round at which the recorder first showed the stall elapsed.
    stall_round: Option<usize>,
}

impl Seen {
    /// The PREMISES every stall-dependent row asserts of its loop: the short setting is the one in the loop's config,
    /// and the recorder shows the stall elapsed.
    fn assert_past_the_stall(&self) {
        assert_eq!(self.stall, STALL, "premise: the short setting is the one in the loop's config");
        assert!(
            self.clock.stall_elapsed(STALL),
            "premise: the recorder shows the stall time elapsed over at least three asks: {:?}",
            self.clock
        );
    }
}

/// How long a loop runs: [`PAST_THE_STALL`] asks or [`ROUNDS_PAST_THE_STALL`] rounds past the stall, whichever comes
/// first; a number of asks in all; or (a run with no stall in it) a number of rounds.
#[derive(Clone, Copy, Debug)]
enum Run {
    PastTheStall,
    Asks(usize),
    Rounds(usize),
}

/// Run B's replication loop against A alone (the stall `STALL`, the document repair `repair`) until `done` or `run`.
async fn run_b(
    b: &Member,
    a: &Member,
    repair: bool,
    run: Run,
    done: impl Fn(&Seen) -> bool,
) -> Seen {
    run_b_stalled(b, a, repair, STALL, run, done).await
}

/// `run_b` with the stall time `stall`.
async fn run_b_stalled(
    b: &Member,
    a: &Member,
    repair: bool,
    stall: Duration,
    run: Run,
    done: impl Fn(&Seen) -> bool,
) -> Seen {
    use kimmy_cluster::{ReplicationConfig, RoundReport, SeedSource, replicate};
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<RoundReport>();
    let mut config =
        ReplicationConfig::new(vec![SeedSource::Static(vec![a.addr])], SECRET.into(), b.addr);
    config.sync_interval = Duration::from_millis(100);
    config.discovery_interval = Duration::from_millis(100);
    config.record_rounds_for_tests = true;
    config.divergence_repair = repair;
    config.digest_stall = stall;
    config.on_round = Some(Arc::new(move |report| {
        let _ = tx.send(report);
    }));
    let mut seen = Seen { stall: config.digest_stall, ..Seen::default() };
    let looping = tokio::spawn(replicate(Arc::clone(&b.engine), config));
    let guard = tokio::time::Instant::now() + HANG_GUARD;
    loop {
        let Ok(Some(report)) = tokio::time::timeout_at(guard, rx.recv()).await else {
            looping.abort();
            panic!("hang guard (decides no CLAIM): the run outlasted {HANG_GUARD:?}: {seen:?}");
        };
        seen.rounds += 1;
        seen.digest_divergent = seen.digest_divergent.max(report.digest_divergent_collections);
        seen.planned.extend(report.repairs_planned);
        seen.clock.saw(report.digest_asks.len());
        seen.asks.extend(report.digest_asks.into_iter().map(|(_, ask)| ask));
        if seen.stall_round.is_none() && seen.clock.stall_elapsed(stall) {
            seen.stall_round = Some(seen.rounds);
        }
        let ran = match run {
            Run::PastTheStall => {
                seen.clock.past_the_stall(stall) >= PAST_THE_STALL
                    || seen.stall_round.is_some_and(|at| seen.rounds - at >= ROUNDS_PAST_THE_STALL)
            }
            Run::Asks(n) => seen.asks.len() >= n,
            Run::Rounds(n) => seen.rounds >= n,
        };
        if done(&seen) || ran {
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

    let seen = run_b(&b, &a, true, Run::PastTheStall, |_| value(&b.engine, GONE).is_none()).await;
    seen.assert_past_the_stall();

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

    let seen = run_b(&b, &a, true, Run::PastTheStall, |_| {
        value(&b.engine, CHANGED).as_deref() == Some("new")
    })
    .await;
    seen.assert_past_the_stall();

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

    let seen = run_b(&b, &a, true, Run::PastTheStall, |_| value(&b.engine, NEW).is_some()).await;
    seen.assert_past_the_stall();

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

    let seen = run_b(&b, &a, false, Run::PastTheStall, |seen| seen.digest_divergent >= 1).await;
    seen.assert_past_the_stall();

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

/// One hand-driven contact (`probe_with`), its asks taken from the recorder onto `clock`.
async fn probe_counted(
    b: &Member,
    a: &Member,
    id: CollectionId,
    stalls: &mut kimmy_cluster::PeerStalls,
    clock: &mut AskClock,
) -> Option<kimmy_storage::DigestOutcome> {
    let said = probe_with(b, a, id, stalls).await;
    let (asks, _) = stalls.take_recorded();
    clock.saw(asks.len());
    said
}

/// Hand-driven contacts until the recorder shows the stall elapsed and `past` asks after it (the manager's no-timing
/// condition). The short sleep between them paces the contacts and decides nothing; [`HANG_GUARD`] bounds the whole.
async fn probe_past_the_stall(
    b: &Member,
    a: &Member,
    id: CollectionId,
    stalls: &mut kimmy_cluster::PeerStalls,
    clock: &mut AskClock,
    past: usize,
) {
    let guard = std::time::Instant::now() + HANG_GUARD;
    while clock.past_the_stall(STALL) < past {
        assert!(std::time::Instant::now() < guard, "hang guard (decides no CLAIM): {clock:?}");
        probe_counted(b, a, id, stalls, clock).await;
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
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

    // Until B holds A's document with two asks recorded after the first raised one, or PAST_THE_STALL asks past it.
    let seen = run_b(&b, &a, true, Run::PastTheStall, |seen| {
        value(&b.engine, CHANGED).as_deref() == Some("new")
            && seen
                .asks
                .iter()
                .position(|ask| raised(ask, o, plain))
                .is_some_and(|first| seen.asks.len() > first + 2)
    })
    .await;
    seen.assert_past_the_stall();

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

    let seen = run_b_stalled(&b, &a, true, Duration::from_secs(600), Run::Asks(8), |_| false).await;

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
    // The COUNT half's repair: no stall in it, so its run is sized by rounds.
    run_b(&b, &a, false, Run::Rounds(400), |_| {
        value(&b.engine, GONE).is_none() && b.engine.has_oplog_entry(&write).unwrap()
    })
    .await;
    assert!(
        value(&b.engine, GONE).is_none() && b.engine.has_oplog_entry(&write).unwrap(),
        "premise: the count half mended B (no document, the delete's entry)"
    );
    let mut stalls = recording_stalls();
    let mut clock = AskClock::default();
    probe_past_the_stall(&b, &a, id, &mut stalls, &mut clock, PAST_THE_STALL_BY_HAND).await;
    let after = probe_counted(&b, &a, id, &mut stalls, &mut clock).await;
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
    // The record alone moves nothing the probe reads: the kept digest row still holds the document's term. Take it out,
    // so that the row agrees with A's records, as a member that lost the document would hold it.
    let key = kimmy_core::keyenc::encode(&DocId::Int64(LOST).to_bson()).unwrap();
    a.engine
        .corrupt_digest_row_for_test(id, kimmy_storage::live_digest::term(&key, &wrote))
        .unwrap();
    assert!(value(&a.engine, LOST).is_none(), "premise: A lost it by hand");
    let first = probe_counted(&b, &a, id, &mut stalls, &mut clock).await;
    let second = probe_counted(&b, &a, id, &mut stalls, &mut clock).await;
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

    let seen = run_b(&b, &a, true, Run::PastTheStall, |_| false).await;
    seen.assert_past_the_stall();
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
    clock: AskClock,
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
        self.clock.saw(asks.len());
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
    let mut last = start;
    for entry in &ahead {
        if probes.clock.past_the_stall(STALL) >= PAST_THE_STALL_BY_HAND {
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
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    assert!(
        probes.clock.past_the_stall(STALL) >= PAST_THE_STALL_BY_HAND,
        "premise: the maker's writes outlast the stall by {PAST_THE_STALL_BY_HAND} contacts (the recorder): {:?}",
        probes.clock
    );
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
    let mut clock = AskClock::default();
    probe_past_the_stall(&b, &a, id, &mut stalls, &mut clock, PAST_THE_STALL_BY_HAND).await;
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

/// DV-4 (i'), a catch-up whose figure stands still: THE MIRROR (the manager's ruling at the cure; leg (i) as first worded
/// cannot be made of real contacts, since a contact pulls and a moving member's probe is held back by ADR-168's gate).
/// The maker writes an UPDATE that only B takes, as an ENTRY by a window of one; A, whose loop is not running, does not;
/// the maker is lost; the counts are equal. B's hand-driven probes of A, past the stall by contacts. PREMISES at each
/// probe, first (from the members): the plain figure at o unmoved; B's version figure at o above it; B holds a record
/// above it. CLAIMS: every ask is made at the plain cut at o, and no finding. (A guard: cure-only.)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn dv4i_a_catch_up_whose_figure_stands_still_is_not_stalled() {
    let (w, a, b) = (member().await, member().await, member().await);
    w.engine.create_collection_with_policy("shop", "orders", MergePolicy::Document, None).unwrap();
    let on_w = orders(&w.engine);
    let id = on_w.id;
    w.engine.insert(&on_w, doc! { "_id": STILL, "v": "still" }).unwrap();
    w.engine.insert(&on_w, doc! { "_id": CHANGED, "v": "old" }).unwrap();
    pull(&a, &w).await;
    pull(&b, &w).await;
    let o = w.engine.origin();
    let start = plain_at(&a.engine, &b.engine, o);
    later();
    w.engine
        .replace(&on_w, &DocId::Int64(CHANGED), doc! { "_id": CHANGED, "v": "new" }, false)
        .unwrap();
    let update = own_entries_above(&w.engine, start).pop().expect("premise: the maker logs it");
    lose_the_maker(w);
    window_of_one(&b.engine, &update);
    assert_eq!(count_of(&a.engine), count_of(&b.engine), "premise: the counts are equal");

    let mut stalls = recording_stalls();
    let mut probes = Probes::default();
    let guard = std::time::Instant::now() + HANG_GUARD;
    while probes.clock.past_the_stall(STALL) < PAST_THE_STALL_BY_HAND {
        assert!(std::time::Instant::now() < guard, "hang guard (decides no CLAIM): {probes:?}");
        let plain = plain_at(&a.engine, &b.engine, o);
        assert_eq!(plain, start, "premise: the plain figure at o unmoved");
        assert!(
            b.engine.version_vector().unwrap().get(o) > plain,
            "premise: B's version figure at o above it"
        );
        assert!(
            update.stamp.hlc > plain && value(&b.engine, CHANGED).as_deref() == Some("new"),
            "premise: B holds a record above it"
        );
        probes.probe(&b, &a, id, o, &mut stalls).await;
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    assert!(probes.all_plain(), "CLAIM: every ask is made at the plain cut at o: {probes:?}");
    assert!(probes.no_finding(), "CLAIM: no finding: {probes:?}");
}

/// DV-9, a write during a raised comparison (cure-only: its world IS the raise). DV-6's world, equal once the count half
/// has mended B; before it is lost, the maker writes one more document of the collection, which neither member takes, and
/// its page of the collection is kept. The storage split by hand, the raise passed INTO `digest_plan` at the maker's
/// origin: B's plan; the page lands on B; A's answer; B's comparison. PREMISES: the record the page hands B is at the
/// raised origin; B's kept row's digest changed. CLAIM: the collection is DEFERRED `Moved`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn dv9_a_write_during_a_raised_comparison_defers_the_collection() {
    const LATE: i64 = 40;
    let World { w, a, b, id, write } = world(Form::Delete).await;
    let o = write.origin();
    later();
    w.engine.insert(&orders(&w.engine), doc! { "_id": LATE, "v": "M's" }).unwrap();
    let late = stamp_of(&w.engine, OpKind::Insert, LATE);
    let page = w.engine.snapshot_page(None, Some(id)).unwrap();
    let maker = w.engine.node_id();
    lose_the_maker(w);
    a_takes_bs_window(&a, &b, o).await;
    run_b(&b, &a, false, Run::Rounds(400), |_| {
        value(&b.engine, GONE).is_none() && b.engine.has_oplog_entry(&write).unwrap()
    })
    .await;
    assert!(
        value(&b.engine, GONE).is_none() && b.engine.has_oplog_entry(&write).unwrap(),
        "premise: the count half mended B (no document, the delete's entry)"
    );

    let budget = kimmy_storage::ScanBudget::default();
    let raise = std::collections::BTreeSet::from([o]);
    let plan =
        b.engine.digest_plan(&a.engine.witnessed_vector().unwrap(), None, &raise, budget).unwrap();
    let before = b.engine.digest_row(id).unwrap().unwrap_or_default().digest;
    b.engine
        .apply_snapshot_page(maker, &mut SnapshotProgress::of_collection(id), &page)
        .expect("premise: the page lands on B");
    assert!(
        late.origin() == o && value(&b.engine, LATE).is_some(),
        "premise: the record the page hands B is at the raised origin"
    );
    assert_ne!(
        b.engine.digest_row(id).unwrap().unwrap_or_default().digest,
        before,
        "premise: B's kept row's digest changed"
    );
    let reply = a.engine.digest_answer(&plan.ask, budget).unwrap().expect("premise: A answers");
    let verdicts = b.engine.digest_compare(&plan, &reply, budget).unwrap();

    let said = verdicts.iter().find(|v| v.collection == id).map(|v| v.outcome);
    assert_eq!(
        said,
        Some(kimmy_storage::DigestOutcome::Deferred(kimmy_storage::Defer::Moved)),
        "CLAIM: the collection is deferred Moved"
    );
}

/// DV-10, a raise ends (cure-only: its world IS the raise). DV-2's world; before it is lost, the maker writes once more,
/// an entry at o neither member takes, kept. B's hand-driven probes of A, past the stall by contacts, until one is raised
/// at o (premise, read from the ask: DV-3's CLAIM). Then A takes the kept entry by a window of one (the maker heard
/// again, hand-driven; premise: A's version figure at o is above the plain figure). CLAIM: the SECOND probe after the
/// window, the one after the first whose answer says so, is made at the plain cut at o.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn dv10_a_raise_ends_when_a_version_figure_rises_above_the_cut() {
    let World { w, a, b, id, write } = world(Form::Update).await;
    let o = write.origin();
    later();
    w.engine
        .replace(
            &orders(&w.engine),
            &DocId::Int64(CHANGED),
            doc! { "_id": CHANGED, "v": "newer" },
            false,
        )
        .unwrap();
    let heard = own_entries_above(&w.engine, write.hlc).pop().expect("premise: the maker logs it");
    lose_the_maker(w);

    let mut stalls = recording_stalls();
    let mut probes = Probes::default();
    let guard = std::time::Instant::now() + HANG_GUARD;
    loop {
        assert!(std::time::Instant::now() < guard, "hang guard (decides no CLAIM): {probes:?}");
        probes.probe(&b, &a, id, o, &mut stalls).await;
        if probes.seen.last().is_some_and(|(plain, cuts, _)| cuts.iter().any(|cut| cut > plain)) {
            break;
        }
        assert!(
            probes.clock.past_the_stall(STALL) < PAST_THE_STALL,
            "premise: a probe past the stall is raised at o: {probes:?}"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    window_of_one(&a.engine, &heard);
    assert!(
        a.engine.version_vector().unwrap().get(o) > plain_at(&a.engine, &b.engine, o),
        "premise: A's version figure at o is above the plain figure"
    );
    let mut after = Probes::default();
    after.probe(&b, &a, id, o, &mut stalls).await;
    after.probe(&b, &a, id, o, &mut stalls).await;

    let (plain, cuts, _) = &after.seen[1];
    assert!(
        !cuts.is_empty() && cuts.iter().all(|cut| cut <= plain),
        "CLAIM: the second probe after the window is made at the plain cut at o: {after:?}"
    );
}
