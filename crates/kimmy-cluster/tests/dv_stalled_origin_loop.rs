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
        let applied = a
            .engine
            .apply_snapshot_page(w.engine.node_id(), &mut progress, &page)
            .expect("premise: A takes the page");
        pages += 1;
        assert!(pages < 8, "premise: the pull ends: {applied:?}");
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
/// first to third, and a finding takes two mismatches after it (8, the cure review's widening from 4).
const PAST_THE_STALL_BY_HAND: usize = 8;

/// DV-13's page budget for the maker's whole-database pages, so that page 1 carries document 2 and leaves document 4 to
/// a page 2. Measured over this world: document 2 alone from 1680 to 1940 bytes, both from 1950, none below 1680 (the
/// page's other parts). The middle; a premise asserts what page 1 carried.
const PAGE_BYTES_DV13: usize = 1800;

/// A wall-clock bound kept ONLY as a hang guard: a run that reaches it panics as one, and decides no CLAIM.
const HANG_GUARD: Duration = Duration::from_secs(300);

/// When each recorded ask was seen, from the first: the stall's passing, counted through the recorder.
///
/// **A LOWER BOUND, not the product's own clock** (the cure review's NIT 1): this runs from the FIRST RECORDED ASK, as the
/// test saw its report, while a stall's own clock (`StallTrack::since`) starts at the first answered probe at which D1-a
/// (1) to (3) held, which can come later (the first contacts are the count's, or ask before the answers say anything).
/// So "the recorder shows the stall elapsed" does not mean the product's stall has: the contacts every row makes past it
/// ([`PAST_THE_STALL`], [`ROUNDS_PAST_THE_STALL`], [`PAST_THE_STALL_BY_HAND`]) take up the difference.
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
    /// The repair's rows that addressed a life this member has buried (`RowResult::Superseded`), summed over the run.
    superseded: usize,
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
        seen.superseded += report.repair.digest_rows[kimmy_cluster::RowResult::Superseded.index()];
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
    let mut pages = 0;
    while !progress.is_complete() {
        let page = w.engine.snapshot_page(progress.after().cloned(), progress.scope()).unwrap();
        let applied = a
            .engine
            .apply_snapshot_page(w.engine.node_id(), &mut progress, &page)
            .expect("premise: A takes the page");
        pages += 1;
        assert!(pages < 8, "premise: the pull ends: {applied:?}");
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

/// DV-6, compared again: DV-11's world (UNEQUAL counts; the d5 review's SHOULD). Before it is lost, the maker writes once
/// more, an UPDATE of a document both members hold, and its page of the collection is kept; nobody takes it. The maker
/// lost and A taking B's window once (`a_takes_bs_window`, with its premises), the COUNT half mends B. PREMISE: B holds
/// no document and the delete's entry. Then B's probes of A, kept in one `PeerStalls` with the short stall, past it.
/// CLAIM: the collection is `compared equal=true`, not deferred. Then the kept page lands on A ALONE (changed vs
/// 995b5c80, the cure review's SHOULD 2: a real page-only record at the raised origin, fault 20's own shape; PREMISES: it
/// is at the maker's origin, above the plain figure; A's version figure there is not; the counts are still equal).
/// CLAIM: the next two probes of A find it (`compared equal=false`, twice).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn dv6_a_stalled_origin_is_compared_again_after_the_repair() {
    let World { w, a, b, id, write } = world(Form::Delete).await;
    later();
    w.engine
        .replace(
            &orders(&w.engine),
            &DocId::Int64(STILL),
            doc! { "_id": STILL, "v": "late" },
            false,
        )
        .unwrap();
    let late = w
        .engine
        .entries_for_peer(Hlc::ZERO, 100_000, WalkScope::Background)
        .unwrap()
        .entries
        .into_iter()
        .filter(|x| x.doc_id == Some(DocId::Int64(STILL)))
        .map(|x| x.stamp)
        .max()
        .expect("premise: the maker logs it");
    let late_page = w.engine.snapshot_page(None, Some(id)).unwrap();
    let maker = w.engine.node_id();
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

    a.engine
        .apply_snapshot_page(maker, &mut SnapshotProgress::of_collection(id), &late_page)
        .expect("premise: the kept page lands on A");
    let o = write.origin();
    let plain = plain_at(&a.engine, &b.engine, o);
    assert!(
        late.origin() == o
            && late.hlc > plain
            && value(&a.engine, STILL).as_deref() == Some("late")
            && value(&b.engine, STILL).as_deref() == Some("still"),
        "premise: A alone holds the page's record, at the maker's origin, above the plain figure"
    );
    assert!(
        a.engine.version_vector().unwrap().get(o) <= plain,
        "premise: A's version figure at o is not above the plain figure"
    );
    assert_eq!(count_of(&a.engine), count_of(&b.engine), "premise: the counts are still equal");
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
    let mut pages = 0;
    while !progress.is_complete() {
        let page = w.engine.snapshot_page(progress.after().cloned(), progress.scope()).unwrap();
        let applied = a
            .engine
            .apply_snapshot_page(w.engine.node_id(), &mut progress, &page)
            .expect("premise: A takes the page");
        pages += 1;
        assert!(pages < 8, "premise: the pull ends: {applied:?}");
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
    let mut pages = 0;
    while !progress.is_complete() {
        let page = w.engine.snapshot_page(progress.after().cloned(), progress.scope()).unwrap();
        let applied = a
            .engine
            .apply_snapshot_page(w.engine.node_id(), &mut progress, &page)
            .expect("premise: A takes the page");
        pages += 1;
        assert!(pages < 8, "premise: the pull ends: {applied:?}");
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
///
/// **What ends the raise here** (the cure review's NIT 2): the first contact after the window also PULLS A's entry, so B's
/// witnessed vector and with it the plain figure at o MOVE, and D1-a (1) ends the stall as surely as (3) does. The row
/// pins that a raise is not latched once declared; that the answerer's version figure alone ends it, with the cut
/// unmoved, is the in-crate row's (`transport::stall_decision_tests`).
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
            probes.clock.past_the_stall(STALL) < PAST_THE_STALL_BY_HAND,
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

/// One hand-driven contact (`sync_once_with`, the probe of `id`, B's own `PeerStalls`): whether any ask it sent was raised
/// at `o` above the plain figure read just before it, and what the definition digest said of the collection.
async fn probe_definitions(
    b: &Member,
    a: &Member,
    id: CollectionId,
    o: kimmy_core::Origin,
    stalls: &mut kimmy_cluster::PeerStalls,
    clock: &mut AskClock,
) -> (bool, Option<kimmy_storage::DefinitionOutcome>) {
    let plain = plain_at(&a.engine, &b.engine, o);
    let (mine_at, mine_count) = b.engine.count_probe_reading(id).unwrap();
    let probe =
        kimmy_cluster::transport::DivergenceProbe { id, mine_count, mine_at: Some(mine_at) };
    let outcome =
        kimmy_cluster::transport::sync_once_with(&b.engine, a.addr, SECRET, Some(probe), stalls)
            .await
            .expect("premise: a contact");
    let (asks, _) = stalls.take_recorded();
    clock.saw(asks.len());
    let raised_here = asks.iter().any(|(_, ask)| raised(ask, o, plain));
    let said = outcome.definitions.and_then(|round| {
        round.verdicts.into_iter().find(|v| v.collection == id).map(|v| v.outcome)
    });
    (raised_here, said)
}

/// DV-12, a raised ask's definitions are answered (cure-only: its world IS the raise; hardproblems' ruling, point 5).
/// DV-2's world; before it is lost, the maker makes an index of the collection, and a second page of the collection
/// carries it to A alone: a definition stamped at the maker's origin above the plain figure, which B lacks. B's
/// hand-driven probes of A, past the stall by contacts. PREMISE (at the first probe the definition digest answers): the
/// collection's definitions are deferred `definition_above_cut`. CLAIM: at the first raised probe they are COMPARED, and
/// unequal.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn dv12_a_raised_asks_definitions_are_answered() {
    let World { w, a, b, id, write } = world(Form::Update).await;
    let o = write.origin();
    later();
    w.engine
        .create_index(
            "shop",
            "orders",
            vec![kimmy_storage::IndexField::ascending("v")],
            false,
            Some("by_v".into()),
        )
        .unwrap();
    let mut progress = SnapshotProgress::of_collection(id);
    let mut pages = 0;
    while !progress.is_complete() {
        let page = w.engine.snapshot_page(progress.after().cloned(), progress.scope()).unwrap();
        let applied = a
            .engine
            .apply_snapshot_page(w.engine.node_id(), &mut progress, &page)
            .expect("premise: A takes the second page");
        pages += 1;
        assert!(pages < 8, "premise: the pull ends: {applied:?}");
    }
    lose_the_maker(w);
    let plain = plain_at(&a.engine, &b.engine, o);
    assert!(
        orders(&a.engine)
            .index("by_v")
            .is_some_and(|i| i.created.is_some_and(|c| c.origin() == o && c.hlc > plain))
            && orders(&b.engine).index("by_v").is_none(),
        "premise: A alone holds the index, made at the maker's origin above the plain figure"
    );

    let mut stalls = recording_stalls();
    let mut clock = AskClock::default();
    let guard = std::time::Instant::now() + HANG_GUARD;
    let mut first_answer = None;
    let at_the_raise = loop {
        assert!(std::time::Instant::now() < guard, "hang guard (decides no CLAIM): {clock:?}");
        let (raised_here, said) = probe_definitions(&b, &a, id, o, &mut stalls, &mut clock).await;
        if first_answer.is_none() && said.is_some() {
            first_answer = said.clone();
            assert!(
                matches!(
                    first_answer,
                    Some(kimmy_storage::DefinitionOutcome::Deferred(
                        kimmy_storage::DefinitionDefer::DefinitionAboveCut
                    ))
                ),
                "premise: before the raise the definitions are deferred above the cut: {first_answer:?}"
            );
        }
        if raised_here {
            break said;
        }
        assert!(
            clock.past_the_stall(STALL) < PAST_THE_STALL_BY_HAND,
            "premise: a probe past the stall is raised at o (DV-3's CLAIM): {clock:?}"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    };

    assert!(
        matches!(
            at_the_raise,
            Some(kimmy_storage::DefinitionOutcome::Compared { equal: false, .. })
        ),
        "CLAIM: at the first raised probe the definitions are compared, and unequal: {at_the_raise:?}"
    );
}

/// DV-13, two lives at a raised origin (cure-only: its world IS the raise; hardproblems' ruling on the cure review's
/// SHOULD 1, point 3, and its re-walk of point 1). The maker makes life 1 of the collection (document 1), which X and Y
/// both take as entries; the maker then drops it and makes life 2 (documents 2 and 4). X takes PAGE 1 of a whole-database
/// pull of the maker, which carries document 2 and is not the last, and the maker is lost: a pull that did not finish.
/// Each page of a whole-database pull records the maker's drops at the maker's own stamp, and the coverage is granted
/// with the last page only, so X holds the drop at the maker's origin and life 2, and its figures at o stand where they
/// stood. (A FINISHED whole pull grants X's version figure at o, so (3) fails and no raise forms; a one-collection page
/// of a standing life records the floor with no origin, which no cut holds above. Both measured.) X writes into another
/// collection, and Y takes it by a window. PREMISES: page 1 carried document 2 and was not the last; X's version and
/// witnessed figures at o equal Y's; X holds the drop, stamped at the maker's origin, above the plain figure, and life
/// 2 with its floor at the drop; Y holds life 1 and no drop; neither version figure at o is above the plain figure; the
/// counts are equal. Then X's loop against Y, and after it Y's loop against X, the document repair on; then Y takes X's
/// snapshot of the collection, the repair Y planned, by hand. CLAIMS: X's comparison of the collection is unequal and NOT
/// deferred; X's finding plans a `Converge` from Y; Y's page reaches X and its rows address the life X has buried
/// (superseded), and change nothing on X at or below the drop (X still holds no document 1, and holds document 2); X's
/// first page ends Y's `Converge` as history, with the collection's snapshot planned after it; that snapshot buries life
/// 1 on Y (no document 1, document 2, the floor at the drop).
/// The mend is a pull BY HAND, so it pins that the collection's snapshot buries life 1, not that Y's loop runs the
/// snapshot it planned; and its premise that Y still holds life 1 races if Y's loop began that snapshot before it was
/// stopped.
///
/// **Timing (hardproblems' re-walk, point 1).** In the product X takes page 1 through the transport, so it stays marked
/// catching up, with repairs gated, until the dead sender's cursor is dropped after `MEMBER_GRACE` (12 hours). This row
/// takes page 1 BY HAND, so X is never marked: it models the state after that grace. Not read by hardproblems, so not
/// pinned here: `CatchUp::evaluate`; whether a member marked catching up still sends digest asks; the count half in this
/// world; what Y does with an insert from X into a life whose older one it holds (X's write goes into another collection).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn dv13_two_lives_at_a_raised_origin_are_compared_and_mended_by_burial() {
    let (m, x, y) = (member().await, member().await, member().await);
    let life1 = m
        .engine
        .create_collection_with_policy("shop", "orders", MergePolicy::Document, None)
        .unwrap();
    let id = life1.id;
    m.engine.insert(&life1, doc! { "_id": 1, "v": "life 1" }).unwrap();
    pull(&x, &m).await;
    pull(&y, &m).await;
    let o = m.engine.origin();
    later();
    assert!(m.engine.drop_collection("shop", "orders").unwrap(), "premise: the maker drops life 1");
    m.engine.finish_purges_now().unwrap();
    let dropped =
        m.engine.collection_dropped_at(id).unwrap().expect("premise: the drop's tombstone");
    later();
    let life2 = m
        .engine
        .create_collection_with_policy("shop", "orders", MergePolicy::Document, None)
        .unwrap();
    m.engine.insert(&life2, doc! { "_id": 2, "v": "life 2" }).unwrap();
    m.engine.insert(&life2, doc! { "_id": 4, "v": "life 2, on page 2" }).unwrap();
    // A whole-database pull of the maker that does NOT finish (hardproblems' re-walk, point 1): every page records the
    // maker's drops at its own stamp, and the coverage is granted with the last page only, so X takes page 1 and its
    // version and witnessed figures at o stay where they stood. The page budget makes the pull more than one page.
    m.engine.set_snapshot_page_bytes_for_test(Some(PAGE_BYTES_DV13));
    let mut progress = SnapshotProgress::whole_database();
    let mut asks = 0;
    let first = loop {
        let page = m.engine.snapshot_page(progress.after().cloned(), progress.scope()).unwrap();
        let applied = x
            .engine
            .apply_snapshot_page(m.engine.node_id(), &mut progress, &page)
            .expect("premise: X takes page 1");
        asks += 1;
        assert!(asks < 8, "premise: page 1 applies: {applied:?}");
        // Life 2 waits on X's purge of life 1 (ADR-189): the same page is asked for again once the purger has run, as
        // the daemon's purge task does between asks.
        if applied.purge_pending.is_some() {
            x.engine.finish_purges_now().unwrap();
            continue;
        }
        break page;
    };
    m.engine.set_snapshot_page_bytes_for_test(None);
    assert!(
        first.next.is_some()
            && first.documents.iter().any(|d| d.collection == id && d.id == DocId::Int64(2))
            && progress.pages() == 1
            && !progress.is_complete(),
        "premise: X took page 1 of the maker's pull, which carried document 2 and was not the last: {:?}",
        first.next
    );
    lose_the_maker(m);
    later();
    // X's own write, in ANOTHER collection: orders holds one document on each side.
    let notes = x.engine.create_collection("shop", "notes").unwrap();
    x.engine.insert(&notes, doc! { "_id": 3, "v": "X's" }).unwrap();
    pull(&y, &x).await;
    let at_o =
        |e: &Engine| (e.version_vector().unwrap().get(o), e.witnessed_vector().unwrap().get(o));
    assert_eq!(
        at_o(&x.engine),
        at_o(&y.engine),
        "premise: X's version and witnessed figures at o equal Y's"
    );

    let plain = plain_at(&x.engine, &y.engine, o);
    assert!(
        x.engine
            .collection_dropped_at(id)
            .unwrap()
            .is_some_and(|at| at.origin() == o && at.hlc > plain)
            && orders(&x.engine).floor_in_force() == Some(dropped.hlc),
        "premise: X holds the drop at the maker's origin above the plain figure, and life 2 with its floor at the drop"
    );
    assert!(
        value(&y.engine, 1).is_some()
            && y.engine.collection_dropped_at(id).unwrap().is_none()
            && value(&x.engine, 1).is_none(),
        "premise: Y holds life 1 and no drop; X holds no document 1"
    );
    assert!(
        x.engine.version_vector().unwrap().get(o) <= plain
            && y.engine.version_vector().unwrap().get(o) <= plain,
        "premise: neither side's version figure at o is above the plain figure"
    );
    assert_eq!(count_of(&x.engine), count_of(&y.engine), "premise: the counts are equal");

    let on_x = run_b(&x, &y, true, Run::PastTheStall, |_| false).await;
    on_x.assert_past_the_stall();
    let converge_from_y = on_x
        .planned
        .iter()
        .any(|(_, c, kind)| *c == id && matches!(kind, kimmy_cluster::Repair::Converge));
    assert!(
        on_x.digest_divergent >= 1,
        "CLAIM: X's comparison is unequal and NOT deferred (a finding): {on_x:?}"
    );
    assert!(
        converge_from_y,
        "CLAIM: X's finding plans a Converge of the collection from Y: {:?}",
        on_x.planned
    );
    assert!(
        on_x.superseded >= 1,
        "CLAIM: Y's page reached X, and its rows addressed the life X has buried (superseded): {on_x:?}"
    );
    assert!(
        value(&x.engine, 1).is_none() && value(&x.engine, 2).is_some(),
        "CLAIM: Y's page changes nothing on X at or below the drop"
    );

    let on_y = run_b(&y, &x, true, Run::PastTheStall, |seen| {
        seen.planned
            .iter()
            .any(|(_, c, kind)| *c == id && matches!(kind, kimmy_cluster::Repair::Snapshot))
    })
    .await;
    on_y.assert_past_the_stall();
    let kinds: Vec<_> =
        on_y.planned.iter().filter(|(_, c, _)| *c == id).map(|(_, _, kind)| *kind).collect();
    let converge = kinds.iter().position(|k| matches!(k, kimmy_cluster::Repair::Converge));
    let snapshot = kinds.iter().position(|k| matches!(k, kimmy_cluster::Repair::Snapshot));
    assert!(
        converge.is_some_and(|c| snapshot.is_some_and(|s| s > c)),
        "CLAIM: X's first page ends Y's Converge as history, with the collection's snapshot planned after it: {kinds:?}"
    );

    // The mend: Y takes X's snapshot of the collection, the repair just planned, page by page. The row's members run no
    // purger, so Y's purge runs where the page waits on it, as the daemon's purge task does between asks.
    assert!(
        value(&y.engine, 1).is_some() && y.engine.collection_dropped_at(id).unwrap().is_none(),
        "premise: before the mend Y still holds life 1 and no drop (its loop planned the snapshot and took none of it)"
    );
    let mut progress = SnapshotProgress::of_collection(id);
    let mut pages = 0;
    while !progress.is_complete() {
        let page = x.engine.snapshot_page(progress.after().cloned(), progress.scope()).unwrap();
        let applied = y
            .engine
            .apply_snapshot_page(x.engine.node_id(), &mut progress, &page)
            .expect("premise: Y takes X's page of the collection");
        if applied.purge_pending.is_some() {
            y.engine.finish_purges_now().unwrap();
        }
        pages += 1;
        assert!(pages < 8, "premise: the pull ends: {applied:?}");
    }
    assert!(
        value(&y.engine, 1).is_none()
            && value(&y.engine, 2).as_deref() == Some("life 2")
            && orders(&y.engine).floor_in_force() == Some(dropped.hlc),
        "CLAIM: Y's snapshot of the collection buries life 1: no document 1, document 2, the floor at the drop: {:?} {:?} {:?}",
        value(&y.engine, 1),
        value(&y.engine, 2),
        orders(&y.engine).floor_in_force()
    );
}
