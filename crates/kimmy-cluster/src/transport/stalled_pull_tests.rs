//! The marker a stalled whole-database pull holds (ADR-202). Each row runs real rounds
//! against a scripted peer, records the end of each as the replication loop does, and judges
//! at a later time, with one other peer reached that this member covers.
//!
//! **A row that expects the member gated asserts first that a rule would hold but for the
//! pulls** ([`World::a_rule_would_hold`]): where none does, the member stays gated whatever
//! is made of the pull.

use std::cell::Cell;
use std::net::SocketAddr;
use std::rc::Rc;
use std::sync::Arc;
use std::time::{Duration, Instant as Clock};

use kimmy_core::{Hlc, NodeId};
use kimmy_storage::{ARMED_FAULT, Engine, FailPoint};
use tokio::io::DuplexStream;

use super::*;
use crate::catchup::{CatchUp, Decision, FILE, Reached, UnknownCause};
use crate::facts::CatchUpReason;
use crate::second_dispatcher::a_second_dispatcher;

/// `cluster.catch_up_wait_secs` of every row.
const WAIT: Duration = Duration::from_secs(120);

/// Far enough past the wait that no real time a row takes matters.
const PAST_THE_WAIT: Duration = Duration::from_secs(180);

/// What the peer does with one ask for a snapshot page. Past the end of its script it cuts.
#[derive(Clone, Copy)]
enum Ask {
    /// The page asked for, as it is.
    Page,
    /// The page asked for, with the merge state taken off its first document: a page of a
    /// `field` collection that no member takes, which is the sender's fault.
    BadPage,
    /// The connection ends with no answer.
    Cut,
    /// The page asked for, unless it is the last: then the connection ends with no answer.
    ButNotTheLast,
}

/// What the peer says before any page is asked for.
#[derive(Clone, Copy)]
enum Says {
    /// It holds what this member lacks, and can serve it only as a snapshot.
    Behind,
    /// It advertises nothing: there is nothing to pull.
    Nothing,
    /// It holds what this member lacks, and serves a window (an empty one, at its tail).
    Window,
    /// It also holds a write of this member's own origin (node `me`, at `epoch`) that this
    /// member does not hold, and serves it to the replay: a creation whose body no member can
    /// read. It answers every later ask for entries as [`Says::Behind`] does.
    LostWrite { me: NodeId, epoch: kimmy_core::Epoch },
}

/// The lost write of [`Says::LostWrite`].
fn the_lost_entry(me: NodeId, epoch: kimmy_core::Epoch) -> OplogEntry {
    OplogEntry {
        stamp: kimmy_core::Stamp::new(Hlc::new(100, 0), me, epoch),
        kind: kimmy_core::OpKind::CreateCollection,
        collection: CollectionId::derive("shop", "lost"),
        doc_id: None,
        body: Some(vec![0xde, 0xad]),
        meta: None,
    }
}

/// More pages than any sender here has.
const EVERY_PAGE: [Ask; 64] = [Ask::Page; 64];

/// Answers as `says` and `script` say, and gives back what it was asked, in order.
async fn scripted(
    mut stream: DuplexStream,
    sender: Arc<Engine>,
    says: Says,
    script: Vec<Ask>,
) -> Vec<&'static str> {
    let mut script = script.into_iter();
    let mut asked = Vec::new();
    let mut lost_served = false;
    while let Ok(message) = read_frame(&mut stream).await {
        asked.push(match &message {
            Message::AskVersions { .. } => "versions",
            Message::AskEntries { .. } => "entries",
            Message::AskSnapshot { .. } => "snapshot",
            Message::AskDivergence { .. } => "divergence",
            _ => "another",
        });
        let answer = match message {
            Message::AskVersions { .. } => {
                let theirs = match says {
                    Says::Nothing => VersionVector::new(),
                    Says::Behind | Says::Window => sender.version_vector().unwrap(),
                    Says::LostWrite { me, epoch } => {
                        let mut theirs = sender.version_vector().unwrap();
                        theirs.insert(kimmy_core::Origin::new(me, epoch), Hlc::new(100, 0));
                        theirs
                    }
                };
                Message::Vectors {
                    servable: theirs.clone(),
                    witnessed: theirs,
                    facts: None,
                    facts_gen: None,
                    echo: None,
                    replay_from: None,
                    newest_epochs: Vec::new(),
                }
            }
            Message::AskEntries { .. } => match says {
                Says::Window => Message::Entries {
                    entries: Vec::new(),
                    scanned_to: Hlc::ZERO,
                    exhausted: true,
                    passed_through: None,
                },
                Says::LostWrite { me, epoch } if !lost_served => {
                    lost_served = true;
                    let entry = the_lost_entry(me, epoch);
                    Message::Entries {
                        scanned_to: entry.stamp.hlc,
                        entries: vec![entry],
                        exhausted: true,
                        passed_through: None,
                    }
                }
                Says::Behind | Says::Nothing | Says::LostWrite { .. } => Message::BeyondHorizon {},
            },
            Message::AskSnapshot { after, collection } => match script.next() {
                Some(Ask::Page) => {
                    let page = sender.snapshot_page(after, collection).unwrap();
                    Message::Snapshot(Box::new(page))
                }
                Some(Ask::BadPage) => {
                    let mut page = sender.snapshot_page(after, collection).unwrap();
                    if let Some(document) = page.documents.first_mut() {
                        assert!(document.meta.take().is_some(), "a field document has merge state");
                    } else {
                        let mut document = sender
                            .snapshot_page(page.next.clone(), collection)
                            .unwrap()
                            .documents
                            .into_iter()
                            .next()
                            .expect("the next page has a document");
                        assert!(document.meta.take().is_some(), "a field document has merge state");
                        page.documents.push(document);
                    }
                    Message::Snapshot(Box::new(page))
                }
                Some(Ask::ButNotTheLast) => {
                    let page = sender.snapshot_page(after, collection).unwrap();
                    if page.next.is_none() {
                        return asked;
                    }
                    Message::Snapshot(Box::new(page))
                }
                Some(Ask::Cut) | None => return asked,
            },
            Message::AskDivergence { .. } => Message::Divergence {
                collections: Vec::new(),
                probe_count: None,
                incarnations: Vec::new(),
                digests: None,
                digest_busy: false,
                definitions: None,
                register: None,
            },
            other => panic!("unexpected {other:?}"),
        };
        if write_frame(&mut stream, &answer).await.is_err() {
            return asked;
        }
    }
    asked
}

fn open_engine() -> (Engine, tempfile::TempDir) {
    let dir = tempfile::tempdir().unwrap();
    (Engine::open(&dir.path().join("kimmy.redb")).unwrap(), dir)
}

/// A peer whose snapshot of `shop.<name>` is many pages. Two peers of one row hold different
/// names, so that neither's pages meet the other's collection.
fn a_sender(name: &str) -> (Arc<Engine>, tempfile::TempDir) {
    a_sender_merging(name, kimmy_core::MergePolicy::Document)
}

fn a_sender_merging(
    name: &str,
    policy: kimmy_core::MergePolicy,
) -> (Arc<Engine>, tempfile::TempDir) {
    let (engine, dir) = open_engine();
    let collection = engine.create_collection_with_policy("shop", name, policy, None).unwrap();
    for i in 0..40i64 {
        engine.insert(&collection, bson::doc! { "_id": i, "v": "x".repeat(300) }).unwrap();
    }
    engine.set_snapshot_room_for_test(Some(1_500));
    (Arc::new(engine), dir)
}

/// A sender whose join restarts: it swaps the name again while the first pass of its
/// snapshot is read, so that the last page buries a stage the first page read, and the join
/// starts again from page one (ADR-272). The world of the pushed row
/// `a_join_the_last_page_restarts_asks_again_from_page_one_and_ends`.
fn a_sender_that_restarts_a_join() -> (Arc<Engine>, Vec<tempfile::TempDir>) {
    use kimmy_core::{CollectionBind, MergePolicy, OpKind, OplogEntry, Stamp};

    const DB: &str = "shop";
    const STAGES: [&str; 2] = ["orders.__stg.p1", "orders.__stg.p2"];
    fn open() -> (Engine, tempfile::TempDir) {
        let dir = tempfile::tempdir().unwrap();
        (Engine::open(&dir.path().join("kimmy.redb")).unwrap(), dir)
    }
    fn window(m: &Engine, entries: &[OplogEntry]) {
        let mut theirs = VersionVector::default();
        for entry in entries {
            theirs.observe(entry.stamp);
        }
        let mine = m.witnessed_vector().unwrap();
        let end = kimmy_storage::PeerWindow {
            scanned_to: entries.last().map_or(Hlc::ZERO, |e| e.stamp.hlc),
            exhausted: true,
            passed_through: None,
            asked_partial: false,
        };
        m.apply_peer_window_into(&theirs, Some(&mine), entries, end, &mut SyncOutcome::default())
            .unwrap();
    }
    fn bind(by: &Engine, physical: &str, wall: u64) -> OplogEntry {
        OplogEntry {
            stamp: Stamp::new(Hlc::new(wall, 0), by.node_id(), by.epoch()),
            kind: OpKind::BindCollection,
            collection: CollectionId::derive(DB, "orders"),
            doc_id: None,
            body: Some(
                bson::serialize_to_vec(&CollectionBind {
                    db: DB.into(),
                    name: "orders".into(),
                    physical: physical.into(),
                })
                .unwrap(),
            ),
            meta: None,
        }
    }
    fn served(m: &Engine) -> String {
        m.resolve(DB, "orders").unwrap().physical
    }

    // the author of two stages (six documents each) and of their bindings (a binding is valid only from its stage's creation's origin), and
    // the sender that serves the first stage
    let (a, _da) = open();
    let (sender, _ds) = open();
    let deadline = Hlc::new(kimmy_storage::physical_now_ms() + 60_000, 0);
    for (k, name) in STAGES.iter().enumerate() {
        let stage = a.create_stage(DB, name, MergePolicy::Document, deadline).unwrap();
        for i in 1..=6 {
            let id = i64::try_from(k).unwrap() * 10 + i;
            a.insert(&stage, bson::doc! { "_id": id, "v": "x".repeat(40) }).unwrap();
        }
    }
    let entries_of = |name: &str| -> Vec<OplogEntry> {
        let id = CollectionId::derive(DB, name);
        let all = a.entries_for_peer(Hlc::ZERO, 10_000, kimmy_storage::WalkScope::Background);
        all.unwrap().entries.into_iter().filter(|entry| entry.collection == id).collect()
    };
    let orders = sender.create_collection(DB, "orders").unwrap();
    sender.insert(&orders, bson::doc! { "_id": 1, "v": "old" }).unwrap();
    sender.apply_batch(&entries_of(STAGES[0])).unwrap();
    let second = entries_of(STAGES[1]);
    let base = second
        .iter()
        .map(|entry| entry.stamp.hlc.wall_ms)
        .chain([
            sender.get_collection(DB, "orders").unwrap().created.wall_ms,
            kimmy_storage::physical_now_ms(),
        ])
        .max()
        .unwrap()
        + 1;
    window(&sender, &[bind(&a, STAGES[0], base)]);
    assert_eq!(served(&sender), STAGES[0], "premise: the sender serves the first stage");
    // the second swap, made by the sender's page reader before the second page of the first pass
    let swap = (second, bind(&a, STAGES[1], base + 10));
    let page_ones = std::sync::atomic::AtomicUsize::new(0);
    let made = std::sync::atomic::AtomicBool::new(false);
    sender.set_snapshot_room_for_test(Some(1_500));
    let hook = move |engine: &Engine, after: Option<&kimmy_storage::SnapshotCursor>| {
        use std::sync::atomic::Ordering::SeqCst;
        if after.is_none() {
            page_ones.fetch_add(1, SeqCst);
        } else if page_ones.load(SeqCst) == 1 && !made.swap(true, SeqCst) {
            engine.apply_batch(&swap.0).unwrap();
            window(engine, std::slice::from_ref(&swap.1));
        }
    };
    sender.set_snapshot_reader_hook_for_test(Some(std::sync::Arc::new(hook)));
    let sender = std::sync::Arc::new(sender);
    (sender, vec![_da, _ds])
}

fn a_at() -> SocketAddr {
    SocketAddr::from(([127, 0, 0, 1], 1))
}

fn b_at() -> SocketAddr {
    SocketAddr::from(([127, 0, 0, 1], 2))
}

fn c_at() -> SocketAddr {
    SocketAddr::from(([127, 0, 0, 1], 3))
}

/// The peer this member covers.
fn b() -> NodeId {
    NodeId::from_bytes([2; 16])
}

fn deadline() -> Instant {
    Instant::now() + Duration::from_secs(600)
}

fn reached(node: NodeId, servable: VersionVector) -> Reached {
    Reached { node, servable, witnessed: VersionVector::new(), facts: None }
}

/// A tick that reaches B, which this member covers: dominance holds but for a pull.
fn covered() -> [Reached; 1] {
    [reached(b(), VersionVector::new())]
}

/// A tick that reaches B ahead of this member: no rule holds.
fn ahead() -> [Reached; 1] {
    let mut servable = VersionVector::new();
    servable.insert(kimmy_core::Origin::new(b(), kimmy_core::Epoch::ZERO), Hlc::new(9_000, 0));
    [reached(b(), servable)]
}

/// Whether the marker is set, whether the member refuses, and why it serves as `unknown`.
type State = (bool, bool, Option<UnknownCause>);
const GATED: State = (true, true, None);
const STALLED: State = (true, false, Some(UnknownCause::StalledSnapshot));
const CLEAR: State = (false, false, None);

/// J, the member under test; A, the peer it pulls from; B, the peer it covers.
struct World {
    j: Engine,
    a: Arc<Engine>,
    catch_up: Arc<CatchUp>,
    stalls: PeerStalls,
    members: Option<Members>,
    marker_dir: tempfile::TempDir,
    /// What the peer of the last round was asked, in order.
    asked: Vec<&'static str>,
    _dirs: (tempfile::TempDir, tempfile::TempDir),
    _more_dirs: Vec<tempfile::TempDir>,
}

impl World {
    /// A listed in the members, or not, or no membership at all.
    fn new(members: Option<&[&str]>) -> Self {
        Self::new_with_wait(members, WAIT)
    }

    fn new_with_wait(members: Option<&[&str]>, wait: Duration) -> Self {
        let (j, j_dir) = open_engine();
        let (a, a_dir) = a_sender("orders");
        let marker_dir = tempfile::tempdir().unwrap();
        let catch_up = CatchUp::open(marker_dir.path(), wait);
        let mut stalls = PeerStalls::new();
        stalls.set_catch_up(Some(Arc::clone(&catch_up)));
        let members = members.map(|listed| {
            let members = Members::default();
            if listed.contains(&"a") {
                members.insert_for_test(a_at(), a.node_id());
            }
            if listed.contains(&"b") {
                members.insert_for_test(b_at(), b());
            }
            members
        });
        let _dirs = (j_dir, a_dir);
        let (asked, _more_dirs) = (Vec::new(), Vec::new());
        World { j, a, catch_up, stalls, members, marker_dir, asked, _dirs, _more_dirs }
    }

    fn listed() -> Self {
        Self::new(Some(&["a", "b"]))
    }

    /// A's collection merges field by field, so that [`Ask::BadPage`] has something to take.
    fn with_field_merges() -> Self {
        let mut world = Self::listed();
        let (a, a_dir) = a_sender_merging("orders", kimmy_core::MergePolicy::Field);
        let members = Members::default();
        members.insert_for_test(a_at(), a.node_id());
        members.insert_for_test(b_at(), b());
        world.a = a;
        world.members = Some(members);
        world._dirs.1 = a_dir;
        world
    }

    /// A's join restarts at its last page.
    fn with_a_join_that_restarts() -> Self {
        let mut world = Self::listed();
        let (a, dirs) = a_sender_that_restarts_a_join();
        let members = Members::default();
        members.insert_for_test(a_at(), a.node_id());
        members.insert_for_test(b_at(), b());
        world.a = a;
        world.members = Some(members);
        world._more_dirs = dirs;
        world
    }

    /// J has dropped its own earlier `shop.orders` and not yet purged it: a page that creates
    /// A's waits for the purger, which is movement, and lands nothing.
    fn waiting_for_a_purge() -> Self {
        let (engine, dir) = open_engine();
        let old = engine.create_collection("shop", "orders").unwrap();
        engine.insert(&old, bson::doc! { "_id": "old" }).unwrap();
        engine.drop_collection("shop", "orders").unwrap();
        let mut world = Self::listed();
        world.j = engine;
        world._dirs.0 = dir;
        // A's life of the name is made after J's drop, so a page of it is a creation here.
        let (a, a_dir) = a_sender("orders");
        let members = Members::default();
        members.insert_for_test(a_at(), a.node_id());
        members.insert_for_test(b_at(), b());
        world.a = a;
        world.members = Some(members);
        world._dirs.1 = a_dir;
        world
    }

    /// One round with the peer at `dialled`, which proves itself `their_node` and answers from
    /// `sender`; its end recorded as the replication loop records it.
    async fn round_to(
        &mut self,
        sender: &Arc<Engine>,
        dialled: SocketAddr,
        their_node: NodeId,
        says: Says,
        script: &[Ask],
        clock: &RoundClock,
    ) -> Result<SyncOutcome, ProtocolError> {
        // The rounds hold the member list, as the replication loop gives it to them.
        self.stalls.set_members(self.members.clone());
        let (mut ours, peer_end) = tokio::io::duplex(MAX_FRAME);
        let peer = tokio::spawn(scripted(peer_end, Arc::clone(sender), says, script.to_vec()));
        let result = sync_round(
            &self.j,
            &mut ours,
            dialled,
            their_node,
            None,
            &mut self.stalls,
            deadline(),
            clock,
        )
        .await;
        drop(ours);
        self.asked = peer.await.unwrap();
        self.stalls.round_ended(dialled, self.members.as_ref(), &result);
        result
    }

    /// One round with A.
    async fn round(&mut self, says: Says, script: &[Ask]) -> Result<SyncOutcome, ProtocolError> {
        let a = Arc::clone(&self.a);
        self.round_to(&a, a_at(), a.node_id(), says, script, &RoundClock::default()).await
    }

    /// The pages A's pull has applied, and whether one is held at all.
    fn pages(&self) -> Option<usize> {
        self.stalls.snapshots.get(&self.a.node_id()).map(SnapshotProgress::pages)
    }

    /// One page of A's snapshot lands and the connection ends.
    async fn one_page(&mut self) {
        let before = self.pages().unwrap_or(0);
        let _ = self.round(Says::Behind, &[Ask::Page, Ask::Cut]).await;
        assert_eq!(self.pages(), Some(before + 1), "premise: one page landed");
    }

    /// A round that asks for a page and gets none.
    async fn a_failed_round(&mut self) {
        let result = self.round(Says::Behind, &[Ask::Cut]).await;
        assert!(result.is_err(), "premise: the round fails: {result:?}");
    }

    fn judge_with(
        &self,
        at: Clock,
        since: crate::catchup::MarksSeen,
        tick: &[Reached],
    ) -> Decision {
        crate::peers::judge_catch_up_since(
            &self.catch_up,
            &self.j,
            &self.stalls,
            self.members.as_ref(),
            tick,
            None,
            since,
            at,
        )
    }

    /// A tick of its own, with no round in it, judged at `at`: it reaches B, covered, and its
    /// count of marks is read as it begins.
    fn judge(&self, at: Clock) -> Decision {
        self.judge_with(at, self.catch_up.marks_seen(), &covered())
    }

    /// [`Self::judge`] with `cluster.expected_members` set to `expected`.
    fn judge_expecting(&self, expected: usize, at: Clock) -> Decision {
        crate::peers::judge_catch_up_since(
            &self.catch_up,
            &self.j,
            &self.stalls,
            self.members.as_ref(),
            &covered(),
            Some(expected),
            self.catch_up.marks_seen(),
            at,
        )
    }

    fn state(&self, at: Clock) -> State {
        (self.catch_up.is_set(), self.catch_up.gated(at), self.catch_up.unknown_because(at))
    }

    /// A tick like `tick`, judged for a marker with no pull held: what it decides.
    fn without_the_pulls(&self, at: Clock, tick: &[Reached]) -> Decision {
        let dir = tempfile::tempdir().unwrap();
        let catch_up = CatchUp::open(dir.path(), WAIT);
        catch_up.mark(CatchUpReason::Snapshot).unwrap();
        crate::peers::judge_catch_up_since(
            &catch_up,
            &self.j,
            &PeerStalls::new(),
            self.members.as_ref(),
            tick,
            None,
            catch_up.marks_seen(),
            at,
        )
    }

    fn a_rule_would_hold(&self, at: Clock) {
        assert_eq!(
            self.without_the_pulls(at, &covered()),
            Decision::Cleared("dominance"),
            "premise: a rule holds but for the pulls"
        );
    }

    /// A paged pull from A, one failed round, and the judgement past the wait that should open
    /// the stall latch. Returns that judgement's time.
    async fn stalled_and_judged(&mut self) -> Clock {
        self.one_page().await;
        self.a_failed_round().await;
        let late = Clock::now() + PAST_THE_WAIT;
        self.a_rule_would_hold(late);
        self.judge(late);
        late
    }

    /// The wall time of the newest-asked page's first document: where the clock bound must be
    /// held for the next page A serves to be refused, due in `due`.
    fn hold_the_clock_so_the_next_page_is_due_in(&self, due: Duration) {
        let after = self.stalls.snapshots.get(&self.a.node_id()).and_then(|p| p.after().cloned());
        let page = self.a.snapshot_page(after, None).unwrap();
        let wall = page.documents.first().expect("premise: a document next").stamp.hlc.wall_ms;
        let skew = Duration::from_secs(1);
        self.j.set_max_clock_skew(skew);
        let due = u64::try_from((due + skew).as_millis()).unwrap();
        self.j.freeze_clock_bound_for_tests(Some(wall - due));
    }

    fn operator_deletes_the_marker(&self) {
        std::fs::remove_file(self.marker_dir.path().join(FILE)).unwrap();
        self.catch_up.refresh();
        assert!(!self.catch_up.is_set(), "premise: the delete is read");
    }
}

fn woken_since(changes: &tokio::sync::watch::Receiver<u64>) -> bool {
    changes.has_changed().unwrap()
}

fn watching(catch_up: &CatchUp) -> tokio::sync::watch::Receiver<u64> {
    let mut changes = catch_up.subscribe();
    changes.mark_unchanged();
    changes
}

// ---------------------------------------------------------------------------
// When a held pull has stalled
// ---------------------------------------------------------------------------

#[tokio::test]
async fn a_pull_that_stalls_leaves_the_gate_and_keeps_the_marker() {
    let mut w = World::listed();
    w.one_page().await;
    w.a_failed_round().await;
    let late = Clock::now() + PAST_THE_WAIT;
    w.a_rule_would_hold(late);
    let decision = w.judge(late);
    assert_eq!(
        (decision, w.state(late), w.catch_up.holds_owner_work()),
        (Decision::Kept, STALLED, true)
    );
}

#[tokio::test]
async fn a_pull_no_round_has_ended_without_moving_holds_past_the_wait() {
    let mut w = World::listed();
    w.one_page().await;
    let late = Clock::now() + PAST_THE_WAIT;
    w.a_rule_would_hold(late);
    assert_eq!((w.judge(late), w.state(late)), (Decision::Kept, GATED));
}

#[tokio::test]
async fn a_failed_round_does_not_lapse_a_pull_inside_the_wait() {
    let mut w = World::listed();
    w.one_page().await;
    w.a_failed_round().await;
    let inside = Clock::now() + WAIT - Duration::from_secs(30);
    w.a_rule_would_hold(inside);
    assert_eq!((w.judge(inside), w.state(inside)), (Decision::Kept, GATED));
}

#[tokio::test]
async fn a_pull_that_lands_a_page_at_every_attempt_never_stalls() {
    let mut w = World::listed();
    let t0 = Clock::now();
    for after in [0, 60, 180, 420] {
        let at = t0 + Duration::from_secs(after);
        w.stalls.set_hold_clock_for_test(Some(at));
        w.one_page().await;
        // Past the wait from the landing: only that no round counted holds it.
        let between = at + PAST_THE_WAIT;
        w.a_rule_would_hold(between);
        assert_eq!((w.judge(between), w.state(between)), (Decision::Kept, GATED), "{after} s");
    }
}

#[tokio::test]
async fn a_round_that_stops_before_it_asks_does_not_count() {
    let mut w = World::listed();
    w.one_page().await;
    let quiet = RoundClock { reuse_within: Duration::ZERO, ..RoundClock::default() };
    let a = Arc::clone(&w.a);
    let before = w.pages();
    let result = w.round_to(&a, a_at(), a.node_id(), Says::Behind, &EVERY_PAGE, &quiet).await;
    assert_eq!((result.is_ok(), w.pages()), (true, before), "premise: it ends before an ask");
    let late = Clock::now() + PAST_THE_WAIT;
    w.a_rule_would_hold(late);
    assert_eq!((w.judge(late), w.state(late)), (Decision::Kept, GATED));
}

#[tokio::test]
async fn a_round_set_aside_for_other_peers_does_not_count() {
    let mut w = World::waiting_for_a_purge();
    let result = w.round(Says::Behind, &[Ask::Page]).await.unwrap();
    assert_eq!((result.purge_pending, w.pages()), (1, Some(0)), "premise: a purge wait");
    // What the loop sets before a contact that another can be asked ahead of.
    w.stalls.begin_tick(2);
    w.stalls.allow_horizon_deferral(true);
    let deferred = w.round(Says::Behind, &[Ask::Page]).await.unwrap();
    assert!(deferred.horizon_deferred, "premise: set aside: {deferred:?}");
    let late = Clock::now() + PAST_THE_WAIT;
    w.a_rule_would_hold(late);
    assert_eq!((w.judge(late), w.state(late)), (Decision::Kept, GATED));
}

/// No stream here can refuse a dial: the error is built, and the end recorded as the loop
/// records a dial's.
#[tokio::test]
async fn a_refused_dial_counts_against_the_pull_of_the_member_listed_there() {
    let mut w = World::listed();
    w.one_page().await;
    let refused = Err(ProtocolError::Io(std::io::ErrorKind::ConnectionRefused.into()));
    w.stalls.round_ended(a_at(), w.members.as_ref(), &refused);
    let late = Clock::now() + PAST_THE_WAIT;
    w.a_rule_would_hold(late);
    assert_eq!((w.judge(late), w.state(late)), (Decision::Kept, STALLED));
}

/// What one round noted is not there to be read for the next end: a refused dial that follows
/// a round which moved another pull still counts against the pull it was aimed at. (The
/// refusal is built, as above.)
#[tokio::test]
async fn what_one_round_noted_is_not_read_for_the_next_end() {
    let mut w = World::listed();
    let (c, _c_dir) = a_sender("invoices");
    w.members.as_ref().unwrap().insert_for_test(c_at(), c.node_id());
    let _ = w
        .round_to(
            &c,
            c_at(),
            c.node_id(),
            Says::Behind,
            &[Ask::Page, Ask::Cut],
            &RoundClock::default(),
        )
        .await;
    let c_pages = w.stalls.snapshots.get(&c.node_id()).map(SnapshotProgress::pages);
    assert_eq!(c_pages, Some(1), "premise: C's pull has a page");
    // Then a round with A that asks and moves A's own pull, and a dial of C that is refused.
    w.one_page().await;
    let refused = Err(ProtocolError::Io(std::io::ErrorKind::ConnectionRefused.into()));
    w.stalls.round_ended(c_at(), w.members.as_ref(), &refused);
    // A then has nothing to pull, so that C's pull alone is left to judge.
    w.round(Says::Nothing, &[]).await.unwrap();
    assert_eq!(w.pages(), None, "premise: A's cursor is dropped");
    let late = Clock::now() + PAST_THE_WAIT;
    w.a_rule_would_hold(late);
    assert_eq!((w.judge(late), w.state(late)), (Decision::Kept, STALLED));
}

#[tokio::test]
async fn a_round_at_an_address_that_answers_as_another_node_counts_for_the_member_listed_there() {
    let mut w = World::listed();
    w.one_page().await;
    let a = Arc::clone(&w.a);
    let other = NodeId::from_bytes([7; 16]);
    let result =
        w.round_to(&a, a_at(), other, Says::Behind, &[Ask::Cut], &RoundClock::default()).await;
    assert!(result.is_err(), "premise: the round fails: {result:?}");
    let late = Clock::now() + PAST_THE_WAIT;
    w.a_rule_would_hold(late);
    assert_eq!((w.judge(late), w.state(late)), (Decision::Kept, STALLED));
}

#[tokio::test]
async fn a_pull_loaded_at_a_start_stalls_only_after_a_failed_round_of_this_run() {
    let mut w = World::listed();
    w.one_page().await;
    let recorded = w.j.snapshots_to_resume().unwrap();
    assert_eq!(recorded.len(), 1, "premise: the pull is stored");
    let mut loaded = PeerStalls::new();
    loaded.set_catch_up(Some(Arc::clone(&w.catch_up)));
    // Held before the load, which stamps the pull.
    loaded.set_hold_clock_for_test(Some(Clock::now()));
    loaded.resume_snapshots(recorded);
    loaded.set_hold_clock_for_test(None);
    w.stalls = loaded;
    let late = Clock::now() + PAST_THE_WAIT;
    w.a_rule_would_hold(late);
    w.judge(late);
    let untried = w.state(late);
    w.a_failed_round().await;
    let later = Clock::now() + PAST_THE_WAIT;
    w.judge(later);
    assert_eq!((untried, w.state(later)), (GATED, STALLED));
}

// ---------------------------------------------------------------------------
// What moves a pull
// ---------------------------------------------------------------------------

#[tokio::test]
async fn a_landed_page_moves_a_pull_that_a_round_had_counted_against() {
    let mut w = World::listed();
    w.one_page().await;
    w.a_failed_round().await;
    w.one_page().await;
    let late = Clock::now() + PAST_THE_WAIT;
    w.a_rule_would_hold(late);
    assert_eq!((w.judge(late), w.state(late)), (Decision::Kept, GATED));
}

#[tokio::test]
async fn a_purge_wait_moves_a_pull() {
    let mut w = World::waiting_for_a_purge();
    let waited = w.round(Says::Behind, &[Ask::Page]).await.unwrap();
    assert_eq!(waited.purge_pending, 1, "premise: a purge wait");
    w.a_failed_round().await;
    let again = w.round(Says::Behind, &[Ask::Page]).await.unwrap();
    assert_eq!(again.purge_pending, 1, "premise: a purge wait again");
    let late = Clock::now() + PAST_THE_WAIT;
    w.a_rule_would_hold(late);
    assert_eq!((w.judge(late), w.state(late)), (Decision::Kept, GATED));
}

#[tokio::test]
async fn a_purge_wait_takes_the_stall_latch_down_before_any_judgement() {
    let mut w = World::waiting_for_a_purge();
    let waited = w.round(Says::Behind, &[Ask::Page]).await.unwrap();
    assert_eq!(waited.purge_pending, 1, "premise: a purge wait");
    w.a_failed_round().await;
    let late = Clock::now() + PAST_THE_WAIT;
    w.a_rule_would_hold(late);
    w.judge(late);
    let latched = w.state(late);
    let again = w.round(Says::Behind, &[Ask::Page]).await.unwrap();
    assert_eq!(again.purge_pending, 1, "premise: a purge wait again");
    assert_eq!((latched, w.state(late)), (STALLED, GATED));
}

#[tokio::test]
async fn a_clock_wait_due_within_the_wait_moves_a_pull() {
    let mut w = World::listed();
    w.one_page().await;
    w.a_failed_round().await;
    w.hold_the_clock_so_the_next_page_is_due_in(Duration::from_secs(10));
    let refused = w.round(Says::Behind, &[Ask::Page]).await.unwrap();
    assert_eq!(refused.clock_refused, 1, "premise: refused for its clock");
    let late = Clock::now() + PAST_THE_WAIT;
    w.a_rule_would_hold(late);
    assert_eq!((w.judge(late), w.state(late)), (Decision::Kept, GATED));
}

#[tokio::test]
async fn a_near_clock_wait_takes_the_stall_latch_down_before_any_judgement() {
    let mut w = World::listed();
    let late = w.stalled_and_judged().await;
    let latched = w.state(late);
    w.hold_the_clock_so_the_next_page_is_due_in(Duration::from_secs(10));
    let refused = w.round(Says::Behind, &[Ask::Page]).await.unwrap();
    assert_eq!(refused.clock_refused, 1, "premise: refused for its clock");
    assert_eq!((latched, w.state(late)), (STALLED, GATED));
}

#[tokio::test]
async fn a_page_not_due_for_longer_than_the_wait_stalls_and_does_not_gate_again() {
    let mut w = World::listed();
    w.one_page().await;
    w.hold_the_clock_so_the_next_page_is_due_in(Duration::from_secs(3_600));
    for _ in 0..2 {
        let refused = w.round(Says::Behind, &[Ask::Page]).await.unwrap();
        assert_eq!(refused.clock_refused, 1, "premise: refused for its clock");
    }
    let late = Clock::now() + PAST_THE_WAIT;
    w.a_rule_would_hold(late);
    w.judge(late);
    let judged = w.state(late);
    let changes = watching(&w.catch_up);
    let refused = w.round(Says::Behind, &[Ask::Page]).await.unwrap();
    assert_eq!(refused.clock_refused, 1, "premise: refused for its clock");
    assert_eq!(
        (judged, w.state(late), woken_since(&changes)),
        (STALLED, STALLED, false),
        "(once judged; after the next attempt, before a judgement; whether anyone was woken)"
    );
}

#[tokio::test]
async fn a_clock_wait_counts_as_movement_only_until_the_time_it_first_said() {
    let mut w = World::listed();
    w.one_page().await;
    let t0 = Clock::now();
    for after in [0, 60] {
        w.stalls.set_hold_clock_for_test(Some(t0 + Duration::from_secs(after)));
        // Due soon each time, as from a sender whose clock runs ahead and keeps writing.
        w.hold_the_clock_so_the_next_page_is_due_in(Duration::from_secs(10));
        let refused = w.round(Says::Behind, &[Ask::Page]).await.unwrap();
        assert_eq!(refused.clock_refused, 1, "premise: refused for its clock");
    }
    let late = t0 + Duration::from_secs(60) + PAST_THE_WAIT;
    w.a_rule_would_hold(late);
    assert_eq!((w.judge(late), w.state(late)), (Decision::Kept, STALLED));
}

// ---------------------------------------------------------------------------
// When a pull marks
// ---------------------------------------------------------------------------

#[tokio::test]
async fn a_pull_that_begins_marks_at_its_ask() {
    let mut w = World::listed();
    assert!(!w.catch_up.is_set(), "premise: unmarked");
    w.a_failed_round().await;
    assert_eq!(w.catch_up.reason(), Some(CatchUpReason::Snapshot));
}

/// Makes each write of the marker fail until the directory returned is removed: it stands
/// where the write's temporary file goes.
fn in_the_way_of_marker_writes(w: &World) -> std::path::PathBuf {
    let in_the_way = w.marker_dir.path().join(format!("{FILE}.tmp"));
    std::fs::create_dir(&in_the_way).unwrap();
    in_the_way
}

/// A held pull whose second page arrives while the marker is deleted and the marker write fails,
/// leaving the pull held at one page with an unwritten marker failure recorded.
async fn a_held_page_whose_mark_fails(w: &mut World) {
    w.one_page().await;
    w.operator_deletes_the_marker();
    let _fail = crate::catchup::hooks::fail_next_write(w.catch_up.marker_path());
    let applied = Rc::new(Cell::new(false));
    let _apply_hook = {
        let applied = Rc::clone(&applied);
        test_hooks::before_a_page_is_applied(move || applied.set(true))
    };
    let result = w.round(Says::Behind, &[Ask::Page]).await;
    assert!(
        matches!(result, Err(ProtocolError::Local(_))),
        "marker write failure at page arrival must fail the join locally: {result:?}"
    );
    assert!(!applied.get(), "a page whose marker write fails must not be applied");
    assert_eq!(
        (w.catch_up.is_set(), w.pages()),
        (false, Some(1)),
        "premise: pull stays at page 1 and the member is not marked"
    );
}

#[tokio::test]
async fn a_pull_whose_begins_mark_fails_fails_the_join_without_asking_for_a_page() {
    let mut w = World::listed();
    let _fail = crate::catchup::hooks::fail_next_write(w.catch_up.marker_path());
    let result = w.round(Says::Behind, &[Ask::Page]).await;
    assert!(
        matches!(result, Err(ProtocolError::Local(_))),
        "marker write failure at pull begin must fail the join locally: {result:?}"
    );
    assert!(!w.catch_up.is_set(), "failed marker write must not mark in memory");
    assert!(!w.asked.contains(&"snapshot"), "must fail before asking for a snapshot page");
    assert_eq!(w.pages(), None, "no snapshot progress should be recorded");
    assert!(w.stalls.holds.is_empty(), "a failed begin must not record a pull hold");
    assert!(
        w.j.get_collection("shop", "orders").is_err(),
        "no snapshot data may be applied while unmarked"
    );
    // Once marker writes recover, the next round begins normally, marks, and lands a page.
    drop(_fail);
    w.one_page().await;
    assert_eq!(w.catch_up.reason(), Some(CatchUpReason::Snapshot));
    assert_eq!(w.pages(), Some(1));
}

#[tokio::test]
async fn a_page_whose_mark_fails_fails_the_join_without_applying_the_page() {
    let mut w = World::listed();
    a_held_page_whose_mark_fails(&mut w).await;
    // A subsequent ask while marker writes still fail also fails before requesting a page.
    let _fail_again = crate::catchup::hooks::fail_next_write(w.catch_up.marker_path());
    let result = w.round(Says::Behind, &[Ask::Page]).await;
    assert!(
        matches!(result, Err(ProtocolError::Local(_))),
        "unwritten marker retry failure must fail the join locally: {result:?}"
    );
    assert!(
        !w.asked.contains(&"snapshot"),
        "must fail before asking for a snapshot page when retry mark fails"
    );
    assert_eq!(w.pages(), Some(1), "progress must stay at page 1");
}

#[tokio::test]
async fn a_held_pulls_failed_mark_is_made_at_the_pulls_next_ask() {
    let mut w = World::listed();
    a_held_page_whose_mark_fails(&mut w).await;
    w.a_failed_round().await;
    assert_eq!(w.catch_up.reason(), Some(CatchUpReason::Snapshot));
}

#[tokio::test]
async fn a_held_pulls_failed_mark_is_made_at_a_tick_with_no_ask_after_it() {
    let mut w = World::listed();
    a_held_page_whose_mark_fails(&mut w).await;
    let now = Clock::now();
    // The tick that marks reads nothing newer than the mark, so no rule of its own clears it.
    let decision = w.judge(now);
    assert_eq!((decision, w.catch_up.reason()), (Decision::Kept, Some(CatchUpReason::Snapshot)));
}

/// What a round that failed on the marker must have left alone: no page asked for or applied, no
/// pull held beyond `pages`, and the marker as it was held, the member still gated.
fn assert_the_failed_round_changed_nothing(
    w: &World,
    result: &Result<SyncOutcome, ProtocolError>,
    applied: &Cell<bool>,
    pages: Option<usize>,
    held: CatchUpReason,
) {
    assert!(
        matches!(result, Err(ProtocolError::Local(_))),
        "the round must fail locally, not end having landed nothing: {result:?}"
    );
    assert!(!applied.get(), "no page may be applied after the marker could not be kept");
    assert_eq!(w.pages(), pages, "the pull must not move");
    assert_eq!(w.stalls.holds.is_empty(), pages.is_none(), "no pull hold may be recorded");
    assert_eq!(w.catch_up.reason(), Some(held), "the held marker is as it was");
    assert_eq!(w.state(Clock::now()), GATED, "the member stays gated");
}

/// The held `restored` marker's file is gone and a mark that would put it back fails to write it,
/// then a file is there again (a rename that failed to report itself): the marker is held, its
/// file is there, and the last write of it failed.
fn the_last_write_of_a_held_restored_marker_failed(w: &mut World) {
    std::fs::remove_file(w.marker_dir.path().join(FILE)).unwrap();
    {
        let _fail = crate::catchup::hooks::fail_next_write(w.catch_up.marker_path());
        let again = w.catch_up.mark(CatchUpReason::Restored);
        assert!(again.is_err(), "premise: the write of the marker fails");
    }
    crate::catchup::write_marker(w.marker_dir.path(), CatchUpReason::Restored).unwrap();
    assert!(w.marker_dir.path().join(FILE).exists(), "premise: the file is there");
}

/// A member holds a `restored` marker, the first snapshot mark is yet to come, and the file is
/// gone or the last write of it failed. The mark must keep the marker on disk, and cannot.
async fn a_first_snapshot_mark_that_cannot_keep_the_marker_on_disk(
    w: &mut World,
    file_is_gone: bool,
) -> (Result<SyncOutcome, ProtocolError>, Rc<Cell<bool>>) {
    w.catch_up.mark(CatchUpReason::Restored).unwrap();
    if file_is_gone {
        // Deleted and not yet read by a refresh: the marker is still held in memory.
        std::fs::remove_file(w.marker_dir.path().join(FILE)).unwrap();
    } else {
        the_last_write_of_a_held_restored_marker_failed(w);
    }
    assert_eq!(w.catch_up.reason(), Some(CatchUpReason::Restored), "premise: held in memory");
    let _fail = crate::catchup::hooks::fail_next_write(w.catch_up.marker_path());
    let applied = Rc::new(Cell::new(false));
    let _apply_hook = {
        let applied = Rc::clone(&applied);
        test_hooks::before_a_page_is_applied(move || applied.set(true))
    };
    let result = w.round(Says::Behind, &[Ask::Page]).await;
    assert!(!w.asked.contains(&"snapshot"), "must fail before asking for a snapshot page");
    (result, applied)
}

#[tokio::test]
async fn a_begin_whose_held_marker_file_is_gone_fails_the_join_and_applies_nothing() {
    let mut w = World::listed();
    let (result, applied) =
        a_first_snapshot_mark_that_cannot_keep_the_marker_on_disk(&mut w, true).await;
    assert_the_failed_round_changed_nothing(&w, &result, &applied, None, CatchUpReason::Restored);
}

#[tokio::test]
async fn a_begin_whose_held_marker_failed_its_last_write_fails_the_join_and_applies_nothing() {
    let mut w = World::listed();
    let (result, applied) =
        a_first_snapshot_mark_that_cannot_keep_the_marker_on_disk(&mut w, false).await;
    assert_the_failed_round_changed_nothing(&w, &result, &applied, None, CatchUpReason::Restored);
}

/// A held pull whose marker the operator deleted, and which a `restored` mark has since put
/// back: a snapshot has not been counted since, so the next page's mark is the first.
async fn a_held_pull_with_a_restored_marker_and_no_snapshot_counted(w: &mut World) {
    w.one_page().await;
    w.operator_deletes_the_marker();
    w.catch_up.mark(CatchUpReason::Restored).unwrap();
    assert_eq!(w.pages(), Some(1), "premise: the pull is held at one page");
}

#[tokio::test]
async fn a_page_whose_held_marker_file_is_gone_fails_the_join_and_applies_nothing() {
    let mut w = World::listed();
    a_held_pull_with_a_restored_marker_and_no_snapshot_counted(&mut w).await;
    std::fs::remove_file(w.marker_dir.path().join(FILE)).unwrap();
    let _fail = crate::catchup::hooks::fail_next_write(w.catch_up.marker_path());
    let applied = Rc::new(Cell::new(false));
    let _apply_hook = {
        let applied = Rc::clone(&applied);
        test_hooks::before_a_page_is_applied(move || applied.set(true))
    };
    let result = w.round(Says::Behind, &[Ask::Page]).await;
    assert_the_failed_round_changed_nothing(
        &w,
        &result,
        &applied,
        Some(1),
        CatchUpReason::Restored,
    );
}

#[tokio::test]
async fn a_page_whose_held_marker_failed_its_last_write_fails_the_join_and_applies_nothing() {
    let mut w = World::listed();
    a_held_pull_with_a_restored_marker_and_no_snapshot_counted(&mut w).await;
    the_last_write_of_a_held_restored_marker_failed(&mut w);
    let _fail = crate::catchup::hooks::fail_next_write(w.catch_up.marker_path());
    let applied = Rc::new(Cell::new(false));
    let _apply_hook = {
        let applied = Rc::clone(&applied);
        test_hooks::before_a_page_is_applied(move || applied.set(true))
    };
    let result = w.round(Says::Behind, &[Ask::Page]).await;
    assert_the_failed_round_changed_nothing(
        &w,
        &result,
        &applied,
        Some(1),
        CatchUpReason::Restored,
    );
}

/// A page that fails the join on its marker is a fault of this member's own, not a page that
/// landed nothing: a member serving through the stall latch is gated by it, and stays so.
#[tokio::test]
async fn a_page_whose_mark_fails_closes_the_stall_latch_and_leaves_it_closed() {
    let mut w = World::listed();
    w.one_page().await;
    // A member that holds the weakest marker over a pull that has since stalled.
    crate::catchup::write_marker(w.marker_dir.path(), CatchUpReason::SeededEmpty).unwrap();
    w.catch_up = CatchUp::open(w.marker_dir.path(), WAIT);
    w.stalls.set_catch_up(Some(Arc::clone(&w.catch_up)));
    w.a_failed_round().await;
    let late = Clock::now() + PAST_THE_WAIT;
    w.a_rule_would_hold(late);
    w.judge(late);
    assert_eq!(w.state(late), STALLED, "premise: the stall latch is open");
    let _fail = crate::catchup::hooks::fail_next_write(w.catch_up.marker_path());
    let applied = Rc::new(Cell::new(false));
    let _apply_hook = {
        let applied = Rc::clone(&applied);
        test_hooks::before_a_page_is_applied(move || applied.set(true))
    };
    let result = w.round(Says::Behind, &[Ask::Page]).await;
    assert!(
        matches!(result, Err(ProtocolError::Local(_))),
        "the round must fail locally: {result:?}"
    );
    assert!(!applied.get(), "no page may be applied after the marker could not be written");
    assert_eq!(
        (w.pages(), w.catch_up.reason(), w.state(late)),
        (Some(1), Some(CatchUpReason::SeededEmpty), GATED),
        "(pages; the held marker, unchanged; gated, and not through the latch)"
    );
}

/// A write that failed while a marker was held is forgotten with the marker: after the
/// operator's delete neither an ask nor a tick marks again.
#[tokio::test]
async fn the_operators_delete_stands_after_a_mark_whose_write_failed() {
    let mut w = World::listed();
    w.one_page().await;
    let in_the_way = in_the_way_of_marker_writes(&w);
    let refused = w.catch_up.mark(CatchUpReason::Restored);
    std::fs::remove_dir(&in_the_way).unwrap();
    assert!(refused.is_err(), "premise: the stronger mark's write fails");
    w.operator_deletes_the_marker();
    w.a_failed_round().await;
    w.judge(Clock::now());
    assert_eq!(w.state(Clock::now()), CLEAR);
}

#[tokio::test]
async fn the_operators_delete_stands_through_failed_attempts_of_a_held_pull() {
    let mut w = World::listed();
    w.one_page().await;
    assert!(w.catch_up.is_set(), "premise: marked");
    w.operator_deletes_the_marker();
    w.a_failed_round().await;
    w.a_failed_round().await;
    assert_eq!((w.state(Clock::now()), w.catch_up.holds_owner_work()), (CLEAR, false));
}

#[tokio::test]
async fn the_operators_delete_stands_where_the_peer_is_not_listed() {
    let mut w = World::new(Some(&["b"]));
    w.one_page().await;
    assert!(w.catch_up.is_set(), "premise: marked");
    w.operator_deletes_the_marker();
    w.a_failed_round().await;
    w.a_failed_round().await;
    assert_eq!(w.state(Clock::now()), CLEAR);
}

#[tokio::test]
async fn the_operators_delete_stands_without_membership() {
    let mut w = World::new(None);
    w.one_page().await;
    assert!(w.catch_up.is_set(), "premise: marked");
    w.operator_deletes_the_marker();
    w.a_failed_round().await;
    w.a_failed_round().await;
    assert_eq!(w.state(Clock::now()), CLEAR);
}

#[tokio::test]
async fn a_page_that_arrives_after_the_operators_delete_marks_before_it_is_applied() {
    let mut w = World::listed();
    w.one_page().await;
    w.operator_deletes_the_marker();
    let seen = Rc::new(Cell::new(None));
    let _hook = {
        let (seen, catch_up) = (Rc::clone(&seen), Arc::clone(&w.catch_up));
        test_hooks::before_a_page_is_applied(move || seen.set(Some(catch_up.is_set())))
    };
    w.one_page().await;
    assert_eq!(seen.get(), Some(true), "marked at the instant of the apply");
}

#[tokio::test]
async fn a_page_that_lands_gates_a_stalled_member_before_it_is_applied() {
    let mut w = World::listed();
    let late = w.stalled_and_judged().await;
    let latched = w.state(late);
    let changes = watching(&w.catch_up);
    let during = Rc::new(Cell::new(None));
    let _hook = {
        let (during, catch_up) = (Rc::clone(&during), Arc::clone(&w.catch_up));
        test_hooks::before_a_page_is_applied(move || during.set(Some(catch_up.gated(late))))
    };
    w.one_page().await;
    assert_eq!(
        (latched, during.get(), w.state(late), woken_since(&changes)),
        (STALLED, Some(true), GATED, true),
        "(latched; gated at the apply; after it; whether streams were woken)"
    );
}

#[tokio::test]
async fn a_bad_page_leaves_the_stall_latch_as_it_was_and_wakes_nobody() {
    let mut w = World::with_field_merges();
    let late = w.stalled_and_judged().await;
    let latched = w.state(late);
    let changes = watching(&w.catch_up);
    let result = w.round(Says::Behind, &[Ask::BadPage]).await;
    assert!(result.is_err(), "premise: the page is refused: {result:?}");
    assert_eq!((latched, w.state(late), woken_since(&changes)), (STALLED, STALLED, false));
}

#[tokio::test]
async fn a_proof_arriving_between_the_two_steps_gates_and_wakes_though_the_page_lands_nothing() {
    let mut w = World::with_field_merges();
    // Held `restored` already, from a lower proof, so that the proof between the steps gates the
    // held marker again: the arm that wakes only where the member read as open. A stronger mark
    // would wake of itself.
    let prove = |catch_up: &CatchUp, lost_max: u64, at: Clock| {
        let from = NodeId::from_bytes([3; 16]);
        catch_up.mark_proven(CatchUpReason::Restored, from, Hlc::new(lost_max, 0), at).unwrap();
    };
    prove(&w.catch_up, 3, Clock::now());
    let late = w.stalled_and_judged().await;
    assert_eq!(w.catch_up.reason(), Some(CatchUpReason::Restored), "premise: held restored");
    let latched = w.state(late);
    let changes = watching(&w.catch_up);
    let _hook = {
        let catch_up = Arc::clone(&w.catch_up);
        test_hooks::before_a_page_is_applied(move || prove(&catch_up, 5, late))
    };
    let result = w.round(Says::Behind, &[Ask::BadPage]).await;
    assert!(result.is_err(), "premise: the page is refused: {result:?}");
    assert_eq!((latched, w.state(late), woken_since(&changes)), (STALLED, GATED, true));
}

// ---------------------------------------------------------------------------
// The latch
// ---------------------------------------------------------------------------

#[tokio::test]
async fn no_latch_opens_where_no_rule_holds() {
    for armed in [false, true] {
        let mut w = World::listed();
        w.one_page().await;
        w.a_failed_round().await;
        let begun = Clock::now();
        if armed {
            w.catch_up.arm_replay_at(Hlc::new(50, 0), None, begun).unwrap();
            // A and B are first seen here, so that their owed hold is past at the judgement
            // the row reads: inside it no rule is looked at.
            w.judge_with(begun, w.catch_up.marks_seen(), &ahead());
        }
        let late = begun + PAST_THE_WAIT;
        w.a_rule_would_hold(late);
        assert_eq!(w.without_the_pulls(late, &ahead()), Decision::Kept, "premise: no rule");
        let decision = w.judge_with(late, w.catch_up.marks_seen(), &ahead());
        assert_eq!((decision, w.state(late)), (Decision::Kept, GATED), "armed: {armed}");
    }
}

#[tokio::test]
async fn no_latch_opens_in_a_tick_during_which_evidence_arrived() {
    let mut w = World::listed();
    w.one_page().await;
    w.a_failed_round().await;
    let late = Clock::now() + PAST_THE_WAIT;
    w.a_rule_would_hold(late);
    let since = w.catch_up.marks_seen();
    w.catch_up
        .mark_proven(CatchUpReason::Restored, NodeId::from_bytes([3; 16]), Hlc::new(5, 0), late)
        .unwrap();
    w.judge_with(late, since, &covered());
    let that_tick = w.state(late);
    w.judge(late);
    assert_eq!((that_tick, w.state(late)), (GATED, STALLED));
}

#[tokio::test]
async fn a_peer_seen_ahead_does_not_gate_a_latched_member_again() {
    let mut w = World::listed();
    let late = w.stalled_and_judged().await;
    let latched = w.state(late);
    let later = late + Duration::from_secs(5);
    w.judge_with(later, w.catch_up.marks_seen(), &ahead());
    assert_eq!((latched, w.state(later)), (STALLED, STALLED));
}

#[tokio::test]
async fn a_second_pull_that_begins_gates_at_its_ask() {
    let mut w = World::listed();
    let late = w.stalled_and_judged().await;
    let latched = w.state(late);
    let (c, _c_dir) = a_sender("invoices");
    w.members.as_ref().unwrap().insert_for_test(c_at(), c.node_id());
    let changes = watching(&w.catch_up);
    let result = w
        .round_to(&c, c_at(), c.node_id(), Says::Behind, &[Ask::Cut], &RoundClock::default())
        .await;
    assert!(result.is_err(), "premise: C's first ask fails: {result:?}");
    let (at_the_ask, woken) = (w.state(late), woken_since(&changes));
    w.judge(late);
    assert_eq!(
        (latched, at_the_ask, woken, w.state(late)),
        (STALLED, GATED, true, GATED),
        "(latched; after C's ask; whether streams were woken; judged)"
    );
}

#[tokio::test]
async fn a_moving_pull_held_again_once_its_peer_is_listed_closes_the_latch_at_the_judgement() {
    let mut w = World::listed();
    // C's pull moves, and C is not listed: it is not held.
    let (c, _c_dir) = a_sender("invoices");
    let _ = w
        .round_to(
            &c,
            c_at(),
            c.node_id(),
            Says::Behind,
            &[Ask::Page, Ask::Cut],
            &RoundClock::default(),
        )
        .await;
    let late = w.stalled_and_judged().await;
    let latched = w.state(late);
    w.members.as_ref().unwrap().insert_for_test(c_at(), c.node_id());
    let changes = watching(&w.catch_up);
    w.judge(late);
    assert_eq!((latched, w.state(late), woken_since(&changes)), (STALLED, GATED, true));
}

#[tokio::test]
async fn with_both_latches_the_owed_replay_is_named_and_the_stall_after_it() {
    let mut w = World::listed();
    w.one_page().await;
    w.a_failed_round().await;
    let armed = Clock::now();
    w.catch_up.arm_replay_at(Hlc::new(50, 0), None, armed).unwrap();
    w.catch_up.replay_finished(b());
    // A is first seen live here, so its hold runs from here.
    w.judge(armed);
    let late = armed + PAST_THE_WAIT;
    w.judge(late);
    let both = (w.catch_up.unknown_because(late), w.catch_up.stalled_pulls().len());
    w.catch_up.replay_finished(w.a.node_id());
    let later = late + Duration::from_secs(5);
    w.judge(later);
    assert_eq!(
        (both, w.state(later)),
        ((Some(UnknownCause::OwedReplay), 1), STALLED),
        "(the cause and the stalled pulls while A owes; the state once it has answered)"
    );
}

// ---------------------------------------------------------------------------
// The ways out of the latch
// ---------------------------------------------------------------------------

#[tokio::test]
async fn a_latched_member_clears_once_the_pull_completes() {
    let mut w = World::listed();
    let late = w.stalled_and_judged().await;
    let latched = w.state(late);
    w.round(Says::Behind, &EVERY_PAGE).await.unwrap();
    assert_eq!(w.pages(), None, "premise: the pull completed");
    assert_eq!((latched, w.judge(late)), (STALLED, Decision::Cleared("dominance")));
}

#[tokio::test]
async fn a_latched_member_clears_once_the_peer_leaves_the_list() {
    let mut w = World::listed();
    let late = w.stalled_and_judged().await;
    let latched = w.state(late);
    let without_a = Members::default();
    without_a.insert_for_test(b_at(), b());
    w.members = Some(without_a);
    assert_eq!((latched, w.judge(late)), (STALLED, Decision::Cleared("dominance")));
}

#[tokio::test]
async fn the_latch_drops_when_the_peer_leaves_though_nobody_is_reached_that_tick() {
    let mut w = World::listed();
    w.one_page().await;
    w.a_failed_round().await;
    w.catch_up.arm_replay_at(Hlc::new(50, 0), None, Clock::now()).unwrap();
    w.catch_up.replay_finished(b());
    w.catch_up.replay_finished(w.a.node_id());
    let late = Clock::now() + PAST_THE_WAIT;
    w.judge(late);
    let latched = w.state(late);
    let without_a = Members::default();
    without_a.insert_for_test(b_at(), b());
    w.members = Some(without_a);
    // The replay is settled at the first judgement, so this tick runs past the early returns.
    let later = late + PAST_THE_WAIT;
    w.judge_with(later, w.catch_up.marks_seen(), &[]);
    assert_eq!((latched, w.state(later)), (STALLED, GATED));
}

#[tokio::test]
async fn the_latch_drops_when_the_peer_leaves_on_a_tick_the_start_race_guard_holds() {
    let mut w = World::listed();
    w.one_page().await;
    w.a_failed_round().await;
    let late = Clock::now() + PAST_THE_WAIT;
    w.a_rule_would_hold(late);
    // Three are expected, and J, A and B are three. This tick is the first to tell the replay
    // of a contact, so the start-race guard's window opens here.
    w.judge_expecting(3, late);
    let latched = w.state(late);
    let without_a = Members::default();
    without_a.insert_for_test(b_at(), b());
    w.members = Some(without_a);
    // Inside the window, with A gone, two are listed of three: the guard holds, and the
    // judgement leaves early. B is reached and covered, so a judgement that went on to the
    // rules would clear.
    let soon = late + Duration::from_secs(5);
    let changes = watching(&w.catch_up);
    let decision = w.judge_expecting(3, soon);
    assert_eq!(
        (latched, decision, w.state(soon), woken_since(&changes)),
        (STALLED, Decision::Kept, GATED, true),
        "(latched; what the guard's tick decided; the state after it; whether streams were woken)"
    );
}

#[tokio::test]
async fn the_latch_drops_with_nobody_reached_while_armed_so_the_member_gates_once_nobody_owes() {
    let mut w = World::listed();
    w.one_page().await;
    w.a_failed_round().await;
    let armed = Clock::now();
    w.catch_up.arm_replay_at(Hlc::new(50, 0), None, armed).unwrap();
    // A and B, which both owe, are first seen live here, so their holds run from here.
    w.judge(armed);
    let late = armed + PAST_THE_WAIT;
    w.judge(late);
    let latched = (w.state(late), w.catch_up.stalled_pulls().len());
    w.members = Some(Members::default());
    // Both have only just left, so both still owe; B was last reached before the window. The
    // judgement leaves early, and the owed latch keeps the member `unknown`.
    let gone = late + PAST_THE_WAIT;
    let first = w.judge_with(gone, w.catch_up.marks_seen(), &[]);
    let as_they_leave = (first, w.state(gone), w.catch_up.stalled_pulls().len());
    // The dwell on, both have left with neither having answered: nobody owes and the owed latch
    // drops, but the replay stays armed, so this judgement leaves early too. A stall latch
    // still open here would be all that let the member serve.
    let dwelt = gone + w.catch_up.dwell();
    let second = w.judge_with(dwelt, w.catch_up.marks_seen(), &[]);
    assert!(
        w.catch_up.replay_armed() && w.catch_up.owed_members().is_empty(),
        "premise: still armed, and nobody owes"
    );
    let owed: State = (true, false, Some(UnknownCause::OwedReplay));
    assert_eq!(
        (latched, as_they_leave, (second, w.state(dwelt))),
        ((owed, 1), (Decision::Kept, owed, 0), (Decision::Kept, GATED)),
        "(latched, with its stalled pulls; the tick they left; the tick the dwell ran out)"
    );
}

#[tokio::test]
async fn a_latched_member_clears_once_the_peer_has_nothing_to_pull() {
    let mut w = World::listed();
    let late = w.stalled_and_judged().await;
    let latched = w.state(late);
    w.round(Says::Nothing, &[]).await.unwrap();
    assert_eq!(w.pages(), None, "premise: the cursor is dropped");
    assert_eq!((latched, w.judge(late)), (STALLED, Decision::Cleared("dominance")));
}

#[tokio::test]
async fn a_latched_member_clears_once_the_peer_serves_a_window() {
    let mut w = World::listed();
    let late = w.stalled_and_judged().await;
    let latched = w.state(late);
    w.round(Says::Window, &[]).await.unwrap();
    assert_eq!(w.pages(), None, "premise: the cursor is dropped");
    assert_eq!((latched, w.judge(late)), (STALLED, Decision::Cleared("dominance")));
}

#[tokio::test]
async fn a_latch_with_nothing_stalled_gates_again_and_wakes_where_no_rule_holds() {
    let mut w = World::listed();
    let late = w.stalled_and_judged().await;
    let latched = w.state(late);
    w.round(Says::Nothing, &[]).await.unwrap();
    assert_eq!(w.pages(), None, "premise: the cursor is dropped");
    let changes = watching(&w.catch_up);
    w.judge_with(late, w.catch_up.marks_seen(), &ahead());
    assert_eq!((latched, w.state(late), woken_since(&changes)), (STALLED, GATED, true));
}

// ---------------------------------------------------------------------------
// The pull with no page
// ---------------------------------------------------------------------------

#[tokio::test]
async fn a_pull_with_no_page_holds_the_marker_and_then_stalls() {
    let mut w = World::listed();
    let mut decisions = Vec::new();
    for _ in 0..3 {
        w.a_failed_round().await;
        assert_eq!(w.pages(), Some(0), "premise: a pull with no page");
        let now = Clock::now();
        w.a_rule_would_hold(now);
        decisions.push(w.judge(now));
    }
    let late = Clock::now() + PAST_THE_WAIT;
    decisions.push(w.judge(late));
    assert_eq!(
        (decisions, w.state(late)),
        (vec![Decision::Kept; 4], STALLED),
        "(each judgement; the state past the wait)"
    );
}

#[tokio::test]
async fn a_join_restarted_and_cut_before_a_page_is_held_and_moved() {
    let mut w = World::with_a_join_that_restarts();
    let _ = w.round(Says::Behind, &[Ask::ButNotTheLast; 64]).await;
    assert!(w.pages() >= Some(1), "premise: every page but the last: {:?}", w.pages());
    w.a_failed_round().await;
    // The last page restarts the join, and the round is cut before page one lands again.
    let _ = w.round(Says::Behind, &[Ask::Page, Ask::Cut]).await;
    assert_eq!(
        (w.pages(), w.j.snapshot_join_restarts()),
        (Some(0), 1),
        "premise: restarted, with no page"
    );
    let late = Clock::now() + PAST_THE_WAIT;
    w.a_rule_would_hold(late);
    assert_eq!((w.judge(late), w.state(late)), (Decision::Kept, GATED));
}

#[tokio::test]
async fn the_operators_delete_stands_through_attempts_of_a_pull_with_no_page() {
    let mut w = World::listed();
    w.a_failed_round().await;
    assert!(w.catch_up.is_set(), "premise: marked");
    w.operator_deletes_the_marker();
    w.a_failed_round().await;
    w.a_failed_round().await;
    assert_eq!(w.state(Clock::now()), CLEAR);
}

// ---------------------------------------------------------------------------
// This member's own failures
// ---------------------------------------------------------------------------

/// What `f` returns, with the warnings it logged.
fn warnings_during<T>(f: impl FnOnce() -> T) -> (T, Vec<String>) {
    let written: Arc<std::sync::Mutex<Vec<u8>>> = Arc::default();
    let _not_alone = a_second_dispatcher();
    let sink = Arc::clone(&written);
    let subscriber = tracing_subscriber::fmt()
        .with_writer(move || Sink(Arc::clone(&sink)))
        .with_max_level(tracing::Level::WARN)
        .with_ansi(false)
        .finish();
    let out = tracing::subscriber::with_default(subscriber, f);
    let text = String::from_utf8(written.lock().unwrap().clone()).unwrap();
    (out, text.lines().map(String::from).collect())
}

struct Sink(Arc<std::sync::Mutex<Vec<u8>>>);

impl std::io::Write for Sink {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// The warnings among `lines` that lay a fault of this member's own storage, in a round with
/// `peer`, quoting the fault the test armed.
fn own_fault_warnings(lines: &[String], peer: NodeId) -> usize {
    lines
        .iter()
        .filter(|line| {
            line.contains("own storage")
                && line.contains(ARMED_FAULT)
                && line.contains(&peer.to_string())
        })
        .count()
}

/// A dial of A refused: the end of a round that counts against A's pull. No stream here can
/// refuse a dial, so the error is built.
fn a_refused_dial_of_a(w: &mut World) {
    let refused = Err(ProtocolError::Io(std::io::ErrorKind::ConnectionRefused.into()));
    w.stalls.round_ended(a_at(), w.members.as_ref(), &refused);
}

/// The replay of J's own origin armed, B having answered it, and A first seen at the returned
/// time, so that A's owed hold is past [`PAST_THE_WAIT`] later.
fn armed_with_a_owing(w: &World) -> Clock {
    let begun = Clock::now();
    w.catch_up.arm_replay_at(Hlc::new(50, 0), None, begun).unwrap();
    w.catch_up.replay_finished(b());
    w.judge(begun);
    begun
}

fn a_lost_write(w: &World) -> Says {
    Says::LostWrite { me: w.j.node_id(), epoch: w.j.epoch() }
}

#[test]
fn a_local_storage_failure_is_local_whatever_the_caller_offers() {
    use kimmy_storage::StorageError as E;
    let full = E::Io(std::io::ErrorKind::StorageFull.into());
    let mapped = from_storage(full, ProtocolError::Malformed);
    assert!(matches!(mapped, ProtocolError::Local(_)), "this member's own: {mapped:?}");
    let unreadable = E::Corrupt("a document too short".into());
    let mapped = from_storage(unreadable, ProtocolError::Malformed);
    assert!(matches!(mapped, ProtocolError::Malformed(_)), "the sender's: {mapped:?}");
    // A stop is local to this member too, and stays a stop.
    let stopping = E::Stopping(kimmy_storage::StopReason::Shutdown);
    let mapped = from_storage(stopping, ProtocolError::Malformed);
    assert!(matches!(mapped, ProtocolError::Stopping(_)), "a stop: {mapped:?}");
}

/// A guard on the source text: in the functions of a pull's round, no statement that reads this
/// member's own store calls its failure a malformed frame of the peer's.
#[test]
fn no_read_of_this_members_own_in_a_pull_round_is_called_the_peers_fault() {
    let source = include_str!("../transport.rs");
    let mut found = Vec::new();
    for name in ["async fn sync_round<", "fn behind_beyond_horizon(", "async fn ask_divergence<"] {
        let from = &source[source.find(name).expect("premise: the function")..];
        let body = &from[..from.find("\n}\n").expect("premise: its end")];
        for statement in body.split(';') {
            let dense: String = statement.split_whitespace().collect();
            if dense.contains("engine.")
                && dense.contains("map_err(")
                && dense.contains("ProtocolError::Malformed(")
            {
                found.push(dense);
            }
        }
    }
    assert!(found.is_empty(), "own reads called the peer's fault: {found:#?}");
}

#[tokio::test]
async fn pages_that_fail_on_this_members_own_storage_keep_it_gated_and_name_the_fault() {
    let mut w = World::listed();
    w.one_page().await;
    a_refused_dial_of_a(&mut w);
    let late = Clock::now() + PAST_THE_WAIT;
    let mut seen = Vec::new();
    for after in [0, 60, 601] {
        w.j.fail_next_for_test(FailPoint::SnapshotPageApply, 1);
        let result = w.round(Says::Behind, &[Ask::Page]).await;
        assert!(
            format!("{result:?}").contains(ARMED_FAULT),
            "premise: the apply fails on the armed fault: {result:?}"
        );
        let at = late + Duration::from_secs(after);
        w.a_rule_would_hold(at);
        let (_, lines) = warnings_during(|| w.judge(at));
        seen.push((w.state(at), own_fault_warnings(&lines, w.a.node_id())));
    }
    assert_eq!(
        seen,
        vec![(GATED, 1), (GATED, 0), (GATED, 1)],
        "(the state; warnings of the fault): at once, not at one minute, again at ten"
    );
}

#[tokio::test]
async fn a_page_that_fails_on_this_members_own_storage_gates_a_stalled_member_and_wakes() {
    let mut w = World::listed();
    let late = w.stalled_and_judged().await;
    let latched = w.state(late);
    let changes = watching(&w.catch_up);
    w.j.fail_next_for_test(FailPoint::SnapshotPageApply, 1);
    let result = w.round(Says::Behind, &[Ask::Page]).await;
    assert!(format!("{result:?}").contains(ARMED_FAULT), "premise: {result:?}");
    assert_eq!((latched, w.state(late), woken_since(&changes)), (STALLED, GATED, true));
}

/// The control of the two rows above: a page that fails for the sender's fault counts.
#[tokio::test]
async fn pages_that_are_the_senders_fault_count_and_the_pull_stalls() {
    let mut w = World::with_field_merges();
    w.one_page().await;
    for _ in 0..2 {
        let result = w.round(Says::Behind, &[Ask::BadPage]).await;
        assert!(result.is_err(), "premise: the page is refused: {result:?}");
    }
    let late = Clock::now() + PAST_THE_WAIT;
    w.a_rule_would_hold(late);
    assert_eq!((w.judge(late), w.state(late)), (Decision::Kept, STALLED));
}

#[tokio::test]
async fn a_replay_that_fails_on_this_members_own_storage_takes_back_what_was_counted() {
    let mut w = World::listed();
    w.one_page().await;
    a_refused_dial_of_a(&mut w);
    let begun = armed_with_a_owing(&w);
    let mut seen = Vec::new();
    for after in [0, 60] {
        w.j.fail_next_for_test(FailPoint::BatchApply, 1);
        let lost = a_lost_write(&w);
        let result = w.round(lost, &[]).await;
        assert!(format!("{result:?}").contains(ARMED_FAULT), "premise: {result:?}");
        assert!(!w.asked.contains(&"snapshot"), "premise: ahead of the whole ask");
        let at = begun + PAST_THE_WAIT + Duration::from_secs(after);
        w.a_rule_would_hold(at);
        let (_, lines) = warnings_during(|| w.judge(at));
        seen.push((w.state(at), own_fault_warnings(&lines, w.a.node_id())));
    }
    assert_eq!(seen, vec![(GATED, 1), (GATED, 0)], "(the state; warnings of the fault)");
}

/// With the owed latch open beside it, what the take-back moves is the stalled list.
#[tokio::test]
async fn a_replay_that_fails_here_leaves_no_pull_stalled() {
    let mut w = World::listed();
    w.one_page().await;
    // Proven once while unmarked to the replay's rounds, so that the rounds below bring no new
    // evidence.
    let begun = armed_with_a_owing(&w);
    w.j.fail_next_for_test(FailPoint::BatchApply, 1);
    let lost = a_lost_write(&w);
    let _ = w.round(lost, &[]).await;
    a_refused_dial_of_a(&mut w);
    let late = begun + PAST_THE_WAIT;
    w.judge(late);
    let before = w.catch_up.stalled_pulls().len();
    w.j.fail_next_for_test(FailPoint::BatchApply, 1);
    let lost = a_lost_write(&w);
    let result = w.round(lost, &[]).await;
    assert!(format!("{result:?}").contains(ARMED_FAULT), "premise: {result:?}");
    w.judge(late);
    // A list is empty too where the pull is gone or the marker is: neither is so.
    assert_eq!((w.catch_up.is_set(), w.pages()), (true, Some(1)), "premise: marked, and held");
    assert_eq!((before, w.catch_up.stalled_pulls().len()), (1, 0), "(stalled before; after)");
}

/// A failure of this member's own before it reaches the peer says nothing of the peer: what
/// was counted stands. (The error is built, and no round is run.)
#[tokio::test]
async fn a_local_failure_that_never_reached_the_peer_leaves_what_was_counted() {
    let mut w = World::listed();
    w.one_page().await;
    a_refused_dial_of_a(&mut w);
    let local = Err(ProtocolError::Local("a handshake's own read".into()));
    w.stalls.round_ended(a_at(), w.members.as_ref(), &local);
    let late = Clock::now() + PAST_THE_WAIT;
    w.a_rule_would_hold(late);
    assert_eq!((w.judge(late), w.state(late)), (Decision::Kept, STALLED));
}

/// A read of this member's own ahead of the ask, spent where the row says: the peer saw the
/// vectors asked for and nothing after.
#[tokio::test]
async fn a_read_of_this_members_own_that_fails_ahead_of_the_ask_takes_back_what_was_counted() {
    let mut w = World::listed();
    w.one_page().await;
    a_refused_dial_of_a(&mut w);
    w.j.fail_next_for_test(FailPoint::WitnessedRead, 1);
    let result = w.round(Says::Behind, &[Ask::Page]).await;
    assert!(format!("{result:?}").contains(ARMED_FAULT), "premise: {result:?}");
    assert_eq!(w.asked, vec!["versions"], "premise: the read ahead of the entries ask failed");
    let local = matches!(result, Err(ProtocolError::Local(_)));
    let late = Clock::now() + PAST_THE_WAIT;
    w.a_rule_would_hold(late);
    w.judge(late);
    assert_eq!((local, w.state(late)), (true, GATED), "(the round ended local; the state)");
}

/// An apply can fail after its page is committed: the pull has moved, and this is no fault to
/// warn of.
#[tokio::test]
async fn an_apply_that_fails_after_its_commit_has_moved_the_pull() {
    let mut w = World::listed();
    w.one_page().await;
    a_refused_dial_of_a(&mut w);
    let before = w.pages().unwrap();
    w.j.fail_next_for_test(FailPoint::SnapshotPageAfterCommit, 1);
    let result = w.round(Says::Behind, &[Ask::Page]).await;
    assert!(format!("{result:?}").contains(ARMED_FAULT), "premise: {result:?}");
    assert_eq!(w.pages(), Some(before + 1), "premise: the page landed");
    let late = Clock::now() + PAST_THE_WAIT;
    w.a_rule_would_hold(late);
    let (_, lines) = warnings_during(|| w.judge(late));
    assert_eq!((w.state(late), own_fault_warnings(&lines, w.a.node_id())), (GATED, 0));
}

/// A replayed entry that this member cannot apply for the entry's own fault counts against the
/// peer. Each round proves a loss before it fails, so the judgement is of a later tick; and the
/// stall is read from the stalled list, since A owes the replay too.
#[tokio::test]
async fn a_peers_unreadable_replay_entry_counts_against_the_peer() {
    let mut w = World::listed();
    w.one_page().await;
    let begun = armed_with_a_owing(&w);
    for _ in 0..2 {
        let lost = a_lost_write(&w);
        let result = w.round(lost, &[]).await;
        assert!(format!("{result:?}").contains("bson"), "premise: {result:?}");
    }
    let late = begun + PAST_THE_WAIT;
    w.a_rule_would_hold(late);
    let (_, lines) = warnings_during(|| w.judge(late));
    let stalled: Vec<NodeId> = w.catch_up.stalled_pulls().iter().map(|pull| pull.peer).collect();
    let laid_here = lines.iter().filter(|line| line.contains("own storage")).count();
    assert_eq!(
        (stalled, w.catch_up.gated(late), laid_here),
        (vec![w.a.node_id()], false, 0),
        "(the stalled pulls; gated; warnings laying it on this member's storage)"
    );
}

/// Where the address dialled is one member's and another answers, a round that ends local takes
/// back only what was counted against the one it reached.
#[tokio::test]
async fn a_local_failure_takes_back_only_the_counts_of_the_peer_it_reached() {
    let mut w = World::listed();
    let (c, _c_dir) = a_sender("invoices");
    w.members.as_ref().unwrap().insert_for_test(c_at(), c.node_id());
    let _ = w
        .round_to(
            &c,
            c_at(),
            c.node_id(),
            Says::Behind,
            &[Ask::Page, Ask::Cut],
            &RoundClock::default(),
        )
        .await;
    w.one_page().await;
    a_refused_dial_of_a(&mut w);
    let refused = Err(ProtocolError::Io(std::io::ErrorKind::ConnectionRefused.into()));
    w.stalls.round_ended(c_at(), w.members.as_ref(), &refused);
    // A's address, and C answers.
    w.j.fail_next_for_test(FailPoint::WitnessedRead, 1);
    let result = w
        .round_to(&c, a_at(), c.node_id(), Says::Behind, &[Ask::Page], &RoundClock::default())
        .await;
    assert!(format!("{result:?}").contains(ARMED_FAULT), "premise: {result:?}");
    // C then has nothing to pull, so that A's pull alone is left to judge.
    let _ = w.round_to(&c, c_at(), c.node_id(), Says::Nothing, &[], &RoundClock::default()).await;
    assert!(!w.stalls.snapshots.contains_key(&c.node_id()), "premise: C's cursor is dropped");
    let late = Clock::now() + PAST_THE_WAIT;
    w.a_rule_would_hold(late);
    assert_eq!((w.judge(late), w.state(late)), (Decision::Kept, STALLED));
}

#[tokio::test]
async fn the_stall_latch_warns_of_the_pull_and_of_the_override_once_and_again_at_ten_minutes() {
    let mut w = World::listed();
    w.one_page().await;
    w.a_failed_round().await;
    let late = Clock::now() + PAST_THE_WAIT;
    w.a_rule_would_hold(late);
    let a = w.a.node_id().to_string();
    let told: Vec<usize> = [0, 60, 601]
        .into_iter()
        .map(|after| {
            let (_, lines) = warnings_during(|| w.judge(late + Duration::from_secs(after)));
            lines
                .iter()
                .filter(|line| {
                    line.contains("stalled") && line.contains(&a) && line.contains("delet")
                })
                .count()
        })
        .collect();
    assert_eq!(told, vec![1, 0, 1], "at once, not at one minute, again at ten");
}

// ---------------------------------------------------------------------------
// A stalled pull on a member with an event of its own parked
// ---------------------------------------------------------------------------

/// Park on `member` an event of its own: the binding of a name to a stage it made, shown to it again as a write it lost,
/// stamped with its own origin. A batch with no window parks it.
fn park_an_event_of_its_own(member: &Engine) {
    use kimmy_core::{CollectionBind, MergePolicy, OpKind, OplogEntry, Stamp};
    const STAGE: &str = "other.__stg.a1";
    let deadline = Hlc::new(kimmy_storage::physical_now_ms() + 60_000, 0);
    member.create_stage("app", STAGE, MergePolicy::Document, deadline).unwrap();
    let creation = member
        .entries_for_peer(Hlc::ZERO, 10_000, kimmy_storage::WalkScope::Background)
        .unwrap()
        .entries
        .into_iter()
        .rev()
        .find(|entry| {
            entry.kind == OpKind::CreateCollection && entry.stamp.node == member.node_id()
        })
        .expect("premise: the stage's creation");
    let binding = OplogEntry {
        stamp: Stamp::new(
            Hlc::new(creation.stamp.hlc.wall_ms + 1, 0),
            member.node_id(),
            member.epoch(),
        ),
        kind: OpKind::BindCollection,
        collection: kimmy_core::CollectionId::derive("app", "other"),
        doc_id: None,
        body: Some(
            bson::serialize_to_vec(&CollectionBind {
                db: "app".into(),
                name: "other".into(),
                physical: STAGE.into(),
            })
            .unwrap(),
        ),
        meta: None,
    };
    member.apply_batch(std::slice::from_ref(&binding)).unwrap();
    assert_eq!(member.own_parked_events().unwrap(), vec![binding.stamp], "premise: parked");
}

/// E41, a characterization of the accepted state: an event of the member's own parked and a whole pull stalled. The member
/// stays gated where a stalled pull alone would let it serve; its periodic line names the pull; the operator's delete is
/// honoured, with owner work on; and the pull's next page marks it again.
#[tokio::test]
async fn a_member_with_its_own_event_parked_stays_gated_past_a_stalled_pull() {
    let mut w = World::listed();
    w.one_page().await;
    w.a_failed_round().await;
    let late = Clock::now() + PAST_THE_WAIT;
    // Before the park: once an event is parked, every judgement holds every rule off.
    w.a_rule_would_hold(late);
    park_an_event_of_its_own(&w.j);
    w.judge(late);
    let gated = w.state(late);
    let (_, said) = warnings_during(|| w.judge(late + crate::catchup::WARN_EVERY));
    let a = w.a.node_id().to_string();
    let named = said.iter().any(|line| {
        line.contains("holds a write of its own that is not in effect") && line.contains(&a)
    });
    w.operator_deletes_the_marker();
    w.judge(late + crate::catchup::WARN_EVERY);
    let parked = !w.j.own_parked_events().unwrap().is_empty();
    let after_the_delete = (w.catch_up.is_set(), w.catch_up.holds_owner_work(), parked);
    w.one_page().await;
    let after_a_page = (w.catch_up.is_set(), w.catch_up.gated(Clock::now()));
    assert_eq!(
        (gated, named, after_the_delete, after_a_page),
        ((true, true, None), true, (false, false, true), (true, true)),
        "((marked, gated, why unknown), the line names the pull, (marked, owner work held, parked), (marked, gated))"
    );
}

// ---------------------------------------------------------------------------
// Gating while a whole-database pull is moving (`page_moving`)
// ---------------------------------------------------------------------------

const OWED: State = (true, false, Some(UnknownCause::OwedReplay));
const NO_COUNTING_PEER: State = (true, false, Some(UnknownCause::NoCountingPeer));

/// J marked `Restored`, its first `snapshot` mark already spent, with a third
/// listed member C owing the replay past its hold so J serves as
/// `unknown (owed_replay)` even across rounds with A.
fn owed_with_snapshot_mark_spent(w: &mut World) -> Clock {
    let c = NodeId::from_bytes([3; 16]);
    w.members.as_ref().unwrap().insert_for_test(c_at(), c);
    let begun = Clock::now();
    w.catch_up.mark_at(CatchUpReason::Restored, begun).unwrap();
    w.catch_up.mark_at(CatchUpReason::Snapshot, begun).unwrap();
    w.catch_up.arm_replay_at(Hlc::new(50, 0), None, begun).unwrap();
    w.catch_up.replay_finished(b());
    w.catch_up.replay_finished(w.a.node_id());
    w.judge(begun);
    let late = begun + PAST_THE_WAIT;
    w.a_rule_would_hold(late);
    w.judge(late);
    // Verify the first `snapshot` mark is spent: another `Snapshot` mark is not
    // new evidence and leaves the member serving under the owed latch.
    w.catch_up.mark_at(CatchUpReason::Snapshot, late).unwrap();
    assert_eq!(
        w.state(late),
        OWED,
        "premise: serving as unknown (owed_replay), snapshot mark spent"
    );
    assert!(!w.catch_up.page_moving_raised(), "premise: page_moving is down");
    late
}

/// Begin alone leaves an `unknown (owed_replay)` member serving; the first page
/// gates it before apply and closes open streams.
#[tokio::test]
async fn a_pull_begun_while_owed_serves_until_its_first_page_arrives_and_gates_before_apply() {
    let mut w = World::listed();
    let late = owed_with_snapshot_mark_spent(&mut w);
    let changes = watching(&w.catch_up);
    // Begin alone (the peer cuts before sending any page): still serving, no stream closed.
    let begun = w.round(Says::Behind, &[Ask::Cut]).await;
    assert!(begun.is_err(), "premise: peer cut before sending a page: {begun:?}");
    assert!(w.asked.contains(&"snapshot"), "premise: pull began");
    assert_eq!(w.state(late), OWED, "begin alone must keep the member serving");
    assert!(!w.catch_up.page_moving_raised(), "begin alone must not raise page_moving");
    assert!(!woken_since(&changes), "begin alone must close no stream");

    // Start fresh with a peer that sends page 1: must be gated BEFORE apply and wake streams.
    let mut w = World::listed();
    let late = owed_with_snapshot_mark_spent(&mut w);
    let changes = watching(&w.catch_up);
    let during = Rc::new(Cell::new(None));
    let _hook = {
        let (during, catch_up) = (Rc::clone(&during), Arc::clone(&w.catch_up));
        test_hooks::before_a_page_is_applied(move || {
            during.set(Some((
                catch_up.gated(late),
                catch_up.unknown_because(late),
                catch_up.page_moving_raised(),
            )));
        })
    };
    w.one_page().await;
    assert_eq!(
        during.get(),
        Some((true, None, true)),
        "first page must gate the member before apply"
    );
    assert_eq!(w.state(late), GATED, "gated after first page landed");
    assert!(w.catch_up.page_moving_raised(), "page_moving stays up while pull moves");
    assert!(woken_since(&changes), "open streams must be closed");
}

/// A held pull that stalled and then resumes gates the member when its next page lands.
#[tokio::test]
async fn a_resumed_pull_gates_when_its_next_page_lands() {
    let mut w = World::listed();
    let late = owed_with_snapshot_mark_spent(&mut w);
    w.one_page().await;
    assert_eq!(w.state(late), GATED, "premise: gated after page 1");
    w.a_failed_round().await;
    let stalled_at = Clock::now() + PAST_THE_WAIT;
    w.a_rule_would_hold(stalled_at);
    w.judge(stalled_at);
    assert_eq!(w.state(stalled_at), OWED, "premise: back to owed_replay after stall");
    assert!(!w.catch_up.page_moving_raised(), "premise: page_moving lowered when stalled");

    let changes = watching(&w.catch_up);
    w.one_page().await;
    assert_eq!(w.pages(), Some(2), "premise: resumed pull landed its second page");
    assert_eq!(w.state(stalled_at), GATED, "resumed landing page must gate");
    assert!(w.catch_up.page_moving_raised(), "page_moving raised by resumed page");
    assert!(woken_since(&changes), "open streams must be closed");
}

/// Under `unknown (no_counting_peer)`, a pull from a non-counting peer stays gated
/// even when pages arrive further apart than `catch_up_wait_secs`.
#[tokio::test]
async fn a_pull_from_a_non_counting_peer_gates_past_the_wait_between_pages() {
    let wait = Duration::from_millis(50);
    let mut w = World::new_with_wait(Some(&["a", "b"]), wait);
    let t0 = Clock::now();
    w.catch_up.mark_at(CatchUpReason::Restored, t0).unwrap();
    w.catch_up.mark_at(CatchUpReason::Snapshot, t0).unwrap();
    w.catch_up.first_tick(t0);
    tokio::time::sleep(Duration::from_millis(80)).await;
    let past = Clock::now();
    w.catch_up.mark_at(CatchUpReason::Snapshot, past).unwrap();
    assert_eq!(
        w.state(past),
        NO_COUNTING_PEER,
        "premise: serving as unknown (no_counting_peer), snapshot mark spent"
    );

    let changes = watching(&w.catch_up);
    w.one_page().await;
    assert_eq!(w.state(Clock::now()), GATED, "gated once page 1 lands");
    assert!(woken_since(&changes), "open streams closed when page 1 lands");

    // Sender A is catching up itself, so reaching A does not count as a counting peer.
    let non_counting_a = [Reached {
        node: w.a.node_id(),
        servable: VersionVector::new(),
        witnessed: VersionVector::new(),
        facts: Some(Arc::new(crate::facts::Facts { catching_up: true, ..Default::default() })),
    }];
    tokio::time::sleep(Duration::from_millis(80)).await;
    let between = Clock::now();
    w.judge_with(between, w.catch_up.marks_seen(), &non_counting_a);
    assert_eq!(w.state(between), GATED, "stays gated past a full wait between pages");
    assert!(w.catch_up.page_moving_raised(), "page_moving remains up while pull moves");

    w.one_page().await;
    assert_eq!(w.pages(), Some(2), "premise: page 2 landed");
    tokio::time::sleep(Duration::from_millis(80)).await;
    let after = Clock::now();
    w.judge_with(after, w.catch_up.marks_seen(), &non_counting_a);
    assert_eq!(w.state(after), GATED, "stays gated after page 2 past another wait");
}

/// A begin, a resume, and a begin after a moot forget that each bring a page
/// landing nothing keep the member serving and close no stream.
#[tokio::test]
async fn a_pull_that_brings_no_page_keeps_serving_and_closes_no_stream() {
    let mut w = World::with_field_merges();
    let late = owed_with_snapshot_mark_spent(&mut w);

    // Leg 1: begin bringing a page that lands nothing (sender's fault).
    let changes = watching(&w.catch_up);
    let res = w.round(Says::Behind, &[Ask::BadPage]).await;
    assert!(res.is_err(), "premise: bad page refused: {res:?}");
    assert!(w.asked.contains(&"snapshot"), "premise: snapshot asked");
    assert_eq!(w.pages(), Some(0), "premise: begun with zero pages landed");
    assert_eq!(w.state(late), OWED, "begin landing nothing stays serving");
    assert!(!w.catch_up.page_moving_raised(), "page_moving lowered by page_ended");
    assert!(!woken_since(&changes), "begin landing nothing closes no stream");

    // Leg 2: resume bringing a page that lands nothing.
    w.one_page().await;
    w.a_failed_round().await;
    let stalled_at = Clock::now() + PAST_THE_WAIT;
    w.a_rule_would_hold(stalled_at);
    w.judge(stalled_at);
    assert_eq!(w.state(stalled_at), OWED, "premise: stalled pull back to owed_replay");
    assert_eq!(w.pages(), Some(1), "premise: one page held");

    let changes = watching(&w.catch_up);
    let res = w.round(Says::Behind, &[Ask::BadPage]).await;
    assert!(res.is_err(), "premise: bad page refused on resume: {res:?}");
    assert_eq!(w.pages(), Some(1), "premise: still at one page");
    assert_eq!(w.state(stalled_at), OWED, "resume landing nothing stays serving");
    assert!(!w.catch_up.page_moving_raised(), "page_moving lowered by page_ended on resume");
    assert!(!woken_since(&changes), "resume landing nothing closes no stream");

    // Leg 3: begin after a moot forget bringing a page that lands nothing.
    w.round(Says::Nothing, &[]).await.unwrap();
    assert_eq!(w.pages(), None, "premise: cursor forgotten as moot");
    assert_eq!(w.state(stalled_at), OWED, "premise: still serving as owed_replay");

    let changes = watching(&w.catch_up);
    let res = w.round(Says::Behind, &[Ask::BadPage]).await;
    assert!(res.is_err(), "premise: bad page refused after moot forget: {res:?}");
    assert!(w.asked.contains(&"snapshot"), "premise: fresh pull asked for snapshot");
    assert_eq!(w.pages(), Some(0), "premise: begun anew with zero pages landed");
    assert_eq!(w.state(stalled_at), OWED, "begin after moot forget landing nothing stays serving");
    assert!(!w.catch_up.page_moving_raised(), "page_moving lowered after moot forget");
    assert!(!woken_since(&changes), "begin after moot forget landing nothing closes no stream");
}

/// After a moving pull stalls or completes, the next tick with no clear rule
/// lowers `page_moving` and returns the member to `unknown` by its previous cause.
#[tokio::test]
async fn when_a_moving_pull_stalls_or_completes_the_next_tick_with_no_clear_rule_returns_to_unknown()
 {
    // Leg A: stall returns to `unknown (owed_replay)` when no clear rule holds.
    let mut w = World::listed();
    let late = owed_with_snapshot_mark_spent(&mut w);
    w.one_page().await;
    assert_eq!(w.state(late), GATED, "premise: gated while pull moves");
    w.a_failed_round().await;
    let after_stall = Clock::now() + PAST_THE_WAIT;
    assert_eq!(
        w.without_the_pulls(after_stall, &ahead()),
        Decision::Kept,
        "premise: no clear rule holds when B is ahead"
    );
    let decision = w.judge_with(after_stall, w.catch_up.marks_seen(), &ahead());
    assert_eq!(decision, Decision::Kept);
    assert!(!w.catch_up.page_moving_raised(), "page_moving lowered once pull stalled");
    assert_eq!(w.state(after_stall), OWED, "back to owed_replay after stall");

    // Leg B: completion (grant) returns to `unknown (owed_replay)` when no clear rule holds.
    let mut w = World::listed();
    let late = owed_with_snapshot_mark_spent(&mut w);
    w.round(Says::Behind, &EVERY_PAGE).await.unwrap();
    assert_eq!(w.pages(), None, "premise: pull completed");
    assert_eq!(w.state(late), GATED, "premise: gated until next judgement tick");
    let after_grant = late + Duration::from_secs(5);
    assert_eq!(
        w.without_the_pulls(after_grant, &ahead()),
        Decision::Kept,
        "premise: no clear rule holds when B is ahead"
    );
    let decision = w.judge_with(after_grant, w.catch_up.marks_seen(), &ahead());
    assert_eq!(decision, Decision::Kept);
    assert!(!w.catch_up.page_moving_raised(), "page_moving lowered once pull completed");
    assert_eq!(w.state(after_grant), OWED, "back to owed_replay after grant");

    // Leg C: stall returns to `unknown (no_counting_peer)` when no clear rule holds.
    let mut w = World::listed();
    let t0 = Clock::now();
    w.catch_up.mark_at(CatchUpReason::Restored, t0).unwrap();
    w.catch_up.mark_at(CatchUpReason::Snapshot, t0).unwrap();
    w.catch_up.first_tick(t0);
    let past = t0 + PAST_THE_WAIT;
    assert_eq!(w.state(past), NO_COUNTING_PEER, "premise: no_counting_peer");
    w.one_page().await;
    assert_eq!(w.state(past), GATED, "premise: gated while pull moves");
    w.a_failed_round().await;
    let after_stall = Clock::now() + PAST_THE_WAIT;
    assert_eq!(
        w.without_the_pulls(after_stall, &[]),
        Decision::Kept,
        "premise: no clear rule holds with nobody reached"
    );
    let decision = w.judge_with(after_stall, w.catch_up.marks_seen(), &[]);
    assert_eq!(decision, Decision::Kept);
    assert!(!w.catch_up.page_moving_raised(), "page_moving lowered once pull stalled");
    assert_eq!(w.state(after_stall), NO_COUNTING_PEER, "back to no_counting_peer after stall");
}

/// A page whose apply fails on this member's own storage keeps the member gated
/// with `page_moving` up and closes open streams.
#[tokio::test]
async fn a_page_whose_apply_fails_locally_keeps_the_member_gated_with_page_moving_up() {
    let mut w = World::listed();
    let late = owed_with_snapshot_mark_spent(&mut w);
    let changes = watching(&w.catch_up);
    w.j.fail_next_for_test(FailPoint::SnapshotPageApply, 1);
    let result = w.round(Says::Behind, &[Ask::Page]).await;
    assert!(
        format!("{result:?}").contains(ARMED_FAULT),
        "premise: apply failed locally: {result:?}"
    );
    assert_eq!(w.state(late), GATED, "local apply failure must keep the member gated");
    assert!(w.catch_up.page_moving_raised(), "page_moving must stay up after a local apply fault");
    assert!(woken_since(&changes), "open streams must be closed");
}
