//! A whole-database pull this member holds, and the sync ticks around it: rows over the real replication loop, real
//! listeners and real engines. What the loop did is read from [`crate::loop_seam`].
//!
//! **A held pull** is from a peer with a hole at the origin of what this member lacks, so that it can serve this member by
//! pages alone; the seam holds a round to one page, so that the pull takes many rounds. **A draining peer** holds a backlog
//! far past what one tick takes at the rows' short interval, so that its contact ends on time and advancing, and is carried
//! into the next tick. With as many draining peers as `cluster.fanout`, carried peers take every slot.
//!
//! **Every row asserts its world first,** from the loop's own record: a row that fails at a line beginning `premise` has
//! shown nothing about what it is for.

use std::collections::BTreeSet;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, Instant};

use bson::doc;
use kimmy_core::NodeId;
use kimmy_storage::{Engine, RetentionPolicy};
use tokio::net::TcpListener;
use tokio::task::JoinHandle;

use crate::catchup::CatchUp;
use crate::facts::CatchUpReason;
use crate::loop_seam::{Ended, Of, PagesThenFaults, Round, Seen, Watch};
use crate::{Members, ReplicationConfig, SeedSource, replicate};

const SECRET: &str = "a-turn-test-secret";
const FANOUT: usize = 3;
/// Short enough that one pull of a full batch overruns it, so a draining contact ends on time after it.
const SHORT: Duration = Duration::from_millis(20);
/// Documents a held pull brings, at 512 a page: eight pages.
const HOLE_DOCS: i64 = 4_000;
/// The most documents a row's hole holds: the long pulls' three times [`HOLE_DOCS`].
const HOLE_DOCS_MOST: i64 = 3 * HOLE_DOCS;
/// The most rounds a holder's pull takes to its hole: one page a round at the least, of the largest hole's pages, four
/// times over.
const HOLE_ROUNDS: usize = 4 * (HOLE_DOCS_MOST as usize / kimmy_storage::SNAPSHOT_PAGE + 1);
/// Pulls of 1,024 documents behind each draining peer.
const BATCHES: usize = 32;
/// How long the loop may go with no new event before a row says it hung: four times the longest gap between two of its
/// events measured, 65,024 ms, under sixteen busy spinners at nice 0 with the test at nice 19
/// (unitPGL/HPT-diag-3-gaps-coder.txt:6; a gap the old 60 s stop cut at >= 51,408 ms, :20, was cut there, not measured;
/// unloaded the longest is 2,523 ms, unitPGL/HPT-diag-4-1.txt:441). Above the longest the loop is made to go with no
/// event, one round: its dial (`CONNECT_TIMEOUT`, 5 s, and `HANDSHAKE_TIMEOUT`, 10 s), its pages up to the round's limit,
/// [`crate::transport::REQUEST_TIMEOUT`] less the 5 s page reserve, and the last page's request, `REQUEST_TIMEOUT` again:
/// 70 s. **Only a hang guard:** what a row is decided by is the ticks its loop ran, which [`run_until`] counts.
const STALL: Duration = Duration::from_millis(4 * 65_024);
const _: () = assert!(STALL.as_secs() > 5 + 10 + 25 + crate::transport::REQUEST_TIMEOUT.as_secs());
/// How many ticks of a full carry a row reads.
const READ: usize = 4;

/// One world at a time: each seeds a hundred thousand documents, and side by side they slow one another's ticks past
/// what the rows' intervals assume. Held for a row's whole length.
static ONE_WORLD_AT_A_TIME: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

// -- Nodes ----------------------------------------------------------------------------------------------------------

struct Node {
    engine: Arc<Engine>,
    addr: SocketAddr,
    serving: JoinHandle<()>,
    _dir: tempfile::TempDir,
}

impl Node {
    fn id(&self) -> NodeId {
        self.engine.node_id()
    }
}

impl Drop for Node {
    fn drop(&mut self) {
        self.serving.abort();
    }
}

/// `count` nodes serving replication, **in address order**: a tick's rotation takes peers in that order from the first.
async fn nodes(count: usize) -> Vec<Node> {
    let mut listeners = Vec::new();
    for _ in 0..count {
        listeners.push(TcpListener::bind("127.0.0.1:0").await.unwrap());
    }
    listeners.sort_by_key(|listener| listener.local_addr().unwrap());
    listeners
        .into_iter()
        .map(|listener| {
            let dir = tempfile::tempdir().unwrap();
            let engine = Arc::new(Engine::open(&dir.path().join("kimmy.redb")).unwrap());
            let addr = listener.local_addr().unwrap();
            let tls = Arc::new(crate::tls::ClusterTls::new().expect("cluster TLS"));
            let serving = tokio::spawn(crate::transport::serve_with(
                Arc::clone(&engine),
                listener,
                SECRET.to_string(),
                None,
                None,
                None,
                tls,
                None,
            ));
            Node { engine, addr, serving, _dir: dir }
        })
        .collect()
}

async fn one_node() -> Node {
    nodes(1).await.pop().unwrap()
}

async fn pull(into: &Node, from: &Node) {
    crate::transport::sync_once(&into.engine, from.addr, SECRET, None).await.unwrap();
}

/// `into` pulls from the peer at `from`, outside its loop, until a pull comes back with nothing left behind it.
async fn pull_until_level(into: Arc<Engine>, from: SocketAddr) {
    let mut rounds = 0;
    loop {
        // 16 = 4 x 4, the most measured: unitPGL/hpt-measure-diag4-unloaded.txt:14 (2 under load,
        // unitPGL/hpt-measure-diag3-loaded.txt)
        let outcome = kimmy_storage::test_pull::rounds(
            &mut rounds,
            16,
            crate::transport::sync_once(&into, from, SECRET, None).await.unwrap(),
        );
        if !outcome.truncated {
            return;
        }
    }
}

/// A task a row spawns, aborted when the row ends, however it ends: a row that fails its premise panics before its end,
/// and its task must not run on into another row's and panic there.
struct Spawned(JoinHandle<()>);

impl Drop for Spawned {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// The pages of `holder`'s whole pull from `origin` that `holder` has recorded: the progress each page writes in its own
/// transaction, none before the first page and none once the last is granted.
fn pages_recorded(holder: &Node, origin: &Node) -> usize {
    holder
        .engine
        .snapshots_to_resume()
        .unwrap()
        .into_iter()
        .find(|(node, _)| *node == origin.id())
        .map_or(0, |(_, progress)| progress.pages())
}

/// Make `holder` a peer that can serve `member` by pages alone: it joins an origin afresh, and so holds a hole, after the
/// origin's retention took an entry `member` holds. The origin is returned: no row lists it.
async fn make_a_hole(member: &Node, holder: &Node, db: &str, docs: i64) -> Node {
    let origin = one_node().await;
    let orders = origin.engine.create_collection(db, "orders").unwrap();
    origin.engine.insert(&orders, doc! { "_id": 0_i64 }).unwrap();
    pull(member, &origin).await;
    let first = member.engine.version_vector().unwrap().get(origin.engine.origin());
    tokio::time::sleep(Duration::from_millis(30)).await;
    origin.engine.insert_many(&orders, (1..docs).map(|n| doc! { "_id": n }).collect()).unwrap();
    origin.engine.collect_garbage_at(first.wall_ms + 1, RetentionPolicy::new(0, u64::MAX)).unwrap();
    // `holder` pulls the whole of `origin` until the pull is granted, which is on its last page: a pull that did not
    // complete records no hole. A round ends on its budget of wall time only after a page, so under load it can end
    // before the last one, and the pull goes on in the next round from where `stalls` holds it (a fresh `sync_once`
    // each round would start it over). Each round moves it a page or more, so it is granted within the largest hole's
    // pages, four times over ([`HOLE_ROUNDS`]); a round that moved it no page says so.
    assert!(
        docs <= HOLE_DOCS_MOST,
        "premise: a hole of at most {HOLE_DOCS_MOST} documents, not {docs}"
    );
    let mut stalls = crate::transport::PeerStalls::new();
    let mut rounds = 0;
    while holder.engine.state_held().unwrap().is_empty() {
        let before = pages_recorded(holder, &origin);
        let pulled = crate::transport::sync_once_with(
            &holder.engine,
            origin.addr,
            SECRET,
            None,
            &mut stalls,
        )
        .await
        .unwrap_or_else(|e| {
            panic!("premise: the holder's pull, round {}, completes its exchange: {e}", rounds + 1)
        });
        let pulled = kimmy_storage::test_pull::rounds(&mut rounds, HOLE_ROUNDS, pulled);
        assert!(
            !holder.engine.state_held().unwrap().is_empty()
                || pages_recorded(holder, &origin) > before,
            "premise: the holder's pull, round {rounds}, moved: no page this round ({before} recorded). {pulled:?}"
        );
    }
    origin.engine.insert(&orders, doc! { "_id": docs }).unwrap();
    assert!(
        !holder.engine.can_serve_peer_holding(&member.engine.version_vector().unwrap()).unwrap(),
        "premise: the holder cannot serve the member by entries"
    );
    origin
}

/// Give `peer` a backlog of its own, of `batches` full pulls.
fn a_backlog(peer: &Engine, n: usize, batches: usize) {
    let bulk = peer.create_collection(&format!("bulk{n}"), "docs").unwrap();
    for chunk in 0..batches {
        let docs = (0..1024).map(|i| doc! { "_id": (chunk * 1024 + i) as i64 }).collect();
        peer.insert_many(&bulk, docs).unwrap();
    }
}

// -- A world --------------------------------------------------------------------------------------------------------

#[derive(Clone, Copy)]
struct Shape {
    /// Peers with a hole: a whole pull from each is what the member comes to hold.
    holders: usize,
    drains: usize,
    /// Listed peers that hold nothing the member lacks.
    level: usize,
    /// Whether the holders have the lowest addresses, so that the first tick asks them, or the highest, so that it does
    /// not.
    holders_first: bool,
    batches: usize,
    hole_docs: i64,
}

/// One held pull, and as many draining peers as the fanout.
const FIVE: Shape = Shape {
    holders: 1,
    drains: FANOUT,
    level: 0,
    holders_first: true,
    batches: BATCHES,
    hole_docs: HOLE_DOCS,
};

struct World {
    member: Node,
    holders: Vec<Node>,
    drains: Vec<Node>,
    level: Vec<Node>,
    origins: Vec<Node>,
}

impl World {
    /// Among the peers, in address order: the holders (first or last), then the draining ones, then the level ones.
    async fn new(shape: Shape) -> World {
        let mut peers = nodes(shape.holders + shape.drains + shape.level).await;
        let holders: Vec<Node> = if shape.holders_first {
            peers.drain(..shape.holders).collect()
        } else {
            peers.split_off(peers.len() - shape.holders)
        };
        let level = peers.split_off(shape.drains);
        let drains = peers;
        let member = one_node().await;
        let mut origins = Vec::new();
        for (n, holder) in holders.iter().enumerate() {
            origins.push(make_a_hole(&member, holder, &format!("shop{n}"), shape.hole_docs).await);
        }
        // side by side: each is its own store, and one after another they are most of what a row waits for
        std::thread::scope(|scope| {
            for (n, drain) in drains.iter().enumerate() {
                let engine = Arc::clone(&drain.engine);
                scope.spawn(move || a_backlog(&engine, n, shape.batches));
            }
        });
        World { member, holders, drains, level, origins }
    }

    fn drain_addresses(&self) -> BTreeSet<SocketAddr> {
        self.drains.iter().map(|d| d.addr).collect()
    }

    fn everyone(&self) -> Vec<&Node> {
        self.holders.iter().chain(&self.drains).chain(&self.level).collect()
    }

    fn name(&self, addr: SocketAddr) -> String {
        let among = |nodes: &[Node], letter: &str| {
            nodes.iter().position(|n| n.addr == addr).map(|at| format!("{letter}{}", at + 1))
        };
        among(&self.holders, "P")
            .or_else(|| among(&self.drains, "D"))
            .or_else(|| among(&self.level, "E"))
            .unwrap_or_else(|| addr.to_string())
    }
}

// -- What the loop did ----------------------------------------------------------------------------------------------

/// One tick as the loop's record has it.
#[derive(Debug, Clone)]
struct Tick {
    carried: BTreeSet<SocketAddr>,
    rounds: Vec<Round>,
    /// The judgement after the tick's rounds: when, and the pulls handed to the judge as stalled.
    judged: Option<(Instant, Vec<NodeId>)>,
    missed: Vec<NodeId>,
}

impl Tick {
    fn rounds_with(&self, peer: &Node) -> Vec<Round> {
        self.rounds.iter().filter(|r| r.peer == peer.addr).copied().collect()
    }

    fn asked_a_page_of(&self, peer: &Node) -> bool {
        self.rounds.iter().any(|r| r.peer == peer.addr && r.asked_a_page)
    }

    fn contacted(&self) -> BTreeSet<SocketAddr> {
        self.rounds.iter().map(|r| r.peer).collect()
    }
}

fn ticks(seen: &[Seen]) -> Vec<Tick> {
    let mut ticks: Vec<Tick> = Vec::new();
    for event in seen {
        if let Seen::Tick { carried } = event {
            ticks.push(Tick {
                carried: carried.clone(),
                rounds: Vec::new(),
                judged: None,
                missed: Vec::new(),
            });
            continue;
        }
        let Some(tick) = ticks.last_mut() else { continue };
        match event {
            Seen::Round(round) => tick.rounds.push(*round),
            Seen::Judged { at, stalled } => tick.judged = Some((*at, stalled.clone())),
            Seen::TurnMissed { node } => tick.missed.push(*node),
            Seen::Tick { .. } => unreachable!("taken above"),
        }
    }
    ticks
}

/// The loop's record, a line a tick: what a failing row says.
fn told(world: &World, ticks: &[Tick]) -> String {
    let lines: Vec<String> = ticks
        .iter()
        .enumerate()
        .map(|(at, tick)| {
            let carried: Vec<String> = tick.carried.iter().map(|a| world.name(*a)).collect();
            let rounds: Vec<String> = tick
                .rounds
                .iter()
                .map(|r| {
                    let page = if r.asked_a_page { " page" } else { "" };
                    format!("{}:{:?}{page}", world.name(r.peer), r.ended)
                })
                .collect();
            format!("tick {at} carried [{}] rounds [{}]", carried.join(" "), rounds.join(", "))
        })
        .collect();
    format!("the loop's record:\n{}", lines.join("\n"))
}

struct Run {
    interval: Duration,
    catch_up: Option<Arc<CatchUp>>,
    /// The member has no member list: its peers come from its seeds, which are the addresses it would have listed.
    no_list: bool,
}

const AT_THE_SHORT_INTERVAL: Run = Run { interval: SHORT, catch_up: None, no_list: false };

/// Run the member's loop over `listed`, watched, until `enough` says so of the ticks that have ended, or `cap` of them
/// have ended. A row is decided by what its loop did, counted in ticks, and not by how long they took: `cap` is the
/// row's own, sized from the ticks it was measured to need unloaded, four times over, and a row stopped by it says at
/// its premise what it lacked. The clock tells only a loop that has hung from one that is slow: no new event for
/// [`STALL`] is a hang, and the row fails as one. `enough` may list another member while the loop runs. Answers the
/// ticks that ended.
async fn run_until(
    world: &World,
    listed: &[&Node],
    how: Run,
    watch: &Watch,
    cap: usize,
    mut enough: impl FnMut(&Members, &[Tick]) -> bool,
) -> Vec<Tick> {
    let member = &world.member;
    let members = Members::default();
    let mut seeds = Vec::new();
    for peer in listed {
        if how.no_list {
            seeds.push(peer.addr);
        } else {
            members.insert_for_test(peer.addr, peer.id());
        }
    }
    let mut config =
        ReplicationConfig::new(vec![SeedSource::Static(seeds)], SECRET.into(), member.addr);
    config.fanout = FANOUT;
    config.sync_interval = how.interval;
    config.discovery_interval = Duration::from_secs(600);
    config.members = (!how.no_list).then(|| members.clone());
    config.catch_up = how.catch_up;
    let looping = tokio::spawn(replicate(Arc::clone(&member.engine), config));
    let (mut events, mut last_event) = (0, Instant::now());
    let ended = loop {
        let raw = watch.seen();
        if raw.len() > events {
            (events, last_event) = (raw.len(), Instant::now());
        }
        let mut seen = ticks(&raw);
        // The last tick recorded may still be running: it is not looked at.
        seen.pop();
        if enough(&members, &seen) || seen.len() >= cap {
            break seen;
        }
        if last_event.elapsed() > STALL {
            looping.abort();
            panic!("hang: no event from the loop for {STALL:?}. {}", told(world, &ticks(&raw)));
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    };
    looping.abort();
    let _ = looping.await;
    ended
}

/// The first tick whose carried set is exactly `drains`.
fn the_first_full_carry(ticks: &[Tick], drains: &BTreeSet<SocketAddr>) -> Option<usize> {
    ticks.iter().position(|tick| tick.carried == *drains)
}

fn has_from_the_full_carry(ticks: &[Tick], drains: &BTreeSet<SocketAddr>, count: usize) -> bool {
    the_first_full_carry(ticks, drains).is_some_and(|first| ticks.len() >= first + count)
}

/// How many rounds with `peer` asked a page ahead of tick `first`.
fn page_rounds_before(ticks: &[Tick], first: usize, peer: &Node) -> usize {
    ticks[..first].iter().filter(|tick| tick.asked_a_page_of(peer)).count()
}

/// **Premises:** there is a tick whose carried set is the draining peers, and the next `count` ticks from it carry exactly
/// them, so that where the draining peers are as many as the fanout the rotation hands out nobody. Answers where it is.
fn a_carry_that_stays(world: &World, ticks: &[Tick], count: usize) -> usize {
    let said = told(world, ticks);
    let drains = world.drain_addresses();
    let first = the_first_full_carry(ticks, &drains)
        .unwrap_or_else(|| panic!("premise: a tick carrying every draining peer. {said}"));
    assert!(ticks.len() >= first + count, "premise: {count} ticks from it. {said}");
    for (at, tick) in ticks.iter().enumerate().skip(first).take(count) {
        assert_eq!(tick.carried, drains, "premise: the carry stays, tick {at}. {said}");
    }
    first
}

/// **Premise:** each holder's pull has begun ahead of tick `first`, and has at least five of its eight pages to come.
fn the_pulls_have_begun(world: &World, ticks: &[Tick], first: usize) {
    for holder in &world.holders {
        let before = page_rounds_before(ticks, first, holder);
        assert!(
            (1..=3).contains(&before),
            "premise: the pull from {} has begun and is far from complete ({before} page rounds). {}",
            world.name(holder.addr),
            told(world, ticks)
        );
    }
}

/// The member's documents of the holder's collection.
fn documents_of_the_pull(member: &Node) -> usize {
    member
        .engine
        .get_collection("shop0", "orders")
        .and_then(|c| member.engine.count(&c, kimmy_storage::WalkScope::Request))
        .map_or(0, |n| n as usize)
}

// -- The back-off, measured from the loop's own instants -------------------------------------------------------------

/// The loop's back-off saturates at this many failures in a row (`health::backoff`'s shift), so a row stops there too.
const FAILURE_CAP: usize = 16;

/// The back-off the loop's health gives a peer after `k` failures in a row: the interval times two to the k-1, the
/// shift saturating at 16, capped (`health::backoff`, mirrored).
fn back_off(k: usize) -> Duration {
    let factor =
        1u32.checked_shl((k.min(FAILURE_CAP) as u32).saturating_sub(1)).unwrap_or(u32::MAX);
    SHORT.saturating_mul(factor).min(crate::health::MAX_BACKOFF)
}

/// Each failed round with `peer`, in order: its tick, when it ended, and how many failures in a row it makes. A round
/// that did not fail starts the count again, as the loop's health forgets a peer that answered.
fn failures_in_a_row(ticks: &[Tick], peer: &Node) -> Vec<(usize, Instant, usize)> {
    let mut in_a_row = 0;
    let mut failures = Vec::new();
    for (at, tick) in ticks.iter().enumerate() {
        for round in tick.rounds_with(peer) {
            if round.ended == Ended::Failed {
                in_a_row += 1;
                failures.push((at, round.at, in_a_row));
            } else {
                in_a_row = 0;
            }
        }
    }
    failures
}

/// **Owed:** the first tick at which the loop provably held `peer` back, measured from its own instants and not from
/// how many ticks have passed. After the k-th failure in a row, ended at f in tick i, the pull's next turn is tick
/// i + `turn_every`. If that tick is one `counts` and its first round began before f + [`back_off`] (k), the peer was not
/// ready when the tick chose its contacts: the choice is made at or before its first round begins, and the failure is
/// recorded after the round ends, so its next attempt is at or after f + the back-off. The back-off doubles at every
/// failure while a tick's length does not, so this is reached under any load short of one tick longer than the cap.
fn owed(
    ticks: &[Tick],
    peer: &Node,
    turn_every: usize,
    counts: impl Fn(&Tick) -> bool,
) -> Option<usize> {
    failures_in_a_row(ticks, peer).into_iter().find_map(|(i, f, k)| {
        let j = i + turn_every;
        let next = ticks.get(j).filter(|tick| counts(tick))?;
        let start = next.rounds.iter().map(|r| r.began).min()?;
        (start < f + back_off(k)).then_some(j)
    })
}

/// The ticks of the full carry a row waits through, with nothing new of the pull's peer, before it says the loop has
/// stopped asking for it.
const QUIET_TICKS: usize = 40;

/// **Quiet:** [`QUIET_TICKS`] ticks of the full carry have ended since `peer` last failed (or since the first full carry,
/// where the rows stop its peer, if it never has), with no new failure of it and no turn of it recorded missed. While
/// the loop works, a peer that stopped answering fails at its next dial or has its turn recorded missed, at any pace, so
/// this does not come about. A loop that has stopped asking for the peer without saying so ends here, and the claims say
/// what it left out.
fn quiet(ticks: &[Tick], peer: &Node, drains: &BTreeSet<SocketAddr>) -> bool {
    let Some(first) = the_first_full_carry(ticks, drains) else { return false };
    let since = failures_in_a_row(ticks, peer).last().map_or(first, |(at, _, _)| at + 1).max(first);
    let after = &ticks[since.min(ticks.len())..];
    !after.iter().any(|tick| tick.missed.contains(&peer.id()))
        && after.iter().filter(|tick| tick.carried == *drains).count() >= QUIET_TICKS
}

/// What a row stopped on what it measures says of the back-off: each failure with its tick, its count and the back-off it
/// earned, and when each tick's first round began, from the first.
fn the_back_off_told(ticks: &[Tick], peer: &Node) -> String {
    let failures: Vec<String> = failures_in_a_row(ticks, peer)
        .iter()
        .map(|(at, _, k)| format!("tick {at}: failure {k}, back-off {:?}", back_off(*k)))
        .collect();
    let origin = ticks.iter().flat_map(|t| t.rounds.iter().map(|r| r.began)).min();
    let starts: Vec<String> = ticks
        .iter()
        .map(|t| match (origin, t.rounds.iter().map(|r| r.began).min()) {
            (Some(origin), Some(start)) => format!("{:?}", start.duration_since(origin)),
            _ => "-".into(),
        })
        .collect();
    format!(
        "failures [{}]; ticks' first rounds began at [{}]",
        failures.join(", "),
        starts.join(" ")
    )
}

/// Run world `shape` until `count` ticks of its full carry have ended, or `cap` ticks.
async fn a_full_carry_of(shape: Shape, how: Run, count: usize, cap: usize) -> (World, Vec<Tick>) {
    let world = World::new(shape).await;
    let watch = Watch::of(world.member.id(), Some(1));
    let drains = world.drain_addresses();
    let ticks = run_until(&world, &world.everyone(), how, &watch, cap, |_, ticks| {
        has_from_the_full_carry(ticks, &drains, count)
    })
    .await;
    (world, ticks)
}

// -- The rows -------------------------------------------------------------------------------------------------------

/// **The gap.** A member holds a whole pull, and as many other peers as the fanout are draining, tick after tick.
/// The pull's peer has a round that asks a page in every one of those ticks, and the pull completes while they drain.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_held_pull_is_given_a_round_in_every_tick_while_every_slot_is_carried() {
    let _alone = ONE_WORLD_AT_A_TIME.lock().await;
    // 52 = 4 x 13, the ticks measured: unitPGL/HPT-diag-4-1.txt:3
    const CAP: usize = 52;
    let (world, ticks) = a_full_carry_of(FIVE, AT_THE_SHORT_INTERVAL, 10, CAP).await;
    let first = a_carry_that_stays(&world, &ticks, READ);
    the_pulls_have_begun(&world, &ticks, first);
    let said = told(&world, &ticks);
    // The pull brings what its peer holds. The one document written after the peer's own pull is on its origin alone.
    assert_eq!(
        documents_of_the_pull(&world.holders[0]),
        HOLE_DOCS as usize,
        "premise: what the pull's peer holds. {said}"
    );
    let with_a_page: Vec<bool> = ticks[first..first + READ]
        .iter()
        .map(|tick| tick.asked_a_page_of(&world.holders[0]))
        .collect();
    assert_eq!(with_a_page, vec![true; READ], "the pull's peer, tick by tick. {said}");
    // The pull's eight pages come one a tick, so this many ticks from the full carry see the last of them. A run that
    // reached its cap sooner says that, and not that the pull did not complete.
    let landed = documents_of_the_pull(&world.member);
    let needed = 8 - page_rounds_before(&ticks, first, &world.holders[0]);
    assert!(
        landed == HOLE_DOCS as usize || ticks.len() - first >= needed,
        "premise: not enough ticks for the last page: {} from the full carry, of {needed}. {said}",
        ticks.len() - first
    );
    assert_eq!(landed, HOLE_DOCS as usize, "and the pull completes within the carry. {said}");
}

/// **It can stall.** The pull moves on its pages until a tick whose every slot is carried has ended; from then its peer
/// answers every ask for a page with a fault. The first judgement made after the catch-up wait has run from the last page
/// that moved the pull lists it as stalled. **What the judge then does with a stalled pull is not read here:** `unknown`
/// opens only where a clear rule would hold, and while the member drains its peers none does.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_held_pull_whose_asked_pages_all_fault_is_judged_stalled_after_the_wait() {
    let _alone = ONE_WORLD_AT_A_TIME.lock().await;
    const WAIT: Duration = Duration::from_secs(5);
    // A pull long enough to be far from complete when its pages start to fault.
    let shape = Shape { batches: 96, hole_docs: 3 * HOLE_DOCS, ..FIVE };
    let world = World::new(shape).await;
    let holder = &world.holders[0];
    let marker = tempfile::tempdir().unwrap();
    crate::catchup::write_marker(marker.path(), CatchUpReason::SeededEmpty).unwrap();
    let catch_up = CatchUp::open(marker.path(), WAIT);
    let watch = Watch::of(world.member.id(), Some(1));
    let drains = world.drain_addresses();
    // When the pull last moved: its last page that was served.
    let moved_at = |ticks: &[Tick]| {
        ticks
            .iter()
            .flat_map(|t| t.rounds_with(holder))
            .filter(|r| r.asked_a_page && matches!(r.ended, Ended::Answered { .. }))
            .map(|r| r.at)
            .next_back()
    };
    let after_the_wait = |ticks: &[Tick]| {
        let moved = moved_at(ticks)?;
        ticks.iter().position(|t| t.judged.as_ref().is_some_and(|(at, _)| *at > moved + WAIT))
    };
    let mut faults = None;
    // 28 = 4 x 7, the ticks measured: unitPGL/HPT-diag-4-1.txt:66
    const CAP: usize = 28;
    let ticks = run_until(
        &world,
        &world.everyone(),
        Run { interval: SHORT, catch_up: Some(Arc::clone(&catch_up)), no_list: false },
        &watch,
        CAP,
        |_, ticks| {
            if faults.is_none() && the_first_full_carry(ticks, &drains).is_some() {
                faults = Some(PagesThenFaults::of(holder.id(), 0));
            }
            faults.is_some() && after_the_wait(ticks).is_some()
        },
    )
    .await;
    let said = told(&world, &ticks);
    let first = a_carry_that_stays(&world, &ticks, 1);
    assert!(faults.is_some(), "premise: the faults were armed. {said}");
    let before = &ticks[..first];
    assert!(
        before
            .iter()
            .flat_map(|t| t.rounds_with(holder))
            .any(|r| { r.asked_a_page && matches!(r.ended, Ended::Answered { .. }) }),
        "premise: a page was served ahead of the full carry. {said}"
    );
    assert!(
        before.iter().flat_map(|t| t.rounds_with(holder)).all(|r| r.ended != Ended::Failed),
        "premise: no fault ahead of the full carry. {said}"
    );
    let moved = moved_at(&ticks).expect("a page was served, as the premise above says");
    assert!(
        ticks[first].judged.as_ref().is_some_and(|(at, _)| *at < moved + WAIT),
        "premise: the full carry began inside the wait. {said}"
    );
    let judged = after_the_wait(&ticks)
        .unwrap_or_else(|| panic!("premise: a judgement after the wait. {said}"));
    assert_eq!(ticks[judged].carried, drains, "premise: still a full carry then. {said}");
    let (_, stalled) = ticks[judged].judged.clone().expect("found by its judgement");
    assert_eq!(
        stalled,
        vec![holder.id()],
        "the first judgement after the wait, tick {judged}, lists the pull as stalled. {said}"
    );
    let after: Vec<Round> = ticks
        .iter()
        .flat_map(|t| t.rounds_with(holder))
        .filter(|r| r.at > moved && r.asked_a_page)
        .collect();
    assert!(
        !after.is_empty() && after.iter().all(|r| r.ended == Ended::Failed),
        "every round since asked a page and did not move the pull: {after:?}. {said}"
    );
}

/// **Last.** In a tick in which a draining peer makes two pulls, the held pull's round comes after the last of them.
///
/// The row fixes a draining contact at two pulls a tick ([`Watch::set_drain_pulls`]). The loop makes another pull of a
/// draining contact only while the slowest it has made still fits in what is left of the tick (ADR-157), so whether a
/// tick has a second pull is a question of speed: under load no draining contact made one, and the row's premise failed
/// (unitPGL/HPT-loaded-verify-1.log). The order the claim reads rests on no clock: the held pull's contact is taken
/// only when no draining contact and no set-aside is left in the tick. This row and the set-aside's second ask are the
/// only rows that set a count in place of the loop's time.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_held_pulls_round_comes_after_every_draining_pull_of_the_tick() {
    let _alone = ONE_WORLD_AT_A_TIME.lock().await;
    /// Ticks of a full carry within which one has a draining peer pulling twice: with two pulls a tick, the first.
    const LOOKED: usize = 1;
    let world = World::new(Shape { batches: 96, ..FIVE }).await;
    let watch = Watch::of(world.member.id(), Some(1));
    watch.set_drain_pulls(Some(2));
    let drains = world.drain_addresses();
    // The ticks from the first full carry, the carry still full, in which a draining peer made two pulls.
    let with_two = |ticks: &[Tick]| -> Vec<usize> {
        let Some(first) = the_first_full_carry(ticks, &drains) else { return Vec::new() };
        (first..ticks.len())
            .take_while(|&at| ticks[at].carried == drains)
            .filter(|&at| world.drains.iter().any(|d| ticks[at].rounds_with(d).len() >= 2))
            .collect()
    };
    let how = Run { interval: Duration::from_millis(1_500), catch_up: None, no_list: false };
    // 16 = 4 x 4, the ticks measured with two pulls a tick (the first full carry, tick 3, the two-pull tick):
    // unitPGL/HPT-diag-5-unloaded-1.txt:11
    const CAP: usize = 16;
    let ticks = run_until(&world, &world.everyone(), how, &watch, CAP, |_, ticks| {
        !with_two(ticks).is_empty() || has_from_the_full_carry(ticks, &drains, LOOKED)
    })
    .await;
    let first = a_carry_that_stays(&world, &ticks, 1);
    the_pulls_have_begun(&world, &ticks, first);
    let said = told(&world, &ticks);
    let holder = &world.holders[0];
    let looked = with_two(&ticks);
    assert!(
        !looked.is_empty(),
        "premise: in a tick of the full carry a draining peer makes two pulls. {said}"
    );
    for at in looked {
        assert_eq!(
            ticks[at].rounds.last().map(|r| (r.peer, r.asked_a_page)),
            Some((holder.addr, true)),
            "tick {at} ends with the pull's round. {said}"
        );
    }
}

/// **Nobody displaced.** The held pull's round is beside the draining peers': they are all contacted in the tick and
/// all carried into the next.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_held_pulls_round_displaces_no_draining_peer() {
    let _alone = ONE_WORLD_AT_A_TIME.lock().await;
    // 32 = 4 x 8, the ticks measured: unitPGL/HPT-diag-4-1.txt:593
    const CAP: usize = 32;
    let (world, ticks) = a_full_carry_of(FIVE, AT_THE_SHORT_INTERVAL, READ + 1, CAP).await;
    let first = a_carry_that_stays(&world, &ticks, READ + 1);
    the_pulls_have_begun(&world, &ticks, first);
    let said = told(&world, &ticks);
    let mut everyone = world.drain_addresses();
    everyone.insert(world.holders[0].addr);
    for (at, tick) in ticks.iter().enumerate().skip(first).take(READ) {
        assert_eq!(tick.contacted(), everyone, "tick {at}: the three and the pull's peer. {said}");
        assert_eq!(ticks[at + 1].carried, world.drain_addresses(), "and the three carried. {said}");
    }
}

/// **Back-off.** The held pull's peer stops answering its port under a full carry. The round it is given fails at
/// the dial, and the dials after it are spaced by the loop's back-off, which that failure earned: once the back-off
/// outlasts a tick, ticks pass with no dial of the peer, and after the k-th failure the next dial comes no sooner than
/// the interval times two to the k-1. **The ticks with no dial are the claim that does not rest on the clock:** a tick
/// here can take longer than every back-off the gaps are asked about, and then the gaps show nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_held_pulls_added_round_earns_the_loops_back_off() {
    let _alone = ONE_WORLD_AT_A_TIME.lock().await;
    const FAILURES: usize = 6;
    let world = World::new(Shape { batches: 48, ..FIVE }).await;
    let holder = &world.holders[0];
    let watch = Watch::of(world.member.id(), Some(1));
    let drains = world.drain_addresses();
    let failed = |ticks: &[Tick]| -> Vec<Instant> {
        ticks
            .iter()
            .flat_map(|t| t.rounds_with(holder))
            .filter(|r| r.ended == Ended::Failed)
            .map(|r| r.at)
            .collect()
    };
    // The first tick of a full carry, after the first failed dial, in which the pull's peer is not dialled.
    let passed_over = |ticks: &[Tick]| {
        let failing = ticks
            .iter()
            .position(|t| t.rounds_with(holder).iter().any(|r| r.ended == Ended::Failed))?;
        (failing + 1..ticks.len())
            .find(|&at| ticks[at].carried == drains && ticks[at].rounds_with(holder).is_empty())
    };
    // The one held pull's turn is every tick; a tick that owes a pass-over is one of the full carry.
    let owed = |ticks: &[Tick]| owed(ticks, holder, 1, |tick| tick.carried == drains);
    // The loop stopped asking for the peer without saying so ([`quiet`]), which the claims below say.
    let quiet = |ticks: &[Tick]| quiet(ticks, holder, &drains);
    // Stopped on what the claims need, measured: the failed dials, and a tick that owed a pass-over (or had one), not a
    // count of ticks or a time. The run's cap is above every count of those it needs, and the clock only a hang guard.
    let reached = |ticks: &[Tick]| {
        let n = failed(ticks).len();
        (n >= FAILURES && (passed_over(ticks).is_some() || owed(ticks).is_some()))
            || n >= FAILURE_CAP
            || quiet(ticks)
    };
    let mut stopped = false;
    // 60 = 4 x 15, the ticks measured: unitPGL/HPT-diag-4-1.txt:275 (above [`QUIET_TICKS`] from the first full carry,
    // at tick 3 measured, four times over: 52)
    const CAP: usize = 60;
    let ticks =
        run_until(&world, &world.everyone(), AT_THE_SHORT_INTERVAL, &watch, CAP, |_, ticks| {
            if !stopped && the_first_full_carry(ticks, &drains).is_some() {
                holder.serving.abort();
                stopped = true;
            }
            reached(ticks)
        })
        .await;
    let said = format!("{} {}", the_back_off_told(&ticks, holder), told(&world, &ticks));
    let first = a_carry_that_stays(&world, &ticks, READ);
    the_pulls_have_begun(&world, &ticks, first);
    let at = failed(&ticks);
    assert!(
        reached(&ticks),
        "premise: the back-off outlasted the time to the pull's next turn after the failed dials, or the loop went \
         quiet on the peer: the run hung. {said}"
    );
    assert!(
        at.len() >= FAILURES,
        "the pull's peer is dialled under the full carry, and fails: {} failure(s). {said}",
        at.len()
    );
    let passed = passed_over(&ticks);
    assert!(
        passed.is_some_and(|passed| owed(&ticks).is_none_or(|owed| passed <= owed)),
        "its failures space its dials: a tick of the full carry passes with no dial of it, by the tick that owed one \
         ({passed:?}, owed {:?}; {} failure(s)). {said}",
        owed(&ticks),
        at.len()
    );
    for k in 1..FAILURES {
        let gap = at[k].duration_since(at[k - 1]);
        let at_least = SHORT * (1 << (k - 1));
        assert!(
            gap >= at_least,
            "after failure {k} the next dial waited {gap:?}, under {at_least:?}. {said}"
        );
    }
}

/// **Two held pulls.** Under a full carry each tick gives one of them a round, and they take turns.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn two_held_pulls_take_turns_one_a_tick() {
    let _alone = ONE_WORLD_AT_A_TIME.lock().await;
    let shape = Shape { holders: 2, ..FIVE };
    // 32 = 4 x 8, the ticks measured: unitPGL/HPT-diag-4-1.txt:552
    const CAP: usize = 32;
    let (world, ticks) = a_full_carry_of(shape, AT_THE_SHORT_INTERVAL, READ, CAP).await;
    let first = a_carry_that_stays(&world, &ticks, READ);
    the_pulls_have_begun(&world, &ticks, first);
    let said = told(&world, &ticks);
    let turns: Vec<Vec<usize>> = ticks[first..first + READ]
        .iter()
        .map(|tick| (0..2).filter(|n| tick.asked_a_page_of(&world.holders[*n])).collect())
        .collect();
    assert!(turns.iter().all(|t| t.len() == 1), "one of the two a tick: {turns:?}. {said}");
    assert!(turns.windows(2).all(|w| w[0] != w[1]), "in turn: {turns:?}. {said}");
}

/// **The break: a guard.** A tick that runs out of time with a snapshot set aside carries that peer and ends, and the held
/// pull's round is not lost with it, nor made twice. A second peer with a hole joins while two peers drain, beside a peer
/// that holds nothing this member lacks: the tick that asks the second one first sets its refusal aside, with that peer to
/// ask first, and cannot ask again. Today the held pull's peer is brought into that tick as one of the peers
/// added when a refusal is set aside (ADR-224). A loop that holds the pull's contact apart cannot add it so, and one that
/// still ends there loses it. One that does not count a contact it added for the pull as already tried offers it again at
/// the set-aside, and the pull's peer has two rounds in the tick. So the pull's round, and that it has one, are claimed
/// ahead of the premise on which peer was brought in.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_tick_that_ends_with_a_snapshot_set_aside_still_gives_the_held_pull_its_round() {
    let _alone = ONE_WORLD_AT_A_TIME.lock().await;
    let shape = Shape { holders: 2, drains: 2, level: 1, hole_docs: 3 * HOLE_DOCS, ..FIVE };
    let world = World::new(shape).await;
    let (holder, late) = (&world.holders[0], &world.holders[1]);
    let watch = Watch::of(world.member.id(), Some(1));
    let drains = world.drain_addresses();
    let outside = &world.level[0];
    let listed: Vec<&Node> =
        std::iter::once(holder).chain(&world.drains).chain(&world.level).collect();
    // The tick in which the late peer's refusal is set aside and not asked again.
    let broke = |ticks: &[Tick]| {
        (0..ticks.len().saturating_sub(1)).find(|&at| {
            let with_late = ticks[at].rounds_with(late);
            with_late.len() == 1
                && with_late[0].ended == Ended::SetAside
                && ticks[at + 1].carried.contains(&late.addr)
        })
    };
    let mut joined = false;
    // 28 = 20, its own count from the full carry, + 4 x 2, the first full carry measured: unitPGL/HPT-diag-4-1.txt:372
    // (4 x 6, the ticks measured, is less)
    const CAP: usize = 28;
    let ticks = run_until(&world, &listed, AT_THE_SHORT_INTERVAL, &watch, CAP, |members, ticks| {
        if !joined && the_first_full_carry(ticks, &drains).is_some() {
            members.insert_for_test(late.addr, late.id());
            joined = true;
        }
        broke(ticks).is_some() || has_from_the_full_carry(ticks, &drains, 20)
    })
    .await;
    let said = told(&world, &ticks);
    let at = broke(&ticks).unwrap_or_else(|| {
        panic!("premise: a tick sets the late peer aside and runs out of time. {said}")
    });
    assert_eq!(ticks[at].carried, drains, "premise: the two draining ones carried into it. {said}");
    let before = page_rounds_before(&ticks, at, holder);
    assert!(
        (1..=18).contains(&before),
        "premise: the pull is held, with some of its twenty-four pages to come ({before}). {said}"
    );
    assert!(ticks[at].asked_a_page_of(holder), "tick {at}: the held pull has its round. {said}");
    assert_eq!(ticks[at].rounds_with(holder).len(), 1, "tick {at}: and one. {said}");
    assert!(
        !ticks[at].rounds_with(outside).is_empty(),
        "premise: the peer brought in at the set-aside is the one outside the tick. {said}"
    );
}

/// **Never twice, and the free slot.** Two draining peers leave one slot, which the rotation gives in turn to the
/// held pull's peer and to a peer that holds nothing this member lacks. The pull's peer has one round in every tick,
/// after every other. **It does not see a pick left in its place:** with one slot free the rotation's pick is last in the
/// queue already. The row on the set-aside's second ask does.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn with_a_slot_free_the_held_pulls_peer_has_one_round_in_every_tick_and_the_last() {
    let _alone = ONE_WORLD_AT_A_TIME.lock().await;
    const TICKS: usize = 5;
    let shape = Shape { drains: 2, level: 1, ..FIVE };
    // 28 = 4 x 7, the ticks measured: unitPGL/HPT-diag-4-1.txt:681
    const CAP: usize = 28;
    let (world, ticks) = a_full_carry_of(shape, AT_THE_SHORT_INTERVAL, TICKS, CAP).await;
    let first = a_carry_that_stays(&world, &ticks, TICKS);
    the_pulls_have_begun(&world, &ticks, first);
    let said = told(&world, &ticks);
    let (holder, other) = (&world.holders[0], &world.level[0]);
    let read = &ticks[first..first + TICKS];
    assert!(
        read.iter().filter(|t| !t.rounds_with(other).is_empty()).count() >= 2,
        "premise: the free slot goes to the other peer in some of the ticks. {said}"
    );
    for (at, tick) in read.iter().enumerate().take(READ) {
        assert_eq!(tick.rounds_with(holder).len(), 1, "once, tick {}. {said}", first + at);
        assert_eq!(
            tick.rounds.last().map(|r| r.peer),
            Some(holder.addr),
            "last, tick {}. {said}",
            first + at
        );
    }
    // Where the rotation gave the slot to the other peer, the pull's contact is one added; where it picked the pull's
    // peer, the pick is the pull's contact and the slot is not given to anybody else.
    for (at, tick) in read.iter().enumerate().take(READ) {
        let of: Vec<Of> = tick.rounds_with(holder).iter().map(|r| r.of).collect();
        let wanted =
            if tick.rounds_with(other).is_empty() { Of::PullPicked } else { Of::PullAdded };
        assert_eq!(of, [wanted], "which contact it is, tick {}. {said}", first + at);
    }
}

/// **No deferral for the held pull's contact.** A held pull with no page is asked a window first, and its peer
/// refuses it. With a ready peer outside the tick, which a refusal set aside would bring in, the refusal is not set aside:
/// the contact makes one round, which asks the page, and the outside peer is not contacted.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_held_pulls_refused_window_is_not_set_aside() {
    let _alone = ONE_WORLD_AT_A_TIME.lock().await;
    let shape = Shape { level: 1, ..FIVE };
    let world = World::new(shape).await;
    let (holder, outside) = (&world.holders[0], &world.level[0]);
    // No page yet: the pull begins and asks for none.
    let watch = Watch::of(world.member.id(), Some(0));
    let drains = world.drain_addresses();
    let paged = |ticks: &[Tick]| {
        the_first_full_carry(ticks, &drains)
            .and_then(|first| (first..ticks.len()).find(|&at| ticks[at].asked_a_page_of(holder)))
    };
    let mut allowed = false;
    // 32 = 4 x 8, the ticks measured: unitPGL/HPT-diag-4-1.txt:510
    const CAP: usize = 32;
    let ticks =
        run_until(&world, &world.everyone(), AT_THE_SHORT_INTERVAL, &watch, CAP, |_, ticks| {
            if !allowed && the_first_full_carry(ticks, &drains).is_some() {
                watch.set_pages_per_round(Some(1));
                allowed = true;
            }
            // Enough ticks of the full carry to read that it stays, once the page has been asked.
            (paged(ticks).is_some() && has_from_the_full_carry(ticks, &drains, READ))
                || has_from_the_full_carry(ticks, &drains, 12)
        })
        .await;
    let said = told(&world, &ticks);
    let full = the_first_full_carry(&ticks, &drains)
        .unwrap_or_else(|| panic!("premise: a tick carrying every draining peer. {said}"));
    assert!(
        ticks[..full].iter().any(|t| !t.rounds_with(holder).is_empty()),
        "premise: the pull's peer was asked ahead of the full carry. {said}"
    );
    assert_eq!(page_rounds_before(&ticks, full, holder), 0, "premise: no page yet. {said}");
    // Claimed over every tick from the first full carry through the one that asks the page, and ahead of any premise on
    // those ticks: a refusal set aside changes what the next tick carries.
    let paged = paged(&ticks);
    for (at, tick) in ticks.iter().enumerate().take(paged.unwrap_or(ticks.len() - 1) + 1).skip(full)
    {
        assert!(
            tick.rounds_with(holder).iter().all(|r| r.ended != Ended::SetAside),
            "tick {at}: the pull's refusal is not set aside. {said}"
        );
        assert!(
            tick.rounds_with(outside).is_empty(),
            "tick {at}: the outside peer is not brought in. {said}"
        );
    }
    let first = a_carry_that_stays(&world, &ticks, READ);
    let at = paged
        .unwrap_or_else(|| panic!("the pull's contact asks the page under the full carry. {said}"));
    assert!(at >= first, "premise: asked in the full carry. {said}");
    assert_eq!(ticks[at].carried, drains, "premise: a full carry then. {said}");
    assert_eq!(ticks[at].rounds_with(holder).len(), 1, "one round, which asks the page. {said}");
}

/// **No deferral for a contact the rotation picked either.** A held pull with no page, no draining peer, and more ready
/// peers than the fanout, so that the rotation picks the pull's peer in most ticks and leaves one peer out. Its refused
/// window is not set aside then either: it has one round in every tick.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_picked_contact_of_a_held_pull_is_not_set_aside_either() {
    let _alone = ONE_WORLD_AT_A_TIME.lock().await;
    const LOOKED: usize = 8;
    let shape = Shape { drains: 0, level: 3, ..FIVE };
    let world = World::new(shape).await;
    let holder = &world.holders[0];
    // No page at any time: the pull is begun and stays held, and each contact asks a window first.
    let watch = Watch::of(world.member.id(), Some(0));
    // The first tick in which a round with the pull's peer is answered: its pull is held from it.
    let begun = |ticks: &[Tick]| {
        ticks.iter().position(|t| {
            t.rounds_with(holder).iter().any(|r| matches!(r.ended, Ended::Answered { .. }))
        })
    };
    // 40 = 4 x 10, the ticks measured: unitPGL/HPT-diag-4-1.txt:635
    const CAP: usize = 40;
    let ticks =
        run_until(&world, &world.everyone(), AT_THE_SHORT_INTERVAL, &watch, CAP, |_, ticks| {
            begun(ticks).is_some_and(|at| ticks.len() > at + LOOKED)
        })
        .await;
    let said = told(&world, &ticks);
    let at = begun(&ticks).unwrap_or_else(|| panic!("premise: the pull's peer answers. {said}"));
    assert!(ticks.len() > at + LOOKED, "premise: {LOOKED} ticks after it. {said}");
    let read = &ticks[at + 1..=at + LOOKED];
    // Claimed ahead of the premise on which contact it was: a refusal set aside changes what the next ticks choose.
    for (n, tick) in read.iter().enumerate() {
        let rounds = tick.rounds_with(holder);
        assert!(
            rounds.len() == 1 && rounds[0].ended != Ended::SetAside,
            "tick {}: one round, not set aside: {rounds:?}. {said}",
            at + 1 + n
        );
    }
    let picked = read
        .iter()
        .filter(|t| t.rounds_with(holder).iter().any(|r| r.of == Of::PullPicked))
        .filter(|t| world.level.iter().any(|peer| t.rounds_with(peer).is_empty()))
        .count();
    assert!(
        picked >= 2,
        "premise: the rotation picks the pull's peer in some of these ticks and leaves a ready peer out ({picked}). {said}"
    );
}

/// **Never carried.** The held pull's peer comes to serve this member a window, past what one tick takes: the pull
/// is dropped as moot, and the contact ends on time and advancing. It is not carried into the next tick.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_held_pulls_contact_is_not_carried() {
    let _alone = ONE_WORLD_AT_A_TIME.lock().await;
    let world = World::new(Shape { batches: 64, ..FIVE }).await;
    let (holder, origin) = (&world.holders[0], &world.origins[0]);
    a_backlog(&holder.engine, 9, 8);
    let watch = Watch::of(world.member.id(), Some(1));
    let drains = world.drain_addresses();
    let window = |ticks: &[Tick]| {
        the_first_full_carry(ticks, &drains).and_then(|first| {
            (first..ticks.len()).find(|&at| {
                ticks[at].rounds_with(holder).iter().any(|r| {
                    matches!(r.ended, Ended::Answered { truncated: true, .. }) && !r.asked_a_page
                })
            })
        })
    };
    // How many ticks had ended when the member was first seen level.
    let mut level_after = None;
    let (tx, mut level) = tokio::sync::mpsc::channel::<()>(1);
    let (member, from) = (Arc::clone(&world.member.engine), origin.addr);
    let mut feed = Some(async move {
        pull_until_level(member, from).await;
        let _ = tx.send(()).await;
    });
    let mut spawned = Vec::new();
    // 52 = 40, its own count from the full carry, + 4 x 3, the first full carry measured: unitPGL/HPT-diag-4-1.txt:404
    // (4 x 7, the ticks measured, is less)
    const CAP: usize = 52;
    let ticks =
        run_until(&world, &world.everyone(), AT_THE_SHORT_INTERVAL, &watch, CAP, |_, ticks| {
            if the_first_full_carry(ticks, &drains).is_some()
                && let Some(feed) = feed.take()
            {
                spawned.push(Spawned(tokio::spawn(feed)));
            }
            if level.try_recv().is_ok() {
                level_after = Some(ticks.len());
            }
            window(ticks).is_some_and(|at| ticks.len() > at + 1)
                || has_from_the_full_carry(ticks, &drains, 40)
        })
        .await;
    let said = told(&world, &ticks);
    let first = the_first_full_carry(&ticks, &drains)
        .unwrap_or_else(|| panic!("premise: a tick carrying every draining peer. {said}"));
    the_pulls_have_begun(&world, &ticks, first);
    let level_after = level_after.unwrap_or_else(|| {
        panic!("premise: the member took what the holder lacked it for. {said}")
    });
    assert!(
        holder
            .engine
            .can_serve_peer_holding(&world.member.engine.version_vector().unwrap())
            .unwrap(),
        "premise: the holder can serve the member by entries. {said}"
    );
    // The window comes at the next contact of the pull's peer once the member is level, and the claims read the tick
    // after it. A run that reached its cap before three ticks past the one then running says that.
    assert!(
        window(&ticks).is_some() || ticks.len() > level_after + 3,
        "premise: not enough ticks since the member was level: {} ended after the one then running, of 3. {said}",
        ticks.len().saturating_sub(level_after + 1)
    );
    let at = window(&ticks).unwrap_or_else(|| {
        panic!("the pull's peer is contacted under the full carry and serves a window. {said}")
    });
    // The carry is a premise as far as the tick of that window. What the tick after it carries is what is claimed.
    for (n, tick) in ticks.iter().enumerate().take(at + 1).skip(first) {
        assert_eq!(tick.carried, drains, "premise: the carry stays, tick {n}. {said}");
    }
    assert!(ticks.len() > at + 1, "premise: the tick after it ended. {said}");
    assert_eq!(
        ticks[at].rounds_with(holder).len(),
        1,
        "premise: the contact ended after that pull, on time. {said}"
    );
    assert!(
        ticks[at]
            .rounds_with(holder)
            .iter()
            .any(|r| matches!(r.ended, Ended::Answered { truncated: true, advanced: true })),
        "premise: that pull advanced, and so would carry a contact that could be carried. {said}"
    );
    assert!(
        !ticks[at + 1].carried.contains(&holder.addr),
        "it is not carried into the next tick. {said}"
    );
    assert_eq!(ticks[at + 1].carried, drains, "and the draining peers stay carried. {said}");
}

/// **Never carried, with nothing else carried:** the rotation itself picks the held pull's peer, which then serves a window past
/// what one tick takes. Its contact is the pull's: it is not carried, so no tick is scheduled at once for it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_held_pulls_contact_the_rotation_picked_is_not_carried_either() {
    let _alone = ONE_WORLD_AT_A_TIME.lock().await;
    let world = World::new(Shape { drains: 0, ..FIVE }).await;
    let (holder, origin) = (&world.holders[0], &world.origins[0]);
    a_backlog(&holder.engine, 9, 8);
    let watch = Watch::of(world.member.id(), Some(1));
    let window = |ticks: &[Tick]| {
        (0..ticks.len()).find(|&at| {
            ticks[at].rounds_with(holder).iter().any(|r| {
                matches!(r.ended, Ended::Answered { truncated: true, .. }) && !r.asked_a_page
            })
        })
    };
    // A slow interval, so that the member is made level with the origin while the pull is far from complete.
    let how = Run { interval: Duration::from_millis(1), catch_up: None, no_list: false };
    let mut feed = Some((Arc::clone(&world.member.engine), origin.addr));
    let mut spawned = Vec::new();
    // 28 = 4 x 7, the ticks measured: unitPGL/HPT-diag-4-1.txt:466
    const CAP: usize = 28;
    let ticks = run_until(&world, &[holder], how, &watch, CAP, |_, ticks| {
        if ticks.iter().any(|t| t.asked_a_page_of(holder))
            && let Some((member, from)) = feed.take()
        {
            spawned.push(Spawned(tokio::spawn(pull_until_level(member, from))));
        }
        window(ticks).is_some_and(|at| ticks.len() > at + 1)
    })
    .await;
    let said = told(&world, &ticks);
    let at = window(&ticks)
        .unwrap_or_else(|| panic!("premise: the held pull's peer serves a window. {said}"));
    assert!(
        ticks[..at].iter().any(|t| t.asked_a_page_of(holder)),
        "premise: the pull had begun. {said}"
    );
    assert_eq!(ticks[at].rounds_with(holder).len(), 1, "premise: one pull, ended on time. {said}");
    assert!(
        ticks[at]
            .rounds_with(holder)
            .iter()
            .any(|r| matches!(r.ended, Ended::Answered { truncated: true, advanced: true })),
        "premise: that pull advanced, and so would carry a contact that could be carried. {said}"
    );
    assert!(ticks.len() > at + 1, "premise: the tick after it ended. {said}");
    assert!(!ticks[at + 1].carried.contains(&holder.addr), "it is not carried. {said}");
}

/// **The loaded pull.** A pull that was under way when the member stopped is loaded at its start. Its peer is
/// listed and the rotation leaves it out of the first tick: it has a round in that tick all the same.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_loaded_pull_is_given_a_round_in_the_first_tick_that_leaves_its_peer_out() {
    let _alone = ONE_WORLD_AT_A_TIME.lock().await;
    let world = World::new(Shape { holders_first: false, ..FIVE }).await;
    let holder = &world.holders[0];
    {
        // the first run: the holder alone is listed, and the pull lands one page
        let watch = Watch::of(world.member.id(), Some(1));
        // 8: 4 x 1, the ticks measured, is less: unitPGL/HPT-diag-4-1.txt:353
        const CAP: usize = 8;
        let before =
            run_until(&world, &[holder], AT_THE_SHORT_INTERVAL, &watch, CAP, |_, ticks| {
                let begun = ticks.iter().any(|t| t.asked_a_page_of(holder));
                if begun {
                    watch.set_pages_per_round(Some(0));
                }
                begun
            })
            .await;
        assert!(before.iter().any(|t| t.asked_a_page_of(holder)), "premise: the pull began");
    }
    let recorded = world.member.engine.snapshots_to_resume().unwrap();
    assert!(
        recorded.iter().any(|(node, p)| *node == holder.id() && p.pages() >= 1 && !p.is_complete()),
        "premise: an unfinished pull is recorded: {recorded:?}"
    );
    let watch = Watch::of(world.member.id(), Some(1));
    // 8: 4 x 2, the ticks measured, is less: unitPGL/HPT-diag-4-1.txt:357
    const CAP: usize = 8;
    let ticks =
        run_until(&world, &world.everyone(), AT_THE_SHORT_INTERVAL, &watch, CAP, |_, ticks| {
            ticks.len() >= 2
        })
        .await;
    let said = told(&world, &ticks);
    assert!(!ticks.is_empty(), "premise: a tick ended. {said}");
    assert!(ticks[0].carried.is_empty(), "premise: the first tick of the run. {said}");
    assert!(
        world.drains.iter().all(|d| !ticks[0].rounds_with(d).is_empty()),
        "premise: the rotation gave every slot to a draining peer. {said}"
    );
    assert!(ticks[0].asked_a_page_of(holder), "the loaded pull has its round in it. {said}");
}

/// **No member list.** A member without membership takes its peers from its seeds, and the catching-up judge holds it
/// for a pull while the pull's peer has been reached within the wait. Such a pull has its round in every tick of a full
/// carry too.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_member_with_no_member_list_gives_its_held_pull_a_round_in_every_tick() {
    let _alone = ONE_WORLD_AT_A_TIME.lock().await;
    // Longer than any tick was measured to take (175.6 s under load, unitPGL/HPT-diag-3-full-record-coder.txt:62): a peer
    // reached in the ticks before the one the row reads it at counts as reached then.
    const WAIT: Duration = Duration::from_secs(600);
    let world = World::new(FIVE).await;
    let holder = &world.holders[0];
    let marker = tempfile::tempdir().unwrap();
    crate::catchup::write_marker(marker.path(), CatchUpReason::SeededEmpty).unwrap();
    let catch_up = CatchUp::open(marker.path(), WAIT);
    let watch = Watch::of(world.member.id(), Some(1));
    let drains = world.drain_addresses();
    // Read when the first full carry is seen: whether the judge's set holds the pull's peer.
    let mut reached = None;
    let how = Run { interval: SHORT, catch_up: Some(Arc::clone(&catch_up)), no_list: true };
    // 32 = 4 x 8, the ticks measured: unitPGL/HPT-diag-4-1.txt:111
    const CAP: usize = 32;
    let ticks = run_until(&world, &world.everyone(), how, &watch, CAP, |_, ticks| {
        if reached.is_none() && the_first_full_carry(ticks, &drains).is_some() {
            reached = Some(catch_up.reached_within(Instant::now()).contains(&holder.id()));
        }
        has_from_the_full_carry(ticks, &drains, READ)
    })
    .await;
    let first = a_carry_that_stays(&world, &ticks, READ);
    the_pulls_have_begun(&world, &ticks, first);
    let said = told(&world, &ticks);
    assert_eq!(
        reached,
        Some(true),
        "premise: the pull's peer is in the judge's set, so the unfinished pull is held. {said}"
    );
    let with_a_page: Vec<bool> =
        ticks[first..first + READ].iter().map(|tick| tick.asked_a_page_of(holder)).collect();
    assert_eq!(with_a_page, vec![true; READ], "the pull's peer, tick by tick. {said}");
}

/// **A missed turn.** Of two held pulls the one whose turn comes cannot be contacted, its peer backing off from
/// its own failed rounds: the miss is recorded, and the other has the contact in that tick.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_turn_that_gets_no_contact_is_recorded_and_passes_on() {
    let _alone = ONE_WORLD_AT_A_TIME.lock().await;
    let shape = Shape { holders: 2, batches: 48, hole_docs: 3 * HOLE_DOCS, ..FIVE };
    let world = World::new(shape).await;
    let (failing, other) = (&world.holders[0], &world.holders[1]);
    let watch = Watch::of(world.member.id(), Some(1));
    let drains = world.drain_addresses();
    let missed = |ticks: &[Tick]| ticks.iter().position(|t| t.missed.contains(&failing.id()));
    // Two held pulls take turns, so the failing pull's next turn is two ticks on.
    let owed = |ticks: &[Tick]| owed(ticks, failing, 2, |_| true);
    let failures = |ticks: &[Tick]| failures_in_a_row(ticks, failing).len();
    // The loop stopped asking for the pull's peer without saying so ([`quiet`]), which the claims below say.
    let quiet = |ticks: &[Tick]| quiet(ticks, failing, &drains);
    // A turn is missed only once the pull's back-off outlasts the time to its next turn, which takes more failures, and so
    // more ticks, the slower the ticks are. So the run stops on that condition, measured from the loop's own instants
    // (`owed`), not on a count of ticks or a time. The run's cap is above every count of those it needs, and the clock only
    // a hang guard.
    let reached = |ticks: &[Tick]| {
        missed(ticks).is_some()
            || owed(ticks).is_some()
            || failures(ticks) >= FAILURE_CAP
            || quiet(ticks)
    };
    let mut stopped = false;
    // 92 = 4 x 23, the ticks measured: unitPGL/HPT-diag-4-1.txt:158 (above [`QUIET_TICKS`] from the first full carry, at
    // tick 4 measured, four times over: 56)
    const CAP: usize = 92;
    let ticks =
        run_until(&world, &world.everyone(), AT_THE_SHORT_INTERVAL, &watch, CAP, |_, ticks| {
            if !stopped && the_first_full_carry(ticks, &drains).is_some() {
                failing.serving.abort();
                stopped = true;
            }
            reached(ticks)
        })
        .await;
    let said = format!("{} {}", the_back_off_told(&ticks, failing), told(&world, &ticks));
    let first = a_carry_that_stays(&world, &ticks, READ);
    the_pulls_have_begun(&world, &ticks, first);
    assert!(
        missed(&ticks).is_some() || owed(&ticks).is_some() || quiet(&ticks),
        "premise: the back-off outlasted the time to the pull's next turn, or the loop went quiet on its peer: the run \
         hung, or saturated its back-off with no turn owed. {said}"
    );
    let at = missed(&ticks)
        .filter(|missed| owed(&ticks).is_none_or(|owed| *missed <= owed))
        .unwrap_or_else(|| {
            panic!(
                "a turn that got no contact is recorded, by the tick that owed one ({:?}, owed {:?}). {said}",
                missed(&ticks),
                owed(&ticks)
            )
        });
    assert!(
        ticks[first..at]
            .iter()
            .any(|t| t.rounds_with(failing).iter().any(|r| r.ended == Ended::Failed)),
        "the back-off was earned by the pull's own failed round. {said}"
    );
    assert!(ticks[at].rounds_with(failing).is_empty(), "it gets no contact in that tick. {said}");
    assert!(ticks[at].asked_a_page_of(other), "the turn passes to the other. {said}");
}

/// A held pull in a cluster with no draining peer: the pull begins with the holder alone listed, then the others are
/// listed. Answers the ticks up to the first in which `late`, refusing a window for the first time, has been asked.
/// `again`: the refusal set aside is asked again in its tick whatever is left of the tick ([`Watch::set_aside_again`]).
async fn a_second_refusal_beside_a_held_pull(level: usize, again: bool) -> (World, Vec<Tick>) {
    let shape = Shape { holders: 2, drains: 0, level, holders_first: false, ..FIVE };
    let world = World::new(shape).await;
    // The second holder, whose pull has not begun, takes the LOWER address of the two, ahead of the held pull's.
    let (late, holder) = (&world.holders[0], &world.holders[1]);
    let watch = Watch::of(world.member.id(), Some(1));
    if again {
        watch.set_aside_again();
    }
    let asked_late = |ticks: &[Tick]| ticks.iter().position(|t| !t.rounds_with(late).is_empty());
    let mut joined = false;
    // A long interval: a refusal set aside is asked again in the same tick while time is left (with `again`, whatever is
    // left).
    let how = Run { interval: Duration::from_secs(3), catch_up: None, no_list: false };
    // 12 = 4 x 3, the ticks measured in both rows: unitPGL/HPT-diag-4-1.txt:441 and :453; with the second ask fixed, 3
    // again: unitPGL/HPT-diag-5-unloaded-1.txt:1
    const CAP: usize = 12;
    let ticks = run_until(&world, &[holder], how, &watch, CAP, |members, ticks| {
        if !joined && ticks.iter().any(|t| t.asked_a_page_of(holder)) {
            for peer in std::iter::once(late).chain(&world.level) {
                members.insert_for_test(peer.addr, peer.id());
            }
            joined = true;
        }
        asked_late(ticks).is_some()
    })
    .await;
    (world, ticks)
}

/// **The held pull's contact is nobody to ask first.** Four members or fewer: the held pull's peer and one other,
/// which answers beyond the horizon, and nobody else. The other's snapshot is taken at once: one round, which asks a page.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_held_pulls_contact_is_not_someone_else_to_ask_first() {
    let _alone = ONE_WORLD_AT_A_TIME.lock().await;
    let (world, ticks) = a_second_refusal_beside_a_held_pull(0, false).await;
    let (late, holder) = (&world.holders[0], &world.holders[1]);
    let said = told(&world, &ticks);
    let at = ticks
        .iter()
        .position(|t| !t.rounds_with(late).is_empty())
        .unwrap_or_else(|| panic!("premise: the second peer is asked. {said}"));
    assert!(
        ticks[..at].iter().any(|t| t.asked_a_page_of(holder)),
        "premise: a pull is held. {said}"
    );
    assert!(!ticks[at].rounds_with(holder).is_empty(), "premise: its peer is in that tick. {said}");
    let rounds = ticks[at].rounds_with(late);
    assert!(
        rounds.len() == 1
            && matches!(rounds[0].ended, Ended::Answered { truncated: false, .. })
            && rounds[0].asked_a_page,
        "one round, which asks the page: {rounds:?}. {said}"
    );
}

/// **After the set-asides.** A refusal set aside and asked again in the same tick is asked before the held pull's
/// contact.
///
/// The row has the set-aside asked again whatever is left of its tick ([`Watch::set_aside_again`]). The loop asks it
/// again only while time is left in the tick, so whether the second ask falls in the tick is a question of speed. The
/// order the claim reads rests on no clock: the held pull's contact is taken only when no set-aside is left. This row and
/// the draining peer's second pull are the only rows that set a count in place of the loop's time.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_held_pulls_contact_comes_after_the_set_asides_second_ask() {
    let _alone = ONE_WORLD_AT_A_TIME.lock().await;
    let (world, ticks) = a_second_refusal_beside_a_held_pull(1, true).await;
    let (late, holder) = (&world.holders[0], &world.holders[1]);
    let said = told(&world, &ticks);
    let at = ticks
        .iter()
        .position(|t| !t.rounds_with(late).is_empty())
        .unwrap_or_else(|| panic!("premise: the second peer is asked. {said}"));
    let order: Vec<(SocketAddr, Ended)> =
        ticks[at].rounds.iter().map(|r| (r.peer, r.ended)).collect();
    let of_late: Vec<usize> =
        order.iter().enumerate().filter(|(_, (p, _))| *p == late.addr).map(|(i, _)| i).collect();
    assert!(
        of_late.len() == 2 && order[of_late[0]].1 == Ended::SetAside,
        "premise: it is set aside and asked again in the tick. {said}"
    );
    let of_holder = order
        .iter()
        .position(|(p, _)| *p == holder.addr)
        .unwrap_or_else(|| panic!("premise: the held pull's peer is in that tick. {said}"));
    assert!(of_holder > of_late[1], "the second ask is ahead of the pull's contact. {said}");
}

/// **A guard.** With no whole pull held, a tick whose every slot is carried contacts the carried peers and nobody
/// else: not a fourth peer that is listed and holds nothing this member lacks.
/// What it kills is a contact added where no pull is held. That a repair's pull of one collection adds none is held by a
/// unit row on the order of the turns, with the code that gives them.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn with_no_held_pull_a_full_carry_contacts_the_carried_peers_alone() {
    let _alone = ONE_WORLD_AT_A_TIME.lock().await;
    let shape = Shape { holders: 0, level: 1, ..FIVE };
    // 20 = 4 x 5, the ticks measured: unitPGL/HPT-diag-4-1.txt:715
    const CAP: usize = 20;
    let (world, ticks) = a_full_carry_of(shape, AT_THE_SHORT_INTERVAL, READ, CAP).await;
    let said = told(&world, &ticks);
    let drains = world.drain_addresses();
    let first = the_first_full_carry(&ticks, &drains)
        .unwrap_or_else(|| panic!("premise: a tick carrying every draining peer. {said}"));
    // Claimed on the first full carry itself, and ahead of the premise that the carry stays: a tick that leaves a carried
    // peer out does not carry it into the next, so that premise reads the carry this claim is about.
    for (at, tick) in ticks
        .iter()
        .enumerate()
        .skip(first)
        .take(READ)
        .take_while(|(_, tick)| tick.carried == drains)
    {
        assert_eq!(
            tick.contacted(),
            tick.carried,
            "tick {at}: the carried alone, and every one of them. {said}"
        );
    }
    a_carry_that_stays(&world, &ticks, READ);
}
