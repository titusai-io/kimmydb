//! Who sends whom to a snapshot of the whole database ([`crate::turn`]), at the two ends of a contact.

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use bson::doc;
use kimmy_core::{DocId, Epoch, Hlc, MergePolicy, NodeId, Origin, VersionVector};
use kimmy_storage::{Engine, RetentionPolicy, ServeVerdict, SnapshotProgress};

use super::*;
use crate::catchup::CatchUp;
use crate::facts::{CatchUpReason, Facts};

const SECRET: &str = "a-secret-of-turns";
const BINDING: &[u8] = b"a-binding-of-turns";

fn engine() -> (tempfile::TempDir, Engine) {
    let dir = tempfile::tempdir().unwrap();
    let engine = Engine::open(&dir.path().join("kimmy.redb")).unwrap();
    (dir, engine)
}

/// What a member of this release says that is marked for `reason`, or not marked.
fn block(reason: Option<CatchUpReason>) -> Option<Arc<Facts>> {
    let facts = Facts {
        boot: vec![7; 16],
        catching_up: reason.is_some(),
        catching_up_reason: reason,
        in_place: Some(false),
        ..Facts::default()
    };
    Some(Arc::new(facts))
}

/// The same of a release that does not tell what stands in place of entries from history.
fn older(reason: Option<CatchUpReason>) -> Option<Arc<Facts>> {
    let facts = Facts::clone(&block(reason).unwrap());
    Some(Arc::new(Facts { in_place: None, ..facts }))
}

/// A member set whose block says what `catch_up` does, as a daemon's.
fn members_of(catch_up: &Arc<CatchUp>) -> Members {
    let members = Members::default();
    members.set_catch_up(Arc::clone(catch_up));
    let source = Arc::clone(catch_up);
    members.set_facts_source(Arc::new(move || {
        let standing = source.standing();
        Facts {
            boot: vec![8; 16],
            catching_up: standing.catching_up,
            catching_up_reason: standing.reason,
            in_place: Some(standing.in_place),
            ..Facts::default()
        }
    }));
    members
}

/// `n` documents written and deleted again, and what the oplog had of them removed by retention.
fn collect_some(engine: &Engine, n: i64) {
    let c = engine.create_collection("shop", "orders").unwrap();
    for id in 0..n {
        engine.insert(&c, doc! { "_id": id }).unwrap();
        engine.delete(&c, &DocId::Int64(id)).unwrap();
    }
    let later = kimmy_storage::physical_now_ms() + 1_000_000_000;
    engine.collect_garbage_at(later, RetentionPolicy::new(0, 0)).unwrap();
}

/// A document whose entry no frame holds, deleted again, so that a snapshot stands in for it. What the member held before,
/// and the stamp of the entry.
fn hold_a_large_entry(engine: &Engine) -> (VersionVector, Hlc) {
    engine.lift_admission_caps_for_test();
    let c = engine.create_collection_with_policy("shop", "wide", MergePolicy::Field, None).unwrap();
    let before = engine.version_vector().unwrap();
    let numbers: bson::Document = (0..99).map(|i| (format!("f{i}"), 1i32.into())).collect();
    engine.insert(&c, doc! { "_id": 1i64, "n".repeat(240_000): numbers }).unwrap();
    let at = engine.version_vector().unwrap().get(engine.origin());
    engine.delete(&c, &DocId::Int64(1)).unwrap();
    (before, at)
}

/// `b` serves a contact in which the asker says `facts` of itself, and asks each of `asks`. Its answers.
async fn a_contact(
    b: &Engine,
    members: Option<&Members>,
    facts: Option<Arc<Facts>>,
    asks: Vec<(Message, Box<dyn Fn() + '_>)>,
) -> Vec<Message> {
    let (_asker_dir, asker) = engine();
    let (mut ours, theirs) = tokio::io::duplex(1024 * 1024);
    let budgets = ServeBudgets::serving();
    let serving = serve_peer(b, theirs, SECRET, BINDING, None, budgets, members);
    let asking = async {
        open_handshake(&asker, &mut ours, SECRET, BINDING).await.unwrap();
        let versions = Message::AskVersions { facts, facts_gen: Some(1), echo: None };
        write_frame(&mut ours, &versions).await.unwrap();
        read_frame(&mut ours).await.unwrap();
        let mut answers = Vec::new();
        for (ask, first) in asks {
            first();
            write_frame(&mut ours, &ask).await.unwrap();
            answers.push(read_frame(&mut ours).await.unwrap());
        }
        drop(ours);
        answers
    };
    tokio::join!(serving, asking).1
}

/// A pull of a peer that holds `held`.
fn pull_of(held: &VersionVector, b: &Engine) -> Message {
    let from = held.behind(&b.figure_vector().unwrap()).unwrap();
    Message::AskEntries {
        from,
        limit: 1,
        held: Some(held.clone()),
        marked: Vec::new(),
        partial: true,
    }
}

async fn an_answer(
    b: &Engine,
    members: Option<&Members>,
    facts: Option<Arc<Facts>>,
    ask: Message,
) -> Message {
    a_contact(b, members, facts, vec![(ask, Box::new(|| ()))]).await.remove(0)
}

fn not_now(answer: &Message) -> bool {
    matches!(answer, Message::Fault(why) if why.contains("ask again"))
}

/// A peer that lacks history is sent to a snapshot whatever the two say of themselves, as before ADR-311: a member that is
/// told so must know that it is behind.
#[tokio::test]
async fn a_peer_that_lacks_history_is_sent_at_once() {
    use CatchUpReason::{Restored, SeededEmpty, Snapshot};
    // Removed by retention here, or held only as the state of a snapshot that was for history.
    let (_collected_dir, collected) = engine();
    collect_some(&collected, 1);
    let (_state_dir, state) = engine();
    let mut progress = SnapshotProgress::whole_database();
    while !progress.is_complete() {
        let page = collected.snapshot_page(progress.after().cloned(), None).unwrap();
        state.apply_snapshot_page(collected.node_id(), &mut progress, &page).unwrap();
    }
    let nothing = VersionVector::new();
    for b in [&collected, &state] {
        for mine in [None, Some(Snapshot), Some(Restored), Some(SeededEmpty)] {
            let dir = tempfile::tempdir().unwrap();
            let catch_up = CatchUp::open(dir.path(), Duration::from_secs(120));
            if let Some(reason) = mine {
                catch_up.mark(reason).unwrap();
            }
            let members = members_of(&catch_up);
            for peer in [block(None), block(Some(Restored)), older(None), None] {
                let said = peer.clone();
                let answer = an_answer(b, Some(&members), peer, pull_of(&nothing, b)).await;
                assert!(
                    matches!(answer, Message::BeyondHorizon {}),
                    "{mine:?}, {said:?}: {answer:?}"
                );
            }
        }
    }
}

/// One that lacks only entries that no frame holds is told that, and since when, by a member that holds them or has taken
/// them so itself. By one that is marked only if it is too.
#[tokio::test]
async fn a_peer_that_lacks_what_no_frame_holds_is_told_so_in_turn() {
    let (_large_dir, large) = engine();
    let (before, at) = hold_a_large_entry(&large);
    let (_taker_dir, taker) = engine();
    let mut progress = SnapshotProgress::whole_database();
    while !progress.is_complete() {
        let page = large.snapshot_page(progress.after().cloned(), None).unwrap();
        progress.set_in_place_since(Some(at));
        taker.apply_snapshot_page(large.node_id(), &mut progress, &page).unwrap();
    }
    for b in [&large, &taker] {
        let is_large = b.node_id() == large.node_id();
        let dir = tempfile::tempdir().unwrap();
        let catch_up = CatchUp::open(dir.path(), Duration::from_secs(120));
        let members = members_of(&catch_up);
        let answer = async |facts, ask| an_answer(b, Some(&members), facts, ask).await;
        let pull = || pull_of(&before, b);
        let told = |answer: &Message| matches!(answer, Message::BatchTooLarge { fits: 0, snapshot_since: Some(since) } if *since == at);
        // As 0.75.0 answers: that nothing can be given, or that a snapshot is needed where this member has one's state.
        let as_before = |answer: &Message| match answer {
            Message::BatchTooLarge { fits: 0, snapshot_since: None } => is_large,
            Message::BeyondHorizon {} => !is_large,
            _ => false,
        };
        let left = || {
            let facts = Facts::clone(&block(None).unwrap());
            Some(Arc::new(Facts { catching_up: true, ..facts }))
        };
        for peer in [block(None), left(), block(Some(CatchUpReason::Restored))] {
            let answer = answer(peer.clone(), pull()).await;
            assert!(told(&answer), "{peer:?}: {answer:?}");
        }
        for peer in [older(None), older(Some(CatchUpReason::Restored)), None] {
            let answer = answer(peer.clone(), pull()).await;
            assert!(as_before(&answer), "{peer:?}: {answer:?}");
        }
        let alone = an_answer(b, None, block(None), pull()).await;
        assert!(told(&alone), "with nobody to take turns with: {alone:?}");
        for reason in CatchUpReason::ALL {
            catch_up.mark(reason).unwrap();
            for peer in [block(None), left()] {
                let answer = answer(peer.clone(), pull()).await;
                assert!(not_now(&answer), "{reason:?}, {peer:?}: {answer:?}");
            }
            let marked = answer(block(Some(CatchUpReason::SeededEmpty)), pull()).await;
            assert!(told(&marked), "{reason:?}: {marked:?}");
            let old = answer(older(None), pull()).await;
            assert!(as_before(&old), "{reason:?}: {old:?}");
            catch_up.clear("test");
        }
        // The repair of one collection makes no member take the whole database.
        let marked = Vec::new();
        let repair = Message::AskEntries { from: at, limit: 1, held: None, marked, partial: false };
        let answer = answer(block(None), repair).await;
        assert!(as_before(&answer), "{answer:?}");
    }
    assert!(taker.state_held_refusals() > 0, "counted");
}

/// The stamp a peer is told is no later than the oldest write that it can lack, among the entries as well.
#[tokio::test]
async fn what_a_peer_lacks_as_entries_counts_for_how_old_it_is() {
    let (_large_dir, large) = engine();
    let (_, at) = hold_a_large_entry(&large);
    let (_taker_dir, taker) = engine();
    let own = taker.create_collection("shop", "older").unwrap();
    taker.insert(&own, doc! { "_id": 1i64 }).unwrap();
    let mut progress = SnapshotProgress::whole_database();
    while !progress.is_complete() {
        let page = large.snapshot_page(progress.after().cloned(), None).unwrap();
        progress.set_in_place_since(Some(at));
        taker.apply_snapshot_page(large.node_id(), &mut progress, &page).unwrap();
    }
    let oldest = taker.entries_for_peer(Hlc::ZERO, 1, kimmy_storage::WalkScope::Request).unwrap();
    let oldest = oldest.entries[0].stamp.hlc;
    for (held, since) in [(VersionVector::new(), oldest.min(at)), (taker_holds(&taker), at)] {
        let answer = an_answer(&taker, None, block(None), pull_of(&held, &taker)).await;
        assert!(
            matches!(answer, Message::BatchTooLarge { fits: 0, snapshot_since: Some(s) } if s == since),
            "{answer:?}, not {since:?}"
        );
    }
}

/// All that `engine` wrote itself.
fn taker_holds(engine: &Engine) -> VersionVector {
    let mut own = VersionVector::new();
    own.insert(engine.origin(), engine.version_vector().unwrap().get(engine.origin()));
    own
}

/// The first page says what the peer holds in the end. A member that has only history to give by then says so.
#[tokio::test]
async fn the_first_page_is_given_only_while_nothing_but_large_entries_is_lacking() {
    let first = || Message::AskSnapshot { after: None, collection: None };
    let nothing = || Box::new(|| ()) as Box<dyn Fn()>;
    let (_dir, b) = engine();
    let (before, _) = hold_a_large_entry(&b);
    let given = |answer: &Message| matches!(answer, Message::Snapshot(_));
    let asks = vec![(pull_of(&before, &b), nothing()), (first(), nothing())];
    let answers = a_contact(&b, None, block(None), asks).await;
    assert!(given(&answers[1]), "premise: {:.300?}", answers[1]);

    let later = kimmy_storage::physical_now_ms() + 1_000_000_000;
    let ages = || {
        b.collect_garbage_at(later, RetentionPolicy::new(0, u64::MAX)).unwrap();
    };
    let pull = pull_of(&before, &b);
    let asks: Vec<(Message, Box<dyn Fn() + '_>)> = vec![
        (pull, nothing()),
        (first(), Box::new(ages)),
        (pull_of(&before, &b), nothing()),
        (first(), nothing()),
    ];
    let answers = a_contact(&b, None, block(None), asks).await;
    assert!(
        matches!(answers[0], Message::BatchTooLarge { snapshot_since: Some(_), .. }),
        "premise"
    );
    assert!(not_now(&answers[1]), "{:.300?}", answers[1]);
    assert!(matches!(answers[2], Message::BeyondHorizon {}), "{:.300?}", answers[2]);
    assert!(given(&answers[3]), "for history: {:.300?}", answers[3]);
}

/// What a round with a peer came to.
struct Round {
    /// The member asked for a page of a snapshot.
    asked: bool,
    catch_up: Arc<CatchUp>,
    came_to: Result<SyncOutcome, ProtocolError>,
    _dir: tempfile::TempDir,
}

/// What stands before a round: the peer's block, whether the member sends a third one to a snapshot meanwhile, and what the
/// members beside the peer say of themselves.
struct Before {
    peer: Option<Arc<Facts>>,
    sends_another: bool,
    others: Vec<Option<Arc<Facts>>>,
}

impl Default for Before {
    fn default() -> Self {
        Self { peer: block(None), sends_another: false, others: Vec::new() }
    }
}

const THEIR_NODE: [u8; 16] = [9; 16];

/// A round with a peer that gives `answer` for the entries.
async fn a_round(before: Before, answer: Message) -> Round {
    let their_node = NodeId::from_bytes(THEIR_NODE);
    let (dir, a) = engine();
    let catch_up = CatchUp::open(dir.path(), Duration::from_secs(120));
    let mut stalls = PeerStalls::new();
    stalls.set_catch_up(Some(Arc::clone(&catch_up)));
    let members = Members::default();
    members.insert_for_test("127.0.0.1:1".parse().unwrap(), their_node);
    for (n, other) in before.others.iter().enumerate() {
        let id = NodeId::from_bytes([n as u8 + 1; 16]);
        members.insert_for_test(SocketAddr::from(([127, 0, 0, 1], n as u16 + 2)), id);
        if let Some(facts) = other {
            members.record_peer_facts_for_test(id, Facts::clone(facts), Duration::ZERO);
        }
    }
    stalls.set_members(Some(members));
    let (mut ours, theirs) = tokio::io::duplex(1024 * 1024);
    let answers = async {
        let mut theirs = theirs;
        read_frame(&mut theirs).await.unwrap();
        let mut holds = VersionVector::new();
        holds.insert(Origin::new(their_node, Epoch::ZERO), Hlc::new(9_000, 0));
        let vectors = Message::Vectors {
            servable: holds.clone(),
            witnessed: holds,
            facts: before.peer.clone(),
            facts_gen: Some(1),
            echo: None,
            replay_from: None,
            newest_epochs: Vec::new(),
        };
        write_frame(&mut theirs, &vectors).await.unwrap();
        assert!(matches!(read_frame(&mut theirs).await.unwrap(), Message::AskEntries { .. }));
        if before.sends_another {
            let other = NodeId::from_bytes([3; 16]);
            assert!(catch_up.sends_in_place_of_entries(a.node_id(), other, false));
        }
        write_frame(&mut theirs, &answer).await.unwrap();
        matches!(read_frame(&mut theirs).await, Ok(Message::AskSnapshot { .. }))
    };
    let addr: SocketAddr = "127.0.0.1:1".parse().unwrap();
    let round = async {
        let round = sync_over(&a, &mut ours, addr, their_node, None, &mut stalls).await;
        drop(ours);
        round
    };
    let (asked, came_to) = tokio::join!(answers, round);
    Round { asked, catch_up, came_to, _dir: dir }
}

fn in_place() -> Message {
    Message::BatchTooLarge { fits: 0, snapshot_since: Some(Hlc::new(7, 0)) }
}

/// A member that a peer sends for history knows from then on that it is behind, whatever the peer says of itself, and
/// whomever it has just sent itself (ADR-311: nobody clears against such a member).
#[tokio::test]
async fn a_member_that_is_sent_for_history_is_behind_from_then_on() {
    for (peer, sends_another) in [
        (block(None), false),
        (block(Some(CatchUpReason::Restored)), false),
        (block(Some(CatchUpReason::SeededEmpty)), false),
        (block(Some(CatchUpReason::Snapshot)), false),
        (older(None), false),
        (None, false),
        (block(None), true),
    ] {
        let case = format!("{peer:?}, {sends_another}");
        let before = Before { peer, sends_another, ..Before::default() };
        let round = a_round(before, Message::BeyondHorizon {}).await;
        assert!(round.asked, "{case}");
        assert_eq!(round.catch_up.reason(), Some(CatchUpReason::Snapshot), "{case}");
        assert!(!round.catch_up.standing().in_place, "{case}");
    }
}

/// One that is sent in place of entries takes the snapshot and says so of it, unless it has just sent another member to
/// one, or a member of the cluster could not tell that from history.
#[tokio::test]
async fn a_member_takes_a_snapshot_in_place_of_entries_once_all_can_tell() {
    let not_heard = None;
    for (case, before, takes) in [
        ("alone with the peer", Before::default(), true),
        (
            "the peer is marked",
            Before { peer: block(Some(CatchUpReason::Restored)), ..Before::default() },
            true,
        ),
        (
            "the others can tell",
            Before {
                others: vec![block(None), block(Some(CatchUpReason::Snapshot))],
                ..Before::default()
            },
            true,
        ),
        ("it sent another", Before { sends_another: true, ..Before::default() }, false),
        ("the peer cannot tell", Before { peer: older(None), ..Before::default() }, false),
        ("the peer says nothing", Before { peer: None, ..Before::default() }, false),
        (
            "another cannot tell",
            Before { others: vec![block(None), older(None)], ..Before::default() },
            false,
        ),
        (
            "another was not heard",
            Before { others: vec![block(None), not_heard], ..Before::default() },
            false,
        ),
    ] {
        let left = before.sends_another;
        let round = a_round(before, in_place()).await;
        assert_eq!((round.asked, round.catch_up.is_set()), (takes, takes), "{case}");
        assert_eq!(round.catch_up.standing().in_place, takes, "{case}");
        let nothing_yet = matches!(round.came_to, Err(ProtocolError::NotYet(_)));
        assert_eq!(nothing_yet, !takes, "{case}: {:?}", round.came_to);
        // It knows that it lacks something if it has the snapshot to come, and not where there is nothing for it.
        assert_eq!(round.catch_up.holds_owner_work(), takes || left, "{case}");
    }
}

/// Such a peer is asked again soon ([`crate::health::NOT_YET`]), so the error must be the one that says so.
#[tokio::test]
async fn a_peer_that_gives_nothing_for_now_ends_the_round_as_one_that_has_nothing_yet() {
    let nothing = Message::BatchTooLarge { fits: 0, snapshot_since: None };
    for answer in [Message::Fault(NOT_NOW.into()), nothing] {
        let round = a_round(Before::default(), answer).await;
        assert!(!round.asked && !round.catch_up.holds_owner_work());
        assert!(matches!(round.came_to, Err(ProtocolError::NotYet(_))), "{:?}", round.came_to);
    }
}

/// The block a member sends says of its standing what is so at that moment: a peer decides by it.
#[test]
fn a_member_says_at_once_that_it_catches_up_and_that_it_has() {
    let dir = tempfile::tempdir().unwrap();
    let catch_up = CatchUp::open(dir.path(), Duration::from_secs(120));
    let members = members_of(&catch_up);
    let peer = NodeId::from_bytes(THEIR_NODE);
    let says = || {
        let facts = members.local_facts().unwrap().0;
        (facts.catching_up, facts.catching_up_reason, facts.in_place)
    };
    assert_eq!(says(), (false, None, Some(false)));
    catch_up.answer_set_aside(peer, std::time::Instant::now());
    assert_eq!(says(), (true, None, Some(false)));
    catch_up.pull_begins(true, std::time::Instant::now()).unwrap();
    assert_eq!(says(), (true, Some(CatchUpReason::Snapshot), Some(true)));
    catch_up.mark(CatchUpReason::Snapshot).unwrap();
    assert_eq!(says(), (true, Some(CatchUpReason::Snapshot), Some(false)));
    std::fs::remove_file(dir.path().join(crate::catchup::FILE)).unwrap();
    catch_up.refresh();
    assert!(!catch_up.is_set(), "premise: the operator's clear");
    assert_eq!(says(), (true, None, Some(false)));
    catch_up.has_what_was_left(peer);
    assert_eq!(says(), (false, None, Some(false)));
}

/// Where there is a third member to ask, the first answer of a tick that sends this member to a snapshot is set aside
/// (ADR-224). It was sent all the same: it knows that it lacks something, and if it gave way to the peer it still sends no
/// lower one.
#[tokio::test]
async fn an_answer_that_is_set_aside_is_known_all_the_same() {
    let their_node = NodeId::from_bytes([0xFF; 16]);
    let lower = NodeId::from_bytes([0; 16]);
    let (dir, a) = engine();
    let catch_up = CatchUp::open(dir.path(), Duration::from_secs(120));
    let mut stalls = PeerStalls::new();
    stalls.set_catch_up(Some(Arc::clone(&catch_up)));
    let mut sent_lower = Vec::new();
    for tick in 1..=2u64 {
        stalls.begin_tick(tick);
        // The tick asks the peer twice, the first time with another contact still to come.
        for first in [true, false] {
            stalls.allow_horizon_deferral(first);
            let (mut ours, mut theirs) = tokio::io::duplex(1024 * 1024);
            let answers = async {
                read_frame(&mut theirs).await.unwrap();
                let mut holds = VersionVector::new();
                holds.insert(Origin::new(their_node, Epoch::ZERO), Hlc::new(9_000, 0));
                let vectors = Message::Vectors {
                    servable: holds.clone(),
                    witnessed: holds,
                    facts: block(None),
                    facts_gen: Some(1),
                    echo: None,
                    replay_from: None,
                    newest_epochs: Vec::new(),
                };
                write_frame(&mut theirs, &vectors).await.unwrap();
                read_frame(&mut theirs).await.unwrap();
                // In the contact that could end in the snapshot, a lower member asks meanwhile.
                if !first {
                    sent_lower.push(catch_up.sends_in_place_of_entries(a.node_id(), lower, false));
                }
                write_frame(&mut theirs, &in_place()).await.unwrap();
                let _ = read_frame(&mut theirs).await;
            };
            let addr: SocketAddr = "127.0.0.1:1".parse().unwrap();
            let round = async {
                let round = sync_over(&a, &mut ours, addr, their_node, None, &mut stalls).await;
                drop(ours);
                round
            };
            let ((), round) = tokio::join!(answers, round);
            let aside = matches!(&round, Ok(outcome) if outcome.horizon_deferred);
            assert_eq!(aside, first, "premise: {round:?}");
            assert!(catch_up.holds_owner_work(), "tick {tick}, first {first}");
        }
        assert_eq!(catch_up.is_set(), tick == 2, "tick {tick}: it sent {sent_lower:?}");
    }
    assert_eq!(sent_lower, [true, false]);
}

/// A pull whose peer says in one contact that it is for history, and in another that it is not, has what it takes of each as
/// that. The peers of the member are told by it what they lack. The marker says history once, and for good.
#[tokio::test]
async fn what_a_member_holds_is_told_apart_by_what_the_peer_said_as_it_came() {
    let (_b_dir, b) = engine();
    let (_, at) = hold_a_large_entry(&b);
    for (first, then, is_in_place) in [
        (in_place(), in_place(), true),
        (in_place(), Message::BeyondHorizon {}, false),
        (Message::BeyondHorizon {}, Message::BeyondHorizon {}, false),
    ] {
        let (dir, a) = engine();
        let catch_up = CatchUp::open(dir.path(), Duration::from_secs(120));
        let mut stalls = PeerStalls::new();
        stalls.set_catch_up(Some(Arc::clone(&catch_up)));
        let case = format!("{first:?}, {then:?}");
        let was = matches!(first, Message::BatchTooLarge { .. });
        // The connection of the first contact is lost once the page was asked for.
        for (answer, whole) in [(first, false), (then, true)] {
            let (mut ours, mut theirs) = tokio::io::duplex(1024 * 1024);
            let holds = b.version_vector().unwrap();
            let serving = async {
                read_frame(&mut theirs).await.unwrap();
                let vectors = Message::Vectors {
                    servable: holds.clone(),
                    witnessed: holds,
                    facts: block(None),
                    facts_gen: Some(1),
                    echo: None,
                    replay_from: None,
                    newest_epochs: Vec::new(),
                };
                write_frame(&mut theirs, &vectors).await.unwrap();
                read_frame(&mut theirs).await.unwrap();
                write_frame(&mut theirs, &answer).await.unwrap();
                while let Ok(ask) = read_frame(&mut theirs).await {
                    let Message::AskSnapshot { after, collection } = ask else { break };
                    if !whole {
                        break;
                    }
                    let page = b.snapshot_page(after, collection).unwrap();
                    write_frame(&mut theirs, &Message::Snapshot(Box::new(page))).await.unwrap();
                }
                drop(theirs);
            };
            let addr: SocketAddr = "127.0.0.1:1".parse().unwrap();
            let round = async {
                let round = sync_over(&a, &mut ours, addr, b.node_id(), None, &mut stalls).await;
                drop(ours);
                round
            };
            let ((), round) = tokio::join!(serving, round);
            assert!(whole || round.is_err(), "premise: {case}: {round:?}");
            assert_eq!(
                catch_up.standing().in_place,
                if whole { is_in_place } else { was },
                "{case}"
            );
            assert_eq!(
                catch_up.lacks_what_was_left(std::time::Instant::now()),
                was && !whole,
                "{case}"
            );
        }
        assert!(a.version_vector().unwrap().covers(&b.version_vector().unwrap()), "whole");
        let expected = match is_in_place {
            true => ServeVerdict::InPlaceOfEntries { since: at.min(Hlc::new(7, 0)) },
            false => ServeVerdict::StateHeld,
        };
        assert_eq!(a.serve_verdict(&VersionVector::new()).unwrap(), expected, "{case}");
    }
}

/// The measure beside the asks goes on after each rest, to the last document.
#[tokio::test]
async fn the_documents_are_measured_to_the_last_beside_the_asks() {
    let (_dir, e) = engine();
    let c = e.create_collection_with_policy("shop", "wide", MergePolicy::Field, None).unwrap();
    for id in 0..4i64 {
        e.insert(&c, doc! { "_id": id }).unwrap();
    }
    // Two documents take longer than one stretch of it.
    e.measure_takes_for_test(MEASURE_STEP * 2 / 3);
    let e = Arc::new(e);
    measure_documents(Arc::clone(&e)).await;
    e.measure_takes_for_test(Duration::ZERO);
    let ask = e.in_place_of_entries(&[], Duration::ZERO).unwrap();
    assert_eq!(ask, InPlace::Snapshot, "none is left to measure");
}

/// The loop asks a peer that gives nothing for now again within [`crate::health::NOT_YET`], however long its interval is:
/// the turns wait for that, and so does an operator who has deleted a document.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_loop_asks_a_peer_that_gives_nothing_for_now_again_soon() {
    let (_b_dir, b) = engine();
    hold_a_large_entry(&b);
    // It catches up itself, so it sends nobody who does not to a snapshot.
    let marks = tempfile::tempdir().unwrap();
    let catch_up = CatchUp::open(marks.path(), Duration::from_secs(120));
    catch_up.mark(CatchUpReason::Snapshot).unwrap();
    let theirs = members_of(&catch_up);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (b_id, b) = (b.node_id(), Arc::new(b));
    let tls = Arc::new(crate::tls::ClusterTls::new().unwrap());
    let serving =
        tokio::spawn(serve_with(b, listener, SECRET.into(), None, None, None, tls, Some(theirs)));

    let (a_dir, a) = engine();
    let members = members_of(&CatchUp::open(a_dir.path(), Duration::from_secs(120)));
    members.insert_for_test(addr, b_id);
    let mut config = crate::peers::ReplicationConfig::new(
        vec![crate::discovery::SeedSource::Static(Vec::new())],
        SECRET.into(),
        "127.0.0.1:1".parse().unwrap(),
    );
    config.sync_interval = Duration::from_secs(100);
    config.members = Some(members);
    let watch = crate::loop_seam::Watch::of(a.node_id(), None);
    let looping = tokio::spawn(crate::peers::replicate(Arc::new(a), config));
    let backs_off = async {
        loop {
            let seen = watch.seen().into_iter().find_map(|seen| match seen {
                crate::loop_seam::Seen::BacksOff { from, until } => Some(until - from),
                _ => None,
            });
            match seen {
                Some(time) => return time,
                None => tokio::time::sleep(Duration::from_millis(20)).await,
            }
        }
    };
    let time = tokio::time::timeout(Duration::from_secs(60), backs_off).await;
    looping.abort();
    serving.abort();
    assert_eq!(time.expect("a round that failed"), crate::health::NOT_YET);
}
