//! Who sends whom to a snapshot of the whole database ([`crate::turn`]), at the two ends of a contact.

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use bson::doc;
use kimmy_core::{DocId, Epoch, Hlc, MergePolicy, NodeId, Origin, VersionVector};
use kimmy_storage::{Engine, RetentionPolicy};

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

fn block(reason: Option<CatchUpReason>) -> Option<Arc<Facts>> {
    let facts = Facts {
        boot: vec![7; 16],
        catching_up: reason.is_some(),
        catching_up_reason: reason,
        ..Facts::default()
    };
    Some(Arc::new(facts))
}

/// One member lost the entries to retention, the other holds one that no frame does. Each sends a peer to a snapshot, and
/// while it takes one itself only a peer that does so too.
#[tokio::test]
async fn a_member_that_catches_up_sends_only_a_peer_that_does_to_a_snapshot() {
    let (collected_dir, collected) = engine();
    let c = collected.create_collection("shop", "orders").unwrap();
    collected.insert(&c, doc! { "_id": 1i64 }).unwrap();
    collected.delete(&c, &DocId::Int64(1)).unwrap();
    let later = kimmy_storage::physical_now_ms() + 1_000_000_000;
    collected.collect_garbage_at(later, RetentionPolicy::new(0, 0)).unwrap();

    let (large_dir, large) = engine();
    large.lift_admission_caps_for_test();
    let c = large.create_collection_with_policy("shop", "wide", MergePolicy::Field, None).unwrap();
    let before = large.version_vector().unwrap();
    let numbers: bson::Document = (0..99).map(|i| (format!("f{i}"), 1i32.into())).collect();
    large.insert(&c, doc! { "_id": 1i64, "n".repeat(240_000): numbers }).unwrap();
    large.delete(&c, &DocId::Int64(1)).unwrap();

    let (_asker_dir, asker) = engine();
    for (dir, b, held) in
        [(&collected_dir, &collected, VersionVector::new()), (&large_dir, &large, before)]
    {
        let catch_up = CatchUp::open(dir.path(), Duration::from_secs(120));
        let members = Members::default();
        members.set_catch_up(Arc::clone(&catch_up));
        let from = held.get(b.origin());
        let ask = async |facts, held: Option<VersionVector>| {
            let (mut ours, theirs) = tokio::io::duplex(1024 * 1024);
            let budgets = ServeBudgets::serving();
            let serving = serve_peer(b, theirs, SECRET, BINDING, None, budgets, Some(&members));
            let asking = async {
                open_handshake(&asker, &mut ours, SECRET, BINDING).await.unwrap();
                let versions = Message::AskVersions { facts, facts_gen: Some(1), echo: None };
                write_frame(&mut ours, &versions).await.unwrap();
                read_frame(&mut ours).await.unwrap();
                let (marked, partial) = (Vec::new(), held.is_some());
                let entries = Message::AskEntries { from, limit: 1, held, marked, partial };
                write_frame(&mut ours, &entries).await.unwrap();
                let answer = read_frame(&mut ours).await.unwrap();
                drop(ours);
                answer
            };
            tokio::join!(serving, asking).1
        };
        let sent = |answer| matches!(answer, Message::BeyondHorizon {});
        assert!(sent(ask(block(None), Some(held.clone())).await));
        catch_up.mark(CatchUpReason::Snapshot).unwrap();
        for not_marked in [None, block(None)] {
            let answer = ask(not_marked, Some(held.clone())).await;
            assert!(
                matches!(&answer, Message::Fault(why) if why.contains("ask again")),
                "{answer:?}"
            );
        }
        assert!(sent(ask(block(Some(CatchUpReason::SeededEmpty)), Some(held.clone())).await));
        // The repair of one collection makes no member take the whole database.
        assert!(!matches!(ask(block(None), None).await, Message::Fault(_)));
    }
}

/// A round with a peer that says of itself `peer` and gives `answer` for the entries. Whether the member asked for a
/// snapshot, whether it is marked, and what the round came to. If `sends_another`, it sent a third member to one meanwhile.
async fn a_round(
    peer: Option<CatchUpReason>,
    sends_another: bool,
    answer: Message,
) -> (bool, bool, Result<SyncOutcome, ProtocolError>) {
    let their_node = NodeId::from_bytes([9; 16]);
    let (dir, a) = engine();
    let catch_up = CatchUp::open(dir.path(), Duration::from_secs(120));
    let mut stalls = PeerStalls::new();
    stalls.set_catch_up(Some(Arc::clone(&catch_up)));
    let (mut ours, theirs) = tokio::io::duplex(1024 * 1024);
    let answers = async {
        let mut theirs = theirs;
        read_frame(&mut theirs).await.unwrap();
        let mut holds = VersionVector::new();
        holds.insert(Origin::new(their_node, Epoch::ZERO), Hlc::new(9_000, 0));
        let vectors = Message::Vectors {
            servable: holds.clone(),
            witnessed: holds,
            facts: block(peer),
            facts_gen: Some(1),
            echo: None,
            replay_from: None,
            newest_epochs: Vec::new(),
        };
        write_frame(&mut theirs, &vectors).await.unwrap();
        assert!(matches!(read_frame(&mut theirs).await.unwrap(), Message::AskEntries { .. }));
        if sends_another {
            let (other, now) = (NodeId::from_bytes([3; 16]), std::time::Instant::now());
            let sends =
                catch_up.sends_to_a_snapshot(a.node_id(), other, false, Lacks::History, now);
            assert!(sends);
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
    let (asked, round) = tokio::join!(answers, round);
    (asked, catch_up.is_set(), round)
}

#[tokio::test]
async fn a_member_takes_no_snapshot_of_a_peer_that_catches_up_nor_after_it_sent_another() {
    for (peer, sends_another, takes) in [
        (None, false, true),
        (Some(CatchUpReason::Restored), false, false),
        (Some(CatchUpReason::SeededEmpty), false, false),
        (Some(CatchUpReason::Snapshot), false, false),
        (None, true, false),
    ] {
        let (asked, marked, round) = a_round(peer, sends_another, Message::BeyondHorizon {}).await;
        let case = format!("{peer:?}, {sends_another}: {round:?}");
        assert_eq!((asked, marked), (takes, takes), "{case}");
        assert_eq!(matches!(round, Err(ProtocolError::NotYet(_))), !takes, "{case}");
    }
}

/// Such a peer is asked again soon ([`crate::health::NOT_YET`]), so the error must be the one that says so.
#[tokio::test]
async fn a_peer_that_gives_nothing_for_now_ends_the_round_as_one_that_has_nothing_yet() {
    for answer in [Message::Fault(NOT_NOW.into()), Message::BatchTooLarge { fits: 0 }] {
        let (asked, marked, round) = a_round(None, false, answer).await;
        assert!(!asked && !marked);
        assert!(matches!(round, Err(ProtocolError::NotYet(_))), "{round:?}");
    }
}

/// The block a member sends says of its marker what is so at that moment: a peer decides by it.
#[test]
fn a_member_says_at_once_that_it_catches_up_and_that_it_has() {
    let dir = tempfile::tempdir().unwrap();
    let catch_up = CatchUp::open(dir.path(), Duration::from_secs(120));
    let members = Members::default();
    members.set_catch_up(Arc::clone(&catch_up));
    let source = Arc::clone(&catch_up);
    members.set_facts_source(Arc::new(move || Facts {
        catching_up: source.is_set(),
        catching_up_reason: source.reason(),
        ..Facts::default()
    }));
    let says = || members.local_facts().unwrap().0.catching_up;
    assert!(!says());
    catch_up.mark(CatchUpReason::Snapshot).unwrap();
    assert!(says());
    std::fs::remove_file(dir.path().join(crate::catchup::FILE)).unwrap();
    catch_up.refresh();
    assert!(!catch_up.is_set(), "premise: the operator's clear");
    assert!(!says());
}

/// Where there is a third member to ask, the first `BeyondHorizon` of a tick is set aside (ADR-224). It was an answer that
/// sent this member to a snapshot all the same, so a member that gave way to the peer still sends no lower one.
#[tokio::test]
async fn giving_way_is_kept_over_a_contact_that_sets_the_answer_aside() {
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
                    let now = std::time::Instant::now();
                    sent_lower.push(catch_up.sends_to_a_snapshot(
                        a.node_id(),
                        lower,
                        false,
                        Lacks::History,
                        now,
                    ));
                }
                write_frame(&mut theirs, &Message::BeyondHorizon {}).await.unwrap();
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
        }
        assert_eq!(catch_up.is_set(), tick == 2, "tick {tick}: it sent {sent_lower:?}");
    }
    assert_eq!(sent_lower, [true, false]);
}

/// A member that was not catching up notes who sent it to a snapshot before it has a page of it, and that it has had the
/// snapshot once it is whole.
#[tokio::test]
async fn the_marker_names_the_peer_until_its_snapshot_is_whole() {
    let (_b_dir, b) = engine();
    let c = b.create_collection("shop", "orders").unwrap();
    b.insert(&c, doc! { "_id": 1i64 }).unwrap();
    b.delete(&c, &DocId::Int64(1)).unwrap();
    let later = kimmy_storage::physical_now_ms() + 1_000_000_000;
    b.collect_garbage_at(later, RetentionPolicy::new(0, 0)).unwrap();

    let (dir, a) = engine();
    let catch_up = CatchUp::open(dir.path(), Duration::from_secs(120));
    let mut stalls = PeerStalls::new();
    stalls.set_catch_up(Some(Arc::clone(&catch_up)));
    let marker = || std::fs::read_to_string(dir.path().join(crate::catchup::FILE)).unwrap();
    let names = |text: &str| text.contains(&format!("sent_by = {}", b.node_id()));

    // The connection is lost once the page was asked for.
    let (mut ours, mut theirs) = tokio::io::duplex(1024 * 1024);
    let holds = b.version_vector().unwrap();
    let lost = async {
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
        write_frame(&mut theirs, &Message::BeyondHorizon {}).await.unwrap();
        let asked = read_frame(&mut theirs).await;
        assert!(matches!(asked, Ok(Message::AskSnapshot { .. })), "premise: {asked:?}");
        drop(theirs);
    };
    let addr: SocketAddr = "127.0.0.1:1".parse().unwrap();
    let round = sync_over(&a, &mut ours, addr, b.node_id(), None, &mut stalls);
    let ((), round) = tokio::join!(lost, round);
    assert!(round.is_err() && catch_up.is_set(), "premise: {round:?}");
    let text = marker();
    assert!(text.contains("was_current = true") && names(&text), "{text}");

    let (mut ours, theirs) = tokio::io::duplex(1024 * 1024);
    let budgets = ServeBudgets::serving();
    let serving = serve_peer(&b, theirs, SECRET, BINDING, None, budgets, None);
    let round = async {
        open_handshake(&a, &mut ours, SECRET, BINDING).await.unwrap();
        let round = sync_over(&a, &mut ours, addr, b.node_id(), None, &mut stalls).await;
        drop(ours);
        round
    };
    let (_, round) = tokio::join!(serving, round);
    round.unwrap();
    assert!(a.version_vector().unwrap().covers(&b.version_vector().unwrap()), "premise: whole");
    let text = marker();
    assert!(text.contains("was_current = true") && !names(&text), "{text}");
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
    let c = b.create_collection("shop", "orders").unwrap();
    b.insert(&c, doc! { "_id": 1i64 }).unwrap();
    b.delete(&c, &DocId::Int64(1)).unwrap();
    let later = kimmy_storage::physical_now_ms() + 1_000_000_000;
    b.collect_garbage_at(later, RetentionPolicy::new(0, 0)).unwrap();
    // It catches up itself, so it sends nobody who does not to a snapshot.
    let marks = tempfile::tempdir().unwrap();
    let catch_up = CatchUp::open(marks.path(), Duration::from_secs(120));
    catch_up.mark(CatchUpReason::Snapshot).unwrap();
    let theirs = Members::default();
    theirs.set_catch_up(catch_up);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (b_id, b) = (b.node_id(), Arc::new(b));
    let tls = Arc::new(crate::tls::ClusterTls::new().unwrap());
    let serving =
        tokio::spawn(serve_with(b, listener, SECRET.into(), None, None, None, tls, Some(theirs)));

    let (_a_dir, a) = engine();
    let members = Members::default();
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
