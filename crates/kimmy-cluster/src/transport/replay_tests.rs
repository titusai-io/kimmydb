//! The replay a restored member's peer serves on the contact the peer opened
//! (ADR-212's addendum): the ask on `Vectors`, the pages and their acks, what the
//! member accepts and refuses, and that the ordinary round goes on.

use kimmy_core::Epoch;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use kimmy_core::{Hlc, NodeId, OpKind, OplogEntry, Stamp};
use kimmy_storage::Engine;

use super::*;
use crate::catchup::CatchUp;
use crate::protocol::ReplayStall;
use crate::second_dispatcher::a_second_dispatcher;

const SECRET: &str = "a-replay-inbound-secret";
const BINDING: &[u8] = b"a-replay-inbound-binding";

/// A parked event of the member's own origin, and what may release it.
mod own_park;

/// The restart scan against a writer that stopped or was put back under the epoch it kept.
mod abandon_scan;

fn addr() -> SocketAddr {
    "127.0.0.1:7199".parse().unwrap()
}

/// A restored member A (its backup lacks the tail), its armed catch-up state and
/// `Members`, and a holder C of the whole tail.
struct Fixture {
    a: Engine,
    c: Engine,
    catch_up: Arc<CatchUp>,
    members: Members,
    lost: i64,
    _dirs: Vec<tempfile::TempDir>,
}

/// `lost` documents written after the backup, `big` bytes each.
fn fixture(lost: i64, big: usize) -> Fixture {
    fixture_with_tail(lost, big, 0)
}

/// [`fixture`], and C also holds `tail` entries of a third origin that sort between
/// the backup and the lost writes: what a serve's walk must read past to reach them.
fn fixture_with_tail(lost: i64, big: usize, tail: usize) -> Fixture {
    let writer_dir = tempfile::tempdir().unwrap();
    let writer = Engine::open(&writer_dir.path().join("kimmy.redb")).unwrap();
    let orders = writer.create_collection("shop", "orders").unwrap();
    writer.insert_many(&orders, (0..2).map(|i| bson::doc! { "_id": i }).collect()).unwrap();
    let mut backup = Vec::new();
    writer.backup_to(&mut backup, kimmy_storage::WalkScope::Request).unwrap();
    let backup_at = writer.version_vector().unwrap().get(writer.origin());
    // The lost writes are stamped after the third origin's entries.
    std::thread::sleep(Duration::from_millis(15));
    let pad = "x".repeat(big);
    for chunk in (2..2 + lost).collect::<Vec<_>>().chunks(100) {
        writer
            .insert_many(
                &orders,
                chunk.iter().map(|i| bson::doc! { "_id": *i, "pad": pad.clone() }).collect(),
            )
            .unwrap();
    }
    let c_dir = tempfile::tempdir().unwrap();
    let c = Engine::open(&c_dir.path().join("kimmy.redb")).unwrap();
    let mut from = Hlc::ZERO;
    loop {
        let window =
            writer.entries_for_peer(from, MAX_BATCH, kimmy_storage::WalkScope::Background).unwrap();
        c.apply_batch(&window.entries).unwrap();
        if window.exhausted {
            break;
        }
        from = window.entries.last().unwrap().stamp.hlc;
    }
    if tail > 0 {
        let third = NodeId::generate();
        let entries: Vec<OplogEntry> = (0..tail)
            .map(|k| OplogEntry {
                stamp: Stamp::new(Hlc::new(backup_at.wall_ms + 1, k as u16), third, Epoch::ZERO),
                kind: OpKind::Insert,
                collection: orders.id,
                doc_id: Some(kimmy_core::DocId::String(format!("third{k}"))),
                body: Some(
                    bson::serialize_to_vec(&bson::doc! { "_id": format!("third{k}") }).unwrap(),
                ),
                meta: None,
            })
            .collect();
        for chunk in entries.chunks(500) {
            c.apply_batch(chunk).unwrap();
        }
    }
    let a_dir = tempfile::tempdir().unwrap();
    let path = a_dir.path().join("kimmy.redb");
    kimmy_storage::backup::restore(&path, &mut backup.as_slice()).unwrap();
    let a = Engine::open(&path).unwrap();
    assert_eq!(a.node_id(), writer.node_id());
    a.create_collection("shop", "startup").unwrap();
    let marker_dir = tempfile::tempdir().unwrap();
    let catch_up = CatchUp::open(marker_dir.path(), Duration::from_secs(120));
    catch_up.arm_replay(a.own_position_at_open(), None).unwrap();
    let members = Members::default();
    members.set_catch_up(Arc::clone(&catch_up));
    Fixture { a, c, catch_up, members, lost, _dirs: vec![writer_dir, c_dir, a_dir, marker_dir] }
}

impl Fixture {
    fn orders(&self) -> u64 {
        let held = self.a.get_collection("shop", "orders").unwrap();
        self.a.count(&held, kimmy_storage::WalkScope::Request).unwrap()
    }

    /// One round: C dials A, over the real serve and sync code.
    async fn round(&self) -> Result<SyncOutcome, ProtocolError> {
        let (mut ours, far) = tokio::io::duplex(MAX_FRAME);
        let serving = async {
            let _ = serve_peer(
                &self.a,
                far,
                SECRET,
                BINDING,
                None,
                ServeBudgets::serving(),
                Some(&self.members),
            )
            .await;
        };
        let mut stalls = PeerStalls::new();
        let asking = async {
            open_handshake(&self.c, &mut ours, SECRET, BINDING).await.unwrap();
            let outcome =
                sync_over(&self.c, &mut ours, addr(), self.a.node_id(), None, &mut stalls).await;
            drop(ours);
            outcome
        };
        let ((), outcome) = tokio::join!(serving, asking);
        outcome
    }
}

/// C dials A once, and A's side is served until the stream closes; returns what the
/// scripted dialer saw. For tests that send frames by hand.
async fn scripted<F, Fut>(f: &Fixture, script: F) -> Result<(), ProtocolError>
where
    F: FnOnce(tokio::io::DuplexStream) -> Fut,
    Fut: std::future::Future<Output = ()>,
{
    let (mut ours, far) = tokio::io::duplex(MAX_FRAME);
    let serving =
        serve_peer(&f.a, far, SECRET, BINDING, None, ServeBudgets::serving(), Some(&f.members));
    let asking = async {
        open_handshake(&f.c, &mut ours, SECRET, BINDING).await.unwrap();
        f_script(&mut ours, f).await;
        script(ours).await;
    };
    let (served, ()) = tokio::join!(serving, asking);
    // The script ending closes the stream, which is how a peer's contact ends.
    match served {
        Err(ProtocolError::Closed) => Ok(()),
        Err(ProtocolError::Io(e)) if e.kind() == std::io::ErrorKind::UnexpectedEof => Ok(()),
        other => other,
    }
}

/// Nothing: the hook point every scripted test starts from.
async fn f_script(_stream: &mut tokio::io::DuplexStream, _f: &Fixture) {}

async fn ask_versions(stream: &mut tokio::io::DuplexStream) -> Option<Stamp> {
    write_frame(stream, &Message::AskVersions { facts: None, facts_gen: None, echo: None })
        .await
        .unwrap();
    match read_frame(stream).await.unwrap() {
        Message::Vectors { replay_from, .. } => replay_from,
        other => panic!("{other:?}"),
    }
}

/// The replay position just after `hlc` on A's node, in every epoch.
fn pos(f: &Fixture, hlc: Hlc) -> Stamp {
    crate::catchup::replay_after(hlc, f.a.node_id())
}

/// An entry of A's origin above `hlc`, in a collection A has, to build pages by hand.
fn own_entry(f: &Fixture, hlc: Hlc, id: &str) -> OplogEntry {
    let orders = f.a.get_collection("shop", "orders").unwrap();
    OplogEntry {
        stamp: Stamp::new(hlc, f.a.node_id(), f.a.epoch()),
        kind: OpKind::Insert,
        collection: orders.id,
        doc_id: Some(kimmy_core::DocId::String(id.into())),
        body: Some(bson::serialize_to_vec(&bson::doc! { "_id": id }).unwrap()),
        meta: None,
    }
}

/// The whole replay rides C's own contact: A asks on its `Vectors`, C serves
/// the pages before its ordinary pull, A applies and acks, and the replay is
/// answered, with no dial from A at all.
#[tokio::test]
async fn an_inbound_contact_serves_the_whole_replay() {
    let f = fixture(MAX_BATCH as i64 * 2 + 50, 0);
    let before = f.orders();
    let served = replay_counters().get(true, ReplayResult::Served);
    // The serve has a time budget a loaded runner can spend before the last page; the
    // replay then goes on at the next contact, so the test allows a few.
    for _ in 0..8 {
        f.round().await.unwrap();
        if f.catch_up.replay_answered(f.c.node_id()) {
            break;
        }
    }
    assert!(f.catch_up.replay_answered(f.c.node_id()), "the replay is answered");
    assert_eq!(f.orders(), before + f.lost as u64, "every lost write is back");
    assert_eq!(f.catch_up.reason(), Some(crate::CatchUpReason::Restored));
    assert!(replay_counters().get(true, ReplayResult::Served) >= served + 3, "pages were served");
}

/// An unmarked member asks as well: it is armed, and nothing says it was restored
/// until the replay proves it.
#[tokio::test]
async fn an_armed_member_with_no_marker_asks() {
    let f = fixture(5, 0);
    assert_eq!(f.catch_up.reason(), None, "premise: unmarked");
    scripted(&f, |mut stream| async move {
        assert!(ask_versions(&mut stream).await.is_some(), "it asks");
    })
    .await
    .unwrap();
}

/// The ask is made only while the replay is armed and C has not answered it.
#[tokio::test]
async fn the_ask_is_made_only_while_armed_and_unanswered() {
    let f = fixture(5, 0);
    let c = f.c.node_id();
    let cursor = f.catch_up.replay_from(c, f.a.node_id());
    scripted(&f, |mut stream| async move {
        assert_eq!(ask_versions(&mut stream).await, Some(cursor));
    })
    .await
    .unwrap();
    f.catch_up.replay_finished(c);
    scripted(&f, |mut stream| async move {
        assert_eq!(ask_versions(&mut stream).await, None, "answered: no ask");
    })
    .await
    .unwrap();
    let off = fixture(5, 0);
    off.catch_up.forget_replay();
    scripted(&off, |mut stream| async move {
        assert_eq!(ask_versions(&mut stream).await, None, "not armed: no ask");
    })
    .await
    .unwrap();
}

/// A page nobody asked for is refused, and so is every page that is not what was
/// asked: the wrong start, too many entries, out of order, another origin's, or
/// below where it began.
#[tokio::test]
async fn pages_that_were_not_asked_for_are_refused() {
    let f = fixture(5, 0);
    let from = f.catch_up.replay_from(f.c.node_id(), f.a.node_id());
    let refused_before = replay_counters().get(true, ReplayResult::Refused);
    // No ask on this connection.
    let r = scripted(&f, |mut stream| async move {
        write_frame(
            &mut stream,
            &Message::ReplayEntries {
                from,
                entries: Vec::new(),
                exhausted: true,
                horizon: false,
                scanned_to: from,
            },
        )
        .await
        .unwrap();
    })
    .await;
    assert!(matches!(r, Err(ProtocolError::Malformed(_))), "{r:?}");

    let at = |n: u64| Hlc::new(from.hlc.wall_ms + n, 0);
    let pages: Vec<(&str, Message)> = vec![
        (
            "a different start",
            Message::ReplayEntries {
                from: pos(&f, at(1)),
                entries: Vec::new(),
                exhausted: true,
                horizon: false,
                scanned_to: pos(&f, at(1)),
            },
        ),
        (
            "scanned to before its own last entry",
            Message::ReplayEntries {
                from,
                entries: vec![own_entry(&f, at(5), "a")],
                exhausted: false,
                horizon: false,
                scanned_to: pos(&f, at(4)),
            },
        ),
        (
            "out of order",
            Message::ReplayEntries {
                from,
                entries: vec![own_entry(&f, at(5), "b"), own_entry(&f, at(4), "a")],
                exhausted: false,
                horizon: false,
                scanned_to: pos(&f, at(9)),
            },
        ),
        (
            "at or below where it began",
            Message::ReplayEntries {
                from,
                entries: vec![own_entry(&f, from.hlc, "a")],
                exhausted: false,
                horizon: false,
                scanned_to: pos(&f, at(9)),
            },
        ),
        (
            "another origin's entry",
            Message::ReplayEntries {
                from,
                entries: vec![OplogEntry {
                    stamp: Stamp::new(at(5), NodeId::generate(), Epoch::ZERO),
                    ..own_entry(&f, at(5), "a")
                }],
                exhausted: false,
                horizon: false,
                scanned_to: pos(&f, at(9)),
            },
        ),
        (
            "the same start's HLC in another epoch",
            Message::ReplayEntries {
                from: Stamp { epoch: Epoch::ZERO, ..from },
                entries: Vec::new(),
                exhausted: true,
                horizon: false,
                scanned_to: pos(&f, at(9)),
            },
        ),
        (
            "two epochs at one HLC out of stamp order",
            Message::ReplayEntries {
                from,
                entries: vec![
                    own_entry(&f, at(5), "b"),
                    OplogEntry {
                        stamp: Stamp::new(at(5), f.a.node_id(), Epoch::ZERO),
                        ..own_entry(&f, at(5), "a")
                    },
                ],
                exhausted: false,
                horizon: false,
                scanned_to: pos(&f, at(9)),
            },
        ),
        (
            "scanned to another member's position",
            Message::ReplayEntries {
                from,
                entries: vec![own_entry(&f, at(5), "a")],
                exhausted: false,
                horizon: false,
                scanned_to: Stamp::new(at(9), NodeId::generate(), Epoch::ZERO),
            },
        ),
        (
            "more than a batch",
            Message::ReplayEntries {
                from,
                entries: (1..=MAX_BATCH as u64 + 1)
                    .map(|n| own_entry(&f, at(n), &n.to_string()))
                    .collect(),
                exhausted: false,
                horizon: false,
                scanned_to: pos(&f, at(MAX_BATCH as u64 + 9)),
            },
        ),
    ];
    for (what, page) in pages {
        let r = scripted(&f, |mut stream| async move {
            assert!(ask_versions(&mut stream).await.is_some());
            write_frame(&mut stream, &page).await.unwrap();
        })
        .await;
        assert!(matches!(r, Err(ProtocolError::Malformed(_))), "{what}: {r:?}");
        assert!(!f.catch_up.replay_answered(f.c.node_id()), "{what}: nothing is answered");
    }
    assert!(replay_counters().get(true, ReplayResult::Refused) >= refused_before + 9);
}

/// **An empty page that is not the end answers nothing.** A budget cut or a batch
/// cut to fit a frame says nothing of what lies beyond it; only `exhausted` finishes.
#[tokio::test]
async fn an_empty_page_that_is_not_the_end_does_not_finish_the_replay() {
    let f = fixture(5, 0);
    let c = f.c.node_id();
    let from = f.catch_up.replay_from(c, f.a.node_id());
    scripted(&f, |mut stream| async move {
        assert!(ask_versions(&mut stream).await.is_some());
        write_frame(
            &mut stream,
            &Message::ReplayEntries {
                from,
                entries: Vec::new(),
                exhausted: false,
                horizon: false,
                scanned_to: from,
            },
        )
        .await
        .unwrap();
        match read_frame(&mut stream).await.unwrap() {
            Message::ReplayAck { next_from, done, stalled } => {
                assert_eq!((next_from, done, stalled), (from, false, None));
            }
            other => panic!("{other:?}"),
        }
        // The end: empty and exhausted.
        write_frame(
            &mut stream,
            &Message::ReplayEntries {
                from,
                entries: Vec::new(),
                exhausted: true,
                horizon: false,
                scanned_to: from,
            },
        )
        .await
        .unwrap();
        match read_frame(&mut stream).await.unwrap() {
            Message::ReplayAck { done, .. } => assert!(done),
            other => panic!("{other:?}"),
        }
    })
    .await
    .unwrap();
    assert!(f.catch_up.replay_answered(c));
}

/// A horizon page is not an answer: it records the horizon, acks without
/// finishing, and the replay stays owed.
#[tokio::test]
async fn a_horizon_page_is_recorded_and_answers_nothing() {
    let f = fixture(5, 0);
    let c = f.c.node_id();
    let from = f.catch_up.replay_from(c, f.a.node_id());
    scripted(&f, |mut stream| async move {
        assert!(ask_versions(&mut stream).await.is_some());
        write_frame(
            &mut stream,
            &Message::ReplayEntries {
                from,
                entries: Vec::new(),
                exhausted: false,
                horizon: true,
                scanned_to: from,
            },
        )
        .await
        .unwrap();
        match read_frame(&mut stream).await.unwrap() {
            Message::ReplayAck { done, .. } => assert!(!done),
            other => panic!("{other:?}"),
        }
    })
    .await
    .unwrap();
    assert!(!f.catch_up.replay_answered(c));
    assert!(
        matches!(
            f.catch_up.replay_beyond_horizon(c, std::time::Instant::now()),
            crate::catchup::Horizon::Again
        ),
        "the first horizon was already recorded"
    );
}

/// **No livelock.** A page naming a collection A lacks stalls the replay for this
/// contact only: the ordinary pull in the same round brings the collection (C created
/// it), and the next contact finishes. The connection is never closed for it.
#[tokio::test]
async fn a_stalled_page_still_lets_the_ordinary_pull_run_and_the_next_contact_finishes() {
    let writer_dir = tempfile::tempdir().unwrap();
    let writer = Engine::open(&writer_dir.path().join("kimmy.redb")).unwrap();
    writer.create_collection("shop", "orders").unwrap();
    let mut backup = Vec::new();
    writer.backup_to(&mut backup, kimmy_storage::WalkScope::Request).unwrap();

    // C holds a collection its own origin created, and a write of A's origin in it.
    let c_dir = tempfile::tempdir().unwrap();
    let c = Engine::open(&c_dir.path().join("kimmy.redb")).unwrap();
    let elsewhere = c.create_collection("shop", "peer_only").unwrap();
    // Just after the backup, so that A's own later writes sort above it and C still
    // lacks them.
    let backup_at = writer.version_vector().unwrap().get(writer.origin());
    let lost = OplogEntry {
        stamp: Stamp::new(Hlc::new(backup_at.wall_ms + 1, 0), writer.node_id(), writer.epoch()),
        kind: OpKind::Insert,
        collection: elsewhere.id,
        doc_id: Some(kimmy_core::DocId::String("lost".into())),
        body: Some(bson::serialize_to_vec(&bson::doc! { "_id": "lost" }).unwrap()),
        meta: None,
    };
    c.apply_batch(std::slice::from_ref(&lost)).unwrap();

    let a_dir = tempfile::tempdir().unwrap();
    let path = a_dir.path().join("kimmy.redb");
    kimmy_storage::backup::restore(&path, &mut backup.as_slice()).unwrap();
    let a = Engine::open(&path).unwrap();
    std::thread::sleep(Duration::from_millis(10));
    a.create_collection("shop", "startup").unwrap();
    let marker_dir = tempfile::tempdir().unwrap();
    let catch_up = CatchUp::open(marker_dir.path(), Duration::from_secs(120));
    catch_up.arm_replay(a.own_position_at_open(), None).unwrap();
    let members = Members::default();
    members.set_catch_up(Arc::clone(&catch_up));
    let f = Fixture {
        a,
        c,
        catch_up,
        members,
        lost: 0,
        _dirs: vec![writer_dir, c_dir, a_dir, marker_dir],
    };
    assert!(f.a.get_collection("shop", "peer_only").is_err(), "premise: A lacks the collection");

    // First contact: the page stalls and nothing is answered, but the contact is not
    // spent: C's ordinary round on the same connection ran (it pulled A's own
    // collection), and the next contact is not blocked.
    let stalled = replay_counters().get(true, ReplayResult::Stalled);
    f.round().await.unwrap();
    assert!(
        replay_counters().get(true, ReplayResult::Stalled) > stalled,
        "the stalled page is counted, by way"
    );
    assert!(!f.catch_up.replay_answered(f.c.node_id()), "stalled: nothing is answered");
    assert!(
        f.c.get_collection("shop", "startup").is_ok(),
        "the stalled contact still ran C's ordinary pull from A"
    );
    // A contact the peer opens does not push its own collections to A, so A learns
    // the collection as it always did: by its own round with a member that has it
    // (here a member B, which A can dial).
    assert!(f.a.get_collection("shop", "peer_only").is_err());
    let b_dir = tempfile::tempdir().unwrap();
    let b = Engine::open(&b_dir.path().join("kimmy.redb")).unwrap();
    let window =
        f.c.entries_for_peer(Hlc::ZERO, MAX_BATCH, kimmy_storage::WalkScope::Background).unwrap();
    let theirs: Vec<_> =
        window.entries.iter().filter(|e| e.stamp.node == f.c.node_id()).cloned().collect();
    b.apply_batch(&theirs).unwrap();
    let (mut ours, far) = tokio::io::duplex(MAX_FRAME);
    let serving =
        serve_peer(&b, far, SECRET, BINDING, None, ServeBudgets::serving(), None::<&Members>);
    let asking = async {
        open_handshake(&f.a, &mut ours, SECRET, BINDING).await.unwrap();
        let mut stalls = PeerStalls::new();
        let outcome = sync_over(&f.a, &mut ours, addr(), b.node_id(), None, &mut stalls).await;
        drop(ours);
        outcome
    };
    let (_, outcome) = tokio::join!(serving, asking);
    outcome.unwrap();
    assert!(f.a.get_collection("shop", "peer_only").is_ok(), "A's own round brought it");
    // Second contact: the collection is here, the page applies, and it is answered.
    f.round().await.unwrap();
    assert!(f.catch_up.replay_answered(f.c.node_id()));
    assert_eq!(f.catch_up.reason(), Some(crate::CatchUpReason::Restored));
}

/// The wire: the stall rides the ack, and a page never carries what an older
/// build would take for something else.
#[test]
fn the_new_frames_round_trip_and_an_older_build_ignores_the_ask() {
    use serde::Deserialize;
    let node = NodeId::from_bytes([4; 16]);
    let tied = Stamp::new(Hlc::new(4, 0), node, Epoch::new(Hlc::new(2, 0), [7; 8]));
    let frames = vec![
        Message::ReplayEntries {
            from: crate::catchup::replay_after(Hlc::new(3, 1), node),
            entries: Vec::new(),
            exhausted: true,
            horizon: false,
            scanned_to: Stamp::new(Hlc::new(3, 1), node, Epoch::from_u64(5)),
        },
        Message::ReplayAck { next_from: tied, done: false, stalled: None },
        Message::ReplayAck {
            next_from: tied,
            done: false,
            stalled: Some(ReplayStall::PurgePending),
        },
    ];
    for frame in frames {
        let doc = bson::serialize_to_document(&frame).unwrap();
        let back: Message = bson::deserialize_from_document(doc).unwrap();
        assert_eq!(back, frame);
    }
    // A `Vectors` with the ask, read by a build that predates it: the key is dropped.
    #[derive(Debug, Deserialize)]
    enum Before {
        Vectors {
            servable: kimmy_core::VersionVector,
            witnessed: kimmy_core::VersionVector,
        },
        #[allow(dead_code)]
        Versions(kimmy_core::VersionVector),
    }
    let with_ask = Message::Vectors {
        servable: Default::default(),
        witnessed: Default::default(),
        facts: None,
        facts_gen: None,
        echo: None,
        replay_from: Some(tied),
        newest_epochs: Vec::new(),
    };
    let back: Message =
        bson::deserialize_from_document(bson::serialize_to_document(&with_ask).unwrap()).unwrap();
    assert_eq!(back, with_ask, "the ask round-trips as the whole stamp");
    let doc = bson::serialize_to_document(&with_ask).unwrap();
    assert!(matches!(bson::deserialize_from_document::<Before>(doc), Ok(Before::Vectors { .. })));
    // A frame with no ask has no key at all.
    let without = Message::Vectors {
        servable: Default::default(),
        witnessed: Default::default(),
        facts: None,
        facts_gen: None,
        echo: None,
        replay_from: None,
        newest_epochs: Vec::new(),
    };
    let doc = bson::serialize_to_document(&without).unwrap();
    assert!(!doc.get_document("Vectors").unwrap().contains_key("replay_from"));
    // A build that predates the pages cannot read one: it is malformed to it.
    #[derive(Debug, Deserialize)]
    enum Older {
        #[allow(dead_code)]
        Versions(kimmy_core::VersionVector),
    }
    let page = bson::serialize_to_document(&frames_page()).unwrap();
    assert!(bson::deserialize_from_document::<Older>(page).is_err());
}

fn frames_page() -> Message {
    let zero = Stamp::new(Hlc::ZERO, NodeId::from_bytes([0; 16]), Epoch::ZERO);
    Message::ReplayEntries {
        from: zero,
        entries: Vec::new(),
        exhausted: true,
        horizon: false,
        scanned_to: zero,
    }
}

/// The dialer's side, against a scripted answerer: it ends its replay for the
/// contact when an ack does not advance, however the answerer words it.
#[tokio::test]
async fn an_ack_that_does_not_advance_ends_the_replay_for_the_contact() {
    // More than one page, so that a dialler that kept going would send a second.
    let f = fixture(MAX_BATCH as i64 * 2 + 5, 0);
    let (mut ours, mut theirs) = tokio::io::duplex(MAX_FRAME);
    let from = crate::catchup::replay_after(Hlc::new(1, 0), f.a.node_id());
    // UNSUPERVISED: a scripted peer or racing applier in a test, joined below, whose panic fails it
    let scripted = tokio::spawn(async move {
        let mut pages = 0usize;
        while let Ok(Message::ReplayEntries { from, .. }) = read_frame(&mut theirs).await {
            pages += 1;
            // A constant ack: the position it was asked from, never moving.
            write_frame(
                &mut theirs,
                &Message::ReplayAck { next_from: from, done: false, stalled: None },
            )
            .await
            .unwrap();
        }
        pages
    });
    // The dialer holds the whole tail; the peer (A) is the origin it serves.
    let theirs_vector = kimmy_core::VersionVector::default();
    let served =
        serve_replay(&f.c, &mut ours, addr(), f.a.node_id(), &theirs_vector, from, f.a.epoch())
            .await
            .unwrap();
    drop(ours);
    assert_eq!(served, ReplayServed::InStep);
    assert_eq!(scripted.await.unwrap(), 1, "one page, then it stopped: it does not trust the ack");
}

/// A page that is never acked ends the round quietly: nothing more can be read from
/// a stream that may still hold the ack, so the contact is over without a failure.
#[tokio::test(start_paused = true)]
async fn a_missing_ack_ends_the_contact_without_failing_it() {
    let f = fixture(30, 0);
    let (mut ours, mut theirs) = tokio::io::duplex(MAX_FRAME);
    // UNSUPERVISED: a scripted peer or racing applier in a test, joined below, whose panic fails it
    let silent = tokio::spawn(async move {
        let _ = read_frame(&mut theirs).await;
        // Holds the stream open and says nothing.
        tokio::time::sleep(Duration::from_secs(3600)).await;
    });
    let before = replay_counters().get(true, ReplayResult::AckTimeout);
    let served = serve_replay(
        &f.c,
        &mut ours,
        addr(),
        f.a.node_id(),
        &kimmy_core::VersionVector::default(),
        crate::catchup::replay_after(Hlc::new(1, 0), f.a.node_id()),
        f.a.epoch(),
    )
    .await
    .unwrap();
    assert_eq!(served, ReplayServed::OutOfStep);
    assert_eq!(replay_counters().get(true, ReplayResult::AckTimeout), before + 1);
    silent.abort();
}

/// Serving the replay is a read: with C's writer held the whole time, the replay is
/// served and applied, and does not wait for it. A watchdog releases the writer after
/// twenty seconds, so a replay that needed it fails this test and does not hang it.
#[test]
fn the_replay_is_served_while_the_holders_writer_is_held() {
    let f = fixture(20, 0);
    let c = f.c.node_id();
    let (held, is_held) = std::sync::mpsc::channel();
    let (release, released) = std::sync::mpsc::channel::<()>();
    let holder = &f.c;
    let (done_in_time, answered) = std::thread::scope(|scope| {
        // UNSUPERVISED: a scripted peer or racing applier in a test, joined below, whose panic fails it
        let watcher = scope.spawn(move || {
            let hold = holder.hold_writer(kimmy_storage::WriterHolder::Bulk);
            held.send(()).unwrap();
            let in_time = released.recv_timeout(Duration::from_secs(20)).is_ok();
            drop(hold);
            in_time
        });
        is_held.recv().unwrap();
        tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap().block_on(
            async {
                let (mut ours, far) = tokio::io::duplex(MAX_FRAME);
                let serving = serve_peer(
                    &f.a,
                    far,
                    SECRET,
                    BINDING,
                    None,
                    ServeBudgets::serving(),
                    Some(&f.members),
                );
                let asking = async {
                    open_handshake(&f.c, &mut ours, SECRET, BINDING).await.unwrap();
                    let asked = ask_versions(&mut ours).await.expect("the ask");
                    let theirs = kimmy_core::VersionVector::default();
                    let served = serve_replay(
                        &f.c,
                        &mut ours,
                        addr(),
                        f.a.node_id(),
                        &theirs,
                        asked,
                        f.a.epoch(),
                    )
                    .await;
                    drop(ours);
                    served
                };
                let (_, served) = tokio::join!(serving, asking);
                assert_eq!(served.unwrap(), ReplayServed::InStep);
            },
        );
        release.send(()).unwrap();
        (watcher.join().unwrap(), f.catch_up.replay_answered(c))
    });
    assert!(done_in_time, "the replay waited for the holder's writer");
    assert!(answered, "the replay finished with the holder's writer held");
}

/// The same page applied twice, and from two places at once, is safe: the second
/// finds everything held, the clock only moves forward and the end is idempotent.
#[test]
fn applying_a_page_twice_and_at_once_is_safe() {
    let f = fixture(40, 0);
    let c = f.c.node_id();
    let from = f.catch_up.replay_from(c, f.a.node_id());
    let window =
        f.c.entries_for_peer(from.hlc, MAX_BATCH, kimmy_storage::WalkScope::Background).unwrap();
    let page: Vec<_> =
        window.entries.iter().filter(|e| e.stamp.node == f.a.node_id()).cloned().collect();
    assert!(!page.is_empty());
    let apply = |via| {
        replay_apply(&f.a, &f.catch_up, &"c", c, from, page.clone(), from, true, via).unwrap()
    };
    let (one, two) = std::thread::scope(|scope| {
        // UNSUPERVISED: a scripted peer or racing applier in a test, joined below, whose panic fails it
        let t1 = scope.spawn(|| apply(Via::Inbound));
        // UNSUPERVISED: a scripted peer or racing applier in a test, joined below, whose panic fails it
        let t2 = scope.spawn(|| apply(Via::Outbound));
        (t1.join().unwrap(), t2.join().unwrap())
    });
    assert!(matches!(one, ReplayPage::Done { .. }) && matches!(two, ReplayPage::Done { .. }));
    assert!(f.catch_up.replay_answered(c));
    assert_eq!(f.orders(), 2 + 40);
    // And once more after: nothing changes.
    assert!(matches!(apply(Via::Inbound), ReplayPage::Done { .. }));
    assert_eq!(f.orders(), 2 + 40);
}

/// Entries larger than a frame can carry a batch of: the page is sized by C, and the
/// replay still finishes across several.
#[tokio::test]
async fn pages_of_large_entries_are_sized_by_the_holder() {
    // Five entries of 14 MiB each are more than one frame of MAX_FRAME (64 MiB), and
    // far fewer than MAX_BATCH entries: the holder sizes the page, the member cannot.
    let f = fixture(5, 14 * 1024 * 1024);
    TEST_REPLAY_SERVE_TIME.with(|t| t.set(Some(Duration::from_secs(3600))));
    TEST_REPLAY_PAGES_SENT.with(|n| n.set(0));
    f.round().await.unwrap();
    let pages = TEST_REPLAY_PAGES_SENT.with(std::cell::Cell::get);
    TEST_REPLAY_SERVE_TIME.with(|t| t.set(None));
    // `write_frame` refuses a frame over MAX_FRAME, so every page that went out fits,
    // and the tail needed more than one of them.
    assert!(pages > 1, "the tail went in {pages} pages, each under MAX_FRAME ({MAX_FRAME})");
    assert!(f.catch_up.replay_answered(f.c.node_id()));
    assert_eq!(f.orders(), 2 + 5);
}

/// One contact serves at most the page cap, and the replay goes on at the next.
#[tokio::test]
async fn one_contact_serves_at_most_the_page_cap() {
    let f = fixture(MAX_BATCH as i64 * 3 + 5, 0);
    // The time box is out of play (an hour), so only the cap can end the serve.
    TEST_REPLAY_SERVE_TIME.with(|t| t.set(Some(Duration::from_secs(3600))));
    TEST_REPLAY_MAX_PAGES.with(|cap| cap.set(Some(2)));
    TEST_REPLAY_PAGES_SENT.with(|n| n.set(0));
    f.round().await.unwrap();
    let sent = TEST_REPLAY_PAGES_SENT.with(std::cell::Cell::get);
    TEST_REPLAY_MAX_PAGES.with(|cap| cap.set(None));
    assert_eq!(sent, 2, "it stopped at the cap: two pages of the four the tail needs");
    assert!(!f.catch_up.replay_answered(f.c.node_id()), "two pages are not the whole tail");
    f.round().await.unwrap();
    f.round().await.unwrap();
    TEST_REPLAY_SERVE_TIME.with(|t| t.set(None));
    assert!(f.catch_up.replay_answered(f.c.node_id()), "the next contacts finish it");
}

/// A holder that has collected its oplog past where the replay asks cannot say what
/// it holds of the member's origin: it answers with the horizon, never "nothing".
#[tokio::test]
async fn a_holder_past_its_horizon_does_not_answer_the_replay() {
    let f = fixture(5, 0);
    let far = kimmy_storage::physical_now_ms() + 365 * 24 * 3600 * 1000;
    f.c.collect_garbage_at(far, kimmy_storage::RetentionPolicy::new(1, 1)).unwrap();
    f.round().await.unwrap();
    assert!(!f.catch_up.replay_answered(f.c.node_id()), "a horizon is not an answer");
}

/// The ack of a page that moved the cursor names where it moved to, and the next
/// page is validated against that.
#[tokio::test]
async fn the_ack_names_the_cursor_the_page_reached() {
    let f = fixture(5, 0);
    let c = f.c.node_id();
    let from = f.catch_up.replay_from(c, f.a.node_id());
    let at = |n: u64| Hlc::new(from.hlc.wall_ms + n, 0);
    let page = vec![own_entry(&f, at(1), "p1"), own_entry(&f, at(2), "p2")];
    let reached = pos(&f, at(2));
    let last = page[1].stamp;
    scripted(&f, |mut stream| async move {
        assert!(ask_versions(&mut stream).await.is_some());
        write_frame(
            &mut stream,
            &Message::ReplayEntries {
                from,
                entries: page,
                exhausted: false,
                horizon: false,
                scanned_to: reached,
            },
        )
        .await
        .unwrap();
        match read_frame(&mut stream).await.unwrap() {
            Message::ReplayAck { next_from, done, stalled } => {
                assert_eq!(
                    next_from, last,
                    "the ack names the last entry applied, its whole stamp"
                );
                assert!(!done && stalled.is_none());
            }
            other => panic!("{other:?}"),
        }
    })
    .await
    .unwrap();
}

/// **Liveness.** The holder's walk reads past a long tail of another origin before it
/// reaches the member's entries, and its row budget cuts the walk short. Each contact
/// still moves the member's cursor to where the walk got (`scanned_to`), so the replay
/// finishes over several contacts instead of repeating the first one for ever.
#[tokio::test]
async fn a_walk_cut_short_by_the_budget_still_finishes_over_contacts() {
    let f = fixture_with_tail(10, 0, 400);
    let c = f.c.node_id();
    TEST_REPLAY_EXAMINE_TIME.with(|t| t.set(Some(Duration::ZERO)));
    let mut contacts = 0;
    let mut advanced_each_time = true;
    while !f.catch_up.replay_answered(c) && contacts < 600 {
        let before = f.catch_up.replay_from(c, f.a.node_id());
        f.round().await.unwrap();
        contacts += 1;
        if !f.catch_up.replay_answered(c) && f.catch_up.replay_from(c, f.a.node_id()) <= before {
            advanced_each_time = false;
        }
    }
    TEST_REPLAY_EXAMINE_TIME.with(|t| t.set(None));
    assert!(f.catch_up.replay_answered(c), "answered within {contacts} contacts");
    assert!(advanced_each_time, "every contact that did not finish moved the cursor");
    assert!(contacts > 1, "the budget really cut the first walk short");
    assert_eq!(f.orders(), 2 + f.lost as u64, "every lost write is back");
}

/// **A page the member cannot apply in time ends the contact, not the member's
/// standing with the peer.** With A's writer held, the apply waits, C's two-second
/// wait for the ack runs out, and the contact ends quietly: no error comes back (so
/// no sync failure is counted and no back-off starts), `ack_timeout` is counted, and
/// the replay finishes on a later contact once the writer is free. A late ack would
/// desynchronise the stream, so the contact is over rather than waited on.
#[test]
fn a_member_that_cannot_apply_in_time_ends_the_contact_without_failing_it() {
    let f = fixture(10, 0);
    let c = f.c.node_id();
    let before = replay_counters().get(true, ReplayResult::AckTimeout);
    let (held, is_held) = std::sync::mpsc::channel();
    let (release, released) = std::sync::mpsc::channel::<()>();
    let member = &f.a;
    let outcome = std::thread::scope(|scope| {
        // UNSUPERVISED: a scripted peer or racing applier in a test, joined below, whose panic fails it
        let watcher = scope.spawn(move || {
            let hold = member.hold_writer(kimmy_storage::WriterHolder::Bulk);
            held.send(()).unwrap();
            let _ = released.recv_timeout(Duration::from_secs(30));
            drop(hold);
        });
        is_held.recv().unwrap();
        let (mut ours, far) = tokio::io::duplex(MAX_FRAME);
        // The member's side runs on a thread of its own: its apply blocks on the
        // writer, and must not hold the dialler's timer with it.
        // UNSUPERVISED: a scripted peer or racing applier in a test, joined below, whose panic fails it
        let server = scope.spawn(|| {
            tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap().block_on(
                serve_peer(
                    &f.a,
                    far,
                    SECRET,
                    BINDING,
                    None,
                    ServeBudgets::serving(),
                    Some(&f.members),
                ),
            )
        });
        let mut stalls = PeerStalls::new();
        let outcome =
            tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap().block_on(
                async {
                    open_handshake(&f.c, &mut ours, SECRET, BINDING).await.unwrap();
                    let outcome =
                        sync_over(&f.c, &mut ours, addr(), f.a.node_id(), None, &mut stalls).await;
                    drop(ours);
                    outcome
                },
            );
        release.send(()).unwrap();
        watcher.join().unwrap();
        let _ = server.join().unwrap();
        outcome
    });
    assert!(outcome.is_ok(), "the contact ended without an error: {outcome:?}");
    assert!(
        replay_counters().get(true, ReplayResult::AckTimeout) > before,
        "the missing ack was counted"
    );
    // The writer is free: a later contact finishes the replay.
    let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
    for _ in 0..4 {
        if f.catch_up.replay_answered(c) {
            break;
        }
        rt.block_on(f.round()).unwrap();
    }
    assert!(f.catch_up.replay_answered(c), "a later contact finished it");
    assert_eq!(f.orders(), 2 + f.lost as u64);
}

/// This member's own stop, met while serving, ends the contact as a stop: neither the
/// peer's failure nor the round's (`ProtocolError::Stopping`), and nothing is sent.
#[tokio::test]
async fn a_stop_during_the_serve_ends_the_contact_as_a_stop() {
    let f = fixture(10, 0);
    f.c.set_stopping();
    let (mut ours, mut theirs) = tokio::io::duplex(MAX_FRAME);
    let from = f.catch_up.replay_from(f.c.node_id(), f.a.node_id());
    let served = serve_replay(
        &f.c,
        &mut ours,
        addr(),
        f.a.node_id(),
        &kimmy_core::VersionVector::new(),
        from,
        f.a.epoch(),
    )
    .await;
    drop(ours);
    assert!(matches!(served, Err(ProtocolError::Stopping(_))), "{served:?}");
    assert_eq!(ServeFailure::of(&served.unwrap_err()), None, "a stop is no failure");
    assert!(read_frame(&mut theirs).await.is_err(), "no page was sent");
}

/// A frame as the wire carries it: the length, then the BSON.
fn framed(doc: &bson::Document) -> Vec<u8> {
    let body = bson::serialize_to_vec(doc).unwrap();
    let mut out = (body.len() as u32).to_be_bytes().to_vec();
    out.extend(body);
    out
}

/// Through the real decoder, an ask that is not a position reads as no ask: it costs
/// the field, never the frame, and a later well-formed ask still reads.
#[tokio::test]
async fn a_malformed_replay_from_decodes_as_absent_through_the_real_decoder() {
    let ask = Stamp::new(Hlc::new(9, 0), NodeId::from_bytes([4; 16]), Epoch::from_u64(3));
    let mut sent = bson::serialize_to_document(&Message::Vectors {
        servable: Default::default(),
        witnessed: Default::default(),
        facts: None,
        facts_gen: None,
        echo: None,
        replay_from: Some(ask),
        newest_epochs: Vec::new(),
    })
    .unwrap();
    let mut short_epoch = bson::serialize_to_document(&ask).unwrap();
    short_epoch.insert(
        "epoch",
        bson::Binary { subtype: bson::spec::BinarySubtype::Generic, bytes: vec![1; 17] },
    );
    for bad in [
        bson::Bson::String("not a position".into()),
        bson::Bson::Int32(7),
        bson::Bson::Document(bson::doc! { "wall_ms": "x" }),
        bson::Bson::Array(vec![]),
        // An HLC alone, the form before a replay position was a stamp.
        bson::serialize_to_bson(&Hlc::new(9, 0)).unwrap(),
        // A stamp whose epoch is not 18 bytes.
        bson::Bson::Document(short_epoch),
    ] {
        sent.get_document_mut("Vectors").unwrap().insert("replay_from", bad.clone());
        let bytes = framed(&sent);
        match read_frame(&mut &bytes[..]).await.unwrap() {
            Message::Vectors { replay_from, .. } => {
                assert_eq!(replay_from, None, "{bad:?} reads as no ask")
            }
            other => panic!("{other:?}"),
        }
    }
    sent.get_document_mut("Vectors")
        .unwrap()
        .insert("replay_from", bson::serialize_to_bson(&ask).unwrap());
    let bytes = framed(&sent);
    assert!(matches!(
        read_frame(&mut &bytes[..]).await.unwrap(),
        Message::Vectors { replay_from: Some(h), .. } if h == ask
    ));
}

/// A build that predates the pages meets `ReplayEntries` as a variant it does not
/// know, and the real decoder says that is `Malformed` (a protocol error that ends the
/// contact), which is what the ask's being sent only to a peer that sent it makes
/// unreachable in practice. Proven here on the decoder, with a name no build knows.
#[tokio::test]
async fn a_frame_a_build_does_not_know_is_malformed_through_the_real_decoder() {
    let unknown = bson::doc! { "ReplayEntriesFromAFutureBuild": { "from": 1 } };
    let bytes = framed(&unknown);
    let err = read_frame(&mut &bytes[..]).await.unwrap_err();
    assert!(matches!(err, ProtocolError::Malformed(_)), "{err:?}");
    assert_eq!(ServeFailure::of(&err), Some(ServeFailure::Malformed));
}

/// A holder that has collected another origin's entries, which the member does not
/// hold, still answers the replay of the member's own: the horizon is judged for the
/// member's origin alone, so the member is not told its own writes are out of reach
/// because of someone else's.
#[tokio::test]
async fn another_origins_collected_entries_do_not_put_the_replay_out_of_reach() {
    let f = fixture_with_tail(10, 0, 50);
    let c = f.c.node_id();
    let backup_at = f.catch_up.replay_from(c, f.a.node_id());
    // A cutoff between the third origin's entries (just after the backup) and the
    // member's lost writes (fifteen milliseconds later).
    let now = backup_at.hlc.wall_ms + 6 + 1_000;
    f.c.collect_garbage_at(now, kimmy_storage::RetentionPolicy::new(1, 1)).unwrap();
    f.round().await.unwrap();
    assert!(f.catch_up.replay_answered(c), "answered, not put beyond the horizon");
    assert_eq!(f.orders(), 2 + f.lost as u64);
}

/// **The sync loop's own books, through a real listener.** C's loop dials A over TLS;
/// A's writer is held, so its apply of the replay page waits and C's two seconds for
/// the ack run out. The contact ends quietly: the tick's report counts no failed
/// round and no peer backing off, and the peer is not in back-off afterwards either:
/// the next tick dials it again at once, finds the writer free, and finishes the replay.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_missing_ack_is_no_failed_round_and_no_back_off_in_the_loop() {
    use crate::discovery::SeedSource;
    use crate::peers::{ReplicationConfig, RoundReport, replicate};

    let Fixture { a, c, catch_up, members, lost, _dirs } = fixture(10, 0);
    let (a, c) = (Arc::new(a), Arc::new(c));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let a_addr = listener.local_addr().unwrap();
    let tls = Arc::new(crate::tls::ClusterTls::new().unwrap());
    // UNSUPERVISED: the member's listener in a test, aborted below; a panic in it fails the round the test makes
    let serving = tokio::spawn(serve_with(
        Arc::clone(&a),
        listener,
        SECRET.to_string(),
        None,
        None,
        None,
        tls,
        Some(members),
    ));

    // The member's writer is held until the first tick has reported.
    let (held, is_held) = std::sync::mpsc::channel();
    let (release, released) = std::sync::mpsc::channel::<()>();
    let holder = Arc::clone(&a);
    // UNSUPERVISED: holds a writer for a test, released and joined below, and its panic fails the test
    let watcher = std::thread::spawn(move || {
        let hold = holder.hold_writer(kimmy_storage::WriterHolder::Bulk);
        held.send(()).unwrap();
        let _ = released.recv_timeout(Duration::from_secs(30));
        drop(hold);
    });
    is_held.recv().unwrap();

    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<RoundReport>();
    let mut config = ReplicationConfig::new(
        vec![SeedSource::Static(vec![a_addr])],
        SECRET.to_string(),
        "127.0.0.1:1".parse().unwrap(),
    );
    config.sync_interval = Duration::from_secs(1);
    config.discovery_interval = Duration::from_secs(600);
    config.members = Some(Members::default());
    config.on_round = Some(Arc::new(move |report| {
        let _ = tx.send(report);
    }));
    let before = replay_counters().get(true, ReplayResult::AckTimeout);
    // UNSUPERVISED: the dialler's loop in a test, aborted below; its reports are what the test reads
    let looping = tokio::spawn(replicate(Arc::clone(&c), config));
    async fn next(rx: &mut tokio::sync::mpsc::UnboundedReceiver<RoundReport>) -> RoundReport {
        tokio::time::timeout(Duration::from_secs(30), rx.recv())
            .await
            .expect("the loop ticks")
            .expect("it is running")
    }

    // The first tick that reached the peer: the ack timed out, and nothing failed.
    let mut report = next(&mut rx).await;
    while report.peers_known == 0 {
        report = next(&mut rx).await;
    }
    assert_eq!(report.failed, 0, "no failed round: {report:?}");
    assert_eq!(report.backing_off, 0, "no peer backing off: {report:?}");
    assert!(
        replay_counters().get(true, ReplayResult::AckTimeout) > before,
        "the missing ack was counted"
    );
    release.send(()).unwrap();
    watcher.join().unwrap();

    // Not in back-off: the next ticks dial it, and the replay finishes.
    for _ in 0..6 {
        if catch_up.replay_answered(c.node_id()) {
            break;
        }
        let report = next(&mut rx).await;
        assert_eq!(report.failed, 0, "{report:?}");
        assert_eq!(report.backing_off, 0, "{report:?}");
    }
    assert!(catch_up.replay_answered(c.node_id()), "a later contact finished it");
    let held_orders = a.get_collection("shop", "orders").unwrap();
    assert_eq!(a.count(&held_orders, kimmy_storage::WalkScope::Request).unwrap(), 2 + lost as u64);
    looping.abort();
    serving.abort();
}

/// What a test's subscriber saw: the level and message of each event.
#[derive(Clone, Default)]
struct Seen(Arc<std::sync::Mutex<Vec<(tracing::Level, String)>>>);

impl tracing::Subscriber for Seen {
    fn enabled(&self, _: &tracing::Metadata<'_>) -> bool {
        true
    }
    fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::Id {
        tracing::Id::from_u64(1)
    }
    fn record(&self, _: &tracing::Id, _: &tracing::span::Record<'_>) {}
    fn record_follows_from(&self, _: &tracing::Id, _: &tracing::Id) {}
    fn event(&self, event: &tracing::Event<'_>) {
        struct Message(String);
        impl tracing::field::Visit for Message {
            fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
                if field.name() == "message" {
                    self.0 = format!("{value:?}");
                }
            }
        }
        let mut message = Message(String::new());
        event.record(&mut message);
        self.0.lock().unwrap().push((*event.metadata().level(), message.0));
    }
    fn enter(&self, _: &tracing::Id) {}
    fn exit(&self, _: &tracing::Id) {}
}

/// A line first said on a thread that records nothing is still recorded here. Run as its own process (nextest, or `--exact`), it
/// fails where the second dispatcher registers nothing: this thread's capture is then the only one, and the other thread's first
/// hit switches the line off for both.
#[test]
fn a_line_first_said_on_another_thread_is_still_recorded() {
    fn say() {
        tracing::info!("said first elsewhere");
    }
    let seen = Seen::default();
    let log = Arc::clone(&seen.0);
    let _not_alone = a_second_dispatcher();
    let _recording = tracing::subscriber::set_default(seen);
    // UNSUPERVISED: a thread of this test, joined on this line, whose panic fails the test
    std::thread::spawn(say).join().unwrap();
    say();
    let lines = log.lock().unwrap();
    let said = lines.iter().filter(|(_, message)| message == "said first elsewhere").count();
    assert_eq!(said, 1, "this thread's line, and only it: {lines:?}");
}

/// A replay of many pages from one peer says once that the peer holds writes the member
/// lost, and once that it is finished: the same for the pages a peer serves on its own
/// contact and the ones the member asks for.
#[tokio::test]
async fn a_replay_of_many_pages_is_reported_once_not_once_per_page() {
    let f = fixture(10, 0);
    let c = f.c.node_id();
    let from = f.catch_up.replay_from(c, f.a.node_id());
    let at = |n: u64| Hlc::new(from.hlc.wall_ms + n, 0);
    let pages: Vec<(Vec<OplogEntry>, bool, Stamp)> = vec![
        ((1..=3).map(|n| own_entry(&f, at(n), &format!("p{n}"))).collect(), false, pos(&f, at(3))),
        ((4..=6).map(|n| own_entry(&f, at(n), &format!("p{n}"))).collect(), false, pos(&f, at(6))),
        ((7..=9).map(|n| own_entry(&f, at(n), &format!("p{n}"))).collect(), true, pos(&f, at(9))),
    ];
    let seen = Seen::default();
    let log = Arc::clone(&seen.0);
    let _not_alone = a_second_dispatcher();
    let _recording = tracing::subscriber::set_default(seen);
    scripted(&f, |mut stream| async move {
        assert!(ask_versions(&mut stream).await.is_some());
        let mut cursor = from;
        for (entries, exhausted, scanned_to) in pages {
            write_frame(
                &mut stream,
                &Message::ReplayEntries {
                    from: cursor,
                    entries,
                    exhausted,
                    horizon: false,
                    scanned_to,
                },
            )
            .await
            .unwrap();
            match read_frame(&mut stream).await.unwrap() {
                Message::ReplayAck { next_from, .. } => cursor = next_from,
                other => panic!("{other:?}"),
            }
        }
    })
    .await
    .unwrap();
    let log = log.lock().unwrap();
    let said = |needle: &str, level: tracing::Level| {
        log.iter().filter(|(l, m)| *l == level && m.contains(needle)).count()
    };
    assert_eq!(
        said("holds writes this member made and no longer holds", tracing::Level::WARN),
        1,
        "three pages, one warning: {log:?}"
    );
    assert_eq!(
        said("replay of this member's own origin is finished", tracing::Level::INFO),
        1,
        "and one line for the end: {log:?}"
    );
    // A later episode (a new arming) says it again.
    f.catch_up.arm_replay(f.a.own_position_at_open(), None).unwrap();
    assert!(f.catch_up.replay_first_loss_from(c), "armed afresh, it is the first again");
}

/// The serving side of the replay matches the asker **by node, across epochs**: the
/// writes a restored member lost sit in its old epoch, while its vector also names
/// the new one it writes under now. The server holds every other node's origins at
/// `Hlc::MAX` and every epoch of the asker's node where `from` leaves it, so the page it
/// serves holds exactly the asker's old-epoch writes and nothing of the third node's.
///
/// What this test pins is the `held` vector: `ours` is read at transport.rs:2485 and
/// every origin of another node is put at `Hlc::MAX` in `held` at transport.rs:2495, so
/// with the node match broken there the old-epoch writes are not served.
///
/// It does not reach the final `entry.stamp.node == their_node` filter on the served
/// entries (transport.rs:2542), and that filter is **not** redundant. `ours` and the
/// walk are separate reads: the version vector is read in its own read transaction
/// (`Engine::read_versions`, kimmy-storage engine.rs:2903, which begins and ends within
/// that call) and the walk of `serve_entries_to_peer` (transport.rs:2526) opens another
/// (kimmy-storage sync.rs:998, in `entries_for_peer_counting`). An entry of an origin
/// that another contact applies to the server between the two is in the walk's snapshot
/// and not in `held`, so only the filter keeps it off the page. A single-task test
/// cannot interleave an apply between those two calls, so none reaches it.
#[tokio::test]
async fn the_replay_a_peer_serves_holds_every_epoch_of_the_askers_node_and_no_other() {
    let f = fixture_with_tail(5, 0, 3);
    let theirs = f.a.version_vector().unwrap();
    let new_origin = f.a.origin();
    let epochs_of_a = theirs.iter().filter(|(o, _)| o.node == f.a.node_id()).count();
    assert!(
        epochs_of_a >= 2 && theirs.get(new_origin) > Hlc::ZERO,
        "premise: the asker's vector names its old epoch and the one it writes under now"
    );
    let from = f.a.own_position_at_open();
    let held_by_server = f.c.version_vector().unwrap();
    assert!(
        held_by_server.iter().any(|(o, _)| o.node != f.a.node_id()),
        "premise: the server holds a third node's origin"
    );
    assert_eq!(
        held_by_server.get(new_origin),
        Hlc::ZERO,
        "premise: the server lacks the new epoch"
    );

    let (mut server_end, mut client_end) = tokio::io::duplex(MAX_FRAME);
    let asked = crate::catchup::replay_after(from, f.a.node_id());
    let serving =
        serve_replay(&f.c, &mut server_end, addr(), f.a.node_id(), &theirs, asked, f.a.epoch());
    let asking = async {
        let Message::ReplayEntries { entries, exhausted, horizon, scanned_to, .. } =
            read_frame(&mut client_end).await.unwrap()
        else {
            panic!("a page of the replay")
        };
        write_frame(
            &mut client_end,
            &Message::ReplayAck { next_from: scanned_to, done: exhausted, stalled: None },
        )
        .await
        .unwrap();
        (entries, exhausted, horizon)
    };
    let (served, (entries, exhausted, horizon)) = tokio::join!(serving, asking);
    served.unwrap();
    assert!(!horizon && exhausted, "the whole answer in one page");
    assert_eq!(entries.len(), 5, "the five writes the backup lacks: {entries:?}");
    assert!(
        entries.iter().all(|e| e.stamp.node == f.a.node_id() && e.stamp.hlc > from),
        "only the asker's node, above where it asked"
    );
    assert!(
        entries.iter().all(|e| e.stamp.origin() != new_origin),
        "and they are the old epoch's writes, not the new one's"
    );
}

/// A replay page carries no entry of an epoch above the asker's (finding 7). A newer host of the
/// asker's node has written under a newer epoch, and this member holds those entries: they are not
/// the asker's lost writes, and an older host handed them would hold writes of the host that
/// superseded it. The asker's epoch is the handshake's, not a table row that may be stale.
#[tokio::test]
async fn a_replay_page_carries_no_entry_of_an_epoch_above_the_askers() {
    let f = fixture(5, 0);
    let theirs = f.a.version_vector().unwrap();
    let from = f.a.own_position_at_open();
    let newer = Epoch::new(Hlc::new(kimmy_storage::physical_now_ms() + 1_000, 0), [5; 8]);
    assert!(newer > f.a.epoch(), "premise: an epoch above the asker's");
    let orders = f.c.get_collection("shop", "orders").unwrap();
    let above = OplogEntry {
        stamp: Stamp::new(
            Hlc::new(kimmy_storage::physical_now_ms() + 500, 0),
            f.a.node_id(),
            newer,
        ),
        kind: OpKind::Insert,
        collection: orders.id,
        doc_id: Some(kimmy_core::DocId::String("by-the-newer-host".into())),
        body: Some(bson::serialize_to_vec(&bson::doc! { "_id": "by-the-newer-host" }).unwrap()),
        meta: None,
    };
    f.c.apply_batch(std::slice::from_ref(&above)).unwrap();
    assert!(
        f.c.version_vector()
            .unwrap()
            .iter()
            .any(|(o, _)| o.node == f.a.node_id() && o.epoch == newer),
        "premise: this member holds an entry of the asker's node at the newer epoch"
    );

    let (mut server_end, mut client_end) = tokio::io::duplex(MAX_FRAME);
    let asked = crate::catchup::replay_after(from, f.a.node_id());
    let serving =
        serve_replay(&f.c, &mut server_end, addr(), f.a.node_id(), &theirs, asked, f.a.epoch());
    let asking = async {
        let Message::ReplayEntries { entries, exhausted, scanned_to, .. } =
            read_frame(&mut client_end).await.unwrap()
        else {
            panic!("a page of the replay")
        };
        write_frame(
            &mut client_end,
            &Message::ReplayAck { next_from: scanned_to, done: exhausted, stalled: None },
        )
        .await
        .unwrap();
        entries
    };
    let (served, entries) = tokio::join!(serving, asking);
    served.unwrap();
    assert_eq!(entries.len(), 5, "the five lost writes, and not the newer host's: {entries:?}");
    assert!(
        entries.iter().all(|e| e.stamp.epoch <= f.a.epoch()),
        "no entry of an epoch above the asker's"
    );
}

/// The round hands the replay the epoch the peer proved at the handshake: the dial paths that make
/// a contact for a round note it on the stalls the round reads (a round with none serves
/// unfiltered, which only a test's round without a handshake has).
#[test]
fn the_dial_paths_hand_the_handshakes_epoch_to_the_round() {
    let source = include_str!("../transport.rs");
    for name in ["sync_once_with", "sync_once_dialled_within"] {
        let start = source.find(&format!("async fn {name}(")).expect("the function");
        let rest = &source[start..];
        let body = &rest[..rest.find("\n}\n").unwrap_or(rest.len())];
        assert!(
            body.contains("note_peer_epoch("),
            "`{name}` makes the contact for a round and never notes the peer's epoch"
        );
    }
}

/// Two lost writes of A's node at one HLC under two of its earlier epochs, put on C after `before`
/// lost writes of `big` bytes each: the shape a restored member's clock behind its lost writes
/// gives (Q7 Step 1 review, F3). Returns the fixture and the two ids.
fn tied_fixture(before: i64, big: usize, tied_big: usize) -> (Fixture, [String; 2]) {
    let f = fixture(before, big);
    let orders = f.c.get_collection("shop", "orders").unwrap();
    let node = f.a.node_id();
    let old =
        f.a.version_vector()
            .unwrap()
            .iter()
            .map(|(origin, _)| origin)
            .find(|origin| origin.node == node && *origin != f.a.origin())
            .expect("premise: A's vector names the epoch the backup was written under");
    let other = Epoch::new(Hlc::new(1, 0), [9; 8]);
    assert_ne!(other, old.epoch);
    // Above every lost write C holds and below anything A writes later.
    let tie = Hlc::new(kimmy_storage::physical_now_ms() + 1_000, 0);
    let pad = "y".repeat(tied_big);
    let ids = [format!("tied-{}", 0), format!("tied-{}", 1)];
    let entries: Vec<OplogEntry> = [other, old.epoch]
        .into_iter()
        .zip(&ids)
        .map(|(epoch, id)| OplogEntry {
            stamp: Stamp::new(tie, node, epoch),
            kind: OpKind::Insert,
            collection: orders.id,
            doc_id: Some(kimmy_core::DocId::String(id.clone())),
            body: Some(bson::serialize_to_vec(&bson::doc! { "_id": id, "pad": &pad }).unwrap()),
            meta: None,
        })
        .collect();
    for entry in &entries {
        f.c.apply_batch(std::slice::from_ref(entry)).unwrap();
    }
    assert_eq!(f.c.read_oplog_from(tie, 10, kimmy_storage::WalkScope::Request).unwrap().len(), 2);
    (f, ids)
}

impl Fixture {
    fn holds(&self, id: &str) -> bool {
        let held = self.a.get_collection("shop", "orders").unwrap();
        self.a.get(&held, &kimmy_core::DocId::String(id.into())).unwrap().is_some()
    }
}

/// Two epochs of A's node at one HLC in one page of the replay C serves: the page is in
/// stamp order, not refused as out of order, and both writes come back.
#[tokio::test]
async fn a_page_with_two_epochs_of_the_members_node_at_one_hlc_is_applied_whole() {
    let (f, ids) = tied_fixture(5, 0, 0);
    let c = f.c.node_id();
    let mut contacts = 0;
    let mut errors = Vec::new();
    while !f.catch_up.replay_answered(c) && contacts < 5 {
        if let Err(e) = f.round().await {
            errors.push(e.to_string());
        }
        contacts += 1;
    }
    assert!(f.catch_up.replay_answered(c), "answered within {contacts} contacts: {errors:?}");
    assert!(ids.iter().all(|id| f.holds(id)), "both tied writes are back: {errors:?}");
    assert_eq!(f.orders(), 2 + 5 + 2);
}

/// The same tie with a page boundary between the two, on the replay C serves on its own
/// contact: entries of 14 MiB, four to a frame, three before the tie, so the holder's first
/// page holds the three and the first of the tie. The second is after the cursor the first left,
/// and is served.
#[tokio::test]
async fn a_page_boundary_between_two_epochs_at_one_hlc_drops_neither_inbound() {
    const BIG: usize = 14 * 1024 * 1024;
    let (f, ids) = tied_fixture(3, BIG, BIG);
    let c = f.c.node_id();
    TEST_REPLAY_SERVE_TIME.with(|t| t.set(Some(Duration::from_secs(3600))));
    let mut contacts = 0;
    let mut errors = Vec::new();
    while !f.catch_up.replay_answered(c) && contacts < 10 {
        if let Err(e) = f.round().await {
            errors.push(e.to_string());
        }
        contacts += 1;
    }
    TEST_REPLAY_SERVE_TIME.with(|t| t.set(None));
    assert!(f.catch_up.replay_answered(c), "answered within {contacts} contacts: {errors:?}");
    let held: Vec<bool> = ids.iter().map(|id| f.holds(id)).collect();
    assert_eq!(
        held,
        [true, true],
        "both tied writes are back after {contacts} contacts: {errors:?}"
    );
}

/// The same tie on the replay A asks for itself (`replay_own_origin`), with a page boundary
/// between the two: entries of 14 MiB, four to a frame, three before the tie. The page holds
/// the three and the first of the tie, and the next ask must still be served the second.
#[tokio::test]
async fn a_page_boundary_between_two_epochs_at_one_hlc_drops_neither_outbound() {
    const BIG: usize = 14 * 1024 * 1024;
    let (f, ids) = tied_fixture(3, BIG, BIG);
    let c = f.c.node_id();
    let theirs = f.c.version_vector().unwrap();
    let mut contacts = 0;
    while !f.catch_up.replay_answered(c) && contacts < 10 {
        let (mut ours, served) = tokio::io::duplex(MAX_FRAME);
        let serving =
            serve_peer(&f.c, served, SECRET, BINDING, None, ServeBudgets::serving(), None);
        let asking = async {
            open_handshake(&f.a, &mut ours, SECRET, BINDING).await.unwrap();
            let done = replay_own_origin(
                &f.a,
                &mut ours,
                addr(),
                c,
                &theirs,
                &f.catch_up,
                Instant::now() + Duration::from_secs(3600),
                &RoundClock::default(),
            )
            .await;
            drop(ours);
            done
        };
        let (_, done) = tokio::join!(serving, asking);
        done.unwrap();
        contacts += 1;
    }
    assert!(f.catch_up.replay_answered(c), "answered within {contacts} contacts");
    let held: Vec<bool> = ids.iter().map(|id| f.holds(id)).collect();
    assert_eq!(held, [true, true], "both tied writes are back after {contacts} contacts");
}

/// A page may hold nothing of A's: C has taken in more of a third member's writes than the vector it told names, and they
/// fill the page. Its last row ties with a lost write of A's that sorts after it, so the walk has not reached that write. The
/// next ask is served it.
#[tokio::test]
async fn a_page_full_of_anothers_writes_does_not_pass_over_a_tied_one() {
    let f = fixture(0, 0);
    let (c, theirs) = (f.c.node_id(), f.c.version_vector().unwrap());
    let (origin, last) = theirs.iter().max_by_key(|(_, at)| *at).unwrap();
    let third = NodeId::from_bytes([0; 16]);
    assert!(third < f.a.node_id(), "premise: sorts first at a tie");
    let at = |k: usize| Hlc::new(last.wall_ms + 1, k as u16);
    let mut landed: Vec<_> = (0..MAX_BATCH)
        .map(|k| {
            let mut entry = own_entry(&f, at(k), &format!("third{k}"));
            entry.stamp = Stamp::new(at(k), third, Epoch::ZERO);
            entry
        })
        .collect();
    let mut lost = own_entry(&f, at(MAX_BATCH - 1), "lost");
    lost.stamp.epoch = origin.epoch;
    landed.push(lost);
    f.c.apply_batch(&landed).unwrap();

    let (mut ours, far) = tokio::io::duplex(MAX_FRAME);
    let serving = serve_peer(&f.c, far, SECRET, BINDING, None, ServeBudgets::serving(), None);
    let asking = async {
        open_handshake(&f.a, &mut ours, SECRET, BINDING).await.unwrap();
        let deadline = Instant::now() + Duration::from_secs(3600);
        let clock = RoundClock::default();
        let asked =
            replay_own_origin(&f.a, &mut ours, addr(), c, &theirs, &f.catch_up, deadline, &clock);
        let done = asked.await;
        drop(ours);
        done
    };
    let (_, done) = tokio::join!(serving, asking);
    done.unwrap();
    assert!(f.catch_up.replay_answered(c), "premise: answered");
    assert!(f.holds("lost"), "and with the tied write");
}

/// A replay cursor leaves each epoch of its node where a window that ends `Through` it leaves it
/// (`coverage_up_to`): an epoch at or before the cursor's read through its HLC, one after it
/// through the HLC before, so the walk the `held` drives serves an entry of a later epoch at
/// the cursor's HLC. The floor as a cursor holds every epoch at the floor.
#[test]
fn the_held_a_replay_cursor_names_is_the_coverage_of_a_window_through_it() {
    let me = NodeId::from_bytes([5; 16]);
    let epochs = [Epoch::from_u64(1), Epoch::from_u64(2), Epoch::from_u64(3)];
    let tie = Hlc::new(1_000, 4);
    let mut theirs = kimmy_core::VersionVector::new();
    for epoch in epochs {
        theirs.insert(kimmy_core::Origin::new(me, epoch), Hlc::new(2_000, 0));
    }
    for cursor in [
        Stamp::new(tie, me, epochs[0]),
        Stamp::new(tie, me, epochs[1]),
        Stamp::new(tie, me, epochs[2]),
        crate::catchup::replay_after(tie, me),
    ] {
        let window = kimmy_storage::sync::coverage_up_to(
            &theirs,
            kimmy_storage::sync::WindowEnd::Through(cursor),
        );
        for epoch in epochs {
            let origin = kimmy_core::Origin::new(me, epoch);
            assert_eq!(
                replay_held_at(origin, cursor),
                window.get(origin),
                "{epoch:?} under the cursor {cursor:?}"
            );
            assert_eq!(
                Stamp::new(tie, me, epoch) > cursor,
                replay_held_at(origin, cursor) < tie,
                "an entry at the cursor's HLC is served exactly when it is after the cursor"
            );
        }
        assert!(holds_after(&theirs, cursor), "every epoch holds more above the tie");
    }
    let mut at_tie = kimmy_core::VersionVector::new();
    at_tie.insert(kimmy_core::Origin::new(me, epochs[2]), tie);
    assert!(holds_after(&at_tie, Stamp::new(tie, me, epochs[1])), "a later epoch at the tie");
    assert!(!holds_after(&at_tie, Stamp::new(tie, me, epochs[2])), "read through it");
    assert!(!holds_after(&at_tie, crate::catchup::replay_after(tie, me)));
}

/// **Decode is the trust boundary.** Every replay position on the wire is a whole stamp: a
/// page or an ack whose position is not one (an HLC alone, an epoch of the wrong length) is
/// refused by the real decoder as malformed, with nothing applied; it cannot reach the cursor.
#[tokio::test]
async fn a_replay_position_that_is_not_a_stamp_is_refused_by_the_decoder() {
    let node = NodeId::from_bytes([4; 16]);
    let at = Stamp::new(Hlc::new(9, 0), node, Epoch::from_u64(3));
    let frames = [
        (
            "ReplayEntries",
            "from",
            Message::ReplayEntries {
                from: at,
                entries: Vec::new(),
                exhausted: false,
                horizon: false,
                scanned_to: at,
            },
        ),
        (
            "ReplayEntries",
            "scanned_to",
            Message::ReplayEntries {
                from: at,
                entries: Vec::new(),
                exhausted: false,
                horizon: false,
                scanned_to: at,
            },
        ),
        (
            "ReplayAck",
            "next_from",
            Message::ReplayAck { next_from: at, done: false, stalled: None },
        ),
    ];
    for (variant, field, frame) in frames {
        let good = bson::serialize_to_document(&frame).unwrap();
        assert!(read_frame(&mut &framed(&good)[..]).await.is_ok(), "premise: {variant} reads");
        let mut short_epoch = bson::serialize_to_document(&at).unwrap();
        short_epoch.insert(
            "epoch",
            bson::Binary { subtype: bson::spec::BinarySubtype::Generic, bytes: vec![1; 17] },
        );
        for bad in [
            bson::serialize_to_bson(&Hlc::new(9, 0)).unwrap(),
            bson::Bson::Document(short_epoch),
            bson::Bson::String("not a position".into()),
        ] {
            let mut sent = good.clone();
            sent.get_document_mut(variant).unwrap().insert(field, bad.clone());
            let read = read_frame(&mut &framed(&sent)[..]).await;
            assert!(
                matches!(read, Err(ProtocolError::Malformed(_))),
                "{variant}.{field} = {bad:?}: {read:?}"
            );
        }
    }
}

/// A replay position that decodes and names another member is refused where it is used: an
/// ack of a page that names a position of another node than the one being served ends the
/// serve as malformed, and so does an ask on `Vectors` for a replay of another node's origin.
#[tokio::test]
async fn a_replay_position_of_another_member_is_refused() {
    let f = fixture(30, 0);
    let from = crate::catchup::replay_after(Hlc::new(1, 0), f.a.node_id());
    let (mut ours, mut theirs) = tokio::io::duplex(MAX_FRAME);
    // UNSUPERVISED: a scripted peer or racing applier in a test, joined below, whose panic fails it
    let scripted = tokio::spawn(async move {
        if let Ok(Message::ReplayEntries { scanned_to, .. }) = read_frame(&mut theirs).await {
            let elsewhere = Stamp { node: NodeId::from_bytes([8; 16]), ..scanned_to };
            write_frame(
                &mut theirs,
                &Message::ReplayAck { next_from: elsewhere, done: false, stalled: None },
            )
            .await
            .unwrap();
        }
    });
    let served = serve_replay(
        &f.c,
        &mut ours,
        addr(),
        f.a.node_id(),
        &kimmy_core::VersionVector::default(),
        from,
        f.a.epoch(),
    )
    .await;
    drop(ours);
    scripted.await.unwrap();
    assert!(
        matches!(&served, Err(ProtocolError::Malformed(why)) if why.contains("not the peer's own")),
        "{served:?}"
    );

    // The ask: A's `Vectors` asks C for a replay from a position of a third node.
    let (ours, mut theirs) = tokio::io::duplex(MAX_FRAME);
    let third = Stamp::new(Hlc::new(1, 0), NodeId::from_bytes([8; 16]), Epoch::ZERO);
    // UNSUPERVISED: a scripted peer or racing applier in a test, joined below, whose panic fails it
    let answering = tokio::spawn(async move {
        while let Ok(frame) = read_frame(&mut theirs).await {
            if let Message::AskVersions { .. } = frame {
                let vectors = Message::Vectors {
                    servable: Default::default(),
                    witnessed: Default::default(),
                    facts: None,
                    facts_gen: None,
                    echo: None,
                    replay_from: Some(third),
                    newest_epochs: Vec::new(),
                };
                write_frame(&mut theirs, &vectors).await.unwrap();
            }
        }
    });
    let mut stalls = PeerStalls::new();
    let outcome = sync_over(&f.c, ours, addr(), f.a.node_id(), None, &mut stalls).await;
    answering.await.unwrap();
    assert!(
        matches!(&outcome, Err(ProtocolError::Malformed(why)) if why.contains("not the peer's own")),
        "{outcome:?}"
    );
}

/// The holder's walk is cut by its budget at a row of another node at the HLC of A's two tied
/// entries, which sorts just before them: the page is empty, and the walk examined nothing of
/// A's at that HLC. The position the page leaves must be where that row leaves A's node, the HLC
/// before, so both tied entries are still served; read as "past that HLC in every epoch" it
/// would pass over them.
#[tokio::test]
async fn a_budget_cut_just_before_two_epochs_at_one_hlc_drops_neither() {
    // No lost write before the tie, so the page the budget cuts holds no entry.
    let (f, ids) = tied_fixture(0, 0, 0);
    let c = f.c.node_id();
    let orders = f.c.get_collection("shop", "orders").unwrap();
    let tie =
        f.c.read_oplog_from(Hlc::ZERO, usize::MAX, kimmy_storage::WalkScope::Request).unwrap();
    let tie = tie.iter().find(|e| e.doc_id == Some(kimmy_core::DocId::String(ids[0].clone())));
    let tie = tie.expect("the first tied entry").stamp.hlc;
    let lowest = NodeId::from_bytes([0; 16]);
    assert!(lowest < f.a.node_id(), "premise: the other node's row sorts before A's at the tie");
    f.c.apply_batch(&[OplogEntry {
        stamp: Stamp::new(tie, lowest, Epoch::ZERO),
        kind: OpKind::Insert,
        collection: orders.id,
        doc_id: Some(kimmy_core::DocId::String("lowest".into())),
        body: Some(bson::serialize_to_vec(&bson::doc! { "_id": "lowest" }).unwrap()),
        meta: None,
    }])
    .unwrap();
    // The walk starts at the replay's floor, and the budget is the rows up to and including
    // the other node's row at the tie, so the cut lands on it.
    let floor = f.catch_up.replay_from(c, f.a.node_id()).hlc;
    let rows = f.c.read_oplog_from(floor, usize::MAX, kimmy_storage::WalkScope::Request).unwrap();
    let cut = rows.iter().position(|e| e.stamp.node == lowest).expect("the other node's row");
    assert_eq!(rows[cut + 1].stamp.hlc, tie, "premise: A's tied entries follow it: {rows:?}");
    assert!(
        rows[..cut].iter().all(|e| e.stamp.hlc == floor),
        "premise: nothing the walk would serve comes before the cut: {rows:?}"
    );
    TEST_REPLAY_EXAMINE_ROWS.with(|r| r.set(Some(cut as u64 + 1)));
    TEST_REPLAY_SERVE_TIME.with(|t| t.set(Some(Duration::from_secs(3600))));
    let mut contacts = 0;
    let mut errors = Vec::new();
    while !f.catch_up.replay_answered(c) && contacts < 5 {
        if let Err(e) = f.round().await {
            errors.push(e.to_string());
        }
        contacts += 1;
    }
    TEST_REPLAY_EXAMINE_ROWS.with(|r| r.set(None));
    TEST_REPLAY_SERVE_TIME.with(|t| t.set(None));
    assert!(f.catch_up.replay_answered(c), "answered within {contacts} contacts: {errors:?}");
    let held: Vec<bool> = ids.iter().map(|id| f.holds(id)).collect();
    assert_eq!(
        held,
        [true, true],
        "both tied writes are back after {contacts} contacts: {errors:?}"
    );
}

/// Where a walk that examined through `p` leaves the node it serves: every entry of that node
/// at or below `p` in stamp order is before the position, and every one after `p` is after it.
#[test]
fn the_position_a_cut_walk_leaves_is_exact_in_stamp_order() {
    let node = NodeId::from_bytes([5; 16]);
    let at = Hlc::new(1_000, 3);
    let rows = [
        Stamp::new(at, NodeId::from_bytes([1; 16]), Epoch::ZERO),
        Stamp::new(at, node, Epoch::from_u64(1)),
        Stamp::new(at, node, Epoch::from_u64(2)),
        Stamp::new(at, NodeId::from_bytes([9; 16]), Epoch::MAX),
    ];
    let mine = [
        Stamp::new(at.predecessor(), node, Epoch::MAX),
        Stamp::new(at, node, Epoch::ZERO),
        Stamp::new(at, node, Epoch::from_u64(1)),
        Stamp::new(at, node, Epoch::from_u64(2)),
        Stamp::new(at, node, Epoch::MAX),
        Stamp::new(at.successor(), node, Epoch::ZERO),
    ];
    for p in rows {
        let position = replay_position_through(p, node);
        assert_eq!(position.node, node, "a position of the served node");
        for entry in mine {
            assert_eq!(entry > position, entry > p, "{entry:?} against the cut at {p:?}");
        }
    }
}

/// A `Vectors` answer whose `replay_from` is not a replay position is read as no ask: the
/// dialler's round goes on (failing it would fail every round with that peer, and the pull with
/// it), and the dialler says so once for that peer, not once a round. A later answer with a
/// well-formed ask is served as before.
#[tokio::test]
async fn a_malformed_replay_from_is_no_ask_said_once_per_peer_and_the_round_goes_on() {
    use tokio::io::AsyncWriteExt;
    let dir = tempfile::tempdir().unwrap();
    let engine = Engine::open(&dir.path().join("kimmy.redb")).unwrap();
    let their = NodeId::generate();
    let seen = Seen::default();
    let log = Arc::clone(&seen.0);
    let _not_alone = a_second_dispatcher();
    let _recording = tracing::subscriber::set_default(seen);

    let vectors = |replay_from: bson::Bson| {
        let mut doc = bson::serialize_to_document(&Message::Vectors {
            servable: Default::default(),
            witnessed: Default::default(),
            facts: None,
            facts_gen: None,
            echo: None,
            replay_from: None,
            newest_epochs: Vec::new(),
        })
        .unwrap();
        doc.get_document_mut("Vectors").unwrap().insert("replay_from", replay_from);
        doc
    };
    // A peer that answers the round with `answer` for its vectors and serves nothing; returns
    // how many replay pages it was sent.
    async fn peer(mut stream: tokio::io::DuplexStream, answer: bson::Document) -> usize {
        let mut pages = 0;
        while let Ok(frame) = read_frame(&mut stream).await {
            match frame {
                Message::AskVersions { .. } => stream.write_all(&framed(&answer)).await.unwrap(),
                Message::ReplayEntries { scanned_to, .. } => {
                    pages += 1;
                    let ack =
                        Message::ReplayAck { next_from: scanned_to, done: true, stalled: None };
                    write_frame(&mut stream, &ack).await.unwrap();
                }
                Message::AskDivergence { .. } => {
                    let none = Message::Divergence {
                        collections: Vec::new(),
                        probe_count: None,
                        incarnations: Vec::new(),
                        digests: None,
                        digest_busy: false,
                        definitions: None,
                        register: None,
                    };
                    write_frame(&mut stream, &none).await.unwrap();
                }
                other => panic!("an empty peer is asked nothing else: {other:?}"),
            }
        }
        pages
    }
    let round = |answer: bson::Document| {
        let engine = &engine;
        async move {
            let (ours, theirs) = tokio::io::duplex(MAX_FRAME);
            // UNSUPERVISED: a scripted peer or racing applier in a test, joined below, whose panic fails it
            let answering = tokio::spawn(peer(theirs, answer));
            let mut stalls = PeerStalls::new();
            let outcome = sync_over(engine, ours, addr(), their, None, &mut stalls).await;
            (outcome, answering.await.unwrap())
        }
    };

    let bad = bson::Bson::String("not a position".into());
    for n in 0..2 {
        let (outcome, pages) = round(vectors(bad.clone())).await;
        assert!(outcome.is_ok(), "round {n} goes on: {outcome:?}");
        assert_eq!(pages, 0, "round {n}: no ask, so no replay is served");
    }
    let said = log
        .lock()
        .unwrap()
        .iter()
        .filter(|(level, m)| *level == tracing::Level::WARN && m.contains("not a replay position"))
        .count();
    assert_eq!(said, 1, "said once for the peer across two rounds: {:?}", log.lock().unwrap());

    let good =
        bson::serialize_to_bson(&crate::catchup::replay_after(Hlc::new(1, 0), their)).unwrap();
    let (outcome, pages) = round(vectors(good)).await;
    assert!(outcome.is_ok(), "{outcome:?}");
    assert_eq!(pages, 1, "a well-formed ask is served as before");
}

// -- A replay that stands behind a parked event (ADR-148, amended) --------------------------------

const STAGE: &str = "orders.__stg.a1";

/// `entries` to `to` as one window that carries them, from a sender whose vector is theirs.
fn take_in_position(to: &Engine, entries: &[OplogEntry]) {
    let mut theirs = kimmy_core::VersionVector::default();
    for entry in entries {
        theirs.observe(entry.stamp);
    }
    let mine = to.witnessed_vector().unwrap();
    let mut outcome = SyncOutcome::default();
    to.apply_peer_window_into(
        &theirs,
        Some(&mine),
        entries,
        kimmy_storage::PeerWindow {
            scanned_to: entries.last().unwrap().stamp.hlc,
            exhausted: true,
            passed_through: None,
            asked_partial: false,
        },
        &mut outcome,
    )
    .unwrap();
    assert!(!outcome.stopped(), "premise: the window is taken whole: {outcome:?}");
}

fn whole_oplog(of: &Engine) -> Vec<OplogEntry> {
    of.entries_for_peer(Hlc::ZERO, MAX_BATCH, kimmy_storage::WalkScope::Background).unwrap().entries
}

/// A restored member A and a holder C, where what A lost is a swap: a stage's creation, the binding of `orders` to it (built by
/// hand: no product code writes one yet), and a document of another collection. C holds all of it in effect.
struct Swap {
    f: Fixture,
    /// The page A's replay asks C for: the three lost entries.
    page: Vec<OplogEntry>,
}

impl Swap {
    fn new() -> Self {
        let writer_dir = tempfile::tempdir().unwrap();
        let writer = Engine::open(&writer_dir.path().join("kimmy.redb")).unwrap();
        writer.create_collection("shop", "orders").unwrap();
        let items = writer.create_collection("shop", "items").unwrap();
        let mut backup = Vec::new();
        writer.backup_to(&mut backup, kimmy_storage::WalkScope::Request).unwrap();
        std::thread::sleep(Duration::from_millis(15));
        let deadline = Hlc::new(kimmy_storage::physical_now_ms() + 60_000, 0);
        writer.create_stage("shop", STAGE, kimmy_core::MergePolicy::Document, deadline).unwrap();
        let stage_id = kimmy_core::CollectionId::derive("shop", STAGE);
        let creation = whole_oplog(&writer)
            .into_iter()
            .find(|e| e.kind == OpKind::CreateCollection && e.collection == stage_id)
            .expect("premise: the stage's creation is an entry");
        let bind = OplogEntry {
            stamp: Stamp::new(
                Hlc::new(creation.stamp.hlc.wall_ms + 1, 0),
                writer.node_id(),
                writer.epoch(),
            ),
            kind: OpKind::BindCollection,
            collection: kimmy_core::CollectionId::derive("shop", "orders"),
            doc_id: None,
            body: Some(
                bson::serialize_to_vec(&kimmy_core::CollectionBind {
                    db: "shop".into(),
                    name: "orders".into(),
                    physical: STAGE.into(),
                })
                .unwrap(),
            ),
            meta: None,
        };
        take_in_position(&writer, std::slice::from_ref(&bind));
        writer.advance_clock_past(&bind.stamp);
        writer.insert(&items, bson::doc! { "_id": "after" }).unwrap();

        let c_dir = tempfile::tempdir().unwrap();
        let c = Engine::open(&c_dir.path().join("kimmy.redb")).unwrap();
        take_in_position(&c, &whole_oplog(&writer));
        assert_eq!(c.resolve("shop", "orders").unwrap().physical, STAGE, "premise: C is bound");

        let a_dir = tempfile::tempdir().unwrap();
        let path = a_dir.path().join("kimmy.redb");
        kimmy_storage::backup::restore(&path, &mut backup.as_slice()).unwrap();
        let a = Engine::open(&path).unwrap();
        a.create_collection("shop", "startup").unwrap();
        let marker_dir = tempfile::tempdir().unwrap();
        let catch_up = CatchUp::open(marker_dir.path(), Duration::from_secs(120));
        catch_up.arm_replay(a.own_position_at_open(), None).unwrap();
        let members = Members::default();
        members.set_catch_up(Arc::clone(&catch_up));
        let f = Fixture {
            a,
            c,
            catch_up,
            members,
            lost: 0,
            _dirs: vec![writer_dir, c_dir, a_dir, marker_dir],
        };
        let from = f.catch_up.replay_from(f.c.node_id(), f.a.node_id());
        let page: Vec<OplogEntry> = whole_oplog(&f.c)
            .into_iter()
            .filter(|e| e.stamp.node == f.a.node_id() && e.stamp > from)
            .collect();
        assert_eq!(
            page.iter().map(|e| e.kind).collect::<Vec<_>>(),
            vec![OpKind::CreateCollection, OpKind::BindCollection, OpKind::Insert],
            "premise: the three lost entries"
        );
        Self { f, page }
    }

    fn cursor(&self) -> Stamp {
        self.f.catch_up.replay_from(self.f.c.node_id(), self.f.a.node_id())
    }

    fn write_is_held(&self) -> bool {
        self.f.a.has_oplog_entry(&self.page[2].stamp).unwrap()
    }

    /// A stands behind the binding: it is parked (a write to the name is refused for it), the write after it is not taken, and
    /// neither of A's vectors reaches the binding.
    fn assert_behind_the_binding(&self, what: &str) {
        let bind = self.page[1].stamp;
        let answer = self.f.a.resolve_for_write("shop", "orders");
        assert!(
            matches!(
                &answer,
                Err(kimmy_storage::StorageError::NameSuperseded { parked: true, .. })
            ),
            "{what}: parked: {answer:?}"
        );
        assert!(!self.write_is_held(), "{what}: the write is left");
        for (which, vector) in [
            ("served", self.f.a.version_vector().unwrap()),
            ("witnessed", self.f.a.witnessed_vector().unwrap()),
        ] {
            assert!(
                vector.get(bind.origin()) < bind.hlc,
                "{what}: the {which} vector is below the binding: {:?}",
                vector.get(bind.origin())
            );
        }
    }

    /// The replay stands where it was: not advanced, not answered, and A still marked restored.
    fn assert_replay_owed(&self, cursor: Stamp, what: &str) {
        assert_eq!(self.cursor(), cursor, "{what}: the cursor has not moved");
        assert!(!self.f.catch_up.replay_answered(self.f.c.node_id()), "{what}: not answered");
        assert_eq!(self.f.catch_up.reason(), Some(crate::CatchUpReason::Restored), "{what}");
    }

    /// A dials C for a round: with `replaying`, one that asks C for A's replay before its ordinary pull (the outbound route), and
    /// without it the ordinary pull alone.
    async fn a_dials_c(&self, replaying: bool) {
        let (mut ours, far) = tokio::io::duplex(MAX_FRAME);
        let serving = serve_peer(
            &self.f.c,
            far,
            SECRET,
            BINDING,
            None,
            ServeBudgets::serving(),
            None::<&Members>,
        );
        let asking = async {
            open_handshake(&self.f.a, &mut ours, SECRET, BINDING).await.unwrap();
            let mut stalls = PeerStalls::new();
            if replaying {
                stalls.set_catch_up(Some(Arc::clone(&self.f.catch_up)));
            }
            let outcome =
                sync_over(&self.f.a, &mut ours, addr(), self.f.c.node_id(), None, &mut stalls)
                    .await;
            drop(ours);
            outcome
        };
        let (_, outcome) = tokio::join!(serving, asking);
        outcome.unwrap();
    }

    fn assert_released(&self, what: &str) {
        assert_eq!(self.f.a.resolve("shop", "orders").unwrap().physical, STAGE, "{what}: bound");
        assert!(self.write_is_held(), "{what}: and what was left is here");
    }

    /// The page given to the one body both routes share.
    fn apply(&self, from: Stamp, via: Via) -> ReplayPage {
        let to = crate::catchup::replay_after(self.page[2].stamp.hlc, self.f.a.node_id());
        replay_apply(
            &self.f.a,
            &self.f.catch_up,
            &"c",
            self.f.c.node_id(),
            from,
            self.page.clone(),
            to,
            true,
            via,
        )
        .unwrap()
    }
}

/// The body both routes share. The same page given again stalls again, and changes nothing.
#[test]
fn a_replay_page_behind_a_parked_event_stalls_and_stalls_again() {
    let s = Swap::new();
    let from = s.cursor();
    for time in ["first", "again"] {
        let page = s.apply(from, Via::Outbound);
        assert_eq!(page, ReplayPage::Stalled(ReplayStall::ParkedEvent), "{time}");
        s.assert_behind_the_binding(time);
        s.assert_replay_owed(from, time);
    }
}

/// The inbound ack, which alone carries the reason on the wire (the outbound route discards it), read by a scripted dialer.
#[tokio::test]
async fn the_inbound_ack_of_a_page_behind_a_parked_event_says_why() {
    let swap = Swap::new();
    let s = &swap;
    let from = s.cursor();
    let to = crate::catchup::replay_after(s.page[2].stamp.hlc, s.f.a.node_id());
    scripted(&s.f, |mut stream| async move {
        assert_eq!(ask_versions(&mut stream).await, Some(from), "premise: A asks");
        for time in ["first", "again"] {
            write_frame(
                &mut stream,
                &Message::ReplayEntries {
                    from,
                    entries: s.page.clone(),
                    exhausted: true,
                    horizon: false,
                    scanned_to: to,
                },
            )
            .await
            .unwrap();
            match read_frame(&mut stream).await.unwrap() {
                Message::ReplayAck { next_from, done, stalled } => {
                    assert_eq!(stalled, Some(ReplayStall::ParkedEvent), "{time}: the reason");
                    assert_eq!(next_from, from, "{time}: the cursor has not moved");
                    assert!(!done, "{time}: not finished");
                }
                other => panic!("{other:?}"),
            }
            s.assert_behind_the_binding(time);
        }
    })
    .await
    .unwrap();
    s.assert_replay_owed(from, "after the contact");
}

/// The inbound route over the real code: the stalled contact still runs the holder's ordinary pull on the same connection; the
/// member's own pull then brings the binding and what follows it in position, and the next contact finishes the replay.
#[tokio::test]
async fn a_stalled_inbound_replay_behind_a_parked_event_finishes_after_an_ordinary_pull() {
    let s = Swap::new();
    let from = s.cursor();
    let stalled = replay_counters().get(true, ReplayResult::Stalled);
    s.f.round().await.unwrap();
    s.assert_replay_owed(from, "stalled");
    assert!(replay_counters().get(true, ReplayResult::Stalled) > stalled, "counted, by way");
    assert!(
        s.f.c.get_collection("shop", "startup").is_ok(),
        "the stalled contact still ran C's ordinary pull from A"
    );
    // That contact was C's pull from A: A has not been given the binding, so the release below is A's own pull's.
    s.assert_behind_the_binding("stalled");
    s.a_dials_c(false).await;
    s.assert_released("after A's own pull");
    s.f.round().await.unwrap();
    assert!(s.f.catch_up.replay_answered(s.f.c.node_id()), "the next contact finishes");
}

/// The outbound route: the stall does not end the contact, so the member's ordinary pull from the same holder runs on it and
/// releases the event; the same contact then asks the replay again, which finds nothing lost and finishes.
#[tokio::test]
async fn a_stalled_outbound_replay_behind_a_parked_event_is_released_and_finished_in_the_same_contact()
 {
    let s = Swap::new();
    let stalled = replay_counters().get(false, ReplayResult::Stalled);
    let mut stalls = PeerStalls::new();
    let (_, asked) =
        contact(&s.f.a, &s.f.c, Some(&s.f.catch_up), &mut stalls, REQUEST_TIMEOUT).await;
    assert!(replay_counters().get(false, ReplayResult::Stalled) > stalled, "counted, by way");
    assert_eq!(asked.vectors, 2, "the contact asks for the vectors twice: {}", asked.order);
    s.assert_released("by the ordinary pull of the same contact");
    assert!(s.f.catch_up.replay_answered(s.f.c.node_id()), "the same contact finishes");
}

/// The page given twice at once, as by two peers: both stall, whichever builds its list of lost entries first, and neither takes
/// the write. Thread-timed, so it does not replace the storage row that places the race by a hook.
#[test]
fn a_page_with_a_parked_event_applied_twice_and_at_once_takes_nothing_past_it() {
    let s = Swap::new();
    let from = s.cursor();
    let (one, two) = std::thread::scope(|scope| {
        // UNSUPERVISED: a scripted peer or racing applier in a test, joined below, whose panic fails it
        let t1 = scope.spawn(|| s.apply(from, Via::Inbound));
        // UNSUPERVISED: a scripted peer or racing applier in a test, joined below, whose panic fails it
        let t2 = scope.spawn(|| s.apply(from, Via::Outbound));
        (t1.join().unwrap(), t2.join().unwrap())
    });
    let stall = ReplayPage::Stalled(ReplayStall::ParkedEvent);
    assert_eq!((&one, &two), (&stall, &stall));
    s.assert_behind_the_binding("after both");
    s.assert_replay_owed(from, "after both");
}

/// The sync loop's two calls that can settle the replay, as it makes them after a tick's
/// contacts: what the tick reached, and then the settle.
fn the_loop_judges(f: &Fixture, reached: &[crate::catchup::Reached]) {
    f.catch_up.replay_note_members(&crate::catchup::ReplayTick {
        me: f.a.node_id(),
        members: Some(&f.members),
        reached,
        expected_members: None,
        now: std::time::Instant::now(),
    });
    f.catch_up.replay_settle();
}

/// C, dialled by A: it answers A's replay with an empty last page, and takes A's ordinary
/// ask, to which it says `to_the_pull` before it drops the connection.
async fn a_holder_whose_pull_goes_wrong(
    mut stream: tokio::io::DuplexStream,
    theirs: VersionVector,
    catch_up: Arc<CatchUp>,
    holder: NodeId,
    to_the_pull: Option<Message>,
) {
    assert!(matches!(read_frame(&mut stream).await.unwrap(), Message::AskVersions { .. }));
    let vectors = Message::Vectors {
        servable: theirs.clone(),
        witnessed: theirs,
        facts: None,
        facts_gen: None,
        echo: None,
        replay_from: None,
        newest_epochs: Vec::new(),
    };
    write_frame(&mut stream, &vectors).await.unwrap();
    let from = match read_frame(&mut stream).await.unwrap() {
        Message::AskEntries { from, .. } => from,
        other => panic!("{other:?}"),
    };
    let last_page = Message::Entries {
        entries: Vec::new(),
        scanned_to: from,
        exhausted: true,
        passed_through: None,
    };
    write_frame(&mut stream, &last_page).await.unwrap();
    match read_frame(&mut stream).await.unwrap() {
        Message::AskEntries { .. } => {}
        other => panic!("{other:?}"),
    }
    assert!(catch_up.replay_answered(holder), "premise: the first ask was the replay's");
    if let Some(reply) = to_the_pull {
        write_frame(&mut stream, &reply).await.unwrap();
    }
}

/// A's own round with C, which [`a_holder_whose_pull_goes_wrong`] serves.
async fn a_dials_a_holder_whose_pull_goes_wrong(
    f: &Fixture,
    stalls: &mut PeerStalls,
    to_the_pull: Option<Message>,
) -> Result<SyncOutcome, ProtocolError> {
    let (mut ours, far) = tokio::io::duplex(MAX_FRAME);
    let theirs = f.c.version_vector().unwrap();
    let c = f.c.node_id();
    let serving =
        a_holder_whose_pull_goes_wrong(far, theirs, Arc::clone(&f.catch_up), c, to_the_pull);
    let asking = async {
        let outcome = sync_over(&f.a, &mut ours, addr(), c, None, stalls).await;
        drop(ours);
        outcome
    };
    let ((), outcome) = tokio::join!(serving, asking);
    outcome
}

/// A contact a peer opened answers the replay, and no round of A's own has succeeded: the
/// replay is not settled by it.
#[tokio::test]
async fn an_inbound_replay_does_not_settle_before_a_round_of_ours() {
    let f = fixture(5, 0);
    scripted(&f, |mut stream| async move {
        let from = ask_versions(&mut stream).await.expect("premise: A asks on its vectors");
        let last_page = Message::ReplayEntries {
            from,
            entries: Vec::new(),
            exhausted: true,
            horizon: false,
            scanned_to: from,
        };
        write_frame(&mut stream, &last_page).await.unwrap();
        match read_frame(&mut stream).await.unwrap() {
            Message::ReplayAck { done, .. } => assert!(done, "premise: the replay is done"),
            other => panic!("{other:?}"),
        }
    })
    .await
    .unwrap();
    assert!(f.catch_up.replay_answered(f.c.node_id()), "premise: C has answered");
    assert!(f.catch_up.replay_armed(), "premise: still armed before the tick");

    the_loop_judges(&f, &[]);
    assert!(f.catch_up.replay_armed(), "no round of A's own has succeeded");
}

/// A round of A's own that fails after its replay is no contact: the answer it got does not
/// settle the replay.
#[tokio::test]
async fn a_round_that_fails_after_its_replay_does_not_settle_it() {
    let f = fixture(5, 0);
    let mut stalls = PeerStalls::new();
    stalls.set_catch_up(Some(Arc::clone(&f.catch_up)));
    let round = a_dials_a_holder_whose_pull_goes_wrong(&f, &mut stalls, None).await;
    assert!(round.is_err(), "premise: the round fails: {round:?}");
    let reached = stalls.take_reached_after(&round);
    assert!(reached.is_empty(), "premise: it is no contact");
    assert!(f.catch_up.replay_answered(f.c.node_id()), "premise: C has answered");
    assert!(f.catch_up.replay_armed(), "premise: still armed before the tick");

    the_loop_judges(&f, &reached);
    assert!(f.catch_up.replay_armed(), "no round of A's own has succeeded");
}

/// A round whose refused pull is set aside (ADR-224) reaches nobody for the replay: the
/// answer it got does not settle it.
#[tokio::test]
async fn a_round_with_its_refused_pull_set_aside_does_not_settle_the_replay() {
    let f = fixture(5, 0);
    let mut stalls = PeerStalls::new();
    stalls.set_catch_up(Some(Arc::clone(&f.catch_up)));
    stalls.allow_horizon_deferral(true);
    let refused = Some(Message::BeyondHorizon {});
    let round = a_dials_a_holder_whose_pull_goes_wrong(&f, &mut stalls, refused).await;
    assert!(
        matches!(&round, Ok(outcome) if outcome.horizon_deferred),
        "premise: the refusal is set aside: {round:?}"
    );
    let reached = stalls.take_reached_after(&round);
    assert!(reached.is_empty(), "premise: it counts as nobody reached");
    assert!(f.catch_up.replay_answered(f.c.node_id()), "premise: C has answered");
    assert!(f.catch_up.replay_armed(), "premise: still armed before the tick");

    the_loop_judges(&f, &reached);
    assert!(f.catch_up.replay_armed(), "no round of A's own has succeeded");
}

// What a replay may call lost (ADR-212). An entry a member has no oplog row for proves
// nothing where its own retention removed it: only one above what retention has removed of
// its origin does.

/// What C holds of A's node, from the start of its oplog.
fn what_c_holds_of_a(f: &Fixture) -> Vec<OplogEntry> {
    let held = f.c.entries_for_peer(Hlc::ZERO, MAX_BATCH, kimmy_storage::WalkScope::Background);
    held.unwrap().entries.into_iter().filter(|e| e.stamp.node == f.a.node_id()).collect()
}

/// How many entries of `page` A has an oplog row for.
fn rows_a_holds(f: &Fixture, page: &[OplogEntry]) -> usize {
    page.iter().filter(|e| f.a.has_oplog_entry(&e.stamp).unwrap()).count()
}

/// A retention pass of the member's own, a year ahead, which keeps every tombstone. It
/// removes every oplog entry but the newest.
fn collect_all_but_the_newest(engine: &Engine) {
    let far = kimmy_storage::physical_now_ms() + 365 * 24 * 3600 * 1000;
    engine.collect_garbage_at(far, kimmy_storage::RetentionPolicy::new(1, u64::MAX)).unwrap();
}

/// [`collect_all_but_the_newest`] on A.
fn a_collects(f: &Fixture) {
    collect_all_but_the_newest(&f.a);
}

/// A applies `page` of C's replay, asked from before every entry in it.
fn a_applies(f: &Fixture, page: Vec<OplogEntry>) {
    let c = f.c.node_id();
    let from = pos(f, Hlc::ZERO);
    replay_apply(&f.a, &f.catch_up, &"C", c, from, page, from, true, Via::Outbound).unwrap();
}

/// One event's fields by name, the message apart.
type FieldsByName = std::collections::BTreeMap<String, String>;

/// What a test's subscriber saw: each event's message and its other fields by name.
#[derive(Clone, Default)]
struct SaidWithFields(Arc<std::sync::Mutex<Vec<(String, FieldsByName)>>>);

impl SaidWithFields {
    fn matching(&self, text: &str) -> Vec<std::collections::BTreeMap<String, String>> {
        let said = self.0.lock().unwrap();
        said.iter().filter(|(m, _)| m.contains(text)).map(|(_, fields)| fields.clone()).collect()
    }
}

impl tracing::Subscriber for SaidWithFields {
    fn enabled(&self, _: &tracing::Metadata<'_>) -> bool {
        true
    }
    fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::Id {
        tracing::Id::from_u64(1)
    }
    fn record(&self, _: &tracing::Id, _: &tracing::span::Record<'_>) {}
    fn record_follows_from(&self, _: &tracing::Id, _: &tracing::Id) {}
    fn event(&self, event: &tracing::Event<'_>) {
        #[derive(Default)]
        struct Fields(String, std::collections::BTreeMap<String, String>);
        impl tracing::field::Visit for Fields {
            fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
                if field.name() == "message" {
                    self.0 = format!("{value:?}");
                } else {
                    self.1.insert(field.name().to_string(), format!("{value:?}"));
                }
            }
        }
        let mut fields = Fields::default();
        event.record(&mut fields);
        self.0.lock().unwrap().push((fields.0, fields.1));
    }
    fn enter(&self, _: &tracing::Id) {}
    fn exit(&self, _: &tracing::Id) {}
}

const WRITES_LOST: &str = "the peer holds writes this member made and no longer holds";

#[test]
fn what_this_members_own_retention_removed_is_not_read_as_lost() {
    let f = fixture(0, 0);
    // C's page, as it was served for a position cut before A's pass.
    let page = what_c_holds_of_a(&f);
    assert!(!page.is_empty() && rows_a_holds(&f, &page) == page.len(), "premise: A holds it all");
    a_collects(&f);
    assert_eq!(rows_a_holds(&f, &page), 0, "premise: A's pass removed it all");
    let highest = page.last().unwrap().stamp;
    assert!(page.iter().all(|e| e.stamp.origin() == highest.origin()), "premise: one origin");
    assert_eq!(
        f.a.oplog_collected().unwrap().get(highest.origin()),
        highest.hlc,
        "premise: the highest entry served is the highest the pass removed"
    );
    assert_eq!(f.catch_up.reason(), None, "premise: not marked");

    a_applies(&f, page);
    assert_eq!(f.catch_up.reason(), None, "A removed those entries itself: it lost nothing");
}

#[test]
fn a_replay_that_serves_what_the_member_holds_marks_nothing() {
    let f = fixture(0, 0);
    let page = what_c_holds_of_a(&f);
    assert!(!page.is_empty() && rows_a_holds(&f, &page) == page.len(), "premise: A holds it all");
    a_applies(&f, page);
    assert_eq!(f.catch_up.reason(), None);
}

#[test]
fn what_is_truly_lost_still_marks_after_a_pass() {
    let f = fixture(3, 0);
    let page = what_c_holds_of_a(&f);
    let held = rows_a_holds(&f, &page);
    assert!(held > 0 && held < page.len(), "premise: A holds some of it and lacks some");
    a_collects(&f);
    assert!(rows_a_holds(&f, &page) < held, "premise: the pass removed some that A held");
    assert_eq!(f.catch_up.reason(), None, "premise: not marked");
    let before = f.orders();

    a_applies(&f, page);
    assert_eq!(f.catch_up.reason(), Some(crate::CatchUpReason::Restored), "three are lost");
    assert_eq!(f.orders(), before + 3, "and they are back");
}

/// A page of nothing but what retention removed says no loss, and leaves the one line a
/// peer's first loss gets for a loss that comes later. That line counts the entries that
/// prove it, not every entry the member has no row for.
#[test]
fn a_page_of_collected_entries_says_no_loss_and_keeps_the_first_one_for_later() {
    let said = SaidWithFields::default();
    let _not_alone = a_second_dispatcher();
    let _recording = tracing::subscriber::set_default(said.clone());
    let f = fixture(0, 0);
    let page = what_c_holds_of_a(&f);
    assert!(rows_a_holds(&f, &page) == page.len(), "premise: A holds it all");
    a_collects(&f);

    a_applies(&f, page.clone());
    assert!(said.matching(WRITES_LOST).is_empty(), "nothing was lost");

    let above = Hlc::new(page.last().unwrap().stamp.hlc.wall_ms + 1, 0);
    let lost = own_entry(&f, above, "gone");
    let removed = f.a.oplog_collected().unwrap().get(lost.stamp.origin());
    assert!(!f.a.has_oplog_entry(&lost.stamp).unwrap(), "premise: A has no row for it");
    assert!(lost.stamp.hlc > removed, "premise: above what retention removed of its origin");
    assert!(rows_a_holds(&f, &page) < page.len(), "premise: an entry of the page has no row");
    let mut again = page;
    again.push(lost);

    a_applies(&f, again);
    let lines = said.matching(WRITES_LOST);
    assert_eq!(lines.len(), 1, "{lines:?}");
    assert_eq!(lines[0]["entries"], "1", "only the one that was lost");
}

/// What retention removed is kept per origin: a later epoch's collected entries say
/// nothing of the writes lost under an earlier one.
#[test]
fn the_record_is_read_per_origin() {
    let f = fixture(3, 0);
    let page = what_c_holds_of_a(&f);
    let lost: Vec<Stamp> =
        page.iter().filter(|e| !f.a.has_oplog_entry(&e.stamp).unwrap()).map(|e| e.stamp).collect();
    assert!(!lost.is_empty(), "premise: A lacks some");
    let orders = f.a.get_collection("shop", "orders").unwrap();
    for id in [100, 101] {
        f.a.insert_many(&orders, vec![bson::doc! { "_id": id }]).unwrap();
    }
    a_collects(&f);
    let record = f.a.oplog_collected().unwrap();
    let old = lost[0].origin();
    assert_ne!(old, f.a.origin(), "premise: A writes under a new epoch");
    assert!(lost.iter().all(|stamp| stamp.origin() == old && stamp.hlc > record.get(old)));
    assert!(
        lost.iter().all(|stamp| stamp.hlc < record.get(f.a.origin())),
        "premise: the new epoch's record is above every lost stamp"
    );
    let before = f.orders();

    a_applies(&f, page);
    assert_eq!(f.catch_up.reason(), Some(crate::CatchUpReason::Restored));
    assert_eq!(f.orders(), before + 3);
}

/// A member rolled back with its epoch kept: A, which wrote L, put back to a copy of its
/// store taken before L, while C holds L.
fn rolled_back_under_its_epoch() -> (Fixture, OplogEntry) {
    let a_dir = tempfile::tempdir().unwrap();
    let path = a_dir.path().join("kimmy.redb");
    let saved = a_dir.path().join("saved.redb");
    let a = Engine::open(&path).unwrap();
    let orders = a.create_collection("shop", "orders").unwrap();
    a.insert_many(&orders, vec![bson::doc! { "_id": 0 }]).unwrap();
    let epoch = a.epoch();
    drop(a);
    std::fs::copy(&path, &saved).unwrap();

    let a = Engine::open(&path).unwrap();
    let orders = a.get_collection("shop", "orders").unwrap();
    a.insert_many(&orders, vec![bson::doc! { "_id": "lost" }]).unwrap();
    let window =
        a.entries_for_peer(Hlc::ZERO, MAX_BATCH, kimmy_storage::WalkScope::Background).unwrap();
    assert!(window.exhausted, "premise: one window");
    let lost = window.entries.last().unwrap().clone();
    let c_dir = tempfile::tempdir().unwrap();
    let c = Engine::open(&c_dir.path().join("kimmy.redb")).unwrap();
    c.apply_batch(&window.entries).unwrap();
    drop(a);
    std::fs::copy(&saved, &path).unwrap();

    let a = Engine::open(&path).unwrap();
    assert_eq!(a.epoch(), epoch, "premise: the rollback kept the epoch");
    assert_eq!(lost.stamp.origin(), a.origin(), "premise: L is of the origin A still writes");
    assert!(!a.has_oplog_entry(&lost.stamp).unwrap(), "premise: A has lost L");
    let marker_dir = tempfile::tempdir().unwrap();
    let catch_up = CatchUp::open(marker_dir.path(), Duration::from_secs(120));
    catch_up.arm_replay(a.own_position_at_open(), None).unwrap();
    let members = Members::default();
    members.set_catch_up(Arc::clone(&catch_up));
    let dirs = vec![a_dir, c_dir, marker_dir];
    (Fixture { a, c, catch_up, members, lost: 1, _dirs: dirs }, lost)
}

/// **A stated limit.** What retention has removed is a high-water mark. Where a write made
/// after the loss has itself been removed, the mark has passed the lost one: the replay
/// still brings it back, and it proves nothing.
#[test]
fn a_loss_below_the_record_is_applied_and_does_not_mark() {
    let (f, lost) = rolled_back_under_its_epoch();
    std::thread::sleep(Duration::from_millis(15));
    let orders = f.a.get_collection("shop", "orders").unwrap();
    for id in [100, 101] {
        f.a.insert_many(&orders, vec![bson::doc! { "_id": id }]).unwrap();
    }
    a_collects(&f);
    assert!(!f.a.has_oplog_entry(&lost.stamp).unwrap(), "premise: still no row for L");
    assert!(
        f.a.oplog_collected().unwrap().get(lost.stamp.origin()) >= lost.stamp.hlc,
        "premise: what retention removed has passed L"
    );
    let before = f.orders();

    a_applies(&f, vec![lost]);
    assert_eq!(f.orders(), before + 1, "L is back");
    assert_eq!(f.catch_up.reason(), None, "below what retention removed: no proof");
}

/// The mark of what a peer has proven lost is the highest entry that proves a loss. An
/// entry above it that retention removed must not raise it: a later loss below that entry
/// would then be taken for one already proven, and not gate the member again.
#[test]
fn the_proof_stamp_is_the_highest_proof_not_the_highest_missing() {
    let wait = Duration::from_secs(120);
    let f = fixture(3, 0);
    let lost: Vec<OplogEntry> = what_c_holds_of_a(&f)
        .into_iter()
        .filter(|e| !f.a.has_oplog_entry(&e.stamp).unwrap())
        .collect();
    let orders = f.a.get_collection("shop", "orders").unwrap();
    for id in [100, 101] {
        f.a.insert_many(&orders, vec![bson::doc! { "_id": id }]).unwrap();
    }
    let own = f.a.entries_for_peer(Hlc::ZERO, MAX_BATCH, kimmy_storage::WalkScope::Background);
    let own: Vec<OplogEntry> =
        own.unwrap().entries.into_iter().filter(|e| e.stamp.origin() == f.a.origin()).collect();
    // A write under the new epoch, above every lost one, which the pass removes.
    let collected = own[own.len() - 2].clone();
    a_collects(&f);
    let record = f.a.oplog_collected().unwrap();
    assert!(!f.a.has_oplog_entry(&collected.stamp).unwrap(), "premise: removed");
    assert!(record.get(collected.stamp.origin()) >= collected.stamp.hlc, "premise");
    let top = lost.last().unwrap().stamp;
    let between = Hlc::new(top.hlc.wall_ms, top.hlc.counter + 1);
    assert!(top.hlc < between && between < collected.stamp.hlc, "premise: between the two");
    assert!(between > record.get(top.origin()), "premise: above the old epoch's record");

    f.catch_up.first_tick(std::time::Instant::now());
    let mut first = lost;
    first.push(collected);
    a_applies(&f, first);
    let after_first = std::time::Instant::now();
    assert_eq!(f.catch_up.reason(), Some(crate::CatchUpReason::Restored), "premise: marked");
    // One wait after the first page, and before one wait after anything later.
    let probe = after_first + wait + Duration::from_millis(10);
    assert!(f.catch_up.unknown(probe), "premise: counted from the first page, the wait is over");

    std::thread::sleep(Duration::from_millis(60));
    let mut later = own_entry(&f, between, "between");
    later.stamp = Stamp::new(between, f.a.node_id(), top.epoch);
    assert!(!f.a.has_oplog_entry(&later.stamp).unwrap(), "premise: lost");
    a_applies(&f, vec![later]);
    assert!(!f.catch_up.unknown(probe), "a loss not yet proven gates the member again");
}

/// A retention pass that runs during the contact, after the position was cut and before the
/// rows are looked up: the record is read after the lookups, so it covers what the pass took.
#[test]
fn a_pass_that_runs_during_the_lookups_is_covered() {
    let f = fixture(0, 0);
    let page = what_c_holds_of_a(&f);
    assert!(!page.is_empty() && rows_a_holds(&f, &page) == page.len(), "premise: A holds it all");
    let document = page.iter().find(|e| e.kind == OpKind::Insert).expect("premise").stamp;
    TEST_BEFORE_REPLAY_LOOKUPS.with(|hook| hook.set(Some(collect_all_but_the_newest)));

    a_applies(&f, page);
    let unrun = TEST_BEFORE_REPLAY_LOOKUPS.with(std::cell::Cell::take);
    assert!(unrun.is_none(), "premise: the pass ran");
    assert!(!f.a.has_oplog_entry(&document).unwrap(), "premise: it removed a document's entry");
    assert_eq!(f.catch_up.reason(), None, "A removed those entries itself, during the contact");
}

// -- A member that kept its epoch ---------------------------------------------------------------
//
// `Swap` restores its member, which mints a new epoch: what that member writes afterwards leaves its vector at the lost origin
// below what it lost, and its ordinary pull brings back whatever stands behind a parked event. A member whose FILE is put
// back keeps its epoch. What it writes then is of the same origin, its vector passes what it lost, and below its vector the
// ordinary pull asks only for the entries it holds marked.

/// The second stage of the world that loses two bindings.
const SECOND_STAGE: &str = "orders.__stg.a2";

/// A member's stream, keeping what the member writes on it, so that a test can read back the requests its round made; and,
/// where a test says so, broken at the contact's second pass.
struct Recording<S> {
    inner: S,
    written: Arc<std::sync::Mutex<Vec<u8>>>,
    broken: Option<Break>,
}

/// How a test breaks a member's contact at its second pass, told from what the member has written.
#[derive(Clone, Copy)]
enum Break {
    /// The reply to its second ask for vectors is never given to it.
    NoSecondVectors,
    /// It is given that reply, and its first read after its next request fails.
    FailAfterSecondVectors,
}

impl Break {
    fn has_struck(self, written: &[u8]) -> bool {
        let sent = requests(written);
        let second_ask = sent
            .iter()
            .enumerate()
            .filter(|(_, message)| matches!(message, Message::AskVersions { .. }))
            .nth(1)
            .map(|(at, _)| at);
        second_ask.is_some_and(|at| match self {
            Break::NoSecondVectors => true,
            Break::FailAfterSecondVectors => sent.len() > at + 1,
        })
    }
}

/// The whole frames of what a member has written, decoded.
fn requests(written: &[u8]) -> Vec<Message> {
    let mut left = written;
    let mut sent = Vec::new();
    while let Some((length, rest)) = left.split_first_chunk::<4>() {
        let Some((body, after)) = rest.split_at_checked(u32::from_be_bytes(*length) as usize)
        else {
            break;
        };
        sent.push(bson::deserialize_from_slice(body).expect("what the member wrote reads back"));
        left = after;
    }
    sent
}

impl<S: tokio::io::AsyncRead + Unpin> tokio::io::AsyncRead for Recording<S> {
    fn poll_read(
        mut self: std::pin::Pin<&mut Self>,
        context: &mut std::task::Context<'_>,
        buffer: &mut tokio::io::ReadBuf<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        if let Some(how) = self.broken
            && how.has_struck(&self.written.lock().unwrap())
        {
            return match how {
                // No waker is kept: the exchange budget's timer wakes the contact, and ends it.
                Break::NoSecondVectors => std::task::Poll::Pending,
                Break::FailAfterSecondVectors => std::task::Poll::Ready(Err(
                    std::io::Error::other("the test ends the connection"),
                )),
            };
        }
        std::pin::Pin::new(&mut self.inner).poll_read(context, buffer)
    }
}

impl<S: tokio::io::AsyncWrite + Unpin> tokio::io::AsyncWrite for Recording<S> {
    fn poll_write(
        mut self: std::pin::Pin<&mut Self>,
        context: &mut std::task::Context<'_>,
        data: &[u8],
    ) -> std::task::Poll<std::io::Result<usize>> {
        let wrote = std::pin::Pin::new(&mut self.inner).poll_write(context, data);
        if let std::task::Poll::Ready(Ok(taken)) = &wrote {
            self.written.lock().unwrap().extend_from_slice(&data[..*taken]);
        }
        wrote
    }

    fn poll_flush(
        mut self: std::pin::Pin<&mut Self>,
        context: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        std::pin::Pin::new(&mut self.inner).poll_flush(context)
    }

    fn poll_shutdown(
        mut self: std::pin::Pin<&mut Self>,
        context: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        std::pin::Pin::new(&mut self.inner).poll_shutdown(context)
    }
}

/// What a round asked its peer: how often for its vectors, which a round asks once, how often for the divergence check, and
/// the two in the order they were asked (`V`, `D`).
struct Asked {
    vectors: usize,
    divergence: usize,
    order: String,
}

async fn asked(written: &[u8]) -> Asked {
    let mut left = written;
    let mut order = String::new();
    while !left.is_empty() {
        match read_frame(&mut left).await.expect("what the member wrote reads back") {
            Message::AskVersions { .. } => order.push('V'),
            Message::AskDivergence { .. } => order.push('D'),
            _ => {}
        }
    }
    Asked { vectors: order.matches('V').count(), divergence: order.matches('D').count(), order }
}

/// `member` dials `peer` for one contact over the real serve and sync code, with `limit` for the round, its replay run first
/// where `catch_up` is given.
async fn contact(
    member: &Engine,
    peer: &Engine,
    catch_up: Option<&Arc<CatchUp>>,
    stalls: &mut PeerStalls,
    limit: Duration,
) -> (SyncOutcome, Asked) {
    let (outcome, asked) = contact_broken(member, peer, catch_up, stalls, limit, None, None).await;
    (outcome.expect("the contact succeeds"), asked)
}

/// [`contact`], broken where `broken` says, and served by a peer with `serving_as` for its members where given; answers what
/// the contact came to.
async fn contact_broken(
    member: &Engine,
    peer: &Engine,
    catch_up: Option<&Arc<CatchUp>>,
    stalls: &mut PeerStalls,
    limit: Duration,
    broken: Option<Break>,
    serving_as: Option<&Members>,
) -> (Result<SyncOutcome, ProtocolError>, Asked) {
    let (mut ours, far) = tokio::io::duplex(MAX_FRAME);
    let serving = serve_peer(peer, far, SECRET, BINDING, None, ServeBudgets::serving(), serving_as);
    let written = Arc::new(std::sync::Mutex::new(Vec::new()));
    let kept = Arc::clone(&written);
    stalls.set_catch_up(catch_up.cloned());
    let asking = async {
        open_handshake(member, &mut ours, SECRET, BINDING).await.unwrap();
        let outcome = {
            let stream = Recording { inner: &mut ours, written: kept, broken };
            sync_over_within(member, stream, addr(), peer.node_id(), None, stalls, limit).await
        };
        drop(ours);
        outcome
    };
    let (_, outcome) = tokio::join!(serving, asking);
    let written = written.lock().unwrap().clone();
    (outcome, asked(&written).await)
}

/// What the member loses with its file.
#[derive(Clone, Copy, Debug)]
enum Gone {
    /// The binding of `orders` to its stage.
    Binding,
    /// The binding, and a document written into the stage after it.
    BindingAndRow,
    /// The binding, a document, a second stage's creation, a document in it, the binding of `orders` to that stage, and a
    /// document in it after that.
    TwoBindings,
}

/// `B`, whose file was put back to before what it lost, with its epoch kept and its replay armed, after it has written once
/// more; `holder`, which holds all it lost; and `behind`, a member standing where B's file was saved.
struct Rolled {
    b: Engine,
    holder: Engine,
    behind: Engine,
    catch_up: Arc<CatchUp>,
    /// B's memory of its peers, one for all its contacts, as the sync loop keeps one.
    stalls: PeerStalls,
    _dirs: Vec<tempfile::TempDir>,
}

/// A binding of `orders` to `stage`, made by hand as `Swap` makes it, stamped just after the last entry `by` holds.
fn binding_to(by: &Engine, stage: &str) -> OplogEntry {
    std::thread::sleep(Duration::from_millis(5));
    let last = whole_oplog(by).last().expect("premise: it holds entries").stamp;
    OplogEntry {
        stamp: Stamp::new(Hlc::new(last.hlc.wall_ms + 1, 0), by.node_id(), by.epoch()),
        kind: OpKind::BindCollection,
        collection: kimmy_core::CollectionId::derive("shop", "orders"),
        doc_id: None,
        body: Some(
            bson::serialize_to_vec(&kimmy_core::CollectionBind {
                db: "shop".into(),
                name: "orders".into(),
                physical: stage.into(),
            })
            .unwrap(),
        ),
        meta: None,
    }
}

fn bind(by: &Engine, stage: &str) {
    let entry = binding_to(by, stage);
    take_in_position(by, std::slice::from_ref(&entry));
    by.advance_clock_past(&entry.stamp);
    assert_eq!(by.resolve("shop", "orders").unwrap().physical, stage, "premise: bound");
}

fn a_stage(by: &Engine, name: &str) {
    std::thread::sleep(Duration::from_millis(5));
    let deadline = Hlc::new(kimmy_storage::physical_now_ms() + 60_000, 0);
    by.create_stage("shop", name, kimmy_core::MergePolicy::Document, deadline).unwrap();
}

fn put(by: &Engine, collection: &str, id: i64) {
    std::thread::sleep(Duration::from_millis(2));
    let held = by.get_collection("shop", collection).unwrap();
    by.insert(&held, bson::doc! { "_id": id }).unwrap();
}

/// The engine closed, `with` done to its file while nothing holds it, and opened on it again. No restore: whatever epoch the
/// file holds is the one it opens with.
fn with_its_file(engine: Engine, path: &std::path::Path, with: impl FnOnce()) -> Engine {
    engine.close().unwrap();
    with();
    Engine::open(path).unwrap()
}

impl Rolled {
    fn new(gone: Gone) -> Self {
        let b_dir = tempfile::tempdir().unwrap();
        let b_path = b_dir.path().join("kimmy.redb");
        let b = Engine::open(&b_path).unwrap();
        b.create_collection("shop", "orders").unwrap();
        b.create_collection("shop", "items").unwrap();
        a_stage(&b, STAGE);
        for id in 1..=3 {
            put(&b, STAGE, id);
        }
        let stage = b.get_collection("shop", STAGE).unwrap();
        assert!(b.delete(&stage, &kimmy_core::DocId::Int64(2)).unwrap(), "premise: deleted");
        let holder_dir = tempfile::tempdir().unwrap();
        let holder = Engine::open(&holder_dir.path().join("kimmy.redb")).unwrap();
        take_in_position(&holder, &whole_oplog(&b));
        let behind_dir = tempfile::tempdir().unwrap();
        let behind = Engine::open(&behind_dir.path().join("kimmy.redb")).unwrap();
        take_in_position(&behind, &whole_oplog(&b));

        let save_dir = tempfile::tempdir().unwrap();
        let saved = save_dir.path().join("saved.redb");
        let b = with_its_file(b, &b_path, || {
            std::fs::copy(&b_path, &saved).unwrap();
        });
        let (node, epoch) = (b.node_id(), b.epoch());
        let held_at_the_save = whole_oplog(&b).len();

        bind(&b, STAGE);
        if matches!(gone, Gone::BindingAndRow | Gone::TwoBindings) {
            put(&b, STAGE, 4);
        }
        if matches!(gone, Gone::TwoBindings) {
            a_stage(&b, SECOND_STAGE);
            put(&b, SECOND_STAGE, 5);
            bind(&b, SECOND_STAGE);
            put(&b, SECOND_STAGE, 6);
        }
        let lost: Vec<Stamp> =
            whole_oplog(&b).iter().skip(held_at_the_save).map(|entry| entry.stamp).collect();
        assert!(!lost.is_empty(), "premise: there is something to lose");
        take_in_position(&holder, &whole_oplog(&b));

        let b = with_its_file(b, &b_path, || {
            std::fs::copy(&saved, &b_path).unwrap();
        });
        assert_eq!((b.node_id(), b.epoch()), (node, epoch), "premise: the same node and epoch");
        for stamp in &lost {
            assert!(!b.has_oplog_entry(stamp).unwrap(), "premise: B lost it");
            assert!(holder.has_oplog_entry(stamp).unwrap(), "premise: the holder has it");
        }
        let marker_dir = tempfile::tempdir().unwrap();
        let catch_up = CatchUp::open(marker_dir.path(), Duration::from_secs(120));
        catch_up.arm_replay(b.own_position_at_open(), None).unwrap();
        // B's own write under the epoch it kept.
        put(&b, "items", 100);
        let top = *lost.last().unwrap();
        assert!(
            b.witnessed_vector().unwrap().get(top.origin()) > top.hlc,
            "premise: B's vector is above all it lost"
        );
        Rolled {
            b,
            holder,
            behind,
            catch_up,
            stalls: PeerStalls::new(),
            _dirs: vec![b_dir, holder_dir, behind_dir, save_dir, marker_dir],
        }
    }

    /// B dials the holder, its replay first.
    async fn dials_the_holder(&mut self, limit: Duration) -> (SyncOutcome, Asked) {
        contact(&self.b, &self.holder, Some(&self.catch_up), &mut self.stalls, limit).await
    }

    fn answered(&self) -> bool {
        self.catch_up.replay_answered(self.holder.node_id())
    }

    /// B holds the binding only as an event behind which it stands: a write to the name is refused for it.
    fn parked(&self) -> bool {
        matches!(
            self.b.resolve_for_write("shop", "orders"),
            Err(kimmy_storage::StorageError::NameSuperseded { parked: true, .. })
        )
    }
}

fn holds(member: &Engine, collection: &str, id: i64) -> bool {
    member
        .get_collection("shop", collection)
        .is_ok_and(|held| member.get(&held, &kimmy_core::DocId::Int64(id)).unwrap().is_some())
}

fn serves(member: &Engine, physical: &str) -> bool {
    member.resolve("shop", "orders").is_ok_and(|resolved| resolved.physical == physical)
}

fn stalls_counted() -> u64 {
    replay_counters().get(false, ReplayResult::Stalled)
}

/// One contact releases the lost binding and brings the document written after it.
#[tokio::test]
async fn a_row_lost_behind_a_parked_event_is_held_after_one_contact() {
    let mut r = Rolled::new(Gone::BindingAndRow);
    let (_, asked) = r.dials_the_holder(REQUEST_TIMEOUT).await;
    assert!(holds(&r.b, STAGE, 4), "one contact: the row written after the binding is held");
    assert!(serves(&r.b, STAGE), "bound");
    assert_eq!(r.b.resolve_for_write("shop", "orders").unwrap().physical, STAGE);
    assert!(holds(&r.b, STAGE, 1) && holds(&r.b, STAGE, 3), "the rows it kept");
    assert!(!holds(&r.b, STAGE, 2), "the delete it kept");
    assert!(r.answered(), "the replay is finished in the contact");
    assert_eq!(asked.vectors, 2, "the contact asks for the vectors twice");
    assert_eq!(
        r.stalls.reached_candidates.len(),
        1,
        "one reached entry for the peer, though the contact made two passes"
    );
}

/// The row is what the member then serves onward: a member behind pulls the binding and the row from it.
#[tokio::test]
async fn a_member_behind_pulls_the_row_after_that_contact() {
    let mut r = Rolled::new(Gone::BindingAndRow);
    assert!(
        serves(&r.behind, "orders") && holds(&r.behind, STAGE, 1),
        "premise: before the binding"
    );
    r.dials_the_holder(REQUEST_TIMEOUT).await;
    contact(&r.behind, &r.b, None, &mut PeerStalls::new(), REQUEST_TIMEOUT).await;
    assert!(serves(&r.behind, STAGE), "premise: the member behind took the binding from B");
    assert!(holds(&r.behind, STAGE, 4), "the member behind holds the row");
}

/// Two parked events, one behind the other: each release lets the replay reach the next.
#[tokio::test]
async fn two_events_lost_with_rows_behind_them_finish_in_one_contact() {
    let mut r = Rolled::new(Gone::TwoBindings);
    let (outcome, asked) = r.dials_the_holder(REQUEST_TIMEOUT).await;
    assert!(serves(&r.b, SECOND_STAGE), "one contact: bound to the second stage");
    assert!(holds(&r.b, SECOND_STAGE, 5) && holds(&r.b, SECOND_STAGE, 6), "with its rows");
    assert!(r.answered(), "the replay is finished in the contact");
    assert_eq!(asked.vectors, 3, "a pass for each release and one to finish");
    assert_eq!(outcome.ddl_held, 2, "the contact's outcome counts both releases");
}

/// The divergence check is made once in a contact that goes on, and after the replay has finished.
#[tokio::test]
async fn the_contact_that_goes_on_checks_for_divergence_once_and_last() {
    let mut r = Rolled::new(Gone::BindingAndRow);
    let (_, asked) = r.dials_the_holder(REQUEST_TIMEOUT).await;
    assert_eq!(asked.vectors, 2, "the contact asks for the vectors twice: {}", asked.order);
    assert_eq!(asked.divergence, 1, "one check: {}", asked.order);
    assert_eq!(asked.order, "VVD", "after the last pass");
}

/// The replay is first served on a contact the holder opens, which stalls it; the member's own contact then finishes it.
#[tokio::test]
async fn after_an_inbound_replay_stalled_the_members_own_contact_finishes() {
    let mut r = Rolled::new(Gone::BindingAndRow);
    {
        let members = Members::default();
        members.set_catch_up(Arc::clone(&r.catch_up));
        let (mut ours, far) = tokio::io::duplex(MAX_FRAME);
        let serving =
            serve_peer(&r.b, far, SECRET, BINDING, None, ServeBudgets::serving(), Some(&members));
        let mut of_the_holder = PeerStalls::new();
        let asking = async {
            open_handshake(&r.holder, &mut ours, SECRET, BINDING).await.unwrap();
            let outcome =
                sync_over(&r.holder, &mut ours, addr(), r.b.node_id(), None, &mut of_the_holder)
                    .await;
            drop(ours);
            outcome
        };
        let (_, outcome) = tokio::join!(serving, asking);
        outcome.expect("the holder's contact succeeds");
    }
    assert!(r.parked() && !r.answered(), "premise: the inbound replay stalled behind the binding");
    let (_, asked) = r.dials_the_holder(REQUEST_TIMEOUT).await;
    assert!(holds(&r.b, STAGE, 4), "the member's own contact: the row is held");
    assert!(r.answered(), "the replay is finished in it");
    assert_eq!(asked.vectors, 2, "in two passes");
}

/// The pull that releases the event need not reach the holder's tail.
#[tokio::test]
async fn a_releasing_pull_short_of_the_tail_still_goes_on() {
    let mut r = Rolled::new(Gone::BindingAndRow);
    let items = r.holder.get_collection("shop", "items").unwrap();
    std::thread::sleep(Duration::from_millis(5));
    let more = i64::try_from(MAX_BATCH).unwrap() + 100;
    for chunk in (1_000..1_000 + more).collect::<Vec<_>>().chunks(200) {
        r.holder
            .insert_many(&items, chunk.iter().map(|id| bson::doc! { "_id": *id }).collect())
            .unwrap();
    }
    let mine = r.b.witnessed_vector().unwrap();
    let lacked = r
        .holder
        .entries_for_peer(Hlc::ZERO, 4 * MAX_BATCH, kimmy_storage::WalkScope::Background)
        .unwrap()
        .entries
        .iter()
        .filter(|e| e.stamp.hlc > mine.get(e.stamp.origin()))
        .count();
    assert!(lacked > MAX_BATCH, "premise: more than a window stands before the tail: {lacked}");
    let (_, asked) = r.dials_the_holder(REQUEST_TIMEOUT).await;
    assert!(holds(&r.b, STAGE, 4), "a pull short of the tail: the row is held");
    assert_eq!(asked.vectors, 2, "in two passes");
}

/// A round that names no held mark releases nothing, and so goes on nowhere.
#[tokio::test]
async fn a_contact_that_releases_nothing_makes_one_pass() {
    let mut r = Rolled::new(Gone::BindingAndRow);
    let items = kimmy_core::CollectionId::derive("shop", "items");
    // A repair's round names no held mark.
    assert!(r.stalls.plan_repair(r.holder.node_id(), items, Repair::Snapshot), "premise");
    let stalled = stalls_counted();
    let (outcome, asked) = r.dials_the_holder(REQUEST_TIMEOUT).await;
    assert_eq!(asked.vectors, 1, "one pass");
    assert!(outcome.repairing, "premise: the round was the repair's");
    assert!(stalls_counted() > stalled, "premise: the replay stalled");
    assert!(r.parked(), "premise: nothing released the binding");
}

/// With nothing behind the lost event the replay finishes at once, though the pull releases it.
#[tokio::test]
async fn a_replay_with_nothing_behind_the_event_makes_one_pass() {
    let mut r = Rolled::new(Gone::Binding);
    let (_, asked) = r.dials_the_holder(REQUEST_TIMEOUT).await;
    assert!(serves(&r.b, STAGE), "released in the contact");
    assert!(r.answered(), "and finished");
    assert_eq!(asked.vectors, 1, "one pass");
}

/// A replay stopped for another cause, here a collection the member lacks, is not asked again in the round.
#[tokio::test]
async fn a_replay_stopped_by_another_cause_makes_one_pass() {
    let b_dir = tempfile::tempdir().unwrap();
    let b_path = b_dir.path().join("kimmy.redb");
    let b = Engine::open(&b_path).unwrap();
    b.create_collection("shop", "orders").unwrap();
    let holder_dir = tempfile::tempdir().unwrap();
    let holder = Engine::open(&holder_dir.path().join("kimmy.redb")).unwrap();
    take_in_position(&holder, &whole_oplog(&b));
    let save_dir = tempfile::tempdir().unwrap();
    let saved = save_dir.path().join("saved.redb");
    let b = with_its_file(b, &b_path, || {
        std::fs::copy(&b_path, &saved).unwrap();
    });
    // The holder makes a collection; B takes it, writes into it, and the holder takes the write.
    std::thread::sleep(Duration::from_millis(5));
    holder.create_collection("shop", "theirs").unwrap();
    take_in_position(&b, &whole_oplog(&holder));
    std::thread::sleep(Duration::from_millis(5));
    put(&b, "theirs", 1);
    take_in_position(&holder, &whole_oplog(&b));
    let b = with_its_file(b, &b_path, || {
        std::fs::copy(&saved, &b_path).unwrap();
    });
    assert!(b.get_collection("shop", "theirs").is_err(), "premise: B lost the creation");
    let marker_dir = tempfile::tempdir().unwrap();
    let catch_up = CatchUp::open(marker_dir.path(), Duration::from_secs(120));
    catch_up.arm_replay(b.own_position_at_open(), None).unwrap();
    let stalled = stalls_counted();
    let (_, asked) =
        contact(&b, &holder, Some(&catch_up), &mut PeerStalls::new(), REQUEST_TIMEOUT).await;
    assert_eq!(asked.vectors, 1, "one pass");
    assert!(stalls_counted() > stalled, "premise: the replay stalled");
    assert!(!catch_up.replay_answered(holder.node_id()), "premise: and is still owed");
}

/// A round whose connection has been quiet too long after its pull is not marked to go on.
#[tokio::test]
async fn a_quiet_round_is_not_marked_to_go_on() {
    let mut r = Rolled::new(Gone::BindingAndRow);
    let (mut ours, far) = tokio::io::duplex(MAX_FRAME);
    let serving = serve_peer(
        &r.holder,
        far,
        SECRET,
        BINDING,
        None,
        ServeBudgets::serving(),
        None::<&Members>,
    );
    // The bound is shortened, and the pull's apply made to outlast it (the standing quiet rows' way).
    let clock = RoundClock { reuse_within: Duration::from_secs(2), ..RoundClock::default() };
    r.stalls.set_catch_up(Some(Arc::clone(&r.catch_up)));
    let peer = r.holder.node_id();
    let asking = async {
        open_handshake(&r.b, &mut ours, SECRET, BINDING).await.unwrap();
        test_hooks::APPLY_TAKES.with(|takes| takes.set(Duration::from_secs(3)));
        let deadline = tokio::time::Instant::now() + Duration::from_secs(60);
        let outcome =
            sync_round(&r.b, &mut ours, addr(), peer, None, &mut r.stalls, deadline, &clock).await;
        test_hooks::APPLY_TAKES.with(|takes| takes.set(Duration::ZERO));
        drop(ours);
        outcome
    };
    let (_, outcome) = tokio::join!(serving, asking);
    outcome.expect("the round succeeds");
    // The row is here already: what stood behind the binding in the holder's page was kept, and is
    // applied as soon as the window releases the binding.
    assert!(serves(&r.b, STAGE), "premise: released");
    assert!(clock.quiet_too_long(), "premise: quiet too long");
    assert!(!r.stalls.goes_on, "a quiet round is not marked to go on");
}

/// Only the replay a member asked for is kept for its round: not one a peer serves on its own contact.
#[test]
fn only_a_replay_this_member_asked_for_is_kept_for_its_round() {
    let s = Swap::new();
    let from = s.cursor();
    let holder = s.f.c.node_id();
    assert_eq!(s.apply(from, Via::Inbound), ReplayPage::Stalled(ReplayStall::ParkedEvent));
    assert_eq!(s.f.catch_up.take_replay_stop_behind_a_park(holder), None, "inbound keeps nothing");
    assert_eq!(s.apply(from, Via::Outbound), ReplayPage::Stalled(ReplayStall::ParkedEvent));
    assert_eq!(
        s.f.catch_up.take_replay_stop_behind_a_park(holder),
        Some(s.page[2].stamp),
        "outbound keeps the entry it stopped on"
    );
}

/// The contact's own guard, which rests on no clock: a round is marked to go on only for a stamp strictly above the last one
/// the contact went on for, whatever the replay says it stopped behind.
#[test]
fn a_contact_goes_on_only_for_a_stamp_above_the_last_it_went_on_for() {
    let dir = tempfile::tempdir().unwrap();
    let engine = Engine::open(&dir.path().join("kimmy.redb")).unwrap();
    let node = NodeId::generate();
    let at = |ms: u64| Stamp::new(Hlc::new(ms, 0), node, Epoch::ZERO);
    let (mut stalls, clock) = (PeerStalls::new(), RoundClock::default());
    // Nothing is parked here, so no stamp stands behind a parked event: the guard alone can refuse one.
    let mut marked = |stamp: Stamp| {
        stalls.goes_on = false;
        let deadline = Instant::now() + REQUEST_TIMEOUT;
        let goes = goes_on(&engine, &mut stalls, Some(stamp), deadline, &clock).unwrap();
        assert_eq!(goes, stalls.goes_on, "the answer is the mark");
        goes
    };
    assert!(marked(at(2)), "premise: the first stamp is gone on for");
    assert!(!marked(at(2)), "the same stamp is not gone on for again");
    assert!(!marked(at(1)), "nor one below it");
    assert!(marked(at(3)), "one strictly above it is");
}

/// How two passes of one contact are one outcome: what they did adds up, a stop and what stopped it
/// are the first pass's, a repair of either is the contact's, where it stands is the later's, and a
/// later pass that was deferred adds nothing.
#[test]
fn two_passes_join_field_by_field() {
    let node = NodeId::generate();
    let at = |ms: u64| Stamp::new(Hlc::new(ms, 0), node, Epoch::ZERO);
    let unknown = |ms: u64| kimmy_storage::UnknownCollection {
        id: kimmy_core::CollectionId::derive("shop", "theirs"),
        name: None,
        stamp: at(ms),
        is_loss_record: false,
    };
    let first = SyncOutcome {
        applied: 1,
        superseded: 2,
        ddl: 3,
        ddl_held: 4,
        unknown_collection: 5,
        unknown: Some(unknown(1)),
        ddl_refused: 6,
        ddl_declined: 7,
        refused_at: vec![at(1)],
        deferred: 8,
        purge_pending: 9,
        purge_pending_at: Some(at(1)),
        parked_stop: 10,
        parked_stop_at: Some(at(1)),
        clock_refused: 11,
        clock_refused_at: Some(test_hooks::a_clock_stop()),
        divergent: Some(std::collections::BTreeSet::new()),
        count_probe: Some((kimmy_core::CollectionId::derive("shop", "orders"), true)),
        count_probe_deferred: true,
        digest: Some(kimmy_storage::DigestRound::new(kimmy_storage::DigestAnswered::Unanswered)),
        definitions: Some(kimmy_storage::DefinitionRound::new(
            kimmy_storage::DefinitionAnswered::Unanswered,
        )),
        behind_ms: 100,
        lag_ms: 100,
        truncated: true,
        partial: true,
        advanced: true,
        coverage_raised: true,
        repairing: true,
        count_repair: true,
        writer_wait: Duration::from_millis(1),
        ..SyncOutcome::default()
    };
    // The later side holds another value wherever the rule could be told from "the earlier's" or "the later's".
    let mut another_stop = test_hooks::a_clock_stop();
    another_stop.stamp = at(2);
    let second = SyncOutcome {
        applied: 100,
        superseded: 100,
        ddl: 100,
        ddl_held: 100,
        unknown_collection: 100,
        unknown: Some(unknown(2)),
        ddl_refused: 100,
        ddl_declined: 100,
        refused_at: vec![at(2)],
        deferred: 100,
        purge_pending: 100,
        purge_pending_at: Some(at(2)),
        parked_stop: 100,
        parked_stop_at: Some(at(2)),
        clock_refused: 100,
        clock_refused_at: Some(another_stop),
        divergent: Some(std::collections::BTreeSet::from([kimmy_core::CollectionId::derive(
            "shop", "theirs",
        )])),
        count_probe: Some((kimmy_core::CollectionId::derive("shop", "theirs"), false)),
        digest: Some(kimmy_storage::DigestRound::new(kimmy_storage::DigestAnswered::Busy)),
        definitions: Some(kimmy_storage::DefinitionRound::new(
            kimmy_storage::DefinitionAnswered::Failed,
        )),
        peer: Some(node),
        behind_ms: 2,
        lag_ms: 3,
        exhausted: true,
        peer_catching_up: true,
        writer_wait: Duration::from_millis(2),
        ..SyncOutcome::default()
    };
    let later = second.clone();
    let joined = join_passes(first.clone(), second);
    assert_eq!(
        (joined.applied, joined.superseded, joined.ddl, joined.ddl_held),
        (101, 102, 103, 104)
    );
    assert_eq!(
        (joined.unknown_collection, joined.ddl_refused, joined.ddl_declined, joined.deferred),
        (105, 106, 107, 108)
    );
    assert_eq!((joined.purge_pending, joined.parked_stop, joined.clock_refused), (109, 110, 111));
    assert_eq!(joined.writer_wait, Duration::from_millis(3));
    assert_eq!(joined.refused_at, vec![at(1), at(2)]);
    assert_eq!(joined.unknown, Some(unknown(1)), "the first stop stands");
    assert_eq!(joined.purge_pending_at, Some(at(1)), "the first stop stands");
    assert_eq!(joined.parked_stop_at, Some(at(1)), "the first stop stands");
    assert_eq!(joined.clock_refused_at, first.clock_refused_at, "the first stop stands");
    assert_eq!(
        (&joined.divergent, joined.count_probe, joined.count_probe_deferred),
        (&later.divergent, later.count_probe, false),
        "the later's"
    );
    assert_eq!((&joined.digest, &joined.definitions), (&later.digest, &later.definitions));
    assert!(joined.repairing && joined.count_repair, "a repair of either pass is the contact's");
    assert!(joined.partial && joined.advanced && joined.coverage_raised);
    assert_eq!((joined.peer, joined.behind_ms, joined.lag_ms), (Some(node), 2, 3), "the later's");
    assert!(joined.exhausted && !joined.truncated && joined.peer_catching_up, "the later's");
    // The mirror of the OR fields: what only the later pass did is the contact's as well.
    let only_later = SyncOutcome {
        partial: true,
        advanced: true,
        coverage_raised: true,
        repairing: true,
        count_repair: true,
        ..SyncOutcome::default()
    };
    let mirrored = join_passes(SyncOutcome::default(), only_later);
    assert!(mirrored.repairing && mirrored.count_repair, "a repair of the later pass alone");
    assert!(
        mirrored.partial && mirrored.advanced && mirrored.coverage_raised,
        "of the later alone"
    );
    let deferred = SyncOutcome { horizon_deferred: true, applied: 100, ..SyncOutcome::default() };
    assert_eq!(join_passes(first.clone(), deferred), first, "a deferred later pass adds nothing");
}

/// A round whose time is spent starts no further pass; the next contact finishes.
#[tokio::test]
async fn a_round_past_its_deadline_makes_one_pass_and_the_next_contact_finishes() {
    let mut r = Rolled::new(Gone::BindingAndRow);
    // The round's own deadline is its limit less the reserve a snapshot page keeps: with the reserve as the limit it has
    // passed when the round begins, while the exchange still has the reserve to run in.
    let (_, asked) = r.dials_the_holder(SNAPSHOT_PAGE_RESERVE).await;
    assert_eq!(asked.vectors, 1, "one pass");
    r.dials_the_holder(REQUEST_TIMEOUT).await;
    assert!(holds(&r.b, STAGE, 4), "the next contact brings the row");
    assert!(r.answered(), "and finishes the replay");
}

/// A holder that sends its own block with its vectors, so that a round reads facts besides the vectors and the echo.
fn a_holder_with_a_block() -> Members {
    let members = Members::default();
    members.set_facts_source(Arc::new(crate::facts::Facts::default));
    members
}

/// A later pass cut by the contact's exchange budget takes with it nothing the earlier pass read: the loop applies a failed
/// contact's vectors, facts and echo. The clock is paused: the first pass takes none of the round's time, so the later
/// pass starts, and the budget runs out only once nothing but its timer is left to wake the contact. The cut is forced,
/// not raced.
#[tokio::test(start_paused = true)]
async fn a_later_pass_cut_by_the_budget_keeps_the_first_pass_s_reads() {
    let mut r = Rolled::new(Gone::BindingAndRow);
    let block = a_holder_with_a_block();
    let (outcome, _) = contact_broken(
        &r.b,
        &r.holder,
        Some(&r.catch_up),
        &mut r.stalls,
        REQUEST_TIMEOUT,
        Some(Break::NoSecondVectors),
        Some(&block),
    )
    .await;
    assert!(
        matches!(outcome, Err(ProtocolError::TimedOut(_))),
        "the later pass is cut: the contact times out: {outcome:?}"
    );
    assert_eq!(r.stalls.take_vectors_read().len(), 1, "the first pass's vectors are kept");
    assert_eq!(r.stalls.take_facts_read().len(), 1, "and its facts");
    assert_eq!(r.stalls.take_echoes_read().len(), 1, "and its echo");
}

/// A later pass that fails once it has read its vectors keeps what it read, after the earlier pass's, as a second contact
/// would.
#[tokio::test]
async fn a_later_pass_that_fails_after_its_vectors_keeps_its_own_reads() {
    let mut r = Rolled::new(Gone::BindingAndRow);
    let block = a_holder_with_a_block();
    let (outcome, _) = contact_broken(
        &r.b,
        &r.holder,
        Some(&r.catch_up),
        &mut r.stalls,
        REQUEST_TIMEOUT,
        Some(Break::FailAfterSecondVectors),
        Some(&block),
    )
    .await;
    assert!(outcome.is_err(), "the later pass fails: the contact fails: {outcome:?}");
    assert_eq!(
        r.stalls.take_vectors_read().len(),
        2,
        "the later pass's vectors follow the first's"
    );
    assert_eq!(r.stalls.take_facts_read().len(), 2, "and its facts");
    assert_eq!(r.stalls.take_echoes_read().len(), 2, "and its echo");
}

/// C holds a lost write of A in a window that is visible and not flushed (ADR-303). A replay answered without it would
/// lose it: "that is all" ends the replay, A's next write is stamped above it, and no pull asks for it again. So whichever
/// member dials, and whether or not C holds others beside it, A has it once the replay is answered, and C answers before
/// its flush: one that waited would keep A for as long as another writer holds the store.
#[test]
fn a_replay_is_answered_with_what_was_landed_and_not_flushed() {
    // (A dials, C has heard from this run of A before, the others)
    for (a_dials, heard, others) in [
        (false, false, 5),
        (false, false, 0),
        (true, false, 5),
        (true, false, 0),
        (true, true, 5),
        (true, true, 0),
    ] {
        let what = format!("a_dials={a_dials} heard={heard} others={others}");
        let f = fixture(others, 0);
        // After what C holds of the run that wrote them, and under that run's epoch.
        let (origin, last) =
            f.c.version_vector().unwrap().iter().max_by_key(|(_, at)| *at).unwrap();
        let mut late = own_entry(&f, Hlc::new(last.wall_ms + 1, 0), "late");
        late.stamp.epoch = origin.epoch;
        // Longer than the replay takes, so what follows is answered with the write unflushed and the flush waiting.
        f.c.set_durability_fixed_window(Duration::from_millis(3_000));
        let id = kimmy_core::DocId::String("late".into());
        let at_c = f.c.get_collection("shop", "orders").unwrap();
        let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        std::thread::scope(|scope| {
            let lands = scope.spawn(|| f.c.apply_batch(std::slice::from_ref(&late)).unwrap());
            while f.c.get(&at_c, &id).unwrap().is_none() {
                std::thread::sleep(Duration::from_millis(1));
            }
            assert!(!lands.is_finished(), "premise, {what}: not flushed");
            runtime.block_on(async {
                if a_dials {
                    a_dials_c(&f, heard).await.unwrap();
                } else {
                    f.round().await.unwrap();
                }
            });
            // On its own round C then applies what it pulls of A, and that waits for its flush.
            assert!(!a_dials || !lands.is_finished(), "{what}: the answer waits for no flush");
        });
        assert!(f.catch_up.replay_answered(f.c.node_id()), "premise, {what}: answered");
        let at_a = f.a.get_collection("shop", "orders").unwrap();
        assert!(f.a.get(&at_a, &id).unwrap().is_some(), "{what}: A has it back");
    }
}

/// A member that starts asks each peer once (ADR-303), so most of those asked hold nothing it lost. One says so whatever it
/// has collected of other members' writes: those are for a pull to judge, and "beyond the horizon" would leave the replay
/// owed. C's horizon has moved past what A holds, as it can between the vector C told and the question.
#[tokio::test]
async fn a_peer_with_nothing_more_says_so_before_it_judges_the_horizon() {
    let f = fixture_with_tail(0, 0, 50);
    let backup_at = f.catch_up.replay_from(f.c.node_id(), f.a.node_id());
    let now = backup_at.hlc.wall_ms + 6 + 1_000;
    f.c.collect_garbage_at(now, kimmy_storage::RetentionPolicy::new(1, 1)).unwrap();
    let held = f.a.version_vector().unwrap();
    assert!(!f.c.can_serve_peer_holding(&held).unwrap(), "premise: out of a pull's reach");

    let (mut ours, far) = tokio::io::duplex(MAX_FRAME);
    let serving = serve_peer(&f.c, far, SECRET, BINDING, None, ServeBudgets::serving(), None);
    let asking = async {
        open_handshake(&f.a, &mut ours, SECRET, BINDING).await.unwrap();
        let ask = Message::AskEntries {
            from: backup_at.hlc,
            limit: MAX_BATCH,
            held: Some(held),
            marked: Vec::new(),
            partial: false,
        };
        write_frame(&mut ours, &ask).await.unwrap();
        let answer = read_frame(&mut ours).await;
        drop(ours);
        answer
    };
    let (_, answer) = tokio::join!(serving, asking);
    assert!(
        matches!(&answer, Ok(Message::Entries { entries, exhausted: true, .. }) if entries.is_empty()),
        "that is all: {answer:?}"
    );
}

/// A's own round with C.
async fn a_dials_c(f: &Fixture, heard: bool) -> Result<SyncOutcome, ProtocolError> {
    let (mut ours, far) = tokio::io::duplex(MAX_FRAME);
    let members = Members::default();
    let block = crate::facts::Facts { boot: vec![7; 16], ..Default::default() };
    if heard {
        members.record_peer_facts_for_test(f.a.node_id(), block.clone(), Duration::ZERO);
    }
    let serving =
        serve_peer(&f.c, far, SECRET, BINDING, None, ServeBudgets::serving(), Some(&members));
    let asking = async {
        open_handshake(&f.a, &mut ours, SECRET, BINDING).await.unwrap();
        let mut stalls = PeerStalls::new();
        stalls.set_catch_up(Some(Arc::clone(&f.catch_up)));
        stalls.set_local_facts(Some(Arc::new(block)), Some(1));
        let outcome = sync_over(&f.a, &mut ours, addr(), f.c.node_id(), None, &mut stalls).await;
        drop(ours);
        outcome
    };
    let (_, outcome) = tokio::join!(serving, asking);
    outcome
}
