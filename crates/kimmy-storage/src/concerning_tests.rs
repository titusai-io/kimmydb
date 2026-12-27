//! A worker's stream passes over what cannot concern its feature unread, and no change of a configuration, nor an entry
//! written under one (`ChangeStream::next_concerning`).

use std::time::Duration;

use bson::doc;
use kimmy_core::vector_meta::{ChunkConfig, Metric, ProviderConfig, VectorConfig};
use kimmy_core::{Hlc, OpKind, OplogEntry, ResumeToken, Stamp};

use crate::collection_names::seam;
use crate::watch::{entry_reads, replay_seam};
use crate::{
    ChangeEvent, ChangeStream, CollectionMeta, Engine, Feature, InvalidateReason, Met,
    RetentionPolicy, SnapshotProgress, WalkScope, WatchOptions, WatchScope,
};

fn engine() -> (Engine, tempfile::TempDir) {
    let dir = tempfile::tempdir().unwrap();
    (Engine::open(&dir.path().join("kimmy.redb")).unwrap(), dir)
}

fn byo() -> VectorConfig {
    VectorConfig {
        fields: vec!["title".into()],
        provider: ProviderConfig::Byo {},
        dim: 4,
        metric: Metric::Cosine,
        document_prefix: None,
        query_prefix: None,
        chunk: ChunkConfig::default(),
    }
}

fn summaries() -> kimmy_core::SummaryConfig {
    kimmy_core::SummaryConfig {
        group_by: None,
        order_by: None,
        fields: None,
        instructions: None,
        output_schema: None,
        provider: kimmy_core::SummaryProviderConfig::OpenAi {
            model: "m".into(),
            endpoint: None,
            api_key_env: "OPENAI_API_KEY".into(),
            max_output_tokens: None,
        },
        compaction: Default::default(),
    }
}

fn turn(e: &Engine, feature: Feature, name: &str, on: bool) {
    let done = match (feature, on) {
        (Feature::Vectors, true) => e.configure_vectors("app", name, byo()).map(|_| true),
        (Feature::Vectors, false) => e.disable_vectors("app", name, false),
        (Feature::Summaries, true) => e.configure_summaries("app", name, summaries()).map(|_| true),
        (Feature::Summaries, false) => e.disable_summaries("app", name, false),
    };
    assert!(done.unwrap(), "premise: it changed something");
}

fn change_of(feature: Feature) -> OpKind {
    match feature {
        Feature::Vectors => OpKind::ConfigureVectors,
        Feature::Summaries => OpKind::ConfigureSummaries,
    }
}

fn newest(e: &Engine) -> Stamp {
    e.read_oplog_from(Hlc::ZERO, 100_000, WalkScope::Background).unwrap().last().unwrap().stamp
}

/// What a stream met until it had nothing more: the entries handed over, and the last position it passed to with none
/// handed over after it.
#[derive(Default)]
struct Taken {
    entries: Vec<OplogEntry>,
    passed: Option<ResumeToken>,
}

impl Taken {
    fn kinds(&self) -> Vec<OpKind> {
        self.entries.iter().map(|entry| entry.kind).collect()
    }

    fn passed_to(&self) -> Option<Stamp> {
        self.passed.as_ref().map(ResumeToken::to_stamp)
    }
}

/// On a paused clock a wait of the stream's own ends at once, and the timeout only where nothing is left to read.
async fn drain(e: &Engine, stream: &mut ChangeStream, feature: Feature) -> Taken {
    let mut taken = Taken::default();
    while let Ok(met) =
        tokio::time::timeout(Duration::from_secs(5), stream.next_concerning(e, feature)).await
    {
        match met.expect("the stream is open") {
            Met::Event(ChangeEvent::Change { entry, .. }) => {
                taken.entries.push(entry.as_ref().clone());
                taken.passed = None;
            }
            Met::Event(other) => panic!("{other:?}"),
            Met::Passed(token) => taken.passed = Some(token),
        }
    }
    taken
}

/// A stream that has read to the end of the log with nothing configured, so that its next read moves.
async fn unused(e: &Engine, feature: Feature) -> ChangeStream {
    let mut stream = e.watch(WatchScope::Cluster, WatchOptions::wake_up(None)).unwrap();
    assert!(drain(e, &mut stream, feature).await.entries.is_empty(), "premise");
    stream
}

const BOTH: [Feature; 2] = [Feature::Vectors, Feature::Summaries];

/// With nothing configured no entry is decoded, however many come and in however many commits; the log is looked at once
/// for all that come within a rest; and the position is that of the last entry, from which a stream resumes.
#[tokio::test(start_paused = true)]
async fn with_nothing_configured_no_entry_is_read() {
    for feature in BOTH {
        let (e, _d) = engine();
        let plain = e.create_collection("app", "plain").unwrap();
        let mut stream = unused(&e, feature).await;
        let decoded = entry_reads::on_this_thread();
        let reads = replay_seam::READS.with(std::cell::Cell::get);
        for i in 0..100 {
            e.insert(&plain, doc! { "_id": i }).unwrap();
        }
        let first = stream.next_concerning(&e, feature).await;
        assert!(matches!(first, Some(Met::Passed(_))), "{first:?}");
        for i in 0..20 {
            let docs = (0..100).map(|n| doc! { "_id": 1_000 + i * 100 + n }).collect();
            e.insert_many(&plain, docs).unwrap();
            // Woken by each of these commits, and still resting.
            let resting =
                tokio::time::timeout(Duration::from_millis(1), stream.next_concerning(&e, feature));
            assert!(resting.await.is_err());
        }
        let taken = drain(&e, &mut stream, feature).await;
        assert!(taken.entries.is_empty());
        assert_eq!(entry_reads::on_this_thread() - decoded, 0, "{feature:?}");
        let reads = replay_seam::READS.with(std::cell::Cell::get) - reads;
        assert!(reads <= 4, "{reads} reads for two moves and what follows them");
        assert_eq!(taken.passed_to(), Some(newest(&e)));

        // The same position as a stream that reads everything is at.
        let mut resumed =
            e.watch(WatchScope::Cluster, WatchOptions::wake_up(taken.passed)).unwrap();
        e.insert(&plain, doc! { "_id": "after" }).unwrap();
        let Some(ChangeEvent::Change { entry, .. }) = resumed.next(&e).await else {
            panic!("the entry after the position");
        };
        assert_eq!(entry.stamp, newest(&e));
    }
}

/// **The order of the question and the snapshot.** The feature is turned on, and a document written under it, at each
/// place in a read where they could slip through: before the read's snapshot, and after it.
#[tokio::test(start_paused = true)]
async fn a_configuration_made_during_a_move_is_not_moved_over() {
    for feature in BOTH {
        for before in [true, false] {
            let (e, _d) = engine();
            let docs = e.create_collection("app", "docs").unwrap();
            let mut stream = unused(&e, feature).await;
            e.insert(&docs, doc! { "_id": "early" }).unwrap();
            let on = move |e: &Engine| {
                turn(e, feature, "docs", true);
                let docs = e.get_collection("app", "docs").unwrap();
                e.insert(&docs, doc! { "_id": "under" }).unwrap();
            };
            // The first seam is of a snapshot's opening and has no engine to hand over: the test's outlives it.
            let shared = std::rc::Rc::new(e);
            if before {
                let e = std::rc::Rc::clone(&shared);
                seam::between_the_count_and_the_snapshot(move || on(&e));
            } else {
                replay_seam::after_the_snapshot(on);
            }
            let taken = drain(&shared, &mut stream, feature).await;
            let mut handed = taken.entries.iter();
            let change = handed.position(|entry| entry.kind == change_of(feature));
            assert!(change.is_some(), "{feature:?}, {before}: {:?}", taken.kinds());
            assert!(
                handed.any(|entry| entry.kind == OpKind::Insert && entry.collection == docs.id),
                "the document written under it, {feature:?}, {before}: {:?}",
                taken.kinds()
            );
        }
    }
}

/// Turned on and off again between two looks, or during one, or on and dropped: nothing is configured when the stream
/// asks, and the changes are handed over all the same.
#[tokio::test(start_paused = true)]
async fn a_configuration_turned_off_again_before_the_next_look_is_handed_over() {
    for feature in BOTH {
        for during in [false, true] {
            let (e, _d) = engine();
            for name in ["docs", "gone"] {
                e.create_collection("app", name).unwrap();
            }
            let mut stream = unused(&e, feature).await;
            let flicker = move |e: &Engine| {
                turn(e, feature, "docs", true);
                turn(e, feature, "docs", false);
                turn(e, feature, "gone", true);
                e.drop_collection("app", "gone").unwrap();
            };
            if during {
                // The read that reaches the end of the log by its entries, a creation having moved the count.
                e.create_collection("app", "other").unwrap();
                replay_seam::after_the_snapshot(flicker);
            } else {
                flicker(&e);
            }
            let kinds = drain(&e, &mut stream, feature).await.kinds();
            let changes = kinds.iter().filter(|kind| **kind == change_of(feature)).count();
            assert_eq!(changes, 3, "{feature:?}, {during}: {kinds:?}");
            let drops = kinds.iter().filter(|kind| **kind == OpKind::DropCollection).count();
            assert_eq!(drops > 0, feature == Feature::Summaries, "{kinds:?}");
        }
    }
}

/// With one collection configured the others' entries are passed over by the head of their rows, across batches, and
/// each of its own is handed over, in order.
#[tokio::test(start_paused = true)]
async fn beside_a_configured_collection_only_its_own_entries_are_read() {
    for feature in BOTH {
        let (e, _d) = engine();
        let plain = e.create_collection("app", "plain").unwrap();
        let docs = e.create_collection("app", "docs").unwrap();
        turn(&e, feature, "docs", true);
        let docs = e.get_collection("app", &docs.name).unwrap();
        let mut stream = e.watch(WatchScope::Cluster, WatchOptions::wake_up(None)).unwrap();
        let decoded = entry_reads::on_this_thread();
        for i in 0..5i64 {
            let many = (0..700).map(|n| doc! { "_id": i * 1_000 + n }).collect();
            e.insert_many(&plain, many).unwrap();
            e.insert(&docs, doc! { "_id": i }).unwrap();
        }
        let taken = drain(&e, &mut stream, feature).await;
        assert!(taken.entries.iter().all(|entry| entry.collection == docs.id));
        let ids: Vec<_> = taken.entries.iter().filter_map(|entry| entry.doc_id.clone()).collect();
        assert_eq!(ids, (0..5).map(kimmy_core::DocId::Int64).collect::<Vec<_>>());
        assert_eq!(entry_reads::on_this_thread() - decoded, 5);
        assert_eq!(taken.passed, None, "the last entry is its own");

        e.insert(&plain, doc! { "_id": "last" }).unwrap();
        assert_eq!(drain(&e, &mut stream, feature).await.passed_to(), Some(newest(&e)));
    }
}

/// A removal by retention ahead of the position ends the stream, as it ends one that reads everything.
#[tokio::test(start_paused = true)]
async fn retention_ahead_of_an_unread_position_ends_the_stream() {
    let (e, _d) = engine();
    let plain = e.create_collection("app", "plain").unwrap();
    let mut stream = unused(&e, Feature::Vectors).await;
    for i in 0..10 {
        e.insert(&plain, doc! { "_id": i }).unwrap();
    }
    let later = crate::engine::physical_now_ms() + 1_000_000_000;
    e.collect_garbage_at(later, RetentionPolicy::new(0, 0)).unwrap();
    let met = stream.next_concerning(&e, Feature::Vectors).await;
    assert!(
        matches!(
            met,
            Some(Met::Event(ChangeEvent::Invalidate { reason: InvalidateReason::ConsumerLagged }))
        ),
        "{met:?}"
    );
}

/// What a peer configured reaches a stream that has been passing everything over, by entries and by a snapshot, with
/// every entry of the collection that the member took after it.
#[tokio::test(start_paused = true)]
async fn a_configuration_from_a_peer_is_handed_over() {
    for feature in BOTH {
        for by_snapshot in [false, true] {
            let ((a, _da), (b, _db)) = (engine(), engine());
            let docs = a.create_collection("app", "docs").unwrap();
            a.insert(&docs, doc! { "_id": 1 }).unwrap();
            turn(&a, feature, "docs", true);
            a.insert(&docs, doc! { "_id": 2 }).unwrap();

            let plain = b.create_collection("app", "plain").unwrap();
            let mut stream = unused(&b, feature).await;
            let mut whole = b.watch(WatchScope::Cluster, WatchOptions::wake_up(None)).unwrap();
            b.insert(&plain, doc! { "_id": 1 }).unwrap();
            if by_snapshot {
                let mut progress = SnapshotProgress::whole_database();
                while !progress.is_complete() {
                    let page =
                        a.snapshot_page(progress.after().cloned(), progress.scope()).unwrap();
                    b.apply_snapshot_page(a.node_id(), &mut progress, &page).unwrap();
                }
            } else {
                let log = a.read_oplog_from(Hlc::ZERO, 1_000, WalkScope::Background).unwrap();
                b.apply_batch(&log).unwrap();
            }
            let docs: CollectionMeta = b.get_collection("app", "docs").unwrap();
            assert!(b.may_concern(docs.id, feature), "premise: it is configured here");

            let taken = drain(&b, &mut stream, feature).await;
            let mut owed = Vec::new();
            while let Ok(Some(ChangeEvent::Change { entry, .. })) =
                tokio::time::timeout(Duration::from_secs(5), whole.next(&b)).await
            {
                if entry.collection == docs.id {
                    owed.push(entry.stamp);
                }
            }
            assert!(!owed.is_empty(), "premise");
            let handed: Vec<_> = taken
                .entries
                .iter()
                .filter(|entry| entry.collection == docs.id)
                .map(|entry| entry.stamp)
                .collect();
            assert_eq!(handed, owed, "{feature:?}, by a snapshot: {by_snapshot}");
        }
    }
}

/// Random writes, changes, drops and looks. Beside a stream that reads everything, the worker's is handed every change
/// of a configuration, and every entry written under one that still stood when it looked.
#[tokio::test(start_paused = true)]
async fn whatever_the_order_nothing_the_worker_needs_is_passed_over() {
    for seed in 1..=6u64 {
        let feature = BOTH[(seed % 2) as usize];
        let (e, _d) = engine();
        let names = ["a", "b", "c"];
        for name in names {
            e.create_collection("app", name).unwrap();
        }
        let mut stream = unused(&e, feature).await;
        let mut state = seed.wrapping_mul(0x9E37_79B9_7F4A_7C15);
        let mut random = |below: u64| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state % below
        };
        let mut on = [false; 3];
        // The stamp owed, and of which collection where turning it off ends the debt.
        let mut owed: Vec<(Stamp, Option<usize>)> = Vec::new();
        for step in 0..120i64 {
            let which = random(3) as usize;
            match random(12) {
                0 if !on[which] => {
                    turn(&e, feature, names[which], true);
                    on[which] = true;
                    let change = newest(&e);
                    owed.push((change, None));
                }
                1 | 2 if on[which] => {
                    turn(&e, feature, names[which], false);
                    on[which] = false;
                    owed.retain(|(_, of)| *of != Some(which));
                    owed.push((newest(&e), None));
                }
                3 => {
                    let taken = drain(&e, &mut stream, feature).await;
                    for (stamp, _) in owed.drain(..) {
                        assert!(
                            taken.entries.iter().any(|entry| entry.stamp == stamp),
                            "seed {seed}, step {step}: {stamp:?} was passed over"
                        );
                    }
                }
                _ => {
                    let coll = e.get_collection("app", names[which]).unwrap();
                    e.insert(&coll, doc! { "_id": step }).unwrap();
                    if on[which] {
                        owed.push((newest(&e), Some(which)));
                    }
                }
            }
        }
    }
}

/// A peer's change is applied in one commit and its entry is appended in the next. A stream that reads between the two
/// is handed the entry all the same, also when it reads again while the change is still being applied.
#[test]
fn a_peers_turn_off_read_between_its_two_commits_is_handed_over() {
    turn_off_read_between(false);
    turn_off_read_between(true);
}

fn turn_off_read_between(while_it_is_applied: bool) {
    // Not for summaries: their collection stands after the turn-off, and the stream goes by the rows.
    let feature = Feature::Vectors;
    let rt = std::rc::Rc::new(
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .start_paused(true)
            .build()
            .unwrap(),
    );
    let ((a, _da), (b, _db)) = (engine(), engine());
    let b = std::rc::Rc::new(b);
    a.create_collection("app", "docs").unwrap();
    turn(&a, feature, "docs", true);
    turn(&a, feature, "docs", false);
    let log = a.read_oplog_from(Hlc::ZERO, 1_000, WalkScope::Background).unwrap();
    let (off, before) = log.split_last().unwrap();
    assert_eq!(off.kind, change_of(feature));
    b.apply_batch(before).unwrap();
    let stream =
        std::rc::Rc::new(std::cell::RefCell::new(rt.block_on(unused_from_start(&b, feature))));
    let told = std::rc::Rc::new(std::cell::Cell::new(false));
    let stamp = off.stamp;
    let read = {
        let (b, stream, rt, told) = (b.clone(), stream.clone(), rt.clone(), told.clone());
        move || {
            let taken = rt.block_on(drain(&b, &mut stream.borrow_mut(), feature));
            told.set(told.get() || taken.entries.iter().any(|entry| entry.stamp == stamp));
        }
    };
    use crate::sync::race_hooks::{Race, at};
    let (again, last) = (read.clone(), read.clone());
    at(Race::DdlAppend, move || {
        read();
        if while_it_is_applied {
            at(Race::DdlPublished, again);
        }
    });
    b.apply_batch(std::slice::from_ref(off)).unwrap();
    assert_eq!(newest(&b), off.stamp, "premise: its entry is in the log");
    assert!(while_it_is_applied || !told.get(), "premise: nothing read it yet");
    last();
    assert!(told.get(), "the turn-off was passed over, while_it_is_applied {while_it_is_applied}");
}

async fn unused_from_start(e: &Engine, feature: Feature) -> ChangeStream {
    let mut stream = e.watch(WatchScope::Cluster, WatchOptions::wake_up(None)).unwrap();
    drain(e, &mut stream, feature).await;
    stream
}
