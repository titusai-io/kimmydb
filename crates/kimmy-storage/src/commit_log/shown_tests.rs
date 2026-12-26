//! While the append of a commit is waited for, nobody is shown the commit: no reader, stream, webhook, cursor or peer, and
//! none of them waits for whoever holds the writer (ADR-305). Asked just before the append, on another thread.

use std::cell::{Cell, RefCell};
use std::rc::Rc;
use std::sync::{Arc, mpsc};
use std::time::Duration;

use bson::doc;
use kimmy_core::{
    CollectionBind, CollectionId, DocId, Hlc, MergePolicy, OpKind, OplogEntry, Stamp, VersionVector,
};
use tokio::sync::broadcast::Receiver;

use super::hooks::Broken;
use super::in_a_test::{Hooks, Watch, with};
use crate::watch::{WatchOptions, WatchScope};
use crate::{Arrival, DurabilityClass, Engine, PeerWindow, SyncOutcome, WalkScope};

/// All that can be asked about a store, by whom.
#[derive(Clone, Debug, PartialEq)]
struct Shown {
    reads: String,
    streamed: Vec<Stamp>,
    delivered: Vec<Stamp>,
    served: Vec<Stamp>,
    positions: String,
}

fn shown(e: &Arc<Engine>) -> Shown {
    let orders = e.get_collection("shop", "orders").ok();
    let reads = orders.as_ref().map(|orders| {
        let ids = [1i64, 2, 3].map(|id| e.get(orders, &DocId::Int64(id)).unwrap());
        (orders.clone(), e.count(orders, WalkScope::Background).unwrap(), ids)
    });
    let all = WatchOptions { start_at: Some(Hlc::ZERO), ..Default::default() };
    let mut stream = e.watch(WatchScope::Cluster, all).unwrap();
    let runtime = tokio::runtime::Builder::new_current_thread().enable_time().build().unwrap();
    let streamed = runtime.block_on(async {
        let mut stamps = Vec::new();
        let more = Duration::from_millis(100);
        while let Ok(Some(event)) = tokio::time::timeout(more, stream.next(e)).await {
            if let crate::watch::ChangeEvent::Change { entry, .. } = event {
                stamps.push(entry.stamp);
            }
        }
        stamps
    });
    let stamps = |entries: Vec<kimmy_core::OplogEntry>| entries.iter().map(|e| e.stamp).collect();
    let scope = WalkScope::Background;
    Shown {
        reads: format!(
            "{reads:?} {:?} {:?}",
            e.list_collections("shop").unwrap(),
            e.resolve("shop", "orders").map(|served| served.meta).ok()
        ),
        streamed,
        delivered: stamps(e.entries_for_delivery(Hlc::ZERO, 1000, scope).unwrap().entries),
        served: stamps(e.entries_for_peer(Hlc::ZERO, 1000, scope).unwrap().entries),
        positions: format!(
            "{:?} {:?} {:?} {:?}",
            e.position_and_witnessed().unwrap(),
            e.version_vector().unwrap(),
            e.witnessed_figure().unwrap(),
            e.figure_vector().unwrap(),
        ),
    }
}

/// Asks what is shown at the first append of a write, once there is an engine to ask.
#[derive(Default)]
struct Asker {
    engine: RefCell<Option<Arc<Engine>>>,
    told: RefCell<Option<Receiver<Arc<kimmy_core::OplogEntry>>>>,
    /// What tells the cache of vectors and a collection's streams of what was buried.
    buried: RefCell<Option<Receiver<Arc<crate::Buried>>>>,
    before: RefCell<Option<Shown>>,
    appends: Cell<usize>,
    /// Whether the first commit of the write, or a notice of it, was seen at its append.
    early: Cell<bool>,
}

impl Watch for Asker {
    fn appending(&self) {
        let Some(engine) = self.engine.borrow().clone() else { return };
        let (answer, answered) = mpsc::channel();
        std::thread::spawn(move || answer.send(shown(&engine)));
        let now =
            answered.recv_timeout(Duration::from_secs(20)).expect("a reader waits for no writer");
        self.appends.set(self.appends.get() + 1);
        // What a later one finds is what the first commit left.
        if self.appends.get() > 1 {
            return;
        }
        let before = self.before.take();
        let told = self.told.borrow().as_ref().is_some_and(|told| !told.is_empty())
            || self.buried.borrow().as_ref().is_some_and(|buried| !buried.is_empty());
        if told || before.is_some_and(|before| before != now) {
            self.early.set(true);
        }
    }
}

/// Run `write` on a store with documents 1 and 2 in `shop.orders`. How many appends it made, whether one was shown early,
/// and whether what it wrote is shown after it.
fn ask(
    class: DurabilityClass,
    broken: Option<Broken>,
    write: impl FnOnce(&Engine),
) -> (usize, bool, bool) {
    let dir = tempfile::tempdir().unwrap();
    let asker = Rc::new(Asker::default());
    let watch: Rc<dyn Watch> = Rc::clone(&asker) as _;
    with(Hooks { broken, watch: Some(watch), ..Default::default() }, || {
        let engine = Arc::new(Engine::open(&dir.path().join("kimmy.redb")).unwrap());
        engine.set_durability(class, Duration::from_millis(2));
        let orders = engine.create_collection("shop", "orders").unwrap();
        engine.insert(&orders, doc! { "_id": 1i64 }).unwrap();
        engine.insert(&orders, doc! { "_id": 2i64 }).unwrap();
        let deadline = Hlc::new(crate::physical_now_ms() + 60_000, 0);
        engine.create_stage("shop", STAGE, MergePolicy::Document, deadline).unwrap();
        let before = shown(&engine);
        *asker.before.borrow_mut() = Some(before.clone());
        *asker.told.borrow_mut() = Some(engine.subscribe());
        *asker.buried.borrow_mut() = Some(engine.subscribe_buried());
        *asker.engine.borrow_mut() = Some(Arc::clone(&engine));
        write(&engine);
        *asker.engine.borrow_mut() = None;
        (asker.appends.get(), asker.early.get(), shown(&engine) != before)
    })
}

/// One document that a peer wrote.
fn of_a_peer(e: &Engine) {
    let dir = tempfile::tempdir().unwrap();
    let entries = with(Hooks::default(), || {
        let peer = Engine::open(&dir.path().join("kimmy.redb")).unwrap();
        let orders = peer
            .create_collection_with_policy("shop", "orders", MergePolicy::Document, None)
            .unwrap();
        peer.insert(&orders, doc! { "_id": 3i64 }).unwrap();
        let mut entries =
            peer.entries_for_peer(Hlc::ZERO, 100, WalkScope::Background).unwrap().entries;
        entries.split_off(entries.len() - 1)
    });
    e.apply_batch(&entries).unwrap();
}

/// The stage of `shop.orders` that [`a_swap`] binds the name to.
const STAGE: &str = "orders.__stg.a1";

/// The binding of `shop.orders` to its stage, in a window from a peer. It buries the collection that the name had.
fn a_swap(e: &Engine) {
    let entries = e.entries_for_peer(Hlc::ZERO, 1000, WalkScope::Background).unwrap().entries;
    let last = entries.last().unwrap().stamp.hlc;
    let bind = CollectionBind { db: "shop".into(), name: "orders".into(), physical: STAGE.into() };
    let bound = OplogEntry {
        stamp: Stamp::new(Hlc::new(last.wall_ms + 1, 0), e.node_id(), e.epoch()),
        kind: OpKind::BindCollection,
        collection: CollectionId::derive("shop", "orders"),
        doc_id: None,
        body: Some(bson::serialize_to_vec(&bind).unwrap()),
        meta: None,
    };
    let (mut theirs, held) = (VersionVector::default(), e.witnessed_vector().unwrap());
    theirs.observe(bound.stamp);
    let window = PeerWindow {
        scanned_to: bound.stamp.hlc,
        exhausted: true,
        passed_through: None,
        asked_partial: false,
    };
    let arrival = Arrival::Pull { held: Some(&held), vouched: &|_| false };
    let mut outcome = SyncOutcome::default();
    e.apply_peer_window_arrived_into(&theirs, Some(&held), &[bound], window, arrival, &mut outcome)
        .unwrap();
}

type Write = (&'static str, usize, fn(&Engine));

/// Each with how many commits it is. The first is the one that shows what the name says.
const WRITES: &[Write] = &[
    ("an insert", 1, |e| {
        let orders = e.get_collection("shop", "orders").unwrap();
        e.insert(&orders, doc! { "_id": 3i64 }).unwrap();
    }),
    ("a delete", 1, |e| {
        let orders = e.get_collection("shop", "orders").unwrap();
        e.delete(&orders, &DocId::Int64(1)).unwrap();
    }),
    ("a bulk", 1, |e| {
        let orders = e.get_collection("shop", "orders").unwrap();
        e.insert_many(&orders, (3..9i64).map(|id| doc! { "_id": id }).collect()).unwrap();
    }),
    ("a peer's window", 1, of_a_peer),
    ("a drop", 1, |e| assert!(e.drop_collection("shop", "orders").unwrap())),
    // The binding, and then how far the peer's window came.
    ("a swap", 2, a_swap),
    ("a collection", 1, |e| {
        e.create_collection("shop", "more").unwrap();
    }),
];

#[test]
fn nothing_is_shown_of_a_commit_whose_append_is_waited_for() {
    for class in [DurabilityClass::Durable, DurabilityClass::Coalesced] {
        for (what, commits, write) in WRITES {
            let (appends, early, after) = ask(class, None, write);
            assert_eq!(appends, *commits, "premise: {what} goes through the log");
            assert!(!early, "{class:?}: {what} was shown before its append");
            assert!(after, "{class:?}: {what} is shown once it returns");
        }
    }
}

#[test]
fn a_commit_shown_before_its_append_is_found() {
    for (what, _, write) in WRITES {
        let (_, early, _) = ask(DurabilityClass::Durable, Some(Broken::ShownFirst), write);
        assert!(early, "CLAIM: {what}");
    }
}
