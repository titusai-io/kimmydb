//! While the append of a commit is waited for, nobody is shown the commit: no reader, stream, webhook, cursor or peer, and
//! none of them waits for whoever holds the writer (ADR-305). Asked just before the append, on another thread.

use std::cell::{Cell, RefCell};
use std::rc::Rc;
use std::sync::{Arc, mpsc};
use std::time::Duration;

use bson::doc;
use kimmy_core::{DocId, Hlc, MergePolicy, Stamp};
use tokio::sync::broadcast::Receiver;

use super::hooks::Broken;
use super::in_a_test::{Hooks, Watch, with};
use crate::watch::{WatchOptions, WatchScope};
use crate::{DurabilityClass, Engine, WalkScope};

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
        reads: format!("{reads:?} {:?}", e.list_collections("shop").unwrap()),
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

/// Asks what is shown at each append, once there is an engine to ask.
#[derive(Default)]
struct Asker {
    engine: RefCell<Option<Arc<Engine>>>,
    told: RefCell<Option<Receiver<Arc<kimmy_core::OplogEntry>>>>,
    before: RefCell<Option<Shown>>,
    appends: Cell<usize>,
    /// An append at which the commit, or a notice of it, was seen.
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
        let before = self.before.replace(Some(now.clone()));
        let told = self.told.borrow().as_ref().is_some_and(|told| !told.is_empty());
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
        let before = shown(&engine);
        *asker.before.borrow_mut() = Some(before.clone());
        *asker.told.borrow_mut() = Some(engine.subscribe());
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

type Write = (&'static str, fn(&Engine));

/// Each is one commit, so that what an append finds shown is what was shown before the write.
const WRITES: &[Write] = &[
    ("an insert", |e| {
        let orders = e.get_collection("shop", "orders").unwrap();
        e.insert(&orders, doc! { "_id": 3i64 }).unwrap();
    }),
    ("a delete", |e| {
        let orders = e.get_collection("shop", "orders").unwrap();
        e.delete(&orders, &DocId::Int64(1)).unwrap();
    }),
    ("a bulk", |e| {
        let orders = e.get_collection("shop", "orders").unwrap();
        e.insert_many(&orders, (3..9i64).map(|id| doc! { "_id": id }).collect()).unwrap();
    }),
    ("a peer's window", of_a_peer),
    ("a drop", |e| assert!(e.drop_collection("shop", "orders").unwrap())),
    ("a collection", |e| {
        e.create_collection("shop", "more").unwrap();
    }),
];

#[test]
fn nothing_is_shown_of_a_commit_whose_append_is_waited_for() {
    for class in [DurabilityClass::Durable, DurabilityClass::Coalesced] {
        for (what, write) in WRITES {
            let (appends, early, after) = ask(class, None, write);
            assert_eq!(appends, 1, "premise: {what} is one commit, through the log");
            assert!(!early, "{class:?}: {what} was shown before its append");
            assert!(after, "{class:?}: {what} is shown once it returns");
        }
    }
}

#[test]
fn a_commit_shown_before_its_append_is_found() {
    for (what, write) in WRITES {
        let (_, early, _) = ask(DurabilityClass::Durable, Some(Broken::ShownFirst), write);
        assert!(early, "CLAIM: {what}");
    }
}
