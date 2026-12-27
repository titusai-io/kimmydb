//! The power is cut while an engine runs a workload of every kind of commit, on a disk that holds its database file and its
//! log, and the images that could be left are opened (`wal/tests/disk.rs` has what a cut can leave; what is kept of one file
//! says nothing of the other). Each open has to succeed, to hold every commit that a reader could have seen before the cut,
//! and to hold the rows of every table exactly as they were after its last commit.
//!
//! The last tests break a rule each and hold the first one's method to finding it.

use std::cell::{Cell, RefCell};
use std::collections::BTreeMap;
use std::path::Path;
use std::rc::Rc;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering::SeqCst};

use bson::doc;
use kimmy_core::{
    CollectionBind, CollectionId, DocId, Epoch, Hlc, IndexField, MergePolicy, NodeId, OpKind,
    OplogEntry, ProviderConfig, Stamp, VectorConfig, VectorRecord, VersionVector,
};
use redb::{Database, ReadableDatabase, ReadableTable, TableDefinition};

use super::hooks::Broken;
use super::in_a_test::{Hooks, Watch, with};
use super::open::applied_in;
use crate::capture::numbers::{self, Stored, Visit};
use crate::error::Result;
use crate::leaf_order::{MOST, Most};
use crate::purge_order::InFileOrder;
use crate::tables::{META, META_WAL_LAST_RUN, META_WAL_RUN, META_WAL_STORE};
use crate::wal::Shape;
use crate::wal::tests::disk::{DB, Disk, Image};
use crate::{Arrival, Engine, PeerWindow, RetentionPolicy, SyncOutcome, WalkScope};

/// Small enough that the workload fills the ring, and has a commit that does not fit in a frame.
const TINY: Shape = Shape { segment_bytes: 64 << 10, segments: 4, max_payload: 32 << 10 };

/// How many cuts to make along the run, or `all` for one after every call and with more images of each.
const HOW_MANY_CUTS: &str = "KIMMY_TEST_POWER_CUTS";

/// Whatever has more than one leaf is purged in the order of the file, a few leaves to a plan.
const IN_PARTS: (u64, Most) = (1, Most { leaves: 12, ..MOST });

/// Every row of every table, but for what the database file says of its log.
type Rows = BTreeMap<(u8, Vec<u8>), Vec<u8>>;

fn rows(db: &Database) -> Rows {
    struct Read(redb::ReadTransaction, Rows);
    impl Visit for Read {
        fn table<K: Stored + redb::Key + 'static, V: Stored + 'static>(
            &mut self,
            number: u8,
            table: TableDefinition<K, V>,
        ) -> Result<()> {
            let table = match self.0.open_table(table) {
                Err(redb::TableError::TableDoesNotExist(_)) => return Ok(()),
                table => table?,
            };
            for row in table.iter()? {
                let (key, value) = row?;
                let key = K::as_bytes(&key.value()).as_ref().to_vec();
                let of_the_log = [META_WAL_RUN, META_WAL_LAST_RUN, META_WAL_STORE];
                if !of_the_log.iter().any(|name| name.as_bytes() == key) {
                    self.1.insert((number, key), V::as_bytes(&value.value()).as_ref().to_vec());
                }
            }
            Ok(())
        }
    }
    let mut read = Read(db.begin_read().unwrap(), Rows::new());
    numbers::for_each(&mut read).unwrap();
    read.1
}

fn last_commit(db: &Database) -> u64 {
    match db.begin_read().unwrap().open_table(META) {
        Ok(meta) => applied_in(&meta).unwrap(),
        // A store that is new.
        Err(_) => 0,
    }
}

/// The first row in which two stores differ.
fn difference(is: &Rows, was: &Rows) -> Option<String> {
    let mut keys: Vec<_> = is.keys().chain(was.keys()).collect();
    keys.sort();
    let key = keys.into_iter().find(|key| is.get(*key) != was.get(*key))?;
    let table = numbers::name_of(key.0).unwrap();
    let (is, was) = (is.get(key), was.get(key));
    Some(format!("{table}, {}: {is:?} and not {was:?}", String::from_utf8_lossy(&key.1)))
}

/// What the store was after each commit, by number.
type History = BTreeMap<u64, Rc<Rows>>;

/// What an engine does, as its disk and its readers have it.
struct Witness {
    disk: Disk,
    history: RefCell<History>,
    /// What the last open made of the log: the last commit, and the store.
    recovered: RefCell<Option<(u64, Rc<Rows>)>>,
    /// While it is set, the syncs of the database file do nothing: up to the moment redb has opened it.
    lying: Arc<AtomicBool>,
    /// The calls before that moment.
    opened: Cell<usize>,
}

impl Watch for Witness {
    fn opened(&self) {
        self.lying.store(false, SeqCst);
        self.opened.set(self.disk.cuts() - 1);
    }

    fn recovered(&self, db: &Database) {
        let (lsn, rows) = (last_commit(db), Rc::new(rows(db)));
        *self.recovered.borrow_mut() = Some((lsn, rows));
        self.disk.acknowledge(lsn);
    }

    fn visible(&self, lsn: u64) {
        self.disk.acknowledge(lsn);
    }

    fn landed(&self, db: &Database) {
        self.history.borrow_mut().insert(last_commit(db), Rc::new(rows(db)));
    }
}

impl Witness {
    fn of(disk: Disk, history: History) -> Rc<Self> {
        Rc::new(Self {
            disk,
            history: RefCell::new(history),
            recovered: RefCell::new(None),
            lying: Arc::default(),
            opened: Cell::new(0),
        })
    }

    /// The history goes on from the commit that an open found. What the open itself wrote belongs to that commit.
    fn goes_on(&self, engine: &Engine) {
        let last = self.recovered.borrow().as_ref().expect("an open recovers").0;
        self.history.borrow_mut().split_off(&(last + 1));
        self.landed(engine.db());
    }

    fn hooks(self: &Rc<Self>, broken: Option<Broken>) -> Hooks {
        Hooks {
            shape: Some(TINY),
            disk: Some(self.disk.clone()),
            lying: Some(Arc::clone(&self.lying)),
            broken,
            watch: Some(Rc::clone(self) as Rc<dyn Watch>),
            ..Default::default()
        }
    }
}

fn file(dir: &Path) -> std::path::PathBuf {
    dir.join("kimmy.redb")
}

/// What a peer sends: writes to `shop.orders`, a delete among them, and a collection of its own.
fn from_a_peer() -> Vec<OplogEntry> {
    let dir = tempfile::tempdir().unwrap();
    let peer = Engine::open(&file(dir.path())).unwrap();
    let orders = peer.create_collection("shop", "orders").unwrap();
    for id in 100..106i64 {
        peer.insert(&orders, doc! { "_id": id, "from": "a peer", "v": id }).unwrap();
    }
    peer.delete(&orders, &DocId::Int64(101)).unwrap();
    let theirs = peer.create_collection("shop", "theirs").unwrap();
    peer.insert(&theirs, doc! { "_id": 1i64 }).unwrap();
    peer.entries_for_peer(Hlc::ZERO, 10_000, WalkScope::Background).unwrap().entries
}

fn chunk(text: &str, at: u64) -> VectorRecord {
    VectorRecord {
        source: DocId::Int64(1),
        chunk: 0,
        source_hlc: Hlc::new(at, 0),
        source_node: NodeId::from_bytes([0; 16]),
        source_epoch: Epoch::ZERO,
        source_lives: Vec::new(),
        marker: false,
        set: Hlc::new(at, 0),
        source_oldest: None,
        vector: vec![1.0, 2.0],
        text: text.into(),
        config: None,
        text_fp: None,
    }
}

/// A binding of `shop.orders` to a stage of this member's, made and written to here: a swap, as a window brings it.
fn swap(e: &Engine) {
    let stage = "orders.__stg.a1";
    let deadline = Hlc::new(crate::physical_now_ms() + 60_000, 0);
    let made = e.create_stage("shop", stage, MergePolicy::Document, deadline).unwrap();
    e.insert(&made, doc! { "_id": 1i64, "staged": true }).unwrap();
    let entries = e.entries_for_peer(Hlc::ZERO, 10_000, WalkScope::Background).unwrap().entries;
    let last = entries.last().unwrap().stamp.hlc;
    let bind = CollectionBind { db: "shop".into(), name: "orders".into(), physical: stage.into() };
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
    assert_eq!(e.resolve("shop", "orders").unwrap().meta.id, made.id, "premise: it was swapped");
}

/// An index drop, which goes to the database file with everything before it and not to the log. The build of a small collection's
/// index is a commit like others.
fn a_barrier(e: &Engine, collection: &str, index: &str) {
    let appended = e.commit_log_reading().appends.count;
    assert!(e.drop_index("shop", collection, index).unwrap());
    assert_eq!(e.commit_log_reading().appends.count, appended, "premise: it is a barrier");
}

/// Commits of every kind, with checkpoints among them.
fn every_kind_of_commit(e: &Engine, peers: &[OplogEntry]) {
    let orders = e.create_collection("shop", "orders").unwrap();
    let fields = e.create_collection_with_policy("shop", "fields", MergePolicy::Field, None);
    let fields = fields.unwrap();
    for collection in ["orders", "fields"] {
        let by_pad = vec![IndexField::ascending("pad")];
        e.create_index("shop", collection, by_pad, false, Some("by_pad".into())).unwrap();
    }
    for id in 0..6i64 {
        e.insert(&orders, doc! { "_id": id, "v": id, "pad": "x".repeat(300) }).unwrap();
        e.insert(&fields, doc! { "_id": id, "v": id }).unwrap();
    }
    e.checkpoint().unwrap();
    e.replace(&orders, &DocId::Int64(1), doc! { "_id": 1i64, "v": 10 }, false).unwrap();
    e.replace(&fields, &DocId::Int64(1), doc! { "_id": 1i64, "v": 10 }, false).unwrap();
    e.delete(&orders, &DocId::Int64(2)).unwrap();
    e.delete(&fields, &DocId::Int64(2)).unwrap();
    e.insert_many(&orders, (10..30i64).map(|id| doc! { "_id": id, "v": id }).collect()).unwrap();
    // A barrier, with commits before and after it that no checkpoint covers.
    a_barrier(e, "orders", "by_pad");
    let by_v = vec![IndexField::ascending("v")];
    e.create_index("shop", "orders", by_v, false, Some("by_v".into())).unwrap();
    let orders = e.get_collection("shop", "orders").unwrap();
    e.insert(&orders, doc! { "_id": 30i64, "v": 30 }).unwrap();
    e.apply_batch(peers).unwrap();
    let vectors = VectorConfig {
        fields: vec!["body".into()],
        provider: ProviderConfig::Byo {},
        dim: 2,
        metric: Default::default(),
        document_prefix: None,
        query_prefix: None,
        chunk: Default::default(),
    };
    e.create_collection("shop", "texts").unwrap();
    e.configure_vectors("shop", "texts", vectors).unwrap();
    let shadow = e.vector_collection("shop", "texts").unwrap().unwrap();
    e.put_vectors(&shadow, &DocId::Int64(1), &[chunk("first", 10)]).unwrap();
    e.put_vectors(&shadow, &DocId::Int64(1), &[chunk("second", 20)]).unwrap();
    e.checkpoint().unwrap();
    swap(e);
    // More than the ring holds, and one commit that no frame holds.
    let pads = e.create_collection("shop", "pads").unwrap();
    for id in 0..14i64 {
        e.insert(&pads, doc! { "_id": id, "pad": "p".repeat(20_000) }).unwrap();
    }
    e.insert(&pads, doc! { "_id": 14i64, "pad": "p".repeat(40_000) }).unwrap();
    assert!(e.drop_collection("shop", "pads").unwrap());
    e.purge_dropped_collection(pads.id).unwrap();
    let removed = e
        .collect_garbage_at(crate::physical_now_ms() + 3_600_000, RetentionPolicy::new(1, 1))
        .unwrap();
    assert!(!removed.is_empty(), "premise: retention removed something");
    e.checkpoint().unwrap();
    // The ring again, now with checkpoints.
    for id in 40..60i64 {
        e.insert(&fields, doc! { "_id": id, "pad": "f".repeat(15_000) }).unwrap();
        if id % 6 == 0 {
            e.checkpoint().unwrap();
        }
    }
    // Checkpoints on their way to the disk while others commit, and one of those a barrier.
    std::thread::scope(|scope| {
        let checkpoints = scope.spawn(|| (0..6).for_each(|_| _ = e.checkpoint().unwrap()));
        let mut id = 60i64;
        while !checkpoints.is_finished() || id < 80 {
            e.insert(&fields, doc! { "_id": id, "pad": "g".repeat(3_000) }).unwrap();
            id += 1;
            if id == 65 {
                a_barrier(e, "fields", "by_pad");
            }
            if id == 70 {
                let by_v = vec![IndexField::ascending("v")];
                e.create_index("shop", "fields", by_v, false, Some("by_v".into())).unwrap();
            }
        }
    });
    e.create_collection("spare", "c").unwrap();
    assert!(e.drop_database("spare").unwrap());
}

/// A run of a workload: what its disk was asked, and the store after each of its commits.
struct Run {
    witness: Rc<Witness>,
    /// The calls before the store was open.
    from: usize,
    format: Vec<u8>,
}

fn run(broken: Option<Broken>, workload: impl FnOnce(&Engine)) -> Run {
    let dir = tempfile::tempdir().unwrap();
    let witness = Witness::of(Disk::default(), History::new());
    let from = with(witness.hooks(broken), || {
        let engine = Engine::open(&file(dir.path())).unwrap();
        let from = witness.disk.cuts() - 1;
        witness.landed(engine.db());
        workload(&engine);
        from
    });
    let format = std::fs::read(crate::format::sidecar_path(&file(dir.path()))).unwrap();
    Run { witness, from, format }
}

/// Open what a power cut left, and what is wrong with it. `acknowledged` is the last commit that a reader saw.
fn judge(
    image: &Image,
    format: &[u8],
    acknowledged: u64,
    history: &History,
    broken: Option<Broken>,
) -> std::result::Result<Rc<Witness>, String> {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(file(dir.path()), &image[DB]).unwrap();
    std::fs::write(crate::format::sidecar_path(&file(dir.path())), format).unwrap();
    let witness = Witness::of(Disk::holding(image), history.clone());
    with(witness.hooks(broken), || {
        let engine = Engine::open(&file(dir.path())).map_err(|e| format!("refused: {e}"))?;
        let (last, rows) = witness.recovered.borrow().clone().expect("an open recovers");
        if last < acknowledged {
            return Err(format!("commit {acknowledged} was seen, and the store ends at {last}"));
        }
        let was = history.get(&last).ok_or(format!("there was no commit {last}"))?;
        if let Some(difference) = difference(&rows, was) {
            return Err(format!("after commit {last}: {difference}"));
        }
        witness.goes_on(&engine);
        engine.create_database("after").map_err(|e| format!("a write is refused: {e}"))?;
        *engine.purges.planned_as.lock() = Some(IN_PARTS);
        engine.finish_purges_now().map_err(|e| format!("no purge: {e}"))?;
        let owed = engine.owed_purges().unwrap();
        if !owed.is_empty() {
            return Err(format!("after its purge the store still owes {owed:?}"));
        }
        Ok(())
    })?;
    Ok(witness)
}

/// What was found: how many images were opened, how many of them had commits to replay, and the first thing wrong.
#[derive(Debug, Default)]
struct Found {
    images: usize,
    replayed: usize,
    wrong: Option<String>,
}

/// Cut the power along the run, and again while what the first cut left is opened, written to and closed.
fn cut(run: &Run, cuts: usize, broken: Option<Broken>) -> Found {
    let asked = std::env::var(HOW_MANY_CUTS).ok();
    let all = asked.as_ref().is_some_and(|set| set == "all");
    let cuts = asked.and_then(|set| set.parse().ok()).unwrap_or(cuts);
    let disk = &run.witness.disk;
    let history = run.witness.history.borrow();
    let step = if all { 1 } else { ((disk.cuts() - run.from) / cuts).max(1) };
    let mut found = Found::default();
    for (n, cut) in (run.from..disk.cuts()).step_by(step).enumerate() {
        let seed = cut as u64 + 1;
        let mut images = disk.shredded(cut, if all { 6 } else { 2 }, seed);
        // The process was killed: what it wrote is all there.
        images.push(disk.killed(cut).now());
        for (i, image) in images.iter().enumerate() {
            found.images += 1;
            let seen = disk.acknowledged(cut);
            let again = match judge(image, &run.format, seen, &history, broken) {
                Ok(again) => again,
                Err(e) => {
                    found.wrong = Some(format!("cut {cut}, image {i}: {e}"));
                    return found;
                }
            };
            let replayed = again.recovered.borrow().as_ref().unwrap().0;
            found.replayed += usize::from(replayed > in_the_file(image));
            if i != n % images.len() || !(all || n % 4 == 0) {
                continue;
            }
            let history = again.history.borrow();
            for second in (0..again.disk.cuts()).step_by(if all { 7 } else { 23 }) {
                let seen = seen.max(again.disk.acknowledged(second));
                for image in again.disk.shredded(second, 1, seed ^ (second as u64) << 20) {
                    found.images += 1;
                    if let Err(e) = judge(&image, &run.format, seen, &history, broken) {
                        found.wrong = Some(format!("cut {cut}, image {i}, then {second}: {e}"));
                        return found;
                    }
                }
            }
        }
    }
    found
}

/// The last commit that the database file of an image holds without its log.
fn in_the_file(image: &Image) -> u64 {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(file(dir.path()), &image[DB]).unwrap();
    #[allow(clippy::disallowed_methods)]
    let db = Database::open(file(dir.path())).unwrap();
    last_commit(&db)
}

#[test]
fn a_power_cut_anywhere_leaves_a_store_as_it_was_after_a_commit_that_no_reader_was_ahead_of() {
    let peers = from_a_peer();
    let run = run(None, |engine| every_kind_of_commit(engine, &peers));
    let found = cut(&run, 60, None);
    println!("{} calls, {found:?}", run.witness.disk.cuts() - run.from);
    assert_eq!(found.wrong, None);
    assert!(found.images > 150 && found.replayed > 30, "{found:?}");
}

/// A process is killed at any call of its last commits and of its close, so that the next one reads what is not on the disk
/// yet, and the power goes during that start. redb syncs the file as it opens it, and the engine does not rest on that: here
/// that sync does nothing.
#[test]
fn a_power_cut_after_a_kill_finds_the_store_that_the_start_went_by() {
    let run = run(None, |engine| {
        let coll = engine.create_collection("shop", "orders").unwrap();
        for id in 0..3i64 {
            engine.insert(&coll, doc! { "_id": id }).unwrap();
        }
    });
    let (disk, history) = (&run.witness.disk, run.witness.history.borrow());
    let mut images = 0;
    for cut in run.from..disk.cuts() {
        let killed = disk.killed(cut);
        let start = Witness::of(killed.clone(), history.clone());
        start.lying.store(true, SeqCst);
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(file(dir.path()), &killed.now()[DB]).unwrap();
        std::fs::write(crate::format::sidecar_path(&file(dir.path())), &run.format).unwrap();
        with(start.hooks(None), || start.goes_on(&Engine::open(&file(dir.path())).unwrap()));
        let history = start.history.borrow();
        // From the engine's first call on, which is its sync.
        let from = start.opened.get() + 1;
        assert!(!start.lying.load(SeqCst), "premise: the start came to the log");
        // Every fifth, and another fifth after the next kill.
        for second in (from + cut % 5..killed.cuts()).step_by(5) {
            for image in killed.shredded(second, 2, (cut * 1000 + second) as u64) {
                images += 1;
                let seen = disk.acknowledged(cut).max(killed.acknowledged(second));
                if let Err(e) = judge(&image, &run.format, seen, &history, None) {
                    panic!("killed at {cut}, cut at {second}: {e}");
                }
            }
        }
    }
    assert!(images > 100, "{images}");
}

/// A collection goes in the order of the file, beside writes to others and with checkpoints among its chunks: some of its
/// commits are in the log only, and some plans are of a file that the purge has changed since.
#[test]
fn a_power_cut_anywhere_in_a_planned_purge_leaves_a_store_that_goes_on_with_it() {
    let by_plan = Cell::new(0);
    let run = run(None, |e| {
        *e.purges.planned_as.lock() = Some(IN_PARTS);
        let by_v = || vec![IndexField::ascending("v")];
        for name in ["before", "orders", "after"] {
            e.create_collection("shop", name).unwrap();
            e.create_index("shop", name, by_v(), false, Some("by_v".into())).unwrap();
        }
        let orders = e.get_collection("shop", "orders").unwrap();
        let after = e.get_collection("shop", "after").unwrap();
        for from in (0..1_200i64).step_by(100) {
            let docs = (from..from + 100).map(|id| doc! { "_id": id, "v": id * 7919 % 1_200 });
            e.insert_many(&orders, docs.collect()).unwrap();
            e.insert(&after, doc! { "_id": from, "v": from }).unwrap();
        }
        e.checkpoint().unwrap();
        assert!(e.drop_collection("shop", "orders").unwrap());
        let (mut order, mut chunks) = (InFileOrder::default(), 0i64);
        loop {
            let chunk = e.purge_step(orders.id, &mut order).unwrap();
            chunks += 1;
            by_plan.set(by_plan.get() + usize::from(order.planned() > 0));
            e.replace(&after, &DocId::Int64(0), doc! { "_id": 0i64, "v": chunks }, false).unwrap();
            if chunks % 3 == 0 {
                e.checkpoint().unwrap();
            }
            if chunk.last {
                break;
            }
        }
    });
    let found = cut(&run, 60, None);
    println!(
        "{} calls, {} planned chunks, {found:?}",
        run.witness.disk.cuts() - run.from,
        by_plan.get()
    );
    assert_eq!(found.wrong, None);
    assert!(by_plan.get() >= 4 && found.images > 150 && found.replayed > 30, "{found:?}");
}

/// Commits that take the ring around more than once, with checkpoints.
fn around_the_ring(engine: &Engine) {
    let coll = engine.create_collection("shop", "orders").unwrap();
    for id in [15, 31] {
        let by = vec![IndexField::ascending("v")];
        engine.create_index("shop", "orders", by, false, Some(format!("by_{id}"))).unwrap();
    }
    for id in 0..40i64 {
        engine.insert(&coll, doc! { "_id": id, "pad": "x".repeat(12_000) }).unwrap();
        if id % 5 == 4 {
            engine.checkpoint().unwrap();
        }
        if id % 16 == 15 {
            // A barrier.
            assert!(engine.drop_index("shop", "orders", &format!("by_{id}")).unwrap());
        }
    }
}

#[test]
fn a_broken_rule_is_found() {
    let sound = run(None, around_the_ring);
    assert_eq!(cut(&sound, 60, None).wrong, None, "premise: nothing is wrong with the rules kept");
    for broken in [
        Broken::ShownFirst,
        Broken::ReleasedFirst,
        Broken::BarrierWithoutItsNumber,
        Broken::ReplayWithoutTheMark,
    ] {
        let run = run(Some(broken), around_the_ring);
        let wrong = cut(&run, 60, Some(broken)).wrong;
        println!("{broken:?}: {wrong:?}");
        assert!(wrong.is_some(), "CLAIM: {broken:?} is found");
    }
}

/// A commit that goes to the database file and not to the log.
#[test]
fn a_path_that_goes_round_the_log_is_found() {
    let run = run(None, |engine| {
        let coll = engine.create_collection("shop", "orders").unwrap();
        engine.insert(&coll, doc! { "_id": 1i64 }).unwrap();
        let db = engine.db();
        let mut txn = db.begin_write().unwrap();
        txn.open_table(META).unwrap().insert("round", [1].as_slice()).unwrap();
        txn.set_durability(redb::Durability::None).unwrap();
        txn.commit().unwrap();
        for id in 2..5i64 {
            engine.insert(&coll, doc! { "_id": id }).unwrap();
        }
    });
    let wrong = cut(&run, 60, None).wrong;
    println!("{wrong:?}");
    assert!(wrong.is_some_and(|wrong| wrong.contains("round")), "CLAIM: it is found");
}
