//! A run of a peer's entries over tables held open is the same run over a set of tables of each entry's own (ADR-302).
//!
//! Two members that are copies of one store take the same random windows, one with the run's tables shared and one with
//! a set opened and closed for every entry (`sync::run_hooks`), and after each window every table the apply of these
//! entries reaches, every published event and every answer is compared byte for byte. A third takes the entries one to
//! a batch, and holds the same data at the end.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use bson::{Bson, Document, doc};
use kimmy_core::merge_state::{MergeState, WriterId};
use kimmy_core::{
    CollectionId, DocId, Epoch, Hlc, IndexField, MergePolicy, NodeId, OpKind, OplogEntry, Stamp,
    VersionVector,
};
use redb::{ReadableDatabase, ReadableTable};
use tokio::sync::broadcast::Receiver;

use crate::codec::FreshInsert;
use crate::digest_probe::{ScanBudget, SelfCheck};
use crate::docs::{applied_without_a_join, joining_every_entry};
use crate::engine::Position;
use crate::sync::run_hooks;
use crate::{Engine, StorageError, SyncOutcome, WalkScope, WriterHolder, tables};

/// SplitMix64: a case is its seed.
struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    fn below(&mut self, n: usize) -> usize {
        (self.next() % n as u64) as usize
    }

    fn one_in(&mut self, n: usize) -> bool {
        self.below(n) == 0
    }

    fn shuffle<T>(&mut self, items: &mut [T]) {
        for i in (1..items.len()).rev() {
            items.swap(i, self.below(i + 1));
        }
    }
}

const DB: &str = "app";
/// The collection the entries are for, one that is dropped part-way, and one the receivers never hear of.
const KEPT: &str = "kept";
const DROPPED: &str = "dropped";
const UNKNOWN: &str = "unknown";
/// Few ids, so that one is written again and again.
const IDS: usize = 20;

fn open(dir: &Path, name: &str) -> Engine {
    Engine::open(&dir.join(name)).unwrap()
}

fn everything(from: &Engine) -> Vec<OplogEntry> {
    from.entries_for_peer(Hlc::ZERO, 100_000, WalkScope::Background).unwrap().entries
}

/// A document of `id`: `u` is under a unique index and drawn from few values, `a` and `b` are both arrays now and then,
/// which the compound index over them cannot key, and `t` is an array now and then, which makes its index multikey.
fn document(rng: &mut Rng, id: i64) -> Document {
    let mut doc = doc! { "_id": id, "n": rng.below(1000) as i64 };
    if !rng.one_in(3) {
        doc.insert("u", rng.below(12) as i64);
    }
    if rng.one_in(4) {
        doc.insert("a", vec![1, rng.below(5) as i32]);
        doc.insert("b", vec![2, rng.below(5) as i32]);
    } else {
        doc.insert("a", rng.below(5) as i32);
        doc.insert("b", rng.below(5) as i32);
    }
    if rng.one_in(8) {
        doc.insert("t", vec!["x", "y"]);
    } else {
        doc.insert("t", "z");
    }
    doc
}

/// What the receivers take.
struct Feed {
    /// The creations of the two collections and the indexes of the first.
    schema: Vec<OplogEntry>,
    /// The writes of three members that heard each other now and then, by stamp, with the loss records they minted.
    writes: Vec<OplogEntry>,
    /// An index made on a standing collection, and the drop of the other.
    late: Vec<OplogEntry>,
    /// The collection no receiver has: a batch stops at a write to it.
    unknown: CollectionId,
}

fn feed(rng: &mut Rng, policy: MergePolicy, dir: &Path) -> Feed {
    let writers: Vec<Engine> = (0..3).map(|n| open(dir, &format!("writer-{n}.redb"))).collect();
    let schema = open(dir, "schema.redb");
    for name in [KEPT, DROPPED] {
        schema.create_collection_with_policy(DB, name, policy, None).unwrap();
    }
    let made = everything(&schema);
    writers.iter().for_each(|w| {
        w.apply_batch(&made).unwrap();
    });
    // No writer holds the indexes: a member refuses its own client's conflict, and takes a peer's.
    for (fields, unique) in [(vec!["u"], true), (vec!["a", "b"], false), (vec!["t"], false)] {
        let fields = fields.into_iter().map(IndexField::ascending).collect();
        schema.create_index(DB, KEPT, fields, unique, None).unwrap();
    }
    let up_to_here = everything(&schema);

    let unknown = writers[0].create_collection_with_policy(DB, UNKNOWN, policy, None).unwrap().id;
    for _ in 0..260 {
        let at = rng.below(writers.len());
        if rng.one_in(12) {
            let from = everything(&writers[(at + 1) % writers.len()]);
            let from: Vec<_> = from.into_iter().filter(|e| !e.kind.is_ddl()).collect();
            // A writer without the third collection stops at an entry of it, and has what came before.
            writers[at].apply_batch(&from).unwrap();
            continue;
        }
        let name = match rng.below(20) {
            0 if at == 0 => UNKNOWN,
            1..=5 => DROPPED,
            _ => KEPT,
        };
        let coll = writers[at].get_collection(DB, name).unwrap();
        let id = rng.below(IDS) as i64;
        let doc = document(rng, id);
        let held = writers[at].get(&coll, &DocId::Int64(id)).unwrap();
        match held {
            None => {
                writers[at].insert(&coll, doc).unwrap();
            }
            Some(_) if rng.one_in(3) => {
                writers[at].delete(&coll, &DocId::Int64(id)).unwrap();
            }
            Some(_) => {
                writers[at].replace(&coll, &DocId::Int64(id), doc, false).unwrap();
            }
        }
    }
    let writes: BTreeMap<Stamp, OplogEntry> = writers
        .iter()
        .flat_map(everything)
        .filter(|e| e.kind.is_document() || e.kind.is_loss_record())
        .map(|e| (e.stamp, e))
        .collect();

    // Made knowing of every write, so both sort above them.
    writes.keys().for_each(|stamp| schema.advance_clock_past(stamp));
    schema.create_index(DB, KEPT, vec![IndexField::ascending("n")], false, None).unwrap();
    schema.drop_collection(DB, DROPPED).unwrap();
    let late = everything(&schema).into_iter().filter(|e| !up_to_here.contains(e)).collect();
    Feed { schema: up_to_here, writes: writes.into_values().collect(), late, unknown }
}

/// One batch and how it arrives.
#[derive(Clone)]
struct Window {
    entries: Vec<OplogEntry>,
    /// The vector the peer introduced it with; none for a batch with no window.
    introduced: Option<VersionVector>,
}

impl Window {
    /// What the window did. How long it waited for the writer is a time and no result, so it is left out.
    fn apply(&self, to: &Engine) -> SyncOutcome {
        let outcome = match &self.introduced {
            None => to.apply_batch(&self.entries).unwrap(),
            Some(theirs) => {
                let end = self.entries.last().map_or(Hlc::ZERO, |e| e.stamp.hlc);
                to.apply_peer_batch(theirs, &self.entries, end, false).unwrap()
            }
        };
        SyncOutcome { writer_wait: Default::default(), ..outcome }
    }
}

fn vector_of<'a>(entries: impl Iterator<Item = &'a OplogEntry>) -> VersionVector {
    let mut vector = VersionVector::new();
    entries.for_each(|e| vector.observe(e.stamp));
    vector
}

/// The writes cut into windows: near stamp order or in none, with older entries among them, entries twice in one window,
/// the late schema in the middle of runs, windows that arrive twice, and windows introduced below what they carry.
fn windows(rng: &mut Rng, feed: &Feed) -> Vec<Window> {
    let whole = vector_of(feed.writes.iter().chain(&feed.late));
    let mut writes = feed.writes.clone();
    if rng.one_in(3) {
        rng.shuffle(&mut writes);
    } else {
        for _ in 0..writes.len() / 4 {
            let at = rng.below(writes.len() - 1);
            writes.swap(at, at + 1);
        }
    }
    for entry in &feed.late {
        let at = writes.len() / 3 + rng.below(writes.len() / 3);
        writes.insert(at, entry.clone());
    }
    let mut windows = Vec::new();
    let mut rest = writes.as_slice();
    while !rest.is_empty() {
        let (head, tail) = rest.split_at((1 + rng.below(90)).min(rest.len()));
        rest = tail;
        let mut entries = head.to_vec();
        for _ in 0..rng.below(8) {
            let again = writes[rng.below(writes.len() - tail.len())].clone();
            entries.insert(rng.below(entries.len() + 1), again);
        }
        let introduced = match rng.below(4) {
            0 => None,
            1 => Some(vector_of(entries[..entries.len().div_ceil(2)].iter())),
            _ => Some(whole.clone()),
        };
        let window = Window { entries, introduced };
        if rng.one_in(3) {
            windows.push(window.clone());
        }
        windows.push(window);
    }
    // And everything but the writes a member stops at once more, in stamp order, so that what a window left is taken.
    let mut all: Vec<OplogEntry> = feed
        .writes
        .iter()
        .filter(|e| e.collection != feed.unknown)
        .chain(&feed.late)
        .cloned()
        .collect();
    all.sort_by_key(|e| e.stamp);
    windows.push(Window { entries: all, introduced: Some(whole) });
    windows
}

/// A store to copy: a member with the schema, a write and a delete of its own far above every other stamp, so that its
/// clock, and every stamp it mints from there on, is the same in every copy; and some of the writes held as state.
fn template(rng: &mut Rng, feed: &Feed, dir: &Path) -> (PathBuf, Hlc) {
    let path = dir.join("template.redb");
    let member = Engine::open(&path).unwrap();
    member.apply_batch(&feed.schema).unwrap();
    let kept = member.get_collection(DB, KEPT).unwrap();
    let ahead = Hlc::new(crate::physical_now_ms() + 3_600_000, 0);
    member.advance_clock_past(&Stamp::new(ahead, member.node_id(), member.epoch()));
    member.insert(&kept, doc! { "_id": 0_i64, "u": 3_i64 }).unwrap();
    member.insert(&kept, doc! { "_id": 1_i64, "u": 4_i64 }).unwrap();
    member.delete(&kept, &DocId::Int64(1)).unwrap();
    let txn = member.begin_write(WriterHolder::Replication).unwrap();
    for entry in feed.writes.iter().filter(|e| e.collection == kept.id && e.kind.is_document()) {
        if rng.one_in(6) {
            member.apply_remote_in_txn(&txn, &kept, entry, Position::Hold).unwrap();
        }
    }
    txn.commit().unwrap();
    (path, ahead)
}

/// A copy of the template, open, with what it publishes.
struct Member {
    engine: Engine,
    events: Receiver<Arc<OplogEntry>>,
}

impl Member {
    /// Every copy's clock is put past `ahead`, which an open may have read back from the log short of.
    fn copy_of((template, ahead): &(PathBuf, Hlc), name: &str) -> Self {
        let path = template.with_file_name(name);
        std::fs::copy(template, &path).unwrap();
        std::fs::copy(crate::format::sidecar_path(template), crate::format::sidecar_path(&path))
            .unwrap();
        let engine = Engine::open(&path).unwrap();
        let ahead = Hlc::new(ahead.wall_ms + 1000, 0);
        engine.advance_clock_past(&Stamp::new(ahead, engine.node_id(), engine.epoch()));
        let events = engine.subscribe();
        Self { engine, events }
    }

    fn published(&mut self) -> Vec<OplogEntry> {
        std::iter::from_fn(|| match self.events.try_recv() {
            Ok(entry) => Some((*entry).clone()),
            Err(tokio::sync::broadcast::error::TryRecvError::Empty) => None,
            Err(e) => panic!("the test lost events: {e}"),
        })
        .collect()
    }
}

/// Every row of the tables an entry's apply reaches, by table.
fn rows(engine: &Engine) -> BTreeMap<&'static str, Vec<String>> {
    let txn = engine.db().begin_read().unwrap();
    let mut held = BTreeMap::new();
    macro_rules! dump {
        ($($table:ident),+ $(,)?) => {$(
            let table = txn.open_table(tables::$table).unwrap();
            let rows = table.iter().unwrap().map(|row| {
                let (key, value) = row.unwrap();
                format!("{:?} => {:?}", key.value(), value.value())
            });
            // The number of the commit and the run of the log are of the store and not of what was applied.
            let rows = rows.filter(|row| !row.starts_with("\"wal_"));
            held.insert(stringify!($table), rows.collect());
        )+};
    }
    dump!(
        COLLECTIONS,
        DOCS,
        INDEX_ENTRIES,
        LIVE_COUNTS,
        LIVE_COUNTS_THROUGH,
        LIVE_DIGESTS,
        LIVE_DIGESTS_THROUGH,
        LOSS_PENDING,
        META,
        MISSING_THROUGH,
        OPLOG,
        OPLOG_ARRIVAL,
        OPLOG_ARRIVAL_SEQ,
        OPLOG_FIGURE,
        OPLOG_HELD,
        OPLOG_UNAPPLIED,
        OPLOG_VERSIONS,
        OPLOG_WITNESSED,
        UNIQUE_VIOLATIONS,
    );
    held
}

fn assert_same_rows(
    left: &BTreeMap<&'static str, Vec<String>>,
    right: &BTreeMap<&'static str, Vec<String>>,
    what: &str,
) {
    assert_eq!(left.keys().collect::<Vec<_>>(), right.keys().collect::<Vec<_>>());
    for (table, rows) in left {
        let other = &right[table];
        let first = rows.iter().zip(other).position(|(a, b)| a != b);
        assert!(
            rows == other,
            "{what}: {table} differs: {} rows and {}, first at {first:?}:\n  {:?}\n  {:?}",
            rows.len(),
            other.len(),
            first.map(|at| &rows[at]),
            first.map(|at| &other[at]),
        );
    }
}

fn assert_exact_digest(engine: &Engine, what: &str) {
    let kept = engine.get_collection(DB, KEPT).unwrap();
    let check = engine.verify_digest_row(kept.id, ScanBudget::self_check()).unwrap();
    assert_eq!(check, SelfCheck::Exact, "{what}: the digest row");
}

/// The mark of the live counts names the log's end, so the next open does not count again.
fn assert_marked_as_counted(engine: &Engine, what: &str) {
    let txn = engine.db().begin_read().unwrap();
    assert!(crate::live_count::counts_are_current(&txn).unwrap(), "{what}: the counts' mark");
}

/// What holds for a member however its entries were cut into batches: its rows, without what it minted itself and
/// where the entries lie. A collection's mark is minted too, and says whether an entry was covered before the batch that
/// brought it.
fn data(engine: &Engine) -> BTreeMap<&'static str, Vec<String>> {
    let mut held = rows(engine);
    for table in [
        "COLLECTIONS",
        "LIVE_COUNTS_THROUGH",
        "LIVE_DIGESTS_THROUGH",
        "META",
        "OPLOG",
        "OPLOG_ARRIVAL",
        "OPLOG_ARRIVAL_SEQ",
        "OPLOG_FIGURE",
        "OPLOG_VERSIONS",
        "OPLOG_WITNESSED",
        "UNIQUE_VIOLATIONS",
    ] {
        held.remove(table);
    }
    let own = engine.origin();
    let txn = engine.db().begin_read().unwrap();
    let oplog = txn.open_table(tables::OPLOG).unwrap();
    let arrival = txn.open_table(tables::OPLOG_ARRIVAL).unwrap();
    let theirs = arrival.iter().unwrap().filter_map(|row| {
        let key = row.unwrap().1;
        let raw = oplog.get(key.value()).unwrap().expect("an arrival names an entry");
        let entry = crate::codec::decode_oplog_entry(key.value(), raw.value()).unwrap();
        (entry.stamp.origin() != own).then(|| format!("{entry:?}"))
    });
    held.insert("the log, by arrival", theirs.collect());
    let collections = engine.list_collections(DB).unwrap().into_iter().map(|mut coll| {
        coll.mark = Default::default();
        format!("{coll:?}")
    });
    held.insert("the collections", collections.collect());
    let versions = engine.version_vector().unwrap();
    let versions = versions.iter().filter(|(origin, _)| *origin != own);
    held.insert("the versions", versions.map(|v| format!("{v:?}")).collect());
    held
}

/// What the cases of one policy covered, so that none passes by meeting nothing.
#[derive(Debug, Default)]
struct Met {
    applied: usize,
    superseded: usize,
    deferred: usize,
    ddl: usize,
    stopped: usize,
    violations: u64,
    unkeyed: u64,
    released: u64,
    unapplied: usize,
    tombstones: usize,
    own_losses: usize,
    multikey: usize,
    new_documents: usize,
}

fn run_a_case(seed: u64, policy: MergePolicy, met: &mut Met) {
    let mut rng = Rng(seed);
    let dir = tempfile::tempdir().unwrap();
    let feed = feed(&mut rng, policy, dir.path());
    let template = template(&mut rng, &feed, dir.path());
    let mut shared = Member::copy_of(&template, "shared.redb");
    let mut each = Member::copy_of(&template, "each.redb");
    // The reference of what a new document's entry does without a join (ADR-312).
    let mut joins = Member::copy_of(&template, "joins.redb");
    // A commit for every entry, so not in every case.
    let singles = seed.is_multiple_of(3).then(|| Member::copy_of(&template, "singles.redb"));
    let own = shared.engine.origin();
    assert_eq!(own, each.engine.origin(), "premise: the copies are one member");

    for (n, window) in windows(&mut rng, &feed).iter().enumerate() {
        let what = format!("{policy:?}, seed {seed}, window {n}");
        let before = applied_without_a_join();
        let taken = window.apply(&shared.engine);
        met.new_documents += applied_without_a_join() - before;
        let expected = run_hooks::each_entry_its_own_tables(|| window.apply(&each.engine));
        assert_eq!(taken, expected, "{what}: the outcome");
        assert_same_rows(&rows(&shared.engine), &rows(&each.engine), &what);
        let published = shared.published();
        assert_eq!(published, each.published(), "{what}: the published events");
        if policy == MergePolicy::Field {
            let before = applied_without_a_join();
            let joined = joining_every_entry(|| window.apply(&joins.engine));
            assert_eq!(applied_without_a_join(), before, "premise: this member joins every entry");
            assert_eq!(taken, joined, "{what}: the outcome of a join of every entry");
            let what = format!("{what}, a join of every entry");
            assert_same_rows(&rows(&shared.engine), &rows(&joins.engine), &what);
            assert_eq!(published, joins.published(), "{what}: the published events");
        }
        assert_exact_digest(&shared.engine, &what);
        assert_marked_as_counted(&shared.engine, &what);

        met.applied += taken.applied;
        met.superseded += taken.superseded;
        met.deferred += taken.deferred;
        met.ddl += taken.ddl;
        met.stopped += taken.unknown_collection;
        met.own_losses += published
            .iter()
            .filter(|e| e.kind == OpKind::LossRecord && e.stamp.origin() == own)
            .count();

        if let Some(singles) = &singles {
            for entry in &window.entries {
                let one =
                    Window { entries: vec![entry.clone()], introduced: window.introduced.clone() };
                if one.apply(&singles.engine).unknown_collection > 0 {
                    break;
                }
            }
        }
    }
    let (shared, each) = (shared.engine, each.engine);
    assert_eq!(shared.unique_violations(), each.unique_violations());
    assert_eq!(shared.unkeyed_writes(), each.unkeyed_writes());
    assert_eq!(shared.held_marks_released(), each.held_marks_released());
    if let Some(singles) = singles {
        assert_same_rows(
            &data(&shared),
            &data(&singles.engine),
            &format!("{policy:?}, seed {seed}, one entry to a batch"),
        );
    }
    met.violations += shared.unique_violations();
    met.unkeyed += shared.unkeyed_writes();
    met.released += shared.held_marks_released();
    let held = rows(&shared);
    met.unapplied += held["OPLOG_UNAPPLIED"].len();
    let kept = shared.get_collection(DB, KEPT).unwrap();
    let has_an_array = |id: usize| {
        let doc = shared.get(&kept, &DocId::Int64(id as i64)).unwrap();
        doc.is_some_and(|doc| doc.get_array("t").is_ok())
    };
    if (0..IDS).any(has_an_array) {
        let index = kept.indexes.iter().find(|i| i.fields[0].path == "t").unwrap();
        assert!(index.multikey, "{policy:?}, seed {seed}: the index holds an array and says not");
        met.multikey += 1;
    }
    met.tombstones += (0..IDS as i64)
        .filter(|id| {
            shared.get(&kept, &DocId::Int64(*id)).unwrap().is_none()
                && feed.writes.iter().any(|e| {
                    e.collection == kept.id && e.doc_id.as_ref() == Some(&DocId::Int64(*id))
                })
        })
        .count();
}

const SEEDS: u64 = 6;

#[test]
fn a_run_over_shared_tables_is_the_run_entry_by_entry() {
    let mut met = Met::default();
    for seed in 0..SEEDS {
        run_a_case(seed, MergePolicy::Document, &mut met);
    }
    assert!(
        met.applied > 0
            && met.superseded > 0
            && met.deferred > 0
            && met.ddl > 0
            && met.stopped > 0
            && met.violations > 0
            && met.unkeyed > 0
            && met.released > 0
            && met.unapplied > 0
            && met.tombstones > 0
            && met.multikey > 0,
        "premise: the cases met every kind of entry: {met:?}"
    );
}

#[test]
fn a_run_over_shared_tables_is_the_run_entry_by_entry_in_a_field_collection() {
    let mut met = Met::default();
    for seed in 99..99 + SEEDS {
        run_a_case(seed, MergePolicy::Field, &mut met);
    }
    assert!(
        met.applied > 0
            && met.superseded > 0
            && met.deferred > 0
            && met.ddl > 0
            && met.stopped > 0
            && met.violations > 0
            && met.unkeyed > 0
            && met.tombstones > 0
            && met.multikey > 0
            && met.new_documents > 0,
        "premise: the cases met every kind of entry: {met:?}"
    );
}

/// A loss record that comes before its document is parked, and the document's write takes it in: in one run too, where an
/// earlier entry has found nothing parked.
#[test]
fn a_loss_record_parked_in_a_run_is_taken_in_by_a_later_entry_of_it() {
    let dir = tempfile::tempdir().unwrap();
    let mut rng = Rng(99);
    let feed = feed(&mut rng, MergePolicy::Field, dir.path());
    let path = dir.path().join("template.redb");
    let member = Engine::open(&path).unwrap();
    member.apply_batch(&feed.schema).unwrap();
    let kept = member.get_collection(DB, KEPT).unwrap().id;
    drop(member);
    let template = (path, Hlc::new(crate::physical_now_ms() + 3_600_000, 0));

    let writes = || feed.writes.iter().filter(|e| e.collection == kept);
    let loss = writes().find(|e| e.kind.is_loss_record()).expect("premise: a loss record");
    // Two, because the first entry of a run opens its transaction and is taken over tables of its own.
    let of_others = writes().filter(|e| e.kind.is_document() && e.doc_id != loss.doc_id).take(2);
    let mut entries: Vec<OplogEntry> = of_others.chain([loss]).cloned().collect();
    let ahead = Window { entries: entries.clone(), introduced: Some(vector_of(writes())) };
    entries.extend(writes().filter(|e| e.kind.is_document() && e.doc_id == loss.doc_id).cloned());
    let whole = Window { entries, introduced: Some(vector_of(writes())) };

    let parked = Member::copy_of(&template, "parked.redb").engine;
    ahead.apply(&parked);
    assert_eq!(rows(&parked)["LOSS_PENDING"].len(), 1, "premise: the record is parked");

    let shared = Member::copy_of(&template, "shared.redb").engine;
    let each = Member::copy_of(&template, "each.redb").engine;
    let taken = whole.apply(&shared);
    assert_eq!(taken, run_hooks::each_entry_its_own_tables(|| whole.apply(&each)));
    assert_eq!(rows(&shared)["LOSS_PENDING"].len(), 0, "the record stays parked");
    assert_same_rows(&rows(&shared), &rows(&each), "a record parked in a run");
}

/// Any value a `field` collection takes, arrays and documents in it three deep.
fn any_value(rng: &mut Rng, depth: usize) -> Bson {
    const KEYS: [&str; 10] = ["z", "a", "m", "a.b", "$x", "", "\u{e9}", "k1", "k10", "b"];
    match rng.below(if depth < 3 { 15 } else { 12 }) {
        0 => Bson::Null,
        1 => Bson::Int32(rng.next() as i32),
        2 => Bson::Int64(rng.next() as i64),
        3 => Bson::Double(f64::from_bits(rng.next())),
        4 => Bson::Double([0.0, -0.0, f64::NAN, f64::INFINITY][rng.below(4)]),
        5 => Bson::Boolean(rng.one_in(2)),
        6 => Bson::String("s".repeat(rng.below(200))),
        7 => Bson::DateTime(bson::DateTime::from_millis(rng.next() as i64 % 1_000_000)),
        8 => Bson::Decimal128(bson::Decimal128::from_bytes(u128::from(rng.next()).to_le_bytes())),
        9 => Bson::Binary(bson::Binary {
            subtype: bson::spec::BinarySubtype::Generic,
            bytes: vec![7; rng.below(5)],
        }),
        10 => Bson::Timestamp(bson::Timestamp { time: rng.next() as u32, increment: 1 }),
        11 => Bson::RegularExpression(bson::Regex {
            pattern: "a.c".try_into().unwrap(),
            options: ["", "i", "xi", "mix"][rng.below(4)].try_into().unwrap(),
        }),
        12 => Bson::Array((0..rng.below(4)).map(|_| any_value(rng, depth + 1)).collect()),
        _ => {
            let mut doc = Document::new();
            for _ in 0..rng.below(5) {
                doc.insert(KEYS[rng.below(KEYS.len())], any_value(rng, depth + 1));
            }
            Bson::Document(doc)
        }
    }
}

fn writer_of(stamp: &Stamp) -> WriterId {
    WriterId { node: stamp.node, epoch: stamp.epoch }
}

/// The entry of an insert of `doc` at `stamp`, as its writer sends it.
fn inserted(collection: CollectionId, stamp: Stamp, doc: &Document) -> OplogEntry {
    // Twice through its bytes: a regular expression's options come back in order.
    let body = bson::serialize_to_vec(doc).unwrap();
    let doc = kimmy_core::document_of_body(&body).unwrap();
    let (state, _) =
        MergeState::encode_fresh_insert_compact(writer_of(&stamp), stamp.hlc, &doc).unwrap();
    OplogEntry {
        stamp,
        collection,
        kind: OpKind::Insert,
        doc_id: Some(DocId::Int64(doc.get_i64("_id").unwrap())),
        body: Some(bson::serialize_to_vec(&doc).unwrap()),
        meta: Some(state),
    }
}

/// The proof an entry carries, and what a join of its state into nothing stores: the same state under the same hash, the
/// body as it came, one write seen, no loss and nothing refused.
#[test]
fn a_fresh_insert_is_what_a_join_of_it_into_nothing_stores() {
    let mut rng = Rng(312);
    let (mut proven, mut refused) = (0, 0);
    for n in 0..4_000_i64 {
        let stamp = Stamp::new(
            Hlc::new(1 + rng.next() % 1_000_000, rng.next() as u16),
            NodeId::generate(),
            Epoch::ZERO,
        );
        let mut doc = doc! { "_id": n };
        for field in 0..rng.below(6) {
            doc.insert(format!("f{field}"), any_value(&mut rng, 0));
        }
        let entry = inserted(CollectionId(1), stamp, &doc);
        let (body, state) = (entry.body.clone().unwrap(), entry.meta.clone().unwrap());
        let joined_as = |state: &[u8]| {
            let state = crate::field_write::load(Some(state)).unwrap();
            crate::field_write::join(writer_of(&stamp), None, None, state).unwrap()
        };
        let fresh = FreshInsert::of(&entry).unwrap_or_else(|| panic!("no proof of {doc}"));
        assert_eq!(bson::serialize_to_vec(&fresh.document).unwrap(), body);
        assert_eq!(MergeState::loss_free_hash_of(&state).unwrap(), fresh.hash);
        assert_eq!(
            crate::field_write::vv_max_wall_ms(&state).unwrap(),
            Some(stamp.hlc.wall_ms),
            "what the clock bound reads"
        );
        let joined = joined_as(&state);
        assert!(joined.alive && joined.changed && joined.fresh.is_empty(), "{doc}");
        assert_eq!(joined.loss_counts, Default::default());
        assert_eq!((&joined.meta, &joined.body), (&state, &body), "{doc}");

        // A state one byte off is a fresh insert's no longer: it is read, and refused or joined as what it is.
        let mut off = entry.clone();
        let at = rng.below(state.len());
        off.meta.as_mut().unwrap()[at] ^= 1 << rng.below(8);
        assert!(FreshInsert::of(&off).is_none(), "byte {at} of {}", state.len());
        // Nor is it one at another stamp, or over another body.
        let later = Stamp::new(stamp.hlc.successor(), stamp.node, stamp.epoch);
        assert!(FreshInsert::of(&OplogEntry { stamp: later, ..entry.clone() }).is_none());
        doc.insert("more", 1);
        let more = Some(bson::serialize_to_vec(&doc).unwrap());
        assert!(FreshInsert::of(&OplogEntry { body: more, ..entry.clone() }).is_none());
        proven += 1;
        refused += 3;
    }
    assert_eq!((proven, refused), (4_000, 12_000));

    // A field twice in the body: read, it is the document the state is of, and it is not what a join would store.
    let stamp = Stamp::new(Hlc::new(9, 0), NodeId::generate(), Epoch::ZERO);
    let mut entry = inserted(CollectionId(1), stamp, &doc! { "_id": 1_i64, "a": 1 });
    assert!(FreshInsert::of(&entry).is_some(), "premise");
    let body = entry.body.as_mut().unwrap();
    let element = [&[0x10, b'a', 0], 1_i32.to_le_bytes().as_slice()].concat();
    let end = body.len() - 1;
    body.splice(end..end, element);
    let length = body.len() as i32;
    body[..4].copy_from_slice(&length.to_le_bytes());
    assert_eq!(kimmy_core::document_of_body(body).unwrap(), doc! { "_id": 1_i64, "a": 1 });
    assert!(FreshInsert::of(&entry).is_none());
}

/// A new document against the floor of a collection made again: above it, at it and below it, by every position, and
/// one past the clock bound. What each does is what the join does, and only the first is new here.
#[test]
fn a_new_document_meets_the_floor_and_the_clock_bound_as_a_join_does() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("template.redb");
    let member = Engine::open(&path).unwrap();
    member.create_collection_with_policy(DB, KEPT, MergePolicy::Field, None).unwrap();
    member.drop_collection(DB, KEPT).unwrap();
    let kept = member.create_collection_with_policy(DB, KEPT, MergePolicy::Field, None).unwrap();
    // The floor of the collection that stands is the drop of the one before it.
    let floor = everything(&member)
        .iter()
        .find(|entry| entry.kind == OpKind::DropCollection)
        .expect("premise: a drop")
        .stamp
        .hlc;
    drop(member);
    let template = (path, Hlc::new(crate::physical_now_ms() + 3_600_000, 0));

    let below = Hlc::new(floor.wall_ms - 1, 0);
    let due = Hlc::new(crate::physical_now_ms() + 86_400_000, 0);
    let mut without_a_join = 0;
    for (n, (what, hlc)) in
        [("above", floor.successor()), ("at", floor), ("below", below), ("a day ahead", due)]
            .into_iter()
            .enumerate()
    {
        for (p, position) in [Position::Raise, Position::Hold].into_iter().enumerate() {
            let entry = inserted(
                kept.id,
                Stamp::new(hlc, NodeId::from_bytes([9; 16]), Epoch::ZERO),
                &doc! { "_id": 1_i64, "a": { "b": 1 } },
            );
            let apply = |name: &str| {
                let member = Member::copy_of(&template, &format!("{name}-{n}-{p}.redb"));
                let txn = member.engine.begin_write(WriterHolder::Replication).unwrap();
                let applied = member.engine.apply_remote_in_txn(&txn, &kept, &entry, position);
                let applied = applied.map(|applied| format!("{applied:?}"));
                let applied = applied.map_err(|refused| match refused {
                    // All but how far ahead it is, which is by the clock of the moment.
                    StorageError::ClockRefused(stop) => {
                        format!("{:?} {:?}", stop.stamp, stop.reason)
                    }
                    refused => format!("{refused:?}"),
                });
                txn.commit().unwrap();
                (applied, rows(&member.engine))
            };
            let before = applied_without_a_join();
            let (did, left) = apply("without");
            let taken = applied_without_a_join() - before;
            assert_eq!(taken, usize::from(n == 0 && position == Position::Raise), "{what}");
            without_a_join += taken;
            let (joined, expected) = joining_every_entry(|| apply("joins"));
            assert_eq!(did.is_err(), n == 3, "{what}: {did:?}");
            assert_eq!(did, joined, "{what}, {position:?}");
            assert_same_rows(&left, &expected, what);
        }
    }
    assert_eq!(without_a_join, 1);
}

/// A `field` collection whose definition holds no join retention is corrupt, and refuses an entry in the same words either way.
#[test]
fn a_damaged_definition_refuses_a_new_document_as_a_join_does() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("template.redb");
    let member = Engine::open(&path).unwrap();
    let mut kept =
        member.create_collection_with_policy(DB, KEPT, MergePolicy::Field, None).unwrap();
    drop(member);
    kept.join_retention_ms = None;
    let template = (path, Hlc::new(crate::physical_now_ms() + 3_600_000, 0));
    let now = Hlc::new(crate::physical_now_ms(), 0);
    let stamp = Stamp::new(now, NodeId::from_bytes([9; 16]), Epoch::ZERO);
    let entry = inserted(kept.id, stamp, &doc! { "_id": 1_i64 });
    let refused = |name: &str| {
        let member = Member::copy_of(&template, name);
        let txn = member.engine.begin_write(WriterHolder::Replication).unwrap();
        let applied = member.engine.apply_remote_in_txn(&txn, &kept, &entry, Position::Raise);
        applied.expect_err("it is refused").to_string()
    };
    assert_eq!(refused("without.redb"), joining_every_entry(|| refused("joins.redb")));
}
