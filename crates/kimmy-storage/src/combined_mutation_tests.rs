//! Replaces, deletes and one-document modifies that share a transaction (ADR-301): held against
//! the same requests made one at a time, each in a transaction of its own.

use std::cmp::Ordering;
use std::sync::Arc;
use std::time::{Duration, Instant};

use bson::{Document, doc};
use kimmy_core::{
    DocId, Error as CoreError, MergePolicy, OplogEntry, Stamp, ValidationAction, ValidationLevel,
    ValidatorSpec,
};
use redb::{ReadableDatabase, ReadableTable};

use crate::{
    Candidates, CollectionMeta, DurabilityClass, Engine, IndexField, ModifySpec, ScanBudget,
    SelfCheck, StorageError, WalkScope, WriterHolder, codec, tables, with_write_wait_budget,
};

type Shared = Arc<dyn ModifySpec + Send + Sync>;

/// An engine that combines, or one that does not.
fn open(combine: bool) -> (Arc<Engine>, tempfile::TempDir) {
    let dir = tempfile::tempdir().unwrap();
    let engine = Arc::new(Engine::open(&dir.path().join("kimmy.redb")).unwrap());
    let class = if combine { DurabilityClass::Coalesced } else { DurabilityClass::Durable };
    engine.set_durability(class, Duration::from_millis(500));
    assert_eq!(engine.combiner_enabled(), combine);
    (engine, dir)
}

/// A collection with a unique, a multikey and a compound index and a validator, holding ids 0..8.
fn collection(engine: &Engine, policy: MergePolicy) -> CollectionMeta {
    engine.create_collection_with_policy("app", "c", policy, None).unwrap();
    let schema = doc! {
        "type": "object",
        "properties": { "n": { "type": "number", "maximum": 1000 } }
    };
    let validator =
        ValidatorSpec { schema, level: ValidationLevel::Strict, action: ValidationAction::Error };
    engine.set_validator("app", "c", Some(validator)).unwrap();
    for (fields, unique, name) in [
        (vec!["email"], true, "email"),
        (vec!["tags"], false, "tags"),
        (vec!["a", "b"], false, "ab"),
    ] {
        let fields = fields.into_iter().map(IndexField::ascending).collect();
        engine.create_index("app", "c", fields, unique, Some(name.into())).unwrap();
    }
    let coll = engine.get_collection("app", "c").unwrap();
    for id in 0..8i64 {
        engine.insert(&coll, body(id, id, 0)).unwrap();
    }
    coll
}

fn body(id: i64, email: i64, n: i64) -> Document {
    doc! { "_id": id, "email": format!("u{email}"), "n": n, "tags": ["x", format!("t{n}")], "a": n, "b": 1 }
}

/// What a modify does to the document it matches.
#[derive(Clone, Debug)]
enum Change {
    Add(i64),
    Email(i64),
    Arrays,
    Refuse,
    Panic,
    Remove,
}

#[derive(Clone, Debug)]
struct Spec {
    change: Change,
    /// Match only a document whose `n` is even.
    even: bool,
    upsert: Option<i64>,
    expected: Option<Stamp>,
}

impl ModifySpec for Spec {
    fn matches(&self, doc: &Document) -> kimmy_core::Result<bool> {
        Ok(!self.even || doc.get_i64("n").unwrap_or(0) % 2 == 0)
    }
    fn compare(&self, _: &Document, _: &Document) -> Ordering {
        Ordering::Equal
    }
    fn apply(&self, doc: &Document) -> Result<Option<Document>, String> {
        let mut next = doc.clone();
        match self.change {
            Change::Add(by) => {
                next.insert("n", doc.get_i64("n").unwrap_or(0) + by);
            }
            Change::Email(to) => {
                next.insert("email", format!("u{to}"));
            }
            Change::Arrays => {
                next.insert("a", vec![1, 2]);
                next.insert("b", vec![3, 4]);
            }
            Change::Refuse => return Err("refused by the spec".into()),
            Change::Panic => panic!("the spec panics"),
            Change::Remove => return Ok(None),
        }
        Ok(Some(next))
    }
    fn upsert(&self) -> Option<Result<Document, String>> {
        self.upsert.map(|id| Ok(body(id, id, 1)))
    }
    fn expected_stamp(&self) -> Option<Stamp> {
        self.expected
    }
}

/// One request. `At` is a condition on the version the document had when the run began.
#[derive(Clone, Debug)]
enum Op {
    Replace { id: i64, email: i64, n: i64, upsert: bool, at: bool },
    Delete { id: i64, at: bool },
    Update { id: i64, change: Change, even: bool, at: bool },
    ByEmail { email: i64, change: Change },
    FindAndModify { id: i64, change: Change, upsert: bool },
    Insert { id: i64, email: i64 },
}

fn keys(id: i64) -> Arc<Candidates> {
    Arc::new(Candidates::Keys(vec![crate::docs::doc_key(&DocId::Int64(id)).unwrap()]))
}

impl Op {
    fn random(rng: &mut impl FnMut(u64) -> i64) -> Op {
        // Few ids, so that most requests of a wave meet another one's document.
        let id = rng(10);
        let change = |rng: &mut dyn FnMut(u64) -> i64| match rng(10) {
            0..=3 => Change::Add(rng(3)),
            4 | 5 => Change::Email(rng(10)),
            6 => Change::Arrays,
            7 => Change::Refuse,
            8 => Change::Add(2_000),
            _ => Change::Remove,
        };
        match rng(12) {
            0..=2 => Op::Replace {
                id,
                email: if rng(3) == 0 { rng(10) } else { id },
                n: [0, 0, 1, 2, 2_000][rng(5) as usize],
                upsert: rng(2) == 0,
                at: rng(4) == 0,
            },
            3 | 4 => Op::Delete { id, at: rng(3) == 0 },
            5..=7 => Op::Update { id, change: change(rng), even: rng(2) == 0, at: rng(4) == 0 },
            8 => Op::ByEmail { email: rng(10), change: change(rng) },
            9 | 10 => Op::FindAndModify { id, change: change(rng), upsert: rng(2) == 0 },
            _ => Op::Insert { id: 20 + rng(30), email: 20 + rng(30) },
        }
    }

    /// Run it, and say what the caller was told, less the stamps, which no two runs share.
    fn run(&self, engine: &Engine, coll: &CollectionMeta, began: &[Option<Stamp>]) -> String {
        let then =
            |id: i64, at: bool| at.then(|| began.get(id as usize).copied().flatten()).flatten();
        let stale = |e: StorageError| match e {
            StorageError::Stale { current } => format!("stale, current: {}", current.is_some()),
            e => format!("{e:?}"),
        };
        match self.clone() {
            Op::Replace { id, email, n, upsert, at } => engine
                .replace_if(coll, &DocId::Int64(id), body(id, email, n), upsert, then(id, at))
                .map(|o| {
                    let versioned = (o.stamp.is_some(), o.version.is_some());
                    format!("{} {} {} {versioned:?}", o.matched, o.modified, o.upserted)
                }),
            Op::Delete { id, at } => engine
                .delete_if(coll, &DocId::Int64(id), then(id, at))
                .map(|stamp| format!("deleted: {}", stamp.is_some())),
            Op::Update { id, change, even, at } => {
                let spec: Shared =
                    Arc::new(Spec { change, even, upsert: None, expected: then(id, at) });
                engine.modify_first(coll, &keys(id), &spec).map(told)
            }
            Op::ByEmail { email, change } => {
                let index = coll.index("email").unwrap();
                let key = crate::index::document_keys(index, &body(0, email, 0)).unwrap();
                let crate::index::DocumentKeys::Keyed { keys, .. } = key else { unreachable!() };
                let candidates = Arc::new(Candidates::Index {
                    index_id: index.id,
                    ranges: keys.into_iter().map(|k| (k.clone(), k)).collect::<Vec<_>>().into(),
                    both_bounds: false,
                    exact: true,
                });
                let spec: Shared =
                    Arc::new(Spec { change, even: false, upsert: None, expected: None });
                engine.modify_first(coll, &candidates, &spec).map(told)
            }
            Op::FindAndModify { id, change, upsert } => {
                let spec: Shared = Arc::new(Spec {
                    change,
                    even: false,
                    upsert: upsert.then_some(id),
                    expected: None,
                });
                engine.find_and_modify_first(coll, &keys(id), &spec).map(|o| {
                    let ids = (o.upserted, o.stamp.is_some());
                    format!("{:?} -> {:?} {} {} {ids:?}", o.before, o.after, o.matched, o.modified)
                })
            }
            Op::Insert { id, email } => {
                engine.insert(coll, body(id, email, 0)).map(|id| format!("{id:?}"))
            }
        }
        .unwrap_or_else(stale)
    }
}

fn told(o: crate::ModifyManyOutcome) -> String {
    let counts = (o.examined, o.matched, o.modified, o.commits);
    format!("{counts:?} {:?}", (o.stamp.is_some(), o.version.is_some()))
}

/// What one caller of a wave does, on a thread of its own.
type Request<T> = Box<dyn FnOnce(&Engine) -> T + Send>;

/// Queue every request in order behind a held writer, then let it go: they run as one wave, or as
/// few as the limits of a wave allow, in the order they were queued.
fn in_one_wave<T: Send + 'static>(
    engine: &Arc<Engine>,
    requests: Vec<Request<T>>,
) -> Vec<std::thread::Result<T>> {
    let hold = engine.hold_writer(WriterHolder::Ddl);
    let mut callers = Vec::new();
    for request in requests {
        let queued = engine.combiner().queued_ops();
        let engine2 = Arc::clone(engine);
        callers.push(std::thread::spawn(move || request(&engine2)));
        let limit = Instant::now() + Duration::from_secs(20);
        while engine.combiner().queued_ops() == queued {
            assert!(Instant::now() < limit, "the request never queued");
            std::thread::sleep(Duration::from_micros(200));
        }
    }
    drop(hold);
    callers.into_iter().map(std::thread::JoinHandle::join).collect()
}

/// What an oplog entry says, less its stamp: the document as a reader is given it.
fn said(entry: &OplogEntry) -> String {
    let body = entry.body.as_deref().map(|b| bson::deserialize_from_slice::<Document>(b).unwrap());
    format!("{:?} {:?} {body:?} {}", entry.kind, entry.doc_id, entry.meta.is_some())
}

/// Everything stored, in a form two engines that did the same work share.
#[derive(Debug, PartialEq)]
struct Stored {
    documents: Vec<(Vec<u8>, bool, Option<Document>)>,
    oplog: Vec<String>,
    index_entries: Vec<(u32, Vec<u8>, Vec<u8>)>,
    count: u64,
    multikey: Vec<(String, bool)>,
}

fn stored(engine: &Engine, coll: &CollectionMeta) -> Stored {
    let budget = ScanBudget::default();
    assert_eq!(engine.verify_digest_row(coll.id, budget).unwrap(), SelfCheck::Exact);
    let count = engine.live_count(coll).unwrap();
    assert_eq!(count, engine.count(coll, WalkScope::Request).unwrap());

    let txn = engine.db().begin_read().unwrap();
    let documents = txn.open_table(tables::DOCS).unwrap();
    let documents: Vec<_> = documents
        .iter()
        .unwrap()
        .map(Result::unwrap)
        .filter(|(key, _)| key.value().0 == coll.id.0)
        .map(|(key, raw)| {
            let record = codec::decode_doc_record(raw.value()).unwrap();
            (key.value().1.to_vec(), record.deleted, record.document().unwrap())
        })
        .collect();

    // By arrival, which must be the order the stamps were minted in.
    let entries = txn.open_table(tables::OPLOG).unwrap();
    let mut last = None;
    let mut oplog = Vec::new();
    for row in txn.open_table(tables::OPLOG_ARRIVAL).unwrap().iter().unwrap() {
        let (_, key) = row.unwrap();
        let raw = entries.get(key.value()).unwrap().unwrap();
        let entry = codec::decode_oplog_entry(key.value(), raw.value()).unwrap();
        assert!(last < Some(entry.stamp), "arrival order is not stamp order");
        last = Some(entry.stamp);
        if entry.collection == coll.id && entry.doc_id.is_some() {
            oplog.push(said(&entry));
        }
    }
    assert_eq!(
        entries.iter().unwrap().count(),
        txn.open_table(tables::OPLOG_ARRIVAL).unwrap().iter().unwrap().count()
    );

    let index_entries = txn
        .open_table(tables::INDEX_ENTRIES)
        .unwrap()
        .iter()
        .unwrap()
        .map(|row| {
            let (key, _) = row.unwrap();
            let (_, index, key, doc) = key.value();
            (index, key.to_vec(), doc.to_vec())
        })
        .collect();
    let now = engine.get_collection("app", "c").unwrap();
    let multikey = now.indexes.iter().map(|i| (i.name.clone(), i.multikey)).collect();
    Stored { documents, oplog, index_entries, count, multikey }
}

fn began(engine: &Engine, coll: &CollectionMeta) -> Vec<Option<Stamp>> {
    (0..8)
        .map(|id| engine.get_versioned(coll, &DocId::Int64(id)).unwrap().map(|(v, _)| v.stamp()))
        .collect()
}

fn a_wave_does_what_the_same_requests_do_alone(policy: MergePolicy) {
    for seed in 1..=10u64 {
        let mut state = seed.wrapping_mul(0x9E37_79B9_7F4A_7C15);
        let mut rng = move |below: u64| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            (state % below) as i64
        };
        let ops: Vec<Op> = (0..40).map(|_| Op::random(&mut rng)).collect();

        let (alone, _d1) = open(false);
        let coll = collection(&alone, policy);
        let then = began(&alone, &coll);
        // The inserts of a wave run before its other requests.
        let (inserts, others): (Vec<usize>, Vec<usize>) =
            (0..ops.len()).partition(|i| matches!(ops[*i], Op::Insert { .. }));
        let mut want = vec![String::new(); ops.len()];
        for i in inserts.into_iter().chain(others) {
            want[i] = ops[i].run(&alone, &coll, &then);
        }

        let (together, _d2) = open(true);
        let coll2 = collection(&together, policy);
        let then = Arc::new(began(&together, &coll2));
        let mut events = together.subscribe();
        let (commits, fsyncs) = (together.commits(), together.fsyncs());
        let requests = ops
            .iter()
            .cloned()
            .map(|op| {
                let (coll, then) = (coll2.clone(), Arc::clone(&then));
                Box::new(move |engine: &Engine| op.run(engine, &coll, &then)) as Box<_>
            })
            .collect();
        let got: Vec<String> =
            in_one_wave(&together, requests).into_iter().map(Result::unwrap).collect();

        for (i, op) in ops.iter().enumerate() {
            assert_eq!(got[i], want[i], "seed {seed}, request {i}: {op:?}");
        }
        let (a, b) = (stored(&alone, &coll), stored(&together, &coll2));
        assert_eq!(a, b, "seed {seed}");

        // Published as logged, and counted as the requests that wrote.
        let mut published = Vec::new();
        while let Ok(entry) = events.try_recv() {
            published.push(said(&entry));
        }
        assert_eq!(published, b.oplog[8..], "seed {seed}");
        assert_eq!(together.commits() - commits, published.len() as u64);
        // How many waves depends on how fast this machine is; one each would be no sharing.
        let waves = together.fsyncs() - fsyncs;
        assert!(waves <= published.len() as u64 / 2, "{waves} waves for {}", published.len());
    }
}

#[test]
fn a_wave_over_documents_does_what_the_same_requests_do_alone() {
    a_wave_does_what_the_same_requests_do_alone(MergePolicy::Document);
}

#[test]
fn a_wave_over_field_documents_does_what_the_same_requests_do_alone() {
    a_wave_does_what_the_same_requests_do_alone(MergePolicy::Field);
}

fn add(by: i64) -> Shared {
    Arc::new(Spec { change: Change::Add(by), even: false, upsert: None, expected: None })
}

#[test]
fn every_increment_of_one_document_counts() {
    let (engine, _dir) = open(true);
    let coll = collection(&engine, MergePolicy::Document);
    let callers: Vec<_> = (0..16)
        .map(|_| {
            let (engine, coll) = (Arc::clone(&engine), coll.clone());
            std::thread::spawn(move || {
                for _ in 0..25 {
                    let done = engine.modify_first(&coll, &keys(3), &add(1)).unwrap();
                    assert_eq!((done.matched, done.modified, done.commits), (1, 1, 1));
                }
            })
        })
        .collect();
    callers.into_iter().for_each(|c| c.join().unwrap());
    let doc = engine.get(&coll, &DocId::Int64(3)).unwrap().unwrap();
    assert_eq!(doc.get_i64("n").unwrap(), 400);
}

#[test]
fn one_request_alone_commits_and_answers_without_waiting() {
    let (engine, _dir) = open(true);
    let coll = collection(&engine, MergePolicy::Document);
    std::thread::sleep(Duration::from_millis(20));
    let (commits, fsyncs, grouped) = (engine.commits(), engine.fsyncs(), engine.grouped_commits());
    engine.replace(&coll, &DocId::Int64(1), body(1, 1, 5), false).unwrap();
    engine.modify_first(&coll, &keys(1), &add(1)).unwrap();
    engine.delete(&coll, &DocId::Int64(1)).unwrap();
    assert_eq!(engine.commits() - commits, 3);
    assert_eq!(engine.fsyncs() - fsyncs, 3);
    assert_eq!(engine.grouped_commits(), grouped);
    // What writes nothing commits nothing.
    assert!(!engine.delete(&coll, &DocId::Int64(1)).unwrap());
    engine.replace(&coll, &DocId::Int64(2), body(2, 2, 0), false).unwrap();
    assert_eq!((engine.commits() - commits, engine.fsyncs() - fsyncs), (3, 3));
}

/// A request that fails after it has changed something takes the transaction with it. It is told
/// why; the others are made again and all of them count.
#[test]
fn a_failure_part_way_is_its_own_callers_alone() {
    for panics in [false, true] {
        let (engine, _dir) = open(true);
        let coll = collection(&engine, MergePolicy::Document);
        let before = stored(&engine, &coll).oplog.len();
        let mut requests: Vec<Request<Result<(), StorageError>>> = Vec::new();
        for i in 0..7i64 {
            let coll = coll.clone();
            requests.push(if i == 3 {
                Box::new(move |engine| {
                    let done = engine.submit_combined_mutation::<()>(move |engine, txn| {
                        engine
                            .delete_in_txn(txn, &coll, &DocId::Int64(3), None, |_, _| Ok(true))?;
                        assert!(!panics, "part way");
                        Err(StorageError::Corrupt("part way".into()))
                    });
                    done.expect("the request that failed is not made again")
                })
            } else {
                Box::new(move |engine| {
                    engine.modify_first(&coll, &keys(i), &add(1)).map(|done| {
                        assert_eq!(done.modified, 1);
                    })
                })
            });
        }
        let got = in_one_wave(&engine, requests);
        for (i, result) in got.into_iter().enumerate() {
            match (i, result) {
                (3, Ok(Err(StorageError::Corrupt(why)))) if !panics => assert_eq!(why, "part way"),
                (3, Err(_)) if panics => {}
                (3, other) => panic!("the failed request was told {other:?}"),
                (_, result) => result.unwrap().unwrap(),
            }
        }
        for i in 0..7i64 {
            let doc = engine.get(&coll, &DocId::Int64(i)).unwrap().unwrap();
            assert_eq!(doc.get_i64("n").unwrap(), i64::from(i != 3), "document {i}");
        }
        assert_eq!(stored(&engine, &coll).oplog.len(), before + 6);
        // The combiner goes on.
        engine.modify_first(&coll, &keys(0), &add(1)).unwrap();
    }
}

#[test]
fn a_panic_before_any_change_is_its_own_callers_alone() {
    let (engine, _dir) = open(true);
    let coll = collection(&engine, MergePolicy::Document);
    let fsyncs = engine.fsyncs();
    let requests = (0..5i64)
        .map(|i| {
            let coll = coll.clone();
            let spec: Shared = if i == 2 {
                Arc::new(Spec { change: Change::Panic, even: false, upsert: None, expected: None })
            } else {
                add(1)
            };
            Box::new(move |engine: &Engine| engine.modify_first(&coll, &keys(i), &spec).unwrap())
                as Box<dyn FnOnce(&Engine) -> crate::ModifyManyOutcome + Send>
        })
        .collect();
    let got = in_one_wave(&engine, requests);
    for (i, result) in got.into_iter().enumerate() {
        match result {
            Ok(done) => assert!(i != 2 && done.modified == 1),
            Err(panic) => {
                assert_eq!(i, 2);
                assert_eq!(panic.downcast_ref::<&str>(), Some(&"the spec panics"));
            }
        }
    }
    assert_eq!(engine.fsyncs() - fsyncs, 1, "the others kept their transaction");
}

#[test]
fn a_write_that_would_examine_many_documents_runs_alone() {
    let (engine, _dir) = open(true);
    engine.create_collection("app", "many").unwrap();
    engine
        .create_index("app", "many", vec![IndexField::ascending("k")], false, Some("k".into()))
        .unwrap();
    let coll = engine.get_collection("app", "many").unwrap();
    // Every document has the key; only the last matches the rest of the filter.
    let docs = (0..200i64).map(|i| doc! { "_id": i, "k": 1, "n": if i == 199 { 0i64 } else { 1 } });
    engine.insert_many(&coll, docs.collect()).unwrap();
    let index = coll.index("k").unwrap();
    let key = crate::index::document_keys(index, &doc! { "k": 1 }).unwrap();
    let crate::index::DocumentKeys::Keyed { keys, .. } = key else { unreachable!() };
    let range = |exact| {
        Arc::new(Candidates::Index {
            index_id: index.id,
            ranges: keys.iter().map(|k| (k.clone(), k.clone())).collect::<Vec<_>>().into(),
            both_bounds: false,
            exact,
        })
    };
    for candidates in [range(true), range(false), Arc::new(Candidates::Scan)] {
        let spec: Shared =
            Arc::new(Spec { change: Change::Add(2), even: true, upsert: None, expected: None });
        let done = engine.modify_first(&coll, &candidates, &spec).unwrap();
        assert_eq!((done.examined, done.matched, done.modified), (200, 1, 1), "{candidates:?}");
        let done = engine.find_and_modify_first(&coll, &candidates, &spec).unwrap();
        assert_eq!(done.before.unwrap().get_i64("_id").unwrap(), 199);
    }
}

/// Every key of a list is looked up, whether or not it leads to a document, so a long list is work a wave does not wait
/// for even where it examines nothing.
#[test]
fn a_write_that_would_look_up_many_keys_runs_alone() {
    let most = crate::modify::MAX_COMBINED_EXAMINED as usize;
    let of = |keys: usize| {
        let ranges = vec![(vec![1u8], vec![1u8]); keys].into();
        Candidates::Index { index_id: 1, ranges, both_bounds: false, exact: true }
    };
    assert!(of(most).may_combine());
    assert!(!of(most + 1).may_combine());
    assert!(Candidates::Keys(vec![vec![1u8]; most]).may_combine());
    assert!(!Candidates::Keys(vec![vec![1u8]; most + 1]).may_combine());
}

/// The deadline of a request is its own: neither the leader's, which has passed here, nor any
/// other's stops it.
#[test]
fn each_request_keeps_its_own_deadline() {
    use kimmy_core::deadline::Deadline;
    let (engine, _dir) = open(true);
    let coll = collection(&engine, MergePolicy::Document);
    let requests = (0..4i64)
        .map(|i| {
            let coll = coll.clone();
            Box::new(move |engine: &Engine| {
                // The first is the leader, and the third has little time too.
                let left =
                    if i % 2 == 0 { Duration::from_millis(300) } else { Duration::from_secs(600) };
                let _deadline = Deadline::scope(Some(left));
                engine.modify_first(&coll, &keys(i), &add(1)).map(|done| done.modified)
            }) as Box<dyn FnOnce(&Engine) -> Result<u64, StorageError> + Send>
        })
        .collect::<Vec<_>>();
    // Held past the short deadlines.
    let blocker = {
        let engine = Arc::clone(&engine);
        std::thread::spawn(move || {
            let hold = engine.hold_writer(WriterHolder::Ddl);
            std::thread::sleep(Duration::from_millis(700));
            drop(hold);
        })
    };
    std::thread::sleep(Duration::from_millis(50));
    let callers: Vec<_> = requests
        .into_iter()
        .map(|request| {
            let engine = Arc::clone(&engine);
            let caller = std::thread::spawn(move || request(&engine));
            std::thread::sleep(Duration::from_millis(10));
            caller
        })
        .collect();
    let got: Vec<_> = callers.into_iter().map(|c| c.join().unwrap()).collect();
    blocker.join().unwrap();
    for (i, result) in got.into_iter().enumerate() {
        if i % 2 == 0 {
            let err = result.expect_err("its time had passed");
            assert!(matches!(err, StorageError::Core(CoreError::DeadlineExceeded)), "{err:?}");
        } else {
            assert_eq!(result.unwrap(), 1);
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_request_whose_budget_ends_in_the_queue_writes_nothing() {
    let (engine, _dir) = open(true);
    let coll = collection(&engine, MergePolicy::Document);
    let hold = engine.hold_writer(WriterHolder::Ddl);
    let mut callers = Vec::new();
    for i in 0..3i64 {
        let (engine, coll) = (Arc::clone(&engine), coll.clone());
        callers.push(tokio::spawn(with_write_wait_budget(Duration::from_millis(80), async move {
            engine.replace(&coll, &DocId::Int64(i), body(i, i, 9), false)
        })));
    }
    for caller in callers {
        let err = caller.await.unwrap().unwrap_err();
        assert!(matches!(err, StorageError::WriterBusy { .. }), "{err:?}");
    }
    drop(hold);
    assert_eq!(engine.combiner().queued_ops(), 0);
    for i in 0..3i64 {
        assert_eq!(engine.get(&coll, &DocId::Int64(i)).unwrap().unwrap(), body(i, i, 0));
    }
    engine.replace(&coll, &DocId::Int64(0), body(0, 0, 9), false).unwrap();
}

/// Inserts and updates of one wave share its commit, and with it a commit that fails: every one of them is told that its
/// outcome is not known, and none that it was made.
#[test]
fn a_commit_that_fails_fails_the_inserts_and_the_updates_that_share_it() {
    let (engine, _dir) = open(true);
    let coll = collection(&engine, MergePolicy::Document);
    let at = began(&engine, &coll);
    let commits = engine.grouped_commits();
    assert!(engine.arm_test_storage_failure("wal_write"));
    let mut requests: Vec<Request<String>> = Vec::new();
    for id in [40i64, 41] {
        let coll = coll.clone();
        requests.push(Box::new(move |engine| match engine.insert(&coll, body(id, id, 0)) {
            Ok(_) => "inserted".to_owned(),
            Err(e) => format!("{e:?}"),
        }));
    }
    for op in [
        Op::Replace { id: 1, email: 1, n: 7, upsert: false, at: false },
        Op::Delete { id: 2, at: false },
    ] {
        let (coll, at) = (coll.clone(), at.clone());
        requests.push(Box::new(move |engine| op.run(engine, &coll, &at)));
    }
    for told in in_one_wave(&engine, requests).into_iter().map(Result::unwrap) {
        assert!(told.starts_with("OutcomeUnknown"), "{told}");
    }
    assert_eq!(engine.grouped_commits(), commits, "nothing is counted as made");
}

/// An answer that rests on a write of the same transaction falls with it.
#[test]
fn a_commit_that_fails_fails_every_answer_that_rests_on_it() {
    let (engine, _dir) = open(true);
    let coll = collection(&engine, MergePolicy::Document);
    let at = began(&engine, &coll);
    assert!(engine.arm_test_storage_failure("wal_write"));
    let request = |op: Op| {
        let (coll, at) = (coll.clone(), at.clone());
        Box::new(move |engine: &Engine| op.run(engine, &coll, &at)) as Box<_>
    };
    let got: Vec<String> = in_one_wave(
        &engine,
        vec![
            // Read before anything was written: it stands.
            request(Op::Delete { id: 9, at: false }),
            request(Op::Replace { id: 1, email: 1, n: 7, upsert: false, at: true }),
            // Stale only because of the replace before it.
            request(Op::Replace { id: 1, email: 1, n: 8, upsert: false, at: true }),
        ],
    )
    .into_iter()
    .map(Result::unwrap)
    .collect();
    assert_eq!(got[0], "deleted: false");
    for told in &got[1..] {
        assert!(told.starts_with("OutcomeUnknown"), "{told}");
    }
}
