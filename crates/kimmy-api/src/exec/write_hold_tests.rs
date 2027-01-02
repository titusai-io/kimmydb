//! The keys an `update`, a `delete` or a `find_and_modify` gathers from an index range under the
//! writer, and the documents it matches (ADR-270's second addendum): charged to a lease on the
//! node's pool, named `what the write holds`, under the request limit, never waiting for the
//! pool; the first 10,000 keys free; the lease kept at its high-water mark across the chunks of a
//! `multi` write; the gather ended by the deadline and the stop, with nothing written before the
//! first commit.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::mpsc;
use std::time::{Duration, Instant};

use bson::{Document, doc};
use kimmy_query::budget::held_set_key;
use serde_json::{Value, json};

use super::tests::{at_once, live_state, update};
use super::*;
use crate::error::{ErrorCode, Retry};
use crate::limits::AggregateMemory;

/// The answer of [`super::find_and_modify`], read again.
fn find_and_modify(
    state: &SharedState,
    auth: &Auth,
    db: &str,
    coll: &str,
    spec: FindAndModifySpec,
) -> Result<Value, ApiError> {
    let answer = at_once(super::find_and_modify(state, auth, db, coll, spec))?;
    Ok(serde_json::from_str(&answer).unwrap())
}

/// The keys a write may gather without asking the pool.
const FREE: usize = kimmy_storage::MAX_CHUNK_DOCS;

fn root() -> Auth {
    Auth(kimmy_auth::Principal::superuser("test"))
}

/// `n` documents `{_id: i, t: i, u: i % 10}` under indexes on `t` and `u`, so a range of `t` is
/// an index range whose entries carry the `_id`s the budget counts. The request limit and the
/// pool are `limit` and `pool`.
fn indexed(dir: &tempfile::TempDir, n: i64, limit: usize, pool: usize) -> SharedState {
    let state = live_state(dir);
    state.set_aggregate_memory(AggregateMemory::new(limit, pool));
    state.engine.create_collection("app", "orders").unwrap();
    for field in ["t", "u"] {
        let index = vec![kimmy_storage::IndexField::ascending(field)];
        state.engine.create_index("app", "orders", index, false, None).unwrap();
    }
    let meta = state.engine.get_collection("app", "orders").unwrap();
    let docs: Vec<Document> = (0..n).map(|i| doc! { "_id": i, "t": i, "u": i % 10 }).collect();
    state.engine.insert_many(&meta, docs).unwrap();
    state
}

/// What the budget counts for the keys of `n` of the `_id`s of `indexed`.
fn key_bytes(n: usize) -> usize {
    n * held_set_key(5)
}

fn pool_of(state: &SharedState) -> kimmy_query::budget::MemoryPool {
    state.aggregate_memory().pool().clone()
}

/// The filter of the keys of `t >= from` in a collection of `n`: `n - from` of them. It rejects
/// every document, so nothing is written.
fn rejecting(from: i64) -> Value {
    json!({ "t": { "$gte": from }, "missing": 1 })
}

/// The filter of every document of `t >= from`, which a write changes.
fn matching(from: i64) -> Value {
    json!({ "t": { "$gte": from } })
}

fn set_x() -> Value {
    json!({ "$set": { "x": 1 } })
}

fn write(filter: Value, multi: bool) -> WriteParams {
    WriteParams { filter: Some(filter), multi, ..Default::default() }
}

fn updated(state: &SharedState, filter: Value) -> Result<Value, ApiError> {
    update(state, &root(), "app", "orders", &set_x(), write(filter, true))
}

fn deleted(state: &SharedState, filter: Value) -> Result<Value, ApiError> {
    delete(state, &root(), "app", "orders", write(filter, true))
}

fn modified(state: &SharedState, filter: Value, sorted: bool) -> Result<Value, ApiError> {
    let spec = FindAndModifySpec {
        filter: Some(filter),
        sort: sorted.then(|| json!({ "t": 1 })),
        update: Some(set_x()),
        ..Default::default()
    };
    find_and_modify(state, &root(), "app", "orders", spec)
}

/// The bytes a refusal says the lease held: "what the write holds is N bytes".
fn held_in(err: &ApiError) -> usize {
    let tail = err.message.split("what the write holds is ").nth(1).expect(&err.message);
    tail.split(' ').next().unwrap().parse().unwrap()
}

/// How many documents carry `x`, which only a write that changed them sets.
fn changed(state: &SharedState) -> u64 {
    let counted = count(
        state,
        &root(),
        "app",
        "orders",
        FindParams { filter: Some(json!({ "x": 1 })), ..Default::default() },
    );
    counted.unwrap()["count"].as_u64().unwrap()
}

/// How many of the first `n` documents carry `x`, by point reads: a read that walks stops at
/// the node's stop, and a test of the stop has to look afterwards.
fn changed_among(state: &SharedState, n: i64) -> usize {
    let meta = state.engine.get_collection("app", "orders").unwrap();
    (0..n)
        .filter(|i| {
            let doc = state.engine.get(&meta, &DocId::Int64(*i)).unwrap().unwrap();
            doc.contains_key("x")
        })
        .count()
}

/// The oplog's entries, which a write that wrote nothing leaves as they were.
fn oplog_len(state: &SharedState) -> usize {
    state
        .engine
        .read_oplog_from(kimmy_core::Hlc::ZERO, 1_000_000, kimmy_storage::WalkScope::Request)
        .unwrap()
        .len()
}

#[test]
fn a_write_over_n_keys_is_answered_and_over_n_plus_one_is_refused_at_the_limit_by_the_byte() {
    // 10,101 entries, a limit of exactly 10,100 keys. A filter that rejects every document of
    // the range of 10,100 is answered, `matched: 0`, as it was before the hold; the range of
    // 10,101 is refused at its last key, for each verb. The lease is made at the 10,001st key
    // and charged for all the keys then held, so the refusal says the bytes of 10,101.
    let n = 10_101;
    let limit = key_bytes(10_100);
    let dir = tempfile::tempdir().unwrap();
    let state = indexed(&dir, n, limit, 64 << 20);
    let pool = pool_of(&state);
    let log = oplog_len(&state);

    assert_eq!(updated(&state, rejecting(1)).unwrap()["matched"], 0);
    assert_eq!(deleted(&state, rejecting(1)).unwrap()["deleted"], 0);
    assert_eq!(modified(&state, rejecting(1), true).unwrap()["matched"], 0);
    assert_eq!(modified(&state, rejecting(1), false).unwrap()["matched"], 0);
    assert_eq!((pool.used(), pool.holders()), (0, 0), "given back when answered");

    type Verb = fn(&SharedState, Value) -> Result<Value, ApiError>;
    let verbs: [(&str, Verb); 4] = [
        ("update", updated),
        ("delete", deleted),
        ("find_and_modify, sorted", |s, f| modified(s, f, true)),
        ("find_and_modify", |s, f| modified(s, f, false)),
    ];
    for (verb, run) in verbs {
        let before = pool.limit_refusals();
        let err = run(&state, rejecting(0)).unwrap_err();
        assert_eq!(
            err.status,
            axum::http::StatusCode::PAYLOAD_TOO_LARGE,
            "{verb}: {}",
            err.message
        );
        assert_eq!(err.code, ErrorCode::AnswerTooLarge);
        assert_eq!(err.code.retry(), Retry::No);
        assert_eq!(held_in(&err), key_bytes(10_101), "{verb}: refused at the key past the limit");
        let text = format!(
            "what the write holds is {} bytes, over the limit of {limit} bytes one write \
             may hold at once (aggregate.memory_limit_bytes); ",
            key_bytes(10_101)
        );
        assert!(err.message.starts_with(&text), "{verb}: {}", err.message);
        for remedy in [
            "narrow the filter on the indexed field so that its range is smaller",
            "several writes, each over part of the range",
            "raise aggregate.memory_limit_bytes",
        ] {
            assert!(err.message.contains(remedy), "{verb}: {}", err.message);
        }
        // Not an aggregation's, and not a find's: a write has no `$match`, `cursor` or sort.
        for other in ["$match", "cursor", "sort by"] {
            assert!(!err.message.contains(other), "{verb}: {}", err.message);
        }
        assert_eq!((pool.used(), pool.holders()), (0, 0), "{verb}: and given back when refused");
        assert_eq!(pool.limit_refusals(), before + 1, "{verb}: the shared counter moved");
    }

    // A write that would have written is refused the same, and writes nothing.
    let err = updated(&state, matching(0)).unwrap_err();
    assert_eq!(err.status, axum::http::StatusCode::PAYLOAD_TOO_LARGE, "{}", err.message);
    assert_eq!((changed(&state), oplog_len(&state)), (0, log), "no document, no oplog entry");
}

#[test]
fn the_first_ten_thousand_keys_are_free_and_the_next_makes_the_lease_for_all_of_them() {
    // A limit of nothing and a pool of nothing: a lease that charged one byte would be
    // refused. A range of 10,000 keys is answered; the 10,001st makes the lease and is
    // charged with the 10,000 before it.
    let dir = tempfile::tempdir().unwrap();
    let state = indexed(&dir, 10_101, 0, 0);
    let pool = pool_of(&state);
    assert_eq!(updated(&state, rejecting(10_101 - FREE as i64)).unwrap()["matched"], 0);
    assert_eq!((pool.limit_refusals(), pool.pool_refusals(), pool.holders()), (0, 0, 0));

    let err = updated(&state, rejecting(10_101 - FREE as i64 - 1)).unwrap_err();
    assert_eq!(err.status, axum::http::StatusCode::PAYLOAD_TOO_LARGE, "{}", err.message);
    assert_eq!(held_in(&err), key_bytes(FREE + 1));

    // And with the pool full: the free window is answered, the key past it is `503`.
    let dir = tempfile::tempdir().unwrap();
    let state = indexed(&dir, 10_101, 64 << 20, 1 << 20);
    let pool = pool_of(&state);
    let other = state.aggregate_memory().limits();
    let mut full = other.buffer.lease("another request");
    full.charge(pool.cap()).unwrap();
    assert_eq!(updated(&state, rejecting(10_101 - FREE as i64)).unwrap()["matched"], 0);
    assert_eq!(pool.pool_refusals(), 0);
    let err = updated(&state, rejecting(10_101 - FREE as i64 - 1)).unwrap_err();
    assert_eq!(err.status, axum::http::StatusCode::SERVICE_UNAVAILABLE, "{}", err.message);
    assert_eq!(pool.pool_refusals(), 1);
    drop(full);
    assert_eq!(pool.used(), 0);
}

#[test]
fn a_full_pool_refuses_a_write_at_once_with_503_and_retry_wait() {
    // Another request holds the whole pool. The write is the youngest holder, and is refused
    // at its 10,001st key, without a wait, with its own bytes given back.
    let dir = tempfile::tempdir().unwrap();
    let pool_bytes = key_bytes(10_101) + 1_000 * document_bytes(true);
    let state = indexed(&dir, 10_101, 64 << 20, pool_bytes);
    let pool = pool_of(&state);
    let other = state.aggregate_memory().limits();
    let mut held = other.buffer.lease("another request");
    held.charge(pool_bytes).unwrap();

    let started = Instant::now();
    let err = updated(&state, matching(0)).unwrap_err();
    assert!(started.elapsed() < Duration::from_secs(2), "{:?}", started.elapsed());
    assert_eq!(err.status, axum::http::StatusCode::SERVICE_UNAVAILABLE, "{}", err.message);
    assert_eq!(err.code, ErrorCode::Timeout);
    assert_eq!(err.code.retry(), Retry::Wait);
    assert_eq!(err.retry_after_secs, Some(crate::error::AGGREGATE_POOL_RETRY_AFTER_SECS));
    assert!(err.message.starts_with("what the write holds needed "), "{}", err.message);
    assert!(err.message.contains("aggregate.memory_pool_bytes"), "{}", err.message);
    assert!(
        err.message.contains("retry later, or hold less: narrow the filter on the indexed field so that its range is smaller"),
        "{}",
        err.message
    );
    assert!(!err.message.contains("$match"), "{}", err.message);
    assert_eq!(pool.used(), pool_bytes, "only the other request's bytes are left");
    assert_eq!((pool.pool_refusals(), pool.limit_refusals()), (1, 0));
    assert_eq!(changed(&state), 0, "nothing was written");
    drop(held);
    assert_eq!(updated(&state, matching(0)).unwrap()["matched"], 10_101);
    assert_eq!(pool.used(), 0);
}

/// Run `update` on a thread of its own, stopped by `key_hooks` once it holds `at` bytes of keys:
/// the thread says so on the first channel and goes on when it is sent something on the second.
struct Gated {
    reached: mpsc::Receiver<()>,
    go: mpsc::Sender<()>,
    thread: std::thread::JoinHandle<(Result<Value, ApiError>, Duration)>,
}

fn gated(state: &SharedState, filter: Value, at: usize) -> Gated {
    let (reached_tx, reached) = mpsc::channel();
    let (go, go_rx) = mpsc::channel();
    let state = Arc::clone(state);
    let thread = std::thread::spawn(move || {
        let mut gate = Some((reached_tx, go_rx));
        key_hooks::after_each_key(move |held| {
            if held >= at
                && let Some((reached, go)) = gate.take()
            {
                reached.send(()).unwrap();
                go.recv().unwrap();
            }
        });
        let started = Instant::now();
        let result = updated(&state, filter);
        (result, started.elapsed())
    });
    Gated { reached, go, thread }
}

#[test]
fn a_write_never_waits_for_the_pool_even_when_it_is_the_oldest_holder() {
    // The write holds half its keys and is stopped; another request takes the rest of the
    // pool. A `find` that was the older holder would wait for it (and is answered when the
    // other lets go). A write holds the single writer, so it is refused `503` at once.
    let dir = tempfile::tempdir().unwrap();
    let state = indexed(&dir, 10_101, 64 << 20, key_bytes(10_101) + key_bytes(100));
    let pool = pool_of(&state);

    let write = gated(&state, rejecting(0), key_bytes(10_050));
    write.reached.recv_timeout(Duration::from_secs(60)).unwrap();
    assert_eq!(pool.holders(), 1);
    let other = state.aggregate_memory().limits();
    let mut young = other.buffer.lease("another request");
    young.charge(pool.cap() - pool.used()).unwrap();
    assert_eq!(pool.used(), pool.cap());

    write.go.send(()).unwrap();
    let (result, took) = write.thread.join().unwrap();
    let err = result.unwrap_err();
    assert_eq!(err.status, axum::http::StatusCode::SERVICE_UNAVAILABLE, "{}", err.message);
    assert_eq!(err.code.retry(), Retry::Wait);
    assert!(err.message.starts_with("what the write holds needed "), "{}", err.message);
    assert!(took < Duration::from_secs(4), "{took:?}: it did not wait for the pool");
    assert_eq!(pool.pool_refusals(), 1);
    assert_eq!(pool.used(), young.bytes(), "it gave back all it held");
    drop(young);
    assert_eq!((pool.used(), pool.holders()), (0, 0));
}

fn in_a_request<T>(left: Duration, work: impl FnOnce() -> T) -> T {
    tokio::runtime::Builder::new_current_thread().build().unwrap().block_on(
        crate::limits::as_a_request(Instant::now() + left, Duration::from_secs(30), async {
            work()
        }),
    )
}

#[test]
fn a_multi_write_keeps_its_lease_at_the_most_it_held_until_the_request_is_over() {
    // 10,101 entries in chunks of 4,000: the whole range is gathered for each of the three
    // chunks. The pool is exactly what the first chunk needs: its keys and 4,000 documents.
    // The lease is made in the first chunk, stands at that between the chunks, is not asked
    // for more by the second and third, and goes back when the request is answered.
    let dir = tempfile::tempdir().unwrap();
    let most = key_bytes(10_101) + 4_000 * document_bytes(true);
    let state = indexed(&dir, 10_101, most, most);
    state.engine.set_multi_chunk_docs(4_000);
    let pool = pool_of(&state);
    let between = Arc::new(AtomicUsize::new(usize::MAX));
    let (seen, watched) = (Arc::clone(&between), pool.clone());
    state.engine.before_next_continuing_write(move || {
        seen.store(watched.used(), Ordering::SeqCst);
    });
    let answered = updated(&state, matching(0)).unwrap();
    assert_eq!(
        (answered["matched"].clone(), answered["modified"].clone(), answered["commits"].clone()),
        (json!(10_101), json!(10_101), json!(3))
    );
    assert_eq!(
        between.load(Ordering::SeqCst),
        most,
        "between the chunks the lease stands at the most the request held"
    );
    assert_eq!(pool.used(), 0, "and it is given back at the end");
    assert_eq!(pool.holders(), 0);
    assert_eq!(changed(&state), 10_101);
}

/// What the budget counts for one document of `indexed` when a write keeps its stored body
/// beside it (a chunk of `update` or `delete`), and when it does not (what a sort keeps).
fn document_bytes(with_body: bool) -> usize {
    bytes_of(&doc! { "_id": 5_i64, "t": 5_i64, "u": 5_i64 }, with_body)
}

fn bytes_of(document: &Document, with_body: bool) -> usize {
    let body = if with_body { bson::serialize_to_vec(document).unwrap().len() } else { 0 };
    kimmy_query::budget::held_bytes(document) + kimmy_query::budget::held_blob(body)
}

#[test]
#[ignore = "time (33 s in a debug build); run in release by CI's decimal job"]
fn the_documents_a_chunk_matches_are_charged_on_the_lease_by_the_byte() {
    // 10,101 entries in chunks of 1,000: the lease is made at the 10,001st key of the first
    // gather, and the first chunk holds all the keys and, at the most, 1,000 matched documents
    // with their bodies. A limit of exactly that answers the whole request, eleven chunks, since
    // the lease stands at it. With room for fewer documents the chunk ends before the one that
    // passes the limit and the request goes on, so the limit moves the commits and refuses
    // nothing but a first document: 777 documents are a thirteenth of them, and a byte under
    // that leaves room for 776 and one more commit.
    let (keys, one) = (key_bytes(10_101), document_bytes(true));
    let dir = tempfile::tempdir().unwrap();
    let state = indexed(&dir, 10_101, keys + 1_000 * one, 64 << 20);
    let answered = updated(&state, matching(0)).unwrap();
    assert_eq!((&answered["matched"], &answered["commits"]), (&json!(10_101), &json!(11)));
    assert_eq!(pool_of(&state).used(), 0);

    let dir = tempfile::tempdir().unwrap();
    let state = indexed(&dir, 10_101, keys + one - 1, 64 << 20);
    let log = oplog_len(&state);
    let err = updated(&state, matching(0)).unwrap_err();
    assert_eq!(err.status, axum::http::StatusCode::PAYLOAD_TOO_LARGE, "{}", err.message);
    assert_eq!(held_in(&err), keys + one, "refused at the document that passes the limit");
    assert_eq!((changed(&state), oplog_len(&state)), (0, log), "nothing was written");
    assert_eq!(pool_of(&state).used(), 0);

    // A delete holds the same.
    let err = deleted(&state, matching(0)).unwrap_err();
    assert_eq!(held_in(&err), keys + one);
    assert_eq!(pool_of(&state).limit_refusals(), 2);

    for (limit, commits) in [(keys + 777 * one, 13), (keys + 777 * one - 1, 14)] {
        let dir = tempfile::tempdir().unwrap();
        let state = indexed(&dir, 10_101, limit, 64 << 20);
        let answered = updated(&state, matching(0)).unwrap();
        assert_eq!((&answered["matched"], &answered["commits"]), (&json!(10_101), &json!(commits)));
        assert_eq!(changed(&state), 10_101);
        // `x` makes each document larger, and a delete holds that.
        let one = bytes_of(&doc! { "_id": 5_i64, "t": 5_i64, "u": 5_i64, "x": 5_i64 }, true);
        let answered = deleted(&state, matching(0)).unwrap();
        // The range is gathered again after each thousand, and has the keys of those that are left:
        // the more are gone, the more documents have room beside them.
        let (mut left, mut commits) = (10_101, 0);
        while left > 0 {
            let room = ((limit - key_bytes(left)) / one).min(1_000);
            let gathered_for = 1_000_usize.div_ceil(room);
            commits += gathered_for.min(left.div_ceil(room));
            left = left.saturating_sub(gathered_for * room);
        }
        assert_eq!(answered["deleted"], 10_101);
        assert_eq!(answered["commits"], commits);
        assert_eq!((pool_of(&state).limit_refusals(), pool_of(&state).used()), (0, 0));
    }

    // A range within what a write may match unpooled has no lease, and its documents are held
    // as they always were, uncharged, under a limit of nothing.
    let dir = tempfile::tempdir().unwrap();
    let state = indexed(&dir, 10_101, 0, 0);
    let answered = updated(&state, matching(101)).unwrap();
    assert_eq!(answered["matched"], 10_000);
    assert_eq!((pool_of(&state).limit_refusals(), pool_of(&state).holders()), (0, 0));
}

#[test]
fn a_sort_charges_the_one_match_it_holds_and_not_its_body() {
    // A `find_and_modify` that sorts looks at every match and holds the best one so far: of the
    // 9,045 matches among the 10,051 entries of the range here, one, without its stored body.
    // The keys of the gather are held beside it while they are read. Under the descending sort
    // each match is better than the one before and takes its place, and the peak is the same.
    let total = 10_051;
    let wanted = json!({ "t": { "$gte": 50 }, "u": { "$ne": 0 } });
    let peak = key_bytes(total) + document_bytes(false);
    for (sort, best) in [(json!({ "t": 1 }), 51), (json!({ "t": -1 }), 10_099)] {
        let chosen = |limit: usize| {
            let dir = tempfile::tempdir().unwrap();
            let state = indexed(&dir, 10_101, limit, 64 << 20);
            let spec = FindAndModifySpec {
                filter: Some(wanted.clone()),
                sort: Some(sort.clone()),
                update: Some(set_x()),
                ..Default::default()
            };
            let answer = find_and_modify(&state, &root(), "app", "orders", spec);
            assert_eq!(pool_of(&state).used(), 0);
            (answer, changed(&state))
        };
        let (answer, written) = chosen(peak);
        let answer = answer.unwrap();
        assert_eq!((&answer["matched"], &answer["document"]["_id"]), (&json!(1), &json!(best)));
        assert_eq!(written, 1);

        let (refused, written) = chosen(peak - 1);
        let err = refused.unwrap_err();
        assert_eq!(err.status, axum::http::StatusCode::PAYLOAD_TOO_LARGE, "{}", err.message);
        assert_eq!(held_in(&err), peak, "refused at the first match");
        assert_eq!(written, 0, "nothing was written");
    }
}

#[test]
fn a_pool_another_request_takes_between_the_chunks_does_not_refuse_the_later_ones() {
    // The pool is what the first chunk needs. Between the first chunk and the second another
    // request takes whatever the pool has free, and keeps it to the end. Were the lease given back
    // between the chunks that would be all of it, and the second chunk, after a commit, would be
    // refused (`500 partially_applied`) for a pool it had already been given; the lease stands,
    // so the second and third chunks ask for nothing.
    let dir = tempfile::tempdir().unwrap();
    let state = indexed(&dir, 10_101, 64 << 20, key_bytes(10_101) + 4_000 * document_bytes(true));
    state.engine.set_multi_chunk_docs(4_000);
    let pool = pool_of(&state);
    let other = state.aggregate_memory().limits();
    let taken = Arc::new(std::sync::Mutex::new(None));
    let (slot, watched) = (Arc::clone(&taken), pool.clone());
    state.engine.before_next_continuing_write(move || {
        let mut lease = other.buffer.lease("another request");
        lease.charge(watched.cap() - watched.used()).unwrap();
        *slot.lock().unwrap() = Some(lease);
    });
    let answered = updated(&state, matching(0)).unwrap();
    assert_eq!(answered["commits"], 3);
    assert_eq!(pool.used(), taken.lock().unwrap().as_ref().unwrap().bytes());
    taken.lock().unwrap().take();
    assert_eq!(pool.used(), 0);
}

#[test]
fn a_later_chunk_whose_range_has_outgrown_the_lease_is_partly_applied_with_the_refusal_as_cause() {
    // Between the first chunk and the second documents enter the range. The lease stands at the
    // keys and documents of the first chunk, and the limit with it. Where the keys of the second
    // come to more than that alone, the refusal is after a commit: `500 partially_applied`, retry
    // `verify`, with the first chunk counted and the refusal as the cause. A range that had not
    // grown asked the pool for nothing (the test before).
    let grown = |dir: &tempfile::TempDir, more: Vec<Document>| {
        let limit = key_bytes(10_101) + 4_000 * document_bytes(true);
        let state = indexed(dir, 10_101, limit, 64 << 20);
        state.engine.set_multi_chunk_docs(4_000);
        let (engine, meta) =
            (Arc::clone(&state.engine), state.engine.get_collection("app", "orders"));
        let meta = meta.unwrap();
        state.engine.before_next_continuing_write(move || {
            engine.insert_many(&meta, more).unwrap();
        });
        state
    };
    let dir = tempfile::tempdir().unwrap();
    // The longer the `_id`, the fewer it takes.
    let too_many = 4_000 * document_bytes(true) / held_set_key(900) + 1;
    let more = (0..too_many).map(|i| doc! { "_id": format!("{i:0900}"), "t": 20_000, "u": 0 });
    let state = grown(&dir, more.collect());
    let err = updated(&state, matching(0)).unwrap_err();
    assert_eq!(err.status, axum::http::StatusCode::INTERNAL_SERVER_ERROR, "{}", err.message);
    assert_eq!(err.code, ErrorCode::PartiallyApplied);
    assert_eq!(err.code.retry(), Retry::Verify);
    let extra = err.extra.as_ref().unwrap();
    assert_eq!(extra["applied"]["matched"], 4_000);
    assert_eq!(extra["applied"]["commits"], 1);
    assert_eq!(extra["cause"]["code"], "answer_too_large");
    assert!(extra["cause"]["message"].as_str().unwrap().starts_with("what the write holds is "));
    assert_eq!(changed(&state), 4_000, "the first chunk stands, and nothing after it");
    assert_eq!(pool_of(&state).used(), 0);

    // With 100 keys more there is room for all of its documents but a few. It ends before these,
    // and the request goes on.
    let dir = tempfile::tempdir().unwrap();
    let more = (20_000..20_100).map(|i| doc! { "_id": i, "t": i, "u": 0 });
    let state = grown(&dir, more.collect());
    let answered = updated(&state, matching(0)).unwrap();
    assert_eq!((&answered["matched"], &answered["commits"]), (&json!(10_101), &json!(3)));
    assert_eq!(changed(&state), 10_101, "and none that came after it began");
    assert_eq!((pool_of(&state).limit_refusals(), pool_of(&state).used()), (0, 0));
}

#[test]
fn a_write_may_keep_its_keys_across_commits_only_once_they_are_charged() {
    use kimmy_storage::KeyHold;
    let memory = AggregateMemory::new(64 << 20, 64 << 20);
    let keys = super::IndexKeys::of_a_write(&memory);
    for n in 0..=FREE {
        assert!(!KeyHold::is_charged(&keys), "{n}");
        KeyHold::take(&keys, 5).unwrap();
    }
    assert!(KeyHold::is_charged(&keys));
}

#[test]
fn a_pool_that_others_keep_full_leaves_a_write_its_commits_of_one_document() {
    // The pool has room for the keys and one document. Each commit is of one, and the range is
    // gathered once for a thousand of them and not for each: there can be millions of keys.
    let one = document_bytes(true);
    let dir = tempfile::tempdir().unwrap();
    let pool = 4 * key_bytes(10_101);
    let state = indexed(&dir, 10_101, 64 << 20, pool);
    let other = state.aggregate_memory().limits();
    let mut others = other.buffer.lease("another request");
    others.charge(pool - key_bytes(10_101) - one).unwrap();
    let gathered = std::rc::Rc::new(std::cell::Cell::new(0));
    let count = std::rc::Rc::clone(&gathered);
    key_hooks::after_each_key(move |_| count.set(count.get() + 1));
    let fives = || json!({ "t": { "$gte": 0 }, "u": 5 });
    let moves = json!({ "$inc": { "t": 1 }, "$set": { "x": 1 } });
    let answered = update(&state, &root(), "app", "orders", &moves, write(fives(), true)).unwrap();
    assert_eq!((&answered["matched"], &answered["modified"]), (&json!(1_010), &json!(1_010)));
    assert_eq!(answered["commits"], 1_010);
    assert_eq!(gathered.get(), 2 * 10_101, "once for each thousand");
    assert_eq!((changed(&state), pool_of(&state).pool_refusals()), (1_010, 0));
    // Each was moved once in the index that it was found by.
    let meta = state.engine.get_collection("app", "orders").unwrap();
    for i in (5..10_101).step_by(10) {
        let doc = state.engine.get(&meta, &DocId::Int64(i)).unwrap().unwrap();
        assert_eq!(doc.get_i64("t").unwrap(), i + 1, "{doc}");
    }

    // A byte less and the first document finds no room: refused at once, nothing written, also
    // where the write is of one document.
    others.charge(1).unwrap();
    let log = oplog_len(&state);
    for multi in [true, false] {
        let err = update(&state, &root(), "app", "orders", &moves, write(fives(), multi));
        let err = err.unwrap_err();
        assert_eq!((err.code, err.code.retry()), (ErrorCode::Timeout, Retry::Wait), "{multi}");
        assert_eq!(oplog_len(&state), log, "{multi}");
    }
    assert_eq!(pool_of(&state).pool_refusals(), 2);
}

/// A document of `indexed` with a field of 40,000 bytes: far heavier than the others.
fn heavy(i: i64) -> Document {
    doc! { "_id": i, "t": i, "u": i % 10, "pad": "p".repeat(40_000) }
}

#[test]
fn a_later_chunk_of_heavier_documents_on_a_full_pool_ends_where_that_has_no_room() {
    // The range is the same for both chunks: 10,101 entries, in chunks of 10,000. Between them
    // the 101 documents of the second chunk are replaced by ones of 40,000 bytes, so the second
    // chunk's keys and documents come to more than the first's, and that is what the lease is
    // asked for. A pool that covers the second chunk to the byte answers it in one commit, and
    // one with less room in as many as it takes. Were the lease asked for nothing past its mark
    // it would be one there too. Only a document that finds no room as the first of its chunk is
    // refused, after a commit: `500 partially_applied`, cause `timeout`, the first chunk counted.
    let (keys, light) = (key_bytes(10_101), document_bytes(true));
    let first = keys + 10_000 * light;
    let second = keys + 101 * bytes_of(&heavy(10_000), true);
    assert!(second > first, "the second chunk is the heavier: {second} against {first}");

    let run = |pool: usize, heavy: &dyn Fn(i64) -> Document| {
        let dir = tempfile::tempdir().unwrap();
        let state = indexed(&dir, 10_101, 64 << 20, pool);
        state.engine.set_multi_chunk_docs(10_000);
        let (engine, meta) =
            (Arc::clone(&state.engine), state.engine.get_collection("app", "orders"));
        let meta = meta.unwrap();
        let replaced: Vec<Document> = (10_000..10_101).map(heavy).collect();
        state.engine.before_next_continuing_write(move || {
            for (i, document) in (10_000..).zip(replaced) {
                engine.replace(&meta, &DocId::Int64(i), document, false).unwrap();
            }
        });
        let answered = updated(&state, matching(0));
        assert_eq!(pool_of(&state).used(), 0, "the lease is back however it ended");
        (state, answered)
    };

    // The first of the second chunk, or its 57th, is one that there is no room for at all.
    for landed in [0_i64, 56] {
        let too_heavy = |i: i64| {
            let mut doc = heavy(i);
            if i == 10_000 + landed {
                doc.insert("pad", "p".repeat(first));
            }
            doc
        };
        let (state, answered) = run(first, &too_heavy);
        let err = answered.unwrap_err();
        assert_eq!(err.status, axum::http::StatusCode::INTERNAL_SERVER_ERROR, "{}", err.message);
        assert_eq!(err.code, ErrorCode::PartiallyApplied);
        let extra = err.extra.as_ref().unwrap();
        assert_eq!(extra["applied"]["matched"], 10_000 + landed);
        assert_eq!(extra["applied"]["commits"], 1 + landed.min(1));
        assert_eq!(extra["cause"]["code"], "timeout");
        let message = extra["cause"]["message"].as_str().unwrap();
        assert!(message.starts_with("what the write holds needed "), "{message}");
        assert_eq!(
            changed(&state),
            10_000 + landed as u64,
            "what was committed stands, and no more"
        );
        assert_eq!(pool_of(&state).pool_refusals(), 1);
    }

    let of_first = (first - keys) / bytes_of(&heavy(10_000), true);
    assert!((57..101).contains(&of_first), "the premise: {of_first}");
    for (pool, commits) in [(second, 2), (second - 1, 3), (first, 3)] {
        let (state, answered) = run(pool, &heavy);
        let answered = answered.unwrap();
        assert_eq!((&answered["matched"], &answered["commits"]), (&json!(10_101), &json!(commits)));
        assert_eq!(changed(&state), 10_101);
        assert_eq!(pool_of(&state).pool_refusals(), 0);
    }
}

#[test]
fn the_other_paths_of_a_write_take_no_lease_and_touch_no_pool() {
    // A request limit of nothing and a pool of nothing: a lease that charged a single byte
    // would be refused. A scan, an `_id` lookup, a lookup of several, the free window of an
    // index range and an `explain` are all answered, no key is held, and the pool is never
    // asked.
    let dir = tempfile::tempdir().unwrap();
    let state = indexed(&dir, 300, 0, 0);
    let taken = Arc::new(AtomicUsize::new(0));
    let counted = Arc::clone(&taken);
    key_hooks::after_each_key(move |_| {
        counted.fetch_add(1, Ordering::SeqCst);
    });
    let pool = pool_of(&state);
    let p = |filter: Value| write(filter, true);

    // A collection scan: no index applies to the field.
    assert_eq!(updated(&state, json!({ "w": 1 })).unwrap()["matched"], 0);
    assert_eq!(deleted(&state, json!({ "w": 1 })).unwrap()["deleted"], 0);
    assert!(modified(&state, json!({ "w": 1 }), true).is_ok());
    // An `_id`, and several.
    assert_eq!(updated(&state, json!({ "_id": 5 })).unwrap()["matched"], 1);
    assert_eq!(updated(&state, json!({ "_id": { "$in": [9, 3] } })).unwrap()["matched"], 2);
    assert!(modified(&state, json!({ "_id": 7 }), false).is_ok());
    // Exact secondary-index equality and `$in` probes stream directly without gathering keys
    // or touching the pool (ADR-270, second addendum, item 11(b)).
    assert_eq!(updated(&state, json!({ "u": 1 })).unwrap()["matched"], 30);
    assert_eq!(updated(&state, json!({ "u": { "$in": [2, 3] } })).unwrap()["matched"], 60);
    assert!(modified(&state, json!({ "u": 4 }), false).is_ok());
    // An explain, which does not write.
    let explained = WriteParams { explain: true, ..p(matching(0)) };
    assert!(update(&state, &root(), "app", "orders", &set_x(), explained).is_ok());
    let explained = WriteParams { explain: true, ..p(matching(0)) };
    assert!(delete(&state, &root(), "app", "orders", explained).is_ok());
    assert_eq!(taken.load(Ordering::SeqCst), 0, "no key was held");
    assert_eq!(
        (pool.used(), pool.limit_refusals(), pool.pool_refusals(), pool.holders()),
        (0, 0, 0, 0)
    );

    // An index range within the free window takes keys and not the pool.
    assert_eq!(updated(&state, matching(0)).unwrap()["matched"], 300);
    assert!(taken.load(Ordering::SeqCst) >= 300, "the keys were held");
    assert_eq!(
        (pool.used(), pool.limit_refusals(), pool.pool_refusals(), pool.holders()),
        (0, 0, 0, 0)
    );
}

#[test]
fn exact_index_write_past_free_window_streams_with_zero_limit_and_zero_pool() {
    // More than `FREE` (10,000) documents under a single exact key (`status: "pending"`), with a
    // zero request limit and a zero pool: both a single-document queue claim (`multi: false`, plus
    // `find_and_modify`) and `multi: true` updates over single-probe and `$in` exact plans must
    // stream directly without gathering keys or refusing with 413/503.
    let dir = tempfile::tempdir().unwrap();
    let state = live_state(&dir);
    state.set_aggregate_memory(AggregateMemory::new(0, 0));
    state.engine.create_collection("app", "jobs").unwrap();
    state
        .engine
        .create_index(
            "app",
            "jobs",
            vec![kimmy_storage::IndexField::ascending("status")],
            false,
            None,
        )
        .unwrap();
    let meta = state.engine.get_collection("app", "jobs").unwrap();
    let pending = (FREE + 105) as i64;
    let retry = 100_i64;
    let mut docs = Vec::with_capacity((pending + retry) as usize);
    for i in 0..pending {
        if i == pending - 1 {
            docs.push(doc! { "_id": i, "status": "pending", "target": true });
        } else {
            docs.push(doc! { "_id": i, "status": "pending" });
        }
    }
    for i in pending..(pending + retry) {
        docs.push(doc! { "_id": i, "status": "retry" });
    }
    state.engine.insert_many(&meta, docs).unwrap();

    let taken = Arc::new(AtomicUsize::new(0));
    let counted = Arc::clone(&taken);
    key_hooks::after_each_key(move |_| {
        counted.fetch_add(1, Ordering::SeqCst);
    });
    let pool = pool_of(&state);

    // Single-document claim (`multi: false`) on a queue deeper than `FREE`.
    let claim = update(
        &state,
        &root(),
        "app",
        "jobs",
        &json!({ "$set": { "status": "claimed" } }),
        write(json!({ "status": "pending" }), false),
    )
    .unwrap();
    assert_eq!((&claim["matched"], &claim["modified"]), (&json!(1), &json!(1)));

    // `find_and_modify` streaming past > `FREE` index entries to match the tail document.
    let fam = find_and_modify(
        &state,
        &root(),
        "app",
        "jobs",
        FindAndModifySpec {
            filter: Some(json!({ "status": "pending", "target": true })),
            update: Some(json!({ "$set": { "status": "claimed" } })),
            ..Default::default()
        },
    )
    .unwrap();
    assert_eq!((&fam["matched"], &fam["modified"]), (&json!(1), &json!(1)));

    // `multi: true` update over all remaining > 10,000 pending documents.
    let remaining_pending = pending - 2;
    assert!(remaining_pending as usize > FREE);
    let multi = update(
        &state,
        &root(),
        "app",
        "jobs",
        &json!({ "$set": { "x": 1 } }),
        write(json!({ "status": "pending" }), true),
    )
    .unwrap();
    assert_eq!(
        (&multi["matched"], &multi["modified"]),
        (&json!(remaining_pending), &json!(remaining_pending))
    );

    // `multi: true` update over an exact `$in` union of > 10,000 documents.
    let union_total = remaining_pending + retry;
    let union = update(
        &state,
        &root(),
        "app",
        "jobs",
        &json!({ "$set": { "y": 1 } }),
        write(json!({ "status": { "$in": ["pending", "retry"] } }), true),
    )
    .unwrap();
    assert_eq!((&union["matched"], &union["modified"]), (&json!(union_total), &json!(union_total)));

    assert_eq!(taken.load(Ordering::SeqCst), 0, "exact streaming past FREE must gather zero keys");
    assert_eq!(
        (pool.used(), pool.limit_refusals(), pool.pool_refusals(), pool.holders()),
        (0, 0, 0, 0)
    );
}

#[test]
fn the_documents_without_a_key_are_gathered_once_and_not_for_each_range() {
    let dir = tempfile::tempdir().unwrap();
    let state = live_state(&dir);
    state.engine.create_collection("app", "jobs").unwrap();
    let index = ["t", "a", "b"].map(kimmy_storage::IndexField::ascending).to_vec();
    state.engine.create_index("app", "jobs", index, false, None).unwrap();
    let meta = state.engine.get_collection("app", "jobs").unwrap();
    // Thirty with a key, and twenty with a list at two paths of the index, which have none.
    let keyed = (0..30).map(|i| doc! { "_id": i, "t": "k", "a": i, "b": 1 });
    state.engine.insert_many(&meta, keyed.collect()).unwrap();
    for i in 30..50_i64 {
        // As another member sends them, whose collection has no such index.
        let doc = doc! { "_id": i, "t": "k", "a": [i, 1], "b": [1, 2] };
        let remote = kimmy_core::OplogEntry {
            stamp: kimmy_core::Stamp::new(
                kimmy_core::Hlc::new(i as u64, 0),
                kimmy_core::NodeId::from_bytes([7; 16]),
                kimmy_core::Epoch::ZERO,
            ),
            kind: kimmy_core::OpKind::Insert,
            collection: meta.id,
            doc_id: Some(kimmy_core::DocId::Int64(i)),
            body: Some(bson::serialize_to_vec(&doc).unwrap()),
            meta: None,
        };
        state.engine.apply_remote(&meta, &remote).unwrap();
    }
    assert_eq!(state.engine.unkeyed_count(&meta, meta.indexes[0].id).unwrap(), 20);

    let taken = Arc::new(AtomicUsize::new(0));
    let counted = Arc::clone(&taken);
    key_hooks::after_each_key(move |_| {
        counted.fetch_add(1, Ordering::SeqCst);
    });
    // Forty ranges, which do not name the last field and so are gathered. A write of a document
    // without a key is refused, so nothing is written.
    let values: Vec<i32> = (0..40).collect();
    let filter = json!({ "t": "k", "a": { "$in": values }, "missing": 1 });
    let answer = update(&state, &root(), "app", "jobs", &set_x(), write(filter, true)).unwrap();
    assert_eq!(answer["matched"], 0);
    assert_eq!(taken.load(Ordering::SeqCst), 50, "one key for each candidate");
}

#[test]
fn a_write_gives_its_lease_back_on_every_way_out() {
    let dir = tempfile::tempdir().unwrap();
    let state = indexed(&dir, 10_101, 64 << 20, 64 << 20);
    let pool = pool_of(&state);
    let quiet = |state: &SharedState| {
        let pool = pool_of(state);
        (pool.used(), pool.holders())
    };

    // Answered, with a lease made.
    let peak = Arc::new(AtomicUsize::new(0));
    let (seen, watched) = (Arc::clone(&peak), pool.clone());
    key_hooks::after_each_key(move |_| {
        seen.fetch_max(watched.used(), Ordering::SeqCst);
    });
    assert_eq!(updated(&state, matching(0)).unwrap()["matched"], 10_101);
    assert!(peak.load(Ordering::SeqCst) >= key_bytes(10_101), "the lease was made and charged");
    assert_eq!(quiet(&state), (0, 0));

    // An update whose operator fails on the first document, with the lease made.
    let failing = json!({ "$inc": { "t": "no" } });
    let err = update(&state, &root(), "app", "orders", &failing, write(matching(0), true));
    assert_eq!(err.unwrap_err().status, axum::http::StatusCode::BAD_REQUEST);
    assert_eq!(quiet(&state), (0, 0));

    // A commit that fails, in the second chunk: the storage failure is armed between the two.
    state.engine.set_multi_chunk_docs(1_000);
    let armer = Arc::clone(&state.engine);
    state.engine.before_next_continuing_write(move || {
        assert!(armer.arm_test_storage_failure("wal_write"));
    });
    let bump = json!({ "$inc": { "u": 1 } });
    let err = update(&state, &root(), "app", "orders", &bump, write(matching(0), true));
    assert_eq!(err.unwrap_err().code, ErrorCode::PartiallyApplied);
    assert_eq!(quiet(&state), (0, 0));
}

#[test]
fn a_panic_with_the_lease_held_gives_it_back() {
    let dir = tempfile::tempdir().unwrap();
    let state = indexed(&dir, 10_101, 64 << 20, 64 << 20);
    let pool = pool_of(&state);
    let held_when_it_panicked = Arc::new(AtomicUsize::new(0));
    let seen = Arc::clone(&held_when_it_panicked);
    key_hooks::after_each_key(move |held| {
        if held >= key_bytes(10_050) {
            seen.store(held, Ordering::SeqCst);
            panic!("a panic with keys held");
        }
    });
    let panicked = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let _ = updated(&state, matching(0));
    }));
    assert!(panicked.is_err());
    assert!(held_when_it_panicked.load(Ordering::SeqCst) >= key_bytes(10_050));
    assert_eq!((pool.used(), pool.holders()), (0, 0), "a panic gives them back too");
}

#[test]
fn a_gather_is_cut_at_the_deadline_and_ticks_for_each_entry() {
    let (small, big) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    // The filter's looks are its own, one for every 64 clauses and values it reads, counted on
    // from document to document. A document costs it six: the `$and`, the two fields, the two
    // conditions, and the one value of `t`. 32 documents are 192, three looks exactly, so a
    // multiple of 32 leaves nothing over for the run that comes next.
    let (a, b) =
        (indexed(&small, 96, 64 << 20, 64 << 20), indexed(&big, 1_120, 64 << 20, 64 << 20));
    let looks = |state: &SharedState| {
        kimmy_core::deadline::looks_of(|| {
            in_a_request(Duration::from_secs(3600), || updated(state, rejecting(0)))
        })
        .1
    };
    // 1,024 more entries cost a look each for the walk that gathers them and a look each for the
    // document read behind each, and the filter's: before the gather ticked it was the documents
    // only.
    let diff = looks(&b) - looks(&a);
    assert_eq!(diff, 2 * 1_024 + 1_024 * 6 / 64, "{diff} looks for 1,024 more entries");

    // A request with no time left is `503 timeout`, with nothing written.
    let late = in_a_request(Duration::ZERO, || updated(&b, matching(0)));
    let err = late.unwrap_err();
    assert_eq!(err.status, axum::http::StatusCode::SERVICE_UNAVAILABLE, "{}", err.message);
    assert_eq!(err.code, ErrorCode::Timeout);
    assert_eq!(changed(&b), 0);

    // A deadline that passes in the middle of the gather ends it there, before a document is
    // read: the 300th key sleeps until the request's 100 ms are over.
    let counted = Arc::new(AtomicUsize::new(0));
    let seen = Arc::clone(&counted);
    key_hooks::after_each_key(move |_| {
        if seen.fetch_add(1, Ordering::SeqCst) == 299 {
            std::thread::sleep(Duration::from_millis(150));
        }
    });
    let err = in_a_request(Duration::from_millis(100), || updated(&b, matching(0))).unwrap_err();
    assert_eq!(err.status, axum::http::StatusCode::SERVICE_UNAVAILABLE, "{}", err.message);
    assert_eq!(err.code, ErrorCode::Timeout);
    // The clock is read every so many entries (a stride that has grown over 300 quick ones),
    // so it is not the next entry that ends it, but one well before the range's 1,120.
    let ended_at = counted.load(Ordering::SeqCst);
    assert!((300..1_100).contains(&ended_at), "the gather ended at entry {ended_at}");
    assert_eq!((changed(&b), pool_of(&b).used()), (0, 0));
}

#[test]
fn a_stop_cuts_a_first_chunk_with_nothing_written_and_a_later_one_as_partly_applied() {
    // The drain deadline arrives (the engine's stop) in the middle of a gather. In the first
    // chunk the request is refused `503 node_stopping`, nothing written. In the second it has
    // written the first chunk, and ADR-192 answers `500 partially_applied`, retry `verify`,
    // with the stop as the cause and the first chunk counted; the second chunk is not half
    // done, since it wrote nothing.
    let dir = tempfile::tempdir().unwrap();
    let state = indexed(&dir, 30, 64 << 20, 64 << 20);
    state.engine.set_multi_chunk_docs(10);
    let stopper = Arc::clone(&state.engine);
    let counted = Arc::new(AtomicUsize::new(0));
    let seen = Arc::clone(&counted);
    key_hooks::after_each_key(move |_| {
        // The range is 30 keys: the first gather takes the 1st to the 30th, the second the
        // 31st to the 60th. The 35th is the fifth key of the second.
        if seen.fetch_add(1, Ordering::SeqCst) + 1 == 35 {
            stopper.set_stopping();
        }
    });
    let err = updated(&state, matching(0)).unwrap_err();
    assert_eq!(err.status, axum::http::StatusCode::INTERNAL_SERVER_ERROR, "{}", err.message);
    assert_eq!(err.code, ErrorCode::PartiallyApplied);
    let extra = err.extra.as_ref().unwrap();
    assert_eq!(
        (&extra["applied"]["matched"], &extra["applied"]["commits"]),
        (&json!(10), &json!(1))
    );
    assert_eq!(extra["cause"]["code"], "stopping");
    assert_eq!(counted.load(Ordering::SeqCst), 35, "the gather ended at the next entry");
    assert_eq!(
        changed_among(&state, 30),
        10,
        "the first chunk stands and the second wrote nothing"
    );

    let dir = tempfile::tempdir().unwrap();
    let state = indexed(&dir, 30, 64 << 20, 64 << 20);
    let stopper = Arc::clone(&state.engine);
    let counted = Arc::new(AtomicUsize::new(0));
    let seen = Arc::clone(&counted);
    key_hooks::after_each_key(move |_| {
        if seen.fetch_add(1, Ordering::SeqCst) + 1 == 5 {
            stopper.set_stopping();
        }
    });
    let err = updated(&state, matching(0)).unwrap_err();
    assert_eq!(err.status, axum::http::StatusCode::SERVICE_UNAVAILABLE, "{}", err.message);
    assert_eq!(err.code, ErrorCode::NodeStopping);
    assert_eq!(counted.load(Ordering::SeqCst), 5);
    assert_eq!(changed_among(&state, 30), 0, "nothing was written");
    assert_eq!(pool_of(&state).used(), 0);
}

#[test]
fn a_deadline_that_passes_after_the_first_commit_does_not_cut_a_later_gather() {
    // ADR-192: a request that has written something keeps going. The request's 100 ms are
    // over before the second chunk, and the second and third chunks gather and land.
    let dir = tempfile::tempdir().unwrap();
    let state = indexed(&dir, 30, 64 << 20, 64 << 20);
    state.engine.set_multi_chunk_docs(10);
    state.engine.before_next_continuing_write(|| std::thread::sleep(Duration::from_millis(250)));
    let answered = in_a_request(Duration::from_millis(100), || updated(&state, matching(0)));
    let answered = answered.unwrap();
    assert_eq!((&answered["matched"], &answered["commits"]), (&json!(30), &json!(3)));
    assert_eq!(changed(&state), 30);
}

/// An update of the document `id` of `app.orders` at one of the doors, as a request runs it: it may
/// wait.
type Write =
    fn(SharedState, i64, u64) -> futures::future::BoxFuture<'static, Result<Value, ApiError>>;
const WRITES: [(&str, Write); 2] = [
    ("update", |state, id, x| {
        Box::pin(async move {
            let (set, which) = (json!({ "$set": { "x": x } }), json!({ "_id": id }));
            super::update(&state, &root(), "app", "orders", &set, write(which, false)).await
        })
    }),
    ("find_and_modify", |state, id, x| {
        Box::pin(async move {
            let spec = FindAndModifySpec {
                filter: Some(json!({ "_id": id })),
                update: Some(json!({ "$set": { "x": x } })),
                projection: Some(json!({ "x": 1 })),
                ..Default::default()
            };
            let answer = super::find_and_modify(&state, &root(), "app", "orders", spec).await?;
            Ok(serde_json::from_str(&answer).unwrap())
        })
    }),
];
/// What all bodies may take where a [`very_large`] document is updated.
const ACCOUNT: usize = 4 << 20;

/// What the update of such a document takes of it, however large the document is.
const MOST: usize = ACCOUNT / 4 * 3;

/// `app.orders` with a document 1, whose update takes [`MOST`] of the account, and a small one, 2.
fn very_large(dir: &tempfile::TempDir) -> (SharedState, CollectionMeta) {
    let state = live_state(dir);
    state.set_request_memory(ACCOUNT);
    state.engine.set_merge_state_memory(64 << 20);
    state.engine.create_collection("app", "orders").unwrap();
    let meta = state.engine.get_collection("app", "orders").unwrap();
    for doc in [doc! { "_id": 1i64, "l": vec![doc! {}; 20_000] }, doc! { "_id": 2i64 }] {
        state.engine.insert(&meta, doc).unwrap();
    }
    (state, meta)
}

/// The bodies of other requests and the update of a very large document draw from one account
/// (ADR-334): the update waits for it before it has the writer, so that others write meanwhile, and
/// holds it for as long as it writes. An ordinary update asks for nothing, and one whose own body
/// has a share already does not wait for more.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_update_of_a_very_large_document_waits_for_the_bodies_and_not_with_the_writer() {
    use crate::request_memory::{Door, RequestMemory, give_back_after, keep_for_a_test};
    for (name, write) in WRITES {
        let dir = tempfile::tempdir().unwrap();
        let (state, meta) = very_large(&dir);
        let held = Arc::new(AtomicUsize::new(0));
        let (of, seen) = (Arc::downgrade(state.request_memory()), Arc::clone(&held));
        state.engine.set_room_of_large_writes(move |_| {
            let held = of.upgrade().map_or(0, |of: Arc<RequestMemory>| of.held());
            seen.store(held, Ordering::SeqCst);
            Ok(Box::new(()))
        });
        let x_of = |id: i64| {
            let doc = state.engine.get(&meta, &DocId::Int64(id)).unwrap().unwrap();
            doc.get("x").and_then(|x| x.as_i64().or(x.as_i32().map(i64::from)))
        };

        let bodies = state.request_memory().take(Door::Insert, ACCOUNT / 2, None).await.unwrap();
        let large = tokio::spawn(write(state.clone(), 1, 1));
        // It waits: what is set aside for it counts as held.
        let from = Instant::now();
        while state.request_memory().held() < ACCOUNT {
            assert!(from.elapsed() < Duration::from_secs(20), "{name}: it does not wait");
            assert!(!large.is_finished(), "{name}: it did not wait");
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        write(state.clone(), 2, 1).await.unwrap();
        assert_eq!((x_of(1), x_of(2)), (None, Some(1)), "{name}: a small one goes on meanwhile");
        assert!(!large.is_finished(), "{name}");

        // One that holds a share itself goes on without another.
        give_back_after(async {
            keep_for_a_test(bodies);
            write(state.clone(), 1, 2).await.unwrap();
        })
        .await;
        large.await.unwrap().unwrap();
        assert_eq!(x_of(1), Some(1), "{name}: the one that waited came last");
        assert_eq!(held.load(Ordering::SeqCst), MOST, "{name}: held as it writes");
        assert_eq!(state.request_memory().held(), 0, "{name}: and given back");
    }
}

/// An update that waits longer than its request may is refused, and has written nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_update_of_a_very_large_document_is_refused_when_the_bodies_keep_their_memory() {
    let dir = tempfile::tempdir().unwrap();
    let (state, _) = very_large(&dir);
    let door = crate::request_memory::Door::Insert;
    let _bodies = state.request_memory().take(door, ACCOUNT / 2, None).await.unwrap();
    let before = oplog_len(&state);
    let work = WRITES[0].1(state.clone(), 1, 1);
    let refused = crate::limits::within_request_deadline(Duration::from_millis(500), work).await;
    let refused = refused.unwrap().unwrap_err();
    assert_eq!(refused.code, ErrorCode::Timeout, "{refused:?}");
    assert!(refused.message.contains("very large document"), "{}", refused.message);
    assert_eq!((oplog_len(&state), state.request_memory().refusals()), (before, 1));
}

/// Any number of such updates may wait: none takes a thread for it, so the request that has the
/// account goes on to its end, and gives it back. Here more than six times as many wait as the runtime
/// has threads, and no more than that: each waits 27 s at most, and the last one waits for all. They
/// get their turn in the order they came in, and so do the bodies of an insert and of a read that come
/// between them.
#[test]
fn updates_that_wait_leave_the_threads_to_the_request_they_wait_for() {
    use futures::StreamExt;

    use crate::request_memory::Door;
    const MANY: usize = 40;
    const AN_INSERT: usize = 14;
    const A_READ: usize = 27;
    for (name, write) in WRITES {
        let (done, is_done) = mpsc::channel();
        // Were the threads all taken nothing would end, the runtime's own shutdown neither.
        std::thread::spawn(move || {
            let mut runtime = tokio::runtime::Builder::new_multi_thread();
            let runtime = runtime.worker_threads(2).max_blocking_threads(4).enable_all();
            runtime.build().unwrap().block_on(async move {
                let dir = tempfile::tempdir().unwrap();
                let (state, meta) = very_large(&dir);
                let memory = Arc::clone(state.request_memory());
                let bodies = memory.take(Door::Insert, ACCOUNT / 2, None).await.unwrap();
                let waiting: Vec<_> = (0..MANY)
                    .map(|nth| {
                        let (state, x) = (state.clone(), nth as u64);
                        let (memory, meta) = (Arc::clone(&memory), meta.clone());
                        // When it wrote, and what the body saw that is served between them.
                        let mut work: futures::future::BoxFuture<'static, _> =
                            Box::pin(async move {
                                let body = match nth {
                                    AN_INSERT => Some(Door::Insert),
                                    A_READ => Some(Door::Other),
                                    _ => None,
                                };
                                if let Some(door) = body {
                                    let _body = memory.take(door, ACCOUNT, None).await.unwrap();
                                    let id = DocId::Int64(1);
                                    let doc = state.engine.get(&meta, &id).unwrap().unwrap();
                                    let x = doc.get("x").unwrap();
                                    let x = x.as_i64().or(x.as_i32().map(i64::from));
                                    assert_eq!(x, Some(nth as i64 - 1), "a body in its turn");
                                    return None;
                                }
                                let answer = write(state, 1, x).await.unwrap();
                                assert_eq!(answer["modified"], 1);
                                let stamp = answer["stamp"].as_str().unwrap();
                                Some(kimmy_core::DocVersion::decode(stamp).unwrap().stamp())
                            });
                        // They come one after the other, each on a worker of its own if it may.
                        assert!(futures::FutureExt::now_or_never(&mut work).is_none());
                        tokio::spawn(work)
                    })
                    .collect();
                // The request that has the account waits for something and goes on.
                tokio::spawn(async move {
                    tokio::time::sleep(Duration::from_millis(100)).await;
                    drop(bodies);
                });
                let mut waiting = futures::stream::iter(waiting).buffered(MANY);
                let mut wrote = Vec::new();
                while let Some(ended) = waiting.next().await {
                    wrote.extend(ended.unwrap());
                }
                assert_eq!(wrote.len(), MANY - 2);
                assert!(wrote.is_sorted(), "those that came first write first");
                assert_eq!(memory.held(), 0);
            });
            let _ = done.send(());
        });
        let ended = is_done.recv_timeout(Duration::from_secs(60));
        ended.unwrap_or_else(|e| panic!("{name}: {e}: the updates that wait keep each other"));
    }
}
