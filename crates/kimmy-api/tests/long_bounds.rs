//! A `$in` behind a long equality, over an index that holds entries (ADR-320): the scan does not
//! hold the equality once for each value, and what is read, in which order, and what is written
//! is what it is behind a short one, whose probes are all held open.
//!
//! The heap is counted through the global allocator, for the thread that asks alone.

use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;
use std::sync::Arc;

use bson::{Bson, Document, doc};
use kimmy_api::exec::{self, FindAndModifySpec, FindParams, WriteParams};
use kimmy_api::state::Auth;
use kimmy_core::{DocId, Epoch, Hlc, NodeId, OpKind, OplogEntry, Stamp};
use kimmy_storage::{Engine, IndexField};
use serde_json::{Value, json};

struct Counting;

thread_local! {
    static LIVE: Cell<isize> = const { Cell::new(0) };
    static MOST: Cell<isize> = const { Cell::new(0) };
}

fn count(bytes: isize) {
    // Nothing is counted while the thread ends.
    let _ = LIVE.try_with(|live| {
        live.set(live.get() + bytes);
        let _ = MOST.try_with(|most| most.set(most.get().max(live.get())));
    });
}

// SAFETY: every call is forwarded to `System`, unchanged; the counters only
// observe the sizes.
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        count(layout.size() as isize);
        // SAFETY: the caller's contract for `alloc` is passed on as is.
        unsafe { System.alloc(layout) }
    }

    unsafe fn dealloc(&self, p: *mut u8, layout: Layout) {
        // SAFETY: as above.
        unsafe { System.dealloc(p, layout) };
        count(-(layout.size() as isize));
    }
}

#[global_allocator]
static ALLOCATOR: Counting = Counting;

fn root() -> Auth {
    Auth(kimmy_auth::Principal::insecure_root())
}

fn state(dir: &tempfile::TempDir) -> kimmy_api::SharedState {
    let engine = Arc::new(Engine::open(&dir.path().join("kimmy.redb")).unwrap());
    let tokens =
        kimmy_auth::TokenIssuer::new("an-adequately-long-test-secret-for-long-bounds", 3600);
    kimmy_api::state(engine, tokens.unwrap(), true, kimmy_api::RateLimits::disabled()).unwrap()
}

/// A collection of `docs` under an index on `t` and `a`, in both directions of `a`.
fn collection(state: &kimmy_api::SharedState, name: &str, docs: Vec<Document>) {
    let engine = &state.engine;
    engine.create_collection("app", name).unwrap();
    let index =
        |descending| vec![IndexField::ascending("t"), IndexField { path: "a".into(), descending }];
    engine.create_index("app", name, index(name.ends_with('d')), false, None).unwrap();
    engine.insert_many(&engine.get_collection("app", name).unwrap(), docs).unwrap();
}

/// The requests that read by `_id` or write over an index.
#[derive(Clone, Copy, Debug)]
enum Ask {
    Find,
    Update { multi: bool },
    FindAndModify,
    FindAndModifySorted,
    Delete { multi: bool },
}

fn ask(state: &kimmy_api::SharedState, coll: &str, what: Ask, filter: &Value) -> Value {
    let filter = Some(filter.clone());
    let update = json!({ "$inc": { "n": 1 } });
    let modify = |sort| FindAndModifySpec {
        filter: filter.clone(),
        update: Some(update.clone()),
        sort,
        ..Default::default()
    };
    match what {
        Ask::Find => {
            let params = FindParams { filter, limit: Some(5), explain: true, ..Default::default() };
            exec::find(state, &root(), "app", coll, params)
        }
        Ask::Update { multi } => {
            let params = WriteParams { filter, multi, ..Default::default() };
            exec::update(state, &root(), "app", coll, &update, params)
        }
        Ask::FindAndModify => exec::find_and_modify(state, &root(), "app", coll, modify(None)),
        Ask::FindAndModifySorted => {
            let sort = json!({ "b": 1, "_id": -1 });
            exec::find_and_modify(state, &root(), "app", coll, modify(Some(sort)))
        }
        Ask::Delete { multi } => {
            let params = WriteParams { filter, multi, ..Default::default() };
            exec::delete(state, &root(), "app", coll, params)
        }
    }
    .unwrap_or_else(|e| panic!("{what:?} on {coll}: {}", e.message))
}

const ALL: [Ask; 7] = [
    Ask::Find,
    Ask::Update { multi: true },
    Ask::Update { multi: false },
    Ask::FindAndModify,
    Ask::FindAndModifySorted,
    Ask::Delete { multi: false },
    Ask::Delete { multi: true },
];

#[test]
fn a_scan_does_not_hold_the_equality_for_each_value_behind_it() {
    const LONG: usize = 100_000;
    const VALUES: usize = 1_000;
    let dir = tempfile::tempdir().unwrap();
    let state = state(&dir);
    let text = "x".repeat(LONG);
    let docs = (0..500).map(|i| doc! { "_id": i, "t": "x", "a": i, "b": 0 });
    let long = (500..510).map(|i| doc! { "_id": i, "t": &text, "a": i, "b": 0 });
    collection(&state, "c", docs.chain(long).collect());

    // The numbers of the documents and of none of them.
    let filter = json!({ "t": text, "a": { "$in": (500..500 + VALUES).collect::<Vec<_>>() } });
    let taken = ALL.map(|what| {
        MOST.set(LIVE.get());
        let before = LIVE.get();
        let answer = ask(&state, "c", what, &filter);
        let found = answer["count"].as_u64().or(answer["matched"].as_u64());
        let found = found.or(answer["deleted"].as_u64());
        assert!(found > Some(0), "{what:?} finds documents: {answer}");
        (what, (MOST.get() - before) / LONG as isize)
    });
    // The request, the plan, a page of the documents and what a write makes of them: a few dozen
    // copies of the text, whatever the number of the values.
    assert!(
        taken.iter().all(|(_, copies)| *copies < VALUES as isize / 5),
        "the most copies of the text at once, of {VALUES} values: {taken:?}"
    );
}

/// The documents of the comparison with `text` for the one value of `t` that is asked for:
/// several to a value of `a`, lists of values, and others.
fn documents(text: &str) -> Vec<Document> {
    (0..90)
        .map(|i: i32| {
            // Not in the order of `a`.
            let a = match i * 7 % 10 {
                0 => Bson::Array(vec![(i % 4).into(), (i % 9).into(), 700.into()]),
                n => Bson::Int32((i + n) % 13),
            };
            let t = if i % 11 == 5 { "other" } else { text };
            doc! { "_id": i, "t": t, "a": a, "b": i % 3, "n": 0 }
        })
        .collect()
}

/// A document that the index has no key for, as another member sends it, whose collection has
/// no such index.
fn without_a_key(state: &kimmy_api::SharedState, coll: &str, text: &str) {
    let meta = state.engine.get_collection("app", coll).unwrap();
    let doc = doc! { "_id": 200_i64, "t": [text, "z"], "a": [1, 2], "b": 9, "n": 0 };
    let remote = OplogEntry {
        stamp: Stamp::new(Hlc::new(1, 0), NodeId::from_bytes([7; 16]), Epoch::ZERO),
        kind: OpKind::Insert,
        collection: meta.id,
        doc_id: Some(DocId::Int64(200)),
        body: Some(bson::serialize_to_vec(&doc).unwrap()),
        meta: None,
    };
    state.engine.apply_remote(&meta, &remote).unwrap();
    assert_eq!(state.engine.unkeyed_count(&meta, meta.indexes[0].id).unwrap(), 1);
}

/// `answer` with a short text for a long one, and without what is of its collection alone.
fn plain(answer: &Value) -> Value {
    match answer {
        Value::String(text) if text.len() > 1_000 => json!("k"),
        Value::Array(items) => items.iter().map(plain).collect(),
        Value::Object(fields) => fields
            .iter()
            .filter(|(name, _)| !matches!(name.as_str(), "stamp" | "etag"))
            .map(|(name, value)| {
                // A cursor has the collection's clock in it.
                let value = if name == "nextCursor" { json!(true) } else { plain(value) };
                (name.clone(), value)
            })
            .collect(),
        other => other.clone(),
    }
}

/// Every page of a find in `_id` order, and what the plan and the scan say of each.
fn pages(state: &kimmy_api::SharedState, coll: &str, filter: &Value, limit: usize) -> Vec<Value> {
    let mut pages = Vec::new();
    let mut cursor = None;
    loop {
        let params = FindParams {
            filter: Some(filter.clone()),
            limit: Some(limit),
            explain: true,
            cursor: cursor.take(),
            ..Default::default()
        };
        let page = exec::find(state, &root(), "app", coll, params).unwrap();
        pages.push(plain(&page));
        match page.get("nextCursor").and_then(Value::as_str) {
            Some(next) => cursor = Some(next.to_string()),
            None => return pages,
        }
    }
}

#[test]
fn a_long_equality_and_a_short_one_are_answered_alike() {
    // 700 values: more than 4 MiB of the long text if a range is kept open for each of them, and
    // 700 bytes of the short one.
    const VALUES: i32 = 700;
    let long = "k".repeat(9_000);
    let values: Vec<i32> = (0..VALUES).filter(|i| i % 5 != 3).chain([700, 900]).collect();
    let asks = |text: &str| json!({ "t": text, "a": { "$in": values } });
    // A write of the document without a key would be refused, so it is a candidate and no match.
    let writes = |text: &str| json!({ "t": text, "a": { "$in": values }, "b": { "$ne": 9 } });
    for direction in ["", "d"] {
        let dir = tempfile::tempdir().unwrap();
        let state = state(&dir);
        // A write of several goes over the index again for each chunk.
        state.engine.set_multi_chunk_docs(7);
        let sides = [("short", "k"), ("long", long.as_str())]
            .map(|(name, text)| (format!("{name}{direction}"), text));
        let everything = |coll: &str| {
            let params = FindParams { limit: Some(1_000), ..Default::default() };
            plain(&exec::find(&state, &root(), "app", coll, params).unwrap())
        };
        for (coll, text) in &sides {
            collection(&state, coll, documents(text));
            without_a_key(&state, coll, text);
        }
        let both = |answers: [Vec<Value>; 2], what: &str| {
            let [short, long] = answers;
            assert_eq!(short, long, "{what} {direction}");
            short
        };

        for limit in [1, 4, 10, 1_000] {
            let read = sides.each_ref().map(|(c, text)| pages(&state, c, &asks(text), limit));
            let read = both(read, "find");
            let ids: Vec<i64> = read
                .iter()
                .flat_map(|page| page["documents"].as_array().unwrap())
                .map(|doc| doc["_id"].as_i64().unwrap())
                .collect();
            assert!(ids.len() > 60 && ids.contains(&200), "{ids:?}");
            assert!(ids.is_sorted(), "{ids:?}");
            assert_eq!(read[0]["explain"]["probes"], values.len(), "{}", read[0]["explain"]);
        }
        for what in ALL {
            // Each kind of write twice: what the first left is what the second finds.
            for _ in 0..2 {
                let answers = sides
                    .each_ref()
                    .map(|(c, text)| vec![plain(&ask(&state, c, what, &writes(text)))]);
                both(answers, &format!("{what:?}"));
                both(sides.each_ref().map(|(c, _)| vec![everything(c)]), "what is left");
            }
        }
        let left = everything(&sides[0].0);
        // Eight of another `t`, thirteen whose `a` is not listed, and the one without a key.
        assert_eq!(left["count"], 22, "{left}");
    }
}
