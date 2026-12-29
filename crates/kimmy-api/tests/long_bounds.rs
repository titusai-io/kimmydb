//! A `$in` behind a long equality, over an index that holds entries (ADR-320): what is read, in
//! which order, and what is written is what it is behind a short one, whose probes are all held
//! open; and the values without an entry are not looked up one by one. `long_bounds_memory.rs`
//! measures the same requests.

use bson::{Bson, Document, doc};
use kimmy_api::exec::{self, FindParams};
use kimmy_core::{DocId, Epoch, Hlc, NodeId, OpKind, OplogEntry, Stamp};
use kimmy_storage::IndexField;
use serde_json::{Value, json};

mod long_bounds_requests;
use long_bounds_requests::{ALL, ask, collection, root, state, text_and_number};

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
    for descending in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let state = state(&dir);
        // A write of several goes over the index again for each chunk.
        state.engine.set_multi_chunk_docs(7);
        let sides = [("short", "k"), ("long", long.as_str())];
        let everything = |coll: &str| {
            let params = FindParams { limit: Some(1_000), ..Default::default() };
            plain(&exec::find(&state, &root(), "app", coll, params).unwrap())
        };
        for (coll, text) in &sides {
            collection(&state, coll, &text_and_number(descending), documents(text));
            without_a_key(&state, coll, text);
        }
        let both = |answers: [Vec<Value>; 2], what: &str| {
            let [short, long] = answers;
            assert_eq!(short, long, "{what}, descending: {descending}");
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
        let left = everything(sides[0].0);
        // Eight of another `t`, thirteen whose `a` is not listed, and the one without a key.
        assert_eq!(left["count"], 22, "{left}");
    }
}

#[test]
fn a_scan_looks_up_no_more_than_the_entries_that_there_are() {
    const LONG: usize = 50_000;
    const VALUES: i32 = 100_000;
    let text = "x".repeat(LONG);
    let filter = json!({ "t": text, "a": { "$in": (0..VALUES).collect::<Vec<_>>() } });
    // By complete keys, which a write streams, and by their beginning, which it gathers.
    for further in [vec![], vec![IndexField::ascending("b")]] {
        let dir = tempfile::tempdir().unwrap();
        let state = state(&dir);
        let fields = [text_and_number(false).to_vec(), further].concat();
        let docs = (0..500).map(|i| doc! { "_id": i, "t": "x", "a": i, "b": 0 });
        // Ten of the values have a document.
        let long = (500..510).map(|i| doc! { "_id": i, "t": &text, "a": i * 100, "b": 0 });
        collection(&state, "c", &fields, docs.chain(long).collect());
        for what in ALL {
            // The node stops at the thousandth row that the walks of a request look at.
            state.engine.set_stopping_after_rows(1_000);
            let answer = ask(&state, "c", what, &filter);
            let found = ["count", "matched", "deleted"].iter().find_map(|n| answer[n].as_u64());
            assert!(found > Some(0), "{what:?} finds documents: {answer}");
        }
    }
}
