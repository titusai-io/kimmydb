//! The page of a `find` (ADR-322): each document is written when it is visited, on every path
//! that makes a page, the answer is the one that the documents make when they are written at the
//! end, and what it takes is counted to the account of the pages until it has been sent.

use std::sync::Arc;

use bson::{Bson, Document, doc};
use serde_json::{Value, json};

use super::find_page::{DECODED_IN_A_SORT, Held, Made, Page, UNCOUNTED};
use super::tests::{live_state, update};
use super::*;
use crate::error::{ErrorCode, Retry};

fn root() -> Auth {
    Auth(kimmy_auth::Principal::superuser("test"))
}

/// A state over the store of `state` whose pages may take `bytes`, which is set once for a state.
fn with_pages(state: &SharedState, bytes: usize) -> SharedState {
    let tokens =
        kimmy_auth::TokenIssuer::new("an-adequately-long-test-secret-for-hs256", 3600).unwrap();
    let state = crate::state_with_egress(
        state.engine.clone(),
        tokens,
        false,
        crate::RateLimits::disabled(),
        crate::egress::EgressPolicy::public_only(crate::egress::WEBHOOKS),
    )
    .unwrap();
    state.set_page_memory(bytes, 0);
    state
}

/// A store with an index on `t`, and the stamp of each of `docs`.
fn stored(dir: &tempfile::TempDir, docs: &[Document]) -> (SharedState, Vec<String>) {
    let state = live_state(dir);
    state.engine.create_collection("app", "orders").unwrap();
    let index = vec![kimmy_storage::IndexField::ascending("t")];
    state.engine.create_index("app", "orders", index, false, None).unwrap();
    let meta = state.engine.get_collection("app", "orders").unwrap();
    let mut stamps = Vec::new();
    for docs in docs.chunks(10) {
        let written = state.engine.insert_many_versioned(&meta, docs.to_vec()).unwrap();
        stamps.extend(written.into_iter().map(|(_, version)| version.stamp().encode()));
    }
    (state, stamps)
}

fn params(asked: &Value) -> FindParams {
    let number = |name: &str| asked.get(name).map(|n| n.as_u64().unwrap() as usize);
    let is_set = |name: &str| asked.get(name) == Some(&json!(true));
    let text = |name: &str| asked.get(name).map(|s| s.as_str().unwrap().to_string());
    FindParams {
        filter: asked.get("filter").cloned(),
        sort: asked.get("sort").cloned(),
        projection: asked.get("projection").cloned(),
        limit: number("limit"),
        skip: number("skip"),
        explain: is_set("explain"),
        cursor: text("cursor"),
        stamps: is_set("stamps"),
        covers: text("covers"),
    }
}

/// The answer as it is sent, and the bytes the account holds before any of it is read.
fn sent(state: &SharedState, asked: &Value) -> Result<(String, usize), ApiError> {
    sent_beside(state, asked, 0)
}

/// [`sent`] where others have `others` bytes of the account.
fn sent_beside(
    state: &SharedState,
    asked: &Value,
    others: usize,
) -> Result<(String, usize), ApiError> {
    tokio::runtime::Builder::new_multi_thread().worker_threads(1).build().unwrap().block_on(async {
        let response = find_response(state, &root(), "app", "orders", params(asked), None).await?;
        let held = state.page_memory().pool().used();
        let length = response.headers()[axum::http::header::CONTENT_LENGTH].to_str().unwrap();
        let length: usize = length.parse().unwrap();
        let body = axum::body::to_bytes(response.into_body(), usize::MAX).await.unwrap();
        assert_eq!(body.len(), length);
        assert_eq!(state.page_memory().pool().used(), others, "given back when it has been sent");
        Ok((String::from_utf8(body.to_vec()).unwrap(), held))
    })
}

fn text_of(doc: &Document) -> String {
    serde_json::to_string(&document_to_json(doc)).unwrap()
}

/// Numbers that are the same in each run.
struct Numbers(u64);

impl Numbers {
    fn below(&mut self, n: usize) -> usize {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        (self.0 % n as u64) as usize
    }
}

/// `{_id, t, u, s, lines}`: `t` has an index and `u` has none, both with documents that are equal
/// in them, `s` is a text with characters that are written longer than they are, and `lines` a
/// list that is in one document of six longer than a chunk of the answer.
fn mixed(numbers: &mut Numbers, id: i64) -> Document {
    let s: String =
        (0..numbers.below(300)).map(|i| ['a', '"', '\n', 'é', '\u{1}'][i % 5]).collect();
    let lines = if numbers.below(6) == 0 { 1_500 } else { numbers.below(4) };
    let line = |i: usize| {
        Bson::Document(doc! { "sku": format!("SKU-{i:06}"), "qty": i as i32, "price": 12.5,
        "at": bson::DateTime::from_millis(i as i64), "note": Bson::Null })
    };
    let (t, u) = (numbers.below(12) as i32, numbers.below(9) as i32);
    let lines: Vec<Bson> = (0..lines).map(line).collect();
    doc! { "_id": id, "t": t, "u": u, "s": s, "lines": lines }
}

/// The documents of a page as text, and the stamp of each.
type Texts = (Vec<String>, Vec<String>);

/// One `find`, what it answers, worked out from the documents and not from the store, and how
/// many documents are behind the page. An index that is read backwards has the documents that are equal in it backwards
/// too, and a sort in memory has not, so there are two answers.
fn asked_and_expected(
    numbers: &mut Numbers,
    docs: &[Document],
    stamps: &[String],
) -> (Value, [Texts; 2], usize) {
    let n = docs.len();
    let limit = [0, 1, 7, 25, 60, 200][numbers.below(6)];
    let mut asked = json!({ "limit": limit });
    let from = numbers.below(n) as i64;
    let ids: Vec<i64> = (0..numbers.below(40)).map(|_| numbers.below(n + 5) as i64).collect();
    let (low, high) = (numbers.below(12) as i32, numbers.below(12) as i32);
    let (filter, admits): (Value, Box<dyn Fn(i64, i32) -> bool>) = match numbers.below(6) {
        0 | 1 => (json!({}), Box::new(|_, _| true)),
        2 => (json!({ "_id": { "$gte": from } }), Box::new(move |id, _| id >= from)),
        3 => (json!({ "_id": { "$in": ids } }), Box::new(move |id, _| ids.contains(&id))),
        4 => (json!({ "t": low }), Box::new(move |_, t| t == low)),
        _ => (
            json!({ "t": { "$gte": low, "$lt": high } }),
            Box::new(move |_, t| (low..high).contains(&t)),
        ),
    };
    let key = |doc: &Document, name: &str| match doc.get(name) {
        Some(Bson::Int32(n)) => i64::from(*n),
        Some(Bson::Int64(n)) => *n,
        other => panic!("{other:?}"),
    };
    let mut page: Vec<usize> =
        (0..n).filter(|&i| admits(key(&docs[i], "_id"), docs[i].get_i32("t").unwrap())).collect();
    let (sort, field, down) = [
        (Value::Null, "_id", false),
        (json!({ "_id": 1 }), "_id", false),
        (json!({ "_id": -1 }), "_id", true),
        (json!({ "t": 1 }), "t", false),
        (json!({ "t": -1 }), "t", true),
        (json!({ "u": 1 }), "u", false),
        (json!({ "u": -1 }), "u", true),
    ][numbers.below(7)]
    .clone();
    page.sort_by_key(|&i| {
        let by = key(&docs[i], field);
        (if down { -by } else { by }, i)
    });
    let mut backwards = page.clone();
    backwards.sort_by_key(|&i| std::cmp::Reverse((key(&docs[i], field), i)));
    let backwards = if down { backwards } else { page.clone() };
    if !sort.is_null() {
        asked["sort"] = sort;
    }
    let all = page.len();
    if numbers.below(3) == 0 {
        asked["skip"] = json!(numbers.below(30));
    }
    let skip = asked["skip"].as_u64().unwrap_or(0) as usize;
    let projection = numbers.below(4);
    let shown = |doc: &Document| match projection {
        0 => doc! { "_id": doc.get("_id").cloned(), "s": doc.get("s").cloned() },
        1 => doc.iter().filter(|(k, _)| *k != "_id").map(|(k, v)| (k.clone(), v.clone())).collect(),
        _ => doc.clone(),
    };
    match projection {
        0 => asked["projection"] = json!({ "s": 1 }),
        1 => asked["projection"] = json!({ "_id": 0 }),
        _ => {}
    }
    asked["filter"] = filter;
    asked["stamps"] = json!(numbers.below(2) == 0);
    asked["explain"] = json!(numbers.below(4) == 0);
    let pages = [page, backwards].map(|page| {
        let page = page.into_iter().skip(skip).take(limit);
        page.map(|i| (text_of(&shown(&docs[i])), stamps[i].clone())).unzip()
    });
    (asked, pages, all.saturating_sub(skip + limit))
}

/// Every path of a `find` against what its documents are: by `_id`, by `_id`s, over an index in
/// `_id` order, by a complete key of an index, in the order of an index, and by a sort in memory
/// that holds some of its documents as they are and the rest as texts; in one piece and in many,
/// and as the value that a caller in the process gets.
#[test]
fn a_page_is_what_its_documents_are_on_every_path() {
    let numbers = &mut Numbers(0x2545_F491_4F6C_DD1D);
    let docs: Vec<Document> = (0..120).map(|id| mixed(numbers, id)).collect();
    let decoded: usize = docs.iter().map(kimmy_query::budget::held_bytes).sum();
    assert!(decoded > 2 * DECODED_IN_A_SORT, "a sort holds texts: {decoded}");
    let dir = tempfile::tempdir().unwrap();
    let (state, stamps) = stored(&dir, &docs);
    let (mut counted, mut continued) = (0, 0);
    for round in 0..100 {
        let (asked, pages, behind) = asked_and_expected(numbers, &docs, &stamps);
        let (answer, held) = sent(&state, &asked).unwrap();
        let value = find(&state, &root(), "app", "orders", params(&asked)).unwrap();
        assert!(answer == serde_json::to_string(&value).unwrap(), "{round}: {asked}");
        let next = value.get("nextCursor");
        let explain = value.get("explain");
        assert_eq!(explain.is_some(), asked["explain"] == json!(true), "{asked}");
        let expected = |(texts, stamps): &Texts| {
            let mut expected =
                format!("{{\"documents\":[{}],\"count\":{}", texts.join(","), texts.len());
            if asked["stamps"] == json!(true) {
                expected += &format!(",\"stamps\":{}", json!(stamps));
            }
            for (name, value) in [("nextCursor", next), ("explain", explain)] {
                expected += &value.map_or(String::new(), |value| format!(",\"{name}\":{value}"));
            }
            expected + "}"
        };
        let page = pages.iter().find(|page| answer == expected(page));
        let (texts, stamps) = page.unwrap_or_else(|| panic!("{round}: {asked}"));
        // Counted, which is the documents and nothing else, or not at all.
        let documents: usize = texts.iter().map(String::len).sum();
        assert_eq!(held, if documents > UNCOUNTED { documents } else { 0 }, "{round}: {asked}");
        counted += usize::from(held > 0);
        // A page that ends before its filter does says where to go on, where there is a place.
        let in_memory = asked["sort"].get("u").is_some();
        let full = texts.len() as u64 == asked["limit"].as_u64().unwrap() && !texts.is_empty();
        if asked.get("skip").is_some_and(|skip| *skip != json!(0)) || in_memory || !full {
            assert!(next.is_none(), "{asked}");
        } else if behind > 0 && asked["sort"].get("_id") != Some(&json!(-1)) {
            // (`_id` downwards has no index here.)
            let mut rest = asked.clone();
            let by_ids = asked["filter"]["_id"].get("$in").is_some();
            if by_ids && asked["sort"].get("t").is_some() {
                continue;
            }
            rest["cursor"] = next.unwrap_or_else(|| panic!("{asked}")).clone();
            rest["limit"] = json!(200);
            rest["stamps"] = json!(true);
            let (rest, _) = sent(&state, &rest).unwrap();
            assert!(rest.contains(&format!("],\"count\":{behind},\"stamps\":[")), "{asked}");
            assert!(!stamps.iter().any(|stamp| rest.contains(stamp)), "{asked}");
            continued += 1;
        }
    }
    assert!(counted > 5 && continued > 5, "{counted} {continued}");
}

/// The ways a page is made, of all documents of [`pages`]: how each is asked for.
fn ways() -> [Value; 6] {
    let ids: Vec<i32> = (0..DOCS as i32).collect();
    [
        json!({}),
        json!({ "filter": { "t": { "$gte": 0 } } }),
        json!({ "filter": { "g": 1 } }),
        json!({ "sort": { "t": -1 } }),
        json!({ "sort": { "u": 1 } }),
        json!({ "filter": { "_id": { "$in": ids } } }),
    ]
}

const DOCS: usize = 14;

/// Documents that together are more than a page has uncounted: lists of numbers, of which a sort
/// holds some as they are and writes the rest, and an index on `g`, which is the same in all.
fn pages(dir: &tempfile::TempDir) -> (SharedState, usize) {
    let numbers = |i: usize| (0..60_000).map(|j| Bson::Int32(((i + j) % 9) as i32)).collect();
    let docs: Vec<Document> = (0..DOCS)
        .map(|i| doc! { "_id": i as i32, "t": i as i32, "u": -(i as i32), "g": 1, "a": Bson::Array(numbers(i)) })
        .collect();
    let decoded: usize = docs.iter().map(kimmy_query::budget::held_bytes).sum();
    assert!(decoded > 2 * DECODED_IN_A_SORT, "{decoded}");
    let (state, _) = stored(dir, &docs);
    let index = vec![kimmy_storage::IndexField::ascending("g")];
    state.engine.create_index("app", "orders", index, false, None).unwrap();
    (state, docs.iter().map(|doc| text_of(doc).len()).sum())
}

#[test]
fn a_page_is_counted_by_the_byte_and_refused_with_what_to_do_about_it() {
    let dir = tempfile::tempdir().unwrap();
    let (state, page) = pages(&dir);
    assert!(page > UNCOUNTED);
    for way in ways() {
        // As many bytes as its documents are written in, on every path.
        let enough = with_pages(&state, page);
        let (_, held) = sent(&enough, &way).unwrap();
        assert_eq!(held, page, "{way}");
        // Dropped unread, it gives them back too.
        let rt = tokio::runtime::Builder::new_current_thread().build().unwrap();
        let answer =
            rt.block_on(find_response(&enough, &root(), "app", "orders", params(&way), None));
        assert_eq!(enough.page_memory().pool().used(), page, "{way}");
        drop(answer);
        assert_eq!(enough.page_memory().pool().used(), 0, "{way}");

        // While others have some of them, `503`, which another try can answer.
        let mut other = enough.page_memory().lease();
        other.charge(1).unwrap();
        let err = sent(&enough, &way).unwrap_err();
        assert_eq!(err.status, axum::http::StatusCode::SERVICE_UNAVAILABLE, "{way}");
        assert_eq!((err.code, err.code.retry()), (ErrorCode::Timeout, Retry::Wait));
        assert!(err.message.contains("the node's pool of memory for pages of documents"));
        assert!(err.message.contains("use a smaller `limit`"), "{}", err.message);
        drop(other);
        assert!(sent(&enough, &way).is_ok(), "{way}");

        // A byte less, and no try can answer it.
        let small = with_pages(&state, page - 1);
        let err = sent(&small, &way).unwrap_err();
        assert_eq!(err.status, axum::http::StatusCode::PAYLOAD_TOO_LARGE, "{way}: {}", err.message);
        assert_eq!((err.code, err.code.retry()), (ErrorCode::AnswerTooLarge, Retry::No));
        assert!(err.message.starts_with("the page of documents is "), "{}", err.message);
        let end = format!(
            " bytes, over the limit of {} bytes one find may hold at once (a share of the memory \
             of the member); use a smaller `limit` and go on with `nextCursor`, or ask for fewer \
             fields with `projection`; a sort that no index serves holds the documents of `skip` \
             too",
            page - 1
        );
        assert!(err.message.ends_with(&end), "{}", err.message);
        assert_eq!(small.page_memory().pool().used(), 0, "{way}");
        // Which is what it says.
        let mut less = way.clone();
        less["limit"] = json!(DOCS - 1);
        assert!(sent(&small, &less).is_ok(), "{way}");
        // And a page that is a value is refused as well: it is more than its text.
        assert!(find(&small, &root(), "app", "orders", params(&way)).is_err(), "{way}");
        assert_eq!(small.page_memory().pool().used(), 0, "{way}");
    }
}

/// A document is counted while it is written: one that is too large is not written to its end.
#[test]
fn a_document_that_is_refused_is_not_written_to_its_end() {
    let memory = crate::limits::PageMemory::new(UNCOUNTED, 0);
    let numbers = Bson::Array((0..1_000_000).map(Bson::Int32).collect());
    for (what, value) in [("numbers", numbers), ("a text", "x".repeat(8 << 20).into())] {
        let doc = bson::RawDocumentBuf::try_from(&doc! { "a": value }).unwrap();
        let held = Held::new(&memory);
        let mut page = Page::new(&held, Made::Text, 1);
        assert!(page.put_stored(&doc).is_err(), "{what}");
        // Not one chunk more than it takes to see it.
        let written = page.text.len();
        let most = UNCOUNTED + 2 * crate::limits::ANSWER_CHUNK_BYTES;
        assert!(written > UNCOUNTED && written <= most, "{what}: {written}");
        assert_eq!(memory.pool().used(), 0, "{what}");
    }
}

/// Of the documents that are written as they are stored, the small ones are written apart from the
/// large ones, and both count.
#[test]
fn small_documents_count_beside_a_large_one() {
    let dir = tempfile::tempdir().unwrap();
    let text = |i: i32| "x".repeat(if i == 10 { UNCOUNTED } else { 100 });
    let docs: Vec<Document> = (0..20).map(|i| doc! { "_id": i, "t": 1, "s": text(i) }).collect();
    let all: usize = docs.iter().map(|doc| text_of(doc).len()).sum();
    let (state, _) = stored(&dir, &docs);
    let one_key = json!({ "filter": { "t": 1 } });
    let (_, held) = sent(&with_pages(&state, all), &one_key).unwrap();
    assert_eq!(held, all);
    assert!(sent(&with_pages(&state, all - 1), &one_key).is_err());
}

#[test]
fn an_ordinary_page_asks_the_account_for_nothing() {
    let dir = tempfile::tempdir().unwrap();
    // A hundred documents, the default page, of ten thousand bytes.
    let text = |i: i32| "x".repeat(10_000 - format!("{i}{i}{}", -i).len() - 40);
    let docs: Vec<Document> =
        (0..120).map(|i| doc! { "_id": i, "t": i, "u": -i, "g": 1, "s": text(i) }).collect();
    let (state, _) = stored(&dir, &docs);
    let none = with_pages(&state, 0);
    for mut way in ways() {
        if way["filter"].get("_id").is_some() {
            way["filter"] = json!({ "_id": { "$in": (0..120).collect::<Vec<i32>>() } });
        }
        let (answer, held) = sent(&none, &way).unwrap();
        assert!(answer.len() > 990_000, "{way}: {}", answer.len());
        assert_eq!(held, 0, "{way}");
        // Six more are over it.
        way["limit"] = json!(106);
        assert!(sent(&none, &way).is_err(), "{way}");
    }
}

/// A sort holds the window that it answers and no document that a later one displaced: here each
/// of twenty documents displaces another once there are five.
#[test]
fn a_sort_gives_back_what_it_displaces_and_what_it_skips() {
    let numbers = |i: i32| (0..200_000).map(|j| Bson::Int32((i + j) % 9)).collect();
    let docs: Vec<Document> =
        (0..20).map(|i| doc! { "_id": i, "u": -i, "a": Bson::Array(numbers(i)) }).collect();
    let decoded = kimmy_query::budget::held_bytes(&docs[0]);
    assert!(decoded > DECODED_IN_A_SORT, "each is written when it is held: {decoded}");
    let dir = tempfile::tempdir().unwrap();
    let (state, _) = stored(&dir, &docs);
    let one = text_of(&docs[19]).len();
    let state = with_pages(&state, 5 * one);
    let (_, held) = sent(&state, &json!({ "sort": { "u": 1 }, "limit": 5 })).unwrap();
    assert!((5 * one - 10..=5 * one).contains(&held), "{held} for {one}");
    let (answer, held) =
        sent(&state, &json!({ "sort": { "u": 1 }, "limit": 3, "skip": 2 })).unwrap();
    assert!(answer.starts_with("{\"documents\":[{\"_id\":17,"));
    assert!((3 * one - 10..=3 * one).contains(&held), "{held} for {one}");
    // A sixth is refused, though the page is one document.
    assert!(sent(&state, &json!({ "sort": { "u": 1 }, "limit": 1, "skip": 5 })).is_err());
    assert_eq!(state.page_memory().pool().used(), 0);
}

/// A read of a few `_id`s runs on a worker of the runtime, which must not sleep there while it
/// waits for the memory of others.
#[test]
fn a_read_by_id_that_waits_for_memory_leaves_the_worker() {
    let dir = tempfile::tempdir().unwrap();
    let (state, page) = pages(&dir);
    let state = with_pages(&state, page + 1);
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_time()
        .build()
        .unwrap();
    rt.block_on(async {
        let pool = state.page_memory().pool().clone();
        let mut waited = false;
        while !waited {
            let reader = Arc::clone(&state);
            let find = tokio::spawn(async move {
                find_response(&reader, &root(), "app", "orders", params(&ways()[5]), None).await
            });
            while !find.is_finished() && !waited {
                // It comes after the find, which has its first bytes: so that waits.
                if pool.holders() == 1 {
                    let mut lease = state.page_memory().lease();
                    if lease.charge(pool.cap() - pool.used()).is_ok() {
                        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
                        // The only worker turns while the find sleeps.
                        let began = std::time::Instant::now();
                        let turn = tokio::spawn(async { std::time::Instant::now() });
                        let turned = turn.await.unwrap();
                        assert!(turned - began < std::time::Duration::from_secs(1));
                        assert!(!find.is_finished());
                        waited = true;
                    }
                }
                tokio::task::yield_now().await;
            }
            assert!(find.await.unwrap().is_ok());
        }
    });
}

/// A page is there for as long as its client takes to read it, and the write of a large document
/// can take what the store leaves: they have their room from one account, whichever comes first.
#[test]
fn a_page_and_the_write_of_a_large_document_have_one_account() {
    let dir = tempfile::tempdir().unwrap();
    let (state, page) = pages(&dir);
    let share = 40 << 20;
    state.engine.set_merge_state_memory(share);
    let state = with_pages(&state, 60 << 20);
    let set = |filter: Value| {
        let change = json!({ "$set": { "more": 1 } });
        let params = WriteParams { filter: Some(filter), ..Default::default() };
        update(&state, &root(), "app", "orders", &change, params)
    };
    let pool = state.page_memory().pool();
    let others = |bytes: usize| {
        let mut lease = state.page_memory().lease();
        lease.charge(bytes).map(|()| lease)
    };
    // Its document twice, some 700 bytes for each of 60,000 numbers.
    let before = others((60 << 20) - page).unwrap();
    let rt = tokio::runtime::Builder::new_current_thread().build().unwrap();
    let whole = params(&json!({}));
    let answer = rt.block_on(find_response(&state, &root(), "app", "orders", whole, None)).unwrap();
    assert_eq!(pool.used(), pool.cap());
    drop(before);
    let err = {
        let _others = others(30 << 20).unwrap();
        set(json!({ "_id": 3 })).unwrap_err()
    };
    assert_eq!(err.status, axum::http::StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!((err.code, err.code.retry()), (ErrorCode::Timeout, Retry::Wait));
    assert!(err.message.starts_with("the write of a large document needed "), "{}", err.message);
    assert_eq!(pool.used(), page, "the page alone");
    // Beside the page there is room for it, and it gives that back.
    assert_eq!(set(json!({ "_id": 3 })).unwrap()["modified"], 1);
    assert_eq!(pool.used(), page);
    drop(answer);
    assert_eq!(pool.used(), 0);

    // It asks for no more than it takes beside the pages.
    let memory = crate::limits::PageMemory::new(100, 30);
    for (bytes, asks) in [(30, 0), (31, 1), (130, 100)] {
        let _room = memory.room_of_a_write(bytes).unwrap();
        assert_eq!(memory.pool().used(), asks);
    }
    assert!(memory.room_of_a_write(131).is_err());

    // And the other way round.
    let writes = state.page_memory().room_of_a_write((60 << 20) - page + 1).unwrap();
    let err = sent(&state, &json!({})).unwrap_err();
    assert_eq!(err.status, axum::http::StatusCode::SERVICE_UNAVAILABLE);
    drop(writes);
    assert!(sent(&state, &json!({})).is_ok());
}

/// One client that stops in the middle of its page keeps nobody from theirs: who needs its room gets
/// it, and the page ends with an error. While it is read, however slowly, it keeps its room.
#[test]
fn a_page_that_nobody_reads_gives_its_room_to_who_needs_it() {
    use axum::body::HttpBody;
    use http_body_util::BodyExt;

    let dir = tempfile::tempdir().unwrap();
    let (state, page) = pages(&dir);
    let share = 40 << 20;
    state.engine.set_merge_state_memory(share);
    let state = with_pages(&state, 60 << 20);
    let (memory, whole) = (state.page_memory(), json!({}));
    let pool = memory.pool();
    let hour = std::time::Duration::from_secs(3_600);
    memory.set_unread_after(hour);
    let rt = tokio::runtime::Builder::new_current_thread().enable_time().build().unwrap();
    // There is room for one page, and not for another.
    let mut others = memory.lease();
    others.charge(pool.cap() - page - page / 2).unwrap();
    let auth = root();
    let find = || {
        let found = find_response(&state, &auth, "app", "orders", params(&whole), None);
        rt.block_on(found).unwrap().into_body()
    };
    let began = std::time::Instant::now();
    let (expected, _) = sent_beside(&state, &whole, others.bytes()).unwrap();

    // Read a piece at a time, for longer than a page may be unread, while others ask for its room. On
    // a slow host more time goes by between two pieces, so the page may be unread for longer there.
    let after = std::time::Duration::from_secs(4).max(20 * began.elapsed());
    memory.set_unread_after(after);
    let (mut body, mut read) = (find(), Vec::new());
    while let Some(piece) = rt.block_on(body.frame()) {
        read.extend_from_slice(&piece.unwrap().into_data().unwrap());
        if !body.is_end_stream() {
            assert_eq!(sent(&state, &whole).unwrap_err().code, ErrorCode::Timeout);
            std::thread::sleep(after / 20);
        }
    }
    assert!(read == expected.as_bytes(), "all of it");
    assert_eq!((memory.taken_back(), pool.used()), (0, others.bytes()));

    // One that is not read any more, for another page.
    memory.set_unread_after(hour);
    let mut body = find();
    rt.block_on(body.frame()).unwrap().unwrap();
    assert_eq!(sent(&state, &whole).unwrap_err().code, ErrorCode::Timeout);
    memory.set_unread_after(std::time::Duration::ZERO);
    let (answer, _) = sent_beside(&state, &whole, others.bytes()).unwrap();
    assert!(answer == expected);
    assert!(rt.block_on(body.frame()).unwrap().is_err(), "nobody can take it for the page");
    assert_eq!((memory.taken_back(), pool.used()), (1, others.bytes()));

    // And for the write of a large document: its document twice, some 700 bytes for each of 60,000
    // numbers. Twenty pages leave it 28 MiB, and it has the room of as many as it needs.
    drop(others);
    let mut unread: Vec<_> = (0..20).map(|_| find()).collect();
    let set = json!({ "$set": { "more": 1 } });
    let which = WriteParams { filter: Some(json!({ "_id": 3 })), ..Default::default() };
    let done = update(&state, &root(), "app", "orders", &set, which).unwrap();
    assert_eq!(done["modified"], 1);
    let ended = memory.taken_back() as usize - 1;
    assert!((2..15).contains(&ended), "{ended} pages of {page}");
    assert_eq!(pool.used(), (20 - ended) * page);
    for (nth, body) in unread.iter_mut().enumerate() {
        assert_eq!(rt.block_on(body.frame()).unwrap().is_err(), nth < ended, "the oldest");
    }
    assert_eq!(state.storage_readings().unwrap().page_memory_taken_back, ended as u64 + 1);
}

/// Over a connection the client of such a page has less than the answer that was said to come, or a
/// text without its end.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_client_can_tell_a_page_that_was_ended_from_a_whole_one() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let dir = tempfile::tempdir().unwrap();
    // More than the buffers of a connection have.
    let docs: Vec<Document> =
        (0..16).map(|i| doc! { "_id": i, "s": "x".repeat(1_000_000) }).collect();
    let (state, _) = stored(&dir, &docs);
    let state = with_pages(&state, 20 << 20);
    state.page_memory().set_unread_after(std::time::Duration::from_secs(3_600));
    let answer = |state: SharedState| async move {
        find_response(&state, &root(), "app", "orders", params(&json!({})), None).await.unwrap()
    };
    let of = Arc::clone(&state);
    let whole = axum::routing::get(move || answer(of));
    let of = Arc::clone(&state);
    // Of a length that is not said.
    let chunked = axum::routing::get(move || async move {
        axum::body::Body::from_stream(answer(of).await.into_body().into_data_stream())
    });
    let app = axum::Router::new().route("/whole", whole).route("/chunked", chunked);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    for (nth, path) in ["whole", "chunked"].into_iter().enumerate() {
        let mut client = tokio::net::TcpStream::connect(address).await.unwrap();
        let request = format!("GET /{path} HTTP/1.1\r\nhost: x\r\n\r\n");
        client.write_all(request.as_bytes()).await.unwrap();
        let mut got = vec![0; 100_000];
        client.read_exact(&mut got).await.unwrap();
        let head = String::from_utf8_lossy(&got[..got.len().min(400)]).to_lowercase();
        assert!(head.starts_with("http/1.1 200 ok"), "{head}");
        let says_length = head.contains("content-length: 16");
        assert_eq!(
            (says_length, head.contains("transfer-encoding: chunked")),
            (nth == 0, nth == 1)
        );

        state.page_memory().set_unread_after(std::time::Duration::from_millis(300));
        let end = std::time::Instant::now() + std::time::Duration::from_secs(20);
        let another = || params(&json!({ "limit": 8 }));
        while let Err(refused) =
            find_response(&state, &root(), "app", "orders", another(), None).await
        {
            assert_eq!(refused.code, ErrorCode::Timeout);
            assert!(std::time::Instant::now() < end, "its client does not read");
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
        assert_eq!(state.page_memory().taken_back(), nth as u64 + 1);
        state.page_memory().set_unread_after(std::time::Duration::from_secs(3_600));
        // It reads what is on its way. The connection ends there, with or without an error.
        let _ = client.read_to_end(&mut got).await;
        assert!(got.len() < 16_000_000, "{} of a page of 16 MB", got.len());
        assert!(!got.ends_with(b"\r\n0\r\n\r\n"), "a text of chunks that ends is a whole one");
    }
}

/// Where the connection has as much waiting to be sent as it may, a read waits for its turn on every
/// path and is answered then, as without it. What is small is answered at once if it is read by
/// `_id` or by the key of an index, and other connections go on.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_read_waits_while_its_connection_has_too_much_that_is_not_sent() {
    const MIB: usize = 1024 * 1024;
    let dir = tempfile::tempdir().unwrap();
    let large = "x".repeat(200_000);
    let docs: Vec<_> = (0..24)
        .map(|i| doc! { "_id": i, "t": i / 4, "s": if i < 8 { large.as_str() } else { "small" } })
        .collect();
    let (state, _) = stored(&dir, &docs);
    // A connection may have 1 MiB that waits.
    let state = with_pages(&state, 8 * MIB);
    let permits = state.walk_permits.available_permits();
    let client = |port: u16| Some(std::net::SocketAddr::from(([127, 0, 0, 1], port)));
    let find = |asked: Value, port| {
        let state = state.clone();
        async move {
            let of = client(port);
            find_response(&state, &root(), "app", "orders", params(&asked), of).await.unwrap()
        }
    };
    let get = |id: &'static str, port| {
        let state = state.clone();
        async move {
            get_doc_response(&state, &root(), "app", "orders", id, None, client(port))
                .await
                .unwrap()
        }
    };
    let text = |of: axum::response::Response| async move {
        axum::body::to_bytes(of.into_body(), usize::MAX).await.unwrap()
    };
    // By a scan, a sort, many `_id`s with more asked of the document, one, and the key of an index.
    let reads = [
        json!({ "filter": { "s": { "$ne": "small" } }, "limit": 4 }),
        json!({ "sort": { "s": -1 }, "limit": 4 }),
        json!({ "filter": { "_id": { "$in": [0, 1, 2, 3] }, "s": { "$ne": 1 } } }),
        json!({ "filter": { "_id": 1 } }),
        json!({ "filter": { "t": 0 }, "limit": 4 }),
    ];
    let mut expected = Vec::new();
    for asked in &reads {
        expected.push(text(find(asked.clone(), 9).await).await);
    }
    expected.push(text(get("0", 9).await).await);
    assert!(expected.iter().all(|page| page.len() > 200_000));

    let unread = [find(reads[0].clone(), 1).await, find(reads[0].clone(), 1).await];
    let mut waits: Vec<_> = reads
        .iter()
        .map(|asked| {
            let read = find(asked.clone(), 1);
            tokio::spawn(async move { text(read.await).await })
        })
        .collect();
    let read = get("0", 1);
    waits.push(tokio::spawn(async move { text(read.await).await }));
    tokio::time::sleep(std::time::Duration::from_millis(300)).await;
    assert!(waits.iter().all(|read| !read.is_finished()), "they wait");
    assert_eq!(state.walk_permits.available_permits(), permits, "and hold no permit");

    // Small ones beside them, and the same read for another client.
    let small = [json!({ "filter": { "_id": 9 } }), json!({ "filter": { "t": 3 }, "limit": 4 })];
    let beside = async {
        for asked in small {
            let page = text(find(asked, 1).await).await;
            assert!(page.starts_with(br#"{"documents":[{"_id":"#), "{page:?}");
        }
        assert!(text(get("9", 1).await).await.ends_with(br#""s":"small"}"#));
        assert_eq!(text(find(reads[0].clone(), 2).await).await, expected[0]);
    };
    let soon = std::time::Duration::from_secs(20);
    tokio::time::timeout(soon, beside).await.expect("they do not wait");
    assert!(waits.iter().all(|read| !read.is_finished()), "they wait still");

    drop(unread);
    for (read, expected) in waits.into_iter().zip(expected) {
        let answered = tokio::time::timeout(soon, read);
        assert_eq!(answered.await.expect("its turn").unwrap(), expected);
    }

    // Documents that are read one by one count as pages do, until they are sent or their client is gone.
    let mut alone = Vec::new();
    for _ in 0..6 {
        alone.push(get("0", 3).await);
    }
    let unsent = state.page_memory().unsent();
    assert!(!unsent.has_room(client(3)) && unsent.has_room(client(4)));
    drop(alone);
    assert!(unsent.has_room(client(3)));

    // Of documents that wait for room no more are made than have it, by their own length: here one at a time.
    let large = json!({ "_id": "large", "s": "x".repeat(3 * MIB) }).to_string();
    let large_doc = doc! { "_id": "large", "s": "x".repeat(3 * MIB) };
    let meta = state.engine.get_collection("app", "orders").unwrap();
    state.engine.insert(&meta, large_doc).unwrap();
    let unread: Vec<_> = [get("large", 11).await, get("large", 12).await].into();
    let mut waits: Vec<_> = (13..19).map(|port| tokio::spawn(get("large", port))).collect();
    tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    assert!(waits.iter().all(|read| !read.is_finished()), "all of the room is taken");
    drop(unread);
    while !waits.is_empty() {
        let (answer, _, left) = tokio::time::timeout(soon, futures::future::select_all(waits))
            .await
            .expect("their turn");
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        let made = 1 + left.iter().filter(|read| read.is_finished()).count();
        assert!(made <= 2, "{made} documents of 3 MiB in a room of 4 MiB");
        assert_eq!(text(answer.unwrap()).await, large.as_bytes());
        waits = left;
    }
}

/// A document whose text is six times as long as what is stored of it has room for its text before it
/// is made: where each needs all of it, one is made after the other.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_text_much_longer_than_its_document_has_room_for_all_of_it() {
    const MIB: usize = 1024 * 1024;
    let dir = tempfile::tempdir().unwrap();
    let escapes = "\u{1}".repeat(MIB);
    let (state, _) = stored(&dir, &[doc! { "_id": "e", "s": &escapes }, doc! { "_id": "s" }]);
    // All connections together may have 4 MiB that wait, and one of them 1.
    let state = with_pages(&state, 8 * MIB);
    let get = |id: &'static str, port: u16| {
        let state = state.clone();
        async move {
            let client = Some(std::net::SocketAddr::from(([127, 0, 0, 1], port)));
            get_doc_response(&state, &root(), "app", "orders", id, None, client).await.unwrap()
        }
    };
    let expected = json!({ "_id": "e", "s": escapes }).to_string();
    assert!(expected.len() > 6 * MIB);
    let soon = std::time::Duration::from_secs(20);
    let first = tokio::time::timeout(soon, get("e", 1)).await.expect("alone it does not wait");
    let mut waits: Vec<_> = (2..8).map(|port| tokio::spawn(get("e", port))).collect();
    tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    assert!(waits.iter().all(|read| !read.is_finished()), "all of the room is taken");
    let mut answer = first;
    loop {
        let text = axum::body::to_bytes(answer.into_body(), usize::MAX).await.unwrap();
        assert!(text == expected.as_bytes(), "{} bytes", text.len());
        // It has its room until its last piece is let go.
        drop(text);
        if waits.is_empty() {
            break;
        }
        let (next, _, left) = tokio::time::timeout(soon, futures::future::select_all(waits))
            .await
            .expect("their turn");
        answer = next.unwrap();
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        assert!(left.iter().all(|read| !read.is_finished()), "two of 6 MiB in a room of 4");
        waits = left;
    }
    assert!(state.page_memory().unsent().has_room(None));
}

/// Documents of 60 KB, one of 200 KB, and memory in which all connections may have 1 MiB of small
/// answers that wait, one alone half of that, and a connection 512 KiB of larger ones.
fn with_small_and_large(dir: &tempfile::TempDir) -> SharedState {
    let docs: Vec<_> = (0..4)
        .map(|i| doc! { "_id": i, "t": i, "s": "x".repeat(if i == 3 { 200_000 } else { 60_000 }) })
        .collect();
    let (state, _) = stored(dir, &docs);
    state.engine.create_collection("app", "empty").unwrap();
    with_pages(&state, 4 << 20)
}

/// A read for the client at `port`: of a small answer by `_id`, in a `find` by that, by the key of an
/// index, and by a scan, and of a large one by `_id` and by a scan.
async fn read_by(state: SharedState, path: usize, port: u16) -> axum::response::Response {
    let client = Some(std::net::SocketAddr::from(([127, 0, 0, 1], port)));
    let asked = match path {
        0 | 4 => {
            let id = if path == 0 { "1" } else { "3" };
            let read = get_doc_response(&state, &root(), "app", "orders", id, None, client).await;
            return read.unwrap();
        }
        1 => json!({ "filter": { "_id": 1 } }),
        2 => json!({ "filter": { "t": 1 }, "limit": 4 }),
        3 => json!({ "filter": { "s": { "$ne": "y" } }, "limit": 1 }),
        _ => json!({ "filter": { "s": { "$ne": "y" } } }),
    };
    find_response(&state, &root(), "app", "orders", params(&asked), client).await.unwrap()
}

const SOON: std::time::Duration = std::time::Duration::from_secs(20);

/// Small answers have a bound of their own for each connection, on every path by which they are read,
/// and wait for no larger ones. A connection that has none goes on whatever the others have.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn small_answers_that_are_not_sent_have_a_bound_of_their_own() {
    let dir = tempfile::tempdir().unwrap();
    let state = with_small_and_large(&dir);
    let read = |path, port| read_by(state.clone(), path, port);
    // The larger ones of a connection are over their bound, and its small ones are read.
    let mut unread = Vec::new();
    for path in [4, 4, 4, 0, 1, 2, 2, 0, 0, 1, 2, 0] {
        unread.push(tokio::time::timeout(SOON, read(path, 1)).await.expect("it does not wait"));
    }
    let waits: Vec<_> = (0..4).map(|path| tokio::spawn(read(path, 1))).collect();
    tokio::time::sleep(std::time::Duration::from_millis(300)).await;
    assert!(waits.iter().all(|read| !read.is_finished()), "nine of 60 KB are more than half");

    // Others go on, also where all of them together have more than their bound.
    let mut others = Vec::new();
    for port in 2..24 {
        let answer = tokio::time::timeout(SOON, read(usize::from(port) % 4, port)).await;
        others.push(answer.expect("it has nothing that waits"));
    }
    assert!(state.page_memory().small().held() > 1 << 20);
    drop(others);
    assert!(waits.iter().all(|read| !read.is_finished()));

    drop(unread);
    for answer in waits {
        let answer = tokio::time::timeout(SOON, answer).await.expect("its turn").unwrap();
        let text = axum::body::to_bytes(answer.into_body(), usize::MAX).await.unwrap();
        assert!((60_000..65_536).contains(&text.len()), "{}", text.len());
    }
    assert_eq!(state.page_memory().small().held(), 0);
}

/// Reads that wait for room of the larger answers keep none of the small ones from their connection.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn small_answers_do_not_wait_behind_reads_that_wait_for_larger_ones() {
    let dir = tempfile::tempdir().unwrap();
    let state = with_small_and_large(&dir);
    let read = |path, port| read_by(state.clone(), path, port);
    let mut large = Vec::new();
    for _ in 0..3 {
        large.push(tokio::time::timeout(SOON, read(4, 1)).await.expect("it does not wait"));
    }
    // The connection has all of its room of small ones, so whoever comes now waits for that first.
    let mut small = Vec::new();
    while state.page_memory().small().has_room(Some(([127, 0, 0, 1], 1).into())) {
        small.push(tokio::time::timeout(SOON, read(0, 1)).await.expect("it does not wait"));
    }
    // A scan does not know how long its answer is, and waits with the larger ones.
    let waits = [3, 4, 5].into_iter().cycle().take(40);
    let mut waits: Vec<_> = waits.map(|path| tokio::spawn(read(path, 1))).collect();
    tokio::time::sleep(std::time::Duration::from_millis(300)).await;
    drop(small);
    tokio::time::sleep(std::time::Duration::from_millis(300)).await;
    for path in (0..3).cycle().take(20) {
        let answer = tokio::time::timeout(SOON, read(path, 1)).await;
        drop(answer.expect("its client has read all that is small"));
    }
    assert!(waits.iter().all(|read| !read.is_finished()), "they wait still");
    assert_eq!(state.page_memory().small().held(), 0);
    drop(large);
    while !waits.is_empty() {
        let next = tokio::time::timeout(SOON, futures::future::select_all(waits));
        let (answer, _, others) = next.await.expect("their turn");
        drop(answer.unwrap());
        waits = others;
    }
}

/// Scans that come at one moment and wait for their permits pass the bound of the small answers by
/// no more than the permits are, and when nobody reads their answers, all others have theirs.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_burst_of_scans_that_nobody_reads_stops_no_other_connection() {
    let dir = tempfile::tempdir().unwrap();
    let state = with_small_and_large(&dir);
    let permits = u32::try_from(state.walk_permits.available_permits()).unwrap();
    let all = state.walk_permits.acquire_many(permits).await.unwrap();
    let burst: Vec<_> =
        (0..300).map(|nth| tokio::spawn(read_by(state.clone(), 3, 1 + nth % 3))).collect();
    tokio::time::sleep(std::time::Duration::from_millis(300)).await;
    drop(all);
    let end = std::time::Instant::now() + SOON;
    // Nobody reads those that are made. It is over when no more are.
    let mut made = 0;
    loop {
        tokio::time::sleep(std::time::Duration::from_millis(300)).await;
        let now = burst.iter().filter(|read| read.is_finished()).count();
        if now == made && now >= 3 {
            break;
        }
        assert!(std::time::Instant::now() < end, "{now} of them were made");
        made = now;
    }
    // Each connection may begin one with nothing, and what is at work ends.
    let most = (1 << 20) + (3 + permits as usize) * crate::limits::ANSWER_CHUNK_BYTES;
    let held = state.page_memory().small().held();
    assert!(held <= most, "{held} bytes of {made} answers with {permits} permits");

    for port in 4..30 {
        let beside = async {
            for path in 0..4 {
                drop(read_by(state.clone(), path, port).await);
            }
            let client = Some(([127, 0, 0, 1], port).into());
            let (auth, asked) = (root(), params(&json!({})));
            drop(find_response(&state, &auth, "app", "empty", asked, client).await.unwrap());
        };
        tokio::time::timeout(SOON, beside).await.expect("it waits for nobody else");
    }
    for read in &burst {
        read.abort();
    }
    for read in burst {
        drop(read.await);
    }
    assert_eq!(state.page_memory().small().held(), 0);
}
