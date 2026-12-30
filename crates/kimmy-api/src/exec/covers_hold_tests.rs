//! What the answers to `covers` take of a `find` (ADR-320): an answer for each stamp and each
//! document of the page. They are charged to the request's memory budget and the node's pool
//! before the answer is written from them, are held until it has been sent, and are not charged
//! at all where they are few.

use bson::{Document, doc};
use serde_json::{Value, json};

use super::tests::live_state;
use super::*;
use crate::error::ErrorCode;
use crate::limits::AggregateMemory;

const DOCS: usize = 40;
const STAMPS: usize = 500;

fn root() -> Auth {
    Auth(kimmy_auth::Principal::superuser("test"))
}

/// A state over the store of `state` with a memory of its own, which is set once for a state.
fn with_memory(state: &SharedState, limit: usize, pool: usize) -> SharedState {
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
    state.set_aggregate_memory(AggregateMemory::new(limit, pool));
    state
}

/// `DOCS` documents under an index on `t`, and the stamp of the first, asked for `STAMPS` times
/// beside one no copy has seen.
fn asked(dir: &tempfile::TempDir) -> (SharedState, String) {
    let state = live_state(dir);
    state.engine.create_collection("app", "orders").unwrap();
    let index = vec![kimmy_storage::IndexField::ascending("t")];
    state.engine.create_index("app", "orders", index, false, None).unwrap();
    let meta = state.engine.get_collection("app", "orders").unwrap();
    let docs =
        (0..DOCS as i64).map(|i| doc! { "_id": i, "t": i, "u": -i }).collect::<Vec<Document>>();
    state.engine.insert_many(&meta, docs).unwrap();
    let first = FindParams { stamps: true, limit: Some(1), ..Default::default() };
    let answer = find(&state, &root(), "app", "orders", first).unwrap();
    let stamp = answer["stamps"][0].as_str().unwrap().to_string();
    let known = kimmy_core::Stamp::decode(&stamp).unwrap();
    let later = kimmy_core::Hlc::new(known.hlc.wall_ms + 1_000_000, 0);
    let unseen = kimmy_core::Stamp::new(later, known.node, known.epoch).encode();
    (state, [vec![stamp; STAMPS - 1], vec![unseen]].concat().join(","))
}

fn params(covers: &str, more: Value) -> FindParams {
    FindParams {
        filter: more.get("filter").cloned(),
        sort: more.get("sort").cloned(),
        skip: more.get("skip").map(|n| n.as_u64().unwrap() as usize),
        limit: more.get("limit").map(|n| n.as_u64().unwrap() as usize),
        stamps: true,
        covers: Some(covers.into()),
        ..Default::default()
    }
}

/// The answer as it is sent, and the bytes the pool holds before it is read.
fn sent(state: &SharedState, params: FindParams) -> Result<(Value, usize), ApiError> {
    tokio::runtime::Builder::new_multi_thread().worker_threads(1).build().unwrap().block_on(async {
        let response = find_response(state, &root(), "app", "orders", params, None).await?;
        let held = state.aggregate_memory().pool().used();
        let length = response.headers()[axum::http::header::CONTENT_LENGTH].to_str().unwrap();
        let length: usize = length.parse().unwrap();
        let body = axum::body::to_bytes(response.into_body(), usize::MAX).await.unwrap();
        assert_eq!(body.len(), length);
        let answer = serde_json::from_slice(&body).unwrap();
        // It is sent when the connection lets go of the last of its bytes, and not when it has them.
        drop(body);
        assert_eq!(state.aggregate_memory().pool().used(), 0, "given back when it has been sent");
        Ok((answer, held))
    })
}

/// What the pool holds of an answer whose client leaves: before that, and after it, with none of it
/// taken and with a piece on its way.
fn left(state: &SharedState, covers: &str, way: &Value) -> [(usize, usize); 2] {
    use http_body_util::BodyExt;

    let used = || state.aggregate_memory().pool().used();
    tokio::runtime::Builder::new_multi_thread().worker_threads(1).build().unwrap().block_on(async {
        let mut held = [(0, 0); 2];
        for (piece_taken, held) in held.iter_mut().enumerate() {
            let params = params(covers, way.clone());
            let answer =
                find_response(state, &root(), "app", "orders", params, None).await.unwrap();
            let mut body = answer.into_body();
            let piece = if piece_taken == 1 { body.frame().await } else { None };
            assert_eq!(piece.is_some(), piece_taken == 1);
            held.0 = used();
            drop(body);
            drop(piece);
            held.1 = used();
        }
        held
    })
}

/// The ways a `find` makes a page: by `_id`, over an index in `_id` order, in the order of an
/// index, by a sort in memory with and without a `skip`, and by ids.
fn ways() -> [(Value, usize, usize); 6] {
    [
        (json!({}), DOCS, 0),
        (json!({ "filter": { "t": { "$gte": 10 } } }), DOCS - 10, 0),
        (json!({ "sort": { "t": -1 } }), DOCS, 0),
        (json!({ "sort": { "u": 1 } }), DOCS, 0),
        (json!({ "sort": { "u": 1 }, "skip": 15 }), DOCS - 15, 15),
        (json!({ "filter": { "_id": { "$in": (0..30).collect::<Vec<i32>>() } } }), 30, 0),
    ]
}

#[test]
fn the_answers_to_covers_are_charged_for_each_stamp_and_document_and_held_until_they_are_sent() {
    let dir = tempfile::tempdir().unwrap();
    let (state, covers) = asked(&dir);
    for (way, page, skipped) in ways() {
        // While it is sent, each answer is a byte count of `false,`.
        let written = page * STAMPS * COVERS_IN_A_BODY;
        // Before that the lists are there too: of the page, or for a sort of all that it holds.
        let listed = (page + skipped) * STAMPS;
        let most = (page * STAMPS + written).max(listed);

        let enough = with_memory(&state, most, most);
        let (answer, held) = sent(&enough, params(&covers, way.clone())).unwrap();
        assert_eq!(held, written, "{way}");
        assert_eq!(left(&enough, &covers, &way), [(written, 0); 2], "{way}");
        let lists = answer["covers"].as_array().unwrap();
        assert_eq!((lists.len(), answer["documents"].as_array().unwrap().len()), (page, page));
        for list in lists {
            let list = list.as_array().unwrap();
            assert_eq!(list.len(), STAMPS, "{way}");
            // Stamps are compared, and each document was written after the first.
            assert!(list[..STAMPS - 1].iter().all(|seen| *seen == true), "{way}");
            assert_eq!(list[STAMPS - 1], false, "{way}");
        }
        // The value a caller in the process gets is the same answer.
        let value = find(&state, &root(), "app", "orders", params(&covers, way.clone())).unwrap();
        assert_eq!(value, answer, "{way}");

        // A byte less, and it is refused with what to do about it, and gives back what it had.
        let small = with_memory(&state, most - 1, most);
        let err = sent(&small, params(&covers, way.clone())).unwrap_err();
        assert_eq!(err.status, axum::http::StatusCode::PAYLOAD_TOO_LARGE, "{way}: {}", err.message);
        assert_eq!(err.code, ErrorCode::AnswerTooLarge);
        let limit = most - 1;
        let start = "the list of answers to `covers` is ";
        let end = format!(
            " bytes, over the limit of {limit} bytes one find may hold at once \
             (aggregate.memory_limit_bytes); ask for fewer stamps at a time, or use a smaller \
             `limit`, paging with `cursor`; or raise aggregate.memory_limit_bytes"
        );
        assert!(err.message.starts_with(start), "{}", err.message);
        assert!(err.message.ends_with(&end), "{}", err.message);
        assert_eq!(small.aggregate_memory().pool().used(), 0, "{way}");

        // While others have the pool it is `503`, which another try can answer.
        let busy = with_memory(&state, most, most - 1);
        let err = sent(&busy, params(&covers, way.clone())).unwrap_err();
        assert_eq!(err.status, axum::http::StatusCode::SERVICE_UNAVAILABLE, "{way}");
    }
}

#[test]
fn few_answers_to_covers_ask_the_pool_for_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let (state, covers) = asked(&dir);
    // As many documents as fit what is not charged, and one more.
    let free = COVERS_UNCHARGED / (STAMPS * (1 + COVERS_IN_A_BODY));
    assert!((2..DOCS).contains(&free));
    let state = with_memory(&state, 0, 0);
    for sort in [json!({ "_id": 1 }), json!({ "t": 1 }), json!({ "u": 1 })] {
        let way = |limit: usize| json!({ "sort": sort, "limit": limit });
        let (answer, held) = sent(&state, params(&covers, way(free))).unwrap();
        assert_eq!((answer["count"].as_u64(), held), (Some(free as u64), 0), "{sort}");
        let err = sent(&state, params(&covers, way(free + 1))).unwrap_err();
        assert_eq!(
            err.status,
            axum::http::StatusCode::PAYLOAD_TOO_LARGE,
            "{sort}: {}",
            err.message
        );
    }
    // The read of a document by a complete index key, which is answered without the general path.
    let one = json!({ "filter": { "t": 3 }, "limit": 1 });
    let (answer, held) = sent(&state, params(&covers, one)).unwrap();
    assert_eq!((answer["covers"][0].as_array().unwrap().len(), held), (STAMPS, 0));
}
