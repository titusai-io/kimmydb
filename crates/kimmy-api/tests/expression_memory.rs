//! What expressions have in hand is counted as the memory it takes, wherever a request has one
//! evaluated, and refused past `aggregate.expression_memory_bytes`. The server here has 8 MiB for
//! it, and every request asks for a little more, in values of a few hundred KB of BSON.

use std::sync::Arc;
use std::time::{Duration, Instant};

use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

const EXPRESSIONS: usize = 8 << 20;

struct Server {
    addr: std::net::SocketAddr,
    state: kimmy_api::SharedState,
    _dir: tempfile::TempDir,
}

impl Server {
    /// Two documents in `lab.b`, the second of them with three wide fields.
    async fn start() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let engine = kimmy_storage::Engine::open(&dir.path().join("kimmy.redb")).unwrap();
        let tokens = kimmy_auth::TokenIssuer::new("a-long-enough-test-secret-for-memory", 3600);
        let state = kimmy_api::state(
            Arc::new(engine),
            tokens.unwrap(),
            true,
            kimmy_api::RateLimits::disabled(),
        );
        let state = state.unwrap();
        // The documents, stages and answers of an aggregation have an account of their own.
        state.set_aggregate_memory(
            kimmy_api::AggregateMemory::new(1 << 30, 2 << 30).with_expressions(EXPRESSIONS),
        );
        let coll = state.engine.create_collection("lab", "b").unwrap();
        let wide: bson::Document =
            (0..20_000).map(|n| (format!("f{n}"), bson::Bson::Null)).collect();
        state.engine.insert(&coll, bson::doc! {"_id": 1, "l": [1, 2], "s": 1}).unwrap();
        let second = bson::doc! {"_id": 2, "l": [1, 2], "s": &wide, "t": &wide, "u": &wide};
        state.engine.insert(&coll, second).unwrap();
        let limits = kimmy_api::RequestLimits {
            request_timeout: Duration::from_secs(12),
            ..kimmy_api::RequestLimits::default()
        };
        let app = kimmy_api::router_with_limits(Arc::clone(&state), None, limits);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, app).await });
        Self { addr, state, _dir: dir }
    }

    async fn post(&self, route: &str, body: &Value) -> (u16, String) {
        post(self.addr, route, body).await
    }

    fn in_use(&self) -> usize {
        self.state.aggregate_memory().expressions().used()
    }
}

async fn post(addr: std::net::SocketAddr, route: &str, body: &Value) -> (u16, String) {
    let body = body.to_string();
    let request = format!(
        "POST /v1/db/lab/coll/b/{route} HTTP/1.1\r\nHost: kimmy\r\nConnection: close\r\n\
         Content-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
        body.len()
    );
    let mut answer = String::new();
    let mut stream = tokio::net::TcpStream::connect(addr).await.unwrap();
    stream.write_all(request.as_bytes()).await.unwrap();
    stream.read_to_string(&mut answer).await.unwrap();
    let status = answer.split(' ').nth(1).and_then(|s| s.parse().ok());
    (status.unwrap_or_else(|| panic!("no status: {answer:?}")), answer)
}

/// An array of numbers: 12 bytes of BSON for each, and some 100 in memory.
fn range(n: i32) -> Value {
    json!({"$range": [0, n]})
}

/// True, with three arrays in hand and the one that is made of them.
fn holds(each: i32) -> Value {
    json!({"$gt": [{"$size": {"$concatArrays": [range(each), range(each), range(each)]}}, 1]})
}

const MUCH: i32 = 40_000;
const LITTLE: i32 = 4_000;

/// Every door behind which an expression, a filter or a sort key is evaluated, with one that takes
/// `each` elements three times.
fn doors(each: i32) -> Vec<(&'static str, &'static str, Value)> {
    let of = |id: i32| json!({"_id": id, "$expr": holds(each)});
    let set = json!({"$set": {"z": 1}});
    let of_an_element = json!({"$and": [{"$gt": ["$$x", 0]}, holds(each)]});
    let array_filters = json!([{"x": {"$gt": 0}, "$expr": of_an_element}]);
    let lookup = json!({"$lookup": {
        "from": "b", "as": "j", "let": {"x": range(each), "y": range(each), "z": range(each)},
        "pipeline": [{"$match": {"$expr": {"$gt": [{"$add": [
            {"$size": "$$x"}, {"$size": "$$y"}, {"$size": "$$z"}]}, 1]}}}, {"$project": {"_id": 1}}],
    }});
    let within = json!({"$sum": {"$map": {"input": range(each), "in": {"$cond": [
        {"$eq": ["$$this", 1]}, {"$size": {"$concatArrays": [range(each), range(each)]}}, 0]}}}});
    let pipeline = |stages: Value| json!({ "pipeline": stages });
    vec![
        ("the filter of a find", "find", json!({"filter": of(1)})),
        ("the filter of a count", "count", json!({"filter": of(1)})),
        ("$match", "aggregate", pipeline(json!([{"$match": of(1)}]))),
        ("$project", "aggregate", pipeline(json!([{"$project": {"n": holds(each)}}]))),
        ("a $map in hand", "aggregate", pipeline(json!([{"$project": {"n": within}}]))),
        ("$group", "aggregate", pipeline(json!([{"$group": {"_id": holds(each)}}]))),
        ("the let of a $lookup", "aggregate", pipeline(json!([lookup]))),
        ("the filter of an update", "update", json!({"filter": of(1), "update": set})),
        (
            "an update pipeline",
            "update",
            json!({"filter": {"_id": 1}, "update": [{"$set": {"z": holds(each)}}]}),
        ),
        (
            "arrayFilters",
            "update",
            json!({
                "filter": {"_id": 1}, "update": {"$inc": {"l.$[x]": 1}},
                "arrayFilters": array_filters,
            }),
        ),
        (
            "the filter of a find_and_modify",
            "find_and_modify",
            json!({"filter": of(1), "update": set}),
        ),
        ("the filter of a delete", "delete", json!({"filter": of(3)})),
    ]
}

#[tokio::test(flavor = "multi_thread")]
async fn every_door_counts_what_its_expressions_have_in_hand() {
    let server = Server::start().await;
    for (name, route, body) in doors(MUCH) {
        let (status, answer) = server.post(route, &body).await;
        let answer = &answer[..answer.len().min(1500)];
        // Nothing has `_id: 3`: its filter is not evaluated any further.
        if name == "the filter of a delete" {
            assert_eq!(status, 200, "{name}: {answer}");
            continue;
        }
        assert_eq!(status, 413, "{name}: {answer}");
        assert!(answer.contains("\"error\":\"answer_too_large\""), "{name}: {answer}");
        assert!(answer.contains("aggregate.expression_memory_bytes"), "{name}: {answer}");
        assert_eq!(server.in_use(), 0, "{name}");
    }
    let deleted = json!({"filter": {"_id": 1, "$expr": holds(MUCH)}});
    let (status, answer) = server.post("delete", &deleted).await;
    assert_eq!(status, 413, "{answer}");
    // Nothing was written by any of them, and with a tenth of it each is answered.
    let (_, answer) = server.post("find", &json!({"filter": {"_id": 1}})).await;
    assert!(answer.contains("\"l\":[1,2]") && !answer.contains("\"z\""), "{answer}");
    for (name, route, body) in doors(LITTLE) {
        let (status, answer) = server.post(route, &body).await;
        assert_eq!(status, 200, "{name}: {}", &answer[..answer.len().min(1500)]);
        assert_eq!(server.in_use(), 0, "{name}");
    }
}

/// The values a document is sorted by are copies as well, and there may be many of them.
#[tokio::test(flavor = "multi_thread")]
async fn the_sort_keys_of_a_document_are_counted_at_every_door() {
    let server = Server::start().await;
    let ids = json!({"_id": 1});
    let sorts = |sort: Value| {
        [
            ("find", json!({"filter": {}, "sort": sort, "projection": ids})),
            ("aggregate", json!({"pipeline": [{"$sort": sort}, {"$project": ids}]})),
            ("aggregate", json!({"pipeline": [{"$sort": sort}, {"$limit": 1}, {"$project": ids}]})),
            (
                "find_and_modify",
                json!({
                    "filter": {}, "sort": sort, "update": {"$set": {"z": 1}}, "projection": ids,
                }),
            ),
        ]
    };
    for (route, body) in sorts(json!({"s": 1, "t": 1, "u": 1})) {
        let (status, answer) = server.post(route, &body).await;
        let answer = &answer[..answer.len().min(1500)];
        assert_eq!(status, 413, "{route} {body}: {answer}");
        assert!(answer.contains("aggregate.expression_memory_bytes"), "{route}: {answer}");
        assert_eq!(server.in_use(), 0, "{route}");
    }
    for (route, body) in sorts(json!({"s.f1": 1, "t.f2": 1, "u.f3": 1, "_id": 1})) {
        let (status, answer) = server.post(route, &body).await;
        assert_eq!(status, 200, "{route}: {}", &answer[..answer.len().min(1500)]);
        assert_eq!(server.in_use(), 0, "{route}");
    }
}

/// `each` numbers in a variable, and a loop over them that ends at the deadline of the request.
fn holds_until_the_deadline(each: i32) -> Value {
    let turns = json!({"$reduce": {"input": range(1_000), "initialValue": 0, "in": {"$reduce": {
        "input": range(1_000), "initialValue": 0, "in": {"$reduce": {
            "input": range(1_000), "initialValue": 0,
            "in": {"$add": ["$$value", {"$arrayElemAt": ["$$x", 0]}]}}}}}}});
    json!({"$let": {"vars": {"x": range(each)}, "in": {"$add": [{"$size": "$$x"}, turns]}}})
}

/// While a request has most of the memory, a read waits for it and a write that has the writer
/// does not: each is then told to come again, and not that it is too large.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_request_that_others_leave_too_little_is_told_to_come_again() {
    let server = Server::start().await;
    // Two thirds of the memory.
    let slow = json!({"filter": {
        "_id": 1, "$expr": {"$gt": [holds_until_the_deadline(50_000), 1]},
    }});
    let addr = server.addr;
    let holding = tokio::spawn(async move { post(addr, "find", &slow).await });
    let started = Instant::now();
    while server.in_use() < EXPRESSIONS / 2 {
        let took = started.elapsed();
        if holding.is_finished() {
            panic!("the request that was to hold it ended after {took:?}: {:?}", holding.await);
        }
        assert!(took < Duration::from_secs(10), "{} in use after {took:?}", server.in_use());
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    let busy = |route: &'static str, body: Value| {
        let server = &server;
        async move {
            let started = Instant::now();
            let (status, answer) = server.post(route, &body).await;
            assert_eq!(status, 503, "{route}: {answer}");
            assert!(answer.contains("\"error\":\"timeout\""), "{route}: {answer}");
            assert!(answer.contains("\"retry\":\"wait\""), "{route}: {answer}");
            assert!(answer.contains("aggregate.expression_memory_bytes"), "{route}: {answer}");
            assert!(answer.to_lowercase().contains("retry-after: 1"), "{route}: {answer}");
            started.elapsed()
        }
    };
    let fits_alone = json!({"_id": 1, "$expr": holds(8_000)});
    let update = json!({"filter": fits_alone, "update": {"$set": {"z": 1}}});
    let took = busy("update", update.clone()).await;
    assert!(took < Duration::from_secs(4), "a write that has the writer waited {took:?}");
    busy("find", json!({"filter": fits_alone})).await;
    // The one that had the memory is stopped by its own deadline, and the rest is answered.
    let (status, answer) = holding.await.unwrap();
    assert_eq!(status, 503, "{answer}");
    let started = Instant::now();
    while server.in_use() > 0 {
        assert!(started.elapsed() < Duration::from_secs(10), "{} in use", server.in_use());
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    let (status, answer) = server.post("update", &update).await;
    assert_eq!(status, 200, "{answer}");
}

/// The server has one thread that reads the requests, and none of them is evaluated on it: a small
/// request is answered while others go on until their deadline.
#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn a_request_that_is_long_in_the_making_leaves_the_server_answering() {
    let server = Server::start().await;
    let by_id = json!({"filter": {
        "_id": 1, "$expr": {"$gt": [holds_until_the_deadline(15_000), 1]},
    }});
    let after_a_group = json!({"pipeline": [
        {"$group": {"_id": null, "n": {"$sum": 1}}},
        {"$project": {"n": holds_until_the_deadline(15_000)}},
    ]});
    let mut running = Vec::new();
    // Each holds more than a MiB while it runs, and so do both of them together.
    for (name, route, body, held) in [
        ("a find by _id", "find", by_id, 1 << 20),
        ("a stage after a $group", "aggregate", after_a_group, 5 << 19),
    ] {
        let addr = server.addr;
        running.push(tokio::spawn(async move { post(addr, route, &body).await }));
        let started = Instant::now();
        while server.in_use() < held {
            let took = started.elapsed();
            assert!(took < Duration::from_secs(10), "{name}: {} in use", server.in_use());
            // This thread is none of the server's, and a timer would be the server's.
            std::thread::sleep(Duration::from_millis(5));
        }
        let (status, answer) = server.post("find", &json!({"filter": {"_id": 1}})).await;
        assert_eq!(status, 200, "{answer}");
        // They have not ended yet.
        assert!(server.in_use() >= held, "{name} kept the server from answering");
    }
    for request in running {
        let (status, answer) = request.await.unwrap();
        assert_eq!(status, 503, "{answer}");
    }
}

/// Requests that each take more than half of the memory are answered when they come at one time: the
/// others wait until the one before them has ended.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn requests_that_take_most_of_the_memory_are_answered_one_after_the_other() {
    let server = Server::start().await;
    let addr = server.addr;
    // Some 5 MB in hand of 8, ten times over.
    let again =
        json!({"$sum": {"$map": {"input": range(10), "in": {"$cond": [holds(8_000), 1, 0]}}}});
    let body = json!({"pipeline": [{"$match": {"_id": 1}}, {"$project": {"n": again}}]});
    let all: Vec<_> = (0..8)
        .map(|_| {
            let body = body.clone();
            tokio::spawn(async move { post(addr, "aggregate", &body).await })
        })
        .collect();
    for request in all {
        let (status, answer) = request.await.unwrap();
        assert_eq!(status, 200, "{answer}");
        assert!(answer.contains("\"n\":10"), "{answer}");
    }
}
