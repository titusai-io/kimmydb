//! A query cannot end the node by building a value too deep for a stack: over HTTP, on a server
//! whose threads have the stack the server's have, every request that did is answered with a
//! `400` that names the limit, and the server answers the next one.
//!
//! A stack that overflows ends the process, so the server runs in a child of the test: its end
//! is a failure of the test, and not of the ones beside it.

use std::process::Command;
use std::sync::Arc;

use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

const PROBE: &str = "KIMMY_NESTED_PROBE";

/// The stack of a thread of the server, a worker or one of the blocking pool: its runtime sets
/// none, so it is the standard library's 2 MiB. The frames of a debug build are several times
/// larger, and an answer of 256 levels takes nearly all of that there, so its stack is larger too.
const THREAD_STACK: usize = if cfg!(debug_assertions) { 8 << 20 } else { 2 << 20 };

struct Server {
    addr: std::net::SocketAddr,
    _dir: tempfile::TempDir,
}

impl Server {
    /// The real router on a loopback socket, with two documents in `lab.b`.
    async fn start() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let engine = kimmy_storage::Engine::open(&dir.path().join("kimmy.redb")).unwrap();
        let tokens = kimmy_auth::TokenIssuer::new("a-long-enough-test-secret-for-nesting", 3600);
        let state = kimmy_api::state(
            Arc::new(engine),
            tokens.unwrap(),
            true,
            kimmy_api::RateLimits::disabled(),
        );
        let state = state.unwrap();
        state.engine.create_collection("lab", "b").unwrap();
        let coll = state.engine.get_collection("lab", "b").unwrap();
        state.engine.insert(&coll, bson::doc! {"_id": 1, "q": 1, "next": 2}).unwrap();
        state.engine.insert(&coll, bson::doc! {"_id": 2, "q": 2}).unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, kimmy_api::router(state)).await });
        Self { addr, _dir: dir }
    }

    /// The status and the text of the answer to `body` posted to `route` of the collection.
    async fn post(&self, route: &str, body: &Value) -> (u16, String) {
        let body = body.to_string();
        let request = format!(
            "POST /v1/db/lab/coll/b/{route} HTTP/1.1\r\nHost: kimmy\r\nConnection: close\r\n\
             Content-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
            body.len()
        );
        let mut stream = tokio::net::TcpStream::connect(self.addr).await.unwrap();
        stream.write_all(request.as_bytes()).await.unwrap();
        let mut answer = String::new();
        stream.read_to_string(&mut answer).await.unwrap();
        let status = answer.split(' ').nth(1).and_then(|s| s.parse().ok());
        (status.unwrap_or_else(|| panic!("no status: {answer:?}")), answer)
    }

    async fn aggregate(&self, pipeline: Value) -> (u16, String) {
        self.post("aggregate", &json!({ "pipeline": pipeline })).await
    }

    /// `body` is refused with a `400` whose message says `why`, and the server is there after it.
    async fn refuses(&self, name: &str, route: &str, body: Value, why: &str) {
        let (status, answer) = self.post(route, &body).await;
        assert_eq!(status, 400, "{name}: {answer}");
        assert!(answer.contains("\"error\":\"bad_request\""), "{name}: {answer}");
        assert!(answer.contains(why), "{name}: {answer}");
        let (status, answer) = self.post("find", &json!({"filter": {"_id": 1}})).await;
        assert_eq!(status, 200, "after {name}: {answer}");
    }
}

/// Run `test` again in a process of its own, where `body` runs on a runtime with threads of
/// [`THREAD_STACK`].
fn in_a_child<F: Future<Output = ()> + Send + 'static>(test: &str, body: F) {
    if std::env::var_os(PROBE).is_some() {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .thread_stack_size(THREAD_STACK)
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(async { tokio::spawn(body).await.unwrap() });
        println!("NESTED_PROBE_FINISHED");
        return;
    }
    let output = Command::new(std::env::current_exe().unwrap())
        .args(["--exact", test, "--nocapture"])
        .env(PROBE, "1")
        .output()
        .unwrap();
    let said = String::from_utf8_lossy(&output.stdout);
    assert!(
        output.status.success() && said.contains("NESTED_PROBE_FINISHED"),
        "the server did not live through it ({}): {said}{}",
        output.status,
        String::from_utf8_lossy(&output.stderr)
    );
}

/// `leaf` inside `n` objects.
fn nested(leaf: Value, n: usize) -> Value {
    (0..n).fold(leaf, |inside, _| json!({ "v": inside }))
}

/// Stages that make `v` a value of `levels` levels, 50 in each: a body may nest 128 in all.
fn stages_to(levels: usize) -> Vec<Value> {
    let mut stages = vec![json!({"$project": {"v": "$q"}})];
    let mut left = levels;
    while left > 0 {
        let n = left.min(50);
        stages.push(json!({"$set": {"v": nested(json!("$v"), n)}}));
        left -= n;
    }
    stages
}

/// [`stages_to`], and `then`.
fn deep_then(levels: usize, then: Value) -> Value {
    let mut stages = stages_to(levels);
    stages.push(then);
    json!(stages)
}

fn reduced(initial: Value, body: Value) -> Value {
    json!({"$reduce": {"input": {"$range": [0, 20_000]}, "initialValue": initial, "in": body}})
}

fn names(n: usize) -> String {
    vec!["a"; n].join(".")
}

const TOO_DEEP: &str = "nested deeper than 256 levels, the limit for a value in a query";

#[test]
fn a_query_that_nests_without_end_is_refused_and_the_server_answers_on() {
    in_a_child("a_query_that_nests_without_end_is_refused_and_the_server_answers_on", async {
        let server = Server::start().await;
        let object = || reduced(json!(1), json!({"v": "$$value"}));
        let array = reduced(json!([]), json!(["$$value"]));
        let set_field = json!({"$setField": {"field": "v", "input": {}, "value": "$$value"}});
        let to_object = json!({"$arrayToObject": [[["v", "$$value"]]]});
        for (name, v) in [
            ("an object literal", object()),
            ("an array literal", array.clone()),
            ("$setField", reduced(json!({}), set_field)),
            ("$mergeObjects", reduced(json!({}), json!({"$mergeObjects": [{"v": "$$value"}]}))),
            ("$arrayToObject", reduced(json!({}), to_object)),
            ("$concatArrays", reduced(json!([]), json!({"$concatArrays": [["$$value"]]}))),
            ("a result that is not returned", json!({"$size": array})),
        ] {
            let body = json!({"pipeline": [{"$project": {"v": v}}]});
            server.refuses(name, "aggregate", body, TOO_DEEP).await;
        }
        let repeated = |stage: Value, times: usize| json!({"pipeline": vec![stage; times]});
        let wrap = nested(json!("$v"), 100);
        for (name, body) in [
            ("60 $project stages", repeated(json!({"$project": {"v": wrap}}), 60)),
            ("60 $set stages", repeated(json!({"$set": {"v": wrap}}), 60)),
            (
                "1,000 $group stages",
                repeated(json!({"$group": {"_id": null, "v": {"$push": "$$ROOT"}}}), 1000),
            ),
            ("$match", json!({"pipeline": [{"$match": {"$expr": {"$ne": [object(), 1]}}}]})),
        ] {
            server.refuses(name, "aggregate", body, TOO_DEEP).await;
        }
        let find = json!({"filter": {"$expr": {"$ne": [object(), 1]}}});
        server.refuses("a find", "find", find, TOO_DEEP).await;
        // The projection of a find takes no such operator, and says that.
        let projected = json!({"filter": {}, "projection": {"v": object()}});
        server.refuses("a find's projection", "find", projected, "$reduce is not supported").await;
        for (route, multi) in [("update", true), ("update", false), ("find_and_modify", false)] {
            let mut body = json!({"filter": {"_id": 1}, "update": [{"$set": {"v": object()}}]});
            if multi {
                body["multi"] = json!(true);
            }
            server.refuses("an update pipeline", route, body, TOO_DEEP).await;
        }
    });
}

#[test]
fn a_path_longer_than_a_value_is_deep_is_refused_and_the_server_answers_on() {
    in_a_child("a_path_longer_than_a_value_is_deep_is_refused_and_the_server_answers_on", async {
        let server = Server::start().await;
        let long = names(200_000);
        let p = long.as_str();
        let too_long = "a path of 200000 names is over the limit of 256 levels";
        for stage in [
            json!({"$project": {p: 1}}),
            json!({"$project": {p: "$q"}}),
            json!({"$set": {p: 1}}),
            json!({"$unset": p}),
            json!({"$unwind": {"path": "$q", "includeArrayIndex": p}}),
            json!({"$setWindowFields": {"sortBy": {"_id": 1}, "output": {p: {"$sum": 1}}}}),
            json!({"$fill": {"output": {p: {"value": 1}}}}),
        ] {
            let name = stage.as_object().unwrap().keys().next().unwrap().clone();
            server.refuses(&name, "aggregate", json!({"pipeline": [stage]}), too_long).await;
        }
        let find = json!({"filter": {}, "projection": {p: 1}});
        server.refuses("a find's projection", "find", find, too_long).await;
        let set = json!({"filter": {"_id": 1}, "update": {"$set": {p: 1}}});
        server.refuses("an update", "update", set, too_long).await;
        let rename = json!({"filter": {"_id": 1}, "update": {"$rename": {"q": p}}});
        server.refuses("$rename", "update", rename, too_long).await;
        let seed = json!({"filter": {p: 1}, "update": {"$set": {"z": 1}}, "upsert": true});
        server.refuses("an upsert", "find_and_modify", seed, too_long).await;
        // As many names as a value has levels, for a document that may not be stored so deep.
        let set = json!({"filter": {"_id": 1}, "update": {"$set": {names(256): 1}}});
        server.refuses("an update of 256 names", "update", set, "invalid update: ").await;
        let (status, answer) =
            server.post("find", &json!({"filter": {}, "projection": {names(256): 1}})).await;
        assert_eq!(status, 200, "{answer}");
    });
}

/// How many levels the deepest document of an aggregation's answer has: its body is an object
/// with an array of them.
fn levels_answered(answer: &str) -> usize {
    let (_, body) = answer.split_once("\r\n\r\n").expect("a body");
    assert!(body.starts_with('{') && body.contains(":[{"), "{body}");
    let (mut deepest, mut now) = (0usize, 0usize);
    for c in body.chars() {
        match c {
            '{' | '[' => now += 1,
            '}' | ']' => now -= 1,
            _ => {}
        }
        deepest = deepest.max(now);
    }
    deepest - 2
}

#[test]
fn an_answer_of_256_levels_is_given_and_one_of_257_is_refused() {
    in_a_child("an_answer_of_256_levels_is_given_and_one_of_257_is_refused", async {
        let server = Server::start().await;
        // Each stage and the levels it puts around `v`, the document included: those the
        // executor runs, and two of the others.
        let join = |stages: Vec<Value>| json!({"from": "b", "pipeline": stages, "as": "j"});
        for (name, adds, pipeline) in [
            ("$set", 1, (|n| json!(stages_to(n))) as fn(usize) -> Value),
            ("$group", 2, |n| deep_then(n, json!({"$group": {"_id": null, "x": {"$push": "$v"}}}))),
            ("$facet", 3, |n| deep_then(n, json!({"$facet": {"f": [{"$match": {}}]}}))),
        ] {
            let (status, answer) = server.aggregate(pipeline(256 - adds)).await;
            assert_eq!((status, levels_answered(&answer)), (200, 256), "{name}: {answer}");
            let body = json!({"pipeline": pipeline(257 - adds)});
            server.refuses(name, "aggregate", body, TOO_DEEP).await;
        }
        // The document that is joined is two levels down in the one it is joined to.
        let (status, answer) = server.aggregate(json!([{"$lookup": join(stages_to(253))}])).await;
        assert_eq!((status, levels_answered(&answer)), (200, 256), "$lookup: {answer}");
        let body = json!({"pipeline": [{"$lookup": join(stages_to(254))}]});
        server.refuses("$lookup", "aggregate", body, TOO_DEEP).await;
        // A join in a join, each of which adds two levels: a request of a few kilobytes.
        let joins =
            |n: usize| (0..n).fold(stages_to(200), |p, _| vec![json!({"$lookup": join(p)})]);
        let (status, answer) = server.aggregate(json!(joins(8))).await;
        assert_eq!((status, levels_answered(&answer)), (200, 217), "joins: {answer}");
        let mut pushed = joins(8);
        pushed.extend(vec![json!({"$group": {"_id": null, "v": {"$push": "$$ROOT"}}}); 20]);
        server.refuses("joins", "aggregate", json!({"pipeline": pushed}), TOO_DEEP).await;
        // `$graphLookup` copies documents of the collection, which are stored and so shallow, into
        // the document it is given, which can be as deep as a value may be and stay so.
        let graph = json!({"$graphLookup": {
            "from": "b", "startWith": 1, "connectFromField": "next", "connectToField": "_id",
            "maxDepth": 5, "as": "g",
        }});
        let (status, answer) = server.aggregate(deep_then(255, graph)).await;
        assert_eq!((status, levels_answered(&answer)), (200, 256), "$graphLookup: {answer}");
        // What is built may be deeper than what is stored, and storing it is refused as before.
        let stored = "it would nest a document deeper than 128 levels";
        for sink in [json!({"$merge": {"into": "c"}}), json!({"$out": "c"})] {
            let body = json!({"pipeline": deep_then(200, sink)});
            server.refuses("a stage that writes", "aggregate", body, stored).await;
        }
        let update = json!({"filter": {"_id": 1}, "update": stages_to(200)[1..]});
        server.refuses("an update pipeline", "update", update, "invalid update: ").await;
    });
}
