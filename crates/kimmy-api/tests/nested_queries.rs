//! A query cannot end the node by building a value too deep for a stack: over HTTP, on a server
//! whose threads have the stack the server's have, every request that did is answered with a
//! `400` that names the limit, and the server answers the next one. Nor can it by a path that
//! was read once for each way through a value, whose number doubled with each level, or by one
//! value written to every element of an array.
//!
//! A stack that overflows ends the process, and so does memory that runs out, so the server runs
//! in a child of the test, with little memory to take: its end is a failure of the test, and not
//! of the ones beside it.

use std::process::Command;
use std::sync::Arc;
use std::time::Duration;

use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

const PROBE: &str = "KIMMY_NESTED_PROBE";

/// The stack of a thread of the server, a worker or one of the blocking pool: its runtime sets
/// none, so it is the standard library's 2 MiB. The frames of a debug build are several times
/// larger, and an answer of 256 levels takes nearly all of that there, so its stack is larger too.
const THREAD_STACK: usize = if cfg!(debug_assertions) { 8 << 20 } else { 2 << 20 };

/// The address space of a child in KiB, where a shell can set one: many times what a server with
/// a few documents uses, and little of a machine.
const CHILD_KIB: usize = 4 << 20;

/// How long a request may take. Each is of a few kilobytes and answered in well under a second.
const PATIENCE: Duration = Duration::from_secs(60);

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
        self.send("POST", &format!("coll/b/{route}"), body).await
    }

    /// The status and the text of the answer to `body` sent to `path` of the database.
    async fn send(&self, method: &str, path: &str, body: &Value) -> (u16, String) {
        let body = body.to_string();
        let request = format!(
            "{method} /v1/db/lab/{path} HTTP/1.1\r\nHost: kimmy\r\nConnection: close\r\n\
             Content-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
            body.len()
        );
        let mut answer = String::new();
        let answered = async {
            let mut stream = tokio::net::TcpStream::connect(self.addr).await.unwrap();
            stream.write_all(request.as_bytes()).await.unwrap();
            stream.read_to_string(&mut answer).await.unwrap();
        };
        in_time(answered, method, path).await;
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

/// `answer`, or the end of the child: a thread that does not come back would keep the runtime, and
/// the test with it, from ending.
async fn in_time<T>(answer: impl Future<Output = T>, method: &str, path: &str) -> T {
    match tokio::time::timeout(PATIENCE, answer).await {
        Ok(answer) => answer,
        Err(_) => {
            eprintln!("{method} {path} was not answered in {PATIENCE:?}");
            std::process::abort();
        }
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
    let limited = format!("ulimit -v {CHILD_KIB} 2>/dev/null; exec \"$0\" \"$@\"");
    let output = Command::new("sh")
        .args(["-c", &limited])
        .arg(std::env::current_exe().unwrap())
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
        let too_long = "a dotted path may have at most 256 names, this one has 200000";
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

/// `leaf` inside `n` arrays, each of one object with the field `0`: two levels for each.
fn tower(leaf: Value, n: usize) -> Value {
    (0..n).fold(leaf, |inside, _| json!([{ "0": inside }]))
}

/// The path `a` and `n` names of `0`, each a position in an array of [`tower`] and a field of its
/// member. The leaf of `n` towers is read by `n` to `2 n` of them.
fn zeros(n: usize) -> String {
    format!("a{}", ".0".repeat(n))
}

/// The number of documents an answer holds, by the `_id` each has.
fn answered(answer: &str) -> usize {
    answer.matches("\"_id\":").count()
}

#[test]
fn a_path_of_digits_over_arrays_in_arrays_is_answered_at_once() {
    in_a_child("a_path_of_digits_over_arrays_in_arrays_is_answered_at_once", async {
        let server = Server::start().await;
        // A reader alone, on a collection of two flat documents.
        let built = json!({"$project": {"a": {"$literal": tower(json!(1), 48)}}});
        // A search of an array in the body of another, `n` times.
        let bodies = |n: usize, path: &str, value: i32| {
            (0..n).fold(json!({"0": value}), |inside, _| json!({path: {"$elemMatch": inside}}))
        };
        let join = |from: String| {
            json!({"$lookup": {
                "from": "b", "localField": from, "foreignField": "_id", "as": "j",
            }})
        };
        for (name, stages, found) in [
            ("$match", vec![json!({"$match": {zeros(50): 1}})], 2),
            ("$match on another value", vec![json!({"$match": {zeros(50): 7}})], 0),
            ("$match past the leaf", vec![json!({"$match": {zeros(97): 1}})], 0),
            ("$elemMatch", vec![json!({"$match": {zeros(60): {"$elemMatch": {"0": 1}}}})], 2),
            (
                "$elemMatch in itself",
                vec![json!({"$match": {"a": {"$elemMatch": bodies(47, "0", 1)}}})],
                2,
            ),
            (
                "$elemMatch in itself, each by many ways",
                vec![json!({"$match": {"a": {"$elemMatch": bodies(23, "0.0.0", 7)}}})],
                0,
            ),
            ("$lookup", vec![join(zeros(50)), json!({"$match": {"j.q": 1}})], 4),
        ] {
            let mut pipeline = vec![built.clone()];
            pipeline.extend(stages);
            let (status, answer) = server.aggregate(json!(pipeline)).await;
            assert_eq!((status, answered(&answer)), (200, found), "{name}: {answer}");
        }

        // A stored one, a write that finds it by such a path, and the write after that.
        let tall = json!({"_id": "t", "a": tower(json!(1), 48)});
        let (status, answer) = server.post("docs", &tall).await;
        assert_eq!(status, 200, "{answer}");
        for (value, matched) in [(7, 0), (1, 1)] {
            let filter = json!({"_id": "t", zeros(95): value});
            let update = json!({"filter": filter, "update": {"$set": {"z": 1}}});
            let (status, answer) = server.post("update", &update).await;
            assert_eq!(status, 200, "{answer}");
            assert!(answer.contains(&format!("\"matched\":{matched}")), "{answer}");
        }
        // It held the writer of the node, whatever the collection.
        let (status, answer) = server.send("POST", "collections", &json!({"name": "other"})).await;
        assert!((200..300).contains(&status), "{answer}");
        let (status, answer) = server.send("POST", "coll/other/docs", &json!({"_id": 1})).await;
        assert_eq!(status, 200, "{answer}");
    });
}

#[test]
fn a_watch_filter_of_digits_over_arrays_in_arrays_is_answered_at_once() {
    in_a_child("a_watch_filter_of_digits_over_arrays_in_arrays_is_answered_at_once", async {
        let server = Server::start().await;
        let mut stream = tokio::net::TcpStream::connect(server.addr).await.unwrap();
        // `{"a.0.0...": 1}`, whose braces, quotes and colon a URL holds escaped.
        let filter = format!("%7B%22{}%22%3A1%7D", zeros(50));
        let request = format!(
            "GET /v1/db/lab/coll/b/watch?filter={filter} HTTP/1.1\r\nHost: kimmy\r\n\
             Upgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Version: 13\r\n\
             Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\r\n"
        );
        stream.write_all(request.as_bytes()).await.unwrap();
        let mut said = Vec::new();
        let mut until = async |text: &str| {
            let read = async {
                while !String::from_utf8_lossy(&said).contains(text) {
                    assert_ne!(stream.read_buf(&mut said).await.unwrap(), 0, "closed: {said:?}");
                }
            };
            in_time(read, "watch for", text).await;
        };
        until("101 Switching Protocols").await;
        until("\r\n\r\n").await;
        for (id, leaf) in [("other", 7), ("found", 1)] {
            let tall = json!({"_id": id, "a": tower(json!(leaf), 48)});
            let (status, answer) = server.post("docs", &tall).await;
            assert_eq!(status, 200, "{answer}");
        }
        until("found").await;
        assert!(!String::from_utf8_lossy(&said).contains("other"));
    });
}

/// A definition that a client's body has room for and that the row of the collection does not:
/// it was stored, and then neither the collection nor the database could be listed, dropped or
/// opened again.
#[test]
fn a_definition_too_deep_to_be_read_back_is_refused_and_the_collection_is_there() {
    let test = "a_definition_too_deep_to_be_read_back_is_refused_and_the_collection_is_there";
    in_a_child(test, async {
        let server = Server::start().await;
        let arrays = |n: usize| (0..n).fold(json!(1), |inside, _| json!([inside]));
        let schema = |n: usize| json!({"$jsonSchema": {"enum": arrays(n)}});
        let filter = |n: usize| json!({"x": nested(json!(1), n)});
        let index = |n: usize| {
            json!({
                "name": "deep", "fields": [{"path": "q"}], "partialFilterExpression": filter(n),
            })
        };
        let refused = [
            ("PUT", "coll/b/validator", json!({"validator": schema(124)})),
            ("POST", "collections", json!({"name": "new", "validator": schema(124)})),
            ("POST", "coll/b/indexes", index(123)),
        ];
        for (method, path, body) in &refused {
            let (status, answer) = server.send(method, path, body).await;
            assert_eq!(status, 400, "{method} {path}: {answer}");
            assert!(answer.contains("nested too deeply to be stored"), "{method} {path}: {answer}");
            let (status, answer) = server.send("GET", "collections", &json!({})).await;
            assert_eq!(status, 200, "after {method} {path}: {answer}");
            assert!(!answer.contains("\"new\""), "{answer}");
        }
        // The deepest that is taken is read back, and everything about it can be changed.
        for (method, path, body) in [
            ("PUT", "coll/b/validator", json!({"validator": schema(123)})),
            ("POST", "coll/b/indexes", index(122)),
        ] {
            let (status, answer) = server.send(method, path, &body).await;
            assert!((200..300).contains(&status), "{method} {path}: {answer}");
        }
        for (method, path) in [
            ("GET", "collections"),
            ("GET", "coll/b/indexes"),
            ("DELETE", "coll/b/validator"),
            ("DELETE", "coll/b/indexes/deep"),
            ("DELETE", "coll/b"),
        ] {
            let (status, answer) = server.send(method, path, &json!({})).await;
            assert!((200..300).contains(&status), "{method} {path}: {answer}");
        }
    });
}

/// One value of a request or of a document, written to or copied beside each element of an
/// array, is counted at each of them before it is written.
#[test]
fn a_value_written_to_every_element_of_an_array_is_refused_before_it_is() {
    in_a_child("a_value_written_to_every_element_of_an_array_is_refused_before_it_is", async {
        let server = Server::start().await;
        let alive = async |name: &str| {
            let (status, answer) = server.post("find", &json!({"filter": {"_id": 1}})).await;
            assert_eq!(status, 200, "after {name}: {answer}");
        };
        // A reader alone.
        let range = json!({"$set": {"v": {"$range": [0, 10_000]}}});
        for (name, stage) in [
            ("$set", json!({"$set": {"v.x": "$v"}})),
            ("$project", json!({"$project": {"v.x": "$v"}})),
        ] {
            let size = json!({"$project": {"n": {"$size": "$v"}}});
            let (status, answer) = server.aggregate(json!([range, stage, size])).await;
            assert_eq!(status, 413, "{name}: {answer}");
            assert!(answer.contains("\"error\":\"answer_too_large\""), "{name}: {answer}");
            assert!(answer.contains("16 MiB document limit"), "{name}: {answer}");
            alive(name).await;
        }

        // Writers, on both kinds of collection.
        let objects = vec![json!({}); 20_000];
        let mut arrays = json!({"_id": "a"});
        let mut past_the_end = json!({});
        for n in 0..40 {
            arrays[format!("a{n}")] = json!([]);
            past_the_end[format!("a{n}.1500000")] = json!(1);
        }
        let big = "x".repeat(1 << 20);
        for policy in ["document", "field"] {
            let new = json!({"name": policy, "mergePolicy": policy});
            let (status, answer) = server.send("POST", "collections", &new).await;
            assert!((200..300).contains(&status), "{answer}");
            let at = |route: &str| format!("coll/{policy}/{route}");
            for doc in [&json!({"_id": "l", "l": objects}), &arrays] {
                let (status, answer) = server.send("POST", &at("docs"), doc).await;
                assert_eq!(status, 200, "{answer}");
            }
            for (name, id, update) in [
                ("$[]", "l", json!({"$set": {"l.$[].x": big}})),
                ("$push", "l", json!({"$push": {"l.$[].x": big}})),
                ("names", "l", json!({"$set": {(format!("l.$[].{big}")): 1}})),
                ("positions past the end", "a", json!({"$set": past_the_end})),
            ] {
                for route in ["update", "find_and_modify"] {
                    let body = json!({"filter": {"_id": id}, "update": update});
                    let (status, answer) = server.send("POST", &at(route), &body).await;
                    let answer = &answer[..answer.len().min(2000)];
                    assert_eq!(status, 413, "{policy} {route} {name}: {answer}");
                    assert!(answer.contains("\"error\":\"document_too_large\""), "{answer}");
                    alive(name).await;
                }
            }
            let piped = json!({"filter": {"_id": "l"}, "update": [{"$set": {"l.x": big}}]});
            let (status, answer) = server.send("POST", &at("update"), &piped).await;
            assert_eq!(status, 413, "{policy}, a pipeline: {answer}");
            // A long path is no longer for each element that has nothing there.
            let long = "n".repeat(500_000);
            let unset = json!({"$unset": {(format!("l.$[].{long}")): 1}, "$set": {"z": 1}});
            let body = json!({"filter": {"_id": "l"}, "update": unset});
            let (status, answer) = server.send("POST", &at("update"), &body).await;
            assert_eq!(status, 200, "{policy}: {answer}");
        }

        // A field beside an array: in the order of a sort, and in the keys of an index.
        for name in ["s", "w"] {
            let (status, answer) = server.send("POST", "collections", &json!({"name": name})).await;
            assert!((200..300).contains(&status), "{answer}");
        }
        let rows: Vec<Value> = (0..20_000).map(|n| json!({"x": n % 7, "y": n})).collect();
        let sorted = json!({"_id": "s", "a": rows, "b": big});
        let (status, answer) = server.send("POST", "coll/s/docs", &sorted).await;
        assert_eq!(status, 200, "{answer}");
        let find =
            json!({"filter": {}, "sort": {"a.x": 1, "a.y": 1, "b": 1}, "projection": {"_id": 1}});
        let (status, answer) = server.send("POST", "coll/s/find", &find).await;
        assert_eq!(status, 200, "{answer}");
        let wide = json!({"_id": "w", "a": (0..900).collect::<Vec<i32>>(), "b": big});
        let (status, answer) = server.send("POST", "coll/w/docs", &wide).await;
        assert_eq!(status, 200, "{answer}");
        let index = json!({"fields": [{"path": "b"}, {"path": "a"}]});
        let (status, answer) = server.send("POST", "coll/w/indexes", &index).await;
        assert_eq!(status, 400, "{answer}");
        assert!(answer.contains("901 entries would take"), "{answer}");
        alive("an index").await;
    });
}

/// One value copied as often as a request names it: an operator has all of its operands before it
/// begins. These are 5 GB, from requests of 12 KB and less. What is only looked at is not copied.
#[test]
fn a_value_read_by_hundreds_of_operands_is_refused_before_it_is() {
    in_a_child("a_value_read_by_hundreds_of_operands_is_refused_before_it_is", async {
        let server = Server::start().await;
        let ten_times = json!({"$set": {"s": {"$concat": vec!["$s"; 10]}}});
        let mut large = vec![json!({"$set": {"s": "x".repeat(1000)}})];
        large.extend(vec![ten_times; 4]);
        let after = |stages: &[Value]| Value::from([&large[..], stages].concat());
        let named = |value: Value| -> Value {
            (0..500)
                .map(|n| (format!("x{n}"), value.clone()))
                .collect::<serde_json::Map<_, _>>()
                .into()
        };
        // Each of the variables is read in `times` places.
        let read = |times: usize| -> Vec<Value> {
            (0..500 * times).map(|n| json!({"$strLenBytes": format!("$$x{}", n / times)})).collect()
        };
        let one = json!({"$project": {"n": 1}});
        let max = |of: Value| json!({"$project": {"n": {"$strLenBytes": {"$max": vec![of; 500]}}}});
        let matching =
            |of: Value| json!({"$match": {"$expr": {"$eq": [0, {"$sum": vec![of; 500]}]}}});
        let bound = |times: usize| {
            json!({"$project": {"n": {
                "$let": {"vars": named("$s".into()), "in": {"$add": read(times)}}
            }}})
        };
        for (name, stage, n) in [
            ("$max", max("$s".into()), "10000000"),
            ("$eq in $match", matching("$s".into()), "\"_id\":1"),
            ("$let", bound(1), "5000000000"),
        ] {
            let (status, answer) = server.aggregate(after(&[stage, one.clone()])).await;
            let answer = &answer[..answer.len().min(500)];
            assert_eq!(status, 200, "{name}: {answer}");
            assert!(answer.contains(n), "{name}: {answer}");
        }
        let copy = json!({"$concat": ["$s"]});
        for (name, stage) in [
            ("$max", max(copy.clone())),
            ("$eq in $match", matching(copy)),
            ("$let", bound(2)),
            (
                "the let of a $lookup",
                json!({"$lookup": {"from": "b", "let": named("$s".into()), "pipeline": [], "as": "j"}}),
            ),
            ("$fill", json!({"$fill": {"output": named(json!({"value": "$s"}))}})),
        ] {
            let (status, answer) = server.aggregate(after(&[stage, one.clone()])).await;
            let answer = &answer[..answer.len().min(500)];
            assert_eq!(status, 413, "{name}: {answer}");
            assert!(answer.contains("\"error\":\"answer_too_large\""), "{name}: {answer}");
            let (status, answer) = server.post("find", &json!({"filter": {"_id": 1}})).await;
            assert_eq!(status, 200, "after {name}: {answer}");
        }
        // Outside an aggregation the value is made for each operand.
        let range = json!({"$range": [0, 1_000_000]});
        let sum = json!({"$sum": vec![range; 200]});
        let find = json!({"filter": {"$expr": {"$gt": [sum, 1]}}});
        let update = json!({"filter": {"_id": 1}, "update": [{"$set": {"n": sum}}]});
        for (route, body) in [("find", find), ("update", update)] {
            let (status, answer) = server.post(route, &body).await;
            assert_eq!(status, 413, "{route}: {answer}");
            assert!(answer.contains("aggregate.expression_memory_bytes"), "{route}: {answer}");
        }
        let (status, answer) = server.post("find", &json!({"filter": {"_id": 1}})).await;
        assert_eq!(status, 200, "{answer}");
    });
}
