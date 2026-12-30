//! What the body of a request takes in memory at its peak, measured with a counting allocator for
//! each kind of value at the doors that make the most of it, against the figure that is taken from
//! the node's account before it is parsed (`kimmy_api::request_memory`, ADR-319).
//!
//! One test function, so that nothing else allocates while a request is measured.

use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicIsize, Ordering};

use axum::body::Body;
use axum::http::Request;
use kimmy_api::request_memory::{self, Door, Tally};
use kimmy_storage::Engine;
use tower::ServiceExt;

struct Counting;

static LIVE: AtomicIsize = AtomicIsize::new(0);
static PEAK: AtomicIsize = AtomicIsize::new(0);

unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let ptr = unsafe { System.alloc(layout) };
        if !ptr.is_null() {
            // What a block takes beside its contents: a small one is a multiple of 16 bytes.
            let size = (layout.size().next_multiple_of(16) + 8) as isize;
            let now = LIVE.fetch_add(size, Ordering::Relaxed) + size;
            PEAK.fetch_max(now, Ordering::Relaxed);
        }
        ptr
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        unsafe { System.dealloc(ptr, layout) };
        LIVE.fetch_sub((layout.size().next_multiple_of(16) + 8) as isize, Ordering::Relaxed);
    }
}

#[global_allocator]
static ALLOC: Counting = Counting;

/// What was in memory when the request of the moment began to read documents, or nothing.
static SETTLED: AtomicIsize = AtomicIsize::new(0);

/// Hears when a read has made its query of its body and gives back what it needed until then.
struct Settles;

impl tracing::Subscriber for Settles {
    fn enabled(&self, of: &tracing::Metadata<'_>) -> bool {
        of.target() == request_memory::SETTLED
    }
    fn event(&self, _: &tracing::Event<'_>) {
        let now = LIVE.load(Ordering::Relaxed);
        let _ = SETTLED.compare_exchange(0, now, Ordering::Relaxed, Ordering::Relaxed);
    }
    fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        tracing::span::Id::from_u64(1)
    }
    fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}
    fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}
    fn enter(&self, _: &tracing::span::Id) {}
    fn exit(&self, _: &tracing::span::Id) {}
}

/// Bytes of values in each body. A list of the shortest values is then a little longer than the power
/// of two at which its vector has doubled the last time, where it has the most room to spare.
const SIZE: usize = 16_500;

/// The numbers in a vector.
const DIM: usize = 384;

/// The most of the figure that a request may take here. The allocator of the member has pages and
/// classes of sizes that are not full, which this one does not count.
const MOST: f64 = 0.85;

/// A list of `item` in as many copies as [`SIZE`] has room for, and how many. Texts take little, so
/// there are more of them.
fn many(item: &str) -> (String, usize) {
    let n = (if item.len() > 1_000 { 8 * SIZE } else { SIZE }) / (item.len() + 1);
    (format!("[{}]", vec![item; n].join(",")), n)
}

/// Name, JSON, and how many of the thing are in it.
fn kinds() -> Vec<(&'static str, String, usize)> {
    let mut out = Vec::new();
    let mut add = |name, item: &str| {
        let (text, n) = many(item);
        out.push((name, text, n));
    };
    add("array of one", "[1]");
    add("empty array", "[]");
    add("array of two", "[1,2]");
    add("array of five", "[1,2,3,4,5]");
    add("nested 3", "[[[1]]]");
    add("nested 90", &format!("{}1{}", "[".repeat(90), "]".repeat(90)));
    add("document of one", r#"{"b":1}"#);
    add("empty name", r#"{"":1}"#);
    add("empty document", "{}");
    add("document of two", r#"{"b":1,"c":2}"#);
    add(
        "document of 12",
        r#"{"a":1,"b":1,"c":1,"d":1,"e":1,"f":1,"g":1,"h":1,"i":1,"j":1,"k":1,"l":1}"#,
    );
    add("nested documents", &format!("{}1{}", r#"{"a":"#.repeat(60), "}".repeat(60)));
    add("document in array", r#"{"a":[1]}"#);
    add("number", "1");
    add("double", "0.5");
    add("null", "null");
    add("empty text", r#""""#);
    add("short text", r#""a""#);
    add("text of 20", &format!("\"{}\"", "x".repeat(20)));
    add("text of 100", &format!("\"{}\"", "x".repeat(100)));
    add("long text", &format!("\"{}\"", "x".repeat(100_000)));
    add("document of a text", &format!(r#"{{"a":"{}"}}"#, "x".repeat(1_000)));
    add("numberLong", r#"{"$numberLong":"1"}"#);
    add("oid", r#"{"$oid":"64b7f0f0f0f0f0f0f0f0f0f0"}"#);
    add("date", r#"{"$date":1}"#);
    add("vector", &format!("[{}]", vec!["0.0123456"; DIM].join(",")));
    // One more than a list or a map has room for before it doubles.
    add("list of 65", &format!(r#"{{"a":[{}]}}"#, ["123456"; 65].join(",")));
    add("document of 8", r#"{"a":1,"b":1,"c":1,"d":1,"e":1,"f":1,"g":1,"h":1}"#);
    add("chunk without one", r#"{"chunk":0,"vector":[]}"#);
    add("item without one", r#"{"_id":1,"chunks":[]}"#);
    let mut fields = Vec::new();
    let mut size = 0;
    while size < SIZE {
        let field = format!("\"{:x}\":1", fields.len());
        size += field.len() + 1;
        fields.push(field);
    }
    let n = fields.len();
    out.push(("one wide document", format!("{{{}}}", fields.join(",")), n));
    // Paths of a hundred names, each of which leads through levels of its own.
    let path = |i| format!("a{i}{}", ".a".repeat(99));
    let paths: Vec<_> = (0..SIZE / 200).map(|i| format!(r#""{}":1"#, path(i))).collect();
    out.push(("deep paths", format!("{{{}}}", paths.join(",")), paths.len() * 100));
    // More names than the merge state has levels.
    let deeper = |i| format!(r#""a{i}{}":1"#, ".a".repeat(199));
    let paths: Vec<_> = (0..SIZE / 400).map(deeper).collect();
    out.push(("paths too deep", format!("{{{}}}", paths.join(",")), paths.len() * 200));
    let paths: Vec<_> = (0..SIZE / 200).map(|i| format!(r#""{}""#, path(i))).collect();
    out.push(("list of paths", format!("[{}]", paths.join(",")), paths.len() * 100));
    let paths: Vec<_> = (0..SIZE / 200).map(|i| format!(r#""${}""#, path(i))).collect();
    out.push(("list of values", format!("[{}]", paths.join(",")), paths.len() * 100));
    let chunk = |i| format!(r#"{{"chunk":{i},"vector":[{}]}}"#, vec!["0.0123456"; DIM].join(","));
    let chunks: Vec<_> = (0..20).map(chunk).collect();
    out.push(("chunks of a vector", format!("[{}]", chunks.join(",")), chunks.len()));
    out
}

/// Name, method, path, and the body made with a value: `None` where the value does not go there.
type At = (&'static str, &'static str, &'static str, fn(&str) -> Option<String>);

fn list(x: &str) -> bool {
    x.starts_with('[')
}
fn plain_documents(x: &str) -> bool {
    x.starts_with("[{\"") && !x.contains('$') && !x.contains("_id")
}
fn document(x: &str) -> bool {
    x.starts_with('{')
}

fn tool(name: &str, arguments: &str) -> String {
    format!(
        r#"{{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{{"name":"{name}","arguments":{{"database":"app","collection":"c",{arguments}}}}}}}"#
    )
}

fn doors() -> Vec<At> {
    vec![
        ("insert", "POST", "/docs", |x| Some(format!(r#"{{"a":{x}}}"#))),
        // No more documents than one bulk insert may have.
        ("bulk of many", "POST", "/bulk", |x| {
            plain_documents(x).then(|| match x.match_indices("},{").nth(999) {
                Some((end, _)) => format!("{}}}]", &x[..end]),
                None => x.to_string(),
            })
        }),
        ("bulk of one", "POST", "/bulk", |x| Some(format!(r#"[{{"a":{x}}}]"#))),
        ("replace", "PUT", "/docs/zz", |x| Some(format!(r#"{{"a":{x}}}"#))),
        ("find in indexed", "POST", "/find", |x| {
            list(x).then(|| format!(r#"{{"filter":{{"i":{{"$in":{x}}}}}}}"#))
        }),
        ("find eq indexed", "POST", "/find", |x| Some(format!(r#"{{"filter":{{"i":{x}}}}}"#))),
        ("count", "POST", "/count", |x| Some(format!(r#"{{"filter":{{"a":{x}}}}}"#))),
        ("delete", "POST", "/delete", |x| Some(format!(r#"{{"filter":{{"i":{x}}}}}"#))),
        ("match", "POST", "/aggregate", |x| {
            Some(format!(r#"{{"pipeline":[{{"$match":{{"a":{x}}}}}]}}"#))
        }),
        ("find or", "POST", "/find", |x| {
            plain_documents(x).then(|| format!(r#"{{"filter":{{"$or":{x}}}}}"#))
        }),
        ("find root", "POST", "/find", |x| document(x).then(|| format!(r#"{{"filter":{x}}}"#))),
        ("find projection", "POST", "/find", |x| {
            document(x).then(|| format!(r#"{{"projection":{x}}}"#))
        }),
        ("find sort", "POST", "/find", |x| document(x).then(|| format!(r#"{{"sort":{x}}}"#))),
        ("update set", "POST", "/update", |x| {
            Some(format!(r#"{{"filter":{{"_id":"zz"}},"update":{{"$set":{{"a":{x}}}}}}}"#))
        }),
        ("update push", "POST", "/update", |x| {
            list(x).then(|| {
                format!(
                    r#"{{"filter":{{"_id":"yy"}},"update":{{"$push":{{"q":{{"$each":{x}}}}}}}}}"#
                )
            })
        }),
        ("update wide", "POST", "/update", |x| {
            document(x).then(|| format!(r#"{{"filter":{{"_id":"ww"}},"update":{{"$set":{x}}}}}"#))
        }),
        ("upsert", "POST", "/find_and_modify", |x| {
            document(x)
                .then(|| format!(r#"{{"filter":{x},"update":{{"$set":{{"b":1}}}},"upsert":true}}"#))
        }),
        ("upsert pipeline", "POST", "/find_and_modify", |x| {
            document(x).then(|| {
                format!(r#"{{"filter":{x},"update":[{{"$set":{{"b":1}}}}],"upsert":true}}"#)
            })
        }),
        ("update inc", "POST", "/update", |x| {
            document(x).then(|| format!(r#"{{"filter":{{"_id":"ww"}},"update":{{"$inc":{x}}}}}"#))
        }),
        ("update unset", "POST", "/update", |x| {
            document(x).then(|| format!(r#"{{"filter":{{"_id":"ww"}},"update":{{"$unset":{x}}}}}"#))
        }),
        ("project stage", "POST", "/aggregate", |x| {
            document(x).then(|| format!(r#"{{"pipeline":[{{"$project":{x}}}]}}"#))
        }),
        ("set stage", "POST", "/aggregate", |x| {
            document(x).then(|| format!(r#"{{"pipeline":[{{"$set":{x}}}]}}"#))
        }),
        ("sort stage", "POST", "/aggregate", |x| {
            document(x).then(|| format!(r#"{{"pipeline":[{{"$sort":{x}}}]}}"#))
        }),
        ("unset stage", "POST", "/aggregate", |x| {
            x.starts_with("[\"a0.").then(|| format!(r#"{{"pipeline":[{{"$unset":{x}}}]}}"#))
        }),
        ("update pipeline", "POST", "/update", |x| {
            Some(format!(r#"{{"filter":{{"_id":"zz"}},"update":[{{"$set":{{"a":{x}}}}}]}}"#))
        }),
        ("project", "POST", "/aggregate", |x| {
            Some(format!(r#"{{"pipeline":[{{"$project":{{"b":{x}}}}}]}}"#))
        }),
        ("group", "POST", "/aggregate", |x| {
            Some(format!(r#"{{"pipeline":[{{"$group":{{"_id":{x}}}}}]}}"#))
        }),
        ("array filters", "POST", "/update", |x| {
            Some(format!(
                r#"{{"filter":{{"_id":"yy"}},"update":{{"$set":{{"l.$[e]":1}}}},"arrayFilters":[{{"e.a":{x}}}]}}"#
            ))
        }),
        ("webhook", "POST", "/webhooks", |x| {
            Some(format!(
                r#"{{"url":"http://127.0.0.1:9/x","operations":["insert"],"filter":{{"a":{x}}}}}"#
            ))
        }),
        ("partial index", "POST", "/indexes", |x| {
            Some(format!(
                r#"{{"name":"p","fields":[{{"path":"p"}}],"partialFilterExpression":{{"a":{x}}}}}"#
            ))
        }),
        ("vectors bulk", "POST", "//v1/db/app/coll/v/vectors/bulk", |x| {
            let chunks = x.starts_with(r#"[{"chunk""#);
            let chunks = chunks.then(|| format!(r#"[{{"_id":"zz","chunks":{x}}}]"#));
            chunks.or_else(|| x.starts_with(r#"[{"_id""#).then(|| x.to_string()))
        }),
        ("vectors of one", "PUT", "//v1/db/app/coll/v/docs/zz/vectors", |x| {
            let numbers = x.starts_with("[1,1") || x.starts_with("[0.5");
            let numbers = numbers.then(|| format!(r#"[{{"chunk":0,"vector":{x}}}]"#));
            numbers.or_else(|| x.starts_with(r#"[{"chunk""#).then(|| x.to_string()))
        }),
        ("vectors id", "POST", "//v1/db/app/coll/v/vectors/bulk", |x| {
            Some(format!(r#"[{{"_id":{x},"chunks":[]}}]"#))
        }),
        ("search", "POST", "//v1/db/app/coll/v/vector_search", |x| {
            Some(format!(r#"{{"vector":[{}],"filter":{{"a":{x}}}}}"#, ["0.1"; DIM].join(",")))
        }),
        ("mcp insert", "POST", "//mcp", |x| {
            Some(tool("insert", &format!(r#""document":{{"a":{x}}}"#)))
        }),
        ("mcp find", "POST", "//mcp", |x| Some(tool("find", &format!(r#""filter":{{"a":{x}}}"#)))),
        ("mcp update", "POST", "//mcp", |x| {
            Some(tool(
                "update",
                &format!(r#""filter":{{"_id":"zz"}},"update":[{{"$set":{{"a":{x}}}}}]"#),
            ))
        }),
        ("mcp aggregate", "POST", "//mcp", |x| {
            Some(tool("aggregate", &format!(r#""pipeline":[{{"$project":{{"b":{x}}}}}]"#)))
        }),
    ]
}

#[test]
fn a_body_takes_no_more_than_the_figure_worked_out_from_its_bytes() {
    // CI has each engine of a test build check what it records against a second store in memory,
    // which is no part of what a request takes.
    // SAFETY: this is the one test of the process, and no other thread is there yet to read the
    // environment.
    unsafe { std::env::set_var("KIMMY_TEST_CAPTURE_CHECK", "0") };
    tracing::subscriber::set_global_default(Settles).unwrap();
    let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
    let mut over = Vec::new();
    for (door, method, path, make) in doors() {
        let node = Node::start(&runtime);
        // What a request takes whatever is in its body, for its commit and its answer, is no part of
        // the figure: the smallest one at the door says it.
        let mut always = 0;
        let nothing = ["1", r#"{"b":1}"#, r#"[{"b":1}]"#, "[1]"].map(String::from);
        let nothing = nothing.into_iter().find(|x| make(x).is_some());
        // The second of two, which finds everything made that the first one had to make.
        let nothing = nothing.map_or(Vec::new(), |x| vec![("nothing", x, 1); 2]);
        for (kind, x, n) in nothing.into_iter().chain(kinds()) {
            let Some(body) = make(&x) else { continue };
            node.send("POST", "/delete", r#"{"filter":{},"multi":true}"#.into());
            for id in ["zz", "yy", "ww"] {
                node.send("POST", "/docs", format!(r#"{{"_id":"{id}","l":[{{"a":1}}]}}"#));
            }
            let bytes = body.len();
            let mut tally = Tally::default();
            tally.count(body.as_bytes());
            let figure = tally.takes(match door {
                "insert" | "bulk of many" | "bulk of one" => Door::Insert,
                "vectors bulk" | "vectors of one" | "vectors id" => Door::Vectors,
                "count" | "delete" => Door::Filter,
                door if door.starts_with("find ") => Door::Filter,
                _ => Door::Other,
            });

            let before = LIVE.load(Ordering::Relaxed);
            PEAK.store(before, Ordering::Relaxed);
            SETTLED.store(0, Ordering::Relaxed);
            let (status, answer) = node.send(method, path, body);
            let peak = (PEAK.load(Ordering::Relaxed) - before) as usize;
            if door == "partial index" {
                node.send("DELETE", "/indexes/p", String::new());
            }
            // Registering the next one would read its filter.
            if door == "webhook" && status == 200 {
                let made: serde_json::Value = serde_json::from_str(&answer).unwrap();
                let path = format!("/webhooks/{}", made["id"].as_str().unwrap());
                assert_eq!(node.send("DELETE", &path, String::new()).0, 200);
            }

            // Refused for what the body asks is measured as well, but not for how it is written.
            let told = &answer[..answer.len().min(300)];
            let refused = [
                "at most",
                "maximum",
                "too deep",
                "depth limit",
                "invalid `_id`",
                "duplicate `_id`",
                "no document with _id",
                "dimensions",
                "chunks share",
            ];
            let refused = refused.iter().any(|reason| told.contains(reason));
            assert!(status == 200 || refused, "{door}, {kind}: {status} {told}");
            if kind == "nothing" {
                println!("{door:16} takes {peak} with nothing in its body");
                always = peak;
                continue;
            }
            let peak = peak.saturating_sub(always);
            let part = peak as f64 / figure as f64;
            let kept = SETTLED.load(Ordering::Relaxed).max(before) - before;
            let kept_part = kept as f64 / tally.keeps() as f64;
            println!(
                "{door:16} {kind:18} {:7} bytes each, {:4} for a byte, {part:.2} of the figure, \
                 {peak} for {status} {figure} {tally:?} KEPT {kept} {kept_part:.2}",
                peak / n,
                peak / bytes
            );
            // An upsert is refused for them before its document is made.
            if door.starts_with("upsert") && kind == "paths too deep" {
                assert!(status == 400 && part < 0.1, "{door}: {status}, {part:.2} of the figure");
            }
            if part > MOST {
                over.push(format!("{door}, {kind}: {part:.2}"));
            }
            if kept_part > MOST {
                over.push(format!("{door}, {kind}: {kept_part:.2} of what a read keeps"));
            }
        }
    }
    dense(&runtime, &mut over);
    assert!(over.is_empty(), "over {MOST} of the figure: {over:#?}");
}

/// What each `[1]` of a body of 400 KB takes, which is a body in one form at a time and not in all
/// of them (ADR-331): only one so long has its operands packed. The figures are what was
/// measured, and a tenth more.
fn dense(runtime: &tokio::runtime::Runtime, over: &mut Vec<String>) {
    const MANY: usize = 100_000;
    let list = format!("[{}]", vec!["[1]"; MANY].join(","));
    let node = Node::start(runtime);
    for (door, path, before, after, most) in [
        ("find", "/find", r#"{"filter":{"a":{"$in":"#, "}}}", 545),
        ("insert", "/docs", r#"{"a":"#, "}", 615),
        ("update", "/update", r#"{"filter":{"_id":"zz"},"update":{"$set":{"a":"#, "}}}", 790),
        // Over the field that the one before it wrote.
        ("second", "/update", r#"{"filter":{"_id":"zz"},"update":{"$set":{"a":"#, "}}}", 940),
    ] {
        if door == "update" {
            node.send("POST", "/docs", r#"{"_id":"zz"}"#.into());
        }
        let body = format!("{before}{list}{after}");
        let live = LIVE.load(Ordering::Relaxed);
        PEAK.store(live, Ordering::Relaxed);
        let (status, answer) = node.send("POST", path, body);
        assert!(status == 200, "{door}: {status} {answer}");
        let each = (PEAK.load(Ordering::Relaxed) - live) as usize / MANY;
        println!("{door:16} {each} bytes for each [1] of a long list");
        if each > most {
            over.push(format!("{door}: {each} bytes for each [1] of a long list, and not {most}"));
        }
    }
}

struct Node<'a> {
    app: axum::Router,
    runtime: &'a tokio::runtime::Runtime,
    _dir: tempfile::TempDir,
}

impl<'a> Node<'a> {
    fn start(runtime: &'a tokio::runtime::Runtime) -> Self {
        let dir = tempfile::tempdir().unwrap();
        // A small page cache, since it is the node's and is counted with everything else.
        let engine =
            Engine::open_with_cache(&dir.path().join("kimmy.redb"), Some(1024 * 1024)).unwrap();
        let tokens =
            kimmy_auth::TokenIssuer::new("an-adequately-long-test-secret-for-hs256", 3600).unwrap();
        let hosts = vec!["127.0.0.1".into()];
        let egress = kimmy_api::egress::EgressPolicy::new(kimmy_api::egress::WEBHOOKS, hosts);
        let rates = kimmy_api::RateLimits::disabled();
        let state =
            kimmy_api::state_with_egress(engine.into(), tokens, true, rates, egress).unwrap();
        let limits = kimmy_api::RequestLimits::default();
        let mcp = kimmy_mcp::mcp_router(state.clone(), Vec::new(), limits);
        let node = Self {
            app: kimmy_api::router_with_limits(state, Some(mcp), limits),
            runtime,
            _dir: dir,
        };
        node.send("POST", "//v1/db/app/collections", r#"{"name":"c"}"#.into());
        node.send("POST", "/indexes", r#"{"name":"i","fields":[{"path":"i"}]}"#.into());
        node.send("POST", "//v1/db/app/collections", r#"{"name":"v"}"#.into());
        node.send("POST", "//v1/db/app/coll/v/docs", r#"{"_id":"yy"}"#.into());
        node.send("POST", "//v1/db/app/coll/v/docs", r#"{"_id":"zz"}"#.into());
        let vectors = format!(r#"{{"fields":["t"],"provider":{{"kind":"byo"}},"dim":{DIM}}}"#);
        assert_eq!(node.send("POST", "//v1/db/app/coll/v/vector", vectors).0, 200);
        let vector = format!(r#"[{{"chunk":0,"vector":[{}]}}]"#, ["1"; DIM].join(","));
        let stored = node.send("PUT", "//v1/db/app/coll/v/docs/yy/vectors", vector);
        assert_eq!(stored.0, 200, "{}", stored.1);
        node
    }

    /// `path` under the collection, or from the root where it begins with two slashes.
    fn send(&self, method: &str, path: &str, body: String) -> (u16, String) {
        let path = match path.strip_prefix('/') {
            Some(root) if root.starts_with('/') => root.to_string(),
            _ => format!("/v1/db/app/coll/c{path}"),
        };
        let request = Request::builder()
            .method(method)
            .uri(path)
            .header("content-type", "application/json")
            .header("host", "localhost")
            .header("accept", "application/json, text/event-stream")
            .body(Body::from(body))
            .unwrap();
        self.runtime.block_on(async {
            let response = self.app.clone().oneshot(request).await.unwrap();
            let status = response.status().as_u16();
            let bytes = axum::body::to_bytes(response.into_body(), usize::MAX).await.unwrap();
            (status, String::from_utf8_lossy(&bytes).into_owned())
        })
    }
}
