//! What the body of a request takes in memory at its peak, measured with a counting allocator for
//! each kind of value at the doors that make the most of it, against the figure that is taken from
//! the node's account before it is parsed (`kimmy_api::request_memory`, ADR-319).
//!
//! One test function, so that nothing else allocates while a request is measured.

use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicIsize, Ordering};

use axum::body::Body;
use axum::http::Request;
use kimmy_api::request_memory::{Door, Tally};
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

/// Bytes of values in each body. A list of numbers is then a little longer than the power of two at
/// which its vector has doubled the last time, where it has the most room to spare.
const SIZE: usize = 70_000;

/// The most of the figure that a request may take here. The allocator of the member has pages and
/// classes of sizes that are not full, which this one does not count.
const MOST: f64 = 0.85;

/// A list of `item` in as many copies as [`SIZE`] has room for, and how many.
fn many(item: &str) -> (String, usize) {
    let n = SIZE / (item.len() + 1);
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
    add("long text", &format!("\"{}\"", "x".repeat(60_000)));
    add("numberLong", r#"{"$numberLong":"1"}"#);
    add("oid", r#"{"$oid":"64b7f0f0f0f0f0f0f0f0f0f0"}"#);
    add("date", r#"{"$date":1}"#);
    let mut fields = Vec::new();
    let mut size = 0;
    while size < SIZE {
        let field = format!("\"{:x}\":1", fields.len());
        size += field.len() + 1;
        fields.push(field);
    }
    let n = fields.len();
    out.push(("one wide document", format!("{{{}}}", fields.join(",")), n));
    out
}

/// Name, method, path, and the body made with a value: `None` where the value does not go there.
type At = (&'static str, &'static str, &'static str, fn(&str) -> Option<String>);

fn list(x: &str) -> bool {
    x.starts_with('[')
}
fn plain_documents(x: &str) -> bool {
    x.starts_with("[{\"") && !x.contains('$')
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
        ("bulk of many", "POST", "/bulk", |x| plain_documents(x).then(|| x.to_string())),
        ("replace", "PUT", "/docs/zz", |x| Some(format!(r#"{{"a":{x}}}"#))),
        ("find in indexed", "POST", "/find", |x| {
            list(x).then(|| format!(r#"{{"filter":{{"i":{{"$in":{x}}}}}}}"#))
        }),
        ("find eq indexed", "POST", "/find", |x| Some(format!(r#"{{"filter":{{"i":{x}}}}}"#))),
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
        ("mcp insert", "POST", "//mcp", |x| {
            Some(tool("insert", &format!(r#""document":{{"a":{x}}}"#)))
        }),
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
    let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
    let mut over = Vec::new();
    for (door, method, path, make) in doors() {
        let node = Node::start(&runtime);
        for (kind, x, n) in kinds() {
            let Some(body) = make(&x) else { continue };
            node.send("POST", "/delete", r#"{"filter":{},"multi":true}"#.into());
            for id in ["zz", "yy", "ww"] {
                node.send("POST", "/docs", format!(r#"{{"_id":"{id}","l":[{{"a":1}}]}}"#));
            }
            let bytes = body.len();
            let mut tally = Tally::default();
            tally.count(body.as_bytes());
            let inserts = matches!(door, "insert" | "bulk of many");
            let figure = tally.takes(if inserts { Door::Insert } else { Door::Other });

            let before = LIVE.load(Ordering::Relaxed);
            PEAK.store(before, Ordering::Relaxed);
            let (status, answer) = node.send(method, path, body);
            let peak = (PEAK.load(Ordering::Relaxed) - before) as usize;

            // Refused for what the body asks is measured as well, but not for how it is written.
            let told = &answer[..answer.len().min(300)];
            let too_many = ["at most", "maximum"].iter().any(|limit| told.contains(limit));
            assert!(status == 200 || too_many, "{door}, {kind}: {told}");
            let part = peak as f64 / figure as f64;
            println!(
                "{door:16} {kind:18} {:7} bytes each, {:4} for a byte, {part:.2} of the figure",
                peak / n,
                peak / bytes
            );
            if part > MOST {
                over.push(format!("{door}, {kind}: {part:.2}"));
            }
            if door == "partial index" {
                node.send("DELETE", "/indexes/p", String::new());
            }
        }
    }
    assert!(over.is_empty(), "over {MOST} of the figure: {over:#?}");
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
