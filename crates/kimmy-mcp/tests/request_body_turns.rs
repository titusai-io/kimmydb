//! Whose body waits for the memory that others hold, and who does not, over REST and MCP
//! (ADR-319). What a body takes is measured in `request_body_memory.rs`.

use std::sync::Arc;
use std::time::Duration;

use axum::Router;
use axum::body::Body;
use axum::http::{Request, StatusCode, header};
use kimmy_auth::{Grant, Principal, TokenIssuer, UserStore};
use kimmy_storage::Engine;
use serde_json::Value;
use tower::ServiceExt;

/// The account of the node under test, which one of its heavy bodies fills.
const ACCOUNT: usize = 1024 * 1024;

struct Node {
    state: kimmy_api::SharedState,
    app: Router,
    token: String,
    _dir: tempfile::TempDir,
}

struct Answer {
    status: StatusCode,
    retry_after: bool,
    body: String,
}

impl Node {
    async fn start() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let engine = Arc::new(Engine::open(&dir.path().join("kimmy.redb")).unwrap());
        let tokens = TokenIssuer::new("an-adequately-long-test-secret-for-hs256", 3600).unwrap();
        let users = UserStore::open(&engine).unwrap();
        users.create(&engine, "root", "a-long-password", vec![Grant::superuser()]).unwrap();
        let token = tokens.issue(&Principal::new("root", vec![Grant::superuser()])).unwrap();
        let state =
            kimmy_api::state(engine, tokens, false, kimmy_api::RateLimits::disabled()).unwrap();
        state.set_request_memory(ACCOUNT);
        let limits = kimmy_api::RequestLimits::default();
        let mcp = kimmy_mcp::mcp_router(state.clone(), Vec::new(), limits);
        let app = kimmy_api::router_with_limits(state.clone(), Some(mcp), limits);
        let node = Self { state, app, token, _dir: dir };
        let made = node.send("/v1/db/app/collections", r#"{"name":"c"}"#.into(), true).await;
        assert!(made.status.is_success(), "{}", made.body);
        node
    }

    async fn send(&self, path: &str, body: String, logged_in: bool) -> Answer {
        let mut request = Request::post(path)
            .header(header::HOST, "localhost")
            .header(header::CONTENT_TYPE, "application/json")
            .header(header::ACCEPT, "application/json, text/event-stream");
        if logged_in {
            request = request.header(header::AUTHORIZATION, format!("Bearer {}", self.token));
        }
        let request = request.body(Body::from(body)).unwrap();
        let response = self.app.clone().oneshot(request).await.unwrap();
        let status = response.status();
        let retry_after = response.headers().contains_key(header::RETRY_AFTER);
        let bytes = axum::body::to_bytes(response.into_body(), usize::MAX).await.unwrap();
        Answer { status, retry_after, body: String::from_utf8(bytes.to_vec()).unwrap() }
    }

    fn held(&self) -> usize {
        self.state.request_memory().held()
    }
}

/// A list that takes far more than [`ACCOUNT`] and is quick to read.
fn heavy() -> String {
    format!("[{}]", vec!["[1]"; 5_000].join(","))
}

fn call(tool: &str, arguments: &str) -> String {
    format!(
        r#"{{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{{"name":"{tool}","arguments":{{"database":"app","collection":"c",{arguments}}}}}}}"#
    )
}

const DOCS: &str = "/v1/db/app/coll/c/docs";
const FIND: &str = "/v1/db/app/coll/c/find";

/// Each way in with a body that takes more than there is.
fn heavy_requests() -> [(&'static str, String); 4] {
    let list = heavy();
    [
        (DOCS, format!(r#"{{"a":{list}}}"#)),
        (FIND, format!(r#"{{"filter":{{"a":{list}}}}}"#)),
        ("/mcp", call("insert", &format!(r#""document":{{"a":{list}}}"#))),
        ("/mcp", call("find", &format!(r#""filter":{{"a":{list}}}"#))),
    ]
}

/// The time is paused, so a wait takes none; a request that had to wait is refused at the end of
/// its five seconds, and one that did not is answered.
#[tokio::test(start_paused = true)]
async fn a_heavy_body_waits_and_is_refused_for_now_and_the_others_are_answered() {
    let node = Node::start().await;
    let all = node.state.request_memory().take(ACCOUNT, None).await.unwrap();

    for (path, body) in heavy_requests() {
        let started = tokio::time::Instant::now();
        let refused = node.send(path, body, true).await;
        assert_eq!(refused.status, StatusCode::SERVICE_UNAVAILABLE, "{path}: {}", refused.body);
        assert!(refused.retry_after, "{path} says when to come again");
        let said: Value = serde_json::from_str(&refused.body).unwrap();
        assert_eq!((&said["error"], &said["retry"]), (&"timeout".into(), &"wait".into()));
        assert!(said["message"].as_str().unwrap().contains("bodies of other requests"), "{said}");
        let waited = started.elapsed();
        assert!(waited >= Duration::from_secs(5) && waited < Duration::from_secs(6), "{waited:?}");
    }
    assert_eq!(node.state.request_memory().refusals(), 4);

    // A light request passes those that wait.
    let started = tokio::time::Instant::now();
    let light = [
        (DOCS, r#"{"_id":1,"b":[1,2,{"c":"text"}]}"#.to_string()),
        (FIND, r#"{"filter":{"_id":1}}"#.to_string()),
        ("/mcp", call("find", r#""filter":{"_id":1}"#)),
    ];
    for (path, body) in light {
        let answer = node.send(path, body, true).await;
        assert_eq!(answer.status, StatusCode::OK, "{path}: {}", answer.body);
    }
    // One who has not logged in takes nothing and waits for nothing, whatever it sends.
    for (path, body) in heavy_requests() {
        assert_eq!(node.send(path, body, false).await.status, StatusCode::UNAUTHORIZED, "{path}");
    }
    let login = format!(r#"{{"user":{},"password":"x"}}"#, heavy());
    let login = node.send("/v1/auth/login", login, false).await;
    assert_eq!(login.status, StatusCode::UNPROCESSABLE_ENTITY, "{}", login.body);
    assert!(started.elapsed() < Duration::from_secs(1), "somebody waited");

    drop(all);
    assert_eq!(node.held(), 0);
}

/// Alone, a request is answered though its body takes more than the whole account, and whatever the
/// answer is, nothing is held after it.
#[tokio::test]
async fn a_body_over_the_whole_account_is_answered_and_leaves_nothing_held() {
    let node = Node::start().await;
    for (path, body) in heavy_requests() {
        let answer = node.send(path, body, true).await;
        assert_eq!(answer.status, StatusCode::OK, "{path}: {}", answer.body);
        assert!(!answer.body.contains(r#""isError":true"#), "{path}: {}", answer.body);
        assert_eq!(node.held(), 0, "{path}");
    }
    let list = heavy();
    for (path, body) in [
        (FIND, format!(r#"{{"filter":{{"$nosuch":{list}}}}}"#)),
        (FIND, format!(r#"{{"nosuch":{list}}}"#)),
        (DOCS, format!(r#"{{"a":{list}"#)),
        ("/mcp", format!(r#"{{"a":{list}"#)),
    ] {
        let refused = node.send(path, body, true).await;
        assert!(refused.status.is_client_error(), "{path}: {}", refused.body);
        assert_eq!(node.held(), 0, "{path}: {}", refused.body);
    }
    assert_eq!(node.state.request_memory().refusals(), 0);
}

/// While it is worked on, a request has what its body takes: here it waits for the writer of the
/// store. A call of a tool goes on when its client has left, and has it until then.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_request_holds_its_share_until_its_work_is_done() {
    let node = Arc::new(Node::start().await);
    let [(rest, document), _, (mcp, tool), _] = heavy_requests();
    for (path, body, client_leaves) in
        [(rest, document, false), (mcp, tool.clone(), false), (mcp, tool, true)]
    {
        let hold = node.state.engine.hold_writer(kimmy_storage::WriterHolder::Bulk);
        let request = tokio::spawn({
            let node = Arc::clone(&node);
            async move { node.send(path, body, true).await.status }
        });
        until(|| node.held() > 0, "the body is taken in").await;
        tokio::time::sleep(Duration::from_millis(100)).await;
        if client_leaves {
            request.abort();
            assert!(request.await.unwrap_err().is_cancelled());
        } else {
            assert!(!request.is_finished());
            drop(hold);
            assert_eq!(request.await.unwrap(), StatusCode::OK, "{path}");
            assert_eq!(node.held(), 0, "{path} is answered");
            continue;
        }
        assert!(node.held() > 0, "the call goes on");
        drop(hold);
        until(|| node.held() == 0, "the call is done").await;
    }
}

async fn until(holds: impl Fn() -> bool, what: &str) {
    let end = std::time::Instant::now() + Duration::from_secs(20);
    while !holds() {
        assert!(std::time::Instant::now() < end, "never: {what}");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}
