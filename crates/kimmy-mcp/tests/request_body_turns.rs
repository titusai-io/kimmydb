//! Whose body waits for the memory that others hold, and who does not, over REST and MCP
//! (ADR-319). What a body takes is measured in `request_body_memory.rs`.

use std::sync::Arc;
use std::time::Duration;

use axum::Router;
use axum::body::Body;
use axum::http::{Request, StatusCode, header};
use kimmy_api::request_memory::{Door, UNKNOWN_BODY_BYTES};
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

    /// The time stands still from here on, and passes at once where all wait. Not from before the
    /// start, which takes seconds on a busy machine: the time that a call over MCP has is counted on
    /// the clock on the wall, so it would be longer by them.
    async fn start_and_pause() -> Self {
        let node = Self::start().await;
        tokio::time::pause();
        node
    }

    async fn send(&self, path: &str, body: String, logged_in: bool) -> Answer {
        self.send_body(path, Body::from(body), logged_in).await
    }

    async fn send_body(&self, path: &str, body: Body, logged_in: bool) -> Answer {
        let mut request = Request::post(path)
            .header(header::HOST, "localhost")
            .header(header::CONTENT_TYPE, "application/json")
            .header(header::ACCEPT, "application/json, text/event-stream");
        if logged_in {
            request = request.header(header::AUTHORIZATION, format!("Bearer {}", self.token));
        }
        let request = request.body(body).unwrap();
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

/// Who has not logged in takes nothing from the account, and a login is short.
#[tokio::test]
async fn a_login_is_read_in_any_pieces_and_is_short() {
    let node = Node::start().await;
    let in_pieces = |text: &str| Body::new(OneByOne(text.as_bytes().to_vec().into()));
    let login = r#"{"user":"root","password":"a-long-password"}"#;
    let answer = node.send_body("/v1/auth/login", in_pieces(login), false).await;
    assert_eq!(answer.status, StatusCode::OK, "{}", answer.body);

    let long = format!("{}{login}", " ".repeat(UNKNOWN_BODY_BYTES));
    for body in [in_pieces(&long), Body::from(long.clone())] {
        let answer = node.send_body("/v1/auth/login", body, false).await;
        assert_eq!(answer.status, StatusCode::PAYLOAD_TOO_LARGE, "{}", answer.body);
        assert!(answer.body.contains("payload_too_large"), "{}", answer.body);
    }
}

/// The time is paused, so a wait takes none; a request that had to wait is refused after nine tenths
/// of the 30 seconds it has, and one that did not is answered.
#[tokio::test]
async fn a_heavy_body_waits_and_is_refused_for_now_and_the_others_are_answered() {
    let node = Node::start_and_pause().await;
    let all = node.state.request_memory().take(Door::Insert, ACCOUNT, None).await.unwrap();

    for (path, body) in heavy_requests() {
        let started = tokio::time::Instant::now();
        let refused = node.send(path, body, true).await;
        assert_eq!(refused.status, StatusCode::SERVICE_UNAVAILABLE, "{path}: {}", refused.body);
        assert!(refused.retry_after, "{path} says when to come again");
        let said: Value = serde_json::from_str(&refused.body).unwrap();
        assert_eq!((&said["error"], &said["retry"]), (&"timeout".into(), &"wait".into()));
        assert!(said["message"].as_str().unwrap().contains("bodies of other requests"), "{said}");
        let waited = started.elapsed().as_secs_f64();
        assert!((26.0..28.0).contains(&waited), "{path}: {waited} s");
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
        assert!(node.held() > 0, "{path} is worked on");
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

/// A read needs less of its body once it goes through the documents, and gives the rest back then.
/// These have read them and wait for the writer, to store what they made of them.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_read_gives_back_what_it_needs_no_more_over_rest_and_over_mcp() {
    let node = Arc::new(Node::start().await);
    assert_eq!(node.send(DOCS, r#"{"_id":1}"#.into(), true).await.status, StatusCode::OK);
    let list = vec!["[1]"; 200].join(",");
    let pipeline = format!(
        r#"[{{"$match":{{"$or":[{{"_id":1}},{{"a":[{list}]}}]}}}},{{"$merge":{{"into":"d"}}}}]"#
    );
    for (path, body) in [
        ("/v1/db/app/coll/c/aggregate", format!(r#"{{"pipeline":{pipeline}}}"#)),
        ("/mcp", call("aggregate", &format!(r#""pipeline":{pipeline}"#))),
    ] {
        let hold = node.state.engine.hold_writer(kimmy_storage::WriterHolder::Bulk);
        let request = tokio::spawn({
            let node = Arc::clone(&node);
            async move { node.send(path, body, true).await }
        });
        // It takes some 700 KB for its body and keeps some 250.
        until(|| (1..400 * 1024).contains(&node.held()), "it gives a part back").await;
        assert!(!request.is_finished(), "{path}");
        drop(hold);
        let answer = request.await.unwrap();
        assert_eq!(answer.status, StatusCode::OK, "{path}: {}", answer.body);
        assert!(!answer.body.contains(r#""isError":true"#), "{path}: {}", answer.body);
        assert_eq!(node.held(), 0, "{path}");
    }
}

/// A body that comes one byte at a time, and does not say how long it is.
struct OneByOne(axum::body::Bytes);

impl http_body::Body for OneByOne {
    type Data = axum::body::Bytes;
    type Error = std::io::Error;

    fn poll_frame(
        mut self: std::pin::Pin<&mut Self>,
        _: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Result<http_body::Frame<Self::Data>, Self::Error>>> {
        let more = !self.0.is_empty();
        std::task::Poll::Ready(more.then(|| Ok(http_body::Frame::data(self.0.split_to(1)))))
    }
}

/// A body that says how long it is, and does not come.
struct Never(usize);

impl http_body::Body for Never {
    type Data = axum::body::Bytes;
    type Error = std::io::Error;

    fn poll_frame(
        self: std::pin::Pin<&mut Self>,
        _: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Result<http_body::Frame<Self::Data>, Self::Error>>> {
        std::task::Poll::Pending
    }

    fn size_hint(&self) -> http_body::SizeHint {
        http_body::SizeHint::with_exact(self.0 as u64)
    }
}

#[tokio::test]
async fn a_slow_body_over_rest_has_its_room_for_the_time_of_its_request() {
    a_body_that_never_ends_gives_its_room_back_when_its_time_is_over(DOCS).await;
}

#[tokio::test]
async fn a_slow_body_over_mcp_has_its_room_for_the_time_of_its_request() {
    a_body_that_never_ends_gives_its_room_back_when_its_time_is_over("/mcp").await;
}

/// Those who send slowly have the room that bodies arrive in until their time is over and no longer.
/// The next one waits for it and is answered.
async fn a_body_that_never_ends_gives_its_room_back_when_its_time_is_over(of_slow: &'static str) {
    let node = Arc::new(Node::start_and_pause().await);
    let slow = tokio::spawn({
        let node = Arc::clone(&node);
        async move { node.send_body(of_slow, Body::new(Never(ACCOUNT / 2)), true).await }
    });
    tokio::time::sleep(Duration::from_secs(5)).await;
    assert!(!slow.is_finished(), "{of_slow}: {}", slow.await.unwrap().body);
    let started = tokio::time::Instant::now();
    let [_, (path, body), ..] = heavy_requests();
    let answer = node.send(path, body, true).await;
    assert_eq!(answer.status, StatusCode::OK, "{}", answer.body);
    let waited = started.elapsed().as_secs_f64();
    assert!((24.0..26.0).contains(&waited), "{of_slow}: {waited} s");
    assert_eq!(slow.await.unwrap().status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(node.state.request_memory().refusals(), 0);
}

async fn until(holds: impl Fn() -> bool, what: &str) {
    let end = std::time::Instant::now() + Duration::from_secs(20);
    while !holds() {
        assert!(std::time::Instant::now() < end, "never: {what}");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}
