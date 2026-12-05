//! Unit WH, pair 1a (WH plan, draft 7m, 6.1 to 6.4 and 7.4): N2. A webhook is a change stream whose client is the
//! receiver. Every delivery carries the token it continues FROM and the token it leads TO, in the signed body; a
//! receiver that keeps a token (`receiverToken: true`) applies a delivery only if `from` is the token it holds, stores
//! `to`, and answers with the token it now holds (`X-Kimmy-Token`); otherwise it applies nothing and answers `412` naming
//! the token it holds, or `none`.
//!
//! The receiver here is that receiver, on a real socket, with each request's answer scripted. Claims are written as what
//! should hold; a failure at a "premise:" line says nothing about the product.

use std::collections::{BTreeSet, VecDeque};
use std::sync::Arc;

use bson::doc;
use kimmy_api::dispatch;
use kimmy_api::egress::{EgressPolicy, WEBHOOKS};
use kimmy_auth::TokenIssuer;
use kimmy_core::{Hlc, NodeId};
use kimmy_storage::{Engine, WalkScope};
use parking_lot::Mutex;
use serde_json::Value;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

const SECRET: &str = "an-adequately-long-test-secret-for-hs256";
const HOOK_SECRET: &str = "test-webhook-secret";

/// How the receiver answers one request.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Answer {
    /// N2's rule: apply where `from` is the token held, store `to`, echo it; else `412` naming what it holds.
    Keep,
    /// As `Keep`, then close the connection with no answer at all (the answer lost on the way back).
    LostOnTheWay,
    /// `200` with no `X-Kimmy-Token`, applying nothing (a receiver that ignores the rule).
    NoEcho,
    /// `412` with no `X-Kimmy-Token` (a proxy's own), applying nothing.
    Bare412,
    /// As `Keep`, but judged only once a LATER request has been judged, and never answered: a request that timed out at
    /// the sender and is applied after its successor (WH-19).
    HoldUntilNext,
    /// No answer at all, the request not judged: the receiver is down (WH-35 (b)).
    Silent,
}

/// One request as the receiver saw it, and what it answered.
#[derive(Clone, Debug)]
struct Seen {
    body: Value,
    signature_ok: bool,
    status: u16,
    /// The `X-Kimmy-Token` it answered with, if any.
    token: Option<String>,
}

/// A receiver that keeps one token, as N2 says a keeping receiver does.
#[derive(Default)]
struct Keeper {
    held: Mutex<Option<String>>,
    /// The events it applied, in order (each event's JSON).
    applied: Mutex<Vec<Value>>,
    seen: Mutex<Vec<Seen>>,
    script: Mutex<VecDeque<Answer>>,
    /// How many requests `Keep` has judged, and a wake for a held one.
    judged: Mutex<usize>,
    judged_wake: tokio::sync::Notify,
    /// A receiver with NO token (a tokenless subscription's): it answers every signed request `200`, applying its events,
    /// and judges no `from` (WH-41).
    accepts_all: Mutex<bool>,
}

impl Keeper {
    fn held(&self) -> Option<String> {
        self.held.lock().clone()
    }
    fn applied_ids(&self) -> Vec<String> {
        self.applied.lock().iter().map(|e| e["documentKey"]["_id"].to_string()).collect()
    }
    fn seen(&self) -> Vec<Seen> {
        self.seen.lock().clone()
    }
    /// The receiver forgets everything: it holds no token (a lost or wiped store).
    fn forget(&self) {
        *self.held.lock() = None;
    }
    /// The receiver is restored to `token`, holding the events applied up to it.
    fn restore(&self, token: Option<String>, applied: usize) {
        *self.held.lock() = token;
        self.applied.lock().truncate(applied);
    }

    /// What `Keep` does with `body`: (status, the token it answers with, applied?).
    fn judge(&self, body: &Value) -> (u16, String, bool) {
        let verdict = self.judge_inner(body);
        *self.judged.lock() += 1;
        self.judged_wake.notify_waiters();
        verdict
    }

    fn judge_inner(&self, body: &Value) -> (u16, String, bool) {
        let mut held = self.held.lock();
        let holding = held.clone().unwrap_or_default();
        match (body.get("from").and_then(Value::as_str), body.get("to").and_then(Value::as_str)) {
            (Some(from), Some(to)) if from == holding => {
                if let Some(events) = body.get("events").and_then(Value::as_array) {
                    self.applied.lock().extend(events.iter().cloned());
                }
                *held = Some(to.to_string());
                (200, to.to_string(), true)
            }
            _ => (412, held.clone().unwrap_or_else(|| "none".to_string()), false),
        }
    }
}

/// Serve `keeper` on a real socket.
async fn serve(keeper: Arc<Keeper>) -> std::net::SocketAddr {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        while let Ok((mut stream, _)) = listener.accept().await {
            let keeper = Arc::clone(&keeper);
            tokio::spawn(async move {
                let mut raw = Vec::new();
                let mut buf = [0u8; 8192];
                let (head, body) = loop {
                    let n = match stream.read(&mut buf).await {
                        Ok(0) | Err(_) => return,
                        Ok(n) => n,
                    };
                    raw.extend_from_slice(&buf[..n]);
                    let text = String::from_utf8_lossy(&raw).into_owned();
                    if let Some((head, body)) = text.split_once("\r\n\r\n") {
                        let len: usize = head
                            .lines()
                            .find_map(|l| {
                                l.to_lowercase()
                                    .strip_prefix("content-length:")
                                    .map(|v| v.trim().to_string())
                            })
                            .and_then(|v| v.parse().ok())
                            .unwrap_or(0);
                        if body.len() >= len {
                            break (head.to_string(), body.to_string());
                        }
                    }
                };
                let header = |name: &str| {
                    head.lines()
                        .find_map(|l| {
                            let (k, v) = l.split_once(':')?;
                            k.trim().eq_ignore_ascii_case(name).then(|| v.trim().to_string())
                        })
                        .unwrap_or_default()
                };
                // The receiver takes `from` from the VERIFIED body alone (WH-19's receiver, draft 4 S5).
                let timestamp: u64 = header("x-kimmy-timestamp").parse().unwrap_or(0);
                let signature_ok =
                    dispatch::sign(HOOK_SECRET, timestamp, &body) == header("x-kimmy-signature");
                let parsed: Value = serde_json::from_str(&body).unwrap_or(Value::Null);
                let answer = keeper.script.lock().pop_front().unwrap_or(Answer::Keep);
                if answer == Answer::Silent {
                    keeper.seen.lock().push(Seen {
                        body: parsed,
                        signature_ok,
                        status: 0,
                        token: None,
                    });
                    return; // the connection closes with no answer, the request not judged
                }
                if *keeper.accepts_all.lock() && signature_ok {
                    if let Some(events) = parsed.get("events").and_then(Value::as_array) {
                        keeper.applied.lock().extend(events.iter().cloned());
                    }
                    keeper.seen.lock().push(Seen {
                        body: parsed,
                        signature_ok,
                        status: 200,
                        token: None,
                    });
                    let _ = stream
                        .write_all(
                            b"HTTP/1.1 200 X\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                        )
                        .await;
                    return;
                }
                if answer == Answer::HoldUntilNext {
                    let arrived = *keeper.judged.lock();
                    loop {
                        let woken = keeper.judged_wake.notified();
                        if *keeper.judged.lock() > arrived {
                            break;
                        }
                        woken.await;
                    }
                }
                let (status, token) = match answer {
                    Answer::Keep | Answer::LostOnTheWay | Answer::HoldUntilNext if signature_ok => {
                        let (status, token, _) = keeper.judge(&parsed);
                        (status, Some(token))
                    }
                    Answer::Keep | Answer::LostOnTheWay | Answer::HoldUntilNext => (401, None),
                    Answer::NoEcho => (200, None),
                    Answer::Bare412 => (412, None),
                    Answer::Silent => (0, None), // answered above, with no answer
                };
                keeper.seen.lock().push(Seen {
                    body: parsed,
                    signature_ok,
                    status,
                    token: token.clone(),
                });
                if matches!(answer, Answer::LostOnTheWay | Answer::HoldUntilNext) {
                    return; // the connection closes with no answer
                }
                let echo = token.map(|t| format!("X-Kimmy-Token: {t}\r\n")).unwrap_or_default();
                let response = format!(
                    "HTTP/1.1 {status} X\r\n{echo}Content-Length: 0\r\nConnection: close\r\n\r\n"
                );
                let _ = stream.write_all(response.as_bytes()).await;
            });
        }
    });
    addr
}

fn state_for(dir: &tempfile::TempDir) -> kimmy_api::SharedState {
    let engine = Arc::new(Engine::open(&dir.path().join("kimmy.redb")).unwrap());
    let tokens = TokenIssuer::new(SECRET, 3600).unwrap();
    kimmy_api::state_with_egress(
        engine,
        tokens,
        false,
        kimmy_api::RateLimits::disabled(),
        EgressPolicy::new(WEBHOOKS, vec!["127.0.0.1".into()]),
    )
    .unwrap()
}

/// Register a KEEPING subscription (`receiverToken: true`) under `id`, for the document operations.
fn register_keeping(state: &kimmy_api::SharedState, id: &str, url: &str) {
    register_keeping_for(state, id, url, &[]);
}

/// Register a KEEPING subscription under `id`, for `operations` (empty: the document operations).
fn register_keeping_for(state: &kimmy_api::SharedState, id: &str, url: &str, operations: &[&str]) {
    let meta = state
        .engine
        .create_system_collection("__kimmy", "__webhooks")
        .unwrap_or_else(|_| state.engine.get_collection("__kimmy", "__webhooks").unwrap());
    state
        .engine
        .insert(
            &meta,
            doc! {
                "_id": id,
                "database": "shop",
                "collection": "orders",
                "url": url.to_string(),
                "operations": operations.iter().map(|o| o.to_string()).collect::<Vec<_>>(),
                "secret": HOOK_SECRET,
                "receiverToken": true,
                "createdBy": "root",
                "createdMs": 1i64,
            },
        )
        .unwrap();
}

fn node(byte: u8) -> NodeId {
    NodeId::from_bytes([byte; 16])
}

/// One dispatcher pass on `state`, as node `me`, the only member it knows of (so it owns every subscription).
async fn pass(
    state: &kimmy_api::SharedState,
    me: NodeId,
    backoff: &mut dispatch::Backoff,
) -> dispatch::DispatchOutcome {
    let client =
        reqwest::Client::builder().redirect(reqwest::redirect::Policy::none()).build().unwrap();
    let policy = EgressPolicy::new(WEBHOOKS, vec!["127.0.0.1".into()]);
    dispatch::dispatch_once(
        state,
        &client,
        &policy,
        me,
        &BTreeSet::new(),
        backoff,
        dispatch::Limits::default(),
    )
    .await
}

/// A pass whose requests the sender gives up on after `timeout` (its own client's), with no backoff carried.
async fn pass_timing_out(
    state: &kimmy_api::SharedState,
    me: NodeId,
    timeout: std::time::Duration,
) -> dispatch::DispatchOutcome {
    let client = reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .timeout(timeout)
        .build()
        .unwrap();
    let policy = EgressPolicy::new(WEBHOOKS, vec!["127.0.0.1".into()]);
    dispatch::dispatch_once(
        state,
        &client,
        &policy,
        me,
        &BTreeSet::new(),
        &mut dispatch::Backoff::default(),
        dispatch::Limits::default(),
    )
    .await
}

/// A pass with no backoff carried: a retry is not held back.
async fn fresh_pass(state: &kimmy_api::SharedState, me: NodeId) -> dispatch::DispatchOutcome {
    pass(state, me, &mut dispatch::Backoff::default()).await
}

fn orders(state: &kimmy_api::SharedState) -> kimmy_storage::CollectionMeta {
    state
        .engine
        .create_collection("shop", "orders")
        .unwrap_or_else(|_| state.engine.get_collection("shop", "orders").unwrap())
}

fn insert(state: &kimmy_api::SharedState, id: i64) {
    state.engine.insert(&orders(state), doc! { "_id": id, "v": id }).unwrap();
}

/// Everything `from` has logged, taken by `to` as a peer's batch.
fn replicate(to: &kimmy_api::SharedState, from: &kimmy_api::SharedState) {
    let entries =
        from.engine.entries_for_peer(Hlc::ZERO, 100_000, WalkScope::Background).unwrap().entries;
    to.engine.apply_batch(&entries).unwrap();
}

fn from_of(seen: &Seen) -> Option<&str> {
    seen.body.get("from").and_then(Value::as_str)
}

fn to_of(seen: &Seen) -> Option<&str> {
    seen.body.get("to").and_then(Value::as_str)
}

fn ids_in(seen: &Seen) -> Vec<String> {
    seen.body
        .get("events")
        .and_then(Value::as_array)
        .map(|events| events.iter().map(|e| e["documentKey"]["_id"].to_string()).collect())
        .unwrap_or_default()
}

// -- WH-25, WH-26 ------------------------------------------------------------------------------------------------------------

/// WH-25: a keeping receiver answers a 2xx with NO `X-Kimmy-Token`. CLAIMS: the place does not move: the next pass sends
/// the same events again, from the same `from`.
#[tokio::test]
async fn a_2xx_with_no_echo_does_not_move_the_place() {
    let dir = tempfile::tempdir().unwrap();
    let state = state_for(&dir);
    let keeper = Arc::new(Keeper::default());
    keeper.script.lock().push_back(Answer::NoEcho);
    let addr = serve(Arc::clone(&keeper)).await;
    register_keeping(&state, "wh_n2_25", &format!("http://{addr}/hook"));
    insert(&state, 1);

    fresh_pass(&state, node(0xAA)).await;
    fresh_pass(&state, node(0xAA)).await;

    let seen = keeper.seen();
    assert!(
        !seen.is_empty() && seen[0].status == 200 && seen[0].token.is_none(),
        "premise: the first answer was a 2xx with no echo: {seen:?}"
    );
    assert!(seen.len() >= 2, "CLAIM: the delivery is retried: {} request(s)", seen.len());
    assert_eq!(ids_in(&seen[1]), ids_in(&seen[0]), "CLAIM: the same events are sent again");
    assert_eq!(from_of(&seen[1]), from_of(&seen[0]), "CLAIM: from the same `from`");
    assert!(from_of(&seen[0]).is_some(), "CLAIM: the delivery carries a `from`: {}", seen[0].body);
}

/// WH-26: the first delivery and a lost token. CLAIMS: the first delivery's `from` is empty and an empty receiver accepts
/// it; once the receiver holds NO token (`412`, `X-Kimmy-Token: none`), it is sent ONE `invalidate` (`StateApplied`) with
/// `from` empty, and then delivery goes on.
#[tokio::test]
async fn the_first_delivery_is_from_nothing_and_a_lost_token_is_told_to_read_again() {
    let dir = tempfile::tempdir().unwrap();
    let state = state_for(&dir);
    let keeper = Arc::new(Keeper::default());
    let addr = serve(Arc::clone(&keeper)).await;
    register_keeping(&state, "wh_n2_26", &format!("http://{addr}/hook"));
    insert(&state, 1);

    fresh_pass(&state, node(0xAA)).await;

    let first = keeper.seen();
    assert!(!first.is_empty(), "premise: a delivery was sent");
    assert_eq!(
        from_of(&first[0]),
        Some(""),
        "CLAIM: the first delivery's `from` is empty: {}",
        first[0].body
    );
    assert_eq!(keeper.applied_ids(), vec!["1".to_string()], "CLAIM: the empty receiver accepts it");
    keeper.forget();
    insert(&state, 2);
    fresh_pass(&state, node(0xAA)).await; // refused: the receiver names `none`
    fresh_pass(&state, node(0xAA)).await;

    let seen = keeper.seen();
    let told = seen.iter().skip(1).find(|s| {
        s.body["events"]
            .as_array()
            .is_some_and(|e| e.iter().any(|e| e["operationType"] == "invalidate"))
    });
    let told = told.unwrap_or_else(|| {
        panic!("CLAIM: an `invalidate` is sent to the receiver that holds none: {seen:?}")
    });
    assert_eq!(from_of(told), Some(""), "CLAIM: the `invalidate` is sent with `from` empty");
    assert!(
        told.body["events"]
            .as_array()
            .unwrap()
            .iter()
            .any(|e| e["reason"] == "StateApplied" || e["invalidate"]["reason"] == "StateApplied"),
        "CLAIM: its reason is `StateApplied`: {}",
        told.body
    );
    assert!(
        keeper.applied_ids().contains(&"2".to_string()),
        "CLAIM: then delivery goes on: {:?}",
        keeper.applied_ids()
    );
}

/// WH-26, the leg: a `412` with NO `X-Kimmy-Token` (a proxy's own). CLAIMS: a failed delivery, no `invalidate`, the
/// place unmoved: the retry sends the same events from the same (empty) `from`.
#[tokio::test]
async fn a_412_with_no_token_is_a_failed_delivery_and_never_read_as_holding_none() {
    let dir = tempfile::tempdir().unwrap();
    let state = state_for(&dir);
    let keeper = Arc::new(Keeper::default());
    keeper.script.lock().push_back(Answer::Bare412);
    let addr = serve(Arc::clone(&keeper)).await;
    register_keeping(&state, "wh_n2_26b", &format!("http://{addr}/hook"));
    insert(&state, 1);

    let refused = fresh_pass(&state, node(0xAA)).await;
    fresh_pass(&state, node(0xAA)).await;

    let seen = keeper.seen();
    assert!(
        !seen.is_empty() && seen[0].status == 412 && seen[0].token.is_none(),
        "premise: a bare 412: {seen:?}"
    );
    assert_eq!(refused.failed, 1, "CLAIM: a failed delivery: {refused:?}");
    assert!(
        seen.iter().all(|s| s.body["events"]
            .as_array()
            .is_none_or(|e| e.iter().all(|e| e["operationType"] != "invalidate"))),
        "CLAIM: no `invalidate` is sent: {seen:?}"
    );
    assert!(seen.len() >= 2, "CLAIM: the delivery is retried");
    assert_eq!(
        from_of(&seen[1]),
        Some(""),
        "CLAIM: from the same, empty, `from`: {}",
        seen[1].body
    );
    assert_eq!(ids_in(&seen[1]), ids_in(&seen[0]), "CLAIM: the same events");
}

// -- WH-20, WH-21 ------------------------------------------------------------------------------------------------------------

/// WH-20: the answer is lost (the receiver applied the delivery and its answer never arrived). CLAIMS: the retry is
/// refused with the very token it tried to set, and the member takes it as landed: nothing is applied twice, no failure is
/// counted on that pass, and the next pass sends the next batch.
#[tokio::test]
async fn a_lost_answer_is_taken_as_landed_from_the_token_the_receiver_names() {
    let dir = tempfile::tempdir().unwrap();
    let state = state_for(&dir);
    let keeper = Arc::new(Keeper::default());
    keeper.script.lock().push_back(Answer::LostOnTheWay);
    let addr = serve(Arc::clone(&keeper)).await;
    register_keeping(&state, "wh_n2_20", &format!("http://{addr}/hook"));
    insert(&state, 1);

    fresh_pass(&state, node(0xAA)).await; // applied; the answer is lost
    let retried = fresh_pass(&state, node(0xAA)).await;
    insert(&state, 2);
    fresh_pass(&state, node(0xAA)).await;

    let seen = keeper.seen();
    assert!(!seen.is_empty(), "premise: a delivery was sent");
    assert_eq!(
        keeper.applied_ids(),
        vec!["1".to_string(), "2".to_string()],
        "CLAIM: each event applied once, in order: {seen:?}"
    );
    let refused = seen.get(1).unwrap_or_else(|| panic!("CLAIM: the delivery is retried: {seen:?}"));
    assert_eq!(refused.status, 412, "CLAIM: the retry is refused");
    assert_eq!(
        refused.token.as_deref(),
        to_of(&seen[0]),
        "CLAIM: naming the very token the lost delivery set"
    );
    assert_eq!(retried.failed, 0, "CLAIM: no failure is counted for it: {retried:?}");
}

/// WH-21 (the resume leg): a receiver restored from its own backup names an OLDER token. CLAIM: delivery resumes from it:
/// the receiver is sent again what it lost, then what is new, and applies each once.
/// (The leg that sends again an `invalidate` the restored receiver no longer knows needs pair 3's `invalidate` and its
/// `told`; it is not in this red.)
#[tokio::test]
async fn a_restored_receiver_naming_an_older_token_is_resumed_from_it() {
    let dir = tempfile::tempdir().unwrap();
    let state = state_for(&dir);
    let keeper = Arc::new(Keeper::default());
    let addr = serve(Arc::clone(&keeper)).await;
    register_keeping(&state, "wh_n2_21", &format!("http://{addr}/hook"));
    insert(&state, 1);
    fresh_pass(&state, node(0xAA)).await;
    let t1 = keeper.held();
    let at_t1 = keeper.applied_ids().len();
    insert(&state, 2);
    fresh_pass(&state, node(0xAA)).await;

    keeper.restore(t1.clone(), at_t1);
    insert(&state, 3);
    for _ in 0..3 {
        fresh_pass(&state, node(0xAA)).await;
    }

    assert!(
        t1.is_some(),
        "CLAIM: the first delivery was accepted and left a token: {:?}",
        keeper.seen()
    );
    assert_eq!(
        keeper.applied_ids(),
        vec!["1".to_string(), "2".to_string(), "3".to_string()],
        "CLAIM: resumed from the older token: what was lost, then what is new, each once"
    );
}

// -- WH-18 -------------------------------------------------------------------------------------------------------------------

/// WH-18: two members deliver one subscription at once, the second behind (7n, 7.4). A delivers document 1 (its own) and
/// document 5 (W's write, which A holds) to a keeping receiver. B, which holds the subscription and document 1 and not
/// W's write, also believes it owns the subscription, and sends from its own place.
///
/// After the `412`, B is given A's own `orders` entries alone (document 2). It is given none of A's progress records,
/// so the only way B can learn the token is the `412`'s answer. A makes no pass after the `412`, so it cannot deliver
/// document 2 for B.
///
/// PREMISES: A's request carried documents 1 and 5. After the `412`, B holds document 2, lacks W's write, and holds no
/// progress record of A's.
///
/// CLAIMS:
/// - B's request is refused `412`.
/// - "After it holds H": while B lacks W's write, which A showed, B sends nothing, and its status names W in
///   `waitingOn`.
/// - Once B holds W's write, B continues from the token the `412` named: its next request carries that token as
///   `from`, and it is applied.
/// - The receiver never goes back: each event is applied once, in order.
#[tokio::test]
async fn two_members_at_once_one_is_refused_and_the_receiver_never_goes_back() {
    let (dw, da, db) =
        (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let (w, a, b) = (state_for(&dw), state_for(&da), state_for(&db));
    let keeper = Arc::new(Keeper::default());
    let addr = serve(Arc::clone(&keeper)).await;
    register_keeping(&a, "wh_n2_18", &format!("http://{addr}/hook"));
    insert(&a, 1);
    replicate(&b, &a);
    let hooks =
        b.engine.get_collection("__kimmy", "__webhooks").expect("premise: B holds the hooks");
    assert!(
        b.engine.get(&hooks, &kimmy_core::DocId::String("wh_n2_18".into())).unwrap().is_some(),
        "premise: the subscription replicated to B"
    );
    assert!(holds(&b.engine, 1), "premise: B holds A's write");
    replicate(&w, &a);
    insert(&w, 5);
    let five = stamp_of(&w.engine, kimmy_core::OpKind::Insert, 5);
    a.engine.apply_batch(&own_entries(&w.engine)).unwrap();
    let w_node = w.engine.node_id().to_string();

    fresh_pass(&a, node(0xAA)).await;
    let from_a = keeper.seen();
    let shown: Vec<String> = from_a.iter().flat_map(ids_in).collect();
    assert!(
        shown.contains(&"1".to_string()) && shown.contains(&"5".to_string()),
        "premise: A's request carried documents 1 and 5 (W's write): {from_a:?}"
    );

    fresh_pass(&b, node(0xBB)).await; // B, behind the receiver, sends from its own place
    let refused: Vec<Seen> = keeper.seen().into_iter().skip(from_a.len()).collect();
    assert!(
        !refused.is_empty() && refused.iter().all(|s| s.status == 412),
        "CLAIM: B's request is refused 412: {refused:?}"
    );
    let named = refused[0].token.clone();

    // A's own entries of `orders` alone (document 2), and no progress record of A's.
    insert(&a, 2);
    let a_origin = a.engine.origin();
    let orders_id = kimmy_core::ids::CollectionId::derive("shop", "orders");
    let a_orders: Vec<_> = everything(&a.engine)
        .into_iter()
        .filter(|e| e.stamp.origin() == a_origin && e.collection == orders_id)
        .collect();
    assert!(!a_orders.is_empty(), "premise: A's batch to B is not empty: {a_orders:?}");
    b.engine.apply_batch(&a_orders).unwrap();
    assert!(
        holds(&b.engine, 2)
            && !holds(&b.engine, 5)
            && b.engine.witnessed_vector().unwrap().get(five.origin()) < five.hlc,
        "premise: B holds document 2 and lacks W's write"
    );
    assert_only_own_records(&b.engine, "wh_n2_18");
    let before_wait = keeper.seen().len();

    fresh_pass(&b, node(0xBB)).await;
    fresh_pass(&b, node(0xBB)).await;

    assert_eq!(
        keeper.seen().len(),
        before_wait,
        "CLAIM: B sends nothing while it lacks W's write, which A showed: {:?}",
        keeper.seen()
    );
    let status = listed(&b, "wh_n2_18");
    let waiting = status["waitingOn"].as_array().cloned().unwrap_or_default();
    assert!(
        waiting.iter().any(|n| n["node"] == w_node.as_str()),
        "CLAIM: the status names W, the writer B waits for, in `waitingOn`: {status}"
    );

    b.engine.apply_batch(&own_entries(&w.engine)).unwrap();
    fresh_pass(&b, node(0xBB)).await;

    let next: Vec<Seen> = keeper.seen().into_iter().skip(before_wait).collect();
    let first = next
        .first()
        .unwrap_or_else(|| panic!("CLAIM: once B holds W's write, B sends: {:?}", keeper.seen()));
    assert_eq!(
        from_of(first),
        named.as_deref(),
        "CLAIM: B continues from the token the 412 named: {}",
        first.body
    );
    assert_eq!(first.status, 200, "CLAIM: and that request is applied: {first:?}");
    assert_eq!(
        keeper.applied_ids(),
        vec!["1".to_string(), "5".to_string(), "2".to_string()],
        "CLAIM: the receiver never goes back: each event applied once, in order"
    );
}

/// WH-18's premise that what B knows of the token comes from the `412` alone (the manager's R1): EVERY progress record
/// of `subscription` that `b` holds, found by a walk of them all and not by one key, is `b`'s own.
fn assert_only_own_records(b: &Engine, subscription: &str) {
    let own = format!("{subscription}:{}", b.node_id());
    let prefix = format!("{subscription}:");
    let mut records = Vec::new();
    if let Ok(meta) = b.get_collection("__kimmy", "__webhook_progress") {
        b.for_each_doc(&meta, WalkScope::Background, |_key, document| {
            if let Ok(id) = document.get_str("_id")
                && id.starts_with(&prefix)
            {
                records.push(id.to_string());
            }
            Ok(true)
        })
        .unwrap();
    }
    assert!(
        records.iter().all(|id| *id == own),
        "premise: every progress record of the subscription B holds is B's own ({own}): what B knows of the token \
         comes from the 412 alone: {records:?}"
    );
}

/// WH-18, the second leg (the manager's R2): as the first, but B ALREADY HOLDS W's write when the `412` arrives, so it
/// holds the named token's H and has nothing to wait for. A delivers documents 1 and 5 (W's); B, holding both and the
/// subscription, sends from its own place and is refused `412`; then B is given A's own `orders` entries alone
/// (document 2), and no progress record of A's; A makes no pass after the `412`. PREMISES: A's request carried
/// documents 1 and 5; B's first request was refused `412`, naming what the receiver holds, a token or `none` (the world this
/// leg starts from: a build that sends from its own place is refused); B holds documents 2 and 5; every progress record of the subscription B holds
/// is B's own. CLAIMS: the `412` named a real token, not `none` (the receiver holds A's; a cure output); B's next
/// request carries that token as `from`; it is applied; the receiver never
/// goes back: [1, 5, 2], each once, in order.
#[tokio::test]
async fn two_members_at_once_the_refused_one_holding_h_continues_from_the_named_token() {
    let (dw, da, db) =
        (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let (w, a, b) = (state_for(&dw), state_for(&da), state_for(&db));
    let keeper = Arc::new(Keeper::default());
    let addr = serve(Arc::clone(&keeper)).await;
    register_keeping(&a, "wh_n2_18b", &format!("http://{addr}/hook"));
    insert(&a, 1);
    replicate(&b, &a);
    assert!(holds(&b.engine, 1), "premise: A's write (document 1) replicated to B");
    replicate(&w, &a);
    insert(&w, 5);
    a.engine.apply_batch(&own_entries(&w.engine)).unwrap();
    b.engine.apply_batch(&own_entries(&w.engine)).unwrap();

    fresh_pass(&a, node(0xAA)).await;
    let from_a = keeper.seen();
    let shown: Vec<String> = from_a.iter().flat_map(ids_in).collect();
    assert!(
        shown.contains(&"1".to_string()) && shown.contains(&"5".to_string()),
        "premise: A's request carried documents 1 and 5 (W's write): {from_a:?}"
    );

    fresh_pass(&b, node(0xBB)).await; // B, behind the receiver, sends from its own place
    let refused: Vec<Seen> = keeper.seen().into_iter().skip(from_a.len()).collect();
    assert!(
        !refused.is_empty()
            && refused.iter().all(|s| s.status == 412)
            && refused[0].token.is_some(),
        "premise: B's first request is refused 412, naming what it holds (a token or none): {refused:?}"
    );
    let named = refused[0].token.clone();
    assert!(
        named.as_deref().is_some_and(|token| token != "none"),
        "CLAIM: the 412 named a real token, not `none`: the receiver holds A's: {named:?}"
    );

    insert(&a, 2);
    let a_origin = a.engine.origin();
    let orders_id = kimmy_core::ids::CollectionId::derive("shop", "orders");
    let a_orders: Vec<_> = everything(&a.engine)
        .into_iter()
        .filter(|e| e.stamp.origin() == a_origin && e.collection == orders_id)
        .collect();
    assert!(!a_orders.is_empty(), "premise: A's batch to B is not empty: {a_orders:?}");
    b.engine.apply_batch(&a_orders).unwrap();
    assert!(
        holds(&b.engine, 2) && holds(&b.engine, 5),
        "premise: B holds document 2 and W's write"
    );
    assert_only_own_records(&b.engine, "wh_n2_18b");
    let before = keeper.seen().len();

    fresh_pass(&b, node(0xBB)).await;

    let next: Vec<Seen> = keeper.seen().into_iter().skip(before).collect();
    let first =
        next.first().unwrap_or_else(|| panic!("CLAIM: B, holding H, sends: {:?}", keeper.seen()));
    assert_eq!(
        from_of(first),
        named.as_deref(),
        "CLAIM: B continues from the token the 412 named: {}",
        first.body
    );
    assert_eq!(first.status, 200, "CLAIM: and that request is applied: {first:?}");
    assert_eq!(
        keeper.applied_ids(),
        vec!["1".to_string(), "5".to_string(), "2".to_string()],
        "CLAIM: the receiver never goes back: each event applied once, in order"
    );
}

// -- WH-19 -------------------------------------------------------------------------------------------------------------------

/// WH-19: a crossed request. The first delivery times out at the sender before the receiver judges it; the receiver judges
/// it only after the sender's retry has been judged (the receiver here verifies the signature and takes `from` from the
/// verified body alone, draft 4 S5). CLAIMS: the retry is applied; the crossed request, judged after it, is refused `412`;
/// each event is applied once.
#[tokio::test]
async fn a_request_applied_after_its_successor_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let state = state_for(&dir);
    let keeper = Arc::new(Keeper::default());
    keeper.script.lock().push_back(Answer::HoldUntilNext);
    let addr = serve(Arc::clone(&keeper)).await;
    register_keeping(&state, "wh_n2_19", &format!("http://{addr}/hook"));
    insert(&state, 1);

    let timed_out =
        pass_timing_out(&state, node(0xAA), std::time::Duration::from_millis(300)).await;
    assert_eq!(
        timed_out.failed, 1,
        "premise: the first delivery timed out at the sender: {timed_out:?}"
    );
    assert!(keeper.seen().is_empty(), "premise: the receiver has not judged it yet");
    fresh_pass(&state, node(0xAA)).await;
    // The held request is judged once the retry has been: a hang guard only, deciding no CLAIM.
    let guard = std::time::Instant::now() + std::time::Duration::from_secs(30);
    while keeper.seen().len() < 2 {
        assert!(std::time::Instant::now() < guard, "hang guard: {:?}", keeper.seen());
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }

    let seen = keeper.seen();
    assert!(seen.iter().all(|s| s.signature_ok), "premise: every request was signed: {seen:?}");
    assert_eq!(seen[0].status, 200, "CLAIM: the retry, judged first, is applied: {seen:?}");
    assert_eq!(
        seen[1].status, 412,
        "CLAIM: the crossed request, judged after it, is refused: {seen:?}"
    );
    assert_eq!(keeper.applied_ids(), vec!["1".to_string()], "CLAIM: each event applied once");
}

// -- WH-63 -------------------------------------------------------------------------------------------------------------------

fn later() {
    std::thread::sleep(std::time::Duration::from_millis(5));
}

fn everything(e: &Engine) -> Vec<kimmy_core::OplogEntry> {
    e.entries_for_peer(Hlc::ZERO, 100_000, WalkScope::Background).unwrap().entries
}

fn holds(e: &Engine, id: i64) -> bool {
    e.get_collection("shop", "orders")
        .ok()
        .and_then(|meta| e.get(&meta, &kimmy_core::DocId::Int64(id)).unwrap())
        .is_some()
}

fn stamp_of(e: &Engine, kind: kimmy_core::OpKind, id: i64) -> kimmy_core::Stamp {
    everything(e)
        .into_iter()
        .filter(|x| x.kind == kind && x.doc_id == Some(kimmy_core::DocId::Int64(id)))
        .map(|x| x.stamp)
        .max()
        .expect("premise: the write is logged")
}

/// `to` takes collection `id` whole from `from` by snapshot pages, as STATE: no entry of it is appended at `to`.
fn by_pages(to: &Engine, from: &Engine, id: kimmy_core::ids::CollectionId) {
    let mut progress = kimmy_storage::SnapshotProgress::of_collection(id);
    let mut pages = 0;
    while !progress.is_complete() {
        let page = from.snapshot_page(progress.after().cloned(), progress.scope()).unwrap();
        // 8: a collection of a document or two
        kimmy_storage::test_pull::counted(
            &mut pages,
            8,
            to.apply_snapshot_page(from.node_id(), &mut progress, &page)
                .expect("premise: the page is taken"),
        );
    }
}

/// `ReadAgain`: an `invalidate` whose reason is `EventsNotRetained` (E3; the name ruled in unit WH 1d).
fn is_read_again(event: &Value) -> bool {
    event["operationType"] == "invalidate" && event["reason"] == "EventsNotRetained"
}

/// A keeping token as a receiver holds it, decoded, for the cure's premises that read H and `lowest` off the token:
/// `W`, the subscription's 8-byte digest, then the resume token. The empty `from` of a first delivery is no token.
fn read_token(text: &str) -> Option<kimmy_core::ResumeToken> {
    use base64::Engine as _;
    if text.is_empty() {
        return None;
    }
    let b64 = base64::engine::general_purpose::URL_SAFE_NO_PAD;
    let raw =
        b64.decode(text).unwrap_or_else(|e| panic!("premise: the token is base64: {e}: {text}"));
    let inner = raw.get(9..).unwrap_or_else(|| panic!("premise: the token has its head: {text}"));
    Some(
        kimmy_core::ResumeToken::decode_client(&b64.encode(inner))
            .unwrap_or_else(|e| panic!("premise: the token reads: {e:?}: {text}")),
    )
}

/// H, read off `token` (none: empty).
fn h_of(token: Option<&kimmy_core::ResumeToken>) -> kimmy_core::VersionVector {
    token.and_then(|t| t.issued.as_ref()).and_then(|i| i.h.clone()).unwrap_or_default()
}

/// The chain's `lowest`, read off `token`.
fn lowest_of(token: Option<&kimmy_core::ResumeToken>) -> Option<Hlc> {
    token.and_then(|t| t.issued.as_ref()).and_then(|i| i.lowest)
}

fn events_of(seen: &Seen) -> Vec<Value> {
    seen.body.get("events").and_then(Value::as_array).cloned().unwrap_or_default()
}

/// WH-63's claims, on B's requests after it takes over: the first carries the read-again, and none carries the later
/// change (document 4) before it.
fn assert_b_refuses_the_token(b_seen: &[Seen]) {
    let first = b_seen
        .first()
        .unwrap_or_else(|| panic!("CLAIM: B sends the receiver a read-again: nothing sent"));
    assert!(
        events_of(first).iter().any(is_read_again),
        "CLAIM: B's first request is the read-again (EventsNotRetained): {}",
        first.body
    );
    let upto =
        b_seen.iter().position(|s| events_of(s).iter().any(is_read_again)).unwrap_or(b_seen.len());
    assert!(
        b_seen[..upto].iter().all(|s| !ids_in(s).contains(&"4".to_string())),
        "CLAIM: never the later change before it: {b_seen:?}"
    );
}

/// WH-63 (the `document` leg): a takeover after a sweep, ADR-278's case for a keeping receiver. A, which has not heard a
/// drop, delivers to a keeping receiver an old record of the dropped life (document 1); B, which swept it under the
/// drop, takes over. PREMISES: A's request carried document 1's event, stamped at or below the drop; B swept document 1
/// (its floor at or above that stamp). CLAIM: B refuses the token's plan as ADR-278 refuses a stream's: its first request
/// is the read-again (`EventsNotRetained`), never the next change (document 4) after a record it removed.
#[tokio::test]
async fn a_takeover_after_a_sweep_tells_the_receiver_to_read_again() {
    let (dm, da, db) =
        (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let (m, a, b) = (state_for(&dm), state_for(&da), state_for(&db));
    let life1 = m
        .engine
        .create_collection_with_policy("shop", "orders", kimmy_core::MergePolicy::Document, None)
        .unwrap();
    m.engine.insert(&life1, doc! { "_id": 1, "a": 1 }).unwrap();
    let one = stamp_of(&m.engine, kimmy_core::OpKind::Insert, 1);
    let before_the_drop = everything(&m.engine);
    later();
    assert!(m.engine.drop_collection("shop", "orders").unwrap(), "premise: the maker drops life 1");
    m.engine.finish_purges_now().unwrap();
    let id = kimmy_core::ids::CollectionId::derive("shop", "orders");
    let dropped =
        m.engine.collection_dropped_at(id).unwrap().expect("premise: the drop's tombstone");
    let drop_entry = everything(&m.engine)
        .into_iter()
        .find(|e| e.kind == kimmy_core::OpKind::DropCollection && e.collection == id)
        .expect("premise: the drop's entry");
    later();
    b.engine
        .create_collection_with_policy("shop", "orders", kimmy_core::MergePolicy::Document, None)
        .unwrap();
    b.engine.apply_batch(&before_the_drop).unwrap();
    assert!(holds(&b.engine, 1), "premise: B took in document 1");

    let keeper = Arc::new(Keeper::default());
    let addr = serve(Arc::clone(&keeper)).await;
    register_keeping(&a, "wh_n2_63", &format!("http://{addr}/hook"));
    a.engine.apply_batch(&everything(&b.engine)).unwrap();
    assert!(holds(&a.engine, 1), "premise: A holds document 1, and has not heard the drop");
    fresh_pass(&a, node(0xAA)).await;
    let from_a = keeper.seen();
    assert!(
        from_a.iter().any(|s| ids_in(s).contains(&"1".to_string())),
        "premise: A's request carried document 1's event: {from_a:?}"
    );
    assert!(one.hlc <= dropped.hlc, "premise: document 1's stamp is at or below the drop");

    b.engine.apply_batch(&everything(&a.engine)).unwrap();
    b.engine.apply_batch(std::slice::from_ref(&drop_entry)).unwrap();
    assert!(!holds(&b.engine, 1), "premise: B swept document 1");
    assert!(
        b.engine
            .get_collection("shop", "orders")
            .unwrap()
            .floor_in_force()
            .is_some_and(|floor| floor >= one.hlc),
        "premise: B's floor is at or above document 1's stamp"
    );
    let lowest = lowest_of(read_token(&keeper.held().unwrap_or_default()).as_ref());
    let floor = b.engine.get_collection("shop", "orders").unwrap().floor_in_force();
    later();
    insert(&b, 4);
    fresh_pass(&b, node(0xBB)).await;

    let b_seen: Vec<Seen> = keeper.seen().into_iter().skip(from_a.len()).collect();
    assert_b_refuses_the_token(&b_seen);
    assert!(
        lowest.zip(floor).is_some_and(|(lowest, floor)| lowest <= floor),
        "premise (the cure, read off the token): the receiver's token's `lowest` is at or below B's floor in force: \
         {lowest:?} {floor:?}"
    );
}

/// WH-63 (the `field` leg, the 7m review's NIT 2): the oldest-CELL rule. In a `field` collection A takes document 1 of
/// life 1 as a page's STATE (no entry), and, not having heard the drop, writes a later cell of it: A's one event is that
/// update, stamped ABOVE the drop, and the document it shows holds the old cell, stamped at or below it. B, whose newer
/// life takes A's update and then the drop's entry, sweeps the old cell and keeps the later one; B takes over. PREMISES:
/// A's requests carried document 1's update alone, stamped above the drop; A's document holds the old cell, stamped at
/// or below it; B's document 1 no longer holds the old cell. CLAIM: as the `document` leg's.
#[tokio::test]
async fn a_takeover_after_a_sweep_reads_the_oldest_cell_shown_not_the_events_stamp() {
    let (dm, da, db) =
        (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let (m, a, b) = (state_for(&dm), state_for(&da), state_for(&db));
    let life1 = m
        .engine
        .create_collection_with_policy("shop", "orders", kimmy_core::MergePolicy::Field, None)
        .unwrap();
    let id = life1.id;
    m.engine.insert(&life1, doc! { "_id": 1, "a": 1 }).unwrap();
    let old_cell = stamp_of(&m.engine, kimmy_core::OpKind::Insert, 1);
    let before_the_drop = everything(&m.engine);
    by_pages(&a.engine, &m.engine, id);
    later();
    assert!(m.engine.drop_collection("shop", "orders").unwrap(), "premise: the maker drops life 1");
    m.engine.finish_purges_now().unwrap();
    let dropped =
        m.engine.collection_dropped_at(id).unwrap().expect("premise: the drop's tombstone");
    let drop_entry = everything(&m.engine)
        .into_iter()
        .find(|e| e.kind == kimmy_core::OpKind::DropCollection && e.collection == id)
        .expect("premise: the drop's entry");
    later();
    b.engine
        .create_collection_with_policy("shop", "orders", kimmy_core::MergePolicy::Field, None)
        .unwrap();
    b.engine.apply_batch(&before_the_drop).unwrap();

    let keeper = Arc::new(Keeper::default());
    let addr = serve(Arc::clone(&keeper)).await;
    register_keeping(&a, "wh_n2_63f", &format!("http://{addr}/hook"));
    later();
    let on_a = a.engine.get_collection("shop", "orders").unwrap();
    let x = kimmy_core::DocId::Int64(1);
    let mut document = a.engine.get(&on_a, &x).unwrap().expect("premise: A holds document 1");
    document.insert("b", 2);
    a.engine.replace(&on_a, &x, document, false).unwrap();
    let update = everything(&a.engine)
        .into_iter()
        .filter(|e| e.doc_id == Some(x.clone()))
        .map(|e| e.stamp)
        .max()
        .expect("premise: A logs its write");
    fresh_pass(&a, node(0xAA)).await;
    let from_a = keeper.seen();
    let a_events: Vec<Value> = from_a.iter().flat_map(events_of).collect();
    assert!(
        !a_events.is_empty()
            && a_events.iter().all(|e| {
                e["documentKey"]["_id"] == 1
                    && (e["operationType"] == "update" || e["operationType"] == "replace")
            }),
        "premise: A's requests carried document 1's update alone: {a_events:?}"
    );
    assert!(update.hlc > dropped.hlc, "premise: the update is stamped above the drop");
    let shown = a
        .engine
        .get(&on_a, &kimmy_core::DocId::Int64(1))
        .unwrap()
        .expect("premise: A holds document 1");
    assert!(
        shown.get("a").is_some() && old_cell.hlc <= dropped.hlc,
        "premise: A's document holds the old cell, stamped at or below the drop: {shown:?}"
    );

    b.engine.apply_batch(&everything(&a.engine)).unwrap();
    b.engine.apply_batch(std::slice::from_ref(&drop_entry)).unwrap();
    let on_b = b.engine.get_collection("shop", "orders").unwrap();
    let kept = b.engine.get(&on_b, &kimmy_core::DocId::Int64(1)).unwrap();
    assert!(
        kept.as_ref().is_some_and(|d| d.get("a").is_none() && d.get("b").is_some()),
        "premise: B's sweep thinned the old cell away and kept the later one: {kept:?}"
    );
    assert_eq!(on_b.floor_in_force(), Some(dropped.hlc), "premise: B's floor is at the drop");
    let lowest = lowest_of(read_token(&keeper.held().unwrap_or_default()).as_ref());
    later();
    insert(&b, 4);
    fresh_pass(&b, node(0xBB)).await;

    let b_seen: Vec<Seen> = keeper.seen().into_iter().skip(from_a.len()).collect();
    assert_b_refuses_the_token(&b_seen);
    assert_eq!(
        lowest,
        Some(old_cell.hlc),
        "premise (the cure, read off the token): the token's `lowest` is the oldest cell's stamp, not the event's"
    );
}

// -- WH-23 -------------------------------------------------------------------------------------------------------------------

/// What the one global subscriber formats.
#[derive(Clone, Default)]
struct Captured(Arc<std::sync::Mutex<Vec<u8>>>);

impl std::io::Write for Captured {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(buf);
        Ok(buf.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for Captured {
    type Writer = Captured;
    fn make_writer(&'a self) -> Self::Writer {
        self.clone()
    }
}

/// The one global subscriber of this binary (`log_captures.rs`'s closed list): the dispatcher works on blocking threads
/// too, which a scoped capture would not hear. Every test of the binary writes here; a row tells its own lines apart by
/// its subscription's id.
fn logs() -> Captured {
    static LOGS: std::sync::OnceLock<Captured> = std::sync::OnceLock::new();
    LOGS.get_or_init(|| {
        let captured = Captured::default();
        let subscriber = tracing_subscriber::fmt()
            .with_writer(captured.clone())
            .with_ansi(false)
            .with_max_level(tracing::Level::INFO)
            .finish();
        tracing::subscriber::set_global_default(subscriber)
            .expect("the binary's one global subscriber");
        captured
    })
    .clone()
}

/// The `INFO` lines the global subscriber holds that name every one of `words`.
fn info_lines_naming(words: &[&str]) -> Vec<String> {
    let text = String::from_utf8_lossy(&logs().0.lock().unwrap()).into_owned();
    text.lines()
        .filter(|line| line.contains(" INFO ") && words.iter().all(|w| line.contains(w)))
        .map(str::to_string)
        .collect()
}

fn root() -> kimmy_api::state::Auth {
    kimmy_api::state::Auth(kimmy_auth::Principal::new("root", vec![kimmy_auth::Grant::superuser()]))
}

/// The subscription `id` as the API lists it.
fn listed(state: &kimmy_api::SharedState, id: &str) -> Value {
    let all = kimmy_api::webhooks::list(state, &root(), "shop", "orders").expect("the list");
    all["webhooks"]
        .as_array()
        .and_then(|hooks| hooks.iter().find(|h| h["id"] == id || h["_id"] == id))
        .cloned()
        .unwrap_or_else(|| panic!("premise: the subscription is listed: {all}"))
}

/// WH-23: the wait, and saying why. A writer W makes document 1; A takes it as an entry and delivers it to a keeping
/// receiver; B, which holds the subscription, the collection and a write of its own (document 2), and not W's write (W
/// is down), takes over. CLAIMS: B sends nothing while it
/// lacks W's write; the subscription's status names W in `waitingOn` (the field name ruled by the manager: the nodes, since
/// when, and whether the member list holds them); once B holds W's write (W returns), B delivers and the receiver applies
/// it; the wait's `INFO` line comes twice, once as it begins and once as it ends, each naming the subscription and W.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_takeover_that_lacks_what_was_shown_waits_and_says_whom_for() {
    logs();
    let (dw, da, db) =
        (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let (w, a, b) = (state_for(&dw), state_for(&da), state_for(&db));
    insert(&w, 1);
    let one = stamp_of(&w.engine, kimmy_core::OpKind::Insert, 1);
    let keeper = Arc::new(Keeper::default());
    let addr = serve(Arc::clone(&keeper)).await;
    register_keeping(&a, "wh_n2_23", &format!("http://{addr}/hook"));
    a.engine.apply_batch(&everything(&w.engine)).unwrap();
    fresh_pass(&a, node(0xAA)).await;
    let from_a = keeper.seen();
    assert!(
        from_a.iter().any(|s| ids_in(s).contains(&"1".to_string())),
        "premise: A's request carried W's document 1: {from_a:?}"
    );
    let a_origin = a.engine.origin();
    let own: Vec<_> =
        everything(&a.engine).into_iter().filter(|e| e.stamp.origin() == a_origin).collect();
    b.engine.apply_batch(&own).unwrap();
    let made = everything(&w.engine)
        .into_iter()
        .filter(|e| e.kind == kimmy_core::OpKind::CreateCollection)
        .collect::<Vec<_>>();
    b.engine.apply_batch(&made).unwrap();
    insert(&b, 2);
    assert!(
        !holds(&b.engine, 1) && b.engine.witnessed_vector().unwrap().get(one.origin()) < one.hlc,
        "premise: B holds the subscription and not W's write"
    );
    assert!(holds(&b.engine, 2), "premise: B holds a write of its own to send (document 2)");
    let w_node = w.engine.node_id().to_string();

    fresh_pass(&b, node(0xBB)).await;
    fresh_pass(&b, node(0xBB)).await;

    assert_eq!(
        keeper.seen().len(),
        from_a.len(),
        "CLAIM: B sends nothing while it lacks W's write: {:?}",
        keeper.seen()
    );
    let status = listed(&b, "wh_n2_23");
    let waiting = status["waitingOn"].as_array().cloned().unwrap_or_default();
    assert!(
        waiting.iter().any(|n| n["node"] == w_node.as_str()
            && n["since"].is_number()
            && n["listed"].is_boolean()),
        "CLAIM: the status names W in `waitingOn`, since when, and whether the member list holds it: {status}"
    );

    b.engine.apply_batch(&everything(&w.engine)).unwrap();
    fresh_pass(&b, node(0xBB)).await;

    assert!(
        keeper.applied_ids().contains(&"2".to_string()),
        "CLAIM: once B holds W's write, B delivers and the receiver applies it: {:?}",
        keeper.seen()
    );
    let lines = info_lines_naming(&["wh_n2_23", &w_node]);
    assert_eq!(
        lines.len(),
        2,
        "CLAIM: the wait's line twice, as it begins and as it ends: {lines:?}"
    );
}

// -- WH-22 -------------------------------------------------------------------------------------------------------------------

/// Every entry `of` has logged under its own origin.
fn own_entries(of: &Engine) -> Vec<kimmy_core::OplogEntry> {
    let origin = of.origin();
    everything(of).into_iter().filter(|e| e.stamp.origin() == origin).collect()
}

/// The collection's creation, as `maker` logged it.
fn creation(maker: &Engine) -> Vec<kimmy_core::OplogEntry> {
    everything(maker)
        .into_iter()
        .filter(|e| e.kind == kimmy_core::OpKind::CreateCollection)
        .collect()
}

/// WH-22 (i), the takeover where H holds the RECORD's vector (draft 4, M4). In a `field` collection Q makes document 1
/// with cell `b`, and W, which took it, writes cell `a`. A, which took Q's write as an entry, takes the document from W
/// by a PAGE, as state: A holds both cells, its version vector does not cover W's cell, and A owes a span
/// (`state_held` above it). A delivers document 1's event (Q's entry), which shows the document A holds. Q then writes
/// `b` again, later, never having held W's cell. B holds Q's entries, the later one among them, which A never sent, and
/// lacks W's cell (W is down); B takes over.
/// Q is the plan's world (the manager's ruling of 2026-12-02): 7n's row WH-22 (i) has "B holds a later entry of X and
/// lacks those cells", and in `field` A's own entry carries the whole merge state, so the later entry B holds is
/// written by Q, which never held W's cell.
/// PREMISES: A's version vector does not cover W's cell and A's `state_held` does; A's request carried document 1's
/// event, and the document A sent it from holds W's cell and Q's; B holds the subscription and Q's later entry of
/// document 1 and lacks W's cell; B holds a write of its own to send (document 2). CLAIMS: B sends nothing while it
/// lacks W's cell, and its status names W in `waitingOn`; once B holds W's write it continues: the receiver applies
/// document 2; the receiver never goes back: document 1's events are applied in stamp order (pair 1 sends the entry's
/// body; S2's render, pair 2, adds "no later event of document 1 lacks W's cell" beside it). (A right build's A also sends the span's `StateApplied`, after every wanted entry it holds at or below the
/// span's top and before the rest: the premise looks for document 1's event among A's requests, not at a place in
/// them.)
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_takeover_waits_for_the_cells_a_page_brought_to_what_was_shown() {
    logs();
    let (dw, dq, da, db) = (
        tempfile::tempdir().unwrap(),
        tempfile::tempdir().unwrap(),
        tempfile::tempdir().unwrap(),
        tempfile::tempdir().unwrap(),
    );
    let (w, q, a, b) = (state_for(&dw), state_for(&dq), state_for(&da), state_for(&db));
    let made = q
        .engine
        .create_collection_with_policy("shop", "orders", kimmy_core::MergePolicy::Field, None)
        .unwrap();
    let x = kimmy_core::DocId::Int64(1);
    q.engine.insert(&made, doc! { "_id": 1, "b": 2 }).unwrap();
    w.engine.apply_batch(&everything(&q.engine)).unwrap();
    later();
    let on_w = w.engine.get_collection("shop", "orders").unwrap();
    w.engine.replace(&on_w, &x, doc! { "_id": 1, "a": 1, "b": 2 }, false).unwrap();
    let cell = everything(&w.engine)
        .into_iter()
        .filter(|e| e.stamp.origin() == w.engine.origin() && e.doc_id == Some(x.clone()))
        .map(|e| e.stamp)
        .max()
        .expect("premise: W logs its cell");
    a.engine.apply_batch(&everything(&q.engine)).unwrap();
    by_pages(&a.engine, &w.engine, made.id);
    assert!(
        a.engine.version_vector().unwrap().get(cell.origin()) < cell.hlc,
        "premise: W's cell reached A by a page: A's version vector does not cover it"
    );
    assert!(
        a.engine.state_held().unwrap().get(cell.origin()) >= cell.hlc,
        "premise: A owes a span: its state_held covers W's cell, above its version vector"
    );

    let keeper = Arc::new(Keeper::default());
    let addr = serve(Arc::clone(&keeper)).await;
    register_keeping(&a, "wh_n2_22", &format!("http://{addr}/hook"));
    fresh_pass(&a, node(0xAA)).await;
    let from_a = keeper.seen();
    assert!(
        from_a.iter().any(|s| ids_in(s).contains(&"1".to_string())),
        "premise: A's request carried document 1's event: {from_a:?}"
    );
    let on_a = a.engine.get_collection("shop", "orders").unwrap();
    assert!(
        a.engine
            .get(&on_a, &x)
            .unwrap()
            .is_some_and(|d| d.get("a").is_some() && d.get("b").is_some()),
        "premise: the document A sent it from holds W's cell and Q's: {:?}",
        a.engine.get(&on_a, &x).unwrap()
    );
    let applied_from_a = keeper.applied.lock().len();

    later();
    q.engine.replace(&made, &x, doc! { "_id": 1, "b": 3 }, false).unwrap();
    let mut q_writes: Vec<kimmy_core::Stamp> = everything(&q.engine)
        .into_iter()
        .filter(|e| e.stamp.origin() == q.engine.origin() && e.doc_id == Some(x.clone()))
        .map(|e| e.stamp)
        .collect();
    q_writes.sort();
    assert!(
        q_writes.len() == 2 && q_writes[0].hlc < cell.hlc && cell.hlc < q_writes[1].hlc,
        "premise: document 1's three writes are stamped apart, t1 (Q) < t2 (W's cell) < t3 (Q): {q_writes:?}, {cell:?}"
    );
    b.engine.apply_batch(&own_entries(&q.engine)).unwrap();
    b.engine.apply_batch(&own_entries(&a.engine)).unwrap();
    insert(&b, 2);
    let on_b = b.engine.get_collection("shop", "orders").unwrap();
    assert!(
        b.engine.witnessed_vector().unwrap().get(cell.origin()) < cell.hlc
            && b.engine
                .get(&on_b, &x)
                .unwrap()
                .is_some_and(|d| d.get("a").is_none() && d.get("b").is_some()),
        "premise: B holds Q's later entry of document 1 and lacks W's cell: {:?}",
        b.engine.get(&on_b, &x).unwrap()
    );
    assert!(holds(&b.engine, 2), "premise: B holds a write of its own to send (document 2)");
    let w_node = w.engine.node_id().to_string();

    fresh_pass(&b, node(0xBB)).await;
    fresh_pass(&b, node(0xBB)).await;

    assert_eq!(
        keeper.seen().len(),
        from_a.len(),
        "CLAIM: B sends nothing while it lacks W's cell: {:?}",
        keeper.seen()
    );
    let status = listed(&b, "wh_n2_22");
    let waiting = status["waitingOn"].as_array().cloned().unwrap_or_default();
    assert!(
        waiting.iter().any(|n| n["node"] == w_node.as_str()),
        "CLAIM: the status names W, the cell's writer, in `waitingOn`: {status}"
    );

    b.engine.apply_batch(&everything(&w.engine)).unwrap();
    fresh_pass(&b, node(0xBB)).await;
    fresh_pass(&b, node(0xBB)).await;

    assert!(
        keeper.applied_ids().contains(&"2".to_string()),
        "CLAIM: once B holds W's write it continues: the receiver applies document 2: {:?}",
        keeper.seen()
    );
    // Pair 1 sends a keeping receiver the entry's body (plan, section 10): the claim reads the stamps, and S2's render
    // (pair 2) adds the content claim beside it.
    let stamps: Vec<(u64, u64)> = keeper
        .applied
        .lock()
        .iter()
        .filter(|e| e["documentKey"]["_id"] == 1)
        .map(|e| cluster_time(&e["clusterTime"]))
        .collect();
    assert!(
        stamps.windows(2).all(|w| w[0] < w[1]),
        "CLAIM: the receiver never goes back: document 1's events are applied in stamp order, each once: {stamps:?}"
    );
    // S2's render (pair 2; 7o note rev 3, item 3): the content claim, beside the stamp claim, which stays.
    let after_a: Vec<Value> = keeper
        .applied
        .lock()
        .iter()
        .skip(applied_from_a)
        .filter(|e| e["documentKey"]["_id"] == 1)
        .cloned()
        .collect();
    assert!(!after_a.is_empty(), "CLAIM: B sent an event of document 1 (Q's later entry)");
    assert!(
        after_a.iter().all(|e| e["fullDocument"].get("a").is_some()),
        "CLAIM: the receiver never goes back: no later event of document 1 lacks W's cell: {after_a:#?}"
    );
}

/// An event's `clusterTime`, `wall.logical` (Hlc's Display), as a pair that orders as the stamp does. One that is
/// missing or does not parse fails here, as a premise, never as a quiet (0, 0).
fn cluster_time(text: &Value) -> (u64, u64) {
    let text = text.as_str().expect("premise: an applied event carries its clusterTime");
    let (wall, logical) = text.split_once('.').expect("premise: clusterTime is `wall.logical`");
    (
        wall.parse().expect("premise: clusterTime's wall is a number"),
        logical.parse().expect("premise: clusterTime's logical part is a number"),
    )
}

/// WH-22 (ii), the takeover where the WITNESSED vector is the one tested (draft 4, M4). W writes document 1; P, which
/// took it, replaces it later. A holds W's write and delivers it, so what was shown is W's write. B takes over.
///
/// **B's world is BUILT BY HAND; no sync batch gives it on this base.** B takes P's own entries and absorbs P's witnessed
/// vector (`absorb_witnessed`), which covers W's write, and W's write itself is never applied at B: the absorb stands in
/// for a batch that left W's insert out. A real batch does not leave it out: a peer window serves the entries kept as
/// never applied (kimmy-storage sync.rs:869), and K1 appends W's insert at B as a write that lost, marked, raising both
/// vectors (`keep_unapplied`). So "witnessed covers it and version does not" is reached here by hand alone. 7n keeps the
/// row, and its bug, under ST NR-7's doubt; the question is ST NR-7's and hardproblems' (writes refused as history).
///
/// PREMISES (of the hand-built world): A's request carried document 1's event, A holding W's write; B, which absorbed
/// P's witnessed vector and never applied W's write, has W's write covered by its witnessed vector and not by its
/// version vector; B holds the subscription and a write of its own to send (document 2). CLAIM: B serves: the next
/// wanted write, document 2, arrives and the receiver applies it.
#[tokio::test]
async fn a_takeover_tests_the_witnessed_vector_and_serves_over_a_superseded_write() {
    let (dw, dp, da, db) = (
        tempfile::tempdir().unwrap(),
        tempfile::tempdir().unwrap(),
        tempfile::tempdir().unwrap(),
        tempfile::tempdir().unwrap(),
    );
    let (w, p, a, b) = (state_for(&dw), state_for(&dp), state_for(&da), state_for(&db));
    insert(&w, 1);
    let written = stamp_of(&w.engine, kimmy_core::OpKind::Insert, 1);
    p.engine.apply_batch(&everything(&w.engine)).unwrap();
    later();
    let on_p = orders(&p);
    let x = kimmy_core::DocId::Int64(1);
    p.engine.replace(&on_p, &x, doc! { "_id": 1, "v": "p" }, false).unwrap();

    a.engine.apply_batch(&everything(&w.engine)).unwrap();
    let keeper = Arc::new(Keeper::default());
    let addr = serve(Arc::clone(&keeper)).await;
    register_keeping(&a, "wh_n2_22b", &format!("http://{addr}/hook"));
    fresh_pass(&a, node(0xAA)).await;
    let from_a = keeper.seen();
    assert!(
        from_a.iter().any(|s| ids_in(s).contains(&"1".to_string())),
        "premise: A's request carried document 1's event, W's write: {from_a:?}"
    );

    b.engine.apply_batch(&own_entries(&a.engine)).unwrap();
    // BUILT BY HAND: B takes P's own entries and absorbs P's witnessed vector, which covers W's write, and never
    // applies W's write. No sync batch on this base does so (a peer window serves marked entries, sync.rs:869; K1
    // appends W's insert as a loser, raising both vectors): ST NR-7's doubt, which 7n keeps.
    b.engine.apply_batch(&creation(&w.engine)).unwrap();
    b.engine.apply_batch(&own_entries(&p.engine)).unwrap();
    b.engine.absorb_witnessed(&p.engine.witnessed_vector().unwrap()).unwrap();
    let on_b = orders(&b);
    assert!(
        b.engine.get(&on_b, &x).unwrap().is_some_and(|d| d.get_str("v").is_ok_and(|v| v == "p")),
        "premise: B holds P's later write of document 1"
    );
    assert!(
        b.engine.witnessed_vector().unwrap().get(written.origin()) >= written.hlc
            && b.engine.version_vector().unwrap().get(written.origin()) < written.hlc,
        "premise: W's write is covered by B's witnessed vector and not by its version vector: witnessed {:?}, version {:?}, W's write {:?}",
        b.engine.witnessed_vector().unwrap().get(written.origin()),
        b.engine.version_vector().unwrap().get(written.origin()),
        written.hlc
    );
    insert(&b, 2);
    assert!(holds(&b.engine, 2), "premise: B holds a write of its own to send (document 2)");

    fresh_pass(&b, node(0xBB)).await;
    fresh_pass(&b, node(0xBB)).await;

    assert!(
        keeper.applied_ids().contains(&"2".to_string()),
        "CLAIM: B serves: the next wanted write, document 2, is applied: {:?}",
        keeper.seen()
    );
}

// -- WH-31 -------------------------------------------------------------------------------------------------------------------

/// Whether `event` is a `conflictResolved` report of document 1.
fn a_report_of_one(event: &Value) -> bool {
    event["operationType"] == "conflictResolved" && event["documentKey"]["_id"] == 1
}

/// The writes of a conflict at path `s` of document 1, in a `field` collection Q made: Q makes the document and P takes
/// it; P writes `s` a scalar, then Q, which has not seen it, writes `s` the value `at_s`, later, which wins. The writes
/// at `s` are replaces, so a subscription to `insert` and `conflictResolved` is sent no event of them. Answers (Q's,
/// P's) entries.
fn a_conflict_at_s(
    p: &kimmy_api::SharedState,
    q: &kimmy_api::SharedState,
    at_s: bson::Bson,
) -> (Vec<kimmy_core::OplogEntry>, Vec<kimmy_core::OplogEntry>) {
    let made = q
        .engine
        .create_collection_with_policy("shop", "orders", kimmy_core::MergePolicy::Field, None)
        .unwrap();
    let x = kimmy_core::DocId::Int64(1);
    q.engine.insert(&made, doc! { "_id": 1 }).unwrap();
    p.engine.apply_batch(&everything(&q.engine)).unwrap();
    later();
    p.engine.replace(&orders(p), &x, doc! { "_id": 1, "s": 5 }, false).unwrap();
    later();
    q.engine.replace(&made, &x, doc! { "_id": 1, "s": at_s }, false).unwrap();
    (own_entries(&q.engine), own_entries(&p.engine))
}

/// WH-31 (i) (draft 4, M1; ST NR-22): the winner joins H. In a `field` collection P's write at path `s` loses to Q's,
/// a number; R, which holds Q's write, INCREMENTS `s` (w, of R's origin, not the winner's stamp's): the register at
/// `s` stays Q's, its stamp the winner's, while the record's vector carries R (the manager's ruling of 2026-12-02,
/// 8:52 PM). A takes the document from R by a PAGE, w among it, and sends the `conflictResolved`; the receiver is sent
/// no document event of it. B, which holds the winner's stamp and lacks w (R is down), takes over.
/// PREMISES (the manager's ruling of 2026-12-02 on S3; the cure adds the read off the token ahead of the claims): before
/// the report the receiver was sent NOTHING that can add a term to H, no change event of any document and no other
/// report, so no term of H can cover w but the report's own; A's request carried the report, at path `s`, whose value
/// at A is Q's number with w's increment on it; the winner A reports at `s` is NOT w (its stamp is not of R's origin),
/// so the winner's stamp alone does not cover w; w reached A by a page (A's version vector does not cover it); B holds
/// the winner's stamp and lacks w, and holds a write of its own to send (document 2). CLAIMS: B waits: it sends nothing
/// while it lacks w, and its status names R in `waitingOn`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_takeover_after_a_report_waits_for_what_the_winner_was_shaped_by() {
    logs();
    let dirs: Vec<_> = (0..5).map(|_| tempfile::tempdir().unwrap()).collect();
    let (p, q, r, a, b) = (
        state_for(&dirs[0]),
        state_for(&dirs[1]),
        state_for(&dirs[2]),
        state_for(&dirs[3]),
        state_for(&dirs[4]),
    );
    let (of_q, of_p) = a_conflict_at_s(&p, &q, bson::Bson::Int32(7));
    let winner = of_q
        .iter()
        .filter(|e| e.doc_id == Some(kimmy_core::DocId::Int64(1)))
        .map(|e| e.stamp)
        .max()
        .expect("premise: Q's write");
    r.engine.apply_batch(&of_q).unwrap();
    later();
    let x = kimmy_core::DocId::Int64(1);
    // w: R increments `s`, a counter's write; the register under it stays Q's.
    let auth = kimmy_api::state::Auth(kimmy_auth::Principal::insecure_root());
    let by_id = kimmy_api::exec::WriteParams {
        filter: Some(serde_json::json!({ "_id": 1 })),
        ..Default::default()
    };
    let hour = std::time::Duration::from_secs(3600);
    let inc = serde_json::json!({ "$inc": { "s": 1 } });
    kimmy_api::limits::within_request_deadline_of(hour, hour, async {
        kimmy_api::exec::update(&r, &auth, "shop", "orders", &inc, by_id)
    })
    .await
    .unwrap()
    .expect("premise: R increments `s` (w)");
    let w_write = own_entries(&r.engine)
        .into_iter()
        .filter(|e| e.doc_id == Some(x.clone()))
        .map(|e| e.stamp)
        .max()
        .expect("premise: R's write w");
    r.engine.apply_batch(&of_p).unwrap();
    let on_q = q.engine.get_collection("shop", "orders").unwrap();
    by_pages(&a.engine, &r.engine, on_q.id);
    assert!(
        w_write.origin() != winner.origin()
            && a.engine.version_vector().unwrap().get(w_write.origin()) < w_write.hlc,
        "premise: w, not of the winner's origin, reached A by a page"
    );

    let keeper = Arc::new(Keeper::default());
    let addr = serve(Arc::clone(&keeper)).await;
    register_keeping_for(
        &a,
        "wh_n2_31",
        &format!("http://{addr}/hook"),
        &["insert", "conflictResolved"],
    );
    fresh_pass(&a, node(0xAA)).await;
    let from_a = keeper.seen();
    let received: Vec<Value> = from_a.iter().flat_map(events_of).collect();
    let report = received.iter().position(a_report_of_one).unwrap_or_else(|| {
        panic!("premise: A's request carried the report of document 1: {from_a:?}")
    });
    assert!(
        received[..report].is_empty(),
        "premise: before the report the receiver was sent nothing that can add a term to H (no change event of any \
         document, no other report), so no term of H can cover w: {:?}",
        &received[..report]
    );
    let held = a.engine.get(&orders(&a), &x).unwrap();
    assert!(
        received[report]["path"] == "s"
            && held
                .as_ref()
                .and_then(|d| d.get("s"))
                .and_then(|s| s.as_i32().map(i64::from).or_else(|| s.as_i64()))
                == Some(8),
        "premise: the report is at path `s`, whose value at A is Q's number, 7, with w's increment on it: {} \
         {held:?}",
        received[report]
    );
    let r_origin = r.engine.node_id().to_string();
    let reported = received[report]["winner"]["stamp"].as_str().unwrap_or_default();
    assert!(
        reported
            .split_once('-')
            .is_some_and(|(_, writer)| !writer.starts_with(&format!("{r_origin}-"))),
        "premise: the winner A reports at `s` is not w: its stamp is not of R's origin ({r_origin}): {}",
        received[report]
    );
    let carrying = from_a
        .iter()
        .find(|seen| events_of(seen).iter().any(a_report_of_one))
        .expect("premise: a request carried the report");
    let before = h_of(read_token(from_of(carrying).unwrap_or_default()).as_ref());
    assert!(
        before.get(w_write.origin()) < w_write.hlc,
        "premise (the cure, S3, read off the token): the H on the token sent before the report does not cover w: \
         {before:?}"
    );

    b.engine.apply_batch(&of_q).unwrap();
    b.engine.apply_batch(&own_entries(&a.engine)).unwrap();
    insert(&b, 2);
    assert!(
        b.engine.version_vector().unwrap().get(winner.origin()) >= winner.hlc
            && b.engine.witnessed_vector().unwrap().get(w_write.origin()) < w_write.hlc,
        "premise: B holds the winner's stamp and lacks w"
    );
    assert!(holds(&b.engine, 2), "premise: B holds a write of its own to send (document 2)");
    let r_node = r.engine.node_id().to_string();

    fresh_pass(&b, node(0xBB)).await;
    fresh_pass(&b, node(0xBB)).await;

    assert_eq!(
        keeper.seen().len(),
        from_a.len(),
        "CLAIM: B waits: it sends nothing while it lacks w: {:?}",
        keeper.seen()
    );
    let status = listed(&b, "wh_n2_31");
    let waiting = status["waitingOn"].as_array().cloned().unwrap_or_default();
    assert!(
        waiting.iter().any(|n| n["node"] == r_node.as_str()),
        "CLAIM: the status names R, w's writer, in `waitingOn`: {status}"
    );
}

/// WH-31 (ii) (draft 4, M1; draft 5's world; draft 7l and 7m, SHOULD 3): no record (`winner: null`). A's own report of
/// document 1 is minted while the document stands and delivered. D deletes the document; A takes the delete and its
/// tombstone is collected. The receiver is restored to the token it held before the report, so A sends the report
/// again, now with no record: `winner: null`, and H takes the no-record term, A's figure vector (its SERVABLE vector,
/// with its own origins lowered). B, which lacks D's delete (D is down), takes over.
/// PREMISES (the manager's ruling of 2026-12-02; the cure adds "H takes A's figure vector", read off the token, ahead of
/// the claims): the report was sent once with the document standing, and again with `winner: null`; D's delete is
/// covered by A's SERVABLE vector (`OPLOG_VERSIONS`, its version vector), not only witnessed; B holds the subscription
/// and lacks D's delete, and holds a write of its own to send (document 2). CLAIMS: B waits: it sends nothing while it
/// lacks the delete, and its status names D in `waitingOn`. B lacks P's and Q's writes of the conflict as well and
/// waits for them too, so only the claim that names D tells a dropped no-record term apart (the manager's N9 ruling of
/// 2026-12-02). A's first pass after the restore is refused `412`, naming the token it was restored to; its second
/// sends the report again from that token. The red's premise is the sender's output, true of both trees; the cure adds,
/// beside its token-read line, that the request carrying the report again was not answered `412` (the N9 ruling).
/// A writes document 3 right after the restore (the manager's C1 ruling), so its first pass has a wanted entry of its
/// own to send, and the `412` and the resend from the named token do not hang on D's loss entries arriving. A tells
/// those too: a loss entry is told as its record's event, whatever its origin (V6M2), so they carry the report of
/// document 1 with `winner: null`. Document 1's insert is delivered in its OWN pass, before the report's, and the token
/// the receiver is restored to is the one it held after that pass (the manager's ruling of 2026-12-02, 8:52 PM), so
/// A's requests after the restore carry no change event of document 1 (a premise) whose term could cover D's delete in
/// place of the report's.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_takeover_after_a_report_with_no_record_waits_for_what_the_sender_could_serve() {
    logs();
    let dirs: Vec<_> = (0..5).map(|_| tempfile::tempdir().unwrap()).collect();
    let (p, q, d, a, b) = (
        state_for(&dirs[0]),
        state_for(&dirs[1]),
        state_for(&dirs[2]),
        state_for(&dirs[3]),
        state_for(&dirs[4]),
    );
    let (of_q, of_p) = a_conflict_at_s(&p, &q, doc! { "y": 2 }.into());
    let keeper = Arc::new(Keeper::default());
    let addr = serve(Arc::clone(&keeper)).await;
    register_keeping_for(
        &a,
        "wh_n2_31b",
        &format!("http://{addr}/hook"),
        &["insert", "conflictResolved"],
    );
    a.engine.apply_batch(&creation(&q.engine)).unwrap();
    insert(&a, 0);
    fresh_pass(&a, node(0xAA)).await;
    let (insert_of_one, rest_of_q): (Vec<_>, Vec<_>) = of_q.iter().cloned().partition(|e| {
        e.kind == kimmy_core::OpKind::Insert && e.doc_id == Some(kimmy_core::DocId::Int64(1))
    });
    a.engine.apply_batch(&insert_of_one).unwrap();
    fresh_pass(&a, node(0xAA)).await; // document 1's insert, in a pass of its own
    let before_the_report = keeper.held();
    let applied_before = keeper.applied_ids().len();
    a.engine.apply_batch(&rest_of_q).unwrap();
    a.engine.apply_batch(&of_p).unwrap();
    fresh_pass(&a, node(0xAA)).await;
    let first = keeper.seen().len();
    assert!(
        keeper
            .seen()
            .iter()
            .flat_map(events_of)
            .any(|e| a_report_of_one(&e) && !e["winner"].is_null()),
        "premise: A's own report of document 1 was sent while the document stood: {:?}",
        keeper.seen()
    );

    d.engine.apply_batch(&creation(&q.engine)).unwrap();
    d.engine.apply_batch(&of_q).unwrap();
    d.engine.apply_batch(&of_p).unwrap();
    later();
    assert!(
        d.engine.delete(&orders(&d), &kimmy_core::DocId::Int64(1)).unwrap(),
        "premise: D deletes it"
    );
    let delete = stamp_of(&d.engine, kimmy_core::OpKind::Delete, 1);
    a.engine.apply_batch(&own_entries(&d.engine)).unwrap();
    a.engine
        .collect_garbage_at(
            delete.hlc.wall_ms + 1_000,
            kimmy_storage::RetentionPolicy::new(u64::MAX / 4, 0),
        )
        .unwrap();
    assert!(!holds(&a.engine, 1), "premise: the document is deleted at A");
    assert!(
        a.engine.version_vector().unwrap().get(delete.origin()) >= delete.hlc,
        "premise: D's delete is covered by A's SERVABLE vector, not only witnessed"
    );
    keeper.restore(before_the_report, applied_before);
    insert(&a, 3); // a wanted write of A's own: the first pass after the restore has it to send (C1)
    fresh_pass(&a, node(0xAA)).await; // refused 412, naming the token it was restored to
    fresh_pass(&a, node(0xAA)).await; // sent again from the named token
    let again: Vec<Value> = keeper.seen().iter().skip(first).flat_map(events_of).collect();
    assert!(
        again.iter().any(|e| a_report_of_one(e) && e["winner"].is_null()),
        "premise: A sent the report again, with no record: `winner: null`: {again:?}"
    );
    assert!(
        !again
            .iter()
            .any(|e| e["documentKey"]["_id"] == 1 && e["operationType"] != "conflictResolved"),
        "premise: the requests after the restore carry no change event of document 1: {again:?}"
    );
    let requests: Vec<Seen> = keeper.seen().into_iter().skip(first).collect();
    assert!(
        requests.iter().any(|seen| {
            seen.status != 412
                && events_of(seen).iter().any(|e| a_report_of_one(e) && e["winner"].is_null())
        }),
        "premise (the cure, N9): the request carrying the report again was not answered 412 (statuses {:?})",
        requests.iter().map(|seen| seen.status).collect::<Vec<_>>()
    );
    let h = h_of(read_token(&keeper.held().unwrap_or_default()).as_ref());
    let from_a = keeper.seen().len();

    b.engine.apply_batch(&creation(&q.engine)).unwrap();
    b.engine.apply_batch(&own_entries(&a.engine)).unwrap();
    insert(&b, 2);
    assert!(
        b.engine.witnessed_vector().unwrap().get(delete.origin()) < delete.hlc,
        "premise: B holds the subscription and lacks D's delete"
    );
    assert!(holds(&b.engine, 2), "premise: B holds a write of its own to send (document 2)");
    let d_node = d.engine.node_id().to_string();

    fresh_pass(&b, node(0xBB)).await;
    fresh_pass(&b, node(0xBB)).await;

    assert_eq!(
        keeper.seen().len(),
        from_a,
        "CLAIM: B waits: it sends nothing while it lacks the delete: {:?}",
        keeper.seen()
    );
    let status = listed(&b, "wh_n2_31b");
    let waiting = status["waitingOn"].as_array().cloned().unwrap_or_default();
    assert!(
        waiting.iter().any(|n| n["node"] == d_node.as_str()),
        "CLAIM: the status names D, the delete's writer, in `waitingOn`: {status}"
    );
    assert!(
        h.get(delete.origin()) >= delete.hlc,
        "premise (the cure, read off the token): H takes A's figure vector, which covers D's delete: {h:?}"
    );
}

// -- Unit WH, pair 1b: WH-27g, WH-27d, WH-43 (WH plan, draft 7n, 6.4 N2-D and 7.4) -----------------------------------------
//
// A member that first plans from a token it did not issue records the arrival boundary in its own progress record before
// it sends. For an entry of a `document` collection that arrived below it, the member reads the record it stores for that
// `_id`: where a document stands, the entry is sent only if its stamp is not below the record's; where none stands (a
// tombstone, or no record), every delete is sent and anything else is passed over. The writes of document 7 in each world
// arrive at the member that takes over before its takeover pass: below its boundary BY CONSTRUCTION, never read off the
// record. PREMISE of every row (7n, 6.4; fault 18): arrival positions are never reused. No retention pass here collects
// an oplog entry: where a world collects a tombstone, the row asserts `oplog_removed == 0`.

/// Document 7: the one each world writes and deletes.
const X: i64 = 7;

fn insert_x(state: &kimmy_api::SharedState) {
    state.engine.insert(&orders(state), doc! { "_id": X, "v": "inserted" }).unwrap();
}

fn delete_x(state: &kimmy_api::SharedState) {
    assert!(
        state.engine.delete(&orders(state), &kimmy_core::DocId::Int64(X)).unwrap(),
        "premise: the delete of document 7"
    );
}

/// The last entry `of` logged under its own origin of `kind`, for document `id`.
fn own_entry(of: &Engine, kind: kimmy_core::OpKind, id: i64) -> kimmy_core::OplogEntry {
    own_entries(of)
        .into_iter()
        .rev()
        .find(|e| e.kind == kind && e.doc_id == Some(kimmy_core::DocId::Int64(id)))
        .expect("premise: the write is logged")
}

/// Whether `events` carries the event of `entry`.
fn carries(events: &[Value], entry: &kimmy_core::OplogEntry) -> bool {
    let id = dispatch::event_id(entry);
    events.iter().any(|e| e["eventId"] == id.as_str())
}

/// WH-27g, a GUARD (WH plan, draft 7n, 7.4): one member that never lost delivery, and two updates of one document
/// between two of its passes. A never plans from a token it did not issue, so it takes no boundary and passes nothing
/// over. CLAIM: both updates arrive, in order. Green on the base, which passes nothing over; shown by its planted bug,
/// the pass-over anywhere in the window.
#[tokio::test]
async fn two_updates_between_two_passes_of_a_member_that_never_lost_delivery_both_arrive() {
    let dir = tempfile::tempdir().unwrap();
    let a = state_for(&dir);
    let keeper = Arc::new(Keeper::default());
    let addr = serve(Arc::clone(&keeper)).await;
    register_keeping(&a, "wh_n2_27g", &format!("http://{addr}/hook"));
    insert(&a, 1);
    fresh_pass(&a, node(0xAA)).await;
    assert_eq!(
        keeper.applied_ids(),
        vec!["1".to_string()],
        "premise: the first pass delivered document 1"
    );
    let one = kimmy_core::DocId::Int64(1);
    a.engine.replace(&orders(&a), &one, doc! { "_id": 1i64, "v": "first" }, false).unwrap();
    later();
    a.engine.replace(&orders(&a), &one, doc! { "_id": 1i64, "v": "second" }, false).unwrap();

    fresh_pass(&a, node(0xAA)).await;

    let updates: Vec<Value> = keeper
        .applied
        .lock()
        .iter()
        .filter(|e| e["documentKey"]["_id"] == 1 && e["operationType"] == "replace")
        .map(|e| e["fullDocument"]["v"].clone())
        .collect();
    assert_eq!(
        updates,
        vec![Value::from("first"), Value::from("second")],
        "CLAIM: both updates arrive, in order: {:?}",
        keeper.seen().iter().map(ids_in).collect::<Vec<_>>()
    );
}

/// The takeover WH-27d's legs share.
struct Below {
    _dirs: Vec<tempfile::TempDir>,
    keeper: Arc<Keeper>,
    /// The writer that made `shop.orders`.
    p: kimmy_api::SharedState,
    /// The member that takes over.
    b: kimmy_api::SharedState,
    /// The token the receiver held from A when B took over.
    a_token: String,
}

/// WH-27d's takeover. P makes `shop.orders` and writes document 1. A, where the subscription is registered for a keeping
/// receiver, takes them and delivers document 1, so the receiver holds A's token. Then P writes document 8, which stands
/// live (the request that carries it shows B served, whatever document 7's entries are judged: the tester's R1), and
/// `leg` writes document 7 on P and Q (Q a second writer); A never takes either. B takes everything P logged, then
/// everything Q logged, and A's own entries (the registration and A's progress record), so its next pass plans from
/// A's token, a token it did not issue; documents 8 and 7's writes arrived at B before that pass: below its boundary.
async fn a_takeover_below_whose_boundary(
    id: &str,
    leg: impl FnOnce(&kimmy_api::SharedState, &kimmy_api::SharedState),
) -> Below {
    let dirs: Vec<_> = (0..4).map(|_| tempfile::tempdir().unwrap()).collect();
    let (p, q, a, b) =
        (state_for(&dirs[0]), state_for(&dirs[1]), state_for(&dirs[2]), state_for(&dirs[3]));
    insert(&p, 1);
    let keeper = Arc::new(Keeper::default());
    let addr = serve(Arc::clone(&keeper)).await;
    register_keeping(&a, id, &format!("http://{addr}/hook"));
    replicate(&a, &p);
    fresh_pass(&a, node(0xAA)).await;
    assert_eq!(keeper.applied_ids(), vec!["1".to_string()], "premise: A delivered document 1");
    let a_token = keeper.held().expect("premise: the receiver holds A's token");
    insert(&p, 8);
    leg(&p, &q);
    replicate(&b, &p);
    replicate(&b, &q);
    b.engine.apply_batch(&own_entries(&a.engine)).unwrap();
    Below { _dirs: dirs, keeper, p, b, a_token }
}

/// B's takeover in WH-27d, and the witness. B runs two passes. PREMISE: B took over from A's token and served (its first
/// request is from A's token, and a request carrying document 8 was accepted), on the wire. Then B writes document 2 and runs two more. Returns
/// what the receiver applied of document 7, and the next body it applied after B wrote document 2.
async fn the_takeover_and_the_witness(below: &Below) -> (Vec<Value>, Option<Value>) {
    let at = below.keeper.seen().len();
    for _ in 0..2 {
        fresh_pass(&below.b, node(0xBB)).await;
    }
    let from_b: Vec<Seen> = below.keeper.seen().into_iter().skip(at).collect();
    assert!(
        from_b.first().and_then(from_of) == Some(below.a_token.as_str())
            && from_b
                .iter()
                .any(|seen| seen.status == 200 && ids_in(seen).contains(&"8".to_string())),
        "premise: B took over from A's token and served: a request carrying document 8 was accepted: {:?}",
        from_b.iter().map(|seen| (seen.status, ids_in(seen))).collect::<Vec<_>>()
    );
    insert(&below.b, 2);
    let before = below.keeper.applied.lock().len();
    for _ in 0..2 {
        fresh_pass(&below.b, node(0xBB)).await;
    }
    let applied = below.keeper.applied.lock().clone();
    let of_x = applied.iter().filter(|e| e["documentKey"]["_id"] == X).cloned().collect();
    (of_x, applied.get(before).cloned())
}

/// WH-27d (i) (WH plan, draft 7n, 7.4): below the boundary, under a NEWER STORED TOMBSTONE. P inserts document 7; Q
/// takes it; P deletes it (the older delete); then Q deletes it (the newer). B stores Q's tombstone, and P's insert and
/// P's delete arrived below its boundary. CLAIMS, the guard half first: the older delete IS applied; then the red half:
/// no entry of document 7 that is not a delete is applied; and, the witness, document 2 is the next body applied after
/// B writes it.
#[tokio::test]
async fn below_the_boundary_under_a_newer_tombstone_the_older_delete_is_sent_and_the_insert_is_not()
{
    let below = a_takeover_below_whose_boundary("wh_n2_27d_i", |p, q| {
        insert_x(p);
        replicate(q, p);
        delete_x(p);
        later();
        delete_x(q);
    })
    .await;
    let older = own_entry(&below.p.engine, kimmy_core::OpKind::Delete, X);
    let newer = stamp_of(&below.b.engine, kimmy_core::OpKind::Delete, X);
    assert!(
        older.stamp < newer && !holds(&below.b.engine, X),
        "premise: B stores a tombstone of document 7 newer than P's delete"
    );

    let (of_x, next) = the_takeover_and_the_witness(&below).await;

    assert!(
        carries(&of_x, &older),
        "CLAIM (the guard half): the older delete, under the newer tombstone, is applied: {of_x:?}"
    );
    assert!(
        of_x.iter().all(|e| e["operationType"] == "delete"),
        "CLAIM: no entry of document 7 that is not a delete is applied: {of_x:?}"
    );
    assert_eq!(
        next.map(|e| e["documentKey"]["_id"].clone()),
        Some(Value::from(2)),
        "CLAIM: the next body applied after B writes document 2 is document 2's (the witness)"
    );
}

/// WH-27d (ii) (WH plan, draft 7n, 7.4): below the boundary, where NO RECORD stands. P inserts document 7 and deletes
/// it. B takes both, then, before its takeover pass, runs the retention pass WH-43 (ii) runs (the manager's ruling 3):
/// tombstones kept for no time, the oplog for ever, at the delete's wall time plus a second. PREMISES: it removed one
/// tombstone, the only one B holds, and no oplog entry (so no record of document 7 stands at B, and no arrival position
/// was removed or reused). CLAIMS, the guard half first: the delete IS applied; then the red half: the insert is NOT
/// applied; and, the witness, document 2 is the next body applied after B writes it.
#[tokio::test]
async fn below_the_boundary_where_no_record_stands_the_delete_is_sent_and_the_insert_is_not() {
    let below = a_takeover_below_whose_boundary("wh_n2_27d_ii", |p, _| {
        insert_x(p);
        delete_x(p);
    })
    .await;
    let delete = own_entry(&below.p.engine, kimmy_core::OpKind::Delete, X);
    let collected = below
        .b
        .engine
        .collect_garbage_at(
            delete.stamp.hlc.wall_ms + 1_000,
            kimmy_storage::RetentionPolicy::new(u64::MAX / 4, 0),
        )
        .unwrap();
    assert!(
        collected.oplog_removed == 0 && collected.tombstones_removed == 1,
        "premise: B's retention pass removed its one tombstone and no oplog entry: {collected:?}"
    );

    let (of_x, next) = the_takeover_and_the_witness(&below).await;

    assert!(
        carries(&of_x, &delete),
        "CLAIM (the guard half): the delete, where no record stands, is applied: {of_x:?}"
    );
    assert!(
        !of_x.iter().any(|e| e["operationType"] == "insert"),
        "CLAIM: the insert, where no record stands, is not applied: {of_x:?}"
    );
    assert_eq!(
        next.map(|e| e["documentKey"]["_id"].clone()),
        Some(Value::from(2)),
        "CLAIM: the next body applied after B writes document 2 is document 2's (the witness)"
    );
}

/// WH-27d (iii) (WH plan, draft 7n, 7.4; ST's NR-24 for a webhook): below the boundary, under a newer LIVE document. P
/// inserts document 7; Q takes it; P deletes it (the older delete); then Q writes it again, newer. B takes P's writes
/// first, then Q's: it logged the delete, then the newer write, and a live document 7 stands. CLAIM: the older delete is
/// NOT applied; and, the witness, document 2 is the next body applied after B writes it.
#[tokio::test]
async fn below_the_boundary_under_a_newer_live_document_the_older_delete_is_not_sent() {
    let below = a_takeover_below_whose_boundary("wh_n2_27d_iii", |p, q| {
        insert_x(p);
        replicate(q, p);
        delete_x(p);
        later();
        q.engine
            .replace(
                &orders(q),
                &kimmy_core::DocId::Int64(X),
                doc! { "_id": X, "v": "newer" },
                false,
            )
            .unwrap();
    })
    .await;
    let older = own_entry(&below.p.engine, kimmy_core::OpKind::Delete, X);
    assert!(holds(&below.b.engine, X), "premise: a newer live document 7 stands at B");

    let (of_x, next) = the_takeover_and_the_witness(&below).await;

    assert!(
        !carries(&of_x, &older),
        "CLAIM: the older delete, under a newer live document, is not applied: {of_x:?}"
    );
    assert_eq!(
        next.map(|e| e["documentKey"]["_id"].clone()),
        Some(Value::from(2)),
        "CLAIM: the next body applied after B writes document 2 is document 2's (the witness)"
    );
}

/// WH-43 (i), a GUARD (WH plan, draft 7n, 7.4; ST's NR-25 for a webhook; HP part 3, 3.2's world through a takeover).
/// P delivers document 1 to a keeping receiver. Below its boundary A holds a tombstone t of document 7 that came with no
/// entry, and sends a delete d OLDER than t, which the receiver accepts; B takes over right after, holding d and
/// lacking t's writer T. How: P writes 64 inserts, then document 7, then deletes it (d); T, which took document 7,
/// deletes it later (t). A takes everything P logged, so it takes over from P's token, and its batch is cut short with
/// document 7's writes left for its next pass; then A takes t by a page (after the takeover: a span held only as state
/// above P's token would refuse it); its next pass, from its own token, sends d. B takes P's entries and A's own, and
/// writes document 2 of its own. BEFORE THE CLAIMS, a wire fact: no event the receiver was sent carries a stamp of T.
/// CLAIMS: B WAITS: it sends nothing while it lacks t, and its status names T in `waitingOn`; once B holds t it serves,
/// and the receiver is not shown document 7 again: the next body applied with a document is document 2's (the witness).
/// AFTER THE CLAIMS, the guard: the H on A's last token covers t.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_delete_sent_under_a_newer_tombstone_makes_the_taker_over_wait_for_its_writer() {
    let dirs: Vec<_> = (0..4).map(|_| tempfile::tempdir().unwrap()).collect();
    let (p, t, a, b) =
        (state_for(&dirs[0]), state_for(&dirs[1]), state_for(&dirs[2]), state_for(&dirs[3]));
    let keeper = Arc::new(Keeper::default());
    let addr = serve(Arc::clone(&keeper)).await;
    register_keeping(&p, "wh_n2_43i", &format!("http://{addr}/hook"));
    insert(&p, 1);
    fresh_pass(&p, node(0xAA)).await;
    let p_token = keeper.held().expect("premise: P delivered document 1");
    for id in 100..164 {
        insert(&p, id);
    }
    insert_x(&p);
    replicate(&t, &p);
    delete_x(&p);
    later();
    delete_x(&t);
    let (d, tomb) = (
        own_entry(&p.engine, kimmy_core::OpKind::Delete, X),
        own_entry(&t.engine, kimmy_core::OpKind::Delete, X),
    );
    assert!(d.stamp < tomb.stamp, "premise: P's delete d is older than T's, t");

    replicate(&a, &p);
    let at = keeper.seen().len();
    fresh_pass(&a, node(0xA1)).await;
    let first: Vec<Seen> = keeper.seen().into_iter().skip(at).collect();
    assert!(
        first.len() == 1
            && from_of(&first[0]) == Some(p_token.as_str())
            && first[0].status == 200
            && !ids_in(&first[0]).contains(&X.to_string()),
        "premise: A took over from P's token, the receiver accepted, and the cut left document 7: {:?}",
        first.iter().map(|seen| (seen.status, ids_in(seen).len())).collect::<Vec<_>>()
    );
    by_pages(&a.engine, &t.engine, orders(&p).id);
    let at = keeper.seen().len();
    fresh_pass(&a, node(0xA1)).await;
    let second: Vec<Seen> = keeper.seen().into_iter().skip(at).collect();
    assert!(
        second.iter().any(|seen| seen.status == 200 && carries(&events_of(seen), &d)),
        "premise: A sent d, under t, and the receiver accepted it: {:?}",
        second.iter().map(|seen| (seen.status, ids_in(seen))).collect::<Vec<_>>()
    );
    let a_last = keeper.held().unwrap_or_default();

    replicate(&b, &p);
    b.engine.apply_batch(&own_entries(&a.engine)).unwrap();
    insert(&b, 2);
    let witnessed = b.engine.witnessed_vector().unwrap();
    assert!(
        witnessed.get(d.stamp.origin()) >= d.stamp.hlc
            && witnessed.get(tomb.stamp.origin()) < tomb.stamp.hlc,
        "premise: B holds d and lacks t's writer"
    );
    let of_t = own_entries(&t.engine);
    assert!(
        !of_t.iter().any(|entry| keeper.seen().iter().any(|seen| carries(&events_of(seen), entry))),
        "premise (a wire fact): no event the receiver was sent carries a stamp of T"
    );
    let t_node = t.engine.node_id().to_string();
    let from_a = keeper.seen().len();

    fresh_pass(&b, node(0xBB)).await;
    fresh_pass(&b, node(0xBB)).await;

    assert_eq!(
        keeper.seen().len(),
        from_a,
        "CLAIM: B waits: it sends nothing while it lacks t: {:?}",
        keeper.seen().iter().skip(from_a).map(ids_in).collect::<Vec<_>>()
    );
    let status = listed(&b, "wh_n2_43i");
    let waiting = status["waitingOn"].as_array().cloned().unwrap_or_default();
    assert!(
        waiting.iter().any(|n| n["node"] == t_node.as_str()),
        "CLAIM: the status names T, t's writer, in `waitingOn`: {status}"
    );
    b.engine.apply_batch(&own_entries(&t.engine)).unwrap();
    let before = keeper.applied.lock().len();
    fresh_pass(&b, node(0xBB)).await;
    fresh_pass(&b, node(0xBB)).await;
    let shown: Vec<Value> = keeper
        .applied
        .lock()
        .iter()
        .skip(before)
        .filter(|e| e.get("fullDocument").is_some())
        .cloned()
        .collect();
    assert_eq!(
        shown.first().map(|e| e["documentKey"]["_id"].clone()),
        Some(Value::from(2)),
        "CLAIM: once B holds t it serves, and document 7 is not shown again: the next body applied is document 2's: \
         {shown:?}"
    );
    let h = h_of(read_token(&a_last).as_ref());
    assert!(
        h.get(tomb.stamp.origin()) >= tomb.stamp.hlc,
        "guard (after the claims): the H on A's last token covers t: {h:?}"
    );
}

/// WH-43 (ii), a GUARD (WH plan, draft 7n, 7.4, drafts 7l and 7m; the trace in the coder's plan draft 2, confirmed): A
/// sends a delete where it holds NO RECORD; B holds that delete and lacks a write that A's SERVABLE vector covers (the
/// figure vector, `figure_vector_in`) and the delete's own stamp does not. Q makes `shop.orders` and document 7, then
/// deletes it (d). E writes W in `shop.other`, which the subscription does not watch. A, where the subscription is
/// registered, takes Q's creation, writes document 0 and delivers it; then takes Q's writes and E's, and runs one
/// retention pass at d's wall time plus a second, tombstones kept for no time and the oplog for ever. PREMISES: it
/// removed one tombstone, the only one A holds, and no oplog entry (so no record of document 7 stands at A, and no
/// arrival position was removed or reused); A's servable vector covers W. A's next pass, from its own token, sends d.
/// B takes Q's writes and A's own, and writes document 2 of its own; it lacks W. BEFORE THE CLAIMS, wire facts: no event
/// the receiver was sent carries a stamp of E. CLAIMS: B WAITS: it sends nothing while it lacks W, and its status names
/// E in `waitingOn`; once B holds W, document 2 is the next body applied (the witness). AFTER THE CLAIMS, the guard: the
/// H on A's last token covers W.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_delete_sent_where_no_record_stands_makes_the_taker_over_wait_for_what_the_sender_could_serve()
 {
    let dirs: Vec<_> = (0..4).map(|_| tempfile::tempdir().unwrap()).collect();
    let (q, e, a, b) =
        (state_for(&dirs[0]), state_for(&dirs[1]), state_for(&dirs[2]), state_for(&dirs[3]));
    let keeper = Arc::new(Keeper::default());
    let addr = serve(Arc::clone(&keeper)).await;
    register_keeping(&a, "wh_n2_43ii", &format!("http://{addr}/hook"));
    insert_x(&q);
    a.engine.apply_batch(&creation(&q.engine)).unwrap();
    insert(&a, 0);
    fresh_pass(&a, node(0xAA)).await;
    assert_eq!(keeper.applied_ids(), vec!["0".to_string()], "premise: A delivered document 0");
    delete_x(&q);
    let other = e.engine.create_collection("shop", "other").unwrap();
    e.engine.insert(&other, doc! { "_id": 1i64 }).unwrap();
    let (d, w) = (
        own_entry(&q.engine, kimmy_core::OpKind::Delete, X),
        own_entry(&e.engine, kimmy_core::OpKind::Insert, 1),
    );
    replicate(&a, &q);
    replicate(&a, &e);
    let collected = a
        .engine
        .collect_garbage_at(
            d.stamp.hlc.wall_ms + 1_000,
            kimmy_storage::RetentionPolicy::new(u64::MAX / 4, 0),
        )
        .unwrap();
    assert!(
        collected.oplog_removed == 0 && collected.tombstones_removed == 1,
        "premise: A's retention pass removed its one tombstone and no oplog entry: {collected:?}"
    );
    assert!(
        a.engine.version_vector().unwrap().get(w.stamp.origin()) >= w.stamp.hlc,
        "premise: A's SERVABLE vector covers W"
    );
    let at = keeper.seen().len();
    fresh_pass(&a, node(0xAA)).await;
    assert!(
        keeper
            .seen()
            .iter()
            .skip(at)
            .any(|seen| seen.status == 200 && carries(&events_of(seen), &d)),
        "premise: A sent d, where it holds no record, and the receiver accepted it"
    );
    let a_last = keeper.held().unwrap_or_default();

    b.engine.apply_batch(&creation(&q.engine)).unwrap();
    b.engine.apply_batch(&own_entries(&q.engine)).unwrap();
    b.engine.apply_batch(&own_entries(&a.engine)).unwrap();
    insert(&b, 2);
    let witnessed = b.engine.witnessed_vector().unwrap();
    assert!(
        witnessed.get(d.stamp.origin()) >= d.stamp.hlc
            && witnessed.get(w.stamp.origin()) < w.stamp.hlc,
        "premise: B holds d and lacks W"
    );
    let of_e = own_entries(&e.engine);
    assert!(
        !of_e.iter().any(|entry| keeper.seen().iter().any(|seen| carries(&events_of(seen), entry))),
        "premise (a wire fact): no event the receiver was sent carries a stamp of E; W's collection is not watched"
    );
    let e_node = e.engine.node_id().to_string();
    let from_a = keeper.seen().len();

    fresh_pass(&b, node(0xBB)).await;
    fresh_pass(&b, node(0xBB)).await;

    assert_eq!(
        keeper.seen().len(),
        from_a,
        "CLAIM: B waits: it sends nothing while it lacks W: {:?}",
        keeper.seen().iter().skip(from_a).map(ids_in).collect::<Vec<_>>()
    );
    let status = listed(&b, "wh_n2_43ii");
    let waiting = status["waitingOn"].as_array().cloned().unwrap_or_default();
    assert!(
        waiting.iter().any(|n| n["node"] == e_node.as_str()),
        "CLAIM: the status names E, W's writer, in `waitingOn`: {status}"
    );
    b.engine.apply_batch(&everything(&e.engine)).unwrap();
    let before = keeper.applied.lock().len();
    fresh_pass(&b, node(0xBB)).await;
    fresh_pass(&b, node(0xBB)).await;
    assert_eq!(
        keeper.applied.lock().get(before).map(|e| e["documentKey"]["_id"].clone()),
        Some(Value::from(2)),
        "CLAIM: once B holds W, document 2 is the next body applied (the witness): {:?}",
        keeper.seen().iter().skip(from_a).map(ids_in).collect::<Vec<_>>()
    );
    let h = h_of(read_token(&a_last).as_ref());
    assert!(
        h.get(w.stamp.origin()) >= w.stamp.hlc,
        "guard (after the claims): the H on A's last token covers W: {h:?}"
    );
}

// -- Unit WH, pair 1c, step 1c-2: E1 and E3's first test ---------------------------------------------------------------
//
// No member stops a subscription for retention (E1). Where, at some origin, retention's record capped at the cap is
// above the position planned from, the member tells the receiver to read again (E3): a keeping receiver ONE conditional
// `invalidate`, `EventsNotRetained`, from the token it holds; a receiver with no token one bare `invalidate`. Delivery
// then goes on.

/// A retention pass on `state`, by hand, now: it removes every entry older than now except the newest (gc.rs :221).
fn retention_now(state: &kimmy_api::SharedState) {
    later();
    state
        .engine
        .collect_garbage_at(
            kimmy_storage::physical_now_ms(),
            kimmy_storage::RetentionPolicy::new(0, 86_400),
        )
        .unwrap();
}

/// Whether the registry holds subscription `id` ACTIVE (E1): present. Since unit WH 1d no subscription has a stopped
/// state, so a stop could only be a delete; presence is what one breaks.
fn active(state: &kimmy_api::SharedState, id: &str) -> bool {
    let meta = state.engine.get_collection("__kimmy", "__webhooks").expect("premise: the registry");
    state.engine.get(&meta, &kimmy_core::DocId::String(id.to_string())).unwrap().is_some()
}

/// How many read-agains (`EventsNotRetained`) the receiver applied.
fn read_agains_applied(keeper: &Keeper) -> usize {
    keeper.applied.lock().iter().filter(|e| is_read_again(e)).count()
}

/// How many `invalidate` events of any reason the receiver applied.
fn invalidates_applied(keeper: &Keeper) -> usize {
    keeper.applied.lock().iter().filter(|e| e["operationType"] == "invalidate").count()
}

/// Whether `seen` carried ONE event, a read-again (`EventsNotRetained`), alone.
fn a_read_again_alone(seen: &Seen) -> bool {
    let events = events_of(seen);
    events.len() == 1 && is_read_again(&events[0])
}

/// The delivered vector of `token`, decoded (empty: no token).
fn delivered_of(token: &str) -> kimmy_core::VersionVector {
    read_token(token).and_then(|t| t.issued).map(|i| i.delivered).unwrap_or_default()
}

/// The member that issued `token`.
fn issuer_of(token: &str) -> Option<kimmy_core::Origin> {
    read_token(token).and_then(|t| t.issued).map(|i| i.by)
}

/// Register a subscription with NO `receiverToken` under `id`, for the document operations.
fn register_tokenless(state: &kimmy_api::SharedState, id: &str, url: &str) {
    let meta = state
        .engine
        .create_system_collection("__kimmy", "__webhooks")
        .unwrap_or_else(|_| state.engine.get_collection("__kimmy", "__webhooks").unwrap());
    state
        .engine
        .insert(
            &meta,
            doc! {
                "_id": id,
                "database": "shop",
                "collection": "orders",
                "url": url.to_string(),
                "operations": Vec::<String>::new(),
                "secret": HOOK_SECRET,
                "receiverToken": false,
                "createdBy": "root",
                "createdMs": 1i64,
            },
        )
        .unwrap();
}

/// `of`'s entry of document `id`'s insert, alone.
fn the_insert(of: &Engine, id: i64) -> Vec<kimmy_core::OplogEntry> {
    let stamp = stamp_of(of, kimmy_core::OpKind::Insert, id);
    everything(of).into_iter().filter(|e| e.stamp == stamp).collect()
}

/// The world WH-35 (a) and (b) share, an OWN token (7n :1217): A delivers document 1 to a keeping receiver, which then
/// holds T1; A writes 2 and then 3; a retention pass removes every entry older than now but 3. The receiver's next
/// answers are `then`. PREMISES: 2 is removed and 3 held, so A holds an entry above the place; retention's record at
/// A's origin is above T1's, so A has collected past the token the receiver holds; A holds H (one member: everything
/// it showed is its own).
struct CollectedPast {
    _dir: tempfile::TempDir,
    state: kimmy_api::SharedState,
    keeper: Arc<Keeper>,
    t1: String,
}

async fn collected_past_its_own_token(id: &str, then: &[Answer]) -> CollectedPast {
    let dir = tempfile::tempdir().unwrap();
    let state = state_for(&dir);
    let keeper = Arc::new(Keeper::default());
    let addr = serve(Arc::clone(&keeper)).await;
    register_keeping(&state, id, &format!("http://{addr}/hook"));
    insert(&state, 1);
    fresh_pass(&state, node(0xAA)).await;
    let t1 = keeper.held().expect("premise: 1 is delivered, and the receiver holds T1");
    assert_eq!(keeper.applied_ids(), vec!["1".to_string()], "premise: 1 is applied");
    later();
    insert(&state, 2);
    later();
    insert(&state, 3);
    let (two, three) = (
        stamp_of(&state.engine, kimmy_core::OpKind::Insert, 2),
        stamp_of(&state.engine, kimmy_core::OpKind::Insert, 3),
    );
    retention_now(&state);
    assert!(
        !state.engine.has_oplog_entry(&two).unwrap()
            && state.engine.has_oplog_entry(&three).unwrap(),
        "premise: retention removed 2 and kept 3"
    );
    let own = state.engine.origin();
    assert_eq!(issuer_of(&t1), Some(own), "premise: T1 is A's own token");
    assert!(
        state.engine.oplog_collected().unwrap().get(own) > delivered_of(&t1).get(own),
        "premise: retention's record at A is above T1's: A has collected past the token the receiver holds"
    );
    assert!(
        state.engine.witnessed_vector().unwrap().covers(&h_of(read_token(&t1).as_ref())),
        "premise: A holds T1's H"
    );
    keeper.script.lock().extend(then.iter().copied());
    CollectedPast { _dir: dir, state, keeper, t1 }
}

/// WH-35 (a), OWN token (7n :1217): [`collected_past_its_own_token`]. CLAIMS: (1) the receiver applies ONE `invalidate`,
/// `EventsNotRetained`; (2) then the next wanted write (document 4) is the next body, and it is applied; (3) the
/// subscription is active.
#[tokio::test]
async fn a_member_collected_past_its_own_token_tells_the_receiver_to_read_again_and_goes_on() {
    let id = "wh_n2_35a";
    let world = collected_past_its_own_token(id, &[]).await;
    let (state, keeper) = (&world.state, &world.keeper);

    fresh_pass(state, node(0xAA)).await;
    fresh_pass(state, node(0xAA)).await;

    assert_eq!(
        read_agains_applied(keeper),
        1,
        "CLAIM: the receiver applies ONE `invalidate`, `EventsNotRetained`: {:?}",
        keeper.seen()
    );
    insert(state, 4);
    fresh_pass(state, node(0xAA)).await;
    fresh_pass(state, node(0xAA)).await;
    let seen = keeper.seen();
    let told =
        seen.iter().position(|s| s.status == 200 && a_read_again_alone(s)).unwrap_or(seen.len());
    let next = seen.get(told + 1);
    assert!(
        next.is_some_and(|s| ids_in(s).first().map(String::as_str) == Some("4") && s.status == 200),
        "CLAIM: then the next wanted write (4) is the next body, and it is applied: {:?}",
        seen.iter().map(|s| (s.status, ids_in(s))).collect::<Vec<_>>()
    );
    assert!(active(state, id), "CLAIM: the subscription is active");
}

/// WH-35 (b), the receiver UNREACHABLE (7n :1217): [`collected_past_its_own_token`], and the receiver's next two
/// requests get no answer at all, and then a `412` with no `X-Kimmy-Token`. CLAIMS: (1) the subscription is active;
/// (2) the member sent twice: no answer, then a `412` with no token; (3) its listing says why, in `unreachable`
/// (`{ since, lastAnswer, owes }`, Q6); (3b) it owes what the delivery that failed carried: no change event, and E3's
/// read-again (`{ events: 0, readAgain: "EventsNotRetained" }`); (4) when the receiver answers again, it is sent THAT
/// `invalidate`: the first request it answers is the read-again, alone, from T1, and it is applied; (5) it applies ONE.
#[tokio::test]
async fn an_unreachable_receiver_leaves_the_subscription_active_and_is_sent_that_invalidate_when_it_answers()
 {
    let id = "wh_n2_35b";
    let world = collected_past_its_own_token(id, &[Answer::Silent, Answer::Bare412]).await;
    let (state, keeper) = (&world.state, &world.keeper);
    let before = keeper.seen().len();

    fresh_pass(state, node(0xAA)).await; // no answer
    fresh_pass(state, node(0xAA)).await; // a 412 with no token

    assert!(active(state, id), "CLAIM: the subscription is active");
    let unanswered: Vec<Seen> = keeper.seen().into_iter().skip(before).collect();
    assert!(
        unanswered.len() == 2
            && unanswered[0].status == 0
            && unanswered[1].status == 412
            && unanswered[1].token.is_none(),
        "CLAIM: the member sent twice: no answer, then a 412 with no token: {unanswered:?}"
    );
    let status = listed(state, id);
    let why = &status["unreachable"];
    assert!(
        why.is_object()
            && why.get("since").is_some()
            && why.get("lastAnswer").is_some()
            && why.get("owes").is_some(),
        "CLAIM: the listing says why, in `unreachable` ({{ since, lastAnswer, owes }}): {status}"
    );
    assert_eq!(
        why["owes"],
        serde_json::json!({ "events": 0, "readAgain": "EventsNotRetained" }),
        "CLAIM: it owes what the delivery that failed carried: no change event, and E3's read-again: {status}"
    );

    fresh_pass(state, node(0xAA)).await;

    let answered = keeper.seen().get(before + 2).cloned();
    assert!(
        answered.as_ref().is_some_and(|s| a_read_again_alone(s)
            && from_of(s) == Some(world.t1.as_str())
            && s.status == 200),
        "CLAIM: when the receiver answers again it is sent THAT `invalidate`, from T1, and applies it: {answered:?}"
    );
    assert_eq!(read_agains_applied(keeper), 1, "CLAIM: it applies ONE: {:?}", keeper.seen());
}

/// WH-35 (f), a RED row (unit WH 1c-2; the tester's cure review, NOTE 2, as the manager ruled): a keeping receiver that
/// holds NO token while change events are owed, UNREACHABLE. The member delivers document 1 (T1); the receiver forgets
/// everything; the member's send of 2 from T1 is refused `412` naming `none`, so it believes the receiver holds none at
/// T1's place (`lost()`). It writes 3, and its next request gets no answer. CLAIMS: (1) that request is ONE envelope:
/// the `invalidate`, reason `StateApplied`, FIRST, then 2 and 3, `from` empty; (2) the listing owes what it carried:
/// `{ events: 2, readAgain: "StateApplied" }`; (3) the subscription is active; then, once the receiver answers, (4) the
/// listing has no `unreachable`; (5) delivery goes on: 2 and 3 are applied, and then 4.
#[tokio::test]
async fn an_unreachable_receiver_that_holds_no_token_is_owed_the_read_again_that_leads_its_events()
{
    let id = "wh_n2_35f";
    let dir = tempfile::tempdir().unwrap();
    let state = state_for(&dir);
    let keeper = Arc::new(Keeper::default());
    let addr = serve(Arc::clone(&keeper)).await;
    register_keeping(&state, id, &format!("http://{addr}/hook"));
    insert(&state, 1);
    fresh_pass(&state, node(0xAA)).await;
    assert!(
        keeper.applied_ids() == vec!["1".to_string()] && keeper.held().is_some(),
        "premise: 1 is applied, and the receiver holds T1: {:?}",
        keeper.seen()
    );
    keeper.forget();
    insert(&state, 2);
    let at = keeper.seen().len();
    fresh_pass(&state, node(0xAA)).await;
    assert!(
        keeper
            .seen()
            .get(at)
            .is_some_and(|s| s.status == 412 && s.token.as_deref() == Some("none")),
        "premise: the receiver answered `412` naming `none`: {:?}",
        keeper.seen().get(at..)
    );
    insert(&state, 3);
    keeper.script.lock().push_back(Answer::Silent);
    let at = keeper.seen().len();

    fresh_pass(&state, node(0xAA)).await; // no answer

    let unanswered = keeper.seen().get(at).cloned();
    assert!(
        unanswered.as_ref().is_some_and(|s| {
            let events = events_of(s);
            s.status == 0
                && from_of(s) == Some("")
                && events.first().is_some_and(|e| {
                    e["operationType"] == "invalidate" && e["reason"] == "StateApplied"
                })
                && ids_in(s)[1..] == ["2".to_string(), "3".to_string()]
        }),
        "CLAIM: the unanswered request is ONE envelope: the `invalidate`, `StateApplied`, first, then 2 and 3, from \
         empty: {unanswered:?}"
    );
    let status = listed(&state, id);
    assert_eq!(
        status["unreachable"]["owes"],
        serde_json::json!({ "events": 2, "readAgain": "StateApplied" }),
        "CLAIM: it owes what the delivery that failed carried: 2 change events, and the read-again that leads them: \
         {status}"
    );
    assert!(active(&state, id), "CLAIM: the subscription is active");

    fresh_pass(&state, node(0xAA)).await; // answered

    let status = listed(&state, id);
    assert!(
        status.get("unreachable").is_none(),
        "CLAIM: once the receiver answers, the listing has no `unreachable`: {status}"
    );
    insert(&state, 4);
    fresh_pass(&state, node(0xAA)).await;
    let applied: Vec<String> =
        keeper.applied_ids().into_iter().filter(|i| i.as_str() != "null").collect();
    assert_eq!(
        applied,
        ["1", "2", "3", "4"].map(String::from).to_vec(),
        "CLAIM: delivery goes on: 2 and 3 are applied, and then 4: {:?}",
        keeper.seen()
    );
}

/// Unit WH 1d, G7 (tracker v10 item 11, the owes NIT): a receiver that answers `412` naming `none` has named the token
/// it holds, so it is reachable and `unreachable` goes. A keeping receiver applies document 1 (T1); the member's send
/// of 2 gets no answer. The receiver then forgets everything, and the next send is refused `412` naming `none`.
/// CLAIMS: (1) while it does not answer, the listing has `unreachable`; (2) once it has answered `412` naming `none`,
/// the listing has no `unreachable`.
#[tokio::test]
async fn a_receiver_that_answers_412_naming_none_is_no_longer_unreachable() {
    let id = "wh_n2_1d_g7";
    let dir = tempfile::tempdir().unwrap();
    let state = state_for(&dir);
    let keeper = Arc::new(Keeper::default());
    let addr = serve(Arc::clone(&keeper)).await;
    register_keeping(&state, id, &format!("http://{addr}/hook"));
    insert(&state, 1);
    fresh_pass(&state, node(0xAA)).await;
    assert!(
        keeper.applied_ids() == vec!["1".to_string()] && keeper.held().is_some(),
        "premise: 1 is applied, and the receiver holds T1: {:?}",
        keeper.seen()
    );
    insert(&state, 2);
    keeper.script.lock().push_back(Answer::Silent);
    fresh_pass(&state, node(0xAA)).await; // no answer

    let status = listed(&state, id);
    assert!(
        status.get("unreachable").is_some(),
        "CLAIM (1): while the receiver does not answer, the listing has `unreachable`: {status}"
    );
    keeper.forget();
    let at = keeper.seen().len();
    fresh_pass(&state, node(0xAA)).await;
    assert!(
        keeper
            .seen()
            .get(at)
            .is_some_and(|s| s.status == 412 && s.token.as_deref() == Some("none")),
        "premise: the receiver answered `412` naming `none`: {:?}",
        keeper.seen().get(at..)
    );
    let status = listed(&state, id);
    assert!(
        status.get("unreachable").is_none(),
        "CLAIM (2): once the receiver has answered `412` naming `none`, the listing has no \
         `unreachable`: {status}"
    );
}

/// WH-35 (c), a RED row (7n :1217 [W22]; Chris's ruling of 2026-12-03, "after a rewind, read again"): the entry of the
/// token the receiver holds is discarded by a rewind. A delivers document 1 (T1); a rewind to a target below it discards
/// it, and the member reopens (a new epoch). Every collection is made before the target: a rewind refuses across a
/// schema change. A writes 2: its first send, from no belief, is refused `412` naming T1. PREMISES: nothing is collected
/// (`oplog_collected_through() == Hlc::ZERO`); after the reopen, the member's witnessed vector at T1's origin is below
/// T1's H there (the only lack is one the rewind made). CLAIMS: the receiver applies ONE `invalidate`,
/// `EventsNotRetained`; then delivery goes on: document 3 is applied after it.
#[tokio::test]
async fn a_token_whose_entry_a_rewind_discarded_is_told_to_read_again_then_delivery_goes_on() {
    let id = "wh_n2_35c";
    let dir = tempfile::tempdir().unwrap();
    let state = state_for(&dir);
    let keeper = Arc::new(Keeper::default());
    let addr = serve(Arc::clone(&keeper)).await;
    orders(&state);
    state.engine.create_system_collection("__kimmy", "__webhook_progress").unwrap();
    register_keeping(&state, id, &format!("http://{addr}/hook"));
    later();
    let until = Hlc::new(kimmy_storage::physical_now_ms(), 0);
    later();
    insert(&state, 1);
    fresh_pass(&state, node(0xAA)).await;
    let t1 = keeper.held().expect("premise: 1 is delivered, and the receiver holds T1");
    let one = stamp_of(&state.engine, kimmy_core::OpKind::Insert, 1);
    assert!(one.hlc > until, "premise: 1 is above the rewind's target");

    let engine = Arc::clone(&state.engine);
    drop(state);
    let engine = Arc::try_unwrap(engine)
        .unwrap_or_else(|_| panic!("premise: nothing else holds the engine for the rewind"));
    let rewound = engine.rewind_to(until).unwrap();
    assert!(rewound.oplog_discarded >= 1, "premise: the rewind discarded T1's entry: {rewound:?}");
    engine.close().map_err(|e| format!("{e:?}")).unwrap();
    let state = state_for(&dir);
    assert!(!holds(&state.engine, 1), "premise: the rewound member no longer holds 1");
    assert_eq!(
        state.engine.oplog_collected_through().unwrap(),
        Hlc::ZERO,
        "PREMISE: nothing is collected"
    );
    let old = issuer_of(&t1).expect("premise: T1 names the member that issued it");
    let (h1, witnessed) =
        (h_of(read_token(&t1).as_ref()), state.engine.witnessed_vector().unwrap());
    assert!(
        witnessed.get(old) < h1.get(old),
        "PREMISE: at T1's origin the member's witnessed vector is below T1's H: {witnessed:?} against {h1:?}"
    );
    insert(&state, 2);
    for _ in 0..3 {
        fresh_pass(&state, node(0xAA)).await;
    }

    assert_eq!(
        read_agains_applied(&keeper),
        1,
        "CLAIM: the receiver applies ONE `invalidate`, `EventsNotRetained`: {:?}",
        keeper
            .seen()
            .iter()
            .map(|s| (s.status, from_of(s) == Some(t1.as_str()), events_of(s)))
            .collect::<Vec<_>>()
    );
    insert(&state, 3);
    fresh_pass(&state, node(0xAA)).await;
    fresh_pass(&state, node(0xAA)).await;
    let applied = keeper.applied.lock().clone();
    let told = applied.iter().position(is_read_again).unwrap_or(applied.len());
    assert!(
        applied.iter().skip(told + 1).any(|e| e["documentKey"]["_id"] == 3),
        "CLAIM: then delivery goes on: 3 is applied after it: {:?}",
        keeper.applied_ids()
    );
}

/// WH-36, B's OWN stale token (7n :1218): B delivers document 1 (T_B1). A takes everything and delivers its document 2
/// from B's token, so the receiver holds A's newer token. B is given A's `orders` entry (document 2) alone, none of A's
/// progress records; B writes 3, and a retention pass removes everything on B but 3. PREMISES: every progress record
/// B holds is its own, so its belief is T_B1; retention's record at B's origin is above T_B1's (B's records hold an old
/// token below its collected range); at every origin, `min(collected, witnessed)` on B is at or below the receiver's
/// token (a newer one above it). CLAIMS: (1) B's first request is refused `412`; (2) no `invalidate` is ever applied;
/// (3) the next wanted entry, 3, arrives.
#[tokio::test]
async fn a_stale_own_belief_below_the_collected_range_is_refused_and_the_next_wanted_entry_arrives()
{
    let id = "wh_n2_36";
    let (da, db) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let (a, b) = (state_for(&da), state_for(&db));
    let keeper = Arc::new(Keeper::default());
    let addr = serve(Arc::clone(&keeper)).await;
    register_keeping(&b, id, &format!("http://{addr}/hook"));
    insert(&b, 1);
    fresh_pass(&b, node(0xBB)).await;
    let t_b1 = keeper.held().expect("premise: B delivers 1, and the receiver holds T_B1");
    replicate(&a, &b);
    insert(&a, 2);
    fresh_pass(&a, node(0xAA)).await;
    let t_a2 = keeper.held().unwrap_or_default();
    assert!(
        t_a2 != t_b1 && keeper.applied_ids() == vec!["1".to_string(), "2".to_string()],
        "premise: A delivers 2, and the receiver holds A's newer token: {:?}",
        keeper.seen()
    );
    b.engine.apply_batch(&the_insert(&a.engine, 2)).unwrap();
    later();
    insert(&b, 3);
    retention_now(&b);
    assert_only_own_records(&b.engine, id);
    let own = b.engine.origin();
    let (collected, witnessed) =
        (b.engine.oplog_collected().unwrap(), b.engine.witnessed_vector().unwrap());
    assert!(
        collected.get(own) > delivered_of(&t_b1).get(own),
        "premise: B's records hold an old token below its collected range"
    );
    let newer = delivered_of(&t_a2);
    assert!(
        collected.iter().all(|(q, at)| at.min(witnessed.get(q)) <= newer.get(q)),
        "premise: the receiver holds a newer token, above B's collected range: {collected:?} {newer:?}"
    );
    let at = keeper.seen().len();
    // One Backoff across the passes, as the product's loop carries one.
    let mut backoff = dispatch::Backoff::default();

    pass(&b, node(0xBB), &mut backoff).await;

    let first = keeper.seen().get(at).cloned();
    assert!(
        first.as_ref().is_some_and(|s| s.status == 412),
        "CLAIM: B's first request is refused 412: {first:?}"
    );
    pass(&b, node(0xBB), &mut backoff).await;
    pass(&b, node(0xBB), &mut backoff).await;
    assert_eq!(invalidates_applied(&keeper), 0, "CLAIM: no event is applied: {:?}", keeper.seen());
    assert!(
        keeper.applied_ids().contains(&"3".to_string()),
        "CLAIM: the next wanted entry (3) arrives: {:?}",
        keeper.applied_ids()
    );
}

/// WH-39, the wait outlasts retention, a FOREIGN token (7n :1221; revision 6, ruled (A)). W writes document 1; A takes it
/// and delivers it to a keeping receiver (T_A, whose H names W). B takes everything A holds but W's 1, so N1 makes it
/// wait. A writes 20 and 21; B takes them; a retention pass on B removes everything but 21. B makes NO write of its own
/// between the retention pass and its read-again pass (its wait is in memory). Then B takes W's 1, so it holds H.
/// PREMISES: B waits before retention; retention's record on B at A is above T_A's (B has collected past the position);
/// after the read-again, B's coarse horizon is above `to[B]`, read off the receiver's token. CLAIMS: (0) nothing is sent
/// while H is not held; (1) ONE `EventsNotRetained` is applied; (2) then delivery goes on: the next wanted write (3) is
/// the next body and is applied, and the subscription is active.
#[tokio::test]
async fn a_wait_that_outlasts_retention_tells_the_receiver_to_read_again_then_delivers() {
    let id = "wh_n2_39";
    let (dw, da, db) =
        (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let (w, a, b) = (state_for(&dw), state_for(&da), state_for(&db));
    insert(&w, 1);
    let one = stamp_of(&w.engine, kimmy_core::OpKind::Insert, 1);
    let keeper = Arc::new(Keeper::default());
    let addr = serve(Arc::clone(&keeper)).await;
    register_keeping(&a, id, &format!("http://{addr}/hook"));
    a.engine.apply_batch(&everything(&w.engine)).unwrap();
    fresh_pass(&a, node(0xAA)).await;
    let t_a = keeper.held().expect("premise: A delivers W's 1, and the receiver holds T_A");
    assert!(
        h_of(read_token(&t_a).as_ref()).get(one.origin()) >= one.hlc,
        "premise: T_A's H names W's 1"
    );
    let without_one: Vec<_> =
        everything(&a.engine).into_iter().filter(|e| e.stamp != one).collect();
    b.engine.apply_batch(&without_one).unwrap();
    assert!(
        !holds(&b.engine, 1) && b.engine.witnessed_vector().unwrap().get(one.origin()) < one.hlc,
        "premise: B holds the subscription and not W's 1"
    );
    let from_a = keeper.seen().len();
    fresh_pass(&b, node(0xBB)).await;
    assert_eq!(keeper.seen().len(), from_a, "premise: B waits for W's 1: it sends nothing");

    later();
    insert(&a, 20);
    later();
    insert(&a, 21);
    b.engine.apply_batch(&own_entries(&a.engine)).unwrap();
    retention_now(&b);
    let a_origin = a.engine.origin();
    assert!(
        b.engine.oplog_collected().unwrap().get(a_origin) > delivered_of(&t_a).get(a_origin),
        "premise: retention on B has collected past the position"
    );
    fresh_pass(&b, node(0xBB)).await;
    assert_eq!(
        keeper.seen().len(),
        from_a,
        "CLAIM: nothing is sent while H is not held: {:?}",
        keeper.seen().iter().skip(from_a).collect::<Vec<_>>()
    );

    b.engine.apply_batch(&the_insert(&w.engine, 1)).unwrap();
    assert!(holds(&b.engine, 1), "premise: B holds W's 1, and so H");
    fresh_pass(&b, node(0xBB)).await;

    assert_eq!(
        read_agains_applied(&keeper),
        1,
        "CLAIM: ONE `EventsNotRetained` is applied: {:?}",
        keeper.seen().iter().skip(from_a).collect::<Vec<_>>()
    );
    let to = keeper.held().unwrap_or_default();
    let b_origin = b.engine.origin();
    assert!(
        b.engine.oplog_collected_through().unwrap() > delivered_of(&to).get(b_origin),
        "PREMISE: B's coarse horizon is above to[B], read off the receiver's token"
    );
    insert(&b, 3);
    fresh_pass(&b, node(0xBB)).await;
    fresh_pass(&b, node(0xBB)).await;
    let seen = keeper.seen();
    let told =
        seen.iter().position(|s| s.status == 200 && a_read_again_alone(s)).unwrap_or(seen.len());
    let next = seen.get(told + 1);
    assert!(
        next.is_some_and(|s| ids_in(s).first().map(String::as_str) == Some("3") && s.status == 200),
        "CLAIM: then delivery goes on: the next wanted write (3) is the next body, and it is applied: {:?}",
        seen.iter().map(|s| (s.status, ids_in(s))).collect::<Vec<_>>()
    );
    assert!(active(&b, id), "CLAIM: nothing stopped: the subscription is active");
}

/// WH-40, the OWN leg (7n :1222; revision 6): X delivers document 1 (T_X1, X's own token); Y takes everything; X writes
/// 2 and Y takes it; a retention pass on each removes everything but 2. Y's pass runs BEFORE X's registry writes reach
/// Y (none ever do here). PREMISES: T_X1 is X's own; X and Y both hold H; retention has passed the token on both.
/// Y passes, then X twice. CLAIMS: (1) the receiver applies ONE `invalidate`; (2) X's send is refused `412`. (There is
/// no premise that both members sent.)
#[tokio::test]
async fn two_members_collected_past_ones_own_token_one_invalidate_is_applied_and_the_other_is_refused()
 {
    let id = "wh_n2_40";
    let (dx, dy) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let (x, y) = (state_for(&dx), state_for(&dy));
    let keeper = Arc::new(Keeper::default());
    let addr = serve(Arc::clone(&keeper)).await;
    register_keeping(&x, id, &format!("http://{addr}/hook"));
    insert(&x, 1);
    fresh_pass(&x, node(0xAA)).await;
    let t_x1 = keeper.held().expect("premise: X delivers 1, and the receiver holds T_X1");
    replicate(&y, &x);
    later();
    insert(&x, 2);
    replicate(&y, &x);
    retention_now(&x);
    retention_now(&y);
    let xo = x.engine.origin();
    assert_eq!(issuer_of(&t_x1), Some(xo), "premise: T_X1 is X's own token");
    let h = h_of(read_token(&t_x1).as_ref());
    for member in [&x, &y] {
        assert!(
            member.engine.witnessed_vector().unwrap().covers(&h),
            "premise: X and Y both hold H"
        );
        assert!(
            member.engine.oplog_collected().unwrap().get(xo) > delivered_of(&t_x1).get(xo),
            "premise: retention has passed the token on both"
        );
    }

    fresh_pass(&y, node(0xBB)).await;
    let x_at = keeper.seen().len();
    // One Backoff across the passes, as the product's loop carries one.
    let mut backoff = dispatch::Backoff::default();
    pass(&x, node(0xAA), &mut backoff).await;
    pass(&x, node(0xAA), &mut backoff).await;

    assert_eq!(
        invalidates_applied(&keeper),
        1,
        "CLAIM: the receiver applies ONE `invalidate`: {:?}",
        keeper.seen()
    );
    let from_x = keeper.seen().get(x_at).cloned();
    assert!(
        from_x.as_ref().is_some_and(|s| s.status == 412),
        "CLAIM: the other member's (X's) send is refused 412: {from_x:?}"
    );
}

/// WH-40, the FOREIGN leg (7n :1222; revision 6, ruled (A)): the token is a third member's. Z delivers document 1
/// (T_Z) and writes 2 and 3; X and Y take everything, and X takes what Y holds; a retention pass on each removes
/// everything but 3. X refuses T_Z
/// (`Collected`) and its read-again is applied; Y refuses it too and is refused `412`, naming X's `to`. Z writes 4 and
/// Y takes it; Y's resume pass runs BEFORE any next pass of X's. PREMISES: (p1) at every origin, Y's collected record
/// capped at Y's witnessed vector is at or below X's `to`; (p2) Y's coarse horizon is above X's `to` at Y's own origin
/// (Y is behind there by its belief write after the `412`). CLAIMS: (1) the receiver applies ONE `invalidate`; (2) Y
/// is refused `412`; (3) Y resumes from X's `to`: the next wanted write (4) is the next body, sent by Y with `from`
/// X's `to`, and it is applied. Unit WH 1d (the tester's brief check, MUST 1): X's read-again applied, and the receiver
/// holding X's `to`, is product output, so it is CLAIM (0), no premise.
#[tokio::test]
async fn two_members_collected_past_a_third_members_token_the_refused_one_resumes_from_the_new_token()
 {
    let id = "wh_n2_40f";
    let (dz, dx, dy) =
        (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let (z, x, y) = (state_for(&dz), state_for(&dx), state_for(&dy));
    let keeper = Arc::new(Keeper::default());
    let addr = serve(Arc::clone(&keeper)).await;
    register_keeping(&z, id, &format!("http://{addr}/hook"));
    insert(&z, 1);
    fresh_pass(&z, node(0xCC)).await;
    let t_z = keeper.held().expect("premise: Z delivers 1, and the receiver holds T_Z");
    later();
    insert(&z, 2);
    later();
    insert(&z, 3);
    replicate(&x, &z);
    replicate(&y, &z);
    // For (p1) at Y's own origin: X holds what Y wrote of its own before retention, so X's `to` (its cap) covers it.
    x.engine.apply_batch(&own_entries(&y.engine)).unwrap();
    retention_now(&x);
    retention_now(&y);
    let zo = z.engine.origin();
    for member in [&x, &y] {
        assert!(
            member.engine.oplog_collected().unwrap().get(zo) > delivered_of(&t_z).get(zo),
            "premise: X and Y have each collected past T_Z, a third member's token"
        );
    }

    fresh_pass(&x, node(0xAA)).await;
    let x_to = keeper.held().unwrap_or_default();
    assert!(
        read_agains_applied(&keeper) == 1
            && x_to != t_z
            && issuer_of(&x_to) == Some(x.engine.origin()),
        "CLAIM (0): X's read-again (`EventsNotRetained`) is applied, and the receiver holds X's \
         `to`: {:?}",
        keeper.seen()
    );
    let y_at = keeper.seen().len();
    fresh_pass(&y, node(0xBB)).await;
    let refused = keeper.seen().get(y_at).cloned();
    let resumed_at = keeper.seen().len();

    let (collected, witnessed) =
        (y.engine.oplog_collected().unwrap(), y.engine.witnessed_vector().unwrap());
    let x_delivered = delivered_of(&x_to);
    assert!(
        collected.iter().all(|(q, at)| at.min(witnessed.get(q)) <= x_delivered.get(q)),
        "premise (p1): Y's collected record, capped at its witnessed vector, is at or below X's `to`"
    );
    let yo = y.engine.origin();
    assert!(
        y.engine.oplog_collected_through().unwrap() > x_delivered.get(yo)
            && witnessed.get(yo) > x_delivered.get(yo),
        "premise (p2): Y's coarse horizon is above X's `to` at Y's own origin, where Y is behind"
    );
    later();
    insert(&z, 4);
    y.engine.apply_batch(&the_insert(&z.engine, 4)).unwrap();
    fresh_pass(&y, node(0xBB)).await;

    assert_eq!(
        invalidates_applied(&keeper),
        1,
        "CLAIM: the receiver applies ONE `invalidate`: {:?}",
        keeper.seen()
    );
    assert!(
        refused
            .as_ref()
            .is_some_and(|s| s.status == 412 && s.token.as_deref() == Some(x_to.as_str())),
        "CLAIM: Y is refused 412, naming X's `to`: {refused:?}"
    );
    let next = keeper.seen().get(resumed_at).cloned();
    assert!(
        next.as_ref().is_some_and(|s| ids_in(s).first().map(String::as_str) == Some("4")
            && from_of(s) == Some(x_to.as_str())
            && s.status == 200),
        "CLAIM: Y resumes from X's `to`: the next wanted write (4) is the next body, sent from X's `to`, and applied: \
         {next:?}"
    );
}

/// WH-41, a receiver with NO token (7n :1223): A delivers document 1 to it. B takes the subscription and `orders`, and
/// none of A's progress records; B writes 2 and 3, and a retention pass removes everything on B but 3. PREMISES: B
/// holds no progress record of the subscription; B has collected past its own view. CLAIMS: (1) B's first body is ONE
/// bare `invalidate`, `EventsNotRetained`, alone; (2) the subscription is active on B; (3) delivery goes on: document
/// 4, written after, is applied, and B sends no second `invalidate`.
#[tokio::test]
async fn a_member_collected_past_its_own_view_tells_a_receiver_with_no_token_to_read_again() {
    let id = "wh_n2_41";
    let (da, db) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let (a, b) = (state_for(&da), state_for(&db));
    let keeper = Arc::new(Keeper::default());
    *keeper.accepts_all.lock() = true;
    let addr = serve(Arc::clone(&keeper)).await;
    register_tokenless(&a, id, &format!("http://{addr}/hook"));
    insert(&a, 1);
    fresh_pass(&a, node(0xAA)).await;
    assert_eq!(keeper.applied_ids(), vec!["1".to_string()], "premise: A delivers 1");
    let progress = a
        .engine
        .get_collection("__kimmy", "__webhook_progress")
        .expect("premise: A keeps its progress")
        .id;
    let without_records: Vec<_> =
        everything(&a.engine).into_iter().filter(|e| e.collection != progress).collect();
    b.engine.apply_batch(&without_records).unwrap();
    let mut records = Vec::new();
    if let Ok(meta) = b.engine.get_collection("__kimmy", "__webhook_progress") {
        b.engine
            .for_each_doc(&meta, WalkScope::Background, |_key, document| {
                records.push(document.get_str("_id").unwrap_or_default().to_string());
                Ok(true)
            })
            .unwrap();
    }
    assert!(records.is_empty(), "premise: B holds none of A's progress records: {records:?}");
    later();
    insert(&b, 2);
    later();
    insert(&b, 3);
    let two = stamp_of(&b.engine, kimmy_core::OpKind::Insert, 2);
    retention_now(&b);
    assert!(
        !b.engine.has_oplog_entry(&two).unwrap()
            && b.engine.oplog_collected_through().unwrap() >= two.hlc,
        "premise: B has collected past its own view"
    );
    let at = keeper.seen().len();

    fresh_pass(&b, node(0xBB)).await;

    let first = keeper.seen().get(at).cloned();
    assert!(
        first.as_ref().is_some_and(a_read_again_alone),
        "CLAIM: B's first body is ONE bare `invalidate`, `EventsNotRetained`, alone: {first:?}"
    );
    assert!(active(&b, id), "CLAIM: the subscription is active on B");
    insert(&b, 4);
    fresh_pass(&b, node(0xBB)).await;
    fresh_pass(&b, node(0xBB)).await;
    let from_b: Vec<Seen> = keeper.seen().into_iter().skip(at).collect();
    assert!(
        keeper.applied_ids().contains(&"4".to_string())
            && from_b
                .iter()
                .filter(|s| events_of(s).iter().any(|e| e["operationType"] == "invalidate"))
                .count()
                == 1,
        "CLAIM: delivery goes on: 4 is applied, and B sends no second `invalidate`: {:?}",
        from_b.iter().map(|s| (s.status, ids_in(s))).collect::<Vec<_>>()
    );
}

/// Unit WH 1d, R5 (Q1, ruled by the manager): the read-again for retention is spelled `EventsNotRetained`, as the
/// stream's reasons are (`StateApplied` stands beside it in `owes.readAgain`). The world is WH-41's, built the same way:
/// A delivers document 1 to a receiver with NO token; B takes the subscription and `orders`, and none of A's progress
/// records; B writes 2 and 3, and a retention pass removes everything on B but 3. PREMISES: B holds no progress record
/// of the subscription; B has collected past its own view. CLAIM: B's first body is ONE event, an `invalidate` whose
/// `reason` is the string `EventsNotRetained`, read off the raw body (not through `is_read_again`).
#[tokio::test]
async fn the_read_again_for_retention_is_spelled_events_not_retained() {
    let id = "wh_n2_1d_r5";
    let (da, db) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let (a, b) = (state_for(&da), state_for(&db));
    let keeper = Arc::new(Keeper::default());
    *keeper.accepts_all.lock() = true;
    let addr = serve(Arc::clone(&keeper)).await;
    register_tokenless(&a, id, &format!("http://{addr}/hook"));
    insert(&a, 1);
    fresh_pass(&a, node(0xAA)).await;
    assert_eq!(keeper.applied_ids(), vec!["1".to_string()], "premise: A delivers 1");
    let progress = a
        .engine
        .get_collection("__kimmy", "__webhook_progress")
        .expect("premise: A keeps its progress")
        .id;
    let without_records: Vec<_> =
        everything(&a.engine).into_iter().filter(|e| e.collection != progress).collect();
    b.engine.apply_batch(&without_records).unwrap();
    let mut records = Vec::new();
    if let Ok(meta) = b.engine.get_collection("__kimmy", "__webhook_progress") {
        b.engine
            .for_each_doc(&meta, WalkScope::Background, |_key, document| {
                records.push(document.get_str("_id").unwrap_or_default().to_string());
                Ok(true)
            })
            .unwrap();
    }
    assert!(records.is_empty(), "premise: B holds none of A's progress records: {records:?}");
    later();
    insert(&b, 2);
    later();
    insert(&b, 3);
    let two = stamp_of(&b.engine, kimmy_core::OpKind::Insert, 2);
    retention_now(&b);
    assert!(
        !b.engine.has_oplog_entry(&two).unwrap()
            && b.engine.oplog_collected_through().unwrap() >= two.hlc,
        "premise: B has collected past its own view"
    );
    let at = keeper.seen().len();

    fresh_pass(&b, node(0xBB)).await;

    let first = keeper.seen().get(at).map(|s| s.body.clone());
    let events = first
        .as_ref()
        .and_then(|body| body.get("events").and_then(Value::as_array).cloned())
        .unwrap_or_default();
    assert!(
        events.len() == 1
            && events[0]["operationType"] == "invalidate"
            && events[0]["reason"] == Value::String("EventsNotRetained".to_string()),
        "CLAIM: B's first body is ONE event, an `invalidate` whose `reason` is `EventsNotRetained`: \
         {first:?}"
    );
}

/// The world WH-24r's two legs share (7n :1205; N1, N-a): 1c-2's (ii), and 1c-3's (i). A delivers document 1 (T1), then
/// 2 (T2); then A writes `x`, to ANOTHER collection, which no subscription wants, and makes a quiet pass under a
/// heartbeat of 0, so the pass has nothing to send (where 1c-3 records coverage, under T2's digest). That pass reaches
/// the empty keeping batch because the record write of 2's accepted delivery is an own-origin entry above T2 (the
/// tester's F2), with or without `x`; `x` is kept, as ruled, and is not needed. With `collect`, a retention pass removes
/// everything but the newest; without it (WH-24r (i), F1) what T1 names is still in the log. The receiver is restored to
/// T1, holding what it applied up to it; A writes 3. PREMISE, with `collect`: retention's record at A is above T1's.
///
/// With `b_covers` (WH-24r (i), red rev 5), a second member B makes a coverage of T2 that outlives A's: B writes `b0`
/// to its own collection, which A takes before it delivers, so T2 names B's origin (else B's pass from T2 is due an
/// empty delivery at an origin new to the token, the 37b2 lesson). After A's quiet pass, A writes `x2` elsewhere (so
/// B's window does not lean on A's record writes alone); B takes A's own entries and makes one pass from T2 under a
/// heartbeat of 0, recording coverage under T2's digest in ITS OWN record; A takes B's own entries. A's `412` from T1
/// later rewrites A's own record only: B's coverage of T2 stays, as A holds it.
struct Restored {
    _dir: tempfile::TempDir,
    state: kimmy_api::SharedState,
    keeper: Arc<Keeper>,
    t1: String,
    t2: String,
    x: kimmy_core::Stamp,
    /// A's write of document 2, as `shop.orders` logged it.
    two: kimmy_core::Stamp,
    /// With `b_covers`: B's directory, B, and `b0`.
    b: Option<(tempfile::TempDir, kimmy_api::SharedState, kimmy_core::Stamp)>,
}

async fn a_receiver_restored_below_retention(id: &str) -> Restored {
    a_receiver_restored(id, true, false).await
}

async fn a_receiver_restored(id: &str, collect: bool, b_covers: bool) -> Restored {
    let dir = tempfile::tempdir().unwrap();
    let state = state_for(&dir);
    let keeper = Arc::new(Keeper::default());
    let addr = serve(Arc::clone(&keeper)).await;
    register_keeping(&state, id, &format!("http://{addr}/hook"));
    let b = if b_covers {
        let b_dir = tempfile::tempdir().unwrap();
        let b = state_for(&b_dir);
        let b0 = insert_in(&b, "b_own", 0);
        state.engine.apply_batch(&own_entries(&b.engine)).unwrap();
        Some((b_dir, b, b0))
    } else {
        None
    };
    insert(&state, 1);
    fresh_pass(&state, node(0xAA)).await;
    let t1 = keeper.held().expect("premise: 1 is delivered, and the receiver holds T1");
    let at_t1 = keeper.applied.lock().len();
    later();
    insert(&state, 2);
    fresh_pass(&state, node(0xAA)).await;
    let t2 = keeper.held().filter(|t2| *t2 != t1).expect("premise: 2 is delivered (T2)");
    let orders_id = orders(&state).id;
    let two = everything(&state.engine)
        .into_iter()
        .filter(|e| e.collection == orders_id && e.doc_id == Some(kimmy_core::DocId::Int64(2)))
        .map(|e| e.stamp)
        .max()
        .expect("premise: A's write of 2 is logged");
    if let Some((_, _, b0)) = &b {
        assert!(
            delivered_of(&t2).get(b0.origin()) >= b0.hlc,
            "premise: T2 names B's origin, at or above b0 ({b0:?}): {:?}",
            delivered_of(&t2)
        );
    }
    later();
    let x = insert_elsewhere(&state, 1);
    // F2, printed for the red run (test side only): where the quiet pass plans from, T2's vector lowered to the
    // witnessed vector, and what it is `behind` there (`None`: the early `continue`; `Some`: the empty keeping batch).
    let witnessed = state.engine.witnessed_vector().unwrap();
    let planned = delivered_of(&t2).meet(&witnessed);
    eprintln!(
        "F2 [{id}]: the quiet pass after T2 is behind at {:?} (T2 lowered {planned:?}; witnessed {witnessed:?})",
        planned.behind(&witnessed)
    );
    let at = keeper.seen().len();
    pass_under(&state, node(0xAA), every_pass_records()).await;
    assert!(
        keeper.seen().len() == at && keeper.held().as_deref() == Some(t2.as_str()),
        "premise: the quiet pass sends nothing, and the receiver still holds T2: {:?}",
        keeper.seen()[at..].iter().map(|s| (s.status, events_of(s))).collect::<Vec<_>>()
    );
    if let Some((_, b, _)) = &b {
        later();
        insert_elsewhere(&state, 2);
        b.engine.apply_batch(&own_entries(&state.engine)).unwrap();
        assert!(holds(&b.engine, 2), "premise: B holds 2");
        let at = keeper.seen().len();
        pass_under(b, node(0xBB), every_pass_records()).await;
        assert!(
            keeper.seen().len() == at && keeper.held().as_deref() == Some(t2.as_str()),
            "premise: B's pass sends nothing, and the receiver still holds T2: {:?}",
            keeper.seen()[at..].iter().map(|s| (s.status, events_of(s))).collect::<Vec<_>>()
        );
        let b_origin = b.engine.origin();
        let held = state.engine.witnessed_vector().unwrap().get(b_origin);
        let news: Vec<_> =
            own_entries(&b.engine).into_iter().filter(|e| e.stamp.hlc > held).collect();
        state.engine.apply_batch(&news).unwrap();
    }
    if collect {
        retention_now(&state);
        let own = state.engine.origin();
        assert!(
            state.engine.oplog_collected().unwrap().get(own) > delivered_of(&t1).get(own),
            "premise: retention's record at A is above T1's"
        );
    }
    keeper.restore(Some(t1.clone()), at_t1);
    later();
    insert(&state, 3);
    Restored { _dir: dir, state, keeper, t1, t2, x, two, b }
}

/// WH-24r (ii) (7n :1205, draft 7d; N1): [`a_receiver_restored_below_retention`]. The restored receiver's token is
/// planned from alone. CLAIM: exactly ONE `EventsNotRetained` is applied, and it was sent from T1. (On 1c-2 no
/// coverage is written.)
#[tokio::test]
async fn a_restored_receivers_collected_token_is_told_to_read_again_once() {
    let world = a_receiver_restored_below_retention("wh_n2_24r_ii").await;
    let (state, keeper) = (&world.state, &world.keeper);

    for _ in 0..3 {
        fresh_pass(state, node(0xAA)).await;
    }

    let seen = keeper.seen();
    let applied: Vec<&Seen> =
        seen.iter().filter(|s| s.status == 200 && events_of(s).iter().any(is_read_again)).collect();
    assert!(
        read_agains_applied(keeper) == 1
            && applied.len() == 1
            && from_of(applied[0]) == Some(world.t1.as_str()),
        "CLAIM: exactly ONE `EventsNotRetained` is applied where collected, sent from T1: {:?}",
        seen.iter()
            .map(|s| (s.status, from_of(s) == Some(world.t1.as_str()), events_of(s)))
            .collect::<Vec<_>>()
    );
}

// -- WH 1c-3: coverage and E2 (7n 6.3 W18, 6.6 E2) --------------------------------------------------------------------

/// Insert `{ _id: id }` into `shop.elsewhere`, a collection no subscription here wants, and return its stamp.
fn insert_elsewhere(state: &kimmy_api::SharedState, id: i64) -> kimmy_core::Stamp {
    let meta = state
        .engine
        .create_collection("shop", "elsewhere")
        .unwrap_or_else(|_| state.engine.get_collection("shop", "elsewhere").unwrap());
    state.engine.insert(&meta, doc! { "_id": id }).unwrap();
    everything(&state.engine)
        .into_iter()
        .filter(|e| e.collection == meta.id && e.doc_id == Some(kimmy_core::DocId::Int64(id)))
        .map(|e| e.stamp)
        .max()
        .expect("premise: the write elsewhere is logged")
}

/// Insert `{ _id: id }` into `shop.<collection>` on `state`, and return its stamp (WH-24r (i): B's own write, `b0`).
fn insert_in(state: &kimmy_api::SharedState, collection: &str, id: i64) -> kimmy_core::Stamp {
    let meta = state
        .engine
        .create_collection("shop", collection)
        .unwrap_or_else(|_| state.engine.get_collection("shop", collection).unwrap());
    state.engine.insert(&meta, doc! { "_id": id }).unwrap();
    everything(&state.engine)
        .into_iter()
        .filter(|e| e.collection == meta.id && e.doc_id == Some(kimmy_core::DocId::Int64(id)))
        .map(|e| e.stamp)
        .max()
        .expect("premise: the write is logged")
}

/// Limits under which every pass of a subscription with nothing to send records (the heartbeat at 0).
fn every_pass_records() -> dispatch::Limits {
    dispatch::Limits {
        progress_heartbeat: std::time::Duration::ZERO,
        ..dispatch::Limits::default()
    }
}

/// E2's threshold, `now − oplog retention + margin`, computed by the TEST from the fields of `limits` (F6: a premise
/// never reads the product's margin or threshold): the margin is the heartbeat, the pass, one retry and the clock
/// difference, and 1 s over (as ruled).
fn threshold_of(limits: &dispatch::Limits, now_ms: u64) -> Hlc {
    let margin = limits.progress_heartbeat
        + limits.dispatcher_pass
        + limits.one_retry
        + limits.clock_difference
        + std::time::Duration::from_secs(1);
    let ms = |d: std::time::Duration| u64::try_from(d.as_millis()).unwrap_or(u64::MAX);
    Hlc::new(now_ms.saturating_sub(ms(limits.oplog_retention)).saturating_add(ms(margin)), 0)
}

/// One pass under `limits`, with no backoff carried.
async fn pass_under(
    state: &kimmy_api::SharedState,
    me: NodeId,
    limits: dispatch::Limits,
) -> dispatch::DispatchOutcome {
    let client =
        reqwest::Client::builder().redirect(reqwest::redirect::Policy::none()).build().unwrap();
    let policy = EgressPolicy::new(WEBHOOKS, vec!["127.0.0.1".into()]);
    dispatch::dispatch_once(
        state,
        &client,
        &policy,
        me,
        &BTreeSet::new(),
        &mut dispatch::Backoff::default(),
        limits,
    )
    .await
}

/// The digest a record's coverage names the token it was scanned from by (1c-3, as ruled): the first 8 bytes of the
/// SHA-256 of the token as the receiver holds it, in lower-case hex.
fn token_digest(token: &str) -> String {
    use sha2::{Digest, Sha256};
    Sha256::digest(token.as_bytes())[..8].iter().map(|b| format!("{b:02x}")).collect()
}

/// The coverage THIS member's own progress record of `subscription` holds (7n 6.3 W18; 1c-3's field, as ruled:
/// `coverage: { of, through }`): the digest of the token it was scanned from, and its vector. `None` where the record,
/// or the field, is not there.
fn coverage_of(e: &Engine, subscription: &str) -> Option<(String, kimmy_core::VersionVector)> {
    coverage_in(e, subscription, &e.node_id().to_string())
}

/// The coverage the progress record of `subscription` written by member `node` holds, as `e` holds it (WH-24r (i):
/// B's record, as A holds it). `None` where the record, or the field, is not there.
fn coverage_in(
    e: &Engine,
    subscription: &str,
    node: &str,
) -> Option<(String, kimmy_core::VersionVector)> {
    let meta = e.get_collection("__kimmy", "__webhook_progress").ok()?;
    let id = kimmy_core::DocId::String(format!("{subscription}:{node}"));
    let record = e.get(&meta, &id).unwrap()?;
    let coverage = record.get_document("coverage").ok()?;
    let of = coverage.get_str("of").ok()?.to_string();
    let mut through = kimmy_core::VersionVector::new();
    for (key, value) in coverage.get_document("through").ok()? {
        let origin: kimmy_core::Origin =
            key.parse().unwrap_or_else(|_| panic!("the coverage names an origin: {key}"));
        let bson::Bson::Binary(binary) = value else {
            panic!("the coverage holds an encoded stamp at {key}: {value:?}")
        };
        let bytes = <[u8; kimmy_core::HLC_ENCODED_LEN]>::try_from(binary.bytes.as_slice())
            .unwrap_or_else(|_| panic!("the coverage holds an encoded stamp at {key}"));
        through.insert(origin, Hlc::from_bytes(bytes));
    }
    Some((of, through))
}

/// WH-24r (i) (7n :1205; N1, N2, N-a): [`a_receiver_restored`], with NO retention pass and with B's coverage of T2
/// (red rev 5: one member alone cannot hold a coverage of another token than the one it plans from, since every write
/// of its record but the coverage write drops it). The restored receiver's token is planned from alone. CLAIMS: (1)
/// the quiet pass recorded coverage in A's own record under the digest of T2, the receiver's NEWER token, and it covers
/// `x`; (1b) B's pass recorded coverage in B's record, as A holds it, under T2's digest, and it covers 2; (2) what T1
/// names is sent again: the receiver applies 2 again, then 3, each once.
#[tokio::test]
async fn a_restored_receivers_token_is_planned_from_alone_and_what_it_names_is_sent_again() {
    let id = "wh_n2_24r_i";
    let world = a_receiver_restored(id, false, true).await;
    let (state, keeper) = (&world.state, &world.keeper);
    let coverage = coverage_of(&state.engine, id);
    assert!(
        coverage.as_ref().is_some_and(|(of, through)| {
            *of == token_digest(&world.t2) && through.get(world.x.origin()) >= world.x.hlc
        }),
        "CLAIM: the quiet pass recorded coverage in A's own record, under T2's digest ({}), covering x ({:?}): {coverage:?}",
        token_digest(&world.t2),
        world.x
    );
    let (_, b, _) = world.b.as_ref().expect("the world has B");
    let b_coverage = coverage_in(&state.engine, id, &b.engine.node_id().to_string());
    assert!(
        b_coverage.as_ref().is_some_and(|(of, through)| {
            *of == token_digest(&world.t2) && through.get(world.two.origin()) >= world.two.hlc
        }),
        "CLAIM 1b: B's pass recorded coverage in B's record, as A holds it, under T2's digest ({}), covering 2 ({:?}): {b_coverage:?}",
        token_digest(&world.t2),
        world.two
    );

    for _ in 0..3 {
        fresh_pass(state, node(0xAA)).await;
    }

    assert_eq!(
        keeper.applied_ids(),
        vec!["1".to_string(), "2".to_string(), "3".to_string()],
        "CLAIM: T1 is planned from alone: 2 is sent again, then 3, each applied once: {:?}",
        keeper
            .seen()
            .iter()
            .map(|s| (s.status, from_of(s) == Some(world.t1.as_str()), ids_in(s)))
            .collect::<Vec<_>>()
    );
}

/// WH-24 (7n :1204, draft 7d), a quiet subscription with an OWN token: A delivers document 1 (T1); then, for longer than
/// a retention of 0, A writes only to ANOTHER collection (`x1`, then `x2`), with a quiet pass under a heartbeat of 0
/// after each; a retention pass removes everything but the newest; then A writes 2, which is wanted. PREMISES: the
/// receiver holds T1 through the quiet stretch; T1's vector is below what was collected; every component of T1 is
/// YOUNGER than E2's threshold under the default limits (so no empty delivery is due). CLAIMS: (1) NO `invalidate` is
/// sent; (2) the next wanted entry, 2, is delivered, its `from` T1, and applied.
#[tokio::test]
async fn a_quiet_subscription_is_sent_no_invalidate_and_its_next_write_comes_from_the_old_token() {
    let dir = tempfile::tempdir().unwrap();
    let state = state_for(&dir);
    let keeper = Arc::new(Keeper::default());
    let addr = serve(Arc::clone(&keeper)).await;
    register_keeping(&state, "wh_n2_24", &format!("http://{addr}/hook"));
    insert(&state, 1);
    fresh_pass(&state, node(0xAA)).await;
    let t1 = keeper.held().expect("premise: 1 is delivered, and the receiver holds T1");
    let at = keeper.seen().len();
    for id in 1..=2 {
        later();
        insert_elsewhere(&state, id);
        pass_under(&state, node(0xAA), every_pass_records()).await;
    }
    assert!(
        keeper.seen().len() == at && keeper.held().as_deref() == Some(t1.as_str()),
        "premise: the quiet stretch sends nothing, and the receiver holds T1: {:?}",
        keeper.seen()[at..].iter().map(|s| (s.status, events_of(s))).collect::<Vec<_>>()
    );
    retention_now(&state);
    let own = state.engine.origin();
    assert!(
        state.engine.oplog_collected().unwrap().get(own) > delivered_of(&t1).get(own),
        "premise: T1's vector is below what was collected"
    );
    let threshold = threshold_of(&dispatch::Limits::default(), kimmy_storage::physical_now_ms());
    assert!(
        delivered_of(&t1).iter().all(|(_, hlc)| hlc >= threshold),
        "premise: every component of T1 is younger than E2's threshold under the default limits, as the test \
         computes it ({threshold:?}): {:?}",
        delivered_of(&t1)
    );
    later();
    insert(&state, 2);
    for _ in 0..2 {
        fresh_pass(&state, node(0xAA)).await;
    }

    let seen = keeper.seen()[at..].to_vec();
    assert!(
        seen.iter().all(|s| events_of(s).iter().all(|e| e["operationType"] != "invalidate")),
        "CLAIM: NO `invalidate` is sent: {:?}",
        seen.iter().map(|s| (s.status, events_of(s))).collect::<Vec<_>>()
    );
    let first = seen.first();
    assert!(
        first.is_some_and(|s| {
            s.status == 200 && from_of(s) == Some(t1.as_str()) && ids_in(s) == vec!["2".to_string()]
        }) && keeper.applied_ids() == vec!["1".to_string(), "2".to_string()],
        "CLAIM: the next wanted entry, 2, is delivered from T1 and applied: {:?}",
        seen.iter()
            .map(|s| (s.status, from_of(s) == Some(t1.as_str()), ids_in(s)))
            .collect::<Vec<_>>()
    );
}

// -- Unit WH, pair 2 (WH plan, draft 7n, 4, 6.5, 7.2 and 7.5): S2 in the webhook's render ---------------------------------

/// A `field` collection `shop.orders` on `state`.
fn field_orders(state: &kimmy_api::SharedState) -> kimmy_storage::CollectionMeta {
    state
        .engine
        .create_collection_with_policy("shop", "orders", kimmy_core::MergePolicy::Field, None)
        .unwrap_or_else(|_| state.engine.get_collection("shop", "orders").unwrap())
}

/// A `document` collection `shop.orders` on `state`.
fn document_orders(state: &kimmy_api::SharedState) -> kimmy_storage::CollectionMeta {
    state
        .engine
        .create_collection_with_policy("shop", "orders", kimmy_core::MergePolicy::Document, None)
        .unwrap_or_else(|_| state.engine.get_collection("shop", "orders").unwrap())
}

/// How many reads of a stored document, on this thread, have made an event (ST's counter, read through the
/// `test-hooks` seam). A `#[tokio::test]` runs the pass on the test's own thread.
fn document_reads() -> usize {
    kimmy_storage::watch::document_read_seam::document_reads_for_tests()
}

/// The name an entry's own write is shown by.
fn own_name(kind: kimmy_core::OpKind) -> &'static str {
    match kind {
        kimmy_core::OpKind::Insert => "insert",
        kimmy_core::OpKind::Update => "update",
        kimmy_core::OpKind::Replace => "replace",
        kimmy_core::OpKind::Delete => "delete",
        _ => "not a document's",
    }
}

/// Every document entry `of` holds of `shop.orders`, in its log.
fn document_entries(of: &Engine) -> Vec<kimmy_core::OplogEntry> {
    let id = kimmy_core::CollectionId::derive("shop", "orders");
    everything(of).into_iter().filter(|e| e.collection == id && e.kind.is_document()).collect()
}

/// Every request body `keeper` saw, as text.
fn bodies(keeper: &Keeper) -> String {
    keeper.seen().iter().map(|s| s.body.to_string()).collect::<Vec<_>>().join("\n")
}

/// The event of `entry` among `events`, if any.
fn event_of<'a>(events: &'a [Value], entry: &kimmy_core::OplogEntry) -> Option<&'a Value> {
    let id = dispatch::event_id(entry);
    events.iter().find(|e| e["eventId"] == id.as_str())
}

/// What `state` holds of document `id` of `shop.orders`, as an event writes a document; `None` where none stands.
fn stored_of(state: &kimmy_api::SharedState, id: i64) -> Option<Value> {
    let meta = state.engine.get_collection("shop", "orders").ok()?;
    state
        .engine
        .get(&meta, &kimmy_core::DocId::Int64(id))
        .unwrap()
        .map(|d| kimmy_api::json::document_to_json(&d))
}

/// What a receiver that applies each event's document in order ends holding of document `id`: the last `fullDocument`,
/// nothing after a `delete`.
fn mirror_of(events: &[Value], id: i64) -> Option<Value> {
    let mut held = None;
    for event in events.iter().filter(|e| e["documentKey"]["_id"] == id) {
        if let Some(document) = event.get("fullDocument") {
            held = Some(document.clone());
        } else if event["operationType"] == "delete" {
            held = None;
        }
    }
    held
}

/// What a receiver sent `entries` (document `id`'s, in the order they reached the member) with each entry's OWN body and
/// name would end holding (pair 1's render): a premise's reading of the stored entries, never of a render.
fn entry_bodies_leave(entries: &[kimmy_core::OplogEntry], id: i64) -> Option<Value> {
    let mut held = None;
    for entry in entries.iter().filter(|e| e.doc_id == Some(kimmy_core::DocId::Int64(id))) {
        held = if entry.kind == kimmy_core::OpKind::Delete {
            None
        } else {
            entry.document().ok().flatten().map(|d| kimmy_api::json::document_to_json(&d))
        };
    }
    held
}
/// A keeping receiver, served, registered on `state` under `id` for `operations` (empty: the document operations).
async fn keeping_receiver(
    state: &kimmy_api::SharedState,
    id: &str,
    operations: &[&str],
) -> Arc<Keeper> {
    let keeper = Arc::new(Keeper::default());
    let addr = serve(Arc::clone(&keeper)).await;
    register_keeping_for(state, id, &format!("http://{addr}/hook"), operations);
    keeper
}

/// A receiver with no token, served, registered on `state` under `id` for `operations` (empty: the document operations).
async fn tokenless_receiver(
    state: &kimmy_api::SharedState,
    id: &str,
    operations: &[&str],
) -> Arc<Keeper> {
    let keeper = Arc::new(Keeper::default());
    *keeper.accepts_all.lock() = true;
    let addr = serve(Arc::clone(&keeper)).await;
    let meta = state
        .engine
        .create_system_collection("__kimmy", "__webhooks")
        .unwrap_or_else(|_| state.engine.get_collection("__kimmy", "__webhooks").unwrap());
    state
        .engine
        .insert(
            &meta,
            doc! {
                "_id": id,
                "database": "shop",
                "collection": "orders",
                "url": format!("http://{addr}/hook"),
                "operations": operations.iter().map(|o| o.to_string()).collect::<Vec<_>>(),
                "secret": HOOK_SECRET,
                "receiverToken": false,
                "createdBy": "root",
                "createdMs": 1i64,
            },
        )
        .unwrap();
    keeper
}

/// FS-6a's five two-member worlds (the probe's, as the manager gave them: the probe measured the change stream, which
/// sends in ARRIVAL order, so the webhook's form has a delivery pass BETWEEN the two arrivals). Members A (which
/// delivers) and B of a `field` collection hold document 1 (none in world 5). B writes first (t1); A, which has not heard
/// it, writes later (t2) (in world 2, A deletes first and B writes later: there A ends wrong by the order of the writes
/// themselves); A's receiver is registered and A passes, sending its own write; only then does B's write reach
/// A, and A passes again. Answers A's state and the document-1 entries A delivers in the order they reached it (its own,
/// then B's; a premise filters them by `entries_for_delivery`, the dispatcher's own walk), with the receiver and B.
async fn fs6a_world(
    world: u8,
    id: &str,
) -> (
    kimmy_api::SharedState,
    tempfile::TempDir,
    kimmy_api::SharedState,
    tempfile::TempDir,
    Arc<Keeper>,
    Vec<kimmy_core::OplogEntry>,
) {
    let (da, db) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let (a, b) = (state_for(&da), state_for(&db));
    let on_a = field_orders(&a);
    let x = kimmy_core::DocId::Int64(1);
    if world != 5 {
        a.engine.insert(&on_a, doc! { "_id": 1, "a": 0, "b": 0 }).unwrap();
    }
    replicate(&b, &a);
    let on_b = b.engine.get_collection("shop", "orders").unwrap();
    later();
    // The earlier write, at t1 (B's, but for world 2).
    match world {
        // Different fields: B writes `b`.
        1 => {
            b.engine.replace(&on_b, &x, doc! { "_id": 1, "a": 0, "b": 1 }, false).unwrap();
        }
        // The same field: B writes `a`, 2.
        4 => {
            b.engine.replace(&on_b, &x, doc! { "_id": 1, "a": 2, "b": 0 }, false).unwrap();
        }
        // A delete, then an update elsewhere: A's delete is the earlier, so that the member that ends wrong (by the
        // order the two reach it) is A, the one that delivers.
        2 => assert!(a.engine.delete(&on_a, &x).unwrap(), "premise: A deletes document 1"),
        // An update elsewhere, then a delete: B's update is the earlier.
        3 => {
            b.engine.replace(&on_b, &x, doc! { "_id": 1, "a": 0, "b": 1 }, false).unwrap();
        }
        _ => {
            b.engine.insert(&on_b, doc! { "_id": 1, "b": 2 }).unwrap();
        }
    }
    later();
    // The later write, at t2, not having heard the earlier (A's, but for world 2).
    match world {
        // Different fields: A writes `a`.
        1 => {
            a.engine.replace(&on_a, &x, doc! { "_id": 1, "a": 1, "b": 0 }, false).unwrap();
        }
        // B writes `b`.
        2 => {
            b.engine.replace(&on_b, &x, doc! { "_id": 1, "a": 0, "b": 1 }, false).unwrap();
        }
        3 => assert!(a.engine.delete(&on_a, &x).unwrap(), "premise: A deletes document 1"),
        // The same field: A writes `a`, 1.
        4 => {
            a.engine.replace(&on_a, &x, doc! { "_id": 1, "a": 1, "b": 0 }, false).unwrap();
        }
        _ => {
            a.engine.insert(&on_a, doc! { "_id": 1, "a": 1 }).unwrap();
        }
    }
    let keeper = keeping_receiver(&a, id, &[]).await;
    fresh_pass(&a, node(0xAA)).await;
    let mine = own_entries(&a.engine);
    b.engine.apply_batch(&mine).unwrap();
    a.engine.apply_batch(&own_entries(&b.engine)).unwrap();
    fresh_pass(&a, node(0xAA)).await;
    fresh_pass(&a, node(0xAA)).await;
    let delivered: std::collections::HashSet<kimmy_core::Stamp> = a
        .engine
        .entries_for_delivery(Hlc::ZERO, 100_000, WalkScope::Background)
        .unwrap()
        .entries
        .into_iter()
        .map(|e| e.stamp)
        .collect();
    let arrived: Vec<kimmy_core::OplogEntry> = mine
        .into_iter()
        .chain(own_entries(&b.engine))
        .filter(|e| {
            e.collection == kimmy_core::CollectionId::derive("shop", "orders")
                && e.kind.is_document()
                && delivered.contains(&e.stamp)
        })
        .collect();
    (a, da, b, db, keeper, arrived)
}

/// FS-6a (7n 7.2, HP; the tester's five cases are the probe's five two-member worlds, as ruled; one test a world, the
/// tester's SHOULD 1 on rev 2, so each world is shown red at base on its own). Through the dispatcher, with a real socket
/// and a keeping receiver, the delivering member A is the one that ENDED WRONG: what the document-1 entries it delivers,
/// with their own bodies and names in the order they reached it, would leave a receiver holding is not what it holds
/// (PREMISE, read from the stored entries and the stored document). CLAIM: the receiver ends holding what A holds.
async fn fs6a(world: u8, name: &str) {
    let (a, _da, _b, _db, keeper, arrived) = fs6a_world(world, "wh2_fs6a").await;
    assert_ne!(
        entry_bodies_leave(&arrived, 1),
        stored_of(&a, 1),
        "premise (world {world}, {name}): A ended wrong: its delivered entries, in the order they reached it, leave \
         other than it holds: {arrived:?}"
    );

    let applied = keeper.applied.lock().clone();
    assert_eq!(
        mirror_of(&applied, 1),
        stored_of(&a, 1),
        "CLAIM (world {world}, {name}): the receiver ends holding what the delivering member holds: {applied:#?}"
    );
}

/// FS-6a1, [`fs6a`]'s world 1: B writes `b`, A writes `a`.
#[tokio::test]
async fn a_keeping_receiver_ends_as_the_member_after_writes_of_different_fields() {
    fs6a(1, "different fields").await;
}

/// FS-6a2, [`fs6a`]'s world 2: A deletes, then B writes `b`.
#[tokio::test]
async fn a_keeping_receiver_ends_as_the_member_after_a_delete_then_an_update_elsewhere() {
    fs6a(2, "a delete, then an update elsewhere").await;
}

/// FS-6a3, [`fs6a`]'s world 3: B writes `b`, then A deletes; B's write reaches A after A has sent its delete.
#[tokio::test]
async fn a_keeping_receiver_ends_as_the_member_after_an_update_elsewhere_then_a_delete() {
    fs6a(3, "an update elsewhere, then a delete").await;
}

/// FS-6a4, [`fs6a`]'s world 4: B writes `a` 2, then A writes `a` 1.
#[tokio::test]
async fn a_keeping_receiver_ends_as_the_member_after_writes_of_the_same_field() {
    fs6a(4, "the same field").await;
}

/// FS-6a5, [`fs6a`]'s world 5: B and A each insert document 1.
#[tokio::test]
async fn a_keeping_receiver_ends_as_the_member_after_two_inserts_of_one_id() {
    fs6a(5, "two inserts of one _id").await;
}

/// FS-6b (7n 7.2). The world (the tester's S4): a `field` collection; document 1 inserted, written again (an update or
/// replace entry) and then deleted, all before the first delivery, so that the stored record says no document stands
/// and every entry of document 1 is shown as a `delete`, the `Delete` entry's own among them. A subscription that lists
/// `delete` alone. PREMISES, read from the stored entries and record: the second write is not logged as a delete; the
/// removal is logged as one (and is wanted by its kind, so the claim names the OTHER entry); document 1 does not stand.
/// CLAIM: the removal that arrives under the second write's entry is told, as `delete`.
#[tokio::test]
async fn an_operations_list_of_delete_alone_is_told_a_removal_under_another_entry_kind() {
    let dir = tempfile::tempdir().unwrap();
    let state = state_for(&dir);
    let meta = field_orders(&state);
    let x = kimmy_core::DocId::Int64(1);
    state.engine.insert(&meta, doc! { "_id": 1, "v": 1 }).unwrap();
    later();
    state.engine.replace(&meta, &x, doc! { "_id": 1, "v": 2 }, false).unwrap();
    later();
    assert!(state.engine.delete(&meta, &x).unwrap(), "premise: document 1 is deleted");
    let writes = document_entries(&state.engine);
    let second: Vec<&kimmy_core::OplogEntry> = writes
        .iter()
        .filter(|e| !matches!(e.kind, kimmy_core::OpKind::Insert | kimmy_core::OpKind::Delete))
        .collect();
    assert_eq!(
        second.len(),
        1,
        "premise: document 1's second write is logged as an update or a replace, not a delete: {writes:?}"
    );
    assert!(
        writes.iter().any(|e| e.kind == kimmy_core::OpKind::Delete),
        "premise: the removal is logged as a delete too: {writes:?}"
    );
    assert!(!holds(&state.engine, 1), "premise: the stored record says document 1 does not stand");

    let keeper = keeping_receiver(&state, "wh2_fs6b", &["delete"]).await;
    fresh_pass(&state, node(0xAA)).await;
    fresh_pass(&state, node(0xAA)).await;

    let applied = keeper.applied.lock().clone();
    assert!(
        event_of(&applied, second[0]).is_some_and(|e| e["operationType"] == "delete"),
        "CLAIM: the removal that arrives under the {:?} entry is told, as `delete`: {applied:#?}",
        second[0].kind
    );
}

/// FS-6f, a GUARD (7n 4 and 7.2). The world (the tester's S4): a `field` collection and a subscription that lists
/// `insert`; document 1 inserted, then written 65 times more (more than a batch, 64), each an update or replace whose
/// SENT name, document 1 standing, is its own and not listed; then document 2 inserted. PREMISES, read from the stored
/// entries and record: the 65 entries are logged as updates or replaces; document 1 stands. CLAIM: document 2's insert is
/// delivered, within six passes.
#[tokio::test]
async fn more_than_a_batch_of_unlisted_sent_names_then_a_listed_one_is_delivered() {
    let dir = tempfile::tempdir().unwrap();
    let state = state_for(&dir);
    let meta = field_orders(&state);
    let x = kimmy_core::DocId::Int64(1);
    state.engine.insert(&meta, doc! { "_id": 1, "n": -1 }).unwrap();
    for n in 0..65i64 {
        state.engine.replace(&meta, &x, doc! { "_id": 1, "n": n }, false).unwrap();
    }
    state.engine.insert(&meta, doc! { "_id": 2, "n": 0 }).unwrap();
    let unlisted = document_entries(&state.engine)
        .iter()
        .filter(|e| {
            matches!(e.kind, kimmy_core::OpKind::Update | kimmy_core::OpKind::Replace)
                && e.doc_id == Some(x.clone())
        })
        .count();
    assert_eq!(unlisted, 65, "premise: 65 entries of document 1 are updates or replaces");
    assert!(
        holds(&state.engine, 1),
        "premise: document 1 stands, so each is sent under its own name"
    );

    let keeper = keeping_receiver(&state, "wh2_fs6f", &["insert"]).await;
    for _ in 0..6 {
        fresh_pass(&state, node(0xAA)).await;
        if keeper.applied_ids().contains(&"2".to_string()) {
            break;
        }
    }

    assert!(
        keeper.applied_ids().contains(&"2".to_string()),
        "CLAIM: document 2's insert is delivered, within six passes: {:?}",
        keeper.applied_ids()
    );
}

/// The marked text of FS-6h's entries.
const FS6H_TEXT: &str = "wh2-fs6h-the-entrys-body";

/// FS-6h (7n 4 and 7.2): a `field` entry of a life dropped before delivery is history here (the removal's `invalidate`
/// after it is pair 3's, M1). Document 1 is written twice, the collection is dropped before either entry is delivered,
/// and the name is made again, so a row stands and both entries are at or below its drop record. PREMISE: the new row was
/// made above both entries. CLAIM: each goes out BARE: under its own name, with `documentKey` and no `fullDocument`, and
/// no request carries the entries' text.
#[tokio::test]
async fn a_field_entry_of_a_life_dropped_before_delivery_goes_out_bare() {
    let dir = tempfile::tempdir().unwrap();
    let state = state_for(&dir);
    let meta = field_orders(&state);
    let x = kimmy_core::DocId::Int64(1);
    state.engine.insert(&meta, doc! { "_id": 1, "t": FS6H_TEXT }).unwrap();
    later();
    state.engine.replace(&meta, &x, doc! { "_id": 1, "t": FS6H_TEXT, "n": 2 }, false).unwrap();
    let written = document_entries(&state.engine);
    later();
    assert!(
        state.engine.drop_collection("shop", "orders").unwrap(),
        "premise: the collection is dropped"
    );
    state.engine.finish_purges_now().unwrap();
    later();
    let remade = field_orders(&state);
    assert!(
        written.len() == 2 && written.iter().all(|e| e.stamp.hlc < remade.created),
        "premise: the name is made again above both entries (history here): {written:?}, {:?}",
        remade.created
    );

    let keeper = keeping_receiver(&state, "wh2_fs6h", &[]).await;
    fresh_pass(&state, node(0xAA)).await;
    fresh_pass(&state, node(0xAA)).await;

    let applied = keeper.applied.lock().clone();
    assert!(
        written.iter().all(|entry| event_of(&applied, entry).is_some_and(|e| {
            e["operationType"] == own_name(entry.kind)
                && e["documentKey"]["_id"] == 1
                && e.get("fullDocument").is_none()
        })),
        "CLAIM: each entry goes out bare, under its own name, with `documentKey` and no `fullDocument`: {applied:#?}"
    );
    assert!(!bodies(&keeper).contains(FS6H_TEXT), "CLAIM: no request carries the entries' text");
}

/// FS-9's marked texts and its caps.
const FS9_BLOB: usize = 3_000;

/// FS-9, a GUARD with a `field` leg (7n 4 and 7.2; draft 6b, S2: the count is of the read of the STORED DOCUMENT RECORD
/// of a standing life; the test of whether an entry is a dropped life's is not counted).
/// - `document`, a standing life: CLAIMS: each event is its entry's own image; no stored document was read for them.
/// - `document`, oversized: CLAIM: the event still goes, with `fullDocumentOmitted` and no `fullDocument`.
/// - `field`: the STORED document over the cap with the entry's body under it (PREMISE, read from the stored entry and
///   document). CLAIM: the event, judged on what is sent, goes stripped.
/// - Q5 (the manager's ruling): CLAIM: each stripped event says `omittedReason: "payloadTooLarge"`.
///
/// The read counter's positive control, in this row (the tester's N4 on rev 2): one `field` S2 read on this thread moves
/// it by one (PREMISE), so the `document` leg's unmoved counter is a read not made, not a counter that cannot move.
#[tokio::test]
async fn a_document_collections_event_is_the_entrys_and_reads_no_stored_document() {
    {
        let dir = tempfile::tempdir().unwrap();
        let state = state_for(&dir);
        let meta = field_orders(&state);
        state.engine.insert(&meta, doc! { "_id": 1, "v": "control" }).unwrap();
        let reads = document_reads();
        state
            .engine
            .shown_for_delivery(&own_entry(&state.engine, kimmy_core::OpKind::Insert, 1), None)
            .unwrap();
        assert_eq!(
            document_reads(),
            reads + 1,
            "CLAIM (the control): one `field` S2 read on this thread moves the counter"
        );
    }
    let mut stripped = Vec::new();
    {
        let dir = tempfile::tempdir().unwrap();
        let state = state_for(&dir);
        let meta = document_orders(&state);
        state.engine.insert(&meta, doc! { "_id": 1, "v": "first" }).unwrap();
        later();
        state
            .engine
            .replace(&meta, &kimmy_core::DocId::Int64(1), doc! { "_id": 1, "v": "second" }, false)
            .unwrap();
        let written = document_entries(&state.engine);
        let keeper = keeping_receiver(&state, "wh2_fs9_doc", &[]).await;
        let reads = document_reads();
        fresh_pass(&state, node(0xAA)).await;
        fresh_pass(&state, node(0xAA)).await;
        let read = document_reads() - reads;

        let applied = keeper.applied.lock().clone();
        assert!(
            written.len() == 2
                && written.iter().all(|entry| event_of(&applied, entry).is_some_and(|e| {
                    e["operationType"] == own_name(entry.kind)
                        && Some(&e["fullDocument"])
                            == entry
                                .document()
                                .ok()
                                .flatten()
                                .map(|d| kimmy_api::json::document_to_json(&d))
                                .as_ref()
                })),
            "CLAIM (`document`, a standing life): each event is its entry's own image: {applied:#?}"
        );
        assert_eq!(
            read, 0,
            "CLAIM (`document`, a standing life): no stored document was read for them"
        );
    }
    {
        let dir = tempfile::tempdir().unwrap();
        let state = state_for(&dir);
        let meta = document_orders(&state);
        state.engine.insert(&meta, doc! { "_id": 1, "blob": "x".repeat(4_000) }).unwrap();
        let keeper = keeping_receiver(&state, "wh2_fs9_big", &[]).await;
        let limits = dispatch::Limits { max_payload_bytes: 1_000, ..dispatch::Limits::default() };
        pass_under(&state, node(0xAA), limits).await;

        let applied = keeper.applied.lock().clone();
        let event = applied.iter().find(|e| e["documentKey"]["_id"] == 1).cloned();
        assert!(
            event.as_ref().is_some_and(|e| e["fullDocumentOmitted"] == true
                && e.get("fullDocument").is_none()
                && e["operationType"] == "insert"),
            "CLAIM (`document`, oversized): the event still goes, with `fullDocumentOmitted` and no `fullDocument`: \
             {applied:#?}"
        );
        stripped.extend(event);
    }
    {
        let dir = tempfile::tempdir().unwrap();
        let state = state_for(&dir);
        let meta = field_orders(&state);
        state.engine.insert(&meta, doc! { "_id": 1, "v": "small" }).unwrap();
        later();
        state
            .engine
            .replace(
                &meta,
                &kimmy_core::DocId::Int64(1),
                doc! { "_id": 1, "v": "small", "blob": "y".repeat(FS9_BLOB) },
                false,
            )
            .unwrap();
        let first = own_entry(&state.engine, kimmy_core::OpKind::Insert, 1);
        let body = first.document().ok().flatten().map(|d| kimmy_api::json::document_to_json(&d));
        assert!(
            body.as_ref().is_some_and(|b| b.to_string().len() < 200)
                && stored_of(&state, 1).is_some_and(|d| d.to_string().len() > FS9_BLOB),
            "premise: the insert entry's body is under the cap and the stored document over it: {body:?}"
        );
        let keeper = keeping_receiver(&state, "wh2_fs9_field", &[]).await;
        let limits = dispatch::Limits { max_payload_bytes: 2_000, ..dispatch::Limits::default() };
        pass_under(&state, node(0xAA), limits).await;

        let applied = keeper.applied.lock().clone();
        let event = event_of(&applied, &first).cloned();
        assert!(
            event.as_ref().is_some_and(
                |e| e["fullDocumentOmitted"] == true && e.get("fullDocument").is_none()
            ),
            "CLAIM (`field`): the event, judged on the stored document it sends, goes stripped: {applied:#?}"
        );
        stripped.extend(event);
    }
    assert!(
        stripped.len() == 2 && stripped.iter().all(|e| e["omittedReason"] == "payloadTooLarge"),
        "CLAIM (Q5): each stripped event says `omittedReason: \"payloadTooLarge\"`: {stripped:#?}"
    );
}

/// The marked text of WH-17's entry.
const WH17_TEXT: &str = "wh2-wh17-the-entrys-body";

/// WH-17 (W8), a GREEN pin (7n 4 and 7.2), `field`: document 1's stored record is made unreadable (the `test-hooks`
/// seam; its header decodes, its body does not). CLAIMS: nothing of the subscription is sent (so nothing of the entry's
/// body); the position and the token are unmoved; once the record is put back, a later pass delivers.
#[tokio::test]
async fn an_unreadable_record_sends_nothing_and_a_later_pass_delivers() {
    let dir = tempfile::tempdir().unwrap();
    let state = state_for(&dir);
    let meta = field_orders(&state);
    let x = kimmy_core::DocId::Int64(1);
    state.engine.insert(&meta, doc! { "_id": 1, "t": WH17_TEXT }).unwrap();
    let keeper = keeping_receiver(&state, "wh2_wh17", &[]).await;
    let raw = state
        .engine
        .make_record_unreadable_for_tests(&meta, &x)
        .unwrap()
        .expect("premise: document 1's record stood, and is made unreadable");

    fresh_pass(&state, node(0xAA)).await;
    fresh_pass(&state, node(0xAA)).await;

    assert!(
        keeper.seen().is_empty(),
        "CLAIM: nothing of the subscription is sent: {:?}",
        keeper.seen()
    );
    assert!(
        keeper.held().is_none() && coverage_of(&state.engine, "wh2_wh17").is_none(),
        "CLAIM: the position and the token are unmoved"
    );

    state.engine.put_record_back_for_tests(&meta, &x, &raw).unwrap();
    fresh_pass(&state, node(0xAA)).await;

    assert!(
        keeper.applied_ids().contains(&"1".to_string()),
        "CLAIM: once the record is put back, a later pass delivers: {:?}",
        keeper.seen()
    );
}

/// WH-42's marked texts: w1's and w2's.
const WH42_W1: &str = "wh2-wh42-w1-text";
const WH42_W2: &str = "wh2-wh42-w2-text";

/// WH-42's world (7n 4 and 7.2): a `document` collection; w1 and w2 (documents 1 and 2, each with a marked text) are
/// written and the collection dropped before either is delivered; where `remade`, the name is made again, so a row
/// stands and w1 and w2 are history. PREMISES: both are written; the removal is complete; where `remade`, the new row
/// was made above both. Delivered to a keeping receiver, or to one with no token. Answers w1's and w2's entries, the
/// events the receiver applied, and every request body as text.
async fn wh42(remade: bool, keeping: bool) -> (Vec<kimmy_core::OplogEntry>, Vec<Value>, String) {
    let dir = tempfile::tempdir().unwrap();
    let state = state_for(&dir);
    let meta = document_orders(&state);
    state.engine.insert(&meta, doc! { "_id": 1, "t": WH42_W1 }).unwrap();
    state.engine.insert(&meta, doc! { "_id": 2, "t": WH42_W2 }).unwrap();
    let written = document_entries(&state.engine);
    assert_eq!(written.len(), 2, "premise: w1 and w2 are written: {written:?}");
    later();
    assert!(
        state.engine.drop_collection("shop", "orders").unwrap(),
        "premise: the collection is dropped"
    );
    state.engine.finish_purges_now().unwrap();
    if remade {
        later();
        let row = document_orders(&state);
        assert!(
            written.iter().all(|e| e.stamp.hlc < row.created),
            "premise: the name is made again above w1 and w2"
        );
    }
    assert!(
        !holds(&state.engine, 1) && !holds(&state.engine, 2),
        "premise: the removal is complete"
    );
    let keeper = if keeping {
        keeping_receiver(&state, "wh2_wh42", &[]).await
    } else {
        tokenless_receiver(&state, "wh2_wh42", &[]).await
    };
    fresh_pass(&state, node(0xAA)).await;
    fresh_pass(&state, node(0xAA)).await;
    let applied = keeper.applied.lock().clone();
    (written, applied, bodies(&keeper))
}

/// WH-42's claims (the manager's M1: the `invalidate` after them is pair 3's): w1 then w2 are delivered, each BARE (its
/// own name, `documentKey`, no `fullDocument`), and NEITHER MARKED TEXT IS IN ANY REQUEST BODY.
fn assert_wh42(leg: &str, written: &[kimmy_core::OplogEntry], applied: &[Value], bodies: &str) {
    let ours: Vec<&Value> = applied.iter().filter(|e| e["operationType"] != "invalidate").collect();
    assert!(
        ours.len() == 2
            && written.iter().zip(&ours).all(|(entry, e)| {
                e["eventId"] == dispatch::event_id(entry).as_str()
                    && e["operationType"] == own_name(entry.kind)
                    && e["documentKey"]["_id"]
                        == entry
                            .doc_id
                            .as_ref()
                            .map_or(Value::Null, |id| kimmy_api::json::bson_to_json(&id.to_bson()))
                    && e.get("fullDocument").is_none()
            }),
        "CLAIM ({leg}): w1 then w2 are delivered, each bare: its own name, `documentKey`, no `fullDocument`: {ours:#?}"
    );
    assert!(
        !bodies.contains(WH42_W1) && !bodies.contains(WH42_W2),
        "CLAIM ({leg}): neither marked text is in any request body: {bodies}"
    );
}

/// WH-42 (a), no row: a keeping receiver, then one with no token.
#[tokio::test]
async fn a_dropped_lifes_document_entries_go_bare_with_no_row() {
    for (keeping, leg) in
        [(true, "no row, a keeping receiver"), (false, "no row, a receiver with no token")]
    {
        let (written, applied, bodies) = wh42(false, keeping).await;
        assert_wh42(leg, &written, &applied, &bodies);
    }
}

/// WH-42 (b), the name made again: a keeping receiver, then one with no token.
#[tokio::test]
async fn a_dropped_lifes_document_entries_go_bare_with_the_name_made_again() {
    for (keeping, leg) in [
        (true, "the name made again, a keeping receiver"),
        (false, "the name made again, a receiver with no token"),
    ] {
        let (written, applied, bodies) = wh42(true, keeping).await;
        assert_wh42(leg, &written, &applied, &bodies);
    }
}

/// WH-32 and WH-44's marked texts (draft 6b, S4): the lost write's value and the new life's document at that path.
const LOST_TEXT: &str = "wh2-the-lost-value";
const NEW_LIFE_TEXT: &str = "wh2-the-new-lifes-value";

/// WH-32 (a)'s world (draft 5; unit ST's NR-23 world, `field`), on the delivering member M (`m`, the webhook state's
/// engine): M has written X's field `x` (its winner). P's older write of `x` (holding [`LOST_TEXT`]) lost to it on M0,
/// which reported it. Q drops the collection (D), which M has not heard. M then takes M0's report, relayed, and reports
/// the loss itself, stamped after D by its clock, over a lost write at or below D; then D (and M finishes its purge);
/// and, where `remade` (leg (a)), Q's new life of the name, with X holding [`NEW_LIFE_TEXT`] at `x`; otherwise (leg (b))
/// no row. PREMISES: each stamp's order (the report's entry is NOT history, its lost write IS); where `remade`, the new
/// row stands. Answers the lost write's stamp as an event writes it.
fn an_ended_lifes_report(m: &Engine, remade: bool) -> String {
    use kimmy_core::{DocId, MergePolicy, OpKind, OplogEntry};
    let coll = m.create_collection_with_policy("shop", "orders", MergePolicy::Field, None).unwrap();
    let own = |e: &Engine| -> Vec<OplogEntry> {
        everything(e).into_iter().filter(|x| x.stamp.node == e.node_id()).collect()
    };
    let x = DocId::Int64(1);
    m.insert(&coll, doc! { "_id": 1, "x": "first" }).unwrap();
    let dirs: Vec<tempfile::TempDir> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
    let (p, m0, q) = (
        Engine::open(&dirs[0].path().join("p.redb")).unwrap(),
        Engine::open(&dirs[1].path().join("m0.redb")).unwrap(),
        Engine::open(&dirs[2].path().join("q.redb")).unwrap(),
    );
    for other in [&p, &m0, &q] {
        other.apply_batch(&everything(m)).unwrap();
    }
    std::thread::sleep(std::time::Duration::from_millis(20));
    p.replace(
        &p.get_collection("shop", "orders").unwrap(),
        &x,
        doc! { "_id": 1, "x": LOST_TEXT },
        false,
    )
    .unwrap();
    let lost = own(&p).pop().unwrap();
    std::thread::sleep(std::time::Duration::from_millis(20));
    m.replace(&coll, &x, doc! { "_id": 1, "x": "won" }, false).unwrap();
    let won = own(m).pop().unwrap();
    m0.apply_batch(&[won.clone(), lost.clone()]).unwrap();
    let relayed: Vec<OplogEntry> =
        own(&m0).into_iter().filter(|e| e.kind.is_loss_record()).collect();
    assert!(!relayed.is_empty(), "premise: M0 reported the loss");
    q.apply_batch(std::slice::from_ref(&won)).unwrap();
    std::thread::sleep(std::time::Duration::from_millis(20));
    assert!(q.drop_collection("shop", "orders").unwrap(), "premise: Q drops the collection");
    q.finish_purges_now().unwrap();
    let dropped: Vec<OplogEntry> = everything(&q)
        .into_iter()
        .filter(|e| e.kind == OpKind::DropCollection && e.collection == coll.id)
        .collect();
    assert_eq!(dropped.len(), 1, "premise: D's entry");
    let d = dropped[0].stamp;
    assert!(lost.stamp.hlc <= d.hlc, "premise: the lost write is at or below D");
    std::thread::sleep(std::time::Duration::from_millis(20));
    m.apply_batch(&relayed).unwrap();
    m.apply_batch(&dropped).unwrap();
    m.finish_purges_now().unwrap();
    if remade {
        std::thread::sleep(std::time::Duration::from_millis(20));
        q.create_collection_with_policy("shop", "orders", MergePolicy::Field, None).unwrap();
        q.insert(
            &q.get_collection("shop", "orders").unwrap(),
            doc! { "_id": 1, "x": NEW_LIFE_TEXT },
        )
        .unwrap();
        let new_life: Vec<OplogEntry> = own(&q)
            .into_iter()
            .filter(|e| e.collection == coll.id && e.stamp.hlc > d.hlc)
            .collect();
        m.apply_batch(&new_life).unwrap();
        assert!(
            m.get_collection("shop", "orders").is_ok_and(|c| c.created > d.hlc),
            "premise: the new life's row stands"
        );
    }
    let report = own(m)
        .into_iter()
        .find(|e| e.kind.is_loss_record())
        .expect("premise: M reported the loss itself");
    assert!(
        report.stamp.hlc > d.hlc,
        "premise: M's report is stamped above D (its entry is not history)"
    );
    format!("{}-{}-{}", lost.stamp.hlc, lost.stamp.node, lost.stamp.epoch.to_hex())
}

/// The `conflictResolved` events `applied` holds.
fn reports_in(applied: &[Value]) -> Vec<Value> {
    applied.iter().filter(|e| e["operationType"] == "conflictResolved").cloned().collect()
}

/// WH-32's claims, on a keeping receiver's report of an ended life: `winner` is `{valueOmitted: true, omittedReason:
/// "historyEntry"}` (no stamp, no value, not `null`), and H is unmoved by the request that carried it.
async fn assert_wh32(remade: bool, leg: &str) {
    let dir = tempfile::tempdir().unwrap();
    let state = state_for(&dir);
    an_ended_lifes_report(&state.engine, remade);
    let keeper = keeping_receiver(&state, "wh2_wh32", &["conflictResolved"]).await;
    fresh_pass(&state, node(0xAA)).await;
    fresh_pass(&state, node(0xAA)).await;

    let applied = keeper.applied.lock().clone();
    let reports = reports_in(&applied);
    assert!(
        !reports.is_empty()
            && reports.iter().all(|r| {
                r["winner"]
                    == serde_json::json!({ "valueOmitted": true, "omittedReason": "historyEntry" })
            }),
        "CLAIM ({leg}): `winner` is {{valueOmitted: true, omittedReason: \"historyEntry\"}}: no stamp, no value, not \
         null: {reports:#?}"
    );
    let carried = keeper
        .seen()
        .into_iter()
        .filter(|s| s.status == 200 && !reports_in(&events_of(s)).is_empty())
        .collect::<Vec<_>>();
    assert!(
        !carried.is_empty()
            && carried.iter().all(|s| {
                h_of(to_of(s).and_then(read_token).as_ref())
                    == h_of(from_of(s).and_then(read_token).as_ref())
            }),
        "CLAIM ({leg}): H is unmoved by the request that carried the report: {carried:?}"
    );
}

/// WH-32 (a), a GREEN pin (draft 5, Q2): the report minted above an unheard drop, the name made again.
#[tokio::test]
async fn an_ended_lifes_report_minted_above_an_unheard_drop_omits_the_winner() {
    assert_wh32(true, "the name made again").await;
}

/// WH-32 (b), a GREEN pin (draft 5, Q2): the collection gone, no row.
#[tokio::test]
async fn an_ended_lifes_report_with_no_row_omits_the_winner() {
    assert_wh32(false, "no row").await;
}

/// WH-44's claims (draft 6b, S4), on WH-32 (a)'s world with its marked texts: NEITHER MARKED TEXT IS IN ANY REQUEST
/// BODY; `loser` is `{stamp, valueOmitted: true, omittedReason: "historyEntry"}` with no `truncated`; `winner` is
/// `{valueOmitted: true, omittedReason: "historyEntry"}` with no stamp.
async fn assert_wh44(keeping: bool, leg: &str) {
    let dir = tempfile::tempdir().unwrap();
    let state = state_for(&dir);
    let lost_stamp = an_ended_lifes_report(&state.engine, true);
    let keeper = if keeping {
        keeping_receiver(&state, "wh2_wh44", &["conflictResolved"]).await
    } else {
        tokenless_receiver(&state, "wh2_wh44", &["conflictResolved"]).await
    };
    fresh_pass(&state, node(0xAA)).await;
    fresh_pass(&state, node(0xAA)).await;

    let text = bodies(&keeper);
    assert!(
        !text.contains(LOST_TEXT) && !text.contains(NEW_LIFE_TEXT),
        "CLAIM ({leg}): neither marked text is in any request body: {text}"
    );
    let applied = keeper.applied.lock().clone();
    let reports = reports_in(&applied);
    let mine = reports.iter().find(|r| r["loser"]["stamp"] == lost_stamp.as_str());
    assert!(
        mine.is_some_and(|r| r["loser"]
            == serde_json::json!({ "stamp": lost_stamp, "valueOmitted": true, "omittedReason": "historyEntry" })),
        "CLAIM ({leg}): `loser` is {{stamp, valueOmitted: true, omittedReason: \"historyEntry\"}}, with no `truncated`: \
         {reports:#?}"
    );
    assert!(
        mine.is_some_and(|r| r["winner"]
            == serde_json::json!({ "valueOmitted": true, "omittedReason": "historyEntry" })),
        "CLAIM ({leg}): `winner` is {{valueOmitted: true, omittedReason: \"historyEntry\"}}, with no stamp: {reports:#?}"
    );
}

/// WH-44 (a), a GREEN pin (draft 6b, S4; Q2): a keeping receiver.
#[tokio::test]
async fn an_ended_lifes_report_carries_no_document_content_to_a_keeping_receiver() {
    assert_wh44(true, "a keeping receiver").await;
}

/// WH-44 (b), a GREEN pin on the base (the tester's S1: the order of the two reasons can be wrong only in the cure or a
/// plant): a receiver with no token. Its report of an ended life says `historyEntry`, never `noReceiverToken`.
#[tokio::test]
async fn an_ended_lifes_report_carries_no_document_content_to_a_receiver_with_no_token() {
    assert_wh44(false, "a receiver with no token").await;
}

/// WH-30's marked text.
const WH30_TEXT: &str = "wh2-wh30-the-document";

/// WH-30 (W14, W17; 7n 6.5 and 7.5): subscriptions with no `receiverToken`, a leg each, `field` and `document`. Document 1
/// is inserted and written again; in the `field` leg document 2 is also inserted and deleted, so that S2 would name its
/// insert `delete` (the name from the member's state differs from the entry's: the plant note). CLAIMS: no event carries
/// `fullDocument`, nor the document's text; each carries `documentOmitted: "noReceiverToken"`, `documentKey` and its
/// entry's own name; no S2 read is made (ST's counter unmoved, the tester's S5: with a positive control in the same row,
/// one `field` S2 read that moves it).
#[tokio::test]
async fn a_tokenless_receiver_is_sent_no_document_in_either_policy() {
    for field in [true, false] {
        let leg = if field { "`field`" } else { "`document`" };
        let dir = tempfile::tempdir().unwrap();
        let state = state_for(&dir);
        let meta = if field { field_orders(&state) } else { document_orders(&state) };
        state.engine.insert(&meta, doc! { "_id": 1, "t": WH30_TEXT }).unwrap();
        later();
        state
            .engine
            .replace(
                &meta,
                &kimmy_core::DocId::Int64(1),
                doc! { "_id": 1, "t": WH30_TEXT, "n": 2 },
                false,
            )
            .unwrap();
        if field {
            later();
            state.engine.insert(&meta, doc! { "_id": 2, "t": WH30_TEXT }).unwrap();
            later();
            assert!(
                state.engine.delete(&meta, &kimmy_core::DocId::Int64(2)).unwrap(),
                "premise: document 2 is deleted"
            );
            assert!(
                !holds(&state.engine, 2),
                "premise: no document 2 stands, so S2 would name its insert `delete`"
            );
            let reads = document_reads();
            state
                .engine
                .shown_for_delivery(&own_entry(&state.engine, kimmy_core::OpKind::Insert, 1), None)
                .unwrap();
            assert_eq!(
                document_reads(),
                reads + 1,
                "CLAIM (the positive control): one `field` S2 read on this thread moves the counter"
            );
        }
        let written = document_entries(&state.engine);
        let keeper = tokenless_receiver(&state, "wh2_wh30", &[]).await;
        let reads = document_reads();
        fresh_pass(&state, node(0xAA)).await;
        fresh_pass(&state, node(0xAA)).await;
        let read = document_reads() - reads;

        let applied = keeper.applied.lock().clone();
        assert!(
            !applied.is_empty()
                && applied.iter().all(|e| e.get("fullDocument").is_none())
                && !bodies(&keeper).contains(WH30_TEXT),
            "CLAIM ({leg}): no event carries `fullDocument`, nor the document's text: {applied:#?}"
        );
        assert!(
            written.iter().all(|entry| event_of(&applied, entry).is_some_and(|e| {
                e["documentOmitted"] == "noReceiverToken"
                    && e["documentKey"]["_id"].is_number()
                    && e["operationType"] == own_name(entry.kind)
            })),
            "CLAIM ({leg}): each carries `documentOmitted: \"noReceiverToken\"`, `documentKey` and its entry's own name: \
             {applied:#?}"
        );
        assert_eq!(read, 0, "CLAIM ({leg}): no S2 read is made");
    }
}

/// WH-30g, a GUARD (7n 7.5): the same with `receiverToken: true`, a leg each, `field` and `document`, one insert (whose
/// body is what stands). CLAIM: the event carries the document, as stored.
#[tokio::test]
async fn a_keeping_receiver_is_sent_documents_as_s2_says() {
    for field in [true, false] {
        let leg = if field { "`field`" } else { "`document`" };
        let dir = tempfile::tempdir().unwrap();
        let state = state_for(&dir);
        let meta = if field { field_orders(&state) } else { document_orders(&state) };
        state.engine.insert(&meta, doc! { "_id": 1, "t": "wh2-wh30g" }).unwrap();
        let keeper = keeping_receiver(&state, "wh2_wh30g", &[]).await;
        fresh_pass(&state, node(0xAA)).await;

        let applied = keeper.applied.lock().clone();
        assert!(
            stored_of(&state, 1).is_some()
                && applied.iter().any(|e| e["documentKey"]["_id"] == 1
                    && e.get("fullDocument") == stored_of(&state, 1).as_ref()),
            "CLAIM ({leg}): the event carries the document, as stored: {applied:#?}"
        );
    }
}
