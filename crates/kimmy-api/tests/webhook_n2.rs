//! N2: a webhook is a change stream whose client is the receiver. Every delivery carries the token it continues FROM and
//! the token it leads TO, in the signed body; a receiver that keeps a token (`receiverToken: true`) applies a delivery
//! only if `from` is the token it holds, stores `to`, and answers with the token it now holds (`X-Kimmy-Token`);
//! otherwise it applies nothing and answers `412` naming the token it holds, or `none`.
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
                // The receiver takes `from` from the VERIFIED body alone (WH-19's receiver).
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
                    if answer == Answer::LostOnTheWay {
                        return; // applied, and the answer is lost on the way back (WH-4.8 (iii) and (iv))
                    }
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
/// (The leg that sends again an `invalidate` the restored receiver no longer knows is
/// [`a_restored_receiver_naming_a_token_from_before_a_drop_is_sent_the_invalidate_again`].)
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

/// WH-18: two members deliver one subscription at once, the second behind. A delivers document 1 (its own) and document
/// 5 (W's write, which A holds) to a keeping receiver. B, which holds the subscription and document 1 and not W's write,
/// also believes it owns the subscription, and sends from its own place.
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

/// WH-18's premise that what B knows of the token comes from the `412` alone: EVERY progress record of `subscription`
/// that `b` holds, found by a walk of them all and not by one key, is `b`'s own.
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

/// WH-18, the second leg: as the first, but B ALREADY HOLDS W's write when the `412` arrives, so it holds the named token's H and has nothing to
/// wait for. A delivers documents 1 and 5 (W's); B, holding both and the subscription, sends from its own place and is refused `412`; then B is
/// given A's own `orders` entries alone (document 2), and no progress record of A's; A makes no pass after the `412`. PREMISES: A's request carried
/// documents 1 and 5; B's first request was refused `412`, naming what the receiver holds, a token or `none` (the world this leg starts from: a
/// build that sends from its own place is refused); B holds documents 2 and 5; every progress record of the subscription B holds is B's own.
/// CLAIMS: the `412` named a real token, not `none` (the receiver holds A's; a cure output); B's next request carries that token as `from`; it is
/// applied; the receiver never goes back: [1, 5, 2], each once, in order.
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
/// verified body alone). CLAIMS: the retry is applied; the crossed request, judged after it, is refused `412`; each event
/// is applied once.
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

/// `ReadAgain`: an `invalidate` whose reason is `EventsNotRetained` (E3).
fn is_read_again(event: &Value) -> bool {
    event["operationType"] == "invalidate" && event["reason"] == "EventsNotRetained"
}

/// A keeping token as a receiver holds it, decoded, for the fix's premises that read H and `lowest` off the token:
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

/// The drop's `invalidate` in `seen` (what [`assert_the_invalidate`] reads, as a test of one event): an `invalidate`,
/// reason `CollectionDropped`, `clusterTime` T and the `invalidate` id, its `<point>` the `from` the request carried
/// (a keeping receiver).
fn is_the_drop_notice(seen: &Seen, e: &Value, t: Hlc) -> bool {
    let point = point_of_from(from_of(seen).unwrap_or_default());
    e["operationType"] == "invalidate"
        && e["reason"] == "CollectionDropped"
        && e["eventId"].as_str() == Some(the_id(orders_id(), t, &point).as_str())
        && e["clusterTime"].as_str() == Some(t.to_string().as_str())
}

/// WH-63's claims, on B's requests after it takes over: the first carries the drop's `invalidate` (`CollectionDropped`
/// at T, `t`: B's record of the drop), and none carries the later change (document 4) before it.
fn assert_b_refuses_the_token(b_seen: &[Seen], t: Hlc) {
    let first = b_seen.first().unwrap_or_else(|| {
        panic!("CLAIM: B sends the receiver the drop's `invalidate`: nothing sent")
    });
    assert!(
        events_of(first).iter().any(|e| is_the_drop_notice(first, e, t)),
        "CLAIM: B's first request is the drop's `invalidate` (CollectionDropped, at T {t}, with the `invalidate` id): {}",
        first.body
    );
    let upto = b_seen
        .iter()
        .position(|s| events_of(s).iter().any(|e| is_the_drop_notice(s, e, t)))
        .unwrap_or(b_seen.len());
    assert!(
        b_seen[..upto].iter().all(|s| !ids_in(s).contains(&"4".to_string())),
        "CLAIM: never the later change before it: {b_seen:?}"
    );
}

/// WH-63 (the `document` leg): a takeover after a sweep, ADR-278's case for a keeping receiver. A, which has not heard a
/// drop, delivers to a keeping receiver an old record of the dropped life (document 1); B, which swept it under the
/// drop, takes over. PREMISES: A's request carried document 1's event, stamped at or below the drop; B swept document 1
/// (its floor at or above that stamp). CLAIM: B refuses the token's plan as ADR-278 refuses a stream's, and as the floor
/// is the drop's, its first request is the drop's `invalidate` (`CollectionDropped` at T, B's record of the drop), never
/// the next change (document 4) after a record it removed.
#[tokio::test]
async fn a_takeover_after_a_sweep_tells_the_receiver_of_the_drop() {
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
    let t = b
        .engine
        .collection_dropped_at(orders_id())
        .unwrap()
        .expect("CLAIM (setup read): B holds the drop's record")
        .hlc;
    assert_b_refuses_the_token(&b_seen, t);
    assert!(
        lowest.zip(floor).is_some_and(|(lowest, floor)| lowest <= floor),
        "premise (the cure, read off the token): the receiver's token's `lowest` is at or below B's floor in force: \
         {lowest:?} {floor:?}"
    );
}

/// WH-63 (the `field` leg): the oldest-CELL rule. In a `field` collection A takes document 1 of life 1 as a page's STATE
/// (no entry), and, not having heard the drop, writes a later cell of it: A's one event is that update, stamped ABOVE
/// the drop, and the document it shows holds the old cell, stamped at or below it. B, whose newer life takes A's update
/// and then the drop's entry, sweeps the old cell and keeps the later one; B takes over. PREMISES: A's requests carried
/// document 1's update alone, stamped above the drop; A's document holds the old cell, stamped at or below it; B's
/// document 1 no longer holds the old cell. CLAIM: as the `document` leg's. A's subscription is registered through the
/// API on M after the drop, the name made again, so its seed tells T; A takes the registration as entries.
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

    // The subscription is registered through the API on M, the name made again after the drop, so its seed carries the
    // drop's time; A takes only what that registration wrote, as entries.
    m.engine
        .create_collection_with_policy("shop", "orders", kimmy_core::MergePolicy::Field, None)
        .unwrap();
    let made: Vec<kimmy_core::Stamp> = everything(&m.engine).into_iter().map(|e| e.stamp).collect();
    let (keeper, _) = order_world_registered_through_the_api(&m, true).await;
    let registration: Vec<kimmy_core::OplogEntry> =
        everything(&m.engine).into_iter().filter(|e| !made.contains(&e.stamp)).collect();
    a.engine.apply_batch(&registration).unwrap();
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
    // A's mark of the collection stands (it holds the old cell as a page's state would), so the right build lets ONE
    // `invalidate`, the notice, ride in front of the update. The row is about the update.
    let (notices, a_events): (Vec<Value>, Vec<Value>) =
        from_a.iter().flat_map(events_of).partition(|e| e["operationType"] == "invalidate");
    assert!(
        notices.len() <= 1
            && !a_events.is_empty()
            && a_events.iter().all(|e| {
                e["documentKey"]["_id"] == 1
                    && (e["operationType"] == "update" || e["operationType"] == "replace")
            }),
        "CLAIM (setup read): A's requests carried document 1's update alone, with at most one `invalidate` in front: \
         {notices:?} {a_events:?}"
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
    let t = b
        .engine
        .collection_dropped_at(orders_id())
        .unwrap()
        .expect("CLAIM (setup read): B holds the drop's record")
        .hlc;
    assert_b_refuses_the_token(&b_seen, t);
    assert_eq!(
        lowest,
        Some(old_cell.hlc),
        "CLAIM (the cure, read off the token): the token's `lowest` is the oldest cell's stamp, not the event's"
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
    let all = list(state, &root(), "shop", "orders").expect("CLAIM (setup read): the API lists");
    all["webhooks"]
        .as_array()
        .and_then(|hooks| hooks.iter().find(|h| h["id"] == id || h["_id"] == id))
        .cloned()
        .unwrap_or_else(|| panic!("CLAIM (setup read): the subscription is listed: {all}"))
}

/// WH-23: the wait, and saying why. A writer W makes document 1; A takes it as an entry and delivers it to a keeping
/// receiver; B, which holds the subscription, the collection and a write of its own (document 2), and not W's write (W
/// is down), takes over. CLAIMS: B sends nothing while it
/// lacks W's write; the subscription's status names W in `waitingOn` (the nodes, since when, and whether the member list
/// holds them); once B holds W's write (W returns), B delivers and the receiver applies it; the wait's `INFO` line comes
/// twice, once as it begins and once as it ends, each naming the subscription and W.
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

/// WH-22 (i), the takeover where H holds the RECORD's vector. In a `field` collection Q makes document 1 with cell `b`,
/// and W, which took it, writes cell `a`. A, which took Q's write as an entry, takes the document from W by a PAGE, as
/// state: A holds both cells, its version vector does not cover W's cell, and A owes a span (`state_held` above it). A
/// delivers document 1's event (Q's entry), which shows the document A holds. Q then writes `b` again, later, never
/// having held W's cell. B holds Q's entries, the later one among them, which A never sent, and lacks W's cell (W is
/// down); B takes over. Why Q: B has to hold a later entry of document 1 and lack W's cell, and in `field` A's own
/// entry carries the whole merge state, so the later entry B holds is written by Q, which never held W's cell.
/// PREMISES: A's version vector does not cover W's cell and A's `state_held` does; A's request carried document 1's
/// event, and the document A sent it from holds W's cell and Q's; B holds the subscription and Q's later entry of
/// document 1 and lacks W's cell; B holds a write of its own to send (document 2). CLAIMS: B sends nothing while it
/// lacks W's cell, and its status names W in `waitingOn`; once B holds W's write it continues: the receiver applies
/// document 2; the receiver never goes back: document 1's events are applied in stamp order. (A right build's A also
/// sends the span's `StateApplied`, and the notice goes in front of the batch: the premise looks for document 1's event
/// among A's requests, not at a place in them.)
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
    // The claim reads the stamps, and S2's render adds the content claim beside it.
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
    // S2's render: the content claim, beside the stamp claim, which stays.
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

/// WH-22 (ii), the takeover where the WITNESSED vector is the one tested. W writes document 1; P, which took it,
/// replaces it later. A holds W's write and delivers it, so what was shown is W's write. B takes over.
///
/// **B's world is BUILT BY HAND; no sync batch gives it on this base.** B takes P's own entries and absorbs P's witnessed
/// vector (`absorb_witnessed`), which covers W's write, and W's write itself is never applied at B: the absorb stands in
/// for a batch that left W's insert out. A real batch does not leave it out: a peer window serves the entries kept as
/// never applied (kimmy-storage sync.rs:869), and K1 appends W's insert at B as a write that lost, marked, raising both
/// vectors (`keep_unapplied`). So "witnessed covers it and version does not" is reached here by hand alone.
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
    // appends W's insert as a loser, raising both vectors).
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

/// WH-31 (i) (NR-22): the winner joins H. In a `field` collection P's write at path `s` loses to Q's, a number; R, which
/// holds Q's write, INCREMENTS `s` (w, of R's origin, not the winner's stamp's): the register at `s` stays Q's, its
/// stamp the winner's, while the record's vector carries R. A takes the document from R by a PAGE, w among it, and sends
/// the `conflictResolved`; the receiver is sent no document event of it. B, which holds the winner's stamp and lacks w
/// (R is down), takes over. PREMISES (the fix adds the read off the token ahead of the claims): before the report the
/// receiver was sent NOTHING that can add a term to H, no change event of any document and no other report, so no term
/// of H can cover w but the report's own; A's request carried the report, at path `s`, whose value at A is Q's number
/// with w's increment on it; the winner A reports at `s` is NOT w (its stamp is not of R's origin), so the winner's
/// stamp alone does not cover w; w reached A by a page (A's version vector does not cover it); B holds the winner's
/// stamp and lacks w, and holds a write of its own to send (document 2). CLAIMS: B waits: it sends nothing while it
/// lacks w, and its status names R in `waitingOn`.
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
        kimmy_api::exec::update(&r, &auth, "shop", "orders", &inc, by_id).await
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
        panic!("CLAIM (setup read): A's request carried the report of document 1: {from_a:?}")
    });
    assert!(
        received[..report].iter().all(|e| e["operationType"] == "invalidate"),
        "CLAIM (setup read): before the report the receiver was sent nothing that can add a term to H (no change event of any \
         document, no other report; an `invalidate` is allowed, which adds nothing to H), so no term of H can \
         cover w: {:?}",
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
        "CLAIM (setup read): the report is at path `s`, whose value at A is Q's number, 7, with w's increment on it: {} \
         {held:?}",
        received[report]
    );
    let r_origin = r.engine.node_id().to_string();
    let reported = received[report]["winner"]["stamp"].as_str().unwrap_or_default();
    assert!(
        reported
            .split_once('-')
            .is_some_and(|(_, writer)| !writer.starts_with(&format!("{r_origin}-"))),
        "CLAIM (setup read): the winner A reports at `s` is not w: its stamp is not of R's origin ({r_origin}): {}",
        received[report]
    );
    let carrying = from_a
        .iter()
        .find(|seen| events_of(seen).iter().any(a_report_of_one))
        .expect("CLAIM (setup read): a request carried the report");
    let before = h_of(read_token(from_of(carrying).unwrap_or_default()).as_ref());
    assert!(
        before.get(w_write.origin()) < w_write.hlc,
        "CLAIM (setup read, read off the token): the H on the token sent before the report does not cover w: \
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

/// WH-31 (ii): no record (`winner: null`). A's own report of document 1 is minted while the document stands and
/// delivered. D deletes the document; A takes the delete and its tombstone is collected. The receiver is restored to the
/// token it held before the report, so A sends the report again, now with no record: `winner: null`, and H takes the
/// no-record term, A's figure vector (its SERVABLE vector, with its own origins lowered). B, which lacks D's delete (D
/// is down), takes over. PREMISES (the fix adds "H takes A's figure vector", read off the token, ahead of the claims):
/// the report was sent once with the document standing, and again with `winner: null`; D's delete is covered by A's
/// SERVABLE vector (`OPLOG_VERSIONS`, its version vector), not only witnessed; B holds the subscription and lacks D's
/// delete, and holds a write of its own to send (document 2). CLAIMS: B waits: it sends nothing while it lacks the
/// delete, and its status names D in `waitingOn`. B lacks P's and Q's writes of the conflict as well and waits for them
/// too, so only the claim that names D tells a dropped no-record term apart. A's first pass after the restore is refused
/// `412`, naming the token it was restored to; its second sends the report again from that token. The red's premise is
/// the sender's output, true of both trees; the fix adds, beside its token-read line, that the request carrying the
/// report again was not answered `412`. A writes document 3 right after the restore, so its first pass has a wanted
/// entry of its own to send, and the `412` and the resend from the named token do not hang on D's loss entries arriving.
/// A tells those too: a loss entry is told as its record's event, whatever its origin (V6M2), so they carry the report
/// of document 1 with `winner: null`. Document 1's insert is delivered in its OWN pass, before the report's, and the
/// token the receiver is restored to is the one it held after that pass, so A's requests after the restore carry no
/// change event of document 1 (a premise) whose term could cover D's delete in place of the report's.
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
    insert(&a, 3); // a wanted write of A's own: the first pass after the restore has it to send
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
        "premise: the request carrying the report again was not answered 412 (statuses {:?})",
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

// -- WH-27g, WH-27d, WH-43 (N2-D) ------------------------------------------------------------------------------------------
//
// A member that first plans from a token it did not issue records the arrival boundary in its own progress record before
// it sends. For an entry of a `document` collection that arrived below it, the member reads the record it stores for that
// `_id`: where a document stands, the entry is sent only if its stamp is not below the record's; where none stands (a
// tombstone, or no record), every delete is sent and anything else is passed over. The writes of document 7 in each world
// arrive at the member that takes over before its takeover pass: below its boundary BY CONSTRUCTION, never read off the
// record. PREMISE of every row: arrival positions are never reused. No retention pass here collects an oplog entry: where
// a world collects a tombstone, the row asserts `oplog_removed == 0`.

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

/// WH-27g, a GUARD: one member that never lost delivery, and two updates of one document between two of its passes. A
/// never plans from a token it did not issue, and sends no read-again, so it takes no boundary and passes nothing
/// over (a boundary is taken before every read-again). CLAIM: both updates arrive, in order. Green on the base, which
/// passes nothing over; shown by its planted bug, the pass-over anywhere in the window.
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
/// live (the request that carries it shows B served, whatever document 7's entries are judged), and `leg` writes
/// document 7 on P and Q (Q a second writer); A never takes either. B takes everything P logged, then everything Q
/// logged, and A's own entries (the registration and A's progress record), so its next pass plans from A's token, a
/// token it did not issue; documents 8 and 7's writes arrived at B before that pass: below its boundary.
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

/// WH-27d (i): below the boundary, under a NEWER STORED TOMBSTONE. P inserts document 7; Q takes it; P deletes it (the
/// older delete); then Q deletes it (the newer). B stores Q's tombstone, and P's insert and P's delete arrived below
/// its boundary. CLAIMS, the guard half first: the older delete IS applied; then the red half: no entry of document 7
/// that is not a delete is applied; and, the witness, document 2 is the next body applied after B writes it.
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

/// WH-27d (ii): below the boundary, where NO RECORD stands. P inserts document 7 and deletes it. B takes both, then,
/// before its takeover pass, runs the retention pass WH-43 (ii) runs: tombstones kept for no time, the oplog for ever,
/// at the delete's wall time plus a second. PREMISES: it removed one tombstone, the only one B holds, and no oplog
/// entry (so no record of document 7 stands at B, and no arrival position was removed or reused). CLAIMS, the guard
/// half first: the delete IS applied; then the red half: the insert is NOT applied; and, the witness, document 2 is the
/// next body applied after B writes it.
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

/// WH-27d (iii) (NR-24 for a webhook): below the boundary, under a newer LIVE document. P inserts document 7; Q takes
/// it; P deletes it (the older delete); then Q writes it again, newer. B takes P's writes first, then Q's: it logged the
/// delete, then the newer write, and a live document 7 stands. CLAIM: the older delete is NOT applied; and, the witness,
/// document 2 is the next body applied after B writes it.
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

/// WH-43 (i), a GUARD (NR-25 for a webhook, through a takeover). P delivers document 1 to a keeping receiver. Below its
/// boundary A holds a tombstone t of document 7 that came with no entry, and sends a delete d OLDER than t, which the
/// receiver accepts; B takes over right after, holding d and lacking t's writer T. How: P writes 64 inserts, then
/// document 7, then deletes it (d); T, which took document 7, deletes it later (t). A takes everything P logged, so it
/// takes over from P's token, and its batch is cut short with document 7's writes left for its next pass; then A takes t
/// by a page (after the takeover: a span held only as state above P's token would refuse it); its next pass, from its
/// own token, sends d. B takes P's entries and A's own, and writes document 2 of its own. BEFORE THE CLAIMS, a wire
/// fact: no event the receiver was sent carries a stamp of T. CLAIMS: B WAITS: it sends nothing while it lacks t, and
/// its status names T in `waitingOn`; once B holds t it serves, and the receiver is not shown document 7 again: the next
/// body applied with a document is document 2's (the witness). AFTER THE CLAIMS, the guard: the H on A's last token
/// covers t.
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

/// WH-43 (ii), a GUARD: A sends a delete where it holds NO RECORD; B holds that delete and lacks a write that A's
/// SERVABLE vector covers (the figure vector, `figure_vector_in`) and the delete's own stamp does not. Q makes
/// `shop.orders` and document 7, then deletes it (d). E writes W in `shop.other`, which the subscription does not watch.
/// A, where the subscription is registered, takes Q's creation, writes document 0 and delivers it; then takes Q's writes
/// and E's, and runs one retention pass at d's wall time plus a second, tombstones kept for no time and the oplog for
/// ever. PREMISES: it removed one tombstone, the only one A holds, and no oplog entry (so no record of document 7 stands
/// at A, and no arrival position was removed or reused); A's servable vector covers W. A's next pass, from its own
/// token, sends d. B takes Q's writes and A's own, and writes document 2 of its own; it lacks W. BEFORE THE CLAIMS, wire
/// facts: no event the receiver was sent carries a stamp of E. CLAIMS: B WAITS: it sends nothing while it lacks W, and
/// its status names E in `waitingOn`; once B holds W, document 2 is the next body applied (the witness). AFTER THE
/// CLAIMS, the guard: the H on A's last token covers W.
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

// -- E1 and E3's first test --------------------------------------------------------------------------------------------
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

/// Whether the registry holds subscription `id` ACTIVE (E1): present. No subscription has a stopped state, so a stop
/// could only be a delete; presence is what one breaks.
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

/// The world WH-35 (a) and (b) share, an OWN token: A delivers document 1 to a keeping receiver, which then holds T1;
/// A writes 2 and then 3; a retention pass removes every entry older than now but 3. The receiver's next answers are
/// `then`. PREMISES: 2 is removed and 3 held, so A holds an entry above the place; retention's record at A's origin is
/// above T1's, so A has collected past the token the receiver holds; A holds H (one member: everything it showed is
/// its own).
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

/// WH-35 (a), OWN token: [`collected_past_its_own_token`]. CLAIMS: (1) the receiver applies ONE `invalidate`,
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

/// WH-35 (b), the receiver UNREACHABLE: [`collected_past_its_own_token`], and the receiver's next two requests get no
/// answer at all, and then a `412` with no `X-Kimmy-Token`. CLAIMS: (1) the subscription is active; (2) the member sent
/// twice: no answer, then a `412` with no token; (3) its listing says why, in `unreachable` (`{ since, lastAnswer, owes
/// }`); (3b) it owes what the delivery that failed carried: no change event, and E3's read-again (`{ events: 0,
/// readAgain: "EventsNotRetained" }`); (4) when the receiver answers again, it is sent THAT `invalidate`: the first
/// request it answers is the read-again, alone, from T1, and it is applied; (5) it applies ONE.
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

/// WH-35 (f), a RED row: a keeping receiver that holds NO token while change events are owed, UNREACHABLE. The member
/// delivers document 1 (T1); the receiver forgets everything; the member's send of 2 from T1 is refused `412` naming
/// `none`, so it believes the receiver holds none at T1's place (`lost()`). It writes 3, and its next request gets no
/// answer. CLAIMS: (1) that request is ONE envelope: the `invalidate`, reason `StateApplied`, FIRST, then 2 and 3,
/// `from` empty; (2) the listing owes what it carried: `{ events: 2, readAgain: "StateApplied" }`; (3) the subscription
/// is active; then, once the receiver answers, (4) the listing has no `unreachable`; (5) delivery goes on: 2 and 3 are
/// applied, and then 4.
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

/// A receiver that answers `412` naming `none` has named the token it holds, so it is reachable and `unreachable`
/// goes. A keeping receiver applies document 1 (T1); the member's send of 2 gets no answer. The receiver then forgets
/// everything, and the next send is refused `412` naming `none`. CLAIMS: (1) while it does not answer, the listing has
/// `unreachable`; (2) once it has answered `412` naming `none`, the listing has no `unreachable`.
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

// -- The stalled gauge ------------------------------------------------------------------------------------------------

/// What `/metrics` on `state` reads for `kimmy_webhook_subscriptions_stalled{cause}`; `None` where the page has no such
/// line. The page is made as the route makes it: the readings are taken at the scrape.
fn stalled_by(state: &kimmy_api::SharedState, cause: &str) -> Option<u64> {
    let page = state.metrics.render_with(&state.storage_readings().unwrap());
    let series = format!("kimmy_webhook_subscriptions_stalled{{cause=\"{cause}\"}} ");
    page.lines().find_map(|line| line.strip_prefix(&series)?.parse().ok())
}

/// Both causes at once: (`waiting`, `unreachable`).
fn stalled(state: &kimmy_api::SharedState) -> (Option<u64>, Option<u64>) {
    (stalled_by(state, "waiting"), stalled_by(state, "unreachable"))
}

/// The view of a pass that does not own the subscription `id`: the member the pass runs as, and the one live member,
/// which owns `id`. Of two members exactly one owns a subscription, so the pass runs as `me` beside a fixed other member
/// where that member ranks above `me` for `id`, and as the other member beside `me` where `me` ranks above it. That
/// holds for every id, and the server gives a registration a random one. The dispatcher asks which member it runs as
/// only to answer who owns what, so the pass is the same pass either way.
fn not_the_owner(me: NodeId, id: &str) -> (NodeId, BTreeSet<NodeId>) {
    let other = if me == node(0x01) { node(0x02) } else { node(0x01) };
    if kimmy_api::ownership::owns(id, me, &BTreeSet::from([other])) {
        (other, BTreeSet::from([me]))
    } else {
        (me, BTreeSet::from([other]))
    }
}

/// A pass on `state`, as `me` or as the member beside it ([`not_the_owner`]), in a view where another member is live
/// and owns the subscription `id`. CLAIM (setup read): the pass skips it as another member's.
async fn pass_as_not_the_owner(state: &kimmy_api::SharedState, me: NodeId, id: &str) {
    let (me, members) = not_the_owner(me, id);
    assert!(
        !kimmy_api::ownership::owns(id, me, &members),
        "premise: the live member is ranked above the one the pass runs as, for the subscription"
    );
    let client =
        reqwest::Client::builder().redirect(reqwest::redirect::Policy::none()).build().unwrap();
    let outcome = dispatch::dispatch_once(
        state,
        &client,
        &EgressPolicy::new(WEBHOOKS, vec!["127.0.0.1".into()]),
        me,
        &members,
        &mut dispatch::Backoff::default(),
        dispatch::Limits::default(),
    )
    .await;
    assert_eq!(
        outcome.skipped_not_owner, 1,
        "CLAIM (setup read): the pass skips the subscription as another member's: {outcome:?}"
    );
}

/// [`not_the_owner`] over 10,000 ids made as the server makes them (`wh_` and 32 hex digits), spread by a fixed odd
/// multiplier so the run is the same every time, for each member the tests pass as and for the fixed other member
/// itself. CLAIM: the pass's member does not own the id and the live member does, for every id. PREMISE: the ids include
/// ones for which none of node(1) to node(255) ranks above node(0xAA), the case a search of those members missed.
#[test]
fn a_pass_as_not_the_owner_has_another_owner_for_every_id() {
    let ids: Vec<String> = (0..10_000u128)
        .map(|n| n.wrapping_mul(0x9e37_79b9_7f4a_7c15_f39c_c060_5ced_c835))
        .map(|n| format!("wh_{}", uuid::Uuid::from_u128(n).simple()))
        .collect();
    let ranked_first = |me: NodeId, id: &str| {
        (1..=u8::MAX).all(|byte| kimmy_api::ownership::owns(id, me, &BTreeSet::from([node(byte)])))
    };
    assert!(
        ids.iter().any(|id| ranked_first(node(0xAA), id)),
        "premise: some id ranks node(0xAA) above node(1) to node(255)"
    );
    for me in [node(0xAA), node(0xBB), node(0x01)] {
        for id in &ids {
            let (pass_as, live) = not_the_owner(me, id);
            let mut both = live.clone();
            both.insert(pass_as);
            assert!(
                both.len() == 2
                    && both.contains(&me)
                    && !kimmy_api::ownership::owns(id, pass_as, &live)
                    && kimmy_api::ownership::owner(id, &both) == live.first().copied(),
                "CLAIM: as {pass_as} beside {live:?}, another member owns {id}"
            );
        }
    }
}

/// The world of a wait, before it begins: W makes document 1; A holds the subscription `id`, takes W's write and
/// delivers it to a keeping receiver. B holds the collection, a write of its own (document 2) and A's entries from BEFORE
/// that delivery: the subscription, and no word of what the receiver holds. `tells_b` is what A has logged since, its
/// progress record: B, which lacks W's write, waits from the first pass after it takes them. `hook` is where the
/// receiver listens.
struct WaitWorld {
    _dirs: [tempfile::TempDir; 3],
    w: kimmy_api::SharedState,
    b: kimmy_api::SharedState,
    keeper: Arc<Keeper>,
    hook: std::net::SocketAddr,
    tells_b: Vec<kimmy_core::OplogEntry>,
}

async fn a_wait_to_come(id: &str) -> WaitWorld {
    let dirs = [(); 3].map(|()| tempfile::tempdir().unwrap());
    let [w, a, b] = [0, 1, 2].map(|i| state_for(&dirs[i]));
    insert(&w, 1);
    let keeper = Arc::new(Keeper::default());
    let hook = serve(Arc::clone(&keeper)).await;
    register_keeping(&a, id, &format!("http://{hook}/hook"));
    a.engine.apply_batch(&everything(&w.engine)).unwrap();
    b.engine.apply_batch(&creation(&w.engine)).unwrap();
    b.engine.apply_batch(&own_entries(&a.engine)).unwrap();
    insert(&b, 2);
    fresh_pass(&a, node(0xAA)).await;
    assert_eq!(
        keeper.applied_ids(),
        vec!["1".to_string()],
        "premise: A delivered W's document 1: {:?}",
        keeper.seen()
    );
    assert!(!holds(&b.engine, 1) && holds(&b.engine, 2), "premise: B lacks W's write");
    let tells_b = own_entries(&a.engine);
    WaitWorld { _dirs: dirs, w, b, keeper, hook, tells_b }
}

/// Whether the API on `state` lists `id` as (waiting for a node, unreachable).
fn listed_as_stalled(state: &kimmy_api::SharedState, id: &str) -> (bool, bool) {
    let status = listed(state, id);
    let waits = status["waitingOn"].as_array().is_some_and(|nodes| !nodes.is_empty());
    (waits, status.get("unreachable").is_some())
}

/// GAUGE-1, cause `waiting`. [`a_wait_to_come`]. CLAIMS: (1) before the wait both causes read 0; (2) B waits, as its
/// listing says, and `waiting` reads 1, `unreachable` 0, after a second pass too; (3) once another member delivers the
/// subscription, B counts nothing; (4) back on B the wait is counted again; (5) W's write arrives, B delivers, and both
/// read 0.
#[tokio::test]
async fn a_subscription_that_waits_is_counted_as_stalled_until_its_wait_ends() {
    let id = "wh_gauge_1";
    let world = a_wait_to_come(id).await;
    let b = &world.b;
    assert_eq!(stalled(b), (Some(0), Some(0)), "CLAIM (1): nothing is stalled before the wait");
    b.engine.apply_batch(&world.tells_b).unwrap();

    for pass in 1..=2 {
        fresh_pass(b, node(0xBB)).await;
        assert_eq!(
            listed_as_stalled(b, id),
            (true, false),
            "CLAIM (setup read): the listing says that B waits (pass {pass})"
        );
        assert_eq!(
            stalled(b),
            (Some(1), Some(0)),
            "CLAIM (2): the wait is counted, once, as `waiting` alone (pass {pass})"
        );
    }
    pass_as_not_the_owner(b, node(0xBB), id).await;
    assert_eq!(
        stalled(b),
        (Some(0), Some(0)),
        "CLAIM (3): a member that does not deliver the subscription does not count it"
    );
    fresh_pass(b, node(0xBB)).await;
    assert_eq!(stalled(b), (Some(1), Some(0)), "CLAIM (4): back on B, the wait is counted again");

    b.engine.apply_batch(&everything(&world.w.engine)).unwrap();
    fresh_pass(b, node(0xBB)).await;
    assert!(
        world.keeper.applied_ids().contains(&"2".to_string()),
        "CLAIM (setup read): once B holds W's write it delivers: {:?}",
        world.keeper.seen()
    );
    assert_eq!(stalled(b), (Some(0), Some(0)), "CLAIM (5): the wait has ended, and is not counted");
}

/// GAUGE-2, cause `unreachable`. A keeping receiver applies document 1; the member's send of document 2 gets no answer.
/// CLAIMS: (1) while deliveries land both causes read 0; (2) after the failed one `unreachable` reads 1 and `waiting` 0,
/// as the listing says; (3) once another member delivers the subscription, it is not counted; (4) back here, a failed
/// delivery counts it again; (5) the receiver answers, document 2 is applied, and both read 0.
#[tokio::test]
async fn a_subscription_whose_endpoint_does_not_answer_is_counted_as_stalled_until_it_does() {
    let id = "wh_gauge_2";
    let dir = tempfile::tempdir().unwrap();
    let state = state_for(&dir);
    let keeper = Arc::new(Keeper::default());
    let addr = serve(Arc::clone(&keeper)).await;
    register_keeping(&state, id, &format!("http://{addr}/hook"));
    insert(&state, 1);
    fresh_pass(&state, node(0xAA)).await;
    assert_eq!(keeper.applied_ids(), vec!["1".to_string()], "premise: document 1 is delivered");
    assert_eq!(
        stalled(&state),
        (Some(0), Some(0)),
        "CLAIM (1): a delivery that lands stalls nothing"
    );

    insert(&state, 2);
    for (claim, moved_away) in [("(2)", true), ("(4)", false)] {
        keeper.script.lock().push_back(Answer::Silent);
        fresh_pass(&state, node(0xAA)).await; // no answer
        assert_eq!(
            listed_as_stalled(&state, id),
            (false, true),
            "CLAIM (setup read): the listing says that the endpoint cannot be reached"
        );
        assert_eq!(
            stalled(&state),
            (Some(0), Some(1)),
            "CLAIM {claim}: the failed delivery is counted, as `unreachable` alone"
        );
        if moved_away {
            pass_as_not_the_owner(&state, node(0xAA), id).await;
            assert_eq!(
                stalled(&state),
                (Some(0), Some(0)),
                "CLAIM (3): a member that does not deliver the subscription does not count it"
            );
        }
    }
    fresh_pass(&state, node(0xAA)).await;
    assert_eq!(
        keeper.applied_ids(),
        vec!["1".to_string(), "2".to_string()],
        "CLAIM (setup read): the receiver answers again, and applies document 2"
    );
    assert_eq!(stalled(&state), (Some(0), Some(0)), "CLAIM (5): it answers, and is not counted");
}

/// [`a_wait_to_come`], and B, which does not know yet what the receiver holds, sends first and gets no answer; then it
/// learns what the receiver holds, and waits. CLAIM (setup read): its listing says both.
async fn a_wait_behind_a_failed_delivery(id: &str) -> WaitWorld {
    let world = a_wait_to_come(id).await;
    world.keeper.script.lock().push_back(Answer::Silent);
    fresh_pass(&world.b, node(0xBB)).await; // no answer
    world.b.engine.apply_batch(&world.tells_b).unwrap();
    fresh_pass(&world.b, node(0xBB)).await; // waits
    assert_eq!(
        listed_as_stalled(&world.b, id),
        (true, true),
        "CLAIM (setup read): B waits, and its last delivery failed: {}",
        listed(&world.b, id)
    );
    world
}

/// GAUGE-3: one subscription, both causes ([`a_wait_behind_a_failed_delivery`]). CLAIMS: (1) it counts in both, as its
/// listing says both; (2) W's write arrives, the delivery lands, and both read 0.
#[tokio::test]
async fn a_subscription_that_waits_behind_a_failed_delivery_counts_under_both_causes() {
    let world = a_wait_behind_a_failed_delivery("wh_gauge_3").await;
    let b = &world.b;
    assert_eq!(stalled(b), (Some(1), Some(1)), "CLAIM (1): it counts under both causes");
    b.engine.apply_batch(&everything(&world.w.engine)).unwrap();
    fresh_pass(b, node(0xBB)).await;
    assert_eq!(stalled(b), (Some(0), Some(0)), "CLAIM (2): both causes have ended");
}

/// GAUGE-4: a removed subscription leaves the count with its listing ([`a_wait_behind_a_failed_delivery`], which counts
/// under both). It is removed through the API, and NO pass is made. CLAIMS: (1) it counts under both causes before;
/// (2) both read 0 at the next scrape.
#[tokio::test]
async fn a_removed_subscription_is_not_counted_as_stalled_from_the_next_scrape_on() {
    let id = "wh_gauge_4";
    let world = a_wait_behind_a_failed_delivery(id).await;
    let b = &world.b;
    assert_eq!(stalled(b), (Some(1), Some(1)), "CLAIM (1): it counts under both causes");
    let removed = kimmy_api::webhooks::remove(b, &root(), "shop", "orders", id)
        .expect("CLAIM (setup read): the API removes it");
    assert_eq!(removed["removed"], true, "CLAIM (setup read): the removal says so: {removed}");
    assert_eq!(
        stalled(b),
        (Some(0), Some(0)),
        "CLAIM (2): a removed subscription is not counted, before any pass"
    );
}

/// WAY-OUT: the nodes that hold the shown write are gone for good, W which made it and A which delivered it
/// (docs/webhooks.md, "What a webhook does not promise"). [`a_wait_to_come`], and B learns what the receiver holds;
/// neither comes back. The subscription is then removed and registered again through the API, at the SAME receiver.
/// CLAIMS: (1) before that B sends nothing over four passes, and its listing names W; (2) while the receiver still holds
/// the old subscription's token, it refuses document 3 at each pass, naming that token: a failed delivery from an empty
/// `from`, nothing applied, and the listing shows neither a wait nor an endpoint that cannot be reached; (3) once the
/// receiver has forgotten the token, document 3 is applied from an empty `from`; (4) and document 4 from the token B
/// gave it.
#[tokio::test]
async fn a_waiting_receiver_is_served_once_it_forgets_its_token_and_is_registered_again() {
    let id = "wh_way_out";
    let world = a_wait_to_come(id).await;
    let b = &world.b;
    b.engine.apply_batch(&world.tells_b).unwrap();
    let lost = world.w.engine.node_id().to_string();
    let before = world.keeper.seen().len();
    for _ in 0..4 {
        fresh_pass(b, node(0xBB)).await;
    }
    let status = listed(b, id);
    assert!(
        world.keeper.seen().len() == before
            && status["waitingOn"]
                .as_array()
                .is_some_and(|nodes| nodes.iter().any(|n| n["node"] == lost.as_str())),
        "CLAIM (1): B sends nothing, and its listing names W: {status}, {:?}",
        world.keeper.seen().get(before..)
    );

    kimmy_api::webhooks::remove(b, &root(), "shop", "orders", id)
        .expect("CLAIM (setup read): the API removes it");
    let new_id = order_world_registered_at(b, world.hook, true).await;
    let keeper = &world.keeper;
    let old = keeper.held();
    assert!(old.is_some(), "premise: the receiver still holds the old subscription's token");
    insert(b, 3);
    for pass in 1..=2 {
        let outcome = fresh_pass(b, node(0xBB)).await;
        let seen = keeper.seen();
        assert!(
            outcome.failed == 1
                && seen.len() == before + pass
                && seen
                    .last()
                    .is_some_and(|s| from_of(s) == Some("") && s.status == 412 && s.token == old),
            "CLAIM (2): the receiver refuses the new subscription's delivery, naming the old one's token, and the \
             delivery has failed (pass {pass}): {outcome:?}, {:?}",
            seen.get(before..)
        );
        assert_eq!(
            (keeper.applied_ids(), listed_as_stalled(b, &new_id)),
            (vec!["1".to_string()], (false, false)),
            "CLAIM (2): document 3 is not applied, and the listing shows nothing (pass {pass}): {}",
            listed(b, &new_id)
        );
    }

    keeper.forget();
    fresh_pass(b, node(0xBB)).await;
    assert!(
        keeper.applied_ids() == vec!["1".to_string(), "3".to_string()]
            && keeper.seen().last().is_some_and(|s| from_of(s) == Some("")),
        "CLAIM (3): the receiver holds no token, and document 3 is applied from an empty `from`: {:?}",
        keeper.seen().get(before..)
    );
    let held = keeper.held();
    insert(b, 4);
    fresh_pass(b, node(0xBB)).await;
    assert!(
        keeper.applied_ids() == vec!["1".to_string(), "3".to_string(), "4".to_string()]
            && keeper.seen().last().is_some_and(|s| from_of(s) == held.as_deref()),
        "CLAIM (4): and document 4, from the token B gave it: {:?}",
        keeper.seen().get(before..)
    );
    assert!(!holds(&b.engine, 1), "guard: B never came to hold W's write");
}

/// WH-35 (c), a RED row ("after a rewind, read again"): the entry of the token the receiver holds is discarded by a
/// rewind. A delivers document 1 (T1); a rewind to a target below it discards it, and the member reopens (a new epoch).
/// Every collection is made before the target: a rewind refuses across a schema change. A writes 2: its first send, from
/// no belief, is refused `412` naming T1. PREMISES: nothing is collected (`oplog_collected_through() == Hlc::ZERO`);
/// after the reopen, the member's witnessed vector at T1's origin is below T1's H there (the only lack is one the rewind
/// made). CLAIMS: the receiver applies ONE `invalidate`, `EventsNotRetained`; then delivery goes on: document 3 is
/// applied after it.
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

/// WH-35 (g), a RED row: the told token's stamp is the top of the told pass's CAP, as the read-again it replaces was,
/// not the top of its place. A delivers document 1 (T1, its chain's `lowest` at 1); `shop.orders` is dropped (T) and
/// made again (F = T); the rewind's target is taken; A writes 2, above it. ONE pass tells the receiver of the drop:
/// its token's vector is the place, carried to just below 2 (2's predecessor, which is above the target here), and its
/// pass's cap holds 2, above it. A rewind to the target discards 2, and the member reopens (a new epoch). Every
/// collection is made before the target: a rewind refuses across a schema change. PREMISE: F is T. SETUP READS: 1 is
/// delivered; the row is made below the target and 2 above it; the receiver holds the told token; the rewind discarded
/// 2, and the member no longer holds it. CLAIMS: (1) the told pass sends the drop's ONE `invalidate`,
/// `CollectionDropped`, and the receiver applies it (at 0f94b262 the floor refuses T1 and sends `EventsNotRetained`
/// there: RED at this claim); (2) after the rewind, the receiver applies ONE `invalidate`, `EventsNotRetained`: the
/// rewind discarded what its read was under. Here the place's top is above the target too, so a stamp at the top of
/// the place would also be refused: WH-35h puts the place below the target.
#[tokio::test]
async fn a_rewind_between_the_told_place_and_the_told_cap_tells_the_receiver_to_read_again() {
    let leg = "WH-35 (g)";
    let id = "wh3_wh35g";
    let dir = tempfile::tempdir().unwrap();
    let state = state_for(&dir);
    let keeper = Arc::new(Keeper::default());
    let addr = serve(Arc::clone(&keeper)).await;
    document_orders(&state);
    state.engine.create_system_collection("__kimmy", "__webhook_progress").unwrap();
    register_keeping(&state, id, &format!("http://{addr}/hook"));
    later();
    drop_world_insert(&state, 1);
    fresh_pass(&state, node(0xAA)).await;
    assert_eq!(keeper.applied_ids(), vec!["1".to_string()], "CLAIM (setup read): 1 is delivered");
    later();
    let t = drop_orders(&state);
    later();
    document_orders(&state);
    let row = state.engine.get_collection("shop", "orders").expect("premise: the new row stands");
    assert!(
        row.created > t.hlc && row.incarnation_floor == Some(t.hlc),
        "premise: the name is made again above T, and its floor (F) is T: created {:?}, floor {:?}",
        row.created,
        row.incarnation_floor
    );
    later();
    let until = Hlc::new(kimmy_storage::physical_now_ms(), 0);
    later();
    let two = drop_world_insert(&state, 2);
    assert!(
        row.created < until && two.hlc > until,
        "CLAIM (setup read): the row is made below the rewind's target, and 2 above it: created {:?}, target {until:?}, 2 {two:?}",
        row.created
    );
    let at = keeper.seen().len();
    fresh_pass(&state, node(0xAA)).await;

    let told = invalidates(&keeper);
    assert!(
        told.len() == 1 && told[0]["reason"] == "CollectionDropped",
        "CLAIM ({leg}, told): the drop's ONE `invalidate`, CollectionDropped, is applied: {:?}",
        keeper.seen().iter().skip(at).collect::<Vec<_>>()
    );
    let told_token = keeper
        .seen()
        .iter()
        .skip(at)
        .find(|s| s.status == 200 && !invalidates_in(&events_of(s)).is_empty())
        .and_then(|s| to_of(s).map(str::to_string));
    assert!(
        told_token.is_some() && keeper.held() == told_token,
        "CLAIM (setup read): the receiver holds the told token: {told_token:?}"
    );

    let engine = Arc::clone(&state.engine);
    drop(state);
    let engine = Arc::try_unwrap(engine)
        .unwrap_or_else(|_| panic!("premise: nothing else holds the engine for the rewind"));
    let rewound = engine.rewind_to(until).unwrap();
    assert!(
        rewound.oplog_discarded >= 1,
        "CLAIM (setup read): the rewind discarded 2: {rewound:?}"
    );
    engine.close().map_err(|e| format!("{e:?}")).unwrap();
    let state = state_for(&dir);
    assert!(!holds(&state.engine, 2), "CLAIM (setup read): the rewound member no longer holds 2");
    for _ in 0..3 {
        fresh_pass(&state, node(0xAA)).await;
    }

    assert_eq!(
        read_agains_applied(&keeper),
        1,
        "CLAIM ({leg}, after the rewind): the receiver applies ONE `invalidate`, `EventsNotRetained`: {:?}",
        keeper.seen().iter().map(|s| (s.status, events_of(s))).collect::<Vec<_>>()
    );
    for _ in 0..3 {
        fresh_pass(&state, node(0xAA)).await;
    }
    assert_eq!(
        collection_dropped_applied(&keeper),
        1,
        "CLAIM ({leg}, the drop once): the rewound store still has the drop that was told, so it is not told again: {:?}",
        keeper.seen().iter().map(|s| (s.status, events_of(s))).collect::<Vec<_>>()
    );
}

/// WH-35h (it catches a told token stamped from its place): WH-35 (g) with the told token's PLACE BELOW THE TARGET. A
/// delivers document 1 (T1, its chain's `lowest` at 1); `shop.orders` is dropped (T) and made again (F = T); A writes x
/// (document 3), wanted, in the new life; the rewind's target is taken; A writes 2, above it. ONE pass tells the
/// receiver of the drop: x and 2 are wanted above T, so the pass's window is cut before x, and its token's vector, the
/// place, is carried only to just below x, below the target; its pass's cap holds 2, above it. A rewind to the target
/// discards 2, and the member reopens (a new epoch). PREMISE: F is T. SETUP READS: 1 is delivered; the row is made
/// below x, x below the target and 2 above it; the receiver holds the told token; the rewind discarded 2, and the
/// member no longer holds it. CLAIMS: (1) the told pass sends the drop's ONE `invalidate`, `CollectionDropped`, and the
/// receiver applies it (at 0f94b262 the floor refuses T1 and sends `EventsNotRetained` there: RED at this claim); CLAIM
/// (setup read): the told token's vector is below the target at every origin; (2) after the rewind, the receiver
/// applies ONE `invalidate`, `EventsNotRetained`: the rewind discarded what its read was under. A stamp at the top of
/// the place, below the target, would not see it.
#[tokio::test]
async fn a_rewind_above_the_told_place_and_below_the_told_cap_tells_the_receiver_to_read_again() {
    let leg = "WH-35h";
    let id = "wh3_wh35h";
    let dir = tempfile::tempdir().unwrap();
    let state = state_for(&dir);
    let keeper = Arc::new(Keeper::default());
    let addr = serve(Arc::clone(&keeper)).await;
    document_orders(&state);
    state.engine.create_system_collection("__kimmy", "__webhook_progress").unwrap();
    register_keeping(&state, id, &format!("http://{addr}/hook"));
    later();
    drop_world_insert(&state, 1);
    fresh_pass(&state, node(0xAA)).await;
    assert_eq!(keeper.applied_ids(), vec!["1".to_string()], "CLAIM (setup read): 1 is delivered");
    later();
    let t = drop_orders(&state);
    later();
    document_orders(&state);
    let row = state.engine.get_collection("shop", "orders").expect("premise: the new row stands");
    assert!(
        row.created > t.hlc && row.incarnation_floor == Some(t.hlc),
        "premise: the name is made again above T, and its floor (F) is T: created {:?}, floor {:?}",
        row.created,
        row.incarnation_floor
    );
    later();
    let x = drop_world_insert(&state, 3);
    later();
    let until = Hlc::new(kimmy_storage::physical_now_ms(), 0);
    later();
    let two = drop_world_insert(&state, 2);
    assert!(
        row.created < x.hlc && x.hlc < until && two.hlc > until,
        "CLAIM (setup read): the row is made below x, x below the rewind's target, and 2 above it: created {:?}, x \
         {x:?}, target {until:?}, 2 {two:?}",
        row.created
    );
    let at = keeper.seen().len();
    fresh_pass(&state, node(0xAA)).await;

    let told = invalidates(&keeper);
    assert!(
        told.len() == 1 && told[0]["reason"] == "CollectionDropped",
        "CLAIM ({leg}, told): the drop's ONE `invalidate`, CollectionDropped, is applied: {:?}",
        keeper.seen().iter().skip(at).collect::<Vec<_>>()
    );
    let told_token = keeper
        .seen()
        .iter()
        .skip(at)
        .find(|s| s.status == 200 && !invalidates_in(&events_of(s)).is_empty())
        .and_then(|s| to_of(s).map(str::to_string));
    assert!(
        told_token.is_some() && keeper.held() == told_token,
        "CLAIM (setup read): the receiver holds the told token: {told_token:?}"
    );
    let place = delivered_of(told_token.as_deref().unwrap_or_default());
    assert!(
        place.iter().all(|(_, hlc)| hlc < until),
        "CLAIM (setup read): the told token's vector (the place) is below the target at every origin: {place:?}, \
         target {until:?}"
    );

    let engine = Arc::clone(&state.engine);
    drop(state);
    let engine = Arc::try_unwrap(engine)
        .unwrap_or_else(|_| panic!("premise: nothing else holds the engine for the rewind"));
    let rewound = engine.rewind_to(until).unwrap();
    assert!(
        rewound.oplog_discarded >= 1,
        "CLAIM (setup read): the rewind discarded 2: {rewound:?}"
    );
    engine.close().map_err(|e| format!("{e:?}")).unwrap();
    let state = state_for(&dir);
    assert!(!holds(&state.engine, 2), "CLAIM (setup read): the rewound member no longer holds 2");
    for _ in 0..3 {
        fresh_pass(&state, node(0xAA)).await;
    }

    assert_eq!(
        read_agains_applied(&keeper),
        1,
        "CLAIM ({leg}, after the rewind): the receiver applies ONE `invalidate`, `EventsNotRetained`: {:?}",
        keeper.seen().iter().map(|s| (s.status, events_of(s))).collect::<Vec<_>>()
    );
    for _ in 0..3 {
        fresh_pass(&state, node(0xAA)).await;
    }
    assert_eq!(
        collection_dropped_applied(&keeper),
        1,
        "CLAIM ({leg}, the drop once): the rewound store still has the drop that was told, so it is not told again: {:?}",
        keeper.seen().iter().map(|s| (s.status, events_of(s))).collect::<Vec<_>>()
    );
}

/// WH-36, B's OWN stale token: B delivers document 1 (T_B1). A takes everything and delivers its document 2 from B's
/// token, so the receiver holds A's newer token. B is given A's `orders` entry (document 2) alone, none of A's progress
/// records; B writes 3, and a retention pass removes everything on B but 3. PREMISES: every progress record B holds is
/// its own, so its belief is T_B1; retention's record at B's origin is above T_B1's (B's records hold an old token
/// below its collected range); at every origin, `min(collected, witnessed)` on B is at or below the receiver's token (a
/// newer one above it). CLAIMS: (1) B's first request is refused `412`; (2) no `invalidate` is ever applied; (3) the
/// next wanted entry, 3, arrives.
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

/// WH-39, the wait outlasts retention, a FOREIGN token. W writes document 1; A takes it and delivers it to a keeping
/// receiver (T_A, whose H names W). B takes everything A holds but W's 1, so N1 makes it wait. A writes 20 and 21; B
/// takes them; a retention pass on B removes everything but 21. B makes NO write of its own between the retention pass
/// and its read-again pass (its wait is in memory). Then B takes W's 1, so it holds H. PREMISES: B waits before
/// retention; retention's record on B at A is above T_A's (B has collected past the position); after the read-again, B's
/// coarse horizon is above `to[B]`, read off the receiver's token. CLAIMS: (0) nothing is sent while H is not held; (1)
/// ONE `EventsNotRetained` is applied; (2) then delivery goes on: the next wanted write (3) is the next body and is
/// applied, and the subscription is active.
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

/// WH-40, the OWN leg: X delivers document 1 (T_X1, X's own token); Y takes everything; X writes 2 and Y takes it; a
/// retention pass on each removes everything but 2. Y's pass runs BEFORE X's registry writes reach Y (none ever do
/// here). PREMISES: T_X1 is X's own; X and Y both hold H; retention has passed the token on both. Y passes, then X
/// twice. CLAIMS: (1) the receiver applies ONE `invalidate`; (2) X's send is refused `412`. (There is no premise that
/// both members sent.)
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

/// WH-40, the FOREIGN leg: the token is a third member's. Z delivers document 1 (T_Z) and writes 2 and 3; X and Y take
/// everything, and X takes what Y holds; a retention pass on each removes everything but 3. X refuses T_Z (`Collected`)
/// and its read-again is applied; Y refuses it too and is refused `412`, naming X's `to`. Z writes 4 and Y takes it;
/// Y's resume pass runs BEFORE any next pass of X's. PREMISES: (p1) at every origin, Y's collected record capped at Y's
/// witnessed vector is at or below X's `to`; (p2) Y's coarse horizon is above X's `to` at Y's own origin (Y is behind
/// there by its belief write after the `412`). CLAIMS: (1) the receiver applies ONE `invalidate`; (2) Y is refused
/// `412`; (3) Y resumes from X's `to`: the next wanted write (4) is the next body, sent by Y with `from` X's `to`, and
/// it is applied. X's read-again applied, and the receiver holding X's `to`, is product output, so it is CLAIM (0), no
/// premise.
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

/// WH-41, a receiver with NO token: A delivers document 1 to it. B takes the subscription and `orders`, and none of
/// A's progress records; B writes 2 and 3, and a retention pass removes everything on B but 3. PREMISES: B holds no
/// progress record of the subscription; B has collected past its own view. CLAIMS: (1) B's first body is ONE bare
/// `invalidate`, `EventsNotRetained`, alone; (2) the subscription is active on B; (3) delivery goes on: document 4,
/// written after, is applied, and B sends no second `invalidate`.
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

/// The read-again for retention is spelled `EventsNotRetained`, as the stream's reasons are (`StateApplied` stands
/// beside it in `owes.readAgain`). The world is WH-41's, built the same way: A delivers document 1 to a receiver with NO
/// token; B takes the subscription and `orders`, and none of A's progress records; B writes 2 and 3, and a retention
/// pass removes everything on B but 3. PREMISES: B holds no progress record of the subscription; B has collected past
/// its own view. CLAIM: B's first body is ONE event, an `invalidate` whose `reason` is the string `EventsNotRetained`,
/// read off the raw body (not through `is_read_again`).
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

/// The world WH-24r's two legs, (i) and (ii), share. A delivers document 1 (T1), then 2 (T2); then A writes `x`, to
/// ANOTHER collection, which no subscription wants, and makes a quiet pass under a heartbeat of 0, so the pass has
/// nothing to send (where coverage is recorded, under T2's digest). That pass reaches the empty keeping batch because
/// the record write of 2's accepted delivery is an own-origin entry above T2, with or without `x`; `x` is kept, and is
/// not needed. With `collect`, a retention pass removes everything but the newest; without it (WH-24r (i)) what T1 names
/// is still in the log. The receiver is restored to T1, holding what it applied up to it; A writes 3. PREMISE, with
/// `collect`: retention's record at A is above T1's.
///
/// With `b_covers` (WH-24r (i)), a second member B makes a coverage of T2 that outlives A's: B writes `b0` to its own
/// collection, which A takes before it delivers, so T2 names B's origin (else B's pass from T2 is due an empty
/// delivery at an origin new to the token). After A's quiet pass, A writes `x2` elsewhere (so B's window does not
/// lean on A's record writes alone); B takes A's own entries and makes one pass from T2 under a heartbeat of 0,
/// recording coverage under T2's digest in ITS OWN record; A takes B's own entries. A's `412` from T1 later rewrites
/// A's own record only: B's coverage of T2 stays, as A holds it.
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
    // Printed for a run on the base (test side only): where the quiet pass plans from, T2's vector lowered to the
    // witnessed vector, and what it is `behind` there (`None`: the early `continue`; `Some`: the empty keeping batch).
    let witnessed = state.engine.witnessed_vector().unwrap();
    let planned = delivered_of(&t2).meet(&witnessed);
    eprintln!(
        "[{id}]: the quiet pass after T2 is behind at {:?} (T2 lowered {planned:?}; witnessed {witnessed:?})",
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

/// WH-24r (ii): [`a_receiver_restored_below_retention`]. The restored receiver's token is planned from alone.
/// CLAIM: exactly ONE `EventsNotRetained` is applied, and it was sent from T1.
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

// -- Coverage and E2 --------------------------------------------------------------------------------------------------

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

/// E2's threshold, `now − oplog retention + margin`, computed by the TEST from the fields of `limits` (a premise
/// never reads the product's margin or threshold): the margin is the heartbeat, the pass, one retry and the clock
/// difference, and 1 s over.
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

/// The digest a record's coverage names the token it was scanned from by: the first 8 bytes of the SHA-256 of the
/// token as the receiver holds it, in lower-case hex.
fn token_digest(token: &str) -> String {
    use sha2::{Digest, Sha256};
    Sha256::digest(token.as_bytes())[..8].iter().map(|b| format!("{b:02x}")).collect()
}

/// The coverage THIS member's own progress record of `subscription` holds (`coverage: { of, through }`): the digest of
/// the token it was scanned from, and its vector. `None` where the record, or the field, is not there.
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

/// WH-24r (i): [`a_receiver_restored`], with NO retention pass and with B's coverage of T2 (one member alone cannot
/// hold a coverage of another token than the one it plans from, since every write of its record but the coverage write
/// drops it). The restored receiver's token is planned from alone. CLAIMS: (1) the quiet pass recorded coverage in A's
/// own record under the digest of T2, the receiver's NEWER token, and it covers `x`; (1b) B's pass recorded coverage in
/// B's record, as A holds it, under T2's digest, and it covers 2; (2) what T1 names is sent again: the receiver applies
/// 2 again, then 3, each once.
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

/// WH-24, a quiet subscription with an OWN token: A delivers document 1 (T1); then, for longer than a retention of 0, A
/// writes only to ANOTHER collection (`x1`, then `x2`), with a quiet pass under a heartbeat of 0 after each; a retention
/// pass removes everything but the newest; then A writes 2, which is wanted. PREMISES: the receiver holds T1 through the
/// quiet stretch; T1's vector is below what was collected; every component of T1 is YOUNGER than E2's threshold under
/// the default limits (so no empty delivery is due). CLAIMS: (1) NO `invalidate` is sent; (2) the next wanted entry, 2,
/// is delivered, its `from` T1, and applied.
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

// -- S2 in the webhook's render -------------------------------------------------------------------------------------------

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
/// name would end holding: a premise's reading of the stored entries, never of a render.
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

/// FS-6a's five two-member worlds (a change stream sends in ARRIVAL order, so the webhook's form has a delivery pass
/// BETWEEN the two arrivals). Members A (which delivers) and B of a `field` collection hold document 1 (none in world 5).
/// B writes first (t1); A, which has not heard it, writes later (t2) (in world 2, A deletes first and B writes later:
/// there A ends wrong by the order of the writes themselves); A's receiver is registered and A passes, sending its own
/// write; only then does B's write reach A, and A passes again. Answers A's state and the document-1 entries A delivers
/// in the order they reached it (its own, then B's; a premise filters them by `entries_for_delivery`, the dispatcher's
/// own walk), with the receiver and B.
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

/// FS-6a (one test a world, so each world is shown red at base on its own). Through the dispatcher, with a real socket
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

/// FS-6b. The world: a `field` collection; document 1 inserted, written again (an update or replace entry) and then
/// deleted, all before the first delivery, so that the stored record says no document stands and every entry of
/// document 1 is shown as a `delete`, the `Delete` entry's own among them. A subscription that lists `delete` alone.
/// PREMISES, read from the stored entries and record: the second write is not logged as a delete; the removal is logged
/// as one (and is wanted by its kind, so the claim names the OTHER entry); document 1 does not stand. CLAIM: the
/// removal that arrives under the second write's entry is told, as `delete`.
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

/// FS-6f, a GUARD. The world: a `field` collection and a subscription that lists `insert`; document 1 inserted, then
/// written 65 times more (more than a batch, 64), each an update or replace whose SENT name, document 1 standing, is its
/// own and not listed; then document 2 inserted. PREMISES, read from the stored entries and record: the 65 entries are
/// logged as updates or replaces; document 1 stands. CLAIM: document 2's insert is delivered, within six passes.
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

/// FS-6h: a `field` entry of a life dropped before delivery is history here. Document 1 is written twice, the collection
/// is dropped before either entry is delivered, and the name is made again, so a row stands and both entries are at or
/// below its drop record. PREMISE: the new row was made above both entries. CLAIM: each goes out BARE: under its own
/// name, with `documentKey` and no `fullDocument`, and no request carries the entries' text.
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

/// FS-9, a GUARD with a `field` leg (the count is of the read of the STORED DOCUMENT RECORD of a standing life; the
/// test of whether an entry is a dropped life's is not counted).
/// - `document`, a standing life: CLAIMS: each event is its entry's own image; no stored document was read for them.
/// - `document`, oversized: CLAIM: the event still goes, with `fullDocumentOmitted` and no `fullDocument`.
/// - `field`: the STORED document over the cap with the entry's body under it (PREMISE, read from the stored entry and
///   document). CLAIM: the event, judged on what is sent, goes stripped.
/// - CLAIM: each stripped event says `omittedReason: "payloadTooLarge"`.
///
/// The read counter's positive control, in this row: one `field` S2 read on this thread moves it by one (PREMISE), so
/// the `document` leg's unmoved counter is a read not made, not a counter that cannot move.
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
        "CLAIM: each stripped event says `omittedReason: \"payloadTooLarge\"`: {stripped:#?}"
    );
}

/// The marked text of WH-17's entry.
const WH17_TEXT: &str = "wh2-wh17-the-entrys-body";

/// WH-17, a GREEN pin, `field`: document 1's stored record is made unreadable (the `test-hooks` seam; its header
/// decodes, its body does not). CLAIMS: nothing of the subscription is sent (so nothing of the entry's body); the
/// position and the token are unmoved; once the record is put back, a later pass delivers.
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

/// WH-42's world: a `document` collection; w1 and w2 (documents 1 and 2, each with a marked text) are written and the
/// collection dropped before either is delivered; where `remade`, the name is made again, so a row stands and w1 and w2
/// are history. PREMISES: both are written; the removal is complete; where `remade`, the new row was made above both.
/// Delivered to a keeping receiver, or to one with no token. Answers w1's and w2's entries, the events the receiver
/// applied, and every request body as text; and T, the drop's own stamp as its record carries it, and each `invalidate`
/// sent, with the `<point>` the test computes for its body (keeping: of its `from`; tokenless: of the stored union as it
/// stood just before the pass that sent it) and its answer; and a third pass.
async fn wh42(
    remade: bool,
    keeping: bool,
) -> (Vec<kimmy_core::OplogEntry>, Vec<Value>, String, Hlc, IdWorldSent) {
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
    let t = state
        .engine
        .collection_dropped_at(orders_id())
        .unwrap()
        .expect("CLAIM (setup read): the drop's record stands")
        .hlc;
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
    let mut sent = IdWorldSent::new();
    for _ in 0..3 {
        let at = keeper.seen().len();
        let union = stored_union(&state.engine, "wh2_wh42");
        fresh_pass(&state, node(0xAA)).await;
        for seen in keeper.seen().iter().skip(at) {
            let point = if keeping {
                point_of_from(from_of(seen).unwrap_or_default())
            } else {
                point_of_union(&union)
            };
            for e in invalidates_in(&events_of(seen)) {
                sent.push((e, point.clone(), seen.status));
            }
        }
    }
    let applied = keeper.applied.lock().clone();
    (written, applied, bodies(&keeper), t, sent)
}

/// WH-42's claims: w1 then w2 are delivered, each BARE (its own name, `documentKey`, no `fullDocument`), and NEITHER
/// MARKED TEXT IS IN ANY REQUEST BODY.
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

/// One leg of WH-42: [`wh42`]'s world, its claims ([`assert_wh42`], first), and the drop's: after w1 and w2 go bare,
/// THEN ONE `invalidate`, `CollectionDropped`, `clusterTime` T, with the `invalidate` id
/// ([`id_world_wh42_then_the_invalidate`]). Each leg is a test of its own, so each is seen red at base.
async fn wh42_leg(remade: bool, keeping: bool, leg: &str) {
    let (written, applied, bodies, t, sent) = wh42(remade, keeping).await;
    assert_wh42(leg, &written, &applied, &bodies);
    id_world_wh42_then_the_invalidate(leg, &applied, t, &sent);
}

/// WH-42 (a), no row, a keeping receiver: [`wh42_leg`].
#[tokio::test]
async fn a_dropped_lifes_document_entries_go_bare_with_no_row() {
    wh42_leg(false, true, "no row, a keeping receiver").await;
}

/// WH-42 (a), no row, a receiver with no token: [`wh42_leg`].
#[tokio::test]
async fn a_dropped_lifes_document_entries_go_bare_with_no_row_to_a_receiver_with_no_token() {
    wh42_leg(false, false, "no row, a receiver with no token").await;
}

/// WH-42 (b), the name made again, a keeping receiver: [`wh42_leg`].
/// At 0f94b262: after w1 and w2 go bare (a first delivery), the token chain's `lowest` is at or below the new life's
/// floor, so the pass is refused `BelowTheFloor` and sends ONE `EventsNotRetained` read-again. RED at "the
/// `invalidate`'s reason is CollectionDropped".
#[tokio::test]
async fn a_dropped_lifes_document_entries_go_bare_with_the_name_made_again() {
    wh42_leg(true, true, "the name made again, a keeping receiver").await;
}

/// WH-42 (b), the name made again, a receiver with no token: [`wh42_leg`].
#[tokio::test]
async fn a_dropped_lifes_document_entries_go_bare_with_the_name_made_again_to_a_receiver_with_no_token()
 {
    wh42_leg(true, false, "the name made again, a receiver with no token").await;
}

/// WH-32 and WH-44's marked texts: the lost write's value and the new life's document at that path.
const LOST_TEXT: &str = "wh2-the-lost-value";
const NEW_LIFE_TEXT: &str = "wh2-the-new-lifes-value";

/// WH-32 (a)'s world (NR-23's world, `field`), on the delivering member M (`m`, the webhook state's engine): M has
/// written X's field `x` (its winner). P's older write of `x` (holding [`LOST_TEXT`]) lost to it on M0, which reported
/// it. Q drops the collection (D), which M has not heard. M then takes M0's report, relayed, and reports the loss
/// itself, stamped after D by its clock, over a lost write at or below D; then D (and M finishes its purge); and, where
/// `remade` (leg (a)), Q's new life of the name, with X holding [`NEW_LIFE_TEXT`] at `x`; otherwise (leg (b)) no row.
/// PREMISES: each stamp's order (the report's entry is NOT history, its lost write IS); where `remade`, the new row
/// stands. Answers the lost write's stamp as an event writes it, and M's own report's stamp as its event writes it (its
/// `clusterTime`: the copies of one report differ only there).
fn an_ended_lifes_report(m: &Engine, remade: bool) -> (String, String) {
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
    (
        format!("{}-{}-{}", lost.stamp.hlc, lost.stamp.node, lost.stamp.epoch.to_hex()),
        report.stamp.hlc.to_string(),
    )
}

/// Passes on `state` as A until one sends `keeper` nothing, at most six. A PREMISE: the chain went quiet before the cap.
async fn until_quiet(state: &kimmy_api::SharedState, keeper: &Keeper, leg: &str) {
    for _ in 0..6 {
        let before = keeper.seen().len();
        fresh_pass(state, node(0xAA)).await;
        if keeper.seen().len() == before {
            return;
        }
    }
    panic!("CLAIM ({leg}): the chain goes quiet within six passes: {:?}", keeper.seen());
}

/// The `conflictResolved` events `applied` holds.
fn reports_in(applied: &[Value]) -> Vec<Value> {
    applied.iter().filter(|e| e["operationType"] == "conflictResolved").cloned().collect()
}

/// WH-32's claims, on a keeping receiver's report of an ended life, the passes run until the chain goes quiet: M's own
/// report (minted above D) is among the reports applied; `winner` is `{valueOmitted: true, omittedReason:
/// "historyEntry"}` (no stamp, no value, not `null`) in each; and H is unmoved by the request that carried it.
async fn assert_wh32(remade: bool, leg: &str) {
    let dir = tempfile::tempdir().unwrap();
    let state = state_for(&dir);
    let (_, minted_above_d) = an_ended_lifes_report(&state.engine, remade);
    let keeper = keeping_receiver(&state, "wh2_wh32", &["conflictResolved"]).await;
    until_quiet(&state, &keeper, leg).await;

    let applied = keeper.applied.lock().clone();
    let reports = reports_in(&applied);
    assert!(
        reports.iter().any(|r| r["clusterTime"] == minted_above_d.as_str()),
        "CLAIM ({leg}): M's own report, minted above D (clusterTime {minted_above_d}), is applied: {reports:#?}"
    );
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

/// WH-32 (a), a GREEN pin: the report minted above an unheard drop, the name made again.
#[tokio::test]
async fn an_ended_lifes_report_minted_above_an_unheard_drop_omits_the_winner() {
    assert_wh32(true, "the name made again").await;
}

/// WH-32 (b), a GREEN pin: the collection gone, no row.
#[tokio::test]
async fn an_ended_lifes_report_with_no_row_omits_the_winner() {
    assert_wh32(false, "no row").await;
}

/// WH-44's claims, on WH-32 (a)'s world with its marked texts, the passes run until the chain goes quiet (under the
/// cure, the drop's `invalidate` among them): NEITHER MARKED TEXT IS IN ANY REQUEST BODY; `loser` is `{stamp,
/// valueOmitted: true, omittedReason: "historyEntry"}` with no `truncated`; `winner` is `{valueOmitted: true,
/// omittedReason: "historyEntry"}` with no stamp.
async fn assert_wh44(keeping: bool, leg: &str) {
    let dir = tempfile::tempdir().unwrap();
    let state = state_for(&dir);
    let (lost_stamp, _) = an_ended_lifes_report(&state.engine, true);
    let keeper = if keeping {
        keeping_receiver(&state, "wh2_wh44", &["conflictResolved"]).await
    } else {
        tokenless_receiver(&state, "wh2_wh44", &["conflictResolved"]).await
    };
    until_quiet(&state, &keeper, leg).await;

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

/// WH-44 (a), a GREEN pin: a keeping receiver.
#[tokio::test]
async fn an_ended_lifes_report_carries_no_document_content_to_a_keeping_receiver() {
    assert_wh44(true, "a keeping receiver").await;
}

/// WH-44 (b), a GREEN pin on the base (the order of the two reasons can be wrong only in the fix or a plant): a
/// receiver with no token. Its report of an ended life says `historyEntry`, never `noReceiverToken`.
#[tokio::test]
async fn an_ended_lifes_report_carries_no_document_content_to_a_receiver_with_no_token() {
    assert_wh44(false, "a receiver with no token").await;
}

/// WH-30's marked text.
const WH30_TEXT: &str = "wh2-wh30-the-document";

/// WH-30: subscriptions with no `receiverToken`, a leg each, `field` and `document`. Document 1 is inserted and written
/// again; in the `field` leg document 2 is also inserted and deleted, so that S2 would name its insert `delete` (the name
/// from the member's state differs from the entry's). CLAIMS: no event carries `fullDocument`, nor the document's text;
/// each carries `documentOmitted: "noReceiverToken"`, `documentKey` and its entry's own name; no S2 read is made (S2's
/// counter unmoved, with a positive control in the same row, one `field` read that moves it).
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

/// WH-30g, a GUARD: the same with `receiverToken: true`, a leg each, `field` and `document`, one insert (whose body is
/// what stands). CLAIM: the event carries the document, as stored.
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

// -- T, `told`, order not omission, the event and its id ---------------------------------------------------------------
//
// Labels: a `premise:` asserts only what the test itself set up (its own steps, hold (a), a collection's markers and
// floor, `state_held`, a seam's own count). Every assert on what the product answers or sends is a `CLAIM:`.

/// The `invalidate` events among `events`.
fn invalidates_in(events: &[Value]) -> Vec<Value> {
    events.iter().filter(|e| e["operationType"] == "invalidate").cloned().collect()
}

/// Every event the receiver applied, in order.
fn applied_events(keeper: &Keeper) -> Vec<Value> {
    keeper.applied.lock().clone()
}

/// The `invalidate` events the receiver applied, in order.
fn invalidates(keeper: &Keeper) -> Vec<Value> {
    invalidates_in(&applied_events(keeper))
}

/// Every `invalidate` the receiver was SENT, applied or not, in the order of the requests.
fn invalidates_sent(keeper: &Keeper) -> Vec<Value> {
    keeper.seen().iter().flat_map(|seen| invalidates_in(&events_of(seen))).collect()
}

/// The position of each applied event, by what it is: `"inv"` for an `invalidate`, else its document's `_id` as text.
/// "Before the `invalidate`" and "after it" are then one comparison of two indexes.
fn order_of(keeper: &Keeper) -> Vec<String> {
    applied_events(keeper)
        .iter()
        .map(|e| {
            if e["operationType"] == "invalidate" {
                "inv".to_string()
            } else {
                e["documentKey"]["_id"].to_string()
            }
        })
        .collect()
}

/// The index of `what` in `order`, asserted present once (a CLAIM: it reads what the receiver applied).
fn position_of(order: &[String], what: &str, leg: &str) -> usize {
    let at: Vec<usize> =
        order.iter().enumerate().filter(|(_, x)| *x == what).map(|(i, _)| i).collect();
    assert_eq!(at.len(), 1, "CLAIM ({leg}): {what} is applied exactly once: {order:?}");
    at[0]
}

/// The first 16 hex characters of a SHA-256 of `bytes` (the id's `<point>`).
fn hex16(bytes: &[u8]) -> String {
    use sha2::Digest as _;
    sha2::Sha256::digest(bytes).iter().take(8).map(|b| format!("{b:02x}")).collect()
}

/// `<point>` for a keeping receiver: of the `from` token as it was sent in the body (empty for a lost receiver).
fn point_of_from(from: &str) -> String {
    hex16(from.as_bytes())
}

/// `<point>` for a tokenless receiver: the BSON bytes of the stored union, written as the progress record writes
/// `delivered`: each key the origin's wire string, each value a generic `Binary` of `Hlc::to_bytes`, in the vector's own
/// order (origins ascending).
fn point_of_union(union: &kimmy_core::VersionVector) -> String {
    let mut delivered = bson::Document::new();
    for (origin, hlc) in union.iter() {
        delivered.insert(
            origin.to_string(),
            bson::Binary {
                subtype: bson::spec::BinarySubtype::Generic,
                bytes: hlc.to_bytes().to_vec(),
            },
        );
    }
    hex16(&bson::serialize_to_vec(&delivered).unwrap())
}

/// The stored union of `subscription`'s progress records on `e` (the maximum of every member's `delivered`), read from
/// the progress collection as the test reads any stored document.
fn stored_union(e: &Engine, subscription: &str) -> kimmy_core::VersionVector {
    let mut union = kimmy_core::VersionVector::new();
    let Ok(meta) = e.get_collection("__kimmy", dispatch::PROGRESS_COLLECTION) else { return union };
    let prefix = format!("{subscription}:");
    e.for_each_doc(&meta, WalkScope::Background, |_, document| {
        if document.get_str("_id").is_ok_and(|id| id.starts_with(&prefix))
            && let Ok(delivered) = document.get_document("delivered")
        {
            for (origin, value) in delivered {
                let (Ok(origin), Some(bson::Bson::Binary(raw))) =
                    (origin.parse::<kimmy_core::Origin>(), Some(value))
                else {
                    continue;
                };
                if let Ok(bytes) = raw.bytes.as_slice().try_into() {
                    let hlc = Hlc::from_bytes(bytes);
                    if hlc > union.get(origin) {
                        union.insert(origin, hlc);
                    }
                }
            }
        }
        Ok(true)
    })
    .unwrap();
    union
}

/// The `Hlc` of the highest stamp `vector` names (`top_of`'s), else ZERO.
fn top_hlc(vector: &kimmy_core::VersionVector) -> Hlc {
    vector.iter().map(|(_, hlc)| hlc).max().unwrap_or(Hlc::ZERO)
}

/// The `invalidate` id: `invalidate-<collection id, 16 hex>-<B>-<point>`, `B` written as the HLC
/// (`{wall}.{counter}`).
fn the_id(collection: kimmy_core::ids::CollectionId, b: Hlc, point: &str) -> String {
    format!("invalidate-{:016x}-{b}-{point}", collection.0)
}

/// The witness rule in one place: the event is an `invalidate` with `reason`, `clusterTime` B and the `invalidate` id.
/// Each is a CLAIM: it reads what was sent.
fn assert_the_invalidate(
    e: &Value,
    reason: &str,
    b: Hlc,
    point: &str,
    collection: kimmy_core::ids::CollectionId,
    leg: &str,
) {
    assert_eq!(
        e["operationType"], "invalidate",
        "CLAIM ({leg}): the event is an `invalidate`: {e}"
    );
    assert_eq!(e["reason"], reason, "CLAIM ({leg}): the `invalidate`'s reason is {reason}: {e}");
    assert_eq!(
        e["eventId"].as_str(),
        Some(the_id(collection, b, point).as_str()),
        "CLAIM ({leg}): the `invalidate` carries the `invalidate` id: {e}"
    );
    assert_eq!(
        e["clusterTime"].as_str(),
        Some(b.to_string().as_str()),
        "CLAIM ({leg}): the `invalidate`'s `clusterTime` is B, the id's own text: {e}"
    );
}

/// The id of `shop.orders` on `state` (its row's, or derived from the name when no row stands).
fn orders_id() -> kimmy_core::ids::CollectionId {
    kimmy_core::ids::CollectionId::derive("shop", "orders")
}

/// Drop `shop.orders` on `state`, finish its purges, and answer T as the test reads it: the drop's own stamp, as its
/// entry carries it (`collection_dropped_at` of the old id). Both asserts read the product's answer: CLAIMs.
fn drop_orders(state: &kimmy_api::SharedState) -> kimmy_core::Stamp {
    let id = orders_id();
    assert!(
        state.engine.drop_collection("shop", "orders").unwrap(),
        "CLAIM (setup read): the drop of `shop.orders` answers that it dropped it"
    );
    state.engine.finish_purges_now().unwrap();
    state
        .engine
        .collection_dropped_at(id)
        .unwrap()
        .expect("CLAIM (setup read): the drop's record stands")
}

// -- Drops, group A: WH-1, ST-21, WH-2, WH-2b, WH-3, WH-3n, WH-3d, WH-3e, WH-3k, WH-3s, WH-5b ----------------------------
//
// The drop's `invalidate`: `{ eventId, operationType: "invalidate", reason: "CollectionDropped", clusterTime: B,
// database, collection }`, B = T, the latest of D1, D2 and F, and `<point>` the `from` as sent (keeping) or the stored
// union (tokenless). The test takes T from what it did: the drop's own stamp, or the floor or the record it built. A
// silence is witnessed by a later insert of another document being the next body.
//
// At 0f94b262 a keeping receiver whose token is at or below the row's floor in force (a drop's, `max(incarnation_floor,
// sweep_owed)`) is refused `BelowTheFloor` and sent ONE `EventsNotRetained` read-again to the cap (dispatch.rs
// :2286–2302); the fix replaces it. A receiver with no token, a first delivery and a drop with no row are not refused,
// and there nothing sends a drop's `invalidate`.

/// WH-3e's "after the burial": the burials S-db held, run as the next apply of a database drop or a start runs them.
/// They bury at the database drop's stamp and mint no per-collection `DropCollection` entry.
fn finish_the_held_burials(state: &kimmy_api::SharedState) {
    state.engine.bury_under_database_tombstones().unwrap();
}

/// The `_id` of the entry at the floor's own `Hlc` (ST-21's tie) and of the insert above it.
const DROP_WORLD_TIE: i64 = 2;
const DROP_WORLD_ABOVE: i64 = 3;

/// Insert `{ _id: id }` into `shop.orders` as it stands on `state` (no creation is asked, so nothing else is minted),
/// and answer the insert's stamp as the log holds it.
fn drop_world_insert(state: &kimmy_api::SharedState, id: i64) -> kimmy_core::Stamp {
    let meta =
        state.engine.get_collection("shop", "orders").expect("premise: `shop.orders` stands");
    state.engine.insert(&meta, doc! { "_id": id, "v": id }).unwrap();
    stamp_of(&state.engine, kimmy_core::OpKind::Insert, id)
}

/// Hold (a)'s premise, from the test's own record of its steps, reading no product state: every wanted entry at or
/// below T (`at_or_below_t`, by `_id`) was written on, or replicated by the test to, the delivering member before
/// the pass (`on_the_member`).
fn drop_world_cap_premise(leg: &str, at_or_below_t: &[i64], on_the_member: &[i64]) {
    assert!(
        at_or_below_t.iter().all(|id| on_the_member.contains(id)),
        "premise: hold (a) ({leg}): every wanted entry at or below T, {at_or_below_t:?}, was put on the delivering \
         member by the test before the pass: {on_the_member:?}"
    );
}

/// Passes on `state` as A until the receiver has applied `count` events, or a bound is reached (BATCH is 64).
async fn drop_world_deliver(state: &kimmy_api::SharedState, keeper: &Keeper, count: usize) {
    for _ in 0..(count / 64 + 8) {
        if keeper.applied.lock().len() >= count {
            break;
        }
        fresh_pass(state, node(0xAA)).await;
    }
}

/// `n` passes on `state` as A, one after another. Before each: how many requests the receiver had seen, and the stored
/// union of `subscription` as it then stood (what a tokenless pass plans from: its `<point>`). A pass sends one
/// request a subscription.
async fn drop_world_passes(
    state: &kimmy_api::SharedState,
    keeper: &Keeper,
    subscription: &str,
    n: usize,
) -> Vec<(usize, kimmy_core::VersionVector)> {
    let mut log = Vec::new();
    for _ in 0..n {
        log.push((keeper.seen().len(), stored_union(&state.engine, subscription)));
        fresh_pass(state, node(0xAA)).await;
    }
    log
}

/// A keeping receiver's `<point>`: of the `from` of the accepted body that carried the first `invalidate` (empty: none).
fn drop_world_from_point(keeper: &Keeper) -> String {
    keeper
        .seen()
        .iter()
        .find(|s| s.status == 200 && !invalidates_in(&events_of(s)).is_empty())
        .map(|s| point_of_from(from_of(s).unwrap_or_default()))
        .unwrap_or_default()
}

/// A tokenless receiver's `<point>`: of the stored union, as it stood before the pass that sent the first
/// `invalidate` (`log` from [`drop_world_passes`]; empty: none was sent).
fn drop_world_union_point(keeper: &Keeper, log: &[(usize, kimmy_core::VersionVector)]) -> String {
    let Some(at) = keeper.seen().iter().position(|s| !invalidates_in(&events_of(s)).is_empty())
    else {
        return String::new();
    };
    log.iter()
        .rev()
        .find(|(before, _)| *before <= at)
        .map(|(_, union)| point_of_union(union))
        .unwrap_or_default()
}

/// The witness of a silence: the first request the receiver saw from `at` on carries `id`'s insert first, and no
/// `invalidate`.
fn drop_world_next_body_is(keeper: &Keeper, at: usize, id: i64) -> bool {
    keeper.seen().get(at).is_some_and(|s| {
        let events = events_of(s);
        !events.is_empty()
            && invalidates_in(&events).is_empty()
            && ids_in(s).first().map(String::as_str) == Some(id.to_string().as_str())
    })
}

/// What the receiver was sent from request `at` on, for a message.
fn drop_world_sent_since(keeper: &Keeper, at: usize) -> Vec<(u16, Vec<Value>)> {
    keeper.seen().iter().skip(at).map(|s| (s.status, events_of(s))).collect()
}

/// That no event applied after the first `invalidate` is at or below `t` (by its `clusterTime`). A CLAIM.
fn drop_world_nothing_at_or_below_after(keeper: &Keeper, t: Hlc, leg: &str) {
    let applied = applied_events(keeper);
    let after = applied
        .iter()
        .position(|e| e["operationType"] == "invalidate")
        .map_or(applied.len(), |at| at + 1);
    assert!(
        applied[after..]
            .iter()
            .filter(|e| e["operationType"] != "invalidate")
            .all(|e| { cluster_time(&e["clusterTime"]) > (t.wall_ms, u64::from(t.counter)) }),
        "CLAIM ({leg}): nothing at or below T ({t}) comes after the `invalidate`: {applied:#?}"
    );
}

/// The drop's entry `b` logged for `shop.orders`, after [`drop_orders`] on `b`: T as the drop's own stamp, and the entry.
fn drop_world_drop_on(b: &kimmy_api::SharedState) -> (kimmy_core::Stamp, kimmy_core::OplogEntry) {
    let t = drop_orders(b);
    let entry = everything(&b.engine)
        .into_iter()
        .find(|e| e.kind == kimmy_core::OpKind::DropCollection && e.collection == orders_id())
        .expect("CLAIM (setup read): the drop's entry is logged");
    (t, entry)
}

/// The late-drop world's start (two members, a `document` collection, so no `field` state anywhere): A writes the life
/// before the drop (`life_before`, by `_id`) and delivers it all to the receiver (keeping or tokenless), so it is caught
/// up; B takes everything A holds. The drop, on B, is the test's to make.
struct DropWorldLate {
    _dirs: (tempfile::TempDir, tempfile::TempDir),
    a: kimmy_api::SharedState,
    b: kimmy_api::SharedState,
    keeper: Arc<Keeper>,
}

async fn drop_world_late(
    id: &str,
    keeping: bool,
    life_before: std::ops::Range<i64>,
) -> DropWorldLate {
    let (da, db) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let (a, b) = (state_for(&da), state_for(&db));
    let meta = document_orders(&a);
    let docs: Vec<bson::Document> = life_before.map(|i| doc! { "_id": i, "v": i }).collect();
    let count = docs.len();
    assert!(
        a.engine.insert_many(&meta, docs).is_ok(),
        "CLAIM (setup read): A writes the life before the drop"
    );
    let keeper = if keeping {
        keeping_receiver(&a, id, &[]).await
    } else {
        tokenless_receiver(&a, id, &[]).await
    };
    drop_world_deliver(&a, &keeper, count).await;
    assert_eq!(
        keeper.applied.lock().len(),
        count,
        "CLAIM (setup read): A delivers the life before the drop, and the receiver is caught up"
    );
    replicate(&b, &a);
    DropWorldLate { _dirs: (da, db), a, b, keeper }
}

// -- WH-1 --------------------------------------------------------------------------------------------------------------

/// WH-1's world: M writes i (document 1) into a `document` collection; A takes it by entries and its receiver is
/// registered, i undelivered; M drops the collection (T, the drop's own stamp). A takes the removal by a scoped page
/// from M (`by_page`; a page that grants nothing and applies no state) or by the drop's entry (the control). Answers
/// A, the receiver, T, and the directories.
async fn drop_world_wh1(
    id: &str,
    by_page: bool,
) -> (kimmy_api::SharedState, Arc<Keeper>, kimmy_core::Stamp, (tempfile::TempDir, tempfile::TempDir))
{
    let (dm, da) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let (m, a) = (state_for(&dm), state_for(&da));
    document_orders(&m);
    drop_world_insert(&m, 1);
    replicate(&a, &m);
    assert!(holds(&a.engine, 1), "CLAIM (setup read): A holds i, in the life M made");
    let keeper = keeping_receiver(&a, id, &[]).await;
    later();
    let t = drop_orders(&m);
    if by_page {
        let logged = everything(&a.engine).len();
        by_pages(&a.engine, &m.engine, orders_id());
        assert_eq!(
            everything(&a.engine).len(),
            logged,
            "CLAIM (setup read): the page's removal appends nothing to A's log"
        );
        assert!(
            a.engine.state_held().unwrap().is_empty(),
            "premise: `state_held` is not above the position: a scoped page grants nothing, and it holds nothing"
        );
    } else {
        replicate(&a, &m);
    }
    a.engine.finish_purges_now().unwrap();
    assert!(
        a.engine.get_collection("shop", "orders").is_err()
            && a.engine.collection_dropped_at(orders_id()).unwrap() == Some(t),
        "CLAIM (setup read): A holds no row of `shop.orders`, and the drop's record at T"
    );
    assert!(
        stamp_of(&a.engine, kimmy_core::OpKind::Insert, 1).hlc <= t.hlc,
        "CLAIM (setup read): i is of the ended life, at or below T"
    );
    drop_world_cap_premise("WH-1", &[1], &[1]);
    (a, keeper, t, (dm, da))
}

/// WH-1's claims: i, then ONE `invalidate` (`CollectionDropped`, `clusterTime` T, the `invalidate` id); nothing at or below
/// T after it.
fn drop_world_assert_wh1(keeper: &Keeper, t: kimmy_core::Stamp, leg: &str) {
    let order = order_of(keeper);
    let told = invalidates(keeper);
    assert_eq!(told.len(), 1, "CLAIM ({leg}): i, then ONE `invalidate`: {order:?}");
    assert!(
        position_of(&order, "1", leg) < position_of(&order, "inv", leg),
        "CLAIM ({leg}): i is delivered BEFORE the `invalidate`: {order:?}"
    );
    assert_the_invalidate(
        &told[0],
        "CollectionDropped",
        t.hlc,
        &drop_world_from_point(keeper),
        orders_id(),
        leg,
    );
    drop_world_nothing_at_or_below_after(keeper, t.hlc, leg);
}

/// WH-1: an ended life's insert i, in the log and undelivered; the removal by a scoped page that grants nothing
/// (a `document` collection, `state_held` empty). CLAIMS: i is delivered BEFORE ONE `invalidate`
/// (`CollectionDropped`, `clusterTime` T, the `invalidate` id), and nothing at or below T comes after it.
#[tokio::test]
async fn an_ended_lifes_insert_removed_by_a_page_is_delivered_before_the_one_invalidate() {
    let (a, keeper, t, _dirs) = drop_world_wh1("wh3a_wh1_page", true).await;
    for _ in 0..4 {
        fresh_pass(&a, node(0xAA)).await;
    }
    drop_world_assert_wh1(&keeper, t, "WH-1, the page");
}

/// WH-1's control: the same, the removal taken by the drop's entry.
#[tokio::test]
async fn an_ended_lifes_insert_removed_by_the_drops_entry_is_delivered_before_the_one_invalidate() {
    let (a, keeper, t, _dirs) = drop_world_wh1("wh3a_wh1_entry", false).await;
    for _ in 0..4 {
        fresh_pass(&a, node(0xAA)).await;
    }
    drop_world_assert_wh1(&keeper, t, "WH-1, the control");
}

// -- ST-21 -------------------------------------------------------------------------------------------------------------

/// ST-21's world: a late drop over a standing life, on two members. [`drop_world_late`] with document 1; B's clock is
/// moved ahead (`advance_clock_past`, so that A can be given the same `Hlc`) and B drops (T, its own stamp); A, which has
/// not heard it, writes the TIE (document 2) at T's own `Hlc` (its clock moved to just below T) and then document 3
/// above it; then A takes B's drop by its entry, so the drop reaches A's life late: re-dated above T, swept, its floor
/// (F) at T. Every write of the test is an insert.
struct DropWorldSt21 {
    w: DropWorldLate,
    t: kimmy_core::Stamp,
}

async fn drop_world_st21(id: &str, keeping: bool) -> DropWorldSt21 {
    let w = drop_world_late(id, keeping, 1..2).await;
    let ahead = Hlc::new(kimmy_storage::physical_now_ms() + 5_000, 0);
    let one = stamp_of(&w.b.engine, kimmy_core::OpKind::Insert, 1);
    w.b.engine.advance_clock_past(&kimmy_core::Stamp { hlc: ahead, ..one });
    let (t, _) = drop_world_drop_on(&w.b);
    w.a.engine.advance_clock_past(&kimmy_core::Stamp { hlc: t.hlc.predecessor(), ..t });
    let tie = drop_world_insert(&w.a, DROP_WORLD_TIE);
    let above = drop_world_insert(&w.a, DROP_WORLD_ABOVE);
    assert!(
        tie.hlc == t.hlc && tie.node != t.node && above.hlc > t.hlc,
        "CLAIM (setup read): A's tie is stamped at T's own `Hlc` by another node, and its next insert above it: \
         tie {tie:?}, above {above:?}, T {t:?}"
    );
    replicate(&w.a, &w.b);
    let row = w.a.engine.get_collection("shop", "orders").expect("premise: A's row stands");
    assert!(
        row.created > t.hlc && row.incarnation_floor == Some(t.hlc),
        "premise: the drop reached A's life late: its row is created above T and its floor (F) is at T: created \
         {:?}, floor {:?}",
        row.created,
        row.incarnation_floor
    );
    assert!(
        !holds(&w.a.engine, 1)
            && !holds(&w.a.engine, DROP_WORLD_TIE)
            && holds(&w.a.engine, DROP_WORLD_ABOVE),
        "CLAIM (setup read): the sweep removed 1 and the tie, and kept the insert above T"
    );
    drop_world_cap_premise("ST-21", &[DROP_WORLD_TIE], &[1, DROP_WORLD_TIE, DROP_WORLD_ABOVE]);
    DropWorldSt21 { w, t }
}

/// ST-21, the keeping leg of the tie: [`drop_world_st21`]. CLAIMS: ONE `invalidate` (`CollectionDropped`,
/// `clusterTime` T, the `invalidate` id), and the tie, at the floor's own `Hlc`, is delivered BEFORE it (the tie is
/// the drop's). At 0f94b262: the token of 1 is at or below A's floor (T), so the pass is refused `BelowTheFloor` and
/// sends ONE `EventsNotRetained` read-again to the cap (dispatch.rs :2286–2302), which leaves the tie out (`["1",
/// "inv"]`). RED at its first CLAIM, "1, the tie, then ONE `invalidate`, in that order".
#[tokio::test]
async fn a_late_drops_tie_at_the_floors_hlc_goes_before_the_invalidate() {
    let leg = "ST-21, the tie";
    let world = drop_world_st21("wh3a_st21_tie", true).await;
    let (a, keeper) = (&world.w.a, &world.w.keeper);
    for _ in 0..4 {
        fresh_pass(a, node(0xAA)).await;
    }

    let order = order_of(keeper);
    let upto: Vec<&str> = match order.iter().position(|x| x == "inv") {
        Some(at) => order[..=at].iter().map(String::as_str).collect(),
        None => order.iter().map(String::as_str).collect(),
    };
    assert_eq!(
        upto,
        vec!["1", "2", "inv"],
        "CLAIM ({leg}): 1, the tie, then ONE `invalidate`, in that order: {order:?}"
    );
    let told = invalidates(keeper);
    assert_eq!(told.len(), 1, "CLAIM ({leg}): the tie, then ONE `invalidate`: {order:?}");
    assert!(
        position_of(&order, &DROP_WORLD_TIE.to_string(), leg) < position_of(&order, "inv", leg),
        "CLAIM ({leg}): the tie at the floor's own `Hlc` goes BEFORE the `invalidate`: {order:?}"
    );
    assert_the_invalidate(
        &told[0],
        "CollectionDropped",
        world.t.hlc,
        &drop_world_from_point(keeper),
        orders_id(),
        leg,
    );
}

/// ST-21, the keeping leg above the floor: [`drop_world_st21`]. CLAIMS: ONE `invalidate` (`CollectionDropped`,
/// `clusterTime` T, the `invalidate` id), and the insert above the floor is delivered AFTER it. At 0f94b262: as in the
/// tie's leg, the floor refusal's read-again to the cap leaves the tie and the insert above out (`["1", "inv"]`). RED
/// at its first CLAIM, "1, the tie, ONE `invalidate`, then the insert above, in that order".
#[tokio::test]
async fn a_late_drops_insert_above_the_floor_goes_after_the_invalidate() {
    let leg = "ST-21, above the floor";
    let world = drop_world_st21("wh3a_st21_above", true).await;
    let (a, keeper) = (&world.w.a, &world.w.keeper);
    for _ in 0..4 {
        fresh_pass(a, node(0xAA)).await;
    }

    let order = order_of(keeper);
    assert_eq!(
        order,
        vec!["1", "2", "inv", "3"],
        "CLAIM ({leg}): 1, the tie, ONE `invalidate`, then the insert above, in that order: {order:?}"
    );
    let told = invalidates(keeper);
    assert_eq!(told.len(), 1, "CLAIM ({leg}): ONE `invalidate`, then the insert above: {order:?}");
    assert!(
        position_of(&order, "inv", leg) < position_of(&order, &DROP_WORLD_ABOVE.to_string(), leg),
        "CLAIM ({leg}): the insert above the floor goes AFTER the `invalidate`: {order:?}"
    );
    assert_the_invalidate(
        &told[0],
        "CollectionDropped",
        world.t.hlc,
        &drop_world_from_point(keeper),
        orders_id(),
        leg,
    );
}

/// ST-21, the failed T read (TOKENLESS): [`drop_world_st21`] with a receiver that keeps no token. CLAIM (setup read):
/// the test's writes are inserts, so no loss entry is in the window. S-floor is armed for `orders` just before a pass.
/// CLAIMS: nothing is sent for the subscription that pass; the next passes deliver the tie, ONE `invalidate`
/// (`CollectionDropped`, `clusterTime` T, the `invalidate` id over the stored union) and the insert above, in that
/// order. Only AFTER those, the PREMISE that S-floor's own count moved (setup; never a gate before the CLAIM).
#[tokio::test]
async fn a_failed_read_of_t_sends_nothing_that_pass_and_the_next_pass_delivers() {
    let leg = "ST-21, the failed read";
    let id = "wh3a_st21_read";
    let world = drop_world_st21(id, false).await;
    let (a, keeper) = (&world.w.a, &world.w.keeper);
    assert!(
        document_entries(&a.engine).iter().all(|e| e.kind == kimmy_core::OpKind::Insert),
        "CLAIM (setup read): the test's writes are inserts, so no loss entry is in the window"
    );
    let fired = kimmy_storage::drop_seams::floor_reads_failed_for_tests();
    let at = keeper.seen().len();
    kimmy_storage::drop_seams::fail_the_next_floor_read_for_tests(orders_id());
    fresh_pass(a, node(0xAA)).await;

    assert_eq!(
        keeper.seen().len(),
        at,
        "CLAIM ({leg}): nothing is sent for the subscription that pass: {:?}",
        drop_world_sent_since(keeper, at)
    );
    let log = drop_world_passes(a, keeper, id, 4).await;
    let order = order_of(keeper);
    let told = invalidates(keeper);
    assert_eq!(
        told.len(),
        1,
        "CLAIM ({leg}): the next pass delivers the tie, ONE `invalidate` and the insert above: {order:?}"
    );
    assert!(
        position_of(&order, &DROP_WORLD_TIE.to_string(), leg) < position_of(&order, "inv", leg)
            && position_of(&order, "inv", leg)
                < position_of(&order, &DROP_WORLD_ABOVE.to_string(), leg),
        "CLAIM ({leg}): the tie, then the `invalidate`, then the insert above: {order:?}"
    );
    assert_the_invalidate(
        &told[0],
        "CollectionDropped",
        world.t.hlc,
        &drop_world_union_point(keeper, &log),
        orders_id(),
        leg,
    );
    assert_eq!(
        kimmy_storage::drop_seams::floor_reads_failed_for_tests(),
        fired + 1,
        "premise: S-floor's own count: it failed one read of `orders`' floor, so the seam was live"
    );
}

// -- WH-2, WH-2b ---------------------------------------------------------------------------------------------------------

/// WH-2: a sweep on the delivering member removes a record. [`drop_world_late`] with document 1, delivered; B drops
/// (T); A, not having heard it, writes 2 above T; A takes the drop by its entry, and its sweep removes 1. CLAIMS: ONE
/// `invalidate` (`CollectionDropped`, `clusterTime` T, the `invalidate` id); the subscription stays active; a later
/// insert is delivered. At 0f94b262: the sweep sets A's floor at T, the token of 1 is below it, and the pass is
/// refused `BelowTheFloor`: ONE `EventsNotRetained` read-again (dispatch.rs :2286–2302). RED at "the `invalidate`'s
/// reason is CollectionDropped".
#[tokio::test]
async fn a_sweep_on_the_delivering_member_sends_one_invalidate_and_the_subscription_goes_on() {
    let leg = "WH-2";
    let id = "wh3a_wh2";
    let w = drop_world_late(id, true, 1..2).await;
    let (t, _) = drop_world_drop_on(&w.b);
    later();
    let two = drop_world_insert(&w.a, 2);
    assert!(two.hlc > t.hlc, "CLAIM (setup read): A's write 2 is stamped above T");
    replicate(&w.a, &w.b);
    let row = w.a.engine.get_collection("shop", "orders").expect("premise: A's row stands");
    assert!(
        row.created > t.hlc && row.incarnation_floor == Some(t.hlc),
        "premise: the drop reached A's life late: created {:?}, floor {:?}",
        row.created,
        row.incarnation_floor
    );
    assert!(
        !holds(&w.a.engine, 1),
        "CLAIM (setup read): the sweep on the delivering member removed a record (1)"
    );
    drop_world_cap_premise(leg, &[], &[1, 2]);
    for _ in 0..3 {
        fresh_pass(&w.a, node(0xAA)).await;
    }

    let told = invalidates(&w.keeper);
    assert_eq!(told.len(), 1, "CLAIM ({leg}): ONE `invalidate`: {:?}", order_of(&w.keeper));
    assert_the_invalidate(
        &told[0],
        "CollectionDropped",
        t.hlc,
        &drop_world_from_point(&w.keeper),
        orders_id(),
        leg,
    );
    assert!(active(&w.a, id), "CLAIM ({leg}): the subscription stays active");
    drop_world_insert(&w.a, 3);
    for _ in 0..2 {
        fresh_pass(&w.a, node(0xAA)).await;
    }
    let order = order_of(&w.keeper);
    assert!(
        position_of(&order, "3", leg) > position_of(&order, "inv", leg)
            && invalidates(&w.keeper).len() == 1,
        "CLAIM ({leg}): a later insert is delivered, and no second `invalidate`: {order:?}"
    );
}

/// WH-2b: the same, caught up first, the removal appending nothing: A delivers 1 and 2 (2 above T), and takes the
/// removal by a scoped page from B (which grants nothing; a `document` collection, so no `field` state), whose sweep
/// removes 1 and appends nothing. CLAIMS: a pass before it sends nothing (`behind` is not none there: A's own record
/// write, after the delivery of 2, stands above the place, so the pass reads a window in which nothing is wanted; WH-2c
/// is the row caught up at its cap); the passes after it, with nothing new written, send ONE `invalidate`
/// (`CollectionDropped`, `clusterTime` T, the `invalidate` id); then a later insert is the next body. At 0f94b262: the
/// page's floor (T) is above the token, so the pass is refused `BelowTheFloor` and sends ONE `EventsNotRetained`
/// read-again. RED at "the `invalidate`'s reason is CollectionDropped".
#[tokio::test]
async fn a_caught_up_subscription_is_sent_the_invalidate_of_a_removal_that_appends_nothing() {
    let leg = "WH-2b";
    let id = "wh3a_wh2b";
    let w = drop_world_late(id, true, 1..2).await;
    let (t, _) = drop_world_drop_on(&w.b);
    later();
    let two = drop_world_insert(&w.a, 2);
    assert!(two.hlc > t.hlc, "CLAIM (setup read): A's write 2 is stamped above T");
    fresh_pass(&w.a, node(0xAA)).await;
    assert!(
        w.keeper.applied_ids().contains(&"2".to_string()),
        "CLAIM (setup read): 2 is delivered: {:?}",
        w.keeper.applied_ids()
    );
    let at = w.keeper.seen().len();
    fresh_pass(&w.a, node(0xAA)).await;
    assert_eq!(
        w.keeper.seen().len(),
        at,
        "CLAIM ({leg}): nothing more is owed: a pass sends nothing: {:?}",
        drop_world_sent_since(&w.keeper, at)
    );
    let logged = everything(&w.a.engine).len();
    by_pages(&w.a.engine, &w.b.engine, orders_id());
    let row = w.a.engine.get_collection("shop", "orders").expect("premise: A's row stands");
    assert!(
        row.created > t.hlc && row.incarnation_floor == Some(t.hlc),
        "premise: the page's removal reached A's life late: created {:?}, floor {:?}",
        row.created,
        row.incarnation_floor
    );
    assert!(
        w.a.engine.state_held().unwrap().is_empty(),
        "premise: `state_held` is not above the position: a scoped page grants nothing, and it holds nothing"
    );
    assert!(
        !holds(&w.a.engine, 1) && everything(&w.a.engine).len() == logged,
        "CLAIM (setup read): the page's sweep removed 1 and appended nothing to A's log"
    );
    drop_world_cap_premise(leg, &[], &[1, 2]);
    for _ in 0..2 {
        fresh_pass(&w.a, node(0xAA)).await;
    }

    let told = invalidates(&w.keeper);
    assert_eq!(
        told.len(),
        1,
        "CLAIM ({leg}): with nothing new written, ONE `invalidate`: {:?}",
        drop_world_sent_since(&w.keeper, at)
    );
    assert_the_invalidate(
        &told[0],
        "CollectionDropped",
        t.hlc,
        &drop_world_from_point(&w.keeper),
        orders_id(),
        leg,
    );
    let after = w.keeper.seen().len();
    drop_world_insert(&w.a, 3);
    fresh_pass(&w.a, node(0xAA)).await;
    assert!(
        drop_world_next_body_is(&w.keeper, after, 3),
        "CLAIM ({leg}): then a later insert is the next body: {:?}",
        drop_world_sent_since(&w.keeper, after)
    );
}

/// WH-2c's and WH-2d's world: WH-2b's, with A CAUGHT UP AT ITS CAP when the removal reaches it, as WH-37 (b)'s
/// early-`continue` leg makes a member caught up (dispatch.rs's tests). [`drop_world_late`] with document 1, delivered
/// by A to a keeping receiver; B holds everything A holds. M, a third member, is made, and A takes M's own entries (its
/// start-up writes), so the token A issues next names M's origin. With `g`: B writes e (document 7, `v` "e") and f
/// (its replace, `v` "f"), and A takes `shop.orders` by a ONE-COLLECTION page from B, so it holds f under `Hold`,
/// above its witnessed vector, and never sees e (g is f). B drops `shop.orders` (T, the drop's own stamp); A writes 2,
/// above T, and delivers it (T2, A's token). M takes A's own entries (A's last is its record write) and passes under a
/// heartbeat of 0: its pass, from T2, finds nothing wanted, and records coverage of T2 that covers A's record write
/// (CLAIM (setup read)). A takes M's progress records by a ONE-COLLECTION page, so A holds M's record as state and its
/// witnessed vector does not hold M's write of it. CLAIM (setup read): T2 joined with M's coverage covers A's witnessed vector:
/// A's next pass is caught up at its cap. Then A takes the removal by a scoped page from B (it grants nothing, and its
/// sweep removes 1 and appends nothing). PREMISES: as WH-2b's; and A's witnessed vector is unchanged by that page, so A
/// is still caught up at its cap.
struct CaughtUpWorld {
    _dirs: (tempfile::TempDir, tempfile::TempDir, tempfile::TempDir),
    a: kimmy_api::SharedState,
    b: kimmy_api::SharedState,
    keeper: Arc<Keeper>,
    t: kimmy_core::Stamp,
    /// e and f (g), document 7's insert and replace on B, where the world was asked to hold g above A's cap.
    held: Option<(kimmy_core::OplogEntry, kimmy_core::OplogEntry)>,
}

async fn caught_up_world(id: &str, leg: &str, g: bool) -> CaughtUpWorld {
    let w = drop_world_late(id, true, 1..2).await;
    let dm = tempfile::tempdir().unwrap();
    let m = state_for(&dm);
    w.a.engine.apply_batch(&own_entries(&m.engine)).unwrap();

    let held = if g {
        let meta = w.b.engine.get_collection("shop", "orders").unwrap();
        w.b.engine.insert(&meta, doc! { "_id": 7_i64, "v": "e" }).unwrap();
        let e = everything(&w.b.engine)
            .into_iter()
            .rfind(|x| x.collection == orders_id() && x.doc_id == Some(kimmy_core::DocId::Int64(7)))
            .expect("CLAIM (setup read): e is logged");
        later();
        w.b.engine
            .replace(&meta, &kimmy_core::DocId::Int64(7), doc! { "_id": 7_i64, "v": "f" }, false)
            .unwrap();
        let f = everything(&w.b.engine)
            .into_iter()
            .rfind(|x| x.collection == orders_id() && x.doc_id == Some(kimmy_core::DocId::Int64(7)))
            .expect("CLAIM (setup read): f is logged");
        by_pages(&w.a.engine, &w.b.engine, orders_id());
        let o = f.stamp.origin();
        let witnessed = w.a.engine.witnessed_vector().unwrap();
        assert!(
            witnessed.get(o) < e.stamp.hlc
                && w.a.engine.oplog_entry(&f.stamp).unwrap().is_some()
                && w.a.engine.oplog_entry(&e.stamp).unwrap().is_none(),
            "premise ({leg}): A's witnessed vector lacks e, and A's log holds f (under `Hold`) and not e: witnessed \
             {:?}, e {:?}, f {:?}",
            witnessed.get(o),
            e.stamp,
            f.stamp
        );
        Some((e, f))
    } else {
        None
    };

    later();
    let (t, _) = drop_world_drop_on(&w.b);
    later();
    let two = drop_world_insert(&w.a, 2);
    assert!(two.hlc > t.hlc, "CLAIM ({leg}, setup read): A's write 2 is stamped above T");
    fresh_pass(&w.a, node(0xAA)).await;
    assert!(
        w.keeper.applied_ids().contains(&"2".to_string()),
        "CLAIM ({leg}, setup read): 2 is delivered: {:?}",
        w.keeper.applied_ids()
    );
    let t2 = w.keeper.held().unwrap_or_default();
    let m_origin = m.engine.origin();
    assert!(
        delivered_of(&t2).get(m_origin) > Hlc::ZERO,
        "CLAIM ({leg}, setup read): T2 names M's origin"
    );
    let progress = w.a.engine.get_collection("__kimmy", "__webhook_progress").unwrap();
    let record_write = everything(&w.a.engine)
        .into_iter()
        .rfind(|x| x.stamp.origin() == w.a.engine.origin())
        .expect("premise: A's log is not empty");
    assert!(
        record_write.collection == progress.id,
        "CLAIM ({leg}, setup read): A's last entry is its record write: {:?}",
        record_write.collection
    );

    m.engine.apply_batch(&own_entries(&w.a.engine)).unwrap();
    let at = w.keeper.seen().len();
    pass_under(&m, node(0xCC), every_pass_records()).await;
    assert!(
        w.keeper.seen().len() == at,
        "CLAIM ({leg}, setup read): M's pass sends nothing: {:?}",
        drop_world_sent_since(&w.keeper, at)
    );
    let coverage = coverage_of(&m.engine, id);
    let a_origin = w.a.engine.origin();
    assert!(
        coverage.as_ref().is_some_and(|(of, through)| {
            *of == token_digest(&t2) && through.get(a_origin) >= record_write.stamp.hlc
        }),
        "CLAIM ({leg}, setup read): M's own record holds coverage under T2's digest ({}), covering A's record write: \
         {coverage:?}",
        token_digest(&t2)
    );

    let m_progress = m.engine.get_collection("__kimmy", "__webhook_progress").unwrap();
    by_pages(&w.a.engine, &m.engine, m_progress.id);
    let (_, through) = coverage.unwrap_or_default();
    assert_eq!(
        coverage_in(&w.a.engine, id, &m.engine.node_id().to_string()).map(|c| c.1),
        Some(through.clone()),
        "CLAIM ({leg}, setup read): A holds M's record, with its coverage"
    );
    let mut joined = delivered_of(&t2);
    joined.merge(&through);
    let witnessed = w.a.engine.witnessed_vector().unwrap();
    assert!(
        joined.meet(&witnessed).behind(&witnessed).is_none(),
        "CLAIM ({leg}, setup read): T2 joined with M's coverage covers A's witnessed vector, so A's pass is caught up at its \
         cap: joined {joined:?}, witnessed {witnessed:?}"
    );

    let logged = everything(&w.a.engine).len();
    by_pages(&w.a.engine, &w.b.engine, orders_id());
    let row = w.a.engine.get_collection("shop", "orders").expect("premise: A's row stands");
    assert!(
        row.created > t.hlc && row.incarnation_floor == Some(t.hlc),
        "premise ({leg}): the page's removal reached A's life late: created {:?}, floor {:?}",
        row.created,
        row.incarnation_floor
    );
    assert!(
        w.a.engine.state_held().unwrap().is_empty(),
        "premise ({leg}): `state_held` is not above the position: a scoped page grants nothing, and it holds \
         nothing"
    );
    assert!(
        !holds(&w.a.engine, 1) && everything(&w.a.engine).len() == logged,
        "CLAIM ({leg}, setup read): the page's sweep removed 1 and appended nothing to A's log"
    );
    assert_eq!(
        w.a.engine.witnessed_vector().unwrap(),
        witnessed,
        "premise ({leg}): the page raised nothing of A's witnessed vector: A is still caught up at its cap"
    );
    let DropWorldLate { _dirs: (da, db), a, b, keeper } = w;
    CaughtUpWorld { _dirs: (da, db, dm), a, b, keeper, t, held }
}

/// WH-2c (it catches an owed test that comes after the early `continue`): a subscription CAUGHT UP AT ITS CAP is told
/// of a removal that appends nothing, on its first pass. [`caught_up_world`] with no g. A passes ONCE, with nothing new
/// written. CLAIM: that pass sends ONE request, carrying the drop's ONE `invalidate`, `CollectionDropped`, alone; it
/// carries `clusterTime` T and the `invalidate` id; then a later insert is the next body. At 0f94b262 the page's floor
/// (T) is above the token, so the pass is refused `BelowTheFloor` and sends ONE `EventsNotRetained` read-again: RED at
/// the first CLAIM.
#[tokio::test]
async fn a_subscription_caught_up_at_its_cap_is_told_of_a_removal_that_appends_nothing_on_its_first_pass()
 {
    let leg = "WH-2c";
    let w = caught_up_world("wh3a_wh2c", leg, false).await;
    let at = w.keeper.seen().len();
    fresh_pass(&w.a, node(0xAA)).await;

    let sent = drop_world_sent_since(&w.keeper, at);
    assert!(
        sent.len() == 1
            && sent[0].1.len() == 1
            && sent[0].1[0]["operationType"] == "invalidate"
            && sent[0].1[0]["reason"] == "CollectionDropped",
        "CLAIM (WH-2c): A's first pass after the removal sends the drop's ONE `invalidate`, CollectionDropped, alone: \
         {sent:?}"
    );
    let told = invalidates(&w.keeper);
    assert_eq!(told.len(), 1, "CLAIM ({leg}): ONE `invalidate` is applied: {sent:?}");
    assert_the_invalidate(
        &told[0],
        "CollectionDropped",
        w.t.hlc,
        &drop_world_from_point(&w.keeper),
        orders_id(),
        leg,
    );
    let after = w.keeper.seen().len();
    drop_world_insert(&w.a, 3);
    fresh_pass(&w.a, node(0xAA)).await;
    assert!(
        drop_world_next_body_is(&w.keeper, after, 3),
        "CLAIM ({leg}): then a later insert is the next body: {:?}",
        drop_world_sent_since(&w.keeper, after)
    );
}

/// WH-2d: [`caught_up_world`] WITH g: A, caught up at its cap, holds g (f, document 7's replace, of B's origin, at or
/// below T) above its cap, and never saw e. A passes once. CLAIMS: no `invalidate`, `CollectionDropped`, in that pass (a
/// build whose caught-up pass tells at once, asking no hold, fails here); the subscription as listed carries
/// `dropNoticeHeld` naming g's `eventId` (at 0f94b262 none is listed: RED at that CLAIM). Then the cover: A takes B's
/// whole log, which raises its vector past g (CLAIM (setup read)), and A passes three times. CLAIMS: the receiver
/// applies document 7 (g), and then the drop's ONE `invalidate`, after it; its `reason`, `clusterTime` T and id; and
/// once it is sent, no `dropNoticeHeld` is listed.
#[tokio::test]
async fn a_subscription_caught_up_at_its_cap_holding_a_change_below_t_above_it_is_sent_the_change_before_the_drop()
 {
    let leg = "WH-2d";
    let w = caught_up_world("wh3a_wh2d", leg, true).await;
    let (_, f) = w.held.clone().expect("premise: the world holds g");
    let o = f.stamp.origin();
    assert!(
        f.stamp.hlc <= w.t.hlc && w.a.engine.witnessed_vector().unwrap().get(o) < f.stamp.hlc,
        "CLAIM ({leg}, setup read): g is at or below T, and still above A's cap: g {:?}, T {:?}",
        f.stamp,
        w.t
    );
    let at = applied_events(&w.keeper).len();
    let seen = w.keeper.seen().len();
    fresh_pass(&w.a, node(0xAA)).await;
    let first: Vec<Value> =
        w.keeper.seen().iter().skip(seen).flat_map(|s| invalidates_in(&events_of(s))).collect();
    assert!(
        !first.iter().any(|e| e["reason"] == "CollectionDropped"),
        "CLAIM ({leg}, no drop notice in the caught-up pass): while g stands above the cap, no `invalidate`, \
         CollectionDropped, is sent: {first:?}"
    );
    let shown = listed(&w.a, "wh3a_wh2d");
    assert_eq!(
        shown["dropNoticeHeld"]["entry"].as_str(),
        Some(dispatch::event_id(&f).as_str()),
        "CLAIM (WH-2d, the hold is listed): the subscription's `dropNoticeHeld` names g's `eventId`: {shown}"
    );

    replicate(&w.a, &w.b);
    assert!(
        w.a.engine.witnessed_vector().unwrap().get(o) >= f.stamp.hlc,
        "CLAIM ({leg}, setup read): the cover raises A's vector past g"
    );
    for _ in 0..3 {
        fresh_pass(&w.a, node(0xAA)).await;
    }

    let after = applied_events(&w.keeper).get(at..).unwrap_or_default().to_vec();
    let g_at = after.iter().rposition(|e| e["documentKey"]["_id"] == 7);
    let drops: Vec<usize> = after
        .iter()
        .enumerate()
        .filter(|(_, e)| e["operationType"] == "invalidate" && e["reason"] == "CollectionDropped")
        .map(|(i, _)| i)
        .collect();
    assert!(
        matches!((g_at, drops.as_slice()), (Some(g), [invalidate]) if g < *invalidate),
        "CLAIM (WH-2d): g, then the drop's ONE `invalidate`: the receiver applies document 7, then ONE \
         `invalidate`, CollectionDropped, after it: {after:?}"
    );
    let told = invalidates(&w.keeper);
    let told_drop: Vec<&Value> =
        told.iter().filter(|e| e["reason"] == "CollectionDropped").collect();
    assert_the_invalidate(
        told_drop[0],
        "CollectionDropped",
        w.t.hlc,
        &drop_world_from_point(&w.keeper),
        orders_id(),
        leg,
    );
    let shown = listed(&w.a, "wh3a_wh2d");
    assert!(
        shown.get("dropNoticeHeld").is_none(),
        "CLAIM ({leg}, the hold is gone once the notice is sent): no `dropNoticeHeld` is listed: {shown}"
    );
}

/// WH-2e, a receiver that holds NO token is told to read again while its drop's `invalidate` is held, by a member CAUGHT
/// UP at its cap (it catches an early `continue` that does not hold for the held list). WH-2d's world
/// ([`caught_up_world`] WITH g) and its first pass. CLAIM: the hold is listed (`dropNoticeHeld` names g's `eventId`; at
/// 0f94b262 none is: RED at that CLAIM). CLAIM (setup read): that pass sent no request. Then the receiver forgets its
/// token. A must hear of it and stay caught up, and a `412` A heard itself would be a record write of A's own, above its
/// place. So K, a fourth member, takes A's own entries and passes under a retention of 0: its empty delivery from T2 is
/// refused `412`, `none` (CLAIM (setup read)), and A takes K's progress records by a ONE-COLLECTION page. CLAIMS (setup
/// read): A holds K's record, which says the receiver holds none and names T2 as the place; A's witnessed vector is as
/// it was before its first pass, so A is still caught up at its cap, and g is still above it. A passes once. CLAIM: that
/// pass sends ONE request, from empty, carrying ONE `invalidate`, `StateApplied` (the read-again), and no
/// `CollectionDropped`, with g held.
#[tokio::test]
async fn a_receiver_holding_no_token_is_told_to_read_again_by_a_caught_up_member_holding_the_drops_invalidate()
 {
    let leg = "WH-2e";
    let id = "wh3a_wh2e";
    let w = caught_up_world(id, leg, true).await;
    let (_, f) = w.held.clone().expect("premise: the world holds g");
    let o = f.stamp.origin();
    let witnessed = w.a.engine.witnessed_vector().unwrap();
    let at = w.keeper.seen().len();
    fresh_pass(&w.a, node(0xAA)).await;
    let shown = listed(&w.a, id);
    assert_eq!(
        shown["dropNoticeHeld"]["entry"].as_str(),
        Some(dispatch::event_id(&f).as_str()),
        "CLAIM (WH-2e, the hold is listed): the subscription's `dropNoticeHeld` names g's `eventId`: {shown}"
    );
    assert!(
        w.keeper.seen().len() == at,
        "CLAIM ({leg}, setup read): A's first pass, caught up at its cap, sent no request: {:?}",
        drop_world_sent_since(&w.keeper, at)
    );

    let t2 = w.keeper.held().unwrap_or_default();
    w.keeper.forget();
    let dk = tempfile::tempdir().unwrap();
    let k = state_for(&dk);
    k.engine.apply_batch(&own_entries(&w.a.engine)).unwrap();
    later();
    let at = w.keeper.seen().len();
    let retention_of_zero = dispatch::Limits {
        oplog_retention: std::time::Duration::ZERO,
        ..dispatch::Limits::default()
    };
    pass_under(&k, node(0xDD), retention_of_zero).await;
    assert!(
        w.keeper.seen().get(at).is_some_and(|s| s.status == 412
            && s.token.as_deref() == Some("none")
            && from_of(s) == Some(t2.as_str())
            && events_of(s).is_empty()),
        "CLAIM ({leg}, setup read): K's empty delivery from T2 is refused `412` naming `none`: {:?}",
        drop_world_sent_since(&w.keeper, at)
    );
    let progress = k.engine.get_collection("__kimmy", "__webhook_progress").unwrap();
    by_pages(&w.a.engine, &k.engine, progress.id);
    let on_a = w.a.engine.get_collection("__kimmy", "__webhook_progress").unwrap();
    let record = kimmy_core::DocId::String(format!("{id}:{}", k.engine.node_id()));
    let heard = w.a.engine.get(&on_a, &record).unwrap();
    assert!(
        heard.as_ref().is_some_and(|r| {
            r.get_str("holds").is_ok_and(str::is_empty)
                && r.get_str("place").is_ok_and(|place| place == t2)
        }),
        "CLAIM ({leg}, setup read): A holds K's record: the receiver holds none, and the place is T2: {heard:?}"
    );
    assert!(
        w.a.engine.witnessed_vector().unwrap() == witnessed && witnessed.get(o) < f.stamp.hlc,
        "CLAIM ({leg}, setup read): A's witnessed vector is as it was before its first pass, so A is still caught up at \
         its cap, and g is above it: {witnessed:?}, g {:?}",
        f.stamp
    );

    let at = w.keeper.seen().len();
    fresh_pass(&w.a, node(0xAA)).await;
    let sent = drop_world_sent_since(&w.keeper, at);
    assert!(
        sent.len() == 1
            && sent[0].1.len() == 1
            && sent[0].1[0]["operationType"] == "invalidate"
            && sent[0].1[0]["reason"] == "StateApplied"
            && w.keeper.seen().get(at).is_some_and(|s| from_of(s) == Some("")),
        "CLAIM (WH-2e): while g is held, the receiver that holds none is sent its read-again, ONE `invalidate`, \
         StateApplied, alone, from empty, and no CollectionDropped: {sent:?}"
    );
}

// -- WH-3, WH-3n, WH-3d, WH-3e, WH-3k, WH-3s ---------------------------------------------------------------------------

/// WH-3: inserts 1 and 2; a drop (T); a re-creation (premise: its floor is T); insert 3; all undelivered. CLAIMS: 1,
/// 2, then ONE `invalidate` (`CollectionDropped`, `clusterTime` T, the `invalidate` id), then 3. At 0f94b262: the
/// first delivery sends 1, 2 and 3 together; the next pass's token chain (`lowest`, 1's stamp) is at or below the
/// new life's floor T, so it is refused `BelowTheFloor`: `["1", "2", "3", "inv"]`, the `invalidate` an
/// `EventsNotRetained` read-again. RED at its order CLAIM.
#[tokio::test]
async fn a_dropped_lifes_changes_then_the_invalidate_then_the_new_lifes_insert() {
    let leg = "WH-3";
    let dir = tempfile::tempdir().unwrap();
    let state = state_for(&dir);
    document_orders(&state);
    drop_world_insert(&state, 1);
    drop_world_insert(&state, 2);
    later();
    let t = drop_orders(&state);
    later();
    let remade = document_orders(&state);
    assert_eq!(
        remade.incarnation_floor,
        Some(t.hlc),
        "premise: the life made again over the record takes T as its floor"
    );
    drop_world_insert(&state, 3);
    let keeper = keeping_receiver(&state, "wh3a_wh3", &[]).await;
    drop_world_cap_premise(leg, &[1, 2], &[1, 2, 3]);
    for _ in 0..4 {
        fresh_pass(&state, node(0xAA)).await;
    }

    let order = order_of(&keeper);
    let told = invalidates(&keeper);
    assert_eq!(told.len(), 1, "CLAIM ({leg}): 1, 2, then ONE `invalidate`, then 3: {order:?}");
    assert!(
        position_of(&order, "1", leg) < position_of(&order, "inv", leg)
            && position_of(&order, "2", leg) < position_of(&order, "inv", leg)
            && position_of(&order, "inv", leg) < position_of(&order, "3", leg),
        "CLAIM ({leg}): the dropped life's changes, then the `invalidate`, then the new life's insert: {order:?}"
    );
    assert_the_invalidate(
        &told[0],
        "CollectionDropped",
        t.hlc,
        &drop_world_from_point(&keeper),
        orders_id(),
        leg,
    );
}

/// WH-3n: the drop with NO re-creation (no row): inserts 1 and 2, then the drop (T), all undelivered. CLAIMS: 1
/// and 2, then ONE `invalidate` with the drop record's time (`clusterTime` T, the `invalidate` id).
#[tokio::test]
async fn a_drop_with_no_row_is_told_at_the_drop_records_time() {
    let leg = "WH-3n";
    let dir = tempfile::tempdir().unwrap();
    let state = state_for(&dir);
    document_orders(&state);
    drop_world_insert(&state, 1);
    drop_world_insert(&state, 2);
    later();
    let t = drop_orders(&state);
    assert!(
        state.engine.get_collection("shop", "orders").is_err(),
        "CLAIM (setup read): no row of `shop.orders` stands"
    );
    let keeper = keeping_receiver(&state, "wh3a_wh3n", &[]).await;
    drop_world_cap_premise(leg, &[1, 2], &[1, 2]);
    for _ in 0..3 {
        fresh_pass(&state, node(0xAA)).await;
    }

    let order = order_of(&keeper);
    let told = invalidates(&keeper);
    assert_eq!(told.len(), 1, "CLAIM ({leg}): 1 and 2, then ONE `invalidate`: {order:?}");
    assert!(
        position_of(&order, "1", leg) < position_of(&order, "inv", leg)
            && position_of(&order, "2", leg) < position_of(&order, "inv", leg),
        "CLAIM ({leg}): the changes, then the `invalidate`: {order:?}"
    );
    assert_the_invalidate(
        &told[0],
        "CollectionDropped",
        t.hlc,
        &drop_world_from_point(&keeper),
        orders_id(),
        leg,
    );
}

/// WH-64: told where no row stands, then the name made again, and no second `invalidate`. A keeping receiver is sent
/// document 1. `shop.orders` is dropped (T) and not made again: no row stands, so no floor refuses anything, and T is
/// owed by `told`; nothing wanted is left at or below T, so the event goes in the first pass, under a cap whose top is
/// the drop itself. Then the name is made again: its creation takes the drop record's time as its floor (F = T), and A
/// writes 2. PREMISE: F is T. SETUP READS: 1 is delivered; no row stands after the drop; the top of the member's
/// witnessed vector is T when the event is planned. CLAIMS: (1) ONE `invalidate`, `CollectionDropped`, `clusterTime`
/// T, the `invalidate` id (at 0f94b262 nothing tells a drop with no row, as in WH-3n: RED here); (2) after the name is
/// made again, 2 is the next body after the event, and ONE `invalidate` in all. A told token refused by its stamp
/// alone is planned from as any token is: its `endedThrough` is T, so nothing is owed.
#[tokio::test]
async fn a_drop_told_with_no_row_is_not_told_again_when_the_name_is_made_again() {
    let leg = "WH-64";
    let dir = tempfile::tempdir().unwrap();
    let state = state_for(&dir);
    document_orders(&state);
    let keeper = keeping_receiver(&state, "wh3_wh64", &[]).await;
    drop_world_insert(&state, 1);
    fresh_pass(&state, node(0xAA)).await;
    assert_eq!(keeper.applied_ids(), vec!["1".to_string()], "CLAIM (setup read): 1 is delivered");
    later();
    let t = drop_orders(&state);
    assert!(
        state.engine.get_collection("shop", "orders").is_err(),
        "CLAIM (setup read): no row of `shop.orders` stands"
    );
    let witnessed = state.engine.witnessed_vector().unwrap();
    assert_eq!(
        top_hlc(&witnessed),
        t.hlc,
        "CLAIM (setup read): the top of the member's witnessed vector is T when the event is planned: \
         {witnessed:?}"
    );
    until_quiet(&state, &keeper, leg).await;

    let told = invalidates(&keeper);
    assert_eq!(
        told.len(),
        1,
        "CLAIM ({leg}, told with no row): ONE `invalidate`: {:?}",
        keeper.seen().iter().map(|s| (s.status, events_of(s))).collect::<Vec<_>>()
    );
    assert_the_invalidate(
        &told[0],
        "CollectionDropped",
        t.hlc,
        &drop_world_from_point(&keeper),
        orders_id(),
        leg,
    );

    later();
    document_orders(&state);
    let row = state.engine.get_collection("shop", "orders").expect("premise: the new row stands");
    assert_eq!(
        row.incarnation_floor,
        Some(t.hlc),
        "premise: the name is made again, and its floor (F) is T: {row:?}"
    );
    later();
    drop_world_insert(&state, 2);
    until_quiet(&state, &keeper, leg).await;

    let seen = keeper.seen();
    let at = seen
        .iter()
        .position(|s| s.status == 200 && !invalidates_in(&events_of(s)).is_empty())
        .unwrap_or(seen.len());
    let next = seen.get(at + 1);
    assert!(
        next.is_some_and(|s| s.status == 200 && ids_in(s).first().map(String::as_str) == Some("2"))
            && invalidates(&keeper).len() == 1,
        "CLAIM ({leg}, the name made again): 2 is the next body after the event, and ONE `invalidate` in all: {:?}",
        seen.iter().map(|s| (s.status, events_of(s))).collect::<Vec<_>>()
    );
}

/// WH-3d: a database's drop, delivered by a member with no record under the collection's id and no row. M writes 1; A
/// takes it, and its receiver is registered (1 undelivered); M drops the database `shop`; A takes the database's drop
/// entry ALONE (not M's per-collection ones), which buries `orders` at the database's stamp; the record that burial
/// left under `orders`' id is then forgotten, as one that aged out (`forget_collection_drop_for_test`). CLAIMS: 1, then
/// ONE `invalidate` at the database's time (`clusterTime` D2, the `invalidate` id).
#[tokio::test]
async fn a_database_drop_with_no_collection_record_and_no_row_is_told_at_the_databases_time() {
    let leg = "WH-3d";
    let (dm, da) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let (m, a) = (state_for(&dm), state_for(&da));
    document_orders(&m);
    drop_world_insert(&m, 1);
    replicate(&a, &m);
    let keeper = keeping_receiver(&a, "wh3a_wh3d", &[]).await;
    later();
    assert!(
        m.engine.drop_database("shop").unwrap(),
        "CLAIM (setup read): M's drop of the database answers that it dropped it"
    );
    m.engine.finish_purges_now().unwrap();
    let database = kimmy_core::database_drop_id("shop");
    let db_drop = everything(&m.engine)
        .into_iter()
        .find(|e| e.kind == kimmy_core::OpKind::DropCollection && e.collection == database)
        .expect("CLAIM (setup read): M logs the database's drop entry");
    a.engine.apply_batch(std::slice::from_ref(&db_drop)).unwrap();
    a.engine.finish_purges_now().unwrap();
    a.engine.forget_collection_drop_for_test(orders_id()).unwrap();
    let d2 = a
        .engine
        .database_dropped_at("shop")
        .unwrap()
        .expect("CLAIM (setup read): A holds the database's record");
    assert!(
        d2 == db_drop.stamp
            && a.engine.get_collection("shop", "orders").is_err()
            && a.engine.collection_dropped_at(orders_id()).unwrap().is_none(),
        "CLAIM (setup read): A holds the database's record at its entry's stamp, no row of `shop.orders`, and no \
         record under its id"
    );
    drop_world_cap_premise(leg, &[1], &[1]);
    for _ in 0..3 {
        fresh_pass(&a, node(0xAA)).await;
    }

    let order = order_of(&keeper);
    let told = invalidates(&keeper);
    assert_eq!(told.len(), 1, "CLAIM ({leg}): ONE `invalidate` at the database's time: {order:?}");
    assert!(
        position_of(&order, "1", leg) < position_of(&order, "inv", leg),
        "CLAIM ({leg}): 1, then the `invalidate`: {order:?}"
    );
    assert_the_invalidate(
        &told[0],
        "CollectionDropped",
        d2.hlc,
        &drop_world_from_point(&keeper),
        orders_id(),
        leg,
    );
}

/// WH-3e (S-db): a database's drop recorded and the covered collection not yet buried. A delivers 1; S-db holds
/// `drop_database("shop")` after its record (D2) and before its burials. PREMISES: the row stands, created below D2, with
/// no marker. CLAIMS: nothing is sent (witnessed by insert 2, the next body; GREEN at base); after the burial
/// (`finish_the_held_burials`; 2 is above D2, so the life is kept, re-dated, its floor at D2), ONE `invalidate`
/// (`CollectionDropped`, `clusterTime` D2, the `invalidate` id). The burial mints no per-collection entry, and no claim
/// needs one. At 0f94b262: after the burial the kept life's floor is D2, above the token, so the pass is refused
/// `BelowTheFloor` and sends ONE `EventsNotRetained` read-again. RED at "the `invalidate`'s reason is CollectionDropped".
#[tokio::test]
async fn a_database_drop_before_its_burial_sends_nothing_and_after_it_one_invalidate() {
    let leg = "WH-3e";
    let dir = tempfile::tempdir().unwrap();
    let state = state_for(&dir);
    document_orders(&state);
    drop_world_insert(&state, 1);
    let keeper = keeping_receiver(&state, "wh3a_wh3e", &[]).await;
    fresh_pass(&state, node(0xAA)).await;
    assert_eq!(keeper.applied_ids(), vec!["1".to_string()], "CLAIM (setup read): 1 is delivered");
    later();
    kimmy_storage::drop_seams::stop_the_next_database_drop_before_its_burials_for_tests();
    let held = state.engine.drop_database("shop");
    assert!(
        held.is_err(),
        "CLAIM (setup read): S-db held the database's drop after its record: {held:?}"
    );
    let d2 = state
        .engine
        .database_dropped_at("shop")
        .unwrap()
        .expect("CLAIM (setup read): the database's record stands");
    let row = state
        .engine
        .get_collection("shop", "orders")
        .expect("premise: the collection is not yet buried: its row stands");
    assert!(
        row.created < d2.hlc && row.sweep_owed.is_none(),
        "premise: the row is created below the database's record, with no marker: created {:?}, marker {:?}",
        row.created,
        row.sweep_owed
    );

    let at = keeper.seen().len();
    fresh_pass(&state, node(0xAA)).await;
    later();
    drop_world_insert(&state, 2);
    fresh_pass(&state, node(0xAA)).await;
    assert!(
        drop_world_next_body_is(&keeper, at, 2),
        "CLAIM ({leg}, before the burial): nothing is sent: the later insert 2 is the next body: {:?}",
        drop_world_sent_since(&keeper, at)
    );

    finish_the_held_burials(&state);
    let row =
        state.engine.get_collection("shop", "orders").expect("premise: the kept life's row stands");
    assert!(
        row.created > d2.hlc && row.incarnation_floor == Some(d2.hlc),
        "premise: after the burial, the life (holding 2) stands above D2 with its floor at D2: created {:?}, floor {:?}",
        row.created,
        row.incarnation_floor
    );
    drop_world_cap_premise(leg, &[], &[1, 2]);
    for _ in 0..3 {
        fresh_pass(&state, node(0xAA)).await;
    }

    let told = invalidates(&keeper);
    assert_eq!(
        told.len(),
        1,
        "CLAIM ({leg}, after the burial): ONE `invalidate`: {:?}",
        drop_world_sent_since(&keeper, at)
    );
    assert_the_invalidate(
        &told[0],
        "CollectionDropped",
        d2.hlc,
        &drop_world_from_point(&keeper),
        orders_id(),
        leg,
    );
}

/// WH-3k (S-sweep n = 0): a survivor, a row created above the record, stopped after the record's commit and before its
/// sweep's marker. [`drop_world_late`] with 1, delivered; B drops (T); A writes the survivor 2 above T and delivers it;
/// S-sweep is armed at 0 chunks and A takes B's drop entry (the apply answers an error; the entry is not appended to
/// A's log, and the test never applies it again: T's event needs no entry). PREMISES: the row is created above T, with
/// no marker and F below T; S-sweep's own count is 0. CLAIMS: nothing is sent (witnessed by insert 3, the next body;
/// GREEN at base); after the sweep (`reconcile_late_drops`; premise: F at T), ONE `invalidate` (`CollectionDropped`,
/// `clusterTime` T, the `invalidate` id). At 0f94b262: after the sweep the floor is T, above the token, so the pass is
/// refused `BelowTheFloor` and sends ONE `EventsNotRetained` read-again. RED at "the `invalidate`'s reason is
/// CollectionDropped".
#[tokio::test]
async fn a_late_drop_stopped_before_its_sweep_sends_nothing_and_after_the_sweep_one_invalidate() {
    let leg = "WH-3k";
    let w = drop_world_late("wh3a_wh3k", true, 1..2).await;
    let (t, drop_entry) = drop_world_drop_on(&w.b);
    later();
    let two = drop_world_insert(&w.a, 2);
    assert!(two.hlc > t.hlc, "CLAIM (setup read): the survivor 2 is stamped above T");
    fresh_pass(&w.a, node(0xAA)).await;
    assert!(
        w.keeper.applied_ids().contains(&"2".to_string()),
        "CLAIM (setup read): the survivor is delivered: {:?}",
        w.keeper.applied_ids()
    );
    kimmy_storage::drop_seams::stop_the_sweep_after_chunks_for_tests(0);
    let stopped = w.a.engine.apply_batch(std::slice::from_ref(&drop_entry));
    assert!(
        stopped.is_err(),
        "CLAIM (setup read): S-sweep stopped the late drop's sweep: {stopped:?}"
    );
    assert_eq!(
        kimmy_storage::drop_seams::sweep_chunks_committed_for_tests(),
        0,
        "premise: S-sweep's own count: no chunk committed"
    );
    let row = w.a.engine.get_collection("shop", "orders").expect("premise: A's row stands");
    assert!(
        row.created > t.hlc
            && row.sweep_owed.is_none()
            && row.incarnation_floor.is_none_or(|floor| floor < t.hlc),
        "premise: the row is created above T, with no marker, and its floor (F) below T: created {:?}, marker {:?}, \
         floor {:?}",
        row.created,
        row.sweep_owed,
        row.incarnation_floor
    );
    assert_eq!(
        w.a.engine.collection_dropped_at(orders_id()).unwrap(),
        Some(t),
        "CLAIM (setup read): the drop's record stands on A"
    );

    let at = w.keeper.seen().len();
    fresh_pass(&w.a, node(0xAA)).await;
    later();
    drop_world_insert(&w.a, 3);
    fresh_pass(&w.a, node(0xAA)).await;
    assert!(
        drop_world_next_body_is(&w.keeper, at, 3),
        "CLAIM ({leg}, before the sweep): nothing is sent: the later insert 3 is the next body: {:?}",
        drop_world_sent_since(&w.keeper, at)
    );

    w.a.engine.reconcile_late_drops().unwrap();
    let row = w.a.engine.get_collection("shop", "orders").expect("premise: A's row stands");
    assert_eq!(row.incarnation_floor, Some(t.hlc), "premise: the sweep ran to its end: F is at T");
    drop_world_cap_premise(leg, &[], &[1, 2, 3]);
    for _ in 0..3 {
        fresh_pass(&w.a, node(0xAA)).await;
    }

    let told = invalidates(&w.keeper);
    assert_eq!(
        told.len(),
        1,
        "CLAIM ({leg}, after the sweep): ONE `invalidate`: {:?}",
        drop_world_sent_since(&w.keeper, at)
    );
    assert_the_invalidate(
        &told[0],
        "CollectionDropped",
        t.hlc,
        &drop_world_from_point(&w.keeper),
        orders_id(),
        leg,
    );
}

/// WH-3s, its floor from a PAGE (`document` collections, a scoped page that grants nothing). A writes 7 and drops `orders`
/// (A's older record, D1); S, later, makes a life of the name, writes 1, drops it (F, the floor) and makes it again over
/// that record (its floor F). A, not having heard S's drop, makes a life of its own above F (its floor D1, over its own
/// record) and takes S's 1 into it by its entry, so 1, stamped between D1 and F, is in A's log, undelivered. A takes
/// `orders` by a scoped page from S: the page's floor F, named by S's coverage, reaches A's life, which is swept to F and
/// floored at F, and no record is written at F. PREMISES: A's floor is F; `state_held` is empty. CLAIMS (setup read): A's
/// record is still D1, beneath F; no database record. CLAIMS: ONE `invalidate` at the floor's time (`clusterTime` F, the
/// `invalidate` id), with 1 (the entry between the two) and 7 before it, and nothing at or below F after it. At 0f94b262:
/// the page's floor F is above the token, so the pass is refused `BelowTheFloor` and sends ONE `EventsNotRetained`
/// read-again. RED at "the `invalidate`'s reason is CollectionDropped".
#[tokio::test]
async fn an_older_drop_record_beneath_the_floor_is_told_at_the_floors_time() {
    let leg = "WH-3s";
    let (da, ds) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let (a, s) = (state_for(&da), state_for(&ds));
    document_orders(&a);
    drop_world_insert(&a, 7);
    later();
    let older = drop_orders(&a);
    later();
    document_orders(&s);
    let one = drop_world_insert(&s, 1);
    later();
    let floor = drop_orders(&s);
    later();
    let remade = document_orders(&s);
    assert_eq!(
        remade.incarnation_floor,
        Some(floor.hlc),
        "premise: S's life made again over its record has the drop as its floor (F)"
    );
    later();
    let mine = document_orders(&a);
    assert!(
        mine.created > floor.hlc && mine.incarnation_floor == Some(older.hlc),
        "premise: A's own new life is made above F, over A's older record: created {:?}, floor {:?}",
        mine.created,
        mine.incarnation_floor
    );
    a.engine.apply_batch(&the_insert(&s.engine, 1)).unwrap();
    assert!(
        holds(&a.engine, 1) && older.hlc < one.hlc && one.hlc <= floor.hlc,
        "CLAIM (setup read): A took S's 1 into its life, stamped between the older record and F"
    );
    let keeper = keeping_receiver(&a, "wh3a_wh3s", &[]).await;
    by_pages(&a.engine, &s.engine, orders_id());
    let row = a.engine.get_collection("shop", "orders").expect("premise: A's row stands");
    assert_eq!(
        row.incarnation_floor,
        Some(floor.hlc),
        "premise: the page's floor (F) is A's floor, above A's older record"
    );
    assert!(
        a.engine.state_held().unwrap().is_empty(),
        "premise: `state_held` is not above the position: a scoped page grants nothing, and it holds nothing"
    );
    assert_eq!(
        a.engine.collection_dropped_at(orders_id()).unwrap(),
        Some(older),
        "CLAIM (setup read): A's record of a drop is still the older one, beneath F"
    );
    assert!(
        a.engine.database_dropped_at("shop").unwrap().is_none(),
        "CLAIM (setup read): A holds no database record"
    );
    drop_world_cap_premise(leg, &[7, 1], &[7, 1]);
    for _ in 0..4 {
        fresh_pass(&a, node(0xAA)).await;
    }

    let order = order_of(&keeper);
    let told = invalidates(&keeper);
    assert_eq!(told.len(), 1, "CLAIM ({leg}): ONE `invalidate` at the floor's time: {order:?}");
    assert!(
        position_of(&order, "1", leg) < position_of(&order, "inv", leg)
            && position_of(&order, "7", leg) < position_of(&order, "inv", leg),
        "CLAIM ({leg}): the entry between the record and the floor (1), and 7, go before the `invalidate`: {order:?}"
    );
    assert_the_invalidate(
        &told[0],
        "CollectionDropped",
        floor.hlc,
        &drop_world_from_point(&keeper),
        orders_id(),
        leg,
    );
    drop_world_nothing_at_or_below_after(&keeper, floor.hlc, leg);
}

// -- WH-5b (S-sweep n = 1) ---------------------------------------------------------------------------------------------

/// WH-5b: a sweep stopped after a chunk. [`drop_world_late`] with 1,100 documents (more than `SWEEP_CHUNK`, 1,000), all
/// delivered; B drops (T); A writes the survivor 2000 above T and delivers it; S-sweep is armed at 1 chunk and A takes
/// B's drop entry (the apply answers an error; the entry is not appended, and is never applied again: T's event needs
/// none). PREMISES: S-sweep's OWN count says one chunk committed; no marker in the sense that F is below T (the sweep's
/// record of what it owes is written before its first chunk); the row is created above T. CLAIM (documents removed):
/// the chunk removed some of the life before and left the rest. CLAIMS: nothing is sent (witnessed by insert 3000, the
/// next body; RED at base, below); with the sweep run to its end (`reconcile_late_drops`; premise: F at T), ONE
/// `invalidate` (`CollectionDropped`, `clusterTime` T, the `invalidate` id). At 0f94b262: the floor in force is
/// `max(incarnation_floor, sweep_owed)` (meta.rs :219–221), so the owed sweep is a floor while the removal is still
/// pending: the pass is refused `BelowTheFloor` and sends an `EventsNotRetained` read-again in the stopped window. So
/// the "nothing is sent" leg is RED at base, and it is this row's RED claim, "nothing is sent".
#[tokio::test]
async fn a_sweep_stopped_after_a_chunk_sends_nothing_and_run_to_its_end_one_invalidate() {
    let leg = "WH-5b";
    let w = drop_world_late("wh3a_wh5b", true, 100..1_200).await;
    let (t, drop_entry) = drop_world_drop_on(&w.b);
    later();
    let survivor = drop_world_insert(&w.a, 2_000);
    assert!(survivor.hlc > t.hlc, "CLAIM (setup read): the survivor is stamped above T");
    fresh_pass(&w.a, node(0xAA)).await;
    assert!(
        w.keeper.applied_ids().contains(&"2000".to_string()),
        "CLAIM (setup read): the survivor is delivered"
    );
    kimmy_storage::drop_seams::stop_the_sweep_after_chunks_for_tests(1);
    let stopped = w.a.engine.apply_batch(std::slice::from_ref(&drop_entry));
    assert!(
        stopped.is_err(),
        "CLAIM (setup read): S-sweep stopped the late drop's sweep: {stopped:?}"
    );
    assert_eq!(
        kimmy_storage::drop_seams::sweep_chunks_committed_for_tests(),
        1,
        "premise: S-sweep's own count: one chunk committed"
    );
    let row = w.a.engine.get_collection("shop", "orders").expect("premise: A's row stands");
    assert!(
        row.created > t.hlc && row.incarnation_floor.is_none_or(|floor| floor < t.hlc),
        "premise: the row is created above T and its floor (F) is not at T: created {:?}, floor {:?}",
        row.created,
        row.incarnation_floor
    );
    let left = (100..1_200).filter(|id| holds(&w.a.engine, *id)).count();
    assert!(
        left > 0 && left < 1_100,
        "CLAIM ({leg}, documents removed): the chunk removed some of the life before and left the rest: {left} left"
    );

    let at = w.keeper.seen().len();
    fresh_pass(&w.a, node(0xAA)).await;
    later();
    drop_world_insert(&w.a, 3_000);
    fresh_pass(&w.a, node(0xAA)).await;
    assert!(
        drop_world_next_body_is(&w.keeper, at, 3_000),
        "CLAIM ({leg}, stopped after a chunk): nothing is sent: the later insert 3000 is the next body: {:?}",
        drop_world_sent_since(&w.keeper, at)
    );

    w.a.engine.reconcile_late_drops().unwrap();
    let row = w.a.engine.get_collection("shop", "orders").expect("premise: A's row stands");
    assert_eq!(row.incarnation_floor, Some(t.hlc), "premise: the sweep ran to its end: F is at T");
    drop_world_cap_premise(leg, &[], &[2_000, 3_000]);
    for _ in 0..3 {
        fresh_pass(&w.a, node(0xAA)).await;
    }

    let told = invalidates(&w.keeper);
    assert_eq!(
        told.len(),
        1,
        "CLAIM ({leg}, run to its end): ONE `invalidate`: {:?}",
        drop_world_sent_since(&w.keeper, at)
    );
    assert_the_invalidate(
        &told[0],
        "CollectionDropped",
        t.hlc,
        &drop_world_from_point(&w.keeper),
        orders_id(),
        leg,
    );
}

// -- Drops, group B: WH-15, WH-15w, WH-4, WH-4h, WH-5, WH-6, WH-7, WH-8 and WH-9 -----------------------------------------
//
// At 0f94b262 nothing sends a drop's own `invalidate`. A keeping receiver whose token is at or below the row's floor in
// force (a drop's) is refused `BelowTheFloor` and sent ONE `EventsNotRetained` read-again to the cap (dispatch.rs
// :2286–2302), which the fix replaces. Every RED test here dies at the claim its doc names; every assert before it is
// a premise of the test's own steps, or a CLAIM that holds at 0f94b262 (marked "setup read" where it only reads back
// what the test's own step did).

/// Hold (a)'s premise: every wanted entry at or below the cut was written on, or replicated by the test to, the
/// delivering member before the pass, so none stands above the pass's cap. It is asserted from the test's own record of
/// its steps alone (`(the entry, on the deliverer)`), and reads no product state.
fn order_world_hold_a(leg: &str, steps: &[(&str, bool)]) {
    for (entry, on_the_deliverer) in steps {
        assert!(
            *on_the_deliverer,
            "premise: hold (a) ({leg}): {entry} was written on, or replicated to, the delivering member before the pass"
        );
    }
}

/// `ids` as `order_of` and `ids_in` write a document's `_id`.
fn order_world_ids(ids: impl IntoIterator<Item = i64>) -> Vec<String> {
    ids.into_iter().map(|id| id.to_string()).collect()
}

/// `names` as owned text, for a comparison with `order_of`.
fn order_world_order(names: &[&str]) -> Vec<String> {
    names.iter().map(|name| name.to_string()).collect()
}

/// `count` inserts into `shop.filler`, a collection no subscription here wants.
fn order_world_filler(state: &kimmy_api::SharedState, count: i64) {
    let meta = state
        .engine
        .create_collection("shop", "filler")
        .unwrap_or_else(|_| state.engine.get_collection("shop", "filler").unwrap());
    for n in 0..count {
        state.engine.insert(&meta, doc! { "_id": n }).unwrap();
    }
}

/// The `DropCollection` entry of `shop.orders` in `of`'s log (the drop's own entry, for another member to apply).
fn order_world_drop_entry(of: &Engine) -> kimmy_core::OplogEntry {
    everything(of)
        .into_iter()
        .find(|e| e.kind == kimmy_core::OpKind::DropCollection && e.collection == orders_id())
        .expect("CLAIM (setup read): the drop's entry is logged")
}

/// A restart (WH-4): `state` and its engine are dropped, the store is closed, and a new `SharedState` is opened over
/// the same directory. Everything the dispatcher kept in memory is gone, and every pass after it carries a fresh
/// `Backoff` (`fresh_pass`).
fn order_world_restart(
    state: kimmy_api::SharedState,
    dir: &tempfile::TempDir,
) -> kimmy_api::SharedState {
    let engine = Arc::clone(&state.engine);
    drop(state);
    let engine = Arc::try_unwrap(engine)
        .unwrap_or_else(|_| panic!("premise: nothing else holds the engine at the restart"));
    engine.close().map_err(|e| format!("{e:?}")).unwrap();
    state_for(dir)
}

/// `passes` passes on `state` as `me` under `limits`, each one preceded by a read of the stored union of
/// `subscription`'s progress records: the tokenless `<point>`'s source, as the pass plans from it. Answers, for each
/// pass, how many requests the receiver had seen before it, and the union read.
async fn order_world_passes(
    state: &kimmy_api::SharedState,
    me: NodeId,
    limits: dispatch::Limits,
    subscription: &str,
    keeper: &Keeper,
    passes: usize,
) -> Vec<(usize, kimmy_core::VersionVector)> {
    let mut log = Vec::with_capacity(passes);
    for _ in 0..passes {
        log.push((keeper.seen().len(), stored_union(&state.engine, subscription)));
        pass_under(state, me, limits).await;
    }
    log
}

/// The stored union read before the pass that sent request `request` (an index into `keeper.seen()`).
fn order_world_union_at(
    log: &[(usize, kimmy_core::VersionVector)],
    request: usize,
) -> kimmy_core::VersionVector {
    log.iter()
        .rev()
        .find(|(before, _)| *before <= request)
        .map(|(_, union)| union.clone())
        .unwrap_or_default()
}

/// The first request at or after index `from` that carried an `invalidate`, with its index.
fn order_world_told(keeper: &Keeper, from: usize) -> Option<(usize, Seen)> {
    keeper
        .seen()
        .into_iter()
        .enumerate()
        .skip(from)
        .find(|(_, seen)| !invalidates_in(&events_of(seen)).is_empty())
}

/// The `<point>` for request `at` (`seen`): of its `from` as sent, for a keeping receiver; else of the stored union read
/// before the pass that sent it.
fn order_world_point(
    seen: &Seen,
    keeping: bool,
    log: &[(usize, kimmy_core::VersionVector)],
    at: usize,
) -> String {
    if keeping {
        point_of_from(from_of(seen).unwrap_or_default())
    } else {
        point_of_union(&order_world_union_at(log, at))
    }
}

/// The witness rule on request `at` (`seen`): it carries ONE `invalidate`, `CollectionDropped`, `clusterTime` B and
/// the `invalidate` id, of `collection`, B and the request's own point. Every assert is a CLAIM.
fn order_world_assert_told(
    seen: &Seen,
    at: usize,
    keeping: bool,
    log: &[(usize, kimmy_core::VersionVector)],
    b: Hlc,
    collection: kimmy_core::ids::CollectionId,
    leg: &str,
) {
    let told = invalidates_in(&events_of(seen));
    assert_eq!(told.len(), 1, "CLAIM ({leg}): the request carries ONE `invalidate`: {}", seen.body);
    assert_the_invalidate(
        &told[0],
        "CollectionDropped",
        b,
        &order_world_point(seen, keeping, log, at),
        collection,
        leg,
    );
}

/// Whether some request `keeper` saw carried an `invalidate` whose `eventId` is the `invalidate` id for `collection`,
/// B `b`, and the request's own point.
fn order_world_sent_with_the_id(
    keeper: &Keeper,
    keeping: bool,
    log: &[(usize, kimmy_core::VersionVector)],
    b: Hlc,
    collection: kimmy_core::ids::CollectionId,
) -> bool {
    keeper.seen().iter().enumerate().any(|(at, seen)| {
        let id = the_id(collection, b, &order_world_point(seen, keeping, log, at));
        invalidates_in(&events_of(seen)).iter().any(|e| e["eventId"].as_str() == Some(id.as_str()))
    })
}

/// Every request `keeper` saw, as (status, the `_id`s of its events, its `invalidate` events), for a message.
fn order_world_requests(keeper: &Keeper) -> Vec<(u16, Vec<String>, Vec<Value>)> {
    keeper.seen().iter().map(|s| (s.status, ids_in(s), invalidates_in(&events_of(s)))).collect()
}

/// A receiver, served, and a subscription on `shop.<collection>` under `id` (the document operations), keeping a token
/// or not (a receiver with none answers every signed request).
async fn order_world_receiver_on(
    state: &kimmy_api::SharedState,
    id: &str,
    collection: &str,
    keeping: bool,
) -> Arc<Keeper> {
    let keeper = Arc::new(Keeper::default());
    *keeper.accepts_all.lock() = !keeping;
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
                "collection": collection,
                "url": format!("http://{addr}/hook"),
                "operations": Vec::<String>::new(),
                "secret": HOOK_SECRET,
                "receiverToken": keeping,
                "createdBy": "root",
                "createdMs": 1i64,
            },
        )
        .unwrap();
    keeper
}

/// A registration's body decoded as the API decodes it (tests/webhooks.rs's `registration`).
fn order_world_registration(
    body: serde_json::Value,
) -> Result<kimmy_api::webhooks::RegisterRequest, String> {
    serde_json::from_value(body).map_err(|e| e.to_string())
}

/// Register on `shop.orders` through the real path (`webhooks::register`, as the route does once the body is decoded),
/// so the progress seed is written in the subscription's own batch (the baseline); answers the registration's reply
/// (tests/webhooks.rs's `register_through_the_api`).
async fn order_world_register_through_the_api(
    state: &kimmy_api::SharedState,
    request: &kimmy_api::webhooks::RegisterRequest,
) -> serde_json::Value {
    let auth = kimmy_api::state::Auth(kimmy_auth::Principal::new(
        "root",
        vec![kimmy_auth::Grant::superuser()],
    ));
    kimmy_api::webhooks::register(
        state,
        &auth,
        "shop",
        "orders",
        request,
        &EgressPolicy::new(WEBHOOKS, vec!["127.0.0.1".into()]),
    )
    .await
    .expect("CLAIM (setup read): the registration is made")
}

/// A receiver, served, and a subscription on `shop.orders` registered through the API (with its seed), keeping a token
/// or not. The registration makes its own secret; the receiver here checks signatures with `HOOK_SECRET`, so the test
/// sets the stored secret to it (a write to the registry's document alone: the seed is not touched). Answers the
/// receiver and the subscription's id.
async fn order_world_registered_through_the_api(
    state: &kimmy_api::SharedState,
    keeping: bool,
) -> (Arc<Keeper>, String) {
    let keeper = Arc::new(Keeper::default());
    *keeper.accepts_all.lock() = !keeping;
    let addr = serve(Arc::clone(&keeper)).await;
    let id = order_world_registered_at(state, addr, keeping).await;
    (keeper, id)
}

/// [`order_world_registered_through_the_api`], at a receiver that is served at `addr` already. Answers the
/// subscription's id.
async fn order_world_registered_at(
    state: &kimmy_api::SharedState,
    addr: std::net::SocketAddr,
    keeping: bool,
) -> String {
    let request = order_world_registration(
        serde_json::json!({ "url": format!("http://{addr}/hook"), "receiverToken": keeping }),
    )
    .unwrap_or_else(|e| panic!("CLAIM (setup read): the registration's body decodes: {e}"));
    let reply = order_world_register_through_the_api(state, &request).await;
    let id = reply["id"]
        .as_str()
        .unwrap_or_else(|| panic!("CLAIM (setup read): the registration answers its id: {reply}"))
        .to_string();
    let meta = state.engine.get_collection("__kimmy", "__webhooks").unwrap();
    let key = kimmy_core::DocId::String(id.clone());
    let mut subscription = state
        .engine
        .get(&meta, &key)
        .unwrap()
        .unwrap_or_else(|| panic!("CLAIM (setup read): the registration is stored: {id}"));
    subscription.insert("secret", HOOK_SECRET);
    state.engine.replace(&meta, &key, subscription, false).unwrap();
    id
}

// -- WH-15 (the cut) --------------------------------------------------------------------------------------------------

/// WH-15's world, which its two legs share.
struct OrderWorldCut {
    _dir: tempfile::TempDir,
    keeper: Arc<Keeper>,
    t: kimmy_core::Stamp,
}

/// WH-15's world: a keeping receiver on a `document` `shop.orders`; `below` wanted inserts (documents 1 to `below`),
/// all undelivered; the drop (T); the name made again, and two inserts above T (101, 102). Then passes under `limits`,
/// until 102 is applied or 80 passes are made. Hold (a): every entry at or below T is this one member's own.
async fn order_world_cut(
    id: &str,
    below: i64,
    limits: dispatch::Limits,
    leg: &str,
) -> OrderWorldCut {
    let dir = tempfile::tempdir().unwrap();
    let state = state_for(&dir);
    document_orders(&state);
    let keeper = keeping_receiver(&state, id, &[]).await;
    for n in 1..=below {
        insert(&state, n);
    }
    later();
    let t = drop_orders(&state);
    later();
    document_orders(&state);
    insert(&state, 101);
    insert(&state, 102);
    order_world_hold_a(
        leg,
        &[(
            "every entry at or below T (documents 1 to the last), written on this one member",
            true,
        )],
    );
    for _ in 0..80 {
        pass_under(&state, node(0xAA), limits).await;
        if keeper.applied_ids().contains(&"102".to_string()) {
            break;
        }
    }
    OrderWorldCut { _dir: dir, keeper, t }
}

/// WH-15's claims, on [`order_world_cut`]: documents 1 to `below` (those at or below T), then the `invalidate`
/// (`CollectionDropped`, `clusterTime` T, the `invalidate` id of the `from` it was sent with), then 101 and 102 (what
/// is above T).
fn order_world_assert_cut(world: &OrderWorldCut, below: i64, leg: &str) {
    let order = order_of(&world.keeper);
    let at_or_below = order_world_ids(1..=below);
    let n = at_or_below.len();
    assert!(
        order.len() > n && order[..n] == at_or_below[..] && order[n] == "inv",
        "CLAIM ({leg}): those at or below T, then the `invalidate`: {order:?}"
    );
    let (at, seen) = order_world_told(&world.keeper, 0)
        .unwrap_or_else(|| panic!("CLAIM ({leg}): the `invalidate` was sent: {order:?}"));
    order_world_assert_told(&seen, at, true, &[], world.t.hlc, orders_id(), leg);
    assert_eq!(
        order[n + 1..].to_vec(),
        order_world_ids([101, 102]),
        "CLAIM ({leg}): then what is above T, and nothing at or below T after the `invalidate`: {order:?}"
    );
}

/// WH-15, the batch cap's leg: [`order_world_cut`] with 70 entries at or below T, more than a batch (`BATCH`, 64,
/// dispatch.rs :87). CLAIMS: the first delivery is cut by the batch cap below T (documents 1 to 64; it holds at 0f94b262);
/// then [`order_world_assert_cut`]. RED at 0f94b262 at "those at or below T, then the `invalidate`". At 0f94b262: after
/// the first delivery the token is below the new life's floor, so the pass is refused `BelowTheFloor` and sends an
/// `EventsNotRetained` read-again to the cap, which leaves the rest at or below T out.
#[tokio::test]
async fn the_batch_cap_cutting_below_t_sends_the_rest_at_or_below_t_then_the_invalidate() {
    let leg = "WH-15, the batch cap";
    let world = order_world_cut("wh3_15_batch", 70, dispatch::Limits::default(), leg).await;
    let seen = world.keeper.seen();
    assert!(
        seen.first().is_some_and(|s| s.status == 200 && ids_in(s) == order_world_ids(1..=64)),
        "CLAIM ({leg}): the batch cap cuts the first delivery below T: documents 1 to 64, accepted: {:?}",
        order_world_requests(&world.keeper)
    );
    order_world_assert_cut(&world, 70, leg);
}

/// WH-15, the payload cap's leg: [`order_world_cut`] with 40 entries at or below T (fewer than a batch), under a
/// `max_payload_bytes` of 2,048, which 40 events do not fit in. CLAIMS: the first delivery is cut by the payload cap below
/// T (a first run of documents, fewer than 40; it holds at 0f94b262); then [`order_world_assert_cut`]. RED at 0f94b262 at
/// "those at or below T, then the `invalidate`". At 0f94b262: after the first delivery the token is below the new life's
/// floor, so the pass is refused `BelowTheFloor` and sends an `EventsNotRetained` read-again to the cap, which leaves the
/// rest at or below T out.
#[tokio::test]
async fn the_payload_cap_cutting_below_t_sends_the_rest_at_or_below_t_then_the_invalidate() {
    let leg = "WH-15, the payload cap";
    let limits = dispatch::Limits { max_payload_bytes: 2_048, ..dispatch::Limits::default() };
    let world = order_world_cut("wh3_15_payload", 40, limits, leg).await;
    let seen = world.keeper.seen();
    assert!(
        seen.first().is_some_and(|s| {
            let ids = ids_in(s);
            s.status == 200
                && (1..40).contains(&ids.len())
                && ids == order_world_ids(1..=i64::try_from(ids.len()).unwrap())
        }),
        "CLAIM ({leg}): the payload cap cuts the first delivery below T: documents 1 to fewer than 40, accepted: {:?}",
        order_world_requests(&world.keeper)
    );
    order_world_assert_cut(&world, 40, leg);
}

// -- WH-15w ------------------------------------------------------------------------------------------------------------

/// WH-15w: a keeping receiver holds the token of document 1; then 300 entries of another collection (more than a
/// window, `BATCH * 4` = 256, dispatch.rs :2441); then document 2, wanted, at or below T; the drop (T); the name made
/// again and document 3 above T. Passes under a heartbeat of 0. CLAIMS: 2, then the `invalidate` (no `invalidate`
/// before 2), with its reason, `clusterTime` and id; then 3. RED at 0f94b262 at "that entry, then the `invalidate`". At
/// 0f94b262: the token of 1 is below the new life's floor, so the pass is refused `BelowTheFloor` and sends an
/// `EventsNotRetained` read-again to the cap, which leaves 2 out (`["1", "inv"]`).
#[tokio::test]
async fn past_a_window_of_another_collection_the_entry_at_or_below_t_goes_before_the_invalidate() {
    let leg = "WH-15w";
    let dir = tempfile::tempdir().unwrap();
    let state = state_for(&dir);
    document_orders(&state);
    let keeper = keeping_receiver(&state, "wh3_15w", &[]).await;
    insert(&state, 1);
    pass_under(&state, node(0xAA), every_pass_records()).await;
    assert!(
        keeper.held().is_some() && keeper.applied_ids() == vec!["1".to_string()],
        "CLAIM ({leg}, setup read): 1 is delivered, and the receiver holds its token: {:?}",
        order_world_requests(&keeper)
    );
    order_world_filler(&state, 300);
    later();
    insert(&state, 2);
    later();
    let t = drop_orders(&state);
    later();
    document_orders(&state);
    insert(&state, 3);
    order_world_hold_a(leg, &[("document 2, written on this one member", true)]);

    for _ in 0..12 {
        pass_under(&state, node(0xAA), every_pass_records()).await;
        if keeper.applied_ids().contains(&"3".to_string()) {
            break;
        }
    }

    let order = order_of(&keeper);
    assert!(
        order.get(..3) == Some(&order_world_order(&["1", "2", "inv"])[..]),
        "CLAIM ({leg}): that entry, then the `invalidate` (none before 2): {order:?}"
    );
    let (at, seen) = order_world_told(&keeper, 0)
        .unwrap_or_else(|| panic!("CLAIM ({leg}): the `invalidate` was sent: {order:?}"));
    order_world_assert_told(&seen, at, true, &[], t.hlc, orders_id(), leg);
    assert_eq!(
        order,
        order_world_order(&["1", "2", "inv", "3"]),
        "CLAIM ({leg}): then 3, above T, and the `invalidate` once"
    );
}

/// WH-15w, the leg at T's own `Hlc`. Two members, `lo` and `hi` (`lo` the lower origin, so the window, which orders a tie
/// by origin, puts `lo`'s entry first). `lo` makes document 1, and `hi` takes it and delivers it to a keeping receiver.
/// `lo` writes 300 entries of another collection. Both members' bound clocks are set 10 minutes ahead
/// (`set_clock_offset_for_tests`, engine.rs :3206), so a stamp that far ahead is refused neither as `lo`'s schema change
/// (U1 (b)) nor at `hi`'s apply; `lo`'s logical clock is moved to that wall (`advance_clock_past`), and `lo` drops
/// `shop.orders` (T, at that wall, counter c >= 1). `hi`'s logical clock is moved to (that wall, c - 1), and `hi` writes
/// document 2: its next stamp is T's own `Hlc` from `hi`'s origin, a tie the drop owns ("at or below T"). Then `hi` takes
/// `lo`'s log (the filler and the drop) and passes under a heartbeat of 0. The stamps tie by the test's own steps, and
/// two CLAIMs read them back. CLAIMS: 2, then the `invalidate`. RED at 0f94b262 at "that entry, then the `invalidate`".
#[tokio::test]
async fn the_entry_at_ts_own_hlc_past_a_window_of_another_collection_goes_before_the_invalidate() {
    let leg = "WH-15w, at T's Hlc";
    let (d1, d2) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let (s1, s2) = (state_for(&d1), state_for(&d2));
    let (lo, hi) = if s1.engine.origin() < s2.engine.origin() { (&s1, &s2) } else { (&s2, &s1) };
    document_orders(lo);
    insert(lo, 1);
    replicate(hi, lo);
    let keeper = keeping_receiver(hi, "wh3_15w_tie", &[]).await;
    pass_under(hi, node(0xBB), every_pass_records()).await;
    assert!(
        keeper.held().is_some() && keeper.applied_ids() == vec!["1".to_string()],
        "CLAIM ({leg}, setup read): 1 is delivered by hi, and the receiver holds its token: {:?}",
        order_world_requests(&keeper)
    );
    order_world_filler(lo, 300);

    let ahead_ms: i64 = 600_000;
    lo.engine.set_clock_offset_for_tests(ahead_ms);
    hi.engine.set_clock_offset_for_tests(ahead_ms);
    let wall = kimmy_storage::physical_now_ms().saturating_add_signed(ahead_ms);
    lo.engine.advance_clock_past(&kimmy_core::Stamp::new(
        Hlc::new(wall, 0),
        lo.engine.node_id(),
        lo.engine.epoch(),
    ));
    let t = drop_orders(lo);
    assert!(
        t.hlc.wall_ms == wall && t.hlc.counter >= 1,
        "CLAIM ({leg}, setup read): the drop is stamped at the wall lo's clock was moved to, above its counter 0: {t:?}"
    );
    let meta = hi.engine.get_collection("shop", "orders").unwrap();
    hi.engine.advance_clock_past(&kimmy_core::Stamp::new(
        Hlc::new(t.hlc.wall_ms, t.hlc.counter - 1),
        hi.engine.node_id(),
        hi.engine.epoch(),
    ));
    hi.engine.insert(&meta, doc! { "_id": 2_i64, "v": 2_i64 }).unwrap();
    let two = stamp_of(&hi.engine, kimmy_core::OpKind::Insert, 2);
    assert!(
        two.hlc == t.hlc && two.origin() > t.origin(),
        "CLAIM ({leg}, setup read): document 2 is stamped at T's own Hlc, from the later origin: {two:?} against {t:?}"
    );
    replicate(hi, lo);
    hi.engine.finish_purges_now().unwrap();
    order_world_hold_a(
        leg,
        &[("document 1, replicated to hi", true), ("document 2, written on hi", true)],
    );

    for _ in 0..12 {
        pass_under(hi, node(0xBB), every_pass_records()).await;
    }

    let order = order_of(&keeper);
    assert!(
        order.get(..3) == Some(&order_world_order(&["1", "2", "inv"])[..]),
        "CLAIM ({leg}): that entry, then the `invalidate` (none before 2): {order:?}"
    );
    let (at, seen) = order_world_told(&keeper, 0)
        .unwrap_or_else(|| panic!("CLAIM ({leg}): the `invalidate` was sent: {order:?}"));
    order_world_assert_told(&seen, at, true, &[], t.hlc, orders_id(), leg);
    assert_eq!(
        order,
        order_world_order(&["1", "2", "inv"]),
        "CLAIM ({leg}): the `invalidate` once, and nothing at or below T after it"
    );
}

/// The window `hi`'s next pass reads for the keeping receiver that holds `token`, read as the pass reads it: from the
/// lowest component of the token's vector at an origin where `hi`'s witnessed vector stands above it (`behind`), at
/// most `limit` entries, by the storage's own read for delivery. A setup read: it reads the store, not the dispatcher.
fn order_world_window(
    hi: &kimmy_api::SharedState,
    token: &str,
    limit: usize,
) -> kimmy_storage::OplogWindow {
    let place = delivered_of(token);
    let cap = hi.engine.witnessed_vector().unwrap();
    let from =
        place.meet(&cap).behind(&cap).expect("CLAIM (setup read): the pass is behind its cap");
    hi.engine.entries_for_delivery(from, limit, WalkScope::Background).unwrap()
}

/// WH-15wb, the window ENDS at T's `Hlc` (it catches "past T" taken as the first stamp at T). WH-15w's leg at T's own `Hlc`
/// ([`the_entry_at_ts_own_hlc_past_a_window_of_another_collection_goes_before_the_invalidate`]), with its filler SIZED so that the telling pass's window (`BATCH *
/// 4` = 256 entries) is cut by its limit ON THE DROP's own entry, (T, `lo`), and document 2, (T, `hi`), is the first entry past it. `lo` writes a first run of
/// filler and `hi` takes it; the test counts the entries `hi`'s next window would hold from the receiver's token as the store stands (a setup read), and `lo`
/// writes as many more as leave the 256th place to the drop's entry. Then, as the tie leg: both bound clocks 10 minutes ahead, `lo` drops `shop.orders` at T
/// (counter c >= 1), `hi` writes 2 at T's own `Hlc`, and takes `lo`'s log. CLAIM (setup read): the window the pass reads is NOT exhausted, its `scanned_to` is T's
/// `Hlc`, its last entry is `lo`'s `DropCollection` of `shop.orders`, and the next entry is document 2. Passes under a heartbeat of 0. CLAIMS: 2, then the
/// `invalidate`; then the `invalidate` once, and nothing at or below T after it. RED at 0f94b262 at "that entry, then the `invalidate`".
#[tokio::test]
async fn the_entry_at_ts_own_hlc_just_past_a_window_cut_at_the_drop_goes_before_the_invalidate() {
    let leg = "WH-15wb";
    let window_limit = 256;
    let (d1, d2) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let (s1, s2) = (state_for(&d1), state_for(&d2));
    let (lo, hi) = if s1.engine.origin() < s2.engine.origin() { (&s1, &s2) } else { (&s2, &s1) };
    document_orders(lo);
    insert(lo, 1);
    replicate(hi, lo);
    let keeper = keeping_receiver(hi, "wh3_15wb", &[]).await;
    pass_under(hi, node(0xBB), every_pass_records()).await;
    assert!(
        keeper.held().is_some() && keeper.applied_ids() == vec!["1".to_string()],
        "CLAIM ({leg}, setup read): 1 is delivered by hi, and the receiver holds its token: {:?}",
        order_world_requests(&keeper)
    );
    let token = keeper.held().unwrap_or_default();

    let filler = lo
        .engine
        .get_collection("shop", "filler")
        .or_else(|_| lo.engine.create_collection("shop", "filler"))
        .unwrap();
    for n in 0..100_i64 {
        lo.engine.insert(&filler, doc! { "_id": n }).unwrap();
    }
    replicate(hi, lo);
    let ahead = order_world_window(hi, &token, 100_000);
    assert!(
        ahead.exhausted && ahead.entries.len() < window_limit - 1,
        "CLAIM ({leg}, setup read): the next window, unbounded, holds fewer than {} entries: {}",
        window_limit - 1,
        ahead.entries.len()
    );
    let more = window_limit - 1 - ahead.entries.len();
    for n in 0..more as i64 {
        lo.engine.insert(&filler, doc! { "_id": 1_000 + n }).unwrap();
    }

    let ahead_ms: i64 = 600_000;
    lo.engine.set_clock_offset_for_tests(ahead_ms);
    hi.engine.set_clock_offset_for_tests(ahead_ms);
    let wall = kimmy_storage::physical_now_ms().saturating_add_signed(ahead_ms);
    lo.engine.advance_clock_past(&kimmy_core::Stamp::new(
        Hlc::new(wall, 0),
        lo.engine.node_id(),
        lo.engine.epoch(),
    ));
    let t = drop_orders(lo);
    assert!(
        t.hlc.wall_ms == wall && t.hlc.counter >= 1,
        "CLAIM ({leg}, setup read): the drop is stamped at the wall lo's clock was moved to, above its counter 0: {t:?}"
    );
    let meta = hi.engine.get_collection("shop", "orders").unwrap();
    hi.engine.advance_clock_past(&kimmy_core::Stamp::new(
        Hlc::new(t.hlc.wall_ms, t.hlc.counter - 1),
        hi.engine.node_id(),
        hi.engine.epoch(),
    ));
    hi.engine.insert(&meta, doc! { "_id": 2_i64, "v": 2_i64 }).unwrap();
    let two = stamp_of(&hi.engine, kimmy_core::OpKind::Insert, 2);
    assert!(
        two.hlc == t.hlc && two.origin() > t.origin(),
        "CLAIM ({leg}, setup read): document 2 is stamped at T's own Hlc, from the later origin: {two:?} against {t:?}"
    );
    replicate(hi, lo);
    hi.engine.finish_purges_now().unwrap();
    order_world_hold_a(
        leg,
        &[("document 1, replicated to hi", true), ("document 2, written on hi", true)],
    );

    let drop_entry = order_world_drop_entry(&lo.engine);
    let window = order_world_window(hi, &token, window_limit);
    let next = order_world_window(hi, &token, window_limit + 1);
    assert!(
        !window.exhausted
            && window.scanned_to == t.hlc
            && window.entries.len() == window_limit
            && window.entries.last().map(|e| e.stamp) == Some(drop_entry.stamp)
            && drop_entry.stamp.hlc == t.hlc
            && next.entries.get(window_limit).map(|e| e.stamp) == Some(two),
        "CLAIM ({leg}, setup read): the pass's window is cut by its limit on the drop's entry at T, not exhausted, and \
         document 2 is the next entry: exhausted {}, scanned_to {:?}, {} entries, last {:?}, drop {:?}, next {:?}, 2 \
         {two:?}",
        window.exhausted,
        window.scanned_to,
        window.entries.len(),
        window.entries.last().map(|e| e.stamp),
        drop_entry.stamp,
        next.entries.get(window_limit).map(|e| e.stamp)
    );

    for _ in 0..12 {
        pass_under(hi, node(0xBB), every_pass_records()).await;
    }

    let order = order_of(&keeper);
    assert!(
        order.get(..3) == Some(&order_world_order(&["1", "2", "inv"])[..]),
        "CLAIM ({leg}): that entry, then the `invalidate` (none before 2): {order:?}"
    );
    let (at, seen) = order_world_told(&keeper, 0)
        .unwrap_or_else(|| panic!("CLAIM ({leg}): the `invalidate` was sent: {order:?}"));
    order_world_assert_told(&seen, at, true, &[], t.hlc, orders_id(), leg);
    assert_eq!(
        order,
        order_world_order(&["1", "2", "inv"]),
        "CLAIM ({leg}): the `invalidate` once, and nothing at or below T after it"
    );
}

// -- WH-4 --------------------------------------------------------------------------------------------------------------

/// WH-4: a keeping receiver holds T1 (document 1); the drop (T); the name made again and document 2 above T. The
/// endpoint fails once (no answer, `Silent`). Then a restart (a new `SharedState` over the same store, a fresh
/// `Backoff`); the retry is accepted, and 2 follows. Then a second restart; passes; document 3. CLAIMS: (1) the failed
/// request carries the `invalidate` first, with its reason, `clusterTime` T and the `invalidate` id (of T1, the `from`
/// sent); (2) after the restart the retry carries the SAME `eventId` and `clusterTime`, first, and is accepted; (3)
/// the receiver applies 1, the `invalidate`, 2, 3: nothing else of the subscription went before it; (4) after the
/// second restart nothing is sent again: 3 is the next body, and the `invalidate` was sent twice in all. RED at
/// 0f94b262 at (1), "the `invalidate`, with the `invalidate` id, is sent". At 0f94b262: T1 is below the new life's
/// floor, so the pass is refused `BelowTheFloor`, and the unanswered send is an `EventsNotRetained` read-again, with
/// no `eventId`.
#[tokio::test]
async fn an_unanswered_invalidate_is_sent_again_with_its_id_and_not_again_after_a_restart() {
    let leg = "WH-4";
    let dir = tempfile::tempdir().unwrap();
    let state = state_for(&dir);
    document_orders(&state);
    let keeper = keeping_receiver(&state, "wh3_4", &[]).await;
    insert(&state, 1);
    fresh_pass(&state, node(0xAA)).await;
    let t1 = keeper.held().unwrap_or_else(|| {
        panic!(
            "CLAIM ({leg}, setup read): 1 is delivered, and the receiver holds T1: {:?}",
            keeper.seen()
        )
    });
    later();
    let t = drop_orders(&state);
    later();
    document_orders(&state);
    insert(&state, 2);
    order_world_hold_a(leg, &[("document 1, written on this one member and delivered", true)]);
    keeper.script.lock().push_back(Answer::Silent);
    let at = keeper.seen().len();

    fresh_pass(&state, node(0xAA)).await; // the endpoint fails: no answer
    let state = order_world_restart(state, &dir);
    for _ in 0..3 {
        fresh_pass(&state, node(0xAA)).await; // the retry, accepted; then what is above T
    }
    let state = order_world_restart(state, &dir);
    let after_the_restart = keeper.seen().len();
    for _ in 0..2 {
        fresh_pass(&state, node(0xAA)).await;
    }
    later();
    insert(&state, 3);
    fresh_pass(&state, node(0xAA)).await;

    let seen = keeper.seen();
    let failed = seen.get(at).filter(|s| {
        s.status == 0
            && from_of(s) == Some(t1.as_str())
            && events_of(s).first().is_some_and(|e| {
                e["eventId"].as_str()
                    == Some(the_id(orders_id(), t.hlc, &point_of_from(&t1)).as_str())
            })
    });
    let failed = failed.unwrap_or_else(|| {
        panic!(
            "CLAIM ({leg}, the failed send): the `invalidate`, with the `invalidate` id, is sent first, from T1, \
             and goes unanswered: {:?}",
            order_world_requests(&keeper)
        )
    });
    order_world_assert_told(failed, at, true, &[], t.hlc, orders_id(), leg);
    let failed_events = events_of(failed);
    let first = &failed_events[0];
    let retry = seen.get(at + 1);
    assert!(
        retry.is_some_and(|s| {
            s.status == 200
                && events_of(s).first().is_some_and(|e| {
                    e["operationType"] == "invalidate"
                        && e["eventId"] == first["eventId"]
                        && e["clusterTime"] == first["clusterTime"]
                })
        }),
        "CLAIM ({leg}, the retry after a restart): the same `eventId` and `clusterTime` are sent again, first, and \
         accepted: {:?}",
        order_world_requests(&keeper)
    );
    assert_eq!(
        order_of(&keeper),
        order_world_order(&["1", "inv", "2", "3"]),
        "CLAIM ({leg}): nothing else of the subscription went before the `invalidate`, and each is applied once"
    );
    assert!(
        seen.get(after_the_restart).is_some_and(|s| {
            ids_in(s) == vec!["3".to_string()] && invalidates_in(&events_of(s)).is_empty()
        }) && invalidates_sent(&keeper).len() == 2,
        "CLAIM ({leg}, after the restart): nothing is sent again: 3 is the next body, and the `invalidate` was sent \
         twice in all (the failed send and its retry): {:?}",
        order_world_requests(&keeper)
    );
}

// -- WH-4h ---------------------------------------------------------------------------------------------------------------

/// WH-4h (a receiver with no token): document 1 is delivered; the drop (T). Told; then an idle pass under a heartbeat
/// of 0 (its record written again), and a pass; then the name made again and document 2. CLAIMS: (1) told: ONE
/// `invalidate`, with its reason, `clusterTime` T and the `invalidate` id (of the stored union read before the pass
/// that sent it); (2) not sent again: 2 is the next body, and ONE `invalidate` was sent in all. RED at 0f94b262 at
/// (1).
#[tokio::test]
async fn a_receiver_with_no_token_told_is_not_told_again_after_a_heartbeat() {
    let leg = "WH-4h";
    let id = "wh3_4h";
    let dir = tempfile::tempdir().unwrap();
    let state = state_for(&dir);
    document_orders(&state);
    let keeper = tokenless_receiver(&state, id, &[]).await;
    insert(&state, 1);
    fresh_pass(&state, node(0xAA)).await;
    assert_eq!(
        keeper.applied_ids(),
        vec!["1".to_string()],
        "CLAIM ({leg}, setup read): 1 is delivered"
    );
    later();
    let t = drop_orders(&state);
    order_world_hold_a(leg, &[("document 1, written on this one member and delivered", true)]);

    let log =
        order_world_passes(&state, node(0xAA), dispatch::Limits::default(), id, &keeper, 2).await;

    assert_eq!(
        invalidates(&keeper).len(),
        1,
        "CLAIM ({leg}, told): ONE `invalidate`: {:?}",
        order_world_requests(&keeper)
    );
    let (at, seen) = order_world_told(&keeper, 0)
        .unwrap_or_else(|| panic!("CLAIM ({leg}): the `invalidate` was sent"));
    order_world_assert_told(&seen, at, false, &log, t.hlc, orders_id(), leg);
    pass_under(&state, node(0xAA), every_pass_records()).await; // the idle heartbeat write
    fresh_pass(&state, node(0xAA)).await;
    later();
    document_orders(&state);
    insert(&state, 2);
    fresh_pass(&state, node(0xAA)).await;
    assert!(
        keeper.seen().get(at + 1).is_some_and(|s| {
            ids_in(s) == vec!["2".to_string()] && invalidates_in(&events_of(s)).is_empty()
        }) && invalidates_sent(&keeper).len() == 1,
        "CLAIM ({leg}): after the heartbeat's write and a pass, it is not sent again: 2 is the next body: {:?}",
        order_world_requests(&keeper)
    );
}

// -- WH-5 ----------------------------------------------------------------------------------------------------------------

/// WH-5: members A (which delivers) and M. A makes document 1, M takes it, A delivers it; a second subscription, on
/// `shop.items` (never dropped), is delivered its document 1 too. M drops `shop.orders` (T); A applies the drop's entry.
/// Told. Then A's start's reconcile (`reconcile_late_drops`) and a second apply of the same entry, and passes; then the
/// name made again and document 2, and document 2 of `items`. CLAIMS: (1) told: ONE `invalidate`, accepted, with its
/// reason, `clusterTime` T and the `invalidate` id (the first-told CLAIM); (2) the reconcile and the second apply send
/// nothing: 2 is the next body after the `invalidate`, and ONE was sent in all; (3) the collection never dropped is sent
/// no `invalidate`: its bodies are 1, then 2. RED at 0f94b262 at (1).
#[tokio::test]
async fn a_drop_already_told_is_not_told_again_by_the_reconcile_or_a_second_apply() {
    let leg = "WH-5";
    let (da, dm) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let (a, m) = (state_for(&da), state_for(&dm));
    document_orders(&a);
    insert(&a, 1);
    insert_in(&a, "items", 1);
    let keeper = keeping_receiver(&a, "wh3_5", &[]).await;
    let items = order_world_receiver_on(&a, "wh3_5_items", "items", true).await;
    replicate(&m, &a);
    fresh_pass(&a, node(0xAA)).await;
    assert!(
        keeper.applied_ids() == vec!["1".to_string()]
            && items.applied_ids() == vec!["1".to_string()],
        "CLAIM ({leg}, setup read): each subscription's document 1 is delivered"
    );
    later();
    let t = drop_orders(&m);
    let drop_entry = order_world_drop_entry(&m.engine);
    a.engine.apply_batch(std::slice::from_ref(&drop_entry)).unwrap();
    a.engine.finish_purges_now().unwrap();
    order_world_hold_a(leg, &[("document 1, written on A and delivered", true)]);

    for _ in 0..3 {
        fresh_pass(&a, node(0xAA)).await;
    }

    assert_eq!(
        invalidates(&keeper).len(),
        1,
        "CLAIM ({leg}, told): ONE `invalidate`, accepted: {:?}",
        order_world_requests(&keeper)
    );
    let (at, seen) = order_world_told(&keeper, 0)
        .unwrap_or_else(|| panic!("CLAIM ({leg}): the `invalidate` was sent"));
    order_world_assert_told(&seen, at, true, &[], t.hlc, orders_id(), leg);

    a.engine.reconcile_late_drops().unwrap();
    a.engine.apply_batch(std::slice::from_ref(&drop_entry)).unwrap();
    a.engine.finish_purges_now().unwrap();
    for _ in 0..3 {
        fresh_pass(&a, node(0xAA)).await;
    }
    later();
    document_orders(&a);
    insert(&a, 2);
    insert_in(&a, "items", 2);
    fresh_pass(&a, node(0xAA)).await;
    fresh_pass(&a, node(0xAA)).await;

    assert!(
        keeper.seen().get(at + 1).is_some_and(|s| {
            ids_in(s) == vec!["2".to_string()] && invalidates_in(&events_of(s)).is_empty()
        }) && invalidates_sent(&keeper).len() == 1,
        "CLAIM ({leg}, the reconcile and a second apply of the same drop): nothing is sent again: 2 is the next body \
         after the `invalidate`: {:?}",
        order_world_requests(&keeper)
    );
    assert!(
        invalidates_sent(&items).is_empty()
            && items.applied_ids() == vec!["1".to_string(), "2".to_string()],
        "CLAIM ({leg}, a collection never dropped): it is sent no `invalidate`: its bodies are 1, then 2: {:?}",
        order_world_requests(&items)
    );
}

// -- WH-6 (a receiver with no token) -------------------------------------------------------------------------------------

/// WH-6 (i)'s world, which its two tests share: A makes and delivers document 1 to a receiver with no token, and its
/// record reaches B. B drops `shop.orders` (T); A never hears it, so A has not told.
struct OrderWorldWh6i {
    _dirs: (tempfile::TempDir, tempfile::TempDir),
    a: kimmy_api::SharedState,
    b: kimmy_api::SharedState,
    keeper: Arc<Keeper>,
    t: kimmy_core::Stamp,
}

/// Builds [`OrderWorldWh6i`] for `id`.
async fn order_world_wh6i(id: &str, leg: &str) -> OrderWorldWh6i {
    let (da, db) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let (a, b) = (state_for(&da), state_for(&db));
    document_orders(&a);
    insert(&a, 1);
    let keeper = tokenless_receiver(&a, id, &[]).await;
    replicate(&b, &a);
    fresh_pass(&a, node(0xAA)).await;
    assert_eq!(
        keeper.applied_ids(),
        vec!["1".to_string()],
        "CLAIM ({leg}, setup read): A delivers 1"
    );
    replicate(&b, &a); // A's record reaches B
    later();
    let t = drop_orders(&b); // B removes; A never hears it, and has not told
    order_world_hold_a(leg, &[("document 1, written on A and replicated to B", true)]);
    OrderWorldWh6i { _dirs: (da, db), a, b, keeper, t }
}

/// WH-6 (i) (a receiver with no token): [`order_world_wh6i`]; delivery moves to B, which passes. CLAIM: B's ONE
/// `invalidate`, with its reason, `clusterTime` T and the `invalidate` id (of the stored union on B, read before the
/// pass that sent it). RED at 0f94b262 at it. A's side, after B told, is its own test (WH-6ia).
#[tokio::test]
async fn a_member_that_removed_earlier_tells_a_receiver_with_no_token_that_another_had_not_told() {
    let leg = "WH-6 (i)";
    let id = "wh3_6i";
    let world = order_world_wh6i(id, leg).await;
    let (b, keeper) = (&world.b, &world.keeper);

    let log = order_world_passes(b, node(0xBB), dispatch::Limits::default(), id, keeper, 2).await;

    assert_eq!(
        invalidates(keeper).len(),
        1,
        "CLAIM ({leg}): B's ONE `invalidate`: {:?}",
        order_world_requests(keeper)
    );
    let (at, seen) = order_world_told(keeper, 0)
        .unwrap_or_else(|| panic!("CLAIM ({leg}): the `invalidate` was sent"));
    order_world_assert_told(&seen, at, false, &log, world.t.hlc, orders_id(), leg);
}

/// WH-6ia (a receiver with no token; split from WH-6 (i) so that it is seen red at base on its own):
/// [`order_world_wh6i`]; delivery moves to B, which passes twice. Then A takes B's log (the drop and B's records),
/// finishes its purges and passes twice; the name made again on A, and document 2; a pass. ONE CLAIM: ONE `invalidate` in
/// all, and A, having heard the drop and B's record, sends no second: the body after the one that carried it is 2 alone.
/// RED at 0f94b262 at it (nothing tells there, so the count is 0).
#[tokio::test]
async fn a_member_that_heard_another_tell_sends_no_second_invalidate_to_a_receiver_with_no_token() {
    let leg = "WH-6 (i), A after B told";
    let id = "wh3_6ia";
    let world = order_world_wh6i(id, leg).await;
    let (a, b, keeper) = (&world.a, &world.b, &world.keeper);
    for _ in 0..2 {
        fresh_pass(b, node(0xBB)).await;
    }

    replicate(a, b); // A hears the drop, and B's record
    a.engine.finish_purges_now().unwrap();
    for _ in 0..2 {
        fresh_pass(a, node(0xAA)).await;
    }
    later();
    document_orders(a);
    insert(a, 2);
    fresh_pass(a, node(0xAA)).await;

    let seen = keeper.seen();
    let carried = seen.iter().position(|s| !invalidates_in(&events_of(s)).is_empty());
    assert!(
        invalidates_sent(keeper).len() == 1
            && carried.is_some_and(|at| {
                seen.get(at + 1).is_some_and(|s| {
                    ids_in(s) == vec!["2".to_string()] && invalidates_in(&events_of(s)).is_empty()
                })
            }),
        "CLAIM ({leg}): ONE `invalidate` in all, and A sends no second: 2 is the next body after it: {:?}",
        order_world_requests(keeper)
    );
}

/// WH-6 (ii) (a receiver with no token): A makes and delivers document 1; C takes A's log then. C writes document 5 (its
/// own, which A never holds), and then A drops `shop.orders` (T), so 5 is at or below T. A tells. C is given A's progress
/// records alone (never the drop). C takes no page (no `field` state), and its `state_held` is not above the position
/// (setup). Delivery moves to C; then C applies the drop's entry, and passes; the name made again on C, and document 6.
/// CLAIMS: (1) A's first `invalidate`, with its reason, `clusterTime` T and the `invalidate` id; (2) the union C holds
/// does not cover 5 (read off the records); (3) C sends no such entry (5 is never sent) and no second `invalidate`, before
/// or after it removes: 6 is the next body. RED at 0f94b262 at (1).
#[tokio::test]
async fn a_member_that_has_not_removed_sends_no_entry_at_or_below_what_another_told() {
    let leg = "WH-6 (ii)";
    let id = "wh3_6ii";
    let (da, dc) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let (a, c) = (state_for(&da), state_for(&dc));
    document_orders(&a);
    insert(&a, 1);
    let keeper = tokenless_receiver(&a, id, &[]).await;
    replicate(&c, &a);
    fresh_pass(&a, node(0xAA)).await;
    assert_eq!(
        keeper.applied_ids(),
        vec!["1".to_string()],
        "CLAIM ({leg}, setup read): A delivers 1"
    );
    later();
    insert(&c, 5);
    let five = stamp_of(&c.engine, kimmy_core::OpKind::Insert, 5);
    later();
    let t = drop_orders(&a);
    assert!(
        five.hlc <= t.hlc,
        "CLAIM ({leg}, setup read): C's document 5 is at or below T: {five:?} {t:?}"
    );
    order_world_hold_a(leg, &[("document 1, written on A and delivered", true)]);

    let log = order_world_passes(&a, node(0xAA), dispatch::Limits::default(), id, &keeper, 2).await;

    assert_eq!(
        invalidates(&keeper).len(),
        1,
        "CLAIM ({leg}): A's first `invalidate`: {:?}",
        order_world_requests(&keeper)
    );
    let (at, seen) = order_world_told(&keeper, 0)
        .unwrap_or_else(|| panic!("CLAIM ({leg}): the `invalidate` was sent"));
    order_world_assert_told(&seen, at, false, &log, t.hlc, orders_id(), leg);

    let progress = a.engine.get_collection("__kimmy", dispatch::PROGRESS_COLLECTION).unwrap().id;
    let records: Vec<kimmy_core::OplogEntry> =
        everything(&a.engine).into_iter().filter(|e| e.collection == progress).collect();
    c.engine.apply_batch(&records).unwrap(); // A's records, and nothing else of A's since
    let union = stored_union(&c.engine, id);
    assert!(
        union.get(five.origin()) < five.hlc,
        "CLAIM ({leg}): the union C holds does not cover document 5: {union:?} against {five:?}"
    );
    let held = c.engine.state_held().unwrap();
    assert!(
        union.covers(&held),
        "premise: C's `state_held` is not above the position (C took no page): {held:?} against {union:?}"
    );
    for _ in 0..2 {
        fresh_pass(&c, node(0xCC)).await;
    }
    c.engine.apply_batch(std::slice::from_ref(&order_world_drop_entry(&a.engine))).unwrap();
    c.engine.finish_purges_now().unwrap();
    for _ in 0..2 {
        fresh_pass(&c, node(0xCC)).await;
    }
    later();
    document_orders(&c);
    insert(&c, 6);
    fresh_pass(&c, node(0xCC)).await;

    assert!(
        keeper.seen().iter().all(|s| !ids_in(s).contains(&"5".to_string())),
        "CLAIM ({leg}): C sends no entry at or below what was told: 5 is never sent: {:?}",
        order_world_requests(&keeper)
    );
    assert!(
        keeper.seen().get(at + 1).is_some_and(|s| {
            ids_in(s) == vec!["6".to_string()] && invalidates_in(&events_of(s)).is_empty()
        }) && invalidates_sent(&keeper).len() == 1,
        "CLAIM ({leg}): C sends no second `invalidate`, before or after it removes: 6 is the next body: {:?}",
        order_world_requests(&keeper)
    );
}

// -- WH-7: every `operations` form, each kind of receiver ---------------------------------------------------------------

/// WH-7's world and claim: `shop.orders` (`field` where `operations` names `conflictResolved`, else `document`); a receiver
/// of the kind `keeping`, registered for `operations`; document 1, and a pass; the drop (T); passes. CLAIM: it is sent ONE
/// `invalidate` (and applies it), whatever `operations` lists, with its reason, `clusterTime` T and the `invalidate` id.
async fn order_world_every_form(id: &str, operations: &[&str], keeping: bool, leg: &str) {
    let dir = tempfile::tempdir().unwrap();
    let state = state_for(&dir);
    if operations.contains(&"conflictResolved") {
        field_orders(&state);
    } else {
        document_orders(&state);
    }
    let keeper = if keeping {
        keeping_receiver(&state, id, operations).await
    } else {
        tokenless_receiver(&state, id, operations).await
    };
    insert(&state, 1);
    fresh_pass(&state, node(0xAA)).await;
    later();
    let t = drop_orders(&state);
    order_world_hold_a(leg, &[("document 1, written on this one member", true)]);

    let log =
        order_world_passes(&state, node(0xAA), dispatch::Limits::default(), id, &keeper, 3).await;

    assert!(
        invalidates_sent(&keeper).len() == 1 && invalidates(&keeper).len() == 1,
        "CLAIM ({leg}): is sent ONE `invalidate`, and applies it: {:?}",
        order_world_requests(&keeper)
    );
    let (at, seen) = order_world_told(&keeper, 0)
        .unwrap_or_else(|| panic!("CLAIM ({leg}): the `invalidate` was sent"));
    order_world_assert_told(&seen, at, keeping, &log, t.hlc, orders_id(), leg);
}

/// WH-7, `operations` absent, a keeping receiver: [`order_world_every_form`]. RED at 0f94b262 at its CLAIM.
#[tokio::test]
async fn a_keeping_receiver_with_no_operations_list_is_sent_the_invalidate() {
    order_world_every_form("wh3_7_absent_k", &[], true, "WH-7, operations absent, keeping").await;
}

/// WH-7, `operations` absent, a receiver with no token: [`order_world_every_form`]. RED at 0f94b262 at its CLAIM.
#[tokio::test]
async fn a_receiver_with_no_token_and_no_operations_list_is_sent_the_invalidate() {
    order_world_every_form("wh3_7_absent_t", &[], false, "WH-7, operations absent, no token").await;
}

/// WH-7, `["insert"]`, a keeping receiver: [`order_world_every_form`]. RED at 0f94b262 at its CLAIM.
#[tokio::test]
async fn a_keeping_receiver_listing_insert_is_sent_the_invalidate() {
    order_world_every_form("wh3_7_insert_k", &["insert"], true, "WH-7, [insert], keeping").await;
}

/// WH-7, `["insert"]`, a receiver with no token: [`order_world_every_form`]. RED at 0f94b262 at its CLAIM.
#[tokio::test]
async fn a_receiver_with_no_token_listing_insert_is_sent_the_invalidate() {
    order_world_every_form("wh3_7_insert_t", &["insert"], false, "WH-7, [insert], no token").await;
}

/// WH-7, `["conflictResolved"]` on a `field` collection, a keeping receiver: [`order_world_every_form`]. RED at
/// 0f94b262 at its CLAIM.
#[tokio::test]
async fn a_keeping_receiver_listing_conflict_resolved_is_sent_the_invalidate() {
    order_world_every_form(
        "wh3_7_conflict_k",
        &["conflictResolved"],
        true,
        "WH-7, [conflictResolved], keeping",
    )
    .await;
}

/// WH-7, `["conflictResolved"]` on a `field` collection, a receiver with no token: [`order_world_every_form`]. RED at
/// 0f94b262 at its CLAIM.
#[tokio::test]
async fn a_receiver_with_no_token_listing_conflict_resolved_is_sent_the_invalidate() {
    order_world_every_form(
        "wh3_7_conflict_t",
        &["conflictResolved"],
        false,
        "WH-7, [conflictResolved], no token",
    )
    .await;
}

// -- WH-8 (the baseline) -------------------------------------------------------------------------------------------------

/// WH-8 (a), a GREEN leg: document 1; the drop (T); the name made again; then a keeping subscription is registered
/// through the API (its seed in the same batch). Passes; then document 2. CLAIMS: nothing is sent for the drop: no
/// request carries an `invalidate`; the witness: the first body is 2, accepted. GREEN at 0f94b262.
#[tokio::test]
async fn a_subscription_registered_after_a_drop_and_a_remake_is_told_nothing() {
    let leg = "WH-8 (a)";
    let dir = tempfile::tempdir().unwrap();
    let state = state_for(&dir);
    document_orders(&state);
    insert(&state, 1);
    later();
    drop_orders(&state);
    later();
    document_orders(&state);
    let (keeper, _id) = order_world_registered_through_the_api(&state, true).await;
    for _ in 0..2 {
        fresh_pass(&state, node(0xAA)).await;
    }
    later();
    insert(&state, 2);
    fresh_pass(&state, node(0xAA)).await;

    assert!(
        invalidates_sent(&keeper).is_empty(),
        "CLAIM ({leg}): nothing is sent for the drop: no request carries an `invalidate`: {:?}",
        order_world_requests(&keeper)
    );
    assert!(
        keeper
            .seen()
            .first()
            .is_some_and(|s| s.status == 200 && ids_in(s) == vec!["2".to_string()]),
        "CLAIM ({leg}): the first body is 2, and it is accepted: {:?}",
        order_world_requests(&keeper)
    );
}

/// WH-8 (b): A makes document 1, and B takes it; B drops `shop.orders` (T), which A never hears; a keeping
/// subscription is registered through the API on A (A's seed holds no time told); B takes A's log (the subscription
/// and its seed). B delivers. CLAIM: told: B sends ONE `invalidate`, accepted, with its reason, `clusterTime` T and
/// the `invalidate` id. RED at 0f94b262 at it.
#[tokio::test]
async fn a_subscription_registered_where_the_drop_was_not_heard_is_told_by_a_member_that_heard_it()
{
    let leg = "WH-8 (b)";
    let (da, db) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let (a, b) = (state_for(&da), state_for(&db));
    document_orders(&a);
    insert(&a, 1);
    replicate(&b, &a);
    later();
    let t = drop_orders(&b);
    later();
    let (keeper, _id) = order_world_registered_through_the_api(&a, true).await;
    replicate(&b, &a); // the subscription and its seed reach B
    order_world_hold_a(leg, &[("document 1, written on A and replicated to B", true)]);

    for _ in 0..3 {
        fresh_pass(&b, node(0xBB)).await;
    }

    assert_eq!(
        invalidates(&keeper).len(),
        1,
        "CLAIM ({leg}): told: the member that heard the drop sends ONE `invalidate`, accepted: {:?}",
        order_world_requests(&keeper)
    );
    let (at, seen) = order_world_told(&keeper, 0)
        .unwrap_or_else(|| panic!("CLAIM ({leg}): the `invalidate` was sent"));
    order_world_assert_told(&seen, at, true, &[], t.hlc, orders_id(), leg);
}

/// WH-8 (c) (S-sweep): M makes life 1 of `shop.orders` and document 1, and drops it (T). A makes its own life of the name
/// above the drop, takes M's log from before the drop (document 1, a survivor), and then the drop's entry, with S-sweep
/// armed at 0 chunks: the sweep stops before its first chunk, so the removal is pending (premises: S-sweep's own count is
/// 0; A's row was made above T, its floor below T). A keeping subscription is registered through the API on A, while
/// pending, and A passes. Then the sweep runs to its end (`reconcile_late_drops`), and A passes. CLAIM: told once
/// complete: ONE `invalidate`, accepted, with its reason, `clusterTime` T and the `invalidate` id. RED at 0f94b262 at it.
#[tokio::test]
async fn a_subscription_registered_while_the_removal_is_pending_is_told_once_it_is_complete() {
    let leg = "WH-8 (c)";
    let (dm, da) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let (m, a) = (state_for(&dm), state_for(&da));
    document_orders(&m);
    insert(&m, 1);
    let before_the_drop = everything(&m.engine);
    later();
    let t = drop_orders(&m);
    let drop_entry = order_world_drop_entry(&m.engine);
    later();
    document_orders(&a); // A's own life of the name, made above the drop
    a.engine.apply_batch(&before_the_drop).unwrap();
    assert!(
        holds(&a.engine, 1),
        "CLAIM ({leg}, setup read): A took in document 1, a survivor of the life before"
    );
    kimmy_storage::drop_seams::stop_the_sweep_after_chunks_for_tests(0);
    let _stopped = a.engine.apply_batch(std::slice::from_ref(&drop_entry));
    assert_eq!(
        kimmy_storage::drop_seams::sweep_chunks_committed_for_tests(),
        0,
        "premise: S-sweep's own count: no chunk of the sweep committed"
    );
    let row = a.engine.get_collection("shop", "orders").unwrap();
    assert!(
        row.created > t.hlc && row.incarnation_floor.is_none_or(|floor| floor < t.hlc),
        "premise: A's row was made above the drop and its floor is below it: the removal is pending: {row:?}"
    );
    assert!(
        holds(&a.engine, 1),
        "CLAIM ({leg}, setup read): the stopped sweep removed nothing: document 1 stands"
    );
    let (keeper, _id) = order_world_registered_through_the_api(&a, true).await;
    fresh_pass(&a, node(0xAA)).await; // while pending
    a.engine.reconcile_late_drops().unwrap();
    assert!(
        !holds(&a.engine, 1),
        "CLAIM ({leg}, setup read): the sweep ran to its end: document 1 is removed"
    );
    order_world_hold_a(leg, &[("document 1, a survivor A held and swept", true)]);
    let at = keeper.seen().len();

    for _ in 0..3 {
        fresh_pass(&a, node(0xAA)).await;
    }

    assert_eq!(
        invalidates(&keeper).len(),
        1,
        "CLAIM ({leg}): told once the removal is complete: ONE `invalidate`, accepted: {:?}",
        order_world_requests(&keeper)
    );
    let (at, seen) = order_world_told(&keeper, at)
        .unwrap_or_else(|| panic!("CLAIM ({leg}): the `invalidate` was sent once complete"));
    order_world_assert_told(&seen, at, true, &[], t.hlc, orders_id(), leg);
}

/// WH-8 (d) (behavioural): a keeping subscription registered through the API on an empty `shop.orders`; the drop (T). Its
/// first delivery is the drop's `invalidate`, and its `to` is the receiver's first. Then the name made again, and
/// documents 3 and 4, each delivered. The keeper is then restored to that first `to` (after the drop's event was
/// accepted). CLAIMS: (1) the drop's `invalidate` is sent and accepted, with its reason, `clusterTime` T and the
/// `invalidate` id; (2) then 3 and 4 are delivered; (3) restored to the first `to`, then a wanted write, 5, it is sent no
/// second `invalidate`, and delivery resumes from it: 3, 4 and 5 are applied, after the `invalidate` it holds. The write
/// is the world's: a subscription with nothing to send sends no request, so a restore is learnt only from the refusal of
/// one. RED at 0f94b262 at (1).
#[tokio::test]
async fn a_keeper_restored_to_the_token_of_the_drops_invalidate_is_not_told_again() {
    let leg = "WH-8 (d)";
    let dir = tempfile::tempdir().unwrap();
    let state = state_for(&dir);
    document_orders(&state);
    let (keeper, _id) = order_world_registered_through_the_api(&state, true).await;
    later();
    let t = drop_orders(&state);
    order_world_hold_a(leg, &[("no entry of the collection was written before the drop", true)]);

    for _ in 0..3 {
        fresh_pass(&state, node(0xAA)).await;
    }

    assert_eq!(
        invalidates(&keeper).len(),
        1,
        "CLAIM ({leg}): the drop's `invalidate` is sent and accepted: {:?}",
        order_world_requests(&keeper)
    );
    let (at, seen) = order_world_told(&keeper, 0)
        .unwrap_or_else(|| panic!("CLAIM ({leg}): the `invalidate` was sent"));
    order_world_assert_told(&seen, at, true, &[], t.hlc, orders_id(), leg);
    let first_to = to_of(&seen).map(str::to_string).unwrap_or_else(|| {
        panic!("CLAIM ({leg}): the `invalidate`'s delivery carries a `to`: {}", seen.body)
    });
    let applied_at_first_to = keeper.applied.lock().len();
    later();
    document_orders(&state);
    insert(&state, 3);
    fresh_pass(&state, node(0xAA)).await;
    insert(&state, 4);
    fresh_pass(&state, node(0xAA)).await;
    assert_eq!(
        order_of(&keeper),
        order_world_order(&["inv", "3", "4"]),
        "CLAIM ({leg}): then 3 and 4 are delivered"
    );

    keeper.restore(Some(first_to), applied_at_first_to);
    let restored_at = keeper.seen().len();
    later();
    insert(&state, 5); // a wanted write after the restore: the first pass after it has it to send
    for _ in 0..4 {
        fresh_pass(&state, node(0xAA)).await;
    }

    assert!(
        keeper.seen()[restored_at..].iter().all(|s| invalidates_in(&events_of(s)).is_empty())
            && order_of(&keeper) == order_world_order(&["inv", "3", "4", "5"]),
        "CLAIM ({leg}): restored to the first `to`, it is sent no second `invalidate`, and delivery resumes from it \
         (3, 4, then 5): {:?}",
        order_world_requests(&keeper)
    );
}

// -- WH-9 (the id) -------------------------------------------------------------------------------------------------------

/// WH-9, the retry: a keeping receiver holds T1 (document 1); the drop (T); the endpoint fails once (`Silent`), and the
/// next pass retries. CLAIMS: (1) the `invalidate`'s `eventId` is in the `invalidate` form (of `shop.orders`' id, T, and
/// T1, the `from` sent); (2) the retry repeats its `eventId` and `clusterTime`, and is accepted. RED at 0f94b262 at (1).
#[tokio::test]
async fn a_retried_invalidate_repeats_its_event_id() {
    let leg = "WH-9, a retry";
    let dir = tempfile::tempdir().unwrap();
    let state = state_for(&dir);
    document_orders(&state);
    let keeper = keeping_receiver(&state, "wh3_9_retry", &[]).await;
    insert(&state, 1);
    fresh_pass(&state, node(0xAA)).await;
    assert!(
        keeper.held().is_some(),
        "CLAIM ({leg}, setup read): 1 is delivered, and the receiver holds T1"
    );
    later();
    let t = drop_orders(&state);
    order_world_hold_a(leg, &[("document 1, written on this one member and delivered", true)]);
    keeper.script.lock().push_back(Answer::Silent);
    let at = keeper.seen().len();

    fresh_pass(&state, node(0xAA)).await; // no answer
    fresh_pass(&state, node(0xAA)).await; // the retry

    assert!(
        order_world_sent_with_the_id(&keeper, true, &[], t.hlc, orders_id()),
        "CLAIM ({leg}): the `invalidate`'s `eventId` is in the form of the `invalidate` id: {:?}",
        order_world_requests(&keeper)
    );
    let seen = keeper.seen();
    let failed = seen.get(at).unwrap_or_else(|| panic!("CLAIM ({leg}): the first send was made"));
    order_world_assert_told(failed, at, true, &[], t.hlc, orders_id(), leg);
    let first = invalidates_in(&events_of(failed))[0].clone();
    let retry = seen.get(at + 1);
    assert!(
        failed.status == 0
            && retry.is_some_and(|s| {
                s.status == 200
                    && invalidates_in(&events_of(s)).iter().any(|e| {
                        e["eventId"] == first["eventId"] && e["clusterTime"] == first["clusterTime"]
                    })
            }),
        "CLAIM ({leg}): the retry repeats the `eventId` and `clusterTime`, and is accepted: {:?}",
        order_world_requests(&keeper)
    );
}

/// T of `shop.<collection>` after its database's drop, as the test reads the drop's own records: the later of the
/// collection's drop record (its burial's) and the database's. Both reads are of the product's records: CLAIMs.
fn order_world_t_of_a_database_drop(
    state: &kimmy_api::SharedState,
    collection: &str,
) -> kimmy_core::Stamp {
    let id = kimmy_core::CollectionId::derive("shop", collection);
    let collection_drop = state.engine.collection_dropped_at(id).unwrap();
    let database_drop = state.engine.database_dropped_at("shop").unwrap();
    collection_drop.into_iter().chain(database_drop).max_by_key(|stamp| stamp.hlc).unwrap_or_else(
        || panic!("CLAIM (setup read): the database's drop is recorded for {collection}"),
    )
}

/// WH-9, two collections under one database: keeping subscriptions on `shop.orders` and `shop.items`, each delivered
/// its document 1; the database `shop` is dropped. CLAIMS: (1) `shop.orders`' `invalidate` carries the `invalidate` id
/// (its own collection's id, its T, its `from`); (2) as does `shop.items'`; (3) the two ids differ. RED at 0f94b262 at
/// (1).
#[tokio::test]
async fn two_collections_dropped_with_their_database_are_told_with_two_ids() {
    let leg = "WH-9, two collections";
    let dir = tempfile::tempdir().unwrap();
    let state = state_for(&dir);
    document_orders(&state);
    insert_in(&state, "items", 1);
    insert(&state, 1);
    let orders_keeper = keeping_receiver(&state, "wh3_9_orders", &[]).await;
    let items_keeper = order_world_receiver_on(&state, "wh3_9_items", "items", true).await;
    fresh_pass(&state, node(0xAA)).await;
    assert!(
        orders_keeper.applied_ids() == vec!["1".to_string()]
            && items_keeper.applied_ids() == vec!["1".to_string()],
        "CLAIM ({leg}, setup read): each subscription's document 1 is delivered"
    );
    later();
    assert!(
        state.engine.drop_database("shop").unwrap(),
        "CLAIM ({leg}, setup read): the drop of the database `shop` answers that it dropped it"
    );
    state.engine.finish_purges_now().unwrap();
    let t_orders = order_world_t_of_a_database_drop(&state, "orders");
    let t_items = order_world_t_of_a_database_drop(&state, "items");
    let items_id = kimmy_core::CollectionId::derive("shop", "items");
    order_world_hold_a(leg, &[("each document 1, written on this one member and delivered", true)]);

    for _ in 0..3 {
        fresh_pass(&state, node(0xAA)).await;
    }

    assert!(
        order_world_sent_with_the_id(&orders_keeper, true, &[], t_orders.hlc, orders_id()),
        "CLAIM ({leg}): `shop.orders`' `invalidate` carries the `invalidate` id, of its own collection, its T and its `from`: {:?}",
        order_world_requests(&orders_keeper)
    );
    let (orders_at, orders_seen) = order_world_told(&orders_keeper, 0)
        .unwrap_or_else(|| panic!("CLAIM ({leg}): `shop.orders`' `invalidate` was sent"));
    order_world_assert_told(&orders_seen, orders_at, true, &[], t_orders.hlc, orders_id(), leg);
    assert!(
        order_world_sent_with_the_id(&items_keeper, true, &[], t_items.hlc, items_id),
        "CLAIM ({leg}): `shop.items`' `invalidate` carries the `invalidate` id, of its own collection, its T and its `from`: {:?}",
        order_world_requests(&items_keeper)
    );
    let (items_at, items_seen) = order_world_told(&items_keeper, 0)
        .unwrap_or_else(|| panic!("CLAIM ({leg}): `shop.items`' `invalidate` was sent"));
    order_world_assert_told(&items_seen, items_at, true, &[], t_items.hlc, items_id, leg);
    let ids = (
        invalidates_in(&events_of(&orders_seen))[0]["eventId"].clone(),
        invalidates_in(&events_of(&items_seen))[0]["eventId"].clone(),
    );
    assert_ne!(ids.0, ids.1, "CLAIM ({leg}): the two ids differ: {ids:?}");
}

/// WH-9, a receiver with no token: A makes and delivers document 1, and B takes A's log (A's record of 1 with it). B
/// writes document 2 (its own, which A never holds). A writes elsewhere and passes under a heartbeat of 0 (its record
/// moves past what B holds of it); A drops `shop.orders` (T), so 2 is at or below T. A sends the `invalidate` and stops:
/// none of its records reach B after that. B applies the drop's entry alone, and delivers. CLAIMS: (1) A's `invalidate`'s
/// `eventId` is in the `invalidate` form (of the stored union on A before the pass that sent it); (2) B delivers 2 (a
/// change A never held), then its `invalidate`, with the `invalidate` id of the stored union on B; (3) the two ids differ.
/// RED at 0f94b262 at (1).
#[tokio::test]
async fn a_second_member_that_delivers_a_change_the_first_never_held_tells_with_another_id() {
    let leg = "WH-9, a receiver with no token";
    let id = "wh3_9_tokenless";
    let (da, db) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let (a, b) = (state_for(&da), state_for(&db));
    document_orders(&a);
    insert(&a, 1);
    let keeper = tokenless_receiver(&a, id, &[]).await;
    replicate(&b, &a);
    fresh_pass(&a, node(0xAA)).await;
    assert_eq!(
        keeper.applied_ids(),
        vec!["1".to_string()],
        "CLAIM ({leg}, setup read): A delivers 1"
    );
    replicate(&b, &a); // A's record of 1 reaches B; nothing A records later does
    later();
    insert(&b, 2);
    let two = stamp_of(&b.engine, kimmy_core::OpKind::Insert, 2);
    insert_elsewhere(&a, 1);
    pass_under(&a, node(0xAA), every_pass_records()).await;
    later();
    let t = drop_orders(&a);
    assert!(
        two.hlc <= t.hlc,
        "CLAIM ({leg}, setup read): B's document 2 is of the ended life, at or below T: {two:?} {t:?}"
    );
    let drop_entry = order_world_drop_entry(&a.engine);
    order_world_hold_a(leg, &[("document 1, written on A and delivered", true)]);

    let a_log =
        order_world_passes(&a, node(0xAA), dispatch::Limits::default(), id, &keeper, 2).await;

    assert!(
        order_world_sent_with_the_id(&keeper, false, &a_log, t.hlc, orders_id()),
        "CLAIM ({leg}): A's `invalidate`'s `eventId` is in the form of the `invalidate` id: {:?}",
        order_world_requests(&keeper)
    );
    let (a_at, a_seen) = order_world_told(&keeper, 0)
        .unwrap_or_else(|| panic!("CLAIM ({leg}): A's `invalidate` was sent"));
    order_world_assert_told(&a_seen, a_at, false, &a_log, t.hlc, orders_id(), leg);

    b.engine.apply_batch(std::slice::from_ref(&drop_entry)).unwrap();
    b.engine.finish_purges_now().unwrap();
    order_world_hold_a(leg, &[("document 2, written on B", true)]);
    let b_from = keeper.seen().len();
    let b_log =
        order_world_passes(&b, node(0xBB), dispatch::Limits::default(), id, &keeper, 3).await;

    assert_eq!(
        order_of(&keeper),
        order_world_order(&["1", "inv", "2", "inv"]),
        "CLAIM ({leg}): B delivers 2, a change A never held, then its `invalidate`: {:?}",
        order_world_requests(&keeper)
    );
    let (b_at, b_seen) = order_world_told(&keeper, b_from)
        .unwrap_or_else(|| panic!("CLAIM ({leg}): B's `invalidate` was sent"));
    order_world_assert_told(&b_seen, b_at, false, &b_log, t.hlc, orders_id(), leg);
    let ids = (
        invalidates_in(&events_of(&a_seen))[0]["eventId"].clone(),
        invalidates_in(&events_of(&b_seen))[0]["eventId"].clone(),
    );
    assert_ne!(ids.0, ids.1, "CLAIM ({leg}): B's id differs from A's: {ids:?}");
}

// -- WH-9r (the read-agains' id and B, eight legs), wh35m, WH-62, WH-21's told-resend leg, and WH-42's tail --------------------------------------------------------------------------------------------------
//
// A keeping read-again's `B` comes from the TOKEN the receiver presented: the `Hlc` of the top of its delivered vector,
// else its own stamp's `Hlc`, else ZERO. For a `lost()` receiver (which presents none) it is the token the records last
// name, the place. A tokenless read-again's, and a keeping FIRST delivery's, is the top of the stored union (ZERO where
// the union is empty). `<point>` is the `from` as sent (keeping) or the stored union (tokenless).

/// `B` of a keeping read-again planned from `token` (the token the receiver presented, or for a `lost()` receiver the
/// place the records name): the `Hlc` of the top of the token's own delivered vector, else the `Hlc` of its own stamp,
/// else ZERO ((a) 5). The test decodes it as any member does.
fn id_world_b_of(token: &str) -> Hlc {
    match read_token(token) {
        Some(token) => {
            let delivered = token.issued.as_ref().map(|i| i.delivered.clone()).unwrap_or_default();
            if delivered.iter().next().is_some() {
                top_hlc(&delivered)
            } else {
                token.to_stamp().hlc
            }
        }
        None => Hlc::ZERO,
    }
}

/// The ONE `invalidate` `seen` carried (a CLAIM: it reads what was sent).
fn id_world_the_one_invalidate(seen: &Seen, leg: &str) -> Value {
    let found = invalidates_in(&events_of(seen));
    assert_eq!(found.len(), 1, "CLAIM ({leg}): the body carries ONE `invalidate`: {}", seen.body);
    found[0].clone()
}

/// WH-9r's witness on a read-again and its retry (the first answered by `Silent`, the test's own script): each body
/// carries ONE `invalidate` with `reason`, `B` and its `<point>`, and the retry repeats the id and `B`.
fn id_world_a_send_and_its_retry(
    first: &Seen,
    retry: &Seen,
    reason: &str,
    b: Hlc,
    points: [String; 2],
    leg: &str,
) {
    assert_eq!(
        first.status, 0,
        "premise (the test's script): the first send is met by `Silent`: {first:?}"
    );
    let sent = id_world_the_one_invalidate(first, leg);
    assert_the_invalidate(&sent, reason, b, &points[0], orders_id(), leg);
    let retried_leg = format!("{leg}, the retry");
    let again = id_world_the_one_invalidate(retry, &retried_leg);
    assert_the_invalidate(&again, reason, b, &points[1], orders_id(), &retried_leg);
    assert!(
        again["eventId"] == sent["eventId"] && again["clusterTime"] == sent["clusterTime"],
        "CLAIM ({retried_leg}): the retry repeats the id and B: {sent} then {again}"
    );
}

/// The `<point>` of a keeping body: of its `from`, as sent.
fn id_world_point_of_body(seen: &Seen) -> String {
    point_of_from(from_of(seen).unwrap_or_default())
}

/// The first request from index `at` on that carried an `invalidate` the receiver applied (answered `200`), and that
/// `invalidate` (a CLAIM: it reads what was sent and applied).
fn id_world_applied_invalidate(keeper: &Keeper, at: usize, leg: &str) -> (Seen, Value) {
    let seen = keeper.seen();
    let carrying = seen
        .iter()
        .skip(at)
        .find(|s| s.status == 200 && !invalidates_in(&events_of(s)).is_empty())
        .cloned()
        .unwrap_or_else(|| {
            panic!(
                "CLAIM ({leg}): a request carrying the `invalidate` was accepted: {:?}",
                seen.iter().skip(at).map(|s| (s.status, events_of(s))).collect::<Vec<_>>()
            )
        });
    let applied = invalidates_in(&events_of(&carrying)).remove(0);
    (carrying, applied)
}

/// A summary of the requests from `at` on: status, `from`, and the events' kinds and ids.
fn id_world_summary(keeper: &Keeper, at: usize) -> Vec<(u16, String, Vec<String>)> {
    keeper
        .seen()
        .iter()
        .skip(at)
        .map(|s| {
            (
                s.status,
                from_of(s).unwrap_or("<none>").chars().take(12).collect::<String>(),
                events_of(s)
                    .iter()
                    .map(|e| format!("{}:{}", e["operationType"], e["documentKey"]["_id"]))
                    .collect::<Vec<String>>(),
            )
        })
        .collect()
}

// -- WH-9r (1): a keeping `EventsNotRetained`, E3 on a token (:2495) ---------------------------------------------------

/// WH-9r (1): [`collected_past_its_own_token`] (WH-35 (a)'s world, an OWN token T1). The member's pass reaches E3 and
/// sends the read-again from T1 (dispatch.rs :2495); its first send is met by `Silent`, and the next pass retries it.
/// CLAIMS: each body carries ONE `invalidate`, `EventsNotRetained`, with the `invalidate` id, `B` the `Hlc` of the top
/// of T1's delivered vector (the token the receiver presented), `<point>` of the `from` sent, and `clusterTime` = `B`;
/// the retry repeats the id and `B`. RED at 0f94b262 at the id: no read-again carries an `eventId`.
#[tokio::test]
async fn a_read_again_at_e3_on_a_token_carries_w6s_id_with_b_from_the_presented_token() {
    let leg = "WH-9r (1)";
    let world = collected_past_its_own_token("wh3_9r_1", &[Answer::Silent]).await;
    let (state, keeper) = (&world.state, &world.keeper);
    let at = keeper.seen().len();

    fresh_pass(state, node(0xAA)).await; // unanswered
    fresh_pass(state, node(0xAA)).await; // the retry

    let sent: Vec<Seen> = keeper.seen().into_iter().skip(at).collect();
    assert!(
        sent.len() >= 2 && sent[..2].iter().all(|s| from_of(s) == Some(world.t1.as_str())),
        "CLAIM ({leg}): the member sends, and then sends again, from T1, the token the receiver presented: {:?}",
        id_world_summary(keeper, at)
    );
    id_world_a_send_and_its_retry(
        &sent[0],
        &sent[1],
        "EventsNotRetained",
        id_world_b_of(&world.t1),
        [id_world_point_of_body(&sent[0]), id_world_point_of_body(&sent[1])],
        leg,
    );
}

// -- WH-9r (2): a keeping `StateApplied`, by the refusal (:2302) --------------------------------------------------------

/// WH-9r (2)'s world: a takeover refused `HeldSpan`, which is asked of ANOTHER member's token only (watch.rs
/// :2798–2808). A delivers document 1 to a keeping receiver (T_A). B takes everything A holds (the registration,
/// `orders` and A's progress record, whose belief names T_A). Then W, which A never hears, writes document 1 of
/// ANOTHER `field` collection, `shop.notes`, and B takes it by a PAGE, as state (as WH-22 (i)'s A took W's cell): B
/// holds W's write only as state, above T_A at W's origin, which T_A cannot name (A never held it). Answers B's
/// directories, B, the receiver and T_A.
async fn id_world_held_span(
    id: &str,
) -> (Vec<tempfile::TempDir>, kimmy_api::SharedState, Arc<Keeper>, String) {
    let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
    let (a, b, w) = (state_for(&dirs[0]), state_for(&dirs[1]), state_for(&dirs[2]));
    let keeper = Arc::new(Keeper::default());
    let addr = serve(Arc::clone(&keeper)).await;
    register_keeping(&a, id, &format!("http://{addr}/hook"));
    insert(&a, 1);
    fresh_pass(&a, node(0xAA)).await;
    let t_a = keeper
        .held()
        .expect("CLAIM (setup read): A delivers document 1, and the receiver holds T_A");
    replicate(&b, &a);
    later();
    let notes = w
        .engine
        .create_collection_with_policy("shop", "notes", kimmy_core::MergePolicy::Field, None)
        .unwrap();
    w.engine.insert(&notes, doc! { "_id": 1, "n": 1 }).unwrap();
    let written = own_entries(&w.engine)
        .into_iter()
        .filter(|e| e.collection == notes.id && e.kind == kimmy_core::OpKind::Insert)
        .map(|e| e.stamp)
        .max()
        .expect("CLAIM (setup read): W logs its write");
    by_pages(&b.engine, &w.engine, notes.id);
    assert!(
        b.engine.state_held().unwrap().get(written.origin()) >= written.hlc,
        "premise (`state_held`): B holds W's write as state, from the page"
    );
    (dirs, b, keeper, t_a)
}

/// WH-9r (2): [`id_world_held_span`]. B's pass sends the read-again, `StateApplied`, from T_A; its first send is met by
/// `Silent`, and the next pass retries it. CLAIMS: each body carries ONE `invalidate`, `StateApplied`, with the
/// `invalidate` id, `<point>` of the `from` sent, and `clusterTime` = `B`; the retry repeats the id and `B`.
///
/// **RED before the fix, at `B`.** `B` is the OWED TOP (the top of B's `state_held`, which this world's page raised),
/// and there is no refusal. Before the fix it is the `Hlc` of the top of T_A's delivered vector, which the refusal's
/// read-again carried: the id's `B` claim fails there. The other claims (from T_A, ONE `invalidate`, `StateApplied`, the
/// retry's same id) hold before and after.
#[tokio::test]
async fn a_held_spans_read_again_carries_w6s_id_with_b_the_owed_top() {
    let leg = "WH-9r (2)";
    let (_dirs, b, keeper, t_a) = id_world_held_span("wh3_9r_2").await;
    keeper.script.lock().push_back(Answer::Silent);
    let at = keeper.seen().len();

    fresh_pass(&b, node(0xBB)).await; // unanswered
    fresh_pass(&b, node(0xBB)).await; // the retry

    let sent: Vec<Seen> = keeper.seen().into_iter().skip(at).collect();
    assert!(
        sent.len() >= 2 && sent[..2].iter().all(|s| from_of(s) == Some(t_a.as_str())),
        "CLAIM ({leg}): B sends, and then sends again, from T_A, the token the receiver presented: {:?}",
        id_world_summary(&keeper, at)
    );
    id_world_a_send_and_its_retry(
        &sent[0],
        &sent[1],
        "StateApplied",
        top_hlc(&b.engine.state_held().unwrap()),
        [id_world_point_of_body(&sent[0]), id_world_point_of_body(&sent[1])],
        leg,
    );
}

// -- wh35m's world, and WH-9r (3): the `lost()` read-again on an empty batch (:2536) -----------------------------------

/// More than `BATCH * 4` (256, dispatch.rs :87 and :2441) entries of A's own, in another collection: WH-47 (r)'s count.
const ID_WORLD_FILLER: i64 = 300;

/// wh35m's world (WH-22 (i)'s held cell, WH-47 (r)'s cut window), and WH-9r (3)'s. Q makes `shop.orders`, a `field`
/// collection, with document 1 (cell `b`); W and A take Q's entries. A's receiver is registered, and A writes more than
/// `BATCH * 4` entries of its own to ANOTHER collection (the filler). THEN W writes cell `a` of document 1, so W's cell
/// is stamped above every stamp of the filler, and A takes document 1 from W by a PAGE, as state (no entry of it in A's
/// log). **Added by hand:** A absorbs W's witnessed vector, so A's witnessed vector covers W's cell; a page of ONE
/// collection grants nothing (snapshot.rs :2452, `scope` is `Some`), and without it N1 would make A wait on its own
/// token's H at W.
///
/// A's first pass (the first delivery) reads a window cut short within the filler: document 1's entry inside it, W's
/// cell above its last stamp, so `coverage_up_to`'s `Through` arm leaves T1's `delivered[W]` below `h[W]`; the rest of
/// the filler, to the cap, is untaken. The receiver accepts (T1), then FORGETS; a pass under a retention of 0 sends it
/// an empty delivery from T1 (E2, due at once), which it refuses `412` naming `none`, so the records keep T1 as the
/// place and name no token held: `lost()`.
///
/// These world facts hold by the test's own steps (the counts, the order of the writes), so they are setup. Where a
/// step's product reading is asserted, it is a CLAIM (setup read). Answers the directories, A, the receiver, T1 and
/// W's cell.
async fn id_world_lost_on_an_empty_batch(
    id: &str,
) -> (Vec<tempfile::TempDir>, kimmy_api::SharedState, Arc<Keeper>, String, kimmy_core::Stamp) {
    let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
    let (q, w, a) = (state_for(&dirs[0]), state_for(&dirs[1]), state_for(&dirs[2]));
    let made = q
        .engine
        .create_collection_with_policy("shop", "orders", kimmy_core::MergePolicy::Field, None)
        .unwrap();
    let x = kimmy_core::DocId::Int64(1);
    q.engine.insert(&made, doc! { "_id": 1, "b": 2 }).unwrap();
    w.engine.apply_batch(&everything(&q.engine)).unwrap();
    a.engine.apply_batch(&everything(&q.engine)).unwrap();
    let keeper = Arc::new(Keeper::default());
    let addr = serve(Arc::clone(&keeper)).await;
    register_keeping(&a, id, &format!("http://{addr}/hook"));
    later();
    let filler = a.engine.create_collection("shop", "filler").unwrap();
    for n in 0..ID_WORLD_FILLER {
        a.engine.insert(&filler, doc! { "_id": n }).unwrap();
    }
    later();
    let on_w = w.engine.get_collection("shop", "orders").unwrap();
    w.engine.replace(&on_w, &x, doc! { "_id": 1, "a": 1, "b": 2 }, false).unwrap();
    let cell = own_entries(&w.engine)
        .into_iter()
        .filter(|e| e.doc_id == Some(x.clone()))
        .map(|e| e.stamp)
        .max()
        .expect("CLAIM (setup read): W logs its cell");
    by_pages(&a.engine, &w.engine, made.id);
    a.engine.absorb_witnessed(&w.engine.witnessed_vector().unwrap()).unwrap();
    assert!(
        a.engine.state_held().unwrap().get(cell.origin()) >= cell.hlc,
        "premise (`state_held`): A holds W's cell as state, from the page"
    );

    fresh_pass(&a, node(0xAA)).await;
    let first = keeper.seen();
    // A holds W's cell as state above its place, so the right build rides the notice in front of this delivery. It
    // is told and accepted here; the world goes on from it. An `invalidate` has no `documentKey`, which `ids_in`
    // writes as `null`.
    let documents: Vec<String> = first
        .first()
        .map(ids_in)
        .unwrap_or_default()
        .into_iter()
        .filter(|id| id != "null")
        .collect();
    assert!(
        first.len() == 1 && first[0].status == 200 && documents == vec!["1".to_string()],
        "CLAIM (setup read): A's first delivery carries document 1 alone (a notice may ride in front of it), and is \
         accepted: {:?}",
        id_world_summary(&keeper, 0)
    );
    let t1 = keeper.held().expect("CLAIM (setup read): the receiver holds T1");
    let (delivered, h) = (delivered_of(&t1), h_of(read_token(&t1).as_ref()));
    assert!(
        delivered.get(cell.origin()) < cell.hlc && h.get(cell.origin()) >= cell.hlc,
        "CLAIM (setup read): the window was cut short below W's cell: T1's delivered vector is below it at W, and its \
         H covers it: delivered {delivered:?}, H {h:?}, the cell {cell:?}"
    );

    keeper.forget();
    let at = keeper.seen().len();
    let retention_of_zero = dispatch::Limits {
        oplog_retention: std::time::Duration::ZERO,
        ..dispatch::Limits::default()
    };
    pass_under(&a, node(0xAA), retention_of_zero).await;
    assert!(
        keeper.seen().get(at).is_some_and(|s| s.status == 412
            && s.token.as_deref() == Some("none")
            && from_of(s) == Some(t1.as_str())
            && events_of(s).is_empty()),
        "CLAIM (setup read): an empty delivery from T1 is refused `412` naming `none`: {:?}",
        id_world_summary(&keeper, at)
    );
    (dirs, a, keeper, t1, cell)
}

/// The path CLAIM of wh35m: the read-again's `to` has `delivered` BELOW the pass's cap at W (read as A's witnessed
/// vector after the pass, which nothing raised at W since the pass's one read), so it comes from :2536 (at :2400 the
/// place IS the cap). Answers the `to`'s delivered vector and H, and the cap at W.
fn id_world_the_path(
    a: &kimmy_api::SharedState,
    sent: &Seen,
    cell: kimmy_core::Stamp,
    leg: &str,
) -> (kimmy_core::VersionVector, kimmy_core::VersionVector, Hlc) {
    let to = to_of(sent).unwrap_or_default();
    let (delivered, h) = (delivered_of(to), h_of(read_token(to).as_ref()));
    let cap_at_w = a.engine.witnessed_vector().unwrap().get(cell.origin());
    assert!(
        delivered.get(cell.origin()) < cap_at_w,
        "CLAIM ({leg}, the path): the read-again's `to` has `delivered` below the pass's cap at W, so it comes from \
         :2536: delivered {delivered:?}, the cap at W {cap_at_w:?}"
    );
    (delivered, h, cap_at_w)
}

/// wh35m, a GREEN pin: [`id_world_lost_on_an_empty_batch`]. The next pass is behind (W and the filler's tail), its
/// batch is empty, and `lost()` sends the read-again on the empty batch (dispatch.rs :2536), with `progress[W] < h[W]
/// <= cap[W]`. CLAIMS: the pass sends ONE `invalidate`, `StateApplied`, alone, from empty; (the path) its `to` has
/// `delivered` below the pass's cap at W, and its H at W is above that `delivered`; (the pin) H at W is T1's H met with
/// the cap, not lowered to the place.
#[tokio::test]
async fn a_lost_read_again_on_an_empty_batch_keeps_h_met_with_the_cap() {
    let leg = "wh35m";
    let (_dirs, a, keeper, t1, cell) = id_world_lost_on_an_empty_batch("wh3_wh35m").await;
    let at = keeper.seen().len();

    fresh_pass(&a, node(0xAA)).await;

    let sent = keeper.seen().get(at).cloned().unwrap_or_else(|| {
        panic!("CLAIM ({leg}): the lost pass sends: {:?}", id_world_summary(&keeper, at))
    });
    let events = events_of(&sent);
    assert!(
        events.len() == 1
            && events[0]["operationType"] == "invalidate"
            && events[0]["reason"] == "StateApplied"
            && from_of(&sent) == Some(""),
        "CLAIM ({leg}): the lost pass sends ONE `invalidate`, `StateApplied`, alone, from empty: {}",
        sent.body
    );
    let (delivered, h, cap_at_w) = id_world_the_path(&a, &sent, cell, leg);
    let w = cell.origin();
    assert!(
        h.get(w) > delivered.get(w),
        "CLAIM ({leg}, the path): its H at W is above that `delivered`: H {h:?}, delivered {delivered:?}"
    );
    let met = h_of(read_token(&t1).as_ref()).get(w).min(cap_at_w);
    assert_eq!(
        h.get(w),
        met,
        "CLAIM ({leg}, the pin): H at W is T1's H met with the cap ({cap_at_w:?}), not lowered to the place \
         ({:?})",
        delivered.get(w)
    );
}

/// WH-9r (3) (wh35m's world, not WH-26's): [`id_world_lost_on_an_empty_batch`]. The `lost()` read-again on the empty
/// batch (dispatch.rs :2536) is met by `Silent`, and the next pass retries it. CLAIMS: (the path, as wh35m's) the
/// first's `to` has `delivered` below the pass's cap at W; each body carries ONE `invalidate`, `StateApplied`, with
/// the `invalidate` id, `B` the `Hlc` of the top of T1's delivered vector (the place the records name: the receiver
/// presents none), `<point>` of the empty `from` sent, and `clusterTime` = `B`; the retry repeats the id and `B`. RED
/// at 0f94b262 at the id.
#[tokio::test]
async fn a_lost_read_again_on_an_empty_batch_carries_w6s_id_with_b_from_the_place() {
    let leg = "WH-9r (3)";
    let (_dirs, a, keeper, t1, cell) = id_world_lost_on_an_empty_batch("wh3_9r_3").await;
    keeper.script.lock().push_back(Answer::Silent);
    let at = keeper.seen().len();

    fresh_pass(&a, node(0xAA)).await; // unanswered
    fresh_pass(&a, node(0xAA)).await; // the retry

    let sent: Vec<Seen> = keeper.seen().into_iter().skip(at).collect();
    assert!(
        sent.len() >= 2 && sent[..2].iter().all(|s| from_of(s) == Some("")),
        "CLAIM ({leg}): the member sends, and then sends again, from empty: {:?}",
        id_world_summary(&keeper, at)
    );
    id_world_the_path(&a, &sent[0], cell, leg);
    id_world_a_send_and_its_retry(
        &sent[0],
        &sent[1],
        "StateApplied",
        id_world_b_of(&t1),
        [id_world_point_of_body(&sent[0]), id_world_point_of_body(&sent[1])],
        leg,
    );
}

// -- WH-9r (4): the keeping frame's first event (:2673–2682) -----------------------------------------------------------

/// WH-9r (4): WH-26's world (n2 :389). The member delivers document 1 (T1); the receiver forgets everything; the member's
/// send of 2 from T1 is refused `412` naming `none` (so 2 is still owed and the next batch is not empty). The next pass
/// sends the FRAME (dispatch.rs :2673–2682): one envelope, the `invalidate`, `StateApplied`, first, then 2, from empty;
/// it is met by `Silent`, and the next pass retries it. CLAIMS: each body is that frame; its `invalidate` carries the
/// `invalidate` id, `B` the `Hlc` of the top of T1's delivered vector (the place), `<point>` of the empty `from` sent,
/// and `clusterTime` = `B`; the retry repeats the id and `B`. RED at 0f94b262 at the id.
#[tokio::test]
async fn the_frames_read_again_carries_w6s_id_with_b_from_the_place() {
    let leg = "WH-9r (4)";
    let dir = tempfile::tempdir().unwrap();
    let state = state_for(&dir);
    let keeper = Arc::new(Keeper::default());
    let addr = serve(Arc::clone(&keeper)).await;
    register_keeping(&state, "wh3_9r_4", &format!("http://{addr}/hook"));
    insert(&state, 1);
    fresh_pass(&state, node(0xAA)).await;
    let t1 = keeper.held().expect("CLAIM (setup read): 1 is delivered, and the receiver holds T1");
    keeper.forget();
    insert(&state, 2);
    let at = keeper.seen().len();
    fresh_pass(&state, node(0xAA)).await;
    assert!(
        keeper
            .seen()
            .get(at)
            .is_some_and(|s| s.status == 412 && s.token.as_deref() == Some("none")),
        "CLAIM (setup read): the send of 2 is refused `412` naming `none`: {:?}",
        id_world_summary(&keeper, at)
    );
    keeper.script.lock().push_back(Answer::Silent);
    let at = keeper.seen().len();

    fresh_pass(&state, node(0xAA)).await; // unanswered
    fresh_pass(&state, node(0xAA)).await; // the retry

    let sent: Vec<Seen> = keeper.seen().into_iter().skip(at).collect();
    assert!(
        sent.len() >= 2
            && sent[..2].iter().all(|s| {
                from_of(s) == Some("")
                    && events_of(s).first().is_some_and(|e| e["operationType"] == "invalidate")
                    && ids_in(s).contains(&"2".to_string())
            }),
        "CLAIM ({leg}): the frame, sent and then sent again: the `invalidate` first, then 2, from empty: {:?}",
        id_world_summary(&keeper, at)
    );
    id_world_a_send_and_its_retry(
        &sent[0],
        &sent[1],
        "StateApplied",
        id_world_b_of(&t1),
        [id_world_point_of_body(&sent[0]), id_world_point_of_body(&sent[1])],
        leg,
    );
}

// -- WH-9r (5), (6): a tokenless `EventsNotRetained` (:2496) -----------------------------------------------------------

/// WH-9r (5)'s and (6)'s world (WH-41's, n2 :3022): A delivers document 1 to a receiver with NO token. B takes the
/// subscription and `orders`, and, where `with_records`, A's progress record too (so B's stored union is A's record);
/// without, none of A's progress records (so B's stored union is EMPTY: `register_tokenless` seeds no record). B writes
/// 2 and 3, and a retention pass removes everything on B but 3. Answers the directories, B and the receiver.
async fn id_world_tokenless_collected(
    id: &str,
    with_records: bool,
) -> (Vec<tempfile::TempDir>, kimmy_api::SharedState, Arc<Keeper>) {
    let dirs: Vec<_> = (0..2).map(|_| tempfile::tempdir().unwrap()).collect();
    let (a, b) = (state_for(&dirs[0]), state_for(&dirs[1]));
    let keeper = Arc::new(Keeper::default());
    *keeper.accepts_all.lock() = true;
    let addr = serve(Arc::clone(&keeper)).await;
    register_tokenless(&a, id, &format!("http://{addr}/hook"));
    insert(&a, 1);
    fresh_pass(&a, node(0xAA)).await;
    assert_eq!(keeper.applied_ids(), vec!["1".to_string()], "CLAIM (setup read): A delivers 1");
    let progress = a
        .engine
        .get_collection("__kimmy", dispatch::PROGRESS_COLLECTION)
        .expect("CLAIM (setup read): A keeps its progress")
        .id;
    let given: Vec<_> = everything(&a.engine)
        .into_iter()
        .filter(|e| with_records || e.collection != progress)
        .collect();
    b.engine.apply_batch(&given).unwrap();
    later();
    insert(&b, 2);
    later();
    insert(&b, 3);
    let two = stamp_of(&b.engine, kimmy_core::OpKind::Insert, 2);
    retention_now(&b);
    assert!(
        !b.engine.has_oplog_entry(&two).unwrap(),
        "CLAIM (setup read): B has collected past its own view (2 is removed)"
    );
    (dirs, b, keeper)
}

/// `<point>` of `EventsNotRetained` to a receiver with no token: the first 16 hex characters of the SHA-256 of the stored
/// union's BSON bytes, then, where the event pays `tops` (none here pays a mark), of `{ held: <tops> }`'s, then of
/// `{ place: <vector> }`'s: the place the record moves to once the event is accepted, which is the cap of the pass that
/// first sent it, without the tops. Each vector is written as a progress record writes `delivered`. Made by the test, not
/// with the product's function.
fn point_of_union_tops_and_place(
    union: &kimmy_core::VersionVector,
    tops: &kimmy_core::VersionVector,
    place: &kimmy_core::VersionVector,
) -> String {
    let written = |vector: &kimmy_core::VersionVector| {
        let mut document = bson::Document::new();
        for (origin, hlc) in vector.iter() {
            document.insert(
                origin.to_string(),
                bson::Binary {
                    subtype: bson::spec::BinarySubtype::Generic,
                    bytes: hlc.to_bytes().to_vec(),
                },
            );
        }
        document
    };
    let mut bytes = bson::serialize_to_vec(&written(union)).unwrap();
    if !tops.is_empty() {
        bytes.extend(bson::serialize_to_vec(&doc! { "held": written(tops) }).unwrap());
    }
    bytes.extend(bson::serialize_to_vec(&doc! { "place": written(place) }).unwrap());
    hex16(&bytes)
}

/// WH-9r (5) and (6)'s run: B's bare read-again (dispatch.rs :2496), met by `Silent`, then retried; `B` from the stored
/// union as B holds it before each pass, and `<point>` from that union and the place the first send stands for: what B has
/// witnessed before the first pass, which the retry repeats.
async fn id_world_tokenless_leg(with_records: bool, id: &str, leg: &str) {
    let (_dirs, b, keeper) = id_world_tokenless_collected(id, with_records).await;
    let union = stored_union(&b.engine, id);
    assert_eq!(
        union.iter().next().is_some(),
        with_records,
        "CLAIM (setup read): B's stored union is {} (B {} A's progress record): {union:?}",
        if with_records { "not empty" } else { "EMPTY" },
        if with_records { "holds" } else { "holds none of" }
    );
    let nothing = kimmy_core::VersionVector::new();
    let place = b.engine.witnessed_vector().unwrap();
    keeper.script.lock().push_back(Answer::Silent);
    let at = keeper.seen().len();

    fresh_pass(&b, node(0xBB)).await; // unanswered
    let again = stored_union(&b.engine, id);
    fresh_pass(&b, node(0xBB)).await; // the retry

    let sent: Vec<Seen> = keeper.seen().into_iter().skip(at).collect();
    assert!(
        sent.len() >= 2 && sent[..2].iter().all(a_read_again_alone),
        "CLAIM ({leg}): B sends ONE bare `invalidate`, `EventsNotRetained`, alone, and then sends it again: {:?}",
        id_world_summary(&keeper, at)
    );
    id_world_a_send_and_its_retry(
        &sent[0],
        &sent[1],
        "EventsNotRetained",
        top_hlc(&union),
        [
            point_of_union_tops_and_place(&union, &nothing, &place),
            point_of_union_tops_and_place(&again, &nothing, &place),
        ],
        leg,
    );
}

/// WH-9r (5): [`id_world_tokenless_collected`] with A's record at B. CLAIMS: each body carries ONE bare `invalidate`,
/// `EventsNotRetained`, with the `invalidate` id, `B` the `Hlc` of the top of the stored union, `<point>` of the union's
/// BSON bytes and then of the place the event stands for, and `clusterTime` = `B`; the retry repeats the id and `B`. RED
/// at 0f94b262 at the id, and RED there again before the id named the place: the point was of the union alone.
#[tokio::test]
async fn a_tokenless_read_again_carries_w6s_id_with_b_from_the_stored_union() {
    id_world_tokenless_leg(true, "wh3_9r_5", "WH-9r (5)").await;
}

/// WH-9r (6) (`B` = `Hlc::ZERO`): [`id_world_tokenless_collected`] with NO record at B, so the stored union is EMPTY.
/// CLAIMS: as (5)'s, with `B` = `Hlc::ZERO` (`0.0`) and `<point>` of the empty union's bytes and then of the place. RED at
/// 0f94b262 at the id, and RED there again before the id named the place, as (5).
#[tokio::test]
async fn a_tokenless_read_again_over_an_empty_union_carries_w6s_id_with_b_zero() {
    id_world_tokenless_leg(false, "wh3_9r_6", "WH-9r (6)").await;
}

// -- WH-9r (7): a takeover, at two sites (:2495 and :2302) --------------------------------------------------------------

/// WH-9r (7): WH-40's own world (n2 :2869). X delivers document 1 (T_X1, X's own token); Y takes everything; X writes
/// 2 and Y takes it; a retention pass on each removes everything but 2. X passes twice: E3 on its own token
/// (dispatch.rs :2495), met by `Silent` both times, so the receiver still holds T_X1. THEN Y writes a document of its
/// own to another collection, which X never hears, stamped above every stamp of X's cap (by the test's steps: it is
/// written after X's passes), so the tops of the two caps differ. Y passes: T_X1 is a foreign token whose entries Y
/// collected, so `refusal_of` refuses it `Collected` first (watch.rs :2798–2805, via :2860–2863), and Y's read-again
/// goes out at the refusal (:2302). CLAIMS: X's send and its retry carry the `invalidate` id, `B` the `Hlc` of the top
/// of T_X1's delivered vector, `<point>` of T_X1, and `clusterTime` = `B`, the retry repeating both; Y's carries the
/// same; the two members' read-agains carry the same `eventId` and `clusterTime`. RED at 0f94b262 at the id.
#[tokio::test]
async fn a_takeovers_read_again_at_e3_and_at_the_refusal_carries_one_id_and_one_cluster_time() {
    let leg = "WH-9r (7)";
    let id = "wh3_9r_7";
    let (dx, dy) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let (x, y) = (state_for(&dx), state_for(&dy));
    let keeper = Arc::new(Keeper::default());
    let addr = serve(Arc::clone(&keeper)).await;
    register_keeping(&x, id, &format!("http://{addr}/hook"));
    insert(&x, 1);
    fresh_pass(&x, node(0xAA)).await;
    let t_x1 =
        keeper.held().expect("CLAIM (setup read): X delivers 1, and the receiver holds T_X1");
    replicate(&y, &x);
    later();
    insert(&x, 2);
    replicate(&y, &x);
    retention_now(&x);
    retention_now(&y);
    let xo = x.engine.origin();
    for member in [&x, &y] {
        assert!(
            member.engine.oplog_collected().unwrap().get(xo) > delivered_of(&t_x1).get(xo),
            "CLAIM (setup read): retention has passed T_X1 on both members"
        );
    }
    keeper.script.lock().extend([Answer::Silent, Answer::Silent]);
    let at = keeper.seen().len();

    fresh_pass(&x, node(0xAA)).await; // E3 (:2495), unanswered
    fresh_pass(&x, node(0xAA)).await; // its retry, unanswered
    later();
    let unheard = insert_in(&y, "unheard", 1);
    assert!(
        unheard.hlc > top_hlc(&x.engine.witnessed_vector().unwrap()),
        "CLAIM (setup read): Y's unheard write is stamped above every stamp of X's cap"
    );
    fresh_pass(&y, node(0xBB)).await; // the refusal (:2302)

    let sent: Vec<Seen> = keeper.seen().into_iter().skip(at).collect();
    assert!(
        sent.len() >= 3 && sent[..3].iter().all(|s| from_of(s) == Some(t_x1.as_str())),
        "CLAIM ({leg}): X sends, and sends again, and then Y sends, each from T_X1: {:?}",
        id_world_summary(&keeper, at)
    );
    let (b, point) = (id_world_b_of(&t_x1), point_of_from(&t_x1));
    id_world_a_send_and_its_retry(
        &sent[0],
        &sent[1],
        "EventsNotRetained",
        b,
        [point.clone(), point.clone()],
        "WH-9r (7), X at E3",
    );
    let y_leg = "WH-9r (7), Y at the refusal";
    let from_y = id_world_the_one_invalidate(&sent[2], y_leg);
    assert_the_invalidate(&from_y, "EventsNotRetained", b, &point, orders_id(), y_leg);
    let from_x = id_world_the_one_invalidate(&sent[0], leg);
    assert!(
        from_x["eventId"] == from_y["eventId"] && from_x["clusterTime"] == from_y["clusterTime"],
        "CLAIM ({leg}): the two members' read-agains carry the same `eventId` and `clusterTime`: {from_x} and {from_y}"
    );
}

// -- WH-9r (8): a keeping first delivery, from two members (:2495, `from.place` None) ------------------------------------

/// WH-9r (8). A (0xAA) and B (0xBB), one keeper. A: `register_keeping` (a direct registry insert: NO progress record is
/// seeded, so the stored union is empty on both members); A inserts 1, then 2; `replicate(&b, &a)`. `later()`; B writes
/// x to another collection (B's own origin), which A never hears, so the caps differ. A retention pass on each. A's
/// pass: the first delivery (no record names a place), E3 since `progress` is empty and retention's record at A's origin
/// is above it, so `read_again` (:2495); met by `Silent`, nothing accepted. B's pass: the same, on B's own retention
/// record. (B's send is met by `Silent` too, and B passes again.) CLAIMS: (i) each of the two bodies carries ONE
/// `invalidate`, `EventsNotRetained`, with an empty `from`; (ii) each carries the `invalidate` id (`B` the top of the
/// stored union, `<point>` of the empty `from`), and the two `eventId`s are EQUAL; (iii) the two `clusterTime`s are
/// EQUAL, and equal to the id's `<B>` text; (iv) that text is `Hlc::ZERO`'s, `0.0`; B's retry repeats the id and `B`.
/// RED at 0f94b262 at (ii): no read-again has an `eventId`.
#[tokio::test]
async fn a_first_deliverys_read_again_from_two_members_carries_one_id() {
    let leg = "WH-9r (8)";
    let id = "wh3_9r_8";
    let (da, db) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let (a, b) = (state_for(&da), state_for(&db));
    let keeper = Arc::new(Keeper::default());
    let addr = serve(Arc::clone(&keeper)).await;
    register_keeping(&a, id, &format!("http://{addr}/hook"));
    insert(&a, 1);
    insert(&a, 2);
    replicate(&b, &a);
    later();
    insert_in(&b, "own", 1);
    retention_now(&a);
    retention_now(&b);
    let unions = (stored_union(&a.engine, id), stored_union(&b.engine, id));
    assert!(
        unions.0.iter().next().is_none() && unions.1.iter().next().is_none(),
        "CLAIM (setup read): the stored union is empty on both members: {unions:?}"
    );
    keeper.script.lock().extend([Answer::Silent, Answer::Silent]);
    let at = keeper.seen().len();

    fresh_pass(&a, node(0xAA)).await; // A's first delivery: E3, unanswered
    fresh_pass(&b, node(0xBB)).await; // B's first delivery: E3, unanswered
    fresh_pass(&b, node(0xBB)).await; // B's retry

    let sent: Vec<Seen> = keeper.seen().into_iter().skip(at).collect();
    assert!(
        sent.len() >= 3
            && sent[..3].iter().all(|s| a_read_again_alone(s) && from_of(s) == Some("")),
        "CLAIM ({leg} (i)): each body carries ONE `invalidate`, `EventsNotRetained`, with an empty `from`: {:?}",
        id_world_summary(&keeper, at)
    );
    let point = point_of_from("");
    let from_a = id_world_the_one_invalidate(&sent[0], leg);
    assert_the_invalidate(
        &from_a,
        "EventsNotRetained",
        Hlc::ZERO,
        &point,
        orders_id(),
        "WH-9r (8) (ii), A",
    );
    let from_b = id_world_the_one_invalidate(&sent[1], leg);
    assert_the_invalidate(
        &from_b,
        "EventsNotRetained",
        Hlc::ZERO,
        &point,
        orders_id(),
        "WH-9r (8) (ii), B",
    );
    assert!(
        from_a["eventId"].is_string() && from_a["eventId"] == from_b["eventId"],
        "CLAIM ({leg} (ii)): the two `eventId`s are EQUAL: {from_a} and {from_b}"
    );
    let b_text = from_a["eventId"]
        .as_str()
        .and_then(|id| id.split('-').nth(2))
        .map(str::to_string)
        .unwrap_or_default();
    assert!(
        from_a["clusterTime"] == from_b["clusterTime"]
            && from_a["clusterTime"].as_str() == Some(b_text.as_str()),
        "CLAIM ({leg} (iii)): the two `clusterTime`s are EQUAL, and equal to the id's `<B>` text ({b_text}): {from_a} \
         and {from_b}"
    );
    assert_eq!(
        b_text,
        Hlc::ZERO.to_string(),
        "CLAIM ({leg} (iv)): that text is `Hlc::ZERO`'s, the stored union being empty"
    );
    id_world_a_send_and_its_retry(
        &sent[1],
        &sent[2],
        "EventsNotRetained",
        Hlc::ZERO,
        [point.clone(), point],
        "WH-9r (8), B",
    );
}

// -- WH-62: a late drop told while the pass over its vector shadow is held ----------------------------------------------

/// A vector configuration under which the server makes no vectors (the client brings them): enough for a shadow.
fn id_world_vectors() -> kimmy_core::vector_meta::VectorConfig {
    kimmy_core::vector_meta::VectorConfig {
        fields: vec!["text".into()],
        provider: kimmy_core::ProviderConfig::Byo {},
        dim: 4,
        metric: Default::default(),
        document_prefix: None,
        query_prefix: None,
        chunk: Default::default(),
    }
}

/// WH-62: a LATE drop over a collection with a vector shadow (storage's `stopped_after_the_commit_that_thins` world,
/// sweep_marker_tests.rs :1710, in two members). M makes `shop.orders` (a `field` collection), writes document 1, and
/// drops it (T: the drop's own stamp, as its entry carries it). A, which has not heard the drop, makes its own life of
/// the name after it, with vectors configured (so a shadow stands), takes M's writes from before the drop, and
/// registers a keeping receiver. The drop then reaches A with S-shadow armed: A's sweep runs, takes the floor to the
/// drop, and is stopped at the end of the pass over the shadow's rows, before `sweep_owed` is cleared (the apply
/// answers `Stopping`; the drop's tombstone stands, its entry is not appended). PREMISES (setup: the row's markers and
/// F, read from `CollectionMeta`): F is at the drop; `owes_a_sweep`, computed HERE from `created` and
/// `incarnation_floor` (it is `pub(crate)`), is false; `sweep_owed` is recorded. In that window T is complete
/// (`sweep_owed` is not ABOVE the floor), so A tells it. CLAIMS: in that window the receiver applies ONE `invalidate`,
/// `CollectionDropped`, `clusterTime` T, with the `invalidate` id; after the release (`reconcile_late_drops`, which
/// finishes the pass), no second: the witness, document 9 written after, is the next body, and no `invalidate` is sent
/// again. At 0f94b262: F and the owed sweep are a floor above the token, so the pass is refused `BelowTheFloor` and
/// the `invalidate` sent in that window is an `EventsNotRetained` read-again. RED at "the `invalidate`'s reason is
/// CollectionDropped".
#[tokio::test]
async fn a_late_drop_told_while_its_shadow_pass_is_held_is_told_once() {
    let leg = "WH-62";
    let id = "wh3_wh62";
    let (dm, da) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let (m, a) = (state_for(&dm), state_for(&da));
    let life = m
        .engine
        .create_collection_with_policy("shop", "orders", kimmy_core::MergePolicy::Field, None)
        .unwrap();
    m.engine.insert(&life, doc! { "_id": 1, "text": "old" }).unwrap();
    let before_the_drop = everything(&m.engine);
    later();
    assert!(
        m.engine.drop_collection("shop", "orders").unwrap(),
        "CLAIM (setup read): M's drop answers that it dropped the collection"
    );
    m.engine.finish_purges_now().unwrap();
    let the_drop = everything(&m.engine)
        .into_iter()
        .find(|e| e.kind == kimmy_core::OpKind::DropCollection && e.collection == orders_id())
        .expect("CLAIM (setup read): M logs the drop's entry");
    let t = the_drop.stamp;

    later();
    a.engine
        .create_collection_with_policy("shop", "orders", kimmy_core::MergePolicy::Field, None)
        .unwrap();
    a.engine.configure_vectors("shop", "orders", id_world_vectors()).unwrap();
    a.engine.apply_batch(&before_the_drop).unwrap();
    let keeper = Arc::new(Keeper::default());
    let addr = serve(Arc::clone(&keeper)).await;
    register_keeping(&a, id, &format!("http://{addr}/hook"));
    assert!(
        before_the_drop.iter().any(|e| e.doc_id == Some(kimmy_core::DocId::Int64(1))),
        "premise (hold (a)): the one wanted entry at or below T, document 1's, was given to A by the test before any \
         pass"
    );

    kimmy_storage::drop_seams::stop_the_shadow_pass_before_its_end_for_tests();
    let stopped = a.engine.apply_batch(std::slice::from_ref(&the_drop));
    assert!(
        matches!(stopped, Err(kimmy_storage::StorageError::Stopping(_))),
        "CLAIM (setup read): S-shadow stopped the late drop's apply at the end of the shadow pass: {stopped:?}"
    );
    let row = a.engine.get_collection("shop", "orders").unwrap();
    let owes_a_sweep =
        t.hlc < row.created && row.incarnation_floor.is_none_or(|floor| floor < t.hlc);
    assert!(
        row.incarnation_floor == Some(t.hlc) && !owes_a_sweep && row.sweep_owed.is_some(),
        "premise (the row's markers and F): F is at the drop, `owes_a_sweep` (computed here) is false, and \
         `sweep_owed` is recorded: {row:?}, T {t:?}"
    );
    assert_eq!(
        a.engine.collection_dropped_at(orders_id()).unwrap(),
        Some(t),
        "CLAIM (setup read): the drop's record stands on A"
    );

    for _ in 0..3 {
        fresh_pass(&a, node(0xAA)).await;
    }

    assert_eq!(
        invalidates(&keeper).len(),
        1,
        "CLAIM ({leg}): ONE `invalidate` is told in the window the shadow pass is held: {:?}",
        id_world_summary(&keeper, 0)
    );
    let (carrying, told) = id_world_applied_invalidate(&keeper, 0, leg);
    assert_the_invalidate(
        &told,
        "CollectionDropped",
        t.hlc,
        &id_world_point_of_body(&carrying),
        orders_id(),
        leg,
    );

    a.engine.reconcile_late_drops().unwrap();
    assert!(
        a.engine.get_collection("shop", "orders").unwrap().sweep_owed.is_none(),
        "premise (the row's marker): the release finished the pass: `sweep_owed` is cleared"
    );
    later();
    insert(&a, 9);
    let at = keeper.seen().len();
    for _ in 0..2 {
        fresh_pass(&a, node(0xAA)).await;
    }
    let after: Vec<Seen> = keeper.seen().into_iter().skip(at).collect();
    assert!(
        after.first().is_some_and(|s| s.status == 200 && ids_in(s) == vec!["9".to_string()])
            && invalidates_sent(&keeper).len() == 1,
        "CLAIM ({leg}, after the release): no second `invalidate`: the next body is document 9's, applied, and none \
         is sent again: {:?}",
        id_world_summary(&keeper, at)
    );
}

// -- WH-42 (a), (b): "then the `invalidate`" ------------------------------------------------------------------------------

/// Each `invalidate` WH-42's world sent, with the `<point>` the test computes for its body (keeping: of its `from`;
/// tokenless: of the stored union as it stood before the pass that sent it) and the status it was answered.
type IdWorldSent = Vec<(Value, String, u16)>;

/// WH-42's tail: after w1 and w2 go bare (`assert_wh42`, which passes at 0f94b262 and comes first), THEN ONE
/// `invalidate`, `CollectionDropped`, `clusterTime` T, with the `invalidate` id. Hold (a): w1 and w2, the wanted
/// entries at or below T, were written on the delivering member itself before any pass (the world's own premise). RED
/// at 0f94b262 at "then ONE `invalidate`": nothing sends a drop's `invalidate` there.
fn id_world_wh42_then_the_invalidate(
    leg: &str,
    applied: &[Value],
    t: Hlc,
    sent: &[(Value, String, u16)],
) {
    let at: Vec<usize> = applied
        .iter()
        .enumerate()
        .filter(|(_, e)| e["operationType"] == "invalidate")
        .map(|(i, _)| i)
        .collect();
    assert_eq!(at.len(), 1, "CLAIM ({leg}): then ONE `invalidate` is applied: {applied:#?}");
    assert!(
        at[0] == 2 && applied.len() == 3,
        "CLAIM ({leg}): w1, w2, then the `invalidate`: {applied:#?}"
    );
    let (_, point, _) = sent.iter().find(|(_, _, status)| *status == 200).unwrap_or_else(|| {
        panic!("CLAIM ({leg}): the `invalidate` applied was sent and accepted: {sent:?}")
    });
    assert_the_invalidate(&applied[at[0]], "CollectionDropped", t, point, orders_id(), leg);
}

// -- WH-21's told-resend leg --------------------------------------------------------------------------------------------

/// WH-21, the told-resend leg (it must catch `told` taken from the records over the token). A keeping receiver applies
/// document 1 (t1). Then `shop.orders` is dropped and made again, and document 3 is written in the new life; the member
/// tells the drop (the receiver applies its `invalidate`, and holds the `to` after it). The keeper is then restored to
/// t1, holding what it applied up to it, and document 4 is written (so the member sends, and is refused `412` naming
/// t1). CLAIMS: (first) the drop's `invalidate` is sent and applied once, with `CollectionDropped`, `clusterTime` T and
/// the `invalidate` id; the receiver then holds a token after it; (the leg) the `invalidate` is sent AGAIN to the
/// restored receiver, whose token holds no `told`, and applied once, with the same reason, T and the `invalidate` id
/// for the `from` it is sent from; then delivery resumes from it: 3 and 4 are applied after it. At 0f94b262: after the
/// drop and the remake, t1 is below the floor, so the pass is refused `BelowTheFloor` and sends ONE `EventsNotRetained`
/// read-again. RED at the first: "the `invalidate`'s reason is CollectionDropped".
#[tokio::test]
async fn a_restored_receiver_naming_a_token_from_before_a_drop_is_sent_the_invalidate_again() {
    let leg = "WH-21, told-resend";
    let dir = tempfile::tempdir().unwrap();
    let state = state_for(&dir);
    let keeper = Arc::new(Keeper::default());
    let addr = serve(Arc::clone(&keeper)).await;
    register_keeping(&state, "wh3_wh21", &format!("http://{addr}/hook"));
    insert(&state, 1);
    fresh_pass(&state, node(0xAA)).await;
    let t1 = keeper
        .held()
        .expect("CLAIM (setup read): the first delivery was accepted and left a token (t1)");
    let at_t1 = keeper.applied.lock().len();
    later();
    let t = drop_orders(&state);
    later();
    orders(&state);
    insert(&state, 3);
    for _ in 0..3 {
        fresh_pass(&state, node(0xAA)).await;
    }

    assert_eq!(
        invalidates(&keeper).len(),
        1,
        "CLAIM ({leg}, first): the drop's `invalidate` is sent and applied, once: {:?}",
        id_world_summary(&keeper, 0)
    );
    let (carrying, first) = id_world_applied_invalidate(&keeper, 0, leg);
    assert_the_invalidate(
        &first,
        "CollectionDropped",
        t.hlc,
        &id_world_point_of_body(&carrying),
        orders_id(),
        &format!("{leg}, first"),
    );
    assert!(
        keeper.held().is_some_and(|told| told != t1),
        "CLAIM ({leg}, first): told: the receiver holds the `to` after the event, not t1"
    );

    keeper.restore(Some(t1.clone()), at_t1);
    let at = keeper.seen().len();
    later();
    insert(&state, 4);
    for _ in 0..3 {
        fresh_pass(&state, node(0xAA)).await;
    }

    assert_eq!(
        invalidates(&keeper).len(),
        1,
        "CLAIM ({leg}): the `invalidate` is sent again to the receiver restored to t1, and applied once: {:?}",
        id_world_summary(&keeper, at)
    );
    let (carrying, again) = id_world_applied_invalidate(&keeper, at, leg);
    assert_the_invalidate(
        &again,
        "CollectionDropped",
        t.hlc,
        &id_world_point_of_body(&carrying),
        orders_id(),
        leg,
    );
    let order = order_of(&keeper);
    let told = position_of(&order, "inv", leg);
    assert!(
        told < position_of(&order, "3", leg) && told < position_of(&order, "4", leg),
        "CLAIM ({leg}): then delivery resumes from it: 3 and 4 are applied after it: {order:?}"
    );
}

// -- A read-again waits for the backoff ---------------------------------------------------------------------------------
//
// A request that gets no answer is a failed delivery, and the subscription waits out its backoff before it is dialled
// again. A read-again is a request like any other, so it waits too: a dead endpoint must not be dialled on every pass
// because what is owed to it is a read-again and not a change. Each row passes TWICE with ONE `Backoff`, then once with
// a fresh one.

/// A member caught up at its cap, holding a drop's `invalidate` back for a change it holds above the cap, whose receiver
/// holds NO token and is known to hold none. [`caught_up_world`] with a held change; the member passes once and sends
/// nothing (the drop waits for the held change); the receiver forgets its token; a fourth member takes the member's own
/// entries and passes under a retention of 0, so that its empty delivery from the receiver's token is refused `412`
/// naming `none`; the member takes that member's progress records by a one-collection page. Answers the world, which is
/// one step short of the pass that sends the read-again: the member is caught up, and the records say the receiver holds
/// none.
async fn a_caught_up_member_whose_receiver_holds_no_token(id: &str, leg: &str) -> CaughtUpWorld {
    let w = caught_up_world(id, leg, true).await;
    let (_, f) = w.held.clone().expect("premise: the world holds g");
    let o = f.stamp.origin();
    let witnessed = w.a.engine.witnessed_vector().unwrap();
    let at = w.keeper.seen().len();
    fresh_pass(&w.a, node(0xAA)).await;
    assert!(
        w.keeper.seen().len() == at,
        "CLAIM ({leg}, setup read): A's first pass, caught up at its cap, sent no request: {:?}",
        drop_world_sent_since(&w.keeper, at)
    );

    let t2 = w.keeper.held().unwrap_or_default();
    w.keeper.forget();
    let dk = tempfile::tempdir().unwrap();
    let k = state_for(&dk);
    k.engine.apply_batch(&own_entries(&w.a.engine)).unwrap();
    later();
    let at = w.keeper.seen().len();
    let retention_of_zero = dispatch::Limits {
        oplog_retention: std::time::Duration::ZERO,
        ..dispatch::Limits::default()
    };
    pass_under(&k, node(0xDD), retention_of_zero).await;
    assert!(
        w.keeper.seen().get(at).is_some_and(|s| s.status == 412
            && s.token.as_deref() == Some("none")
            && from_of(s) == Some(t2.as_str())
            && events_of(s).is_empty()),
        "CLAIM ({leg}, setup read): K's empty delivery from T2 is refused `412` naming `none`: {:?}",
        drop_world_sent_since(&w.keeper, at)
    );
    let progress = k.engine.get_collection("__kimmy", "__webhook_progress").unwrap();
    by_pages(&w.a.engine, &k.engine, progress.id);
    let on_a = w.a.engine.get_collection("__kimmy", "__webhook_progress").unwrap();
    let record = kimmy_core::DocId::String(format!("{id}:{}", k.engine.node_id()));
    let heard = w.a.engine.get(&on_a, &record).unwrap();
    assert!(
        heard.as_ref().is_some_and(|r| {
            r.get_str("holds").is_ok_and(str::is_empty)
                && r.get_str("place").is_ok_and(|place| place == t2)
        }),
        "CLAIM ({leg}, setup read): A holds K's record: the receiver holds none, and the place is T2: {heard:?}"
    );
    assert!(
        w.a.engine.witnessed_vector().unwrap() == witnessed && witnessed.get(o) < f.stamp.hlc,
        "CLAIM ({leg}, setup read): A's witnessed vector is as it was, so A is still caught up at its cap, and g is \
         above it: {witnessed:?}, g {:?}",
        f.stamp
    );
    w
}

/// The three passes every backoff row ends in. `first` is the pass that was met by `Silent`, `second` the next one made
/// with the SAME `Backoff`. CLAIMS: the second sends nothing and counts the subscription as skipped for its backoff; a
/// pass with a fresh `Backoff` sends the read-again again (the sender does not forget it) and the receiver applies it.
/// Answers nothing. PREMISE (reads the clock alone): `began` is the time taken before the first pass, and less than 4 s
/// has gone by when the second pass has run. One failure puts the subscription in backoff for `BACKOFF_MIN` doubled,
/// 4 s, and a second pass made after that would send the read-again with no fault in the sender. Every other assert
/// here is a CLAIM that reads what was sent.
async fn the_read_again_waits_out_its_backoff(
    state: &kimmy_api::SharedState,
    me: NodeId,
    keeper: &Keeper,
    backoff: &mut dispatch::Backoff,
    at: usize,
    began: std::time::Instant,
    leg: &str,
) {
    // The pass that waits writes nothing. Before the fix it never wrote; on the right build the first pass records a
    // boundary before it sends, so a plant that records ahead of the backoff check writes again here.
    let newest_before = own_entries(&state.engine).into_iter().map(|e| e.stamp).max();
    let second = pass(state, me, backoff).await;
    let went = began.elapsed();
    assert!(
        went < std::time::Duration::from_secs(4),
        "premise ({leg}): the second pass reached the backoff check within 4 s of the failure, but {went:?} went by: \
         the machine was too slow for this row, so the backoff may have run out; run it again"
    );
    assert!(
        keeper.seen().len() == at + 1,
        "CLAIM ({leg}, the backoff): the second pass, made while the failure stands in the backoff, sends nothing: {:?}",
        drop_world_sent_since(keeper, at)
    );
    assert_eq!(
        second.skipped_backoff, 1,
        "CLAIM ({leg}, the backoff, counted): and it counts the subscription as skipped for its backoff: {second:?}"
    );
    assert_eq!(
        own_entries(&state.engine).into_iter().map(|e| e.stamp).max(),
        newest_before,
        "CLAIM ({leg}, the wait writes nothing): the member's newest entry of its own is the same before and after \
         the pass that waits"
    );
    fresh_pass(state, me).await;
    let sent = drop_world_sent_since(keeper, at + 1);
    assert!(
        sent.len() == 1
            && sent[0].0 == 200
            && sent[0].1.len() == 1
            && sent[0].1[0]["operationType"] == "invalidate"
            && invalidates_applied(keeper) == 1,
        "CLAIM ({leg}, sent again): a pass with a fresh `Backoff` sends the read-again again, and the receiver applies \
         it: {sent:?}"
    );
}

/// The lost read-again of a member CAUGHT UP at its cap (the pass that finds nothing to read and a receiver that holds
/// none). [`a_caught_up_member_whose_receiver_holds_no_token`]. The receiver answers the member's read-again with
/// nothing (a request that is never answered, as a down endpoint's is), and the member passes twice with ONE `Backoff`.
/// CLAIM (setup read): the first pass sends ONE request, from empty, carrying ONE `invalidate`, `StateApplied`, alone,
/// which gets no answer and is counted as a failed delivery. CLAIM (WH-14a, the backoff): the second pass sends
/// NOTHING and counts one subscription skipped for its backoff; CLAIM (WH-14a, sent again): a pass with a fresh
/// `Backoff` sends the read-again and the receiver applies it. RED on the current dispatcher at the first of those: the
/// lost read-again is planned ahead of the backoff check, so the dead endpoint is dialled again at once.
#[tokio::test]
async fn a_read_again_owed_to_a_receiver_holding_no_token_waits_for_the_backoff_of_a_caught_up_member()
 {
    let leg = "WH-14a";
    let id = "wh4a_14a";
    let w = a_caught_up_member_whose_receiver_holds_no_token(id, leg).await;
    w.keeper.script.lock().push_back(Answer::Silent);
    let mut backoff = dispatch::Backoff::default();
    let at = w.keeper.seen().len();
    let began = std::time::Instant::now();

    let first = pass(&w.a, node(0xAA), &mut backoff).await; // no answer

    let sent = drop_world_sent_since(&w.keeper, at);
    assert!(
        sent.len() == 1
            && sent[0].0 == 0
            && sent[0].1.len() == 1
            && sent[0].1[0]["operationType"] == "invalidate"
            && sent[0].1[0]["reason"] == "StateApplied"
            && w.keeper.seen().get(at).is_some_and(|s| from_of(s) == Some("")),
        "CLAIM ({leg}, setup read): the first pass sends the read-again, ONE `invalidate`, StateApplied, alone, from \
         empty, and it gets no answer: {sent:?}"
    );
    assert_eq!(
        first.failed, 1,
        "CLAIM ({leg}, setup read): the unanswered read-again is counted as a failed delivery: {first:?}"
    );

    // PLANTED BY HAND: on the right build the first pass records a boundary before it sends, and that record is an
    // entry of A's own that A's place lacks, so A would no longer be caught up at the second pass, and the ordinary
    // backoff check, further on, would skip it: the plant "the wait at the caught-up arm left out" would never be
    // reached. So M's progress record is written again by hand, its coverage of T2 raised at A's origin to A's newest
    // entry of its own, and A takes it by a one-collection page, which grants nothing. M cannot do it with a pass: it
    // would take A's record, believe the receiver holds none, and send a read-again itself. M is opened again over its
    // directory (it was closed when the world was made).
    let m = state_for(&w._dirs.2);
    let a_origin = w.a.engine.origin();
    let newest = own_entries(&w.a.engine)
        .into_iter()
        .map(|e| e.stamp)
        .max()
        .expect("premise: A's log is not empty");
    let progress = m.engine.get_collection("__kimmy", "__webhook_progress").unwrap();
    let key = kimmy_core::DocId::String(format!("{id}:{}", m.engine.node_id()));
    let mut record = m
        .engine
        .get(&progress, &key)
        .unwrap()
        .expect("CLAIM (setup read): M's progress record stands, with its coverage");
    let mut coverage = record
        .get_document("coverage")
        .cloned()
        .expect("CLAIM (setup read): M's record holds a coverage");
    let mut through = coverage.get_document("through").cloned().unwrap_or_default();
    through.insert(
        a_origin.to_string(),
        bson::Binary {
            subtype: bson::spec::BinarySubtype::Generic,
            bytes: newest.hlc.to_bytes().to_vec(),
        },
    );
    coverage.insert("through", through);
    record.insert("coverage", coverage);
    m.engine.replace(&progress, &key, record, false).unwrap();
    by_pages(&w.a.engine, &m.engine, progress.id);
    let mut places = Vec::new();
    let on_a = w.a.engine.get_collection("__kimmy", "__webhook_progress").unwrap();
    w.a.engine
        .for_each_doc(&on_a, WalkScope::Background, |_, document| {
            if document.get_str("_id").is_ok_and(|key| key.starts_with(&format!("{id}:")))
                && document.get_str("holds").is_ok_and(str::is_empty)
                && let Ok(place) = document.get_str("place")
                && !place.is_empty()
            {
                places.push(place.to_string());
            }
            Ok(true)
        })
        .unwrap();
    let mut joined = places.first().map(|t2| delivered_of(t2)).unwrap_or_default();
    let (_, through) = coverage_in(&w.a.engine, id, &m.engine.node_id().to_string())
        .expect("CLAIM (setup read): A holds M's record again, with its coverage");
    joined.merge(&through);
    let witnessed = w.a.engine.witnessed_vector().unwrap();
    assert!(
        joined.meet(&witnessed).behind(&witnessed).is_none(),
        "CLAIM ({leg}, setup read): T2 joined with M's coverage covers A's witnessed vector, so A's second pass is \
         caught up at its cap: joined {joined:?}, witnessed {witnessed:?}"
    );

    the_read_again_waits_out_its_backoff(&w.a, node(0xAA), &w.keeper, &mut backoff, at, began, leg)
        .await;
}

/// A token another member issued, which the member that takes over refuses because retention has collected past it
/// there: X delivers document 1 to a keeping receiver (the receiver holds X's token), Y takes everything X holds, X writes
/// document 2 and Y takes it, and a retention pass on Y removes everything but 2 (X is passed no more, so a pass on X
/// would change nothing here). Y's records name X's token, so Y's first pass refuses it as collected and plans to tell
/// the receiver to read again. Answers the directories, X, Y, the receiver and X's token.
async fn a_token_the_taking_member_has_collected_past(
    id: &str,
    leg: &str,
) -> (Vec<tempfile::TempDir>, kimmy_api::SharedState, kimmy_api::SharedState, Arc<Keeper>, String) {
    let dirs: Vec<_> = (0..2).map(|_| tempfile::tempdir().unwrap()).collect();
    let (x, y) = (state_for(&dirs[0]), state_for(&dirs[1]));
    let keeper = Arc::new(Keeper::default());
    let addr = serve(Arc::clone(&keeper)).await;
    register_keeping(&x, id, &format!("http://{addr}/hook"));
    insert(&x, 1);
    fresh_pass(&x, node(0xAA)).await;
    let t_x =
        keeper.held().expect("CLAIM (setup read): X delivers 1, and the receiver holds X's token");
    replicate(&y, &x);
    later();
    insert(&x, 2);
    replicate(&y, &x);
    retention_now(&y);
    let xo = x.engine.origin();
    assert!(
        y.engine.oplog_collected().unwrap().get(xo) > delivered_of(&t_x).get(xo),
        "CLAIM ({leg}, setup read): retention has passed X's token on Y"
    );
    (dirs, x, y, keeper, t_x)
}

/// The read-again of a REFUSED token (the refusal's arm of the pass).
/// [`a_token_the_taking_member_has_collected_past`]. Y refuses X's token (retention has collected past it) and sends
/// the receiver a read-again from that token; the receiver answers with nothing, and Y passes twice with ONE `Backoff`.
/// CLAIM (setup read): the first pass sends ONE request, from X's token, carrying ONE `invalidate`,
/// `EventsNotRetained`, alone, which gets no answer. CLAIM (WH-14b, the backoff): the second pass sends NOTHING and
/// counts one subscription skipped for its backoff; CLAIM (WH-14b, sent again): a pass with a fresh `Backoff` sends the
/// read-again and the receiver applies it. RED on the current dispatcher at the first of those: a refused token's
/// read-again is planned ahead of the backoff check as well.
#[tokio::test]
async fn a_read_again_owed_for_a_refused_token_waits_for_the_backoff() {
    let leg = "WH-14b";
    let id = "wh4a_14b";
    let (_dirs, _x, y, keeper, t_x) = a_token_the_taking_member_has_collected_past(id, leg).await;
    keeper.script.lock().push_back(Answer::Silent);
    let mut backoff = dispatch::Backoff::default();
    let at = keeper.seen().len();
    let began = std::time::Instant::now();

    let first = pass(&y, node(0xBB), &mut backoff).await; // no answer

    let sent = drop_world_sent_since(&keeper, at);
    assert!(
        sent.len() == 1
            && sent[0].0 == 0
            && sent[0].1.len() == 1
            && is_read_again(&sent[0].1[0])
            && keeper.seen().get(at).is_some_and(|s| from_of(s) == Some(t_x.as_str())),
        "CLAIM ({leg}, setup read): the first pass sends the read-again, ONE `invalidate`, EventsNotRetained, alone, \
         from X's token, and it gets no answer: {sent:?}"
    );
    assert_eq!(
        first.failed, 1,
        "CLAIM ({leg}, setup read): the unanswered read-again is counted as a failed delivery: {first:?}"
    );
    the_read_again_waits_out_its_backoff(&y, node(0xBB), &keeper, &mut backoff, at, began, leg)
        .await;
}

// -- The stamp of a lost read-again ---------------------------------------------------------------------------------------
//
// A rewind is recognised by the STAMP of the token the receiver holds: a token whose stamp is above the rewind's target,
// up to what the rewind discarded, was issued over entries the rewind took away. A read-again leads the receiver to
// read under the member's cap, so its token must be stamped at the cap's top: stamped lower, a rewind that discards
// what the receiver read in between goes unseen, and the receiver keeps a write the cluster discarded.

/// More than a window (`BATCH * 4` = 256 entries) of another collection, twice over, so that the entry written after
/// them lies beyond the SECOND window.
const CUT_WINDOW_FILLER: i64 = 600;

/// The pass [`a_lost_read_again_then_a_rewind`] looks at, which says what the receiver holds before it.
#[derive(Clone, Copy, PartialEq)]
enum TheSend {
    /// A read-again alone, on an empty batch: the receiver forgot its token.
    ReadAgainAlone,
    /// A read-again leading a frame, with 2 behind it in ONE envelope: the receiver forgot its token.
    ReadAgainThenTwo,
    /// 2 alone, from the token the receiver holds: nothing was lost, and no read-again is sent.
    TwoAlone,
}

/// A lost read-again sent under a window that was cut short, then a rewind of what the receiver read in between.
/// `shop.orders` (a `document` collection), the progress collection and the subscription are made BEFORE the rewind's
/// target, as a rewind refuses across a schema change. The shared steps: document 1 is written; 600 entries of another
/// collection are written; the rewind's target is taken; document 7 is written above it. The receiver forgets its token
/// and the member sends it a read-again from empty, which the receiver applies; the read-again's `to` is below the target
/// at every origin (the member's place, cut short in the filler). Then a rewind to the target discards document 7, the
/// member reopens, and passes four times.
///
/// - `send` `ReadAgainAlone` (the empty batch): the first pass delivers 1 and its window stops in the filler; the
///   receiver forgets; a pass under a retention of 0 sends the empty delivery, refused `412` naming `none`; the next pass
///   reads the second window, all filler, finds nothing wanted, and sends the read-again alone.
/// - `send` `ReadAgainThenTwo` (the frame): document 1 is delivered at once, the receiver forgets, and the send of 2,
///   written before the filler, is refused `412` naming `none`; the next pass sends 2 behind the read-again in ONE
///   envelope, and its window is cut in the filler.
/// - `send` `TwoAlone` (an ordinary delivery): document 1 is delivered at once and the receiver KEEPS its token; 2 is
///   written before the filler; the pass sends 2 alone from that token, and its window is cut in the filler. No
///   read-again is sent at any point.
///
/// CLAIM (setup read): the read-again was applied, and its `to` is below the target at every origin; the rewound
/// member no longer holds 7. CLAIM (`leg`, after the rewind): the receiver applies ONE `invalidate`, `EventsNotRetained`,
/// because the rewind discarded what its read was under. For `TwoAlone`, in place of the read-again: CLAIM (setup read):
/// the pass sent 2 alone from the receiver's token and the receiver applied it. CLAIM (`leg`, after the rewind): the
/// receiver applies NO `EventsNotRetained`: the token of 2 is stamped at 2, which the rewind kept, not at the top of the
/// cap, which it discarded. It applies ONE `invalidate`, `StateApplied`, which tells of the rewind itself.
async fn a_lost_read_again_then_a_rewind(id: &str, leg: &str, send: TheSend) {
    let frame = send != TheSend::ReadAgainAlone;
    let lost = send != TheSend::TwoAlone;
    let dir = tempfile::tempdir().unwrap();
    let state = state_for(&dir);
    let keeper = Arc::new(Keeper::default());
    let addr = serve(Arc::clone(&keeper)).await;
    document_orders(&state);
    state.engine.create_system_collection("__kimmy", "__webhook_progress").unwrap();
    register_keeping(&state, id, &format!("http://{addr}/hook"));
    later();
    drop_world_insert(&state, 1);
    let mut t1 = None;
    if frame {
        fresh_pass(&state, node(0xAA)).await;
        assert_eq!(
            keeper.applied_ids(),
            vec!["1".to_string()],
            "CLAIM ({leg}, setup read): 1 is delivered"
        );
        t1 = keeper.held();
        if lost {
            keeper.forget();
        }
        later();
        drop_world_insert(&state, 2);
        if lost {
            let at = keeper.seen().len();
            fresh_pass(&state, node(0xAA)).await;
            assert!(
                keeper
                    .seen()
                    .get(at)
                    .is_some_and(|s| s.status == 412 && s.token.as_deref() == Some("none")),
                "CLAIM ({leg}, setup read): the send of 2 is refused `412` naming `none`: {:?}",
                id_world_summary(&keeper, at)
            );
        }
    }
    order_world_filler(&state, CUT_WINDOW_FILLER);
    later();
    let until = Hlc::new(kimmy_storage::physical_now_ms(), 0);
    later();
    let seven = drop_world_insert(&state, 7);
    assert!(seven.hlc > until, "premise: 7 is above the rewind's target");
    if !frame {
        fresh_pass(&state, node(0xAA)).await;
        assert_eq!(
            keeper.applied_ids(),
            vec!["1".to_string()],
            "CLAIM ({leg}, setup read): 1 is delivered, and the window stops in the filler"
        );
        keeper.forget();
        let at = keeper.seen().len();
        let retention_of_zero = dispatch::Limits {
            oplog_retention: std::time::Duration::ZERO,
            ..dispatch::Limits::default()
        };
        pass_under(&state, node(0xAA), retention_of_zero).await;
        assert!(
            keeper.seen().get(at).is_some_and(|s| s.status == 412
                && s.token.as_deref() == Some("none")
                && events_of(s).is_empty()),
            "CLAIM ({leg}, setup read): the empty delivery is refused `412` naming `none`: {:?}",
            id_world_summary(&keeper, at)
        );
    }
    let at = keeper.seen().len();
    fresh_pass(&state, node(0xAA)).await;

    let sent = keeper.seen().get(at).cloned().unwrap_or_else(|| {
        panic!("CLAIM ({leg}, setup read): the pass sends: {:?}", id_world_summary(&keeper, at))
    });
    let events = events_of(&sent);
    if lost {
        assert!(
            sent.status == 200
                && from_of(&sent) == Some("")
                && events.first().is_some_and(|e| {
                    e["operationType"] == "invalidate" && e["reason"] == "StateApplied"
                })
                && if frame {
                    events.len() == 2 && ids_in(&sent)[1] == "2"
                } else {
                    events.len() == 1
                },
            "CLAIM ({leg}, setup read): the pass sends the read-again, `StateApplied`, first{}, from empty, and the receiver \
             applies it: {:?}",
            if frame { ", then 2, in ONE envelope" } else { ", alone" },
            id_world_summary(&keeper, at)
        );
    } else {
        assert!(
            sent.status == 200
                && from_of(&sent) == t1.as_deref()
                && events.len() == 1
                && ids_in(&sent) == ["2"]
                && keeper.applied_ids() == ["1", "2"],
            "CLAIM ({leg}, setup read): the pass sends 2, alone, from the token the receiver holds, and the receiver \
             applies it: {:?}",
            id_world_summary(&keeper, at)
        );
    }
    let place = delivered_of(to_of(&sent).unwrap_or_default());
    assert!(
        place.iter().all(|(_, hlc)| hlc < until),
        "CLAIM ({leg}, setup read): the read-again's `to` is below the rewind's target at every origin: {place:?}, \
         target {until:?}"
    );

    let engine = Arc::clone(&state.engine);
    drop(state);
    let engine = Arc::try_unwrap(engine)
        .unwrap_or_else(|_| panic!("premise: nothing else holds the engine for the rewind"));
    let rewound = engine.rewind_to(until).unwrap();
    assert!(
        rewound.oplog_discarded >= 1,
        "CLAIM ({leg}, setup read): the rewind discarded 7: {rewound:?}"
    );
    engine.close().map_err(|e| format!("{e:?}")).unwrap();
    let state = state_for(&dir);
    assert!(
        !holds(&state.engine, 7),
        "CLAIM ({leg}, setup read): the rewound member no longer holds 7"
    );
    if !lost {
        assert_eq!(
            state.engine.oplog_collected_through().unwrap(),
            Hlc::ZERO,
            "CLAIM ({leg}, setup read): nothing is collected, so no refusal but a rewind's can tell the receiver to \
             read again"
        );
    }
    for _ in 0..4 {
        fresh_pass(&state, node(0xAA)).await;
    }

    if !lost {
        assert_eq!(
            read_agains_applied(&keeper),
            0,
            "CLAIM ({leg}, after the rewind): the receiver applies NO `invalidate`, `EventsNotRetained`: the token of 2 \
             is stamped at 2, which the rewind kept: {:?}",
            keeper.seen().iter().map(|s| (s.status, events_of(s))).collect::<Vec<_>>()
        );
        assert!(
            invalidates_applied(&keeper) == 1 && state_applied_applied(&keeper) == 1,
            "CLAIM ({leg}, after the rewind): the rewind itself is told, by ONE `invalidate`, `StateApplied`: {:?}",
            keeper.seen().iter().map(|s| (s.status, events_of(s))).collect::<Vec<_>>()
        );
        return;
    }
    assert_eq!(
        read_agains_applied(&keeper),
        1,
        "CLAIM ({leg}, after the rewind): the receiver applies ONE `invalidate`, `EventsNotRetained`: the rewind \
         discarded what its read was under: {:?}",
        keeper.seen().iter().map(|s| (s.status, events_of(s))).collect::<Vec<_>>()
    );
}

/// A lost read-again sent on an EMPTY batch (the window is cut short in the filler, so nothing in it is wanted), then a
/// rewind. See [`a_lost_read_again_then_a_rewind`]. RED on the current dispatcher at CLAIM (WH-35i, after the rewind):
/// that read-again's token is stamped at the top of the member's PLACE, which is below the target, so the rewind is not
/// seen and no `EventsNotRetained` is ever sent.
#[tokio::test]
async fn a_rewind_of_what_a_lost_read_again_on_an_empty_batch_was_read_under_tells_the_receiver_to_read_again()
 {
    a_lost_read_again_then_a_rewind("wh4a_35i", "WH-35i", TheSend::ReadAgainAlone).await;
}

/// A lost read-again sent as the FIRST EVENT OF A FRAME (a change is wanted, so it leads the batch), its window cut
/// short in the filler, then a rewind. See [`a_lost_read_again_then_a_rewind`]. RED on the current dispatcher at
/// CLAIM (WH-35j, after the rewind): the frame's token is stamped as a delivery's is, at its LAST EVENT (2), below the
/// target, so the rewind is not seen.
#[tokio::test]
async fn a_rewind_of_what_a_lost_read_again_in_a_frame_was_read_under_tells_the_receiver_to_read_again()
 {
    a_lost_read_again_then_a_rewind("wh4a_35j", "WH-35j", TheSend::ReadAgainThenTwo).await;
}

/// An ordinary delivery, stamped at its last event, then a rewind: the guard of the two rows above. See
/// [`a_lost_read_again_then_a_rewind`]. 1 is delivered and the receiver keeps its token; 2 is written, then the filler,
/// the rewind's target and 7; ONE pass sends 2 alone from that token (no read-again in the envelope), its window cut in
/// the filler; a rewind to the target discards 7. CLAIMS (WH-35k, after the rewind): the receiver applies no
/// `EventsNotRetained`, because 2's token is stamped at 2, below the target, which the rewind kept; and it applies ONE
/// `invalidate`, `StateApplied`, which tells of the rewind itself. The first CLAIM dies if every keeping frame is stamped
/// at the cap's top (7's stamp, which the rewind discards), as the rewind then judges the token of 2 rewound.
#[tokio::test]
async fn a_rewind_of_what_an_ordinary_delivery_never_showed_is_told_once_and_does_not_refuse_the_token()
 {
    a_lost_read_again_then_a_rewind("wh4a_35k", "WH-35k", TheSend::TwoAlone).await;
}

// -- A drop told once is told once, whatever the engine does after it --------------------------------------------------

/// Whether `shop.<collection>` on `e` holds document `id`.
fn holds_in(e: &Engine, collection: &str, id: i64) -> bool {
    e.get_collection("shop", collection)
        .ok()
        .and_then(|meta| e.get(&meta, &kimmy_core::DocId::Int64(id)).unwrap())
        .is_some()
}

/// A drop that was told: member A makes `shop.orders` (a `document` collection) with document 1, and, where `items` is
/// asked, `shop.items` (also `document`) with its document 1; M takes everything A holds; A delivers document 1 to a
/// keeping receiver; M drops `shop.orders` (T) and A applies the drop's entry, so its removal is complete; three passes.
/// CLAIM (setup read): the receiver applied ONE `invalidate`, `CollectionDropped`, whose `clusterTime` is T. Answers A, M,
/// the receiver, T, the drop's entry and the index of the request that carried the `invalidate`.
struct ToldDrop {
    _dirs: (tempfile::TempDir, tempfile::TempDir),
    a: kimmy_api::SharedState,
    m: kimmy_api::SharedState,
    keeper: Arc<Keeper>,
    t: kimmy_core::Stamp,
    drop_entry: kimmy_core::OplogEntry,
    told_at: usize,
}

async fn a_drop_that_was_told(id: &str, leg: &str, items: bool) -> ToldDrop {
    let (da, dm) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let (a, m) = (state_for(&da), state_for(&dm));
    document_orders(&a);
    insert(&a, 1);
    if items {
        let on_items = a
            .engine
            .create_collection_with_policy("shop", "items", kimmy_core::MergePolicy::Document, None)
            .unwrap();
        a.engine.insert(&on_items, doc! { "_id": 1_i64, "v": 1_i64 }).unwrap();
    }
    let keeper = keeping_receiver(&a, id, &[]).await;
    replicate(&m, &a);
    fresh_pass(&a, node(0xAA)).await;
    assert_eq!(
        keeper.applied_ids(),
        vec!["1".to_string()],
        "CLAIM ({leg}, setup read): document 1 is delivered"
    );
    later();
    let t = drop_orders(&m);
    let drop_entry = order_world_drop_entry(&m.engine);
    a.engine.apply_batch(std::slice::from_ref(&drop_entry)).unwrap();
    a.engine.finish_purges_now().unwrap();
    for _ in 0..3 {
        fresh_pass(&a, node(0xAA)).await;
    }
    assert_eq!(
        invalidates(&keeper).len(),
        1,
        "CLAIM ({leg}, setup read): ONE `invalidate` is applied: {:?}",
        order_world_requests(&keeper)
    );
    let (told_at, seen) = order_world_told(&keeper, 0)
        .unwrap_or_else(|| panic!("CLAIM ({leg}, setup read): the `invalidate` was sent"));
    order_world_assert_told(&seen, told_at, true, &[], t.hlc, orders_id(), leg);
    ToldDrop { _dirs: (da, dm), a, m, keeper, t, drop_entry, told_at }
}

/// The claims both sweep rows end in: after the passes, the name is made again and document 2 written (when `remake` is
/// asked: the row's own steps may already have made it). CLAIM: ONE `invalidate` was sent in all, and document 2 is the
/// next body after it.
async fn the_told_drop_is_not_told_again(world: &ToldDrop, remake: bool, leg: &str) {
    let a = &world.a;
    for _ in 0..3 {
        fresh_pass(a, node(0xAA)).await;
    }
    later();
    if remake {
        document_orders(a);
    }
    insert(a, 2);
    fresh_pass(a, node(0xAA)).await;
    fresh_pass(a, node(0xAA)).await;

    assert!(
        invalidates_sent(&world.keeper).len() == 1
            && drop_world_next_body_is(&world.keeper, world.told_at + 1, 2),
        "CLAIM ({leg}): nothing is told again: ONE `invalidate` in all, and document 2 is the next body after it: {:?}",
        order_world_requests(&world.keeper)
    );
}

/// A drop told, then the name made again and the drop's own entry arriving again (a start's reconcile, and a second apply
/// of the same entry), with a life standing over it. The standing life's floor is T and its sweep owes nothing, so the
/// arm for a drop older than the standing life calls the sweep and finds nothing to remove. CLAIM (setup read): the row
/// stands with floor T above a creation after T, and owes no sweep. CLAIM (WH-5c, the same collection): ONE `invalidate`
/// in all, and document 2 of the new life is the next body. GREEN: a sweep that runs after the tell, and finds nothing,
/// is not a new removal.
#[tokio::test]
async fn a_sweep_that_finds_nothing_owed_after_a_drop_was_told_does_not_tell_it_again() {
    let leg = "WH-5c, the same collection";
    let world = a_drop_that_was_told("wh4a_5c_same", leg, false).await;
    let a = &world.a;
    later();
    document_orders(a);
    let row = a.engine.get_collection("shop", "orders").expect("premise: the new row stands");
    assert!(
        row.created > world.t.hlc && row.incarnation_floor == Some(world.t.hlc),
        "premise: the name is made again above T, and its floor is T: created {:?}, floor {:?}",
        row.created,
        row.incarnation_floor
    );
    a.engine.reconcile_late_drops().unwrap();
    a.engine.apply_batch(std::slice::from_ref(&world.drop_entry)).unwrap();
    a.engine.finish_purges_now().unwrap();
    let row = a.engine.get_collection("shop", "orders").expect("premise: the new row stands");
    assert!(
        row.incarnation_floor == Some(world.t.hlc) && row.sweep_owed.is_none(),
        "CLAIM ({leg}, setup read): the row stands with floor T and owes no sweep: floor {:?}, owed {:?}",
        row.incarnation_floor,
        row.sweep_owed
    );

    the_told_drop_is_not_told_again(&world, false, leg).await;
}

/// A drop told, then a sweep that really removes records, of ANOTHER collection: a late drop over `shop.items`. M drops
/// `shop.items` (T_i); A, which has not heard it, writes document 2 of `items` above T_i; A takes the removal by a
/// one-collection page, so it reaches A's life late: re-dated above T_i, swept, its floor at T_i. CLAIM (setup read): the
/// sweep removed document 1 of `items` and kept document 2. CLAIM (WH-5c, another collection): ONE `invalidate` in all,
/// for `orders`, and document 2 of the new `orders` is the next body. GREEN: a sweep of a collection that was never told
/// is not a removal of this one.
#[tokio::test]
async fn a_sweep_that_removes_records_of_another_collection_does_not_tell_a_told_drop_again() {
    let leg = "WH-5c, another collection";
    let world = a_drop_that_was_told("wh4a_5c_other", leg, true).await;
    let (a, m) = (&world.a, &world.m);
    let items = kimmy_core::ids::CollectionId::derive("shop", "items");
    later();
    assert!(
        m.engine.drop_collection("shop", "items").unwrap(),
        "CLAIM ({leg}, setup read): the drop of `shop.items` answers that it dropped it"
    );
    m.engine.finish_purges_now().unwrap();
    let t_items = m
        .engine
        .collection_dropped_at(items)
        .unwrap()
        .expect("CLAIM (setup read): the drop's record of `shop.items` stands");
    later();
    let on_items = a.engine.get_collection("shop", "items").unwrap();
    a.engine.insert(&on_items, doc! { "_id": 2_i64, "v": 2_i64 }).unwrap();
    by_pages(&a.engine, &m.engine, items);
    a.engine.finish_purges_now().unwrap();
    let row = a.engine.get_collection("shop", "items").expect("premise: A's row of `items` stands");
    assert!(
        row.created > t_items.hlc && row.incarnation_floor == Some(t_items.hlc),
        "premise: the page's removal reached A's life late: created {:?}, floor {:?}",
        row.created,
        row.incarnation_floor
    );
    assert!(
        !holds_in(&a.engine, "items", 1) && holds_in(&a.engine, "items", 2),
        "CLAIM ({leg}, setup read): the sweep removed document 1 of `items` and kept document 2"
    );

    the_told_drop_is_not_told_again(&world, true, leg).await;
}

// -- An arrival of the ended life after the removal is never sent ------------------------------------------------------

/// A removal complete and the name made again, with nothing run since. W and B hold `shop.orders` (a `document`
/// collection) with document 1, which B delivers to a keeping receiver. Where `wrote_f` is asked, W writes document 5
/// (`f`), which B never takes, and B's clock is moved ahead so that W can be given T's own `Hlc` later. B drops
/// `shop.orders` (T) and its removal completes; the name is made again on B above T, so the new row's floor is T. CLAIM
/// (setup read): T is complete on B, and nothing at or below T is owed (document 1 was delivered). Answers the
/// directories, W, B, the receiver and T.
struct RemovedLife {
    _dirs: (tempfile::TempDir, tempfile::TempDir),
    w: kimmy_api::SharedState,
    b: kimmy_api::SharedState,
    keeper: Arc<Keeper>,
    t: kimmy_core::Stamp,
}

async fn a_removed_life_made_again(id: &str, leg: &str, wrote_f: bool) -> RemovedLife {
    let (dw, db) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let (w, b) = (state_for(&dw), state_for(&db));
    document_orders(&w);
    drop_world_insert(&w, 1);
    replicate(&b, &w);
    let keeper = keeping_receiver(&b, id, &[]).await;
    fresh_pass(&b, node(0xBB)).await;
    assert_eq!(
        keeper.applied_ids(),
        vec!["1".to_string()],
        "CLAIM ({leg}, setup read): B delivers document 1"
    );
    later();
    let f = wrote_f.then(|| drop_world_insert(&w, 5));
    let ahead = Hlc::new(kimmy_storage::physical_now_ms() + 5_000, 0);
    let one = stamp_of(&b.engine, kimmy_core::OpKind::Insert, 1);
    b.engine.advance_clock_past(&kimmy_core::Stamp { hlc: ahead, ..one });
    let (t, _) = drop_world_drop_on(&b);
    assert!(f.is_none_or(|f| f.hlc < t.hlc), "premise: f is stamped below T: {f:?}, T {t:?}");
    later();
    document_orders(&b);
    let row = b.engine.get_collection("shop", "orders").expect("premise: the new row stands");
    assert!(
        row.created > t.hlc && row.incarnation_floor == Some(t.hlc),
        "premise: the name is made again above T, and its floor is T: created {:?}, floor {:?}",
        row.created,
        row.incarnation_floor
    );
    assert!(
        matches!(
            b.engine.removal_time("shop", "orders"),
            Ok(kimmy_storage::RemovalTime::Complete(complete)) if complete == t.hlc
        ),
        "CLAIM ({leg}, setup read): T is complete on B, and is the drop's own stamp {t:?}"
    );
    RemovedLife { _dirs: (dw, db), w, b, keeper, t }
}

/// The claims both arrivals end in: B passes four times. CLAIMS: the receiver applies ONE `invalidate`,
/// `CollectionDropped`, after document 1 and with T and its id, and no body carries document `arrival`; no
/// `dropNoticeHeld` is listed. Then B pulls everything W holds (the entries of the ended life again, `arrival`'s among
/// them) and passes three times. CLAIMS: still document 1 and the one `invalidate`, nothing of the arrival; a later
/// insert into the new life is the next body. Last, CLAIM (the arrival was not applied): B holds no document `arrival`.
async fn the_arrival_is_never_sent(world: &RemovedLife, id: &str, leg: &str, arrival: i64) {
    let (b, keeper, t) = (&world.b, &world.keeper, world.t);
    let at = keeper.seen().len();
    for _ in 0..4 {
        fresh_pass(b, node(0xBB)).await;
    }

    let told = invalidates(keeper);
    assert_eq!(
        told.len(),
        1,
        "CLAIM ({leg}): the drop's ONE `invalidate` is applied: {:?}",
        drop_world_sent_since(keeper, at)
    );
    assert_the_invalidate(
        &told[0],
        "CollectionDropped",
        t.hlc,
        &drop_world_from_point(keeper),
        orders_id(),
        leg,
    );
    let order = order_of(keeper);
    assert!(
        order == order_world_order(&["1", "inv"]),
        "CLAIM ({leg}): document 1, then the `invalidate`, and no body carries document {arrival}: {order:?}"
    );
    let shown = listed(b, id);
    assert!(
        shown.get("dropNoticeHeld").is_none(),
        "CLAIM ({leg}): no `dropNoticeHeld` is listed: {shown}"
    );

    replicate(b, &world.w);
    for _ in 0..3 {
        fresh_pass(b, node(0xBB)).await;
    }
    let order = order_of(keeper);
    assert!(
        order == order_world_order(&["1", "inv"]) && invalidates_sent(keeper).len() == 1,
        "CLAIM ({leg}, after a pull): nothing of document {arrival} is sent, and nothing is told again: {order:?}"
    );
    later();
    drop_world_insert(b, 9);
    let after = keeper.seen().len();
    fresh_pass(b, node(0xBB)).await;
    assert!(
        drop_world_next_body_is(keeper, after, 9),
        "CLAIM ({leg}): a later insert into the new life is the next body: {:?}",
        drop_world_sent_since(keeper, after)
    );
    assert!(
        !holds(&b.engine, arrival),
        "CLAIM ({leg}, the arrival was not applied): B holds no document {arrival}"
    );
}

/// A page's row of a life the drop ended, arriving after the removal. The member W has not heard the drop and holds
/// document 5, stamped below T; B, whose removal is complete and which has made the name again, takes `shop.orders` from
/// W by a one-collection page. A row stamped at or below T is of the ended life: it is neither applied nor held, so the
/// drop's `invalidate` has nothing to wait for and the row is never sent. CLAIM (WH-70p): ONE `invalidate`,
/// `CollectionDropped`, and no body carries document 5, then or after a later pull. GREEN.
#[tokio::test]
async fn a_pages_row_of_the_ended_life_arriving_after_the_removal_is_never_sent() {
    let leg = "WH-70p";
    let id = "wh4a_70p";
    let world = a_removed_life_made_again(id, leg, true).await;
    by_pages(&world.b.engine, &world.w.engine, orders_id());
    the_arrival_is_never_sent(&world, id, leg, 5).await;
}

/// A write at T's own `Hlc` from another node, arriving after the removal. W's clock is moved to just below T and it
/// writes document 6, stamped at T's `Hlc` by W's origin; B, whose removal is complete and which has made the name
/// again, takes that entry as a peer's. The comparison with T is by `Hlc` alone and a tie goes to the drop, so the entry
/// is history: not applied, not sent, not waited for. CLAIM (WH-70z): ONE `invalidate`, `CollectionDropped`, and no body
/// carries document 6, then or after a later pull. GREEN.
#[tokio::test]
async fn a_write_at_the_drops_own_time_from_another_node_arriving_after_the_removal_is_never_sent()
{
    let leg = "WH-70z";
    let id = "wh4a_70z";
    let world = a_removed_life_made_again(id, leg, false).await;
    let t = world.t;
    world.w.engine.advance_clock_past(&kimmy_core::Stamp { hlc: t.hlc.predecessor(), ..t });
    let tie = drop_world_insert(&world.w, 6);
    assert!(
        tie.hlc == t.hlc && tie.node != t.node,
        "CLAIM ({leg}, setup read): the write is stamped at T's own `Hlc` by another node: {tie:?}, T {t:?}"
    );
    world.b.engine.apply_batch(&the_insert(&world.w.engine, 6)).unwrap();
    the_arrival_is_never_sent(&world, id, leg, 6).await;
}

// -- A `field` row held as state, then the drop ------------------------------------------------------------------------

/// A page's row of a `field` collection, then the drop above it. W makes `shop.orders` (`field`) with document 1; B
/// takes it by entries and delivers it to a receiver (keeping, so B's own token, or with no token). W writes document 5
/// (`f`); B takes the collection by a one-collection page, so it holds f as STATE: no entry and no held mark, and its
/// `state_held` at W's origin is f's. W drops `shop.orders` (T, above f) and B takes the drop by a page, so its removal
/// completes and sweeps f's row; `state_held` stays, as it only rises. CLAIM (setup read): B holds no row of
/// `shop.orders`, the drop's record stands at T, and f's stamp is below T. Answers the directories, W, B, the receiver,
/// T and f's stamp.
struct FieldHeldThenDropped {
    _dirs: (tempfile::TempDir, tempfile::TempDir),
    w: kimmy_api::SharedState,
    b: kimmy_api::SharedState,
    keeper: Arc<Keeper>,
    t: kimmy_core::Stamp,
}

async fn a_field_row_held_as_state_then_dropped(
    id: &str,
    leg: &str,
    keeping: bool,
) -> FieldHeldThenDropped {
    let (dw, db) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let (w, b) = (state_for(&dw), state_for(&db));
    let on_w = field_orders(&w);
    w.engine.insert(&on_w, doc! { "_id": 1_i64, "n": 1_i64 }).unwrap();
    replicate(&b, &w);
    let keeper = if keeping {
        keeping_receiver(&b, id, &[]).await
    } else {
        tokenless_receiver(&b, id, &[]).await
    };
    fresh_pass(&b, node(0xBB)).await;
    assert_eq!(
        keeper.applied_ids(),
        vec!["1".to_string()],
        "CLAIM ({leg}, setup read): B delivers document 1"
    );
    later();
    w.engine.insert(&on_w, doc! { "_id": 5_i64, "n": 5_i64 }).unwrap();
    let f = stamp_of(&w.engine, kimmy_core::OpKind::Insert, 5);
    by_pages(&b.engine, &w.engine, orders_id());
    assert!(
        b.engine.state_held().unwrap().get(f.origin()) >= f.hlc
            && b.engine.oplog_entry(&f).unwrap().is_none(),
        "premise (`state_held`): B holds W's write as state, from the page, with no entry of it in its log"
    );
    later();
    let t = drop_orders(&w);
    by_pages(&b.engine, &w.engine, orders_id());
    b.engine.finish_purges_now().unwrap();
    assert!(
        b.engine.get_collection("shop", "orders").is_err()
            && b.engine.collection_dropped_at(orders_id()).unwrap() == Some(t)
            && f.hlc < t.hlc,
        "CLAIM ({leg}, setup read): B holds no row of `shop.orders`, the drop's record at T, and f is below T: f {f:?}, \
         T {t:?}"
    );
    FieldHeldThenDropped { _dirs: (dw, db), w, b, keeper, t }
}

/// What the drop's event pays in this world, for a receiver with no token: B's `state_held` is f at W's origin and nothing
/// else, and the receiver stands below f and was told of nothing, so the one top {W: f} is owed. No row of `shop.orders`
/// stands on B, so no mark is. PREMISE: `state_held` on B is exactly that top. CLAIM (setup read): the stored union at
/// W's origin is below f.
fn the_top_the_drops_event_pays(
    world: &FieldHeldThenDropped,
    id: &str,
    leg: &str,
) -> kimmy_core::VersionVector {
    let f = stamp_of(&world.w.engine, kimmy_core::OpKind::Insert, 5);
    let mut top = kimmy_core::VersionVector::new();
    top.insert(f.origin(), f.hlc);
    let held = world.b.engine.state_held().unwrap();
    assert_eq!(held, top, "premise ({leg}, `state_held`): B holds f as state, and nothing else");
    let union = stored_union(&world.b.engine, id);
    assert!(
        union.get(f.origin()) < f.hlc,
        "CLAIM ({leg}, setup read): the stored union at W's origin is below f: {union:?}, f {f:?}"
    );
    top
}

/// `<point>` of an `invalidate` that pays `tops` and no mark, for a receiver with no token: the BSON bytes of the stored
/// union, as [`point_of_union`] hashes them, then those of `{ held: tops }`, with the tops written as the union is.
fn point_of_union_and_tops(
    union: &kimmy_core::VersionVector,
    tops: &kimmy_core::VersionVector,
) -> String {
    let written = |vector: &kimmy_core::VersionVector| {
        let mut document = bson::Document::new();
        for (origin, hlc) in vector.iter() {
            document.insert(
                origin.to_string(),
                bson::Binary {
                    subtype: bson::spec::BinarySubtype::Generic,
                    bytes: hlc.to_bytes().to_vec(),
                },
            );
        }
        document
    };
    let mut bytes = bson::serialize_to_vec(&written(union)).unwrap();
    bytes.extend(bson::serialize_to_vec(&doc! { "held": written(tops) }).unwrap());
    hex16(&bytes)
}

/// The claims both receivers end in. B passes four times. CLAIMS: the receiver applies ONE `invalidate`,
/// `CollectionDropped`, with T and its id, and nothing else of the ended life: the bodies are document 1 and then it
/// (no read-again for the state B holds, and no body carries document 5). The id's `<point>` is of `from` for a receiver
/// that keeps a token; with no token it is of the stored union and the top the event pays
/// ([`the_top_the_drops_event_pays`]). Then B pulls what W holds, the entry of f among it, and passes three times.
/// CLAIMS: nothing more of the ended life, and nothing is told again. The name is made again on B and a later insert is
/// the next body.
async fn the_field_row_is_never_sent(
    world: &FieldHeldThenDropped,
    id: &str,
    leg: &str,
    keeping: bool,
) {
    let (b, keeper, t) = (&world.b, &world.keeper, world.t);
    let paid = (!keeping).then(|| the_top_the_drops_event_pays(world, id, leg));
    let log = order_world_passes(b, node(0xBB), dispatch::Limits::default(), id, keeper, 4).await;

    let order = order_of(keeper);
    assert!(
        invalidates(keeper).len() == 1 && order == order_world_order(&["1", "inv"]),
        "CLAIM ({leg}): document 1, then ONE `invalidate`, and nothing else of the ended life: {order:?} {:?}",
        order_world_requests(keeper)
    );
    let (at, seen) = order_world_told(keeper, 0)
        .unwrap_or_else(|| panic!("CLAIM ({leg}): the `invalidate` was sent: {order:?}"));
    match &paid {
        None => order_world_assert_told(&seen, at, keeping, &log, t.hlc, orders_id(), leg),
        Some(tops) => {
            let told = invalidates_in(&events_of(&seen));
            assert_eq!(
                told.len(),
                1,
                "CLAIM ({leg}): the request carries ONE `invalidate`: {}",
                seen.body
            );
            assert_the_invalidate(
                &told[0],
                "CollectionDropped",
                t.hlc,
                &point_of_union_and_tops(&order_world_union_at(&log, at), tops),
                orders_id(),
                leg,
            );
        }
    }

    replicate(b, &world.w);
    for _ in 0..3 {
        fresh_pass(b, node(0xBB)).await;
    }
    let order = order_of(keeper);
    assert!(
        order == order_world_order(&["1", "inv"]) && invalidates_sent(keeper).len() == 1,
        "CLAIM ({leg}, after a pull): nothing more of the ended life is sent, and nothing is told again: {order:?} {:?}",
        order_world_requests(keeper)
    );
    later();
    let on_b = field_orders(b);
    b.engine.insert(&on_b, doc! { "_id": 9_i64, "n": 9_i64 }).unwrap();
    let after = keeper.seen().len();
    fresh_pass(b, node(0xBB)).await;
    assert!(
        drop_world_next_body_is(keeper, after, 9),
        "CLAIM ({leg}): a later insert into the name made again is the next body: {:?}",
        drop_world_sent_since(keeper, after)
    );
}

/// A `field` row held as state and then dropped, a receiver with NO token. See [`a_field_row_held_as_state_then_dropped`].
/// The receiver was never told of f, which B holds as state, so the drop's event pays it: the drop is told alone, with an
/// id that covers the stored union and that top. f's entry, when it arrives, is history. CLAIM (WH-71t): ONE
/// `invalidate`, `CollectionDropped`, with T and that id, and nothing of the ended life after it. RED before the fix at
/// "carries the `invalidate` id": the point is then of the stored union alone. Plant: the drop's event hashes nothing of
/// what it pays.
#[tokio::test]
async fn a_field_row_held_as_state_then_dropped_is_told_as_a_drop_alone_to_a_receiver_with_no_token()
 {
    let leg = "WH-71t";
    let id = "wh4a_71t";
    let world = a_field_row_held_as_state_then_dropped(id, leg, false).await;
    the_field_row_is_never_sent(&world, id, leg, false).await;
}

/// A `field` row held as state and then dropped, a receiver holding B's OWN token. See
/// [`a_field_row_held_as_state_then_dropped`]. A member's own token is never refused for a span, so the drop is told
/// alone. CLAIM (WH-71o): ONE `invalidate`, `CollectionDropped`, and nothing of the ended life after it. GREEN.
#[tokio::test]
async fn a_field_row_held_as_state_then_dropped_is_told_as_a_drop_alone_to_a_receiver_holding_the_members_own_token()
 {
    let leg = "WH-71o";
    let id = "wh4a_71o";
    let world = a_field_row_held_as_state_then_dropped(id, leg, true).await;
    the_field_row_is_never_sent(&world, id, leg, true).await;
}

// -- State held above the place, part 1: a write the member's vector claimed and its log lacked (WH-54), the drop's ----
// -- backlog (WH-4-DB), the lost read-again's frame (4.9), the `field` span (WH-10) and ordinary replication (WH-54h) --
//
// The cure for these rows tells a receiver to read again (an `invalidate`, `StateApplied`) where something changed what a
// read of the collection returns and no change of the receiver's own place can carry it, and, after any read-again, it
// does not send a change for a document the member already holds a newer version of. Every row claims what the receiver
// is SENT or applies; a `premise` reads the test's own steps and what storage answers to them. Nothing here names a field
// or a function the fix adds: the notice is told by the `invalidate` the receiver applies, and the times it rests on
// are read where storage already shows them (`state_held`, the row's `mark.applied`, the token's `endedThrough`).

/// How many `invalidate` events, reason `StateApplied`, the receiver applied.
fn state_applied_applied(keeper: &Keeper) -> usize {
    invalidates(keeper).iter().filter(|e| e["reason"] == "StateApplied").count()
}

/// The entry stamped `stamp` in `of`'s log, whole.
fn entry_stamped(of: &Engine, stamp: kimmy_core::Stamp) -> kimmy_core::OplogEntry {
    everything(of)
        .into_iter()
        .find(|e| e.stamp == stamp)
        .unwrap_or_else(|| panic!("premise: the log holds the entry stamped {stamp:?}"))
}

/// The time of the last state applied to `shop.orders` on `state` with no arrival of its own: its row's mark.
fn orders_applied_mark(state: &kimmy_api::SharedState) -> Option<Hlc> {
    state
        .engine
        .get_collection("shop", "orders")
        .expect("premise: `shop.orders` stands")
        .mark
        .applied
}

/// What the receiver's place covers, as the member keeps it: the delivered vector of the token a receiver that keeps
/// one holds, or the stored union of the progress records of a receiver with none.
fn the_place_of(
    state: &kimmy_api::SharedState,
    id: &str,
    keeper: &Keeper,
    keeping: bool,
) -> kimmy_core::VersionVector {
    if keeping {
        keeper.held().map(|token| delivered_of(&token)).unwrap_or_default()
    } else {
        stored_union(&state.engine, id)
    }
}

/// The removal time the receiver was told of, read where the member keeps it: the token's `endedThrough` for a receiver
/// that keeps one, and the stored progress records' for one with none (`None` where no removal was told).
fn ended_through_of_the_receiver(
    state: &kimmy_api::SharedState,
    id: &str,
    keeper: &Keeper,
    keeping: bool,
) -> Option<Hlc> {
    if keeping {
        let token = keeper.held()?;
        return read_token(&token)?.issued?.ended_through;
    }
    let meta = state.engine.get_collection("__kimmy", dispatch::PROGRESS_COLLECTION).ok()?;
    let prefix = format!("{id}:");
    let mut told = None;
    state
        .engine
        .for_each_doc(&meta, WalkScope::Background, |_, document| {
            if document.get_str("_id").is_ok_and(|key| key.starts_with(&prefix))
                && let Some(bson::Bson::Binary(raw)) = document.get("endedThrough")
                && let Ok(bytes) = raw.bytes.as_slice().try_into()
            {
                told = told.max(Some(Hlc::from_bytes(bytes)));
            }
            Ok(true)
        })
        .unwrap();
    told
}

// -- WH-54: a member whose vector claimed a write its log lacked, and the write is replayed -------------------------------

/// WH-54's world, PLANTED BY HAND (a claimed vector). W makes `shop.orders` (`document`, or `field` where `field` is
/// asked) with document 1; B takes it by entries and has a receiver (keeping, or with no token). W then writes document
/// 5 (u), which B does not take. B's witnessed vector is raised to W's by `absorb_witnessed`, so it CLAIMS u while its log
/// holds no entry of it and no document 5 stands: a member whose vector was raised past a write it never applied, as a
/// restore or a repair leaves it. B passes once, which delivers document 1; the window is the whole log, so the receiver's
/// place is carried to B's cap, which covers u. PREMISE: B's witnessed vector claims u, B holds no entry of it and no
/// document 5. CLAIMS (setup read): document 1 is delivered, and the receiver's place covers u at W's origin. Answers the
/// directories, W, B, the receiver and u.
struct ClaimedWorld {
    dirs: (tempfile::TempDir, tempfile::TempDir),
    w: kimmy_api::SharedState,
    b: kimmy_api::SharedState,
    keeper: Arc<Keeper>,
    u: kimmy_core::Stamp,
}

async fn a_vector_that_claims_a_write_the_member_lacks(
    id: &str,
    leg: &str,
    field: bool,
    keeping: bool,
) -> ClaimedWorld {
    let (dw, db) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let (w, b) = (state_for(&dw), state_for(&db));
    let on_w = if field { field_orders(&w) } else { document_orders(&w) };
    w.engine.insert(&on_w, doc! { "_id": 1_i64, "v": 1_i64 }).unwrap();
    replicate(&b, &w);
    let keeper = if keeping {
        keeping_receiver(&b, id, &[]).await
    } else {
        tokenless_receiver(&b, id, &[]).await
    };
    later();
    let u = drop_world_insert(&w, 5);
    b.engine.absorb_witnessed(&w.engine.witnessed_vector().unwrap()).unwrap();
    assert!(
        b.engine.witnessed_vector().unwrap().get(u.origin()) >= u.hlc
            && b.engine.oplog_entry(&u).unwrap().is_none()
            && !holds_in(&b.engine, "orders", 5),
        "premise ({leg}): B's witnessed vector claims u, and B holds no entry of u and no document 5: u {u:?}"
    );
    fresh_pass(&b, node(0xBB)).await;
    assert_eq!(
        keeper.applied_ids(),
        vec!["1".to_string()],
        "CLAIM ({leg}, setup read): B delivers document 1"
    );
    let place = the_place_of(&b, id, &keeper, keeping);
    assert!(
        place.get(u.origin()) >= u.hlc,
        "CLAIM ({leg}, setup read): the accepted delivery's place covers u at W's origin: place {place:?}, u {u:?}"
    );
    ClaimedWorld { dirs: (dw, db), w, b, keeper, u }
}

/// The replay of u on B (`apply_batch` of W's entry, which B's vector already claims). PREMISE (before it, `field`
/// only): the row holds no time. CLAIMS (setup read), after it: document 5 stands on B; for a `document`
/// collection the row's mark (`applied`) rose, which is the `document` arm's own clause for a write the vector had
/// covered; for a `field` collection the row held no time before (so a plant that loses an unread time is reached), it
/// did NOT rise and `state_held` did not move, so the leg proves the route the fix adds and not the older one.
fn the_replay(world: &ClaimedWorld, field: bool, leg: &str) {
    let (b, u) = (&world.b, world.u);
    let (mark, held) = (orders_applied_mark(b), b.engine.state_held().unwrap());
    if field {
        let row = b.engine.get_collection("shop", "orders").unwrap();
        assert!(
            row.mark.applied.is_none() && row.mark.swept.is_none(),
            "premise ({leg}): the row holds no time before the replay, so a plant that loses an unread time is reached: \
             {:?}",
            (row.mark.applied, row.mark.swept)
        );
    }
    let entry = entry_stamped(&world.w.engine, u);
    b.engine.apply_batch(std::slice::from_ref(&entry)).unwrap();
    assert!(
        holds_in(&b.engine, "orders", 5),
        "CLAIM ({leg}, setup read): the replay of u changed B: document 5 stands"
    );
    if field {
        assert!(
            orders_applied_mark(b) == mark && b.engine.state_held().unwrap() == held,
            "CLAIM ({leg}, setup read): the replay of a `field` entry raised no mark and moved no `state_held`: mark {mark:?} \
             then {:?}",
            orders_applied_mark(b)
        );
    } else {
        assert!(
            orders_applied_mark(b) > mark,
            "CLAIM ({leg}, setup read): the replay of a `document` entry the vector had covered raised the row's mark: {mark:?} \
             then {:?}",
            orders_applied_mark(b)
        );
    }
}

/// The first half of WH-54's claims, for every leg. B passes three times. CLAIM (`leg`): the receiver applies ONE
/// `invalidate`, `StateApplied`: it is told to read again, because what a read of the collection returns changed and
/// nothing the receiver was sent carries it.
async fn the_repair_is_told_once(b: &kimmy_api::SharedState, keeper: &Keeper, leg: &str) {
    for _ in 0..3 {
        fresh_pass(b, node(0xBB)).await;
    }
    assert_eq!(
        state_applied_applied(keeper),
        1,
        "CLAIM ({leg}): the receiver applies ONE `invalidate`, StateApplied, after the repair: {:?}",
        order_world_requests(keeper)
    );
}

/// The second half, for every leg (WH-54c). A heartbeat's write, a restart of B and two passes. CLAIM (WH-54c): the
/// receiver is still told ONCE, and was sent it once. Then the witness: a later insert of another document (9) is the
/// next body, with no `invalidate`.
async fn and_never_again(
    b: kimmy_api::SharedState,
    dir: &tempfile::TempDir,
    keeper: &Keeper,
    leg: &str,
) {
    pass_under(&b, node(0xBB), every_pass_records()).await; // a heartbeat's write
    let b = order_world_restart(b, dir);
    for _ in 0..2 {
        fresh_pass(&b, node(0xBB)).await;
    }
    assert!(
        state_applied_applied(keeper) == 1 && invalidates_sent(keeper).len() == 1,
        "CLAIM ({leg}, WH-54c): after a heartbeat's write and a restart the receiver is not told a second time: {:?}",
        order_world_requests(keeper)
    );
    later();
    drop_world_insert(&b, 9);
    let at = keeper.seen().len();
    fresh_pass(&b, node(0xBB)).await;
    assert!(
        drop_world_next_body_is(keeper, at, 9),
        "CLAIM ({leg}, the witness): a later insert is the next body, with no `invalidate`: {:?}",
        drop_world_sent_since(keeper, at)
    );
}

/// WH-54 (a), a `document` collection, a receiver that KEEPS a token. B's vector claims u, which B lacks, and B's
/// accepted delivery covers it ([`a_vector_that_claims_a_write_the_member_lacks`], planted by hand). The replay gives u
/// back below the place (the row's mark rises, a `document` clause), so it is never sent. CLAIMS (WH-54a): the receiver
/// applies ONE `invalidate`, `StateApplied`; (WH-54c) it is not told again by passes, a heartbeat or a restart; the
/// witness is the next body. RED before the fix at the first: nothing tells the receiver, and u is never sent.
#[tokio::test]
async fn a_write_replayed_below_the_place_of_a_keeping_receiver_is_told_to_it_once_in_a_document_collection()
 {
    let (leg, id) = ("WH-54a", "wh4b_54a");
    let world = a_vector_that_claims_a_write_the_member_lacks(id, leg, false, true).await;
    the_replay(&world, false, leg);
    let ClaimedWorld { dirs, b, keeper, .. } = world;
    the_repair_is_told_once(&b, &keeper, leg).await;
    and_never_again(b, &dirs.1, &keeper, leg).await;
}

/// WH-54 (b): (a) for a receiver with NO token. The place is the stored records' union, which covers u. CLAIMS (WH-54b),
/// (WH-54c) and the witness as (a). RED before the fix at the first.
#[tokio::test]
async fn a_write_replayed_below_the_place_of_a_receiver_with_no_token_is_told_to_it_once_in_a_document_collection()
 {
    let (leg, id) = ("WH-54b", "wh4b_54b");
    let world = a_vector_that_claims_a_write_the_member_lacks(id, leg, false, false).await;
    the_replay(&world, false, leg);
    let ClaimedWorld { dirs, b, keeper, .. } = world;
    the_repair_is_told_once(&b, &keeper, leg).await;
    and_never_again(b, &dirs.1, &keeper, leg).await;
}

/// WH-54 (d), "2a", a receiver that KEEPS a token, a `document` collection. WH-54 (a)'s steps, PLANTED BY HAND the same
/// way, with an older write of u's document. W writes document 7 (x0) and document 1; A and B take them. A replaces 7 as
/// e (`v: "e"`); then W, which never took e, replaces 7 as u (`v: "u"`), stamped above e. B's witnessed vector is raised to
/// W's (it claims u and lacks it), and B passes: it delivers document 1 and 7 (x0), and the place covers u at W's
/// origin. THEN e comes to B by a window and is applied (B holds document 7 as e), so e stands above the place at A's
/// origin, under the cap, and unsent; and THEN u is replayed (B holds 7 as u). No pass ran in between. PREMISES: B's
/// witnessed vector claims u and B lacks it; before the replay B holds 7 as e and the entry e. CLAIMS (setup read):
/// document 7 (x0) is delivered with 1, nothing of e has been sent; after the replay B holds 7 as u and the row's mark
/// rose. CLAIMS (WH-54d):
/// the receiver applies ONE `invalidate`, `StateApplied`; after it no body carries document 7 at an image other than the
/// one B holds (`u`'s), so e is not sent over it; (WH-54c) and the witness as (a). RED before the fix at the first: e goes,
/// with its own older image, and nothing tells the receiver to read.
#[tokio::test]
async fn an_older_write_applied_and_unsent_is_not_sent_over_the_newer_one_a_replay_gives_back() {
    let (leg, id) = ("WH-54d", "wh4b_54d");
    let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
    let (w, a, b) = (state_for(&dirs[0]), state_for(&dirs[1]), state_for(&dirs[2]));
    let on_w = document_orders(&w);
    w.engine.insert(&on_w, doc! { "_id": 1_i64, "v": "1" }).unwrap();
    w.engine.insert(&on_w, doc! { "_id": 7_i64, "v": "x0" }).unwrap();
    replicate(&a, &w);
    replicate(&b, &w);
    let keeper = keeping_receiver(&b, id, &[]).await;
    later();
    let on_a = a.engine.get_collection("shop", "orders").unwrap();
    let seven = kimmy_core::DocId::Int64(7);
    a.engine.replace(&on_a, &seven, doc! { "_id": 7_i64, "v": "e" }, false).unwrap();
    let e = stamp_of(&a.engine, kimmy_core::OpKind::Replace, 7);
    later();
    w.engine.replace(&on_w, &seven, doc! { "_id": 7_i64, "v": "u" }, false).unwrap();
    let u = stamp_of(&w.engine, kimmy_core::OpKind::Replace, 7);
    assert!(e < u, "premise ({leg}): u is stamped above e: e {e:?}, u {u:?}");
    b.engine.absorb_witnessed(&w.engine.witnessed_vector().unwrap()).unwrap();
    assert!(
        b.engine.witnessed_vector().unwrap().get(u.origin()) >= u.hlc
            && b.engine.oplog_entry(&u).unwrap().is_none(),
        "premise ({leg}): B's witnessed vector claims u, and B holds no entry of u: u {u:?}"
    );
    fresh_pass(&b, node(0xBB)).await;
    assert_eq!(
        keeper.applied_ids(),
        vec!["1".to_string(), "7".to_string()],
        "CLAIM ({leg}, setup read): B delivers documents 1 and 7 (x0)"
    );
    let place = the_place_of(&b, id, &keeper, true);
    assert!(
        place.get(u.origin()) >= u.hlc && place.get(e.origin()) < e.hlc,
        "CLAIM ({leg}, setup read): the place covers u at W's origin and lacks e at A's: place {place:?}, e {e:?}"
    );
    b.engine.apply_batch(std::slice::from_ref(&entry_stamped(&a.engine, e))).unwrap();
    assert!(
        stored_of(&b, 7).is_some_and(|d| d["v"] == "e")
            && b.engine.oplog_entry(&e).unwrap().is_some()
            && b.engine.witnessed_vector().unwrap().get(e.origin()) >= e.hlc,
        "premise ({leg}): B holds document 7 as e, the entry e is in B's log and under its cap"
    );
    assert!(
        event_of(&applied_events(&keeper), &entry_stamped(&a.engine, e)).is_none(),
        "CLAIM ({leg}, setup read): nothing of e has been sent"
    );
    let mark = orders_applied_mark(&b);
    b.engine.apply_batch(std::slice::from_ref(&entry_stamped(&w.engine, u))).unwrap();
    assert!(
        stored_of(&b, 7).is_some_and(|d| d["v"] == "u") && orders_applied_mark(&b) > mark,
        "CLAIM ({leg}, setup read): the replay of u changed document 7 on B to u's, and the row's mark rose"
    );

    the_repair_is_told_once(&b, &keeper, leg).await;
    let applied = applied_events(&keeper);
    let notice = applied.iter().position(|e| e["operationType"] == "invalidate").unwrap_or(0);
    let stored = stored_of(&b, 7);
    let sevens: Vec<&Value> =
        applied[notice..].iter().filter(|event| event["documentKey"]["_id"] == 7).collect();
    assert!(
        sevens.iter().all(|event| event.get("fullDocument") == stored.as_ref()),
        "CLAIM ({leg}, no older image): after the `invalidate` no body carries document 7 at an image other than B's \
         ({stored:?}): {sevens:?}"
    );
    and_never_again(b, &dirs[2], &keeper, leg).await;
}

/// WH-54 (e): a `field` collection, a receiver that KEEPS a token, the new clause: the replay by `apply_batch` of an
/// entry the vector had covered. The world is (a)'s, `field` ([`a_vector_that_claims_a_write_the_member_lacks`], planted
/// by hand). PREMISE ([`the_replay`]): document 5 stands on B, the row's mark did not rise and `state_held` did not
/// move. Between the repair and the next pass an index is made on the collection and B is closed and opened again.
/// CLAIMS (WH-54e): the receiver applies ONE `invalidate`, `StateApplied`; (WH-54c) and the witness as (a). RED before
/// the fix at the first: a `field` apply that is a new arrival raises no mark, and nothing else tells the receiver.
#[tokio::test]
async fn a_write_replayed_below_the_place_of_a_keeping_receiver_is_told_to_it_once_in_a_field_collection()
 {
    let (leg, id) = ("WH-54e", "wh4b_54e");
    let world = a_vector_that_claims_a_write_the_member_lacks(id, leg, true, true).await;
    the_replay(&world, true, leg);
    let ClaimedWorld { dirs, b, keeper, .. } = world;
    let fields = vec![kimmy_storage::IndexField::ascending("v")];
    b.engine.create_index("shop", "orders", fields, false, None).unwrap();
    assert!(
        holds_in(&b.engine, "orders", 5),
        "premise ({leg}): the index was made on `shop.orders`, which still holds document 5"
    );
    let b = order_world_restart(b, &dirs.1);
    the_repair_is_told_once(&b, &keeper, leg).await;
    and_never_again(b, &dirs.1, &keeper, leg).await;
}

/// WH-54 (f): (e) for a receiver with NO token. CLAIMS (WH-54f), (WH-54c) and the witness as (a). RED before the
/// fix at the first.
#[tokio::test]
async fn a_write_replayed_below_the_place_of_a_receiver_with_no_token_is_told_to_it_once_in_a_field_collection()
 {
    let (leg, id) = ("WH-54f", "wh4b_54f");
    let world = a_vector_that_claims_a_write_the_member_lacks(id, leg, true, false).await;
    the_replay(&world, true, leg);
    let ClaimedWorld { dirs, b, keeper, .. } = world;
    let fields = vec![kimmy_storage::IndexField::ascending("v")];
    b.engine.create_index("shop", "orders", fields, false, None).unwrap();
    assert!(
        holds_in(&b.engine, "orders", 5),
        "premise ({leg}): the index was made on `shop.orders`, which still holds document 5"
    );
    let b = order_world_restart(b, &dirs.1);
    the_repair_is_told_once(&b, &keeper, leg).await;
    and_never_again(b, &dirs.1, &keeper, leg).await;
}

/// WH-54 (g): a `field` collection, a receiver that KEEPS a token, the mark route. The world is (e)'s, up to B's
/// delivery (PLANTED BY HAND: a claimed vector). Then B takes `shop.orders` from W by a one-collection page, so document 5
/// reaches it as STATE: no entry, the row's mark rises, and `state_held` at W's origin is u's, which the receiver's place
/// already covers, so nothing but the mark tells it. CLAIMS (setup read): document 5 stands on B, B's log holds no
/// entry of u, the row's mark rose, and `state_held` is not above the place at W's origin. CLAIMS (WH-54g): the receiver applies ONE
/// `invalidate`, `StateApplied`; (WH-54c) and the witness as (a). RED before the fix at the first.
#[tokio::test]
async fn a_page_that_changes_a_document_below_the_place_of_a_keeping_receiver_is_told_to_it_once_in_a_field_collection()
 {
    let (leg, id) = ("WH-54g", "wh4b_54g");
    let world = a_vector_that_claims_a_write_the_member_lacks(id, leg, true, true).await;
    let (b, u) = (&world.b, world.u);
    let mark = orders_applied_mark(b);
    by_pages(&b.engine, &world.w.engine, orders_id());
    let place = the_place_of(b, id, &world.keeper, true);
    assert!(
        holds_in(&b.engine, "orders", 5)
            && b.engine.oplog_entry(&u).unwrap().is_none()
            && orders_applied_mark(b) > mark
            && b.engine.state_held().unwrap().get(u.origin()) <= place.get(u.origin()),
        "CLAIM ({leg}, setup read): the page brought document 5 as state, with no entry of u, the row's mark rose and \
         `state_held` is not above the place: mark {mark:?} then {:?}, place {place:?}",
        orders_applied_mark(b)
    );
    let ClaimedWorld { dirs, b, keeper, .. } = world;
    the_repair_is_told_once(&b, &keeper, leg).await;
    and_never_again(b, &dirs.1, &keeper, leg).await;
}

// -- WH-4-DB: the drop's backlog, a receiver that keeps a token ---------------------------------------------------------

/// WH-4-DB, a receiver that KEEPS a token, one member. `shop.orders` is a `document` collection. Document 1 is delivered
/// (the member's own token). `orders` is dropped (T) and made again; in the new life document 2 is inserted and replaced
/// twice (`first`, `second`, `third`), with no pass in between, so its three entries are in the log above T. PREMISES:
/// the new row's floor is T, and the three entries of document 2 are in the log, above T. CLAIMS (setup read): document
/// 1 is delivered; T is complete. CLAIMS: (WH-4-DB, the drop's event) the first pass sends the drop's `invalidate`,
/// alone; (WH-4-DB) after it exactly ONE event of document 2 is sent, and it carries the newest image: the member holds
/// only the newest, and an older image sent after the receiver's read would put it back; (the witness) a later insert is
/// the next body. RED before the fix at the second: the three entries go, the first two with their older images.
#[tokio::test]
async fn a_drops_backlog_of_the_new_life_is_sent_to_a_keeping_receiver_as_the_newest_image_alone() {
    let (leg, id) = ("WH-4-DB", "wh4b_4db");
    let dir = tempfile::tempdir().unwrap();
    let state = state_for(&dir);
    document_orders(&state);
    let keeper = keeping_receiver(&state, id, &[]).await;
    insert(&state, 1);
    fresh_pass(&state, node(0xAA)).await;
    assert_eq!(
        keeper.applied_ids(),
        vec!["1".to_string()],
        "CLAIM ({leg}, setup read): document 1 is delivered"
    );
    later();
    let t = drop_orders(&state);
    later();
    let on = document_orders(&state);
    let two = kimmy_core::DocId::Int64(2);
    state.engine.insert(&on, doc! { "_id": 2_i64, "v": "first" }).unwrap();
    later();
    state.engine.replace(&on, &two, doc! { "_id": 2_i64, "v": "second" }, false).unwrap();
    later();
    state.engine.replace(&on, &two, doc! { "_id": 2_i64, "v": "third" }, false).unwrap();
    let row = state.engine.get_collection("shop", "orders").expect("premise: the new row stands");
    let backlog: Vec<_> = document_entries(&state.engine)
        .into_iter()
        .filter(|e| e.doc_id == Some(two.clone()))
        .collect();
    assert!(
        row.incarnation_floor == Some(t.hlc)
            && backlog.len() == 3
            && backlog.iter().all(|e| e.stamp.hlc > t.hlc),
        "premise ({leg}): the new row's floor is T, and the three entries of document 2 are in the log above it: \
         floor {:?}, T {t:?}, entries {:?}",
        row.incarnation_floor,
        backlog.iter().map(|e| e.stamp).collect::<Vec<_>>()
    );
    assert!(
        matches!(
            state.engine.removal_time("shop", "orders"),
            Ok(kimmy_storage::RemovalTime::Complete(complete)) if complete == t.hlc
        ),
        "CLAIM ({leg}, setup read): T is complete, and is the drop's own stamp {t:?}"
    );

    let at = keeper.seen().len();
    fresh_pass(&state, node(0xAA)).await;
    let first = keeper.seen().get(at).cloned();
    assert!(
        first.as_ref().is_some_and(|seen| {
            let events = events_of(seen);
            seen.status == 200 && events.len() == 1 && is_the_drop_notice(seen, &events[0], t.hlc)
        }),
        "CLAIM ({leg}, the drop's event): the first pass sends the drop's `invalidate`, alone: {:?}",
        order_world_requests(&keeper)
    );
    for _ in 0..3 {
        fresh_pass(&state, node(0xAA)).await;
    }
    let applied = applied_events(&keeper);
    let of_two: Vec<&Value> = applied.iter().filter(|e| e["documentKey"]["_id"] == 2).collect();
    assert!(
        of_two.len() == 1 && of_two[0].get("fullDocument") == stored_of(&state, 2).as_ref(),
        "CLAIM ({leg}): after the drop's event exactly ONE event of document 2 is sent, and it carries the newest \
         image ({:?}): {of_two:?}",
        stored_of(&state, 2)
    );
    later();
    drop_world_insert(&state, 9);
    let at = keeper.seen().len();
    fresh_pass(&state, node(0xAA)).await;
    assert!(
        drop_world_next_body_is(&keeper, at, 9),
        "CLAIM ({leg}, the witness): a later insert is the next body, with no `invalidate`: {:?}",
        drop_world_sent_since(&keeper, at)
    );
}

// -- 4.9: the lost read-again's frame, a receiver that keeps a token ----------------------------------------------------

/// The frame world of 4.9. `shop.orders` is a `document` collection on B, which has document 1 and a receiver that KEEPS a token; B passes once, so the
/// receiver holds T1, B's own token. A and W take the collection's creation (and nothing else). A, which holds nothing of W, writes document 7 as e (`v:
/// "e"`) and B takes it by a window (`apply_batch`), so e is applied on B, under its cap, above its place at A's origin. W, which has taken A's entry,
/// replaces 7 as f (`v: "f"`), and B takes `shop.orders` from W by a one-collection page, so B holds f in its log (under `Hold`), stores f, and its cap
/// does not reach f: a page of one collection grants nothing. PREMISES: B's witnessed vector covers e and not f; B stores f; both entries are in B's
/// log. CLAIM (setup read): no notice is owed before the frame (the row's mark has not risen and `state_held` is not above the place at W's origin). The
/// receiver then forgets its token. CLAIM (setup read): the next pass sends e from T1 and the receiver refuses it `412` naming `none`. The pass after it
/// sends the frame. Answers the directories, B, W, the receiver and f.
struct LostFrame {
    _dirs: Vec<tempfile::TempDir>,
    b: kimmy_api::SharedState,
    w: kimmy_api::SharedState,
    keeper: Arc<Keeper>,
    f: kimmy_core::Stamp,
}

async fn a_receiver_that_lost_its_token_with_an_older_write_owed(id: &str, leg: &str) -> LostFrame {
    let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
    let (b, a, w) = (state_for(&dirs[0]), state_for(&dirs[1]), state_for(&dirs[2]));
    let seven = kimmy_core::DocId::Int64(7);
    document_orders(&b);
    insert(&b, 1);
    let creations = creation(&b.engine);
    a.engine.apply_batch(&creations).unwrap();
    w.engine.apply_batch(&creations).unwrap();
    let keeper = keeping_receiver(&b, id, &[]).await;
    fresh_pass(&b, node(0xBB)).await;
    let t1 = keeper.held().unwrap_or_else(|| {
        panic!(
            "CLAIM ({leg}, setup read): document 1 is delivered, and the receiver holds T1: {:?}",
            keeper.seen()
        )
    });
    later();
    let on_a = a.engine.get_collection("shop", "orders").unwrap();
    a.engine.insert(&on_a, doc! { "_id": 7_i64, "v": "e" }).unwrap();
    let e = stamp_of(&a.engine, kimmy_core::OpKind::Insert, 7);
    b.engine.apply_batch(&own_entries(&a.engine)).unwrap();
    w.engine.apply_batch(&own_entries(&a.engine)).unwrap();
    later();
    let on_w = w.engine.get_collection("shop", "orders").unwrap();
    w.engine.replace(&on_w, &seven, doc! { "_id": 7_i64, "v": "f" }, false).unwrap();
    let f = stamp_of(&w.engine, kimmy_core::OpKind::Replace, 7);
    by_pages(&b.engine, &w.engine, orders_id());
    let witnessed = b.engine.witnessed_vector().unwrap();
    assert!(
        witnessed.get(e.origin()) >= e.hlc
            && witnessed.get(f.origin()) < f.hlc
            && stored_of(&b, 7).is_some_and(|d| d["v"] == "f")
            && b.engine.oplog_entry(&e).unwrap().is_some()
            && b.engine.oplog_entry(&f).unwrap().is_some(),
        "premise ({leg}): B's cap covers e and not f, B stores f, and both entries are in its log: witnessed \
         {witnessed:?}, e {e:?}, f {f:?}"
    );
    let place = delivered_of(&t1);
    assert!(
        orders_applied_mark(&b).is_none()
            && b.engine.state_held().unwrap().get(f.origin()) <= place.get(f.origin()),
        "CLAIM ({leg}, setup read): no notice is owed before the frame: B's mark has not risen and `state_held` is not above the \
         place at W's origin: mark {:?}, state_held {:?}, place {place:?}",
        orders_applied_mark(&b),
        b.engine.state_held().unwrap()
    );
    keeper.forget();
    let at = keeper.seen().len();
    fresh_pass(&b, node(0xBB)).await;
    assert!(
        keeper.seen().get(at).is_some_and(|seen| {
            seen.status == 412
                && seen.token.as_deref() == Some("none")
                && from_of(seen) == Some(t1.as_str())
                && ids_in(seen) == vec!["7".to_string()]
        }),
        "CLAIM ({leg}, setup read): B sends e from T1 and the receiver, which holds none, refuses it `412` naming \
         `none`: {:?}",
        id_world_summary(&keeper, at)
    );
    LostFrame { _dirs: dirs, b, w, keeper, f }
}

/// WH-4.9, the lost read-again's frame, a receiver that KEEPS a token. [`LostFrame`]: the
/// next pass sends ONE envelope, the read-again `StateApplied` first and e behind it. CLAIM (setup read): the request
/// from empty that carries the `invalidate` first is accepted. CLAIMS (WH-4.9): (2) from the read-again on no body
/// carries document 7 at an image other than the one B holds (f's): the receiver reads f, and an older image sent
/// behind the read would put e back for good where W never comes back; (3) the witness: a later insert (document 9) is
/// the next body; (4) after a pull covers W, f is sent (an entry equal to the stored record is sent), and it carries
/// B's image. RED before the fix at (2): e follows the read-again in the same envelope.
#[tokio::test]
async fn a_lost_read_again_is_not_followed_by_an_older_image_of_a_document_the_member_holds_newer()
{
    let (leg, id) = ("WH-4.9", "wh4b_49");
    let world = a_receiver_that_lost_its_token_with_an_older_write_owed(id, leg).await;
    let (b, keeper, f) = (&world.b, &world.keeper, world.f);
    let at = keeper.seen().len();

    fresh_pass(b, node(0xBB)).await; // the frame

    let told = order_world_told(keeper, at);
    assert!(
        told.as_ref().is_some_and(|(_, seen)| {
            seen.status == 200
                && from_of(seen) == Some("")
                && events_of(seen).first().is_some_and(|e| {
                    e["operationType"] == "invalidate" && e["reason"] == "StateApplied"
                })
        }),
        "CLAIM ({leg}, setup read): the read-again, StateApplied, leads an accepted request from empty: {:?}",
        id_world_summary(keeper, at)
    );
    let applied = applied_events(keeper);
    let read_at = applied.iter().position(|e| e["operationType"] == "invalidate").unwrap_or(0);
    let stored = stored_of(b, 7);
    let sevens: Vec<&Value> =
        applied[read_at..].iter().filter(|event| event["documentKey"]["_id"] == 7).collect();
    assert!(
        sevens.iter().all(|event| event.get("fullDocument") == stored.as_ref()),
        "CLAIM ({leg}): from the read-again on no body carries document 7 at an image other than B's ({stored:?}): \
         {sevens:?}"
    );
    later();
    drop_world_insert(b, 9);
    let at = keeper.seen().len();
    fresh_pass(b, node(0xBB)).await;
    assert!(
        drop_world_next_body_is(keeper, at, 9),
        "CLAIM ({leg}, the witness): a later insert is the next body, with no `invalidate`: {:?}",
        drop_world_sent_since(keeper, at)
    );
    replicate(b, &world.w);
    for _ in 0..3 {
        fresh_pass(b, node(0xBB)).await;
    }
    let f_entry = entry_stamped(&world.w.engine, f);
    assert!(
        event_of(&applied_events(keeper), &f_entry)
            .is_some_and(|event| event.get("fullDocument") == stored_of(b, 7).as_ref()),
        "CLAIM ({leg}, after a pull): f is sent once a pull covers W, with B's image: {:?}",
        id_world_summary(keeper, at)
    );
}

/// Two writes of one document, held above the cap at two origins, and a receiver that holds the member's own token or a
/// token another member issued. `shop.orders` is a `document` collection. W1 writes document 7 as g (`v: "g"`); W2,
/// which has taken it, replaces it as f (`v: "f"`); each comes to the delivering member by a ONE-COLLECTION page, g
/// first, so both are in its log and above its cap at their origins and it stores f. Answers the directories, the
/// delivering member, W1, the receiver, g and f.
struct HeldPair {
    _dirs: Vec<tempfile::TempDir>,
    b: kimmy_api::SharedState,
    w1: kimmy_api::SharedState,
    keeper: Arc<Keeper>,
    g: kimmy_core::Stamp,
    f: kimmy_core::Stamp,
}

/// The claims both legs of 4.9 end in. The member takes g's entry alone by a batch, which covers g's origin
/// and not f's (PREMISE: its witnessed vector covers g and not f); then three passes. CLAIM: no body carries g, which
/// the member holds as an older image of a document it stores as f. Then the witness: a later insert (document 9) is
/// the next body, with no `invalidate`.
async fn the_older_of_two_held_writes_is_never_sent(world: &HeldPair, leg: &str) {
    let (b, w1, keeper, g, f) = (&world.b, &world.w1, &world.keeper, world.g, world.f);
    let g_entry = entry_stamped(&w1.engine, g);
    b.engine.apply_batch(std::slice::from_ref(&g_entry)).unwrap();
    let witnessed = b.engine.witnessed_vector().unwrap();
    assert!(
        witnessed.get(g.origin()) >= g.hlc && witnessed.get(f.origin()) < f.hlc,
        "premise ({leg}): the pull covers g's origin and not f's: witnessed {witnessed:?}, g {g:?}, f {f:?}"
    );
    for _ in 0..3 {
        fresh_pass(b, node(0xBB)).await;
    }
    assert!(
        !bodies(keeper).contains(&dispatch::event_id(&g_entry)),
        "CLAIM ({leg}): no body carries g, an older image of document 7, which B holds as f: {:?}",
        order_world_requests(keeper)
    );
    later();
    drop_world_insert(b, 9);
    let at = keeper.seen().len();
    fresh_pass(b, node(0xBB)).await;
    assert!(
        drop_world_next_body_is(keeper, at, 9),
        "CLAIM ({leg}, the witness): a later insert is the next body, with no `invalidate`: {:?}",
        drop_world_sent_since(keeper, at)
    );
}

/// WH-4.9 (ii), E3's read-again on B's own token. B has document 1, delivered (T1); W1 and W2 take the collection's creation. W1 writes
/// `shop.elsewhere` (w0, which the subscription does not want), then g; W2 takes g and replaces it as f. B takes W1's entries through
/// w0 by a window, then g and f by pages ([`HeldPair`]). Retention on B (a cutoff just below g) removes w0 and what is older, so it has
/// collected something above B's place at W1's origin and at or below its cap: E3 speaks. PREMISES: g is at least 2 ms after w0; both g
/// and f are above B's cap at their origins and in its log. CLAIMS (setup read): retention removed w0 and kept g and f; B's pass sends
/// ONE `invalidate`, `EventsNotRetained`, alone, from T1, and the receiver applies it. Then
/// [`the_older_of_two_held_writes_is_never_sent`]. RED before the fix at its CLAIM: g, above the read-again's place and under the cap
/// the pull gives, is sent with its older image.
#[tokio::test]
async fn the_older_of_two_writes_held_above_the_cap_is_not_sent_after_a_read_again_for_collected_events()
 {
    let (leg, id) = ("WH-4.9 (ii)", "wh4b_49ii");
    let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
    let (b, w1, w2) = (state_for(&dirs[0]), state_for(&dirs[1]), state_for(&dirs[2]));
    let seven = kimmy_core::DocId::Int64(7);
    document_orders(&b);
    insert(&b, 1);
    let creations = creation(&b.engine);
    w1.engine.apply_batch(&creations).unwrap();
    w2.engine.apply_batch(&creations).unwrap();
    let keeper = keeping_receiver(&b, id, &[]).await;
    fresh_pass(&b, node(0xBB)).await;
    let t1 = keeper.held().unwrap_or_else(|| {
        panic!(
            "CLAIM ({leg}, setup read): document 1 is delivered, and the receiver holds T1: {:?}",
            keeper.seen()
        )
    });
    later();
    let w0 = insert_in(&w1, "elsewhere", 10);
    later();
    let on_w1 = w1.engine.get_collection("shop", "orders").unwrap();
    w1.engine.insert(&on_w1, doc! { "_id": 7_i64, "v": "g" }).unwrap();
    let g = stamp_of(&w1.engine, kimmy_core::OpKind::Insert, 7);
    w2.engine.apply_batch(&the_insert(&w1.engine, 7)).unwrap();
    later();
    let on_w2 = w2.engine.get_collection("shop", "orders").unwrap();
    w2.engine.replace(&on_w2, &seven, doc! { "_id": 7_i64, "v": "f" }, false).unwrap();
    let f = stamp_of(&w2.engine, kimmy_core::OpKind::Replace, 7);
    let through_w0: Vec<_> = everything(&w1.engine).into_iter().filter(|x| x.stamp <= w0).collect();
    b.engine.apply_batch(&through_w0).unwrap();
    by_pages(&b.engine, &w1.engine, orders_id());
    by_pages(&b.engine, &w2.engine, orders_id());
    let witnessed = b.engine.witnessed_vector().unwrap();
    assert!(
        w0.hlc.wall_ms + 1 < g.hlc.wall_ms
            && witnessed.get(g.origin()) >= w0.hlc
            && witnessed.get(g.origin()) < g.hlc
            && witnessed.get(f.origin()) < f.hlc
            && stored_of(&b, 7).is_some_and(|d| d["v"] == "f")
            && b.engine.has_oplog_entry(&g).unwrap()
            && b.engine.has_oplog_entry(&f).unwrap(),
        "premise ({leg}): g was written after w0; g and f are above B's cap at their origins and in its log, and B \
         stores f: witnessed {witnessed:?}, w0 {w0:?}, g {g:?}, f {f:?}"
    );
    let now = g.hlc.wall_ms - 1 + 1_000;
    b.engine.collect_garbage_at(now, kimmy_storage::RetentionPolicy::new(1, u64::MAX)).unwrap();
    assert!(
        !b.engine.has_oplog_entry(&w0).unwrap()
            && b.engine.has_oplog_entry(&g).unwrap()
            && b.engine.has_oplog_entry(&f).unwrap(),
        "CLAIM ({leg}, setup read): retention removed w0 from B's log and kept g and f"
    );
    let at = keeper.seen().len();
    fresh_pass(&b, node(0xBB)).await;
    assert!(
        keeper.seen().get(at).is_some_and(|seen| {
            seen.status == 200 && a_read_again_alone(seen) && from_of(seen) == Some(t1.as_str())
        }) && read_agains_applied(&keeper) == 1,
        "CLAIM ({leg}, setup read): B's pass sends the read-again for what retention took, `EventsNotRetained`, alone, \
         from T1, and the receiver applies it: {:?}",
        id_world_summary(&keeper, at)
    );

    the_older_of_two_held_writes_is_never_sent(&HeldPair { _dirs: dirs, b, w1, keeper, g, f }, leg)
        .await;
}

/// WH-4.9 (iii), a refused token (the refusal returns before the boundary is taken). WH-14b's world: X delivers
/// document 1 to a receiver that keeps a token (it holds X's token), Y takes everything X holds, X writes document 2
/// and Y takes it, and a retention pass on Y removes every older entry, so Y refuses X's token as collected. THEN W1
/// writes g and W2, which has taken it, replaces it as f; Y takes both by one-collection pages ([`HeldPair`], Y
/// delivers). CLAIM (setup read): retention has passed X's token on Y; Y's pass sends ONE `invalidate`,
/// `EventsNotRetained`, alone, from X's token, and the receiver applies it. PREMISES and CLAIM as (ii). RED before
/// the fix at the CLAIM: after the read-again the receiver holds Y's own token, no pass takes a boundary, and g is
/// sent.
#[tokio::test]
async fn the_older_of_two_writes_held_above_the_cap_is_not_sent_after_the_read_again_of_a_refused_token()
 {
    let (leg, id) = ("WH-4.9 (iii)", "wh4b_49iii");
    let dirs: Vec<_> = (0..4).map(|_| tempfile::tempdir().unwrap()).collect();
    let (x, y, w1, w2) =
        (state_for(&dirs[0]), state_for(&dirs[1]), state_for(&dirs[2]), state_for(&dirs[3]));
    let seven = kimmy_core::DocId::Int64(7);
    document_orders(&x);
    insert(&x, 1);
    let creations = creation(&x.engine);
    w1.engine.apply_batch(&creations).unwrap();
    w2.engine.apply_batch(&creations).unwrap();
    let keeper = keeping_receiver(&x, id, &[]).await;
    fresh_pass(&x, node(0xAA)).await;
    let t_x = keeper
        .held()
        .expect("CLAIM (setup read): X delivers document 1, and the receiver holds X's token");
    replicate(&y, &x);
    later();
    insert(&x, 2);
    replicate(&y, &x);
    retention_now(&y);
    let xo = x.engine.origin();
    assert!(
        y.engine.oplog_collected().unwrap().get(xo) > delivered_of(&t_x).get(xo),
        "CLAIM ({leg}, setup read): retention has passed X's token on Y"
    );
    later();
    let on_w1 = w1.engine.get_collection("shop", "orders").unwrap();
    w1.engine.insert(&on_w1, doc! { "_id": 7_i64, "v": "g" }).unwrap();
    let g = stamp_of(&w1.engine, kimmy_core::OpKind::Insert, 7);
    w2.engine.apply_batch(&the_insert(&w1.engine, 7)).unwrap();
    later();
    let on_w2 = w2.engine.get_collection("shop", "orders").unwrap();
    w2.engine.replace(&on_w2, &seven, doc! { "_id": 7_i64, "v": "f" }, false).unwrap();
    let f = stamp_of(&w2.engine, kimmy_core::OpKind::Replace, 7);
    by_pages(&y.engine, &w1.engine, orders_id());
    by_pages(&y.engine, &w2.engine, orders_id());
    let witnessed = y.engine.witnessed_vector().unwrap();
    assert!(
        witnessed.get(g.origin()) < g.hlc
            && witnessed.get(f.origin()) < f.hlc
            && stored_of(&y, 7).is_some_and(|d| d["v"] == "f")
            && y.engine.has_oplog_entry(&g).unwrap()
            && y.engine.has_oplog_entry(&f).unwrap(),
        "premise ({leg}): g and f are above Y's cap at their origins and in its log, and Y stores f: witnessed \
         {witnessed:?}, g {g:?}, f {f:?}"
    );
    let at = keeper.seen().len();
    fresh_pass(&y, node(0xBB)).await;
    assert!(
        keeper.seen().get(at).is_some_and(|seen| {
            seen.status == 200 && a_read_again_alone(seen) && from_of(seen) == Some(t_x.as_str())
        }) && read_agains_applied(&keeper) == 1,
        "CLAIM ({leg}, setup read): Y refuses X's token and sends the read-again, `EventsNotRetained`, alone, from \
         it, and the receiver applies it: {:?}",
        id_world_summary(&keeper, at)
    );

    the_older_of_two_held_writes_is_never_sent(
        &HeldPair { _dirs: dirs, b: y, w1, keeper, g, f },
        leg,
    )
    .await;
}

// -- WH-10: a span of state a page held above the place, a `field` collection ------------------------------------------

/// WH-10's world, a `field` collection. B makes `shop.orders` and W takes its creation; B's receiver is registered (it
/// keeps a token, or it does not) and B delivers document 2, so the receiver has a place. W then writes document 3 (y) into
/// `orders`, which B does not take, and makes ANOTHER `field` collection, `shop.notes`, with one document: that write is
/// the top. B takes `notes` from W by a ONE-COLLECTION page, as state: B holds W's top as state, which a page of one
/// collection does not add to B's witnessed vector. B then writes document 1, a wanted entry under its cap, which no pass
/// has sent. PREMISES: y is below the top; B's `state_held` is at the top at W's origin and its witnessed vector is not;
/// document 3 is not on B. CLAIMS (setup read): B delivers document 2. HAND-BUILT: B's own wanted entry (document 1) stands
/// beside a span a page held, and no other member takes a part. Answers the directories, W, B, the receiver and the top.
struct SpanWorld {
    _dirs: (tempfile::TempDir, tempfile::TempDir),
    w: kimmy_api::SharedState,
    b: kimmy_api::SharedState,
    keeper: Arc<Keeper>,
    top: kimmy_core::Stamp,
}

async fn a_span_held_above_the_place_over_a_wanted_entry(
    id: &str,
    leg: &str,
    keeping: bool,
) -> SpanWorld {
    let (dw, db) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let (w, b) = (state_for(&dw), state_for(&db));
    field_orders(&b);
    replicate(&w, &b);
    let keeper = if keeping {
        keeping_receiver(&b, id, &[]).await
    } else {
        tokenless_receiver(&b, id, &[]).await
    };
    insert(&b, 2);
    fresh_pass(&b, node(0xBB)).await;
    assert_eq!(
        keeper.applied_ids(),
        vec!["2".to_string()],
        "CLAIM ({leg}, setup read): B delivers document 2"
    );
    later();
    let on_w = w.engine.get_collection("shop", "orders").unwrap();
    w.engine.insert(&on_w, doc! { "_id": 3_i64, "v": 3_i64 }).unwrap();
    let y = stamp_of(&w.engine, kimmy_core::OpKind::Insert, 3);
    later();
    let notes = w
        .engine
        .create_collection_with_policy("shop", "notes", kimmy_core::MergePolicy::Field, None)
        .unwrap();
    w.engine.insert(&notes, doc! { "_id": 1_i64, "n": 1_i64 }).unwrap();
    let top = own_entries(&w.engine)
        .into_iter()
        .filter(|e| e.collection == notes.id && e.kind == kimmy_core::OpKind::Insert)
        .map(|e| e.stamp)
        .max()
        .expect("premise: W logs its write of `notes`");
    by_pages(&b.engine, &w.engine, notes.id);
    later();
    insert(&b, 1);
    let witnessed = b.engine.witnessed_vector().unwrap();
    assert!(
        y < top
            && b.engine.state_held().unwrap().get(top.origin()) >= top.hlc
            && witnessed.get(top.origin()) < top.hlc
            && !holds_in(&b.engine, "orders", 3),
        "premise ({leg}): y is below the top; B holds the top as state and its witnessed vector lacks it; document 3 \
         is not on B: y {y:?}, top {top:?}, witnessed {witnessed:?}"
    );
    SpanWorld { _dirs: (dw, db), w, b, keeper, top }
}

/// WH-10's claims, both kinds of receiver ([`a_span_held_above_the_place_over_a_wanted_entry`]). The endpoint fails the
/// first send once (the script answers `Silent`), and B passes twice. CLAIM (setup read): the first request got no
/// answer and the second was answered `200`. CLAIMS (WH-10): (1) the first body carries the `invalidate`, StateApplied,
/// at index 0, then the entry (document 1); (2) the retry carries the same events, so the same id, and the receiver
/// applies ONE `invalidate`; (3) after three passes and a heartbeat's write the receiver has still applied ONE and was sent two (the
/// failed send and its retry), and the witness: a later insert (9) is the next body; (4) `endedThrough` has not moved: a
/// span is not a removal; (5) y, a wanted entry of W's origin stamped below the top, arrives later by a batch and IS
/// delivered (its message prints the receiver's place and the top).
async fn the_span_is_told_with_the_entry_once_and_what_arrives_below_it_is_delivered(
    world: SpanWorld,
    id: &str,
    leg: &str,
    keeping: bool,
) {
    let SpanWorld { _dirs, w, b, keeper, top } = world;
    keeper.script.lock().push_back(Answer::Silent);
    let at = keeper.seen().len();
    fresh_pass(&b, node(0xBB)).await; // unanswered
    fresh_pass(&b, node(0xBB)).await; // the retry
    let sent: Vec<Seen> = keeper.seen().into_iter().skip(at).collect();
    assert!(
        sent.len() == 2 && sent[0].status == 0 && sent[1].status == 200,
        "CLAIM ({leg}, setup read): the first send got no answer and the retry was answered: {:?}",
        id_world_summary(&keeper, at)
    );
    let first = events_of(&sent[0]);
    assert!(
        first.len() == 2
            && first[0]["operationType"] == "invalidate"
            && first[0]["reason"] == "StateApplied"
            && first[1]["documentKey"]["_id"] == 1,
        "CLAIM ({leg}, 1): the first body carries the `invalidate`, StateApplied, at index 0, then the entry (document \
         1): {:?}",
        id_world_summary(&keeper, at)
    );
    assert!(
        events_of(&sent[1]) == first
            && from_of(&sent[1]) == from_of(&sent[0])
            && state_applied_applied(&keeper) == 1,
        "CLAIM ({leg}, 2): the retry carries the same events, the same id, and the receiver applies ONE `invalidate`: \
         {:?}",
        order_world_requests(&keeper)
    );
    for _ in 0..3 {
        fresh_pass(&b, node(0xBB)).await;
    }
    pass_under(&b, node(0xBB), every_pass_records()).await; // a heartbeat's write
    assert!(
        state_applied_applied(&keeper) == 1 && invalidates_sent(&keeper).len() == 2,
        "CLAIM ({leg}, 3): after the acceptance no second `invalidate` is sent, by passes or a heartbeat: {:?}",
        order_world_requests(&keeper)
    );
    later();
    drop_world_insert(&b, 9);
    let at = keeper.seen().len();
    fresh_pass(&b, node(0xBB)).await;
    assert!(
        drop_world_next_body_is(&keeper, at, 9),
        "CLAIM ({leg}, the witness): a later insert is the next body, with no `invalidate`: {:?}",
        drop_world_sent_since(&keeper, at)
    );
    assert!(
        ended_through_of_the_receiver(&b, id, &keeper, keeping).is_none(),
        "CLAIM ({leg}, 4): `endedThrough` has not moved: {:?}",
        ended_through_of_the_receiver(&b, id, &keeper, keeping)
    );
    b.engine.apply_batch(&the_insert(&w.engine, 3)).unwrap();
    let place = the_place_of(&b, id, &keeper, keeping);
    for _ in 0..3 {
        fresh_pass(&b, node(0xBB)).await;
    }
    assert!(
        keeper.applied_ids().contains(&"3".to_string()),
        "CLAIM ({leg}, 5): y, W's wanted entry below the top, is delivered when it arrives (the receiver's place was \
         {place:?}, the top {top:?}): {:?}",
        id_world_summary(&keeper, 0)
    );
}

/// WH-10, the `field` half, a receiver that KEEPS a token ([`a_span_held_above_the_place_over_a_wanted_entry`]). RED
/// before the fix at claim 1: the body carries document 1 alone, with no `invalidate`, from an own token (the held span
/// is asked of another member's token only).
#[tokio::test]
async fn a_span_a_page_held_above_the_place_of_a_keeping_receiver_is_told_with_the_wanted_entry_once()
 {
    let (leg, id) = ("WH-10", "wh4b_10");
    let world = a_span_held_above_the_place_over_a_wanted_entry(id, leg, true).await;
    the_span_is_told_with_the_entry_once_and_what_arrives_below_it_is_delivered(
        world, id, leg, true,
    )
    .await;
}

/// WH-10, the `field` half, a receiver with NO token. RED before the fix at claim 1: the body carries document 1
/// alone, bare, with no `invalidate`.
#[tokio::test]
async fn a_span_a_page_held_above_the_place_of_a_receiver_with_no_token_is_told_with_the_wanted_entry_once()
 {
    let (leg, id) = ("WH-10n", "wh4b_10n");
    let world = a_span_held_above_the_place_over_a_wanted_entry(id, leg, false).await;
    the_span_is_told_with_the_entry_once_and_what_arrives_below_it_is_delivered(
        world, id, leg, false,
    )
    .await;
}

/// WH-4e-2: a change stamped below a held top arrives right after the notice is accepted, a receiver that KEEPS a token
/// ([`a_span_held_above_the_place_over_a_wanted_entry`]). B's pass sends the notice with document 1, and the receiver
/// accepts it. Nothing else is sent before y (document 3, W's, stamped below the top) arrives on B by a batch, so the token
/// B plans from is the notice's own. WH-10 delivers document 9 between the two, and that delivery hands on a new token.
/// CLAIMS: (1) B's pass brings ONE request, answered `200`: the notice, then document 1; (2) y is delivered (the message
/// prints the place the notice's token gave the receiver, and the top); (3) the receiver is told ONE notice in all, and a
/// later insert is the next body. PREMISE: B holds y, and its witnessed vector at W's origin is at or above y and below the
/// top. Plant: the notice's place raised to every top the pass read (2).
#[tokio::test]
async fn a_change_below_a_held_top_that_arrives_right_after_the_notice_is_delivered_to_a_keeping_receiver()
 {
    let (leg, id) = ("WH-4e-2", "wh4e_2");
    let world = a_span_held_above_the_place_over_a_wanted_entry(id, leg, true).await;
    let SpanWorld { _dirs, w, b, keeper, top } = world;
    let at = keeper.seen().len();
    fresh_pass(&b, node(0xBB)).await;
    let sent: Vec<Seen> = keeper.seen().into_iter().skip(at).collect();
    assert!(
        sent.len() == 1
            && sent[0].status == 200
            && opens_with_the_notice(&sent[0])
            && ids_in(&sent[0]) == ["null", "1"],
        "CLAIM ({leg}, 1): B's pass brings ONE request, accepted: the notice, then document 1: {:?}",
        drop_world_sent_since(&keeper, at)
    );
    let place = the_place_of(&b, id, &keeper, true);
    let y = stamp_of(&w.engine, kimmy_core::OpKind::Insert, 3);
    b.engine.apply_batch(&the_insert(&w.engine, 3)).unwrap();
    let witnessed = b.engine.witnessed_vector().unwrap().get(y.origin());
    assert!(
        holds_in(&b.engine, "orders", 3) && (y.hlc..top.hlc).contains(&witnessed),
        "premise ({leg}): B holds y, and its witnessed vector at W's origin is at or above y and below the top: y {y:?}, \
         witnessed {witnessed:?}, top {top:?}"
    );
    for _ in 0..3 {
        fresh_pass(&b, node(0xBB)).await;
    }
    assert!(
        keeper.applied_ids().contains(&"3".to_string()),
        "CLAIM ({leg}, 2): y, stamped below the top, is delivered (the notice's token gave the place {place:?}; the top is \
         {top:?}): {:?}",
        drop_world_sent_since(&keeper, at)
    );
    assert_eq!(
        state_applied_applied(&keeper),
        1,
        "CLAIM ({leg}, 3): the receiver is told ONE notice in all: {:?}",
        order_world_requests(&keeper)
    );
    later();
    drop_world_insert(&b, 9);
    let at = keeper.seen().len();
    fresh_pass(&b, node(0xBB)).await;
    assert!(
        drop_world_next_body_is(&keeper, at, 9),
        "CLAIM ({leg}, 3, the witness): a later insert is the next body, with no `invalidate`: {:?}",
        drop_world_sent_since(&keeper, at)
    );
}

// -- WH-54h: ordinary replication into a `field` collection tells no one -----------------------------------------

/// WH-54h, ordinary replication into `field`, a GREEN row. A makes `shop.orders` (`field`) with document 1 (cells `p`,
/// `q`, `r`); C and B take it, and B's receiver (keeps a token, or not) is delivered the seed. A and C then each write
/// document 1 at the same time, and neither has heard the other: A sets `p` and `q`, C sets `q` and `r` (`q` is in
/// common). Each also inserts two documents and deletes one of them (A: 20, 21, deletes 21; C: 30, 31, deletes 30). B
/// takes A's window (A's entries above the seed), passes; takes C's window, passes; takes both again, passes. CLAIMS
/// (setup read): document 1 as B stores it changed at each of the two windows (otherwise the plant is not reached).
/// CLAIMS (WH-54h): no `invalidate` is sent to the receiver at any time; for a receiver that keeps a token, the events it
/// applied leave it holding each of the documents 1, 20, 21, 30 and 31 as B stores it; the witness: a later insert (9) is
/// the next body. A receiver with no token is sent no document, so it has no mirror to read.
async fn field_windows_tell_no_one(id: &str, leg: &str, keeping: bool) {
    let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
    let (a, c, b) = (state_for(&dirs[0]), state_for(&dirs[1]), state_for(&dirs[2]));
    let on_a = field_orders(&a);
    let x = kimmy_core::DocId::Int64(1);
    a.engine.insert(&on_a, doc! { "_id": 1_i64, "p": 0_i64, "q": 0_i64, "r": 0_i64 }).unwrap();
    replicate(&c, &a);
    replicate(&b, &a);
    let keeper = if keeping {
        keeping_receiver(&b, id, &[]).await
    } else {
        tokenless_receiver(&b, id, &[]).await
    };
    fresh_pass(&b, node(0xBB)).await;
    assert_eq!(
        keeper.applied_ids(),
        vec!["1".to_string()],
        "CLAIM ({leg}, setup read): B delivers the seed, document 1"
    );
    later();
    let seed = own_entries(&a.engine).into_iter().map(|e| e.stamp).max().unwrap();
    let on_c = c.engine.get_collection("shop", "orders").unwrap();
    a.engine
        .replace(&on_a, &x, doc! { "_id": 1_i64, "p": 1_i64, "q": 1_i64, "r": 0_i64 }, false)
        .unwrap();
    c.engine
        .replace(&on_c, &x, doc! { "_id": 1_i64, "p": 0_i64, "q": 2_i64, "r": 2_i64 }, false)
        .unwrap();
    for n in [20_i64, 21] {
        a.engine.insert(&on_a, doc! { "_id": n, "v": n }).unwrap();
    }
    for n in [30_i64, 31] {
        c.engine.insert(&on_c, doc! { "_id": n, "v": n }).unwrap();
    }
    assert!(
        a.engine.delete(&on_a, &kimmy_core::DocId::Int64(21)).unwrap()
            && c.engine.delete(&on_c, &kimmy_core::DocId::Int64(30)).unwrap(),
        "premise ({leg}): A deletes document 21 and C deletes document 30"
    );
    let from_a: Vec<_> = own_entries(&a.engine).into_iter().filter(|e| e.stamp > seed).collect();
    let from_c = own_entries(&c.engine);

    let stood = stored_of(&b, 1);
    b.engine.apply_batch(&from_a).unwrap();
    let after_a = stored_of(&b, 1);
    assert!(
        after_a != stood,
        "CLAIM ({leg}, setup read): A's window changed document 1 on B: {stood:?} then {after_a:?}"
    );
    for _ in 0..3 {
        fresh_pass(&b, node(0xBB)).await;
    }
    b.engine.apply_batch(&from_c).unwrap();
    let after_c = stored_of(&b, 1);
    assert!(
        after_c != after_a,
        "CLAIM ({leg}, setup read): C's window changed document 1 on B: {after_a:?} then {after_c:?}"
    );
    for _ in 0..3 {
        fresh_pass(&b, node(0xBB)).await;
    }
    b.engine.apply_batch(&from_a).unwrap();
    b.engine.apply_batch(&from_c).unwrap();
    for _ in 0..3 {
        fresh_pass(&b, node(0xBB)).await;
    }

    assert!(
        invalidates_sent(&keeper).is_empty(),
        "CLAIM ({leg}): no `invalidate` is sent to the receiver, by a window of a member that wrote at the same time, \
         nor by taking either again: {:?}",
        order_world_requests(&keeper)
    );
    if keeping {
        let applied = applied_events(&keeper);
        for n in [1_i64, 20, 21, 30, 31] {
            assert_eq!(
                mirror_of(&applied, n),
                stored_of(&b, n),
                "CLAIM ({leg}): the events applied leave the receiver holding document {n} as B stores it"
            );
        }
    }
    later();
    drop_world_insert(&b, 9);
    let at = keeper.seen().len();
    fresh_pass(&b, node(0xBB)).await;
    assert!(
        drop_world_next_body_is(&keeper, at, 9),
        "CLAIM ({leg}, the witness): a later insert is the next body, with no `invalidate`: {:?}",
        drop_world_sent_since(&keeper, at)
    );
}

/// WH-54h, a receiver that KEEPS a token ([`field_windows_tell_no_one`]). GREEN today
/// and on the fixed build; the plant, the webhook time raised on every `field` apply that moves a document, dies at its
/// first CLAIM (the window's apply raises the time, and the receiver is sent an `invalidate`).
#[tokio::test]
async fn windows_of_two_writers_of_one_document_into_a_field_collection_tell_a_keeping_receiver_nothing()
 {
    field_windows_tell_no_one("wh4b_54h_k", "WH-54h", true).await;
}

/// WH-54h, a receiver with NO token. GREEN, as the keeping leg.
#[tokio::test]
async fn windows_of_two_writers_of_one_document_into_a_field_collection_tell_a_receiver_with_no_token_nothing()
 {
    field_windows_tell_no_one("wh4b_54h_n", "WH-54h", false).await;
}

// -- State held above the place, part 2: the notice alone (4.2), the drop with a span (4.3), the debt that travels ----
// -- (4.4), the repeated id (4.8), the held newer write (4.7), the stall (4.10), the cap's notice (4.12), --------------
// -- `Collected` (4.13) and a new subscription (4.14) -----------------------------------------------------------------
//
// The same rules as part 1: every row claims what the receiver is SENT or applies, a `premise` reads the test's own steps
// and what storage answers to them, and what the dispatcher sent or storage did to the world is a `CLAIM (.., setup
// read)`. Nothing here names a field or a function the fix adds. A claim is numbered `CLAIM (<row>, <n>)`; a leg with no
// token ends its label in `n`.

/// Whether the first event of `seen` is the notice: an `invalidate`, `StateApplied`.
fn opens_with_the_notice(seen: &Seen) -> bool {
    events_of(seen)
        .first()
        .is_some_and(|e| e["operationType"] == "invalidate" && e["reason"] == "StateApplied")
}

/// The first request `keeper` saw from index `at` on that the receiver applied and that carries document `id`'s event,
/// with its index.
fn the_request_carrying(keeper: &Keeper, at: usize, id: i64) -> Option<(usize, Seen)> {
    keeper
        .seen()
        .into_iter()
        .enumerate()
        .skip(at)
        .find(|(_, seen)| seen.status == 200 && ids_in(seen).contains(&id.to_string()))
}

/// The `eventId`s of the `invalidate` events a receiver that DROPS an id it has acted on acts on: each id once, in the
/// order it first came, from the requests that receiver answered `200`. A receiver with no token is sent no `from`, so
/// this is all it has to tell one notice from another (`docs/webhooks.md`, the id).
fn ids_acted_on(keeper: &Keeper) -> Vec<String> {
    let mut acted: Vec<String> = Vec::new();
    for seen in keeper.seen().iter().filter(|s| s.status == 200) {
        for event in invalidates_in(&events_of(seen)) {
            if let Some(id) = event["eventId"].as_str()
                && !acted.iter().any(|known| known == id)
            {
                acted.push(id.to_string());
            }
        }
    }
    acted
}

/// W writes document `n` of `shop.notes` (a `field` collection, made on W if it is not there) and B takes `shop.notes` by a
/// one-collection page, as state: B's `state_held` at W's origin is the write's, B logs no entry of it, and the page
/// grants B's witnessed vector nothing. Answers the write's stamp. PREMISE: B's `state_held` covers it.
fn a_page_of_notes(
    w: &kimmy_api::SharedState,
    b: &kimmy_api::SharedState,
    n: i64,
) -> kimmy_core::Stamp {
    a_page_of_notes_by(w, b, n, false)
}

/// W writes document `n` of `shop.notes` (a `field` collection, made on W if it is not there). Answers the collection and
/// the write's stamp, W's own entry of it.
fn a_note_written_on(
    w: &kimmy_api::SharedState,
    n: i64,
) -> (kimmy_storage::CollectionMeta, kimmy_core::Stamp) {
    later();
    let notes = w
        .engine
        .create_collection_with_policy("shop", "notes", kimmy_core::MergePolicy::Field, None)
        .unwrap_or_else(|_| w.engine.get_collection("shop", "notes").unwrap());
    w.engine.insert(&notes, doc! { "_id": n, "n": n }).unwrap();
    let written = own_entries(&w.engine)
        .into_iter()
        .filter(|e| e.collection == notes.id && e.doc_id == Some(kimmy_core::DocId::Int64(n)))
        .map(|e| e.stamp)
        .max()
        .expect("premise: W logs its write");
    (notes, written)
}

/// [`a_page_of_notes`], by a page of the WHOLE database where `whole` is asked: that page grants B the sender's vector, so
/// B's witnessed vector covers the write (the cap is at the top). W must hold nothing but `notes` then.
fn a_page_of_notes_by(
    w: &kimmy_api::SharedState,
    b: &kimmy_api::SharedState,
    n: i64,
    whole: bool,
) -> kimmy_core::Stamp {
    let (notes, written) = a_note_written_on(w, n);
    if whole {
        by_whole_pages(&b.engine, &w.engine);
    } else {
        by_pages(&b.engine, &w.engine, notes.id);
    }
    assert!(
        b.engine.state_held().unwrap().get(written.origin()) >= written.hlc
            && b.engine.oplog_entry(&written).unwrap().is_none(),
        "premise (`state_held`): B holds W's write of `notes` {n} as state, from the page, with no entry of it: {written:?}"
    );
    written
}

// -- 4.4 WH-4-7: a span the member holds as state and another member holds as an entry ----------------------------------

/// WH-4-7's world, with its `absorb_witnessed` PLANTED BY HAND. P makes `shop.orders` (`field`), so that P's last entry is
/// the creation; B takes the creation only and has a receiver (keeping, or with no token). P writes h (document 5) and B
/// takes `orders` by a one-collection page: B holds h as STATE, with no entry. B's witnessed vector is raised to P's by
/// `absorb_witnessed`, which stands for a peer's batch that raises the witnessed vector alone (a page of one collection
/// grants nothing, and an ordinary pull would bring h's entry too). B writes u (document 7, wanted) and passes once; with
/// `fails` the endpoint does not answer that send, so nothing is accepted. PREMISE: on B, `version[o] < h <= witnessed[o]`,
/// `state_held[o] >= h`, and B's log has no entry of h. Answers the directories, B, C (which holds every entry of P and of B), the receiver, h and u.
struct DebtWorld {
    _dirs: Vec<tempfile::TempDir>,
    b: kimmy_api::SharedState,
    c: kimmy_api::SharedState,
    keeper: Arc<Keeper>,
    h: kimmy_core::Stamp,
    u: kimmy_core::Stamp,
}

async fn a_span_held_as_state_and_a_member_that_holds_it_as_an_entry(
    id: &str,
    leg: &str,
    keeping: bool,
    fails: bool,
) -> DebtWorld {
    let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
    let (p, b, c) = (state_for(&dirs[0]), state_for(&dirs[1]), state_for(&dirs[2]));
    let on_p = field_orders(&p);
    replicate(&b, &p);
    let keeper = if keeping {
        keeping_receiver(&b, id, &[]).await
    } else {
        tokenless_receiver(&b, id, &[]).await
    };
    later();
    p.engine.insert(&on_p, doc! { "_id": 5_i64, "n": 5_i64 }).unwrap();
    let h = stamp_of(&p.engine, kimmy_core::OpKind::Insert, 5);
    by_pages(&b.engine, &p.engine, orders_id());
    b.engine.absorb_witnessed(&p.engine.witnessed_vector().unwrap()).unwrap();
    assert!(
        b.engine.version_vector().unwrap().get(h.origin()) < h.hlc
            && b.engine.witnessed_vector().unwrap().get(h.origin()) >= h.hlc
            && b.engine.state_held().unwrap().get(h.origin()) >= h.hlc
            && b.engine.oplog_entry(&h).unwrap().is_none(),
        "premise ({leg}): on B `version[o] < h <= witnessed[o]`, the top at o is at or above h, and B's log has no entry \
         of h: h {h:?}"
    );
    later();
    let u = drop_world_insert(&b, 7);
    if fails {
        keeper.script.lock().push_back(Answer::Silent);
    }
    fresh_pass(&b, node(0xBB)).await;
    replicate(&c, &p);
    replicate(&c, &b);
    DebtWorld { _dirs: dirs, b, c, keeper, h, u }
}

/// PREMISES on C, read after CLAIM 2: h is in C's log and under C's cap, and C's own top at P's origin is not above B's
/// place there.
fn c_holds_h_under_its_cap_and_its_top_is_not_above(
    c: &kimmy_api::SharedState,
    h: kimmy_core::Stamp,
    place: &kimmy_core::VersionVector,
    leg: &str,
) {
    assert!(
        c.engine.oplog_entry(&h).unwrap().is_some()
            && c.engine.witnessed_vector().unwrap().get(h.origin()) >= h.hlc
            && c.engine.state_held().unwrap().get(h.origin()) <= place.get(h.origin()),
        "premise ({leg}): h is in C's log and under C's cap, and C's top at P's origin is not above B's place: h {h:?}, \
         C's top {:?}, place {place:?}",
        c.engine.state_held().unwrap()
    );
}

/// WH-4-7, a receiver that KEEPS a token ([`DebtWorld`], planted by hand). B's pass delivers u. C holds every entry of
/// P and of B, h among them, and takes over. CLAIMS (WH-4-7): (1) the request that carries u opens with the notice,
/// `StateApplied`; (3) C sends no `invalidate`, and a later insert is C's next body. CLAIM (setup read) (2) between
/// them: the token the receiver was given stands at or above h at P's origin. RED before the fix at 1: u goes alone,
/// and nothing tells the receiver of h, which no later pass of C sends (C's place covers it). Plants: the notice after
/// the batch (1); a build that owes the span to C as well, or tells it again (3).
#[tokio::test]
async fn a_span_held_as_state_is_told_in_front_of_the_write_to_a_keeping_receiver_and_a_takeover_tells_nothing_more()
 {
    let (leg, id) = ("WH-4-7", "wh4b_47");
    let world =
        a_span_held_as_state_and_a_member_that_holds_it_as_an_entry(id, leg, true, false).await;
    let DebtWorld { b, c, keeper, h, u, .. } = world;
    let carried = the_request_carrying(&keeper, 0, 7);
    assert!(
        carried.as_ref().is_some_and(|(_, seen)| opens_with_the_notice(seen)),
        "CLAIM ({leg}, 1): the request that carries u ({u:?}) opens with the notice, StateApplied: {:?}",
        order_world_requests(&keeper)
    );
    let place = the_place_of(&b, id, &keeper, true);
    assert!(
        place.get(h.origin()) >= h.hlc,
        "CLAIM ({leg}, 2, setup read): the accepted token stands at or above h at P's origin: place {place:?}, h {h:?}"
    );
    c_holds_h_under_its_cap_and_its_top_is_not_above(&c, h, &place, leg);
    let at = keeper.seen().len();
    for _ in 0..3 {
        fresh_pass(&c, node(0xCC)).await;
    }
    assert_eq!(
        state_applied_applied(&keeper),
        1,
        "CLAIM ({leg}, 3): C, taking over, tells nothing more: {:?}",
        drop_world_sent_since(&keeper, at)
    );
    later();
    drop_world_insert(&c, 9);
    let at = keeper.seen().len();
    fresh_pass(&c, node(0xCC)).await;
    assert!(
        drop_world_next_body_is(&keeper, at, 9),
        "CLAIM ({leg}, 3, the witness): a later insert is C's next body, with no `invalidate`: {:?}",
        drop_world_sent_since(&keeper, at)
    );
}

/// WH-4-7n: WH-4-7 for a receiver with NO token. The place C takes over is the stored records' union, which B's accepted
/// delivery carried to its cap, over h. CLAIMS (WH-4-7n, 1), (2, setup read: the stored union stands at or above h at P's
/// origin) and (3), as WH-4-7. RED before the fix at 1. Plants as WH-4-7.
#[tokio::test]
async fn a_span_held_as_state_is_told_in_front_of_the_write_to_a_receiver_with_no_token_and_a_takeover_tells_nothing_more()
 {
    let (leg, id) = ("WH-4-7n", "wh4b_47n");
    let world =
        a_span_held_as_state_and_a_member_that_holds_it_as_an_entry(id, leg, false, false).await;
    let DebtWorld { b, c, keeper, h, u, .. } = world;
    let carried = the_request_carrying(&keeper, 0, 7);
    assert!(
        carried.as_ref().is_some_and(|(_, seen)| opens_with_the_notice(seen)),
        "CLAIM ({leg}, 1): the request that carries u ({u:?}) opens with the notice, StateApplied: {:?}",
        order_world_requests(&keeper)
    );
    let place = the_place_of(&b, id, &keeper, false);
    assert!(
        place.get(h.origin()) >= h.hlc,
        "CLAIM ({leg}, 2, setup read): the stored union stands at or above h at P's origin: union {place:?}, h {h:?}"
    );
    c_holds_h_under_its_cap_and_its_top_is_not_above(&c, h, &place, leg);
    let at = keeper.seen().len();
    for _ in 0..3 {
        fresh_pass(&c, node(0xCC)).await;
    }
    assert_eq!(
        state_applied_applied(&keeper),
        1,
        "CLAIM ({leg}, 3): C, taking over, tells nothing more: {:?}",
        drop_world_sent_since(&keeper, at)
    );
    later();
    drop_world_insert(&c, 9);
    let at = keeper.seen().len();
    fresh_pass(&c, node(0xCC)).await;
    assert!(
        drop_world_next_body_is(&keeper, at, 9),
        "CLAIM ({leg}, 3, the witness): a later insert is C's next body, with no `invalidate`: {:?}",
        drop_world_sent_since(&keeper, at)
    );
}

/// The claims of WH-4-7's leg (ii), for both receivers. B's send of u was not answered, so nothing was accepted and the
/// receiver holds nothing of B's. C takes over (three passes). CLAIM (`leg`, 1): some request C sent carries h, document
/// 5: C does not plan from a place B never had accepted. GREEN today and on the fixed build.
async fn c_sends_h_after_the_lost_send(world: DebtWorld, leg: &str) {
    let DebtWorld { c, keeper, h, .. } = world;
    let at = keeper.seen().len();
    for _ in 0..3 {
        fresh_pass(&c, node(0xCC)).await;
    }
    assert!(
        the_request_carrying(&keeper, at, 5).is_some(),
        "CLAIM ({leg}, 1): C sends h ({h:?}), document 5, since B's send was never accepted: {:?}",
        drop_world_sent_since(&keeper, at)
    );
}

/// WH-4-7 (ii), keeping, GREEN today. B's send of u (with the notice, on the fixed build) fails, so the receiver holds
/// nothing, and C takes over. CLAIM (WH-4-7ii, 1): C sends h. A keeping receiver's place is the token it was given, which
/// it never was, so the plant "the place recorded before the acceptance" cannot reach this leg; see WH-4-7iin.
#[tokio::test]
async fn a_write_whose_send_failed_does_not_hide_the_span_from_the_member_that_takes_over_a_keeping_receiver()
 {
    let (leg, id) = ("WH-4-7ii", "wh4b_47ii");
    let world =
        a_span_held_as_state_and_a_member_that_holds_it_as_an_entry(id, leg, true, true).await;
    c_sends_h_after_the_lost_send(world, leg).await;
}

/// WH-4-7 (ii)n, no token, GREEN today. As WH-4-7ii. Plant: the place recorded before the acceptance, so that C plans from
/// a union over h and sends nothing of it, dies at the claim.
#[tokio::test]
async fn a_write_whose_send_failed_does_not_hide_the_span_from_the_member_that_takes_over_a_receiver_with_no_token()
 {
    let (leg, id) = ("WH-4-7iin", "wh4b_47iin");
    let world =
        a_span_held_as_state_and_a_member_that_holds_it_as_an_entry(id, leg, false, true).await;
    c_sends_h_after_the_lost_send(world, leg).await;
}

/// `to` takes the whole of `from` by snapshot pages, as STATE, and is granted `from`'s version vector: a page of the whole
/// database grants the sender's vector, unlike the one-collection page of [`by_pages`], which grants nothing.
fn by_whole_pages(to: &Engine, from: &Engine) {
    let mut progress = kimmy_storage::SnapshotProgress::whole_database();
    let mut pages = 0;
    while !progress.is_complete() {
        let page = from.snapshot_page(progress.after().cloned(), progress.scope()).unwrap();
        kimmy_storage::test_pull::counted(
            &mut pages,
            8,
            to.apply_snapshot_page(from.node_id(), &mut progress, &page)
                .expect("premise: the page is taken"),
        );
    }
}

// -- 4.8 The repeated id, no token: a receiver that drops an id it has acted on -------------------------------------------

/// The world of 4.8, for a receiver with NO token. W makes `shop.orders` (`field`) with document 1; B takes it by entries
/// and has a receiver, whose first pass delivers document 1. In 4.8 the receiver is the one that drops an id it has acted
/// on ([`ids_acted_on`]): the notice that tells it to read again is told by its id alone, so two notices that share an
/// id are one notice. CLAIM (setup read): B delivers document 1. Answers the directories, W, B and the receiver. Each
/// row's label ends in the leg's own letter; every leg is a receiver with no token, so none takes an `n`.
async fn a_field_world_with_document_one_delivered(
    id: &str,
    leg: &str,
    keeping: bool,
) -> (Vec<tempfile::TempDir>, kimmy_api::SharedState, kimmy_api::SharedState, Arc<Keeper>) {
    let dirs: Vec<_> = (0..2).map(|_| tempfile::tempdir().unwrap()).collect();
    let (w, b) = (state_for(&dirs[0]), state_for(&dirs[1]));
    let on_w = field_orders(&w);
    w.engine.insert(&on_w, doc! { "_id": 1_i64, "n": 1_i64 }).unwrap();
    replicate(&b, &w);
    let keeper = if keeping {
        keeping_receiver(&b, id, &[]).await
    } else {
        tokenless_receiver(&b, id, &[]).await
    };
    fresh_pass(&b, node(0xBB)).await;
    assert_eq!(
        keeper.applied_ids(),
        vec!["1".to_string()],
        "CLAIM ({leg}, setup read): B delivers document 1"
    );
    (dirs, w, b, keeper)
}

/// [`a_field_world_with_document_one_delivered`] for a receiver with no token.
async fn a_receiver_with_no_token_that_dedupes_on_the_id(
    id: &str,
    leg: &str,
) -> (Vec<tempfile::TempDir>, kimmy_api::SharedState, kimmy_api::SharedState, Arc<Keeper>) {
    a_field_world_with_document_one_delivered(id, leg, false).await
}

/// The `clusterTime` of the last `invalidate` the receiver was sent (its `B`), as text; empty where none was sent.
fn the_b_of_the_last_notice(keeper: &Keeper) -> String {
    invalidates_sent(keeper)
        .last()
        .and_then(|e| e["clusterTime"].as_str().map(str::to_string))
        .unwrap_or_default()
}

/// 4.8 (i): two pages, each raising the top, with the union standing still between the two sends. W's page of `notes`
/// (document 1) lands on B and B passes; the receiver acts on the notice and the answer is LOST (`LostOnTheWay`), so the
/// member records nothing and the stored union does not move. W's page of `notes` (document 2), stamped above it, lands
/// and B passes again. PREMISE: the second write is stamped above the first (the top rises). CLAIMS (4.8i): (1) after the
/// first pass the receiver has acted on ONE id; (2, setup read) the stored union before the second send is the one before
/// the first (the lost answer wrote nothing), so the two ids can differ only by what is paid; (3) after the second pass
/// the receiver has acted on TWO ids, so it reads what the second page brought; (4) the second notice's `B`, its
/// `clusterTime`, is the owed top, B's `state_held` top; (5) two more passes act on nothing more. RED before the fix at
/// 1: a receiver with no token is told nothing. Plants: `B` and `<point>` from the stored union alone (3: the union
/// stands still, so the two ids are one); `B` not the owed top (4).
#[tokio::test]
async fn two_pages_with_the_union_standing_still_are_two_notices_to_a_receiver_that_drops_an_id_it_has_acted_on()
 {
    let (leg, id) = ("4.8i", "wh4b_48i");
    let (_dirs, w, b, keeper) = a_receiver_with_no_token_that_dedupes_on_the_id(id, leg).await;
    let first = a_page_of_notes(&w, &b, 1);
    let union_before = stored_union(&b.engine, id);
    keeper.script.lock().push_back(Answer::LostOnTheWay);
    fresh_pass(&b, node(0xBB)).await;
    assert_eq!(
        ids_acted_on(&keeper).len(),
        1,
        "CLAIM ({leg}, 1): after the first page the receiver acts on ONE notice: {:?}",
        order_world_requests(&keeper)
    );
    let second = a_page_of_notes(&w, &b, 2);
    assert!(
        second.hlc > first.hlc,
        "premise ({leg}): the second page's write is stamped above the first's: {first:?} then {second:?}"
    );
    let union_after = stored_union(&b.engine, id);
    assert_eq!(
        union_before, union_after,
        "CLAIM ({leg}, 2, setup read): the stored union stands still between the two sends: {union_before:?} then \
         {union_after:?}"
    );
    fresh_pass(&b, node(0xBB)).await;
    assert_eq!(
        ids_acted_on(&keeper).len(),
        2,
        "CLAIM ({leg}, 3): after the second page the receiver acts on a SECOND notice, with an id of its own: {:?}",
        order_world_requests(&keeper)
    );
    let top = top_hlc(&b.engine.state_held().unwrap());
    assert_eq!(
        the_b_of_the_last_notice(&keeper),
        top.to_string(),
        "CLAIM ({leg}, 4): the second notice's `B` is the owed top: {:?}",
        order_world_requests(&keeper)
    );
    for _ in 0..2 {
        fresh_pass(&b, node(0xBB)).await;
    }
    assert_eq!(
        ids_acted_on(&keeper).len(),
        2,
        "CLAIM ({leg}, 5): two more passes act on nothing more: {:?}",
        order_world_requests(&keeper)
    );
}

/// The world of 4.8 (ii) and (iii), for a receiver with no token: [`a_receiver_with_no_token_that_dedupes_on_the_id`], then
/// W writes Y (document 5 of `orders`) and, stamped above it, document 1 of `notes`; B takes `notes` by a page. Answers
/// the directories, W, B, the receiver, B's whole `state_held` vector and the row's mark of `orders`.
async fn a_top_told_and_a_page_that_raises_only_the_mark_to_come(
    id: &str,
    leg: &str,
) -> (
    Vec<tempfile::TempDir>,
    kimmy_api::SharedState,
    kimmy_api::SharedState,
    Arc<Keeper>,
    kimmy_core::VersionVector,
    Option<Hlc>,
) {
    let (dirs, w, b, keeper) = a_receiver_with_no_token_that_dedupes_on_the_id(id, leg).await;
    later();
    let on_w = w.engine.get_collection("shop", "orders").unwrap();
    w.engine.insert(&on_w, doc! { "_id": 5_i64, "n": 5_i64 }).unwrap();
    a_page_of_notes(&w, &b, 1);
    let (held, mark) = (b.engine.state_held().unwrap(), orders_applied_mark(&b));
    (dirs, w, b, keeper, held, mark)
}

/// The premise of 4.8 (ii) and (iii) after W's page of `orders` lands on B: Y stands on B, the row's mark of `orders` rose
/// above `mark`, and B's whole `state_held` vector is what it was (`held`), so only the mark can speak.
fn only_the_mark_rose(
    b: &kimmy_api::SharedState,
    held: &kimmy_core::VersionVector,
    mark: Option<Hlc>,
    leg: &str,
) {
    only_the_mark_rose_on(b, 5, held, mark, leg);
}

/// [`only_the_mark_rose`] for the page's document `id`.
fn only_the_mark_rose_on(
    b: &kimmy_api::SharedState,
    id: i64,
    held: &kimmy_core::VersionVector,
    mark: Option<Hlc>,
    leg: &str,
) {
    assert!(
        holds_in(&b.engine, "orders", id)
            && orders_applied_mark(b) > mark
            && b.engine.state_held().unwrap() == *held,
        "premise ({leg}): the page brought document {id} as state, the row's mark rose and `state_held` did not move: \
         mark {mark:?} then {:?}, `state_held` {held:?} then {:?}",
        orders_applied_mark(b),
        b.engine.state_held().unwrap()
    );
}

/// 4.8 (ii): page 2 raises ONLY the mark. W writes Y (document 5 of `orders`, a `field` collection) and then document 1 of
/// `notes`, stamped above it. B takes `notes` by a page and passes (told: the top). B then takes `orders` by a page: Y
/// comes as state, under the told top, so only the row's mark rises. B passes. PREMISE (the page): Y stands, the mark rose,
/// the top did not move. CLAIMS (4.8ii): (1) the first pass is acted on as ONE notice; (2) the second pass is acted on as a
/// SECOND notice, so the receiver reads what the page brought; (3) its `B` is the time told where no top is owed, the row's
/// mark. RED before the fix at 1. Plants: the mark not asked, with no token (2); `B` taken from the told top where no top is
/// owed (3). "The mark left out of `<point>`" cannot die here (the first notice paid the top, so the two ids differ in `B`
/// alone); it dies at 4.8iii.
#[tokio::test]
async fn a_page_that_raises_only_the_mark_is_a_second_notice_to_a_receiver_that_drops_an_id_it_has_acted_on()
 {
    let (leg, id) = ("4.8ii", "wh4b_48ii");
    let (_dirs, w, b, keeper, held, mark) =
        a_top_told_and_a_page_that_raises_only_the_mark_to_come(id, leg).await;
    fresh_pass(&b, node(0xBB)).await;
    assert_eq!(
        ids_acted_on(&keeper).len(),
        1,
        "CLAIM ({leg}, 1): the top is told: the receiver acts on ONE notice: {:?}",
        order_world_requests(&keeper)
    );
    by_pages(&b.engine, &w.engine, orders_id());
    only_the_mark_rose(&b, &held, mark, leg);
    fresh_pass(&b, node(0xBB)).await;
    assert_eq!(
        ids_acted_on(&keeper).len(),
        2,
        "CLAIM ({leg}, 2): the page that raised the mark is told: the receiver acts on a SECOND notice: {:?}",
        order_world_requests(&keeper)
    );
    let told = orders_applied_mark(&b).map(|m| m.to_string()).unwrap_or_default();
    assert_eq!(
        the_b_of_the_last_notice(&keeper),
        told,
        "CLAIM ({leg}, 3): the second notice's `B` is the row's mark, the time told where no top is owed: {:?}",
        order_world_requests(&keeper)
    );
}

/// 4.8 (iii): the notice is acted on and its answer is lost; a page that raises only the mark lands; the retry goes. The
/// world of (ii). The first send and an exact retry (nothing landed in between) are both answered by `LostOnTheWay`: the
/// receiver applied them, and the member recorded neither. B then takes `orders` by a page (only the mark rises), and
/// passes. CLAIMS (4.8iii): (1) the exact retry repeats the id, so the receiver has acted on ONE id after two sends (the
/// guard for retries: a clock's time hashed into the id would fail it); (2) the retry after the page carries an id of its
/// own, so the receiver acts on it and reads what the page brought; (3) two more passes act on nothing more. RED before
/// the fix at 1: nothing is told. Plant: the mark left out of `<point>` (2).
#[tokio::test]
async fn a_notice_acted_on_whose_answer_was_lost_is_a_new_notice_when_a_page_that_raises_only_the_mark_lands()
 {
    let (leg, id) = ("4.8iii", "wh4b_48iii");
    let (_dirs, w, b, keeper, held, mark) =
        a_top_told_and_a_page_that_raises_only_the_mark_to_come(id, leg).await;
    keeper.script.lock().push_back(Answer::LostOnTheWay);
    keeper.script.lock().push_back(Answer::LostOnTheWay);
    fresh_pass(&b, node(0xBB)).await;
    fresh_pass(&b, node(0xBB)).await;
    let sent = invalidates_sent(&keeper).len();
    assert!(
        sent == 2 && ids_acted_on(&keeper).len() == 1,
        "CLAIM ({leg}, 1): the exact retry repeats the id: two notices sent, ONE id acted on: {:?}",
        order_world_requests(&keeper)
    );
    by_pages(&b.engine, &w.engine, orders_id());
    only_the_mark_rose(&b, &held, mark, leg);
    fresh_pass(&b, node(0xBB)).await;
    assert_eq!(
        ids_acted_on(&keeper).len(),
        2,
        "CLAIM ({leg}, 2): the retry after the page carries an id of its own: {:?}",
        order_world_requests(&keeper)
    );
    for _ in 0..2 {
        fresh_pass(&b, node(0xBB)).await;
    }
    assert_eq!(
        ids_acted_on(&keeper).len(),
        2,
        "CLAIM ({leg}, 3): two more passes act on nothing more: {:?}",
        order_world_requests(&keeper)
    );
}

/// `to`, which holds nothing of `shop.orders` yet, takes everything `from` has logged: a life of the name, its drop and the
/// name made again. In one batch the drop leaves the first life's rows to the purge, and the second creation waits for
/// them, so the batch ends before it. The purge is finished on `to`, and the log is taken again. Nothing is made on `to`:
/// the new life it holds is `from`'s, at `from`'s stamp. PREMISE: it stands on `to`, made when `from` made it.
fn replicate_through_the_purge(
    to: &kimmy_api::SharedState,
    from: &kimmy_api::SharedState,
    leg: &str,
) {
    replicate(to, from);
    to.engine.finish_purges_now().unwrap();
    replicate(to, from);
    let made = |on: &kimmy_api::SharedState| {
        on.engine.get_collection("shop", "orders").map(|row| row.created).ok()
    };
    assert!(
        made(to).is_some() && made(to) == made(from),
        "premise ({leg}): the name made again stands on the member that took the log: {:?}, {:?}",
        made(to),
        made(from)
    );
}

/// 4.8 (iv), WORLD BUILT BY HAND: (iii) with a drop's event in place of the notice, and only the mark rising. W makes
/// `shop.orders` (`field`) with document 1; B takes it and delivers it (receiver with no token). B drops `orders` (T), its
/// removal completes, and the name is made again on B. Q takes B's new life by entries (the drop's record, the creation),
/// writes document 8 into it, and then document 1 of `notes`, stamped above it; B takes `notes` from Q by a
/// one-collection page BEFORE the first send, so the drop's event pays that top. B passes: the drop's event, answer
/// `LostOnTheWay`. B then takes `orders` from Q by a one-collection page (document 8 as state, under the top), and passes:
/// the retry. PREMISES: T is complete on B before the first send; after the second page document 8 stands on B, the row's
/// mark rose and `state_held`'s top did not move (only the mark can speak). CLAIMS (4.8iv): (1, setup read) the first send
/// is the drop's event, acted on once; (2) the retry, with only the mark risen in between, carries a different id and the
/// receiver acts on it. RED before the fix at 2: T and the union are as they were, so the id is the same and the receiver
/// drops it. Plant: what is paid hashed for the notice alone (2).
#[tokio::test]
async fn a_drops_event_whose_answer_was_lost_is_a_new_event_when_a_page_raises_only_the_mark_in_between()
 {
    let (leg, id) = ("4.8iv", "wh4b_48iv");
    let (_dirs, _w, b, keeper) = a_receiver_with_no_token_that_dedupes_on_the_id(id, leg).await;
    let dq = tempfile::tempdir().unwrap();
    let q = state_for(&dq);
    later();
    let (t, _) = drop_world_drop_on(&b);
    later();
    field_orders(&b);
    replicate_through_the_purge(&q, &b, leg);
    later();
    drop_world_insert(&q, 8);
    a_page_of_notes(&q, &b, 1);
    assert!(
        matches!(
            b.engine.removal_time("shop", "orders"),
            Ok(kimmy_storage::RemovalTime::Complete(complete)) if complete == t.hlc
        ),
        "premise ({leg}): T is complete on B before the first send: T {t:?}"
    );
    keeper.script.lock().push_back(Answer::LostOnTheWay);
    fresh_pass(&b, node(0xBB)).await;
    let dropped =
        invalidates_sent(&keeper).iter().filter(|e| e["reason"] == "CollectionDropped").count();
    assert!(
        dropped == 1 && ids_acted_on(&keeper).len() == 1,
        "CLAIM ({leg}, 1, setup read): the first send is the drop's event, acted on once: {:?}",
        order_world_requests(&keeper)
    );
    let (held, mark) = (b.engine.state_held().unwrap(), orders_applied_mark(&b));
    by_pages(&b.engine, &q.engine, orders_id());
    only_the_mark_rose_on(&b, 8, &held, mark, leg);
    fresh_pass(&b, node(0xBB)).await;
    assert_eq!(
        ids_acted_on(&keeper).len(),
        2,
        "CLAIM ({leg}, 2): the retry, with the mark risen in between, carries an id of its own: {:?}",
        order_world_requests(&keeper)
    );
}

// -- A read-again for collected changes, sent again after a write landed -------------------------------------------------
//
// The receiver keeps no token and drops an `invalidate` whose id it has acted on ([`ids_acted_on`]), as `docs/webhooks.md`
// lets it. The member sends `EventsNotRetained` where retention took changes the receiver was never sent, and once that
// is accepted it goes on from the place the event stands for. A write that lands after the receiver read, and before the
// event is sent again or sent by another member, must reach it: in a body, or by an event with an id of its own.
//
// Labels as everywhere here: a `premise` reads the test's own steps and what storage answers to them; a `CLAIM (setup
// read)` reads what the dispatcher sent or recorded on the way to the row's own claims.

/// PREMISE: `state` holds nothing as state alone (`state_held` is empty) and `shop.orders` has no mark a webhook
/// reads, so no `invalidate` pays anything, and two of them differ only by what delivery stands at. `when` names
/// the step.
fn owes_no_state(state: &kimmy_api::SharedState, leg: &str, when: &str) {
    let held = state.engine.state_held().unwrap();
    let mark = state.engine.get_collection("shop", "orders").unwrap().mark.for_webhooks();
    assert!(
        held.is_empty() && mark.is_none(),
        "premise ({leg}, {when}): nothing is held as state alone and no mark stands: {held:?}, {mark:?}"
    );
}

/// A retention pass on `state`, which removes every entry of its log but the newest. PREMISE: `gone` is removed,
/// and `newest` still stands.
fn retention_takes(
    state: &kimmy_api::SharedState,
    gone: &kimmy_core::Stamp,
    newest: &kimmy_core::Stamp,
    leg: &str,
) {
    retention_now(state);
    assert!(
        !state.engine.has_oplog_entry(gone).unwrap()
            && state.engine.has_oplog_entry(newest).unwrap(),
        "premise ({leg}): retention took the entry {gone:?} and left the newest, {newest:?}"
    );
}

/// CLAIM (setup read): the stored union of `id`'s progress records on `state` is `before`, the one the first send
/// is planned from: nothing was recorded here since, and no other member's record came.
fn the_union_stands_still(
    state: &kimmy_api::SharedState,
    id: &str,
    before: &kimmy_core::VersionVector,
    leg: &str,
) {
    let now = stored_union(&state.engine, id);
    assert_eq!(
        &now, before,
        "CLAIM ({leg}, setup read): the stored union is still the one the first send is planned from"
    );
}

/// CLAIM (`leg`, `claim`): since request `at` the receiver was sent `sends` requests, each ONE `invalidate`,
/// `EventsNotRetained`, alone, and it has acted on ONE id in all.
fn the_read_agains_are_one_id(keeper: &Keeper, at: usize, sends: usize, leg: &str, claim: &str) {
    let sent: Vec<Seen> = keeper.seen().into_iter().skip(at).collect();
    assert!(
        sent.len() == sends
            && sent.iter().all(a_read_again_alone)
            && ids_acted_on(keeper).len() == 1,
        "CLAIM ({leg}, {claim}): EventsNotRetained, alone, sent {sends} time(s), and ONE id acted on: {:?}",
        order_world_requests(keeper)
    );
}

/// CLAIM (`leg`, `claim`) of WH5-a, WH5-s and WH5-t: the receiver, which had acted on one id before document 4 was
/// written, was sent document 4, or has acted on a second id since, so it read the collection with document 4 in it.
fn document_four_is_told(keeper: &Keeper, leg: &str, claim: &str) {
    assert!(
        the_request_carrying(keeper, 0, 4).is_some() || ids_acted_on(keeper).len() > 1,
        "CLAIM ({leg}, {claim}): document 4 is sent, or a SECOND id is acted on after it was written: {:?}",
        order_world_requests(keeper)
    );
}

/// CLAIM (`leg`, the witness): delivery goes on. Document `id`, written on B now, is the next body, with no
/// `invalidate`.
async fn the_next_write_is_the_next_body(
    b: &kimmy_api::SharedState,
    keeper: &Keeper,
    id: i64,
    leg: &str,
) {
    later();
    drop_world_insert(b, id);
    let at = keeper.seen().len();
    fresh_pass(b, node(0xBB)).await;
    assert!(
        drop_world_next_body_is(keeper, at, id),
        "CLAIM ({leg}, the witness): document {id} is the next body, with no `invalidate`: {:?}",
        drop_world_sent_since(keeper, at)
    );
}

/// The end of WH5-v and WH5-e. B passes three times, and three times more. CLAIMS: (`leg`, the second read-again)
/// the receiver has acted on TWO ids; (`leg`, quiet after it) the last three passes send no `invalidate`; (`leg`,
/// the witness) document 6 is the next body.
async fn a_second_read_again_and_then_quiet(
    b: &kimmy_api::SharedState,
    keeper: &Keeper,
    leg: &str,
) {
    for _ in 0..3 {
        fresh_pass(b, node(0xBB)).await;
    }
    assert_eq!(
        ids_acted_on(keeper).len(),
        2,
        "CLAIM ({leg}, the second read-again): what retention took since is told, with an id of its own: {:?}",
        order_world_requests(keeper)
    );
    let sent = invalidates_sent(keeper).len();
    for _ in 0..3 {
        fresh_pass(b, node(0xBB)).await;
    }
    assert_eq!(
        invalidates_sent(keeper).len(),
        sent,
        "CLAIM ({leg}, quiet after it): three more passes send no `invalidate`: {:?}",
        order_world_requests(keeper)
    );
    the_next_write_is_the_next_body(b, keeper, 6, leg).await;
}

/// WH5-a. The world of WH-9r (5) ([`id_world_tokenless_collected`]): B stands at A's record, retention took
/// document 2 on B, and document 3 stands. B's read-again and an exact retry are both acted on and their answers
/// lost. B writes document 4 and passes four times. PREMISES: B owes no state, before the first send and after
/// the write. CLAIMS (WH5-a): (1) two sends, ONE id acted on: an exact retry repeats the id; (setup read) the
/// stored union is the one of the first send; (2) document 4 is sent, or a second id is acted on; (the witness)
/// document 5 is the next body. RED before the fix at 2: the third send has the first one's id, so the receiver
/// drops it, and the record moves over document 4. Plants: the id of the place kept and the record moved to the
/// new cap (2); a clock's time in the id (1).
#[tokio::test]
async fn a_write_made_before_the_retry_of_a_read_again_is_told_to_a_receiver_with_no_token() {
    let (leg, id) = ("WH5-a", "wh5_5a");
    let (_dirs, b, keeper) = id_world_tokenless_collected(id, true).await;
    owes_no_state(&b, leg, "before the first send");
    let union = stored_union(&b.engine, id);
    let at = keeper.seen().len();
    keeper.script.lock().extend([Answer::LostOnTheWay, Answer::LostOnTheWay]);
    fresh_pass(&b, node(0xBB)).await;
    fresh_pass(&b, node(0xBB)).await;
    the_read_agains_are_one_id(&keeper, at, 2, leg, "1");
    later();
    drop_world_insert(&b, 4);
    owes_no_state(&b, leg, "after the write");
    the_union_stands_still(&b, id, &union, leg);
    for _ in 0..4 {
        fresh_pass(&b, node(0xBB)).await;
    }
    document_four_is_told(&keeper, leg, "2");
    the_next_write_is_the_next_body(&b, &keeper, 5, leg).await;
}

/// WH5-b. The world of 4.8: B has delivered document 1, and a page of `notes` leaves it owing a top, W's write. B's
/// notice is acted on and its answer lost. B writes documents 2 and 3 of `orders`, retention takes 2, and B passes
/// twice. PREMISES: 2's entry is gone and 3's stands; at the notice and after retention B owes exactly that top,
/// with no mark of `orders`; the top is above B's cap. CLAIMS (WH5-b): (setup read) the first send is ONE notice,
/// `StateApplied`, acted on once; the stored union is the one of the notice; B's next request is `EventsNotRetained`,
/// alone; (1) the receiver acts on a SECOND id (2 can no longer be sent, so only an event can tell it); then the
/// id's form: `B` is the owed top, and `<point>` is of the union, the top paid, and the place, B's cap at that
/// pass without the top; (the witness) document 4 is the next body. RED before the fix at 1: the union, the owed top
/// and `B` are the notice's, so the two events have one id. Plants: the place left out of the id, or hashed only
/// where nothing is owed (1); the owed top joined to the place (the form).
#[tokio::test]
async fn a_read_again_after_a_notice_whose_answer_was_lost_has_an_id_of_its_own() {
    let (leg, id) = ("WH5-b", "wh5_5b");
    let (_dirs, w, b, keeper) = a_receiver_with_no_token_that_dedupes_on_the_id(id, leg).await;
    let top = a_page_of_notes(&w, &b, 1);
    let mut tops = kimmy_core::VersionVector::new();
    tops.insert(top.origin(), top.hlc);
    let owes_the_top_alone = |when: &str| {
        let held = b.engine.state_held().unwrap();
        let mark = b.engine.get_collection("shop", "orders").unwrap().mark.for_webhooks();
        assert!(
            held == tops && mark.is_none(),
            "premise ({leg}, {when}): B holds W's write alone as state, and `orders` has no mark: {held:?}, {mark:?}"
        );
    };
    owes_the_top_alone("at the notice");
    let union = stored_union(&b.engine, id);
    keeper.script.lock().push_back(Answer::LostOnTheWay);
    fresh_pass(&b, node(0xBB)).await;
    assert!(
        invalidates_sent(&keeper).len() == 1
            && state_applied_applied(&keeper) == 1
            && ids_acted_on(&keeper).len() == 1,
        "CLAIM ({leg}, setup read): the first send is ONE notice, StateApplied, acted on: {:?}",
        order_world_requests(&keeper)
    );
    later();
    let two = drop_world_insert(&b, 2);
    later();
    let three = drop_world_insert(&b, 3);
    retention_takes(&b, &two, &three, leg);
    owes_the_top_alone("after retention");
    the_union_stands_still(&b, id, &union, leg);
    let place = b.engine.witnessed_vector().unwrap();
    assert!(
        place.get(top.origin()) < top.hlc,
        "premise ({leg}): the top is above B's cap, so the place does not hold it: {top:?}, {place:?}"
    );
    let at = keeper.seen().len();
    fresh_pass(&b, node(0xBB)).await;
    let sent: Vec<Seen> = keeper.seen().into_iter().skip(at).collect();
    assert!(
        sent.len() == 1 && a_read_again_alone(&sent[0]),
        "CLAIM ({leg}, setup read): B's next request is EventsNotRetained, alone: {:?}",
        order_world_requests(&keeper)
    );
    fresh_pass(&b, node(0xBB)).await;
    assert_eq!(
        ids_acted_on(&keeper).len(),
        2,
        "CLAIM ({leg}, 1): the receiver acts on a SECOND id, the one of EventsNotRetained: {:?}",
        order_world_requests(&keeper)
    );
    assert_the_invalidate(
        &id_world_the_one_invalidate(&sent[0], leg),
        "EventsNotRetained",
        top.hlc,
        &point_of_union_tops_and_place(&union, &tops, &place),
        orders_id(),
        leg,
    );
    the_next_write_is_the_next_body(&b, &keeper, 4, leg).await;
}

/// WH5-t. A takeover, with no failed send. A delivers document 1 and writes 2 and 3; B takes A's log, its record
/// among it; retention takes 2 on each. A's read-again is accepted and recorded on A, and nothing of A reaches
/// B after that. B writes document 4 and passes three times. PREMISES: 2's entry is gone and 3's stands, on each
/// member; neither owes state. CLAIMS (WH5-t): (setup read) A delivers document 1; B's stored union is the one A
/// plans from; A sends ONE read-again, acted on once, and A's record moves to document 3; B's union has not moved;
/// (1) document 4 is sent, or a second id is acted on; (the witness) document 5 is B's next body. RED before the
/// fix at 1: B plans from A's old record and sends A's id, so the receiver drops it, and B's record moves over
/// document 4. Plant: the place left out of the id (1).
#[tokio::test]
async fn a_write_on_the_member_that_takes_over_is_told_after_the_first_members_read_again() {
    let (leg, id) = ("WH5-t", "wh5_5t");
    let dirs: Vec<_> = (0..2).map(|_| tempfile::tempdir().unwrap()).collect();
    let (a, b) = (state_for(&dirs[0]), state_for(&dirs[1]));
    let keeper = tokenless_receiver(&a, id, &[]).await;
    insert(&a, 1);
    fresh_pass(&a, node(0xAA)).await;
    assert_eq!(
        keeper.applied_ids(),
        vec!["1".to_string()],
        "CLAIM ({leg}, setup read): A delivers document 1"
    );
    later();
    let two = drop_world_insert(&a, 2);
    later();
    let three = drop_world_insert(&a, 3);
    replicate(&b, &a);
    for member in [&a, &b] {
        retention_takes(member, &two, &three, leg);
        owes_no_state(member, leg, "before A's send");
    }
    let union = stored_union(&a.engine, id);
    the_union_stands_still(&b, id, &union, leg);
    let at = keeper.seen().len();
    fresh_pass(&a, node(0xAA)).await;
    the_read_agains_are_one_id(&keeper, at, 1, leg, "setup read");
    assert!(
        stored_union(&a.engine, id).get(three.origin()) >= three.hlc,
        "CLAIM ({leg}, setup read): A's event is accepted, and A's record moves to document 3"
    );
    later();
    drop_world_insert(&b, 4);
    owes_no_state(&b, leg, "after the write");
    the_union_stands_still(&b, id, &union, leg);
    for _ in 0..3 {
        fresh_pass(&b, node(0xBB)).await;
    }
    document_four_is_told(&keeper, leg, "1");
    the_next_write_is_the_next_body(&b, &keeper, 5, leg).await;
}

/// WH5-s. WH5-a's world, with a restart. B's read-again is acted on and its answer lost. B writes document 4,
/// restarts, and passes three times. PREMISES: B owes no state, before the first send and after the restart. CLAIMS
/// (WH5-s): (setup read) the first send is ONE read-again, acted on; the stored union is the one of that send;
/// (1) document 4 is sent, or a second id is acted on; (the witness) document 5 is the next body. RED before the
/// fix at 1, as WH5-a. Plant: the place left out of the id (1): what a member keeps of the first send in memory is
/// gone.
#[tokio::test]
async fn a_write_made_before_a_restart_and_the_retry_of_a_read_again_is_told() {
    let (leg, id) = ("WH5-s", "wh5_5s");
    let (dirs, b, keeper) = id_world_tokenless_collected(id, true).await;
    owes_no_state(&b, leg, "before the first send");
    let union = stored_union(&b.engine, id);
    let at = keeper.seen().len();
    keeper.script.lock().push_back(Answer::LostOnTheWay);
    fresh_pass(&b, node(0xBB)).await;
    the_read_agains_are_one_id(&keeper, at, 1, leg, "setup read");
    later();
    drop_world_insert(&b, 4);
    let b = order_world_restart(b, &dirs[1]);
    owes_no_state(&b, leg, "after the restart");
    the_union_stands_still(&b, id, &union, leg);
    for _ in 0..3 {
        fresh_pass(&b, node(0xBB)).await;
    }
    document_four_is_told(&keeper, leg, "1");
    the_next_write_is_the_next_body(&b, &keeper, 5, leg).await;
}

/// WH5-v. WH5-a's world, and retention goes on. B's read-again is acted on and its answer lost. B writes documents
/// 4 and 5, and retention takes 4. B passes once, then as [`a_second_read_again_and_then_quiet`]. PREMISES:
/// 4's entry is gone and 5's stands; B owes no state, before the first send and after retention. CLAIMS (WH5-v):
/// (setup read) the stored union is the one of the first send; (1) two sends, ONE id acted on: the retry repeats
/// the id although retention has passed the place it names; (the second read-again) the receiver then acts on a
/// SECOND id, so it reads 4 and 5; (quiet after it); (the witness) document 6 is the next body. RED before the fix
/// at the second read-again: the retry's acceptance moves the record over 4 and 5. Plants: a new place where
/// retention has passed the old one (1); the record moved to the new cap (the second).
#[tokio::test]
async fn a_read_again_that_retention_overtakes_keeps_its_id_and_a_second_one_follows() {
    let (leg, id) = ("WH5-v", "wh5_5v");
    let (_dirs, b, keeper) = id_world_tokenless_collected(id, true).await;
    owes_no_state(&b, leg, "before the first send");
    let union = stored_union(&b.engine, id);
    let at = keeper.seen().len();
    keeper.script.lock().push_back(Answer::LostOnTheWay);
    fresh_pass(&b, node(0xBB)).await;
    later();
    let four = drop_world_insert(&b, 4);
    later();
    let five = drop_world_insert(&b, 5);
    retention_takes(&b, &four, &five, leg);
    owes_no_state(&b, leg, "after retention");
    the_union_stands_still(&b, id, &union, leg);
    fresh_pass(&b, node(0xBB)).await;
    the_read_agains_are_one_id(&keeper, at, 2, leg, "1");
    a_second_read_again_and_then_quiet(&b, &keeper, leg).await;
}

/// WH5-r. The slow receiver: WH5-a's world, a busy member, and a receiver whose answers come too late. B's
/// read-again is sent three times, each acted on and its answer lost, and after each send B writes a document:
/// 4, 5 and 6. The fourth send is answered, and B passes three times more. PREMISES: B owes no state, before the
/// first send and after the writes. CLAIMS (WH5-r): (setup read) the stored union is the one of the first send;
/// (1) four sends, ONE id acted on: a receiver that reads before it answers does not read again at every retry;
/// (2) documents 4, 5 and 6 are each sent. RED before the fix at 2: the fourth send's acceptance moves the
/// record over all three. Plants: the place not kept between passes (1); the id of the place kept and the record
/// moved to the new cap (2).
#[tokio::test]
async fn a_read_again_retried_while_writes_land_keeps_its_id_and_each_write_is_sent() {
    let (leg, id) = ("WH5-r", "wh5_5r");
    let (_dirs, b, keeper) = id_world_tokenless_collected(id, true).await;
    owes_no_state(&b, leg, "before the first send");
    let union = stored_union(&b.engine, id);
    let at = keeper.seen().len();
    for written in 4..=6 {
        keeper.script.lock().push_back(Answer::LostOnTheWay);
        fresh_pass(&b, node(0xBB)).await;
        later();
        drop_world_insert(&b, written);
    }
    owes_no_state(&b, leg, "after the writes");
    the_union_stands_still(&b, id, &union, leg);
    fresh_pass(&b, node(0xBB)).await;
    the_read_agains_are_one_id(&keeper, at, 4, leg, "1");
    for _ in 0..3 {
        fresh_pass(&b, node(0xBB)).await;
    }
    assert!(
        (4..=6).all(|written| the_request_carrying(&keeper, at, written).is_some()),
        "CLAIM ({leg}, 2): documents 4, 5 and 6 are each sent: {:?}",
        order_world_requests(&keeper)
    );
}

/// WH5-d, a guard: the drop's event. WH-4h's world: document 1 is delivered and `orders` is dropped (T). The
/// drop's event is acted on and its answer lost. The name is made again, document 2 is written, and three passes
/// run. PREMISE: T is complete before the retry, and below document 2. CLAIMS (WH5-d): (1) two sends of the drop's
/// event, alone, and ONE id acted on; (2) document 2 is the next body after the retry. GREEN before and after:
/// the event's record stops before the first wanted change above T. Plant: the drop's event moves the record to
/// the cap (2).
#[tokio::test]
async fn a_write_made_before_the_retry_of_a_drops_event_is_sent_after_it() {
    let (leg, id) = ("WH5-d", "wh5_5d");
    let dir = tempfile::tempdir().unwrap();
    let b = state_for(&dir);
    document_orders(&b);
    let keeper = tokenless_receiver(&b, id, &[]).await;
    drop_world_insert(&b, 1);
    fresh_pass(&b, node(0xBB)).await;
    assert_eq!(
        keeper.applied_ids(),
        vec!["1".to_string()],
        "CLAIM ({leg}, setup read): document 1 is delivered"
    );
    later();
    let t = drop_orders(&b);
    let at = keeper.seen().len();
    keeper.script.lock().push_back(Answer::LostOnTheWay);
    fresh_pass(&b, node(0xBB)).await;
    later();
    document_orders(&b);
    let two = drop_world_insert(&b, 2);
    assert!(t.hlc < two.hlc, "premise ({leg}): document 2 is written above T: T {t:?}, 2 {two:?}");
    assert!(
        matches!(
            b.engine.removal_time("shop", "orders"),
            Ok(kimmy_storage::RemovalTime::Complete(complete)) if complete == t.hlc
        ),
        "premise ({leg}): T is complete before the retry: T {t:?}"
    );
    for _ in 0..3 {
        fresh_pass(&b, node(0xBB)).await;
    }
    let sent: Vec<Vec<Value>> = keeper.seen().iter().skip(at).take(2).map(events_of).collect();
    assert!(
        sent.len() == 2
            && sent.iter().all(|e| e.len() == 1 && e[0]["reason"] == "CollectionDropped")
            && ids_acted_on(&keeper).len() == 1,
        "CLAIM ({leg}, 1): the retry repeats the drop's event, alone, and ONE id is acted on: {:?}",
        order_world_requests(&keeper)
    );
    assert!(
        drop_world_next_body_is(&keeper, at + 2, 2),
        "CLAIM ({leg}, 2): document 2 is the next body after the retry: {:?}",
        drop_world_sent_since(&keeper, at)
    );
}

/// WH5-n, a guard: the notice. WH5-b's world, with no retention: B's notice is acted on and its answer lost,
/// B writes document 2 and passes twice. CLAIMS (WH5-n): (setup read) the first send is ONE notice, acted on;
/// (1) the retry repeats the id: two notices sent, ONE id acted on; (2) document 2 is sent. GREEN before and
/// after: the retry goes in front of document 2, in one body. Plant: the notice goes alone on a retry and moves
/// the record to the cap (2).
#[tokio::test]
async fn a_write_made_before_the_retry_of_a_notice_is_sent_to_a_receiver_with_no_token() {
    let (leg, id) = ("WH5-n", "wh5_5n");
    let (_dirs, w, b, keeper) = a_receiver_with_no_token_that_dedupes_on_the_id(id, leg).await;
    a_page_of_notes(&w, &b, 1);
    let at = keeper.seen().len();
    keeper.script.lock().push_back(Answer::LostOnTheWay);
    fresh_pass(&b, node(0xBB)).await;
    assert!(
        state_applied_applied(&keeper) == 1 && ids_acted_on(&keeper).len() == 1,
        "CLAIM ({leg}, setup read): the first send is ONE notice, StateApplied, acted on: {:?}",
        order_world_requests(&keeper)
    );
    later();
    drop_world_insert(&b, 2);
    for _ in 0..2 {
        fresh_pass(&b, node(0xBB)).await;
    }
    assert!(
        state_applied_applied(&keeper) == 2
            && invalidates_sent(&keeper).len() == 2
            && ids_acted_on(&keeper).len() == 1,
        "CLAIM ({leg}, 1): the retry repeats the notice's id: two sent, ONE id acted on: {:?}",
        order_world_requests(&keeper)
    );
    assert!(
        the_request_carrying(&keeper, at, 2).is_some(),
        "CLAIM ({leg}, 2): document 2 is sent: {:?}",
        order_world_requests(&keeper)
    );
}

/// WH5-e, a guard: two read-agains in a row, every send answered. WH5-a's world: B's read-again is accepted. B writes
/// documents 4 and 5, and retention takes 4 before a pass; then [`a_second_read_again_and_then_quiet`]. PREMISE:
/// 4's entry is gone and 5's stands. CLAIMS (WH5-e): (setup read) the first send is ONE read-again, acted on;
/// (the second read-again) the receiver acts on TWO ids; (quiet after it); (the witness) document 6 is the next
/// body. GREEN before and after: the accepted event moved the union, so the second has an id of its own. Plant:
/// a place kept past the acceptance.
#[tokio::test]
async fn changes_collected_after_an_accepted_read_again_are_told_by_a_second_one() {
    let (leg, id) = ("WH5-e", "wh5_5e");
    let (_dirs, b, keeper) = id_world_tokenless_collected(id, true).await;
    let at = keeper.seen().len();
    fresh_pass(&b, node(0xBB)).await;
    the_read_agains_are_one_id(&keeper, at, 1, leg, "setup read");
    later();
    let four = drop_world_insert(&b, 4);
    later();
    let five = drop_world_insert(&b, 5);
    retention_takes(&b, &four, &five, leg);
    a_second_read_again_and_then_quiet(&b, &keeper, leg).await;
}

/// N writes documents `first` and `first + 1` into `orders`, and B takes what it has not witnessed of N's own entries, by a
/// batch. Then retention on B takes `first` and leaves the other, the newest entry of B's log. PREMISES: B has witnessed
/// both; the first one's entry is gone and the other's stands.
fn two_writes_of_n_and_retention_takes_the_first(
    n: &kimmy_api::SharedState,
    b: &kimmy_api::SharedState,
    first: i64,
    leg: &str,
) {
    later();
    let gone = drop_world_insert(n, first);
    later();
    let newest = drop_world_insert(n, first + 1);
    takes_what_it_lacks_of(b, n, &newest, leg);
    retention_takes(b, &gone, &newest, leg);
}

/// `to` takes by a batch the entries of `from`'s own origin that it has not witnessed. PREMISE: it has then witnessed
/// `newest`.
fn takes_what_it_lacks_of(
    to: &kimmy_api::SharedState,
    from: &kimmy_api::SharedState,
    newest: &kimmy_core::Stamp,
    leg: &str,
) {
    let seen = to.engine.witnessed_vector().unwrap().get(from.engine.origin());
    let lacks: Vec<_> =
        own_entries(&from.engine).into_iter().filter(|e| e.stamp.hlc > seen).collect();
    to.engine.apply_batch(&lacks).unwrap();
    assert!(
        to.engine.witnessed_vector().unwrap().get(newest.origin()) >= newest.hlc,
        "premise ({leg}): the batch is taken through {newest:?}"
    );
}

/// A progress record of `id` on `state`, PLANTED BY HAND under the name of `member`, which no test member is: delivered
/// through `hlc` at `origin`, and nothing at any other origin.
fn a_record_planted_by_hand(
    state: &kimmy_api::SharedState,
    id: &str,
    member: NodeId,
    origin: kimmy_core::Origin,
    hlc: Hlc,
) {
    let progress = state
        .engine
        .get_collection("__kimmy", dispatch::PROGRESS_COLLECTION)
        .expect("CLAIM (setup read): the member keeps its progress");
    let mut delivered = bson::Document::new();
    delivered.insert(
        origin.to_string(),
        bson::Binary {
            subtype: bson::spec::BinarySubtype::Generic,
            bytes: hlc.to_bytes().to_vec(),
        },
    );
    state
        .engine
        .insert(&progress, doc! { "_id": format!("{id}:{member}"), "delivered": delivered })
        .unwrap();
}

/// WH5-p. An accepted read-again that leaves the stored union still, and a second one owed after it. **The world is
/// PLANTED BY HAND:** the records of two members that no test member is, "a time far ahead" standing for records that
/// cover B's cap. WH5-a's world, and B's first read-again is accepted, so B has a record of its own. A new member N takes
/// B by whole pages and writes documents 4 and 5; B takes N's entries, and retention takes 4. On B two records are
/// planted: X's, far ahead at B's origin, which B adopts (it covers B's own record), and Y's, far ahead at N's origin
/// and nothing at B's, which B does not adopt. So the union covers B's cap, and B's place is below 4. B passes once,
/// answered. N writes 6 and 7, B takes them, retention takes 6, and B passes three times. PREMISES: 4's and 6's entries
/// are gone and 5's and 7's stand; B owes no state, before each read-again. CLAIMS (WH5-p): (setup read) the first send
/// is ONE read-again, acted on; the union covers B's cap; the second send is a read-again with a SECOND id, and its
/// acceptance leaves the union still; (1) the receiver has acted on THREE ids, so it reads 6; (2) three more passes send
/// no `invalidate`; (the witness) document 8, written on N since X covers whatever B writes, is the next body. RED before
/// the fix at 1: the union is the second send's and the id names nothing else, so the third has its id. Plant: the place
/// kept past the acceptance (1).
#[tokio::test]
async fn a_read_again_owed_after_one_that_left_the_union_still_has_an_id_of_its_own() {
    let (leg, id) = ("WH5-p", "wh5_5p");
    let (_dirs, b, keeper) = id_world_tokenless_collected(id, true).await;
    let at = keeper.seen().len();
    fresh_pass(&b, node(0xBB)).await;
    the_read_agains_are_one_id(&keeper, at, 1, leg, "setup read");
    let dir = tempfile::tempdir().unwrap();
    let n = state_for(&dir);
    by_whole_pages(&n.engine, &b.engine);
    two_writes_of_n_and_retention_takes_the_first(&n, &b, 4, leg);
    let ahead = Hlc::new(kimmy_storage::physical_now_ms() + 86_400_000, 0);
    a_record_planted_by_hand(&b, id, node(0xE1), b.engine.origin(), ahead);
    a_record_planted_by_hand(&b, id, node(0xE2), n.engine.origin(), ahead);
    owes_no_state(&b, leg, "before the second read-again");
    let (union, cap) = (stored_union(&b.engine, id), b.engine.witnessed_vector().unwrap());
    assert!(
        union.covers(&cap),
        "CLAIM ({leg}, setup read): the stored union covers B's cap at every origin: {union:?}, {cap:?}"
    );
    fresh_pass(&b, node(0xBB)).await;
    let sent: Vec<Seen> = keeper.seen().into_iter().skip(at).collect();
    assert!(
        sent.len() == 2 && sent.iter().all(a_read_again_alone) && ids_acted_on(&keeper).len() == 2,
        "CLAIM ({leg}, setup read): the second send is EventsNotRetained, alone, with a SECOND id: {:?}",
        order_world_requests(&keeper)
    );
    assert_eq!(
        stored_union(&b.engine, id),
        union,
        "CLAIM ({leg}, setup read): the acceptance of the second read-again leaves the union still"
    );
    two_writes_of_n_and_retention_takes_the_first(&n, &b, 6, leg);
    owes_no_state(&b, leg, "before the third read-again");
    for _ in 0..3 {
        fresh_pass(&b, node(0xBB)).await;
    }
    assert_eq!(
        ids_acted_on(&keeper).len(),
        3,
        "CLAIM ({leg}, 1): what retention took since is told, with a THIRD id: {:?}",
        order_world_requests(&keeper)
    );
    let told = invalidates_sent(&keeper).len();
    for _ in 0..3 {
        fresh_pass(&b, node(0xBB)).await;
    }
    assert_eq!(
        invalidates_sent(&keeper).len(),
        told,
        "CLAIM ({leg}, 2): three more passes send no `invalidate`: {:?}",
        order_world_requests(&keeper)
    );
    later();
    let eight = drop_world_insert(&n, 8);
    takes_what_it_lacks_of(&b, &n, &eight, leg);
    let at = keeper.seen().len();
    fresh_pass(&b, node(0xBB)).await;
    assert!(
        drop_world_next_body_is(&keeper, at, 8),
        "CLAIM ({leg}, the witness): document 8 is the next body, with no `invalidate`: {:?}",
        drop_world_sent_since(&keeper, at)
    );
}

// -- 4.3 A drop and a span together: WH-16 and the `field` row's leg v ---------------------------------------------------

/// The shapes of WH-16's world: a wanted entry above T (`Plain`, leg 1), one at or below T with the cap at the top
/// (`WholePage`, leg (ii)), two writes of one document above T (`Newer`, leg (iii)), and, for WH-59, none of x but h of
/// another origin, above T and below the top, held (`Held`).
#[derive(Clone, Copy, PartialEq)]
enum Wh16 {
    Plain,
    WholePage,
    Newer,
    Held,
}

/// WH-16's world. B makes `shop.orders` (`document`) with document 1 and has a receiver (keeping, B's own token, or with no
/// token), which is delivered document 1. Then, by shape: `WholePage` writes document 2 (wanted, at or below T, undelivered)
/// first. B drops `orders` (T) and makes the name again. `Plain` writes x (document 2) in the new life, above T; a third
/// member R takes B's life and writes y (document 4), above x, which B takes later. `Newer` writes x (document 2) and then
/// replaces it as x', both above T. Last, S (which holds only `shop.notes`, a `field` collection) writes document 1 of it,
/// stamped above all of those, and B takes `notes` by a one-collection page (the cap does not move), or, for `WholePage`,
/// by a page of the whole database (the cap is granted S's vector, so it is at the top). PREMISES: T is below x (and x
/// below y, y below the top); in `WholePage` document 2's entry is below T and B's cap covers the top. CLAIM (setup read):
/// B delivers document 1. Answers the directories, B, S, R, the receiver, T and the top's stamp.
struct DropAndSpan {
    dirs: Vec<tempfile::TempDir>,
    b: kimmy_api::SharedState,
    r: kimmy_api::SharedState,
    keeper: Arc<Keeper>,
    t: kimmy_core::Stamp,
}

async fn a_drop_and_a_span_owed_in_one_pass(
    id: &str,
    leg: &str,
    keeping: bool,
    shape: Wh16,
) -> DropAndSpan {
    let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
    let (b, s, r) = (state_for(&dirs[0]), state_for(&dirs[1]), state_for(&dirs[2]));
    document_orders(&b);
    drop_world_insert(&b, 1);
    let keeper = if keeping {
        keeping_receiver(&b, id, &[]).await
    } else {
        tokenless_receiver(&b, id, &[]).await
    };
    fresh_pass(&b, node(0xBB)).await;
    assert_eq!(
        keeper.applied_ids(),
        vec!["1".to_string()],
        "CLAIM ({leg}, setup read): B delivers document 1"
    );
    later();
    let held_below_t = (shape == Wh16::WholePage).then(|| drop_world_insert(&b, 2));
    later();
    let (t, _) = drop_world_drop_on(&b);
    later();
    let on_b = document_orders(&b);
    later();
    let x = matches!(shape, Wh16::Plain | Wh16::Newer).then(|| drop_world_insert(&b, 2));
    if shape == Wh16::Newer {
        later();
        b.engine
            .replace(&on_b, &kimmy_core::DocId::Int64(2), doc! { "_id": 2_i64, "v": "x'" }, false)
            .unwrap();
    }
    let y = if matches!(shape, Wh16::Plain | Wh16::Held) {
        replicate_through_the_purge(&r, &b, leg);
        later();
        Some(drop_world_insert(&r, 4))
    } else {
        None
    };
    let top = a_page_of_notes_by(&s, &b, 1, shape == Wh16::WholePage);
    assert!(
        x.is_none_or(|x| t.hlc < x.hlc && x.hlc < top.hlc)
            && y.is_none_or(|y| {
                x.is_none_or(|x| x.hlc < y.hlc) && t.hlc < y.hlc && y.hlc < top.hlc
            })
            && held_below_t.is_none_or(|h| h.hlc < t.hlc)
            && (shape != Wh16::WholePage
                || b.engine.witnessed_vector().unwrap().get(top.origin()) >= top.hlc),
        "premise ({leg}): T is below x, x below y, y below the top; with a whole page the entry is below T and the cap \
         covers the top: T {t:?}, x {x:?}, y {y:?}, the top {top:?}, the entry {held_below_t:?}"
    );
    if shape == Wh16::Held {
        by_pages(&b.engine, &r.engine, orders_id());
    }
    DropAndSpan { dirs, b, r, keeper, t }
}

/// The claims of WH-16 (leg 1), for both receivers. B passes four times. CLAIMS (`leg`): (1) the receiver applies document
/// 1, then ONE `invalidate`, `CollectionDropped`, ALONE, and then x (document 2), and no `StateApplied`: the drop's event
/// pays the span; (2) after a heartbeat's write, a restart and two passes, still ONE event, sent once; (3) `endedThrough`
/// is T; (4) y (document 4), of another origin, above T and below the top, arrives afterwards and IS delivered, as the
/// next body.
async fn the_drop_pays_the_span_and_y_is_delivered(
    world: DropAndSpan,
    id: &str,
    leg: &str,
    keeping: bool,
) {
    let DropAndSpan { dirs, b, r, keeper, t } = world;
    order_world_passes(&b, node(0xBB), dispatch::Limits::default(), id, &keeper, 4).await;
    let told = invalidates(&keeper);
    assert!(
        order_of(&keeper) == order_world_order(&["1", "inv", "2"])
            && told.len() == 1
            && told[0]["reason"] == "CollectionDropped"
            && state_applied_applied(&keeper) == 0,
        "CLAIM ({leg}, 1): document 1, then ONE `invalidate`, CollectionDropped, and then x: {:?}",
        order_world_requests(&keeper)
    );
    pass_under(&b, node(0xBB), every_pass_records()).await;
    let b = order_world_restart(b, &dirs[0]);
    for _ in 0..2 {
        fresh_pass(&b, node(0xBB)).await;
    }
    assert!(
        invalidates(&keeper).len() == 1 && invalidates_sent(&keeper).len() == 1,
        "CLAIM ({leg}, 2): a heartbeat, a restart and passes send no second one: {:?}",
        order_world_requests(&keeper)
    );
    assert_eq!(
        ended_through_of_the_receiver(&b, id, &keeper, keeping),
        Some(t.hlc),
        "CLAIM ({leg}, 3): `endedThrough` is T {t:?}"
    );
    replicate(&b, &r);
    let at = keeper.seen().len();
    for _ in 0..3 {
        fresh_pass(&b, node(0xBB)).await;
    }
    assert!(
        drop_world_next_body_is(&keeper, at, 4),
        "CLAIM ({leg}, 4): y, above T and below the top, is the next body: {:?}",
        drop_world_sent_since(&keeper, at)
    );
}

/// WH-16, a receiver that KEEPS a token (B's own). GREEN before the fix and after it, and a guard for the fix: before it
/// the cut was T and the span was ignored, so document 1, ONE `CollectionDropped`, and x followed one another; on the
/// fixed build the drop's event pays the span, so no `StateApplied` comes with it. Plants: the notice sent as well as the
/// drop's event (1, or 2); the drop's acceptance not recording the tops, so a later pass tells them again (2); the cut at
/// the greater of T and the top (1: x goes before the event).
#[tokio::test]
async fn a_drop_and_a_span_owed_in_one_pass_are_told_once_to_a_keeping_receiver_and_y_is_delivered()
{
    let (leg, id) = ("WH-16", "wh4b_16");
    let world = a_drop_and_a_span_owed_in_one_pass(id, leg, true, Wh16::Plain).await;
    the_drop_pays_the_span_and_y_is_delivered(world, id, leg, true).await;
}

/// WH-16n: WH-16 for a receiver with NO token. `endedThrough` is read from the stored records. GREEN today.
#[tokio::test]
async fn a_drop_and_a_span_owed_in_one_pass_are_told_once_to_a_receiver_with_no_token_and_y_is_delivered()
 {
    let (leg, id) = ("WH-16n", "wh4b_16n");
    let world = a_drop_and_a_span_owed_in_one_pass(id, leg, false, Wh16::Plain).await;
    the_drop_pays_the_span_and_y_is_delivered(world, id, leg, false).await;
}

/// The claims of WH-16 (ii): document 2 is wanted at or below T and nothing wanted is above it. B passes four times.
/// CLAIMS (`leg`): (1) the receiver applies document 1, document 2, and then ONE `invalidate`, CollectionDropped, and no
/// `StateApplied`: the held entry is not held back for the notice and the notice does not come ahead of it; (2) a later
/// insert into the name made again (document 3) is the next body, with no `invalidate`.
async fn the_entry_at_or_below_t_comes_before_the_one_event(
    world: DropAndSpan,
    id: &str,
    leg: &str,
) {
    let DropAndSpan { b, keeper, .. } = world;
    order_world_passes(&b, node(0xBB), dispatch::Limits::default(), id, &keeper, 4).await;
    let told = invalidates(&keeper);
    assert!(
        order_of(&keeper) == order_world_order(&["1", "2", "inv"])
            && told.len() == 1
            && told[0]["reason"] == "CollectionDropped",
        "CLAIM ({leg}, 1): document 1, document 2, and then ONE `invalidate`, CollectionDropped: {:?}",
        order_world_requests(&keeper)
    );
    later();
    drop_world_insert(&b, 3);
    let at = keeper.seen().len();
    fresh_pass(&b, node(0xBB)).await;
    assert!(
        drop_world_next_body_is(&keeper, at, 3),
        "CLAIM ({leg}, 2, the witness): a later insert is the next body, with no `invalidate`: {:?}",
        drop_world_sent_since(&keeper, at)
    );
}

/// WH-16 (ii), keeping, after a whole page's grant. GREEN today. Plant: the notice ahead of the entries at or below T (1).
#[tokio::test]
async fn an_entry_at_or_below_t_is_sent_before_the_one_event_after_a_whole_pages_grant_to_a_keeping_receiver()
 {
    let (leg, id) = ("WH-16ii", "wh4b_16ii");
    let world = a_drop_and_a_span_owed_in_one_pass(id, leg, true, Wh16::WholePage).await;
    the_entry_at_or_below_t_comes_before_the_one_event(world, id, leg).await;
}

/// WH-16 (ii)n: for a receiver with NO token. GREEN today.
#[tokio::test]
async fn an_entry_at_or_below_t_is_sent_before_the_one_event_after_a_whole_pages_grant_to_a_receiver_with_no_token()
 {
    let (leg, id) = ("WH-16iin", "wh4b_16iin");
    let world = a_drop_and_a_span_owed_in_one_pass(id, leg, false, Wh16::WholePage).await;
    the_entry_at_or_below_t_comes_before_the_one_event(world, id, leg).await;
}

/// WH-16 (iii), keeping, `orders` a `document` collection. x and a newer write x' of document 2 are both between T and the
/// top. B passes four times. CLAIMS (WH-16iii): (1) ONE `invalidate`, CollectionDropped, and no `StateApplied`; (2) after
/// the event some body carries document 2, and the last image sent is the one B holds. GREEN today. A guard: x and x'
/// may go in either order, because the drop's event takes the fresh boundary and the older image is passed over; what
/// must hold is that the last image of document 2 sent after the event is the one B holds.
#[tokio::test]
async fn the_last_image_sent_after_the_drops_event_is_the_one_the_member_holds() {
    let (leg, id) = ("WH-16iii", "wh4b_16iii");
    let world = a_drop_and_a_span_owed_in_one_pass(id, leg, true, Wh16::Newer).await;
    let DropAndSpan { b, keeper, .. } = world;
    order_world_passes(&b, node(0xBB), dispatch::Limits::default(), id, &keeper, 4).await;
    let told = invalidates(&keeper);
    assert!(
        told.len() == 1 && told[0]["reason"] == "CollectionDropped",
        "CLAIM ({leg}, 1): ONE `invalidate`, CollectionDropped: {:?}",
        order_world_requests(&keeper)
    );
    let applied = applied_events(&keeper);
    let event = applied.iter().position(|e| e["operationType"] == "invalidate").unwrap_or(0);
    let twos: Vec<&Value> =
        applied[event..].iter().filter(|e| e["documentKey"]["_id"] == 2).collect();
    let stored = stored_of(&b, 2);
    assert!(
        twos.last().is_some_and(|last| last.get("fullDocument") == stored.as_ref()),
        "CLAIM ({leg}, 2): after the event the last image sent of document 2 is the one B holds ({stored:?}): {twos:?}"
    );
}

/// The `field` row, leg v (a takeover), a keeping receiver. A takes W's `shop.orders` (`field`) with document 1 and
/// delivers it to a keeping receiver (A's token, T_A); B takes everything A holds. Then the world of
/// [`a_field_row_held_as_state_then_dropped`] on B: W writes document 5 (f); B takes `orders` by a one-collection page, so
/// it holds f as state; W drops `orders` (T, above f) and B takes the drop by a page, so its removal completes. B's pass
/// takes the receiver over, from A's token. CLAIM (setup read): A delivers document 1 and the receiver holds T_A; B holds
/// no row of `orders`, the drop's record at T, and f below T. CLAIMS (WH-71v, the shared claims of
/// [`the_field_row_is_never_sent`]): document 1 and ONE `invalidate`, CollectionDropped, and nothing of f then or after a
/// pull; a later insert into the name made again is the next body. RED before the fix at the first: the `HeldSpan` refusal
/// sends `StateApplied` first, and the drop's event on the next pass makes two. Plant: the `HeldSpan` refusal kept.
#[tokio::test]
async fn a_field_row_held_as_state_then_dropped_is_told_as_a_drop_alone_to_a_receiver_taken_over_from_another_member()
 {
    let (leg, id) = ("WH-71v", "wh4b_71v");
    let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
    let (a, w, b) = (state_for(&dirs[0]), state_for(&dirs[1]), state_for(&dirs[2]));
    let on_w = field_orders(&w);
    w.engine.insert(&on_w, doc! { "_id": 1_i64, "n": 1_i64 }).unwrap();
    replicate(&a, &w);
    let keeper = keeping_receiver(&a, id, &[]).await;
    fresh_pass(&a, node(0xAA)).await;
    assert!(
        keeper.applied_ids() == vec!["1".to_string()] && keeper.held().is_some(),
        "CLAIM ({leg}, setup read): A delivers document 1, and the receiver holds A's token"
    );
    replicate(&b, &a);
    later();
    w.engine.insert(&on_w, doc! { "_id": 5_i64, "n": 5_i64 }).unwrap();
    let f = stamp_of(&w.engine, kimmy_core::OpKind::Insert, 5);
    by_pages(&b.engine, &w.engine, orders_id());
    assert!(
        b.engine.state_held().unwrap().get(f.origin()) >= f.hlc
            && b.engine.oplog_entry(&f).unwrap().is_none(),
        "premise (`state_held`): B holds W's write as state, from the page, with no entry of it"
    );
    later();
    let t = drop_orders(&w);
    by_pages(&b.engine, &w.engine, orders_id());
    b.engine.finish_purges_now().unwrap();
    assert!(
        b.engine.get_collection("shop", "orders").is_err()
            && b.engine.collection_dropped_at(orders_id()).unwrap() == Some(t)
            && f.hlc < t.hlc,
        "CLAIM ({leg}, setup read): B holds no row of `shop.orders`, the drop's record at T, and f is below T: f {f:?}, \
         T {t:?}"
    );
    let mut dirs = dirs.into_iter();
    let (_da, dw, db) = (dirs.next().unwrap(), dirs.next().unwrap(), dirs.next().unwrap());
    let world = FieldHeldThenDropped { _dirs: (dw, db), w, b, keeper, t };
    the_field_row_is_never_sent(&world, id, leg, true).await;
}

// -- 4.2 The notice alone: WH-11, WH-11g, WH-13, WH-13t and WH-59 --------------------------------------------------------

/// WH-11's world, a `document` collection and a page of the WHOLE database. P makes `shop.orders` (`document`) and inserts
/// document 6 (`v: "1"`); B takes it and has a receiver (keeping, or with no token), which is delivered document 6. P
/// replaces document 6 (`v: "2"`, r) and B takes the entry, so r is in B's log, under B's cap and unsent. S, which holds
/// only `shop.notes`, writes document 1 of it and B takes the whole database from S by pages, so the page grants B's cap
/// the top and B holds the write as state: the top is above the receiver's place, and the cap is at the top. P then
/// inserts document 7, stamped above the top, and B takes it. PREMISES: r is in B's log, document 6 stands at r's own
/// value (`v: "2"`: the fresh boundary passes over an older change of a document the node holds newer, and r is the
/// newest), and 7 is stamped above the top. CLAIM (setup read): B delivers document 6. Answers the directories, B and the
/// receiver.
async fn a_document_collection_after_a_whole_pages_grant(
    id: &str,
    leg: &str,
    keeping: bool,
) -> (Vec<tempfile::TempDir>, kimmy_api::SharedState, Arc<Keeper>) {
    let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
    let (p, b, s) = (state_for(&dirs[0]), state_for(&dirs[1]), state_for(&dirs[2]));
    let on_p = document_orders(&p);
    p.engine.insert(&on_p, doc! { "_id": 6_i64, "v": "1" }).unwrap();
    replicate(&b, &p);
    let keeper = if keeping {
        keeping_receiver(&b, id, &[]).await
    } else {
        tokenless_receiver(&b, id, &[]).await
    };
    fresh_pass(&b, node(0xBB)).await;
    assert_eq!(
        keeper.applied_ids(),
        vec!["6".to_string()],
        "CLAIM ({leg}, setup read): B delivers document 6"
    );
    later();
    p.engine
        .replace(&on_p, &kimmy_core::DocId::Int64(6), doc! { "_id": 6_i64, "v": "2" }, false)
        .unwrap();
    let r = stamp_of(&p.engine, kimmy_core::OpKind::Replace, 6);
    replicate(&b, &p);
    let top = a_page_of_notes_by(&s, &b, 1, true);
    later();
    p.engine.insert(&on_p, doc! { "_id": 7_i64, "v": "7" }).unwrap();
    let seven = stamp_of(&p.engine, kimmy_core::OpKind::Insert, 7);
    replicate(&b, &p);
    assert!(
        b.engine.oplog_entry(&r).unwrap().is_some()
            && stored_of(&b, 6).is_some_and(|d| d["v"] == "2")
            && r.hlc < top.hlc
            && top.hlc < seven.hlc,
        "premise ({leg}): r is in B's log and document 6 stands at r's value, and 7 is stamped above the top: r {r:?}, \
         top {top:?}, 7 {seven:?}"
    );
    (dirs, b, keeper)
}

/// The claim of WH-11, for both receivers. B passes three times. CLAIM (`leg`, 1): the receiver applies document 6, and
/// then, from this pass, the notice (`StateApplied`) ahead of `replace 6`, and `insert 7` after it: `6`, `inv`, `6`, `7`.
async fn the_notice_goes_ahead_of_replace_six(
    b: &kimmy_api::SharedState,
    keeper: &Keeper,
    leg: &str,
) {
    for _ in 0..3 {
        fresh_pass(b, node(0xBB)).await;
    }
    assert!(
        order_of(keeper) == order_world_order(&["6", "inv", "6", "7"])
            && state_applied_applied(keeper) == 1,
        "CLAIM ({leg}, 1): the whole list: document 6, the notice, `replace 6`, `insert 7`: {:?}",
        order_world_requests(keeper)
    );
}

/// WH-11, the `document` half after a whole page, a receiver that KEEPS a token. RED before the fix at the list: no
/// notice stands in it (the whole page's grant means no refusal). Plants: the question asked for `field` only; the
/// notice after the batch.
#[tokio::test]
async fn a_span_a_whole_page_granted_is_told_ahead_of_the_wanted_entries_to_a_keeping_receiver() {
    let (leg, id) = ("WH-11", "wh4b_11");
    let (_dirs, b, keeper) = a_document_collection_after_a_whole_pages_grant(id, leg, true).await;
    the_notice_goes_ahead_of_replace_six(&b, &keeper, leg).await;
}

/// WH-11n: WH-11 for a receiver with NO token. RED before the fix at the list.
#[tokio::test]
async fn a_span_a_whole_page_granted_is_told_ahead_of_the_wanted_entries_to_a_receiver_with_no_token()
 {
    let (leg, id) = ("WH-11n", "wh4b_11n");
    let (_dirs, b, keeper) = a_document_collection_after_a_whole_pages_grant(id, leg, false).await;
    the_notice_goes_ahead_of_replace_six(&b, &keeper, leg).await;
}

/// The events the receiver applied from index `at` on, each as `inv`, or `<operationType>:<_id>`.
fn named_events_from(keeper: &Keeper, at: usize) -> Vec<String> {
    applied_events(keeper)
        .iter()
        .skip(at)
        .map(|e| {
            if e["operationType"] == "invalidate" {
                "inv".to_string()
            } else {
                format!(
                    "{}:{}",
                    e["operationType"].as_str().unwrap_or("?"),
                    e["documentKey"]["_id"]
                )
            }
        })
        .collect()
}

/// WH-11w, the world of a whole page that brings `orders` itself (`document_span_by_page`; the names as measured on v0.61.0,
/// on a PLAIN receiver, one registered with no `receiverToken`: the list a keeping receiver is sent rests on reading). P
/// makes `shop.orders` (`document`) with documents 1, 3 and 6; B takes them and has a receiver (keeping, or with no token),
/// which is delivered 1, 3 and 6 (CLAIM, setup read). P then replaces 1, inserts 2, deletes 3, inserts and deletes 5, and
/// replaces 6. B takes the WHOLE database from P by pages, so B holds all of that as state (held entries) and its cap is
/// granted P's vector. P then inserts 7, above the top, and B takes it by its entry. PREMISES: documents 1, 2, 6 and 7 stand
/// on B at their entry's own stamp, 3 does not stand, and B holds no entry of 5. CLAIM (`leg`, 1): after the first three,
/// the receiver applies the notice, then `replace 1`, `replace 2`, `delete 3`, `replace 6`, `insert 7`, and nothing of 5.
/// RED before the fix at 1: no notice stands in the list. Plants: the question asked for `field` only; the notice after the
/// batch.
async fn a_whole_page_that_brings_the_collection_itself(id: &str, leg: &str, keeping: bool) {
    let dirs = [tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap()];
    let (p, b) = (state_for(&dirs[0]), state_for(&dirs[1]));
    let on_p = document_orders(&p);
    for n in [1_i64, 3, 6] {
        p.engine.insert(&on_p, doc! { "_id": n, "v": "0" }).unwrap();
    }
    replicate(&b, &p);
    let keeper = if keeping {
        keeping_receiver(&b, id, &[]).await
    } else {
        tokenless_receiver(&b, id, &[]).await
    };
    fresh_pass(&b, node(0xBB)).await;
    assert_eq!(
        keeper.applied_ids(),
        order_world_ids([1, 3, 6]),
        "CLAIM ({leg}, setup read): B delivers documents 1, 3 and 6"
    );
    let delivered = applied_events(&keeper).len();
    let replace = |n: i64, v: &str| {
        p.engine
            .replace(&on_p, &kimmy_core::DocId::Int64(n), doc! { "_id": n, "v": v }, false)
            .unwrap();
    };
    later();
    replace(1, "1b");
    later();
    p.engine.insert(&on_p, doc! { "_id": 2_i64, "v": "2" }).unwrap();
    later();
    p.engine.delete(&on_p, &kimmy_core::DocId::Int64(3)).unwrap();
    later();
    p.engine.insert(&on_p, doc! { "_id": 5_i64, "v": "5" }).unwrap();
    later();
    p.engine.delete(&on_p, &kimmy_core::DocId::Int64(5)).unwrap();
    later();
    replace(6, "6b");
    by_whole_pages(&b.engine, &p.engine);
    later();
    p.engine.insert(&on_p, doc! { "_id": 7_i64, "v": "7" }).unwrap();
    b.engine.apply_batch(&the_insert(&p.engine, 7)).unwrap();
    let on_b = b.engine.get_collection("shop", "orders").unwrap();
    let stands_at = |n: i64, kind: kimmy_core::OpKind| {
        b.engine.document_stamp(&on_b, &kimmy_core::DocId::Int64(n)).unwrap()
            == Some(stamp_of(&p.engine, kind, n))
    };
    assert!(
        stands_at(1, kimmy_core::OpKind::Replace)
            && stands_at(2, kimmy_core::OpKind::Insert)
            && stands_at(6, kimmy_core::OpKind::Replace)
            && stands_at(7, kimmy_core::OpKind::Insert)
            && !holds_in(&b.engine, "orders", 3)
            && everything(&b.engine).iter().all(|e| e.doc_id != Some(kimmy_core::DocId::Int64(5))),
        "premise ({leg}): documents 1, 2, 6 and 7 stand at their entry's own stamp, 3 does not stand, and B holds no \
         entry of 5"
    );
    for _ in 0..3 {
        fresh_pass(&b, node(0xBB)).await;
    }
    assert_eq!(
        named_events_from(&keeper, delivered),
        order_world_order(&["inv", "replace:1", "replace:2", "delete:3", "replace:6", "insert:7"]),
        "CLAIM ({leg}, 1): the notice, then `replace 1`, `replace 2`, `delete 3`, `replace 6`, `insert 7`, and nothing of 5: \
         {:?}",
        order_world_requests(&keeper)
    );
}

/// WH-11w, a receiver that KEEPS a token. RED before the fix at 1.
#[tokio::test]
async fn a_whole_page_that_brings_the_collection_itself_is_told_ahead_of_its_changes_to_a_keeping_receiver()
 {
    a_whole_page_that_brings_the_collection_itself("wh4b_11w", "WH-11w", true).await;
}

/// WH-11wn: WH-11w for a receiver with NO token, the PLAIN receiver the list was measured on (v0.61.0). RED before the
/// fix at 1.
#[tokio::test]
async fn a_whole_page_that_brings_the_collection_itself_is_told_ahead_of_its_changes_to_a_receiver_with_no_token()
 {
    a_whole_page_that_brings_the_collection_itself("wh4b_11wn", "WH-11wn", false).await;
}

/// WH-11g: a span the place already covers is told nothing. S writes document 1 of `shop.notes` and A takes it as an
/// ENTRY, so A holds no span and tells nothing; A's first pass delivers document 1 and carries the receiver's place over
/// S's write. B takes only A's own entries, then the whole database from S by pages, so B holds the same write as state,
/// and takes the receiver over. PREMISES: A's `state_held` is empty at S; B's cap and its `state_held` stand at the top.
/// CLAIM (setup read): A delivers document 1 and nothing else, the list being exactly `["1"]`. CLAIMS (WH-11g): (1) B's
/// passes tell nothing more than A's did, which was nothing: B is silent because the place covers the span, not because
/// it was told; (2) a later insert is the next body, with no `invalidate`. GREEN today and on the fixed build: the place
/// stands at the top.
async fn a_span_the_place_already_covers(id: &str, leg: &str, keeping: bool) {
    let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
    let (a, b, s) = (state_for(&dirs[0]), state_for(&dirs[1]), state_for(&dirs[2]));
    document_orders(&a);
    drop_world_insert(&a, 1);
    let keeper = if keeping {
        keeping_receiver(&a, id, &[]).await
    } else {
        tokenless_receiver(&a, id, &[]).await
    };
    let (_, top) = a_note_written_on(&s, 1);
    replicate(&a, &s);
    assert!(
        a.engine.state_held().unwrap().get(top.origin()) == Hlc::ZERO,
        "premise ({leg}): A took S's write as an entry, so its `state_held` is empty at S: {:?}",
        a.engine.state_held()
    );
    fresh_pass(&a, node(0xAA)).await;
    let order = order_of(&keeper);
    assert!(
        order == ["1"],
        "CLAIM ({leg}, setup read): A delivers document 1 and nothing else: {order:?}"
    );
    b.engine.apply_batch(&own_entries(&a.engine)).unwrap();
    by_whole_pages(&b.engine, &s.engine);
    assert!(
        b.engine.witnessed_vector().unwrap().get(top.origin()) >= top.hlc
            && b.engine.state_held().unwrap().get(top.origin()) >= top.hlc,
        "premise ({leg}): B's cap and `state_held` stand at the top {top:?}"
    );
    let told = state_applied_applied(&keeper);
    for _ in 0..3 {
        fresh_pass(&b, node(0xBB)).await;
    }
    assert_eq!(
        state_applied_applied(&keeper),
        told,
        "CLAIM ({leg}, 1): B, taking over, tells nothing more than A did: {:?}",
        order_world_requests(&keeper)
    );
    later();
    drop_world_insert(&b, 9);
    let at = keeper.seen().len();
    fresh_pass(&b, node(0xBB)).await;
    assert!(
        drop_world_next_body_is(&keeper, at, 9),
        "CLAIM ({leg}, 2, the witness): a later insert is the next body, with no `invalidate`: {:?}",
        drop_world_sent_since(&keeper, at)
    );
}

/// WH-11g, a receiver that keeps a token. GREEN. Plants: every `state_held` row told; the place not asked (1).
#[tokio::test]
async fn a_span_the_place_already_covers_is_told_to_a_keeping_receiver_by_no_one() {
    a_span_the_place_already_covers("wh4b_11g", "WH-11g", true).await;
}

/// WH-11gn: WH-11g for a receiver with no token. GREEN. Plants: as WH-11g (1).
#[tokio::test]
async fn a_span_the_place_already_covers_is_told_to_a_receiver_with_no_token_by_no_one() {
    a_span_the_place_already_covers("wh4b_11gn", "WH-11gn", false).await;
}

/// The top as WH-13 reads it, from storage after each step: B's `state_held` at S's origin is at or above `top`, and B's
/// witnessed vector is below it, so the top is above the cap and a plant that reads the span from the place alone is
/// reached. PREMISE, re-read after every step.
fn the_top_is_still_above_the_cap(
    b: &kimmy_api::SharedState,
    top: kimmy_core::Stamp,
    leg: &str,
    step: &str,
) {
    assert!(
        b.engine.state_held().unwrap().get(top.origin()) >= top.hlc
            && b.engine.witnessed_vector().unwrap().get(top.origin()) < top.hlc,
        "premise ({leg}, {step}): the top {top:?} is above B's cap: `state_held` {:?}, witnessed {:?}",
        b.engine.state_held().unwrap(),
        b.engine.witnessed_vector().unwrap()
    );
}

/// WH-13's steps and claims, the told half, for both receivers. The world is [`a_field_world_with_document_one_delivered`]
/// and S's page of `notes` (one collection, so the page grants B nothing and the top stays above the cap), told and
/// accepted by B's first pass. CLAIM (`leg`, 1, setup read): the receiver applies ONE `invalidate`, `StateApplied`. Then
/// each step, with a PASS AFTER IT before the claim: a heartbeat's write (a pass under `every_pass_records`); where a
/// receiver keeps a token, a coverage write (300 unwanted entries, which stop the window short, so coverage is due at once;
/// CLAIM (setup read): the coverage this member's own record holds changed, which `stored_union` does not show, for it reads
/// `delivered` alone; a receiver with no token has no coverage writer, so it has no such step); where it keeps a token, a
/// failed delivery then a `412` (a write whose answer is `LostOnTheWay`: the receiver holds the new token, the next pass is
/// refused `412` naming it, and that writes the record; CLAIM (setup read): exactly one request was answered `412`, and it
/// named the token the receiver held); and a restart of B. PREMISE after each: the
/// top is above the cap. CLAIMS (`leg`, 2 to 5): the receiver was sent ONE notice in all.
async fn a_span_told_is_not_told_again(id: &str, leg: &str, keeping: bool) {
    let (dirs, w, b, keeper) = a_field_world_with_document_one_delivered(id, leg, keeping).await;
    let top = a_page_of_notes(&w, &b, 1);
    fresh_pass(&b, node(0xBB)).await;
    assert_eq!(
        state_applied_applied(&keeper),
        1,
        "CLAIM ({leg}, 1, setup read): the span is told, once: {:?}",
        order_world_requests(&keeper)
    );
    the_top_is_still_above_the_cap(&b, top, leg, "after the first pass");

    pass_under(&b, node(0xBB), every_pass_records()).await;
    fresh_pass(&b, node(0xBB)).await;
    the_top_is_still_above_the_cap(&b, top, leg, "after a heartbeat's write");
    assert_eq!(
        invalidates_sent(&keeper).len(),
        1,
        "CLAIM ({leg}, 2): a heartbeat's write tells nothing again: {:?}",
        order_world_requests(&keeper)
    );

    if keeping {
        let coverage = coverage_of(&b.engine, id);
        order_world_filler(&b, 300);
        fresh_pass(&b, node(0xBB)).await;
        assert!(
            coverage_of(&b.engine, id) != coverage,
            "CLAIM ({leg}, 3, setup read): the coverage write changed the coverage this member's record holds: \
             {coverage:?} then {:?}",
            coverage_of(&b.engine, id)
        );
        fresh_pass(&b, node(0xBB)).await;
        the_top_is_still_above_the_cap(&b, top, leg, "after a coverage write");
        assert_eq!(
            invalidates_sent(&keeper).len(),
            1,
            "CLAIM ({leg}, 3): a coverage write tells nothing again: {:?}",
            order_world_requests(&keeper)
        );

        later();
        drop_world_insert(&b, 2);
        keeper.script.lock().push_back(Answer::LostOnTheWay);
        let before = keeper.seen().len();
        fresh_pass(&b, node(0xBB)).await;
        let held = keeper.held();
        for _ in 0..2 {
            fresh_pass(&b, node(0xBB)).await;
        }
        let refused: Vec<_> =
            keeper.seen().into_iter().skip(before).filter(|s| s.status == 412).collect();
        assert!(
            refused.len() == 1 && held.is_some() && refused[0].token == held,
            "CLAIM ({leg}, 4, setup read): one request was answered `412`, naming the token the receiver held {held:?}: \
             {refused:?}"
        );
        the_top_is_still_above_the_cap(&b, top, leg, "after a 412");
        assert_eq!(
            invalidates_sent(&keeper).len(),
            1,
            "CLAIM ({leg}, 4): a failed delivery and the `412` that follows it tell nothing again: {:?}",
            order_world_requests(&keeper)
        );
    }

    let b = order_world_restart(b, &dirs[1]);
    fresh_pass(&b, node(0xBB)).await;
    the_top_is_still_above_the_cap(&b, top, leg, "after a restart");
    assert_eq!(
        invalidates_sent(&keeper).len(),
        1,
        "CLAIM ({leg}, 5): a restart of B tells nothing again, ONE notice in all: {:?}",
        order_world_requests(&keeper)
    );
}

/// WH-13, the told half, a receiver that KEEPS a token. RED before the fix at 1 (setup read): the span is never told,
/// so the plants below (`heldTold` left out of one record writer at a time: the heartbeat's, the coverage's, the one
/// after a `412`, the restart's; and the heartbeat alone passing `None` for `heldTold`, which dies at claim 2) are
/// reached only on the fixed build; a keeping receiver reads `heldTold` from its token, so most of them die only with
/// no token.
#[tokio::test]
async fn a_span_told_to_a_keeping_receiver_is_not_told_again_by_a_heartbeat_a_coverage_write_a_412_or_a_restart()
 {
    a_span_told_is_not_told_again("wh4b_13", "WH-13", true).await;
}

/// WH-13n: WH-13 for a receiver with NO token, which answers every signed request `200`, so the coverage and `412` steps
/// are left out (a tokenless receiver has no coverage writer and judges no `from`). RED before the fix at 1.
#[tokio::test]
async fn a_span_told_to_a_receiver_with_no_token_is_not_told_again_by_a_heartbeat_or_a_restart() {
    a_span_told_is_not_told_again("wh4b_13n", "WH-13n", false).await;
}

/// WH-13t, a receiver with NO token: told by A, not told again by B. A takes S's page of `notes` (one collection) and
/// tells the span in its first pass. B takes everything A holds, A's progress record among it, and the same page, so B's
/// top is above B's cap and above the place A's record names. PREMISE: the top is above B's cap. CLAIM (WH-13t, 1): A
/// tells it (ONE `StateApplied`); CLAIM (2): B's passes tell nothing more; (3) a later insert is the next body. RED
/// before the fix at 1. Plant: `heldTold` read from this member's own record alone (2).
#[tokio::test]
async fn a_span_told_by_a_member_is_not_told_again_by_the_member_that_takes_over_a_receiver_with_no_token()
 {
    let (leg, id) = ("WH-13t", "wh4b_13t");
    let (dirs, w, a, keeper) = a_field_world_with_document_one_delivered(id, leg, false).await;
    let top = a_page_of_notes(&w, &a, 1);
    fresh_pass(&a, node(0xBB)).await;
    assert_eq!(
        state_applied_applied(&keeper),
        1,
        "CLAIM ({leg}, 1): A tells the span, once: {:?}",
        order_world_requests(&keeper)
    );
    let db = tempfile::tempdir().unwrap();
    let b = state_for(&db);
    replicate(&b, &a);
    by_pages(&b.engine, &w.engine, w.engine.get_collection("shop", "notes").unwrap().id);
    the_top_is_still_above_the_cap(&b, top, leg, "on B before its pass");
    for _ in 0..3 {
        fresh_pass(&b, node(0xCC)).await;
    }
    assert_eq!(
        invalidates_sent(&keeper).len(),
        1,
        "CLAIM ({leg}, 2): B tells nothing more: {:?}",
        order_world_requests(&keeper)
    );
    later();
    drop_world_insert(&b, 9);
    let at = keeper.seen().len();
    fresh_pass(&b, node(0xCC)).await;
    assert!(
        drop_world_next_body_is(&keeper, at, 9),
        "CLAIM ({leg}, 3, the witness): a later insert is the next body, with no `invalidate`: {:?}",
        drop_world_sent_since(&keeper, at)
    );
    drop(dirs);
}

/// The claims of WH-59, for both receivers: h of the new life, held above the cap, between T and the top, does not hold the
/// drop's event back. [`a_drop_and_a_span_owed_in_one_pass`] with `Held`: B takes h (document 4) from R by a
/// one-collection page of `orders`, so it is in B's log under a held mark, above the cap. PREMISE: h is in B's log and
/// the cap is below it. B passes four times. CLAIMS (`leg`): (1) document 1 and ONE `invalidate`, CollectionDropped, with no
/// `dropNoticeHeld` listed and no `StateApplied`, and h is not sent; (2) after a pull covers h it is sent, as the next body,
/// and no second `invalidate` is.
async fn h_held_above_the_cap_does_not_hold_the_drops_event_back(
    world: DropAndSpan,
    id: &str,
    leg: &str,
) {
    let DropAndSpan { b, r, keeper, .. } = world;
    let h = stamp_of(&r.engine, kimmy_core::OpKind::Insert, 4);
    assert!(
        b.engine.oplog_entry(&h).unwrap().is_some()
            && b.engine.witnessed_vector().unwrap().get(h.origin()) < h.hlc,
        "premise ({leg}): h {h:?} is in B's log, above B's cap"
    );
    order_world_passes(&b, node(0xBB), dispatch::Limits::default(), id, &keeper, 4).await;
    let told = invalidates(&keeper);
    assert!(
        order_of(&keeper) == order_world_order(&["1", "inv"])
            && told.len() == 1
            && told[0]["reason"] == "CollectionDropped"
            && state_applied_applied(&keeper) == 0,
        "CLAIM ({leg}, 1): document 1 and ONE `invalidate`, CollectionDropped, and h is not sent: {:?}",
        order_world_requests(&keeper)
    );
    let shown = listed(&b, id);
    assert!(
        shown.get("dropNoticeHeld").is_none(),
        "CLAIM ({leg}, 1, the listing): the subscription as listed carries no `dropNoticeHeld`: {shown}"
    );
    replicate(&b, &r);
    let at = keeper.seen().len();
    for _ in 0..3 {
        fresh_pass(&b, node(0xBB)).await;
    }
    assert!(
        drop_world_next_body_is(&keeper, at, 4) && invalidates_sent(&keeper).len() == 1,
        "CLAIM ({leg}, 2): after a pull covers h it is the next body, and no second `invalidate` is sent: {:?}",
        drop_world_sent_since(&keeper, at)
    );
}

/// WH-59, a receiver that keeps a token. GREEN today, and it must stay green: it exists for the fix's likeliest slip.
/// Plant: the drop's hold searched to the greater cut, in the held list's bound and in the window's search together.
#[tokio::test]
async fn a_write_of_the_new_life_held_above_the_cap_does_not_hold_the_drop_back_from_a_keeping_receiver()
 {
    let (leg, id) = ("WH-59", "wh4b_59");
    let world = a_drop_and_a_span_owed_in_one_pass(id, leg, true, Wh16::Held).await;
    h_held_above_the_cap_does_not_hold_the_drops_event_back(world, id, leg).await;
}

/// WH-59n: WH-59 for a receiver with NO token. GREEN today.
#[tokio::test]
async fn a_write_of_the_new_life_held_above_the_cap_does_not_hold_the_drop_back_from_a_receiver_with_no_token()
 {
    let (leg, id) = ("WH-59n", "wh4b_59n");
    let world = a_drop_and_a_span_owed_in_one_pass(id, leg, false, Wh16::Held).await;
    h_held_above_the_cap_does_not_hold_the_drops_event_back(world, id, leg).await;
}

// -- 4.7 The held newer write, "2b", a receiver that keeps a token -----------------------------------------------------

/// 4.7's world, a `document` collection. B has document 1 and a keeping receiver, which is delivered it (B's own token).
/// A and W take the collection's creation (and nothing else). A writes document 7 as e (`v: "e"`) and B takes it by a
/// window, so e is applied on B, under its cap, above the place. W, which has taken A's entry, replaces 7 as f (`v:
/// "f"`) and B takes `shop.orders` from W by a one-collection page: B holds f in its log (held), stores f, and its cap
/// does not reach W. S then writes document 1 of `notes` (a `field` collection) and B takes it by a one-collection page,
/// so B's `state_held` top is above the place. No pull ever covers W. PREMISES: B stores f; B's cap covers e and not f; e
/// is in B's log; the top is above the cap. CLAIM (setup read): B delivers document 1. Answers the directories, B and the
/// receiver.
async fn a_held_newer_write_over_an_older_one_under_the_cap(
    id: &str,
    leg: &str,
) -> (Vec<tempfile::TempDir>, kimmy_api::SharedState, Arc<Keeper>) {
    let dirs: Vec<_> = (0..4).map(|_| tempfile::tempdir().unwrap()).collect();
    let (b, a, w, s) =
        (state_for(&dirs[0]), state_for(&dirs[1]), state_for(&dirs[2]), state_for(&dirs[3]));
    document_orders(&b);
    insert(&b, 1);
    let creations = creation(&b.engine);
    a.engine.apply_batch(&creations).unwrap();
    w.engine.apply_batch(&creations).unwrap();
    let keeper = keeping_receiver(&b, id, &[]).await;
    fresh_pass(&b, node(0xBB)).await;
    assert_eq!(
        keeper.applied_ids(),
        vec!["1".to_string()],
        "CLAIM ({leg}, setup read): B delivers document 1"
    );
    later();
    let on_a = a.engine.get_collection("shop", "orders").unwrap();
    a.engine.insert(&on_a, doc! { "_id": 7_i64, "v": "e" }).unwrap();
    let e = stamp_of(&a.engine, kimmy_core::OpKind::Insert, 7);
    b.engine.apply_batch(&own_entries(&a.engine)).unwrap();
    w.engine.apply_batch(&own_entries(&a.engine)).unwrap();
    later();
    let on_w = w.engine.get_collection("shop", "orders").unwrap();
    w.engine
        .replace(&on_w, &kimmy_core::DocId::Int64(7), doc! { "_id": 7_i64, "v": "f" }, false)
        .unwrap();
    let f = stamp_of(&w.engine, kimmy_core::OpKind::Replace, 7);
    by_pages(&b.engine, &w.engine, orders_id());
    let top = a_page_of_notes(&s, &b, 1);
    let witnessed = b.engine.witnessed_vector().unwrap();
    assert!(
        witnessed.get(e.origin()) >= e.hlc
            && witnessed.get(f.origin()) < f.hlc
            && witnessed.get(top.origin()) < top.hlc
            && stored_of(&b, 7).is_some_and(|d| d["v"] == "f")
            && b.engine.oplog_entry(&e).unwrap().is_some(),
        "premise ({leg}): B's cap covers e and not f, B stores f, e is in B's log, and the top is above the cap: \
         witnessed {witnessed:?}, e {e:?}, f {f:?}, top {top:?}"
    );
    (dirs, b, keeper)
}

/// 4.7, "2b", a receiver that KEEPS a token. [`a_held_newer_write_over_an_older_one_under_the_cap`]: e is under the cap
/// and unsent, f (the newer write of document 7) is held above it, and a top is above the place. B passes three times.
/// CLAIMS (WH-47H): (1) the receiver applies ONE `invalidate`, `StateApplied`, though f is held; (2) from it on no body
/// carries document 7 at an image other than B's (f's), so e is not sent over the newer one; (3) the witness: a later
/// insert (document 9) is the next body, with no `invalidate`. RED before the fix at 1: nothing is told and e is sent.
/// Plant: the notice without the fresh boundary, which sends e (2).
#[tokio::test]
async fn a_held_newer_write_does_not_hold_the_notice_back_and_the_older_write_is_not_sent_over_it()
{
    let (leg, id) = ("WH-47H", "wh4b_47h");
    let (_dirs, b, keeper) = a_held_newer_write_over_an_older_one_under_the_cap(id, leg).await;
    for _ in 0..3 {
        fresh_pass(&b, node(0xBB)).await;
    }
    assert_eq!(
        state_applied_applied(&keeper),
        1,
        "CLAIM ({leg}, 1): the receiver applies ONE `invalidate`, StateApplied, though f is held: {:?}",
        order_world_requests(&keeper)
    );
    let applied = applied_events(&keeper);
    let notice = applied.iter().position(|e| e["operationType"] == "invalidate").unwrap_or(0);
    let stored = stored_of(&b, 7);
    let sevens: Vec<&Value> =
        applied[notice..].iter().filter(|event| event["documentKey"]["_id"] == 7).collect();
    assert!(
        sevens.iter().all(|event| event.get("fullDocument") == stored.as_ref()),
        "CLAIM ({leg}, 2): after the `invalidate` no body carries document 7 at an image other than B's ({stored:?}): \
         {sevens:?}"
    );
    later();
    drop_world_insert(&b, 9);
    let at = keeper.seen().len();
    fresh_pass(&b, node(0xBB)).await;
    assert!(
        drop_world_next_body_is(&keeper, at, 9),
        "CLAIM ({leg}, 3, the witness): a later insert is the next body, with no `invalidate`: {:?}",
        drop_world_sent_since(&keeper, at)
    );
}

// -- 4.10 The stall: a page before each pass ------------------------------------------------------------------------------

/// The stall's passes. Before every pass W writes another document of `notes` and B takes `notes` by a one-collection page,
/// so each pass owes a notice, until document 2 (x) has reached the receiver or `most` passes have run. CLAIMS (`leg`, 1):
/// after the `k`-th pass the receiver has been told `k` times, each pass sending its own notice. Answers how many passes
/// ran. The page must go on until x has arrived, or a plant that stalls the window catches up in a quiet pass.
async fn pages_before_passes_until_x_arrives(
    w: &kimmy_api::SharedState,
    b: &kimmy_api::SharedState,
    keeper: &Keeper,
    leg: &str,
    most: i64,
) -> i64 {
    let mut passes = 0;
    while passes < most && !keeper.applied_ids().contains(&"2".to_string()) {
        passes += 1;
        a_page_of_notes(w, b, passes);
        fresh_pass(b, node(0xBB)).await;
        assert_eq!(
            state_applied_applied(keeper) as i64,
            passes,
            "CLAIM ({leg}, 1, pass {passes}): each pass sends a notice: {:?}",
            order_world_requests(keeper)
        );
    }
    passes
}

/// The stall's world with x after 600 unwanted entries: [`a_field_world_with_document_one_delivered`], then 600 inserts into
/// `shop.filler` (a collection nobody wants) and x (document 2) after them. A window is `BATCH * 4` = 256 entries, so x is
/// in the third window.
async fn x_behind_a_stall_of_unwanted_entries(
    id: &str,
    leg: &str,
    keeping: bool,
) -> (Vec<tempfile::TempDir>, kimmy_api::SharedState, kimmy_api::SharedState, Arc<Keeper>) {
    let (dirs, w, b, keeper) = a_field_world_with_document_one_delivered(id, leg, keeping).await;
    order_world_filler(&b, 600);
    later();
    drop_world_insert(&b, 2);
    (dirs, w, b, keeper)
}

/// 4.10 (i), a receiver that KEEPS a token. 600 unwanted entries, then x; a page before each pass. CLAIMS (WH-4-10i): (1)
/// each pass sends a notice; (2) x arrives within three passes, the windows it needs. RED before the fix at 1: nothing is
/// told. Plant: the notice's `to` is the place planned from, so the window never moves.
#[tokio::test]
async fn a_notice_every_pass_does_not_stall_a_keeping_receiver_behind_unwanted_entries() {
    let (leg, id) = ("WH-4-10i", "wh4b_410i");
    let (_dirs, w, b, keeper) = x_behind_a_stall_of_unwanted_entries(id, leg, true).await;
    let passes = pages_before_passes_until_x_arrives(&w, &b, &keeper, leg, 8).await;
    assert!(
        passes <= 3 && keeper.applied_ids().contains(&"2".to_string()),
        "CLAIM ({leg}, 2): x arrives within the three passes its windows need: {passes} passes: {:?}",
        order_world_requests(&keeper)
    );
}

/// 4.10 (ii): (i) for a receiver with NO token. RED before the fix at 1. Plant: the notice's `to` is the place
/// planned from.
#[tokio::test]
async fn a_notice_every_pass_does_not_stall_a_receiver_with_no_token_behind_unwanted_entries() {
    let (leg, id) = ("WH-4-10iin", "wh4b_410iin");
    let (_dirs, w, b, keeper) = x_behind_a_stall_of_unwanted_entries(id, leg, false).await;
    let passes = pages_before_passes_until_x_arrives(&w, &b, &keeper, leg, 8).await;
    assert!(
        passes <= 3 && keeper.applied_ids().contains(&"2".to_string()),
        "CLAIM ({leg}, 2): x arrives within the three passes its windows need: {passes} passes: {:?}",
        order_world_requests(&keeper)
    );
}

/// 4.10 (iii), a receiver with NO token: x is in the FIRST window (the 600 unwanted entries come after it), and a page
/// before each pass. CLAIMS (WH-4-10iiin): (1) each pass sends a notice; (2) x arrives in the first pass. RED before the
/// fix at 1. Plant: the notice sent alone, with no batch behind it (2).
#[tokio::test]
async fn a_notice_every_pass_is_sent_with_the_batch_behind_it_to_a_receiver_with_no_token() {
    let (leg, id) = ("WH-4-10iiin", "wh4b_410iiin");
    let (_dirs, w, b, keeper) = a_field_world_with_document_one_delivered(id, leg, false).await;
    later();
    drop_world_insert(&b, 2);
    later();
    order_world_filler(&b, 600);
    let passes = pages_before_passes_until_x_arrives(&w, &b, &keeper, leg, 8).await;
    assert!(
        passes == 1 && keeper.applied_ids().contains(&"2".to_string()),
        "CLAIM ({leg}, 2): x arrives in the first pass: {passes} passes: {:?}",
        order_world_requests(&keeper)
    );
}

// -- 4.12 The payload cap: the lost frame and the notice ------------------------------------------------------------------

/// 4.12's claims for both legs, after the passes: the receiver applied document 7 (e, larger than the payload cap) ONCE, with
/// `fullDocumentOmitted` and no `fullDocument`, and document 8 (g, wanted, behind it) after it. CLAIMS (`leg`, 2): e once,
/// stripped; (3) g after e. Neither is skipped.
fn e_is_stripped_once_and_g_follows(keeper: &Keeper, leg: &str) {
    let applied = applied_events(keeper);
    let es: Vec<&Value> = applied.iter().filter(|e| e["documentKey"]["_id"] == 7).collect();
    assert!(
        es.len() == 1
            && es[0]["fullDocumentOmitted"] == true
            && es[0].get("fullDocument").is_none(),
        "CLAIM ({leg}, 2): e is sent once, with its `fullDocument` left out: {:?}",
        order_world_requests(keeper)
    );
    let order = order_of(keeper);
    assert!(
        order
            .iter()
            .position(|x| x == "8")
            .zip(order.iter().position(|x| x == "7"))
            .is_some_and(|(g, e)| e < g),
        "CLAIM ({leg}, 3): g is sent after e: {order:?} {:?}",
        order_world_requests(keeper)
    );
}

/// The world of 4.12 (i) and (ii): B (`document`, document 1 delivered to a keeping receiver, B's own token), and A, which
/// takes the creation and writes e (document 7, with a 4,000-byte blob) and then g (document 8), which B takes by a
/// window, so both are under B's cap and unsent. PREMISE: e and g are in B's log, under B's cap. Answers the directories,
/// B and the receiver.
async fn e_larger_than_the_cap_and_g_behind_it(
    id: &str,
    leg: &str,
) -> (Vec<tempfile::TempDir>, kimmy_api::SharedState, Arc<Keeper>) {
    let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
    let (b, a) = (state_for(&dirs[0]), state_for(&dirs[1]));
    document_orders(&b);
    insert(&b, 1);
    a.engine.apply_batch(&creation(&b.engine)).unwrap();
    let keeper = keeping_receiver(&b, id, &[]).await;
    fresh_pass(&b, node(0xBB)).await;
    assert_eq!(
        keeper.applied_ids(),
        vec!["1".to_string()],
        "CLAIM ({leg}, setup read): B delivers document 1"
    );
    later();
    let on_a = a.engine.get_collection("shop", "orders").unwrap();
    a.engine.insert(&on_a, doc! { "_id": 7_i64, "blob": "x".repeat(4_000) }).unwrap();
    later();
    a.engine.insert(&on_a, doc! { "_id": 8_i64, "v": 8_i64 }).unwrap();
    let (e, g) = (
        stamp_of(&a.engine, kimmy_core::OpKind::Insert, 7),
        stamp_of(&a.engine, kimmy_core::OpKind::Insert, 8),
    );
    b.engine.apply_batch(&own_entries(&a.engine)).unwrap();
    assert!(
        b.engine.oplog_entry(&e).unwrap().is_some()
            && b.engine.oplog_entry(&g).unwrap().is_some()
            && b.engine.witnessed_vector().unwrap().get(g.origin()) >= g.hlc,
        "premise ({leg}): e and g are in B's log, under B's cap: e {e:?}, g {g:?}"
    );
    (dirs, b, keeper)
}

/// 4.12 (i), a receiver that KEEPS a token, the lost read-again's frame. [`e_larger_than_the_cap_and_g_behind_it`]; the
/// receiver forgets its token, B's send is refused `412` naming `none`, and the next passes send the frame (the
/// read-again, then e, then g) under a payload cap of 1,000 bytes. CLAIMS (WH-4-12): (1, setup read) the read-again is
/// sent; (2) e once, stripped; (3) g after it. GREEN today and on the fixed build. Plant: in `assemble`, "the batch is empty"
/// asked as `events.is_empty()` in place of `len() == ahead` (2 or 3).
#[tokio::test]
async fn an_oversized_change_behind_the_lost_frames_notice_is_sent_once_with_its_document_left_out_and_the_next_follows()
 {
    let (leg, id) = ("WH-4-12", "wh4b_412");
    let (_dirs, b, keeper) = e_larger_than_the_cap_and_g_behind_it(id, leg).await;
    keeper.forget();
    let limits = dispatch::Limits { max_payload_bytes: 1_000, ..dispatch::Limits::default() };
    for _ in 0..4 {
        pass_under(&b, node(0xBB), limits).await;
    }
    assert!(
        invalidates(&keeper).len() == 1,
        "CLAIM ({leg}, 1, setup read): the read-again is sent, once: {:?}",
        order_world_requests(&keeper)
    );
    e_is_stripped_once_and_g_follows(&keeper, leg);
}

/// 4.12 (ii), a receiver that KEEPS a token, the notice in front. The same world with no lost token and a top above the
/// place (S's page of `notes`, one collection). B passes under a payload cap of 1,000 bytes. CLAIMS (WH-4-12ii): (1) the
/// request that carries e opens with the notice, `StateApplied`; (2) e once, stripped; (3) g after it. RED before the fix
/// at 1: no notice stands in front. Plant: "the batch is empty" asked as `events.is_empty()` (2). A receiver with no
/// token is sent no document, so nothing of its batch is stripped and it has no leg.
#[tokio::test]
async fn an_oversized_change_behind_the_span_notice_is_sent_once_with_its_document_left_out_and_the_next_follows()
 {
    let (leg, id) = ("WH-4-12ii", "wh4b_412ii");
    let (dirs, b, keeper) = e_larger_than_the_cap_and_g_behind_it(id, leg).await;
    let s = state_for(&dirs[2]);
    a_page_of_notes(&s, &b, 1);
    let limits = dispatch::Limits { max_payload_bytes: 1_000, ..dispatch::Limits::default() };
    for _ in 0..4 {
        pass_under(&b, node(0xBB), limits).await;
    }
    assert!(
        the_request_carrying(&keeper, 0, 7).is_some_and(|(_, seen)| opens_with_the_notice(&seen)),
        "CLAIM ({leg}, 1): the request that carries e opens with the notice, StateApplied: {:?}",
        order_world_requests(&keeper)
    );
    e_is_stripped_once_and_g_follows(&keeper, leg);
}

// -- 4.13 `Collected` pays the span, a receiver that keeps a token -------------------------------------------------------

/// 4.13, a GUARD. A delivers document 1 to a keeping receiver (T_A) and then writes 2 and 3; B takes everything A holds and
/// a retention pass on B removes 2 and keeps 3, so B has collected past the token. S writes document 1 of `notes` and B
/// takes it by a one-collection page, so B also holds a top above its CAP (with the top under the cap, the read-again's
/// `to` would cover it and the plant would survive). B takes the receiver over. PREMISES: 2 is removed and 3 held; B's
/// retention record at A's origin is above T_A's; the token is another member's; the top is above B's cap. CLAIMS
/// (WH-4-13): (1) ONE `invalidate` in all, `EventsNotRetained`, and no `StateApplied` after it; (2) the witness: a later
/// insert is the next body, with no `invalidate`. GREEN today: nothing owes a span, and the refusal for `Collected` is
/// asked before the held span. Plant: the read-again does not record the tops its pass read (1, or 2).
#[tokio::test]
async fn a_read_again_for_collected_events_pays_the_span_so_no_notice_follows_it() {
    let (leg, id) = ("WH-4-13", "wh4b_413");
    let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
    let (a, b, s) = (state_for(&dirs[0]), state_for(&dirs[1]), state_for(&dirs[2]));
    document_orders(&a);
    insert(&a, 1);
    let keeper = keeping_receiver(&a, id, &[]).await;
    fresh_pass(&a, node(0xAA)).await;
    let t_a = keeper
        .held()
        .expect("CLAIM (setup read): A delivers document 1, and the receiver holds T_A");
    later();
    insert(&a, 2);
    later();
    insert(&a, 3);
    let (two, three) = (
        stamp_of(&a.engine, kimmy_core::OpKind::Insert, 2),
        stamp_of(&a.engine, kimmy_core::OpKind::Insert, 3),
    );
    replicate(&b, &a);
    retention_now(&b);
    let top = a_page_of_notes(&s, &b, 1);
    let own = a.engine.origin();
    assert!(
        !b.engine.has_oplog_entry(&two).unwrap()
            && b.engine.has_oplog_entry(&three).unwrap()
            && b.engine.oplog_collected().unwrap().get(own) > delivered_of(&t_a).get(own)
            && issuer_of(&t_a) == Some(own)
            && b.engine.witnessed_vector().unwrap().get(top.origin()) < top.hlc,
        "premise ({leg}): 2 is removed and 3 held, B's retention record at A's origin is above T_A's, the token is A's, \
         and the top {top:?} is above B's cap"
    );
    for _ in 0..3 {
        fresh_pass(&b, node(0xBB)).await;
    }
    let told = invalidates(&keeper);
    assert!(
        told.len() == 1
            && told[0]["reason"] == "EventsNotRetained"
            && state_applied_applied(&keeper) == 0,
        "CLAIM ({leg}, 1): ONE `invalidate` in all, EventsNotRetained, and no `StateApplied` after it: {:?}",
        order_world_requests(&keeper)
    );
    later();
    drop_world_insert(&b, 9);
    let at = keeper.seen().len();
    fresh_pass(&b, node(0xBB)).await;
    assert!(
        drop_world_next_body_is(&keeper, at, 9),
        "CLAIM ({leg}, 2, the witness): a later insert is the next body, with no `invalidate`: {:?}",
        drop_world_sent_since(&keeper, at)
    );
}

// -- 4.14 A new subscription -------------------------------------------------------------------------------------------

/// 4.14, registered THROUGH THE API (only `register` writes a seed, and the plant is a baseline in it). B makes
/// `shop.orders` (`field`) with document 1 and takes `notes` from S by a one-collection page, so B holds a top above its
/// version vector; THEN the subscription is made (keeping, or with no token), and its seed covers document 1. PREMISE: the
/// top is above B's version vector at S's origin. CLAIMS (`leg`): (1) the first request is ONE `StateApplied`, alone; (2)
/// later passes send no second one; (3) the witness: a later insert is the next body, with no `invalidate`. RED before the
/// fix at 1. Plant: a baseline in the seed (the subscription records the top as told when it is made).
async fn a_subscription_made_after_the_span(leg: &str, keeping: bool) {
    let dirs: Vec<_> = (0..2).map(|_| tempfile::tempdir().unwrap()).collect();
    let (b, s) = (state_for(&dirs[0]), state_for(&dirs[1]));
    field_orders(&b);
    drop_world_insert(&b, 1);
    let top = a_page_of_notes(&s, &b, 1);
    assert!(
        b.engine.version_vector().unwrap().get(top.origin()) < top.hlc,
        "premise ({leg}): the top {top:?} is above B's version vector at S's origin"
    );
    let (keeper, _) = order_world_registered_through_the_api(&b, keeping).await;
    fresh_pass(&b, node(0xBB)).await;
    assert!(
        keeper.seen().first().is_some_and(|seen| {
            seen.status == 200 && events_of(seen).len() == 1 && opens_with_the_notice(seen)
        }) && state_applied_applied(&keeper) == 1,
        "CLAIM ({leg}, 1): the first request is ONE `StateApplied`, alone (the seed covers document 1): {:?}",
        order_world_requests(&keeper)
    );
    for _ in 0..3 {
        fresh_pass(&b, node(0xBB)).await;
    }
    assert_eq!(
        state_applied_applied(&keeper),
        1,
        "CLAIM ({leg}, 2): later passes send no second one: {:?}",
        order_world_requests(&keeper)
    );
    later();
    drop_world_insert(&b, 9);
    let at = keeper.seen().len();
    fresh_pass(&b, node(0xBB)).await;
    assert!(
        drop_world_next_body_is(&keeper, at, 9),
        "CLAIM ({leg}, 3, the witness): a later insert is the next body, with no `invalidate`: {:?}",
        drop_world_sent_since(&keeper, at)
    );
}

/// 4.14, a keeping receiver. RED before the fix at 1.
#[tokio::test]
async fn a_subscription_made_after_a_span_is_told_it_once_at_its_first_pass_when_it_keeps_a_token()
{
    a_subscription_made_after_the_span("WH-4-14", true).await;
}

/// 4.14n, a receiver with no token. RED before the fix at 1.
#[tokio::test]
async fn a_subscription_made_after_a_span_is_told_it_once_at_its_first_pass_when_it_has_no_token() {
    a_subscription_made_after_the_span("WH-4-14n", false).await;
}

// -- S1 The mark times told, kept for each member ------------------------------------------------------------------------

/// S1, for both receivers: the times of a collection's mark that notices told are kept for each member, and a member's time is
/// compared only with the same member's. `orders` is `field`. WORLD BUILT BY HAND from [`a_field_world_with_document_one_delivered`]
/// (W makes `orders` with document 1; B takes it by entries and delivers it): X takes W's entries, then W writes Y (document 5
/// of `orders`); C takes B's entries, then takes `orders` from W by a page, so Y stands on C as state and C's mark of `orders` is
/// EARLY; X writes document 6 of `orders`; W writes document 1 of `notes` (stamped above Y) and B takes it by a page, then takes
/// `orders` from X by a page, which brings document 6 and not Y, so B's mark is LATER than C's. B passes: its tops and its mark
/// are owed, so it tells both in one notice, and the receiver accepts it. C takes B's entries again, B's records among them, and
/// takes over. B then takes C's entries, writes document 9 and passes again. PREMISES: C's mark is set and below B's; C holds Y
/// and B does not; no top C holds is above one B holds, so what B told covers C's tops. CLAIM (`leg`, 1): B's pass brings ONE
/// notice, which the receiver applies. CLAIM (`leg`, 2): C's passes bring ONE more notice, for C's own mark, which no time told
/// stands for (two in all). CLAIM (`leg`, 3): B's passes bring none (still two in all), so B's time is told for B still and C's
/// notice has not taken its place. CLAIM (`leg`, 4, the witness): the last event the receiver applied is document 9, so
/// delivery did go back to B. RED before the fix at 1 for both legs: nothing tells B's span. Plants: one time kept for all members,
/// the greatest (2); the told times of a notice replacing what was told instead of joining it (3, a keeping receiver); the same,
/// with the last record written taken in place of all the members' (3, no token: the replacement alone lives).
async fn a_marks_time_told_is_kept_for_each_member(id: &str, leg: &str, keeping: bool) {
    let (_dirs, w, b, keeper) = a_field_world_with_document_one_delivered(id, leg, keeping).await;
    let (x_dir, c_dir) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let (x, c) = (state_for(&x_dir), state_for(&c_dir));
    replicate(&x, &w);
    later();
    let on_w = w.engine.get_collection("shop", "orders").unwrap();
    w.engine.insert(&on_w, doc! { "_id": 5_i64, "n": 5_i64 }).unwrap();
    later();
    replicate(&c, &b);
    by_pages(&c.engine, &w.engine, orders_id());
    later();
    drop_world_insert(&x, 6);
    a_page_of_notes(&w, &b, 1);
    by_pages(&b.engine, &x.engine, orders_id());
    let (mark_c, mark_b) = (orders_applied_mark(&c), orders_applied_mark(&b));
    assert!(
        mark_c.is_some() && mark_c < mark_b,
        "premise ({leg}): C's mark of `orders` is set and below B's: C {mark_c:?}, B {mark_b:?}"
    );
    assert!(
        holds_in(&c.engine, "orders", 5) && !holds_in(&b.engine, "orders", 5),
        "premise ({leg}): Y (document 5) stands on C and not on B"
    );
    let (held_b, held_c) = (b.engine.state_held().unwrap(), c.engine.state_held().unwrap());
    assert!(
        held_c.iter().all(|(origin, hlc)| held_b.get(origin) >= hlc),
        "premise ({leg}): no top C holds is above one B holds: B {held_b:?}, C {held_c:?}"
    );

    fresh_pass(&b, node(0xBB)).await;
    assert_eq!(
        state_applied_applied(&keeper),
        1,
        "CLAIM ({leg}, 1): B tells its tops and its mark in ONE notice, accepted: {:?}",
        order_world_requests(&keeper)
    );
    replicate(&c, &b);
    for _ in 0..3 {
        fresh_pass(&c, node(0xCC)).await;
    }
    assert_eq!(
        state_applied_applied(&keeper),
        2,
        "CLAIM ({leg}, 2): C, whose mark is below B's, is told its own mark: ONE more notice: {:?}",
        order_world_requests(&keeper)
    );
    replicate(&b, &c);
    later();
    drop_world_insert(&b, 9);
    for _ in 0..3 {
        fresh_pass(&b, node(0xBB)).await;
    }
    assert_eq!(
        state_applied_applied(&keeper),
        2,
        "CLAIM ({leg}, 3): B, back on the delivery, tells nothing more: {:?}",
        order_world_requests(&keeper)
    );
    assert_eq!(
        order_of(&keeper).last().map(String::as_str),
        Some("9"),
        "CLAIM ({leg}, 4, the witness): the last event the receiver applied is document 9: {:?}",
        order_world_requests(&keeper)
    );
}

/// S1, a receiver that KEEPS a token. RED before the fix at 1 (by reading): B holds its own token, which the pass does not
/// judge, so no notice goes to the receiver (only a member that takes over another's token is told to read again, by the
/// refusal for a span held as state). Past claim 1, the code before the fix would pass claim 2 (C takes over B's token and
/// the refusal speaks, once) and fail claim 3 (B takes over C's token and the same refusal speaks again).
#[tokio::test]
async fn a_marks_time_told_is_kept_for_each_member_to_a_keeping_receiver() {
    a_marks_time_told_is_kept_for_each_member("wh4b_s1", "S1", true).await;
}

/// S1n, a receiver with NO token. RED before the fix at 1: a pass with no token tells no span, so B tells
/// nothing.
#[tokio::test]
async fn a_marks_time_told_is_kept_for_each_member_to_a_receiver_with_no_token() {
    a_marks_time_told_is_kept_for_each_member("wh4b_s1n", "S1n", false).await;
}

/// WH-4e-1: what a notice told is handed on by an EMPTY delivery, a receiver that KEEPS a token. The world of S1
/// ([`a_field_world_with_document_one_delivered`]) with a C that owes nothing of its own: W writes document 1 of `notes` and B
/// takes it by a one-collection page; B passes and tells it. C takes B's entries, B's records among them, and the same page
/// of `notes` from W, and takes over. PREMISES: the token the receiver holds is B's and names no component for C, and C's
/// witnessed vector does, so C's first pass owes an empty delivery; C holds the top above its witnessed vector at W's origin,
/// and no top above one B holds, so what B told covers them; C has no mark time of `orders`. CLAIM (setup read): B's pass
/// brings ONE notice. CLAIMS: (1) C's first pass sends exactly ONE request, with NO events, answered `200`, and the receiver
/// holds the token it carried, which C issued; (2) two more passes of C tell no second notice, and send nothing; (3) the
/// witness: a later insert is the next body, with no `invalidate`. Claim 1 stands apart, so that the row cannot pass where no
/// empty delivery was sent. Plant: an empty delivery's token that forgets the tops the receiver was told of (2).
#[tokio::test]
async fn an_empty_delivery_after_a_takeover_hands_on_the_tops_told_and_a_keeping_receiver_is_not_told_again()
 {
    let (leg, id) = ("WH-4e-1", "wh4e_1");
    let (_dirs, w, b, keeper) = a_field_world_with_document_one_delivered(id, leg, true).await;
    let top = a_page_of_notes(&w, &b, 1);
    fresh_pass(&b, node(0xBB)).await;
    assert_eq!(
        state_applied_applied(&keeper),
        1,
        "CLAIM ({leg}, setup read): B tells the top in ONE notice, accepted: {:?}",
        order_world_requests(&keeper)
    );
    let c_dir = tempfile::tempdir().unwrap();
    let c = state_for(&c_dir);
    replicate(&c, &b);
    by_pages(&c.engine, &w.engine, w.engine.get_collection("shop", "notes").unwrap().id);
    let token = keeper.held().expect("premise: the receiver holds a token");
    let (own, witnessed) = (c.engine.origin(), c.engine.witnessed_vector().unwrap());
    assert!(
        issuer_of(&token) == Some(b.engine.origin())
            && delivered_of(&token).get(own) == Hlc::ZERO
            && witnessed.get(own) > Hlc::ZERO,
        "premise ({leg}): the receiver's token is B's and names no component for C, and C's witnessed vector does: token \
         {:?}, witnessed {witnessed:?}",
        delivered_of(&token)
    );
    let (held_b, held_c) = (b.engine.state_held().unwrap(), c.engine.state_held().unwrap());
    assert!(
        held_c.get(top.origin()) >= top.hlc
            && witnessed.get(top.origin()) < top.hlc
            && held_c.iter().all(|(origin, hlc)| held_b.get(origin) >= hlc),
        "premise ({leg}): C holds the top above its witnessed vector, and no top above one B holds: top {top:?}, B \
         {held_b:?}, C {held_c:?}, witnessed {witnessed:?}"
    );
    let mark = c.engine.get_collection("shop", "orders").unwrap().mark.for_webhooks();
    assert!(mark.is_none(), "premise ({leg}): C has no mark time of `orders`: {mark:?}");

    let at = keeper.seen().len();
    fresh_pass(&c, node(0xCC)).await;
    let sent: Vec<Seen> = keeper.seen().into_iter().skip(at).collect();
    assert!(
        sent.len() == 1
            && sent[0].status == 200
            && events_of(&sent[0]).is_empty()
            && from_of(&sent[0]) == Some(token.as_str())
            && keeper.held().as_deref() == to_of(&sent[0])
            && keeper.held().as_deref().and_then(issuer_of) == Some(own),
        "CLAIM ({leg}, 1): C's first pass sends ONE request, with no events, from B's token, and the receiver holds the \
         token of C's that it carried: {:?}",
        drop_world_sent_since(&keeper, at)
    );
    for _ in 0..2 {
        fresh_pass(&c, node(0xCC)).await;
    }
    assert!(
        state_applied_applied(&keeper) == 1 && keeper.seen().len() == at + 1,
        "CLAIM ({leg}, 2): after the empty delivery C tells no second notice, and sends nothing: {:?}",
        drop_world_sent_since(&keeper, at)
    );
    later();
    drop_world_insert(&c, 9);
    let at = keeper.seen().len();
    fresh_pass(&c, node(0xCC)).await;
    assert!(
        drop_world_next_body_is(&keeper, at, 9),
        "CLAIM ({leg}, 3, the witness): a later insert is the next body, with no `invalidate`: {:?}",
        drop_world_sent_since(&keeper, at)
    );
}

// -- Tell the drop again -------------------------------------------------------------------------------------------------
//
// A member that sends a read-again while its own removal of a dropped collection is not through the removal time the
// receiver was told of builds a token that says so, and the receiver then reads the old life's documents back from it.
// The member that has finished the removal tells the drop once more, and that clears the mark. Only a receiver that keeps a
// token has one: with no token there is no mark, which is a stated limit, so there is no row for it. Every row claims what
// the receiver is SENT or applies, and names nothing the fix adds.

/// How many `invalidate` events, reason `CollectionDropped`, the receiver applied.
fn collection_dropped_applied(keeper: &Keeper) -> usize {
    invalidates(keeper).iter().filter(|e| e["reason"] == "CollectionDropped").count()
}

/// The `invalidate` events, reason `CollectionDropped`, in the requests the receiver answered `200` from request `at` on.
fn collection_dropped_since(keeper: &Keeper, at: usize) -> Vec<Value> {
    keeper
        .seen()
        .iter()
        .skip(at)
        .filter(|seen| seen.status == 200)
        .flat_map(|seen| invalidates_in(&events_of(seen)))
        .filter(|event| event["reason"] == "CollectionDropped")
        .collect()
}

/// Whether `events` is exactly ONE drop notice whose `clusterTime` is `t`, and it is the last `invalidate` the receiver
/// applied.
fn one_drop_notice_for_t_and_it_is_the_last(keeper: &Keeper, events: &[Value], t: Hlc) -> bool {
    events.len() == 1
        && cluster_time(&events[0]["clusterTime"]) == (t.wall_ms, u64::from(t.counter))
        && invalidates(keeper).last().is_some_and(|last| last["reason"] == "CollectionDropped")
}

/// `member` is given the drop's entry and finishes the removal. PREMISE: its removal is complete at `t`.
fn the_drop_is_given_to(
    member: &kimmy_api::SharedState,
    drop_entry: &kimmy_core::OplogEntry,
    t: &kimmy_core::Stamp,
    leg: &str,
    who: &str,
) {
    member.engine.apply_batch(std::slice::from_ref(drop_entry)).unwrap();
    member.engine.finish_purges_now().unwrap();
    assert!(
        matches!(
            member.engine.removal_time("shop", "orders"),
            Ok(kimmy_storage::RemovalTime::Complete(complete)) if complete == t.hlc
        ),
        "premise ({leg}): {who}'s removal is complete at T once it is given the drop: T {t:?}, removal {:?}",
        member.engine.removal_time("shop", "orders")
    );
}

/// The world of the rows below. WORLD BUILT BY HAND. A makes `shop.orders` with document 1 and delivers it to a receiver that
/// keeps a token (T_A); B takes everything A holds; W takes it too and writes document 3, which B does not take yet; then A
/// drops `orders` (T), finishes its removal and tells the receiver (it holds T2, and has applied ONE more
/// `CollectionDropped`). B is given neither the drop nor A's newer record. W writes document 1 of `shop.notes` and B takes it
/// by a page, so B holds state the receiver was never told of. B's first send is from T_A and is refused `412` naming T2; B
/// passes five times, and its read-again from T2 is accepted: B built that token while its own removal was not begun, and
/// before it held document 3. Only then does B take document 3 as an entry and pass twice more; document 3 is at or below T,
/// which the receiver was told, so it is not sent. With `dropped_before` the name was dropped once before (T0), made again
/// and registered after, so B's removal is complete at T0, which is below T. A's first pass sends the first life's document 1
/// and tells no drop, and B's first send, from T_A, is a `CollectionDropped` at T0, refused `412`. B and W take A's log
/// twice, the second time after their purges. CLAIM (setup read): A tells the drop (T) once; the first send was refused `412`
/// naming T2, and the receiver applied ONE `StateApplied` after it. PREMISES: document 3's stamp is below T; documents 1 and
/// 3 stand on B; B's removal is not begun (or, with `dropped_before`, complete at T0). Answers the directories (A's, B's,
/// W's), B, the receiver, T and the drop's entry, and how many requests the receiver had seen when B began to pass.
struct BehindTheDrop {
    dirs: Vec<tempfile::TempDir>,
    b: kimmy_api::SharedState,
    keeper: Arc<Keeper>,
    t: kimmy_core::Stamp,
    drop_entry: kimmy_core::OplogEntry,
    at_b: usize,
}

async fn a_member_that_sent_a_read_again_before_its_removal(id: &str, leg: &str) -> BehindTheDrop {
    the_world_of_the_read_again(id, leg, false).await
}

async fn the_world_of_the_read_again(id: &str, leg: &str, dropped_before: bool) -> BehindTheDrop {
    let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
    let (a, b, w) = (state_for(&dirs[0]), state_for(&dirs[1]), state_for(&dirs[2]));
    let t0 = if dropped_before {
        insert(&a, 1);
        later();
        let t0 = drop_orders(&a);
        later();
        Some(t0)
    } else {
        None
    };
    insert(&a, 1);
    let keeper = keeping_receiver(&a, id, &[]).await;
    fresh_pass(&a, node(0xAA)).await;
    let t_a = keeper.held().unwrap_or_else(|| {
        panic!(
            "CLAIM ({leg}, setup read): A delivers document 1, and the receiver holds T_A: {:?}",
            keeper.seen()
        )
    });
    let told_before = collection_dropped_applied(&keeper);
    replicate(&b, &a);
    replicate(&w, &a);
    if dropped_before {
        b.engine.finish_purges_now().unwrap();
        w.engine.finish_purges_now().unwrap();
        // The first window stopped at the second creation, which waits for the purge of the first life: take the rest.
        replicate(&b, &a);
        replicate(&w, &a);
        assert!(
            b.engine.get_collection("shop", "orders").is_ok()
                && w.engine.get_collection("shop", "orders").is_ok(),
            "premise ({leg}): the name made again stands on B and on W"
        );
    }
    later();
    let on_w = w.engine.get_collection("shop", "orders").unwrap();
    w.engine.insert(&on_w, doc! { "_id": 3_i64, "v": 3_i64 }).unwrap();
    later();
    let t = drop_orders(&a);
    assert!(
        stamp_of(&w.engine, kimmy_core::OpKind::Insert, 3).hlc < t.hlc,
        "premise ({leg}): document 3 was written on W before the drop: {:?}, T {t:?}",
        stamp_of(&w.engine, kimmy_core::OpKind::Insert, 3)
    );
    let drop_entry = everything(&a.engine)
        .into_iter()
        .filter(|e| e.kind == kimmy_core::OpKind::DropCollection && e.collection == orders_id())
        .max_by_key(|e| e.stamp)
        .expect("CLAIM (setup read): the drop's entry is logged");
    for _ in 0..3 {
        fresh_pass(&a, node(0xAA)).await;
    }
    let t2 = keeper.held().unwrap_or_default();
    assert!(
        collection_dropped_applied(&keeper) == told_before + 1 && !t2.is_empty() && t2 != t_a,
        "CLAIM ({leg}, setup read): A tells the drop (T) once, and the receiver holds a token of A's after it: {:?}",
        order_world_requests(&keeper)
    );
    a_page_of_notes(&w, &b, 1);
    let at_b = keeper.seen().len();
    for _ in 0..5 {
        fresh_pass(&b, node(0xBB)).await;
    }
    let refused = keeper
        .seen()
        .iter()
        .skip(at_b)
        .any(|s| s.status == 412 && s.token.as_deref() == Some(t2.as_str()));
    assert!(
        refused
            && state_applied_applied(&keeper) == 1
            && keeper.held().is_some_and(|held| held != t2),
        "CLAIM ({leg}, setup read): B's send from T_A is refused `412` naming T2, and its read-again from T2 is \
         accepted: {:?}",
        id_world_summary(&keeper, at_b)
    );
    // Document 3 reaches B only now, as an entry, after the read-again was accepted: its token's vector cannot cover it.
    let document_3: Vec<_> = everything(&w.engine)
        .into_iter()
        .filter(|e| {
            e.kind == kimmy_core::OpKind::Insert && e.doc_id == Some(kimmy_core::DocId::Int64(3))
        })
        .collect();
    b.engine.apply_batch(&document_3).unwrap();
    for _ in 0..2 {
        fresh_pass(&b, node(0xBB)).await;
    }
    let removal_is_as_expected = match t0 {
        None => matches!(
            b.engine.removal_time("shop", "orders"),
            Ok(kimmy_storage::RemovalTime::Nothing)
        ),
        Some(t0) => matches!(
            b.engine.removal_time("shop", "orders"),
            Ok(kimmy_storage::RemovalTime::Complete(complete)) if complete == t0.hlc
        ),
    };
    assert!(
        holds_in(&b.engine, "orders", 1)
            && holds_in(&b.engine, "orders", 3)
            && removal_is_as_expected,
        "premise ({leg}): documents 1 and 3 stand on B, and B's removal is {}: {:?}",
        t0.map_or("not begun".to_string(), |t0| format!("complete at the earlier drop {t0:?}")),
        b.engine.removal_time("shop", "orders")
    );
    BehindTheDrop { dirs, b, keeper, t, drop_entry, at_b }
}

/// WH-4-2b, a receiver that keeps a token. [`a_member_that_sent_a_read_again_before_its_removal`], then B is given the drop
/// and passes three times. PREMISE: B's removal is complete at T. CLAIMS (WH-4-2b): (1) from the passes on, the receiver
/// applied ONE `invalidate`, `CollectionDropped`, with T as its `clusterTime`, and it is the last `invalidate` applied: B
/// tells the drop once more, now that its removal is complete; (2) a heartbeat's write, a restart of B and more passes tell
/// it no more; (3) from the first `invalidate` on, no event applied is at or below T: document 3, written below T and
/// reaching B only after its read-again was accepted, is never sent; (4) a later insert into the name made again is the
/// next body. RED before the fix at 1: B's token says the drop was told, and nothing says the read-again was built before
/// B's removal. Plants: the mark never set, or not read where the drop is owed (1); the drop's token keeping the mark (1, B
/// passes three times and sends it each time); the removal time told lowered in the read-again's token (3).
#[tokio::test]
async fn a_member_that_sent_a_read_again_before_its_removal_tells_the_drop_again_when_it_has_finished_it()
 {
    let (leg, id) = ("WH-4-2b", "wh4c_2b");
    let world = a_member_that_sent_a_read_again_before_its_removal(id, leg).await;
    let (keeper, t) = (Arc::clone(&world.keeper), world.t);
    the_drop_is_given_to(&world.b, &world.drop_entry, &t, leg, "B");
    let at = keeper.seen().len();
    for _ in 0..3 {
        fresh_pass(&world.b, node(0xBB)).await;
    }
    let told = collection_dropped_since(&keeper, at);
    assert!(
        one_drop_notice_for_t_and_it_is_the_last(&keeper, &told, t.hlc),
        "CLAIM ({leg}, 1): B, whose removal is complete, tells the drop once more, and it is the last `invalidate`: {:?}",
        order_world_requests(&keeper)
    );
    pass_under(&world.b, node(0xBB), every_pass_records()).await;
    fresh_pass(&world.b, node(0xBB)).await;
    let b = order_world_restart(world.b, &world.dirs[1]);
    for _ in 0..2 {
        fresh_pass(&b, node(0xBB)).await;
    }
    assert_eq!(
        collection_dropped_applied(&keeper),
        2,
        "CLAIM ({leg}, 2): a heartbeat's write, a restart and more passes tell the drop no more: {:?}",
        order_world_requests(&keeper)
    );
    drop_world_nothing_at_or_below_after(&keeper, t.hlc, &format!("{leg}, 3"));
    later();
    insert(&b, 2);
    let at = keeper.seen().len();
    fresh_pass(&b, node(0xBB)).await;
    assert!(
        drop_world_next_body_is(&keeper, at, 2),
        "CLAIM ({leg}, 4): a later insert into the name made again is the next body, with no `invalidate`: {:?}",
        drop_world_sent_since(&keeper, at)
    );
}

/// WH-4-2b, the member that takes over first. [`a_member_that_sent_a_read_again_before_its_removal`]; C takes everything B
/// holds, B's record among it, and is given the drop, so its removal is complete; B is never given the drop. C passes three
/// times. PREMISES: document 1 stands on C and C's removal is not begun before it is given the drop; B's removal is not begun
/// after. CLAIM (WH-4-2b, C first): from C's passes on, the receiver applied ONE `invalidate`, `CollectionDropped`, with T as
/// its `clusterTime`, the last `invalidate` applied: the mark is in the token the receiver holds, not in B's memory or
/// record. RED before the fix: C finds the drop already told. Plant: the mark kept in B's memory or record only.
#[tokio::test]
async fn a_member_that_takes_over_a_read_again_built_before_its_members_removal_tells_the_drop_again()
 {
    let (leg, id) = ("WH-4-2b, C first", "wh4c_2b_c");
    let world = a_member_that_sent_a_read_again_before_its_removal(id, leg).await;
    let (keeper, t) = (Arc::clone(&world.keeper), world.t);
    let c_dir = tempfile::tempdir().unwrap();
    let c = state_for(&c_dir);
    replicate(&c, &world.b);
    assert!(
        holds_in(&c.engine, "orders", 1)
            && matches!(
                c.engine.removal_time("shop", "orders"),
                Ok(kimmy_storage::RemovalTime::Nothing)
            ),
        "premise ({leg}): document 1 stands on C and C's removal is not begun: {:?}",
        c.engine.removal_time("shop", "orders")
    );
    the_drop_is_given_to(&c, &world.drop_entry, &t, leg, "C");
    assert!(
        matches!(
            world.b.engine.removal_time("shop", "orders"),
            Ok(kimmy_storage::RemovalTime::Nothing)
        ),
        "premise ({leg}): B is not given the drop: {:?}",
        world.b.engine.removal_time("shop", "orders")
    );
    let at = keeper.seen().len();
    for _ in 0..3 {
        fresh_pass(&c, node(0xCC)).await;
    }
    let told = collection_dropped_since(&keeper, at);
    assert!(
        one_drop_notice_for_t_and_it_is_the_last(&keeper, &told, t.hlc),
        "CLAIM ({leg}, 1): C, whose removal is complete, tells the drop once more, and it is the last `invalidate`: {:?}",
        order_world_requests(&keeper)
    );
}

/// WH-4-2b, an ordinary delivery between the read-again and the removal.
/// [`a_member_that_sent_a_read_again_before_its_removal`]; B writes document 2 into the collection it still holds (above T)
/// and passes, and the receiver accepts it. CLAIM (setup read): document 2 is the last event applied. B is then given the
/// drop and passes three times. PREMISE: B's removal is complete at T. CLAIM (WH-4-2b, a delivery between, 1): from those
/// passes on, the receiver applied ONE `invalidate`, `CollectionDropped`, with T as its `clusterTime`, the last `invalidate`
/// applied: the mark rode through the ordinary delivery. RED before the fix at 1. Plant: the ordinary delivery's token
/// dropping the mark.
#[tokio::test]
async fn the_drop_is_told_again_after_an_ordinary_delivery_follows_the_read_again_and_comes_before_the_removal()
 {
    let (leg, id) = ("WH-4-2b, a delivery between", "wh4c_2b_between");
    let world = a_member_that_sent_a_read_again_before_its_removal(id, leg).await;
    let (keeper, t) = (Arc::clone(&world.keeper), world.t);
    later();
    insert(&world.b, 2);
    fresh_pass(&world.b, node(0xBB)).await;
    assert_eq!(
        keeper.applied_ids().last(),
        Some(&"2".to_string()),
        "CLAIM ({leg}, setup read): B's ordinary delivery of document 2 is accepted: {:?}",
        order_world_requests(&keeper)
    );
    the_drop_is_given_to(&world.b, &world.drop_entry, &t, leg, "B");
    let at = keeper.seen().len();
    for _ in 0..3 {
        fresh_pass(&world.b, node(0xBB)).await;
    }
    let told = collection_dropped_since(&keeper, at);
    assert!(
        one_drop_notice_for_t_and_it_is_the_last(&keeper, &told, t.hlc),
        "CLAIM ({leg}, 1): B tells the drop once more after the ordinary delivery, and it is the last `invalidate`: {:?}",
        order_world_requests(&keeper)
    );
}

/// WH-4-2b, a name dropped once before. [`the_world_of_the_read_again`] with the name dropped (T0), made again and only
/// then registered, so B takes it all and its removal is complete at T0, below T, before the drop is given to it. B's
/// read-again from T2 is accepted as in the other rows. B passes three more times. CLAIM (WH-4-2b, an earlier drop, 1): the
/// receiver applies no `CollectionDropped` from B's passes (its first send, refused `412`, is not applied) until B is
/// given the drop, whatever the mark says: its removal is not through T. B is then given the drop and passes three
/// times. PREMISE: B's removal is complete at T. CLAIM (WH-4-2b, an earlier drop, 2): from those passes on, the
/// receiver applied ONE `invalidate`, `CollectionDropped`, with T as its `clusterTime`, the last `invalidate`
/// applied. Before the fix GREEN at 1 and RED at 2: B's token says T was told, and nothing says the read-again was built
/// while B's removal was only through T0. Plants: a removal that is complete at any time taken as through T, so the mark is
/// never set (2); the drop owed by the mark with no check of the time told (1).
#[tokio::test]
async fn a_member_whose_earlier_removal_is_complete_tells_the_drop_only_once_it_has_finished_the_later_one()
 {
    let (leg, id) = ("WH-4-2b, an earlier drop", "wh4c_2b_again");
    let world = the_world_of_the_read_again(id, leg, true).await;
    let (keeper, t) = (Arc::clone(&world.keeper), world.t);
    for _ in 0..3 {
        fresh_pass(&world.b, node(0xBB)).await;
    }
    let early = collection_dropped_since(&keeper, world.at_b);
    assert!(
        early.is_empty(),
        "CLAIM ({leg}, 1): B, whose removal is through the earlier drop only, tells no drop before it is given T: {:?}",
        order_world_requests(&keeper)
    );
    the_drop_is_given_to(&world.b, &world.drop_entry, &t, leg, "B");
    let at = keeper.seen().len();
    for _ in 0..3 {
        fresh_pass(&world.b, node(0xBB)).await;
    }
    let told = collection_dropped_since(&keeper, at);
    assert!(
        one_drop_notice_for_t_and_it_is_the_last(&keeper, &told, t.hlc),
        "CLAIM ({leg}, 2): B, whose removal is now complete at T, tells the drop once more, the last `invalidate`: {:?}",
        order_world_requests(&keeper)
    );
}

/// WH-4-2b, the guard. GREEN today and on the fixed build. A makes `shop.orders` with document 1 and delivers it (T_A); B takes
/// everything A holds; A drops `orders` (T), finishes its removal and tells the receiver (T2); B is given the drop, so its
/// removal is complete BEFORE it sends anything, and passes three times. CLAIM (1): the receiver applied ONE
/// `CollectionDropped` in all. The name is made again on B, which writes document 2 of the new life; the receiver forgets its
/// token; B passes four times. CLAIM (setup read): the receiver accepted a request from an empty `from` that opens with an
/// `invalidate` (B's read-again, built while its removal was complete). CLAIM (2): still ONE `CollectionDropped` in all. CLAIM
/// (3, the witness): the last event applied is document 2. Plant: the mark always set (2).
#[tokio::test]
async fn a_read_again_from_a_member_whose_removal_is_finished_does_not_have_the_drop_told_again() {
    let (leg, id) = ("WH-4-2b, a finished removal", "wh4c_2b_guard");
    let dirs: Vec<_> = (0..2).map(|_| tempfile::tempdir().unwrap()).collect();
    let (a, b) = (state_for(&dirs[0]), state_for(&dirs[1]));
    insert(&a, 1);
    let keeper = keeping_receiver(&a, id, &[]).await;
    fresh_pass(&a, node(0xAA)).await;
    assert_eq!(
        keeper.applied_ids(),
        vec!["1".to_string()],
        "CLAIM ({leg}, setup read): A delivers document 1"
    );
    replicate(&b, &a);
    later();
    let t = drop_orders(&a);
    let drop_entry = order_world_drop_entry(&a.engine);
    for _ in 0..3 {
        fresh_pass(&a, node(0xAA)).await;
    }
    the_drop_is_given_to(&b, &drop_entry, &t, leg, "B");
    for _ in 0..3 {
        fresh_pass(&b, node(0xBB)).await;
    }
    assert_eq!(
        collection_dropped_applied(&keeper),
        1,
        "CLAIM ({leg}, 1): the receiver was told the drop once, by A: {:?}",
        order_world_requests(&keeper)
    );
    later();
    insert(&b, 2);
    keeper.forget();
    let at = keeper.seen().len();
    for _ in 0..4 {
        fresh_pass(&b, node(0xBB)).await;
    }
    assert!(
        keeper.seen().iter().skip(at).any(|seen| {
            seen.status == 200
                && from_of(seen) == Some("")
                && !invalidates_in(&events_of(seen)).is_empty()
        }),
        "CLAIM ({leg}, setup read): B's read-again from an empty `from` is accepted: {:?}",
        id_world_summary(&keeper, at)
    );
    assert_eq!(
        collection_dropped_applied(&keeper),
        1,
        "CLAIM ({leg}, 2): no second `CollectionDropped` follows the read-again: {:?}",
        order_world_requests(&keeper)
    );
    assert_eq!(
        order_of(&keeper).last().map(String::as_str),
        Some("2"),
        "CLAIM ({leg}, 3, the witness): the last event applied is document 2: {:?}",
        order_world_requests(&keeper)
    );
}

/// WH-4-2b, a refused token. A receiver that keeps a token. WORLD BUILT BY HAND, with three members. A makes `shop.orders`
/// with document 1 and delivers it (T_A); B takes everything A holds; A drops `orders` (T), finishes its removal and tells
/// the receiver, which holds T2, A's own token. W, which has taken nothing of A's, writes documents 10 and 11 of
/// `shop.elsewhere`, a collection the subscription does not want; B takes W's own entries, and a retention pass on B
/// removes every entry but the newest, document 11's. B has now collected, at W's origin, past what T2 delivered, so it
/// refuses T2. B is not given the drop, and takes no page of `notes`, so no span is owed: the only `invalidate` it sends is
/// the read-again, `EventsNotRetained`. B passes four times; its first send, from T_A, is a read-again (T_A names nothing
/// of W's either, so it is refused `Collected` here too) and is refused `412` naming T2. PREMISES: document 10's entry is
/// out of B's log; retention's record on B at W's origin is above T2's delivered vector there; T2's issuer is A; B
/// holds nothing as state above T2's vector and no mark of `orders`; document 1 stands on B and B's removal is not
/// begun. CLAIM (setup read): a send was refused `412` naming T2, and the receiver then applied ONE `EventsNotRetained`,
/// alone, from T2, and no `CollectionDropped` from B. B is then given the drop and passes three times. PREMISE: B's
/// removal is complete at T. CLAIM (WH-4-2b, a refused token, 1): from those passes on, the receiver applied ONE
/// `invalidate`, `CollectionDropped`, with T as its `clusterTime`, and it is the last `invalidate` applied: B tells the
/// drop once more, now that its removal is complete.
/// RED before the fix at 1: the read-again's token says the drop was told, and nothing says it was sent before B's removal.
/// Plants: the mark not set where the read-again of a refused token is built (1).
#[tokio::test]
async fn a_member_that_refuses_the_receivers_token_tells_the_drop_again_when_it_has_finished_its_removal()
 {
    let (leg, id) = ("WH-4-2b, a refused token", "wh4c_2b_refused");
    let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
    let (a, b, w) = (state_for(&dirs[0]), state_for(&dirs[1]), state_for(&dirs[2]));
    insert(&a, 1);
    let keeper = keeping_receiver(&a, id, &[]).await;
    fresh_pass(&a, node(0xAA)).await;
    let t_a = keeper.held().unwrap_or_else(|| {
        panic!(
            "CLAIM ({leg}, setup read): A delivers document 1, and the receiver holds T_A: {:?}",
            keeper.seen()
        )
    });
    let told_before = collection_dropped_applied(&keeper);
    replicate(&b, &a);
    later();
    let t = drop_orders(&a);
    let drop_entry = order_world_drop_entry(&a.engine);
    for _ in 0..3 {
        fresh_pass(&a, node(0xAA)).await;
    }
    let t2 = keeper.held().unwrap_or_default();
    assert!(
        collection_dropped_applied(&keeper) == told_before + 1 && !t2.is_empty() && t2 != t_a,
        "CLAIM ({leg}, setup read): A tells the drop (T) once, and the receiver holds a token of A's after it: {:?}",
        order_world_requests(&keeper)
    );
    later();
    let ten = insert_elsewhere(&w, 10);
    later();
    insert_elsewhere(&w, 11);
    b.engine.apply_batch(&own_entries(&w.engine)).unwrap();
    retention_now(&b);
    let w_origin = w.engine.origin();
    let state_held = b.engine.state_held().unwrap();
    let no_span = state_held.iter().all(|(o, held)| held <= delivered_of(&t2).get(o));
    let orders_on_b = b.engine.get_collection("shop", "orders").unwrap();
    let no_mark = orders_on_b.mark.for_webhooks().is_none();
    assert!(
        !b.engine.has_oplog_entry(&ten).unwrap()
            && b.engine.oplog_collected().unwrap().get(w_origin) > delivered_of(&t2).get(w_origin)
            && issuer_of(&t2) == Some(a.engine.origin())
            && no_span
            && no_mark
            && holds_in(&b.engine, "orders", 1)
            && matches!(
                b.engine.removal_time("shop", "orders"),
                Ok(kimmy_storage::RemovalTime::Nothing)
            ),
        "premise ({leg}): retention on B took document 10 and collected past T2 at W's origin; T2 is A's; B holds no \
         state above T2 and no mark of `orders`; document 1 stands on B, and B's removal is not begun: {:?}",
        b.engine.removal_time("shop", "orders")
    );
    let at_b = keeper.seen().len();
    for _ in 0..4 {
        fresh_pass(&b, node(0xBB)).await;
    }
    let sent = keeper.seen();
    let refused =
        sent.iter().skip(at_b).any(|s| s.status == 412 && s.token.as_deref() == Some(t2.as_str()));
    let read_again_from_t2 = sent
        .iter()
        .skip(at_b)
        .any(|s| s.status == 200 && from_of(s) == Some(t2.as_str()) && a_read_again_alone(s));
    assert!(
        refused
            && read_again_from_t2
            && read_agains_applied(&keeper) == 1
            && collection_dropped_applied(&keeper) == told_before + 1,
        "CLAIM ({leg}, setup read): B's send is refused `412` naming T2, and its read-again from T2 is accepted \
         alone, ONE `EventsNotRetained` in all, and no drop from B: {:?}",
        id_world_summary(&keeper, at_b)
    );
    the_drop_is_given_to(&b, &drop_entry, &t, leg, "B");
    let at = keeper.seen().len();
    for _ in 0..3 {
        fresh_pass(&b, node(0xBB)).await;
    }
    let told = collection_dropped_since(&keeper, at);
    assert!(
        one_drop_notice_for_t_and_it_is_the_last(&keeper, &told, t.hlc),
        "CLAIM ({leg}, 1): B, whose removal is complete, tells the drop once more, and it is the last `invalidate`: {:?}",
        order_world_requests(&keeper)
    );
}

// -- After a rewind, every receiver is told once to read again ----------------------------------------------------------
//
// `kimmyd restore --until` restores a backup, rewinds it to a time and starts it under the same node. What a receiver of
// that store was shown, or read, can then be in it no longer. So every receiver is told ONE `invalidate` after a rewind,
// whatever its token or its progress record names, and delivery goes on after it.
//
// Labels as everywhere here: a `premise` reads the test's own steps and what storage answers to them; a `CLAIM (.., setup
// read)` reads what the dispatcher sent or recorded on the way to the row's own claims.

/// The token the receiver holds, decoded.
fn token_the_receiver_holds(keeper: &Keeper, leg: &str) -> kimmy_core::ResumeToken {
    let text = keeper
        .held()
        .unwrap_or_else(|| panic!("CLAIM ({leg}, setup read): the receiver holds a token"));
    read_token(&text)
        .unwrap_or_else(|| panic!("CLAIM ({leg}, setup read): the receiver's token is not empty"))
}

/// A target for a rewind: above everything written so far, and below whatever is written next.
fn a_target_now() -> Hlc {
    later();
    let until = Hlc::new(kimmy_storage::physical_now_ms(), 0);
    later();
    until
}

/// `backup` restored in `dir`, opened and not rewound yet.
fn restored_engine(backup: &[u8], dir: &tempfile::TempDir) -> Engine {
    let path = dir.path().join("kimmy.redb");
    let mut input = backup;
    kimmy_storage::backup::restore(&path, &mut input).unwrap();
    Engine::open(&path).unwrap()
}

/// `engine` rewound to `until` and closed, and the store in `dir` opened again: the last steps of `kimmyd restore --until`.
/// Answers the store and how many entries the rewind discarded. CLAIM (setup read): the rewind is not refused.
fn rewind_and_open(
    engine: Engine,
    dir: &tempfile::TempDir,
    until: Hlc,
    leg: &str,
) -> (kimmy_api::SharedState, usize) {
    let outcome = engine
        .rewind_to(until)
        .unwrap_or_else(|e| panic!("CLAIM ({leg}, setup read): the rewind is not refused: {e:?}"));
    engine.close().map_err(|e| format!("{e:?}")).unwrap();
    later();
    (state_for(dir), outcome.oplog_discarded)
}

/// The store of `state`, in `dir`, rewound in place. PREMISE: nothing else holds its engine. CLAIM (setup read): the
/// rewind discarded entries.
fn rewound_in_place(
    state: kimmy_api::SharedState,
    dir: &tempfile::TempDir,
    until: Hlc,
    leg: &str,
) -> kimmy_api::SharedState {
    let engine = Arc::clone(&state.engine);
    drop(state);
    let engine = Arc::try_unwrap(engine).unwrap_or_else(|_| {
        panic!("premise ({leg}): nothing else holds the engine for the rewind")
    });
    let (state, discarded) = rewind_and_open(engine, dir, until, leg);
    assert!(discarded >= 1, "CLAIM ({leg}, setup read): the rewind discarded entries");
    state
}

/// What `state` and its receiver did since request `at`: what the listing says the subscription waits on, the nodes by
/// name, and for every request the status, whether `from` was empty, what the receiver named, and the events.
fn what_was_sent(
    state: &kimmy_api::SharedState,
    keeper: &Keeper,
    at: usize,
    nodes: &[(&str, NodeId)],
) -> String {
    let waiting = list(state, &root(), "shop", "orders")
        .map(|all| all["webhooks"][0]["waitingOn"].to_string())
        .unwrap_or_else(|e| format!("{e:?}"));
    let nodes: Vec<String> = nodes.iter().map(|(name, node)| format!("{name} is {node}")).collect();
    let requests: Vec<_> = keeper
        .seen()
        .iter()
        .skip(at)
        .map(|s| (s.status, from_of(s) == Some(""), s.token.clone(), events_of(s)))
        .collect();
    format!(
        "Listed as waiting on: {waiting} ({}). The requests (status, `from` empty, named, events): {requests:?}",
        nodes.join(", ")
    )
}

/// `state` writes document 4 and passes ten times. CLAIM (`leg`, told): the receiver applies an `invalidate`, of whatever
/// reason: it has `what`, which the store no longer holds, so it has to read again.
async fn is_told(
    state: &kimmy_api::SharedState,
    keeper: &Keeper,
    leg: &str,
    what: &str,
    nodes: &[(&str, NodeId)],
) {
    let (at, before) = (keeper.seen().len(), invalidates_applied(keeper));
    insert(state, 4);
    for _ in 0..10 {
        fresh_pass(state, node(0xAA)).await;
    }
    assert!(
        invalidates_applied(keeper) > before,
        "CLAIM ({leg}, told): the receiver is told to read again: it has {what}, which the store no longer holds. {}",
        what_was_sent(state, keeper, at, nodes)
    );
}

/// `state` writes document 5 and passes five times. CLAIM (`leg`, delivery goes on): the receiver applies document 5.
async fn goes_on(
    state: &kimmy_api::SharedState,
    keeper: &Keeper,
    leg: &str,
    nodes: &[(&str, NodeId)],
) {
    let at = keeper.seen().len();
    insert(state, 5);
    for _ in 0..5 {
        fresh_pass(state, node(0xAA)).await;
    }
    assert!(
        keeper.applied_ids().contains(&"5".to_string()),
        "CLAIM ({leg}, delivery goes on): the receiver is sent document 5: {}",
        what_was_sent(state, keeper, at, nodes)
    );
}

/// [`is_told`], then [`goes_on`]. A read-again covers document 4 where it was written before it, so the change that shows
/// that delivery goes on is one written after the receiver was told.
async fn is_told_and_delivery_goes_on(
    state: &kimmy_api::SharedState,
    keeper: &Keeper,
    leg: &str,
    what: &str,
    nodes: &[(&str, NodeId)],
) {
    is_told(state, keeper, leg, what, nodes).await;
    goes_on(state, keeper, leg, nodes).await;
}

/// `state` passes four times with nothing new to send, then writes document `next` and passes four times more. CLAIMS:
/// (`leg`, told once) in the first four the receiver applies ONE `invalidate`, of whatever reason; (`leg`, and then no
/// more) it then applies `next`, and no other `invalidate`.
async fn is_told_once(
    state: &kimmy_api::SharedState,
    keeper: &Keeper,
    leg: &str,
    next: i64,
    nodes: &[(&str, NodeId)],
) {
    let (at, before) = (keeper.seen().len(), invalidates_applied(keeper));
    for _ in 0..4 {
        fresh_pass(state, node(0xAA)).await;
    }
    assert_eq!(
        invalidates_applied(keeper),
        before + 1,
        "CLAIM ({leg}, told once): the receiver is told ONE `invalidate`, with nothing new to send: {}",
        what_was_sent(state, keeper, at, nodes)
    );
    insert(state, next);
    for _ in 0..4 {
        fresh_pass(state, node(0xAA)).await;
    }
    assert!(
        keeper.applied_ids().contains(&next.to_string())
            && invalidates_applied(keeper) == before + 1,
        "CLAIM ({leg}, and then no more): the receiver is sent document {next}, and no second `invalidate`: {}",
        what_was_sent(state, keeper, at, nodes)
    );
}

/// `state` passes three times, each pass with its heartbeat due, so that what was told is written again where the pass
/// writes a record. CLAIM (`leg`, `when`, no more): the receiver is sent no `invalidate`, applied or not.
async fn nothing_more_is_told(
    state: &kimmy_api::SharedState,
    keeper: &Keeper,
    leg: &str,
    when: &str,
) {
    let at = keeper.seen().len();
    for _ in 0..3 {
        pass_under(state, node(0xAA), every_pass_records()).await;
    }
    let sent: Vec<Value> = keeper.seen().iter().skip(at).flat_map(events_of).collect();
    assert!(
        invalidates_in(&sent).is_empty(),
        "CLAIM ({leg}, {when}, no more): no `invalidate` is sent: {sent:?}"
    );
}

/// M before its rewind, with a receiver that has what the rewind will take away.
struct BeforeARewind {
    dir: tempfile::TempDir,
    m: kimmy_api::SharedState,
    keeper: Arc<Keeper>,
    until: Hlc,
}

/// M delivers document 1, the rewind's target is taken, and M writes document 7. With `shown` M also delivers 7; without,
/// no pass runs, so nothing that the receiver was sent is above the target, and only the rewind itself says that it has to
/// read again. The receiver keeps a token, or with `keeping` false has none.
///
/// PREMISE: 7 is above the target. CLAIMS (setup read): 1 is applied, and 7 only with `shown`, where the token of a
/// receiver that keeps one records 7 as shown.
async fn a_receiver_before_a_rewind(
    id: &str,
    leg: &str,
    keeping: bool,
    shown: bool,
) -> BeforeARewind {
    let dir = tempfile::tempdir().unwrap();
    let m = state_for(&dir);
    document_orders(&m);
    m.engine.create_system_collection("__kimmy", "__webhook_progress").unwrap();
    let keeper = if keeping {
        keeping_receiver(&m, id, &[]).await
    } else {
        tokenless_receiver(&m, id, &[]).await
    };
    later();
    drop_world_insert(&m, 1);
    fresh_pass(&m, node(0xAA)).await;
    let until = a_target_now();
    let seven = drop_world_insert(&m, 7);
    if shown {
        fresh_pass(&m, node(0xAA)).await;
    }
    later();
    assert!(until < seven.hlc, "premise ({leg}): 7 is above the rewind's target");
    assert_eq!(
        keeper.applied_ids(),
        order_world_order(if shown { &["1", "7"] } else { &["1"] }),
        "CLAIM ({leg}, setup read): 1 is delivered, and 7 only where the row asks for it"
    );
    if keeping && shown {
        let shown = h_of(Some(&token_the_receiver_holds(&keeper, leg)));
        assert!(
            shown.get(seven.origin()) >= seven.hlc,
            "CLAIM ({leg}, setup read): the receiver's token records 7 as shown: {shown:?}, 7 {seven:?}"
        );
    }
    BeforeARewind { dir, m, keeper, until }
}

/// `world`'s M rewound in place. CLAIM (setup read): it holds 1 and no longer 7.
fn rewound_without_seven(
    world: BeforeARewind,
    leg: &str,
) -> (tempfile::TempDir, kimmy_api::SharedState, Arc<Keeper>) {
    let BeforeARewind { dir, m, keeper, until } = world;
    let m = rewound_in_place(m, &dir, until, leg);
    assert!(
        holds(&m.engine, 1) && !holds(&m.engine, 7),
        "CLAIM ({leg}, setup read): the rewound store holds 1 and no longer 7"
    );
    (dir, m, keeper)
}

// -- What the receiver read, and its token does not name ----------------------------------------------------------------
//
// A read-again has the receiver read the collection as the member holds it, and adds nothing to what its token records as
// shown. So for what that read showed, the token's STAMP alone can tell of a later rewind, and the next delivery replaces
// it.

/// **A change that arrives late, after a read-again.** `shop.orders` is a `document` collection. A writes 2 and 8, and
/// retention takes 2. P, which has the collection's creation, writes 5. The target is taken. A writes 7. A's first pass
/// sends `EventsNotRetained`, alone, whose place is the cap: 7 is under it, so the receiver reads 7 and it is never an
/// event. With `late`, A then takes 5 and sends it: the token is now stamped at 5, below the target. A is rewound to the
/// target, which takes 7 away.
///
/// CLAIMS (setup read): the read-again is sent alone and applied, and its token is stamped above the target; A held 7
/// then. With `late`: 5 is sent alone and applied, its token is stamped below the target, and does not record 7 as shown.
/// The rewound store has no 7. CLAIMS: [`is_told_and_delivery_goes_on`].
async fn a_read_again_for_collected_events_then_a_rewind(id: &str, leg: &str, late: bool) {
    let dirs: Vec<_> = (0..2).map(|_| tempfile::tempdir().unwrap()).collect();
    let (a, p) = (state_for(&dirs[0]), state_for(&dirs[1]));
    let nodes = [("this member", a.engine.node_id()), ("the peer", p.engine.node_id())];
    document_orders(&a);
    p.engine.apply_batch(&creation(&a.engine)).unwrap();
    a.engine.create_system_collection("__kimmy", "__webhook_progress").unwrap();
    let keeper = keeping_receiver(&a, id, &[]).await;
    later();
    let gone = drop_world_insert(&a, 2);
    later();
    let newest = drop_world_insert(&a, 8);
    later();
    retention_takes(&a, &gone, &newest, leg);
    let five = drop_world_insert(&p, 5);
    let until = a_target_now();
    let seven = drop_world_insert(&a, 7);
    assert!(
        five.hlc < until && until < seven.hlc,
        "premise ({leg}): 5 is below the rewind's target and 7 above it: {five:?}, {until:?}, {seven:?}"
    );
    fresh_pass(&a, node(0xAA)).await;
    let sent = keeper.seen();
    assert!(
        sent.len() == 1
            && sent[0].status == 200
            && a_read_again_alone(&sent[0])
            && holds(&a.engine, 7),
        "CLAIM ({leg}, setup read): A sends `EventsNotRetained`, alone, the receiver applies it, and A holds 7 then: {:?}",
        id_world_summary(&keeper, 0)
    );
    let told = token_the_receiver_holds(&keeper, leg);
    assert!(
        told.hlc >= seven.hlc,
        "CLAIM ({leg}, setup read): the read-again's token is stamped at or above 7: {told:?}"
    );
    if late {
        a.engine.apply_batch(&the_insert(&p.engine, 5)).unwrap();
        assert!(
            a.engine.witnessed_vector().unwrap().get(five.origin()) >= five.hlc,
            "premise ({leg}): A has taken 5 by a batch"
        );
        let at = keeper.seen().len();
        fresh_pass(&a, node(0xAA)).await;
        let sent: Vec<Seen> = keeper.seen().into_iter().skip(at).collect();
        assert!(
            sent.len() == 1 && sent[0].status == 200 && ids_in(&sent[0]) == ["5"],
            "CLAIM ({leg}, setup read): A sends 5, alone, and the receiver applies it: {:?}",
            id_world_summary(&keeper, at)
        );
        let token = token_the_receiver_holds(&keeper, leg);
        assert!(
            token.hlc < until && h_of(Some(&token)).get(seven.origin()) < seven.hlc,
            "CLAIM ({leg}, setup read): the token of 5 is stamped below the target, and does not record 7 as shown: {token:?}"
        );
    }

    let a = rewound_in_place(a, &dirs[0], until, leg);
    assert!(
        !holds(&a.engine, 7) && holds(&a.engine, 8),
        "CLAIM ({leg}, setup read): the rewound store no longer holds 7, and holds 8"
    );
    is_told(&a, &keeper, leg, "document 7", &nodes).await;
    // 5 is the late change's id here, so another document shows that delivery goes on.
    let at = keeper.seen().len();
    insert(&a, 6);
    for _ in 0..5 {
        fresh_pass(&a, node(0xAA)).await;
    }
    assert!(
        keeper.applied_ids().contains(&"6".to_string()),
        "CLAIM ({leg}, delivery goes on): the receiver is sent document 6: {}",
        what_was_sent(&a, &keeper, at, &nodes)
    );
}

/// [`a_read_again_for_collected_events_then_a_rewind`], with the late change.
#[tokio::test]
async fn a_rewind_after_a_late_change_followed_a_read_again_tells_the_receiver_to_read_again() {
    a_read_again_for_collected_events_then_a_rewind("rewind_late", "late change", true).await;
}

/// Its control: no late change, so the receiver still holds the read-again's own token.
#[tokio::test]
async fn a_rewind_straight_after_a_read_again_for_collected_events_tells_the_receiver_to_read_again()
 {
    a_read_again_for_collected_events_then_a_rewind("rewind_late0", "no late change", false).await;
}

/// **The next delivery, after the read-again of a receiver that lost its token.** The world is
/// [`a_lost_read_again_then_a_rewind`]'s with one wanted document more, 3, between two runs of filler: 1 (and, with
/// `frame`, 2), 600 entries of `shop.filler`, 3, 600 entries more, the rewind's target, 7. The read-again, alone or with
/// `frame` ahead of 2, is stamped at the top of the cap, above the target, and the receiver reads 1, 2, 3 and 7. The
/// passes after it send 3, whose window is cut in the second filler: the receiver then holds a token stamped at 3, below
/// the target. The store is rewound to the target, which takes 7 away.
///
/// CLAIMS (setup read): the read-again is sent from empty and applied, and its token is stamped above the target; the
/// store held 7 then; 3 is applied and 7 is not; the token of 3 is stamped below the target, and does not record 7 as
/// shown; the rewound store has no 7. CLAIMS: [`is_told_and_delivery_goes_on`].
async fn a_lost_read_again_the_next_delivery_then_a_rewind(id: &str, leg: &str, frame: bool) {
    let dir = tempfile::tempdir().unwrap();
    let state = state_for(&dir);
    let nodes = [("this member", state.engine.node_id())];
    document_orders(&state);
    state.engine.create_system_collection("__kimmy", "__webhook_progress").unwrap();
    let keeper = keeping_receiver(&state, id, &[]).await;
    later();
    drop_world_insert(&state, 1);
    if frame {
        fresh_pass(&state, node(0xAA)).await;
        assert_eq!(
            keeper.applied_ids(),
            vec!["1".to_string()],
            "CLAIM ({leg}, setup read): 1 is delivered"
        );
        keeper.forget();
        later();
        drop_world_insert(&state, 2);
        let at = keeper.seen().len();
        fresh_pass(&state, node(0xAA)).await;
        assert!(
            keeper
                .seen()
                .get(at)
                .is_some_and(|s| s.status == 412 && s.token.as_deref() == Some("none")),
            "CLAIM ({leg}, setup read): the send of 2 is refused `412` naming `none`: {:?}",
            id_world_summary(&keeper, at)
        );
    }
    order_world_filler(&state, CUT_WINDOW_FILLER);
    let three = drop_world_insert(&state, 3);
    let filler = state.engine.get_collection("shop", "filler").unwrap();
    for n in CUT_WINDOW_FILLER..2 * CUT_WINDOW_FILLER {
        state.engine.insert(&filler, doc! { "_id": n }).unwrap();
    }
    let until = a_target_now();
    let seven = drop_world_insert(&state, 7);
    assert!(
        three.hlc < until && until < seven.hlc,
        "premise ({leg}): 3 is below the rewind's target and 7 above it: {three:?}, {until:?}, {seven:?}"
    );
    if !frame {
        fresh_pass(&state, node(0xAA)).await;
        assert_eq!(
            keeper.applied_ids(),
            vec!["1".to_string()],
            "CLAIM ({leg}, setup read): 1 is delivered, and the window stops in the filler"
        );
        keeper.forget();
        let at = keeper.seen().len();
        let retention_of_zero = dispatch::Limits {
            oplog_retention: std::time::Duration::ZERO,
            ..dispatch::Limits::default()
        };
        pass_under(&state, node(0xAA), retention_of_zero).await;
        assert!(
            keeper.seen().get(at).is_some_and(|s| s.status == 412
                && s.token.as_deref() == Some("none")
                && events_of(s).is_empty()),
            "CLAIM ({leg}, setup read): the empty delivery is refused `412` naming `none`: {:?}",
            id_world_summary(&keeper, at)
        );
    }
    let at = keeper.seen().len();
    fresh_pass(&state, node(0xAA)).await;
    let sent = keeper.seen().get(at).cloned().unwrap_or_else(|| {
        panic!("CLAIM ({leg}, setup read): the pass sends: {:?}", id_world_summary(&keeper, at))
    });
    let events = events_of(&sent);
    assert!(
        sent.status == 200
            && from_of(&sent) == Some("")
            && events.len() == if frame { 2 } else { 1 }
            && events[0]["operationType"] == "invalidate"
            && events[0]["reason"] == "StateApplied"
            && holds(&state.engine, 7),
        "CLAIM ({leg}, setup read): the read-again is sent from empty{}, the receiver applies it, and the store holds 7 \
         then: {:?}",
        if frame { ", ahead of 2" } else { ", alone" },
        id_world_summary(&keeper, at)
    );
    let told = token_the_receiver_holds(&keeper, leg);
    assert!(
        told.hlc >= seven.hlc,
        "CLAIM ({leg}, setup read): the read-again's token is stamped at or above 7: {told:?}"
    );
    // The windows between hold filler alone, and send no event.
    for _ in 0..8 {
        if keeper.applied_ids().contains(&"3".to_string()) {
            break;
        }
        fresh_pass(&state, node(0xAA)).await;
    }
    let (applied, token) = (keeper.applied_ids(), token_the_receiver_holds(&keeper, leg));
    assert!(
        applied.last() == Some(&"3".to_string()) && !applied.contains(&"7".to_string()),
        "CLAIM ({leg}, setup read): 3 is the last event applied, and 7 is not sent: {applied:?}"
    );
    assert!(
        token.hlc < until && h_of(Some(&token)).get(seven.origin()) < seven.hlc,
        "CLAIM ({leg}, setup read): the token of 3 is stamped below the target, and does not record 7 as shown: {token:?}"
    );

    let state = rewound_in_place(state, &dir, until, leg);
    assert!(
        !holds(&state.engine, 7) && holds(&state.engine, 3),
        "CLAIM ({leg}, setup read): the rewound store no longer holds 7, and holds 3"
    );
    is_told_and_delivery_goes_on(&state, &keeper, leg, "document 7", &nodes).await;
}

/// The read-again sent ALONE: [`a_lost_read_again_the_next_delivery_then_a_rewind`].
#[tokio::test]
async fn a_rewind_after_the_delivery_that_followed_a_lost_read_again_tells_the_receiver_to_read_again()
 {
    let leg = "after a read-again alone";
    a_lost_read_again_the_next_delivery_then_a_rewind("rewind_lost", leg, false).await;
}

/// The read-again AHEAD OF CHANGES: [`a_lost_read_again_the_next_delivery_then_a_rewind`].
#[tokio::test]
async fn a_rewind_after_the_delivery_that_followed_a_frames_lost_read_again_tells_the_receiver_to_read_again()
 {
    let leg = "after a read-again ahead of changes";
    a_lost_read_again_the_next_delivery_then_a_rewind("rewind_frame", leg, true).await;
}

/// **A read-again while the member holds a change above its cap.** `shop.orders` is a `document` collection. A delivers 1
/// and 7; the receiver forgets its token, and the send of 2 is refused `412` naming `none`. W takes everything A has. The
/// rewind's target is taken. Then document 7 is replaced as g (`v: "g"`): with `held`, by W, and A takes it by a
/// one-collection PAGE, so A stores g, has its entry in the log, and cannot send it yet; without, by A itself. A's pass
/// sends the read-again ahead of what it can send. A is rewound to the target, which puts 7 back to its first version.
/// (7 has an entry below the target because a page logs a document as a `replace`: for a document with no earlier entry
/// the rewind refuses to run.)
///
/// CLAIMS (setup read): the read-again is sent from empty and applied, and A stored g then; with `held`, g is not an
/// event, the token is stamped at or below the target, and does not record g as shown; the rewound store has the first
/// version. CLAIMS: [`is_told_and_delivery_goes_on`].
async fn a_read_again_over_a_change_above_the_cap_then_a_rewind(id: &str, leg: &str, held: bool) {
    let dirs: Vec<_> = (0..2).map(|_| tempfile::tempdir().unwrap()).collect();
    let (a, w) = (state_for(&dirs[0]), state_for(&dirs[1]));
    let nodes = [("this member", a.engine.node_id()), ("the peer", w.engine.node_id())];
    let seven = kimmy_core::DocId::Int64(7);
    document_orders(&a);
    a.engine.create_system_collection("__kimmy", "__webhook_progress").unwrap();
    let keeper = keeping_receiver(&a, id, &[]).await;
    later();
    drop_world_insert(&a, 1);
    drop_world_insert(&a, 7);
    fresh_pass(&a, node(0xAA)).await;
    assert_eq!(
        keeper.applied_ids(),
        vec!["1".to_string(), "7".to_string()],
        "CLAIM ({leg}, setup read): 1 and 7 are delivered"
    );
    keeper.forget();
    later();
    drop_world_insert(&a, 2);
    let at = keeper.seen().len();
    fresh_pass(&a, node(0xAA)).await;
    assert!(
        keeper
            .seen()
            .get(at)
            .is_some_and(|s| s.status == 412 && s.token.as_deref() == Some("none")),
        "CLAIM ({leg}, setup read): the send of 2 is refused `412` naming `none`: {:?}",
        id_world_summary(&keeper, at)
    );
    replicate(&w, &a);
    let until = a_target_now();
    let writer = if held { &w } else { &a };
    let on_writer = writer.engine.get_collection("shop", "orders").unwrap();
    writer.engine.replace(&on_writer, &seven, doc! { "_id": 7_i64, "v": "g" }, false).unwrap();
    let g = stamp_of(&writer.engine, kimmy_core::OpKind::Replace, 7);
    if held {
        by_pages(&a.engine, &w.engine, orders_id());
    }
    let witnessed = a.engine.witnessed_vector().unwrap();
    assert!(
        until < g.hlc
            && a.engine.has_oplog_entry(&g).unwrap()
            && stored_of(&a, 7).is_some_and(|d| d["v"] == "g")
            && (witnessed.get(g.origin()) < g.hlc) == held,
        "premise ({leg}): g is above the target, in A's log and stored by A, and above A's cap only where a page brought \
         it: witnessed {witnessed:?}, g {g:?}, target {until:?}"
    );
    let at = keeper.seen().len();
    fresh_pass(&a, node(0xAA)).await;
    let sent = keeper.seen().get(at).cloned().unwrap_or_else(|| {
        panic!("CLAIM ({leg}, setup read): the pass sends: {:?}", id_world_summary(&keeper, at))
    });
    let events = events_of(&sent);
    assert!(
        sent.status == 200
            && from_of(&sent) == Some("")
            && events.first().is_some_and(|e| {
                e["operationType"] == "invalidate" && e["reason"] == "StateApplied"
            })
            && ids_in(&sent).contains(&"7".to_string()) != held
            && stored_of(&a, 7).is_some_and(|d| d["v"] == "g"),
        "CLAIM ({leg}, setup read): the read-again goes first, from empty, and is applied; g is an event of it only where A \
         can send it; A still stores g: {:?}",
        id_world_summary(&keeper, at)
    );
    let token = token_the_receiver_holds(&keeper, leg);
    if held {
        assert!(
            token.hlc <= until && h_of(Some(&token)).get(g.origin()) < g.hlc,
            "CLAIM ({leg}, setup read): the token is stamped at or below the target, and does not record g as shown: {token:?}"
        );
    }

    let a = rewound_in_place(a, &dirs[0], until, leg);
    assert!(
        !a.engine.has_oplog_entry(&g).unwrap() && stored_of(&a, 7).is_some_and(|d| d["v"] == 7),
        "CLAIM ({leg}, setup read): the rewound store has no g, and has 7's first version: {:?}",
        stored_of(&a, 7)
    );
    is_told_and_delivery_goes_on(&a, &keeper, leg, "document 7 as g", &nodes).await;
}

/// g came by a page, above the cap: [`a_read_again_over_a_change_above_the_cap_then_a_rewind`].
#[tokio::test]
async fn a_rewind_of_a_change_held_above_the_cap_of_a_read_again_tells_the_receiver_to_read_again()
{
    let leg = "a change above the cap";
    a_read_again_over_a_change_above_the_cap_then_a_rewind("rewind_held", leg, true).await;
}

/// Its control: g is A's own write, under its cap.
#[tokio::test]
async fn a_rewind_of_a_change_under_the_cap_of_a_read_again_tells_the_receiver_to_read_again() {
    let leg = "a change under the cap";
    a_read_again_over_a_change_above_the_cap_then_a_rewind("rewind_held0", leg, false).await;
}

/// **A read-again stamped at a write that the member has no entry of.** `shop.orders` is a `document` collection; W has
/// its creation. A delivers 1, then writes 600 entries of `shop.filler`. The rewind's target is taken. W writes 7, which A
/// takes by a batch, then writes 9 and deletes it; A takes W's whole database by pages, so its cap is at W's delete, which
/// it holds as a tombstone with no entry. A's pass owes the receiver the notice of that state, alone: its window is cut in
/// the filler, and 7 is beyond it. The token is stamped at W's delete. A is rewound to the target. What a rewind records
/// for an origin is the newest ENTRY it removed, which is 7 for W: the stamp is above it.
///
/// PREMISES: 7 and the delete are above the target, in that order; A's cap is at the delete, A holds it as state, and has
/// no entry of it. CLAIMS (setup read): the notice is sent alone and applied, A held 7 then, and its token is stamped at
/// the delete and does not record 7 as shown; the rewound store has no 7. CLAIMS: [`is_told_and_delivery_goes_on`].
#[tokio::test]
async fn a_rewind_below_a_read_again_stamped_at_a_write_held_only_as_state_tells_the_receiver_to_read_again()
 {
    let (leg, id) = ("a stamp with no entry", "rewind_state");
    let dirs: Vec<_> = (0..2).map(|_| tempfile::tempdir().unwrap()).collect();
    let (a, w) = (state_for(&dirs[0]), state_for(&dirs[1]));
    let nodes = [("this member", a.engine.node_id()), ("the peer", w.engine.node_id())];
    document_orders(&a);
    w.engine.apply_batch(&creation(&a.engine)).unwrap();
    a.engine.create_system_collection("__kimmy", "__webhook_progress").unwrap();
    let keeper = keeping_receiver(&a, id, &[]).await;
    later();
    drop_world_insert(&a, 1);
    fresh_pass(&a, node(0xAA)).await;
    assert_eq!(
        keeper.applied_ids(),
        vec!["1".to_string()],
        "CLAIM ({leg}, setup read): 1 is delivered"
    );
    order_world_filler(&a, CUT_WINDOW_FILLER);
    let until = a_target_now();
    let seven = drop_world_insert(&w, 7);
    a.engine.apply_batch(&the_insert(&w.engine, 7)).unwrap();
    later();
    drop_world_insert(&w, 9);
    let on_w = w.engine.get_collection("shop", "orders").unwrap();
    w.engine.delete(&on_w, &kimmy_core::DocId::Int64(9)).unwrap();
    let deleted = stamp_of(&w.engine, kimmy_core::OpKind::Delete, 9);
    by_whole_pages(&a.engine, &w.engine);
    let witnessed = a.engine.witnessed_vector().unwrap();
    assert!(
        until < seven.hlc
            && seven < deleted
            && a.engine.has_oplog_entry(&seven).unwrap()
            && !a.engine.has_oplog_entry(&deleted).unwrap()
            && witnessed.get(deleted.origin()) >= deleted.hlc
            && a.engine.state_held().unwrap().get(deleted.origin()) >= deleted.hlc,
        "premise ({leg}): 7 and the delete are above the target; A has 7's entry and none of the delete, which is under its \
         cap and held as state: witnessed {witnessed:?}, 7 {seven:?}, the delete {deleted:?}, target {until:?}"
    );
    let at = keeper.seen().len();
    fresh_pass(&a, node(0xAA)).await;
    let sent: Vec<Seen> = keeper.seen().into_iter().skip(at).collect();
    assert!(
        sent.len() == 1
            && sent[0].status == 200
            && events_of(&sent[0]).len() == 1
            && state_applied_applied(&keeper) == 1
            && holds(&a.engine, 7),
        "CLAIM ({leg}, setup read): the notice, `StateApplied`, is sent alone and applied, and A holds 7 then: {:?}",
        id_world_summary(&keeper, at)
    );
    let token = token_the_receiver_holds(&keeper, leg);
    assert!(
        token.hlc == deleted.hlc && h_of(Some(&token)).get(seven.origin()) < seven.hlc,
        "CLAIM ({leg}, setup read): the token is stamped at the delete, and does not record 7 as shown: {token:?}"
    );

    let a = rewound_in_place(a, &dirs[0], until, leg);
    assert!(
        !holds(&a.engine, 7) && holds(&a.engine, 1),
        "CLAIM ({leg}, setup read): the rewound store no longer holds 7, and holds 1"
    );
    is_told_and_delivery_goes_on(&a, &keeper, leg, "document 7", &nodes).await;
}

/// **The receiver READ document 7 and was never shown it.** M delivers 1; the receiver forgets its token, and the send of 2
/// is refused `412` naming `none`; the next pass sends the read-again ahead of 2, from empty, and it is applied. With
/// `after_the_cap` the rewind's target and then document 7 come AFTER that pass took its cap, and the receiver reads the
/// collection after them: 7 is in what it read, above everything its token names. (No pass runs between: the receiver
/// reads while the member is between two passes.) Without, the target and 7 come before that pass, so 7 is an event of it.
///
/// CLAIMS (setup read): the read-again is sent first, from empty, with 2 behind it, and applied; 7 is an event of it only
/// without `after_the_cap`. PREMISE: M holds 7 when the receiver reads, above the target. With `after_the_cap`, CLAIM
/// (setup read): the token is stamped at or below the target and does not record 7 as shown.
async fn a_receiver_that_read_document_seven(
    id: &str,
    leg: &str,
    after_the_cap: bool,
) -> BeforeARewind {
    let dir = tempfile::tempdir().unwrap();
    let m = state_for(&dir);
    document_orders(&m);
    m.engine.create_system_collection("__kimmy", "__webhook_progress").unwrap();
    let keeper = keeping_receiver(&m, id, &[]).await;
    later();
    drop_world_insert(&m, 1);
    fresh_pass(&m, node(0xAA)).await;
    assert_eq!(
        keeper.applied_ids(),
        vec!["1".to_string()],
        "CLAIM ({leg}, setup read): 1 is delivered"
    );
    keeper.forget();
    later();
    drop_world_insert(&m, 2);
    let at = keeper.seen().len();
    fresh_pass(&m, node(0xAA)).await;
    assert!(
        keeper
            .seen()
            .get(at)
            .is_some_and(|s| s.status == 412 && s.token.as_deref() == Some("none")),
        "CLAIM ({leg}, setup read): the send of 2 is refused `412` naming `none`: {:?}",
        id_world_summary(&keeper, at)
    );
    let before = (!after_the_cap).then(|| (a_target_now(), drop_world_insert(&m, 7)));
    let at = keeper.seen().len();
    fresh_pass(&m, node(0xAA)).await;
    let (until, seven) = before.unwrap_or_else(|| (a_target_now(), drop_world_insert(&m, 7)));
    let sent: Vec<Seen> = keeper.seen().into_iter().skip(at).collect();
    assert!(
        sent.len() == 1
            && sent[0].status == 200
            && from_of(&sent[0]) == Some("")
            && events_of(&sent[0]).first().is_some_and(|e| e["operationType"] == "invalidate")
            && ids_in(&sent[0]).contains(&"2".to_string())
            && ids_in(&sent[0]).contains(&"7".to_string()) != after_the_cap,
        "CLAIM ({leg}, setup read): the read-again goes first, from empty, with 2 behind it, and is applied; 7 is an event of \
         it only where it was written before: {:?}",
        id_world_summary(&keeper, at)
    );
    let token = token_the_receiver_holds(&keeper, leg);
    assert!(
        until < seven.hlc && holds(&m.engine, 7),
        "premise ({leg}): 7 is above the rewind's target, and M holds it when the receiver reads: {until:?}, {seven:?}"
    );
    if after_the_cap {
        assert!(
            token.hlc <= until && h_of(Some(&token)).get(seven.origin()) < seven.hlc,
            "CLAIM ({leg}, setup read): the token is stamped at or below the target, and does not record 7 as shown: \
             {token:?}, target {until:?}, 7 {seven:?}"
        );
    }
    BeforeARewind { dir, m, keeper, until }
}

/// The receiver reads after the read-again's cap was taken, and the rewind's target lies between the two:
/// [`a_receiver_that_read_document_seven`].
#[tokio::test]
async fn a_rewound_store_tells_a_receiver_that_read_after_the_cap_of_its_read_again_to_read_again()
{
    let leg = "read after the cap";
    let world = a_receiver_that_read_document_seven("read_late", leg, true).await;
    let (_dir, m, keeper) = rewound_without_seven(world, leg);
    let nodes = [("this member", m.engine.node_id())];
    is_told_and_delivery_goes_on(&m, &keeper, leg, "document 7", &nodes).await;
}

/// Its control: 7 is under the read-again's cap.
#[tokio::test]
async fn a_rewound_store_tells_a_receiver_that_read_under_the_cap_of_its_read_again_to_read_again()
{
    let leg = "read under the cap";
    let world = a_receiver_that_read_document_seven("read_late0", leg, false).await;
    let (_dir, m, keeper) = rewound_without_seven(world, leg);
    let nodes = [("this member", m.engine.node_id())];
    is_told_and_delivery_goes_on(&m, &keeper, leg, "document 7", &nodes).await;
}

// -- The notice is owed by the rewind itself ----------------------------------------------------------------------------

/// **The way back from a dropped collection.** M delivers 1. Without `discards` the BACKUP is taken, then the rewind's
/// target. With `discards` the target is taken, M writes and delivers 2, and then the backup is taken. Then
/// `shop.orders` is dropped, and the receiver is told `CollectionDropped`: its copy is empty. The backup is restored and
/// rewound to the target, which is below the drop (a rewind refuses to go back over a drop the store holds). The store has
/// `shop.orders` again, with document 1. Without `discards`, the backup holds nothing above the target, so the rewind
/// discards nothing.
///
/// CLAIMS (setup read): what was written is applied, then the drop is told once; the rewind discards entries only with
/// `discards`; the rewound store holds 1 and not 2, and reaches everything that the receiver was shown without `discards`.
/// PREMISE: the target is below the drop. CLAIMS: [`is_told_and_delivery_goes_on`].
async fn a_dropped_collection_comes_back(id: &str, leg: &str, discards: bool) {
    let dirs: Vec<_> = (0..2).map(|_| tempfile::tempdir().unwrap()).collect();
    let m = state_for(&dirs[0]);
    let nodes = [("this member", m.engine.node_id())];
    document_orders(&m);
    m.engine.create_system_collection("__kimmy", "__webhook_progress").unwrap();
    let keeper = keeping_receiver(&m, id, &[]).await;
    later();
    drop_world_insert(&m, 1);
    fresh_pass(&m, node(0xAA)).await;
    let (backup, until) = a_backup_and_a_target(&m, discards).await;
    assert_eq!(
        keeper.applied_ids(),
        order_world_order(if discards { &["1", "2"] } else { &["1"] }),
        "CLAIM ({leg}, setup read): what was written is delivered"
    );
    let dropped = drop_orders(&m);
    assert!(until < dropped.hlc, "premise ({leg}): the rewind's target is below the drop");
    fresh_pass(&m, node(0xAA)).await;
    assert!(
        collection_dropped_applied(&keeper) == 1 && invalidates_applied(&keeper) == 1,
        "CLAIM ({leg}, setup read): the receiver is told the drop, once, and nothing else: {:?}",
        id_world_summary(&keeper, 0)
    );
    drop(m);

    let (m, discarded) = rewind_and_open(restored_engine(&backup, &dirs[1]), &dirs[1], until, leg);
    let (shown, witnessed) =
        (h_of(Some(&token_the_receiver_holds(&keeper, leg))), m.engine.witnessed_vector().unwrap());
    assert!(
        (discarded > 0) == discards
            && holds(&m.engine, 1)
            && !holds(&m.engine, 2)
            && witnessed.covers(&shown) != discards,
        "CLAIM ({leg}, setup read): the rewind discards entries only where the target is below 2 ({discarded}); the store \
         holds 1 and not 2, and reaches everything that was shown only where nothing was discarded: shown {shown:?}, held \
         {witnessed:?}"
    );
    let what = "the empty copy that the drop left it";
    is_told_and_delivery_goes_on(&m, &keeper, leg, what, &nodes).await;
}

/// A backup of `m` and a target for the rewind of it. Without `discards` the target is above all that the backup holds.
/// With it the target is taken first, and `m` writes and delivers document 2 before the backup, so the rewind discards 2.
async fn a_backup_and_a_target(m: &kimmy_api::SharedState, discards: bool) -> (Vec<u8>, Hlc) {
    let mut backup = Vec::new();
    if discards {
        let until = a_target_now();
        drop_world_insert(m, 2);
        fresh_pass(m, node(0xAA)).await;
        later();
        m.engine.backup_to(&mut backup, WalkScope::Request).unwrap();
        later();
        return (backup, until);
    }
    later();
    m.engine.backup_to(&mut backup, WalkScope::Request).unwrap();
    let until = a_target_now();
    (backup, until)
}

/// Nothing was discarded: [`a_dropped_collection_comes_back`].
#[tokio::test]
async fn told_of_the_rewind_where_the_collection_was_dropped_after_the_backup_and_nothing_was_discarded()
 {
    a_dropped_collection_comes_back("drop_back", "nothing discarded", false).await;
}

/// Its control: the rewind discards a write that was shown.
#[tokio::test]
async fn told_of_the_rewind_where_the_collection_was_dropped_after_the_backup_and_a_shown_write_was_discarded()
 {
    a_dropped_collection_comes_back("drop_back0", "a shown write discarded", true).await;
}

/// **A receiver with no token is told once of a rewind, and then no more:** not by a heartbeat's record, and not after a
/// restart. The world is [`a_receiver_before_a_rewind`]'s, with document 7 shown.
#[tokio::test]
async fn a_receiver_with_no_token_is_told_once_of_a_rewind_and_then_no_more() {
    let leg = "no token";
    let world = a_receiver_before_a_rewind("rewind_none", leg, false, true).await;
    let (dir, m, keeper) = rewound_without_seven(world, leg);
    let nodes = [("this member", m.engine.node_id())];
    is_told_once(&m, &keeper, leg, 4, &nodes).await;
    nothing_more_is_told(&m, &keeper, leg, "with the heartbeat due").await;
    let m = order_world_restart(m, &dir);
    nothing_more_is_told(&m, &keeper, leg, "after a restart").await;
}

/// **Two rewinds of one store, with a restart after each:** the receiver is told of each, once. Neither rewind discards
/// anything that the receiver was sent ([`a_receiver_before_a_rewind`] without `shown`; document 8 for the second), so only
/// the rewinds themselves say that it has to read again.
async fn two_rewinds_of_one_store(id: &str, leg: &str, keeping: bool) {
    let world = a_receiver_before_a_rewind(id, leg, keeping, false).await;
    let (dir, m, keeper) = rewound_without_seven(world, leg);
    let nodes = [("this member", m.engine.node_id())];
    is_told_once(&m, &keeper, &format!("{leg}, the first rewind"), 4, &nodes).await;
    let m = order_world_restart(m, &dir);
    nothing_more_is_told(&m, &keeper, leg, "after the first rewind and a restart").await;

    let until = a_target_now();
    drop_world_insert(&m, 8);
    let m = rewound_in_place(m, &dir, until, leg);
    assert!(
        holds(&m.engine, 4) && !holds(&m.engine, 8),
        "CLAIM ({leg}, setup read): the store rewound a second time holds 4 and no longer 8"
    );
    is_told_once(&m, &keeper, &format!("{leg}, the second rewind"), 5, &nodes).await;
    let m = order_world_restart(m, &dir);
    nothing_more_is_told(&m, &keeper, leg, "after the second rewind and a restart").await;
}

/// A receiver that keeps a token: [`two_rewinds_of_one_store`].
#[tokio::test]
async fn a_keeping_receiver_is_told_once_of_each_of_two_rewinds() {
    two_rewinds_of_one_store("rewind_two", "two rewinds", true).await;
}

/// A receiver with no token: [`two_rewinds_of_one_store`].
#[tokio::test]
async fn a_receiver_with_no_token_is_told_once_of_each_of_two_rewinds() {
    two_rewinds_of_one_store("rewind_two_none", "two rewinds, no token", false).await;
}

/// **The webhook is gone after the rewind, and its receiver registers again.** M has document 1 and both webhook
/// collections. The rewind's target is taken. The receiver registers, and M writes and delivers 7. M is rewound to the
/// target, which takes 7 and the registration away. The receiver, which still has 7, registers again: one that keeps a
/// token starts with none, because its token was another subscription's.
///
/// CLAIMS (setup read): 7 is delivered; the rewound store holds 1 and not 7, and lists no webhook. CLAIMS:
/// [`is_told_once`] of the new subscription, at its first passes and with no change to send.
async fn the_receiver_registers_again_after_the_rewind(leg: &str, keeping: bool) {
    let dir = tempfile::tempdir().unwrap();
    let m = state_for(&dir);
    let nodes = [("this member", m.engine.node_id())];
    document_orders(&m);
    m.engine.create_system_collection("__kimmy", "__webhooks").unwrap();
    m.engine.create_system_collection("__kimmy", "__webhook_progress").unwrap();
    later();
    drop_world_insert(&m, 1);
    let until = a_target_now();
    let keeper = Arc::new(Keeper::default());
    *keeper.accepts_all.lock() = !keeping;
    let addr = serve(Arc::clone(&keeper)).await;
    order_world_registered_at(&m, addr, keeping).await;
    later();
    drop_world_insert(&m, 7);
    for _ in 0..2 {
        fresh_pass(&m, node(0xAA)).await;
    }
    assert_eq!(
        keeper.applied_ids(),
        vec!["7".to_string()],
        "CLAIM ({leg}, setup read): 7 is delivered, and nothing from before the registration"
    );
    let m = rewound_in_place(m, &dir, until, leg);
    let left = list(&m, &root(), "shop", "orders")
        .map(|all| all["webhooks"].as_array().map_or(0, Vec::len))
        .expect("CLAIM (setup read): the API lists");
    assert!(
        holds(&m.engine, 1) && !holds(&m.engine, 7) && left == 0,
        "CLAIM ({leg}, setup read): the rewound store holds 1 and not 7, and lists no webhook ({left})"
    );
    keeper.forget();
    order_world_registered_at(&m, addr, keeping).await;
    later();
    is_told_once(&m, &keeper, leg, 4, &nodes).await;
}

/// A receiver that keeps a token: [`the_receiver_registers_again_after_the_rewind`].
#[tokio::test]
async fn a_keeping_receiver_registered_again_after_a_rewind_is_told_once() {
    the_receiver_registers_again_after_the_rewind("registered again", true).await;
}

/// A receiver with no token: [`the_receiver_registers_again_after_the_rewind`].
#[tokio::test]
async fn a_receiver_with_no_token_registered_again_after_a_rewind_is_told_once() {
    the_receiver_registers_again_after_the_rewind("registered again, no token", false).await;
}

// -- What the receiver was told of a drop that the restored store never had ---------------------------------------------

/// Where the first pass after the restore finds the removal time that the receiver was told of.
#[derive(Clone, Copy, PartialEq)]
enum ToldOfTheDrop {
    /// In the receiver's token, which the store accepts: the rewind discards nothing.
    Token,
    /// In a token that the store refuses, because it also records a write that the rewind discards.
    RefusedToken,
    /// In the progress record of a receiver with no token. A peer has the record by a page, and not the drop, and gives it
    /// back to the restored store.
    Record,
    /// As [`Self::Record`], and it is the record of another member, which told the drop: the restored store's own record
    /// does not replace it, however often that store writes its own.
    OthersRecord,
}

/// The whole of the system collection `name` of `from`, taken by `to` by a page: the collection, and nothing else.
fn a_page_of_the_system_collection(
    to: &kimmy_api::SharedState,
    from: &kimmy_api::SharedState,
    name: &str,
) {
    let id = from.engine.get_collection("__kimmy", name).expect("premise: it stands").id;
    by_pages(&to.engine, &from.engine, id);
}

/// `m`, restored and rewound, writes document 4 and passes four times; then P's write of document 9, w, reaches it by a
/// batch, and it passes four times more. w is stamped below the drop that the receiver was told of, and the store never
/// had that drop. (Document 4 has the store speak to the receiver, whatever it owes it: after a rewind its own record can
/// name an older token than the receiver holds.)
///
/// PREMISES: w is below what the receiver was told of; the store holds no removal of the collection; w is taken. CLAIMS:
/// (`leg`, the write below the drop) the receiver applies w; (`leg`, told once) it applies ONE `invalidate` since `before`.
async fn a_write_below_the_drop_is_sent(
    m: &kimmy_api::SharedState,
    p: &kimmy_api::SharedState,
    keeper: &Keeper,
    told: Option<Hlc>,
    before: usize,
    leg: &str,
) {
    let w = stamp_of(&p.engine, kimmy_core::OpKind::Insert, 9);
    assert!(
        told.is_some_and(|told| told > w.hlc)
            && matches!(
                m.engine.removal_time("shop", "orders"),
                Ok(kimmy_storage::RemovalTime::Nothing)
            ),
        "premise ({leg}): the receiver was told of a drop above w, and the store holds no removal: {told:?}, w {w:?}"
    );
    let nodes = [("this member", m.engine.node_id()), ("the peer", p.engine.node_id())];
    let at = keeper.seen().len();
    insert(m, 4);
    for _ in 0..4 {
        fresh_pass(m, node(0xAA)).await;
    }
    m.engine.apply_batch(&the_insert(&p.engine, 9)).unwrap();
    assert!(
        holds(&m.engine, 9) && m.engine.witnessed_vector().unwrap().get(w.origin()) >= w.hlc,
        "premise ({leg}): the store has taken w"
    );
    for _ in 0..4 {
        fresh_pass(m, node(0xAA)).await;
    }
    assert!(
        keeper.applied_ids().contains(&"9".to_string()),
        "CLAIM ({leg}, the write below the drop): the receiver is sent w, which is not in what it read: {}",
        what_was_sent(m, keeper, at, &nodes)
    );
    assert_eq!(
        invalidates_applied(keeper),
        before + 1,
        "CLAIM ({leg}, told once): the receiver is told ONE `invalidate` after the rewind: {}",
        what_was_sent(m, keeper, at, &nodes)
    );
    goes_on(m, keeper, leg, &nodes).await;
}

/// **A drop that the restored store never had, and a peer's write below it.** M delivers 1; the backup and the rewind's
/// target are taken ([`a_backup_and_a_target`]). P, which has the collection's creation, writes w (document 9), and M does
/// not take it. M drops `shop.orders`, and the receiver is told `CollectionDropped`, by M or by N, which took the drop from M:
/// nothing at or below that drop is sent to it from then on. The backup is restored and rewound. `told` says where the first
/// pass finds the time of that drop.
///
/// CLAIM (setup read): the drop is told once. Then [`a_write_below_the_drop_is_sent`].
async fn a_peers_write_below_a_drop_the_store_never_had(id: &str, leg: &str, told: ToldOfTheDrop) {
    let by_page = matches!(told, ToldOfTheDrop::Record | ToldOfTheDrop::OthersRecord);
    let keeping = !by_page;
    let dirs: Vec<_> = (0..4).map(|_| tempfile::tempdir().unwrap()).collect();
    let (m, p, n) = (state_for(&dirs[0]), state_for(&dirs[1]), state_for(&dirs[3]));
    document_orders(&m);
    m.engine.create_system_collection("__kimmy", "__webhook_progress").unwrap();
    p.engine.apply_batch(&creation(&m.engine)).unwrap();
    let keeper = if keeping {
        keeping_receiver(&m, id, &[]).await
    } else {
        tokenless_receiver(&m, id, &[]).await
    };
    later();
    drop_world_insert(&m, 1);
    fresh_pass(&m, node(0xAA)).await;
    let (backup, until) = a_backup_and_a_target(&m, told == ToldOfTheDrop::RefusedToken).await;
    drop_world_insert(&p, 9);
    later();
    let teller = if told == ToldOfTheDrop::OthersRecord { &n } else { &m };
    if told == ToldOfTheDrop::OthersRecord {
        replicate(&n, &m);
    }
    drop_orders(&m);
    if told == ToldOfTheDrop::OthersRecord {
        replicate(&n, &m);
        n.engine.finish_purges_now().unwrap();
    }
    for _ in 0..2 {
        fresh_pass(teller, node(0xAA)).await;
    }
    assert!(
        collection_dropped_applied(&keeper) == 1 && invalidates_applied(&keeper) == 1,
        "CLAIM ({leg}, setup read): the receiver is told the drop, once, and nothing else: {:?}",
        id_world_summary(&keeper, 0)
    );
    if by_page {
        a_page_of_the_system_collection(&p, teller, "__webhook_progress");
    }
    drop(m);

    let (m, discarded) = rewind_and_open(restored_engine(&backup, &dirs[2]), &dirs[2], until, leg);
    if by_page {
        a_page_of_the_system_collection(&m, &p, "__webhook_progress");
    }
    assert!(
        holds(&m.engine, 1) && (discarded > 0) == (told == ToldOfTheDrop::RefusedToken),
        "CLAIM ({leg}, setup read): the store has the collection again with 1, and the rewind discarded entries only where \
         the token is to be refused ({discarded})"
    );
    if told == ToldOfTheDrop::OthersRecord {
        let progress = m.engine.get_collection("__kimmy", "__webhook_progress").unwrap();
        let own = kimmy_core::DocId::String(format!("{id}:{}", m.engine.node_id()));
        let own = m.engine.get(&progress, &own).unwrap();
        assert!(
            own.as_ref().is_some_and(|record| !record.contains_key("endedThrough")),
            "CLAIM ({leg}, setup read): the store's own record names no drop, so another member's does: {own:?}"
        );
    }
    let time = ended_through_of_the_receiver(&m, id, &keeper, keeping);
    a_write_below_the_drop_is_sent(&m, &p, &keeper, time, 1, leg).await;
}

/// The token is accepted: [`a_peers_write_below_a_drop_the_store_never_had`].
#[tokio::test]
async fn a_peers_write_below_a_drop_the_restored_store_never_had_is_sent() {
    let leg = "a drop in the token";
    a_peers_write_below_a_drop_the_store_never_had("below_drop", leg, ToldOfTheDrop::Token).await;
}

/// The token is refused: [`a_peers_write_below_a_drop_the_store_never_had`].
#[tokio::test]
async fn a_peers_write_below_a_drop_the_restored_store_never_had_is_sent_where_the_token_is_refused()
 {
    let (leg, told) = ("a drop in a refused token", ToldOfTheDrop::RefusedToken);
    a_peers_write_below_a_drop_the_store_never_had("below_drop_refused", leg, told).await;
}

/// The receiver has no token: [`a_peers_write_below_a_drop_the_store_never_had`].
#[tokio::test]
async fn a_peers_write_below_a_drop_the_restored_store_never_had_is_sent_to_a_receiver_with_no_token()
 {
    let (leg, told) = ("a drop in the record", ToldOfTheDrop::Record);
    a_peers_write_below_a_drop_the_store_never_had("below_drop_none", leg, told).await;
}

/// The receiver has no token, and another member told the drop: [`a_peers_write_below_a_drop_the_store_never_had`].
#[tokio::test]
async fn a_peers_write_below_a_drop_the_restored_store_never_had_is_sent_where_another_members_record_names_it()
 {
    let (leg, told) = ("a drop in another member's record", ToldOfTheDrop::OthersRecord);
    a_peers_write_below_a_drop_the_store_never_had("below_drop_other", leg, told).await;
}

/// The same for a receiver that keeps a token and has accepted none yet, so that the registration's record says what it was
/// told of. M has document 1 and both webhook collections, and its backup and the target are taken. P writes w (document
/// 9). M drops `shop.orders` and makes it again, and the receiver registers: its record says that it is told of every drop
/// up to that one. P takes both webhook collections by pages, and not the drop. The backup is restored and rewound, and the
/// store takes both from P. CLAIM (setup read): the store lists the webhook, and nothing was sent. Then
/// [`a_write_below_the_drop_is_sent`].
#[tokio::test]
async fn a_peers_write_below_a_drop_the_restored_store_never_had_is_sent_to_a_receiver_that_has_accepted_nothing()
 {
    let leg = "a drop in the registration's record";
    let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
    let (m, p) = (state_for(&dirs[0]), state_for(&dirs[1]));
    document_orders(&m);
    m.engine.create_system_collection("__kimmy", "__webhooks").unwrap();
    m.engine.create_system_collection("__kimmy", "__webhook_progress").unwrap();
    p.engine.apply_batch(&creation(&m.engine)).unwrap();
    later();
    drop_world_insert(&m, 1);
    let (backup, until) = a_backup_and_a_target(&m, false).await;
    drop_world_insert(&p, 9);
    later();
    drop_orders(&m);
    later();
    document_orders(&m);
    let (keeper, id) = order_world_registered_through_the_api(&m, true).await;
    for name in ["__webhooks", "__webhook_progress"] {
        a_page_of_the_system_collection(&p, &m, name);
    }
    drop(m);

    let (m, _) = rewind_and_open(restored_engine(&backup, &dirs[2]), &dirs[2], until, leg);
    for name in ["__webhooks", "__webhook_progress"] {
        a_page_of_the_system_collection(&m, &p, name);
    }
    listed(&m, &id);
    assert!(
        holds(&m.engine, 1) && keeper.seen().is_empty(),
        "CLAIM ({leg}, setup read): the store has the collection again with 1, and nothing was sent"
    );
    // The receiver holds no token, so what it was told of is read from the records.
    let time = ended_through_of_the_receiver(&m, &id, &keeper, false);
    a_write_below_the_drop_is_sent(&m, &p, &keeper, time, 0, leg).await;
}

/// **A drop that comes back, and whose sweep still runs when the receiver is told of the rewind.** M delivers 1; the backup
/// and the rewind's target are taken. P, which has the collection's creation, drops `shop.orders` (T). M takes the drop, and
/// the receiver is told `CollectionDropped`. The backup is restored and rewound: the store has 1 again and no drop. It writes
/// 4, above T, and P gives it the drop again, whose sweep is stopped before its first chunk. The receiver is told of the
/// rewind now, and reads 1, which is still there. Then the sweep runs to its end.
///
/// PREMISES: the target is below T, and 4 above it; the sweep is stopped, and the removal is still under way at T; at the
/// end it is complete at T. CLAIMS (setup read): the drop is told once before the restore; the rewind discards nothing, and
/// the store holds 1; the receiver was told of T. CLAIMS: (`leg`, told) while the sweep is owed the receiver is told ONE
/// `invalidate`, and it is not the drop's; (`leg`, the drop again) when the sweep is done it is told the drop, once; then
/// [`nothing_more_is_told`] and [`goes_on`].
async fn a_drop_that_comes_back_while_the_receiver_reads(id: &str, leg: &str, keeping: bool) {
    let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
    let (m, p) = (state_for(&dirs[0]), state_for(&dirs[1]));
    document_orders(&m);
    m.engine.create_system_collection("__kimmy", "__webhook_progress").unwrap();
    p.engine.apply_batch(&creation(&m.engine)).unwrap();
    let keeper = if keeping {
        keeping_receiver(&m, id, &[]).await
    } else {
        tokenless_receiver(&m, id, &[]).await
    };
    later();
    drop_world_insert(&m, 1);
    fresh_pass(&m, node(0xAA)).await;
    let (backup, until) = a_backup_and_a_target(&m, false).await;
    let (t, drop_entry) = drop_world_drop_on(&p);
    assert!(until < t.hlc, "premise ({leg}): the rewind's target is below the drop");
    the_drop_is_given_to(&m, &drop_entry, &t, leg, "M");
    for _ in 0..2 {
        fresh_pass(&m, node(0xAA)).await;
    }
    assert!(
        collection_dropped_applied(&keeper) == 1 && invalidates_applied(&keeper) == 1,
        "CLAIM ({leg}, setup read): the receiver is told the drop, once, and nothing else: {:?}",
        id_world_summary(&keeper, 0)
    );
    if !keeping {
        a_page_of_the_system_collection(&p, &m, "__webhook_progress");
    }
    drop(m);

    let (m, discarded) = rewind_and_open(restored_engine(&backup, &dirs[2]), &dirs[2], until, leg);
    if !keeping {
        a_page_of_the_system_collection(&m, &p, "__webhook_progress");
    }
    let nodes = [("this member", m.engine.node_id()), ("the peer", p.engine.node_id())];
    let time = ended_through_of_the_receiver(&m, id, &keeper, keeping);
    assert!(
        holds(&m.engine, 1) && discarded == 0 && time == Some(t.hlc),
        "CLAIM ({leg}, setup read): the store has the collection again with 1, the rewind discarded nothing \
         ({discarded}), and the receiver was told of T ({t:?}): {time:?}"
    );
    let four = drop_world_insert(&m, 4);
    assert!(four.hlc > t.hlc, "premise ({leg}): 4 is written above T: {four:?}, T {t:?}");
    kimmy_storage::drop_seams::stop_the_sweep_after_chunks_for_tests(0);
    let stopped = m.engine.apply_batch(std::slice::from_ref(&drop_entry));
    assert!(
        stopped.is_err() && the_removal_is_under_way_at(&m, t.hlc),
        "premise ({leg}): the sweep is stopped before its first chunk, and the removal is under way at T: {stopped:?}, \
         {:?}",
        m.engine.removal_time("shop", "orders")
    );

    let at = keeper.seen().len();
    for _ in 0..4 {
        fresh_pass(&m, node(0xAA)).await;
    }
    assert!(
        the_removal_is_under_way_at(&m, t.hlc) && holds(&m.engine, 1),
        "premise ({leg}): the removal is still under way, and 1 is still there"
    );
    assert!(
        invalidates_applied(&keeper) == 2 && collection_dropped_applied(&keeper) == 1,
        "CLAIM ({leg}, told): the receiver is told of the rewind while the sweep is owed, once, and not of the drop: {}",
        what_was_sent(&m, &keeper, at, &nodes)
    );

    m.engine.reconcile_late_drops().unwrap();
    assert!(
        matches!(
            m.engine.removal_time("shop", "orders"),
            Ok(kimmy_storage::RemovalTime::Complete(complete)) if complete == t.hlc
        ) && !holds(&m.engine, 1),
        "premise ({leg}): the sweep ran to its end, and 1 is gone: {:?}",
        m.engine.removal_time("shop", "orders")
    );
    let at = keeper.seen().len();
    for _ in 0..3 {
        fresh_pass(&m, node(0xAA)).await;
    }
    let told = collection_dropped_since(&keeper, at);
    assert!(
        one_drop_notice_for_t_and_it_is_the_last(&keeper, &told, t.hlc),
        "CLAIM ({leg}, the drop again): the receiver read 1 while the sweep was owed, so it is told the drop when the sweep \
         is done, once: {}",
        what_was_sent(&m, &keeper, at, &nodes)
    );
    nothing_more_is_told(&m, &keeper, leg, "with the heartbeat due").await;
    goes_on(&m, &keeper, leg, &nodes).await;
}

/// Whether `state`'s removal of `shop.orders` is at `t`, and not complete yet.
fn the_removal_is_under_way_at(state: &kimmy_api::SharedState, t: Hlc) -> bool {
    state.engine.removal_time("shop", "orders").is_ok_and(|removal| {
        matches!(removal, kimmy_storage::RemovalTime::Pending(_)) && removal.at() == Some(t)
    })
}

/// The receiver has no token: [`a_drop_that_comes_back_while_the_receiver_reads`].
#[tokio::test]
async fn a_drop_that_comes_back_and_is_still_swept_is_told_again_to_a_receiver_with_no_token() {
    let leg = "a drop still swept, no token";
    a_drop_that_comes_back_while_the_receiver_reads("swept_none", leg, false).await;
}

/// The receiver keeps a token: [`a_drop_that_comes_back_while_the_receiver_reads`].
#[tokio::test]
async fn a_drop_that_comes_back_and_is_still_swept_is_told_again_to_a_keeping_receiver() {
    let leg = "a drop still swept";
    a_drop_that_comes_back_while_the_receiver_reads("swept", leg, true).await;
}

// -- A write that the peer sends again ----------------------------------------------------------------------------------

/// **The rewind lowers what the member covers of a peer, and the receiver's record does not go down with it.**
/// `shop.orders` is a `document` collection. M writes 1; P, which has the collection's creation, writes 9 and deletes it. M,
/// which never had 9, takes the whole of P by a snapshot's pages: they leave M the deletion and P's coverage, and no entry of
/// either write. The receiver registers: its record says that everything M covers, the deletion too, needs no sending. The
/// rewind's target is taken. M writes a 9 of its own. M is rewound to the target: it removes 9, and lowers its coverage of
/// every origin to what its log holds, so of P to nothing. P then sends its writes again, in two steps. After the first M
/// holds P's 9, and the receiver is told to read again, and reads it. After the second M has deleted 9.
///
/// With `at_once` (a keeping receiver only) the second step comes right after the first pass, before any other delivery
/// the receiver accepts: the place that the read-again carries into the receiver's token is then all that stands between
/// the deletion and the receiver, so it has to be lowered as the record is.
///
/// PREMISES: M covers the deletion, with no entry of it, when the receiver registers; the deletion is below the target; P's
/// insert is taken, and then its deletion. CLAIMS (setup read): the rewound store does not hold 9; when M holds P's 9 again,
/// its coverage of P is below the deletion, and the receiver's record is not. With `at_once`, CLAIMS: (`leg`, told) after
/// ONE pass the receiver has applied ONE `invalidate`, in the only request since the rewind; (`leg`, the place told) the
/// token it holds does not cover the deletion. CLAIMS: (`leg`, the write sent again) the receiver applies the deletion;
/// (`leg`, told once) it applies ONE `invalidate`; [`goes_on`].
async fn a_peers_write_that_the_rewind_makes_the_member_take_again(
    leg: &str,
    keeping: bool,
    at_once: bool,
) {
    let dirs: Vec<_> = (0..2).map(|_| tempfile::tempdir().unwrap()).collect();
    let (m, p) = (state_for(&dirs[0]), state_for(&dirs[1]));
    let nodes = [("this member", m.engine.node_id()), ("the peer", p.engine.node_id())];
    document_orders(&m);
    p.engine.apply_batch(&creation(&m.engine)).unwrap();
    drop_world_insert(&m, 1);
    drop_world_insert(&p, 9);
    let on_p = p.engine.get_collection("shop", "orders").unwrap();
    p.engine.delete(&on_p, &kimmy_core::DocId::Int64(9)).unwrap();
    let deletion = own_entry(&p.engine, kimmy_core::OpKind::Delete, 9);
    let (from_p, at_hlc) = (deletion.stamp.origin(), deletion.stamp.hlc);
    by_whole_pages(&m.engine, &p.engine);
    assert!(
        !holds(&m.engine, 9)
            && !m.engine.has_oplog_entry(&deletion.stamp).unwrap()
            && m.engine.witnessed_vector().unwrap().get(from_p) >= at_hlc,
        "premise ({leg}): M has the deletion from a page, covers it, and has no entry of it"
    );
    let (keeper, id) = order_world_registered_through_the_api(&m, keeping).await;
    let until = a_target_now();
    drop_world_insert(&m, 9);
    assert!(at_hlc < until, "premise ({leg}): the deletion is below the rewind's target");

    let m = rewound_in_place(m, &dirs[0], until, leg);
    assert!(
        holds(&m.engine, 1) && !holds(&m.engine, 9),
        "CLAIM ({leg}, setup read): the rewound store holds 1, and not 9"
    );
    m.engine.apply_batch(&the_insert(&p.engine, 9)).unwrap();
    let (recorded, covered) = (
        stored_union(&m.engine, &id).get(from_p),
        m.engine.witnessed_vector().unwrap().get(from_p),
    );
    assert!(
        holds(&m.engine, 9) && covered < at_hlc && recorded >= at_hlc,
        "CLAIM ({leg}, setup read): M holds P's 9 again, its coverage of P is below the deletion, and the receiver's record \
         is not: covered {covered:?}, recorded {recorded:?}, the deletion {at_hlc:?}"
    );
    let at = keeper.seen().len();
    if at_once {
        fresh_pass(&m, node(0xAA)).await;
        assert!(
            keeper.seen().len() == at + 1 && invalidates_applied(&keeper) == 1,
            "CLAIM ({leg}, told): after one pass the receiver has applied ONE `invalidate`, in the only request since the \
             rewind: {}",
            what_was_sent(&m, &keeper, at, &nodes)
        );
        let told = keeper.held().map(|token| delivered_of(&token).get(from_p));
        assert!(
            told.is_some_and(|told| told < at_hlc),
            "CLAIM ({leg}, the place told): the token the receiver holds does not cover the deletion at P: it is delivered \
             through {told:?} there, the deletion {at_hlc:?}"
        );
    } else {
        for _ in 0..4 {
            fresh_pass(&m, node(0xAA)).await;
        }
    }
    takes_what_it_lacks_of(&m, &p, &deletion.stamp, leg);
    assert!(!holds(&m.engine, 9), "premise ({leg}): M has deleted 9 again");
    for _ in 0..4 {
        fresh_pass(&m, node(0xAA)).await;
    }
    assert!(
        carries(&applied_events(&keeper), &deletion),
        "CLAIM ({leg}, the write sent again): the receiver, which read 9 after the rewind, is sent its deletion: {}",
        what_was_sent(&m, &keeper, at, &nodes)
    );
    assert_eq!(
        invalidates_applied(&keeper),
        1,
        "CLAIM ({leg}, told once): the receiver is told ONE `invalidate` after the rewind: {}",
        what_was_sent(&m, &keeper, at, &nodes)
    );
    goes_on(&m, &keeper, leg, &nodes).await;
}

/// A receiver with no token: [`a_peers_write_that_the_rewind_makes_the_member_take_again`].
#[tokio::test]
async fn a_peers_write_taken_again_after_a_rewind_is_sent_to_a_receiver_with_no_token() {
    let leg = "taken again, no token";
    a_peers_write_that_the_rewind_makes_the_member_take_again(leg, false, false).await;
}

/// A receiver that keeps a token and has accepted none yet: [`a_peers_write_that_the_rewind_makes_the_member_take_again`].
#[tokio::test]
async fn a_peers_write_taken_again_after_a_rewind_is_sent_to_a_keeping_receiver_that_has_accepted_nothing()
 {
    let leg = "taken again, nothing accepted yet";
    a_peers_write_that_the_rewind_makes_the_member_take_again(leg, true, false).await;
}

/// A receiver that keeps a token and has accepted none yet, and the deletion comes right after the first pass:
/// [`a_peers_write_that_the_rewind_makes_the_member_take_again`] with `at_once`.
#[tokio::test]
async fn a_peers_write_taken_again_after_a_rewind_is_sent_to_a_keeping_receiver_when_it_comes_at_once()
 {
    let leg = "the write comes at once";
    a_peers_write_that_the_rewind_makes_the_member_take_again(leg, true, true).await;
}

// -- One `invalidate` pays for the rewind, whatever its reason ----------------------------------------------------------

/// **A lag behind a live peer, once the receiver was told of the rewind.** P, a new member, takes everything M holds by
/// entries (with `purged` the log has a drop in it) and delivers its own document 6. M, which lacks 6, then has document 5
/// to send.
///
/// CLAIMS: (setup read) P delivers 6 with no `invalidate`; (`leg`, waits) M's one request is refused `412`, and M then waits
/// and names P: no 5, and no `invalidate`; (`leg`, and goes on) given 6, M sends 5, and no `invalidate`.
async fn a_lag_behind_a_live_peer_waits(
    m: &kimmy_api::SharedState,
    keeper: &Keeper,
    id: &str,
    leg: &str,
    purged: bool,
) {
    let dir = tempfile::tempdir().unwrap();
    let p = state_for(&dir);
    if purged {
        replicate_through_the_purge(&p, m, leg);
    } else {
        replicate(&p, m);
    }
    let nodes = [("this member", m.engine.node_id()), ("the peer", p.engine.node_id())];
    let told = invalidates_applied(keeper);
    later();
    let six = drop_world_insert(&p, 6);
    for _ in 0..3 {
        fresh_pass(&p, node(0xBB)).await;
    }
    assert!(
        keeper.applied_ids().last() == Some(&"6".to_string())
            && invalidates_applied(keeper) == told,
        "CLAIM ({leg}, setup read): the peer delivers 6, with no `invalidate`: {:?}",
        id_world_summary(keeper, 0)
    );
    let at = keeper.seen().len();
    insert(m, 5);
    for _ in 0..5 {
        fresh_pass(m, node(0xAA)).await;
    }
    let sent: Vec<Seen> = keeper.seen().into_iter().skip(at).collect();
    let waiting = listed(m, id)["waitingOn"].to_string();
    assert!(
        sent.len() == 1
            && sent[0].status == 412
            && invalidates_in(&events_of(&sent[0])).is_empty()
            && waiting.contains(&p.engine.node_id().to_string()),
        "CLAIM ({leg}, waits): M is refused once, and then waits for the peer and tells nobody: {}",
        what_was_sent(m, keeper, at, &nodes)
    );
    takes_what_it_lacks_of(m, &p, &six, leg);
    for _ in 0..4 {
        fresh_pass(m, node(0xAA)).await;
    }
    assert!(
        keeper.applied_ids().contains(&"5".to_string()) && invalidates_applied(keeper) == told,
        "CLAIM ({leg}, and goes on): given 6, M sends 5, and no `invalidate`: {}",
        what_was_sent(m, keeper, at, &nodes)
    );
}

/// The receiver was shown 7 and told of the rewind: [`a_lag_behind_a_live_peer_waits`].
#[tokio::test]
async fn a_lag_behind_a_live_peer_waits_once_the_receiver_was_told_of_the_rewind() {
    let (leg, id) = ("a lag after the rewind", "rewind_lag");
    let world = a_receiver_before_a_rewind(id, leg, true, true).await;
    let (_dir, m, keeper) = rewound_without_seven(world, leg);
    let nodes = [("this member", m.engine.node_id())];
    is_told(&m, &keeper, leg, "document 7", &nodes).await;
    a_lag_behind_a_live_peer_waits(&m, &keeper, id, leg, false).await;
}

/// **The collection is dropped and made again after the rewind, before the first pass,** so its row is new and has nothing
/// to say of the rewind. Nothing that the receiver was sent was discarded. CLAIMS: [`is_told_once`], and it is the drop's
/// `invalidate`; then [`a_lag_behind_a_live_peer_waits`]: that one event told of the rewind too.
#[tokio::test]
async fn a_collection_dropped_and_made_again_after_a_rewind_is_told_once() {
    let (leg, id) = ("made again after the rewind", "rewind_remade");
    let world = a_receiver_before_a_rewind(id, leg, true, false).await;
    let (_dir, m, keeper) = rewound_without_seven(world, leg);
    let nodes = [("this member", m.engine.node_id())];
    drop_orders(&m);
    later();
    document_orders(&m);
    is_told_once(&m, &keeper, leg, 4, &nodes).await;
    assert_eq!(
        collection_dropped_applied(&keeper),
        1,
        "CLAIM ({leg}, setup read): the one `invalidate` is the drop's: {:?}",
        invalidates(&keeper)
    );
    a_lag_behind_a_live_peer_waits(&m, &keeper, id, leg, true).await;
}

/// **A drop that is owed in the same pass as the rewind.** The collection is dropped after the rewind, before the first
/// pass. CLAIM (`leg`, one event): in five passes the receiver applies ONE `invalidate`, the drop's. Then
/// [`nothing_more_is_told`].
async fn a_drop_after_the_rewind(id: &str, leg: &str, keeping: bool) {
    let world = a_receiver_before_a_rewind(id, leg, keeping, false).await;
    let (_dir, m, keeper) = rewound_without_seven(world, leg);
    drop_orders(&m);
    for _ in 0..5 {
        fresh_pass(&m, node(0xAA)).await;
    }
    assert!(
        invalidates_applied(&keeper) == 1 && collection_dropped_applied(&keeper) == 1,
        "CLAIM ({leg}, one event): the receiver is told the drop, and nothing else: {:?}",
        invalidates(&keeper)
    );
    nothing_more_is_told(&m, &keeper, leg, "with the heartbeat due").await;
}

/// A receiver that keeps a token: [`a_drop_after_the_rewind`].
#[tokio::test]
async fn a_drop_owed_with_a_rewind_is_the_one_event_a_keeping_receiver_is_told() {
    a_drop_after_the_rewind("rewind_drop", "a drop after the rewind", true).await;
}

/// A receiver with no token: [`a_drop_after_the_rewind`].
#[tokio::test]
async fn a_drop_owed_with_a_rewind_is_the_one_event_a_receiver_with_no_token_is_told() {
    a_drop_after_the_rewind("rewind_drop_none", "a drop after the rewind, no token", false).await;
}

/// **The receiver has lost its token by the first pass after the rewind.** It answers the first request `412` naming
/// `none`, and is owed a read-again for that, too. CLAIM (`leg`, one event): in five passes it applies ONE `invalidate`.
/// Then [`nothing_more_is_told`].
#[tokio::test]
async fn a_receiver_that_lost_its_token_after_a_rewind_is_told_once() {
    let leg = "a lost token after the rewind";
    let world = a_receiver_before_a_rewind("rewind_lost_token", leg, true, false).await;
    let (_dir, m, keeper) = rewound_without_seven(world, leg);
    keeper.forget();
    let at = keeper.seen().len();
    insert(&m, 4);
    for _ in 0..5 {
        fresh_pass(&m, node(0xAA)).await;
    }
    assert!(
        keeper
            .seen()
            .get(at)
            .is_some_and(|s| s.status == 412 && s.token.as_deref() == Some("none")),
        "CLAIM ({leg}, setup read): the first request is refused `412` naming `none`: {:?}",
        id_world_summary(&keeper, at)
    );
    assert_eq!(
        invalidates_applied(&keeper),
        1,
        "CLAIM ({leg}, one event): the receiver is told ONE `invalidate`: {:?}",
        id_world_summary(&keeper, at)
    );
    nothing_more_is_told(&m, &keeper, leg, "with the heartbeat due").await;
}

/// **A plain restore after the rewind starts a new epoch, and it is not a second rewind.** The receiver was told of the
/// rewind ([`is_told`]). Then a backup of the rewound store is taken and restored with no target.
///
/// PREMISE: the restored store has the same node and another epoch. CLAIMS: [`nothing_more_is_told`], then [`goes_on`], and
/// no `invalidate` after it.
#[tokio::test]
async fn a_plain_restore_of_a_rewound_store_does_not_tell_the_receiver_again() {
    let leg = "a later epoch";
    let world = a_receiver_before_a_rewind("rewind_epoch", leg, true, true).await;
    let (_dir, m, keeper) = rewound_without_seven(world, leg);
    let nodes = [("this member", m.engine.node_id())];
    is_told(&m, &keeper, leg, "document 7", &nodes).await;
    let (before, told) = (m.engine.origin(), invalidates_applied(&keeper));
    later();
    let mut backup = Vec::new();
    m.engine.backup_to(&mut backup, WalkScope::Request).unwrap();
    drop(m);

    let dir = tempfile::tempdir().unwrap();
    drop(restored_engine(&backup, &dir));
    let m = state_for(&dir);
    assert!(
        m.engine.origin().node == before.node && m.engine.origin() != before,
        "premise ({leg}): the restored store has the same node and another epoch: {before:?}, {:?}",
        m.engine.origin()
    );
    nothing_more_is_told(&m, &keeper, leg, "after the plain restore").await;
    goes_on(&m, &keeper, leg, &nodes).await;
    assert_eq!(
        invalidates_applied(&keeper),
        told,
        "CLAIM ({leg}, no more): document 5 comes with no `invalidate`: {:?}",
        invalidates(&keeper)
    );
}

// -- What a rewound store lacks is not waited for -----------------------------------------------------------------------
//
// A member that lacks what its receiver was shown waits for it. A rewound store lacks writes that no member may ever send
// it again, and it cannot tell them from a lag. So until the receiver was told of the rewind nothing is waited for: it is
// told at once, and what comes later is sent.

/// M restored from a backup and rewound, its peer P, which does not run, and M's receiver.
struct AfterTheRestore {
    _dirs: Vec<tempfile::TempDir>,
    m: kimmy_api::SharedState,
    p: kimmy_api::SharedState,
    keeper: Arc<Keeper>,
    nodes: [(&'static str, NodeId); 2],
}

/// **A change shown after the backup was taken.** M holds `shop.orders` (a `document` collection); P, another node, has its
/// creation. M delivers 1. The rewind's target is taken. M writes and delivers 2. The BACKUP of M is taken. Then 3 is
/// written, by P with `peers` (M takes it by a batch) and by M without (P takes it by a batch), and M delivers it. M stops.
/// The backup is restored in a new directory and rewound to the target, as `kimmyd restore --until` does, and runs alone. 3
/// is in what the receiver was shown and never was in the restored store. Without `after_the_backup` the backup is taken once
/// 3 is delivered: the restored store held 3, and the rewind discarded it.
///
/// CLAIMS (setup read): 1, 2 and 3 are applied, in that order; the receiver's token records 3 as shown, above what the
/// rewound store holds at 3's origin; that store holds 1 and neither 2 nor 3. PREMISES: 2 and 3 are above the target; the
/// restored store holds 2, and 3 only where the backup came after it.
async fn a_change_shown_around_the_backup(
    id: &str,
    leg: &str,
    peers: bool,
    after_the_backup: bool,
) -> AfterTheRestore {
    let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
    let (m, p) = (state_for(&dirs[0]), state_for(&dirs[1]));
    let nodes = [("this member", m.engine.node_id()), ("the peer", p.engine.node_id())];
    document_orders(&m);
    p.engine.apply_batch(&creation(&m.engine)).unwrap();
    m.engine.create_system_collection("__kimmy", "__webhook_progress").unwrap();
    let keeper = keeping_receiver(&m, id, &[]).await;
    later();
    drop_world_insert(&m, 1);
    fresh_pass(&m, node(0xAA)).await;
    let until = a_target_now();
    let two = drop_world_insert(&m, 2);
    fresh_pass(&m, node(0xAA)).await;
    later();
    let mut backup = Vec::new();
    if after_the_backup {
        m.engine.backup_to(&mut backup, WalkScope::Request).unwrap();
        later();
    }
    let (writer, taker) = if peers { (&p, &m) } else { (&m, &p) };
    let three = drop_world_insert(writer, 3);
    taker.engine.apply_batch(&the_insert(&writer.engine, 3)).unwrap();
    fresh_pass(&m, node(0xAA)).await;
    later();
    if !after_the_backup {
        m.engine.backup_to(&mut backup, WalkScope::Request).unwrap();
    }
    assert!(
        until < two.hlc && two.hlc < three.hlc,
        "premise ({leg}): 2 and 3 are above the rewind's target: {until:?}, {two:?}, {three:?}"
    );
    assert_eq!(
        keeper.applied_ids(),
        vec!["1".to_string(), "2".to_string(), "3".to_string()],
        "CLAIM ({leg}, setup read): 1, 2 and 3 are delivered"
    );
    drop(m);

    let engine = restored_engine(&backup, &dirs[2]);
    assert!(
        holds(&engine, 1) && holds(&engine, 2) && holds(&engine, 3) != after_the_backup,
        "premise ({leg}): the restored store holds 1 and 2, and 3 only where the backup was taken after it"
    );
    let (m, discarded) = rewind_and_open(engine, &dirs[2], until, leg);
    let (shown, witnessed) =
        (h_of(Some(&token_the_receiver_holds(&keeper, leg))), m.engine.witnessed_vector().unwrap());
    assert!(
        discarded >= 1
            && m.engine.node_id() == nodes[0].1
            && holds(&m.engine, 1)
            && !holds(&m.engine, 2)
            && !holds(&m.engine, 3)
            && shown.get(three.origin()) >= three.hlc
            && witnessed.get(three.origin()) < three.hlc,
        "CLAIM ({leg}, setup read): the rewound store is the same node's and holds 1, and neither 2 nor 3; the receiver's \
         token records 3 as shown, and the store does not reach it: shown {shown:?}, held {witnessed:?}, 3 {three:?}"
    );
    AfterTheRestore { _dirs: dirs, m, p, keeper, nodes }
}

/// [`a_change_shown_around_the_backup`], then [`is_told_and_delivery_goes_on`].
async fn told_of_a_change_shown_around_the_backup(id: &str, leg: &str, peers: bool, after: bool) {
    let world = a_change_shown_around_the_backup(id, leg, peers, after).await;
    let AfterTheRestore { m, keeper, nodes, .. } = &world;
    is_told_and_delivery_goes_on(m, keeper, leg, "documents 2 and 3", nodes).await;
}

/// This node's own write, shown after the backup: [`told_of_a_change_shown_around_the_backup`].
#[tokio::test]
async fn a_rewound_store_tells_a_receiver_that_was_shown_a_write_after_the_backup_to_read_again() {
    let leg = "an own write after the backup";
    told_of_a_change_shown_around_the_backup("gap_own", leg, false, true).await;
}

/// Its control: the backup is taken after the write was shown.
#[tokio::test]
async fn a_rewound_store_tells_a_receiver_that_was_shown_a_write_before_the_backup_to_read_again() {
    let leg = "an own write before the backup";
    told_of_a_change_shown_around_the_backup("gap_own0", leg, false, false).await;
}

/// A peer's write, shown after the backup: [`told_of_a_change_shown_around_the_backup`].
#[tokio::test]
async fn a_rewound_store_tells_a_receiver_that_was_shown_a_peers_write_after_the_backup_to_read_again()
 {
    let leg = "a peer's write after the backup";
    told_of_a_change_shown_around_the_backup("gap_peer", leg, true, true).await;
}

/// Its control: the backup is taken after the peer's write was shown.
#[tokio::test]
async fn a_rewound_store_tells_a_receiver_that_was_shown_a_peers_write_before_the_backup_to_read_again()
 {
    let leg = "a peer's write before the backup";
    told_of_a_change_shown_around_the_backup("gap_peer0", leg, true, false).await;
}

/// **This node's own old write, which only a peer that is down still has.** [`a_change_shown_around_the_backup`], with M's
/// own write after the backup. CLAIMS: [`is_told`] while the peer is down; then the peer is back and M takes 3 from it:
/// (`leg`, sent when it comes) the receiver applies 3 again, after the `invalidate`, and no second `invalidate`.
#[tokio::test]
async fn an_own_write_that_only_a_down_peer_holds_is_sent_when_the_peer_is_back() {
    let leg = "an own write that comes back";
    let world = a_change_shown_around_the_backup("own_back", leg, false, true).await;
    let AfterTheRestore { m, p, keeper, nodes, .. } = &world;
    is_told(m, keeper, leg, "documents 2 and 3", nodes).await;
    let (at, applied) = (keeper.seen().len(), keeper.applied_ids().len());
    m.engine.apply_batch(&the_insert(&p.engine, 3)).unwrap();
    assert!(holds(&m.engine, 3), "premise ({leg}): M has taken 3 from the peer");
    for _ in 0..4 {
        fresh_pass(m, node(0xAA)).await;
    }
    assert!(
        keeper.applied_ids()[applied..].contains(&"3".to_string())
            && invalidates_applied(keeper) == 1,
        "CLAIM ({leg}, sent when it comes): the receiver is sent 3, and no second `invalidate`: {}",
        what_was_sent(m, keeper, at, nodes)
    );
}

/// **One backup restored twice.** M delivers 1; target T0; M delivers 2; target T1; M delivers 3; the BACKUP is taken. It is
/// restored and rewound to T1, and the receiver is told to read again. With `shown_between`, document 6 is then written and
/// delivered. The SAME backup is restored again, in another directory, and rewound to T0. Document 6 was written under an
/// epoch that began after everything the backup holds, and that the second store never had.
///
/// CLAIMS (setup read): 1, 2 and 3 are delivered; the first store holds 1 and 2, tells the receiver (its claim is marked
/// "the first restore") and delivers 6 where it is written; the second store holds 1 alone; with `shown_between` the
/// receiver's token records 6 as shown. CLAIMS: [`is_told_and_delivery_goes_on`] on the second store.
async fn one_backup_restored_twice(id: &str, leg: &str, shown_between: bool) {
    let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
    let m = state_for(&dirs[0]);
    let nodes = [("this member", m.engine.node_id())];
    document_orders(&m);
    m.engine.create_system_collection("__kimmy", "__webhook_progress").unwrap();
    let keeper = keeping_receiver(&m, id, &[]).await;
    later();
    drop_world_insert(&m, 1);
    fresh_pass(&m, node(0xAA)).await;
    let first_target = a_target_now();
    drop_world_insert(&m, 2);
    fresh_pass(&m, node(0xAA)).await;
    let second_target = a_target_now();
    drop_world_insert(&m, 3);
    fresh_pass(&m, node(0xAA)).await;
    later();
    let mut backup = Vec::new();
    m.engine.backup_to(&mut backup, WalkScope::Request).unwrap();
    assert_eq!(
        keeper.applied_ids(),
        vec!["1".to_string(), "2".to_string(), "3".to_string()],
        "CLAIM ({leg}, setup read): 1, 2 and 3 are delivered"
    );
    drop(m);

    let (m, discarded) =
        rewind_and_open(restored_engine(&backup, &dirs[1]), &dirs[1], second_target, leg);
    assert!(
        discarded > 0 && holds(&m.engine, 1) && holds(&m.engine, 2) && !holds(&m.engine, 3),
        "CLAIM ({leg}, setup read): the first store holds 1 and 2, and no longer 3 ({discarded} discarded)"
    );
    is_told(&m, &keeper, &format!("{leg}, the first restore"), "document 3", &nodes).await;
    let between = shown_between.then(|| drop_world_insert(&m, 6));
    if let Some(six) = between {
        for _ in 0..3 {
            fresh_pass(&m, node(0xAA)).await;
        }
        let shown = h_of(Some(&token_the_receiver_holds(&keeper, leg)));
        assert!(
            keeper.applied_ids().contains(&"6".to_string())
                && shown.get(six.origin()) >= six.hlc
                && six.origin() == m.engine.origin(),
            "CLAIM ({leg}, setup read): 6, written under the first store's own epoch, is delivered, and the token records it \
             as shown: {shown:?}, 6 {six:?}"
        );
    }
    let (between_epoch, held_by_the_first) = (m.engine.origin(), keeper.held());
    drop(m);
    later();

    let (m, discarded) =
        rewind_and_open(restored_engine(&backup, &dirs[2]), &dirs[2], first_target, leg);
    let witnessed = m.engine.witnessed_vector().unwrap();
    assert!(
        discarded > 0
            && holds(&m.engine, 1)
            && [2, 3, 4, 6].iter().all(|id| !holds(&m.engine, *id))
            && m.engine.origin() != between_epoch
            && witnessed.get(between_epoch) == Hlc::ZERO
            && keeper.held() == held_by_the_first,
        "CLAIM ({leg}, setup read): the second store holds 1 alone and nothing of the first store's epoch {between_epoch:?}, \
         and the receiver holds what the first store left it: {witnessed:?} ({discarded} discarded)"
    );
    let what = if shown_between { "documents 2 and 6" } else { "document 2" };
    is_told_and_delivery_goes_on(&m, &keeper, leg, what, &nodes).await;
}

/// A write was shown between the two restores: [`one_backup_restored_twice`].
#[tokio::test]
async fn told_of_the_rewind_where_one_backup_was_restored_twice_and_a_write_was_shown_between() {
    one_backup_restored_twice("twice", "restored twice", true).await;
}

/// Its control: nothing was shown between the two restores.
#[tokio::test]
async fn told_of_the_rewind_where_one_backup_was_restored_twice_and_nothing_was_shown_between() {
    one_backup_restored_twice("twice0", "restored twice, nothing between", false).await;
}

/// **A peer's state that the rewind stops covering, in place, with no backup.** `shop.orders` is a `field` collection. P
/// writes document 1. M, an empty member, takes the whole of P by a snapshot's pages, which leave M the document and P's
/// coverage and no entry of P; then P is gone. M writes document 1 again and delivers it, so the receiver's token records
/// P's write as shown, with M's. The rewind's target is taken. M writes and delivers 7. With `removes`, M also
/// writes a new document in `shop.filler`, a `document` collection that stood before the target. M is rewound in place.
/// Where a rewind removes a document of a `document` collection, it lowers M's coverage of every origin to the newest
/// entry that M keeps of it, and of P M keeps none.
///
/// PREMISES: P's write and M's second are below the target, 7 above it; M has no entry of P's origin. CLAIMS (setup read): 1
/// and 7 are delivered; the token records P's write as shown; before the rewind M covers it; after the rewind M holds 1 and
/// not 7, and covers P's write only without `removes`. CLAIMS: [`is_told_and_delivery_goes_on`].
async fn a_gone_peers_state_under_a_rewind(id: &str, leg: &str, removes: bool) {
    let dirs: Vec<_> = (0..2).map(|_| tempfile::tempdir().unwrap()).collect();
    let (p, m) = (state_for(&dirs[0]), state_for(&dirs[1]));
    let nodes =
        [("this member", m.engine.node_id()), ("the peer that is gone", p.engine.node_id())];
    field_orders(&p);
    let of_p = drop_world_insert(&p, 1);
    by_whole_pages(&m.engine, &p.engine);
    drop(p);
    later();
    m.engine.create_system_collection("__kimmy", "__webhook_progress").unwrap();
    let filler = m
        .engine
        .create_collection_with_policy("shop", "filler", kimmy_core::MergePolicy::Document, None)
        .unwrap();
    let keeper = keeping_receiver(&m, id, &[]).await;
    let on_m = m.engine.get_collection("shop", "orders").unwrap();
    let one = kimmy_core::DocId::Int64(1);
    m.engine.replace(&on_m, &one, doc! { "_id": 1_i64, "v": 1_i64, "w": "m" }, false).unwrap();
    for _ in 0..2 {
        fresh_pass(&m, node(0xAA)).await;
    }
    let until = a_target_now();
    let seven = drop_world_insert(&m, 7);
    if removes {
        m.engine.insert(&filler, doc! { "_id": 1_i64 }).unwrap();
    }
    fresh_pass(&m, node(0xAA)).await;
    later();
    let (shown, before) =
        (h_of(Some(&token_the_receiver_holds(&keeper, leg))), m.engine.witnessed_vector().unwrap());
    assert!(
        of_p.hlc < until
            && until < seven.hlc
            && everything(&m.engine).iter().all(|e| e.stamp.origin() != of_p.origin()),
        "premise ({leg}): P's write is below the target and 7 above it, and M has no entry of P's"
    );
    assert!(
        keeper.applied_ids().contains(&"1".to_string())
            && keeper.applied_ids().last() == Some(&"7".to_string())
            && shown.get(of_p.origin()) >= of_p.hlc
            && before.get(of_p.origin()) >= shown.get(of_p.origin()),
        "CLAIM ({leg}, setup read): 1 and 7 are delivered, the token records P's write as shown, and M covers it: shown \
         {shown:?}, held {before:?}, P's write {of_p:?}: {:?}",
        id_world_summary(&keeper, 0)
    );

    let m = rewound_in_place(m, &dirs[1], until, leg);
    let after = m.engine.witnessed_vector().unwrap();
    assert!(
        holds(&m.engine, 1)
            && !holds(&m.engine, 7)
            && (after.get(of_p.origin()) < shown.get(of_p.origin())) == removes,
        "CLAIM ({leg}, setup read): the rewound store holds 1 and not 7, and no longer covers P's write only where the rewind \
         removed a document of a `document` collection: shown {shown:?}, held {after:?}"
    );
    is_told_and_delivery_goes_on(&m, &keeper, leg, "document 7", &nodes).await;
}

/// The rewind lowers the coverage of the peer's state: [`a_gone_peers_state_under_a_rewind`].
#[tokio::test]
async fn told_of_the_rewind_where_a_gone_peers_state_lost_its_coverage() {
    a_gone_peers_state_under_a_rewind("peer_state", "a gone peer's state", true).await;
}

/// Its control: the rewind removes no document of a `document` collection, and the coverage stays.
#[tokio::test]
async fn told_of_the_rewind_where_a_gone_peers_state_kept_its_coverage() {
    a_gone_peers_state_under_a_rewind("peer_state0", "a gone peer's state, covered", false).await;
}

/// **A rewound member that still catches up tells nobody.** [`a_change_shown_around_the_backup`] with the peer's write, and
/// the mark that a restored member carries until it holds what its peers hold. M has document 4 to send. CLAIMS: (`leg`,
/// while it catches up) four passes send nothing; (`leg`, told once) once the mark is cleared, four passes tell ONE
/// `invalidate`, though the peer is still silent; then [`goes_on`].
#[tokio::test]
async fn a_rewound_member_that_catches_up_tells_the_receiver_once_it_is_done() {
    let leg = "still catching up";
    let world = a_change_shown_around_the_backup("rewind_gate", leg, true, true).await;
    let AfterTheRestore { m, keeper, nodes, .. } = &world;
    let marks = tempfile::tempdir().unwrap();
    let catch_up =
        kimmy_cluster::catchup::CatchUp::open(marks.path(), std::time::Duration::from_secs(120));
    catch_up.mark(kimmy_cluster::CatchUpReason::Restored).unwrap();
    let owners =
        kimmy_api::ownership::Owners::over(node(0xAA), None).gated_by(Some(Arc::clone(&catch_up)));
    let client =
        reqwest::Client::builder().redirect(reqwest::redirect::Policy::none()).build().unwrap();
    let policy = EgressPolicy::new(WEBHOOKS, vec!["127.0.0.1".into()]);
    let at = keeper.seen().len();
    insert(m, 4);
    for done in [false, true] {
        if done {
            assert_eq!(
                keeper.seen().len(),
                at,
                "CLAIM ({leg}, while it catches up): nothing is sent: {}",
                what_was_sent(m, keeper, at, nodes)
            );
            catch_up.clear("the test");
        }
        for _ in 0..4 {
            let mut backoff = dispatch::Backoff::default();
            let limits = dispatch::Limits::default();
            dispatch::dispatch_once_owned(m, &client, &policy, &owners, &mut backoff, limits).await;
        }
    }
    assert_eq!(
        invalidates_applied(keeper),
        1,
        "CLAIM ({leg}, told once): once it is done, the receiver is told ONE `invalidate`: {}",
        what_was_sent(m, keeper, at, nodes)
    );
    goes_on(m, keeper, leg, nodes).await;
}

/// **The log says whose writes the receiver's copy can miss.** [`a_change_shown_around_the_backup`] with the peer's write:
/// M has document 4 to send, the receiver is told to read again while M lacks 3, and `waitingOn` is empty then. CLAIMS:
/// (`leg`, the log) in six passes ONE `INFO` line names the subscription and the peer and says "read again"; (`leg`, the
/// status) the subscription is listed as waiting on nobody.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_log_names_the_node_whose_write_a_rewound_store_lacks_when_it_tells_the_receiver() {
    logs();
    let (leg, id) = ("the log line", "rewind_log_line");
    let world = a_change_shown_around_the_backup(id, leg, true, true).await;
    let AfterTheRestore { m, p, keeper, nodes, .. } = &world;
    let at = keeper.seen().len();
    insert(m, 4);
    for _ in 0..6 {
        fresh_pass(m, node(0xAA)).await;
    }
    let peer = p.engine.node_id().to_string();
    let lines = info_lines_naming(&[id, &peer, "read again"]);
    assert_eq!(
        lines.len(),
        1,
        "CLAIM ({leg}, the log): one line says that the receiver is told to read again, and names the peer: {lines:?}. Every \
         line of the subscription: {:?}. {}",
        info_lines_naming(&[id]),
        what_was_sent(m, keeper, at, nodes)
    );
    assert_eq!(
        listed(m, id)["waitingOn"],
        serde_json::json!([]),
        "CLAIM ({leg}, the status): the subscription waits for nobody"
    );
}

/// **A plain restore, with no rewind, still waits for its own lost writes.** M delivers 1; the backup is taken; M writes 3,
/// which P takes by a batch, and delivers it. The backup is restored with no target. The store lacks 3, and P can give it
/// back. CLAIMS: (`leg`, waits) with 4 written, M is refused once and then sends nothing, names itself, and tells nobody;
/// (`leg`, and goes on) given 3, M sends 4, and no `invalidate`.
#[tokio::test]
async fn a_plain_restore_with_no_rewind_still_waits_for_its_own_lost_writes() {
    let (leg, id) = ("a plain restore", "plain_restore");
    let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
    let (m, p) = (state_for(&dirs[0]), state_for(&dirs[1]));
    let nodes = [("this member", m.engine.node_id()), ("the peer", p.engine.node_id())];
    document_orders(&m);
    p.engine.apply_batch(&creation(&m.engine)).unwrap();
    let keeper = keeping_receiver(&m, id, &[]).await;
    later();
    drop_world_insert(&m, 1);
    fresh_pass(&m, node(0xAA)).await;
    later();
    let mut backup = Vec::new();
    m.engine.backup_to(&mut backup, WalkScope::Request).unwrap();
    later();
    drop_world_insert(&m, 3);
    p.engine.apply_batch(&the_insert(&m.engine, 3)).unwrap();
    fresh_pass(&m, node(0xAA)).await;
    assert_eq!(
        keeper.applied_ids(),
        vec!["1".to_string(), "3".to_string()],
        "CLAIM ({leg}, setup read): 1 and 3 are delivered"
    );
    drop(m);

    drop(restored_engine(&backup, &dirs[2]));
    let m = state_for(&dirs[2]);
    assert!(
        holds(&m.engine, 1) && !holds(&m.engine, 3),
        "premise ({leg}): the restored store holds 1, and not 3"
    );
    let at = keeper.seen().len();
    insert(&m, 4);
    for _ in 0..5 {
        fresh_pass(&m, node(0xAA)).await;
    }
    let sent: Vec<Seen> = keeper.seen().into_iter().skip(at).collect();
    let waiting = listed(&m, id)["waitingOn"].to_string();
    assert!(
        sent.len() == 1
            && sent[0].status == 412
            && waiting.contains(&m.engine.node_id().to_string())
            && invalidates_sent(&keeper).is_empty(),
        "CLAIM ({leg}, waits): M is refused once, then waits for its own write and tells nobody: {}",
        what_was_sent(&m, &keeper, at, &nodes)
    );
    m.engine.apply_batch(&the_insert(&p.engine, 3)).unwrap();
    for _ in 0..4 {
        fresh_pass(&m, node(0xAA)).await;
    }
    assert!(
        keeper.applied_ids().contains(&"4".to_string()) && invalidates_sent(&keeper).is_empty(),
        "CLAIM ({leg}, and goes on): given 3, M sends 4, and no `invalidate`: {}",
        what_was_sent(&m, &keeper, at, &nodes)
    );
}

// -- The other members of a cluster hear of the rewind ------------------------------------------------------------------
//
// A rewound store knows that it was rewound. A member that joins from it, or that takes the subscription over, has to tell
// the receiver as well, so the store leaves the others one document for each rewind, beside the webhooks' progress. It is
// written when the node starts, and by a pass where the start could not.

/// What a node does for its webhooks when it starts, before it serves a peer.
fn the_node_starts(state: &kimmy_api::SharedState) {
    dispatch::write_the_rewind(state)
        .unwrap_or_else(|e| panic!("CLAIM (setup read): the start can write the rewind: {e:?}"));
}

/// The id of the document that says that `rewound`, the origin a store got at its first open after a rewind, was rewound.
fn id_of_the_rewind(rewound: kimmy_core::Origin) -> String {
    format!("rewind:{rewound}")
}

/// The ids of the documents of rewinds that `e` holds.
fn rewinds_written(e: &Engine) -> Vec<String> {
    let mut ids = Vec::new();
    let Ok(meta) = e.get_collection("__kimmy", dispatch::PROGRESS_COLLECTION) else { return ids };
    e.for_each_doc(&meta, WalkScope::Background, |_, document| {
        if let Ok(id) = document.get_str("_id")
            && id.starts_with("rewind:")
        {
            ids.push(id.to_string());
        }
        Ok(true)
    })
    .unwrap();
    ids
}

/// The document of `rewound`'s rewind, written on `state` by hand. Answers its stamp. Its body has a field that the
/// store's own document has not, so that the write is a write also where `state` holds that document already: a replace
/// with an unchanged body writes nothing (ADR-208). No reader of these documents reads more than their ids.
fn write_a_rewind_by_hand(
    state: &kimmy_api::SharedState,
    rewound: kimmy_core::Origin,
) -> kimmy_core::Stamp {
    let meta = state.engine.get_collection("__kimmy", dispatch::PROGRESS_COLLECTION).unwrap();
    let id = id_of_the_rewind(rewound);
    let key = kimmy_core::DocId::String(id.clone());
    state.engine.replace(&meta, &key, doc! { "_id": id, "byHand": true }, true).unwrap();
    state.engine.document_stamp(&meta, &key).unwrap().expect("premise: the document is written")
}

/// The vector in `field` of the progress record that `node` wrote of `subscription`, as `e` holds the record: empty where
/// the record or the field is not there.
fn recorded_in(
    e: &Engine,
    subscription: &str,
    node: NodeId,
    field: &str,
) -> kimmy_core::VersionVector {
    let mut read = kimmy_core::VersionVector::new();
    let Ok(meta) = e.get_collection("__kimmy", dispatch::PROGRESS_COLLECTION) else { return read };
    let id = kimmy_core::DocId::String(format!("{subscription}:{node}"));
    let Some(record) = e.get(&meta, &id).unwrap() else { return read };
    let Ok(vector) = record.get_document(field) else { return read };
    for (origin, value) in vector {
        let origin: kimmy_core::Origin =
            origin.parse().unwrap_or_else(|_| panic!("premise: {field} names an origin: {origin}"));
        let bson::Bson::Binary(raw) = value else {
            panic!("premise: {field} holds an encoded time: {value:?}")
        };
        let bytes = <[u8; kimmy_core::HLC_ENCODED_LEN]>::try_from(raw.bytes.as_slice())
            .unwrap_or_else(|_| panic!("premise: {field} holds an encoded time: {value:?}"));
        read.insert(origin, Hlc::from_bytes(bytes));
    }
    read
}

/// What the receiver had of document 7 before the rewind took it away.
#[derive(Clone, Copy, PartialEq)]
enum Had {
    /// It was shown 7, and M has told it nothing since the rewind.
    Shown,
    /// It read 7 and was never shown it, and M has told it nothing since the rewind.
    Read,
    /// It was shown 7, and the rewound M told it to read again before N joined.
    ShownAndTold,
}

/// **A member that joins from a rewound store, and then owns the subscription.** M's receiver has document 7 as `had` says.
/// M is rewound, which takes 7 away, and starts. With `passes` M then passes once, while another member owns the
/// subscription; without, it stops before its first pass. N, a new node with an empty store, takes everything M holds, by
/// `pages` of a snapshot or by entries, and is the member that passes from then on.
///
/// CLAIMS (setup read): as the world's; N holds 1 and not 7, and has the subscription. CLAIM:
/// [`is_told_and_delivery_goes_on`] on N. For [`Had::ShownAndTold`] the first half is M's, before N joins; there N goes on,
/// and where it joined by entries (`leg`, no more) it tells the receiver nothing.
async fn a_member_joins_from_a_rewound_store(
    id: &str,
    leg: &str,
    had: Had,
    pages: bool,
    passes: bool,
) {
    let world = match had {
        Had::Shown | Had::ShownAndTold => a_receiver_before_a_rewind(id, leg, true, true).await,
        Had::Read => a_receiver_that_read_document_seven(id, leg, true).await,
    };
    let (_dir, m, keeper) = rewound_without_seven(world, leg);
    the_node_starts(&m);
    if had == Had::ShownAndTold {
        let nodes = [("this member", m.engine.node_id())];
        is_told(&m, &keeper, &format!("{leg}, the rewound member"), "document 7", &nodes).await;
    } else if passes {
        pass_as_not_the_owner(&m, node(0xAA), id).await;
    }
    let joined = tempfile::tempdir().unwrap();
    let n = state_for(&joined);
    if pages {
        by_whole_pages(&n.engine, &m.engine);
    } else {
        replicate(&n, &m);
    }
    let nodes = [("this member", n.engine.node_id()), ("the rewound member", m.engine.node_id())];
    listed(&n, id);
    assert!(
        holds(&n.engine, 1) && !holds(&n.engine, 7),
        "CLAIM ({leg}, setup read): N holds 1 and not 7"
    );
    if had != Had::ShownAndTold {
        is_told_and_delivery_goes_on(&n, &keeper, leg, "document 7", &nodes).await;
        return;
    }
    let told = invalidates_applied(&keeper);
    goes_on(&n, &keeper, leg, &nodes).await;
    if !pages {
        assert_eq!(
            invalidates_applied(&keeper),
            told,
            "CLAIM ({leg}, no more): N tells the receiver nothing that M has told it: {:?}",
            invalidates(&keeper)
        );
    }
}

/// N joins by entries, the receiver was shown 7: [`a_member_joins_from_a_rewound_store`].
#[tokio::test]
async fn a_member_that_joined_a_rewound_store_by_entries_tells_a_receiver_shown_what_was_discarded()
{
    let leg = "joined by entries, shown";
    a_member_joins_from_a_rewound_store("join_se", leg, Had::Shown, false, true).await;
}

/// N joins by a snapshot, the receiver was shown 7: [`a_member_joins_from_a_rewound_store`].
#[tokio::test]
async fn a_member_that_joined_a_rewound_store_by_pages_tells_a_receiver_shown_what_was_discarded() {
    let leg = "joined by pages, shown";
    a_member_joins_from_a_rewound_store("join_sp", leg, Had::Shown, true, true).await;
}

/// N joins by entries, the receiver read 7 and was never shown it: [`a_member_joins_from_a_rewound_store`].
#[tokio::test]
async fn a_member_that_joined_a_rewound_store_by_entries_tells_a_receiver_that_read_what_was_discarded()
 {
    let leg = "joined by entries, read";
    a_member_joins_from_a_rewound_store("join_re", leg, Had::Read, false, true).await;
}

/// N joins by a snapshot, the receiver read 7 and was never shown it. N holds what it took as state, and tells the receiver
/// of that, so this row holds without the rewind's document: [`a_member_joins_from_a_rewound_store`].
#[tokio::test]
async fn a_member_that_joined_a_rewound_store_by_pages_tells_a_receiver_that_read_what_was_discarded()
 {
    let leg = "joined by pages, read";
    a_member_joins_from_a_rewound_store("join_rp", leg, Had::Read, true, true).await;
}

/// M told the receiver before N joined by entries: [`a_member_joins_from_a_rewound_store`].
#[tokio::test]
async fn a_member_that_joined_a_rewound_store_by_entries_goes_on_where_the_receiver_was_told() {
    let leg = "joined by entries, told";
    a_member_joins_from_a_rewound_store("join_te", leg, Had::ShownAndTold, false, true).await;
}

/// M told the receiver before N joined by a snapshot: [`a_member_joins_from_a_rewound_store`].
#[tokio::test]
async fn a_member_that_joined_a_rewound_store_by_pages_goes_on_where_the_receiver_was_told() {
    let leg = "joined by pages, told";
    a_member_joins_from_a_rewound_store("join_tp", leg, Had::ShownAndTold, true, true).await;
}

/// M starts and never passes, and the receiver read 7 and was never shown it, so nothing but what the start wrote says that
/// it has to read again: [`a_member_joins_from_a_rewound_store`].
#[tokio::test]
async fn a_member_that_joined_a_rewound_store_that_never_passed_tells_the_receiver() {
    let leg = "stopped before its first pass";
    a_member_joins_from_a_rewound_store("join_stop", leg, Had::Read, false, false).await;
}

/// **The webhook is gone after the rewind, its receiver registers again, and another member delivers.** M has document 1
/// and has never had a webhook. Its backup and the target are taken ([`a_backup_and_a_target`]). The receiver registers,
/// and M writes and delivers 7. The backup is restored and rewound, and M starts: it has no progress collection, so it can
/// write nothing there. N, a new node, takes everything M holds. The receiver, which still has 7, registers again, on M or
/// with `on_n` on N, and the other member takes the registration. M passes once, while another member owns the
/// subscription, and N takes what M has written.
///
/// CLAIMS (setup read): 7 is delivered; the rewound store holds 1 and not 7, and has no progress collection after its
/// start. CLAIMS: [`is_told_once`] on N.
async fn the_receiver_registers_again_and_another_member_delivers(leg: &str, on_n: bool) {
    let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
    let m = state_for(&dirs[0]);
    document_orders(&m);
    later();
    drop_world_insert(&m, 1);
    let (backup, until) = a_backup_and_a_target(&m, false).await;
    let keeper = Arc::new(Keeper::default());
    let addr = serve(Arc::clone(&keeper)).await;
    order_world_registered_at(&m, addr, true).await;
    later();
    drop_world_insert(&m, 7);
    for _ in 0..2 {
        fresh_pass(&m, node(0xAA)).await;
    }
    assert_eq!(
        keeper.applied_ids(),
        vec!["7".to_string()],
        "CLAIM ({leg}, setup read): 7 is delivered, and nothing from before the registration"
    );
    drop(m);

    let (m, _) = rewind_and_open(restored_engine(&backup, &dirs[1]), &dirs[1], until, leg);
    the_node_starts(&m);
    assert!(
        holds(&m.engine, 1)
            && !holds(&m.engine, 7)
            && m.engine.get_collection("__kimmy", dispatch::PROGRESS_COLLECTION).is_err(),
        "CLAIM ({leg}, setup read): the rewound store holds 1 and not 7, and has no progress collection after its start"
    );
    let n = state_for(&dirs[2]);
    let nodes = [("this member", n.engine.node_id()), ("the rewound member", m.engine.node_id())];
    replicate(&n, &m);
    keeper.forget();
    let id = order_world_registered_at(if on_n { &n } else { &m }, addr, true).await;
    if on_n {
        replicate(&m, &n);
    }
    pass_as_not_the_owner(&m, node(0xAA), &id).await;
    replicate(&n, &m);
    listed(&n, &id);
    later();
    is_told_once(&n, &keeper, leg, 4, &nodes).await;
}

/// Registered again on the rewound member: [`the_receiver_registers_again_and_another_member_delivers`].
#[tokio::test]
async fn a_receiver_registered_again_on_the_rewound_member_is_told_once_by_another_member() {
    let leg = "registered again on the rewound member";
    the_receiver_registers_again_and_another_member_delivers(leg, false).await;
}

/// Registered again on the other member: [`the_receiver_registers_again_and_another_member_delivers`].
#[tokio::test]
async fn a_receiver_registered_again_on_another_member_is_told_once_by_that_member() {
    let leg = "registered again on the other member";
    the_receiver_registers_again_and_another_member_delivers(leg, true).await;
}

/// A rewound store that has no webhook starts and passes. CLAIM: it has no progress collection after it.
#[tokio::test]
async fn a_rewound_store_with_no_webhook_is_given_no_progress_collection() {
    let leg = "no webhook";
    let dir = tempfile::tempdir().unwrap();
    let m = state_for(&dir);
    document_orders(&m);
    drop_world_insert(&m, 1);
    let until = a_target_now();
    drop_world_insert(&m, 7);
    let m = rewound_in_place(m, &dir, until, leg);
    the_node_starts(&m);
    fresh_pass(&m, node(0xAA)).await;
    assert!(
        m.engine.get_collection("__kimmy", dispatch::PROGRESS_COLLECTION).is_err(),
        "CLAIM ({leg}): neither the start nor a pass makes the progress collection"
    );
}

/// **The start writes one document for the rewind.** The world is [`a_receiver_before_a_rewind`]'s, with 7 shown. CLAIMS:
/// (`leg`, written) after the start the store holds one, for the origin that it got when it was opened after the rewind;
/// (`leg`, once) another start of the same store, and one after a restart, leave it as it is; (`leg`, the webhook is
/// removed) it stays when the webhook goes.
#[tokio::test]
async fn the_start_of_a_rewound_store_writes_the_rewind_once_and_a_removed_webhook_leaves_it() {
    let (leg, id) = ("the document", "rewind_document");
    let world = a_receiver_before_a_rewind(id, leg, true, true).await;
    let (dir, m, _keeper) = rewound_without_seven(world, leg);
    let written = vec![id_of_the_rewind(m.engine.origin())];
    let stamp = |state: &kimmy_api::SharedState| {
        let meta = state.engine.get_collection("__kimmy", dispatch::PROGRESS_COLLECTION).unwrap();
        let key = kimmy_core::DocId::String(written[0].clone());
        state.engine.document_stamp(&meta, &key).unwrap()
    };
    the_node_starts(&m);
    assert_eq!(
        rewinds_written(&m.engine),
        written,
        "CLAIM ({leg}, written): the start writes one document, for the rewound store's origin"
    );
    let first = stamp(&m);
    later();
    the_node_starts(&m);
    let m = order_world_restart(m, &dir);
    the_node_starts(&m);
    assert!(
        rewinds_written(&m.engine) == written && stamp(&m) == first,
        "CLAIM ({leg}, once): a later start writes nothing: {:?}, {:?} and then {:?}",
        rewinds_written(&m.engine),
        first,
        stamp(&m)
    );
    let removed = kimmy_api::webhooks::remove(&m, &root(), "shop", "orders", id);
    assert!(removed.is_ok(), "CLAIM ({leg}, setup read): the webhook is removed");
    assert_eq!(
        rewinds_written(&m.engine),
        written,
        "CLAIM ({leg}, the webhook is removed): the document stays"
    );
}

// -- Two members, both rewound ------------------------------------------------------------------------------------------

/// When the deletion comes to the member that takes over.
#[derive(Clone, Copy, PartialEq)]
enum TheDeletionComes {
    BeforeTheTakeover,
    /// After it, and after that member has delivered a document of its own and so written its record.
    AfterADelivery,
}

/// **A record from before the rewind is not used, also where another member told the receiver.** `shop.orders` is a
/// `document` collection, and the receiver has no token. Q writes 9 and deletes it. M and P, which never had 9, take the
/// whole of Q by a snapshot's pages: the deletion is covered and no entry of it is there. The receiver registers on M, P
/// takes everything of M, and P passes once with its heartbeat due, so P has a record of its own that covers the deletion.
/// The target is taken.
/// M and P each write a 9 of their own, are rewound to the target, which lowers what they cover of Q to nothing, and start.
/// M takes what P holds, and both take Q's insert. M tells the receiver, which reads 9. Then P takes the subscription over,
/// with M's record; `comes` says when it takes the deletion.
///
/// PREMISES: M and P cover the deletion before the rewind, with no entry of it, and have it again at the end. CLAIMS (setup
/// read): after the rewind P's coverage of Q is below the deletion and P's own record is not. CLAIMS: (`leg`, the first
/// member tells) M tells ONE `invalidate`; (`leg`, the write sent again) the receiver applies the deletion, from P;
/// (`leg`, told once) it applies no other `invalidate`; [`goes_on`] on P.
async fn a_member_that_was_rewound_too_takes_over(leg: &str, comes: TheDeletionComes) {
    let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
    let (m, p, q) = (state_for(&dirs[0]), state_for(&dirs[1]), state_for(&dirs[2]));
    let nodes = [
        ("the first member", m.engine.node_id()),
        ("the second member", p.engine.node_id()),
        ("the peer", q.engine.node_id()),
    ];
    document_orders(&m);
    for other in [&p, &q] {
        other.engine.apply_batch(&creation(&m.engine)).unwrap();
    }
    drop_world_insert(&m, 1);
    drop_world_insert(&q, 9);
    let on_q = q.engine.get_collection("shop", "orders").unwrap();
    q.engine.delete(&on_q, &kimmy_core::DocId::Int64(9)).unwrap();
    let deletion = own_entry(&q.engine, kimmy_core::OpKind::Delete, 9);
    let (from_q, at_hlc) = (deletion.stamp.origin(), deletion.stamp.hlc);
    for rewound in [&m, &p] {
        by_whole_pages(&rewound.engine, &q.engine);
        assert!(
            !holds(&rewound.engine, 9)
                && !rewound.engine.has_oplog_entry(&deletion.stamp).unwrap()
                && rewound.engine.witnessed_vector().unwrap().get(from_q) >= at_hlc,
            "premise ({leg}): the member has the deletion from a page, covers it, and has no entry of it"
        );
    }
    let (keeper, id) = order_world_registered_through_the_api(&m, false).await;
    replicate(&p, &m);
    later();
    pass_under(&p, node(0xBB), every_pass_records()).await;
    let until = a_target_now();
    drop_world_insert(&m, 9);
    drop_world_insert(&p, 9);

    let m = rewound_in_place(m, &dirs[0], until, leg);
    let p = rewound_in_place(p, &dirs[1], until, leg);
    let (recorded, covered) = (
        recorded_in(&p.engine, &id, p.engine.node_id(), "delivered").get(from_q),
        p.engine.witnessed_vector().unwrap().get(from_q),
    );
    assert!(
        !holds(&m.engine, 9) && !holds(&p.engine, 9) && covered < at_hlc && recorded >= at_hlc,
        "CLAIM ({leg}, setup read): neither member holds 9, P's coverage of Q is below the deletion, and P's own record is \
         not: covered {covered:?}, recorded {recorded:?}, the deletion {at_hlc:?}"
    );
    the_node_starts(&m);
    the_node_starts(&p);
    replicate(&m, &p);
    for rewound in [&m, &p] {
        rewound.engine.apply_batch(&the_insert(&q.engine, 9)).unwrap();
        assert!(holds(&rewound.engine, 9), "premise ({leg}): the member holds Q's 9 again");
    }
    let (at, before) = (keeper.seen().len(), invalidates_applied(&keeper));
    for _ in 0..4 {
        fresh_pass(&m, node(0xAA)).await;
    }
    assert_eq!(
        invalidates_applied(&keeper),
        before + 1,
        "CLAIM ({leg}, the first member tells): M tells the receiver ONE `invalidate`: {}",
        what_was_sent(&m, &keeper, at, &nodes)
    );

    replicate(&p, &m);
    if comes == TheDeletionComes::AfterADelivery {
        insert(&p, 6);
        for _ in 0..4 {
            fresh_pass(&p, node(0xBB)).await;
        }
        assert!(
            keeper.applied_ids().contains(&"6".to_string()),
            "CLAIM ({leg}, setup read): P has taken over and delivers 6: {}",
            what_was_sent(&p, &keeper, at, &nodes)
        );
    }
    takes_what_it_lacks_of(&p, &q, &deletion.stamp, leg);
    assert!(!holds(&p.engine, 9), "premise ({leg}): P has deleted 9 again");
    for _ in 0..4 {
        fresh_pass(&p, node(0xBB)).await;
    }
    assert!(
        carries(&applied_events(&keeper), &deletion),
        "CLAIM ({leg}, the write sent again): the receiver, which read 9 after M told it, is sent its deletion by P: {}",
        what_was_sent(&p, &keeper, at, &nodes)
    );
    assert_eq!(
        invalidates_applied(&keeper),
        before + 1,
        "CLAIM ({leg}, told once): P tells the receiver nothing that M has told it: {}",
        what_was_sent(&p, &keeper, at, &nodes)
    );
    goes_on(&p, &keeper, leg, &nodes).await;
}

/// The deletion is there when P takes over, so P's cap covers it: [`a_member_that_was_rewound_too_takes_over`].
#[tokio::test]
async fn a_write_taken_again_before_a_rewound_member_takes_over_is_sent() {
    let leg = "taken again before the takeover";
    a_member_that_was_rewound_too_takes_over(leg, TheDeletionComes::BeforeTheTakeover).await;
}

/// The deletion comes after P's first delivery: [`a_member_that_was_rewound_too_takes_over`].
#[tokio::test]
async fn a_write_taken_again_after_a_rewound_member_took_over_is_sent() {
    let leg = "taken again after the takeover";
    a_member_that_was_rewound_too_takes_over(leg, TheDeletionComes::AfterADelivery).await;
}

/// Two members that were rewound, each of which has told its own rewind and not the other's.
struct EachToldItsOwn {
    _dirs: Vec<tempfile::TempDir>,
    m: kimmy_api::SharedState,
    p: kimmy_api::SharedState,
    keeper: Arc<Keeper>,
    nodes: [(&'static str, NodeId); 2],
}

/// M delivers document 1 to a receiver with no token, and P takes everything M holds. The target is taken. M writes 7 and P
/// writes 8, and neither takes the other's. Both are rewound and start. Before either hears of the other, M passes as the
/// owner, and then P does. Then each takes what the other holds.
///
/// CLAIMS (setup read): 1 is delivered; M no longer holds 7, nor P 8. CLAIMS: [`is_told_once`] on M, with document 4, and
/// on P, with document 5.
async fn two_members_that_each_told_their_own_rewind(id: &str, leg: &str) -> EachToldItsOwn {
    let dirs: Vec<_> = (0..2).map(|_| tempfile::tempdir().unwrap()).collect();
    let (m, p) = (state_for(&dirs[0]), state_for(&dirs[1]));
    let nodes =
        [("the first member", m.engine.node_id()), ("the second member", p.engine.node_id())];
    document_orders(&m);
    m.engine.create_system_collection("__kimmy", "__webhook_progress").unwrap();
    let keeper = tokenless_receiver(&m, id, &[]).await;
    later();
    drop_world_insert(&m, 1);
    fresh_pass(&m, node(0xAA)).await;
    assert_eq!(
        keeper.applied_ids(),
        vec!["1".to_string()],
        "CLAIM ({leg}, setup read): 1 is delivered"
    );
    replicate(&p, &m);
    let until = a_target_now();
    drop_world_insert(&m, 7);
    drop_world_insert(&p, 8);
    let m = rewound_in_place(m, &dirs[0], until, leg);
    let p = rewound_in_place(p, &dirs[1], until, leg);
    assert!(
        holds(&m.engine, 1) && !holds(&m.engine, 7) && holds(&p.engine, 1) && !holds(&p.engine, 8),
        "CLAIM ({leg}, setup read): both hold 1, M no longer 7 and P no longer 8"
    );
    the_node_starts(&m);
    the_node_starts(&p);
    is_told_once(&m, &keeper, &format!("{leg}, the first member's own"), 4, &nodes).await;
    is_told_once(&p, &keeper, &format!("{leg}, the second member's own"), 5, &nodes).await;
    replicate(&m, &p);
    replicate(&p, &m);
    EachToldItsOwn { _dirs: dirs, m, p, keeper, nodes }
}

/// **Two members told their own rewind each, so nobody has told both.** The receiver read M's store, and then P's, before
/// the two had heard of each other ([`two_members_that_each_told_their_own_rewind`]). Once they have, what it read last may
/// lack what M holds. CLAIMS: [`is_told_once`] on M; then [`nothing_more_is_told`] on P, which has taken what M holds.
#[tokio::test]
async fn a_receiver_told_of_two_rewinds_by_two_members_is_told_once_more_when_they_have_met() {
    let leg = "each told its own";
    let world = two_members_that_each_told_their_own_rewind("each_own", leg).await;
    let EachToldItsOwn { m, p, keeper, nodes, .. } = &world;
    is_told_once(m, keeper, leg, 6, nodes).await;
    replicate(p, m);
    nothing_more_is_told(p, keeper, leg, "on the other member").await;
}

/// **The same while a drop holds the notice back.** After [`two_members_that_each_told_their_own_rewind`], Q takes
/// everything M holds and writes document 20 twice. M takes `shop.orders` from Q by a page, so it holds the second write
/// above its cap and not the first. M drops `shop.orders`: the drop is owed, and waits for the write that M holds. M passes
/// with its heartbeat due, first until P's document is out of the way, and then once more. Then M takes Q's entries.
///
/// PREMISE: M holds Q's second write above its cap. CLAIMS (setup read): nothing is told in these passes, and the last one
/// sends nothing and writes M's record.
/// CLAIMS: (`leg`, the record) the record does not say that the receiver was told of both rewinds; (`leg`, told once) with
/// Q's entries M tells ONE `invalidate`, the drop's; [`nothing_more_is_told`].
#[tokio::test]
async fn a_heartbeat_under_a_held_drop_does_not_record_two_rewinds_as_told_that_two_members_told() {
    let (leg, id) = ("each told its own, under a held drop", "each_own_held");
    let world = two_members_that_each_told_their_own_rewind(id, leg).await;
    let EachToldItsOwn { m, p, keeper, nodes, .. } = &world;
    let dir = tempfile::tempdir().unwrap();
    let q = state_for(&dir);
    replicate(&q, m);
    drop_world_insert(&q, 20);
    later();
    let on_q = q.engine.get_collection("shop", "orders").unwrap();
    let twenty = kimmy_core::DocId::Int64(20);
    q.engine.replace(&on_q, &twenty, doc! { "_id": 20_i64, "v": "second" }, false).unwrap();
    let second = own_entries(&q.engine)
        .into_iter()
        .rfind(|e| e.doc_id == Some(twenty.clone()))
        .expect("premise: the second write is logged")
        .stamp;
    by_pages(&m.engine, &q.engine, orders_id());
    assert!(
        m.engine.oplog_entry(&second).unwrap().is_some()
            && m.engine.witnessed_vector().unwrap().get(second.origin()) < second.hlc,
        "premise ({leg}): M holds Q's second write above its cap"
    );
    later();
    let dropped = drop_orders(m);
    assert!(dropped.hlc > second.hlc, "premise ({leg}): the drop is above Q's write");

    let progress = m.engine.get_collection("__kimmy", dispatch::PROGRESS_COLLECTION).unwrap();
    let own = kimmy_core::DocId::String(format!("{id}:{}", m.engine.node_id()));
    let (from, before) = (keeper.seen().len(), invalidates_applied(keeper));
    // What M has not sent itself, P's document 5, goes ahead of the drop.
    for _ in 0..3 {
        pass_under(m, node(0xAA), every_pass_records()).await;
    }
    let record_before = m.engine.document_stamp(&progress, &own).unwrap();
    let at = keeper.seen().len();
    later();
    pass_under(m, node(0xAA), every_pass_records()).await;
    assert!(
        keeper.seen().len() == at
            && invalidates_applied(keeper) == before
            && m.engine.document_stamp(&progress, &own).unwrap() > record_before,
        "CLAIM ({leg}, setup read): nothing is told under the held drop, and the last pass sends nothing and writes M's \
         record: {}",
        what_was_sent(m, keeper, from, nodes)
    );
    let told = recorded_in(&m.engine, id, m.engine.node_id(), "markTold");
    assert!(
        [m, p].iter().any(|member| told.get(member.engine.origin()) == Hlc::ZERO),
        "CLAIM ({leg}, the record): the record does not say that the receiver was told of both rewinds, because no one \
         `invalidate` told it of both: {told:?}"
    );

    m.engine.apply_batch(&own_entries(&q.engine)).unwrap();
    for _ in 0..6 {
        fresh_pass(m, node(0xAA)).await;
    }
    assert!(
        collection_dropped_applied(keeper) == 1 && invalidates_applied(keeper) == before + 1,
        "CLAIM ({leg}, told once): the receiver is told the drop, and no other `invalidate`: {}",
        what_was_sent(m, keeper, at, nodes)
    );
    nothing_more_is_told(m, keeper, leg, "after the drop").await;
}

// -- Which rewind counts ------------------------------------------------------------------------------------------------

/// **Two rewinds of one store, and the newer one counts, whenever its document was written.** M is rewound, and the
/// receiver is told. M is rewound again, and stops. Neither rewind discards anything that the receiver was sent. N, a new
/// node, takes everything M holds, the first rewind's document among them. The documents of both rewinds are then
/// written there by hand: the second rewind's, and after it the first one's again.
///
/// PREMISE: the second origin is the newer one, and its document has the earlier stamp. CLAIMS: [`is_told_once`] on M,
/// after the first rewind, and on N.
#[tokio::test]
async fn a_member_tells_of_the_newer_of_two_rewinds_where_its_document_is_the_older_one() {
    let leg = "the documents of two rewinds";
    let world = a_receiver_before_a_rewind("rewind_order", leg, true, false).await;
    let (dir, m, keeper) = rewound_without_seven(world, leg);
    let first = m.engine.origin();
    let nodes = [("the rewound member", m.engine.node_id())];
    is_told_once(&m, &keeper, &format!("{leg}, the first rewind"), 4, &nodes).await;
    let until = a_target_now();
    drop_world_insert(&m, 8);
    let m = rewound_in_place(m, &dir, until, leg);
    let second = m.engine.origin();

    let joined = tempfile::tempdir().unwrap();
    let n = state_for(&joined);
    let nodes = [("this member", n.engine.node_id()), ("the rewound member", m.engine.node_id())];
    replicate(&n, &m);
    let second_written = write_a_rewind_by_hand(&n, second);
    later();
    let first_written = write_a_rewind_by_hand(&n, first);
    assert!(
        second.node == first.node && second > first && second_written.hlc < first_written.hlc,
        "premise ({leg}): the second origin is the newer one, and its document has the earlier stamp: {first:?} \
         {first_written:?}, {second:?} {second_written:?}"
    );
    is_told_once(&n, &keeper, leg, 5, &nodes).await;
}

/// **A member's own rewind is the one that its store knows, whatever a document says.** M is rewound, a backup of it is
/// taken before any pass, and the backup is restored with no target: the store has another epoch, and was rewound under the
/// earlier one. A document that names the new epoch as rewound is written by hand.
///
/// PREMISE: the new origin is the same node's, and newer. CLAIMS: [`is_told_once`]; (`leg`, its own rewind) M's record says
/// that the receiver was told of the store's own rewind.
#[tokio::test]
async fn a_document_of_another_epoch_does_not_hide_the_rewind_of_the_members_own_store() {
    let (leg, id) = ("its own rewind", "rewind_own");
    let world = a_receiver_before_a_rewind(id, leg, false, true).await;
    let (_dir, m, keeper) = rewound_without_seven(world, leg);
    let rewound = m.engine.origin();
    later();
    let mut backup = Vec::new();
    m.engine.backup_to(&mut backup, WalkScope::Request).unwrap();
    drop(m);

    let dir = tempfile::tempdir().unwrap();
    drop(restored_engine(&backup, &dir));
    let m = state_for(&dir);
    let newer = m.engine.origin();
    assert!(
        newer.node == rewound.node && newer > rewound,
        "premise ({leg}): the restored store has the same node and a newer epoch: {rewound:?}, {newer:?}"
    );
    the_node_starts(&m);
    write_a_rewind_by_hand(&m, newer);
    let nodes = [("this member", m.engine.node_id())];
    is_told_once(&m, &keeper, leg, 4, &nodes).await;
    let told = recorded_in(&m.engine, id, m.engine.node_id(), "markTold");
    assert!(
        told.get(rewound) > Hlc::ZERO,
        "CLAIM ({leg}, its own rewind): the record says that the receiver was told of {rewound}: {told:?}"
    );
}

// -- The document cannot be written -------------------------------------------------------------------------------------

/// **A rewind that the other members cannot hear of is not told.** The world is [`a_receiver_before_a_rewind`]'s for a
/// receiver with no token and document 7 shown, and after the rewind a second webhook is registered. A validator on the
/// progress collection asks for a field that every progress record has and the rewind's document has not, so that document
/// alone is refused. M starts, and document 4 is written.
///
/// CLAIMS: (`leg`, nothing is sent) a pass sends neither receiver anything; (`leg`, the log) it writes ONE `WARN` line that
/// names the cause, and not one for each webhook. Then the validator is taken away, and [`is_told_once`]; (`leg`, written)
/// the store holds the rewind's document.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_pass_that_cannot_write_the_rewind_sends_nothing_and_the_next_one_tells_the_receiver() {
    logs();
    let (leg, id) = ("the write fails", "rewind_unwritten");
    let world = a_receiver_before_a_rewind(id, leg, false, true).await;
    let (_dir, m, keeper) = rewound_without_seven(world, leg);
    let other = tokenless_receiver(&m, "rewind_unwritten_too", &[]).await;
    let nodes = [("this member", m.engine.node_id())];
    let spec = kimmy_core::ValidatorSpec {
        schema: doc! { "required": ["delivered"] },
        action: Default::default(),
        level: Default::default(),
    };
    m.engine.set_validator("__kimmy", dispatch::PROGRESS_COLLECTION, Some(spec)).unwrap();
    // The start is refused too, where it writes.
    let _ = dispatch::write_the_rewind(&m);
    insert(&m, 4);
    let at = keeper.seen().len();
    fresh_pass(&m, node(0xAA)).await;
    assert!(
        keeper.seen().len() == at && other.seen().is_empty(),
        "CLAIM ({leg}, nothing is sent): a pass that cannot write the rewind's document sends nothing: {} The other \
         receiver: {:?}",
        what_was_sent(&m, &keeper, at, &nodes),
        id_world_summary(&other, 0)
    );
    let text = String::from_utf8_lossy(&logs().0.lock().unwrap()).into_owned();
    let warned: Vec<&str> = text
        .lines()
        .filter(|line| {
            line.contains(" WARN ") && line.contains("validator") && line.contains("delivered")
        })
        .collect();
    assert_eq!(
        warned.len(),
        1,
        "CLAIM ({leg}, the log): one warning names the cause, and not one for each webhook: {warned:?}"
    );
    m.engine.set_validator("__kimmy", dispatch::PROGRESS_COLLECTION, None).unwrap();
    is_told_once(&m, &keeper, leg, 5, &nodes).await;
    assert_eq!(
        rewinds_written(&m.engine),
        vec![id_of_the_rewind(m.engine.origin())],
        "CLAIM ({leg}, written): the next pass has written the document"
    );
}

// -- The removal time of a swapped name's buried identity -------------------------------------------------------------------------
//
// A swapped name's identity is buried by the register: at a binding (a stage becomes the name's physical) or at a drop. Its removal time
// T is the newest time the identity's life ended, its burial or a later drop of the name (`removal_floor_at`), a finite stamp. A T that
// stopped at the burial would never be above what a receiver was told, and a later drop would never be told.

/// A stage of `shop.orders` and a binding of the name to it, both made on `state`, with the binding stamped strictly above the
/// stage's via HLC advancement. The binding buries the identity. Answers (the stage's entry, the binding's).
fn swap_orders(state: &kimmy_api::SharedState) -> (kimmy_core::OplogEntry, kimmy_core::OplogEntry) {
    use kimmy_core::{CollectionBind, MergePolicy, OpKind, OplogEntry, Stamp};
    let physical = "orders.__stg.a1";
    let deadline = Hlc::new(kimmy_storage::physical_now_ms() + 600_000, 0);
    let stage =
        state.engine.create_stage("shop", physical, MergePolicy::Document, deadline).unwrap();
    let stage_entry = own_entries(&state.engine)
        .into_iter()
        .find(|e| e.kind == OpKind::CreateCollection && e.collection == stage.id)
        .expect("CLAIM (setup read): the stage's creation is logged");
    let stamp = Stamp::new(
        stage_entry.stamp.hlc.successor(),
        stage_entry.stamp.node,
        stage_entry.stamp.epoch,
    );
    let body =
        CollectionBind { db: "shop".into(), name: "orders".into(), physical: physical.into() };
    let bind = OplogEntry {
        stamp,
        kind: OpKind::BindCollection,
        collection: orders_id(),
        doc_id: None,
        body: Some(bson::serialize_to_vec(&body).unwrap()),
        meta: None,
    };
    state.engine.apply_batch(std::slice::from_ref(&bind)).unwrap();
    state.engine.advance_clock_past(&bind.stamp);
    (stage_entry, bind)
}

/// The drop entry of the name that `state` made last.
fn the_last_drop_of_orders(state: &kimmy_api::SharedState) -> kimmy_core::OplogEntry {
    own_entries(&state.engine)
        .into_iter()
        .filter(|e| e.kind == kimmy_core::OpKind::DropCollection && e.collection == orders_id())
        .max_by_key(|e| e.stamp)
        .expect("CLAIM (setup read): the member logged a drop of the name")
}

/// R3 (2): a receiver told of the first drop of a swapped name is told of its later drop. The identity is buried by the binding (at 150); a
/// keeping subscription is registered; the name is dropped (T, 200) and the receiver is told ONE `invalidate` at the drop's time, not at the
/// burial's; the name is made again and dropped once more (300): ONE more, at the later drop's time. T is the newest time the identity's
/// life ended, its burial or a later drop of the name: a T read from the burial alone stays at 150, tells the first drop at the burial's time
/// and tells the second never (it is not above what the receiver was told).
#[tokio::test]
async fn a_receiver_told_of_a_swapped_names_drop_is_told_of_its_later_drop() {
    let leg = "R3 (2)";
    let dir = tempfile::tempdir().unwrap();
    let state = state_for(&dir);
    document_orders(&state);
    later();
    let (_stage, bind) = swap_orders(&state);
    later();
    let (keeper, _id) = order_world_registered_through_the_api(&state, true).await;
    for _ in 0..2 {
        fresh_pass(&state, node(0xAA)).await;
    }
    assert!(
        invalidates(&keeper).is_empty(),
        "premise ({leg}): nothing is told while the name is served"
    );
    later();
    assert!(
        state.engine.drop_collection("shop", "orders").unwrap(),
        "setup ({leg}): the name is dropped"
    );
    state.engine.finish_purges_now().unwrap();
    let first = the_last_drop_of_orders(&state);
    assert!(first.stamp.hlc > bind.stamp.hlc, "premise ({leg}): the drop is above the burial");
    assert_eq!(
        state.engine.removal_time("shop", "orders").unwrap(),
        kimmy_storage::RemovalTime::Complete(first.stamp.hlc),
        "premise ({leg}): T is the drop's time, above the burial's"
    );
    for _ in 0..3 {
        fresh_pass(&state, node(0xAA)).await;
    }
    let told = invalidates(&keeper);
    assert_eq!(
        told.len(),
        1,
        "CLAIM ({leg}, 1): ONE `invalidate` for the first drop: {:?}",
        order_world_requests(&keeper)
    );
    assert_eq!(told[0]["reason"], "CollectionDropped", "CLAIM ({leg}, 1): {}", told[0]);
    assert_eq!(
        told[0]["clusterTime"].as_str(),
        Some(first.stamp.hlc.to_string().as_str()),
        "CLAIM ({leg}, 1): told at the drop's time, not the burial's: {}",
        told[0]
    );
    later();
    document_orders(&state);
    later();
    assert!(
        state.engine.drop_collection("shop", "orders").unwrap(),
        "setup ({leg}): the name made again is dropped"
    );
    state.engine.finish_purges_now().unwrap();
    let second = the_last_drop_of_orders(&state);
    assert!(
        second.stamp.hlc > first.stamp.hlc,
        "premise ({leg}): the second drop is above the first"
    );
    for _ in 0..3 {
        fresh_pass(&state, node(0xAA)).await;
    }
    let told = invalidates(&keeper);
    assert_eq!(
        told.len(),
        2,
        "CLAIM ({leg}, 2): ONE more, for the later drop: {:?}",
        order_world_requests(&keeper)
    );
    assert_eq!(
        told[1]["clusterTime"].as_str(),
        Some(second.stamp.hlc.to_string().as_str()),
        "CLAIM ({leg}, 2): told at the later drop's time: {}",
        told[1]
    );
}

/// R3 (3): a subscription registered AFTER the drop of a swapped name (and the name made again, which registration needs) takes the drop's
/// time as its baseline, as it did at f87131ba: it was registered after the removal and is told of nothing.
#[tokio::test]
async fn a_registration_after_the_drop_of_a_swapped_name_takes_the_drops_time_as_its_baseline() {
    let leg = "R3 (3)";
    let dir = tempfile::tempdir().unwrap();
    let state = state_for(&dir);
    document_orders(&state);
    later();
    let (_stage, bind) = swap_orders(&state);
    later();
    assert!(
        state.engine.drop_collection("shop", "orders").unwrap(),
        "setup ({leg}): the name is dropped"
    );
    state.engine.finish_purges_now().unwrap();
    let drop = the_last_drop_of_orders(&state);
    assert!(drop.stamp.hlc > bind.stamp.hlc, "premise ({leg}): the drop is above the burial");
    later();
    document_orders(&state);
    later();
    let (keeper, id) = order_world_registered_through_the_api(&state, false).await;
    assert_eq!(
        ended_through_of_the_receiver(&state, &id, &keeper, false),
        Some(drop.stamp.hlc),
        "CLAIM ({leg}): the baseline is the drop's time, not the burial's"
    );
    for _ in 0..2 {
        fresh_pass(&state, node(0xAA)).await;
    }
    assert!(
        invalidates_sent(&keeper).is_empty(),
        "CLAIM ({leg}): a removal the subscription was registered after is not told: {:?}",
        order_world_requests(&keeper)
    );
}

/// Ordinary peer-window replication from `from` into `to` until `to` has witnessed everything `from` serves.
fn sync_windows(to: &kimmy_api::SharedState, from: &kimmy_api::SharedState) {
    for _ in 0..16 {
        let theirs = from.engine.version_vector().unwrap();
        let mine = to.engine.witnessed_vector().unwrap();
        let Some(start) = mine.behind(&theirs) else {
            return;
        };
        let window = from
            .engine
            .entries_for_peer_marked(start, 1024, Some(&mine), &[], WalkScope::Background)
            .unwrap();
        let mut outcome = kimmy_storage::SyncOutcome::default();
        to.engine
            .apply_peer_window_into(
                &theirs,
                Some(&mine),
                &window.entries,
                kimmy_storage::PeerWindow {
                    scanned_to: window.scanned_to,
                    exhausted: window.exhausted,
                    passed_through: None,
                    asked_partial: false,
                },
                &mut outcome,
            )
            .unwrap();
        to.engine.finish_purges_now().unwrap();
    }
    let theirs = from.engine.version_vector().unwrap();
    let mine = to.engine.witnessed_vector().unwrap();
    assert!(
        mine.behind(&theirs).is_none(),
        "premise: peer-window sync converged: mine={mine:?}, theirs={theirs:?}"
    );
}

/// Create a stage of `shop.orders` named `physical` on `state` and return its creation entry.
fn create_stage_of_orders(
    state: &kimmy_api::SharedState,
    physical: &str,
) -> kimmy_core::OplogEntry {
    use kimmy_core::{MergePolicy, OpKind};
    let deadline = Hlc::new(kimmy_storage::physical_now_ms() + 600_000, 0);
    let stage =
        state.engine.create_stage("shop", physical, MergePolicy::Document, deadline).unwrap();
    own_entries(&state.engine)
        .into_iter()
        .find(|e| e.kind == OpKind::CreateCollection && e.collection == stage.id)
        .expect("premise: the stage's creation is logged")
}

/// Bind `shop.orders` to `physical` on `state` (its creator) strictly above `stage_entry` (and optional `floor`) via HLC
/// advancement, applied in a window so the binding takes effect in position and replicates as an ordinary entry.
fn bind_stage_of_orders(
    state: &kimmy_api::SharedState,
    physical: &str,
    stage_entry: &kimmy_core::OplogEntry,
    floor: Option<Hlc>,
) -> kimmy_core::OplogEntry {
    use kimmy_core::{CollectionBind, OpKind, OplogEntry, Stamp, VersionVector};
    let above = floor.map_or(stage_entry.stamp.hlc, |f| stage_entry.stamp.hlc.max(f));
    let stamp = Stamp::new(above.successor(), stage_entry.stamp.node, stage_entry.stamp.epoch);
    let body =
        CollectionBind { db: "shop".into(), name: "orders".into(), physical: physical.into() };
    let bind = OplogEntry {
        stamp,
        kind: OpKind::BindCollection,
        collection: orders_id(),
        doc_id: None,
        body: Some(bson::serialize_to_vec(&body).unwrap()),
        meta: None,
    };
    let mut theirs = VersionVector::default();
    theirs.observe(bind.stamp);
    let mine = state.engine.witnessed_vector().unwrap();
    let mut outcome = kimmy_storage::SyncOutcome::default();
    state
        .engine
        .apply_peer_window_into(
            &theirs,
            Some(&mine),
            std::slice::from_ref(&bind),
            kimmy_storage::PeerWindow {
                scanned_to: bind.stamp.hlc,
                exhausted: true,
                passed_through: None,
                asked_partial: false,
            },
            &mut outcome,
        )
        .unwrap();
    state.engine.advance_clock_past(&bind.stamp);
    state.engine.finish_purges_now().unwrap();
    bind
}

/// End-to-end webhook swap convergence: a swapped name's binding at `t_high` is told to a keeping receiver as
/// `CollectionReplaced`, then an earlier concurrent binding at `t_low < t_high` arrives via ordinary peer-window
/// replication. Both members converge on the winning visible bind (`t_high`), never regressing `removal_time` to
/// `t_low`.
///
/// CLAIMS:
/// 1. The receiver is told ONE `CollectionReplaced` at `t_high`, and after syncing both bindings both members converge
///    to `removal_time == Complete(t_high)`.
/// 2. Over several dispatch rounds on both members (both before and after a `StateApplied` read-again), there is no
///    repeated `invalidate` and no read-again loop.
/// 3. Writes to a live collection (`shop.items`) in the meantime are delivered.
/// 4. A later drop above `t_high` is told as ONE `CollectionDropped` at its own time.
#[tokio::test]
async fn an_earlier_concurrent_binding_arriving_after_a_replacement_was_told_tells_nothing_again_and_a_later_drop_is_told_once()
 {
    let leg = "concurrent swap convergence";
    let (da, db, dc) =
        (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let (a, b, c) = (state_for(&da), state_for(&db), state_for(&dc));
    document_orders(&a);
    insert(&a, 1);
    insert_in(&a, "items", 1);
    let keeper = keeping_receiver(&a, "wh_lowered_t_orders", &[]).await;
    let items = order_world_receiver_on(&a, "wh_lowered_t_items", "items", true).await;
    fresh_pass(&a, node(0xAA)).await;
    assert!(
        keeper.applied_ids() == vec!["1".to_string()]
            && items.applied_ids() == vec!["1".to_string()]
            && invalidates(&keeper).is_empty()
            && invalidates(&items).is_empty(),
        "premise ({leg}): initial writes delivered with no invalidate"
    );
    sync_windows(&b, &a);

    // B creates stage S1 and replicates it to A; B then binds S1 at t_low without replicating to A yet.
    later();
    let s1 = create_stage_of_orders(&b, "orders.__stg.a1");
    sync_windows(&a, &b);
    later();
    let bind_low = bind_stage_of_orders(&b, "orders.__stg.a1", &s1, None);
    let t_low = bind_low.stamp.hlc;

    // A creates stage S2 and binds S2 at t_high > t_low (having not yet seen bind_low).
    later();
    let s2 = create_stage_of_orders(&a, "orders.__stg.b2");
    let bind_high = bind_stage_of_orders(&a, "orders.__stg.b2", &s2, Some(t_low));
    let t_high = bind_high.stamp.hlc;
    assert!(t_low < t_high, "premise ({leg}): t_low ({t_low}) < t_high ({t_high})");
    assert_eq!(
        a.engine.removal_time("shop", "orders").unwrap(),
        kimmy_storage::RemovalTime::Complete(t_high),
        "premise ({leg}): A's removal_time starts at t_high"
    );
    assert_eq!(
        b.engine.removal_time("shop", "orders").unwrap(),
        kimmy_storage::RemovalTime::Complete(t_low),
        "premise ({leg}): B's removal_time is at t_low"
    );

    // 1. Tell the receiver at t_high.
    for _ in 0..3 {
        fresh_pass(&a, node(0xAA)).await;
    }
    let replace_invalidates = |k: &Keeper| -> Vec<Value> {
        invalidates(k).into_iter().filter(|e| e["reason"] == "CollectionReplaced").collect()
    };
    let drop_invalidates = |k: &Keeper| -> Vec<Value> {
        invalidates(k).into_iter().filter(|e| e["reason"] == "CollectionDropped").collect()
    };
    let told = replace_invalidates(&keeper);
    assert_eq!(
        told.len(),
        1,
        "CLAIM ({leg}, 1): ONE CollectionReplaced invalidate at t_high: {:?}",
        order_world_requests(&keeper)
    );
    assert_eq!(
        told[0]["clusterTime"].as_str(),
        Some(t_high.to_string().as_str()),
        "CLAIM ({leg}, 1): told at t_high: {}",
        told[0]
    );
    let token_at_high = read_token(keeper.held().as_deref().unwrap_or_default())
        .expect("premise: receiver holds a token")
        .issued
        .expect("premise: issued token");
    assert_eq!(token_at_high.ended_through, Some(t_high), "premise ({leg}): token records t_high");
    assert!(!token_at_high.drop_again, "premise ({leg}): drop_again is clear");

    // 2. Ordinary replication brings bind_low to A and S2/bind_high + progress to B: both members
    // converge on the winning bind at t_high without regressing to t_low.
    sync_windows(&a, &b);
    sync_windows(&b, &a);
    assert_eq!(
        a.engine.removal_time("shop", "orders").unwrap(),
        kimmy_storage::RemovalTime::Complete(t_high),
        "CLAIM ({leg}, 1): A's removal_time stays at winning bind t_high"
    );
    assert_eq!(
        b.engine.removal_time("shop", "orders").unwrap(),
        kimmy_storage::RemovalTime::Complete(t_high),
        "CLAIM ({leg}, 1): B's removal_time advances to winning bind t_high"
    );

    // 3a. Several dispatch rounds on both members: no repeated invalidate and no read-again loop.
    let seen_before_rounds = keeper.seen().len();
    for _ in 0..4 {
        fresh_pass(&a, node(0xAA)).await;
    }
    sync_windows(&b, &a);
    for _ in 0..4 {
        fresh_pass(&b, node(0xBB)).await;
    }
    sync_windows(&a, &b);
    for _ in 0..2 {
        fresh_pass(&a, node(0xAA)).await;
    }
    assert_eq!(
        keeper.seen().len(),
        seen_before_rounds,
        "CLAIM ({leg}, 2): no repeated invalidate or read-again loop over dispatch rounds: {:?}",
        order_world_requests(&keeper)
    );
    assert_eq!(
        invalidates_sent(&keeper).len(),
        1,
        "CLAIM ({leg}, 2): still only the one invalidate: {:?}",
        order_world_requests(&keeper)
    );

    // 3c. Meanwhile, a write to a live collection is delivered with no invalidate.
    later();
    insert_in(&a, "items", 2);
    sync_windows(&b, &a);
    fresh_pass(&a, node(0xAA)).await;
    sync_windows(&b, &a);
    fresh_pass(&b, node(0xBB)).await;
    assert_eq!(
        items.applied_ids(),
        vec!["1".to_string(), "2".to_string()],
        "CLAIM ({leg}, 3): live collection write delivered after concurrent bind convergence: {:?}",
        order_world_requests(&items)
    );
    assert!(
        invalidates_sent(&items).is_empty(),
        "CLAIM ({leg}, 3): live collection received no invalidate: {:?}",
        order_world_requests(&items)
    );
    assert_eq!(
        keeper.seen().len(),
        seen_before_rounds,
        "CLAIM ({leg}, 2): orders subscription stayed quiet during live write delivery"
    );

    // 3a'. A snapshot page of an unrelated field collection advances state_held, triggering one StateApplied read-again.
    // Over several further rounds on both members, it must not loop or re-tell.
    let notes = c
        .engine
        .create_collection_with_policy("shop", "notes", kimmy_core::MergePolicy::Field, None)
        .unwrap();
    c.engine.insert(&notes, doc! { "_id": 1_i64, "n": 1_i64 }).unwrap();
    let notes_written = own_entries(&c.engine)
        .into_iter()
        .filter(|e| e.collection == notes.id && e.kind == kimmy_core::OpKind::Insert)
        .map(|e| e.stamp)
        .max()
        .expect("premise: notes write logged");
    by_pages(&a.engine, &c.engine, notes.id);
    by_pages(&b.engine, &c.engine, notes.id);
    assert!(
        a.engine.state_held().unwrap().get(notes_written.origin()) >= notes_written.hlc,
        "premise ({leg}): A holds C's write as state, from the page"
    );
    fresh_pass(&a, node(0xAA)).await;
    let token_after_page = read_token(keeper.held().as_deref().unwrap_or_default())
        .expect("premise: receiver holds a token after read-again")
        .issued
        .expect("premise: issued token");
    assert_eq!(
        token_after_page.ended_through,
        Some(t_high),
        "premise ({leg}): read-again keeps told = t_high"
    );
    assert!(
        !token_after_page.drop_again,
        "premise ({leg}): drop_again stays clear when both members hold t_high"
    );
    let seen_after_read_again = keeper.seen().len();
    let invs_after_read_again = invalidates_sent(&keeper).len();
    assert_eq!(
        invs_after_read_again, 2,
        "premise ({leg}): one CollectionReplaced + one StateApplied"
    );
    sync_windows(&b, &a);
    for _ in 0..4 {
        fresh_pass(&a, node(0xAA)).await;
    }
    sync_windows(&b, &a);
    for _ in 0..4 {
        fresh_pass(&b, node(0xBB)).await;
    }
    sync_windows(&a, &b);
    assert_eq!(
        keeper.seen().len(),
        seen_after_read_again,
        "CLAIM ({leg}, 2): no loop or re-tell over subsequent rounds: {:?}",
        order_world_requests(&keeper)
    );
    assert_eq!(
        invalidates_sent(&keeper).len(),
        invs_after_read_again,
        "CLAIM ({leg}, 2): no additional invalidate after StateApplied: {:?}",
        order_world_requests(&keeper)
    );

    // Another live write is still delivered.
    later();
    insert_in(&a, "items", 3);
    sync_windows(&b, &a);
    fresh_pass(&a, node(0xAA)).await;
    let items_docs: Vec<String> = applied_events(&items)
        .into_iter()
        .filter(|e| e["operationType"] != "invalidate")
        .map(|e| e["documentKey"]["_id"].to_string())
        .collect();
    assert_eq!(
        items_docs,
        vec!["1".to_string(), "2".to_string(), "3".to_string()],
        "CLAIM ({leg}, 3): live collection write delivered: {:?}",
        order_world_requests(&items)
    );

    // 3b. A later drop above t_high is told exactly once as CollectionDropped, at its own time.
    later();
    assert!(
        a.engine.drop_collection("shop", "orders").unwrap(),
        "setup ({leg}): later drop of shop.orders"
    );
    a.engine.finish_purges_now().unwrap();
    sync_windows(&b, &a);
    let t_later = the_last_drop_of_orders(&a).stamp.hlc;
    assert!(t_later > t_high, "premise ({leg}): later drop ({t_later}) > t_high ({t_high})");
    assert_eq!(
        a.engine.removal_time("shop", "orders").unwrap(),
        kimmy_storage::RemovalTime::Complete(t_later),
        "premise ({leg}): A's removal_time rose to t_later"
    );
    assert_eq!(
        b.engine.removal_time("shop", "orders").unwrap(),
        kimmy_storage::RemovalTime::Complete(t_later),
        "premise ({leg}): B's removal_time rose to t_later"
    );
    for _ in 0..3 {
        fresh_pass(&a, node(0xAA)).await;
    }
    sync_windows(&b, &a);
    for _ in 0..3 {
        fresh_pass(&b, node(0xBB)).await;
    }
    let dropped = drop_invalidates(&keeper);
    assert_eq!(
        dropped.len(),
        1,
        "CLAIM ({leg}, 4): later drop above t_high told exactly once as CollectionDropped: {:?}",
        order_world_requests(&keeper)
    );
    assert_eq!(
        dropped[0]["clusterTime"].as_str(),
        Some(t_later.to_string().as_str()),
        "CLAIM ({leg}, 4): later drop told at t_later: {}",
        dropped[0]
    );
    let token_at_later = read_token(keeper.held().as_deref().unwrap_or_default())
        .expect("premise: receiver holds a token after later drop")
        .issued
        .expect("premise: issued token");
    assert_eq!(
        token_at_later.ended_through,
        Some(t_later),
        "CLAIM ({leg}, 4): token ended_through advanced to t_later"
    );
    assert!(!token_at_later.drop_again, "CLAIM ({leg}, 4): drop_again stays clear");
}

/// A first delivery behind more than one window of writes the subscription does not take rewrites its own record (the
/// registration's seed) with the coverage of what it scanned. That rewrite keeps the baseline: the receiver is told of no
/// drop from before it registered, though the quiet passes wrote the record again.
#[tokio::test]
async fn a_first_delivery_behind_a_long_run_after_a_drop_and_a_remake_is_told_of_no_drop_before_it_registered()
 {
    let dir = tempfile::tempdir().unwrap();
    let state = state_for(&dir);
    document_orders(&state);
    insert(&state, 1);
    later();
    drop_orders(&state);
    later();
    document_orders(&state);
    let (keeper, _id) = order_world_registered_through_the_api(&state, true).await;
    state.engine.create_collection("shop", "elsewhere").unwrap();
    let elsewhere = state.engine.get_collection("shop", "elsewhere").unwrap();
    for i in 0..600i64 {
        state.engine.insert(&elsewhere, doc! { "_id": i }).unwrap();
    }
    for _ in 0..4 {
        fresh_pass(&state, node(0xAA)).await;
    }
    later();
    insert(&state, 2);
    for _ in 0..3 {
        fresh_pass(&state, node(0xAA)).await;
    }
    assert!(
        invalidates_sent(&keeper).is_empty(),
        "nothing is sent for the drop: {:?}",
        order_world_requests(&keeper)
    );
    assert!(
        keeper.seen().iter().any(|s| s.status == 200 && ids_in(s) == vec!["2".to_string()]),
        "control: 2 is delivered: {:?}",
        order_world_requests(&keeper)
    );
}

/// Apply `entries` to `state` as one exhausted window, as a peer's window that carries only them would.
fn window_into(state: &kimmy_api::SharedState, entries: &[kimmy_core::OplogEntry]) {
    use kimmy_core::VersionVector;
    let mut theirs = VersionVector::default();
    for entry in entries {
        theirs.observe(entry.stamp);
    }
    let mine = state.engine.witnessed_vector().unwrap();
    let mut outcome = kimmy_storage::SyncOutcome::default();
    state
        .engine
        .apply_peer_window_into(
            &theirs,
            Some(&mine),
            entries,
            kimmy_storage::PeerWindow {
                scanned_to: entries.last().map_or(Hlc::ZERO, |e| e.stamp.hlc),
                exhausted: true,
                passed_through: None,
                asked_partial: false,
            },
            &mut outcome,
        )
        .unwrap();
    state.engine.finish_purges_now().unwrap();
}

/// End-to-end, on the swap path: a removal time that goes DOWN after it was told. A member holds a name's recreation (a creation
/// above a drop) before the drop it follows, and its removal time is the creation's, `t_again`; the receiver is told at it. The drop
/// at `t_drop < t_again` then arrives and the time is the drop's: below what was told. The member is behind the told removal, so the
/// read-again it builds says "tell the drop again" (`drop_again`), and none of it loops.
///
/// CLAIMS:
/// 1. The receiver is told ONE `CollectionDropped` at `t_again`, and when the drop arrives the member's removal time is
///    `t_drop`, below it.
/// 2. Over several dispatch rounds, before and after a `StateApplied` read-again built while the time is below what was told,
///    there is no repeated `invalidate` and no loop, and the token that read-again hands on says `drop_again`.
/// 3. A write to the recreated name in the meantime is delivered.
/// 4. A later drop above `t_again` is told once, at its own time, and clears `drop_again`.
#[tokio::test]
async fn a_drop_arriving_after_the_recreation_it_precedes_lowers_the_time_told_and_loops_nothing() {
    let leg = "drop below a told recreation";
    let (da, db, dc) =
        (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let (a, b, c) = (state_for(&da), state_for(&db), state_for(&dc));
    document_orders(&a);
    insert(&a, 1);
    let keeper = keeping_receiver(&a, "wh_drop_below_told", &[]).await;
    fresh_pass(&a, node(0xAA)).await;
    sync_windows(&b, &a);
    sync_windows(&c, &a);
    later();
    let stage = create_stage_of_orders(&b, "orders.__stg.l1");
    sync_windows(&a, &b);
    sync_windows(&c, &b);
    later();
    let bind = bind_stage_of_orders(&b, "orders.__stg.l1", &stage, None);
    sync_windows(&a, &b);
    sync_windows(&c, &b);
    assert_eq!(
        a.engine.resolve("shop", "orders").unwrap().physical,
        "orders.__stg.l1",
        "premise ({leg}): A holds the flip"
    );

    // B drops the name, C learns of the drop and makes the name again; A is handed only the recreation.
    later();
    assert!(b.engine.drop_collection("shop", "orders").unwrap(), "setup ({leg}): the drop");
    b.engine.finish_purges_now().unwrap();
    let drop = the_last_drop_of_orders(&b);
    let t_drop = drop.stamp.hlc;
    assert!(t_drop > bind.stamp.hlc, "premise ({leg}): the drop is above the bind");
    sync_windows(&c, &b);
    later();
    c.engine.create_collection("shop", "orders").expect("the name is made again");
    let again = own_entries(&c.engine)
        .into_iter()
        .filter(|e| e.kind == kimmy_core::OpKind::CreateCollection && e.stamp > drop.stamp)
        .max_by_key(|e| e.stamp)
        .expect("premise: the recreation is logged");
    let t_again = again.stamp.hlc;
    window_into(&a, std::slice::from_ref(&again));
    assert_eq!(
        a.engine.removal_time("shop", "orders").unwrap(),
        kimmy_storage::RemovalTime::Complete(t_again),
        "premise ({leg}): A's removal time is the recreation's, `t_again`"
    );

    // 1. The receiver is told at `t_again`.
    for _ in 0..3 {
        fresh_pass(&a, node(0xAA)).await;
    }
    let dropped = |k: &Keeper| -> Vec<Value> {
        invalidates(k).into_iter().filter(|e| e["reason"] == "CollectionDropped").collect()
    };
    let told = dropped(&keeper);
    assert_eq!(
        told.len(),
        1,
        "CLAIM ({leg}, 1): ONE CollectionDropped at t_again: {:?}",
        order_world_requests(&keeper)
    );
    assert_eq!(told[0]["clusterTime"].as_str(), Some(t_again.to_string().as_str()));
    let at_again = read_token(keeper.held().as_deref().unwrap_or_default())
        .expect("premise: the receiver holds a token")
        .issued
        .expect("premise: an issued token");
    assert_eq!(at_again.ended_through, Some(t_again), "premise ({leg}): the token records t_again");
    assert!(!at_again.drop_again, "premise ({leg}): drop_again is clear");

    // The drop arrives: the removal time is below what was told.
    window_into(&a, std::slice::from_ref(&drop));
    assert_eq!(
        a.engine.removal_time("shop", "orders").unwrap(),
        kimmy_storage::RemovalTime::Complete(t_drop),
        "CLAIM ({leg}, 1): A's removal time is the drop's, below the time told"
    );
    let seen = keeper.seen().len();
    for _ in 0..4 {
        fresh_pass(&a, node(0xAA)).await;
    }
    assert_eq!(
        keeper.seen().len(),
        seen,
        "CLAIM ({leg}, 2): nothing is sent again below the time told: {:?}",
        order_world_requests(&keeper)
    );

    // 2. A read-again built while the time is below what was told carries `drop_again`.
    let notes = c
        .engine
        .create_collection_with_policy("shop", "notes", kimmy_core::MergePolicy::Field, None)
        .unwrap();
    c.engine.insert(&notes, doc! { "_id": 1_i64, "n": 1_i64 }).unwrap();
    by_pages(&a.engine, &c.engine, notes.id);
    fresh_pass(&a, node(0xAA)).await;
    let after_page = read_token(keeper.held().as_deref().unwrap_or_default())
        .expect("premise: the receiver holds a token after the read-again")
        .issued
        .expect("premise: an issued token");
    assert_eq!(
        after_page.ended_through,
        Some(t_again),
        "CLAIM ({leg}, 2): the read-again keeps what was told"
    );
    assert!(
        after_page.drop_again,
        "CLAIM ({leg}, 2): a read-again built below the time told says to tell the drop again"
    );
    let (seen, sent) = (keeper.seen().len(), invalidates_sent(&keeper).len());
    assert_eq!(
        sent, 2,
        "premise ({leg}): the recreation's `CollectionDropped` and the `StateApplied`"
    );
    for _ in 0..4 {
        fresh_pass(&a, node(0xAA)).await;
    }
    assert_eq!(
        (keeper.seen().len(), invalidates_sent(&keeper).len()),
        (seen, sent),
        "CLAIM ({leg}, 2): `drop_again` below the time told does not loop or tell again: {:?}",
        order_world_requests(&keeper)
    );

    // 3. A write to the recreated name is delivered.
    later();
    let served = a.engine.resolve("shop", "orders").expect("premise: the name answers").meta;
    a.engine.insert(&served, doc! { "_id": 2_i64, "v": 2_i64 }).unwrap();
    fresh_pass(&a, node(0xAA)).await;
    assert!(
        applied_events(&keeper).iter().any(|e| e["documentKey"]["_id"] == 2),
        "CLAIM ({leg}, 3): the write to the recreated name is delivered: {:?}",
        order_world_requests(&keeper)
    );

    // 4. A later drop above `t_again` is told once, at its own time, and clears `drop_again`.
    later();
    assert!(a.engine.drop_collection("shop", "orders").unwrap(), "setup ({leg}): the later drop");
    a.engine.finish_purges_now().unwrap();
    let t_later = the_last_drop_of_orders(&a).stamp.hlc;
    assert!(t_later > t_again, "premise ({leg}): the later drop is above t_again");
    for _ in 0..3 {
        fresh_pass(&a, node(0xAA)).await;
    }
    let told = dropped(&keeper);
    assert_eq!(
        told.len(),
        2,
        "CLAIM ({leg}, 4): the later drop is told once more: {:?}",
        order_world_requests(&keeper)
    );
    assert_eq!(told[1]["clusterTime"].as_str(), Some(t_later.to_string().as_str()));
    let at_later = read_token(keeper.held().as_deref().unwrap_or_default())
        .expect("premise: the receiver holds a token after the later drop")
        .issued
        .expect("premise: an issued token");
    assert_eq!(at_later.ended_through, Some(t_later), "CLAIM ({leg}, 4): told through t_later");
    assert!(
        !at_later.drop_again,
        "CLAIM ({leg}, 4): `drop_again` cleared once the time rose above what was told"
    );
}

/// The listing as a value, as the route answers it. One of short records waits for nothing.
fn list(
    state: &kimmy_api::SharedState,
    auth: &kimmy_api::state::Auth,
    db: &str,
    coll: &str,
) -> Result<serde_json::Value, kimmy_api::ApiError> {
    use futures::FutureExt;
    let text = kimmy_api::webhooks::listing(state, auth, db, coll)
        .now_or_never()
        .expect("it waited for room")?;
    Ok(serde_json::from_slice(&text).expect("the listing is JSON"))
}
