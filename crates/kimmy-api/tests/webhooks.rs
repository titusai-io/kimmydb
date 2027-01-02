//! Webhook delivery, against a receiver on a real socket.
//!
//! The point of testing it this way rather than by calling `deliver` directly:
//! a webhook is an outbound HTTP request, and everything interesting about it —
//! the signature a receiver has to verify, the headers it reads, whether the
//! egress policy lets it out at all — only exists on the wire.

use kimmy_core::Epoch;
use std::collections::BTreeSet;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use bson::doc;
use kimmy_api::dispatch;
use kimmy_api::egress::{EgressPolicy, WEBHOOKS};
use kimmy_auth::TokenIssuer;
use kimmy_storage::Engine;
use parking_lot::Mutex;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

const SECRET: &str = "an-adequately-long-test-secret-for-hs256";

/// What a delivery looked like from the receiving end.
#[derive(Clone, Debug, Default)]
struct Received {
    body: String,
    signature: String,
    timestamp: String,
    event_id: String,
}

/// The guards' read: the bodies of `seen` that hold an `invalidate` event (a NEEDLESS `EventsNotRetained`, where
/// nothing this subscription wanted was collected).
fn invalidates_in(seen: &[Received]) -> Vec<String> {
    seen.iter()
        .filter(|r| {
            serde_json::from_str::<serde_json::Value>(&r.body)
                .ok()
                .and_then(|b| b.get("events").and_then(|e| e.as_array()).cloned())
                .is_some_and(|events| events.iter().any(|e| e["operationType"] == "invalidate"))
        })
        .map(|r| r.body.clone())
        .collect()
}

/// E1: whether the registry still holds subscription `id`. No member stops a subscription, and the stopped state is
/// gone, so a stop could now only be a delete: "still registered" is what each guard pins.
fn registered(state: &kimmy_api::SharedState, id: &str) -> bool {
    state.engine.get_collection("__kimmy", "__webhooks").is_ok_and(|meta| {
        state.engine.get(&meta, &kimmy_core::DocId::String(id.to_string())).unwrap().is_some()
    })
}

/// A receiver that records what arrives and answers with `status`.
///
/// Hand-rolled rather than a framework: it has to be able to answer 500 on
/// demand, and the whole thing is thirty lines of socket handling.
async fn receiver(
    status: u16,
) -> (std::net::SocketAddr, Arc<Mutex<Vec<Received>>>, Arc<AtomicUsize>) {
    receiver_taking(status, std::time::Duration::ZERO).await
}

/// The same receiver, but it takes `delay` to answer.
///
/// What a slow endpoint looks like from the dispatcher's side, which is the
/// only way to observe whether deliveries actually overlap.
async fn receiver_taking(
    status: u16,
    delay: std::time::Duration,
) -> (std::net::SocketAddr, Arc<Mutex<Vec<Received>>>, Arc<AtomicUsize>) {
    let seen: Arc<Mutex<Vec<Received>>> = Arc::default();
    let hits = Arc::new(AtomicUsize::new(0));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();

    let recorded = Arc::clone(&seen);
    let counted = Arc::clone(&hits);
    tokio::spawn(async move {
        while let Ok((mut stream, _)) = listener.accept().await {
            let recorded = Arc::clone(&recorded);
            let counted = Arc::clone(&counted);
            tokio::spawn(async move {
                let mut raw = Vec::new();
                let mut buf = [0u8; 4096];
                let mut echo = String::new();
                // Read until the body is complete, using Content-Length.
                loop {
                    let n = match stream.read(&mut buf).await {
                        Ok(0) | Err(_) => break,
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
                            let header = |name: &str| {
                                head.lines()
                                    .find_map(|l| {
                                        let (k, v) = l.split_once(':')?;
                                        (k.trim().eq_ignore_ascii_case(name))
                                            .then(|| v.trim().to_string())
                                    })
                                    .unwrap_or_default()
                            };
                            // A keeping subscription's request carries `to`: a 2xx echoes it, as a keeping receiver
                            // that applied it does (the rows that read a document keep a token).
                            if (200..300).contains(&status)
                                && let Some(to) =
                                    serde_json::from_str::<serde_json::Value>(body).ok().and_then(
                                        |b| b.get("to").and_then(|t| t.as_str()).map(String::from),
                                    )
                            {
                                echo = format!("X-Kimmy-Token: {to}\r\n");
                            }
                            recorded.lock().push(Received {
                                body: body.to_string(),
                                signature: header("x-kimmy-signature"),
                                timestamp: header("x-kimmy-timestamp"),
                                event_id: header("x-kimmy-event-id"),
                            });
                            counted.fetch_add(1, Ordering::Relaxed);
                            break;
                        }
                    }
                }
                if !delay.is_zero() {
                    tokio::time::sleep(delay).await;
                }
                let response = format!(
                    "HTTP/1.1 {status} X\r\n{echo}Content-Length: 0\r\nConnection: close\r\n\r\n"
                );
                let _ = stream.write_all(response.as_bytes()).await;
            });
        }
    });

    (addr, seen, hits)
}

/// An engine plus API state, with an egress policy that permits the receiver.
fn state_for(dir: &tempfile::TempDir) -> kimmy_api::SharedState {
    let engine = Arc::new(Engine::open(&dir.path().join("kimmy.redb")).unwrap());
    let tokens = TokenIssuer::new(SECRET, 3600).unwrap();
    // 127.0.0.1 is refused by default -- that is the SSRF guard doing its job.
    // Allowlisting it here is exactly the escape hatch an operator would use,
    // so the test exercises that path too.
    kimmy_api::state_with_egress(
        engine,
        tokens,
        false,
        kimmy_api::RateLimits::disabled(),
        EgressPolicy::new(WEBHOOKS, vec!["127.0.0.1".into()]),
    )
    .unwrap()
}

/// Register a subscription directly, without going through HTTP.
fn register(state: &kimmy_api::SharedState, url: &str, ops: Vec<&str>) -> String {
    register_as(state, &format!("wh_test_{}", uuid::Uuid::new_v4().simple()), url, ops)
}

/// Register under a chosen id.
///
/// The dispatcher plans subscriptions in `_id` order, so a test that cares
/// which one is reached first has to choose the ids rather than take a UUID.
fn register_as(state: &kimmy_api::SharedState, id: &str, url: &str, ops: Vec<&str>) -> String {
    let meta = state
        .engine
        .create_system_collection("__kimmy", "__webhooks")
        .unwrap_or_else(|_| state.engine.get_collection("__kimmy", "__webhooks").unwrap());
    let id = id.to_string();
    state
        .engine
        .insert(
            &meta,
            doc! {
                "_id": id.clone(),
                "database": "shop",
                "collection": "orders",
                "url": url.to_string(),
                "operations": ops.iter().map(|o| o.to_string()).collect::<Vec<_>>(),
                "secret": "test-webhook-secret",
                "createdBy": "root",
                "createdMs": 1i64,
            },
        )
        .unwrap();
    id
}

/// Register a subscription whose receiver keeps a token (`receiverToken: true`). A receiver that keeps none is sent no
/// document, so a row that reads a document keeps a token.
fn register_keeping(state: &kimmy_api::SharedState, url: &str, ops: Vec<&str>) -> String {
    let meta = state
        .engine
        .create_system_collection("__kimmy", "__webhooks")
        .unwrap_or_else(|_| state.engine.get_collection("__kimmy", "__webhooks").unwrap());
    let id = format!("wh_test_{}", uuid::Uuid::new_v4().simple());
    state
        .engine
        .insert(
            &meta,
            doc! {
                "_id": id.clone(),
                "database": "shop",
                "collection": "orders",
                "url": url.to_string(),
                "operations": ops.iter().map(|o| o.to_string()).collect::<Vec<_>>(),
                "secret": "test-webhook-secret",
                "receiverToken": true,
                "createdBy": "root",
                "createdMs": 1i64,
            },
        )
        .unwrap();
    id
}

/// A registration's body decoded as the API decodes it (`routes.rs`, `JsonBody<RegisterRequest>`: serde, an unknown
/// field refused, which the API answers with a 422, `WrongShape`). A row builds its request from the body a caller
/// sends, not from the struct's fields, so it reads the same however many fields it has.
fn registration(body: serde_json::Value) -> Result<kimmy_api::webhooks::RegisterRequest, String> {
    serde_json::from_value(body).map_err(|e| e.to_string())
}

/// Register through the real path (`webhooks::register`, as the route does once the body is decoded), so the seeding
/// runs; answers the registration's reply.
async fn register_through_the_api(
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
    .expect("CLAIM: the registration is made")
}

/// This node's id. Ownership hashes node ids rather than addresses, so a test
/// that wants a stable "am I the owner" answer fixes the id (ADR-051).
fn me() -> kimmy_core::NodeId {
    kimmy_core::NodeId::from_bytes([0xAA; 16])
}

async fn pass(state: &kimmy_api::SharedState) -> dispatch::DispatchOutcome {
    let mut backoff = dispatch::Backoff::default();
    pass_with(state, &mut backoff).await
}

/// A pass that carries backoff state across calls, for the tests that need it.
async fn pass_with(
    state: &kimmy_api::SharedState,
    backoff: &mut dispatch::Backoff,
) -> dispatch::DispatchOutcome {
    pass_under(state, backoff, dispatch::Limits::default()).await
}

/// A pass under chosen limits, for the concurrency and payload-cap tests.
async fn pass_under(
    state: &kimmy_api::SharedState,
    backoff: &mut dispatch::Backoff,
    limits: dispatch::Limits,
) -> dispatch::DispatchOutcome {
    let client =
        reqwest::Client::builder().redirect(reqwest::redirect::Policy::none()).build().unwrap();
    let policy = EgressPolicy::new(WEBHOOKS, vec!["127.0.0.1".into()]);
    dispatch::dispatch_once(state, &client, &policy, me(), &BTreeSet::new(), backoff, limits).await
}

#[tokio::test]
async fn the_dispatcher_loop_delivers_without_being_driven() {
    // Every other test drives `dispatch_once` by hand, so a `run` that did
    // nothing at all passed the entire suite — found by mutation testing
    // (replace `run` with `()`). This spawns the loop the daemon spawns and
    // waits for it to deliver on its own tick.
    let dir = tempfile::tempdir().unwrap();
    let state = state_for(&dir);
    let (addr, _seen, hits) = receiver(200).await;
    register(&state, &format!("http://{addr}/hook"), vec![]);

    let coll = state.engine.create_collection("shop", "orders").unwrap();
    state.engine.insert(&coll, doc! { "_id": 1, "item": "widget" }).unwrap();

    let handle = tokio::spawn(dispatch::run(
        state.clone(),
        EgressPolicy::new(WEBHOOKS, vec!["127.0.0.1".into()]),
        me(),
        None,
        dispatch::Limits::default(),
        // Built by the caller since ADR-184: a client that will not build is a
        // startup failure, not a task that returns.
        dispatch::client(&EgressPolicy::new(WEBHOOKS, vec!["127.0.0.1".into()]))
            .expect("a delivery client for the test"),
        kimmy_task::Shutdown::new(),
    ));

    // The first pass runs before the first sleep, so this resolves fast; the
    // generous ceiling is for a loaded CI machine, not the loop's cadence.
    let mut delivered = false;
    for _ in 0..300 {
        if hits.load(Ordering::SeqCst) > 0 {
            delivered = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    handle.abort();
    assert!(delivered, "the dispatcher loop must deliver on its own");
}

/// The dispatcher loop as the daemon runs it takes the catching-up marker from the
/// state (ADR-202): with it set the loop calls no endpoint, however many passes
/// run, and when it clears the loop delivers what it held. The test above asks
/// `Owners` directly; this is the wiring.
#[tokio::test]
async fn the_dispatcher_loop_delivers_nothing_while_the_catching_up_marker_is_set() {
    let dir = tempfile::tempdir().unwrap();
    let state = state_for(&dir);
    let marker_dir = tempfile::tempdir().unwrap();
    let catch_up = kimmy_cluster::catchup::CatchUp::open(
        marker_dir.path(),
        std::time::Duration::from_secs(120),
    );
    catch_up.mark(kimmy_cluster::CatchUpReason::SeededEmpty).unwrap();
    state.set_catch_up(std::sync::Arc::clone(&catch_up));
    let (addr, _seen, hits) = receiver(200).await;
    register(&state, &format!("http://{addr}/hook"), vec![]);
    let coll = state.engine.create_collection("shop", "orders").unwrap();
    state.engine.insert(&coll, doc! { "_id": 1, "item": "widget" }).unwrap();

    let handle = tokio::spawn(dispatch::run(
        state.clone(),
        EgressPolicy::new(WEBHOOKS, vec!["127.0.0.1".into()]),
        me(),
        None,
        dispatch::Limits::default(),
        dispatch::client(&EgressPolicy::new(WEBHOOKS, vec!["127.0.0.1".into()]))
            .expect("a delivery client for the test"),
        kimmy_task::Shutdown::new(),
    ));

    tokio::time::sleep(std::time::Duration::from_millis(1500)).await;
    assert_eq!(hits.load(Ordering::SeqCst), 0, "the loop delivered while the marker was set");

    catch_up.clear("the test");
    let mut delivered = false;
    for _ in 0..300 {
        if hits.load(Ordering::SeqCst) > 0 {
            delivered = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    handle.abort();
    assert!(delivered, "the loop must deliver once the marker clears");
}

#[tokio::test]
async fn a_write_is_delivered_and_the_signature_verifies() {
    let dir = tempfile::tempdir().unwrap();
    let state = state_for(&dir);
    let (addr, seen, _) = receiver(200).await;
    // A receiver that keeps a token, as this row reads the document.
    register_keeping(&state, &format!("http://{addr}/hook"), vec![]);

    let coll = state.engine.create_collection("shop", "orders").unwrap();
    state.engine.insert(&coll, doc! { "_id": 1, "item": "widget" }).unwrap();

    let outcome = pass(&state).await;
    assert_eq!(outcome.delivered, 1, "{outcome:?}");

    let deliveries = seen.lock().clone();
    assert_eq!(deliveries.len(), 1, "the receiver should have been called once");
    let delivery = &deliveries[0];

    // The signature is the whole point of the secret: without verifying it, a
    // receiver cannot tell a genuine delivery from anything that can reach its
    // URL. Recomputed here exactly as a real consumer would.
    let timestamp: u64 = delivery.timestamp.parse().expect("a timestamp header");
    let expected = dispatch::sign("test-webhook-secret", timestamp, &delivery.body);
    assert_eq!(delivery.signature, expected, "the signature must verify");

    assert!(!delivery.event_id.is_empty(), "a delivery must carry an event id");
    assert!(delivery.body.contains("\"operationType\":\"insert\""), "{}", delivery.body);
    assert!(delivery.body.contains("widget"), "the document should be included: {}", delivery.body);
    // Asserted on the wire, not on `render`'s output: these two shipped as
    // empty strings for all of M6, and every test passed, because nothing
    // looked at the body a receiver actually gets.
    assert!(delivery.body.contains("\"database\":\"shop\""), "{}", delivery.body);
    assert!(delivery.body.contains("\"collection\":\"orders\""), "{}", delivery.body);
}

#[tokio::test]
async fn a_tampered_body_fails_the_signature() {
    // The property a receiver actually relies on. If this ever passes, the
    // signature is decoration.
    let dir = tempfile::tempdir().unwrap();
    let state = state_for(&dir);
    let (addr, seen, _) = receiver(200).await;
    register(&state, &format!("http://{addr}/hook"), vec![]);
    let coll = state.engine.create_collection("shop", "orders").unwrap();
    state.engine.insert(&coll, doc! { "_id": 1 }).unwrap();
    pass(&state).await;

    let delivery = seen.lock()[0].clone();
    let timestamp: u64 = delivery.timestamp.parse().unwrap();
    let tampered = delivery.body.replace("insert", "delete");
    assert_ne!(
        dispatch::sign("test-webhook-secret", timestamp, &tampered),
        delivery.signature,
        "a changed body must not keep its signature"
    );
}

#[tokio::test]
async fn nothing_is_delivered_twice() {
    // Progress is recorded after a successful delivery, so a second pass over
    // the same oplog must find nothing left to send.
    let dir = tempfile::tempdir().unwrap();
    let state = state_for(&dir);
    let (addr, _seen, hits) = receiver(200).await;
    register(&state, &format!("http://{addr}/hook"), vec![]);

    let coll = state.engine.create_collection("shop", "orders").unwrap();
    for i in 0..3i64 {
        state.engine.insert(&coll, doc! { "_id": i }).unwrap();
    }

    assert_eq!(pass(&state).await.delivered, 3);
    assert_eq!(pass(&state).await.delivered, 0, "a second pass must send nothing");
    assert_eq!(hits.load(Ordering::Relaxed), 1, "one batch, one request");
}

#[tokio::test]
async fn a_failed_delivery_does_not_advance_progress() {
    // The other half: recording progress before the endpoint accepted would
    // turn a failed delivery into a silently skipped event.
    let dir = tempfile::tempdir().unwrap();
    let state = state_for(&dir);
    let (addr, _seen, hits) = receiver(500).await;
    let id = register(&state, &format!("http://{addr}/hook"), vec![]);

    let coll = state.engine.create_collection("shop", "orders").unwrap();
    state.engine.insert(&coll, doc! { "_id": 1 }).unwrap();

    let outcome = pass(&state).await;
    assert_eq!(outcome.failed, 1, "{outcome:?}");
    assert_eq!(outcome.delivered, 0);
    assert!(
        dispatch::union_progress(&state, &id).unwrap().is_empty(),
        "a refused delivery must leave progress untouched"
    );

    // ...and it is retried rather than lost. A fresh `Backoff` stands in for
    // the delay having elapsed; that the delay exists at all is the subject of
    // its own test.
    pass(&state).await;
    assert_eq!(hits.load(Ordering::Relaxed), 2, "the event must be retried");
}

#[tokio::test]
async fn an_operation_filter_is_honoured_end_to_end() {
    let dir = tempfile::tempdir().unwrap();
    let state = state_for(&dir);
    let (addr, seen, _) = receiver(200).await;
    register(&state, &format!("http://{addr}/hook"), vec!["delete"]);

    let coll = state.engine.create_collection("shop", "orders").unwrap();
    state.engine.insert(&coll, doc! { "_id": 1 }).unwrap();
    assert_eq!(pass(&state).await.delivered, 0, "an insert must not reach a delete-only hook");

    state.engine.delete(&coll, &kimmy_core::DocId::Int64(1)).unwrap();
    assert_eq!(pass(&state).await.delivered, 1);
    assert!(seen.lock()[0].body.contains("\"operationType\":\"delete\""));
}

#[tokio::test]
async fn a_node_that_does_not_own_a_subscription_delivers_nothing() {
    // Ownership is what stops five nodes sending five copies: a subscription
    // owned by a peer must be stood down for. The subscription id is *chosen*
    // rather than random, because this node is always a candidate for its own
    // subscriptions (`owns` unions `me` into the set — the harness-found fix)
    // and a random id lands on this node a third of the time. This test once
    // used a random id and passed four CI runs on luck. A fixture that is a
    // hash is a sample, not a constant — assert it has the property.
    let dir = tempfile::tempdir().unwrap();
    let state = state_for(&dir);
    let (addr, _seen, hits) = receiver(200).await;

    let others: BTreeSet<kimmy_core::NodeId> =
        [[0x11u8; 16], [0x22u8; 16]].into_iter().map(kimmy_core::NodeId::from_bytes).collect();
    let mut candidates = others.clone();
    candidates.insert(me());
    let id = (0..)
        .map(|i| format!("wh_owned_elsewhere_{i}"))
        .find(|id| kimmy_api::ownership::owner(id, &candidates) != Some(me()))
        .expect("two of three candidates are not this node");
    register_as(&state, &id, &format!("http://{addr}/hook"), vec![]);

    let coll = state.engine.create_collection("shop", "orders").unwrap();
    state.engine.insert(&coll, doc! { "_id": 1 }).unwrap();

    let client = reqwest::Client::new();
    let policy = EgressPolicy::new(WEBHOOKS, vec!["127.0.0.1".into()]);
    let mut backoff = dispatch::Backoff::default();
    let outcome = dispatch::dispatch_once(
        &state,
        &client,
        &policy,
        me(),
        &others,
        &mut backoff,
        dispatch::Limits::default(),
    )
    .await;

    assert_eq!(outcome.skipped_not_owner, 1, "{outcome:?}");
    assert_eq!(outcome.delivered, 0);
    assert_eq!(hits.load(Ordering::Relaxed), 0, "a non-owner must not call the endpoint");
}

/// A member that is catching up delivers nothing, however the hash ranks it: the
/// dispatcher asks `Owners`, which leaves it out of the candidates by what it says
/// about itself (ADR-201), and its peers pick its share up.
#[tokio::test]
async fn a_catching_up_member_delivers_no_subscription() {
    let dir = tempfile::tempdir().unwrap();
    let state = state_for(&dir);
    let (addr, _seen, hits) = receiver(200).await;
    // A subscription this member would own with nobody else about.
    register_as(&state, "wh_gated_here", &format!("http://{addr}/hook"), vec![]);
    let coll = state.engine.create_collection("shop", "orders").unwrap();
    state.engine.insert(&coll, doc! { "_id": 1 }).unwrap();

    let members = kimmy_cluster::Members::default();
    let peer = kimmy_core::NodeId::from_bytes([0x11; 16]);
    members.insert_for_test("127.0.0.1:7001".parse().unwrap(), peer);
    members.record_peer_facts_for_test(
        peer,
        kimmy_cluster::Facts { boot: vec![1; 16], ..Default::default() },
        std::time::Duration::ZERO,
    );
    members.set_facts_source(std::sync::Arc::new(|| kimmy_cluster::Facts {
        boot: vec![2; 16],
        catching_up: true,
        ..Default::default()
    }));
    let owners = kimmy_api::ownership::Owners::over(me(), Some(members));

    let client = reqwest::Client::new();
    let policy = EgressPolicy::new(WEBHOOKS, vec!["127.0.0.1".into()]);
    let mut backoff = dispatch::Backoff::default();
    let outcome = dispatch::dispatch_once_owned(
        &state,
        &client,
        &policy,
        &owners,
        &mut backoff,
        dispatch::Limits::default(),
    )
    .await;
    assert_eq!(outcome.skipped_not_owner, 1, "{outcome:?}");
    assert_eq!(outcome.delivered, 0);
    assert_eq!(hits.load(Ordering::Relaxed), 0, "a catching-up member must not call the endpoint");
}

/// The dispatcher's own loop asks the same gated owners, not every live member:
/// `dispatch::run`, as the daemon spawns it, delivers nothing from a member that
/// says it is catching up, and delivers from one that does not. A pass alone
/// (above) cannot show that the loop builds its owners from what members say.
#[tokio::test]
async fn the_dispatcher_loop_asks_the_members_that_may_own_webhooks() {
    // What this member says about itself, and one eligible peer.
    fn members(catching_up: bool) -> kimmy_cluster::Members {
        let members = kimmy_cluster::Members::default();
        let peer = kimmy_core::NodeId::from_bytes([0x11; 16]);
        members.insert_for_test("127.0.0.1:7001".parse().unwrap(), peer);
        members.record_peer_facts_for_test(
            peer,
            kimmy_cluster::Facts { boot: vec![1; 16], ..Default::default() },
            std::time::Duration::ZERO,
        );
        members.set_facts_source(Arc::new(move || kimmy_cluster::Facts {
            boot: vec![2; 16],
            catching_up,
            ..Default::default()
        }));
        members
    }
    /// A subscription this member owns against that peer, and one event for it;
    /// then the loop, for `wait`. Answers the endpoint's hits.
    async fn deliveries(catching_up: bool, wait: std::time::Duration) -> usize {
        let dir = tempfile::tempdir().unwrap();
        let state = state_for(&dir);
        let (addr, _seen, hits) = receiver(200).await;
        let peer = kimmy_core::NodeId::from_bytes([0x11; 16]);
        let id = (0..)
            .map(|i| format!("wh_loop_{i}"))
            .find(|id| {
                let both: BTreeSet<_> = [me(), peer].into();
                kimmy_api::ownership::owner(id, &both) == Some(me())
            })
            .unwrap();
        register_as(&state, &id, &format!("http://{addr}/hook"), vec![]);
        let coll = state.engine.create_collection("shop", "orders").unwrap();
        state.engine.insert(&coll, doc! { "_id": 1 }).unwrap();
        let task = tokio::spawn(dispatch::run(
            Arc::clone(&state),
            EgressPolicy::new(WEBHOOKS, vec!["127.0.0.1".into()]),
            me(),
            Some(members(catching_up)),
            dispatch::Limits::default(),
            reqwest::Client::new(),
            kimmy_task::Shutdown::new(),
        ));
        let until = tokio::time::Instant::now() + wait;
        while hits.load(Ordering::Relaxed) == 0 && tokio::time::Instant::now() < until {
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
        task.abort();
        hits.load(Ordering::Relaxed)
    }

    assert!(deliveries(false, std::time::Duration::from_secs(10)).await > 0, "the owner delivers");
    // Two ticks: the loop's first pass runs at once, and a second follows.
    assert_eq!(
        deliveries(true, std::time::Duration::from_millis(2_500)).await,
        0,
        "a member that says it is catching up delivers nothing from the loop"
    );
}

#[tokio::test]
async fn the_egress_policy_is_enforced_at_delivery_not_only_at_registration() {
    // A hostname is not a destination. This registers while the policy permits
    // the host and then delivers under a policy that does not — which is what a
    // DNS record changing under a live subscription looks like.
    let dir = tempfile::tempdir().unwrap();
    let state = state_for(&dir);
    let (addr, _seen, hits) = receiver(200).await;
    register(&state, &format!("http://{addr}/hook"), vec![]);
    let coll = state.engine.create_collection("shop", "orders").unwrap();
    state.engine.insert(&coll, doc! { "_id": 1 }).unwrap();

    let client = reqwest::Client::new();
    let closed = EgressPolicy::public_only(WEBHOOKS); // 127.0.0.1 no longer permitted
    let mut backoff = dispatch::Backoff::default();
    let outcome = dispatch::dispatch_once(
        &state,
        &client,
        &closed,
        me(),
        &BTreeSet::new(),
        &mut backoff,
        dispatch::Limits::default(),
    )
    .await;

    assert_eq!(outcome.failed, 1, "{outcome:?}");
    assert_eq!(hits.load(Ordering::Relaxed), 0, "nothing may reach a now-forbidden address");
}

#[tokio::test]
async fn a_failing_endpoint_backs_off_without_stalling_another() {
    // The reason backoff is per subscription. A shared one lets a single dead
    // endpoint slow every delivery on the node, which is the failure mode most
    // likely to be blamed on the database rather than on the endpoint.
    let dir = tempfile::tempdir().unwrap();
    let state = state_for(&dir);
    let (dead, _dead_seen, dead_hits) = receiver(500).await;
    let (live, _live_seen, live_hits) = receiver(200).await;
    register(&state, &format!("http://{dead}/hook"), vec![]);
    register(&state, &format!("http://{live}/hook"), vec![]);

    let coll = state.engine.create_collection("shop", "orders").unwrap();
    state.engine.insert(&coll, doc! { "_id": 1 }).unwrap();

    let mut backoff = dispatch::Backoff::default();
    let first = pass_with(&state, &mut backoff).await;
    assert_eq!(first.failed, 1, "the dead endpoint fails: {first:?}");
    assert_eq!(first.delivered, 1, "the live one is delivered anyway: {first:?}");

    // A second pass immediately after: the failing subscription is in backoff
    // and is skipped, while the healthy one is simply up to date.
    state.engine.insert(&coll, doc! { "_id": 2 }).unwrap();
    let second = pass_with(&state, &mut backoff).await;
    assert_eq!(second.skipped_backoff, 1, "the failing one must wait: {second:?}");
    assert_eq!(second.delivered, 1, "the healthy one must not have to: {second:?}");

    assert_eq!(dead_hits.load(Ordering::Relaxed), 1, "the dead endpoint was tried once");
    assert_eq!(live_hits.load(Ordering::Relaxed), 2, "the live endpoint kept its cadence");
}

#[tokio::test]
async fn a_new_subscription_does_not_replay_history() {
    // Registering a webhook on a busy collection used to answer with up to a
    // whole retention window of events the caller never asked for. A new
    // subscription hears about what happens next.
    let dir = tempfile::tempdir().unwrap();
    let state = state_for(&dir);
    let (addr, seen, _) = receiver(200).await;

    let coll = state.engine.create_collection("shop", "orders").unwrap();
    for i in 0..5i64 {
        state.engine.insert(&coll, doc! { "_id": i, "when": "before" }).unwrap();
    }

    // Registered through the real path, so the seeding runs. With a token kept (`receiverToken: true`), since a
    // receiver that keeps none is sent no document, and this row reads the document.
    let request = registration(
        serde_json::json!({ "url": format!("http://{addr}/hook"), "receiverToken": true }),
    )
    .unwrap_or_else(|e| {
        panic!("CLAIM: a registration that carries `receiverToken: true` is taken: {e}")
    });
    register_through_the_api(&state, &request).await;

    assert_eq!(pass(&state).await.delivered, 0, "history must not be replayed");

    state.engine.insert(&coll, doc! { "_id": 99, "when": "after" }).unwrap();
    assert_eq!(pass(&state).await.delivered, 1, "but new writes must arrive");
    assert!(seen.lock()[0].body.contains("after"), "{}", seen.lock()[0].body);
}

#[tokio::test]
async fn a_caught_up_subscription_survives_garbage_collection() {
    // A healthy subscription used to be invalidated by the first collection
    // pass: `behind` returns `None` once progress covers everything, that fell
    // through to `Hlc::ZERO`, and zero is behind any retention horizon. The
    // effect was that every working webhook died one retention window after it
    // was registered.
    let dir = tempfile::tempdir().unwrap();
    let state = state_for(&dir);
    let (addr, seen, hits) = receiver(200).await;
    let id = register(&state, &format!("http://{addr}/hook"), vec![]);

    let coll = state.engine.create_collection("shop", "orders").unwrap();
    state.engine.insert(&coll, doc! { "_id": 1 }).unwrap();
    assert_eq!(pass(&state).await.delivered, 1, "delivered, so it is caught up");

    // A heartbeat of zero is a minute's worth of idling, compressed. In a
    // running node this is what happens on its own once a minute.
    let mut backoff = dispatch::Backoff::default();
    pass_under(&state, &mut backoff, beating()).await;

    // Collect everything the retention window allows — which spares the newest
    // entry, so the horizon lands at or below the position this subscription
    // has written forward to. It has missed nothing.
    state
        .engine
        .collect_garbage_at(
            kimmy_storage::physical_now_ms(),
            kimmy_storage::RetentionPolicy::new(0, 24 * 60 * 60),
        )
        .unwrap();

    pass(&state).await;
    // Nothing it wanted was collected, so no member tells its receiver to read again.
    assert!(
        invalidates_in(&seen.lock()).is_empty(),
        "CLAIM: no body sent holds an `invalidate`: {:?}",
        invalidates_in(&seen.lock())
    );
    assert!(registered(&state, &id), "CLAIM: the subscription is still registered (E1)");

    // ...and it still works afterwards.
    state.engine.insert(&coll, doc! { "_id": 2 }).unwrap();
    assert_eq!(pass(&state).await.delivered, 1);
    assert_eq!(hits.load(Ordering::Relaxed), 2);
}

/// Limits whose progress heartbeat has already elapsed.
///
/// The resume point is written forward once a minute in a running node; a test
/// that would otherwise have to sleep for one sets the interval to zero.
fn beating() -> dispatch::Limits {
    dispatch::Limits { progress_heartbeat: std::time::Duration::ZERO, ..Default::default() }
}

#[tokio::test]
async fn a_webhook_on_a_quiet_collection_does_not_fall_past_retention() {
    // The same failure by a different route. Progress only ever advanced when
    // something was delivered, so a subscription on a collection nobody writes
    // to sat at its seed position while the rest of the database moved on, and
    // the retention horizon eventually overtook it. Deciding an entry is not
    // yours is work, and the position has to move over it.
    let dir = tempfile::tempdir().unwrap();
    let state = state_for(&dir);
    let (addr, seen, hits) = receiver(200).await;

    let watched = state.engine.create_collection("shop", "orders").unwrap();
    let busy = state.engine.create_collection("shop", "clicks").unwrap();
    for i in 0..50i64 {
        state.engine.insert(&busy, doc! { "_id": i }).unwrap();
    }

    let id = register(&state, &format!("http://{addr}/hook"), vec![]);
    assert!(dispatch::union_progress(&state, &id).unwrap().is_empty(), "nothing delivered yet");

    // Everything written so far is what the resume point has to get past.
    let before = state.engine.version_vector().unwrap();

    let mut backoff = dispatch::Backoff::default();
    let outcome = pass_under(&state, &mut backoff, beating()).await;
    // Nothing was collected, so no member tells its receiver to read again.
    assert!(
        invalidates_in(&seen.lock()).is_empty(),
        "CLAIM: no body sent holds an `invalidate`: {:?}",
        invalidates_in(&seen.lock())
    );
    assert_eq!(outcome.delivered, 0, "none of that was its collection");
    assert!(registered(&state, &id), "CLAIM: the subscription is still registered (E1)");

    // The property the retention horizon depends on: the position moved over
    // the entries that were not this subscription's, so it is no longer sitting
    // where it was when the database started moving without it.
    let progress = dispatch::union_progress(&state, &id).unwrap();
    assert!(
        progress.covers(&before),
        "a pass that delivered nothing must still write its position forward"
    );

    state.engine.insert(&watched, doc! { "_id": 1 }).unwrap();
    assert_eq!(pass(&state).await.delivered, 1, "and it still delivers when its turn comes");
    assert_eq!(hits.load(Ordering::Relaxed), 1);
}

#[tokio::test]
async fn the_position_is_written_forward_on_a_heartbeat_not_every_pass() {
    // The other half of the same rule. Recording progress is itself a write, so
    // it appends the entry the next pass reads; doing it every tick would have
    // an idle node writing to the oplog — and replicating it — every two
    // seconds forever.
    let dir = tempfile::tempdir().unwrap();
    let state = state_for(&dir);
    let (addr, _seen, _) = receiver(200).await;
    let id = register(&state, &format!("http://{addr}/hook"), vec![]);

    // Deliver once, so the subscription has a position and it is a fresh one.
    let watched = state.engine.create_collection("shop", "orders").unwrap();
    state.engine.insert(&watched, doc! { "_id": 1 }).unwrap();
    assert_eq!(pass(&state).await.delivered, 1);
    let settled = dispatch::union_progress(&state, &id).unwrap();

    // Now the database moves without it.
    let busy = state.engine.create_collection("shop", "clicks").unwrap();
    state.engine.insert(&busy, doc! { "_id": 1 }).unwrap();

    // Inside the heartbeat interval, an idle pass leaves the position alone.
    assert_eq!(pass(&state).await.delivered, 0);
    assert_eq!(
        dispatch::union_progress(&state, &id).unwrap(),
        settled,
        "a pass inside the heartbeat interval must not write"
    );

    // Once it has elapsed, the position moves forward.
    let mut backoff = dispatch::Backoff::default();
    pass_under(&state, &mut backoff, beating()).await;
    assert_ne!(
        dispatch::union_progress(&state, &id).unwrap(),
        settled,
        "the heartbeat must write the position forward"
    );
}

#[tokio::test]
async fn a_bulk_load_is_batched_and_every_event_arrives_exactly_once() {
    // Batching is what keeps a bulk load from becoming one request per
    // document. The property that matters is that batching loses nothing and
    // duplicates nothing while doing it.
    let dir = tempfile::tempdir().unwrap();
    let state = state_for(&dir);
    let (addr, seen, hits) = receiver(200).await;
    register(&state, &format!("http://{addr}/hook"), vec![]);

    let coll = state.engine.create_collection("shop", "orders").unwrap();
    for i in 0..200i64 {
        state.engine.insert(&coll, doc! { "_id": i }).unwrap();
    }

    let mut delivered = 0;
    for _ in 0..10 {
        let outcome = pass(&state).await;
        delivered += outcome.delivered;
        if outcome.delivered == 0 {
            break;
        }
    }
    assert_eq!(delivered, 200, "every write must be delivered");

    // 200 events at 64 to a batch is four requests, not two hundred.
    assert_eq!(hits.load(Ordering::Relaxed), 4, "batched, not one request per document");

    // Every event exactly once, and in oplog order.
    let ids: Vec<String> = seen
        .lock()
        .iter()
        .flat_map(|d| {
            let body: serde_json::Value = serde_json::from_str(&d.body).unwrap();
            body["events"]
                .as_array()
                .unwrap()
                .iter()
                .map(|e| e["eventId"].as_str().unwrap().to_string())
                .collect::<Vec<_>>()
        })
        .collect();
    assert_eq!(ids.len(), 200);
    let unique: std::collections::BTreeSet<&String> = ids.iter().collect();
    assert_eq!(unique.len(), 200, "no event may be delivered twice");
    let mut sorted = ids.clone();
    sorted.sort();
    assert_eq!(sorted, ids, "events must arrive in oplog order");
}

#[tokio::test]
async fn removing_a_subscription_stops_delivery_and_clears_its_progress() {
    // A removed subscription must stop dialling, and must not leave a progress
    // record behind for every node that ever delivered it — nothing would ever
    // read or collect those again.
    let dir = tempfile::tempdir().unwrap();
    let state = state_for(&dir);
    let (addr, _seen, hits) = receiver(200).await;

    let auth = kimmy_api::state::Auth(kimmy_auth::Principal::new(
        "root",
        vec![kimmy_auth::Grant::superuser()],
    ));
    let coll = state.engine.create_collection("shop", "orders").unwrap();
    let registered = kimmy_api::webhooks::register(
        &state,
        &auth,
        "shop",
        "orders",
        // The request from the body a caller sends, whatever fields the request has.
        &registration(serde_json::json!({ "url": format!("http://{addr}/hook") }))
            .expect("CLAIM: a registration of a url alone is taken"),
        &EgressPolicy::new(WEBHOOKS, vec!["127.0.0.1".into()]),
    )
    .await
    .expect("registration");
    let id = registered["id"].as_str().unwrap().to_string();

    state.engine.insert(&coll, doc! { "_id": 1 }).unwrap();
    assert_eq!(pass(&state).await.delivered, 1);
    assert!(
        !dispatch::union_progress(&state, &id).unwrap().is_empty(),
        "it delivered, so it has progress"
    );
    let progress = state.engine.get_collection("__kimmy", "__webhook_progress").unwrap();
    let registration_id = kimmy_core::DocId::String(format!("registered:{id}"));
    assert!(
        state.engine.get(&progress, &registration_id).unwrap().is_some(),
        "CLAIM: the registration left the version it was made at"
    );

    kimmy_api::webhooks::remove(&state, &auth, "shop", "orders", &id).expect("removal");

    // Writes after the removal reach nobody.
    let before = hits.load(Ordering::Relaxed);
    for i in 2..10i64 {
        state.engine.insert(&coll, doc! { "_id": i }).unwrap();
    }
    let outcome = pass(&state).await;
    assert_eq!(outcome.delivered, 0, "a removed subscription must deliver nothing: {outcome:?}");
    assert_eq!(hits.load(Ordering::Relaxed), before, "and must not dial at all");

    assert!(
        dispatch::union_progress(&state, &id).unwrap().is_empty(),
        "its progress records must go with it"
    );
    assert!(
        state.engine.get(&progress, &registration_id).unwrap().is_none(),
        "CLAIM: and so does the version it was registered at"
    );
}

#[tokio::test]
async fn a_slow_endpoint_does_not_hold_up_another_subscription() {
    // The reason delivery is concurrent. Serially, two endpoints that each take
    // a second cost two seconds and the second subscription waits on the first
    // for no reason of its own — the same cross-subscription interference the
    // per-subscription backoff exists to prevent, one layer up.
    let dir = tempfile::tempdir().unwrap();
    let state = state_for(&dir);
    let slow = std::time::Duration::from_millis(1_000);
    let (first, _a, a_hits) = receiver_taking(200, slow).await;
    let (second, _b, b_hits) = receiver_taking(200, slow).await;
    // Chosen ids, because a pass plans in `_id` order.
    register_as(&state, "wh_test_aaa", &format!("http://{first}/hook"), vec![]);
    register_as(&state, "wh_test_zzz", &format!("http://{second}/hook"), vec![]);

    let coll = state.engine.create_collection("shop", "orders").unwrap();
    state.engine.insert(&coll, doc! { "_id": 1 }).unwrap();

    let started = std::time::Instant::now();
    let outcome = pass(&state).await;
    let elapsed = started.elapsed();

    assert_eq!(outcome.delivered, 2, "both must be delivered: {outcome:?}");
    assert_eq!(a_hits.load(Ordering::Relaxed), 1);
    assert_eq!(b_hits.load(Ordering::Relaxed), 1);
    assert!(
        elapsed < slow * 2,
        "two one-second endpoints took {elapsed:?}; they were delivered one after the other"
    );
}

#[tokio::test]
async fn the_concurrency_bound_is_real() {
    // The other half: the point of a bound is that it binds. With one permit
    // the same two deliveries must serialise, or the number in the config is
    // decoration.
    let dir = tempfile::tempdir().unwrap();
    let state = state_for(&dir);
    let slow = std::time::Duration::from_millis(600);
    let (first, _a, _) = receiver_taking(200, slow).await;
    let (second, _b, _) = receiver_taking(200, slow).await;
    register_as(&state, "wh_test_aaa", &format!("http://{first}/hook"), vec![]);
    register_as(&state, "wh_test_zzz", &format!("http://{second}/hook"), vec![]);

    let coll = state.engine.create_collection("shop", "orders").unwrap();
    state.engine.insert(&coll, doc! { "_id": 1 }).unwrap();

    let limits = dispatch::Limits { max_concurrent_deliveries: 1, ..Default::default() };
    let mut backoff = dispatch::Backoff::default();
    let started = std::time::Instant::now();
    let outcome = pass_under(&state, &mut backoff, limits).await;
    let elapsed = started.elapsed();

    assert_eq!(outcome.delivered, 2, "{outcome:?}");
    assert!(elapsed >= slow * 2, "one permit must serialise them; took {elapsed:?}");
}

#[tokio::test]
async fn an_oversized_document_is_delivered_without_it_rather_than_dropped() {
    // Dropping the event would leave a gap the receiver could never detect,
    // which is the failure invalidation exists to avoid. The change still goes;
    // only the copy of the document does not.
    let dir = tempfile::tempdir().unwrap();
    let state = state_for(&dir);
    let (addr, seen, _) = receiver(200).await;
    register_keeping(&state, &format!("http://{addr}/hook"), vec![]);

    let coll = state.engine.create_collection("shop", "orders").unwrap();
    state.engine.insert(&coll, doc! { "_id": 1, "blob": "x".repeat(4_000) }).unwrap();

    let limits = dispatch::Limits { max_payload_bytes: 1_000, ..Default::default() };
    let mut backoff = dispatch::Backoff::default();
    let outcome = pass_under(&state, &mut backoff, limits).await;
    assert_eq!(outcome.delivered, 1, "the event must still be delivered: {outcome:?}");

    let body = seen.lock()[0].body.clone();
    let parsed: serde_json::Value = serde_json::from_str(&body).unwrap();
    let event = &parsed["events"][0];
    assert_eq!(event["fullDocumentOmitted"], serde_json::json!(true), "{body}");
    assert!(event["fullDocument"].is_null(), "the document must not be there: {body}");
    assert_eq!(event["documentKey"]["_id"], serde_json::json!(1), "the key must be: {body}");
    assert!(!body.contains("xxxxxxxxxx"), "no part of the document may leak through: {body}");

    // And it advances, rather than wedging on the event forever.
    assert_eq!(pass_under(&state, &mut backoff, limits).await.delivered, 0);
}

#[tokio::test]
async fn a_batch_is_trimmed_to_the_payload_cap() {
    // Documents that each fit but together do not: the batch is short and the
    // rest goes next pass, rather than one oversized POST.
    let dir = tempfile::tempdir().unwrap();
    let state = state_for(&dir);
    let (addr, seen, hits) = receiver(200).await;
    register_keeping(&state, &format!("http://{addr}/hook"), vec![]);

    let coll = state.engine.create_collection("shop", "orders").unwrap();
    for i in 0..8i64 {
        state.engine.insert(&coll, doc! { "_id": i, "blob": "y".repeat(300) }).unwrap();
    }

    let limits = dispatch::Limits { max_payload_bytes: 1_200, ..Default::default() };
    let mut backoff = dispatch::Backoff::default();
    let mut delivered = 0;
    for _ in 0..20 {
        let outcome = pass_under(&state, &mut backoff, limits).await;
        delivered += outcome.delivered;
        if outcome.delivered == 0 {
            break;
        }
    }

    assert_eq!(delivered, 8, "every event must arrive");
    assert!(hits.load(Ordering::Relaxed) > 1, "the batch must have been split");
    for delivery in seen.lock().iter() {
        assert!(
            delivery.body.len() <= 1_200,
            "a body of {} bytes exceeds the cap",
            delivery.body.len()
        );
    }
}

#[tokio::test]
async fn a_caught_up_subscription_reports_no_backlog() {
    // The gauge an operator alerts on. Derived from the resume point it would
    // grow with the clock on an idle, working webhook — an alert firing for
    // something that is not wrong. It is the age of the oldest *undelivered*
    // event, so a subscription with nothing to deliver reports zero.
    let dir = tempfile::tempdir().unwrap();
    let state = state_for(&dir);
    let (addr, _seen, _) = receiver(200).await;
    register(&state, &format!("http://{addr}/hook"), vec![]);

    let coll = state.engine.create_collection("shop", "orders").unwrap();
    state.engine.insert(&coll, doc! { "_id": 1 }).unwrap();
    assert_eq!(pass(&state).await.delivered, 1);

    // Time passes; the resume point ages, but nothing is undelivered.
    tokio::time::sleep(std::time::Duration::from_millis(1_100)).await;
    pass(&state).await;

    // The subscription count is a reading taken at the scrape (ADR-187), so
    // the render needs the readings the `/metrics` handler takes.
    let rendered = state.metrics.render_with(&state.storage_readings().unwrap());
    assert!(
        rendered.contains("kimmy_webhook_backlog_seconds 0"),
        "a caught-up subscription must report no backlog:\n{rendered}"
    );
    assert!(rendered.contains("kimmy_webhook_subscriptions{state=\"active\"} 1"), "{rendered}");
}

#[tokio::test]
async fn an_undelivered_event_shows_up_as_backlog() {
    // The other direction: the gauge has to actually move, or it is decoration.
    let dir = tempfile::tempdir().unwrap();
    let state = state_for(&dir);
    let (addr, _seen, _) = receiver(500).await; // never accepts
    register(&state, &format!("http://{addr}/hook"), vec![]);

    let coll = state.engine.create_collection("shop", "orders").unwrap();
    state.engine.insert(&coll, doc! { "_id": 1 }).unwrap();
    tokio::time::sleep(std::time::Duration::from_millis(1_100)).await;
    pass(&state).await;

    let rendered = state.metrics.render();
    assert!(
        !rendered.contains("kimmy_webhook_backlog_seconds 0"),
        "an event written a second ago and not delivered is backlog:\n{rendered}"
    );
}

#[tokio::test]
async fn backlog_is_the_age_of_the_event_not_of_the_resume_point() {
    // These differ, and only one of them is the truth. A subscription that
    // delivered an hour ago and has just been handed a fresh event is not an
    // hour behind — it is current. Measuring the resume point instead would
    // report the length of the quiet period as if it were lag, and page
    // somebody for a webhook that is working perfectly.
    let dir = tempfile::tempdir().unwrap();
    let state = state_for(&dir);
    let (addr, _seen, _) = receiver(200).await;
    register(&state, &format!("http://{addr}/hook"), vec![]);

    let coll = state.engine.create_collection("shop", "orders").unwrap();
    state.engine.insert(&coll, doc! { "_id": 1 }).unwrap();
    assert_eq!(pass(&state).await.delivered, 1);

    // The quiet period. The resume point ages by this much; the event that
    // arrives after it has not.
    tokio::time::sleep(std::time::Duration::from_millis(2_100)).await;
    state.engine.insert(&coll, doc! { "_id": 2 }).unwrap();

    assert_eq!(pass(&state).await.delivered, 1);
    let rendered = state.metrics.render();
    assert!(
        rendered.contains("kimmy_webhook_backlog_seconds 0"),
        "a just-written event is not two seconds of backlog:\n{rendered}"
    );
}

#[tokio::test]
async fn progress_from_a_peer_that_is_ahead_does_not_invalidate_this_node() {
    // The failover case, which single-node tests otherwise never reach: the
    // union of progress can cover everything this node holds, because another
    // node delivered further than this one has seen. `behind` then answers
    // `None` — caught up — and treating that as "resume from zero" would put
    // the subscription behind any retention horizon and invalidate a
    // subscription that has missed nothing.
    let dir = tempfile::tempdir().unwrap();
    let state = state_for(&dir);
    let (addr, seen, _) = receiver(200).await;
    let id = register(&state, &format!("http://{addr}/hook"), vec![]);

    let coll = state.engine.create_collection("shop", "orders").unwrap();
    state.engine.insert(&coll, doc! { "_id": 1 }).unwrap();

    // A record written by another node, ahead of anything local.
    let peer = kimmy_core::NodeId::generate();
    let ahead = kimmy_core::Hlc::new(kimmy_storage::physical_now_ms() + 365 * 86_400_000, 0);
    let progress_meta = state
        .engine
        .create_system_collection("__kimmy", "__webhook_progress")
        .unwrap_or_else(|_| state.engine.get_collection("__kimmy", "__webhook_progress").unwrap());
    let mut delivered = bson::Document::new();
    for origin in [kimmy_core::Origin::new(peer, kimmy_core::Epoch::ZERO), state.engine.origin()] {
        delivered.insert(
            origin.to_string(),
            bson::Binary {
                subtype: bson::spec::BinarySubtype::Generic,
                bytes: ahead.to_bytes().to_vec(),
            },
        );
    }
    let record = format!("{id}:{peer}");
    state.engine.insert(&progress_meta, doc! { "_id": record, "delivered": delivered }).unwrap();

    state
        .engine
        .collect_garbage_at(
            kimmy_storage::physical_now_ms(),
            kimmy_storage::RetentionPolicy::new(0, 24 * 60 * 60),
        )
        .unwrap();

    pass(&state).await;
    // Caught up, it has missed nothing, so its receiver is not told to read again.
    assert!(
        invalidates_in(&seen.lock()).is_empty(),
        "CLAIM: no body sent holds an `invalidate`: {:?}",
        invalidates_in(&seen.lock())
    );
    assert!(
        registered(&state, &id),
        "CLAIM: a subscription a peer has already carried forward is still registered (E1)"
    );
}

/// A stop in the middle of planning invalidates nothing. The union of a
/// subscription's progress is a walk that ends at the signal, and it used to
/// be read as whatever it had got to: nothing, from which the subscription
/// looked as far behind as the retention horizon, and was invalidated for
/// good on a routine restart.
#[tokio::test]
async fn a_stop_while_planning_invalidates_no_subscription() {
    let dir = tempfile::tempdir().unwrap();
    let state = state_for(&dir);
    let (addr, seen, _hits) = receiver(200).await;
    let url = format!("http://{addr}/hook");
    let first = register_as(&state, "wh_a_first", &url, vec![]);
    let second = register_as(&state, "wh_b_second", &url, vec![]);
    let coll = state.engine.create_collection("shop", "orders").unwrap();
    state.engine.insert(&coll, doc! { "_id": 1 }).unwrap();
    assert_eq!(pass(&state).await.delivered, 2, "both caught up");
    let mut backoff = dispatch::Backoff::default();
    pass_under(&state, &mut backoff, beating()).await;
    state
        .engine
        .collect_garbage_at(
            kimmy_storage::physical_now_ms(),
            kimmy_storage::RetentionPolicy::new(0, 24 * 60 * 60),
        )
        .unwrap();
    assert!(state.engine.oplog_collected_through().unwrap() > kimmy_core::Hlc::ZERO);

    // The registry's two rows, then the first subscription's union, which
    // reads every progress record; the stop comes at the first row of the
    // second subscription's union.
    let registry = 2;
    let progress = state
        .engine
        .count(
            &state.engine.get_collection("__kimmy", "__webhook_progress").unwrap(),
            kimmy_storage::WalkScope::Request,
        )
        .unwrap();
    state.engine.stop_walks_after_rows(registry + progress + 1);
    pass(&state).await;
    assert!(state.engine.walks_stopping(), "the stop came during the pass");
    // A stop while planning tells no receiver to read again.
    assert!(
        invalidates_in(&seen.lock()).is_empty(),
        "CLAIM: no body sent holds an `invalidate`: {:?}",
        invalidates_in(&seen.lock())
    );
    for id in [first, second] {
        assert!(registered(&state, &id), "CLAIM: {id} is still registered (E1)");
    }
}

/// A foreign origin's entry, as a replicated write arrives.
fn foreign(
    origin: kimmy_core::NodeId,
    collection: kimmy_core::CollectionId,
    wall_ms: u64,
    n: i64,
) -> kimmy_core::OplogEntry {
    kimmy_core::OplogEntry {
        stamp: kimmy_core::Stamp::new(kimmy_core::Hlc::new(wall_ms, 0), origin, Epoch::ZERO),
        kind: kimmy_core::OpKind::Insert,
        collection,
        doc_id: Some(kimmy_core::DocId::Int64(n)),
        body: Some(bson::serialize_to_vec(&doc! { "_id": n }).unwrap()),
        meta: None,
    }
}

/// A progress record for `id` covering `origin` up to `through`, as another node
/// that delivered that far would have written it.
fn progress_covering(
    state: &kimmy_api::SharedState,
    id: &str,
    covered: &[(kimmy_core::NodeId, kimmy_core::Hlc)],
) {
    let meta = state
        .engine
        .create_system_collection("__kimmy", "__webhook_progress")
        .unwrap_or_else(|_| state.engine.get_collection("__kimmy", "__webhook_progress").unwrap());
    let mut delivered = bson::Document::new();
    for (node, through) in covered {
        delivered.insert(
            kimmy_core::Origin::new(*node, kimmy_core::Epoch::ZERO).to_string(),
            bson::Binary {
                subtype: bson::spec::BinarySubtype::Generic,
                bytes: through.to_bytes().to_vec(),
            },
        );
    }
    let record = format!("{id}:{}", covered[0].0);
    state.engine.insert(&meta, doc! { "_id": record, "delivered": delivered }).unwrap();
}

fn q_origin() -> kimmy_core::NodeId {
    kimmy_core::NodeId::from_bytes([0x11; 16])
}

/// The oplog entries on this node, for counting what an idle pass writes.
fn oplog_entries(state: &kimmy_api::SharedState) -> usize {
    state
        .engine
        .read_oplog_from(kimmy_core::Hlc::ZERO, 100_000, kimmy_storage::WalkScope::Background)
        .unwrap()
        .len()
}

/// A subscription taken over by a member that has not delivered for it keeps
/// delivering, however much of another member's history sits ahead of that
/// member's own first entry.
///
/// The resume point is the lowest point the subscription is behind at over every
/// origin the node holds. The new owner `R` has entries of its own (its progress
/// records are among them) that the subscription's progress, which only observes
/// what was delivered, has never covered, so the resume point is zero. The scan
/// from zero returns the oldest `BATCH * 4` entries of the whole oplog; with more
/// than that from one origin `Q` ahead of `R`'s first, the window holds nothing
/// that is still wanted, the pass finds the batch empty, and every later pass does
/// the same while the events `Q` wrote since sit beyond it.
///
/// Counts only: the events delivered, and the entries `R` appends while idle.
#[tokio::test]
async fn a_subscription_taken_over_behind_a_long_foreign_history_keeps_delivering() {
    const OLD: i64 = 300; // more than BATCH * 4 = 256
    const NEW: i64 = 5;
    let dir = tempfile::tempdir().unwrap();
    let state = state_for(&dir);
    let (addr, _seen, _hits) = receiver(200).await;
    let watched = state.engine.create_collection("shop", "orders").unwrap();
    let id = register(&state, &format!("http://{addr}/hook"), vec![]);

    // `Q`'s entries, all older than anything `R` has written, applied the way a
    // replicated write is.
    let q = q_origin();
    let base = kimmy_storage::physical_now_ms() - 600_000;
    for n in 0..OLD {
        state.engine.apply_remote(&watched, &foreign(q, watched.id, base + n as u64, n)).unwrap();
    }
    // Progress that covers `Q` up to what it had written, and nothing of `R`'s.
    progress_covering(&state, &id, &[(q, kimmy_core::Hlc::new(base + OLD as u64 - 1, 0))]);
    // What `Q` writes afterwards, which is what must still be delivered.
    for n in OLD..OLD + NEW {
        state.engine.apply_remote(&watched, &foreign(q, watched.id, base + n as u64, n)).unwrap();
    }

    // Passes under the default limits, whose progress heartbeat is a minute: an idle
    // pass writes nothing unless its resume point is that old.
    let mut backoff = dispatch::Backoff::default();
    let mut delivered_events = 0;
    for _ in 0..8 {
        delivered_events += pass_with(&state, &mut backoff).await.delivered;
    }
    assert_eq!(delivered_events, NEW as usize, "every event written after the progress arrives");

    // Idle from here: the entries `R` appends for its progress stay bounded.
    let before = oplog_entries(&state);
    for _ in 0..10 {
        assert_eq!(pass_with(&state, &mut backoff).await.delivered, 0);
    }
    let appended = oplog_entries(&state) - before;
    assert!(appended <= 2, "an idle subscription appended {appended} entries in 10 passes");

    // The heartbeat writes the position forward **once**, not twice: the write is an
    // entry of this node's that the position it records cannot hold, and a second pass
    // that wrote to catch up would leave one more behind. Passes 100 ms apart under a
    // one-second heartbeat, with what each appended: no two in a row, and at least one.
    let limits = dispatch::Limits {
        progress_heartbeat: std::time::Duration::from_millis(1000),
        ..Default::default()
    };
    let mut writes = Vec::new();
    for _ in 0..40 {
        let before = oplog_entries(&state);
        pass_under(&state, &mut backoff, limits).await;
        writes.push(oplog_entries(&state) - before);
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
    assert!(writes.iter().any(|w| *w > 0), "the heartbeat wrote: {writes:?}");
    assert!(
        writes.windows(2).all(|pair| pair[0] == 0 || pair[1] == 0),
        "no heartbeat writes on two passes in a row: {writes:?}"
    );
}

/// What the pass raises progress to is what this node **held when it read its
/// position**, never what the window happened to end at. An entry from a third
/// origin `X`, older than the window's end but newer than this node's position for
/// `X` when the pass began, arrives after the pass has run and must still be
/// delivered: the pass never saw it, so it cannot have covered it.
#[tokio::test]
async fn an_entry_that_arrives_behind_a_window_the_pass_has_gone_through_is_still_delivered() {
    const OLD: i64 = 300;
    let dir = tempfile::tempdir().unwrap();
    let state = state_for(&dir);
    let (addr, _seen, _hits) = receiver(200).await;
    let watched = state.engine.create_collection("shop", "orders").unwrap();
    let id = register(&state, &format!("http://{addr}/hook"), vec![]);

    let (q, x) = (q_origin(), kimmy_core::NodeId::from_bytes([0x22; 16]));
    let base = kimmy_storage::physical_now_ms() - 600_000;
    for n in 0..OLD {
        state.engine.apply_remote(&watched, &foreign(q, watched.id, base + n as u64, n)).unwrap();
    }
    // `X` has one entry, early in the window, which the progress already covers.
    let x_first = kimmy_core::Hlc::new(base + 10, 0);
    state.engine.apply_remote(&watched, &foreign(x, watched.id, base + 10, 1_000)).unwrap();
    progress_covering(
        &state,
        &id,
        &[(q, kimmy_core::Hlc::new(base + OLD as u64 - 1, 0)), (x, x_first)],
    );

    // Five of `Q`'s events newer than the progress, which the delivery path will carry
    // forward over every origin the node held, `X` among them.
    for n in OLD..OLD + 5 {
        state.engine.apply_remote(&watched, &foreign(q, watched.id, base + n as u64, n)).unwrap();
    }
    // Passes: the first goes through a window of the oldest 256 entries and delivers
    // nothing, a later one delivers the five, and each raises every origin the node
    // held to the lower of its own position and where the window ended.
    let mut backoff = dispatch::Backoff::default();
    let mut first = 0;
    for _ in 0..6 {
        first += pass_with(&state, &mut backoff).await.delivered;
    }
    assert_eq!(first, 5);

    // `X`'s entry arrives now: older than that window's end, above this node's
    // position for `X` when the pass read it.
    state.engine.apply_remote(&watched, &foreign(x, watched.id, base + 100, 1_001)).unwrap();
    let mut delivered = 0;
    for _ in 0..8 {
        delivered += pass_with(&state, &mut backoff).await.delivered;
    }
    assert_eq!(delivered, 1, "the late entry is delivered, and this run delivers no event twice");
}

/// Wanted entries that are sparse in a window, interleaved with an origin that has
/// none, keep being delivered as the window moves on: the origin with nothing wanted
/// in it is raised with the rest, so it does not pin the next scan at its floor.
#[tokio::test]
async fn sparse_wanted_entries_among_another_origins_history_do_not_pin_the_scan() {
    let dir = tempfile::tempdir().unwrap();
    let state = state_for(&dir);
    let (addr, _seen, _hits) = receiver(200).await;
    let watched = state.engine.create_collection("shop", "orders").unwrap();
    let busy = state.engine.create_collection("shop", "clicks").unwrap();
    let id = register(&state, &format!("http://{addr}/hook"), vec![]);

    // 300 of `Q`'s entries, every twentieth in the watched collection, and 300 of
    // `Z`'s, none of them: 600 entries, older than anything `R` wrote.
    let (q, z) = (q_origin(), kimmy_core::NodeId::from_bytes([0x33; 16]));
    let base = kimmy_storage::physical_now_ms() - 600_000;
    let mut wanted = 0;
    for n in 0..300i64 {
        let (meta, coll) = if n % 20 == 0 {
            wanted += 1;
            (&watched, watched.id)
        } else {
            (&busy, busy.id)
        };
        state.engine.apply_remote(meta, &foreign(q, coll, base + 2 * n as u64, n)).unwrap();
        state
            .engine
            .apply_remote(&busy, &foreign(z, busy.id, base + 2 * n as u64 + 1, 10_000 + n))
            .unwrap();
    }

    let mut backoff = dispatch::Backoff::default();
    let mut delivered = pass_with(&state, &mut backoff).await.delivered;
    assert!(delivered > 0, "the first window holds wanted entries");
    // After the first delivery, with no empty pass to help: the origin with nothing
    // wanted in the window was raised with the rest, so the next scan starts past it.
    let progress = dispatch::union_progress(&state, &id).unwrap();
    assert!(
        progress.get(kimmy_core::Origin::new(z, kimmy_core::Epoch::ZERO)) > kimmy_core::Hlc::ZERO,
        "the origin with nothing wanted in it was raised with the rest"
    );
    // Three windows hold the 600 entries; one pass each, and one to spare.
    for _ in 0..3 {
        delivered += pass_with(&state, &mut backoff).await.delivered;
    }
    assert_eq!(delivered, wanted, "every wanted entry arrives, past the first window");
}

/// A batch the cap cuts short covers only what it sent: the wanted entries behind
/// it in the same window are still to come, whatever origins they are from.
#[tokio::test]
async fn a_batch_cut_at_the_cap_does_not_cover_what_it_did_not_send() {
    const WANTED: i64 = 100; // more than one batch of 64
    let dir = tempfile::tempdir().unwrap();
    let state = state_for(&dir);
    let (addr, _seen, _hits) = receiver(200).await;
    let watched = state.engine.create_collection("shop", "orders").unwrap();
    register(&state, &format!("http://{addr}/hook"), vec![]);
    let (q, z) = (q_origin(), kimmy_core::NodeId::from_bytes([0x33; 16]));
    let base = kimmy_storage::physical_now_ms() - 600_000;
    for n in 0..WANTED {
        state
            .engine
            .apply_remote(&watched, &foreign(q, watched.id, base + 2 * n as u64, n))
            .unwrap();
        // Another origin's entries between them, in the same window, also wanted.
        state
            .engine
            .apply_remote(&watched, &foreign(z, watched.id, base + 2 * n as u64 + 1, 10_000 + n))
            .unwrap();
    }
    let mut backoff = dispatch::Backoff::default();
    let mut delivered = 0;
    for _ in 0..6 {
        delivered += pass_with(&state, &mut backoff).await.delivered;
    }
    assert_eq!(
        delivered,
        2 * WANTED as usize,
        "every wanted entry is delivered, and this run delivers none twice"
    );
}

/// Where a batch is cut at the cap, the end it covers is exactly the last entry it
/// sent: an entry of **another origin at the same stamp** that sorts after it is not
/// covered, and the next pass delivers it. A cut that claimed the whole stamp, under
/// an origin that sorts last, would raise that origin over an entry nobody sent.
#[tokio::test]
async fn a_batch_cut_at_the_cap_leaves_an_entry_of_another_origin_at_the_same_stamp() {
    const BEFORE: i64 = 63; // the 64th wanted entry shares its stamp with the 65th
    let dir = tempfile::tempdir().unwrap();
    let state = state_for(&dir);
    let (addr, _seen, _hits) = receiver(200).await;
    let watched = state.engine.create_collection("shop", "orders").unwrap();
    register(&state, &format!("http://{addr}/hook"), vec![]);
    let (q, z) = (q_origin(), kimmy_core::NodeId::from_bytes([0x33; 16]));
    let base = kimmy_storage::physical_now_ms() - 600_000;
    for n in 0..BEFORE {
        state.engine.apply_remote(&watched, &foreign(q, watched.id, base + n as u64, n)).unwrap();
    }
    // `Q`'s 64th and `Z`'s 65th, at one stamp: the oplog sorts `Q` first.
    let tie = base + BEFORE as u64;
    state.engine.apply_remote(&watched, &foreign(q, watched.id, tie, BEFORE)).unwrap();
    state.engine.apply_remote(&watched, &foreign(z, watched.id, tie, 10_000)).unwrap();

    let mut backoff = dispatch::Backoff::default();
    let first = pass_with(&state, &mut backoff).await.delivered;
    assert_eq!(first, 64, "the first batch is cut at the cap");
    let mut delivered = first;
    for _ in 0..4 {
        delivered += pass_with(&state, &mut backoff).await.delivered;
    }
    assert_eq!(delivered, 65, "the entry of the other origin at the same stamp arrives, too");
}

/// A subscription behind a long run of entries that are not its own walks it one
/// window per pass, however old the run and however often the node writes: the
/// pass that writes its position forward is not held back by having written a pass
/// ago, because a window that does not reach the oplog's end leaves the next window
/// to the next pass, and the position is what carries it there.
///
/// About 5,000 unwanted entries and one wanted one at the end, the default
/// heartbeat: counts only, the passes it takes and the one event.
#[tokio::test]
async fn a_long_run_of_entries_that_are_not_wanted_is_walked_one_window_per_pass() {
    const UNWANTED: i64 = 5_000;
    let dir = tempfile::tempdir().unwrap();
    let state = state_for(&dir);
    let (addr, _seen, _hits) = receiver(200).await;
    let watched = state.engine.create_collection("shop", "orders").unwrap();
    let busy = state.engine.create_collection("shop", "clicks").unwrap();
    register(&state, &format!("http://{addr}/hook"), vec![]);
    let q = q_origin();
    let base = kimmy_storage::physical_now_ms() - 3_600_000;
    for n in 0..UNWANTED {
        state.engine.apply_remote(&busy, &foreign(q, busy.id, base + n as u64, n)).unwrap();
    }
    state
        .engine
        .apply_remote(&watched, &foreign(q, watched.id, base + UNWANTED as u64, UNWANTED))
        .unwrap();

    // Twenty windows of 256 cover 5,000 entries; a few passes more for the one that
    // reaches the wanted entry and the one that delivers it.
    let mut backoff = dispatch::Backoff::default();
    let mut delivered = 0;
    let mut passes = 0;
    while delivered == 0 && passes < 20 + 4 {
        delivered += pass_with(&state, &mut backoff).await.delivered;
        passes += 1;
    }
    assert_eq!(delivered, 1, "the wanted entry is delivered within {passes} passes");
}

/// The listed subscription `id` of `shop.orders`, as `GET .../webhooks` answers it.
fn listed(state: &kimmy_api::SharedState, id: &str) -> serde_json::Value {
    let auth = kimmy_api::state::Auth(kimmy_auth::Principal::new(
        "root",
        vec![kimmy_auth::Grant::superuser()],
    ));
    let all = list(state, &auth, "shop", "orders").expect("CLAIM: the listing");
    all["webhooks"]
        .as_array()
        .and_then(|hooks| hooks.iter().find(|hook| hook["id"] == serde_json::json!(id)))
        .cloned()
        .expect("CLAIM: the subscription is listed")
}

/// API-1: a caller registers a receiver that keeps a token. Through the real path: the body decoded as the API decodes
/// it, then `webhooks::register`. CLAIMS: the registration is taken (at a8da0d2a the request refuses the field, and
/// the API answers 422, `WrongShape`); the receiver is sent the document it was registered to be sent; the listing
/// says it keeps a token.
#[tokio::test]
async fn a_registration_that_carries_receiver_token_is_sent_the_document() {
    let dir = tempfile::tempdir().unwrap();
    let state = state_for(&dir);
    let (addr, seen, _) = receiver(200).await;
    let coll = state.engine.create_collection("shop", "orders").unwrap();

    let request = registration(serde_json::json!({ "url": format!("http://{addr}/hook"), "receiverToken": true }))
        .unwrap_or_else(|e| {
            panic!("CLAIM: a registration that carries `receiverToken: true` is taken (else the API answers 422): {e}")
        });
    let registered = register_through_the_api(&state, &request).await;
    let id = registered["id"].as_str().expect("CLAIM: the registration names its id").to_string();

    state.engine.insert(&coll, doc! { "_id": 1, "item": "api1-kept-widget" }).unwrap();
    assert_eq!(pass(&state).await.delivered, 1, "CLAIM: the insert is delivered");
    let body: serde_json::Value = serde_json::from_str(&seen.lock()[0].body).unwrap();
    assert_eq!(
        body["events"][0]["fullDocument"],
        serde_json::json!({ "_id": 1, "item": "api1-kept-widget" }),
        "CLAIM: the receiver registered with `receiverToken: true` is sent the document: {body}"
    );
    assert_eq!(
        listed(&state, &id)["receiverToken"],
        serde_json::json!(true),
        "CLAIM: the listing says the receiver keeps a token"
    );
}

/// API-1g, a GUARD: a registration that does not carry `receiverToken` keeps no token. CLAIMS: the stored
/// subscription reads as keeping none (what the dispatcher reads, a missing field as `false`), and the listing does
/// not say it keeps one.
#[tokio::test]
async fn a_registration_without_receiver_token_keeps_none() {
    let dir = tempfile::tempdir().unwrap();
    let state = state_for(&dir);
    state.engine.create_collection("shop", "orders").unwrap();

    let request = registration(serde_json::json!({ "url": "http://127.0.0.1:9/hook" }))
        .expect("CLAIM: a registration of a url alone is taken");
    let registered = register_through_the_api(&state, &request).await;
    let id = registered["id"].as_str().expect("CLAIM: the registration names its id").to_string();

    let registry = state.engine.get_collection("__kimmy", "__webhooks").unwrap();
    let stored = state
        .engine
        .get(&registry, &kimmy_core::DocId::String(id.clone()))
        .unwrap()
        .expect("CLAIM: the subscription is stored");
    assert!(
        !stored.get_bool("receiverToken").unwrap_or(false),
        "CLAIM: the subscription keeps no token: {stored:?}"
    );
    assert_ne!(
        listed(&state, &id)["receiverToken"],
        serde_json::json!(true),
        "CLAIM: the listing does not say it keeps a token"
    );
}

/// WH-7's refusal leg, a GUARD: an `invalidate` is sent whatever `operations` lists, so a registration may not name it.
/// It is refused as an unknown operation, at the decode or at the registration. CLAIMS: the registration is refused,
/// and no subscription is stored.
#[tokio::test]
async fn a_registration_naming_invalidate_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let state = state_for(&dir);
    state.engine.create_collection("shop", "orders").unwrap();

    let body =
        serde_json::json!({ "url": "http://127.0.0.1:9/hook", "operations": ["invalidate"] });
    let refused = match registration(body) {
        Err(_) => true,
        Ok(request) => {
            let auth = kimmy_api::state::Auth(kimmy_auth::Principal::new(
                "root",
                vec![kimmy_auth::Grant::superuser()],
            ));
            kimmy_api::webhooks::register(
                &state,
                &auth,
                "shop",
                "orders",
                &request,
                &EgressPolicy::new(WEBHOOKS, vec!["127.0.0.1".into()]),
            )
            .await
            .is_err()
        }
    };
    assert!(refused, "CLAIM: a registration that names `invalidate` in `operations` is refused");
    let stored = state.engine.get_collection("__kimmy", "__webhooks").ok().map_or(0, |registry| {
        let mut n = 0;
        state
            .engine
            .for_each_doc(&registry, kimmy_storage::WalkScope::Background, |_, _| {
                n += 1;
                Ok(true)
            })
            .unwrap();
        n
    });
    assert_eq!(stored, 0, "CLAIM: no subscription is stored");
}

/// `dispatch::run` drains a deep backlog across multiple batches within a single tick rather than
/// sleeping 2 s after every 64-event batch (the old ~32 events/s / ~128 rows/s ceiling).
#[tokio::test]
async fn the_dispatcher_loop_drains_over_a_thousand_events_without_sleeping_per_batch() {
    const TOTAL: i64 = 1_200;
    let dir = tempfile::tempdir().unwrap();
    let state = state_for(&dir);
    let (addr, seen, _hits) = receiver(200).await;
    register(&state, &format!("http://{addr}/hook"), vec!["insert"]);

    let coll = state.engine.create_collection("shop", "orders").unwrap();
    for i in 0..TOTAL {
        state.engine.insert(&coll, doc! { "_id": i, "v": i }).unwrap();
    }

    let handle = tokio::spawn(dispatch::run(
        state.clone(),
        EgressPolicy::new(WEBHOOKS, vec!["127.0.0.1".into()]),
        me(),
        None,
        dispatch::Limits::default(),
        dispatch::client(&EgressPolicy::new(WEBHOOKS, vec!["127.0.0.1".into()])).unwrap(),
        kimmy_task::Shutdown::new(),
    ));

    // At the old 64 events per 2 s tick, 1,200 events took ~38 s. With bounded multi-batch
    // draining, this finishes in well under 10 s even on a loaded CI runner (nearly 4x faster
    // than the old ceiling).
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(10);
    let mut delivered = 0usize;
    while tokio::time::Instant::now() < deadline {
        delivered = seen
            .lock()
            .iter()
            .filter_map(|r| serde_json::from_str::<serde_json::Value>(&r.body).ok())
            .filter_map(|b| b.get("events").and_then(|e| e.as_array()).map(Vec::len))
            .sum();
        if delivered >= TOTAL as usize {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(25)).await;
    }
    handle.abort();
    assert_eq!(
        delivered, TOTAL as usize,
        "dispatch::run must drain {TOTAL} events well under 10 s, got {delivered}"
    );
}

// ---------------------------------------------------------------------------
// Dead-letter / give-up policy (`maxAttempts` + optional `deadLetterCollection`)
// ---------------------------------------------------------------------------

/// A receiver whose HTTP response status can be switched between passes, and that
/// validates `from`/`to` tokens for keeping subscriptions (`receiverToken: true`).
async fn switchable_receiver(
    initial_status: u16,
) -> (
    std::net::SocketAddr,
    Arc<std::sync::atomic::AtomicU16>,
    Arc<Mutex<Vec<Received>>>,
    Arc<AtomicUsize>,
) {
    let status = Arc::new(std::sync::atomic::AtomicU16::new(initial_status));
    let seen: Arc<Mutex<Vec<Received>>> = Arc::default();
    let hits = Arc::new(AtomicUsize::new(0));
    let held_token: Arc<Mutex<String>> = Arc::default();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();

    let status_bg = Arc::clone(&status);
    let recorded = Arc::clone(&seen);
    let counted = Arc::clone(&hits);
    let token_bg = Arc::clone(&held_token);
    tokio::spawn(async move {
        while let Ok((mut stream, _)) = listener.accept().await {
            let status_bg = Arc::clone(&status_bg);
            let recorded = Arc::clone(&recorded);
            let counted = Arc::clone(&counted);
            let token_bg = Arc::clone(&token_bg);
            tokio::spawn(async move {
                let mut raw = Vec::new();
                let mut buf = [0u8; 4096];
                let mut parsed_body = String::new();
                loop {
                    let n = match stream.read(&mut buf).await {
                        Ok(0) | Err(_) => break,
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
                            let header = |name: &str| {
                                head.lines()
                                    .find_map(|l| {
                                        let (k, v) = l.split_once(':')?;
                                        (k.trim().eq_ignore_ascii_case(name))
                                            .then(|| v.trim().to_string())
                                    })
                                    .unwrap_or_default()
                            };
                            parsed_body = body[..len].to_string();
                            recorded.lock().push(Received {
                                body: parsed_body.clone(),
                                signature: header("x-kimmy-signature"),
                                timestamp: header("x-kimmy-timestamp"),
                                event_id: header("x-kimmy-event-id"),
                            });
                            counted.fetch_add(1, Ordering::Relaxed);
                            break;
                        }
                    }
                }
                let code = status_bg.load(Ordering::SeqCst);
                let mut reply_status = code;
                let mut echo = String::new();
                if (200..300).contains(&code)
                    && let Ok(val) = serde_json::from_str::<serde_json::Value>(&parsed_body)
                    && let (Some(from), Some(to)) = (
                        val.get("from").and_then(|v| v.as_str()),
                        val.get("to").and_then(|v| v.as_str()),
                    )
                {
                    let mut held = token_bg.lock();
                    if held.as_str() == from {
                        *held = to.to_string();
                        echo = format!("X-Kimmy-Token: {to}\r\n");
                    } else {
                        reply_status = 412;
                        let named = if held.is_empty() { "none" } else { held.as_str() };
                        echo = format!("X-Kimmy-Token: {named}\r\n");
                    }
                }
                let response = format!(
                    "HTTP/1.1 {reply_status} X\r\n{echo}Content-Length: 0\r\nConnection: close\r\n\r\n"
                );
                let _ = stream.write_all(response.as_bytes()).await;
            });
        }
    });

    (addr, status, seen, hits)
}

fn dlq_docs(state: &kimmy_api::SharedState, db: &str, coll: &str) -> Vec<bson::Document> {
    let Ok(meta) = state.engine.get_collection(db, coll) else {
        return Vec::new();
    };
    let mut out = Vec::new();
    state
        .engine
        .for_each_doc(&meta, kimmy_storage::WalkScope::Background, |_id, doc| {
            out.push(doc);
            Ok(true)
        })
        .unwrap();
    out
}

fn auth_with(grants: Vec<kimmy_auth::Grant>) -> kimmy_api::state::Auth {
    kimmy_api::state::Auth(kimmy_auth::Principal::new("tester", grants))
}

#[tokio::test]
async fn dlq_validation_and_rbac_match_out_and_merge_semantics() {
    use axum::http::StatusCode;
    use kimmy_auth::{Action, Grant};

    let dir = tempfile::tempdir().unwrap();
    let state = state_for(&dir);
    state.engine.create_collection("shop", "orders").unwrap();
    state.engine.create_collection("shop", "existing_dlq").unwrap();
    let policy = EgressPolicy::new(WEBHOOKS, vec!["127.0.0.1".into()]);
    let root = auth_with(vec![Grant::superuser()]);

    // 1. maxAttempts: 0 -> 400
    let req = registration(serde_json::json!({
        "url": "http://127.0.0.1:9/hook",
        "maxAttempts": 0
    }))
    .unwrap();
    let err = kimmy_api::webhooks::register(&state, &root, "shop", "orders", &req, &policy)
        .await
        .unwrap_err();
    assert_eq!(err.status, StatusCode::BAD_REQUEST, "{}", err.message);

    // 2. deadLetterCollection without maxAttempts -> 400
    let req = registration(serde_json::json!({
        "url": "http://127.0.0.1:9/hook",
        "deadLetterCollection": "existing_dlq"
    }))
    .unwrap();
    let err = kimmy_api::webhooks::register(&state, &root, "shop", "orders", &req, &policy)
        .await
        .unwrap_err();
    assert_eq!(err.status, StatusCode::BAD_REQUEST, "{}", err.message);

    // 3. System, vector shadow, stage, recreation, invalid, and self-targeting DLQ names -> 400
    for bad in [
        "__kimmy",
        "__internal",
        "orders.__vectors",
        "orders.__stg.0a1b",
        "orders.__rc.0a1b",
        "bad/name",
        "orders",
    ] {
        let req = registration(serde_json::json!({
            "url": "http://127.0.0.1:9/hook",
            "maxAttempts": 3,
            "deadLetterCollection": bad
        }))
        .unwrap();
        let err = kimmy_api::webhooks::register(&state, &root, "shop", "orders", &req, &policy)
            .await
            .unwrap_err();
        assert_eq!(err.status, StatusCode::BAD_REQUEST, "dlq={bad}: {}", err.message);
    }

    // 4. Existing DLQ without `write` -> 403
    let webhook_only = auth_with(vec![Grant::new("shop", "orders", vec![Action::Webhook])]);
    let req_existing = registration(serde_json::json!({
        "url": "http://127.0.0.1:9/hook",
        "maxAttempts": 3,
        "deadLetterCollection": "existing_dlq"
    }))
    .unwrap();
    let err = kimmy_api::webhooks::register(
        &state,
        &webhook_only,
        "shop",
        "orders",
        &req_existing,
        &policy,
    )
    .await
    .unwrap_err();
    assert_eq!(err.status, StatusCode::FORBIDDEN, "{}", err.message);

    // 5. Existing DLQ with `write` -> 200
    let webhook_and_write = auth_with(vec![
        Grant::new("shop", "orders", vec![Action::Webhook]),
        Grant::new("shop", "existing_dlq", vec![Action::Write]),
    ]);
    let ok = kimmy_api::webhooks::register(
        &state,
        &webhook_and_write,
        "shop",
        "orders",
        &req_existing,
        &policy,
    )
    .await
    .unwrap();
    let hook_id = ok["id"].as_str().unwrap().to_string();

    // 6. Missing DLQ with `write`-only (no `ddl`) -> 403 and collection is NOT created
    let webhook_and_write_missing = auth_with(vec![
        Grant::new("shop", "orders", vec![Action::Webhook]),
        Grant::new("shop", "created_dlq", vec![Action::Write]),
    ]);
    let req_missing = registration(serde_json::json!({
        "url": "http://127.0.0.1:9/hook",
        "maxAttempts": 3,
        "deadLetterCollection": "created_dlq"
    }))
    .unwrap();
    let err = kimmy_api::webhooks::register(
        &state,
        &webhook_and_write_missing,
        "shop",
        "orders",
        &req_missing,
        &policy,
    )
    .await
    .unwrap_err();
    assert_eq!(err.status, StatusCode::FORBIDDEN, "{}", err.message);
    assert!(
        state.engine.get_collection("shop", "created_dlq").is_err(),
        "denied request must not create missing DLQ collection"
    );

    // 7. Missing DLQ with `write` + `ddl` -> 200 and collection IS created
    let webhook_write_ddl = auth_with(vec![
        Grant::new("shop", "orders", vec![Action::Webhook]),
        Grant::new("shop", "created_dlq", vec![Action::Write, Action::Ddl]),
    ]);
    kimmy_api::webhooks::register(
        &state,
        &webhook_write_ddl,
        "shop",
        "orders",
        &req_missing,
        &policy,
    )
    .await
    .unwrap();
    assert!(
        state.engine.get_collection("shop", "created_dlq").is_ok(),
        "authorized registration must create missing DLQ collection"
    );

    // 8. PATCH validation: clearing maxAttempts while deadLetterCollection stays -> 400
    let clear_max_only: kimmy_api::webhooks::UpdateRequest =
        serde_json::from_value(serde_json::json!({ "maxAttempts": null })).unwrap();
    let err = kimmy_api::webhooks::update(
        &state,
        &root,
        "shop",
        "orders",
        &hook_id,
        &clear_max_only,
        &policy,
    )
    .await
    .unwrap_err();
    assert_eq!(err.status, StatusCode::BAD_REQUEST, "{}", err.message);

    // 9. PATCH clearing deadLetterCollection alone keeps maxAttempts
    let clear_dlq: kimmy_api::webhooks::UpdateRequest =
        serde_json::from_value(serde_json::json!({ "deadLetterCollection": null })).unwrap();
    let updated =
        kimmy_api::webhooks::update(&state, &root, "shop", "orders", &hook_id, &clear_dlq, &policy)
            .await
            .unwrap();
    assert_eq!(updated["maxAttempts"], 3);
    assert!(updated.get("deadLetterCollection").is_none());

    // 10. PATCH clearing maxAttempts now succeeds
    let updated = kimmy_api::webhooks::update(
        &state,
        &root,
        "shop",
        "orders",
        &hook_id,
        &clear_max_only,
        &policy,
    )
    .await
    .unwrap();
    assert!(updated.get("maxAttempts").is_none());

    // 11. PATCH setting deadLetterCollection without maxAttempts -> 400
    let set_dlq_only: kimmy_api::webhooks::UpdateRequest =
        serde_json::from_value(serde_json::json!({ "deadLetterCollection": "existing_dlq" }))
            .unwrap();
    let err = kimmy_api::webhooks::update(
        &state,
        &root,
        "shop",
        "orders",
        &hook_id,
        &set_dlq_only,
        &policy,
    )
    .await
    .unwrap_err();
    assert_eq!(err.status, StatusCode::BAD_REQUEST, "{}", err.message);

    // 12. PATCH setting both maxAttempts and a missing DLQ without `ddl` -> 403
    let set_both_missing: kimmy_api::webhooks::UpdateRequest = serde_json::from_value(
        serde_json::json!({ "maxAttempts": 2, "deadLetterCollection": "patch_dlq" }),
    )
    .unwrap();
    let write_patch_only = auth_with(vec![
        Grant::new("shop", "orders", vec![Action::Webhook]),
        Grant::new("shop", "patch_dlq", vec![Action::Write]),
    ]);
    let err = kimmy_api::webhooks::update(
        &state,
        &write_patch_only,
        "shop",
        "orders",
        &hook_id,
        &set_both_missing,
        &policy,
    )
    .await
    .unwrap_err();
    assert_eq!(err.status, StatusCode::FORBIDDEN, "{}", err.message);
    assert!(state.engine.get_collection("shop", "patch_dlq").is_err());

    // 13. PATCH with root creates `patch_dlq` and updates both fields
    let updated = kimmy_api::webhooks::update(
        &state,
        &root,
        "shop",
        "orders",
        &hook_id,
        &set_both_missing,
        &policy,
    )
    .await
    .unwrap();
    assert_eq!(updated["maxAttempts"], 2);
    assert_eq!(updated["deadLetterCollection"], "patch_dlq");
    assert!(state.engine.get_collection("shop", "patch_dlq").is_ok());
}

#[tokio::test]
async fn failing_receiver_hits_max_attempts_dead_letters_and_delivers_next_healthy_event() {
    let dir = tempfile::tempdir().unwrap();
    let state = state_for(&dir);
    let orders = state.engine.create_collection("shop", "orders").unwrap();
    let (addr, status, seen, hits) = switchable_receiver(500).await;

    let req = registration(serde_json::json!({
        "url": format!("http://{addr}/hook"),
        "maxAttempts": 3,
        "deadLetterCollection": "orders_dlq"
    }))
    .unwrap();
    let created = register_through_the_api(&state, &req).await;
    let id = created["id"].as_str().unwrap().to_string();

    state.engine.insert(&orders, doc! { "_id": "poison-1", "sku": "bad" }).unwrap();

    let mut backoff = dispatch::Backoff::default();
    // Attempts 1 and 2 fail and stay in backoff without dead-lettering or advancing progress.
    let p1 = pass_with(&state, &mut backoff).await;
    assert_eq!(p1.failed, 1);
    assert_eq!(p1.dead_lettered, 0);
    assert!(dlq_docs(&state, "shop", "orders_dlq").is_empty());

    backoff.expire_delay(&id);
    let p2 = pass_with(&state, &mut backoff).await;
    assert_eq!(p2.failed, 1);
    assert_eq!(p2.dead_lettered, 0);
    assert!(dlq_docs(&state, "shop", "orders_dlq").is_empty());

    // Attempt 3 reaches maxAttempts -> dead-lettered once, metric incremented, progress advances.
    backoff.expire_delay(&id);
    let p3 = pass_with(&state, &mut backoff).await;
    assert_eq!(p3.failed, 1);
    assert_eq!(p3.dead_lettered, 1);
    assert_eq!(backoff.failure_count(&id), 0, "backoff must reset after give-up");

    let dlq = dlq_docs(&state, "shop", "orders_dlq");
    assert_eq!(dlq.len(), 1, "expected 1 DLQ doc: {dlq:?}");
    let d = &dlq[0];
    let stamp = d.get_str("eventStamp").unwrap();
    assert_eq!(d.get_str("_id").unwrap(), format!("dlq:{id}:{stamp}"));
    assert_eq!(d.get_str("subscriptionId").unwrap(), id);
    assert_eq!(d.get_str("sourceCollection").unwrap(), "orders");
    assert_eq!(d.get_str("operationType").unwrap(), "insert");
    assert_eq!(d.get_document("documentKey").unwrap().get_str("_id").unwrap(), "poison-1");
    assert_eq!(d.get_document("document").unwrap().get_str("sku").unwrap(), "bad");
    assert_eq!(d.get_i64("attempts").unwrap(), 3);
    assert_eq!(d.get_i32("lastStatus").unwrap(), 500);
    assert!(d.get_str("lastError").unwrap().contains("500"));
    assert!(d.get_i64("deadLetteredAt").unwrap() > 0);

    let metrics_text = state.metrics.render();
    assert!(
        metrics_text.contains("kimmy_webhook_dead_lettered_total 1\n"),
        "expected dead_lettered metric = 1:\n{metrics_text}"
    );
    assert!(
        metrics_text.contains("kimmy_webhook_dropped_total 0\n"),
        "expected dropped metric = 0:\n{metrics_text}"
    );

    // Receiver recovers -> next healthy event is delivered cleanly without re-sending the poison doc.
    status.store(200, Ordering::SeqCst);
    seen.lock().clear();
    let before_hits = hits.load(Ordering::SeqCst);
    state.engine.insert(&orders, doc! { "_id": "healthy-2", "sku": "good" }).unwrap();
    let p4 = pass_with(&state, &mut backoff).await;
    assert_eq!(p4.delivered, 1);
    assert_eq!(hits.load(Ordering::SeqCst), before_hits + 1);
    let body = seen.lock()[0].body.clone();
    assert!(body.contains("healthy-2"), "{body}");
    assert!(!body.contains("poison-1"), "poison event must not be re-sent: {body}");

    // Delete event reaching maxAttempts dead-letters with `document: null`.
    status.store(502, Ordering::SeqCst);
    state.engine.delete(&orders, &kimmy_core::DocId::String("healthy-2".into())).unwrap();
    for _ in 0..3 {
        backoff.expire_delay(&id);
        pass_with(&state, &mut backoff).await;
    }
    let dlq = dlq_docs(&state, "shop", "orders_dlq");
    assert_eq!(dlq.len(), 2, "expected 2 DLQ docs: {dlq:?}");
    let del_doc = dlq.iter().find(|d| d.get_str("operationType").ok() == Some("delete")).unwrap();
    assert_eq!(del_doc.get_document("documentKey").unwrap().get_str("_id").unwrap(), "healthy-2");
    assert_eq!(del_doc.get("document"), Some(&bson::Bson::Null));
    assert_eq!(del_doc.get_i32("lastStatus").unwrap(), 502);
}

#[tokio::test]
async fn keeping_receiver_advances_cleanly_after_dead_lettering_without_412_loop() {
    let dir = tempfile::tempdir().unwrap();
    let state = state_for(&dir);
    let orders = state.engine.create_collection("shop", "orders").unwrap();
    let (addr, status, seen, _) = switchable_receiver(200).await;

    let req = registration(serde_json::json!({
        "url": format!("http://{addr}/hook"),
        "receiverToken": true,
        "maxAttempts": 2,
        "deadLetterCollection": "orders_dlq"
    }))
    .unwrap();
    let created = register_through_the_api(&state, &req).await;
    let id = created["id"].as_str().unwrap().to_string();

    let mut backoff = dispatch::Backoff::default();
    // 1. Healthy event establishes a receiver token.
    state.engine.insert(&orders, doc! { "_id": "ok-1", "v": 1 }).unwrap();
    assert_eq!(pass_with(&state, &mut backoff).await.delivered, 1);

    // 2. Poison event fails twice -> dead-lettered, coverage advances while keeping the receiver's held token.
    status.store(500, Ordering::SeqCst);
    state.engine.insert(&orders, doc! { "_id": "poison-2", "v": 2 }).unwrap();
    assert_eq!(pass_with(&state, &mut backoff).await.dead_lettered, 0);
    backoff.expire_delay(&id);
    let give_up = pass_with(&state, &mut backoff).await;
    assert_eq!(give_up.dead_lettered, 1);
    assert_eq!(dlq_docs(&state, "shop", "orders_dlq").len(), 1);

    // 3. Receiver recovers -> next healthy event arrives with the receiver's still-held `from` token (no 412 rewind!).
    status.store(200, Ordering::SeqCst);
    seen.lock().clear();
    state.engine.insert(&orders, doc! { "_id": "ok-3", "v": 3 }).unwrap();
    let next = pass_with(&state, &mut backoff).await;
    assert_eq!(next.refused, 0, "must not trigger 412 token mismatch after dead-lettering");
    assert_eq!(next.delivered, 1);
    let body = &seen.lock()[0].body;
    assert!(body.contains("ok-3"), "{body}");
    assert!(!body.contains("poison-2"), "{body}");
}

#[tokio::test]
async fn failing_receiver_without_dlq_logs_warn_increments_dropped_and_advances() {
    use tracing::instrument::WithSubscriber;

    #[derive(Clone, Default)]
    struct Buf(Arc<parking_lot::Mutex<Vec<u8>>>);
    impl std::io::Write for Buf {
        fn write(&mut self, b: &[u8]) -> std::io::Result<usize> {
            self.0.lock().extend_from_slice(b);
            Ok(b.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    let dir = tempfile::tempdir().unwrap();
    let state = state_for(&dir);
    let orders = state.engine.create_collection("shop", "orders").unwrap();
    let (addr, status, seen, _) = switchable_receiver(503).await;

    let req = registration(serde_json::json!({
        "url": format!("http://{addr}/hook"),
        "maxAttempts": 2
    }))
    .unwrap();
    let created = register_through_the_api(&state, &req).await;
    let id = created["id"].as_str().unwrap().to_string();

    state.engine.insert(&orders, doc! { "_id": "drop-1", "v": 1 }).unwrap();

    let buf = Buf::default();
    let subscriber = tracing_subscriber::fmt()
        .with_writer({
            let b = buf.clone();
            move || b.clone()
        })
        .with_ansi(false)
        .with_max_level(tracing::Level::WARN)
        .finish();
    let _not_alone = tracing::Dispatch::new(tracing::subscriber::NoSubscriber::default());

    let mut backoff = dispatch::Backoff::default();
    let (p1, p2) = async {
        let p1 = pass_with(&state, &mut backoff).await;
        backoff.expire_delay(&id);
        let p2 = pass_with(&state, &mut backoff).await;
        (p1, p2)
    }
    .with_subscriber(subscriber)
    .await;

    assert_eq!(p1.dropped, 0);
    assert_eq!(p2.dropped, 1);
    assert_eq!(backoff.failure_count(&id), 0);

    let logs = String::from_utf8_lossy(&buf.0.lock()).into_owned();
    assert!(
        logs.contains(
            "webhook event dropped after reaching maxAttempts with no deadLetterCollection"
        ),
        "expected WARN drop log:\n{logs}"
    );
    assert!(logs.contains(&id), "drop log must name subscription: {logs}");
    assert!(logs.contains("503"), "drop log must include last error/status: {logs}");

    let metrics_text = state.metrics.render();
    assert!(
        metrics_text.contains("kimmy_webhook_dropped_total 1\n"),
        "expected dropped metric = 1:\n{metrics_text}"
    );
    assert!(metrics_text.contains("kimmy_webhook_dead_lettered_total 0\n"));

    // Next healthy event delivers cleanly.
    status.store(200, Ordering::SeqCst);
    seen.lock().clear();
    state.engine.insert(&orders, doc! { "_id": "healthy-2", "v": 2 }).unwrap();
    let p3 = pass_with(&state, &mut backoff).await;
    assert_eq!(p3.delivered, 1);
    assert!(seen.lock()[0].body.contains("healthy-2"));
}

#[tokio::test]
async fn absent_max_attempts_preserves_unbounded_retry_until_receiver_recovers() {
    let dir = tempfile::tempdir().unwrap();
    let state = state_for(&dir);
    let orders = state.engine.create_collection("shop", "orders").unwrap();
    let (addr, status, seen, _) = switchable_receiver(500).await;

    let req = registration(serde_json::json!({ "url": format!("http://{addr}/hook") })).unwrap();
    let created = register_through_the_api(&state, &req).await;
    let id = created["id"].as_str().unwrap().to_string();

    state.engine.insert(&orders, doc! { "_id": "retry-1", "v": 1 }).unwrap();

    let mut backoff = dispatch::Backoff::default();
    for attempt in 1..=5 {
        backoff.expire_delay(&id);
        let out = pass_with(&state, &mut backoff).await;
        assert_eq!(out.failed, 1, "attempt {attempt}");
        assert_eq!(out.dead_lettered, 0, "attempt {attempt}");
        assert_eq!(out.dropped, 0, "attempt {attempt}");
        assert_eq!(backoff.failure_count(&id), attempt);
    }

    // Receiver recovers -> event is delivered, never dropped.
    status.store(200, Ordering::SeqCst);
    seen.lock().clear();
    backoff.expire_delay(&id);
    let ok = pass_with(&state, &mut backoff).await;
    assert_eq!(ok.delivered, 1);
    assert!(seen.lock()[0].body.contains("retry-1"));
}

#[tokio::test]
async fn concurrent_owners_giving_up_on_the_same_event_deduplicate_to_one_dlq_document() {
    let dir_a = tempfile::tempdir().unwrap();
    let dir_b = tempfile::tempdir().unwrap();
    let state_a = state_for(&dir_a);
    let state_b = state_for(&dir_b);
    let orders_a = state_a.engine.create_collection("shop", "orders").unwrap();
    let (addr, _status, _seen, _) = switchable_receiver(500).await;

    let req = registration(serde_json::json!({
        "url": format!("http://{addr}/hook"),
        "maxAttempts": 1,
        "deadLetterCollection": "orders_dlq"
    }))
    .unwrap();
    let created = register_through_the_api(&state_a, &req).await;
    let id = created["id"].as_str().unwrap().to_string();

    // Insert one poison event on node A and replicate everything (collections, webhook, event) to node B.
    state_a.engine.insert(&orders_a, doc! { "_id": "shared-poison", "v": 99 }).unwrap();
    let sync = |from: &kimmy_api::SharedState, to: &kimmy_api::SharedState| {
        let theirs = from.engine.version_vector().unwrap();
        let window = from
            .engine
            .entries_for_peer(kimmy_core::Hlc::ZERO, 1000, kimmy_storage::WalkScope::Background)
            .unwrap();
        to.engine
            .apply_peer_batch(&theirs, &window.entries, window.scanned_to, window.exhausted)
            .unwrap();
    };
    sync(&state_a, &state_b);

    // Both owners (node A and node B) give up on the same event independently (simulating split ownership during failover).
    let client =
        reqwest::Client::builder().redirect(reqwest::redirect::Policy::none()).build().unwrap();
    let policy = EgressPolicy::new(WEBHOOKS, vec!["127.0.0.1".into()]);
    let node_a = state_a.engine.node_id();
    let node_b = state_b.engine.node_id();

    let out_a = dispatch::dispatch_once(
        &state_a,
        &client,
        &policy,
        node_a,
        &BTreeSet::new(),
        &mut dispatch::Backoff::default(),
        dispatch::Limits::default(),
    )
    .await;
    let out_b = dispatch::dispatch_once(
        &state_b,
        &client,
        &policy,
        node_b,
        &BTreeSet::new(),
        &mut dispatch::Backoff::default(),
        dispatch::Limits::default(),
    )
    .await;
    assert_eq!(out_a.dead_lettered, 1);
    assert_eq!(out_b.dead_lettered, 1);

    let dlq_a_before = dlq_docs(&state_a, "shop", "orders_dlq");
    let dlq_b_before = dlq_docs(&state_b, "shop", "orders_dlq");
    assert_eq!(dlq_a_before.len(), 1);
    assert_eq!(dlq_b_before.len(), 1);
    assert_eq!(
        dlq_a_before[0].get_str("_id").unwrap(),
        dlq_b_before[0].get_str("_id").unwrap(),
        "both owners must mint the exact same deterministic DLQ _id"
    );

    // Replicate B -> A and A -> B: both converge to ONE DLQ document, never two!
    sync(&state_b, &state_a);
    sync(&state_a, &state_b);

    assert_eq!(dlq_docs(&state_a, "shop", "orders_dlq").len(), 1);
    assert_eq!(dlq_docs(&state_b, "shop", "orders_dlq").len(), 1);

    // Also verify same-member dedup when a second give-up runs against a DLQ that already holds the doc
    // (for example, a crash after DLQ write before progress write, or replicated DLQ before local progress):
    let prog = state_a.engine.get_collection("__kimmy", "__webhook_progress").unwrap();
    // Reset progress back to registration seed (removing peer progress too) so the same event is attempted again on node A.
    let reg_doc = state_a
        .engine
        .get(&prog, &kimmy_core::DocId::String(format!("registered:{id}")))
        .unwrap()
        .unwrap();
    let _ = state_a.engine.delete(&prog, &kimmy_core::DocId::String(format!("{id}:{node_b}")));
    let own_key = kimmy_core::DocId::String(format!("{id}:{node_a}"));
    let mut rewound = doc! { "_id": format!("{id}:{node_a}") };
    rewound.insert("delivered", reg_doc.get_document("delivered").unwrap().clone());
    state_a.engine.replace(&prog, &own_key, rewound, true).unwrap();

    let retry = dispatch::dispatch_once(
        &state_a,
        &client,
        &policy,
        node_a,
        &BTreeSet::new(),
        &mut dispatch::Backoff::default(),
        dispatch::Limits::default(),
    )
    .await;
    assert_eq!(retry.failed, 1);
    assert_eq!(
        retry.dead_lettered, 0,
        "existing deterministic _id must deduplicate without double-writing"
    );
    assert_eq!(dlq_docs(&state_a, "shop", "orders_dlq").len(), 1);
}

#[tokio::test]
async fn dlq_write_failure_does_not_advance_progress_until_dlq_write_succeeds() {
    let dir = tempfile::tempdir().unwrap();
    let state = state_for(&dir);
    let orders = state.engine.create_collection("shop", "orders").unwrap();
    let (addr, status, seen, _) = switchable_receiver(500).await;

    let req = registration(serde_json::json!({
        "url": format!("http://{addr}/hook"),
        "maxAttempts": 1,
        "deadLetterCollection": "orders_dlq"
    }))
    .unwrap();
    let created = register_through_the_api(&state, &req).await;
    let id = created["id"].as_str().unwrap().to_string();

    // Drop the DLQ collection after registration so DLQ writes fail.
    state.engine.drop_collection("shop", "orders_dlq").unwrap();

    state.engine.insert(&orders, doc! { "_id": "must-not-lose", "v": 7 }).unwrap();
    let progress_before = dispatch::union_progress(&state, &id).unwrap();

    let mut backoff = dispatch::Backoff::default();
    let p1 = pass_with(&state, &mut backoff).await;
    assert_eq!(p1.failed, 1);
    assert_eq!(p1.dead_lettered, 0);
    assert_eq!(
        dispatch::union_progress(&state, &id).unwrap(),
        progress_before,
        "progress MUST NOT advance when DLQ write fails"
    );
    assert!(backoff.failure_count(&id) >= 1, "subscription stays in backoff on DLQ write failure");
    assert!(state.metrics.render().contains("kimmy_webhook_dead_lettered_total 0\n"));

    // Recreate the DLQ collection -> next retry writes the DLQ doc and advances progress!
    state.engine.create_collection("shop", "orders_dlq").unwrap();
    backoff.expire_delay(&id);
    let p2 = pass_with(&state, &mut backoff).await;
    assert_eq!(p2.failed, 1);
    assert_eq!(p2.dead_lettered, 1);
    assert_eq!(backoff.failure_count(&id), 0);
    assert_ne!(
        dispatch::union_progress(&state, &id).unwrap(),
        progress_before,
        "progress advances once DLQ write succeeds"
    );
    let dlq = dlq_docs(&state, "shop", "orders_dlq");
    assert_eq!(dlq.len(), 1);
    assert_eq!(
        dlq[0].get_document("documentKey").unwrap().get_str("_id").unwrap(),
        "must-not-lose"
    );

    // Receiver recovers -> subsequent healthy event is delivered.
    status.store(200, Ordering::SeqCst);
    seen.lock().clear();
    state.engine.insert(&orders, doc! { "_id": "after-recovery", "v": 8 }).unwrap();
    let p3 = pass_with(&state, &mut backoff).await;
    assert_eq!(p3.delivered, 1);
    assert!(seen.lock()[0].body.contains("after-recovery"));
}

#[tokio::test]
async fn dead_lettering_into_an_append_only_collection_succeeds() {
    let dir = tempfile::tempdir().unwrap();
    let state = state_for(&dir);
    let orders = state.engine.create_collection("shop", "orders").unwrap();
    let dlq_meta = state
        .engine
        .create_collection_with_options(
            "shop",
            "append_only_dlq",
            kimmy_core::MergePolicy::Document,
            None,
            true,
        )
        .unwrap();
    assert!(dlq_meta.append_only);

    let (addr, _status, _seen, _) = switchable_receiver(500).await;
    let req = registration(serde_json::json!({
        "url": format!("http://{addr}/hook"),
        "maxAttempts": 1,
        "deadLetterCollection": "append_only_dlq"
    }))
    .unwrap();
    register_through_the_api(&state, &req).await;

    state.engine.insert(&orders, doc! { "_id": "ao-poison", "kind": "fact" }).unwrap();
    let out = pass(&state).await;
    assert_eq!(out.failed, 1);
    assert_eq!(out.dead_lettered, 1);
    let dlq = dlq_docs(&state, "shop", "append_only_dlq");
    assert_eq!(dlq.len(), 1);
    assert_eq!(dlq[0].get_document("documentKey").unwrap().get_str("_id").unwrap(), "ao-poison");
}

#[tokio::test]
async fn field_merge_insert_then_delete_dead_letters_with_null_document() {
    let dir = tempfile::tempdir().unwrap();
    let state = state_for(&dir);
    let orders = state
        .engine
        .create_collection_with_options(
            "shop",
            "orders",
            kimmy_core::MergePolicy::Field,
            None,
            false,
        )
        .unwrap();
    let (addr, _status, _seen, _) = switchable_receiver(500).await;

    let req = registration(serde_json::json!({
        "url": format!("http://{addr}/hook"),
        "receiverToken": true,
        "maxAttempts": 1,
        "deadLetterCollection": "orders_dlq"
    }))
    .unwrap();
    register_through_the_api(&state, &req).await;

    // Insert and immediately delete before dispatch runs: S2 renders the insert entry as
    // `operationType: "delete"` with `document: None`. The DLQ must never fall back to
    // `entry.body` and leak the pre-delete document.
    state.engine.insert(&orders, doc! { "_id": "ephemeral", "secret": "sensitive" }).unwrap();
    state.engine.delete(&orders, &kimmy_core::DocId::String("ephemeral".into())).unwrap();

    let out = pass(&state).await;
    assert_eq!(out.failed, 1);
    assert!(out.dead_lettered >= 1);

    let dlq = dlq_docs(&state, "shop", "orders_dlq");
    assert!(!dlq.is_empty());
    for d in &dlq {
        assert_eq!(d.get_str("operationType").unwrap(), "delete", "doc={d:?}");
        assert_eq!(
            d.get("document"),
            Some(&bson::Bson::Null),
            "pre-delete document must never leak into DLQ: {d:?}"
        );
    }
}

#[tokio::test]
async fn near_max_document_bytes_source_doc_omits_document_and_dead_letters_cleanly() {
    let dir = tempfile::tempdir().unwrap();
    let state = state_for(&dir);
    let orders = state.engine.create_collection("shop", "orders").unwrap();
    let (addr, status, seen, _) = switchable_receiver(500).await;

    let req = registration(serde_json::json!({
        "url": format!("http://{addr}/hook"),
        "maxAttempts": 1,
        "deadLetterCollection": "orders_dlq"
    }))
    .unwrap();
    register_through_the_api(&state, &req).await;

    // Build a valid source document right under MAX_DOCUMENT_BYTES so embedding it inside
    // the DLQ wrapper exceeds MAX_DOCUMENT_BYTES.
    let payload_len = kimmy_core::limits::MAX_DOCUMENT_BYTES - 128;
    let big_doc = doc! { "_id": "huge-1", "blob": "a".repeat(payload_len) };
    let raw_len = bson::serialize_to_vec(&big_doc).unwrap().len();
    assert!(
        raw_len <= kimmy_core::limits::MAX_DOCUMENT_BYTES,
        "premise: source document must be valid ({raw_len})"
    );
    state.engine.insert(&orders, big_doc).unwrap();

    let mut backoff = dispatch::Backoff::default();
    let p1 = pass_with(&state, &mut backoff).await;
    assert_eq!(p1.failed, 1);
    assert_eq!(
        p1.dead_lettered, 1,
        "oversized DLQ envelope must omit document and still dead-letter"
    );

    let dlq = dlq_docs(&state, "shop", "orders_dlq");
    assert_eq!(dlq.len(), 1);
    assert_eq!(dlq[0].get_document("documentKey").unwrap().get_str("_id").unwrap(), "huge-1");
    assert_eq!(dlq[0].get("document"), Some(&bson::Bson::Null));
    assert!(dlq[0].get_bool("documentOmitted").unwrap());
    assert_eq!(dlq[0].get_str("omittedReason").unwrap(), "documentTooLarge");

    // Subsequent healthy event delivers cleanly once the receiver recovers.
    status.store(200, Ordering::SeqCst);
    seen.lock().clear();
    state.engine.insert(&orders, doc! { "_id": "after-huge", "v": 1 }).unwrap();
    let p2 = pass_with(&state, &mut backoff).await;
    assert_eq!(p2.delivered, 1);
    assert!(seen.lock()[0].body.contains("after-huge"));
}

/// A dead letter is a level around its document. One that is as deep as a collection takes is left out, and what comes after it
/// is not held up: under each policy, at the last document that is kept and at the first that is not.
#[tokio::test]
async fn a_document_too_deep_for_a_dead_letter_is_left_out_and_holds_nothing_up() {
    use kimmy_core::MergePolicy::{Document, Field};
    for (levels, source, letters, kept) in [
        (127, Document, Document, true),
        (128, Document, Document, false),
        (99, Field, Field, true),
        (100, Field, Field, false),
        (99, Document, Field, true),
        (128, Document, Field, false),
    ] {
        let case = format!("{levels} levels, {source:?} into {letters:?}");
        let dir = tempfile::tempdir().unwrap();
        let state = state_for(&dir);
        let e = &state.engine;
        let orders = e.create_collection_with_policy("shop", "orders", source, None).unwrap();
        e.create_collection_with_policy("shop", "orders_dlq", letters, None).unwrap();
        let (addr, status, seen, _) = switchable_receiver(500).await;
        let req = registration(serde_json::json!({
            "url": format!("http://{addr}/hook"),
            "maxAttempts": 1,
            "deadLetterCollection": "orders_dlq"
        }))
        .unwrap();
        register_through_the_api(&state, &req).await;

        // The document is a level, and so is the innermost value.
        let innermost = bson::Bson::Document(doc! {});
        let value =
            (2..levels).fold(innermost, |inner, _| bson::Bson::Document(doc! { "v": inner }));
        e.insert(&orders, doc! { "_id": "deep", "v": value.clone() }).unwrap();
        let mut backoff = dispatch::Backoff::default();
        assert_eq!(pass_with(&state, &mut backoff).await.dead_lettered, 1, "{case}");

        let dead = dlq_docs(&state, "shop", "orders_dlq");
        assert_eq!(dead.len(), 1, "{case}");
        assert_eq!(dead[0].get_document("documentKey").unwrap().get_str("_id").unwrap(), "deep");
        if kept {
            assert_eq!(dead[0].get_document("document").unwrap().get("v"), Some(&value), "{case}");
            assert!(!dead[0].contains_key("documentOmitted"), "{case}");
        } else {
            assert_eq!(dead[0].get("document"), Some(&bson::Bson::Null), "{case}");
            assert!(dead[0].get_bool("documentOmitted").unwrap(), "{case}");
            assert_eq!(dead[0].get_str("omittedReason").unwrap(), "documentTooDeep", "{case}");
        }

        status.store(200, Ordering::SeqCst);
        seen.lock().clear();
        e.insert(&orders, doc! { "_id": "after", "v": 1 }).unwrap();
        assert_eq!(pass_with(&state, &mut backoff).await.delivered, 1, "{case}");
        assert!(seen.lock()[0].body.contains("after"), "{case}");
    }
}

/// A document that would take too much merge state in its dead letter to be sent to a peer is left out as well (ADR-311),
/// and what comes after it is not held up.
#[tokio::test]
async fn a_document_with_too_large_a_state_for_a_dead_letter_is_left_out_and_holds_nothing_up() {
    let numbers: bson::Document = (0..99).map(|i| (format!("f{i}"), 1i32.into())).collect();
    a_dead_letter_leaves_out(doc! { "_id": "wide", "n".repeat(240_000): numbers }, None).await;
}

/// And so is one whose state would take more of the member's memory than one write may (ADR-318).
#[tokio::test]
async fn a_document_with_a_state_too_large_for_the_memory_is_left_out_of_a_dead_letter() {
    let mut wide = doc! { "_id": "wide" };
    wide.extend((0..3_000).map(|i| (format!("f{i}"), bson::Bson::Int32(1))));
    a_dead_letter_leaves_out(wide, Some(1_000_000)).await;
}

async fn a_dead_letter_leaves_out(wide: bson::Document, memory: Option<usize>) {
    use kimmy_core::MergePolicy::{Document, Field};
    let dir = tempfile::tempdir().unwrap();
    let state = state_for(&dir);
    let e = &state.engine;
    let orders = e.create_collection_with_policy("shop", "orders", Document, None).unwrap();
    e.create_collection_with_policy("shop", "orders_dlq", Field, None).unwrap();
    let (addr, status, seen, _) = switchable_receiver(500).await;
    let req = registration(serde_json::json!({
        "url": format!("http://{addr}/hook"),
        "maxAttempts": 1,
        "deadLetterCollection": "orders_dlq"
    }))
    .unwrap();
    register_through_the_api(&state, &req).await;

    if let Some(memory) = memory {
        e.set_merge_state_memory(memory);
    }
    e.insert(&orders, wide).unwrap();
    let mut backoff = dispatch::Backoff::default();
    assert_eq!(pass_with(&state, &mut backoff).await.dead_lettered, 1);
    let dead = dlq_docs(&state, "shop", "orders_dlq");
    assert_eq!(dead.len(), 1);
    assert_eq!(dead[0].get("document"), Some(&bson::Bson::Null));
    assert_eq!(dead[0].get_str("omittedReason").unwrap(), "documentTooLarge");

    status.store(200, Ordering::SeqCst);
    seen.lock().clear();
    e.insert(&orders, doc! { "_id": "after", "v": 1 }).unwrap();
    assert_eq!(pass_with(&state, &mut backoff).await.delivered, 1);
    assert!(seen.lock()[0].body.contains("after"));
}

#[tokio::test]
async fn replicated_conflict_resolved_deduplicates_to_one_dlq_document_by_canonical_event_id() {
    let dir_a = tempfile::tempdir().unwrap();
    let dir_b = tempfile::tempdir().unwrap();
    let state_a = state_for(&dir_a);
    let state_b = state_for(&dir_b);

    let orders_a = state_a
        .engine
        .create_collection_with_options(
            "shop",
            "orders",
            kimmy_core::MergePolicy::Field,
            None,
            false,
        )
        .unwrap();
    let (addr, _status, _seen, _) = switchable_receiver(500).await;

    let req = registration(serde_json::json!({
        "url": format!("http://{addr}/hook"),
        "operations": ["conflictResolved"],
        "maxAttempts": 1,
        "deadLetterCollection": "orders_dlq"
    }))
    .unwrap();
    let created = register_through_the_api(&state_a, &req).await;
    let id = created["id"].as_str().unwrap().to_string();

    let sync = |from: &kimmy_api::SharedState, to: &kimmy_api::SharedState| {
        let theirs = from.engine.version_vector().unwrap();
        let window = from
            .engine
            .entries_for_peer(kimmy_core::Hlc::ZERO, 1000, kimmy_storage::WalkScope::Background)
            .unwrap();
        to.engine
            .apply_peer_batch(&theirs, &window.entries, window.scanned_to, window.exhausted)
            .unwrap();
    };

    // Seed document on A and sync to B so both hold the collection, webhook, and base document.
    state_a.engine.insert(&orders_a, doc! { "_id": "c1", "x": 0 }).unwrap();
    sync(&state_a, &state_b);
    let orders_b = state_b.engine.get_collection("shop", "orders").unwrap();

    // Concurrent conflicting writes to field `x` on A and B, then bidirectional sync so BOTH
    // members mint a local LossRecord entry for the same conflict under their own stamps.
    state_a
        .engine
        .replace(
            &orders_a,
            &kimmy_core::DocId::String("c1".into()),
            doc! { "_id": "c1", "x": 1 },
            false,
        )
        .unwrap();
    state_b
        .engine
        .replace(
            &orders_b,
            &kimmy_core::DocId::String("c1".into()),
            doc! { "_id": "c1", "x": 2 },
            false,
        )
        .unwrap();
    sync(&state_a, &state_b);
    sync(&state_b, &state_a);
    sync(&state_a, &state_b);

    let client =
        reqwest::Client::builder().redirect(reqwest::redirect::Policy::none()).build().unwrap();
    let policy = EgressPolicy::new(WEBHOOKS, vec!["127.0.0.1".into()]);
    let node_a = state_a.engine.node_id();
    let node_b = state_b.engine.node_id();

    // Single pass on owner A sees both members' LossRecord entries, yet must write ONLY ONE
    // DLQ document keyed by the canonical `cr1-...` eventId.
    let out_a = dispatch::dispatch_once(
        &state_a,
        &client,
        &policy,
        node_a,
        &BTreeSet::new(),
        &mut dispatch::Backoff::default(),
        dispatch::Limits::default(),
    )
    .await;
    assert_eq!(out_a.failed, 1);
    assert_eq!(out_a.dead_lettered, 1, "replicated conflictResolved must deduplicate to 1 DLQ doc");

    let dlq_a = dlq_docs(&state_a, "shop", "orders_dlq");
    assert_eq!(dlq_a.len(), 1, "expected 1 DLQ doc on A: {dlq_a:?}");
    let dlq_id_a = dlq_a[0].get_str("_id").unwrap().to_string();
    assert!(
        dlq_id_a.starts_with(&format!("dlq:{id}:cr1-")),
        "expected canonical cr1- eventId in DLQ _id, got {dlq_id_a}"
    );
    assert_eq!(dlq_a[0].get_str("operationType").unwrap(), "conflictResolved");

    // Independent failover owner B giving up on the same conflict mints the exact same `_id`.
    let out_b = dispatch::dispatch_once(
        &state_b,
        &client,
        &policy,
        node_b,
        &BTreeSet::new(),
        &mut dispatch::Backoff::default(),
        dispatch::Limits::default(),
    )
    .await;
    assert_eq!(out_b.dead_lettered, 1);
    let dlq_b = dlq_docs(&state_b, "shop", "orders_dlq");
    assert_eq!(dlq_b.len(), 1);
    assert_eq!(dlq_b[0].get_str("_id").unwrap(), dlq_id_a);

    sync(&state_a, &state_b);
    sync(&state_b, &state_a);
    assert_eq!(dlq_docs(&state_a, "shop", "orders_dlq").len(), 1);
    assert_eq!(dlq_docs(&state_b, "shop", "orders_dlq").len(), 1);
}

#[tokio::test]
async fn patching_webhook_url_resets_max_attempts_failure_count() {
    let dir = tempfile::tempdir().unwrap();
    let state = state_for(&dir);
    let orders = state.engine.create_collection("shop", "orders").unwrap();
    let (addr1, _s1, _seen1, _) = switchable_receiver(500).await;
    let (addr2, _s2, _seen2, _) = switchable_receiver(500).await;
    let policy = EgressPolicy::new(WEBHOOKS, vec!["127.0.0.1".into()]);
    let root = auth_with(vec![kimmy_auth::Grant::superuser()]);

    let req = registration(serde_json::json!({
        "url": format!("http://{addr1}/hook"),
        "maxAttempts": 3,
        "deadLetterCollection": "orders_dlq"
    }))
    .unwrap();
    let created = register_through_the_api(&state, &req).await;
    let id = created["id"].as_str().unwrap().to_string();

    state.engine.insert(&orders, doc! { "_id": "event-1", "v": 1 }).unwrap();

    // Fail twice against the original broken URL (2/3 attempts used).
    let mut backoff = dispatch::Backoff::default();
    assert_eq!(pass_with(&state, &mut backoff).await.dead_lettered, 0);
    assert_eq!(backoff.failure_count(&id), 1);
    backoff.expire_delay(&id);
    assert_eq!(pass_with(&state, &mut backoff).await.dead_lettered, 0);
    assert_eq!(backoff.failure_count(&id), 2);

    // Operator PATCHes the URL to a new endpoint: backoff and failure count must reset
    // immediately without even waiting for the old backoff timer, so a single transient 500
    // on the new URL does NOT trigger immediate dead-lettering.
    let patch: kimmy_api::webhooks::UpdateRequest =
        serde_json::from_value(serde_json::json!({ "url": format!("http://{addr2}/hook") }))
            .unwrap();
    kimmy_api::webhooks::update(&state, &root, "shop", "orders", &id, &patch, &policy)
        .await
        .unwrap();

    // Attempt 1 on the new URL: runs immediately (backoff cleared) and counts as 1, not 3!
    let p_new_1 = pass_with(&state, &mut backoff).await;
    assert_eq!(p_new_1.skipped_backoff, 0, "PATCHing url must clear old backoff delay");
    assert_eq!(p_new_1.failed, 1);
    assert_eq!(p_new_1.dead_lettered, 0, "first failure on new URL must not dead-letter");
    assert_eq!(backoff.failure_count(&id), 1);
    assert!(dlq_docs(&state, "shop", "orders_dlq").is_empty());

    // Attempts 2 and 3 on the new URL reach maxAttempts == 3 and dead-letter cleanly.
    backoff.expire_delay(&id);
    assert_eq!(pass_with(&state, &mut backoff).await.dead_lettered, 0);
    assert_eq!(backoff.failure_count(&id), 2);
    backoff.expire_delay(&id);
    let p_new_3 = pass_with(&state, &mut backoff).await;
    assert_eq!(p_new_3.dead_lettered, 1);
    assert_eq!(dlq_docs(&state, "shop", "orders_dlq").len(), 1);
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
