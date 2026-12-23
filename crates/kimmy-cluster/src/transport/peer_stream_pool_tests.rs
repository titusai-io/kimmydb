//! End-to-end and white-box tests for ADR-297 persistent pooled peer streams
//! (`push_notify` + `sync_pull` + server shutdown/containment hardening).

use super::*;
use crate::membership::Members;
use crate::peers::{ReplicationConfig, RoundReport, replicate};
use crate::push_notify::{Driver, PullWake};
use std::collections::BTreeSet;
use std::sync::atomic::{AtomicU64, Ordering};
use tokio::net::TcpListener;

const POOL_SECRET: &str = "adr297-peer-stream-pool-secret";

struct CountingServer {
    addr: SocketAddr,
    accepts: Arc<AtomicU64>,
    clean_closes: Arc<AtomicU64>,
    failures: Arc<parking_lot::Mutex<Vec<ServeFailure>>>,
    stop_tx: Option<tokio::sync::oneshot::Sender<()>>,
    handle: Option<tokio::task::JoinHandle<()>>,
}

impl CountingServer {
    async fn start(
        engine: Arc<Engine>,
        listener: TcpListener,
        budgets: ServeBudgets,
        pull_wake: Option<PullWake>,
    ) -> Self {
        let addr = listener.local_addr().unwrap();
        let accepts = Arc::new(AtomicU64::new(0));
        let clean_closes = Arc::new(AtomicU64::new(0));
        let failures = Arc::new(parking_lot::Mutex::new(Vec::new()));
        let (stop_tx, mut stop_rx) = tokio::sync::oneshot::channel();
        let tls = Arc::new(crate::tls::ClusterTls::new().unwrap());

        let accepts_bg = Arc::clone(&accepts);
        let clean_bg = Arc::clone(&clean_closes);
        let failures_bg = Arc::clone(&failures);
        let on_failed: ServeFailHook = Arc::new({
            let failures = Arc::clone(&failures);
            move |reason| {
                failures.lock().push(reason);
            }
        });

        let handle = tokio::spawn(async move {
            let mut conns = tokio::task::JoinSet::new();
            loop {
                tokio::select! {
                    _ = &mut stop_rx => break,
                    Some(_) = conns.join_next(), if !conns.is_empty() => continue,
                    accepted = listener.accept() => {
                        let Ok((stream, peer)) = accepted else { break };
                        accepts_bg.fetch_add(1, Ordering::SeqCst);
                        set_keepalive(&stream);
                        let engine = Arc::clone(&engine);
                        let acceptor = tls.acceptor();
                        let on_failed = on_failed.clone();
                        let pull_wake = pull_wake.clone();
                        let clean_bg = Arc::clone(&clean_bg);
                        let failures_bg = Arc::clone(&failures_bg);
                        conns.spawn(async move {
                            let Ok(tls_stream) = acceptor.accept(stream).await else { return };
                            let binding = {
                                let (_, conn) = tls_stream.get_ref();
                                crate::tls::binding(conn).unwrap()
                            };
                            let before = failures_bg.lock().len();
                            serve_connection_with_wake(
                                &engine,
                                tls_stream,
                                POOL_SECRET,
                                &binding,
                                None,
                                Some(&on_failed),
                                peer,
                                budgets,
                                None,
                                pull_wake.as_ref(),
                            )
                            .await;
                            if failures_bg.lock().len() == before {
                                clean_bg.fetch_add(1, Ordering::SeqCst);
                            }
                        });
                    }
                }
            }
            drop(listener);
            conns.abort_all();
            while conns.join_next().await.is_some() {}
        });

        Self { addr, accepts, clean_closes, failures, stop_tx: Some(stop_tx), handle: Some(handle) }
    }

    async fn stop(mut self) {
        if let Some(tx) = self.stop_tx.take() {
            let _ = tx.send(());
        }
        if let Some(handle) = self.handle.take() {
            let _ = handle.await;
        }
    }
}

impl Drop for CountingServer {
    fn drop(&mut self) {
        if let Some(tx) = self.stop_tx.take() {
            let _ = tx.send(());
        }
        if let Some(handle) = self.handle.take() {
            handle.abort();
        }
    }
}

async fn wait_for_doc_count(engine: &Engine, db: &str, coll: &str, expected: u64, bound: Duration) {
    let deadline = Instant::now() + bound;
    loop {
        if let Ok(meta) = engine.get_collection(db, coll)
            && let Ok(count) = engine.count(&meta, kimmy_storage::WalkScope::Request)
            && count >= expected
        {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "timed out waiting for {db}.{coll} to reach {expected} docs"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

/// 1) `push_notify` reuses a single server connection across 5 spaced writes.
#[tokio::test]
async fn push_notify_reuses_one_server_connection_across_five_spaced_writes() {
    let dir_a = tempfile::tempdir().unwrap();
    let dir_b = tempfile::tempdir().unwrap();
    let engine_a = Arc::new(Engine::open(&dir_a.path().join("a.redb")).unwrap());
    let engine_b = Arc::new(Engine::open(&dir_b.path().join("b.redb")).unwrap());

    let listener_b = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let wake_b = PullWake::new();
    let server_b = CountingServer::start(
        Arc::clone(&engine_b),
        listener_b,
        ServeBudgets::serving(),
        Some(wake_b.clone()),
    )
    .await;

    // Create collection before starting driver so our 5 spaced writes are cleanly observed.
    let coll = engine_a.create_collection("app", "spaced").unwrap();

    let members_a = Members::default();
    members_a.insert_for_test(server_b.addr, engine_b.node_id());
    let discovered = Arc::new(parking_lot::Mutex::new(BTreeSet::new()));
    let sent = Arc::new(AtomicU64::new(0));
    let _driver = Driver::start(
        Arc::clone(&engine_a),
        POOL_SECRET.into(),
        "127.0.0.1:1".parse().unwrap(),
        Some(members_a),
        discovered,
        Duration::from_millis(10),
        Some(Arc::new({
            let sent = Arc::clone(&sent);
            move |n| {
                sent.fetch_add(n, Ordering::Relaxed);
            }
        })),
        None,
    );
    tokio::task::yield_now().await;

    let mut prev_hlc = Hlc::ZERO;
    for i in 0..5 {
        engine_a.insert(&coll, bson::doc! { "seq": i }).unwrap();
        let deadline = Instant::now() + Duration::from_secs(3);
        loop {
            let rem = deadline.saturating_duration_since(Instant::now());
            tokio::time::timeout(rem, wake_b.wait())
                .await
                .unwrap_or_else(|_| panic!("write {i} must wake peer B"));
            if let Some(&hlc) = wake_b.drain().get(&engine_a.node_id())
                && hlc > prev_hlc
            {
                prev_hlc = hlc;
                break;
            }
        }
        // Space beyond debounce so each write triggers its own leading-edge Notify.
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    assert_eq!(
        server_b.accepts.load(Ordering::SeqCst),
        1,
        "push_notify must reuse 1 TCP+TLS connection across all 5 spaced writes"
    );
    assert_eq!(sent.load(Ordering::Relaxed), 5, "all 5 spaced writes sent a Notify");
    assert!(
        server_b.failures.lock().is_empty(),
        "no serve failures: {:?}",
        *server_b.failures.lock()
    );

    server_b.stop().await;
}

/// 2) `peers::replicate` reuses 1 server connection across multiple wake ticks
///    AND multi-batch catch-up drains (`AfterPull::Again`), with 0 serve failures.
#[tokio::test]
async fn replicate_reuses_one_server_connection_across_wake_ticks_and_multibatch_drains() {
    let dir_a = tempfile::tempdir().unwrap();
    let dir_b = tempfile::tempdir().unwrap();
    let engine_a = Arc::new(Engine::open(&dir_a.path().join("a.redb")).unwrap());
    let engine_b = Arc::new(Engine::open(&dir_b.path().join("b.redb")).unwrap());

    let listener_a = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let server_a =
        CountingServer::start(Arc::clone(&engine_a), listener_a, ServeBudgets::serving(), None)
            .await;

    let coll_a = engine_a.create_collection("app", "drain").unwrap();
    engine_a.insert(&coll_a, bson::doc! { "seq": 0 }).unwrap();

    let wake_b = PullWake::new();
    let members_b = Members::default();
    members_b.insert_for_test(server_a.addr, engine_a.node_id());

    let mut cfg_b =
        ReplicationConfig::new(vec![], POOL_SECRET.into(), "127.0.0.1:2".parse().unwrap());
    cfg_b.members = Some(members_b);
    cfg_b.sync_interval = Duration::from_secs(60);
    cfg_b.push_notify_enabled = true;
    cfg_b.push_notify_debounce = Duration::from_millis(5);
    cfg_b.pull_wake = Some(wake_b.clone());

    let rep_b = tokio::spawn(replicate(Arc::clone(&engine_b), cfg_b));

    // Initial tick converges doc 0.
    wait_for_doc_count(&engine_b, "app", "drain", 1, Duration::from_secs(5)).await;
    assert_eq!(server_a.accepts.load(Ordering::SeqCst), 1, "initial pull opens 1 connection");

    // 3 separate wake-triggered pull ticks reuse the same connection.
    for seq in 1..=3u64 {
        engine_a.insert(&coll_a, bson::doc! { "seq": seq as i64 }).unwrap();
        let hlc = crate::push_notify::max_hlc_for_node(
            &engine_a.witnessed_figure().unwrap(),
            engine_a.node_id(),
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
        wake_b.wake(engine_a.node_id(), hlc);
        wait_for_doc_count(&engine_b, "app", "drain", seq + 1, Duration::from_secs(5)).await;
    }

    // Multi-batch catch-up drain (> MAX_BATCH entries -> `AfterPull::Again`) reuses
    // the exact same connection across batches.
    let batch_docs: Vec<bson::Document> =
        (4..(4 + MAX_BATCH + 200)).map(|i| bson::doc! { "seq": i as i64 }).collect();
    let expected_total = 4 + batch_docs.len() as u64;
    engine_a.insert_many(&coll_a, batch_docs).unwrap();
    let hlc = crate::push_notify::max_hlc_for_node(
        &engine_a.witnessed_figure().unwrap(),
        engine_a.node_id(),
    );
    tokio::time::sleep(Duration::from_millis(10)).await;
    wake_b.wake(engine_a.node_id(), hlc);
    wait_for_doc_count(&engine_b, "app", "drain", expected_total, Duration::from_secs(15)).await;

    assert_eq!(
        server_a.accepts.load(Ordering::SeqCst),
        1,
        "replicate must reuse 1 TCP+TLS connection across initial tick, wake ticks, and multi-batch drain"
    );
    assert!(
        server_a.failures.lock().is_empty(),
        "zero serve failures expected: {:?}",
        *server_a.failures.lock()
    );

    rep_b.abort();
    server_a.stop().await;
}

/// 3) Restarted/dropped peer recovery: server stops and restarts mid-idle on the
///    same address -> next `Notify` and `sync_pull` transparently redial once
///    with zero `PeerHealth` penalty and zero lost writes.
#[tokio::test]
async fn restarted_peer_recovery_transparently_redials_notify_and_sync_pull() {
    // Part A: `push_notify` transparent redial without hitting 1s PEER_FAILURE_COOLDOWN.
    {
        let dir_a = tempfile::tempdir().unwrap();
        let dir_b = tempfile::tempdir().unwrap();
        let engine_a = Arc::new(Engine::open(&dir_a.path().join("a.redb")).unwrap());
        let engine_b = Arc::new(Engine::open(&dir_b.path().join("b.redb")).unwrap());

        let listener_1 = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr_b = listener_1.local_addr().unwrap();
        let wake_1 = PullWake::new();
        let server_1 = CountingServer::start(
            Arc::clone(&engine_b),
            listener_1,
            ServeBudgets::serving(),
            Some(wake_1.clone()),
        )
        .await;

        let coll = engine_a.create_collection("app", "restart").unwrap();
        let members_a = Members::default();
        members_a.insert_for_test(addr_b, engine_b.node_id());
        let discovered = Arc::new(parking_lot::Mutex::new(BTreeSet::new()));
        let sent = Arc::new(AtomicU64::new(0));
        let _driver = Driver::start(
            Arc::clone(&engine_a),
            POOL_SECRET.into(),
            "127.0.0.1:1".parse().unwrap(),
            Some(members_a),
            discovered,
            Duration::from_millis(5),
            Some(Arc::new({
                let sent = Arc::clone(&sent);
                move |n| {
                    sent.fetch_add(n, Ordering::Relaxed);
                }
            })),
            None,
        );
        tokio::task::yield_now().await;

        // First write opens and pools stream on server_1.
        engine_a.insert(&coll, bson::doc! { "seq": 1 }).unwrap();
        tokio::time::timeout(Duration::from_secs(3), wake_1.wait())
            .await
            .expect("first write wakes server 1");
        let _ = wake_1.drain();
        assert_eq!(server_1.accepts.load(Ordering::SeqCst), 1);

        // Stop server_1 cleanly and restart server_2 on the same address with fresh TLS.
        server_1.stop().await;
        let listener_2 = TcpListener::bind(addr_b).await.unwrap();
        let wake_2 = PullWake::new();
        let server_2 = CountingServer::start(
            Arc::clone(&engine_b),
            listener_2,
            ServeBudgets::serving(),
            Some(wake_2.clone()),
        )
        .await;

        // Space past 5 ms debounce and write again: must transparently redial server_2
        // well inside 500 ms (proving PEER_FAILURE_COOLDOWN=1s was NOT triggered).
        tokio::time::sleep(Duration::from_millis(20)).await;
        let t = Instant::now();
        engine_a.insert(&coll, bson::doc! { "seq": 2 }).unwrap();
        tokio::time::timeout(Duration::from_millis(500), wake_2.wait())
            .await
            .expect("restarted peer must be woken immediately via transparent redial");
        assert!(t.elapsed() < Duration::from_millis(500));
        assert_eq!(server_2.accepts.load(Ordering::SeqCst), 1);
        server_2.stop().await;
    }

    // Part B: `peers::replicate` transparent redial with zero `PeerHealth` penalty & zero lost writes.
    {
        let dir_a = tempfile::tempdir().unwrap();
        let dir_b = tempfile::tempdir().unwrap();
        let engine_a = Arc::new(Engine::open(&dir_a.path().join("a.redb")).unwrap());
        let engine_b = Arc::new(Engine::open(&dir_b.path().join("b.redb")).unwrap());

        let listener_1 = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr_a = listener_1.local_addr().unwrap();
        let server_1 =
            CountingServer::start(Arc::clone(&engine_a), listener_1, ServeBudgets::serving(), None)
                .await;

        let coll_a = engine_a.create_collection("app", "recover").unwrap();
        engine_a.insert(&coll_a, bson::doc! { "seq": 1 }).unwrap();

        let wake_b = PullWake::new();
        let members_b = Members::default();
        members_b.insert_for_test(addr_a, engine_a.node_id());
        let reports: Arc<parking_lot::Mutex<Vec<RoundReport>>> =
            Arc::new(parking_lot::Mutex::new(Vec::new()));

        let mut cfg_b =
            ReplicationConfig::new(vec![], POOL_SECRET.into(), "127.0.0.1:2".parse().unwrap());
        cfg_b.members = Some(members_b);
        cfg_b.sync_interval = Duration::from_secs(60);
        cfg_b.push_notify_enabled = true;
        cfg_b.push_notify_debounce = Duration::from_millis(5);
        cfg_b.pull_wake = Some(wake_b.clone());
        cfg_b.on_round = Some(Arc::new({
            let reports = Arc::clone(&reports);
            move |r| {
                reports.lock().push(r);
            }
        }));

        let rep_b = tokio::spawn(replicate(Arc::clone(&engine_b), cfg_b));
        wait_for_doc_count(&engine_b, "app", "recover", 1, Duration::from_secs(5)).await;
        assert_eq!(server_1.accepts.load(Ordering::SeqCst), 1);

        // Restart A's server on the exact same address.
        server_1.stop().await;
        let listener_2 = TcpListener::bind(addr_a).await.unwrap();
        let server_2 =
            CountingServer::start(Arc::clone(&engine_a), listener_2, ServeBudgets::serving(), None)
                .await;

        engine_a.insert(&coll_a, bson::doc! { "seq": 2 }).unwrap();
        let hlc = crate::push_notify::max_hlc_for_node(
            &engine_a.witnessed_figure().unwrap(),
            engine_a.node_id(),
        );
        tokio::time::sleep(Duration::from_millis(15)).await;
        wake_b.wake(engine_a.node_id(), hlc);

        wait_for_doc_count(&engine_b, "app", "recover", 2, Duration::from_secs(5)).await;
        assert_eq!(server_2.accepts.load(Ordering::SeqCst), 1);

        let all_reports = reports.lock().clone();
        assert!(
            all_reports.iter().all(|r| r.failed == 0 && r.backing_off == 0),
            "transparent redial must incur zero PeerHealth penalty: {all_reports:?}"
        );

        rep_b.abort();
        server_2.stop().await;
    }

    // Part C: Direct `sync_once_pooled` race where the peer closes ONLY AFTER
    // `AskVersions` is written (missing `held_stream_is_gone`), verifying the
    // single transparent redial recovers with zero error.
    {
        let dir_a = tempfile::tempdir().unwrap();
        let dir_b = tempfile::tempdir().unwrap();
        let engine_a = Arc::new(Engine::open(&dir_a.path().join("a.redb")).unwrap());
        let engine_b = Arc::new(Engine::open(&dir_b.path().join("b.redb")).unwrap());
        let coll_a = engine_a.create_collection("app", "race").unwrap();
        engine_a.insert(&coll_a, bson::doc! { "seq": 1 }).unwrap();

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr_a = listener.local_addr().unwrap();
        let tls = Arc::new(crate::tls::ClusterTls::new().unwrap());
        let accepts = Arc::new(AtomicU64::new(0));
        let accepts_bg = Arc::clone(&accepts);
        let engine_a_bg = Arc::clone(&engine_a);

        // Connection 1 completes round 1, then on receiving the 2nd AskVersions drops
        // immediately without replying. Connection 2 serves normally.
        let srv = tokio::spawn(async move {
            // Connection 1
            let (s1, _) = listener.accept().await.unwrap();
            accepts_bg.fetch_add(1, Ordering::SeqCst);
            let mut tls1 = tls.acceptor().accept(s1).await.unwrap();
            let b1 = crate::tls::binding(tls1.get_ref().1).unwrap();
            let _peer =
                accept_handshake(&engine_a_bg, &mut tls1, POOL_SECRET, &b1, None).await.unwrap();
            // Round 1: answer AskVersions + AskEntries + AskDivergence, then drop on next frame!
            loop {
                let frame = read_frame(&mut tls1).await.unwrap();
                match frame {
                    Message::AskVersions { .. } => {
                        let servable = engine_a_bg.figure_vector().unwrap();
                        let witnessed = engine_a_bg.witnessed_figure().unwrap();
                        write_frame(
                            &mut tls1,
                            &Message::Vectors {
                                servable,
                                witnessed,
                                facts: None,
                                facts_gen: None,
                                echo: None,
                                replay_from: None,
                                newest_epochs: vec![],
                            },
                        )
                        .await
                        .unwrap();
                    }
                    Message::AskEntries { from, limit, held, marked, .. } => {
                        let w = engine_a_bg
                            .serve_entries_to_peer(from, limit, held.as_ref(), &marked, None)
                            .unwrap();
                        write_frame(
                            &mut tls1,
                            &Message::Entries {
                                entries: w.entries,
                                scanned_to: w.scanned_to,
                                exhausted: w.exhausted,
                                passed_through: w.passed_through,
                            },
                        )
                        .await
                        .unwrap();
                    }
                    Message::AskDivergence { .. } => {
                        write_frame(
                            &mut tls1,
                            &Message::Divergence {
                                collections: engine_a_bg
                                    .all_collection_ids()
                                    .unwrap()
                                    .into_iter()
                                    .collect(),
                                probe_count: None,
                                incarnations: engine_a_bg
                                    .collection_incarnations()
                                    .unwrap()
                                    .into_iter()
                                    .collect(),
                                digests: None,
                                digest_busy: false,
                                definitions: None,
                                register: None,
                            },
                        )
                        .await
                        .unwrap();
                        break;
                    }
                    _ => break,
                }
            }
            // Wait for the client's 2nd AskVersions, then drop without replying!
            let _ = read_frame(&mut tls1).await;
            drop(tls1);

            // Connection 2: serve normally.
            let (s2, peer2) = listener.accept().await.unwrap();
            accepts_bg.fetch_add(1, Ordering::SeqCst);
            let tls2 = tls.acceptor().accept(s2).await.unwrap();
            let b2 = crate::tls::binding(tls2.get_ref().1).unwrap();
            serve_connection_with_wake(
                &engine_a_bg,
                tls2,
                POOL_SECRET,
                &b2,
                None,
                None,
                peer2,
                ServeBudgets::serving(),
                None,
                None,
            )
            .await;
        });

        let mut stalls = PeerStalls::new();
        let (res1, pooled1) = sync_once_pooled(
            &engine_b,
            addr_a,
            POOL_SECRET,
            None,
            None,
            &mut stalls,
            None,
            crate::pool::POOL_IDLE_TTL,
        )
        .await;
        assert!(res1.is_ok(), "round 1 succeeds: {res1:?}");
        let pooled1 = pooled1.expect("round 1 returns pooled stream");

        // Write doc 2 on A; round 2 hits the post-AskVersions drop on conn 1 and
        // must transparently redial once on conn 2!
        engine_a.insert(&coll_a, bson::doc! { "seq": 2 }).unwrap();
        let (res2, mut pooled2) = sync_once_pooled(
            &engine_b,
            addr_a,
            POOL_SECRET,
            None,
            None,
            &mut stalls,
            Some(pooled1),
            crate::pool::POOL_IDLE_TTL,
        )
        .await;
        assert!(res2.is_ok(), "round 2 must recover via single transparent redial: {res2:?}");
        assert!(pooled2.is_some(), "redialled stream is pooled");
        assert_eq!(accepts.load(Ordering::SeqCst), 2, "exactly 1 fresh redial");
        let meta = engine_b.get_collection("app", "race").unwrap();
        assert_eq!(engine_b.count(&meta, kimmy_storage::WalkScope::Request).unwrap(), 2);

        if let Some(ref mut p) = pooled2 {
            close(&mut p.stream).await;
        }
        srv.abort();
    }
}

/// 4) Idle TTL eviction: short test TTL cleanly sends TLS `close_notify` before
///    server idle timeout (`ServeFailure::Idle == 0`) for both `push_notify` and
///    `peers::replicate`.
#[tokio::test]
async fn idle_ttl_eviction_closes_cleanly_before_server_idle_timeout() {
    let short_server_budgets = ServeBudgets {
        waits: crate::protocol::FrameWaits {
            idle: Duration::from_millis(800),
            stall: Duration::from_secs(5),
        },
        ..ServeBudgets::serving()
    };

    // Part A: `push_notify` idle reap.
    {
        let dir_a = tempfile::tempdir().unwrap();
        let dir_b = tempfile::tempdir().unwrap();
        let engine_a = Arc::new(Engine::open(&dir_a.path().join("a.redb")).unwrap());
        let engine_b = Arc::new(Engine::open(&dir_b.path().join("b.redb")).unwrap());

        let listener_b = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let wake_b = PullWake::new();
        let server_b = CountingServer::start(
            Arc::clone(&engine_b),
            listener_b,
            short_server_budgets,
            Some(wake_b.clone()),
        )
        .await;

        let coll = engine_a.create_collection("app", "idle_notify").unwrap();
        let members_a = Members::default();
        members_a.insert_for_test(server_b.addr, engine_b.node_id());
        let discovered = Arc::new(parking_lot::Mutex::new(BTreeSet::new()));
        let _driver = Driver::start_with_idle_ttl(
            Arc::clone(&engine_a),
            POOL_SECRET.into(),
            "127.0.0.1:1".parse().unwrap(),
            Some(members_a),
            discovered,
            Duration::from_millis(5),
            None,
            None,
            Duration::from_millis(120),
        );
        tokio::task::yield_now().await;

        engine_a.insert(&coll, bson::doc! { "seq": 1 }).unwrap();
        tokio::time::timeout(Duration::from_secs(3), wake_b.wait())
            .await
            .expect("first notify wakes B");
        let _ = wake_b.drain();

        // Wait past client's 120 ms idle TTL (still well before server's 800 ms idle timeout).
        let deadline = Instant::now() + Duration::from_millis(600);
        while server_b.clean_closes.load(Ordering::SeqCst) == 0 && Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(
            server_b.clean_closes.load(Ordering::SeqCst),
            1,
            "push_notify idle reap must send TLS close_notify before server idle timeout"
        );
        // Wait past 800 ms to confirm zero ServeFailure::Idle.
        tokio::time::sleep(Duration::from_millis(350)).await;
        let idle_failures =
            server_b.failures.lock().iter().filter(|f| **f == ServeFailure::Idle).count();
        assert_eq!(
            idle_failures,
            0,
            "ServeFailure::Idle must be 0: {:?}",
            *server_b.failures.lock()
        );
        assert!(
            server_b.failures.lock().is_empty(),
            "no serve failures of any kind: {:?}",
            *server_b.failures.lock()
        );

        // Next write redials cleanly.
        engine_a.insert(&coll, bson::doc! { "seq": 2 }).unwrap();
        tokio::time::timeout(Duration::from_secs(3), wake_b.wait())
            .await
            .expect("post-eviction write redials and wakes B");
        assert_eq!(server_b.accepts.load(Ordering::SeqCst), 2);
        server_b.stop().await;
    }

    // Part B: `peers::replicate` idle reap.
    {
        let dir_a = tempfile::tempdir().unwrap();
        let dir_b = tempfile::tempdir().unwrap();
        let engine_a = Arc::new(Engine::open(&dir_a.path().join("a.redb")).unwrap());
        let engine_b = Arc::new(Engine::open(&dir_b.path().join("b.redb")).unwrap());

        let listener_a = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let server_a =
            CountingServer::start(Arc::clone(&engine_a), listener_a, short_server_budgets, None)
                .await;

        let coll_a = engine_a.create_collection("app", "idle_pull").unwrap();
        engine_a.insert(&coll_a, bson::doc! { "seq": 1 }).unwrap();

        let members_b = Members::default();
        members_b.insert_for_test(server_a.addr, engine_a.node_id());
        let mut cfg_b =
            ReplicationConfig::new(vec![], POOL_SECRET.into(), "127.0.0.1:2".parse().unwrap());
        cfg_b.members = Some(members_b);
        cfg_b.sync_interval = Duration::from_secs(60);
        cfg_b.pool_idle_ttl = Some(Duration::from_millis(120));

        let rep_b = tokio::spawn(replicate(Arc::clone(&engine_b), cfg_b));
        wait_for_doc_count(&engine_b, "app", "idle_pull", 1, Duration::from_secs(5)).await;
        assert_eq!(server_a.accepts.load(Ordering::SeqCst), 1);

        let deadline = Instant::now() + Duration::from_millis(600);
        while server_a.clean_closes.load(Ordering::SeqCst) == 0 && Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(
            server_a.clean_closes.load(Ordering::SeqCst),
            1,
            "pull_pool idle reap must send TLS close_notify before server idle timeout"
        );
        tokio::time::sleep(Duration::from_millis(350)).await;
        let idle_failures =
            server_a.failures.lock().iter().filter(|f| **f == ServeFailure::Idle).count();
        assert_eq!(
            idle_failures,
            0,
            "ServeFailure::Idle must be 0: {:?}",
            *server_a.failures.lock()
        );
        assert!(
            server_a.failures.lock().is_empty(),
            "no serve failures of any kind: {:?}",
            *server_a.failures.lock()
        );

        rep_b.abort();
        server_a.stop().await;
    }
}

/// 5) `ReplayServed::OutOfStep` and `clock.quiet_too_long()` do NOT mark the
///    stream reusable, so dirty or stale streams are never returned to the pool.
#[tokio::test]
async fn out_of_step_and_quiet_too_long_mark_stream_non_reusable() {
    // Part A: `ReplayServed::OutOfStep` (peer asks for replay and never sends ReplayAck).
    {
        let dir = tempfile::tempdir().unwrap();
        let engine = Arc::new(Engine::open(&dir.path().join("a.redb")).unwrap());
        let their_node = NodeId::from_bytes([7; 16]);
        let (mut ours, mut theirs) = tokio::io::duplex(MAX_FRAME);

        let peer_task = tokio::spawn(async move {
            let ask = read_frame(&mut theirs).await.unwrap();
            assert!(matches!(ask, Message::AskVersions { .. }));
            // Ask for a replay starting at a valid stamp belonging to `their_node`.
            let replay_from =
                kimmy_core::Stamp::new(Hlc::new(1, 0), their_node, kimmy_core::Epoch::from_u64(1));
            write_frame(
                &mut theirs,
                &Message::Vectors {
                    servable: VersionVector::new(),
                    witnessed: VersionVector::new(),
                    facts: None,
                    facts_gen: None,
                    echo: None,
                    replay_from: Some(replay_from),
                    newest_epochs: vec![],
                },
            )
            .await
            .unwrap();
            // Read the served ReplayEntries page and deliberately withhold ReplayAck
            // so `serve_replay` times out (`REPLAY_ACK_WAIT` = 2 s) -> `OutOfStep`.
            let page = read_frame(&mut theirs).await.unwrap();
            assert!(matches!(page, Message::ReplayEntries { .. }));
            tokio::time::sleep(REPLAY_ACK_WAIT + Duration::from_millis(500)).await;
        });

        let mut stalls = PeerStalls::new();
        let addr: SocketAddr = "127.0.0.1:9999".parse().unwrap();
        let (res, meta) = sync_over_within_tracked(
            &engine,
            &mut ours,
            addr,
            their_node,
            None,
            &mut stalls,
            Duration::from_secs(10),
        )
        .await;
        assert!(res.is_ok(), "OutOfStep ends round quietly with Ok: {res:?}");
        assert!(!meta.stream_reusable, "ReplayServed::OutOfStep MUST mark stream_reusable = false");
        peer_task.abort();
    }

    // Part B: `clock.quiet_too_long()` marks `stream_reusable = false`.
    {
        let dir_a = tempfile::tempdir().unwrap();
        let dir_b = tempfile::tempdir().unwrap();
        let engine_a = Arc::new(Engine::open(&dir_a.path().join("a.redb")).unwrap());
        let engine_b = Arc::new(Engine::open(&dir_b.path().join("b.redb")).unwrap());
        let (mut ours, theirs) = tokio::io::duplex(MAX_FRAME);
        const BINDING: &[u8] = b"quiet-too-long-test-binding-32by";

        let srv = tokio::spawn({
            let engine_a = Arc::clone(&engine_a);
            async move {
                serve_connection_with_wake(
                    &engine_a,
                    theirs,
                    POOL_SECRET,
                    BINDING,
                    None,
                    None,
                    "test",
                    ServeBudgets::serving(),
                    None,
                    None,
                )
                .await;
            }
        });

        let their_node = open_handshake(&engine_b, &mut ours, POOL_SECRET, BINDING).await.unwrap();
        let mut stalls = PeerStalls::new();
        let clock = RoundClock { reuse_within: Duration::ZERO, ..RoundClock::default() };
        let (res, meta) = sync_over_within_tracked_clock(
            &engine_b,
            &mut ours,
            "127.0.0.1:9998".parse().unwrap(),
            their_node,
            None,
            &mut stalls,
            Duration::from_secs(5),
            clock,
        )
        .await;
        assert!(res.is_ok(), "quiet_too_long round still returns Ok: {res:?}");
        assert!(!meta.stream_reusable, "clock.quiet_too_long() MUST mark stream_reusable = false");
        drop(ours);
        let _ = srv.await;
    }
}

/// 6) A halted server stops serving immediately on an already-open persistent stream.
#[tokio::test]
async fn halted_server_stops_serving_on_already_open_persistent_stream() {
    let dir_a = tempfile::tempdir().unwrap();
    let dir_b = tempfile::tempdir().unwrap();
    let engine_a = Arc::new(Engine::open(&dir_a.path().join("a.redb")).unwrap());
    let engine_b = Arc::new(Engine::open(&dir_b.path().join("b.redb")).unwrap());
    let coll_a = engine_a.create_collection("app", "halted").unwrap();
    engine_a.insert(&coll_a, bson::doc! { "seq": 1 }).unwrap();

    let listener_a = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr_a = listener_a.local_addr().unwrap();
    let serve_a = tokio::spawn(serve_with_wake(
        Arc::clone(&engine_a),
        listener_a,
        POOL_SECRET.into(),
        None,
        None,
        None,
        Arc::new(crate::tls::ClusterTls::new().unwrap()),
        None,
        None,
    ));

    // Round 1 opens and pools a persistent stream.
    let mut stalls = PeerStalls::new();
    let (res1, pooled1) = sync_once_pooled(
        &engine_b,
        addr_a,
        POOL_SECRET,
        None,
        None,
        &mut stalls,
        None,
        crate::pool::POOL_IDLE_TTL,
    )
    .await;
    assert!(res1.is_ok(), "round 1 succeeds: {res1:?}");
    let pooled1 = pooled1.expect("round 1 pools the open stream");

    // Halt A while the persistent connection is already open and idle in `serve_peer_counting`.
    engine_a.halt_by_guard().unwrap();
    assert!(engine_a.halted().is_some());

    // Round 2 over that already-open persistent stream must fail (and the
    // transparent fresh redial is also refused by `accept_handshake`).
    let (res2, pooled2) = sync_once_pooled(
        &engine_b,
        addr_a,
        POOL_SECRET,
        None,
        None,
        &mut stalls,
        Some(pooled1),
        crate::pool::POOL_IDLE_TTL,
    )
    .await;
    assert!(res2.is_err(), "halted server must refuse round 2 on open stream: {res2:?}");
    assert!(pooled2.is_none(), "no stream returned after halted refusal");

    serve_a.abort();
}

/// 7) Dropping `serve_with_wake` on shutdown immediately aborts idle persistent
///    inbound peer connections (tracked in `JoinSet`) so `Arc<Engine>` is released.
#[tokio::test]
async fn serve_with_wake_abort_immediately_drops_idle_persistent_connections() {
    let dir_a = tempfile::tempdir().unwrap();
    let dir_b = tempfile::tempdir().unwrap();
    let engine_a = Arc::new(Engine::open(&dir_a.path().join("a.redb")).unwrap());
    let engine_b = Arc::new(Engine::open(&dir_b.path().join("b.redb")).unwrap());

    let listener_a = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr_a = listener_a.local_addr().unwrap();
    let serve_a = tokio::spawn(serve_with_wake(
        Arc::clone(&engine_a),
        listener_a,
        POOL_SECRET.into(),
        None,
        None,
        None,
        Arc::new(crate::tls::ClusterTls::new().unwrap()),
        None,
        None,
    ));

    let mut stalls = PeerStalls::new();
    let (res, _pooled) = sync_once_pooled(
        &engine_b,
        addr_a,
        POOL_SECRET,
        None,
        None,
        &mut stalls,
        None,
        crate::pool::POOL_IDLE_TTL,
    )
    .await;
    assert!(res.is_ok());
    // While persistent stream is held open, server holds >= 2 extra Arc<Engine>
    // (accept loop + connection task).
    assert!(Arc::strong_count(&engine_a) >= 3);

    serve_a.abort();
    let _ = serve_a.await;

    let deadline = Instant::now() + Duration::from_secs(2);
    while Arc::strong_count(&engine_a) > 1 && Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert_eq!(
        Arc::strong_count(&engine_a),
        1,
        "aborting serve_with_wake must immediately abort all idle persistent peer tasks"
    );
}

/// 8) 3-node spaced write convergence latency with persistent pooled peer streams:
///    verifies zero new handshakes across 20 spaced writes and p50 convergence
///    latency across both followers well below 12 ms (using `/dev/shm` when
///    available so 3 co-located test engines do not serialize on one host ext4
///    journal).
#[tokio::test]
async fn three_node_spaced_write_convergence_latency_under_12ms_p50() {
    let make_dir = || {
        let shm = std::path::Path::new("/dev/shm");
        if shm.is_dir() { tempfile::tempdir_in(shm).unwrap() } else { tempfile::tempdir().unwrap() }
    };
    let dir_a = make_dir();
    let dir_b = make_dir();
    let dir_c = make_dir();
    let engine_a = Arc::new(Engine::open(&dir_a.path().join("a.redb")).unwrap());
    let engine_b = Arc::new(Engine::open(&dir_b.path().join("b.redb")).unwrap());
    let engine_c = Arc::new(Engine::open(&dir_c.path().join("c.redb")).unwrap());

    let listener_a = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let listener_b = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let listener_c = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr_a = listener_a.local_addr().unwrap();
    let addr_b = listener_b.local_addr().unwrap();
    let addr_c = listener_c.local_addr().unwrap();

    let wake_a = PullWake::new();
    let wake_b = PullWake::new();
    let wake_c = PullWake::new();

    let srv_a = CountingServer::start(
        Arc::clone(&engine_a),
        listener_a,
        ServeBudgets::serving(),
        Some(wake_a.clone()),
    )
    .await;
    let srv_b = CountingServer::start(
        Arc::clone(&engine_b),
        listener_b,
        ServeBudgets::serving(),
        Some(wake_b.clone()),
    )
    .await;
    let srv_c = CountingServer::start(
        Arc::clone(&engine_c),
        listener_c,
        ServeBudgets::serving(),
        Some(wake_c.clone()),
    )
    .await;

    let make_members = || {
        let m = Members::default();
        m.insert_for_test(addr_a, engine_a.node_id());
        m.insert_for_test(addr_b, engine_b.node_id());
        m.insert_for_test(addr_c, engine_c.node_id());
        m
    };

    let make_cfg = |local: SocketAddr, wake: PullWake| {
        let mut cfg = ReplicationConfig::new(vec![], POOL_SECRET.into(), local);
        cfg.members = Some(make_members());
        cfg.sync_interval = Duration::from_secs(30);
        cfg.push_notify_enabled = true;
        cfg.push_notify_debounce = Duration::from_millis(25);
        cfg.pull_wake = Some(wake);
        cfg
    };

    let rep_a = tokio::spawn(replicate(Arc::clone(&engine_a), make_cfg(addr_a, wake_a)));
    let rep_b = tokio::spawn(replicate(Arc::clone(&engine_b), make_cfg(addr_b, wake_b)));
    let rep_c = tokio::spawn(replicate(Arc::clone(&engine_c), make_cfg(addr_c, wake_c)));

    // Warm up collection + two spaced writes so both `pull_pool` AND `notify_pool`
    // streams are established across all 3 nodes before measurement begins.
    let coll_a = engine_a.create_collection("app", "bench").unwrap();
    engine_a.insert(&coll_a, bson::doc! { "_id": "warmup-0", "seq": 0 }).unwrap();
    wait_for_doc_count(&engine_b, "app", "bench", 1, Duration::from_secs(5)).await;
    wait_for_doc_count(&engine_c, "app", "bench", 1, Duration::from_secs(5)).await;
    tokio::time::sleep(Duration::from_millis(60)).await;
    engine_a.insert(&coll_a, bson::doc! { "_id": "warmup-1", "seq": 1 }).unwrap();
    wait_for_doc_count(&engine_b, "app", "bench", 2, Duration::from_secs(5)).await;
    wait_for_doc_count(&engine_c, "app", "bench", 2, Duration::from_secs(5)).await;
    tokio::time::sleep(Duration::from_millis(60)).await;

    let accepts_before = (
        srv_a.accepts.load(Ordering::SeqCst),
        srv_b.accepts.load(Ordering::SeqCst),
        srv_c.accepts.load(Ordering::SeqCst),
    );

    let mut sub_b = engine_b.subscribe();
    let mut sub_c = engine_c.subscribe();
    // Drain any buffered warmup events.
    while sub_b.try_recv().is_ok() {}
    while sub_c.try_recv().is_ok() {}

    let mut insert_us: Vec<u64> = Vec::with_capacity(20);
    let mut after_commit_us: Vec<u64> = Vec::with_capacity(20);
    let mut total_us: Vec<u64> = Vec::with_capacity(20);
    for i in 1..=20u64 {
        // Space writes past the 25 ms debounce window so each write takes the
        // leading-edge Notify -> PullWake -> pooled sync_pull fast path.
        tokio::time::sleep(Duration::from_millis(40)).await;
        let doc_id = format!("doc-{i}");
        let expected_id = kimmy_core::DocId::String(doc_id.clone());
        let t0 = Instant::now();
        engine_a.insert(&coll_a, bson::doc! { "_id": &doc_id, "seq": i as i64 }).unwrap();
        let t_commit = Instant::now();
        insert_us.push(t_commit.duration_since(t0).as_micros() as u64);

        let wait_b = async {
            loop {
                if let Ok(entry) = sub_b.recv().await
                    && entry.doc_id.as_ref() == Some(&expected_id)
                {
                    break;
                }
            }
        };
        let wait_c = async {
            loop {
                if let Ok(entry) = sub_c.recv().await
                    && entry.doc_id.as_ref() == Some(&expected_id)
                {
                    break;
                }
            }
        };
        tokio::time::timeout(Duration::from_secs(3), async {
            tokio::join!(wait_b, wait_c);
        })
        .await
        .unwrap_or_else(|_| panic!("write {i} failed to converge to B and C"));
        let done = Instant::now();
        after_commit_us.push(done.duration_since(t_commit).as_micros() as u64);
        total_us.push(done.duration_since(t0).as_micros() as u64);
    }

    let accepts_after = (
        srv_a.accepts.load(Ordering::SeqCst),
        srv_b.accepts.load(Ordering::SeqCst),
        srv_c.accepts.load(Ordering::SeqCst),
    );
    insert_us.sort_unstable();
    after_commit_us.sort_unstable();
    total_us.sort_unstable();
    let p50_insert = insert_us[insert_us.len() / 2];
    let p50_after = after_commit_us[after_commit_us.len() / 2];
    let p95_after = after_commit_us[(after_commit_us.len() * 95) / 100];
    let p50_total = total_us[total_us.len() / 2];
    eprintln!(
        "3-node spaced write convergence (N={}): insert_p50={:.2} ms, post_commit_p50={:.2} ms, \
         post_commit_p95={:.2} ms, total_p50={:.2} ms, accepts before={accepts_before:?} after={accepts_after:?}",
        total_us.len(),
        p50_insert as f64 / 1000.0,
        p50_after as f64 / 1000.0,
        p95_after as f64 / 1000.0,
        p50_total as f64 / 1000.0,
    );
    assert_eq!(
        accepts_before, accepts_after,
        "zero new TCP+TLS handshakes during 20 spaced writes: before={accepts_before:?} after={accepts_after:?}"
    );
    let max_p50_us = if cfg!(debug_assertions) { 100_000 } else { 12_000 };
    assert!(
        p50_total < max_p50_us,
        "3-node spaced write p50 convergence must be < {} ms, got {:.2} ms (post_commit_p50={:.2} ms)",
        max_p50_us / 1_000,
        p50_total as f64 / 1000.0,
        p50_after as f64 / 1000.0,
    );
    assert!(srv_a.failures.lock().is_empty(), "server A failures: {:?}", *srv_a.failures.lock());
    assert!(srv_b.failures.lock().is_empty(), "server B failures: {:?}", *srv_b.failures.lock());
    assert!(srv_c.failures.lock().is_empty(), "server C failures: {:?}", *srv_c.failures.lock());

    rep_a.abort();
    rep_b.abort();
    rep_c.abort();
    srv_a.stop().await;
    srv_b.stop().await;
    srv_c.stop().await;
}

/// 9) ADR-274 D13 containment on outbound pooled streams (`sync_once_pooled` and
///    `send_notify_pooled`): once this member learns a newer epoch for `peer`,
///    it refuses to reuse the pooled stream to the superseded epoch, closes it,
///    and redials through `open_handshake_claimed` so the superseded peer receives
///    `Message::Superseded` and halts.
#[tokio::test]
async fn outbound_pooled_streams_refuse_superseded_epoch_and_deliver_superseded() {
    let dir_a = tempfile::tempdir().unwrap();
    let dir_b = tempfile::tempdir().unwrap();
    let engine_a = Arc::new(Engine::open(&dir_a.path().join("a.redb")).unwrap());
    let engine_b = Arc::new(Engine::open(&dir_b.path().join("b.redb")).unwrap());

    let listener_a = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let server_a =
        CountingServer::start(Arc::clone(&engine_a), listener_a, ServeBudgets::serving(), None)
            .await;

    // Round 1 opens and pools a persistent pull stream from B -> A at A's epoch E1.
    let mut stalls = PeerStalls::new();
    let (res1, pooled_pull) = sync_once_pooled(
        &engine_b,
        server_a.addr,
        POOL_SECRET,
        None,
        None,
        &mut stalls,
        None,
        crate::pool::POOL_IDLE_TTL,
    )
    .await;
    assert!(res1.is_ok(), "round 1 succeeds: {res1:?}");
    let pooled_pull = pooled_pull.expect("round 1 pools stream");
    assert_eq!(server_a.accepts.load(Ordering::SeqCst), 1);

    // Also open and pool a push_notify stream from B -> A at A's epoch E1.
    let pooled_notify = crate::push_notify::send_notify_pooled(
        &engine_b,
        server_a.addr,
        POOL_SECRET,
        None,
        engine_b.node_id(),
        Hlc::new(10, 0),
        Duration::from_secs(2),
        None,
        crate::pool::POOL_IDLE_TTL,
    )
    .await
    .expect("initial notify pools stream");
    assert_eq!(server_a.accepts.load(Ordering::SeqCst), 2);

    // B learns a strictly newer epoch E2 > E1 for A (within clock bound).
    let e1 = engine_a.epoch();
    let e2 =
        kimmy_core::Epoch::new(Hlc::new(e1.start_hlc().wall_ms.saturating_add(1), 0), [0xBB; 8]);
    assert!(e2 > e1);
    engine_b.note_epoch(engine_a.node_id(), e2).unwrap();

    // Next sync_once_pooled MUST refuse the stale E1 pooled stream, close it,
    // and redial -> open_handshake_claimed sends Message::Superseded and returns
    // Err(ProtocolError::Superseded), halting A.
    let (res2, returned_pull) = sync_once_pooled(
        &engine_b,
        server_a.addr,
        POOL_SECRET,
        None,
        None,
        &mut stalls,
        Some(pooled_pull),
        crate::pool::POOL_IDLE_TTL,
    )
    .await;
    assert!(
        matches!(res2, Err(ProtocolError::Superseded)),
        "outbound pooled pull must refuse superseded epoch and report Superseded: {res2:?}"
    );
    assert!(returned_pull.is_none(), "superseded stream must not be re-pooled");
    assert_eq!(
        server_a.accepts.load(Ordering::SeqCst),
        3,
        "stale pooled pull stream closed and redialled through handshake to deliver Superseded"
    );

    // Wait briefly for A to process Message::Superseded and halt.
    let deadline = Instant::now() + Duration::from_secs(2);
    while engine_a.halted().is_none() && Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert!(
        engine_a.halted().is_some(),
        "superseded peer A must receive Message::Superseded and halt"
    );

    // Likewise, `send_notify_pooled` with the stale E1 pooled stream MUST refuse
    // reuse (not silently write Notify on the old E1 socket).
    let notify_res = crate::push_notify::send_notify_pooled(
        &engine_b,
        server_a.addr,
        POOL_SECRET,
        None,
        engine_b.node_id(),
        Hlc::new(20, 0),
        Duration::from_secs(2),
        Some(pooled_notify),
        crate::pool::POOL_IDLE_TTL,
    )
    .await;
    assert!(
        notify_res.is_err(),
        "outbound pooled notify must refuse superseded epoch instead of reusing stale stream"
    );

    server_a.stop().await;
}

/// 10) ADR-274 D13 containment on an already-open inbound persistent stream:
///     once the server learns a newer epoch for the authenticated client, the
///     very next frame on the open stream is answered with `Message::Superseded`
///     (not served), halting the superseded client immediately.
#[tokio::test]
async fn inbound_persistent_stream_rejects_next_frame_with_superseded_after_newer_epoch() {
    let dir_srv = tempfile::tempdir().unwrap();
    let dir_cli = tempfile::tempdir().unwrap();
    let engine_srv = Arc::new(Engine::open(&dir_srv.path().join("srv.redb")).unwrap());
    let engine_cli = Arc::new(Engine::open(&dir_cli.path().join("cli.redb")).unwrap());

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let server =
        CountingServer::start(Arc::clone(&engine_srv), listener, ServeBudgets::serving(), None)
            .await;

    // Round 1 opens a persistent stream from cli (at epoch E1) -> srv.
    let mut stalls = PeerStalls::new();
    let (res1, pooled) = sync_once_pooled(
        &engine_cli,
        server.addr,
        POOL_SECRET,
        None,
        None,
        &mut stalls,
        None,
        crate::pool::POOL_IDLE_TTL,
    )
    .await;
    assert!(res1.is_ok(), "round 1 succeeds: {res1:?}");
    let pooled = pooled.expect("round 1 pools stream");
    assert_eq!(server.accepts.load(Ordering::SeqCst), 1);

    // Server learns a strictly newer epoch E2 > E1 for `engine_cli` while the
    // persistent connection is still open and idle in `serve_peer_counting`.
    let e1 = engine_cli.epoch();
    let e2 =
        kimmy_core::Epoch::new(Hlc::new(e1.start_hlc().wall_ms.saturating_add(1), 0), [0xCC; 8]);
    assert!(e2 > e1);
    engine_srv.note_epoch(engine_cli.node_id(), e2).unwrap();

    // Round 2 reuses the SAME open persistent stream (client has not heard of E2
    // yet). Server must reject AskVersions with Message::Superseded and end the
    // connection cleanly (0 serve failures), and client must act on the tell
    // and halt itself immediately.
    let (res2, returned) = sync_once_pooled(
        &engine_cli,
        server.addr,
        POOL_SECRET,
        None,
        None,
        &mut stalls,
        Some(pooled),
        crate::pool::POOL_IDLE_TTL,
    )
    .await;
    assert!(
        matches!(res2, Err(ProtocolError::Superseded)),
        "inbound persistent stream must reply Message::Superseded: {res2:?}"
    );
    assert!(returned.is_none(), "superseded stream must not be returned to pool");
    assert_eq!(
        server.accepts.load(Ordering::SeqCst),
        1,
        "rejection happened directly on the already-open persistent stream (no redial)"
    );
    assert!(
        engine_cli.halted().is_some(),
        "superseded client must halt immediately upon receiving Message::Superseded"
    );
    assert!(
        server.failures.lock().is_empty(),
        "Superseded is containment, not a serve failure: {:?}",
        *server.failures.lock()
    );

    server.stop().await;
}
