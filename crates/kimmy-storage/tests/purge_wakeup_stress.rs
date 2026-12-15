//! The drop purger never parks while an id it holds still owes rows, however creations move ids to the
//! front (`Engine::prioritise_purge`) around it.
//!
//! Ignored: a stress run, by hand, in release with test-hooks:
//!   cargo test -p kimmy-storage --release --features test-hooks --test purge_wakeup_stress -- --ignored --nocapture
//! It reads the purger's own DEBUG lines ("the drop purger waits", with `owed`): an idle wait that finds a
//! dropped id still owed rows is a purge the purger is not running, which only its next tick or notify
//! would resume. Knobs: PW_ITER (iterations, default 20), PW_DOCS (documents of the large drop, default
//! 12000), PW_THREADS (threads moving ids, default 4), PW_MAX_US (most a thread sleeps between two moves,
//! default 50000: quiet stretches longer than a chunk, so an id the purger lost is
//! seen idle before the next move puts it back).

// It reads the purger through the engine's test hooks, so it is built only with them.
#![cfg(feature = "test-hooks")]

use std::io::Write;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use kimmy_core::{Enforcement, IndexField};
use kimmy_storage::{Engine, StorageError};

fn env(name: &str, default: u64) -> u64 {
    std::env::var(name).ok().and_then(|v| v.parse().ok()).unwrap_or(default)
}

#[derive(Clone)]
struct Capture(Arc<parking_lot::Mutex<Vec<u8>>>);

impl Write for Capture {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0.lock().extend_from_slice(buf);
        Ok(buf.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

fn fill(engine: &Engine, name: &str, docs: u64) -> kimmy_core::CollectionId {
    engine.create_collection("shop", name).unwrap();
    for (index, path, filter) in [
        ("p_range", "size", bson::doc! { "size": { "$gt": 5 } }),
        ("p_exists", "tags", bson::doc! { "tags": { "$exists": true } }),
    ] {
        engine
            .create_index_with(
                "shop",
                name,
                vec![IndexField::ascending(path)],
                false,
                Enforcement::Local,
                Some(index.to_string()),
                None,
                Some(filter),
            )
            .unwrap();
    }
    let coll = engine.get_collection("shop", name).unwrap();
    let mut n = 0;
    while n < docs {
        let to = (n + 5_000).min(docs);
        let batch = (n..to)
            .map(|n| {
                let tags: Vec<&str> = if n % 2 == 1 { vec!["a"] } else { vec![] };
                bson::doc! { "_id": format!("d-{n:07}"), "size": (n % 10) as i64, "tags": tags }
            })
            .collect();
        engine.insert_many(&coll, batch).unwrap();
        n = to;
    }
    coll.id
}

/// xorshift64: enough randomness for interleavings, no dependency.
fn next(state: &mut u64) -> u64 {
    *state ^= *state << 13;
    *state ^= *state >> 7;
    *state ^= *state << 17;
    *state
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "a stress run: by hand, in release"]
async fn the_purger_never_parks_while_an_id_owes_rows() {
    let captured = Capture(Arc::default());
    let writer = captured.clone();
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::new("kimmy_storage::purge=debug"))
        .with_ansi(false)
        .with_writer(move || writer.clone())
        .init();

    let iterations = env("PW_ITER", 20);
    let docs = env("PW_DOCS", 12_000);
    let threads = env("PW_THREADS", 4);
    let max_us = env("PW_MAX_US", 50_000).max(1);
    let mut worst_age = Duration::ZERO;
    let mut total = Duration::ZERO;
    let mut dropped_rows = 0usize;
    for iteration in 0..iterations {
        let dir = tempfile::tempdir().unwrap();
        let engine = Arc::new(
            Engine::open_with_cache(&dir.path().join("kimmy.redb"), Some(8 << 20)).unwrap(),
        );
        let a = fill(&engine, "a", docs);
        let b = fill(&engine, "b", docs / 4);
        engine.drop_collection("shop", "a").unwrap();
        engine.drop_collection("shop", "b").unwrap();
        let counters = engine.purge_counters();
        // Counted before the purger starts: every row the drops left, which its INFO lines must account for.
        dropped_rows += engine.rows_under(a).unwrap() + engine.rows_under(b).unwrap();
        let purger = tokio::spawn(Arc::clone(&engine).run_drop_purger());

        let done = Arc::new(AtomicBool::new(false));
        let movers: Vec<_> = (0..threads)
            .map(|t| {
                let (engine, done) = (Arc::clone(&engine), Arc::clone(&done));
                let mut seed = 0x9E37_79B9_7F4A_7C15 ^ (iteration * 1_000 + t + 1);
                std::thread::spawn(move || {
                    while !done.load(Ordering::Relaxed) {
                        std::thread::sleep(Duration::from_micros(next(&mut seed) % max_us));
                        match next(&mut seed) % 10 {
                            0..=5 => engine.prioritise_purge(a),
                            6..=7 => engine.prioritise_purge(b),
                            _ => match engine.create_collection("shop", "a") {
                                Err(StorageError::CollectionPurging { .. }) => {}
                                Ok(_) => {}
                                Err(StorageError::Core(_)) => {}
                                Err(e) => panic!("creation: {e:?}"),
                            },
                        }
                    }
                })
            })
            .collect();

        let started = Instant::now();
        let mut max_age = Duration::ZERO;
        loop {
            tokio::time::sleep(Duration::from_millis(2)).await;
            if let Some(at) = counters.last_progress() {
                max_age = max_age.max(at.elapsed());
            }
            if !engine.purge_pending(a).unwrap() && !engine.purge_pending(b).unwrap() {
                break;
            }
            assert!(
                started.elapsed() < Duration::from_secs(120),
                "iteration {iteration}: the purges did not end in 120 s"
            );
        }
        let took = started.elapsed();
        done.store(true, Ordering::Relaxed);
        for mover in movers {
            mover.join().unwrap();
        }
        purger.abort();
        let _ = purger.await;
        println!(
            "PW iteration={iteration} secs={:.2} max_age_ms={}",
            took.as_secs_f64(),
            max_age.as_millis()
        );
        worst_age = worst_age.max(max_age);
        total += took;
    }

    let log = String::from_utf8_lossy(&captured.0.lock()).to_string();
    let waits: Vec<&str> = log.lines().filter(|l| l.contains("the drop purger waits")).collect();
    let parked: Vec<&str> = waits
        .iter()
        .copied()
        .filter(|l| {
            l.split_whitespace()
                .find_map(|field| field.strip_prefix("owed="))
                .and_then(|n| n.parse::<i64>().ok())
                .is_some_and(|n| n != 0)
        })
        .collect();
    let jumped = log
        .lines()
        .filter(|l| l.contains("the drop purger left an id") && l.contains("ended=\"jumped\""))
        .count();
    let entered = log.lines().filter(|l| l.contains("the drop purger takes an id")).count();
    // The INFO side: no idle wait said an id it began still owed rows, and the purges it reported finished account
    // for every row the drops left, however many segments the creations cut them into, in one line per purge.
    let owed_lines: Vec<&str> = log.lines().filter(|l| l.contains("still owes rows")).collect();
    let finished: Vec<&str> =
        log.lines().filter(|l| l.contains("removed what a dropped collection held")).collect();
    let finished_rows: usize = finished
        .iter()
        .filter_map(|l| {
            l.split_whitespace()
                .find_map(|field| field.strip_prefix("rows=")?.parse::<usize>().ok())
        })
        .sum();
    println!(
        "PW info: owed_lines={} finished_rows={finished_rows} dropped_rows={dropped_rows}",
        owed_lines.len()
    );
    assert!(owed_lines.is_empty(), "INFO said an id still owed rows:\n{}", owed_lines.join("\n"));
    assert_eq!(
        finished_rows, dropped_rows,
        "the finished lines account for every row the drops left"
    );
    assert!(
        finished.len() <= 2 * iterations as usize,
        "more than one finished line per purge:\n{}",
        finished.join("\n")
    );
    println!(
        "PW total_secs={:.1} worst_age_ms={} idle_waits={} parked_while_owed={} entries={} jumped_returns={}",
        total.as_secs_f64(),
        worst_age.as_millis(),
        waits.len(),
        parked.len(),
        entered,
        jumped
    );
    assert!(
        entered > 0 && jumped > 0,
        "the run did not exercise jumps: {entered} entries, {jumped} jumped returns"
    );
    assert!(
        parked.is_empty(),
        "the purger waited idle while rows were owed:\n{}",
        parked.join("\n")
    );
    assert!(worst_age < Duration::from_secs(2), "the purger went {worst_age:?} without progress");
}
