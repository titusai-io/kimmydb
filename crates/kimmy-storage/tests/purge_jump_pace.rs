//! The drop purger's pace while a creation of the dropped name is retried, and while
//! another collection takes small writes, measured at the storage layer.
//!
//! Ignored: a measurement, not a gate. Run in release with test-hooks:
//!   cargo test -p kimmy-storage --release --features test-hooks --test purge_jump_pace -- --ignored --nocapture
//! Knobs (environment): PJ_DOCS (documents in the dropped collection, default 100000),
//! PJ_AGE_DOCS (a collection of this many filled, dropped and purged first, default 0),
//! PJ_CACHE_MB (redb cache, default 8), PJ_PAGE_US (delay per page read the cache misses, default 0),
//! PJ_MODES (comma list of modes, default "none,prio,create,stream,create+stream").
//! A mode names what runs beside the purge: `prio` calls prioritise_purge every PJ_JUMP_MS (default 1000),
//! `create` tries the creation every PJ_JUMP_MS (the path of a creation refused while the name's purge
//! runs, which moves the id to the front), `stream` inserts one document into another collection every
//! PJ_STREAM_MS (default 125: two streams of 0.25 s).

// It reads the purger through the engine's test hooks, so it is built only with them.
#![cfg(feature = "test-hooks")]

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};

use kimmy_core::{Enforcement, IndexField};
use kimmy_storage::{Engine, StorageError};

fn env(name: &str, default: u64) -> u64 {
    std::env::var(name).ok().and_then(|v| v.parse().ok()).unwrap_or(default)
}

fn doc(n: u64) -> bson::Document {
    let k: Vec<i64> = if n.is_multiple_of(3) { vec![1, 2] } else { vec![(n % 5) as i64] };
    let tags: Vec<&str> = if n % 2 == 1 { vec!["a"] } else { vec![] };
    bson::doc! { "_id": format!("d-{n:07}"), "size": (n % 10) as i64, "k": k, "tags": tags, "pad": "b ".repeat(100) }
}

fn fill(engine: &Engine, db: &str, name: &str, docs: u64) -> kimmy_core::CollectionId {
    engine.create_collection(db, name).unwrap();
    for (index, path, filter) in [
        ("p_range", "size", bson::doc! { "size": { "$gt": 5 } }),
        ("p_exists", "tags", bson::doc! { "tags": { "$exists": true } }),
        ("p_arr", "k", bson::doc! { "k": [1, 2] }),
    ] {
        engine
            .create_index_with(
                db,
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
    let coll = engine.get_collection(db, name).unwrap();
    let mut n = 0;
    while n < docs {
        let to = (n + 5_000).min(docs);
        engine.insert_many(&coll, (n..to).map(doc).collect()).unwrap();
        n = to;
    }
    coll.id
}

#[derive(Debug)]
struct Run {
    mode: String,
    rows: usize,
    secs: f64,
    rows_per_s: f64,
    max_age_s: f64,
    jumps: u64,
    stream_writes: u64,
}

async fn run_mode(mode: &str) -> Run {
    let docs = env("PJ_DOCS", 100_000);
    let age_docs = env("PJ_AGE_DOCS", 0);
    let cache = env("PJ_CACHE_MB", 8) as usize * 1024 * 1024;
    let page_us = env("PJ_PAGE_US", 0);
    let jump_ms = env("PJ_JUMP_MS", 1_000);
    let stream_ms = env("PJ_STREAM_MS", 125);
    let dir = tempfile::tempdir().unwrap();
    let engine =
        Arc::new(Engine::open_with_cache(&dir.path().join("kimmy.redb"), Some(cache)).unwrap());

    let purger = tokio::spawn(Arc::clone(&engine).run_drop_purger());
    if age_docs > 0 {
        let aged = fill(&engine, "shop", "aged", age_docs);
        engine.drop_collection("shop", "aged").unwrap();
        while engine.purge_pending(aged).unwrap() {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }
    let id = fill(&engine, "shop", "hold", docs);
    let w = engine.create_collection("shop", "w").unwrap();
    // The gate holds the running purger while the rows are counted.
    engine.close_purge_gate();
    engine.drop_collection("shop", "hold").unwrap();
    let rows = engine.rows_under(id).unwrap();
    engine.set_test_page_read_delay(Duration::from_micros(page_us));
    let counters = engine.purge_counters();

    let done = Arc::new(AtomicBool::new(false));
    let jumps = Arc::new(AtomicU64::new(0));
    let writes = Arc::new(AtomicU64::new(0));
    let mut side = Vec::new();
    if mode.contains("prio") || mode.contains("create") {
        let (engine, done, jumps) = (Arc::clone(&engine), Arc::clone(&done), Arc::clone(&jumps));
        let create = mode.contains("create");
        side.push(std::thread::spawn(move || {
            while !done.load(Ordering::Relaxed) {
                std::thread::sleep(Duration::from_millis(jump_ms));
                if create {
                    match engine.create_collection("shop", "hold") {
                        Err(StorageError::CollectionPurging { .. }) => {}
                        Ok(_) => break,
                        Err(e) => panic!("creation: {e:?}"),
                    }
                } else {
                    engine.prioritise_purge(id);
                }
                jumps.fetch_add(1, Ordering::Relaxed);
            }
        }));
    }
    if mode.contains("stream") {
        let (engine, done, writes) = (Arc::clone(&engine), Arc::clone(&done), Arc::clone(&writes));
        side.push(std::thread::spawn(move || {
            let mut i = 0u64;
            while !done.load(Ordering::Relaxed) {
                let t = Instant::now();
                engine
                    .insert_many(&w, vec![bson::doc! { "_id": format!("w-{i:07}"), "t": i as i64 }])
                    .unwrap();
                i += 1;
                writes.fetch_add(1, Ordering::Relaxed);
                std::thread::sleep(Duration::from_millis(stream_ms).saturating_sub(t.elapsed()));
            }
        }));
    }

    let started = Instant::now();
    engine.open_purge_gate();
    let mut max_age = Duration::ZERO;
    loop {
        tokio::time::sleep(Duration::from_millis(20)).await;
        if let Some(at) = counters.last_progress() {
            max_age = max_age.max(at.elapsed());
        }
        if !engine.purge_pending(id).unwrap() {
            break;
        }
        assert!(
            started.elapsed() < Duration::from_secs(1_800),
            "{mode}: the purge did not end in 30 min"
        );
    }
    let secs = started.elapsed().as_secs_f64();
    done.store(true, Ordering::Relaxed);
    for s in side {
        s.join().unwrap();
    }
    purger.abort();
    Run {
        mode: mode.to_string(),
        rows,
        secs,
        rows_per_s: rows as f64 / secs,
        max_age_s: max_age.as_secs_f64(),
        jumps: jumps.load(Ordering::Relaxed),
        stream_writes: writes.load(Ordering::Relaxed),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "a measurement: run by hand in release"]
async fn purge_pace_beside_creations_and_writes() {
    let modes = std::env::var("PJ_MODES")
        .unwrap_or_else(|_| "none,prio,create,stream,create+stream".to_string());
    for mode in modes.split(',') {
        let run = run_mode(mode).await;
        println!(
            "PJ mode={:<14} rows={} secs={:.2} rows_per_s={:.0} max_age_s={:.2} jumps={} stream_writes={}",
            run.mode,
            run.rows,
            run.secs,
            run.rows_per_s,
            run.max_age_s,
            run.jumps,
            run.stream_writes
        );
    }
}
