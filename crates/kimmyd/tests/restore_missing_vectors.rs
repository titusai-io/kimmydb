//! `kimmyd restore --until` and `--allow-missing-vectors` through the shipped binary:
//! help text, Case (b) server-re-embed output (including RW-42's hand-put vector notice),
//! Case (c) stopped output (cluster rejoin advice first, flag warning, EVERY document one per
//! line), Case (c) with `--allow-missing-vectors`, and `pay_vectors_owed` running after
//! `write_replay_floor`.

use std::path::PathBuf;
use std::process::Command;
use std::time::Duration;

use bson::doc;
use kimmy_core::{
    ChunkConfig, ChunkSource, DocId, MergePolicy, ProviderConfig, VectorConfig, VectorRecord,
};
use kimmy_storage::{Engine, RetentionPolicy, WalkScope, physical_now_ms};

const BIN: &str = env!("CARGO_BIN_EXE_kimmyd");

fn later() {
    std::thread::sleep(Duration::from_millis(12));
}

fn quiet_ms() -> u64 {
    later();
    let now = physical_now_ms();
    later();
    now
}

fn make_backup_with_missing_vectors(
    server_embeds: bool,
    count: i64,
) -> (tempfile::TempDir, PathBuf, u64) {
    let dir = tempfile::tempdir().unwrap();
    let store_path = dir.path().join("source.redb");
    let backup_path = dir.path().join("backup.kimmy");

    let cfg = VectorConfig {
        fields: vec!["text".into()],
        provider: if server_embeds {
            ProviderConfig::Ollama { model: "test".into(), endpoint: "http://127.0.0.1:9".into() }
        } else {
            ProviderConfig::Byo {}
        },
        dim: 4,
        metric: Default::default(),
        document_prefix: None,
        query_prefix: None,
        chunk: ChunkConfig::default(),
    };

    let engine = Engine::open(&store_path).unwrap();
    engine.create_collection_with_policy("shop", "orders", MergePolicy::Document, None).unwrap();
    engine.configure_vectors("shop", "orders", cfg.clone()).unwrap();
    let orders = engine.get_collection("shop", "orders").unwrap();
    let shadow = engine.vector_collection("shop", "orders").unwrap().unwrap();

    let put = |id: &DocId, text: &str| {
        let read = engine.read_source(&orders, id, &[]).unwrap().unwrap();
        let rec = VectorRecord {
            source: id.clone(),
            chunk: 0,
            source_hlc: read.stamp.hlc,
            source_node: read.stamp.node,
            source_epoch: read.stamp.epoch,
            source_lives: Vec::new(),
            marker: false,
            set: engine.new_vector_set(),
            vector: vec![1.0, 0.0, 0.0, 0.0],
            text: text.into(),
            config: Some(cfg.fingerprint()),
            source_oldest: read.oldest,
            text_fp: None,
        };
        engine.put_vectors(&shadow, id, &[rec]).unwrap();
    };

    for n in 1..=count {
        let id = DocId::String(format!("doc-{n:02}"));
        engine.insert(&orders, doc! { "_id": format!("doc-{n:02}"), "text": "before" }).unwrap();
        put(&id, "vec before");
    }
    let between = quiet_ms();
    for n in 1..=count {
        let id = DocId::String(format!("doc-{n:02}"));
        engine
            .replace(
                &orders,
                &id,
                doc! { "_id": format!("doc-{n:02}"), "text": "at target" },
                false,
            )
            .unwrap();
    }
    engine.collect_garbage_at(between + 1_000, RetentionPolicy::new(1, u64::MAX)).unwrap();
    let target_ms = quiet_ms();
    for n in 1..=count {
        let id = DocId::String(format!("doc-{n:02}"));
        put(&id, "vec after");
    }

    let mut file = std::fs::File::create(&backup_path).unwrap();
    engine.backup_to(&mut file, WalkScope::Request).unwrap();
    drop(engine);
    (dir, backup_path, target_ms)
}

#[test]
fn restore_help_prints_exact_allow_missing_vectors_help_text() {
    let out = Command::new(BIN).args(["restore", "--help"]).output().unwrap();
    assert!(out.status.success(), "stderr: {}", String::from_utf8_lossy(&out.stderr));
    let stdout = String::from_utf8_lossy(&out.stdout);
    let normalized = stdout.split_whitespace().collect::<Vec<_>>().join(" ");
    assert!(
        normalized.contains(
            "--allow-missing-vectors Go on where the vectors of a document at the target time \
             cannot be put back: leave those documents without vectors on every member, and list them."
        ),
        "CLAIM: exact help text for --allow-missing-vectors:\n{stdout}"
    );
}

#[test]
fn restore_case_b_prints_cost_and_client_hand_put_notice_and_pays_after_replay_floor() {
    let (_src, backup, target_ms) = make_backup_with_missing_vectors(true, 2);
    let dest = tempfile::tempdir().unwrap();
    let out = Command::new(BIN)
        .args([
            "--data-dir",
            dest.path().to_str().unwrap(),
            "restore",
            "--from",
            backup.to_str().unwrap(),
            "--until",
            &target_ms.to_string(),
        ])
        .output()
        .unwrap();
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(out.status.success(), "CLAIM: Case (b) restore exits 0:\n{stderr}");
    assert!(
        stderr.contains("at least 2 document(s) on this member"),
        "CLAIM: prints 'at least N' count:\n{stderr}"
    );
    assert!(
        stderr.contains("embedding provider will be asked again once the cluster runs"),
        "CLAIM: prints provider re-embed notice:\n{stderr}"
    );
    assert!(
        stderr.contains("missing from vector search until then"),
        "CLAIM: prints search gap notice:\n{stderr}"
    );
    assert!(
        stderr.contains("vectors a client put by hand for these documents are replaced"),
        "CLAIM (RW-42): prints client hand-put replacement sentence:\n{stderr}"
    );
    assert!(
        stderr.contains("doc-01") && stderr.contains("doc-02"),
        "prints preview ids:\n{stderr}"
    );

    // Verify `pay_vectors_owed` ran AFTER `write_replay_floor`: replay floor is strictly below the
    // paid empty sets, and `vectors_owed` is empty.
    let engine = Engine::open(&dest.path().join("kimmy.redb")).unwrap();
    assert_eq!(engine.vectors_owed_count().unwrap(), 0, "CLAIM: restore paid vectors_owed");
    let shadow = engine.vector_collection("shop", "orders").unwrap().unwrap();
    let orders = engine.get_collection("shop", "orders").unwrap();
    assert!(engine.vector_rescan(orders.id).unwrap().is_some(), "CLAIM: rescan mark written");
    let floor_text =
        std::fs::read_to_string(dest.path().join(kimmy_cluster::catchup::REPLAY_FLOOR_FILE))
            .expect("premise: replay floor written");
    let (mut floor_ms, mut floor_counter) = (None, 0u16);
    for line in floor_text.lines() {
        if let Some((k, v)) = line.split_once('=') {
            match k.trim() {
                "floor_ms" => floor_ms = v.trim().parse().ok(),
                "floor_counter" => floor_counter = v.trim().parse().unwrap_or(0),
                _ => {}
            }
        }
    }
    let replay_floor = kimmy_core::Hlc::new(floor_ms.expect("floor_ms"), floor_counter);
    for n in 1..=2 {
        let id = DocId::String(format!("doc-{n:02}"));
        let key = VectorRecord::id(&ChunkSource::from(&id), 0);
        let stamp = engine.document_stamp(&shadow, &key).unwrap().expect("empty set written");
        assert!(
            stamp.hlc > replay_floor,
            "CLAIM: empty set {:?} written strictly after replay floor {:?}",
            stamp.hlc,
            replay_floor
        );
    }
}

#[test]
fn restore_case_c_stops_with_cluster_advice_and_all_25_docs_and_succeeds_with_flag() {
    const COUNT: i64 = 25;
    let (_src, backup, target_ms) = make_backup_with_missing_vectors(false, COUNT);

    // Without `--allow-missing-vectors`: stops non-zero, cluster rejoin advice FIRST, flag warning
    // SECOND, and ALL 25 documents one per line.
    let dest_stop = tempfile::tempdir().unwrap();
    let stopped = Command::new(BIN)
        .args([
            "--data-dir",
            dest_stop.path().to_str().unwrap(),
            "restore",
            "--from",
            backup.to_str().unwrap(),
            "--until",
            &target_ms.to_string(),
        ])
        .output()
        .unwrap();
    let stderr = String::from_utf8_lossy(&stopped.stderr);
    assert!(!stopped.status.success(), "CLAIM: Case (c) stops without flag:\n{stderr}");
    let cluster_pos =
        stderr.find("empty data directory").expect("CLAIM: cluster rejoin advice printed");
    let flag_pos = stderr.find("--allow-missing-vectors").expect("CLAIM: flag guidance printed");
    let every_member_pos = stderr
        .find("left without vectors on every member, not only on this one")
        .expect("CLAIM: flag warning printed");
    assert!(cluster_pos < flag_pos, "CLAIM: cluster rejoin advice comes BEFORE flag");
    assert!(flag_pos < every_member_pos, "CLAIM: warning follows flag mention");
    for n in 1..=COUNT {
        let line = format!("  shop.orders doc-{n:02}");
        assert!(stderr.contains(&line), "CLAIM (M9): missing line `{line}` in:\n{stderr}");
    }

    // With `--allow-missing-vectors`: exits 0, headed "left without vectors on every member",
    // lists all 25 documents one per line, and pays empty sets.
    let dest_go = tempfile::tempdir().unwrap();
    let allowed = Command::new(BIN)
        .args([
            "--data-dir",
            dest_go.path().to_str().unwrap(),
            "restore",
            "--from",
            backup.to_str().unwrap(),
            "--until",
            &target_ms.to_string(),
            "--allow-missing-vectors",
        ])
        .output()
        .unwrap();
    let stderr_go = String::from_utf8_lossy(&allowed.stderr);
    assert!(allowed.status.success(), "CLAIM: succeeds with flag:\n{stderr_go}");
    assert!(
        stderr_go.contains("left without vectors on every member"),
        "CLAIM: heading present:\n{stderr_go}"
    );
    for n in 1..=COUNT {
        let line = format!("  shop.orders doc-{n:02}");
        assert!(stderr_go.contains(&line), "CLAIM: all 25 listed:\n{stderr_go}");
    }

    let engine = Engine::open(&dest_go.path().join("kimmy.redb")).unwrap();
    assert_eq!(engine.vectors_owed_count().unwrap(), 0, "CLAIM: all 25 paid");
    let shadow = engine.vector_collection("shop", "orders").unwrap().unwrap();
    for n in 1..=COUNT {
        let id = DocId::String(format!("doc-{n:02}"));
        assert!(engine.get_vectors(&shadow, &id).unwrap().is_empty());
        let key = VectorRecord::id(&ChunkSource::from(&id), 0);
        let raw = engine.get(&shadow, &key).unwrap().expect("empty set written");
        let rec: VectorRecord = bson::deserialize_from_document(raw).unwrap();
        assert!(rec.is_empty_set());
    }
}
