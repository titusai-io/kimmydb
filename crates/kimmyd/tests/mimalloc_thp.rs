//! `kimmyd` disables mimalloc Transparent Huge Pages (`allow_thp`) by default at
//! startup while preserving the `MIMALLOC_ALLOW_THP` environment variable override
//! ([ADR-288](../../../docs/decisions.md)), and gives back what a large request freed.
//!
//! These tests run against the shipped `kimmyd` binary so they verify the real
//! pre-main `.init_array` constructor ordering, mimalloc's `MIMALLOC_VERBOSE=1`
//! option table (including the `mi_option_allow_thp` enum index), and on Linux the
//! kernel's per-process `THP_enabled` status flag and `AnonHugePages` counter.

use std::process::Command;

/// Expected 0-based index of `mi_option_allow_thp` in mimalloc's `mi_option_t`
/// enum (`crates/kimmyd/src/allocator.rs`).
const EXPECTED_ALLOW_THP_INDEX: usize = 43;

/// Parses `option '<name>': <value>` lines emitted by mimalloc when
/// `MIMALLOC_VERBOSE=1` is set, preserving their exact enum order.
fn parse_mimalloc_options(stderr: &str) -> Vec<(String, String)> {
    stderr
        .lines()
        .filter_map(|line| {
            let rest = line.trim().strip_prefix("option '")?;
            let (name, val_rest) = rest.split_once("': ")?;
            // Strip optional trailing unit (e.g. "KiB") to get the numeric value.
            let value = val_rest.split_whitespace().next()?;
            Some((name.to_string(), value.to_string()))
        })
        .collect()
}

fn run_kimmyd_verbose(env: &[(&str, &str)]) -> Vec<(String, String)> {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_kimmyd"));
    cmd.arg("--version")
        .env("MIMALLOC_VERBOSE", "1")
        .env_remove("MIMALLOC_ALLOW_THP")
        .env_remove("mimalloc_allow_thp");
    for (k, v) in env {
        cmd.env(k, v);
    }
    let output = cmd.output().expect("spawning kimmyd --version");
    assert!(
        output.status.success(),
        "kimmyd --version failed: status={:?} stderr={}",
        output.status,
        String::from_utf8_lossy(&output.stderr)
    );
    let stderr = String::from_utf8(output.stderr).expect("mimalloc verbose output is UTF-8");
    let options = parse_mimalloc_options(&stderr);
    assert!(
        !options.is_empty(),
        "MIMALLOC_VERBOSE=1 produced no `option '...'` lines on stderr:\n{stderr}"
    );
    options
}

#[test]
fn default_disables_thp_and_matches_option_index() {
    let options = run_kimmyd_verbose(&[]);
    let found = options
        .iter()
        .enumerate()
        .find(|(_, (name, _))| name == "allow_thp")
        .expect("mimalloc verbose output did not list option 'allow_thp'");

    let (index, (_, value)) = found;
    assert_eq!(
        index, EXPECTED_ALLOW_THP_INDEX,
        "mi_option_allow_thp enum index drifted from {EXPECTED_ALLOW_THP_INDEX} to {index}; \
         update MI_OPTION_ALLOW_THP in crates/kimmyd/src/allocator.rs"
    );
    // On Linux, the `.init_array.00100` constructor runs before mimalloc's
    // `_mi_options_post_init()`, so `MIMALLOC_VERBOSE=1` prints `allow_thp: 0`.
    // On non-Linux targets, `ensure_defaults()` runs in `main()` after
    // `_mi_options_post_init()` has already printed.
    #[cfg(target_os = "linux")]
    assert_eq!(
        value, "0",
        "kimmyd must disable mimalloc allow_thp by default (got option 'allow_thp': {value})"
    );
    #[cfg(not(target_os = "linux"))]
    let _ = value;
}

/// The same for `page_reclaim_on_free`: a page that several threads free in stays with none of them.
#[test]
fn a_page_is_not_given_back_to_the_thread_that_filled_it() {
    const EXPECTED_INDEX: usize = 35;
    let options = run_kimmyd_verbose(&[("MIMALLOC_PAGE_RECLAIM_ON_FREE", "1")]);
    let index = options.iter().position(|(name, _)| name == "page_reclaim_on_free");
    assert_eq!(index, Some(EXPECTED_INDEX), "MI_OPTION_PAGE_RECLAIM_ON_FREE in allocator.rs");
    assert_eq!(options[EXPECTED_INDEX].1, "1", "the environment still decides");
    #[cfg(target_os = "linux")]
    assert_eq!(run_kimmyd_verbose(&[])[EXPECTED_INDEX].1, "-1");
}

#[test]
fn env_override_enables_and_disables_thp() {
    for (key, val, expected) in [
        ("MIMALLOC_ALLOW_THP", "1", "1"),
        ("MIMALLOC_ALLOW_THP", "true", "1"),
        ("MIMALLOC_ALLOW_THP", "yes", "1"),
        ("MIMALLOC_ALLOW_THP", "on", "1"),
        ("MIMALLOC_ALLOW_THP", "2", "2"),
        ("mimalloc_allow_thp", "1", "1"),
        ("MIMALLOC_ALLOW_THP", "0", "0"),
        ("MIMALLOC_ALLOW_THP", "false", "0"),
        ("MIMALLOC_ALLOW_THP", "no", "0"),
        ("MIMALLOC_ALLOW_THP", "off", "0"),
    ] {
        let options = run_kimmyd_verbose(&[(key, val)]);
        let (_, actual) = options
            .iter()
            .find(|(name, _)| name == "allow_thp")
            .expect("option 'allow_thp' present");
        assert_eq!(
            actual, expected,
            "{key}={val} expected option 'allow_thp': {expected}, got {actual}"
        );
    }
}

#[cfg(target_os = "linux")]
mod linux_proc_thp {
    use std::net::{SocketAddr, TcpStream};
    use std::process::{Child, Command, Stdio};
    use std::time::{Duration, Instant};

    use super::ports;

    struct RunningNode {
        child: Child,
        port: u16,
        _tmp: tempfile::TempDir,
    }

    impl Drop for RunningNode {
        fn drop(&mut self) {
            let _ = self.child.kill();
            let _ = self.child.wait();
        }
    }

    fn spawn_kimmyd(env: &[(&str, &str)]) -> RunningNode {
        let tmp = tempfile::tempdir().unwrap();
        let data_dir = tmp.path().join("data");
        std::fs::create_dir(&data_dir).unwrap();
        let port = ports::choose();
        let cfg = format!(
            "[server]\nbind = \"127.0.0.1:{port}\"\n\n[storage]\ndata_dir = \"{}\"\n\n[auth]\n\
             jwt_secret = \"mimalloc-thp-test-jwt-secret-value\"\n",
            data_dir.display()
        );
        let cfg_path = tmp.path().join("kimmy.toml");
        std::fs::write(&cfg_path, cfg).unwrap();

        let mut cmd = Command::new(env!("CARGO_BIN_EXE_kimmyd"));
        cmd.arg("--config")
            .arg(&cfg_path)
            .env("KIMMY_ROOT_PASSWORD", "mimalloc-thp-test-password")
            .env_remove("MIMALLOC_ALLOW_THP")
            .env_remove("mimalloc_allow_thp")
            .env_remove("RUST_LOG")
            .stdout(Stdio::null())
            .stderr(Stdio::null());
        for (k, v) in env {
            cmd.env(k, v);
        }
        let mut child = cmd.spawn().expect("spawning kimmyd");

        let addr: SocketAddr = ([127, 0, 0, 1], port).into();
        let deadline = Instant::now() + Duration::from_secs(20);
        loop {
            if let Some(status) = child.try_wait().unwrap() {
                panic!("kimmyd exited before binding {addr}: {status:?}");
            }
            if TcpStream::connect_timeout(&addr, Duration::from_millis(100)).is_ok() {
                break;
            }
            assert!(Instant::now() < deadline, "timed out waiting for kimmyd on {addr}");
            std::thread::sleep(Duration::from_millis(25));
        }
        RunningNode { child, port, _tmp: tmp }
    }

    fn proc_status_thp_enabled(pid: u32) -> Option<String> {
        let status = std::fs::read_to_string(format!("/proc/{pid}/status")).ok()?;
        status.lines().find_map(|line| {
            let val = line.strip_prefix("THP_enabled:")?;
            Some(val.trim().to_string())
        })
    }

    fn proc_smaps_anon_huge_kb(pid: u32) -> Option<u64> {
        let smaps = std::fs::read_to_string(format!("/proc/{pid}/smaps_rollup")).ok()?;
        smaps.lines().find_map(|line| {
            let val = line.strip_prefix("AnonHugePages:")?;
            val.split_whitespace().next()?.parse::<u64>().ok()
        })
    }

    #[test]
    fn linux_process_thp_status_respects_default_and_override() {
        let default_node = spawn_kimmyd(&[]);
        let default_pid = default_node.child.id();
        if let Some(thp) = proc_status_thp_enabled(default_pid) {
            assert_eq!(
                thp, "0",
                "default kimmyd process must have THP_enabled: 0 in /proc/{default_pid}/status"
            );
        }
        if let Some(anon_huge_kb) = proc_smaps_anon_huge_kb(default_pid) {
            assert_eq!(
                anon_huge_kb, 0,
                "default kimmyd process must have AnonHugePages: 0 kB (got {anon_huge_kb} kB)"
            );
        }
        drop(default_node);

        // Only assert the `MIMALLOC_ALLOW_THP=1` override keeps THP enabled when
        // the parent environment itself permits THP (hardened containers or
        // kernels may already inherit `PR_SET_THP_DISABLE=1`, which a child
        // process cannot clear).
        if proc_status_thp_enabled(std::process::id()).as_deref() == Some("1") {
            let override_node = spawn_kimmyd(&[("MIMALLOC_ALLOW_THP", "1")]);
            let override_pid = override_node.child.id();
            if let Some(thp) = proc_status_thp_enabled(override_pid) {
                assert_eq!(
                    thp, "1",
                    "MIMALLOC_ALLOW_THP=1 kimmyd process must have THP_enabled: 1 in \
                     /proc/{override_pid}/status"
                );
            }
        }
    }

    fn proc_status_anon_mib(pid: u32) -> u64 {
        let status = std::fs::read_to_string(format!("/proc/{pid}/status")).unwrap();
        let line = status.lines().find_map(|line| line.strip_prefix("RssAnon:")).unwrap();
        line.split_whitespace().next().unwrap().parse::<u64>().unwrap() / 1024
    }

    /// What a large request freed is given back by a node that has nothing to do after it. The allocator alone does it
    /// only when somebody frees more, and an idle node kept it for as long as it was looked at, 20 seconds.
    #[tokio::test]
    async fn an_idle_node_gives_back_what_a_large_request_freed() {
        let node = spawn_kimmyd(&[("KIMMY_MAX_BODY_BYTES", "100000000")]);
        let (pid, url) = (node.child.id(), |path| format!("http://127.0.0.1:{}{path}", node.port));
        let http = reqwest::Client::new();
        let start = Instant::now();
        while !http.get(url("/readyz")).send().await.is_ok_and(|a| a.status() == 200) {
            assert!(start.elapsed() < Duration::from_secs(60), "the node is not ready");
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        let login = serde_json::json!({"user": "root", "password": "mimalloc-thp-test-password"});
        let answer = http.post(url("/v1/auth/login")).json(&login).send().await.unwrap();
        let answer: serde_json::Value = answer.json().await.unwrap();
        let token = answer["token"].as_str().unwrap();
        let before = proc_status_anon_mib(pid);

        // Refused behind its last byte, so that nothing of it stays in the store or its page cache.
        let body = format!("{{\"a\": \"{}\"", "z".repeat(90 << 20));
        let sent = http.post(url("/v1/db/lab/coll/c/docs")).bearer_auth(token);
        let sent = sent.header("content-type", "application/json").body(body).send().await.unwrap();
        assert_eq!(sent.status(), 400);
        let after = proc_status_anon_mib(pid);
        assert!(after >= before + 60, "{after} MiB after the request, {before} before it");

        let until = Instant::now() + Duration::from_secs(10);
        let mut idle = after;
        while idle > before + 30 && Instant::now() < until {
            tokio::time::sleep(Duration::from_millis(250)).await;
            idle = proc_status_anon_mib(pid);
        }
        assert!(
            idle <= before + 30,
            "{idle} MiB of {after} after ten idle seconds, {before} before"
        );
    }
}

#[cfg(target_os = "linux")]
mod ports;
