//! `kimmyd` disables mimalloc Transparent Huge Pages (`allow_thp`) by default at
//! startup while preserving the `MIMALLOC_ALLOW_THP` environment variable override
//! ([ADR-288](../../../docs/decisions.md)).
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
    // On non-Linux targets, `ensure_thp_default()` runs in `main()` after
    // `_mi_options_post_init()` has already printed.
    #[cfg(target_os = "linux")]
    assert_eq!(
        value, "0",
        "kimmyd must disable mimalloc allow_thp by default (got option 'allow_thp': {value})"
    );
    #[cfg(not(target_os = "linux"))]
    let _ = value;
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
        RunningNode { child, _tmp: tmp }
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
}

#[cfg(target_os = "linux")]
mod ports;
