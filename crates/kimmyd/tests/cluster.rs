//! The cluster verification harness: real `kimmyd` processes, driven the way
//! an operator's cluster actually runs.
//!
//! Every automated test before this one was transport-free or single-node by
//! design, and the two worst cluster bugs to date — gossip silently never
//! forming under the shipped compose file, and the collection-id encoding
//! that broke replication for ~48% of names — were both found only by
//! hand-driving real processes. This harness makes that discovery repeatable.
//!
//! # What is asserted, and why it is observable
//!
//! Membership is read from the `kimmy_cluster_members` gauge, added for this
//! harness: replication converging is **not** proof gossip formed, because
//! discovery alone can carry convergence while SWIM sits dark — which is
//! exactly what the compose bug did. The gauge reads the same `Members`
//! snapshot ownership derives from, so what these tests assert is what the
//! webhook dispatcher actually uses.
//!
//! # Why `SIGSTOP` stands in for a partition
//!
//! A stopped process holds its sockets but answers nothing — which is what a
//! partitioned peer looks like to SWIM: alive by every local record, silent on
//! the wire. Suspicion, declaration, and recovery on `SIGCONT` are the whole
//! partition story without container plumbing.
//!
//! # Running
//!
//! Ignored by default — each test boots a three-node cluster and waits on
//! real gossip timing. CI runs them explicitly:
//!
//! ```text
//! cargo test -p kimmyd --test cluster -- --ignored --test-threads=1
//! ```

#![cfg(unix)]

use std::process::{Child, Command, Stdio};
use std::time::Duration;

mod node_logs;
mod ports;

const ROOT_PASSWORD: &str = "harness-root-password";
const JWT_SECRET: &str = "a-shared-harness-jwt-secret-value";
const CLUSTER_SECRET: &str = "a-shared-harness-cluster-secret";

/// How long a condition may take before the harness gives up on it.
///
/// Generous on purpose: these tests run on loaded CI machines, and a timeout
/// that flakes teaches people to rerun failures instead of reading them. The
/// happy path resolves in a few seconds; the budget only matters when
/// something is genuinely wrong.
///
/// From `KIMMY_TEST_PATIENCE_SECS` when set, so CI can raise it without moving
/// the default a developer runs against. A local run resolves in a few seconds
/// and a longer budget would only make a genuine hang slower to report; a
/// two-core CI runner starting three daemons is a different machine and gets a
/// different number.
const DEFAULT_PATIENCE_SECS: u64 = 90;

fn patience() -> Duration {
    Duration::from_secs(
        std::env::var("KIMMY_TEST_PATIENCE_SECS")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(DEFAULT_PATIENCE_SECS),
    )
}
const POLL: Duration = Duration::from_millis(250);

/// One spawned `kimmyd`, killed on drop.
struct Node {
    name: &'static str,
    /// Behind a lock so `wait_ready`, which only reads the node, can ask
    /// whether it has exited.
    child: std::sync::Mutex<Child>,
    pid: u32,
    cluster: u16,
    /// Chosen by [`ports::choose`], as the cluster port is, and not port 0:
    /// a clustered node advertises its configured HTTP address to its peers'
    /// topology (ADR-051), and `every_node_can_tell_a_client_about_every_node`
    /// checks that address is where it really listens.
    http: u16,
    dir: tempfile::TempDir,
}

impl Node {
    /// Spawn a node with clustering on, at a pre-allocated cluster port,
    /// seeded with the given cluster ports.
    ///
    /// The cluster port is chosen by the caller because seed lists are
    /// mutual: a node with `cluster.enabled` and no seeds refuses to start —
    /// the harness learned that by watching node A die on its first run — so
    /// every node's seed must name a port that exists before anything spawns.
    ///
    /// Sync and discovery intervals are shortened so the tests wait on
    /// gossip's own timing, not on configuration chosen for production.
    ///
    /// `storage` is added to the node's `[storage]` section, for a test that
    /// needs a setting the other tests do not.
    fn spawn_with(name: &'static str, cluster: u16, seeds: &[u16], storage: &str) -> Node {
        Self::spawn_with_interval(name, cluster, seeds, storage, 1)
    }

    /// [`Self::spawn_with`], with the sync interval a test chooses rather
    /// than the shortened default: a test proving something about the gap
    /// *between* ticks needs the interval wide enough that the gap it is
    /// measuring cannot be mistaken for an ordinary tick boundary.
    fn spawn_with_interval(
        name: &'static str,
        cluster: u16,
        seeds: &[u16],
        storage: &str,
        sync_interval_secs: u64,
    ) -> Node {
        Self::spawn_configured(name, cluster, seeds, storage, sync_interval_secs, "")
    }

    /// [`Self::spawn_with_interval`], with `cluster_extra` added to the node's
    /// `[cluster]` section: `catch_up_wait_secs`, `expected_members`.
    fn spawn_configured(
        name: &'static str,
        cluster: u16,
        seeds: &[u16],
        storage: &str,
        sync_interval_secs: u64,
        cluster_extra: &str,
    ) -> Node {
        Self::spawn_configured_with_env(
            name,
            cluster,
            seeds,
            storage,
            sync_interval_secs,
            cluster_extra,
            &[],
        )
    }

    fn spawn_configured_with_env(
        name: &'static str,
        cluster: u16,
        seeds: &[u16],
        storage: &str,
        sync_interval_secs: u64,
        cluster_extra: &str,
        env: &[(&str, &str)],
    ) -> Node {
        let dir = tempfile::tempdir().unwrap();
        let http = ports::choose();
        let seed_list =
            seeds.iter().map(|p| format!("\"127.0.0.1:{p}\"")).collect::<Vec<_>>().join(", ");

        let config = format!(
            r#"
[server]
bind = "127.0.0.1:{http}"

[storage]
data_dir = "{data}"
# Expiry runs every second rather than every sixty, so a TTL test waits on
# ownership settling rather than on a production cadence.
ttl_interval_secs = 1
{storage}

[auth]
jwt_secret = "{JWT_SECRET}"

[cluster]
enabled = true
bind = "127.0.0.1:{cluster}"
seeds = [{seed_list}]
cluster_secret = "{CLUSTER_SECRET}"
sync_interval_secs = {sync_interval_secs}
{discovery}
{cluster_extra}

[webhooks]
allowed_hosts = ["127.0.0.1"]
"#,
            data = dir.path().join("data").display(),
            // The template's own, unless `cluster_extra` sets one.
            discovery = if cluster_extra.contains("discovery_interval_secs") {
                ""
            } else {
                "discovery_interval_secs = 2"
            },
        );
        let config_path = dir.path().join("kimmy.toml");
        std::fs::write(&config_path, config).unwrap();

        // Logs go to files in the scratch dir, so a failing run leaves
        // something to read rather than interleaved noise on the test output.
        let stdout = std::fs::File::create(dir.path().join("stdout.log")).unwrap();
        let stderr = std::fs::File::create(dir.path().join("stderr.log")).unwrap();

        let mut command = Command::new(env!("CARGO_BIN_EXE_kimmyd"));
        for (key, value) in env {
            command.env(key, value);
        }
        let child = command
            .arg("--config")
            .arg(&config_path)
            .env("KIMMY_ROOT_PASSWORD", ROOT_PASSWORD)
            .stdout(Stdio::from(stdout))
            .stderr(Stdio::from(stderr))
            .spawn()
            .expect("spawning kimmyd");

        let pid = child.id();
        Node { name, child: std::sync::Mutex::new(child), pid, cluster, http, dir }
    }

    /// Stop this node with SIGTERM, wait for it, and start it again on the
    /// same data directory and ports, with `env` added. The run before keeps
    /// its logs as `stdout.before.log` and `stderr.before.log`.
    fn restart_with(&mut self, env: &[(&str, &str)]) -> std::process::ExitStatus {
        let exited = self.child.get_mut().unwrap().try_wait().unwrap();
        let status = match exited {
            Some(status) => status,
            None => {
                self.signal("TERM");
                self.wait_exit(Duration::from_secs(60))
            }
        };
        for log in ["stdout", "stderr"] {
            let _ = std::fs::rename(
                self.dir.path().join(format!("{log}.log")),
                self.dir.path().join(format!("{log}.before.log")),
            );
        }
        let stdout = std::fs::File::create(self.dir.path().join("stdout.log")).unwrap();
        let stderr = std::fs::File::create(self.dir.path().join("stderr.log")).unwrap();
        let mut command = Command::new(env!("CARGO_BIN_EXE_kimmyd"));
        for (key, value) in env {
            command.env(key, value);
        }
        let child = command
            .arg("--config")
            .arg(self.dir.path().join("kimmy.toml"))
            .env("KIMMY_ROOT_PASSWORD", ROOT_PASSWORD)
            .stdout(Stdio::from(stdout))
            .stderr(Stdio::from(stderr))
            .spawn()
            .expect("spawning kimmyd");
        self.pid = child.id();
        *self.child.get_mut().unwrap() = child;
        status
    }

    /// Wait up to `within` for the process to end, and report its status.
    fn wait_exit(&self, within: Duration) -> std::process::ExitStatus {
        let deadline = std::time::Instant::now() + within;
        loop {
            if let Some(status) = self.child.lock().unwrap().try_wait().unwrap() {
                return status;
            }
            assert!(std::time::Instant::now() < deadline, "{} did not exit", self.name);
            std::thread::sleep(POLL);
        }
    }

    fn log(&self) -> String {
        std::fs::read_to_string(self.dir.path().join("stdout.log")).unwrap_or_default()
    }

    fn url(&self, path: &str) -> String {
        format!("http://127.0.0.1:{}{path}", self.http)
    }

    /// This node's durable id, read from `/readyz`.
    ///
    /// Webhook ownership hashes node ids rather than addresses (ADR-051), so
    /// the harness has to ask each node who it is rather than deriving it from
    /// where it is listening.
    async fn node_id(&self, client: &reqwest::Client) -> kimmy_core::NodeId {
        let body: serde_json::Value =
            client.get(self.url("/readyz")).send().await.unwrap().json().await.unwrap();
        body["node"].as_str().expect("readyz reports a node id").parse().expect("a valid node id")
    }

    async fn wait_ready(&self, client: &reqwest::Client) {
        if let Err(exited) = self.try_ready(client).await {
            panic!("{exited}");
        }
    }

    /// [`Self::wait_ready`], answering at once, with the node's stderr, when
    /// the node has exited instead of waiting out the patience budget for a
    /// process that is gone. A port taken before the node bound it cost CI
    /// four minutes that way.
    async fn try_ready(&self, client: &reqwest::Client) -> Result<(), Exited> {
        let budget = patience();
        let deadline = std::time::Instant::now() + budget;
        loop {
            if let Ok(res) = client.get(self.url("/readyz")).send().await
                && res.status().is_success()
            {
                return Ok(());
            }
            if let Ok(Some(status)) = self.child.lock().unwrap().try_wait() {
                let stderr =
                    std::fs::read_to_string(self.dir.path().join("stderr.log")).unwrap_or_default();
                return Err(Exited { name: self.name, status, stderr });
            }
            if std::time::Instant::now() >= deadline {
                panic!("{}", self.never_became_healthy(budget));
            }
            tokio::time::sleep(POLL).await;
        }
    }

    /// Why the node never answered, with its own stderr in the message.
    ///
    /// The failure used to name the path to `stderr.log` and stop there. On CI
    /// nothing ever reads that file -- the runner is gone by the time anyone
    /// looks -- so "never became healthy" was indistinguishable between a node
    /// still booting on a loaded two-core machine and one that died with a real
    /// startup error. That ambiguity has cost a human the question "is `main`
    /// broken?" three times.
    ///
    /// **A red that cannot tell a flake from a regression is the same defect as
    /// a green that cannot fail**: the signal does not discriminate, so it
    /// cannot be acted on. The log goes in the panic message, where the CI
    /// output already is.
    fn never_became_healthy(&self, budget: Duration) -> String {
        let path = self.dir.path().join("stderr.log");
        let log = stderr_tail(&path);
        format!(
            "{}: never became healthy within {budget:?}.\n\
             Read the log below before rerunning: empty or ending mid-startup means the \
             runner was slower than the budget, and naming an error means a regression. \
             Raise KIMMY_TEST_PATIENCE_SECS for the former; do not rerun for the latter.\n\
             --- {} stderr ({}) ---\n{log}\n--- end ---",
            self.name,
            self.name,
            path.display(),
        )
    }

    async fn login(&self, client: &reqwest::Client) -> String {
        let res: serde_json::Value = client
            .post(self.url("/v1/auth/login"))
            .json(&serde_json::json!({ "user": "root", "password": ROOT_PASSWORD }))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        res["token"].as_str().expect("a token").to_string()
    }

    /// The raw text of one series from `/metrics`, scraped like an operator
    /// would. `None` only when the series itself is absent -- shared by
    /// [`Self::gauge`] and [`Self::gauge_f64`], so there is one place that
    /// reads the wire text rather than two that could drift.
    async fn scrape_value(&self, client: &reqwest::Client, name: &str) -> Option<String> {
        let body = client.get(self.url("/metrics")).send().await.ok()?.text().await.ok()?;
        let prefix = format!("{name} ");
        body.lines()
            .find(|l| l.starts_with(&prefix))
            .and_then(|l| l.split_whitespace().nth(1))
            .map(str::to_owned)
    }

    /// An integer gauge from `/metrics`. `None` only when the series is
    /// absent; a series present but not an integer is a caller's mistake,
    /// not a missing reading, and panics rather than returning `None` --
    /// `kimmy_replication_lag_seconds` and the like render as a float in
    /// seconds, and a `.parse::<u64>()` that silently dropped that to
    /// `None` is what let a real regression hide behind a passing test.
    /// Use [`Self::gauge_f64`] for a series that renders as a float.
    async fn gauge(&self, client: &reqwest::Client, name: &str) -> Option<u64> {
        let raw = self.scrape_value(client, name).await?;
        Some(
            raw.parse()
                .unwrap_or_else(|_| panic!("`{name}` = `{raw}` is not an integer; use gauge_f64")),
        )
    }

    /// [`Self::gauge`], for a gauge rendered as a float (seconds, not
    /// milliseconds) -- `kimmy_replication_lag_seconds` and the like.
    async fn gauge_f64(&self, client: &reqwest::Client, name: &str) -> Option<f64> {
        let raw = self.scrape_value(client, name).await?;
        Some(raw.parse().unwrap_or_else(|_| panic!("`{name}` = `{raw}` is not a float")))
    }

    async fn members_gauge(&self, client: &reqwest::Client) -> Option<u64> {
        self.gauge(client, "kimmy_cluster_members").await
    }

    fn signal(&self, sig: &str) {
        let status =
            Command::new("kill").arg(format!("-{sig}")).arg(self.pid.to_string()).status().unwrap();
        assert!(status.success(), "kill -{sig} {}", self.pid);
    }
}

impl Drop for Node {
    fn drop(&mut self) {
        // SIGKILL rather than a graceful stop: a stopped (SIGSTOP) child
        // ignores everything else, and these are scratch nodes. Unchecked,
        // unlike `signal` — the child may already be dead by a test's own
        // hand, and panicking in a drop during unwind aborts the test binary.
        let _ = Command::new("kill").arg("-KILL").arg(self.pid.to_string()).status();
        if let Ok(child) = self.child.get_mut() {
            let _ = child.wait();
        }
        // Kept only when the test failed, and only after the kill, so the
        // files are complete. Every assertion but `wait_ready`'s used to lose
        // them with the scratch directory.
        node_logs::keep_if_failing(
            &node_logs::destination(),
            self.name,
            self.pid,
            &[&self.dir.path().join("stdout.log"), &self.dir.path().join("stderr.log")],
        );
    }
}

/// A node that exited before it became healthy.
struct Exited {
    name: &'static str,
    status: std::process::ExitStatus,
    stderr: String,
}

impl std::fmt::Display for Exited {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "{} exited ({}) before it became healthy.\n--- {} stderr ---\n{}\n--- end ---",
            self.name, self.status, self.name, self.stderr
        )
    }
}

/// The tail of a node's `stderr.log`, as a reader needs it in a panic message.
///
/// A node that failed says so at the END, so an early boot line is not what is
/// wanted; and the three states have to be distinguishable, because that is the
/// whole point of printing it — an empty log means the process had not reached a
/// startup error, a log naming one means a regression, and an unreadable file
/// means neither and should say so rather than looking like the first.
fn stderr_tail(path: &std::path::Path) -> String {
    const TAIL: usize = 40;
    match std::fs::read_to_string(path) {
        Ok(text) if text.trim().is_empty() => {
            "<empty: the process wrote nothing, so it had not reached a startup error>".to_string()
        }
        Ok(text) => {
            let lines: Vec<&str> = text.lines().collect();
            let from = lines.len().saturating_sub(TAIL);
            format!("last {} line(s):\n{}", lines.len() - from, lines[from..].join("\n"))
        }
        Err(e) => format!("<could not be read: {e}>"),
    }
}

/// The three states `stderr_tail` has to tell apart.
///
/// Not `#[ignore]`d with the cluster tests: it needs no daemon, and the whole
/// value of the dump is that it discriminates — a message that said the same
/// thing in all three cases would be the ambiguity it was written to remove.
#[test]
fn the_stderr_tail_distinguishes_empty_failing_and_unreadable() {
    let dir = tempfile::tempdir().unwrap();

    let missing = dir.path().join("nothing-here.log");
    let answer = stderr_tail(&missing);
    assert!(answer.contains("could not be read"), "{answer}");

    let empty = dir.path().join("empty.log");
    std::fs::write(&empty, "   \n\n").unwrap();
    let answer = stderr_tail(&empty);
    assert!(answer.contains("had not reached a startup error"), "{answer}");

    // A real startup failure: the reason is the LAST thing written, which is
    // why the tail is what is kept.
    let failed = dir.path().join("failed.log");
    let mut text: String = (0..100).map(|i| format!("boot line {i}\n")).collect();
    text.push_str("Error: address already in use\n");
    std::fs::write(&failed, &text).unwrap();
    let answer = stderr_tail(&failed);
    assert!(answer.contains("address already in use"), "the reason must survive: {answer}");
    assert!(!answer.contains("boot line 0\n"), "and the early noise must not: {answer}");
    assert!(answer.contains("last 40 line(s)"), "{answer}");
}

/// A node's logs outlive its scratch directory when, and only when, the test
/// that spawned it fails. Not `#[ignore]`d either: it needs no daemon.
#[test]
fn a_failing_test_keeps_its_nodes_logs_and_a_passing_one_does_not() {
    struct Spawned<'a> {
        scratch: &'a std::path::Path,
        into: &'a std::path::Path,
        kept: &'a std::cell::Cell<Option<std::path::PathBuf>>,
    }
    impl Drop for Spawned<'_> {
        fn drop(&mut self) {
            let logs = [&self.scratch.join("stdout.log"), &self.scratch.join("stderr.log")];
            self.kept.set(node_logs::keep_if_failing(
                self.into,
                "node-a",
                42,
                &logs.map(|p| p.as_path()),
            ));
        }
    }
    let scratch = tempfile::tempdir().unwrap();
    std::fs::write(scratch.path().join("stdout.log"), "WARN peer connection failed\n").unwrap();
    std::fs::write(scratch.path().join("stderr.log"), "thread panicked\n").unwrap();
    let into = tempfile::tempdir().unwrap();
    let kept = std::cell::Cell::new(None);

    drop(Spawned { scratch: scratch.path(), into: into.path(), kept: &kept });
    assert_eq!(kept.take(), None, "a passing test keeps nothing");
    assert_eq!(std::fs::read_dir(into.path()).unwrap().count(), 0);

    let failed = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let _node = Spawned { scratch: scratch.path(), into: into.path(), kept: &kept };
        panic!("an assertion in the test body");
    }));
    assert!(failed.is_err());
    let at = kept.take().expect("a failing test keeps its nodes' logs");
    assert!(at.starts_with(into.path()) && at.ends_with("node-a-42"), "{}", at.display());
    let read = |name: &str| std::fs::read_to_string(at.join(name)).unwrap();
    assert_eq!(read("stdout.log"), "WARN peer connection failed\n");
    assert_eq!(read("stderr.log"), "thread panicked\n");
}

/// Wait until `condition` holds, or fail with `what` after [`patience`].
async fn eventually<F, Fut>(what: &str, mut condition: F)
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = bool>,
{
    let budget = patience();
    let deadline = std::time::Instant::now() + budget;
    loop {
        if condition().await {
            return;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "gave up waiting for: {what} (after {budget:?})"
        );
        tokio::time::sleep(POLL).await;
    }
}

/// Spawn the standard three-node shape: A and B seed each other, C seeds
/// only A.
///
/// C learning that B exists is therefore only possible through gossip — the
/// seed list never names B to C — which makes membership convergence itself
/// the "an unseeded member is learned" assertion.
async fn three_nodes(client: &reqwest::Client) -> (Node, Node, Node) {
    three_nodes_with(client, "").await
}

/// [`three_nodes`], with `storage` added to each node's `[storage]` section.
///
/// Ports come from [`ports::choose`], which no outbound connection can be
/// given. Should another process take one before its node binds it anyway,
/// the node exits with it in use, and the three start again on new ports:
/// a few attempts, each answered as soon as a node exits.
async fn three_nodes_with(client: &reqwest::Client, storage: &str) -> (Node, Node, Node) {
    three_nodes_at(client, storage, 1).await
}

async fn three_nodes_with_env(
    client: &reqwest::Client,
    storage: &str,
    env: &[(&str, &str)],
) -> (Node, Node, Node) {
    const ATTEMPTS: usize = 5;
    for _ in 0..ATTEMPTS {
        let (pa, pb, pc) = (ports::choose(), ports::choose(), ports::choose());
        let a = Node::spawn_configured_with_env("node-a", pa, &[pb], storage, 1, "", env);
        let b = Node::spawn_configured_with_env("node-b", pb, &[pa], storage, 1, "", env);
        let c = Node::spawn_configured_with_env("node-c", pc, &[pa], storage, 1, "", env);
        let mut collided = false;
        for node in [&a, &b, &c] {
            match node.try_ready(client).await {
                Ok(()) => {}
                Err(exited) if ports::in_use(&exited.stderr) => {
                    eprintln!("{exited}\nstarting the three again on new ports");
                    collided = true;
                    break;
                }
                Err(exited) => panic!("{exited}"),
            }
        }
        if !collided {
            return (a, b, c);
        }
    }
    panic!("{ATTEMPTS} attempts at three nodes each lost a port to another process");
}

/// [`three_nodes_with`], every member at `sync_interval_secs`.
async fn three_nodes_at(
    client: &reqwest::Client,
    storage: &str,
    sync_interval_secs: u64,
) -> (Node, Node, Node) {
    const ATTEMPTS: usize = 5;
    for _ in 0..ATTEMPTS {
        let (pa, pb, pc) = (ports::choose(), ports::choose(), ports::choose());
        let interval = sync_interval_secs;
        let a = Node::spawn_with_interval("node-a", pa, &[pb], storage, interval);
        let b = Node::spawn_with_interval("node-b", pb, &[pa], storage, interval);
        let c = Node::spawn_with_interval("node-c", pc, &[pa], storage, interval);
        let mut collided = false;
        for node in [&a, &b, &c] {
            match node.try_ready(client).await {
                Ok(()) => {}
                Err(exited) if ports::in_use(&exited.stderr) => {
                    eprintln!("{exited}\nstarting the three again on new ports");
                    collided = true;
                    break;
                }
                Err(exited) => panic!("{exited}"),
            }
        }
        if !collided {
            return (a, b, c);
        }
    }
    panic!("{ATTEMPTS} attempts at three nodes each lost a port to another process");
}

/// A cluster port taken by another process between its choosing and its
/// node's bind: the node exits with it in use, and the harness starts the
/// three again on new ports at once rather than waiting out its patience for
/// a process that is gone. The collision is made on purpose, on node A's
/// port; the cluster that forms is on the ports of the next attempt.
#[tokio::test]
#[ignore = "boots a real three-node cluster; run with --ignored"]
async fn a_cluster_port_taken_before_its_node_binds_starts_the_three_again() {
    let client = reqwest::Client::new();
    ports::occupy_next(1);
    let started = std::time::Instant::now();
    let (a, b, c) = three_nodes(&client).await;
    let taken = ports::occupied();
    assert_eq!(taken.len(), 1, "the collision was made: {taken:?}");
    assert!(![a.cluster, b.cluster, c.cluster].contains(&taken[0]), "on new ports");
    assert!(
        started.elapsed() < patience() / 2,
        "started again at once, not after the patience budget: {:?}",
        started.elapsed()
    );
    eventually("gossip to form", || all_report(&client, vec![&a, &b, &c], 2)).await;
}

/// Every node reports exactly `expected` on the members gauge.
///
/// Takes the nodes by value so the future owns its list — a borrowed slice
/// of temporaries does not outlive the future a closure returns.
async fn all_report(client: &reqwest::Client, nodes: Vec<&Node>, expected: u64) -> bool {
    for node in nodes {
        if node.members_gauge(client).await != Some(expected) {
            return false;
        }
    }
    true
}

/// A write on a healthy member reaches an observer whose peers include `frozen`
/// members that were frozen just before it, and how long that takes. **A
/// measurement more than a test**: it prints the time and asserts only that the
/// write arrives within a minute, because the time has two parts and only one of
/// them is bounded tightly.
///
/// The observer's sync tick dials its chosen peers (up to the fanout of three). A
/// frozen member (`SIGSTOP`: the kernel accepts the connection, nothing answers)
/// holds a dial for the TLS bound of 5 s. The dials were one after the other with
/// the rounds, so a healthy peer behind `n` frozen ones waited `5 n` s for its
/// turn; they are together now, so the wait is one bound whatever `n` is. That
/// is the part this change bounds, and under load the runs without the second
/// part land at 7 to 12 s.
///
/// The second part: a peer that froze **after** its connection was made, in the
/// middle of a tick, holds its round for the request timeout (30 s), and the
/// rounds are one after another, so two such peers are 60 s and a healthy peer
/// behind them waits. On a loaded two-core box that is a third of the runs. It is
/// not changed here (a bound on a round's first reply would be); a minute is what
/// the assertion allows it.
async fn a_write_reaches_the_observer_past_frozen_members(frozen: usize) {
    const NAMES: [&str; 3] = ["node-f1", "node-f2", "node-f3"];
    let client = reqwest::Client::new();
    let (po, ph) = (ports::choose(), ports::choose());
    let observer = Node::spawn_with_interval("node-o", po, &[ph], "", 1);
    let healthy = Node::spawn_with_interval("node-h", ph, &[po], "", 1);
    let frozen_nodes: Vec<Node> = (0..frozen)
        .map(|i| Node::spawn_with_interval(NAMES[i], ports::choose(), &[po], "", 1))
        .collect();
    let mut everyone: Vec<&Node> = vec![&observer, &healthy];
    everyone.extend(frozen_nodes.iter());
    for node in &everyone {
        node.try_ready(&client).await.unwrap_or_else(|exited| panic!("{exited}"));
    }
    eventually("gossip to form", || all_report(&client, everyone.clone(), frozen as u64 + 1)).await;

    let token = healthy.login(&client).await;
    for path_and_body in [
        ("/v1/db/shop/collections".to_string(), serde_json::json!({ "name": "c" })),
        ("/v1/db/shop/coll/c/docs".to_string(), serde_json::json!({ "_id": 0 })),
    ] {
        client
            .post(healthy.url(&path_and_body.0))
            .bearer_auth(&token)
            .json(&path_and_body.1)
            .send()
            .await
            .unwrap();
    }
    let seen = |id: u64| {
        let (client, observer) = (&client, &observer);
        async move {
            let token = observer.login(client).await;
            let Ok(res) = client
                .post(observer.url("/v1/db/shop/coll/c/find"))
                .bearer_auth(&token)
                .json(&serde_json::json!({ "filter": { "_id": id } }))
                .send()
                .await
            else {
                return false;
            };
            let Ok(body) = res.json::<serde_json::Value>().await else {
                return false;
            };
            body["count"].as_u64() == Some(1)
        }
    };
    eventually("the first write to reach the observer", || seen(0)).await;

    for node in &frozen_nodes {
        node.signal("STOP");
    }
    let started = std::time::Instant::now();
    client
        .post(healthy.url("/v1/db/shop/coll/c/docs"))
        .bearer_auth(&token)
        .json(&serde_json::json!({ "_id": 1 }))
        .send()
        .await
        .unwrap();
    while !seen(1).await {
        assert!(
            started.elapsed() < Duration::from_secs(60),
            "the write never reached the observer"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let took = started.elapsed();
    eprintln!("write reached the observer after {took:?} past {frozen} frozen");
}

#[tokio::test]
#[ignore = "boots a real cluster; run with --ignored"]
async fn a_write_reaches_an_observer_past_one_frozen_member() {
    a_write_reaches_the_observer_past_frozen_members(1).await;
}

#[tokio::test]
#[ignore = "boots a real cluster; run with --ignored"]
async fn a_write_reaches_an_observer_past_two_frozen_members() {
    a_write_reaches_the_observer_past_frozen_members(2).await;
}

#[tokio::test]
#[ignore = "boots a real cluster; run with --ignored"]
async fn a_write_reaches_an_observer_past_three_frozen_members() {
    a_write_reaches_the_observer_past_frozen_members(3).await;
}

// ---------------------------------------------------------------------------
// Membership
// ---------------------------------------------------------------------------

#[tokio::test]
#[ignore = "boots a real three-node cluster; run with --ignored"]
async fn gossip_forms_and_survives_a_stall_and_a_death() {
    let client = reqwest::Client::new();
    let (a, b, c) = three_nodes(&client).await;

    // Formation. The gauge counts *peers* — the live set SWIM maintains
    // never contains the node holding it — so a formed three-node cluster
    // reads 2 everywhere. C was never told about B, so this is also the
    // unseeded-member assertion. Asserting the *gauge* rather than
    // replication is the compose-bug regression: discovery alone once
    // carried replication while gossip sat dark.
    eventually("all three nodes to see two live peers", || {
        all_report(&client, vec![&a, &b, &c], 2)
    })
    .await;

    // A stall is a partition as SWIM sees one: the process holds its sockets
    // and answers nothing. Suspicion must remove it from the live set...
    c.signal("STOP");
    eventually("the survivors to declare the stalled node down", || {
        all_report(&client, vec![&a, &b], 1)
    })
    .await;

    // ...and a resumed node must rejoin without a restart: foca renews its
    // incarnation when it learns it was declared dead.
    c.signal("CONT");
    eventually("the resumed node to rejoin without restarting", || {
        all_report(&client, vec![&a, &b, &c], 2)
    })
    .await;

    // A real death, distinct from a stall: the port is gone, not silent.
    c.signal("KILL");
    eventually("the survivors to declare the killed node down", || {
        all_report(&client, vec![&a, &b], 1)
    })
    .await;
}

/// Each member hears the others' blocks on the replication contact: three real
/// nodes each see both peers as eligible, none unknown, none catching up or
/// yielding (ADR-201).
#[tokio::test]
#[ignore = "boots a real three-node cluster; run with --ignored"]
async fn every_member_hears_every_other_members_block() {
    let client = reqwest::Client::new();
    let (a, b, c) = three_nodes(&client).await;
    for node in [&a, &b, &c] {
        eventually("a member to see both peers as eligible", || async {
            node.gauge(&client, "kimmy_ownership_peers{state=\"eligible\"}").await == Some(2)
        })
        .await;
        for other in ["ineligible_catching_up", "ineligible_yielding", "unknown", "stale"] {
            let series = format!("kimmy_ownership_peers{{state=\"{other}\"}}");
            assert_eq!(node.gauge(&client, &series).await, Some(0), "{series}");
        }
        for class in ["ttl", "webhooks", "embeddings"] {
            let series = format!("kimmy_yield_unconfirmed_peers{{class=\"{class}\"}}");
            assert_eq!(node.gauge(&client, &series).await, Some(0), "{series}");
        }
    }
}

// ---------------------------------------------------------------------------
// Replication through gossip
// ---------------------------------------------------------------------------

/// A collection name whose derived id needs the top bit of a `u64`.
///
/// The regression this pins: ids are derived by hashing, BSON has no unsigned
/// 64-bit integer, and a derived `Serialize` once made every oplog entry for
/// such a collection unsendable — silently, for ~48% of names. The fixture is
/// found by search rather than hardcoded, so it keeps the property even if
/// the hash changes.
fn high_hashing_name() -> String {
    for i in 0.. {
        let name = format!("orders_{i}");
        if kimmy_core::ids::CollectionId::derive("shop", &name).0 > i64::MAX as u64 {
            return name;
        }
    }
    unreachable!("half of all names hash high");
}

#[tokio::test]
#[ignore = "boots a real three-node cluster; run with --ignored"]
async fn replication_converges_through_gossip_discovered_peers() {
    let client = reqwest::Client::new();
    let (a, b, c) = three_nodes(&client).await;
    eventually("gossip to form", || all_report(&client, vec![&a, &b, &c], 2)).await;

    // Written to B, read from C. C's seed list names only A, so C can only
    // have learned about B through gossip — a converged read on C proves the
    // discovered-peer path, not the seeded one. The collection name hashes
    // above i64::MAX, so this is also the encoding regression.
    let coll = high_hashing_name();
    let token = b.login(&client).await;
    client
        .post(b.url("/v1/db/shop/collections"))
        .bearer_auth(&token)
        .json(&serde_json::json!({ "name": coll }))
        .send()
        .await
        .unwrap();
    client
        .post(b.url(&format!("/v1/db/shop/coll/{coll}/docs")))
        .bearer_auth(&token)
        .json(&serde_json::json!({ "_id": 1, "item": "widget" }))
        .send()
        .await
        .unwrap();

    let c_token = c.login(&client).await;
    eventually("the write on B to arrive at C", || {
        let client = &client;
        let c = &c;
        let coll = &coll;
        let c_token = &c_token;
        async move {
            let Ok(res) = client
                .post(c.url(&format!("/v1/db/shop/coll/{coll}/find")))
                .bearer_auth(c_token)
                .json(&serde_json::json!({ "filter": { "_id": 1 } }))
                .send()
                .await
            else {
                return false;
            };
            let Ok(body) = res.json::<serde_json::Value>().await else {
                return false;
            };
            body["count"].as_u64() == Some(1)
        }
    })
    .await;

    // A converged cluster must read zero replication lag on every node — the
    // gauge measures how far behind a node is where a peer holds newer, and
    // no peer holds anything newer. This is asserted after convergence rather
    // than before because the gauge only updates when a sync round reaches a
    // peer.
    eventually("every node to report zero replication lag", || {
        let client = &client;
        let nodes = [&a, &b, &c];
        async move {
            for node in nodes {
                if node.gauge_f64(client, "kimmy_replication_lag_seconds").await != Some(0.0) {
                    return false;
                }
            }
            true
        }
    })
    .await;
}

/// A binary `_id` of sixteen fixed bytes under `subtype`, as the API takes it.
fn binary_id(subtype: u8) -> serde_json::Value {
    bson::Bson::Binary(bson::Binary { subtype: subtype.into(), bytes: vec![0x5a; 16] })
        .into_relaxed_extjson()
}

/// The documents `node` holds in `shop.bins`, as `(subtype, who)` pairs in `_id` order.
async fn bins_on(
    client: &reqwest::Client,
    node: &Node,
    token: &str,
) -> Option<Vec<(String, String)>> {
    let res = client
        .post(node.url("/v1/db/shop/coll/bins/find"))
        .bearer_auth(token)
        .json(&serde_json::json!({ "filter": {}, "sort": { "_id": 1 } }))
        .send()
        .await
        .ok()?;
    let body = res.json::<serde_json::Value>().await.ok()?;
    let documents = body["documents"].as_array()?;
    Some(
        documents
            .iter()
            .map(|d| {
                (
                    d["_id"]["$binary"]["subType"].as_str().unwrap_or("?").to_string(),
                    d["who"].as_str().unwrap_or("?").to_string(),
                )
            })
            .collect(),
    )
}

/// Two binary `_id`s that differ only by subtype are two documents on every member:
/// `BinData(0, X)` is inserted on A and `BinData(4, X)` on B, C updates the second and A deletes
/// the first. Every member ends with `BinData(4, X)` holding C's body and `BinData(0, X)` gone,
/// the digest shows no finding, and an empty fourth member, started after the oplog
/// retention has collected A's history, catches up by whole-database snapshot and reaches the
/// same state.
#[tokio::test]
#[ignore = "boots a real three-node cluster; run with --ignored"]
async fn two_binary_subtypes_of_one_byte_string_replicate_as_two_documents() {
    let client = reqwest::Client::new();
    // A short oplog window, so that A's history is gone by the time the fourth member asks.
    let (a, b, c) = three_nodes_with(
        &client,
        "oplog_retention_secs = 8\ntombstone_retention_secs = 600\ngc_interval_secs = 2",
    )
    .await;
    eventually("gossip to form", || all_report(&client, vec![&a, &b, &c], 2)).await;
    let (generic, uuid) = (binary_id(0x00), binary_id(0x04));

    let a_token = a.login(&client).await;
    let b_token = b.login(&client).await;
    let c_token = c.login(&client).await;
    client
        .post(a.url("/v1/db/shop/collections"))
        .bearer_auth(&a_token)
        .json(&serde_json::json!({ "name": "bins" }))
        .send()
        .await
        .unwrap();
    eventually("the collection to reach B", || {
        let (client, b, b_token) = (&client, &b, &b_token);
        async move { bins_on(client, b, b_token).await.is_some() }
    })
    .await;

    let inserted = client
        .post(a.url("/v1/db/shop/coll/bins/docs"))
        .bearer_auth(&a_token)
        .json(&serde_json::json!({ "_id": generic, "who": "a" }))
        .send()
        .await
        .unwrap();
    assert_eq!(inserted.status(), 200, "{:?}", inserted.text().await);
    let inserted = client
        .post(b.url("/v1/db/shop/coll/bins/docs"))
        .bearer_auth(&b_token)
        .json(&serde_json::json!({ "_id": uuid, "who": "b" }))
        .send()
        .await
        .unwrap();
    assert_eq!(inserted.status(), 200, "{:?}", inserted.text().await);

    let both = vec![("00".to_string(), "a".to_string()), ("04".to_string(), "b".to_string())];
    for (node, token) in [(&a, &a_token), (&b, &b_token), (&c, &c_token)] {
        eventually("both documents to reach the member", || {
            let (client, both) = (&client, &both);
            async move { bins_on(client, node, token).await.as_ref() == Some(both) }
        })
        .await;
    }

    let updated = client
        .post(c.url("/v1/db/shop/coll/bins/update"))
        .bearer_auth(&c_token)
        .json(
            &serde_json::json!({ "filter": { "_id": uuid }, "update": { "$set": { "who": "c" } } }),
        )
        .send()
        .await
        .unwrap();
    assert_eq!(updated.status(), 200, "{:?}", updated.text().await);
    let deleted = client
        .post(a.url("/v1/db/shop/coll/bins/delete"))
        .bearer_auth(&a_token)
        .json(&serde_json::json!({ "filter": { "_id": generic } }))
        .send()
        .await
        .unwrap();
    assert_eq!(deleted.status(), 200, "{:?}", deleted.text().await);

    let settled = vec![("04".to_string(), "c".to_string())];
    for (node, token) in [(&a, &a_token), (&b, &b_token), (&c, &c_token)] {
        eventually("the member to hold BinData(4, X) as C wrote it and not BinData(0, X)", || {
            let (client, settled) = (&client, &settled);
            async move { bins_on(client, node, token).await.as_ref() == Some(settled) }
        })
        .await;
    }
    eventually("every member to show no divergence finding", || {
        let (client, nodes) = (&client, [&a, &b, &c]);
        async move {
            for node in nodes {
                if node.gauge(client, "kimmy_sync_digest_divergent_collections").await != Some(0) {
                    return false;
                }
            }
            true
        }
    })
    .await;

    // An empty fourth member, which knows only A, started once A's oplog window has passed
    // and its history is collected: A answers it beyond its horizon, and it takes the whole
    // database by snapshot.
    tokio::time::sleep(Duration::from_secs(14)).await;
    let d = Node::spawn_with("node-d", ports::choose(), &[a.cluster], "");
    d.wait_ready(&client).await;
    let d_token = d.login(&client).await;
    eventually("the fourth member to hold the same state", || {
        let (client, d, d_token, settled) = (&client, &d, &d_token, &settled);
        async move { bins_on(client, d, d_token).await.as_ref() == Some(settled) }
    })
    .await;
    eventually("the fourth member to show no divergence finding", || {
        let (client, d) = (&client, &d);
        async move { d.gauge(client, "kimmy_sync_digest_divergent_collections").await == Some(0) }
    })
    .await;
    let log =
        std::fs::read_to_string(d.dir.path().join("stderr.log")).unwrap_or_default() + &d.log();
    assert!(
        log.contains("falling back to a snapshot"),
        "the fourth member caught up by the oplog, not by snapshot:\n{log}"
    );
}

/// A schema change made right after its collection reaches every member.
///
/// The regression from the first form of ADR-140's push. The index, pushed
/// alone, raised a member's witnessed vector past the collection created a
/// few milliseconds earlier and not yet pulled, so the member skipped the
/// index as unknown and was never sent the collection again. The two TTL
/// tests below failed on exactly that whenever the collection's expiry owner
/// was not the creating node. ADR-143 makes the push carry the window the
/// member lacks, and this asserts what those tests assumed: a collection and
/// an index created back to back are held by every node, and the response
/// says so.
#[tokio::test]
#[ignore = "boots a real three-node cluster; run with --ignored"]
async fn a_schema_change_made_right_after_its_collection_reaches_every_member() {
    let client = reqwest::Client::new();
    let (a, b, c) = three_nodes(&client).await;
    eventually("gossip to form", || all_report(&client, vec![&a, &b, &c], 2)).await;

    // What each peer took of schema changes, by a push or by its own pull, applied or held already.
    let taken = |node: &Node| {
        let (client, url) = (client.clone(), node.url("/metrics"));
        async move {
            let text = client.get(url).send().await.unwrap().text().await.unwrap();
            text.lines()
                .filter(|line| {
                    line.starts_with("kimmy_sync_ddl_applied_total{")
                        || line.starts_with("kimmy_sync_ddl_held_total{")
                })
                .map(|line| line.rsplit(' ').next().unwrap().parse::<u64>().unwrap())
                .sum::<u64>()
        }
    };
    let before = [taken(&b).await, taken(&c).await];
    let token = a.login(&client).await;
    client
        .post(a.url("/v1/db/shop/collections"))
        .bearer_auth(&token)
        .json(&serde_json::json!({ "name": "sessions" }))
        .send()
        .await
        .unwrap();
    let created: serde_json::Value = client
        .post(a.url("/v1/db/shop/coll/sessions/indexes"))
        .bearer_auth(&token)
        .json(&serde_json::json!({ "name": "by_seen", "fields": [{ "path": "seen" }] }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    // Both peers were handed the collection and the index together, and
    // confirmed them before the response.
    assert_eq!(created["confirmation"]["confirmed"].as_array().map(Vec::len), Some(2), "{created}");
    assert_eq!(created["confirmation"]["pending"].as_array().map(Vec::len), Some(0), "{created}");
    // And counted, the collection and the index. Not all by the push: a peer whose own pull took
    // both before the push asked what it holds is sent nothing, and confirmed (ADR-143). A pull is
    // counted when its round ends, which can be after the answer to the client.
    for (node, before) in [&b, &c].into_iter().zip(before) {
        eventually("both schema changes to be counted", || {
            let taken = taken(node);
            async move { taken.await >= before + 2 }
        })
        .await;
    }

    for node in [&b, &c] {
        let token = node.login(&client).await;
        eventually("the collection and its index to be listed on every node", || {
            let client = client.clone();
            let url = node.url("/v1/db/shop/coll/sessions/indexes");
            let token = token.clone();
            async move {
                let Ok(res) = client.get(url).bearer_auth(&token).send().await else {
                    return false;
                };
                if res.status() != 200 {
                    return false;
                }
                let Ok(body) = res.json::<serde_json::Value>().await else {
                    return false;
                };
                body["indexes"]
                    .as_array()
                    .is_some_and(|indexes| indexes.iter().any(|i| i["name"] == "by_seen"))
            }
        })
        .await;
    }
}

/// Wait until no member of `nodes` has pulled anything for two sync
/// intervals, so a counter read next is not raced by a tick still applying:
/// a pulled window reaches the metrics only when its tick ends.
async fn pulls_settle(client: &reqwest::Client, nodes: &[&Node]) {
    let pulls = || async {
        let mut all = Vec::new();
        for node in nodes {
            let body = client.get(node.url("/metrics")).send().await.unwrap().text().await.unwrap();
            let prefix = "kimmy_sync_pull_seconds_count{phase=\"apply\"} ";
            all.push(
                body.lines()
                    .find(|l| l.starts_with(prefix))
                    .and_then(|l| l.split_whitespace().nth(1))
                    .and_then(|v| v.parse::<u64>().ok())
                    .expect("the pull histogram is on the page"),
            );
        }
        all
    };
    let mut last = pulls().await;
    let mut quiet = 0;
    let deadline = std::time::Instant::now() + patience();
    while quiet < 2 {
        assert!(std::time::Instant::now() < deadline, "pulls to settle");
        tokio::time::sleep(Duration::from_secs(1)).await;
        let now = pulls().await;
        quiet = if now == last { quiet + 1 } else { 0 };
        last = now;
    }
}

/// A burst of index creates on one member is applied once each on the others
/// (ADR-191, ADR-180). Before, each create pushed its own window, and the
/// windows overlapped: a burst of N cost each peer up to about N²/2 applies,
/// and the confirmations timed out behind them.
#[tokio::test]
#[ignore = "boots a real three-node cluster; run with --ignored"]
async fn a_burst_of_creates_on_one_member_is_applied_about_once_each_on_the_others() {
    let client = reqwest::Client::new();
    let (a, b, c) = three_nodes(&client).await;
    eventually("gossip to form", || all_report(&client, vec![&a, &b, &c], 2)).await;

    let token = a.login(&client).await;
    client
        .post(a.url("/v1/db/shop/collections"))
        .bearer_auth(&token)
        .json(&serde_json::json!({ "name": "burst" }))
        .send()
        .await
        .unwrap();
    // Every member holds the collection before the burst, so the burst's
    // windows carry the creates and nothing older.
    for node in [&b, &c] {
        let token = node.login(&client).await;
        eventually("the collection to reach every member", || {
            let client = client.clone();
            let url = node.url("/v1/db/shop/collections");
            let token = token.clone();
            async move {
                let Ok(res) = client.get(url).bearer_auth(&token).send().await else {
                    return false;
                };
                res.text().await.is_ok_and(|body| body.contains("\"burst\""))
            }
        })
        .await;
    }
    // Applied, pulled and pushed together: an entry a member already holds
    // is held, not applied, whichever way it came.
    let pushed = |node: &Node| {
        let client = client.clone();
        let node_url = node.url("/metrics");
        async move {
            let body = client.get(node_url).send().await.unwrap().text().await.unwrap();
            ["pull", "push"]
                .iter()
                .map(|via| {
                    let prefix = format!("kimmy_sync_ddl_applied_total{{via=\"{via}\"}} ");
                    body.lines()
                        .find(|l| l.starts_with(&prefix))
                        .and_then(|l| l.split_whitespace().nth(1))
                        .and_then(|v| v.parse::<u64>().ok())
                        .expect("the series is on the page")
                })
                .sum::<u64>()
        }
    };
    // The collection's own creation reaches the pulled count only when the
    // tick that pulled it ends; read before that, it lands in the burst.
    pulls_settle(&client, &[&b, &c]).await;
    let before = (pushed(&b).await, pushed(&c).await);

    const N: usize = 16;
    let mut creates = tokio::task::JoinSet::new();
    for i in 0..N {
        let client = client.clone();
        let url = a.url("/v1/db/shop/coll/burst/indexes");
        let token = token.clone();
        creates.spawn(async move {
            client
                .post(url)
                .bearer_auth(&token)
                .json(&serde_json::json!({ "name": format!("f{i}"), "fields": [{ "path": format!("f{i}") }] }))
                .send()
                .await
                .unwrap()
                .json::<serde_json::Value>()
                .await
                .unwrap()
        });
    }
    while let Some(created) = creates.join_next().await {
        let created = created.unwrap();
        assert_eq!(
            created["confirmation"]["pending"].as_array().map(Vec::len),
            Some(0),
            "{created}"
        );
    }

    // The creates once each, however they arrived. A window that a
    // member's own pull took first and a push then carried again, the one
    // overlap a single push in flight leaves (ADR-191), is held rather than
    // applied, and so is a relay of it from the third member; two applies
    // racing on one entry commit and count it once (ADR-180's addendum).
    // Against up to about N²/2, 128 here, before ADR-191.
    let after = (pushed(&b).await, pushed(&c).await);
    for (name, rise) in [("b", after.0 - before.0), ("c", after.1 - before.1)] {
        assert!(rise <= N as u64, "{name} applied {rise} schema changes for {N}");
    }
    let timeouts = a.gauge(&client, "kimmy_ddl_confirmations_total{outcome=\"timeout\"}").await;
    assert_eq!(timeouts, Some(0), "no confirmation timed out");
}

/// A burst of index creates on one member costs each other member one commit
/// per create, plus one per window it applied: the build carries the
/// originating entry, and an entry a window carries again that the member
/// already holds commits nothing (ADR-180, ADR-119). Before, every create
/// cost a peer a second commit to append its entry, and every duplicate a
/// third — measured on a three-member cluster at 94–111 commits per peer for
/// a burst of 32, nearly all of them an fsync.
#[tokio::test]
#[ignore = "boots a real three-node cluster; run with --ignored"]
async fn a_burst_of_creates_on_one_member_costs_the_others_one_commit_each() {
    let client = reqwest::Client::new();
    let (a, b, c) = three_nodes(&client).await;
    eventually("gossip to form", || all_report(&client, vec![&a, &b, &c], 2)).await;

    let token = a.login(&client).await;
    client
        .post(a.url("/v1/db/shop/collections"))
        .bearer_auth(&token)
        .json(&serde_json::json!({ "name": "burst" }))
        .send()
        .await
        .unwrap();
    let tokens = (b.login(&client).await, c.login(&client).await);
    let indexes = |node: &Node, token: &str| {
        let client = client.clone();
        let url = node.url("/v1/db/shop/coll/burst/indexes");
        let token = token.to_string();
        async move {
            let Ok(res) = client.get(url).bearer_auth(&token).send().await else {
                return None;
            };
            let body = res.json::<serde_json::Value>().await.ok()?;
            let listed = body["indexes"].as_array()?;
            Some(
                listed
                    .iter()
                    .filter(|i| i["name"].as_str().is_some_and(|n| n.starts_with('f')))
                    .count(),
            )
        }
    };
    for (node, token) in [(&b, &tokens.0), (&c, &tokens.1)] {
        eventually("the collection to reach every member", || {
            let indexes = indexes(node, token);
            async move { indexes.await.is_some() }
        })
        .await;
    }

    /// Everything the bound is made of, on one member, at one moment.
    #[derive(Clone, Copy, Debug, Default)]
    struct Reading {
        commits: u64,
        embedding: u64,
        pulls: u64,
        applied: u64,
        held: u64,
        pushes: u64,
    }
    let read = |node: &Node| {
        let client = client.clone();
        let url = node.url("/metrics");
        async move {
            let body = client.get(url).send().await.unwrap().text().await.unwrap();
            // A series missing from the page is a renamed metric, and would
            // read as 0 and pass the bound; so it fails instead.
            let value = |name: &str| {
                let prefix = format!("{name} ");
                body.lines()
                    .find(|l| l.starts_with(&prefix))
                    .and_then(|l| l.split_whitespace().nth(1))
                    .and_then(|v| v.parse::<u64>().ok())
                    .unwrap_or_else(|| panic!("{name} is not on the metrics page"))
            };
            Reading {
                commits: value("kimmy_commits"),
                embedding: value("kimmy_write_lock_held_seconds_count{holder=\"embedding\"}"),
                pulls: value("kimmy_sync_pull_seconds_count{phase=\"apply\"}"),
                applied: value("kimmy_sync_ddl_applied_total{via=\"push\"}")
                    + value("kimmy_sync_ddl_applied_total{via=\"pull\"}"),
                held: value("kimmy_sync_ddl_held_total{via=\"push\"}")
                    + value("kimmy_sync_ddl_held_total{via=\"pull\"}"),
                pushes: value("kimmy_ddl_confirm_pushes_total"),
            }
        }
    };
    pulls_settle(&client, &[&b, &c]).await;
    let started = std::time::Instant::now();
    let before = (read(&a).await, read(&b).await, read(&c).await);

    const N: usize = 16;
    let mut creates = tokio::task::JoinSet::new();
    for i in 0..N {
        let client = client.clone();
        let url = a.url("/v1/db/shop/coll/burst/indexes");
        let token = token.clone();
        creates.spawn(async move {
            client
                .post(url)
                .bearer_auth(&token)
                .json(&serde_json::json!({ "name": format!("f{i}"), "fields": [{ "path": format!("f{i}") }] }))
                .send()
                .await
                .unwrap()
                .status()
        });
    }
    while let Some(status) = creates.join_next().await {
        assert!(status.unwrap().is_success());
    }
    for (node, token) in [(&b, &tokens.0), (&c, &tokens.1)] {
        eventually("every index to reach every member", || {
            let indexes = indexes(node, token);
            async move { indexes.await.is_some_and(|n| n >= N) }
        })
        .await;
    }
    pulls_settle(&client, &[&b, &c]).await;
    let window = started.elapsed();
    let after = (read(&a).await, read(&b).await, read(&c).await);

    // Pushes to both members: the counter names no member, so each is
    // bounded by all of them.
    let pushes = after.0.pushes - before.0.pushes;
    let mut report = Vec::new();
    let mut over = Vec::new();
    for (name, before, after) in [("b", before.1, after.1), ("c", before.2, after.2)] {
        let commits = after.commits - before.commits;
        let embedding = after.embedding - before.embedding;
        let pulls = after.pulls - before.pulls;
        let applied = after.applied - before.applied;
        let held = after.held - before.held;
        // One build per create, which carries its entry; one witness commit
        // per window applied, pushed or pulled; the vector worker's position
        // writes, subtracted; and 2 for whatever else a quiet member commits.
        let bound = N as u64 + pushes + pulls + 2;
        let spent = commits - embedding;
        report.push(format!(
            "{name}: commits {commits} (embedding {embedding}) -> {spent} against bound {bound} \
             = N {N} + pushes {pushes} + pulls {pulls} + 2; applied {applied}, held {held}; \
             window {:.1}s",
            window.as_secs_f64()
        ));
        if spent > bound {
            over.push(name);
        }
        assert!(applied <= N as u64, "{name} applied {applied} schema changes for {N}");
    }
    let report = report.join("\n");
    println!("{report}");
    assert!(over.is_empty(), "commits over the bound on {over:?}:\n{report}");
}

// ---------------------------------------------------------------------------
// Webhook ownership across the cluster
// ---------------------------------------------------------------------------

/// A receiver on a real socket, collecting request bodies.
async fn receiver() -> (std::net::SocketAddr, std::sync::Arc<std::sync::Mutex<Vec<String>>>) {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let seen = std::sync::Arc::new(std::sync::Mutex::new(Vec::<String>::new()));

    let record = std::sync::Arc::clone(&seen);
    tokio::spawn(async move {
        loop {
            let Ok((mut stream, _)) = listener.accept().await else { return };
            let record = std::sync::Arc::clone(&record);
            tokio::spawn(async move {
                let mut buf = Vec::new();
                let mut chunk = [0u8; 4096];
                // Read until the headers' declared body length is satisfied.
                loop {
                    let Ok(n) = stream.read(&mut chunk).await else { return };
                    if n == 0 {
                        break;
                    }
                    buf.extend_from_slice(&chunk[..n]);
                    let text = String::from_utf8_lossy(&buf);
                    if let Some(head_end) = text.find("\r\n\r\n") {
                        let content_length = text
                            .lines()
                            .find_map(|l| {
                                l.to_ascii_lowercase()
                                    .strip_prefix("content-length:")
                                    .map(|v| v.trim().parse::<usize>().unwrap_or(0))
                            })
                            .unwrap_or(0);
                        if buf.len() >= head_end + 4 + content_length {
                            break;
                        }
                    }
                }
                let text = String::from_utf8_lossy(&buf);
                if let Some(head_end) = text.find("\r\n\r\n") {
                    record.lock().unwrap().push(text[head_end + 4..].to_string());
                }
                let _ = stream
                    .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
                    .await;
            });
        }
    });
    (addr, seen)
}

#[tokio::test]
#[ignore = "boots a real three-node cluster; run with --ignored"]
async fn every_subscription_has_a_deliverer_and_a_dead_owners_are_taken_over() {
    let client = reqwest::Client::new();
    let (a, b, c) = three_nodes(&client).await;
    eventually("gossip to form", || all_report(&client, vec![&a, &b, &c], 2)).await;

    let (hook_addr, seen) = receiver().await;
    let token = a.login(&client).await;
    client
        .post(a.url("/v1/db/shop/collections"))
        .bearer_auth(&token)
        .json(&serde_json::json!({ "name": "orders" }))
        .send()
        .await
        .unwrap();

    // Register subscriptions until one is owned by each node. Ownership is
    // the same pure function the dispatchers compute — rendezvous over the
    // cluster's node ids — so the harness knows the intended owner without
    // asking anyone. This is the test for the standing hypothesis that a
    // node's member set might not include itself: if it does not, the
    // subscriptions owned by some node are owned by nobody in that node's
    // own view, and their events are never delivered by anyone.
    let members: std::collections::BTreeSet<kimmy_core::NodeId> =
        [a.node_id(&client).await, b.node_id(&client).await, c.node_id(&client).await].into();
    let mut owned_by: std::collections::HashMap<kimmy_core::NodeId, String> = Default::default();
    while owned_by.len() < 3 {
        let res: serde_json::Value = client
            .post(a.url("/v1/db/shop/coll/orders/webhooks"))
            .bearer_auth(&token)
            .json(&serde_json::json!({ "url": format!("http://{hook_addr}/hook") }))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        let id = res["id"].as_str().expect("an id").to_string();
        let owner = kimmy_api::ownership::owner(&id, &members).expect("three live members");
        owned_by.entry(owner).or_insert(id);
    }

    // Give the registry a moment to replicate to every node, then write once.
    // All three subscriptions listen to the same collection, so one insert
    // must arrive three times — once per subscription, whoever owns it.
    tokio::time::sleep(Duration::from_secs(3)).await;
    client
        .post(a.url("/v1/db/shop/coll/orders/docs"))
        .bearer_auth(&token)
        .json(&serde_json::json!({ "_id": 1, "item": "widget" }))
        .send()
        .await
        .unwrap();

    let all_ids: Vec<String> = owned_by.values().cloned().collect();
    eventually("every subscription to receive the first write", || {
        let seen = std::sync::Arc::clone(&seen);
        let all_ids = all_ids.clone();
        async move {
            let bodies = seen.lock().unwrap();
            all_ids.iter().all(|id| bodies.iter().any(|body| body.contains(id.as_str())))
        }
    })
    .await;

    // Kill one owner and write again: its subscription must be delivered by
    // a survivor, resuming from replicated progress. The subscription owned
    // by C is the one whose deliverer just died.
    let doomed_id = owned_by.get(&c.node_id(&client).await).expect("C owns one").clone();
    c.signal("KILL");
    eventually("the survivors to notice the death", || all_report(&client, vec![&a, &b], 1)).await;

    client
        .post(a.url("/v1/db/shop/coll/orders/docs"))
        .bearer_auth(&token)
        .json(&serde_json::json!({ "_id": 2, "item": "gadget" }))
        .send()
        .await
        .unwrap();

    eventually("a survivor to deliver the dead owner's subscription", || {
        let seen = std::sync::Arc::clone(&seen);
        let doomed_id = doomed_id.clone();
        async move {
            let bodies = seen.lock().unwrap();
            bodies
                .iter()
                .any(|body| body.contains(doomed_id.as_str()) && body.contains("\"_id\":2"))
        }
    })
    .await;
}

// ---------------------------------------------------------------------------
// TTL expiry
// ---------------------------------------------------------------------------

/// The claim the ownership decision was made for: **one expired document
/// produces one delete cluster-wide, not one per node**, once the members'
/// blocks have settled (ADR-201 states the windows in which it does not).
///
/// Every node runs its own expiry timer, so the naive design has all three
/// notice the same document and issue three deletes. Those converge under
/// last-writer-wins, so correctness alone cannot tell the two designs apart —
/// only counting can, which is why `kimmy_ttl_expired_total` exists. Summed
/// across the cluster it must read exactly 1.
///
/// **The document must reach every member before it falls due**, or this
/// cannot see amplification at all: a document already expired when it lands
/// is deleted by the member it landed on before it replicates, and the others
/// receive the delete with the insert and have nothing to expire. So it is
/// dated a few seconds ahead, and read on all three before it is due.
#[tokio::test]
#[ignore = "boots a real three-node cluster; run with --ignored"]
async fn one_expired_document_produces_one_delete_cluster_wide() {
    let client = reqwest::Client::new();
    let (a, b, c) = three_nodes(&client).await;
    eventually("gossip to form", || all_report(&client, vec![&a, &b, &c], 2)).await;

    let token = a.login(&client).await;
    client
        .post(a.url("/v1/db/shop/collections"))
        .bearer_auth(&token)
        .json(&serde_json::json!({ "name": "sessions" }))
        .send()
        .await
        .unwrap();

    // A TTL index is DDL, so it replicates like any other index definition —
    // every node ends up holding the policy, which is exactly why ownership
    // has to decide who acts on it.
    let created = client
        .post(a.url("/v1/db/shop/coll/sessions/indexes"))
        .bearer_auth(&token)
        .json(&serde_json::json!({
            "name": "ttl_seen",
            "fields": [{ "path": "seen" }],
            "expireAfterSeconds": 1,
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(created.status(), 200, "creating the TTL index");

    // Until the members have told each other they hold the index, each counts
    // only itself a holder and so owns the collection: a window of duplicates,
    // which the design accepts over a gap (ADR-201) and which the block's next
    // contact closes. The counting below is of the settled state, so wait for
    // exactly one member to own it.
    eventually("exactly one member to own the collection", || {
        let client = client.clone();
        let nodes = [&a, &b, &c];
        async move {
            let mut owned = 0;
            for node in nodes {
                match node.gauge(&client, "kimmy_ttl_collections{state=\"owned\"}").await {
                    Some(n) => owned += n,
                    None => return false,
                }
            }
            owned == 1
        }
    })
    .await;

    // Tokens for all three first: the window below is only a few seconds, and
    // a login is not what it should be spent on.
    let mut tokens = Vec::new();
    for node in [&a, &b, &c] {
        tokens.push(node.login(&client).await);
    }

    // Due about four seconds from now (`seen` plus the index's one second), so
    // it can replicate to every member first and each has the chance to
    // expire it.
    let now_ms =
        std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_millis()
            as i64;
    let due = std::time::Instant::now() + std::time::Duration::from_secs(4);
    let inserted = client
        .post(a.url("/v1/db/shop/coll/sessions/docs"))
        .bearer_auth(&token)
        .json(&serde_json::json!({ "_id": 1, "seen": { "$date": now_ms + 3_000 } }))
        .send()
        .await
        .unwrap();
    assert!(inserted.status().is_success(), "inserting the document: {}", inserted.status());

    // Readable on every member while it is still live.
    for (node, token) in [&a, &b, &c].into_iter().zip(&tokens) {
        loop {
            let res = client
                .get(node.url("/v1/db/shop/coll/sessions/docs/1"))
                .bearer_auth(token)
                .send()
                .await
                .unwrap();
            if res.status() == 200 {
                break;
            }
            assert!(
                std::time::Instant::now() < due,
                "the document did not reach every member before it fell due, so this run \
                 cannot tell one delete from one per member"
            );
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
    }
    assert!(
        std::time::Instant::now() < due,
        "the document reached every member only after it fell due; this run proves nothing"
    );

    // Gone everywhere: the owner deletes, and the delete replicates.
    for (node, token) in [&a, &b, &c].into_iter().zip(&tokens) {
        eventually("the expired document to disappear from every node", || {
            let client = client.clone();
            let url = node.url("/v1/db/shop/coll/sessions/docs/1");
            let token = token.clone();
            async move {
                let res = client.get(url).bearer_auth(&token).send().await.unwrap();
                res.status() == 404
            }
        })
        .await;
    }

    // The measurement. Let a few more passes run first, so that a design where
    // every node expires independently has every chance to show itself.
    tokio::time::sleep(std::time::Duration::from_secs(3)).await;

    let mut total = 0;
    for node in [&a, &b, &c] {
        total += node.gauge(&client, "kimmy_ttl_expired_total").await.unwrap_or(0);
    }
    assert_eq!(
        total, 1,
        "one document must produce exactly one delete cluster-wide; \
         {total} means expiry is amplifying across nodes"
    );
}

/// A document refreshed before the pass reaches it must survive.
///
/// The heartbeat case, on real nodes rather than in a unit test: the scan and
/// the delete are separate transactions, so without the guard re-reading
/// inside the write, a session extended in that window is deleted while live.
#[tokio::test]
#[ignore = "boots a real three-node cluster; run with --ignored"]
async fn a_refreshed_document_outlives_its_expiry() {
    let client = reqwest::Client::new();
    let (a, b, c) = three_nodes(&client).await;
    eventually("gossip to form", || all_report(&client, vec![&a, &b, &c], 2)).await;

    let token = a.login(&client).await;
    client
        .post(a.url("/v1/db/shop/collections"))
        .bearer_auth(&token)
        .json(&serde_json::json!({ "name": "sessions" }))
        .send()
        .await
        .unwrap();
    client
        .post(a.url("/v1/db/shop/coll/sessions/indexes"))
        .bearer_auth(&token)
        .json(&serde_json::json!({
            "name": "ttl_seen",
            "fields": [{ "path": "seen" }],
            "expireAfterSeconds": 3600,
        }))
        .send()
        .await
        .unwrap();

    // One already due, one comfortably fresh.
    for (id, seen) in [(1, 0i64), (2, i64::from(u32::MAX) * 1000)] {
        client
            .post(a.url("/v1/db/shop/coll/sessions/docs"))
            .bearer_auth(&token)
            .json(&serde_json::json!({ "_id": id, "seen": { "$date": seen } }))
            .send()
            .await
            .unwrap();
    }

    eventually("the stale session to expire", || {
        let client = client.clone();
        let url = a.url("/v1/db/shop/coll/sessions/docs/1");
        let token = token.clone();
        async move { client.get(url).bearer_auth(&token).send().await.unwrap().status() == 404 }
    })
    .await;

    // The fresh one is still here, and stays here across several passes.
    tokio::time::sleep(std::time::Duration::from_secs(3)).await;
    let res = client
        .get(a.url("/v1/db/shop/coll/sessions/docs/2"))
        .bearer_auth(&token)
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), 200, "a document inside its TTL must not be expired");
}

// ---------------------------------------------------------------------------
// An expiry ends the version it was decided on, and nothing newer (ADR-NNN)
// ---------------------------------------------------------------------------

/// A collection of each merge policy, named after it.
const POLICIES: [&str; 2] = ["document", "field"];

/// Documents by their id.
type Held = std::collections::BTreeMap<String, serde_json::Value>;

/// A short history: a member that is away for some seconds lacks what the others collected.
const SHORT_HISTORY: &str =
    "oplog_retention_secs = 8\ntombstone_retention_secs = 600\ngc_interval_secs = 2";
/// Longer than [`SHORT_HISTORY`] and a pass that collects.
const PAST_THE_HISTORY: Duration = Duration::from_secs(13);

fn date_in(secs: i64) -> serde_json::Value {
    serde_json::json!({ "$date": unix_millis() + secs * 1_000 })
}

/// The documents of `shop.<collection>` that `filter` matches, or `None` where the node does not
/// serve them now.
async fn held(
    client: &reqwest::Client,
    node: &Node,
    token: &str,
    collection: &str,
    filter: serde_json::Value,
) -> Option<Held> {
    let body = serde_json::json!({ "filter": filter, "limit": 500 });
    let find = client.post(node.url(&format!("/v1/db/shop/coll/{collection}/find")));
    let (status, answer) = answered(find.bearer_auth(token).json(&body)).await;
    let documents = (status == "200 -").then(|| answer["documents"].as_array().unwrap().clone())?;
    Some(documents.into_iter().map(|d| (d["_id"].as_str().unwrap().to_string(), d)).collect())
}

/// Wait until every node holds exactly `want` in each collection, and say who holds what if not.
async fn all_hold(client: &reqwest::Client, nodes: &[&Node], want: &[(&str, Held)], what: &str) {
    let mut tokens = Vec::new();
    for node in nodes {
        tokens.push(node.login(client).await);
    }
    let deadline = std::time::Instant::now() + patience();
    loop {
        let mut wrong = Vec::new();
        for (node, token) in nodes.iter().zip(&tokens) {
            for (collection, want) in want {
                let all = serde_json::json!({});
                match held(client, node, token, collection, all).await {
                    Some(held) if held == *want => {}
                    Some(held) => {
                        let right = want.iter().filter(|(id, d)| held.get(*id) == Some(d)).count();
                        wrong.push(format!(
                            "{collection} on {}: {right} of {}, and {} more",
                            node.name,
                            want.len(),
                            held.len() - right
                        ));
                    }
                    None => wrong.push(format!("{collection} on {}: not served", node.name)),
                }
            }
        }
        if wrong.is_empty() {
            return;
        }
        assert!(std::time::Instant::now() < deadline, "{what}: {}", wrong.join("; "));
        tokio::time::sleep(POLL).await;
    }
}

/// A collection of each policy whose documents expire at their `due`, and in each ten documents to
/// extend, `left`, which nobody touches, and `deleted`. All fall due in `secs`, and every node holds them.
async fn documents_that_expire(client: &reqwest::Client, nodes: &[&Node], secs: i64) {
    let token = nodes[0].login(client).await;
    let ids = (0..10).map(|k| format!("d{k}")).chain(["left".into(), "deleted".into()]);
    let due = date_in(secs);
    let documents: Vec<_> = ids
        .map(|id| serde_json::json!({ "_id": id, "due": due, "v": "first", "made": "at first" }))
        .collect();
    let mut want = Vec::new();
    for policy in POLICIES {
        let made = serde_json::json!({ "name": policy, "mergePolicy": policy });
        posted(client, nodes[0], &token, "/v1/db/shop/collections", made).await;
        let index = serde_json::json!({
            "name": "ttl_due",
            "fields": [{ "path": "due" }],
            "expireAfterSeconds": 0,
        });
        let at = format!("/v1/db/shop/coll/{policy}");
        posted(client, nodes[0], &token, &format!("{at}/indexes"), index).await;
        let bulk = serde_json::Value::from(documents.clone());
        posted(client, nodes[0], &token, &format!("{at}/bulk"), bulk).await;
        let all = serde_json::json!({});
        want.push((policy, held(client, nodes[0], &token, policy, all).await.unwrap()));
    }
    assert!(want.iter().all(|(_, documents)| documents.len() == 12));
    all_hold(client, nodes, &want, "every member to hold the documents that expire").await;
}

/// `node`, alone, gives the ten documents a later date, every second one by replacing it whole and
/// the others by setting the field, and deletes `deleted`. Answers what is to be left of each
/// collection once all are up again.
async fn extended_by(client: &reqwest::Client, node: &Node) -> Vec<(&'static str, Held)> {
    let token = node.login(client).await;
    let later = date_in(86_400);
    let mut want = Vec::new();
    for policy in POLICIES {
        let at = format!("/v1/db/shop/coll/{policy}");
        for k in 0..10 {
            if k % 2 == 0 {
                let document =
                    serde_json::json!({ "_id": format!("d{k}"), "due": later, "v": "later" });
                let put = client.put(node.url(&format!("{at}/docs/d{k}"))).bearer_auth(&token);
                let (status, answer) = answered(put.json(&document)).await;
                assert_eq!(status, "200 -", "{answer}");
            } else {
                let update = serde_json::json!({
                    "filter": { "_id": format!("d{k}") },
                    "update": { "$set": { "due": later, "v": "later" } },
                });
                posted(client, node, &token, &format!("{at}/update"), update).await;
            }
        }
        let delete = client.delete(node.url(&format!("{at}/docs/deleted"))).bearer_auth(&token);
        assert!(delete.send().await.unwrap().status().is_success());
        let later = serde_json::json!({ "v": "later" });
        let extended = held(client, node, &token, policy, later).await.unwrap();
        assert_eq!(extended.len(), 10, "{extended:?}");
        assert_eq!(extended["d1"]["made"], "at first", "only the fields that were set change");
        want.push((policy, extended));
    }
    want
}

/// What one member alone was told outlives the expiry of those that could not know of it: B gives
/// ten documents a later date while A and C are down, and is down itself while A and C expire the
/// versions that they hold. No member lacks history and none is marked, so no marker guards this.
/// Once B is back every member holds what B acknowledged, whole, by scan and by index; what B left
/// alone or deleted stays gone; and a date that is moved back afterwards ends its document
/// everywhere, though an expiry of an older version of it is known already.
#[tokio::test]
#[ignore = "boots a real three-node cluster; run with --ignored"]
async fn what_one_member_alone_extended_outlives_the_expiry_on_the_others() {
    let client = reqwest::Client::new();
    let (mut a, mut b, mut c) = three_nodes(&client).await;
    for node in [&a, &b, &c] {
        eventually("the member to clear its first marker", || node.cleared(&client)).await;
    }
    let due = std::time::Instant::now() + Duration::from_secs(25);
    documents_that_expire(&client, &[&a, &b, &c], 25).await;

    stop(&a);
    stop(&c);
    let mut want = extended_by(&client, &b).await;
    stop(&b);
    assert!(std::time::Instant::now() < due, "PREMISE: B is down before the old dates pass");

    a.restart_with(&[]);
    c.restart_with(&[]);
    a.wait_ready(&client).await;
    c.wait_ready(&client).await;
    let nothing = POLICIES.map(|policy| (policy, Held::new()));
    all_hold(&client, &[&a, &c], &nothing, "A and C to expire the versions that they hold").await;

    b.restart_with(&[]);
    b.wait_ready(&client).await;
    let what = "every member to hold what B alone was told";
    all_hold(&client, &[&a, &b, &c], &want, what).await;
    // Through a few more passes of the expiry.
    tokio::time::sleep(Duration::from_secs(3)).await;
    all_hold(&client, &[&a, &b, &c], &want, what).await;
    for node in [&a, &b, &c] {
        let token = node.login(&client).await;
        for (policy, want) in &want {
            let by_index = serde_json::json!({ "due": { "$gt": date_in(0) } });
            let found = held(&client, node, &token, policy, by_index).await;
            assert_eq!(found.as_ref(), Some(want), "{policy} on {} by its index", node.name);
        }
    }

    let token = c.login(&client).await;
    for (policy, want) in &mut want {
        for id in ["d0", "d1"] {
            let update = serde_json::json!({
                "filter": { "_id": id },
                "update": { "$set": { "due": date_in(-1) } },
            });
            posted(&client, &c, &token, &format!("/v1/db/shop/coll/{policy}/update"), update).await;
            want.remove(id).unwrap();
        }
    }
    all_hold(&client, &[&a, &b, &c], &want, "a date that was moved back to end its document").await;
}

/// Two halves of a cluster that were never up together for longer than the history is kept, and
/// both were written to: each lacks history of the other, so once they meet every member is marked.
/// They take each other's state, all are level then, and every mark goes without an operator.
async fn two_halves_meet(in_the_first: usize) {
    let client = reqwest::Client::new();
    let names = ["node-a", "node-b", "node-c"];
    let ports: Vec<u16> = (0..=in_the_first).map(|_| ports::choose()).collect();
    let mut nodes = Vec::new();
    for (i, port) in ports.iter().enumerate() {
        let seeds: Vec<u16> = ports.iter().copied().filter(|p| p != port).collect();
        let wait = "catch_up_wait_secs = 5";
        nodes.push(Node::spawn_configured(names[i], *port, &seeds, SHORT_HISTORY, 2, wait));
    }
    for node in &nodes {
        node.wait_ready(&client).await;
        eventually("the member to clear its first marker", || node.cleared(&client)).await;
    }
    let token = nodes[0].login(&client).await;
    let mut want = Held::new();
    let mut write = async |node: &Node, token: &str, ids: std::ops::Range<usize>| {
        for id in ids.map(|k| format!("w{k}")) {
            let document = serde_json::json!({ "_id": id, "by": node.name });
            posted(&client, node, token, "/v1/db/shop/coll/orders/docs", document.clone()).await;
            want.insert(id, document);
        }
        Vec::from([("orders", want.clone())])
    };
    let orders = serde_json::json!({ "name": "orders" });
    posted(&client, &nodes[0], &token, "/v1/db/shop/collections", orders).await;
    let first = write(&nodes[0], &token, 0..1).await;
    let all: Vec<&Node> = nodes.iter().collect();
    all_hold(&client, &all, &first, "every member to hold the first document").await;

    // The first half alone, and then the other one.
    stop(&nodes[in_the_first]);
    write(&nodes[0], &token, 1..11).await;
    tokio::time::sleep(PAST_THE_HISTORY).await;
    for node in &nodes[..in_the_first] {
        stop(node);
    }
    nodes[in_the_first].restart_with(&[]);
    nodes[in_the_first].wait_ready(&client).await;
    let token = nodes[in_the_first].login(&client).await;
    let want = write(&nodes[in_the_first], &token, 11..21).await;
    tokio::time::sleep(PAST_THE_HISTORY).await;
    // One after the other, each once those that are up are marked: two that start together read each
    // other in the moment before either is marked, and may clear by that reading alone.
    for i in 0..in_the_first {
        nodes[i].restart_with(&[]);
        for node in nodes[..=i].iter().chain([&nodes[in_the_first]]) {
            eventually("PREMISE: the member is told that it lacks history, and marked", || {
                let marked = node.log().contains("the catching-up marker was set");
                async move { marked }
            })
            .await;
        }
    }
    for node in &nodes {
        node.wait_ready(&client).await;
    }
    let all: Vec<&Node> = nodes.iter().collect();
    all_hold(&client, &all, &want, "every member to hold what both halves wrote").await;
    for node in &nodes {
        eventually("every member to clear its mark, since all are level", || node.cleared(&client))
            .await;
    }
}

#[tokio::test]
#[ignore = "boots a real two-node cluster; run with --ignored"]
async fn two_members_that_both_wrote_alone_do_not_stay_marked() {
    two_halves_meet(1).await;
}

#[tokio::test]
#[ignore = "boots a real three-node cluster; run with --ignored"]
async fn two_halves_that_both_wrote_alone_do_not_stay_marked() {
    two_halves_meet(2).await;
}

/// The newest member alone knows the later dates, acknowledged, and is away. Two members that were
/// restored from backups wait, marked; then one comes back that was away for longer than the
/// history is kept and does not know that yet. The restored ones hold all that it holds and may
/// clear against it, and the old versions are expired. Once the newest member is back, every member
/// holds what it acknowledged, and none stays marked.
#[tokio::test]
#[ignore = "boots a real four-node cluster; run with --ignored"]
async fn what_the_newest_member_alone_was_told_outlives_members_that_clear_without_it() {
    let client = reqwest::Client::new();
    let ports = [ports::choose(), ports::choose(), ports::choose(), ports::choose()];
    let mut nodes = Vec::new();
    for (i, name) in ["behind", "restored-a", "restored-b", "newest"].into_iter().enumerate() {
        let seeds: Vec<u16> = ports.into_iter().filter(|p| *p != ports[i]).collect();
        let wait = "catch_up_wait_secs = 5";
        nodes.push(Node::spawn_configured(name, ports[i], &seeds, SHORT_HISTORY, 1, wait));
    }
    let [mut behind, mut one, mut other, mut newest] =
        nodes.try_into().ok().expect("the four nodes");
    for node in [&behind, &one, &other, &newest] {
        node.wait_ready(&client).await;
        eventually("the member to clear its first marker", || node.cleared(&client)).await;
    }
    let due = std::time::Instant::now() + Duration::from_secs(40);
    documents_that_expire(&client, &[&behind, &one, &other, &newest], 40).await;

    // What the one that is away does not get, collected by the others.
    stop(&behind);
    let token = one.login(&client).await;
    some_orders(&client, &one, &token, 10).await;
    let other_token = other.login(&client).await;
    eventually("the other to hold the orders", || async {
        doc_v(&client, &other, &other_token, 10).await.is_some()
    })
    .await;
    tokio::time::sleep(PAST_THE_HISTORY).await;
    let mut backups = Vec::new();
    for (node, token) in [(&one, &token), (&other, &other_token)] {
        backups.push(backup_to_file(&client, node, token).await);
        stop(node);
    }
    let want = extended_by(&client, &newest).await;
    stop(&newest);
    assert!(
        std::time::Instant::now() < due,
        "PREMISE: the newest member is down before the old dates pass"
    );

    // Nobody is there whom the guard of a restore could ask.
    for (node, backup) in [&mut one, &mut other].into_iter().zip(&backups) {
        restore_over_with(node, backup, &["--replace"]);
        node.restart_with(&[]);
    }
    for node in [&one, &other] {
        eventually("the restored member to serve as unknown", || node.unknown(&client)).await;
    }
    behind.restart_with(&[]);
    behind.wait_ready(&client).await;
    // They clear and expire, or they stay marked until the newest is back: both are right.
    tokio::time::sleep(due.saturating_duration_since(std::time::Instant::now())).await;
    tokio::time::sleep(Duration::from_secs(8)).await;

    newest.restart_with(&[]);
    newest.wait_ready(&client).await;
    let all = [&behind, &one, &other, &newest];
    all_hold(&client, &all, &want, "every member to hold what the newest was told").await;
    for node in all {
        eventually("every member to clear its mark", || node.cleared(&client)).await;
    }
    all_hold(&client, &all, &want, "and to hold it still").await;
}

// ---------------------------------------------------------------------------
// Client-visible topology
// ---------------------------------------------------------------------------

/// Every node can tell a client about every node, with its real address.
///
/// The reason this belongs in the harness rather than in an in-process test:
/// the two halves of the answer come from two different mechanisms that only
/// both exist on real nodes. Addresses arrive by **replication** of the node
/// registry, and liveness by **SWIM**, and a single process has neither. An
/// in-process test can prove the assembly is right and cannot prove the
/// assembled thing is true — which is the distinction M8 task 1 was built on,
/// where transport-free tests passed while clustered delivery was entirely
/// broken.
#[tokio::test]
#[ignore = "boots a real three-node cluster; run with --ignored"]
async fn every_node_can_tell_a_client_about_every_node() {
    let client = reqwest::Client::new();
    let (a, b, c) = three_nodes(&client).await;
    let token = a.login(&client).await;

    let ids = [
        a.node_id(&client).await.to_string(),
        b.node_id(&client).await.to_string(),
        c.node_id(&client).await.to_string(),
    ];
    let endpoints = [
        format!("http://127.0.0.1:{}", a.http),
        format!("http://127.0.0.1:{}", b.http),
        format!("http://127.0.0.1:{}", c.http),
    ];

    // The registry replicates like any other collection, so a node knows about
    // peers it was never told about — C's seed list never names B.
    eventually("every node to list all three", || {
        let client = &client;
        let nodes = [&a, &b, &c];
        async move {
            for node in nodes {
                let token = node.login(client).await;
                let Ok(res) = client.get(node.url("/v1/topology")).bearer_auth(&token).send().await
                else {
                    return false;
                };
                let body: serde_json::Value = res.json().await.unwrap();
                if body["count"].as_u64() != Some(3) {
                    return false;
                }
                // Every entry must be `live`: all three are up, so anything
                // `unknown` means membership and the registry disagree.
                let all_live =
                    body["nodes"].as_array().unwrap().iter().all(|n| n["status"] == "live");
                if !all_live {
                    return false;
                }
            }
            true
        }
    })
    .await;

    let body: serde_json::Value = client
        .get(a.url("/v1/topology"))
        .bearer_auth(&token)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let listed = body["nodes"].as_array().unwrap();

    // The answering node is first and marked `self` — `Members` holds peers
    // only, so a list derived from it alone would omit the node a client is
    // already talking to (ADR-051).
    assert_eq!(listed[0]["self"], true, "the answering node comes first: {body}");
    assert_eq!(listed[0]["node"], ids[0]);
    assert_eq!(listed.iter().filter(|n| n["self"] == true).count(), 1);

    // Real addresses, from the registry rather than inferred from a gossip
    // port. Each is the node's actual HTTP listener.
    for (id, endpoint) in ids.iter().zip(endpoints.iter()) {
        let entry = listed.iter().find(|n| n["node"] == *id).expect("every node is listed");
        assert_eq!(entry["endpoint"], *endpoint, "{id} advertises where it really is");
    }

    // And the addresses work: a client handed this list can use any of them.
    for endpoint in &endpoints {
        let res = client
            .get(format!("{endpoint}/v1/auth/whoami"))
            .bearer_auth(&token)
            .send()
            .await
            .unwrap();
        assert_eq!(
            res.status(),
            200,
            "a token from one node is accepted by another at {endpoint} — one cluster, one \
             signing secret"
        );
    }

    // A node that dies is still listed, with its status downgraded rather than
    // disappearing: a client keeps the address and learns not to prefer it.
    drop(c);
    eventually("the dead node to be reported unknown", || {
        let client = &client;
        let a = &a;
        let token = token.clone();
        let dead = ids[2].clone();
        async move {
            let body: serde_json::Value = client
                .get(a.url("/v1/topology"))
                .bearer_auth(&token)
                .send()
                .await
                .unwrap()
                .json()
                .await
                .unwrap();
            body["count"].as_u64() == Some(3)
                && body["nodes"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .any(|n| n["node"] == dead && n["status"] == "unknown")
        }
    })
    .await;
}

/// A page from one node continues correctly on another.
///
/// The property cursors were designed for and never verified: a token is the
/// encoded `_id` of a page's last row, which is a pure function of the
/// document, so any node holding that document computes the same bound. Until
/// now that was an argument. Change-stream resume tokens have been checked on a
/// real cluster since M4; cursors inherited the claim by construction and
/// nothing exercised it.
///
/// It matters because a client handed `/v1/topology` is *expected* to spread
/// requests across nodes. Paging that silently repeated or skipped documents
/// when a client moved would be a data bug reached by taking the protocol's own
/// advice.
#[tokio::test]
#[ignore = "boots a real three-node cluster; run with --ignored"]
async fn a_page_from_one_node_continues_on_another() {
    const TOTAL: i64 = 60;
    const PAGE: usize = 10;

    let client = reqwest::Client::new();
    let (a, b, c) = three_nodes(&client).await;
    let token = a.login(&client).await;

    // Seeded through one node, in one commit.
    let batch: Vec<serde_json::Value> =
        (0..TOTAL).map(|i| serde_json::json!({ "_id": i, "n": i })).collect();
    let created = client
        .post(a.url("/v1/db/shop/collections"))
        .bearer_auth(&token)
        .json(&serde_json::json!({ "name": "orders" }))
        .send()
        .await
        .unwrap();
    assert_eq!(created.status(), 200);
    let inserted = client
        .post(a.url("/v1/db/shop/coll/orders/bulk"))
        .bearer_auth(&token)
        .json(&batch)
        .send()
        .await
        .unwrap();
    assert_eq!(inserted.status(), 200, "seeding: {:?}", inserted.text().await);

    // Every node holds every document before paging starts, so a missing one
    // later is a paging fault rather than replication lag.
    let nodes = [&a, &b, &c];
    eventually("all three nodes to hold the whole collection", || {
        let client = &client;
        let token = token.clone();
        async move {
            for node in nodes {
                let Ok(res) = client
                    .post(node.url("/v1/db/shop/coll/orders/count"))
                    .bearer_auth(&token)
                    .json(&serde_json::json!({ "filter": {} }))
                    .send()
                    .await
                else {
                    return false;
                };
                let body: serde_json::Value = res.json().await.unwrap();
                if body["count"].as_i64() != Some(TOTAL) {
                    return false;
                }
            }
            true
        }
    })
    .await;

    // Walk the collection, changing node on every page. Deliberately harsher
    // than a real client, which is sticky and only moves when a node stops
    // answering: if a cursor survives changing node on *every* page it survives
    // the failover `/v1/topology` exists to enable.
    let mut seen: Vec<i64> = Vec::new();
    let mut cursor: Option<String> = None;
    let mut visited: Vec<&'static str> = Vec::new();

    for page in 0..20 {
        let node = nodes[page % nodes.len()];
        visited.push(node.name);

        let mut body = serde_json::json!({ "filter": {}, "limit": PAGE });
        if let Some(c) = &cursor {
            body["cursor"] = serde_json::json!(c);
        }
        let res: serde_json::Value = client
            .post(node.url("/v1/db/shop/coll/orders/find"))
            .bearer_auth(&node.login(&client).await)
            .json(&body)
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();

        for doc in res["documents"].as_array().expect("documents") {
            seen.push(doc["_id"].as_i64().expect("an integer id"));
        }
        match res["nextCursor"].as_str() {
            Some(next) => cursor = Some(next.to_string()),
            None => break,
        }
    }

    assert!(visited.len() >= 3, "the walk has to cross nodes to prove anything: {visited:?}");
    assert_eq!(
        seen.len(),
        TOTAL as usize,
        "a walk across nodes saw {} of {TOTAL} documents (order: {visited:?})",
        seen.len()
    );
    let mut unique = seen.clone();
    unique.sort_unstable();
    unique.dedup();
    assert_eq!(unique.len(), seen.len(), "a document was returned twice across nodes");
    assert_eq!(unique, (0..TOTAL).collect::<Vec<_>>(), "the walk missed documents");
    assert!(seen.windows(2).all(|w| w[0] < w[1]), "pages arrived out of _id order: {seen:?}");
}

/// A drop on one node ends the streams watching that collection on every node.
///
/// The half an in-process test cannot reach. A drop reaches other nodes as a
/// replicated oplog entry rather than as a local call, so "the node that
/// dropped it invalidates its own streams" says nothing about the node a
/// client happens to be connected to — and with `/v1/topology` telling clients
/// to spread out, that is frequently a different one.
#[tokio::test]
#[ignore = "boots a real three-node cluster; run with --ignored"]
async fn a_replicated_drop_ends_a_stream_on_another_node() {
    use futures::{SinkExt, StreamExt};

    let client = reqwest::Client::new();
    let (a, b, _c) = three_nodes(&client).await;
    let token = a.login(&client).await;

    client
        .post(a.url("/v1/db/shop/collections"))
        .bearer_auth(&token)
        .json(&serde_json::json!({ "name": "watched" }))
        .send()
        .await
        .unwrap();

    // Node B must know the collection before it can be watched there.
    eventually("node B to learn the collection", || {
        let client = &client;
        let b = &b;
        let token = token.clone();
        async move {
            client
                .get(b.url("/v1/db/shop/coll/watched/indexes"))
                .bearer_auth(&token)
                .send()
                .await
                .map(|r| r.status().is_success())
                .unwrap_or(false)
        }
    })
    .await;

    // Watch on B, using B's own token — one cluster, one signing secret, but
    // asking B for it keeps the test honest about what it is exercising.
    let b_token = b.login(&client).await;
    let (mut socket, _) = tokio_tungstenite::connect_async(
        tokio_tungstenite::tungstenite::http::Request::builder()
            .uri(format!("ws://127.0.0.1:{}/v1/db/shop/coll/watched/watch", b.http))
            .header("Host", format!("127.0.0.1:{}", b.http))
            .header("Authorization", format!("Bearer {b_token}"))
            .header("Connection", "Upgrade")
            .header("Upgrade", "websocket")
            .header("Sec-WebSocket-Version", "13")
            .header(
                "Sec-WebSocket-Key",
                tokio_tungstenite::tungstenite::handshake::client::generate_key(),
            )
            .body(())
            .unwrap(),
    )
    .await
    .expect("opening a change stream on node B");

    // Dropped on A.
    let dropped =
        client.delete(a.url("/v1/db/shop/coll/watched")).bearer_auth(&token).send().await.unwrap();
    assert_eq!(dropped.status(), 200);

    // B's stream must end, and say why.
    let event = tokio::time::timeout(patience(), async {
        while let Some(Ok(message)) = socket.next().await {
            if let tokio_tungstenite::tungstenite::Message::Text(text) = message {
                let value: serde_json::Value = serde_json::from_str(&text).unwrap();
                if value["operationType"] == "invalidate" {
                    return value;
                }
            }
        }
        panic!("the socket closed without an invalidate");
    })
    .await
    .expect("a replicated drop must invalidate a stream on another node");

    assert_eq!(event["reason"], "CollectionDropped", "{event}");
    let _ = socket.send(tokio_tungstenite::tungstenite::Message::Close(None)).await;
}

// ---------------------------------------------------------------------------
// A database dropped by a member that was behind stays dropped (ADR-229)
// ---------------------------------------------------------------------------

/// Whether `node` lists `db`.
async fn lists_database(
    client: &reqwest::Client,
    node: &Node,
    token: &str,
    db: &str,
) -> Option<bool> {
    let response = client.get(node.url("/v1/databases")).bearer_auth(token).send().await.ok()?;
    if !response.status().is_success() {
        return None;
    }
    let body: serde_json::Value = response.json().await.ok()?;
    let names = body["databases"].as_array()?;
    Some(names.iter().any(|d| d["name"] == db || d == db))
}

/// Whether `node` has the collection, by a read of its indexes.
async fn has_collection(
    client: &reqwest::Client,
    node: &Node,
    token: &str,
    db: &str,
    name: &str,
) -> bool {
    client
        .get(node.url(&format!("/v1/db/{db}/coll/{name}/indexes")))
        .bearer_auth(token)
        .send()
        .await
        .map(|r| r.status().is_success())
        .unwrap_or(false)
}

#[tokio::test]
#[ignore = "boots a real three-node cluster; run with --ignored"]
async fn a_database_dropped_by_a_member_that_was_behind_stays_dropped() {
    let client = reqwest::Client::new();
    let (a, b, c) = three_nodes(&client).await;
    let (ta, tb, tc) = (a.login(&client).await, b.login(&client).await, c.login(&client).await);

    let made = client
        .post(a.url("/v1/db/shop/collections"))
        .bearer_auth(&ta)
        .json(&serde_json::json!({ "name": "orders" }))
        .send()
        .await
        .unwrap();
    assert!(made.status().is_success());
    eventually("every member to hold shop.orders", || async {
        has_collection(&client, &b, &tb, "shop", "orders").await
            && has_collection(&client, &c, &tc, "shop", "orders").await
    })
    .await;

    // `a` is held back while `b` creates a collection `c` then learns.
    a.signal("STOP");
    let made = client
        .post(b.url("/v1/db/shop/collections"))
        .bearer_auth(&tb)
        .json(&serde_json::json!({ "name": "late" }))
        .send()
        .await
        .unwrap();
    assert!(made.status().is_success());
    client
        .post(b.url("/v1/db/shop/coll/late/docs"))
        .bearer_auth(&tb)
        .json(&serde_json::json!({ "_id": "x" }))
        .send()
        .await
        .unwrap();
    eventually("c to learn shop.late", || async {
        has_collection(&client, &c, &tc, "shop", "late").await
    })
    .await;

    // `b` and `c` are held while `a` resumes and drops the database: `a` cannot
    // have received `late`, so it is the member that was behind.
    b.signal("STOP");
    c.signal("STOP");
    a.signal("CONT");
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(
        !has_collection(&client, &a, &ta, "shop", "late").await,
        "premise: a never heard of late"
    );
    let dropped = client.delete(a.url("/v1/db/shop")).bearer_auth(&ta).send().await.unwrap();
    assert_eq!(dropped.status(), 200);
    b.signal("CONT");
    c.signal("CONT");

    eventually("every member to list shop gone", || async {
        let mut gone = true;
        for (node, token) in [(&a, &ta), (&b, &tb), (&c, &tc)] {
            gone &= lists_database(&client, node, token, "shop").await == Some(false);
        }
        gone
    })
    .await;
    // Not a moment's agreement: it stays gone through further rounds.
    tokio::time::sleep(Duration::from_secs(5)).await;
    for (node, token) in [(&a, &ta), (&b, &tb), (&c, &tc)] {
        assert_eq!(lists_database(&client, node, token, "shop").await, Some(false));
        assert!(!has_collection(&client, node, token, "shop", "late").await);
    }

    // And it can be made again, on the member that dropped it, and replicates.
    let made = client
        .post(a.url("/v1/db/shop/collections"))
        .bearer_auth(&ta)
        .json(&serde_json::json!({ "name": "fresh" }))
        .send()
        .await
        .unwrap();
    assert!(made.status().is_success(), "{}", made.text().await.unwrap());
    eventually("the recreated database to reach the others", || async {
        has_collection(&client, &b, &tb, "shop", "fresh").await
            && has_collection(&client, &c, &tc, "shop", "fresh").await
    })
    .await;
}

// ---------------------------------------------------------------------------
// A document an index cannot key is filed the same way on every member
// ---------------------------------------------------------------------------

/// The `unkeyed` count an index reports on one node, if the node answers.
async fn unkeyed_on(
    client: &reqwest::Client,
    node: &Node,
    token: &str,
    index: &str,
) -> Option<u64> {
    let res = client
        .get(node.url("/v1/db/shop/coll/ledger/indexes"))
        .bearer_auth(token)
        .send()
        .await
        .ok()?;
    let body = res.json::<serde_json::Value>().await.ok()?;
    body["indexes"].as_array()?.iter().find(|i| i["name"] == index)?["unkeyed"].as_u64()
}

/// How many documents an indexed query counts on one node, if it answers.
async fn indexed_count_on(client: &reqwest::Client, node: &Node, token: &str) -> Option<u64> {
    let res = client
        .post(node.url("/v1/db/shop/coll/ledger/count"))
        .bearer_auth(token)
        .json(&serde_json::json!({ "filter": { "a": 1 }, "explain": true }))
        .send()
        .await
        .ok()?;
    let body = res.json::<serde_json::Value>().await.ok()?;
    (body["explain"]["strategy"] == "index").then(|| body["count"].as_u64()).flatten()
}

/// Every `unkeyedDocument` event the stream carries until it has been quiet for `quiet`.
async fn unkeyed_events_until_quiet(feed: &mut Feed, quiet: Duration) -> Vec<serde_json::Value> {
    use futures::StreamExt;
    let mut events = Vec::new();
    while let Ok(Some(Ok(message))) = tokio::time::timeout(quiet, feed.next()).await {
        let tokio_tungstenite::tungstenite::Message::Text(text) = message else { continue };
        let event: serde_json::Value = serde_json::from_str(&text).unwrap();
        if event["operationType"] == "unkeyedDocument" {
            events.push(event);
        }
    }
    events
}

/// The `_id`s an index lists as unkeyed on one node, if the node answers.
async fn unkeyed_list_on(
    client: &reqwest::Client,
    node: &Node,
    token: &str,
    index: &str,
) -> Option<Vec<serde_json::Value>> {
    let res = client
        .get(node.url(&format!("/v1/db/shop/coll/ledger/indexes/{index}/unkeyed")))
        .bearer_auth(token)
        .send()
        .await
        .ok()?;
    let body = res.json::<serde_json::Value>().await.ok()?;
    Some(body["unkeyed"].as_array()?.iter().map(|row| row["_id"].clone()).collect())
}

/// A cluster with `shop.ledger` on every member and C cut off from A and B.
async fn ledger_with_c_cut_off(client: &reqwest::Client) -> (Node, Node, Node) {
    let (mut a, mut b, mut c) = three_nodes(client).await;
    eventually("gossip to form", || all_report(client, vec![&a, &b, &c], 2)).await;
    let a_token = a.login(client).await;
    create_collection_on(client, &a, &a_token, serde_json::json!({ "name": "ledger" })).await;
    for node in [&b, &c] {
        let token = node.login(client).await;
        eventually("the collection to reach the member", || {
            let (node, token) = (node, &token);
            async move { validator_on(client, node, token, "ledger").await.is_some() }
        })
        .await;
    }
    let addr = |n: &Node| format!("127.0.0.1:{}", n.cluster);
    c.restart_with(&[("KIMMY_TEST_REFUSE_DIAL", &format!("{},{}", addr(&a), addr(&b)))]);
    a.restart_with(&[("KIMMY_TEST_REFUSE_DIAL", &addr(&c))]);
    b.restart_with(&[("KIMMY_TEST_REFUSE_DIAL", &addr(&c))]);
    for node in [&a, &b, &c] {
        node.wait_ready(client).await;
    }
    (a, b, c)
}

async fn create_ab_index(client: &reqwest::Client, node: &Node, token: &str) -> u16 {
    client
        .post(node.url("/v1/db/shop/coll/ledger/indexes"))
        .bearer_auth(token)
        .json(&serde_json::json!({ "name": "ab", "fields": [{ "path": "a" }, { "path": "b" }] }))
        .send()
        .await
        .unwrap()
        .status()
        .as_u16()
}

/// Every member lists exactly document 7 as unkeyed under `ab`, counts it through the index,
/// and has announced it exactly once on its own stream.
async fn every_member_has_filed_and_announced_document_7(
    client: &reqwest::Client,
    members: [(&Node, &str, &mut Feed); 3],
) {
    for (node, token, feed) in members {
        eventually("the member to file document 7 unkeyed", || {
            let (client, node, token) = (client, node, token);
            async move {
                unkeyed_list_on(client, node, token, "ab").await == Some(vec![serde_json::json!(7)])
                    && unkeyed_on(client, node, token, "ab").await == Some(1)
                    && indexed_count_on(client, node, token).await == Some(1)
            }
        })
        .await;
        let events = unkeyed_events_until_quiet(feed, Duration::from_secs(2)).await;
        assert_eq!(events.len(), 1, "{}: one event for the one document: {events:?}", node.name);
        assert_eq!(events[0]["index"], "ab", "{}", node.name);
        assert_eq!(events[0]["documentKey"], serde_json::json!({ "_id": 7 }), "{}", node.name);
        assert_eq!(events[0]["reason"], "parallel_arrays", "{}", node.name);
    }
}

/// The member that took the write refuses it where it holds the index, and the one that does
/// not hold the index yet accepts it. The document then reaches the member that holds the
/// index by replication, which files it unkeyed and announces it; the member that took it
/// receives the definition over a document it cannot key, and does the same.
#[tokio::test]
#[ignore = "boots a real three-node cluster; run with --ignored"]
async fn a_document_accepted_before_the_index_arrived_is_filed_unkeyed_and_announced_everywhere() {
    let client = reqwest::Client::new();
    let (mut a, mut b, mut c) = ledger_with_c_cut_off(&client).await;
    let (a_token, b_token, c_token) =
        (a.login(&client).await, b.login(&client).await, c.login(&client).await);

    assert_eq!(create_ab_index(&client, &a, &a_token).await, 200);
    eventually("the index to reach B", || {
        let (client, b, token) = (&client, &b, &b_token);
        async move { unkeyed_on(client, b, token, "ab").await == Some(0) }
    })
    .await;
    assert_eq!(unkeyed_on(&client, &c, &c_token, "ab").await, None, "C has not received it");

    // The same document: refused where the index is, accepted where it has not arrived.
    let bad = serde_json::json!({ "_id": 7, "a": [1, 2], "b": [3, 4] });
    let docs = |node: &Node| node.url("/v1/db/shop/coll/ledger/docs");
    let on_a = client.post(docs(&a)).bearer_auth(&a_token).json(&bad).send().await.unwrap();
    assert_eq!(on_a.status(), 400);
    let refusal: serde_json::Value = on_a.json().await.unwrap();
    assert!(
        refusal["message"].as_str().unwrap().contains("cannot index parallel arrays [b] [a]"),
        "{refusal}"
    );
    assert_eq!(insert_status_at(&client, &docs(&b), &b_token, &bad).await, 400);
    assert_eq!(insert_status_at(&client, &docs(&c), &c_token, &bad).await, 200);

    // C rejoins.
    for node in [&mut a, &mut b, &mut c] {
        node.restart_with(&[]);
    }
    for node in [&a, &b, &c] {
        node.wait_ready(&client).await;
    }
    let (a_token, b_token, c_token) =
        (a.login(&client).await, b.login(&client).await, c.login(&client).await);
    let (mut feed_a, mut feed_b, mut feed_c) = (
        open_ledger_feed_from_start(&a, &a_token).await,
        open_ledger_feed_from_start(&b, &b_token).await,
        open_ledger_feed_from_start(&c, &c_token).await,
    );
    every_member_has_filed_and_announced_document_7(
        &client,
        [
            (&a, a_token.as_str(), &mut feed_a),
            (&b, b_token.as_str(), &mut feed_b),
            (&c, c_token.as_str(), &mut feed_c),
        ],
    )
    .await;
}

/// A definition that reaches a member holding a document it cannot key is built there, the
/// document filed unkeyed and announced; the member that created the index never held it.
#[tokio::test]
#[ignore = "boots a real three-node cluster; run with --ignored"]
async fn an_index_that_arrives_over_a_document_it_cannot_key_is_built_and_announced() {
    let client = reqwest::Client::new();
    let (mut a, mut b, mut c) = ledger_with_c_cut_off(&client).await;
    let (a_token, c_token) = (a.login(&client).await, c.login(&client).await);

    // C takes the document while no index exists anywhere it can see, and A creates the index
    // over a collection that does not hold it.
    let bad = serde_json::json!({ "_id": 7, "a": [1, 2], "b": [3, 4] });
    let url = c.url("/v1/db/shop/coll/ledger/docs");
    assert_eq!(insert_status_at(&client, &url, &c_token, &bad).await, 200);
    assert_eq!(create_ab_index(&client, &a, &a_token).await, 200);

    for node in [&mut a, &mut b, &mut c] {
        node.restart_with(&[]);
    }
    for node in [&a, &b, &c] {
        node.wait_ready(&client).await;
    }
    let (a_token, b_token, c_token) =
        (a.login(&client).await, b.login(&client).await, c.login(&client).await);
    let (mut feed_a, mut feed_b, mut feed_c) = (
        open_ledger_feed_from_start(&a, &a_token).await,
        open_ledger_feed_from_start(&b, &b_token).await,
        open_ledger_feed_from_start(&c, &c_token).await,
    );
    every_member_has_filed_and_announced_document_7(
        &client,
        [
            (&a, a_token.as_str(), &mut feed_a),
            (&b, b_token.as_str(), &mut feed_b),
            (&c, c_token.as_str(), &mut feed_c),
        ],
    )
    .await;
}

async fn insert_status_at(
    client: &reqwest::Client,
    url: &str,
    token: &str,
    doc: &serde_json::Value,
) -> u16 {
    client.post(url).bearer_auth(token).json(doc).send().await.unwrap().status().as_u16()
}

/// A change stream on `shop.ledger` at `node` that replays the retained log.
async fn open_ledger_feed_from_start(node: &Node, bearer: &str) -> Feed {
    let (socket, _) = tokio_tungstenite::connect_async(
        tokio_tungstenite::tungstenite::http::Request::builder()
            .uri(format!(
                "ws://127.0.0.1:{}/v1/db/shop/coll/ledger/watch?from_start=true",
                node.http
            ))
            .header("Host", format!("127.0.0.1:{}", node.http))
            .header("Authorization", format!("Bearer {bearer}"))
            .header("Connection", "Upgrade")
            .header("Upgrade", "websocket")
            .header("Sec-WebSocket-Version", "13")
            .header(
                "Sec-WebSocket-Key",
                tokio_tungstenite::tungstenite::handshake::client::generate_key(),
            )
            .body(())
            .unwrap(),
    )
    .await
    .unwrap_or_else(|e| panic!("opening a change stream on {}: {e}", node.name));
    socket
}

// ---------------------------------------------------------------------------
// A change stream resumed on another member (ADR-173)
// ---------------------------------------------------------------------------

type Feed =
    tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>;

/// A change stream on `shop.feed` at `node`, resumed after `resume` when given.
async fn open_feed(node: &Node, bearer: &str, resume: Option<&str>) -> Feed {
    let query = resume.map(|t| format!("?resume_after={t}")).unwrap_or_default();
    let (socket, _) = tokio_tungstenite::connect_async(
        tokio_tungstenite::tungstenite::http::Request::builder()
            .uri(format!("ws://127.0.0.1:{}/v1/db/shop/coll/feed/watch{query}", node.http))
            .header("Host", format!("127.0.0.1:{}", node.http))
            .header("Authorization", format!("Bearer {bearer}"))
            .header("Connection", "Upgrade")
            .header("Upgrade", "websocket")
            .header("Sec-WebSocket-Version", "13")
            .header(
                "Sec-WebSocket-Key",
                tokio_tungstenite::tungstenite::handshake::client::generate_key(),
            )
            .body(())
            .unwrap(),
    )
    .await
    .unwrap_or_else(|e| panic!("opening a change stream on {}: {e}", node.name));
    socket
}

/// The next document event on `feed`: its `_id` and its resume token.
async fn next_feed_event(feed: &mut Feed) -> (String, String) {
    use futures::StreamExt;
    loop {
        let message = feed.next().await.expect("the stream closed").expect("a readable frame");
        let tokio_tungstenite::tungstenite::Message::Text(text) = message else { continue };
        let event: serde_json::Value = serde_json::from_str(&text).unwrap();
        assert_ne!(event["operationType"], "invalidate", "the stream ended: {event}");
        if let (Some(id), Some(token)) =
            (event["documentKey"]["_id"].as_str(), event["resumeToken"].as_str())
        {
            return (id.to_string(), token.to_string());
        }
    }
}

/// Insert `ids` into `shop.feed` through `url`, one request each.
async fn write_feed(client: reqwest::Client, url: String, bearer: String, ids: Vec<String>) {
    for id in ids {
        let res = client
            .post(&url)
            .bearer_auth(&bearer)
            .json(&serde_json::json!([{ "_id": id }]))
            .send()
            .await
            .unwrap();
        assert_eq!(res.status(), 200, "writing {id}: {:?}", res.text().await);
    }
}

fn feed_ids(prefix: &str, n: usize) -> Vec<String> {
    (0..n).map(|i| format!("{prefix}-{i:03}")).collect()
}

/// A client's stream is cut mid-flow on one member and resumed on another.
///
/// The token names a position in the issuing member's arrival order, and the
/// member it resumes on ordered the same writes differently. The shape makes
/// that difference certain rather than a race on replication latency: while
/// the client reads from A, B and C are paused, so the token's event exists on
/// A alone; then A and C are paused while B takes writes of its own, so on B
/// those writes arrive *before* the token's event. A resume that translated
/// the token to its entry's position on B skipped all of them.
///
/// On B every id the client was not sent must be delivered, and repeats are
/// allowed. On A, the issuing member, the resume is exact.
#[tokio::test]
#[ignore = "boots a real three-node cluster; run with --ignored"]
async fn a_change_stream_resumed_on_another_node_misses_nothing() {
    use std::collections::BTreeSet;

    const FIRST: usize = 60;
    const CUT_AFTER: usize = 25;
    const SECOND: usize = 40;

    let client = reqwest::Client::new();
    let (a, b, c) = three_nodes(&client).await;
    let bearer_a = a.login(&client).await;
    let bearer_b = b.login(&client).await;

    let created = client
        .post(a.url("/v1/db/shop/collections"))
        .bearer_auth(&bearer_a)
        .json(&serde_json::json!({ "name": "feed" }))
        .send()
        .await
        .unwrap();
    assert_eq!(created.status(), 200);
    for node in [&b, &c] {
        eventually("every member to learn the collection", || {
            let client = &client;
            let bearer = bearer_a.clone();
            async move {
                client
                    .get(node.url("/v1/db/shop/coll/feed/indexes"))
                    .bearer_auth(&bearer)
                    .send()
                    .await
                    .map(|r| r.status().is_success())
                    .unwrap_or(false)
            }
        })
        .await;
    }

    // Phase 1: B and C paused. A writer runs on A, and the client's stream on
    // A is cut after CUT_AFTER events while the writer is still going.
    b.signal("STOP");
    c.signal("STOP");
    let mut first = open_feed(&a, &bearer_a, None).await;
    let writer = tokio::spawn(write_feed(
        client.clone(),
        a.url("/v1/db/shop/coll/feed/bulk"),
        bearer_a.clone(),
        feed_ids("a", FIRST),
    ));
    let mut seen = BTreeSet::new();
    let mut token = String::new();
    while seen.len() < CUT_AFTER {
        let (id, t) = next_feed_event(&mut first).await;
        seen.insert(id);
        token = t;
    }
    drop(first);
    writer.await.unwrap();

    // Phase 2: A and C paused, B running. B's writes arrive on B before the
    // token's event can reach it.
    a.signal("STOP");
    b.signal("CONT");
    b.wait_ready(&client).await;
    write_feed(
        client.clone(),
        b.url("/v1/db/shop/coll/feed/bulk"),
        bearer_b.clone(),
        feed_ids("b", FIRST),
    )
    .await;

    // Phase 3: everyone running, with writers on A and B at once.
    a.signal("CONT");
    c.signal("CONT");
    a.wait_ready(&client).await;
    c.wait_ready(&client).await;
    let concurrent_a = tokio::spawn(write_feed(
        client.clone(),
        a.url("/v1/db/shop/coll/feed/bulk"),
        bearer_a.clone(),
        feed_ids("a2", SECOND),
    ));
    let concurrent_b = tokio::spawn(write_feed(
        client.clone(),
        b.url("/v1/db/shop/coll/feed/bulk"),
        bearer_b.clone(),
        feed_ids("b2", SECOND),
    ));
    concurrent_a.await.unwrap();
    concurrent_b.await.unwrap();

    let written: BTreeSet<String> = [
        feed_ids("a", FIRST),
        feed_ids("b", FIRST),
        feed_ids("a2", SECOND),
        feed_ids("b2", SECOND),
    ]
    .concat()
    .into_iter()
    .collect();
    let missed: BTreeSet<String> = written.difference(&seen).cloned().collect();

    // Both members hold every write before either resumed stream is read, so
    // an id not delivered is the stream's fault and not replication lag.
    let total = written.len() as i64;
    for node in [&a, &b] {
        eventually("A and B to hold every write", || {
            let client = &client;
            let bearer = bearer_a.clone();
            async move {
                let Ok(res) = client
                    .post(node.url("/v1/db/shop/coll/feed/count"))
                    .bearer_auth(&bearer)
                    .json(&serde_json::json!({ "filter": {} }))
                    .send()
                    .await
                else {
                    return false;
                };
                let body: serde_json::Value = res.json().await.unwrap_or_default();
                body["count"].as_i64() == Some(total)
            }
        })
        .await;
    }

    // Resumed on B: every id the client was not sent, repeats allowed.
    let mut on_b = open_feed(&b, &bearer_b, Some(&token)).await;
    let mut from_b: Vec<String> = Vec::new();
    let waited = tokio::time::timeout(patience(), async {
        while !missed.iter().all(|id| from_b.contains(id)) {
            from_b.push(next_feed_event(&mut on_b).await.0);
        }
    })
    .await;
    let not_delivered: Vec<&String> = missed.iter().filter(|id| !from_b.contains(id)).collect();
    assert!(
        waited.is_ok(),
        "resumed on B, {} of {} ids the client was never sent were not delivered: {not_delivered:?}",
        not_delivered.len(),
        missed.len()
    );
    assert!(from_b.iter().all(|id| written.contains(id)), "{from_b:?}");
    let repeats = from_b.len() - from_b.iter().collect::<BTreeSet<_>>().len();
    let already_seen = from_b.iter().filter(|id| seen.contains(*id)).count();
    eprintln!(
        "resumed on B: {} delivered for {} missed; {already_seen} the client had already seen, \
         {repeats} repeated",
        from_b.len(),
        missed.len()
    );
    // Bounds the fixture can break. B holds each write once, so nothing is
    // delivered twice; and the only events the client had seen that B may send
    // again are the ones A's stream sent after its last read that reached the
    // tail. A resume that replayed from the start would send all CUT_AFTER.
    assert_eq!(repeats, 0, "resumed on B, an event arrived twice: {from_b:?}");
    assert!(
        already_seen < CUT_AFTER,
        "resumed on B, all {already_seen} events the client had seen were sent again"
    );

    // Resumed on A, the member that issued the token: exactly what was missed.
    let mut on_a = open_feed(&a, &bearer_a, Some(&token)).await;
    let mut from_a: Vec<String> = Vec::new();
    tokio::time::timeout(patience(), async {
        while from_a.len() < missed.len() {
            from_a.push(next_feed_event(&mut on_a).await.0);
        }
    })
    .await
    .unwrap_or_else(|_| {
        panic!("resumed on A, only {} of {} ids arrived", from_a.len(), missed.len())
    });
    let unique: BTreeSet<String> = from_a.iter().cloned().collect();
    assert_eq!(unique.len(), from_a.len(), "the issuing member repeated an event: {from_a:?}");
    assert_eq!(unique, missed, "the issuing member delivers exactly what the client missed");
}

// ---------------------------------------------------------------------------
// The divergence check reads a kept count, not the collection (ADR-174)
// ---------------------------------------------------------------------------

/// Bytes the node's process has read through `read(2)` and `pread(2)`, page
/// cache hits included: `rchar` in `/proc/<pid>/io`.
#[cfg(target_os = "linux")]
fn rchar(node: &Node) -> u64 {
    let io = std::fs::read_to_string(format!("/proc/{}/io", node.pid)).unwrap();
    io.lines()
        .find_map(|line| line.strip_prefix("rchar: "))
        .and_then(|n| n.trim().parse().ok())
        .expect("rchar in /proc/<pid>/io")
}

/// A labelled counter from `/metrics`.
#[cfg(target_os = "linux")]
async fn labelled(client: &reqwest::Client, node: &Node, series: &str) -> u64 {
    let body = client.get(node.url("/metrics")).send().await.unwrap().text().await.unwrap();
    body.lines()
        .find(|line| line.starts_with(series))
        .and_then(|line| line.split_whitespace().last())
        .and_then(|n| n.parse().ok())
        .unwrap_or(0)
}

/// An idle, converged member holding one collection of large documents reads
/// far less than that collection while the divergence check runs.
///
/// The check rotates through every collection a member holds, one a contact,
/// and before ADR-174 both members of a contact walked the probed collection,
/// reading every page of it. Over a window long enough for the rotation to
/// reach the large collection several times, that was several times its size;
/// reading a kept count, it is sync traffic.
///
/// **redb's read cache is set below the collection's size.** A walk served from
/// the cache makes no `read` call, so with the default 256 MiB cache a
/// collection this size is walked invisibly: on 0.29.1 the same fixture read
/// 8,192 bytes in the window while comparing 58 counts. The cost this guards
/// was measured on a 400 MiB collection, larger than the cache, which is the
/// shape reproduced here at the smallest cache a node accepts.
///
/// Linux only, because `rchar` is a Linux counter. CI's cluster harness runs on
/// Linux.
#[cfg(target_os = "linux")]
#[tokio::test]
#[ignore = "boots a real three-node cluster; run with --ignored"]
async fn the_divergence_check_reads_a_kept_count_not_the_collection() {
    const DOCS: usize = 160;
    const PAYLOAD: usize = 64 * 1024;
    const WINDOW: Duration = Duration::from_secs(30);

    let client = reqwest::Client::new();
    // 8 MiB, the smallest cache a node accepts, below the collection's 9.8 MiB.
    let (a, b, c) = three_nodes_with(&client, "cache_bytes = 8388608").await;
    let bearer = a.login(&client).await;

    let created = client
        .post(a.url("/v1/db/shop/collections"))
        .bearer_auth(&bearer)
        .json(&serde_json::json!({ "name": "wide" }))
        .send()
        .await
        .unwrap();
    assert_eq!(created.status(), 200);
    let payload = "x".repeat(PAYLOAD);
    for chunk in (0..DOCS as i64).collect::<Vec<_>>().chunks(16) {
        let batch: Vec<serde_json::Value> =
            chunk.iter().map(|i| serde_json::json!({ "_id": i, "payload": payload })).collect();
        let res = client
            .post(a.url("/v1/db/shop/coll/wide/bulk"))
            .bearer_auth(&bearer)
            .json(&batch)
            .send()
            .await
            .unwrap();
        assert_eq!(res.status(), 200, "seeding: {:?}", res.text().await);
    }
    for node in [&a, &b, &c] {
        eventually("every member to hold the whole collection", || {
            let client = &client;
            let bearer = bearer.clone();
            async move {
                let Ok(res) = client
                    .post(node.url("/v1/db/shop/coll/wide/count"))
                    .bearer_auth(&bearer)
                    .json(&serde_json::json!({ "filter": {} }))
                    .send()
                    .await
                else {
                    return false;
                };
                let body: serde_json::Value = res.json().await.unwrap_or_default();
                body["count"].as_i64() == Some(DOCS as i64)
            }
        })
        .await;
    }
    pulls_settle(&client, &[&a, &b, &c]).await;

    let compared = r#"kimmy_sync_divergence_count_probes_total{outcome="compared"}"#;
    let probes_before = labelled(&client, &b, compared).await;
    let read_before = rchar(&b);
    tokio::time::sleep(WINDOW).await;
    let read = rchar(&b) - read_before;
    let probes = labelled(&client, &b, compared).await - probes_before;

    let collection = (DOCS * PAYLOAD) as u64;
    eprintln!(
        "B read {read} bytes over {WINDOW:?} and compared {probes} counts; the collection holds {collection}"
    );
    assert!(probes > 0, "the count half never compared, so the window measured nothing");
    assert!(
        read < collection,
        "B read {read} bytes over {WINDOW:?} while idle, and the collection holds {collection}: \
         the count is being walked"
    );
}

/// A peer connection the node fails to serve reaches
/// `kimmy_sync_serve_failures_total` through the hook the node installs on
/// its real listener: a TLS session that sends a frame the node cannot read.
#[tokio::test]
#[ignore = "boots a real clustered kimmyd; run with --ignored"]
async fn a_replication_connection_the_node_cannot_serve_is_counted_by_reason() {
    use tokio::io::AsyncWriteExt;
    let client = reqwest::Client::new();
    // Its one seed is nobody, so this fresh member has no peer to hear from and
    // serves as `unknown` once the wait runs out (ADR-202): a short one, so the
    // test waits on that and not on the default of two minutes.
    let node = Node::spawn_configured(
        "node-served",
        ports::choose(),
        &[ports::choose()],
        "",
        1,
        "catch_up_wait_secs = 2",
    );
    node.wait_ready(&client).await;
    let malformed = "kimmy_sync_serve_failures_total{reason=\"malformed\"}";
    assert_eq!(node.gauge(&client, malformed).await, Some(0), "premise: a row, at 0");

    let tls = kimmy_cluster::tls::ClusterTls::new().unwrap();
    let tcp = tokio::net::TcpStream::connect(("127.0.0.1", node.cluster)).await.unwrap();
    let mut stream =
        tls.connector().connect(kimmy_cluster::tls::ClusterTls::server_name(), tcp).await.unwrap();
    stream.write_all(&4u32.to_be_bytes()).await.unwrap();
    stream.write_all(b"junk").await.unwrap();
    stream.flush().await.unwrap();

    eventually("the unreadable frame to be counted as malformed", || {
        let (client, node) = (&client, &node);
        async move { node.gauge(client, malformed).await == Some(1) }
    })
    .await;
    drop(stream);
}

/// A member that has never completed a round reads a replication lag of 0,
/// the healthiest value there is. What says that 0 was never measured is the
/// replication loop's progress age (ADR-187): counted from the start, since
/// no round has completed, and still rising on the next scrape. Beside it the
/// stall probe's age stays small, so the age is the loop's own and not the
/// process's.
#[tokio::test]
#[ignore = "boots a real clustered kimmyd; run with --ignored"]
async fn a_member_that_never_completes_a_round_reads_lag_0_beside_an_age_that_climbs() {
    let client = reqwest::Client::new();
    // A seed nobody listens on, so every round fails. And no embedding
    // worker, so the row set below differs from the one a render with no
    // startup behind it shows: that is what a dropped fixing of the rows
    // would fall back to. The `[vector]` table rides in after `[storage]`'s
    // lines, where `spawn_with` puts what it is handed.
    let no_worker = "\n[vector]\nworker_enabled = false";
    // Fresh with a seed nobody answers, so it serves as `unknown` (ADR-202) once
    // the wait runs out, which is made short here.
    let node = Node::spawn_configured(
        "node-alone",
        ports::choose(),
        &[ports::choose()],
        no_worker,
        1,
        "catch_up_wait_secs = 2",
    );
    node.wait_ready(&client).await;

    let replication = "kimmy_task_progress_age_seconds{task=\"replication\"}";
    let probe = "kimmy_task_progress_age_seconds{task=\"stall_probe\"}";
    tokio::time::sleep(Duration::from_secs(2)).await;
    let first = node.gauge(&client, replication).await.expect("a replication age row");
    assert_eq!(node.gauge_f64(&client, "kimmy_replication_lag_seconds").await, Some(0.0));
    assert!(
        node.gauge(&client, "kimmy_sync_failures_total").await.is_some_and(|n| n > 0),
        "premise: the rounds are failing"
    );
    let uptime = node.gauge(&client, "kimmy_uptime_seconds").await.expect("uptime");
    assert!(first + 1 >= uptime, "counted from the start: age {first}, uptime {uptime}");

    tokio::time::sleep(Duration::from_secs(3)).await;
    let second = node.gauge(&client, replication).await.expect("a replication age row");
    assert!(second >= first + 2, "and still rising: {first} then {second}");
    let woke = node.gauge(&client, probe).await.expect("a stall probe age row");
    assert!(woke <= 1, "the probe is waking, so its age is its own: {woke}");

    // Exactly the writers this node starts, fixed at startup: a row missing
    // here is a writer nobody can alert on, and a row for one it does not run
    // would climb for ever.
    let body = client.get(node.url("/metrics")).send().await.unwrap().text().await.unwrap();
    let rows: Vec<&str> = body
        .lines()
        .filter_map(|l| l.strip_prefix("kimmy_task_progress_age_seconds{task=\""))
        .filter_map(|l| l.split('"').next())
        .collect();
    // The drop purger runs on every node, clustered or not (ADR-189), and so do the
    // expiry task and the yield evaluator (ADR-213).
    assert_eq!(
        rows,
        [
            "drop_purger",
            "replication",
            "stall_probe",
            "summary_worker",
            "ttl_expiry",
            "webhook_dispatcher",
            "yield_evaluator"
        ]
    );
}

/// A stop with every duty running ends clean on every member: replication,
/// webhook dispatch, change streams open, a vector index built, a backup
/// served, and an exporter pointed at a collector that never answers. Each
/// member closes its store on the main thread, which it can only do when
/// nothing else holds the engine, so an `Arc` held past the runtime's
/// shutdown, a cycle among them, shows here as exit 75 and
/// `storage_not_closed` rather than as a repair on some later start.
#[tokio::test]
#[ignore = "boots a real three-node cluster; run with --ignored"]
async fn a_stop_with_every_duty_running_closes_every_members_store() {
    let client = reqwest::Client::new();
    // Connections complete into the backlog and are never read.
    let silent = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    // The storage section's text ends it, so a section of its own follows.
    let telemetry =
        format!("\n[telemetry]\nendpoint = \"http://{}\"\n", silent.local_addr().unwrap());
    let (a, b, c) =
        three_nodes_with_env(&client, &telemetry, &[("KIMMY_TEST_VECTOR_MIN_INDEX", "500")]).await;
    eventually("gossip to form", || all_report(&client, vec![&a, &b, &c], 2)).await;

    let token = a.login(&client).await;
    let post = |node: &Node, path: &str, body: serde_json::Value| {
        client.post(node.url(path)).bearer_auth(&token).json(&body).send()
    };
    for name in ["feed", "vec"] {
        let res = post(&a, "/v1/db/shop/collections", serde_json::json!({ "name": name })).await;
        assert!(res.unwrap().status().is_success(), "{name}");
    }
    let (hook_addr, _seen) = receiver().await;
    let hook = serde_json::json!({ "url": format!("http://{hook_addr}/hook") });
    assert!(post(&a, "/v1/db/shop/coll/feed/webhooks", hook).await.unwrap().status().is_success());
    let vectors =
        serde_json::json!({ "fields": ["note"], "provider": { "kind": "byo" }, "dim": 3 });
    assert!(post(&a, "/v1/db/shop/coll/vec/vector", vectors).await.unwrap().status().is_success());
    // Above the lowered HNSW build threshold (KIMMY_TEST_VECTOR_MIN_INDEX=500),
    // so each member's search builds a real HNSW graph without replicating
    // 10,000 shadow entries in debug mode.
    const DOCS: usize = 2;
    const CHUNKS_PER_DOC: usize = 300;
    let docs: Vec<_> = (0..DOCS).map(|i| serde_json::json!({ "_id": i, "note": "n" })).collect();
    let res = post(&a, "/v1/db/shop/coll/vec/bulk", serde_json::json!(docs)).await.unwrap();
    assert!(res.status().is_success(), "{:?}", res.text().await);
    for batch_start in (0..DOCS).step_by(10) {
        let items: Vec<_> = (batch_start..(batch_start + 10).min(DOCS))
            .map(|doc_idx| {
                let chunks: Vec<_> = (0..CHUNKS_PER_DOC)
                    .map(|c| {
                        let k = (doc_idx * CHUNKS_PER_DOC + c) as f32;
                        let angle = k * 0.01;
                        serde_json::json!({
                            "chunk": c,
                            "vector": [angle.cos(), angle.sin(), ((doc_idx * CHUNKS_PER_DOC + c) % 97) as f32 * 0.01],
                            "text": "n",
                        })
                    })
                    .collect();
                serde_json::json!({ "_id": doc_idx, "chunks": chunks })
            })
            .collect();
        let res =
            post(&a, "/v1/db/shop/coll/vec/vectors/bulk", serde_json::json!(items)).await.unwrap();
        assert!(res.status().is_success(), "{:?}", res.text().await);
    }
    // Wait until every member has replicated all 10,000 shadow vector entries
    // before triggering vector_search so none of them observes `no_vectors` or
    // an under-threshold partial drain (`pulls_settle` only watches for a 2 s
    // pause between apply increments, which can fire between drain ticks).
    let expected_oplog = a.gauge(&client, "kimmy_oplog_entries").await.unwrap_or(0);
    let wait_deadline = std::time::Instant::now() + patience();
    for node in [&b, &c] {
        let bearer = node.login(&client).await;
        loop {
            let entries = node.gauge(&client, "kimmy_oplog_entries").await.unwrap_or(0);
            let last_doc_ready = if entries >= expected_oplog {
                client
                    .get(node.url(&format!("/v1/db/shop/coll/vec/docs/{}/vectors", DOCS - 1)))
                    .bearer_auth(&bearer)
                    .send()
                    .await
                    .ok()
                    .filter(|r| r.status().is_success())
                    .is_some()
            } else {
                false
            };
            if last_doc_ready {
                break;
            }
            assert!(
                std::time::Instant::now() < wait_deadline,
                "{}: replicated vectors did not converge ({entries}/{expected_oplog})",
                node.name
            );
            tokio::time::sleep(POLL).await;
        }
    }
    pulls_settle(&client, &[&a, &b, &c]).await;

    let mut feeds = Vec::new();
    for node in [&a, &b, &c] {
        let bearer = node.login(&client).await;
        let search = client
            .post(node.url("/v1/db/shop/coll/vec/vector_search"))
            .bearer_auth(&bearer)
            .json(&serde_json::json!({ "vector": [1.0, 0.0, 0.0], "k": 3 }))
            .send()
            .await
            .unwrap();
        assert!(search.status().is_success(), "{}: {:?}", node.name, search.text().await);
        // The search queues the build, which a builder thread runs (ADR-245):
        // the gauge is polled, and must hold a graph for three reads running.
        let deadline = std::time::Instant::now() + Duration::from_secs(60);
        let mut held = 0;
        while held < 3 {
            let graph = node.gauge(&client, "kimmy_vector_index_cache_bytes").await;
            held = if graph.is_some_and(|bytes| bytes > 0) { held + 1 } else { 0 };
            assert!(
                std::time::Instant::now() < deadline,
                "{}: no graph built: {graph:?}",
                node.name
            );
            tokio::time::sleep(POLL).await;
        }
        feeds.push(open_feed(node, &bearer, None).await);
    }
    let backup = client.get(a.url("/v1/admin/backup")).bearer_auth(&token).send().await.unwrap();
    assert!(backup.status().is_success());
    assert!(!backup.bytes().await.unwrap().is_empty());
    for i in 0..50 {
        let doc = serde_json::json!({ "_id": format!("f{i}") });
        assert!(post(&a, "/v1/db/shop/coll/feed/docs", doc).await.unwrap().status().is_success());
    }

    for node in [&a, &b, &c] {
        node.signal("TERM");
    }
    for node in [&a, &b, &c] {
        let deadline = std::time::Instant::now() + Duration::from_secs(40);
        let status = loop {
            if let Some(status) = node.child.lock().unwrap().try_wait().unwrap() {
                break status;
            }
            assert!(std::time::Instant::now() < deadline, "{} did not exit", node.name);
            tokio::time::sleep(POLL).await;
        };
        let log = std::fs::read_to_string(node.dir.path().join("stdout.log")).unwrap_or_default();
        assert!(status.success(), "{}: {status:?}\n{log}", node.name);
        assert!(log.contains("engine closed"), "{}: {log}", node.name);
        let marker =
            std::fs::read_to_string(node.dir.path().join("data").join("kimmy.last-exit")).unwrap();
        assert!(marker.contains("exit = \"shutdown\""), "{}: {marker}", node.name);
    }
    drop(feeds);
    drop(silent);
}

/// **The sync livelock after a large one-origin load** (HIGH, round 0430;
/// since ADR-171, v0.29.0). A member that stayed quiet through a large load
/// on another serves its peers' pulls from their position on its own origin,
/// from before the load, and the walk passes over the whole load they already
/// hold. Uncapped, past the round's fixed 30 s it timed out, kept nothing,
/// and the next round walked the same rows, so the quiet member's own writes
/// never left it. Now the walk ends at a budget and answers a partial window,
/// whose end the requester keeps, so each pull starts further on (ADR-194).
///
/// Deterministic and small: C's every walk row is slowed
/// (`KIMMY_TEST_WALK_ROW_MS`, 20 ms), so a walk over A's 2,200-document load would
/// take about 44 s, past the round's budget, as a cold walk of 2 GB did on the
/// lab host; and C's serve budget is 300 rows with the time lifted
/// (`KIMMY_TEST_SERVE_WALK_*`), so each window is about 6 s, inside the round's
/// budget and inside the 10 s of silence a pull's reply may have
/// (`REPLY_SILENCE_TIMEOUT`).
/// Then C takes one write, which must reach A and B, each draining C in
/// exactly as many partial windows as C's oplog holds whole budgets of rows.
/// On a build before the budget, the write never reaches them.
#[tokio::test]
#[ignore = "boots a real three-node cluster; run with --ignored"]
async fn a_quiet_members_write_reaches_its_peers_after_a_large_load_elsewhere() {
    const LOAD: usize = 2_200;
    let client = reqwest::Client::new();
    let (a, b, mut c) = three_nodes(&client).await;
    eventually("gossip to form", || all_report(&client, vec![&a, &b, &c], 2)).await;
    let token = a.login(&client).await;
    let created = client
        .post(a.url("/v1/db/shop/collections"))
        .bearer_auth(&token)
        .json(&serde_json::json!({ "name": "orders" }))
        .send()
        .await
        .unwrap();
    assert!(created.status().is_success());
    for batch in 0..LOAD / 550 {
        let docs: Vec<_> =
            (0..550).map(|i| serde_json::json!({ "_id": batch * 550 + i })).collect();
        let bulk = client
            .post(a.url("/v1/db/shop/coll/orders/bulk"))
            .bearer_auth(&token)
            .json(&docs)
            .send()
            .await
            .unwrap();
        assert!(bulk.status().is_success());
    }
    pulls_settle(&client, &[&a, &b, &c]).await;
    // `pulls_settle` takes two equal samples a second apart for settled, and a sync tick on a loaded host can run longer than that:
    // the premise waits for C to hold the load instead of reading it once.
    let last = format!("/v1/db/shop/coll/orders/docs/{}", LOAD - 1);
    eventually("C to hold the load", || {
        let (client, url, token) = (client.clone(), c.url(&last), token.clone());
        async move {
            client
                .get(url)
                .bearer_auth(&token)
                .send()
                .await
                .is_ok_and(|held| held.status().is_success())
        }
    })
    .await;

    // Every walk row on C takes 20 ms from here: a walk over the load, 44 s; a
    // window of 300 rows, 6 s.
    let before = c.restart_with(&[
        ("KIMMY_TEST_WALK_ROW_MS", "20"),
        ("KIMMY_TEST_SERVE_WALK_ROWS", "300"),
        ("KIMMY_TEST_SERVE_WALK_MS", "600000"),
    ]);
    assert!(before.success(), "{before:?}");
    c.wait_ready(&client).await;
    let c_token = c.login(&client).await;
    let wrote = client
        .post(c.url("/v1/db/shop/coll/orders/docs"))
        .bearer_auth(&c_token)
        .json(&serde_json::json!({ "_id": "from-c" }))
        .send()
        .await
        .unwrap();
    assert!(wrote.status().is_success(), "{}", wrote.text().await.unwrap());

    // What C's oplog holds now, the write included: every row a pull from
    // it walks, from the start of the log.
    let rows = c.gauge(&client, "kimmy_oplog_entries").await.expect("C's oplog length");
    // A partial window's end is re-examined by the next pull when an origin
    // sorts after the node its last row belongs to (the coverage rule's tie,
    // ADR-148): a row or two a pull, three origins at most. A load well away
    // from a multiple of the budget keeps that from moving the count.
    let (budget, margin) = (300, 3 * 4);
    assert!(
        rows % budget > margin && rows % budget < budget - margin,
        "premise: {rows} rows sit too near a multiple of {budget} for an exact count"
    );

    // A guard against a hang only: the assertions below are the pulls.
    let started = std::time::Instant::now();
    let guard = patience() * 4;
    loop {
        let got = client
            .get(a.url("/v1/db/shop/coll/orders/docs/from-c"))
            .bearer_auth(&token)
            .send()
            .await
            .unwrap();
        if got.status().is_success() {
            break;
        }
        assert!(
            started.elapsed() < guard,
            "C's write never reached A; A's log:\n{}",
            a.log().lines().filter(|l| l.contains("sync round")).collect::<Vec<_>>().join("\n")
        );
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
    eventually("the write to reach B", || {
        let url = b.url("/v1/db/shop/coll/orders/docs/from-c");
        let (client, token) = (client.clone(), token.clone());
        async move {
            client.get(url).bearer_auth(&token).send().await.is_ok_and(|r| r.status().is_success())
        }
    })
    .await;

    // Each requester drained C on its own: every pull while more than a
    // budget of rows lay ahead ended at the budget, a partial window, and the
    // one after reached the tail and carried the write (ADR-194).
    let from_c = format!("peer=127.0.0.1:{}", c.cluster);
    // The log is coloured: `peer`, `=` and the value each sit in escapes.
    let plain = |line: &str| {
        let mut out = String::with_capacity(line.len());
        let mut chars = line.chars();
        while let Some(ch) = chars.next() {
            if ch == '\u{1b}' {
                chars.by_ref().find(|c| *c == 'm');
            } else {
                out.push(ch);
            }
        }
        out
    };
    for (name, node) in [("A", &a), ("B", &b)] {
        let partial: u64 = node
            .log()
            .lines()
            .map(plain)
            .filter(|l| l.contains("merged from peer") && l.contains(&from_c))
            .filter_map(|l| {
                let value = l.split("partial=").nth(1)?.split_whitespace().next()?;
                value.parse::<u64>().ok()
            })
            .sum();
        assert_eq!(
            partial,
            rows / budget,
            "{name} drained C's {rows} rows in {partial} partial windows"
        );
    }
}

/// A serve walk is in flight on `node`: one has started (`a serve walk started
/// for a peer's pull`, logged at the transport's debug level) and not ended (`a
/// serve walk ended`). Both lines come from the walk's own thread, so a walk
/// that a peer's connection no longer waits for is still one, and the
/// handshake and the version exchange before it are not. This replaced a guess
/// from which connections were open, which two overlapping pulls could satisfy
/// for a moment with no walk running.
fn a_serve_walk_is_in_flight(node: &Node) -> bool {
    let log = node.log();
    log.matches("a serve walk started for a peer's pull").count()
        > log.matches("a serve walk ended").count()
}

/// Wait until [`a_serve_walk_is_in_flight`], polling every 25 ms. Gives up
/// after [`patience`]. The walk is slowed by the test so that it lasts seconds,
/// and the caller signals the node at once: whether a walk was still in flight
/// at the signal is then asserted from the node's own log, `stopped serving a
/// peer's pull`.
async fn wait_for_a_serve_walk_in_flight(node: &Node) {
    let deadline = std::time::Instant::now() + patience();
    while !a_serve_walk_is_in_flight(node) {
        assert!(
            std::time::Instant::now() < deadline,
            "gave up waiting for a serve walk to start: {}",
            node.log()
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

/// **The finding this change is for** (0.40.0, and since at least 0.39.0): a
/// member stopped while its peers are pulling from it kept serving the walk
/// in flight until it ended, so a supervisor killed it at its stop timeout
/// and its next start repaired the whole store.
///
/// Node B's every walk is slowed so that the pulls A and C make of it each
/// hold a serve walk for seconds, as a cold walk of a large oplog does, and
/// its served window's own budget is raised past that so the row count ends
/// it, not ADR-194's default two seconds. B is stopped once a pull has held
/// mid-walk ([`wait_for_a_serve_walk_in_flight`]), not on a bare connection: its serve walks end at the signal, and it exits 0
/// promptly with the store closed (`engine closed`, the `shutdown` marker),
/// and its next start repairs nothing.
///
/// Its drain is idle, so `close_writes` would end a request's walk at once
/// too: this test covers the finding, and with no row checks at all the stop
/// takes 10 s. `a_peers_pull_ends_at_the_signal_while_a_clients_request_drains`
/// is its pair, and covers a serve walk mislabelled as a request's.
#[tokio::test]
#[ignore = "boots a real three-node cluster; run with --ignored"]
async fn a_member_stopped_while_serving_its_peers_pulls_exits_promptly_and_closes_its_store() {
    let client = reqwest::Client::new();
    let (a, mut b, c) = three_nodes(&client).await;
    eventually("gossip to form", || all_report(&client, vec![&a, &b, &c], 2)).await;
    let token = a.login(&client).await;
    let post = |node: &Node, path: &str, body: serde_json::Value| {
        client.post(node.url(path)).bearer_auth(&token).json(&body).send()
    };
    assert!(
        post(&a, "/v1/db/shop/collections", serde_json::json!({ "name": "orders" }))
            .await
            .unwrap()
            .status()
            .is_success()
    );
    let docs: Vec<_> = (0..400).map(|i| serde_json::json!({ "_id": i })).collect();
    assert!(
        post(&a, "/v1/db/shop/coll/orders/bulk", serde_json::json!(docs))
            .await
            .unwrap()
            .status()
            .is_success()
    );
    pulls_settle(&client, &[&a, &b, &c]).await;

    // Every row of every walk on B takes 25 ms from here, and a served
    // window's budget is 500 rows with its time lifted out of the way, so a
    // pull of its oplog holds a serve walk in flight for seconds, not just
    // ADR-194's default two: its peers' pulls keep serve walks in flight.
    let before = b.restart_with(&[
        ("KIMMY_TEST_WALK_ROW_MS", "25"),
        ("KIMMY_TEST_SERVE_WALK_ROWS", "500"),
        ("KIMMY_TEST_SERVE_WALK_MS", "600000"),
        ("RUST_LOG", "info,kimmy_cluster::transport=debug"),
    ]);
    assert!(before.success(), "{before:?}");
    b.wait_ready(&client).await;
    // Writes stream into B, so each of its peers' pulls, every second, has
    // new entries to be served: a serve walk of a second or more on B.
    let writer = {
        let url = b.url("/v1/db/shop/coll/orders/bulk");
        let token = b.login(&client).await;
        tokio::spawn(async move {
            let client = reqwest::Client::new();
            for batch in 0u64.. {
                let docs: Vec<_> = (0..20)
                    .map(|i| serde_json::json!({ "_id": format!("s{batch}-{i}") }))
                    .collect();
                if client.post(&url).bearer_auth(&token).json(&docs).send().await.is_err() {
                    return;
                }
                tokio::time::sleep(Duration::from_millis(200)).await;
            }
        })
    };
    wait_for_a_serve_walk_in_flight(&b).await;

    let started = std::time::Instant::now();
    b.signal("TERM");
    let status = b.wait_exit(Duration::from_secs(60));
    let took = started.elapsed();
    writer.abort();
    let log = b.log();
    assert!(status.success(), "{status:?}\n{log}");
    assert!(took < Duration::from_secs(3), "the stop waited for the serve walks: {took:?}\n{log}");
    assert!(log.contains("stopped serving a peer's pull"), "no serve walk was in flight:\n{log}");
    // B's own pulls stop at the signal too, and that is no peer's failure.
    let stopping = &log[log.find("shutdown signal received").unwrap_or(0)..];
    assert!(!stopping.contains("sync round failed"), "{stopping}");
    assert!(log.contains("engine closed"), "{log}");
    let marker =
        std::fs::read_to_string(b.dir.path().join("data").join("kimmy.last-exit")).unwrap();
    assert!(marker.contains("exit = \"shutdown\""), "{marker}");

    b.restart_with(&[]);
    b.wait_ready(&client).await;
    let log = b.log();
    assert!(log.contains("previous run ended cleanly"), "{log}");
    assert!(!log.contains("repairing the database"), "{log}");
}

/// **0.40.1's panic at the stop**: a member stopped while one of its
/// replication rounds was inside a storage step logged `a thread panicked`,
/// "A Tokio 1.x context was found, but it is being shutdown". The round's
/// task, aborted at the signal, ran on after the step until its next yield,
/// and polled its deadline there after the runtime had begun to shut down.
///
/// B's applies of its peers' batches are slowed (`slow_apply`), and B is
/// stopped just after one begins, while A's writes stream in. Each time, B
/// exits 0 with its store closed and logs no panic and no error on the way
/// out: the stop waits for its tasks to end before it shuts the runtime down.
#[tokio::test]
#[ignore = "boots a real three-node cluster; run with --ignored"]
async fn a_member_stopped_inside_an_apply_exits_without_a_panic() {
    const TIMES: usize = 5;
    const SLOWED: &str = "a slowed apply of a peer's batch, on purpose";
    let client = reqwest::Client::new();
    let (a, mut b, c) = three_nodes(&client).await;
    eventually("gossip to form", || all_report(&client, vec![&a, &b, &c], 2)).await;
    let token = a.login(&client).await;
    let created = client
        .post(a.url("/v1/db/shop/collections"))
        .bearer_auth(&token)
        .json(&serde_json::json!({ "name": "orders" }))
        .send()
        .await
        .unwrap();
    assert!(created.status().is_success());
    // Writes stream into A, so B always has a batch to pull and apply.
    let writer = {
        let url = a.url("/v1/db/shop/coll/orders/bulk");
        tokio::spawn(async move {
            let client = reqwest::Client::new();
            for batch in 0u64.. {
                let docs: Vec<_> = (0..20)
                    .map(|i| serde_json::json!({ "_id": format!("w{batch}-{i}") }))
                    .collect();
                if client.post(&url).bearer_auth(&token).json(&docs).send().await.is_err() {
                    return;
                }
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        })
    };
    for time in 1..=TIMES {
        let before = b.restart_with(&[("KIMMY_TEST_STOP", "slow_apply:1500")]);
        assert!(before.success(), "stop {}: {before:?}\n{}", time - 1, b.log());
        b.wait_ready(&client).await;
        // Stopped just after an apply begins: its step has 1.5 s to run.
        let seen = b.log().matches(SLOWED).count();
        let deadline = std::time::Instant::now() + Duration::from_secs(60);
        while b.log().matches(SLOWED).count() == seen {
            assert!(std::time::Instant::now() < deadline, "no apply began:\n{}", b.log());
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        b.signal("TERM");
        let status = b.wait_exit(Duration::from_secs(60));
        let log = b.log();
        let stopping = &log[log.rfind("shutdown signal received").expect("the stop's line")..];
        assert!(status.success(), "stop {time}: {status:?}\n{stopping}");
        assert!(!stopping.contains("panicked"), "stop {time}:\n{stopping}");
        // The level, whether the log is coloured or not.
        assert!(!stopping.contains("ERROR"), "stop {time}:\n{stopping}");
        assert!(!stopping.contains("being shutdown"), "stop {time}:\n{stopping}");
        assert!(stopping.contains("engine closed"), "stop {time}:\n{stopping}");
        let marker =
            std::fs::read_to_string(b.dir.path().join("data").join("kimmy.last-exit")).unwrap();
        assert!(marker.contains("exit = \"shutdown\""), "stop {time}: {marker}");
    }
    writer.abort();
    drop((a, c));
}

/// And a task that does not end within the stop's window is aborted there,
/// as before this waited for it, and the exit says what happened: B's apply
/// is slowed past the whole stop, so its thread still holds the engine when
/// the runtime has shut down, and the store is not closed. The stop still
/// ends within its budget, and the next start repairs.
#[tokio::test]
#[ignore = "boots a real three-node cluster; run with --ignored"]
async fn a_task_stuck_past_the_stops_window_is_aborted_and_the_exit_is_honest() {
    const SLOWED: &str = "a slowed apply of a peer's batch, on purpose";
    let client = reqwest::Client::new();
    let (a, mut b, c) = three_nodes(&client).await;
    eventually("gossip to form", || all_report(&client, vec![&a, &b, &c], 2)).await;
    let token = a.login(&client).await;
    let created = client
        .post(a.url("/v1/db/shop/collections"))
        .bearer_auth(&token)
        .json(&serde_json::json!({ "name": "orders" }))
        .send()
        .await
        .unwrap();
    assert!(created.status().is_success());
    let before = b.restart_with(&[("KIMMY_TEST_STOP", "slow_apply:60000")]);
    assert!(before.success(), "{before:?}");
    b.wait_ready(&client).await;
    let docs: Vec<_> = (0..20).map(|i| serde_json::json!({ "_id": i })).collect();
    let bulk = client
        .post(a.url("/v1/db/shop/coll/orders/bulk"))
        .bearer_auth(&token)
        .json(&docs)
        .send()
        .await
        .unwrap();
    assert!(bulk.status().is_success());
    eventually("B to begin an apply", || {
        let begun = b.log().contains(SLOWED);
        async move { begun }
    })
    .await;

    let started = std::time::Instant::now();
    b.signal("TERM");
    let status = b.wait_exit(Duration::from_secs(60));
    let took = started.elapsed();
    let log = b.log();
    assert!(took < Duration::from_secs(30), "the stop outran its budget: {took:?}\n{log}");
    assert!(
        log.contains("a background task was still stopping at the end of the stop's window"),
        "{log}"
    );
    assert_eq!(status.code(), Some(75), "{status:?}\n{log}");
    let marker =
        std::fs::read_to_string(b.dir.path().join("data").join("kimmy.last-exit")).unwrap();
    assert!(marker.contains("exit = \"storage_not_closed\""), "{marker}");
    drop((a, c));
}

/// A schema change in flight at the signal is a client's request, which the
/// drain lets finish: its index build and its confirmation's push walk go
/// on through the drain (ADR-192), and the members confirm it before the
/// node stops. Only a walk that serves no client ends at the signal.
#[tokio::test]
#[ignore = "boots a real three-node cluster; run with --ignored"]
async fn a_schema_change_in_flight_at_the_signal_completes_in_the_drain() {
    let client = reqwest::Client::new();
    let (mut a, b, c) = three_nodes(&client).await;
    eventually("gossip to form", || all_report(&client, vec![&a, &b, &c], 2)).await;
    let token = a.login(&client).await;
    let post = |node: &Node, path: &str, body: serde_json::Value| {
        client.post(node.url(path)).bearer_auth(&token).json(&body).send()
    };
    assert!(
        post(&a, "/v1/db/shop/collections", serde_json::json!({ "name": "sessions" }))
            .await
            .unwrap()
            .status()
            .is_success()
    );
    let docs: Vec<_> = (0..200).map(|i| serde_json::json!({ "_id": i, "seen": i })).collect();
    assert!(
        post(&a, "/v1/db/shop/coll/sessions/bulk", serde_json::json!(docs))
            .await
            .unwrap()
            .status()
            .is_success()
    );
    pulls_settle(&client, &[&a, &b, &c]).await;

    // A's build reads 200 documents at 20 ms each: seconds, so the signal
    // arrives while it runs.
    assert!(a.restart_with(&[("KIMMY_TEST_WALK_ROW_MS", "20")]).success());
    a.wait_ready(&client).await;
    let token = a.login(&client).await;
    let create = {
        let url = a.url("/v1/db/shop/coll/sessions/indexes");
        tokio::spawn(async move {
            let res = reqwest::Client::new()
                .post(url)
                .bearer_auth(token)
                .json(&serde_json::json!({ "name": "by_seen", "fields": [{ "path": "seen" }] }))
                .send()
                .await
                .unwrap();
            (res.status(), res.json::<serde_json::Value>().await.unwrap())
        })
    };
    tokio::time::sleep(Duration::from_secs(1)).await;
    a.signal("TERM");
    let (status, created) = create.await.unwrap();
    assert!(status.is_success(), "{status}: {created}");
    assert_eq!(created["confirmation"]["confirmed"].as_array().map(Vec::len), Some(2), "{created}");
    let exited = a.wait_exit(Duration::from_secs(60));
    assert!(exited.success(), "{exited:?}\n{}", a.log());
    assert!(a.log().contains("engine closed"), "{}", a.log());
}

/// Seconds since midnight of a pretty log line's timestamp, such as
/// `2026-09-27T00:04:54.993839Z`, after its colour escapes.
fn logged_at(line: &str) -> Option<f64> {
    let plain: String = {
        let mut out = String::new();
        let mut chars = line.chars().peekable();
        while let Some(c) = chars.next() {
            if c == '\x1b' {
                for c in chars.by_ref() {
                    if c.is_ascii_alphabetic() {
                        break;
                    }
                }
            } else {
                out.push(c);
            }
        }
        out
    };
    let time = plain.trim_start().split('T').nth(1)?.split('Z').next()?;
    let mut parts = time.split(':');
    let h: f64 = parts.next()?.parse().ok()?;
    let m: f64 = parts.next()?.parse().ok()?;
    let s: f64 = parts.next()?.parse().ok()?;
    Some(h * 3600.0 + m * 60.0 + s)
}

/// The scopes apart: while a client's request keeps the drain busy, a pull a
/// peer is making of this node ends at the signal, not at the drain's
/// deadline. Its serve walk serves no client.
///
/// The pair of the headline test above: that one's idle drain ends a
/// request's walk as promptly as a background one, so only this one, with the
/// drain held, tells a serve walk mislabelled as a request's apart.
#[tokio::test]
#[ignore = "boots a real three-node cluster; run with --ignored"]
async fn a_peers_pull_ends_at_the_signal_while_a_clients_request_drains() {
    let client = reqwest::Client::new();
    let (a, mut b, c) = three_nodes(&client).await;
    eventually("gossip to form", || all_report(&client, vec![&a, &b, &c], 2)).await;
    let token = a.login(&client).await;
    assert!(
        client
            .post(a.url("/v1/db/shop/collections"))
            .bearer_auth(&token)
            .json(&serde_json::json!({ "name": "orders" }))
            .send()
            .await
            .unwrap()
            .status()
            .is_success()
    );
    let docs: Vec<_> = (0..200).map(|i| serde_json::json!({ "_id": i })).collect();
    assert!(
        client
            .post(a.url("/v1/db/shop/coll/orders/bulk"))
            .bearer_auth(&token)
            .json(&docs)
            .send()
            .await
            .unwrap()
            .status()
            .is_success()
    );
    pulls_settle(&client, &[&a, &b, &c]).await;

    // 200 ms a row on B, and a served window's budget 60 rows with its time
    // lifted out of the way: a pull of a few new entries is a serve walk of
    // a dozen seconds by that row count, not cut short by ADR-194's default
    // two, so it is reliably still open when the signal arrives, and a
    // backup of the store outlasts the drain.
    assert!(
        b.restart_with(&[
            ("KIMMY_TEST_WALK_ROW_MS", "200"),
            ("KIMMY_TEST_SERVE_WALK_ROWS", "60"),
            ("KIMMY_TEST_SERVE_WALK_MS", "600000"),
            ("RUST_LOG", "info,kimmy_cluster::transport=debug"),
        ])
        .success()
    );
    b.wait_ready(&client).await;
    let token = b.login(&client).await;
    let writer = {
        let url = b.url("/v1/db/shop/coll/orders/bulk");
        let token = token.clone();
        tokio::spawn(async move {
            let client = reqwest::Client::new();
            for batch in 0u64.. {
                let docs: Vec<_> = (0..20)
                    .map(|i| serde_json::json!({ "_id": format!("s{batch}-{i}") }))
                    .collect();
                if client.post(&url).bearer_auth(&token).json(&docs).send().await.is_err() {
                    return;
                }
                tokio::time::sleep(Duration::from_millis(300)).await;
            }
        })
    };
    tokio::time::sleep(Duration::from_secs(4)).await;
    let backup = {
        let url = b.url("/v1/admin/backup");
        tokio::spawn(async move { reqwest::Client::new().get(url).bearer_auth(token).send().await })
    };
    tokio::time::sleep(Duration::from_secs(1)).await;
    wait_for_a_serve_walk_in_flight(&b).await;
    b.signal("TERM");
    let status = b.wait_exit(Duration::from_secs(60));
    writer.abort();
    backup.abort();
    let log = b.log();
    assert!(status.success(), "{status:?}\n{log}");
    let signal = log
        .lines()
        .find(|l| l.contains("shutdown signal received"))
        .and_then(logged_at)
        .expect("the signal logged");
    let stopped = log
        .lines()
        .filter(|l| l.contains("stopped serving a peer's pull"))
        .filter_map(logged_at)
        .find(|at| *at >= signal)
        .unwrap_or_else(|| panic!("no pull was being served at the signal:\n{log}"));
    assert!(
        stopped - signal < 3.0,
        "the serve walk ran on {:.1} s into the drain, as a request's would\n{log}",
        stopped - signal
    );
}

/// The finding: on 0.41.0 `kimmy_replication_lag_seconds` reads 0
/// regardless of how far behind a member actually is. Round 0440's sampler
/// found 0 non-zero readings out of 16,021 samples across three members;
/// rounds 0420 and 0430 (0.40.x) saw 80-201 non-zero readings per replica,
/// up to 72-235 s. This is a HIGH regression on the gauge an operator's
/// alert depends on (ADR-046, ADR-122).
///
/// Same shape as `a_quiet_members_write_reaches_its_peers_after_a_large_load_elsewhere`
/// above, because it needs the same thing that test needs: a real, sustained
/// gap between what C has written and what B has pulled, wide enough to
/// scrape mid-flight rather than race a single poll against it. C's serve
/// walk is slowed (`KIMMY_TEST_WALK_ROW_MS`) so a single new write still
/// takes many seconds to reach B, and B's `kimmy_replication_lag_seconds` is
/// polled throughout: it must read non-zero while the write is in flight,
/// and clear once it lands.
#[tokio::test]
#[ignore = "boots a real three-node cluster; run with --ignored"]
async fn kimmy_replication_lag_seconds_reads_non_zero_while_a_member_trails_and_clears_once_it_catches_up()
 {
    const LOAD: usize = 2_200;
    let client = reqwest::Client::new();
    let (a, b, mut c) = three_nodes(&client).await;
    eventually("gossip to form", || all_report(&client, vec![&a, &b, &c], 2)).await;
    let token = a.login(&client).await;
    let created = client
        .post(a.url("/v1/db/shop/collections"))
        .bearer_auth(&token)
        .json(&serde_json::json!({ "name": "orders" }))
        .send()
        .await
        .unwrap();
    assert!(created.status().is_success());
    // C writes once, early, on the collection every member already has: so
    // B witnesses C's origin *before* the probe write below, matching the
    // finding's own shape ("kimmy1 provably trailed kimmy2, an origin it
    // had applied from") rather than a never-seen origin, which reads 0 by
    // design (ADR-122) and would prove nothing about this regression.
    let c_token = c.login(&client).await;
    eventually("the collection to reach C before it writes to it", || {
        let client = client.clone();
        let url = c.url("/v1/db/shop/collections");
        let tok = c_token.clone();
        async move {
            let Ok(res) = client.get(url).bearer_auth(&tok).send().await else {
                return false;
            };
            res.text().await.is_ok_and(|body| body.contains("\"orders\""))
        }
    })
    .await;
    // `lag_behind_ms` reads `now − held.wall_ms`: the age of the newest
    // entry from this origin B has *applied*, not of whatever C writes
    // next (sync.rs). Once "from-c" lands B's held stamp moves to it, but
    // until then this early write is B's held stamp for C's origin, and the
    // real bound the gauge answers to is its age, not "from-c"'s.
    let held_stamp_written = std::time::Instant::now();
    let wrote_early = client
        .post(c.url("/v1/db/shop/coll/orders/docs"))
        .bearer_auth(&c_token)
        .json(&serde_json::json!({ "_id": "from-c-early" }))
        .send()
        .await
        .unwrap();
    assert!(wrote_early.status().is_success(), "{}", wrote_early.text().await.unwrap());
    for batch in 0..LOAD / 550 {
        let docs: Vec<_> =
            (0..550).map(|i| serde_json::json!({ "_id": batch * 550 + i })).collect();
        let bulk = client
            .post(a.url("/v1/db/shop/coll/orders/bulk"))
            .bearer_auth(&token)
            .json(&docs)
            .send()
            .await
            .unwrap();
        assert!(bulk.status().is_success());
    }
    pulls_settle(&client, &[&a, &b, &c]).await;
    let held_early = client
        .get(b.url("/v1/db/shop/coll/orders/docs/from-c-early"))
        .bearer_auth(&token)
        .send()
        .await
        .unwrap();
    assert!(held_early.status().is_success(), "premise: B has already witnessed C's origin");
    let last = format!("/v1/db/shop/coll/orders/docs/{}", LOAD - 1);
    let held = client.get(c.url(&last)).bearer_auth(&token).send().await.unwrap();
    assert!(held.status().is_success(), "premise: C holds the load");

    eventually(
        "the premise: converged, so the gauge already reads 0 before the probe write",
        || {
            let client = client.clone();
            let b = &b;
            async move { b.gauge_f64(&client, "kimmy_replication_lag_seconds").await == Some(0.0) }
        },
    )
    .await;

    // Every walk row on C takes 20 ms from here: a walk over the load is 44 s,
    // wide enough to scrape mid-flight reliably, and a window of 300 rows (6 s)
    // stays inside a pull's 10 s of silence.
    let before = c.restart_with(&[
        ("KIMMY_TEST_WALK_ROW_MS", "20"),
        ("KIMMY_TEST_SERVE_WALK_ROWS", "300"),
        ("KIMMY_TEST_SERVE_WALK_MS", "600000"),
    ]);
    assert!(before.success(), "{before:?}");
    c.wait_ready(&client).await;
    let c_token = c.login(&client).await;
    let wrote = client
        .post(c.url("/v1/db/shop/coll/orders/docs"))
        .bearer_auth(&c_token)
        .json(&serde_json::json!({ "_id": "from-c" }))
        .send()
        .await
        .unwrap();
    assert!(wrote.status().is_success(), "{}", wrote.text().await.unwrap());

    // Poll B's gauge while the write is provably still in flight (B does not
    // yet hold it), and require at least one non-zero reading before it
    // arrives -- the regression this test exists to catch is "always 0",
    // not "sometimes slow to update". Every reading is also checked against
    // the test's own monotonic clock, started just before "from-c-early"
    // was written: `lag_behind_ms` reads `now − held.wall_ms`, the age of
    // B's held stamp for C's origin -- "from-c-early", until "from-c"
    // lands -- so it can never exceed how long it has actually been, real
    // wall time, since that entry was written. A wrapped, overflowed, or
    // otherwise made-up value would trip this, not just a merely-zero one.
    let deadline = std::time::Instant::now() + patience() * 4;
    let mut saw_nonzero = false;
    let mut max_lag_secs = 0.0_f64;
    loop {
        let has_it = client
            .get(b.url("/v1/db/shop/coll/orders/docs/from-c"))
            .bearer_auth(&token)
            .send()
            .await
            .unwrap()
            .status()
            .is_success();
        if has_it {
            break;
        }
        let lag = b.gauge_f64(&client, "kimmy_replication_lag_seconds").await;
        if let Some(lag_secs) = lag {
            if lag_secs > 0.0 {
                saw_nonzero = true;
                max_lag_secs = max_lag_secs.max(lag_secs);
            }
            let real_elapsed_secs = held_stamp_written.elapsed().as_secs_f64();
            assert!(
                lag_secs <= real_elapsed_secs + 1.0,
                "kimmy_replication_lag_seconds read {lag_secs} s, more than the {real_elapsed_secs} \
                 s the test's own clock says have actually passed since B's held stamp \
                 (\"from-c-early\") was written -- lag_behind_ms disagrees with real time"
            );
        }
        assert!(
            std::time::Instant::now() < deadline,
            "C's write never reached B; B's log:\n{}",
            b.log().lines().filter(|l| l.contains("sync round")).collect::<Vec<_>>().join("\n")
        );
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    assert!(
        saw_nonzero,
        "kimmy_replication_lag_seconds never read non-zero while B provably trailed C \
         (held an origin's entry, then a later one from the same origin had not arrived) -- \
         the gauge is stuck at 0 (max observed: {max_lag_secs} s)"
    );

    // And it clears once the write has actually landed -- not stuck non-zero
    // either, which would be the opposite failure.
    eventually("the lag gauge to clear once B holds the write", || {
        let client = client.clone();
        let b = &b;
        async move { b.gauge_f64(&client, "kimmy_replication_lag_seconds").await == Some(0.0) }
    })
    .await;
}

/// ADR-195: a contact that ends a tick's budget while still advancing
/// resumes on the very next tick, not after waiting out the rest of
/// `cluster.sync_interval_secs`.
///
/// `fits_before` (ADR-157) only stops a contact short of the tick's own
/// deadline once the *slowest pull it has already made* would not fit in
/// what is left -- so the wasted idle a reset reclaims is bounded by one
/// pull's own cost, never more. A pull cheap next to the interval (as a
/// fast pull always is on a healthy cluster) makes that idle gap tiny
/// either way, reset or not, and hides the very defect this test exists to
/// catch: it is only visible when one pull costs a large-enough share of
/// the interval that a contact can fit just one of them before its own
/// slowest-pull estimate refuses a second. This test's serve walk is
/// slowed to just over half the interval for exactly that reason.
#[tokio::test]
#[ignore = "boots a real two-node cluster; run with --ignored"]
async fn a_draining_advancing_contact_resumes_at_once_not_after_the_interval() {
    const TOTAL: i64 = 300;
    // Chosen so one pull's serve walk (below) costs just over half of it:
    // a contact fits exactly one such pull, then `fits_before` refuses a
    // second, ending `Budget` with close to half the interval still
    // unused -- unused time a reset reclaims and a full-interval wait
    // would otherwise burn.
    const INTERVAL_SECS: u64 = 5;
    // Every row A's serve walk examines from here costs 80 ms, and the
    // walk itself stops at 2,700 ms of that cost -- just over half of
    // `INTERVAL_SECS` -- so each pull serves roughly 33 rows and a
    // contact fits exactly one of them before the interval's own deadline
    // rules out a second (ADR-157's `fits_before`, judged against the
    // slowest pull already made). TOTAL/33 pulls, one per contact, is
    // enough to cross several tick boundaries.
    const WALK_ROW_MS: u64 = 80;
    const SERVE_WALK_MS: u64 = 2_700;
    let client = reqwest::Client::new();
    let (pa, pb) = (ports::choose(), ports::choose());
    let mut a = Node::spawn_configured(
        "node-a",
        pa,
        &[pb],
        "",
        INTERVAL_SECS,
        "push_notify_enabled = false",
    );
    let b = Node::spawn_configured(
        "node-b",
        pb,
        &[pa],
        "",
        INTERVAL_SECS,
        "push_notify_enabled = false",
    );
    a.wait_ready(&client).await;
    b.wait_ready(&client).await;
    eventually("gossip to form", || all_report(&client, vec![&a, &b], 1)).await;

    let token = a.login(&client).await;
    let created = client
        .post(a.url("/v1/db/shop/collections"))
        .bearer_auth(&token)
        .json(&serde_json::json!({ "name": "orders" }))
        .send()
        .await
        .unwrap();
    assert!(created.status().is_success());
    for batch in 0..TOTAL / 50 {
        let docs: Vec<_> = (0..50).map(|i| serde_json::json!({ "_id": batch * 50 + i })).collect();
        let bulk = client
            .post(a.url("/v1/db/shop/coll/orders/bulk"))
            .bearer_auth(&token)
            .json(&docs)
            .send()
            .await
            .unwrap();
        assert!(bulk.status().is_success());
    }

    let (walk_row_ms, serve_walk_ms) = (WALK_ROW_MS.to_string(), SERVE_WALK_MS.to_string());
    let before = a.restart_with(&[
        ("KIMMY_TEST_WALK_ROW_MS", walk_row_ms.as_str()),
        ("KIMMY_TEST_SERVE_WALK_MS", serve_walk_ms.as_str()),
    ]);
    assert!(before.success(), "{before:?}");
    a.wait_ready(&client).await;

    // "merged from peer" is logged once per CONTACT -- a whole tick's
    // worth of pulls against one peer, not one line per pull -- so only
    // lines seen from here count: the gossip contact that formed the
    // cluster before any of this test's load existed would otherwise
    // show up as a spurious, unrelated first sighting.
    let mut seen = b.log().lines().filter(|l| l.contains("merged from peer")).count();
    // Each sighting keeps its own contact's pull count and whether it
    // advanced (applied, ddl, or a partial window -- the same gate ADR-195
    // resumes on) alongside the Instant it was detected at, timestamped by
    // this test's own clock rather than the log's embedded one: at a 20 ms
    // poll against pulls hundreds of milliseconds apart, the poll
    // granularity cannot hide a gap anywhere near the five-second interval
    // it would take to be mistaken for one.
    let mut sightings: Vec<(std::time::Instant, usize, bool)> = Vec::new();
    let deadline = std::time::Instant::now() + patience() * 8;
    loop {
        let lines: Vec<String> =
            b.log().lines().filter(|l| l.contains("merged from peer")).map(str::to_owned).collect();
        if lines.len() > seen {
            let now = std::time::Instant::now();
            for line in &lines[seen..] {
                // The pretty log format's field names and their "=" are
                // colored separately (`with_ansi` has no terminal to
                // auto-detect against, writing to a file), so "pulls=" is
                // not contiguous text in the raw line without stripping the
                // SGR escapes between them first.
                let plain = strip_ansi(line);
                let pulls = parse_field(&plain, "pulls=").unwrap_or(1);
                let advanced = parse_field(&plain, "applied=").unwrap_or(0) > 0
                    || parse_field(&plain, "ddl=").unwrap_or(0) > 0
                    || parse_field(&plain, "partial=").unwrap_or(0) > 0;
                sightings.push((now, pulls, advanced));
            }
            seen = lines.len();
        }
        let count_res = client
            .post(b.url("/v1/db/shop/coll/orders/count"))
            .bearer_auth(&token)
            .json(&serde_json::json!({ "filter": {} }))
            .send()
            .await;
        let done = if let Ok(res) = count_res {
            let body: serde_json::Value = res.json().await.unwrap_or_default();
            body["count"].as_i64() == Some(TOTAL)
        } else {
            false
        };
        if done {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "the drain never finished; B's log:\n{}",
            b.log()
                .lines()
                .filter(|l| l.contains("merged from peer"))
                .collect::<Vec<_>>()
                .join("\n")
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    assert!(
        sightings.len() >= 3,
        "the drain must take several contacts to prove anything about crossing a tick \
         boundary: only {} sightings",
        sightings.len()
    );
    // A gap between two contacts is the time from the end of one to the
    // end of the next, which includes that next contact's own multi-pull
    // duration -- so a flat threshold cannot tell "waited out the
    // interval" apart from "did its own genuine (slow, by design here)
    // work". Bound it instead by what the next contact's own pull count
    // can explain: a per-pull ceiling generous enough to cover the serve
    // walk's own budget plus the apply and dial/handshake overhead besides,
    // times its pulls, plus a flat slack. This has to sit strictly between
    // the two cases it exists to tell apart: comfortably above a reset
    // resuming at once (one pull's own cost, `SERVE_WALK_MS` plus a small
    // constant overhead) and comfortably below waiting out the rest of
    // `INTERVAL_SECS` first. A gap the contact's own work can't account
    // for means the rest was spent waiting out the interval instead of
    // resuming at once.
    //
    // That bound only holds after a contact that *advanced* -- ADR-195
    // resumes an advancing contact at once, but a contact that found
    // nothing left to pull ends `CaughtUp`, not `Budget`, and legitimately
    // waits out the rest of the interval like any ordinary tick. The
    // drain's very last contact is exactly this: once B has everything, a
    // further contact against A that applies nothing is expected, and its
    // gap from the one before is the interval, not a bug.
    let per_pull_ceiling = Duration::from_millis(SERVE_WALK_MS + 800);
    let preamble_slack = Duration::from_millis(300);
    let mut checked = 0usize;
    for pair in sightings.windows(2) {
        let (t0, _, advanced0) = pair[0];
        let (t1, pulls1, _) = pair[1];
        if !advanced0 {
            continue;
        }
        checked += 1;
        let gap = t1.duration_since(t0);
        let allowed = per_pull_ceiling * pulls1 as u32 + preamble_slack;
        assert!(
            gap <= allowed,
            "a gap of {gap:?} after an advancing contact and before a {pulls1}-pull contact -- \
             allowing {allowed:?} for that contact's own cost -- is longer than its own work \
             explains, so this pull waited out the interval instead of resuming at once"
        );
    }
    assert!(
        checked >= 2,
        "the drain must cross at least two advancing contacts to prove anything about the \
         reset: only {checked} pairs followed an advancing contact"
    );
}

// ---------------------------------------------------------------------------
// The catching-up marker (ADR-202)
// ---------------------------------------------------------------------------

impl Node {
    fn catching_up_file(&self) -> std::path::PathBuf {
        self.dir.path().join("data").join("kimmy.catching-up")
    }

    /// `/readyz`: its status, the `x-kimmy-catching-up` header and the body.
    async fn readyz(
        &self,
        client: &reqwest::Client,
    ) -> Option<(u16, Option<String>, serde_json::Value)> {
        let res = client.get(self.url("/readyz")).send().await.ok()?;
        let status = res.status().as_u16();
        let header =
            res.headers().get("x-kimmy-catching-up").map(|v| v.to_str().unwrap().to_string());
        Some((status, header, res.json().await.unwrap_or(serde_json::Value::Null)))
    }

    /// Ready, with no marker: cleared, not merely serving as `unknown`.
    async fn cleared(&self, client: &reqwest::Client) -> bool {
        matches!(self.readyz(client).await, Some((200, None, body)) if body.get("catching_up").is_none())
            && !self.catching_up_file().exists()
    }

    /// Serving as `unknown`: the wait ran out with the marker still set.
    async fn unknown(&self, client: &reqwest::Client) -> bool {
        matches!(self.readyz(client).await, Some((200, Some(h), _)) if h == "unknown")
            && self.catching_up_file().exists()
    }
}

/// A whole cluster starting from nothing: every member is fresh, every member
/// has a root user and registers itself in the topology (both stamp the
/// member's own origin before its first contact), and every member clears, by the
/// mutual clear, within a few ticks. Nobody waits out the bound, nobody stays
/// `unknown`, and expiry runs once the marker is gone.
#[tokio::test]
#[ignore = "boots a real three-node cluster; run with --ignored"]
async fn an_all_fresh_cluster_clears_and_then_expires() {
    let client = reqwest::Client::new();
    let (a, b, c) = three_nodes(&client).await;
    for node in [&a, &b, &c] {
        eventually("the member to clear its marker", || node.cleared(&client)).await;
        assert_eq!(
            node.gauge(&client, "kimmy_catching_up{reason=\"none\"}").await,
            Some(1),
            "{}: {}",
            node.name,
            node.log()
        );
        assert!(
            node.log().contains("the catching-up marker was cleared"),
            "{}: {}",
            node.name,
            node.log()
        );
        assert!(!node.log().contains("catching up for longer than"), "no member waited the bound");
    }
    let token = a.login(&client).await;
    client
        .post(a.url("/v1/db/shop/collections"))
        .bearer_auth(&token)
        .json(&serde_json::json!({ "name": "sessions" }))
        .send()
        .await
        .unwrap();
    let created = client
        .post(a.url("/v1/db/shop/coll/sessions/indexes"))
        .bearer_auth(&token)
        .json(&serde_json::json!({
            "name": "ttl_seen",
            "fields": [{ "path": "seen" }],
            "expireAfterSeconds": 1,
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(created.status(), 200);
    client
        .post(a.url("/v1/db/shop/coll/sessions/docs"))
        .bearer_auth(&token)
        .json(&serde_json::json!({ "_id": 1, "seen": { "$date": 0 } }))
        .send()
        .await
        .unwrap();
    eventually("the expired document to disappear", || {
        let (client, url, token) =
            (client.clone(), a.url("/v1/db/shop/coll/sessions/docs/1"), token.clone());
        async move { client.get(url).bearer_auth(&token).send().await.unwrap().status() == 404 }
    })
    .await;
}

/// Two fresh members whose seed list names a third that never starts, with
/// `cluster.expected_members = 3`: neither can clear against the other, because
/// the number of members they have reached plus themselves is 2. Past the wait
/// each serves as `unknown` with the marker set and expiry off; the WARN says so;
/// deleting the file on both brings expiry back with no restart.
#[tokio::test]
#[ignore = "boots real nodes; run with --ignored"]
async fn two_fresh_members_expecting_three_hold_and_the_operator_clears_them() {
    let client = reqwest::Client::new();
    let (pa, pb, gone) = (ports::choose(), ports::choose(), ports::choose());
    let extra = "catch_up_wait_secs = 3\nexpected_members = 3";
    let a = Node::spawn_configured("node-a", pa, &[pb, gone], "", 1, extra);
    let b = Node::spawn_configured("node-b", pb, &[pa, gone], "", 1, extra);
    eventually("both to serve as unknown", || async {
        a.unknown(&client).await && b.unknown(&client).await
    })
    .await;
    for node in [&a, &b] {
        assert_eq!(node.gauge(&client, "kimmy_catching_up{reason=\"unknown\"}").await, Some(1));
        // Said by the tick after the bound runs out, not by the request that sees it.
        eventually("the WARN that the marker is still set", || async {
            node.log().contains("catching up for longer than")
        })
        .await;
        assert!(node.catching_up_file().exists());
    }

    // Serving, but expiry is off: the collection is unowned for want of a member
    // not catching up, and the due document stays.
    let token = a.login(&client).await;
    client
        .post(a.url("/v1/db/shop/collections"))
        .bearer_auth(&token)
        .json(&serde_json::json!({ "name": "sessions" }))
        .send()
        .await
        .unwrap();
    client
        .post(a.url("/v1/db/shop/coll/sessions/indexes"))
        .bearer_auth(&token)
        .json(&serde_json::json!({
            "name": "ttl_seen",
            "fields": [{ "path": "seen" }],
            "expireAfterSeconds": 1,
        }))
        .send()
        .await
        .unwrap();
    client
        .post(a.url("/v1/db/shop/coll/sessions/docs"))
        .bearer_auth(&token)
        .json(&serde_json::json!({ "_id": 1, "seen": { "$date": 0 } }))
        .send()
        .await
        .unwrap();
    eventually("the collection to read as waiting on a member that is not catching up", || {
        let (client, a) = (client.clone(), &a);
        async move {
            a.gauge(&client, "kimmy_ttl_collections{state=\"unowned_catching_up\"}").await
                == Some(1)
        }
    })
    .await;
    tokio::time::sleep(Duration::from_secs(4)).await;
    let doc = client
        .get(a.url("/v1/db/shop/coll/sessions/docs/1"))
        .bearer_auth(&token)
        .send()
        .await
        .unwrap();
    assert_eq!(doc.status(), 200, "expiry is off while the marker is set");

    // The operator's clear, live, on both.
    std::fs::remove_file(a.catching_up_file()).unwrap();
    std::fs::remove_file(b.catching_up_file()).unwrap();
    eventually("both to clear", || async { a.cleared(&client).await && b.cleared(&client).await })
        .await;
    eventually("the expired document to go once expiry is back", || {
        let (client, url, token) =
            (client.clone(), a.url("/v1/db/shop/coll/sessions/docs/1"), token.clone());
        async move { client.get(url).bearer_auth(&token).send().await.unwrap().status() == 404 }
    })
    .await;
}

/// The same two members, with the third arriving: it is fresh too, the three
/// have now all been reached, and all three clear.
#[tokio::test]
#[ignore = "boots real nodes; run with --ignored"]
async fn the_third_member_arriving_clears_the_two_that_expected_it() {
    let client = reqwest::Client::new();
    let (pa, pb, pc) = (ports::choose(), ports::choose(), ports::choose());
    let extra = "catch_up_wait_secs = 3\nexpected_members = 3";
    let a = Node::spawn_configured("node-a", pa, &[pb, pc], "", 1, extra);
    let b = Node::spawn_configured("node-b", pb, &[pa, pc], "", 1, extra);
    eventually("both to serve as unknown", || async {
        a.unknown(&client).await && b.unknown(&client).await
    })
    .await;
    let c = Node::spawn_configured("node-c", pc, &[pa, pb], "", 1, extra);
    for node in [&a, &b, &c] {
        eventually("the member to clear", || node.cleared(&client)).await;
    }
}

/// The twin of the test above with `expected_members` unset: nothing tells the
/// two that a third exists, and it was never seen, so they clear against each
/// other. This is the documented cost of trusting discovery, made a test so it is
/// a decision on record.
#[tokio::test]
#[ignore = "boots real nodes; run with --ignored"]
async fn without_expected_members_two_fresh_members_clear_against_each_other() {
    let client = reqwest::Client::new();
    let (pa, pb, gone) = (ports::choose(), ports::choose(), ports::choose());
    let a = Node::spawn_configured("node-a", pa, &[pb, gone], "", 1, "");
    let b = Node::spawn_configured("node-b", pb, &[pa, gone], "", 1, "");
    for node in [&a, &b] {
        eventually("the member to clear against its neighbour", || node.cleared(&client)).await;
    }
}

/// A member restored from a backup that lacks writes it made afterwards: it is
/// marked `restored` by the restore, its first contact with a peer reads back the
/// writes it made and no longer holds (the peers hold them and no ordinary pull
/// would serve them), and it clears once it holds what its peers hold. The whole
/// path through real processes: the backup, the stop, the restore command, the
/// start, and the replay.
#[tokio::test]
#[ignore = "boots a real three-node cluster; run with --ignored"]
async fn a_member_restored_from_a_backup_reads_back_the_writes_it_made_after_it() {
    restore_and_read_back(false).await;
}

/// The same restore, but the restored member cannot dial either peer
/// (`KIMMY_TEST_REFUSE_DIAL` names the one peer that holds the lost writes; the other is down), as behind a filter that
/// drops what it opens and lets in what the peers open. Its only road to the writes
/// it lost is the peers' own contacts, which serve the replay (ADR-212's addendum).
/// The switch is armed before the first tick, and the counters assert the way: pages
/// applied inbound, none outbound.
#[tokio::test]
#[ignore = "boots a real three-node cluster; run with --ignored"]
async fn a_restored_member_that_cannot_dial_reads_its_writes_back_over_its_peers_contacts() {
    restore_and_read_back(true).await;
}

/// `kimmy_replay_total{via,result}` on a member.
async fn replay_count(client: &reqwest::Client, node: &Node, via: &str, result: &str) -> u64 {
    let series = format!("kimmy_replay_total{{via=\"{via}\",result=\"{result}\"}} ");
    let body = client.get(node.url("/metrics")).send().await.unwrap().text().await.unwrap();
    body.lines()
        .find_map(|line| line.strip_prefix(&series))
        .and_then(|n| n.trim().parse().ok())
        .expect("the replay series is always rendered")
}

/// Restore member A from a backup that lacks its later writes, start it (refusing
/// to dial its peers when `refuse_dial`), and check it reads them all back and
/// clears.
async fn restore_and_read_back(refuse_dial: bool) {
    let client = reqwest::Client::new();
    let (mut a, mut b, mut c) = three_nodes(&client).await;
    eventually("gossip to form", || all_report(&client, vec![&a, &b, &c], 2)).await;
    let token = a.login(&client).await;
    client
        .post(a.url("/v1/db/shop/collections"))
        .bearer_auth(&token)
        .json(&serde_json::json!({ "name": "orders" }))
        .send()
        .await
        .unwrap();
    let insert = |id: i64| {
        let (client, url, token) =
            (client.clone(), a.url("/v1/db/shop/coll/orders/docs"), token.clone());
        async move {
            let res = client
                .post(url)
                .bearer_auth(token)
                .json(&serde_json::json!({ "_id": id }))
                .send()
                .await
                .unwrap();
            assert_eq!(res.status(), 200);
        }
    };
    for id in 1..=3 {
        insert(id).await;
    }

    // The backup, then writes it will not have.
    let backup = client.get(a.url("/v1/admin/backup")).bearer_auth(&token).send().await.unwrap();
    assert_eq!(backup.status(), 200);
    let backup_path = a.dir.path().join("backup.bin");
    std::fs::write(&backup_path, backup.bytes().await.unwrap()).unwrap();
    // With the dial refused, one peer is down for the later writes and returns knowing nothing of them, so the one that
    // is up and holds them is the one the member cannot dial.
    if refuse_dial {
        b.signal("TERM");
        b.wait_exit(Duration::from_secs(60));
    }
    for id in 4..=8 {
        insert(id).await;
    }
    // Held by a peer before the member is lost.
    let holders = if refuse_dial { vec![&c] } else { vec![&b, &c] };
    for node in holders {
        let token = node.login(&client).await;
        eventually("a peer to hold the later writes", || {
            let (client, url, token) =
                (client.clone(), node.url("/v1/db/shop/coll/orders/docs/8"), token.clone());
            async move { client.get(url).bearer_auth(&token).send().await.unwrap().status() == 200 }
        })
        .await;
    }

    // The down peer returns, unable to dial the one that holds the writes, so it
    // stays as ignorant as it was and the member can reach it but learns nothing there.
    if refuse_dial {
        // The returning peer dials neither the holder nor the member (still running),
        // and the holder does not dial it, so nothing reaches it (a push would).
        let b_refuses = format!("127.0.0.1:{},127.0.0.1:{}", c.cluster, a.cluster);
        b.restart_with(&[("KIMMY_TEST_REFUSE_DIAL", &b_refuses)]);
        c.restart_with(&[("KIMMY_TEST_REFUSE_DIAL", &format!("127.0.0.1:{}", b.cluster))]);
        b.wait_ready(&client).await;
        c.wait_ready(&client).await;
    }

    // The member is stopped, its data replaced by the restore, and started again.
    a.signal("TERM");
    a.wait_exit(Duration::from_secs(60));
    std::fs::remove_dir_all(a.dir.path().join("data")).unwrap();
    let restored = Command::new(env!("CARGO_BIN_EXE_kimmyd"))
        .arg("--config")
        .arg(a.dir.path().join("kimmy.toml"))
        .arg("restore")
        .arg("--from")
        .arg(&backup_path)
        .env("KIMMY_ROOT_PASSWORD", ROOT_PASSWORD)
        .output()
        .expect("running kimmyd restore");
    assert!(restored.status.success(), "{}", String::from_utf8_lossy(&restored.stderr));
    let refused = format!("127.0.0.1:{}", c.cluster);
    if refuse_dial {
        a.restart_with(&[("KIMMY_TEST_REFUSE_DIAL", &refused)]);
    } else {
        a.restart_with(&[]);
    }
    a.wait_ready(&client).await;

    // It reads back what it made and lost, and says so.
    let token = a.login(&client).await;
    for id in 1..=8 {
        eventually("the restored member to hold every write", || {
            let (client, url, token) = (
                client.clone(),
                a.url(&format!("/v1/db/shop/coll/orders/docs/{id}")),
                token.clone(),
            );
            async move { client.get(url).bearer_auth(&token).send().await.unwrap().status() == 200 }
        })
        .await;
    }
    eventually("the marker to clear", || a.cleared(&client)).await;
    assert!(
        a.log().contains("the peer holds writes this member made and no longer holds"),
        "the replay says what it found: {}",
        a.log()
    );
    if refuse_dial {
        assert!(
            replay_count(&client, &a, "inbound", "applied").await > 0,
            "the replay came over the peers' contact"
        );
        assert_eq!(
            replay_count(&client, &a, "outbound", "applied").await,
            0,
            "this member dialled nobody that held its writes"
        );
    }
}

/// Pulls the integer value out of a `key=123` field in a log line, such as
/// `pulls=12` in a "merged from peer" line.
fn parse_field(line: &str, key: &str) -> Option<usize> {
    let after = line.split_once(key)?.1;
    let digits: String = after.chars().take_while(|c| c.is_ascii_digit()).collect();
    digits.parse().ok()
}

/// Drops ANSI SGR escapes (`\x1b[...m`), such as the pretty log format's
/// per-token coloring, leaving the plain text a field parser like
/// [`parse_field`] can split on.
fn strip_ansi(line: &str) -> String {
    let mut out = String::with_capacity(line.len());
    let mut chars = line.chars();
    while let Some(c) = chars.next() {
        if c == '\u{1b}' {
            for nc in chars.by_ref() {
                if nc == 'm' {
                    break;
                }
            }
            continue;
        }
        out.push(c);
    }
    out
}

// ---------------------------------------------------------------------------
// A collection's validator across members (ADR-257)
// ---------------------------------------------------------------------------

fn validator_schema() -> serde_json::Value {
    serde_json::json!({ "$jsonSchema": {
        "bsonType": "object",
        "required": ["qty"],
        "properties": { "qty": { "bsonType": "number", "minimum": 0 } },
    }})
}

/// The `validator` the member reports for `shop.<coll>`: `Some(null)` when the collection
/// has none, `None` while the member does not hold the collection.
async fn validator_on(
    client: &reqwest::Client,
    node: &Node,
    token: &str,
    coll: &str,
) -> Option<serde_json::Value> {
    let res = client
        .get(node.url(&format!("/v1/db/shop/coll/{coll}/describe")))
        .bearer_auth(token)
        .send()
        .await
        .ok()?;
    if res.status() != 200 {
        return None;
    }
    let body: serde_json::Value = res.json().await.ok()?;
    Some(body["validator"].clone())
}

/// Insert `doc` into `shop.<coll>` on `node`, answering the status.
async fn insert_status(
    client: &reqwest::Client,
    node: &Node,
    token: &str,
    coll: &str,
    doc: serde_json::Value,
) -> u16 {
    client
        .post(node.url(&format!("/v1/db/shop/coll/{coll}/docs")))
        .bearer_auth(token)
        .json(&doc)
        .send()
        .await
        .unwrap()
        .status()
        .as_u16()
}

/// The `_id`s the member's validator report lists for `shop.<coll>`.
async fn reported_ids(
    client: &reqwest::Client,
    node: &Node,
    token: &str,
    coll: &str,
) -> Vec<serde_json::Value> {
    let res = client
        .get(node.url(&format!("/v1/db/shop/coll/{coll}/validator/violations")))
        .bearer_auth(token)
        .send()
        .await
        .unwrap();
    let body: serde_json::Value = res.json().await.unwrap_or_default();
    body["violations"]
        .as_array()
        .map(|rows| rows.iter().map(|row| row["_id"].clone()).collect())
        .unwrap_or_default()
}

async fn create_collection_on(
    client: &reqwest::Client,
    node: &Node,
    token: &str,
    body: serde_json::Value,
) {
    let res = client
        .post(node.url("/v1/db/shop/collections"))
        .bearer_auth(token)
        .json(&body)
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), 200, "{:?}", res.text().await);
}

/// A validator set on one member reaches the others, which refuse what it forbids, and its
/// removal reaches them too.
#[tokio::test]
#[ignore = "boots a real three-node cluster; run with --ignored"]
async fn a_validator_set_on_one_member_is_enforced_by_the_others_and_its_removal_follows() {
    let client = reqwest::Client::new();
    let (a, b, c) = three_nodes(&client).await;
    eventually("gossip to form", || all_report(&client, vec![&a, &b, &c], 2)).await;
    let (a_token, b_token, c_token) =
        (a.login(&client).await, b.login(&client).await, c.login(&client).await);
    create_collection_on(&client, &a, &a_token, serde_json::json!({ "name": "items" })).await;
    for (node, token) in [(&b, &b_token), (&c, &c_token)] {
        eventually("the collection to reach the member", || {
            let (client, node, token) = (&client, node, token);
            async move { validator_on(client, node, token, "items").await.is_some() }
        })
        .await;
    }

    let set = client
        .put(a.url("/v1/db/shop/coll/items/validator"))
        .bearer_auth(&a_token)
        .json(&serde_json::json!({ "validator": validator_schema() }))
        .send()
        .await
        .unwrap();
    assert_eq!(set.status(), 200, "{:?}", set.text().await);
    for (node, token) in [(&b, &b_token), (&c, &c_token)] {
        eventually("the validator to reach the member", || {
            let (client, node, token) = (&client, node, token);
            async move {
                validator_on(client, node, token, "items").await == Some(validator_schema())
            }
        })
        .await;
    }
    // B refuses what the validator forbids, and takes what it allows.
    let bad =
        insert_status(&client, &b, &b_token, "items", serde_json::json!({ "_id": 1, "qty": -1 }))
            .await;
    assert_eq!(bad, 422);
    let good =
        insert_status(&client, &b, &b_token, "items", serde_json::json!({ "_id": 2, "qty": 1 }))
            .await;
    assert_eq!(good, 200);

    // Removing it replicates: the members stop refusing.
    let removed = client
        .delete(a.url("/v1/db/shop/coll/items/validator"))
        .bearer_auth(&a_token)
        .send()
        .await
        .unwrap();
    assert_eq!(removed.status(), 200, "{:?}", removed.text().await);
    for (node, token) in [(&b, &b_token), (&c, &c_token)] {
        eventually("the removal to reach the member", || {
            let (client, node, token) = (&client, node, token);
            async move {
                validator_on(client, node, token, "items").await == Some(serde_json::Value::Null)
            }
        })
        .await;
    }
    let now_ok =
        insert_status(&client, &c, &c_token, "items", serde_json::json!({ "_id": 3, "qty": -1 }))
            .await;
    assert_eq!(now_ok, 200);
}

/// A collection created with a validator reaches the other members with it: the first
/// time a member holds the collection at all, it holds the validator (the creation is one
/// entry, applied in one transaction), and it refuses what the validator forbids.
#[tokio::test]
#[ignore = "boots a real three-node cluster; run with --ignored"]
async fn a_collection_created_with_a_validator_never_reaches_a_member_without_it() {
    let client = reqwest::Client::new();
    let (a, b, c) = three_nodes(&client).await;
    eventually("gossip to form", || all_report(&client, vec![&a, &b, &c], 2)).await;
    let (a_token, b_token, c_token) =
        (a.login(&client).await, b.login(&client).await, c.login(&client).await);
    create_collection_on(
        &client,
        &a,
        &a_token,
        serde_json::json!({ "name": "items", "validator": validator_schema() }),
    )
    .await;
    for (node, token) in [(&b, &b_token), (&c, &c_token)] {
        // Polled quickly until the member holds the collection; the first answer that is
        // not "not here yet" is the one that must carry the validator.
        let mut first = None;
        for _ in 0..600 {
            if let Some(held) = validator_on(&client, node, token, "items").await {
                first = Some(held);
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(25)).await;
        }
        assert_eq!(
            first,
            Some(validator_schema()),
            "the member held the collection, and not the validator it was created with"
        );
    }
    let bad =
        insert_status(&client, &b, &b_token, "items", serde_json::json!({ "_id": 1, "qty": -1 }))
            .await;
    assert_eq!(bad, 422);
    let good =
        insert_status(&client, &c, &c_token, "items", serde_json::json!({ "_id": 2, "qty": 1 }))
            .await;
    assert_eq!(good, 200);
}

/// A member that accepted a write before the validator reached it keeps the document, it
/// replicates to the members that refuse the same write from a client, and every member's
/// report lists it.
#[tokio::test]
#[ignore = "boots a real three-node cluster; run with --ignored"]
async fn a_document_accepted_before_the_validator_arrived_is_kept_everywhere_and_reported() {
    let client = reqwest::Client::new();
    let (mut a, mut b, mut c) = three_nodes(&client).await;
    eventually("gossip to form", || all_report(&client, vec![&a, &b, &c], 2)).await;
    let a_token = a.login(&client).await;
    create_collection_on(&client, &a, &a_token, serde_json::json!({ "name": "items" })).await;
    for node in [&b, &c] {
        let token = node.login(&client).await;
        eventually("the collection to reach the member", || {
            let (client, node, token) = (&client, node, &token);
            async move { validator_on(client, node, token, "items").await.is_some() }
        })
        .await;
    }

    // C is cut off: it dials nobody, and nobody dials it.
    let addr = |n: &Node| format!("127.0.0.1:{}", n.cluster);
    c.restart_with(&[("KIMMY_TEST_REFUSE_DIAL", &format!("{},{}", addr(&a), addr(&b)))]);
    a.restart_with(&[("KIMMY_TEST_REFUSE_DIAL", &addr(&c))]);
    b.restart_with(&[("KIMMY_TEST_REFUSE_DIAL", &addr(&c))]);
    for node in [&a, &b, &c] {
        node.wait_ready(&client).await;
    }
    let (a_token, b_token, c_token) =
        (a.login(&client).await, b.login(&client).await, c.login(&client).await);

    let set = client
        .put(a.url("/v1/db/shop/coll/items/validator"))
        .bearer_auth(&a_token)
        .json(&serde_json::json!({ "validator": validator_schema() }))
        .send()
        .await
        .unwrap();
    assert_eq!(set.status(), 200, "{:?}", set.text().await);
    eventually("the validator to reach B", || {
        let (client, b, token) = (&client, &b, &b_token);
        async move { validator_on(client, b, token, "items").await == Some(validator_schema()) }
    })
    .await;
    assert_eq!(validator_on(&client, &c, &c_token, "items").await, Some(serde_json::Value::Null));

    // The same document: refused where the validator is, accepted where it has not arrived.
    let bad = serde_json::json!({ "_id": 7, "qty": -1 });
    assert_eq!(insert_status(&client, &a, &a_token, "items", bad.clone()).await, 422);
    assert_eq!(insert_status(&client, &b, &b_token, "items", bad.clone()).await, 422);
    assert_eq!(insert_status(&client, &c, &c_token, "items", bad).await, 200);

    // C rejoins: A and B store its document without judging it, and C takes the validator.
    for node in [&mut a, &mut b, &mut c] {
        node.restart_with(&[]);
    }
    for node in [&a, &b, &c] {
        node.wait_ready(&client).await;
    }
    let (a_token, b_token, c_token) =
        (a.login(&client).await, b.login(&client).await, c.login(&client).await);
    eventually("C to take the validator", || {
        let (client, c, token) = (&client, &c, &c_token);
        async move { validator_on(client, c, token, "items").await == Some(validator_schema()) }
    })
    .await;
    for (node, token) in [(&a, &a_token), (&b, &b_token), (&c, &c_token)] {
        eventually("the document to be held and reported by the member", || {
            let (client, node, token) = (&client, node, token);
            async move { reported_ids(client, node, token, "items").await == vec![serde_json::json!(7)] }
        })
        .await;
    }
    // And C now refuses what it accepted before.
    let again =
        insert_status(&client, &c, &c_token, "items", serde_json::json!({ "_id": 8, "qty": -1 }))
            .await;
    assert_eq!(again, 422);
}

/// A member that was down while a validator was set, on a collection it had never seen, and
/// while another was removed, catches up by snapshot and ends with the first and without the
/// second ("removed at s").
#[tokio::test]
#[ignore = "boots a real three-node cluster; run with --ignored"]
async fn a_snapshot_carries_a_validator_and_its_removal_to_a_member_that_was_down() {
    let client = reqwest::Client::new();
    // A short oplog window, so that the history is gone by the time the member returns.
    let (mut a, mut b, mut c) = three_nodes_with(
        &client,
        "oplog_retention_secs = 8\ntombstone_retention_secs = 600\ngc_interval_secs = 2",
    )
    .await;
    eventually("gossip to form", || all_report(&client, vec![&a, &b, &c], 2)).await;
    let a_token = a.login(&client).await;
    create_collection_on(
        &client,
        &a,
        &a_token,
        serde_json::json!({ "name": "items", "validator": validator_schema() }),
    )
    .await;
    let c_token = c.login(&client).await;
    eventually("C to hold the validator", || {
        let (client, c, token) = (&client, &c, &c_token);
        async move { validator_on(client, c, token, "items").await == Some(validator_schema()) }
    })
    .await;

    // C is cut off while A removes that validator and creates a collection with another.
    let addr = |n: &Node| format!("127.0.0.1:{}", n.cluster);
    c.restart_with(&[("KIMMY_TEST_REFUSE_DIAL", &format!("{},{}", addr(&a), addr(&b)))]);
    a.restart_with(&[("KIMMY_TEST_REFUSE_DIAL", &addr(&c))]);
    b.restart_with(&[("KIMMY_TEST_REFUSE_DIAL", &addr(&c))]);
    for node in [&a, &b, &c] {
        node.wait_ready(&client).await;
    }
    let a_token = a.login(&client).await;
    let removed = client
        .delete(a.url("/v1/db/shop/coll/items/validator"))
        .bearer_auth(&a_token)
        .send()
        .await
        .unwrap();
    assert_eq!(removed.status(), 200, "{:?}", removed.text().await);
    create_collection_on(
        &client,
        &a,
        &a_token,
        serde_json::json!({ "name": "fresh", "validator": validator_schema(), "validationAction": "error" }),
    )
    .await;

    // Long enough for A's and B's oplogs to drop all of it.
    tokio::time::sleep(Duration::from_secs(14)).await;
    for node in [&mut a, &mut b, &mut c] {
        node.restart_with(&[]);
    }
    for node in [&a, &b, &c] {
        node.wait_ready(&client).await;
    }
    let c_token = c.login(&client).await;
    eventually("C to hold the second collection's validator", || {
        let (client, c, token) = (&client, &c, &c_token);
        async move { validator_on(client, c, token, "fresh").await == Some(validator_schema()) }
    })
    .await;
    eventually("C to drop the validator that was removed while it was down", || {
        let (client, c, token) = (&client, &c, &c_token);
        async move {
            validator_on(client, c, token, "items").await == Some(serde_json::Value::Null)
        }
    })
    .await;
    let log =
        c.log() + &std::fs::read_to_string(c.dir.path().join("stderr.log")).unwrap_or_default();
    assert!(
        log.contains("falling back to a snapshot"),
        "C caught up by the oplog, not by snapshot:\n{log}"
    );
    let bad = serde_json::json!({ "_id": 1, "qty": -1 });
    assert_eq!(insert_status(&client, &c, &c_token, "fresh", bad.clone()).await, 422);
    assert_eq!(insert_status(&client, &c, &c_token, "items", bad).await, 200);
}

// ---------------------------------------------------------------------------
// The divergence repair, on real processes (repair design sections 15 and 6)
// ---------------------------------------------------------------------------
//
// These need a member that loses one replicated entry, which only the `lab-hooks` build of
// `kimmyd` can do (`KIMMY_TEST_DROP_APPLY`, absent from every shipped build: the release check is
// `strings kimmyd | grep -c DROP_APPLY` reading 0). They are compiled only with that feature, so
// the default harness run does not see them, and CI runs them as a step of their own:
//
// ```text
// cargo test -p kimmyd --features lab-hooks --test cluster -- --ignored --test-threads=1 lab_hook_
// ```

/// Everything the three repair cases share: three members, B restarted with the hook set,
/// the collection and its first documents written through A.
#[cfg(feature = "lab-hooks")]
async fn lab_hook_cluster(client: &reqwest::Client, hook: &str) -> (Node, Node, Node, String) {
    let (a, mut b, c) = three_nodes(client).await;
    eventually("gossip to form", || all_report(client, vec![&a, &b, &c], 2)).await;
    // The restart must set the variable deliberately: a restart that keeps it re-arms it.
    b.restart_with(&[("KIMMY_TEST_DROP_APPLY", hook)]);
    b.wait_ready(client).await;
    eventually("gossip to re-form", || all_report(client, vec![&a, &b, &c], 2)).await;
    let token = a.login(client).await;
    (a, b, c, token)
}

#[cfg(feature = "lab-hooks")]
async fn lab_hook_scrape(client: &reqwest::Client, node: &Node, series: &str) -> u64 {
    node.gauge(client, series).await.unwrap_or(0)
}

/// A document B holds as a number, or `None` while it does not hold it.
#[cfg(feature = "lab-hooks")]
async fn lab_hook_version(
    client: &reqwest::Client,
    node: &Node,
    token: &str,
    coll: &str,
    id: i64,
) -> Option<i64> {
    let res = client
        .get(node.url(&format!("/v1/db/shop/coll/{coll}/docs/{id}")))
        .bearer_auth(token)
        .send()
        .await
        .ok()?;
    if res.status() != 200 {
        return None;
    }
    let body: serde_json::Value = res.json().await.ok()?;
    body["v"].as_i64().or_else(|| body["document"]["v"].as_i64())
}

/// B loses the replicated update of a document it holds: the counts agree, the cut digest finds
/// it, and the document repair applies the newer row. Judged effective at the next compared
/// digest, and the finding clears on every member.
#[cfg(feature = "lab-hooks")]
#[tokio::test]
#[ignore = "boots a real three-node cluster; run with --ignored"]
async fn lab_hook_a_lost_update_is_repaired_by_the_document_repair() {
    let client = reqwest::Client::new();
    // The third document entry applied to shop.lost on B: two inserts, then the replace.
    let (a, b, c, token) = lab_hook_cluster(&client, "shop.lost:3").await;
    client
        .post(a.url("/v1/db/shop/collections"))
        .bearer_auth(&token)
        .json(&serde_json::json!({ "name": "lost" }))
        .send()
        .await
        .unwrap();
    for id in [1, 2] {
        client
            .post(a.url("/v1/db/shop/coll/lost/docs"))
            .bearer_auth(&token)
            .json(&serde_json::json!({ "_id": id, "v": 0 }))
            .send()
            .await
            .unwrap();
    }
    let b_token = b.login(&client).await;
    eventually("both documents to reach B", || {
        let (client, b, b_token) = (&client, &b, &b_token);
        async move {
            lab_hook_version(client, b, b_token, "lost", 1).await.is_some()
                && lab_hook_version(client, b, b_token, "lost", 2).await.is_some()
        }
    })
    .await;
    tokio::time::sleep(Duration::from_millis(50)).await;
    let put = client
        .put(a.url("/v1/db/shop/coll/lost/docs/1"))
        .bearer_auth(&token)
        .json(&serde_json::json!({ "v": 1 }))
        .send()
        .await
        .unwrap();
    assert_eq!(put.status(), 200, "{:?}", put.text().await);
    eventually("the hook to lose the update on B", || {
        let b = &b;
        async move { b.log().contains("KIMMY_TEST_DROP_APPLY: lost a replicated entry") }
    })
    .await;

    // The repair brings the update to B, and B's loop judged it effective.
    let c_token = c.login(&client).await;
    eventually("B to hold the update", || {
        let (client, b, b_token) = (&client, &b, &b_token);
        async move { lab_hook_version(client, b, b_token, "lost", 1).await == Some(1) }
    })
    .await;
    assert_eq!(lab_hook_version(&client, &c, &c_token, "lost", 1).await, Some(1));
    eventually("the repair to be judged effective and the finding to clear", || {
        let (client, b) = (&client, &b);
        async move {
            lab_hook_scrape(
                client,
                b,
                "kimmy_sync_digest_repair_judgements_total{result=\"effective\"}",
            )
            .await
                >= 1
                && b.gauge(client, "kimmy_sync_digest_divergent_collections").await == Some(0)
        }
    })
    .await;
    assert!(
        lab_hook_scrape(&client, &b, "kimmy_sync_digest_repairs_total{outcome=\"applied\"}").await
            >= 1
    );
    assert_eq!(b.gauge(&client, "kimmy_sync_divergence_repair_enabled").await, Some(1));
    // And A and C, which saw the finding against B and cannot repair B's side, stop reporting it
    // at their next compared digest.
    eventually("A and C to stop reporting the finding", || {
        let (client, a, c) = (&client, &a, &c);
        async move {
            a.gauge(client, "kimmy_sync_digest_divergent_collections").await == Some(0)
                && c.gauge(client, "kimmy_sync_digest_divergent_collections").await == Some(0)
        }
    })
    .await;
}

/// B loses the creation of a plain index: the definition digest finds it and the definition
/// repair builds it, once, from the first page of A's snapshot.
#[cfg(feature = "lab-hooks")]
#[tokio::test]
#[ignore = "boots a real three-node cluster; run with --ignored"]
async fn lab_hook_a_lost_plain_index_is_built_by_the_definition_repair() {
    let client = reqwest::Client::new();
    let (a, b, _c, token) = lab_hook_cluster(&client, "shop.idx:1:create_index").await;
    client
        .post(a.url("/v1/db/shop/collections"))
        .bearer_auth(&token)
        .json(&serde_json::json!({ "name": "idx" }))
        .send()
        .await
        .unwrap();
    client
        .post(a.url("/v1/db/shop/coll/idx/docs"))
        .bearer_auth(&token)
        .json(&serde_json::json!({ "_id": 1, "v": 3 }))
        .send()
        .await
        .unwrap();
    eventually("B to hold the collection", || {
        let (client, b) = (&client, &b);
        async move {
            let token = b.login(client).await;
            lab_hook_version(client, b, &token, "idx", 1).await.is_some()
        }
    })
    .await;
    tokio::time::sleep(Duration::from_millis(50)).await;
    let created = client
        .post(a.url("/v1/db/shop/coll/idx/indexes"))
        .bearer_auth(&token)
        .json(&serde_json::json!({ "name": "by_v", "fields": [{ "path": "v" }] }))
        .send()
        .await
        .unwrap();
    assert!(created.status().is_success(), "{:?}", created.text().await);
    eventually("the hook to lose the index on B", || {
        let b = &b;
        async move { b.log().contains("KIMMY_TEST_DROP_APPLY: lost a replicated entry") }
    })
    .await;
    let b_token = b.login(&client).await;
    eventually("B to build the index", || {
        let (client, b, b_token) = (&client, &b, &b_token);
        async move {
            let Ok(res) =
                client.get(b.url("/v1/db/shop/coll/idx/indexes")).bearer_auth(b_token).send().await
            else {
                return false;
            };
            let Ok(body) = res.json::<serde_json::Value>().await else {
                return false;
            };
            body["indexes"].as_array().is_some_and(|i| i.iter().any(|i| i["name"] == "by_v"))
        }
    })
    .await;
    eventually("the repair to be judged effective", || {
        let (client, b) = (&client, &b);
        async move {
            lab_hook_scrape(
                client,
                b,
                "kimmy_sync_definition_repair_judgements_total{result=\"effective\"}",
            )
            .await
                >= 1
        }
    })
    .await;
    assert_eq!(
        lab_hook_scrape(
            &client,
            &b,
            "kimmy_sync_definition_repair_indexes_total{result=\"built\"}"
        )
        .await,
        1
    );
    // B holds a finding against each peer; the one the repair did not come from clears at that
    // peer's next compared probe, so the gauge reaches 0 a contact later, not at the judgement.
    eventually("B's definition findings to clear", || {
        let (client, b) = (&client, &b);
        async move { b.gauge(client, "kimmy_sync_definition_divergent_collections").await == Some(0) }
    })
    .await;
}

/// B loses the replicated insert of a document: either half repairs it (the count half's
/// replay, or the document repair's young-stamp rule), and which one is recorded. The pass line
/// is that B ends holding the document and no finding stands.
#[cfg(feature = "lab-hooks")]
#[tokio::test]
#[ignore = "boots a real three-node cluster; run with --ignored"]
async fn lab_hook_a_lost_insert_is_repaired_by_either_half() {
    let client = reqwest::Client::new();
    let (a, b, _c, token) = lab_hook_cluster(&client, "shop.ins:2:insert").await;
    client
        .post(a.url("/v1/db/shop/collections"))
        .bearer_auth(&token)
        .json(&serde_json::json!({ "name": "ins" }))
        .send()
        .await
        .unwrap();
    for id in [1, 2, 3] {
        client
            .post(a.url("/v1/db/shop/coll/ins/docs"))
            .bearer_auth(&token)
            .json(&serde_json::json!({ "_id": id, "v": id }))
            .send()
            .await
            .unwrap();
    }
    eventually("the hook to lose the insert on B", || {
        let b = &b;
        async move { b.log().contains("KIMMY_TEST_DROP_APPLY: lost a replicated entry") }
    })
    .await;
    let b_token = b.login(&client).await;
    eventually("B to hold all three documents", || {
        let (client, b, b_token) = (&client, &b, &b_token);
        async move {
            for id in [1, 2, 3] {
                if lab_hook_version(client, b, b_token, "ins", id).await.is_none() {
                    return false;
                }
            }
            true
        }
    })
    .await;
    eventually("the finding to clear on B", || {
        let (client, b) = (&client, &b);
        async move { b.gauge(client, "kimmy_sync_divergent_collections").await == Some(0) }
    })
    .await;
    let count_half = lab_hook_scrape(&client, &b, "kimmy_sync_repair_rounds_total").await;
    let young =
        lab_hook_scrape(&client, &b, "kimmy_sync_digest_repair_rows_total{result=\"created\"}")
            .await;
    eprintln!("lost insert repaired: count-half rounds {count_half}, young rows created {young}");
}

// ---------------------------------------------------------------------------
// A member declared down that rejoins goes on failure detecting
// ---------------------------------------------------------------------------

/// Y, Z, X and M, seeded as the field run that found it: Y and Z seed each
/// other, X and M seed Y.
///
/// `cluster_extra` is added to each node's `[cluster]` section.
fn rejoin_cluster(cluster_extra: &str) -> (Node, Node, Node, Node) {
    let (py, pz, px, pm) = (ports::choose(), ports::choose(), ports::choose(), ports::choose());
    let spawn =
        |name, port, seeds: &[u16]| Node::spawn_configured(name, port, seeds, "", 1, cluster_extra);
    (
        spawn("node-y", py, &[pz]),
        spawn("node-z", pz, &[py]),
        spawn("node-x", px, &[py]),
        spawn("node-m", pm, &[py]),
    )
}

/// Until X and M each count exactly one live member, the other, and return how
/// long that took.
async fn x_and_m_alone_together(client: &reqwest::Client, x: &Node, m: &Node) -> Duration {
    let started = std::time::Instant::now();
    eventually("X and M to declare Y and Z down and see each other live", || async {
        x.members_gauge(client).await == Some(1) && m.members_gauge(client).await == Some(1)
    })
    .await;
    started.elapsed()
}

/// X and M are frozen (SIGSTOP) until Y and Z declare them down, then Y and Z
/// are frozen and X and M resumed. X and M learn they were declared down and
/// rejoin; they must then declare the frozen Y and Z down within SWIM's own
/// timing and find each other. Before the fix a member that rejoined on a
/// `TurnUndead` sat disconnected, probing no one: X and M held Y and Z live for
/// good.
///
/// **The bound, derived from the config** (`Config::new_lan(16)`: probe period
/// 1 s, suspicion `max(1, log10 16) * 4 * 1 s` = 4.816 s). The clock starts at
/// M's `SIGCONT`, the later one. A rejoined member probes one table member per
/// period, round-robin, and foca does not reset its cursor when the identity
/// changes (`member.rs:172-177`), so the rest of the old cycle can come first:
/// the last member's probe starts at most 3 s after the rejoin plus one period
/// for that remainder = 4 s, goes suspect 1 s later (the ack and the indirect
/// probes take the period), and is declared down 4.816 s after that:
/// 4 + 1 + 4.816 = 9.8 s. Two members that have declared everyone down are
/// alone, and the membership loop's own timer announces to the table at most
/// 1 s later (`ALONE_ANNOUNCE_EVERY`, throttled on the tick's scheduled instant,
/// so the period is exactly that), which the other end answers in a round trip:
/// 9.8 + 1 + the datagram and the two scrapes that observe it (250 ms apart) =
/// about 12 to 13 s. The bound is 20 s: well over that for a loaded runner (the
/// timers are real time, and two members and two frozen peers share the machine),
/// and tight enough that a rejoin which stalls fails it. The 30 s it replaced had
/// no derivation, and a member waited out the replication loop's contacts to the
/// frozen peers before it announced (each a handshake timeout of 10 s): 25 s on
/// a two-core box under load. Discovery is set to a minute for this test so that
/// it cannot do the timer's work inside the bound.
#[tokio::test]
#[ignore = "boots a real four-node cluster; run with --ignored"]
async fn a_member_declared_down_while_frozen_rejoins_and_declares_its_frozen_peers_down() {
    let client = reqwest::Client::new();
    // Discovery asks once a minute, far past the bound below, so the membership
    // loop's own alone timer is what reunites X and M inside it. With the
    // template's 2 s, a tick of the replication loop that did not stall let
    // discovery's offer do it, and a regression of the timer showed in one run of
    // eight. At a minute it shows in most runs (4 of 5 on main's code; the fifth
    // passed in 6.9 s, the cursor and the probes lining up), not in all: this test
    // measures the SWIM timing and the timer together, and the deterministic guard
    // for the timer's wiring is `a_member_alone_announces_to_its_table_on_its_own_timer`
    // in `kimmy-cluster/tests/membership.rs`.
    let (y, z, x, m) = rejoin_cluster("discovery_interval_secs = 60");
    for node in [&y, &z, &x, &m] {
        node.wait_ready(&client).await;
    }
    eventually("gossip to form", || all_report(&client, vec![&y, &z, &x, &m], 3)).await;
    x.signal("STOP");
    m.signal("STOP");
    eventually("Y and Z to declare X and M down", || async {
        y.members_gauge(&client).await == Some(1) && z.members_gauge(&client).await == Some(1)
    })
    .await;
    y.signal("STOP");
    z.signal("STOP");
    x.signal("CONT");
    tokio::time::sleep(Duration::from_secs(2)).await;
    m.signal("CONT");
    let took = x_and_m_alone_together(&client, &x, &m).await;
    eprintln!("X and M alone together after {took:?}");
    assert!(took < Duration::from_secs(20), "X and M took {took:?}");
    y.signal("CONT");
    z.signal("CONT");
}

/// The same with Y and Z stopped for good (`TERM`) while X and M are frozen.
#[tokio::test]
#[ignore = "boots a real four-node cluster; run with --ignored"]
async fn a_member_declared_down_while_frozen_rejoins_and_declares_its_dead_peers_down() {
    let client = reqwest::Client::new();
    let (y, z, x, m) = rejoin_cluster("");
    for node in [&y, &z, &x, &m] {
        node.wait_ready(&client).await;
    }
    eventually("gossip to form", || all_report(&client, vec![&y, &z, &x, &m], 3)).await;
    x.signal("STOP");
    m.signal("STOP");
    eventually("Y and Z to declare X and M down", || async {
        y.members_gauge(&client).await == Some(1) && z.members_gauge(&client).await == Some(1)
    })
    .await;
    y.signal("TERM");
    z.signal("TERM");
    y.wait_exit(Duration::from_secs(60));
    z.wait_exit(Duration::from_secs(60));
    x.signal("CONT");
    m.signal("CONT");
    let took = x_and_m_alone_together(&client, &x, &m).await;
    assert!(took < Duration::from_secs(30), "X and M took {took:?}");
}

// ---------------------------------------------------------------------------
// A restarted member is taken at once (ADR-242)
// ---------------------------------------------------------------------------

/// How many times this run of `node` rejoined the cluster.
fn rejoins(node: &Node) -> usize {
    node.log().matches("rejoined the cluster").count()
}

/// The incarnation `node`'s data directory records.
fn recorded_incarnation(node: &Node) -> u64 {
    let path = node.dir.path().join("data").join(kimmy_cluster::membership::incarnation::FILE);
    std::fs::read_to_string(&path).unwrap().trim().parse().unwrap()
}

/// `node` is ready, every member sees both others live, and the members have
/// had longer than SWIM's suspicion time (4.8 s) since: a suspicion a peer held
/// of the member's last identity has run out by then.
async fn retaken(client: &reqwest::Client, nodes: [&Node; 3], node: &Node) {
    node.wait_ready(client).await;
    eventually("every member to see both others live", || all_report(client, nodes.to_vec(), 2))
        .await;
    tokio::time::sleep(Duration::from_secs(8)).await;
}

/// The live peers `url`'s member holds no facts block from
/// (`kimmy_ownership_peers{state="unknown"}`), `None` when it does not answer.
async fn unheard_at(client: &reqwest::Client, url: &str) -> Option<u64> {
    let body = client.get(url).send().await.ok()?.text().await.ok()?;
    body.lines()
        .find_map(|line| line.strip_prefix(r#"kimmy_ownership_peers{state="unknown"} "#))
        .and_then(|value| value.trim().parse().ok())
}

/// The longest stretch over which `samples` (when, value) read above 0: from the
/// first sample above 0 to the first one after it that is not.
fn longest_unheard(samples: &[(std::time::Instant, Option<u64>)]) -> Duration {
    let (mut longest, mut since) = (Duration::ZERO, None);
    for (at, value) in samples {
        match (value, since) {
            (Some(1..), None) => since = Some(*at),
            (Some(0), Some(from)) => {
                longest = longest.max(at.duration_since(from));
                since = None;
            }
            _ => {}
        }
    }
    if let (Some(from), Some((last, _))) = (since, samples.last()) {
        longest = longest.max(last.duration_since(from));
    }
    longest
}

/// Sample `url`'s unheard peers every 10 ms until `stop`.
async fn sample_unheard(
    client: reqwest::Client,
    url: String,
    stop: std::sync::Arc<std::sync::atomic::AtomicBool>,
) -> Vec<(std::time::Instant, Option<u64>)> {
    let mut samples = Vec::new();
    while !stop.load(std::sync::atomic::Ordering::SeqCst) {
        samples.push((std::time::Instant::now(), unheard_at(&client, &url).await));
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    samples
}

/// A restart's peer window is about one contact (ADR-247). Each peer drops the
/// restarted member's last block when it sees it renamed (ADR-242) and exchanges
/// blocks with it at once, so at a 5 s sync interval a peer holds it live and
/// unheard for well under a second, not until its next tick (up to 5 s); and the
/// member, which exchanges with each peer it sees come up, holds none unheard
/// for long either. B is restarted three times with SIGTERM; A's and C's
/// `kimmy_ownership_peers{state="unknown"}` are sampled every 10 ms from before
/// the stop until 7 s after B is ready, and B's from its first ready answer.
///
/// **Every restart begins with the asks quiet.** A peer asks for a member's
/// block at most once per sync interval (ADR-247). An ask it holds and owes runs
/// at the interval's end, and that run counts as an ask: after one ask, a hold
/// can be in place for two intervals, though no held ask waits more than one. So
/// the test waits longer than two intervals before each restart, the first
/// included, whose peers asked for B as the cluster formed. What it measures is
/// a restart that finds no hold in place. A restart that finds one can leave a
/// peer without the member's block until the held ask runs: the product's
/// behaviour, which this wait does not change.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "boots a real three-node cluster; run with --ignored"]
async fn a_restarted_member_and_its_peers_hear_each_other_within_about_one_contact() {
    const SYNC_SECS: u64 = 5;
    const ASKS_QUIET: Duration = Duration::from_secs(2 * SYNC_SECS + 2);
    const BOUND: Duration = Duration::from_secs(1);
    let client = reqwest::Client::new();
    let (a, mut b, c) = three_nodes_at(&client, "", SYNC_SECS).await;
    eventually("gossip to form", || all_report(&client, vec![&a, &b, &c], 2)).await;
    let every_block_held = || async {
        for node in [&a, &b, &c] {
            if unheard_at(&client, &node.url("/metrics")).await != Some(0) {
                return false;
            }
        }
        true
    };
    eventually("every member to hold both others' blocks", every_block_held).await;

    for restart in 1..=3 {
        tokio::time::sleep(ASKS_QUIET).await;
        let before = recorded_incarnation(&b);
        let stop = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let peers = [&a, &c].map(|peer| {
            let url = peer.url("/metrics");
            tokio::spawn(sample_unheard(client.clone(), url, std::sync::Arc::clone(&stop)))
        });
        b.restart_with(&[]);
        b.wait_ready(&client).await;
        let own = tokio::spawn(sample_unheard(
            client.clone(),
            b.url("/metrics"),
            std::sync::Arc::clone(&stop),
        ));
        tokio::time::sleep(Duration::from_secs(SYNC_SECS + 2)).await;
        stop.store(true, std::sync::atomic::Ordering::SeqCst);
        assert_eq!(recorded_incarnation(&b), before + 1, "premise: B started anew, renamed");
        let [sampled_a, sampled_c] = peers;
        for (name, sampled) in [("A", sampled_a), ("C", sampled_c), ("B", own)] {
            let samples = sampled.await.unwrap();
            let longest = longest_unheard(&samples);
            eprintln!(
                "restart {restart}: {name} held a live member unheard for {longest:?} at most"
            );
            assert!(
                longest < BOUND,
                "restart {restart}: {name} held a live member unheard for {longest:?}, about one \
                 contact expected, not a sync interval"
            );
            assert!(samples.iter().any(|(_, v)| *v == Some(0)), "{name} answered");
        }
        assert!(all_report(&client, vec![&a, &b, &c], 2).await, "restart {restart}: all live");
    }
}

/// A restarted member's first identity is one above the incarnation its last
/// run recorded, so its peers take it at once: no rejoin at any start, whether
/// they had declared it down, still held it live, or it had renewed in its last
/// run. Before ADR-242 every start was at incarnation 0 and renewed one step at
/// a time past the identity its peers held, each step dropping the blocks it
/// held, and the walk grew by one at every restart they noticed: the starts
/// after a stop the peers declared down took 1, 2 and 3 rejoins here.
#[tokio::test]
#[ignore = "boots a real three-node cluster; run with --ignored"]
async fn a_restarted_member_is_taken_by_its_peers_at_once() {
    let client = reqwest::Client::new();
    let (a, mut b, c) = three_nodes(&client).await;
    eventually("gossip to form", || all_report(&client, vec![&a, &b, &c], 2)).await;
    let mut last = recorded_incarnation(&b);
    assert_eq!(last, 0, "a first start records 0");

    let declared_down = || async {
        a.members_gauge(&client).await == Some(1) && c.members_gauge(&client).await == Some(1)
    };
    for cycle in 1..=2 {
        b.signal("TERM");
        b.wait_exit(Duration::from_secs(60));
        eventually("A and C to declare B down", declared_down).await;
        b.restart_with(&[]);
        retaken(&client, [&a, &b, &c], &b).await;
        assert_eq!(rejoins(&b), 0, "start {cycle} after B was declared down rejoined");
        assert_eq!(recorded_incarnation(&b), last + 1, "one above the last");
        last += 1;
    }

    // Renewed in its run: frozen until its peers declare it down, then resumed.
    b.signal("STOP");
    eventually("A and C to declare the frozen B down", declared_down).await;
    b.signal("CONT");
    eventually("B to be live again", || all_report(&client, vec![&a, &b, &c], 2)).await;
    assert!(rejoins(&b) >= 1, "premise: B renewed in its run");
    let renewed = recorded_incarnation(&b);
    assert!(renewed > last, "the renewal is recorded: {renewed} after {last}");
    b.signal("TERM");
    b.wait_exit(Duration::from_secs(60));
    eventually("A and C to declare B down", declared_down).await;
    b.restart_with(&[]);
    retaken(&client, [&a, &b, &c], &b).await;
    assert_eq!(rejoins(&b), 0, "the start after a renewal rejoined");
    last = renewed + 1;
    assert_eq!(recorded_incarnation(&b), last);

    // Restarted at once: its peers may still hold it live, or suspect it.
    for cycle in 1..=2 {
        b.restart_with(&[]);
        retaken(&client, [&a, &b, &c], &b).await;
        assert_eq!(rejoins(&b), 0, "quick restart {cycle} rejoined");
        assert_eq!(recorded_incarnation(&b), last + 1);
        last += 1;
    }
}

/// `orders/{id}`'s `v` on each of `nodes`.
async fn doc_vs(
    client: &reqwest::Client,
    nodes: &[&Node; 3],
    tokens: &[String; 3],
    id: i64,
) -> Vec<Option<String>> {
    let mut out = Vec::new();
    for (node, token) in nodes.iter().zip(tokens) {
        out.push(doc_v(client, node, token, id).await);
    }
    out
}

/// A document's `v` on `node`, as text, or `None` while the node does not hold it.
async fn doc_v(client: &reqwest::Client, node: &Node, token: &str, id: i64) -> Option<String> {
    let res = client
        .get(node.url(&format!("/v1/db/shop/coll/orders/docs/{id}")))
        .bearer_auth(token)
        .send()
        .await
        .ok()?;
    if res.status() != 200 {
        return None;
    }
    let body: serde_json::Value = res.json().await.ok()?;
    let v = if body.get("v").is_some() { body["v"].clone() } else { body["document"]["v"].clone() };
    Some(v.to_string())
}

/// Every member of a cluster rewound to one target (`kimmyd restore --until`, the documented
/// procedure), where B and A judged C's write of `orders/1` against A's later write that the
/// rewind discards: C's write lost last-writer-wins on both, and each kept it in its log,
/// marked as never applied (ADR-275); C's later write of `orders/2`, at or below the target,
/// keeps both covering C past it. The rewind folds the kept write back: every member holds
/// C's write, and no document repair is applied over a settle window in which the divergence
/// check has run on A and on B. The repair itself is pinned by the convergence model's
/// hand-built row (ADR-243's addendum).
#[tokio::test]
#[ignore = "boots a real three-node cluster; run with --ignored"]
async fn a_rewound_cluster_puts_back_the_judged_write_each_member_kept() {
    let client = reqwest::Client::new();
    let (mut a, mut b, mut c) = three_nodes(&client).await;
    eventually("gossip to form", || all_report(&client, vec![&a, &b, &c], 2)).await;
    let token = a.login(&client).await;
    let res = client
        .post(a.url("/v1/db/shop/collections"))
        .bearer_auth(&token)
        .json(&serde_json::json!({ "name": "orders", "mergePolicy": "document" }))
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), 200, "{:?}", res.text().await);
    let put = |node: &Node, token: &str, id: i64, v: &str| {
        let (client, url, token, v) = (
            client.clone(),
            node.url(&format!("/v1/db/shop/coll/orders/docs/{id}")),
            token.to_string(),
            v.to_string(),
        );
        async move {
            let res = client
                .put(url)
                .bearer_auth(token)
                .json(&serde_json::json!({ "v": v }))
                .send()
                .await
                .unwrap();
            assert_eq!(res.status(), 200, "{:?}", res.text().await);
        }
    };
    let insert = |node: &Node, token: &str, id: i64, v: &str| {
        let (client, url, token, v) = (
            client.clone(),
            node.url("/v1/db/shop/coll/orders/docs"),
            token.to_string(),
            v.to_string(),
        );
        async move {
            let res = client
                .post(url)
                .bearer_auth(token)
                .json(&serde_json::json!({ "_id": id, "v": v }))
                .send()
                .await
                .unwrap();
            assert_eq!(res.status(), 200, "{:?}", res.text().await);
        }
    };
    insert(&a, &token, 1, "a-first").await;
    for node in [&b, &c] {
        let t = node.login(&client).await;
        eventually("orders/1 to reach every member", || {
            let (client, node, t) = (&client, node, &t);
            async move { doc_v(client, node, t, 1).await.is_some() }
        })
        .await;
    }

    // C is cut off: it dials nobody, and nobody dials it.
    let addr = |n: &Node| format!("127.0.0.1:{}", n.cluster);
    c.restart_with(&[("KIMMY_TEST_REFUSE_DIAL", &format!("{},{}", addr(&a), addr(&b)))]);
    a.restart_with(&[("KIMMY_TEST_REFUSE_DIAL", &addr(&c))]);
    b.restart_with(&[("KIMMY_TEST_REFUSE_DIAL", &addr(&c))]);
    for node in [&a, &b, &c] {
        node.wait_ready(&client).await;
    }
    let (token, c_token) = (a.login(&client).await, c.login(&client).await);
    put(&c, &c_token, 1, "c").await;
    insert(&c, &c_token, 2, "c").await;
    tokio::time::sleep(Duration::from_millis(50)).await;
    let until_ms =
        std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_millis()
            as u64;
    tokio::time::sleep(Duration::from_millis(50)).await;
    put(&a, &token, 1, "a-later").await;
    let b_token = b.login(&client).await;
    eventually("A's later write to reach B", || {
        let (client, b, t) = (&client, &b, &b_token);
        async move { doc_v(client, b, t, 1).await.as_deref() == Some("\"a-later\"") }
    })
    .await;

    // C rejoins: A and B take its writes, and its write of orders/1 loses to A's later one.
    for node in [&mut a, &mut b, &mut c] {
        node.restart_with(&[]);
    }
    for node in [&a, &b, &c] {
        node.wait_ready(&client).await;
    }
    for node in [&a, &b] {
        let t = node.login(&client).await;
        eventually("C's orders/2 to reach A and B", || {
            let (client, node, t) = (&client, node, &t);
            async move { doc_v(client, node, t, 2).await.is_some() }
        })
        .await;
        assert_eq!(doc_v(&client, node, &t, 1).await.as_deref(), Some("\"a-later\""));
    }
    let c_token = c.login(&client).await;
    eventually("A's later write to reach C", || {
        let (client, c, t) = (&client, &c, &c_token);
        async move { doc_v(client, c, t, 1).await.as_deref() == Some("\"a-later\"") }
    })
    .await;

    // Every member backed up, stopped, restored to the moment between C's writes and A's
    // later one, and started again; a restored cluster clears by the operator's removal of
    // the catching-up marker.
    let mut backups = Vec::new();
    for node in [&a, &b, &c] {
        let t = node.login(&client).await;
        let backup = client.get(node.url("/v1/admin/backup")).bearer_auth(&t).send().await.unwrap();
        assert_eq!(backup.status(), 200);
        let path = node.dir.path().join("backup.bin");
        std::fs::write(&path, backup.bytes().await.unwrap()).unwrap();
        backups.push(path);
    }
    for node in [&a, &b, &c] {
        node.signal("TERM");
        node.wait_exit(Duration::from_secs(60));
    }
    for (node, backup) in [&a, &b, &c].into_iter().zip(&backups) {
        std::fs::remove_dir_all(node.dir.path().join("data")).unwrap();
        // Restored whole, no member has a running one to be answered by: one is told it replaces
        // its node, and the others are answered by it (ADR-274).
        let replace: &[&str] = if std::ptr::eq(node, &a) { &["--replace"] } else { &[] };
        let restored = Command::new(env!("CARGO_BIN_EXE_kimmyd"))
            .arg("--config")
            .arg(node.dir.path().join("kimmy.toml"))
            .arg("restore")
            .arg("--from")
            .arg(backup)
            .arg("--until")
            .arg(until_ms.to_string())
            .args(replace)
            .env("KIMMY_ROOT_PASSWORD", ROOT_PASSWORD)
            .output()
            .expect("running kimmyd restore --until");
        assert!(restored.status.success(), "{}", String::from_utf8_lossy(&restored.stderr));
        eprintln!(
            "{}: {}",
            node.name,
            String::from_utf8_lossy(&restored.stderr)
                .lines()
                .find(|l| l.starts_with("rewound"))
                .unwrap_or("")
        );
        let _ = std::fs::remove_file(node.dir.path().join("data").join("kimmy.replay-floor"));
    }
    for node in [&mut a, &mut b, &mut c] {
        node.restart_with(&[]);
    }
    // A pass gives a member its marker back where it has none, so the operator removes them once
    // every guard has passed: restored together, none of them counts for another's clear.
    for node in [&a, &b, &c] {
        let_through(&client, node).await;
    }
    for node in [&a, &b, &c] {
        let _ = std::fs::remove_file(node.catching_up_file());
    }
    for node in [&a, &b, &c] {
        node.wait_ready(&client).await;
    }
    let tokens = [a.login(&client).await, b.login(&client).await, c.login(&client).await];
    let nodes = [&a, &b, &c];
    eprintln!("after the rewind: orders/1 {:?}", doc_vs(&client, &nodes, &tokens, 1).await);
    let started = std::time::Instant::now();
    eventually("CLAIM (1): every member holds C's write of orders/1", || {
        let (client, nodes, tokens) = (&client, &nodes, &tokens);
        async move {
            doc_vs(client, nodes, tokens, 1).await.iter().all(|v| v.as_deref() == Some("\"c\""))
        }
    })
    .await;
    eprintln!("every member holds C's write {} ms after the start", started.elapsed().as_millis());
    // The settle window. Each member restarted after its restore, so each counter counts from the
    // restart, and the repair the judged write once needed landed 4 to 9 s after the start: the
    // window runs at least 20 s, and until the divergence check has run at least 6 times on A and
    // on B (three contacts with each peer), so a 0 is a check that ran and found nothing, not one
    // that never looked. Every sample of the repairs applied, summed over the three, must read 0.
    let applied = "kimmy_sync_digest_repairs_total{outcome=\"applied\"}";
    let ran = "kimmy_sync_divergence_checks_total{outcome=\"ran\"}";
    let deadline = started + patience();
    loop {
        let mut repairs = Vec::new();
        for (name, node) in ["A", "B", "C"].into_iter().zip(nodes) {
            repairs.push(
                node.gauge(&client, applied)
                    .await
                    .unwrap_or_else(|| panic!("premise: {name}'s /metrics answered `applied`")),
            );
        }
        assert_eq!(
            repairs.iter().sum::<u64>(),
            0,
            "CLAIM (2): no document repair is applied over the settle window: A, B, C {repairs:?} \
             {} ms after the start",
            started.elapsed().as_millis()
        );
        let ran_a = a.gauge(&client, ran).await.expect("premise: A's /metrics answered `ran`");
        let ran_b = b.gauge(&client, ran).await.expect("premise: B's /metrics answered `ran`");
        if started.elapsed() >= Duration::from_secs(20) && ran_a >= 6 && ran_b >= 6 {
            eprintln!(
                "settle window {} ms; divergence checks ran: A {ran_a}, B {ran_b}; repairs \
                 applied: A, B, C {repairs:?}",
                started.elapsed().as_millis()
            );
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "premise: the divergence check ran at least 6 times on A ({ran_a}) and on B ({ran_b}) \
             within {:?}",
            patience()
        );
        tokio::time::sleep(POLL).await;
    }
}

/// Every member of a cluster rewound to one target (`kimmyd restore --until`, the documented
/// procedure), where the rewind removes a document that two members judged a write at or below
/// the target against. C, cut off, inserts `orders/1` and then `orders/2`; A inserts `orders/1`
/// after the target, and B takes A's insert. When C rejoins, A and B judge C's insert of
/// `orders/1` against A's, and each keeps it in its log, marked as never applied (ADR-275); C
/// takes A's. The rewind removes A's insert on A and B and leaves no tombstone; C puts its own
/// insert back. A and B keep C's insert of `orders/2`, so their coverage of C stays above the
/// judged write (ADR-246), and the rewind's fold reads the kept insert and puts it back.
/// Every member ends with C's write, and a write on A and on B afterwards deletes it nowhere.
#[tokio::test]
#[ignore = "boots a real three-node cluster; run with --ignored"]
async fn a_rewound_cluster_keeps_a_write_judged_against_an_insert_the_rewind_removes() {
    let client = reqwest::Client::new();
    let (mut a, mut b, mut c) = three_nodes(&client).await;
    eventually("gossip to form", || all_report(&client, vec![&a, &b, &c], 2)).await;
    let token = a.login(&client).await;
    let res = client
        .post(a.url("/v1/db/shop/collections"))
        .bearer_auth(&token)
        .json(&serde_json::json!({ "name": "orders", "mergePolicy": "document" }))
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), 200, "{:?}", res.text().await);
    let insert = |node: &Node, token: &str, id: i64, v: &str| {
        let (client, url, token, v) = (
            client.clone(),
            node.url("/v1/db/shop/coll/orders/docs"),
            token.to_string(),
            v.to_string(),
        );
        async move {
            let res = client
                .post(url)
                .bearer_auth(token)
                .json(&serde_json::json!({ "_id": id, "v": v }))
                .send()
                .await
                .unwrap();
            assert_eq!(res.status(), 200, "{:?}", res.text().await);
        }
    };

    // The collection reaches every member before C is cut off.
    insert(&a, &token, 0, "seed").await;
    for node in [&b, &c] {
        let t = node.login(&client).await;
        eventually("orders/0 to reach every member", || {
            let (client, node, t) = (&client, node, &t);
            async move { doc_v(client, node, t, 0).await.is_some() }
        })
        .await;
    }

    // C is cut off: it dials nobody, and nobody dials it.
    let addr = |n: &Node| format!("127.0.0.1:{}", n.cluster);
    c.restart_with(&[("KIMMY_TEST_REFUSE_DIAL", &format!("{},{}", addr(&a), addr(&b)))]);
    a.restart_with(&[("KIMMY_TEST_REFUSE_DIAL", &addr(&c))]);
    b.restart_with(&[("KIMMY_TEST_REFUSE_DIAL", &addr(&c))]);
    for node in [&a, &b, &c] {
        node.wait_ready(&client).await;
    }
    let (token, c_token) = (a.login(&client).await, c.login(&client).await);
    insert(&c, &c_token, 1, "c").await;
    insert(&c, &c_token, 2, "c").await;
    tokio::time::sleep(Duration::from_millis(50)).await;
    let until_ms =
        std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_millis()
            as u64;
    tokio::time::sleep(Duration::from_millis(50)).await;
    insert(&a, &token, 1, "a-later").await;
    let b_token = b.login(&client).await;
    eventually("A's insert to reach B", || {
        let (client, b, t) = (&client, &b, &b_token);
        async move { doc_v(client, b, t, 1).await.as_deref() == Some("\"a-later\"") }
    })
    .await;

    // C rejoins: A and B take its writes, and its insert of orders/1 loses to A's.
    for node in [&mut a, &mut b, &mut c] {
        node.restart_with(&[]);
    }
    for node in [&a, &b, &c] {
        node.wait_ready(&client).await;
    }
    for node in [&a, &b] {
        let t = node.login(&client).await;
        eventually("C's orders/2 to reach A and B", || {
            let (client, node, t) = (&client, node, &t);
            async move { doc_v(client, node, t, 2).await.is_some() }
        })
        .await;
        assert_eq!(doc_v(&client, node, &t, 1).await.as_deref(), Some("\"a-later\""));
    }
    let c_token = c.login(&client).await;
    eventually("A's insert to reach C", || {
        let (client, c, t) = (&client, &c, &c_token);
        async move { doc_v(client, c, t, 1).await.as_deref() == Some("\"a-later\"") }
    })
    .await;

    // Every member backed up, stopped, restored to the moment between C's writes and A's
    // insert, and started again.
    let mut backups = Vec::new();
    for node in [&a, &b, &c] {
        let t = node.login(&client).await;
        let backup = client.get(node.url("/v1/admin/backup")).bearer_auth(&t).send().await.unwrap();
        assert_eq!(backup.status(), 200);
        let path = node.dir.path().join("backup.bin");
        std::fs::write(&path, backup.bytes().await.unwrap()).unwrap();
        backups.push(path);
    }
    for node in [&a, &b, &c] {
        node.signal("TERM");
        node.wait_exit(Duration::from_secs(60));
    }
    for (node, backup) in [&a, &b, &c].into_iter().zip(&backups) {
        std::fs::remove_dir_all(node.dir.path().join("data")).unwrap();
        // Restored whole, no member has a running one to be answered by: one is told it replaces
        // its node, and the others are answered by it (ADR-274).
        let replace: &[&str] = if std::ptr::eq(node, &a) { &["--replace"] } else { &[] };
        let restored = Command::new(env!("CARGO_BIN_EXE_kimmyd"))
            .arg("--config")
            .arg(node.dir.path().join("kimmy.toml"))
            .arg("restore")
            .arg("--from")
            .arg(backup)
            .arg("--until")
            .arg(until_ms.to_string())
            .args(replace)
            .env("KIMMY_ROOT_PASSWORD", ROOT_PASSWORD)
            .output()
            .expect("running kimmyd restore --until");
        assert!(restored.status.success(), "{}", String::from_utf8_lossy(&restored.stderr));
        eprintln!(
            "{}: {}",
            node.name,
            String::from_utf8_lossy(&restored.stderr)
                .lines()
                .find(|l| l.starts_with("rewound"))
                .unwrap_or("")
        );
        let _ = std::fs::remove_file(node.dir.path().join("data").join("kimmy.replay-floor"));
    }
    for node in [&mut a, &mut b, &mut c] {
        node.restart_with(&[]);
    }
    // A pass gives a member its marker back where it has none, so the operator removes them once
    // every guard has passed: restored together, none of them counts for another's clear.
    for node in [&a, &b, &c] {
        let_through(&client, node).await;
    }
    for node in [&a, &b, &c] {
        let _ = std::fs::remove_file(node.catching_up_file());
    }
    for node in [&a, &b, &c] {
        node.wait_ready(&client).await;
    }
    let tokens = [a.login(&client).await, b.login(&client).await, c.login(&client).await];
    let nodes = [&a, &b, &c];
    eprintln!("after the rewind: orders/1 {:?}", doc_vs(&client, &nodes, &tokens, 1).await);
    eventually("every member to hold C's write of orders/1", || {
        let (client, nodes, tokens) = (&client, &nodes, &tokens);
        async move {
            doc_vs(client, nodes, tokens, 1).await.iter().all(|v| v.as_deref() == Some("\"c\""))
        }
    })
    .await;

    // A and B write again, another document each: their coverage of their own origin
    // moves on, and nothing the removal left behind may delete C's write anywhere.
    insert(&a, &tokens[0], 3, "a").await;
    insert(&b, &tokens[1], 4, "b").await;
    eventually("orders/3 and orders/4 to reach every member", || {
        let (client, nodes, tokens) = (&client, &nodes, &tokens);
        async move {
            doc_vs(client, nodes, tokens, 3).await.iter().all(Option::is_some)
                && doc_vs(client, nodes, tokens, 4).await.iter().all(Option::is_some)
        }
    })
    .await;
    assert_eq!(
        doc_vs(&client, &nodes, &tokens, 1).await,
        vec![Some("\"c\"".to_string()); 3],
        "every member still holds C's write"
    );
    eprintln!(
        "repairs applied A={:?} B={:?} C={:?}",
        a.gauge(&client, "kimmy_sync_digest_repairs_total{outcome=\"applied\"}").await,
        b.gauge(&client, "kimmy_sync_digest_repairs_total{outcome=\"applied\"}").await,
        c.gauge(&client, "kimmy_sync_digest_repairs_total{outcome=\"applied\"}").await,
    );
}

/// A Decimal128 `_id` and a decimal-bound partial index created on any member,
/// with no switch, reach every member.
#[tokio::test]
#[ignore = "boots a real three-node cluster; run with --ignored"]
async fn a_decimal128_id_and_bound_are_created_anywhere_and_applied_everywhere() {
    let client = reqwest::Client::new();
    let (pa, pb, pc) = (ports::choose(), ports::choose(), ports::choose());
    let a = Node::spawn_configured("node-a", pa, &[pb], "", 1, "");
    let b = Node::spawn_configured("node-b", pb, &[pa], "", 1, "");
    let c = Node::spawn_configured("node-c", pc, &[pa], "", 1, "");
    for node in [&a, &b, &c] {
        node.wait_ready(&client).await;
    }
    eventually("gossip to form", || all_report(&client, vec![&a, &b, &c], 2)).await;
    let (ta, tb, tc) = (a.login(&client).await, b.login(&client).await, c.login(&client).await);
    let created = client
        .post(a.url("/v1/db/shop/collections"))
        .bearer_auth(&ta)
        .json(&serde_json::json!({ "name": "prices" }))
        .send()
        .await
        .unwrap();
    assert_eq!(created.status(), 200);
    // Replication is eventual: the collection is on the members the test acts on
    // before it acts on them.
    for (node, token) in [(&b, &tb), (&c, &tc)] {
        eventually("the collection on a member", || async {
            client
                .get(node.url("/v1/db/shop/coll/prices/indexes"))
                .bearer_auth(token)
                .send()
                .await
                .is_ok_and(|res| res.status().is_success())
        })
        .await;
    }
    // Created on B, a member that never named any key.
    let res = client
        .post(b.url("/v1/db/shop/coll/prices/docs"))
        .bearer_auth(&tb)
        .json(&serde_json::json!({ "_id": { "$numberDecimal": "1.5" }, "v": { "$numberDecimal": "2" } }))
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), 200, "{}", res.text().await.unwrap());
    let index = serde_json::json!({
        "name": "positive",
        "fields": [{ "path": "v" }],
        "partialFilterExpression": { "v": { "$gt": { "$numberDecimal": "0" } } },
    });
    let res = client
        .post(c.url("/v1/db/shop/coll/prices/indexes"))
        .bearer_auth(&tc)
        .json(&index)
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), 200, "{}", res.text().await.unwrap());

    let tokens = [ta.clone(), tb.clone(), tc.clone()];
    let nodes = [&a, &b, &c];
    eventually("the decimal document and the decimal-bound index on every member", || {
        let client = &client;
        let tokens = &tokens;
        async move {
            for (node, token) in nodes.iter().zip(tokens) {
                let found: serde_json::Value = match client
                    .post(node.url("/v1/db/shop/coll/prices/find"))
                    .bearer_auth(token)
                    .json(&serde_json::json!({ "filter": { "_id": { "$numberDecimal": "1.5" } } }))
                    .send()
                    .await
                {
                    Ok(res) => res.json().await.unwrap_or_default(),
                    Err(_) => return false,
                };
                if found["documents"].as_array().is_none_or(|d| d.len() != 1) {
                    return false;
                }
                let indexes: serde_json::Value = match client
                    .get(node.url("/v1/db/shop/coll/prices/indexes"))
                    .bearer_auth(token)
                    .send()
                    .await
                {
                    Ok(res) => res.json().await.unwrap_or_default(),
                    Err(_) => return false,
                };
                if !indexes.to_string().contains("\"positive\"") {
                    return false;
                }
            }
            true
        }
    })
    .await;
}

// ---------------------------------------------------------------------------
// The mistaken-restore guard, and what a halt leaves running (D13 containment, ADR-274, unit 14a)
// ---------------------------------------------------------------------------

/// A running node A, and a second node B that is a restore of A's backup (so it carries A's node id
/// under a new epoch), started while A runs. `replace` gives the restore `--replace`. B starts with
/// its first run's data directory wiped.
async fn a_restore_of_a_live_node(
    client: &reqwest::Client,
    replace: bool,
    // The restore's cluster port is one that no member has seen, and A seeds a port that nothing
    // listens on, so that A names the restore's address nowhere and sends it nothing first.
    unseen_port: bool,
) -> (Node, Node) {
    let (pa, pb) = (ports::choose(), ports::choose());
    let a_seed = if unseen_port { ports::choose() } else { pb };
    let a = Node::spawn_with("node-a", pa, &[a_seed], "");
    let mut b = Node::spawn_with("node-b", pb, &[pa], "");
    a.wait_ready(client).await;
    b.wait_ready(client).await;
    eventually("gossip to form", || all_report(client, vec![&a, &b], 1)).await;
    let token = a.login(client).await;
    client
        .post(a.url("/v1/db/shop/collections"))
        .bearer_auth(&token)
        .json(&serde_json::json!({ "name": "orders" }))
        .send()
        .await
        .unwrap();
    // Work for the background tasks of the host that will be halted: a TTL collection holding a
    // document that falls due every second for the next minute and a half. Expiry, which runs every
    // second in this harness, writes only when something is due, so a host that is halted partway
    // through still has documents it cannot expire, and a task that is not stopped says so on
    // every tick.
    client
        .post(a.url("/v1/db/shop/collections"))
        .bearer_auth(&token)
        .json(&serde_json::json!({ "name": "sessions" }))
        .send()
        .await
        .unwrap();
    let created = client
        .post(a.url("/v1/db/shop/coll/sessions/indexes"))
        .bearer_auth(&token)
        .json(&serde_json::json!({
            "name": "ttl_seen",
            "fields": [{ "path": "seen" }],
            "expireAfterSeconds": 1,
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(created.status(), 200, "creating the TTL index");
    let now_ms =
        std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_millis()
            as i64;
    for id in 0..90i64 {
        let seen = now_ms + id * 1_000;
        let stored = client
            .post(a.url("/v1/db/shop/coll/sessions/docs"))
            .bearer_auth(&token)
            .json(&serde_json::json!({ "_id": id, "seen": { "$date": seen } }))
            .send()
            .await
            .unwrap();
        assert_eq!(stored.status(), 200, "storing a document that falls due later");
    }
    let backup = client.get(a.url("/v1/admin/backup")).bearer_auth(&token).send().await.unwrap();
    assert_eq!(backup.status(), 200);
    let backup_path = a.dir.path().join("backup.bin");
    std::fs::write(&backup_path, backup.bytes().await.unwrap()).unwrap();

    // B is stopped, its data replaced by a restore of A's backup, and started again while A runs.
    b.signal("TERM");
    b.wait_exit(Duration::from_secs(60));
    std::fs::remove_dir_all(b.dir.path().join("data")).unwrap();
    if unseen_port {
        move_to_port(&mut b, ports::choose());
    }
    let mut restore = Command::new(env!("CARGO_BIN_EXE_kimmyd"));
    restore
        .arg("--config")
        .arg(b.dir.path().join("kimmy.toml"))
        .arg("restore")
        .arg("--from")
        .arg(&backup_path)
        .env("KIMMY_ROOT_PASSWORD", ROOT_PASSWORD);
    if replace {
        restore.arg("--replace");
    }
    let restored = restore.output().expect("running kimmyd restore");
    assert!(restored.status.success(), "{}", String::from_utf8_lossy(&restored.stderr));
    b.restart_with(&[]);
    (a, b)
}

/// What `/readyz` answers: its status and its `error` code, if any.
async fn readyz_answer(client: &reqwest::Client, node: &Node) -> Option<(u16, String)> {
    let res = client.get(node.url("/readyz")).send().await.ok()?;
    let status = res.status().as_u16();
    let body: serde_json::Value = res.json().await.unwrap_or(serde_json::Value::Null);
    Some((status, body["error"].as_str().unwrap_or("").to_string()))
}

async fn is_halted(client: &reqwest::Client, node: &Node) -> bool {
    readyz_answer(client, node).await == Some((503, "halted".to_string()))
}

/// 9a: a restore of a live node's backup, started while the node runs, finds its own node id live
/// at another address and halts itself, without `--replace`. The live node is untouched. This is a
/// test of the guard (the daemon's, since 6c); the quiet halt of 6d does not change its outcome.
#[tokio::test]
#[ignore = "boots a real two-node cluster; run with --ignored"]
async fn a_restore_of_a_live_node_halts_itself_by_the_guard() {
    let client = reqwest::Client::new();
    let (a, b) = a_restore_of_a_live_node(&client, false, false).await;
    eventually("the restored node to halt itself", || is_halted(&client, &b)).await;
    assert!(b.log().contains("mistaken-restore guard"), "it says why: {}", b.log());
    assert!(!is_halted(&client, &a).await, "the live node is not halted");
    a.wait_ready(&client).await;
    let token = a.login(&client).await;
    let order = serde_json::json!({ "_id": "after the restore" });
    posted(&client, &a, &token, "/v1/db/shop/coll/orders/docs", order).await;
}

/// 9e, and the rest of a halt: with `--replace` the restored node proceeds and the old host, told
/// by the ordinary containment, halts. A halted host's background work stops, so it does not try
/// a write on every tick and log its refusal: the expiry task, which has documents falling due that
/// it cannot expire, logs `expiry pass failed for this index` on every tick of a host that goes on
/// running it. The halt itself is logged once: one line from the engine, and one from the daemon
/// as it stops the background work.
#[tokio::test]
#[ignore = "boots a real two-node cluster; run with --ignored"]
async fn a_restore_with_replace_takes_the_node_over_and_the_old_host_halts_quietly() {
    let client = reqwest::Client::new();
    let (a, b) = a_restore_of_a_live_node(&client, true, false).await;
    eventually("the old host to be told and halt", || is_halted(&client, &a)).await;
    assert!(!is_halted(&client, &b).await, "the restored node proceeded: {}", b.log());

    // The halted host's log is read after the halt has settled and again some ticks later (expiry
    // runs every second here, and a document falls due every second): it has not grown with
    // refusals. A refusal carries the halt's words too, so every line with them is counted here,
    // whoever logs it: none of them comes again.
    let noise = |node: &Node| node.log().matches("expiry pass failed for this index").count();
    let mentions = |node: &Node| node.log().matches("this host is halted").count();
    tokio::time::sleep(Duration::from_secs(2)).await;
    let (first, first_mentions) = (noise(&a), mentions(&a));
    tokio::time::sleep(Duration::from_secs(6)).await;
    assert_eq!(noise(&a), first, "no refusal is logged per tick:\n{}", a.log());
    assert!(first <= 2, "at most a tick that raced the halt: {first}\n{}", a.log());
    assert_eq!(mentions(&a), first_mentions, "the halt is not logged again:\n{}", a.log());

    // The halt's own lines, each named by what logs it. How many refusals share their words is not
    // fixed: this test's own readiness check gets one, and a tick that raced the halt adds one.
    let plain = strip_ansi(&a.log());
    for own in [
        "kimmy_storage::engine: this host is halted epoch=",
        "kimmyd::node: this host is halted: its background work stops",
    ] {
        let logged = plain.matches(own).count();
        assert_eq!(logged, 1, "the halt is logged once, not repeatedly: {own}\n{}", a.log());
    }
}

/// The seconds from one time of day to another, less than half a day apart: negative where the
/// second came first.
fn seconds_from(from: f64, to: f64) -> f64 {
    (to - from + 43_200.0).rem_euclid(86_400.0) - 43_200.0
}

/// How long after a node logged `from` it logged `to`, in seconds, once both lines are there:
/// negative where `to` came first. Two tasks may log the two, so lines a few microseconds apart
/// can come in either order.
async fn seconds_between_lines(node: &Node, from: &'static str, to: &'static str) -> f64 {
    let at = |wanted: &str| node.log().lines().find(|l| l.contains(wanted)).and_then(logged_at);
    eventually(to, || {
        let both = at(from).is_some() && at(to).is_some();
        async move { both }
    })
    .await;
    seconds_from(at(from).unwrap(), at(to).unwrap())
}

/// A new member has never run anywhere else, so it has nothing to ask the mistaken-restore guard
/// (ADR-274) and joins as soon as it is up, beside a seed that answers. Guarded, it would wait
/// for a member's answer to count, and this seed is a new member that has met nobody, whose
/// answer never does; the bound is well over a start on a loaded machine.
#[tokio::test]
#[ignore = "boots a real two-node cluster; run with --ignored"]
async fn a_new_member_serves_at_once_beside_an_answering_seed() {
    let client = reqwest::Client::new();
    let (pa, pb) = (ports::choose(), ports::choose());
    // A's only seed is itself, so nothing of A waits. A new member whose seeds name another is not
    // ready until it has caught up, or its wait of two minutes ends with nobody reached (ADR-202).
    let a = Node::spawn_with("node-a", pa, &[pa], "");
    a.wait_ready(&client).await;
    seconds_between_lines(&a, "gossiping membership", "serving cluster replication").await;

    let b = Node::spawn_with("node-b", pb, &[pa], "");
    b.wait_ready(&client).await;
    // The first sync tick is what a guard holds back; the listener serves whatever it holds.
    let held =
        seconds_between_lines(&b, "gossiping membership", "the catching-up wait starts").await;
    eprintln!("node-b began to sync {held:.3} s after it began gossiping");
    assert!(held < 5.0, "a new member waited {held:.3} s to sync:\n{}", b.log());
    assert!(!b.log().contains(GUARD_PASSED), "no guard ran on it:\n{}", b.log());
    eventually("gossip to form", || all_report(&client, vec![&a, &b], 1)).await;
}

/// Three new members whose seeds make a circle, each naming only the next, form one cluster.
#[tokio::test]
#[ignore = "boots a real three-node cluster; run with --ignored"]
async fn three_new_members_seeding_each_other_in_a_circle_form_a_cluster() {
    let client = reqwest::Client::new();
    let (pa, pb, pc) = (ports::choose(), ports::choose(), ports::choose());
    let a = Node::spawn_with("node-a", pa, &[pb], "");
    let b = Node::spawn_with("node-b", pb, &[pc], "");
    let c = Node::spawn_with("node-c", pc, &[pa], "");
    for node in [&a, &b, &c] {
        node.wait_ready(&client).await;
    }
    eventually("gossip to form", || all_report(&client, vec![&a, &b, &c], 2)).await;
}

// ---------------------------------------------------------------------------
// What the mistaken-restore guard's hold holds back (ADR-274)
// ---------------------------------------------------------------------------

/// The line a host logs when its guard passes, before it lets go of anything the guard held back.
const GUARD_PASSED: &str = "the mistaken-restore guard passed";

/// The line a start logs once its cluster listener serves, a held member's too: what a restore's
/// wait for its guard is counted from. Its membership logs nothing until it is let in.
const LISTENING: &str = "serving cluster replication";

/// The `[vector]` section of every node of the held restore's fixture: the loopback provider
/// allowed, and the worker off, so that only the restore, which turns it on, ever embeds.
const HELD_VECTOR: &str =
    "\n[vector]\nworker_enabled = false\n[vector.provider]\nallowed_hosts = [\"127.0.0.1\"]";

/// Seconds of the day in UTC, now, as [`logged_at`] reads a log line's.
fn seconds_of_day() -> f64 {
    let since = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap();
    (since.as_secs() % 86_400) as f64 + f64::from(since.subsec_nanos()) * 1e-9
}

/// Whether `at` came before `of`: two times of day less than half a day apart.
fn came_before(at: f64, of: f64) -> bool {
    (at - of).rem_euclid(86_400.0) > 43_200.0
}

fn unix_millis() -> i64 {
    std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_millis() as i64
}

/// What a listener of the test's was sent: when, and the body.
type Requests = std::sync::Arc<std::sync::Mutex<Vec<(f64, serde_json::Value)>>>;

/// Listen on `port`, recording each request. With `embeds`, answer as a `custom_http` embedding
/// provider, one vector of four numbers for each input; else answer 200 and nothing.
async fn requests_on(port: u16, embeds: bool) -> Requests {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let listener = tokio::net::TcpListener::bind(("127.0.0.1", port)).await.unwrap();
    let requests = Requests::default();
    let record = std::sync::Arc::clone(&requests);
    tokio::spawn(async move {
        loop {
            let Ok((mut stream, _)) = listener.accept().await else { return };
            let record = std::sync::Arc::clone(&record);
            tokio::spawn(async move {
                let mut request = Vec::new();
                let mut chunk = [0u8; 4096];
                let body = loop {
                    let Ok(read) = stream.read(&mut chunk).await else { return };
                    if read == 0 {
                        return;
                    }
                    request.extend_from_slice(&chunk[..read]);
                    let Some(head) = request.windows(4).position(|w| w == b"\r\n\r\n") else {
                        continue;
                    };
                    let length = String::from_utf8_lossy(&request[..head])
                        .lines()
                        .find_map(|line| {
                            line.to_ascii_lowercase()
                                .strip_prefix("content-length:")
                                .and_then(|value| value.trim().parse::<usize>().ok())
                        })
                        .unwrap_or(0);
                    if request.len() >= head + 4 + length {
                        break serde_json::from_slice::<serde_json::Value>(&request[head + 4..])
                            .unwrap_or_default();
                    }
                };
                let answer = if embeds {
                    let inputs = body["input"].as_array().map_or(0, Vec::len);
                    serde_json::json!({ "embeddings": vec![[0.1, 0.2, 0.3, 0.4]; inputs] })
                        .to_string()
                } else {
                    String::new()
                };
                record.lock().unwrap().push((seconds_of_day(), body));
                let response = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\n\
                     Content-Length: {}\r\nConnection: close\r\n\r\n{answer}",
                    answer.len()
                );
                let _ = stream.write_all(response.as_bytes()).await;
            });
        }
    });
    requests
}

/// The `_id`s of the documents whose events a webhook receiver has been sent.
fn delivered_ids(webhooks: &Requests) -> std::collections::BTreeSet<i64> {
    webhooks
        .lock()
        .unwrap()
        .iter()
        .flat_map(|(_, body)| body["events"].as_array().cloned().unwrap_or_default())
        .filter_map(|event| event["documentKey"]["_id"].as_i64())
        .collect()
}

/// How many `invalidate` events a webhook receiver has been sent.
fn invalidates_sent(webhooks: &Requests) -> usize {
    webhooks
        .lock()
        .unwrap()
        .iter()
        .flat_map(|(_, body)| body["events"].as_array().cloned().unwrap_or_default())
        .filter(|event| event["operationType"] == "invalidate")
        .count()
}

/// The texts an embedding provider has been asked for.
fn embedded_texts(embeddings: &Requests) -> std::collections::BTreeSet<String> {
    embeddings
        .lock()
        .unwrap()
        .iter()
        .flat_map(|(_, body)| body["input"].as_array().cloned().unwrap_or_default())
        .filter_map(|text| text.as_str().map(str::to_string))
        .collect()
}

fn owed_texts_were_embedded(embeddings: &Requests) -> bool {
    let texts = embedded_texts(embeddings);
    ["first note", "second note"].iter().all(|owed| texts.iter().any(|text| text.contains(owed)))
}

async fn posted(
    client: &reqwest::Client,
    node: &Node,
    token: &str,
    path: &str,
    body: serde_json::Value,
) {
    let res = client.post(node.url(path)).bearer_auth(token).json(&body).send().await.unwrap();
    let status = res.status();
    assert!(status.is_success(), "{path}: {status} {}", res.text().await.unwrap_or_default());
}

/// One answer to a client: `status error`, with the body's `reason` after it where there is one.
async fn answered(request: reqwest::RequestBuilder) -> (String, serde_json::Value) {
    match request.timeout(Duration::from_secs(3)).send().await {
        Err(_) => ("no answer".to_string(), serde_json::Value::Null),
        Ok(res) => {
            let status = res.status().as_u16();
            let body: serde_json::Value = res.json().await.unwrap_or_default();
            let mut answer = format!("{status} {}", body["error"].as_str().unwrap_or("-"));
            if let Some(reason) = body["reason"].as_str() {
                answer = format!("{answer} {reason}");
            }
            (answer, body)
        }
    }
}

/// What a client got from a node at one moment.
#[derive(Debug)]
struct Asked {
    /// When the last of the answers was in.
    at: f64,
    readyz: String,
    read: String,
    due: String,
    write: String,
    /// What the node's own topology entry says of its catching up.
    topology: Option<String>,
}

async fn ask(client: &reqwest::Client, node: &Node, token: &str, id: usize) -> Asked {
    let get = |path: &str| client.get(node.url(path)).bearer_auth(token);
    let readyz = answered(get("/readyz")).await.0;
    let read = answered(get("/v1/db/shop/coll/orders/docs/1")).await.0;
    let due = answered(get("/v1/db/shop/coll/sessions/docs/1")).await.0;
    let write = client
        .post(node.url("/v1/db/shop/coll/scratch/docs"))
        .bearer_auth(token)
        .json(&serde_json::json!({ "_id": id }));
    let write = answered(write).await.0;
    let topology = answered(get("/v1/topology")).await.1;
    let topology = topology["nodes"]
        .as_array()
        .and_then(|nodes| nodes.iter().find(|node| node["self"] == true))
        .and_then(|me| me["catchingUp"].as_str().map(str::to_string));
    Asked { at: seconds_of_day(), readyz, read, due, write, topology }
}

/// Replace `node`'s data with a restore of the backup at `from`, and leave it stopped.
fn restore_over(node: &Node, from: &std::path::Path) {
    restore_over_with(node, from, &[]);
}

/// [`restore_over`], with `extra` arguments to the restore.
fn restore_over_with(node: &Node, from: &std::path::Path, extra: &[&str]) {
    std::fs::remove_dir_all(node.dir.path().join("data")).unwrap();
    let restored = Command::new(env!("CARGO_BIN_EXE_kimmyd"))
        .arg("--config")
        .arg(node.dir.path().join("kimmy.toml"))
        .arg("restore")
        .arg("--from")
        .arg(from)
        .args(extra)
        .env("KIMMY_ROOT_PASSWORD", ROOT_PASSWORD)
        .output()
        .expect("running kimmyd restore");
    assert!(restored.status.success(), "{}", String::from_utf8_lossy(&restored.stderr));
}

async fn backup_to_file(client: &reqwest::Client, node: &Node, token: &str) -> std::path::PathBuf {
    let backup = client.get(node.url("/v1/admin/backup")).bearer_auth(token).send().await.unwrap();
    assert_eq!(backup.status(), 200);
    let path = node.dir.path().join("backup.bin");
    std::fs::write(&path, backup.bytes().await.unwrap()).unwrap();
    path
}

/// A restore of a node with work owed, whose mistaken-restore guard held it, and what it did and
/// answered until the guard passed.
struct HeldRestore {
    node: Node,
    token: String,
    _beside: Node,
    _later: Node,
    webhooks: Requests,
    embeddings: Requests,
    asked: Vec<Asked>,
}

impl HeldRestore {
    fn passed_at(&self) -> f64 {
        self.node
            .log()
            .lines()
            .find(|line| line.contains(GUARD_PASSED))
            .and_then(logged_at)
            .expect("the guard passed")
    }

    fn log_lines(&self) -> Vec<String> {
        self.node.log().lines().map(strip_ansi).collect()
    }

    /// When, and on which line, its catching-up marker cleared. A restore that passes and is not
    /// alone is marked, though its restore left it unmarked, so its own work comes after this.
    fn cleared_at(&self) -> (f64, usize) {
        let lines = self.log_lines();
        let line = lines
            .iter()
            .position(|line| line.contains("the catching-up marker was cleared"))
            .unwrap_or_else(|| panic!("it was never marked and cleared:\n{}", self.node.log()));
        (logged_at(&lines[line]).unwrap(), line)
    }

    /// Nothing the listener was sent came before the guard passed. Until then no other node holds
    /// the subscription or the vector configuration, so whatever came earlier is the restore's.
    fn assert_nothing_before_the_pass(&self, what: &str, requests: &Requests) {
        let passed = self.passed_at();
        for (at, body) in requests.lock().unwrap().iter() {
            assert!(
                !came_before(*at, passed),
                "{what} was sent {:.3} s before the guard passed: {body}",
                (passed - at).rem_euclid(86_400.0)
            );
        }
    }

    /// The line of the restore's log that names an expiry of the due document, if any.
    fn expiry_line(&self) -> Option<usize> {
        self.log_lines()
            .iter()
            .position(|line| line.contains("expired documents") && line.contains("sessions"))
    }

    /// The premise of every row on a held restore: there was a hold to speak of. Asked after what
    /// the row is about, so that work done by a held host is what fails it.
    fn assert_it_was_held(&self) {
        let listening = self
            .node
            .log()
            .lines()
            .find(|line| line.contains(LISTENING))
            .and_then(logged_at)
            .expect("its listener served");
        let held = seconds_from(listening, self.passed_at());
        assert!(held >= 10.0, "PREMISE: the guard held the restore {held:.3} s, not 10");
    }
}

/// Restore a node that owes a webhook two events, an embedding provider two notes and a TTL index
/// one expiry, and start it where its guard holds it. With `marked` the restore keeps its
/// catching-up marker; without, the marker is removed, as a restore that stopped between
/// publishing the store and writing it leaves things.
///
/// The restore's only seed is a member that has never had its data. After 20 s a third node joins
/// that member, which has then met somebody, so that its answer can count for a guard that asks
/// for one that does. The restore is asked as a client would ask until its guard passes.
async fn held_restore(client: &reqwest::Client, marked: bool) -> HeldRestore {
    held_restore_for(client, marked, Duration::from_secs(20), "").await
}

/// [`held_restore`], the third node joining after `release_after`, and the restore alone given
/// the lines `storage` in its `[storage]` section.
async fn held_restore_for(
    client: &reqwest::Client,
    marked: bool,
    release_after: Duration,
    storage: &str,
) -> HeldRestore {
    let (pa, pm, pn) = (ports::choose(), ports::choose(), ports::choose());
    let (hook_port, provider_port) = (ports::choose(), ports::choose());
    // The node the backup is of, and the member beside the restore, each seed only themselves: a
    // new member whose seeds name another is not ready until it has caught up (ADR-202).
    let mut a = Node::spawn_with("node-a", pa, &[pa], HELD_VECTOR);
    a.wait_ready(client).await;
    let token = a.login(client).await;
    for name in ["orders", "notes", "sessions", "scratch"] {
        let body = serde_json::json!({ "name": name });
        posted(client, &a, &token, "/v1/db/shop/collections", body).await;
    }
    let hook = serde_json::json!({ "url": format!("http://127.0.0.1:{hook_port}/hook") });
    posted(client, &a, &token, "/v1/db/shop/coll/orders/webhooks", hook).await;
    let embedding = serde_json::json!({
        "fields": ["title"],
        "provider": {
            "kind": "custom_http",
            "endpoint": format!("http://127.0.0.1:{provider_port}/embed"),
        },
        "dim": 4
    });
    posted(client, &a, &token, "/v1/db/shop/coll/notes/vector", embedding).await;
    for (id, title) in [(1, "first note"), (2, "second note")] {
        let order = serde_json::json!({ "_id": id, "item": "widget" });
        posted(client, &a, &token, "/v1/db/shop/coll/orders/docs", order).await;
        let note = serde_json::json!({ "_id": id, "title": title });
        posted(client, &a, &token, "/v1/db/shop/coll/notes/docs", note).await;
    }
    let ttl = serde_json::json!({
        "name": "ttl_seen",
        "fields": [{ "path": "seen" }],
        "expireAfterSeconds": 1,
    });
    posted(client, &a, &token, "/v1/db/shop/coll/sessions/indexes", ttl).await;
    let due = unix_millis() + 10_000;
    let session = serde_json::json!({ "_id": 1, "seen": { "$date": due } });
    posted(client, &a, &token, "/v1/db/shop/coll/sessions/docs", session).await;
    let backup = backup_to_file(client, &a, &token).await;
    let held = client.get(a.url("/v1/db/shop/coll/sessions/docs/1")).bearer_auth(&token);
    assert_eq!(answered(held).await.0, "200 -", "PREMISE: the backup holds the document");
    a.signal("TERM");
    a.wait_exit(Duration::from_secs(60));

    let beside = Node::spawn_with("node-m", pm, &[pm], HELD_VECTOR);
    beside.wait_ready(client).await;
    while unix_millis() < due + 3_000 {
        tokio::time::sleep(POLL).await;
    }

    restore_over(&a, &backup);
    let marker = a.dir.path().join("data").join("kimmy.catching-up");
    assert!(marker.exists(), "PREMISE: a restore writes the catching-up marker");
    if !marked {
        std::fs::remove_file(&marker).unwrap();
    }
    let config_path = a.dir.path().join("kimmy.toml");
    let mut config = std::fs::read_to_string(&config_path).unwrap();
    for (was, is) in [
        (format!("seeds = [\"127.0.0.1:{pa}\"]"), format!("seeds = [\"127.0.0.1:{pm}\"]")),
        ("worker_enabled = false".to_string(), "worker_enabled = true".to_string()),
        ("ttl_interval_secs = 1".to_string(), format!("ttl_interval_secs = 1\n{storage}")),
    ] {
        assert_eq!(config.matches(&was).count(), 1, "{was}: {config}");
        config = config.replace(&was, &is);
    }
    std::fs::write(&config_path, config).unwrap();

    // Only now does anything listen for what the restore's owner work would send.
    let webhooks = requests_on(hook_port, false).await;
    let embeddings = requests_on(provider_port, true).await;
    let started = std::time::Instant::now();
    a.restart_with(&[]);
    let mut later = None;
    let mut asked = Vec::new();
    while later.is_none() || !a.log().contains(GUARD_PASSED) {
        assert!(started.elapsed() < patience(), "the guard never passed:\n{}", a.log());
        if later.is_none() && started.elapsed() >= release_after {
            // Not waited for: it seeds another, so it is not ready until it has caught up.
            later = Some(Node::spawn_with("node-n", pn, &[pm], HELD_VECTOR));
        }
        asked.push(ask(client, &a, &token, asked.len()).await);
        tokio::time::sleep(POLL).await;
    }
    let later = later.expect("the loop ends only once it is spawned");
    HeldRestore { node: a, token, _beside: beside, _later: later, webhooks, embeddings, asked }
}

/// A restore its guard holds delivers no webhook: its copy of a subscription's progress is as old
/// as the backup, and the node the backup was taken from may be running.
#[tokio::test]
#[ignore = "boots real nodes; run with --ignored"]
async fn a_restore_held_by_its_guard_delivers_no_webhook() {
    let client = reqwest::Client::new();
    let run = held_restore(&client, false).await;
    eventually("both owed events to be delivered", || {
        let all = delivered_ids(&run.webhooks) == std::collections::BTreeSet::from([1, 2]);
        async move { all }
    })
    .await;
    run.assert_nothing_before_the_pass("a webhook", &run.webhooks);
    run.assert_it_was_held();
}

/// A restore its guard holds expires nothing: its copy of a document may be older than the one the
/// node it was taken from has since refreshed, and its delete would be the newer write.
#[tokio::test]
#[ignore = "boots real nodes; run with --ignored"]
async fn a_restore_held_by_its_guard_expires_nothing() {
    let client = reqwest::Client::new();
    let run = held_restore(&client, false).await;
    eventually("the due document to be gone once the guard has passed", || {
        let request =
            client.get(run.node.url("/v1/db/shop/coll/sessions/docs/1")).bearer_auth(&run.token);
        async move { answered(request).await.0 == "404 not_found" }
    })
    .await;
    // Waited for on its own: the member beside it gets the TTL index from it after the pass, and
    // may delete the document while the restore is still marked.
    eventually("the marker its pass gave it to have cleared", || {
        let cleared = run.node.log().contains("the catching-up marker was cleared");
        async move { cleared }
    })
    .await;
    // The order of two lines of one log, so no clock is compared.
    let passed = run.log_lines().iter().position(|line| line.contains(GUARD_PASSED)).unwrap();
    if let Some(expired) = run.expiry_line() {
        assert!(
            expired > passed,
            "the restore expired the document before its guard passed:\n{}",
            run.node.log()
        );
    }
    run.assert_it_was_held();
    let (_, cleared) = run.cleared_at();
    if let Some(expired) = run.expiry_line() {
        assert!(expired > cleared, "expired while marked:\n{}", run.node.log());
    }
}

/// A restore its guard holds asks no embedding provider for anything, and embeds what is owed once
/// the guard has passed.
#[tokio::test]
#[ignore = "boots real nodes; run with --ignored"]
async fn a_restore_held_by_its_guard_embeds_nothing() {
    let client = reqwest::Client::new();
    let run = held_restore(&client, false).await;
    // Past the worker's thirty-second settle of an ownership it has gained.
    eventually("the owed notes to be embedded", || {
        let all = owed_texts_were_embedded(&run.embeddings);
        async move { all }
    })
    .await;
    run.assert_nothing_before_the_pass("an embedding request", &run.embeddings);
    run.assert_it_was_held();
    let (cleared, _) = run.cleared_at();
    for (at, body) in run.embeddings.lock().unwrap().iter() {
        assert!(!came_before(*at, cleared), "embedded while marked: {body}");
    }
}

/// A restore its guard holds serves no client, with no catching-up marker to say so: it may be
/// about to halt, and a write it acknowledged would be lost with it. It is refused by name, and
/// the topology marks it so that a client routing by it goes elsewhere.
#[tokio::test]
#[ignore = "boots real nodes; run with --ignored"]
async fn a_restore_held_by_its_guard_refuses_its_clients() {
    let client = reqwest::Client::new();
    let run = held_restore(&client, false).await;
    let passed = run.passed_at();
    let early: Vec<&Asked> =
        run.asked.iter().filter(|asked| came_before(asked.at, passed)).collect();
    for asked in &early {
        for answer in [&asked.readyz, &asked.read, &asked.due, &asked.write] {
            assert!(
                answer == "no answer" || answer.starts_with("503"),
                "served while its guard held it: {asked:?}"
            );
        }
    }
    let refused = early
        .iter()
        .filter(|asked| {
            asked.readyz == "503 catching_up restore_guard"
                && asked.read == "503 catching_up"
                && asked.write == "503 catching_up"
        })
        .count();
    assert!(refused >= 5, "refused by name {refused} times:\n{early:#?}");
    let marked: Vec<&String> = early.iter().filter_map(|asked| asked.topology.as_ref()).collect();
    assert!(
        !marked.is_empty() && marked.iter().all(|state| *state == "restore_guard"),
        "the topology marks it: {marked:?}"
    );
    run.assert_it_was_held();
    eventually("the restore to serve once its guard has passed", || {
        let ready = client.get(run.node.url("/readyz"));
        let write = client
            .post(run.node.url("/v1/db/shop/coll/scratch/docs"))
            .bearer_auth(&run.token)
            .json(&serde_json::json!({ "_id": "after the pass" }));
        async move { answered(ready).await.0 == "200 -" && answered(write).await.0 == "200 -" }
    })
    .await;
}

/// The control of the four rows above: a restore that keeps its marker does no owner work while
/// its guard holds it, by the marker alone. What only it can do, it does after the marker clears:
/// it is the one node whose worker embeds, and the expiry its own log names is its own.
#[tokio::test]
#[ignore = "boots real nodes; run with --ignored"]
async fn a_marked_restore_held_by_its_guard_does_no_owner_work() {
    let client = reqwest::Client::new();
    let run = held_restore(&client, true).await;
    eventually("the owed notes to be embedded", || {
        let all = owed_texts_were_embedded(&run.embeddings);
        async move { all }
    })
    .await;
    run.assert_nothing_before_the_pass("a webhook", &run.webhooks);
    run.assert_nothing_before_the_pass("an embedding request", &run.embeddings);
    let log = run.node.log();
    let cleared = log
        .lines()
        .find(|line| line.contains("the catching-up marker was cleared"))
        .and_then(logged_at)
        .expect("the marker cleared");
    for (at, body) in run.embeddings.lock().unwrap().iter() {
        assert!(!came_before(*at, cleared), "embedded while marked: {body}");
    }
    let lines = run.log_lines();
    let cleared_line =
        lines.iter().position(|line| line.contains("the catching-up marker was cleared")).unwrap();
    if let Some(expired) = run.expiry_line() {
        assert!(expired > cleared_line, "expired while marked:\n{log}");
    }
    run.assert_it_was_held();
}

/// RET: a restore held for longer than its retention, and a retention pass besides, still
/// delivers what it owes once it is let in and has caught up, and its subscription stands. Its
/// position in the history is as old as its backup, and a pass during the hold, or straight after
/// it, would remove what lies beyond that position, and its receiver would be told to read again.
///
/// E1: no member stops a subscription, so the old check for a stop could never fail. The wait
/// ends on the owed events delivered, or on any `invalidate` sent, so that a needless read-again
/// fails at a CLAIM and not at the wait's deadline. CLAIMS: no `invalidate` is sent; documents 1
/// and 2 are delivered; the listing holds the subscription.
#[tokio::test]
#[ignore = "boots real nodes and waits a minute; run with --ignored"]
async fn a_restore_held_longer_than_its_retention_still_delivers_what_it_owes() {
    let client = reqwest::Client::new();
    // A pass every 15 s, which is longer than the restore takes to clear and its dispatcher to
    // run once, over a history kept 20 s; and a hold longer than the two together.
    let retention = "gc_interval_secs = 15\noplog_retention_secs = 20";
    let run = held_restore_for(&client, true, Duration::from_secs(40), retention).await;
    let owed = std::collections::BTreeSet::from([1, 2]);
    eventually("the owed events to be delivered, or an `invalidate` to be sent", || {
        let either = delivered_ids(&run.webhooks) == owed || invalidates_sent(&run.webhooks) > 0;
        async move { either }
    })
    .await;
    assert_eq!(
        invalidates_sent(&run.webhooks),
        0,
        "CLAIM: no `invalidate` is sent:\n{}",
        run.node.log()
    );
    assert_eq!(delivered_ids(&run.webhooks), owed, "CLAIM: documents 1 and 2 are delivered");
    // The listing is the restore's, so it is read once the restore serves. The owed events can be
    // delivered before that: while its catching-up marker is set the restore owns no subscription
    // (ADR-202), and the member that delivers them is one that has caught up.
    eventually("the restore to serve once it has caught up", || {
        let ready = client.get(run.node.url("/readyz"));
        async move { answered(ready).await.0 == "200 -" }
    })
    .await;
    let hooks = client.get(run.node.url("/v1/db/shop/coll/orders/webhooks"));
    let (status, hooks) = answered(hooks.bearer_auth(&run.token)).await;
    assert_eq!(status, "200 -", "{hooks}");
    assert_eq!(hooks["count"], 1, "CLAIM: the listing holds the subscription: {hooks}");
    run.assert_nothing_before_the_pass("a webhook", &run.webhooks);
    let listening = run.node.log().lines().find(|l| l.contains(LISTENING)).and_then(logged_at);
    let held = seconds_from(listening.unwrap(), run.passed_at());
    assert!(held >= 36.0, "PREMISE: held {held:.3} s, not past the retention and a pass");
}

/// With membership off there is no guard (ADR-274), so nothing holds a restore: with a marker
/// that does not gate it, its seeds naming only itself, it serves at once.
#[tokio::test]
#[ignore = "boots a real node; run with --ignored"]
async fn a_restore_with_membership_off_is_not_held() {
    let client = reqwest::Client::new();
    let pa = ports::choose();
    let mut a = Node::spawn_configured("node-a", pa, &[pa], "", 1, "membership = false");
    a.wait_ready(&client).await;
    let token = a.login(&client).await;
    let body = serde_json::json!({ "name": "orders" });
    posted(&client, &a, &token, "/v1/db/shop/collections", body).await;
    let backup = backup_to_file(&client, &a, &token).await;
    a.signal("TERM");
    a.wait_exit(Duration::from_secs(60));
    restore_over(&a, &backup);
    a.restart_with(&[]);
    a.wait_ready(&client).await;
    let order = serde_json::json!({ "_id": 1 });
    posted(&client, &a, &token, "/v1/db/shop/coll/orders/docs", order).await;
}

// ---------------------------------------------------------------------------
// The restore's verdict, in daemons (ADR-274)
// ---------------------------------------------------------------------------

/// Replace `was`, which `node`'s configuration holds once, by `is`.
fn reconfigure(node: &Node, was: &str, is: &str) {
    let path = node.dir.path().join("kimmy.toml");
    let config = std::fs::read_to_string(&path).unwrap();
    assert_eq!(config.matches(was).count(), 1, "{was}: {config}");
    std::fs::write(&path, config.replace(was, is)).unwrap();
}

/// A node's `seeds` line, as the harness writes it.
fn seeds_line(ports: &[u16]) -> String {
    let list = ports.iter().map(|p| format!("\"127.0.0.1:{p}\"")).collect::<Vec<_>>();
    format!("seeds = [{}]", list.join(", "))
}

/// Give `node`, which is stopped, another cluster port.
fn move_to_port(node: &mut Node, port: u16) {
    let bind = |port: u16| format!("bind = \"127.0.0.1:{port}\"");
    reconfigure(node, &bind(node.cluster), &bind(port));
    node.cluster = port;
}

fn stop(node: &Node) {
    node.signal("TERM");
    node.wait_exit(Duration::from_secs(60));
}

/// A collection `shop.orders` on `node`, with documents 1 to `count`.
async fn some_orders(client: &reqwest::Client, node: &Node, token: &str, count: i64) {
    let body = serde_json::json!({ "name": "orders" });
    posted(client, node, token, "/v1/db/shop/collections", body).await;
    for id in 1..=count {
        let order = serde_json::json!({ "_id": id, "v": format!("order {id}") });
        posted(client, node, token, "/v1/db/shop/coll/orders/docs", order).await;
    }
}

const HELD_BY_THE_GUARD: &str = "503 catching_up restore_guard";

async fn ready_answer(client: &reqwest::Client, node: &Node) -> String {
    answered(client.get(node.url("/readyz"))).await.0
}

/// Wait until `node`'s guard has passed and let go: what the pass records is in place by then.
async fn let_through(client: &reqwest::Client, node: &Node) {
    eventually("its guard to pass and let go", || {
        let client = client.clone();
        async move {
            node.log().contains(GUARD_PASSED)
                && ready_answer(&client, node).await != HELD_BY_THE_GUARD
        }
    })
    .await;
}

/// Wait for a started restore to answer that its guard holds it. A guard that passes it first
/// fails here, at what it answers.
async fn waits_for_its_guard(client: &reqwest::Client, node: &Node) {
    eventually("the restore to be held or to be let through", || {
        let (client, node) = (client.clone(), node);
        async move {
            node.log().contains(GUARD_PASSED)
                || ready_answer(&client, node).await == HELD_BY_THE_GUARD
        }
    })
    .await;
    assert!(
        !node.log().contains(GUARD_PASSED),
        "its guard passed it, when nothing should have decided:\n{}",
        node.log()
    );
}

/// For `during`, the restore stays held: no passage of time passes it.
async fn stays_held(client: &reqwest::Client, node: &Node, during: Duration) {
    waits_for_its_guard(client, node).await;
    let until = std::time::Instant::now() + during;
    while std::time::Instant::now() < until {
        assert_eq!(ready_answer(client, node).await, HELD_BY_THE_GUARD, "{}", node.log());
        assert!(!node.log().contains(GUARD_PASSED), "passed by time:\n{}", node.log());
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
}

/// What a client's write is answered, as `status error`.
async fn write_answer(client: &reqwest::Client, node: &Node, token: &str) -> String {
    let write = client
        .post(node.url("/v1/db/shop/coll/orders/docs"))
        .bearer_auth(token)
        .json(&serde_json::json!({ "v": "a client's" }));
    answered(write).await.0
}

/// Whether `node` has logged that it lists a member at the cluster port `port` as up.
fn listed_up(node: &Node, port: u16) -> bool {
    let peer = format!("peer=127.0.0.1:{port} ");
    node.log().lines().map(strip_ansi).any(|l| l.contains("member up") && l.contains(&peer))
}

/// Two members that seed each other, joined, A holding some orders.
async fn two_members(client: &reqwest::Client) -> (Node, Node, String) {
    let (pa, pb) = (ports::choose(), ports::choose());
    let a = Node::spawn_with("node-a", pa, &[pb], "");
    let b = Node::spawn_with("node-b", pb, &[pa], "");
    a.wait_ready(client).await;
    b.wait_ready(client).await;
    eventually("gossip to form", || all_report(client, vec![&a, &b], 1)).await;
    let token = a.login(client).await;
    some_orders(client, &a, &token, 3).await;
    let token_b = b.login(client).await;
    eventually("B to hold the orders", || {
        let (client, b, token) = (client.clone(), &b, token_b.clone());
        async move { doc_v(&client, b, &token, 3).await.is_some() }
    })
    .await;
    (a, b, token)
}

/// Row 1: a restore of a running node's backup, on a port no member has seen and seeding the node
/// it was taken from, halts itself. The original is not touched.
#[tokio::test]
#[ignore = "boots a real two-node cluster; run with --ignored"]
async fn a_restore_onto_a_port_nobody_has_seen_halts_itself_and_leaves_the_original() {
    let client = reqwest::Client::new();
    let (a, b) = a_restore_of_a_live_node(&client, false, true).await;
    eventually("the restore to halt itself or be let through", || {
        let (client, b) = (client.clone(), &b);
        async move { is_halted(&client, b).await || b.log().contains(GUARD_PASSED) }
    })
    .await;
    assert!(is_halted(&client, &b).await, "the restore halted itself:\n{}", b.log());
    tokio::time::sleep(Duration::from_secs(5)).await;
    assert!(!is_halted(&client, &a).await, "the original is not halted:\n{}", a.log());
    let token = a.login(&client).await;
    let order = serde_json::json!({ "_id": "after the restore" });
    posted(&client, &a, &token, "/v1/db/shop/coll/orders/docs", order).await;
}

/// Row 2: a fourth host, a restore of A's backup on a port nobody has seen and seeding a member
/// that is not A, finds A through what that member lists, and halts itself. No member ever
/// lists it.
#[tokio::test]
#[ignore = "boots a real four-node cluster; run with --ignored"]
async fn a_restore_that_seeds_another_member_finds_the_original_and_halts() {
    let client = reqwest::Client::new();
    let (a, m, n) = three_nodes(&client).await;
    eventually("gossip to form", || all_report(&client, vec![&a, &m, &n], 2)).await;
    let token = a.login(&client).await;
    some_orders(&client, &a, &token, 3).await;
    let mut d = Node::spawn_with("node-d", ports::choose(), &[m.cluster], "");
    d.wait_ready(&client).await;
    eventually("the fourth to join", || all_report(&client, vec![&a, &m, &n, &d], 3)).await;
    let backup = backup_to_file(&client, &a, &token).await;
    stop(&d);
    move_to_port(&mut d, ports::choose());
    restore_over(&d, &backup);
    d.restart_with(&[]);
    eventually("the restore to halt itself or be let through", || {
        let (client, d) = (client.clone(), &d);
        async move { is_halted(&client, d).await || d.log().contains(GUARD_PASSED) }
    })
    .await;
    assert!(is_halted(&client, &d).await, "the restore halted itself:\n{}", d.log());
    tokio::time::sleep(Duration::from_secs(5)).await;
    for member in [&a, &m, &n] {
        assert!(!is_halted(&client, member).await, "{} is not halted", member.name);
        assert!(!listed_up(member, d.cluster), "{} listed the restore", member.name);
    }
}

/// Row 4, in daemons: seeds that refuse and that take a connection and say nothing. The restore
/// waits past any time the guard ever waited and past the catch-up wait, and refuses its clients.
#[tokio::test]
#[ignore = "boots a real node; run with --ignored"]
async fn a_restore_that_reaches_nobody_waits_and_no_time_passes_it() {
    let client = reqwest::Client::new();
    let pa = ports::choose();
    let mut a = Node::spawn_configured("node-a", pa, &[pa], "", 1, "catch_up_wait_secs = 5");
    a.wait_ready(&client).await;
    let token = a.login(&client).await;
    some_orders(&client, &a, &token, 1).await;
    let backup = backup_to_file(&client, &a, &token).await;
    stop(&a);
    restore_over(&a, &backup);
    let refusing = ports::choose();
    // Bound and never accepted from: a connection completes and nothing answers it.
    let black_hole = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let silent = black_hole.local_addr().unwrap().port();
    reconfigure(&a, &seeds_line(&[pa]), &seeds_line(&[refusing, silent]));
    a.restart_with(&[]);
    stays_held(&client, &a, Duration::from_secs(20)).await;
    assert_eq!(write_answer(&client, &a, &token).await, "503 catching_up");
}

/// Row 5: a replacement waits while a member still lists the old address, and joins soon after it
/// no longer does; a restore in place, whose listed address is its own, joins at once.
#[tokio::test]
#[ignore = "boots a real three-node cluster; run with --ignored"]
async fn a_replacement_waits_for_the_old_address_to_be_dropped_and_one_in_place_does_not() {
    let client = reqwest::Client::new();
    let (a, mut b, mut c) = three_nodes(&client).await;
    eventually("gossip to form", || all_report(&client, vec![&a, &b, &c], 2)).await;
    let token = a.login(&client).await;
    some_orders(&client, &a, &token, 3).await;
    let c_token = c.login(&client).await;
    eventually("C to hold the orders", || {
        let (client, c, token) = (client.clone(), &c, c_token.clone());
        async move { doc_v(&client, c, &token, 3).await.is_some() }
    })
    .await;
    let backup = backup_to_file(&client, &c, &c_token).await;
    let old = c.cluster;
    stop(&c);
    move_to_port(&mut c, ports::choose());
    restore_over(&c, &backup);
    c.restart_with(&[]);
    eventually("the replacement to join", || {
        let passed = c.log().contains(GUARD_PASSED);
        async move { passed }
    })
    .await;
    let down = format!("peer=127.0.0.1:{old}");
    let dropped = || {
        a.log()
            .lines()
            .map(strip_ansi)
            .find(|l| l.contains("member down") && l.contains(&down))
            .and_then(|l| logged_at(&l))
    };
    eventually("A to drop the old address", || {
        let seen = dropped().is_some();
        async move { seen }
    })
    .await;
    let at = |node: &Node, line: &str| {
        node.log().lines().find(|l| l.contains(line)).and_then(logged_at).unwrap()
    };
    let (dropped, passed) = (dropped().unwrap(), at(&c, GUARD_PASSED));
    assert!(
        came_before(at(&c, LISTENING), dropped),
        "PREMISE: A listed the old address when the replacement started"
    );
    let after = seconds_from(dropped, passed);
    assert!(after >= 0.0, "it joined {:.3} s before A dropped the old address", -after);
    assert!(after < 20.0, "it joined {after:.3} s after A dropped the old address");

    let b_token = b.login(&client).await;
    let backup = backup_to_file(&client, &b, &b_token).await;
    stop(&b);
    restore_over(&b, &backup);
    b.restart_with(&[]);
    let held = seconds_between_lines(&b, LISTENING, GUARD_PASSED).await;
    assert!(held < 5.0, "a restore in place waited {held:.3} s:\n{}", b.log());
}

/// Row 9: every member restored at once, without --replace: each waits, and says that the member
/// it asked is waiting too. With --replace on one, all join and hold the same data.
#[tokio::test]
#[ignore = "boots a real three-node cluster; run with --ignored"]
async fn a_cluster_restored_whole_waits_until_one_is_told_to_replace() {
    let client = reqwest::Client::new();
    let (pa, pb, pc) = (ports::choose(), ports::choose(), ports::choose());
    // A short catch-up wait: restored together, every member stays marked, and serves as unknown.
    let spawn = |name, port, seed| {
        Node::spawn_configured(name, port, &[seed], "", 1, "catch_up_wait_secs = 5")
    };
    let mut nodes = [spawn("node-a", pa, pb), spawn("node-b", pb, pa), spawn("node-c", pc, pa)];
    for node in &nodes {
        node.wait_ready(&client).await;
    }
    let [a, b, c] = &nodes;
    eventually("gossip to form", || all_report(&client, vec![a, b, c], 2)).await;
    let token = a.login(&client).await;
    some_orders(&client, a, &token, 3).await;
    let mut backups = Vec::new();
    for node in &nodes {
        let token = node.login(&client).await;
        eventually("every member to hold the orders", || {
            let (client, node, token) = (client.clone(), node, token.clone());
            async move { doc_v(&client, node, &token, 3).await.is_some() }
        })
        .await;
        backups.push(backup_to_file(&client, node, &token).await);
    }
    for node in &nodes {
        stop(node);
    }
    for (node, backup) in nodes.iter().zip(&backups) {
        restore_over(node, backup);
    }
    for node in &mut nodes {
        node.restart_with(&[]);
    }
    for node in &nodes {
        waits_for_its_guard(&client, node).await;
    }
    stays_held(&client, &nodes[2], Duration::from_secs(20)).await;
    for node in &nodes {
        assert!(!node.log().contains(GUARD_PASSED), "{} passed:\n{}", node.name, node.log());
        let says_so = node.log().lines().map(strip_ansi).any(|line| {
            line.contains("the mistaken-restore guard waits") && line.contains("undecided=1")
        });
        assert!(says_so, "{} says that whom it asked waits too:\n{}", node.name, node.log());
        let ready = answered(client.get(node.url("/readyz"))).await.1;
        assert_eq!(ready["waiting_on"]["undecided"], 1, "{} /readyz says it: {ready}", node.name);
    }
    stop(&nodes[0]);
    restore_over_with(&nodes[0], &backups[0], &["--replace"]);
    nodes[0].restart_with(&[]);
    for node in &nodes {
        eventually("every member to join", || {
            let passed = node.log().contains(GUARD_PASSED);
            async move { passed }
        })
        .await;
        node.wait_ready(&client).await;
    }
    // Restored together, none of them is evidence for another: each stays marked, and serves as
    // unknown once its wait has run out.
    for node in &nodes {
        eventually("each member to serve as unknown", || node.unknown(&client)).await;
    }
    tokio::time::sleep(Duration::from_secs(8)).await;
    for node in &nodes {
        assert!(node.unknown(&client).await, "{} stays marked:\n{}", node.name, node.log());
    }
    let mut tokens = Vec::new();
    for node in &nodes {
        tokens.push(node.login(&client).await);
    }
    let order = serde_json::json!({ "_id": 10, "v": "after" });
    posted(&client, &nodes[0], &tokens[0], "/v1/db/shop/coll/orders/docs", order).await;
    for (node, token) in nodes.iter().zip(&tokens) {
        eventually("the later write to reach every member", || {
            let (client, node, token) = (client.clone(), node, token.clone());
            async move { doc_v(&client, node, &token, 10).await.is_some() }
        })
        .await;
        for id in 1..=3 {
            let held = doc_v(&client, node, token, id).await;
            assert_eq!(held, Some(format!("\"order {id}\"")), "{} {id}", node.name);
        }
    }
    // The operator clears one, and the others clear against it.
    std::fs::remove_file(nodes[0].catching_up_file()).unwrap();
    for node in &nodes {
        eventually("every member to be cleared", || node.cleared(&client)).await;
    }
}

/// Row 12: a restore whose seeds name only itself asks nobody, and is answered by whoever dials
/// it. Dialled by the running original it is a restore of, it halts itself.
#[tokio::test]
#[ignore = "boots a real two-node cluster; run with --ignored"]
async fn a_restore_with_no_seed_of_its_own_halts_when_its_original_dials_it() {
    let client = reqwest::Client::new();
    let (a, mut b, token) = two_members(&client).await;
    // B's directory and port, holding a restore of A's backup that seeds only itself; A seeds it.
    let backup = backup_to_file(&client, &a, &token).await;
    stop(&b);
    restore_over(&b, &backup);
    reconfigure(&b, &seeds_line(&[a.cluster]), &seeds_line(&[b.cluster]));
    b.restart_with(&[]);
    eventually("the restore to halt itself or the original to be halted", || {
        let (client, a, b) = (client.clone(), &a, &b);
        async move { is_halted(&client, a).await || is_halted(&client, b).await }
    })
    .await;
    tokio::time::sleep(Duration::from_secs(3)).await;
    assert!(!is_halted(&client, &a).await, "the original is not halted:\n{}", a.log());
    assert!(is_halted(&client, &b).await, "the restore halted itself:\n{}", b.log());
}

/// Row 12, the other way: with nobody of its own to ask, it waits, and says so; dialled by a
/// member that is not its node, it joins, and the member that dialled it while it waited counted
/// no failure against it.
#[tokio::test]
#[ignore = "boots a real two-node cluster; run with --ignored"]
async fn a_restore_with_no_seed_of_its_own_joins_when_a_member_dials_it() {
    let client = reqwest::Client::new();
    let (a, mut b, _token) = two_members(&client).await;
    let token_b = b.login(&client).await;
    let backup = backup_to_file(&client, &b, &token_b).await;
    stop(&b);
    restore_over(&b, &backup);
    reconfigure(&b, &seeds_line(&[a.cluster]), &seeds_line(&[b.cluster]));
    b.restart_with(&[]);
    let held = seconds_between_lines(&b, LISTENING, GUARD_PASSED).await;
    eprintln!("node-b was answered by its dialler {held:.3} s after its listener served");
    // The order of two lines of one log: it said it waits, having nobody to ask, and then passed.
    let lines: Vec<String> = b.log().lines().map(strip_ansi).collect();
    let line = |needle: &str| lines.iter().position(|line| line.contains(needle));
    let waited = line("the mistaken-restore guard waits");
    assert!(
        waited.is_some_and(|waited| waited < line(GUARD_PASSED).unwrap()),
        "it waited to be answered before it passed:\n{}",
        b.log()
    );
    b.wait_ready(&client).await;
    let listening = b.log().lines().find(|l| l.contains(LISTENING)).and_then(logged_at).unwrap();
    let peer = format!("peer=127.0.0.1:{}", b.cluster);
    // Failures while B was down or still starting are before its listener served.
    for line in a.log().lines() {
        let line = strip_ansi(line);
        if line.contains("sync round failed; backing off") && line.contains(&peer) {
            let at = logged_at(&line).unwrap();
            assert!(came_before(at, listening + 1.0), "backed off while B waited: {line}");
        }
    }
}

/// Row 20: a restore whose seeds name only itself, with nobody to dial it, waits and refuses its
/// clients. Restored with --replace, it joins and serves.
#[tokio::test]
#[ignore = "boots a real node; run with --ignored"]
async fn a_restore_alone_waits_until_it_is_told_to_replace() {
    let client = reqwest::Client::new();
    let pa = ports::choose();
    let mut a = Node::spawn_with("node-a", pa, &[pa], "");
    a.wait_ready(&client).await;
    let token = a.login(&client).await;
    some_orders(&client, &a, &token, 1).await;
    let backup = backup_to_file(&client, &a, &token).await;
    stop(&a);
    restore_over(&a, &backup);
    a.restart_with(&[]);
    stays_held(&client, &a, Duration::from_secs(12)).await;
    assert_eq!(write_answer(&client, &a, &token).await, "503 catching_up");
    assert!(a.catching_up_file().exists(), "the start left its marker for the guard to decide");
    stop(&a);
    // The backup lies beside the data directory, which each restore replaces.
    restore_over_with(&a, &backup, &["--replace"]);
    // Started twice: it meets nobody, so the second start is guarded too, and `--replace`,
    // which was given for this epoch, still passes it, with whatever it wrote meanwhile.
    for start in ["the first start", "the second start"] {
        a.restart_with(&[]);
        let_through(&client, &a).await;
        assert!(!a.catching_up_file().exists(), "{start}: alone, so discarded");
        a.wait_ready(&client).await;
        let status = write_answer(&client, &a, &token).await;
        let served = status.starts_with("200") || status.starts_with("201");
        assert!(served, "{start}: it serves: {status}");
    }
}

/// Two restores of A's backup in two directories, each seeding the other and the members `m` and
/// `n`, started one after the other. `first` and `second` are stopped nodes. Each has a short
/// catch-up wait, so that whatever holds a survivor's marker, it serves within the patience.
fn start_two_restores(
    first: &mut Node,
    second: &mut Node,
    backup: &std::path::Path,
    m: u16,
    n: u16,
) {
    let (one, two) = (first.cluster, second.cluster);
    for (node, other) in [(&mut *first, two), (&mut *second, one)] {
        restore_over(node, backup);
        let path = node.dir.path().join("kimmy.toml");
        let config = std::fs::read_to_string(&path).unwrap();
        let line = config.lines().find(|l| l.starts_with("seeds = ")).unwrap().to_string();
        let seeds = seeds_line(&[other, m, n]);
        reconfigure(node, &line, &format!("{seeds}\ncatch_up_wait_secs = 10"));
    }
    first.restart_with(&[]);
    second.restart_with(&[]);
}

/// Row 17: two restores of a node whose original is gone: exactly one ends up serving, and never
/// are both halted. Two that decide at once may both join, and containment then halts the older.
#[tokio::test]
#[ignore = "boots a real four-node cluster; run with --ignored"]
async fn of_two_restores_of_a_lost_node_exactly_one_ends_up_serving() {
    let client = reqwest::Client::new();
    let (mut a, m, n) = three_nodes(&client).await;
    eventually("gossip to form", || all_report(&client, vec![&a, &m, &n], 2)).await;
    let token = a.login(&client).await;
    some_orders(&client, &a, &token, 3).await;
    // The second restore's directory and port: of a node that seeds only itself and never joins.
    // One that had joined would leave the survivor holding its marker for a member that is gone,
    // for the catch-up wait, which outlasts this harness's patience.
    let pe = ports::choose();
    let mut e = Node::spawn_with("node-e", pe, &[pe], "");
    e.wait_ready(&client).await;
    let backup = backup_to_file(&client, &a, &token).await;
    // Held in E's directory as well, since A's is replaced.
    let kept = e.dir.path().join("a-backup.bin");
    std::fs::copy(&backup, &kept).unwrap();
    stop(&a);
    stop(&e);
    start_two_restores(&mut a, &mut e, &kept, m.cluster, n.cluster);
    eventually("one of the two to be halted and the other to serve", || {
        let (client, a, e) = (client.clone(), &a, &e);
        async move {
            let (one, two) = (ready_answer(&client, a).await, ready_answer(&client, e).await);
            let halted = |answer: &str| answer.starts_with("503 halted");
            (halted(&one) && two == "200 -") || (halted(&two) && one == "200 -")
        }
    })
    .await;
    tokio::time::sleep(Duration::from_secs(8)).await;
    let halted = [is_halted(&client, &a).await, is_halted(&client, &e).await];
    assert_eq!(halted.iter().filter(|h| **h).count(), 1, "never both: {halted:?}");
    for member in [&m, &n] {
        assert!(!is_halted(&client, member).await, "{} is not halted", member.name);
    }
}

/// Row 18: two restores of a node whose original runs: both halt, and the original is untouched.
#[tokio::test]
#[ignore = "boots a real five-node cluster; run with --ignored"]
async fn two_restores_of_a_running_node_both_halt() {
    let client = reqwest::Client::new();
    let (a, m, n) = three_nodes(&client).await;
    eventually("gossip to form", || all_report(&client, vec![&a, &m, &n], 2)).await;
    let token = a.login(&client).await;
    some_orders(&client, &a, &token, 3).await;
    let mut d = Node::spawn_with("node-d", ports::choose(), &[m.cluster], "");
    let mut e = Node::spawn_with("node-e", ports::choose(), &[m.cluster], "");
    d.wait_ready(&client).await;
    e.wait_ready(&client).await;
    eventually("all five to join", || all_report(&client, vec![&a, &m, &n, &d, &e], 4)).await;
    let backup = backup_to_file(&client, &a, &token).await;
    stop(&d);
    stop(&e);
    start_two_restores(&mut d, &mut e, &backup, m.cluster, n.cluster);
    for restore in [&d, &e] {
        eventually("each restore to halt or be let through", || {
            let client = client.clone();
            async move { is_halted(&client, restore).await || restore.log().contains(GUARD_PASSED) }
        })
        .await;
        assert!(is_halted(&client, restore).await, "{} halted:\n{}", restore.name, restore.log());
    }
    tokio::time::sleep(Duration::from_secs(5)).await;
    for member in [&a, &m, &n] {
        assert!(!is_halted(&client, member).await, "{} is not halted", member.name);
    }
    a.wait_ready(&client).await;
}

/// A restore its guard holds takes no part in membership: a member that seeds it, and so offers
/// it membership at every discovery, never lists it, and it lists nobody. Once let in it joins.
/// The member beside it has met nobody, so its answer never counts, until a third node joins it.
#[tokio::test]
#[ignore = "boots real nodes; run with --ignored"]
async fn a_held_restore_joins_no_membership_until_it_is_let_in() {
    let client = reqwest::Client::new();
    let (pa, pm, restored_at) = (ports::choose(), ports::choose(), ports::choose());
    let mut a = Node::spawn_with("node-a", pa, &[pa], "");
    a.wait_ready(&client).await;
    let token = a.login(&client).await;
    let backup = backup_to_file(&client, &a, &token).await;
    stop(&a);
    // Not waited for: it seeds another, so it is not ready while nobody it names has answered.
    let beside = Node::spawn_with("node-m", pm, &[restored_at], "");
    move_to_port(&mut a, restored_at);
    restore_over(&a, &backup);
    reconfigure(&a, &seeds_line(&[pa]), &seeds_line(&[pm]));
    a.restart_with(&[]);
    stays_held(&client, &a, Duration::from_secs(20)).await;
    assert!(!listed_up(&beside, restored_at), "listed while held:\n{}", beside.log());
    assert!(!listed_up(&a, pm), "the held restore listed a member:\n{}", a.log());
    // Not waited for either.
    let _later = Node::spawn_with("node-n", ports::choose(), &[pm], "");
    eventually("the restore to be let in and listed", || {
        let both = a.log().contains(GUARD_PASSED) && listed_up(&beside, restored_at);
        async move { both }
    })
    .await;
}

/// A restore whose seeds name only itself, in a cluster where the others know each other: it
/// joins no membership while held, so nobody lists it, and the member whose seeds name its address
/// dials it all the same. It is answered by that dial and needs no --replace.
#[tokio::test]
#[ignore = "boots a real three-node cluster; run with --ignored"]
async fn a_restore_with_no_seed_joins_three_members_by_a_members_dial() {
    let client = reqwest::Client::new();
    let (pa, pb, pc) = (ports::choose(), ports::choose(), ports::choose());
    let a = Node::spawn_with("node-a", pa, &[pb], "");
    let b = Node::spawn_with("node-b", pb, &[pa, pc], "");
    let mut c = Node::spawn_with("node-c", pc, &[pa], "");
    for node in [&a, &b, &c] {
        node.wait_ready(&client).await;
    }
    eventually("gossip to form", || all_report(&client, vec![&a, &b, &c], 2)).await;
    let token = c.login(&client).await;
    let backup = backup_to_file(&client, &c, &token).await;
    stop(&c);
    // Only once the two have dropped it: a member still listed would be dialled as a member.
    eventually("the others to drop it", || all_report(&client, vec![&a, &b], 1)).await;
    restore_over(&c, &backup);
    reconfigure(&c, &seeds_line(&[pa]), &seeds_line(&[pc]));
    c.restart_with(&[]);
    eventually("the restore to be let in", || {
        let passed = c.log().contains(GUARD_PASSED);
        async move { passed }
    })
    .await;
    c.wait_ready(&client).await;
    eventually("it to join the others", || all_report(&client, vec![&a, &b, &c], 2)).await;
}

/// The `since` line of `node`'s catching-up marker, if it has one: when it was written.
fn marker_since(node: &Node) -> Option<String> {
    let text = std::fs::read_to_string(node.catching_up_file()).ok()?;
    text.lines().find(|line| line.starts_with("since")).map(str::to_string)
}

/// Where in `node`'s log, from line `from` on, a line holds `needle`.
fn line_from(node: &Node, from: usize, needle: &str) -> Option<usize> {
    let lines: Vec<String> = node.log().lines().map(strip_ansi).collect();
    lines.iter().skip(from).position(|line| line.contains(needle)).map(|at| at + from)
}

/// A restore whose seeds name only itself keeps the marker its restore wrote for as long as its
/// guard holds it. Answered by a dialler it is not alone, so the marker stays on after the pass,
/// and clears as any member's does, against a member that it covers.
#[tokio::test]
#[ignore = "boots a real two-node cluster; run with --ignored"]
async fn a_restore_with_no_seed_keeps_its_marker_until_it_has_caught_up() {
    let client = reqwest::Client::new();
    let (mut a, mut b, _token) = two_members(&client).await;
    let token_b = b.login(&client).await;
    let backup = backup_to_file(&client, &b, &token_b).await;
    stop(&b);
    // Stopped too, so that nobody can answer while the marker is read.
    stop(&a);
    restore_over(&b, &backup);
    let written = marker_since(&b).expect("PREMISE: a restore writes the marker");
    reconfigure(&b, &seeds_line(&[a.cluster]), &seeds_line(&[b.cluster]));
    b.restart_with(&[]);
    waits_for_its_guard(&client, &b).await;
    assert_eq!(marker_since(&b), Some(written), "its own, while it waits:\n{}", b.log());
    a.restart_with(&[]);
    let_through(&client, &b).await;
    eventually("it to have caught up", || b.cleared(&client)).await;
    let passed = line_from(&b, 0, GUARD_PASSED).unwrap();
    let cleared = line_from(&b, 0, "the catching-up marker was cleared").unwrap();
    assert!(cleared > passed, "cleared only after the pass:\n{}", b.log());
    let by = b.log().lines().map(strip_ansi).nth(cleared).unwrap();
    assert!(by.contains("dominance"), "cleared as any member's is: {by}");
}

/// `--replace` over the only other host, the original still running: its answer is this node's
/// own, so the restore is alone. The marker is discarded at the pass, and the original is told
/// and halts. With `seeds_itself` the restore's seeds name only itself, and else the original.
async fn a_replace_over_the_only_other_host_is_alone(seeds_itself: bool) {
    let client = reqwest::Client::new();
    let (a, mut b, token) = two_members(&client).await;
    let backup = backup_to_file(&client, &a, &token).await;
    stop(&b);
    restore_over_with(&b, &backup, &["--replace"]);
    if seeds_itself {
        reconfigure(&b, &seeds_line(&[a.cluster]), &seeds_line(&[b.cluster]));
    }
    b.restart_with(&[]);
    let_through(&client, &b).await;
    assert!(!b.catching_up_file().exists(), "alone, so discarded:\n{}", b.log());
    b.wait_ready(&client).await;
    eventually("the original to be told and halt", || is_halted(&client, &a)).await;
    assert!(!is_halted(&client, &b).await, "{}", b.log());
}

#[tokio::test]
#[ignore = "boots a real two-node cluster; run with --ignored"]
async fn a_replace_that_seeds_only_itself_over_the_only_other_host_is_alone() {
    a_replace_over_the_only_other_host_is_alone(true).await;
}

#[tokio::test]
#[ignore = "boots a real two-node cluster; run with --ignored"]
async fn a_replace_that_seeds_the_original_it_takes_over_is_alone() {
    a_replace_over_the_only_other_host_is_alone(false).await;
}

/// The cut: a restore under `--replace` whose seeds name members that do not answer is not alone.
/// It keeps its marker and, once its wait has run out, serves as unknown with its owner work off:
/// it does not expire the backup's copy of a document the cluster has since refreshed. When the
/// link returns it catches up and clears, and the refreshed copy is the one that stands.
#[tokio::test]
#[ignore = "boots a real two-node cluster; run with --ignored"]
async fn a_restore_cut_off_under_replace_keeps_its_marker_and_expires_nothing_stale() {
    let client = reqwest::Client::new();
    let (a, mut b, token) = two_members(&client).await;
    let sessions = serde_json::json!({ "name": "sessions" });
    posted(&client, &a, &token, "/v1/db/shop/collections", sessions).await;
    let ttl = serde_json::json!({
        "name": "ttl_seen",
        "fields": [{ "path": "seen" }],
        "expireAfterSeconds": 1,
    });
    posted(&client, &a, &token, "/v1/db/shop/coll/sessions/indexes", ttl).await;
    let due = unix_millis() + 30_000;
    let session = serde_json::json!({ "_id": 1, "seen": { "$date": due } });
    posted(&client, &a, &token, "/v1/db/shop/coll/sessions/docs", session).await;
    let doc = "/v1/db/shop/coll/sessions/docs/1";
    let token_b = b.login(&client).await;
    eventually("B to hold the session", || {
        let request = client.get(b.url(doc)).bearer_auth(&token_b);
        async move { answered(request).await.0 == "200 -" }
    })
    .await;
    let backup = backup_to_file(&client, &b, &token_b).await;
    stop(&b);
    let refreshed = unix_millis() + 3_600_000;
    let put = client
        .put(a.url(doc))
        .bearer_auth(&token)
        .json(&serde_json::json!({ "seen": { "$date": refreshed } }));
    assert_eq!(answered(put).await.0, "200 -", "PREMISE: refreshed on A");
    assert!(unix_millis() < due, "PREMISE: refreshed before it fell due");
    let kept = answered(client.get(a.url(doc)).bearer_auth(&token)).await.1["seen"].clone();

    // On a port nobody knows, and seeding two addresses that nothing answers on.
    move_to_port(&mut b, ports::choose());
    restore_over_with(&b, &backup, &["--replace"]);
    let silent = [ports::choose(), ports::choose()];
    let cut = format!("{}\ncatch_up_wait_secs = 5", seeds_line(&silent));
    reconfigure(&b, &seeds_line(&[a.cluster]), &cut);
    b.restart_with(&[]);
    let_through(&client, &b).await;
    eventually("it to serve as unknown", || b.unknown(&client)).await;
    while unix_millis() < due + 5_000 {
        tokio::time::sleep(POLL).await;
    }
    let token_b = b.login(&client).await;
    let stale = answered(client.get(b.url(doc)).bearer_auth(&token_b)).await.0;
    assert_eq!(stale, "200 -", "the backup's copy was not expired:\n{}", b.log());
    assert!(b.unknown(&client).await, "still marked:\n{}", b.log());

    stop(&b);
    reconfigure(&b, &cut, &seeds_line(&[a.cluster]));
    b.restart_with(&[]);
    let_through(&client, &b).await;
    eventually("it to have caught up", || b.cleared(&client)).await;
    let token_b = b.login(&client).await;
    tokio::time::sleep(Duration::from_secs(3)).await;
    for (node, token) in [(&a, &token), (&b, &token_b)] {
        let (status, body) = answered(client.get(node.url(doc)).bearer_auth(token)).await;
        assert_eq!(status, "200 -", "{} holds it", node.name);
        assert_eq!(body["seen"], kept, "{} holds the refreshed copy", node.name);
    }
}

/// M3: a restore that passed as alone is marked again at its first handshake with another node,
/// and clears as any member does once it has caught up.
#[tokio::test]
#[ignore = "boots a real two-node cluster; run with --ignored"]
async fn a_restore_that_passed_alone_is_marked_again_when_a_member_meets_it() {
    let client = reqwest::Client::new();
    let (mut a, mut b, token) = two_members(&client).await;
    let backup = backup_to_file(&client, &a, &token).await;
    // Written after the backup, on B alone: nothing of A's own origin is lost to the restore, so
    // no replay of it can mark it.
    let token_b = b.login(&client).await;
    let order = serde_json::json!({ "_id": 4, "v": "order 4" });
    posted(&client, &b, &token_b, "/v1/db/shop/coll/orders/docs", order).await;
    stop(&a);
    stop(&b);
    restore_over_with(&a, &backup, &["--replace"]);
    reconfigure(&a, &seeds_line(&[b.cluster]), &seeds_line(&[a.cluster]));
    a.restart_with(&[]);
    let_through(&client, &a).await;
    assert!(!a.catching_up_file().exists(), "PREMISE: alone at its pass:\n{}", a.log());
    a.wait_ready(&client).await;
    // Before B is started: once A is marked it may refuse a login.
    let token = a.login(&client).await;
    let after_pass = a.log().lines().count();
    b.restart_with(&[]);
    eventually("A to hold what B wrote", || {
        let (client, a, token) = (client.clone(), &a, token.clone());
        async move { doc_v(&client, a, &token, 4).await.is_some() }
    })
    .await;
    let set = line_from(&a, after_pass, "the catching-up marker was set")
        .unwrap_or_else(|| panic!("marked again when B met it:\n{}", a.log()));
    eventually("it to have caught up", || a.cleared(&client)).await;
    let cleared = line_from(&a, set, "the catching-up marker was cleared");
    assert!(cleared.is_some(), "and cleared after that:\n{}", a.log());
}

/// M4: a marker kept at a pass is still there after a restart of a member that has met a peer,
/// though its seeds by then name only itself.
#[tokio::test]
#[ignore = "boots a real two-node cluster; run with --ignored"]
async fn a_restart_after_meeting_a_peer_keeps_the_marker() {
    let client = reqwest::Client::new();
    let (mut a, b, token) = two_members(&client).await;
    let backup = backup_to_file(&client, &a, &token).await;
    stop(&a);
    restore_over(&a, &backup);
    // A dials nobody it could clear against: only B's dials reach it. The guard's question is
    // not a dial, so B still answers it.
    let refuse = format!("127.0.0.1:{}", b.cluster);
    a.restart_with(&[("KIMMY_TEST_REFUSE_DIAL", &refuse)]);
    let_through(&client, &a).await;
    // Long enough for B to have dialled it and for the meeting to be written down.
    tokio::time::sleep(Duration::from_secs(8)).await;
    assert!(a.catching_up_file().exists(), "PREMISE: kept, and nothing clears it:\n{}", a.log());
    stop(&a);
    reconfigure(&a, &seeds_line(&[b.cluster]), &seeds_line(&[a.cluster]));
    a.restart_with(&[("KIMMY_TEST_REFUSE_DIAL", &refuse)]);
    eventually("it to serve its cluster again", || {
        let serving = a.log().contains("serving cluster replication");
        async move { serving }
    })
    .await;
    tokio::time::sleep(Duration::from_secs(2)).await;
    let guarded = a.log().contains("the mistaken-restore guard");
    assert!(!guarded, "PREMISE: it has met a peer, so no guard runs:\n{}", a.log());
    assert!(a.catching_up_file().exists(), "the start kept the marker:\n{}", a.log());
}

/// What the store of `node`, which is stopped, says of its epoch: whether the store was founded
/// with it, and whether its host has met another node.
fn founded_and_met(node: &Node) -> (bool, bool) {
    let store = node.dir.path().join("data").join("kimmy.redb");
    let engine = kimmy_storage::Engine::open(&store).unwrap();
    (engine.is_founding_epoch(), engine.has_met_a_peer())
}

/// Long enough after two members have met for each to have written it down.
const MET_WRITTEN: Duration = Duration::from_secs(5);

/// Row 55: a member that founded its store writes down that it has met a peer, as a restored one
/// does, and reads it back after a restart that reaches nobody. A founder that did not would, once
/// restarted, have met nobody again: no answer of its counts for a restore until it meets
/// somebody, which it cannot where the only other member is the restore that waits for it.
#[tokio::test]
#[ignore = "boots a real two-node cluster; run with --ignored"]
async fn a_founding_member_remembers_that_it_has_met_a_peer_across_a_restart() {
    let client = reqwest::Client::new();
    let (mut a, b, _token) = two_members(&client).await;
    tokio::time::sleep(MET_WRITTEN).await;
    stop(&a);
    stop(&b);
    assert_eq!(founded_and_met(&a), (true, true), "A founded its store, and has met B");
    a.restart_with(&[]);
    a.wait_ready(&client).await;
    stop(&a);
    assert_eq!(founded_and_met(&a), (true, true), "after a restart that reached nobody");
}

/// Row 56 (M4): a member that founded its store, has been in a cluster, and is marked keeps its
/// marker across a restart, though its seeds by then name only itself: it has met a peer, so it is
/// not alone by its own record.
#[tokio::test]
#[ignore = "boots a real two-node cluster; run with --ignored"]
async fn a_founding_member_that_has_met_a_peer_keeps_its_marker_across_a_restart() {
    let client = reqwest::Client::new();
    let (mut a, b, _token) = two_members(&client).await;
    tokio::time::sleep(MET_WRITTEN).await;
    stop(&a);
    stop(&b);
    // As a replay that proved writes of its own lost would leave it.
    std::fs::write(a.catching_up_file(), "reason = \"restored\"\nsince = 1\n").unwrap();
    reconfigure(&a, &seeds_line(&[b.cluster]), &seeds_line(&[a.cluster]));
    a.restart_with(&[]);
    eventually("it to serve its cluster again", || {
        let serving = a.log().contains(LISTENING);
        async move { serving }
    })
    .await;
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert!(a.catching_up_file().exists(), "the start kept the marker:\n{}", a.log());
}

/// The number of documents of `shop.orders` that match `filter`, as `node` answers it, or `None` while it cannot.
async fn orders_matching(
    client: &reqwest::Client,
    node: &Node,
    token: &str,
    filter: serde_json::Value,
) -> Option<i64> {
    let res = client
        .post(node.url("/v1/db/shop/coll/orders/count"))
        .bearer_auth(token)
        .json(&serde_json::json!({ "filter": filter }))
        .send()
        .await
        .ok()?;
    let body: serde_json::Value = res.json().await.ok()?;
    body["count"].as_i64()
}

/// A replacing `$out` made by a member whose clock is past the bound the others keep, with two honest peers. Its stage's creation is
/// refused by both for the clock, the member learns that from their answers and refuses its own bind, so the request is answered
/// `503 clock_ahead` and no member binds anything: the collection reads as it did on every member.
#[tokio::test]
#[ignore = "boots a real three-node cluster; run with --ignored"]
async fn a_replacing_out_of_a_member_whose_clock_is_ahead_is_refused_and_binds_on_no_member() {
    let client = reqwest::Client::new();
    let (mut a, b, c) = three_nodes(&client).await;
    eventually("gossip to form", || all_report(&client, vec![&a, &b, &c], 2)).await;
    let token = a.login(&client).await;
    let created = client
        .post(a.url("/v1/db/shop/collections"))
        .bearer_auth(&token)
        .json(&serde_json::json!({ "name": "orders" }))
        .send()
        .await
        .unwrap();
    assert!(created.status().is_success(), "{:?}", created.status());
    let stored = client
        .post(a.url("/v1/db/shop/coll/orders/docs"))
        .bearer_auth(&token)
        .json(&serde_json::json!({ "_id": 1, "v": "old" }))
        .send()
        .await
        .unwrap();
    assert!(stored.status().is_success(), "{:?}", stored.status());
    eventually("the document reaches every member", || async {
        let (on_b, on_c) = (
            orders_matching(&client, &b, &token, serde_json::json!({ "v": "old" })).await,
            orders_matching(&client, &c, &token, serde_json::json!({ "v": "old" })).await,
        );
        on_b == Some(1) && on_c == Some(1)
    })
    .await;

    // The member's clock is now ten minutes ahead of the others', which keep a bound of five: what it stamps, they refuse
    let before = a.restart_with(&[("KIMMY_TEST_CLOCK_OFFSET_SECS", "600")]);
    assert!(before.success(), "{before:?}");
    a.wait_ready(&client).await;
    let token = a.login(&client).await;

    let res = client
        .post(a.url("/v1/db/shop/coll/orders/aggregate"))
        .bearer_auth(&token)
        .json(
            &serde_json::json!({ "pipeline": [{ "$set": { "v": "new" } }, { "$out": "orders" }] }),
        )
        .send()
        .await
        .unwrap();
    let status = res.status().as_u16();
    let body: serde_json::Value = res.json().await.unwrap_or_default();
    assert_eq!(status, 503, "{body}\nA's log:\n{}", a.log());
    assert_eq!(body["error"], "clock_ahead", "{body}");

    for node in [&a, &b, &c] {
        assert_eq!(
            node.gauge(&client, "kimmy_out_swaps_total").await,
            Some(0),
            "{} bound a replacing `$out` that was refused",
            node.name
        );
    }
    for node in [&b, &c] {
        assert_eq!(
            orders_matching(&client, node, &token, serde_json::json!({ "v": "old" })).await,
            Some(1),
            "{} no longer reads the collection as it was",
            node.name
        );
        assert_eq!(
            orders_matching(&client, node, &token, serde_json::json!({ "v": "new" })).await,
            Some(0),
            "{} reads the output of the refused `$out`",
            node.name
        );
    }
}

/// After a replacing `$out` swap on a quiet cluster, oplog retention collects the sender's
/// member-local `CollectionReplaced` observation, leaving `OPLOG_FIGURE < OPLOG_VERSIONS ==
/// OPLOG_COLLECTED`. A fresh joiner seeded from that sender must catch up in a single snapshot,
/// clear `catching_up`, and never loop into repeated `BeyondHorizon` snapshots.
#[tokio::test]
#[ignore = "boots a real three-node cluster and a fresh joiner; run with --ignored"]
async fn a_fresh_joiner_clears_catching_up_in_one_snapshot_after_gc_of_a_local_observation() {
    let client = reqwest::Client::new();
    let retention =
        "oplog_retention_secs = 6\ntombstone_retention_secs = 600\ngc_interval_secs = 1";
    let (a, b, c) = three_nodes_with(&client, retention).await;
    eventually("gossip to form", || all_report(&client, vec![&a, &b, &c], 2)).await;

    let a_token = a.login(&client).await;
    let b_token = b.login(&client).await;

    // Create `shop.orders` and seed one document on A.
    let created = client
        .post(a.url("/v1/db/shop/collections"))
        .bearer_auth(&a_token)
        .json(&serde_json::json!({ "name": "orders" }))
        .send()
        .await
        .unwrap();
    assert!(created.status().is_success(), "{:?}", created.status());
    let stored = client
        .post(a.url("/v1/db/shop/coll/orders/docs"))
        .bearer_auth(&a_token)
        .json(&serde_json::json!({ "_id": 1, "v": "old" }))
        .send()
        .await
        .unwrap();
    assert!(stored.status().is_success(), "{:?}", stored.status());
    eventually("initial document reaches B and C", || async {
        orders_matching(&client, &b, &b_token, serde_json::json!({ "v": "old" })).await == Some(1)
            && orders_matching(&client, &c, &b_token, serde_json::json!({ "v": "old" })).await
                == Some(1)
    })
    .await;

    // Run a replacing `$out` swap on A; this mints a member-local `CollectionReplaced` observation
    // under A's origin (`OPLOG_FIGURE[A] < OPLOG_VERSIONS[A]`), and A makes no further writes.
    let swapped = client
        .post(a.url("/v1/db/shop/coll/orders/aggregate"))
        .bearer_auth(&a_token)
        .json(
            &serde_json::json!({ "pipeline": [{ "$set": { "v": "new" } }, { "$out": "orders" }] }),
        )
        .send()
        .await
        .unwrap();
    assert!(swapped.status().is_success(), "{:?}", swapped.text().await);
    eventually("swap reaches B and C", || async {
        orders_matching(&client, &b, &b_token, serde_json::json!({ "v": "new" })).await == Some(1)
            && orders_matching(&client, &c, &b_token, serde_json::json!({ "v": "new" })).await
                == Some(1)
    })
    .await;

    // Write one document on B (not A) to another collection so the oplog's global tail on A moves
    // past A's `CollectionReplaced` observation without advancing A's own origin. Retention will
    // then collect A's `CollectionReplaced` entry, leaving `OPLOG_FIGURE[A] < OPLOG_VERSIONS[A]
    // == OPLOG_COLLECTED[A]`.
    let other_created = client
        .post(b.url("/v1/db/shop/collections"))
        .bearer_auth(&b_token)
        .json(&serde_json::json!({ "name": "other" }))
        .send()
        .await
        .unwrap();
    assert!(other_created.status().is_success(), "{:?}", other_created.status());
    let other_doc = client
        .post(b.url("/v1/db/shop/coll/other/docs"))
        .bearer_auth(&b_token)
        .json(&serde_json::json!({ "_id": 1, "v": "tail" }))
        .send()
        .await
        .unwrap();
    assert!(other_doc.status().is_success(), "{:?}", other_doc.status());
    eventually("B's tail write reaches A", || async {
        let res = client
            .post(a.url("/v1/db/shop/coll/other/find"))
            .bearer_auth(&a_token)
            .json(&serde_json::json!({ "filter": { "v": "tail" } }))
            .send()
            .await
            .ok();
        match res {
            Some(r) if r.status().is_success() => {
                r.json::<serde_json::Value>()
                    .await
                    .ok()
                    .and_then(|v| v["documents"].as_array().map(Vec::len))
                    == Some(1)
            }
            _ => false,
        }
    })
    .await;

    // Wait for retention on A to collect every entry before the single retained tail entry
    // (including A's `CollectionReplaced` observation).
    eventually("oplog retention on A collects down to the single tail entry", || async {
        a.gauge(&client, "kimmy_oplog_entries").await == Some(1)
    })
    .await;

    // Spawn a fresh joiner D seeded from A alone. Without the fix, D receives `BeyondHorizon` on
    // every sync tick after completing its snapshot and never clears `catching_up`.
    let d = Node::spawn_with("node-d", ports::choose(), &[a.cluster], retention);
    d.wait_ready(&client).await;
    assert_eq!(
        d.gauge(&client, "kimmy_catching_up{reason=\"none\"}").await,
        Some(1),
        "joiner D must clear catching_up:\n{}",
        d.log()
    );
    assert!(!d.catching_up_file().exists(), "catching-up marker must be cleared:\n{}", d.log());

    let d_token = d.login(&client).await;
    eventually("joiner D holds the swapped collection", || async {
        orders_matching(&client, &d, &d_token, serde_json::json!({ "v": "new" })).await == Some(1)
    })
    .await;

    // Wait across several sync ticks to prove D does not re-enter snapshot catch-up or loop.
    tokio::time::sleep(Duration::from_secs(5)).await;
    assert_eq!(
        d.gauge(&client, "kimmy_catching_up{reason=\"none\"}").await,
        Some(1),
        "joiner D must stay out of catching_up across subsequent sync ticks:\n{}",
        d.log()
    );
    let d_log =
        std::fs::read_to_string(d.dir.path().join("stderr.log")).unwrap_or_default() + &d.log();
    let fallbacks = d_log.matches("falling back to a snapshot").count();
    assert_eq!(
        fallbacks, 1,
        "joiner D must catch up in exactly one snapshot, not loop (saw {fallbacks}):\n{d_log}"
    );
    eventually("register state comparison runs cleanly on joiner D", || async {
        d.gauge(&client, "kimmy_register_state_compared_total").await.unwrap_or(0) > 0
    })
    .await;
    assert_eq!(d.gauge(&client, "kimmy_register_state_differs_total").await, Some(0));
    assert_eq!(d.gauge(&client, "kimmy_register_findings_total").await, Some(0));
}

/// A member whose swap register history has been compacted by retention syncs and runs the
/// register detector against an uncompacted peer with zero false findings and identical applied
/// state hashes, and serves a whole-database snapshot join to a fresh third member.
#[tokio::test]
#[ignore = "boots a real cluster; run with --ignored"]
async fn compacted_member_syncs_and_compares_with_uncompacted_peer_and_serves_snapshot_join() {
    let client = reqwest::Client::new();
    let pa = ports::choose();
    let pb = ports::choose();
    // Node A compacts quickly (4s oplog, 2s skew, 6s tombstone, 2s gc); node B also has a 4s
    // oplog (so neither A nor B can serve an oplog window to a later fresh joiner) but keeps a
    // long 600s tombstone retention so B stays completely uncompacted.
    let a = Node::spawn_with(
        "node-a",
        pa,
        &[pb],
        "oplog_retention_secs = 4\nmax_clock_skew_secs = 2\ntombstone_retention_secs = 6\ngc_interval_secs = 2",
    );
    let b = Node::spawn_with(
        "node-b",
        pb,
        &[pa],
        "oplog_retention_secs = 4\nmax_clock_skew_secs = 2\ntombstone_retention_secs = 600\ngc_interval_secs = 2",
    );
    a.wait_ready(&client).await;
    b.wait_ready(&client).await;
    eventually("gossip to form", || all_report(&client, vec![&a, &b], 1)).await;

    let token = a.login(&client).await;
    let created = client
        .post(a.url("/v1/db/shop/collections"))
        .bearer_auth(&token)
        .json(&serde_json::json!({ "name": "orders" }))
        .send()
        .await
        .unwrap();
    assert!(created.status().is_success(), "{:?}", created.status());
    let stored = client
        .post(a.url("/v1/db/shop/coll/orders/docs"))
        .bearer_auth(&token)
        .json(&serde_json::json!({ "_id": 1, "v": "v0" }))
        .send()
        .await
        .unwrap();
    assert!(stored.status().is_success(), "{:?}", stored.status());

    // Run three replacing `$out` swaps so the first two bindings become compactable below `cur`.
    for v in ["v1", "v2", "v3"] {
        let res = client
            .post(a.url("/v1/db/shop/coll/orders/aggregate"))
            .bearer_auth(&token)
            .json(&serde_json::json!({
                "pipeline": [{ "$set": { "v": v } }, { "$out": "orders" }]
            }))
            .send()
            .await
            .unwrap();
        assert!(res.status().is_success(), "$out {v} failed: {:?}", res.text().await);
    }

    eventually("B reads the latest swapped head v3", || {
        let (client, b, token) = (&client, &b, &token);
        async move {
            orders_matching(client, b, token, serde_json::json!({ "v": "v3" })).await == Some(1)
        }
    })
    .await;

    // Write one ordinary document on each member after the swaps so each member's servable figure
    // vector advances past its local `CollectionReplaced` observation before oplog GC runs.
    let b_token = b.login(&client).await;
    for (node, tok, id, tag) in [(&a, &token, 2, "post_a"), (&b, &b_token, 3, "post_b")] {
        let res = client
            .post(node.url("/v1/db/shop/coll/orders/docs"))
            .bearer_auth(tok)
            .json(&serde_json::json!({ "_id": id, "v": tag }))
            .send()
            .await
            .unwrap();
        assert!(
            res.status().is_success(),
            "post-swap write on {} failed: {:?}",
            node.name,
            res.text().await
        );
    }
    eventually("post-swap writes replicate across A and B", || {
        let (client, a, b, token) = (&client, &a, &b, &token);
        async move {
            orders_matching(client, a, token, serde_json::json!({ "v": "post_b" })).await == Some(1)
                && orders_matching(client, b, token, serde_json::json!({ "v": "post_a" })).await
                    == Some(1)
        }
    })
    .await;

    // Wait for A to compact the two superseded bindings AND their buried stages and unreferenced
    // names (honoring A's configured 2s clock skew once stage deadlines elapse) while B stays
    // completely uncompacted.
    eventually("A compacts superseded swap register events, stages, and names", || {
        let (client, a) = (&client, &a);
        async move {
            let events = a
                .gauge(client, r#"kimmy_register_compacted_total{table="events"}"#)
                .await
                .unwrap_or(0);
            let stages = a
                .gauge(client, r#"kimmy_register_compacted_total{table="stages"}"#)
                .await
                .unwrap_or(0);
            let names = a
                .gauge(client, r#"kimmy_register_compacted_total{table="names"}"#)
                .await
                .unwrap_or(0);
            events >= 2 && stages >= 1 && names >= 1
        }
    })
    .await;
    for table in ["events", "stages", "names"] {
        assert_eq!(
            b.gauge(&client, &format!(r#"kimmy_register_compacted_total{{table="{table}"}}"#))
                .await,
            Some(0),
            "B must stay uncompacted for table={table} in the compacted-vs-uncompacted comparison"
        );
    }

    // Confirm a post-compaction register detector pass runs on both A and B with zero false diffs.
    let a_compared_before =
        a.gauge(&client, "kimmy_register_state_compared_total").await.unwrap_or(0);
    let b_compared_before =
        b.gauge(&client, "kimmy_register_state_compared_total").await.unwrap_or(0);
    eventually("post-compaction register detector compares on A and B", || {
        let (client, a, b) = (&client, &a, &b);
        async move {
            let ac = a.gauge(client, "kimmy_register_state_compared_total").await.unwrap_or(0);
            let bc = b.gauge(client, "kimmy_register_state_compared_total").await.unwrap_or(0);
            ac > a_compared_before && bc > b_compared_before
        }
    })
    .await;
    for node in [&a, &b] {
        assert_eq!(
            node.gauge(&client, "kimmy_register_findings_total").await,
            Some(0),
            "{} reported a false register finding across compacted/uncompacted peers\nlog:\n{}",
            node.name,
            node.log()
        );
        assert_eq!(
            node.gauge(&client, "kimmy_register_state_differs_total").await,
            Some(0),
            "{} reported a false register state diff across compacted/uncompacted peers\nlog:\n{}",
            node.name,
            node.log()
        );
    }

    // Stop uncompacted B and wait for A's membership to drop B so fresh member C joins strictly
    // from compacted A via whole-database snapshot (A's 4s oplog window has already elapsed).
    // Shorten C's `catch_up_wait_secs` so C does not wait 120s for stopped B's absent origin.
    drop(b);
    eventually("A marks B down before C joins", || {
        let (client, a) = (&client, &a);
        async move { a.members_gauge(client).await == Some(0) }
    })
    .await;

    let c = Node::spawn_configured(
        "node-c",
        ports::choose(),
        &[a.cluster],
        "",
        1,
        "catch_up_wait_secs = 2",
    );
    c.wait_ready(&client).await;
    let c_token = c.login(&client).await;
    eventually("C reads v3 after snapshot join from compacted A", || {
        let (client, c, c_token) = (&client, &c, &c_token);
        async move {
            orders_matching(client, c, c_token, serde_json::json!({ "v": "v3" })).await == Some(1)
        }
    })
    .await;
    let c_log =
        std::fs::read_to_string(c.dir.path().join("stderr.log")).unwrap_or_default() + &c.log();
    assert!(
        c_log.contains("falling back to a snapshot"),
        "C joined via oplog instead of snapshot from compacted A:\n{c_log}"
    );
    assert_eq!(
        c.gauge(&client, "kimmy_snapshot_listed_stages_left_total").await,
        Some(0),
        "compacted stages carried via OUT_LATE_FROM must not count as unexplained listed stages\nlog:\n{}",
        c.log()
    );
    eventually("C runs register detector with zero findings and zero state diffs", || {
        let (client, c) = (&client, &c);
        async move {
            c.gauge(client, "kimmy_register_state_compared_total").await.is_some_and(|n| n > 0)
        }
    })
    .await;
    assert_eq!(
        c.gauge(&client, "kimmy_register_findings_total").await,
        Some(0),
        "C reported a false register finding after joining from compacted A\nlog:\n{}",
        c.log()
    );
    assert_eq!(
        c.gauge(&client, "kimmy_register_state_differs_total").await,
        Some(0),
        "C reported a false register state diff after joining from compacted A\nlog:\n{}",
        c.log()
    );
}

async fn three_nodes_configured(
    client: &reqwest::Client,
    storage: &str,
    sync_interval_secs: u64,
    cluster_extra: &str,
) -> (Node, Node, Node) {
    const ATTEMPTS: usize = 5;
    for _ in 0..ATTEMPTS {
        let (pa, pb, pc) = (ports::choose(), ports::choose(), ports::choose());
        let a =
            Node::spawn_configured("node-a", pa, &[pb], storage, sync_interval_secs, cluster_extra);
        let b =
            Node::spawn_configured("node-b", pb, &[pa], storage, sync_interval_secs, cluster_extra);
        let c =
            Node::spawn_configured("node-c", pc, &[pa], storage, sync_interval_secs, cluster_extra);
        let mut collided = false;
        for node in [&a, &b, &c] {
            match node.try_ready(client).await {
                Ok(()) => {}
                Err(exited) if ports::in_use(&exited.stderr) => {
                    eprintln!("{exited}\nstarting the three again on new ports");
                    collided = true;
                    break;
                }
                Err(exited) => panic!("{exited}"),
            }
        }
        if !collided {
            return (a, b, c);
        }
    }
    panic!("{ATTEMPTS} attempts at three nodes each lost a port to another process");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "boots a real three-node cluster; run with --ignored"]
async fn push_notify_accelerates_cross_member_sync_and_survives_peer_loss() {
    const SYNC_SECS: u64 = 5;
    let client = reqwest::Client::new();
    let (a, b, c) = three_nodes_configured(&client, "", SYNC_SECS, "").await;
    eventually("gossip to form", || all_report(&client, vec![&a, &b, &c], 2)).await;

    let tok_a = a.login(&client).await;
    let tok_b = b.login(&client).await;
    let tok_c = c.login(&client).await;

    // Seed collection and wait for initial visibility so startup jitter is settled.
    let res = client
        .post(a.url("/v1/db/shop/collections"))
        .bearer_auth(&tok_a)
        .json(&serde_json::json!({ "name": "orders" }))
        .send()
        .await
        .unwrap();
    assert!(res.status().is_success(), "create collection: {}", res.status());
    let warmup = client
        .post(a.url("/v1/db/shop/coll/orders/docs"))
        .bearer_auth(&tok_a)
        .json(&serde_json::json!({ "v": "warmup" }))
        .send()
        .await
        .unwrap();
    assert!(warmup.status().is_success(), "warmup insert: {}", warmup.status());
    eventually("warmup reaches B and C", || {
        let (client, b, c, tok_b, tok_c) = (&client, &b, &c, &tok_b, &tok_c);
        async move {
            orders_matching(client, b, tok_b, serde_json::json!({ "v": "warmup" })).await == Some(1)
                && orders_matching(client, c, tok_c, serde_json::json!({ "v": "warmup" })).await
                    == Some(1)
        }
    })
    .await;

    // Measure 5 spaced single-document writes on A -> observed on B via push-notify.
    // Even with sync_interval_secs = 5, delivery completes in well under a second (median < 250ms).
    let mut latencies = Vec::new();
    for i in 0..5 {
        tokio::time::sleep(Duration::from_millis(120)).await;
        let tag = format!("probe-{i}");
        let start = std::time::Instant::now();
        let ins = client
            .post(a.url("/v1/db/shop/coll/orders/docs"))
            .bearer_auth(&tok_a)
            .json(&serde_json::json!({ "v": tag }))
            .send()
            .await
            .unwrap();
        assert!(ins.status().is_success(), "insert {i}: {}", ins.status());
        let deadline = start + Duration::from_secs(2);
        loop {
            if orders_matching(&client, &b, &tok_b, serde_json::json!({ "v": tag })).await
                == Some(1)
            {
                latencies.push(start.elapsed());
                break;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "probe {i} did not reach B via push-notify within 2s (sync_interval_secs={SYNC_SECS})"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }
    latencies.sort();
    let median = latencies[latencies.len() / 2];
    eprintln!("push-notify cross-member latencies: {latencies:?}, median={median:?}");
    assert!(
        median < Duration::from_millis(250),
        "expected median cross-member delivery < 250ms with push-notify enabled, got {median:?} ({latencies:?})"
    );
    assert!(
        a.gauge(&client, "kimmy_cluster_push_notify_sent_total").await.unwrap_or(0) > 0,
        "A should report sent push-notify hints"
    );
    assert!(
        b.gauge(&client, "kimmy_cluster_push_notify_woke_pull_total").await.unwrap_or(0) > 0,
        "B should report pull ticks woken by push-notify hints"
    );

    // Rapid write burst on A coalesces hints cleanly and still converges on B and C.
    let sent_before_burst =
        a.gauge(&client, "kimmy_cluster_push_notify_sent_total").await.unwrap_or(0);
    let coalesced_before_burst =
        a.gauge(&client, "kimmy_cluster_push_notify_coalesced_total").await.unwrap_or(0);
    for i in 0..20 {
        let ins = client
            .post(a.url("/v1/db/shop/coll/orders/docs"))
            .bearer_auth(&tok_a)
            .json(&serde_json::json!({ "burst": true, "seq": i }))
            .send()
            .await
            .unwrap();
        assert!(ins.status().is_success(), "burst insert {i}: {}", ins.status());
    }
    eventually("burst reaches B and C", || {
        let (client, b, c, tok_b, tok_c) = (&client, &b, &c, &tok_b, &tok_c);
        async move {
            orders_matching(client, b, tok_b, serde_json::json!({ "burst": true })).await
                == Some(20)
                && orders_matching(client, c, tok_c, serde_json::json!({ "burst": true })).await
                    == Some(20)
        }
    })
    .await;
    let sent_after_burst =
        a.gauge(&client, "kimmy_cluster_push_notify_sent_total").await.unwrap_or(0);
    let coalesced_after_burst =
        a.gauge(&client, "kimmy_cluster_push_notify_coalesced_total").await.unwrap_or(0);
    assert!(
        coalesced_after_burst > coalesced_before_burst,
        "burst writes should coalesce hints: before={coalesced_before_burst}, after={coalesced_after_burst}"
    );
    assert!(
        sent_after_burst - sent_before_burst < 40,
        "burst should coalesce rather than sending one hint per write per peer (delta={})",
        sent_after_burst - sent_before_burst
    );

    // Fault resilience: kill Node B -> Node A writes stay fast without blocking, and Node C
    // continues receiving them promptly.
    drop(b);
    let dead_peer_start = std::time::Instant::now();
    for i in 0..10 {
        let ins = client
            .post(a.url("/v1/db/shop/coll/orders/docs"))
            .bearer_auth(&tok_a)
            .json(&serde_json::json!({ "after_b_dead": true, "seq": i }))
            .send()
            .await
            .unwrap();
        assert!(ins.status().is_success(), "post-kill insert {i}: {}", ins.status());
    }
    assert!(
        dead_peer_start.elapsed() < Duration::from_secs(3),
        "Node A writes must not block when peer B is dead: {:?}",
        dead_peer_start.elapsed()
    );
    eventually("post-kill writes reach C promptly", || {
        let (client, c, tok_c) = (&client, &c, &tok_c);
        async move {
            orders_matching(client, c, tok_c, serde_json::json!({ "after_b_dead": true })).await
                == Some(10)
        }
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "boots a real three-node cluster; run with --ignored"]
async fn push_notify_disabled_falls_back_to_periodic_pull() {
    const SYNC_SECS: u64 = 5;
    let client = reqwest::Client::new();
    let (a, b, c) =
        three_nodes_configured(&client, "", SYNC_SECS, "push_notify_enabled = false").await;
    eventually("gossip to form", || all_report(&client, vec![&a, &b, &c], 2)).await;

    let tok_a = a.login(&client).await;
    let tok_b = b.login(&client).await;
    let tok_c = c.login(&client).await;

    let res = client
        .post(a.url("/v1/db/shop/collections"))
        .bearer_auth(&tok_a)
        .json(&serde_json::json!({ "name": "orders" }))
        .send()
        .await
        .unwrap();
    assert!(res.status().is_success(), "create collection: {}", res.status());
    let ins = client
        .post(a.url("/v1/db/shop/coll/orders/docs"))
        .bearer_auth(&tok_a)
        .json(&serde_json::json!({ "v": "timer-only" }))
        .send()
        .await
        .unwrap();
    assert!(ins.status().is_success(), "insert: {}", ins.status());

    // Converges cleanly via periodic timer pull even with push-notify disabled.
    eventually("timer-only write reaches B and C", || {
        let (client, b, c, tok_b, tok_c) = (&client, &b, &c, &tok_b, &tok_c);
        async move {
            orders_matching(client, b, tok_b, serde_json::json!({ "v": "timer-only" })).await
                == Some(1)
                && orders_matching(client, c, tok_c, serde_json::json!({ "v": "timer-only" })).await
                    == Some(1)
        }
    })
    .await;

    for node in [&a, &b, &c] {
        assert_eq!(
            node.gauge(&client, "kimmy_cluster_push_notify_sent_total").await,
            Some(0),
            "{} must send 0 push-notify hints when disabled",
            node.name
        );
        assert_eq!(
            node.gauge(&client, "kimmy_cluster_push_notify_coalesced_total").await,
            Some(0),
            "{} must coalesce 0 push-notify hints when disabled",
            node.name
        );
        assert_eq!(
            node.gauge(&client, "kimmy_cluster_push_notify_woke_pull_total").await,
            Some(0),
            "{} must wake 0 pull ticks when disabled",
            node.name
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "boots a real three-node cluster; run with --ignored"]
async fn semantic_watch_delivers_cross_member_via_push_notify_and_invalidates_on_reconfig() {
    use futures::StreamExt;
    const SYNC_SECS: u64 = 5;
    let client = reqwest::Client::new();
    let (a, b, c) = three_nodes_configured(&client, "", SYNC_SECS, "").await;
    eventually("gossip to form", || all_report(&client, vec![&a, &b, &c], 2)).await;

    let tok_a = a.login(&client).await;
    let tok_b = b.login(&client).await;

    let res = client
        .post(a.url("/v1/db/app/collections"))
        .bearer_auth(&tok_a)
        .json(&serde_json::json!({ "name": "signals" }))
        .send()
        .await
        .unwrap();
    assert!(res.status().is_success(), "create collection: {}", res.status());
    let cfg = client
        .post(a.url("/v1/db/app/coll/signals/vector"))
        .bearer_auth(&tok_a)
        .json(&serde_json::json!({
            "fields": ["body"],
            "provider": { "kind": "byo" },
            "dim": 3,
            "metric": "cosine",
        }))
        .send()
        .await
        .unwrap();
    assert!(cfg.status().is_success(), "configure vectors: {}", cfg.status());

    // Wait until B sees the collection and its vector configuration.
    eventually("B sees signals vector config", || {
        let (client, b, tok_b) = (&client, &b, &tok_b);
        async move {
            let Ok(resp) =
                client.get(b.url("/v1/db/app/coll/signals/vector")).bearer_auth(tok_b).send().await
            else {
                return false;
            };
            resp.status().is_success()
                && resp
                    .json::<serde_json::Value>()
                    .await
                    .ok()
                    .is_some_and(|v| v["vector"]["dim"] == 3)
        }
    })
    .await;

    // Open a semantic watch on Node B.
    let sem_param = "%7B%22vector%22%3A%5B1.0%2C0.0%2C0.0%5D%2C%22minScore%22%3A0.8%7D";
    let (mut socket, _) = tokio_tungstenite::connect_async(
        tokio_tungstenite::tungstenite::http::Request::builder()
            .uri(format!(
                "ws://127.0.0.1:{}/v1/db/app/coll/signals/watch?semantic={sem_param}",
                b.http
            ))
            .header("Host", format!("127.0.0.1:{}", b.http))
            .header("Connection", "Upgrade")
            .header("Upgrade", "websocket")
            .header("Sec-WebSocket-Version", "13")
            .header(
                "Sec-WebSocket-Key",
                tokio_tungstenite::tungstenite::handshake::client::generate_key(),
            )
            .header("Authorization", format!("Bearer {tok_b}"))
            .body(())
            .unwrap(),
    )
    .await
    .expect("semantic watch handshake on B");

    // Write a non-matching doc and a matching multi-chunk doc on Node A.
    let start = std::time::Instant::now();
    for (id, body, chunks) in [
        (
            "sig-miss",
            "unrelated",
            serde_json::json!([{ "chunk": 0, "vector": [0.0, 1.0, 0.0], "text": "unrelated" }]),
        ),
        (
            "sig-match",
            "urgent incident",
            serde_json::json!([
                { "chunk": 0, "vector": [0.5, 0.866, 0.0], "text": "preamble" },
                { "chunk": 1, "vector": [0.99, 0.141, 0.0], "text": "urgent incident" }
            ]),
        ),
    ] {
        let ins = client
            .post(a.url("/v1/db/app/coll/signals/docs"))
            .bearer_auth(&tok_a)
            .json(&serde_json::json!({ "_id": id, "body": body }))
            .send()
            .await
            .unwrap();
        assert!(ins.status().is_success(), "insert {id}: {}", ins.status());
        let put = client
            .put(a.url(&format!("/v1/db/app/coll/signals/docs/{id}/vectors")))
            .bearer_auth(&tok_a)
            .json(&chunks)
            .send()
            .await
            .unwrap();
        assert!(put.status().is_success(), "put vectors {id}: {}", put.status());
    }

    // Node B's semantic watch must receive `sig-match` promptly via push-notify (well
    // below the 5-second periodic sync interval).
    let frame = tokio::time::timeout(Duration::from_secs(2), async {
        while let Some(Ok(msg)) = socket.next().await {
            if let tokio_tungstenite::tungstenite::Message::Text(text) = msg {
                return serde_json::from_str::<serde_json::Value>(&text).unwrap();
            }
        }
        panic!("semantic watch closed unexpectedly before delivering match");
    })
    .await
    .expect(
        "cross-member semanticMatch must arrive within 2s via push-notify (sync_interval_secs=5)",
    );

    let elapsed = start.elapsed();
    eprintln!("cross-member semanticMatch delivered in {elapsed:?}: {frame}");
    assert_eq!(frame["operationType"], "semanticMatch", "{frame}");
    assert_eq!(frame["collection"], "signals", "{frame}");
    assert_eq!(frame["documentKey"]["_id"], "sig-match", "{frame}");
    assert_eq!(frame["document"]["body"], "urgent incident", "{frame}");
    assert_eq!(frame["chunkIndex"], 1, "{frame}");
    assert!(frame["score"].as_f64().unwrap() > 0.98, "{frame}");
    assert!(frame["vectorStamp"].is_string(), "{frame}");

    // Reconfiguring VectorConfig on Node A must invalidate Node B's active semantic watch.
    let reconf = client
        .post(a.url("/v1/db/app/coll/signals/vector"))
        .bearer_auth(&tok_a)
        .json(&serde_json::json!({
            "fields": ["body"],
            "provider": { "kind": "byo" },
            "dim": 3,
            "metric": "dot",
        }))
        .send()
        .await
        .unwrap();
    assert!(reconf.status().is_success(), "reconfigure vectors: {}", reconf.status());

    let inv = tokio::time::timeout(Duration::from_secs(3), async {
        while let Some(Ok(msg)) = socket.next().await {
            if let tokio_tungstenite::tungstenite::Message::Text(text) = msg {
                return serde_json::from_str::<serde_json::Value>(&text).unwrap();
            }
        }
        panic!("semantic watch closed without invalidate frame");
    })
    .await
    .expect("cross-member VectorConfig change must invalidate Node B's semantic watch");
    assert_eq!(inv["operationType"], "invalidate", "{inv}");
    assert_eq!(inv["reason"], "vectorConfigChanged", "{inv}");
}
