//! The upgrade from the previous release, through both real binaries.
//!
//! A store is seeded by the previous release's published `kimmyd` (the one
//! `scripts/previous-release` names, fetched and checked by
//! `scripts/fetch-previous-release.sh`), then opened by this build, which
//! upgrades it (ADR-286). What it held must still be there, row for row:
//!
//! - **Every carried row.** A backup holds every row a member cannot derive for
//!   itself (documents, index entries, the log, the version vectors, the register,
//!   the drop facts and ended marks, the vectors and their removal records, users),
//!   in one canonical byte form. The backup this build takes after the upgrade is
//!   compared with the one the previous release took before it, record by record.
//!   A record may differ only where [`MAY_DIFFER`] names it, where a step says
//!   it rewrites it ([`STEP_CHANGES`]), or where it is the write a start of a build
//!   of another version makes to name itself in the node registry
//!   ([`without_the_registration`]).
//! - **What a client reads.** The same requests ([`probes`]) are answered the same
//!   before and after: every document of every collection, the index definitions and
//!   the index each query uses, every document's vectors and a vector search, the
//!   databases and collections listed (a dropped one stays gone, a recreated name
//!   holds only what was written after the drop, a `$out`'s target holds its
//!   output), and a user.
//! - **No downgrade.** The previous release refuses the upgraded store and writes
//!   nothing to it.
//! - **A backup of the previous release restores here.** `kimmyd restore` of the
//!   previous release's backup gives a store that answers the same, and whose own
//!   backup holds the same rows as the upgraded store's.
//!
//! # A step that changes rows
//!
//! A change that adds a step to `kimmy_storage::migrate::STEPS` adds what it
//! changes to [`seed`] (through the previous release's HTTP API, so the rows are
//! the ones that release writes), lists in [`STEP_CHANGES`] the backup records the
//! step rewrites, and checks them in [`check_steps`]. A request whose answer the
//! step changes on purpose is checked in [`check_step_answers`], and left out of
//! [`probes`].
//!
//! # Running
//!
//! Ignored by default: it needs the previous release's binary. CI runs it in the
//! cluster harness job:
//!
//! ```text
//! KIMMY_PREVIOUS_KIMMYD="$(scripts/fetch-previous-release.sh "$dir")" \
//!   cargo test -p kimmyd --test upgrade -- --ignored
//! ```

#![cfg(unix)]

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use serde_json::{Value, json};

mod ports;

const ROOT_PASSWORD: &str = "upgrade-root-password";
const JWT_SECRET: &str = "an-upgrade-test-jwt-secret-value";
const CLUSTER_SECRET: &str = "an-upgrade-test-cluster-secret-value";

/// A cluster member's oplog window: short, so that a member that joins once it has passed takes the whole database by a
/// snapshot, as C and D of the cluster test do.
const RETENTION: &str =
    "oplog_retention_secs = 8\ntombstone_retention_secs = 600\ngc_interval_secs = 2\n";
/// How long a node may take to start, stop or settle: `KIMMY_TEST_PATIENCE_SECS`, as the cluster harness reads it, or 120 s.
fn patience() -> Duration {
    let secs = std::env::var("KIMMY_TEST_PATIENCE_SECS").ok().and_then(|s| s.parse().ok());
    Duration::from_secs(secs.unwrap_or(120))
}
const POLL: Duration = Duration::from_millis(200);

/// The backup's META table.
const T_META: u8 = 1;

/// The backup tags of the documents, the index entries, the log, its arrival order (by sequence, then by key) and the version vectors.
const T_DOCS: u8 = 4;
const T_INDEX_ENTRIES: u8 = 5;
const T_OPLOG: u8 = 6;
const T_OPLOG_ARRIVAL: u8 = 7;
const T_OPLOG_ARRIVAL_SEQ: u8 = 8;
const T_OPLOG_VERSIONS: u8 = 10;

/// The backup tags of the vector records held aside (ADR-287): the records, and the documents that have any.
const T_VECTOR_ASIDE: u8 = 26;
const T_VECTOR_ASIDE_DOCS: u8 = 27;

/// The META rows a start of another build writes on its own, and so the only records of a backup that may differ across
/// the upgrade: the schema (the upgrade's own mark) and the tombstone horizon (which a start under another build than the
/// one that last wrote the store resets to the start's time; it never lowers).
const MAY_DIFFER: &[(u8, &str)] = &[(T_META, "format_version"), (T_META, "gc:tombstone_horizon")];

/// The META rows a restore does not carry: the epoch, which the restored store's first open mints again, and the epoch the
/// store was founded with (ADR-274).
const RESTORE_MAY_DIFFER: &[(u8, &str)] = &[(T_META, "epoch"), (T_META, "founding_epoch")];

/// The backup records the steps rewrite, by table tag and key prefix. Each is checked by [`check_steps`]. None: the step to
/// schema 19 changes no row.
const STEP_CHANGES: &[(u8, &[u8])] = &[];

/// The tables the single node's seed must leave rows in, by backup tag, so that the comparison covers each (vectors are
/// documents of each vector collection's own).
const SEEDED: &[(u8, &str)] = &[
    (1, "META"),
    (2, "databases"),
    (3, "collections"),
    (4, "documents"),
    (5, "index entries"),
    (6, "the log"),
    (7, "the log's arrival order, by key"),
    (8, "the log's arrival order, by sequence"),
    (10, "version vectors"),
    (11, "dropped indexes"),
    (18, "base options"),
    (21, "drop facts"),
    (22, "ended marks"),
    (24, "vector removal records"),
];

/// The tables of a backup the single node's seed leaves no rows in, and why. Every tag a backup can carry is in
/// [`SEEDED`] or here ([`every_backup_table_is_seeded_or_named_as_not`]).
const NOT_SEEDED: &[(u8, &str)] = &[
    (
        12,
        "a field document's missing writes: held by a member that took a snapshot page or collected entries; the cluster \
         test's snapshot joiner holds them",
    ),
    (13, "the register: no request of the previous release replaces a populated collection"),
    (14, "the register's information rows, as 13"),
    (15, "the register's stages, as 13"),
    (16, "the register's post-drop rows, as 13"),
    (17, "the register's names, as 13"),
    (19, "entries never applied: a single node applies every entry it writes"),
    (
        20,
        "the figure: written only where it differs from the version vector, which a single node's does not",
    ),
    (23, "the register's drop rows, as 13"),
    (25, "register repair records: written for a register finding between members"),
    (
        26,
        "vector records held aside: a member holds a set aside when it arrives before the write of its life, or ranks below \
         the set of another life that stands, which a single node's own writes never do",
    ),
    (27, "the documents with vector records aside, as 26"),
    (28, "swap loss records in effect: written only for a write lost to a replacing $out"),
    (29, "swap loss records held pending burial, as 28"),
    (30, "retained versions of a swap-buried physical, as 28"),
    (31, "swap late-write evaluation watermarks, as 28"),
];

/// Every tag a backup of the previous release can carry (backup.rs; 9 was never used).
const BACKUP_TAGS: std::ops::RangeInclusive<u8> = 1..=31;

#[test]
fn every_backup_table_is_seeded_or_named_as_not() {
    for tag in BACKUP_TAGS.filter(|tag| *tag != 9) {
        let named = SEEDED.iter().chain(NOT_SEEDED).filter(|(t, _)| *t == tag).count();
        assert_eq!(named, 1, "backup tag {tag} is in SEEDED or NOT_SEEDED, once");
    }
}

/// The previous release's binary.
fn previous() -> PathBuf {
    let Some(path) = std::env::var_os("KIMMY_PREVIOUS_KIMMYD") else {
        panic!(
            "KIMMY_PREVIOUS_KIMMYD is not set: run \
             KIMMY_PREVIOUS_KIMMYD=\"$(scripts/fetch-previous-release.sh <dir>)\" \
             cargo test -p kimmyd --test upgrade -- --ignored"
        )
    };
    let path = PathBuf::from(path);
    assert!(path.is_file(), "KIMMY_PREVIOUS_KIMMYD names no file: {}", path.display());
    path
}

fn this_build() -> PathBuf {
    PathBuf::from(env!("CARGO_BIN_EXE_kimmyd"))
}

/// The release `scripts/previous-release` names.
fn named_release() -> String {
    let text = std::fs::read_to_string(
        Path::new(env!("CARGO_MANIFEST_DIR")).join("../../scripts/previous-release"),
    )
    .unwrap();
    let line = text.lines().find(|l| !l.starts_with('#') && !l.trim().is_empty()).unwrap();
    line.split_whitespace().next().unwrap().to_string()
}

/// `(minor line, patch)` of a release `0.63.1`: `("0.63", 1)`.
fn line_and_patch(release: &str) -> (&str, u32) {
    let (line, patch) = release.rsplit_once('.').unwrap();
    (line, patch.parse().unwrap())
}

/// The release the test fetches is a patch of the line this build upgrades, its first (the floor,
/// `UPGRADES_FROM_RELEASE`) or a later one: every patch of it writes the schema this build upgrades from.
#[test]
fn the_release_the_test_fetches_is_the_one_this_build_upgrades() {
    let named = named_release();
    let (line, patch) = line_and_patch(&named);
    let (floor_line, floor_patch) = line_and_patch(kimmy_core::build::UPGRADES_FROM_RELEASE);
    assert_eq!(line, floor_line, "{named} is not of the line this build upgrades");
    assert!(patch >= floor_patch, "{named} is older than the floor");
}

/// A process this test starts holds no descriptor of the test's but its standard streams. A lock the test was run under (a
/// build lock taken by `flock`, say) is then never held by a node that outlives the test. The descriptors are marked
/// close-on-exec rather than closed, so the pipe on which the standard library learns of a failed exec survives to the exec.
fn inherit_nothing(command: &mut Command) {
    #[cfg(target_os = "linux")]
    {
        use std::os::unix::process::CommandExt;
        // SAFETY: the `close_range` system call is async-signal-safe and touches only the child's descriptors, between its
        // fork and its exec.
        unsafe {
            command.pre_exec(|| {
                libc::syscall(libc::SYS_close_range, 3u32, u32::MAX, libc::CLOSE_RANGE_CLOEXEC);
                Ok(())
            });
        }
    }
}

/// Run `command` to its end, killing it if it has not ended within the patience.
fn run_to_end(mut command: Command, what: &str) -> std::process::ExitStatus {
    let mut child = command.spawn().unwrap_or_else(|e| panic!("{what}: {e}"));
    let deadline = Instant::now() + patience();
    loop {
        if let Some(status) = child.try_wait().unwrap() {
            return status;
        }
        if Instant::now() >= deadline {
            let _ = child.kill();
            let _ = child.wait();
            panic!("{what} did not end");
        }
        std::thread::sleep(POLL);
    }
}

/// A node's directory: its configuration, its data directory and its logs.
struct Home {
    dir: tempfile::TempDir,
    /// A member's cluster port and the ports of its seeds.
    cluster: Option<(u16, Vec<u16>)>,
    /// The HTTP port the first start was given, which later starts bind again: the node records its endpoint in its
    /// store, and a new one would be a row the upgrade did not write.
    http: Option<u16>,
}

impl Home {
    fn new() -> Home {
        let home = Home { dir: tempfile::tempdir().unwrap(), cluster: None, http: None };
        home.write_config();
        home
    }

    /// A member of a cluster, listening on `cluster` and seeded with `seeds`.
    fn member(cluster: u16, seeds: &[u16]) -> Home {
        let home = Home {
            dir: tempfile::tempdir().unwrap(),
            cluster: Some((cluster, seeds.to_vec())),
            http: None,
        };
        home.write_config();
        home
    }

    /// The node's configuration. Its first start's HTTP port is the one the system gives it, read from its log, and later
    /// starts bind that one again; a member keeps a short oplog window ([`RETENTION`]).
    fn write_config(&self) {
        let config = format!(
            r#"
[server]
bind = "127.0.0.1:{http}"

[storage]
data_dir = "{data}"
{retention}
[auth]
jwt_secret = "{JWT_SECRET}"
{cluster}"#,
            http = self.http.unwrap_or(0),
            data = self.data().display(),
            retention = if self.cluster.is_some() { RETENTION } else { "" },
            cluster = self.cluster.as_ref().map_or_else(String::new, |(port, seeds)| {
                let seeds = seeds
                    .iter()
                    .map(|p| format!("\"127.0.0.1:{p}\""))
                    .collect::<Vec<_>>()
                    .join(", ");
                format!(
                    r#"
[cluster]
enabled = true
bind = "127.0.0.1:{port}"
seeds = [{seeds}]
cluster_secret = "{CLUSTER_SECRET}"
sync_interval_secs = 1
discovery_interval_secs = 2
# A member whose seeds answer nobody (the first to start) serves after this long, not the default's.
catch_up_wait_secs = 3
"#
                )
            }),
        );
        std::fs::write(self.config(), config).unwrap();
    }

    fn config(&self) -> PathBuf {
        self.dir.path().join("kimmy.toml")
    }

    fn data(&self) -> PathBuf {
        self.dir.path().join("data")
    }

    fn store_files(&self) -> (Vec<u8>, Vec<u8>) {
        (
            std::fs::read(self.data().join("kimmy.redb")).unwrap(),
            std::fs::read(self.data().join("kimmy.format")).unwrap(),
        )
    }

    /// The files of the commit log, by name.
    fn commit_log(&self) -> BTreeMap<std::ffi::OsString, Vec<u8>> {
        std::fs::read_dir(self.data().join("kimmy.wal"))
            .unwrap()
            .map(|file| file.unwrap())
            .map(|file| (file.file_name(), std::fs::read(file.path()).unwrap()))
            .collect()
    }

    fn sidecar(&self) -> (u8, String) {
        let text = std::fs::read_to_string(self.data().join("kimmy.format")).unwrap();
        let value: toml::Value = toml::from_str(&text).unwrap();
        (
            value["schema"].as_integer().unwrap() as u8,
            value["written_by"].as_str().unwrap().to_string(),
        )
    }

    fn command(&self, binary: &Path, label: &str) -> Command {
        let stdout = std::fs::File::create(self.dir.path().join(format!("{label}.out"))).unwrap();
        let stderr = std::fs::File::create(self.dir.path().join(format!("{label}.err"))).unwrap();
        let mut command = Command::new(binary);
        command
            .arg("--config")
            .arg(self.config())
            .env("KIMMY_ROOT_PASSWORD", ROOT_PASSWORD)
            .stdout(Stdio::from(stdout))
            .stderr(Stdio::from(stderr));
        inherit_nothing(&mut command);
        command
    }

    fn log(&self, label: &str) -> String {
        let read = |ext| {
            std::fs::read_to_string(self.dir.path().join(format!("{label}.{ext}")))
                .unwrap_or_default()
        };
        format!("--- stdout ---\n{}\n--- stderr ---\n{}", read("out"), read("err"))
    }

    /// Start `binary` on this home and wait until it is ready. A member whose port was taken starts again on a fresh cluster
    /// port and the HTTP port the system gives it; the members it seeds learn of them when it reaches them.
    async fn start(mut self, binary: &Path, label: &str) -> (Home, Node) {
        for _ in 0..3 {
            let child = self.command(binary, label).spawn().expect("spawning kimmyd");
            let mut node = Node { child, http: 0, label: label.to_string() };
            match node.ready(&self).await {
                Ok(()) => {
                    if self.http.is_none() {
                        self.http = Some(node.http);
                        self.write_config();
                    }
                    return (self, node);
                }
                Err(log) if ports::in_use(&log) && self.cluster.is_some() => {
                    if let Some((port, _)) = &mut self.cluster {
                        *port = ports::choose();
                    }
                    self.http = None;
                    self.write_config();
                }
                Err(log) => panic!("{label} exited before it was ready:\n{log}"),
            }
        }
        panic!("{label}: no free port in three tries");
    }
}

struct Node {
    child: Child,
    http: u16,
    label: String,
}

impl Node {
    async fn ready(&mut self, home: &Home) -> Result<(), String> {
        let client = reqwest::Client::new();
        let deadline = Instant::now() + patience();
        let log = home.dir.path().join(format!("{}.out", self.label));
        let known: Vec<u16> = home.cluster.iter().map(|(port, _)| *port).collect();
        while self.http == 0 {
            match ports::bound_http_port(&log, ports::BOUND_HTTP_LINE, self.child.id(), &known) {
                ports::Bound::Port(port) => self.http = port,
                ports::Bound::Unreadable(why) => panic!("{}: {why}", self.label),
                ports::Bound::NotYet | ports::Bound::ListeningWithoutLine(_) => {
                    if self.child.try_wait().unwrap().is_some() {
                        return Err(home.log(&self.label));
                    }
                    assert!(
                        Instant::now() < deadline,
                        "{} never bound its port:\n{}",
                        self.label,
                        home.log(&self.label)
                    );
                    tokio::time::sleep(POLL).await;
                }
            }
        }
        loop {
            if let Ok(res) = client.get(self.url("/readyz")).send().await
                && res.status().is_success()
            {
                return Ok(());
            }
            if self.child.try_wait().unwrap().is_some() {
                return Err(home.log(&self.label));
            }
            assert!(
                Instant::now() < deadline,
                "{} never became ready:\n{}",
                self.label,
                home.log(&self.label)
            );
            tokio::time::sleep(POLL).await;
        }
    }

    fn url(&self, path: &str) -> String {
        format!("http://127.0.0.1:{}{path}", self.http)
    }

    /// Stop the node with SIGTERM and require a clean exit.
    fn stop(mut self, home: &Home) {
        let pid = libc::pid_t::try_from(self.child.id()).expect("a pid");
        // SAFETY: a signal to the child this node owns, which has not been waited for, so its pid is not reused.
        assert_eq!(unsafe { libc::kill(pid, libc::SIGTERM) }, 0, "signalling {}", self.label);
        let deadline = Instant::now() + patience();
        loop {
            if let Some(status) = self.child.try_wait().unwrap() {
                assert!(
                    status.success(),
                    "{} stopped with {status}:\n{}",
                    self.label,
                    home.log(&self.label)
                );
                return;
            }
            assert!(Instant::now() < deadline, "{} did not stop", self.label);
            std::thread::sleep(POLL);
        }
    }

    /// End it as a crash would, with nothing closed.
    fn kill(mut self) {
        self.child.kill().unwrap();
        self.child.wait().unwrap();
    }

    async fn api(&self) -> Api {
        let client = reqwest::Client::new();
        let base = self.url("");
        let login: Value = client
            .post(format!("{base}/v1/auth/login"))
            .json(&json!({ "user": "root", "password": ROOT_PASSWORD }))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        let token = login["token"].as_str().expect("a token").to_string();
        Api { client, base, token }
    }
}

/// The next change a stream sends.
async fn next_change(stream: &mut Stream) -> Value {
    use futures::StreamExt;
    let read = async {
        while let Some(message) = stream.next().await {
            if let tokio_tungstenite::tungstenite::Message::Text(text) =
                message.expect("the stream's next message")
            {
                return serde_json::from_str::<Value>(&text).unwrap();
            }
        }
        panic!("the stream closed");
    };
    tokio::time::timeout(patience(), read).await.expect("a change")
}

/// A node the test did not stop (it failed first) is killed, so no process outlives the test.
impl Drop for Node {
    fn drop(&mut self) {
        if let Ok(None) = self.child.try_wait() {
            let _ = self.child.kill();
            let _ = self.child.wait();
        }
    }
}

/// A change stream's socket.
type Stream =
    tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>;

/// An authenticated client of one node.
struct Api {
    client: reqwest::Client,
    base: String,
    token: String,
}

impl Api {
    async fn call(&self, method: &str, path: &str, body: Option<&Value>) -> (u16, Value) {
        let method = reqwest::Method::from_bytes(method.as_bytes()).unwrap();
        let mut request =
            self.client.request(method, format!("{}{path}", self.base)).bearer_auth(&self.token);
        if let Some(body) = body {
            request = request.json(body);
        }
        let res = request.send().await.unwrap();
        let status = res.status().as_u16();
        let text = res.text().await.unwrap();
        (status, serde_json::from_str(&text).unwrap_or(Value::String(text)))
    }

    /// A call that must succeed, retried while the answer is a `503` that says to wait (a name whose drop is still being
    /// removed, say).
    async fn ok(&self, method: &str, path: &str, body: Value) -> Value {
        let body = (!body.is_null()).then_some(body);
        let deadline = Instant::now() + patience();
        loop {
            let (status, answer) = self.call(method, path, body.as_ref()).await;
            if (200..300).contains(&status) {
                return answer;
            }
            assert!(
                status == 503 && Instant::now() < deadline,
                "{method} {path} {body:?} answered {status}: {answer}"
            );
            tokio::time::sleep(POLL).await;
        }
    }

    /// A change stream of `shop.watched`, resumed after `token` when one is given.
    async fn watch(&self, token: Option<&str>) -> Stream {
        use tokio_tungstenite::tungstenite::{handshake::client::generate_key, http::Request};
        let host = self.base.trim_start_matches("http://");
        let resume = token.map_or_else(String::new, |token| format!("?resume_after={token}"));
        let request = Request::builder()
            .uri(format!("ws://{host}/v1/db/shop/coll/watched/watch{resume}"))
            .header("Host", host)
            .header("Authorization", format!("Bearer {}", self.token))
            .header("Connection", "Upgrade")
            .header("Upgrade", "websocket")
            .header("Sec-WebSocket-Version", "13")
            .header("Sec-WebSocket-Key", generate_key())
            .body(())
            .unwrap();
        tokio_tungstenite::connect_async(request).await.expect("a change stream").0
    }

    async fn backup(&self) -> Vec<u8> {
        let deadline = Instant::now() + patience();
        loop {
            let res = self
                .client
                .get(format!("{}/v1/admin/backup", self.base))
                .bearer_auth(&self.token)
                .send()
                .await
                .unwrap();
            let status = res.status().as_u16();
            let bytes = res.bytes().await.unwrap().to_vec();
            if status == 200 {
                return bytes;
            }
            assert!(
                status == 503 && Instant::now() < deadline,
                "the backup answered {status}: {}",
                String::from_utf8_lossy(&bytes)
            );
            tokio::time::sleep(POLL).await;
        }
    }

    /// A backup once the node has gone quiet: two taken a second apart hold the same records. The background work a
    /// write or a start leaves (a dropped collection's removal, the open's walks) is done by then. Its bytes, and its records.
    async fn settled_backup(&self) -> (Vec<u8>, Backup) {
        let deadline = Instant::now() + patience();
        let mut last = Backup::parse(&self.backup().await);
        loop {
            tokio::time::sleep(Duration::from_secs(1)).await;
            let bytes = self.backup().await;
            let next = Backup::parse(&bytes);
            if next.records == last.records {
                return (bytes, next);
            }
            assert!(
                Instant::now() < deadline,
                "the node never went quiet:\n{}",
                last.diff(&next, &[])
            );
            last = next;
        }
    }
}

/// A backup's records, in the format `kimmy_storage::backup` writes: a magic, a format byte, the node, the time, then
/// `(tag, key, value)` records to an end tag.
struct Backup {
    node: [u8; 16],
    records: Vec<(u8, Vec<u8>, Vec<u8>)>,
}

impl Backup {
    fn parse(bytes: &[u8]) -> Backup {
        assert_eq!(&bytes[..8], b"KIMMYBK1", "a backup");
        assert_eq!(bytes[8], 1, "backup format 1");
        let node: [u8; 16] = bytes[9..25].try_into().unwrap();
        let mut at = 33;
        let mut records = Vec::new();
        let chunk = |at: &mut usize| {
            let len = u32::from_be_bytes(bytes[*at..*at + 4].try_into().unwrap()) as usize;
            let part = bytes[*at + 4..*at + 4 + len].to_vec();
            *at += 4 + len;
            part
        };
        loop {
            let tag = bytes[at];
            at += 1;
            if tag == 0xFF {
                assert_eq!(at, bytes.len(), "nothing after the end");
                return Backup { node, records };
            }
            let key = chunk(&mut at);
            let value = chunk(&mut at);
            records.push((tag, key, value));
        }
    }

    fn keyed(&self) -> BTreeMap<(u8, Vec<u8>), Vec<u8>> {
        self.records.iter().map(|(t, k, v)| ((*t, k.clone()), v.clone())).collect()
    }

    /// Every record in which `self` and `other` differ, but those `allowed` and [`STEP_CHANGES`] name.
    fn diff(&self, other: &Backup, allowed: &[(u8, &str)]) -> String {
        let (a, b) = (self.keyed(), other.keyed());
        let excused = |tag: u8, key: &[u8]| {
            allowed.iter().any(|(t, k)| *t == tag && k.as_bytes() == key)
                || STEP_CHANGES.iter().any(|(t, prefix)| *t == tag && key.starts_with(prefix))
        };
        let mut out = String::new();
        for ((tag, key), value) in &a {
            if excused(*tag, key) {
                continue;
            }
            match b.get(&(*tag, key.clone())) {
                None => out += &format!("only before: tag {tag} key {}\n", shown(key)),
                Some(v) if v != value => {
                    out += &format!(
                        "changed: tag {tag} key {}: {} -> {}\n",
                        shown(key),
                        shown(value),
                        shown(v)
                    )
                }
                Some(_) => {}
            }
        }
        for (tag, key) in b.keys() {
            if !excused(*tag, key) && !a.contains_key(&(*tag, key.clone())) {
                out += &format!("only after: tag {tag} key {}\n", shown(key));
            }
        }
        out
    }

    fn meta(&self, key: &str) -> Option<&[u8]> {
        self.records
            .iter()
            .find(|(t, k, _)| *t == T_META && k.as_slice() == key.as_bytes())
            .map(|(_, _, v)| v.as_slice())
    }
}

fn shown(bytes: &[u8]) -> String {
    match std::str::from_utf8(bytes) {
        Ok(text) if text.chars().all(|c| !c.is_control()) => format!("{text:?}"),
        _ => bytes.iter().map(|b| format!("{b:02x}")).collect(),
    }
}

fn contains(haystack: &[u8], needle: &[u8]) -> bool {
    haystack.windows(needle.len()).any(|window| window == needle)
}

/// `after`, less the write a start of a build of another version makes on its own: the node's record in the client
/// topology's registry (`__kimmy.__nodes`) names the build it runs, and a start rewrites it when that differs. The write
/// is an ordinary one: the record, one log entry and its two arrival-order rows, the node's version vector entry, and
/// the position of each log consumer that has read the entry. Each is checked to be that write's, then given back
/// its value from `before` (or left out, where `before` has none), so that every other row is still held to the
/// previous release's. A build of the previous release's own version writes nothing, and `after` is returned whole.
fn without_the_registration(before: &Backup, after: &Backup, release: &str) -> Backup {
    let this = kimmy_core::build::VERSION;
    let whole = Backup { node: after.node, records: after.records.clone() };
    if this == release {
        return whole;
    }
    let node = &before.node;
    let hex: String = node.iter().map(|b| format!("{b:02x}")).collect();
    let node_id =
        format!("{}-{}-{}-{}-{}", &hex[..8], &hex[8..12], &hex[12..16], &hex[16..20], &hex[20..]);
    let record = |backup: &Backup| {
        let (_, key, value) = backup
            .records
            .iter()
            .find(|(tag, key, value)| {
                *tag == T_DOCS
                    && contains(key, node_id.as_bytes())
                    && contains(value, b"\x02endpoint\x00")
            })
            .unwrap_or_else(|| panic!("the registry holds a record of node {node_id}"));
        let at = value.windows(5).position(|w| w == b"\x02_id\x00").expect("an _id") - 4;
        let document = bson::Document::from_reader(&mut &value[at..]).expect("a document");
        (key.clone(), value.clone(), document)
    };
    let (key, was, was_doc) = record(before);
    let (key_after, now, now_doc) = record(after);
    assert_eq!(key_after, key, "the same record");
    assert_eq!(
        was_doc.get_str("version").unwrap(),
        release,
        "premise: {release} registered: {was_doc}"
    );
    assert_eq!(now_doc.get_str("version").unwrap(), this, "the start registered {this}: {now_doc}");
    assert_eq!(
        now_doc.get_str("endpoint").unwrap(),
        was_doc.get_str("endpoint").unwrap(),
        "the same endpoint"
    );
    assert_eq!(
        now_doc.keys().collect::<Vec<_>>(),
        was_doc.keys().collect::<Vec<_>>(),
        "the same fields"
    );

    let mut rows = after.keyed();
    let before_rows = before.keyed();
    // The node's version vector entry moved to the write's stamp, which the record carries.
    let moved: Vec<_> = rows
        .iter()
        .filter(|((tag, key), value)| {
            *tag == T_OPLOG_VERSIONS && before_rows.get(&(*tag, key.clone())) != Some(*value)
        })
        .map(|((_, key), value)| (key.clone(), value.clone()))
        .collect();
    let [(versions_key, stamp)] = moved.as_slice() else {
        panic!("the registration moves one version vector entry: {moved:?}")
    };
    assert!(versions_key.starts_with(node), "the entry is the node's own");
    assert!(
        contains(&now, stamp) && !contains(&was, stamp),
        "the record was written at {stamp:02x?}"
    );
    rows.insert((T_DOCS, key), was);
    rows.insert(
        (T_OPLOG_VERSIONS, versions_key.clone()),
        before_rows[&(T_OPLOG_VERSIONS, versions_key.clone())].clone(),
    );
    // Its log entry and the entry's two arrival-order rows: the only rows of the log that are new.
    // An entry's key starts with its stamp; the arrival order by sequence holds the key as its value.
    for (tag, key_in_value) in
        [(T_OPLOG, false), (T_OPLOG_ARRIVAL, true), (T_OPLOG_ARRIVAL_SEQ, false)]
    {
        let new: Vec<_> = rows
            .iter()
            .filter(|((t, key), _)| *t == tag && !before_rows.contains_key(&(tag, key.clone())))
            .map(|((_, key), value)| (key.clone(), value.clone()))
            .collect();
        let [(new_key, new_value)] = new.as_slice() else {
            panic!("the registration adds one row to tag {tag}: {new:?}")
        };
        let entry = if key_in_value { new_value } else { new_key };
        assert!(entry.starts_with(stamp), "tag {tag}'s new row is the registration's entry");
        rows.remove(&(tag, new_key.clone()));
    }
    // A consumer of the log that has read the entry: its position is the entry.
    for ((tag, key), value) in rows.iter_mut() {
        if *tag == T_META
            && key.starts_with(b"consumer_position:")
            && let Some(was) = before_rows.get(&(*tag, key.clone())).filter(|was| **was != *value)
        {
            let position = std::str::from_utf8(value).ok().and_then(|token| {
                kimmy_core::ResumeToken::decode(token).ok().map(|token| token.hlc.to_bytes())
            });
            assert_eq!(
                position.as_ref().map(|hlc| hlc.as_slice()),
                Some(stamp.as_slice()),
                "{} moved to the registration's entry only",
                shown(key)
            );
            *value = was.clone();
        }
    }
    Backup { node: after.node, records: rows.into_iter().map(|((t, k), v)| (t, k, v)).collect() }
}

/// Write, through the previous release, one of each thing the store holds.
async fn seed(api: &Api) {
    let doc = |db: &str, coll: &str| format!("/v1/db/{db}/coll/{coll}/docs");
    let create = |name: &str, policy: &str| json!({ "name": name, "mergePolicy": policy });

    // Documents of several kinds of _id and value, under merge policy `document`, with each kind of index.
    api.ok("POST", "/v1/db/shop/collections", create("orders", "document")).await;
    let orders = [
        json!({ "_id": 1, "sku": "a-1", "qty": 5, "tags": ["red", "big"], "email": "x@example.com" }),
        json!({ "_id": 2, "sku": "a-2", "qty": 12, "tags": [], "nested": { "deep": { "n": 1.5 } } }),
        json!({ "_id": "s-3", "sku": "b-1", "qty": 1, "price": { "$numberDecimal": "19.99" } }),
        json!({ "_id": { "$oid": "6745f2a1b3c4d5e6f7081920" }, "sku": "b-2", "qty": 7, "at": { "$date": "2026-12-01T00:00:00Z" } }),
        json!({ "_id": { "$binary": { "base64": "AQID", "subType": "04" } }, "sku": "c-1", "qty": 3 }),
        json!({ "_id": 6, "sku": "c-2", "qty": 9, "email": "y@example.com", "note": null }),
        json!({ "_id": 7, "sku": "gone", "qty": 0 }),
    ];
    for order in orders {
        api.ok("POST", &doc("shop", "orders"), order).await;
    }
    for index in [
        json!({ "name": "sku_1", "fields": [{ "path": "sku" }] }),
        json!({ "name": "item_qty", "fields": [{ "path": "tags" }, { "path": "qty", "descending": true }] }),
        json!({ "name": "sku_u", "fields": [{ "path": "sku" }], "unique": true }),
        json!({
            "name": "email_p",
            "fields": [{ "path": "email" }],
            "partialFilterExpression": { "email": { "$exists": true } }
        }),
    ] {
        api.ok("POST", "/v1/db/shop/coll/orders/indexes", index).await;
    }
    // An index created and dropped: the record of its drop.
    api.ok(
        "POST",
        "/v1/db/shop/coll/orders/indexes",
        json!({ "name": "qty_dropped", "fields": [{ "path": "qty" }] }),
    )
    .await;
    api.ok("DELETE", "/v1/db/shop/coll/orders/indexes/qty_dropped", Value::Null).await;
    // An update and a delete: a changed document and a tombstone.
    api.ok(
        "POST",
        "/v1/db/shop/coll/orders/update",
        json!({ "filter": { "_id": 2 }, "update": { "$set": { "qty": 13 } } }),
    )
    .await;
    api.ok("DELETE", "/v1/db/shop/coll/orders/docs/7", Value::Null).await;

    // Merge policy `field`: a merge state with each document.
    api.ok("POST", "/v1/db/shop/collections", create("counters", "field")).await;
    api.ok("POST", &doc("shop", "counters"), json!({ "_id": "c", "n": 1, "label": "first" })).await;
    for _ in 0..3 {
        api.ok(
            "POST",
            "/v1/db/shop/coll/counters/update",
            json!({ "filter": { "_id": "c" }, "update": { "$inc": { "n": 1 } } }),
        )
        .await;
    }

    // A vector collection whose documents hold sets: a set replaced by a shorter one, a set emptied, a set of three.
    api.ok("POST", "/v1/db/shop/collections", create("articles", "document")).await;
    api.ok(
        "POST",
        "/v1/db/shop/coll/articles/vector",
        json!({ "fields": ["text"], "provider": { "kind": "byo" }, "dim": 4 }),
    )
    .await;
    for (id, text) in [("a", "first"), ("b", "second"), ("c", "third"), ("d", "fourth")] {
        api.ok("POST", &doc("shop", "articles"), json!({ "_id": id, "text": text })).await;
    }
    let chunk =
        |n: u64, v: [f64; 4]| json!({ "chunk": n, "vector": v, "text": format!("chunk {n}") });
    let put = |id: &str| format!("/v1/db/shop/coll/articles/docs/{id}/vectors");
    api.ok(
        "PUT",
        &put("a"),
        json!([chunk(0, [1.0, 0.0, 0.0, 0.0]), chunk(1, [0.0, 1.0, 0.0, 0.0])]),
    )
    .await;
    api.ok("PUT", &put("a"), json!([chunk(0, [0.9, 0.1, 0.0, 0.0])])).await;
    api.ok("PUT", &put("b"), json!([chunk(0, [0.0, 0.0, 1.0, 0.0])])).await;
    api.ok("DELETE", &put("b"), Value::Null).await;
    api.ok(
        "PUT",
        &put("c"),
        json!([
            chunk(0, [0.0, 0.0, 0.0, 1.0]),
            chunk(1, [0.5, 0.5, 0.0, 0.0]),
            chunk(2, [0.0, 0.5, 0.5, 0.0])
        ]),
    )
    .await;
    api.ok("PUT", &put("d"), json!([chunk(0, [0.7, 0.0, 0.7, 0.0])])).await;

    // A `$out` that creates its target.
    api.ok(
        "POST",
        "/v1/db/shop/coll/orders/aggregate",
        json!({ "pipeline": [
            { "$match": { "qty": { "$gte": 5 } } },
            { "$project": { "sku": 1, "qty": 1 } },
            { "$out": "report" }
        ] }),
    )
    .await;

    // A name dropped and created again: what the first life held stays gone, and the second holds its own.
    api.ok("POST", "/v1/db/shop/collections", create("temp", "document")).await;
    for n in 0..5 {
        api.ok("POST", &doc("shop", "temp"), json!({ "_id": n, "life": 1 })).await;
    }
    api.ok("DELETE", "/v1/db/shop/coll/temp", Value::Null).await;
    api.ok("POST", "/v1/db/shop/collections", create("temp", "document")).await;
    api.ok("POST", &doc("shop", "temp"), json!({ "_id": 100, "life": 2 })).await;

    // A collection dropped for good, and a whole database.
    api.ok("POST", "/v1/db/shop/collections", create("gone", "document")).await;
    api.ok("POST", &doc("shop", "gone"), json!({ "_id": 1 })).await;
    api.ok("DELETE", "/v1/db/shop/coll/gone", Value::Null).await;
    api.ok("POST", "/v1/db/scratch/collections", create("tmp", "document")).await;
    api.ok("POST", &doc("scratch", "tmp"), json!({ "_id": 1 })).await;
    api.ok("DELETE", "/v1/db/scratch", Value::Null).await;

    // A user.
    api.ok(
        "POST",
        "/v1/users",
        json!({
            "user": "analyst",
            "password": "an-analyst-password",
            "grants": [{ "db": "shop", "collection": "orders*", "actions": ["read"] }]
        }),
    )
    .await;
}

/// The requests whose answers must be the same before the upgrade, after it, and after a restore of the previous release's
/// backup.
fn probes() -> Vec<(&'static str, String, Value)> {
    let all = |coll: &str| {
        (
            "POST",
            format!("/v1/db/shop/coll/{coll}/find"),
            json!({ "filter": {}, "sort": { "_id": 1 }, "limit": 1000 }),
        )
    };
    let explain = |filter: Value| {
        (
            "POST",
            "/v1/db/shop/coll/orders/find".to_string(),
            json!({ "filter": filter, "explain": true }),
        )
    };
    let mut probes = vec![
        ("GET", "/v1/databases".to_string(), Value::Null),
        ("GET", "/v1/db/shop/collections".to_string(), Value::Null),
        ("GET", "/v1/db/shop/coll/orders/indexes".to_string(), Value::Null),
        ("GET", "/v1/users/analyst".to_string(), Value::Null),
        all("orders"),
        all("counters"),
        all("articles"),
        all("report"),
        all("temp"),
        explain(json!({ "sku": "a-1" })),
        explain(json!({ "tags": "red", "qty": { "$gt": 1 } })),
        explain(json!({ "email": "y@example.com" })),
        (
            "POST",
            "/v1/db/shop/coll/orders/find".to_string(),
            json!({ "filter": { "qty": { "$gt": 4 } }, "sort": { "qty": -1 }, "hint": "item_qty" }),
        ),
        (
            "POST",
            "/v1/db/shop/coll/articles/vector_search".to_string(),
            json!({ "vector": [1.0, 0.0, 0.0, 0.0], "k": 10 }),
        ),
    ];
    for id in ["a", "b", "c", "d"] {
        probes.push(("GET", format!("/v1/db/shop/coll/articles/docs/{id}/vectors"), Value::Null));
    }
    probes
}

async fn answers(api: &Api) -> Vec<(String, u16, Value)> {
    let mut out = Vec::new();
    for (method, path, body) in probes() {
        let body = (!body.is_null()).then_some(body);
        let (status, answer) = api.call(method, &path, body.as_ref()).await;
        out.push((
            format!("{method} {path} {}", body.map(|b| b.to_string()).unwrap_or_default()),
            status,
            answer,
        ));
    }
    out
}

fn assert_same_answers(
    before: &[(String, u16, Value)],
    after: &[(String, u16, Value)],
    what: &str,
) {
    for ((request, status, answer), (_, status_after, answer_after)) in before.iter().zip(after) {
        assert_eq!(
            (status, answer),
            (status_after, answer_after),
            "{what}: {request} answered differently"
        );
    }
}

/// What the seed must have left, read from the answers before the upgrade: the premises that make the comparison mean
/// something.
fn check_seed(answers: &[(String, u16, Value)]) {
    let find = |coll: &str| {
        let (_, status, answer) = answers
            .iter()
            .find(|(r, _, _)| {
                r.starts_with(&format!("POST /v1/db/shop/coll/{coll}/find {{\"filter\":{{}}"))
            })
            .unwrap();
        assert_eq!(*status, 200, "{coll}: {answer}");
        answer["documents"].as_array().unwrap().clone()
    };
    assert_eq!(find("orders").len(), 6, "premise: six orders, one deleted");
    assert_eq!(find("report").len(), 4, "premise: the $out wrote four documents");
    let temp = find("temp");
    assert_eq!(temp.len(), 1, "premise: the recreated name holds its second life only: {temp:?}");
    let listed = |path: &str| {
        answers
            .iter()
            .find(|(r, _, _)| r.starts_with(&format!("GET {path} ")))
            .unwrap()
            .2
            .to_string()
    };
    assert!(!listed("/v1/db/shop/collections").contains("\"gone\""), "premise: gone is dropped");
    assert!(!listed("/v1/databases").contains("scratch"), "premise: scratch is dropped");
    let vectors = |id: &str| {
        let (_, status, answer) = answers
            .iter()
            .find(|(r, _, _)| {
                r.starts_with(&format!("GET /v1/db/shop/coll/articles/docs/{id}/vectors"))
            })
            .unwrap();
        (*status, answer.clone())
    };
    assert_eq!(vectors("a").0, 200, "premise: a has vectors");
    assert_eq!(vectors("c").0, 200, "premise: c has vectors");
    for (_, status, answer) in answers {
        if *status >= 500 {
            panic!("premise: no probe fails on the previous release: {answer}");
        }
    }
}

/// The checks of the rows each step changes, from the backup before the upgrade and the one after it (or after a restore of
/// the one before). The step to 15 changes no row: the vector records held aside, which the previous release keeps (tags 26
/// and 27, of schema 14), are carried as they were, as every other row is. On the single node's seed the previous release
/// holds no set aside, so that equality holds with nothing in either: what guards those rows, as every other, is the diff of
/// the whole backup before the upgrade and after it.
fn check_steps(before: &Backup, after: &Backup) {
    for (tag, what) in [
        (T_VECTOR_ASIDE, "records held aside"),
        (T_VECTOR_ASIDE_DOCS, "documents with records aside"),
    ] {
        let rows = |backup: &Backup| {
            let mut rows: Vec<_> =
                backup.records.iter().filter(|(t, _, _)| *t == tag).cloned().collect();
            rows.sort();
            rows
        };
        assert_eq!(rows(after), rows(before), "the {what} (tag {tag}) are carried as they were");
    }
}

/// The checks of what a client reads or a store keeps where this build changes it on purpose:
/// existing collections from 0.66.x default to `appendOnly: false`, and new `appendOnly: true`
/// collections refuse local mutations while accepting inserts.
async fn check_step_answers(api: &Api) {
    let (status, _) = api.call("GET", "/v1/db/shop/coll/orders/docs/7", None).await;
    assert_eq!(status, 404, "the previous release's tombstone still hides its document");
    let (status, desc) = api.call("GET", "/v1/db/shop/coll/orders/describe", None).await;
    assert_eq!(status, 200, "describe of upgraded collection: {desc}");
    assert_eq!(
        desc["appendOnly"],
        json!(false),
        "collections upgraded from schema 18 keep appendOnly: false: {desc}"
    );
    assert_eq!(
        desc["summary"],
        Value::Null,
        "collections upgraded from schema 18 keep summary: null: {desc}"
    );
    let (status, sum_cfg) = api.call("GET", "/v1/db/shop/coll/orders/summary", None).await;
    assert_eq!(status, 200, "GET /summary on upgraded collection: {sum_cfg}");
    assert_eq!(sum_cfg["summary"], Value::Null, "{sum_cfg}");
    assert_eq!(sum_cfg["shadow"], Value::Null, "{sum_cfg}");
    let (status, sum_status) =
        api.call("GET", "/v1/db/shop/coll/orders/summary/status", None).await;
    assert_eq!(status, 200, "GET /summary/status on upgraded collection: {sum_status}");
    assert_eq!(sum_status["enabled"], json!(false), "{sum_status}");
    assert_eq!(sum_status["shadow"], Value::Null, "{sum_status}");
    assert_eq!(
        sum_status["groups"],
        json!({ "total": 0, "current": 0, "stale": 0, "error": 0 }),
        "{sum_status}"
    );

    // Post-upgrade summary configuration lifecycle on a fresh collection.
    api.ok("POST", "/v1/db/shop/collections", json!({ "name": "upgrade_chats" })).await;
    let configured = api
        .ok(
            "POST",
            "/v1/db/shop/coll/upgrade_chats/summary",
            json!({
                "group_by": "conversation_id",
                "provider": {
                    "kind": "open_ai",
                    "model": "gpt-4o-mini",
                    "endpoint": "https://93.184.216.34/v1",
                    "api_key_env": "OPENAI_API_KEY"
                }
            }),
        )
        .await;
    assert_eq!(configured["shadow"], json!("upgrade_chats.__summaries"), "{configured}");
    let disabled = api
        .ok("DELETE", "/v1/db/shop/coll/upgrade_chats/summary?drop_summaries=true", Value::Null)
        .await;
    assert_eq!(disabled["disabled"], json!(true), "{disabled}");
    assert_eq!(disabled["droppedSummaries"], json!(true), "{disabled}");
    api.ok("DELETE", "/v1/db/shop/coll/upgrade_chats", Value::Null).await;
    let created = api
        .ok("POST", "/v1/db/shop/collections", json!({ "name": "events_ao", "appendOnly": true }))
        .await;
    assert_eq!(created["appendOnly"], json!(true), "{created}");
    assert_eq!(created["mergePolicy"], json!("document"), "{created}");
    api.ok("POST", "/v1/db/shop/coll/events_ao/docs", json!({ "_id": "e1", "v": 1 })).await;
    let (status, err) = api
        .call(
            "POST",
            "/v1/db/shop/coll/events_ao/update",
            Some(&json!({ "filter": { "_id": "e1" }, "update": { "$set": { "v": 2 } } })),
        )
        .await;
    assert_eq!(status, 400, "appendOnly collection refuses update: {err}");
    assert_eq!(err["error"], json!("append_only_collection"), "{err}");
    api.ok("DELETE", "/v1/db/shop/coll/events_ao", Value::Null).await;
}

#[tokio::test]
#[ignore = "needs the previous release's binary: see the module docs"]
async fn a_store_and_a_backup_of_the_previous_release_upgrade_with_every_row_kept() {
    let previous = previous();
    let release = named_release();
    let schema = kimmy_storage::migrate::SCHEMA_VERSION;

    // Seeded by the previous release, which then backs it up and stops.
    let (home, node) = Home::new().start(&previous, "previous").await;
    let version: Value = reqwest::get(node.url("/v1/version")).await.unwrap().json().await.unwrap();
    assert_eq!(version["version"], release, "premise: the binary is {release}: {version}");
    let api = node.api().await;
    seed(&api).await;
    // A stream client of the previous release: the token of its first change is resumed on this build.
    api.ok(
        "POST",
        "/v1/db/shop/collections",
        json!({ "name": "watched", "mergePolicy": "document" }),
    )
    .await;
    let mut stream = api.watch(None).await;
    for id in [1, 2] {
        api.ok("POST", "/v1/db/shop/coll/watched/docs", json!({ "_id": id })).await;
    }
    let first = next_change(&mut stream).await;
    assert_eq!(first["documentKey"], json!({ "_id": 1 }), "{first}");
    let token = first["resumeToken"].as_str().expect("a resume token").to_string();
    drop(stream);
    let (backup_bytes, before) = api.settled_backup().await;
    let answers_before = answers(&api).await;
    check_seed(&answers_before);
    node.stop(&home);
    assert_eq!(
        home.sidecar(),
        (kimmy_storage::migrate::UPGRADES_FROM, release.clone()),
        "premise: {release} wrote the store"
    );
    assert_eq!(
        before.meta("format_version"),
        Some([kimmy_storage::migrate::UPGRADES_FROM].as_slice())
    );
    let mut held = BTreeMap::new();
    for (tag, _, _) in &before.records {
        *held.entry(*tag).or_insert(0usize) += 1;
    }
    let missing: Vec<_> = SEEDED.iter().filter(|(tag, _)| !held.contains_key(tag)).collect();
    assert!(
        missing.is_empty(),
        "premise: the seed leaves rows in {missing:?} (rows by tag: {held:?})"
    );
    let unnamed: Vec<_> = held
        .keys()
        .filter(|tag| !SEEDED.iter().chain(NOT_SEEDED).any(|(t, _)| t == *tag))
        .collect();
    assert!(unnamed.is_empty(), "the backup carries tags neither list names: {unnamed:?}");
    let backup_path = home.dir.path().join("previous.backup");
    std::fs::write(&backup_path, &backup_bytes).unwrap();

    // This build opens it, and upgrades it.
    let (home, node) = home.start(&this_build(), "upgraded").await;
    let api = node.api().await;
    let (_, after) = api.settled_backup().await;
    assert_eq!(after.node, before.node, "the same node");
    let after = without_the_registration(&before, &after, &release);
    assert_eq!(after.meta("format_version"), Some([schema].as_slice()), "the upgrade's mark");
    let diff = before.diff(&after, MAY_DIFFER);
    assert!(diff.is_empty(), "the upgrade changed rows no step names:\n{diff}");
    assert_same_answers(&answers_before, &answers(&api).await, "after the upgrade");
    check_steps(&before, &after);
    check_step_answers(&api).await;
    let mut resumed = api.watch(Some(&token)).await;
    let next = next_change(&mut resumed).await;
    assert_eq!(
        next["documentKey"],
        json!({ "_id": 2 }),
        "the previous release's token resumes after its change: {next}"
    );
    drop(resumed);
    node.stop(&home);
    assert_eq!(
        home.sidecar(),
        (schema, kimmy_core::build::VERSION.to_string()),
        "the sidecar names this build"
    );

    // No downgrade: the previous release refuses the upgraded store, and writes nothing to it.
    let files = home.store_files();
    let refused = run_to_end(home.command(&previous, "downgrade"), "the previous release's start");
    assert!(
        !refused.success(),
        "{release} started on the upgraded store:\n{}",
        home.log("downgrade")
    );
    let log = home.log("downgrade");
    assert!(
        log.contains(&format!("storage schema {schema}")),
        "the refusal names the schema:\n{log}"
    );
    assert!(home.store_files() == files, "{release} wrote to the store it refused");

    // The previous release's backup restores here, at this build's schema, holding the same rows.
    let restored = Home::new();
    let mut restore = restored.command(&this_build(), "restore");
    restore.arg("restore").arg("--from").arg(&backup_path).arg("--replace");
    let status = run_to_end(restore, "the restore");
    assert!(status.success(), "the restore failed:\n{}", restored.log("restore"));
    assert_eq!(restored.sidecar().0, schema, "a restored store is at this build's schema");
    // Read before any start: a running node writes under the epoch the restore's first open mints (its own presence, say),
    // which no upgrade has to do with.
    let from_backup = {
        let engine = kimmy_storage::Engine::open(&restored.data().join("kimmy.redb")).unwrap();
        let mut bytes = Vec::new();
        engine.backup_to(&mut bytes, kimmy_storage::WalkScope::Request).unwrap();
        Backup::parse(&bytes)
    };
    let mut allowed = MAY_DIFFER.to_vec();
    allowed.extend_from_slice(RESTORE_MAY_DIFFER);
    let diff = after.diff(&from_backup, &allowed);
    assert!(diff.is_empty(), "the restored store holds other rows than the upgraded one:\n{diff}");
    check_steps(&before, &from_backup);
    let (restored, node) = restored.start(&this_build(), "restored").await;
    let api = node.api().await;
    assert_same_answers(&answers_before, &answers(&api).await, "after the restore");
    check_step_answers(&api).await;
    node.stop(&restored);
}

/// A store that the previous release never closed is upgraded as well, with every write it had answered. The last of them are
/// in its commit log only, in the form that release logs them in, and this build applies them. The start that upgraded it is
/// killed too, and leaves a store that this build opens.
#[tokio::test]
#[ignore = "needs the previous release's binary: see the module docs"]
async fn a_store_the_previous_release_was_killed_on_upgrades_with_every_write_kept() {
    let (home, node) = Home::new().start(&previous(), "previous").await;
    let api = node.api().await;
    seed(&api).await;
    api.ok("POST", "/v1/db/shop/collections", json!({ "name": "late" })).await;
    api.settled_backup().await;
    let answers_before = answers(&api).await;
    check_seed(&answers_before);
    // The last writes before the kill, each answered: inserts, an update and a delete.
    let late = "/v1/db/shop/coll/late";
    for id in 0..20 {
        api.ok("POST", &format!("{late}/docs"), json!({ "_id": id, "n": id })).await;
    }
    let update = json!({ "filter": { "_id": 3 }, "update": { "$set": { "n": -3 } } });
    api.ok("POST", &format!("{late}/update"), update).await;
    api.ok("DELETE", &format!("{late}/docs/4"), Value::Null).await;
    let before = Backup::parse(&api.backup().await);
    node.kill();
    let late_kept: Vec<Value> = (0..20)
        .filter(|id| *id != 4)
        .map(|id| json!({ "_id": id, "n": if id == 3 { -3 } else { id } }))
        .collect();
    assert_eq!(home.sidecar().0, kimmy_storage::migrate::UPGRADES_FROM);
    let files = (home.store_files(), home.commit_log());
    let checked = home.command(&this_build(), "check").arg("check-store").status().unwrap();
    let said = home.log("check");
    assert!(checked.success(), "{said}");
    let report = said.lines().find(|line| line.starts_with('{')).expect("a line of JSON");
    let report: Value = serde_json::from_str(report).unwrap();
    assert!(
        report["log_only_commits"].as_u64().is_some_and(|commits| commits > 0),
        "premise: the kill left writes that only the log has: {report}"
    );
    assert!((home.store_files(), home.commit_log()) == files, "the check wrote to the store");
    drop(files);
    let mut home = home;
    for label in ["upgraded", "again"] {
        let (at, node) = home.start(&this_build(), label).await;
        home = at;
        let api = node.api().await;
        assert_same_answers(&answers_before, &answers(&api).await, label);
        let all = json!({ "sort": { "_id": 1 }, "limit": 1000 });
        let found = api.ok("POST", &format!("{late}/find"), all).await;
        assert_eq!(
            found["documents"],
            json!(late_kept),
            "{label}: the last writes before the kill"
        );
        let (_, after) = api.settled_backup().await;
        assert_eq!(after.node, before.node, "the same node");
        let index_entries = |of: &Backup| -> Vec<_> {
            of.records.iter().filter(|(tag, _, _)| *tag == T_INDEX_ENTRIES).cloned().collect()
        };
        assert!(index_entries(&before) == index_entries(&after), "{label}: the index entries");
        // By key: a start of another build changes this member's own document in the node registry.
        let documents = |of: &Backup| -> Vec<_> {
            of.records.iter().filter(|(tag, _, _)| *tag == T_DOCS).map(|r| r.1.clone()).collect()
        };
        assert!(documents(&before) == documents(&after), "{label}: the documents");
        node.kill();
    }
    assert_eq!(home.sidecar().0, kimmy_storage::migrate::SCHEMA_VERSION);
}

/// The way back: the database file the previous release left is put back over an upgraded store that was used. Beside the log
/// of the upgraded store neither release starts on it: each says what to move, and changes nothing. With the log moved away
/// the previous release runs, and makes a log of its own, and the next upgrade goes through.
#[tokio::test]
#[ignore = "needs the previous release's binary: see the module docs"]
async fn a_store_put_back_to_the_previous_release_upgrades_again_once_the_log_is_moved_away() {
    let write = async |node: &Node, id: i64| {
        let docs = "/v1/db/shop/coll/orders/docs";
        node.api().await.ok("POST", docs, json!({ "_id": id })).await;
    };
    let (home, node) = Home::new().start(&previous(), "previous").await;
    let orders = json!({ "name": "orders", "mergePolicy": "document" });
    node.api().await.ok("POST", "/v1/db/shop/collections", orders).await;
    write(&node, 1).await;
    node.stop(&home);
    let (database, format) = home.store_files();
    let (home, node) = home.start(&this_build(), "upgraded").await;
    write(&node, 2).await;
    node.stop(&home);

    let put_back = |home: &Home| {
        std::fs::write(home.data().join("kimmy.redb"), &database).unwrap();
        std::fs::write(home.data().join("kimmy.format"), &format).unwrap();
    };
    put_back(&home);
    let (files, log) = ((home.store_files(), home.commit_log()), home.data().join("kimmy.wal"));
    for (label, binary) in [("back", previous()), ("again", this_build())] {
        let refused = run_to_end(home.command(&binary, label), "a start beside another log");
        let said = home.log(label);
        assert!(!refused.success(), "{label}: it started beside the log of another run:\n{said}");
        let step = format!("move {} aside, do not delete it, and start again", log.display());
        assert!(said.contains(&step), "{label}: the refusal names the step:\n{said}");
        assert!(
            (home.store_files(), home.commit_log()) == files,
            "{label}: the refused start wrote to the store"
        );
    }
    drop(files);

    std::fs::rename(&log, home.dir.path().join("aside")).unwrap();
    let (home, node) = home.start(&previous(), "moved").await;
    write(&node, 3).await;
    node.stop(&home);
    let (home, node) = home.start(&this_build(), "upgraded again").await;
    let found = node
        .api()
        .await
        .ok("POST", "/v1/db/shop/coll/orders/find", json!({ "sort": { "_id": 1 } }))
        .await;
    let ids: Vec<_> = found["documents"].as_array().unwrap().iter().map(|d| &d["_id"]).collect();
    assert_eq!(ids, [&json!(1), &json!(3)], "the files put back, and what was written to them");
    node.stop(&home);
}

/// What every member of a converged cluster answers alike: [`probes`], and the writes the cluster test makes on each
/// member.
async fn member_answers(api: &Api) -> Vec<(String, u16, Value)> {
    let mut out = answers(api).await;
    let body = json!({ "filter": {}, "sort": { "_id": 1 }, "limit": 1000 });
    let (status, answer) = api.call("POST", "/v1/db/shop/coll/members/find", Some(&body)).await;
    out.push(("members".to_string(), status, answer));
    out
}

/// Wait until every member answers alike, and return the answers.
async fn converged(apis: &[&Api], what: &str) -> Vec<(String, u16, Value)> {
    let deadline = Instant::now() + patience();
    loop {
        let first = member_answers(apis[0]).await;
        let mut differs = None;
        for (n, api) in apis.iter().enumerate().skip(1) {
            let other = member_answers(api).await;
            if let Some(((request, status, answer), (_, other_status, other_answer))) =
                first.iter().zip(&other).find(|(a, b)| a.1 != b.1 || a.2 != b.2)
            {
                differs = Some(format!(
                    "member {n}: {request}\n  first: {status} {answer}\n  this:  {other_status} {other_answer}"
                ));
                break;
            }
        }
        match differs {
            None => return first,
            Some(differs) => assert!(
                Instant::now() < deadline,
                "{what}: the members never converged:\n{differs}"
            ),
        }
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
}

/// A write on one member of the cluster test, named for it.
async fn member(label: &str, api: &Api) {
    api.ok("POST", "/v1/db/shop/coll/members/docs", json!({ "_id": label, "by": label })).await;
}

/// The sum of the series of `name` on a member's `/metrics` whose labels contain `labels` (`""` for every series), or
/// `None` where the member reports none.
async fn metric(api: &Api, name: &str, labels: &str) -> Option<f64> {
    let text =
        api.client.get(format!("{}/metrics", api.base)).send().await.unwrap().text().await.unwrap();
    let values: Vec<f64> = text
        .lines()
        .filter(|line| line.starts_with(name) && line[name.len()..].starts_with([' ', '{']))
        .filter(|line| line.contains(labels))
        .filter_map(|line| line.rsplit(' ').next()?.parse::<f64>().ok())
        .collect();
    (!values.is_empty()).then(|| values.iter().sum())
}

/// [`metric`], which the member must report.
async fn reported(api: &Api, name: &str, labels: &str, who: &str) -> f64 {
    metric(api, name, labels).await.unwrap_or_else(|| panic!("{who} reports no {name}{{{labels}}}"))
}

/// Who a member is: its node id and the epoch its store records.
async fn identity(api: &Api) -> (Value, Vec<u8>) {
    let (_, version) = api.call("GET", "/v1/version", None).await;
    let backup = Backup::parse(&api.backup().await);
    (version["node"].clone(), backup.meta("epoch").expect("an epoch").to_vec())
}

/// The rows of one table of a member's backup.
async fn rows_of(api: &Api, tag: u8) -> Vec<(Vec<u8>, Vec<u8>)> {
    let backup = Backup::parse(&api.backup().await);
    backup.records.into_iter().filter(|(t, _, _)| *t == tag).map(|(_, k, v)| (k, v)).collect()
}

/// Whether a member's log says it took the whole database by a snapshot.
fn joined_by_snapshot(home: &Home, label: &str) -> bool {
    home.log(label).contains("falling back to a snapshot")
}

/// A cluster of the previous release upgrades, and its members converge: one member stopped behind before the upgrade,
/// with a write the others lack and that a newer write of the same document overtakes; one that joined by a snapshot on
/// the previous release, and holds the missing writes of the field documents it took; and one that joins by a snapshot
/// after the upgrade. Every member keeps its node and epoch, answers alike, holds the writes made on each, is not held by
/// its restore guard, and its register and divergence checks run and find nothing.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs the previous release's binary: see the module's doc"]
async fn a_cluster_of_the_previous_release_upgrades_and_its_members_converge() {
    // Past the members' oplog window, so that a member that joins then is answered beyond the horizon.
    const PAST_THE_WINDOW: Duration = Duration::from_secs(14);
    let previous = previous();
    let (pa, pb, pc, pd) = (ports::choose(), ports::choose(), ports::choose(), ports::choose());

    // A and B, on the previous release, with writes of each, and the seed.
    let (a, na) = Home::member(pa, &[pb]).start(&previous, "a-previous").await;
    let (b, nb) = Home::member(pb, &[pa]).start(&previous, "b-previous").await;
    let (api_a, api_b) = (na.api().await, nb.api().await);
    seed(&api_a).await;
    converged(&[&api_a, &api_b], "B took the seed").await;
    api_b
        .ok(
            "POST",
            "/v1/db/shop/collections",
            json!({ "name": "members", "mergePolicy": "document" }),
        )
        .await;
    member("b-before", &api_b).await;
    // A vector set written by B, another origin than the seed's.
    let set = json!([{ "chunk": 0, "vector": [0.1, 0.2, 0.3, 0.4], "text": "by b" }]);
    api_b
        .ok("POST", "/v1/db/shop/coll/articles/docs", json!({ "_id": "e", "text": "fifth" }))
        .await;
    api_b.ok("PUT", "/v1/db/shop/coll/articles/docs/e/vectors", set).await;
    converged(&[&api_a, &api_b], "A and B on the previous release").await;

    // C joins by a snapshot, on the previous release, once the history it would pull is collected.
    tokio::time::sleep(PAST_THE_WINDOW).await;
    let (c, nc) = Home::member(pc, &[pa, pb]).start(&previous, "c-previous").await;
    let api_c = nc.api().await;
    member("c-before", &api_c).await;
    converged(&[&api_a, &api_b, &api_c], "C joined on the previous release").await;
    assert!(joined_by_snapshot(&c, "c-previous"), "premise: C joined by a snapshot");

    // B is left behind: with A and C stopped it writes a document, and stops; A, alone, writes the same document later.
    let c_missing = rows_of(&api_c, 12).await;
    assert!(
        !c_missing.is_empty(),
        "premise: C holds missing writes of the field documents it took"
    );
    let c_was = identity(&api_c).await;
    nc.stop(&c);
    na.stop(&a);
    member("b-behind", &api_b).await;
    api_b
        .ok("POST", "/v1/db/shop/coll/members/docs", json!({ "_id": "contested", "by": "b" }))
        .await;
    let b_was = identity(&api_b).await;
    nb.stop(&b);
    let (a, na) = a.start(&previous, "a-alone").await;
    let api_a = na.api().await;
    tokio::time::sleep(Duration::from_millis(50)).await;
    api_a
        .ok("POST", "/v1/db/shop/coll/members/docs", json!({ "_id": "contested", "by": "a" }))
        .await;
    let a_was = identity(&api_a).await;
    na.stop(&a);

    // Every member starts on this build, and D joins by a snapshot.
    let this = this_build();
    let (a, na) = a.start(&this, "a-upgraded").await;
    let (b, nb) = b.start(&this, "b-upgraded").await;
    let (c, nc) = c.start(&this, "c-upgraded").await;
    let mut apis = vec![na.api().await, nb.api().await, nc.api().await];
    for (was, api, who) in
        [(&a_was, &apis[0], "A"), (&b_was, &apis[1], "B"), (&c_was, &apis[2], "C")]
    {
        assert_eq!(
            &identity(api).await,
            was,
            "{who} keeps its node and its epoch across the upgrade"
        );
    }
    assert_eq!(
        rows_of(&apis[2], 12).await,
        c_missing,
        "C keeps its missing writes across the upgrade"
    );
    for (label, api) in ["a-after", "b-after", "c-after"].into_iter().zip(&apis) {
        member(label, api).await;
    }
    tokio::time::sleep(PAST_THE_WINDOW).await;
    let (d, nd) = Home::member(pd, &[pa]).start(&this, "d-joined").await;
    apis.push(nd.api().await);
    member("d-after", &apis[3]).await;
    let all: Vec<&Api> = apis.iter().collect();
    let answers = converged(&all, "after the upgrade").await;
    assert!(joined_by_snapshot(&d, "d-joined"), "D joined by a snapshot");
    let (_, status, members) = answers.last().unwrap();
    assert_eq!(*status, 200, "{members}");
    let held: Vec<&str> = members["documents"]
        .as_array()
        .unwrap()
        .iter()
        .map(|d| d["_id"].as_str().unwrap())
        .collect();
    for label in [
        "a-after",
        "b-after",
        "b-before",
        "b-behind",
        "c-after",
        "c-before",
        "contested",
        "d-after",
    ] {
        assert!(held.contains(&label), "every member holds {label}: {held:?}");
    }
    let contested =
        members["documents"].as_array().unwrap().iter().find(|d| d["_id"] == "contested").unwrap();
    assert_eq!(
        contested["by"], "a",
        "the later write of the contested document wins everywhere: {contested}"
    );

    // The checks between members have run on each, and found nothing.
    let deadline = Instant::now() + patience();
    for (who, api) in ["A", "B", "C", "D"].into_iter().zip(&apis) {
        loop {
            let ran =
                reported(api, "kimmy_sync_divergence_checks_total", "outcome=\"ran\"", who).await;
            let compared = reported(api, "kimmy_register_state_compared_total", "", who).await;
            if ran > 0.0 && compared > 0.0 {
                break;
            }
            assert!(
                Instant::now() < deadline,
                "{who}: the checks never ran (divergence {ran}, register {compared})"
            );
            tokio::time::sleep(POLL).await;
        }
        for name in [
            "kimmy_register_findings_total",
            "kimmy_register_state_differs_total",
            "kimmy_sync_divergent_collections",
        ] {
            assert_eq!(reported(api, name, "", who).await, 0.0, "{who}: {name}");
        }
        assert_eq!(
            reported(api, "kimmy_catching_up", "reason=\"none\"", who).await,
            1.0,
            "{who} is neither catching up nor held by its restore guard"
        );
    }
    for (node, home) in [(na, &a), (nb, &b), (nc, &c), (nd, &d)] {
        node.stop(home);
    }
}
