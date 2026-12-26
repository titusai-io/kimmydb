//! What a client can actually get, over a socket.
//!
//! # Why this exists
//!
//! Every other benchmark in this repository is taken at the storage engine, so
//! nothing in [Benchmarks](../../../docs/benchmarks.md) includes the things a
//! client pays for: JSON and Extended JSON conversion in both directions,
//! per-request token verification, HTTP framing, TLS, and the contention of
//! several clients at once. Until this existed there was **no honest answer to
//! "what throughput can a client expect"** — and that file's retracted-figure
//! note is what happened the last time one was quoted anyway.
//!
//! # It drives the shipped binary
//!
//! `CARGO_BIN_EXE_kimmyd` under the bench profile is the release-optimized
//! daemon, spawned as a child process and reached over a real socket, with TLS
//! configured through the real config file. Nothing here reaches into the
//! library: an in-process router would measure a program nobody runs, and the
//! cluster harness already established that a real node is the only thing
//! whose behaviour counts.
//!
//! # Method, and the parts of it that matter
//!
//! - **Warm-up is discarded.** A first request against a fresh node is slow for
//!   reasons that are not the feature under test — the cursor drive measured
//!   20.7 ms on page zero and sub-millisecond after. Each cell runs a fixed
//!   warm-up before the clock starts.
//! - **Percentiles, not just a mean.** A mean throughput hides the tail, and
//!   the tail is what a client experiences as "the database is slow".
//! - **The load generator shares this machine with the server**, so both are
//!   competing for the same cores. That understates the server and is stated
//!   rather than corrected for; the numbers are useful as ratios.
//! - **Recorded, not gated**, like every other benchmark here. Paste the table
//!   into `docs/benchmarks.md` with its conditions.
//!
//! ```bash
//! cargo bench -p kimmyd --bench http
//! KIMMY_BENCH_CONCURRENCY=1,8,32,64 KIMMY_BENCH_MS=3000 cargo bench -p kimmyd --bench http
//! KIMMY_BENCH_PARTS=cluster cargo bench -p kimmyd --bench http
//! ```
//!
//! `KIMMY_BENCH_PARTS` picks from `requests` (the matrix above), `collections`
//! (a load on a node that holds 200 collections, with the node's CPU during it
//! and just after), `large` (a dataset larger than the page cache) and
//! `cluster` (three nodes: how soon a write is readable on both peers, and how
//! fast a member that was away catches up). All four by default.

use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use serde_json::{Value, json};

const ROOT_PASSWORD: &str = "bench-root-password";
const JWT_SECRET: &str = "a-bench-secret-long-enough-to-be-accepted";
const CLUSTER_SECRET: &str = "a-bench-cluster-secret-long-enough-to-be-accepted";
/// Documents seeded before reads are measured.
const SEED: usize = 10_000;
/// Requests each cell throws away before the clock starts.
const WARMUP: usize = 200;
/// Documents in the dataset that does not fit the page cache: 4 KiB each, so
/// about 400 MiB of documents and as much again of their log, against a default
/// cache of 256 MiB.
const LARGE: usize = 100_000;
/// Collections on the node the `collections` part loads.
const COLLECTIONS: usize = 200;
/// How long the first start of a store may take: it writes the whole commit log,
/// 256 MiB, and the members of a cluster do so at once on one disk.
const FIRST_START: Duration = Duration::from_secs(180);
/// How long a node may take to open a store it had before.
const RESTART: Duration = Duration::from_secs(30);
/// Documents written while a member is away, for it to catch up on.
const MISSED: usize = 100_000;

/// The number of the next request, over the whole run and never given twice: a
/// replace with a body the document already has is answered without a commit, and
/// an insert of an id that is there is refused, so a cell that began where the one
/// before it did would measure requests that write nothing. It starts above every
/// value the seeded documents hold.
static NEXT: AtomicUsize = AtomicUsize::new(SEED);

// A port chosen below the ephemeral range, as the harnesses choose theirs: a
// port the kernel handed out for an ephemeral bind and then released could be
// given to an outbound connection before the node bound it.
#[path = "../tests/ports/mod.rs"]
mod ports;

/// One spawned `kimmyd`, killed on drop.
struct Node {
    child: Child,
    base: String,
    dir: tempfile::TempDir,
}

impl Node {
    fn spawn(tls: bool) -> Node {
        Self::spawn_with(tls, "")
    }

    /// Three members that name each other as seeds.
    fn spawn_cluster() -> [Node; 3] {
        let ports = [ports::choose(), ports::choose(), ports::choose()];
        std::array::from_fn(|me| {
            let seeds: Vec<String> = (0..3)
                .filter(|peer| *peer != me)
                .map(|peer| format!("\"127.0.0.1:{}\"", ports[peer]))
                .collect();
            Self::spawn_with(
                false,
                &format!(
                    "\n[cluster]\nenabled = true\nbind = \"127.0.0.1:{}\"\nseeds = [{}]\n\
                     cluster_secret = \"{CLUSTER_SECRET}\"\n",
                    ports[me],
                    seeds.join(", "),
                ),
            )
        })
    }

    fn spawn_with(tls: bool, more_config: &str) -> Node {
        let dir = tempfile::tempdir().unwrap();
        let port = ports::choose();
        let mut tls_block = String::new();

        if tls {
            let issued = rcgen::generate_simple_self_signed(vec!["localhost".to_string()]).unwrap();
            let cert = dir.path().join("server.crt");
            let key = dir.path().join("server.key");
            std::fs::write(&cert, issued.cert.pem()).unwrap();
            std::fs::write(&key, issued.signing_key.serialize_pem()).unwrap();
            tls_block = format!(
                "\n[server.tls]\ncert_file = \"{}\"\nkey_file = \"{}\"\n",
                cert.display(),
                key.display()
            );
        }

        let config = format!(
            r#"
[server]
bind = "127.0.0.1:{port}"
# Off: this measures the client protocol, and an unused endpoint is a
# difference between the thing measured and the thing described.
mcp = false

[storage]
data_dir = "{data}"

[auth]
jwt_secret = "{JWT_SECRET}"
{tls_block}{more_config}"#,
            data = dir.path().join("data").display(),
        );
        let config_path = dir.path().join("kimmy.toml");
        std::fs::write(&config_path, config).unwrap();

        let scheme = if tls { "https" } else { "http" };
        let child = Self::start(&dir);
        Node { child, base: format!("{scheme}://localhost:{port}"), dir }
    }

    fn start(dir: &tempfile::TempDir) -> Child {
        let log = std::fs::File::create(dir.path().join("node.log")).unwrap();
        Command::new(env!("CARGO_BIN_EXE_kimmyd"))
            .arg("--config")
            .arg(dir.path().join("kimmy.toml"))
            .env("KIMMY_ROOT_PASSWORD", ROOT_PASSWORD)
            // `cargo bench` builds the daemon with the test features of its
            // development dependencies, which give a store the tests' small
            // commit log. Measured is the log of a build that ships.
            .env("KIMMY_TEST_FULL_SIZE_LOG", "1")
            .stdout(Stdio::from(log.try_clone().unwrap()))
            .stderr(Stdio::from(log))
            .spawn()
            .expect("spawning kimmyd")
    }

    fn stop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }

    /// The same node again, on the store it left.
    fn restart(&mut self) {
        self.child = Self::start(&self.dir);
    }

    /// Wait until what `/readyz` answers is `enough`.
    async fn answers(
        &self,
        client: &reqwest::Client,
        within: Duration,
        enough: impl Fn(reqwest::StatusCode, &Value) -> bool,
    ) {
        let deadline = Instant::now() + within;
        loop {
            let answer = match client.get(self.url("/readyz")).send().await {
                Ok(res) => {
                    let status = res.status();
                    let body: Value = res.json().await.unwrap_or_default();
                    if enough(status, &body) {
                        return;
                    }
                    format!("{status} {body}")
                }
                Err(e) => e.to_string(),
            };
            // The node's directory goes with the panic, so what it logged is said here.
            assert!(
                Instant::now() < deadline,
                "the node was not up within {within:?}; /readyz: {answer}\nits log:\n{}",
                std::fs::read_to_string(self.dir.path().join("node.log")).unwrap_or_default(),
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    /// The CPU time the node has used so far, where `/proc` says.
    fn cpu(&self) -> Option<Duration> {
        let stat = std::fs::read_to_string(format!("/proc/{}/stat", self.child.id())).ok()?;
        // After the command's name, which may hold spaces: user and system time
        // are the 12th and 13th fields from there, in ticks of 10 ms.
        let fields: Vec<&str> = stat.rsplit_once(')')?.1.split_whitespace().collect();
        let ticks = fields.get(11)?.parse::<u64>().ok()? + fields.get(12)?.parse::<u64>().ok()?;
        Some(Duration::from_millis(ticks * 10))
    }

    fn url(&self, path: &str) -> String {
        format!("{}{path}", self.base)
    }
}

impl Drop for Node {
    fn drop(&mut self) {
        self.stop();
    }
}

/// What one cell of the matrix measured.
struct Measurement {
    scenario: &'static str,
    /// Carried from the scenario so the report can separate reads from writes.
    /// Averaging them together would hide the finding: reads scale with
    /// clients and writes share one writer.
    kind: Kind,
    transport: &'static str,
    concurrency: usize,
    requests: usize,
    elapsed: Duration,
    /// Every request's latency, sorted. Kept whole rather than summarized as it
    /// goes, because a percentile computed from a running summary is a
    /// different number from the one a client would report.
    latencies: Vec<Duration>,
    /// Requests that were not answered with success: not in the rate, and said.
    failed: usize,
    /// The node's CPU over the same time as the rate, in cores.
    cores: String,
}

impl Measurement {
    fn per_second(&self) -> f64 {
        self.requests as f64 / self.elapsed.as_secs_f64()
    }

    fn percentile(&self, p: f64) -> Duration {
        if self.latencies.is_empty() {
            return Duration::ZERO;
        }
        let rank = ((self.latencies.len() as f64 - 1.0) * p).round() as usize;
        self.latencies[rank]
    }
}

fn ms(d: Duration) -> String {
    format!("{:.2}", d.as_secs_f64() * 1000.0)
}

/// A request the harness can repeat.
#[derive(Clone)]
struct Scenario {
    name: &'static str,
    /// Given the node's base URL and a per-request sequence number, the method,
    /// URL and body to send. Takes the base rather than the node so a worker
    /// needs nothing but a string — the child process belongs to the harness.
    build: fn(&str, usize) -> (reqwest::Method, String, Option<Value>),
    kind: Kind,
}

/// What a scenario does, which is the table it is reported in.
#[derive(Clone, Copy, PartialEq)]
enum Kind {
    Read,
    Write,
    /// A write that uses its document up, so each cell is given its own.
    Delete,
    Mixed,
}

fn scenarios() -> Vec<Scenario> {
    vec![
        Scenario { name: "point read", build: point_read, kind: Kind::Read },
        Scenario {
            name: "find, page of 100",
            build: |base, _| {
                (
                    reqwest::Method::POST,
                    format!("{base}/v1/db/bench/coll/docs/find"),
                    Some(json!({ "filter": { "qty": { "$gte": 0 } }, "limit": 100 })),
                )
            },
            kind: Kind::Read,
        },
        Scenario {
            name: "count, whole collection",
            build: |base, _| {
                (
                    reqwest::Method::POST,
                    format!("{base}/v1/db/bench/coll/docs/count"),
                    Some(json!({ "filter": {} })),
                )
            },
            kind: Kind::Read,
        },
        Scenario {
            name: "insert one",
            build: |base, i| {
                (
                    reqwest::Method::POST,
                    format!("{base}/v1/db/bench/coll/writes/docs"),
                    Some(document(1_000_000 + i as i64)),
                )
            },
            kind: Kind::Write,
        },
        Scenario {
            name: "bulk insert 100",
            build: |base, i| {
                let first = 10_000_000 + (i as i64) * 100;
                let batch: Vec<Value> = (0..100).map(|n| document(first + n)).collect();
                (
                    reqwest::Method::POST,
                    format!("{base}/v1/db/bench/coll/writes/bulk"),
                    Some(json!(batch)),
                )
            },
            kind: Kind::Write,
        },
        Scenario { name: "replace one", build: replace, kind: Kind::Write },
        Scenario {
            name: "replace one, always the same document",
            build: |base, i| {
                let mut body = document(0);
                body["qty"] = json!(i);
                (
                    reqwest::Method::PUT,
                    format!("{base}/v1/db/bench/coll/updates/docs/0"),
                    Some(body),
                )
            },
            kind: Kind::Write,
        },
        Scenario {
            name: "delete one",
            build: |base, i| {
                (reqwest::Method::DELETE, format!("{base}/v1/db/bench/coll/deletes/docs/{i}"), None)
            },
            kind: Kind::Delete,
        },
        Scenario {
            name: "three point reads to one replace",
            build: |base, i| if i % 4 == 0 { replace(base, i) } else { point_read(base, i) },
            kind: Kind::Mixed,
        },
    ]
}

fn point_read(base: &str, i: usize) -> (reqwest::Method, String, Option<Value>) {
    (reqwest::Method::GET, format!("{base}/v1/db/bench/coll/docs/docs/{}", i % SEED), None)
}

fn replace(base: &str, i: usize) -> (reqwest::Method, String, Option<Value>) {
    let id = i % SEED;
    let mut body = document(id as i64);
    body["qty"] = json!(i);
    (reqwest::Method::PUT, format!("{base}/v1/db/bench/coll/updates/docs/{id}"), Some(body))
}

/// A document of a size a real application might store — the same shape the
/// storage benchmarks use, so the two sets of numbers are comparable.
fn document(id: i64) -> Value {
    json!({
        "_id": id,
        "sku": format!("SKU-{id:08}"),
        "name": "a product with a name of unremarkable length",
        "qty": id % 500,
        "tags": ["alpha", "beta", "gamma"],
        "address": { "city": "Springfield", "zip": "12345" },
    })
}

/// A node on an empty store serves.
async fn wait_ready(client: &reqwest::Client, node: &Node) {
    node.answers(client, FIRST_START, |status, _| status.is_success()).await;
}

/// A node that was started again has opened its store. It can still have to catch up.
async fn wait_open(client: &reqwest::Client, node: &Node) {
    node.answers(client, RESTART, |_, body| body["error"] != "starting").await;
}

async fn login(client: &reqwest::Client, node: &Node) -> String {
    let body: Value = client
        .post(node.url("/v1/auth/login"))
        .json(&json!({ "user": "root", "password": ROOT_PASSWORD }))
        .send()
        .await
        .expect("login")
        .json()
        .await
        .expect("a token");
    body["token"].as_str().expect("a token").to_string()
}

async fn seed(client: &reqwest::Client, node: &Node, token: &str) {
    for coll in ["docs", "writes", "updates", "deletes"] {
        create(client, node, token, coll).await;
    }
    load(client, node, token, "docs", 0..SEED, document).await;
    load(client, node, token, "updates", 0..SEED, document).await;
}

async fn create(client: &reqwest::Client, node: &Node, token: &str, coll: &str) {
    let res = client
        .post(node.url("/v1/db/bench/collections"))
        .bearer_auth(token)
        .json(&json!({ "name": coll }))
        .send()
        .await
        .expect("creating a collection");
    assert!(res.status().is_success(), "creating {coll}: {}", res.status());
}

/// Store the documents `ids` name. In batches, because one at a time is minutes
/// of commits and none of it is what is being measured.
async fn load(
    client: &reqwest::Client,
    node: &Node,
    token: &str,
    coll: &str,
    ids: std::ops::Range<usize>,
    document: fn(i64) -> Value,
) {
    for chunk in ids.collect::<Vec<_>>().chunks(500) {
        let batch: Vec<Value> = chunk.iter().map(|i| document(*i as i64)).collect();
        let res = client
            .post(node.url(&format!("/v1/db/bench/coll/{coll}/bulk")))
            .bearer_auth(token)
            .json(&batch)
            .send()
            .await
            .expect("seeding");
        assert!(res.status().is_success(), "seeding: {}", res.status());
    }
}

/// Run one cell: `concurrency` clients hammering one scenario for `duration`.
async fn measure(
    client: &reqwest::Client,
    node: &Node,
    token: &str,
    scenario: &Scenario,
    transport: &'static str,
    concurrency: usize,
    duration: Duration,
) -> Measurement {
    // Each delete is of the document its number names, and those are stored first.
    let deletes_end = (scenario.kind == Kind::Delete).then(|| {
        // More than the cell can use: a delete that finds nothing is not a delete.
        NEXT.load(Ordering::Relaxed) + WARMUP + 20 * duration.as_millis() as usize
    });
    if let Some(end) = deletes_end {
        load(client, node, token, "deletes", NEXT.load(Ordering::Relaxed)..end, document).await;
        until_idle(node).await;
    }

    // Warm-up, discarded. Connection setup, TLS handshakes, the first read of
    // a page from disk and the token cache all land here rather than in the
    // measurement.
    for _ in 0..WARMUP {
        let i = NEXT.fetch_add(1, Ordering::Relaxed);
        let (method, url, body) = (scenario.build)(&node.base, i);
        let mut req = client.request(method, url).bearer_auth(token);
        if let Some(body) = body {
            req = req.json(&body);
        }
        let _ = req.send().await;
    }

    let cpu = node.cpu();
    let started = Instant::now();
    let deadline = started + duration;

    let mut workers = Vec::new();
    for _ in 0..concurrency {
        let client = client.clone();
        let token = token.to_string();
        let scenario = scenario.clone();
        let base = node.base.clone();
        workers.push(tokio::spawn(async move {
            let (mut latencies, mut failed) = (Vec::new(), 0);
            while Instant::now() < deadline {
                let i = NEXT.fetch_add(1, Ordering::Relaxed);
                let (method, url, body) = (scenario.build)(&base, i);
                let mut req = client.request(method, url).bearer_auth(&token);
                if let Some(body) = body {
                    req = req.json(&body);
                }
                let at = Instant::now();
                match req.send().await {
                    Ok(res) => {
                        // Drain the body: a client's cost includes reading the
                        // answer, and not reading it would measure the server
                        // writing into a socket buffer.
                        let status = res.status();
                        let _ = res.bytes().await;
                        if status.is_success() {
                            latencies.push(at.elapsed());
                        } else {
                            failed += 1;
                        }
                    }
                    Err(_) => failed += 1,
                }
            }
            (latencies, failed)
        }));
    }

    let (mut latencies, mut failed) = (Vec::new(), 0);
    for worker in workers {
        let (of_one, failed_of_one) = worker.await.expect("a worker");
        latencies.extend(of_one);
        failed += failed_of_one;
    }
    let elapsed = started.elapsed();
    let cores = cores(cpu, node.cpu(), elapsed);
    if let Some(end) = deletes_end {
        let used = NEXT.swap(end, Ordering::Relaxed);
        assert!(used <= end, "the cell deleted every document stored for it, and went on");
    }
    latencies.sort_unstable();

    Measurement {
        scenario: scenario.name,
        kind: scenario.kind,
        transport,
        concurrency,
        requests: latencies.len(),
        elapsed,
        latencies,
        failed,
        cores,
    }
}

fn report(measurements: &[Measurement]) {
    // Reads and writes in separate tables rather than one, because they answer
    // different questions: how far reads scale, and where writes stop.
    for (kinds, heading) in [
        (&[Kind::Read][..], "Reads"),
        (&[Kind::Write, Kind::Delete][..], "Writes"),
        (&[Kind::Mixed][..], "Reads and writes together"),
    ] {
        if !measurements.iter().any(|m| kinds.contains(&m.kind)) {
            continue;
        }
        println!("\n### {heading}\n");
        println!("| Scenario | Transport | Clients | req/s | p50 ms | p95 ms | p99 ms |");
        println!("|---|---|---:|---:|---:|---:|---:|");
        for m in measurements.iter().filter(|m| kinds.contains(&m.kind)) {
            println!(
                "| {} | {} | {} | **{:.0}** | {} | {} | {} |",
                m.scenario,
                m.transport,
                m.concurrency,
                m.per_second(),
                ms(m.percentile(0.50)),
                ms(m.percentile(0.95)),
                ms(m.percentile(0.99)),
            );
        }
    }
    for m in measurements.iter().filter(|m| m.failed > 0) {
        println!(
            "\n{} requests of \"{}\" ({}, {} clients) failed and are not in its rate",
            m.failed, m.scenario, m.transport, m.concurrency
        );
    }
    println!();
}

#[tokio::main]
async fn main() {
    // `cargo bench` passes `--bench` to every target; there are no other flags
    // to parse, so anything else is a filter this harness does not implement.
    let duration = Duration::from_millis(
        std::env::var("KIMMY_BENCH_MS").ok().and_then(|v| v.parse().ok()).unwrap_or(2_000),
    );
    let concurrencies: Vec<usize> = std::env::var("KIMMY_BENCH_CONCURRENCY")
        .ok()
        .map(|v| v.split(',').filter_map(|n| n.trim().parse().ok()).collect())
        .unwrap_or_else(|| vec![1, 8, 32]);

    println!("kimmyd HTTP benchmark — the shipped binary, over a real socket");
    println!(
        "  {SEED} documents seeded · {} ms per cell after {WARMUP} discarded warm-up requests",
        duration.as_millis()
    );
    println!("  the load generator shares this machine with the server");

    let parts = std::env::var("KIMMY_BENCH_PARTS")
        .unwrap_or_else(|_| "requests,collections,large,cluster".to_string());
    let part = |name: &str| parts.split(',').any(|p| p.trim() == name);
    let most = concurrencies.iter().copied().max().unwrap_or(1);

    if part("requests") {
        requests(&concurrencies, duration).await;
    }
    if part("collections") {
        many_collections(most, duration).await;
    }
    if part("large") {
        larger_than_the_cache(&concurrencies, duration).await;
    }
    if part("cluster") {
        cluster().await;
    }
}

fn client() -> reqwest::Client {
    reqwest::Client::builder()
        // The certificate is generated per run, so trusting it by name is not
        // possible and not the point: this measures the cost of TLS, not of a PKI.
        .danger_accept_invalid_certs(true)
        .build()
        .expect("a client")
}

/// Every scenario, over plaintext and over TLS.
async fn requests(concurrencies: &[usize], duration: Duration) {
    let mut measurements = Vec::new();

    for (tls, transport) in [(false, "plaintext"), (true, "TLS")] {
        let node = Node::spawn(tls);
        let client = client();
        wait_ready(&client, &node).await;
        let token = login(&client, &node).await;
        seed(&client, &node, &token).await;

        for scenario in scenarios() {
            for &concurrency in concurrencies {
                measurements.push(
                    measure(&client, &node, &token, &scenario, transport, concurrency, duration)
                        .await,
                );
            }
        }
    }

    report(&measurements);

    // The two findings worth stating in the output itself, because they are
    // what the numbers are *for*.
    let read = measurements.iter().filter(|m| m.scenario == "point read");
    if let (Some(one), Some(many)) = (
        read.clone().find(|m| m.concurrency == 1 && m.transport == "plaintext"),
        read.clone().max_by_key(|m| (m.transport == "plaintext", m.concurrency)),
    ) {
        println!(
            "reads scale with clients: {:.0}/s at 1 client → {:.0}/s at {}",
            one.per_second(),
            many.per_second(),
            many.concurrency,
        );
    }
    let writes = measurements.iter().filter(|m| m.scenario == "insert one");
    if let (Some(one), Some(many)) = (
        writes.clone().find(|m| m.concurrency == 1 && m.transport == "plaintext"),
        writes.clone().max_by_key(|m| (m.transport == "plaintext", m.concurrency)),
    ) {
        println!(
            "writes share commits: {:.0}/s at 1 client → {:.0}/s at {} — one redb writer, so \
             they gain only by going to the disk together",
            one.per_second(),
            many.per_second(),
            many.concurrency,
        );
    }
}

/// Bulk inserts into one collection, on a node that holds two collections and on
/// one that holds [`COLLECTIONS`]. What a write costs must not depend on how many
/// collections it is not for, and that shows in the node's CPU before it shows in
/// the rate: a background worker behind the load is still busy when it ends.
async fn many_collections(concurrency: usize, duration: Duration) {
    println!("\n### Collections the load is not for\n");
    println!(
        "| Collections | Scenario | Clients | req/s | node CPU, cores | \
         cores in the 2 s after |"
    );
    println!("|---:|---|---:|---:|---:|---:|");
    for collections in [2, COLLECTIONS] {
        let node = Node::spawn(false);
        let client = client();
        wait_ready(&client, &node).await;
        let token = login(&client, &node).await;
        create(&client, &node, &token, "writes").await;
        for n in 1..collections {
            create(&client, &node, &token, &format!("other-{n}")).await;
        }
        for scenario in scenarios() {
            if !["insert one", "bulk insert 100"].contains(&scenario.name) {
                continue;
            }
            until_idle(&node).await;
            let m = measure(&client, &node, &token, &scenario, "plaintext", concurrency, duration)
                .await;
            assert_eq!(m.failed, 0, "{} of its requests failed", m.scenario);
            let (cpu, at) = (node.cpu(), Instant::now());
            tokio::time::sleep(Duration::from_secs(2)).await;
            let after = cores(cpu, node.cpu(), at.elapsed());
            println!(
                "| {collections} | {} | {concurrency} | **{:.0}** | {} | {after} |",
                m.scenario,
                m.per_second(),
                m.cores,
            );
        }
    }
}

/// What an earlier load left the node to do is done, or a minute has gone by.
async fn until_idle(node: &Node) {
    let deadline = Instant::now() + Duration::from_secs(60);
    while Instant::now() < deadline {
        let before = node.cpu();
        tokio::time::sleep(Duration::from_millis(500)).await;
        // A tick or two in half a second is the node at rest.
        match (before, node.cpu()) {
            (Some(before), Some(now)) if now.saturating_sub(before).as_millis() > 20 => {}
            _ => return,
        }
    }
}

fn cores(from: Option<Duration>, to: Option<Duration>, over: Duration) -> String {
    match (from, to) {
        (Some(from), Some(to)) => {
            format!("{:.2}", to.saturating_sub(from).as_secs_f64() / over.as_secs_f64())
        }
        _ => "not known".to_string(),
    }
}

/// Reads and replaces spread over a dataset larger than the page cache.
async fn larger_than_the_cache(concurrencies: &[usize], duration: Duration) {
    /// An id far from the last one: neighbours share a page, and would be read
    /// from the cache whatever its size.
    fn scattered(i: usize) -> usize {
        i.wrapping_mul(2_654_435_761) % LARGE
    }
    fn large(id: i64) -> Value {
        // Varied, so that nothing on the way to the disk can shrink it.
        let mut state = id as u64 + 1;
        let text: String = (0..4_096 / 16)
            .map(|_| {
                state = state.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1_442_695_041);
                format!("{state:016x}")
            })
            .collect();
        json!({ "_id": id, "text": text })
    }

    let node = Node::spawn(false);
    let client = client();
    wait_ready(&client, &node).await;
    let token = login(&client, &node).await;
    create(&client, &node, &token, "large").await;
    let at = Instant::now();
    load(&client, &node, &token, "large", 0..LARGE, large).await;
    println!("\n### A dataset larger than the page cache");
    println!("\n{LARGE} documents of 4 KiB, stored in {:.1} s", at.elapsed().as_secs_f64());

    let mut measurements = Vec::new();
    for scenario in [
        Scenario {
            name: "point read, any of the large set",
            build: |base, i| {
                let id = scattered(i);
                (reqwest::Method::GET, format!("{base}/v1/db/bench/coll/large/docs/{id}"), None)
            },
            kind: Kind::Read,
        },
        Scenario {
            name: "replace one, any of the large set",
            build: |base, i| {
                let id = scattered(i);
                let mut body = large((LARGE + i) as i64);
                body["_id"] = json!(id);
                (
                    reqwest::Method::PUT,
                    format!("{base}/v1/db/bench/coll/large/docs/{id}"),
                    Some(body),
                )
            },
            kind: Kind::Write,
        },
    ] {
        for &concurrency in concurrencies {
            measurements.push(
                measure(&client, &node, &token, &scenario, "plaintext", concurrency, duration)
                    .await,
            );
        }
    }
    report(&measurements);
}

/// Three members: how soon a write is readable on both peers, and how fast a
/// member that was away catches up.
async fn cluster() {
    const WRITES: usize = 300;

    let started = Instant::now();
    let mut nodes = Node::spawn_cluster();
    let client = client();
    for node in &nodes {
        wait_ready(&client, node).await;
    }
    let first_start = started.elapsed().as_secs_f64();
    let mut tokens = Vec::new();
    for node in &nodes {
        tokens.push(login(&client, node).await);
    }
    create(&client, &nodes[0], &tokens[0], "docs").await;
    load(&client, &nodes[0], &tokens[0], "docs", 0..100, document).await;
    for peer in 1..3 {
        until_it_holds(&client, &nodes[peer], &tokens[peer], 100).await;
    }

    let (mut sent, mut acknowledged) = (Vec::new(), Vec::new());
    for n in 0..WRITES {
        let id = 1_000 + n;
        let readers: Vec<_> = (1..3)
            .map(|peer| {
                let (client, token) = (client.clone(), tokens[peer].clone());
                let url = nodes[peer].url(&format!("/v1/db/bench/coll/docs/docs/{id}"));
                tokio::spawn(async move {
                    // Asked again as soon as it is answered: a pause would be rounded
                    // up to a timer's millisecond, which is a good part of what is
                    // measured. So the answer is late by one read at most.
                    let deadline = Instant::now() + Duration::from_secs(30);
                    loop {
                        let answer = client.get(&url).bearer_auth(&token).send().await;
                        if answer.is_ok_and(|res| res.status().is_success()) {
                            return Instant::now();
                        }
                        assert!(Instant::now() < deadline, "the write never reached {url}");
                    }
                })
            })
            .collect();
        let at = Instant::now();
        let res = client
            .post(nodes[0].url("/v1/db/bench/coll/docs/docs"))
            .bearer_auth(&tokens[0])
            .json(&document(id as i64))
            .send()
            .await
            .expect("a write");
        assert!(res.status().is_success(), "a write: {}", res.status());
        let acked = Instant::now();
        let mut both = acked;
        for reader in readers {
            both = both.max(reader.await.expect("a reader"));
        }
        sent.push(both - at);
        acknowledged.push(both - acked);
        // Spaced, so each is a round of its own: writes close together share one.
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    println!("\n### Three members\n");
    println!("started together on empty stores, all were ready after {first_start:.1} s\n");
    println!("| A write readable on both peers | p50 ms | p95 ms | p99 ms |");
    println!("|---|---:|---:|---:|");
    for (from, mut all) in
        [("after the request was sent", sent), ("after its answer", acknowledged)]
    {
        all.sort_unstable();
        let at = |p: f64| ms(all[((all.len() as f64 - 1.0) * p).round() as usize]);
        println!("| {from} | {} | {} | {} |", at(0.50), at(0.95), at(0.99));
    }

    // The member is killed, as one that lost its power is, and the others go on.
    nodes[2].stop();
    load(&client, &nodes[0], &tokens[0], "docs", 1_000_000..1_000_000 + MISSED, document).await;
    until_it_holds(&client, &nodes[1], &tokens[1], 100 + WRITES + MISSED).await;
    nodes[2].restart();
    let at = Instant::now();
    wait_open(&client, &nodes[2]).await;
    until_it_holds(&client, &nodes[2], &tokens[2], 100 + WRITES + MISSED).await;
    let took = at.elapsed().as_secs_f64();
    println!(
        "\na member started again {MISSED} documents behind held them all after {took:.1} s \
         ({:.0} documents/s, its start included)",
        MISSED as f64 / took,
    );
}

async fn until_it_holds(client: &reqwest::Client, node: &Node, token: &str, documents: usize) {
    let deadline = Instant::now() + Duration::from_secs(600);
    loop {
        // An error is a node that is still starting, or has yet to hear of the
        // collection.
        if let Ok(res) = client
            .post(node.url("/v1/db/bench/coll/docs/count"))
            .bearer_auth(token)
            .json(&json!({ "filter": {} }))
            .send()
            .await
            && res.status().is_success()
        {
            let body: Value = res.json().await.expect("a count");
            if body["count"].as_u64() == Some(documents as u64) {
                return;
            }
        }
        assert!(Instant::now() < deadline, "the member never held {documents} documents");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}
