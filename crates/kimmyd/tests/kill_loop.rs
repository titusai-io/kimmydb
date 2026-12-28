//! A real node is killed with `SIGKILL` again and again while clients write to it and read from it, and each next start has
//! to hold every write that was answered and every one that a reader was shown (ADR-305).
//!
//! What is killed is the process and not the machine: everything it wrote is there, and what it had not written is not. A
//! power cut, which can lose what was written and not synced, is `kimmy_storage`'s `commit_log::crash_tests`.

#![cfg(unix)]

use std::collections::BTreeMap;
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering::SeqCst};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

use serde_json::{Value, json};

mod ports;

/// How many times each store is killed.
const KILLS: &str = "KIMMY_TEST_KILLS";
/// How many stores there are, each with a node of its own.
const STORES: &str = "KIMMY_TEST_KILL_STORES";

const PATIENCE: Duration = Duration::from_secs(60);
const WRITERS: usize = 4;
/// What a writer keeps, so that a long run's store stays small.
const KEPT: usize = 60;

fn from_env(name: &str, or: u64) -> u64 {
    std::env::var(name).ok().map_or(or, |set| set.parse().expect(name))
}

struct Node {
    child: Child,
    port: OnceLock<u16>,
    log: std::path::PathBuf,
}

impl Drop for Node {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

impl Node {
    fn start(dir: &Path) -> Node {
        let config = dir.join("node.toml");
        let text = format!(
            "[server]\nbind = \"127.0.0.1:0\"\n[storage]\ndata_dir = \"{}\"\n[auth]\njwt_secret = \
             \"a-kill-loop-harness-jwt-secret-value\"\n",
            dir.join("data").display()
        );
        std::fs::write(&config, text).unwrap();
        let log = dir.join("stdout.log");
        let child = Command::new(env!("CARGO_BIN_EXE_kimmyd"))
            .arg("--config")
            .arg(&config)
            .env("KIMMY_ROOT_PASSWORD", "harness-root-password")
            .env_remove("RUST_LOG")
            .stdout(Stdio::from(std::fs::File::create(&log).unwrap()))
            .stderr(Stdio::from(std::fs::File::create(dir.join("stderr.log")).unwrap()))
            .spawn()
            .expect("spawning kimmyd");
        Node { child, port: OnceLock::new(), log }
    }

    fn log(&self) -> String {
        std::fs::read_to_string(&self.log).unwrap_or_default()
    }

    async fn ready(&mut self, client: &reqwest::Client) {
        let deadline = Instant::now() + PATIENCE;
        let mut line = ports::LineWait::default();
        loop {
            if self.port.get().is_none() {
                let bound =
                    ports::bound_http_port(&self.log, ports::BOUND_HTTP_LINE, self.child.id(), &[]);
                match line.judge(bound, ports::BOUND_HTTP_LINE) {
                    Ok(Some(port)) => {
                        let _ = self.port.set(port);
                    }
                    Ok(None) => {}
                    Err(why) => panic!("{why}; log: {}", self.log()),
                }
            }
            if self.port.get().is_some()
                && let Ok(answer) = client.get(self.url("/readyz")).send().await
                && answer.status().is_success()
            {
                return;
            }
            if let Ok(Some(status)) = self.child.try_wait() {
                panic!("the start after a kill ended ({status}); log: {}", self.log());
            }
            assert!(Instant::now() < deadline, "never became ready; log: {}", self.log());
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    fn url(&self, path: &str) -> String {
        format!("http://127.0.0.1:{}{path}", self.port.get().expect("a bound port"))
    }

    fn kill(mut self) {
        self.child.kill().unwrap();
        self.child.wait().unwrap();
    }
}

/// What one writer knows of its documents.
#[derive(Default)]
struct Kept {
    /// By `_id`, with the value last answered for.
    docs: BTreeMap<String, i64>,
    next: i64,
    /// Asked for and not answered: each `_id` with what it holds if it was done, or `None` for a delete. All or none of it.
    unanswered: Vec<(String, Option<i64>)>,
}

/// The highest value a reader was shown of each writer's `counter`.
type Shown = [AtomicI64; WRITERS];

struct Client {
    http: reqwest::Client,
    base: String,
    token: String,
}

impl Client {
    async fn ask(
        &self,
        method: reqwest::Method,
        path: &str,
        body: Option<Value>,
    ) -> Option<(u16, Value)> {
        let url = format!("{}/v1/db/shop/coll/orders{path}", self.base);
        let mut request = self.http.request(method, url).bearer_auth(&self.token);
        if let Some(body) = body {
            request = request.json(&body);
        }
        let answer = request.send().await.ok()?;
        let status = answer.status().as_u16();
        Some((status, answer.json().await.ok()?))
    }
}

/// Write until the node is gone. The step that was not answered is left in `kept`.
async fn write(client: &Client, writer: usize, kept: &mut Kept, answered: &AtomicU64) {
    use reqwest::Method;
    loop {
        let n = kept.next;
        kept.next += 1;
        let id = |i: i64| format!("{writer}-{n}-{i}");
        let doc =
            |id: &str, v: i64| json!({ "_id": id, "w": writer, "v": v, "pad": "x".repeat(200) });
        let oldest = kept.docs.keys().find(|id| !id.starts_with("counter")).cloned();
        let (step, request) = match (n % 4, oldest) {
            (0, _) => {
                let id = format!("counter-{writer}");
                let path = format!("/docs/{id}?upsert=true");
                (vec![(id.clone(), Some(n))], (Method::PUT, path, Some(doc(&id, n))))
            }
            (1, _) => {
                let docs: Vec<_> = (0..8).map(|i| (id(i), Some(n))).collect();
                let body = docs.iter().map(|(id, _)| doc(id, n)).collect();
                (docs, (Method::POST, "/bulk".into(), Some(Value::Array(body))))
            }
            (2, Some(oldest)) if kept.docs.len() > KEPT => {
                let body = json!({ "filter": { "w": writer, "_id": { "$ne": format!("counter-{writer}") }, "v": kept.docs[&oldest] }, "multi": true });
                let v = kept.docs[&oldest];
                let gone =
                    kept.docs.iter().filter(|(id, at)| **at == v && !id.starts_with("counter"));
                let gone = gone.map(|(id, _)| (id.clone(), None)).collect();
                (gone, (Method::POST, "/delete".into(), Some(body)))
            }
            _ => (vec![(id(0), Some(n))], (Method::POST, "/docs".into(), Some(doc(&id(0), n)))),
        };
        kept.unanswered = step;
        let (method, path, body) = request;
        match client.ask(method, &path, body).await {
            None => return,
            Some((status, body)) => {
                assert!((200..300).contains(&status), "writer {writer}, {path}: {status} {body}");
                for (id, v) in std::mem::take(&mut kept.unanswered) {
                    match v {
                        Some(v) => kept.docs.insert(id, v),
                        None => kept.docs.remove(&id),
                    };
                }
                answered.fetch_add(1, SeqCst);
            }
        }
    }
}

/// Read the counters until the node is gone.
async fn read(client: &Client, shown: &Shown, stop: &AtomicBool) {
    while !stop.load(SeqCst) {
        for (writer, highest) in shown.iter().enumerate() {
            let path = format!("/docs/counter-{writer}");
            let Some((status, body)) = client.ask(reqwest::Method::GET, &path, None).await else {
                return;
            };
            if status == 200 {
                highest.fetch_max(body["v"].as_i64().expect("a counter"), SeqCst);
            }
        }
    }
}

/// What the node holds of a writer against what the writer knows. The step that was not answered is there or it is not, all
/// of it, and is known from then on.
async fn check(client: &Client, writer: usize, kept: &mut Kept, shown: i64) {
    let body = json!({ "filter": { "w": writer }, "limit": 10_000, "projection": { "v": 1 } });
    let (status, found) =
        client.ask(reqwest::Method::POST, "/find", Some(body)).await.expect("an answer");
    assert_eq!(status, 200, "{found}");
    let found: BTreeMap<String, i64> = found["documents"]
        .as_array()
        .expect("documents")
        .iter()
        .map(|doc| (doc["_id"].as_str().unwrap().to_string(), doc["v"].as_i64().unwrap()))
        .collect();
    let mut done = kept.docs.clone();
    for (id, v) in std::mem::take(&mut kept.unanswered) {
        match v {
            Some(v) => done.insert(id, v),
            None => done.remove(&id),
        };
    }
    if found != kept.docs {
        let first = |of: &BTreeMap<String, i64>| {
            let mut ids = of.keys().chain(found.keys());
            let id = ids.find(|id| of.get(*id) != found.get(*id)).cloned();
            id.map(|id| format!("{id}: {:?} and not {:?}", found.get(&id), of.get(&id)))
        };
        assert!(
            found == done,
            "writer {writer} is missing a write that was answered: {:?}, or half of its last one: {:?}",
            first(&kept.docs),
            first(&done)
        );
        kept.docs = done;
    }
    let counter = found.get(&format!("counter-{writer}")).copied().unwrap_or(-1);
    assert!(counter >= shown, "writer {writer}: {shown} was shown, and the store has {counter}");
}

/// Kill a node `kills` times. -> writes answered, and starts that had commits to apply from the log.
async fn kill_again_and_again(kills: u64, seed: u64) -> (u64, u64) {
    let dir = tempfile::tempdir().unwrap();
    let http = reqwest::Client::new();
    let mut random = seed | 1;
    let mut next = |below: u64| {
        random ^= random << 13;
        random ^= random >> 7;
        random ^= random << 17;
        random % below
    };
    let shown: Arc<Shown> = Arc::new(std::array::from_fn(|_| AtomicI64::new(-1)));
    let answered = Arc::new(AtomicU64::new(0));
    let mut kept: [Kept; WRITERS] = Default::default();
    let (mut token, mut applied) = (None::<String>, 0);
    for kill in 0..=kills {
        // Now and then the start itself is killed, wherever it is.
        if kill > 0 && next(4) == 0 {
            let node = Node::start(dir.path());
            tokio::time::sleep(Duration::from_millis(next(150))).await;
            node.kill();
        }
        let mut node = Node::start(dir.path());
        node.ready(&http).await;
        applied += u64::from(node.log().contains("applied the commit log"));
        if token.is_none() {
            let body = json!({ "user": "root", "password": "harness-root-password" });
            let answer = http.post(node.url("/v1/auth/login")).json(&body).send().await.unwrap();
            let body: Value = answer.json().await.unwrap();
            token = Some(body["token"].as_str().expect("a token").to_string());
            let made = http
                .post(node.url("/v1/db/shop/collections"))
                .bearer_auth(token.as_ref().unwrap())
                .json(&json!({ "name": "orders" }))
                .send();
            assert!(made.await.unwrap().status().is_success());
        }
        let client = Arc::new(Client {
            http: http.clone(),
            base: node.url(""),
            token: token.clone().unwrap(),
        });
        for (writer, kept) in kept.iter_mut().enumerate() {
            check(&client, writer, kept, shown[writer].load(SeqCst)).await;
        }
        if kill == kills {
            break;
        }
        let stop = Arc::new(AtomicBool::new(false));
        let writers = kept.each_mut().map(std::mem::take).into_iter().enumerate().map(
            |(writer, mut kept)| {
                let (client, answered) = (Arc::clone(&client), Arc::clone(&answered));
                tokio::spawn(async move {
                    write(&client, writer, &mut kept, &answered).await;
                    kept
                })
            },
        );
        let writers: Vec<_> = writers.collect();
        let reader = tokio::spawn({
            let (client, shown, stop) =
                (Arc::clone(&client), Arc::clone(&shown), Arc::clone(&stop));
            async move { read(&client, &shown, &stop).await }
        });
        // Mostly in the middle of a few hundred writes, and at times long enough for a checkpoint of an idle node's.
        let after = if next(20) == 0 { 1500 } else { next(400) };
        tokio::time::sleep(Duration::from_millis(after)).await;
        node.kill();
        stop.store(true, SeqCst);
        for (writer, task) in writers.into_iter().enumerate() {
            kept[writer] = task.await.expect("a writer");
        }
        reader.await.expect("the reader");
    }
    (answered.load(SeqCst), applied)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn what_was_answered_or_shown_is_there_after_every_kill() {
    let (kills, stores) = (from_env(KILLS, 12), from_env(STORES, 1));
    let seed = from_env("KIMMY_TEST_SEED", std::process::id() as u64 * 7919);
    println!("seed {seed}: {kills} kills of each of {stores} stores");
    let all = (0..stores).map(|store| tokio::spawn(kill_again_and_again(kills, seed + 2 * store)));
    let (mut answered, mut applied) = (0, 0);
    for one in all.collect::<Vec<_>>() {
        let (more, times) = one.await.expect("a store");
        answered += more;
        applied += times;
    }
    println!("{answered} writes answered, {applied} starts applied commits from the log");
    // A slow machine answers some nine writes between two kills.
    assert!(answered > 3 * kills * stores, "premise: it wrote while it was killed: {answered}");
    assert!(applied * 2 > kills * stores, "premise: most kills left commits in the log: {applied}");
}
