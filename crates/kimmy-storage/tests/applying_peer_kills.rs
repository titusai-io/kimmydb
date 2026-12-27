//! A member that applies a peer's writes is killed with `SIGKILL` again and again, and each time its store is opened it
//! holds every entry its version vector says it does: the entry, and the document as the entries up to there make it.
//!
//! The vector is what a member asks its peers from, so an entry it covers and the store has not is one that nobody sends
//! again. The feed is of new documents and of writes to standing ones, so both ways a `field` entry is applied are met:
//! as it came, and by the join.
//!
//! `KIMMY_TEST_KILLS` is how many times each store is killed and `KIMMY_TEST_KILL_STORES` how many stores there are.

#![cfg(unix)]

use std::collections::BTreeMap;
use std::io::{BufRead, BufReader};
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use bson::{Document, doc};
use kimmy_core::{DocId, Hlc, MergePolicy, OplogEntry};
use kimmy_storage::{Engine, WalkScope};

const STORE: &str = "KIMMY_TEST_APPLYING_STORE";
const FEED: &str = "KIMMY_TEST_APPLYING_FEED";
const STORE_FILE: &str = "kimmy.redb";
const DOCS: i64 = 6_000;
/// The size of a pull's window, small so that a kill meets a commit often.
const WINDOW: usize = 128;

fn from_env(name: &str, or: u64) -> u64 {
    std::env::var(name).ok().map_or(or, |set| set.parse().expect(name))
}

/// What the peer has: a collection of each policy, written with new documents, and now and then a replace or a delete of
/// a standing one, and the last of them inserted again.
fn write_the_feed(dir: &Path) -> Vec<OplogEntry> {
    let peer = Engine::open(&dir.join("peer.redb")).unwrap();
    for (name, policy) in [("field", MergePolicy::Field), ("document", MergePolicy::Document)] {
        let coll = peer.create_collection_with_policy("app", name, policy, None).unwrap();
        let doc = |id: i64, n: i64| doc! { "_id": id, "n": n, "a": { "b": n, "c": [n, "x"] }, "pad": "p".repeat(100) };
        for first in (0..DOCS).step_by(50) {
            let new: Vec<Document> = (first..first + 50).map(|id| doc(id, 0)).collect();
            peer.insert_many(&coll, new).unwrap();
            let (replaced, gone) = (DocId::Int64(first + 3), DocId::Int64(first / 2));
            peer.replace(&coll, &replaced, doc(first + 3, first), false).unwrap();
            if peer.delete(&coll, &gone).is_ok() && first % 100 == 0 {
                peer.insert(&coll, doc(first / 2, -first)).unwrap();
            }
        }
    }
    peer.entries_for_peer(Hlc::ZERO, usize::MAX >> 1, WalkScope::Background).unwrap().entries
}

fn vector_of(entries: &[OplogEntry]) -> kimmy_core::VersionVector {
    let mut vector = kimmy_core::VersionVector::new();
    entries.iter().for_each(|entry| vector.observe(entry.stamp));
    vector
}

/// The process that is killed: it opens the store, says so, and applies what the store has not from where it stands.
#[test]
#[ignore = "the child of the test below"]
fn the_member_that_is_killed() {
    let (Ok(store), Ok(feed)) = (std::env::var(STORE), std::env::var(FEED)) else { return };
    let feed: Vec<OplogEntry> = bson::deserialize_from_slice::<Feed>(&std::fs::read(feed).unwrap())
        .map(|feed| feed.entries)
        .unwrap();
    let theirs = vector_of(&feed);
    let member = Engine::open(Path::new(&store)).unwrap();
    println!("\nopen");
    let held = member.version_vector().unwrap();
    let rest: Vec<OplogEntry> =
        feed.into_iter().filter(|e| held.get(e.stamp.origin()) < e.stamp.hlc).collect();
    for window in rest.chunks(WINDOW) {
        let end = window.last().unwrap().stamp.hlc;
        member.apply_peer_batch(&theirs, window, end, false).unwrap();
    }
    println!("\ndone");
    std::thread::sleep(Duration::from_secs(60));
}

#[derive(serde::Serialize, serde::Deserialize)]
struct Feed {
    entries: Vec<OplogEntry>,
}

struct Member(Child);

impl Drop for Member {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

/// Start the member, wait until its store is open, and kill it `after` that, or as soon as it has applied everything.
fn run_and_kill(store: &Path, feed: &Path, after: Duration) {
    let mut child = Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "the_member_that_is_killed", "--ignored", "--nocapture"])
        .env(STORE, store)
        .env(FEED, feed)
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let out = child.stdout.take().unwrap();
    let mut member = Member(child);
    let (say, said) = std::sync::mpsc::channel();
    let reader = std::thread::spawn(move || {
        for line in BufReader::new(out).lines().map_while(Result::ok) {
            if (line == "open" || line == "done") && say.send(line).is_err() {
                return;
            }
        }
    });
    let open = said.recv_timeout(Duration::from_secs(60));
    assert_eq!(open.as_deref(), Ok("open"), "the member did not open its store");
    let _ = said.recv_timeout(after);
    member.0.kill().unwrap();
    member.0.wait().unwrap();
    drop(said);
    reader.join().unwrap();
}

/// Hold the store to its own vector. -> how many entries of the feed it covers.
fn check(store: &Path, feed: &[OplogEntry], what: &str) -> usize {
    let member = Engine::open(store).unwrap();
    let held = member.version_vector().unwrap();
    let covered: Vec<&OplogEntry> =
        feed.iter().filter(|e| e.stamp.hlc <= held.get(e.stamp.origin())).collect();
    let log = member.entries_for_peer(Hlc::ZERO, usize::MAX >> 1, WalkScope::Background).unwrap();
    let log: BTreeMap<_, _> = log.entries.iter().map(|e| (e.stamp, e)).collect();
    let mut last: BTreeMap<_, BTreeMap<String, &OplogEntry>> = BTreeMap::new();
    for entry in &covered {
        assert_eq!(log.get(&entry.stamp), Some(entry), "{what}: an entry it covers");
        if let Some(id) = entry.doc_id.as_ref().filter(|_| entry.kind.is_document()) {
            last.entry(entry.collection).or_default().insert(format!("{id:?}"), entry);
        }
    }
    let own = member.origin();
    let foreign = log.keys().filter(|stamp| stamp.origin() != own).count();
    assert_eq!(foreign, covered.len(), "{what}: entries it holds and does not cover");
    for name in ["field", "document"] {
        let Ok(coll) = member.get_collection("app", name) else { continue };
        let Some(last) = last.get(&coll.id) else { continue };
        for entry in last.values() {
            let id = entry.doc_id.as_ref().unwrap();
            let found = member.get(&coll, id).unwrap();
            let body = entry.body.as_deref().map(|b| kimmy_core::document_of_body(b).unwrap());
            assert_eq!(found, body, "{what}: {name} {id:?}");
        }
        let live = last.values().filter(|entry| entry.body.is_some()).count() as u64;
        assert_eq!(member.count_by_id(coll.id).unwrap(), Some(live), "{what}: {name}'s count");
    }
    covered.len()
}

/// -> kills that met the store part-way through the feed.
fn kill_again_and_again(kills: u64, seed: u64, feed: &[OplogEntry], file: &Path) -> u64 {
    let mut random = seed | 1;
    let mut next = |below: u64| {
        random ^= random << 13;
        random ^= random >> 7;
        random ^= random << 17;
        random % below
    };
    let (mut dir, mut part_way, mut before) = (tempfile::tempdir().unwrap(), 0, 0);
    for kill in 0..kills {
        let store = dir.path().join(STORE_FILE);
        run_and_kill(&store, file, Duration::from_micros(next(60_000)));
        let covered = check(&store, feed, &format!("seed {seed}, kill {kill}"));
        assert!(
            covered >= before,
            "seed {seed}, kill {kill}: {before} were covered, now {covered}"
        );
        part_way += u64::from(covered > 0 && covered < feed.len());
        before = covered;
        if covered == feed.len() {
            (dir, before) = (tempfile::tempdir().unwrap(), 0);
        }
    }
    part_way
}

#[test]
fn what_an_applying_member_covers_it_holds_after_every_kill() {
    let (kills, stores) = (from_env("KIMMY_TEST_KILLS", 12), from_env("KIMMY_TEST_KILL_STORES", 2));
    let seed = from_env("KIMMY_TEST_SEED", u64::from(std::process::id()) * 7919);
    println!("seed {seed}: {kills} kills of each of {stores} stores");
    let dir = tempfile::tempdir().unwrap();
    let feed = Feed { entries: write_the_feed(dir.path()) };
    let file = dir.path().join("feed.bson");
    std::fs::write(&file, bson::serialize_to_vec(&feed).unwrap()).unwrap();
    let started = Instant::now();
    let part_way: u64 = std::thread::scope(|scope| {
        let (feed, file) = (&feed.entries, &file);
        let stores: Vec<_> = (0..stores)
            .map(|store| {
                scope.spawn(move || kill_again_and_again(kills, seed + 2 * store, feed, file))
            })
            .collect();
        stores.into_iter().map(|store| store.join().expect("a store")).sum()
    });
    println!(
        "{} entries in the feed, {part_way} kills met a store part-way, {:.0} s",
        feed.entries.len(),
        started.elapsed().as_secs_f64()
    );
    assert!(part_way * 2 > kills * stores, "premise: most kills met it part-way: {part_way}");
}
