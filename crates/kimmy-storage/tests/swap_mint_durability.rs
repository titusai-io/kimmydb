//! A commit that mints one of a swap's register kinds is flushed to the disk before it returns, whatever the configured durability
//! class (ADR-272, ADR-088).
//!
//! Under `storage.durability = coalesced` a commit is visible, and so is served to a peer, before the shared flush that makes it
//! durable. A peer could then hold a swap entry (a stage's creation, a binding, an abandon, the drop or the recreation of a swapped
//! name, the drop of a database that holds one, a loss record) that this member loses in a crash, and a member that lost its own entry would write another under the same
//! stamp. So a local write that mints one of these kinds commits with an immediate flush of its own, which also carries every
//! earlier coalesced commit to the disk, and does not wait at the shared barrier.
//!
//! What this file asks of the product:
//!
//! - each mint moves the fsync counter by exactly one and returns without waiting out the coalescing window;
//! - no mint is counted as a commit that shared a flush at the barrier;
//! - a database's drop is its record and then a burial per collection: the record is flushed on its own, and each burial waits at the
//!   barrier as any local effect does;
//! - the controls: an ordinary insert, and an ordinary collection's creation, in the same setting do share a flush;
//! - the store as a crash would leave it, copied the moment a mint returns, holds the coalesced inserts that came before it;
//! - every function that mints a register kind names the flag that makes its commit immediate, and no function mints one without
//!   being named here, so a mint added later cannot be added without the flag.
//!
//! Public API and the source of this crate only.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use bson::doc;
use kimmy_core::{
    CollectionBind, CollectionId, DocId, Hlc, MergePolicy, OpKind, OplogEntry, Stamp, VersionVector,
};
use kimmy_storage::{Arrival, DurabilityClass, Engine, PeerWindow, SyncOutcome, WalkScope};

const DB: &str = "app";
const STAGE: &str = "orders.__stg.a1";

/// Long enough that a commit which waits at the shared barrier cannot be mistaken for one that did not.
const WINDOW: Duration = Duration::from_secs(2);

/// A mint that returns in less than this did not wait out the window.
const PROMPT: Duration = Duration::from_secs(1);

fn open(dir: &Path) -> Engine {
    Engine::open(&dir.join("kimmy.redb")).unwrap()
}

/// Every entry `from` holds, as a peer asking from nothing would be served them.
fn everything(from: &Engine) -> Vec<OplogEntry> {
    let theirs = from.version_vector().unwrap();
    let nothing = VersionVector::new();
    let start = nothing.behind(&theirs).expect("the member holds entries");
    from.entries_for_peer_holding(start, 4096, Some(&nothing), WalkScope::Background)
        .unwrap()
        .entries
}

/// Apply `entries` as a window a pull brought.
fn window(to: &Engine, entries: &[OplogEntry]) {
    let mut theirs = VersionVector::default();
    for entry in entries {
        theirs.observe(entry.stamp);
    }
    let mine = to.witnessed_vector().unwrap();
    let mut outcome = SyncOutcome::default();
    to.apply_peer_window_arrived_into(
        &theirs,
        Some(&mine),
        entries,
        PeerWindow {
            scanned_to: entries.last().map_or(Hlc::ZERO, |e| e.stamp.hlc),
            exhausted: true,
            passed_through: None,
            asked_partial: false,
        },
        Arrival::Pull { held: Some(&mine), vouched: &|_| false },
        &mut outcome,
    )
    .unwrap();
}

/// The binding of `orders` to the stage, stamped just above the stage's creation, as the member `by` would mint it.
fn bind_above(by: &Engine, creation: &OplogEntry) -> OplogEntry {
    OplogEntry {
        stamp: Stamp::new(Hlc::new(creation.stamp.hlc.wall_ms + 1, 0), by.node_id(), by.epoch()),
        kind: OpKind::BindCollection,
        collection: CollectionId::derive(DB, "orders"),
        doc_id: None,
        body: Some(
            bson::serialize_to_vec(&CollectionBind {
                db: DB.into(),
                name: "orders".into(),
                physical: STAGE.into(),
            })
            .unwrap(),
        ),
        meta: None,
    }
}

fn deadline() -> Hlc {
    Hlc::new(kimmy_storage::physical_now_ms() + 60_000, 0)
}

/// The mints a member makes today, by the way a client or the system reaches them.
#[derive(Clone, Copy, Debug)]
enum Mint {
    /// `create_stage`: the creation of a swap's hidden collection.
    StageCreation,
    /// A client's drop of a name that was swapped.
    DropOfASwappedName,
    /// A client's create of a swapped name that was dropped.
    RecreationOfASwappedName,
    /// A client's drop of a database that holds a swapped name: through the register function, a drop of the name.
    DatabaseDropOverASwappedName,
    /// The restart scan's abandon of a stage this member made and never bound.
    AbandonOfAStage,
}

/// The mints that are one commit; a database's drop is its record and then a burial per collection, and has a test of its own.
const ONE_COMMIT_MINTS: [Mint; 4] = [
    Mint::StageCreation,
    Mint::DropOfASwappedName,
    Mint::RecreationOfASwappedName,
    Mint::AbandonOfAStage,
];

/// A member with `orders` and `events`, and the state `mint` starts from, all made under the default `durable` class.
fn prepared(mint: Mint, dir: &Path) -> Engine {
    let e = open(dir);
    e.create_collection(DB, "orders").unwrap();
    e.create_collection(DB, "events").unwrap();
    if matches!(mint, Mint::StageCreation) {
        return e;
    }
    if matches!(mint, Mint::AbandonOfAStage) {
        // a stage made and never bound
        e.create_stage(DB, STAGE, MergePolicy::Document, deadline()).unwrap();
        return e;
    }
    // a name that was swapped: a stage, and the binding of `orders` to it, taken in a window
    e.create_stage(DB, STAGE, MergePolicy::Document, deadline()).unwrap();
    let creation = everything(&e)
        .into_iter()
        .find(|x| {
            x.kind == OpKind::CreateCollection && x.collection == CollectionId::derive(DB, STAGE)
        })
        .expect("the stage's creation is in the oplog");
    window(&e, &[bind_above(&e, &creation)]);
    if matches!(mint, Mint::RecreationOfASwappedName) {
        assert!(e.drop_collection(DB, "orders").unwrap(), "premise: the swapped name was dropped");
    }
    e
}

/// The mint itself.
fn make(e: &Engine, mint: Mint) {
    match mint {
        Mint::StageCreation => {
            e.create_stage(DB, STAGE, MergePolicy::Document, deadline()).unwrap();
        }
        Mint::DropOfASwappedName => {
            assert!(
                e.drop_collection(DB, "orders").unwrap(),
                "premise: the name served a physical"
            );
        }
        Mint::RecreationOfASwappedName => {
            e.create_collection(DB, "orders")
                .expect("a create of a swapped name that was dropped is a recreation");
        }
        Mint::DatabaseDropOverASwappedName => {
            assert!(e.drop_database(DB).unwrap(), "premise: the database existed");
        }
        Mint::AbandonOfAStage => {
            assert!(
                e.abandon_stage_of_this_origin(DB, STAGE, &|| true).unwrap(),
                "premise: the stage is this member's, unbound"
            );
        }
    }
}

/// Whether `e` holds the record of the drop of the database [`DB`].
fn holds_the_database_drop(e: &Engine) -> bool {
    let id = kimmy_core::database_drop_id(DB);
    everything(e).iter().any(|x| x.kind == OpKind::DropCollection && x.collection == id)
}

fn coalesced(e: &Engine) {
    e.set_durability(DurabilityClass::Coalesced, WINDOW);
    assert_eq!(e.durability(), DurabilityClass::Coalesced, "premise: the class is coalesced");
}

/// What the disk was asked, and what the caller waited, across one call.
struct Measured {
    fsyncs: u64,
    grouped: u64,
    elapsed: Duration,
}

fn measure(e: &Engine, f: impl FnOnce()) -> Measured {
    let (fsyncs, grouped) = (e.fsyncs(), e.grouped_commits());
    let from = Instant::now();
    f();
    let elapsed = from.elapsed();
    Measured { fsyncs: e.fsyncs() - fsyncs, grouped: e.grouped_commits() - grouped, elapsed }
}

fn measured_mint(mint: Mint) -> Measured {
    let dir = tempfile::tempdir().unwrap();
    let e = prepared(mint, dir.path());
    coalesced(&e);
    measure(&e, || make(&e, mint))
}

#[test]
fn a_stage_creation_under_coalesced_durability_is_flushed_by_its_own_commit() {
    let m = measured_mint(Mint::StageCreation);
    assert_eq!(m.fsyncs, 1, "the creation reached the disk once");
    assert!(
        m.elapsed < PROMPT,
        "the creation returned after {:?}: it waited out the {WINDOW:?} window for a shared flush",
        m.elapsed
    );
}

#[test]
fn the_drop_of_a_swapped_name_under_coalesced_durability_is_flushed_by_its_own_commit() {
    let m = measured_mint(Mint::DropOfASwappedName);
    assert_eq!(m.fsyncs, 1, "the drop reached the disk once");
    assert!(
        m.elapsed < PROMPT,
        "the drop returned after {:?}: it waited out the {WINDOW:?} window for a shared flush",
        m.elapsed
    );
}

#[test]
fn the_recreation_of_a_swapped_name_under_coalesced_durability_is_flushed_by_its_own_commit() {
    let m = measured_mint(Mint::RecreationOfASwappedName);
    assert_eq!(m.fsyncs, 1, "the recreation reached the disk once");
    assert!(
        m.elapsed < PROMPT,
        "the recreation returned after {:?}: it waited out the {WINDOW:?} window for a shared flush",
        m.elapsed
    );
}

/// A database's drop is its record, a mint, and then a burial per collection it holds, which are this member's own effects. The record
/// is flushed on its own; each burial waits at the barrier and is made durable by a flush of the barrier's: so every flush but one is a
/// barrier's, one per commit that waited there.
#[test]
fn the_record_of_a_database_drop_under_coalesced_durability_is_flushed_by_its_own_commit() {
    let m = measured_mint(Mint::DatabaseDropOverASwappedName);
    assert!(m.grouped >= 1, "premise: the drop buried a collection after its record");
    assert_eq!(
        m.fsyncs,
        m.grouped + 1,
        "one flush of its own (the record's) and one per burial that waited at the barrier ({} waited)",
        m.grouped
    );
}

#[test]
fn an_abandon_under_coalesced_durability_is_flushed_by_its_own_commit() {
    let m = measured_mint(Mint::AbandonOfAStage);
    assert_eq!(m.fsyncs, 1, "the abandon reached the disk once");
    assert!(
        m.elapsed < PROMPT,
        "the abandon returned after {:?}: it waited out the {WINDOW:?} window for a shared flush",
        m.elapsed
    );
}

#[test]
fn no_mint_of_a_swap_kind_waits_at_the_coalescing_barrier() {
    let mut waited = Vec::new();
    for mint in ONE_COMMIT_MINTS {
        let m = measured_mint(mint);
        if m.grouped != 0 {
            waited.push(format!("{mint:?}: {} commits waited at the barrier", m.grouped));
        }
    }
    assert!(waited.is_empty(), "these mints shared the barrier's flush: {waited:?}");
}

#[test]
fn an_ordinary_insert_under_coalesced_durability_still_shares_a_flush() {
    // The control: the same setting, a plain write. Two inserts that arrive within the window are made durable by one flush and both
    // wait at the barrier. If this fails the red tests above say nothing, because the setting is not the one they claim.
    let dir = tempfile::tempdir().unwrap();
    let e = Arc::new(open(dir.path()));
    let events = e.create_collection(DB, "events").unwrap();
    coalesced(&e);
    let (fsyncs, grouped) = (e.fsyncs(), e.grouped_commits());
    let from = Instant::now();
    let writers: Vec<_> = (0..2i64)
        .map(|id| {
            let (e, events) = (Arc::clone(&e), events.clone());
            std::thread::spawn(move || e.insert(&events, doc! { "_id": id }).unwrap())
        })
        .collect();
    for w in writers {
        w.join().unwrap();
    }
    assert!(from.elapsed() >= WINDOW, "an insert waits out the window at the barrier");
    assert_eq!(e.grouped_commits() - grouped, 2, "both inserts waited at the barrier");
    assert_eq!(e.fsyncs() - fsyncs, 1, "and one flush made both durable");
}

#[test]
fn an_ordinary_collection_s_creation_under_coalesced_durability_still_waits_at_the_barrier() {
    // The control of the flag's condition: a stage this member makes is flushed on its own, and a creation that is not a stage is
    // not, though both go through the same function.
    let dir = tempfile::tempdir().unwrap();
    let e = open(dir.path());
    e.create_collection(DB, "events").unwrap();
    coalesced(&e);
    let m = measure(&e, || {
        e.create_collection(DB, "plain").unwrap();
    });
    assert_eq!(m.grouped, 1, "the creation waited at the barrier");
    assert_eq!(m.fsyncs, 1, "and the barrier's flush made it durable");
}

/// The store as a crash at this instant would leave it: the file and its sidecar copied while the engine is open, then opened.
fn crash_image(e: &Engine, into: &Path) -> Engine {
    let live: PathBuf = e.path().to_path_buf();
    let copy = into.join("kimmy.redb");
    std::fs::copy(&live, &copy).unwrap();
    std::fs::copy(
        kimmy_storage::format::sidecar_path(&live),
        kimmy_storage::format::sidecar_path(&copy),
    )
    .unwrap();
    Engine::open(&copy).unwrap()
}

/// A coalesced insert is waiting at the barrier for its flush; `mint` is made; the store as a crash would leave it then holds the
/// insert, and the mint's own effect. A database's drop is taken the moment its record is flushed, while its burials still wait at
/// the barrier.
fn an_immediate_mint_carries_an_earlier_coalesced_insert_to_the_disk(mint: Mint) {
    if matches!(mint, Mint::DatabaseDropOverASwappedName) {
        return a_database_drop_s_record_carries_an_earlier_coalesced_insert_to_the_disk();
    }
    let dir = tempfile::tempdir().unwrap();
    let e = Arc::new(prepared(mint, dir.path()));
    let events = e.get_collection(DB, "events").unwrap();
    // a longer window than the others, so the barrier's own flush cannot be what carries the insert while the image is taken
    e.set_durability(DurabilityClass::Coalesced, WINDOW * 3);
    let grouped = e.grouped_commits();
    let writer = {
        let (e, events) = (Arc::clone(&e), events.clone());
        std::thread::spawn(move || e.insert(&events, doc! { "_id": 7 }).unwrap())
    };
    // the insert has landed, and waits for the shared flush
    let from = Instant::now();
    while e.grouped_commits() == grouped {
        assert!(from.elapsed() < Duration::from_secs(10), "premise: the insert landed");
        std::thread::sleep(Duration::from_millis(2));
    }
    let after_insert = e.grouped_commits();
    let flushes = e.fsyncs();

    make(&e, mint);

    assert_eq!(
        e.grouped_commits(),
        after_insert,
        "the mint waited at the barrier with the insert, and was made durable by the flush the insert's window ended with"
    );
    assert_eq!(e.fsyncs(), flushes + 1, "the mint's own flush is the one the disk was asked for");
    let image_dir = tempfile::tempdir().unwrap();
    let image = crash_image(&e, image_dir.path());
    let events_in_image = image.get_collection(DB, "events").unwrap();
    assert!(
        image.get(&events_in_image, &DocId::Int64(7)).unwrap().is_some(),
        "the insert that was waiting at the barrier is not in the store a crash would leave"
    );
    match mint {
        Mint::StageCreation => {
            assert!(image.get_collection(DB, STAGE).is_ok(), "the stage is there")
        }
        // a swapped name is read through the register: the identity `orders` was buried by the binding before either mint
        Mint::DropOfASwappedName => {
            assert!(image.resolve(DB, "orders").is_err(), "the drop is there")
        }
        Mint::RecreationOfASwappedName => {
            let served = image.resolve(DB, "orders").expect("the recreation is there");
            assert!(
                kimmy_core::swap::is_recreation_name(&served.physical),
                "the name answers from the recreation, not from {}",
                served.physical
            );
        }
        Mint::AbandonOfAStage => {
            assert!(
                image.get_collection(DB, STAGE).is_err(),
                "the abandon is there: the stage is buried"
            );
            assert!(
                everything(&image).iter().any(|x| x.kind == OpKind::AbandonStage),
                "and its entry"
            );
        }
        Mint::DatabaseDropOverASwappedName => unreachable!("taken above"),
    }
    drop(image);
    writer.join().unwrap();
}

/// [`an_immediate_mint_carries_an_earlier_coalesced_insert_to_the_disk`] for a database's drop: its record's own flush comes within
/// [`PROMPT`] of the drop's start, the image taken then holds the insert and the record, and the burials go on at the barrier.
fn a_database_drop_s_record_carries_an_earlier_coalesced_insert_to_the_disk() {
    let mint = Mint::DatabaseDropOverASwappedName;
    let dir = tempfile::tempdir().unwrap();
    let e = Arc::new(prepared(mint, dir.path()));
    let events = e.get_collection(DB, "events").unwrap();
    e.set_durability(DurabilityClass::Coalesced, WINDOW * 3);
    let grouped = e.grouped_commits();
    let writer = {
        let (e, events) = (Arc::clone(&e), events.clone());
        std::thread::spawn(move || e.insert(&events, doc! { "_id": 7 }).unwrap())
    };
    let from = Instant::now();
    while e.grouped_commits() == grouped {
        assert!(from.elapsed() < Duration::from_secs(10), "premise: the insert landed");
        std::thread::sleep(Duration::from_millis(2));
    }
    let flushes = e.fsyncs();

    let started = Instant::now();
    let dropper = {
        let e = Arc::clone(&e);
        std::thread::spawn(move || make(&e, mint))
    };
    // the record's own flush: the insert's window is far from its end, so no barrier's flush is counted here
    while e.fsyncs() == flushes {
        assert!(
            started.elapsed() < PROMPT,
            "the record of the drop was not flushed within {PROMPT:?}: it waited at the barrier"
        );
        std::thread::sleep(Duration::from_millis(1));
    }
    assert!(holds_the_database_drop(&e), "premise: the flush that moved is the record's");
    let image_dir = tempfile::tempdir().unwrap();
    let image = crash_image(&e, image_dir.path());
    assert!(
        holds_the_database_drop(&image),
        "the record of the drop is not in the store a crash would leave"
    );
    // the drop buries `events` at the image's open, so the insert is looked for in the image's oplog
    let events = CollectionId::derive(DB, "events");
    assert!(
        everything(&image).iter().any(|x| x.kind == OpKind::Insert && x.collection == events),
        "the insert that was waiting at the barrier is not in the store a crash would leave"
    );
    assert!(image.resolve(DB, "orders").is_err(), "the swapped name is dropped there");
    drop(image);
    dropper.join().unwrap();
    writer.join().unwrap();
}

#[test]
fn a_stage_creation_makes_an_earlier_coalesced_insert_durable() {
    an_immediate_mint_carries_an_earlier_coalesced_insert_to_the_disk(Mint::StageCreation);
}

#[test]
fn the_drop_of_a_swapped_name_makes_an_earlier_coalesced_insert_durable() {
    an_immediate_mint_carries_an_earlier_coalesced_insert_to_the_disk(Mint::DropOfASwappedName);
}

#[test]
fn the_recreation_of_a_swapped_name_makes_an_earlier_coalesced_insert_durable() {
    an_immediate_mint_carries_an_earlier_coalesced_insert_to_the_disk(
        Mint::RecreationOfASwappedName,
    );
}

#[test]
fn an_abandon_makes_an_earlier_coalesced_insert_durable() {
    an_immediate_mint_carries_an_earlier_coalesced_insert_to_the_disk(Mint::AbandonOfAStage);
}

#[test]
fn the_record_of_a_database_drop_makes_an_earlier_coalesced_insert_durable() {
    an_immediate_mint_carries_an_earlier_coalesced_insert_to_the_disk(
        Mint::DatabaseDropOverASwappedName,
    );
}

// ---------------------------------------------------------------------------------------------------------------------
// The source scan
// ---------------------------------------------------------------------------------------------------------------------

/// What a mint function names to make its commit immediate: the flag on the write transaction (a call, an argument or a field).
const FLAG: &str = "commits_flushed";

/// Every function that mints a register kind today, by file: the creation of a stage, the drop of a swapped name, the recreation of one,
/// the record of a database's drop, the abandon of a stage, a swap's loss record, each with the function that opens or holds the transaction its mint commits in,
/// which is where the flag is named. A stage is made
/// through `create_collection_marked`, which flushes only a stage this member makes. A loss record is minted in the transaction that found
/// its late write, which the mint owes the flag (`owe_commits_flushed`, taken by the commit). Binding mints are added here, and take the
/// flag, when they are written.
const MINTS_BY_FILE: &[(&str, &str, &str)] = &[
    ("engine.rs", "create_stage", "create_collection_marked"),
    ("engine.rs", "drop_swapped_name", "drop_swapped_name"),
    ("engine.rs", "recreate_swapped_name", "recreate_swapped_name"),
    ("database_tombstone.rs", "record_database_drop", "record_database_drop"),
    ("engine.rs", "abandon_stage_in_txn", "abandon_stage_in_txn"),
    ("engine.rs", "bind_out_stage_inner", "bind_out_stage_inner"),
    ("out_loss.rs", "mint_out_loss_in_txn", "mint_out_loss_in_txn"),
];

/// What a function does that mints one of the kinds, read in its source: it puts a register event, makes a stage, writes an entry of
/// a kind only a mint writes, or writes the entry of a database's drop.
fn mints(body: &str) -> bool {
    const KINDS: [&str; 3] =
        ["OpKind::BindCollection", "OpKind::AbandonStage", "OpKind::OutLossRecord"];
    let writes_an_entry = body.contains("ddl_entry(") || body.contains("append_oplog(");
    body.contains("register::put(")
        || body.contains("Some(StageArg {")
        || (KINDS.iter().any(|kind| body.contains(kind)) && writes_an_entry)
        || (body.contains("database_drop_id(") && writes_an_entry)
}

/// The name of the function a line of source begins, whatever its visibility and qualifiers: `pub`, `pub(crate)`, `pub(super)`,
/// `pub(in path)`, then any of `const`, `async`, `unsafe` and `extern "ABI"`, then `fn`.
fn function_named_by(code: &str) -> Option<&str> {
    let mut rest = code;
    if let Some(after) = rest.strip_prefix("pub") {
        rest = match after.strip_prefix('(') {
            Some(scope) => scope.split_once(')')?.1,
            None => after,
        };
        rest = rest.strip_prefix(' ')?;
    }
    loop {
        if let Some(after) =
            ["const ", "async ", "unsafe "].iter().find_map(|q| rest.strip_prefix(q))
        {
            rest = after;
        } else if let Some(after) = rest.strip_prefix("extern \"") {
            rest = after.split_once("\" ")?.1;
        } else {
            break;
        }
    }
    let name = rest.strip_prefix("fn ")?.split(['(', '<']).next()?;
    (!name.is_empty()).then_some(name)
}

#[test]
fn the_scan_reads_a_function_s_name_whatever_its_lead() {
    for (line, name) in [
        ("fn a(", Some("a")),
        ("pub fn b<T>(", Some("b")),
        ("pub(crate) fn c(", Some("c")),
        ("pub(super) fn d(", Some("d")),
        ("pub(in crate::engine) fn e(", Some("e")),
        ("pub const fn f(", Some("f")),
        ("pub(crate) async fn g(", Some("g")),
        ("unsafe fn h(", Some("h")),
        ("pub(crate) const unsafe fn i(", Some("i")),
        ("pub extern \"C\" fn j(", Some("j")),
        ("const FN: usize = 1;", None),
        ("pub struct S {", None),
        ("let fn_name = 1;", None),
    ] {
        assert_eq!(function_named_by(line), name, "{line}");
    }
}

/// Functions that hold one of the tokens above and mint nothing: they apply a swap entry another member minted.
const APPLIES_AND_READS: &[(&str, &str)] = &[("sync.rs", "append_replicated_ddl_recording")];

/// Modules the crate compiles for its own tests only, whose helpers build registers by hand.
const TEST_ONLY_FILES: &[&str] = &["register_growth_bench.rs"];

/// `(file, function, body)` for every function of `text`, a file's source as far as its first test module. A comment names the
/// kinds too and mints nothing, so a line that begins one is left out of the body.
fn functions_of(file: &str, text: &str) -> Vec<(String, String, String)> {
    let end = ["#[cfg(test)]\nmod tests {", "#[cfg(test)]\npub(crate) mod tests {"]
        .iter()
        .filter_map(|module| text.find(module))
        .min()
        .unwrap_or(text.len());
    let text = &text[..end];
    let mut out = Vec::new();
    let mut current: Option<(String, String)> = None;
    for line in text.lines() {
        let code = line.trim_start();
        if let Some(name) = function_named_by(code) {
            if let Some((name, body)) = current.take() {
                out.push((file.to_string(), name, body));
            }
            current = Some((name.to_string(), String::new()));
        }
        if let Some((_, body)) = current.as_mut()
            && !code.starts_with("//")
        {
            body.push_str(line);
            body.push('\n');
        }
    }
    if let Some((name, body)) = current.take() {
        out.push((file.to_string(), name, body));
    }
    out
}

/// Every `.rs` file under `dir` that is product source: not a file of tests or of a bench, and nothing under a `tests` directory.
fn product_files(dir: &Path, out: &mut Vec<PathBuf>) {
    for entry in std::fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        let file = path.file_name().unwrap().to_string_lossy().to_string();
        if path.is_dir() {
            if file != "tests" {
                product_files(&path, out);
            }
        } else if path.extension().is_some_and(|e| e == "rs")
            && !file.ends_with("_tests.rs")
            && !file.ends_with("_bench.rs")
            && !TEST_ONLY_FILES.contains(&file.as_str())
        {
            out.push(path);
        }
    }
}

/// `(file, function, body)` for every function in the production source under `root`, the file named from `root`.
fn production_functions_in(root: &Path) -> Vec<(String, String, String)> {
    let mut files = Vec::new();
    product_files(root, &mut files);
    files.sort();
    let mut out = Vec::new();
    for path in files {
        let label = path.strip_prefix(root).unwrap().to_string_lossy().to_string();
        out.extend(functions_of(&label, &std::fs::read_to_string(&path).unwrap()));
    }
    out
}

/// `(file, function, body)` for every function in the production source of this crate.
fn production_functions() -> Vec<(String, String, String)> {
    production_functions_in(&Path::new(env!("CARGO_MANIFEST_DIR")).join("src"))
}

/// What a function does that builds a binding of a name to a stage, read in its source: it makes the body of one, or it writes the
/// entry of one, or it puts the register event of one. Whatever line it is on.
fn builds_a_binding(body: &str) -> bool {
    let makes_the_body =
        body.match_indices("CollectionBind {").any(|(at, _)| !body[..at].ends_with("struct "));
    let writes_an_entry = body.contains("ddl_entry(")
        || body.contains("append_oplog(")
        || body.contains("OplogEntry {");
    makes_the_body
        || (body.contains("OpKind::BindCollection") && writes_an_entry)
        || (body.contains("RegisterEvent::Bind {") && body.contains("register::put("))
}

/// The one function that binds. A peer's binding is applied by others, which build none.
const THE_BIND_FUNCTION: (&str, &str) = ("kimmy-storage/src/engine.rs", "bind_out_stage_inner");

#[test]
fn only_the_bind_function_builds_a_binding_in_any_crate() {
    let crates = Path::new(env!("CARGO_MANIFEST_DIR")).parent().unwrap();
    let mut found = Vec::new();
    for member in std::fs::read_dir(crates).unwrap() {
        let member = member.unwrap().path();
        let src = member.join("src");
        if !src.is_dir() {
            continue;
        }
        let name = member.file_name().unwrap().to_string_lossy().to_string();
        for (file, function, body) in production_functions_in(&src) {
            if builds_a_binding(&body) {
                found.push((format!("{name}/src/{file}"), function));
            }
        }
    }
    let found: Vec<_> = found.iter().map(|(f, n)| (f.as_str(), n.as_str())).collect();
    assert_eq!(
        found,
        vec![THE_BIND_FUNCTION],
        "exactly the bind function builds a binding in the product source; a scan that finds nothing guards nothing"
    );
}

#[test]
fn the_scan_for_a_binding_sees_one_built_after_a_test_gated_item_and_on_any_line() {
    let after_a_gated_item = "\
#[cfg(test)]
fn only_for_tests() {}

fn sneaky(db: String) {
    let bound = CollectionBind { db, name: n, physical: p };
}
";
    let by_the_register = "\
fn through_the_register(txn: &T) {
    register::put(txn, DB, NAME, stamp, RegisterEvent::Bind { physical });
}
";
    let by_an_entry = "\
fn through_an_entry() {
    let entry = OplogEntry { stamp, kind: OpKind::BindCollection, body };
}
";
    let after_a_test_module_declared_in_its_own_file = "\
#[cfg(test)]
mod tests;

fn sneaky(db: String) {
    let bound = CollectionBind { db, name: n, physical: p };
}
";
    for (case, text) in [
        ("after an item gated for tests", after_a_gated_item),
        ("through the register", by_the_register),
        ("as an entry of its kind", by_an_entry),
        (
            "after a test module declared in its own file",
            after_a_test_module_declared_in_its_own_file,
        ),
    ] {
        let functions = functions_of("x.rs", text);
        assert!(
            functions.iter().any(|(_, _, body)| builds_a_binding(body)),
            "{case}: the scan does not see it in {functions:?}"
        );
    }
    let innocent = "\
/// A `CollectionBind { db, name, physical }` is the body of a binding.
pub struct CollectionBind {
    pub db: String,
}

fn reads(entry: &OplogEntry) {
    // OpKind::BindCollection is the kind, and `CollectionBind {` its body
    let _ = entry.kind == OpKind::BindCollection;
}

#[cfg(test)]
mod tests {
    fn builds() {
        let bound = CollectionBind { db, name, physical };
    }
}
";
    for (file, function, body) in functions_of("x.rs", innocent) {
        assert!(
            !builds_a_binding(&body),
            "{file}::{function} reads or declares and builds nothing"
        );
    }
    let in_a_crate_visible_test_module = "\
fn reads(entry: &OplogEntry) {}

#[cfg(test)]
pub(crate) mod tests {
    fn builds() {
        let bound = CollectionBind { db, name, physical };
    }
}
";
    for (file, function, body) in functions_of("x.rs", in_a_crate_visible_test_module) {
        assert!(
            !builds_a_binding(&body),
            "{file}::{function}: a test module the crate sees is no product source"
        );
    }
}

#[test]
fn every_function_that_mints_a_swap_register_kind_names_the_flag_that_makes_its_commit_immediate() {
    let functions = production_functions();
    let mut unflagged = Vec::new();
    for (file, name, holder) in MINTS_BY_FILE {
        for function in [name, holder] {
            let found: Vec<_> =
                functions.iter().filter(|(f, n, _)| f == file && n == function).collect();
            assert_eq!(found.len(), 1, "premise: {file}::{function} is one function of the source");
        }
        let found = functions.iter().find(|(f, n, _)| f == file && n == holder).unwrap();
        if !found.2.contains(FLAG) {
            unflagged.push(format!("{file}::{name} (its transaction in {holder})"));
        }
    }
    assert!(
        unflagged.is_empty(),
        "these mints do not name `{FLAG}`, so their commits wait at the coalescing barrier: {unflagged:?}"
    );
}

#[test]
fn no_function_mints_a_swap_register_kind_without_being_named_in_this_file() {
    let mut unnamed = Vec::new();
    let mut seen = Vec::new();
    for (file, name, body) in production_functions() {
        if !mints(&body) {
            continue;
        }
        let pair = (file.as_str(), name.as_str());
        if MINTS_BY_FILE.iter().any(|(f, n, _)| (*f, *n) == pair) {
            seen.push(format!("{file}::{name}"));
        } else if !APPLIES_AND_READS.contains(&pair) {
            unnamed.push(format!("{file}::{name}"));
        }
    }
    assert!(
        unnamed.is_empty(),
        "these functions mint a register kind and are not named in MINTS_BY_FILE (with the flag), \
         or in APPLIES_AND_READS if they mint nothing: {unnamed:?}"
    );
    assert_eq!(
        seen.len(),
        MINTS_BY_FILE.len(),
        "the scan finds each mint it names (found {seen:?}); a scan that finds nothing guards nothing"
    );
}
