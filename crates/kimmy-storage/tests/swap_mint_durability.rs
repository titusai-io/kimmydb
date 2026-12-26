//! A commit that mints one of a swap's register kinds is on the disk when it returns, whatever the configured durability class
//! (ADR-272, ADR-305).
//!
//! A peer that is served a swap entry (a stage's creation, a binding, an abandon, the drop or the recreation of a swapped name,
//! the drop of a database that holds one, a loss record) can hold it when this member loses it in a crash, and a member that lost
//! its own entry would write another under the same stamp.
//!
//! What this file asks of the product, under `coalesced`:
//!
//! - each mint is a durable write of its own for each of its commits, and shares none;
//! - the store as a crash would leave it, copied the moment a mint returns, holds the mint and the insert that came before it.
//!
//! Public API only. And read in the source of every crate: one function builds a binding, so there is one place that has to get its
//! stamp and its commit right.

use std::path::{Path, PathBuf};
use std::time::Duration;

use bson::doc;
use kimmy_core::{
    CollectionBind, CollectionId, DocId, Hlc, MergePolicy, OpKind, OplogEntry, Stamp, VersionVector,
};
use kimmy_storage::{Arrival, DurabilityClass, Engine, PeerWindow, SyncOutcome, WalkScope};

const DB: &str = "app";
const STAGE: &str = "orders.__stg.a1";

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

const MINTS: [Mint; 5] = [
    Mint::StageCreation,
    Mint::DropOfASwappedName,
    Mint::RecreationOfASwappedName,
    Mint::DatabaseDropOverASwappedName,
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
    e.set_durability(DurabilityClass::Coalesced, Duration::from_millis(5));
    assert_eq!(e.durability(), DurabilityClass::Coalesced, "premise: the class is coalesced");
}

#[test]
fn every_commit_of_a_mint_is_a_durable_write_of_its_own() {
    for mint in MINTS {
        let dir = tempfile::tempdir().unwrap();
        let e = prepared(mint, dir.path());
        coalesced(&e);
        let (commits, fsyncs, grouped) = (e.commits(), e.fsyncs(), e.grouped_commits());
        make(&e, mint);
        let commits = e.commits() - commits;
        // A database's drop is its record, and then a burial for each collection it holds.
        let one = !matches!(mint, Mint::DatabaseDropOverASwappedName);
        assert!(if one { commits == 1 } else { commits > 1 }, "{mint:?}: {commits} commits");
        assert_eq!(e.fsyncs() - fsyncs, commits, "{mint:?}: each reached the disk by itself");
        assert_eq!(e.grouped_commits(), grouped, "{mint:?}: and none in the write of another");
    }
}

/// The store as a crash at this instant would leave it: its files and its commit log copied while the engine is open, then opened.
fn crash_image(e: &Engine, into: &Path) -> Engine {
    copy_all(e.path().parent().expect("a directory"), into);
    Engine::open(&into.join("kimmy.redb")).unwrap()
}

fn copy_all(from: &Path, into: &Path) {
    for entry in std::fs::read_dir(from).unwrap() {
        let entry = entry.unwrap();
        let copy = into.join(entry.file_name());
        if entry.file_type().unwrap().is_dir() {
            std::fs::create_dir_all(&copy).unwrap();
            copy_all(&entry.path(), &copy);
        } else {
            std::fs::copy(entry.path(), copy).unwrap();
        }
    }
}

#[test]
fn a_crash_as_a_mint_returns_leaves_it_and_the_insert_before_it() {
    for mint in MINTS {
        let dir = tempfile::tempdir().unwrap();
        let e = prepared(mint, dir.path());
        coalesced(&e);
        let events = e.get_collection(DB, "events").unwrap();
        e.insert(&events, doc! { "_id": 7 }).unwrap();
        make(&e, mint);
        let image_dir = tempfile::tempdir().unwrap();
        let image = crash_image(&e, image_dir.path());
        if matches!(mint, Mint::DatabaseDropOverASwappedName) {
            // The drop buried `events`, so the insert is looked for in the oplog.
            assert!(
                everything(&image)
                    .iter()
                    .any(|x| x.kind == OpKind::Insert && x.collection == events.id),
                "{mint:?}: the insert is there"
            );
        } else {
            let events = image.get_collection(DB, "events").unwrap();
            let held = image.get(&events, &DocId::Int64(7)).unwrap();
            assert!(held.is_some(), "{mint:?}: the insert is there");
        }
        match mint {
            Mint::StageCreation => {
                assert!(image.get_collection(DB, STAGE).is_ok(), "the stage is there")
            }
            // A swapped name is read through the register: the binding buried the identity `orders` before either mint.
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
            Mint::DatabaseDropOverASwappedName => {
                assert!(holds_the_database_drop(&image), "the record of the drop is there");
                assert!(image.resolve(DB, "orders").is_err(), "the swapped name is dropped there");
            }
        }
    }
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
