//! Every storage walk reached from a request, a replication round or a
//! background task runs under `kimmy_storage::blocking`.
//!
//! [ADR-153](../../../docs/decisions.md) moved `exec::visit_matching`'s walks
//! off the async worker and said every read verb that walks goes through that
//! one function. It did not: `$lookup`, `describe_collection`'s total, the
//! violations pass and a backup each walked inline, and the violations pass
//! alone held a worker for ~800 ms per call on a member with a day of oplog.
//! A claim about "every walk" is only as good as the check that finds the next
//! one, so this reads the source the handlers run.
//!
//! A call counts as covered when it sits inside the parentheses of a
//! `blocking(` call — the name on its own, so `nonblocking(` is not cover —
//! which the scan follows by bracket depth, so a closure of any length is seen
//! through. The walks that are allowed inline are counted
//! per file with their reason, so a new walk in one of those files still fails
//! here.
//!
//! **A replication round is held to the same rule.** Applying a peer's window
//! ran on the async worker, inside the round's poll, and that apply can take as
//! long as the work an entry carries: a replicated collection drop purged every
//! row of the collection there, about 120 s for 400,000 documents, holding the
//! worker the whole time. So `kimmy-cluster` is read too, and applying a batch
//! is a walk.
//!
//! **So is the embedding worker.** `kimmy-vector` runs on the same runtime, and
//! its backfill listed a whole collection inline; it is read too. A change
//! stream is not in `WALKS`: `Engine::watch` and `ChangeStream::next` run their
//! own reads under `blocking`, since a resume on a member that did not issue the
//! token walks the arrival index (round 0420), so no caller can leave them out.
//!
//! **So are the background tasks** (ADR-199). The TTL pass ran inline on a
//! worker, and on the member that owned the TTL collections the stop signal was
//! measured arriving up to 0.74 s late; the webhook dispatcher walked its
//! registry, progress and oplog window inline too. They live in `kimmy-api`,
//! which is read already, and `kimmyd`, whose own loops are read too. The TTL
//! pass reaches `expire_documents` through a function this scan does not
//! follow, so `expiry_off_worker.rs` holds it to the rule instead.

mod source;

use source::{test_modules_declared, without_test_modules};
use std::path::Path;

/// Storage calls whose cost is the size of a collection, the oplog or the
/// store rather than of one key.
const WALKS: [&str; 38] = [
    ".for_each_doc(",
    ".for_each_doc_or_undecodable(",
    // The same walk in flushed state.
    ".for_each_flushed_doc_or_undecodable(",
    ".for_each_body(",
    ".for_each_body_or_unreadable(",
    ".for_each_doc_after(",
    ".for_each_record_after(",
    // The same walk, handing the visitor each document's version identity.
    ".for_each_version_after(",
    ".visit_index_candidates(",
    // The same walk with the keys of an inexact range charged to a hold (ADR-270).
    ".visit_index_candidates_held(",
    ".visit_index_candidates_versioned_held(",
    ".visit_index_candidates_keyed_versioned_held(",
    ".count_index_covered(",
    ".count(&",
    ".live_unique_violations(",
    ".backup_to(",
    // An index's unkeyed run, which can be every document.
    ".unkeyed_count(",
    // An oplog window from a position, in each of its forms: it can pass over
    // far more than it returns.
    ".entries_for_peer",
    // The same window without what a consumer is not handed: webhook delivery's
    // and durable cursor lag / quiet checks.
    ".entries_for_delivery",
    // Bounded arrival-sequence scan used by durable cursors for same-issuer tokens.
    ".entries_after_arrival_bounded(",
    // The log's held marks up to a removal's time, each with its entry.
    ".held_stamps_through(",
    ".read_oplog_",
    // Every stored vector of a collection.
    ".for_each_vector(",
    ".for_each_vector_raw(",
    ".scan_vectors_and_hydrate(",
    // A write over what a filter matches: with no usable index, or a multikey
    // range's fallback, the whole collection walked in the write transaction.
    ".modify_where(",
    ".find_and_modify(",
    // The same for one document, whose plan may still fall back to the walk.
    ".modify_first(",
    ".find_and_modify_first(",
    // A peer's window: as long as whatever its entries carry, an index build
    // or a collection drop included.
    ".apply_peer_batch_into(",
    ".apply_peer_batch(",
    // Schema changes: an index build files every document in one
    // transaction, an index drop removes every entry in one, and any of them
    // can wait for the single writer for the whole of a request's budget.
    // A collection drop only buries now, and a creation refuses rather than
    // purges (ADR-189), but both still wait for the writer. System
    // collections, created once and empty, are not here.
    ".create_collection(",
    ".drop_collection(",
    ".drop_database(",
    ".create_index_with(",
    ".drop_index_stamped(",
    ".configure_vectors(",
    ".disable_vectors(",
];

/// Functions that walk, matched as a name of their own and not where they are
/// defined: a vector search with no graph to use scores every stored vector,
/// as does one while its graph is built (`vector_search_until`, ADR-245), and
/// a keyword search reads every chunk's text. A database- or cluster-scoped
/// change stream names an event's collection by walking every collection's
/// definition for an id it has not met, and asks the register at every event of
/// a hidden physical collection (`name_from_store`, `watch.rs`).
const WALKING_FUNCTIONS: [&str; 10] = [
    "vector_search(",
    "vector_search_until(",
    "keyword_search(",
    "load_jobs(",
    "union_progress(",
    "progress_records(",
    "read_belief(",
    "read_coverage(",
    "start_from_token(",
    "name_from_store(",
];

/// Walks allowed outside a `blocking(` in their own file, per file, each
/// bounded by something other than the data a client stored or run under a
/// `blocking` at a caller this scan does not follow.
const BOUNDED: [(&str, usize, &str); 6] = [
    ("topology.rs", 1, "the node registry: one document per member"),
    (
        "dispatch.rs",
        8,
        "the bodies of `load_jobs`, `progress_records`, `read_belief` and `read_coverage`, \
         `union_progress`'s call of `progress_records`, and `start_from_token`'s calls of \
         `read_belief`, `progress_records` and `read_coverage`, all held to `blocking` through \
         `WALKING_FUNCTIONS`: `dispatch_once` calls `load_jobs`, `progress_records` and \
         `start_from_token` inside its plan's wrap (a keeping subscription's start, V1-W's records and \
         the coverage of the token planned from)",
    ),
    (
        "index.rs",
        1,
        "the graph build's read of every vector, reached only from `IndexCache::access`'s \
         `blocking`",
    ),
    ("cache.rs", 1, "`count_vectors`, reached only from `IndexCache::access`'s `blocking`"),
    (
        "search.rs",
        3,
        "the bodies of `vector_search_until` and `keyword_search`, and `vector_search`'s \
         call of `vector_search_until`, all held to `blocking` at their callers through \
         `WALKING_FUNCTIONS`",
    ),
    ("schema.rs", 1, "sample_documents stops at its limit"),
];

/// A line with string and character literals and a trailing `//` comment
/// blanked, so that brackets and names inside them are not read as code.
/// `in_string` carries a literal that runs on to the next line. A `'"'` read
/// as the start of a string would blank the rest of the file, and every walk
/// in it would pass unseen.
fn code_of(line: &str, in_string: &mut bool) -> String {
    let mut out = String::with_capacity(line.len());
    let mut chars = line.chars().peekable();
    while let Some(c) = chars.next() {
        if !*in_string && c == '\'' {
            // `'x'` and `'\x'` are characters; `'a` alone is a lifetime.
            let ahead: Vec<char> = chars.clone().take(3).collect();
            let skip = match ahead.as_slice() {
                ['\\', _, '\'', ..] => 3,
                [_, '\'', ..] => 2,
                _ => 0,
            };
            for _ in 0..skip {
                chars.next();
            }
            out.push_str(&" ".repeat(skip + 1));
            continue;
        }
        if *in_string {
            match c {
                '\\' => {
                    chars.next();
                    out.push_str("  ");
                }
                '"' => {
                    *in_string = false;
                    out.push('"');
                }
                _ => out.push(' '),
            }
            continue;
        }
        match c {
            '"' => {
                *in_string = true;
                out.push('"');
            }
            '/' if chars.peek() == Some(&'/') => break,
            _ => out.push(c),
        }
    }
    out
}

fn uncovered(dir: &Path) -> Vec<(String, usize, String)> {
    let mut found = Vec::new();
    let mut paths: Vec<_> = std::fs::read_dir(dir).unwrap().map(|e| e.unwrap().path()).collect();
    paths.sort();
    // A `#[cfg(test)] mod x;` names a file that is test code, so it is not read.
    let test_only: Vec<std::path::PathBuf> = paths
        .iter()
        .filter(|p| p.extension().is_some_and(|e| e == "rs"))
        .flat_map(|p| test_modules_declared(&std::fs::read_to_string(p).unwrap()))
        .map(|named| dir.join(format!("{named}.rs")))
        .collect();
    for path in paths {
        if path.extension().is_none_or(|e| e != "rs") {
            continue;
        }
        let name = path.file_name().unwrap().to_string_lossy().to_string();
        if test_only.contains(&path) {
            continue;
        }
        let body = std::fs::read_to_string(&path).unwrap();
        found.extend(uncovered_in(&name, &body));
    }
    found
}

/// The walks in one file's production code that no `blocking(` covers, as
/// (file, line, text).
fn uncovered_in(name: &str, body: &str) -> Vec<(String, usize, String)> {
    let mut found = Vec::new();
    // A file's own tests drive storage directly, on purpose, so its test
    // modules are removed — the modules, not everything after the first
    // `#[cfg(test)]`, which in `transport.rs` sits on a hook in the middle of
    // the pull and hid the rest of the file.
    let body = without_test_modules(body);
    {
        let mut in_string = false;
        let mut depth = 0i64;
        // The bracket depth just inside each enclosing `blocking(`.
        let mut open: Vec<i64> = Vec::new();
        for (n, line) in body.lines().enumerate() {
            let code = code_of(line, &mut in_string);
            let mut at = 0;
            while at < code.len() {
                let rest = &code[at..];
                // `blocking(` as a name of its own: `nonblocking(` is not it.
                let named = code[..at]
                    .chars()
                    .next_back()
                    .is_none_or(|c| !(c.is_alphanumeric() || c == '_'));
                if named && rest.starts_with("blocking(") {
                    at += "blocking(".len();
                    depth += 1;
                    open.push(depth);
                    continue;
                }
                // A walking function as a name of its own, called rather than
                // defined: `run_vector_search(` and `fn vector_search(` are not it.
                let called = named
                    && !code[..at].trim_end().ends_with("fn")
                    && WALKING_FUNCTIONS.iter().any(|w| rest.starts_with(w));
                if open.is_empty() && (called || WALKS.iter().any(|w| rest.starts_with(w))) {
                    found.push((name.to_string(), n + 1, line.trim().to_string()));
                }
                match rest.as_bytes()[0] {
                    b'(' | b'{' | b'[' => depth += 1,
                    b')' | b'}' | b']' => {
                        if open.last() == Some(&depth) {
                            open.pop();
                        }
                        depth -= 1;
                    }
                    _ => {}
                }
                at += rest.chars().next().unwrap().len_utf8();
            }
        }
    }
    found
}

#[test]
fn every_walk_reached_from_a_request_a_round_or_a_task_runs_under_blocking() {
    let crates = Path::new(env!("CARGO_MANIFEST_DIR")).parent().unwrap();
    let mut offenders = Vec::new();
    let mut seen: Vec<String> = Vec::new();
    for dir in [
        crates.join("kimmy-api/src"),
        crates.join("kimmy-mcp/src"),
        crates.join("kimmy-cluster/src"),
        crates.join("kimmy-vector/src"),
        crates.join("kimmyd/src"),
    ] {
        let found = uncovered(&dir);
        seen.extend(found.iter().map(|(f, _, _)| f.clone()));
        let mut files: Vec<&str> = found.iter().map(|(f, _, _)| f.as_str()).collect();
        files.dedup();
        for file in files {
            let here: Vec<_> = found.iter().filter(|(f, _, _)| f == file).collect();
            let allowed = BOUNDED.iter().find(|(f, _, _)| *f == file).map_or(0, |(_, n, _)| *n);
            if here.len() != allowed {
                offenders.extend(here.iter().map(|(f, n, l)| format!("{f}:{n}: {l}")));
            }
        }
    }
    for (file, n, _) in BOUNDED {
        if n > 0 && !seen.iter().any(|f| f == file) {
            offenders.push(format!(
                "{file}: the {n} bounded walk(s) allowed here are gone; lower the count"
            ));
        }
    }
    assert!(
        offenders.is_empty(),
        "these storage walks run on the async worker, where a walk holds the worker for \
         as long as the data it reads and `/metrics` queues behind it (ADR-153, ADR-199). \
         Wrap each in `kimmy_storage::blocking`, or, if it is bounded by something other than \
         client data or covered at its caller, count it in BOUNDED with the reason:\n  {}",
        offenders.join("\n  ")
    );
}

#[test]
fn the_walk_reads_past_a_test_hook_and_not_into_a_test_module() {
    // The shape `transport.rs` has: a `#[cfg(test)]` on a statement, with the
    // rest of the function and file after it. The first form of this guard cut
    // there, so an apply on the worker below the hook passed unseen.
    let hooked = "fn round() {\n    #[cfg(test)]\n    std::thread::sleep(HOOK);\n    \
                  let applied = engine.apply_peer_batch_into(&theirs);\n}\n";
    let found = uncovered_in("hooked.rs", hooked);
    assert_eq!(found.len(), 1, "the apply after the hook is read: {found:?}");
    assert_eq!(found[0].1, 4);

    // Covered, it passes.
    let covered = hooked.replace(
        "engine.apply_peer_batch_into(&theirs)",
        "kimmy_storage::blocking(|| engine.apply_peer_batch_into(&theirs))",
    );
    assert!(uncovered_in("covered.rs", &covered).is_empty());

    // A test module still drives storage directly and is not read.
    let tests = "fn production() {}\n\n#[cfg(test)]\nmod tests {\n    \
                 fn t() {\n        engine.apply_peer_batch(&theirs);\n    }\n}\n";
    assert!(uncovered_in("tests.rs", tests).is_empty());
}

#[test]
fn a_walking_function_is_seen_where_it_is_called_and_not_where_it_is_defined() {
    let body = "pub fn vector_search(engine: &Engine) {}\n\
                pub async fn run_vector_search() {}\n\
                fn knn() { search::vector_search(&engine); }\n\
                fn hybrid() { keyword_search(&engine); }\n";
    let found = uncovered_in("functions.rs", body);
    let lines: Vec<usize> = found.iter().map(|(_, n, _)| *n).collect();
    assert_eq!(lines, [3, 4], "only the two calls are walks: {found:?}");
}
