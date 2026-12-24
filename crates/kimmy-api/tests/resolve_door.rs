//! The one door from a logical name to a collection (ADR-272, Q6.4 item 0): the API and the MCP resolve a name through
//! `Engine::resolve`, so a name that a swap rebound is never read or written as the physical it used to be. A caller that goes
//! round the door reads the old physical across a flip. The non-test callers of `get_collection(` in `kimmy-api` and `kimmy-mcp`
//! are counted per file: a new one fails here until it is routed through `resolve` or listed with its reason.
//!
//! **And the engine has ways to a collection that pass the API's own door** (`exec::collection_via`), where a client's read
//! of a vector shadow by its name is refused while it may hold what a drop removed (ADR-231): `resolve`,
//! `resolve_for_write` and `vector_collection`, and their forms in flushed state (ADR-303). Their callers are counted the same way, each listed with why it serves
//! no stored vector the drop removed. A new one has neither the door nor the test a search makes of each hit.

use std::path::Path;

/// (file, callers, why they may ask for a physical by name). These address the node's own internal collections or a physical that
/// the caller names itself, never a client's logical name.
const PHYSICAL_BY_NAME: &[(&str, usize, &str)] = &[
    ("topology.rs", 1, "the node registry: an internal collection"),
    ("webhooks.rs", 1, "the webhook registry: an internal collection"),
    ("durable_cursors.rs", 1, "the durable cursor registry: an internal collection"),
    ("dispatch.rs", 6, "the webhook registry and its progress rows: internal collections"),
    (
        "summaries.rs",
        2,
        "the summary shadow collection, addressed by its derived physical name after the source collection was resolved through the door",
    ),
    (
        "vectors.rs",
        2,
        "the shadow collection and the vector configuration, addressed by derived physical names",
    ),
    (
        "exec/resolve_memo.rs",
        1,
        "whether a physical this request already read, through the door, is still held",
    ),
];

/// The engine's calls that reach a collection past the API's door: (call, file, callers, why none of them serves a
/// stored vector a drop removed).
const PAST_THE_DOOR: &[(&str, &str, usize, &str)] = &[
    (
        ".resolve(",
        "exec.rs",
        3,
        "the door itself; an index build's report, a count; the index listing, after the door",
    ),
    (
        ".webhook_state_owed(",
        "dispatch.rs",
        1,
        "which physical a name answers from, for the webhook mark check; no client",
    ),
    (
        ".flushed_resolve(",
        "durable_cursors.rs",
        2,
        "which physical a name answers from, for the durable cursor lag gauge, no client; whether the collection a \
         cursor was judged by still stands, after the door",
    ),
    (".resolve_to_follow(", "exec.rs", 1, "the door itself, for a request that follows the log"),
    (
        ".resolve(",
        "expiry.rs",
        1,
        "which physical a name answers from, for the TTL pass; no client",
    ),
    (".resolve(", "validator.rs", 1, "a validator's removal: whether one was set"),
    (
        ".flushed_resolve(",
        "dispatch.rs",
        1,
        "the parent a semantic webhook's match is judged by; no vectors",
    ),
    (
        ".flushed_vector_collection(",
        "dispatch.rs",
        1,
        "a semantic webhook opening its parent collection's vector shadow, to follow it; no vectors",
    ),
    (
        ".flushed_resolve(",
        "watch.rs",
        2,
        "whether a semantic stream's configuration still stands; which physical a name answers from, to name a scoped stream's event as a listing does; reads nothing of it",
    ),
    (
        ".resolve_for_write(",
        "exec.rs",
        2,
        "the door itself; a sink's target, a write, below the refusal of a shadow's name",
    ),
    (
        ".vector_collection(",
        "summaries.rs",
        1,
        "disabling summaries with drop_summaries reads only the nested vector shadow's id to invalidate its in-memory graph; serves no vectors",
    ),
    (
        ".vector_collection(",
        "vectors.rs",
        6,
        "vectors turned off and the graph's invalidation, the id; a client's vectors written (single and put_vectors_bulk) \
         and deleted, a count; the document's vectors read, which drop what an owed walk will remove from what \
         they answer",
    ),
    (
        ".vector_collection_to_follow(",
        "vectors.rs",
        1,
        "a semantic stream opening its parent collection's vector shadow, to follow it; no vectors",
    ),
    (
        ".flushed_vectors(",
        "watch.rs",
        1,
        "the document's vectors a semantic stream judges a match by, which drop what an owed walk will remove from \
         what they answer",
    ),
    (
        ".flushed_vectors(",
        "dispatch.rs",
        1,
        "the document's vectors a semantic webhook judges a match by, which drop what an owed walk will remove from \
         what they answer",
    ),
    (
        ".vector_shadow_and_live_count(",
        "vectors.rs",
        1,
        "vector search opening its parent collection's vector shadow and O(1) live count in one snapshot; drops what an \
         owed walk will remove from what it answers",
    ),
];

/// Per file under `dir`, its subdirectories included, the lines of its non-test source that hold `call`. A file is
/// named by its path under `dir`.
fn non_test_callers(dir: &Path, call: &str) -> Vec<(String, usize)> {
    let mut found = Vec::new();
    let mut directories = vec![dir.to_path_buf()];
    let mut files = Vec::new();
    while let Some(directory) = directories.pop() {
        for entry in std::fs::read_dir(directory).unwrap() {
            let path = entry.unwrap().path();
            match path.is_dir() {
                true => directories.push(path),
                false => files.push(path),
            }
        }
    }
    for path in files {
        let file = path.file_name().unwrap().to_string_lossy().to_string();
        if path.extension().is_none_or(|e| e != "rs") || file.ends_with("_tests.rs") {
            continue;
        }
        let name = path.strip_prefix(dir).unwrap().to_string_lossy().to_string();
        let text = std::fs::read_to_string(&path).unwrap();
        // everything before the file's test module: the first `#[cfg(test)]` that opens a `mod`
        let lines: Vec<&str> = text.lines().collect();
        let end = lines
            .iter()
            .enumerate()
            .position(|(i, l)| {
                l.trim() == "#[cfg(test)]"
                    && lines.get(i + 1).is_some_and(|next| next.contains("mod tests"))
            })
            .unwrap_or(lines.len());
        let body = lines[..end].join("\n");
        let count =
            body.lines().filter(|l| !l.trim_start().starts_with("//") && l.contains(call)).count();
        if count > 0 {
            found.push((name, count));
        }
    }
    found.sort();
    found
}

fn callers_of_the_api_and_the_mcp(call: &str) -> Vec<(String, usize)> {
    let api = Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
    let mcp = Path::new(env!("CARGO_MANIFEST_DIR")).join("../kimmy-mcp/src");
    let mut found = non_test_callers(&api, call);
    found.extend(non_test_callers(&mcp, call));
    found.sort();
    found
}

#[test]
fn no_data_door_of_the_api_or_the_mcp_resolves_a_logical_name_without_the_register() {
    let mut found = callers_of_the_api_and_the_mcp("get_collection(");
    found.sort();
    let mut allowed: Vec<(String, usize)> =
        PHYSICAL_BY_NAME.iter().map(|(file, n, _)| (file.to_string(), *n)).collect();
    allowed.sort();
    assert_eq!(
        found, allowed,
        "a caller of `get_collection(` outside the list: resolve the name through `Engine::resolve`, or add the file here with the reason"
    );
}

#[test]
fn no_caller_reaches_a_collection_past_the_api_door_but_those_listed() {
    for call in [
        ".resolve(",
        ".flushed_resolve(",
        ".resolve_to_follow(",
        ".webhook_state_owed(",
        ".resolve_for_write(",
        ".vector_collection(",
        ".flushed_vector_collection(",
        ".vector_collection_to_follow(",
        ".flushed_vectors(",
        ".vector_shadow_and_live_count(",
    ] {
        let found = callers_of_the_api_and_the_mcp(call);
        let mut allowed: Vec<(String, usize)> = PAST_THE_DOOR
            .iter()
            .filter(|(listed, ..)| *listed == call)
            .map(|(_, file, n, _)| (file.to_string(), *n))
            .collect();
        allowed.sort();
        assert_eq!(
            found, allowed,
            "a caller of `{call}` outside the list: reach the collection through `exec::collection` or `authorize`, or \
             add it here with why it serves no stored vector a drop removed"
        );
    }
}
