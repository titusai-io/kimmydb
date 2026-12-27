//! What build this is: version, commit, tag, date.
//!
//! Baked in by `build.rs` and re-exported from the crate at the root of the
//! dependency graph, so the server's startup log, `kimmy --version` and
//! `GET /v1/version` cannot disagree about what was built. The workspace
//! version is the single source of truth for both binaries (ADR-062); the
//! protocol version is deliberately **not** here — `/v1` is a promise about
//! the wire, not a fact about a build, and it lives with the API.
//!
//! `COMMIT` is `unknown` when the source was built without `.git` — a source
//! tarball, or a container build that did not pass `KIMMY_BUILD_COMMIT`.
//! That is a fallback, not an error: a tarball build is a supported build.

/// The workspace version, e.g. `0.1.0`.
pub const VERSION: &str = env!("CARGO_PKG_VERSION");

/// The release that introduced storage schema 6 and cluster protocol 2, and
/// with them the refusal of an older store, backup or peer. The one place the
/// refusals name it, so they cannot disagree.
pub const SCHEMA_6_RELEASE: &str = "0.53.0";

/// The release that introduced storage schema 7, and with it the refusal of a
/// store or backup an older build wrote. Schema 7 changes how index keys are
/// derived for a compound index over arrays (ADR-259), so an older store holds
/// entries the new rule would not write. The one place the storage refusals
/// name it.
pub const SCHEMA_7_RELEASE: &str = "0.58.0";

/// The release that introduced storage schema 8 and cluster protocol 3: stamps, version vectors
/// and resume tokens name an origin (a node and its epoch) where they named a node, and the
/// stored and wire layouts moved with them. A store, backup or peer of an earlier release is
/// refused, by this name.
pub const SCHEMA_8_RELEASE: &str = "0.61.0";

/// The release that introduced cluster protocol 4: the `Pushed` reply says how long until the entry a push was
/// stopped at is due, so that a member whose own stamps a peer refuses for their clock can say for how long. A
/// peer of an earlier release is refused at the handshake, by this name.
pub const PROTOCOL_4_RELEASE: &str = "0.62.0";

/// The release that introduced cluster protocol 5: a stored vector row carries the id of its set (`set`), and a member
/// takes a row by the order of the sets it belongs to, so a peer that writes or reads a row without it cannot share a
/// document's vectors with this one. A peer of an earlier release is refused at the handshake, by this name.
pub const PROTOCOL_5_RELEASE: &str = "0.63.0";

/// The release that introduced cluster protocol 6: the handshake names the storage schema, and a peer that keeps another
/// one is refused, so a member upgraded or put back apart from the rest is told apart from them (ADR-286). A whole
/// snapshot page carries the vector records held aside as stored rows (ADR-287), which an earlier release would apply
/// through its door. A peer of an earlier release is refused at the handshake, by this name.
pub const PROTOCOL_6_RELEASE: &str = "0.64.0";

/// The release that introduced cluster protocol 7 (where a stage's row in a snapshot page's
/// register keeps its abandon) and storage schema 15. The refusal of a peer that keeps another
/// storage schema names this release while storage remains on schema 15.
pub const STAGE_ABANDON_PROTOCOL_RELEASE: &str = "0.65.0";

/// The release that introduced cluster protocol 8: the best-effort `Notify` wake-up hint frame
/// on local commit (`kimmy_cluster::protocol::PROTOCOL`, which holds its number). A peer of an
/// earlier release is refused at the handshake, by this name.
pub const PUSH_NOTIFY_PROTOCOL_RELEASE: &str = "0.67.0";

/// The release that introduced storage schema 10, and with it the refusal of a
/// store or backup an older build wrote. Schema 10 changes how an index keys a
/// path through arrays (a missing field, a scalar element and an empty array
/// key `null`; a position inside the array keys that element only), so an older
/// store holds entries the new rule would not write. The one place the storage
/// refusals name it.
pub const SCHEMA_10_RELEASE: &str = "0.61.0";

/// The release that introduced storage schema 11, the key of a document value (the order of a
/// document by the type of its fields' values, then their names, then the values). Both schemas
/// belong to one release, so a store of schema 10 written by a build between them is refused
/// too. The one place the storage refusals name it.
pub const SCHEMA_11_RELEASE: &str = "0.61.0";

/// The release that introduced storage schema 12 and its wipe: the atomic `$out` swap (ADR-272) adds three oplog
/// kinds (a bind, an abandon and a swap's loss record), the register of a logical name, a stage's deadline in a
/// collection's definition, and the stored forms behind them. A store or backup of an older schema holds none of it
/// and is refused, by this name, with the upgrade stop all, wipe, start all, reseed. The one place the storage
/// refusals name it.
pub const SCHEMA_12_RELEASE: &str = "0.62.0";

/// The release that introduced storage schema 13 and its wipe: a stored vector row carries the id of its set (`set`), a
/// document's vectors are one set at a time, an empty set is a live row, and a removal of rows is no tombstone. A store
/// or backup of an older schema holds none of it and is refused, by this name, with the upgrade stop all, wipe, start
/// all, reseed. The storage refusals name it in two places: that wipe's, and the refusal of a store or backup of schema 13
/// itself, which is sent to the previous release's line to be upgraded there first, with nothing wiped.
pub const SCHEMA_13_RELEASE: &str = "0.63.0";

/// The release that introduced storage schema 14 (ADR-286): the first release that upgrades a store in place, and the
/// release that wrote the schema one step older than what this build upgrades from.
pub const SCHEMA_14_RELEASE: &str = "0.64.0";

/// The release line that wrote storage schema 15.
pub const SCHEMA_15_RELEASE: &str = "0.66.0";

/// The release that introduced storage schema 16: collections can carry an optional `append_only` flag (defaulting to
/// `false` on upgrade from schema 15 with zero row rewrites).
pub const SCHEMA_16_RELEASE: &str = "0.67.0";

/// The release that introduced storage schema 17: LLM-maintained summary shadows (`{coll}.__summaries`),
/// oplog kind `ConfigureSummaries` (tag 20), and read-only enforcement / name reservation on `*.__summaries`. It is one
/// step older than the schema this build upgrades from.
pub const SCHEMA_17_RELEASE: &str = "0.69.0";

/// The release that introduced storage schema 18: a commit is durable in a log beside the database file (ADR-305).
pub const SCHEMA_18_RELEASE: &str = "0.74.0";

/// The release that introduced storage schema 19: the merge state of a document as it was inserted is not stored
/// (ADR-308). The refusal of a peer that keeps another storage schema names this release.
pub const SCHEMA_19_RELEASE: &str = "0.75.0";

/// The first release of the line whose stores and backups this build upgrades: the previous minor, every patch of which
/// writes storage schema `kimmy_storage::migrate::UPGRADES_FROM`. A store or backup any of them wrote is upgraded at the
/// open and at the restore (ADR-286); an older one is refused, naming this line (`0.74.x`). `scripts/previous-release`
/// names the newest patch of the line, for the upgrade test that seeds a store with its published binary.
pub const UPGRADES_FROM_RELEASE: &str = "0.74.0";

/// Short commit hash, with no decoration; `unknown` without git.
pub const COMMIT: &str = env!("KIMMY_BUILD_COMMIT");

/// The tag sitting exactly on the built commit, or empty. On a release
/// artifact this is `v{VERSION}`; anywhere else it is usually empty.
pub const TAG: &str = env!("KIMMY_BUILD_TAG");

/// The day the build ran, `YYYY-MM-DD` UTC. Honours `SOURCE_DATE_EPOCH`.
pub const DATE: &str = env!("KIMMY_BUILD_DATE");

/// The one-line identity both binaries print: `0.1.0 (abc123def456 2026-08-22)`.
///
/// A function rather than a `const`, because the pieces are separate
/// constants and `concat!` cannot join values that only exist as `env!`
/// expansions in another crate. `&'static str` rather than `String` so it
/// slots into clap's `version =` without the `string` feature; the one
/// allocation is made once and lives as long as the constants it joins.
pub fn ident() -> &'static str {
    static IDENT: std::sync::OnceLock<String> = std::sync::OnceLock::new();
    IDENT.get_or_init(|| format!("{VERSION} ({COMMIT} {DATE})"))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The fallback is a supported build, so the constants must be usable
    /// whichever way they were produced: never empty, never whitespace.
    #[test]
    fn the_baked_constants_are_well_formed() {
        assert!(!VERSION.is_empty());
        assert!(!COMMIT.is_empty(), "COMMIT must be a hash or the literal `unknown`");
        assert!(COMMIT.chars().all(|c| c.is_ascii_alphanumeric()));
        // 2026-08-22, digits and dashes in the right places.
        assert_eq!(DATE.len(), 10);
        assert!(DATE.as_bytes()[4] == b'-' && DATE.as_bytes()[7] == b'-');
        assert!(ident().starts_with(VERSION));
    }
}
