//! The justification for ignoring RUSTSEC-2026-0387 and RUSTSEC-2026-0620 in
//! `deny.toml`.
//!
//! `crypto-bigint` 0.5.5 (through `jsonwebtoken`'s `rust_crypto` backend) has
//! non-constant-time arithmetic. That is harmless while the server only
//! *verifies* EC and RSA signatures, whose operands are all public. The first
//! test fails the day production code builds an EC or RSA **signing** key,
//! which is when that ignore stops being true and `deny.toml` must be revisited.
//!
//! `curve25519-dalek` 4.1.3 (through the same backend's `ed25519-dalek`) can
//! compute a wrong scalar multiplication in its AVX-512 backend. That is
//! harmless while the server never computes on an Edwards point: it neither
//! verifies EdDSA nor builds an Ed25519 key. The second test fails the day
//! production code names EdDSA or builds an Ed25519 key, which is when that
//! ignore stops being true.
//!
//! Test code and the fuzz harness may build such keys: they are fixtures.

use std::path::{Path, PathBuf};

// What of a file is production code is asked in one place for every guard that reads source.
#[path = "../../kimmy-api/tests/source/mod.rs"]
mod source;

/// Constructors of a private signing key for an algorithm that uses `crypto-bigint`.
/// `from_secret` (HMAC) is not among them, and neither is `DecodingKey`.
const SIGNING_KEY_CONSTRUCTORS: [&str; 5] = [
    "EncodingKey::from_ec_der",
    "EncodingKey::from_ec_pem",
    "EncodingKey::from_rsa_der",
    "EncodingKey::from_rsa_pem",
    "EncodingKey::from_rsa_raw_components",
];

/// What production code would name to verify EdDSA or build an Ed25519 key:
/// the algorithm, `jsonwebtoken`'s Ed25519 key constructors (signing and
/// verifying alike: verifying is the computation on an attacker's point), and
/// the curve crates themselves. `DecodingKey::from_jwk` is not among them: the
/// key it builds is used only under an `alg` from `OIDC_ALGORITHMS`, and naming
/// EdDSA there is what this list catches.
const ED25519_USES: [&str; 8] = [
    "EdDSA",
    "from_ed_der",
    "from_ed_pem",
    "from_ed_components",
    "ed25519_dalek",
    "curve25519_dalek",
    "Ed25519",
    "OctetKeyPair",
];

fn sources(dir: &Path, out: &mut Vec<PathBuf>) {
    for entry in std::fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            sources(&path, out);
        } else if path.extension().is_some_and(|e| e == "rs") {
            out.push(path);
        }
    }
}

/// `text` without its test modules. Nothing else is left out: `#[cfg(test)]` on a
/// field or a hook has production code after it.
fn production_of(text: &str) -> String {
    source::without_test_modules(text)
}

/// Every production source file of the workspace, as `(path, production text)`:
/// each file without its test modules, with `*tests.rs` files and the fuzz
/// harness left out.
fn production_sources() -> Vec<(PathBuf, String)> {
    let crates = Path::new(env!("CARGO_MANIFEST_DIR")).parent().unwrap();
    let mut files = Vec::new();
    for entry in std::fs::read_dir(crates).unwrap() {
        let krate = entry.unwrap().path();
        // The fuzz harness signs with fixture keys on purpose.
        if krate.file_name().is_some_and(|n| n == "kimmy-fuzz-harness") {
            continue;
        }
        let src = krate.join("src");
        if src.is_dir() {
            sources(&src, &mut files);
        }
    }
    assert!(files.len() > 50, "premise: the walk found the workspace's sources");
    let mut production = Vec::new();
    let mut cut = Vec::new();
    for file in files {
        // Files that keep their tests in a sibling file are named `*tests.rs` and
        // skipped whole.
        if file.file_name().is_some_and(|n| n.to_string_lossy().ends_with("tests.rs")) {
            continue;
        }
        let text = std::fs::read_to_string(&file).unwrap();
        // Put a constructor at the end of the file: it is only seen if the test reads that far.
        let at_the_end = "fn planted() {\n    EncodingKey::from_ec_der(&der);\n}\n";
        if !production_of(&format!("{text}{at_the_end}")).ends_with(at_the_end) {
            cut.push(file.display().to_string());
        }
        production.push((file, production_of(&text)));
    }
    assert!(cut.is_empty(), "premise: every file is read to its end, but these are not: {cut:#?}");
    production
}

fn found_in_production(names: &[&str]) -> Vec<String> {
    let mut found = Vec::new();
    for (file, production) in production_sources() {
        for name in names {
            if production.contains(name) {
                found.push(format!("{}: {name}", file.display()));
            }
        }
    }
    found
}

#[test]
fn no_production_code_builds_an_ec_or_rsa_signing_key() {
    let found = found_in_production(&SIGNING_KEY_CONSTRUCTORS);
    assert!(
        found.is_empty(),
        "production code builds an EC or RSA signing key, so the RUSTSEC-2026-0387 ignore in \
         deny.toml no longer holds (the server was verify-only): {found:#?}"
    );
}

#[test]
fn no_production_code_uses_eddsa_or_an_ed25519_key() {
    let found = found_in_production(&ED25519_USES);
    assert!(
        found.is_empty(),
        "production code names EdDSA or an Ed25519 key, so the RUSTSEC-2026-0620 ignore in \
         deny.toml no longer holds (the server never computed on an Edwards point): {found:#?}"
    );
}

/// The guard sees what it is meant to: this file's own list is not production
/// source, but a snippet that names a constructor is found.
#[test]
fn the_guard_finds_a_constructor_in_production_text() {
    let snippet = "fn sign() { let k = EncodingKey::from_ec_der(&der); }\n#[cfg(test)]\nmod t {}";
    let production = production_of(snippet);
    assert!(SIGNING_KEY_CONSTRUCTORS.iter().any(|c| production.contains(c)));
}

/// `#[cfg(test)]` stands on single fields and functions too, and production code
/// follows them. The guard reads on, and leaves out the test modules alone.
#[test]
fn the_guard_finds_a_constructor_after_a_test_only_item() {
    let sign = "fn sign() {\n    let k = EncodingKey::from_ec_der(&der);\n}\n";
    let after = format!("struct S {{\n    #[cfg(test)]\n    seen: u64,\n}}\n{sign}");
    assert!(
        SIGNING_KEY_CONSTRUCTORS.iter().any(|c| production_of(&after).contains(c)),
        "a constructor after a test-only field is found"
    );
    let inside = format!("fn verify() {{}}\n\n#[cfg(test)]\nmod tests {{\n{sign}}}\n");
    assert!(
        !SIGNING_KEY_CONSTRUCTORS.iter().any(|c| production_of(&inside).contains(c)),
        "a test's own key is not production code"
    );
}

/// The same for the Ed25519 list: the two ways production code would come to
/// compute on an Edwards point are each found, an `alg` added to the OIDC list
/// and a key built from Ed25519 material.
#[test]
fn the_guard_finds_eddsa_and_an_ed25519_key_in_production_text() {
    for snippet in [
        "pub const OIDC_ALGORITHMS: [Algorithm; 3] = [Algorithm::RS256, Algorithm::ES256, Algorithm::EdDSA];\n#[cfg(test)]\nmod t {}",
        "fn key() { let k = DecodingKey::from_ed_der(&der); }\n#[cfg(test)]\nmod t {}",
    ] {
        let production = production_of(snippet);
        assert!(ED25519_USES.iter().any(|u| production.contains(u)), "{snippet}");
    }
}
