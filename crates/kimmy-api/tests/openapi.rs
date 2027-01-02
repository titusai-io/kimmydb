//! The protocol specification, checked against the server it describes.
//!
//! `docs/openapi.yaml` is hand-written (ADR-056). What keeps it true is this
//! file, and it checks two different things — because a specification can be
//! wrong in two different ways:
//!
//! 1. **Inventory.** Every route the router registers is described, and every
//!    operation described is registered. This catches a route added without a
//!    spec entry, and a spec entry for a route that was renamed or removed.
//! 2. **Behaviour.** Every documented operation is driven against a real
//!    server over a real socket, and the response is validated against the
//!    schema the spec declares for that status. This catches the drift the
//!    inventory cannot see: a route that still exists and still answers, but
//!    no longer answers with what the document claims.
//!
//! The second half is the one that matters. An inventory check has existed
//! since M8 — `every_route_is_in_the_http_reference`, which moved here from
//! `routes.rs` so there is one route scanner rather than two — and inventory
//! alone would have been satisfied by a response whose fields had all been
//! renamed. It was, in fact, satisfied by a route it never looked at: it
//! matched `.route("` at the start of a line and so skipped the three
//! registrations rustfmt breaks across lines.
//!
//! **The coverage assertion is deliberate.** The live test ends by asserting
//! that every documented operation was actually exercised, so a new route
//! cannot be added to both the router and the spec without also being driven
//! here. A spec entry nothing executes is exactly the "prose nothing checks"
//! failure this milestone exists to end.
//!
//! What it does *not* check: that every documented *status* was produced. Some
//! — a provider failing upstream, a resume token past the retention horizon —
//! need conditions this harness has no cheap way to create. A representative
//! set of refusals is exercised below, and the rest are prose until something
//! makes them cheap.

use std::collections::BTreeSet;
use std::net::SocketAddr;
use std::sync::{Arc, OnceLock};

use kimmy_auth::TokenIssuer;
use kimmy_storage::Engine;
use serde_json::{Value, json};

const SPEC_SOURCE: &str = include_str!("../../../docs/openapi.yaml");
const ROUTER_SOURCE: &str = include_str!("../src/routes.rs");

const SECRET: &str = "an-adequately-long-test-secret-for-hs256";
const ROOT_PASSWORD: &str = "root-password";

/// HTTP methods an OpenAPI path item may carry.
const METHODS: [&str; 7] = ["get", "put", "post", "delete", "options", "head", "patch"];

// ---------------------------------------------------------------------------
// The specification
// ---------------------------------------------------------------------------

/// The limits a test that is not about the deadline serves under: a deadline an hour
/// long, so a machine under load cannot turn a slow request into a `503 timeout` (ADR-266).
fn unhurried() -> kimmy_api::RequestLimits {
    kimmy_api::RequestLimits {
        request_timeout: std::time::Duration::from_secs(3600),
        ..kimmy_api::RequestLimits::default()
    }
}

fn spec() -> &'static Value {
    static SPEC: OnceLock<Value> = OnceLock::new();
    SPEC.get_or_init(|| {
        serde_norway::from_str(SPEC_SOURCE).expect("docs/openapi.yaml is not valid YAML")
    })
}

/// Every `(method, path)` the specification describes.
fn documented_operations() -> BTreeSet<(String, String)> {
    let paths = spec()["paths"].as_object().expect("the spec has a paths object");
    let mut out = BTreeSet::new();
    for (path, item) in paths {
        let item = item.as_object().expect("a path item is an object");
        for method in METHODS {
            if item.contains_key(method) {
                out.insert((method.to_uppercase(), path.clone()));
            }
        }
    }
    out
}

/// Every `(method, path)` the router registers.
///
/// Read out of the source rather than out of the `Router`, because axum
/// exposes no way to enumerate what a router holds. That makes this a text
/// scan, with the limitation text scans have: it sees `.route("…", …)` calls
/// in this file and nothing else. Routes mounted elsewhere are out of scope by
/// the same rule the spec states — `/mcp` is a different protocol, described by
/// `docs/mcp.md`.
fn registered_operations() -> BTreeSet<(String, String)> {
    let mut out = BTreeSet::new();
    // Comments are dropped before the scan. A comment that mentions
    // `.route("` — one in `routes.rs` does, about this very scanner — would
    // otherwise be read as a registration whose path is whatever quoted text
    // follows and whose methods are the next `get(` or `post(` in the file,
    // which was harmless only while nothing followed it.
    let source: String = ROUTER_SOURCE
        .lines()
        .filter(|line| !line.trim_start().starts_with("//"))
        .collect::<Vec<_>>()
        .join("\n");
    let mut rest = source.as_str();

    while let Some(at) = rest.find(".route(") {
        let open = at + ".route(".len();
        let after = &rest[open..];

        // The path is the first argument, but not necessarily on the same
        // line: three registrations here carry enough methods that rustfmt
        // breaks them. Matching `.route("` — which the older inventory test in
        // `routes.rs` did — silently skipped exactly those three.
        let quoted = after.find('"').expect("a route path literal");
        let path = after[quoted + 1..].split('"').next().expect("a closing quote");
        // axum spells a catch-all segment `{*name}`; OpenAPI path templating
        // has no wildcard form and spells the same parameter `{name}`. The two
        // vocabularies cannot be compared without saying so somewhere, and
        // here is the one place that reads both.
        let path = path.replace("{*", "{");
        let path = path.as_str();

        // The registration runs to the paren matching `.route(`. Route paths
        // hold no parens, so counting them is enough.
        let mut depth = 1usize;
        let mut end = after.len();
        for (i, c) in after.char_indices() {
            match c {
                '(' => depth += 1,
                ')' => {
                    depth -= 1;
                    if depth == 0 {
                        end = i;
                        break;
                    }
                }
                _ => {}
            }
        }
        let registration = &after[..end];

        for method in METHODS {
            if contains_method_call(registration, method) {
                out.insert((method.to_uppercase(), path.to_string()));
            }
        }

        rest = &rest[open + end..];
    }

    out
}

/// Whether a registration calls `method(...)` as a routing method rather than
/// merely containing those letters inside a handler's name.
fn contains_method_call(registration: &str, method: &str) -> bool {
    let needle = format!("{method}(");
    let mut from = 0;
    while let Some(at) = registration[from..].find(&needle) {
        let at = from + at;
        let preceding = registration[..at].chars().next_back();
        // `get(find_docs)` and `.get(find_docs)` are routing methods;
        // `budget(x)` is not.
        if matches!(preceding, None | Some('.') | Some('(') | Some(' ') | Some('\n')) {
            return true;
        }
        from = at + needle.len();
    }
    false
}

#[test]
fn the_specification_and_the_router_describe_the_same_operations() {
    let documented = documented_operations();
    let registered = registered_operations();

    // Sanity: a scan that silently matched nothing would make both directions
    // pass vacuously, which is the shape of a check that has stopped checking.
    assert!(
        registered.len() > 20,
        "the route scan found {} routes; it is broken",
        registered.len()
    );

    let undocumented: Vec<_> = registered.difference(&documented).collect();
    let unregistered: Vec<_> = documented.difference(&registered).collect();

    assert!(
        undocumented.is_empty(),
        "these routes are registered but absent from docs/openapi.yaml: {undocumented:#?}"
    );
    assert!(
        unregistered.is_empty(),
        "docs/openapi.yaml describes operations the router does not register: {unregistered:#?}"
    );
}

/// The prose reference stays complete too.
///
/// Moved here from `routes.rs` rather than left beside the router, so there is
/// one scanner instead of two. The one it replaces matched `.route("` at the
/// start of a line, which skipped the three registrations rustfmt breaks
/// across lines — including `/docs/{id}`, the busiest route on the API. It had
/// been passing while never checking them.
///
/// `http-api.md` is not redundant with the specification: it is the page
/// someone reads to *learn* the API, and its endpoint table reads as complete.
/// M8 found it missing six of twenty-eight routes.
#[test]
fn every_route_is_in_the_http_reference() {
    const REFERENCE: &str = include_str!("../../../docs/http-api.md");

    let missing: Vec<_> = registered_operations()
        .into_iter()
        .map(|(_, path)| path)
        .filter(|path| !REFERENCE.contains(path))
        .collect();

    assert!(
        missing.is_empty(),
        "these routes are registered but absent from docs/http-api.md: {missing:#?}"
    );
}

// ---------------------------------------------------------------------------
// The error taxonomy
// ---------------------------------------------------------------------------

/// The code set in the server and the code set in the document are the same
/// set, and they agree on what a client may do about each one.
///
/// This is what makes the taxonomy public surface rather than an accident of
/// where `ApiError::new` happens to be called. `ErrorCode` is an enum, so the
/// compiler already refuses an unlisted code and forces its retry class to be
/// decided; this closes the remaining gap, which is the document falling
/// behind the enum.
///
/// It would have caught `no_vectors`, which existed in `vectors.rs` and in
/// neither document — both were written by reading `error.rs`, and the codes
/// accrete across five modules.
#[test]
fn every_error_code_is_specified_with_the_retry_class_the_server_uses() {
    use kimmy_api::error::ErrorCode;

    let schema = &spec()["components"]["schemas"]["ErrorCode"];
    let documented: BTreeSet<String> = schema["enum"]
        .as_array()
        .expect("the ErrorCode schema is an enum")
        .iter()
        .map(|v| v.as_str().expect("a code is a string").to_string())
        .collect();
    let served: BTreeSet<String> = ErrorCode::ALL.iter().map(|c| c.as_str().to_string()).collect();

    assert_eq!(
        served.len(),
        ErrorCode::ALL.len(),
        "two variants of ErrorCode render to the same wire string"
    );
    assert_eq!(served, documented, "the server's codes and the specification's disagree");

    // The retry class travels in the envelope, so the table in the document is
    // a promise about what the server sends, not a description of it.
    let table = schema["description"].as_str().expect("the ErrorCode schema documents its codes");
    for code in ErrorCode::ALL {
        let row = table
            .lines()
            .find(|line| line.starts_with(&format!("| `{}` |", code.as_str())))
            .unwrap_or_else(|| panic!("{} has no row in the ErrorCode table", code.as_str()));
        let declared = row.split('|').nth(3).expect("a retry column").trim();
        assert_eq!(
            declared,
            code.retry().as_str(),
            "{} is served as `{}` and documented as `{declared}`",
            code.as_str(),
            code.retry().as_str()
        );
    }

    let classes: BTreeSet<&str> = spec()["components"]["schemas"]["Retry"]["enum"]
        .as_array()
        .expect("Retry is an enum")
        .iter()
        .map(|v| v.as_str().expect("a class is a string"))
        .collect();
    // Every class the server sends, and no other: derived from the codes, so
    // a class added to the enum and served is one the specification names.
    let served: BTreeSet<&str> = ErrorCode::ALL.iter().map(|code| code.retry().as_str()).collect();
    assert_eq!(classes, served);
}

/// The error table in `docs/http-api.md`, as `(status, code, retry)` per row.
///
/// A code may hold more than one row — `bad_request` is documented at 400 and
/// at 422, because the two are different mistakes — so this is a list rather
/// than a map, and every row is checked.
///
/// Parsed strictly on purpose. A scan that silently matches nothing passes
/// every assertion built on it, which is the failure this whole family of
/// tests exists to prevent: each step panics with what it expected rather than
/// falling back to an empty result.
fn error_rows_in_the_http_reference() -> Vec<(String, String, String)> {
    const REFERENCE: &str = include_str!("../../../docs/http-api.md");
    const HEADER: &str = "| Status | `error` | `retry` | Cause |";

    let section =
        REFERENCE.split_once("\n## Errors\n").expect("docs/http-api.md has an Errors section").1;
    // Bounded at the next heading, so a table elsewhere in the document cannot
    // stand in for this one.
    let section = section.split("\n## ").next().expect("a section body");
    let table = section
        .split_once(HEADER)
        .unwrap_or_else(|| panic!("the Errors section has no table headed `{HEADER}`"))
        .1;

    // The header ends its own line, and the alignment row is the next one. Both
    // are consumed by position rather than skipped by shape: a scan that
    // tolerates a blank line here would tolerate one anywhere before the first
    // data row, and the count below cannot see that — the rows are all still
    // there and still add up.
    let table = table.strip_prefix('\n').expect("the table header ends its line");
    let mut lines = table.lines();
    let alignment = lines.next().expect("a line under the table header").trim();
    assert!(
        alignment.starts_with('|') && alignment.chars().all(|c| matches!(c, '|' | '-' | ':' | ' ')),
        "the line under the table header is not an alignment row: `{alignment}`"
    );

    let mut rows = Vec::new();
    for line in lines {
        let line = line.trim();
        // The table ends at the first line that is not a row.
        if !line.starts_with('|') {
            break;
        }

        // The first three cells are all before the prose, so a `|` inside a
        // cause — none today — could not shift them.
        let mut cells = line.split('|').skip(1);
        let status = cells.next().expect("a status column").trim().to_string();
        let code = cells.next().expect("a code column").trim();
        let retry = cells.next().expect("a retry column").trim().to_string();
        let code = code
            .strip_prefix('`')
            .and_then(|c| c.strip_suffix('`'))
            .unwrap_or_else(|| panic!("the code column of `{line}` is not a single `code` span"))
            .to_string();
        rows.push((status, code, retry));
    }

    // The scan reached the end of the table. Counting the table lines in the
    // section independently is what turns an early stop into a failure rather
    // than a smaller set that still happens to compare equal — the silent-pass
    // shape this file exists to prevent. The two extra lines are the header
    // and the alignment row; a second table in this section trips it too, and
    // should, because then "the error table" is ambiguous.
    let table_lines = section.lines().filter(|line| line.trim_start().starts_with('|')).count();
    assert_eq!(
        rows.len() + 2,
        table_lines,
        "the Errors section holds {table_lines} table lines and the scan read {} rows",
        rows.len()
    );

    rows
}

/// The prose reference's error table is the server's code set too.
///
/// `every_error_code_is_specified_with_the_retry_class_the_server_uses` holds
/// `docs/openapi.yaml` to the enum, so the machine-readable specification
/// cannot fall behind. Nothing held `docs/http-api.md`, which is the page a
/// person actually reads to learn what a refusal means — so a new code could go
/// missing from it silently, and the drift would be invisible until someone met
/// the code in production and looked it up in vain.
///
/// Both directions, like the specification's: a code with no row is an
/// undocumented refusal, and a row with no code is a refusal the server cannot
/// produce, which sends a reader looking for a condition that does not exist.
#[test]
fn every_error_code_is_in_the_http_reference_with_the_retry_class_the_server_uses() {
    use kimmy_api::error::ErrorCode;

    let rows = error_rows_in_the_http_reference();
    // A parse that found nothing would satisfy nothing below vacuously — the
    // set comparison would fail — but it would fail with a confusing message,
    // and a parse that found *some* rows is the dangerous case.
    assert!(
        rows.len() >= ErrorCode::ALL.len(),
        "the error table scan found {} rows for {} codes; it is broken",
        rows.len(),
        ErrorCode::ALL.len()
    );

    let documented: BTreeSet<&str> = rows.iter().map(|(_, code, _)| code.as_str()).collect();
    let served: BTreeSet<&str> = ErrorCode::ALL.iter().map(|c| c.as_str()).collect();
    assert_eq!(
        served, documented,
        "the server's codes and the error table in docs/http-api.md disagree"
    );

    for (status, code, retry) in &rows {
        let served = ErrorCode::ALL
            .iter()
            .find(|c| c.as_str() == code)
            .expect("the sets are equal, so every row names a served code");
        assert_eq!(
            retry,
            served.retry().as_str(),
            "docs/http-api.md documents `{code}` as `{retry}` and the server sends `{}`",
            served.retry().as_str()
        );
        // Proof that the columns being read are the ones intended: a shifted
        // parse would put prose here.
        assert!(
            status.parse::<u16>().is_ok_and(|s| (100..600).contains(&s)),
            "the status column of the `{code}` row reads `{status}`"
        );
    }
}

/// The `/readyz` 503 body lists a closed set of `phase` values. A phase the
/// server can report and the document does not list is one a strict client
/// rejects.
#[test]
fn every_open_phase_the_server_reports_is_in_the_readyz_enum() {
    let listed: BTreeSet<String> = spec()["paths"]["/readyz"]["get"]["responses"]["503"]["content"]
        ["application/json"]["schema"]["allOf"][1]["properties"]["phase"]["enum"]
        .as_array()
        .expect("the readyz phase enum")
        .iter()
        .map(|v| v.as_str().expect("a phase name").to_string())
        .collect();
    let reported: BTreeSet<String> = kimmy_storage::OpenPhase::reported()
        .iter()
        .map(|phase| phase.label().to_string())
        .collect();
    assert_eq!(listed, reported, "the OpenAPI document and the server disagree about the phases");
}

// ---------------------------------------------------------------------------
// The compatibility policy
// ---------------------------------------------------------------------------

/// The major version is in the path, and everything agrees about what it is.
///
/// `docs/compatibility.md` promises that `/v1` does not break and that the path
/// carries the major version. This is the part of that promise a test can hold:
/// the route prefixes, the version the server reports, and the specification's
/// own `info.version` cannot drift apart.
#[test]
fn every_versioned_route_carries_the_protocol_major() {
    // The unversioned routes, and why each one is allowed to be: an
    // infrastructure probe is not part of the client protocol and must not
    // move when the protocol majors.
    //
    // The two well-known paths are unversioned for a stronger reason than the
    // probes: RFC 9728 §3 *fixes* where they live. A client looks for them at
    // that exact location, so moving them under `/v1` would put them where no
    // conformant client would look.
    const UNVERSIONED: [&str; 5] = [
        "/healthz",
        "/readyz",
        "/metrics",
        "/.well-known/oauth-protected-resource",
        "/.well-known/oauth-protected-resource/{resource_path}",
    ];

    let protocol = kimmy_api::version::PROTOCOL;
    let stray: Vec<_> = documented_operations()
        .into_iter()
        .map(|(_, path)| path)
        .filter(|path| !UNVERSIONED.contains(&path.as_str()))
        .filter(|path| !path.starts_with(&format!("/{protocol}/")))
        .collect();
    assert!(stray.is_empty(), "these routes are outside /{protocol}/: {stray:#?}");

    let declared = spec()["info"]["version"].as_str().expect("info.version is a string");
    let major = declared.split('.').next().expect("a major component");
    assert_eq!(
        format!("v{major}"),
        protocol,
        "the specification is version {declared} and the server serves /{protocol}"
    );
}

/// The listing's two status fields are in the spec. `waitingOn` (N1's wait) is in every listed
/// subscription; `unreachable` only while its receiver cannot be reached. The listing has no
/// `state` field, so the spec gains none. CLAIMS: (1) `waitingOn` is declared and required,
/// each item `{ node, since, listed }`; (2) `unreachable` is declared and not required, with
/// `since`, `lastAnswer` and `owes` `{ events, readAgain }`, `readAgain` one of the two
/// read-again reasons, or null.
#[test]
fn the_webhook_schema_declares_unreachable_and_waiting_on() {
    let webhook = &spec()["components"]["schemas"]["Webhook"];
    assert!(webhook["properties"].get("id").is_some(), "premise: the `Webhook` schema: {webhook}");
    let required: BTreeSet<&str> = webhook["required"]
        .as_array()
        .map(|r| r.iter().filter_map(Value::as_str).collect())
        .unwrap_or_default();
    let has = |schema: &Value, names: &[&str]| {
        names.iter().all(|name| schema["properties"].get(*name).is_some())
    };

    let waiting = &webhook["properties"]["waitingOn"];
    assert!(
        required.contains("waitingOn")
            && waiting["type"] == "array"
            && has(&waiting["items"], &["node", "since", "listed"]),
        "CLAIM 1: `waitingOn` is declared and required, each item `{{ node, since, listed }}`: \
         {waiting}"
    );

    let unreachable = &webhook["properties"]["unreachable"];
    let owes = &unreachable["properties"]["owes"];
    let again = &owes["properties"]["readAgain"];
    let branches: Vec<&Value> =
        again["oneOf"].as_array().map(|b| b.iter().collect()).unwrap_or_else(|| vec![again]);
    let reasons: BTreeSet<&str> = branches
        .iter()
        .flat_map(|b| b["enum"].as_array().into_iter().flatten())
        .filter_map(Value::as_str)
        .collect();
    assert!(
        !required.contains("unreachable")
            && has(unreachable, &["since", "lastAnswer", "owes"])
            && has(owes, &["events", "readAgain"])
            && reasons == BTreeSet::from(["EventsNotRetained", "StateApplied"])
            && branches.iter().any(|b| b["type"] == "null"),
        "CLAIM 2: `unreachable` is declared and not required, with `since`, `lastAnswer` and \
         `owes` `{{ events, readAgain }}`, `readAgain` one of the two reasons or null: {unreachable}"
    );
}

/// A response schema may not forbid unknown properties.
///
/// This is what makes "a new response field is additive" true rather than
/// merely intended: a client validating against today's document has to keep
/// validating tomorrow's responses. `additionalProperties: false` anywhere in a
/// response would make the next added field a breaking change for every
/// validating client, silently, and only for them.
#[test]
fn no_response_schema_forbids_the_fields_it_has_not_seen() {
    let spec = spec();
    let mut closed = Vec::new();
    find_closed_schemas(&spec["paths"], "/paths".to_string(), &mut closed);
    find_closed_schemas(
        &spec["components"]["responses"],
        "/components/responses".to_string(),
        &mut closed,
    );
    // A component schema is a response schema if any response reaches it,
    // directly or through another schema. One only request bodies refer to —
    // `FindRequest`, `SearchRequest` — is a request shape and is closed on
    // purpose (ADR-121); the test below insists on that.
    for name in response_schemas(spec) {
        find_closed_schemas(
            &spec["components"]["schemas"][&name],
            format!("/components/schemas/{name}"),
            &mut closed,
        );
    }
    assert!(
        closed.is_empty(),
        "these schemas forbid unknown properties, which makes adding a response field \
         breaking for a validating client: {closed:#?}"
    );
}

/// Every request shape is closed: a field the route does not define is
/// refused by the server (ADR-121), and a client validating against this
/// document before sending must be told the same thing. A document body —
/// insert, replace, bulk — is content, and stays open. The one shape that is
/// both a request and a response, `VectorConfig`, keeps the response rule and
/// says so at its request body.
#[test]
fn every_request_shape_is_closed() {
    let spec = spec();
    let responses = response_schemas(spec);
    let mut open = Vec::new();
    for (template, methods) in spec["paths"].as_object().expect("paths") {
        for (method, operation) in methods.as_object().expect("methods") {
            let Some(schema) = operation.pointer("/requestBody/content/application~1json/schema")
            else {
                continue;
            };
            let named = schema.get("$ref").and_then(Value::as_str);
            let resolved = resolve(spec, schema);
            // An array body is a batch of shapes; the element is the shape.
            let (named, resolved) = if resolved["type"] == "array" {
                let items = &resolved["items"];
                (items.get("$ref").and_then(Value::as_str), resolve(spec, items))
            } else {
                (named, resolved)
            };
            let name = named.and_then(|r| r.strip_prefix("#/components/schemas/"));
            let is_document = name == Some("Document");
            let is_response_too = name.is_some_and(|n| responses.contains(n));
            if is_document || is_response_too {
                continue;
            }
            if resolved["additionalProperties"] != Value::Bool(false) {
                open.push(format!("{} {template}", method.to_uppercase()));
            }
        }
    }
    assert!(
        open.is_empty(),
        "these request shapes do not declare `additionalProperties: false`, but the server \
         refuses a field they do not define (ADR-121): {open:#?}"
    );
}

/// A bound the server clamps is not a validation keyword.
///
/// `maximum` and `minimum` tell a generated client what to refuse before
/// sending. A `find` with `limit: 50_000` is answered `200` with 10,000
/// documents (ADR-019), and a search with `k: 2000` with 1,000 hits — so a
/// spec that carried `maximum: 10000` beside prose saying "clamped rather
/// than refused" had a client reject a request the server accepts, and the
/// two halves of one field contradicted each other. The clamp belongs in the
/// description; the keyword is for a bound the server answers `400`.
///
/// The rule reads the prose the way a client author would: on any property
/// or parameter whose description says "clamp", `maximum` is forbidden
/// outright, and `minimum` is forbidden when its value is a number the clamp
/// sentence names — because a bound the prose says is clamped is the clamp
/// restated as a refusal. A `minimum: 0` on an unsigned integer stays, as
/// does the `minimum: 1` on `sample`, whose `0` really is refused: those are
/// what the server does, and the prose beside them says so.
#[test]
fn no_clamped_bound_is_declared_as_a_validation_keyword() {
    let mut offending = Vec::new();
    find_clamped_bounds(spec(), "".to_string(), &mut offending);
    assert!(
        offending.is_empty(),
        "these bounds are clamped by the server but declared as validation keywords, so a \
         generated client refuses a request the server would answer: {offending:#?}"
    );
}

/// The numbers a description names in the same sentence as "clamp".
fn clamp_numbers(description: &str) -> BTreeSet<u64> {
    let lower = description.to_lowercase();
    let mut numbers = BTreeSet::new();
    for (at, _) in lower.match_indices("clamp") {
        let sentence = lower[at..].split('.').next().unwrap_or_default();
        let mut digits = String::new();
        for c in sentence.chars().chain(std::iter::once(' ')) {
            match c {
                '0'..='9' => digits.push(c),
                // `10,000` and `10_000` are one number, not two.
                ',' | '_' if !digits.is_empty() => {}
                _ => {
                    if let Ok(n) = digits.parse::<u64>() {
                        numbers.insert(n);
                    }
                    digits.clear();
                }
            }
        }
    }
    numbers
}

fn find_clamped_bounds(node: &Value, path: String, offending: &mut Vec<String>) {
    match node {
        Value::Object(map) => {
            if let Some(description) = map.get("description").and_then(Value::as_str)
                && description.to_lowercase().contains("clamp")
            {
                let named = clamp_numbers(description);
                // A property carries its bounds itself; a parameter carries
                // them on its `schema`, beside the description.
                let holders = [(map, path.clone()), (map, format!("{path}/schema"))];
                for (holder, at) in holders {
                    let holder = if at.ends_with("/schema") {
                        match holder.get("schema").and_then(Value::as_object) {
                            Some(schema) => schema,
                            None => continue,
                        }
                    } else {
                        holder
                    };
                    if let Some(max) = holder.get("maximum") {
                        offending.push(format!("{at}/maximum = {max}"));
                    }
                    if let Some(min) = holder.get("minimum").and_then(Value::as_u64)
                        && named.contains(&min)
                    {
                        offending.push(format!("{at}/minimum = {min}"));
                    }
                }
            }
            for (key, value) in map {
                find_clamped_bounds(value, format!("{path}/{key}"), offending);
            }
        }
        Value::Array(items) => {
            for (i, item) in items.iter().enumerate() {
                find_clamped_bounds(item, format!("{path}/{i}"), offending);
            }
        }
        _ => {}
    }
}

/// The clamps the specification states are the ones the server applies.
///
/// The bounds live in prose now, so this is what holds the prose to the
/// constants: the default and cap of `find`'s `limit` on both routes, and of a
/// search's `k`. A constant changed without the document is a failing test,
/// not a client that learns the new number from a short page.
#[test]
fn the_documented_clamps_are_the_ones_the_server_applies() {
    use kimmy_api::exec::{DEFAULT_LIMIT, MAX_LIMIT};
    use kimmy_api::vectors::{DEFAULT_K, MAX_K};

    let spec = spec();
    let limit = &spec["components"]["schemas"]["FindRequest"]["properties"]["limit"];
    assert_eq!(limit["default"], DEFAULT_LIMIT, "FindRequest.limit default");
    let description = limit["description"].as_str().expect("FindRequest.limit is described");
    assert!(
        description.contains(&format!("clamped to {}", with_thousands(MAX_LIMIT))),
        "FindRequest.limit must name the cap the server clamps to: {description}"
    );

    let listing = spec["paths"]["/v1/db/{db}/coll/{coll}/docs"]["get"]["parameters"]
        .as_array()
        .expect("listDocuments has parameters")
        .iter()
        .find(|p| p["name"] == "limit")
        .expect("listDocuments has a limit parameter");
    assert_eq!(listing["schema"]["default"], DEFAULT_LIMIT, "listDocuments limit default");
    let description = listing["description"].as_str().expect("the limit parameter is described");
    assert!(
        description.contains(&format!("clamped to {}", with_thousands(MAX_LIMIT))),
        "listDocuments?limit must name the cap the server clamps to: {description}"
    );

    let k = &spec["components"]["schemas"]["SearchRequest"]["properties"]["k"];
    assert_eq!(k["default"], DEFAULT_K, "SearchRequest.k default");
    let description = k["description"].as_str().expect("SearchRequest.k is described");
    assert!(
        description.contains(&format!("clamped to `[1, {MAX_K}]`")),
        "SearchRequest.k must name the range the server clamps to: {description}"
    );
}

/// Pin `SearchRequest.weights.{dense,lexical}` defaults in `docs/openapi.yaml`
/// to the server's constants (ADR-289).
#[test]
fn the_documented_hybrid_defaults_are_the_ones_the_server_applies() {
    use kimmy_api::vectors::{DEFAULT_DENSE_WEIGHT, DEFAULT_LEXICAL_WEIGHT};

    let spec = spec();
    let weights =
        &spec["components"]["schemas"]["SearchRequest"]["properties"]["weights"]["properties"];
    assert_eq!(
        weights["dense"]["default"].as_f64(),
        Some(DEFAULT_DENSE_WEIGHT),
        "SearchRequest.weights.dense default"
    );
    assert_eq!(
        weights["lexical"]["default"].as_f64(),
        Some(DEFAULT_LEXICAL_WEIGHT),
        "SearchRequest.weights.lexical default"
    );
}

/// `10000` as a document writes it: `10,000`.
fn with_thousands(n: usize) -> String {
    let digits = n.to_string();
    let mut out = String::new();
    for (i, c) in digits.chars().enumerate() {
        if i > 0 && (digits.len() - i).is_multiple_of(3) {
            out.push(',');
        }
        out.push(c);
    }
    out
}

/// Every `(method, path)` the specification gives a query parameter, at the
/// operation or at the path level.
fn operations_with_a_query_parameter() -> BTreeSet<(String, String)> {
    let spec = spec();
    let is_query = |parameters: &Value| {
        parameters
            .as_array()
            .is_some_and(|list| list.iter().any(|p| resolve(spec, p)["in"] == "query"))
    };
    let mut out = BTreeSet::new();
    for (template, item) in spec["paths"].as_object().expect("paths") {
        let path_level = is_query(&item["parameters"]);
        for (method, operation) in item.as_object().expect("path item") {
            if method == "parameters" {
                continue;
            }
            if path_level || is_query(&operation["parameters"]) {
                out.insert((method.to_uppercase(), template.clone()));
            }
        }
    }
    out
}

/// The routes the server opens to a query string are exactly the operations
/// the specification gives a query parameter (ADR-124).
///
/// `QUERY_STRING_ROUTES` only opens routes: one absent from it refuses every
/// query string, so a handler that gained a `QueryParams<T>` without an entry
/// is a route that refuses what it documents, and an entry without a
/// documented parameter is a route open to a query string nothing reads.
/// Both directions are held here, against the document a client reads
/// rather than against the handlers, because the document is the promise.
/// The entries are also held to be registered routes, so a typo in a
/// template cannot open nothing and pass.
#[test]
fn the_routes_that_read_a_query_string_are_the_ones_the_specification_gives_one() {
    // The catch-all spelling differs between the two vocabularies; see
    // `registered_operations`. No opened route carries one today, and the
    // rewrite is here so that one which does compares correctly.
    let opened: BTreeSet<(String, String)> = kimmy_api::routes::QUERY_STRING_ROUTES
        .iter()
        .map(|(method, template)| (method.to_string(), template.replace("{*", "{")))
        .collect();
    assert_eq!(
        opened.len(),
        kimmy_api::routes::QUERY_STRING_ROUTES.len(),
        "QUERY_STRING_ROUTES lists a route twice"
    );

    let documented = operations_with_a_query_parameter();
    let refused: Vec<_> = documented.difference(&opened).collect();
    let undocumented: Vec<_> = opened.difference(&documented).collect();
    assert!(
        refused.is_empty(),
        "docs/openapi.yaml gives these operations a query parameter, but the server refuses \
         every query string on them because QUERY_STRING_ROUTES does not open them: {refused:#?}"
    );
    assert!(
        undocumented.is_empty(),
        "QUERY_STRING_ROUTES opens these operations to a query string, but docs/openapi.yaml \
         documents no parameter on them: {undocumented:#?}"
    );

    let registered = registered_operations();
    let unregistered: Vec<_> = opened.difference(&registered).collect();
    assert!(
        unregistered.is_empty(),
        "QUERY_STRING_ROUTES names operations the router does not register: {unregistered:#?}"
    );
}

/// Every operation documents the `400` a query string can draw.
///
/// This used to hold only the operations that take a query parameter, for
/// the refusal `QueryParams<T>` makes of one the route does not define
/// (ADR-121). With the guard over the whole table, any query string on any
/// other REST route is the same `400` (ADR-124), so there is no longer an
/// operation on which a client can be promised never to meet one — the
/// health probes included, since a probe with a cache-busting parameter is
/// refused like everything else. The gap the older check closed was found
/// by review: one route's `400` was missed by a text search that matched a
/// longer operation name.
#[test]
fn every_operation_documents_the_400_a_query_string_draws() {
    let spec = spec();
    let mut missing = Vec::new();
    for (template, item) in spec["paths"].as_object().expect("paths") {
        for (method, operation) in item.as_object().expect("path item") {
            if method == "parameters" {
                continue;
            }
            if operation["responses"].get("400").is_none() {
                missing.push(format!("{} {template}", method.to_uppercase()));
            }
        }
    }
    assert!(
        missing.is_empty(),
        "these operations do not document the 400 a query string is refused with, and every \
         REST route refuses one it does not read (ADR-124): {missing:#?}"
    );
}

/// The component schemas some response reaches, transitively.
fn response_schemas(spec: &Value) -> BTreeSet<String> {
    let mut reachable = BTreeSet::new();
    collect_refs(&spec["paths"], false, &mut reachable);
    collect_refs(&spec["components"]["responses"], true, &mut reachable);
    loop {
        let before = reachable.len();
        for name in reachable.clone() {
            collect_refs(&spec["components"]["schemas"][&name], true, &mut reachable);
        }
        if reachable.len() == before {
            return reachable;
        }
    }
}

/// Collect the component schemas referenced under a `responses` key, or
/// anywhere when `under_response` is already set.
fn collect_refs(node: &Value, under_response: bool, refs: &mut BTreeSet<String>) {
    match node {
        Value::Object(map) => {
            if under_response
                && let Some(reference) = map.get("$ref").and_then(Value::as_str)
                && let Some(name) = reference.strip_prefix("#/components/schemas/")
            {
                refs.insert(name.to_string());
            }
            for (key, value) in map {
                collect_refs(value, under_response || key == "responses", refs);
            }
        }
        Value::Array(items) => {
            for item in items {
                collect_refs(item, under_response, refs);
            }
        }
        _ => {}
    }
}

fn find_closed_schemas(node: &Value, path: String, closed: &mut Vec<String>) {
    match node {
        Value::Object(map) => {
            if map.get("additionalProperties") == Some(&Value::Bool(false)) {
                closed.push(path.clone());
            }
            for (key, value) in map {
                // Request bodies are strict by rule (ADR-121), so a typo is an
                // error rather than a silent no-op. It is *responses* that
                // must stay open.
                if key == "requestBody" {
                    continue;
                }
                find_closed_schemas(value, format!("{path}/{key}"), closed);
            }
        }
        Value::Array(items) => {
            for (i, item) in items.iter().enumerate() {
                find_closed_schemas(item, format!("{path}/{i}"), closed);
            }
        }
        _ => {}
    }
}

/// The capabilities a node advertises are the ones the specification names.
///
/// Same mechanism as the error codes, for the same reason: the set is public
/// surface and a hand-kept list drifts. A node cannot advertise a capability
/// the document does not define, and a feature added without naming it here is
/// a visible omission.
#[test]
fn the_capability_set_is_the_documented_one() {
    use kimmy_api::version::Capability;

    let documented: BTreeSet<String> = spec()["components"]["schemas"]["Capability"]["enum"]
        .as_array()
        .expect("Capability is an enum")
        .iter()
        .map(|v| v.as_str().expect("a capability is a string").to_string())
        .collect();
    let known: BTreeSet<String> = Capability::ALL.iter().map(|c| c.as_str().to_string()).collect();

    assert_eq!(known.len(), Capability::ALL.len(), "two capabilities share a name");
    assert_eq!(known, documented, "the server's capabilities and the specification's disagree");

    // Every capability is also explained, not just listed. A bare name tells a
    // client nothing about what it may then do.
    let table = spec()["components"]["schemas"]["Capability"]["description"]
        .as_str()
        .expect("the Capability schema explains its values");
    for capability in Capability::ALL {
        assert!(
            table.contains(&format!("| `{}` |", capability.as_str())),
            "{} is advertised with no explanation of what it means",
            capability.as_str()
        );
    }
}

/// The example under "Version and capabilities" in `docs/http-api.md` is the
/// list the server emits, in the order it emits it.
///
/// The reference says that example is complete and ordered, and that a test
/// holds it to the enum. This is that test. The list is read out of the
/// section's first JSON block rather than searched for name by name, so a
/// stale entry, a missing one or a reordering all fail — `conditional-writes`,
/// `token-refresh` and `topology` were absent from the example for several
/// releases while the specification's enum, which has its own test, was
/// complete.
#[test]
fn the_capability_example_in_the_http_reference_is_the_list_the_server_emits() {
    use kimmy_api::version::Capability;

    const REFERENCE: &str = include_str!("../../../docs/http-api.md");

    let section = REFERENCE
        .split_once("## Version and capabilities")
        .expect("http-api.md has a Version and capabilities section")
        .1;
    let json_block = section
        .split_once("```json")
        .expect("the section opens with a JSON example")
        .1
        .split_once("```")
        .expect("the JSON example is closed")
        .0;
    let list = json_block
        .split_once("\"capabilities\":")
        .expect("the example carries a capabilities list")
        .1
        .split_once('[')
        .expect("the list opens")
        .1
        .split_once(']')
        .expect("the list closes")
        .0;
    let documented: Vec<&str> = list
        .split(',')
        .map(|entry| entry.trim().trim_matches('"'))
        .filter(|entry| !entry.is_empty())
        .collect();

    let emitted: Vec<&str> = Capability::ALL.iter().map(|c| c.as_str()).collect();
    assert_eq!(
        documented, emitted,
        "the capability example in docs/http-api.md is not the list the server emits, in order"
    );
}

// ---------------------------------------------------------------------------
// Schema validation
// ---------------------------------------------------------------------------

/// Follow a local `$ref`, once. Everything in this document refers to itself.
/// The schema says `format: uuid`, and the validator treats `format` as an
/// annotation only, so the value is parsed here.
fn assert_is_node_id(node: &Value) {
    let text = node.as_str().unwrap_or_else(|| panic!("a node id is a string: {node}"));
    let id = uuid::Uuid::parse_str(text).unwrap_or_else(|e| panic!("{text} is not a uuid: {e}"));
    assert_eq!(id.hyphenated().to_string(), text, "hyphenated, as the schema documents");
}

fn resolve<'a>(root: &'a Value, node: &'a Value) -> &'a Value {
    let Some(reference) = node.get("$ref").and_then(Value::as_str) else {
        return node;
    };
    let pointer = reference.strip_prefix('#').expect("only local references are used");
    root.pointer(pointer).unwrap_or_else(|| panic!("dangling reference {reference}"))
}

/// Validate a response body against the schema the spec declares for it.
///
/// An undocumented status is a failure rather than a skip: the server produced
/// it, so the document is incomplete.
fn validate_response(method: &str, template: &str, status: u16, body: &Value) {
    let spec = spec();
    let operation = &spec["paths"][template][method.to_lowercase()];
    assert!(
        !operation.is_null(),
        "docs/openapi.yaml documents no {method} for {template}, but the router answers it"
    );

    let response = &operation["responses"][status.to_string()];
    assert!(
        !response.is_null(),
        "docs/openapi.yaml documents no {status} for {method} {template}, but the server \
         returned one: {body}"
    );
    let response = resolve(spec, response);

    let schema = &response["content"]["application/json"]["schema"];
    if schema.is_null() {
        // A documented response with no JSON body — a 101 upgrade, or a
        // non-JSON payload checked by its own assertion at the call site.
        return;
    }

    // The validator is handed a document that carries the spec's `components`
    // alongside the schema, so `#/components/schemas/...` resolves.
    let root = json!({ "allOf": [schema], "components": spec["components"] });
    let validator = jsonschema::validator_for(&root)
        .unwrap_or_else(|e| panic!("the schema for {method} {template} {status} is invalid: {e}"));

    let errors: Vec<String> = validator.iter_errors(body).map(|e| format!("  {e}")).collect();
    assert!(
        errors.is_empty(),
        "the {status} response to {method} {template} does not match its schema:\n{}\n\nbody: {}",
        errors.join("\n"),
        serde_json::to_string_pretty(body).unwrap_or_default()
    );
}

// ---------------------------------------------------------------------------
// A server, and a client that can see the raw response
// ---------------------------------------------------------------------------

struct Res {
    status: u16,
    head: String,
    raw: Vec<u8>,
}

impl Res {
    fn json(&self) -> Value {
        let text = String::from_utf8_lossy(&self.raw);
        serde_json::from_str(text.trim()).unwrap_or(Value::Null)
    }

    fn header(&self, name: &str) -> Option<String> {
        let want = name.to_ascii_lowercase();
        self.head.lines().find_map(|line| {
            let (key, value) = line.split_once(':')?;
            (key.trim().to_ascii_lowercase() == want).then(|| value.trim().to_string())
        })
    }
}

/// A tiny HTTP client.
///
/// Hand-rolled for the same reason `tests/api.rs` and `tests/webhooks.rs` each
/// have one: it needs to do something a client library makes awkward — here,
/// keep the raw bytes and the raw head, because `/metrics` is text and
/// `/v1/admin/backup` is binary and both are part of the contract.
struct Server {
    base: String,
    /// The server's own state, for the one setting a request cannot reach:
    /// the local login mode, which is fixed at startup.
    state: kimmy_api::SharedState,
    _dir: tempfile::TempDir,
}

impl Server {
    async fn start() -> Self {
        Self::build(kimmy_api::RateLimits::disabled()).await
    }

    async fn start_rate_limited(burst: u32) -> Self {
        let limits = kimmy_api::RateLimits {
            login_ip: kimmy_api::Limiter::new(
                kimmy_api::RateLimit::new(burst, std::time::Duration::from_secs(60)),
                1024,
            ),
            ..kimmy_api::RateLimits::disabled()
        };
        Self::build(limits).await
    }

    async fn build(limits: kimmy_api::RateLimits) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let engine = Arc::new(Engine::open(&dir.path().join("kimmy.redb")).unwrap());

        let users = kimmy_auth::UserStore::open(&engine).unwrap();
        users.bootstrap_root(&engine, "root", ROOT_PASSWORD).unwrap();

        let tokens = TokenIssuer::new(SECRET, 3600).unwrap();
        // Loopback is allowed out, so the documented webhook registration can
        // be exercised against an address that exists.
        let state = kimmy_api::state_with_egress(
            Arc::clone(&engine),
            tokens,
            false,
            limits,
            kimmy_api::egress::EgressPolicy::new(
                kimmy_api::egress::WEBHOOKS,
                vec!["127.0.0.1".into()],
            ),
        )
        .unwrap();
        let app = kimmy_api::router_with_limits(Arc::clone(&state), None, unhurried());

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let _ = axum::serve(listener, app.into_make_service_with_connect_info::<SocketAddr>())
                .await;
        });

        Self { base: format!("http://{addr}"), state, _dir: dir }
    }

    /// Drive one request through the router as though it arrived from `peer`.
    ///
    /// The socket above can only ever produce a loopback peer, which is the
    /// one case `auth.local.login = "loopback_only"` admits. To produce the
    /// documented 403 the request is handed to the router directly, carrying
    /// the same connect-info extension a listener would have attached.
    async fn request_from(
        &self,
        peer: &str,
        method: &str,
        path: &str,
        token: Option<&str>,
    ) -> (u16, Value) {
        use http_body_util::BodyExt as _;
        use tower::ServiceExt as _;

        let peer: SocketAddr = peer.parse().unwrap();
        let mut request = axum::http::Request::builder()
            .method(method)
            .uri(path)
            .header("content-type", "application/json");
        if let Some(token) = token {
            request = request.header("authorization", format!("Bearer {token}"));
        }
        let body = json!({ "user": "root", "password": ROOT_PASSWORD }).to_string();
        let mut request = request.body(axum::body::Body::from(body)).unwrap();
        request.extensions_mut().insert(axum::extract::ConnectInfo(peer));

        let response = kimmy_api::router_with_limits(Arc::clone(&self.state), None, unhurried())
            .oneshot(request)
            .await
            .expect("router");
        let status = response.status().as_u16();
        let bytes = response.into_body().collect().await.expect("body").to_bytes();
        (status, serde_json::from_slice(&bytes).unwrap_or(Value::Null))
    }

    async fn request(
        &self,
        method: &str,
        path: &str,
        token: Option<&str>,
        body: Option<&Value>,
    ) -> Res {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let host = self.base.strip_prefix("http://").expect("http url");
        let mut stream = tokio::net::TcpStream::connect(host).await.expect("connect");
        let payload = body.map(|b| b.to_string()).unwrap_or_default();

        let mut request = format!(
            "{method} {path} HTTP/1.1\r\nHost: {host}\r\nConnection: close\r\n\
             Content-Type: application/json\r\nContent-Length: {}\r\n",
            payload.len()
        );
        if let Some(token) = token {
            request.push_str(&format!("Authorization: Bearer {token}\r\n"));
        }
        request.push_str("\r\n");
        request.push_str(&payload);

        stream.write_all(request.as_bytes()).await.expect("write");
        let mut raw = Vec::new();
        stream.read_to_end(&mut raw).await.expect("read");

        split(raw)
    }

    /// A real WebSocket handshake.
    ///
    /// A plain `GET` would be refused by the upgrade extractor with the
    /// framework's own plain-text rejection, which proves nothing about the
    /// documented `101` and would quietly stand in for it.
    async fn handshake(&self, path: &str, token: &str) -> Res {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let host = self.base.strip_prefix("http://").expect("http url");
        let mut stream = tokio::net::TcpStream::connect(host).await.expect("connect");

        let request = format!(
            "GET {path} HTTP/1.1\r\nHost: {host}\r\nUpgrade: websocket\r\n\
             Connection: Upgrade\r\nSec-WebSocket-Version: 13\r\n\
             Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\
             Authorization: Bearer {token}\r\n\r\n"
        );
        stream.write_all(request.as_bytes()).await.expect("write");

        // An upgraded socket stays open, so read only as far as the head. A
        // read to end would wait for a change that is never coming.
        let mut raw = Vec::new();
        let mut byte = [0u8; 1];
        while !raw.ends_with(b"\r\n\r\n") {
            match stream.read(&mut byte).await {
                Ok(0) | Err(_) => break,
                Ok(_) => raw.push(byte[0]),
            }
        }

        split(raw)
    }
}

fn split(raw: Vec<u8>) -> Res {
    let terminator = raw.windows(4).position(|w| w == b"\r\n\r\n");
    let (head, body) = match terminator {
        Some(at) => (raw[..at].to_vec(), raw[at + 4..].to_vec()),
        None => (raw.clone(), Vec::new()),
    };
    let head = String::from_utf8_lossy(&head).into_owned();
    let status = head
        .lines()
        .next()
        .and_then(|line| line.split_whitespace().nth(1))
        .and_then(|s| s.parse().ok())
        .unwrap_or(0);
    Res { status, head, raw: body }
}

// ---------------------------------------------------------------------------
// Driving every documented operation
// ---------------------------------------------------------------------------

struct Conformance {
    server: Server,
    covered: BTreeSet<(String, String)>,
}

impl Conformance {
    async fn start() -> Self {
        Self { server: Server::start().await, covered: BTreeSet::new() }
    }

    /// Drive one operation, check the status, and validate the body against
    /// the schema the specification declares for it.
    async fn check(
        &mut self,
        method: &str,
        template: &str,
        path: &str,
        token: Option<&str>,
        body: Option<Value>,
        want: u16,
    ) -> Value {
        let res = self.server.request(method, path, token, body.as_ref()).await;
        let payload = res.json();
        assert_eq!(res.status, want, "{method} {path} answered {} — {payload}", res.status);

        validate_response(method, template, res.status, &payload);
        self.covered.insert((method.to_string(), template.to_string()));
        payload
    }

    async fn login(&mut self, user: &str, password: &str) -> String {
        let body = self
            .check(
                "POST",
                "/v1/auth/login",
                "/v1/auth/login",
                None,
                Some(json!({ "user": user, "password": password })),
                200,
            )
            .await;
        body["token"].as_str().expect("a token").to_string()
    }
}

#[tokio::test]
async fn every_documented_operation_answers_as_the_specification_says() {
    let mut c = Conformance::start().await;

    // -- health, and the routes that need no token ------------------------
    c.check("GET", "/healthz", "/healthz", None, None, 200).await;
    let ready = c.check("GET", "/readyz", "/readyz", None, None, 200).await;
    assert_is_node_id(&ready["node"]);

    let metrics = c.server.request("GET", "/metrics", None, None).await;
    assert_eq!(metrics.status, 200);
    assert!(
        metrics.header("content-type").is_some_and(|t| t.starts_with("text/plain")),
        "metrics must be Prometheus text, not JSON: {:?}",
        metrics.header("content-type")
    );
    assert!(String::from_utf8_lossy(&metrics.raw).contains("kimmy_up 1"));
    c.covered.insert(("GET".into(), "/metrics".into()));

    // This node federates with nobody, so both well-known paths answer the
    // documented 404 — which is the response worth driving here, because it is
    // what every non-federated deployment serves. The 200 shape needs a node
    // with an identity provider configured and is covered in `tests/api.rs`.
    c.check(
        "GET",
        "/.well-known/oauth-protected-resource",
        "/.well-known/oauth-protected-resource",
        None,
        None,
        404,
    )
    .await;
    c.check(
        "GET",
        "/.well-known/oauth-protected-resource/{resource_path}",
        "/.well-known/oauth-protected-resource/nodes/one",
        None,
        None,
        404,
    )
    .await;

    // Unauthenticated on purpose: a client negotiates before it holds a token.
    let advertised = c.check("GET", "/v1/version", "/v1/version", None, None, 200).await;
    assert_is_node_id(&advertised["node"]);
    assert_eq!(advertised["protocol"], kimmy_api::version::PROTOCOL);
    assert_eq!(advertised["version"], env!("CARGO_PKG_VERSION"));
    let served: Vec<&str> = advertised["capabilities"]
        .as_array()
        .expect("a list")
        .iter()
        .map(|c| c.as_str().unwrap())
        .collect();
    assert_eq!(
        served,
        kimmy_api::version::capabilities(),
        "the wire and the server's own list disagree"
    );
    // Both assertions around this one are satisfied by an *empty* list: the
    // comparison above comes from the same function that produced the wire
    // value, and "does not contain local-embeddings" is vacuous when nothing
    // is advertised. A mutation pass showed exactly that — `capabilities()`
    // could return `vec![]` and every check here still passed, which would
    // tell every client this node supports nothing at all. Since ADR-058 makes
    // capabilities the thing clients branch on instead of a version number,
    // that is the failure the whole mechanism exists to prevent.
    //
    // So the unconditional ones are named. `Capability::present` answers
    // `true` for everything except `LocalEmbeddings`, so every other
    // capability must appear in any build.
    let always: Vec<&str> = kimmy_api::version::Capability::ALL
        .iter()
        .filter(|c| !matches!(c, kimmy_api::version::Capability::LocalEmbeddings))
        .map(|c| c.as_str())
        .collect();
    assert!(!always.is_empty(), "the fixture itself must not be vacuous");
    for capability in &always {
        assert!(
            served.contains(capability),
            "every build has {capability}, so a node that does not advertise it is broken; \
             served {served:?}"
        );
    }
    // The default build has no in-process embedding, so it must not advertise
    // it: this is the capability that proves the list is answered rather than
    // asserted. A build with `local-embeddings`, which `--all-features` makes,
    // must advertise it.
    assert_eq!(
        served.contains(&"local-embeddings"),
        kimmy_vector::local_embeddings_available(),
        "local-embeddings is advertised exactly when this build has it; served {served:?}"
    );

    // -- auth --------------------------------------------------------------
    let root = c.login("root", ROOT_PASSWORD).await;
    let refreshed =
        c.check("POST", "/v1/auth/refresh", "/v1/auth/refresh", Some(&root), None, 200).await;
    assert_eq!(refreshed["user"], "root");
    assert!(refreshed["expiresIn"].as_u64().is_some_and(|s| s > 0));
    // The fresh token works, which is the only claim that matters about it.
    let root = refreshed["token"].as_str().expect("a token").to_string();
    c.check("GET", "/v1/auth/whoami", "/v1/auth/whoami", Some(&root), None, 200).await;

    // Always at least this node, marked `self` — `Members` holds peers only,
    // so a list derived from it alone would omit the node that just answered.
    let topology = c.check("GET", "/v1/topology", "/v1/topology", Some(&root), None, 200).await;
    assert_eq!(topology["count"], 1);
    assert_eq!(topology["nodes"][0]["self"], true);
    assert_eq!(topology["nodes"][0]["status"], "live");
    assert_is_node_id(&topology["nodes"][0]["node"]);

    // -- users -------------------------------------------------------------
    let clerk_grants = json!([{ "db": "shop", "collection": "*", "actions": ["read"] }]);
    c.check(
        "POST",
        "/v1/users",
        "/v1/users",
        Some(&root),
        Some(json!({ "user": "clerk", "password": "clerk-password", "grants": clerk_grants })),
        201,
    )
    .await;
    c.check("GET", "/v1/users", "/v1/users", Some(&root), None, 200).await;
    c.check("GET", "/v1/users/{name}", "/v1/users/clerk", Some(&root), None, 200).await;
    c.check(
        "POST",
        "/v1/users/{name}/password",
        "/v1/users/clerk/password",
        Some(&root),
        Some(json!({ "password": "another-password" })),
        200,
    )
    .await;
    c.check(
        "POST",
        "/v1/users/{name}/grants",
        "/v1/users/clerk/grants",
        Some(&root),
        Some(json!({ "grants": clerk_grants })),
        200,
    )
    .await;
    // Disable is driven twice — off, then on again — so the documented
    // operation is exercised without leaving the account disabled for the
    // checks that log `clerk` in further down.
    c.check(
        "POST",
        "/v1/users/{name}/disabled",
        "/v1/users/clerk/disabled",
        Some(&root),
        Some(json!({ "disabled": true })),
        200,
    )
    .await;
    c.check(
        "POST",
        "/v1/users/{name}/disabled",
        "/v1/users/clerk/disabled",
        Some(&root),
        Some(json!({ "disabled": false })),
        200,
    )
    .await;

    // -- roles -------------------------------------------------------------
    c.check(
        "POST",
        "/v1/roles",
        "/v1/roles",
        Some(&root),
        Some(json!({
            "name": "reader",
            "grants": [{ "db": "shop", "collection": "orders*", "actions": ["read"] }],
        })),
        201,
    )
    .await;
    c.check("GET", "/v1/roles", "/v1/roles", Some(&root), None, 200).await;
    c.check("GET", "/v1/roles/{name}", "/v1/roles/reader", Some(&root), None, 200).await;
    c.check(
        "POST",
        "/v1/users/{name}/roles",
        "/v1/users/clerk/roles",
        Some(&root),
        Some(json!({ "roles": ["reader"] })),
        200,
    )
    .await;
    // The holder is reported, which is what makes the revocation observable to
    // the caller rather than only to whoever reads the log.
    let narrowed = c
        .check(
            "POST",
            "/v1/roles/{name}/grants",
            "/v1/roles/reader/grants",
            Some(&root),
            Some(json!({ "grants": [] })),
            200,
        )
        .await;
    assert_eq!(narrowed["invalidated"], 1, "the holder's tokens are revoked: {narrowed}");

    // -- databases and collections ----------------------------------------
    c.check(
        "POST",
        "/v1/db/{db}/collections",
        "/v1/db/shop/collections",
        Some(&root),
        Some(json!({ "name": "orders" })),
        200,
    )
    .await;
    c.check("GET", "/v1/databases", "/v1/databases", Some(&root), None, 200).await;
    c.check("GET", "/v1/db/{db}/collections", "/v1/db/shop/collections", Some(&root), None, 200)
        .await;

    // -- documents ---------------------------------------------------------
    let docs = "/v1/db/shop/coll/orders/docs";
    let docs_t = "/v1/db/{db}/coll/{coll}/docs";
    c.check(
        "POST",
        docs_t,
        docs,
        Some(&root),
        Some(json!({ "_id": "a", "sku": "widget", "qty": 2, "note": "a small blue widget" })),
        200,
    )
    .await;
    c.check(
        "POST",
        "/v1/db/{db}/coll/{coll}/bulk",
        "/v1/db/shop/coll/orders/bulk",
        Some(&root),
        Some(json!([
            { "_id": "b", "sku": "sprocket", "qty": 1, "note": "a large red sprocket" },
            { "_id": "c", "sku": "gasket", "qty": 5, "note": "a gasket, sold in packs" },
        ])),
        200,
    )
    .await;
    c.check("GET", docs_t, &format!("{docs}?limit=2"), Some(&root), None, 200).await;

    let page = c
        .check(
            "POST",
            "/v1/db/{db}/coll/{coll}/find",
            "/v1/db/shop/coll/orders/find",
            Some(&root),
            Some(json!({ "filter": { "qty": { "$gte": 1 } }, "limit": 2, "explain": true })),
            200,
        )
        .await;
    assert_eq!(page["count"], 2);
    assert!(page["nextCursor"].is_string(), "a full page offers a cursor: {page}");

    // The `idLookup` strategy, driven rather than only declared. M10 task 11's
    // lesson was that a documented *outcome* no test produces is where the
    // next false sentence hides — the specification claimed idempotent
    // collection creation for four tasks because nothing ever created one
    // twice. A strategy name in the enum that no request returns is the same
    // shape of claim.
    // A real `_id` from the page just read, in whatever Extended JSON shape it
    // has, rather than a guessed literal — the filter round-trips the value the
    // server itself just sent.
    let existing_id = page["documents"][0]["_id"].clone();
    let by_id = c
        .check(
            "POST",
            "/v1/db/{db}/coll/{coll}/find",
            "/v1/db/shop/coll/orders/find",
            Some(&root),
            Some(json!({ "filter": { "_id": existing_id }, "explain": true })),
            200,
        )
        .await;
    assert_eq!(by_id["explain"]["strategy"], "idLookup", "{by_id}");
    assert_eq!(by_id["explain"]["index"], Value::Null, "the primary key is not an index");
    assert_eq!(by_id["explain"]["documentsExamined"], 1, "one read, not a scan: {by_id}");
    assert_eq!(by_id["count"], 1, "{by_id}");

    c.check(
        "POST",
        "/v1/db/{db}/coll/{coll}/count",
        "/v1/db/shop/coll/orders/count",
        Some(&root),
        Some(json!({ "filter": {}, "explain": true })),
        200,
    )
    .await;
    c.check(
        "POST",
        "/v1/db/{db}/coll/{coll}/aggregate",
        "/v1/db/shop/coll/orders/aggregate",
        Some(&root),
        Some(json!({ "pipeline": [{ "$group": { "_id": "$sku", "total": { "$sum": "$qty" } } }] })),
        200,
    )
    .await;
    // The plan, validated against `PipelineExplain`: no documents, nothing measured.
    let plan = c
        .check(
            "POST",
            "/v1/db/{db}/coll/{coll}/aggregate",
            "/v1/db/shop/coll/orders/aggregate",
            Some(&root),
            Some(json!({
                "pipeline": [
                    { "$match": { "sku": "a" } },
                    { "$lookup": { "from": "orders", "localField": "sku", "foreignField": "sku", "as": "j" } },
                    { "$group": { "_id": "$sku", "total": { "$sum": "$qty" } } },
                ],
                "explain": true,
            })),
            200,
        )
        .await;
    assert_eq!(plan["explain"]["executed"], false);
    assert!(plan.get("documents").is_none());
    // A run ending in `$merge`: its counts under `merge`, validated against the
    // aggregate answer, and no documents.
    let merged = c
        .check(
            "POST",
            "/v1/db/{db}/coll/{coll}/aggregate",
            "/v1/db/shop/coll/orders/aggregate",
            Some(&root),
            Some(json!({ "pipeline": [
                { "$group": { "_id": "$sku", "total": { "$sum": "$qty" } } },
                { "$merge": { "into": "sku_totals" } },
            ] })),
            200,
        )
        .await;
    assert_eq!(merged["count"], 0, "{merged}");
    assert_eq!(merged["merge"]["matched"], 0, "{merged}");
    assert!(merged["merge"]["inserted"].as_u64().unwrap_or(0) > 0, "{merged}");
    // A database pipeline: its source is the `$documents` that begins it.
    let literal = c
        .check(
            "POST",
            "/v1/db/{db}/aggregate",
            "/v1/db/shop/aggregate",
            Some(&root),
            Some(json!({ "pipeline": [
                { "$documents": [{ "sku": "a" }, { "sku": "z" }] },
                { "$lookup": { "from": "orders", "localField": "sku", "foreignField": "sku", "as": "j" } },
            ] })),
            200,
        )
        .await;
    assert_eq!(literal["count"], 2, "{literal}");
    let plan = c
        .check(
            "POST",
            "/v1/db/{db}/aggregate",
            "/v1/db/shop/aggregate",
            Some(&root),
            Some(json!({ "pipeline": [{ "$documents": [{ "sku": "a" }] }], "explain": true })),
            200,
        )
        .await;
    assert!(plan.get("documents").is_none(), "{plan}");
    c.check(
        "POST",
        "/v1/db/{db}/coll/{coll}/update",
        "/v1/db/shop/coll/orders/update",
        Some(&root),
        Some(json!({ "filter": {}, "update": { "$set": { "channel": "web" } }, "multi": true,
                     "explain": true })),
        200,
    )
    .await;

    let modified = c
        .check(
            "POST",
            "/v1/db/{db}/coll/{coll}/find_and_modify",
            "/v1/db/shop/coll/orders/find_and_modify",
            Some(&root),
            Some(json!({ "filter": { "_id": "a" }, "update": { "$set": { "status": "packed" } },
                         "returnDocument": "after" })),
            200,
        )
        .await;
    assert_eq!(modified["document"]["status"], "packed");
    assert_eq!(modified["modified"], 1, "{modified}");

    // The same update again changes nothing, and `modified` says so on both
    // routes (ADR-208). Pinned here because the specification once stated
    // the opposite of what the server did, and nothing compared them.
    let unchanged = c
        .check(
            "POST",
            "/v1/db/{db}/coll/{coll}/find_and_modify",
            "/v1/db/shop/coll/orders/find_and_modify",
            Some(&root),
            Some(json!({ "filter": { "_id": "a" }, "update": { "$set": { "status": "packed" } } })),
            200,
        )
        .await;
    assert_eq!((&unchanged["matched"], &unchanged["modified"]), (&json!(1), &json!(0)));
    assert!(unchanged.get("stamp").is_none(), "{unchanged}");
    let unchanged = c
        .check(
            "POST",
            "/v1/db/{db}/coll/{coll}/update",
            "/v1/db/shop/coll/orders/update",
            Some(&root),
            Some(json!({ "filter": { "_id": "a" }, "update": { "$set": { "status": "packed" } } })),
            200,
        )
        .await;
    assert_eq!(unchanged, json!({ "matched": 1, "modified": 0, "commits": 0 }));

    // A pipeline update, an array body (ADR-265), on both routes, against the schema the
    // specification declares for the request and the answer.
    let piped = c
        .check(
            "POST",
            "/v1/db/{db}/coll/{coll}/update",
            "/v1/db/shop/coll/orders/update",
            Some(&root),
            Some(json!({ "filter": { "_id": "a" },
                         "update": [{ "$set": { "pnote": { "$concat": ["$status", "!"] } } }] })),
            200,
        )
        .await;
    assert_eq!((&piped["matched"], &piped["modified"]), (&json!(1), &json!(1)), "{piped}");
    let piped = c
        .check(
            "POST",
            "/v1/db/{db}/coll/{coll}/find_and_modify",
            "/v1/db/shop/coll/orders/find_and_modify",
            Some(&root),
            Some(json!({ "filter": { "_id": "a" }, "update": [{ "$unset": "pnote" }],
                         "returnDocument": "after" })),
            200,
        )
        .await;
    assert!(piped["document"].get("pnote").is_none(), "{piped}");
    assert_eq!(piped["document"]["status"], "packed");
    c.check(
        "POST",
        "/v1/db/{db}/coll/{coll}/update",
        "/v1/db/shop/coll/orders/update",
        Some(&root),
        Some(json!({ "filter": { "_id": "a" }, "update": [{ "$match": { "x": 1 } }] })),
        400,
    )
    .await;

    // `arrayFilters` on both write routes, driven rather than only declared
    // (ADR-104): the update's `$[line]` needs the filter the request carries.
    c.check(
        "POST",
        docs_t,
        docs,
        Some(&root),
        Some(json!({ "_id": "lines", "items": [ { "sku": "widget", "shipped": false },
                                                 { "sku": "gasket", "shipped": false } ] })),
        200,
    )
    .await;
    c.check(
        "POST",
        "/v1/db/{db}/coll/{coll}/update",
        "/v1/db/shop/coll/orders/update",
        Some(&root),
        Some(json!({ "filter": { "_id": "lines" },
                     "update": { "$set": { "items.$[line].shipped": true } },
                     "arrayFilters": [ { "line.sku": "gasket" } ] })),
        200,
    )
    .await;
    let modified = c
        .check(
            "POST",
            "/v1/db/{db}/coll/{coll}/find_and_modify",
            "/v1/db/shop/coll/orders/find_and_modify",
            Some(&root),
            Some(json!({ "filter": { "_id": "lines" },
                         "update": { "$set": { "items.$[line].shipped": true } },
                         "arrayFilters": [ { "line.sku": "widget" } ],
                         "returnDocument": "after" })),
            200,
        )
        .await;
    assert_eq!(modified["document"]["items"][0]["shipped"], true, "{modified}");
    assert_eq!(modified["document"]["items"][1]["shipped"], true, "{modified}");

    // The positional `$` (ADR-256), driven on both routes: the element the
    // filter matched, and a `400` when it matched none.
    let positional = c
        .check(
            "POST",
            "/v1/db/{db}/coll/{coll}/find_and_modify",
            "/v1/db/shop/coll/orders/find_and_modify",
            Some(&root),
            Some(json!({ "filter": { "_id": "lines", "items.sku": "gasket" },
                         "update": { "$set": { "items.$.note": "first" } },
                         "projection": { "items.$": 1 },
                         "returnDocument": "after" })),
            200,
        )
        .await;
    assert_eq!(positional["document"]["items"].as_array().map(Vec::len), Some(1), "{positional}");
    assert_eq!(positional["document"]["items"][0]["note"], "first", "{positional}");
    c.check(
        "POST",
        "/v1/db/{db}/coll/{coll}/update",
        "/v1/db/shop/coll/orders/update",
        Some(&root),
        Some(
            json!({ "filter": { "_id": "lines" }, "update": { "$set": { "items.$.note": "x" } } }),
        ),
        400,
    )
    .await;

    let by_id = "/v1/db/shop/coll/orders/docs/a";
    let by_id_t = "/v1/db/{db}/coll/{coll}/docs/{id}";
    c.check("GET", by_id_t, by_id, Some(&root), None, 200).await;
    c.check(
        "PUT",
        by_id_t,
        &format!("{by_id}?upsert=true"),
        Some(&root),
        Some(json!({ "sku": "widget", "qty": 3, "note": "a small blue widget" })),
        200,
    )
    .await;

    c.check(
        "GET",
        "/v1/db/{db}/coll/{coll}/violations",
        "/v1/db/shop/coll/orders/violations",
        Some(&root),
        None,
        200,
    )
    .await;
    c.check(
        "GET",
        "/v1/db/{db}/coll/{coll}/violations",
        "/v1/db/shop/coll/orders/violations?index=sku_1",
        Some(&root),
        None,
        200,
    )
    .await;

    // -- indexes -----------------------------------------------------------
    let index = c
        .check(
            "POST",
            "/v1/db/{db}/coll/{coll}/indexes",
            "/v1/db/shop/coll/orders/indexes",
            Some(&root),
            Some(json!({ "fields": [{ "path": "sku" }], "unique": true })),
            200,
        )
        .await;
    let index_name = index["name"].as_str().expect("an index name").to_string();
    let unkeyed = c
        .check(
            "GET",
            "/v1/db/{db}/coll/{coll}/indexes/{name}/unkeyed",
            &format!("/v1/db/shop/coll/orders/indexes/{index_name}/unkeyed?limit=1"),
            Some(&root),
            None,
            200,
        )
        .await;
    assert_eq!(unkeyed["unkeyed"], json!([]), "{unkeyed}");
    c.check(
        "GET",
        "/v1/db/{db}/coll/{coll}/indexes",
        "/v1/db/shop/coll/orders/indexes",
        Some(&root),
        None,
        200,
    )
    .await;

    // -- schema ------------------------------------------------------------
    c.check(
        "GET",
        "/v1/db/{db}/coll/{coll}/describe",
        "/v1/db/shop/coll/orders/describe?examples=true",
        Some(&root),
        None,
        200,
    )
    .await;

    // -- validators --------------------------------------------------------
    let validator = "/v1/db/shop/coll/orders/validator";
    let validator_t = "/v1/db/{db}/coll/{coll}/validator";
    let set = c
        .check(
            "PUT",
            validator_t,
            validator,
            Some(&root),
            Some(json!({
                "validator": { "$jsonSchema": { "required": ["colour"] } },
                "validationAction": "warn",
                "validationLevel": "moderate",
            })),
            200,
        )
        .await;
    assert_eq!(set["validationAction"], "warn", "{set}");
    let report = c
        .check(
            "GET",
            "/v1/db/{db}/coll/{coll}/validator/violations",
            "/v1/db/shop/coll/orders/validator/violations?limit=1",
            Some(&root),
            None,
            200,
        )
        .await;
    assert_eq!(report["validator"], true, "{report}");
    assert!(report["violations"].as_array().is_some_and(|v| v.len() == 1), "{report}");
    let removed = c.check("DELETE", validator_t, validator, Some(&root), None, 200).await;
    assert_eq!(removed["removed"], true, "{removed}");

    // -- vectors -----------------------------------------------------------
    let vector = "/v1/db/shop/coll/orders/vector";
    let vector_t = "/v1/db/{db}/coll/{coll}/vector";
    c.check(
        "POST",
        vector_t,
        vector,
        Some(&root),
        Some(json!({ "fields": ["note"], "provider": { "kind": "byo" }, "dim": 3 })),
        200,
    )
    .await;
    c.check("GET", vector_t, vector, Some(&root), None, 200).await;

    // -- summaries ---------------------------------------------------------
    let summary = "/v1/db/shop/coll/orders/summary";
    let summary_t = "/v1/db/{db}/coll/{coll}/summary";
    let summary_status = "/v1/db/shop/coll/orders/summary/status";
    let summary_status_t = "/v1/db/{db}/coll/{coll}/summary/status";
    c.check("GET", summary_t, summary, Some(&root), None, 200).await;
    c.check("GET", summary_status_t, summary_status, Some(&root), None, 200).await;
    c.check(
        "POST",
        summary_t,
        summary,
        Some(&root),
        Some(json!({
            "group_by": "customer",
            "provider": {
                "kind": "open_ai",
                "model": "gpt-4o-mini",
                "endpoint": "https://93.184.216.34/v1",
                "api_key_env": "OPENAI_API_KEY"
            }
        })),
        200,
    )
    .await;
    c.check("GET", summary_t, summary, Some(&root), None, 200).await;
    c.check("GET", summary_status_t, summary_status, Some(&root), None, 200).await;
    c.check("DELETE", summary_t, &format!("{summary}?drop_summaries=true"), Some(&root), None, 200)
        .await;

    let doc_vectors = "/v1/db/shop/coll/orders/docs/a/vectors";
    let doc_vectors_t = "/v1/db/{db}/coll/{coll}/docs/{id}/vectors";
    c.check(
        "PUT",
        doc_vectors_t,
        doc_vectors,
        Some(&root),
        Some(json!([{ "chunk": 0, "vector": [1.0, 0.0, 0.0], "text": "a small blue widget" }])),
        200,
    )
    .await;
    c.check("GET", doc_vectors_t, doc_vectors, Some(&root), None, 200).await;

    let vectors_bulk = "/v1/db/shop/coll/orders/vectors/bulk";
    let vectors_bulk_t = "/v1/db/{db}/coll/{coll}/vectors/bulk";
    let bulk_res = c
        .check(
            "POST",
            vectors_bulk_t,
            vectors_bulk,
            Some(&root),
            Some(json!([
                {
                    "_id": "a",
                    "chunks": [{ "chunk": 0, "vector": [1.0, 0.0, 0.0], "text": "a small blue widget" }]
                }
            ])),
            200,
        )
        .await;
    assert_eq!(bulk_res["documents"], 1, "expected 1 document stored: {bulk_res}");
    assert_eq!(bulk_res["stored"], 1, "expected 1 chunk stored: {bulk_res}");
    c.check(
        "POST",
        vectors_bulk_t,
        vectors_bulk,
        Some(&root),
        Some(json!([
            { "_id": "a", "chunks": [{ "chunk": 0, "vector": [1.0, 0.0, 0.0] }] },
            { "_id": "a", "chunks": [{ "chunk": 0, "vector": [1.0, 0.0, 0.0] }] }
        ])),
        400,
    )
    .await;

    let hits = c
        .check(
            "POST",
            "/v1/db/{db}/coll/{coll}/vector_search",
            "/v1/db/shop/coll/orders/vector_search",
            Some(&root),
            Some(json!({ "vector": [1.0, 0.0, 0.0], "k": 3 })),
            200,
        )
        .await;
    assert_eq!(hits["count"], 1, "the one stored chunk should be found: {hits}");
    c.check(
        "POST",
        "/v1/db/{db}/coll/{coll}/hybrid_search",
        "/v1/db/shop/coll/orders/hybrid_search",
        Some(&root),
        Some(json!({ "query": "blue widget", "vector": [1.0, 0.0, 0.0], "k": 3 })),
        200,
    )
    .await;
    // The fusion controls (ADR-094) are part of the documented request, and a
    // meaningless one is the documented 400.
    c.check(
        "POST",
        "/v1/db/{db}/coll/{coll}/hybrid_search",
        "/v1/db/shop/coll/orders/hybrid_search",
        Some(&root),
        Some(json!({
            "query": "blue widget", "vector": [1.0, 0.0, 0.0], "k": 3,
            "weights": { "dense": 0.7, "lexical": 0.3 }, "min_overlap": 2,
        })),
        200,
    )
    .await;
    let refused = c
        .check(
            "POST",
            "/v1/db/{db}/coll/{coll}/hybrid_search",
            "/v1/db/shop/coll/orders/hybrid_search",
            Some(&root),
            Some(json!({ "query": "blue widget", "vector": [1.0, 0.0, 0.0], "min_overlap": 0 })),
            400,
        )
        .await;
    assert_eq!(refused["error"], "bad_request");

    // -- webhooks ----------------------------------------------------------
    let hooks = "/v1/db/shop/coll/orders/webhooks";
    let hooks_t = "/v1/db/{db}/coll/{coll}/webhooks";
    let registered = c
        .check(
            "POST",
            hooks_t,
            hooks,
            Some(&root),
            Some(json!({ "url": "http://127.0.0.1:9/hook", "operations": ["insert", "delete"] })),
            200,
        )
        .await;
    let hook_id = registered["id"].as_str().expect("a subscription id").to_string();
    let updated_hook = c
        .check(
            "PATCH",
            "/v1/db/{db}/coll/{coll}/webhooks/{id}",
            &format!("{hooks}/{hook_id}"),
            Some(&root),
            Some(json!({
                "filter": { "status": "paid" },
                "maxAttempts": 3,
                "deadLetterCollection": "orders_dlq"
            })),
            200,
        )
        .await;
    assert_eq!(updated_hook["filter"], json!({ "status": "paid" }));
    assert_eq!(updated_hook["maxAttempts"], json!(3));
    assert_eq!(updated_hook["deadLetterCollection"], json!("orders_dlq"));
    let listing = c.check("GET", hooks_t, hooks, Some(&root), None, 200).await;
    // A response schema is open (above), so a listed field the spec never declared passes the
    // validation; this says every one is declared.
    let declared = &spec()["components"]["schemas"]["Webhook"]["properties"];
    let listed = listing["webhooks"].as_array().cloned().unwrap_or_default();
    let undeclared: Vec<String> = listed
        .iter()
        .filter_map(Value::as_object)
        .flat_map(|hook| hook.keys().filter(|key| declared.get(key.as_str()).is_none()).cloned())
        .collect();
    assert!(
        !listed.is_empty() && undeclared.is_empty(),
        "CLAIM: the listing holds the subscription, and every key of it is a declared property of \
         `Webhook`; undeclared: {undeclared:?}; listed: {listing}"
    );

    // -- durable cursors ---------------------------------------------------
    let cursor_token = kimmy_core::ResumeToken::issued(
        kimmy_core::Stamp::new(
            kimmy_core::Hlc::new(kimmy_storage::physical_now_ms(), 0),
            c.server.state.engine.node_id(),
            c.server.state.engine.origin().epoch,
        ),
        c.server.state.engine.origin(),
        c.server.state.engine.version_vector().unwrap(),
    )
    .encode();
    let put_cursor = c
        .check(
            "PUT",
            "/v1/db/{db}/coll/{coll}/cursors/{name}",
            "/v1/db/shop/coll/orders/cursors/orders-worker",
            Some(&root),
            Some(json!({ "resumeToken": cursor_token })),
            200,
        )
        .await;
    assert_eq!(put_cursor["name"], "orders-worker");
    assert_eq!(put_cursor["advanced"], true);

    let got_cursor = c
        .check(
            "GET",
            "/v1/db/{db}/coll/{coll}/cursors/{name}",
            "/v1/db/shop/coll/orders/cursors/orders-worker",
            Some(&root),
            None,
            200,
        )
        .await;
    assert_eq!(got_cursor["name"], "orders-worker");

    let listed_cursors = c
        .check(
            "GET",
            "/v1/db/{db}/coll/{coll}/cursors",
            "/v1/db/shop/coll/orders/cursors",
            Some(&root),
            None,
            200,
        )
        .await;
    assert_eq!(listed_cursors["count"], 1);

    let deleted_cursor = c
        .check(
            "DELETE",
            "/v1/db/{db}/coll/{coll}/cursors/{name}",
            "/v1/db/shop/coll/orders/cursors/orders-worker",
            Some(&root),
            None,
            200,
        )
        .await;
    assert_eq!(deleted_cursor["deleted"], true);

    // -- change streams ----------------------------------------------------
    let upgraded = c.server.handshake("/v1/db/shop/coll/orders/watch", &root).await;
    assert_eq!(upgraded.status, 101, "the watch route must upgrade: {}", upgraded.head);
    validate_response("GET", "/v1/db/{db}/coll/{coll}/watch", 101, &Value::Null);
    c.covered.insert(("GET".into(), "/v1/db/{db}/coll/{coll}/watch".into()));

    let upgraded_db = c.server.handshake("/v1/db/shop/watch", &root).await;
    assert_eq!(
        upgraded_db.status, 101,
        "the database watch route must upgrade: {}",
        upgraded_db.head
    );
    validate_response("GET", "/v1/db/{db}/watch", 101, &Value::Null);
    c.covered.insert(("GET".into(), "/v1/db/{db}/watch".into()));

    let upgraded_cluster = c.server.handshake("/v1/watch", &root).await;
    assert_eq!(
        upgraded_cluster.status, 101,
        "the cluster watch route must upgrade: {}",
        upgraded_cluster.head
    );
    validate_response("GET", "/v1/watch", 101, &Value::Null);
    c.covered.insert(("GET".into(), "/v1/watch".into()));

    // -- backup ------------------------------------------------------------
    let backup = c.server.request("GET", "/v1/admin/backup", Some(&root), None).await;
    assert_eq!(backup.status, 200);
    assert_eq!(backup.header("content-type").as_deref(), Some("application/octet-stream"));
    assert!(
        backup.header("content-disposition").is_some_and(|d| d.starts_with("attachment;")),
        "a backup is served as an attachment"
    );
    assert!(!backup.raw.is_empty(), "a backup of a seeded node is not empty");
    c.covered.insert(("GET".into(), "/v1/admin/backup".into()));

    // -- teardown, which is also coverage of every remaining verb -----------
    c.check("DELETE", doc_vectors_t, doc_vectors, Some(&root), None, 200).await;
    c.check("DELETE", vector_t, &format!("{vector}?drop_vectors=true"), Some(&root), None, 200)
        .await;
    c.check(
        "DELETE",
        "/v1/db/{db}/coll/{coll}/webhooks/{id}",
        &format!("{hooks}/{hook_id}"),
        Some(&root),
        None,
        200,
    )
    .await;
    c.check(
        "DELETE",
        "/v1/db/{db}/coll/{coll}/indexes/{name}",
        &format!("/v1/db/shop/coll/orders/indexes/{index_name}"),
        Some(&root),
        None,
        200,
    )
    .await;
    c.check(
        "POST",
        "/v1/db/{db}/coll/{coll}/delete",
        "/v1/db/shop/coll/orders/delete",
        Some(&root),
        Some(json!({ "filter": { "_id": "c" } })),
        200,
    )
    .await;
    c.check("DELETE", by_id_t, "/v1/db/shop/coll/orders/docs/b", Some(&root), None, 200).await;
    // Deleted while `clerk` still holds it, so the revocation is exercised
    // rather than trivially zero — and `clerk` keeps the dangling name.
    let dropped =
        c.check("DELETE", "/v1/roles/{name}", "/v1/roles/reader", Some(&root), None, 200).await;
    assert_eq!(dropped["invalidated"], 1, "the holder's tokens are revoked: {dropped}");
    c.check("DELETE", "/v1/users/{name}", "/v1/users/clerk", Some(&root), None, 200).await;
    c.check("DELETE", "/v1/db/{db}/coll/{coll}", "/v1/db/shop/coll/orders", Some(&root), None, 200)
        .await;
    c.check("DELETE", "/v1/db/{db}", "/v1/db/shop", Some(&root), None, 200).await;

    // -- the gate ----------------------------------------------------------
    let documented = documented_operations();
    let missed: Vec<_> = documented.difference(&c.covered).collect();
    assert!(
        missed.is_empty(),
        "docs/openapi.yaml documents these operations and nothing here drives them: {missed:#?}"
    );
}

/// The refusals, which are as much a contract as the successes.
///
/// A client branches on these, so a status or an envelope that changes here is
/// a breaking change whether or not anyone meant it to be.
/// `/v1/topology` reports what each node yields, as the answering node sees it
/// (ADR-213), and the answer matches its documented schema: `view` names the node
/// that answered; the answering node's own entry carries what its evaluator last
/// decided; a peer's carries what its last block said, `unknown` for a class the
/// block does not name and **no `classState` at all** for an older build's peer,
/// which is never a target.
#[tokio::test]
async fn topology_reports_what_each_node_yields_and_matches_its_schema() {
    use kimmy_cluster::yielding::driver::RealClock;
    use kimmy_cluster::yielding::{Config, Evaluator, Published};
    use kimmy_cluster::{ClassState, Facts, Members, PerClass, Yielding};

    let mut c = Conformance::start().await;
    let state = Arc::clone(&c.server.state);
    let me = state.engine.node_id();

    // This node's evaluator, in probation: every class stalled and yielded.
    let published = Arc::new(Published::default());
    let mut config = Config::new(me);
    config.probation = true;
    let (_, start) = Evaluator::start(config, std::time::Instant::now());
    let clock = Arc::new(RealClock::new());
    published.store_start(&start, 0);
    let cell = || {
        kimmy_storage::class_step::ClassCell::leak(Arc::new(
            kimmy_storage::class_step::MonotonicClock::new(),
        ))
    };
    state.metrics.set_yield_handle(Arc::new(kimmy_api::yielding::YieldHandle {
        published,
        cells: [cell(), cell(), cell(), cell()],
        clock,
        e: std::time::Duration::from_secs(5),
        enabled: true,
        probation: true,
    }));

    // Two live peers, both in the registry: one that sent a 0.44 block yielding
    // webhooks and naming two classes, and one that sent a block with no class
    // fields at all (a 0.43 build's).
    let (modern, older) = (kimmy_core::NodeId::generate(), kimmy_core::NodeId::generate());
    let members = Members::default();
    members.insert_for_test("127.0.0.1:7001".parse().unwrap(), modern);
    members.insert_for_test("127.0.0.1:7002".parse().unwrap(), older);
    members.record_peer_facts_for_test(
        modern,
        Facts {
            boot: vec![1; 16],
            spent_lives: Some(kimmy_cluster::Word::Undecided),
            yielding: Yielding { webhooks: true, ..Yielding::default() },
            class_state: Some(PerClass {
                ttl: ClassState::Ok,
                webhooks: ClassState::Stalled,
                embeddings: ClassState::Unknown,
                summaries: ClassState::Unknown,
            }),
            ..Facts::default()
        },
        std::time::Duration::ZERO,
    );
    members.record_peer_facts_for_test(
        older,
        Facts { boot: vec![2; 16], ..Facts::default() },
        std::time::Duration::ZERO,
    );
    // The seeds are not known, so there may be one more.
    members.begin_spent_lives_for_test(&state.engine);
    state.set_members(members);
    let registry = state
        .engine
        .create_system_collection(
            kimmy_api::topology::NODES_DB,
            kimmy_api::topology::NODES_COLLECTION,
        )
        .unwrap_or_else(|_| {
            state
                .engine
                .get_collection(
                    kimmy_api::topology::NODES_DB,
                    kimmy_api::topology::NODES_COLLECTION,
                )
                .unwrap()
        });
    for node in [modern, older] {
        state
            .engine
            .insert(
                &registry,
                bson::doc! { "_id": node.to_string(), "endpoint": "http://127.0.0.1:1", "version": "0.44.0" },
            )
            .unwrap();
    }

    let root = c.login("root", ROOT_PASSWORD).await;
    let topology = c.check("GET", "/v1/topology", "/v1/topology", Some(&root), None, 200).await;
    assert_eq!(topology["view"], me.to_string(), "whose eyes these are");
    let entry = |node: kimmy_core::NodeId| {
        topology["nodes"]
            .as_array()
            .unwrap()
            .iter()
            .find(|n| n["node"] == node.to_string())
            .unwrap_or_else(|| panic!("{node} is not listed: {topology}"))
            .clone()
    };
    let this = entry(me);
    assert_eq!(this["self"], true);
    // What the store of `modern` holds is not known yet, and a block without a word is of a build before 0.76.0.
    let mut waits = [(modern, "not_heard"), (older, "older_build")]
        .map(|(node, reason)| json!({"node": node.to_string(), "reason": reason}));
    waits.sort_by_key(|n| n["node"].to_string());
    assert_eq!(this["spentLivesWaitFor"], json!({ "nodes": waits, "unnamed": true }));
    assert!(entry(modern).get("spentLivesWaitFor").is_none(), "only of the node that answers");
    assert_eq!(
        this["yielding"],
        json!(["ttl", "webhooks", "embeddings", "summaries"]),
        "probation yields all"
    );
    assert_eq!(
        this["classState"],
        json!({
            "ttl": "stalled",
            "webhooks": "stalled",
            "embeddings": "stalled",
            "summaries": "stalled"
        })
    );
    let modern = entry(modern);
    assert_eq!(modern["yielding"], json!(["webhooks"]));
    assert_eq!(
        modern["classState"],
        json!({
            "ttl": "ok",
            "webhooks": "stalled",
            "embeddings": "unknown",
            "summaries": "unknown"
        }),
        "a class the block does not name reads unknown, never idle"
    );
    let older = entry(older);
    assert_eq!(older["yielding"], json!([]));
    assert!(older.get("classState").is_none(), "an older build's peer says nothing of its classes");
}

/// `/v1/topology` says `degraded` only while a member's writer is wedged or its
/// runtime has stalled, never while it is merely starting, and never for a member
/// SWIM no longer vouches for (ADR-220). The answer matches its documented schema.
#[tokio::test]
async fn topology_says_degraded_only_while_a_member_cannot_serve() {
    use kimmy_cluster::yielding::driver::RealClock;
    use kimmy_cluster::yielding::{
        ClassSample, Config, Evaluator, Published, RESPONSIVE_TICKS, Sample, TickMeasure,
        WRITER_WEDGE, WriterHoldSample,
    };
    use kimmy_cluster::{ClassState, Facts, Members, PerClass};

    let mut c = Conformance::start().await;
    let state = Arc::clone(&c.server.state);
    let me = state.engine.node_id();

    let published = Arc::new(Published::default());
    let (mut evaluator, start) = Evaluator::start(Config::new(me), std::time::Instant::now());
    published.store_start(&start, 0);
    let cell = || {
        kimmy_storage::class_step::ClassCell::leak(Arc::new(
            kimmy_storage::class_step::MonotonicClock::new(),
        ))
    };
    state.metrics.set_yield_handle(Arc::new(kimmy_api::yielding::YieldHandle {
        published: Arc::clone(&published),
        cells: [cell(), cell(), cell(), cell()],
        clock: Arc::new(RealClock::new()),
        e: std::time::Duration::from_secs(5),
        enabled: true,
        probation: false,
    }));
    let mut now = std::time::Instant::now();
    let mut ticks = 0u64;
    let mut tick = |measure: TickMeasure, hold: Option<WriterHoldSample>| {
        now += std::time::Duration::from_secs(5);
        ticks += 1;
        let mut sample = Sample::new(
            measure,
            PerClass::all(ClassSample::at_rest(0)),
            Arc::new(Default::default()),
        );
        sample.writer_hold = hold;
        let decision = evaluator.tick(&sample, now);
        published.store(&decision, ticks * 5_000);
    };
    let quiet = || TickMeasure::quiet(20);
    let stalled = || TickMeasure {
        steps: 20,
        control_worst_gap: std::time::Duration::ZERO,
        probe_worst: std::time::Duration::from_secs(2),
        probe_woke: true,
    };
    let wedged = || {
        Some(WriterHoldSample {
            age: WRITER_WEDGE + std::time::Duration::from_secs(1),
            holder: "replication",
        })
    };

    // Peers: each block says one thing, and two are not in the live set.
    let node = |_: u8| kimmy_core::NodeId::generate();
    let (writer_peer, runtime_peer, both_peer, fine_peer, silent_peer, warming_peer, gone_peer) =
        (node(1), node(2), node(3), node(4), node(5), node(6), node(7));
    let (older_warming_peer, stale_peer) = (node(8), node(9));
    let members = Members::default();
    let blocks = [
        (
            writer_peer,
            Facts { writer_wedged: Some(true), responsive: Some(true), ..Facts::default() },
        ),
        (
            runtime_peer,
            Facts { writer_wedged: Some(false), responsive: Some(false), ..Facts::default() },
        ),
        (
            both_peer,
            Facts { writer_wedged: Some(true), responsive: Some(false), ..Facts::default() },
        ),
        (
            fine_peer,
            Facts { writer_wedged: Some(false), responsive: Some(true), ..Facts::default() },
        ),
        // A 0.44 build's block says neither.
        (
            silent_peer,
            Facts { class_state: Some(PerClass::all(ClassState::Ok)), ..Facts::default() },
        ),
        // A member warming up advertises no `responsive`, which is no stall.
        (warming_peer, Facts { writer_wedged: Some(false), responsive: None, ..Facts::default() }),
        (gone_peer, Facts { writer_wedged: Some(true), ..Facts::default() }),
        // A 0.44.0 build advertises `responsive: false` through its whole warm-up
        // and knows no `writer_wedged`: that is no stall, so a roll does not make
        // every restarted member look degraded.
        (older_warming_peer, Facts { responsive: Some(false), ..Facts::default() }),
        // A block past its lease, wedged when it was sent, that SWIM still vouches
        // for: it says nothing about now.
        (stale_peer, Facts { writer_wedged: Some(true), ..Facts::default() }),
    ];
    for (i, (peer, facts)) in blocks.into_iter().enumerate() {
        let addr: std::net::SocketAddr = format!("127.0.0.1:{}", 7100 + i).parse().unwrap();
        members.insert_for_test(addr, peer);
        let age = if peer == stale_peer {
            std::time::Duration::from_secs(3_600)
        } else {
            std::time::Duration::ZERO
        };
        members.record_peer_facts_for_test(
            peer,
            Facts { boot: vec![i as u8 + 1; 16], ..facts },
            age,
        );
        if peer == gone_peer {
            // SWIM no longer vouches for it: still in the registry, its block's
            // last words are not a claim about now.
            members.remove_for_test(&addr);
        }
    }
    state.set_members(members);
    let registry = state
        .engine
        .create_system_collection(
            kimmy_api::topology::NODES_DB,
            kimmy_api::topology::NODES_COLLECTION,
        )
        .unwrap_or_else(|_| {
            state
                .engine
                .get_collection(
                    kimmy_api::topology::NODES_DB,
                    kimmy_api::topology::NODES_COLLECTION,
                )
                .unwrap()
        });
    for peer in [
        writer_peer,
        runtime_peer,
        both_peer,
        fine_peer,
        silent_peer,
        warming_peer,
        gone_peer,
        older_warming_peer,
        stale_peer,
    ] {
        state
            .engine
            .insert(
                &registry,
                bson::doc! { "_id": peer.to_string(), "endpoint": "http://127.0.0.1:1", "version": "0.45.0" },
            )
            .unwrap();
    }

    let root = c.login("root", ROOT_PASSWORD).await;
    let degraded = async |c: &mut Conformance| {
        let topology = c.check("GET", "/v1/topology", "/v1/topology", Some(&root), None, 200).await;
        let by_node = |wanted: kimmy_core::NodeId| {
            let listed = topology["nodes"]
                .as_array()
                .unwrap()
                .iter()
                .find(|n| n["node"] == wanted.to_string())
                .unwrap_or_else(|| panic!("{wanted} is not listed: {topology}"))
                .clone();
            listed.get("degraded").cloned()
        };
        (by_node(me), topology)
    };

    // A fresh start says nothing: nothing has been judged, and warming up is no stall.
    assert_eq!(degraded(&mut c).await.0, None, "a member that has just started");
    for _ in 0..RESPONSIVE_TICKS - 1 {
        tick(quiet(), None);
        assert_eq!(degraded(&mut c).await.0, None, "still warming");
    }
    tick(quiet(), None);
    assert_eq!(degraded(&mut c).await.0, None, "judged, and fine");

    // The peers, as this member sees them.
    let (_, topology) = degraded(&mut c).await;
    let peer_degraded = |peer: kimmy_core::NodeId| {
        topology["nodes"]
            .as_array()
            .unwrap()
            .iter()
            .find(|n| n["node"] == peer.to_string())
            .unwrap_or_else(|| panic!("{peer} is not listed"))
            .get("degraded")
            .cloned()
    };
    assert_eq!(peer_degraded(writer_peer), Some(json!("writer")));
    assert_eq!(peer_degraded(runtime_peer), Some(json!("runtime")));
    assert_eq!(peer_degraded(both_peer), Some(json!("writer")), "writer wins");
    assert_eq!(peer_degraded(fine_peer), None);
    assert_eq!(peer_degraded(silent_peer), None, "a build that says neither is not degraded");
    assert_eq!(peer_degraded(warming_peer), None, "warming up is not a stall");
    assert_eq!(
        peer_degraded(older_warming_peer),
        None,
        "a 0.44.0 block's `responsive: false` is its warm-up, not a stall"
    );
    assert_eq!(peer_degraded(stale_peer), None, "a block past its lease says nothing about now");
    assert_eq!(
        topology["nodes"]
            .as_array()
            .unwrap()
            .iter()
            .find(|n| n["node"] == gone_peer.to_string())
            .unwrap()["status"],
        "unknown"
    );
    assert_eq!(peer_degraded(gone_peer), None, "SWIM does not vouch for it");

    // This member: a wedged writer, then a stalled runtime, then both, then well.
    tick(quiet(), wedged());
    assert_eq!(degraded(&mut c).await.0, Some(json!("writer")));
    tick(quiet(), None);
    assert_eq!(degraded(&mut c).await.0, None, "the wedge ended");
    tick(stalled(), None);
    assert_eq!(degraded(&mut c).await.0, Some(json!("runtime")));
    tick(stalled(), wedged());
    assert_eq!(degraded(&mut c).await.0, Some(json!("writer")), "writer wins");
    for _ in 0..RESPONSIVE_TICKS {
        tick(quiet(), None);
    }
    assert_eq!(degraded(&mut c).await.0, None, "six judged ticks without a stall");
}

#[tokio::test]
async fn documented_refusals_use_the_documented_envelope() {
    let mut c = Conformance::start().await;
    let root = c.login("root", ROOT_PASSWORD).await;

    // No token at all.
    c.check("GET", "/v1/databases", "/v1/databases", None, None, 401).await;

    // Wrong password: indistinguishable from an unknown user, by design.
    c.check(
        "POST",
        "/v1/auth/login",
        "/v1/auth/login",
        None,
        Some(json!({ "user": "root", "password": "wrong" })),
        401,
    )
    .await;

    // A password policy failure is a 400, not a 500.
    c.check(
        "POST",
        "/v1/users",
        "/v1/users",
        Some(&root),
        Some(json!({ "user": "short", "password": "tiny" })),
        400,
    )
    .await;

    // Held by a principal who may read one collection and administer nothing.
    c.check(
        "POST",
        "/v1/users",
        "/v1/users",
        Some(&root),
        Some(json!({ "user": "clerk", "password": "clerk-password",
                     "grants": [{ "db": "shop", "collection": "*", "actions": ["read"] }] })),
        201,
    )
    .await;
    let clerk = c.login("clerk", "clerk-password").await;
    c.check("GET", "/v1/users", "/v1/users", Some(&clerk), None, 403).await;

    // Creating a collection that exists is a conflict, not a second success.
    // The specification claimed creation was idempotent for four tasks, and
    // nothing exercised it: every test created a collection exactly once.
    c.check(
        "POST",
        "/v1/db/{db}/collections",
        "/v1/db/shop/collections",
        Some(&root),
        Some(json!({ "name": "twice" })),
        200,
    )
    .await;
    let conflict = c
        .check(
            "POST",
            "/v1/db/{db}/collections",
            "/v1/db/shop/collections",
            Some(&root),
            Some(json!({ "name": "twice" })),
            409,
        )
        .await;
    assert_eq!(conflict["error"], "conflict");

    // A collection that does not exist.
    c.check(
        "POST",
        "/v1/db/{db}/coll/{coll}/find",
        "/v1/db/shop/coll/ghost/find",
        Some(&root),
        Some(json!({ "filter": {} })),
        404,
    )
    .await;

    // A duplicate `_id`.
    c.check(
        "POST",
        "/v1/db/{db}/collections",
        "/v1/db/shop/collections",
        Some(&root),
        Some(json!({ "name": "orders" })),
        200,
    )
    .await;
    let docs = "/v1/db/shop/coll/orders/docs";
    let docs_t = "/v1/db/{db}/coll/{coll}/docs";
    c.check("POST", docs_t, docs, Some(&root), Some(json!({ "_id": "a" })), 200).await;
    let conflict =
        c.check("POST", docs_t, docs, Some(&root), Some(json!({ "_id": "a" })), 409).await;
    assert_eq!(conflict["error"], "duplicate_key", "the code is what a client branches on");
    assert_eq!(conflict["retry"], "no", "a duplicate key does not become un-duplicate");

    // Valid JSON of the wrong shape. 422 rather than 400, and it was in the
    // HTTP reference but in no specification until the taxonomy was written
    // down: `/bulk` takes an array, and an object is not one.
    let shape = c
        .check(
            "POST",
            "/v1/db/{db}/coll/{coll}/bulk",
            "/v1/db/shop/coll/orders/bulk",
            Some(&root),
            Some(json!({ "_id": "b" })),
            422,
        )
        .await;
    assert_eq!(shape["error"], "bad_request");

    // A cursor combined with something that contradicts it. Refused rather
    // than honoured in part: a page that quietly dropped the sort it was given
    // would be wrong in a way a caller reads as data.
    for body in [
        json!({ "cursor": "AA", "skip": 5 }),
        json!({ "cursor": "AA", "sort": { "qty": 1 } }),
        json!({ "cursor": "!!! not a token" }),
    ] {
        let refused = c
            .check(
                "POST",
                "/v1/db/{db}/coll/{coll}/find",
                "/v1/db/shop/coll/orders/find",
                Some(&root),
                Some(body),
                400,
            )
            .await;
        assert_eq!(refused["error"], "bad_request");
    }

    // A query string on a route that reads none, and on one that needs no
    // token at all: the guard over the table answers before anything else
    // does (ADR-124), and what it answers with is validated here against the
    // shared `BadRequest` response every operation now documents.
    let guarded = c
        .check(
            "POST",
            "/v1/db/{db}/coll/{coll}/find",
            "/v1/db/shop/coll/orders/find?bogus=1",
            Some(&root),
            Some(json!({ "filter": {} })),
            400,
        )
        .await;
    assert_eq!(guarded["error"], "bad_request");
    assert!(guarded["message"].as_str().is_some_and(|m| m.contains("`bogus`")), "{guarded}");
    let probe = c.check("GET", "/healthz", "/healthz?zz=1", None, None, 400).await;
    assert_eq!(probe["error"], "bad_request");

    // A wrong-shaped body on a route that is *not* `/bulk`. Until the
    // extractor carried the mapping, `/bulk` was the only one of nineteen
    // handlers that reached it, and every other route answered 422 as bare
    // text with no code — outside the taxonomy entirely. Found by driving a
    // real node, because this scenario had only ever been run against `/bulk`.
    let typed = c
        .check(
            "POST",
            "/v1/db/{db}/coll/{coll}/vector",
            "/v1/db/shop/coll/orders/vector",
            Some(&root),
            Some(json!({ "fields": "title", "provider": { "kind": "byo" }, "dim": 3 })),
            422,
        )
        .await;
    assert_eq!(typed["error"], "bad_request", "a wrong-shaped body is still in the envelope");
    assert_eq!(typed["retry"], "no");

    // `no_vectors`: the code that existed in the server and in neither
    // document. A search against a collection nobody ingested vectors for is a
    // refusal, not an empty result — an empty result is indistinguishable from
    // "nothing matched", which is how a `byo` collection silently returns
    // nothing forever.
    c.check(
        "POST",
        "/v1/db/{db}/coll/{coll}/vector",
        "/v1/db/shop/coll/orders/vector",
        Some(&root),
        Some(json!({ "fields": ["title"], "provider": { "kind": "byo" }, "dim": 3 })),
        200,
    )
    .await;
    let empty = c
        .check(
            "POST",
            "/v1/db/{db}/coll/{coll}/vector_search",
            "/v1/db/shop/coll/orders/vector_search",
            Some(&root),
            Some(json!({ "vector": [1.0, 0.0, 0.0] })),
            409,
        )
        .await;
    assert_eq!(empty["error"], "no_vectors");
    assert_eq!(empty["retry"], "no", "ingesting vectors is the fix, not repeating the search");

    // A plain GET to the change-stream route. Found by driving a real node:
    // the framework's own rejection is bare text with no code, so this was the
    // one refusal on the API a client could not branch on. Same fix, and the
    // same reason, as the JSON body rejection.
    let not_upgraded = c
        .check(
            "GET",
            "/v1/db/{db}/coll/{coll}/watch",
            "/v1/db/shop/coll/orders/watch",
            Some(&root),
            None,
            400,
        )
        .await;
    assert_eq!(not_upgraded["error"], "bad_request");
    assert_eq!(not_upgraded["retry"], "no");

    for (template, path) in [("/v1/db/{db}/watch", "/v1/db/shop/watch"), ("/v1/watch", "/v1/watch")]
    {
        let refused = c.check("GET", template, path, Some(&root), None, 400).await;
        assert_eq!(refused["error"], "bad_request");
        assert_eq!(refused["retry"], "no");
    }
}

/// A 429 carries `Retry-After`, and the spec says so.
///
/// Its own server: the limiter has to be on, and every other test would trip
/// over it for reasons unrelated to what they assert.
#[tokio::test]
async fn a_rate_limited_login_matches_its_documented_response() {
    let server = Server::start_rate_limited(1).await;
    let attempt = json!({ "user": "root", "password": "wrong" });

    let first = server.request("POST", "/v1/auth/login", None, Some(&attempt)).await;
    assert_eq!(first.status, 401);

    let limited = server.request("POST", "/v1/auth/login", None, Some(&attempt)).await;
    assert_eq!(limited.status, 429, "the second attempt is over the limit");
    let body = limited.json();
    validate_response("POST", "/v1/auth/login", 429, &body);
    assert!(
        limited.header("retry-after").is_some(),
        "the spec declares Retry-After on a 429, and a refusal without one leaves a client \
         to guess"
    );

    // A code whose answer is "the same node, later", and the only one that can
    // say how much later: `Retry-After` is a number this node already knows,
    // where `provider_error` and `timeout` are waiting on something that never
    // told them. The class is what makes a client wait at all rather than
    // moving on to a peer that shares nothing about this limit.
    assert_eq!(body["error"], "rate_limited");
    assert_eq!(body["retry"], "wait");
}

/// The two refusals `auth.local.login` adds to the token-minting routes
/// (ADR-100), validated against the envelope the specification documents for
/// them. Two servers, because the mode is fixed for the life of a process.
#[tokio::test]
async fn local_login_refusals_use_the_documented_envelope() {
    // `loopback_only`: the socket peer is loopback and is admitted, so the
    // 403 has to come from a peer off the host, which `request_from` supplies.
    let server = Server::start().await;
    let root = server
        .request(
            "POST",
            "/v1/auth/login",
            None,
            Some(&json!({"user":"root","password":ROOT_PASSWORD})),
        )
        .await
        .json()["token"]
        .as_str()
        .unwrap()
        .to_string();
    server.state.set_local_login(kimmy_api::LocalLogin::LoopbackOnly);

    let (status, body) =
        server.request_from("203.0.113.9:4000", "POST", "/v1/auth/login", None).await;
    assert_eq!(status, 403, "{body}");
    validate_response("POST", "/v1/auth/login", 403, &body);
    assert_eq!(body["error"], "forbidden");

    let (status, body) =
        server.request_from("203.0.113.9:4000", "POST", "/v1/auth/refresh", Some(&root)).await;
    assert_eq!(status, 403, "{body}");
    validate_response("POST", "/v1/auth/refresh", 403, &body);

    // `disabled`: 404 from anywhere, and — for refresh — before the token is
    // examined, so no token at all still gets the documented answer.
    let server = Server::start().await;
    server.state.set_local_login(kimmy_api::LocalLogin::Disabled);

    let res = server
        .request(
            "POST",
            "/v1/auth/login",
            None,
            Some(&json!({"user":"root","password":ROOT_PASSWORD})),
        )
        .await;
    assert_eq!(res.status, 404, "{}", res.json());
    validate_response("POST", "/v1/auth/login", 404, &res.json());
    assert_eq!(res.json()["error"], "not_found");

    let res = server.request("POST", "/v1/auth/refresh", None, None).await;
    assert_eq!(res.status, 404, "{}", res.json());
    validate_response("POST", "/v1/auth/refresh", 404, &res.json());
}

/// The document is a specification, so it has to be one.
#[test]
fn the_specification_is_well_formed() {
    let spec = spec();
    assert_eq!(spec["openapi"], "3.1.0");
    assert!(spec["info"]["version"].is_string());

    // Every `$ref` in the document resolves. A dangling one makes a generated
    // client fail at generation time, in a message about a pointer.
    let mut dangling = Vec::new();
    walk_refs(spec, spec, &mut dangling);
    assert!(dangling.is_empty(), "these references do not resolve: {dangling:#?}");
}

fn walk_refs(root: &Value, node: &Value, dangling: &mut Vec<String>) {
    match node {
        Value::Object(map) => {
            for (key, value) in map {
                if key == "$ref"
                    && let Some(reference) = value.as_str()
                {
                    match reference.strip_prefix('#') {
                        Some(pointer) if root.pointer(pointer).is_some() => {}
                        _ => dangling.push(reference.to_string()),
                    }
                }
                walk_refs(root, value, dangling);
            }
        }
        Value::Array(items) => {
            for item in items {
                walk_refs(root, item, dangling);
            }
        }
        _ => {}
    }
}

/// `/readyz` of a member serving as `unknown` for a stalled pull is what the document
/// says it is.
#[tokio::test]
async fn readyz_for_a_stalled_pull_matches_the_document() {
    use kimmy_cluster::CatchUpReason;
    use kimmy_cluster::catchup::{CatchUp, Reached, StalledPull, Tick};
    use kimmy_core::{NodeId, VersionVector};
    let server = Server::start().await;
    let marker = tempfile::tempdir().unwrap();
    kimmy_cluster::catchup::write_marker(marker.path(), CatchUpReason::Snapshot).unwrap();
    let catch_up = CatchUp::open(marker.path(), std::time::Duration::from_secs(120));
    server.state.set_catch_up(Arc::clone(&catch_up));
    let id = |n: u8| NodeId::from_bytes([n; 16]);
    let reached = [Reached {
        node: id(1),
        servable: VersionVector::new(),
        witnessed: VersionVector::new(),
        facts: None,
    }];
    let stalled =
        [StalledPull { peer: id(2), pages: 3, idle: std::time::Duration::from_secs(200) }];
    let mine = VersionVector::new();
    catch_up.evaluate(&Tick {
        me: id(9),
        reached: &reached,
        mine_witnessed: &mine,
        mine_servable: &mine,
        snapshot_pending: false,
        stalled: &stalled,
        live: None,
        expected_members: None,
        now: std::time::Instant::now(),
        since: catch_up.marks_seen(),
        level: None,
    });
    let ready = server.request("GET", "/readyz", None, None).await;
    assert_eq!(ready.status, 200);
    let body = ready.json();
    assert_eq!(body["unknown_because"], "stalled_snapshot", "{body}");
    validate_response("GET", "/readyz", 200, &body);
    // The schema allows a member it does not name, so that the field is documented is
    // asked of the document itself.
    let field = &spec()["paths"]["/readyz"]["get"]["responses"]["200"]["content"]["application/json"]
        ["schema"]["properties"]["stalled_pulls"];
    let items = &field["items"];
    let mut required: Vec<&str> =
        items["required"].as_array().into_iter().flatten().filter_map(Value::as_str).collect();
    required.sort_unstable();
    assert_eq!(
        (
            field["type"].as_str(),
            required,
            items["properties"]["peer"]["type"].as_str(),
            items["properties"]["peer"]["format"].as_str(),
            items["properties"]["pages"]["type"].as_str(),
            items["properties"]["idle_seconds"]["type"].as_str(),
        ),
        (
            Some("array"),
            vec!["idle_seconds", "pages", "peer"],
            Some("string"),
            Some("uuid"),
            Some("integer"),
            Some("integer"),
        ),
        "{field}"
    );
}

/// Drive `catch_up` into `unknown (owed)` with virtual instants (ADR-212): B
/// (node 1) reached and answered, C (node 2) listed live and never answering,
/// judged five seconds after the arming and past C's hold.
fn into_owed_replay(catch_up: &kimmy_cluster::catchup::CatchUp) {
    use kimmy_cluster::catchup::{Decision, Reached, ReplayTick, Tick, UnknownCause};
    use kimmy_core::{Hlc, NodeId, VersionVector};
    let id = |n: u8| NodeId::from_bytes([n; 16]);
    let (me, b, c) = (id(9), id(1), id(2));
    let members = kimmy_cluster::Members::default();
    members.insert_for_test("127.0.0.1:7001".parse().unwrap(), b);
    members.insert_for_test("127.0.0.1:7002".parse().unwrap(), c);
    let live = members.node_ids();
    let mut servable = VersionVector::new();
    servable.insert(kimmy_core::Origin::new(b, kimmy_core::Epoch::ZERO), Hlc::new(100, 0));
    let mut mine = servable.clone();
    mine.insert(kimmy_core::Origin::new(me, kimmy_core::Epoch::ZERO), Hlc::new(200, 0));
    let reached =
        [Reached { node: b, servable, witnessed: kimmy_core::VersionVector::new(), facts: None }];
    let t0 = std::time::Instant::now();
    catch_up.arm_replay_at(Hlc::new(50, 0), None, t0).unwrap();
    catch_up.replay_finished(b);
    for at in [5, 130] {
        let now = t0 + std::time::Duration::from_secs(at);
        catch_up.replay_note_members(&ReplayTick {
            me,
            members: Some(&members),
            reached: &reached,
            expected_members: None,
            now,
        });
        catch_up.replay_settle();
        let decision = catch_up.evaluate(&Tick {
            me,
            reached: &reached,
            mine_witnessed: &mine,
            mine_servable: &mine,
            snapshot_pending: false,
            stalled: &[],
            live: Some(&live),
            expected_members: None,
            now,
            since: catch_up.marks_seen(),
            level: None,
        });
        assert_eq!(decision, Decision::Kept, "{at} s");
    }
    assert_eq!(
        catch_up.unknown_because(t0 + std::time::Duration::from_secs(130)),
        Some(UnknownCause::OwedReplay),
        "premise: C owes the replay past its hold"
    );
}

/// `/readyz` while the catching-up marker is set (ADR-212): the 503 of a gated
/// member that is owed the replay, and the 200 of a member serving as `unknown`
/// for each cause, each validated against the schema the specification declares
/// for it. The conformance run above reaches only a member with no marker.
#[tokio::test]
async fn readyz_while_catching_up_matches_its_documented_responses() {
    use kimmy_cluster::catchup::{CatchUp, ReplayTick};
    use kimmy_cluster::{CatchUpReason, Members};

    // Gated, with a member owing the replay: the 503 names it.
    let server = Server::start().await;
    let marker = tempfile::tempdir().unwrap();
    kimmy_cluster::catchup::write_marker(marker.path(), CatchUpReason::Restored).unwrap();
    let catch_up = CatchUp::open(marker.path(), std::time::Duration::from_secs(120));
    server.state.set_catch_up(Arc::clone(&catch_up));
    let members = Members::default();
    members.insert_for_test(
        "127.0.0.1:7002".parse().unwrap(),
        kimmy_core::NodeId::from_bytes([2; 16]),
    );
    let now = std::time::Instant::now();
    catch_up.arm_replay_at(kimmy_core::Hlc::new(50, 0), None, now).unwrap();
    let nobody: [kimmy_cluster::catchup::Reached; 0] = [];
    catch_up.replay_note_members(&ReplayTick {
        me: kimmy_core::NodeId::from_bytes([9; 16]),
        members: Some(&members),
        reached: &nobody,
        expected_members: None,
        now,
    });
    let gated = server.request("GET", "/readyz", None, None).await;
    assert_eq!(gated.status, 503);
    let body = gated.json();
    validate_response("GET", "/readyz", 503, &body);
    assert!(body.get("owed_members").is_some(), "{body}");

    // Serving as unknown, owed the replay.
    let server = Server::start().await;
    let marker = tempfile::tempdir().unwrap();
    kimmy_cluster::catchup::write_marker(marker.path(), CatchUpReason::Restored).unwrap();
    let catch_up = CatchUp::open(marker.path(), std::time::Duration::from_secs(120));
    server.state.set_catch_up(Arc::clone(&catch_up));
    into_owed_replay(&catch_up);
    let owed = server.request("GET", "/readyz", None, None).await;
    assert_eq!(owed.status, 200);
    let body = owed.json();
    validate_response("GET", "/readyz", 200, &body);
    assert_eq!(body["unknown_because"], "owed_replay", "{body}");

    // Serving as unknown, with no counting peer for the wait.
    let server = Server::start().await;
    let marker = tempfile::tempdir().unwrap();
    kimmy_cluster::catchup::write_marker(marker.path(), CatchUpReason::SeededEmpty).unwrap();
    let catch_up = CatchUp::open(marker.path(), std::time::Duration::from_millis(1));
    catch_up.first_tick(std::time::Instant::now());
    server.state.set_catch_up(catch_up);
    tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    let unknown = server.request("GET", "/readyz", None, None).await;
    assert_eq!(unknown.status, 200);
    let body = unknown.json();
    validate_response("GET", "/readyz", 200, &body);
    assert_eq!(body["unknown_because"], "no_counting_peer", "{body}");
}

/// OA-3: a webhook is now sent an `invalidate` for a dropped collection too, with an id and a time, and that event is
/// in the spec. CLAIMS: (1) the `invalidate` branch of `ChangeEvent` declares `eventId` and `clusterTime`; (2) its
/// `reason` names `CollectionDropped`; (3) no list of operations a webhook registers or is listed with offers
/// `invalidate`, which is sent whatever the list says.
#[test]
fn the_webhook_schema_declares_the_invalidates_id_and_a_drop() {
    let branches = spec()["components"]["schemas"]["ChangeEvent"]["oneOf"]
        .as_array()
        .cloned()
        .unwrap_or_default();
    let invalidate = branches
        .iter()
        .find(|b| b["properties"]["operationType"]["const"] == "invalidate")
        .expect("CLAIM: `ChangeEvent` has an `invalidate` branch");
    let properties = &invalidate["properties"];
    assert!(
        properties.get("eventId").is_some() && properties.get("clusterTime").is_some(),
        "CLAIM 1: the `invalidate` event declares `eventId` and `clusterTime`: {invalidate}"
    );
    assert!(
        properties["reason"].to_string().contains("CollectionDropped"),
        "CLAIM 2: the `invalidate`'s `reason` names `CollectionDropped`: {}",
        properties["reason"]
    );
    assert!(
        properties["reason"].to_string().contains("CollectionReplaced"),
        "CLAIM 2b: the `invalidate`'s `reason` names `CollectionReplaced`: {}",
        properties["reason"]
    );

    let mut lists: Vec<Value> = Vec::new();
    for item in spec()["paths"]
        .as_object()
        .map(|paths| paths.values().collect::<Vec<_>>())
        .unwrap_or_default()
    {
        let post = &item["post"];
        if post["x-kimmy-action"] == "webhook" {
            let schema = &post["requestBody"]["content"]["application/json"]["schema"];
            lists.push(schema["properties"]["operations"]["items"]["enum"].clone());
        }
    }
    lists.push(
        spec()["components"]["schemas"]["Webhook"]["properties"]["operations"]["items"]["enum"]
            .clone(),
    );
    let offered: Vec<&Value> = lists.iter().filter_map(Value::as_array).flatten().collect();
    assert!(
        lists.len() >= 2 && lists.iter().all(Value::is_array),
        "CLAIM 3: the registration and the listing each declare their operations: {lists:?}"
    );
    assert!(
        !offered.iter().any(|name| **name == "invalidate"),
        "CLAIM 3: no list of operations offers `invalidate`: {offered:?}"
    );
}
