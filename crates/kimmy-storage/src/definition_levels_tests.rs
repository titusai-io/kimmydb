//! How deep a definition may be nested. A collection's metadata is a row of JSON, and the row of
//! a validator, a partial index filter or the schema of a summary has more levels than the
//! definition was sent with. Up to 0.75.0 a definition could be stored whose row was then
//! refused by the reader: the collection could not be read or dropped and the node did not
//! start again.

use bson::{Bson, Document, doc};
use kimmy_core::{
    Error as CoreError, Hlc, IndexField, SummaryConfig, SummaryProviderConfig, ValidationAction,
    ValidationLevel, ValidatorSpec,
};

use crate::codec::{MAX_JSON_LEVELS, MAX_ROW_LEVELS, from_row, json_levels};
use crate::index::CreateOrigin;
use crate::summaries::SummaryConfigured;
use crate::validator::Validated;
use crate::{CollectionMeta, Engine, StorageError};

/// The levels of the deepest validator that a client's JSON of 127 levels has room for, and
/// earlier releases took: a level or two more than is read back.
const FROM_BEFORE: usize = 125;

fn open() -> (Engine, tempfile::TempDir) {
    let dir = tempfile::tempdir().unwrap();
    (reopened(&dir), dir)
}

fn reopened(dir: &tempfile::TempDir) -> Engine {
    Engine::open(&dir.path().join("kimmy.redb")).unwrap()
}

/// `1` inside `levels` arrays.
fn arrays(levels: usize) -> Bson {
    (0..levels).fold(Bson::Int32(1), |inside, _| Bson::Array(vec![inside]))
}

/// A schema of `levels` levels, the document itself included.
fn schema(levels: usize) -> Document {
    doc! { "enum": arrays(levels - 1) }
}

fn validator(levels: usize) -> ValidatorSpec {
    ValidatorSpec {
        schema: schema(levels),
        action: ValidationAction::Error,
        level: ValidationLevel::Strict,
    }
}

/// A partial filter of `levels` levels: `x` is one document inside another.
fn filter(levels: usize) -> Document {
    let inside =
        (0..levels - 1).fold(Bson::Int32(1), |inside, _| Bson::Document(doc! { "y": inside }));
    doc! { "x": inside }
}

fn summary(levels: usize) -> SummaryConfig {
    SummaryConfig {
        group_by: None,
        order_by: None,
        fields: None,
        instructions: None,
        output_schema: Some(doc! {
            "type": "object", "properties": { "a": { "enum": arrays(levels - 3) } },
        }),
        provider: SummaryProviderConfig::OpenAi {
            model: "m".into(),
            endpoint: None,
            api_key_env: "OPENAI_API_KEY".into(),
            max_output_tokens: None,
        },
        compaction: Default::default(),
    }
}

fn fields() -> Vec<IndexField> {
    vec![IndexField { path: "q".into(), descending: false }]
}

fn entries(e: &Engine) -> Vec<kimmy_core::OplogEntry> {
    e.entries_for_peer(Hlc::ZERO, 100, crate::WalkScope::Request).unwrap().entries
}

/// Whether the reader that every release up to 0.75.0 used reads the row of `meta`.
fn was_readable(meta: &CollectionMeta) -> bool {
    serde_json::from_slice::<CollectionMeta>(&serde_json::to_vec(meta).unwrap()).is_ok()
}

/// A definition of so many levels, set by the door that takes it from a client.
type Set = fn(&Engine, usize) -> crate::error::Result<()>;

/// Each door, and the most levels it takes: the row puts two levels around a schema and three
/// around a filter, and writes a number as a document.
const DOORS: [(&str, usize, Set); 4] = [
    ("a validator", 124, |e, n| e.set_validator("lab", "c", Some(validator(n))).map(drop)),
    ("a validator at creation", 124, |e, n| {
        let policy = kimmy_core::MergePolicy::Field;
        e.create_collection_with_options("lab", "new", policy, Some(validator(n)), false).map(drop)
    }),
    ("a partial filter", 123, |e, n| {
        e.create_index_with(
            "lab",
            "c",
            fields(),
            false,
            kimmy_core::Enforcement::Local,
            None,
            None,
            Some(filter(n)),
        )
        .map(drop)
    }),
    ("a summary", 124, |e, n| e.configure_summaries("lab", "c", summary(n)).map(drop)),
];

/// What a release before this one stored, past the doors: each by the function the door calls.
fn store_as_before(e: &Engine, levels: usize) {
    e.set_validator_inner("lab", "c", Some(validator(levels)), Validated::Locally, &|_| Ok(false))
        .unwrap();
    e.create_index_inner(
        "lab",
        "c",
        fields(),
        false,
        kimmy_core::Enforcement::Local,
        Some("deep".into()),
        None,
        Some(filter(levels)),
        CreateOrigin::Local,
        &|_, _| Ok(false),
    )
    .unwrap();
    e.configure_summaries_inner("lab", "c", summary(levels), SummaryConfigured::Locally, &|_| {
        Ok(false)
    })
    .unwrap();
}

/// A store with a collection `c` of one document and the three definitions as deep as an earlier
/// release took them.
fn from_before() -> (Engine, tempfile::TempDir) {
    let (e, dir) = open();
    let c = e.create_collection("lab", "c").unwrap();
    e.insert(&c, doc! { "_id": 1, "q": 1 }).unwrap();
    store_as_before(&e, FROM_BEFORE);
    let held = e.get_collection("lab", "c").unwrap();
    let mut each = held.clone();
    (each.validator, each.summary) = (None, None);
    assert!(!was_readable(&each), "the index is a row no earlier release reads");
    each.indexes.clear();
    each.validator = held.validator;
    assert!(!was_readable(&each), "and so is the validator");
    each.validator = None;
    each.summary = held.summary;
    assert!(!was_readable(&each), "and the summary");
    (e, dir)
}

#[test]
fn a_definition_is_refused_at_its_door_at_the_depth_its_row_was_not_read_back_at() {
    for (what, most, set) in DOORS {
        for levels in 110..=140 {
            let (e, _dir) = open();
            e.create_collection("lab", "c").unwrap();
            let before = e.list_collections("lab").unwrap();
            let logged = entries(&e).len();
            match set(&e, levels) {
                Ok(()) => {
                    assert!(levels <= most, "{what} of {levels} levels was taken");
                    let held = e.list_collections("lab").unwrap();
                    assert!(held.iter().all(was_readable), "{what} of {levels} levels");
                }
                Err(StorageError::Core(CoreError::InvalidQuery(why))) => {
                    assert!(levels > most, "{what} of {levels} levels was refused: {why}");
                    assert!(why.contains("nested too deeply"), "{what} at {levels}: {why}");
                    assert_eq!(e.list_collections("lab").unwrap(), before, "{what} at {levels}");
                    assert_eq!(entries(&e).len(), logged, "{what} at {levels}: logged");
                }
                Err(e) => panic!("{what} at {levels}: {e:?}"),
            }
        }
    }
}

#[test]
fn a_store_with_a_deeper_definition_opens_and_lists_replaces_and_removes_it() {
    let (e, dir) = from_before();
    let held = e.get_collection("lab", "c").unwrap();
    drop(e);

    let e = reopened(&dir);
    assert_eq!(e.list_collections("lab").unwrap().iter().filter(|c| c.name == "c").count(), 1);
    let c = e.get_collection("lab", "c").unwrap();
    assert_eq!(c.validator, Some(validator(FROM_BEFORE)));
    assert_eq!(c.indexes[0].partial_filter, held.indexes[0].partial_filter);
    assert_eq!(c.summary, Some(summary(FROM_BEFORE)));
    // Another change of the collection is not refused for what the collection holds already.
    e.create_index("lab", "c", fields(), false, Some("plain".into())).unwrap();

    // Replaced, removed, and gone after another start.
    e.set_validator("lab", "c", Some(validator(3))).unwrap();
    let c = e.get_collection("lab", "c").unwrap();
    e.insert(&c, doc! { "_id": 2, "q": 1 }).unwrap_err();
    e.set_validator("lab", "c", None).unwrap();
    let c = e.get_collection("lab", "c").unwrap();
    e.insert(&c, doc! { "_id": 2, "q": 1 }).unwrap();
    assert!(e.drop_index("lab", "c", "deep").unwrap());
    assert!(e.disable_summaries("lab", "c", true).unwrap());
    drop(e);
    let e = reopened(&dir);
    let c = e.get_collection("lab", "c").unwrap();
    assert!(was_readable(&c) && c.validator.is_none() && c.summary.is_none());
    assert_eq!(c.indexes.iter().map(|i| i.name.as_str()).collect::<Vec<_>>(), ["plain"]);
}

#[test]
fn a_collection_with_a_deeper_definition_can_be_dropped_and_its_database_too() {
    let (e, dir) = from_before();
    drop(e);
    let e = reopened(&dir);
    assert!(e.drop_collection("lab", "c").unwrap());
    assert!(e.list_collections("lab").unwrap().is_empty());
    drop(e);

    let (e, dir) = from_before();
    drop(e);
    let e = reopened(&dir);
    assert!(e.drop_database("lab").unwrap());
    drop(e);
    reopened(&dir);
}

/// A peer of an earlier release has taken a definition that the doors here refuse. It is applied
/// as it was sent, by its entry and by a snapshot page, so the two members hold one definition,
/// and this one goes on reading it, serving it and starting with it. On the stack of a thread of
/// the server, and in a debug build, whose frames are several times larger, on four of them.
#[test]
fn a_deeper_definition_from_a_peer_is_held_as_it_was_sent() {
    let stack = if cfg!(debug_assertions) { 8 << 20 } else { 2 << 20 };
    std::thread::Builder::new().stack_size(stack).spawn(taken_from_a_peer).unwrap().join().unwrap();
}

fn taken_from_a_peer() {
    let (a, _da) = from_before();
    let at_a = a.get_collection("lab", "c").unwrap();
    let same = |b: &Engine, route: &str| {
        let at_b = b.get_collection("lab", "c").unwrap();
        assert_eq!(at_b.validator, at_a.validator, "{route}");
        assert_eq!(at_b.validator_changed, at_a.validator_changed, "{route}");
        assert_eq!(at_b.indexes, at_a.indexes, "{route}");
        assert_eq!(at_b.summary, at_a.summary, "{route}");
    };

    let (b, db) = open();
    b.apply_batch(&entries(&a)).unwrap();
    same(&b, "entries");
    // Nothing is left to ask for: the round after this one finds the member level with its peer.
    assert_eq!(b.version_vector().unwrap(), a.version_vector().unwrap());
    drop(b);
    let b = reopened(&db);
    same(&b, "entries, after a start");

    let (c, dc) = open();
    let mut progress = crate::SnapshotProgress::whole_database();
    while !progress.is_complete() {
        let page = b.snapshot_page(progress.after().cloned(), progress.scope()).unwrap();
        let page: crate::SnapshotPage =
            bson::deserialize_from_slice(&bson::serialize_to_vec(&page).unwrap()).unwrap();
        c.apply_snapshot_page(b.node_id(), &mut progress, &page).unwrap();
    }
    same(&c, "a snapshot page");
    drop(c);
    same(&reopened(&dc), "a snapshot page, after a start");

    // The peer's own change ends it here too.
    a.set_validator("lab", "c", None).unwrap();
    b.apply_batch(&entries(&a)).unwrap();
    assert_eq!(b.get_collection("lab", "c").unwrap().validator, None);
}

#[test]
fn the_levels_of_json_are_its_brackets_outside_strings() {
    for (json, levels) in [
        ("1", 0),
        ("[]", 1),
        ("{}", 1),
        (r#"{"a":[1,{"b":[]}],"c":[]}"#, 4),
        (r#"["[[[[", "{\"[", "\\", ["]"]]"#, 2),
        (r#"{"a\"[[":"\\\"[","b":[1]}"#, 2),
    ] {
        assert_eq!(json_levels(json.as_bytes()), levels, "{json}");
        assert!(serde_json::from_str::<serde_json::Value>(json).is_ok(), "{json}");
    }
}

/// The two limits are the reader's own and the one this module reads to, each to the level, and
/// reading the deepest row fits the stack that a thread of the server has in the build of the
/// tests, whose frames are several times those of a release.
#[test]
fn a_row_is_read_to_its_limit_and_refused_past_it() {
    let row = |levels: usize| {
        let mut meta =
            CollectionMeta::new(kimmy_core::CollectionId(1), "lab", "c", Hlc::ZERO, None);
        // Two levels around the schema, and one that a number is written with.
        meta.validator = Some(validator(levels - 3));
        let json = serde_json::to_vec(&meta).unwrap();
        assert_eq!(json_levels(&json), levels);
        (meta, json)
    };
    std::thread::Builder::new()
        .stack_size(2 << 20)
        .spawn(move || {
            let read = |json: &[u8]| serde_json::from_slice::<CollectionMeta>(json);
            assert!(read(&row(MAX_JSON_LEVELS).1).is_ok());
            assert!(read(&row(MAX_JSON_LEVELS + 1).1).is_err());
            for levels in [MAX_JSON_LEVELS, MAX_JSON_LEVELS + 1, MAX_ROW_LEVELS] {
                let (meta, json) = row(levels);
                assert_eq!(from_row::<CollectionMeta>(&json).unwrap(), meta, "{levels} levels");
                // What follows the row, and a row cut short, are refused at any depth.
                assert!(from_row::<CollectionMeta>(&[&json[..], b"x"].concat()).is_err());
                assert!(from_row::<CollectionMeta>(&json[..json.len() - 1]).is_err());
            }
            assert!(from_row::<CollectionMeta>(&row(MAX_ROW_LEVELS + 1).1).is_err());
        })
        .unwrap()
        .join()
        .unwrap();
}

/// A row read around [`from_row`] would be refused at the depth that one release has stored.
#[test]
fn every_json_row_is_read_by_the_reader_that_takes_a_deeper_one() {
    let src = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
    for file in std::fs::read_dir(src).unwrap() {
        let file = file.unwrap().path();
        let name = file.file_name().unwrap().to_string_lossy().into_owned();
        if name == "codec.rs" || name.ends_with("_tests.rs") || !name.ends_with(".rs") {
            continue;
        }
        let text = std::fs::read_to_string(&file).unwrap();
        let shipped = text.split("\n#[cfg(test)]\nmod tests").next().unwrap();
        assert!(!shipped.contains("serde_json::from_slice"), "{name} reads a row by itself");
    }
}
