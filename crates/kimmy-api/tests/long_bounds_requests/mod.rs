//! The requests that the tests of a `$in` behind a long equality send (ADR-320).

use std::sync::Arc;

use bson::Document;
use kimmy_api::exec::{self, FindAndModifySpec, FindParams, WriteParams};
use kimmy_api::state::Auth;
use kimmy_storage::{Engine, IndexField};
use serde_json::{Value, json};

pub fn root() -> Auth {
    Auth(kimmy_auth::Principal::insecure_root())
}

pub fn state(dir: &tempfile::TempDir) -> kimmy_api::SharedState {
    let engine = Arc::new(Engine::open(&dir.path().join("kimmy.redb")).unwrap());
    let tokens =
        kimmy_auth::TokenIssuer::new("an-adequately-long-test-secret-for-long-bounds", 3600);
    kimmy_api::state(engine, tokens.unwrap(), true, kimmy_api::RateLimits::disabled()).unwrap()
}

/// The index of the tests: a text, and the numbers behind it.
pub fn text_and_number(descending: bool) -> [IndexField; 2] {
    [IndexField::ascending("t"), IndexField { path: "a".into(), descending }]
}

/// A collection of `docs` under an index on `fields`.
pub fn collection(
    state: &kimmy_api::SharedState,
    name: &str,
    fields: &[IndexField],
    docs: Vec<Document>,
) {
    let engine = &state.engine;
    engine.create_collection("app", name).unwrap();
    engine.create_index("app", name, fields.to_vec(), false, None).unwrap();
    engine.insert_many(&engine.get_collection("app", name).unwrap(), docs).unwrap();
}

/// What `work` answers, which does not wait for anything.
fn at_once<T>(work: impl Future<Output = T>) -> T {
    futures::FutureExt::now_or_never(work).expect("it does not wait")
}

/// The requests that read or write over an index.
#[derive(Clone, Copy, Debug)]
pub enum Ask {
    Find,
    FindInOrder,
    Count,
    Update { multi: bool },
    FindAndModify,
    FindAndModifySorted,
    Delete { multi: bool },
}

pub fn ask(state: &kimmy_api::SharedState, coll: &str, what: Ask, filter: &Value) -> Value {
    let filter = Some(filter.clone());
    let update = json!({ "$inc": { "n": 1 } });
    let found_and_modified = |sort| {
        let spec = FindAndModifySpec {
            filter: filter.clone(),
            update: Some(update.clone()),
            sort,
            ..Default::default()
        };
        at_once(exec::find_and_modify(state, &root(), "app", coll, spec))
            .map(|answer| serde_json::from_str(&answer).unwrap())
    };
    match what {
        Ask::Find | Ask::FindInOrder => {
            let sort = matches!(what, Ask::FindInOrder).then(|| json!({ "t": 1, "a": 1 }));
            let params =
                FindParams { filter, sort, limit: Some(5), explain: true, ..Default::default() };
            exec::find(state, &root(), "app", coll, params)
        }
        Ask::Count => {
            let params = FindParams { filter, explain: true, ..Default::default() };
            exec::count(state, &root(), "app", coll, params)
        }
        Ask::Update { multi } => {
            let params = WriteParams { filter, multi, ..Default::default() };
            at_once(exec::update(state, &root(), "app", coll, &update, params))
        }
        Ask::FindAndModify => found_and_modified(None),
        Ask::FindAndModifySorted => found_and_modified(Some(json!({ "b": 1, "_id": -1 }))),
        Ask::Delete { multi } => {
            let params = WriteParams { filter, multi, ..Default::default() };
            exec::delete(state, &root(), "app", coll, params)
        }
    }
    .unwrap_or_else(|e| panic!("{what:?} on {coll}: {}", e.message))
}

pub const ALL: [Ask; 9] = [
    Ask::Find,
    Ask::FindInOrder,
    Ask::Count,
    Ask::Update { multi: true },
    Ask::Update { multi: false },
    Ask::FindAndModify,
    Ask::FindAndModifySorted,
    Ask::Delete { multi: false },
    Ask::Delete { multi: true },
];
