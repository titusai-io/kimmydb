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

/// A collection of `docs` under an index on `t` and `a`, in both directions of `a`.
pub fn collection(state: &kimmy_api::SharedState, name: &str, docs: Vec<Document>) {
    let engine = &state.engine;
    engine.create_collection("app", name).unwrap();
    let index =
        |descending| vec![IndexField::ascending("t"), IndexField { path: "a".into(), descending }];
    engine.create_index("app", name, index(name.ends_with('d')), false, None).unwrap();
    engine.insert_many(&engine.get_collection("app", name).unwrap(), docs).unwrap();
}

/// The requests that read by `_id` or write over an index.
#[derive(Clone, Copy, Debug)]
pub enum Ask {
    Find,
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
        exec::find_and_modify(state, &root(), "app", coll, spec)
            .map(|answer| serde_json::from_str(&answer).unwrap())
    };
    match what {
        Ask::Find => {
            let params = FindParams { filter, limit: Some(5), explain: true, ..Default::default() };
            exec::find(state, &root(), "app", coll, params)
        }
        Ask::Update { multi } => {
            let params = WriteParams { filter, multi, ..Default::default() };
            exec::update(state, &root(), "app", coll, &update, params)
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

pub const ALL: [Ask; 7] = [
    Ask::Find,
    Ask::Update { multi: true },
    Ask::Update { multi: false },
    Ask::FindAndModify,
    Ask::FindAndModifySorted,
    Ask::Delete { multi: false },
    Ask::Delete { multi: true },
];
