//! Shared server-side event filtering for change streams (`watch`) and webhooks.
//!
//! Both WebSocket `watch` and webhook dispatch evaluate subscription filters through
//! [`EventFilter::matches_event`] so evaluation semantics never diverge across transports.
//!
//! # Leaderless-safe evaluation semantics
//!
//! - When an event carries a document (`insert`, `update`, `replace` on a standing collection:
//!   member-held state under `field` merge, post-image under `document` merge), the filter is
//!   evaluated against that document.
//! - When an event carries **no document** (`delete`, ended-life events, `conflictResolved`,
//!   `outReplaced`, `unkeyedDocument`, `uniqueViolation`, `collectionReplaced`), there is no
//!   pre-image (pre-images are member-local and diverge under concurrent delivery orders):
//!   - If the filter reads `_id` only ([`Filter::reads_only_id`]) and the event carries a
//!     `documentKey`, the filter is evaluated against `{ "_id": <documentKey> }`.
//!   - Otherwise the event passes through whenever its operation is included in `operations`.
//!     Subscribers that do not want deletes omit `delete` from `operations`.

use std::collections::BTreeSet;

use bson::{Document, doc};
use kimmy_core::DocId;
use kimmy_query::filter::{self, Filter};
use serde_json::Value;
use tracing::debug;

use crate::error::ApiError;
use crate::json::{json_to_document, json_to_document_owned};

/// Inputs for evaluating a subscription [`EventFilter`] against one change event.
pub struct EventTarget<'a> {
    /// The rendered operation name (`"insert"`, `"update"`, `"replace"`, `"delete"`, etc.).
    pub operation: &'a str,
    /// The event's `documentKey` (`_id`), if the event names a single document.
    pub doc_id: Option<&'a DocId>,
    /// The document associated with the event, if available.
    pub document: Option<&'a Document>,
}

/// A validated server-side subscription filter shared between `watch` and webhook dispatch.
#[derive(Clone, Debug)]
pub struct EventFilter {
    filter: Filter,
    reads_only_id: bool,
}

impl EventFilter {
    /// Parse and validate a filter from a BSON document (enforcing depth and complexity bounds).
    pub fn from_document(doc: &Document) -> Result<Self, ApiError> {
        let filter = filter::parse_subscription_filter(doc)?;
        let reads_only_id = filter.reads_only_id();
        Ok(Self { filter, reads_only_id })
    }

    /// Parse and validate a filter from a JSON value (returning both the BSON form to store
    /// and the compiled filter).
    pub fn from_json(value: &Value) -> Result<(Document, Self), ApiError> {
        if !value.is_object() {
            return Err(ApiError::bad_request("filter must be a JSON object"));
        }
        let doc = json_to_document(value)?;
        let parsed = Self::from_document(&doc)?;
        Ok((doc, parsed))
    }

    /// Parse and validate a JSON-encoded filter string (used by WebSocket `watch` query params).
    pub fn from_json_str(raw: &str) -> Result<Self, ApiError> {
        let value: Value = serde_json::from_str(raw)
            .map_err(|e| ApiError::bad_request(format!("invalid filter JSON: {e}")))?;
        if !value.is_object() {
            return Err(ApiError::bad_request("filter must be a JSON object"));
        }
        let filter = filter::parse_subscription_filter_owned(json_to_document_owned(value)?)?;
        let reads_only_id = filter.reads_only_id();
        Ok(Self { filter, reads_only_id })
    }

    /// Whether this filter reads only `_id` (or constants), so it can be evaluated against
    /// `documentKey` without reading or holding a full document.
    pub fn reads_only_id(&self) -> bool {
        self.reads_only_id
    }

    /// The memory that this filter takes for as long as it is kept, in bytes.
    pub fn held_bytes(&self) -> usize {
        self.filter.held_bytes()
    }

    /// Evaluate this filter against one change event using leaderless-safe semantics.
    ///
    /// A document the filter has no answer for (a type an operator cannot take) does not match,
    /// as it would not in a `find` that asked about that document alone. An error is one that
    /// says nothing about the document: the time or the memory the evaluation was given, or a
    /// size limit, ended it. **The event is then not to be left out**: it is sent without its
    /// document and marked ([`mark_not_evaluated`]), and the subscriber reads the document.
    pub fn matches_event(&self, target: &EventTarget<'_>) -> kimmy_core::Result<bool> {
        if let Some(doc) = target.document {
            return self.answer(target, doc);
        }
        if self.reads_only_id
            && let Some(id) = target.doc_id
        {
            let key_doc = doc! { "_id": id.to_bson() };
            return self.answer(target, &key_doc);
        }
        // No document (delete, ended-life bare event, or non-document event) and the filter
        // depends on fields beyond `_id`: pass through without fabricating a pre-image.
        Ok(true)
    }

    fn answer(&self, target: &EventTarget<'_>, doc: &Document) -> kimmy_core::Result<bool> {
        // The filter is kept, and its patterns are to keep nothing of this evaluation.
        let _caches = filter::SearchScope::open();
        filter::matches(&self.filter, doc).or_else(|err| {
            if !err.is_deferrable() {
                return Err(err);
            }
            debug!(
                operation = target.operation,
                error = %err,
                "subscription filter has no answer for an event's document; the event does not match"
            );
            Ok(false)
        })
    }
}

/// The `omittedReason` of an event whose filter could not be evaluated ([`mark_not_evaluated`]).
pub const FILTER_NOT_EVALUATED: &str = "filterNotEvaluated";

/// Make `payload` the event of a document that the subscription's filter could not be evaluated
/// against: the document comes off, as it does from an event that is too large, and the event says
/// why. The event is not left out, which would lose a change that may match, and does not carry a
/// document that may not.
pub fn mark_not_evaluated(payload: &mut Value) {
    if let Some(event) = payload.as_object_mut() {
        event.remove("fullDocument");
        event.remove("document");
        event.insert("fullDocumentOmitted".into(), true.into());
        event.insert("omittedReason".into(), FILTER_NOT_EVALUATED.into());
    }
}

/// The valid operation names for a WebSocket `watch` `operations` parameter.
///
/// `invalidate` and `checkpoint` are control/maintenance frames rather than selectable
/// operations: `invalidate` is always delivered, and listing either is refused `400`.
pub const WATCH_OPERATIONS: [&str; 10] = [
    "insert",
    "update",
    "replace",
    "delete",
    "conflictResolved",
    "outReplaced",
    "uniqueViolation",
    "unkeyedDocument",
    "collectionReplaced",
    "semanticMatch",
];

/// A validated set of operation names selected on a WebSocket `watch` stream.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WatchOperations(BTreeSet<&'static str>);

impl WatchOperations {
    /// Parse a comma-separated list of operation names from the `operations` query parameter.
    pub fn parse_csv(raw: &str) -> Result<Self, ApiError> {
        if raw.is_empty() {
            return Err(ApiError::bad_request(format!(
                "operations must name at least one operation; expected {}",
                WATCH_OPERATIONS.join(", ")
            )));
        }
        let mut set = BTreeSet::new();
        for part in raw.split(',') {
            let Some(&known) = WATCH_OPERATIONS.iter().find(|&&op| op == part) else {
                return Err(ApiError::bad_request(format!(
                    "unknown operation {part:?}; expected {}",
                    WATCH_OPERATIONS.join(", ")
                )));
            };
            set.insert(known);
        }
        Ok(Self(set))
    }

    /// Whether `operation` is selected by this set.
    pub fn contains(&self, operation: &str) -> bool {
        self.0.contains(operation)
    }

    /// Build a [`WatchOperations`] selecting a single known operation (used as the default
    /// when a WebSocket `watch` specifies `semantic` without an explicit `operations` list).
    pub fn single(operation: &'static str) -> Self {
        let mut set = BTreeSet::new();
        set.insert(operation);
        Self(set)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn document_filter_matches_inserts_and_passes_through_deletes() {
        let (_, filter) = EventFilter::from_json(&json!({ "status": "paid" })).unwrap();
        assert!(!filter.reads_only_id());

        let paid = doc! { "_id": 1i64, "status": "paid" };
        let pending = doc! { "_id": 2i64, "status": "pending" };
        let id1 = DocId::Int64(1);
        let id2 = DocId::Int64(2);

        assert!(
            filter
                .matches_event(&EventTarget {
                    operation: "insert",
                    doc_id: Some(&id1),
                    document: Some(&paid),
                })
                .unwrap()
        );
        assert!(
            !filter
                .matches_event(&EventTarget {
                    operation: "insert",
                    doc_id: Some(&id2),
                    document: Some(&pending),
                })
                .unwrap()
        );
        // Delete carries no pre-image: non-_id filter passes delete through.
        assert!(
            filter
                .matches_event(&EventTarget {
                    operation: "delete",
                    doc_id: Some(&id2),
                    document: None,
                })
                .unwrap()
        );
    }

    #[test]
    fn id_only_filter_evaluates_deletes_and_ended_life_events_on_document_key() {
        let (_, filter) = EventFilter::from_json(&json!({ "_id": { "$in": [1, 3] } })).unwrap();
        assert!(filter.reads_only_id());

        let id1 = DocId::Int64(1);
        let id2 = DocId::Int64(2);
        assert!(
            filter
                .matches_event(&EventTarget {
                    operation: "delete",
                    doc_id: Some(&id1),
                    document: None,
                })
                .unwrap()
        );
        assert!(
            !filter
                .matches_event(&EventTarget {
                    operation: "delete",
                    doc_id: Some(&id2),
                    document: None,
                })
                .unwrap()
        );
        // Ended-life bare insert without document uses the same documentKey check.
        assert!(
            !filter
                .matches_event(&EventTarget {
                    operation: "insert",
                    doc_id: Some(&id2),
                    document: None,
                })
                .unwrap()
        );
        assert!(
            filter
                .matches_event(&EventTarget {
                    operation: "outReplaced",
                    doc_id: Some(&id1),
                    document: None,
                })
                .unwrap()
        );
        assert!(
            !filter
                .matches_event(&EventTarget {
                    operation: "outReplaced",
                    doc_id: Some(&id2),
                    document: None,
                })
                .unwrap()
        );
    }

    #[test]
    fn expr_runtime_error_skips_event_rather_than_panicking() {
        let (_, filter) = EventFilter::from_json(
            &json!({ "$expr": { "$gt": [{ "$divide": ["$a", "$b"] }, 1] } }),
        )
        .unwrap();
        let bad_doc = doc! { "_id": 1i64, "a": 10i64, "b": 0i64 };
        let good_doc = doc! { "_id": 2i64, "a": 10i64, "b": 2i64 };
        let id1 = DocId::Int64(1);
        let id2 = DocId::Int64(2);

        assert!(
            !filter
                .matches_event(&EventTarget {
                    operation: "insert",
                    doc_id: Some(&id1),
                    document: Some(&bad_doc),
                })
                .unwrap()
        );
        assert!(
            filter
                .matches_event(&EventTarget {
                    operation: "insert",
                    doc_id: Some(&id2),
                    document: Some(&good_doc),
                })
                .unwrap()
        );
    }

    #[test]
    fn invalid_filter_strings_and_non_objects_return_bad_request() {
        assert_eq!(
            EventFilter::from_json_str("{not json").unwrap_err().status,
            axum::http::StatusCode::BAD_REQUEST
        );
        assert_eq!(
            EventFilter::from_json_str("123").unwrap_err().status,
            axum::http::StatusCode::BAD_REQUEST
        );
        assert_eq!(
            EventFilter::from_json_str(r#"{"$bogus": 1}"#).unwrap_err().status,
            axum::http::StatusCode::BAD_REQUEST
        );
        let oid_err =
            EventFilter::from_json(&json!({ "_id": { "$oid": "not-an-oid" } })).unwrap_err();
        assert_eq!(oid_err.status, axum::http::StatusCode::BAD_REQUEST);
        assert!(
            oid_err.message.contains("$oid") || oid_err.message.contains("ObjectId"),
            "expected specific Extended JSON error, got: {}",
            oid_err.message
        );
        assert!(
            !oid_err.message.contains("filter must be a JSON object"),
            "must not mask Extended JSON error: {}",
            oid_err.message
        );
    }

    #[test]
    fn watch_operations_csv_parsing_is_strict() {
        let ops = WatchOperations::parse_csv("insert,update,delete").unwrap();
        assert!(ops.contains("insert"));
        assert!(ops.contains("update"));
        assert!(ops.contains("delete"));
        assert!(!ops.contains("replace"));

        for bad in ["", "insert,", ",insert", "upsert", "invalidate", "checkpoint", "INSERT"] {
            let err = WatchOperations::parse_csv(bad).unwrap_err();
            assert_eq!(err.status, axum::http::StatusCode::BAD_REQUEST, "input {bad:?}");
        }
    }
}
