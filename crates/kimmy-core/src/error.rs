//! Error types shared across KimmyDB.

use thiserror::Error;

pub type Result<T, E = Error> = std::result::Result<T, E>;

#[derive(Debug, Error)]
pub enum Error {
    #[error("database {0:?} not found")]
    DatabaseNotFound(String),

    #[error("collection {db:?}.{collection:?} not found")]
    CollectionNotFound { db: String, collection: String },

    #[error("collection {db:?}.{collection:?} already exists")]
    CollectionExists { db: String, collection: String },

    /// An index name is taken by a definition that is not the same one.
    ///
    /// Separate from [`Self::CollectionExists`], which this used to borrow.
    /// That produced a sentence built for a collection wrapped around an index
    /// — `collection "shop"."orders.item_qty (index already exists with
    /// different fields)" already exists` — and it named the wrong cause, since
    /// re-creating an index that differs only in its TTL also landed here.
    ///
    /// `differs` names what actually changed, because that is the whole
    /// question the reader has: the fix for a different TTL is not the fix for
    /// different fields.
    #[error(
        "index {index:?} on {db:?}.{collection:?} already exists with a different {differs}; \
         drop it first, or create this one under another name"
    )]
    IndexExists { db: String, collection: String, index: String, differs: String },

    #[error("document with _id {0} not found")]
    DocumentNotFound(String),

    #[error("duplicate key: document with _id {0} already exists")]
    DuplicateKey(String),

    #[error("unique index {index:?} violated: {detail}")]
    UniqueViolation { index: String, detail: String },

    #[error("{0}")]
    Unsupported(String),

    #[error("invalid _id type {found:?}: must be an ObjectId, string, integer, or binary")]
    InvalidDocumentId { found: String },

    #[error("invalid name {name:?}: {reason}")]
    InvalidName { name: String, reason: &'static str },

    /// A schema change addressed to a stage physical of a replacing `$out` (ADR-272, decision 15): refused on the name mark alone,
    /// before any lookup, so the answer is the same on every member whether or not the stage exists there. The message is
    /// pinned by a test: decision 15's wording, the three removals, "after the stage's deadline". The removal sentence is
    /// [`crate::swap::stage_removal_text`], the one text describe's `removal` and the documentation carry as well.
    #[error(
        "`{name}` is a hidden staging copy of the collection `{logical}` made by a replacing `$out`; \
         no schema change can be addressed to it. It is {}: run the `$out` again; or drop `{logical}`, which removes the stage only if \
         the drop is stamped after the stage's deadline (a drop within that window leaves it, and a second drop \
         of a name that is already dropped changes nothing, so then create `{logical}` again or run the `$out` \
         again); or `$out` `{logical}` onto itself to keep its content.",
        crate::swap::stage_removal_text(.logical, crate::swap::STAGE_DEADLINE_WORDS)
    )]
    StageCollection { name: String, logical: String },

    #[error("invalid query: {0}")]
    InvalidQuery(String),

    /// A request went past a limit set for the whole request, such as the
    /// number of documents a pipeline stage may hold. Answered exactly as an
    /// [`Error::InvalidQuery`] is, the same `400` and the same words, and
    /// kept apart from it only so that nothing evaluating one value at a
    /// time can set it aside: a budget for the request is never deferred
    /// (ADR-211, [`Error::is_deferrable`]).
    #[error("invalid query: {0}")]
    Limit(String),

    #[error("invalid update: {0}")]
    InvalidUpdate(String),

    /// A client write would store a document of `bytes` bytes, over the `max` a
    /// document may have (ADR-250).
    #[error("the document is {bytes} bytes, over the {max} byte limit a document may have")]
    DocumentTooLarge { bytes: usize, max: usize },

    /// A client write to a collection with the merge policy `field` would leave a document of `body`
    /// bytes with a merge state of `state` bytes or more, together over the `max` that may be sent to a
    /// peer as one (ADR-311).
    #[error(
        "the document takes {body} bytes and the merge state its collection's `field` policy keeps \
         with it at least {state} bytes, together over the {max} bytes that one write may send to the other \
         members; the state repeats the names of all parents for each field, so fewer or shorter names, \
         or an array in place of a map, make it smaller; an update keeps the names of the fields it removes, \
         and only a delete and a new insert drop them; a delete is never refused"
    )]
    MergeStateTooLarge { state: usize, body: usize, max: usize },

    /// A client write to a collection with the merge policy `field` would take about `memory` bytes of
    /// this member's memory, for a document whose merge state has that many fields, over the `max` that
    /// one write may take (ADR-318).
    #[error(
        "to write the document would take about {memory} bytes of this member's memory for the merge state \
         that its collection's `field` policy keeps with it, over the {max} bytes that one write may take \
         here, which follow the memory the member has; the state holds each field by itself, so fewer \
         fields, or an array in place of a map, make it smaller; a write that adds no field and no element \
         of an array may take twice as much, and a delete is never refused"
    )]
    MergeStateMemory { memory: usize, max: usize },

    /// An update of a stored document of a `document` collection would take more of the member's memory than one write may
    /// (ADR-318): the document is in memory as it was and as the update leaves it.
    #[error(
        "to update the document would take about {memory} bytes of this member's memory, which holds it as it was \
         and as the update leaves it, over the {max} bytes that this update may take here, which follow the memory \
         the member has; fewer fields and shorter arrays make it smaller; an update that adds no field and no \
         element of an array may take a little more, and a replace and a delete are never refused for it"
    )]
    UpdateMemory { memory: usize, max: usize },

    /// A client write would store a document that fails the collection's
    /// validator under `validationAction: "error"` (ADR-257). `reason` is the
    /// schema's own account of the first failure, naming the keyword path.
    #[error("the document does not satisfy the collection's validator: {reason}")]
    DocumentInvalid { reason: String },

    /// A stage's answer is one document of `bytes` bytes, over the `max` a document
    /// may have, and is refused rather than cut short. `what` names the answer and
    /// `remedy` says how to ask for less.
    #[error("the {what} is {bytes} bytes, over the {max} byte limit of one document; {remedy}")]
    AnswerTooLarge { what: &'static str, bytes: usize, max: usize, remedy: &'static str },

    /// The request ran past its deadline while this node was working on it, and the work
    /// stopped itself at the next check (ADR-266). Answered `503 timeout`, as the request
    /// timeout's own refusal is (ADR-099). Not a refusal of what was asked and not
    /// deferrable: see [`Error::is_a_request_refusal`] and [`Error::is_deferrable`].
    #[error("the request ran past its deadline and the work was stopped")]
    DeadlineExceeded,

    /// A string, an array or a document an expression would build, of `bytes` bytes, is over
    /// the `max` an expression may build, and is refused rather than built. `what`
    /// names the value ("the string `$concat` builds"), `limit` the limit it hit
    /// ("16 MiB array limit") and `remedy` how to ask for less. Answered `413`,
    /// as the other size caps are.
    #[error("{what} is {bytes} bytes, over the {limit}; {remedy}")]
    ValueTooLarge {
        what: &'static str,
        bytes: usize,
        max: usize,
        limit: String,
        remedy: &'static str,
    },

    /// Work needed `bytes` more bytes of an amount of memory the whole node shares (`pool`
    /// bytes in all) while `in_use` of it was reserved (by every request, the one refused
    /// included: what it had reserved so far is in that total), and was refused rather than
    /// left to take memory the node does not have. There are two: the pool of aggregations,
    /// and of a `find` holding the keys of an index range (`aggregate.memory_pool_bytes`,
    /// ADR-269), and what expressions have in hand (`aggregate.expression_memory_bytes`,
    /// ADR-314). `what` names the holder that asked and `remedy` says what to hold less of.
    /// The request itself is not too large: it is answered `503`, and the same request is
    /// retried when the others have finished.
    #[error(
        "{what} needed {bytes} more bytes of the node's pool of {memory} \
         ({setting}, {pool} bytes, {in_use} reserved now by all requests, \
         this one's included); retry later, or hold less: {remedy}"
    )]
    MemoryBusy {
        what: &'static str,
        bytes: usize,
        pool: usize,
        in_use: usize,
        /// What the pool holds, and the setting its size is.
        memory: &'static str,
        setting: &'static str,
        remedy: &'static str,
    },

    /// A client write names an `_id` of `bytes` bytes, over the `max` an `_id`
    /// may have (ADR-250). `kind` says which sort of id; the id itself is not
    /// repeated.
    #[error("the _id is a {kind} of {bytes} bytes, over the {max} byte limit an _id may have")]
    IdTooLarge { kind: &'static str, bytes: usize, max: usize },

    /// An operator this build does not have. `operator` is the token as the
    /// request spelled it, and nothing else: query-language.md's template,
    /// `unsupported operator "$typo"`, is filled with an operator, and a
    /// client matches or logs that slot. Why it is refused, when there is
    /// more to say, goes in `reason`, after it. A refusal that is not about
    /// an operator is an [`Error::InvalidQuery`].
    #[error(
        "unsupported operator {operator:?}{}",
        .reason.as_deref().map(|reason| format!(": {reason}")).unwrap_or_default()
    )]
    UnsupportedOperator { operator: String, reason: Option<String> },

    #[error("change stream resume token is no longer available; the oplog has advanced past it")]
    ResumeTokenExpired,

    /// A change stream's resume this member cannot serve yet: it does not hold every write that shaped a document the
    /// client was shown on another member (N1). `behind` names the members whose writes it lacks. It holds
    /// them once replication brings them, and the same token is then served: a retry, never a new start.
    #[error(
        "this member does not yet hold every write the client was shown; it waits for member(s) {}; retry",
        .behind.iter().map(ToString::to_string).collect::<Vec<_>>().join(", ")
    )]
    ResumeNotYet { behind: Vec<crate::NodeId> },

    #[error("malformed resume token")]
    MalformedResumeToken,

    #[error("malformed cursor")]
    MalformedCursor,

    #[error("malformed stamp: pass back a stamp exactly as the server returned it")]
    MalformedStamp,

    #[error("bson error: {0}")]
    Bson(String),

    #[error("serialization error: {0}")]
    Serialization(String),

    /// An invariant of this build does not hold: a bug, never something the
    /// request or the data could cause. Kept apart from
    /// [`Error::InvalidQuery`] so that nothing which sets an evaluation error
    /// aside while another argument may still decide (an expression's `$and`
    /// and `$or`, ADR-211) can set this one aside too, and show it for some
    /// documents and hide it for others. See [`Error::is_deferrable`].
    #[error("internal error: {0}")]
    Internal(String),
}

impl Error {
    /// Whether this refuses the *request* rather than reporting a failure of
    /// the *node*, which is the distinction replication settles a definition on
    /// (`kimmy_storage::sync::settle`).
    ///
    /// A refusal is a fact about what was asked, so the entry is skipped,
    /// counted and warned, and the round goes on. A failure of the node may
    /// succeed on retry, so it fails the round — because a round that quietly
    /// skips what it cannot understand is how corruption becomes convergence.
    ///
    /// **Exhaustive on purpose, with no wildcard.** `settle` used to carry a
    /// hand-written list of three variants, and `PartialFilter::parse` returns a
    /// fourth: `UnsupportedOperator`, which is not `Unsupported`. A definition a
    /// peer sent that this build refuses for its operator therefore failed the
    /// whole round, on every retry, instead of being skipped — latent until the
    /// first release that grows the partial-filter language, when the members
    /// not yet upgraded in a roll would each stall on it. A list cannot see a
    /// variant it does not name, so this is a match that will not compile until
    /// a new variant is classified.
    ///
    /// Every `false` below is the behaviour before this method existed, kept
    /// deliberately: widening any of them changes what replication skips and
    /// needs its own argument, not a drive-by.
    pub fn is_a_request_refusal(&self) -> bool {
        match self {
            // What was asked is not something this build can honour, and
            // retrying cannot change that.
            Error::InvalidQuery(_)
            | Error::Limit(_)
            | Error::UnsupportedOperator { .. }
            | Error::Unsupported(_)
            | Error::IndexExists { .. } => true,

            // This node's own state answers the request differently, and
            // `settle` reads `CollectionNotFound` before asking here, as the
            // collection being gone is neither a refusal nor a failure.
            Error::CollectionNotFound { .. }
            | Error::DatabaseNotFound(_)
            | Error::CollectionExists { .. }
            | Error::DocumentNotFound(_) => false,

            // A conflict about data rather than about a definition. Reported
            // rather than refused, on the path that reports it (ADR-020).
            Error::DuplicateKey(_) | Error::UniqueViolation { .. } => false,

            // Malformed input on a path replication does not carry, so the
            // question does not arise; failing the round is the safe answer if
            // it ever does.
            Error::InvalidDocumentId { .. }
            | Error::InvalidName { .. }
            | Error::StageCollection { .. }
            | Error::InvalidUpdate(_)
            | Error::DocumentTooLarge { .. }
            | Error::MergeStateTooLarge { .. }
            | Error::MergeStateMemory { .. }
            | Error::UpdateMemory { .. }
            | Error::DocumentInvalid { .. }
            | Error::AnswerTooLarge { .. }
            | Error::ValueTooLarge { .. }
            | Error::MemoryBusy { .. }
            | Error::IdTooLarge { .. }
            | Error::ResumeTokenExpired
            | Error::ResumeNotYet { .. }
            | Error::MalformedResumeToken
            | Error::MalformedCursor
            | Error::MalformedStamp => false,

            // A fact about how long this node took, not about what was asked: a
            // retry may finish in time.
            Error::DeadlineExceeded => false,

            // A value that will not decode or encode. Indistinguishable here
            // from corruption, which must never be skipped quietly.
            Error::Bson(_) | Error::Serialization(_) => false,

            // A bug in this build. Failing the round is the safe answer.
            Error::Internal(_) => false,
        }
    }

    /// Whether an expression's `$and` or `$or` may hold this error while its
    /// other arguments are evaluated, and drop it when one of them decides
    /// (ADR-211).
    ///
    /// Only an error that says *this value has no answer* may wait: a type
    /// the operator cannot take, a division by zero, a `$switch` with no
    /// match, a `$range` past its size. Its argument is then "not known",
    /// and a `false` beside it in an `$and` (a `true` in an `$or`) is the
    /// answer whatever it would have been. Every evaluation-time error is an
    /// [`Error::InvalidQuery`] of that kind.
    ///
    /// Anything that is about the *request* rather than one value — a
    /// deadline, a cancellation, a memory budget for the whole request — and
    /// a broken invariant ([`Error::Internal`]) must stop the evaluation at
    /// once: deferring it would let an argument that happens to decide hide
    /// it on some documents and not on others. **Exhaustive on purpose, with
    /// no wildcard**, like [`Error::is_a_request_refusal`]: the first such
    /// error added later will not compile until it is classified here, and
    /// it belongs on the `false` side. It must not be spelled as an
    /// `InvalidQuery`.
    pub fn is_deferrable(&self) -> bool {
        match self {
            Error::InvalidQuery(_) => true,

            Error::Internal(_)
            | Error::Limit(_)
            | Error::DatabaseNotFound(_)
            | Error::CollectionNotFound { .. }
            | Error::CollectionExists { .. }
            | Error::IndexExists { .. }
            | Error::DocumentNotFound(_)
            | Error::DuplicateKey(_)
            | Error::UniqueViolation { .. }
            | Error::Unsupported(_)
            | Error::InvalidDocumentId { .. }
            | Error::InvalidName { .. }
            | Error::StageCollection { .. }
            | Error::InvalidUpdate(_)
            | Error::DocumentTooLarge { .. }
            | Error::MergeStateTooLarge { .. }
            | Error::MergeStateMemory { .. }
            | Error::UpdateMemory { .. }
            | Error::DocumentInvalid { .. }
            | Error::AnswerTooLarge { .. }
            | Error::ValueTooLarge { .. }
            | Error::MemoryBusy { .. }
            | Error::IdTooLarge { .. }
            | Error::DeadlineExceeded
            | Error::UnsupportedOperator { .. }
            | Error::ResumeTokenExpired
            | Error::ResumeNotYet { .. }
            | Error::MalformedResumeToken
            | Error::MalformedCursor
            | Error::MalformedStamp
            | Error::Bson(_)
            | Error::Serialization(_) => false,
        }
    }

    /// Names are used verbatim in on-disk keys and URL paths, so they are
    /// validated once, here, rather than defensively at every call site.
    pub fn validate_name(name: &str) -> Result<()> {
        const MAX_NAME_LEN: usize = 120;
        let reason = if name.is_empty() {
            Some("must not be empty")
        } else if name.len() > MAX_NAME_LEN {
            Some("must be at most 120 bytes")
        } else if name.starts_with("__") {
            Some("the `__` prefix is reserved for system objects")
        } else if name.contains(['/', '\\', '\0', '$', ' ']) {
            Some("must not contain '/', '\\', '$', spaces, or NUL")
        } else if name == "." || name == ".." {
            Some("must not be '.' or '..'")
        } else if crate::swap::is_recreation_name(name) {
            Some("the mark `.__rc.` is reserved for the physical collection of a recreated name")
        } else if crate::vector_meta::is_shadow(name) {
            Some("the suffix `.__vectors` is reserved for the vector shadow of a collection")
        } else if crate::summary_meta::is_reserved_name(name) {
            Some("the suffix `.__summaries` is reserved for the summary shadow of a collection")
        } else {
            None
        };

        match reason {
            Some(reason) => Err(Error::InvalidName { name: name.to_string(), reason }),
            None => Ok(()),
        }
    }

    /// Refuse a schema change addressed to a stage physical of a replacing `$out` (ADR-272, decision 15), by the name mark alone:
    /// the mark is reserved, so a client can never legitimately make such a name, and an answer that depended on the stage being
    /// held here would differ between members.
    pub fn refuse_stage_name(name: &str) -> Result<()> {
        if crate::swap::is_recreation_name(name) {
            // The physical of a recreated name is as hidden as a stage: refused on the name alone, with the reason a name
            // that carries the reserved mark gets
            return Err(Error::InvalidName {
                name: name.to_string(),
                reason: "the mark `.__rc.` is reserved for the physical collection of a recreated name",
            });
        }
        match crate::swap::logical_of_stage(name) {
            Some(logical) => {
                Err(Error::StageCollection { name: name.to_string(), logical: logical.to_string() })
            }
            None => Ok(()),
        }
    }
}

impl From<bson::error::Error> for Error {
    fn from(e: bson::error::Error) -> Self {
        Error::Bson(e.to_string())
    }
}

impl From<serde_json::Error> for Error {
    fn from(e: serde_json::Error) -> Self {
        Error::Serialization(e.to_string())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_stage_name_is_refused_by_its_mark_whether_or_not_the_stage_exists() {
        match Error::refuse_stage_name("orders.__stg.zz") {
            Err(Error::StageCollection { name, logical }) => {
                assert_eq!((name.as_str(), logical.as_str()), ("orders.__stg.zz", "orders"));
            }
            other => panic!("a marked name is refused: {other:?}"),
        }
        for fine in ["orders", "orders.stg.zz", "orders__stg", "stg", "orders.__stg"] {
            assert!(Error::refuse_stage_name(fine).is_ok(), "{fine} carries no stage mark");
        }
    }

    #[test]
    fn a_recreations_physical_name_is_refused_by_its_mark_and_no_client_can_make_one() {
        for name in ["orders.__rc.zz", "a.__rc.", "orders.__rc.0a1b2c"] {
            assert!(
                matches!(Error::refuse_stage_name(name), Err(Error::InvalidName { .. })),
                "{name} is refused on the name alone"
            );
            assert!(
                matches!(Error::validate_name(name), Err(Error::InvalidName { .. })),
                "{name} is not a name a client can create"
            );
        }
        for fine in ["orders", "orders.rc.zz", "orders__rc", "orders.__rc", "rc.__rc"] {
            assert!(Error::refuse_stage_name(fine).is_ok(), "{fine} carries no recreation mark");
        }
    }

    #[test]
    fn the_stage_refusal_message_is_pinned_verbatim() {
        // ADR-272 decision 15's wording: the three removals, and "after the stage's deadline".
        let error =
            Error::StageCollection { name: "orders.__stg.x1".into(), logical: "orders".into() };
        assert_eq!(
            error.to_string(),
            "`orders.__stg.x1` is a hidden staging copy of the collection `orders` made by a replacing `$out`; \
             no schema change can be addressed to it. It is removed by the next `$out`, drop or creation of `orders` \
             made after the stage's deadline: run the `$out` again; or drop `orders`, which removes the stage only if \
             the drop is stamped after the stage's deadline (a drop within that window leaves it, and a second drop \
             of a name that is already dropped changes nothing, so then create `orders` again or run the `$out` \
             again); or `$out` `orders` onto itself to keep its content."
        );
    }

    #[test]
    fn only_a_value_error_may_wait_for_another_argument_to_decide() {
        assert!(Error::InvalidQuery("$divide by zero".into()).is_deferrable());
        assert!(!Error::Internal("variable $$x is not bound".into()).is_deferrable());
        assert!(!Error::Internal("x".into()).is_a_request_refusal());
        // A budget for the whole request is never deferred, though it reads
        // and is refused like a bad query.
        let limit = Error::Limit("$group produced 3 documents".into());
        assert!(!limit.is_deferrable());
        assert!(limit.is_a_request_refusal());
        assert_eq!(limit.to_string(), "invalid query: $group produced 3 documents");
    }

    #[test]
    fn a_deadline_is_neither_a_refusal_nor_something_an_argument_may_hide() {
        let deadline = Error::DeadlineExceeded;
        assert!(!deadline.is_deferrable(), "an `$or` must not hold a deadline back");
        assert!(!deadline.is_a_request_refusal(), "replication must not skip it");
    }

    #[test]
    fn valid_names_are_accepted() {
        for name in [
            "orders",
            "user_events",
            "a",
            "col-1",
            "Ünïcödé",
            "orders.vectors",
            "orders__vectors",
            "orders.__vectorsx",
        ] {
            assert!(Error::validate_name(name).is_ok(), "{name} should be valid");
        }
    }

    #[test]
    fn invalid_names_are_rejected() {
        for name in [
            "",
            "__vectors",
            "a/b",
            "a$b",
            "with space",
            ".",
            "..",
            "a\0b",
            "orders.__vectors",
            ".__vectors",
            "orders.__summaries",
            ".__summaries",
            "orders.__summaries.foo",
            "orders.__summaries.__vectors",
        ] {
            assert!(Error::validate_name(name).is_err(), "{name:?} should be rejected");
        }
        assert!(Error::validate_name(&"x".repeat(121)).is_err());
    }
}
