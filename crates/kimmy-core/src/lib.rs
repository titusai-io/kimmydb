//! Core types for KimmyDB.
//!
//! This crate is deliberately I/O-free: it defines the vocabulary every other
//! crate speaks in. The most important type here is [`Hlc`], the hybrid logical
//! clock that drives last-writer-wins conflict resolution, oplog ordering, and
//! change-stream resume tokens alike.

pub mod build;
pub mod cmp;
pub mod conflict;
pub mod cursor;
pub mod ddl;
pub mod deadline;
pub mod decimal;
pub mod doc_version;
pub mod effects;
pub mod error;
pub mod hlc;
pub mod ids;
pub mod index_meta;
pub mod json_schema;
pub mod key_ranges;
pub mod keyenc;
pub mod limits;
pub mod matching;
pub mod merge_state;
pub mod oplog;
pub mod origin;
pub mod out_loss_oracle;
pub mod partial;
pub mod path;
pub mod record;
pub mod regex;
pub mod register_function;
pub mod register_state;
pub mod summary_meta;
pub mod swap;
pub mod type_names;
pub mod validator;
pub mod vector_meta;
pub mod vector_record;
pub mod vector_removal;
pub mod version;

#[cfg(test)]
mod json_schema_tests;
#[cfg(test)]
mod path_walk_tests;

pub use cmp::{canonical_cmp, holds_decimal128, same_type_group};
pub use conflict::{UniqueViolationDetail, UnkeyedDocumentDetail};
pub use cursor::{
    Cursor, CursorStanding, CursorToken, SortFingerprint, SortedCursor, sort_fingerprint,
};
pub use ddl::{
    CollectionCreate, CollectionRef, DATABASE_DROP_NAME, FIELD_POLICY_BYTES_PER_FIELD,
    FIELD_POLICY_STEERING_FIELDS, IndexCreate, IndexDrop, LossLimits, MergePolicy, SummarySet,
    ValidatorSet, VectorSet, append_only_fixed_for, database_drop_id, merge_policy_steering,
};
pub use doc_version::{DocVersion, StateHash};
pub use error::{Error, Result};
pub use hlc::{HLC_ENCODED_LEN, Hlc, HlcClock, Stamp};
pub use ids::{CollectionId, DECIMAL128_ID_LEN, Decimal128Id, DocId, NodeId};
pub use index_meta::{Enforcement, IndexField, IndexMeta};
pub use oplog::{Issued, MAX_TOKEN_ORIGINS, OpKind, OplogEntry, ResumeToken};
pub use origin::{Epoch, Origin};
pub use partial::{PartialFilter, PartialOp, PartialView};
pub use record::{DocRecord, Place, document_of_body};
pub use summary_meta::{SummaryCompactionConfig, SummaryConfig, SummaryProviderConfig};
pub use swap::{
    CollectionBind, CollectionReplacedDetail, MAX_PHYSICAL_NAME_LEN, OutCell, OutLoss,
    RECREATE_NAME_MARK, RegisterDecodeError, RegisterEvent, STAGE_NAME_MARK, StageAbandon,
    StageInfo, StageMeta, is_hidden_name, is_recreation_name, is_stage_name, logical_of_recreation,
    recreation_name, recreation_stamp, reserved_name_without_its_marks, stage_name,
};
pub use validator::{ValidationAction, ValidationLevel, ValidatorSpec};
pub use vector_meta::{ChunkConfig, Metric, ProviderConfig, VectorConfig};
pub use vector_record::{
    ChunkSource, SetHead, SourceVersion, Unstamped, VectorRecord, cosine_with_norms, similarity,
    vector_norm,
};
pub use vector_removal::{RefusalCause, RefusedRow, Removal, RemovalRecord, RemovedRow, SetRank};
pub use version::VersionVector;
