//! Payloads for schema changes that replicate.
//!
//! Every one of these names its target by **database and collection name**
//! rather than relying on the entry's `collection` id. The id is derived from
//! those names ([`crate::CollectionId::derive`]), so a peer *could* recompute
//! it — but not the reverse: a hash cannot be inverted, so a node receiving
//! `CreateCollection` for a collection it has never heard of would have no way
//! to learn what to call it.
//!
//! # Why an operation each, rather than one metadata snapshot
//!
//! Shipping the whole `CollectionMeta` and merging it last-writer-wins would be
//! simpler, and would lose concurrent index additions: two nodes each adding a
//! *different* index during a partition would produce two whole-metadata
//! values, one of which wins entirely, and one index would silently vanish.
//!
//! Separate operations merge independently, so both survive. The cost is that
//! each one needs its own idempotency rule, which is what
//! `Engine::apply_ddl` provides.

use serde::{Deserialize, Serialize};

use crate::index_meta::IndexMeta;
use crate::summary_meta::SummaryConfig;
use crate::validator::ValidatorSpec;
use crate::vector_meta::VectorConfig;

/// Which collection an operation applies to.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CollectionRef {
    pub db: String,
    pub name: String,
}

impl CollectionRef {
    pub fn new(db: impl Into<String>, name: impl Into<String>) -> Self {
        Self { db: db.into(), name: name.into() }
    }
}

/// How a collection merges concurrent writes to one document (Q7).
///
/// `Field` merges per field (the replicated state travels with the record); `Document` is whole-document
/// last-writer-wins, as before. Chosen at creation and immutable: no DDL changes it. There is
/// deliberately no `Default` impl and no serde default: a stored or replicated definition without
/// the policy is a decode error (a release that introduces it always writes it, and members run one
/// version at a time). [`MergePolicy::DEFAULT`] is what the HTTP create route uses when the request
/// names none.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum MergePolicy {
    Field,
    Document,
}

/// The 2026-11-04 decision, as the steering text states it: the merge state a `field` document
/// carries costs about this many bytes of value per field at [`FIELD_POLICY_STEERING_FIELDS`]
/// fields (L34-B measurement B0). B1 and B2 revise it; the constant is the one place the number
/// lives, and `describe`, the OpenAPI document and the HTTP reference all read it from here.
pub const FIELD_POLICY_BYTES_PER_FIELD: u32 = 45;

/// The document width [`FIELD_POLICY_BYTES_PER_FIELD`] was measured at.
pub const FIELD_POLICY_STEERING_FIELDS: u32 = 20;

/// When to choose which merge policy: shown by `describe` and written in the documentation.
pub fn merge_policy_steering() -> String {
    format!(
        "`field` merges concurrent writes to different fields of one document and keeps every \
         concurrent `$inc`; it stores a merge state with each document, about \
         {FIELD_POLICY_BYTES_PER_FIELD} bytes per field at {FIELD_POLICY_STEERING_FIELDS} fields, \
         so it costs most on documents of many small fields. `document` stores nothing extra and \
         the later write of a whole document wins: choose it for documents that are written whole, \
         for large values and for write-once data. The policy is chosen when the collection is \
         created and cannot be changed."
    )
}

impl MergePolicy {
    /// What a create request that names no policy gets: the ruled default, `field`. The create
    /// paths (the HTTP route, the create command and the implicit `$out` and `$merge` targets) use it.
    pub const DEFAULT: MergePolicy = MergePolicy::Field;

    pub fn as_str(self) -> &'static str {
        match self {
            MergePolicy::Field => "field",
            MergePolicy::Document => "document",
        }
    }

    pub fn parse(text: &str) -> Option<MergePolicy> {
        match text {
            "field" => Some(MergePolicy::Field),
            "document" => Some(MergePolicy::Document),
            _ => None,
        }
    }

    /// The policy a collection of this name really gets: system collections (`__` prefix) and
    /// shadow collections (`*.__vectors`, `*.__summaries`) are always `Document`, whatever was asked.
    pub fn fixed_for(self, name: &str) -> MergePolicy {
        if name.starts_with("__") || crate::summary_meta::is_any_shadow(name) {
            MergePolicy::Document
        } else {
            self
        }
    }
}

/// Whether `append_only` stands for a collection of this name: system collections (`__` prefix)
/// and shadow collections (`*.__vectors`, `*.__summaries`) are never append-only, whatever was asked.
pub fn append_only_fixed_for(append_only: bool, name: &str) -> bool {
    if name.starts_with("__") || crate::summary_meta::is_any_shadow(name) {
        false
    } else {
        append_only
    }
}

impl std::fmt::Display for MergePolicy {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// The loss-record limits of a `field` collection (Step 4): `K` records kept per document and the cut of a record's value
/// in bytes of its compact encoding. Chosen by the creating member, fixed at creation, replicated with it and immutable,
/// exactly as the join retention `R` is, so every member caps and cuts alike; bounds as
/// [`crate::merge_state::JoinOptions::with_loss_limits`] (`4..=64` records, `64..=4096` bytes).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct LossLimits {
    pub cap: u16,
    pub cut_bytes: u32,
}

impl LossLimits {
    /// The defaults of a new collection: the smallest `K` and cut (raisable by configuration, never below).
    pub const DEFAULT: LossLimits = LossLimits {
        cap: crate::merge_state::MIN_LOSS_CAP as u16,
        cut_bytes: crate::merge_state::MIN_LOSS_CUT as u32,
    };

    /// Whether the limits are inside the bounds a collection may be created with.
    pub fn is_valid(&self) -> bool {
        (crate::merge_state::MIN_LOSS_CAP..=crate::merge_state::MAX_LOSS_CAP)
            .contains(&usize::from(self.cap))
            && (crate::merge_state::MIN_LOSS_CUT..=crate::merge_state::MAX_LOSS_CUT)
                .contains(&(self.cut_bytes as usize))
    }
}

/// A collection being created: the body of a `CreateCollection` entry.
///
/// It is a [`CollectionRef`] and, when the collection is created with a validator,
/// that validator, so that the collection and the validator it was created with
/// reach a member in one entry and are applied in one transaction (ADR-257). With no
/// validator the field is absent and the bytes are a `CollectionRef`'s, which an
/// entry written before it, or by a build that does not know it, is read as.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CollectionCreate {
    pub db: String,
    pub name: String,
    /// Always written; absent in a received entry is a decode error.
    pub merge_policy: MergePolicy,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub validator: Option<ValidatorSpec>,
    /// `R`, the join retention of a `field` collection's documents, in milliseconds: how far behind
    /// the newest known HLC deletes and dead lives are kept. Chosen by the creating member (its tombstone
    /// retention), fixed for the life of the creation, replicated with it and immutable, so every member
    /// computes the same horizon. `None` for a `document` collection, which has none.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub join_retention_ms: Option<u64>,
    /// `K` and the cut of the loss records of a `field` collection's documents, with the same rules as `R`: chosen by the
    /// creating member, fixed for the life of the creation, replicated with it, `None` for a `document` collection, and
    /// absent from a received `field` creation is a refusal.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub loss_limits: Option<LossLimits>,
    /// Present when this creation is a swap's stage (ADR-272): a hidden physical collection, created by a
    /// replacing `$out` before it binds the logical name to it. It carries the deadline a binding of the stage may
    /// not pass; the creation's own `merge_policy` is the target's, which the stage inherits. A stage is no kind of
    /// its own: it is created, applied and replicated as a collection is. Absent from every ordinary creation, so the
    /// bytes of an ordinary creation are what they always were.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stage: Option<crate::swap::StageInfo>,
    /// On a swap's stage only: the target's index definitions as they stood when the job began, each with its own `created` stamp and
    /// none of the target's index tombstones (ADR-272). The stage is made with them, empty, on every member, so no row of the job is
    /// staged without them, and a definition keeps the stamp it was made with, so a drop of it made during the job still outranks it.
    /// Empty, and absent from the bytes, on every other creation.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub indexes: Vec<IndexMeta>,
    /// On a swap's stage only: the stamp of the target's validator (its `validator_changed`), which the stage keeps as its own, so that
    /// a change of the target's validator made during the job is judged against the same stamp everywhere. Absent from every other
    /// creation, whose validator is stamped by the creation itself.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub validator_changed: Option<crate::Stamp>,
    /// Whether this collection is append-only (fixed at creation and immutable). Absent from the
    /// bytes when `false`, so ordinary creations keep their existing encoding.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub append_only: bool,
}

/// The reserved collection name a database's drop is filed under (ADR-229).
///
/// A database drop is recorded as the tombstone of a collection with this name
/// in the database, and replicates as an ordinary `DropCollection` entry that
/// names it, so a build that predates the rule decodes, applies, stores and
/// serves it as the drop of a collection it never held. `validate_name` refuses
/// every `__` name, so no client can create a collection that it could stand
/// for.
pub const DATABASE_DROP_NAME: &str = "__dropped_database";

/// The id the tombstone of `db`'s drop is filed under.
pub fn database_drop_id(db: &str) -> crate::CollectionId {
    crate::CollectionId::derive(db, DATABASE_DROP_NAME)
}

/// An index being created on a collection.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct IndexCreate {
    pub db: String,
    pub collection: String,
    /// The full definition, including its derived id.
    ///
    /// The id travels rather than being recomputed on arrival so that a
    /// receiving node cannot disagree with the sender about it — if the
    /// derivation ever changed, entries written by the two builds would still
    /// key alike within one replicated definition.
    pub index: IndexMeta,
}

/// An index being dropped from a collection.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct IndexDrop {
    pub db: String,
    pub collection: String,
    /// Index name. Names are unique within a collection and are what the id is
    /// derived from, so this identifies it exactly.
    pub index: String,
}

/// Auto-embedding being configured, or turned off.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct VectorSet {
    pub db: String,
    pub collection: String,
    /// `None` disables embedding.
    ///
    /// Whether the *stored vectors* are discarded is deliberately not
    /// replicated: it is a local reclamation choice, and a peer that kept its
    /// vectors while another dropped them still converges — the shadow
    /// collection is ordinary data and reconciles through the same anti-entropy
    /// as everything else.
    pub config: Option<VectorConfig>,
}

/// LLM-maintained summary shadows being configured, or turned off.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SummarySet {
    pub db: String,
    pub collection: String,
    /// `None` disables summaries.
    pub config: Option<SummaryConfig>,
}

/// A collection's validator being set, replaced or removed.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ValidatorSet {
    pub db: String,
    pub collection: String,
    /// `None` removes the validator.
    pub validator: Option<ValidatorSpec>,
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Epoch;

    #[test]
    fn a_stage_is_a_creation_with_one_more_key_and_an_ordinary_creation_has_none() {
        let ordinary = CollectionCreate {
            db: "shop".into(),
            name: "orders".into(),
            merge_policy: MergePolicy::Document,
            validator: None,
            join_retention_ms: None,
            loss_limits: None,
            stage: None,
            indexes: Vec::new(),
            validator_changed: None,
            append_only: false,
        };
        let doc: bson::Document =
            bson::deserialize_from_slice(&bson::serialize_to_vec(&ordinary).unwrap()).unwrap();
        assert_eq!(doc.keys().collect::<Vec<_>>(), ["db", "name", "merge_policy"]);

        let append_only = CollectionCreate { append_only: true, ..ordinary.clone() };
        let ao_bytes = bson::serialize_to_vec(&append_only).unwrap();
        let ao_doc: bson::Document = bson::deserialize_from_slice(&ao_bytes).unwrap();
        assert_eq!(
            ao_doc.keys().collect::<Vec<_>>(),
            ["db", "name", "merge_policy", "append_only"]
        );
        assert_eq!(
            bson::deserialize_from_slice::<CollectionCreate>(&ao_bytes).unwrap(),
            append_only
        );

        let stage = CollectionCreate {
            name: "orders.__stg.x".into(),
            stage: Some(crate::StageInfo { deadline: crate::Hlc::new(1_700_000_000_000, 7) }),
            ..ordinary
        };
        let bytes = bson::serialize_to_vec(&stage).unwrap();
        let doc: bson::Document = bson::deserialize_from_slice(&bytes).unwrap();
        assert_eq!(doc.keys().collect::<Vec<_>>(), ["db", "name", "merge_policy", "stage"]);
        assert_eq!(bson::deserialize_from_slice::<CollectionCreate>(&bytes).unwrap(), stage);
    }

    #[test]
    fn a_creation_without_a_policy_does_not_decode() {
        let with = CollectionCreate {
            db: "shop".into(),
            name: "orders".into(),
            merge_policy: MergePolicy::Field,
            validator: None,
            join_retention_ms: Some(86_400_000),
            loss_limits: Some(LossLimits::DEFAULT),
            stage: None,
            indexes: Vec::new(),
            validator_changed: None,
            append_only: false,
        };
        let bytes = bson::serialize_to_vec(&with).unwrap();
        assert_eq!(bson::deserialize_from_slice::<CollectionCreate>(&bytes).unwrap(), with);
        let doc = bson::doc! { "db": "shop", "name": "orders" };
        assert!(
            bson::deserialize_from_slice::<CollectionCreate>(
                &bson::serialize_to_vec(&doc).unwrap()
            )
            .is_err()
        );
        let bad = bson::doc! { "db": "shop", "name": "orders", "merge_policy": "both" };
        assert!(
            bson::deserialize_from_slice::<CollectionCreate>(
                &bson::serialize_to_vec(&bad).unwrap()
            )
            .is_err()
        );
    }

    #[test]
    fn system_and_shadow_names_are_always_document() {
        assert_eq!(MergePolicy::Field.fixed_for("orders"), MergePolicy::Field);
        assert_eq!(MergePolicy::Field.fixed_for("__webhooks"), MergePolicy::Document);
        assert_eq!(MergePolicy::Field.fixed_for("orders.__vectors"), MergePolicy::Document);
        assert_eq!(MergePolicy::Field.fixed_for("orders.__summaries"), MergePolicy::Document);
        assert_eq!(
            MergePolicy::Field.fixed_for("orders.__summaries.__vectors"),
            MergePolicy::Document
        );
        assert!(!append_only_fixed_for(true, "orders.__summaries"));
        assert!(!append_only_fixed_for(true, "orders.__summaries.__vectors"));
        assert!(append_only_fixed_for(true, "orders"));
        assert_eq!(MergePolicy::parse("field"), Some(MergePolicy::Field));
        assert_eq!(MergePolicy::parse("Field"), None);
        assert_eq!(MergePolicy::DEFAULT, MergePolicy::Field);
    }

    #[test]
    fn payloads_round_trip_through_bson() {
        let reference = CollectionRef::new("shop", "orders");
        let bytes = bson::serialize_to_vec(&reference).unwrap();
        assert_eq!(bson::deserialize_from_slice::<CollectionRef>(&bytes).unwrap(), reference);

        let drop =
            IndexDrop { db: "shop".into(), collection: "orders".into(), index: "email_1".into() };
        let bytes = bson::serialize_to_vec(&drop).unwrap();
        assert_eq!(bson::deserialize_from_slice::<IndexDrop>(&bytes).unwrap(), drop);
    }

    fn stamped(created: Option<crate::Stamp>) -> IndexCreate {
        IndexCreate {
            db: "shop".into(),
            collection: "orders".into(),
            index: IndexMeta {
                id: IndexMeta::derive_id("email_1"),
                name: "email_1".into(),
                fields: vec![crate::IndexField::ascending("email")],
                unique: true,
                enforcement: Default::default(),
                multikey: false,
                expire_after_secs: Some(3_600),
                partial_filter: Some(bson::doc! { "email": { "$exists": true } }),
                created,
            },
        }
    }

    #[test]
    fn a_creation_stamp_crosses_the_replicated_bson_boundary() {
        // `Hlc::wall_ms` is a `u64`, and BSON has no unsigned 64-bit type —
        // the hazard `IndexMeta::expire_after_secs` two fields up was chosen
        // to avoid, and which has cost this project a replication outage
        // twice. A `CreateIndex` payload now carries one, so it is asserted
        // rather than assumed: milliseconds since the epoch are four orders
        // of magnitude below the ceiling, and the ceiling itself encodes.
        for wall_ms in [1_756_900_000_000u64, i64::MAX as u64] {
            let stamp = crate::Stamp::new(
                crate::Hlc::new(wall_ms, 7),
                crate::NodeId::generate(),
                Epoch::ZERO,
            );
            let create = stamped(Some(stamp));
            let bytes = bson::serialize_to_vec(&create).expect("a stamped definition must encode");
            let back: IndexCreate = bson::deserialize_from_slice(&bytes).unwrap();
            assert_eq!(back, create, "wall_ms {wall_ms}");
            assert_eq!(back.index.created, Some(stamp));
        }
    }

    #[test]
    fn disabling_vectors_is_distinct_from_never_configuring_them() {
        // `None` has to survive the round trip as `None` rather than collapsing
        // into an absent field, or a replicated disable would be a no-op.
        let off = VectorSet { db: "d".into(), collection: "c".into(), config: None };
        let bytes = bson::serialize_to_vec(&off).unwrap();
        let back: VectorSet = bson::deserialize_from_slice(&bytes).unwrap();
        assert_eq!(back.config, None);
        assert_eq!(back, off);
    }

    #[test]
    fn summary_set_round_trips_on_and_off_through_bson() {
        let on = SummarySet {
            db: "d".into(),
            collection: "chats".into(),
            config: Some(SummaryConfig {
                group_by: Some("conv".into()),
                order_by: None,
                fields: Some(vec!["body".into()]),
                instructions: Some("Be factual.".into()),
                output_schema: Some(bson::doc! {
                    "type": "object",
                    "properties": { "text": { "type": "string" } }
                }),
                provider: crate::SummaryProviderConfig::Profile { name: "fast".into() },
                compaction: crate::SummaryCompactionConfig::default(),
            }),
        };
        let bytes = bson::serialize_to_vec(&on).unwrap();
        assert_eq!(bson::deserialize_from_slice::<SummarySet>(&bytes).unwrap(), on);

        let off = SummarySet { db: "d".into(), collection: "chats".into(), config: None };
        let bytes = bson::serialize_to_vec(&off).unwrap();
        let back: SummarySet = bson::deserialize_from_slice(&bytes).unwrap();
        assert_eq!(back, off);
        assert_eq!(back.config, None);
    }
}
