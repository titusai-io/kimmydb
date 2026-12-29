//! Index definitions.
//!
//! Lives in `kimmy-core` because both `kimmy-storage` (which maintains index
//! entries) and `kimmy-query` (which plans against them) need this shape, and
//! neither should depend on the other.

use bson::Document;
use serde::{Deserialize, Serialize};

use crate::hlc::Stamp;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct IndexMeta {
    /// Derived from [`Self::name`], so every node agrees.
    ///
    /// Index entries are keyed by this, and an index definition replicates
    /// between nodes — so a node-local counter would mean node A's index 1 and
    /// node B's index 1 keying the same storage while describing different
    /// indexes. The same failure as node-local collection ids
    /// ([ADR-031](../../../docs/decisions.md)), one level down.
    pub id: u32,
    pub name: String,
    pub fields: Vec<IndexField>,
    pub unique: bool,
    /// How `unique` is enforced once the node has peers. Ignored when
    /// `unique` is false.
    pub enforcement: Enforcement,
    /// Whether any indexed field has ever held an array — or a path that fans
    /// out through one — in this collection.
    ///
    /// Observed on the write path and at backfill, in the same transaction as
    /// the index entries. **One-way:** clearing it safely would require proving
    /// no document still holds an array, which is a full scan for the sake of a
    /// planner hint. A node-local observation that converges because the data
    /// does; while nodes disagree, each plans correctly over the documents it
    /// holds.
    ///
    /// Why the planner cares: different array elements may satisfy each end of
    /// a range — `{a: [2, 0]}` matches `{$gte: 1, $lte: 1}` — so a two-sided
    /// key range is only sound when no document contributes more than one key.
    /// `false` here is what licenses using both bounds.
    pub multikey: bool,
    /// Delete a document this many seconds after the indexed date.
    ///
    /// `None` is an ordinary index. `Some(n)` additionally makes the index a
    /// **TTL** index: a background pass range-scans it for entries older than
    /// `n` seconds and deletes the documents behind them. The index is both the
    /// policy and the mechanism, which is what keeps expiry proportional to the
    /// number of *expired* documents rather than to the size of the collection.
    ///
    /// **`i64` deliberately, not `u64`.** This crosses two format boundaries —
    /// JSON in the collection metadata and BSON in the replicated
    /// [`crate::IndexCreate`] — and BSON cannot hold a `u64` above `i64::MAX`.
    /// Letting the encoder decide has cost this project a replication outage
    /// twice (ADR-031, and the `NodeId` BSON encoding defect fixed in 0.10.0 — #128),
    /// so the representation is chosen here rather than inherited. Validated
    /// positive where an index is created.
    ///
    /// Only meaningful on a single-field index over a date, which is enforced
    /// at creation.
    pub expire_after_secs: Option<i64>,
    /// Index only the documents matching this filter, as `find` reads it: a
    /// `Decimal128` at a filtered path is decided by its exact value like any
    /// number (ADR-238; [ADR-185](../../../docs/decisions.md) held such a
    /// document whatever the filter said, until the comparator could place it).
    ///
    /// `None` indexes everything. `Some(_)` makes it a **partial** index, and
    /// the planner may then use it only for a query provably contained by the
    /// filter — see [`crate::PartialFilter`], whose deliberately small language
    /// is what makes that containment a decision rather than a guess.
    ///
    /// A *sparse* index is this with `{field: {$exists: true}}`, which is why
    /// there is no separate `sparse` flag: MongoDB treats partial as
    /// superseding sparse and so does this.
    ///
    /// Stored as the filter document, and it crosses two boundaries: BSON in
    /// the replicated [`crate::IndexCreate`], and JSON in the collection
    /// metadata. Both keep every type (ADR-182). The JSON is **canonical**
    /// Extended JSON (`{"$numberLong": "5"}`, `{"$binary": ...}`), written by
    /// [`stored_filter`]. It used to be the relaxed form, which read a small
    /// `Int64` back as an `Int32` and a generic `Binary` back as an array, so
    /// the filter every member held and built from was not the filter the
    /// client wrote.
    #[serde(with = "stored_filter")]
    pub partial_filter: Option<Document>,
    /// The stamp of the create that produced *this* index, at its origin:
    /// the stamp of the `CreateIndex` entry a local create minted, or the
    /// stamp of the entry a replicated one arrived on.
    ///
    /// Two things need it, and neither can be decided without it (ADR-132).
    /// A replayed `DropIndex` has to know which incarnation it was aimed at,
    /// or a drop re-served after a recreation of the same name removes the
    /// newer index — the collection-level problem `CollectionMeta::created`
    /// and `incarnation_floor` already solve one level up. And two members
    /// that created one name with different definitions during a partition
    /// have to agree on a winner, which is the later stamp, exactly as two
    /// concurrent writes to one document do ([`Stamp::wins_over`], ADR-020).
    ///
    /// `None` while a local create is being built, before its stamp is minted
    /// under the writer; a stored, replicated or restored definition carries
    /// one. A `None` reads as *older than every drop and every rival
    /// definition*: a replayed drop applies to it and a rival definition is
    /// refused rather than resolved (ADR-123), and it is never backfilled from
    /// a local clock, which would sort after drops that genuinely superseded
    /// the index.
    pub created: Option<Stamp>,
}

/// How [`IndexMeta::partial_filter`] crosses serde (ADR-182).
///
/// **Written** as canonical Extended JSON to a human-readable serializer —
/// the collection metadata's JSON — and as the plain document to any other,
/// which is BSON: a `CreateIndex` body and a snapshot page are the bytes they
/// always were. **Read** as the plain document, in whichever form it was
/// written.
pub mod stored_filter {
    use bson::{Bson, Document};
    use serde::{Deserialize, Deserializer, Serialize, Serializer};

    pub fn serialize<S: Serializer>(filter: &Option<Document>, s: S) -> Result<S::Ok, S::Error> {
        if s.is_human_readable() { canonical(filter).serialize(s) } else { filter.serialize(s) }
    }

    /// `filter` as the collection metadata stores it: canonical Extended JSON.
    pub fn canonical(filter: &Option<Document>) -> Option<serde_json::Value> {
        filter.as_ref().map(|filter| Bson::Document(unsigned_nan(filter)).into_canonical_extjson())
    }

    /// `filter` with every NaN replaced by the one quiet NaN. `bson` spells a
    /// NaN by its sign bit (`NaN`, `-NaN`), but every NaN is one value to
    /// `find` and to `cmp`, so a stored or compared definition must not be two
    /// by spelling; the response spells it `NaN` too (`json::bson_to_json`).
    fn unsigned_nan(filter: &Document) -> Document {
        fn bson(value: &Bson) -> Bson {
            match value {
                Bson::Double(f) if f.is_nan() => Bson::Double(f64::NAN),
                Bson::Document(d) => Bson::Document(unsigned_nan(d)),
                Bson::Array(a) => Bson::Array(a.iter().map(bson).collect()),
                other => other.clone(),
            }
        }
        filter.iter().map(|(k, v)| (k.clone(), bson(v))).collect()
    }

    /// `filter` as two definitions are compared by
    /// ([`super::IndexMeta::differences`]): its canonical Extended JSON, with
    /// the top-level fields in sorted order and everything inside them as
    /// written.
    ///
    /// **Key order counts exactly where `find` counts it.** The top level is a
    /// conjunction of per-field predicates (`PartialFilter::parse`), so its
    /// order selects nothing and is sorted away. Inside a field's operand it is
    /// part of the value: `find` compares an embedded document field by field,
    /// in order, so `{k: {a: 1, b: 2}}` and `{k: {b: 2, a: 1}}` select different
    /// documents and are two definitions. An operator document holds exactly
    /// one operator — `PartialFilter::parse` refuses `{size: {$gte: 1, $lt: 5}}`
    /// with "takes one operator", and every definition is parsed before it is
    /// compared — so it has no order of its own to lose. `Document`'s `==`
    /// ignored order at every depth, and a re-create with a nested order
    /// swapped kept the old filter.
    ///
    /// Every number is a string in this form, so the comparison is reflexive
    /// for every value, `NaN` included, where `Bson`'s own `==` is `f64`'s. The
    /// one pair `Bson`'s `==` called equal and this does not is `0.0` against
    /// `-0.0`, which the store holds as two values.
    pub fn compared(filter: &Option<Document>) -> Option<String> {
        filter.as_ref().map(|filter| {
            let mut fields: Vec<(&String, &Bson)> = filter.iter().collect();
            fields.sort_by(|a, b| a.0.cmp(b.0));
            let sorted: Document =
                fields.into_iter().map(|(k, v)| (k.clone(), v.clone())).collect();
            Bson::Document(unsigned_nan(&sorted)).into_canonical_extjson().to_string()
        })
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<Option<Document>, D::Error> {
        Option::<Document>::deserialize(d)
    }
}

/// How far a unique constraint reaches.
///
/// Uniqueness is a *global* invariant — deciding whether a write is legal
/// requires knowing what every other node is concurrently doing. It is
/// provably not maintainable without coordination (Bailis et al.,
/// "Coordination Avoidance in Database Systems", VLDB 2014: uniqueness is not
/// I-confluent). So a leaderless, always-available cluster cannot both accept
/// writes on every node during a partition *and* guarantee uniqueness.
///
/// Rather than pretend otherwise, the reach is an explicit per-index choice.
///
/// Note that `_id` needs none of this: two nodes inserting the same `_id`
/// collide on the same key and last-writer-wins converges them to a single
/// document, so primary-key uniqueness holds by construction.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Enforcement {
    /// Enforced on the node that accepts the write.
    ///
    /// Two nodes can still accept conflicting writes during a partition. Those
    /// violations are **detected after merge and reported**, not prevented —
    /// which is a real limitation, but a visible one rather than silent
    /// corruption. This is the default because it preserves availability.
    #[default]
    Local,
    /// Enforced cluster-wide by reserving the value at the node that owns its
    /// hash before committing.
    ///
    /// Still leaderless — per-key coordination is not a cluster leader — but
    /// writes to this index become unavailable while its owning node is
    /// unreachable. Planned for M4; rejected at index-creation time until then.
    Coordinated,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct IndexField {
    /// Dot path into the document, e.g. `"address.city"`.
    pub path: String,
    pub descending: bool,
}

impl IndexField {
    pub fn ascending(path: impl Into<String>) -> Self {
        Self { path: path.into(), descending: false }
    }

    pub fn descending(path: impl Into<String>) -> Self {
        Self { path: path.into(), descending: true }
    }
}

impl IndexMeta {
    /// Whether this index holds only some of the collection.
    pub fn is_partial(&self) -> bool {
        self.partial_filter.is_some()
    }

    /// The parsed partial filter, if there is one.
    ///
    /// Parsed on use rather than stored parsed: the document form is what
    /// serialises. Validation happened at index creation, but under that
    /// build's rules, so a failure here is either stored metadata that was
    /// tampered with or a filter an earlier build accepted and this one
    /// refuses, such as one holding a `Decimal128` from before parsing
    /// refused it. A caller decides what the index does meanwhile; TTL expiry
    /// skips it (ADR-181).
    pub fn partial(&self) -> Option<crate::Result<crate::PartialFilter>> {
        self.partial_filter.as_ref().map(crate::PartialFilter::parse)
    }

    /// [`Self::partial`] to ask whether a document belongs in the index, which copies no value.
    pub fn membership(&self) -> Option<crate::Result<crate::PartialView<'_>>> {
        self.partial_filter.as_ref().map(crate::PartialView::parse)
    }

    /// Whether this index expires documents.
    pub fn is_ttl(&self) -> bool {
        self.expire_after_secs.is_some()
    }

    /// The dot path a TTL index reads its date from.
    ///
    /// Single-field is enforced where an index is created, so a TTL index has
    /// exactly one field and this is it.
    pub fn ttl_path(&self) -> Option<&str> {
        if !self.is_ttl() {
            return None;
        }
        self.fields.first().map(|f| f.path.as_str())
    }

    /// The id of an index called `name`, on every node, without coordination.
    ///
    /// Same reasoning as [`crate::CollectionId::derive`] and the same hash
    /// family, narrowed to 32 bits because that is the width index-entry keys
    /// use. Index names are unique within a collection, so the input is already
    /// the right identity — the id is only a shorter way to write it.
    ///
    /// 32 bits is a much smaller space than the collection id's 64, but the
    /// population is far smaller too: collisions are between indexes *on one
    /// collection*, where a handful is typical. Checked at creation rather than
    /// assumed, since two indexes sharing entries would be unrecoverable.
    pub fn derive_id(name: &str) -> u32 {
        const OFFSET: u32 = 0x811c_9dc5;
        const PRIME: u32 = 0x0100_0193;

        let mut hash = OFFSET;
        for byte in name.as_bytes() {
            hash ^= u32::from(*byte);
            hash = hash.wrapping_mul(PRIME);
        }
        hash
    }

    /// Which parts of two definitions under one name disagree.
    ///
    /// Empty means the two describe the same index, so a creation that meets
    /// it is a re-delivery rather than a conflict. Each part is named
    /// separately so an error can say which one moved — "different fields"
    /// used to be reported for a changed TTL too, which sent the reader to
    /// look at the one thing that had not changed.
    ///
    /// Deliberately not `PartialEq`, and the exclusions are exactly three:
    /// `id` is derived from the name and so is equal by construction,
    /// `multikey` is a node-local observation of the documents rather than
    /// part of the definition, and `created` is the stamp that *decides* a
    /// conflict rather than a term in it. Everything else is compared,
    /// `enforcement` included — which cannot differ today, because
    /// [`Enforcement::Coordinated`] is refused where an index is created, but
    /// which is part of the definition the moment it can be, and would
    /// otherwise make two genuinely different definitions read as one and
    /// never resolve.
    pub fn differences(&self, other: &IndexMeta) -> Vec<&'static str> {
        let mut differs = Vec::new();
        if self.fields != other.fields {
            differs.push("field list");
        }
        if self.unique != other.unique {
            differs.push("unique flag");
        }
        if self.enforcement != other.enforcement {
            differs.push("enforcement");
        }
        if self.expire_after_secs != other.expire_after_secs {
            differs.push("expireAfterSeconds");
        }
        // By the encoding the store writes, not by `Document`'s `==`, which is
        // `f64`'s and so not reflexive: a filter holding `NaN` differed from
        // itself, and the identical definition created twice was refused as a
        // conflict — and between two members settled by supersede rather than
        // by the stamp merge an identical definition gets. And with key order
        // counted where `find` counts it (`stored_filter::compared`).
        if stored_filter::compared(&self.partial_filter)
            != stored_filter::compared(&other.partial_filter)
        {
            differs.push("partialFilterExpression");
        }
        differs
    }

    /// Conventional Mongo-style name, e.g. `age_1_name_-1`.
    pub fn default_name(fields: &[IndexField]) -> String {
        fields
            .iter()
            .map(|f| format!("{}_{}", f.path, if f.descending { -1 } else { 1 }))
            .collect::<Vec<_>>()
            .join("_")
    }

    pub fn paths(&self) -> impl Iterator<Item = &str> {
        self.fields.iter().map(|f| f.path.as_str())
    }
}

/// ADR-182: the partial filter keeps its types in the store, and the wire is
/// the bytes it always was.
#[cfg(test)]
mod stored_filter_tests {
    use super::*;
    use bson::{Binary, Bson, doc, spec::BinarySubtype};

    fn filter() -> Document {
        doc! {
            "k": Bson::Binary(Binary { subtype: BinarySubtype::Generic, bytes: vec![1, 2] }),
            "n": { "$gte": 5_i64 },
        }
    }

    fn index(partial_filter: Option<Document>) -> IndexMeta {
        IndexMeta {
            id: IndexMeta::derive_id("f"),
            name: "f".into(),
            fields: vec![IndexField::ascending("x")],
            unique: false,
            enforcement: Enforcement::Local,
            multikey: false,
            expire_after_secs: None,
            partial_filter,
            created: None,
        }
    }

    #[test]
    fn the_store_keeps_every_type_of_a_filter() {
        let text = serde_json::to_string(&index(Some(filter()))).unwrap();
        assert!(text.contains("$binary") && text.contains("$numberLong"), "canonical: {text}");
        let back: IndexMeta = serde_json::from_str(&text).unwrap();
        assert_eq!(back.partial_filter, Some(filter()));
    }

    /// `IndexMeta` as it was before ADR-182, field for field, without the
    /// store's encoding of the filter.
    ///
    /// Its limit: a field added later to both `IndexMeta` and this mirror
    /// keeps the test green while the wire changes. It proves that ADR-182
    /// changed nothing on the wire; it does not guard a later change to the
    /// wire, which needs a byte test of its own.
    #[derive(Serialize)]
    struct Before {
        id: u32,
        name: String,
        fields: Vec<IndexField>,
        unique: bool,
        enforcement: Enforcement,
        multikey: bool,
        expire_after_secs: Option<i64>,
        partial_filter: Option<Document>,
        created: Option<Stamp>,
    }

    #[test]
    fn the_replicated_body_is_the_bytes_it_always_was() {
        // BSON reports itself not human-readable, so a `CreateIndex` body and
        // a snapshot page carry the filter exactly as before.
        let now = index(Some(filter()));
        let before = Before {
            id: now.id,
            name: now.name.clone(),
            fields: now.fields.clone(),
            unique: now.unique,
            enforcement: now.enforcement,
            multikey: now.multikey,
            expire_after_secs: now.expire_after_secs,
            partial_filter: now.partial_filter.clone(),
            created: now.created,
        };
        assert_eq!(bson::serialize_to_vec(&now).unwrap(), bson::serialize_to_vec(&before).unwrap());
    }
    #[test]
    fn a_filter_is_the_same_definition_as_itself_whatever_it_holds() {
        // `differences` is the idempotence check, and it compared filters with
        // `Document`'s `==`, which is `f64`'s: `NaN != NaN`, so the identical
        // definition created twice was refused as a conflict. Now compared by
        // the encoding the store writes.
        for filter in [
            doc! { "k": f64::NAN },
            doc! { "k": { "$gte": f64::NAN } },
            doc! { "k": [1, f64::NAN] },
            doc! { "k": { "inner": f64::NAN } },
            doc! { "k": f64::INFINITY, "j": f64::NEG_INFINITY },
            filter(),
        ] {
            let (a, b) = (index(Some(filter.clone())), index(Some(filter.clone())));
            assert!(a.differences(&b).is_empty(), "{filter} differs from itself");
        }
    }

    #[test]
    fn every_nan_is_one_stored_value_whatever_its_sign_bit() {
        let negative = f64::from_bits(f64::NAN.to_bits() | (1 << 63));
        assert!(negative.is_nan() && negative.is_sign_negative());
        let (plain, signed) =
            (doc! { "k": { "$gte": f64::NAN } }, doc! { "k": { "$gte": negative } });
        assert_eq!(
            stored_filter::canonical(&Some(plain.clone())),
            stored_filter::canonical(&Some(signed.clone()))
        );
        let stored = stored_filter::canonical(&Some(signed.clone())).unwrap().to_string();
        assert!(stored.contains("\"NaN\"") && !stored.contains("-NaN"), "{stored}");
        assert!(index(Some(plain)).differences(&index(Some(signed))).is_empty());
        // The infinities keep their sign.
        let inf =
            stored_filter::canonical(&Some(doc! { "a": f64::INFINITY, "b": f64::NEG_INFINITY }))
                .unwrap()
                .to_string();
        assert!(inf.contains("\"Infinity\"") && inf.contains("\"-Infinity\""), "{inf}");
    }

    #[test]
    fn filters_the_store_holds_as_different_values_are_different_definitions() {
        // The other direction, so a comparison that answered "the same" for
        // every pair could not pass the test above.
        let differs = |a: &Document, b: &Document| {
            index(Some(a.clone())).differences(&index(Some(b.clone())))
        };
        for (a, b) in [
            (doc! { "k": f64::NAN }, doc! { "k": 1.5 }),
            // What a build before ADR-182 stored for a `NaN`.
            (doc! { "k": f64::NAN }, doc! { "k": Bson::Null }),
            (doc! { "k": 5_i32 }, doc! { "k": 5_i64 }),
            // The one pair `Bson`'s `==` called equal: the store holds two values.
            (doc! { "k": 0.0 }, doc! { "k": -0.0 }),
        ] {
            assert_eq!(differs(&a, &b), ["partialFilterExpression"], "{a} against {b}");
        }
        assert_eq!(
            index(Some(doc! { "k": 1 })).differences(&index(None)),
            ["partialFilterExpression"],
            "a partial index against a full one"
        );
        // Key order at the top level is not a difference: it is a conjunction.
        assert!(differs(&doc! { "a": 1, "b": 2 }, &doc! { "b": 2, "a": 1 }).is_empty());
    }

    #[test]
    fn a_nested_key_order_is_part_of_the_definition() {
        // Inside a field's operand, order is part of the value, as `find`
        // compares it; at the top level it is not. Both halves, so neither a
        // comparison that ignored order everywhere nor one that counted it
        // everywhere could pass.
        let differs = |a: Document, b: Document| index(Some(a)).differences(&index(Some(b)));
        for (a, b) in [
            (doc! { "k": { "a": 1, "b": 2 } }, doc! { "k": { "b": 2, "a": 1 } }),
            (
                doc! { "k": { "$eq": { "a": 1, "b": 2 } } },
                doc! { "k": { "$eq": { "b": 2, "a": 1 } } },
            ),
            (
                doc! { "k": { "$gte": { "a": 1, "b": 2 } } },
                doc! { "k": { "$gte": { "b": 2, "a": 1 } } },
            ),
            (doc! { "k": [{ "a": 1, "b": 2 }] }, doc! { "k": [{ "b": 2, "a": 1 }] }),
        ] {
            assert_eq!(
                differs(a.clone(), b.clone()),
                ["partialFilterExpression"],
                "{a} against {b}"
            );
        }
        for (a, b) in [
            (doc! { "x": 1, "k": { "a": 1, "b": 2 } }, doc! { "k": { "a": 1, "b": 2 }, "x": 1 }),
            (
                doc! { "y": { "$gt": 5 }, "x": { "$exists": true } },
                doc! { "x": { "$exists": true }, "y": { "$gt": 5 } },
            ),
        ] {
            assert!(
                differs(a.clone(), b.clone()).is_empty(),
                "{a} against {b}: the top level is a conjunction"
            );
        }
        // What leaves an operator document nothing to sort: it cannot hold two.
        let two = doc! { "size": { "$gte": 1, "$lt": 5 } };
        let refused = crate::PartialFilter::parse(&two).expect_err("two operators on one field");
        assert!(refused.to_string().contains("takes one operator"), "{refused}");
    }
}
