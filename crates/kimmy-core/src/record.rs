//! The stored form of a document.

use crate::hlc::Stamp;

/// A document as it lives on disk.
///
/// Deletes are represented as records with `deleted = true` rather than by
/// removing the key. A tombstone is required so that a delete can still beat a
/// concurrent insert that arrives from a peer *after* the delete replicated —
/// without one, the insert would look like a brand-new document and the delete
/// would silently undo itself.
/// **Deliberately not `Serialize`/`Deserialize`.** Nothing serialized this — the
/// whole workspace, tests included, compiles without the derives — and having
/// them was a trap rather than a convenience: `body` is a bare `Vec<u8>`, which
/// serde encodes as a BSON array of int32s, so anything that started putting a
/// `DocRecord` on the wire would silently pay twelve bytes per byte. That is the
/// defect just removed from `OplogEntry::body` and `SnapshotDoc::body`.
///
/// Without the derives it is a compile error instead of a quiet cost. If one is
/// ever genuinely needed on the wire, add `#[serde(with = "serde_bytes")]` to
/// `body` in the same change.
///
/// Storage does not want them either: it writes this through its own binary
/// codec (`kimmy_storage::codec::encode_doc_record`), which has always stored
/// the body as raw bytes.
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct DocRecord {
    /// When and where this version was written. Drives last-writer-wins.
    pub stamp: Stamp,
    /// Tombstone flag.
    pub deleted: bool,
    /// BSON-encoded document body. Empty when `deleted`, **except for the tombstone of a `field` collection**, whose
    /// body is exactly the document `{_id: <id>}` ([`DocRecord::field_tombstone`]): the merge state of a deleted
    /// document keeps no `_id` (the join drops the cells of a dead life), and a member that is to name the document
    /// in an entry of its own (a loss record) must be able to, whichever route its state came by. Nothing reads the
    /// body of a tombstone as a document: [`DocRecord::document`] returns `None` for it.
    pub body: Vec<u8>,
    /// The merge state of a `field` collection's document, in the compact form (a tombstone
    /// keeps it: the version vector runs through deletes). `None` for a `document`
    /// collection, whose record is the version 1 bytes it always was. A record decoded by the
    /// body-only reader carries `None` whatever was stored; only the reader that is named
    /// `with_meta` fills it.
    pub meta: Option<Vec<u8>>,
}

/// The document that is stored as `body`, value for value.
///
/// **This, and not `bson::deserialize_from_slice`, for whatever a client stored.** That function goes through `serde`,
/// where a subdocument with a key of extended JSON is taken for the value it would spell: `{"$code": "f()"}` comes back as
/// JavaScript, and `{"$oid": "...", "x": 1}` as an object id without its `x`.
///
/// Nor `Document::try_from(&RawDocument)`, which reads the same values: it copies the bytes of a nested document before it
/// goes into it, at every level, and holds all the copies until it is done. A document of 15 MiB nested 99 deep took 1.5 GB.
/// Here a value is copied once, where it ends up.
pub fn document_of_body(body: &[u8]) -> Result<bson::Document, bson::error::Error> {
    document_of(bson::RawDocument::from_bytes(body)?)
}

fn document_of(raw: &bson::RawDocument) -> Result<bson::Document, bson::error::Error> {
    let mut document = bson::Document::new();
    for field in raw {
        let (key, value) = field?;
        document.insert(key.as_str(), value_of(value)?);
    }
    Ok(document)
}

/// A value read as a [`bson::Bson`], its lists at the length they have.
pub fn value_of(raw: bson::RawBsonRef<'_>) -> Result<bson::Bson, bson::error::Error> {
    use bson::{Bson, RawBsonRef};
    Ok(match raw {
        // The types nearly every field has come first and by themselves: through `Bson::try_from` they take longer.
        RawBsonRef::String(text) => Bson::String(text.to_owned()),
        RawBsonRef::Int32(number) => Bson::Int32(number),
        RawBsonRef::Int64(number) => Bson::Int64(number),
        RawBsonRef::Double(number) => Bson::Double(number),
        RawBsonRef::Boolean(truth) => Bson::Boolean(truth),
        RawBsonRef::ObjectId(id) => Bson::ObjectId(id),
        RawBsonRef::DateTime(time) => Bson::DateTime(time),
        RawBsonRef::Null => Bson::Null,
        RawBsonRef::Document(document) => Bson::Document(document_of(document)?),
        RawBsonRef::Array(values) => {
            // One of one value has no room for more. A vector that grows begins with room for four,
            // which for a list of such lists is most of what it takes.
            let mut values = values.into_iter().map(|value| value_of(value?));
            let Some(first) = values.next().transpose()? else {
                return Ok(Bson::Array(Vec::new()));
            };
            let Some(second) = values.next().transpose()? else {
                return Ok(Bson::Array(vec![first]));
            };
            let mut all = Vec::with_capacity(4);
            all.extend([first, second]);
            for value in values {
                all.push(value?);
            }
            Bson::Array(all)
        }
        RawBsonRef::JavaScriptCodeWithScope(code) => {
            Bson::JavaScriptCodeWithScope(bson::JavaScriptCodeWithScope {
                code: code.code.to_owned(),
                scope: document_of(code.scope)?,
            })
        }
        // It holds no other value, so this copies it once.
        single => Bson::try_from(single)?,
    })
}

impl DocRecord {
    pub fn live(stamp: Stamp, body: Vec<u8>) -> Self {
        Self { stamp, deleted: false, body, meta: None }
    }

    /// A tombstone that names no document: the delete's stamp and an empty body. What a store wrote before a tombstone kept its `_id`
    /// holds, and what is written where the `_id` is not at hand.
    pub fn tombstone(stamp: Stamp) -> Self {
        Self { stamp, deleted: true, body: Vec::new(), meta: None }
    }

    /// The tombstone of the document `id`, whatever its collection's merge policy: the delete's stamp and a body of exactly
    /// `{_id: <id>}`, never more (a tombstone that kept a document would be read as one by whatever finds a non-empty body).
    pub fn tombstone_of(stamp: Stamp, id: &crate::DocId) -> Self {
        let mut body = bson::Document::new();
        body.insert("_id", id.to_bson());
        let body = bson::serialize_to_vec(&body).expect("a document of one id serializes");
        Self { stamp, deleted: true, body, meta: None }
    }

    /// A tombstone of a `field` collection: [`DocRecord::tombstone_of`], which every collection's tombstone now is.
    pub fn field_tombstone(stamp: Stamp, id: &crate::DocId) -> Self {
        Self::tombstone_of(stamp, id)
    }

    /// The `_id` a tombstone keeps, if it keeps one: `None` for a record that is live, for a tombstone written before tombstones kept
    /// it (its body is empty), and for a body that is not `{_id: ...}`.
    pub fn tombstone_id(&self) -> Option<crate::DocId> {
        if !self.deleted || self.body.is_empty() {
            return None;
        }
        let doc = document_of_body(&self.body).ok()?;
        if doc.len() != 1 {
            return None;
        }
        crate::DocId::try_from_bson(doc.get("_id")?).ok()
    }

    /// The `_id` of this record whether it is live (read from its document) or a tombstone that keeps one: what a
    /// field tombstone written over it must keep.
    pub fn id_for_tombstone(&self) -> Option<crate::DocId> {
        if self.deleted {
            return self.tombstone_id();
        }
        let doc = document_of_body(&self.body).ok()?;
        crate::DocId::try_from_bson(doc.get("_id")?).ok()
    }

    /// The record with the merge state `meta` (compact bytes) attached.
    pub fn with_meta(mut self, meta: Vec<u8>) -> Self {
        self.meta = Some(meta);
        self
    }

    pub fn is_live(&self) -> bool {
        !self.deleted
    }

    /// Decode the body, or `None` for a tombstone.
    pub fn document(&self) -> crate::Result<Option<bson::Document>> {
        if self.deleted {
            return Ok(None);
        }
        Ok(Some(document_of_body(&self.body)?))
    }

    /// Resolve a conflict between this record and an incoming one.
    ///
    /// Returns the winner under last-writer-wins. This is the single place the
    /// merge rule lives; replication, local writes, and repair all route
    /// through it so they cannot disagree.
    pub fn merge(self, incoming: DocRecord) -> DocRecord {
        if incoming.stamp.wins_over(&self.stamp) { incoming } else { self }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Epoch;
    use crate::hlc::Hlc;
    use crate::ids::NodeId;

    fn stamp(ms: u64, n: u8) -> Stamp {
        Stamp::new(Hlc::new(ms, 0), NodeId::from_bytes([n; 16]), Epoch::ZERO)
    }

    fn rec(ms: u64, n: u8, body: &str) -> DocRecord {
        DocRecord::live(stamp(ms, n), body.as_bytes().to_vec())
    }

    /// A value of each type there is, at the top, in a document and in an array, bit for bit.
    #[test]
    fn a_body_is_read_value_for_value_whatever_its_types() {
        use bson::{Bson, spec::BinarySubtype};
        let of_a_type = vec![
            Bson::Double(-0.0),
            Bson::Double(f64::from_bits(0x7ff8_0000_0000_0123)),
            Bson::String("a\u{0}\u{10ffff}".into()),
            Bson::String(String::new()),
            Bson::Array(vec![]),
            Bson::Document(bson::doc! { "$oid": "x", "$code": 1 }),
            Bson::Boolean(true),
            Bson::Boolean(false),
            Bson::Null,
            Bson::RegularExpression(bson::Regex {
                pattern: "a.*".try_into().unwrap(),
                options: "i".try_into().unwrap(),
            }),
            Bson::JavaScriptCode("f()".into()),
            Bson::JavaScriptCodeWithScope(bson::JavaScriptCodeWithScope {
                code: "f()".into(),
                scope: bson::doc! { "$numberLong": "5" },
            }),
            Bson::Int32(i32::MIN),
            Bson::Int64(i64::MIN),
            Bson::Timestamp(bson::Timestamp { time: u32::MAX, increment: 7 }),
            Bson::Binary(bson::Binary { subtype: BinarySubtype::Uuid, bytes: vec![0, 255] }),
            Bson::ObjectId(bson::oid::ObjectId::new()),
            Bson::DateTime(bson::DateTime::from_millis(i64::MIN)),
            Bson::Symbol("s".into()),
            Bson::Decimal128("1.50".parse().unwrap()),
            Bson::Undefined,
            Bson::MaxKey,
            Bson::MinKey,
        ];
        let mut document = bson::Document::new();
        for (i, value) in of_a_type.iter().enumerate() {
            document.insert(format!("v{i}"), value.clone());
        }
        document.insert("array", of_a_type);
        document.insert("nested", document.clone());
        let body = bson::serialize_to_vec(&document).unwrap();
        let read = document_of_body(&body).unwrap();
        // By their bytes: a NaN equals nothing, and 0.0 equals -0.0.
        assert_eq!(bson::serialize_to_vec(&read).unwrap(), body);
        // Another type of the same number would show in its text.
        assert_eq!(format!("{read:?}"), format!("{document:?}"));
    }

    /// [`document_of_body`] reads what the `bson` crate reads: a fresh document's merge state is built from it (ADR-308).
    #[test]
    fn a_body_is_read_as_the_bson_crate_reads_it() {
        use bson::{Bson, doc};
        let every = [
            Bson::Double(-0.0),
            Bson::Double(f64::INFINITY),
            Bson::String("\u{e9}\0".into()),
            Bson::Document(doc! {}),
            Bson::Document(doc! { "$oid": "674500000000000000000001", "x": 1 }),
            Bson::Array(vec![]),
            Bson::Binary(bson::Binary {
                subtype: bson::spec::BinarySubtype::Uuid,
                bytes: vec![7; 16],
            }),
            Bson::Binary(bson::Binary {
                subtype: bson::spec::BinarySubtype::BinaryOld,
                bytes: vec![1, 2],
            }),
            Bson::Undefined,
            Bson::ObjectId(bson::oid::ObjectId::from_bytes([9; 12])),
            Bson::Boolean(true),
            Bson::DateTime(bson::DateTime::from_millis(-1)),
            Bson::Null,
            Bson::RegularExpression(bson::Regex {
                pattern: "^a".try_into().unwrap(),
                options: "xi".try_into().unwrap(),
            }),
            Bson::JavaScriptCode("f()".into()),
            Bson::JavaScriptCodeWithScope(bson::JavaScriptCodeWithScope {
                code: "g()".into(),
                scope: doc! { "y": [1, { "$code": "f()" }] },
            }),
            Bson::Symbol("s".into()),
            Bson::Int32(-1),
            Bson::Timestamp(bson::Timestamp { time: 3, increment: 4 }),
            Bson::Int64(i64::MIN),
            Bson::Decimal128("1.50".parse().unwrap()),
            Bson::MinKey,
            Bson::MaxKey,
        ];
        let mut document = doc! { "_id": 1 };
        for (n, value) in every.iter().enumerate() {
            document.insert(format!("f{n}"), value.clone());
        }
        document.insert("all", every.to_vec());
        document.insert("deep", doc! { "all": [every.to_vec(), { "b": every.to_vec() }] });
        let body = bson::serialize_to_vec(&document).unwrap();
        let by_the_crate =
            bson::Document::try_from(bson::RawDocument::from_bytes(&body).unwrap()).unwrap();
        let read = document_of_body(&body).unwrap();
        assert_eq!(read, by_the_crate);
        // Equality takes 0.0 for -0.0, and does not look at the order of the keys.
        assert_eq!(format!("{read:?}"), format!("{by_the_crate:?}"));
        assert_eq!(bson::serialize_to_vec(&read).unwrap(), body);

        for len in 0..body.len() {
            assert!(document_of_body(&body[..len]).is_err(), "cut at {len}");
        }
    }

    #[test]
    fn later_write_wins() {
        let a = rec(100, 1, "old");
        let b = rec(200, 1, "new");
        assert_eq!(a.clone().merge(b.clone()).body, b"new");
        // ...and the same result regardless of which side we start from.
        assert_eq!(b.merge(a).body, b"new");
    }

    #[test]
    fn identical_stamps_do_not_flip() {
        let a = rec(100, 1, "first");
        let b = rec(100, 1, "second");
        // Same stamp means the same logical write; re-applying must not change
        // anything, which is what makes oplog replay idempotent.
        assert_eq!(a.clone().merge(b).body, b"first");
    }

    #[test]
    fn tombstone_beats_an_older_insert() {
        let insert = rec(100, 1, "doc");
        let delete = DocRecord::tombstone(stamp(200, 1));
        assert!(insert.merge(delete).deleted);
    }

    #[test]
    fn tombstone_loses_to_a_newer_insert() {
        let delete = DocRecord::tombstone(stamp(100, 1));
        let insert = rec(200, 1, "resurrected");
        assert!(delete.merge(insert).is_live());
    }

    #[test]
    fn merge_is_commutative_across_nodes() {
        // Concurrent writes in the same millisecond on different nodes: the
        // node id decides, and both replicas must reach the same answer.
        let from_node_1 = rec(100, 1, "one");
        let from_node_2 = rec(100, 2, "two");
        let a = from_node_1.clone().merge(from_node_2.clone());
        let b = from_node_2.merge(from_node_1);
        assert_eq!(a, b);
        assert_eq!(a.body, b"two");
    }
}

#[cfg(test)]
mod field_tombstone_tests {
    use super::*;
    use crate::{DocId, Hlc, NodeId};

    fn stamp() -> Stamp {
        Stamp::new(Hlc::new(5, 0), NodeId::from_bytes([1; 16]), crate::Epoch::ZERO)
    }

    #[test]
    fn a_field_tombstone_keeps_the_id_and_exactly_that() {
        for id in [DocId::Int64(7), DocId::String("a".into())] {
            let record = DocRecord::field_tombstone(stamp(), &id);

            assert!(record.deleted, "it is a tombstone");
            let body: bson::Document = bson::deserialize_from_slice(&record.body).unwrap();
            assert_eq!(body.len(), 1, "the body is the id and nothing else: {body:?}");
            assert_eq!(record.tombstone_id(), Some(id), "and the id reads back");
            assert_eq!(record.document().unwrap(), None, "a tombstone is never read as a document");
        }
    }

    #[test]
    fn a_tombstone_of_a_document_keeps_the_id_and_exactly_that_and_hides_the_document() {
        for id in [DocId::Int64(7), DocId::String("a".into())] {
            let record = DocRecord::tombstone_of(stamp(), &id);
            assert!(record.deleted && record.meta.is_none());
            assert_eq!(record.tombstone_id(), Some(id.clone()));
            assert_eq!(record.id_for_tombstone(), Some(id.clone()));
            assert!(!record.is_live(), "it is never read as a document");
            let body: bson::Document = bson::deserialize_from_slice(&record.body).unwrap();
            assert_eq!(body.len(), 1, "the id and nothing else");
        }
    }

    #[test]
    fn a_tombstone_that_names_its_document_and_one_that_names_none_merge_as_tombstones_do() {
        let later = Stamp::new(Hlc::new(200, 0), NodeId::from_bytes([1; 16]), crate::Epoch::ZERO);
        let named = DocRecord::tombstone_of(later, &DocId::Int64(7));
        let bare = DocRecord::tombstone(stamp());
        assert_eq!(bare.clone().merge(named.clone()), named, "the later stamp decides");
        assert_eq!(named.clone().merge(bare), named);
        let newest = Stamp::new(Hlc::new(300, 0), NodeId::from_bytes([1; 16]), crate::Epoch::ZERO);
        let live = DocRecord::live(newest, b"a later write".to_vec());
        assert!(named.merge(live).is_live(), "a later write over it is the write");
    }

    #[test]
    fn a_tombstone_that_names_no_document_keeps_no_id_and_its_body_stays_empty() {
        let record = DocRecord::tombstone(stamp());

        assert!(record.body.is_empty(), "a tombstone that names no document has an empty body");
        assert_eq!(record.tombstone_id(), None);
        assert_eq!(record.id_for_tombstone(), None);
    }

    #[test]
    fn the_id_a_tombstone_written_over_a_record_must_keep_is_read_from_a_live_document_or_a_tombstone()
     {
        let live = DocRecord::live(
            stamp(),
            bson::serialize_to_vec(&bson::doc! { "_id": 3, "x": 1 }).unwrap(),
        );
        assert_eq!(live.id_for_tombstone(), Some(DocId::Int64(3)));
        assert_eq!(live.tombstone_id(), None, "a live record keeps no tombstone id");
        assert_eq!(
            DocRecord::field_tombstone(stamp(), &DocId::Int64(3)).id_for_tombstone(),
            Some(DocId::Int64(3))
        );
    }

    #[test]
    fn a_body_that_is_not_exactly_an_id_is_no_tombstone_id() {
        let mut record = DocRecord::tombstone(stamp());
        record.body = bson::serialize_to_vec(&bson::doc! { "_id": 3, "x": 1 }).unwrap();
        assert_eq!(
            record.tombstone_id(),
            None,
            "a tombstone that kept a document is not trusted to name one"
        );
    }
}
