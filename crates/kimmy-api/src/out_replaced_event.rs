//! The `outReplaced` event: a write that a replacing `$out` made late, reported once by each member that holds it.
//!
//! A write addressed to a collection that a replacing `$out` has since replaced is late: the replacement does not hold it. The member
//! that finds the late write records it, and tells its own clients once, when the record enters its state, by an observation that is
//! this member's own and is never replicated. The event names the document and the version that was lost:
//!
//! ```json
//! { "operationType": "outReplaced", "eventId": "or1-…", "name": "orders", "documentKey": {"_id": 1},
//!   "loser": {"stamp": "…"}, "image": {"_id": 1, "v": "late"}, "truncated": false,
//!   "resumeToken": "…", "clusterTime": "…" }
//! ```
//!
//! * `name` is the collection the lost write was addressed to, as a client names it.
//! * `image` is the lost document as the record keeps it, `null` for a lost delete; `truncated` says that a field was left out of it
//!   to fit the record's size limit.
//! * `eventId` is the identity of the report, the same on every member and in every process and build: a consumer that reads several
//!   members' streams discards what it has. It is a function of the name, the document, the place in the document and the lost write's
//!   stamp, so two members that report one lost write give one id.

use kimmy_core::{DocId, OplogEntry, OutLoss, ResumeToken, Stamp};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

/// What every `eventId` of an `outReplaced` starts with. The ids of the other events never start so, and a document event's is a stamp.
pub const OUT_REPLACED_EVENT_ID_PREFIX: &str = "or1-";

/// The operation name a subscription lists to be told of lost writes of a replaced collection.
pub const OUT_REPLACED: &str = "outReplaced";

/// The domain the digest is taken in; changing the encoding below changes this and the prefix.
const DOMAIN: &[u8] = b"kimmydb.outReplaced.v1\0";

fn put_len_prefixed(h: &mut Sha256, bytes: &[u8]) {
    h.update((bytes.len() as u32).to_be_bytes());
    h.update(bytes);
}

/// The `eventId` of the report of the lost write stamped `loser` to document `id` of the collection `collection` (the id of the
/// logical name): SHA-256, never a seeded hasher, over a canonical encoding, as lowercase hex after [`OUT_REPLACED_EVENT_ID_PREFIX`].
///
/// The encoding, in order: the domain; the name's id (8 bytes, big endian); the document key (the BSON bytes of `{_id: <id>}`, so the
/// type of the `_id` is part of it, with a 4-byte length); the place in the document (one byte, `0`, for the whole document, which is
/// all a `document` collection's record names); the loser's stamp (its 10-byte hybrid time, its node's 16 bytes, its epoch's 18).
pub fn out_replaced_event_id(
    collection: kimmy_core::CollectionId,
    id: &DocId,
    loser: &Stamp,
) -> String {
    let document_key = bson::serialize_to_vec(&bson::doc! { "_id": id.to_bson() })
        .expect("a document key is a document");
    let mut h = Sha256::new();
    h.update(DOMAIN);
    h.update(collection.0.to_be_bytes());
    put_len_prefixed(&mut h, &document_key);
    h.update([0u8]);
    h.update(loser.hlc.to_bytes());
    h.update(loser.node.to_bytes());
    h.update(loser.epoch.0);
    let mut out = String::with_capacity(OUT_REPLACED_EVENT_ID_PREFIX.len() + 64);
    out.push_str(OUT_REPLACED_EVENT_ID_PREFIX);
    for byte in h.finalize() {
        out.push_str(&format!("{byte:02x}"));
    }
    out
}

/// A stamp as a client reads it, in the form the webhooks' `eventId` of a document event uses: `hlc-node-epoch`.
fn stamp_text(stamp: &Stamp) -> String {
    format!("{}-{}-{}", stamp.hlc, stamp.node, stamp.epoch.to_hex())
}

/// The record `entry` holds, if it is an `outReplaced` observation of a document that this module can render.
pub fn loss_of(entry: &OplogEntry) -> Option<OutLoss> {
    if entry.kind != kimmy_core::OpKind::OutReplaced || entry.doc_id.is_none() {
        return None;
    }
    bson::deserialize_from_slice(entry.body.as_deref()?).ok()
}

/// Whether `entry` is an observation [`body`] can render: a document key and a body that decodes, naming the collection the entry is of.
pub fn is_renderable(entry: &OplogEntry) -> bool {
    loss_of(entry).is_some_and(|loss| {
        kimmy_core::CollectionId::derive(&loss.db, &loss.name) == entry.collection
    })
}

/// The database and collection name a stream or a subscription names the event by.
pub fn names_of(entry: &OplogEntry) -> Option<(String, String)> {
    loss_of(entry).map(|loss| (loss.db, loss.name))
}

/// Why a webhook event leaves the image out: its receiver keeps no token.
const NO_RECEIVER_TOKEN: &str = "noReceiverToken";

/// What the observation tells, without a resume token: the fields a change stream and a webhook share. With `omit_image` the image is
/// left out and says why (a webhook event that would not fit its payload cap, where an event is never dropped for its size, or one
/// for a receiver that keeps no token): `imageOmitted` and `omittedReason`, with `truncated`, which describes the image, left out too.
pub fn body(entry: &OplogEntry, omit_image: Option<&str>) -> Option<Value> {
    if !is_renderable(entry) {
        return None;
    }
    let id = entry.doc_id.as_ref()?;
    let loss = loss_of(entry)?;
    let mut event = json!({
        "operationType": OUT_REPLACED,
        "eventId": out_replaced_event_id(entry.collection, id, &loss.loser),
        "clusterTime": entry.stamp.hlc.to_string(),
        "name": loss.name,
        "documentKey": { "_id": crate::json::bson_to_json(&id.to_bson()) },
        "loser": { "stamp": stamp_text(&loss.loser) },
    });
    match omit_image {
        Some(reason) => {
            event["imageOmitted"] = json!(true);
            event["omittedReason"] = json!(reason);
        }
        None => {
            event["image"] = match &loss.image {
                Some(bytes) => {
                    let image: bson::Document = bson::deserialize_from_slice(bytes).ok()?;
                    crate::json::document_to_json(&image)
                }
                None => Value::Null,
            };
            event["truncated"] = json!(loss.cut);
        }
    }
    Some(event)
}

/// [`body`] for a webhook receiver that keeps no token: no image.
pub fn body_without_values(entry: &OplogEntry) -> Option<Value> {
    body(entry, Some(NO_RECEIVER_TOKEN))
}

/// The event for `entry`, a change stream's, with the stream's resume token.
pub fn render(entry: &OplogEntry, token: &ResumeToken) -> Option<Value> {
    let mut event = body(entry, None)?;
    event["resumeToken"] = json!(token.encode());
    Some(event)
}

#[cfg(test)]
mod tests {
    use kimmy_core::{CollectionId, Epoch, Hlc, NodeId, OpKind};

    use super::*;
    use crate::conflict_event::PAYLOAD_TOO_LARGE;

    fn loser() -> Stamp {
        Stamp::new(
            Hlc::new(1_795_000_000_000, 3),
            NodeId::from_bytes([0x11; 16]),
            Epoch([0x22; 18]),
        )
    }

    /// An observation of the lost write stamped `loser` to document `id` of `app.orders`, whose post-image is `image`.
    fn told(id: i64, loser: Stamp, image: Option<bson::Document>, cut: bool) -> OplogEntry {
        let loss = OutLoss {
            db: "app".into(),
            name: "orders".into(),
            physical: CollectionId::derive("app", "orders"),
            loser,
            image: image.map(|image| bson::serialize_to_vec(&image).unwrap()),
            cut,
        };
        OplogEntry {
            stamp: Stamp::new(
                Hlc::new(1_795_000_000_500, 0),
                NodeId::from_bytes([0x33; 16]),
                Epoch::ZERO,
            ),
            kind: OpKind::OutReplaced,
            collection: CollectionId::derive("app", "orders"),
            doc_id: Some(DocId::Int64(id)),
            body: Some(bson::serialize_to_vec(&loss).unwrap()),
            meta: None,
        }
    }

    /// The format is a promise to every consumer that deduplicates on it: these strings were computed by an independent implementation
    /// (SHA-256 over the encoding in `out_replaced_event_id`'s doc, in Python) and must never change without a new version prefix.
    #[test]
    fn the_event_id_is_a_fixed_function_of_what_it_names() {
        assert_eq!(
            out_replaced_event_id(CollectionId(7), &DocId::Int64(1), &loser()),
            "or1-515dbcecb3dce95313a673590dcb8fd4c4831b17ce52140c92bd6327bc9a83f5"
        );
        assert_eq!(
            out_replaced_event_id(CollectionId(7), &DocId::Int64(2), &loser()),
            "or1-f2c22a2e8a4629328b2cb285d42e26c793f3d24c21065ef5b39b0661bccfe6b3",
            "another document, another id"
        );
        let mut later = loser();
        later.hlc = Hlc::new(1_795_000_000_000, 4);
        assert_eq!(
            out_replaced_event_id(CollectionId(7), &DocId::Int64(1), &later),
            "or1-d9599f2d88a0082322c37db3ebedc28cf763b4df980d97239d52b0c1822bc589",
            "another lost write, another id"
        );
    }

    #[test]
    fn every_part_of_what_the_event_id_names_changes_it_and_the_id_is_no_conflict_id() {
        let base = out_replaced_event_id(CollectionId(1), &DocId::Int64(1), &loser());
        assert_ne!(
            base,
            out_replaced_event_id(CollectionId(2), &DocId::Int64(1), &loser()),
            "the name"
        );
        assert_ne!(
            base,
            out_replaced_event_id(CollectionId(1), &DocId::String("1".into()), &loser()),
            "the type of the _id is part of it"
        );
        let mut other_node = loser();
        other_node.node = NodeId::from_bytes([0x12; 16]);
        assert_ne!(
            base,
            out_replaced_event_id(CollectionId(1), &DocId::Int64(1), &other_node),
            "the node"
        );
        let mut other_epoch = loser();
        other_epoch.epoch = Epoch([0x23; 18]);
        assert_ne!(
            base,
            out_replaced_event_id(CollectionId(1), &DocId::Int64(1), &other_epoch),
            "the epoch"
        );
        assert!(base.starts_with(OUT_REPLACED_EVENT_ID_PREFIX));
        assert!(!base.starts_with(crate::conflict_event::CONFLICT_EVENT_ID_PREFIX));
        assert_eq!(base.len(), OUT_REPLACED_EVENT_ID_PREFIX.len() + 64);
    }

    /// The event names the name, the document, the lost write and the image, and is the same event whichever member's observation it is
    /// made from: the id is a function of the loss, never of the entry that told it.
    #[test]
    fn the_event_tells_the_lost_write_and_its_id_is_the_same_whichever_member_tells_it() {
        let image = bson::doc! { "_id": 1_i64, "v": "late" };
        let one = told(1, loser(), Some(image.clone()), false);
        let mut another = one.clone();
        another.stamp =
            Stamp::new(Hlc::new(1_795_000_009_000, 0), NodeId::from_bytes([0x44; 16]), Epoch::ZERO);
        let a = body(&one, None).expect("an event");
        let b = body(&another, None).expect("an event");
        assert_eq!(a["eventId"], b["eventId"], "two members' observations of one loss: one id");
        assert_eq!(a["operationType"], "outReplaced");
        assert_eq!(a["name"], "orders");
        assert_eq!(a["documentKey"], json!({ "_id": 1 }));
        assert_eq!(a["image"], json!({ "_id": 1, "v": "late" }));
        assert_eq!(a["truncated"], false);
        assert_eq!(a["loser"]["stamp"].as_str().unwrap(), stamp_text(&loser()));
        assert_eq!(a["clusterTime"].as_str().unwrap(), one.stamp.hlc.to_string());
        assert_ne!(a["clusterTime"], b["clusterTime"], "the time is the observation's own");
        let token = ResumeToken::from_stamp(one.stamp);
        let streamed = render(&one, &token).unwrap();
        assert_eq!(streamed["resumeToken"].as_str().unwrap(), token.encode());
    }

    #[test]
    fn a_lost_delete_has_no_image_and_a_cut_image_says_so() {
        let delete = body(&told(2, loser(), None, false), None).unwrap();
        assert_eq!(delete["image"], Value::Null, "{delete}");
        assert_eq!(delete["truncated"], false);
        let cut = body(&told(3, loser(), Some(bson::doc! { "_id": 3_i64 }), true), None).unwrap();
        assert_eq!(cut["truncated"], true, "{cut}");
    }

    #[test]
    fn an_omitted_image_says_why_and_keeps_the_id() {
        let entry = told(1, loser(), Some(bson::doc! { "_id": 1_i64 }), true);
        let full = body(&entry, None).unwrap();
        let left_out = body(&entry, Some(PAYLOAD_TOO_LARGE)).unwrap();
        assert_eq!(left_out["imageOmitted"], true);
        assert_eq!(left_out["omittedReason"], "payloadTooLarge");
        assert!(
            left_out.get("image").is_none() && left_out.get("truncated").is_none(),
            "{left_out}"
        );
        assert_eq!(left_out["eventId"], full["eventId"]);
        let bare = body_without_values(&entry).unwrap();
        assert_eq!(bare["omittedReason"], "noReceiverToken");
    }

    /// Only an observation of a document whose body names the collection it is of can be told.
    #[test]
    fn an_observation_that_cannot_be_read_is_not_renderable() {
        let good = told(1, loser(), None, false);
        assert!(is_renderable(&good));
        let mut no_key = good.clone();
        no_key.doc_id = None;
        assert!(!is_renderable(&no_key), "no document key");
        let mut garbled = good.clone();
        garbled.body = Some(vec![1, 2, 3]);
        assert!(!is_renderable(&garbled), "a body that does not decode");
        let mut elsewhere = good.clone();
        elsewhere.collection = CollectionId(1);
        assert!(
            !is_renderable(&elsewhere),
            "names that derive another collection than the entry's"
        );
        let mut record = good.clone();
        record.kind = OpKind::OutLossRecord;
        assert!(!is_renderable(&record), "the record itself is not the observation");
        assert!(
            body(&record, None).is_none()
                && render(&record, &ResumeToken::from_stamp(good.stamp)).is_none()
        );
    }
}
