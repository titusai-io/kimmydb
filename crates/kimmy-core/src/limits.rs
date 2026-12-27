//! The size caps a client write is held to where it is admitted (ADR-250).
//!
//! Checked on the document a client write is about to store and on the `_id` it
//! names; never on what a peer sends, a snapshot carries or a restore reads,
//! which are state already admitted somewhere.

use bson::RawDocument;
use bson::raw::RawBsonRef;

use crate::{DocId, Error, Result};

/// The most bytes a stored document may encode to: 16 MiB, a quarter of the frame
/// a peer exchange carries, so a document can always cross it.
pub const MAX_DOCUMENT_BYTES: usize = 16 * 1024 * 1024;

/// The most bytes an `_id` may hold: its characters for a string, its bytes for a
/// binary. The other kinds are a few bytes each.
pub const MAX_ID_BYTES: usize = 4096;

/// The most documents and arrays that may lie within each other in a stored document, itself included. The JSON of a
/// request is held to as many, so only updates and pipelines can build a deeper one, a part with each run. What reads a
/// document goes down it by recursion, so without a limit one could be built that overflows the stack of every read.
pub const MAX_DOCUMENT_LEVELS: usize = 128;

/// The fewest bytes a level takes: its length, its type, an empty name and its end.
const LEAST_LEVEL_BYTES: usize = 7;

/// Refuse a document, given as it would be stored, that is over a cap: [`MAX_DOCUMENT_BYTES`] or [`MAX_DOCUMENT_LEVELS`].
pub fn check_document(body: &[u8]) -> Result<()> {
    if body.len() > MAX_DOCUMENT_BYTES {
        return Err(Error::DocumentTooLarge { bytes: body.len(), max: MAX_DOCUMENT_BYTES });
    }
    // Most documents are too short to be that deep, and are not walked.
    if body.len() >= MAX_DOCUMENT_LEVELS * LEAST_LEVEL_BYTES
        && RawDocument::from_bytes(body).is_ok_and(|doc| deeper_than(doc, MAX_DOCUMENT_LEVELS))
    {
        return Err(Error::InvalidUpdate(format!(
            "it would nest a document deeper than {MAX_DOCUMENT_LEVELS} levels"
        )));
    }
    Ok(())
}

/// Whether `doc` holds more than `levels` levels, itself included. It goes no deeper than that. What does not parse is not
/// this function's to judge.
fn deeper_than(doc: &RawDocument, levels: usize) -> bool {
    levels == 0
        || doc.iter().flatten().any(|(_, value)| match value {
            RawBsonRef::Document(inner) => deeper_than(inner, levels - 1),
            // An array is laid out as a document.
            RawBsonRef::Array(inner) => RawDocument::from_bytes(inner.as_bytes())
                .is_ok_and(|inner| deeper_than(inner, levels - 1)),
            RawBsonRef::JavaScriptCodeWithScope(code) => deeper_than(code.scope, levels - 1),
            _ => false,
        })
}

/// Refuse an `_id` over the cap. The refusal names the id's kind and length and
/// never the id, which may be the very thing that is too long.
pub fn check_id(id: &DocId) -> Result<()> {
    let (kind, bytes) = match id {
        DocId::String(s) => ("string", s.len()),
        DocId::Binary { bytes, .. } => ("binary", bytes.len()),
        DocId::ObjectId(_) | DocId::Int64(_) | DocId::Decimal128(_) => {
            return Ok(());
        }
    };
    if bytes > MAX_ID_BYTES {
        return Err(Error::IdTooLarge { kind, bytes, max: MAX_ID_BYTES });
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_document_at_the_cap_passes_and_one_byte_over_is_refused() {
        assert!(check_document(&vec![0; MAX_DOCUMENT_BYTES]).is_ok());
        let err = check_document(&vec![0; MAX_DOCUMENT_BYTES + 1]).unwrap_err();
        assert!(matches!(err, Error::DocumentTooLarge { bytes, max }
            if bytes == MAX_DOCUMENT_BYTES + 1 && max == MAX_DOCUMENT_BYTES));
    }

    /// Through documents, arrays and the scope of code, with names as short as they can be.
    #[test]
    fn a_document_at_the_deepest_level_passes_and_one_level_more_is_refused() {
        use bson::{Bson, Document, doc};
        let within: [fn(Bson) -> Bson; 3] = [
            |inner| Bson::Document(doc! { "": inner }),
            |inner| Bson::Array(vec![inner]),
            |inner| {
                let scope = doc! { "": inner };
                Bson::JavaScriptCodeWithScope(bson::JavaScriptCodeWithScope {
                    code: String::new(),
                    scope,
                })
            },
        ];
        for within in within {
            // The document itself is a level, and so is the innermost value.
            let of_levels = |levels| {
                let innermost = Bson::Document(Document::new());
                let value = (2..levels).fold(innermost, |inner, _| within(inner));
                bson::serialize_to_vec(&doc! { "": value }).unwrap()
            };
            assert!(check_document(&of_levels(MAX_DOCUMENT_LEVELS)).is_ok());
            let err = check_document(&of_levels(MAX_DOCUMENT_LEVELS + 1)).unwrap_err();
            assert!(
                matches!(&err, Error::InvalidUpdate(why) if why.contains("128 levels")),
                "{err}"
            );
        }
    }

    #[test]
    fn a_string_or_binary_id_is_measured_in_bytes() {
        assert!(check_id(&DocId::String("a".repeat(MAX_ID_BYTES))).is_ok());
        assert!(check_id(&DocId::Binary { subtype: 4, bytes: vec![0; MAX_ID_BYTES] }).is_ok());
        // A multi-byte character counts as its bytes, not as one.
        let wide = "\u{e9}".repeat(MAX_ID_BYTES / 2 + 1);
        for id in [
            DocId::String("a".repeat(MAX_ID_BYTES + 1)),
            DocId::Binary { subtype: 4, bytes: vec![0; MAX_ID_BYTES + 1] },
            DocId::String(wide),
        ] {
            let err = check_id(&id).unwrap_err();
            assert!(matches!(err, Error::IdTooLarge { .. }), "{err:?}");
            assert!(!err.to_string().contains("aaaa"), "the id is not echoed: {err}");
        }
        assert!(check_id(&DocId::Int64(i64::MAX)).is_ok());
        assert!(check_id(&DocId::generate()).is_ok());
    }
}
