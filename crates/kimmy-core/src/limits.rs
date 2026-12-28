//! The size caps a client write is held to where it is admitted (ADR-250).
//!
//! Checked on the document a client write is about to store and on the `_id` it
//! names; never on what a peer sends, a snapshot carries or a restore reads,
//! which are state already admitted somewhere.

use crate::{DocId, Error, Result};

/// The most bytes a stored document may encode to: 16 MiB, a quarter of the frame
/// a peer exchange carries. Alone it always crosses. In a collection with the merge
/// policy `field` it does not cross alone, and its size says little about what
/// crosses with it: see [`MAX_SENT_BYTES`].
pub const MAX_DOCUMENT_BYTES: usize = 16 * 1024 * 1024;

/// The most bytes that a document of a collection with the merge policy `field` and its
/// merge state may come to together: 40 MiB.
///
/// The two cross to a peer as one, in an oplog entry and in a row of a snapshot page, and
/// neither can be cut: over 63 MiB they fit no frame. The state names each field by its
/// whole path, three times, so it can be hundreds of times the size of the document. What
/// is left up to 63 MiB is for what comes after the check: the loss records that a write
/// takes in, and the `_id` and the framing, a few KiB each.
///
/// The join of concurrent writes is not held to it, because no join may be refused. What
/// happens to one that no frame holds is in ADR-311.
pub const MAX_SENT_BYTES: usize = 40 * 1024 * 1024;

/// The most bytes an `_id` may hold: its characters for a string, its bytes for a
/// binary. The other kinds are a few bytes each.
pub const MAX_ID_BYTES: usize = 4096;

/// The most documents and arrays that may lie within each other in a stored document, itself included. The JSON of a
/// request is held to as many, so only updates and pipelines can build a deeper one. What reads a document goes down it by
/// recursion, so without a limit one could be stored that overflows the stack of every read. This is about what is stored;
/// what a pipeline builds on the way there has [`MAX_QUERY_LEVELS`].
pub const MAX_DOCUMENT_LEVELS: usize = 128;

/// The most documents and arrays that may lie within each other in a value a query builds, itself included: what an
/// expression answers, what a variable holds, and each document that goes from one pipeline stage to the next. It is twice
/// [`MAX_DOCUMENT_LEVELS`], so that a stage can put a stored document inside another one.
///
/// Whatever takes such a value (counting its size, copying, comparing, encoding, dropping it) goes down it by recursion, and
/// a query of a few bytes can nest one a level deeper for every element of an array. So a builder counts the levels of what it
/// is about to build and refuses before it builds one that is deeper. The one value that is deeper for a moment is the
/// document of an update: its operators write by paths of as many names into what is there already, and it is refused, at
/// [`MAX_DOCUMENT_LEVELS`], when it is complete. That is some 640 levels at the most, once, and a thread's stack takes it.
///
/// A dotted path that something is computed, written or sorted by has at most as many names. One with more could name nothing
/// in such a value, and writing to it would make a document for every name.
pub const MAX_QUERY_LEVELS: usize = 2 * MAX_DOCUMENT_LEVELS;

/// The most levels of a document that a collection with the merge policy `field` takes whatever they are made of: a path in
/// its merge state has at most as many names.
pub const MAX_FIELD_POLICY_LEVELS: usize = 100;

/// The fewest bytes a document takes, and the fewest that each level around it adds: its length, its type, an empty name and
/// its end.
const EMPTY_BYTES: usize = 5;
const LEAST_LEVEL_BYTES: usize = 7;

/// Refuse a document, given as it would be stored, that is over a cap: [`MAX_DOCUMENT_BYTES`] or [`MAX_DOCUMENT_LEVELS`].
pub fn check_document(body: &[u8]) -> Result<()> {
    if body.len() > MAX_DOCUMENT_BYTES {
        return Err(Error::DocumentTooLarge { bytes: body.len(), max: MAX_DOCUMENT_BYTES });
    }
    if !nests_within(body, MAX_DOCUMENT_LEVELS) {
        return Err(Error::InvalidUpdate(format!(
            "it would nest a document deeper than {MAX_DOCUMENT_LEVELS} levels"
        )));
    }
    Ok(())
}

/// Refuse a document of `body` bytes whose merge state takes `state` bytes if the two come to more than
/// [`MAX_SENT_BYTES`].
pub fn check_sent(state: usize, body: usize) -> Result<()> {
    if state.saturating_add(body) > MAX_SENT_BYTES {
        return Err(Error::MergeStateTooLarge { state, body, max: MAX_SENT_BYTES });
    }
    Ok(())
}

/// Whether the document encoded in `body` has at most `levels` levels, itself included. What is no document is not this
/// function's to judge, and passes.
pub fn nests_within(body: &[u8], levels: usize) -> bool {
    deeper_than(body, levels) != Some(true)
}

/// Whether `doc`, a document or an array, holds more than `levels` levels, itself included. It goes no deeper than that, and
/// not into what is too short for it. None where it does not parse.
///
/// Every client write is asked this, so the elements are stepped over by their lengths and none is decoded.
fn deeper_than(doc: &[u8], levels: usize) -> Option<bool> {
    if doc.len() < EMPTY_BYTES + levels * LEAST_LEVEL_BYTES {
        return Some(false);
    }
    if levels == 0 {
        return Some(true);
    }
    let length = |at: usize| -> Option<usize> {
        let bytes = doc.get(at..at.checked_add(4)?)?;
        usize::try_from(i32::from_le_bytes(bytes.try_into().ok()?)).ok()
    };
    let after_text = |at: usize| Some(at + doc.get(at..)?.iter().position(|b| *b == 0)? + 1);
    let mut at = 4;
    loop {
        let kind = *doc.get(at)?;
        if kind == 0 {
            return Some(false);
        }
        at = after_text(at + 1)?;
        let (inner, takes) = match kind {
            0x03 | 0x04 => (Some(at), length(at)?),
            // Code with a scope: the length of all of it, the code, and the scope at the end.
            0x0F => (Some(at + 8 + length(at + 4)?), length(at)?),
            0x01 | 0x09 | 0x11 | 0x12 => (None, 8),
            0x02 | 0x0D | 0x0E => (None, 4 + length(at)?),
            0x05 => (None, 5 + length(at)?),
            0x06 | 0x0A | 0x7F | 0xFF => (None, 0),
            0x07 => (None, 12),
            0x08 => (None, 1),
            0x0B => (None, after_text(after_text(at)?)? - at),
            0x0C => (None, 16 + length(at)?),
            0x10 => (None, 4),
            0x13 => (None, 16),
            _ => return None,
        };
        let end = at.checked_add(takes)?;
        if let Some(inner) = inner
            && deeper_than(doc.get(inner..end)?, levels - 1)?
        {
            return Some(true);
        }
        at = end;
    }
}

/// Why a dotted path is refused that has more than [`MAX_QUERY_LEVELS`] names, for the caller to say where it stood. The path is
/// not repeated: it is as long as it is wrong.
pub fn check_path_names(path: &str) -> std::result::Result<(), String> {
    // So many names take a dot between every two, so a shorter path is not read for them.
    if path.len() < MAX_QUERY_LEVELS {
        return Ok(());
    }
    let names = path.bytes().filter(|b| *b == b'.').count() + 1;
    if names > MAX_QUERY_LEVELS {
        return Err(format!(
            "a dotted path may have at most {MAX_QUERY_LEVELS} names, this one has {names}"
        ));
    }
    Ok(())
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

    #[test]
    fn a_state_and_its_document_are_held_to_one_limit() {
        assert!(check_sent(MAX_SENT_BYTES - 5, 5).is_ok());
        let err = check_sent(MAX_SENT_BYTES - 5, 6).unwrap_err();
        assert!(matches!(err, Error::MergeStateTooLarge { state, body: 6, max: MAX_SENT_BYTES }
                if state == MAX_SENT_BYTES - 5));
        assert!(check_sent(usize::MAX, usize::MAX).is_err());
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

    /// Whatever stands before the deep part, it is stepped over by its true length.
    #[test]
    fn a_deep_part_is_found_behind_a_value_of_every_kind() {
        use bson::{Bson, Document, doc};
        let code = |scope| {
            let code = "f()".into();
            Bson::JavaScriptCodeWithScope(bson::JavaScriptCodeWithScope { code, scope })
        };
        let binary = |subtype, bytes| Bson::Binary(bson::Binary { subtype, bytes });
        let regex =
            bson::Regex { pattern: "a.b".try_into().unwrap(), options: "i".try_into().unwrap() };
        let pointer =
            [&[26, 0, 0, 0, 0x0C, b'p', 0, 2, 0, 0, 0, b'n', 0][..], &[7; 12], &[0]].concat();
        let pointer = bson::deserialize_from_slice::<Document>(&pointer).unwrap();
        let kinds = [
            Bson::Double(1.5),
            Bson::String("text".into()),
            Bson::Document(doc! { "a": 1, "b": [1, "two"] }),
            Bson::Array(vec![Bson::Null, Bson::Int32(7)]),
            binary(bson::spec::BinarySubtype::Generic, vec![1, 0, 3]),
            binary(bson::spec::BinarySubtype::BinaryOld, vec![1, 0, 3]),
            Bson::Undefined,
            Bson::ObjectId(bson::oid::ObjectId::from_bytes([9; 12])),
            Bson::Boolean(true),
            Bson::DateTime(bson::DateTime::from_millis(1)),
            Bson::Null,
            Bson::RegularExpression(regex),
            pointer.get("p").unwrap().clone(),
            Bson::JavaScriptCode("f()".into()),
            Bson::Symbol("sym".into()),
            code(doc! { "x": 1 }),
            Bson::Int32(1),
            Bson::Timestamp(bson::Timestamp { time: 1, increment: 2 }),
            Bson::Int64(1),
            Bson::Decimal128("1.5".parse().unwrap()),
            Bson::MinKey,
            Bson::MaxKey,
        ];
        let deep = (0..8).fold(doc! {}, |inner, _| doc! { "": inner });
        for before in kinds {
            let body =
                bson::serialize_to_vec(&doc! { "before": before.clone(), "deep": deep.clone() })
                    .unwrap();
            assert!(nests_within(&body, 10), "{before:?}");
            assert!(!nests_within(&body, 9), "{before:?}");
        }
        // Cut short, and of a kind that there is not: it is no document, and passes.
        let body = bson::serialize_to_vec(&doc! { "text": "x".repeat(100), "deep": deep }).unwrap();
        assert!((0..body.len()).all(|end| nests_within(&body[..end], 2) || end > 110));
        assert!(nests_within(&[&[90, 0, 0, 0, 0x55, 0][..], &[1; 84]].concat(), 1));
    }

    #[test]
    fn a_path_has_as_many_names_as_a_value_in_a_query_has_levels() {
        for name in ["a", "", "name"] {
            let of_names = |names| vec![name; names].join(".");
            assert_eq!(check_path_names(&of_names(MAX_QUERY_LEVELS)), Ok(()));
            let why = check_path_names(&of_names(MAX_QUERY_LEVELS + 1)).unwrap_err();
            assert_eq!(why, "a dotted path may have at most 256 names, this one has 257");
        }
        assert_eq!(check_path_names(""), Ok(()));
        assert_eq!(check_path_names(&"a".repeat(100_000)), Ok(()));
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
