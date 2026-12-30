//! The bridge between BSON and the merge state's [`Value`], both directions (Q7 Step 2).
//!
//! One function pair for every caller (the query side's effects and the storage side's insert,
//! replace and render), so that a BSON value means one thing to the merge state.
//!
//! # What maps to what
//!
//! Every BSON type has a [`Value`] variant except six, which the merge state cannot hold and
//! which are refused ([`InvalidValue::UnsupportedType`], a 400 `BadValue` on a `field`
//! collection, listed in `docs/deviations.md`): JavaScript code (with or without scope), symbol,
//! DB pointer, min key, max key and undefined. A BSON document becomes [`Value::Document`] and an
//! array [`Value::Array`], recursively; where a document may stand (only inside an array as a
//! register) is the writer's rule ([`Value::check_input`]), not this module's.
//!
//! Going back, [`Value::Map`] and [`Value::ImplicitMap`] read as an empty document (as the
//! writer's own read does) and [`Value::Unset`] has no BSON value and is an error: a caller never
//! holds one in a document it reads.

use bson::{Bson, Document};

use super::ord::OrderedValue;
use super::types::{InvalidValue, Path, Value};

/// The BSON type name of a value the merge state cannot hold, or `None` when it can.
fn unsupported(b: &Bson) -> Option<&'static str> {
    match b {
        Bson::JavaScriptCode(_) => Some("javascript"),
        Bson::JavaScriptCodeWithScope(_) => Some("javascriptWithScope"),
        Bson::Symbol(_) => Some("symbol"),
        Bson::DbPointer(_) => Some("dbPointer"),
        Bson::MinKey => Some("minKey"),
        Bson::MaxKey => Some("maxKey"),
        Bson::Undefined => Some("undefined"),
        _ => None,
    }
}

/// The merge-state value of a BSON value. A BSON document is a [`Value::Document`].
pub fn bson_to_value(b: &Bson) -> Result<Value, InvalidValue> {
    if let Some(name) = unsupported(b) {
        return Err(InvalidValue::UnsupportedType(name));
    }
    Ok(match b {
        Bson::Null => Value::Null,
        Bson::Int32(n) => Value::Int32(*n),
        Bson::Int64(n) => Value::Int64(*n),
        Bson::Double(d) => Value::Double(*d),
        Bson::Decimal128(d) => Value::Decimal128(d.bytes()),
        Bson::String(s) => Value::String(s.clone()),
        Bson::Boolean(v) => Value::Bool(*v),
        Bson::DateTime(d) => Value::Date(d.timestamp_millis()),
        Bson::ObjectId(o) => Value::ObjectId(o.bytes()),
        Bson::Binary(bin) => {
            Value::Binary { subtype: u8::from(bin.subtype), bytes: bin.bytes.clone() }
        }
        Bson::Timestamp(t) => Value::Timestamp { time: t.time, increment: t.increment },
        Bson::RegularExpression(r) => Value::Regex {
            pattern: String::from(r.pattern.clone()),
            options: String::from(r.options.clone()),
        },
        Bson::Array(items) => {
            // At its length: collected into a `Result` a list has room for four values at least.
            let mut values = Vec::with_capacity(items.len());
            for item in items {
                values.push(bson_to_value(item)?);
            }
            Value::Array(values)
        }
        Bson::Document(d) => document_to_value(d)?,
        // the unsupported types returned above
        _ => return Err(InvalidValue::UnsupportedType("unknown")),
    })
}

/// A BSON document as a [`Value::Document`], fields in order.
pub fn document_to_value(d: &Document) -> Result<Value, InvalidValue> {
    let mut fields = Vec::with_capacity(d.len());
    for (name, v) in d {
        fields.push((name.clone(), bson_to_value(v)?));
    }
    Ok(Value::Document(fields))
}

/// The top-level fields of a BSON document as `(Path of one segment, value)`, in order, the shape
/// of `Writer::insert` and `write_replace`: a field name is ONE segment, never split on `.`. A
/// field name the merge state cannot hold as a segment (a NUL byte) is
/// [`InvalidValue::BadFieldName`].
pub fn document_to_fields(d: &Document) -> Result<Vec<(Path, Value)>, InvalidValue> {
    let mut out = Vec::with_capacity(d.len());
    for (name, v) in d {
        let path = Path::flat(name).map_err(|_| InvalidValue::BadFieldName)?;
        out.push((path, bson_to_value(v)?));
    }
    Ok(out)
}

/// The BSON value of a merge-state value: [`Value::Document`] is a document, the map markers an
/// empty one. An error, never a silent drop, for what has no BSON form: [`Value::Unset`] (at any
/// depth), a regex whose pattern or options hold a NUL byte, and a document that names a field
/// twice ([`InvalidValue::BadFieldName`]).
pub fn value_to_bson(v: &Value) -> Result<Bson, InvalidValue> {
    Ok(match v {
        Value::Unset => return Err(InvalidValue::NoBsonForm("unset")),
        Value::Null => Bson::Null,
        Value::Int32(n) => Bson::Int32(*n),
        Value::Int64(n) => Bson::Int64(*n),
        Value::Double(d) => Bson::Double(*d),
        Value::Decimal128(b) => Bson::Decimal128(bson::Decimal128::from_bytes(*b)),
        Value::String(s) => Bson::String(s.clone()),
        Value::Bool(b) => Bson::Boolean(*b),
        Value::Date(ms) => Bson::DateTime(bson::DateTime::from_millis(*ms)),
        Value::ObjectId(b) => Bson::ObjectId(bson::oid::ObjectId::from_bytes(*b)),
        Value::Binary { subtype, bytes } => Bson::Binary(bson::Binary {
            subtype: bson::spec::BinarySubtype::from(*subtype),
            bytes: bytes.clone(),
        }),
        Value::Timestamp { time, increment } => {
            Bson::Timestamp(bson::Timestamp { time: *time, increment: *increment })
        }
        Value::Regex { pattern, options } => {
            let cstring = |s: &str| {
                bson::raw::CString::try_from(s)
                    .map_err(|_| InvalidValue::NoBsonForm("a regex with a NUL byte"))
            };
            Bson::RegularExpression(bson::Regex {
                pattern: cstring(pattern)?,
                options: cstring(options)?,
            })
        }
        Value::Array(items) => {
            let mut values = Vec::with_capacity(items.len());
            for item in items {
                values.push(value_to_bson(item)?);
            }
            Bson::Array(values)
        }
        Value::Document(fields) => Bson::Document(fields_to_document(fields)?),
        Value::Map | Value::ImplicitMap => Bson::Document(Document::new()),
    })
}

fn fields_to_document(fields: &[(String, Value)]) -> Result<Document, InvalidValue> {
    let mut d = Document::new();
    for (name, v) in fields {
        if d.contains_key(name) {
            return Err(InvalidValue::BadFieldName);
        }
        d.insert(name.clone(), value_to_bson(v)?);
    }
    Ok(d)
}

/// A [`Value::Document`] (or a map marker) as a BSON document; any other value is an error.
pub fn value_to_document(v: &Value) -> Result<Document, InvalidValue> {
    match value_to_bson(v)? {
        Bson::Document(d) => Ok(d),
        _ => Err(InvalidValue::NoBsonForm("not a document")),
    }
}

/// The document of a writer's ordered read ([`MergeState::ordered_document`](super::MergeState)):
/// a level of the tree is a BSON document, fields in the order the read gives them, a leaf its
/// BSON value. A field name is kept whole (`a.b` stays one field). A leaf that has no BSON form,
/// or a level that names a field twice, is an error.
pub fn ordered_to_document(level: &[(String, OrderedValue)]) -> Result<Document, InvalidValue> {
    let mut d = Document::new();
    for (name, v) in level {
        if d.contains_key(name) {
            return Err(InvalidValue::BadFieldName);
        }
        let b = match v {
            OrderedValue::Leaf(leaf) => value_to_bson(leaf)?,
            OrderedValue::Doc(inner) => Bson::Document(ordered_to_document(inner)?),
        };
        d.insert(name.clone(), b);
    }
    Ok(d)
}

// ---- a document written as BSON, element by element ----------------------------------------

/// Begin a document at the end of `out`; [`end_document`] takes what this gives.
pub(super) fn begin_document(out: &mut Vec<u8>) -> usize {
    out.extend_from_slice(&[0; 4]);
    out.len() - 4
}

/// End the document that began at `start`.
pub(super) fn end_document(start: usize, out: &mut Vec<u8>) {
    out.push(0);
    let len = i32::try_from(out.len() - start).expect("a document is far below 2 GiB");
    out[start..start + 4].copy_from_slice(&len.to_le_bytes());
}

/// The type and the name of an element that is a document, which follows.
pub(super) fn put_document_name(name: &str, out: &mut Vec<u8>) {
    put_name(0x03, name, out);
}

fn put_name(kind: u8, name: &str, out: &mut Vec<u8>) {
    out.push(kind);
    out.extend_from_slice(name.as_bytes());
    out.push(0);
}

/// One element: the bytes that the encoder of [`value_to_bson`]'s value writes. A name is a
/// segment of a path, which holds no NUL byte. The plain values, lists and documents are written
/// here, without the BSON value between, and what has more to it is left to that encoder.
pub(super) fn put_element(name: &str, v: &Value, out: &mut Vec<u8>) -> Result<(), InvalidValue> {
    let mut plain = |kind: u8, bytes: &[u8]| {
        put_name(kind, name, out);
        out.extend_from_slice(bytes);
    };
    match v {
        Value::Double(d) => plain(0x01, &d.to_le_bytes()),
        Value::String(s) => {
            let len = i32::try_from(s.len() + 1).expect("a string is far below 2 GiB");
            plain(0x02, &len.to_le_bytes());
            out.extend_from_slice(s.as_bytes());
            out.push(0);
        }
        Value::ObjectId(b) => plain(0x07, b),
        Value::Bool(b) => plain(0x08, &[u8::from(*b)]),
        Value::Date(ms) => plain(0x09, &ms.to_le_bytes()),
        Value::Null => plain(0x0A, &[]),
        Value::Int32(n) => plain(0x10, &n.to_le_bytes()),
        Value::Int64(n) => plain(0x12, &n.to_le_bytes()),
        Value::Decimal128(b) => plain(0x13, b),
        Value::Array(items) => {
            put_name(0x04, name, out);
            let start = begin_document(out);
            for (at, item) in items.iter().enumerate() {
                put_element(&at.to_string(), item, out)?;
            }
            end_document(start, out);
        }
        Value::Document(fields) => {
            put_name(0x03, name, out);
            let start = begin_document(out);
            let mut names = std::collections::HashSet::with_capacity(fields.len());
            for (name, v) in fields {
                if !names.insert(name.as_str()) {
                    return Err(InvalidValue::BadFieldName);
                }
                if name.contains('\0') {
                    return Err(InvalidValue::NoBsonForm("a value BSON cannot encode"));
                }
                put_element(name, v, out)?;
            }
            end_document(start, out);
        }
        Value::Unset
        | Value::Map
        | Value::ImplicitMap
        | Value::Binary { .. }
        | Value::Timestamp { .. }
        | Value::Regex { .. } => {
            let mut one = Document::new();
            one.insert(name, value_to_bson(v)?);
            let one = bson::serialize_to_vec(&one)
                .map_err(|_| InvalidValue::NoBsonForm("a value BSON cannot encode"))?;
            // without the length of the document and the byte that ends it
            out.extend_from_slice(&one[4..one.len() - 1]);
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// What is written element by element is what the encoder writes, for every type there is.
    #[test]
    fn an_element_is_written_as_the_encoder_writes_it() {
        let all = all_supported();
        let mut out = Vec::new();
        let start = begin_document(&mut out);
        for (name, v) in &all {
            put_element(name, &bson_to_value(v).unwrap(), &mut out).unwrap();
        }
        end_document(start, &mut out);
        assert_eq!(out, bson::serialize_to_vec(&all).unwrap());

        // a level inside: its type and name, then the document
        let mut out = Vec::new();
        let start = begin_document(&mut out);
        put_document_name("in", &mut out);
        let inner = begin_document(&mut out);
        put_element("x", &Value::Bool(false), &mut out).unwrap();
        end_document(inner, &mut out);
        end_document(start, &mut out);
        assert_eq!(out, bson::serialize_to_vec(&doc! { "in": { "x": false } }).unwrap());

        // what has no form is refused as its BSON value is, at any depth
        let one = |name: &str, v| Value::Document(vec![(name.into(), v)]);
        let twice = vec![("a".to_string(), Value::Null), ("a".to_string(), Value::Null)];
        for bad in [Value::Unset, Value::Document(twice)] {
            let why = value_to_bson(&bad).unwrap_err();
            for nested in [bad.clone(), Value::Array(vec![Value::Null, one("b", bad)])] {
                assert_eq!(put_element("x", &nested, &mut Vec::new()), Err(why.clone()));
            }
        }
        let cut = one("a\0b", Value::Null);
        assert!(bson::serialize_to_vec(&doc! { "x": value_to_bson(&cut).unwrap() }).is_err());
        assert!(put_element("x", &cut, &mut Vec::new()).is_err());
    }
    use bson::{doc, oid::ObjectId};

    fn all_supported() -> Document {
        doc! {
            "null": Bson::Null, "i32": 7i32, "i64": 1i64 << 40, "dbl": -0.0f64, "nan": f64::NAN,
            "dec": Bson::Decimal128(bson::Decimal128::from_bytes([3; 16])),
            "s": "x\u{e9}", "b": true,
            "date": Bson::DateTime(bson::DateTime::from_millis(-5)),
            "oid": ObjectId::from_bytes([9; 12]),
            "bin": Bson::Binary(bson::Binary { subtype: bson::spec::BinarySubtype::UserDefined(0x90), bytes: vec![1, 2] }),
            "ts": Bson::Timestamp(bson::Timestamp { time: 5, increment: 6 }),
            "re": Bson::RegularExpression(bson::Regex {
                pattern: "a.b".try_into().unwrap(), options: "i".try_into().unwrap() }),
            "arr": [1, [2, { "k": [3] }], { "d.ot": 1 }],
            "sub": { "x": 1, "a.b": { "y": Bson::Null } },
        }
    }

    #[test]
    fn every_supported_type_round_trips_with_bits() {
        let d = all_supported();
        let v = document_to_value(&d).unwrap();
        let back = value_to_document(&v).unwrap();
        // compare through the encoding: NaN and -0.0 bit patterns included
        let (mut a, mut b) = (Vec::new(), Vec::new());
        d.to_writer(&mut a).unwrap();
        back.to_writer(&mut b).unwrap();
        assert_eq!(a, b);
        assert_eq!(back.keys().collect::<Vec<_>>(), d.keys().collect::<Vec<_>>());
    }

    #[test]
    fn the_types_the_state_cannot_hold_are_refused_at_any_depth() {
        let js = Bson::JavaScriptCode("f()".into());
        let cases: Vec<(Bson, &str)> = vec![
            (js.clone(), "javascript"),
            (
                Bson::JavaScriptCodeWithScope(bson::JavaScriptCodeWithScope {
                    code: "f".into(),
                    scope: doc! {},
                }),
                "javascriptWithScope",
            ),
            (Bson::Symbol("s".into()), "symbol"),
            (Bson::MinKey, "minKey"),
            (Bson::MaxKey, "maxKey"),
            (Bson::Undefined, "undefined"),
        ];
        for (b, name) in cases {
            let want = Err(InvalidValue::UnsupportedType(name));
            assert_eq!(bson_to_value(&b), want);
            assert_eq!(bson_to_value(&Bson::Array(vec![Bson::Int32(1), b.clone()])), want);
            assert_eq!(document_to_value(&doc! { "a": { "b": [b.clone()] } }), want);
            assert_eq!(
                document_to_fields(&doc! { "k": b }),
                Err(InvalidValue::UnsupportedType(name))
            );
        }
    }

    #[test]
    fn a_field_name_is_one_segment_and_dots_are_kept() {
        let f = document_to_fields(&doc! { "a.b": 1, "$x": 2, "": 3 }).unwrap();
        assert_eq!(f.len(), 3);
        assert_eq!(f[0].0.segments(), ["a.b"]);
        assert_eq!(f[1].0.segments(), ["$x"]);
        assert_eq!(f[2].0.segments(), [""]);
    }

    #[test]
    fn markers_read_as_empty_documents_and_unset_as_nothing() {
        assert_eq!(value_to_bson(&Value::Map), Ok(Bson::Document(doc! {})));
        assert_eq!(value_to_bson(&Value::ImplicitMap), Ok(Bson::Document(doc! {})));
        assert_eq!(value_to_bson(&Value::Unset), Err(InvalidValue::NoBsonForm("unset")));
        assert_eq!(
            value_to_document(&Value::Int32(1)),
            Err(InvalidValue::NoBsonForm("not a document"))
        );
    }

    /// A DB pointer (BSON type 0x0C): no `Bson` constructor is public, so the document is read from
    /// its bytes: `{k: DBPointer("ns", oid)}`.
    fn with_db_pointer() -> Document {
        let mut bytes = Vec::new();
        bytes.extend_from_slice(&27_i32.to_le_bytes()); // the whole document
        bytes.push(0x0C);
        bytes.extend_from_slice(b"k\0");
        bytes.extend_from_slice(&3_i32.to_le_bytes()); // "ns" and its NUL
        bytes.extend_from_slice(b"ns\0");
        bytes.extend_from_slice(&[7; 12]);
        bytes.push(0);
        Document::from_reader(&mut &bytes[..]).expect("a document with a DB pointer")
    }

    #[test]
    fn a_db_pointer_is_refused_at_any_depth() {
        let d = with_db_pointer();
        let pointer = d.get("k").unwrap().clone();
        assert!(matches!(pointer, Bson::DbPointer(_)));
        let refused = InvalidValue::UnsupportedType("dbPointer");
        assert_eq!(bson_to_value(&pointer), Err(refused.clone()));
        assert_eq!(document_to_value(&d), Err(refused.clone()));
        assert_eq!(document_to_fields(&d), Err(refused.clone()));
        assert_eq!(document_to_value(&doc! {"a": [{"b": pointer}]}), Err(refused));
    }

    #[test]
    fn a_value_with_no_bson_form_is_an_error_not_a_drop() {
        // an unset inside an array or a document
        assert_eq!(
            value_to_bson(&Value::Array(vec![Value::Int32(1), Value::Unset])),
            Err(InvalidValue::NoBsonForm("unset"))
        );
        let with_unset = Value::Document(vec![("a".into(), Value::Unset)]);
        assert_eq!(value_to_bson(&with_unset), Err(InvalidValue::NoBsonForm("unset")));
        // a regex with a NUL byte
        let re = Value::Regex { pattern: "a\0b".into(), options: String::new() };
        assert_eq!(value_to_bson(&re), Err(InvalidValue::NoBsonForm("a regex with a NUL byte")));
        // an ordered level that holds an unset leaf
        let level = vec![("a".to_string(), OrderedValue::Leaf(Value::Unset))];
        assert_eq!(ordered_to_document(&level), Err(InvalidValue::NoBsonForm("unset")));
    }

    #[test]
    fn a_repeated_field_name_is_an_error_not_a_collapse() {
        let twice =
            Value::Document(vec![("a".into(), Value::Int32(1)), ("a".into(), Value::Int32(2))]);
        assert_eq!(value_to_bson(&twice), Err(InvalidValue::BadFieldName));
        assert_eq!(value_to_bson(&Value::Array(vec![twice])), Err(InvalidValue::BadFieldName));
        let level = vec![
            ("a".to_string(), OrderedValue::Leaf(Value::Int32(1))),
            ("a".to_string(), OrderedValue::Leaf(Value::Int32(2))),
        ];
        assert_eq!(ordered_to_document(&level), Err(InvalidValue::BadFieldName));
    }
}
