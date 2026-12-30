//! JSON ⇄ BSON conversion at the HTTP edge.
//!
//! Documents are stored as BSON because Mongo-style comparison needs typed
//! values and a defined cross-type order. JSON cannot express several of those
//! types, so the boundary uses MongoDB's Extended JSON v2 conventions:
//! `{"$oid": "..."}`, `{"$date": ...}`, `{"$numberLong": "..."}`.
//!
//! Plain JSON still works for everything expressible in it, so a caller who
//! does not care about the distinction never has to see this.

use std::time::Instant;

use bson::{Bson, Document};
use serde_json::{Map, Value};

use crate::error::ApiError;
use crate::request_memory::{self, Connection, Door, LoggedIn};
use crate::state::SharedState;

/// A JSON request body whose refusals are the API's error envelope.
///
/// Axum's `Json<T>` rejects a malformed or wrong-shaped body with bare text and
/// no `error` code. `From<JsonRejection> for ApiError` has existed since M5 to
/// fix that — but a handler only reaches it by taking `Result<Json<T>, _>`, and
/// exactly one of nineteen did. The other eighteen answered `422` in
/// `text/plain`, outside the taxonomy entirely, which is not something a
/// specification can be written about honestly.
///
/// So the mapping lives in the extractor rather than in a shape each handler
/// has to remember to write: `JsonBody<T>` cannot be used without it. Found by
/// driving a real node, because every conformance scenario that exercised a
/// wrong-shaped body happened to use the one route that had it right.
///
/// Every `T` that is a request shape — as opposed to a document, which is
/// content — carries `#[serde(deny_unknown_fields)]`, so a field the route
/// does not define is refused `422 bad_request` with the field named rather
/// than dropped (ADR-121). Before that, `{"limitt": 5}` on `find` was a
/// silent no-op while the same typo in a vector configuration was a `422`,
/// because only that one struct carried the attribute; a typo was an error
/// on one route and nothing on the rest. Serde's message names the field and
/// lists the ones the route takes, and `From<JsonRejection>` keeps it.
pub struct JsonBody<T>(pub T);

/// The memory that parsing and answering the body takes is taken from the node's account before it
/// is parsed ([`crate::request_memory`], ADR-319), for a caller that has logged in: a route takes
/// its [`Auth`](crate::state::Auth) before its body.
impl<T: serde::de::DeserializeOwned> axum::extract::FromRequest<SharedState> for JsonBody<T> {
    type Rejection = ApiError;

    async fn from_request(
        req: axum::extract::Request,
        state: &SharedState,
    ) -> Result<Self, Self::Rejection> {
        if req.extensions().get::<LoggedIn>().is_none() {
            let mut req = req.map(request_memory::gather);
            axum::extract::DefaultBodyLimit::max(request_memory::UNKNOWN_BODY_BYTES)
                .apply(&mut req);
            let axum::Json(value) = axum::Json::<T>::from_request(req, state).await?;
            return Ok(Self(value));
        }
        let door = Door::of(req.extensions().get::<axum::extract::MatchedPath>());
        let until = crate::limits::request_time_left().map(|left| Instant::now() + left);
        let limits = req.extensions().get::<crate::limits::RequestLimits>();
        let most = limits.map_or(crate::limits::DEFAULT_MAX_BODY_BYTES, |of| of.max_body_bytes);
        let from = Connection::of(req.version(), req.extensions());
        let (parts, body) = req.into_parts();
        let (body, share) =
            request_memory::weigh(state.request_memory(), door, from, body, until, most);
        let req = axum::extract::Request::from_parts(parts, body);
        match axum::Json::<T>::from_request(req, state).await {
            Ok(axum::Json(value)) => {
                request_memory::keep(&share);
                Ok(Self(value))
            }
            Err(rejection) => Err(share.refusal().unwrap_or_else(|| rejection.into())),
        }
    }
}

/// A query string whose refusals are the API's error envelope.
///
/// The same shape as [`JsonBody`], for the same reason: axum's `Query<T>`
/// answers a query string it cannot read with bare text, which left
/// `?limit=abc` the one refusal on a `GET` that a client could not branch on.
/// Every `T` carries `#[serde(deny_unknown_fields)]`, so `?limt=5` is refused
/// by name rather than ignored (ADR-121). The status is `400`, not the `422`
/// a body gets: a query string is part of the request line, not an entity the
/// server could not process, and `400` is what axum already chose.
pub struct QueryParams<T>(pub T);

impl<T, S> axum::extract::FromRequestParts<S> for QueryParams<T>
where
    T: serde::de::DeserializeOwned,
    S: Send + Sync,
{
    type Rejection = ApiError;

    async fn from_request_parts(
        parts: &mut axum::http::request::Parts,
        state: &S,
    ) -> Result<Self, Self::Rejection> {
        let axum::extract::Query(value) =
            axum::extract::Query::<T>::from_request_parts(parts, state).await?;
        Ok(Self(value))
    }
}

/// Deserialize a declared-optional field of a request shape, refusing an
/// explicit JSON `null` rather than reading it the same as an absent key.
///
/// `Option<T>`'s built-in `Deserialize` cannot tell the two apart: a present
/// `null` and a missing key both produce `None`. For most fields that is
/// harmless, but `"if_stamp": null` reads as no condition at all, and
/// `"filter": null` reads as no filter — which on a `multi` write is every
/// document in the collection. Every other malformed value of these same
/// fields is already refused `422`; `null` was the one hole ADR-121 and
/// ADR-124 left open, one door further in than either closed (ADR-128).
///
/// A field on a closed request shape (ADR-121) that means "optional", rather
/// than "nullable", names this as its `deserialize_with`. Serde's derive
/// invokes it only when the key is present — an absent key still falls
/// through to the field's own `#[serde(default)]` and yields `None` exactly
/// as before — so the two cases the built-in impl conflates are told apart.
/// The `Some` arm hands the untouched deserializer to `T` and changes
/// nothing about how a present, non-null value is read, wrong-typed values
/// included; only a present `null` takes the new path, refused with the same
/// `invalid_type` machinery serde itself uses for any other value `T`
/// cannot hold, so the message reads like every other type error and the
/// `422` comes from the same `JsonRejection` plumbing.
///
/// A field that is genuinely nullable — none exist today — does not name
/// this and keeps the bare `Option<T>` derive.
pub fn non_null_field<'de, D, T>(deserializer: D) -> Result<Option<T>, D::Error>
where
    D: serde::Deserializer<'de>,
    T: serde::Deserialize<'de>,
{
    struct RequirePresent<T>(std::marker::PhantomData<T>);

    impl<'de, T: serde::Deserialize<'de>> serde::de::Visitor<'de> for RequirePresent<T> {
        type Value = Option<T>;

        fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "a non-null value")
        }

        fn visit_some<D>(self, deserializer: D) -> Result<Self::Value, D::Error>
        where
            D: serde::Deserializer<'de>,
        {
            T::deserialize(deserializer).map(Some)
        }

        // Reached only for a key present with value `null`: an absent key
        // never reaches `deserialize_with` at all, and any other value takes
        // `visit_some` above.
        fn visit_none<E>(self) -> Result<Self::Value, E>
        where
            E: serde::de::Error,
        {
            Err(E::invalid_type(serde::de::Unexpected::Unit, &self))
        }
    }

    deserializer.deserialize_option(RequirePresent(std::marker::PhantomData))
}

/// A `limit` or a `skip` of a find in a body: a number that is not negative, `null` refused as
/// [`non_null_field`] refuses it.
///
/// A whole number is the count it is, and so is a double, which is **truncated**: `2.0` is `2`,
/// `2.5` and `2.99` are `2`, `0.5` is `0`, as the reference reads them (q7s3f0168 to f0179 and
/// f0198 and f0199). A negative number of any kind, and a NaN or an infinity, is refused, as
/// the reference refuses it (code 51024, f0180 to f0191); here that is the request's usual
/// `4xx` for a field of the wrong type. A string stays refused, as it is there (q7s3c0053).
pub fn count_field<'de, D>(deserializer: D) -> Result<Option<usize>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    count(deserializer, false)
}

/// [`count_field`] for the same parameter written in a query string (`?limit=2.5`), where a
/// value is text: it is read as a number by the same rule, so one parameter has one behaviour
/// whichever way it is sent.
pub fn count_param<'de, D>(deserializer: D) -> Result<Option<usize>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    count(deserializer, true)
}

fn count<'de, D>(deserializer: D, text: bool) -> Result<Option<usize>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    use serde::de::{Error, Unexpected, Visitor};

    struct Count {
        text: bool,
    }

    impl Visitor<'_> for Count {
        type Value = usize;

        fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "a number that is not negative")
        }

        fn visit_u64<E: Error>(self, n: u64) -> Result<usize, E> {
            Ok(usize::try_from(n).unwrap_or(usize::MAX))
        }

        fn visit_i64<E: Error>(self, n: i64) -> Result<usize, E> {
            usize::try_from(n).map_err(|_| E::invalid_value(Unexpected::Signed(n), &self))
        }

        fn visit_f64<E: Error>(self, n: f64) -> Result<usize, E> {
            if n.is_finite() && n >= 0.0 {
                // `as` saturates, and truncates toward zero.
                Ok(n as usize)
            } else {
                Err(E::invalid_value(Unexpected::Float(n), &self))
            }
        }

        // Text is a number only in a query string.
        fn visit_str<E: Error>(self, v: &str) -> Result<usize, E> {
            if !self.text {
                return Err(E::invalid_type(Unexpected::Str(v), &self));
            }
            if let Ok(n) = v.parse::<u64>() {
                return self.visit_u64(n);
            }
            match v.parse::<f64>() {
                Ok(n) => self.visit_f64(n),
                Err(_) => Err(E::invalid_value(Unexpected::Str(v), &self)),
            }
        }
    }

    struct Present {
        text: bool,
    }

    impl<'de> Visitor<'de> for Present {
        type Value = Option<usize>;

        fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "a non-null number that is not negative")
        }

        fn visit_some<D>(self, deserializer: D) -> Result<Self::Value, D::Error>
        where
            D: serde::Deserializer<'de>,
        {
            deserializer.deserialize_any(Count { text: self.text }).map(Some)
        }

        fn visit_none<E: Error>(self) -> Result<Self::Value, E> {
            Err(E::invalid_type(Unexpected::Unit, &self))
        }
    }

    deserializer.deserialize_option(Present { text })
}

/// Convert a JSON value into BSON, honouring Extended JSON wrappers.
pub fn json_to_bson(value: &Value) -> Result<Bson, ApiError> {
    Ok(match value {
        Value::Null => Bson::Null,
        Value::Bool(b) => Bson::Boolean(*b),
        Value::String(s) => Bson::String(s.clone()),
        Value::Number(n) => number_to_bson(n)?,
        Value::Array(items) => {
            // At its length: collected into a `Result` it has room for four values at least, which
            // for a list of short lists is most of what it takes.
            let mut out = Vec::with_capacity(items.len());
            for item in items {
                out.push(json_to_bson(item)?);
            }
            Bson::Array(out)
        }
        Value::Object(map) => {
            if let Some(bson) = extended_json(map)? {
                bson
            } else {
                let mut doc = Document::new();
                for (key, value) in map {
                    doc.insert(key.clone(), json_to_bson(value)?);
                }
                Bson::Document(doc)
            }
        }
    })
}

/// JSON numbers carry no type, so integers stay integers and everything else
/// becomes a double. Widening whole numbers to f64 would break `$type` queries
/// and silently lose precision above 2^53.
fn number_to_bson(n: &serde_json::Number) -> Result<Bson, ApiError> {
    if let Some(i) = n.as_i64() {
        return Ok(if i >= i64::from(i32::MIN) && i <= i64::from(i32::MAX) {
            Bson::Int32(i as i32)
        } else {
            Bson::Int64(i)
        });
    }
    match n.as_f64() {
        Some(f) => Ok(Bson::Double(f)),
        None => Err(ApiError::bad_request(format!("number {n} is not representable"))),
    }
}

/// Recognize an Extended JSON wrapper object.
fn extended_json(map: &Map<String, Value>) -> Result<Option<Bson>, ApiError> {
    if map.len() != 1 {
        return Ok(None);
    }
    let (key, value) = map.iter().next().expect("length checked");

    let bad = |what: &str| ApiError::bad_request(format!("invalid {what}: {value}"));

    Ok(Some(match key.as_str() {
        "$oid" => {
            let s = value.as_str().ok_or_else(|| bad("$oid"))?;
            Bson::ObjectId(s.parse().map_err(|_| bad("$oid"))?)
        }
        "$date" => match value {
            // Milliseconds since the epoch, or an RFC 3339 string.
            Value::Number(n) => {
                Bson::DateTime(bson::DateTime::from_millis(n.as_i64().ok_or_else(|| bad("$date"))?))
            }
            Value::String(s) => {
                Bson::DateTime(bson::DateTime::parse_rfc3339_str(s).map_err(|_| bad("$date"))?)
            }
            Value::Object(inner) => {
                let ms = inner
                    .get("$numberLong")
                    .and_then(Value::as_str)
                    .and_then(|s| s.parse::<i64>().ok())
                    .ok_or_else(|| bad("$date"))?;
                Bson::DateTime(bson::DateTime::from_millis(ms))
            }
            _ => return Err(bad("$date")),
        },
        "$numberLong" => {
            let s = value.as_str().ok_or_else(|| bad("$numberLong"))?;
            Bson::Int64(s.parse().map_err(|_| bad("$numberLong"))?)
        }
        "$numberInt" => {
            let s = value.as_str().ok_or_else(|| bad("$numberInt"))?;
            Bson::Int32(s.parse().map_err(|_| bad("$numberInt"))?)
        }
        "$numberDouble" => {
            let s = value.as_str().ok_or_else(|| bad("$numberDouble"))?;
            Bson::Double(s.parse().map_err(|_| bad("$numberDouble"))?)
        }
        // Read because `bson_to_json` writes it. Left unread, the wrapper
        // stayed a nested document in the request that stored it while every
        // re-decode of the stored bytes yielded a Decimal128 — so the member
        // that accepted a write keyed the value under an index its peers,
        // applying the same bytes, filed unkeyed (ADR-139).
        //
        // Read by kimmydb's own parser, not `bson`'s `FromStr`, which took
        // `""` and `"."` as zero, `"++1"` as one and `"e100"` as `0E+100`: a
        // blank imported price was stored as `0`. The text is a number in the
        // General Decimal Arithmetic syntax, read exactly, or the request is
        // refused naming it and saying why.
        "$numberDecimal" => {
            let s = value.as_str().ok_or_else(|| bad("$numberDecimal"))?;
            Bson::Decimal128(kimmy_core::decimal::parse(s).map_err(|why| {
                ApiError::bad_request(format!("invalid $numberDecimal: {value}: {why}"))
            })?)
        }
        "$binary" => {
            use base64::Engine as _;
            let inner = value.as_object().ok_or_else(|| bad("$binary"))?;
            let b64 = inner.get("base64").and_then(Value::as_str).ok_or_else(|| bad("$binary"))?;
            let bytes = base64::engine::general_purpose::STANDARD
                .decode(b64)
                .map_err(|_| bad("$binary"))?;
            // The subtype is read, not assumed. `bson_to_json` writes it, so a
            // decoder that ignored it turned every UUID or user-defined binary
            // that passed through a client into a generic one on the way back
            // — a silent change, and one `canonical_cmp` can see, since it
            // orders binaries by subtype. Absent means generic, matching what
            // a plain-JSON caller expects; present and not two hex digits is
            // a malformed wrapper like any other. Found by fuzzing (ADR-111).
            let subtype = match inner.get("subType") {
                None => bson::spec::BinarySubtype::Generic,
                Some(Value::String(hex))
                    if hex.len() == 2 && hex.bytes().all(|b| b.is_ascii_hexdigit()) =>
                {
                    u8::from_str_radix(hex, 16).map_err(|_| bad("$binary"))?.into()
                }
                Some(_) => return Err(bad("$binary")),
            };
            Bson::Binary(bson::Binary { subtype, bytes })
        }
        // The two other types the data model holds and `bson_to_json` writes.
        // Left unread, a document read over HTTP and written back stored the
        // wrapper as a nested document, and a regex could not be sent as a value
        // at all, `$regexMatch`'s regex form included.
        "$regularExpression" => {
            let inner = value
                .as_object()
                .filter(|o| o.len() == 2)
                .ok_or_else(|| bad("$regularExpression"))?;
            let text = |key: &str| {
                inner.get(key).and_then(Value::as_str).ok_or_else(|| bad("$regularExpression"))
            };
            let (pattern, options) = (text("pattern")?, text("options")?);
            // BSON keeps the options in alphabetical order.
            let mut options: Vec<char> = options.chars().collect();
            options.sort_unstable();
            // A NUL cannot be stored in either: the wire form ends each with one.
            let cstring =
                |s: String| bson::raw::CString::try_from(s).map_err(|_| bad("$regularExpression"));
            Bson::RegularExpression(bson::Regex {
                pattern: cstring(pattern.to_string())?,
                options: cstring(options.into_iter().collect())?,
            })
        }
        "$timestamp" => {
            let inner =
                value.as_object().filter(|o| o.len() == 2).ok_or_else(|| bad("$timestamp"))?;
            let part = |key: &str| {
                inner
                    .get(key)
                    .and_then(Value::as_u64)
                    .and_then(|n| u32::try_from(n).ok())
                    .ok_or_else(|| bad("$timestamp"))
            };
            Bson::Timestamp(bson::Timestamp { time: part("t")?, increment: part("i")? })
        }
        "$minKey" => Bson::MinKey,
        "$maxKey" => Bson::MaxKey,
        _ => return Ok(None),
    }))
}

/// The canonical Extended JSON spelling of a double JSON has no number for.
/// Every NaN is one value (`NaN`, whatever its sign bit), which is how the
/// store and `cmp` already treat it.
fn non_finite_spelling(f: f64) -> &'static str {
    if f.is_nan() {
        "NaN"
    } else if f.is_sign_positive() {
        "Infinity"
    } else {
        "-Infinity"
    }
}

/// Convert BSON back to JSON, emitting Extended JSON for types JSON lacks.
pub fn bson_to_json(value: &Bson) -> Value {
    match value {
        Bson::Null | Bson::Undefined => Value::Null,
        Bson::Boolean(b) => Value::Bool(*b),
        Bson::String(s) | Bson::Symbol(s) => Value::String(s.clone()),
        Bson::Int32(i) => Value::from(*i),
        Bson::Int64(i) => Value::from(*i),
        Bson::Double(f) => serde_json::Number::from_f64(*f)
            .map(Value::Number)
            // NaN and the infinities have no JSON form; canonical Extended JSON
            // spells them as these strings rather than silently becoming null.
            .unwrap_or_else(|| serde_json::json!({ "$numberDouble": non_finite_spelling(*f) })),
        Bson::Array(items) => Value::Array(items.iter().map(bson_to_json).collect()),
        Bson::Document(doc) => document_to_json(doc),
        Bson::ObjectId(oid) => serde_json::json!({ "$oid": oid.to_hex() }),
        Bson::DateTime(dt) => serde_json::json!({ "$date": dt.timestamp_millis() }),
        Bson::Binary(b) => {
            use base64::Engine as _;
            serde_json::json!({
                "$binary": {
                    "base64": base64::engine::general_purpose::STANDARD.encode(&b.bytes),
                    "subType": format!("{:02x}", u8::from(b.subtype)),
                }
            })
        }
        Bson::RegularExpression(re) => serde_json::json!({
            "$regularExpression": { "pattern": re.pattern.as_str(), "options": re.options.as_str() }
        }),
        Bson::Timestamp(ts) => {
            serde_json::json!({ "$timestamp": { "t": ts.time, "i": ts.increment } })
        }
        Bson::Decimal128(d) => serde_json::json!({ "$numberDecimal": d.to_string() }),
        Bson::MinKey => serde_json::json!({ "$minKey": 1 }),
        Bson::MaxKey => serde_json::json!({ "$maxKey": 1 }),
        Bson::JavaScriptCode(c) => serde_json::json!({ "$code": c }),
        Bson::JavaScriptCodeWithScope(c) => {
            serde_json::json!({ "$code": c.code, "$scope": document_to_json(&c.scope) })
        }
        Bson::DbPointer(_) => Value::Null,
    }
}

pub fn document_to_json(doc: &Document) -> Value {
    let mut map = Map::new();
    for (key, value) in doc {
        map.insert(key.clone(), bson_to_json(value));
    }
    Value::Object(map)
}

const HEX_LOWER: &[u8; 16] = b"0123456789abcdef";

#[inline]
fn oid_hex_stack(oid: bson::oid::ObjectId) -> [u8; 24] {
    let bytes = oid.bytes();
    let mut out = [0u8; 24];
    for (i, &b) in bytes.iter().enumerate() {
        out[2 * i] = HEX_LOWER[(b >> 4) as usize];
        out[2 * i + 1] = HEX_LOWER[(b & 0x0f) as usize];
    }
    out
}

#[inline]
fn subtype_hex_stack(subtype: bson::spec::BinarySubtype) -> [u8; 2] {
    let b = u8::from(subtype);
    [HEX_LOWER[(b >> 4) as usize], HEX_LOWER[(b & 0x0f) as usize]]
}

#[inline]
fn serialize_single_entry_map<S, V>(serializer: S, key: &str, value: &V) -> Result<S::Ok, S::Error>
where
    S: serde::Serializer,
    V: serde::Serialize + ?Sized,
{
    use serde::ser::SerializeMap;
    let mut map = serializer.serialize_map(Some(1))?;
    map.serialize_entry(key, value)?;
    map.end()
}

fn serialize_double<S: serde::Serializer>(f: f64, serializer: S) -> Result<S::Ok, S::Error> {
    if f.is_finite() {
        serializer.serialize_f64(f)
    } else {
        serialize_single_entry_map(serializer, "$numberDouble", non_finite_spelling(f))
    }
}

fn serialize_oid<S: serde::Serializer>(
    oid: bson::oid::ObjectId,
    serializer: S,
) -> Result<S::Ok, S::Error> {
    let hex = oid_hex_stack(oid);
    let hex_str = std::str::from_utf8(&hex).expect("ascii hex");
    serialize_single_entry_map(serializer, "$oid", hex_str)
}

fn serialize_datetime<S: serde::Serializer>(
    dt: bson::DateTime,
    serializer: S,
) -> Result<S::Ok, S::Error> {
    serialize_single_entry_map(serializer, "$date", &dt.timestamp_millis())
}

fn serialize_binary<S: serde::Serializer>(
    bytes: &[u8],
    subtype: bson::spec::BinarySubtype,
    serializer: S,
) -> Result<S::Ok, S::Error> {
    use base64::Engine as _;
    struct BinaryInner<'a> {
        bytes: &'a [u8],
        subtype: bson::spec::BinarySubtype,
    }
    impl serde::Serialize for BinaryInner<'_> {
        fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
            use serde::ser::SerializeMap;
            let b64 = base64::engine::general_purpose::STANDARD.encode(self.bytes);
            let sub = subtype_hex_stack(self.subtype);
            let sub_str = std::str::from_utf8(&sub).expect("ascii hex");
            let mut map = serializer.serialize_map(Some(2))?;
            map.serialize_entry("base64", &b64)?;
            map.serialize_entry("subType", sub_str)?;
            map.end()
        }
    }
    serialize_single_entry_map(serializer, "$binary", &BinaryInner { bytes, subtype })
}

fn serialize_regex<S: serde::Serializer>(
    pattern: &str,
    options: &str,
    serializer: S,
) -> Result<S::Ok, S::Error> {
    struct RegexInner<'a> {
        pattern: &'a str,
        options: &'a str,
    }
    impl serde::Serialize for RegexInner<'_> {
        fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
            use serde::ser::SerializeMap;
            let mut map = serializer.serialize_map(Some(2))?;
            map.serialize_entry("pattern", self.pattern)?;
            map.serialize_entry("options", self.options)?;
            map.end()
        }
    }
    serialize_single_entry_map(serializer, "$regularExpression", &RegexInner { pattern, options })
}

fn serialize_timestamp<S: serde::Serializer>(
    ts: bson::Timestamp,
    serializer: S,
) -> Result<S::Ok, S::Error> {
    struct TsInner(bson::Timestamp);
    impl serde::Serialize for TsInner {
        fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
            use serde::ser::SerializeMap;
            let mut map = serializer.serialize_map(Some(2))?;
            map.serialize_entry("t", &self.0.time)?;
            map.serialize_entry("i", &self.0.increment)?;
            map.end()
        }
    }
    serialize_single_entry_map(serializer, "$timestamp", &TsInner(ts))
}

fn serialize_decimal128<S: serde::Serializer>(
    d: bson::Decimal128,
    serializer: S,
) -> Result<S::Ok, S::Error> {
    serialize_single_entry_map(serializer, "$numberDecimal", &d.to_string())
}

/// Zero-copy streaming JSON serializer for a borrowed [`bson::RawDocument`]
/// (ADR-293).
///
/// Streams directly into any `serde::Serializer` (such as `serde_json::Serializer`)
/// with byte-for-byte parity with [`document_to_json`] / [`bson_to_json`]:
/// preserves BSON key order (ADR-120), Extended JSON v2 wrappers, non-finite
/// double spellings, and `serde_json` string/float formatting without decoding
/// a `bson::Document` or building an intermediate `serde_json::Value` DOM.
pub struct RawDocJson<'a>(pub &'a bson::RawDocument);

struct RawArrayJson<'a>(&'a bson::RawArray);
struct RawBsonJson<'a>(bson::raw::RawBsonRef<'a>);

impl serde::Serialize for RawDocJson<'_> {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        use serde::ser::{Error as _, SerializeMap};
        let mut map = serializer.serialize_map(None)?;
        for elem in self.0.iter_elements() {
            let elem = elem.map_err(S::Error::custom)?;
            let key = elem.key().as_str();
            let val = elem.value().map_err(S::Error::custom)?;
            map.serialize_entry(key, &RawBsonJson(val))?;
        }
        map.end()
    }
}

impl serde::Serialize for RawArrayJson<'_> {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        use serde::ser::{Error as _, SerializeSeq};
        let mut seq = serializer.serialize_seq(None)?;
        for item in self.0 {
            let item = item.map_err(S::Error::custom)?;
            seq.serialize_element(&RawBsonJson(item))?;
        }
        seq.end()
    }
}

impl serde::Serialize for RawBsonJson<'_> {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        use bson::raw::RawBsonRef;
        use serde::ser::SerializeMap;
        match self.0 {
            RawBsonRef::Null | RawBsonRef::Undefined | RawBsonRef::DbPointer(_) => {
                serializer.serialize_unit()
            }
            RawBsonRef::Boolean(b) => serializer.serialize_bool(b),
            RawBsonRef::String(s) | RawBsonRef::Symbol(s) => serializer.serialize_str(s),
            RawBsonRef::Int32(i) => serializer.serialize_i32(i),
            RawBsonRef::Int64(i) => serializer.serialize_i64(i),
            RawBsonRef::Double(f) => serialize_double(f, serializer),
            RawBsonRef::Array(arr) => RawArrayJson(arr).serialize(serializer),
            RawBsonRef::Document(doc) => RawDocJson(doc).serialize(serializer),
            RawBsonRef::ObjectId(oid) => serialize_oid(oid, serializer),
            RawBsonRef::DateTime(dt) => serialize_datetime(dt, serializer),
            RawBsonRef::Binary(b) => serialize_binary(b.bytes, b.subtype, serializer),
            RawBsonRef::RegularExpression(re) => {
                serialize_regex(re.pattern.as_str(), re.options.as_str(), serializer)
            }
            RawBsonRef::Timestamp(ts) => serialize_timestamp(ts, serializer),
            RawBsonRef::Decimal128(d) => serialize_decimal128(d, serializer),
            RawBsonRef::MinKey => serialize_single_entry_map(serializer, "$minKey", &1i32),
            RawBsonRef::MaxKey => serialize_single_entry_map(serializer, "$maxKey", &1i32),
            RawBsonRef::JavaScriptCode(c) => serialize_single_entry_map(serializer, "$code", c),
            RawBsonRef::JavaScriptCodeWithScope(c) => {
                let mut map = serializer.serialize_map(Some(2))?;
                map.serialize_entry("$code", c.code)?;
                map.serialize_entry("$scope", &RawDocJson(c.scope))?;
                map.end()
            }
        }
    }
}

/// Direct streaming JSON serializer for a borrowed [`bson::Document`] (ADR-293).
///
/// Byte-for-byte identical to [`document_to_json`] / [`bson_to_json`] without
/// allocating an intermediate `serde_json::Value` DOM.
pub struct DocJson<'a>(pub &'a Document);

struct BsonJson<'a>(&'a Bson);

impl serde::Serialize for DocJson<'_> {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        use serde::ser::SerializeMap;
        let mut map = serializer.serialize_map(Some(self.0.len()))?;
        for (key, value) in self.0 {
            map.serialize_entry(key.as_str(), &BsonJson(value))?;
        }
        map.end()
    }
}

impl serde::Serialize for BsonJson<'_> {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        use serde::ser::{SerializeMap, SerializeSeq};
        match self.0 {
            Bson::Null | Bson::Undefined | Bson::DbPointer(_) => serializer.serialize_unit(),
            Bson::Boolean(b) => serializer.serialize_bool(*b),
            Bson::String(s) | Bson::Symbol(s) => serializer.serialize_str(s),
            Bson::Int32(i) => serializer.serialize_i32(*i),
            Bson::Int64(i) => serializer.serialize_i64(*i),
            Bson::Double(f) => serialize_double(*f, serializer),
            Bson::Array(items) => {
                let mut seq = serializer.serialize_seq(Some(items.len()))?;
                for item in items {
                    seq.serialize_element(&BsonJson(item))?;
                }
                seq.end()
            }
            Bson::Document(doc) => DocJson(doc).serialize(serializer),
            Bson::ObjectId(oid) => serialize_oid(*oid, serializer),
            Bson::DateTime(dt) => serialize_datetime(*dt, serializer),
            Bson::Binary(b) => serialize_binary(&b.bytes, b.subtype, serializer),
            Bson::RegularExpression(re) => {
                serialize_regex(re.pattern.as_str(), re.options.as_str(), serializer)
            }
            Bson::Timestamp(ts) => serialize_timestamp(*ts, serializer),
            Bson::Decimal128(d) => serialize_decimal128(*d, serializer),
            Bson::MinKey => serialize_single_entry_map(serializer, "$minKey", &1i32),
            Bson::MaxKey => serialize_single_entry_map(serializer, "$maxKey", &1i32),
            Bson::JavaScriptCode(c) => serialize_single_entry_map(serializer, "$code", c.as_str()),
            Bson::JavaScriptCodeWithScope(c) => {
                let mut map = serializer.serialize_map(Some(2))?;
                map.serialize_entry("$code", c.code.as_str())?;
                map.serialize_entry("$scope", &DocJson(&c.scope))?;
                map.end()
            }
        }
    }
}

/// Convert an owned JSON value into BSON, honouring Extended JSON wrappers and
/// moving strings and object keys instead of cloning them.
pub fn json_to_bson_owned(value: Value) -> Result<Bson, ApiError> {
    Ok(match value {
        Value::Null => Bson::Null,
        Value::Bool(b) => Bson::Boolean(b),
        Value::String(s) => Bson::String(s),
        Value::Number(n) => number_to_bson(&n)?,
        Value::Array(items) => {
            let mut out = Vec::with_capacity(items.len());
            for item in items {
                out.push(json_to_bson_owned(item)?);
            }
            Bson::Array(out)
        }
        Value::Object(map) => {
            if let Some(bson) = extended_json(&map)? {
                bson
            } else {
                let mut doc = Document::new();
                for (key, value) in map {
                    doc.insert(key, json_to_bson_owned(value)?);
                }
                Bson::Document(doc)
            }
        }
    })
}

/// Convert a JSON object into a BSON document, rejecting anything else.
pub fn json_to_document(value: &Value) -> Result<Document, ApiError> {
    match json_to_bson(value)? {
        Bson::Document(doc) => Ok(doc),
        _ => Err(ApiError::bad_request("expected a JSON object")),
    }
}

/// Convert an owned JSON object into a BSON document, rejecting anything else,
/// moving strings and object keys instead of cloning them.
pub fn json_to_document_owned(value: Value) -> Result<Document, ApiError> {
    match json_to_bson_owned(value)? {
        Bson::Document(doc) => Ok(doc),
        _ => Err(ApiError::bad_request("expected a JSON object")),
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn a_decimal128_operand_in_extended_json_reaches_add_to_set_intact() {
        // `$addToSet` takes the operand and identifies it by its value, so the
        // JSON boundary must hand it over as a `Decimal128` rather than a nested
        // document (which would be a second member beside the equal number).
        let update = json_to_bson(&json!({
            "$addToSet": { "t": { "$numberDecimal": "1" } }
        }))
        .unwrap();
        let Bson::Document(update) = update else { panic!("not a document") };
        assert_eq!(
            update.get_document("$addToSet").unwrap().get("t"),
            Some(&Bson::Decimal128("1".parse().unwrap()))
        );
        let parsed = kimmy_query::update::parse(&update).expect("accepted");
        let mut stored = bson::doc! { "t": [1] };
        kimmy_query::update::apply(&parsed, &mut stored, 0).unwrap();
        assert_eq!(
            stored.get_array("t").unwrap().len(),
            1,
            "1 and Decimal128(\"1\") are one member"
        );
    }

    fn round_trip(value: Value) -> Value {
        bson_to_json(&json_to_bson(&value).unwrap())
    }

    #[test]
    fn plain_json_round_trips() {
        let v = json!({ "s": "text", "b": true, "n": null, "a": [1, 2, 3] });
        assert_eq!(round_trip(v.clone()), v);
    }

    #[test]
    fn whole_numbers_stay_integers() {
        // Widening to f64 would break $type queries and lose precision above
        // 2^53.
        assert_eq!(json_to_bson(&json!(42)).unwrap(), Bson::Int32(42));
        assert_eq!(json_to_bson(&json!(3_000_000_000i64)).unwrap(), Bson::Int64(3_000_000_000));
        assert_eq!(json_to_bson(&json!(1.5)).unwrap(), Bson::Double(1.5));
    }

    #[test]
    fn large_integers_survive_the_round_trip_exactly() {
        let big = 9_007_199_254_740_993i64;
        assert_eq!(json_to_bson(&json!(big)).unwrap(), Bson::Int64(big));
        assert_eq!(round_trip(json!(big)), json!(big));
    }

    #[test]
    fn object_ids_use_extended_json() {
        let oid = bson::oid::ObjectId::new();
        let value = json!({ "$oid": oid.to_hex() });
        assert_eq!(json_to_bson(&value).unwrap(), Bson::ObjectId(oid));
        assert_eq!(round_trip(value.clone()), value);
    }

    #[test]
    fn regular_expressions_and_timestamps_use_extended_json_both_ways() {
        let re = json!({ "$regularExpression": { "pattern": "ab+c", "options": "i" } });
        let Bson::RegularExpression(parsed) = json_to_bson(&re).unwrap() else {
            panic!("not a regex")
        };
        assert_eq!((parsed.pattern.as_str(), parsed.options.as_str()), ("ab+c", "i"));
        assert_eq!(round_trip(re.clone()), re);
        // BSON keeps the options in alphabetical order.
        let Bson::RegularExpression(sorted) =
            json_to_bson(&json!({ "$regularExpression": { "pattern": "a", "options": "xsi" } }))
                .unwrap()
        else {
            panic!("not a regex")
        };
        assert_eq!(sorted.options.as_str(), "isx");

        let ts = json!({ "$timestamp": { "t": 1_700_000_000u32, "i": 7 } });
        assert_eq!(
            json_to_bson(&ts).unwrap(),
            Bson::Timestamp(bson::Timestamp { time: 1_700_000_000, increment: 7 })
        );
        assert_eq!(round_trip(ts.clone()), ts);
        let max = json!({ "$timestamp": { "t": u32::MAX, "i": u32::MAX } });
        assert_eq!(round_trip(max.clone()), max);

        for bad in [
            json!({ "$regularExpression": "a" }),
            json!({ "$regularExpression": { "pattern": "a" } }),
            json!({ "$regularExpression": { "pattern": 1, "options": "" } }),
            json!({ "$regularExpression": { "pattern": "a\u{0}b", "options": "" } }),
            json!({ "$regularExpression": { "pattern": "a", "options": "i\u{0}" } }),
            json!({ "$regularExpression": { "pattern": "a", "options": "", "x": 1 } }),
            json!({ "$timestamp": 5 }),
            json!({ "$timestamp": { "t": 1 } }),
            json!({ "$timestamp": { "t": -1, "i": 1 } }),
            json!({ "$timestamp": { "t": 4_294_967_296u64, "i": 1 } }),
            json!({ "$timestamp": { "t": "1", "i": 1 } }),
            json!({ "$timestamp": { "t": 1.5, "i": 1 } }),
        ] {
            assert!(json_to_bson(&bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn a_regex_value_sent_over_json_reaches_regex_match() {
        let expr = json_to_bson(&json!({
            "$regexMatch": {
                "input": "xabcx",
                "regex": { "$regularExpression": { "pattern": "ABC", "options": "i" } }
            }
        }))
        .unwrap();
        let parsed = kimmy_query::expr::Expr::parse(&expr).expect("accepted");
        assert_eq!(parsed.eval(&Document::new()).unwrap(), Bson::Boolean(true));
        let ty = json_to_bson(&json!({
            "$type": { "$regularExpression": { "pattern": "a", "options": "" } }
        }))
        .unwrap();
        let ty = kimmy_query::expr::Expr::parse(&ty).expect("accepted");
        assert_eq!(ty.eval(&Document::new()).unwrap(), Bson::String("regex".into()));
    }

    #[test]
    fn dates_accept_millis_and_rfc3339() {
        assert_eq!(
            json_to_bson(&json!({ "$date": 1_700_000_000_000i64 })).unwrap(),
            Bson::DateTime(bson::DateTime::from_millis(1_700_000_000_000))
        );
        let parsed = json_to_bson(&json!({ "$date": "2023-11-14T22:13:20Z" })).unwrap();
        assert!(matches!(parsed, Bson::DateTime(_)));
    }

    #[test]
    fn explicit_number_wrappers_are_honoured() {
        assert_eq!(
            json_to_bson(&json!({ "$numberLong": "9007199254740993" })).unwrap(),
            Bson::Int64(9_007_199_254_740_993)
        );
        assert_eq!(json_to_bson(&json!({ "$numberInt": "7" })).unwrap(), Bson::Int32(7));
    }

    #[test]
    fn binary_round_trips() {
        let value = json!({ "$binary": { "base64": "AQIDBA==", "subType": "00" } });
        let bson = json_to_bson(&value).unwrap();
        assert!(matches!(&bson, Bson::Binary(b) if b.bytes == vec![1, 2, 3, 4]));
        assert_eq!(round_trip(value.clone()), value);
    }

    #[test]
    fn binary_subtypes_survive_the_round_trip() {
        use bson::spec::BinarySubtype;

        // The encoder always wrote the subtype; the decoder used to discard
        // it, so a UUID read back and written again came back generic.
        let uuid = json!({ "$binary": { "base64": "AQIDBA==", "subType": "04" } });
        assert!(matches!(
            json_to_bson(&uuid).unwrap(),
            Bson::Binary(b) if b.subtype == BinarySubtype::Uuid
        ));
        assert_eq!(round_trip(uuid.clone()), uuid);

        let user_defined = json!({ "$binary": { "base64": "", "subType": "de" } });
        assert!(matches!(
            json_to_bson(&user_defined).unwrap(),
            Bson::Binary(b) if b.subtype == BinarySubtype::UserDefined(0xde)
        ));
        assert_eq!(round_trip(user_defined.clone()), user_defined);

        // Absent is generic, for the caller who never heard of subtypes.
        assert!(matches!(
            json_to_bson(&json!({ "$binary": { "base64": "AA==" } })).unwrap(),
            Bson::Binary(b) if b.subtype == BinarySubtype::Generic
        ));
        // Present and malformed is a malformed wrapper, not a silent generic.
        assert!(
            json_to_bson(&json!({ "$binary": { "base64": "AA==", "subType": "zz" } })).is_err()
        );
        assert!(json_to_bson(&json!({ "$binary": { "base64": "AA==", "subType": 4 } })).is_err());
    }

    #[test]
    fn a_single_key_object_that_is_not_a_wrapper_stays_a_document() {
        // `{"$oid": ...}` is special; `{"total": 1}` must not be.
        let v = json!({ "total": 1 });
        assert_eq!(round_trip(v.clone()), v);
        // An unknown $-prefixed key is a plain field, not a failed wrapper.
        let v = json!({ "$unknown": 1 });
        assert_eq!(round_trip(v.clone()), v);
    }

    #[test]
    fn a_malformed_wrapper_is_an_error_rather_than_a_silent_document() {
        assert!(json_to_bson(&json!({ "$oid": "not-hex" })).is_err());
        assert!(json_to_bson(&json!({ "$numberLong": "abc" })).is_err());
        assert!(json_to_bson(&json!({ "$date": true })).is_err());
        assert!(json_to_bson(&json!({ "$numberDecimal": "abc" })).is_err());
        assert!(json_to_bson(&json!({ "$numberDecimal": 1.5 })).is_err());
    }

    /// The texts `bson`'s own parser took as numbers, and a value that would
    /// need rounding, are refused, `400`, naming the text and the reason.
    #[test]
    fn a_decimal128_text_that_is_not_a_number_is_refused_naming_it() {
        for (text, why) in [
            ("", "not a decimal number"),
            (".", "not a decimal number"),
            ("-", "not a decimal number"),
            ("++1", "not a decimal number"),
            ("-+1", "not a decimal number"),
            ("0+5", "not a decimal number"),
            ("e100", "not a decimal number"),
            ("+.E+1", "not a decimal number"),
            (" 1", "not a decimal number"),
            ("1.0000000000000000000000000000000001", "more than 34 significant digits"),
            ("1E+6145", "above the largest Decimal128"),
            ("1E-6177", "below the smallest Decimal128"),
        ] {
            let err = json_to_bson(&json!({ "$numberDecimal": text })).unwrap_err();
            assert_eq!(err.status, axum::http::StatusCode::BAD_REQUEST, "{text:?}");
            let message = err.message.to_string();
            assert!(
                message.starts_with(&format!("invalid $numberDecimal: {}: ", json!(text)))
                    && message.contains(why),
                "{text:?}: {message}"
            );
        }
    }

    #[test]
    fn decimal128_is_read_as_it_is_written() {
        // `bson_to_json` has always emitted `$numberDecimal`; the decoder did
        // not read it, so the same value was a nested document in the
        // request that stored it and a Decimal128 after every re-decode of
        // the stored bytes — and an index keyed the two differently on the
        // member that accepted the write (ADR-139).
        let v = json!({ "$numberDecimal": "1.5" });
        assert!(matches!(json_to_bson(&v).unwrap(), Bson::Decimal128(_)));
        assert_eq!(round_trip(v.clone()), v);

        for text in [
            "0",
            "-0",
            "1E+3",
            "1.000",
            "NaN",
            "Infinity",
            "-Infinity",
            "9999999999999999999999999999999999",
            "1.234567890123456789012345678901234E-6143",
            // Exact, though written with more than 34 digits or past the
            // exponent range: the value is kept, zeros dropped or clamped.
            "1.0000000000000000000000000000000000000",
            "1E+6144",
            "0E+9999",
            "+.5",
            "1.",
        ] {
            let b = json_to_bson(&json!({ "$numberDecimal": text })).unwrap();
            assert!(matches!(b, Bson::Decimal128(_)), "{text}");
            // What the edge shows for a stored value reads back as that
            // value, and the JSON form is a fixed point.
            let j = bson_to_json(&b);
            assert_eq!(json_to_bson(&j).unwrap(), b, "{text}");
            assert_eq!(bson_to_json(&json_to_bson(&j).unwrap()), j, "{text}");
        }

        // A signalling NaN and a NaN's payload are read, as the syntax allows,
        // and shown as MongoDB shows every NaN, `NaN`, which is a fixed point.
        for text in ["sNaN", "NaN123", "-NaN"] {
            let b = json_to_bson(&json!({ "$numberDecimal": text })).unwrap();
            let j = bson_to_json(&b);
            assert_eq!(j, json!({ "$numberDecimal": "NaN" }), "{text}");
            assert_eq!(bson_to_json(&json_to_bson(&j).unwrap()), j, "{text}");
        }

        // The value in memory is the value a re-decode of its bytes yields,
        // which is what lets every path file it the same way.
        let doc = json_to_document(&json!({ "v": { "$numberDecimal": "1.5" } })).unwrap();
        let bytes = bson::serialize_to_vec(&doc).unwrap();
        let again: bson::Document = bson::deserialize_from_slice(&bytes).unwrap();
        assert_eq!(doc, again);
        assert!(matches!(again.get("v"), Some(Bson::Decimal128(_))));
    }

    /// A JSON number becomes the double it denotes, to the last bit: the edge
    /// relies on `serde_json`'s `float_roundtrip` feature, declared in the
    /// workspace. This crate's own tests get the feature from `jsonschema`
    /// too, so they cannot see the declaration go (the guard below can);
    /// `kimmyd/tests/json_floats.rs`, built without `jsonschema`, holds the
    /// same cases where the loss shows.
    #[test]
    fn a_json_number_is_the_double_it_denotes_to_the_last_bit() {
        for (text, bits) in [
            ("2.2250738585072011e-308", 0x000f_ffff_ffff_ffff_u64),
            ("1.00000000000000011102230246251565404236316680908203125", 0x3ff0_0000_0000_0000),
            ("1.2345678901234567e-300", 0x01aa_74fe_1c1e_8908),
        ] {
            let value: Value = serde_json::from_str(text).unwrap();
            match json_to_bson(&value).unwrap() {
                Bson::Double(v) => assert_eq!(v.to_bits(), bits, "{text}"),
                other => panic!("{text}: {other:?}"),
            }
        }
    }

    /// The declaration the edge's float parsing rests on, read from the
    /// workspace manifest, so a workspace-wide test run, whose feature
    /// unification hides its loss, still sees it go; and every crate takes
    /// `serde_json` from the workspace, so every one gets the feature.
    #[test]
    fn the_workspace_declares_serde_jsons_float_roundtrip_and_every_crate_inherits_it() {
        let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
        let manifest = std::fs::read_to_string(root.join("Cargo.toml")).unwrap();
        let declaration = manifest
            .lines()
            .find(|l| l.starts_with("serde_json = "))
            .expect("serde_json is a workspace dependency");
        assert!(declaration.contains("\"float_roundtrip\""), "{declaration}");
        assert!(declaration.contains("\"preserve_order\""), "{declaration}");

        let mut checked = 0;
        for entry in std::fs::read_dir(root.join("crates")).unwrap() {
            let path = entry.unwrap().path().join("Cargo.toml");
            let Ok(text) = std::fs::read_to_string(&path) else { continue };
            for line in text.lines().filter(|l| l.trim_start().starts_with("serde_json")) {
                assert_eq!(
                    line.trim(),
                    "serde_json.workspace = true",
                    "{}: serde_json must come from the workspace, with its features",
                    path.display()
                );
                checked += 1;
            }
        }
        assert!(checked >= 8, "premise: {checked} crates declare serde_json");
    }

    #[test]
    fn non_finite_doubles_do_not_become_null() {
        // JSON has no NaN; emitting null would turn a number into a missing
        // value on the way out.
        let out = bson_to_json(&Bson::Double(f64::NAN));
        assert_eq!(out, json!({ "$numberDouble": "NaN" }));
        let negative_nan = f64::from_bits(f64::NAN.to_bits() | (1 << 63));
        assert!(negative_nan.is_sign_negative() && negative_nan.is_nan());
        let out = bson_to_json(&Bson::Double(negative_nan));
        assert_eq!(out, json!({ "$numberDouble": "NaN" }));
        let out = bson_to_json(&Bson::Double(f64::INFINITY));
        assert_eq!(out, json!({ "$numberDouble": "Infinity" }));
        let out = bson_to_json(&Bson::Double(f64::NEG_INFINITY));
        assert_eq!(out, json!({ "$numberDouble": "-Infinity" }));
        // What is spelled comes back as the same value.
        for spelled in ["NaN", "Infinity", "-Infinity"] {
            let doc = json_to_document(&json!({ "v": { "$numberDouble": spelled } })).unwrap();
            assert!(matches!(doc.get("v"), Some(Bson::Double(_))), "{spelled}");
        }
    }

    #[test]
    fn nested_wrappers_convert_inside_documents_and_arrays() {
        let oid = bson::oid::ObjectId::new();
        let value = json!({ "items": [ { "id": { "$oid": oid.to_hex() } } ] });
        let doc = json_to_document(&value).unwrap();
        let items = doc.get_array("items").unwrap();
        let first = items[0].as_document().unwrap();
        assert_eq!(first.get("id"), Some(&Bson::ObjectId(oid)));
    }

    #[test]
    fn key_order_survives_the_boundary_in_both_directions() {
        // Parsed from text rather than built with `json!`, because the text is
        // what a request body is. Without `preserve_order` on `serde_json`
        // the map sorted these on the way in and every update operator,
        // sort key and stored field crossed the boundary in alphabetical
        // order, whatever the client wrote (ADR-120).
        let value: Value =
            serde_json::from_str(r#"{"zeta":1,"alpha":{"y":2,"x":1},"mid":3}"#).unwrap();
        let doc = json_to_document(&value).unwrap();
        let keys: Vec<&str> = doc.keys().map(String::as_str).collect();
        assert_eq!(keys, vec!["zeta", "alpha", "mid"]);
        let inner: Vec<&str> =
            doc.get_document("alpha").unwrap().keys().map(String::as_str).collect();
        assert_eq!(inner, vec!["y", "x"]);

        // And back out in the order BSON holds, which is what a client reads.
        assert_eq!(
            document_to_json(&doc).to_string(),
            r#"{"zeta":1,"alpha":{"y":2,"x":1},"mid":3}"#
        );
    }

    #[test]
    fn non_objects_are_rejected_where_a_document_is_required() {
        assert!(json_to_document(&json!([1, 2])).is_err());
        assert!(json_to_document(&json!("text")).is_err());
    }

    #[test]
    fn owned_conversion_matches_borrowed_across_values_key_order_and_errors() {
        let oid = bson::oid::ObjectId::new();
        let valid: Vec<Value> = vec![
            serde_json::from_str(r#"{"zeta":1,"alpha":{"y":2,"x":1},"mid":3}"#).unwrap(),
            json!({
                "null": null,
                "bool": true,
                "i32": 42,
                "i64": 3_000_000_000i64,
                "f64": 1.25,
                "str": "hello 世界",
                "arr": [1, "two", null, { "z": 1, "a": { "$oid": oid.to_hex() } }],
                "oid": { "$oid": oid.to_hex() },
                "date_ms": { "$date": 1_700_000_000_000i64 },
                "date_str": { "$date": "2023-11-14T22:13:20Z" },
                "date_long": { "$date": { "$numberLong": "1700000000000" } },
                "n_long": { "$numberLong": "9007199254740993" },
                "n_int": { "$numberInt": "7" },
                "n_dbl": { "$numberDouble": "Infinity" },
                "n_dec": { "$numberDecimal": "1.50" },
                "bin": { "$binary": { "base64": "AQIDBA==", "subType": "04" } },
                "re": { "$regularExpression": { "pattern": "a+b", "options": "xi" } },
                "ts": { "$timestamp": { "t": 100, "i": 3 } },
                "min": { "$minKey": 1 },
                "max": { "$maxKey": 1 },
                "plain_dollar": { "$unknown": 1 },
                "single": { "total": 1 },
            }),
        ];

        for v in valid {
            let borrowed = json_to_document(&v).unwrap();
            let owned = json_to_document_owned(v).unwrap();
            assert_eq!(owned, borrowed);
            assert_eq!(
                bson::serialize_to_vec(&owned).unwrap(),
                bson::serialize_to_vec(&borrowed).unwrap(),
                "BSON bytes and field order must match identically"
            );
        }

        let invalid: Vec<Value> = vec![
            json!([1, 2]),
            json!("text"),
            json!(null),
            json!(42),
            json!({ "$oid": "not-hex" }),
            json!({ "a": { "$oid": "not-hex" } }),
            json!({ "a": { "$numberLong": "abc" } }),
            json!({ "a": { "$date": true } }),
            json!({ "a": { "$numberDecimal": "1E+6145" } }),
            json!({ "a": { "$binary": { "base64": "AA==", "subType": "zz" } } }),
            json!({ "a": { "$regularExpression": { "pattern": "a\0b", "options": "" } } }),
            json!({ "a": { "$timestamp": { "t": -1, "i": 1 } } }),
        ];

        for v in invalid {
            let err_b = json_to_document(&v).unwrap_err();
            let err_o = json_to_document_owned(v).unwrap_err();
            assert_eq!(err_o.status, err_b.status);
            assert_eq!(err_o.code, err_b.code);
            assert_eq!(err_o.message, err_b.message);
        }
    }

    #[test]
    fn raw_doc_json_and_doc_json_match_document_to_json_byte_for_byte_across_all_bson_types() {
        let oid = bson::oid::ObjectId::from_bytes([
            0x01, 0x23, 0x45, 0x67, 0x89, 0xab, 0xcd, 0xef, 0x10, 0x20, 0x30, 0x40,
        ]);
        let neg_nan = f64::from_bits(f64::NAN.to_bits() | (1u64 << 63));
        let subnormal = f64::from_bits(0x000f_ffff_ffff_ffff_u64);
        let mut doc = Document::new();
        // Deliberately non-alphabetical key order to verify ADR-120 order preservation.
        doc.insert("z_null", Bson::Null);
        doc.insert("a_undef", Bson::Undefined);
        doc.insert("b_true", Bson::Boolean(true));
        doc.insert("b_false", Bson::Boolean(false));
        doc.insert(
            "s_escapes",
            Bson::String(
                "quote\"slash\\ctrl\x00\x08\x0c\n\r\t\x1f/unicode:\u{00e9}\u{4e2d}\u{1f680}".into(),
            ),
        );
        doc.insert("sym", Bson::Symbol("sym_val".into()));
        doc.insert("i32_min", Bson::Int32(i32::MIN));
        doc.insert("i32_max", Bson::Int32(i32::MAX));
        doc.insert("i64_min", Bson::Int64(i64::MIN));
        doc.insert("i64_big", Bson::Int64(9_007_199_254_740_993));
        doc.insert("f_zero", Bson::Double(0.0));
        doc.insert("f_neg_zero", Bson::Double(-0.0));
        doc.insert("f_subnormal", Bson::Double(subnormal));
        doc.insert("f_pi", Bson::Double(std::f64::consts::PI));
        doc.insert("f_min", Bson::Double(f64::MIN));
        doc.insert("f_max", Bson::Double(f64::MAX));
        doc.insert("f_nan", Bson::Double(f64::NAN));
        doc.insert("f_neg_nan", Bson::Double(neg_nan));
        doc.insert("f_inf", Bson::Double(f64::INFINITY));
        doc.insert("f_neg_inf", Bson::Double(f64::NEG_INFINITY));
        doc.insert("oid", Bson::ObjectId(oid));
        doc.insert("dt_neg", Bson::DateTime(bson::DateTime::from_millis(-123_456)));
        doc.insert("dt_pos", Bson::DateTime(bson::DateTime::from_millis(1_700_000_000_000)));
        doc.insert(
            "bin_generic",
            Bson::Binary(bson::Binary {
                subtype: bson::spec::BinarySubtype::Generic,
                bytes: vec![0, 1, 2, 255],
            }),
        );
        doc.insert(
            "bin_uuid",
            Bson::Binary(bson::Binary {
                subtype: bson::spec::BinarySubtype::Uuid,
                bytes: vec![0xaa; 16],
            }),
        );
        doc.insert(
            "bin_user",
            Bson::Binary(bson::Binary {
                subtype: bson::spec::BinarySubtype::UserDefined(0xde),
                bytes: Vec::new(),
            }),
        );
        doc.insert(
            "regex",
            Bson::RegularExpression(bson::Regex {
                pattern: bson::raw::CString::try_from("ab+c\"\\").unwrap(),
                options: bson::raw::CString::try_from("imsx").unwrap(),
            }),
        );
        doc.insert("ts", Bson::Timestamp(bson::Timestamp { time: 1_700_000_000, increment: 42 }));
        doc.insert("dec_val", Bson::Decimal128("123.4500".parse().unwrap()));
        doc.insert("dec_nan", Bson::Decimal128("NaN".parse().unwrap()));
        doc.insert("dec_inf", Bson::Decimal128("Infinity".parse().unwrap()));
        doc.insert("min_k", Bson::MinKey);
        doc.insert("max_k", Bson::MaxKey);
        doc.insert("js", Bson::JavaScriptCode("function() { return 1; }".into()));
        let mut scope = Document::new();
        scope.insert("y", Bson::Int32(2));
        scope.insert("x", Bson::ObjectId(oid));
        doc.insert(
            "js_scope",
            Bson::JavaScriptCodeWithScope(bson::JavaScriptCodeWithScope {
                code: "function() { return x + y; }".into(),
                scope,
            }),
        );
        doc.insert(
            "nested",
            bson::doc! {
                "zeta": 1i32,
                "alpha": [
                    Bson::Null,
                    Bson::ObjectId(oid),
                    Bson::Double(f64::INFINITY),
                    bson::doc! { "k\n\"1": "v\t2", "empty_arr": [], "empty_doc": {} }
                ],
                "mid": true,
            },
        );

        let expected = serde_json::to_string(&document_to_json(&doc)).unwrap();
        let from_doc = serde_json::to_string(&DocJson(&doc)).unwrap();
        let raw_bytes = bson::serialize_to_vec(&doc).unwrap();
        let raw_doc = bson::RawDocument::from_bytes(&raw_bytes).unwrap();
        let from_raw = serde_json::to_string(&RawDocJson(raw_doc)).unwrap();

        assert_eq!(from_doc, expected, "DocJson diverged from document_to_json");
        assert_eq!(from_raw, expected, "RawDocJson diverged from document_to_json");

        // Also check empty document.
        let empty = Document::new();
        let empty_raw_bytes = bson::serialize_to_vec(&empty).unwrap();
        let empty_raw = bson::RawDocument::from_bytes(&empty_raw_bytes).unwrap();
        assert_eq!(serde_json::to_string(&DocJson(&empty)).unwrap(), "{}");
        assert_eq!(serde_json::to_string(&RawDocJson(empty_raw)).unwrap(), "{}");
    }
}
