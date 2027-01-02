//! Identity, stamp and value types of the merge state.

use std::cmp::Ordering;
use std::hash::{Hash, Hasher};
use std::sync::Arc;

use crate::hlc::{Hlc, Stamp};

pub use crate::origin::{Epoch, Origin};

/// One writer incarnation: the node and its epoch. Part of every ordering. The merge state's
/// name for [`Origin`], which lives in [`crate::origin`].
pub type WriterId = Origin;

/// The stamp of a write, ordered by `(hlc, node, epoch)`.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug)]
pub struct MStamp {
    pub hlc: Hlc,
    pub writer: WriterId,
}

impl From<Stamp> for MStamp {
    fn from(stamp: Stamp) -> Self {
        Self { hlc: stamp.hlc, writer: stamp.origin() }
    }
}

/// A refused path: no segments, or a segment with a NUL byte.
#[derive(Debug, thiserror::Error, PartialEq, Eq)]
#[error("merge state: invalid path: {0}")]
pub struct InvalidPath(pub &'static str);

/// A field path: the names from the document root to a field, as a list of segments, never as
/// one dotted string. At most 100 segments (`MAX_VALUE_DEPTH`, the BSON depth limit). A stored document may hold a field named `a.b`, `$x` or the empty string
/// (insert checks no key), which no dotted path expression can reach, so a segment is any
/// string without a NUL byte (a BSON field name cannot hold one); a path has at least one
/// segment. Paths order by their segments, each compared as UTF-8 bytes, so a path sorts before
/// every path it is a prefix of.
///
/// A path below another (`a.b` below `a`) is a field of the sub-document: the state's type rule
/// gives that meaning (see [`MergeState::visible`](super::MergeState::visible)). A flat field is
/// the path of one segment.
///
/// The names are held once, as one string, and a path, its clones and the paths above it that were
/// made from it share that string. A read of a state asks for the parent of every field and clones
/// its path, some of them several times, and at a hundred levels each would be a hundred strings. A
/// state holds each path of its document some three times when it has been decoded, so what a path
/// holds beside the bytes of its names counts too.
#[derive(Clone)]
pub struct Path {
    /// The segments with a NUL byte between each two: those of this path, or of the longer one it
    /// was made from. No segment holds one and it is the least byte, so these strings are equal,
    /// ordered and one the start of the other as the lists of segments are, and comparing them is
    /// one comparison and not one for each level.
    names: Arc<str>,
    /// The bytes of `names` that are this path's.
    len: usize,
}

impl PartialEq for Path {
    fn eq(&self, other: &Self) -> bool {
        self.len == other.len && self.cmp(other) == Ordering::Equal
    }
}

impl Eq for Path {}

impl PartialOrd for Path {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for Path {
    fn cmp(&self, other: &Self) -> Ordering {
        Joined(self.joined()).cmp(&Joined(other.joined()))
    }
}

/// [`Path::joined`] as a key with the order of the paths.
///
/// The ordered maps of a state compare a path some eighty times each time they look for it, and
/// most of those with paths that start as it does: the ones above and below it. Two that lie in
/// one string are ordered by their lengths alone. Others are compared eight bytes at a time and
/// not by the `memcmp` of the platform, which in a static build looks at one byte after another.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) struct Joined<'a>(pub(super) &'a [u8]);

impl PartialOrd for Joined<'_> {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for Joined<'_> {
    fn cmp(&self, other: &Self) -> Ordering {
        let (a, b) = (self.0, other.0);
        let both = a.len().min(b.len());
        if !std::ptr::eq(a.as_ptr(), b.as_ptr()) {
            let ((aw, at), (bw, bt)) = (a[..both].as_chunks::<8>(), b[..both].as_chunks::<8>());
            for (x, y) in aw.iter().zip(bw) {
                if x != y {
                    return u64::from_be_bytes(*x).cmp(&u64::from_be_bytes(*y));
                }
            }
            for (x, y) in at.iter().zip(bt) {
                if x != y {
                    return x.cmp(y);
                }
            }
        }
        a.len().cmp(&b.len())
    }
}

impl Hash for Path {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.joined().hash(state);
    }
}

impl std::fmt::Debug for Path {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_tuple("Path").field(&self.segments()).finish()
    }
}

impl Path {
    /// A path of the given segments.
    pub fn new<I, S>(segments: I) -> Result<Self, InvalidPath>
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        let segments: Vec<String> = segments.into_iter().map(Into::into).collect();
        if segments.is_empty() {
            return Err(InvalidPath("no segments"));
        }
        if segments.iter().any(|s| s.contains('\0')) {
            return Err(InvalidPath("a NUL byte in a segment"));
        }
        // a document nests at most as deep as a value does (the BSON depth limit), so no write names
        // a deeper path, and no decoded state may: the reads recurse once per level
        if segments.len() > super::codec::MAX_VALUE_DEPTH {
            return Err(InvalidPath("deeper than the depth limit of 100 segments"));
        }
        Ok(Self::of(segments))
    }

    fn of(segments: Vec<String>) -> Self {
        Self::whole(&segments.join("\0"))
    }

    fn whole(joined: &str) -> Self {
        Self { names: joined.into(), len: joined.len() }
    }

    /// The path of `depth` segments that `joined` holds with a NUL byte between each two, as a
    /// decoder has read them. `None` if that is no path: no segment, or one with a NUL byte.
    pub(super) fn read(joined: &str, depth: usize) -> Option<Self> {
        let nuls = joined.bytes().filter(|b| *b == 0).count();
        (depth > 0 && nuls == depth - 1).then(|| Self::whole(joined))
    }

    /// The path of the field `name` of the document that `above` names, `None` for the root: as
    /// [`Self::child`], for a walk over a document, which has the names above one by one.
    ///
    /// `None` if that is no path: a name with a NUL byte, or one level too many.
    pub fn below(above: Option<&Path>, name: &str) -> Option<Self> {
        let Some(above) = above else { return Self::flat(name).ok() };
        if name.contains('\0') || above.depth() >= super::codec::MAX_VALUE_DEPTH {
            return None;
        }
        Some(Self::whole(&[above.joined_str(), name].join("\0")))
    }

    /// The first `len` bytes of the names, which end where a segment does.
    fn above(&self, len: usize) -> Self {
        Self { names: Arc::clone(&self.names), len }
    }

    /// The segments, with a NUL byte between each two: a key with the order of the paths.
    pub(super) fn joined(&self) -> &[u8] {
        &self.names.as_bytes()[..self.len]
    }

    /// [`Self::joined`] as the text it is.
    pub(super) fn joined_str(&self) -> &str {
        &self.names[..self.len]
    }

    /// [`Self::joined`] of the path above this one, `None` for a top-level field.
    pub(super) fn joined_above(&self) -> Option<Joined<'_>> {
        self.last_nul().map(|at| Joined(&self.joined()[..at]))
    }

    /// Where the last segment is parted from those above it, `None` for a top-level field.
    fn last_nul(&self) -> Option<usize> {
        self.joined().iter().rposition(|b| *b == 0)
    }

    /// A path of any depth, for the tests that hand the decoders a path they must refuse.
    #[cfg(test)]
    pub(super) fn unchecked(segments: Vec<String>) -> Self {
        Self::of(segments)
    }

    /// The path of one segment: a top-level field.
    pub fn flat(name: &str) -> Result<Self, InvalidPath> {
        Self::new([name])
    }

    /// The segments, outermost first.
    pub fn segments(&self) -> Vec<&str> {
        self.names().collect()
    }

    /// [`Self::segments`] one after the other.
    pub fn names(&self) -> impl Iterator<Item = &str> {
        self.joined_str().split('\0')
    }

    /// How many segments the path has: 1 for a top-level field.
    pub fn depth(&self) -> usize {
        self.joined().iter().filter(|b| **b == 0).count() + 1
    }

    /// The path one level down: this path and `name` as the last segment.
    pub fn child(&self, name: &str) -> Result<Self, InvalidPath> {
        Self::new(self.names().chain([name]))
    }

    /// The path above this one, `None` for a top-level field.
    pub fn parent(&self) -> Option<Path> {
        self.last_nul().map(|at| self.above(at))
    }

    /// The last segment: the field's own name.
    pub fn name(&self) -> &str {
        &self.joined_str()[self.last_nul().map_or(0, |at| at + 1)..]
    }

    /// The paths above this one, outermost first (`a.b.c` gives `a` and `a.b`).
    pub fn ancestors(&self) -> impl Iterator<Item = Path> + '_ {
        let nuls = self.joined().iter().enumerate().filter(|(_, b)| **b == 0);
        nuls.map(|(at, _)| self.above(at))
    }

    /// Is this path strictly below `other` (a descendant, not the path itself)?
    pub fn is_below(&self, other: &Path) -> bool {
        self.joined().strip_prefix(other.joined()).is_some_and(|rest| rest.first() == Some(&0))
    }
}

/// The segments joined by `.`, for messages and for tools that name a path by a dotted string.
/// Not a key: two different paths can print alike.
impl std::fmt::Display for Path {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.segments().join("."))
    }
}

/// A cell value: a BSON value, a map marker, or `Unset`. `Null` is the BSON
/// null, a value like any other: `$set x null` stores it and the field is present. `Unset` is
/// the model's `None`: the absence of a value, what a register holds after an `$unset` (the
/// field is not in the document). Numeric cells (`Unset`, `Int64`) take part in counting; every
/// other variant is a base that starts a generation, so `$inc` on a null is refused.
///
/// Three variants are not plain scalars:
///
/// * An `Array` is ONE atomic value (a register): it is never merged element by element, and two
///   concurrent arrays at one path are an `arrayClash`.
/// * A `Document` is an ordered list of named fields and is legal ONLY inside an `Array` (at any
///   depth; arrays in arrays are fine). There it is part of the atomic value: compared
///   structurally, type for type, field order included. Outside an array a document is not a
///   value of the state at all: it is a map, merged field by field, written as a [`Value::Map`]
///   marker at its path and a cell for each leaf. So a `Document` handed to a write is expanded
///   by the writer, and the state never holds one as a register ([`Value::check_register`]
///   refuses it; so do `Reg::new` and both decoders).
/// * `Map` is the explicit map marker (the model's `MAP`): the register value at a map path
///   that a write of a sub-document puts there, beside the cells of its leaves. It is never a
///   value a caller hands in, and never inside an array.
///
/// The variants keep the BSON types apart: `Int32(2)`, `Int64(2)`, `Double(2.0)` and
/// `Decimal128` of two are four different values. A `Decimal128` is its 16 bytes, as BSON
/// stores it.
#[derive(Clone, Debug)]
pub enum Value {
    Unset,
    Null,
    Int32(i32),
    Int64(i64),
    Double(f64),
    /// The 16 bytes of a BSON Decimal128, compared and encoded as they are.
    Decimal128([u8; 16]),
    String(String),
    Bool(bool),
    /// A BSON date: milliseconds since the Unix epoch.
    Date(i64),
    ObjectId([u8; 12]),
    Binary {
        subtype: u8,
        bytes: Vec<u8>,
    },
    /// A BSON timestamp: seconds and an ordinal.
    Timestamp {
        time: u32,
        increment: u32,
    },
    Regex {
        pattern: String,
        options: String,
    },
    /// An array, atomic: the whole array is the register value.
    Array(Vec<Value>),
    /// A document: named fields in order. Legal only inside an `Array`; see above.
    Document(Vec<(String, Value)>),
    /// The explicit map marker. See above.
    Map,
    /// The IMPLICIT map marker (the model's `MAPI`): the register value a leaf write puts at
    /// each ancestor map the writer did not see. It reads as an empty map, like [`Value::Map`],
    /// and is never a loser the join reports. Like `Map` it is never a value a caller hands in
    /// and never inside an array.
    ImplicitMap,
}

/// A value that is not legal where it was put.
#[derive(Clone, Debug, thiserror::Error, PartialEq, Eq)]
pub enum InvalidValue {
    /// A document as a register: only inside an array is a document a value.
    #[error("merge state: a document is a value only inside an array")]
    DocumentAsRegister,
    /// The map marker inside an array or a document, or handed to a write.
    #[error("merge state: the map marker is not a value a caller can write or an array can hold")]
    MapMarker,
    /// Arrays and documents nested past the BSON depth limit.
    #[error("merge state: a value is nested too deep")]
    TooDeep,
    /// A written document names a field twice, or a field name has a NUL byte.
    #[error("merge state: a document field name is repeated or has a NUL byte")]
    BadFieldName,
    /// A BSON type the merge state cannot hold (see `merge_state::bridge`): JavaScript code,
    /// symbol, DB pointer, min key, max key and undefined. Refused on `field` collections.
    #[error("merge state: the BSON type {0} cannot be stored under the field merge policy")]
    UnsupportedType(&'static str),
    /// A merge-state value with no BSON form (an unset where a value is wanted, a regex with a
    /// NUL byte, a value that is not a document where one is wanted).
    #[error("merge state: no BSON value for {0}")]
    NoBsonForm(&'static str),
}

impl Value {
    /// A plain value of a cell: not an unset and not the map marker (the model's `is_val`).
    pub fn is_plain(&self) -> bool {
        !matches!(self, Value::Unset | Value::Map | Value::ImplicitMap)
    }

    /// A map marker of either kind (the model's `MARKERS`): the explicit [`Value::Map`] or the
    /// implicit [`Value::ImplicitMap`].
    pub fn is_marker(&self) -> bool {
        matches!(self, Value::Map | Value::ImplicitMap)
    }

    /// May this value be a register of the state? Not a top-level `Document`; an array's
    /// elements may be anything but the map marker (documents among them, at any depth).
    pub fn check_register(&self) -> Result<(), InvalidValue> {
        self.check_register_at(0)
    }

    /// [`Value::check_register`] for a value whose own level is `depth` (a cell at a path of
    /// `depth` segments holds it).
    fn check_register_at(&self, depth: usize) -> Result<(), InvalidValue> {
        match self {
            Value::Document(_) => Err(InvalidValue::DocumentAsRegister),
            Value::Map | Value::ImplicitMap => Ok(()),
            v => v.check_element(depth),
        }
    }

    /// May this value be inside an array (`depth` levels of arrays and documents down)?
    fn check_element(&self, depth: usize) -> Result<(), InvalidValue> {
        match self {
            Value::Map | Value::ImplicitMap => Err(InvalidValue::MapMarker),
            Value::Array(a) => {
                if depth >= super::codec::MAX_VALUE_DEPTH {
                    return Err(InvalidValue::TooDeep);
                }
                a.iter().try_for_each(|x| x.check_element(depth + 1))
            }
            Value::Document(f) => {
                if depth >= super::codec::MAX_VALUE_DEPTH {
                    return Err(InvalidValue::TooDeep);
                }
                f.iter().try_for_each(|(_, x)| x.check_element(depth + 1))
            }
            _ => Ok(()),
        }
    }

    /// May a caller hand this value to a write? Anything `check_register` takes, and a
    /// `Document` at any level of a sub-document (the writer expands it into a map): its field
    /// names must be distinct and free of NUL bytes, and no map marker.
    pub fn check_input(&self) -> Result<(), InvalidValue> {
        self.check_input_at(0)
    }

    /// [`Value::check_input`] for a value held by a cell at a path of `path_len` segments: the
    /// path and the value nest in one document, so the path's segments count against the depth
    /// limit with the value's own levels (a path of N segments holds a value at most 100 - N levels
    /// deep; one level more is `TooDeep`). Every entry that takes a path and a value uses this one.
    pub fn check_input_under(&self, path_len: usize) -> Result<(), InvalidValue> {
        self.check_input_at(path_len)
    }

    /// [`Value::check_input`] for a value `depth` documents down: a document nested as deep as the
    /// depth limit allows is refused (`TooDeep`) before the recursion goes past it.
    fn check_input_at(&self, depth: usize) -> Result<(), InvalidValue> {
        match self {
            Value::Document(_) if depth >= super::codec::MAX_VALUE_DEPTH => {
                Err(InvalidValue::TooDeep)
            }
            Value::Document(f) => {
                let mut names: Vec<&str> = f.iter().map(|(n, _)| n.as_str()).collect();
                names.sort_unstable();
                if names.iter().any(|n| n.contains('\0')) || names.windows(2).any(|w| w[0] == w[1])
                {
                    return Err(InvalidValue::BadFieldName);
                }
                f.iter().try_for_each(|(_, x)| x.check_input_at(depth + 1))
            }
            Value::Map | Value::ImplicitMap => Err(InvalidValue::MapMarker),
            v => v.check_register_at(depth),
        }
    }

    #[cfg(any(test, feature = "merge-mutants"))]
    /// Does this value hold a `Document` anywhere? The version 1 form cannot spell one.
    pub(super) fn contains_document(&self) -> bool {
        match self {
            Value::Document(_) => true,
            Value::Array(a) => a.iter().any(Value::contains_document),
            _ => false,
        }
    }

    /// The model's `numeric()`, extended: `None` (`Unset`) or an `Int32`, `Int64` or
    /// `Decimal128`. A write of one of these is a base of the generation it finds, and keeps the
    /// increments it had seen out of the count (the `absorbed` pair of a slot); any other value starts a
    /// generation. A `Double` is NOT here: doubles are not counters (Q6), a `$set` of a double
    /// over a counter is a hard overwrite like a string, and `$inc` of a double base is a
    /// register write.
    pub fn is_numeric(&self) -> bool {
        matches!(self, Value::Unset | Value::Int32(_) | Value::Int64(_) | Value::Decimal128(_))
    }
}

impl Value {
    /// The model's `same(a, b)`: the write diff compares value AND type, so `$set 2`
    /// over a stored `2.0` is a write, and so is an `Int32` over an `Int64` of the same number.
    /// A missing field (`None`) is the same as `Unset`, not as `Null`: `$set x null` over a
    /// missing field is a write.
    ///
    /// The rule: a no-op is a write that would leave the stored representation
    /// byte-identical. So doubles compare by bit pattern (`0.0` is not `-0.0`, and a NaN is the
    /// same as a NaN of the same bits), a `Decimal128` by its 16 bytes (`1.0` and `1.00` differ),
    /// an array element by element and a document in an array field by field in order. That is
    /// the equality of [`Value`] itself.
    pub fn same(current: Option<&Value>, new: &Value) -> bool {
        current.unwrap_or(&Value::Unset) == new
    }
}

// Structural equality of states: values of different types are never equal and
// doubles compare by bit pattern, so that equality agrees with the encoding.
// (The write diff uses `Value::same`, which is this equality.) There is no order on
// values: a register is decided by its stamp, never by comparing two values.
impl PartialEq for Value {
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (Value::Unset, Value::Unset) | (Value::Null, Value::Null) => true,
            (Value::Int32(a), Value::Int32(b)) => a == b,
            (Value::Int64(a), Value::Int64(b)) => a == b,
            (Value::Double(a), Value::Double(b)) => a.to_bits() == b.to_bits(),
            (Value::Decimal128(a), Value::Decimal128(b)) => a == b,
            (Value::String(a), Value::String(b)) => a == b,
            (Value::Bool(a), Value::Bool(b)) => a == b,
            (Value::Date(a), Value::Date(b)) => a == b,
            (Value::ObjectId(a), Value::ObjectId(b)) => a == b,
            (Value::Binary { subtype: s, bytes: a }, Value::Binary { subtype: t, bytes: b }) => {
                s == t && a == b
            }
            (
                Value::Timestamp { time: t, increment: i },
                Value::Timestamp { time: u, increment: j },
            ) => t == u && i == j,
            (Value::Regex { pattern: p, options: o }, Value::Regex { pattern: q, options: r }) => {
                p == q && o == r
            }
            (Value::Array(a), Value::Array(b)) => a == b,
            (Value::Document(a), Value::Document(b)) => a == b,
            (Value::Map, Value::Map) | (Value::ImplicitMap, Value::ImplicitMap) => true,
            _ => false,
        }
    }
}

/// The kind of a loss record.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug)]
pub enum LossKind {
    Clash,
    DeleteWon,
    InsertLost,
    /// Declared for the retired-writer rule; not produced in P0.
    RetiredWriter,
    /// A scalar or array write against a cell below it, concurrent by the version vectors (the side the
    /// type rule hides loses): produced by the join.
    TypeClash,
    /// Two concurrent array registers at one path: produced by the join (a `clash` of arrays reads as this
    /// kind unless the options say otherwise).
    ArrayClash,
}

/// What a loss record is about: the whole document (`insertLost` of a superseded insert), or one
/// field. They are different things even when a field is literally named `_`, which is the name
/// the version 1 spelling and the reference model give the whole document: that is why this is
/// a variant and not a [`Path`].
///
/// Ordering: by the path the version 1 form writes (the whole document as the one segment `_`),
/// the whole document first among equals. That keeps the order of the version 1 bytes exactly
/// what it was when a loss was keyed by a path alone.
#[derive(Clone, PartialEq, Eq, Hash, Debug)]
pub enum LossAt {
    Document,
    Field(Path),
}

impl LossAt {
    /// The field this record is about, `None` for the whole document.
    pub fn field(&self) -> Option<&Path> {
        match self {
            LossAt::Document => None,
            LossAt::Field(p) => Some(p),
        }
    }

    /// The path the version 1 form writes for this record. A field literally named `_` has the
    /// same one, which is a known collision of that form (see `codec.rs`).
    #[cfg(any(test, feature = "merge-mutants"))]
    pub(super) fn v1_path(&self) -> Path {
        match self {
            LossAt::Document => Path::of(vec!["_".to_string()]),
            LossAt::Field(p) => p.clone(),
        }
    }
}

/// Where the whole document (the segment `_`) sorts against the field `q`: by that path, and
/// before a field literally named `_`.
fn document_against(q: &Path) -> std::cmp::Ordering {
    std::iter::once("_").cmp(q.names()).then(std::cmp::Ordering::Less)
}

impl Ord for LossAt {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        match (self, other) {
            (LossAt::Document, LossAt::Document) => std::cmp::Ordering::Equal,
            (LossAt::Document, LossAt::Field(q)) => document_against(q),
            (LossAt::Field(p), LossAt::Document) => document_against(p).reverse(),
            (LossAt::Field(p), LossAt::Field(q)) => p.cmp(q),
        }
    }
}

impl PartialOrd for LossAt {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl From<Path> for LossAt {
    fn from(p: Path) -> Self {
        LossAt::Field(p)
    }
}

/// For messages: the field's dotted path, or `_` for the whole document. Not a key (a field
/// named `_` prints alike).
impl std::fmt::Display for LossAt {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            LossAt::Document => f.write_str("_"),
            LossAt::Field(p) => p.fmt(f),
        }
    }
}

/// The key of a loss record: kind, what it is about and the stamp of the lost write. Ordered so
/// that it can key a `BTreeMap`.
#[derive(Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Debug)]
pub struct LossKey {
    pub kind: LossKind,
    pub at: LossAt,
    pub stamp: MStamp,
}

/// The fewest records a document keeps, the most (also the bound a decode refuses past), and the same for the cut of a
/// record's value in bytes of its compact encoding (Step 4, design 3.1 and 3.3). `K` and the cut are per collection,
/// fixed at its creation; the defaults of a new collection are the minima, raisable to the maxima.
pub const MIN_LOSS_CAP: usize = 4;
pub const MAX_LOSS_CAP: usize = 64;
pub const MIN_LOSS_CUT: usize = 64;
pub const MAX_LOSS_CUT: usize = 4096;

impl LossKey {
    /// The order the cap keeps the greatest of: the loser's stamp first (all members share it, detection time they
    /// do not), then what the record is about and its kind, so that records of one losing write are cut
    /// deterministically. A different total order from the derived one, which is the map's.
    pub fn rank_cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.stamp
            .cmp(&other.stamp)
            .then_with(|| self.at.cmp(&other.at))
            .then_with(|| self.kind.cmp(&other.kind))
    }

    /// A record about the field `path`.
    pub fn field(kind: LossKind, path: Path, stamp: MStamp) -> Self {
        Self { kind, at: LossAt::Field(path), stamp }
    }

    /// A record about the whole document.
    pub fn document(kind: LossKind, stamp: MStamp) -> Self {
        Self { kind, at: LossAt::Document, stamp }
    }
}

/// What a loss record keeps of the lost write.
#[derive(Clone, PartialEq, Debug)]
pub enum LossValue {
    /// A lost register value.
    Value(Value),
    /// A lost counter slot total.
    Total(super::Num),
    /// The field order of a lost whole document (`insertLost` on `"_"`).
    Fields(Vec<Path>),
    /// A lost register value cut to the collection's cut: what is kept is the part of the value that fit
    /// (a prefix of a string, of binary data, or the leading whole elements of an array). The flag is part of the
    /// value, so two members that cut one value to equal bytes hold one value for one key.
    CutValue(Value),
    /// The leading paths of a lost document's field order that fit the cut.
    CutFields(Vec<Path>),
}

#[cfg(test)]
mod path_order_tests {
    use proptest::prelude::*;

    use super::*;

    fn any_segments() -> impl Strategy<Value = Vec<String>> {
        let name = prop_oneof![
            4 => proptest::sample::select(vec!["a", "b", "", "a-name-of-over-eight", "é"])
                .prop_map(str::to_string),
            1 => "[ab]{0,12}",
        ];
        proptest::collection::vec(name, 1..12)
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(20_000))]

        /// The order of two paths is that of their segments, each compared by its bytes, also where
        /// both lie in one string.
        #[test]
        fn paths_order_and_are_equal_as_their_segments(
            a in any_segments(),
            b in any_segments(),
            shared in 0usize..12,
        ) {
            let mut b = b;
            let shared = shared.min(a.len()).min(b.len());
            b[..shared].clone_from_slice(&a[..shared]);
            let (p, q) = (Path::new(a.clone()).unwrap(), Path::new(b.clone()).unwrap());
            let mut all: Vec<(Vec<String>, Path)> = vec![(a.clone(), p.clone()), (b, q)];
            let above = p.ancestors().enumerate();
            all.extend(above.map(|(at, above)| (a[..=at].to_vec(), above)));
            for (segments, path) in &all {
                prop_assert_eq!(path.segments(), segments.iter().collect::<Vec<_>>());
                for (others, other) in &all {
                    prop_assert_eq!(path.cmp(other), segments.cmp(others), "{:?} {:?}", path, other);
                    prop_assert_eq!(path == other, segments == others);
                }
                let mut made = None;
                for name in segments {
                    made = Path::below(made.as_ref(), name);
                }
                prop_assert_eq!(made.as_ref(), Some(path));
            }
        }
    }

    #[test]
    fn a_path_below_another_is_refused_as_a_new_one_is() {
        let full = Path::new(vec!["a"; super::super::codec::MAX_VALUE_DEPTH]).unwrap();
        assert!(Path::below(Some(&full), "a").is_none());
        assert!(Path::below(full.parent().as_ref(), "a").is_some_and(|p| p == full));
        assert!(Path::below(full.parent().as_ref(), "a\0").is_none());
        assert!(Path::below(None, "\0").is_none());
    }
}
