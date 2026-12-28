//! The size limits of the expression layer: a string, an array or a document an
//! expression builds is at most 16 MiB, the reference's limit on a string and the
//! size of a document (a string must be shorter than that, as the reference's
//! is). A value over it is refused with `Error::ValueTooLarge` (`413`), and the
//! length is worked out before the value is built wherever it can be, so an
//! expression that asks for a terabyte allocates nothing.
//!
//! An array or a document is counted as BSON, the way it would encode: five bytes
//! of framing and, for each element, its type byte, its name (an array's is its
//! decimal index) with a terminator, and its payload. A builder keeps a running
//! total and stops at the first element that takes it over the limit, so it never
//! holds more than the limit and one element. Every function takes the limit as a
//! parameter, so a test reaches it with a small one.
//!
//! The same walk counts the **levels** of a value, the documents and arrays that lie
//! within each other in it ([`Extent`]), and a builder refuses what would be nested
//! deeper than [`MAX_QUERY_LEVELS`] (`400`). It is counted before the value is
//! built, from the value that goes inside, so nothing deeper than the limit is ever
//! there to be copied, compared, encoded or dropped, each of which goes down a value
//! by recursion. A builder that asks nothing here is one that cannot answer more
//! levels than it was given.

use bson::{Bson, Document};
use kimmy_core::limits::MAX_QUERY_LEVELS;
use kimmy_core::{Error, Result};

use crate::budget::{doc_frame, heap_block, slots};

/// The longest string an expression may build: one byte short of 16 MiB. The
/// reference's string builder passes 16,777,215 bytes and refuses 16,777,216
/// (`Tried to create string longer than 16MB`), so a string of exactly 16 MiB is
/// over the limit.
pub(crate) const MAX_STRING_BYTES: usize = kimmy_core::limits::MAX_DOCUMENT_BYTES - 1;

/// The most an array an expression builds may hold, as BSON: 16 MiB.
pub(crate) const MAX_ARRAY_BYTES: usize = kimmy_core::limits::MAX_DOCUMENT_BYTES;

/// A string of exactly 16 MiB is over the limit, so the limit is named by its
/// length, which reads true at every size over it.
const STRING_LIMIT: &str = "string limit of 16777215 bytes (16 MiB less one)";
const ARRAY_LIMIT: &str = "16 MiB array limit";
const DOCUMENT_LIMIT: &str = "16 MiB document limit";

/// Refuse a string of `bytes` bytes, over `max`, that `what` is about to build.
pub(crate) fn check_string_len_within(what: &'static str, bytes: usize, max: usize) -> Result<()> {
    if bytes > max {
        return Err(Error::ValueTooLarge {
            what,
            bytes,
            max,
            limit: STRING_LIMIT.into(),
            remedy: "build a shorter string, or $limit or $substrBytes the input",
        });
    }
    Ok(())
}

/// The decimal digits of an array index.
fn digits(n: usize) -> usize {
    n.checked_ilog10().map_or(1, |d| d as usize + 1)
}

/// What a value takes, by one walk of it: its bytes as a BSON payload, its levels, the
/// documents and arrays that lie within each other in it, itself included (a scalar has none),
/// and the memory it takes parsed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Extent {
    pub(crate) bytes: usize,
    pub(crate) levels: usize,
    /// What it takes in memory beside its own slot.
    pub(crate) heap: usize,
}

impl Extent {
    fn scalar(bytes: usize) -> Self {
        Extent { bytes, levels: 0, heap: 0 }
    }

    /// A string of `len` bytes.
    pub(crate) fn text(len: usize) -> Self {
        Extent { bytes: 5usize.saturating_add(len), levels: 0, heap: heap_block(len) }
    }

    /// The estimate of the memory the value takes, its slot included
    /// ([`crate::budget::in_hand_bytes`]).
    pub(crate) fn held(&self) -> usize {
        crate::budget::in_hand_of_heap(self.heap)
    }

    /// The container of `elements`, each given as the bytes its type and name take and the value
    /// in it. The bytes saturate; there are never more levels than the walk is deep.
    ///
    /// `frame` is the memory of the container without its elements; an element's framing is given
    /// with the memory its name takes.
    #[inline]
    fn of_container<'a>(
        frame: usize,
        elements: impl Iterator<Item = (usize, usize, &'a Bson)>,
    ) -> Self {
        let mut all = Extent { bytes: 5, levels: 0, heap: frame };
        for (framing, name, v) in elements {
            let of = extent(v);
            all.bytes = all.bytes.saturating_add(framing).saturating_add(of.bytes);
            all.levels = all.levels.max(of.levels);
            all.heap = all.heap.saturating_add(name).saturating_add(of.heap);
        }
        all.levels += 1;
        all
    }

    /// The array of `items`.
    pub(crate) fn of_array<'a>(items: impl Iterator<Item = &'a Bson>) -> Self {
        let mut len = 0;
        let counted = items.inspect(|_| len += 1).enumerate();
        let mut all = Self::of_container(0, counted.map(|(i, v)| (2 + digits(i), 0, v)));
        all.heap = all.heap.saturating_add(slots(len));
        all
    }

    /// The document `d`.
    pub(crate) fn of_document(d: &Document) -> Self {
        let fields =
            d.iter().map(|(k, v)| (2usize.saturating_add(k.len()), heap_block(k.len()), v));
        Self::of_container(doc_frame(d.len()), fields)
    }
}

/// What the document is as a BSON document, saturating.
pub(crate) fn document_bytes(d: &Document) -> usize {
    Extent::of_document(d).bytes
}

/// Refuse a value of `levels` levels that `what` is about to build, when that is more than a
/// value in a query may have.
///
/// An [`Error::Limit`], as the size limits are no error of the one value either: `$and` and
/// `$or` do not hold it back while another argument decides.
#[inline]
pub(crate) fn check_levels(what: &'static str, levels: usize) -> Result<()> {
    if levels > MAX_QUERY_LEVELS { Err(too_many_levels(what)) } else { Ok(()) }
}

#[cold]
fn too_many_levels(what: &'static str) -> Error {
    Error::Limit(format!(
        "{what} would be nested deeper than {MAX_QUERY_LEVELS} levels, the limit for a value in a \
         query; build a flatter value, or fewer levels in each stage"
    ))
}

/// The bytes of binary data as the encoder writes them after its length: the payload, and for
/// old-style binary (subtype 2) the inner length of 4 bytes the encoder puts before it.
pub(crate) fn binary_length(b: &bson::Binary) -> usize {
    if b.subtype == bson::spec::BinarySubtype::BinaryOld {
        b.bytes.len().saturating_add(4)
    } else {
        b.bytes.len()
    }
}

/// What the value is as the payload of a BSON element (its name and type byte
/// excluded), saturating.
pub(crate) fn bson_bytes(value: &Bson) -> usize {
    extent(value).bytes
}

/// What the value takes: [`bson_bytes`], and its levels.
pub(crate) fn extent(value: &Bson) -> Extent {
    let (bytes, heap) = match value {
        Bson::Double(_) | Bson::Int64(_) | Bson::DateTime(_) | Bson::Timestamp(_) => (8, 0),
        Bson::Int32(_) => (4, 0),
        Bson::Decimal128(_) => (16, 0),
        Bson::Boolean(_) => (1, 0),
        Bson::ObjectId(_) => (12, 0),
        Bson::Null | Bson::Undefined | Bson::MinKey | Bson::MaxKey => (0, 0),
        Bson::String(s) | Bson::Symbol(s) | Bson::JavaScriptCode(s) => {
            return Extent::text(s.len());
        }
        // Old-style binary (subtype 2) is written with a length of its own inside the payload.
        Bson::Binary(b) => (5usize.saturating_add(binary_length(b)), heap_block(b.bytes.len())),
        Bson::RegularExpression(r) => {
            let (pattern, options) = (r.pattern.as_str().len(), r.options.as_str().len());
            let bytes = 2usize.saturating_add(pattern).saturating_add(options);
            (bytes, heap_block(pattern).saturating_add(heap_block(options)))
        }
        // The namespace is a private field: measured through the encoder, as the element
        // `{a: <pointer>}` less its header (4), type byte (1), name `a` and its terminator (2)
        // and the document's terminator (1).
        Bson::DbPointer(_) => {
            let bytes = bson::serialize_to_vec(&bson::doc! { "a": value.clone() })
                .map_or(17, |bytes| bytes.len().saturating_sub(8));
            (bytes, heap_block(bytes))
        }
        // The scope is a document, and a level, inside the value.
        Bson::JavaScriptCodeWithScope(c) => {
            let scope = Extent::of_document(&c.scope);
            let bytes = 9usize.saturating_add(c.code.len()).saturating_add(scope.bytes);
            let heap = scope.heap.saturating_add(heap_block(c.code.len()));
            return Extent { bytes, heap, ..scope };
        }
        Bson::Document(d) => return Extent::of_document(d),
        Bson::Array(items) => return Extent::of_array(items.iter()),
    };
    Extent { heap, ..Extent::scalar(bytes) }
}

/// The bytes an array of an expression is growing to, element by element. `add`
/// counts an element and refuses at once when the array is over the limit.
#[derive(Clone, Debug)]
pub(crate) struct ArrayBudget {
    what: &'static str,
    max: usize,
    count: usize,
    bytes: usize,
    /// The estimate of the memory the elements counted with [`Self::add_tracked`] hold
    /// parsed (ADR-269); what the request's budget is charged, where `bytes` is the
    /// BSON size the 16 MiB bound is held to.
    held: usize,
}

impl ArrayBudget {
    /// A budget for the array `what` builds, within `max` bytes.
    pub(crate) fn new(what: &'static str, max: usize) -> Self {
        Self { what, max, count: 0, bytes: 5, held: 0 }
    }

    /// The estimate of the memory the array holds parsed: the elements counted with
    /// [`Self::add_tracked`] and [`Self::add_extent_held`], and the array's own header.
    pub(crate) fn held(&self) -> usize {
        self.held.saturating_add(std::mem::size_of::<Vec<Bson>>())
    }

    /// [`Self::add`], also counting the estimate of what the element holds parsed.
    pub(crate) fn add_tracked(&mut self, value: &Bson) -> Result<()> {
        self.held = self.held.saturating_add(crate::budget::held_bytes_bson(value));
        self.add(value)
    }

    /// [`Self::add_extent`], also counting `held` bytes of parsed memory for the element.
    pub(crate) fn add_extent_held(&mut self, element: Extent, held: usize) -> Result<()> {
        self.held = self.held.saturating_add(held);
        self.add_extent(element)
    }

    /// The size of the array as counted so far.
    pub(crate) fn bytes(&self) -> usize {
        self.bytes
    }

    /// Refuse a total of `bytes` bytes, over the limit.
    fn check_total(&mut self, bytes: usize) -> Result<()> {
        self.bytes = bytes;
        if self.bytes > self.max {
            return Err(Error::ValueTooLarge {
                what: self.what,
                bytes: self.bytes,
                max: self.max,
                limit: ARRAY_LIMIT.into(),
                remedy: "build a smaller array, or $slice, $filter or $limit the input",
            });
        }
        Ok(())
    }

    /// Count `value` as the next element, which is a level inside the array.
    pub(crate) fn add(&mut self, value: &Bson) -> Result<()> {
        self.add_extent(extent(value))
    }

    /// [`Self::add`] for an element whose extent is known.
    pub(crate) fn add_extent(&mut self, element: Extent) -> Result<()> {
        check_levels(self.what, element.levels + 1)?;
        self.add_payload(element.bytes)
    }

    /// Count an element whose payload is `payload` bytes: one that holds no document or array,
    /// or whose levels the caller checks.
    pub(crate) fn add_payload(&mut self, payload: usize) -> Result<()> {
        let bytes = self.bytes.saturating_add(2 + digits(self.count)).saturating_add(payload);
        self.count += 1;
        self.check_total(bytes)
    }
}

/// Refuse `items` as an array of `what` when it is over `max` bytes, or too deep.
#[cfg(test)]
pub(crate) fn check_array_within(what: &'static str, items: &[Bson], max: usize) -> Result<()> {
    let mut budget = ArrayBudget::new(what, max);
    items.iter().try_for_each(|item| budget.add(item))
}

/// The bytes a document of an expression is growing to, field by field, for a
/// builder that sets fields one at a time. A field that replaces another is
/// counted for the difference, so a merge of a thousand documents that all set one
/// key counts that key once.
#[derive(Clone, Debug)]
pub(crate) struct DocBudget {
    what: &'static str,
    max: usize,
    bytes: usize,
    /// The estimate of the memory the fields counted with [`Self::account_held`] hold
    /// parsed (ADR-269); `bytes` is the BSON size the 16 MiB bound is held to.
    held: usize,
}

impl DocBudget {
    /// A budget for the document `what` builds, from empty, within `max` bytes.
    pub(crate) fn new(what: &'static str, max: usize) -> Self {
        Self::starting_at(what, max, 5)
    }

    /// A budget for the document `what` builds, which already holds `bytes` bytes.
    pub(crate) fn starting_at(what: &'static str, max: usize, bytes: usize) -> Self {
        Self { what, max, bytes, held: 0 }
    }

    /// Count the estimate of the memory the field `key` set to `value` holds, which
    /// replaces `old` if the document had the key.
    pub(crate) fn account_held(
        &mut self,
        doc_len: usize,
        key: &str,
        old: Option<&Bson>,
        value: &Bson,
    ) {
        let gone = old.map_or(0, |o| crate::budget::held_element(key, o));
        let growth = if old.is_none() { crate::budget::held_frame_growth(doc_len, 1) } else { 0 };
        self.held = self
            .held
            .saturating_sub(gone)
            .saturating_add(crate::budget::held_element(key, value))
            .saturating_add(growth);
    }

    /// The estimate of the memory the document holds parsed, for the fields counted with
    /// [`Self::account_held`], and the document's own struct.
    pub(crate) fn held(&self) -> usize {
        self.held.saturating_add(std::mem::size_of::<Document>())
    }

    /// A budget for the document `what` builds, which is `doc` so far, and the levels of that. It
    /// is not judged yet ([`Self::fits`]).
    pub(crate) fn of_document(what: &'static str, max: usize, doc: &Document) -> (Self, usize) {
        let whole = Extent::of_document(doc);
        (Self { held: whole.heap, ..Self::starting_at(what, max, whole.bytes) }, whole.levels)
    }

    /// Refuse a document that is over the limit, or has too many `levels`, already.
    pub(crate) fn fits(&self, levels: usize) -> Result<()> {
        check_levels(self.what, levels)?;
        self.check(self.bytes)
    }

    /// Count the field `key` set to `value`, which replaces `old` (a value's
    /// payload size) if the document has the key. The value is a level inside the
    /// document. Refuses before the value is stored.
    pub(crate) fn set(&mut self, key: &str, old: Option<usize>, value: &Bson) -> Result<()> {
        let of = extent(value);
        check_levels(self.what, of.levels + 1)?;
        self.set_payload(key, old, of.bytes)
    }

    /// [`Self::set`] in a document of `len` fields, where the field was `old` if it had it: what
    /// they take in memory is counted with it ([`Self::in_hand`]).
    pub(crate) fn set_held(
        &mut self,
        len: usize,
        key: &str,
        old: Option<&Bson>,
        value: &Bson,
    ) -> Result<()> {
        let of = extent(value);
        check_levels(self.what, of.levels + 1)?;
        let old = old.map(extent);
        self.set_payload(key, old.map(|o| o.bytes), of.bytes)?;
        let (gone, new) = match old {
            Some(old) => (old.heap, 0),
            None => (0, doc_frame(len + 1) - doc_frame(len) + heap_block(key.len())),
        };
        self.held = self.held.saturating_sub(gone).saturating_add(of.heap).saturating_add(new);
        Ok(())
    }

    /// The estimate of the memory the document takes in an expression's hand, for one counted
    /// with [`Self::set_held`].
    pub(crate) fn in_hand(&self) -> usize {
        crate::budget::in_hand_of_heap(self.held)
    }

    /// Count the field `key` set to a value whose payload is `payload` bytes.
    fn set_payload(&mut self, key: &str, old: Option<usize>, payload: usize) -> Result<()> {
        let kept = self.bytes.saturating_sub(old.map_or(0, |o| 2 + key.len() + o));
        let bytes = kept.saturating_add(2 + key.len()).saturating_add(payload);
        self.check(bytes)?;
        self.bytes = bytes;
        Ok(())
    }

    /// Refuse a total of `bytes` bytes when it is over the limit.
    fn check(&self, bytes: usize) -> Result<()> {
        check_document_bytes(self.what, bytes, self.max)
    }

    /// The size of the document as counted so far.
    pub(crate) fn bytes(&self) -> usize {
        self.bytes
    }

    /// Count the removal of the field `key`, whose value was `old` bytes.
    pub(crate) fn remove(&mut self, key: &str, old: usize) {
        self.bytes = self.bytes.saturating_sub(2 + key.len() + old);
    }
}

/// Refuse an array of `bytes` bytes, over `max`, that `what` is about to build:
/// for a builder that works the size out from its arguments and builds nothing
/// until it is known.
pub(crate) fn check_array_bytes(what: &'static str, bytes: usize, max: usize) -> Result<()> {
    ArrayBudget::new(what, max).check_total(bytes)
}

/// What the element names of an array of `count` elements take: for each, its
/// type byte, its decimal index and a terminator. Worked out by the number of
/// digits the index has, so it takes twenty steps at the most, and saturates.
pub(crate) fn index_framing(count: u64) -> usize {
    let mut bytes = 0u128;
    let mut low = 0u128;
    let mut digits = 1u32;
    let count = u128::from(count);
    while low < count && digits <= 20 {
        let high = 10u128.pow(digits).min(count);
        bytes += (high - low) * (2 + u128::from(digits));
        low = high;
        digits += 1;
    }
    usize::try_from(bytes).unwrap_or(usize::MAX)
}

/// An array of `count` elements whose payloads total `payload` bytes, as BSON.
pub(crate) fn array_bytes(count: usize, payload: usize) -> usize {
    5usize.saturating_add(index_framing(count as u64)).saturating_add(payload)
}

/// The bytes of an array that gives elements back as well as taking them (the
/// `n` best rows of a `$topN`, the last `n` values of a `$lastN`): the count and
/// the payload total are kept, and the size is worked out from them, exactly as
/// the array would encode. The size is checked once the group has kept what it
/// keeps, so a row that is taken and dropped in the same step does not count.
#[derive(Clone, Debug)]
pub(crate) struct HeldArray {
    what: &'static str,
    max: usize,
    count: usize,
    payload: usize,
}

impl HeldArray {
    /// A budget for the array `what` answers, within `max` bytes.
    pub(crate) fn new(what: &'static str, max: usize) -> Self {
        Self { what, max, count: 0, payload: 0 }
    }

    /// Take an element of `payload` bytes.
    pub(crate) fn take(&mut self, payload: usize) {
        self.count += 1;
        self.payload = self.payload.saturating_add(payload);
    }

    /// Give back an element of `payload` bytes.
    pub(crate) fn give_back(&mut self, payload: usize) {
        self.count = self.count.saturating_sub(1);
        self.payload = self.payload.saturating_sub(payload);
    }

    /// Refuse the array as it stands when it is over the limit.
    pub(crate) fn check(&self) -> Result<()> {
        let bytes = array_bytes(self.count, self.payload);
        if bytes > self.max {
            return Err(Error::ValueTooLarge {
                what: self.what,
                bytes,
                max: self.max,
                limit: ARRAY_LIMIT.into(),
                remedy: "build a smaller array, or lower n, or $limit or $project the input",
            });
        }
        Ok(())
    }
}

/// Refuse the document `doc`, which `what` has just built out of values that were each held to
/// the limits, when it is over `max` bytes as a whole or too deep. It is as deep as such values
/// and the few levels the builder put around them, so it is safe to walk and to drop.
pub(crate) fn check_document(what: &'static str, doc: &Document, max: usize) -> Result<()> {
    let whole = Extent::of_document(doc);
    check_levels(what, whole.levels)?;
    check_document_bytes(what, whole.bytes, max)
}

/// Refuse a document of `bytes` bytes, over `max`, that `what` is about to build or
/// has just built.
pub(crate) fn check_document_bytes(what: &'static str, bytes: usize, max: usize) -> Result<()> {
    if bytes > max {
        return Err(Error::ValueTooLarge {
            what,
            bytes,
            max,
            limit: DOCUMENT_LIMIT.into(),
            remedy: "build a smaller document, or leave out the fields that make it large",
        });
    }
    Ok(())
}
