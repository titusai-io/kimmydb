//! The payload of a commit: the rows a transaction wrote, as bytes (format 1).
//!
//! A payload is a run of items, in the order in which the rows were written. An item is one byte that names its
//! kind, then its fields. A length and a number of an entry are varints of at most five bytes, seven bits to a byte,
//! the lowest first. A key and a value are the bytes redb stores.
//!
//! | Kind | | Fields |
//! |---|---|---|
//! | 1 | an entry | key, value of its `OPLOG` row, each after its length |
//! | 2 | an entry that arrived | the same, then its arrival position in eight bytes, little endian: the row of `OPLOG`, and the two arrival rows |
//! | 3 | a document | the number of an entry of this payload, counted from 0; the document's key in `DOCS`, after its length |
//! | 4 | a row put | the table's number, one byte; key and value, each after its length |
//! | 5 | a row deleted | the table's number, one byte; key, after its length |
//!
//! A document's row is composed from its entry's bytes ([`Document`]). An entry may stand after the document that
//! names it, because a document is stored before its entry is.
//!
//! The bytes that are read here may be anything. A length is compared with what is left before it is used, nothing is
//! allocated for one, and nothing panics.

/// How many bytes a transaction's payload may have. One that passes it is dropped, and its transaction is a
/// [`super::Barrier`].
pub(crate) const FRAME_LIMIT: usize = 16 * 1024 * 1024;

const ENTRY: u8 = 1;
const ENTRY_ARRIVED: u8 = 2;
const DOCUMENT: u8 = 3;
const PUT: u8 = 4;
const DELETE: u8 = 5;

/// The width of an entry's key, its stamp.
pub(crate) const STAMP: usize = 44;

/// One item of a payload.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Item<'a> {
    Entry { key: &'a [u8], value: &'a [u8], arrival: Option<u64> },
    Document { entry: u32, key: &'a [u8] },
    Put { table: u8, key: &'a [u8], value: &'a [u8] },
    Delete { table: u8, key: &'a [u8] },
}

impl Item<'_> {
    pub(crate) fn encode_into(&self, out: &mut Vec<u8>) {
        match *self {
            Self::Entry { key, value, arrival } => {
                out.push(if arrival.is_some() { ENTRY_ARRIVED } else { ENTRY });
                put_bytes(key, out);
                put_bytes(value, out);
                if let Some(arrival) = arrival {
                    out.extend_from_slice(&arrival.to_le_bytes());
                }
            }
            Self::Document { entry, key } => {
                out.push(DOCUMENT);
                put_varint(entry, out);
                put_bytes(key, out);
            }
            Self::Put { table, key, value } => {
                out.extend_from_slice(&[PUT, table]);
                put_bytes(key, out);
                put_bytes(value, out);
            }
            Self::Delete { table, key } => {
                out.extend_from_slice(&[DELETE, table]);
                put_bytes(key, out);
            }
        }
    }

    pub(crate) fn encoded_len(&self) -> usize {
        match *self {
            Self::Entry { key, value, arrival } => {
                1 + bytes_len(key.len()) + bytes_len(value.len()) + arrival.map_or(0, |_| 8)
            }
            Self::Document { entry, key } => 1 + varint_len(entry as usize) + bytes_len(key.len()),
            Self::Put { key, value, .. } => 2 + bytes_len(key.len()) + bytes_len(value.len()),
            Self::Delete { key, .. } => 2 + bytes_len(key.len()),
        }
    }
}

/// The entries of a wave of inserts with their arrivals, encoded as the items they are in a frame ([`Item::Entry`]). The
/// rows of the tables are borrowed from here, so that a wave's entries are written out once for both.
#[derive(Default)]
pub(crate) struct Entries {
    pub(super) bytes: Vec<u8>,
    /// Where each entry's key begins, and where its value does and ends.
    rows: Vec<(usize, std::ops::Range<usize>)>,
}

impl Entries {
    pub(crate) fn with_capacity(entries: usize) -> Self {
        Self { bytes: Vec::new(), rows: Vec::with_capacity(entries) }
    }

    /// Add the entry stored under `key`, which arrives at `arrival`. `value` appends its row to what it is given, and
    /// `len` says how long that is.
    pub(crate) fn push(
        &mut self,
        key: &[u8; STAMP],
        arrival: u64,
        len: usize,
        value: impl FnOnce(&mut Vec<u8>),
    ) {
        let out = &mut self.bytes;
        out.push(ENTRY_ARRIVED);
        put_varint(STAMP as u32, out);
        let at = out.len();
        out.extend_from_slice(key);
        put_varint(len as u32, out);
        let begins = out.len();
        value(out);
        assert_eq!(out.len() - begins, len, "the length stands before the value");
        self.rows.push((at, begins..out.len()));
        out.extend_from_slice(&arrival.to_le_bytes());
    }

    pub(crate) fn len(&self) -> usize {
        self.rows.len()
    }

    pub(crate) fn key(&self, entry: usize) -> &[u8] {
        let at = self.rows[entry].0;
        &self.bytes[at..at + STAMP]
    }

    pub(crate) fn value(&self, entry: usize) -> &[u8] {
        &self.bytes[self.rows[entry].1.clone()]
    }
}

/// Bytes that are no payload: what was wrong, and how many bytes in.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Malformed {
    pub what: &'static str,
    pub at: usize,
}

impl std::fmt::Display for Malformed {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "a commit's payload is malformed at byte {}: {}", self.at, self.what)
    }
}

impl From<Malformed> for crate::error::StorageError {
    fn from(malformed: Malformed) -> Self {
        Self::Corrupt(malformed.to_string())
    }
}

/// The items of `payload`, in order, ending with one error where the bytes are no item.
pub(crate) fn items(payload: &[u8]) -> Items<'_> {
    Items { len: payload.len(), rest: payload }
}

pub(crate) struct Items<'a> {
    len: usize,
    rest: &'a [u8],
}

impl Items<'_> {
    /// How many bytes the items so far had.
    pub(crate) fn at(&self) -> usize {
        self.len - self.rest.len()
    }
}

impl<'a> Iterator for Items<'a> {
    type Item = Result<Item<'a>, Malformed>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.rest.is_empty() {
            return None;
        }
        let at = self.at();
        let item = take_item(&mut self.rest);
        if item.is_err() {
            self.rest = &[];
        }
        Some(item.map_err(|what| Malformed { what, at }))
    }
}

type Taken<T> = Result<T, &'static str>;

fn take_item<'a>(rest: &mut &'a [u8]) -> Taken<Item<'a>> {
    Ok(match take_byte(rest)? {
        ENTRY => Item::Entry { key: take_bytes(rest)?, value: take_bytes(rest)?, arrival: None },
        ENTRY_ARRIVED => Item::Entry {
            key: take_bytes(rest)?,
            value: take_bytes(rest)?,
            arrival: Some(u64::from_le_bytes(take_array(rest)?)),
        },
        DOCUMENT => Item::Document { entry: take_varint(rest)?, key: take_bytes(rest)? },
        PUT => {
            Item::Put { table: take_byte(rest)?, key: take_bytes(rest)?, value: take_bytes(rest)? }
        }
        DELETE => Item::Delete { table: take_byte(rest)?, key: take_bytes(rest)? },
        _ => return Err("an item of an unknown kind"),
    })
}

fn take_byte(rest: &mut &[u8]) -> Taken<u8> {
    let (byte, after) = rest.split_first().ok_or("it ends within an item")?;
    *rest = after;
    Ok(*byte)
}

fn take_array<const N: usize>(rest: &mut &[u8]) -> Taken<[u8; N]> {
    let (bytes, after) = rest.split_first_chunk::<N>().ok_or("it ends within an item")?;
    *rest = after;
    Ok(*bytes)
}

fn take<'a>(rest: &mut &'a [u8], len: usize) -> Taken<&'a [u8]> {
    let (bytes, after) = rest.split_at_checked(len).ok_or("a length is more than what is left")?;
    *rest = after;
    Ok(bytes)
}

fn take_bytes<'a>(rest: &mut &'a [u8]) -> Taken<&'a [u8]> {
    let len = take_varint(rest)?;
    take(rest, usize::try_from(len).map_err(|_| "a length is more than what is left")?)
}

fn take_varint(rest: &mut &[u8]) -> Taken<u32> {
    let mut value = 0u32;
    for shift in [0, 7, 14, 21, 28] {
        let byte = take_byte(rest)?;
        let bits = u32::from(byte & 0x7f);
        if shift == 28 && bits > 0x0f {
            return Err("a number is over 32 bits");
        }
        value |= bits << shift;
        if byte & 0x80 == 0 {
            return Ok(value);
        }
    }
    Err("a number is longer than five bytes")
}

fn put_bytes(bytes: &[u8], out: &mut Vec<u8>) {
    // redb holds no key and no value of 4 GiB.
    put_varint(bytes.len() as u32, out);
    out.extend_from_slice(bytes);
}

fn put_varint(mut value: u32, out: &mut Vec<u8>) {
    while value >= 0x80 {
        out.push((value & 0x7f) as u8 | 0x80);
        value >>= 7;
    }
    out.push(value as u8);
}

fn varint_len(value: usize) -> usize {
    match value {
        0..=0x7f => 1,
        0x80..=0x3fff => 2,
        0x4000..=0x1f_ffff => 3,
        0x20_0000..=0xfff_ffff => 4,
        _ => 5,
    }
}

fn bytes_len(len: usize) -> usize {
    varint_len(len) + len
}

/// The row of `DOCS` that an entry gives: the version of the record, the entry's stamp, whether the document is
/// deleted, the merge state after its length if the entry has one, then the body. An entry with an id and no body
/// gives a deleted document, whose body is `{_id}`.
///
/// **This is part of the payload format.** It reads and writes the layouts of `OPLOG` and `DOCS` as they were when the
/// format was made, and calls nothing of [`crate::codec`]: if those layouts change, a payload written before has to
/// give the same bytes still. The recorder compares what this gives with what was stored and uses it only where the
/// two are equal, so an entry this does not compose costs bytes and nothing else.
pub(crate) struct Document<'a> {
    pub(crate) collection: u64,
    stamp: &'a [u8; STAMP],
    state: State<'a>,
    body: Body<'a>,
}

/// What a record says of its merge state, by its version.
#[derive(Clone, Copy)]
enum State<'a> {
    /// Version 1: it has none.
    Without,
    /// Version 2: the state, after its length.
    Stored(&'a [u8]),
    /// Version 3: the hash of a state that is not stored.
    Fresh(&'a [u8; 16]),
}

enum Body<'a> {
    Live(&'a [u8]),
    Deleted(Vec<u8>),
}

impl<'a> Document<'a> {
    /// The document of the entry stored as `key` and `value`, or `None` if they give none.
    pub(crate) fn of(key: &'a [u8], value: &'a [u8]) -> Option<Self> {
        let stamp = key.try_into().ok()?;
        let mut rest = value;
        let version = take_byte(&mut rest).ok()?;
        let _kind = take_byte(&mut rest).ok()?;
        let collection = u64::from_be_bytes(take_array(&mut rest).ok()?);
        let id = take_field(&mut rest)??;
        let body = take_field(&mut rest)?;
        let state = match version {
            1 => State::Without,
            2 => State::Stored(take_field(&mut rest)??),
            3 => {
                let (hash, after) = rest.split_first_chunk()?;
                rest = after;
                State::Fresh(hash)
            }
            _ => return None,
        };
        if !rest.is_empty() {
            return None;
        }
        let body = match body {
            Some(body) => Body::Live(body),
            None => Body::Deleted(only_the_id(id)?),
        };
        Some(Self { collection, stamp, state, body })
    }

    pub(crate) fn record(&self) -> Vec<u8> {
        let (deleted, body) = self.body();
        let state = match self.state {
            State::Without => 0,
            State::Stored(state) => 5 + state.len(),
            State::Fresh(hash) => hash.len(),
        };
        let mut out = Vec::with_capacity(1 + STAMP + 1 + state + body.len());
        out.push(self.version());
        out.extend_from_slice(self.stamp);
        out.push(u8::from(deleted));
        match self.state {
            State::Without => {}
            State::Stored(state) => put_bytes(state, &mut out),
            State::Fresh(hash) => out.extend_from_slice(hash),
        }
        out.extend_from_slice(body);
        out
    }

    fn version(&self) -> u8 {
        match self.state {
            State::Without => 1,
            State::Stored(_) => 2,
            State::Fresh(_) => 3,
        }
    }

    /// Whether [`Self::record`] is `record`, without making it.
    pub(crate) fn is(&self, record: &[u8]) -> bool {
        let (deleted, body) = self.body();
        let mut rest = record;
        let mut next = |len: usize| take(&mut rest, len).ok();
        if next(1) != Some(&[self.version()])
            || next(STAMP) != Some(self.stamp)
            || next(1) != Some(&[u8::from(deleted)])
        {
            return false;
        }
        match self.state {
            State::Without => {}
            State::Stored(state) => {
                // The bytes of the length and not what they say: a longer form of the same number is another record.
                let mut len = Vec::with_capacity(5);
                put_varint(state.len() as u32, &mut len);
                if next(len.len()) != Some(&len) || next(state.len()) != Some(state) {
                    return false;
                }
            }
            State::Fresh(hash) => {
                if next(hash.len()) != Some(hash) {
                    return false;
                }
            }
        }
        rest == body
    }

    fn body(&self) -> (bool, &[u8]) {
        match &self.body {
            Body::Live(body) => (false, body),
            Body::Deleted(body) => (true, body),
        }
    }
}

/// A field of an entry: its length in four bytes, big endian, then its bytes; or all ones for a field it does not have.
fn take_field<'a>(rest: &mut &'a [u8]) -> Option<Option<&'a [u8]>> {
    let len = u32::from_be_bytes(take_array(rest).ok()?);
    if len == u32::MAX {
        return Some(None);
    }
    Some(Some(take(rest, usize::try_from(len).ok()?).ok()?))
}

/// The BSON document `{_id: <id>}`, from an id as an entry stores it. `None` for a decimal: its stored form is not the
/// form it has in a document.
fn only_the_id(mut id: &[u8]) -> Option<Vec<u8>> {
    let rest = &mut id;
    let mut out = vec![0; 4];
    let mut element = |kind: u8| {
        out.push(kind);
        out.extend_from_slice(b"_id\0");
    };
    match take_byte(rest).ok()? {
        1 => {
            element(0x07);
            out.extend_from_slice(take(rest, 12).ok()?);
        }
        2 => {
            element(0x02);
            let text = take_field(rest)??;
            out.extend_from_slice(&i32::try_from(text.len().checked_add(1)?).ok()?.to_le_bytes());
            out.extend_from_slice(text);
            out.push(0);
        }
        3 => {
            element(0x12);
            out.extend_from_slice(&i64::from_be_bytes(take_array(rest).ok()?).to_le_bytes());
        }
        4 => {
            element(0x05);
            let subtype = take_byte(rest).ok()?;
            let bytes = take_field(rest)??;
            out.extend_from_slice(&i32::try_from(bytes.len()).ok()?.to_le_bytes());
            out.push(subtype);
            out.extend_from_slice(bytes);
        }
        _ => return None,
    }
    if !rest.is_empty() {
        return None;
    }
    out.push(0);
    let len = i32::try_from(out.len()).ok()?;
    out[..4].copy_from_slice(&len.to_le_bytes());
    Some(out)
}
