//! The page of a `find`, made of each document where the document is visited (ADR-322).
//!
//! A decoded document is many times its text: a list of small documents about fifteen times. A
//! page that held its documents until all of them were there was that many times its answer, and
//! one read ended a member. Here a document is written into the answer, or made the value that a
//! caller in the process gets, as soon as it is visited, and is let go before the next one is
//! read: a page costs once what it answers.
//!
//! What it costs is counted while it is written ([`Held`]), to the account of all pages
//! ([`PageMemory`]), and stays counted until it has been sent.

use std::cell::{Cell, RefCell};
use std::io::Write;

use kimmy_core::Error;
use kimmy_query::budget::{Lease, held_bytes};
use kimmy_storage::Seen;
use serde::Serialize;
use serde_json::Value;

use crate::error::ApiError;
use crate::json::{DocJson, RawDocJson, document_to_json};
use crate::limits::{ANSWER_CHUNK_BYTES, ChunkWriter, ChunkedBody, PageMemory};

/// What a page may take before it is counted to the account: a hundred documents of 10 KB, so that
/// an ordinary page is answered whatever the large ones have.
pub(super) const UNCOUNTED: usize = 1024 * 1024;

/// What a sort may hold as decoded documents, uncounted. Written, a document that a later one
/// displaces was written for nothing, which every document is where they come in the reverse of
/// the order; so the first of them stay as they are, a thousand of a kilobyte, and what is over
/// this is written when it is kept.
pub(super) const DECODED_IN_A_SORT: usize = 8 * 1024 * 1024;

/// Up to this many bytes a stored document is written into a buffer of its own, and counted behind
/// it. That is less work than to write it into the page, and its text is less than a chunk: none is
/// written in sixteen times its bytes.
const ORDINARY: usize = ANSWER_CHUNK_BYTES / 16;

/// What one page holds: its text or its values, and what a sort holds of it.
pub(super) struct Held<'m> {
    memory: &'m PageMemory,
    bytes: Cell<usize>,
    /// What of them is charged: nothing until there are more than [`UNCOUNTED`].
    charged: Cell<usize>,
    /// The bytes past which they are charged again. A page is ahead of its account by a chunk at
    /// the most.
    until: Cell<usize>,
    lease: RefCell<Option<Lease>>,
    /// The decoded documents of a sort, which are apart from the bytes.
    decoded: Cell<usize>,
    /// Set where a page that has to be a small one was not ([`Self::small`]).
    over: Option<&'m Cell<bool>>,
}

impl<'m> Held<'m> {
    pub(super) fn new(memory: &'m PageMemory) -> Self {
        let (bytes, charged, decoded) = Default::default();
        let (until, lease, over) = (UNCOUNTED.into(), None.into(), None);
        Self { memory, bytes, charged, until, lease, decoded, over }
    }

    /// For a page that is let go when it comes to more than one piece, because its connection has no
    /// room for more than that ([`crate::unsent`]). It says so in `over`, and the error is nobody's.
    pub(super) fn small(memory: &'m PageMemory, over: &'m Cell<bool>) -> Self {
        Self { until: ANSWER_CHUNK_BYTES.into(), over: Some(over), ..Self::new(memory) }
    }

    #[inline]
    fn add(&self, more: usize) -> kimmy_core::Result<()> {
        self.bytes.set(self.bytes.get().saturating_add(more));
        if self.bytes.get() > self.until.get() { self.charge() } else { Ok(()) }
    }

    fn charge(&self) -> kimmy_core::Result<()> {
        if let Some(over) = self.over {
            over.set(true);
            return Err(Error::DeadlineExceeded);
        }
        let (was, large) = (self.charged.get(), self.memory.large());
        let more = self.bytes.get() - was;
        self.is_charged();
        if was <= large && self.bytes.get() > large {
            // What was freed before it is not in the figure.
            kimmy_storage::blocking(kimmy_storage::give_back);
        }
        let mut lease = self.lease.borrow_mut();
        // It can wait for others, and a read of a few `_id`s is on a worker of the runtime.
        kimmy_storage::blocking(|| lease.get_or_insert_with(|| self.memory.lease()).charge(more))
    }

    fn is_charged(&self) {
        self.charged.set(self.bytes.get());
        self.until.set(self.bytes.get().saturating_add(ANSWER_CHUNK_BYTES));
    }

    fn give(&self, bytes: usize) {
        self.bytes.set(self.bytes.get().saturating_sub(bytes));
        let over = self.charged.get().saturating_sub(self.bytes.get());
        if over > 0 {
            self.is_charged();
            self.lease.borrow_mut().iter_mut().for_each(|lease| lease.release(over));
        }
    }

    /// The lease for all that is held, `None` where it is not counted.
    pub(super) fn into_lease(self) -> kimmy_core::Result<Option<Lease>> {
        if self.lease.borrow().is_some() {
            self.charge()?;
        }
        Ok(self.lease.into_inner())
    }

    /// Write `doc` to `to`.
    fn write(&self, doc: &impl Serialize, to: &mut ChunkWriter) -> kimmy_core::Result<()> {
        let (counted, text) = (to.len(), std::mem::take(to));
        let mut writer = Counted { held: self, text, counted, refused: None };
        let written = serde_json::to_writer(&mut writer, doc);
        writer.count();
        *to = writer.text;
        match writer.refused {
            Some(refused) => Err(refused),
            None => Ok(written?),
        }
    }
}

/// Writes a document, and counts it where a chunk of the text ends and once behind it. With each
/// name and comma that would be an eighth of the work of a page. It never fails, which is as much:
/// where there is no memory the rest of the document is written nowhere.
struct Counted<'a> {
    held: &'a Held<'a>,
    text: ChunkWriter,
    /// How much of the text is counted.
    counted: usize,
    refused: Option<Error>,
}

impl Counted<'_> {
    fn count(&mut self) {
        let more = self.text.len() - std::mem::replace(&mut self.counted, self.text.len());
        if self.refused.is_none() {
            self.refused = self.held.add(more).err();
        }
    }

    #[cold]
    #[inline(never)]
    fn put_over(&mut self, buf: &[u8]) {
        // A long text is one piece here.
        for buf in buf.chunks(ANSWER_CHUNK_BYTES) {
            if self.refused.is_none() {
                self.text.put_over(buf);
                self.count();
            }
        }
    }
}

impl Write for Counted<'_> {
    #[inline]
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.write_all(buf)?;
        Ok(buf.len())
    }

    #[inline]
    fn write_all(&mut self, buf: &[u8]) -> std::io::Result<()> {
        if !self.text.put_in_chunk(buf) {
            self.put_over(buf);
        }
        Ok(())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// What a page is made as.
#[derive(Clone, Copy)]
pub(super) enum Made {
    /// The text of the answer.
    Text,
    /// Values, for a caller in the process, and what that caller makes of one of them to send it.
    Values(fn(&Value) -> usize),
}

/// The documents of a page, each written when it is put in.
pub(super) struct Page<'h> {
    held: &'h Held<'h>,
    /// What the caller makes of a value. `None` for a text.
    made_of_it: Option<fn(&Value) -> usize>,
    pub(super) text: ChunkWriter,
    /// An ordinary stored document, until its text is in the page ([`ORDINARY`]).
    one: Vec<u8>,
    pub(super) values: Vec<Value>,
    pub(super) count: usize,
    pub(super) stamps: Vec<Seen>,
}

impl<'h> Page<'h> {
    /// A page of `limit` documents at the most.
    pub(super) fn new(held: &'h Held<'h>, made: Made, limit: usize) -> Self {
        let (one, values, stamps) = Default::default();
        let (text, made_of_it) = match made {
            Made::Text => (ChunkWriter::with_room(limit.min(256) * 256), None),
            Made::Values(made_of_it) => (ChunkWriter::new(), Some(made_of_it)),
        };
        let mut page = Self { held, made_of_it, text, one, values, count: 0, stamps };
        if made_of_it.is_none() {
            page.around(b"{\"documents\":[");
        }
        page
    }

    /// What stands around the documents is not counted: a few bytes for each.
    fn around(&mut self, text: &[u8]) {
        // Writing to memory cannot fail.
        let _ = self.text.write_all(text);
    }

    fn next(&mut self) {
        if self.made_of_it.is_none() && self.count > 0 {
            self.around(b",");
        }
        self.count += 1;
    }

    /// The next document of the page.
    pub(super) fn put(&mut self, seen: Seen, doc: bson::Document) -> kimmy_core::Result<()> {
        self.next();
        self.stamps.push(seen);
        match self.made_of_it {
            None => self.held.write(&DocJson(&doc), &mut self.text),
            Some(made_of_it) => {
                let (value, bytes) = value_of(&doc, made_of_it);
                self.values.push(value);
                self.held.add(bytes)
            }
        }
    }

    /// The next document of a page that is a text, as it is stored.
    pub(super) fn put_stored(&mut self, doc: &bson::RawDocument) -> kimmy_core::Result<()> {
        self.next();
        if doc.as_bytes().len() > ORDINARY {
            return self.held.write(&RawDocJson(doc), &mut self.text);
        }
        self.one.clear();
        self.one.reserve(2 * doc.as_bytes().len());
        serde_json::to_writer(&mut self.one, &RawDocJson(doc))?;
        // Writing to memory cannot fail.
        let _ = self.text.write_all(&self.one);
        self.held.add(self.one.len())
    }

    /// The next document of the page, which a sort held.
    pub(super) fn put_kept(&mut self, seen: Seen, mut kept: Kept<'_>) -> kimmy_core::Result<()> {
        let what = match kept.what.take() {
            Some(What::Document(doc)) => return self.put(seen, doc),
            what => what,
        };
        self.next();
        self.stamps.push(seen);
        match what {
            Some(What::Text(text)) => self.text.append(text),
            Some(What::Value(value)) => self.values.push(value),
            _ => {}
        }
        // Its bytes are the page's now.
        kept.bytes = 0;
        Ok(())
    }

    /// Keep `doc` for a sort.
    pub(super) fn keep(&self, doc: bson::Document) -> kimmy_core::Result<Kept<'h>> {
        let held = self.held;
        let mut kept = Kept { held, bytes: 0, decoded: 0, what: None };
        let decoded = held_bytes(&doc);
        if held.decoded.get().saturating_add(decoded) <= DECODED_IN_A_SORT {
            held.decoded.set(held.decoded.get() + decoded);
            (kept.decoded, kept.what) = (decoded, Some(What::Document(doc)));
            return Ok(kept);
        }
        match self.made_of_it {
            None => {
                let mut text = ChunkWriter::new();
                held.write(&DocJson(&doc), &mut text)?;
                kept.bytes = text.len();
                kept.what = Some(What::Text(text.finish()));
            }
            Some(made_of_it) => {
                let (value, bytes) = value_of(&doc, made_of_it);
                held.add(bytes)?;
                (kept.bytes, kept.what) = (bytes, Some(What::Value(value)));
            }
        }
        Ok(kept)
    }
}

/// `doc` as a value, and what it takes with what is made of it.
fn value_of(doc: &bson::Document, made_of_it: fn(&Value) -> usize) -> (Value, usize) {
    let value = document_to_json(doc);
    let bytes = super::json_held(&value).saturating_add(made_of_it(&value));
    (value, bytes)
}

/// A document that a sort holds. Dropped, it gives back what it was counted for.
pub(super) struct Kept<'h> {
    held: &'h Held<'h>,
    bytes: usize,
    decoded: usize,
    /// `None` once it is in the page.
    what: Option<What>,
}

/// As it is, or as what the page is made of.
enum What {
    Document(bson::Document),
    Text(ChunkedBody),
    Value(Value),
}

impl Drop for Kept<'_> {
    fn drop(&mut self) {
        self.held.give(self.bytes);
        self.held.decoded.set(self.held.decoded.get().saturating_sub(self.decoded));
    }
}

/// What a `find` answers behind its documents.
pub(super) struct Behind<'a> {
    pub(super) count: usize,
    pub(super) stamps: Option<&'a [Seen]>,
    pub(super) covers: bool,
    pub(super) next: Option<String>,
    pub(super) explain: Option<Value>,
}

impl Behind<'_> {
    /// Write it to `to`, to the end of the answer.
    pub(super) fn write(&self, to: &mut ChunkWriter) -> Result<(), ApiError> {
        fn list<T: Serialize>(
            to: &mut ChunkWriter,
            name: &str,
            all: impl Iterator<Item = T>,
        ) -> serde_json::Result<()> {
            let _ = write!(to, ",\"{name}\":[");
            for (at, one) in all.enumerate() {
                if at > 0 {
                    let _ = to.write_all(b",");
                }
                serde_json::to_writer(&mut *to, &one)?;
            }
            let _ = to.write_all(b"]");
            Ok(())
        }
        let mut write = || -> serde_json::Result<()> {
            let _ = write!(to, "],\"count\":{}", self.count);
            if let Some(stamps) = self.stamps {
                list(to, "stamps", stamps.iter().map(|seen| seen.version.encode()))?;
                if self.covers {
                    list(to, "covers", stamps.iter().map(|seen| &seen.covers))?;
                }
            }
            if let Some(next) = &self.next {
                let _ = to.write_all(b",\"nextCursor\":");
                serde_json::to_writer(&mut *to, next)?;
            }
            if let Some(explain) = &self.explain {
                let _ = to.write_all(b",\"explain\":");
                serde_json::to_writer(&mut *to, explain)?;
            }
            let _ = to.write_all(b"}");
            Ok(())
        };
        write().map_err(|e| ApiError::internal(format!("could not write the answer: {e}")))
    }
}
