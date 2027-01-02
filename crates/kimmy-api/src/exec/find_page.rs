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
use kimmy_query::budget::{Lease, held_bytes, held_bytes_bson};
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
    /// In a small page, what is held that is no part of its answer: the decoded documents of a sort
    /// with their keys, the keys of an index range, the values. What of it is past [`UNCOUNTED`] is
    /// charged, as the text of a page is: nothing says that there is room of the larger answers
    /// behind it.
    beside: Cell<usize>,
    beside_charged: Cell<usize>,
    /// Whether the stamps of the documents stand behind them in the answer.
    stamps_behind: bool,
}

impl<'m> Held<'m> {
    pub(super) fn new(memory: &'m PageMemory) -> Self {
        let (bytes, charged, decoded) = Default::default();
        let (until, lease, over) = (UNCOUNTED.into(), None.into(), None);
        let (beside, beside_charged, stamps_behind) = Default::default();
        Self {
            memory,
            bytes,
            charged,
            until,
            lease,
            decoded,
            over,
            beside,
            beside_charged,
            stamps_behind,
        }
    }

    /// For a page that is let go when its answer comes to more than one piece, because there is no
    /// room for more than that ([`crate::unsent`]). It says so in `over`, and the error is nobody's.
    /// Nothing but the length of the answer ends it.
    pub(super) fn small(memory: &'m PageMemory, over: &'m Cell<bool>) -> Self {
        Self { until: ANSWER_CHUNK_BYTES.into(), over: Some(over), ..Self::new(memory) }
    }

    /// The same for a page that is values. It counts what is made of them to send it, which is no
    /// less than the answer and no more than twice it: past two pieces the answer is past one.
    pub(super) fn small_values(memory: &'m PageMemory, over: &'m Cell<bool>) -> Self {
        Self { until: (2 * ANSWER_CHUNK_BYTES).into(), ..Self::small(memory, over) }
    }

    /// The same, where the answer has the stamps behind its documents: they count as the documents
    /// are put in, and not only when they are written.
    pub(super) fn with_stamps_behind(self, stamps_behind: bool) -> Self {
        Self { stamps_behind, ..self }
    }

    /// `bytes` more are held that are no part of the answer. A page that is to stay small charges
    /// what is past [`UNCOUNTED`] of them; any other has its room for them.
    pub(super) fn hold_beside(&self, bytes: usize) -> kimmy_core::Result<()> {
        if self.over.is_none() {
            return Ok(());
        }
        let next = self.beside.get().saturating_add(bytes);
        let due = next.saturating_sub(UNCOUNTED);
        if due > self.beside_charged.get() {
            let (was, large) = (self.beside_charged.get(), self.memory.large());
            // A piece ahead, so that not each document asks.
            let to = due.saturating_add(ANSWER_CHUNK_BYTES);
            if was <= large && to > large {
                // What was freed before it is not in the figure.
                kimmy_storage::blocking(kimmy_storage::give_back);
            }
            self.charge_lease(to - was)?;
            self.beside_charged.set(to);
        }
        self.beside.set(next);
        Ok(())
    }

    /// `bytes` of [`Self::hold_beside`] are let go.
    pub(super) fn give_beside(&self, bytes: usize) {
        if self.over.is_none() {
            return;
        }
        self.beside.set(self.beside.get().saturating_sub(bytes));
        let due = self.beside.get().saturating_sub(UNCOUNTED);
        let over = self.beside_charged.get().saturating_sub(due);
        if over > ANSWER_CHUNK_BYTES {
            self.beside_charged.set(due);
            self.lease.borrow_mut().iter_mut().for_each(|lease| lease.release(over));
        }
    }

    fn charge_lease(&self, more: usize) -> kimmy_core::Result<()> {
        let mut lease = self.lease.borrow_mut();
        // It can wait for others, and a read of a few `_id`s is on a worker of the runtime.
        kimmy_storage::blocking(|| lease.get_or_insert_with(|| self.memory.lease()).charge(more))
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
        self.charge_lease(more)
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
        // A small page is counted among the small answers. What was charged beside it goes back.
        if self.over.is_some() {
            return Ok(None);
        }
        if self.lease.borrow().is_some() {
            self.charge()?;
        }
        Ok(self.lease.into_inner())
    }

    /// Write `doc` to `to`.
    fn write(&self, doc: &impl Serialize, to: &mut ChunkWriter) -> kimmy_core::Result<()> {
        self.write_as(doc, to, false)
    }

    /// The same, where `beside` says that the text is not yet part of the answer.
    fn write_as(
        &self,
        doc: &impl Serialize,
        to: &mut ChunkWriter,
        beside: bool,
    ) -> kimmy_core::Result<()> {
        let (counted, text) = (to.len(), std::mem::take(to));
        let mut writer = Counted { held: self, text, counted, accepted: 0, beside, refused: None };
        let written = serde_json::to_writer(&mut writer, doc);
        writer.count();
        *to = writer.text;
        match writer.refused {
            Some(refused) => {
                if beside {
                    self.give_beside(writer.accepted);
                }
                Err(refused)
            }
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
    /// How much of `beside` was accepted before any refusal, to give back on error.
    accepted: usize,
    beside: bool,
    refused: Option<Error>,
}

impl Counted<'_> {
    fn count(&mut self) {
        let more = self.text.len() - std::mem::replace(&mut self.counted, self.text.len());
        if self.refused.is_none() {
            let held = self.held;
            let counted = if self.beside { held.hold_beside(more) } else { held.add(more) };
            match counted {
                Ok(()) => self.accepted = self.accepted.saturating_add(more),
                Err(refused) => self.refused = Some(refused),
            }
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

    /// What stands behind the documents for the next one of them.
    pub(super) fn seen(&mut self, seen: Seen) -> kimmy_core::Result<()> {
        let held = self.held;
        if held.over.is_some() && held.stamps_behind {
            // The stamp in quotes with its comma, and an answer to each of `covers`.
            let behind =
                seen.version.encode().len() + 3 + super::COVERS_IN_A_BODY * seen.covers.len();
            held.add(behind)?;
        }
        self.stamps.push(seen);
        Ok(())
    }

    /// The next document of the page.
    pub(super) fn put(&mut self, seen: Seen, doc: bson::Document) -> kimmy_core::Result<()> {
        self.next();
        self.seen(seen)?;
        match self.made_of_it {
            None => self.held.write(&DocJson(&doc), &mut self.text),
            Some(made_of_it) => {
                let (value, bytes) = value_in(self.held, &doc, made_of_it)?;
                if self.held.over.is_some() {
                    self.held.hold_beside(super::json_held(&value))?;
                }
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
        self.seen(seen)?;
        // Its bytes are the page's now. In a small page they were beside it until here.
        kept.bytes = 0;
        let small = self.held.over.is_some();
        match (what, self.made_of_it) {
            (Some(What::Text(text)), _) => {
                let bytes = text.len();
                self.text.append(text);
                if small { self.held.add(bytes) } else { Ok(()) }
            }
            (Some(What::Value(value)), made_of_it) => {
                let made = made_of_it.filter(|_| small).map_or(0, |made_of_it| made_of_it(&value));
                if small {
                    // The value stays in `self.values` as in `put`: only the sort keys are let go
                    // when `kept` drops.
                    kept.beside = kept.beside.saturating_sub(super::json_held(&value));
                }
                self.values.push(value);
                self.held.add(made)
            }
            _ => Ok(()),
        }
    }

    /// Keep `doc`, which `keys` rank, for a sort.
    pub(super) fn keep(
        &self,
        doc: bson::Document,
        keys: &[bson::Bson],
    ) -> kimmy_core::Result<Kept<'h>> {
        let held = self.held;
        let mut kept = Kept { held, bytes: 0, decoded: 0, beside: 0, what: None };
        // The keys can be as long as the document, and a small page counts them.
        let keys_bytes = if held.over.is_some() {
            keys.iter().map(held_bytes_bson).fold(0, usize::saturating_add)
        } else {
            0
        };
        let decoded = held_bytes(&doc);
        if held.decoded.get().saturating_add(decoded) <= DECODED_IN_A_SORT {
            let beside = keys_bytes.saturating_add(decoded);
            held.hold_beside(beside)?;
            kept.beside = beside;
            held.decoded.set(held.decoded.get() + decoded);
            (kept.decoded, kept.what) = (decoded, Some(What::Document(doc)));
            return Ok(kept);
        }
        held.hold_beside(keys_bytes)?;
        kept.beside = keys_bytes;
        match self.made_of_it {
            None => {
                let (mut text, small) = (ChunkWriter::new(), held.over.is_some());
                held.write_as(&DocJson(&doc), &mut text, small)?;
                if small {
                    kept.beside = kept.beside.saturating_add(text.len());
                } else {
                    kept.bytes = text.len();
                }
                kept.what = Some(What::Text(text.finish()));
            }
            Some(made_of_it) => {
                let (value, bytes) = value_in(held, &doc, made_of_it)?;
                if held.over.is_some() {
                    let json = super::json_held(&value);
                    held.hold_beside(json)?;
                    // What is made of it counts when it is in the page.
                    kept.beside = kept.beside.saturating_add(json);
                } else {
                    held.add(bytes)?;
                    kept.bytes = bytes;
                }
                kept.what = Some(What::Value(value));
            }
        }
        Ok(kept)
    }
}

/// `doc` as a value of the page of `held`, and what to count for it: what it takes with what is made
/// of it. A small page counts the latter to its answer ([`Held::small_values`]), and what the value
/// takes beside it.
fn value_in(
    held: &Held<'_>,
    doc: &bson::Document,
    made_of_it: fn(&Value) -> usize,
) -> kimmy_core::Result<(Value, usize)> {
    let value = document_to_json(doc);
    let mut bytes = made_of_it(&value);
    if held.over.is_none() {
        bytes = bytes.saturating_add(super::json_held(&value));
    }
    Ok((value, bytes))
}

/// A document that a sort holds. Dropped, it gives back what it was counted for.
pub(super) struct Kept<'h> {
    held: &'h Held<'h>,
    bytes: usize,
    decoded: usize,
    /// What a small page holds of it beside its answer.
    beside: usize,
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
        self.held.give_beside(self.beside);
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
