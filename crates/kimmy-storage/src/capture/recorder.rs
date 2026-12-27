//! What a transaction writes, recorded as it writes it.
//!
//! The recorder is told of rows, and never of what they are for. Two forms are shorter than a row, and each is used
//! only where it gives the same bytes:
//! - an entry's two arrival rows go with the entry, where nothing else in the transaction touched either;
//! - a document's row is a reference to its entry, where the entry gives the stored bytes ([`Document`]).

use std::collections::HashMap;
use std::ops::Range;

use super::payload::{self, Document, Entries, Item, STAMP};
use super::{Barrier, Captured, Payload, numbers};

pub(crate) struct Recorder(parking_lot::Mutex<State>);

enum State {
    Recording(Box<Log>),
    Barrier(Barrier),
}

type Stamp = [u8; STAMP];

struct Log {
    limit: usize,
    /// The bytes of the rows, but for documents that wait for their entry.
    bytes: Vec<u8>,
    ops: Vec<Op>,
    /// How many entries were recorded, which is the next one's number.
    entries: u32,
    /// The encoded length of the items, but for documents that wait for their entry.
    settled: usize,
    /// The same, of the documents that wait.
    waiting: usize,
    /// The last entry recorded under each stamp.
    by_stamp: HashMap<Stamp, Entry>,
    /// The documents that wait for their entry, by collection and stamp. Many documents can have one stamp: the sweep
    /// of a drop writes them so.
    documents: HashMap<(u64, Stamp), Vec<usize>>,
    arrivals: HashMap<[u8; 8], Touched>,
    arrival_seqs: HashMap<Stamp, Touched>,
}

#[derive(Clone, Copy)]
struct Entry {
    op: usize,
    number: u32,
    /// Whether a document refers to it: replay takes one at most.
    given: bool,
}

/// A row of an arrival table that the transaction wrote.
#[derive(Clone, Copy)]
struct Touched {
    op: usize,
    /// Whether this is all the transaction did to the row.
    once: bool,
}

enum Op {
    Entry {
        key: Range<usize>,
        value: Range<usize>,
        arrival: Option<u64>,
    },
    Document {
        entry: u32,
        key: Range<usize>,
    },
    /// A row of `DOCS` that no entry gives so far. Its bytes are its own, to be let go when its entry comes.
    Unmatched {
        key: Range<usize>,
        record: Vec<u8>,
    },
    Put {
        table: u8,
        key: Range<usize>,
        value: Range<usize>,
    },
    Delete {
        table: u8,
        key: Range<usize>,
    },
    /// An arrival row that went with its entry.
    WithItsEntry,
    /// So many items that are encoded already.
    Encoded {
        bytes: Vec<u8>,
        items: u32,
    },
}

impl Recorder {
    pub(crate) fn new() -> Self {
        Self::with_limit(payload::FRAME_LIMIT)
    }

    pub(crate) fn with_limit(limit: usize) -> Self {
        Self(parking_lot::Mutex::new(State::Recording(Box::new(Log {
            limit,
            bytes: Vec::new(),
            ops: Vec::new(),
            entries: 0,
            settled: 0,
            waiting: 0,
            by_stamp: HashMap::new(),
            documents: HashMap::new(),
            arrivals: HashMap::new(),
            arrival_seqs: HashMap::new(),
        }))))
    }

    /// Drop what was recorded, and record nothing more: the transaction is a barrier. The first cause stands.
    pub(crate) fn barrier(&self, cause: Barrier) {
        let mut state = self.0.lock();
        if matches!(*state, State::Recording(_)) {
            *state = State::Barrier(cause);
        }
    }

    pub(crate) fn put(&self, table: u8, key: &[u8], value: &[u8]) {
        self.record(|log| log.put(table, key, value));
    }

    pub(crate) fn delete(&self, table: u8, key: &[u8]) {
        self.record(|log| log.delete(table, key));
    }

    /// Record a wave of inserts whole: the rows of `entries` in `OPLOG` and in both arrival tables, and `documents`, each a
    /// row of `DOCS` (its key and record) with the place of its entry in `entries`. None of these rows is recorded otherwise.
    ///
    /// It gives what [`Self::put`] would give of the rows one by one, without looking for what belongs together. The rows are
    /// written with nothing between them, so it does not matter in which order.
    pub(crate) fn put_inserts<'a>(
        &self,
        entries: Entries,
        documents: impl Iterator<Item = (usize, (u64, &'a [u8]), &'a [u8])>,
    ) {
        self.record(|log| log.put_inserts(entries, documents));
    }

    fn record(&self, write: impl FnOnce(&mut Log)) {
        let mut state = self.0.lock();
        let State::Recording(log) = &mut *state else { return };
        write(log);
        // The documents that wait are not counted with the rest yet: most of them become references. Each part is held
        // to the limit on its own, so the bytes of the rows are at most twice the limit and one row or one wave. The memory is more
        // than that: an `Op` for each row, about 48 bytes, and what the maps hold for an entry, its arrival rows and a
        // document that waits. Of a transaction of very short rows that is more than the rows.
        if log.settled > log.limit || log.waiting > log.limit {
            *state = State::Barrier(Barrier::OverTheLimit);
        }
    }

    /// What was recorded.
    pub(crate) fn finish(self) -> Captured {
        match self.0.into_inner() {
            State::Recording(log) if log.settled + log.waiting > log.limit => {
                Captured::Barrier(Barrier::OverTheLimit)
            }
            State::Recording(log) => Captured::Frame(log.encode()),
            State::Barrier(cause) => Captured::Barrier(cause),
        }
    }
}

impl Log {
    fn put(&mut self, table: u8, key: &[u8], value: &[u8]) {
        #[cfg(test)]
        if faults::skips(table) {
            return;
        }
        match table {
            numbers::OPLOG => return self.put_entry(key, value),
            numbers::DOCS => return self.put_document(key, value),
            _ => {}
        }
        let op = self.push(Item::Put { table, key, value }, |bytes| Op::Put {
            table,
            key: copy(key, bytes),
            value: copy(value, bytes),
        });
        match table {
            numbers::OPLOG_ARRIVAL => {
                touch(&mut self.arrivals, key, op);
                self.arrive(value);
            }
            numbers::OPLOG_ARRIVAL_SEQ => {
                touch(&mut self.arrival_seqs, key, op);
                self.arrive(key);
            }
            _ => {}
        }
    }

    fn delete(&mut self, table: u8, key: &[u8]) {
        #[cfg(test)]
        if faults::skips(table) {
            return;
        }
        let op = self
            .push(Item::Delete { table, key }, |bytes| Op::Delete { table, key: copy(key, bytes) });
        match table {
            numbers::OPLOG_ARRIVAL => touch(&mut self.arrivals, key, op),
            numbers::OPLOG_ARRIVAL_SEQ => touch(&mut self.arrival_seqs, key, op),
            _ => {}
        }
    }

    /// Record an item whose length is known, and answer its place.
    fn push(&mut self, item: Item<'_>, op: impl FnOnce(&mut Vec<u8>) -> Op) -> usize {
        self.settled += item.encoded_len();
        let op = op(&mut self.bytes);
        self.ops.push(op);
        self.ops.len() - 1
    }

    fn put_entry(&mut self, key: &[u8], value: &[u8]) {
        let op = self.push(Item::Entry { key, value, arrival: None }, |bytes| Op::Entry {
            key: copy(key, bytes),
            value: copy(value, bytes),
            arrival: None,
        });
        let number = self.entries;
        self.entries += 1;
        let Ok(stamp) = Stamp::try_from(key) else { return };
        let mut entry = Entry { op, number, given: false };
        if let Some(document) = Document::of(key, value) {
            let same = |op: &usize| match &self.ops[*op] {
                Op::Unmatched { record, .. } => document.is(record),
                _ => false,
            };
            if let Some(waiting) = self.documents.get_mut(&(document.collection, stamp))
                && let Some(at) = waiting.iter().position(same)
            {
                let row = waiting.swap_remove(at);
                self.settle(row, number);
                entry.given = true;
            }
            #[cfg(test)]
            if !entry.given && faults::infers_documents() {
                let mut row = document.collection.to_le_bytes().to_vec();
                row.extend(faults::document_key(key, value));
                self.refer(number, &row);
                entry.given = true;
            }
        }
        self.by_stamp.insert(stamp, entry);
        self.arrive(key);
    }

    fn put_document(&mut self, key: &[u8], record: &[u8]) {
        let of = (key.first_chunk::<8>(), record.get(1..).and_then(|r| r.first_chunk::<STAMP>()));
        if let (Some(collection), Some(stamp)) = of {
            let collection = u64::from_le_bytes(*collection);
            if let Some(entry) = self.by_stamp.get_mut(stamp)
                && !entry.given
                && let Op::Entry { key: of, value, .. } = &self.ops[entry.op]
                && let Some(document) =
                    Document::of(&self.bytes[of.clone()], &self.bytes[value.clone()])
                && document.collection == collection
                && document.is(record)
            {
                entry.given = true;
                let number = entry.number;
                self.refer(number, key);
                return;
            }
            self.documents.entry((collection, *stamp)).or_default().push(self.ops.len());
        }
        self.waiting += Item::Put { table: numbers::DOCS, key, value: record }.encoded_len();
        let key = copy(key, &mut self.bytes);
        self.ops.push(Op::Unmatched { key, record: record.to_vec() });
    }

    fn put_inserts<'a>(
        &mut self,
        mut entries: Entries,
        documents: impl Iterator<Item = (usize, (u64, &'a [u8]), &'a [u8])>,
    ) {
        let mut items = entries.len() as u32;
        let (mut encoded, mut key) = (Vec::new(), Vec::new());
        for (entry, (collection, id), record) in documents {
            // As redb stores a key of `DOCS`.
            key.clear();
            key.extend_from_slice(&collection.to_le_bytes());
            key.extend_from_slice(id);
            let given = Document::of(entries.key(entry), entries.value(entry))
                .is_some_and(|of| of.collection == collection && of.is(record));
            let item = if given {
                Item::Document { entry: self.entries + entry as u32, key: &key }
            } else {
                Item::Put { table: numbers::DOCS, key: &key, value: record }
            };
            item.encode_into(&mut encoded);
            items += 1;
        }
        self.entries += entries.len() as u32;
        entries.bytes.extend_from_slice(&encoded);
        self.settled += entries.bytes.len();
        self.ops.push(Op::Encoded { bytes: entries.bytes, items });
    }

    fn refer(&mut self, entry: u32, key: &[u8]) {
        self.push(Item::Document { entry, key }, |bytes| Op::Document {
            entry,
            key: copy(key, bytes),
        });
    }

    /// The document at `op` is the one that `entry` gives: it stays where it is, as a reference.
    fn settle(&mut self, op: usize, entry: u32) {
        let Op::Unmatched { key, record } = &self.ops[op] else { return };
        let key = key.clone();
        let row = &self.bytes[key.clone()];
        self.waiting -= Item::Put { table: numbers::DOCS, key: row, value: record }.encoded_len();
        self.settled += Item::Document { entry, key: row }.encoded_len();
        self.ops[op] = Op::Document { entry, key };
    }

    /// Give the entry under `stamp` its two arrival rows, if both are recorded, name each other and are all the
    /// transaction did to either: only then does it not matter that they are written with the entry.
    fn arrive(&mut self, stamp: &[u8]) {
        let Ok(stamp) = Stamp::try_from(stamp) else { return };
        let Some(seq) = self.arrival_seqs.get(&stamp).filter(|row| row.once) else { return };
        let Op::Put { value: position, .. } = &self.ops[seq.op] else { return };
        let Ok(position) = <[u8; 8]>::try_from(&self.bytes[position.clone()]) else { return };
        let Some(arrival) = self.arrivals.get(&position).filter(|row| row.once) else { return };
        let Op::Put { value, .. } = &self.ops[arrival.op] else { return };
        if self.bytes[value.clone()] != stamp {
            return;
        }
        let Some(entry) = self.by_stamp.get(&stamp) else { return };
        for op in [seq.op, arrival.op] {
            self.settled -= self.item(&self.ops[op]).map_or(0, |item| item.encoded_len());
            self.ops[op] = Op::WithItsEntry;
        }
        if let Op::Entry { arrival, .. } = &mut self.ops[entry.op] {
            *arrival = Some(u64::from_le_bytes(position));
            self.settled += 8;
        }
    }

    fn item<'a>(&'a self, op: &'a Op) -> Option<Item<'a>> {
        let at = |range: &Range<usize>| &self.bytes[range.clone()];
        Some(match op {
            Op::Entry { key, value, arrival } => {
                Item::Entry { key: at(key), value: at(value), arrival: *arrival }
            }
            Op::Document { entry, key } => Item::Document { entry: *entry, key: at(key) },
            Op::Unmatched { key, record } => {
                Item::Put { table: numbers::DOCS, key: at(key), value: record }
            }
            Op::Put { table, key, value } => {
                Item::Put { table: *table, key: at(key), value: at(value) }
            }
            Op::Delete { table, key } => Item::Delete { table: *table, key: at(key) },
            Op::WithItsEntry | Op::Encoded { .. } => return None,
        })
    }

    fn encode(&self) -> Payload {
        let mut bytes = Vec::with_capacity(self.settled + self.waiting);
        let mut items = 0;
        for op in &self.ops {
            if let Op::Encoded { bytes: encoded, items: of } = op {
                bytes.extend_from_slice(encoded);
                items += of;
            } else if let Some(item) = self.item(op) {
                item.encode_into(&mut bytes);
                items += 1;
            }
        }
        debug_assert_eq!(bytes.len(), self.settled + self.waiting, "the length is counted as told");
        Payload { bytes, items }
    }
}

fn copy(from: &[u8], bytes: &mut Vec<u8>) -> Range<usize> {
    let start = bytes.len();
    bytes.extend_from_slice(from);
    start..bytes.len()
}

fn touch<const N: usize>(rows: &mut HashMap<[u8; N], Touched>, key: &[u8], op: usize) {
    let Ok(key) = <[u8; N]>::try_from(key) else { return };
    rows.entry(key)
        .and_modify(|row| *row = Touched { op, once: false })
        .or_insert(Touched { op, once: true });
}

/// Recorders that are wrong on purpose, for the tests of the check that has to find them.
#[cfg(test)]
pub(crate) mod faults {
    use std::cell::Cell;

    thread_local! {
        static SKIPPED: Cell<Option<u8>> = const { Cell::new(None) };
        static INFERS: Cell<bool> = const { Cell::new(false) };
    }

    /// Run `f` with the writes of this thread to `table` left out of the capture.
    pub(crate) fn without_table<T>(table: u8, f: impl FnOnce() -> T) -> T {
        SKIPPED.set(Some(table));
        let out = f();
        SKIPPED.set(None);
        out
    }

    /// Run `f` with a document written at replay for every entry that has an id, whether or not one was stored.
    pub(crate) fn inferring_documents<T>(f: impl FnOnce() -> T) -> T {
        INFERS.set(true);
        let out = f();
        INFERS.set(false);
        out
    }

    pub(super) fn skips(table: u8) -> bool {
        SKIPPED.get() == Some(table)
    }

    pub(super) fn infers_documents() -> bool {
        INFERS.get()
    }

    pub(super) fn document_key(key: &[u8], value: &[u8]) -> Vec<u8> {
        let entry = crate::codec::decode_oplog_entry(key, value).unwrap();
        crate::docs::doc_key(&entry.doc_id.unwrap()).unwrap()
    }
}
