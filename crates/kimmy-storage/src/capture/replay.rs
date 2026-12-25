//! Writing a payload's rows into a store.

use super::numbers::{self, Rows};
use super::payload::{self, Document, Item, Malformed};
use super::{Txn, Unlogged};
use crate::error::Result;

/// Write every row of `payload` in `txn`, which the caller commits. Replaying a payload again, with every payload that
/// was committed after it, gives the same rows.
///
/// The payload is read to its end before the first row is written. An error leaves rows of a malformed payload in
/// `txn`, to be aborted.
pub(crate) fn replay(txn: &Unlogged, payload: &[u8]) -> Result<Replayed> {
    // What an entry needs here is as many bytes as its item had, so this grows with what was read.
    let mut entries: Vec<Entry<'_>> = Vec::new();
    for item in payload::items(payload) {
        if let Item::Entry { key, value, .. } = item? {
            entries.push(Entry { key, value, given: false });
        }
    }
    let mut tables = Tables { txn, open: Vec::new() };
    let mut read = payload::items(payload);
    let mut items = 0;
    loop {
        let at = read.at();
        let Some(item) = read.next() else { break };
        items += 1;
        let malformed = |what| Malformed { what, at };
        match item? {
            Item::Entry { key, value, arrival } => {
                tables.put(numbers::OPLOG, key, value, at)?;
                if let Some(arrival) = arrival {
                    let position = arrival.to_le_bytes();
                    tables.put(numbers::OPLOG_ARRIVAL, &position, key, at)?;
                    tables.put(numbers::OPLOG_ARRIVAL_SEQ, key, &position, at)?;
                }
            }
            Item::Document { entry, key } => {
                let entry = usize::try_from(entry)
                    .ok()
                    .and_then(|entry| entries.get_mut(entry))
                    .ok_or_else(|| malformed("a document of an entry it does not have"))?;
                // One entry gives one row. Without this a few bytes could ask for an entry's row again and again.
                if std::mem::replace(&mut entry.given, true) {
                    return Err(malformed("two documents of one entry").into());
                }
                let document = Document::of(entry.key, entry.value)
                    .ok_or_else(|| malformed("a document of an entry that gives none"))?;
                tables.put(numbers::DOCS, key, &document.record(), at)?;
            }
            Item::Put { table, key, value } => tables.put(table, key, value, at)?,
            Item::Delete { table, key } => tables.delete(table, key, at)?,
        }
    }
    Ok(Replayed { items, entries: entries.len() })
}

/// What a replay wrote.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Replayed {
    pub(crate) items: usize,
    pub(crate) entries: usize,
}

struct Entry<'a> {
    key: &'a [u8],
    value: &'a [u8],
    given: bool,
}

/// The tables of a replay, each open from its first row on.
struct Tables<'t> {
    txn: &'t Txn,
    open: Vec<(u8, Box<dyn Rows + 't>)>,
}

impl<'t> Tables<'t> {
    fn put(&mut self, table: u8, key: &[u8], value: &[u8], at: usize) -> Result<()> {
        written(self.table(table, at)?.put(key, value)?, at)
    }

    fn delete(&mut self, table: u8, key: &[u8], at: usize) -> Result<()> {
        written(self.table(table, at)?.delete(key)?, at)
    }

    fn table(&mut self, table: u8, at: usize) -> Result<&mut Box<dyn Rows + 't>> {
        let open = match self.open.iter().position(|(number, _)| *number == table) {
            Some(open) => open,
            None => {
                let rows = numbers::open(self.txn, table)?
                    .ok_or(Malformed { what: "a table that has no such number", at })?;
                self.open.push((table, rows));
                self.open.len() - 1
            }
        };
        Ok(&mut self.open[open].1)
    }
}

fn written(written: bool, at: usize) -> Result<()> {
    match written {
        true => Ok(()),
        false => Err(Malformed { what: "a row that is not one of its table", at }.into()),
    }
}
