//! The check that a payload is all of what its transaction did to the store.
//!
//! With [`VARIABLE`] set to `1`, every engine of a test build keeps a second store in memory. Each commit records its
//! payload, the payload is replayed into the second store, and every table of the two is compared. The first
//! difference ends the process with a report: the table, the key, the two values and the call that began the
//! transaction. It works under any test that opens an engine, which is what finds a wrong derivation on a path that no
//! test of the capture knows of.
//!
//! A barrier has no payload, so after one the second store is copied from the first. A test may also write to the file
//! behind its engine. So a difference is judged again from a copy of the store as it stood just before the
//! transaction, and only one that is still there is the capture's.
//!
//! A store that is quickly read ([`READ_AGAIN`]) is read whole after every commit. For a larger one, which would make a
//! long test quadratic, a commit is held to the number of rows in each table, and every row is read once the commits
//! since the last such reading have written a [`SHARE`]th as much: the report then says how many commits it covers. The
//! last few commits of a large store are held to the numbers alone.
//!
//! A table with no row and a table that does not exist are the same here: opening a table makes it, and a payload
//! holds rows.

use std::cmp::Ordering;
use std::panic::Location;

use redb::{
    ReadTransaction, ReadableDatabase, ReadableTable, ReadableTableMetadata, TableDefinition,
    TableError, Value,
};

use super::numbers::{self, Stored, Visit};
use super::{Captured, Unlogged, replay::replay};
use crate::error::Result;

/// Set to `1` to check every commit of every engine.
pub(crate) const VARIABLE: &str = "KIMMY_TEST_CAPTURE_CHECK";

#[cfg(test)]
thread_local! {
    static NOT_IN_THIS_TEST: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// For a test of what the store itself does with its file, its cache or its time: the check reads the whole store after
/// each commit, and holds a snapshot across it. The engines this thread opens from here on are not checked.
#[cfg(test)]
pub(crate) fn not_in_this_test() {
    NOT_IN_THIS_TEST.set(true);
}

/// The [`work`] of reading a store that is read whole after each commit.
const READ_AGAIN: usize = 256 * 1024;

/// What part of a larger store has to be written before it is read whole again.
const SHARE: usize = 32;

/// What reading `rows` rows of `bytes` bytes costs: a row costs as much as so many of its bytes.
fn work(rows: usize, bytes: usize) -> usize {
    rows * 64 + bytes
}

/// The second store, and what was replayed into it since every row of the two was last compared.
struct SecondStore {
    db: redb::Database,
    /// The [`work`] of that comparison.
    read: usize,
    commits: u64,
    written: usize,
}

/// The second store of an engine.
pub(crate) struct Check {
    copy: parking_lot::Mutex<Option<SecondStore>>,
    /// Whether a difference ends the process, or is kept for a test to read.
    ends: bool,
    found: parking_lot::Mutex<Vec<String>>,
    /// What every commit captured, in order, for a check that does not end the process.
    #[cfg(test)]
    captured: parking_lot::Mutex<Vec<Captured>>,
}

/// A commit about to land: what it recorded, and the store before it.
pub(crate) struct Landing<'e> {
    check: &'e Check,
    captured: Captured,
    before: ReadTransaction,
    begun_at: &'static Location<'static>,
}

impl Check {
    /// The check that the environment asks for.
    pub(crate) fn asked_for() -> Option<Self> {
        #[cfg(test)]
        if NOT_IN_THIS_TEST.get() {
            return None;
        }
        (std::env::var_os(VARIABLE)? == "1").then(|| Self::new(true))
    }

    pub(crate) fn new(ends: bool) -> Self {
        Self {
            copy: Default::default(),
            ends,
            found: Default::default(),
            #[cfg(test)]
            captured: Default::default(),
        }
    }

    /// The differences found, for a check that does not end the process.
    #[cfg(test)]
    pub(crate) fn found(&self) -> Vec<String> {
        self.found.lock().clone()
    }

    /// What the commits captured since this was last asked.
    #[cfg(test)]
    pub(crate) fn take_captured(&self) -> Vec<Captured> {
        std::mem::take(&mut *self.captured.lock())
    }

    /// Called with the writer held, before the commit.
    pub(crate) fn landing(
        &self,
        db: &redb::Database,
        captured: Captured,
        begun_at: &'static Location<'static>,
    ) -> Landing<'_> {
        #[cfg(test)]
        if !self.ends {
            self.captured.lock().push(captured.clone());
        }
        let before = db.begin_read().expect("the store reads before a commit");
        Landing { check: self, captured, before, begun_at }
    }
}

impl Landing<'_> {
    /// Called with the writer still held, once the commit has landed.
    pub(crate) fn landed(self, db: &redb::Database) {
        let after = db.begin_read().expect("the store reads after a commit");
        let report = match self.compare(&after) {
            Ok(None) => return,
            Ok(Some(difference)) => difference.to_string(),
            Err(e) => format!("the payload does not replay: {e}"),
        };
        let report = format!(
            "\nthe capture of a commit is not what the commit did ({VARIABLE})\n  begun at: {}\n  {report}\n\n",
            self.begun_at
        );
        if self.check.ends {
            use std::io::Write as _;
            // Straight to the process's error stream: a test's own output is kept back until the test ends.
            let _ = std::io::stderr().write_all(report.as_bytes());
            std::process::abort();
        }
        self.check.found.lock().push(report);
        *self.check.copy.lock() = None;
    }

    fn compare(&self, after: &ReadTransaction) -> Result<Option<Difference>> {
        let mut copy = self.check.copy.lock();
        let payload = match &self.captured {
            Captured::Frame(payload) => payload,
            Captured::Barrier(_) => {
                *copy = None;
                return Ok(None);
            }
        };
        if let Some(copy) = copy.as_mut() {
            write(&copy.db, &payload.bytes)?;
            copy.commits += 1;
            copy.written += work(payload.items as usize, payload.bytes.len());
            let every_row = copy.read <= READ_AGAIN || copy.written >= copy.read / SHARE;
            if rows_of(after)? == rows_of(&copy.db.begin_read()?)? {
                if !every_row {
                    return Ok(None);
                }
                let (difference, read) = first_difference(after, &copy.db)?;
                if difference.is_none() {
                    (copy.read, copy.commits, copy.written) = (read, 0, 0);
                    return Ok(None);
                }
            }
        }
        let fresh = copy_of(&self.before)?;
        write(&fresh, &payload.bytes)?;
        let (mut difference, read) = first_difference(after, &fresh)?;
        // This commit is right and the second store was not: it went wrong before, in a commit that was not read whole.
        if let (None, Some(copy)) = (&difference, copy.as_ref())
            && copy.commits > 1
        {
            difference = first_difference(after, &copy.db)?.0;
            if let Some(difference) = &mut difference {
                difference.commits = copy.commits;
            }
        }
        *copy = Some(SecondStore { db: fresh, read, commits: 0, written: 0 });
        Ok(difference)
    }
}

/// How many rows each table of `store` has.
fn rows_of(store: &ReadTransaction) -> Result<Vec<u64>> {
    struct Count<'t>(&'t ReadTransaction, Vec<u64>);
    impl Visit for Count<'_> {
        fn table<K: Stored + redb::Key + 'static, V: Stored + 'static>(
            &mut self,
            _: u8,
            table: TableDefinition<K, V>,
        ) -> Result<()> {
            self.1.push(match open(self.0, table)? {
                Some(table) => table.len()?,
                None => 0,
            });
            Ok(())
        }
    }
    let mut count = Count(store, Vec::new());
    numbers::for_each(&mut count)?;
    Ok(count.1)
}

fn write(copy: &redb::Database, payload: &[u8]) -> Result<()> {
    let db = copy;
    let txn = Unlogged::new(db.begin_write()?);
    replay(&txn, payload)?;
    txn.commit()?;
    Ok(())
}

/// A row that the two stores do not both hold as the other does.
struct Difference {
    table: u8,
    key: String,
    store: Option<Vec<u8>>,
    replayed: Option<Vec<u8>>,
    /// How many commits it may have come from, the one that is reported the last of them.
    commits: u64,
}

impl std::fmt::Display for Difference {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let value = |value: &Option<Vec<u8>>| match value {
            Some(bytes) => format!("{} bytes: {}", bytes.len(), hex(bytes)),
            None => "no such row".to_string(),
        };
        writeln!(f, "table: {}", numbers::name_of(self.table).expect("a numbered table"))?;
        writeln!(f, "  key: {}", self.key)?;
        writeln!(f, "  in the store: {}", value(&self.store))?;
        write!(f, "  after replay: {}", value(&self.replayed))?;
        match self.commits {
            0 | 1 => Ok(()),
            commits => write!(
                f,
                "\n  made by one of the last {commits} commits, of which this is the last"
            ),
        }
    }
}

fn hex(bytes: &[u8]) -> String {
    const SHOWN: usize = 256;
    let mut out: String = bytes.iter().take(SHOWN).map(|byte| format!("{byte:02x}")).collect();
    if bytes.len() > SHOWN {
        out.push_str("...");
    }
    out
}

/// The first row, by table and key, in which `copy` is not `store`, and the [`work`] of finding it.
fn first_difference(
    store: &ReadTransaction,
    copy: &redb::Database,
) -> Result<(Option<Difference>, usize)> {
    let mut compare = Compare { store, copy: &copy.begin_read()?, found: None, read: 0 };
    numbers::for_each(&mut compare)?;
    Ok((compare.found, compare.read))
}

/// [`first_difference`], as text.
#[cfg(test)]
pub(crate) fn difference(store: &ReadTransaction, copy: &redb::Database) -> Result<Option<String>> {
    Ok(first_difference(store, copy)?.0.map(|difference| difference.to_string()))
}

struct Compare<'t> {
    store: &'t ReadTransaction,
    copy: &'t ReadTransaction,
    found: Option<Difference>,
    read: usize,
}

impl Visit for Compare<'_> {
    fn table<K: Stored + redb::Key + 'static, V: Stored + 'static>(
        &mut self,
        number: u8,
        table: TableDefinition<K, V>,
    ) -> Result<()> {
        if self.found.is_some() {
            return Ok(());
        }
        let store = open(self.store, table)?;
        let copy = open(self.copy, table)?;
        let mut store = store.as_ref().map(ReadableTable::iter).transpose()?;
        let mut copy = copy.as_ref().map(ReadableTable::iter).transpose()?;
        loop {
            let ours = store.as_mut().and_then(Iterator::next).transpose()?;
            let theirs = copy.as_mut().and_then(Iterator::next).transpose()?;
            let order = match (&ours, &theirs) {
                (None, None) => return Ok(()),
                (Some(_), None) => Ordering::Less,
                (None, Some(_)) => Ordering::Greater,
                (Some((a, _)), Some((b, _))) => {
                    K::compare(K::as_bytes(&a.value()).as_ref(), K::as_bytes(&b.value()).as_ref())
                }
            };
            // Two different keys: the lower one is a row that the other store lacks.
            let ours = ours.filter(|_| order.is_le());
            let theirs = theirs.filter(|_| order.is_ge());
            if let (Some((_, a)), Some((_, b))) = (&ours, &theirs)
                && V::as_bytes(&a.value()).as_ref() == V::as_bytes(&b.value()).as_ref()
            {
                self.read += work(1, V::as_bytes(&a.value()).as_ref().len());
                continue;
            }
            let key =
                ours.as_ref().or(theirs.as_ref()).map(|(key, _)| format!("{:?}", key.value()));
            let bytes = |(_, value): (_, redb::AccessGuard<'_, V>)| {
                V::as_bytes(&value.value()).as_ref().to_vec()
            };
            self.found = Some(Difference {
                table: number,
                key: key.expect("one of the two has the lower key"),
                store: ours.map(bytes),
                replayed: theirs.map(bytes),
                commits: 1,
            });
            return Ok(());
        }
    }
}

fn open<K: redb::Key + 'static, V: Value + 'static>(
    txn: &ReadTransaction,
    table: TableDefinition<K, V>,
) -> Result<Option<redb::ReadOnlyTable<K, V>>> {
    match txn.open_table(table) {
        Ok(table) => Ok(Some(table)),
        Err(TableError::TableDoesNotExist(_)) => Ok(None),
        Err(e) => Err(e.into()),
    }
}

/// A new store in memory with every row of `store`.
fn copy_of(store: &ReadTransaction) -> Result<redb::Database> {
    #[allow(clippy::disallowed_methods)]
    let copy = redb::Database::builder()
        .set_cache_size(8 * 1024 * 1024)
        .create_with_backend(redb::backends::InMemoryBackend::new())
        .map_err(|e| crate::error::StorageError::Database(e.to_string()))?;
    let db = &copy;
    let txn = Unlogged::new(db.begin_write()?);
    numbers::for_each(&mut CopyTo { store, txn: &txn })?;
    txn.commit()?;
    Ok(copy)
}

struct CopyTo<'t> {
    store: &'t ReadTransaction,
    txn: &'t Unlogged,
}

impl Visit for CopyTo<'_> {
    fn table<K: Stored + redb::Key + 'static, V: Stored + 'static>(
        &mut self,
        _: u8,
        table: TableDefinition<K, V>,
    ) -> Result<()> {
        let Some(from) = open(self.store, table)? else { return Ok(()) };
        let mut to = self.txn.open_table(table)?;
        for row in from.iter()? {
            let (key, value) = row?;
            to.insert(key.value(), value.value())?;
        }
        Ok(())
    }
}
