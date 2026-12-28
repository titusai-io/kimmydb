//! The write transaction, its tables and their cursors: see [`super`].

use std::borrow::Borrow;
use std::ops::{Bound, Deref, DerefMut};

use super::numbers;
use super::payload::Entries;
use super::recorder::Recorder;
use super::{Barrier, Captured};
use redb::{
    AccessGuard, Key, KeyRange, Range, ReadableTable, ReadableTableMetadata, StorageError,
    TableDefinition, TableError, TableHandle as _, TableStats, UntypedTableHandle, Value,
};

type Row<'a, K, V> = (AccessGuard<'a, K>, AccessGuard<'a, V>);

/// A write transaction whose tables are opened as [`Table`]s.
pub(crate) struct Txn {
    txn: redb::WriteTransaction,
    /// What records the rows written, where anything reads them.
    recorder: Option<Recorder>,
    /// Set where what it applies as state stands in place of entries that no frame holds: the oldest write among them.
    in_place_since: std::sync::OnceLock<kimmy_core::Hlc>,
}

impl Txn {
    pub(crate) fn new(txn: redb::WriteTransaction) -> Self {
        Self { txn, recorder: None, in_place_since: Default::default() }
    }

    /// A transaction that records what is written through it.
    pub(crate) fn recording(txn: redb::WriteTransaction, recorder: Recorder) -> Self {
        Self { txn, recorder: Some(recorder), in_place_since: Default::default() }
    }

    /// What this transaction applies as state stands in place of entries that no frame holds, the oldest of them at `since`.
    pub(crate) fn applies_in_place_of_entries(&self, since: kimmy_core::Hlc) {
        let _ = self.in_place_since.set(since);
    }

    pub(crate) fn in_place_since(&self) -> Option<kimmy_core::Hlc> {
        self.in_place_since.get().copied()
    }

    /// Make this transaction a barrier from here on: nothing more of it is recorded.
    pub(crate) fn hold_as_barrier(&self, cause: Barrier) {
        if let Some(recorder) = &self.recorder {
            recorder.barrier(cause);
        }
    }

    /// What was recorded, once the last row is written. `None` for a transaction that records nothing.
    pub(crate) fn take_captured(&mut self) -> Option<Captured> {
        self.recorder.take().map(Recorder::finish)
    }

    /// Record a wave of inserts whose rows were written through [`Table::unrecorded`]: see [`Recorder::put_inserts`].
    pub(crate) fn record_inserts<'a>(
        &self,
        entries: Entries,
        documents: impl Iterator<Item = (usize, (u64, &'a [u8]), &'a [u8])>,
    ) {
        if let Some(recorder) = &self.recorder {
            recorder.put_inserts(entries, documents);
        }
    }

    /// Open `table` for reading and writing. As with redb, the table is made if the store has none.
    #[track_caller]
    pub(crate) fn open_table<K: Key + 'static, V: Value + 'static>(
        &self,
        table: TableDefinition<K, V>,
    ) -> Result<Table<'_, K, V>, TableError> {
        let log = self.recorder.as_ref().and_then(|recorder| {
            let number = numbers::number_of(table.name());
            if number.is_none() {
                recorder.barrier(Barrier::UnnumberedTable);
            }
            Some(Log { recorder, table: number? })
        });
        Ok(Table { table: self.txn.open_table(table)?, log })
    }

    pub(crate) fn list_tables(
        &self,
    ) -> Result<impl Iterator<Item = UntypedTableHandle> + '_, StorageError> {
        self.txn.list_tables()
    }

    pub(crate) fn set_durability(
        &mut self,
        durability: redb::Durability,
    ) -> Result<(), redb::SetDurabilityError> {
        self.txn.set_durability(durability)
    }

    pub(crate) fn commit(self) -> Result<(), redb::CommitError> {
        self.txn.commit()
    }

    pub(crate) fn abort(self) -> Result<(), StorageError> {
        self.txn.abort()
    }

    #[cfg(test)]
    pub(crate) fn delete_table(&self, table: impl redb::TableHandle) -> Result<bool, TableError> {
        self.hold_as_barrier(Barrier::UnnumberedTable);
        self.txn.delete_table(table)
    }
}

/// A transaction of a store that is not being served: made while `Engine::open` runs, or by a restore into a new file.
/// Always a durable commit of its own.
pub(crate) struct Unlogged(Txn);

impl Unlogged {
    pub(crate) fn new(txn: redb::WriteTransaction) -> Self {
        Self(Txn::new(txn))
    }

    /// redb's own transaction, for what a [`Table`] does not offer: a table deleted or emptied.
    pub(crate) fn raw(&self) -> &redb::WriteTransaction {
        &self.0.txn
    }

    pub(crate) fn commit(self) -> Result<(), redb::CommitError> {
        self.0.commit()
    }

    pub(crate) fn abort(self) -> Result<(), StorageError> {
        self.0.abort()
    }

    /// redb's transaction, for a checkpoint to commit.
    pub(crate) fn into_inner(self) -> redb::WriteTransaction {
        self.0.txn
    }
}

impl Deref for Unlogged {
    type Target = Txn;

    fn deref(&self) -> &Txn {
        &self.0
    }
}

impl DerefMut for Unlogged {
    fn deref_mut(&mut self) -> &mut Txn {
        &mut self.0
    }
}

/// A table open in a [`Txn`]. It reads as redb's table does, and writes one row at a time.
pub(crate) struct Table<'txn, K: Key + 'static, V: Value + 'static> {
    table: redb::Table<'txn, K, V>,
    log: Option<Log<'txn>>,
}

/// Where the rows of one table are recorded.
#[derive(Clone, Copy)]
struct Log<'txn> {
    recorder: &'txn Recorder,
    table: u8,
}

impl Log<'_> {
    // Not in line: a write that is not recorded costs one test of an `Option`.
    #[inline(never)]
    fn put<K: Value, V: Value>(&self, key: &K::SelfType<'_>, value: &V::SelfType<'_>) {
        self.recorder.put(self.table, K::as_bytes(key).as_ref(), V::as_bytes(value).as_ref());
    }

    #[inline(never)]
    fn delete<K: Value>(&self, key: &K::SelfType<'_>) {
        self.recorder.delete(self.table, K::as_bytes(key).as_ref());
    }
}

impl<K: Key + 'static, V: Value + 'static> Table<'_, K, V> {
    /// Do `write` with nothing of it recorded. **The caller tells the transaction of every row**
    /// ([`Txn::record_inserts`]), or a start after a crash does not have it.
    pub(crate) fn unrecorded<T>(&mut self, write: impl FnOnce(&mut Self) -> T) -> T {
        let log = self.log.take();
        let out = write(self);
        self.log = log;
        out
    }

    /// Store `value` under `key`, and give back what was there.
    pub(crate) fn insert<'k, 'v>(
        &mut self,
        key: impl Borrow<K::SelfType<'k>>,
        value: impl Borrow<V::SelfType<'v>>,
    ) -> Result<Option<AccessGuard<'_, V>>, StorageError> {
        let (key, value) = (key.borrow(), value.borrow());
        let before = self.table.insert(key, value)?;
        if let Some(log) = &self.log {
            log.put::<K, V>(key, value);
        }
        Ok(before)
    }

    /// Remove `key`, and give back what was there.
    pub(crate) fn remove<'k>(
        &mut self,
        key: impl Borrow<K::SelfType<'k>>,
    ) -> Result<Option<AccessGuard<'_, V>>, StorageError> {
        let key = key.borrow();
        let before = self.table.remove(key)?;
        // A key that was not there: nothing was written.
        if let Some(log) = &self.log
            && before.is_some()
        {
            log.delete::<K>(key);
        }
        Ok(before)
    }

    /// Remove the first `rows` rows of `range`, and show each to `gone`. A leaf whose rows all go is taken out of the tree
    /// whole, without the merge with the one beside it that removing them one at a time comes to.
    pub(crate) fn remove_first(
        &mut self,
        range: impl KeyRange<K>,
        rows: usize,
        mut gone: impl FnMut(K::SelfType<'_>, V::SelfType<'_>) -> crate::Result<()>,
    ) -> crate::Result<usize> {
        let mut removed = 0;
        let mut going = self.table.extract_if(range, |_, _| true)?;
        // Not asked for one more than that: it would read the next leaf to find it.
        while removed < rows
            && let Some(row) = going.next()
        {
            let (key, value) = row?;
            if let Some(log) = &self.log {
                log.delete::<K>(&key.value());
            }
            gone(key.value(), value.value())?;
            removed += 1;
        }
        going.close()?;
        Ok(removed)
    }

    pub(crate) fn lower_bound_mut<'k>(
        &mut self,
        bound: Bound<impl Borrow<K::SelfType<'k>>>,
    ) -> Result<Cursor<'_, K, V>, StorageError> {
        Ok(Cursor { cursor: self.table.lower_bound_mut(bound)?, log: self.log })
    }

    pub(crate) fn upper_bound_mut<'k>(
        &mut self,
        bound: Bound<impl Borrow<K::SelfType<'k>>>,
    ) -> Result<Cursor<'_, K, V>, StorageError> {
        Ok(Cursor { cursor: self.table.upper_bound_mut(bound)?, log: self.log })
    }

    #[cfg(test)]
    pub(crate) fn retain<F: for<'f> FnMut(K::SelfType<'f>, V::SelfType<'f>) -> bool>(
        &mut self,
        mut keep: F,
    ) -> Result<(), StorageError> {
        let log = self.log;
        self.table.retain(|key, value| {
            let gone = log.map(|log| (log, K::as_bytes(&key).as_ref().to_vec()));
            let kept = keep(key, value);
            if let Some((log, key)) = gone
                && !kept
            {
                log.recorder.delete(log.table, &key);
            }
            kept
        })
    }
}

impl<K: Key + 'static, V: Value + 'static> ReadableTableMetadata for Table<'_, K, V> {
    fn stats(&self) -> Result<TableStats, StorageError> {
        self.table.stats()
    }

    fn len(&self) -> Result<u64, StorageError> {
        self.table.len()
    }
}

impl<K: Key + 'static, V: Value + 'static> ReadableTable<K, V> for Table<'_, K, V> {
    fn get<'a>(
        &self,
        key: impl Borrow<K::SelfType<'a>>,
    ) -> Result<Option<AccessGuard<'_, V>>, StorageError> {
        self.table.get(key)
    }

    fn range(&self, range: impl KeyRange<K>) -> Result<Range<'_, K, V>, StorageError> {
        self.table.range(range)
    }

    fn first(&self) -> Result<Option<Row<'_, K, V>>, StorageError> {
        self.table.first()
    }

    fn last(&self) -> Result<Option<Row<'_, K, V>>, StorageError> {
        self.table.last()
    }

    fn lower_bound<'a>(
        &self,
        bound: Bound<impl Borrow<K::SelfType<'a>>>,
    ) -> Result<redb::Cursor<'_, K, V>, StorageError> {
        self.table.lower_bound(bound)
    }

    fn upper_bound<'a>(
        &self,
        bound: Bound<impl Borrow<K::SelfType<'a>>>,
    ) -> Result<redb::Cursor<'_, K, V>, StorageError> {
        self.table.upper_bound(bound)
    }
}

/// A place between two rows of a [`Table`], to store rows in the order of their keys.
pub(crate) struct Cursor<'a, K: Key + 'static, V: Value + 'static> {
    cursor: redb::CursorMut<'a, K, V>,
    log: Option<Log<'a>>,
}

impl<K: Key + 'static, V: Value + 'static> Cursor<'_, K, V> {
    /// Store a row before the cursor. A key that does not belong there is refused, and nothing is stored.
    pub(crate) fn insert_before<'k, 'v>(
        &mut self,
        key: impl Borrow<K::SelfType<'k>>,
        value: impl Borrow<V::SelfType<'v>>,
    ) -> Result<(), redb::CursorError> {
        let (key, value) = (key.borrow(), value.borrow());
        self.cursor.insert_before(key, value)?;
        if let Some(log) = &self.log {
            log.put::<K, V>(key, value);
        }
        Ok(())
    }

    pub(crate) fn close(self) -> Result<(), StorageError> {
        self.cursor.close()
    }
}
