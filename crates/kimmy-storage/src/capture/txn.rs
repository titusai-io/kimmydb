//! The write transaction, its tables and their cursors: see [`super`].

use std::borrow::Borrow;
use std::ops::{Bound, Deref, DerefMut};

use redb::{
    AccessGuard, Key, KeyRange, Range, ReadableTable, ReadableTableMetadata, StorageError,
    TableDefinition, TableError, TableStats, UntypedTableHandle, Value,
};

type Row<'a, K, V> = (AccessGuard<'a, K>, AccessGuard<'a, V>);

/// A write transaction whose tables are opened as [`Table`]s.
pub(crate) struct Txn {
    txn: redb::WriteTransaction,
}

impl Txn {
    pub(crate) fn new(txn: redb::WriteTransaction) -> Self {
        Self { txn }
    }

    /// Open `table` for reading and writing. As with redb, the table is made if the store has none.
    #[track_caller]
    pub(crate) fn open_table<K: Key + 'static, V: Value + 'static>(
        &self,
        table: TableDefinition<K, V>,
    ) -> Result<Table<'_, K, V>, TableError> {
        Ok(Table { table: self.txn.open_table(table)? })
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
}

impl<K: Key + 'static, V: Value + 'static> Table<'_, K, V> {
    /// Store `value` under `key`, and give back what was there.
    pub(crate) fn insert<'k, 'v>(
        &mut self,
        key: impl Borrow<K::SelfType<'k>>,
        value: impl Borrow<V::SelfType<'v>>,
    ) -> Result<Option<AccessGuard<'_, V>>, StorageError> {
        self.table.insert(key, value)
    }

    /// Remove `key`, and give back what was there.
    pub(crate) fn remove<'k>(
        &mut self,
        key: impl Borrow<K::SelfType<'k>>,
    ) -> Result<Option<AccessGuard<'_, V>>, StorageError> {
        self.table.remove(key)
    }

    pub(crate) fn lower_bound_mut<'k>(
        &mut self,
        bound: Bound<impl Borrow<K::SelfType<'k>>>,
    ) -> Result<Cursor<'_, K, V>, StorageError> {
        Ok(Cursor { cursor: self.table.lower_bound_mut(bound)? })
    }

    pub(crate) fn upper_bound_mut<'k>(
        &mut self,
        bound: Bound<impl Borrow<K::SelfType<'k>>>,
    ) -> Result<Cursor<'_, K, V>, StorageError> {
        Ok(Cursor { cursor: self.table.upper_bound_mut(bound)? })
    }

    #[cfg(test)]
    pub(crate) fn retain<F: for<'f> FnMut(K::SelfType<'f>, V::SelfType<'f>) -> bool>(
        &mut self,
        keep: F,
    ) -> Result<(), StorageError> {
        self.table.retain(keep)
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
}

impl<K: Key + 'static, V: Value + 'static> Cursor<'_, K, V> {
    /// Store a row before the cursor. A key that does not belong there is refused, and nothing is stored.
    pub(crate) fn insert_before<'k, 'v>(
        &mut self,
        key: impl Borrow<K::SelfType<'k>>,
        value: impl Borrow<V::SelfType<'v>>,
    ) -> Result<(), redb::CursorError> {
        self.cursor.insert_before(key, value)
    }

    pub(crate) fn close(self) -> Result<(), StorageError> {
        self.cursor.close()
    }
}
