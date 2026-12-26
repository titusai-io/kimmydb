//! The number of every table in a payload, and the raw bytes of its rows.
//!
//! A table's number, its name in the store, and its key and value types are part of the payload format, for as long as
//! payloads written before can be read: a payload has the number and the bytes of a row, and replay reads them as the
//! types of the table that has the name. None of the three changes for a number that is given, and a number is never
//! given to another table: a table of another shape is a new table with a new number. A table of the store
//! that has none is found by `every_table_of_the_store_has_a_number`; a transaction that writes to one is a barrier.

#[cfg(any(test, feature = "test-hooks"))]
use redb::TableDefinition;
use redb::{TableHandle as _, Value};

use super::{Table, Txn};
use crate::error::Result;
use crate::tables;

pub(crate) const DOCS: u8 = 4;
pub(crate) const OPLOG: u8 = 12;
pub(crate) const OPLOG_ARRIVAL: u8 = 13;
pub(crate) const OPLOG_ARRIVAL_SEQ: u8 = 14;

macro_rules! numbered {
    ($($number:literal $table:ident),* $(,)?) => {
        /// Every table with its number.
        pub(crate) const TABLES: &[(u8, &str)] = &[$(($number, stringify!($table))),*];

        /// The number of the table that the store calls `name`.
        pub(crate) fn number_of(name: &str) -> Option<u8> {
            static BY_NAME: std::sync::OnceLock<std::collections::HashMap<String, u8>> =
                std::sync::OnceLock::new();
            BY_NAME
                .get_or_init(|| [$((tables::$table.name().to_string(), $number)),*].into())
                .get(name)
                .copied()
        }

        /// What the store calls table `number`.
        pub(crate) fn name_of(number: u8) -> Option<String> {
            match number {
                $($number => Some(tables::$table.name().to_string()),)*
                _ => None,
            }
        }

        /// Table `number`, open to be written by the bytes of its rows, or `None` if no table has that number.
        pub(crate) fn open(txn: &Txn, number: u8) -> Result<Option<Box<dyn Rows + '_>>> {
            Ok(match number {
                $($number => Some(Box::new(txn.open_table(tables::$table)?)),)*
                _ => None,
            })
        }

        /// Call `visit` with the definition of every numbered table.
        #[cfg(any(test, feature = "test-hooks"))]
        pub(crate) fn for_each(visit: &mut impl Visit) -> Result<()> {
            $(visit.table($number, tables::$table)?;)*
            Ok(())
        }
    };
}

numbered! {
    1 META,
    2 DATABASES,
    3 COLLECTIONS,
    4 DOCS,
    5 MISSING_THROUGH,
    6 LOSS_PENDING,
    7 LIVE_COUNTS,
    8 LIVE_COUNTS_THROUGH,
    9 LIVE_DIGESTS,
    10 LIVE_DIGESTS_THROUGH,
    11 INDEX_ENTRIES,
    12 OPLOG,
    13 OPLOG_ARRIVAL,
    14 OPLOG_ARRIVAL_SEQ,
    15 DROP_FACTS,
    16 ENDED_MARKS,
    17 REGISTER_DROPS,
    18 INDEXES_DROPPED,
    19 OPLOG_VERSIONS,
    20 OPLOG_WITNESSED,
    21 OPLOG_FIGURE,
    22 VECTOR_REMOVALS,
    23 OPLOG_HELD,
    24 OPLOG_UNAPPLIED,
    25 UNIQUE_VIOLATIONS,
    26 VECTOR_VERIFIED,
    27 SNAPSHOT_PROGRESS,
    28 SNAPSHOT_CARRY_STAGE,
    29 EPOCH_NEWEST,
    30 OPLOG_COLLECTED,
    31 REGISTER,
    32 REGISTER_INFO,
    33 REGISTER_STAGES,
    34 REGISTER_POST,
    35 REGISTER_NAMES,
    36 COLLECTION_BASE_OPTIONS,
    37 REGISTER_VISIBLE,
    38 OUT_LOSS_RECORDS,
    39 OUT_LOSS_PENDING,
    40 OUT_LATE_FROM,
    41 OUT_RETAINED_VERSIONS,
    42 PURGE_NOT_BEFORE,
    43 VECTOR_CLEANUP_DUE,
    44 VECTOR_ASIDE,
    45 VECTOR_ASIDE_DOCS,
    46 REGISTER_REPAIR_RECORDS,
}

/// What [`for_each`] calls for each table.
#[cfg(any(test, feature = "test-hooks"))]
pub(crate) trait Visit {
    fn table<K: Stored + redb::Key + 'static, V: Stored + 'static>(
        &mut self,
        number: u8,
        table: TableDefinition<K, V>,
    ) -> Result<()>;
}

/// A table written by the bytes of its keys and values. Bytes that are no key or no value of the table write nothing
/// and answer `false`.
pub(crate) trait Rows {
    fn put(&mut self, key: &[u8], value: &[u8]) -> Result<bool>;
    fn delete(&mut self, key: &[u8]) -> Result<bool>;
}

impl<K: Stored + redb::Key + 'static, V: Stored + 'static> Rows for Table<'_, K, V> {
    fn put(&mut self, key: &[u8], value: &[u8]) -> Result<bool> {
        let (Some(key), Some(value)) = (K::read(key), V::read(value)) else { return Ok(false) };
        self.insert(key, value)?;
        Ok(true)
    }

    fn delete(&mut self, key: &[u8]) -> Result<bool> {
        let Some(key) = K::read(key) else { return Ok(false) };
        self.remove(key)?;
        Ok(true)
    }
}

/// A key or value type of the store, read from bytes that may be anything. redb's own `from_bytes` panics on bytes
/// it did not write.
pub(crate) trait Stored: Value {
    fn read(bytes: &[u8]) -> Option<Self::SelfType<'_>>;
}

impl Stored for &'static [u8] {
    fn read(bytes: &[u8]) -> Option<&[u8]> {
        Some(bytes)
    }
}

impl Stored for &'static str {
    fn read(bytes: &[u8]) -> Option<&str> {
        std::str::from_utf8(bytes).ok()
    }
}

impl Stored for u64 {
    fn read(bytes: &[u8]) -> Option<u64> {
        Some(u64::from_le_bytes(bytes.try_into().ok()?))
    }
}

impl Stored for () {
    fn read(bytes: &[u8]) -> Option<()> {
        bytes.is_empty().then_some(())
    }
}

impl Stored for (u64, u32) {
    fn read(bytes: &[u8]) -> Option<(u64, u32)> {
        let (first, second) = bytes.split_at_checked(8)?;
        Some((u64::read(first)?, u32::from_le_bytes(second.try_into().ok()?)))
    }
}

impl Stored for (u64, &'static [u8]) {
    fn read(bytes: &[u8]) -> Option<(u64, &[u8])> {
        let (first, second) = bytes.split_at_checked(8)?;
        Some((u64::read(first)?, second))
    }
}

impl Stored for (&'static str, &'static str) {
    fn read(bytes: &[u8]) -> Option<(&str, &str)> {
        let (len, rest) = length(bytes)?;
        let (first, second) = rest.split_at_checked(len)?;
        Some((<&str>::read(first)?, <&str>::read(second)?))
    }
}

impl Stored for (u64, &'static [u8], &'static [u8]) {
    fn read(bytes: &[u8]) -> Option<(u64, &[u8], &[u8])> {
        let (len, rest) = length(bytes)?;
        let (first, rest) = rest.split_at_checked(8)?;
        let (second, third) = rest.split_at_checked(len)?;
        Some((u64::read(first)?, second, third))
    }
}

impl Stored for (u64, u32, &'static [u8], &'static [u8]) {
    fn read(bytes: &[u8]) -> Option<(u64, u32, &[u8], &[u8])> {
        let (len, rest) = length(bytes)?;
        let (fixed, rest) = rest.split_at_checked(12)?;
        let (first, second) = <(u64, u32)>::read(fixed)?;
        let (third, fourth) = rest.split_at_checked(len)?;
        Some((first, second, third, fourth))
    }
}

/// The length that redb writes in front of a tuple for each part but the last whose width is not fixed: one byte, or
/// 254 and two bytes, or 255 and four.
fn length(bytes: &[u8]) -> Option<(usize, &[u8])> {
    let (first, rest) = bytes.split_first()?;
    match first {
        0..=253 => Some((usize::from(*first), rest)),
        254 => {
            let (len, rest) = rest.split_first_chunk::<2>()?;
            Some((usize::from(u16::from_le_bytes(*len)), rest))
        }
        255 => {
            let (len, rest) = rest.split_first_chunk::<4>()?;
            Some((usize::try_from(u32::from_le_bytes(*len)).ok()?, rest))
        }
    }
}
