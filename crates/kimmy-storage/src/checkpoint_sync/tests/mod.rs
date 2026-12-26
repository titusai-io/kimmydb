//! The tests' store: redb over the metered backend, as the engine opens it, on a disk that keeps a
//! journal ([`disk`]).

// Each is marked, though this module is: the guards that read the sources look at the line above.
#[cfg(test)]
mod disk;
#[cfg(test)]
mod error_tests;
#[cfg(test)]
mod held_tests;
#[cfg(test)]
mod power_tests;
#[cfg(test)]
mod real_tests;
#[cfg(test)]
mod sequence_tests;

use std::collections::{BTreeMap, VecDeque};
use std::sync::Arc;

use redb::{Database, Durability, ReadableDatabase as _, ReadableTable as _, TableDefinition};

use self::disk::SimDisk;
use super::{Checkpoint, Limits, OrderedFile};
use crate::health::StorageHealth;
use crate::hold_meter::MeteredBackend;

/// The rule that a control breaks, to show that the tests notice.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Broken {
    /// What comes after a checkpoint's sync does not wait for it.
    Unordered,
    /// A checkpoint is reported durable when its sync begins.
    SignalsEarly,
    /// A read looks only into the file.
    ReadsMissWhatIsHeld,
}

impl OrderedFile {
    pub(super) fn is_broken(&self, how: Broken) -> bool {
        *self.broken.lock() == Some(how)
    }
}

#[derive(Clone, Debug)]
struct Rng(u64);

impl Rng {
    fn below(&mut self, n: u64) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        (z ^ (z >> 31)) % n
    }
}

const ROWS: TableDefinition<u64, &[u8]> = TableDefinition::new("rows");
/// The number of the last commit, at 0.
const LAST: TableDefinition<u64, u64> = TableDefinition::new("last");

/// Small enough that a checkpoint passes it now and then.
const SMALL: Limits = Limits { held: 256 << 10, pace: 16 << 10 };

/// A seed whose store has the larger cache, and so writes no page before its commit.
const LARGE_CACHE: u64 = 1;

type Failed = Box<dyn std::error::Error>;

/// redb on `disk`, and the file under it.
fn open(
    disk: &SimDisk,
    limits: Limits,
    cache: usize,
) -> Result<(Database, Arc<OrderedFile>), redb::DatabaseError> {
    let health = Arc::new(StorageHealth::default());
    let file = OrderedFile::new(disk.clone(), Arc::clone(&health), limits);
    let backend = metered(Arc::clone(&file), health, Default::default());
    let db = Database::builder().set_cache_size(cache).create_with_backend(backend)?;
    Ok((db, file))
}

fn metered(
    file: Arc<OrderedFile>,
    health: Arc<StorageHealth>,
    kept: std::sync::Weak<crate::flushed_reads::Kept>,
) -> MeteredBackend {
    // The store's lock needs a real file, and nothing here is about the lock.
    let lock = tempfile::tempfile().unwrap();
    let locked = redb::backends::FileBackend::new(lock.try_clone().unwrap());
    let lock = crate::store_lock::StoreLock::take(&lock, &locked).unwrap();
    MeteredBackend::new(file, lock, health, kept)
}

/// A row's value: its length and content follow from `seed`.
fn value(seed: u64) -> Vec<u8> {
    let mut value = vec![seed as u8; 8 + (seed % 5_000) as usize];
    value[..8].copy_from_slice(&seed.to_be_bytes());
    value
}

fn row_hash(key: u64, seed: u64) -> u64 {
    Rng(key.rotate_left(32) ^ seed).below(u64::MAX)
}

/// What a database holds: its last commit, and a hash of its rows. Every value is checked to be
/// one that was written.
fn contents(db: &Database) -> Result<(u64, u64), Failed> {
    let read = db.begin_read()?;
    let last = match read.open_table(LAST) {
        Ok(table) => table.get(0)?.map_or(0, |n| n.value()),
        Err(redb::TableError::TableDoesNotExist(_)) => return Ok((0, 0)),
        Err(e) => return Err(e.into()),
    };
    let mut hash = 0u64;
    for row in read.open_table(ROWS)?.iter()? {
        let (key, found) = row?;
        let (key, found) = (key.value(), found.value());
        let seed = u64::from_be_bytes(found.get(..8).ok_or("a short value")?.try_into()?);
        if found != value(seed) {
            return Err(format!("row {key} of commit {last} is damaged").into());
        }
        hash = hash.wrapping_add(row_hash(key, seed));
    }
    Ok((last, hash))
}

/// How a transaction ends.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum End {
    NoFlush,
    Checkpoint,
    Barrier,
    Abort,
}

/// A store that takes random transactions, and what it must hold after each commit.
struct Store {
    disk: SimDisk,
    file: Arc<OrderedFile>,
    db: Option<Database>,
    rows: BTreeMap<u64, u64>,
    /// The hash of the rows after each commit, from none on.
    states: Vec<u64>,
    /// The hash after the commit that was tried last, whatever came of it.
    tried: u64,
    waiting: VecDeque<Checkpoint<u64>>,
    rng: Rng,
    checkpoints: usize,
    refused: usize,
    /// Whether some transactions are large, so that the file grows and shrinks.
    bulk: bool,
}

impl Store {
    fn new(disk: SimDisk, seed: u64, broken: Option<Broken>) -> Result<Self, Failed> {
        Self::resume(disk, seed, broken, vec![0], BTreeMap::new())
    }

    fn resume(
        disk: SimDisk,
        seed: u64,
        broken: Option<Broken>,
        states: Vec<u64>,
        rows: BTreeMap<u64, u64>,
    ) -> Result<Self, Failed> {
        let mut rng = Rng(seed);
        // The smaller one makes redb write pages before their commit.
        let cache = [128 << 10, 8 << 20][rng.below(2) as usize];
        let (db, file) = open(&disk, SMALL, cache)?;
        *file.broken.lock() = broken;
        let waiting = VecDeque::new();
        Ok(Self {
            disk,
            file,
            db: Some(db),
            rows,
            states,
            tried: 0,
            waiting,
            rng,
            checkpoints: 0,
            refused: 0,
            bulk: true,
        })
    }

    /// Open what a kill left, whose commits are a prefix of `of`'s.
    fn after_a_kill(of: &Self, disk: SimDisk, seed: u64) -> Result<Self, Failed> {
        let mut store = Self::resume(disk, seed, None, of.states.clone(), BTreeMap::new())?;
        let db = store.db.as_ref().unwrap();
        let (last, hash) = contents(db)?;
        if store.states.get(last as usize) != Some(&hash) {
            return Err(format!("not the state after commit {last}").into());
        }
        store.states.truncate(last as usize + 1);
        if last > 0 {
            for row in db.begin_read()?.open_table(ROWS)?.iter()? {
                let (key, value) = row?;
                let seed = u64::from_be_bytes(value.value()[..8].try_into()?);
                store.rows.insert(key.value(), seed);
            }
        }
        Ok(store)
    }

    /// Make a file with much free space, and only small transactions from now on: what is done on a
    /// disk that is stuck may neither grow the file nor pass the limit.
    fn only_small_transactions(&mut self) -> Result<(), Failed> {
        self.bulk = false;
        self.puts_and_removes(300, 0, End::Barrier)?;
        self.puts_and_removes(0, 600, End::Barrier)?;
        self.transaction(End::Barrier)
    }

    /// A random transaction: now and then a large one, by which the file grows or shrinks.
    fn transaction(&mut self, end: End) -> Result<(), Failed> {
        let (puts, removes) = match self.rng.below(12) {
            _ if !self.bulk => (3, 3),
            0 => (150, 0),
            1 | 2 => (0, 250),
            _ => (self.rng.below(8), self.rng.below(4)),
        };
        self.puts_and_removes(puts, removes, end)
    }

    fn puts_and_removes(&mut self, puts: u64, removes: u64, end: End) -> Result<(), Failed> {
        let commit = self.states.len() as u64;
        let mut rows = self.rows.clone();
        let mut hash = *self.states.last().unwrap();
        let mut txn = self.db.as_ref().unwrap().begin_write()?;
        {
            let mut table = txn.open_table(ROWS)?;
            for _ in 0..puts {
                self.disk.step();
                let (key, seed) = (self.rng.below(600), self.rng.below(u64::MAX));
                table.insert(key, value(seed).as_slice())?;
                hash = hash.wrapping_add(row_hash(key, seed));
                if let Some(old) = rows.insert(key, seed) {
                    hash = hash.wrapping_sub(row_hash(key, old));
                }
            }
            for _ in 0..removes {
                self.disk.step();
                let Some((&key, &seed)) = rows.range(self.rng.below(600)..).next() else {
                    continue;
                };
                let old = table.remove(key)?.map(|old| old.value() == value(seed));
                if old != Some(true) {
                    return Err(format!("row {key} is not what was put there").into());
                }
                hash = hash.wrapping_sub(row_hash(key, seed));
                rows.remove(&key);
            }
            txn.open_table(LAST)?.insert(0, commit)?;
        }
        self.tried = hash;
        match end {
            End::Abort => {
                txn.abort()?;
                return Ok(());
            }
            End::NoFlush => {
                txn.set_durability(Durability::None)?;
                txn.commit()?;
            }
            End::Barrier => {
                txn.commit()?;
                self.disk.reported_durable(commit);
            }
            // As the engine does: where there can be no checkpoint, the log grows.
            End::Checkpoint => match self.file.next_checkpoint() {
                Some(slot) => {
                    self.waiting.push_back(slot.commit(txn, commit)?);
                    self.checkpoints += 1;
                }
                None => {
                    txn.set_durability(Durability::None)?;
                    txn.commit()?;
                    self.refused += 1;
                }
            },
        }
        self.rows = rows;
        self.states.push(hash);
        Ok(())
    }

    /// Transactions of every kind. Some checkpoints are waited for at once, and most later.
    fn run(&mut self, transactions: usize) -> Result<(), Failed> {
        for _ in 0..transactions {
            let end = match self.rng.below(20) {
                0..=9 => End::NoFlush,
                10..=16 => End::Checkpoint,
                17 | 18 => End::Barrier,
                _ => End::Abort,
            };
            self.transaction(end)?;
            if self.rng.below(4) == 0 {
                self.wait_for_one()?;
            }
            if self.rng.below(8) == 0 {
                self.check()?;
            }
        }
        Ok(())
    }

    /// Wait for the oldest checkpoint nobody has waited for, if there is one.
    fn wait_for_one(&mut self) -> Result<bool, Failed> {
        let Some(checkpoint) = self.waiting.pop_front() else { return Ok(false) };
        let covers = checkpoint.wait().map_err(|f| f.error)?;
        self.disk.reported_durable(covers);
        Ok(true)
    }

    /// The store holds what was committed last.
    fn check(&self) -> Result<(), Failed> {
        let found = contents(self.db.as_ref().unwrap())?;
        let expected = (self.states.len() as u64 - 1, *self.states.last().unwrap());
        if found != expected {
            return Err(format!("the store holds {found:?}, not {expected:?}").into());
        }
        Ok(())
    }

    fn close(&mut self) {
        drop(self.db.take());
    }
}

/// A test that fails while its disk is stuck fails, and does not wait in the close for ever.
impl Drop for Store {
    fn drop(&mut self) {
        if std::thread::panicking() {
            self.disk.stick(false);
        }
    }
}

/// `f`, with a panic of redb's as an error: that is how it answers some damage.
fn caught<T>(f: impl FnOnce() -> Result<T, Failed>) -> Result<T, Failed> {
    std::panic::catch_unwind(std::panic::AssertUnwindSafe(f)).unwrap_or_else(|panic| {
        let said = panic.downcast_ref::<String>().cloned();
        Err(said.unwrap_or_else(|| "a panic".to_string()).into())
    })
}
