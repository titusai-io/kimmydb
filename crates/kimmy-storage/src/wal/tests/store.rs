//! The smallest store that uses the log as the engine has to: its database file is one sector
//! with the run whose log it needs, or none; the last commit it holds; and a digest of every commit
//! up to that one.

use std::sync::Arc;

use xxhash_rust::xxh3::xxh3_64;

use super::super::*;
use super::disk::{DB, Disk, Image};
use super::{STORE, health};

/// The digest of the store after each commit, by number: what a store that lost nothing and
/// made nothing up holds.
pub(super) type History = Vec<u64>;

fn after(state: u64, payload: &[u8]) -> u64 {
    xxh3_64(&[&state.to_le_bytes(), payload].concat())
}

pub(super) struct Store {
    pub(super) disk: Disk,
    pub(super) log: Log,
    pub(super) run: RunId,
    pub(super) history: History,
    db: Box<dyn file::WalFile>,
}

/// A rule of the start that a test breaks to see that it is needed.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Broken {
    Nothing,
    /// The syncs of the new run's segments are not done.
    SegmentsNotSynced,
    /// The database file is believed as it is found, though a killed process may have written it.
    StoreNotSynced,
    /// The commit that names the new run is not durable when the log is used.
    RunNotSynced,
}

/// In place of a run: every commit is in the database file.
const NO_LOG: RunId = RunId([0; 16]);

struct Db {
    run: Option<RunId>,
    applied: u64,
    state: u64,
}

/// The last commit that the database file of an image holds.
pub(super) fn applied(image: &Image) -> u64 {
    read_db(image).map_or(0, |db| db.applied)
}

fn read_db(image: &Image) -> Option<Db> {
    let bytes = image.get(DB)?;
    let at = |i: usize| u64::from_le_bytes(bytes[i..i + 8].try_into().unwrap());
    (bytes.len() == 32).then(|| Db {
        run: Some(RunId(bytes[..16].try_into().unwrap())).filter(|run| *run != NO_LOG),
        applied: at(16),
        state: at(24),
    })
}

fn db_bytes(run: &RunId, applied: u64, state: u64) -> Vec<u8> {
    [&run.0[..], &applied.to_le_bytes(), &state.to_le_bytes()].concat()
}

fn write_db(db: &dyn file::WalFile, run: &RunId, applied: u64, state: u64) {
    db.write(&db_bytes(run, applied, state), 0).unwrap();
    db.sync().unwrap();
}

/// Say in the database file that no log is needed.
pub(super) fn mark(disk: &Disk) {
    let found = read_db(&disk.now()).unwrap();
    let db = disk.open(DB, WriteMode::Synced).unwrap();
    write_db(&*db, &NO_LOG, found.applied, found.state);
}

impl Store {
    /// Open as after a crash, in the order that `wal`'s documentation gives.
    pub(super) fn open(disk: &Disk, shape: Shape) -> Result<Self, WalError> {
        Self::open_broken(disk, shape, Broken::Nothing)
    }

    pub(super) fn open_broken(disk: &Disk, shape: Shape, broken: Broken) -> Result<Self, WalError> {
        let db = disk.open(DB, WriteMode::Synced).unwrap();
        if broken != Broken::StoreNotSynced {
            db.sync().unwrap();
        }
        let mut history = vec![0];
        let (mut applied, mut state) = (0, 0);
        let mut run = None;
        if let Some(found) = read_db(&disk.now()) {
            (run, applied, state) = (found.run, found.applied, found.state);
            history = vec![0; applied as usize + 1];
            history[applied as usize] = state;
        }
        let health = health();
        let base = match run {
            None => NoLogNeeded::marked(applied),
            Some(run) => {
                let recovered = recover(disk, &health, &STORE, &run, applied)?;
                for frame in recovered.frames() {
                    let frame = frame?;
                    assert_eq!(frame.lsn, applied + 1);
                    (applied, state) = (frame.lsn, after(state, &frame.payload));
                    history.push(state);
                }
                write_db(&*db, &NO_LOG, applied, state);
                recovered.applied()
            }
        };
        disk.lie(broken == Broken::SegmentsNotSynced);
        let prepared = prepare(Arc::new(disk.clone()), super::health(), shape, STORE, base)?;
        let run = *prepared.run();
        if broken == Broken::RunNotSynced {
            db.write(&db_bytes(&run, applied, state), 0).unwrap();
        } else {
            write_db(&*db, &run, applied, state);
        }
        let log = prepared.committed();
        disk.lie(false);
        // From here on its readers see what was recovered.
        disk.acknowledge(applied);
        Ok(Self { disk: disk.clone(), log, run, history, db })
    }

    /// The number of the next commit, by the store's own count.
    fn next(&self) -> u64 {
        self.history.len() as u64
    }

    /// Commit a frame, or a barrier if the log is full, as the engine has to.
    pub(super) fn commit(&mut self, payload: &[u8]) {
        let lsn = self.next();
        match self.log.append(lsn, 1, payload) {
            Ok(()) => {
                self.history.push(after(*self.history.last().unwrap(), payload));
                self.disk.acknowledge(lsn);
            }
            Err(WalError::Full) => self.barrier(payload),
            Err(e) => panic!("{e}"),
        }
    }

    pub(super) fn barrier(&mut self, payload: &[u8]) {
        let lsn = self.next();
        self.history.push(after(*self.history.last().unwrap(), payload));
        write_db(&*self.db, &self.run, lsn, self.history[lsn as usize]);
        self.log.barrier(lsn).unwrap();
        self.disk.acknowledge(lsn);
    }

    pub(super) fn checkpoint(&mut self) {
        let last = self.history.len() as u64 - 1;
        write_db(&*self.db, &self.run, last, self.history[last as usize]);
        self.log.release(last);
    }

    /// The last checkpoint of a clean stop.
    pub(super) fn stop(&mut self) {
        let last = self.next() - 1;
        write_db(&*self.db, &NO_LOG, last, self.history[last as usize]);
    }
}

/// Open the store an image holds, and what is wrong with it: a refusal, an acknowledged commit
/// that is gone, or a state that no number of commits leads to.
pub(super) fn judge(
    image: &Image,
    shape: Shape,
    acknowledged: u64,
    history: &History,
) -> Result<Store, String> {
    let disk = Disk::holding(image);
    let store = Store::open(&disk, shape).map_err(|e| format!("refused: {e}"))?;
    let last = store.history.len() - 1;
    if (last as u64) < acknowledged {
        return Err(format!("commit {acknowledged} was acknowledged and the store ends at {last}"));
    }
    if history.get(last) != store.history.last() {
        return Err(format!("the store at commit {last} is not what it was"));
    }
    Ok(store)
}

/// Cut the power at every point from `from` on, and give the first thing found wrong and how many
/// images there were. `images` gives the images of a cut.
pub(super) fn cut_everywhere(
    store: &Store,
    shape: Shape,
    from: usize,
    images: &dyn Fn(&Disk, usize) -> Vec<Image>,
) -> (usize, Option<String>) {
    let mut seen = 0;
    for cut in from..store.disk.cuts() {
        let acknowledged = store.disk.acknowledged(cut);
        for image in images(&store.disk, cut) {
            seen += 1;
            if let Err(e) = judge(&image, shape, acknowledged, &store.history) {
                return (seen, Some(format!("cut {cut}, image {seen}: {e}")));
            }
        }
    }
    (seen, None)
}
