//! The smallest store that uses the log as the engine has to: its database file is one sector
//! with the run, the last commit it holds, and a digest of every commit up to that one.

use std::sync::Arc;

use xxhash_rust::xxh3::xxh3_64;

use super::super::*;
use super::disk::{Disk, Image};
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

const DB: &str = "db";

struct Db {
    run: RunId,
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
        run: RunId(bytes[..16].try_into().unwrap()),
        applied: at(16),
        state: at(24),
    })
}

fn write_db(db: &dyn file::WalFile, run: &RunId, applied: u64, state: u64) {
    db.write(&[&run.0[..], &applied.to_le_bytes(), &state.to_le_bytes()].concat(), 0).unwrap();
    db.sync().unwrap();
}

impl Store {
    /// Open as after a crash: recover, commit what the log held, prepare a new run, commit it,
    /// and only then let the old one go.
    pub(super) fn open(disk: &Disk, shape: Shape) -> Result<Self, WalError> {
        Self::open_on(disk, shape, false)
    }

    /// `lying`: the disk does not do the syncs of the new run's segments.
    pub(super) fn open_on(disk: &Disk, shape: Shape, lying: bool) -> Result<Self, WalError> {
        let db = disk.open(DB, WriteMode::Synced).unwrap();
        let mut history = vec![0];
        let (mut applied, mut state) = (0, 0);
        let found = read_db(&disk.now());
        if let Some(found) = &found {
            (applied, state) = (found.applied, found.state);
            history = vec![0; applied as usize + 1];
            history[applied as usize] = state;
            let health = health();
            let recovered = recover(disk, &health, &STORE, &found.run, applied)?;
            for frame in recovered.frames() {
                let frame = frame?;
                assert_eq!(frame.lsn, applied + 1);
                (applied, state) = (frame.lsn, after(state, &frame.payload));
                history.push(state);
            }
            write_db(&*db, &found.run, applied, state);
        }
        disk.lie(lying);
        let current = found.map(|f| f.run);
        let prepared =
            prepare(Arc::new(disk.clone()), health(), shape, STORE, current.as_ref(), applied)?;
        let run = *prepared.run();
        write_db(&*db, &run, applied, state);
        let log = prepared.committed()?;
        disk.lie(false);
        // From here on its readers see what was recovered.
        disk.acknowledge(applied);
        Ok(Self { disk: disk.clone(), log, run, history, db })
    }

    /// Commit a frame, or a barrier if the log is full, as the engine has to.
    pub(super) fn commit(&mut self, payload: &[u8]) {
        match self.log.append(1, payload) {
            Ok(lsn) => {
                assert_eq!(lsn, self.history.len() as u64);
                self.history.push(after(*self.history.last().unwrap(), payload));
                self.disk.acknowledge(lsn);
            }
            Err(WalError::Full) => self.barrier(payload),
            Err(e) => panic!("{e}"),
        }
    }

    pub(super) fn barrier(&mut self, payload: &[u8]) {
        let lsn = self.log.next_lsn();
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
/// images there were.
pub(super) fn cut_everywhere(store: &Store, shape: Shape, from: usize) -> (usize, Option<String>) {
    let mut images = 0;
    for cut in from..store.disk.cuts() {
        let acknowledged = store.disk.acknowledged(cut);
        for image in store.disk.images(cut, 7, cut as u64 * 2_654_435_761) {
            images += 1;
            if let Err(e) = judge(&image, shape, acknowledged, &store.history) {
                return (images, Some(format!("cut {cut}, image {images}: {e}")));
            }
        }
    }
    (images, None)
}
