//! A disk that journals what is asked of it and gives the images a power cut could leave.
//!
//! What a cut keeps: a write before a sync of its file that returned, a direct write that
//! returned, a change of a name before a sync of the directory that returned, and the log's
//! directory itself before a sync of the one it is in. Of everything else any part, in any
//! order, each write as any set of its sectors.

use std::collections::{BTreeMap, BTreeSet};
use std::io;
use std::sync::Arc;

use parking_lot::Mutex;

use super::super::BLOCK;
use super::super::WriteMode;
use super::super::file::{WalDir, WalFile};

const SECTOR: usize = 512;

/// The file of the store that uses the log. It is not in the log's directory.
pub(crate) const DB: &str = "db";

/// The files of a disk after a power cut.
pub(crate) type Image = BTreeMap<String, Vec<u8>>;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Call {
    Allocate,
    Write,
    Sync,
    DirectOpen,
    DirectWrite,
}

#[derive(Clone, Debug)]
enum Op {
    Write {
        file: usize,
        offset: usize,
        data: Arc<[u8]>,
        direct: bool,
    },
    SetLen {
        file: usize,
        len: usize,
    },
    Sync {
        file: usize,
    },
    Create {
        name: String,
        file: usize,
    },
    Remove {
        name: String,
    },
    SyncDir,
    MakeDir,
    SyncParent,
    /// The caller was told that this commit is durable, or could read it.
    Acknowledged(u64),
}

/// The files by number, their names, and whether the log's directory is there.
#[derive(Clone, Default)]
struct Held {
    files: Vec<Vec<u8>>,
    names: BTreeMap<String, usize>,
    made: bool,
}

#[derive(Default)]
struct Inner {
    /// The disk as it was before the journal begins, and as it is with the power on.
    before: Held,
    now: Held,
    journal: Vec<Op>,
    fail: Option<(Call, usize, i32)>,
    calls: Vec<Call>,
    /// A block of a file that cannot be read.
    bad: Option<(usize, usize)>,
    /// A disk that says a sync of the log's files or directory is done and does nothing.
    lies: bool,
    /// What the system says is free, if it says it.
    free: Option<u64>,
}

impl Inner {
    fn call(&mut self, call: Call) -> io::Result<()> {
        self.calls.push(call);
        if let Some((failing, left, errno)) = &mut self.fail
            && *failing == call
        {
            if *left == 0 {
                return Err(io::Error::from_raw_os_error(*errno));
            }
            *left -= 1;
        }
        Ok(())
    }

    fn write(&mut self, file: usize, offset: usize, data: &[u8], direct: bool) {
        put(&mut self.now.files[file], offset, data);
        self.journal.push(Op::Write { file, offset, data: data.into(), direct });
    }

    fn found(&self, name: &str) -> io::Result<usize> {
        self.now.names.get(name).copied().ok_or_else(|| io::ErrorKind::NotFound.into())
    }
}

fn put(file: &mut Vec<u8>, offset: usize, data: &[u8]) {
    if file.len() < offset + data.len() {
        file.resize(offset + data.len(), 0);
    }
    file[offset..offset + data.len()].copy_from_slice(data);
}

#[derive(Clone, Default)]
pub(crate) struct Disk(Arc<Mutex<Inner>>);

impl std::fmt::Debug for Disk {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Disk")
    }
}

impl Disk {
    pub(crate) fn holding(image: &Image) -> Self {
        let held = Held {
            files: image.values().cloned().collect(),
            names: image.keys().cloned().zip(0..).collect(),
            made: image.keys().any(|name| name != DB),
        };
        Self(Arc::new(Mutex::new(Inner { before: held.clone(), now: held, ..Inner::default() })))
    }

    /// What is on it with the power on.
    pub(crate) fn now(&self) -> Image {
        let inner = self.0.lock();
        inner.now.names.iter().map(|(n, f)| (n.clone(), inner.now.files[*f].clone())).collect()
    }

    /// The disk as the next process finds it if this one was killed after `cut` calls: all that
    /// was written can be read, and what was not synced can still be lost to a power cut.
    pub(crate) fn killed(&self, cut: usize) -> Self {
        let inner = self.0.lock();
        // The call that `at_cut` counts as begun was not made here.
        let (journal, open, before) = at_cut(&inner, cut);
        let journal: Vec<Op> =
            open.iter().filter(|i| **i < cut).map(|i| journal[*i].clone()).collect();
        let all: Vec<usize> = (0..journal.len()).collect();
        let now = play(before.clone(), &journal, &all, &|_, _| true);
        Self(Arc::new(Mutex::new(Inner { before, now, journal, ..Inner::default() })))
    }

    /// Change a file behind the log's back.
    pub(crate) fn edit(&self, name: &str, edit: impl FnOnce(&mut Vec<u8>)) {
        let mut inner = self.0.lock();
        let file = inner.found(name).unwrap();
        edit(&mut inner.now.files[file]);
    }

    /// The call after `skip` others of its kind, and every one after it, fails.
    pub(crate) fn fail(&self, call: Call, skip: usize, errno: i32) {
        self.0.lock().fail = Some((call, skip, errno));
    }

    pub(crate) fn heal(&self) {
        self.0.lock().fail = None;
    }

    /// Every read of this block of a file fails.
    pub(crate) fn wear_out(&self, name: &str, block: usize) {
        let mut inner = self.0.lock();
        inner.bad = Some((inner.found(name).unwrap(), block));
    }

    pub(crate) fn has_free(&self, bytes: Option<u64>) {
        self.0.lock().free = bytes;
    }

    pub(crate) fn lie(&self, lies: bool) {
        self.0.lock().lies = lies;
    }

    pub(crate) fn calls(&self) -> Vec<Call> {
        self.0.lock().calls.clone()
    }

    pub(crate) fn acknowledge(&self, lsn: u64) {
        self.0.lock().journal.push(Op::Acknowledged(lsn));
    }

    /// The file of the store, there from the first call for it on. Its name is as durable as the store: a test that cuts the
    /// power before the store was first synced sees a store that was never there.
    fn store(inner: &mut Inner) -> usize {
        if let Ok(file) = inner.found(DB) {
            return file;
        }
        let file = inner.now.files.len();
        inner.now.files.push(Vec::new());
        inner.now.names.insert(DB.to_string(), file);
        inner.journal.push(Op::Create { name: DB.to_string(), file });
        file
    }

    pub(crate) fn write_the_store(&self, offset: u64, data: &[u8]) {
        let mut inner = self.0.lock();
        let file = Self::store(&mut inner);
        inner.write(file, offset as usize, data, false);
    }

    pub(crate) fn set_len_of_the_store(&self, len: u64) {
        let mut inner = self.0.lock();
        let file = Self::store(&mut inner);
        inner.now.files[file].resize(len as usize, 0);
        inner.journal.push(Op::SetLen { file, len: len as usize });
    }

    pub(crate) fn sync_the_store(&self) {
        let mut inner = self.0.lock();
        let file = Self::store(&mut inner);
        inner.journal.push(Op::Sync { file });
    }

    /// How many points there are to cut the power at.
    pub(crate) fn cuts(&self) -> usize {
        self.0.lock().journal.len() + 1
    }

    /// The last commit that was acknowledged before the cut.
    pub(crate) fn acknowledged(&self, cut: usize) -> u64 {
        let inner = self.0.lock();
        let acked = |op: &Op| if let Op::Acknowledged(lsn) = op { Some(*lsn) } else { None };
        inner.journal[..cut].iter().filter_map(acked).max().unwrap_or(0)
    }

    /// Some of the images a power cut can leave, with less left whole than [`Disk::images`] has:
    /// of each open call whether it was kept, of each open write any set of its sectors, and all
    /// of them in any order.
    pub(crate) fn shredded(&self, cut: usize, count: usize, seed: u64) -> Vec<Image> {
        let inner = self.0.lock();
        let (journal, open, held) = at_cut(&inner, cut);
        let mut random = Random(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1);
        let images = (0..count).map(|_| {
            let mut order = open.clone();
            order.retain(|_| random.next() % 4 > 0);
            for i in (1..order.len()).rev() {
                order.swap(i, (random.next() % (i as u64 + 1)) as usize);
            }
            // Mostly there, or mostly not, for the images where one sector makes the difference.
            let (salt, rate) = (random.next(), [2, 8, 14][(random.next() % 3) as usize]);
            let sector = |op: usize, sector: usize| {
                let mixed = salt ^ ((op as u64) << 32 | sector as u64);
                Random(mixed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1).next() % 16 < rate
            };
            image(play(held.clone(), journal, &order, &sector))
        });
        images.collect()
    }

    /// The images a power cut can leave after `cut` calls returned, while the next one is made.
    /// All of them, up to 2^`exhaustive` choices of what was kept; beyond that some, by `seed`.
    pub(crate) fn images(&self, cut: usize, exhaustive: usize, seed: u64) -> Vec<Image> {
        let inner = self.0.lock();
        let (journal, open, held) = at_cut(&inner, cut);
        let mut images = Vec::new();
        for chosen in choices(open.len(), exhaustive, seed) {
            let chosen: Vec<usize> = chosen.into_iter().map(|c| open[c]).collect();
            let last = chosen.iter().rev().find(|i| matches!(journal[**i], Op::Write { .. }));
            let sectors = last.map_or(0, |i| match &journal[*i] {
                Op::Write { data, .. } => data.len().div_ceil(SECTOR),
                _ => 0,
            });
            // Whole, its first sectors, and its last ones: a disk need not write from the front.
            let mut tears = Vec::from([std::ops::Range { start: 0, end: sectors }]);
            for at in (1..sectors).filter(|at| sectors <= 24 || at % 8 == 1) {
                tears.push(0..at);
                tears.push(at..sectors);
            }
            for tear in tears {
                for reversed in [false, true] {
                    let mut order = chosen.clone();
                    if reversed {
                        order.reverse();
                    }
                    if reversed && !overlap(journal, &chosen) {
                        continue;
                    }
                    let sector = |op, sector| last != Some(&op) || tear.contains(&sector);
                    images.push(image(play(held.clone(), journal, &order, &sector)));
                }
            }
        }
        images
    }
}

/// Whether two of the chosen writes go to the same place, so that their order matters.
fn overlap(journal: &[Op], chosen: &[usize]) -> bool {
    let mut blocks = BTreeSet::new();
    chosen.iter().any(|i| match &journal[*i] {
        Op::Write { file, offset, data, .. } => {
            let range = offset / BLOCK..(offset + data.len()).div_ceil(BLOCK);
            range.map(|b| blocks.insert((*file, b))).filter(|new| !new).count() > 0
        }
        _ => false,
    })
}

/// The calls up to the cut, the one it interrupts included; which of them it can take back; and
/// the disk after the others.
fn at_cut(inner: &Inner, cut: usize) -> (&[Op], Vec<usize>, Held) {
    let journal = &inner.journal[..inner.journal.len().min(cut + 1)];
    let kept = |i: usize| match &journal[i] {
        // The call at the cut has begun and has not returned.
        _ if i >= cut => false,
        Op::Write { direct: true, .. } => true,
        Op::Write { file, .. } | Op::SetLen { file, .. } => {
            journal[i..cut].iter().any(|op| matches!(op, Op::Sync { file: f } if f == file))
        }
        Op::Create { .. } | Op::Remove { .. } => {
            journal[i..cut].iter().any(|op| matches!(op, Op::SyncDir))
        }
        Op::MakeDir => journal[i..cut].iter().any(|op| matches!(op, Op::SyncParent)),
        _ => true,
    };
    let (kept, open): (Vec<_>, Vec<_>) = (0..journal.len()).partition(|i| kept(*i));
    let held = play(inner.before.clone(), journal, &kept, &|_, _| true);
    (journal, open, held)
}

/// The disk after these calls in this order, each write with the sectors that `kept` says.
fn play(
    mut disk: Held,
    journal: &[Op],
    order: &[usize],
    kept: &dyn Fn(usize, usize) -> bool,
) -> Held {
    for &i in order {
        if let Op::Write { file, .. } | Op::SetLen { file, .. } | Op::Create { file, .. } =
            &journal[i]
            && disk.files.len() <= *file
        {
            disk.files.resize(file + 1, Vec::new());
        }
        match &journal[i] {
            Op::Write { file, offset, data, .. } => {
                for (n, sector) in data.chunks(SECTOR).enumerate().filter(|(n, _)| kept(i, *n)) {
                    put(&mut disk.files[*file], offset + n * SECTOR, sector);
                }
            }
            Op::SetLen { file, len } => disk.files[*file].resize(*len, 0),
            Op::Create { name, file } => {
                disk.names.insert(name.clone(), *file);
            }
            Op::Remove { name } => {
                disk.names.remove(name);
            }
            Op::MakeDir => disk.made = true,
            _ => {}
        }
    }
    disk
}

fn image(disk: Held) -> Image {
    let there = disk.names.into_iter().filter(|(name, _)| disk.made || name == DB);
    there.map(|(name, file)| (name, disk.files[file].clone())).collect()
}

struct Random(u64);

impl Random {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0 >> 16
    }
}

/// Which of `n` open calls were kept: every choice, or for a larger `n` none, all, all but each
/// one, and 40 others.
fn choices(n: usize, exhaustive: usize, seed: u64) -> Vec<Vec<usize>> {
    let of = |keep: &dyn Fn(usize) -> bool| (0..n).filter(|i| keep(*i)).collect::<Vec<_>>();
    if n <= exhaustive {
        return (0..1u64 << n).map(|mask| of(&|i| mask >> i & 1 == 1)).collect();
    }
    let mut all = vec![of(&|_| false), of(&|_| true)];
    all.extend((0..n).map(|dropped| of(&|i| i != dropped)));
    let mut random = Random(seed | 1);
    for _ in 0..40 {
        let bits: Vec<bool> = (0..n).map(|_| random.next() % 2 == 1).collect();
        all.push(of(&|i| bits[i]));
    }
    all
}

impl WalDir for Disk {
    fn make(&self) -> io::Result<()> {
        let mut inner = self.0.lock();
        if !inner.now.made {
            inner.now.made = true;
            inner.journal.push(Op::MakeDir);
        }
        Ok(())
    }

    fn sync_parent(&self) -> io::Result<()> {
        let mut inner = self.0.lock();
        if !inner.lies {
            inner.journal.push(Op::SyncParent);
        }
        Ok(())
    }

    fn list(&self) -> io::Result<Vec<String>> {
        Ok(self.0.lock().now.names.keys().cloned().collect())
    }

    fn create(&self, name: &str) -> io::Result<Box<dyn WalFile>> {
        let mut inner = self.0.lock();
        if inner.now.names.contains_key(name) {
            return Err(io::ErrorKind::AlreadyExists.into());
        }
        assert!(inner.now.made || name == DB, "a file in a directory that is not there");
        let file = inner.now.files.len();
        inner.now.files.push(Vec::new());
        inner.now.names.insert(name.to_string(), file);
        inner.journal.push(Op::Create { name: name.to_string(), file });
        Ok(Box::new(DiskFile { disk: self.clone(), file, direct: false, honest: name == DB }))
    }

    fn open(&self, name: &str, mode: WriteMode) -> io::Result<Box<dyn WalFile>> {
        let mut inner = self.0.lock();
        let direct = mode == WriteMode::Direct;
        if direct {
            inner.call(Call::DirectOpen)?;
        }
        let file = inner.found(name)?;
        drop(inner);
        Ok(Box::new(DiskFile { disk: self.clone(), file, direct, honest: name == DB }))
    }

    fn remove(&self, name: &str) -> io::Result<()> {
        let mut inner = self.0.lock();
        inner.found(name)?;
        inner.now.names.remove(name);
        inner.journal.push(Op::Remove { name: name.to_string() });
        Ok(())
    }

    fn sync(&self) -> io::Result<()> {
        let mut inner = self.0.lock();
        if !inner.lies {
            inner.journal.push(Op::SyncDir);
        }
        Ok(())
    }

    fn free(&self) -> Option<u64> {
        self.0.lock().free
    }

    fn place(&self) -> String {
        "/data/kimmy.wal".into()
    }
}

struct DiskFile {
    disk: Disk,
    file: usize,
    direct: bool,
    /// The file of the store and not of the log: the disk does not lie about it.
    honest: bool,
}

impl WalFile for DiskFile {
    fn len(&self) -> io::Result<u64> {
        Ok(self.disk.0.lock().now.files[self.file].len() as u64)
    }

    fn read(&self, out: &mut [u8], offset: u64) -> io::Result<()> {
        let inner = self.disk.0.lock();
        let offset = offset as usize;
        if let Some((file, block)) = inner.bad
            && file == self.file
            && (offset..offset + out.len()).any(|at| at / BLOCK == block)
        {
            return Err(io::Error::from_raw_os_error(libc::EIO));
        }
        let bytes = inner.now.files[self.file]
            .get(offset..offset + out.len())
            .ok_or(io::ErrorKind::UnexpectedEof)?;
        out.copy_from_slice(bytes);
        Ok(())
    }

    fn write(&self, data: &[u8], offset: u64) -> io::Result<()> {
        let mut inner = self.disk.0.lock();
        inner.call(if self.direct { Call::DirectWrite } else { Call::Write })?;
        if self.direct {
            let aligned = [data.as_ptr() as usize, data.len(), offset as usize];
            assert!(aligned.iter().all(|n| n.is_multiple_of(BLOCK)), "a direct write: {aligned:?}");
        }
        let direct = self.direct && !inner.lies;
        inner.write(self.file, offset as usize, data, direct);
        Ok(())
    }

    fn allocate(&self, bytes: u64) -> io::Result<()> {
        let mut inner = self.disk.0.lock();
        inner.call(Call::Allocate)?;
        inner.write(self.file, 0, &vec![0; bytes as usize], false);
        Ok(())
    }

    fn sync(&self) -> io::Result<()> {
        let mut inner = self.disk.0.lock();
        inner.call(Call::Sync)?;
        if self.honest || !inner.lies {
            inner.journal.push(Op::Sync { file: self.file });
        }
        Ok(())
    }
}
