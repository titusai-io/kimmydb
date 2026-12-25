//! A disk that journals what is asked of it and gives the images a power cut could leave.
//!
//! What a cut keeps: a write before a sync of its file that returned, a direct write that
//! returned, and a change of a name before a sync of the directory that returned. Of
//! everything else any part, in any order, and the last write torn at any sector.

use std::collections::{BTreeMap, BTreeSet};
use std::io;
use std::sync::Arc;

use parking_lot::Mutex;

use super::super::BLOCK;
use super::super::WriteMode;
use super::super::file::{WalDir, WalFile};

const SECTOR: usize = 512;

/// The files of a disk after a power cut.
pub(super) type Image = BTreeMap<String, Vec<u8>>;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Call {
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
    Sync {
        file: usize,
    },
    Name {
        from: Option<String>,
        to: Option<(String, usize)>,
    },
    SyncDir,
    /// The caller was told that this commit is durable, or could read it.
    Acknowledged(u64),
}

#[derive(Default)]
struct Inner {
    /// The files as they were before the journal begins, by number.
    before: Vec<Vec<u8>>,
    names_before: BTreeMap<String, usize>,
    files: Vec<Vec<u8>>,
    names: BTreeMap<String, usize>,
    journal: Vec<Op>,
    fail: Option<(Call, usize, i32)>,
    calls: Vec<Call>,
    /// A disk that says a sync of the log's files or directory is done and does nothing.
    lies: bool,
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
        put(&mut self.files[file], offset, data);
        self.journal.push(Op::Write { file, offset, data: data.into(), direct });
    }

    fn found(&self, name: &str) -> io::Result<usize> {
        self.names.get(name).copied().ok_or_else(|| io::ErrorKind::NotFound.into())
    }
}

fn put(file: &mut Vec<u8>, offset: usize, data: &[u8]) {
    if file.len() < offset + data.len() {
        file.resize(offset + data.len(), 0);
    }
    file[offset..offset + data.len()].copy_from_slice(data);
}

#[derive(Clone, Default)]
pub(super) struct Disk(Arc<Mutex<Inner>>);

impl Disk {
    pub(super) fn holding(image: &Image) -> Self {
        let files: Vec<_> = image.values().cloned().collect();
        let names: BTreeMap<_, _> = image.keys().cloned().zip(0..).collect();
        Self(Arc::new(Mutex::new(Inner {
            before: files.clone(),
            names_before: names.clone(),
            files,
            names,
            ..Inner::default()
        })))
    }

    /// What is on it with the power on.
    pub(super) fn now(&self) -> Image {
        let inner = self.0.lock();
        inner.names.iter().map(|(n, f)| (n.clone(), inner.files[*f].clone())).collect()
    }

    /// Change a file behind the log's back.
    pub(super) fn edit(&self, name: &str, edit: impl FnOnce(&mut Vec<u8>)) {
        let mut inner = self.0.lock();
        let file = inner.found(name).unwrap();
        edit(&mut inner.files[file]);
    }

    /// The call after `skip` others of its kind, and every one after it, fails.
    pub(super) fn fail(&self, call: Call, skip: usize, errno: i32) {
        self.0.lock().fail = Some((call, skip, errno));
    }

    pub(super) fn heal(&self) {
        self.0.lock().fail = None;
    }

    pub(super) fn lie(&self, lies: bool) {
        self.0.lock().lies = lies;
    }

    pub(super) fn calls(&self) -> Vec<Call> {
        self.0.lock().calls.clone()
    }

    pub(super) fn acknowledge(&self, lsn: u64) {
        self.0.lock().journal.push(Op::Acknowledged(lsn));
    }

    /// How many points there are to cut the power at.
    pub(super) fn cuts(&self) -> usize {
        self.0.lock().journal.len() + 1
    }

    /// The last commit that was acknowledged before the cut.
    pub(super) fn acknowledged(&self, cut: usize) -> u64 {
        let inner = self.0.lock();
        let acked = |op: &Op| if let Op::Acknowledged(lsn) = op { Some(*lsn) } else { None };
        inner.journal[..cut].iter().filter_map(acked).max().unwrap_or(0)
    }

    /// The images a power cut can leave after `cut` calls returned, while the next one is made.
    /// All of them, up to 2^`exhaustive` choices of what was kept; beyond that some, by `seed`.
    pub(super) fn images(&self, cut: usize, exhaustive: usize, seed: u64) -> Vec<Image> {
        let inner = self.0.lock();
        let journal = &inner.journal[..inner.journal.len().min(cut + 1)];
        let kept = |i: usize| match &journal[i] {
            // The call at the cut has begun and has not returned.
            _ if i >= cut => false,
            Op::Write { direct: true, .. } => true,
            Op::Write { file, .. } => {
                journal[i..cut].iter().any(|op| matches!(op, Op::Sync { file: f } if f == file))
            }
            Op::Name { .. } => journal[i..cut].iter().any(|op| matches!(op, Op::SyncDir)),
            _ => true,
        };
        let open: Vec<usize> = (0..journal.len()).filter(|i| !kept(*i)).collect();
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
                    let mut order: Vec<usize> = (0..journal.len()).filter(|i| kept(*i)).collect();
                    if reversed {
                        order.extend(chosen.iter().rev());
                    } else {
                        order.extend(&chosen);
                        order.sort_unstable();
                    }
                    if reversed && !overlap(journal, &chosen) {
                        continue;
                    }
                    images.push(build(&inner, journal, &order, last.copied(), &tear));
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

fn build(
    inner: &Inner,
    journal: &[Op],
    order: &[usize],
    torn: Option<usize>,
    tear: &std::ops::Range<usize>,
) -> Image {
    let mut files = inner.before.clone();
    files.resize(inner.files.len(), Vec::new());
    let mut names = inner.names_before.clone();
    for &i in order {
        match &journal[i] {
            Op::Write { file, offset, data, .. } if torn == Some(i) => {
                let part = tear.start * SECTOR..(tear.end * SECTOR).min(data.len());
                put(&mut files[*file], offset + part.start, &data[part]);
            }
            Op::Write { file, offset, data, .. } => put(&mut files[*file], *offset, data),
            Op::Name { from, to } => {
                if let Some(from) = from {
                    names.remove(from);
                }
                if let Some((to, file)) = to {
                    names.insert(to.clone(), *file);
                }
            }
            _ => {}
        }
    }
    names.into_iter().map(|(name, file)| (name, files[file].clone())).collect()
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
    let mut state = seed | 1;
    for _ in 0..40 {
        let bits: Vec<bool> = (0..n)
            .map(|_| {
                state ^= state << 13;
                state ^= state >> 7;
                state ^= state << 17;
                state >> 32 & 1 == 1
            })
            .collect();
        all.push(of(&|i| bits[i]));
    }
    all
}

impl WalDir for Disk {
    fn make(&self) -> io::Result<()> {
        Ok(())
    }

    fn list(&self) -> io::Result<Vec<String>> {
        Ok(self.0.lock().names.keys().cloned().collect())
    }

    fn create(&self, name: &str) -> io::Result<Box<dyn WalFile>> {
        let mut inner = self.0.lock();
        if inner.names.contains_key(name) {
            return Err(io::ErrorKind::AlreadyExists.into());
        }
        let file = inner.files.len();
        inner.files.push(Vec::new());
        inner.names.insert(name.to_string(), file);
        inner.journal.push(Op::Name { from: None, to: Some((name.to_string(), file)) });
        Ok(Box::new(DiskFile { disk: self.clone(), file, direct: false, honest: name == "db" }))
    }

    fn open(&self, name: &str, mode: WriteMode) -> io::Result<Box<dyn WalFile>> {
        let mut inner = self.0.lock();
        let direct = mode == WriteMode::Direct;
        if direct {
            inner.call(Call::DirectOpen)?;
        }
        let file = inner.found(name)?;
        drop(inner);
        Ok(Box::new(DiskFile { disk: self.clone(), file, direct, honest: name == "db" }))
    }

    fn rename(&self, from: &str, to: &str) -> io::Result<()> {
        let mut inner = self.0.lock();
        let file = inner.found(from)?;
        inner.names.remove(from);
        inner.names.insert(to.to_string(), file);
        inner
            .journal
            .push(Op::Name { from: Some(from.to_string()), to: Some((to.to_string(), file)) });
        Ok(())
    }

    fn remove(&self, name: &str) -> io::Result<()> {
        let mut inner = self.0.lock();
        inner.found(name)?;
        inner.names.remove(name);
        inner.journal.push(Op::Name { from: Some(name.to_string()), to: None });
        Ok(())
    }

    fn sync(&self) -> io::Result<()> {
        let mut inner = self.0.lock();
        if !inner.lies {
            inner.journal.push(Op::SyncDir);
        }
        Ok(())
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
        Ok(self.disk.0.lock().files[self.file].len() as u64)
    }

    fn read(&self, out: &mut [u8], offset: u64) -> io::Result<()> {
        let inner = self.disk.0.lock();
        let offset = offset as usize;
        let bytes = inner.files[self.file]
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
