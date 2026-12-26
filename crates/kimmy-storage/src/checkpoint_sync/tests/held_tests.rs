//! What is held back, who waits for it, and who does not.

use std::sync::Arc;
use std::sync::mpsc::{RecvTimeoutError, channel};
use std::time::Duration;

use redb::{Durability, StorageBackend as _};

use super::super::{Backlog, EndsCheckpoint, LIMITS, Limits, OrderedFile, Synced};
use super::disk::{Op, SimDisk};
use super::{End, ROWS, Rng, SMALL, Store, contents, metered, open};
use crate::health::StorageHealth;

/// Long enough for anything that is not waiting to have happened.
const A_WHILE: Duration = Duration::from_millis(100);

fn ordered(disk: &SimDisk, limits: Limits) -> Arc<OrderedFile> {
    OrderedFile::new(disk.clone(), Arc::new(StorageHealth::default()), limits)
}

/// `f` on a thread of its own, and its answer when it has one.
fn aside<T: Send + 'static>(
    f: impl FnOnce() -> T + Send + 'static,
) -> std::sync::mpsc::Receiver<T> {
    let (done, answer) = channel();
    std::thread::spawn(move || done.send(f()));
    answer
}

#[test]
fn a_checkpoint_returns_before_its_sync_and_is_reported_after_it() {
    let disk = SimDisk::default();
    let mut store = Store::new(disk.clone(), 1, None).unwrap();
    store.only_small_transactions().unwrap();
    disk.stick(true);
    let begun = disk.syncs_begun();
    let mut txn = store.db.as_ref().unwrap().begin_write().unwrap();
    txn.open_table(ROWS).unwrap().insert(1, [0; 9].as_slice()).unwrap();
    // It is durable whatever the transaction was set to.
    txn.set_durability(Durability::None).unwrap();
    let checkpoint = store.file.next_checkpoint().unwrap().commit(txn, "covered").unwrap();
    let reported = aside(move || checkpoint.wait());
    disk.wait_for_sync_to_begin(begun + 1);

    // The writer is free, and what it does meanwhile is seen and does not reach the disk.
    let written = disk.calls();
    for end in [End::NoFlush, End::Checkpoint, End::NoFlush, End::Checkpoint] {
        store.transaction(end).unwrap();
    }
    assert_eq!(reported.recv_timeout(A_WHILE), Err(RecvTimeoutError::Timeout));
    let meanwhile = disk.journal().split_off(written);
    assert!(meanwhile.iter().all(|op| matches!(op, Op::Reserve(_))), "{} calls", meanwhile.len());

    disk.stick(false);
    assert_eq!(reported.recv().unwrap().unwrap(), "covered");
    assert!(matches!(disk.journal()[written..].iter().find(|op| !matches!(op, Op::Reserve(_))),
        Some(Op::Sync { covers }) if *covers <= written));
}

#[test]
fn there_is_one_checkpoint_at_a_time_and_another_is_refused_at_once() {
    let disk = SimDisk::default();
    let mut store = Store::new(disk.clone(), 3, None).unwrap();
    store.only_small_transactions().unwrap();
    let file = Arc::clone(&store.file);
    let idle = Backlog { flushing: false, held: 0, limit: SMALL.held };
    assert_eq!(file.backlog(), idle);
    let slot = file.next_checkpoint().unwrap();
    assert!(file.next_checkpoint().is_none(), "two at once");
    drop(slot);

    disk.stick(true);
    store.transaction(End::Checkpoint).unwrap();
    // Its pages are held until they are durable, and nobody waits to be told no.
    let first = file.backlog();
    assert!(first.flushing && first.held >= 4096, "{first:?}");
    assert!(file.next_checkpoint().is_none());
    store.transaction(End::NoFlush).unwrap();
    file.write(8192, &disk.now()[8192..12_288]).unwrap();
    assert_eq!(file.backlog(), Backlog { held: first.held + 4096, ..first });

    disk.stick(false);
    store.wait_for_one().unwrap();
    assert!(!file.backlog().flushing);
    drop(file.next_checkpoint().expect("the one before is durable"));
    store.transaction(End::Barrier).unwrap();
    assert_eq!(file.backlog(), idle);
}

#[test]
fn any_other_commit_waits_for_everything_before_it() {
    let disk = SimDisk::default();
    let mut store = Store::new(disk.clone(), 2, None).unwrap();
    store.only_small_transactions().unwrap();
    disk.stick(true);
    store.transaction(End::Checkpoint).unwrap();
    store.transaction(End::NoFlush).unwrap();
    let barrier = aside(move || {
        store.transaction(End::Barrier).unwrap();
        store
    });
    assert!(matches!(barrier.recv_timeout(A_WHILE), Err(RecvTimeoutError::Timeout)));
    disk.stick(false);
    let store = barrier.recv().unwrap();
    // Durable is what the disk holds with nothing kept but what was synced.
    let journal = disk.journal();
    let last_sync = journal.iter().rposition(|op| matches!(op, Op::Sync { .. })).unwrap();
    let Op::Sync { covers } = journal[last_sync] else { unreachable!() };
    let certain = disk.after_a_kill(covers).now();
    let (db, _file) = open(&SimDisk::holding(certain), SMALL, 1 << 20).unwrap();
    assert_eq!(contents(&db).unwrap().0, store.states.len() as u64 - 1);
}

#[test]
fn a_write_past_the_limit_waits_and_one_checkpoint_may_be_larger_than_it() {
    let disk = SimDisk::default();
    let file = ordered(&disk, Limits { held: 64 << 10, pace: 8 << 10 });
    file.set_len(1 << 20).unwrap();
    file.sync_data().unwrap();
    disk.stick(true);
    file.begin_checkpoint().unwrap();
    file.write(0, &[1; 4096]).unwrap();
    assert_eq!(file.sync().unwrap(), Synced::Ordered);
    drop(EndsCheckpoint(&file));

    // Writes come in until the limit is reached. Whoever makes them holds redb's writer.
    let writer = {
        let file = Arc::clone(&file);
        aside(move || {
            for page in 1..=64 {
                file.write(page * 4096, &[page as u8; 4096]).unwrap();
            }
        })
    };
    assert_eq!(writer.recv_timeout(A_WHILE), Err(RecvTimeoutError::Timeout));
    assert_eq!(file.state.lock().bytes, 64 << 10);
    disk.stick(false);
    writer.recv().unwrap();

    // A checkpoint with nothing before it writes its first pages ahead of its sync.
    file.sync_data().unwrap();
    file.begin_checkpoint().unwrap();
    let committing = EndsCheckpoint(&file);
    for page in 64..128 {
        file.write(page * 4096, &[page as u8; 4096]).unwrap();
        assert!(file.state.lock().bytes <= 64 << 10);
    }
    file.sync().unwrap();
    drop(committing);
    file.close().unwrap();
    let now = disk.now();
    assert!((1..128).all(|page| now[page * 4096..][..4096] == [page as u8; 4096]));
}

#[test]
fn a_checkpoint_is_sent_to_the_disk_in_pieces_in_the_order_of_the_file() {
    let disk = SimDisk::default();
    let file = ordered(&disk, Limits { held: 1 << 30, pace: 64 << 10 });
    file.set_len(4 << 20).unwrap();
    file.sync_data().unwrap();
    let from = disk.calls();
    file.begin_checkpoint().unwrap();
    let committing = EndsCheckpoint(&file);
    let mut pages: Vec<u64> = (0..256).filter(|page| page % 10 != 3).collect();
    let mut rng = Rng(3);
    for i in (1..pages.len()).rev() {
        pages.swap(i, rng.below(i as u64 + 1) as usize);
    }
    for page in &pages {
        file.write(page * 4096, &[1; 4096]).unwrap();
    }
    // A value of many pages is written as one.
    file.write(2 << 20, &vec![2; 1 << 20]).unwrap();
    file.sync().unwrap();
    drop(committing);
    file.close().unwrap();

    let mut unsent = 0;
    let mut last = 0;
    let mut bytes = 0;
    for op in &disk.journal()[from..] {
        match op {
            Op::Write { at, data } => {
                assert!(*at >= last && data.len() <= 64 << 10, "{at}, {} bytes", data.len());
                last = at + data.len() as u64;
                unsent += data.len();
                bytes += data.len();
                assert!(unsent < 128 << 10, "{unsent} bytes were not sent");
            }
            Op::WriteOut(at, len) => {
                assert!(at + len == last, "what was just written is sent");
                unsent = 0;
            }
            Op::Sync { .. } => assert!(unsent < 64 << 10, "left for the sync: {unsent}"),
            other => panic!("{other:?}"),
        }
    }
    assert_eq!(bytes, pages.len() * 4096 + (1 << 20));
}

/// A reader of redb's can be writing a page out when a checkpoint is made.
#[test]
fn a_write_that_is_on_its_way_is_part_of_the_checkpoint_after_it() {
    let disk = SimDisk::default();
    let file = ordered(&disk, LIMITS);
    file.set_len(1 << 20).unwrap();
    disk.stick_writes(true);
    let writer = {
        let file = Arc::clone(&file);
        aside(move || file.write(4096, &[7; 4096]).unwrap())
    };
    while file.state.lock().direct == 0 {
        std::thread::yield_now();
    }
    let from = disk.calls();
    file.begin_checkpoint().unwrap();
    let committing = EndsCheckpoint(&file);
    file.sync().unwrap();
    drop(committing);
    std::thread::sleep(A_WHILE);
    assert_eq!(disk.journal()[from..], [], "synced without it");
    disk.stick_writes(false);
    writer.recv().unwrap();
    file.close().unwrap();
    let journal = disk.journal().split_off(from);
    assert!(matches!(journal[..], [Op::Write { at: 4096, .. }, Op::Sync { .. }]), "{journal:?}");
}

/// The blocks of a file that is to shrink and then grow are reserved when it has shrunk, which
/// would give them back.
#[test]
fn blocks_are_reserved_after_a_shrink_that_is_held_back() {
    let disk = SimDisk::default();
    let file = ordered(&disk, LIMITS);
    file.set_len(4 << 20).unwrap();
    let from = disk.calls();
    file.begin_checkpoint().unwrap();
    let committing = EndsCheckpoint(&file);
    disk.stick(true);
    file.sync().unwrap();
    file.set_len(1 << 20).unwrap();
    let grown = {
        let file = Arc::clone(&file);
        aside(move || file.set_len(2 << 20).unwrap())
    };
    assert_eq!(grown.recv_timeout(A_WHILE), Err(RecvTimeoutError::Timeout));
    disk.stick(false);
    grown.recv().unwrap();
    drop(committing);
    file.close().unwrap();
    let journal = disk.journal().split_off(from + 1);
    assert_eq!(journal, [Op::SetLen(1 << 20), Op::Reserve(2 << 20), Op::SetLen(2 << 20)]);
}

/// Without a checkpoint the file is asked for what redb's own backend asks, call for call.
#[test]
fn without_a_checkpoint_nothing_is_changed() {
    /// The disk with nothing in front of it.
    #[derive(Debug)]
    struct Plain(SimDisk);
    impl redb::StorageBackend for Plain {
        fn len(&self) -> Result<u64, redb::BackendError> {
            Ok(super::super::Disk::len(&self.0)?)
        }
        fn read(&self, offset: u64, out: &mut [u8]) -> Result<(), redb::BackendError> {
            Ok(super::super::Disk::read(&self.0, offset, out)?)
        }
        fn set_len(&self, len: u64) -> Result<(), redb::BackendError> {
            Ok(super::super::Disk::set_len(&self.0, len)?)
        }
        fn sync_data(&self) -> Result<(), redb::BackendError> {
            Ok(super::super::Disk::sync(&self.0)?)
        }
        fn write(&self, offset: u64, data: &[u8]) -> Result<(), redb::BackendError> {
            Ok(super::super::Disk::write(&self.0, offset, data)?)
        }
    }

    let run = |plain: bool| {
        let disk = SimDisk::default();
        let mut store = Store::new(disk.clone(), 4, None).unwrap();
        if plain {
            store.close();
            let builder = redb::Database::builder();
            store.disk = SimDisk::default();
            let backend = Plain(store.disk.clone());
            store.db =
                Some({ builder }.set_cache_size(256 << 10).create_with_backend(backend).unwrap());
        } else {
            store.close();
            store.disk = SimDisk::default();
            let (db, file) = open(&store.disk, SMALL, 256 << 10).unwrap();
            (store.db, store.file) = (Some(db), file);
        }
        for i in 0..40 {
            store.transaction([End::NoFlush, End::Barrier, End::Abort][i % 3]).unwrap();
        }
        assert!(plain || store.file.state.lock().flusher.is_none(), "a thread nobody needs");
        store.close();
        store.disk.journal()
    };
    let (ours, plain) = (run(false), run(true));
    assert!(plain.iter().filter(|op| matches!(op, Op::SetLen(_))).count() > 2, "it never grew");
    assert!(ours == plain, "{} calls, and {} without it", ours.len(), plain.len());
}

/// Random calls, against a plain vector: every read, the length, and at the end the file.
#[test]
fn a_read_sees_what_is_held_over_what_is_in_the_file() {
    const LONGEST: u64 = 40 * 512;
    for seed in 0..60 {
        let mut rng = Rng(seed);
        let disk = SimDisk::default();
        disk.slow(Duration::from_micros(400), seed);
        let file = ordered(&disk, Limits { held: 8 << 10, pace: 1 << 10 });
        let mut model: Vec<u8> = Vec::new();
        let mut checkpoint = false;
        for step in 0..300u32 {
            match rng.below(20) {
                0 => {
                    if checkpoint {
                        drop(EndsCheckpoint(&file));
                    } else {
                        file.begin_checkpoint().unwrap();
                    }
                    checkpoint = !checkpoint;
                }
                1 | 2 => {
                    let done = file.sync().unwrap();
                    let expected = if checkpoint { Synced::Ordered } else { Synced::Durable };
                    assert_eq!(done, expected);
                    if !checkpoint {
                        assert_eq!(disk.now(), model, "seed {seed}, step {step}");
                    }
                }
                3 => {
                    let len = rng.below(LONGEST);
                    file.set_len(len).unwrap();
                    model.resize(len as usize, 0);
                }
                4..=10 if model.len() > 1 => {
                    let at = rng.below(model.len() as u64 - 1);
                    let len = 1 + rng.below((model.len() as u64 - at).min(3_000));
                    let data = vec![step as u8 | 1; len as usize];
                    file.write(at, &data).unwrap();
                    model[at as usize..][..data.len()].copy_from_slice(&data);
                }
                _ if model.len() > 1 => {
                    let at = rng.below(model.len() as u64 - 1);
                    let mut out = vec![9; rng.below(model.len() as u64 - at) as usize];
                    file.read(at, &mut out).unwrap();
                    assert!(out == model[at as usize..][..out.len()], "seed {seed}, step {step}");
                }
                _ => {}
            }
            assert_eq!(file.len().unwrap(), model.len() as u64, "seed {seed}, step {step}");
            let past = file.read(model.len() as u64, &mut [0; 2]);
            assert!(past.is_err(), "a read past the end, seed {seed}, step {step}");
        }
        if checkpoint {
            drop(EndsCheckpoint(&file));
        }
        file.close().unwrap();
        assert!(disk.now() == model, "seed {seed}: the file");
    }
}

/// A growth and its sync inside a checkpoint's commit are not what makes it durable.
#[test]
fn a_checkpoint_is_durable_with_the_sync_after_its_header() {
    let disk = SimDisk::default();
    let file = ordered(&disk, LIMITS);
    file.set_len(4096).unwrap();
    file.begin_checkpoint().unwrap();
    let durable_at = || file.state.lock().checkpoint.as_ref().unwrap().durable_at;
    file.write(512, &[1; 512]).unwrap();
    file.set_len(8192).unwrap();
    file.sync().unwrap();
    assert_eq!(durable_at(), None);
    file.write(0, &[2; 320]).unwrap();
    file.sync().unwrap();
    assert_eq!(durable_at(), Some(2));
    // What follows it is no part of the commit.
    file.write(1024, &[3; 512]).unwrap();
    file.sync().unwrap();
    assert_eq!(durable_at(), Some(2));
    // A header written once more is.
    file.write(0, &[4; 320]).unwrap();
    assert_eq!(durable_at(), None);
    file.sync().unwrap();
    assert_eq!(durable_at(), Some(4));
}

/// The snapshot that is let go when the disk has answered a commit's last sync (ADR-303) is not
/// let go by a sync that the disk has not answered.
#[test]
fn a_checkpoints_sync_does_not_count_as_answered() {
    let disk = SimDisk::default();
    let health = Arc::new(StorageHealth::default());
    let file = OrderedFile::new(disk, Arc::clone(&health), LIMITS);
    let kept = Arc::new(crate::flushed_reads::Kept::default());
    let reads = crate::flushed_reads::FlushedReads::new(Arc::clone(&kept));
    let backend = metered(Arc::clone(&file), health, Arc::downgrade(&kept));
    let db = redb::Database::builder().create_with_backend(backend).unwrap();
    let let_go = |checkpoint: bool| {
        reads.flushing(|| {
            let txn = db.begin_write().unwrap();
            if checkpoint {
                file.next_checkpoint().unwrap().commit(txn, ()).unwrap().wait().unwrap();
            } else {
                txn.commit().unwrap();
            }
            Ok::<_, ()>(!kept.lets_go_at_this_sync())
        })
    };
    assert_eq!((let_go(false), let_go(true)), (Ok(true), Ok(false)));
}
