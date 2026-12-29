//! A disk that fails: the first error is recorded, nothing is tried again, nothing is reported
//! durable that is not, and nobody waits for ever.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
use std::sync::mpsc::channel;
use std::time::{Duration, Instant};

use redb::StorageBackend as _;

use super::disk::{Op, SimDisk};
use super::{End, Failed, LARGE_CACHE, Rng, SMALL, Store, caught, contents, open};

/// Run `f`, and fail if it does not end.
fn ends<T: Send + 'static>(what: String, f: impl FnOnce() -> T + Send + 'static) -> T {
    let (done, answer) = channel();
    let thread = std::thread::spawn(move || done.send(f()));
    match answer.recv_timeout(Duration::from_secs(60)) {
        Ok(answer) => answer,
        Err(std::sync::mpsc::RecvTimeoutError::Timeout) => panic!("{what}: it waits for ever"),
        Err(_) => std::panic::resume_unwind(thread.join().map(|_| ()).unwrap_err()),
    }
}

/// Transactions on a disk that fails after `after` more calls. The call that failed, if there were
/// as many.
fn run_with_an_error(after: usize) -> Option<(&'static str, bool)> {
    let disk = SimDisk::default();
    disk.slow(Duration::from_micros(300), after as u64);
    let mut store = Store::new(disk.clone(), 5, None).unwrap();
    store.transaction(End::Barrier).unwrap();
    disk.fail(after, libc::EIO);
    let transactions = |store: &mut Store| {
        for i in 0..8 {
            store.transaction([End::Checkpoint, End::NoFlush, End::Checkpoint][i % 3])?;
            if i % 4 == 3 {
                store.wait_for_one()?;
            }
        }
        while store.wait_for_one()? {}
        Ok::<_, Failed>(())
    };
    let result = caught(|| transactions(&mut store));
    let failed = |disk: &SimDisk| {
        let journal = disk.journal();
        journal.iter().position(|op| matches!(op, Op::Failed(..)))
    };
    if failed(&disk).is_some() {
        // Whoever still waits is answered, and there is no further checkpoint.
        while store.waiting.pop_front().map(|c| _ = c.wait()).is_some() {}
        // The flusher records an error when the call has returned, and here nobody need have waited for that.
        let begun = Instant::now();
        while store.file.health.failed().is_none() && begun.elapsed() < Duration::from_secs(20) {
            std::thread::yield_now();
        }
        assert!(store.file.health.failed().is_some(), "{after}: not recorded, {result:?}");
        if let Some(slot) = store.file.next_checkpoint() {
            let txn = store.db.as_ref().unwrap().begin_write();
            let made = txn.is_ok_and(|txn| slot.commit(txn, ()).is_ok());
            assert!(!made, "{after}: a checkpoint");
        }
    } else {
        result.unwrap();
    }
    store.close();

    let at = failed(&disk)?;
    let journal = disk.journal();
    let Op::Failed(call, flushers) = journal[at] else { unreachable!() };
    if flushers {
        // Nothing is tried again, and no later sync says that all is well. Of a write that failed
        // the part that was written comes after the failure.
        let later = &journal[at + 1 + usize::from(call == "write")..];
        let by_the_flusher = disk.by_the_flusher().split_off(journal.len() - later.len());
        for (op, by_the_flusher) in later.iter().zip(by_the_flusher) {
            let harmless = match op {
                // Who waited for one that was durable before can be told so after it.
                Op::Durable(_) => true,
                // The writer had begun to make the file longer when the call failed. This writes
                // nothing and syncs nothing: see `a_growth_that_had_begun_makes_nothing_durable`.
                Op::Allocate(..) => !by_the_flusher,
                _ => false,
            };
            assert!(harmless, "{after}: after a {call}, by the flusher: {by_the_flusher}, {op:?}");
        }
    }
    let reported = disk.reported(journal.len());
    let mut rng = Rng(after as u64);
    for _ in 0..3 {
        let image = disk.image(journal.len(), &mut rng);
        let (db, _file) = open(&SimDisk::holding(image), SMALL, 8 << 20).unwrap();
        let (last, hash) = contents(&db).unwrap();
        // The commit that failed may be there: its outcome is unknown.
        let state = store.states.get(last as usize).unwrap_or(&store.tried);
        assert_eq!((hash, last <= store.states.len() as u64), (*state, true), "{after}: {call}");
        assert!(last >= reported, "{after}: {last}, and {reported} was durable, after a {call}");
    }
    Some((call, flushers))
}

/// Which thread makes a call, and so which calls of the flusher are there to fail, is a matter of
/// scheduling. All of the calls are gone through again until each kind of them has failed.
#[test]
fn an_error_of_any_call_is_the_last_word() {
    let wanted = [("set_len", true), ("sync", true), ("write", true), ("write_out", true)];
    let wanted = [&wanted[..], &[("len", false), ("read", false), ("allocate", false)]].concat();
    let met = parking_lot::Mutex::new(std::collections::BTreeMap::<_, usize>::new());
    for _ in 0..20 {
        let next = AtomicUsize::new(0);
        std::thread::scope(|scope| {
            for _ in 0..4 {
                scope.spawn(|| {
                    loop {
                        let after = next.fetch_add(1, SeqCst);
                        match ends(format!("error {after}"), move || run_with_an_error(after)) {
                            Some(call) => *met.lock().entry(call).or_default() += 1,
                            None => return,
                        }
                    }
                });
            }
        });
        if wanted.iter().all(|call| met.lock().contains_key(call)) {
            break;
        }
    }
    let met = met.into_inner();
    println!("{met:?}");
    for call in wanted {
        assert!(met.contains_key(&call), "no {call:?} (by the flusher) failed: {met:?}");
    }
}

#[test]
fn an_error_of_the_flusher_reaches_who_waits_and_every_later_call() {
    let disk = SimDisk::default();
    let mut store = Store::new(disk.clone(), 6, None).unwrap();
    store.transaction(End::Barrier).unwrap();
    disk.stick(true);
    let begun = disk.syncs_begun();
    store.transaction(End::Checkpoint).unwrap();
    disk.wait_for_sync_to_begin(begun + 1);
    disk.fail(0, libc::EIO);
    disk.stick(false);
    let checkpoint = store.waiting.pop_front().unwrap();
    let failure = ends("a checkpoint".into(), move || checkpoint.wait()).unwrap_err();
    assert_eq!(failure.call, "sync_data");
    let file = Arc::clone(&store.file);
    assert!(file.read(0, &mut [0; 16]).is_err());
    assert!(file.write(0, &[0; 16]).is_err());
    assert!(file.sync_data().is_err());
    assert!(file.set_len(0).is_err());
    ends("the close".into(), move || store.close());
}

/// The writer can be allocating blocks when a call of the flusher fails. That is the only call of
/// its that can still reach the disk, and all that follows it are answered with the error: no
/// length, no write and no sync gets there, and nothing counts as durable.
#[test]
fn a_growth_that_had_begun_makes_nothing_durable() {
    let disk = SimDisk::default();
    let file = super::OrderedFile::new(disk.clone(), Default::default(), SMALL);
    file.set_len(1 << 20).unwrap();
    disk.stick(true);
    file.begin_checkpoint().unwrap();
    file.write(0, &[1; 320]).unwrap();
    file.sync().unwrap();
    drop(super::super::EndsCheckpoint(&file));
    disk.wait_for_sync_to_begin(1);

    disk.stick_allocations(true);
    let (done, grown) = channel();
    let writer = Arc::clone(&file);
    let writer = std::thread::spawn(move || {
        done.send(writer.set_len(2 << 20).is_ok()).unwrap();
        // The growth's own sync, and what a commit would do.
        let sync = || writer.sync_data().is_err();
        sync() && writer.write(0, &[2; 320]).is_err() && sync() && writer.set_len(3 << 20).is_err()
    });
    while file.state.lock().growing.is_none() {
        std::thread::yield_now();
    }
    disk.fail(0, libc::EIO);
    disk.stick(false);
    file.wait_for_sync(file.state.lock(), 1).unwrap_err();
    disk.stick_allocations(false);
    assert!(grown.recv().unwrap(), "it had passed the check before the error");
    assert!(writer.join().unwrap(), "a call after the error was taken");
    assert!(file.next_checkpoint().is_none());
    assert_eq!(file.state.lock().durable, 0);
    file.close().unwrap();
    let mut journal = disk.journal();
    let failed = journal.iter().position(|op| matches!(op, Op::Failed("sync", true))).unwrap();
    assert_eq!(journal.split_off(failed + 1), [Op::Allocate(1 << 20, 2 << 20, true)]);
}

/// An error that somebody else met stops the flusher too.
#[test]
fn nothing_is_written_after_an_error_of_another_call() {
    let disk = SimDisk::default();
    let health = Arc::new(crate::health::StorageHealth::default());
    let file = super::OrderedFile::new(disk.clone(), Arc::clone(&health), SMALL);
    file.set_len(1 << 20).unwrap();
    disk.stick(true);
    file.begin_checkpoint().unwrap();
    file.write(0, &[1; 320]).unwrap();
    file.sync().unwrap();
    drop(super::super::EndsCheckpoint(&file));
    file.write(4096, &[2; 4096]).unwrap();
    file.set_len(2 << 20).unwrap();
    disk.wait_for_sync_to_begin(1);
    let from = disk.calls();
    health.record("read", &std::io::Error::from_raw_os_error(libc::EIO));
    disk.stick(false);
    // Waits for the flusher to end.
    file.close().unwrap();
    let after = disk.journal().split_off(from);
    assert!(matches!(after[..], [Op::Sync { .. }]), "{after:?}");
}

#[test]
fn a_flusher_that_panics_is_an_error_of_the_storage() {
    let disk = SimDisk::default();
    let mut store = Store::new(disk.clone(), 7, None).unwrap();
    store.transaction(End::Barrier).unwrap();
    disk.panic_at_the_next_sync();
    store.transaction(End::Checkpoint).unwrap();
    let checkpoint = store.waiting.pop_front().unwrap();
    let failure = ends("a checkpoint".into(), move || checkpoint.wait()).unwrap_err();
    assert!(failure.error.contains("panicked"), "{failure:?}");
    ends("the close".into(), move || store.close());
}

/// A disk without room for a whole step: the file grows as redb alone would let it, what is left can
/// be used, and it says that a commit has to be durable here before it is acknowledged. Such a
/// commit fails when the disk is full. With a checkpoint on its way or without one.
#[test]
fn a_file_grows_without_blocks_on_a_disk_that_has_no_room_for_them() {
    for checkpoint in [false, true] {
        let disk = SimDisk::default();
        let mut store = Store::new(disk.clone(), LARGE_CACHE, None).unwrap();
        store.puts_and_removes(300, 0, End::Barrier).unwrap();
        assert!(store.file.fully_allocated());
        let len = store.file.len().unwrap();
        // Some room, and not enough for the file to double.
        disk.room(Some(len + len / 2));
        if checkpoint {
            disk.stick(true);
            store.puts_and_removes(0, 1, End::Checkpoint).unwrap();
        }
        while store.file.len().unwrap() == len {
            store.puts_and_removes(5, 0, End::NoFlush).unwrap();
        }
        assert!(!store.file.fully_allocated() && store.file.can_allocate());
        disk.stick(false);

        // Until the disk is full.
        let full = (0..200).find_map(|_| store.puts_and_removes(8, 0, End::Barrier).err());
        assert!(full.is_some(), "it fitted in");
        assert_eq!(store.file.health.failed().unwrap().kind, std::io::ErrorKind::StorageFull);
        let durable = disk.reported(disk.calls());
        assert!(durable > 1, "nothing could be written to what was left");
        store.close();

        // With room again, the next process finds what was durable and allocates the rest.
        let left = disk.after_a_kill(disk.calls());
        let mut next = Store::after_a_kill(&store, left.clone(), 8).unwrap();
        assert!(next.states.len() as u64 > durable, "commit {durable} is gone");
        assert!(!next.file.fully_allocated(), "nobody has looked yet");
        next.file.allocate_holes().unwrap();
        assert!(next.file.fully_allocated() && left.has_its_blocks());
        next.transaction(End::Barrier).unwrap();
    }
}

/// The holes that a full disk left are looked at again when the file grows.
#[test]
fn a_file_that_grows_gets_the_blocks_that_were_missing() {
    let disk = SimDisk::default();
    let mut store = Store::new(disk.clone(), LARGE_CACHE, None).unwrap();
    store.transaction(End::Barrier).unwrap();
    disk.room(Some(store.file.len().unwrap()));
    // Without a flush, which would find the disk full.
    let grow = |store: &mut Store| {
        let len = store.file.len().unwrap();
        while store.file.len().unwrap() == len {
            store.puts_and_removes(20, 0, End::NoFlush).unwrap();
        }
    };
    grow(&mut store);
    assert!(!store.file.fully_allocated() && !disk.has_its_blocks());
    disk.room(None);
    grow(&mut store);
    assert!(store.file.fully_allocated() && disk.has_its_blocks());
}

/// A filesystem without the call is told apart from a disk without room, and grows its file.
#[test]
fn a_filesystem_that_allocates_nothing_is_an_answer_of_its_own() {
    let disk = SimDisk::default();
    disk.cannot_allocate();
    let mut store = Store::new(disk, 8, None).unwrap();
    store.run(20).unwrap();
    assert!(!store.file.fully_allocated() && !store.file.can_allocate());
    store.check().unwrap();
}

#[test]
fn a_transaction_of_another_database_is_no_checkpoint() {
    let store = Store::new(SimDisk::default(), 9, None).unwrap();
    let other = Store::new(SimDisk::default(), 9, None).unwrap();
    let txn = other.db.as_ref().unwrap().begin_write().unwrap();
    assert!(store.file.next_checkpoint().unwrap().commit(txn, ()).is_err());
    assert!(store.file.health.failed().is_some());
}
