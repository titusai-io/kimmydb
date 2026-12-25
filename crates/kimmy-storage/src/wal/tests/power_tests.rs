//! The power is cut at every point of a workload, and every image that could be left is opened.
//! What each has to show: no refusal, every acknowledged commit, and a state that some number of
//! the commits made.
//!
//! A test layer that finds nothing proves nothing, so the last tests here break a rule on
//! purpose and hold the layer to finding it.

use super::*;
use store::{Store, cut_everywhere, judge};

/// Small enough that a few commits take the ring around.
const TINY: Shape = Shape { segment_bytes: 4 * BLOCK as u64, segments: 2, max_payload: 9000 };

fn create(mode: WriteMode, shape: Shape) -> Store {
    let disk = Disk::default();
    if mode == WriteMode::Synced {
        disk.fail(Call::DirectOpen, 0, libc::EINVAL);
    }
    disk.create("db").unwrap();
    disk.sync().unwrap();
    let store = Store::open(&disk, shape).unwrap();
    assert_eq!(store.log.mode(), mode);
    store
}

/// Commits of one to three blocks, checkpoints and barriers, over several laps.
fn workload(store: &mut Store, commits: u64) {
    for i in 0..commits {
        let size = [40, 5000, 300, 8500, 0][(i % 5) as usize];
        if i % 11 == 7 {
            store.barrier(&payload(i, 40));
        } else {
            store.commit(&payload(i, size));
        }
        if i % 4 == 3 {
            store.checkpoint();
        }
    }
}

const MODES: [WriteMode; 2] = [WriteMode::Direct, WriteMode::Synced];

#[test]
fn a_power_cut_anywhere_loses_nothing_acknowledged() {
    for mode in MODES {
        let mut store = create(mode, TINY);
        let from = store.disk.cuts() - 1;
        workload(&mut store, 24);
        let (images, wrong) = cut_everywhere(&store, TINY, from);
        assert_eq!(wrong, None, "{mode:?}");
        assert!(images > 200, "{mode:?}: {images} images");
    }
}

/// The disk after a power cut in the middle of a frame, with whole frames before it, the last
/// commit that was acknowledged, and the history up to the cut.
fn after_a_cut(mode: WriteMode) -> (disk::Image, u64, store::History) {
    let mut store = create(mode, TINY);
    workload(&mut store, 6);
    for cut in (0..store.disk.cuts()).rev() {
        for image in store.disk.images(cut, 7, 1) {
            let applied = store::applied(&image);
            let (frames, torn) = read(&Disk::holding(&image), &store.run, applied).unwrap();
            if !frames.is_empty() && torn.is_some() {
                return (image, store.disk.acknowledged(cut), store.history);
            }
        }
    }
    panic!("no image ends in a torn frame");
}

/// The power goes again at every point of the start that follows a power cut: the old run is
/// read, the new one prepared and committed, the old one removed. And again while commits are
/// made in the new run, whose numbers the old one has used.
#[test]
fn a_power_cut_during_the_start_after_a_power_cut_loses_nothing() {
    for mode in MODES {
        let (image, acknowledged, mut history) = after_a_cut(mode);
        let disk = Disk::holding(&image);
        if mode == WriteMode::Synced {
            disk.fail(Call::DirectOpen, 0, libc::EINVAL);
        }
        let mut second = Store::open(&disk, TINY).unwrap();
        let recovered = second.history.len();
        assert!(recovered < history.len(), "a number is used twice");
        second.commit(&payload(1000, 40));
        second.commit(&payload(1001, 5000));
        history.truncate(recovered);
        history.extend(&second.history[recovered..]);
        let mut seen = 0;
        for cut in 0..disk.cuts() {
            let acknowledged = disk.acknowledged(cut).max(acknowledged);
            for image in disk.images(cut, 6, cut as u64 + 77) {
                if let Err(e) = judge(&image, TINY, acknowledged, &history) {
                    panic!("{mode:?}, cut {cut}: {e}");
                }
                seen += 1;
            }
        }
        assert!(seen > 200, "{mode:?}: {seen}");
    }
}

/// Opening a recovered store once more changes nothing.
#[test]
fn a_second_start_finds_what_the_first_one_did() {
    for mode in MODES {
        let (image, acknowledged, history) = after_a_cut(mode);
        let once = judge(&image, TINY, acknowledged, &history).unwrap();
        let twice = Store::open(&once.disk, TINY).unwrap();
        assert_eq!(twice.history.last(), once.history.last());
        assert_eq!(twice.history.len(), once.history.len());
    }
}

/// Control: the append's sync does nothing, with either way of writing.
#[test]
fn an_append_that_is_not_synced_is_found() {
    for mode in MODES {
        let mut store = create(mode, TINY);
        let from = store.disk.cuts() - 1;
        store.disk.lie(true);
        workload(&mut store, 6);
        let (_, wrong) = cut_everywhere(&store, TINY, from);
        let wrong = wrong.expect("the layer finds it");
        assert!(wrong.contains("was acknowledged and the store ends at"), "{wrong}");
    }
}

/// Control: segments are released when the checkpoint begins, and used again before its sync has
/// returned.
#[test]
fn a_segment_used_again_too_early_is_found() {
    for mode in MODES {
        let mut store = create(mode, TINY);
        let from = store.disk.cuts() - 1;
        for i in 0..6 {
            store.commit(&payload(i, 40));
        }
        store.log.release(6);
        store.commit(&payload(6, 40));
        store.checkpoint();
        let (_, wrong) = cut_everywhere(&store, TINY, from);
        let wrong = wrong.expect("the layer finds it");
        assert!(wrong.contains("neither in the commit log nor in the database file"), "{wrong}");
    }
}

/// Control: the database file names the new run before its segments are on the disk.
#[test]
fn a_run_committed_before_its_segments_are_synced_is_found() {
    for mode in MODES {
        let (image, acknowledged, history) = after_a_cut(mode);
        let disk = Disk::holding(&image);
        if mode == WriteMode::Synced {
            disk.fail(Call::DirectOpen, 0, libc::EINVAL);
        }
        let store = Store::open_on(&disk, TINY, true).unwrap();
        assert_eq!(store.history.last(), history.get(store.history.len() - 1));
        let wrong = (0..disk.cuts()).find_map(|cut| {
            let images = disk.images(cut, 6, cut as u64);
            images.iter().find_map(|i| judge(i, TINY, acknowledged, &store.history).err())
        });
        let wrong = wrong.expect("the layer finds it");
        assert!(wrong.starts_with("refused"), "{wrong}");
    }
}
