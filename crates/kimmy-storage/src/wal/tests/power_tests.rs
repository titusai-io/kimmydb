//! The power is cut at every point of a workload, and images that could be left are opened. What
//! each has to show: no refusal, every acknowledged commit, and a state that some number of the
//! commits made.
//!
//! A test layer that finds nothing proves nothing, so the last tests here break a rule on
//! purpose and hold the layer to finding it.

use super::*;
use disk::Image;
use store::{Broken, Store, cut_everywhere, judge};

/// Small enough that a few commits take the ring around.
const TINY: Shape = Shape { segment_bytes: 4 * BLOCK as u64, segments: 2, max_payload: 9000 };

const MODES: [WriteMode; 2] = [WriteMode::Direct, WriteMode::Synced];

fn takes(disk: &Disk, mode: WriteMode) {
    if mode == WriteMode::Synced {
        disk.fail(Call::DirectOpen, 0, libc::EINVAL);
    }
}

/// A new store, and how many calls were made before its first start.
fn create(mode: WriteMode) -> (Store, usize) {
    let disk = Disk::default();
    takes(&disk, mode);
    disk.create(disk::DB).unwrap();
    WalDir::sync(&disk).unwrap();
    let from = disk.cuts() - 1;
    let store = Store::open(&disk, TINY).unwrap();
    assert_eq!(store.log.mode(), mode);
    (store, from)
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

fn every_choice(disk: &Disk, cut: usize) -> Vec<Image> {
    disk.images(cut, 6, cut as u64 * 2_654_435_761)
}

fn shredded(disk: &Disk, cut: usize) -> Vec<Image> {
    disk.shredded(cut, 24, cut as u64 + 1)
}

/// From the first start of the store on, so while its ring is made too.
#[test]
fn a_power_cut_anywhere_loses_nothing_acknowledged() {
    for mode in MODES {
        let (mut store, from) = create(mode);
        workload(&mut store, 24);
        store.stop();
        for images in [every_choice, shredded] {
            let (seen, wrong) = cut_everywhere(&store, TINY, from, &images);
            assert_eq!(wrong, None, "{mode:?}");
            assert!(seen > 500, "{mode:?}: {seen} images");
        }
    }
}

/// The disk after a power cut in the middle of a frame, with whole frames before it, the last
/// commit that was acknowledged, and the history up to the cut.
fn after_a_cut(mode: WriteMode) -> (Image, u64, store::History) {
    let mut store = create(mode).0;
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

/// The start on this disk and two commits after it, then the power goes at every point of that.
/// The commits' numbers were used before, by commits that the crash took back.
fn a_start_loses_nothing(
    disk: &Disk,
    acknowledged: u64,
    before: &store::History,
    from: usize,
    images: &dyn Fn(&Disk, usize) -> Vec<Image>,
) -> usize {
    let mut second = Store::open(disk, TINY).unwrap_or_else(|e| panic!("{e}"));
    let recovered = second.history.len();
    second.commit(&payload(1000, 40));
    second.commit(&payload(1001, 5000));
    assert_eq!(before.get(recovered - 1), second.history.get(recovered - 1));
    let mut history = before[..recovered].to_vec();
    history.extend(&second.history[recovered..]);
    let mut seen = 0;
    for cut in from..disk.cuts() {
        let acknowledged = disk.acknowledged(cut).max(acknowledged);
        for image in images(disk, cut) {
            seen += 1;
            if let Err(e) = judge(&image, TINY, acknowledged, &history) {
                panic!("cut {cut}: {e}");
            }
        }
    }
    seen
}

/// The power goes again at every point of the start that follows a power cut: the old run is
/// read and applied, its ring taken for the new run, that one committed.
#[test]
fn a_power_cut_during_the_start_after_a_power_cut_loses_nothing() {
    for mode in MODES {
        let (image, acknowledged, history) = after_a_cut(mode);
        for images in [every_choice, shredded] {
            let disk = Disk::holding(&image);
            takes(&disk, mode);
            let seen = a_start_loses_nothing(&disk, acknowledged, &history, 0, &images);
            assert!(!disk.calls().contains(&Call::Allocate), "the ring is used again");
            assert!(seen > 80, "{mode:?}: {seen}");
        }
    }
}

/// The same from many first cuts, each with a few images, and with a third cut behind some.
#[test]
fn cut_upon_cut_loses_nothing() {
    let few = |disk: &Disk, cut: usize| disk.shredded(cut, 2, cut as u64 + 5);
    for mode in MODES {
        let (mut store, from) = create(mode);
        workload(&mut store, 12);
        for cut in from..store.disk.cuts() {
            let Some(image) = store.disk.shredded(cut, 1, cut as u64 + 9).pop() else { continue };
            let disk = Disk::holding(&image);
            takes(&disk, mode);
            a_start_loses_nothing(&disk, store.disk.acknowledged(cut), &store.history, 0, &few);
        }
    }
}

/// The process is killed at any point, so that the next one reads what is not on the disk yet,
/// and the power goes during the next start.
#[test]
fn a_kill_and_then_a_power_cut_lose_nothing() {
    let few = |disk: &Disk, cut: usize| {
        [
            disk.shredded(cut, 2, cut as u64 + 3),
            disk.images(cut, 1, 1).into_iter().take(3).collect(),
        ]
        .concat()
    };
    for mode in MODES {
        let (mut store, from) = create(mode);
        workload(&mut store, 12);
        store.stop();
        for cut in from..store.disk.cuts() {
            let disk = store.disk.killed(cut);
            takes(&disk, mode);
            let acknowledged = store.disk.acknowledged(cut);
            let from = disk.cuts() - 1;
            a_start_loses_nothing(&disk, acknowledged, &store.history, from, &few);
        }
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
        let mut store = create(mode).0;
        let from = store.disk.cuts() - 1;
        store.disk.lie(true);
        workload(&mut store, 6);
        let (_, wrong) = cut_everywhere(&store, TINY, from, &every_choice);
        let wrong = wrong.expect("the layer finds it");
        assert!(wrong.contains("was acknowledged and the store ends at"), "{wrong}");
    }
}

/// Control: segments are released when the checkpoint begins, and used again before its sync has
/// returned.
#[test]
fn a_segment_used_again_too_early_is_found() {
    for mode in MODES {
        let mut store = create(mode).0;
        let from = store.disk.cuts() - 1;
        for i in 0..6 {
            store.commit(&payload(i, 40));
        }
        store.log.release(6);
        store.commit(&payload(6, 40));
        store.checkpoint();
        let (_, wrong) = cut_everywhere(&store, TINY, from, &every_choice);
        let wrong = wrong.expect("the layer finds it");
        assert!(wrong.contains("neither in the commit log nor in the database file"), "{wrong}");
    }
}

/// Control: the database file names the new run before its segments are on the disk, in a new
/// ring and in one used again.
#[test]
fn a_run_committed_before_its_segments_are_synced_is_found() {
    for mode in MODES {
        let (image, acknowledged, history) = after_a_cut(mode);
        let mut no_ring = image.clone();
        no_ring.retain(|name, _| name == disk::DB);
        let applied = store::applied(&image);
        for (image, marked) in [(image, false), (no_ring, true)] {
            let disk = Disk::holding(&image);
            takes(&disk, mode);
            if marked {
                store::mark(&disk);
            }
            let from = disk.cuts() - 1;
            let store = Store::open_broken(&disk, TINY, Broken::SegmentsNotSynced).unwrap();
            let last = store.history.len() - 1;
            assert_eq!(store.history.last(), history.get(last));
            let acknowledged = if marked { applied } else { acknowledged };
            let wrong = (from..disk.cuts()).find_map(|cut| {
                let images = every_choice(&disk, cut);
                images.iter().find_map(|i| judge(i, TINY, acknowledged, &store.history).err())
            });
            let wrong = wrong.expect("the layer finds it");
            assert!(wrong.starts_with("refused"), "{wrong}");
        }
    }
}

/// Control: a killed process had said in the database file that no log is needed, and had not
/// synced it. A start that believes it writes over the log that the power cut brings back.
#[test]
fn a_store_that_is_not_synced_before_its_log_is_overwritten_is_found() {
    for mode in MODES {
        let mut store = create(mode).0;
        workload(&mut store, 6);
        let cut = store.disk.cuts();
        store.stop();
        // The mark is written, and its sync has not been made.
        let disk = store.disk.killed(cut);
        takes(&disk, mode);
        let from = disk.cuts() - 1;
        let _ = Store::open_broken(&disk, TINY, Broken::StoreNotSynced).unwrap();
        let wrong = (from..disk.cuts()).find_map(|cut| {
            let images = every_choice(&disk, cut);
            images.iter().find_map(|i| judge(i, TINY, 6, &store.history).err())
        });
        let wrong = wrong.expect("the layer finds it");
        assert!(wrong.starts_with("refused"), "{wrong}");
    }
}

/// Control: the commit that names the new run is not durable when frames are appended, so a power
/// cut takes the database file back to the mark. The commits behind it are refused and never
/// passed over, in a new ring and in one used again.
#[test]
fn a_log_used_before_its_run_is_durable_is_found_and_loses_nothing_unsaid() {
    for mode in MODES {
        let mut store = create(mode).0;
        workload(&mut store, 6);
        store.stop();
        let used = store.disk.now();
        let mut new = used.clone();
        new.retain(|name, _| name == disk::DB);
        for image in [new, used] {
            let disk = Disk::holding(&image);
            takes(&disk, mode);
            let mut store = Store::open_broken(&disk, TINY, Broken::RunNotSynced).unwrap();
            for i in 0..5 {
                store.commit(&payload(i, 40));
            }
            let mut refused = 0;
            for cut in 0..disk.cuts() {
                for image in every_choice(&disk, cut) {
                    let Err(e) = judge(&image, TINY, disk.acknowledged(cut), &store.history) else {
                        continue;
                    };
                    let says = "holds commits that the database file does not have, from commit 7";
                    assert!(e.starts_with("refused: ") && e.contains(says), "{cut}: {e}");
                    refused += 1;
                }
            }
            assert!(refused > 0, "the layer finds it");
        }
    }
}
