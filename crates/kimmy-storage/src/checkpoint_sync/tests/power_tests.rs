//! What a power cut or a kill leaves of a store that makes checkpoints.

use std::ops::Range;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering::SeqCst};
use std::time::Duration;

use super::disk::{Op, SimDisk};
use super::{Broken, Failed, Rng, SMALL, Store, caught, contents, open};

/// Open what a power cut left. It must hold exactly what the store held after one of its commits,
/// and that no earlier one than the last that was reported durable.
fn recovers(store: &Store, image: Vec<u8>, reported: u64) -> Result<(), Failed> {
    caught(|| {
        let (db, _file) = open(&SimDisk::holding(image), SMALL, 8 << 20)?;
        let (last, hash) = contents(&db)?;
        if store.states.get(last as usize) != Some(&hash) {
            return Err(format!("not the state after commit {last}").into());
        }
        if last < reported {
            return Err(format!("commit {reported} was durable, and {last} is the last").into());
        }
        Ok(())
    })
}

/// Cut the power `cuts` times, at random points after the first `from` calls.
fn cut_power(store: &Store, from: usize, cuts: usize, rng: &mut Rng) -> Result<(), Failed> {
    for _ in 0..cuts {
        let cut = from + rng.below((store.disk.calls() - from) as u64 + 1) as usize;
        let image = store.disk.image(cut, rng);
        recovers(store, image, store.disk.reported(cut)).map_err(|e| format!("cut {cut}: {e}"))?;
    }
    Ok(())
}

/// What the runs together did, so that a pass is known to have met it.
#[derive(Default)]
struct Met {
    grown: AtomicUsize,
    grown_while_held: AtomicUsize,
    shrunk: AtomicUsize,
    checkpoints: AtomicUsize,
    refused: AtomicUsize,
    images: AtomicUsize,
}

impl Met {
    fn note(&self, journal: &[Op]) {
        let mut len = 0;
        for (i, op) in journal.iter().enumerate() {
            match op {
                Op::SetLen(to) => {
                    if *to < len { &self.shrunk } else { &self.grown }.fetch_add(1, SeqCst);
                    len = *to;
                }
                // The length follows at once where nothing is held.
                Op::Allocate(..) if !matches!(journal.get(i + 1), Some(Op::SetLen(_))) => {
                    self.grown_while_held.fetch_add(1, SeqCst);
                }
                _ => {}
            }
        }
    }
}

/// A run of a store with `cuts` power cuts, then a kill, another run, and as many cuts of that.
fn run(seed: u64, broken: Option<Broken>, cuts: usize, met: &Met) -> Result<(), Failed> {
    // Longer than some transactions take, and shorter than others.
    let longest_sync = Duration::from_millis(12);
    let mut rng = Rng(seed ^ 0x5EED);
    let disk = SimDisk::default();
    disk.slow(longest_sync, seed);
    let mut store = Store::new(disk, seed, broken)?;
    let made = store.disk.calls();
    caught(|| store.run(30))?;
    cut_power(&store, made, cuts, &mut rng)?;

    let killed_at = made + rng.below((store.disk.calls() - made) as u64) as usize;
    let disk = store.disk.after_a_kill(killed_at);
    disk.slow(longest_sync, seed);
    let mut next = caught(|| Store::after_a_kill(&store, disk, seed + 1))?;
    if next.states.len() as u64 <= store.disk.reported(killed_at) {
        return Err("a kill lost a durable commit".into());
    }
    caught(|| next.run(15))?;
    // From the kill on, so that some come while the next process opens the store.
    cut_power(&next, killed_at, cuts, &mut rng)?;

    for store in [&mut store, &mut next] {
        store.close();
        // The second one began with a file that this process had given no blocks.
        if store.file.fully_allocated() && !store.disk.has_its_blocks() {
            return Err("blocks are missing, and it says they are not".into());
        }
        met.note(&store.disk.journal());
        met.checkpoints.fetch_add(store.checkpoints, SeqCst);
        met.refused.fetch_add(store.refused, SeqCst);
        recovers(store, store.disk.now(), store.states.len() as u64 - 1)
            .map_err(|e| format!("after a clean close: {e}"))?;
    }
    met.images.fetch_add(2 * cuts, SeqCst);
    Ok(())
}

/// Run the seeds on a few threads until one fails, and say which and how.
fn first_failure(
    seeds: Range<u64>,
    broken: Option<Broken>,
    cuts: usize,
    met: &Met,
) -> Option<String> {
    let next = AtomicU64::new(seeds.start);
    let failure = parking_lot::Mutex::new(None);
    std::thread::scope(|scope| {
        for _ in 0..4 {
            scope.spawn(|| {
                while failure.lock().is_none() {
                    let seed = next.fetch_add(1, SeqCst);
                    if seed >= seeds.end {
                        return;
                    }
                    if let Err(e) = run(seed, broken, cuts, met) {
                        *failure.lock() = Some(format!("seed {seed}: {e}"));
                    }
                }
            });
        }
    });
    failure.into_inner()
}

fn no_cut_loses_anything(seeds: Range<u64>, cuts: usize) {
    let met = Met::default();
    assert_eq!(first_failure(seeds, None, cuts, &met), None);
    let count = |n: &AtomicUsize| n.load(SeqCst);
    println!(
        "{} images; {} checkpoints, {} refused; grown {} times, {} of them held back; shrunk {}",
        count(&met.images),
        count(&met.checkpoints),
        count(&met.refused),
        count(&met.grown),
        count(&met.grown_while_held),
        count(&met.shrunk)
    );
    for (what, n) in [
        ("refused", &met.refused),
        ("grown", &met.grown),
        ("grown held", &met.grown_while_held),
        ("shrunk", &met.shrunk),
    ] {
        assert!(count(n) > 0, "nothing was {what}");
    }
}

#[test]
fn a_power_cut_leaves_a_prefix_of_the_commits_with_every_durable_checkpoint() {
    no_cut_loses_anything(0..12, 10);
}

/// The same with many more seeds.
#[test]
#[ignore = "minutes; run it by name after a change to this module or to redb"]
fn many_power_cuts_leave_a_prefix_of_the_commits() {
    no_cut_loses_anything(1_000..1_600, 40);
}

/// Each rule, broken, is noticed by the test above.
#[test]
fn a_broken_rule_is_noticed() {
    for broken in [Broken::Unordered, Broken::SignalsEarly, Broken::ReadsMissWhatIsHeld] {
        let noticed = first_failure(0..60, Some(broken), 10, &Met::default());
        println!("{broken:?}: {noticed:?}");
        assert!(noticed.is_some(), "{broken:?} was not noticed");
    }
}
