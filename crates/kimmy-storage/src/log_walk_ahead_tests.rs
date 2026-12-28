//! The walk of a first start finds the same whatever was read ahead of it, and every leaf it reads was asked for before it
//! came there, in few passes over the file.

use redb::{Database, ReadableDatabase, ReadableTable as _, ReadableTableMetadata as _};

use crate::Engine;
use crate::leaf_order::{BEFORE_CLIENTS, MOST, Most, Pace, Pages, plan};
use crate::leaf_order_tests::{Copy, a_store, in_the_file};
use crate::log_walk_ahead::Ahead;
use crate::tables::{OPLOG, OPLOG_ARRIVAL_SEQ};

const END: [u8; 64] = [0xff; 64];

/// Where the leaves of the two tables lie, by redb's own count of them.
fn leaves(store: &Database, file: &impl Pages) -> Vec<(u64, u64)> {
    let txn = store.begin_read().unwrap();
    let (rows, index) =
        (txn.open_table(OPLOG).unwrap(), txn.open_table(OPLOG_ARRIVAL_SEQ).unwrap());
    let range = (&[][..], &END[..]);
    let go_on = &mut || true;
    let of_rows = plan::<&'static [u8], &'static [u8]>(file, "oplog", range, MOST, go_on).unwrap();
    let of_index =
        plan::<&'static [u8], u64>(file, "oplog_arrival_seq", range, MOST, go_on).unwrap();
    assert_eq!(of_rows.len() as u64, rows.stats().unwrap().leaf_pages(), "the oplog's leaves");
    assert_eq!(of_index.len() as u64, index.stats().unwrap().leaf_pages(), "the index's leaves");
    assert!(of_index.len() > 20 && of_rows.len() > 200, "premise: leaves enough");
    let both = [of_rows.lies(), of_index.lies()].concat();
    both.into_iter().map(|(at, len, _)| (at, len)).collect()
}

/// The leaves of which the first or the last byte is in no read of `asked`.
fn not_asked_for(leaves: &[(u64, u64)], asked: &[(u64, u64)]) -> Vec<(u64, u64)> {
    let there = |byte: u64| asked.iter().any(|(from, long)| (*from..from + long).contains(&byte));
    leaves.iter().filter(|(at, len)| !there(*at) || !there(at + len - 1)).copied().collect()
}

/// A store as a start finds it, which no engine is over yet, and what its file holds.
fn a_store_at_rest(rows: usize) -> (Database, Vec<u8>, tempfile::TempDir) {
    let (e, _, _, dir) = a_store(rows);
    drop(e);
    let path = dir.path().join("kimmy.redb");
    let store = Database::open(&path).unwrap();
    let bytes = std::fs::read(&path).unwrap();
    (store, bytes, dir)
}

#[test]
fn every_leaf_is_asked_for_before_the_walk_is_there_and_in_the_order_of_the_file() {
    let (e, ..) = a_store(6_000);
    in_the_file(&e);
    let leaves = leaves(e.db(), &Copy::of(&e));
    let all: u64 = leaves.iter().map(|(_, len)| len).sum();

    let gaps = |gap| Pace { gap, ..BEFORE_CLIENTS };
    for (parts, bytes, gap) in
        [(1, u64::MAX, 0), (5, all / 5, 0), (1, u64::MAX, 8 << 10), (5, all / 5, 8 << 10)]
    {
        let copy = Copy::of(&e);
        let mut ahead = Ahead::by(&copy, Most { bytes, ..MOST }, gaps(gap));
        let txn = e.db().begin_read().unwrap();
        for row in txn.open_table(OPLOG).unwrap().iter().unwrap() {
            ahead.reach(row.unwrap().0.value());
        }
        let stretches = ahead.stretches;
        assert!((parts.min(3)..=parts + 1).contains(&stretches), "{stretches} for {parts}");
        let asked = copy.ahead.borrow();
        assert_eq!(not_asked_for(&leaves, &asked), []);
        // Once each, but for a few at the seams, and the branches over them.
        let asked_for: u64 = asked.iter().map(|(_, len)| len).sum();
        let between: u64 = {
            let mut lie = leaves.clone();
            lie.sort_unstable();
            let gaps = lie.windows(2).map(|two| two[1].0 - (two[0].0 + two[0].1));
            gaps.filter(|between| *between <= gap).sum()
        };
        assert!(gap == 0 || between > 0, "premise: gaps of up to {gap} bytes");
        assert!(asked_for < all + between + all / 5, "{asked_for} bytes for {all}");
        if parts == 1 {
            // Only what is farther apart is another read, but for a long run, which takes several.
            let mut lie = leaves.clone();
            lie.sort_unstable();
            let apart = lie.windows(2).filter(|two| two[1].0 > two[0].0 + two[0].1 + gap).count();
            let long = usize::try_from((all + between) / (128 << 10)).unwrap();
            assert!(asked.len() <= apart + 1 + long + 40, "{} reads, {apart} apart", asked.len());
        }
        let back = asked.windows(2).filter(|two| two[1].0 < two[0].0).count();
        assert!(back <= 8 * stretches, "{back} times back in the file in {stretches} stretches");
    }
}

#[test]
fn the_walk_finds_the_same_whatever_the_file_says() {
    let (store, bytes, _dir) = a_store_at_rest(3_000);
    let walked = |file: &Copy| {
        let (raised, walk, differs) =
            Engine::rebuild_version_vector_if_stale(&store, file).unwrap();
        (raised, walk.rows, walk.logical_bytes, differs)
    };
    let sound = walked(&Copy::holding(bytes.clone()));
    assert!(!sound.0 && !sound.3 && sound.1 > 3_000, "premise: {sound:?}");
    assert_eq!(walked(&Copy::holding(Vec::new())), sound, "no file");
    assert_eq!(walked(&Copy::holding(vec![0xff; bytes.len()])), sound, "a file of anything");
    let half = bytes[..bytes.len() / 2].to_vec();
    assert_eq!(walked(&Copy::holding(half)), sound, "half of it");
    // One byte in each page of the file but the header, a different one each time.
    for shift in [0, 5, 77, 1_000] {
        let mut damaged = bytes.clone();
        (4_096 + shift..damaged.len()).step_by(4_096 * 3).for_each(|at| damaged[at] ^= 0x40);
        assert_eq!(walked(&Copy::holding(damaged)), sound, "damaged at {shift}");
    }
}

/// The walk of a start is the one that reads ahead, and a stop that was asked for ends that too.
#[test]
fn the_walk_of_a_start_reads_ahead_unless_it_is_to_stop() {
    let (store, bytes, _dir) = a_store_at_rest(3_000);
    let copy = Copy::holding(bytes);
    let leaves = leaves(&store, &copy);
    copy.ahead.take();
    Engine::rebuild_version_vector_if_stale(&store, &copy).unwrap();
    assert_eq!(not_asked_for(&leaves, &copy.ahead.take()), []);

    let stop = |asked| crate::open_progress::tests::THIS_THREAD_STOPS.with(|s| s.set(asked));
    stop(true);
    // Too few rows for the walk to ask by itself.
    let walked = Engine::rebuild_version_vector_if_stale(&store, &copy);
    stop(false);
    walked.unwrap();
    assert_eq!(copy.ahead.take(), []);
}
