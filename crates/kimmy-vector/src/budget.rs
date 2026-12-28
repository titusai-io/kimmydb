//! What the vector graphs and the packed copies hold of `vector.index_cache.max_bytes` (ADR-316).
//!
//! Every byte that counts belongs to a [`Room`], which is kept beside what takes the memory and is dropped after it. So the
//! sum is right whichever way that ends: evicted, replaced, given up, or lost with a search that failed or panicked. A packed
//! copy has its room **before** the memory is asked for ([`Room::take`]), and gets none past the bound: that is what holds
//! however many searches pack at the same time. A graph is counted when it is installed, or before it is read from its
//! snapshot, and is let in whatever it takes, because no search is refused over memory ([`Room::for_a_graph`]). Whoever packs
//! at that moment gives way ([`Budget::exceeded`]).

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

/// The bound of a cache, and what is held of it.
#[derive(Debug)]
pub(crate) struct Budget {
    /// Zero is no bound.
    max: AtomicU64,
    graphs: AtomicUsize,
    packed: AtomicUsize,
}

impl Budget {
    pub(crate) fn new(max: u64) -> Arc<Self> {
        Arc::new(Self {
            max: AtomicU64::new(max),
            graphs: AtomicUsize::new(0),
            packed: AtomicUsize::new(0),
        })
    }

    pub(crate) fn set(&self, max: u64) {
        self.max.store(max, Ordering::Relaxed);
    }

    /// The bound as it was set, zero for none.
    pub(crate) fn setting(&self) -> u64 {
        self.max.load(Ordering::Relaxed)
    }

    /// The bound as a number to compare with.
    pub(crate) fn max(&self) -> usize {
        match self.setting() {
            0 => usize::MAX,
            max => usize::try_from(max).unwrap_or(usize::MAX),
        }
    }

    /// The graphs that are resident or being read from a snapshot.
    pub(crate) fn graphs(&self) -> usize {
        self.graphs.load(Ordering::Relaxed)
    }

    /// Those and the packed copies: the resident ones, those being packed, and those evicted while a search still read them.
    pub(crate) fn held(&self) -> usize {
        self.graphs().saturating_add(self.packed.load(Ordering::Relaxed))
    }

    /// Whether more is held than the bound allows, as after a graph came in.
    pub(crate) fn exceeded(&self) -> bool {
        self.held() > self.max()
    }
}

/// Some bytes of a [`Budget`], given back when this is dropped.
#[derive(Debug)]
pub(crate) struct Room {
    budget: Arc<Budget>,
    of: fn(&Budget) -> &AtomicUsize,
    bytes: usize,
}

impl Room {
    /// Room for a packed copy: none yet.
    pub(crate) fn for_a_copy(budget: &Arc<Budget>) -> Self {
        Self { budget: Arc::clone(budget), of: |b| &b.packed, bytes: 0 }
    }

    /// Room for a graph of `bytes`, whatever is held.
    pub(crate) fn for_a_graph(budget: &Arc<Budget>, bytes: usize) -> Self {
        budget.graphs.fetch_add(bytes, Ordering::Relaxed);
        Self { budget: Arc::clone(budget), of: |b| &b.graphs, bytes }
    }

    pub(crate) fn bytes(&self) -> usize {
        self.bytes
    }

    /// `bytes` more, unless all that is held would then pass the bound. In one step, so two that ask at the same time
    /// cannot both be given what is left.
    pub(crate) fn take(&mut self, bytes: usize) -> bool {
        let (max, graphs) = (self.budget.max(), self.budget.graphs());
        let more =
            |held: usize| held.checked_add(bytes).filter(|held| held.saturating_add(graphs) <= max);
        let taken =
            (self.of)(&self.budget).try_update(Ordering::Relaxed, Ordering::Relaxed, more).is_ok();
        if taken {
            self.bytes += bytes;
        }
        taken
    }

    /// Give back all but `bytes`.
    pub(crate) fn keep(&mut self, bytes: usize) {
        let kept = self.bytes.min(bytes);
        (self.of)(&self.budget).fetch_sub(self.bytes - kept, Ordering::Relaxed);
        self.bytes = kept;
    }
}

impl Drop for Room {
    fn drop(&mut self) {
        self.keep(0);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn room_is_taken_up_to_the_bound_and_given_back_however_it_ends() {
        let budget = Budget::new(100);
        let mut a = Room::for_a_copy(&budget);
        let mut b = Room::for_a_copy(&budget);
        assert!(a.take(60) && !b.take(41) && b.take(40), "to the last byte and no further");
        assert_eq!((a.bytes(), b.bytes(), budget.held()), (60, 40, 100));
        a.keep(10);
        assert_eq!((a.bytes(), budget.held()), (10, 50));
        a.keep(20);
        assert_eq!(a.bytes(), 10, "keeping is never taking");
        drop(b);
        let graph = Room::for_a_graph(&budget, 95);
        assert_eq!((budget.graphs(), budget.held()), (95, 105));
        assert!(budget.exceeded() && !a.take(1));
        let failed = std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || {
            let _held = a;
            panic!("as a search might");
        }));
        assert!(failed.is_err() && !budget.exceeded());
        drop(graph);
        assert_eq!(budget.held(), 0);
        budget.set(0);
        assert!(Room::for_a_copy(&budget).take(usize::MAX / 2), "zero is no bound");
        assert_eq!((budget.setting(), budget.held()), (0, 0));
    }

    #[test]
    fn many_that_take_at_the_same_time_never_pass_the_bound() {
        let budget = Budget::new(1_000);
        let most = AtomicUsize::new(0);
        std::thread::scope(|scope| {
            for by in 1..=8_usize {
                let (budget, most) = (&budget, &most);
                scope.spawn(move || {
                    for _ in 0..2_000 {
                        let mut room = Room::for_a_copy(budget);
                        while room.take(by * 7) {
                            let held = budget.held();
                            assert!(held <= 1_000, "{held}");
                            most.fetch_max(held, Ordering::Relaxed);
                        }
                    }
                });
            }
        });
        assert!(most.load(Ordering::Relaxed) <= 1_000 && budget.held() == 0);
        assert!(most.load(Ordering::Relaxed) > 900, "and they do use it");
    }
}
