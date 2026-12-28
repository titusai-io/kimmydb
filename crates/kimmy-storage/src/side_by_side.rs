//! A calculation over the entries of a window, done on a few threads at once (ADR-312).
//!
//! For what depends on one entry alone and touches no table: proving a peer's entry a fresh insert, and building again the
//! merge state that a row leaves out. Nothing here waits for anything but the processor, and the threads end with the call.

/// What one call takes at least, its own thread among them, where the processors are there: with fewer, a window's
/// calculation is what a pull waits for.
const THREADS_AT_LEAST: usize = 4;
/// What makes a thread worth its start: at some 5 us an item, ten times what the start costs.
const ITEMS_EACH: usize = 64;

/// `one` of each of `items`, in their order.
pub(crate) fn each<T: Sync, R: Send>(items: &[T], one: impl Fn(&T) -> R + Sync) -> Vec<R> {
    static THREADS: std::sync::LazyLock<usize> = std::sync::LazyLock::new(|| {
        threads(std::thread::available_parallelism().map_or(1, usize::from))
    });
    on(items, one, THREADS.min(items.len() / ITEMS_EACH))
}

/// The most threads one call takes on a node with so many processors: half of them, which leaves the others to its
/// clients. It grows with the node, so that no size of machine is built in; what ends it is the length of a window.
fn threads(processors: usize) -> usize {
    (processors / 2).max(THREADS_AT_LEAST.min(processors))
}

fn on<T: Sync, R: Send>(items: &[T], one: impl Fn(&T) -> R + Sync, threads: usize) -> Vec<R> {
    if threads < 2 || items.is_empty() {
        return items.iter().map(one).collect();
    }
    let one = &one;
    let mut parts = items.chunks(items.len().div_ceil(threads));
    let own = parts.next().unwrap_or_default();
    std::thread::scope(|scope| {
        let others: Vec<_> = parts
            .map(|part| {
                let work = move || part.iter().map(one).collect::<Vec<R>>();
                // A thread that cannot be had is no failure: its part is done here.
                // UNSUPERVISED: it ends within this call, which joins it and passes its panic on to the caller.
                let thread = std::thread::Builder::new().spawn_scoped(scope, work).ok();
                (part, thread)
            })
            .collect();
        let mut done: Vec<R> = own.iter().map(one).collect();
        for (part, thread) in others {
            match thread.map(|thread| thread.join()) {
                Some(Ok(more)) => done.extend(more),
                Some(Err(panic)) => std::panic::resume_unwind(panic),
                None => done.extend(part.iter().map(one)),
            }
        }
        done
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn each_item_is_done_once_and_in_its_place() {
        for n in [0_usize, 1, 2, 3, 7, 63, 64, 128, 129, 1_024] {
            let items: Vec<usize> = (0..n).collect();
            let expected: Vec<usize> = items.iter().map(|i| i * 3).collect();
            for threads in 0..=5 {
                let calls = std::sync::atomic::AtomicUsize::new(0);
                let done = on(
                    &items,
                    |i| {
                        calls.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                        i * 3
                    },
                    threads,
                );
                assert_eq!(done, expected, "{n} items on {threads}");
                assert_eq!(calls.into_inner(), n);
            }
            assert_eq!(each(&items, |i| i * 3), expected);
        }
    }

    #[test]
    fn a_larger_node_uses_more_of_its_processors() {
        let of = [(1, 1), (2, 2), (3, 3), (4, 4), (8, 4), (10, 5), (16, 8), (64, 32), (192, 96)];
        for (processors, expected) in of {
            assert_eq!(threads(processors), expected, "of {processors}");
        }
    }

    #[test]
    fn a_panic_in_one_of_the_threads_is_the_callers() {
        let items: Vec<usize> = (0..400).collect();
        let done = std::panic::catch_unwind(|| on(&items, |i| assert!(*i != 390, "the one"), 4));
        let said = done.expect_err("it panicked");
        assert_eq!(said.downcast_ref::<&str>(), Some(&"the one"));
    }
}
