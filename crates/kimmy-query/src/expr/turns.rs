//! The memory of expressions of a node, which requests that need most of it have one after the
//! other (ADR-314).
//!
//! The pool of the aggregations refuses the youngest request once it is full (ADR-269). What an
//! expression holds is given back in a moment, so here the others wait instead, and what each may
//! draw meanwhile keeps two that wait from waiting for each other:
//!
//! - The **oldest** request draws whatever there is. Half of the memory is for it alone.
//! - The **others** share the other half. Up to half of that anybody draws, and beyond it a
//!   request only while it then has no more than an eighth of what is left of it. So one that
//!   needs little is not held up, and one that needs much waits for its turn with little in hand.
//! - The oldest can be short all the same, when it needs more than its half. Where every other
//!   request waits as well, the youngest that has something is **refused**.
//! - A request that needs little, a sixty-fourth of the memory at the most, is among the others and
//!   has no place in the order until it needs more or has to wait. So one that runs for long and
//!   keeps a little in hand does not take the half that is for the oldest.
//! - A request that has waited as long as it may, all its waits together, takes what there is or is
//!   refused.

use std::collections::BTreeMap;
use std::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

use kimmy_core::{Error, Result, deadline};

/// The longest a waiting request sleeps before it looks at its deadline again; what another gives
/// back wakes it sooner.
const SLICE: Duration = Duration::from_millis(5);

/// What it is that a request holds, in a refusal.
const WHAT: &str = "the values in hand";
const SETTING: &str = "aggregate.expression_memory_bytes";

/// An amount of memory that is given in turn.
#[derive(Debug)]
pub(crate) struct Turns {
    cap: usize,
    state: Mutex<State>,
    freed: Condvar,
}

#[derive(Debug, Default)]
struct State {
    used: usize,
    /// The number of the request that came last.
    last: u64,
    /// The requests that hold more than a little or wait, in the order they came to.
    requests: BTreeMap<u64, Request>,
}

#[derive(Debug, Default)]
struct Request {
    held: usize,
    /// How much more it waits for; nothing while it goes on.
    wants: usize,
}

impl State {
    /// Whether `request` may have `more` bytes, and hold `own` in all. One without a place in the
    /// order may only need little.
    fn grants(&self, cap: usize, request: Option<u64>, more: usize, own: usize) -> bool {
        let used = self.used.saturating_add(more);
        let first = self.requests.first_key_value();
        if request.is_some() && first.is_none_or(|(oldest, _)| request <= Some(*oldest)) {
            return used <= cap;
        }
        // What all but the oldest then have, of the half that is theirs.
        let others = used - first.map_or(0, |(_, theirs)| theirs.held);
        let half = cap / 2;
        used <= cap
            && (request.is_some() || own <= little(cap))
            && (others <= half / 2 || (others <= half && own <= (half - others) / 8))
    }

    /// Whether `request`, which waits, is refused so that the oldest can go on.
    fn gives_way(&self, cap: usize, request: u64) -> bool {
        let Some((oldest, first)) = self.requests.first_key_value() else { return false };
        let youngest = self.requests.iter().rfind(|(_, of)| of.held > 0);
        *oldest != request
            && youngest.is_some_and(|(youngest, _)| *youngest == request)
            // What was given back may be enough, and the oldest has not looked yet.
            && first.wants > cap - self.used
            && self.requests.values().all(|of| of.wants > 0)
    }
}

/// What a request may hold of `cap` bytes without a place in the order. What a thread keeps when it
/// has given back what it had in hand for a document is less, on a member of 1 GB and more.
fn little(cap: usize) -> usize {
    cap / 64
}

impl Turns {
    pub(crate) fn new(cap: usize) -> Self {
        Turns { cap, state: Mutex::default(), freed: Condvar::new() }
    }

    pub(crate) fn cap(&self) -> usize {
        self.cap
    }

    /// The bytes that are drawn now.
    pub(crate) fn used(&self) -> usize {
        self.state().used
    }

    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Wake those that wait, if there are any: it is a system call.
    fn wake(&self, state: &State) {
        if state.requests.values().any(|of| of.wants > 0) {
            self.freed.notify_all();
        }
    }
}

/// What one request, on one thread, has drawn. It gives it back when it is dropped.
#[derive(Debug)]
pub(crate) struct Share {
    of: Arc<Turns>,
    held: usize,
    /// Its place in the order, if it has one, and how long it has waited there.
    number: Option<u64>,
    waited: Duration,
}

impl Share {
    pub(crate) fn new(of: Arc<Turns>) -> Self {
        Share { of, held: 0, number: None, waited: Duration::ZERO }
    }

    pub(crate) fn held(&self) -> usize {
        self.held
    }

    /// Draw `more` bytes: at once or when it is the request's turn, or be refused: at the deadline
    /// of the thread, or when it has waited `patience` since it came, all its waits together. A
    /// request that is refused has what it had.
    pub(crate) fn grow(&mut self, more: usize, patience: Duration) -> Result<()> {
        let of = Arc::clone(&self.of);
        let own = self.held.saturating_add(more);
        if own > of.cap {
            return Err(Error::ValueTooLarge {
                what: WHAT,
                bytes: own,
                max: of.cap,
                limit: format!(
                    "limit of {} bytes the expressions of a node may hold at once ({SETTING})",
                    of.cap
                ),
                remedy: "read a large field fewer times, or a smaller part of it; or raise \
                         aggregate.expression_memory_bytes",
            });
        }
        let mut state = of.state();
        let mut looked = Instant::now();
        loop {
            // Past its time it takes what there is.
            let late = self.waited >= patience;
            if state.grants(of.cap, self.number, more, own)
                || (late && self.number.is_some() && state.used.saturating_add(more) <= of.cap)
            {
                state.used += more;
                self.held = own;
                if let Some(number) = self.number {
                    state.requests.insert(number, Request { held: own, wants: 0 });
                }
                return Ok(());
            }
            let Some(number) = self.number else {
                // It needs more than a little, or has to wait: it has a place from here on.
                state.last += 1;
                self.number = Some(state.last);
                self.waited = Duration::ZERO;
                continue;
            };
            state.requests.insert(number, Request { held: self.held, wants: more });
            // The deadline first: where the wait reaches it, it is the answer.
            let ended = if deadline::requests_are_stopped() {
                Err(Error::DeadlineExceeded)
            } else {
                deadline::check()
            };
            let ended = ended.and_then(|()| {
                if !late && !state.gives_way(of.cap, number) {
                    return Ok(());
                }
                Err(Error::MemoryBusy {
                    what: WHAT,
                    bytes: more,
                    pool: of.cap,
                    in_use: state.used,
                    memory: "memory for expressions",
                    setting: SETTING,
                    remedy: "read a large field fewer times, or a smaller part of it",
                })
            });
            if let Err(refused) = ended {
                self.set(&mut state, self.held);
                return Err(refused);
            }
            let slice = SLICE.min(patience - self.waited);
            state = match of.freed.wait_timeout(state, slice) {
                Ok((state, _)) => state,
                Err(poisoned) => poisoned.into_inner().0,
            };
            let now = Instant::now();
            self.waited += now - looked;
            looked = now;
        }
    }

    /// Give `less` bytes back.
    pub(crate) fn shrink(&mut self, less: usize) {
        let of = Arc::clone(&self.of);
        self.set(&mut of.state(), self.held.saturating_sub(less));
    }

    /// It holds `own` bytes from now on, which is no more than it did, and waits for nothing.
    fn set(&mut self, state: &mut State, own: usize) {
        state.used = state.used.saturating_sub(self.held - own);
        self.held = own;
        if let Some(number) = self.number {
            if own <= little(self.of.cap) {
                state.requests.remove(&number);
                self.number = None;
            } else {
                state.requests.insert(number, Request { held: own, wants: 0 });
            }
        }
        self.of.wake(state);
    }
}

impl Drop for Share {
    fn drop(&mut self) {
        if self.held > 0 {
            self.shrink(self.held);
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Barrier;
    use std::thread::JoinHandle;

    use super::*;

    const LONG: Duration = Duration::from_secs(60);

    fn holder(turns: &Arc<Turns>, bytes: usize) -> Share {
        let mut share = Share::new(Arc::clone(turns));
        share.grow(bytes, LONG).unwrap();
        share
    }

    /// `share` asks for `more` on a thread of its own and is given back, when it waits already.
    fn waits(mut share: Share, more: usize) -> JoinHandle<(Share, Result<()>)> {
        let turns = Arc::clone(&share.of);
        let before = waiting(&turns);
        let thread = std::thread::spawn(move || {
            let ended = share.grow(more, LONG);
            (share, ended)
        });
        let end = Instant::now() + LONG;
        while waiting(&turns) == before {
            assert!(Instant::now() < end, "it does not wait");
            std::thread::yield_now();
        }
        thread
    }

    fn waiting(turns: &Turns) -> usize {
        turns.state().requests.values().filter(|of| of.wants > 0).count()
    }

    fn is_busy(ended: &Result<()>) -> bool {
        matches!(ended, Err(Error::MemoryBusy { .. }))
    }

    #[test]
    fn requests_that_need_half_of_it_have_it_one_after_the_other() {
        let turns = Arc::new(Turns::new(1000));
        let barrier = Arc::new(Barrier::new(16));
        let threads: Vec<_> = (0..16)
            .map(|_| {
                let (turns, barrier) = (Arc::clone(&turns), Arc::clone(&barrier));
                std::thread::spawn(move || {
                    let mut share = Share::new(turns);
                    barrier.wait();
                    for _ in 0..50 {
                        share.grow(10, LONG)?;
                        std::thread::yield_now();
                    }
                    Ok::<(), Error>(())
                })
            })
            .collect();
        for thread in threads {
            thread.join().unwrap().unwrap();
        }
        let state = turns.state();
        assert_eq!((state.used, state.requests.len()), (0, 0));
    }

    #[test]
    fn a_younger_request_has_what_little_it_needs_beside_the_oldest() {
        let turns = Arc::new(Turns::new(1000));
        let mut oldest = holder(&turns, 500);
        // A quarter is for anybody.
        let _second = holder(&turns, 250);
        // Beyond it an eighth of what is left of the half: of the 223 that are left then.
        let third = waits(holder(&turns, 27), 1);
        // The oldest has all that is left.
        oldest.grow(223, Duration::ZERO).unwrap();
        assert_eq!(turns.used(), 1000);
        drop(oldest);
        let (third, ended) = third.join().unwrap();
        ended.unwrap();
        assert_eq!((third.held(), turns.used()), (28, 278));
    }

    #[test]
    fn a_request_that_has_waited_its_time_takes_what_there_is_or_is_refused() {
        let turns = Arc::new(Turns::new(1000));
        let _oldest = holder(&turns, 500);
        let mut second = holder(&turns, 250);
        let time = Duration::from_millis(300);
        let started = Instant::now();
        second.grow(100, time).unwrap();
        assert!(started.elapsed() >= time, "{:?}", started.elapsed());
        // That was its time: it does not wait again.
        let started = Instant::now();
        second.grow(50, time).unwrap();
        let ended = second.grow(200, time);
        assert!(is_busy(&ended), "{ended:?}");
        assert!(started.elapsed() < time, "{:?}", started.elapsed());
        assert_eq!((second.held(), turns.used(), waiting(&turns)), (400, 900, 0));
        // One that may not wait has what there is as well.
        let mut third = Share::new(Arc::clone(&turns));
        third.grow(100, Duration::ZERO).unwrap();
        assert_eq!(turns.state().requests.len(), 3);
        assert!(is_busy(&third.grow(1, Duration::ZERO)));
        // What is more than all of it is not a question of time.
        let ended = second.grow(700, LONG);
        assert!(matches!(ended, Err(Error::ValueTooLarge { bytes: 1100, max: 1000, .. })));
    }

    #[test]
    fn the_youngest_is_refused_only_where_all_wait_for_each_other() {
        let turns = Arc::new(Turns::new(1000));
        let oldest = holder(&turns, 400);
        let second = waits(holder(&turns, 100), 300);
        let third = waits(holder(&turns, 140), 300);
        let mut last = holder(&turns, 20);
        // The oldest is short, but one that has something goes on, and may give it back.
        let oldest = waits(oldest, 480);
        std::thread::sleep(4 * SLICE);
        assert_eq!(waiting(&turns), 3);
        // Then that one waits as well: it is refused, being the youngest. That is not enough. The
        // one before it is, and with that the oldest goes on, and the second waits for its turn.
        let ended = last.grow(300, LONG);
        assert!(is_busy(&ended), "{ended:?}");
        assert_eq!(last.held(), 20);
        drop(last);
        let (third, ended) = third.join().unwrap();
        assert!(is_busy(&ended), "{ended:?}");
        drop(third);
        let (oldest, ended) = oldest.join().unwrap();
        ended.unwrap();
        assert_eq!((oldest.held(), turns.used(), waiting(&turns)), (880, 980, 1));
        drop(oldest);
        let (second, ended) = second.join().unwrap();
        ended.unwrap();
        assert_eq!((second.held(), turns.used()), (400, 400));
    }

    #[test]
    fn a_request_that_holds_nothing_keeps_its_place_and_is_not_refused_for_another() {
        let turns = Arc::new(Turns::new(1000));
        let oldest = holder(&turns, 600);
        let mut second = holder(&turns, 200);
        let new = waits(Share::new(Arc::clone(&turns)), 700);
        let oldest = waits(oldest, 300);
        // All wait. The new one has nothing to give, so the one before it is refused.
        let ended = second.grow(300, LONG);
        assert!(is_busy(&ended), "{ended:?}");
        drop(second);
        let (oldest, ended) = oldest.join().unwrap();
        ended.unwrap();
        // It is the oldest now, before one that comes later and needs as much.
        let later = waits(Share::new(Arc::clone(&turns)), 700);
        drop(oldest);
        let (new, ended) = new.join().unwrap();
        ended.unwrap();
        assert_eq!((new.held(), waiting(&turns)), (700, 1));
        drop(new);
        let (later, ended) = later.join().unwrap();
        ended.unwrap();
        drop(later);
        assert_eq!((turns.used(), turns.state().requests.len()), (0, 0));
    }

    #[test]
    fn a_request_that_keeps_a_little_is_in_nobodys_way() {
        let turns = Arc::new(Turns::new(1000));
        // It came first and needs little, a sixty-fourth at the most.
        let mut little = holder(&turns, 10);
        let started = Instant::now();
        let much = holder(&turns, 700);
        little.grow(5, LONG).unwrap();
        assert!(started.elapsed() < LONG / 2);
        // When it needs more it has come after the other.
        let little = waits(little, 400);
        drop(much);
        let (mut little, ended) = little.join().unwrap();
        ended.unwrap();
        assert_eq!(little.held(), 415);
        // And when it has given that back it has no place.
        little.shrink(405);
        assert_eq!((turns.used(), turns.state().requests.len()), (10, 0));
    }

    #[test]
    fn a_wait_ends_at_the_deadline_of_the_thread() {
        let turns = Arc::new(Turns::new(1000));
        let _oldest = holder(&turns, 900);
        let _deadline = deadline::Deadline::scope(Some(Duration::from_millis(50)));
        let mut share = Share::new(Arc::clone(&turns));
        let ended = share.grow(500, LONG);
        assert!(matches!(ended, Err(Error::DeadlineExceeded)), "{ended:?}");
        assert_eq!((turns.used(), turns.state().requests.len()), (900, 1));
    }
}
