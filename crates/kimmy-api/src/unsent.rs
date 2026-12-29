//! The answers with documents that wait to be sent, as far as the account of the pages does not
//! count them (ADR-326).
//!
//! The first MiB of a page is not counted there (ADR-322), and a connection of HTTP/2 can have 512
//! requests at one time. A client that asked for as many pages of 1 MB and read none had half a
//! gigabyte of the member on one connection. So what of these waits to be sent has a bound here,
//! for a connection and for all of them. A read past it waits before it does its work, in the order
//! in which they came, and goes on when enough has been sent.
//!
//! An answer of one piece ([`ANSWER_CHUNK_BYTES`]) is not counted, and a read that gives such a one
//! by `_id` or by the key of an index does not wait, whatever else its connection has not read.

use std::collections::{HashMap, VecDeque};
use std::net::SocketAddr;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

use kimmy_query::budget::Lease;
use tokio::sync::oneshot;

use crate::limits::{ANSWER_CHUNK_BYTES, HeldBody};
use crate::unread::Unread;

/// What a read that waited has until its answer is there: as much as a page may take before the
/// account of the pages counts it.
const TURN_BYTES: usize = 1024 * 1024;

/// How often those that wait look for answers that nobody reads any more.
const LOOK_EVERY: Duration = Duration::from_secs(1);

/// The bytes that wait to be sent.
#[derive(Clone, Debug)]
pub(crate) struct Unsent(Arc<Inner>);

#[derive(Debug)]
struct Inner {
    /// What all connections may have before a read waits.
    all: usize,
    /// What one of them may have.
    of_one: usize,
    /// As in `state`, to be read without the lock.
    held: AtomicUsize,
    state: Mutex<State>,
    /// The answers themselves. One that is not read gives its room to who waits.
    answers: Unread,
    looked: Mutex<Instant>,
}

#[derive(Debug, Default)]
struct State {
    held: usize,
    of_each: HashMap<SocketAddr, usize>,
    line: VecDeque<Waits>,
}

#[derive(Debug)]
struct Waits {
    client: Option<SocketAddr>,
    turn: oneshot::Sender<Room>,
}

impl State {
    fn of(&self, client: Option<SocketAddr>) -> usize {
        client.and_then(|client| self.of_each.get(&client)).copied().unwrap_or(0)
    }

    fn add(&mut self, client: Option<SocketAddr>, bytes: usize) {
        self.held += bytes;
        if let Some(client) = client {
            *self.of_each.entry(client).or_default() += bytes;
        }
    }

    fn give_back(&mut self, client: Option<SocketAddr>, bytes: usize) {
        self.held = self.held.saturating_sub(bytes);
        if let Some(client) = client
            && let Some(of) = self.of_each.get_mut(&client)
        {
            *of = of.saturating_sub(bytes);
            if *of == 0 {
                self.of_each.remove(&client);
            }
        }
    }
}

impl Inner {
    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn has_room(&self, state: &State, client: Option<SocketAddr>) -> bool {
        state.held < self.all && state.of(client) < self.of_one
    }

    /// Give `bytes` of `client` back, and their turn to those that wait first and can have it.
    fn give_back(self: &Arc<Self>, client: Option<SocketAddr>, bytes: usize) {
        let mut state = self.state();
        state.give_back(client, bytes);
        let (mut go, mut at) = (Vec::new(), 0);
        while let Some(waits) = state.line.get(at) {
            let (client, left) = (waits.client, waits.turn.is_closed());
            if !left && state.held >= self.all {
                break;
            }
            if !left && !self.has_room(&state, client) {
                at += 1;
                continue;
            }
            let waits = state.line.remove(at);
            if !left {
                state.add(client, TURN_BYTES);
                go.extend(waits);
            }
        }
        self.held.store(state.held, Ordering::Relaxed);
        drop(state);
        for Waits { client, turn } in go {
            // Of one that has left meanwhile it comes back, and is given back.
            let _ = turn.send(Room { of: Arc::clone(self), client, bytes: TURN_BYTES });
        }
    }
}

impl Unsent {
    /// `all` for all connections, and `of_one` for each of them. A read begins while there is less,
    /// so there can be more by the answers of the reads that are at work at one time. One can always
    /// begin where there is nothing.
    pub(crate) fn new(all: usize, of_one: usize) -> Self {
        let (all, of_one) = (all.max(1), of_one.max(1));
        let (held, state, answers) = Default::default();
        Self(Arc::new(Inner { all, of_one, held, state, answers, looked: Instant::now().into() }))
    }

    /// Whether a read for `client` may begin now.
    pub(crate) fn has_room(&self, client: Option<SocketAddr>) -> bool {
        // Less in all than one may have: nobody has more than that.
        self.0.held.load(Ordering::Relaxed) < self.0.of_one
            || self.0.has_room(&self.0.state(), client)
    }

    /// The room of an answer, if a read for `client` may begin now: for one that is not bound in
    /// another way to how many are at work at one time.
    pub(crate) fn room_now(&self, client: Option<SocketAddr>) -> Option<Room> {
        let mut state = self.0.state();
        self.0.has_room(&state, client).then(|| self.add(&mut state, client, TURN_BYTES))
    }

    /// Wait until a read for `client` may begin. It has the room of an answer until its own is there.
    ///
    /// The wait has no end of its own: the request that waits has one.
    pub(crate) async fn turn(&self, client: Option<SocketAddr>) -> Room {
        let (turn, mut comes) = oneshot::channel();
        {
            let mut state = self.0.state();
            if self.0.has_room(&state, client) {
                return self.add(&mut state, client, TURN_BYTES);
            }
            state.line.retain(|waits| !waits.turn.is_closed());
            state.line.push_back(Waits { client, turn });
        }
        loop {
            match tokio::time::timeout(LOOK_EVERY, &mut comes).await {
                Ok(Ok(room)) => return room,
                // Nobody leaves the line without a turn.
                Ok(Err(_)) => return self.count(client, TURN_BYTES),
                Err(_) => self.take_back(),
            }
        }
    }

    /// Where all connections together have no room, take it from the answers that are not read.
    fn take_back(&self) {
        let over = {
            let mut looked = self.0.looked.lock().unwrap_or_else(PoisonError::into_inner);
            if looked.elapsed() < LOOK_EVERY / 2 {
                return;
            }
            *looked = Instant::now();
            (self.0.state().held + 1).saturating_sub(self.0.all)
        };
        if over > 0 {
            self.0.answers.take_back(over);
        }
    }

    /// Count `bytes` for `client`, whether there is room or not.
    fn count(&self, client: Option<SocketAddr>, bytes: usize) -> Room {
        self.add(&mut self.0.state(), client, bytes)
    }

    fn add(&self, state: &mut State, client: Option<SocketAddr>, bytes: usize) -> Room {
        state.add(client, bytes);
        self.0.held.store(state.held, Ordering::Relaxed);
        Room { of: Arc::clone(&self.0), client, bytes }
    }

    /// Whether an answer of `bytes` is counted.
    pub(crate) fn counts(bytes: usize) -> bool {
        bytes > ANSWER_CHUNK_BYTES
    }

    /// `body` for `client` as one that is counted until it has been sent. `room` is what its read
    /// waited for, if it did.
    pub(crate) fn send(
        &self,
        body: HeldBody<Option<Lease>>,
        room: Option<Room>,
        client: Option<SocketAddr>,
    ) -> axum::body::Body {
        let bytes = body.len();
        let room = match room {
            Some(mut room) => {
                room.resize(bytes);
                room
            }
            None => self.count(client, bytes),
        };
        axum::body::Body::new(self.0.answers.send(body.in_copies(), room, client))
    }

    /// How many answers lost their room because their clients did not read them.
    pub(crate) fn taken_back(&self) -> u64 {
        self.0.answers.taken_back()
    }

    pub(crate) fn set_unread_after(&self, after: Duration) {
        self.0.answers.set_after(after);
    }

    #[cfg(test)]
    fn held(&self) -> (usize, usize) {
        let state = self.0.state();
        assert_eq!(state.held, self.0.held.load(Ordering::Relaxed));
        (state.held, state.line.len())
    }
}

/// What one answer is counted for. Dropped, it goes to who waits.
#[derive(Debug)]
pub(crate) struct Room {
    of: Arc<Inner>,
    client: Option<SocketAddr>,
    bytes: usize,
}

impl Room {
    pub(crate) fn bytes(&self) -> usize {
        self.bytes
    }

    fn resize(&mut self, bytes: usize) {
        let had = std::mem::replace(&mut self.bytes, bytes);
        if bytes > had {
            let mut state = self.of.state();
            state.add(self.client, bytes - had);
            self.of.held.store(state.held, Ordering::Relaxed);
        } else {
            self.of.give_back(self.client, had - bytes);
        }
    }
}

impl Drop for Room {
    fn drop(&mut self) {
        self.of.give_back(self.client, self.bytes);
    }
}

#[cfg(test)]
mod tests {
    use std::future::Future;
    use std::task::{Context, Poll, Waker};

    use axum::body::Bytes;
    use http_body_util::BodyExt;

    use super::*;

    fn at(port: u16) -> Option<SocketAddr> {
        Some(([127, 0, 0, 1], port).into())
    }

    const NEVER: Duration = Duration::from_secs(3_600);

    /// An answer of `mib` MiB.
    fn answer(mib: usize) -> HeldBody<Option<Lease>> {
        HeldBody::from_chunks(vec![Bytes::from(vec![b'x'; mib * TURN_BYTES])], None)
    }

    /// Whether the turn has come.
    fn come<F: Future<Output = Room>>(turn: &mut std::pin::Pin<Box<F>>) -> Option<Room> {
        match turn.as_mut().poll(&mut Context::from_waker(Waker::noop())) {
            Poll::Ready(room) => Some(room),
            Poll::Pending => None,
        }
    }

    /// One connection has its bound, and the others go on; past the bound of all nobody does. Those
    /// that wait have their turn in the order in which they came, as far as their connection has
    /// room, and each has the room of an answer from then on.
    #[tokio::test]
    async fn who_waits_goes_on_in_its_turn_when_enough_was_sent() {
        let unsent = Unsent::new(4 * TURN_BYTES, 2 * TURN_BYTES);
        let first = unsent.send(answer(1), None, at(1));
        assert!(unsent.has_room(at(1)));
        let second = unsent.send(answer(2), None, at(1));
        // It is over its bound by what was at work beside the last one.
        assert_eq!(unsent.held(), (3 * TURN_BYTES, 0));
        assert!(!unsent.has_room(at(1)) && unsent.room_now(at(1)).is_none());
        assert!(unsent.has_room(at(2)) && unsent.has_room(None));

        let mut waits: Vec<_> =
            [1, 1, 2, 3].into_iter().map(|port| Box::pin(unsent.turn(at(port)))).collect();
        let mut rooms: Vec<_> = waits.iter_mut().map(come).collect();
        assert!(rooms[0].is_none() && rooms[1].is_none(), "their connection has no room");
        assert!(rooms[2].is_some(), "this one has");
        assert!(rooms[3].is_none(), "all of it is taken");
        assert_eq!(unsent.held(), (4 * TURN_BYTES, 3));

        drop(first);
        // The first connection has its bound still, so the last to come is the first to go.
        assert!(come(&mut waits[0]).is_none() && come(&mut waits[1]).is_none());
        rooms[3] = come(&mut waits[3]);
        assert!(rooms[3].is_some());
        drop(second);
        rooms[0] = come(&mut waits[0]);
        rooms[1] = come(&mut waits[1]);
        assert!(rooms[0].is_some() && rooms[1].is_some());
        assert_eq!(unsent.held(), (4 * TURN_BYTES, 0));

        // The answer is smaller than its room, and larger.
        let small =
            unsent.send(HeldBody::new(vec![b'x'; 100].into(), None), rooms[0].take(), at(1));
        assert_eq!(unsent.held().0, 3 * TURN_BYTES + 100);
        let large = unsent.send(answer(3), rooms[1].take(), at(1));
        assert_eq!(unsent.held().0, 5 * TURN_BYTES + 100);
        drop((small, large, rooms));
        assert_eq!(unsent.held(), (0, 0));
        assert!(unsent.0.state().of_each.is_empty());
    }

    /// A request that gave up leaves its place to the next one, before its turn and after it.
    #[tokio::test]
    async fn a_request_that_gives_up_takes_nothing_with_it() {
        let unsent = Unsent::new(TURN_BYTES, TURN_BYTES);
        let sent = unsent.send(answer(1), None, at(1));
        let mut waits: Vec<_> = (2..6).map(|port| Box::pin(unsent.turn(at(port)))).collect();
        assert!(waits.iter_mut().all(|turn| come(turn).is_none()));
        drop(waits.remove(0));
        drop(sent);
        assert_eq!(unsent.held(), (TURN_BYTES, 2), "the turn of the second");
        drop(waits.remove(0));
        assert_eq!(unsent.held(), (TURN_BYTES, 1), "it did not come for it");
        let room = come(&mut waits[0]).expect("the turn of the third");
        assert!(come(&mut waits[1]).is_none());
        drop(room);
        drop(come(&mut waits[1]).expect("the turn of the last"));
        assert_eq!(unsent.held(), (0, 0));
    }

    /// The body gives its room back with its last piece, and not before.
    #[tokio::test]
    async fn an_answer_is_counted_until_it_has_been_sent() {
        let unsent = Unsent::new(4 * TURN_BYTES, TURN_BYTES);
        let mut body = unsent.send(answer(1), None, at(1));
        let mut sent = 0;
        while let Some(piece) = body.frame().await {
            assert_eq!(unsent.held().0, TURN_BYTES);
            sent += piece.unwrap().into_data().unwrap().len();
        }
        assert_eq!((sent, unsent.held()), (TURN_BYTES, (0, 0)));
    }

    /// Where answers that nobody reads have all the room, who waits takes it from them. For the room
    /// of its own connection nothing is taken: its client has only to read.
    #[tokio::test(start_paused = true)]
    async fn who_waits_takes_the_room_of_an_answer_that_is_not_read_any_more() {
        let unsent = Unsent::new(2 * TURN_BYTES, TURN_BYTES);
        unsent.set_unread_after(NEVER);
        let mut unread = unsent.send(answer(1), None, at(1));
        let own = tokio::time::timeout(Duration::from_secs(60), unsent.turn(at(1)));
        unsent.set_unread_after(Duration::ZERO);
        assert!(own.await.is_err());
        assert_eq!(unsent.taken_back(), 0);

        unsent.set_unread_after(NEVER);
        let other = unsent.send(answer(1), None, at(2));
        let mut waits = Box::pin(unsent.turn(at(3)));
        assert!(tokio::time::timeout(Duration::from_secs(60), &mut waits).await.is_err());
        unsent.set_unread_after(Duration::ZERO);
        // `looked` goes by the clock of the system, which stands still for nobody.
        std::thread::sleep(LOOK_EVERY / 2);
        let room = tokio::time::timeout(Duration::from_secs(60), waits).await.expect("its turn");
        assert_eq!((unsent.taken_back(), unsent.held().0), (1, 2 * TURN_BYTES));
        assert!(unread.frame().await.unwrap().is_err(), "the oldest was ended");
        drop((room, other, unread));
        assert_eq!(unsent.held(), (0, 0));
    }
}
