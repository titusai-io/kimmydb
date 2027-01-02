//! The answers of one piece that wait to be sent (ADR-326).
//!
//! 500 of them on each of some connections are as much as large ones, so they are counted too. But a
//! connection waits for itself only, and never for what others do not read: with nothing that waits
//! it always goes on, and otherwise while it has less than what is still free. So together they have
//! no more than all may have, and one answer for each connection.

use std::collections::{HashMap, VecDeque};
use std::net::SocketAddr;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use axum::body::Bytes;
use tokio::sync::oneshot;

use super::{Unsent, on_its_way};

/// An answer of so many bytes is not counted. A request that waits takes about 14 KB, and one that has
/// its answer 4 KB beside that, so to let it wait for less takes more memory than it saves.
const NOT_COUNTED: usize = 12 * 1024;

/// How often one that waits looks whether it can go on. The room that others give back makes more
/// of it for its connection, and nobody says so.
const LOOK_EVERY: Duration = Duration::from_secs(1);

#[derive(Clone, Debug)]
pub(crate) struct Small(Arc<Inner>);

#[derive(Debug)]
struct Inner {
    all: usize,
    /// What all connections have. Changed with the lock of `of_each`.
    held: AtomicUsize,
    /// Those that have something.
    of_each: Mutex<HashMap<SocketAddr, OfOne>>,
}

#[derive(Debug, Default)]
struct OfOne {
    held: usize,
    /// Those that wait, with the length of their answers. One that gave up stays until its turn, or
    /// until there would be no place for the next.
    line: VecDeque<(usize, oneshot::Sender<Room>)>,
}

/// What one answer is counted for.
#[derive(Debug)]
pub(crate) struct Room {
    of: Arc<Inner>,
    client: SocketAddr,
    bytes: usize,
}

impl Inner {
    fn of_each(&self) -> MutexGuard<'_, HashMap<SocketAddr, OfOne>> {
        self.of_each.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn has_room(&self, held: usize) -> bool {
        held == 0 || held + self.held.load(Ordering::Relaxed) < self.all
    }

    fn add(self: &Arc<Self>, of: &mut OfOne, client: SocketAddr, bytes: usize) -> Room {
        of.held += bytes;
        self.held.fetch_add(bytes, Ordering::Relaxed);
        Room { of: Arc::clone(self), client, bytes }
    }
}

impl Small {
    pub(crate) fn new(all: usize) -> Self {
        Self(Arc::new(Inner { all, held: 0.into(), of_each: Mutex::default() }))
    }

    /// Whether an answer of `bytes` to `client` need not wait.
    pub(crate) fn has_room_for(&self, client: Option<SocketAddr>, bytes: usize) -> bool {
        bytes <= NOT_COUNTED || Unsent::counts(bytes) || self.has_room(client)
    }

    /// Whether the connection of `client` has room for one more.
    pub(crate) fn has_room(&self, client: Option<SocketAddr>) -> bool {
        // No connection has more than all of them.
        if 2 * self.0.held.load(Ordering::Relaxed) < self.0.all {
            return true;
        }
        client.is_none_or(|at| self.0.of_each().get(&at).is_none_or(|of| self.0.has_room(of.held)))
    }

    /// Wait until it has, in the order in which they came. An answer of `bytes` is counted from then
    /// on. It comes when enough of the connection's own answers have been sent, at the latest with
    /// the last of them.
    pub(crate) async fn turn(&self, client: Option<SocketAddr>, bytes: usize) -> Option<Room> {
        let client = client?;
        let mut comes = {
            let mut of_each = self.0.of_each();
            let of = of_each.entry(client).or_default();
            if self.0.has_room(of.held) {
                return Some(self.0.add(of, client, bytes));
            }
            if of.line.len() == of.line.capacity() {
                of.line.retain(|(_, turn)| !turn.is_closed());
            }
            let (turn, comes) = oneshot::channel();
            of.line.push_back((bytes, turn));
            comes
        };
        loop {
            match tokio::time::timeout(LOOK_EVERY, &mut comes).await {
                Ok(room) => return room.ok(),
                Err(_) => self.0.go_on(self.0.of_each(), client),
            }
        }
    }

    /// `answer` for `client`, counted until the last of it is written, if it is one that is counted.
    /// `room` is what it waited for, if it did.
    pub(crate) fn send(
        &self,
        answer: Bytes,
        room: Option<Room>,
        client: Option<SocketAddr>,
    ) -> Bytes {
        let Some(client) = client.filter(|_| answer.len() > NOT_COUNTED) else { return answer };
        let now = self.0.add(self.0.of_each().entry(client).or_default(), client, answer.len());
        drop(room);
        on_its_way(answer, now)
    }

    #[cfg(test)]
    pub(crate) fn held(&self) -> usize {
        let of_each = self.0.of_each();
        let held = self.0.held.load(Ordering::Relaxed);
        assert_eq!(held, of_each.values().map(|of| of.held).sum::<usize>());
        assert!(of_each.values().all(|of| of.held > 0), "who has nothing is not known");
        held
    }
}

impl Inner {
    /// Give those that wait on the connection of `client` their turns, as many as can have one, in
    /// the order in which they came.
    fn go_on(
        self: &Arc<Self>,
        mut of_each: MutexGuard<'_, HashMap<SocketAddr, OfOne>>,
        client: SocketAddr,
    ) {
        let mut go = Vec::new();
        let Some(of) = of_each.get_mut(&client) else { return };
        while self.has_room(of.held)
            && let Some((bytes, turn)) = of.line.pop_front()
        {
            if !turn.is_closed() {
                go.push((turn, self.add(of, client, bytes)));
            }
        }
        if of.held == 0 {
            of_each.remove(&client);
        }
        drop(of_each);
        for (turn, room) in go {
            // Of one that has left meanwhile it comes back, and is given back.
            let _ = turn.send(room);
        }
    }
}

impl Drop for Room {
    fn drop(&mut self) {
        let mut of_each = self.of.of_each();
        self.of.held.fetch_sub(self.bytes, Ordering::Relaxed);
        let Some(of) = of_each.get_mut(&self.client) else { return };
        of.held -= self.bytes;
        self.of.go_on(of_each, self.client);
    }
}

#[cfg(test)]
mod tests {
    use std::future::Future;
    use std::pin::Pin;
    use std::task::{Context, Poll, Waker};

    use super::*;

    const ONE: usize = 60 * 1024;

    fn at(port: u16) -> Option<SocketAddr> {
        Some(([127, 0, 0, 1], port).into())
    }

    fn come<F: Future<Output = Option<Room>>>(turn: &mut Pin<Box<F>>) -> Option<Room> {
        match turn.as_mut().poll(&mut Context::from_waker(Waker::noop())) {
            Poll::Ready(room) => room,
            Poll::Pending => None,
        }
    }

    /// As many as come at one moment, on as many connections as there are: each has as much as is
    /// free, one answer at least, and none of them waits for another.
    #[test]
    fn a_connection_waits_for_nobody_but_itself() {
        let small = Small::new(16 * ONE);
        let send = |port| small.send(vec![b'x'; ONE].into(), None, at(port));
        assert_eq!(small.send(vec![b'x'; NOT_COUNTED].into(), None, at(1)).len(), NOT_COUNTED);
        assert_eq!(small.held(), 0, "the smallest are not counted");
        let mut unread = Vec::new();
        let mut had = Vec::new();
        for port in 1..100 {
            assert!(small.has_room(at(port)), "connection {port} has nothing yet");
            let before = unread.len();
            while small.has_room(at(port)) {
                unread.push(send(port));
            }
            assert!(!small.has_room_for(at(port), ONE) && small.has_room_for(at(port), 9_000));
            had.push(unread.len() - before);
        }
        assert_eq!(had[..6], [8, 4, 2, 1, 1, 1]);
        assert!(small.held() <= (16 + 99) * ONE);
        drop(unread);
        assert_eq!(small.held(), 0);
    }

    /// Who waits goes on in its turn when its own answers are sent, whatever the others have. One
    /// that gave up takes nothing with it, before its turn and after it.
    #[tokio::test]
    async fn who_waits_goes_on_when_its_own_are_sent() {
        let small = Small::new(4 * ONE);
        let send = |port| small.send(vec![b'x'; ONE].into(), None, at(port));
        let _others: Vec<_> = (2..12).map(send).collect();
        let first = send(1);
        let mut waits: Vec<_> = (0..5).map(|_| Box::pin(small.turn(at(1), ONE))).collect();
        assert!(waits.iter_mut().all(|turn| come(turn).is_none()));
        drop(waits.remove(1));
        drop(first);
        let room = come(&mut waits[0]).expect("the first in line");
        assert!(waits[1..].iter_mut().all(|turn| come(turn).is_none()), "one at a time");
        let answer = small.send(vec![b'x'; ONE].into(), Some(room), at(1));
        assert!(come(&mut waits[1]).is_none(), "it is not sent yet");
        assert_eq!(small.held(), 11 * ONE);
        drop(answer);
        // Its turn came, and it did not take it.
        drop(waits.remove(1));
        assert!(come(&mut waits[1]).is_some(), "one gave up in line, and one with its turn");
        drop(waits);
        assert_eq!(small.held(), 10 * ONE);
    }

    /// What the others give back makes more room for a connection, and nobody says so to who waits on
    /// it: it looks for itself, and those before it go first.
    #[tokio::test(start_paused = true)]
    async fn who_waits_sees_that_others_gave_theirs_back() {
        let small = Small::new(8 * ONE);
        let send = |port| small.send(vec![b'x'; ONE].into(), None, at(port));
        let _own = send(1);
        let others: Vec<_> = (2..9).map(send).collect();
        let mut waits: Vec<_> = (0..4).map(|_| Box::pin(small.turn(at(1), ONE))).collect();
        assert!(waits.iter_mut().all(|turn| come(turn).is_none()));
        drop(others);
        assert!(come(&mut waits[1]).is_none(), "nobody has said so");
        let second = waits.remove(1);
        let second = tokio::time::timeout(2 * LOOK_EVERY, second).await.expect("it looks");
        let first = come(&mut waits[0]).expect("the one before it had its turn");
        let third = come(&mut waits[1]).expect("and there was room for the one behind it");
        assert!(come(&mut waits[2]).is_none(), "half of all is its own now");
        assert_eq!(small.held(), 4 * ONE);
        drop((first, second, third));
    }

    /// Requests that come and give up on a connection that stays full leave nothing behind.
    #[tokio::test]
    async fn those_that_gave_up_do_not_add_up_in_the_line() {
        let small = Small::new(ONE);
        let _unread = small.send(vec![b'x'; ONE].into(), None, at(1));
        for _ in 0..10_000 {
            assert!(come(&mut Box::pin(small.turn(at(1), ONE))).is_none());
        }
        assert!(small.0.of_each()[&at(1).unwrap()].line.len() < 10);
    }
}
