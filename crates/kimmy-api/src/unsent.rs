//! The answers with documents that wait to be sent, as far as the account of the pages does not
//! count them (ADR-326).
//!
//! The first MiB of a page is not counted there (ADR-322), and a connection of HTTP/2 can have 512
//! requests at one time. A client that asked for as many pages of 1 MB and read none had half a
//! gigabyte of the member on one connection. So what of these waits to be sent has a bound here,
//! for a connection and for all of them. A read past it waits before it does its work, in the order
//! in which they came, and goes on when enough has been sent.
//!
//! An answer of one piece ([`ANSWER_CHUNK_BYTES`]) is not counted there, and a read that gives such a
//! one by `_id` or by the key of an index does not wait for larger ones, whatever else its connection
//! has not read. Such answers have an account of their own ([`Unsent::of_small`]).

use std::collections::{BTreeMap, HashMap};
use std::net::SocketAddr;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

use axum::body::Bytes;
use kimmy_query::budget::Lease;
use tokio::sync::oneshot;

use crate::limits::{ANSWER_CHUNK_BYTES, HeldBody};
use crate::unread::Unread;

/// What a read of a page has until its answer is there: as much as a page may take before the
/// account of the pages counts it.
pub(crate) const TURN_BYTES: usize = 1024 * 1024;

/// An answer of so many bytes is not counted at all: it is about what its request takes besides.
const TOO_SMALL_TO_COUNT: usize = 4 * 1024;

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
    /// What all may have before one that has nothing waits as well.
    past: usize,
    /// As in `state`, to be read without the lock.
    held: AtomicUsize,
    state: Mutex<State>,
    /// The answers themselves. One that is not read gives its room to who waits.
    answers: Unread,
    /// When somebody looked for answers that nobody reads, and whether there were some.
    looked: Mutex<(Instant, bool)>,
}

#[derive(Debug, Default)]
struct State {
    held: usize,
    of_each: HashMap<Option<SocketAddr>, OfOne>,
    /// The first in line of each connection that has room, by when it came. The others are not looked
    /// at, however many they are.
    ready: BTreeMap<u64, Option<SocketAddr>>,
    /// The place of the next to come.
    next: u64,
    /// Since when there was no moment with room for all.
    full_since: Option<Instant>,
}

/// What one connection has, and who waits on it. What has no address is not held to its bound.
#[derive(Debug, Default)]
struct OfOne {
    held: usize,
    line: BTreeMap<u64, Waits>,
}

#[derive(Debug)]
struct Waits {
    bytes: usize,
    turn: oneshot::Sender<Room>,
}

/// The place of a request in the line, which it leaves when it gives up.
struct Place<'a> {
    of: &'a Arc<Inner>,
    client: Option<SocketAddr>,
    at: u64,
}

impl Drop for Place<'_> {
    fn drop(&mut self) {
        let mut state = self.of.state();
        if let Some(of) = state.of_each.get_mut(&self.client)
            && of.line.remove(&self.at).is_some()
        {
            state.ready.remove(&self.at);
            self.of.settle(&mut state, self.client);
        }
    }
}

impl Inner {
    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Whether the connection of `client` has room, whatever the others have.
    fn has_its_own(&self, state: &State, client: Option<SocketAddr>) -> bool {
        client.is_none() || state.of_each.get(&client).is_none_or(|of| of.held < self.of_one)
    }

    fn has_nothing(state: &State, client: Option<SocketAddr>) -> bool {
        client.is_none() || state.of_each.get(&client).is_none_or(|of| of.held == 0)
    }

    fn has_room(&self, state: &State, client: Option<SocketAddr>) -> bool {
        state.held < self.all && self.has_its_own(state, client)
            || state.held < self.past && Self::has_nothing(state, client)
    }

    /// The next to have its turn after `client` gave something back.
    fn next(
        &self,
        state: &mut State,
        client: Option<SocketAddr>,
    ) -> Option<(u64, Option<SocketAddr>)> {
        if state.held < self.all {
            return state.ready.pop_first();
        }
        if state.held >= self.past || !Self::has_nothing(state, client) {
            return None;
        }
        let at = *state.of_each.get(&client)?.line.first_key_value()?.0;
        state.ready.remove(&at);
        Some((at, client))
    }

    /// After a change of what `client` has or of who waits on it: whether its first is ready.
    fn settle(&self, state: &mut State, client: Option<SocketAddr>) {
        let ready = self.has_its_own(state, client);
        let Some(of) = state.of_each.get(&client) else { return };
        match of.line.first_key_value() {
            Some((at, _)) if ready => {
                state.ready.insert(*at, client);
            }
            Some((at, _)) => {
                state.ready.remove(at);
            }
            None if of.held == 0 => {
                state.of_each.remove(&client);
            }
            None => {}
        }
    }

    fn add(&self, state: &mut State, client: Option<SocketAddr>, bytes: usize) {
        state.held += bytes;
        state.of_each.entry(client).or_default().held += bytes;
        if state.held >= self.all {
            state.full_since.get_or_insert_with(Instant::now);
        }
        self.settle(state, client);
        self.held.store(state.held, Ordering::Relaxed);
    }

    /// Give `bytes` of `client` back, and their turn to those that wait first and can have it.
    fn give_back(self: &Arc<Self>, client: Option<SocketAddr>, bytes: usize) {
        let mut state = self.state();
        state.held = state.held.saturating_sub(bytes);
        if let Some(of) = state.of_each.get_mut(&client) {
            of.held = of.held.saturating_sub(bytes);
        }
        self.settle(&mut state, client);
        if state.held < self.all {
            state.full_since = None;
        }
        let mut go = Vec::new();
        while let Some((at, client)) = self.next(&mut state, client) {
            let waits = state.of_each.get_mut(&client).and_then(|of| of.line.remove(&at));
            if let Some(waits) = waits {
                self.add(&mut state, client, waits.bytes);
                go.push((client, waits));
            }
        }
        self.held.store(state.held, Ordering::Relaxed);
        drop(state);
        for (client, Waits { bytes, turn }) in go {
            // Of one that has left meanwhile it comes back, and is given back.
            let _ = turn.send(Room { of: Arc::clone(self), client, bytes: bytes.into() });
        }
    }
}

impl Unsent {
    /// `all` for all connections, and `of_one` for each of them. A read begins while there is less,
    /// so there can be more by its answer, and one can always begin where there is nothing.
    pub(crate) fn new(all: usize, of_one: usize) -> Self {
        Self::up_to(all, of_one, all)
    }

    /// The account of the answers of one piece. A connection that has none that waits is not kept from
    /// its next one by what others have, as long as all have less than twice `all`. So whoever reads
    /// one answer after the other does not wait here.
    pub(crate) fn of_small(all: usize, of_one: usize) -> Self {
        Self::up_to(all, of_one, 2 * all)
    }

    fn up_to(all: usize, of_one: usize, past: usize) -> Self {
        let (all, of_one, past) = (all.max(1), of_one.max(1), past.max(1));
        let (held, state, answers) = Default::default();
        let looked = (Instant::now(), true).into();
        Self(Arc::new(Inner { all, of_one, past, held, state, answers, looked }))
    }

    /// Whether a read for `client` may begin now.
    pub(crate) fn has_room(&self, client: Option<SocketAddr>) -> bool {
        // Less in all than one may have: nobody has more than that.
        self.0.held.load(Ordering::Relaxed) < self.0.of_one
            || self.0.has_room(&self.0.state(), client)
    }

    /// The room of an answer of `bytes`, if a read for `client` may begin now: for one that is not
    /// bound in another way to how many are at work at one time.
    pub(crate) fn room_now(&self, client: Option<SocketAddr>, bytes: usize) -> Option<Room> {
        let mut state = self.0.state();
        self.0.has_room(&state, client).then(|| self.add(&mut state, client, bytes))
    }

    /// Wait until a read for `client` may begin. It has room for `bytes` until its answer is there,
    /// so whoever can know how long that will be says it.
    ///
    /// The wait has no end of its own: the request that waits has one.
    pub(crate) async fn turn(&self, client: Option<SocketAddr>, bytes: usize) -> Room {
        let (turn, mut comes) = oneshot::channel();
        let place = {
            let mut state = self.0.state();
            if self.0.has_room(&state, client) {
                return self.add(&mut state, client, bytes);
            }
            let at = state.next;
            state.next += 1;
            state.of_each.entry(client).or_default().line.insert(at, Waits { bytes, turn });
            self.0.settle(&mut state, client);
            Place { of: &self.0, client, at }
        };
        loop {
            match tokio::time::timeout(LOOK_EVERY, &mut comes).await {
                Ok(Ok(room)) => return room,
                // Nobody leaves the line without a turn.
                Ok(Err(_)) => return self.count(client, bytes),
                Err(_) => {
                    if !self.take_back()
                        && let Some(room) = self.past_what_is_stuck(&place, bytes)
                    {
                        return room;
                    }
                }
            }
        }
    }

    /// Room for one that waits and has nothing, where there was none for so long that all of it is with
    /// clients that do not read, and has left the member's own hands so that no answer can be ended.
    /// They would keep everybody else from theirs for as long as they are connected.
    fn past_what_is_stuck(&self, place: &Place<'_>, bytes: usize) -> Option<Room> {
        let mut state = self.0.state();
        if state.full_since?.elapsed() < self.0.answers.after()
            || state.held >= 2 * self.0.all
            || !Inner::has_nothing(&state, place.client)
        {
            return None;
        }
        state.of_each.get_mut(&place.client)?.line.remove(&place.at)?;
        state.ready.remove(&place.at);
        Some(self.add(&mut state, place.client, bytes))
    }

    /// Where all connections together have no room, take it from the answers that are not read. Whether
    /// there was some to take, or room. Of the many that wait one looks, and the others go by that.
    fn take_back(&self) -> bool {
        let mut looked = self.0.looked.lock().unwrap_or_else(PoisonError::into_inner);
        if looked.0.elapsed() >= LOOK_EVERY / 2 {
            let over = (self.0.state().held + 1).saturating_sub(self.0.all);
            *looked = (Instant::now(), over == 0 || self.0.answers.take_back(over));
        }
        looked.1
    }

    /// Count `bytes` for `client`, whether there is room or not.
    fn count(&self, client: Option<SocketAddr>, bytes: usize) -> Room {
        self.add(&mut self.0.state(), client, bytes)
    }

    fn add(&self, state: &mut State, client: Option<SocketAddr>, bytes: usize) -> Room {
        self.0.add(state, client, bytes);
        Room { of: Arc::clone(&self.0), client, bytes: bytes.into() }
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
        let room = self.room_of(bytes, room, client);
        axum::body::Body::new(self.0.answers.send(body.in_copies(), room, client))
    }

    /// `text`, a document, for `client`, counted until it has been sent. In one piece where its
    /// connection has no other large answer that waits: that is less work for the client's one
    /// document after the other, and cannot be ended. Longer than a page it is in pieces always.
    pub(crate) fn send_document(
        &self,
        text: Bytes,
        room: Option<Room>,
        client: Option<SocketAddr>,
    ) -> axum::body::Body {
        let room = self.room_of(text.len(), room, client);
        let alone = client.is_some()
            && self.0.state().of_each.get(&client).is_none_or(|of| of.held == room.bytes());
        if alone && text.len() <= TURN_BYTES {
            return on_its_way(text, room).into();
        }
        let body = HeldBody::new(text, None).in_copies();
        axum::body::Body::new(self.0.answers.send(body, room, client))
    }

    fn room_of(&self, bytes: usize, room: Option<Room>, client: Option<SocketAddr>) -> Room {
        match room {
            Some(room) => {
                room.resize(bytes);
                room
            }
            None => self.count(client, bytes),
        }
    }

    /// `answer`, of one piece, as bytes that are counted here until the last of them is written.
    /// `room` is what its read waited for, if it did.
    pub(crate) fn send_small(
        &self,
        answer: Bytes,
        room: Option<Room>,
        client: Option<SocketAddr>,
    ) -> Bytes {
        if answer.len() <= TOO_SMALL_TO_COUNT {
            return answer;
        }
        let room = self.room_of(answer.len(), room, client);
        on_its_way(answer, room)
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
        assert_eq!(state.held, state.of_each.values().map(|of| of.held).sum::<usize>());
        (state.held, state.of_each.values().map(|of| of.line.len()).sum())
    }
}

/// `piece` with the room that it has. The connection takes a piece before it can send it, and over
/// HTTP/2 it takes some of each answer, so the room goes back when it lets the piece go.
pub(crate) fn on_its_way(piece: Bytes, room: impl Send + 'static) -> Bytes {
    /// Dropped, the bytes go first.
    struct Piece<R>(Bytes, R);
    impl<R> AsRef<[u8]> for Piece<R> {
        fn as_ref(&self) -> &[u8] {
            &self.0
        }
    }
    Bytes::from_owner(Piece(piece, room))
}

/// What a read waited for, if it did.
#[derive(Debug, Default)]
pub(crate) struct Rooms {
    /// Of the account of the answers of one piece.
    pub(crate) small: Option<Room>,
    /// Of that of the larger ones.
    pub(crate) large: Option<Room>,
}

/// What one answer is counted for. Dropped, it goes to who waits.
#[derive(Debug)]
pub(crate) struct Room {
    of: Arc<Inner>,
    client: Option<SocketAddr>,
    bytes: AtomicUsize,
}

impl Room {
    pub(crate) fn bytes(&self) -> usize {
        self.bytes.load(Ordering::Relaxed)
    }

    /// Count `bytes`, which are more than what was asked for, if another could begin now.
    pub(crate) fn grow(&mut self, bytes: usize) -> bool {
        let mut state = self.of.state();
        let has_room = self.of.has_room(&state, self.client);
        if has_room {
            let had = std::mem::replace(self.bytes.get_mut(), bytes);
            self.of.add(&mut state, self.client, bytes.saturating_sub(had));
        }
        has_room
    }

    /// Count `bytes` in place of what was asked for.
    pub(crate) fn resize(&self, bytes: usize) {
        let had = self.bytes.swap(bytes, Ordering::Relaxed);
        if bytes > had {
            self.of.add(&mut self.of.state(), self.client, bytes - had);
        } else {
            self.of.give_back(self.client, had - bytes);
        }
    }
}

impl Drop for Room {
    fn drop(&mut self) {
        self.of.give_back(self.client, self.bytes());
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
        assert!(!unsent.has_room(at(1)) && unsent.room_now(at(1), TURN_BYTES).is_none());
        assert!(unsent.has_room(at(2)) && unsent.has_room(None));

        let mut waits: Vec<_> = [1, 1, 2, 3]
            .into_iter()
            .map(|port| Box::pin(unsent.turn(at(port), TURN_BYTES)))
            .collect();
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

    /// Who knows how long its answer will be has its turn when there is room for that, and no more
    /// have one than fit, but for the last.
    #[tokio::test]
    async fn no_more_go_on_than_their_answers_have_room() {
        let unsent = Unsent::new(8 * TURN_BYTES, 8 * TURN_BYTES);
        let sent = unsent.send(answer(8), None, at(1));
        let mut waits: Vec<_> =
            (2..12).map(|port| Box::pin(unsent.turn(at(port), 5 * TURN_BYTES))).collect();
        assert!(waits.iter_mut().all(|turn| come(turn).is_none()));
        drop(sent);
        let rooms: Vec<_> = waits.iter_mut().map(come).collect();
        assert!(rooms[0].is_some() && rooms[1].is_some());
        assert!(rooms[2..].iter().all(Option::is_none));
        assert_eq!(unsent.held(), (10 * TURN_BYTES, 8));
        drop(rooms);
        assert_eq!(unsent.held(), (10 * TURN_BYTES, 6));
        drop(waits);
        assert_eq!(unsent.held(), (0, 0));
    }

    /// A request that gave up leaves its place to the next one, before its turn and after it.
    #[tokio::test]
    async fn a_request_that_gives_up_takes_nothing_with_it() {
        let unsent = Unsent::new(TURN_BYTES, TURN_BYTES);
        let sent = unsent.send(answer(1), None, at(1));
        let mut waits: Vec<_> =
            (2..6).map(|port| Box::pin(unsent.turn(at(port), TURN_BYTES))).collect();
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
        let own = tokio::time::timeout(Duration::from_secs(60), unsent.turn(at(1), TURN_BYTES));
        unsent.set_unread_after(Duration::ZERO);
        assert!(own.await.is_err());
        assert_eq!(unsent.taken_back(), 0);

        unsent.set_unread_after(NEVER);
        let other = unsent.send(answer(1), None, at(2));
        let mut waits = Box::pin(unsent.turn(at(3), TURN_BYTES));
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

    /// A connection takes a piece before it sends it. The room goes back when it lets go of it, also
    /// where the answer was ended meanwhile: only what was not taken is free at once then.
    #[tokio::test]
    async fn a_piece_that_was_taken_is_counted_until_it_is_let_go() {
        let unsent = Unsent::new(TURN_BYTES, TURN_BYTES);
        let mut body = unsent.send(answer(1), None, at(1));
        let mut taken = Vec::new();
        while let Some(piece) = body.frame().await {
            taken.push(piece.unwrap().into_data().unwrap());
        }
        drop(body);
        let last = taken.pop();
        drop(taken);
        assert_eq!(unsent.held().0, TURN_BYTES);
        drop(last);
        assert_eq!(unsent.held(), (0, 0));

        unsent.set_unread_after(Duration::ZERO);
        let mut body = unsent.send(answer(1), None, at(1));
        let piece = body.frame().await.unwrap().unwrap().into_data().unwrap();
        assert!(unsent.0.answers.take_back(1));
        assert_eq!(unsent.held().0, ANSWER_CHUNK_BYTES);
        assert!(body.frame().await.unwrap().is_err());
        drop(piece);
        assert_eq!(unsent.held(), (0, 0));
    }

    /// Where all the room is with connections that took their answers and do not send them, none can
    /// be ended. A connection that has nothing goes on all the same, after a while.
    #[tokio::test(start_paused = true)]
    async fn clients_that_are_stuck_do_not_keep_the_others_out_for_ever() {
        let unsent = Unsent::new(TURN_BYTES, TURN_BYTES);
        unsent.set_unread_after(NEVER);
        let mut stuck = unsent.send(answer(1), None, at(1));
        let mut taken = Vec::new();
        while let Some(piece) = stuck.frame().await {
            taken.push(piece.unwrap());
        }
        let minute = Duration::from_secs(60);
        let mut own = Box::pin(unsent.turn(at(1), TURN_BYTES));
        let mut other = Box::pin(unsent.turn(at(2), TURN_BYTES));
        assert!(come(&mut own).is_none());
        assert!(tokio::time::timeout(minute, &mut other).await.is_err(), "not at once");
        unsent.set_unread_after(Duration::ZERO);
        // `looked` goes by the clock of the system, which stands still for nobody.
        std::thread::sleep(LOOK_EVERY / 2);
        let room = tokio::time::timeout(minute, other).await.expect("it has nothing");
        assert_eq!((unsent.held(), unsent.taken_back()), ((2 * TURN_BYTES, 1), 0));
        std::thread::sleep(LOOK_EVERY / 2);
        assert!(tokio::time::timeout(minute, &mut own).await.is_err(), "it has only to read");
        // The answer of one that went past them is sent, and they are as stuck as before.
        let full_since = unsent.0.state().full_since;
        drop(room);
        assert_eq!(unsent.held().0, TURN_BYTES);
        assert!(full_since.is_some() && unsent.0.state().full_since == full_since);
        let room = come(&mut Box::pin(async { unsent.count(at(2), TURN_BYTES) }));
        let mut third = Box::pin(unsent.turn(at(3), TURN_BYTES));
        std::thread::sleep(LOOK_EVERY / 2);
        assert!(tokio::time::timeout(minute, &mut third).await.is_err(), "up to twice as much");
        drop((room, taken, stuck, own, third));
        assert_eq!(unsent.held(), (0, 0));
    }

    /// Of small answers a connection that has none has its next one, whatever the others have, up to
    /// twice the bound. One that has some waits for the bounds.
    #[tokio::test]
    async fn who_has_no_small_answer_that_waits_does_not_wait() {
        const ONE: usize = ANSWER_CHUNK_BYTES;
        let small = Unsent::of_small(2 * ONE, ONE);
        let send = |port| small.send_small(vec![b'x'; ONE].into(), None, at(port));
        assert_eq!(
            small.send_small(vec![b'x'; TOO_SMALL_TO_COUNT].into(), None, at(1)).len(),
            4096
        );
        assert_eq!(small.held().0, 0, "the smallest are not counted");
        let (first, second) = (send(1), send(2));
        assert!(!small.has_room(at(1)) && small.has_room(at(3)));
        let mut waits = Box::pin(small.turn(at(1), ONE));
        assert!(come(&mut waits).is_none());
        let third = send(3);
        // All of it is taken still, and this one has nothing any more.
        drop(first);
        let room = come(&mut waits).expect("its turn");
        let fourth = send(4);
        assert_eq!(small.held().0, 4 * ONE);
        assert!(!small.has_room(at(5)), "twice the bound");
        drop((second, third, fourth, room));
        assert_eq!(small.held(), (0, 0));
        assert!(small.0.state().of_each.is_empty());
    }
}
