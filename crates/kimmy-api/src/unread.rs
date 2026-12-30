//! The pages of documents that are being sent (ADR-322), and what becomes of one that is not read.
//!
//! A page has its share of the memory of all pages until its last piece has been taken, which is as
//! long as its client likes. One client that stopped in the middle of a large page would keep all
//! others from theirs. So whoever finds no room takes it from the pages that nobody reads: their
//! pieces are dropped, and their bodies end with an error. While nobody needs the room, nothing is
//! taken from a page.

use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, Weak};
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

use axum::body::{Bytes, HttpBody};
use http_body::{Frame, SizeHint};
use kimmy_query::budget::Lease;

use crate::limits::{ANSWER_CHUNK_BYTES, HeldBody};
use crate::unsent;

/// How long a connection may take nothing of a page before the page counts as not read.
///
/// The connection asks for the next pieces when it has sent the last ones, and not each time that
/// the client reads. With 4 MB for the buffer of a socket, the most that Linux gives one by itself,
/// there are up to 2 MB between two of these times, so a client that reads 100 KB in a second is in
/// time. It is not the time that a request may take: a node that gives its requests less would end
/// the pages of such clients.
pub(crate) const UNREAD_AFTER: Duration = Duration::from_secs(30);

/// What a page has of an account until it has been sent.
#[derive(Debug)]
pub(crate) enum Room {
    /// Of the account of the pages.
    Large(Lease),
    /// Of what may wait to be sent beside that. Each piece on its way has it too, until it is written.
    Small(Arc<unsent::Room>),
}

impl Room {
    fn bytes(&self) -> usize {
        match self {
            Self::Large(lease) => lease.bytes(),
            Self::Small(room) => room.bytes(),
        }
    }

    /// Give it back, but for the pieces that are on their way: how much that is.
    fn give_back(self) -> usize {
        let has = self.bytes();
        let Self::Small(room) = self else { return has };
        let on_their_way = (Arc::strong_count(&room) - 1) * ANSWER_CHUNK_BYTES;
        room.resize(on_their_way.min(has));
        has.saturating_sub(on_their_way)
    }
}

impl From<Lease> for Room {
    fn from(lease: Lease) -> Self {
        Self::Large(lease)
    }
}

impl From<unsent::Room> for Room {
    fn from(room: unsent::Room) -> Self {
        Self::Small(Arc::new(room))
    }
}

/// All pages that are being sent.
#[derive(Debug)]
pub(crate) struct Unread {
    pages: Mutex<Vec<Weak<Page>>>,
    after: Mutex<Duration>,
    taken_back: AtomicU64,
}

impl Default for Unread {
    fn default() -> Self {
        let (pages, taken_back) = Default::default();
        Self { pages, after: UNREAD_AFTER.into(), taken_back }
    }
}

fn lock<T>(of: &Mutex<T>) -> MutexGuard<'_, T> {
    of.lock().unwrap_or_else(PoisonError::into_inner)
}

impl Unread {
    /// `body` as one that has `room` until it has been sent, or until somebody else needs that and
    /// `client` does not read.
    pub(crate) fn send(
        &self,
        body: HeldBody<Option<Lease>>,
        room: impl Into<Room>,
        client: Option<SocketAddr>,
    ) -> PageBody {
        let left = Left { body, room: room.into(), since: Instant::now() };
        let page =
            Arc::new(Page { state: State { left: Some(left), ended: false }.into(), client });
        let mut pages = lock(&self.pages);
        pages.retain(|page| page.strong_count() > 0);
        pages.push(Arc::downgrade(&page));
        PageBody(page)
    }

    /// Take `bytes` or more from the pages that are not read, those first that have not been for the
    /// longest. If these have not as much, none loses anything. Whether room was made.
    pub(crate) fn take_back(&self, bytes: usize) -> bool {
        let (now, after) = (Instant::now(), *lock(&self.after));
        let mut unread: Vec<(Instant, usize, Arc<Page>)> = lock(&self.pages)
            .iter()
            .filter_map(Weak::upgrade)
            .filter_map(|page| page.unread(now, after).map(|(since, room)| (since, room, page)))
            .collect();
        if unread.iter().map(|(_, room, _)| room).sum::<usize>() < bytes {
            return false;
        }
        unread.sort_unstable_by_key(|(since, ..)| *since);
        let mut taken = 0;
        for (.., page) in unread {
            if taken >= bytes {
                break;
            }
            // Its client may have read on since it was looked at.
            let Some(left) = page.end(now, after) else { continue };
            let Left { body, room, since } = left;
            tracing::warn!(
                parent: None,
                client = page.client.map(tracing::field::display),
                bytes = room.bytes(),
                unread_secs = (now - since).as_secs(),
                "a page of documents that its client did not read any more was ended, because another \
                 request needed the memory"
            );
            // Its pieces first, and then the room they had: another page has it at once.
            drop(body);
            self.taken_back.fetch_add(1, Ordering::Relaxed);
            taken += room.give_back();
        }
        taken > 0
    }

    /// How many pages lost their room.
    pub(crate) fn taken_back(&self) -> u64 {
        self.taken_back.load(Ordering::Relaxed)
    }

    /// After what time an answer counts as not read.
    pub(crate) fn after(&self) -> Duration {
        *lock(&self.after)
    }

    pub(crate) fn set_after(&self, after: Duration) {
        *lock(&self.after) = after;
    }
}

/// A page that is being sent.
#[derive(Debug)]
struct Page {
    state: Mutex<State>,
    client: Option<SocketAddr>,
}

#[derive(Debug)]
struct State {
    /// `None` once it was sent or ended.
    left: Option<Left>,
    /// Whether its room went to another request, and its pieces are gone.
    ended: bool,
}

/// What a page has left to send. Dropped, the pieces go before the room.
#[derive(Debug)]
struct Left {
    body: HeldBody<Option<Lease>>,
    room: Room,
    /// When the connection took the last piece, or the page was made.
    since: Instant,
}

impl Page {
    /// Since when nothing has been taken of it, and the room it has, if that is `after` or more.
    fn unread(&self, now: Instant, after: Duration) -> Option<(Instant, usize)> {
        let state = lock(&self.state);
        let left = state.left.as_ref().filter(|left| left.is_unread(now, after))?;
        Some((left.since, left.room.bytes()))
    }

    /// End it if it is unread.
    fn end(&self, now: Instant, after: Duration) -> Option<Left> {
        let mut state = lock(&self.state);
        let left = state.left.take_if(|left| left.is_unread(now, after))?;
        state.ended = true;
        Some(left)
    }
}

impl Left {
    fn is_unread(&self, now: Instant, after: Duration) -> bool {
        // One whose last piece was taken is complete, and is about to be dropped.
        !self.body.is_end_stream() && now.saturating_duration_since(self.since) >= after
    }
}

/// The body of a page: its pieces, or an error where they were taken back. The connection ends with
/// that, or the stream of the request in HTTP/2, so no client can take what it has for the page.
pub(crate) struct PageBody(Arc<Page>);

impl Drop for PageBody {
    /// Its client left, or has all of it. The system can keep the last piece from a client that is
    /// gone for minutes, and that piece keeps no more room than it is long.
    fn drop(&mut self) {
        let left = lock(&self.0.state).left.take();
        if let Some(Left { body, room, .. }) = left {
            drop(body);
            room.give_back();
        }
    }
}

impl HttpBody for PageBody {
    type Data = Bytes;
    type Error = axum::Error;

    fn poll_frame(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
        let mut state = lock(&self.0.state);
        if state.ended {
            return Poll::Ready(Some(Err(axum::Error::new(std::io::Error::other(
                "the client did not read its page, and another request needed the memory",
            )))));
        }
        let Some(left) = &mut state.left else { return Poll::Ready(None) };
        left.since = Instant::now();
        let mut polled = Pin::new(&mut left.body).poll_frame(cx);
        if let (Poll::Ready(Some(Ok(frame))), Room::Small(room)) = (&mut polled, &left.room)
            && let Some(piece) = frame.data_mut()
        {
            *piece = unsent::on_its_way(std::mem::take(piece), Arc::clone(room));
        }
        if matches!(polled, Poll::Ready(None))
            && let Some(left) = state.left.take()
        {
            left.room.give_back();
        }
        polled
    }

    fn is_end_stream(&self) -> bool {
        let state = lock(&self.0.state);
        !state.ended && state.left.as_ref().is_none_or(|left| left.body.is_end_stream())
    }

    fn size_hint(&self) -> SizeHint {
        let state = lock(&self.0.state);
        match &state.left {
            Some(left) => left.body.size_hint(),
            None if state.ended => SizeHint::default(),
            None => SizeHint::with_exact(0),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::future::Future;

    use http_body_util::BodyExt;

    use super::*;
    use crate::limits::{ANSWER_CHUNK_BYTES, PageMemory};
    use crate::second_dispatcher::a_second_dispatcher;

    #[derive(Clone, Default)]
    struct Lines(Arc<Mutex<Vec<u8>>>);

    impl std::io::Write for Lines {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            lock(&self.0).extend_from_slice(buf);
            Ok(buf.len())
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    const NEVER: Duration = Duration::from_secs(3_600);

    /// A page of `pieces` pieces that has `room` of `memory`, for the client at `port`.
    fn page(memory: &PageMemory, pieces: usize, room: usize, port: u16) -> axum::body::Body {
        let mut lease = memory.lease();
        lease.charge(room).unwrap();
        let bytes = vec![Bytes::from(vec![b'x'; pieces * ANSWER_CHUNK_BYTES])];
        memory.send(HeldBody::from_chunks(bytes, None), lease, Some(([127, 0, 0, 1], port).into()))
    }

    /// The next piece, or `None` at the end, or an error.
    fn piece(body: &mut axum::body::Body) -> Result<Option<Bytes>, axum::Error> {
        let mut cx = Context::from_waker(std::task::Waker::noop());
        match std::pin::pin!(body.frame()).as_mut().poll(&mut cx) {
            Poll::Ready(None) => Ok(None),
            Poll::Ready(Some(frame)) => frame.map(|frame| frame.into_data().ok()),
            Poll::Pending => panic!("a page is complete"),
        }
    }

    /// The length of the next piece.
    fn next(body: &mut axum::body::Body) -> Result<Option<usize>, axum::Error> {
        piece(body).map(|piece| piece.map(|piece| piece.len()))
    }

    #[test]
    fn the_pages_unread_for_the_longest_go_first_and_no_more_than_are_needed() {
        let memory = PageMemory::new(100, 0);
        memory.set_unread_after(NEVER);
        let mut pages: Vec<_> = (1..=3).map(|port| page(&memory, 2, 30, port)).collect();
        // The first is the last that was read.
        assert_eq!(next(&mut pages[0]).unwrap(), Some(ANSWER_CHUNK_BYTES));
        let asks = |bytes: usize| {
            let mut lease = memory.lease();
            lease.charge(bytes).map(|()| lease)
        };
        // There are ten.
        assert!(asks(10).is_ok());
        assert!(asks(11).is_err(), "all of them are read");
        memory.set_unread_after(Duration::ZERO);
        // One that is not of a page cannot be taken back, and there is not enough without it: nobody
        // loses anything for nothing.
        let other = asks(10).unwrap();
        assert!(asks(91).is_err());
        assert_eq!((memory.taken_back(), memory.pool().used()), (0, 100));
        drop(other);

        let lines = Lines::default();
        let sink = lines.clone();
        let subscriber = tracing_subscriber::fmt()
            .with_writer(move || sink.clone())
            .without_time()
            .with_ansi(false)
            .finish();
        let _not_alone = a_second_dispatcher();
        let room = tracing::subscriber::with_default(subscriber, || {
            let _of_who_asks = tracing::info_span!("asks").entered();
            asks(40).unwrap()
        });
        assert_eq!((memory.taken_back(), memory.pool().used()), (1, 100));
        let line = String::from_utf8(lock(&lines.0).clone()).unwrap();
        assert!(line.starts_with(" WARN kimmy_api::unread: a page of documents that"), "{line}");
        assert!(line.ends_with("client=127.0.0.1:2 bytes=30 unread_secs=0\n"), "{line}");
        assert_eq!(line.lines().count(), 1, "{line}");

        // The second is over, and says so for as long as somebody asks.
        for _ in 0..2 {
            assert!(!pages[1].is_end_stream());
            let ended = next(&mut pages[1]).unwrap_err().to_string();
            assert!(ended.contains("did not read its page"), "{ended}");
        }
        drop(room);
        let _room = asks(70).unwrap();
        assert_eq!((memory.taken_back(), memory.pool().used()), (2, 100));
        assert!(next(&mut pages[2]).is_err());
        assert_eq!(next(&mut pages[0]).unwrap(), Some(ANSWER_CHUNK_BYTES));
        // All of it was taken, and it is about to be dropped.
        assert!(pages[0].is_end_stream());
        assert!(asks(1).is_err());
        assert_eq!(next(&mut pages[0]).unwrap(), None);
        assert_eq!((memory.taken_back(), memory.pool().used()), (2, 70));
        assert!(pages[0].is_end_stream());
        assert_eq!(next(&mut pages[0]).unwrap(), None);
    }

    /// While nobody needs its room a page is kept, however long it is not read.
    #[test]
    fn a_page_that_is_not_read_is_kept_while_nobody_needs_its_room() {
        let memory = PageMemory::new(100, 0);
        memory.set_unread_after(Duration::ZERO);
        let mut unread = page(&memory, 3, 60, 1);
        for _ in 0..3 {
            drop(page(&memory, 1, 40, 2));
            assert_eq!(next(&mut unread).unwrap(), Some(ANSWER_CHUNK_BYTES));
        }
        assert_eq!((memory.taken_back(), memory.pool().used()), (0, 60));
        assert_eq!(next(&mut unread).unwrap(), None);
        assert_eq!(memory.pool().used(), 0);
    }

    /// One that waits for others takes the room of a page that nobody has read for long enough only
    /// since it waits.
    #[test]
    fn a_page_that_waits_takes_the_room_of_one_that_is_not_read_any_more() {
        let memory = PageMemory::new(100, 0);
        memory.set_unread_after(NEVER);
        let mut waits = memory.lease();
        waits.charge(10).unwrap();
        let mut unread = page(&memory, 1, 60, 1);
        std::thread::scope(|scope| {
            let asks = scope.spawn(|| waits.charge(50));
            std::thread::sleep(Duration::from_millis(200));
            assert!(!asks.is_finished(), "it is the older of the two, and waits");
            memory.set_unread_after(Duration::from_millis(100));
            asks.join().unwrap().unwrap();
        });
        assert_eq!((memory.taken_back(), memory.pool().used()), (1, 60));
        assert!(next(&mut unread).is_err());
    }

    /// What else a page holds goes back with it, and the connection keeps no more of it than it took.
    #[test]
    fn a_page_that_ends_gives_back_all_that_it_holds() {
        let (memory, others) = (PageMemory::new(100, 0), PageMemory::new(100, 0));
        memory.set_unread_after(Duration::ZERO);
        let (mut room, mut covers) = (memory.lease(), others.lease());
        room.charge(100).unwrap();
        covers.charge(7).unwrap();
        let bytes = Bytes::from(vec![b'x'; 3 * ANSWER_CHUNK_BYTES]);
        let held = bytes.clone();
        let mut body = memory.send(HeldBody::from_chunks(vec![bytes], Some(covers)), room, None);
        let taken = piece(&mut body).unwrap().unwrap();
        assert!(!held.is_unique());
        assert!(memory.room_of_a_write(100).is_ok());
        assert_eq!((memory.pool().used(), others.pool().used()), (0, 0));
        assert!(held.is_unique(), "its text is gone");
        assert_eq!(taken.len(), ANSWER_CHUNK_BYTES);

        // Nor of one that was sent.
        room = memory.lease();
        room.charge(100).unwrap();
        let mut body = memory.send(HeldBody::from_chunks(vec![held.clone()], None), room, None);
        let sent: Vec<_> = (0..3).map(|_| piece(&mut body)).collect();
        drop(body);
        assert!(sent.iter().all(Result::is_ok) && held.is_unique());
    }
}
