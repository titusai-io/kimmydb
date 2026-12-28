//! What the bodies of requests take in memory, worked out before they are parsed (ADR-319).
//!
//! JSON is far smaller than what is made of it. `[1],` is four bytes, and as the operand of a
//! filter it takes more than a kilobyte: a value, a second one in BSON, and what the filter keeps
//! of it, each with a vector of its own. So a body well within `server.max_body_bytes` can take
//! hundreds of megabytes, and a few of them at one time ended a member.
//!
//! [`Tally`] reads the bytes of a body as they come and counts what stands in it, which says what
//! it can take at most. [`RequestMemory`] is the account of the node that a request takes that
//! from before anything is parsed, and gives it back to when it has been answered. A request waits
//! for its turn there, in the order in which the bodies were complete.

use std::cell::RefCell;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::task::{Context, Poll, ready};
use std::time::{Duration, Instant};

use axum::body::{Body, Bytes, HttpBody};
use axum::extract::MatchedPath;
use http_body::{Frame, SizeHint};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

use crate::error::ApiError;

/// The account of a state that nobody has given a figure (tests and embedders): 1 GiB. A member
/// sets the one `kimmyd` derives from its memory.
pub const DEFAULT_REQUEST_MEMORY_BYTES: usize = 1024 * 1024 * 1024;

/// A body that takes less than this takes nothing from the account and waits for nobody, so point
/// operations and small batches are never behind a large one. It is a thousandth of what the least
/// member has, and bodies are parsed on the threads of the runtime, one for each processor.
pub const LIGHT_BYTES: usize = 256 * 1024;

/// How long a request waits for its share, as one waits for the memory of expressions (ADR-314).
pub const LONGEST_WAIT: Duration = Duration::from_secs(5);

/// The account is kept in KiB, because a semaphore gives out at most `u32::MAX` at once.
const UNIT: usize = 1024;

/// What a body is for, as far as it changes what the body takes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Door {
    /// New documents. They are read once and stored, and a bulk load is made of them.
    Insert,
    /// Everything else: a filter, an update, a pipeline, a call of a tool.
    Other,
}

impl Door {
    /// The door of the route `path`; one not named here is taken for what costs the most.
    pub(crate) fn of(path: Option<&MatchedPath>) -> Self {
        match path.map(MatchedPath::as_str) {
            Some("/v1/db/{db}/coll/{coll}/docs" | "/v1/db/{db}/coll/{coll}/bulk") => Self::Insert,
            _ => Self::Other,
        }
    }

    /// What each thing that stands in a body takes of memory, at the peak of the request: what was
    /// measured at the door that takes the most, and a fifth more, for the allocator.
    /// `kimmy-mcp/tests/request_body_memory.rs` measures each kind of value at the doors and holds
    /// these to be enough.
    const fn each(self) -> Each {
        match self {
            Self::Insert => Each { byte: 12, array: 750, document: 850, field: 550, value: 560 },
            Self::Other => {
                Each { byte: 28, array: 2_200, document: 3_600, field: 2_000, value: 1_500 }
            }
        }
    }
}

/// Bytes of memory for each thing in a body.
#[derive(Clone, Copy)]
struct Each {
    /// A byte of the body: the body itself, and each copy of a text.
    byte: usize,
    /// An array: its place in what it stands in, and a vector of its own.
    array: usize,
    /// A document: its place, and a map of its own.
    document: usize,
    /// A field of a document: its name, and its place in the map.
    field: usize,
    /// Any other value: its place in what it stands in.
    value: usize,
}

/// A body shorter than this is light whatever is in it, and is not looked at. The densest ones, of
/// arrays in arrays, take up to 900 bytes for each of their own.
const SHORT_BODY_BYTES: u64 = 256;

/// What stands in a JSON text, counted from its bytes in one pass, in whatever pieces they come.
///
/// It is a count and not a parser: what is no JSON is refused by the parser after it, and until
/// then costs no more than it was counted for, because a parser makes nothing that has no bracket,
/// comma or colon of its own.
#[derive(Clone, Debug, Default)]
pub struct Tally {
    bytes: usize,
    arrays: usize,
    documents: usize,
    /// The colons: one for each field of a document.
    fields: usize,
    /// The commas: with one for each container, there are no more values than this.
    commas: usize,
    in_text: bool,
    escaped: bool,
}

impl Tally {
    /// Count the next piece of the body.
    pub fn count(&mut self, piece: &[u8]) {
        self.bytes += piece.len();
        for &byte in piece {
            if self.in_text {
                match byte {
                    _ if self.escaped => self.escaped = false,
                    b'\\' => self.escaped = true,
                    b'"' => self.in_text = false,
                    _ => {}
                }
            } else {
                match byte {
                    b'"' => self.in_text = true,
                    b',' => self.commas += 1,
                    b':' => self.fields += 1,
                    b'[' => self.arrays += 1,
                    b'{' => self.documents += 1,
                    _ => {}
                }
            }
        }
    }

    /// The memory that parsing, holding and answering the body takes at most.
    pub fn takes(&self, door: Door) -> usize {
        let each = door.each();
        // Every value but the first of a container has a comma before it, and one of a field that
        // is a container is counted as one.
        let values = self.commas + 1;
        [
            (self.bytes, each.byte),
            (self.arrays, each.array),
            (self.documents, each.document),
            (self.fields, each.field),
            (values, each.value),
        ]
        .into_iter()
        .fold(0, |sum, (many, each)| sum.saturating_add(many.saturating_mul(each)))
    }
}

/// The memory that the bodies of all requests of a node may take together (ADR-319).
#[derive(Debug)]
pub struct RequestMemory {
    shares: Arc<Semaphore>,
    whole: u32,
    refused: AtomicU64,
}

impl Default for RequestMemory {
    fn default() -> Self {
        Self::new(DEFAULT_REQUEST_MEMORY_BYTES)
    }
}

impl RequestMemory {
    pub fn new(bytes: usize) -> Self {
        let whole = u32::try_from(bytes / UNIT).unwrap_or(u32::MAX).max(1);
        Self { shares: Arc::new(Semaphore::new(whole as usize)), whole, refused: AtomicU64::new(0) }
    }

    /// The whole account.
    pub fn bytes(&self) -> usize {
        self.whole as usize * UNIT
    }

    /// What is held now, with what is set aside for the request that waits first.
    pub fn held(&self) -> usize {
        (self.whole as usize).saturating_sub(self.shares.available_permits()) * UNIT
    }

    /// The requests that waited and were refused, since start.
    pub fn refusals(&self) -> u64 {
        self.refused.load(Ordering::Relaxed)
    }

    /// Take `bytes`, or all there is where it is more: such a request runs when no other holds
    /// anything, and is not refused for its size. Requests are served in the order they came, so
    /// one that takes much is not passed by all that take less.
    pub async fn take(&self, bytes: usize, until: Option<Instant>) -> Result<Held, ApiError> {
        let share = u32::try_from(bytes.div_ceil(UNIT)).unwrap_or(u32::MAX).min(self.whole);
        if let Ok(permit) = Arc::clone(&self.shares).try_acquire_many_owned(share) {
            return Ok(Held { _share: permit });
        }
        let left = until.map(|at| at.saturating_duration_since(Instant::now()));
        let wait = left.map_or(LONGEST_WAIT, |left| left.min(LONGEST_WAIT));
        let turn = Arc::clone(&self.shares).acquire_many_owned(share);
        match tokio::time::timeout(wait, turn).await {
            Ok(Ok(permit)) => Ok(Held { _share: permit }),
            // The account is never closed, so what ends here is the wait.
            Ok(Err(_)) | Err(_) => {
                self.refused.fetch_add(1, Ordering::Relaxed);
                Err(ApiError::memory_busy(format!(
                    "the body of this request takes up to {} MB of memory once it is parsed, and \
                     the bodies of other requests have what it waited {:.1} s for; nothing was \
                     read or written",
                    (share as usize * UNIT).div_ceil(1_000_000),
                    wait.as_secs_f64(),
                )))
            }
        }
    }
}

/// A share of the account, given back when it is dropped.
#[derive(Debug)]
pub struct Held {
    _share: OwnedSemaphorePermit,
}

/// Where the share of one request is put when its body is complete, or why it got none.
#[derive(Clone, Debug, Default)]
pub struct Share(Arc<Mutex<Option<Result<Held, ApiError>>>>);

impl Share {
    fn put(&self, outcome: Result<Held, ApiError>) {
        *self.0.lock().unwrap_or_else(PoisonError::into_inner) = Some(outcome);
    }

    /// The refusal, where the body was not let in.
    pub fn refusal(&self) -> Option<ApiError> {
        let mut outcome = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        match outcome.take() {
            Some(Err(refusal)) => Some(refusal),
            other => {
                *outcome = other;
                None
            }
        }
    }

    fn take(&self) -> Option<Held> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner).take()?.ok()
    }
}

/// `body` as one that ends only when the memory for what is in it has been taken, and what holds
/// that memory. The wait is the body's, so nothing that reads it needs to know of the account, and
/// no thread waits. `until` is when the request has to be answered.
///
/// A body too short to take much is handed back as it is.
pub fn weigh(
    memory: &Arc<RequestMemory>,
    door: Door,
    body: Body,
    until: Option<Instant>,
) -> (Body, Share) {
    let share = Share::default();
    if HttpBody::size_hint(&body).upper().is_some_and(|n| n < SHORT_BODY_BYTES) {
        return (body, share);
    }
    let weighed = WeighedBody {
        inner: body,
        door,
        tally: Tally::default(),
        memory: Arc::clone(memory),
        until,
        share: share.clone(),
        turn: None,
        ended: false,
    };
    (Body::new(weighed), share)
}

type Turn = Pin<Box<dyn Future<Output = Result<Held, ApiError>> + Send>>;

struct WeighedBody {
    inner: Body,
    door: Door,
    tally: Tally,
    memory: Arc<RequestMemory>,
    until: Option<Instant>,
    share: Share,
    /// The wait for the share, once the body is complete.
    turn: Option<Turn>,
    ended: bool,
}

#[derive(Debug, thiserror::Error)]
#[error("the memory for the body was held by other requests")]
struct NotLetIn;

impl HttpBody for WeighedBody {
    type Data = Bytes;
    type Error = axum::Error;

    fn poll_frame(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
        let this = self.get_mut();
        if this.ended {
            return Poll::Ready(None);
        }
        if this.turn.is_none() {
            let frame = ready!(Pin::new(&mut this.inner).poll_frame(cx));
            if let Some(frame) = frame {
                if let Some(data) = frame.as_ref().ok().and_then(|frame| frame.data_ref()) {
                    this.tally.count(data);
                }
                return Poll::Ready(Some(frame));
            }
            let takes = this.tally.takes(this.door);
            if takes < LIGHT_BYTES {
                this.ended = true;
                return Poll::Ready(None);
            }
            let (memory, until) = (Arc::clone(&this.memory), this.until);
            this.turn = Some(Box::pin(async move { memory.take(takes, until).await }));
        }
        let Some(turn) = this.turn.as_mut() else { return Poll::Ready(None) };
        let outcome = ready!(turn.as_mut().poll(cx));
        this.turn = None;
        this.ended = true;
        let let_in = outcome.is_ok();
        this.share.put(outcome);
        Poll::Ready(if let_in { None } else { Some(Err(axum::Error::new(NotLetIn))) })
    }

    /// Not when the last byte has come: the wait is after it.
    fn is_end_stream(&self) -> bool {
        self.ended
    }

    fn size_hint(&self) -> SizeHint {
        self.inner.size_hint()
    }
}

tokio::task_local! {
    /// The share of the request this task serves, kept until it has been answered.
    static KEPT: RefCell<Option<Held>>;
}

/// Run `work`, a request, and give back what its body holds when it ends in whatever way: with an
/// answer, by a panic, or dropped because the client has left or the time is over.
pub fn give_back_after<F: Future>(work: F) -> impl Future<Output = F::Output> {
    KEPT.scope(RefCell::new(None), work)
}

/// Keep the share of a body that has been parsed until the request has been answered.
pub(crate) fn keep(share: &Share) {
    if let Some(held) = share.take() {
        // Outside a request with a deadline nothing says when it has been answered.
        let _ = KEPT.try_with(|kept| kept.replace(Some(held)));
    }
}

/// That the caller of a request has shown who it is, in the request's extensions: who has not can
/// take nothing from the account, and so cannot keep others from it.
#[derive(Clone, Copy, Debug)]
pub(crate) struct LoggedIn;

#[cfg(test)]
mod tests {
    use super::*;

    fn tally(text: &str) -> Tally {
        let mut tally = Tally::default();
        tally.count(text.as_bytes());
        tally
    }

    /// Containers, fields, commas.
    fn seen(text: &str) -> (usize, usize, usize, usize) {
        let t = tally(text);
        (t.arrays, t.documents, t.fields, t.commas)
    }

    #[test]
    fn what_stands_in_a_text_is_not_counted() {
        assert_eq!(seen(r#"{"a":[1,2,{"b":[]}],"c":"x"}"#), (2, 2, 3, 3));
        assert_eq!(seen(r#"{"[{,:":"]},[{:,","b":1}"#), (0, 1, 2, 1));
        assert_eq!(seen(r#"["\"[[[",[]]"#), (2, 0, 0, 1), "an escaped quote ends no text");
        assert_eq!(seen(r#"["\\",[]]"#), (2, 0, 0, 1), "an escaped backslash escapes no quote");
        assert_eq!(seen(r#"["\\\"",[]]"#), (2, 0, 0, 1));
        assert_eq!(seen("[\"\u{e9}\u{5b57}\",[]]"), (2, 0, 0, 1));
    }

    /// The pieces a body comes in are cut anywhere.
    #[test]
    fn a_body_in_pieces_is_counted_as_one_in_one_piece() {
        let text = r#"{"a\\\"[":[1,"\\",{"b":"\"]"}],"c":null}"#;
        let whole = tally(text);
        for first in 0..=text.len() {
            for second in first..=text.len() {
                let mut cut = Tally::default();
                for piece in [&text[..first], &text[first..second], &text[second..]] {
                    cut.count(piece.as_bytes());
                }
                assert_eq!(format!("{cut:?}"), format!("{whole:?}"), "cut at {first}, {second}");
            }
        }
    }

    const KIB: usize = 1024;

    fn account(kib: usize) -> Arc<RequestMemory> {
        Arc::new(RequestMemory::new(kib * KIB))
    }

    async fn soon<T>(work: impl Future<Output = T>) -> Option<T> {
        tokio::time::timeout(Duration::from_millis(20), work).await.ok()
    }

    #[tokio::test]
    async fn a_request_that_takes_much_is_not_passed_by_those_that_take_less() {
        let memory = account(10);
        let first = memory.take(6 * KIB, None).await.unwrap();
        let mut large = Box::pin(memory.take(8 * KIB, None));
        assert!(soon(&mut large).await.is_none(), "4 of 10 are free");
        let mut small = Box::pin(memory.take(3 * KIB, None));
        assert!(soon(&mut small).await.is_none(), "it came after one that waits");
        drop(first);
        let large = soon(&mut large).await.expect("8 of 10 are free").unwrap();
        assert!(soon(&mut small).await.is_none(), "2 of 10 are free");
        drop(large);
        let small = soon(&mut small).await.expect("all is free").unwrap();
        assert_eq!(memory.held(), 3 * KIB);
        drop(small);
        assert_eq!((memory.held(), memory.refusals()), (0, 0));
    }

    #[tokio::test]
    async fn a_request_over_the_whole_account_runs_when_no_other_does() {
        let memory = account(10);
        let other = memory.take(KIB, None).await.unwrap();
        let mut over = Box::pin(memory.take(5_000 * KIB, None));
        assert!(soon(&mut over).await.is_none());
        drop(other);
        let over = soon(&mut over).await.expect("it is alone").unwrap();
        assert_eq!(memory.held(), 10 * KIB);
        assert!(soon(memory.take(KIB, None)).await.is_none());
        drop(over);
        assert_eq!(memory.held(), 0);
    }

    #[tokio::test(start_paused = true)]
    async fn a_request_waits_five_seconds_and_never_past_its_deadline() {
        let memory = account(10);
        let held = memory.take(10 * KIB, None).await.unwrap();
        let far = Some(Instant::now() + Duration::from_secs(60));
        let near = Some(Instant::now() + Duration::from_secs(2));
        for (until, wait) in [(None, 5), (far, 5), (near, 2)] {
            let started = tokio::time::Instant::now();
            let refusal = memory.take(KIB, until).await.expect_err("all is held");
            let waited = started.elapsed().as_secs_f64();
            assert!((waited - f64::from(wait)).abs() < 0.1, "{waited} s of {wait}");
            assert_eq!(refusal.status, axum::http::StatusCode::SERVICE_UNAVAILABLE);
            assert_eq!(refusal.retry(), crate::error::Retry::Wait);
            assert!(refusal.retry_after_secs.is_some());
        }
        assert_eq!(memory.refusals(), 3);
        drop(held);
        assert_eq!(memory.held(), 0, "one that gave up keeps nothing");
    }

    /// `[[1],[1],..]` of about `bytes`, in frames of a few KB.
    fn heavy(bytes: usize) -> (Body, String) {
        let text = format!("[{}]", vec!["[1]"; bytes / 4].join(","));
        let frames: Vec<_> =
            text.as_bytes().chunks(3_001).map(|c| Ok::<_, axum::Error>(c.to_vec())).collect();
        (Body::from_stream(futures::stream::iter(frames)), text)
    }

    #[tokio::test]
    async fn a_body_ends_when_its_memory_has_been_taken_and_comes_as_it_was_sent() {
        let memory = account(100_000);
        let all = memory.take(100_000 * KIB, None).await.unwrap();
        let (body, text) = heavy(8_000);
        let takes = tally(&text).takes(Door::Other);
        assert!(takes > LIGHT_BYTES);
        let (body, share) = weigh(&memory, Door::Other, body, None);
        let mut read = Box::pin(axum::body::to_bytes(body, usize::MAX));
        assert!(soon(&mut read).await.is_none(), "the account is held by another");
        drop(all);
        let bytes = soon(&mut read).await.expect("the account is free").unwrap();
        assert_eq!(bytes, text.as_bytes());
        assert_eq!(memory.held(), takes.next_multiple_of(KIB));
        assert!(share.refusal().is_none());
        drop((read, share));
        assert_eq!(memory.held(), 0);
    }

    #[tokio::test(start_paused = true)]
    async fn a_body_that_was_not_let_in_fails_and_says_why() {
        let memory = account(1_000);
        let _all = memory.take(1_000 * KIB, None).await.unwrap();
        let (body, share) = weigh(&memory, Door::Insert, heavy(8_000).0, None);
        assert!(axum::body::to_bytes(body, usize::MAX).await.is_err());
        assert!(share.refusal().unwrap().message.contains("bodies of other requests"));
    }

    #[tokio::test]
    async fn a_light_body_takes_nothing_and_waits_for_nobody() {
        let memory = account(1_000);
        let _all = memory.take(1_000 * KIB, None).await.unwrap();
        for (body, text) in [heavy(40), heavy(260)] {
            let (body, _share) = weigh(&memory, Door::Other, body, None);
            let read = soon(axum::body::to_bytes(body, usize::MAX)).await;
            assert_eq!(read.expect("it does not wait").unwrap(), text.as_bytes());
        }
    }

    /// However a request ends, what its body held is free again.
    #[tokio::test]
    async fn the_memory_goes_back_when_the_request_ends_in_any_way() {
        let memory = account(1_000);
        let request = |memory: Arc<RequestMemory>| async move {
            let share = Share::default();
            share.put(memory.take(700 * KIB, None).await);
            keep(&share);
            drop(share);
            assert_eq!(memory.held(), 700 * KIB, "it is kept beyond the reading of the body");
        };
        give_back_after(request(Arc::clone(&memory))).await;
        assert_eq!(memory.held(), 0, "answered");

        let panics = give_back_after({
            let work = request(Arc::clone(&memory));
            async move {
                work.await;
                panic!("a handler that fails");
            }
        });
        assert!(tokio::spawn(panics).await.unwrap_err().is_panic());
        assert_eq!(memory.held(), 0, "ended by a panic");

        let mut left = Box::pin(give_back_after({
            let work = request(Arc::clone(&memory));
            async move {
                work.await;
                std::future::pending::<()>().await;
            }
        }));
        assert!(soon(&mut left).await.is_none());
        assert_eq!(memory.held(), 700 * KIB);
        drop(left);
        assert_eq!(memory.held(), 0, "the client has left");
    }
}
