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
use std::collections::HashMap;
use std::collections::hash_map::Entry;
use std::future::{Future, poll_fn};
use std::net::SocketAddr;
use std::pin::{Pin, pin};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::task::{Context, Poll, ready};
use std::time::{Duration, Instant};

use axum::body::{Body, Bytes, HttpBody};
use axum::extract::{ConnectInfo, MatchedPath};
use axum::http::{Extensions, Version};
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

/// The most bodies that wait on one connection, for room or for their share. Over HTTP/2 a
/// connection has many requests at one time, and `kimmyd` takes 64 more than this many, so there is
/// always a place for those that need not wait. One connection had 200 of all kinds before bodies
/// could wait, so none that a client had at work then is refused here.
pub const WAIT_ON_ONE_CONNECTION: usize = 448;

/// What a client may send of the body of one HTTP/2 request before the node reads it, which is the
/// window that `kimmyd` gives each of them.
pub const HTTP2_BODY_WINDOW: u32 = 256 * 1024;

/// How long a body waits for its share where the request has no deadline: the time a request has
/// where nobody set another (`server.request_timeout_secs`).
const WAIT_WITHOUT_DEADLINE: Duration = Duration::from_secs(30);

/// The account is kept in KiB, because a semaphore gives out at most `u32::MAX` at once.
const UNIT: usize = 1024;

/// What a body is for, as far as it changes what the body takes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Door {
    /// New documents. They are read once and stored, and a bulk load is made of them.
    Insert,
    /// Vectors that the client made: their numbers are read as the 32-bit floats they are stored as.
    Vectors,
    /// A filter, with the order and the fields that a read asks for.
    Filter,
    /// Everything else: an update, a pipeline, a call of a tool.
    Other,
}

impl Door {
    /// The door of the route `path`; one not named here is taken for what costs the most.
    pub(crate) fn of(path: Option<&MatchedPath>) -> Self {
        match path.map(MatchedPath::as_str) {
            Some("/v1/db/{db}/coll/{coll}/docs" | "/v1/db/{db}/coll/{coll}/bulk") => Self::Insert,
            Some(
                "/v1/db/{db}/coll/{coll}/docs/{id}/vectors"
                | "/v1/db/{db}/coll/{coll}/vectors/bulk",
            ) => Self::Vectors,
            Some(
                "/v1/db/{db}/coll/{coll}/find"
                | "/v1/db/{db}/coll/{coll}/count"
                | "/v1/db/{db}/coll/{coll}/delete",
            ) => Self::Filter,
            _ => Self::Other,
        }
    }

    /// What each thing that stands in a body takes of memory, at the peak of the request: what was
    /// measured at the door that takes the most, and a fifth more, for the allocator.
    /// `kimmy-mcp/tests/request_body_memory.rs` measures each kind of value at the doors and holds
    /// these to be enough.
    const fn each(self) -> Each {
        match self {
            Self::Insert => Each {
                byte: 10,
                array: 150,
                document: 500,
                field: 350,
                item: 215,
                dot: 0,
                level: 0,
            },
            Self::Vectors => {
                Each { byte: 3, array: 480, document: 680, field: 750, item: 340, dot: 0, level: 0 }
            }
            Self::Filter => Each {
                byte: 11,
                array: 860,
                document: 2_620,
                field: 2_030,
                item: 960,
                dot: 10,
                level: 110,
            },
            Self::Other => Each {
                byte: 19,
                array: 1_530,
                document: 2_040,
                field: 3_750,
                item: 1_340,
                dot: 95,
                level: 3_080,
            },
        }
    }
}

/// What a new document takes beside [`Door::Insert`] while it is written. The documents of a bulk
/// insert are written one after the other, so it is counted for the largest of them.
const WRITTEN: Each =
    Each { byte: 0, array: 270, document: 200, field: 710, item: 325, dot: 0, level: 0 };

/// What each document of a bulk insert takes beside what is in it: its `_id`, its entries in the
/// collection and the oplog, and its part of the answer.
const LISTED_BYTES: usize = 1_700;

/// What a read still has of its body when it goes through the documents: the query that was made of
/// it, and at some doors the JSON as well. Measured as [`Door::each`] is.
const KEPT_BY_A_READ: Each =
    Each { byte: 5, array: 480, document: 880, field: 660, item: 320, dot: 125, level: 10 };

/// Bytes of memory for each thing in a body.
#[derive(Clone, Copy)]
struct Each {
    /// A byte of the body: the body itself, and each copy of a text.
    byte: usize,
    /// An array: its place in what it stands in, and a vector of its own.
    array: usize,
    /// A document: its place, and a map of its own.
    document: usize,
    /// A field of a document: its name, its place in the map, and its value if that is plain.
    field: usize,
    /// A plain value in an array: its place there.
    item: usize,
    /// A dot in a text, which begins a name where the text is a path: a level of the tree that the
    /// paths of a projection are.
    dot: usize,
    /// A dot in the name of a field: a document, in each copy of what an update makes. In a new
    /// document neither is anything but a character.
    level: usize,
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
    all: Things,
    /// How many brackets are open.
    depth: usize,
    /// The body is an array, which a bulk insert has its documents in.
    listed: bool,
    /// The documents of such a list, but for the last.
    ended: usize,
    /// What there was at the end of the last of them.
    before: Things,
    /// What the largest of them takes to be written ([`WRITTEN`]).
    written: usize,
    after: After,
    in_text: bool,
    escaped: bool,
    /// The dots in the last text, which is the name of a field if a colon comes next.
    dots: usize,
}

/// How many there are of what takes memory.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct Things {
    bytes: usize,
    arrays: usize,
    documents: usize,
    /// The colons: one for each field of a document.
    fields: usize,
    /// The values in arrays that are neither array nor document. They are what vectors and lists of
    /// ids are made of, and take a fraction of what a field or an array of one value does.
    items: usize,
    /// The dots in texts.
    dots: usize,
    /// Those of them in the names of fields.
    levels: usize,
}

impl Things {
    fn since(self, before: Self) -> Self {
        Self {
            bytes: self.bytes - before.bytes,
            arrays: self.arrays - before.arrays,
            documents: self.documents - before.documents,
            fields: self.fields - before.fields,
            items: self.items - before.items,
            dots: self.dots - before.dots,
            levels: self.levels - before.levels,
        }
    }

    fn take(self, each: Each) -> usize {
        [
            (self.bytes, each.byte),
            (self.arrays, each.array),
            (self.documents, each.document),
            (self.fields, each.field),
            (self.items, each.item),
            (self.dots, each.dot),
            (self.levels, each.level),
        ]
        .into_iter()
        .fold(0, |sum, (many, each)| sum.saturating_add(many.saturating_mul(each)))
    }
}

/// Whether a byte says something to a [`Tally`].
const fn says(byte: u8, in_text: bool) -> bool {
    if in_text {
        matches!(byte, b'"' | b'\\' | b'.')
    } else {
        matches!(
            byte,
            b'[' | b']' | b'{' | b'}' | b':' | b',' | b'"' | b' ' | b'\t' | b'\n' | b'\r'
        )
    }
}

/// How many bytes at the start of `rest` say nothing to a [`Tally`]. It looks at eight of them at a
/// time, as one number, and may stop early outside of texts, at a letter.
fn passed_over(rest: &[u8], in_text: bool) -> usize {
    const EACH: u64 = u64::from_ne_bytes([1; 8]);
    const TOP: u64 = 0x80 * EACH;
    // The top bit of each byte that is `byte`. After the first of those it may be wrong.
    let is = |eight: u64, byte: u8| {
        let zero = eight ^ (u64::from(byte) * EACH);
        zero.wrapping_sub(EACH) & !zero & TOP
    };
    // Between two short values there is nothing to pass over.
    if rest.first().is_none_or(|&byte| says(byte, in_text)) {
        return 0;
    }
    let mut at = 0;
    while let Some(eight) = rest.get(at..).and_then(<[u8]>::first_chunk) {
        let eight = u64::from_le_bytes(*eight);
        let stops = if in_text {
            is(eight, b'"') | is(eight, b'\\') | is(eight, b'.')
        } else {
            // A number is made of `-./0123456789`, which are next to each other. A byte that is no
            // ASCII is taken for one that is 0x80 less: neither says anything.
            let low = eight & !TOP;
            let from = low + u64::from(0x80 - b'-') * EACH;
            let past = low + u64::from(0x80 - b':') * EACH;
            (!from | past) & TOP
        };
        if stops != 0 {
            return at + stops.trailing_zeros() as usize / 8;
        }
        at += 8;
    }
    at + rest[at..].iter().take_while(|&&byte| !says(byte, in_text)).count()
}

/// What the last thing was that a [`Tally`] saw outside of texts, as far as it says whether the end
/// of a value is that of a plain one in an array: a field has a colon before its value.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
enum After {
    /// A bracket that opens, or a comma: a value or the name of a field can come.
    #[default]
    Start,
    /// The first byte of a plain value or a name.
    Plain,
    /// A colon, and the value after it.
    Colon,
    /// A bracket that closes.
    End,
}

impl Tally {
    /// The least that there is in a body of `bytes`.
    fn of_bytes(bytes: usize) -> Self {
        Self { all: Things { bytes, ..Things::default() }, ..Self::default() }
    }

    /// Count the next piece of the body. The insides of texts and of numbers are most of a body and
    /// say nothing but their length, so they are passed over ([`passed_over`]): each request pays for
    /// its count, and one of vectors would pay the most.
    pub fn add(&mut self, piece: &[u8]) {
        let came = self.all.bytes;
        let mut at = 0;
        while at < piece.len() {
            if self.escaped {
                self.escaped = false;
                at += 1;
                continue;
            }
            let plain = passed_over(&piece[at..], self.in_text);
            if plain > 0 && !self.in_text {
                self.value_begins();
            }
            at += plain;
            let Some(&byte) = piece.get(at) else { break };
            at += 1;
            if self.in_text {
                match byte {
                    b'\\' => self.escaped = true,
                    b'"' => self.in_text = false,
                    b'.' => {
                        self.all.dots += 1;
                        self.dots += 1;
                    }
                    _ => {}
                }
                continue;
            }
            match byte {
                b'[' => {
                    self.all.arrays += 1;
                    self.listed |= self.depth == 0;
                    self.depth += 1;
                    self.after = After::Start;
                }
                b'{' => {
                    self.all.documents += 1;
                    self.depth += 1;
                    self.after = After::Start;
                }
                b':' => {
                    self.all.fields += 1;
                    self.all.levels += std::mem::take(&mut self.dots);
                    self.after = After::Colon;
                }
                b',' => {
                    self.value_ends();
                    if self.listed && self.depth == 1 {
                        self.all.bytes = came + at;
                        self.written = self.written.max(self.all.since(self.before).take(WRITTEN));
                        self.before = self.all;
                        self.ended += 1;
                    }
                    self.after = After::Start;
                }
                b']' | b'}' => {
                    self.value_ends();
                    self.depth = self.depth.saturating_sub(1);
                    self.after = After::End;
                }
                b'"' => {
                    self.value_begins();
                    self.in_text = true;
                }
                b' ' | b'\t' | b'\n' | b'\r' => {}
                _ => self.value_begins(),
            }
        }
        self.all.bytes = came + piece.len();
    }

    /// A plain value or the name of a field, or more of a number that the end of a piece cut.
    fn value_begins(&mut self) {
        self.dots = 0;
        if self.after == After::Start {
            self.after = After::Plain;
        }
    }

    fn value_ends(&mut self) {
        self.all.items += usize::from(self.after == After::Plain);
    }

    /// What a read still has of its body while it goes through the documents ([`settle`]).
    pub fn keeps(&self) -> usize {
        self.all.take(KEPT_BY_A_READ)
    }

    /// The memory that parsing, holding and answering the body takes at most.
    pub fn takes(&self, door: Door) -> usize {
        let written = match door {
            Door::Insert => {
                let largest = self.written.max(self.all.since(self.before).take(WRITTEN));
                largest.saturating_add((self.ended + 1).saturating_mul(LISTED_BYTES))
            }
            Door::Vectors | Door::Filter | Door::Other => 0,
        };
        self.all.take(door.each()).saturating_add(written)
    }
}

/// What one request asks an [`Account`] for, in units.
#[derive(Clone, Copy, Debug)]
struct Ask {
    whole: u32,
    /// How much of that comes from the three quarters that are not for inserts alone.
    of_others: u32,
    /// It has [`Self::of_others`] only until it is in line for the whole, and not until its end.
    until_in_line: bool,
}

/// What the requests of a node take shares of, in the order in which they ask.
#[derive(Debug)]
struct Account {
    shares: Arc<Semaphore>,
    whole: u32,
    /// Three quarters of the account, which every body goes through first that is no insert. A read
    /// can go on for as long as its request may, so without this a few of them would keep every
    /// writer out for that time.
    others: Arc<Semaphore>,
}

impl Account {
    fn new(bytes: usize) -> Self {
        let whole = u32::try_from(bytes / UNIT).unwrap_or(u32::MAX).max(1);
        let shares = Arc::new(Semaphore::new(whole as usize));
        let others = Arc::new(Semaphore::new(Self::for_others(whole) as usize));
        Self { shares, whole, others }
    }

    fn for_others(whole: u32) -> u32 {
        whole - whole / 4
    }

    /// What a request asks for that needs `bytes` for the `door`.
    fn ask(door: Door, bytes: usize) -> Ask {
        let whole = units(bytes);
        let of_others = match door {
            Door::Insert | Door::Vectors => 0,
            Door::Filter | Door::Other => whole,
        };
        Ask { whole, of_others, until_in_line: false }
    }

    /// `ask`, or all there is for its kind where it is more.
    fn at_most(&self, ask: Ask) -> Ask {
        let most = if ask.of_others > 0 { Self::for_others(self.whole) } else { self.whole };
        Ask { whole: ask.whole.min(most), of_others: ask.of_others.min(most), ..ask }
    }

    /// What the update of a very large document asks for, whose copies take `bytes`: three quarters
    /// of the account at most, so it has room beside reads that have a quarter. Those can go on for
    /// long. Where they have more it waits for them in their line, where no insert waits behind it.
    /// Once they have no more it is in the line of all, and a read that comes later is behind it
    /// there. So it need not keep the reads out after that, nor the next update.
    fn ask_of_an_update(&self, bytes: usize) -> Ask {
        let whole = units(bytes).min(Self::for_others(self.whole));
        Ask { whole, of_others: whole.saturating_sub(self.whole / 4), until_in_line: true }
    }

    fn bytes(&self) -> usize {
        self.whole as usize * UNIT
    }

    /// What is held now, with what is set aside for the request that waits first.
    fn held(&self) -> usize {
        (self.whole as usize).saturating_sub(self.shares.available_permits()) * UNIT
    }

    /// Take what `ask` says if it is there now, and no request waits for it.
    fn take_now(&self, ask: Ask) -> Option<Held> {
        let now = |of: &Arc<Semaphore>, share| Arc::clone(of).try_acquire_many_owned(share).ok();
        let other = match ask.of_others {
            0 => None,
            share => Some(now(&self.others, share)?),
        };
        let whole = now(&self.shares, ask.whole)?;
        Some(Held { whole, other: other.filter(|_| !ask.until_in_line), keeps: u32::MAX })
    }

    /// Take what `ask` says, or all there is for its kind where it is more: such a request goes on
    /// when no other of its kind holds anything, and is not refused for its size. Requests are
    /// served in the order they came, so one that takes much is not passed by all that take less.
    ///
    /// The wait is nine tenths of the time the request has left until `until`. An ordinary load of
    /// large bodies waits this long for the writer as well, and one that waits holds nothing that
    /// another needs. The last tenth is for the refusal, which is then the one that says why. The
    /// error is how long it waited.
    async fn take(&self, ask: Ask, until: Option<Instant>) -> Result<Held, Duration> {
        let ask = self.at_most(ask);
        let left = until.map(|at| at.saturating_duration_since(Instant::now()));
        let wait = left.unwrap_or(WAIT_WITHOUT_DEADLINE) * 9 / 10;
        let turn = async {
            let mut other = match ask.of_others {
                0 => None,
                share => Some(Arc::clone(&self.others).acquire_many_owned(share).await?),
            };
            let whole = Arc::clone(&self.shares).acquire_many_owned(ask.whole);
            // Without a bound on what one turn of the task may do, so that it is in line once it was
            // asked, and not only told to come again.
            let mut whole = pin!(tokio::task::unconstrained(whole));
            let now = poll_fn(|cx| Poll::Ready(whole.as_mut().poll(cx))).await;
            if ask.until_in_line {
                other = None;
            }
            let whole = match now {
                Poll::Ready(whole) => whole?,
                Poll::Pending => whole.await?,
            };
            Ok::<_, tokio::sync::AcquireError>(Held { whole, other, keeps: u32::MAX })
        };
        match tokio::time::timeout(wait, turn).await {
            Ok(Ok(held)) => Ok(held),
            // The account is never closed, so what ends here is the wait.
            Ok(Err(_)) | Err(_) => Err(wait),
        }
    }
}

fn units(bytes: usize) -> u32 {
    u32::try_from(bytes.div_ceil(UNIT)).unwrap_or(u32::MAX)
}

/// The connection that a body comes on.
#[derive(Clone, Copy, Debug, Default)]
pub struct Connection {
    client: Option<SocketAddr>,
    http2: bool,
}

impl Connection {
    pub fn of(version: Version, extensions: &Extensions) -> Self {
        let client = extensions.get::<ConnectInfo<SocketAddr>>().map(|of| of.0);
        Self { client, http2: version == Version::HTTP_2 }
    }

    /// The address of the client.
    pub fn client(self) -> Option<SocketAddr> {
        self.client
    }

    /// What there can be in memory of a body of `bytes` before any of it has been read.
    fn unread(self, bytes: usize) -> usize {
        if self.http2 { bytes.min(HTTP2_BODY_WINDOW as usize) } else { bytes }
    }
}

/// The memory that the bodies of all requests of a node may take together (ADR-319).
#[derive(Debug)]
pub struct RequestMemory {
    /// What parsing and answering them takes.
    account: Account,
    /// The bytes of those that arrive or wait for their share of it: half as much, and beside it. A
    /// body has room here before it is read, so one that waits for that has nothing in memory. Who
    /// has a share of the account never waits for room, so the two cannot wait for each other.
    room: Account,
    /// What there may be unread of those that wait for either: twice as much as the account, and of
    /// the inserts as much again as makes a quarter of it theirs. It is in the buffer of the
    /// connection, which counts to the memory of the member too.
    line: Account,
    /// How many of those wait on each connection, by the client's address.
    waiting: Mutex<HashMap<SocketAddr, usize>>,
    refused: AtomicU64,
}

impl Default for RequestMemory {
    fn default() -> Self {
        Self::new(DEFAULT_REQUEST_MEMORY_BYTES)
    }
}

impl RequestMemory {
    pub fn new(bytes: usize) -> Self {
        let (account, room) = (Account::new(bytes), Account::new(bytes / 2));
        let line = Account::new(bytes / 3 * 8);
        let (waiting, refused) = Default::default();
        Self { account, room, line, waiting, refused }
    }

    /// The whole account.
    pub fn bytes(&self) -> usize {
        self.account.bytes()
    }

    /// What is held now, with what is set aside for the request that waits first.
    pub fn held(&self) -> usize {
        self.account.held()
    }

    /// The bodies that wait for their turn, on all connections that are known.
    pub fn waiting(&self) -> usize {
        self.waiting.lock().unwrap_or_else(PoisonError::into_inner).values().sum()
    }

    /// The requests that waited and were refused, since start.
    pub fn refusals(&self) -> u64 {
        self.refused.load(Ordering::Relaxed)
    }

    /// Take `bytes` of the account, or all there is for the `door`, and wait for it for nine tenths
    /// of the time until `until`.
    pub async fn take(
        &self,
        door: Door,
        bytes: usize,
        until: Option<Instant>,
    ) -> Result<Held, ApiError> {
        self.account.take(Account::ask(door, bytes), until).await.map_err(|waited| {
            self.refuse(format!(
                "the body of this request takes up to {} MB of memory once it is parsed, and the \
                 bodies of other requests have what it waited {:.1} s for; nothing was read or \
                 written",
                bytes.div_ceil(1_000_000),
                waited.as_secs_f64(),
            ))
        })
    }

    /// Take `bytes` for the update of a very large document, or three quarters of the account where it
    /// is more ([`Account::ask_of_an_update`]), before the update asks for the writer (ADR-334): the
    /// bodies that are being parsed and answered and the copies of such a document do not fit a small
    /// member together. The update must hold nothing of the account yet, or two of them could wait for
    /// each other.
    async fn take_for_an_update(
        &self,
        bytes: usize,
        until: Option<Instant>,
    ) -> Result<Held, ApiError> {
        let ask = self.account.ask_of_an_update(bytes);
        // Not before one that waits: that has what there is set aside for it.
        if let Some(held) = self.account.take_now(ask) {
            return Ok(held);
        }
        self.account.take(ask, until).await.map_err(|waited| {
            self.refuse(format!(
                "this update changes a very large document and takes up to {} MB of memory, and the \
                 bodies of other requests have what it waited {:.1} s for; nothing was written",
                bytes.div_ceil(1_000_000),
                waited.as_secs_f64(),
            ))
        })
    }

    /// A place in the line for a body of `bytes`. Where there is none the body is refused at once.
    fn line_up(&self, door: Door, bytes: usize, from: Connection) -> Result<Held, ApiError> {
        let unread = from.unread(bytes).min(self.bytes());
        self.line.take_now(Account::ask(door, unread)).ok_or_else(|| {
            self.refuse(
                "the bodies of other requests that wait for their turn have all the memory there \
                 is for waiting; nothing was read or written"
                    .into(),
            )
        })
    }

    /// Count a body that has to wait among those of its connection, where that is known. Where as
    /// many wait as may, it is refused.
    fn wait_on(self: &Arc<Self>, from: Connection) -> Result<Option<Waits>, ApiError> {
        let Some(client) = from.client else { return Ok(None) };
        let mut waiting = self.waiting.lock().unwrap_or_else(PoisonError::into_inner);
        let here = waiting.entry(client).or_default();
        if *here >= WAIT_ON_ONE_CONNECTION {
            return Err(self.refuse(format!(
                "{here} requests of this connection wait for the memory that their bodies take, \
                 and no more may; nothing was read or written"
            )));
        }
        *here += 1;
        Ok(Some(Waits { memory: Arc::clone(self), client }))
    }

    /// Take room for a body of `bytes` that has not been read yet, and wait for it as [`Self::take`]
    /// does.
    async fn admit(
        &self,
        door: Door,
        bytes: usize,
        until: Option<Instant>,
    ) -> Result<Held, ApiError> {
        self.room.take(Account::ask(door, bytes), until).await.map_err(|waited| {
            self.refuse(format!(
                "the bodies of other requests that came first have all the memory there is for \
                 bodies that arrive, which this one waited {:.1} s for; nothing was read or written",
                waited.as_secs_f64(),
            ))
        })
    }

    fn refuse(&self, message: String) -> ApiError {
        self.refused.fetch_add(1, Ordering::Relaxed);
        ApiError::memory_busy(message)
    }
}

/// That a body waits on its connection, until this is dropped.
struct Waits {
    memory: Arc<RequestMemory>,
    client: SocketAddr,
}

impl Drop for Waits {
    fn drop(&mut self) {
        let mut waiting = self.memory.waiting.lock().unwrap_or_else(PoisonError::into_inner);
        if let Entry::Occupied(mut here) = waiting.entry(self.client) {
            *here.get_mut() -= 1;
            if *here.get() == 0 {
                here.remove();
            }
        }
    }
}

/// A share of an account, given back when it is dropped.
#[derive(Debug)]
pub struct Held {
    whole: OwnedSemaphorePermit,
    /// The same share of what is there for all but the inserts.
    other: Option<OwnedSemaphorePermit>,
    /// What the request still needs when its body has been worked up, in units.
    keeps: u32,
}

impl Held {
    /// Give back what is more than the request keeps.
    fn settle(&mut self) {
        for held in [Some(&mut self.whole), self.other.as_mut()].into_iter().flatten() {
            let more = held.num_permits().saturating_sub(self.keeps as usize);
            drop(held.split(more));
        }
    }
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
/// that memory. The waits are the body's, so nothing that reads it needs to know of the account, and
/// no thread waits. `until` is when the request has to be answered, and `most` what a body may have
/// that does not say its length.
///
/// A body too short to take much is handed back as it is.
pub fn weigh(
    memory: &Arc<RequestMemory>,
    door: Door,
    from: Connection,
    body: Body,
    until: Option<Instant>,
    most: usize,
) -> (Body, Share) {
    let share = Share::default();
    let says = HttpBody::size_hint(&body).upper();
    if says.is_some_and(|n| n < SHORT_BODY_BYTES) {
        return (body, share);
    }
    let says = says.map(|n| usize::try_from(n).unwrap_or(usize::MAX));
    let weighed = WeighedBody {
        inner: body,
        door,
        from,
        // A long one takes much whatever is in it.
        heavy: says.is_some_and(|n| Tally::of_bytes(n).takes(door) >= LIGHT_BYTES),
        bytes: says.unwrap_or(most).min(most),
        tally: Tally::default(),
        memory: Arc::clone(memory),
        until,
        share: share.clone(),
        place: None,
        waits: None,
        entry: None,
        room: None,
        refused: None,
        turn: None,
        ended: false,
        came: Gathered::default(),
        most,
    };
    (Body::new(weighed), share)
}

/// The most that a request may send whose caller has not shown who it is: a login, which is a name
/// and a password. It takes nothing from the account, so it must not be able to take much.
pub const UNKNOWN_BODY_BYTES: usize = 64 * 1024;

/// What has come of a body, in one buffer. A body can come in as many pieces as it has bytes, in
/// chunks of one byte or from a client that sends them one by one, and a list of its pieces took
/// forty times its length.
#[derive(Debug, Default)]
struct Gathered {
    /// The first piece, which is all of most bodies and is not copied.
    first: Bytes,
    /// All of them, where there are more.
    all: Vec<u8>,
}

impl Gathered {
    fn len(&self) -> usize {
        self.first.len() + self.all.len()
    }

    /// Add `piece`. `whole` is what the body has at most, if it says so.
    fn add(&mut self, piece: Bytes, whole: Option<usize>) {
        if self.len() == 0 {
            self.first = piece;
            return;
        }
        if self.all.is_empty() {
            self.all.reserve_exact(whole.unwrap_or(0).max(self.first.len() + piece.len()));
            self.all.extend_from_slice(&std::mem::take(&mut self.first));
        }
        self.all.extend_from_slice(&piece);
    }

    fn take(&mut self) -> Bytes {
        let Self { first, all } = std::mem::take(self);
        if all.is_empty() { first } else { all.into() }
    }
}

/// `body` in one piece, for a request that takes nothing from the account. No more is read of it than
/// tells that it is longer than [`UNKNOWN_BODY_BYTES`], which its caller refuses.
pub fn gather(mut body: Body) -> Body {
    let mut came = Gathered::default();
    Body::from_stream(futures::stream::once(std::future::poll_fn(move |cx| {
        loop {
            match ready!(Pin::new(&mut body).poll_frame(cx)) {
                Some(Ok(frame)) => {
                    if let Ok(piece) = frame.into_data() {
                        came.add(piece, None);
                    }
                    if came.len() > UNKNOWN_BODY_BYTES {
                        return Poll::Ready(Ok(came.take()));
                    }
                }
                Some(Err(error)) => return Poll::Ready(Err(error)),
                None => return Poll::Ready(Ok(came.take())),
            }
        }
    })))
}

type Turn = Pin<Box<dyn Future<Output = Result<Held, ApiError>> + Send>>;

/// Whether the `turn` of a body has come. For as long as it has not, the body `waits`.
fn poll_turn(
    turn: &mut Turn,
    waits: &mut Option<Waits>,
    memory: &Arc<RequestMemory>,
    from: Connection,
    cx: &mut Context<'_>,
) -> Poll<Result<Held, ApiError>> {
    let outcome = match turn.as_mut().poll(cx) {
        Poll::Pending if waits.is_some() => return Poll::Pending,
        Poll::Pending => match memory.wait_on(from) {
            Ok(counted) => {
                *waits = counted;
                return Poll::Pending;
            }
            Err(refusal) => Err(refusal),
        },
        Poll::Ready(outcome) => outcome,
    };
    *waits = None;
    Poll::Ready(outcome)
}

struct WeighedBody {
    inner: Body,
    door: Door,
    from: Connection,
    /// It takes something from the account: as much is in what came of it, or it is that long.
    heavy: bool,
    /// How many it has, or how many it may have where it does not say.
    bytes: usize,
    tally: Tally,
    memory: Arc<RequestMemory>,
    until: Option<Instant>,
    share: Share,
    /// Its place in the line, which it has until its share is taken.
    place: Option<Held>,
    /// That it waits, for room or for its share. One that has either at once does not count, so any
    /// number of bodies arrive on a connection where there is memory for them.
    waits: Option<Waits>,
    /// The wait for room for its bytes. Until it has that, nothing more of it is read.
    entry: Option<Turn>,
    /// The room, which it has until its share is taken.
    room: Option<Held>,
    /// Why the body is refused. What still comes of it is dropped, so that the client has sent all
    /// of it when the answer comes, and reads the answer.
    refused: Option<ApiError>,
    /// The wait for the share, once the body is complete.
    turn: Option<Turn>,
    ended: bool,
    /// What has come of it, which goes on when the body is let in.
    came: Gathered,
    /// The most bytes it may have. The layer that refuses a longer one sees only what goes on.
    most: usize,
}

#[derive(Debug, thiserror::Error)]
#[error("the memory for the body was held by other requests")]
struct NotLetIn;

impl WeighedBody {
    /// The end of the body: all of it, or an error for who reads it where it was not let in.
    fn end(
        &mut self,
        outcome: Result<Held, ApiError>,
    ) -> Option<Result<Frame<Bytes>, axum::Error>> {
        self.ended = true;
        (self.place, self.room) = (None, None);
        let let_in = outcome.is_ok();
        self.share.put(outcome);
        if let_in { self.all() } else { Some(Err(axum::Error::new(NotLetIn))) }
    }

    /// All that has come, unless that is nothing.
    fn all(&mut self) -> Option<Result<Frame<Bytes>, axum::Error>> {
        let all = self.came.take();
        (!all.is_empty()).then(|| Ok(Frame::data(all)))
    }
}

impl HttpBody for WeighedBody {
    type Data = Bytes;
    type Error = axum::Error;

    fn poll_frame(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
        let this = self.get_mut();
        loop {
            if this.ended {
                return Poll::Ready(None);
            }
            if let Some(turn) = this.turn.as_mut() {
                let outcome = ready!(poll_turn(turn, &mut this.waits, &this.memory, this.from, cx));
                this.turn = None;
                return Poll::Ready(this.end(outcome));
            }
            if let Some(entry) = this.entry.as_mut() {
                match ready!(poll_turn(entry, &mut this.waits, &this.memory, this.from, cx)) {
                    Ok(room) => this.room = Some(room),
                    Err(refusal) => this.refused = Some(refusal),
                }
                this.entry = None;
            }
            if this.heavy && this.room.is_none() && this.refused.is_none() {
                match this.memory.line_up(this.door, this.bytes, this.from) {
                    Ok(place) => this.place = Some(place),
                    Err(refusal) => {
                        this.refused = Some(refusal);
                        continue;
                    }
                }
                let (memory, door) = (Arc::clone(&this.memory), this.door);
                let (bytes, until) = (this.bytes, this.until);
                this.entry = Some(Box::pin(async move { memory.admit(door, bytes, until).await }));
                continue;
            }
            let frame = ready!(Pin::new(&mut this.inner).poll_frame(cx));
            if let Some(refusal) = this.refused.take() {
                if let Some(Ok(_)) = frame {
                    this.refused = Some(refusal);
                    continue;
                }
                return Poll::Ready(this.end(Err(refusal)));
            }
            if let Some(Err(error)) = frame {
                return Poll::Ready(Some(Err(error)));
            }
            let more = frame.is_some();
            if let Some(Ok(piece)) = frame.map(|frame| frame.map(|frame| frame.into_data())) {
                let Ok(piece) = piece else { continue };
                this.tally.add(&piece);
                let whole = HttpBody::size_hint(&this.inner).upper();
                let whole = whole.map(|rest| usize::try_from(rest).unwrap_or(usize::MAX));
                let whole = whole.map(|rest| (this.came.len() + piece.len()).saturating_add(rest));
                this.came.add(piece, whole.map(|whole| whole.min(this.most)));
                if this.came.len() > this.most {
                    return Poll::Ready(this.all());
                }
            }
            let takes = this.tally.takes(this.door);
            this.heavy |= takes >= LIGHT_BYTES;
            if more {
                continue;
            }
            if takes < LIGHT_BYTES {
                this.ended = true;
                return Poll::Ready(this.all());
            }
            // It may be shorter than it might have been.
            if let Some(room) = &mut this.room {
                room.keeps = units(this.tally.all.bytes);
                room.settle();
            }
            let (memory, door, until) = (Arc::clone(&this.memory), this.door, this.until);
            let keeps = units(this.tally.keeps());
            this.turn = Some(Box::pin(async move {
                Ok(Held { keeps, ..memory.take(door, takes, until).await? })
            }));
        }
    }

    /// Not when the last byte has come: the wait is after it.
    fn is_end_stream(&self) -> bool {
        self.ended
    }

    fn size_hint(&self) -> SizeHint {
        let (rest, came) = (self.inner.size_hint(), self.came.len() as u64);
        let mut all = SizeHint::new();
        all.set_lower(rest.lower().saturating_add(came));
        if let Some(most) = rest.upper() {
            all.set_upper(most.saturating_add(came));
        }
        all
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

/// Keep the share of a body that has been parsed until the work ends that [`give_back_after`] runs.
pub fn keep(share: &Share) {
    if let Some(held) = share.take() {
        // Outside a request with a deadline nothing says when it has been answered.
        let _ = KEPT.try_with(|kept| kept.replace(Some(held)));
    }
}

/// Have the request of this task hold `held` as [`keep`] does.
#[cfg(test)]
pub(crate) fn keep_for_a_test(held: Held) {
    KEPT.with(|kept| kept.replace(Some(held)));
}

/// The request of this task begins to read documents, with its body worked up into a query: it gives
/// back what it needed only until then. A read can go on for as long as its request may.
pub(crate) fn settle() {
    let _ = KEPT.try_with(|kept| {
        if let Some(held) = kept.borrow_mut().as_mut() {
            // For the test that measures what is kept.
            tracing::trace!(target: SETTLED, "the body of the request is worked up");
            held.settle();
        }
    });
}

/// That a write by a filter may go to the engine: [`before_an_update`] has been asked, or the write is
/// a removal. No such write can be made without one, so no route can leave the question out.
pub(crate) struct Room {
    /// What is given back when the write is done.
    _held: Option<Held>,
    of_an_update: bool,
}

impl Room {
    /// A removal makes no copy of its document.
    pub(crate) fn of_a_removal() -> Self {
        Self { _held: None, of_an_update: false }
    }

    /// Hold it to the write that it is used for.
    pub(crate) fn is_for(&self, an_update: bool) {
        debug_assert_eq!(self.of_an_update, an_update, "the room of another kind of write");
    }
}

/// The share of the bodies' memory that an update of what `candidates` name takes before it asks for
/// the writer, and gives back when it is done: none for an ordinary one, and none for a request whose
/// own body has a share already.
///
/// It waits as a body does for its share, and no thread waits with it: who has the share may need one
/// to go on, and there can be more updates that wait than the node has threads. What the document is
/// when the writer comes to it is not looked at again. The write goes on with what it has.
pub(crate) async fn before_an_update(
    state: &crate::state::SharedState,
    meta: &kimmy_storage::CollectionMeta,
    candidates: &kimmy_storage::Candidates,
) -> Result<Room, ApiError> {
    let without = Room { _held: None, of_an_update: true };
    if KEPT.try_with(|kept| kept.borrow().is_some()).unwrap_or(false) {
        return Ok(without);
    }
    let look = || state.engine.memory_of_an_update(meta, candidates);
    // One `_id` is one read, as short as that of a `find`. A list of them can be long.
    let bytes = match candidates {
        kimmy_storage::Candidates::Keys(keys) if keys.len() > 1 => kimmy_storage::blocking(look)?,
        _ => look()?,
    };
    if bytes == 0 {
        return Ok(without);
    }
    let until = crate::limits::request_time_left().map(|left| Instant::now() + left);
    let held = state.request_memory().take_for_an_update(bytes, until).await?;
    Ok(Room { _held: Some(held), ..without })
}

/// The target of the event of a request that [`settle`]s.
pub const SETTLED: &str = "kimmy_api::request_memory::settled";

/// That the caller of a request has shown who it is, in the request's extensions: who has not can
/// take nothing from the account, and so cannot keep others from it.
#[derive(Clone, Copy, Debug)]
pub(crate) struct LoggedIn;

#[cfg(test)]
mod tests {
    use http_body_util::BodyExt;

    use super::*;

    fn tally(text: &str) -> Tally {
        let mut tally = Tally::default();
        tally.add(text.as_bytes());
        tally
    }

    /// Arrays, documents, fields, plain values in arrays.
    fn seen(text: &str) -> (usize, usize, usize, usize) {
        let t = tally(text);
        (t.all.arrays, t.all.documents, t.all.fields, t.all.items)
    }

    #[test]
    fn what_stands_in_a_text_is_not_counted() {
        assert_eq!(seen(r#"{"a":[1,2,{"b":[]}],"c":"x"}"#), (2, 2, 3, 2));
        assert_eq!(seen(r#"{"[{,:":"]},[{:,","b":1}"#), (0, 1, 2, 0));
        assert_eq!(seen(r#"["\"[[[",[]]"#), (2, 0, 0, 1), "an escaped quote ends no text");
        assert_eq!(seen(r#"["\\",[]]"#), (2, 0, 0, 1), "an escaped backslash escapes no quote");
        assert_eq!(seen(r#"["\\\"",[]]"#), (2, 0, 0, 1));
        assert_eq!(seen("[\"\u{e9}\u{5b57}\",[]]"), (2, 0, 0, 1));
        assert_eq!(seen("[ [ 1 ] , [ -1.5e3 , \"a\" ] ,\n null , [ ] , true ]"), (4, 0, 0, 5));
        assert_eq!(seen(r#"{"a" : 1 , "b" : [ {} , 2 ] , "c" : [ "d" ] }"#), (2, 2, 3, 2));
    }

    /// The documents of a bulk insert are written one by one, and one document is written whole.
    #[test]
    fn the_largest_document_of_a_list_counts_once_more() {
        let (small, large) = (r#"{"a":[1,2,3]}"#, r#"{"a":[1,2,3],"b":{"c":[4,"x,y"]}}"#);
        let written = |text: &str| {
            tally(text).takes(Door::Insert) - tally(text).all.take(Door::Insert.each())
        };
        for list in [
            format!("[{small},{large},{small}]"),
            format!("[{large},{small},{small}]"),
            format!("[{small},{small},{large}]"),
        ] {
            // What stands between the documents counts to one of them.
            let beside = 2 * WRITTEN.byte + WRITTEN.array + 2 * LISTED_BYTES;
            assert!((written(large)..=written(large) + beside).contains(&written(&list)), "{list}");
        }
        let both = format!(r#"{{"a":{small},"b":{large}}}"#);
        assert!(written(&both) + LISTED_BYTES > written(small) + written(large));
    }

    #[test]
    fn the_names_of_a_path_are_counted_and_the_point_of_a_number_is_not() {
        let names = |text: &str| (tally(text).all.dots, tally(text).all.levels);
        assert_eq!(names(r#"{"a.b.c":1.5,"d":["$e.f",0.25],"e.f" :"g.h.i"}"#), (6, 3));
        let path = format!(r#"{{"{}":1}}"#, vec!["a"; 101].join("."));
        assert_eq!(names(&path), (100, 100));
        assert_eq!(
            tally(&path).takes(Door::Insert),
            tally(&path.replace('.', "-")).takes(Door::Insert)
        );
    }

    /// The pieces a body comes in are cut anywhere.
    #[test]
    fn a_body_in_pieces_is_counted_as_one_in_one_piece() {
        let document = r#"{"a\\\"[":[1,"\\",{"b":"\"]"}],"c":null}"#;
        let list = r#"[{"a.b":-1.5e3},{"c":"d.e","f":[0.25, 17]}, {}]"#;
        for text in [document, list] {
            let whole = tally(text);
            assert_eq!(whole.all.bytes, text.len());
            for first in 0..=text.len() {
                for second in first..=text.len() {
                    let mut cut = Tally::default();
                    for piece in [&text[..first], &text[first..second], &text[second..]] {
                        cut.add(piece.as_bytes());
                    }
                    let at = format!("{text} cut at {first}, {second}");
                    assert_eq!(format!("{cut:?}"), format!("{whole:?}"), "{at}");
                }
            }
        }
    }

    /// The count as it is without passing over anything.
    fn count_each(tally: &mut Tally, piece: &[u8]) {
        for &byte in piece {
            tally.all.bytes += 1;
            if tally.in_text {
                match byte {
                    _ if tally.escaped => tally.escaped = false,
                    b'\\' => tally.escaped = true,
                    b'"' => tally.in_text = false,
                    b'.' => {
                        tally.all.dots += 1;
                        tally.dots += 1;
                    }
                    _ => {}
                }
                continue;
            }
            tally.after = match byte {
                b' ' | b'\t' | b'\n' | b'\r' => continue,
                b'[' => {
                    tally.all.arrays += 1;
                    tally.listed |= tally.depth == 0;
                    tally.depth += 1;
                    After::Start
                }
                b'{' => {
                    tally.all.documents += 1;
                    tally.depth += 1;
                    After::Start
                }
                b':' => {
                    tally.all.fields += 1;
                    tally.all.levels += std::mem::take(&mut tally.dots);
                    After::Colon
                }
                b',' => {
                    tally.value_ends();
                    if tally.listed && tally.depth == 1 {
                        tally.written =
                            tally.written.max(tally.all.since(tally.before).take(WRITTEN));
                        tally.before = tally.all;
                        tally.ended += 1;
                    }
                    After::Start
                }
                b']' | b'}' => {
                    tally.value_ends();
                    tally.depth = tally.depth.saturating_sub(1);
                    After::End
                }
                _ => {
                    tally.in_text = byte == b'"';
                    tally.dots = 0;
                    if tally.after == After::Start { After::Plain } else { tally.after }
                }
            };
        }
    }

    #[test]
    fn what_is_passed_over_changes_no_count() {
        // What a body is made of, and bytes that differ from those that say something in one bit.
        let parts = [
            "[",
            "]",
            "{",
            "}",
            ":",
            ",",
            "\"",
            "\"",
            "\"",
            ".",
            " ",
            "\n",
            "\t",
            "\r",
            "\\",
            "\\\"",
            "\\\\",
            "\\u00e9",
            "-1.5e+30",
            "0.25",
            "123456789012345678",
            "-0.12345678901234567, ",
            "7",
            "true",
            "null",
            "E",
            "+",
            "/",
            ";",
            "#",
            "!",
            "Z",
            "|",
            "name",
            "a.b",
            "a longer name of",
            "\u{e9}",
            "\u{a2}",
            "\u{ac}",
            "\u{ae}",
            "\u{b1}",
            "\u{710}",
            "\u{5b57}",
            "\u{1f600}",
        ];
        let mut state = 0x9e37_79b9_7f4a_7c15_u64;
        let mut random = |below: usize| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            usize::try_from(state >> 33).unwrap() % below
        };
        for _ in 0..20_000 {
            let text: String = (0..random(40)).map(|_| parts[random(parts.len())]).collect();
            let (mut each, mut passes) = (Tally::default(), Tally::default());
            // Cut anywhere: in an escape, a character or a number.
            let mut rest = text.as_bytes();
            while !rest.is_empty() {
                let (piece, after) = rest.split_at(1 + random(rest.len()));
                count_each(&mut each, piece);
                passes.add(piece);
                let at = text.len() - after.len();
                assert_eq!(format!("{passes:?}"), format!("{each:?}"), "at {at} of {text}");
                rest = after;
            }
        }
    }

    const KIB: usize = 1024;

    /// The most that a body may have.
    const MOST: usize = 2 * 1024 * KIB;

    fn account(kib: usize) -> Arc<RequestMemory> {
        Arc::new(RequestMemory::new(kib * KIB))
    }

    async fn soon<T>(work: impl Future<Output = T>) -> Option<T> {
        tokio::time::timeout(Duration::from_millis(20), work).await.ok()
    }

    #[tokio::test]
    async fn a_request_that_takes_much_is_not_passed_by_those_that_take_less() {
        let memory = account(10);
        let first = memory.take(Door::Insert, 6 * KIB, None).await.unwrap();
        let mut large = Box::pin(memory.take(Door::Insert, 8 * KIB, None));
        assert!(soon(&mut large).await.is_none(), "4 of 10 are free");
        let mut small = Box::pin(memory.take(Door::Insert, 3 * KIB, None));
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
        let other = memory.take(Door::Insert, KIB, None).await.unwrap();
        let mut over = Box::pin(memory.take(Door::Insert, 5_000 * KIB, None));
        assert!(soon(&mut over).await.is_none());
        drop(other);
        let over = soon(&mut over).await.expect("it is alone").unwrap();
        assert_eq!(memory.held(), 10 * KIB);
        assert!(soon(memory.take(Door::Insert, KIB, None)).await.is_none());
        drop(over);
        assert_eq!(memory.held(), 0);
    }

    #[tokio::test(start_paused = true)]
    async fn a_request_waits_for_most_of_its_time_and_never_past_its_deadline() {
        let memory = account(10);
        let held = memory.take(Door::Insert, 10 * KIB, None).await.unwrap();
        let in_a = |seconds| Some(Instant::now() + Duration::from_secs(seconds));
        for (until, wait) in [(None, 27), (in_a(60), 54), (in_a(10), 9)] {
            let started = tokio::time::Instant::now();
            let refusal = memory.take(Door::Insert, KIB, until).await.expect_err("all is held");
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

    /// A connection that nobody knows, over HTTP/1.1.
    const HERE: Connection = Connection { client: None, http2: false };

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
        let all = memory.take(Door::Insert, 100_000 * KIB, None).await.unwrap();
        let (body, text) = heavy(8_000);
        let takes = tally(&text).takes(Door::Other);
        assert!(takes > LIGHT_BYTES);
        let (body, share) = weigh(&memory, Door::Other, HERE, body, None, MOST);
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

    /// `text` in pieces of one byte.
    fn one_by_one(text: &str) -> Body {
        let bytes: Vec<_> = text.bytes().map(|b| Ok::<_, axum::Error>(vec![b])).collect();
        Body::from_stream(futures::stream::iter(bytes))
    }

    /// Of a body in pieces of one byte the list of its pieces took forty times its length.
    #[tokio::test]
    async fn a_body_goes_on_in_one_piece_however_it_came() {
        let memory = account(100_000);
        for (body, text) in [heavy(20_000), heavy(40)] {
            for body in [body, one_by_one(&text)] {
                let (mut body, _share) = weigh(&memory, Door::Insert, HERE, body, None, MOST);
                let piece = body.frame().await.unwrap().unwrap().into_data().unwrap();
                assert_eq!(piece, text.as_bytes());
                assert!(body.frame().await.is_none());
            }
        }
        // What comes in one piece is not copied.
        let whole = Bytes::from(heavy(20_000).1);
        let body = Body::from(whole.clone());
        let (mut body, _share) = weigh(&memory, Door::Insert, HERE, body, None, MOST);
        let piece = body.frame().await.unwrap().unwrap().into_data().unwrap();
        assert_eq!((piece.as_ptr(), piece.len()), (whole.as_ptr(), whole.len()));
    }

    /// The limit of a body's length is a layer over this one, and sees what goes on.
    #[tokio::test]
    async fn a_body_in_small_pieces_is_not_longer_than_others() {
        let memory = account(100_000);
        let (body, share) =
            weigh(&memory, Door::Insert, HERE, one_by_one(&heavy(8_000).1), None, 2_000);
        let refused = axum::body::to_bytes(body, 2_000).await.unwrap_err();
        assert!(refused.to_string().contains("length limit"), "{refused}");
        assert!(share.refusal().is_none());
    }

    #[tokio::test(start_paused = true)]
    async fn a_body_that_was_not_let_in_fails_and_says_why() {
        let memory = account(1_000);
        let _all = memory.take(Door::Insert, 1_000 * KIB, None).await.unwrap();
        let (body, share) = weigh(&memory, Door::Insert, HERE, heavy(8_000).0, None, MOST);
        assert!(axum::body::to_bytes(body, usize::MAX).await.is_err());
        assert!(share.refusal().unwrap().message.contains("bodies of other requests"));
    }

    /// Reads and updates have three quarters of the account, and of that a large one takes all.
    #[tokio::test]
    async fn a_quarter_of_the_account_is_for_the_inserts() {
        let memory = account(100);
        let read = memory.take(Door::Other, 5_000 * KIB, None).await.unwrap();
        assert_eq!(memory.held(), 75 * KIB);
        let mut next = Box::pin(memory.take(Door::Other, KIB, None));
        assert!(soon(&mut next).await.is_none());
        let bulk = soon(memory.take(Door::Insert, 20 * KIB, None)).await.expect("it has room");
        let vectors = soon(memory.take(Door::Vectors, 5 * KIB, None)).await.expect("so has it");
        assert!(soon(memory.take(Door::Insert, KIB, None)).await.is_none(), "all is held");
        drop((read, vectors));
        let next = soon(&mut next).await.expect("the read is over").unwrap();
        assert_eq!(memory.held(), 21 * KIB);
        drop((bulk, next));
        let all = memory.take(Door::Insert, 5_000 * KIB, None).await.unwrap();
        assert_eq!(memory.held(), 100 * KIB, "an insert may have it all");
        drop(all);
        assert_eq!(memory.held(), 0);
    }

    /// A read can go on for as long as its request may. The update of a very large document has room
    /// beside reads that have a quarter of the account, and where they have more, only other reads and
    /// updates wait behind it (ADR-334). After that it has its place among all.
    #[tokio::test]
    async fn an_update_that_waits_for_the_reads_keeps_no_insert_waiting() {
        let memory = account(100);
        let large = |kib: usize| memory.take_for_an_update(kib * KIB, None);
        let read = memory.take(Door::Other, 25 * KIB, None).await.unwrap();
        let update = soon(large(5_000)).await.expect("it has room beside the read").unwrap();
        assert_eq!(memory.held(), 100 * KIB, "three quarters and the read");
        assert!(soon(memory.take(Door::Insert, KIB, None)).await.is_none(), "all is held");
        drop(update);

        let more = memory.take(Door::Other, KIB, None).await.unwrap();
        let mut update = Box::pin(large(5_000));
        assert!(soon(&mut update).await.is_none(), "the reads have more than a quarter");
        let mut next = Box::pin(memory.take(Door::Other, 30 * KIB, None));
        assert!(soon(&mut next).await.is_none(), "a read comes after it");
        for _ in 0..3 {
            let bulk = soon(memory.take(Door::Insert, 74 * KIB, None)).await;
            drop(bulk.expect("an insert does not wait behind it").unwrap());
        }

        // When the reads have no more than a quarter it is in line with the inserts.
        let bulk = memory.take(Door::Insert, 70 * KIB, None).await.unwrap();
        drop(more);
        assert!(soon(&mut update).await.is_none(), "the insert has what it needs");
        let mut last = Box::pin(memory.take(Door::Insert, KIB, None));
        assert!(soon(&mut last).await.is_none(), "now an insert that comes later is behind it");
        drop(bulk);
        let update = soon(&mut update).await.expect("its turn").unwrap();
        assert_eq!(memory.held(), 100 * KIB);
        drop((read, update));
        let (last, next) = (soon(&mut last).await.unwrap(), soon(&mut next).await.unwrap());
        assert_eq!(memory.held(), 31 * KIB);
        drop((last, next));

        // One that takes a quarter or less waits for no read at all.
        let read = memory.take(Door::Other, 5_000 * KIB, None).await.unwrap();
        let update = soon(large(25)).await.expect("the inserts' quarter is there").unwrap();
        assert_eq!(memory.held(), 100 * KIB);
        drop((read, update));
        assert_eq!(memory.held(), 0);
    }

    /// A read that begins gives back what is over the query it made of its body, once.
    #[tokio::test]
    async fn a_read_keeps_only_its_query() {
        let memory = account(100_000);
        let (body, text) = heavy(8_000);
        let (body, share) = weigh(&memory, Door::Other, HERE, body, None, MOST);
        axum::body::to_bytes(body, usize::MAX).await.unwrap();
        let (takes, keeps) = (tally(&text).takes(Door::Other), tally(&text).keeps());
        assert!(keeps * 2 < takes);
        give_back_after(async {
            keep(&share);
            assert_eq!(memory.held(), takes.next_multiple_of(KIB));
            for _ in 0..2 {
                settle();
                assert_eq!(memory.held(), keeps.next_multiple_of(KIB));
            }
            let rest = 75_000 * KIB - keeps.next_multiple_of(KIB);
            let others = soon(memory.take(Door::Other, rest, None)).await;
            assert!(others.expect("it is free for other reads").is_ok());
        })
        .await;
        assert_eq!(memory.held(), 0);
    }

    /// The bodies that arrive or wait have half as much as the account for their bytes. The next one
    /// is not read until there is room for it, and one that says no length has it for the longest.
    #[tokio::test]
    async fn a_body_is_not_read_before_there_is_room_for_it() {
        let memory = account(200);
        let sent = |bytes: usize| Body::from(vec![b'1'; bytes]);
        let read = |body: Body| {
            let (body, share) = weigh(&memory, Door::Insert, HERE, body, None, 60 * KIB);
            (Box::pin(axum::body::to_bytes(body, usize::MAX)), share)
        };
        let all = memory.take(Door::Insert, 200 * KIB, None).await.unwrap();
        let (mut first, first_share) = read(sent(50 * KIB));
        assert!(soon(&mut first).await.is_none(), "it waits for its share");
        assert_eq!(memory.room.held(), 50 * KIB);

        // Of the second nothing is read, and of the third only until it is seen to take much.
        let (counted, frames) = (Arc::new(AtomicU64::new(0)), Arc::new(AtomicU64::new(0)));
        let counts = |frames: &Arc<AtomicU64>, bytes: usize| {
            let frames = Arc::clone(frames);
            let pieces = std::iter::repeat_n(Bytes::from(vec![b'1'; KIB]), bytes / KIB);
            let pieces = pieces.map(move |piece| {
                frames.fetch_add(1, Ordering::Relaxed);
                Ok::<_, axum::Error>(piece)
            });
            futures::stream::iter(pieces)
        };
        let of_length = Body::from_stream(counts(&counted, 55 * KIB));
        let of_length = Body::new(http_body_util::Limited::new(of_length, 55 * KIB));
        let (mut second, second_share) = read(of_length);
        assert!(soon(&mut second).await.is_none());
        assert_eq!(counted.load(Ordering::Relaxed), 0, "it has no room");
        let (mut third, third_share) = read(Body::from_stream(counts(&frames, 40 * KIB)));
        assert!(soon(&mut third).await.is_none());
        let light = LIGHT_BYTES / (Door::Insert.each().byte + WRITTEN.byte) / KIB;
        assert!(frames.load(Ordering::Relaxed) <= light as u64 + 1, "{frames:?} frames");

        // The first is parsed, and holds no room while it is.
        drop(all);
        assert!(soon(&mut first).await.expect("the account is free").is_ok());
        drop(first_share);
        assert!(soon(&mut second).await.expect("there is room").is_ok());
        assert_eq!(memory.room.held(), 60 * KIB, "the third may be as long as any");
        assert!(soon(&mut third).await.is_none(), "the second has the account");
        assert_eq!(memory.room.held(), 40 * KIB, "all of it has come");
        drop(second_share);
        assert!(soon(&mut third).await.expect("the account is free").is_ok());
        assert_eq!((memory.room.held(), memory.refusals()), (0, 0));

        // One that is longer than all the room is no less welcome when it is alone.
        let (body, _share) = weigh(&memory, Door::Insert, HERE, sent(300 * KIB), None, MOST);
        drop(third_share);
        assert!(soon(axum::body::to_bytes(body, usize::MAX)).await.expect("it is alone").is_ok());
    }

    /// One that got no room in its time is refused when all of it has come, and keeps nothing. Room
    /// is given back when a client leaves, and reads leave a quarter of it to the inserts.
    #[tokio::test(start_paused = true)]
    async fn a_body_that_gets_no_room_is_refused_and_says_why() {
        let memory = account(400);
        let read = |door: Door, bytes: usize| {
            let (body, share) =
                weigh(&memory, door, HERE, Body::from(vec![b'1'; bytes]), None, MOST);
            (Box::pin(axum::body::to_bytes(body, usize::MAX)), share)
        };
        let _all = memory.take(Door::Insert, 400 * KIB, None).await.unwrap();
        let (mut waits, _waits_share) = read(Door::Other, 160 * KIB);
        assert!(soon(&mut waits).await.is_none());
        assert_eq!(memory.room.held(), 150 * KIB, "reads have three quarters");
        let started = tokio::time::Instant::now();
        let (refused, share) = read(Door::Other, 160 * KIB);
        assert!(refused.await.is_err());
        assert!((26..28).contains(&started.elapsed().as_secs()), "{:?}", started.elapsed());
        let refusal = share.refusal().unwrap();
        assert_eq!(refusal.status, axum::http::StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(refusal.retry(), crate::error::Retry::Wait);
        assert!(refusal.message.contains("bodies that arrive"), "{}", refusal.message);

        // There is an end to those that wait: the next one is refused at once.
        let mut line: Vec<_> = (0..4).map(|_| read(Door::Other, 150 * KIB)).collect();
        for (body, _) in &mut line {
            assert!(soon(body).await.is_none(), "it waits for room");
        }
        let (next, share) = read(Door::Other, 150 * KIB);
        assert!(soon(next).await.expect("it does not wait").is_err());
        let refusal = share.refusal().unwrap();
        assert_eq!(refusal.retry(), crate::error::Retry::Wait);
        assert!(refusal.message.contains("wait for their turn"), "{}", refusal.message);

        // The inserts have a quarter of the line as well.
        let (mut insert, _insert_share) = read(Door::Insert, 40 * KIB);
        assert!(soon(&mut insert).await.is_none(), "it has room, and waits for its share");
        assert_eq!(memory.room.held(), 190 * KIB);
        drop((waits, line, insert));
        assert_eq!((memory.room.held(), memory.line.held()), (0, 0), "the clients have left");
    }

    /// What still comes of a refused body is read and dropped at once, however many are refused, so
    /// that each client has sent all of it and reads its answer (ADR-332). None waits for another.
    #[tokio::test(start_paused = true)]
    async fn a_refused_body_is_read_whole_whatever_the_number() {
        const MANY: u64 = 1_000;
        let memory = account(400);
        let all = Account::ask(Door::Insert, memory.line.bytes());
        let _line = memory.line.take_now(all).unwrap();
        let read = Arc::new(AtomicU64::new(0));
        let refused: Vec<_> = (0..MANY)
            .map(|_| {
                let counts = Arc::clone(&read);
                let pieces = futures::stream::iter((0..10).map(move |_| {
                    counts.fetch_add(1, Ordering::Relaxed);
                    Ok::<_, axum::Error>(Bytes::from_static(&[b'1'; 40 * KIB]))
                }));
                let body = http_body_util::Limited::new(Body::from_stream(pieces), 400 * KIB);
                let (body, share) = weigh(&memory, Door::Insert, HERE, Body::new(body), None, MOST);
                (Box::pin(axum::body::to_bytes(body, usize::MAX)), share)
            })
            .collect();
        for (mut body, share) in refused {
            assert!(soon(&mut body).await.expect("it does not wait").is_err());
            assert!(share.refusal().is_some());
        }
        assert_eq!(read.load(Ordering::Relaxed), 10 * MANY);
    }

    /// A connection has room for more requests than may wait on it, so that those which need not
    /// wait get through. What waits on one connection does not count for another.
    #[tokio::test(start_paused = true)]
    async fn only_so_many_bodies_wait_on_one_connection() {
        let memory = account(4_000);
        let _all = memory.take(Door::Insert, 4_000 * KIB, None).await.unwrap();
        let read = |port: u16| {
            let client = Some(SocketAddr::from(([127, 0, 0, 1], port)));
            let from = Connection { client, http2: true };
            let body = Body::from(heavy(800).1);
            let (body, share) = weigh(&memory, Door::Other, from, body, None, MOST);
            (Box::pin(axum::body::to_bytes(body, usize::MAX)), share)
        };
        let mut waits: Vec<_> = (0..WAIT_ON_ONE_CONNECTION).map(|_| read(1)).collect();
        for (body, _) in &mut waits {
            assert!(soon(body).await.is_none(), "it waits");
        }
        let (next, share) = read(1);
        assert!(soon(next).await.expect("it does not wait").is_err());
        let refusal = share.refusal().unwrap();
        assert_eq!(refusal.retry(), crate::error::Retry::Wait);
        let why = format!("{WAIT_ON_ONE_CONNECTION} requests of this connection wait");
        assert!(refusal.message.contains(&why), "{}", refusal.message);
        assert!(soon(&mut read(2).0).await.is_none(), "another connection has its own");

        waits.pop();
        let (mut next, _share) = read(1);
        assert!(soon(&mut next).await.is_none(), "one has left");
        drop((waits, next));
        assert!(memory.waiting.lock().unwrap().is_empty());
        assert_eq!(memory.line.held(), 0);
    }

    /// Bodies that have room and have not come yet do not wait, however many they are.
    #[tokio::test(start_paused = true)]
    async fn bodies_that_have_their_room_do_not_count_as_waiting() {
        let memory = account(80_000);
        let client = Some(SocketAddr::from(([127, 0, 0, 1], 1)));
        let from = Connection { client, http2: true };
        let mut come: Vec<_> = (0..WAIT_ON_ONE_CONNECTION + 50)
            .map(|_| {
                let never = futures::stream::pending::<Result<Bytes, axum::Error>>();
                let body = http_body_util::Limited::new(Body::from_stream(never), 60 * KIB);
                let (body, share) =
                    weigh(&memory, Door::Other, from, Body::new(body), None, 60 * KIB);
                (Box::pin(axum::body::to_bytes(body, usize::MAX)), share)
            })
            .collect();
        for (body, _) in &mut come {
            assert!(soon(body).await.is_none(), "it has not come");
        }
        assert_eq!(memory.room.held(), (WAIT_ON_ONE_CONNECTION + 50) * 60 * KIB);
        assert_eq!((memory.waiting(), memory.refusals()), (0, 0));
    }

    #[tokio::test]
    async fn a_light_body_takes_nothing_and_waits_for_nobody() {
        let memory = account(1_000);
        let _all = memory.take(Door::Insert, 1_000 * KIB, None).await.unwrap();
        for (body, text) in [heavy(40), heavy(260)] {
            let (body, _share) = weigh(&memory, Door::Other, HERE, body, None, MOST);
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
            share.put(memory.take(Door::Insert, 700 * KIB, None).await);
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
