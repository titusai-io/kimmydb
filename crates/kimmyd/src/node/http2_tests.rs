//! Many requests at one time on one HTTP/2 connection, whose bodies wait for memory (ADR-319), the
//! answer of one whose client does not read it (ADR-322), many of those (ADR-326), and small
//! answers beside large ones (ADR-329). And over HTTP/1.1, what a client is answered whose body is
//! refused, and how much one read of a connection brings (ADR-332).

use std::net::SocketAddr;
use std::time::{Duration, Instant};

use kimmy_api::request_memory::Door;
use kimmy_auth::{Grant, Principal};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

use super::*;

/// The account of the node under test. Of the bodies that wait there may be twice as much unread.
const ACCOUNT: usize = 1024 * 1024;

/// A node behind the listener that `kimmyd` serves with, and a token for it.
async fn node() -> (kimmy_api::SharedState, SocketAddr, String, tempfile::TempDir) {
    let dir = tempfile::tempdir().unwrap();
    let engine = Arc::new(Engine::open(&dir.path().join(DATABASE_FILE)).unwrap());
    let tokens = TokenIssuer::new("an-adequately-long-test-secret-for-hs256", 3600).unwrap();
    let users = UserStore::open(&engine).unwrap();
    users.create(&engine, "root", "a-long-password", vec![Grant::superuser()]).unwrap();
    let token = tokens.issue(&Principal::new("root", vec![Grant::superuser()])).unwrap();
    let state = kimmy_api::state(engine, tokens, false, kimmy_api::RateLimits::disabled()).unwrap();
    state.set_request_memory(ACCOUNT);
    let app = kimmy_api::router_with_limits(state.clone(), None, Default::default());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let front = crate::front::Front::ready(app);
    let never = std::future::pending::<()>();
    tokio::spawn(serve(listener, front, None, never, DRAIN_TIMEOUT, || {}, Default::default()));
    (state, addr, token, dir)
}

/// One request and what came of it.
struct Exchange {
    left: Vec<u8>,
    window: i64,
    ok: bool,
    answer: Vec<u8>,
    ended: bool,
    /// The code that the node gave the request up with.
    reset: Option<u32>,
    /// The longest frame of the answer.
    longest: usize,
}

/// As much of an HTTP/2 client as this takes: it sends what the windows allow, for one request after
/// the other a frame at a time, and reads what comes.
struct Client {
    stream: TcpStream,
    token: String,
    window: i64,
    window_of_each: i64,
    most_at_once: u32,
    requests: Vec<Exchange>,
}

impl Client {
    async fn connect(addr: SocketAddr, token: String) -> Self {
        let mut stream = TcpStream::connect(addr).await.unwrap();
        stream.write_all(b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n\0\0\0\x04\0\0\0\0\0").await.unwrap();
        let (window, window_of_each) = (65_535, 65_535);
        let mut client =
            Self { stream, token, window, window_of_each, most_at_once: 0, requests: Vec::new() };
        while client.most_at_once == 0 {
            client.read().await;
        }
        client
    }

    async fn frame(&mut self, kind: u8, flags: u8, stream: u32, payload: &[u8]) {
        let mut frame = (payload.len() as u32).to_be_bytes()[1..].to_vec();
        frame.extend([kind, flags]);
        frame.extend(stream.to_be_bytes());
        frame.extend(payload);
        self.stream.write_all(&frame).await.unwrap();
    }

    /// Begin a request and say which it is.
    async fn post(&mut self, path: &str, body: String) -> usize {
        self.ask("POST", path, body).await
    }

    async fn ask(&mut self, method: &str, path: &str, body: String) -> usize {
        let mut headers = Vec::new();
        let token = format!("Bearer {}", self.token);
        for (name, value) in [
            (":method", method),
            (":scheme", "http"),
            (":authority", "localhost"),
            (":path", path),
            ("content-type", "application/json"),
            ("content-length", &body.len().to_string()),
            ("authorization", &token),
        ] {
            headers.push(0);
            for text in [name, value] {
                // The length has seven bits, and what is more than they hold comes after them.
                let mut length = text.len();
                headers.push(length.min(127) as u8);
                if length >= 127 {
                    length -= 127;
                    while length >= 128 {
                        headers.push((length % 128) as u8 | 128);
                        length /= 128;
                    }
                    headers.push(length as u8);
                }
                headers.extend(text.bytes());
            }
        }
        let nth = self.requests.len();
        self.frame(1, 4 | u8::from(body.is_empty()), nth as u32 * 2 + 1, &headers).await;
        self.requests.push(Exchange {
            left: body.into_bytes(),
            window: self.window_of_each,
            ok: false,
            answer: Vec::new(),
            ended: false,
            reset: None,
            longest: 0,
        });
        nth
    }

    async fn send_what_may_go(&mut self) {
        loop {
            let mut sent = false;
            for nth in 0..self.requests.len() {
                let of = &mut self.requests[nth];
                let length = (of.left.len() as i64).min(of.window).min(self.window).min(16_384);
                if length > 0 {
                    let rest = of.left.split_off(length as usize);
                    let data = std::mem::replace(&mut of.left, rest);
                    of.window -= length;
                    self.window -= length;
                    let last = u8::from(of.left.is_empty());
                    self.frame(0, last, nth as u32 * 2 + 1, &data).await;
                    sent = true;
                }
            }
            if !sent {
                return;
            }
        }
    }

    async fn read(&mut self) {
        let mut head = [0; 9];
        self.stream.read_exact(&mut head).await.unwrap();
        let [a, b, c, kind, flags, stream @ ..] = head;
        let mut payload = vec![0; u32::from_be_bytes([0, a, b, c]) as usize];
        self.stream.read_exact(&mut payload).await.unwrap();
        let number = |of: &[u8]| u32::from_be_bytes(of.try_into().unwrap());
        let nth = (number(&stream) as usize / 2).min(self.requests.len());
        match kind {
            4 if flags == 0 => {
                for setting in payload.chunks(6) {
                    match (setting[1], number(&setting[2..])) {
                        (3, most) => self.most_at_once = most,
                        (4, window) => self.window_of_each = window.into(),
                        _ => {}
                    }
                }
                self.frame(4, 1, 0, &[]).await;
            }
            8 if number(&stream) == 0 => self.window += i64::from(number(&payload)),
            8 => self.requests[nth].window += i64::from(number(&payload)),
            // `:status: 200` is one byte.
            1 => self.requests[nth].ok = payload[0] == 0x88,
            0 => {
                let of = &mut self.requests[nth];
                of.longest = of.longest.max(payload.len());
                of.answer.extend(payload);
            }
            3 => self.requests[nth].reset = Some(number(&payload)),
            7 => panic!("the node gave up the connection: {payload:?}"),
            _ => {}
        }
        if kind < 2 && flags & 1 == 1 {
            self.requests[nth].ended = true;
        }
    }

    /// Go on until each of `these` has its answer, and say which were answered with `200`.
    async fn answers(&mut self, these: std::ops::Range<usize>) -> Vec<bool> {
        let done = tokio::time::timeout(Duration::from_secs(20), async {
            loop {
                self.send_what_may_go().await;
                assert!(
                    self.requests.iter().all(|of| of.reset.is_none()),
                    "a request was given up"
                );
                if self.requests[these.clone()].iter().all(|of| of.ended) {
                    return;
                }
                self.read().await;
            }
        });
        let done = done.await;
        let left = self.requests[these.clone()].iter().filter(|of| !of.ended).count();
        assert!(done.is_ok(), "{left} of {these:?} have no answer");
        self.requests[these].iter().map(|of| of.ok).collect()
    }
}

const FIND: &str = "/v1/db/app/coll/c/find";

/// The bodies that wait are not read, and leave the others of their connection what they need: a
/// small request is answered beside them, and all of them are when their turn comes.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn bodies_that_wait_do_not_hold_up_their_http2_connection() {
    let (state, addr, token, _dir) = node().await;
    let mut client = Client::connect(addr, token).await;
    let made = client.post("/v1/db/app/collections", r#"{"name":"c"}"#.into()).await;
    assert_eq!(client.answers(made..made + 1).await, [true]);

    let all = state.request_memory().take(Door::Insert, ACCOUNT, None).await.unwrap();
    // More than fits in the window of a request, more in all than may wait, and more than there is
    // room for at one time. What is unread of them may wait.
    let long = format!(r#"{{"filter":{{"a":"{}"}}}}"#, "x".repeat(400_000));
    let first = made + 1;
    for _ in 0..7 {
        client.post(FIND, long.clone()).await;
    }
    client.send_what_may_go().await;
    let small = client.post(FIND, r#"{"filter":{"_id":1}}"#.into()).await;
    assert_eq!(client.answers(small..small + 1).await, [true], "a small one beside them");
    assert!(client.requests[first..small].iter().all(|of| !of.ended), "they wait");

    drop(all);
    assert_eq!(client.answers(first..small).await, [true; 7]);
    assert_eq!(state.request_memory().refusals(), 0);
}

/// As many as may wait on one connection leave places for others. The next one that would have to
/// wait is refused at once.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_http2_connection_has_places_beside_the_bodies_that_wait() {
    let (state, addr, token, _dir) = node().await;
    let mut client = Client::connect(addr, token).await;
    assert!(client.most_at_once as usize > WAIT_ON_ONE_CONNECTION + 1);
    let made = client.post("/v1/db/app/collections", r#"{"name":"c"}"#.into()).await;
    assert_eq!(client.answers(made..made + 1).await, [true]);

    let all = state.request_memory().take(Door::Insert, ACCOUNT, None).await.unwrap();
    let dense = format!(r#"{{"filter":{{"a":[{}[1]]}}}}"#, "[1],".repeat(200));
    let first = made + 1;
    for _ in 0..WAIT_ON_ONE_CONNECTION {
        client.post(FIND, dense.clone()).await;
    }
    client.send_what_may_go().await;
    // They wait before the next one comes.
    let end = Instant::now() + Duration::from_secs(20);
    while state.request_memory().waiting() < WAIT_ON_ONE_CONNECTION {
        assert!(Instant::now() < end, "{} wait", state.request_memory().waiting());
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    let next = client.post(FIND, dense).await;
    assert_eq!(client.answers(next..next + 1).await, [false], "no more may wait here");
    let refused = String::from_utf8_lossy(&client.requests[next].answer);
    let why = format!("{WAIT_ON_ONE_CONNECTION} requests of this connection wait");
    assert!(refused.contains(&why), "{refused}");
    let small = client.post(FIND, r#"{"filter":{"_id":1}}"#.into()).await;
    assert_eq!(client.answers(small..small + 1).await, [true]);

    drop(all);
    assert_eq!(client.answers(first..next).await, [true; WAIT_ON_ONE_CONNECTION]);
    assert_eq!(state.request_memory().refusals(), 1);
}

/// A page that its client does not read is ended when another needs its room: the client is told
/// that its request was given up, and not that the answer is at its end.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_page_that_is_not_read_is_reset_and_does_not_end() {
    let (state, addr, token, _dir) = node().await;
    state.set_page_memory(3 << 20, 0);
    state.page_memory().set_unread_after(Duration::ZERO);
    let coll = state.engine.create_collection("app", "c").unwrap();
    let docs = (0..20).map(|i| bson::doc! { "_id": i, "s": "x".repeat(100_000) }).collect();
    state.engine.insert_many(&coll, docs).unwrap();

    let (mut stops, mut next) =
        (Client::connect(addr, token.clone()).await, Client::connect(addr, token).await);
    for client in [&mut stops, &mut next] {
        client.post(FIND, "{}".into()).await;
        client.send_what_may_go().await;
        // Of an answer of 2 MB they get what the windows have at first.
        while client.requests[0].answer.len() < 65_535 {
            client.read().await;
        }
        assert!(client.requests[0].ok);
    }
    assert_eq!(state.page_memory().taken_back(), 1);
    for client in [&mut stops, &mut next] {
        for stream in [0, 1] {
            client.frame(8, 0, stream, &(4u32 << 20).to_be_bytes()).await;
        }
        let end = async {
            while !client.requests[0].ended && client.requests[0].reset.is_none() {
                client.read().await;
            }
        };
        tokio::time::timeout(Duration::from_secs(20), end).await.expect("an end");
    }
    // An error of the node, and the page of the other is whole.
    let (stops, next) = (&stops.requests[0], &next.requests[0]);
    assert_eq!((stops.ended, stops.reset), (false, Some(2)));
    assert_eq!((next.ended, next.reset), (true, None));
    let page: serde_json::Value = serde_json::from_slice(&next.answer).unwrap();
    assert_eq!(page["count"], 20);
}

/// A client that asks for many pages at one time and reads none gets as many made as may wait on its
/// connection. The others are not refused: they are made when it reads. As many small requests as a
/// connection may have beside them are answered meanwhile.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pages_that_are_not_read_have_a_bound_and_small_requests_go_past_them() {
    const PAGES: usize = 60;
    let (state, addr, token, _dir) = node().await;
    // One connection may have 1 MiB that waits to be sent.
    state.set_page_memory(8 << 20, 0);
    let coll = state.engine.create_collection("app", "c").unwrap();
    let docs = (0..5).map(|i| bson::doc! { "_id": i, "s": "x".repeat(100_000) });
    let small = (5..1_000).map(|i| bson::doc! { "_id": i });
    state.engine.insert_many(&coll, docs.chain(small).collect()).unwrap();

    let mut client = Client::connect(addr, token).await;
    // It takes all that comes on the connection, and of one answer what its window has at first.
    client.frame(8, 0, 0, &(1u32 << 30).to_be_bytes()).await;
    for _ in 0..PAGES {
        client.post(FIND, r#"{"limit":5}"#.into()).await;
    }
    client.send_what_may_go().await;
    let first = client.requests.len();
    let more = client.most_at_once as usize - PAGES;
    assert!(more > 400);
    for i in 0..more {
        client.post(FIND, format!(r#"{{"filter":{{"_id":{}}}}}"#, 5 + i)).await;
    }
    assert_eq!(client.answers(first..first + more).await, vec![true; more]);
    let begun = client.requests[..PAGES].iter().filter(|of| of.ok).count();
    // Three of half a megabyte are over the bound, with one more for each read at work.
    let at_work = std::thread::available_parallelism().map_or(4, usize::from).max(2);
    assert!((3..=3 + at_work).contains(&begun), "{begun} pages were made");

    for page in 0..PAGES as u32 {
        client.frame(8, 0, page * 2 + 1, &(1u32 << 20).to_be_bytes()).await;
    }
    assert_eq!(client.answers(0..PAGES).await, [true; PAGES]);
    let whole = |of: &Exchange| {
        serde_json::from_slice::<serde_json::Value>(&of.answer).unwrap()["count"] == 5
    };
    assert!(client.requests[..PAGES].iter().all(whole));
}

/// A client can take frames of 1 MiB. The answers of its connection take turns by the frame, so none
/// has more of a turn than 64 KiB, whatever route it comes from: a small one would wait for a
/// megabyte of each large one beside it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_large_answer_has_no_more_of_a_turn_than_a_piece_of_it() {
    const PIECE: usize = 64 * 1024;
    let (state, addr, token, _dir) = node().await;
    let coll = state.engine.create_collection("app", "c").unwrap();
    let text = "x".repeat(1_000_000);
    state.engine.insert(&coll, bson::doc! { "_id": 1, "s": &text }).unwrap();

    let mut client = Client::connect(addr, token).await;
    // SETTINGS: a window of 16 MiB for each request, and frames of up to 1 MiB.
    let mut settings = Vec::new();
    for (name, value) in [(4u16, 16u32 << 20), (5, 1 << 20)] {
        settings.extend(name.to_be_bytes());
        settings.extend(value.to_be_bytes());
    }
    client.frame(4, 0, 0, &settings).await;
    client.frame(8, 0, 0, &(1u32 << 30).to_be_bytes()).await;
    let set = r#"{"filter":{"_id":1},"update":{"$set":{"n":1}}}"#;
    for (method, path, body) in [
        ("GET", "docs/1", ""),
        ("POST", "find", r#"{"filter":{"_id":1}}"#),
        ("POST", "find", "{}"),
        ("POST", "aggregate", r#"{"pipeline":[{"$match":{"_id":1}}]}"#),
        ("POST", "find_and_modify", set),
    ] {
        let path = format!("/v1/db/app/coll/c/{path}");
        let nth = client.ask(method, &path, body.into()).await;
        assert_eq!(client.answers(nth..nth + 1).await, [true], "{path}");
        let of = &client.requests[nth];
        let whole = String::from_utf8_lossy(&of.answer).contains(&text);
        assert_eq!((whole, of.longest), (true, PIECE), "{method} {path} {body}");
    }
}

/// Read one answer: its head and as much of a body as the head says.
async fn answer(stream: &mut TcpStream) -> (String, String) {
    let mut got = Vec::new();
    loop {
        let at = got.windows(4).position(|four| four == b"\r\n\r\n");
        if let Some(at) = at {
            let head = String::from_utf8(got[..at + 4].to_vec()).unwrap().to_ascii_lowercase();
            let length = head
                .lines()
                .find_map(|line| line.strip_prefix("content-length: "))
                .map_or(0, |length| length.parse().unwrap());
            if got.len() >= at + 4 + length {
                return (head, String::from_utf8(got[at + 4..].to_vec()).unwrap());
            }
        }
        let read = tokio::time::timeout(Duration::from_secs(20), stream.read_buf(&mut got));
        assert_ne!(read.await.unwrap().unwrap(), 0, "the connection has ended");
    }
}

/// A body that gets no room is read to its end all the same, and its client gets the `503` with all
/// of it, on a connection that goes on.
#[tokio::test]
async fn a_refused_body_is_read_whole_and_its_client_gets_the_503() {
    use axum::response::IntoResponse;
    use kimmy_api::request_memory::{Connection, RequestMemory, weigh};

    const LONG: usize = 1_900_000;
    let memory = Arc::new(RequestMemory::new(1 << 20));
    let read = move |request: axum::extract::Request| {
        let memory = Arc::clone(&memory);
        async move {
            let from = Connection::of(request.version(), request.extensions());
            let until = Some(Instant::now() + Duration::from_secs(2));
            let body = request.into_body();
            let (body, share) = weigh(&memory, Door::Insert, from, body, until, 2 * LONG);
            match axum::body::to_bytes(body, 2 * LONG).await {
                Ok(_) => "read".into_response(),
                Err(_) => share.refusal().unwrap().into_response(),
            }
        }
    };
    let app = axum::Router::new().route("/read", axum::routing::post(read));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let front = crate::front::Front::ready(app);
    let never = std::future::pending::<()>();
    tokio::spawn(serve(listener, front, None, never, DRAIN_TIMEOUT, || {}, Default::default()));

    let head = |length: usize| {
        format!("POST /read HTTP/1.1\r\nHost: x\r\nContent-Length: {length}\r\n\r\n")
    };
    // This one sends nothing and so keeps all the room for as long as it is open.
    let mut first = TcpStream::connect(addr).await.unwrap();
    first.write_all(head(LONG).as_bytes()).await.unwrap();
    tokio::time::sleep(Duration::from_millis(200)).await;

    let mut refused = TcpStream::connect(addr).await.unwrap();
    refused.write_all(head(LONG).as_bytes()).await.unwrap();
    refused.write_all(&vec![b'1'; LONG]).await.unwrap();
    let (status, body) = answer(&mut refused).await;
    assert!(status.starts_with("http/1.1 503"), "{status}");
    assert!(body.contains("nothing was read or written") && body.ends_with('}'), "{body}");
    // All of the body was read, or what is left of it would be taken for this request.
    refused.write_all(head(2).as_bytes()).await.unwrap();
    refused.write_all(b"[]").await.unwrap();
    assert_eq!(answer(&mut refused).await.1, "read");

    // Over HTTP/2 it is read whole as well: with the answer nothing is left to send.
    let mut over_http2 = Client::connect(addr, String::new()).await;
    over_http2.post("/read", "1".repeat(LONG)).await;
    assert_eq!(over_http2.answers(0..1).await, [false]);
    let refused = &over_http2.requests[0];
    assert!(refused.left.is_empty(), "{} bytes were not asked for", refused.left.len());
    let body = String::from_utf8_lossy(&refused.answer);
    assert!(body.contains("nothing was read or written") && body.ends_with('}'), "{body}");
    drop(first);
}

/// One read of a connection brings 64 KiB at most, so the server's buffer for it stops at 128 KiB
/// (ADR-332). A piece of a body is what one read brought, so no piece is longer than that, and what
/// comes is what was sent.
#[tokio::test]
async fn one_read_of_a_connection_brings_at_most_64_kib() {
    use futures::StreamExt;

    const LONG: usize = 8 * 1024 * 1024;
    let read = async |request: axum::extract::Request| {
        let mut pieces = request.into_body().into_data_stream();
        let (mut came, mut longest, mut as_sent) = (0, 0, true);
        while let Some(piece) = pieces.next().await {
            let piece = piece.unwrap();
            longest = longest.max(piece.len());
            as_sent &= piece.iter().enumerate().all(|(n, byte)| *byte == ((came + n) % 251) as u8);
            came += piece.len();
        }
        format!("{came} {as_sent} {longest}")
    };
    let app = axum::Router::new()
        .route("/read", axum::routing::post(read))
        .layer(axum::extract::DefaultBodyLimit::disable());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let front = crate::front::Front::ready(app);
    let never = std::future::pending::<()>();
    tokio::spawn(serve(listener, front, None, never, DRAIN_TIMEOUT, || {}, Default::default()));

    let mut stream = TcpStream::connect(addr).await.unwrap();
    let head = format!("POST /read HTTP/1.1\r\nHost: x\r\nContent-Length: {LONG}\r\n\r\n");
    stream.write_all(head.as_bytes()).await.unwrap();
    let body: Vec<u8> = (0..LONG).map(|n| (n % 251) as u8).collect();
    stream.write_all(&body).await.unwrap();
    let (status, said) = answer(&mut stream).await;
    assert!(status.starts_with("http/1.1 200"), "{status}");
    let longest = said.strip_prefix(&format!("{LONG} true ")).unwrap_or_else(|| panic!("{said}"));
    assert!(longest.parse::<usize>().unwrap() <= crate::connection::MOST_AT_ONCE, "{said}");
}
