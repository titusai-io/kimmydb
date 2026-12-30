//! What the connections of the HTTP listener hold of what their clients send.
//!
//! There are two buffers for each connection. The kernel keeps what has come and was not read yet,
//! which counts to the memory of the container, and lets it grow to megabytes for a client that
//! sends fast. The HTTP server reads into one of its own, which grows to 400 KB. A thousand clients
//! that began to send a body in the same second took 1.1 GB so, before any of those bodies had its
//! turn in the account of `kimmy_api::request_memory`.
//!
//! So all connections share an amount for each of the two, and one gets less the more there are.
//! Until there are many, one that sends fast has what it would have without this.

use std::io::{self, IoSlice};
use std::os::fd::AsRawFd;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::task::{Context, Poll, ready};

use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::net::TcpStream;

/// The least that one read may bring, and with it about half of what the server's buffer is then:
/// what a TLS record has.
const LEAST_READ: usize = 16 * 1024;

/// The least buffer in the kernel. A smaller one holds no more than a segment or two of a local
/// connection, and its client would wait after each.
const LEAST_BUFFER: usize = 64 * 1024;

/// Where a connection's part is this much, the kernel sizes its buffer as it does for all: that
/// begins with half of this.
const NOT_SET_FROM: usize = 256 * 1024;

/// The memory that the connections of a listener share, and how many there are.
#[derive(Clone, Debug)]
pub struct ConnectionMemory {
    /// What the bodies of requests may take once they are parsed. A quarter of it is for the buffers
    /// of either kind.
    share: usize,
    open: Arc<AtomicUsize>,
}

impl ConnectionMemory {
    pub fn of(share: usize) -> Self {
        Self { share, open: Arc::default() }
    }

    fn part(&self) -> usize {
        self.share / 4 / self.open.load(Ordering::Relaxed).max(1)
    }

    /// What a client may send of each request over HTTP/2 before it is read. It is in memory of the
    /// server, beside the two buffers.
    pub fn http2_body_window(&self) -> u32 {
        kimmy_api::request_memory::http2_body_window(self.share)
    }

    /// The most that one read brings. The server doubles its buffer after a read that filled it, so
    /// this bounds that as well, and not the length of a header, which takes as many reads as it
    /// needs.
    fn read(&self) -> usize {
        self.part().max(LEAST_READ)
    }

    /// The size of a connection's buffer in the kernel, or none where that is the kernel's to say. In
    /// powers of two, so that it is not set anew with every client that comes or goes.
    fn buffer(&self) -> Option<usize> {
        let part = self.part();
        (part < NOT_SET_FROM).then(|| (part.max(LEAST_BUFFER) / 2 + 1).next_power_of_two())
    }

    /// `stream` as one of the connections that share this.
    pub fn connection(&self, stream: TcpStream) -> Connection {
        self.open.fetch_add(1, Ordering::Relaxed);
        let mut connection = Connection { stream, memory: self.clone(), buffer: None };
        connection.set_buffer();
        connection
    }
}

/// A connection of a client. What it reads is what the client sent; only how much at a time depends
/// on how many others there are.
#[derive(Debug)]
pub struct Connection {
    stream: TcpStream,
    memory: ConnectionMemory,
    /// The size that was set for its buffer in the kernel, if one was.
    buffer: Option<usize>,
}

impl Connection {
    /// Set the size that the buffer in the kernel has with as many connections as there are now. What
    /// is in it stays, and the client is told of less room.
    fn set_buffer(&mut self) {
        let wanted = self.memory.buffer();
        if wanted == self.buffer {
            return;
        }
        // The kernel gives twice what it is asked for, to have room for its own bookkeeping, and no
        // more than `net.core.rmem_max`. Once a size was set it does not go back to its own.
        let size = wanted.unwrap_or(4 * NOT_SET_FROM) / 2;
        let size = libc::c_int::try_from(size).unwrap_or(libc::c_int::MAX);
        // SAFETY: the descriptor is open for as long as `stream` is, and the kernel reads a `c_int`
        // from the pointer and keeps nothing of it.
        let failed = unsafe {
            libc::setsockopt(
                self.stream.as_raw_fd(),
                libc::SOL_SOCKET,
                libc::SO_RCVBUF,
                (&raw const size).cast(),
                size_of::<libc::c_int>() as libc::socklen_t,
            )
        };
        if failed != 0 {
            // The connection works as well with the buffer it has.
            tracing::debug!(error = %io::Error::last_os_error(), "the receive buffer was not set");
        }
        self.buffer = wanted;
    }
}

impl Drop for Connection {
    fn drop(&mut self) {
        self.memory.open.fetch_sub(1, Ordering::Relaxed);
    }
}

impl AsyncRead for Connection {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        this.set_buffer();
        let most = this.memory.read();
        if buf.remaining() <= most {
            return Pin::new(&mut this.stream).poll_read(cx, buf);
        }
        let mut part = ReadBuf::new(buf.initialize_unfilled_to(most));
        ready!(Pin::new(&mut this.stream).poll_read(cx, &mut part))?;
        let came = part.filled().len();
        buf.advance(came);
        Poll::Ready(Ok(()))
    }
}

impl AsyncWrite for Connection {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.get_mut().stream).poll_write(cx, buf)
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().stream).poll_flush(cx)
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().stream).poll_shutdown(cx)
    }

    fn poll_write_vectored(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.get_mut().stream).poll_write_vectored(cx, bufs)
    }

    fn is_write_vectored(&self) -> bool {
        self.stream.is_write_vectored()
    }
}

#[cfg(test)]
mod tests {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    use super::*;

    const MIB: usize = 1024 * 1024;

    fn with(share: usize, open: usize) -> ConnectionMemory {
        let memory = ConnectionMemory::of(share);
        memory.open.store(open, Ordering::Relaxed);
        memory
    }

    #[test]
    fn a_connection_gets_less_the_more_there_are() {
        // The share of a member of 1 GiB.
        let small = 112 * MIB;
        assert_eq!(with(small, 1).buffer(), None);
        assert_eq!(with(small, 112).buffer(), None);
        assert_eq!(with(small, 113).buffer(), Some(128 * 1024));
        assert_eq!(with(small, 1_000).buffer(), Some(64 * 1024));
        assert_eq!(with(small, 100_000).buffer(), Some(64 * 1024), "never less");
        assert!(with(small, 64).read() >= 448 * 1024, "as much as the server's buffer can grow to");
        assert_eq!(with(small, 1_000).read(), 28 * MIB / 1_000);
        assert_eq!(with(small, 100_000).read(), LEAST_READ);
        // One of 64 GiB does not notice a thousand of them.
        let large = 15 * 1024 * MIB;
        assert_eq!(with(large, 5_000).buffer(), None);
        assert!(with(large, 5_000).read() >= 512 * 1024);
    }

    /// A client's end and the member's, with `open` others.
    async fn pair(memory: &ConnectionMemory) -> (TcpStream, Connection) {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("a port");
        let address = listener.local_addr().expect("an address");
        let (client, accepted) = tokio::join!(TcpStream::connect(address), listener.accept());
        (client.expect("connected"), memory.connection(accepted.expect("accepted").0))
    }

    fn kernel_buffer(connection: &Connection) -> usize {
        let mut size: libc::c_int = 0;
        let mut length = size_of::<libc::c_int>() as libc::socklen_t;
        // SAFETY: the descriptor is open, and the kernel writes a `c_int` where there is one.
        let failed = unsafe {
            libc::getsockopt(
                connection.stream.as_raw_fd(),
                libc::SOL_SOCKET,
                libc::SO_RCVBUF,
                (&raw mut size).cast(),
                &raw mut length,
            )
        };
        assert_eq!(failed, 0);
        usize::try_from(size).expect("a size")
    }

    #[tokio::test]
    async fn all_that_was_sent_is_read_in_parts_and_in_order() {
        let memory = with(112 * MIB, 2_000);
        let (mut client, mut connection) = pair(&memory).await;
        let sent: Vec<u8> = (0..3 * MIB).map(|n| (n % 251) as u8).collect();
        let sending = async {
            client.write_all(&sent).await.expect("sent");
            client.shutdown().await.expect("closed");
        };
        let reading = async {
            // As the server does: room for much, of which some is filled.
            let (mut came, mut room) = (Vec::new(), vec![0; 400 * 1024]);
            loop {
                let mut buf = ReadBuf::new(&mut room);
                buf.put_slice(b"before");
                std::future::poll_fn(|cx| Pin::new(&mut connection).poll_read(cx, &mut buf))
                    .await
                    .expect("read");
                let (before, new) = buf.filled().split_at(6);
                assert_eq!(before, b"before");
                assert!(new.len() <= LEAST_READ, "{} at once", new.len());
                if new.is_empty() {
                    return came;
                }
                came.extend_from_slice(new);
            }
        };
        let ((), came) = tokio::join!(sending, reading);
        assert!(came == sent, "{} bytes of {}", came.len(), sent.len());
    }

    /// One that was open before the others came has a smaller buffer from its next read on, and a
    /// larger one again when they have gone.
    #[tokio::test]
    async fn the_buffer_follows_how_many_there_are() {
        let memory = ConnectionMemory::of(112 * MIB);
        let (mut client, mut connection) = pair(&memory).await;
        assert_eq!(connection.buffer, None);
        let own = kernel_buffer(&connection);
        for (others, wanted) in [(1_000, 64 * 1024), (0, own.min(400 * 1024))] {
            memory.open.store(1 + others, Ordering::Relaxed);
            client.write_all(b"x").await.expect("sent");
            assert_eq!(connection.read_u8().await.expect("read"), b'x');
            let is = kernel_buffer(&connection);
            assert!(
                if others > 0 { is == wanted } else { is >= wanted },
                "{is} with {others} others, {own} at first"
            );
        }
    }

    #[tokio::test]
    async fn one_that_has_ended_is_not_counted() {
        let memory = ConnectionMemory::of(112 * MIB);
        let (_client, first) = pair(&memory).await;
        let (_other, second) = pair(&memory).await;
        assert_eq!(memory.open.load(Ordering::Relaxed), 2);
        drop(first);
        assert_eq!(memory.open.load(Ordering::Relaxed), 1);
        drop(second);
        assert_eq!(memory.open.load(Ordering::Relaxed), 0);
    }
}
