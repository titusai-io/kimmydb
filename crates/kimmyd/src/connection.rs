//! The connection of a client of the HTTP listener: the socket, of which one read brings no more
//! than [`MOST_AT_ONCE`] (ADR-332).
//!
//! The HTTP server has a buffer for each connection over HTTP/1.1, and doubles it after a read that
//! filled it. For a client that sends fast it grows to some 400 KiB, and a thousand such buffers are
//! a large part of what a member of 1 GiB has. With reads of 64 KiB the buffer stops at 128 KiB.
//! The server has no setting for this alone: the one it has also bounds what it gathers of an answer
//! before it writes. So only what one read brings is bounded here. How long the head of a request
//! may be, and how answers are written, are as they are without this.

use std::io::{self, IoSlice};
use std::pin::Pin;
use std::task::{Context, Poll, ready};

use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::net::TcpStream;

/// The most that one read brings. It is the size of one read and no limit on work, so it is the same
/// on every member.
pub const MOST_AT_ONCE: usize = 64 * 1024;

#[derive(Debug)]
pub struct Connection(pub TcpStream);

impl AsyncRead for Connection {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let stream = &mut self.get_mut().0;
        if buf.remaining() <= MOST_AT_ONCE {
            return Pin::new(stream).poll_read(cx, buf);
        }
        // Not `initialize_unfilled_to`, which would write zeros over the room before each read.
        let mut part = buf.take(MOST_AT_ONCE);
        let at = part.filled().as_ptr();
        ready!(Pin::new(stream).poll_read(cx, &mut part))?;
        assert_eq!(at, part.filled().as_ptr(), "a socket reads into the room that it is given");
        let came = part.filled().len();
        // SAFETY: `part` is the beginning of what `buf` has not filled, and the assertion says that
        // it still is. So the first `came` bytes of that have been initialized, by the read that
        // filled them.
        unsafe { buf.assume_init(came) };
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
        Pin::new(&mut self.get_mut().0).poll_write(cx, buf)
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().0).poll_flush(cx)
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().0).poll_shutdown(cx)
    }

    fn poll_write_vectored(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.get_mut().0).poll_write_vectored(cx, bufs)
    }

    fn is_write_vectored(&self) -> bool {
        self.0.is_write_vectored()
    }
}
