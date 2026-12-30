//! The text of one document for its answer, which has room among what waits to be sent before it is
//! made ([`crate::unsent`]).
//!
//! How long it will be is known when it is written: as long as what is stored, as a rule, and a few
//! percent more. Six times as long where each character is written as an escape. So the room is for
//! what is stored, and it grows with a text that is longer. If there is none to grow into, the text
//! is let go, and the rest of the document is only counted: its read asks for all of it then.

use std::io::Write;
use std::net::SocketAddr;

use serde::Serialize;

use crate::limits::{ANSWER_CHUNK_BYTES, ChunkedBody};
use crate::unsent::{Room, Unsent};

/// No text is longer than sixteen times what is stored of it, so of so much it is one piece.
const ONE_PIECE: usize = ANSWER_CHUNK_BYTES / 16;

/// For a document whose stored length is not known.
pub(super) const UNKNOWN: usize = ONE_PIECE + 1;

/// The text of `doc`, of which `stored` bytes are stored. Of one of more than a piece it is counted in
/// `room`, or it is not made, and the error is the length for which there has to be room.
pub(super) fn write(
    doc: &impl Serialize,
    stored: usize,
    unsent: &Unsent,
    room: &mut Option<Room>,
    client: Option<SocketAddr>,
) -> serde_json::Result<Result<ChunkedBody, usize>> {
    if stored <= ONE_PIECE {
        let mut text = Vec::with_capacity((2 * stored).max(128));
        serde_json::to_writer(&mut text, doc)?;
        return Ok(Ok(ChunkedBody::from_vec(text)));
    }
    if room.is_none() && Unsent::counts(stored) {
        *room = unsent.room_now(client, stored);
        if room.is_none() {
            return Ok(Err(stored));
        }
    }
    // By so little it may be longer.
    let has = room.as_ref().map(Room::bytes);
    let may = has.map_or(ANSWER_CHUNK_BYTES, |has| has + has / 8);
    // It is not there twice, but where it grows: whoever stood in line for all of it has all of it.
    let text = Vec::with_capacity(may.max(2 * stored));
    let mut writer = InRoom { text, let_go: None, may, unsent, room, client };
    serde_json::to_writer(&mut writer, doc)?;
    Ok(match writer.let_go {
        None => Ok(ChunkedBody::from_vec(writer.text)),
        Some(length) => Err(length),
    })
}

/// Keeps what is written for as long as there is room for it.
struct InRoom<'a> {
    text: Vec<u8>,
    /// How long the text is until here, once it is let go.
    let_go: Option<usize>,
    /// How long it may be before it needs more room. Nothing once it is let go.
    may: usize,
    unsent: &'a Unsent,
    room: &'a mut Option<Room>,
    client: Option<SocketAddr>,
}

impl InRoom<'_> {
    /// Where there is no room for `buf`, or nothing is kept any more.
    #[cold]
    #[inline(never)]
    fn put_over(&mut self, buf: &[u8]) {
        let length = self.let_go.unwrap_or(self.text.len()) + buf.len();
        if self.let_go.is_none() && self.grow(length + length / 4) {
            self.text.extend_from_slice(buf);
            return;
        }
        (self.let_go, self.may) = (Some(length), 0);
        self.text = Vec::new();
    }

    fn grow(&mut self, bytes: usize) -> bool {
        let grown = match self.room {
            Some(room) => room.grow(bytes),
            None => {
                *self.room = self.unsent.room_now(self.client, bytes);
                self.room.is_some()
            }
        };
        if grown {
            self.may = bytes;
        }
        grown
    }
}

impl Write for InRoom<'_> {
    #[inline]
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.write_all(buf)?;
        Ok(buf.len())
    }

    #[inline]
    fn write_all(&mut self, buf: &[u8]) -> std::io::Result<()> {
        if self.text.len() + buf.len() <= self.may {
            self.text.extend_from_slice(buf);
        } else {
            self.put_over(buf);
        }
        Ok(())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}
