//! What the filters that a member keeps take of its memory (ADR-330).
//!
//! A filter is far larger in memory than in its text: a number of an `$in` is two bytes of a URL and
//! more than a hundred in memory. A change stream has its filter for as long as it is open, and a
//! webhook for as long as it is registered, so some hundred streams with a long list each, or three
//! webhooks, ended a small member.
//!
//! [`FilterMemory`] has a part of the member's memory for each of the two. A filter that finds no
//! room is refused, with an answer that says to try again.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use axum::http::StatusCode;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

use crate::error::{ApiError, ErrorCode};
use crate::event_filter::EventFilter;

/// A filter that takes less is neither counted nor refused, so an ordinary change stream opens
/// whatever others hold. Its connection takes more than that.
pub(crate) const LIGHT_BYTES: usize = 16 * 1024;

/// A stored registration that is no longer than this is read without asking: decoded it takes a few
/// MiB, and all that a member can read at one time are no burden to it.
const SHORT_RECORD: usize = 256 * 1024;

/// What a change takes room for, for each byte of the record as it is stored. It is a figure for
/// the shapes that are common and no upper bound: decoded, a list of numbers or of short lists is
/// some ten times its bytes, one of short documents up to some forty.
const DECODED_PER_STORED: usize = 16;

/// What a filter that takes `bytes` is counted for.
pub(crate) fn counted(bytes: usize) -> usize {
    if bytes < LIGHT_BYTES { 0 } else { bytes }
}

/// The memory that filters may take that are kept: those of the open change streams, and beside them
/// those of the registered webhooks.
#[derive(Debug)]
pub struct FilterMemory {
    streams: usize,
    webhooks: usize,
    held: AtomicUsize,
    /// A permit for each MiB of the share of the bodies, for the changes that read long records.
    reading: Arc<Semaphore>,
    mebibytes: u32,
}

impl Default for FilterMemory {
    fn default() -> Self {
        Self::new(crate::request_memory::DEFAULT_REQUEST_MEMORY_BYTES)
    }
}

impl FilterMemory {
    /// Of a share of `bytes` the streams have half and the webhooks a quarter.
    pub fn new(bytes: usize) -> Self {
        let mebibytes = u32::try_from(bytes >> 20).unwrap_or(u32::MAX).max(1);
        let reading = Arc::new(Semaphore::new(mebibytes as usize));
        Self {
            streams: bytes / 2,
            webhooks: bytes / 4,
            held: AtomicUsize::new(0),
            reading,
            mebibytes,
        }
    }

    /// Wait for the room to read a registration of `stored` bytes and to hold it: none is asked for a
    /// short one. A webhook of an earlier release can take a tenth of a small member, and every change
    /// reads it, so as many changes at one time ended the member. What has the room must not wait for
    /// anything but the store.
    pub(crate) async fn room_to_read(&self, stored: usize) -> Option<OwnedSemaphorePermit> {
        if stored <= SHORT_RECORD {
            return None;
        }
        let needs = stored.saturating_mul(DECODED_PER_STORED).div_ceil(1 << 20);
        let needs = u32::try_from(needs).unwrap_or(u32::MAX).min(self.mebibytes);
        // Never closed.
        Arc::clone(&self.reading).acquire_many_owned(needs).await.ok()
    }

    /// What the filters of all open streams may take together.
    pub fn of_streams(&self) -> usize {
        self.streams
    }

    /// What the filters of all registered webhooks may take together.
    pub fn of_webhooks(&self) -> usize {
        self.webhooks
    }

    /// What the filters of the open streams take now, without the small ones.
    pub fn held(&self) -> usize {
        self.held.load(Ordering::Relaxed)
    }

    /// Count `filter` for a stream until the share is dropped, or refuse it where the others have
    /// what it takes.
    pub(crate) fn take(self: &Arc<Self>, filter: &EventFilter) -> Result<Share, ApiError> {
        let bytes = counted(filter.held_bytes());
        if bytes > self.streams {
            return Err(too_large(bytes, self.streams, "the filters of its change streams"));
        }
        let more = |held: usize| held.checked_add(bytes).filter(|all| *all <= self.streams);
        match self.held.try_update(Ordering::Relaxed, Ordering::Relaxed, more) {
            Ok(_) => Ok(Share { of: Arc::clone(self), bytes }),
            // Of a small one nothing is asked.
            Err(_) if bytes == 0 => Ok(Share { of: Arc::clone(self), bytes }),
            Err(held) => Err(ApiError::memory_busy(format!(
                "the filter of this change stream takes {bytes} bytes of memory for as long as the \
                 stream is open, and those of the open streams have {held} of the {} there are for \
                 them on this node; no stream was opened. Open it when others have closed, on \
                 another node, or with a smaller filter",
                self.streams
            ))),
        }
    }

    /// Refuse a filter of `bytes` that is over the whole share of the webhooks, whatever the
    /// webhook it is for has now. It is asked before the stored record is read, which takes memory
    /// of its own.
    pub(crate) fn webhook_may_take(&self, bytes: usize) -> Result<(), ApiError> {
        if counted(bytes) > self.webhooks {
            return Err(too_large(bytes, self.webhooks, "the filters of all webhooks"));
        }
        Ok(())
    }

    /// Whether a webhook may be registered whose filter takes `bytes`, beside those that are, which
    /// take what `registered` says. It is asked only for a filter that is not small.
    pub(crate) fn webhook_fits<E: Into<ApiError>>(
        &self,
        bytes: usize,
        registered: impl FnOnce() -> Result<usize, E>,
    ) -> Result<(), ApiError> {
        if bytes < LIGHT_BYTES {
            return Ok(());
        }
        self.webhook_may_take(bytes)?;
        let registered = registered().map_err(Into::into)?;
        if registered.saturating_add(bytes) > self.webhooks {
            return Err(ApiError::memory_busy(format!(
                "the filter of this webhook takes {bytes} bytes of memory, and those of the \
                 registered webhooks have {registered} of the {} there are for them on this node; \
                 nothing was written. Send it again when others have been removed, or with a \
                 smaller filter",
                self.webhooks
            )));
        }
        Ok(())
    }
}

/// The refusal of a filter for which there is no room though nobody else holds any.
fn too_large(bytes: usize, most: usize, who: &str) -> ApiError {
    ApiError::new(
        StatusCode::PAYLOAD_TOO_LARGE,
        ErrorCode::PayloadTooLarge,
        format!(
            "the filter takes {bytes} bytes of memory, and {who} may take {most} together on this \
             node; use a smaller filter"
        ),
    )
}

/// What the filter of one stream is counted for, given back when it is dropped: with the stream,
/// however that ends.
#[derive(Debug)]
pub(crate) struct Share {
    of: Arc<FilterMemory>,
    bytes: usize,
}

impl Drop for Share {
    fn drop(&mut self) {
        self.of.held.fetch_sub(self.bytes, Ordering::Relaxed);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn filter(numbers: usize) -> EventFilter {
        let list: Vec<usize> = (0..numbers).collect();
        EventFilter::from_json(&serde_json::json!({ "a": { "$in": list } })).unwrap().1
    }

    #[test]
    fn streams_have_what_there_is_and_give_it_back() {
        let one = filter(1_000);
        let bytes = one.held_bytes();
        assert!(bytes > LIGHT_BYTES);
        let memory = Arc::new(FilterMemory::new(2 * (3 * bytes + 100)));
        let mut shares: Vec<_> = (0..3).map(|_| memory.take(&one).unwrap()).collect();
        assert_eq!(memory.held(), 3 * bytes);

        let refused = memory.take(&one).unwrap_err();
        assert_eq!(refused.status, StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(memory.held(), 3 * bytes, "who is refused holds nothing");
        // Who takes next to nothing goes on.
        let small = memory.take(&filter(1)).unwrap();
        assert_eq!(memory.held(), 3 * bytes);

        shares.pop();
        shares.push(memory.take(&one).unwrap());
        drop((shares, small));
        assert_eq!(memory.held(), 0);

        // Sending it again does not help this one.
        let refused = memory.take(&filter(10_000)).unwrap_err();
        assert_eq!(refused.status, StatusCode::PAYLOAD_TOO_LARGE);
    }

    #[test]
    fn a_webhook_has_the_room_that_those_registered_leave() {
        let memory = FilterMemory::new(4 * 100_000);
        let fits = |bytes, registered| {
            memory.webhook_fits(bytes, || Ok::<_, ApiError>(registered)).map_err(|e| e.status)
        };
        assert_eq!(fits(40_000, 60_000), Ok(()));
        assert_eq!(fits(40_001, 60_000), Err(StatusCode::SERVICE_UNAVAILABLE));
        assert_eq!(fits(100_001, 0), Err(StatusCode::PAYLOAD_TOO_LARGE));
        assert_eq!(fits(LIGHT_BYTES - 1, usize::MAX), Ok(()), "a small one has not to ask");
    }
}
