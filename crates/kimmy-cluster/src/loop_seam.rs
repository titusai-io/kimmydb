//! Test-only seams of the replication loop and its rounds. Each is set for one member, by its node id, so that rows running
//! side by side do not see one another's.

use std::collections::{BTreeSet, HashMap};
use std::net::SocketAddr;
use std::sync::{LazyLock, Mutex, MutexGuard};
use std::time::Instant;

use kimmy_core::NodeId;

/// What the watched member's loop did, in the order it did it.
#[derive(Clone, Debug)]
pub(crate) enum Seen {
    /// A tick chose its contacts: these were carried into it from the tick before, draining or set aside.
    Tick { carried: BTreeSet<SocketAddr> },
    /// A round ran. Recorded at the call that ran it, whatever came of it.
    Round(Round),
    /// The marker was judged: these are the held pulls handed to the judge as stalled.
    Judged { at: Instant, stalled: Vec<NodeId> },
    /// A held pull's turn came and its peer could be given no contact: noted by the function that writes the pull's
    /// missed turn.
    TurnMissed { node: NodeId },
}

#[derive(Clone, Copy, Debug)]
pub(crate) struct Round {
    pub peer: SocketAddr,
    /// Which contact of the tick the round was of.
    pub of: Of,
    /// When the round began, and when it had ended.
    pub began: Instant,
    pub at: Instant,
    pub ended: Ended,
    /// It asked for a page of a whole-database pull.
    pub asked_a_page: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Of {
    /// A contact like any other: carried, picked by the rotation, or brought in at a set-aside.
    Ordinary,
    /// The tick's contact of a held pull's peer, which the rotation had picked.
    PullPicked,
    /// The tick's contact of a held pull's peer, added to the tick.
    PullAdded,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Ended {
    /// The peer's refusal of a window was set aside (ADR-224): the loop counts no pull.
    SetAside,
    Answered {
        truncated: bool,
        /// The pull moved this member's position.
        advanced: bool,
    },
    Failed,
}

#[derive(Default)]
struct Watched {
    seen: Vec<Seen>,
    /// A snapshot round of this member's whole pull asks for no more pages than this.
    pages_per_round: Option<usize>,
}

static WATCHED: LazyLock<Mutex<HashMap<NodeId, Watched>>> = LazyLock::new(Mutex::default);
/// For a serving member: how many more asks for a snapshot page it answers before it answers every one with a fault.
static PAGES_SERVED_BEFORE_FAULTS: LazyLock<Mutex<HashMap<NodeId, usize>>> =
    LazyLock::new(Mutex::default);

fn held<T>(of: &Mutex<T>) -> MutexGuard<'_, T> {
    of.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
}

/// Watches `node`'s loop until dropped.
pub(crate) struct Watch(NodeId);

impl Watch {
    pub(crate) fn of(node: NodeId, pages_per_round: Option<usize>) -> Watch {
        held(&WATCHED).insert(node, Watched { seen: Vec::new(), pages_per_round });
        Watch(node)
    }

    pub(crate) fn set_pages_per_round(&self, most: Option<usize>) {
        if let Some(watched) = held(&WATCHED).get_mut(&self.0) {
            watched.pages_per_round = most;
        }
    }

    pub(crate) fn seen(&self) -> Vec<Seen> {
        held(&WATCHED).get(&self.0).map(|w| w.seen.clone()).unwrap_or_default()
    }
}

impl Drop for Watch {
    fn drop(&mut self) {
        held(&WATCHED).remove(&self.0);
    }
}

pub(crate) fn note(node: NodeId, seen: Seen) {
    if let Some(watched) = held(&WATCHED).get_mut(&node) {
        watched.seen.push(seen);
    }
}

pub(crate) fn pages_per_round(node: NodeId) -> Option<usize> {
    held(&WATCHED).get(&node).and_then(|w| w.pages_per_round)
}

/// `server` answers `pages` more asks for a snapshot page, and every one after them with a fault, until dropped.
pub(crate) struct PagesThenFaults(NodeId);

impl PagesThenFaults {
    pub(crate) fn of(server: NodeId, pages: usize) -> PagesThenFaults {
        held(&PAGES_SERVED_BEFORE_FAULTS).insert(server, pages);
        PagesThenFaults(server)
    }
}

impl Drop for PagesThenFaults {
    fn drop(&mut self) {
        held(&PAGES_SERVED_BEFORE_FAULTS).remove(&self.0);
    }
}

/// Whether `server` answers this ask for a page with a fault.
pub(crate) fn page_is_faulted(server: NodeId) -> bool {
    match held(&PAGES_SERVED_BEFORE_FAULTS).get_mut(&server) {
        Some(0) => true,
        Some(left) => {
            *left -= 1;
            false
        }
        None => false,
    }
}
