//! When this member drops the spent lives of merge states (ADR-321): the members have to agree on it.
//!
//! A member that drops them beside one that does not loses nothing and shows the same documents, but the two hold
//! different states of a document that was deleted and made again, and the comparison of the replicas finds them so. A
//! build before 0.76.0 cannot drop them. So each member says one of three words in its block ([`SpentLives`]), and
//! follows what it hears ([`decide`]).
//!
//! **The answer changes only on a word.** A member that goes down, comes up or joins, and is not of an older build,
//! changes nobody's answer, and a member that starts has the answer it had when it stopped: it is in the store. So
//! where all members are of 0.76.0 or later, none of them ever shuts.
//!
//! **A word acts when its frame is decoded**, before the data of the same contact is applied: a member that joins, and
//! has no answer yet, would else hold what it is sent beside members that drop.
//!
//! **A member opens of itself only with a whole view** of who there is, and the seeds do not give one: they may name
//! some of the members, and a name leaves out one that is down. The version vectors do: a node that wrote within the
//! retention is in them, and one that this process has not met may be of an older build ([`Others::one_not_met`]).

use std::collections::BTreeMap;
use std::sync::{Arc, OnceLock, Weak};
use std::time::{Duration, Instant};

use kimmy_core::{NodeId, VersionVector};
use kimmy_storage::Engine;
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use tracing::{info, warn};

use crate::membership::Members;

/// What a member says of the spent lives. A block without a word is one of a build before 0.76.0, which cannot drop
/// them.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum SpentLives {
    /// It drops them.
    Open,
    /// Its build can, and it does not, since it does not know yet that every other one can.
    Undecided,
    /// It knows a member whose build cannot. Said only by one that has that member's own block, so that members do not
    /// go on telling each other of one that has been upgraded.
    Old,
}

/// A word, or `None` where there is none. A word of a later build that this one does not know is *undecided*: its build
/// can.
pub(crate) fn lenient<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<SpentLives>, D::Error> {
    Ok(match Option::<bson::Bson>::deserialize(deserializer)? {
        None | Some(bson::Bson::Null) => None,
        Some(bson::Bson::String(word)) if word == "open" => Some(SpentLives::Open),
        Some(bson::Bson::String(word)) if word == "old" => Some(SpentLives::Old),
        Some(_) => Some(SpentLives::Undecided),
    })
}

/// Another member, as this one knows it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Peer {
    pub(crate) up: bool,
    /// The last block it sent this process: none yet, or its word, which one of an older build does not have.
    pub(crate) said: Option<Option<SpentLives>>,
}

/// What a member that is `open` or not says from now on; it drops spent lives while that is [`SpentLives::Open`].
///
/// 1. It has a block of an older build, of a member that is up or down: no, and *old*.
/// 2. A member that is up says *old*: no, and *undecided*. One that is down may have said it of a member that has been
///    upgraded since, and could not take it back.
/// 3. Every member there is has said that its build can (`whole` says that there is no other), or one says that it drops
///    them: yes.
/// 4. Else as before.
pub(crate) fn decide(peers: &[Peer], whole: bool, open: bool) -> SpentLives {
    use SpentLives::{Old, Open, Undecided};
    if peers.iter().any(|peer| peer.said == Some(None)) {
        return Old;
    }
    if peers.iter().any(|peer| peer.up && peer.said == Some(Some(Old))) {
        return Undecided;
    }
    let can = |peer: &Peer| matches!(peer.said, Some(Some(Open | Undecided)));
    let one_is_open = peers.iter().any(|peer| peer.said == Some(Some(Open)));
    if (whole && peers.iter().all(can)) || one_is_open || open { Open } else { Undecided }
}

/// What this process knows of the other members from their frames.
#[derive(Default)]
struct Others {
    /// The last word of each, with when its frame was decoded. One that goes down keeps its entry.
    said: BTreeMap<NodeId, (u64, Option<SpentLives>)>,
    /// Each node a block of which was decoded, and whether its version vector was read too. One of an older build that is
    /// no member any more is not in it: its address was given to another node, and it may come back at a new one.
    met: BTreeMap<NodeId, bool>,
    /// The newest write of each node in this store's version vector and in those that were read, in milliseconds.
    wrote: BTreeMap<NodeId, u64>,
}

impl Others {
    fn read(&mut self, vector: &VersionVector) {
        for (origin, hlc) in vector.iter() {
            let newest = self.wrote.entry(origin.node).or_default();
            *newest = hlc.wall_ms.max(*newest);
        }
    }

    /// Whether there is a node other than `own` that wrote after `since_ms` and was not met. It may be a member that is
    /// down, and of an older build; one that is gone for good is taken for that until its writes are old.
    fn one_not_met(&self, own: NodeId, since_ms: u64) -> bool {
        self.not_met(own, since_ms).next().is_some()
    }

    fn not_met(&self, own: NodeId, since_ms: u64) -> impl Iterator<Item = NodeId> {
        let not_met = move |node: &NodeId| *node != own && !self.met.contains_key(node);
        let recent = self.wrote.iter().filter(move |(_, newest)| **newest > since_ms);
        recent.map(|(node, _)| *node).filter(not_met)
    }
}

/// Why this member does not drop spent lives yet because of another node.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum WaitsFor {
    /// Its build is one before 0.76.0, which cannot drop them.
    OlderBuild,
    /// It said last that it knows a member of such a build.
    KnowsOlderBuild,
    /// It is a member, and this process does not know yet what its build can, or what its store holds.
    NotHeard,
    /// It wrote within the join retention, and this process has not met it, or not since its address went to another node.
    NeverMet,
}

impl WaitsFor {
    pub const ALL: [Self; 4] =
        [Self::OlderBuild, Self::KnowsOlderBuild, Self::NotHeard, Self::NeverMet];

    pub fn label(self) -> &'static str {
        match self {
            Self::OlderBuild => "older_build",
            Self::KnowsOlderBuild => "knows_older_build",
            Self::NotHeard => "not_heard",
            Self::NeverMet => "never_met",
        }
    }
}

/// Whether this member drops spent lives, and if not, for whom it waits.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SpentLivesWait {
    pub dropped: bool,
    pub nodes: BTreeMap<NodeId, WaitsFor>,
    /// There may be one that it cannot name: fewer members were met than `cluster.expected_members` or the seeds say, a
    /// name among the seeds was not resolved yet, or the version vector of the store could not be read.
    pub unnamed: bool,
}

/// What the members have said, and this member's answer: a part of [`Members`].
#[derive(Default)]
pub(crate) struct Agreement {
    others: Mutex<Others>,
    /// Whether discovery has told what addresses the seeds stand for: before it has, that all of them are met says
    /// nothing.
    seeds_known: std::sync::atomic::AtomicBool,
    /// This member's word, held while an answer is made and told. `None` until the gate starts.
    word: Mutex<Option<SpentLives>>,
    started: OnceLock<Started>,
    changed: tokio::sync::Notify,
}

struct Started {
    engine: Weak<Engine>,
    /// Whether the store's version vector was read.
    store_read: bool,
    expected_members: Option<usize>,
}

impl Agreement {
    pub(crate) fn seeds_are_known(&self) {
        self.seeds_known.store(true, std::sync::atomic::Ordering::Relaxed);
    }

    /// Keep the words of the members `known`.
    pub(crate) fn retain(&self, known: impl Fn(&NodeId) -> bool) {
        let Others { said, met, .. } = &mut *self.others.lock();
        said.retain(|node, (_, word)| {
            let known = known(node);
            if !known && word.is_none() {
                met.remove(node);
            }
            known
        });
    }
}

impl Members {
    /// A frame of `node`, decoded at `decoded_seq`, carried a block with this word, or without one, and in an answer the
    /// version vector of what it holds.
    pub(crate) fn hear_spent_lives(
        &self,
        node: NodeId,
        word: Option<SpentLives>,
        vector: Option<&VersionVector>,
        decoded_seq: u64,
    ) {
        {
            let mut others = self.agreement().others.lock();
            *others.met.entry(node).or_default() |= vector.is_some();
            vector.into_iter().for_each(|vector| others.read(vector));
            if others.said.get(&node).is_none_or(|(at, _)| *at <= decoded_seq) {
                others.said.insert(node, (decoded_seq, word));
            }
        }
        self.weigh_spent_lives(Some(node));
    }

    /// Start the gate without its task ([`begin`]).
    #[doc(hidden)]
    pub fn begin_spent_lives_for_test(&self, engine: &Arc<Engine>) {
        begin(engine, self, None);
    }

    /// For whom this member waits before it drops spent lives; `None` where the gate was not started. Empty and not `dropped`
    /// for a moment only, until the answer is made anew.
    pub fn spent_lives_wait(&self) -> Option<SpentLivesWait> {
        let agreement = self.agreement();
        let started = agreement.started.get()?;
        let engine = started.engine.upgrade()?;
        let dropped = *agreement.word.lock() == Some(SpentLives::Open);
        if dropped {
            return Some(SpentLivesWait { dropped, ..SpentLivesWait::default() });
        }
        let (known, all_met) = self.known_members(started.expected_members, None);
        let since_ms =
            kimmy_storage::physical_now_ms().saturating_sub(engine.default_join_retention_ms());
        let others = agreement.others.lock();
        let mut nodes: BTreeMap<NodeId, WaitsFor> = others
            .not_met(engine.node_id(), since_ms)
            .map(|node| (node, WaitsFor::NeverMet))
            .collect();
        for node in known.into_keys() {
            let why = match others.said.get(&node).map(|(_, word)| *word) {
                Some(None) => WaitsFor::OlderBuild,
                Some(Some(SpentLives::Old)) => WaitsFor::KnowsOlderBuild,
                Some(Some(SpentLives::Open | SpentLives::Undecided))
                    if others.met.get(&node) == Some(&true) =>
                {
                    continue;
                }
                _ => WaitsFor::NotHeard,
            };
            nodes.insert(node, why);
        }
        let seeds_known = started.expected_members.is_some()
            || agreement.seeds_known.load(std::sync::atomic::Ordering::Relaxed);
        let unnamed = !(all_met && seeds_known && started.store_read);
        Some(SpentLivesWait { dropped, nodes, unnamed })
    }

    /// Make this member's answer anew, and tell it where it has changed: after each word, each change of the member set,
    /// and as time goes. `speaker` is up and a member, whether gossip has brought it yet or not.
    pub(crate) fn weigh_spent_lives(&self, speaker: Option<NodeId>) {
        let agreement = self.agreement();
        let Some(started) = agreement.started.get() else { return };
        let Some(engine) = started.engine.upgrade() else { return };
        let mut word = agreement.word.lock();
        let (nodes, all_met) = self.known_members(started.expected_members, speaker);
        let seeds_known = started.expected_members.is_some()
            || agreement.seeds_known.load(std::sync::atomic::Ordering::Relaxed);
        let since_ms =
            kimmy_storage::physical_now_ms().saturating_sub(engine.default_join_retention_ms());
        // After the member set's own locks, never inside them: `insert` takes this one while it holds one of those.
        let (peers, whole) = {
            let others = agreement.others.lock();
            let whole = all_met
                && seeds_known
                && started.store_read
                && nodes.keys().all(|node| others.met.get(node) == Some(&true))
                && !others.one_not_met(engine.node_id(), since_ms);
            let peer =
                |(node, up)| Peer { up, said: others.said.get(&node).map(|(_, word)| *word) };
            (nodes.into_iter().map(peer).collect::<Vec<_>>(), whole)
        };
        let open = *word == Some(SpentLives::Open);
        let now = decide(&peers, whole, open);
        if *word == Some(now) {
            return;
        }
        *word = Some(now);
        self.say_spent_lives(now);
        if open == (now == SpentLives::Open) {
            return;
        }
        engine.drop_spent_lives(!open);
        agreement.changed.notify_one();
        if !open {
            info!("every member can drop the spent lives of merge states: this one drops them now");
        } else if now == SpentLives::Old {
            info!(
                "a member runs a build before 0.76.0, which cannot drop the spent lives of merge states: this one keeps \
                 them too"
            );
        } else {
            info!(
                "a member says that another one runs a build before 0.76.0, which cannot drop the spent lives of merge \
                 states: this one keeps them too"
            );
        }
    }
}

/// How often the answer is made anew, whatever was heard, and a write of it that failed is made again.
const LOOK: Duration = Duration::from_secs(1);

/// How often a write of the answer that goes on failing is said again.
const WARN_EVERY: Duration = Duration::from_secs(600);

/// The task that writes the answer down, aborted when this is dropped, which the replication loop does when it ends.
pub(crate) struct Gate(tokio::task::JoinHandle<()>);

impl Gate {
    /// Start with the answer the store has.
    pub(crate) fn start(
        engine: &Arc<Engine>,
        members: Members,
        expected_members: Option<usize>,
    ) -> Self {
        begin(engine, &members, expected_members);
        let engine = Arc::clone(engine);
        // UNSUPERVISED: owned by the replication loop and aborted with it. A panic in it leaves the answer that was
        // written last, with which the next process starts: the first word it hears puts it right.
        Self(tokio::spawn(async move {
            let mut warned: Option<Instant> = None;
            loop {
                members.weigh_spent_lives(None);
                if let Err(error) = kimmy_storage::blocking(|| engine.persist_drops_spent_lives())
                    && warned.is_none_or(|at| at.elapsed() >= WARN_EVERY)
                {
                    warn!(
                        %error,
                        "could not write down whether this member drops the spent lives of merge states, and trying \
                         again: until it is written, a restart begins with the answer before"
                    );
                    warned = Some(Instant::now());
                }
                let _ = tokio::time::timeout(LOOK, members.agreement().changed.notified()).await;
            }
        }))
    }
}

impl Drop for Gate {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// Follow the others from now, beginning with the answer the store has, and with who is in its version vector: one read of
/// it, as each answer to a peer makes. A member that begins with *open* says so in the words of one that opens: after them
/// a rewind by a build before 0.76.0 can take a document away, and operations.md tells the operator to look for them.
pub(crate) fn begin(engine: &Arc<Engine>, members: &Members, expected_members: Option<usize>) {
    let agreement = members.agreement();
    let word = if engine.drops_spent_lives() { SpentLives::Open } else { SpentLives::Undecided };
    agreement.word.lock().get_or_insert(word);
    let vector = engine.figure_vector();
    match &vector {
        Ok(vector) => agreement.others.lock().read(vector),
        Err(error) => warn!(
            %error,
            "could not read who has written to this store: this member drops the spent lives of merge states only once \
             another one does"
        ),
    }
    // Once: a loop that is started again in this process has the same engine.
    let started =
        Started { engine: Arc::downgrade(engine), store_read: vector.is_ok(), expected_members };
    if agreement.started.set(started).is_ok() && word == SpentLives::Open {
        info!(
            "every member can drop the spent lives of merge states: this one drops them now, as its store says"
        );
    }
    members.weigh_spent_lives(None);
}

#[cfg(test)]
#[path = "spent_lives_tests.rs"]
mod tests;
