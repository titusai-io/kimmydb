//! When this member drops the spent lives of merge states (ADR-321): the members have to agree on it.
//!
//! A member that drops them beside one that does not loses nothing and shows the same documents, but the two hold
//! different states of a document that was deleted and made again, and the comparison of the replicas finds them so. A
//! build before 0.76.0 cannot drop them. So each member says one of three words in its block ([`Word`]), and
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
//!
//! **The version that an expiry ended (ADR-335)** is agreed on in the same way, with a word of its own ([`About`]): every
//! member of 0.77.0 or later reads it, and one of an older build loses it, so a member writes it once all of them can read
//! it.

use std::collections::BTreeMap;
use std::sync::{Arc, OnceLock, Weak};
use std::time::{Duration, Instant};

use kimmy_core::{NodeId, VersionVector};
use kimmy_storage::Engine;
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use tracing::{info, warn};

use crate::membership::Members;

/// What the members agree on before one of them does it. The text of [`Word`], [`decide`] and [`WaitsFor`] is that of the
/// spent lives; for the other one, "drops them" is "writes it", and the older build is one before 0.77.0.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum About {
    /// Dropping the spent lives of merge states.
    SpentLives,
    /// Writing with an expiry the version that it ended.
    ExpiredVersions,
}

impl About {
    pub(crate) const ALL: [Self; 2] = [Self::SpentLives, Self::ExpiredVersions];

    fn is_done_by(self, engine: &Engine) -> bool {
        match self {
            Self::SpentLives => engine.drops_spent_lives(),
            Self::ExpiredVersions => engine.names_expired_versions(),
        }
    }

    fn set(self, engine: &Engine, on: bool) {
        match self {
            Self::SpentLives => engine.drop_spent_lives(on),
            Self::ExpiredVersions => engine.name_expired_versions(on),
        }
    }

    fn write_down(self, engine: &Engine) -> kimmy_storage::Result<()> {
        match self {
            Self::SpentLives => engine.persist_drops_spent_lives(),
            Self::ExpiredVersions => engine.persist_names_expired_versions(),
        }
    }

    /// Say what this member does from now on; `at_start` where its store says so.
    fn tell(self, now: Word, at_start: bool) {
        match (self, now, at_start) {
            (Self::SpentLives, Word::Open, false) => {
                info!(
                    "every member can drop the spent lives of merge states: this one drops them now"
                );
            }
            (Self::SpentLives, Word::Open, true) => info!(
                "every member can drop the spent lives of merge states: this one drops them now, as its store says"
            ),
            (Self::SpentLives, Word::Old, _) => info!(
                "a member runs a build before 0.76.0, which cannot drop the spent lives of merge states: this one keeps \
                 them too"
            ),
            (Self::SpentLives, Word::Undecided, _) => info!(
                "a member says that another one runs a build before 0.76.0, which cannot drop the spent lives of merge \
                 states: this one keeps them too"
            ),
            (Self::ExpiredVersions, Word::Open, _) => info!(
                as_its_store_says = at_start,
                "every member can read which version of a document an expiry ended: this one writes it from now on, and no \
                 single member can go back to a build before 0.77.0"
            ),
            (Self::ExpiredVersions, Word::Old, _) => info!(
                "a member runs a build before 0.77.0, which cannot read which version of a document an expiry ended: this \
                 one does not write it"
            ),
            (Self::ExpiredVersions, Word::Undecided, _) => info!(
                "a member says that another one runs a build before 0.77.0, which cannot read which version of a document \
                 an expiry ended: this one does not write it"
            ),
        }
    }
}

/// What a member says of the spent lives. A block without a word is one of a build before 0.76.0, which cannot drop
/// them.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Word {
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
) -> Result<Option<Word>, D::Error> {
    Ok(match Option::<bson::Bson>::deserialize(deserializer)? {
        None | Some(bson::Bson::Null) => None,
        Some(bson::Bson::String(word)) if word == "open" => Some(Word::Open),
        Some(bson::Bson::String(word)) if word == "old" => Some(Word::Old),
        Some(_) => Some(Word::Undecided),
    })
}

/// Another member, as this one knows it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Peer {
    pub(crate) up: bool,
    /// The last block it sent this process: none yet, or its word, which one of an older build does not have.
    pub(crate) said: Option<Option<Word>>,
}

/// What a member that is `open` or not says from now on; it drops spent lives while that is [`Word::Open`].
///
/// 1. It has a block of an older build, of a member that is up or down: no, and *old*.
/// 2. A member that is up says *old*: no, and *undecided*. One that is down may have said it of a member that has been
///    upgraded since, and could not take it back.
/// 3. Every member there is has said that its build can (`whole` says that there is no other), or one says that it drops
///    them: yes.
/// 4. Else as before.
pub(crate) fn decide(peers: &[Peer], whole: bool, open: bool) -> Word {
    use Word::{Old, Open, Undecided};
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
    said: BTreeMap<NodeId, (u64, Option<Word>)>,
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

/// What the members have said of one thing, and this member's answer: a part of [`Members`].
#[derive(Default)]
pub(crate) struct Agreement {
    others: Mutex<Others>,
    /// Whether discovery has told what addresses the seeds stand for: before it has, that all of them are met says
    /// nothing.
    seeds_known: std::sync::atomic::AtomicBool,
    /// This member's word, held while an answer is made and told. `None` until the gate starts.
    word: Mutex<Option<Word>>,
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
    /// A frame of `node`, decoded at `decoded_seq`, carried this block, and in an answer the version vector of what it
    /// holds.
    pub(crate) fn hear_words(
        &self,
        node: NodeId,
        block: &crate::facts::Facts,
        vector: Option<&VersionVector>,
        decoded_seq: u64,
    ) {
        for about in About::ALL {
            self.hear(about, node, block.word(about), vector, decoded_seq);
        }
    }

    /// The word of `node` about one thing, or that its block had none.
    pub(crate) fn hear(
        &self,
        about: About,
        node: NodeId,
        word: Option<Word>,
        vector: Option<&VersionVector>,
        decoded_seq: u64,
    ) {
        {
            let mut others = self.agreement(about).others.lock();
            *others.met.entry(node).or_default() |= vector.is_some();
            vector.into_iter().for_each(|vector| others.read(vector));
            if others.said.get(&node).is_none_or(|(at, _)| *at <= decoded_seq) {
                others.said.insert(node, (decoded_seq, word));
            }
        }
        self.weigh(about, Some(node));
    }

    /// [`Self::hear`] of the spent lives.
    #[cfg(test)]
    pub(crate) fn hear_spent_lives(
        &self,
        node: NodeId,
        word: Option<Word>,
        vector: Option<&VersionVector>,
        decoded_seq: u64,
    ) {
        self.hear(About::SpentLives, node, word, vector, decoded_seq);
    }

    /// Start the gate without its task ([`begin`]).
    #[doc(hidden)]
    pub fn begin_spent_lives_for_test(&self, engine: &Arc<Engine>) {
        begin(engine, self, None);
    }

    /// For whom this member waits before it drops spent lives; `None` where the gate was not started. Empty and not `dropped`
    /// for a moment only, until the answer is made anew.
    pub fn spent_lives_wait(&self) -> Option<SpentLivesWait> {
        let agreement = self.agreement(About::SpentLives);
        let started = agreement.started.get()?;
        let engine = started.engine.upgrade()?;
        let dropped = *agreement.word.lock() == Some(Word::Open);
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
                Some(Some(Word::Old)) => WaitsFor::KnowsOlderBuild,
                Some(Some(Word::Open | Word::Undecided))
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

    /// Make this member's answers anew: after each change of the member set, and as time goes.
    pub(crate) fn weigh_words(&self) {
        About::ALL.into_iter().for_each(|about| self.weigh(about, None));
    }

    /// Make this member's answer about one thing anew, and tell it where it has changed: also after each word. `speaker` is up
    /// and a member, whether gossip has brought it yet or not.
    fn weigh(&self, about: About, speaker: Option<NodeId>) {
        let agreement = self.agreement(about);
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
        let open = *word == Some(Word::Open);
        let now = decide(&peers, whole, open);
        if *word == Some(now) {
            return;
        }
        *word = Some(now);
        self.say(about, now);
        if open == (now == Word::Open) {
            return;
        }
        about.set(&engine, !open);
        agreement.changed.notify_one();
        about.tell(now, false);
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
                members.weigh_words();
                let written = kimmy_storage::blocking(|| {
                    About::ALL
                        .map(|about| about.write_down(&engine))
                        .into_iter()
                        .collect::<Result<Vec<_>, _>>()
                });
                if let Err(error) = written
                    && warned.is_none_or(|at| at.elapsed() >= WARN_EVERY)
                {
                    warn!(
                        %error,
                        "could not write down what this member has agreed on with the others (whether it drops the spent \
                         lives of merge states, and whether it writes which version an expiry ended), and trying again: \
                         until it is written, a restart begins with the answer before"
                    );
                    warned = Some(Instant::now());
                }
                let changed = About::ALL.map(|about| members.agreement(about).changed.notified());
                let [one, other] = changed;
                let _ = tokio::time::timeout(LOOK, async {
                    tokio::select! { () = one => {}, () = other => {} }
                })
                .await;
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
    let vector = engine.figure_vector();
    if let Err(error) = &vector {
        warn!(
            %error,
            "could not read who has written to this store: this member drops the spent lives of merge states, and writes which \
             version an expiry ended, only once another one does"
        );
    }
    for about in About::ALL {
        let agreement = members.agreement(about);
        let word = if about.is_done_by(engine) { Word::Open } else { Word::Undecided };
        agreement.word.lock().get_or_insert(word);
        if let Ok(vector) = &vector {
            agreement.others.lock().read(vector);
        }
        // Once: a loop that is started again in this process has the same engine.
        let started = Started {
            engine: Arc::downgrade(engine),
            store_read: vector.is_ok(),
            expected_members,
        };
        if agreement.started.set(started).is_ok() && word == Word::Open {
            about.tell(word, true);
        }
    }
    members.weigh_words();
}

#[cfg(test)]
#[path = "spent_lives_tests.rs"]
mod tests;
