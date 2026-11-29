//! What stands behind a write of this member's own that is held parked (ADR-148, amended): how
//! far each peer's replay has read, and the pages kept from where they stopped. Plain data, in
//! memory, cleared when the replay is armed; [`crate::catchup::CatchUp`] holds it.

use std::collections::BTreeMap;

use kimmy_core::{NodeId, OplogEntry, Stamp};

use crate::protocol::{MAX_BATCH, MAX_FRAME, ReplayStall};
use crate::transport::Via;

/// Where a range a peer has read ends.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Through {
    /// At this stamp, which is read.
    To(Stamp),
    /// Just below this stamp, which is not.
    Below(Stamp),
}

impl Through {
    fn stamp(self) -> Stamp {
        match self {
            Through::To(at) | Through::Below(at) => at,
        }
    }

    /// Whether `at` is no further than where the range ends.
    fn reaches(self, at: Stamp) -> bool {
        match self {
            Through::To(through) => at <= through,
            Through::Below(through) => at < through,
        }
    }

    fn further(self, other: Through) -> Through {
        // At one stamp, the range that reads it ends further than the one that stops below it.
        let key = |through: Through| (through.stamp(), matches!(through, Through::To(_)));
        if key(other) > key(self) { other } else { self }
    }
}

/// What one peer's replay has read of this member's own origin with nothing skipped: above `from`,
/// through `through`.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Vouch {
    from: Stamp,
    through: Through,
}

impl Vouch {
    /// The range `(from, through]`, or none where it holds nothing.
    pub(crate) fn new(from: Stamp, through: Through) -> Option<Vouch> {
        (through.stamp() > from).then_some(Vouch { from, through })
    }

    pub(crate) fn covers(&self, at: &Stamp) -> bool {
        self.from < *at && self.through.reaches(*at)
    }

    /// Take in a range read later: it extends this one where it starts no further than this one
    /// ends, and replaces it otherwise, since what lies in a gap was not read.
    pub(crate) fn merge(&mut self, later: Vouch) {
        if self.through.reaches(later.from) {
            self.through = self.through.further(later.through);
        } else {
            *self = later;
        }
    }
}

/// How the last try to apply what is kept of a peer's page ended, where it did not apply it all.
#[derive(Clone, Debug)]
pub(crate) enum LastTry {
    Stalled(ReplayStall),
    /// It failed on this member (`local`), or on what the entry is (not `local`).
    Failed {
        local: bool,
        error: String,
    },
}

impl std::fmt::Display for LastTry {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            LastTry::Stalled(why) => write!(f, "it stopped: {why:?}"),
            LastTry::Failed { local, error } => {
                let class = if *local { "local" } else { "entry" };
                write!(f, "it failed, class: {class}: {error}")
            }
        }
    }
}

/// What is kept of a peer's replay pages: the entries from the one a page stopped on, to be applied
/// by the function that applies a page, once that entry no longer stands behind a parked event.
/// **None of it is dropped until it is applied**, but for what is over the bounds of one page.
#[derive(Debug)]
pub(crate) struct KeptPage {
    /// By stamp, each with its encoded size.
    entries: BTreeMap<Stamp, (OplogEntry, usize)>,
    pub(crate) from: Stamp,
    pub(crate) scanned_to: Stamp,
    pub(crate) exhausted: bool,
    pub(crate) via: Via,
    pub(crate) last_try: Option<LastTry>,
}

/// The encoded size of one entry. One that cannot be encoded is counted as a whole frame, so that
/// it is kept alone.
fn encoded_size(entry: &OplogEntry) -> usize {
    bson::serialize_to_vec(entry).map_or(MAX_FRAME, |bytes| bytes.len())
}

impl KeptPage {
    /// What is kept of one page; `None` where `entries` is empty.
    pub(crate) fn new(
        entries: Vec<OplogEntry>,
        from: Stamp,
        scanned_to: Stamp,
        exhausted: bool,
        via: Via,
    ) -> Option<KeptPage> {
        if entries.is_empty() {
            return None;
        }
        let entries = entries
            .into_iter()
            .map(|entry| {
                let size = encoded_size(&entry);
                (entry.stamp, (entry, size))
            })
            .collect();
        let mut page = KeptPage { entries, from, scanned_to, exhausted, via, last_try: None };
        page.bound(MAX_BATCH, MAX_FRAME);
        Some(page)
    }

    /// The union, by stamp, with a page kept **later** than this one. What says where the union ends
    /// (`exhausted`, `scanned_to`, `via`) is the page that holds its highest entry, and the later
    /// one where both end at it.
    pub(crate) fn merge(&mut self, later: KeptPage) {
        self.merge_bounded(later, MAX_BATCH, MAX_FRAME);
    }

    fn merge_bounded(&mut self, later: KeptPage, entries: usize, bytes: usize) {
        if later.highest() >= self.highest() {
            self.exhausted = later.exhausted;
            self.scanned_to = later.scanned_to;
            self.via = later.via;
        }
        self.from = self.from.min(later.from);
        if later.last_try.is_some() {
            self.last_try = later.last_try;
        }
        self.entries.extend(later.entries);
        self.bound(entries, bytes);
    }

    /// Keep the lowest, those nearest the park, within the bounds; a page so cut does not reach the
    /// end of what its peer holds. One entry is always kept.
    fn bound(&mut self, entries: usize, bytes: usize) {
        let mut total = 0;
        let over = self
            .entries
            .iter()
            .enumerate()
            .find(|(n, (_, (_, size)))| {
                total += size;
                *n > 0 && (*n >= entries || total > bytes)
            })
            .map(|(_, (stamp, _))| *stamp);
        if let Some(first_over) = over {
            self.entries.split_off(&first_over);
            self.exhausted = false;
        }
    }

    fn highest(&self) -> Option<Stamp> {
        self.entries.last_key_value().map(|(stamp, _)| *stamp)
    }

    /// The first entry kept: where the page it came from stopped.
    pub(crate) fn first(&self) -> Option<Stamp> {
        self.entries.first_key_value().map(|(stamp, _)| *stamp)
    }

    pub(crate) fn len(&self) -> usize {
        self.entries.len()
    }

    /// The entries in stamp order, as the function that applies a page takes them.
    pub(crate) fn entries(&self) -> Vec<OplogEntry> {
        self.entries.values().map(|(entry, _)| entry.clone()).collect()
    }
}

/// Both stores, each under its own lock: held for one read, merge or clear, and never across a
/// call. The release of a parked write reads the ranges inside the writer's transaction.
#[derive(Default)]
pub(crate) struct BehindPark {
    vouches: parking_lot::Mutex<BTreeMap<NodeId, Vouch>>,
    kept: parking_lot::Mutex<BTreeMap<NodeId, KeptPage>>,
}

impl BehindPark {
    pub(crate) fn clear(&self) {
        self.vouches.lock().clear();
        self.kept.lock().clear();
    }

    pub(crate) fn read_behind(&self, peer: NodeId, range: Vouch) {
        self.vouches.lock().entry(peer).and_modify(|held| held.merge(range)).or_insert(range);
    }

    pub(crate) fn drop_range(&self, peer: NodeId) {
        self.vouches.lock().remove(&peer);
    }

    pub(crate) fn vouches(&self, peer: NodeId, at: &Stamp) -> bool {
        self.vouches.lock().get(&peer).is_some_and(|range| range.covers(at))
    }

    /// Keep a page that has just stopped: merged with what is kept of its peer, as the later one.
    pub(crate) fn keep(&self, peer: NodeId, page: KeptPage) {
        let mut kept = self.kept.lock();
        match kept.remove(&peer) {
            Some(mut held) => {
                held.merge(page);
                kept.insert(peer, held);
            }
            None => {
                kept.insert(peer, page);
            }
        }
    }

    /// Put back what was taken to be applied: **merged**, as the earlier one, with whatever was
    /// kept of the peer while it was out.
    pub(crate) fn put_back(&self, peer: NodeId, mut taken: KeptPage) {
        let mut kept = self.kept.lock();
        if let Some(since) = kept.remove(&peer) {
            taken.merge(since);
        }
        kept.insert(peer, taken);
    }

    pub(crate) fn take(&self, peer: NodeId) -> Option<KeptPage> {
        self.kept.lock().remove(&peer)
    }

    pub(crate) fn nothing_kept(&self) -> bool {
        self.kept.lock().is_empty()
    }

    /// Each peer with something kept, and the first entry of it.
    pub(crate) fn kept_firsts(&self) -> Vec<(NodeId, Stamp)> {
        self.kept
            .lock()
            .iter()
            .filter_map(|(peer, page)| page.first().map(|first| (*peer, first)))
            .collect()
    }

    /// What is kept, in words.
    pub(crate) fn describe_kept(&self) -> String {
        let kept = self.kept.lock();
        if kept.is_empty() {
            return "none".to_string();
        }
        kept.iter()
            .map(|(peer, page)| match &page.last_try {
                Some(last_try) => {
                    format!("{} from {peer}, whose last try: {last_try}", page.len())
                }
                None => format!("{} from {peer}, not tried yet", page.len()),
            })
            .collect::<Vec<_>>()
            .join("; ")
    }
}

#[cfg(test)]
mod tests {
    use kimmy_core::oplog::OpKind;
    use kimmy_core::{CollectionId, Epoch, Hlc};

    use super::*;

    fn at(ms: u64) -> Stamp {
        Stamp::new(Hlc::new(ms, 0), NodeId::from_bytes([1; 16]), Epoch::ZERO)
    }

    /// What is kept of one page that stopped, holding an entry at each of `entries`.
    fn page(entries: &[u64], exhausted: bool) -> KeptPage {
        let entries = entries
            .iter()
            .map(|ms| OplogEntry {
                stamp: at(*ms),
                kind: OpKind::Insert,
                collection: CollectionId::derive("shop", "items"),
                doc_id: None,
                body: None,
                meta: None,
            })
            .collect::<Vec<_>>();
        let to = entries.last().expect("premise: a page with an entry").stamp;
        KeptPage::new(entries, at(1), to, exhausted, Via::Inbound).expect("premise: kept")
    }

    fn stamps(kept: &KeptPage) -> Vec<Stamp> {
        kept.entries().iter().map(|entry| entry.stamp).collect()
    }

    /// E28's first unit leg: over the bound, the lowest are kept, those nearest the park, and what is so cut does not
    /// reach the end of what the peer holds.
    #[test]
    fn a_union_over_the_bound_keeps_the_lowest_and_does_not_reach_the_end() {
        let mut kept = page(&[10, 30], true);
        kept.merge_bounded(page(&[20, 40], true), 2, usize::MAX);
        assert_eq!((stamps(&kept), kept.exhausted), (vec![at(10), at(20)], false));
        let mut by_bytes = page(&[10, 30], true);
        by_bytes.merge_bounded(page(&[20], true), usize::MAX, 1);
        assert_eq!(
            (stamps(&by_bytes), by_bytes.exhausted),
            (vec![at(10)], false),
            "one is always kept"
        );
    }

    /// E28's second unit leg: where both pages end at the union's highest entry, the later page says whether it is the
    /// end; a lower later page says nothing of it.
    #[test]
    fn where_both_pages_end_at_the_highest_entry_the_later_one_says_whether_it_is_the_end() {
        let mut kept = page(&[10, 30], true);
        kept.merge(page(&[20, 30], false));
        assert!(!kept.exhausted, "the later page's answer");
        let mut lower = page(&[10, 30], true);
        lower.merge(page(&[20], false));
        assert!(lower.exhausted, "a lower page says nothing of the end");
    }

    /// E28's third unit leg: what is put back after it was taken is merged with what was kept meanwhile.
    #[test]
    fn what_is_put_back_is_merged_with_what_was_kept_while_it_was_out() {
        let behind = BehindPark::default();
        let peer = NodeId::from_bytes([2; 16]);
        behind.keep(peer, page(&[10, 20], false));
        let taken = behind.take(peer).expect("premise: kept");
        behind.keep(peer, page(&[20, 30], true));
        behind.put_back(peer, taken);
        let kept = behind.take(peer).expect("premise: still kept");
        assert_eq!((stamps(&kept), kept.exhausted), (vec![at(10), at(20), at(30)], true));
    }
}
