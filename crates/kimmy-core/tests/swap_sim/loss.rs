//! Loss records (`swapmodel5.py` 694-752): minting, the F3 deferral of received records, the member-local event.

use crate::coverage::CoverageOf;
use crate::entry::*;
use crate::member::Member;
use crate::world::World;

/// The records of one document's `K` window: one cell of each lost write before a second of any (the oracle's rule,
/// `out_loss_oracle::window`: a write's cells are its places in the order of the path ids, the whole document `None` first).
fn window_of(keys: &[LKey], kk: usize, oldest_first: bool) -> Vec<LKey> {
    if oldest_first {
        // MUTANT (`m-field-k-drop-newest`): the window keeps the oldest writes
        let all: Vec<_> = keys.iter().map(|k| (std::cmp::Reverse(k.stamp), k.path)).collect();
        let kept = kimmy_core::out_loss_oracle::window(&all, kk);
        return keys
            .iter()
            .filter(|k| kept.contains(&(std::cmp::Reverse(k.stamp), k.path)))
            .copied()
            .collect();
    }
    let all: Vec<_> = keys.iter().map(|k| (k.stamp, k.path)).collect();
    let kept = kimmy_core::out_loss_oracle::window(&all, kk);
    keys.iter().filter(|k| kept.contains(&(k.stamp, k.path))).copied().collect()
}

impl Member {
    pub fn report(&mut self, w: &mut World, key: u32, stamp: Stamp, body: Body, phys: &str) {
        self.report_path(w, key, None, stamp, body, phys);
    }

    /// `field`: the loss record of one lost cell (a head candidate): key `(_id, path, loser stamp)`, the value cut at 64 B.
    pub fn report_cell(&mut self, w: &mut World, key: u32, c: &crate::field::LateCell, phys: &str) {
        let path = c.path.as_ref().map(|p| w.path_id(p));
        self.report_path(w, key, path, c.stamp, crate::field::record_body(&c.value), phys);
    }

    pub fn report_path(
        &mut self,
        w: &mut World,
        key: u32,
        path: Option<u16>,
        stamp: Stamp,
        body: Body,
        phys: &str,
    ) {
        let f = w.f;
        if f.no_loss {
            return;
        }
        let mut k = if f.loss_key_collapse {
            LKey { key, path, stamp: None, minter: None }
        } else {
            LKey::at(key, path, stamp)
        };
        if f.record_per_minter {
            k = LKey { key, path, stamp: Some(stamp), minter: Some(self.id) }; // MUTANT: the minter is part of the key
        }
        if self.loss.contains_key(&k) || (f.pending_dedup && self.loss_pending.contains_key(&k)) {
            return;
        }
        if self.outranked(w, &k) {
            // `K` held keys of the document outrank the cell: they are entries every member will hold, so it is refused there too
            self.k_refused += 1;
            return;
        }
        if self.vanished {
            return; // a vanished writer never writes again: a record IS an entry (Q7 D10), so it makes none
        }
        self.enter_loss(w, k, body.clone());
        self.loss_phys.insert(k, phys.to_string());
        if let Some(s) = self.serving()
            && let Some(sp) = self.phys.get(&s)
            && sp.alive
            && sp.docs.get(&key).is_some_and(|c| c.stamp == stamp)
        {
            self.inv.insert("report_minted_for_served_write");
        }
        // M4: an ordinary entry of the reporter's own origin, above everything it has witnessed, appended to the
        // end of its own sequence, so inside its coverage prefix (m-loss-outside-prefix: v2.1)
        let h = self.next_hlc(w);
        let mut e = Entry::new(self.id, h, Kind::Loss).extra(Extra::Phys(phys.to_string()));
        e.lkey = Some(k);
        e.body = body;
        let e = w.record(e, !f.loss_outside_prefix);
        self.cv.add(e.idx);
        self.vc.add(e.idx);
        self.raise(w, e.idx);
        self.appended.insert(e.idx);
        w.stats.bump("loss_records_made");
        if !f.loss_outside_prefix {
            w.stats.bump("loss_records_inside_prefix");
        }
        w.note(format!("{} records loss ({}, {})", self.name, key, hlc_of(&stamp)));
    }

    /// v3fix (F3): a record is an ordinary entry and replicates, but it enters this member's state (and emits its
    /// outReplaced event) only once the physical of the lost write is buried HERE.
    pub fn merge_loss(&mut self, w: &mut World, k: LKey, body: Body, phys: &str) {
        if self.loss.contains_key(&k) {
            return;
        }
        self.loss_phys.insert(k, phys.to_string());
        if w.f.defer_received && !self.buried_here(phys) {
            if !self.loss_pending.contains_key(&k) {
                self.loss_pending.insert(k, body);
            }
            w.stats.bump("records_deferred_while_served");
            return;
        }
        self.enter_loss(w, k, body);
        self.loss_pending.remove(&k);
    }

    /// A record first enters this member's state: its outReplaced event is emitted, once per record key. With `K`, a key that `K`
    /// held keys of its document outrank is refused (no row, no event, counted), and one that enters evicts the least past `K`.
    pub fn enter_loss(&mut self, w: &World, k: LKey, body: Body) {
        if self.outranked(w, &k) {
            self.k_refused += 1;
            return;
        }
        self.loss.insert(k, body);
        *self.events_emitted.entry(k.head()).or_insert(0) += 1;
        self.evict_past_k(w, k);
    }

    /// `K` (`field` collections, ADR-272 decision 8, K of each kind): for one document, the records in effect are the window of `K` of
    /// the keys this member holds in effect: one cell of each lost write before a second of any, the newest writes first. Q7's records are not counted: they have a window of their own.
    /// Judged at entry, with nothing judged later: the keys held only grow, so a key `K` held keys outrank stays outranked.
    pub fn outranked(&self, w: &World, k: &LKey) -> bool {
        let Some(kk) = self.k_of(w) else { return false };
        if w.f.fm_k_evicted_reenters && self.evicted_ever.contains(k) {
            return false; // MUTANT (`m-field-k-evicted-reenters`): a key this member evicted enters again
        }
        let mut all: Vec<LKey> = self.loss.keys().filter(|o| o.key == k.key).copied().collect();
        all.push(*k);
        !window_of(&all, kk, w.f.fm_k_drop_newest).contains(k)
    }

    /// `K` for this run, where it applies.
    fn k_of(&self, w: &World) -> Option<usize> {
        let kk = w.k.filter(|_| w.policy == crate::world::Policy::Field)?;
        Some(if w.f.fm_k_plus_one { kk + 1 } else { kk }) // MUTANT `m-field-k-plus-one`
    }

    /// After `k` entered: evict the least of its document's records past `K`. No tombstone is kept: a key evicted here is outranked
    /// by `K` held keys, and stays so, so it is refused if it comes again.
    fn evict_past_k(&mut self, w: &World, k: LKey) {
        let Some(kk) = self.k_of(w) else { return };
        if w.f.fm_k_evicted_reenters && self.evicted_ever.contains(&k) {
            return; // MUTANT: the key that entered again evicts nothing
        }
        let ours: Vec<LKey> = self.loss.keys().filter(|o| o.key == k.key).copied().collect();
        let kept = window_of(&ours, kk, w.f.fm_k_drop_newest);
        for out in ours.into_iter().filter(|o| !kept.contains(o)) {
            self.loss.remove(&out);
            self.k_evicted += 1;
            self.evicted_ever.insert(out);
        }
    }

    pub fn buried_here(&self, phys: &str) -> bool {
        self.phys.get(phys).is_some_and(|p| !p.alive)
    }

    pub fn promote_pending(&mut self, w: &mut World) {
        let keys: Vec<LKey> = self.loss_pending.keys().copied().collect();
        for k in keys {
            if self.buried_here(&self.loss_phys[&k].clone()) {
                let b = self.loss_pending.remove(&k).unwrap();
                self.enter_loss(w, k, b);
            }
        }
    }
}
