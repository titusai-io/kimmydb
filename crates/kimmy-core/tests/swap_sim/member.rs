//! A member (`swapmodel5.py` 312-355) and its local operations: the clients' view, the `$out` writer.
//! The rest of `Member` lives in `register.rs` (the register and the flip machinery), `apply.rs` (apply),
//! `loss.rs` (loss records), `relay.rs` (the product's relay) and, in phase B, `snapshot.rs`.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};

use crate::coverage::{CoverageOf, PrefixCoverage, VectorCoverage};
use crate::entry::*;
use crate::omap::{OMap, OSet};
use crate::snapshot::Join;
use crate::world::{Policy, World};
use kimmy_core::merge_state::MergeState;
use std::rc::Rc;

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum DocOp {
    Insert,
    Update,
    Delete,
}

/// A D10 refusal episode (`swapmodel6a.py` `refusal_cause`): a member refusing writes because of one register event, from its first
/// refused write until its served physical is no longer superseded by that event.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Episode {
    pub start: i64,
    pub last: i64,
    pub n: u32,
    pub end: Option<i64>,
    pub end_q: bool,
    /// the first refusal was on an event held as information (known, not covered); else covered and not yet visible
    pub info: bool,
    pub cover: Option<i64>,
    pub cover_q: bool,
}

#[derive(Clone)]
pub struct Member {
    pub id: usize,
    pub name: String,
    pub skew: i64,
    pub hlc: i64,
    /// `held`: the entries taken (the coverage claim, including whatever a snapshot grant adds)
    pub cv: PrefixCoverage,
    /// B2: the product's coverage, a per-origin maximum raised by Raise / InWindow / a grant, never by Hold (read when
    /// `World::vector_cov`)
    pub vc: VectorCoverage,
    /// the apply in progress is under `Position::Hold` (it raises no vector): set by the hold routes around `take`
    pub pos_hold: bool,
    /// the entry a `take_hold` is delivering now (the model's `_holding`): its own removal from `appended` is not counted
    pub holding: Option<EntryId>,
    /// the end-of-run delivery's shortcut witnessed an entry here that no live member appended (`take_quiesce`)
    pub quiesce_witnessed: bool,
    /// H-Q6-L1's repair ledger (an emulation: the product's `repair_ledger.rs` is not modelled): the held marks a Definitions repair is
    /// planned for, and the marks released since (a released mark's repair is retired, never planned again)
    pub repairs_planned: std::collections::BTreeSet<EntryId>,
    pub repairs_retired: std::collections::BTreeSet<EntryId>,
    /// `m-repair-replanned` (copied from the flags by the L1 scenario)
    pub f_replanned: bool,
    pub phys: OMap<String, Phys>,
    /// the valid bind / lcreate / ldrop entries held, and the same sorted by stamp
    pub events: OSet<EntryId>,
    pub evl: Vec<EntryId>,
    /// physical -> birth stamp (M1: one birth per physical, the stamp of its own event)
    pub bmap: HashMap<String, Stamp>,
    pub creates: HashMap<String, EntryRef>,
    pub abandoned: HashSet<String>,
    /// the visible event; `None` is the identity
    pub cur: Option<EntryRef>,
    /// the records in this member's state (their events are emitted)
    pub loss: OMap<LKey, Body>,
    /// received records whose write's physical is not buried here yet
    pub loss_pending: OMap<LKey, Body>,
    pub loss_phys: HashMap<LKey, String>,
    /// `field` with `K`: the keys refused at entry (outranked by `K` held keys) and the records evicted past `K`
    pub k_refused: usize,
    pub k_evicted: usize,
    /// the keys this member evicted, read only by the mutant `m-field-k-evicted-reenters`
    pub evicted_ever: HashSet<LKey>,
    /// the entries this member appended: the only ones it serves onward
    pub appended: BTreeSet<EntryId>,
    /// (phys, key, stamp) of page records held as an unfinished join's state, out of position
    pub held_records: HashSet<(String, u32, Stamp)>,
    /// ADR-224: origin -> hlc below which this member holds history only as a completed snapshot's state
    pub state_held: HashMap<usize, i64>,
    /// m-snap-delete-bare: snapshot tombstones held without an entry
    pub bare_state: HashSet<(String, u32, Stamp)>,
    /// document entries taken as entries (not as snapshot state)
    pub recv_entry: HashSet<EntryId>,
    /// (key, stamp) of a lost write -> events emitted at this member
    pub events_emitted: HashMap<HeadKey, u32>,
    pub hist_kept: HashSet<EntryId>,
    /// own writes + entries applied while the physical was alive + (retain_history) entries judged history
    pub dochist: OSet<EntryId>,
    /// `field`: the merge state of a retained page version (a version a snapshot page carried for a physical that is buried
    /// here, or that was rebuilt as an entry): evaluated cell by cell by D11 (design note 1.4, ASSUMED)
    pub page_states: HashMap<EntryId, Rc<MergeState>>,
    pub pend_tombs: BTreeMap<String, Stamp>,
    pub deferred: Vec<EntryRef>,
    pub learned: HashMap<String, i64>,
    pub join: Option<Join>,
    /// `stale_src_bug`: the source of the last `snapshot_begin` call, whether or not it was refused
    pub snap_src_stale: Option<usize>,
    /// placeholders of a superseded join, carried into the fresh pull (see `supersede_join`)
    pub carry_created: BTreeSet<String>,
    /// rule B: a register event known but not yet covered (information: it takes no effect)
    pub info: OMap<EntryId, EntryRef>,
    /// 6r rule B for records: a loss entry held ahead of its position: information, not in the state, until covered
    pub loss_info: OMap<EntryId, EntryRef>,
    /// the hold route: non-document entries held out of position (known, not appended; `promote_oop` appends them in position)
    pub held_oop: OSet<EntryId>,
    /// D10 refusal episodes, by the event that supersedes the served physical
    pub refusal_eps: OMap<EntryId, Episode>,
    pub vanished: bool,
    pub refused: u32,
    pub inv: BTreeSet<&'static str>,
    /// the step check (the reviewer's `backcheck.py`): kept apart from `inv`, which the differential compares with the
    /// model's, and added to the run's invariants by `finish`
    pub step_inv: BTreeSet<&'static str>,
    pub flips: u32,
    pub last_served: String,
    /// every physical this member has ever served (HB-2's "has served"; `last_served` is only the latest)
    pub ever_served: BTreeSet<String>,
    /// entries of the scoped repair in progress whose versions are to be applied under Hold when it ends (`write_repair_marks`)
    pub repair_marks_pending: Vec<EntryId>,
    /// U1 (b2): a live peer refused this member's entries for their clock, until this member's own clock (world clock plus skew)
    /// reaches this value: set by the scenario layer when a window is refused, as the pusher does on a `Pushed` reply
    pub own_refused_until: Option<i64>,
}

impl Member {
    pub fn new(id: usize, name: &str, skew: i64) -> Self {
        let mut phys = OMap::new();
        phys.insert(L.to_string(), Phys::new(PKind::Id));
        let mut bmap = HashMap::new();
        bmap.insert(L.to_string(), neg());
        Self {
            id,
            name: name.to_string(),
            skew,
            hlc: 0,
            cv: PrefixCoverage::new(),
            vc: VectorCoverage::new(),
            pos_hold: false,
            holding: None,
            quiesce_witnessed: false,
            repairs_planned: Default::default(),
            repairs_retired: Default::default(),
            f_replanned: false,
            phys,
            events: OSet::new(),
            evl: Vec::new(),
            bmap,
            creates: HashMap::new(),
            abandoned: HashSet::new(),
            cur: None,
            loss: OMap::new(),
            loss_pending: OMap::new(),
            loss_phys: HashMap::new(),
            k_refused: 0,
            k_evicted: 0,
            evicted_ever: HashSet::new(),
            appended: BTreeSet::new(),
            held_records: HashSet::new(),
            state_held: HashMap::new(),
            bare_state: HashSet::new(),
            recv_entry: HashSet::new(),
            events_emitted: HashMap::new(),
            hist_kept: HashSet::new(),
            dochist: OSet::new(),
            page_states: HashMap::new(),
            pend_tombs: BTreeMap::new(),
            deferred: Vec::new(),
            learned: HashMap::new(),
            join: None,
            snap_src_stale: None,
            carry_created: BTreeSet::new(),
            info: OMap::new(),
            loss_info: OMap::new(),
            held_oop: OSet::new(),
            refusal_eps: OMap::new(),
            vanished: false,
            refused: 0,
            inv: BTreeSet::new(),
            step_inv: BTreeSet::new(),
            flips: 0,
            last_served: L.to_string(),
            ever_served: BTreeSet::from([L.to_string()]),
            repair_marks_pending: Vec::new(),
            own_refused_until: None,
        }
    }

    // ---- clocks
    pub fn next_hlc(&mut self, w: &World) -> i64 {
        self.hlc = (self.hlc + 1).max(w.clock + self.skew);
        self.hlc
    }
    pub fn peek_hlc(&self, w: &World) -> i64 {
        (self.hlc + 1).max(w.clock + self.skew)
    }
    pub fn witness(&mut self, e: &Entry) {
        self.hlc = self.hlc.max(e.hlc);
    }

    /// The product routes' coverage (ASSUMED, design note phase G addition): an entry held out of position (`held_oop`) is not
    /// covered, as the servable vector skips the entries appended as state (`docs/oplog.md:473, 477`, `engine.rs:5630-5660`): the
    /// contiguous prefix of the origin's entries held and not held out of position.
    pub fn covers_servable(&self, w: &World, origin: usize, hlc: i64) -> bool {
        for &id in &w.by_origin[origin] {
            if w.ent(id).hlc > hlc {
                return true;
            }
            if !self.cv.has(id) || self.held_oop.contains(&id) {
                return false;
            }
        }
        true
    }

    /// Raise the product's vector (an apply under Raise or InWindow, a release, a grant).
    pub fn raise(&mut self, w: &World, id: EntryId) {
        let e = w.ent(id);
        self.vc.raise(e.origin, e.hlc);
    }

    /// Raise the vector to the end of the member's contiguous SERVABLE prefix of `origin` (covered and not held out of position):
    /// the vector never passes a hold, whatever was released above it (the model's `covers` has the same shape).
    ///
    /// The harness raises the vector only over the servable prefix; the product raises at release and (after the held-gap fix) drops
    /// superseded covered marks; these are equivalent ONLY under the invariant that a sender omits an entry from a window only when
    /// it witnessed it as superseded.
    pub fn raise_servable(&mut self, w: &World, origin: usize) {
        let mut top = -1;
        for &x in &w.by_origin[origin] {
            if !self.cv.has(x) || self.held_oop.contains(&x) {
                break;
            }
            top = w.ent(x).hlc;
        }
        if top >= 0 {
            self.vc.raise(origin, top);
        }
    }

    /// The step check of B2: the vector and the prefix agree, at every entry of every origin: the vector covers exactly the entries
    /// of the member's contiguous servable prefix (an entry held out of position is not in it). Returns the first origin where they
    /// disagree.
    pub fn vector_prefix_disagreement(&self, w: &World) -> Option<usize> {
        for (o, lst) in w.by_origin.iter().enumerate() {
            let mut i = self.cv.prefix_len(w, o);
            for &h in self.held_oop.iter() {
                if w.ent(h).origin == o
                    && let Ok(j) = lst.binary_search_by_key(&w.ent(h).hlc, |&x| w.ent(x).hlc)
                {
                    i = i.min(j);
                }
            }
            let v = self.vc.max_of(o);
            let low_ok = i == 0 || v >= w.ent(lst[i - 1]).hlc;
            let high_ok = i == lst.len() || v < w.ent(lst[i]).hlc;
            if !(low_ok && high_ok) {
                return Some(o);
            }
        }
        None
    }

    /// H-Q6-V1: the `AskVersions` reply: the member's servable vector (OPLOG_VERSIONS), which a held entry does not raise.
    /// `m-askversions-counts-held` counts the entries held out of position as well.
    pub fn ask_versions(&self, w: &World) -> std::collections::BTreeMap<usize, i64> {
        let mut v = std::collections::BTreeMap::new();
        for o in 0..w.by_origin.len() {
            let mut h = self.vc.max_of(o);
            if w.f.fm_askversions_held {
                for &i in self.held_oop.iter() {
                    if w.ent(i).origin == o {
                        h = h.max(w.ent(i).hlc);
                    }
                }
            }
            if h >= 0 {
                v.insert(o, h);
            }
        }
        v
    }

    /// H-Q6-L1: plan a Definitions repair for every held mark that has none and whose mark was not released; returns how many were
    /// planned now. A release retires the mark's repair (`retire_repair`). `m-repair-replanned`: the planner reads its own open
    /// plans as outstanding marks and does not consult the retired set.
    pub fn plan_definition_repairs(&mut self) -> usize {
        let mut n = 0;
        let marks: Vec<EntryId> = if self.f_replanned {
            self.held_oop.iter().copied().chain(self.repairs_retired.iter().copied()).collect()
        } else {
            self.held_oop.iter().copied().collect()
        };
        for i in marks {
            if self.repairs_planned.contains(&i)
                || (!self.f_replanned && self.repairs_retired.contains(&i))
            {
                continue;
            }
            self.repairs_planned.insert(i);
            n += 1;
        }
        n
    }

    /// A held mark is released: its planned repair is retired.
    pub fn retire_repair(&mut self, i: EntryId) {
        if self.repairs_planned.remove(&i) {
            self.repairs_retired.insert(i);
        }
    }

    /// DF: holds the entry in a way the product would (served, retained, held out of position or as information); a witnessed-only
    /// entry is covered but not held
    pub fn holds_strict(&self, id: EntryId) -> bool {
        self.appended.contains(&id)
            || self.dochist.contains(&id)
            || self.held_oop.contains(&id)
            || self.info.contains_key(&id)
            || self.loss_info.contains_key(&id)
    }
    pub fn holds(&self, id: EntryId) -> bool {
        self.cv.has(id)
    }
    pub fn covers(&self, w: &World, origin: usize, hlc: i64) -> bool {
        if w.vector_cov {
            return self.vc.covers(w, origin, hlc);
        }
        if w.held_uncovered && !self.held_oop.is_empty() {
            return self.covers_servable(w, origin, hlc);
        }
        self.cv.covers(w, origin, hlc)
    }
    pub fn covers_past(&self, w: &World, origin: usize, hlc: i64) -> bool {
        if w.vector_cov {
            return self.vc.covers_past(w, origin, hlc);
        }
        if w.held_uncovered && !self.held_oop.is_empty() {
            // the witness above `hlc` is a COVERED entry: an entry held out of position raises no vector (FIX-1; HB-2's two-replay
            // sub-case, seeds 101 and 730: a held entry was the D9 safety net's witness, so the member orphan-buried a stage that
            // a fresh replica, which never covers the held entry, keeps)
            return self.covers_servable(w, origin, hlc)
                && w.by_origin[origin].iter().any(|&id| {
                    w.ent(id).hlc > hlc
                        && self.cv.has(id)
                        && (w.f.fm_held_witness || !self.held_oop.contains(&id))
                });
        }
        self.cv.covers_past(w, origin, hlc)
    }

    // ---- local operations (the clients' view)
    pub fn local_doc(&mut self, w: &mut World, key: u32, op: DocOp) -> Option<EntryRef> {
        if self.vanished {
            return None;
        }
        if w.policy == Policy::Field {
            return self.local_doc_field(w, key, op);
        }
        let s = self.serving()?;
        if let Some(cause) = self.refusal_cause(w, &s) {
            self.refused += 1;
            w.stats.bump("refused");
            w.stats.bump(&format!("refused_{cause}"));
            return None;
        }
        let p = self.phys.get(&s).expect("the served physical exists");
        if !p.alive {
            return None;
        }
        let cur = p.docs.get(&key).cloned();
        let live = cur.as_ref().is_some_and(|v| v.body.is_some());
        let mark = format!("{}:{}", self.name, w.clock);
        let (body, opk): (Body, Opk) = match op {
            DocOp::Insert => {
                if live {
                    return None;
                }
                (Some(std::rc::Rc::new(vec![mark])), Opk::Insert)
            }
            DocOp::Update => {
                if !live {
                    return None;
                }
                let mut b: Vec<String> = cur.unwrap().body.unwrap().as_ref().clone();
                b.push(mark);
                (Some(std::rc::Rc::new(b)), Opk::Replace)
            }
            DocOp::Delete => {
                if !live {
                    return None;
                }
                (None, Opk::Delete)
            }
        };
        let pend = self.pending(w);
        let sup = self.first_superseding(w, &s).is_some();
        if self.info_superseding(w, &s).is_some() {
            w.stats.bump("accepted_while_info_superseded"); // D10 refuses before this point: now an invariant (N6)
            self.inv.insert("write_accepted_while_info_superseded");
        }
        let h = self.next_hlc(w);
        let e = w.record(Entry::new(self.id, h, Kind::Doc).phys(&s).doc(key, body, opk), true);
        if pend {
            w.pend_acked.insert(e.idx);
            w.stats.bump("accepted_while_pending");
        }
        if sup {
            w.sup_acked.insert(e.idx);
            w.stats.bump("accepted_while_superseded");
            self.inv.insert("write_accepted_while_superseded");
        }
        w.stats.bump("client_writes");
        w.note(format!(
            "{} write {}{}",
            self.name,
            e,
            if sup { " (SUPERSEDED, known)" } else { "" }
        ));
        self.take(w, &e);
        self.dochist.insert(e.idx); // the origin holds every write it made
        Some(e)
    }

    /// `local_doc` under the `field` policy: the write is made by a `merge_state::Writer` around the document's state with
    /// the harness member's stamp; the entry carries the writer's whole state after the write. Insert writes the register
    /// `v`; an update is a `$set` of `v` (append a mark) or an `$inc` of the counter `n`, chosen by the clock; a delete
    /// is a document delete.
    fn local_doc_field(&mut self, w: &mut World, key: u32, op: DocOp) -> Option<EntryRef> {
        let s = self.serving()?;
        if let Some(cause) = self.refusal_cause(w, &s) {
            self.refused += 1;
            w.stats.bump("refused");
            w.stats.bump(&format!("refused_{cause}"));
            return None;
        }
        let p = self.phys.get(&s).expect("the served physical exists");
        if !p.alive {
            return None;
        }
        let cur = p.docs.get(&key).cloned();
        let live = cur.as_ref().is_some_and(|v| v.body.is_some());
        match op {
            DocOp::Insert if live => return None,
            DocOp::Update | DocOp::Delete if !live => return None,
            _ => {}
        }
        let pend = self.pending(w);
        let sup = self.first_superseding(w, &s).is_some();
        if self.info_superseding(w, &s).is_some() {
            w.stats.bump("accepted_while_info_superseded");
            self.inv.insert("write_accepted_while_info_superseded");
        }
        let h = self.next_hlc(w);
        let mark = format!("{}:{}{}", self.name, w.clock, ".".repeat(w.value_pad));
        let counter = w.field_counters && (w.clock + self.id as i64) % 2 == 1;
        let st = crate::field::local_write(
            self.id,
            cur.as_ref().and_then(|v| v.state.as_ref()),
            op,
            h,
            &mark,
            &w.fopts,
            counter,
        );
        let st = match st {
            Ok(Some(st)) => st,
            Ok(None) => return None,
            Err(_) => {
                // the stamp is not above something the document's state has merged: the HLC rule (witness, no tick) is meant to
                // make this impossible; it is counted and the run fails on it
                w.stats.bump("field_stamp_refused");
                return None;
            }
        };
        let opk = match op {
            DocOp::Insert => Opk::Insert,
            DocOp::Update => Opk::Replace,
            DocOp::Delete => Opk::Delete,
        };
        let mut e = Entry::new(self.id, h, Kind::Doc).phys(&s).doc(
            key,
            crate::field::body_of(&st, &w.fopts),
            opk,
        );
        e.fstate = Some(st);
        let e = w.record(e, true);
        if pend {
            w.pend_acked.insert(e.idx);
            w.stats.bump("accepted_while_pending");
        }
        if sup {
            w.sup_acked.insert(e.idx);
            w.stats.bump("accepted_while_superseded");
            self.inv.insert("write_accepted_while_superseded");
        }
        w.stats.bump("client_writes");
        w.note(format!(
            "{} write {}{}",
            self.name,
            e,
            if sup { " (SUPERSEDED, known)" } else { "" }
        ));
        self.take(w, &e);
        self.dochist.insert(e.idx);
        Some(e)
    }

    pub fn local_ldrop(&mut self, w: &mut World) -> Option<EntryRef> {
        if self.vanished {
            return None;
        }
        let s = self.serving()?;
        let h = self.next_hlc(w);
        let e = w.record(Entry::new(self.id, h, Kind::Ldrop).phys(&s), true);
        w.stats.bump("ldrop");
        w.note(format!("{} ldrop {} (viewing {})", self.name, e.hlc, s));
        self.take(w, &e);
        Some(e)
    }

    /// M1: a recreate makes a NEW physical named by its own event, birth = the event's stamp, no id reuse.
    pub fn local_lcreate(&mut self, w: &mut World) -> Option<EntryRef> {
        if self.vanished || self.serving().is_some() {
            return None;
        }
        let h = self.next_hlc(w);
        let name = if w.f.recreate_reuse {
            self.last_served.clone()
        } else {
            format!("R.{}.{}", self.name, h)
        };
        let e = w.record(
            Entry::new(self.id, h, Kind::Lcreate)
                .phys(&name)
                .extra(Extra::Phys(self.last_served.clone())),
            true,
        );
        w.stats.bump("lcreate");
        w.note(format!("{} lcreate {} -> {}", self.name, e.hlc, name));
        self.take(w, &e);
        Some(e)
    }

    // ---- the $out writer
    pub fn start_out(
        &mut self,
        w: &mut World,
        keys: Vec<u32>,
        kind: JobKind,
        bind_step: i64,
    ) -> Job {
        let h0 = self.next_hlc(w);
        let stage = format!("S.{}.{}", self.name, h0);
        let dl = h0 + w.d;
        let mut c = Entry::new(self.id, h0, Kind::Create).phys(&stage).dl(dl);
        c.merge_policy = Some(w.policy);
        let c = w.record(c, true);
        self.take(w, &c);
        let mut recs: Vec<(u32, Stamp)> = Vec::new();
        for &k in &keys {
            let h = self.next_hlc(w);
            let body = Some(std::rc::Rc::new(vec![format!("out:{}:{}", self.name, h0)]));
            let mut row =
                Entry::new(self.id, h, Kind::Doc).phys(&stage).doc(k, body, Opk::Insert).staging();
            if w.policy == Policy::Field {
                // a staged row is an insert into an empty state; its register `v` carries the mark
                let mark = format!("out:{}:{}", self.name, h0);
                let st = crate::field::local_write(
                    self.id,
                    None,
                    DocOp::Insert,
                    h,
                    &mark,
                    &w.fopts,
                    false,
                )
                .expect("a stamp above an empty state")
                .expect("a staged insert");
                row.body = crate::field::body_of(&st, &w.fopts);
                row.fstate = Some(st);
            }
            let e = w.record(row, true);
            w.stage_docs.entry(stage.clone()).or_default().push(e.idx);
            recs.push((k, e.stamp));
            self.take(w, &e);
        }
        w.note(format!("{} stages {} dl={} writer={:?}", self.name, stage, dl, kind));
        Job { writer: self.id, keys, kind, bind_step, stage, dl, digest: recs }
    }

    /// m4: the writer's abandonment of its unbound stage (request failure / restart scan): an ordinary entry.
    pub fn abandon_stage(&mut self, w: &mut World, stage: &str) {
        let h = self.next_hlc(w);
        let e = w.record(Entry::new(self.id, h, Kind::Abandon).phys(stage), true);
        w.stats.bump("abandon_entries");
        w.note(format!("{} abandons {}", self.name, stage));
        self.take(w, &e);
    }

    /// `live_members`: how many members are not vanished (the model keeps at least one alive).
    pub fn do_bind(
        &mut self,
        w: &mut World,
        job: &mut Job,
        live_members: usize,
    ) -> Option<EntryRef> {
        if self.vanished {
            return None;
        }
        if job.kind == JobKind::Vanish && live_members <= 1 {
            job.kind = JobKind::CrashAbandon; // a cluster with no live member has no one to report
        }
        if job.kind == JobKind::Vanish {
            self.vanished = true;
            w.stats.bump("writer_vanished");
            w.note(format!(
                "{} VANISHES after staging {} (no abandon, never writes again)",
                self.name, job.stage
            ));
            return None;
        }
        if job.kind == JobKind::CrashAbandon {
            w.stats.bump("writer_crashed");
            let st = job.stage.clone();
            self.abandon_stage(w, &st);
            return None;
        }
        if job.kind == JobKind::Good && self.peek_hlc(w) > job.dl {
            w.stats.bump("writer_refused_late_bind");
            w.note(format!("{} refuses to bind {}: past its deadline", self.name, job.stage));
            let st = job.stage.clone();
            self.abandon_stage(w, &st);
            return None;
        }
        let h = self.next_hlc(w);
        let mut digest = job.digest.clone();
        digest.sort();
        let b = w.record(
            Entry::new(self.id, h, Kind::Bind)
                .phys(&job.stage)
                .dl(job.dl)
                .extra(Extra::Digest(digest)),
            true,
        );
        if !w.valid(&b) {
            w.stats.bump("invalid_binding");
        }
        w.note(format!("{} binds {} at {} valid={}", self.name, job.stage, b.hlc, w.valid(&b)));
        self.take(w, &b);
        Some(b)
    }
}

/// Unit 14 (`JobKind::Foreign`, drawn only under `Cfg::foreign_bind`): a member other than the job's writer, that holds the stage's creation and whose next stamp
/// is at or below the stage's deadline, mints a binding of the stage in flight (one random draw, only for this kind). Returns the binding, or `None` when no member
/// qualifies. The job's own writer then binds as a `Good` job does: the job's kind is changed here, so every later `do_bind` check sees a `Good` job.
pub fn mint_foreign_bind(ms: &mut [Member], w: &mut World, job: &mut Job) -> Option<EntryRef> {
    debug_assert_eq!(job.kind, JobKind::Foreign);
    job.kind = JobKind::Good;
    let cands: Vec<usize> = (0..ms.len())
        .filter(|&i| {
            i != job.writer
                && !ms[i].vanished
                && ms[i].creates.contains_key(&job.stage)
                && ms[i].peek_hlc(w) <= job.dl
        })
        .collect();
    if cands.is_empty() {
        return None;
    }
    let x = cands[w.rng.below(cands.len())];
    let h = ms[x].next_hlc(w);
    let mut digest = job.digest.clone();
    digest.sort();
    let b = w.record(
        Entry::new(x, h, Kind::Bind).phys(&job.stage).dl(job.dl).extra(Extra::Digest(digest)),
        true,
    );
    w.stats.bump("foreign_bind_minted");
    w.note(format!("{} mints a FOREIGN binding of {} at {}", ms[x].name, job.stage, b.hlc));
    ms[x].take(w, &b);
    Some(b)
}
