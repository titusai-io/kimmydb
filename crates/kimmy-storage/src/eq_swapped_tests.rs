//! EQ's swapped names (ADR-272): fixed schedules of a stage, a binding, a drop and a recreation, and a stage's creator that lost
//! what it made, held to the register function and between members, and the collection tombstones of what has ended to the values
//! wanted of each member. And two plain rows the generated run leaves thin.
//!
//! **One entry here is built by hand, the binding** ([`World::bind`]): no product code writes one yet. Everything else is made by
//! a member's own operation.
//!
//! **A member parks an event** when it applies it with no window, which outside tests only its replay of its own lost entries does.
//! Behind an event it parked, such a batch stops: it takes nothing more of that origin, and a pull brings the rest in position.
//! [`World::replay`] COPIES that replay's choice of entries (`replay_apply`, in kimmy-cluster's transport). **The transport is not
//! run here**, nor are the writes a daemon makes as it starts, nor the daemon's restore guard, which a restored member of a
//! cluster with membership passes before it replays anything; and that a push may bring a lost entry first, in a window, where it
//! takes effect and never parks, is a race no test of storage runs.
//!
//! **Free delivery** ([`World::free`]) gives a member what one origin wrote before what another wrote below it, which no pull
//! does. **Arrivals are counted:** each row states what its deliveries brought, by kind of fact and by route, from what the
//! receivers' stores show, and one test holds every cell of that table to a row, to the one that only a seed fills, or to the
//! reason nothing reaches it.
//!
//! **Pins of single rows** are here, each beside its row: the ends of the worlds a scoped pull builds. A joiner that joins before a
//! late write is taken by the creator ([`World::end_with_the_creators_early_joiner`]) takes the write as history and is level.

use kimmy_core::{CollectionBind, Epoch, MergePolicy, Origin};
use redb::ReadableTable;

use super::super::Member;
use super::*;
use crate::RemovalTime;

#[path = "eq_f2_rows_tests.rs"]
mod f2_rows;

const STAGE: &str = "orders.__stg.a1";
/// The member that makes what is lost, and the member it reads it back from.
const CREATOR: usize = B as usize;
const HOLDER: usize = A as usize;

/// The stamps of the register events of `orders` that `e` holds: those in effect, and those parked.
fn register_of(e: &Engine) -> (Vec<Stamp>, Vec<Stamp>) {
    let txn = e.db().begin_read().unwrap();
    let in_effect = crate::register::timeline_read(&txn, DB, "orders").unwrap();
    let parked = crate::register::parked_read(&txn, DB, "orders").unwrap();
    let stamps = |events: &[(Stamp, RegisterEvent)]| -> Vec<Stamp> {
        events.iter().map(|(stamp, _)| *stamp).collect()
    };
    (stamps(in_effect.events()), stamps(parked.events()))
}

/// Whether `e`'s log holds the entry stamped `stamp` marked as never applied there (ADR-275). Read from the table.
fn marked(e: &Engine, stamp: &Stamp) -> bool {
    let txn = e.db().begin_read().unwrap();
    let table = txn.open_table(crate::tables::OPLOG_UNAPPLIED).unwrap();
    table.get(crate::codec::oplog_key(stamp).as_slice()).unwrap().is_some()
}

/// The one entry of `appended` of the kind `kind`.
fn the_one(appended: Vec<OplogEntry>, kind: OpKind) -> OplogEntry {
    let mut of_the_kind: Vec<OplogEntry> =
        appended.into_iter().filter(|entry| entry.kind == kind).collect();
    assert_eq!(of_the_kind.len(), 1, "premise: one {kind:?}: {of_the_kind:?}");
    of_the_kind.remove(0)
}

/// Members A, B and C, in which A has made `orders` and `items` and the others hold them, and the ledger of what they do.
struct World {
    cluster: Cluster,
    ledger: Ledger,
    /// What the deliveries the harness made brought. The model's own rounds of quiescence are not among them.
    tally: Tally,
}

impl World {
    /// Members that hold nothing, and nothing in the ledger.
    fn empty() -> World {
        World { cluster: Cluster::new(base()), ledger: Ledger::default(), tally: Tally::default() }
    }

    fn new() -> World {
        let mut world = World::empty();
        world.steps("A.create(orders)@110; A.create(items)@111; B<-A entries; C<-A entries");
        // the arrivals of a row are what it does, not what every row starts from
        world.tally = Tally::default();
        world
    }

    /// Count what member `m` holds that it did not hold in `before`, as a delivery of the way `by` that carried `brought`.
    fn arrived(&mut self, m: usize, before: &Holding, by: By, brought: &Brought) {
        let after = holding(self.cluster.e(m)).unwrap();
        observe(&self.ledger, before, &after, by, brought, &mut self.tally);
    }

    /// `to` takes `from`'s entries, by windows alone: a page taken in place of one fails.
    fn pull(&mut self, to: usize, from: usize) {
        let before = holding(self.cluster.e(to)).unwrap();
        let (mut taken, mut brought) = (JoinerLevel::default(), Brought::default());
        entries_bringing(self.cluster.e(to), self.cluster.e(from), &mut taken, &mut brought)
            .unwrap();
        assert_eq!(taken, JoinerLevel::default(), "premise: no page was taken for a window");
        self.arrived(to, &before, By::Window, &brought);
    }

    /// `to` takes pages from `from`: the whole database's, or with `scope` one collection's.
    fn paged(&mut self, to: usize, from: usize, scope: Option<CollectionId>) {
        let before = holding(self.cluster.e(to)).unwrap();
        let mut brought = Brought::default();
        let applied =
            pages_bringing(self.cluster.e(to), self.cluster.e(from), scope, &mut brought).unwrap();
        assert!(applied > 0, "premise: a page was applied");
        let by = if scope.is_some() { By::ScopedPull } else { By::WholePull };
        self.arrived(to, &before, by, &brought);
    }

    /// A free step ([`free_window`]): the next `n` entries of `origin` from `from` to `to`, `late` those of them `to` judges
    /// history.
    fn free(
        &mut self,
        to: usize,
        from: usize,
        origin: Origin,
        n: usize,
        late: &[Stamp],
    ) -> Vec<Stamp> {
        let before = holding(self.cluster.e(to)).unwrap();
        let (carried, _) =
            free_window(self.cluster.e(to), self.cluster.e(from), origin, n, late).unwrap();
        let stamps: Vec<Stamp> = carried.iter().map(|entry| entry.stamp).collect();
        let mut brought = Brought::default();
        brought.entries(&carried);
        self.arrived(to, &before, By::Free, &brought);
        stamps
    }

    /// A member that joins from member `source` by snapshot, its arrivals counted.
    fn joined(&mut self, source: usize) -> Joiner {
        let mut brought = Brought::default();
        let joiner =
            Joiner::join_bringing(self.cluster.base, self.cluster.e(source), &mut brought).unwrap();
        let after = holding(&joiner.engine).unwrap();
        observe(
            &self.ledger,
            &Holding::default(),
            &after,
            By::WholePull,
            &brought,
            &mut self.tally,
        );
        joiner
    }

    /// The members that have not taken what another member serves.
    fn members_behind(&self) -> Vec<String> {
        let mut behind = Vec::new();
        for m in 0..3 {
            let mine = self.cluster.e(m).witnessed_vector().unwrap();
            for n in (0..3).filter(|n| *n != m) {
                let theirs = self.cluster.e(n).version_vector().unwrap();
                if let Some(from) = mine.behind(&theirs) {
                    behind.push(format!(
                        "{} has not taken what {} serves, from {from:?}",
                        member_letter(m),
                        member_letter(n)
                    ));
                }
            }
        }
        behind
    }

    /// What would let a member left stuck pass as quiet: each member that has not taken what another serves
    /// ([`World::members_behind`]), and each note the model's own pulls made of a stop they could not pass. The model's
    /// quiescence ends when nothing moves any more, and a stuck member does not move.
    fn not_level(&self) -> Vec<String> {
        let stuck = self.cluster.notes.iter().filter(|note| note.contains("stuck")).cloned();
        self.members_behind().into_iter().chain(stuck).collect()
    }

    /// Every arrival the harness's deliveries brought in this world, and no other.
    fn assert_tally(&self, counts: Counts) {
        let wanted = Tally::of(counts);
        assert!(
            self.tally == wanted,
            "what arrived:\n{}\nthe row states:\n{}",
            self.tally.text(),
            wanted.text()
        );
    }

    fn origin_of(&self, m: usize) -> Origin {
        self.cluster.e(m).origin()
    }

    /// How far member `m` has witnessed `origin`.
    fn position(&self, m: usize, origin: Origin) -> Hlc {
        self.cluster.e(m).witnessed_vector().unwrap().get(origin)
    }

    /// The collection named `name` as member `m` holds it: its creation's `Hlc`.
    fn created_on(&self, m: usize, name: &str) -> Option<Hlc> {
        found(self.cluster.e(m).get_collection(DB, name), "get_collection")
            .unwrap()
            .map(|c| c.created)
    }

    fn tombstone_on(&self, m: usize, name: &str) -> Option<Stamp> {
        self.cluster.e(m).collection_dropped_at(CollectionId::derive(DB, name)).unwrap()
    }

    /// The facts a step of the model makes, however many.
    fn made_all(&mut self, schedule: &str) -> Vec<OplogEntry> {
        let before: BTreeSet<Stamp> = self.ledger.entries.keys().copied().collect();
        self.steps(schedule);
        self.ledger
            .entries
            .iter()
            .filter(|(stamp, _)| !before.contains(stamp))
            .map(|(_, (entry, _))| entry.clone())
            .collect()
    }

    fn steps(&mut self, schedule: &str) {
        for step in parse(schedule) {
            if let Step::Pull { to, from } = step.step {
                self.pull(to as usize, from as usize);
            } else {
                assert!(step.step.is_local(), "premise: a row delivers by entries alone: {step}");
                self.ledger.step(&mut self.cluster, step).unwrap();
            }
            self.cluster.finish_purges().unwrap();
        }
    }

    /// One step of the model that makes one fact; answers its entry.
    fn made(&mut self, schedule: &str) -> OplogEntry {
        let before: BTreeSet<Stamp> = self.ledger.entries.keys().copied().collect();
        self.steps(schedule);
        let mut new: Vec<OplogEntry> = self
            .ledger
            .entries
            .iter()
            .filter(|(stamp, _)| !before.contains(stamp))
            .map(|(_, (entry, _))| entry.clone())
            .collect();
        assert_eq!(new.len(), 1, "premise: {schedule} makes one fact: {new:?}");
        new.remove(0)
    }

    /// Something member `m` does that is no step of the model; answers what it appended.
    fn does(&mut self, m: usize, act: impl FnOnce(&Engine) -> Res<()>) -> Vec<OplogEntry> {
        self.ledger.authored(&mut self.cluster, m, false, |cluster| act(cluster.e(m))).unwrap()
    }

    /// The other two take what B holds.
    fn spread(&mut self) {
        self.steps("A<-B entries; C<-B entries");
    }

    /// B makes a stage of `orders`.
    fn stage(&mut self, t: u32) -> OplogEntry {
        self.stage_by(CREATOR, t)
    }

    /// Member `m` makes a stage of `orders`.
    fn stage_by(&mut self, m: usize, t: u32) -> OplogEntry {
        self.cluster.clock(m, t);
        let deadline = Hlc::new(self.cluster.base + u64::from(t) + 60_000, 0);
        let appended = self.does(m, |b| {
            b.create_stage(DB, STAGE, MergePolicy::Document, deadline)
                .map(drop)
                .map_err(|e| err("create_stage", e))
        });
        the_one(appended, OpKind::CreateCollection)
    }

    /// B binds its stage ([`World::bind_by`]).
    fn bind(&mut self, t: u32, stage: &OplogEntry) -> OplogEntry {
        self.bind_by(CREATOR, t, stage)
    }

    /// THE ONE HAND-BUILT ENTRY: a binding of the stage by its creator, member `m` (the node and epoch of the stage's
    /// creation), stamped inside the stage's deadline. It reaches its author in a window that carries it alone.
    fn bind_by(&mut self, m: usize, t: u32, stage: &OplogEntry) -> OplogEntry {
        let stamp = Stamp::new(
            Hlc::new(self.cluster.base + u64::from(t), 0),
            stage.stamp.node,
            stage.stamp.epoch,
        );
        assert!(stamp > stage.stamp, "premise: the binding is above the stage");
        let body = CollectionBind { db: DB.into(), name: "orders".into(), physical: STAGE.into() };
        let entry = OplogEntry {
            stamp,
            kind: OpKind::BindCollection,
            collection: CollectionId::derive(DB, "orders"),
            doc_id: None,
            body: Some(bson::serialize_to_vec(&body).unwrap()),
            meta: None,
        };
        let appended = self.does(m, |b| {
            deliver(b, &entry)?;
            b.advance_clock_past(&entry.stamp);
            Ok(())
        });
        assert_eq!(the_one(appended, OpKind::BindCollection).stamp, stamp, "premise");
        let (in_effect, parked) = register_of(self.cluster.e(m));
        assert!(
            in_effect.contains(&stamp) && parked.is_empty(),
            "premise: the author's binding is in effect: {in_effect:?}, parked {parked:?}"
        );
        entry
    }

    /// B writes two documents to what it serves and deletes the second, and the others take them: so that a physical holds a live
    /// row and a tombstone to compare. Answers the physical, and the three entries in the order they were made.
    fn write_what_is_served(&mut self, t: u32) -> (String, Vec<OplogEntry>) {
        let served = self.cluster.e(CREATOR).resolve(DB, "orders").unwrap();
        self.cluster.clock(CREATOR, t);
        let appended = self.does(CREATOR, |b| {
            for n in [1_i64, 2] {
                b.replace(&served.meta, &DocId::Int64(n), bson::doc! { "_id": n }, true)
                    .map_err(|e| err("replace", e))?;
            }
            b.delete_if(&served.meta, &DocId::Int64(2), None).map_err(|e| err("delete", e))?;
            Ok(())
        });
        assert_eq!(appended.len(), 3, "premise: two writes and a delete: {appended:?}");
        self.spread();
        (served.physical, appended)
    }

    /// A, B and C hold, of `physical`, the live document and the tombstone [`World::write_what_is_served`] left.
    fn assert_rows_held(&self, physical: &str) {
        let want = self.ledger.expected("orders");
        for m in 0..3 {
            let seen = view(Reader::Member(&self.cluster, m), "orders", &want).unwrap();
            let held = &seen.physicals[physical];
            assert!(
                held.rows.contains_key(&1) && held.tombstones.contains_key(&2),
                "premise: {} holds a live row and a tombstone of {physical}: {held:?}",
                member_letter(m)
            );
        }
    }

    fn backup(&self) -> Vec<u8> {
        let mut bytes = Vec::new();
        self.cluster.e(CREATOR).backup_to(&mut bytes, WalkScope::Background).unwrap();
        bytes
    }

    /// B is replaced by a restore of `backup`, opened as `Cluster::restart` opens a member, and is then a member that lost
    /// `lost`: the same node, a new epoch, and none of those entries.
    fn lose(&mut self, backup: &[u8], lost: &[&OplogEntry]) {
        let (node, epoch) = (self.cluster.e(CREATOR).node_id(), self.cluster.e(CREATOR).epoch());
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("kimmy.redb");
        let mut input = backup;
        crate::backup::restore(&path, &mut input).unwrap();
        let engine = Engine::open(&path).unwrap();
        model_clock(&engine, self.cluster.base);
        engine.reconcile_database_tombstones().unwrap();
        engine.reconcile_late_drops().unwrap();
        engine.finish_purges_now().unwrap();
        let restored = Member { _dir: dir, path, engine: Some(engine) };
        let old = std::mem::replace(&mut self.cluster.members[CREATOR], restored);
        old.engine.expect("the member is open").close().unwrap();
        let restored = self.cluster.e(CREATOR);
        assert_eq!(restored.node_id(), node, "premise: the restore keeps the node");
        assert_ne!(restored.epoch(), epoch, "premise: and opens a new epoch");
        for entry in lost {
            assert_eq!(entry.stamp.node, node, "premise: what is lost is B's own");
            assert!(
                !restored.has_oplog_entry(&entry.stamp).unwrap(),
                "premise: the restored member lacks the {:?}",
                entry.kind
            );
        }
    }

    /// What the transport's replay of a member's own origin applies (`replay_apply`, kimmy-cluster's transport.rs), COPIED: of
    /// the holder's entries, those of this member's node after the position its store had at open; its clock is moved past each;
    /// those its oplog does not hold are applied with no window. Requires that these are exactly `lost`; and that the batch stops
    /// at `stops_at`, behind an event it parked, or, with none, does not stop.
    fn replay(&mut self, lost: &[&OplogEntry], stops_at: Option<&OplogEntry>) {
        let before = holding(self.cluster.e(CREATOR)).unwrap();
        let mut brought = Brought::default();
        let member = self.cluster.e(CREATOR);
        let me = member.node_id();
        let from = Stamp::new(member.own_position_at_open(), me, Epoch::MAX);
        let own: Vec<OplogEntry> = entries_held(self.cluster.e(HOLDER))
            .unwrap()
            .into_iter()
            .filter(|entry| entry.stamp.node == me && entry.stamp > from)
            .collect();
        for entry in &own {
            member.advance_clock_past(&entry.stamp);
        }
        let taken: Vec<OplogEntry> = own
            .into_iter()
            .filter(|entry| !member.has_oplog_entry(&entry.stamp).unwrap())
            .collect();
        assert_eq!(
            taken.iter().map(|entry| entry.stamp).collect::<Vec<_>>(),
            lost.iter().map(|entry| entry.stamp).collect::<Vec<_>>(),
            "premise: the replay applies what was lost"
        );
        brought.entries(&taken);
        let outcome = member.apply_batch(&taken).unwrap();
        let stop = stops_at.map(|entry| entry.stamp);
        assert_eq!(
            (outcome.stopped(), outcome.stopped_at(), outcome.parked_stop),
            (stop.is_some(), stop, usize::from(stop.is_some())),
            "where the replay stops, and that a parked event is why: {outcome:?}"
        );
        member.finish_purges_now().unwrap();
        self.arrived(CREATOR, &before, By::Replay, &brought);
    }

    /// The replay asked again while it is stalled, as the transport asks. The parked event's entry is held, so what is lost is
    /// then only `left`: it stops at the first of it, and B is as it was.
    fn replay_while_stalled(&mut self, left: &[&OplogEntry]) {
        let before = self.state_of_b();
        self.replay(left, Some(left[0]));
        assert_eq!(self.state_of_b(), before, "the stalled replay changes nothing on B");
    }

    /// B's vectors, register, oplog and every name's view, as text.
    fn state_of_b(&self) -> String {
        let b = self.cluster.e(CREATOR);
        let oplog: Vec<Stamp> = entries_held(b).unwrap().iter().map(|entry| entry.stamp).collect();
        let views: Vec<View> = NAMES
            .into_iter()
            .map(|name| {
                view(Reader::Member(&self.cluster, CREATOR), name, &self.ledger.expected(name))
                    .unwrap()
            })
            .collect();
        format!(
            "servable {:?}\nwitnessed {:?}\nregister {:?}\noplog {oplog:?}\n{views:?}",
            b.version_vector().unwrap(),
            b.witnessed_vector().unwrap(),
            register_of(b)
        )
    }

    /// B's oplog holds none of `entries`.
    fn assert_left(&self, entries: &[&OplogEntry]) {
        for entry in entries {
            assert!(
                !self.cluster.e(CREATOR).has_oplog_entry(&entry.stamp).unwrap(),
                "the {:?} is left: {entry:?}",
                entry.kind
            );
        }
    }

    /// Those of `docs` under which B stores any record, live or a tombstone, in the collection named `collection`: read from the
    /// table itself, under no floor, and whether or not a collection of that name is held.
    fn records_under(&self, collection: &str, docs: &[i64]) -> Vec<i64> {
        let id = CollectionId::derive(DB, collection);
        let txn = self.cluster.e(CREATOR).db().begin_read().unwrap();
        let records = txn.open_table(crate::tables::DOCS).unwrap();
        docs.iter()
            .copied()
            .filter(|doc| {
                let key = crate::docs::doc_key(&DocId::Int64(*doc)).unwrap();
                records.get((id.0, key.as_slice())).unwrap().is_some()
            })
            .collect()
    }

    /// A member that joins from B now, while B holds an event parked.
    fn join_while_parked(&mut self) -> Joiner {
        let mut joiner = self.joined(CREATOR);
        joiner.seat = Seat::JoinerWhileParked;
        joiner
    }

    /// `events` are what B has parked, in stamp order: held as information, none in effect, and counted as left over.
    fn assert_parked(&self, events: &[&OplogEntry]) {
        let (in_effect, parked) = register_of(self.cluster.e(CREATOR));
        let stamps: Vec<Stamp> = events.iter().map(|event| event.stamp).collect();
        assert_eq!(parked, stamps, "parked: {events:?}");
        assert!(stamps.iter().all(|s| !in_effect.contains(s)), "none in effect: {in_effect:?}");
        let expected: Vec<(&str, Expected)> =
            NAMES.into_iter().map(|name| (name, self.ledger.expected(name))).collect();
        let wants: Vec<(&str, &Expected)> =
            expected.iter().map(|(name, want)| (*name, want)).collect();
        let left = leftovers(self.cluster.e(CREATOR), &wants).unwrap();
        let counted = format!("{} parked events", events.len());
        assert!(left.contains(&counted), "left over: {left:?}");
    }

    fn assert_released(&self, events: &[&OplogEntry]) {
        let (in_effect, parked) = register_of(self.cluster.e(CREATOR));
        assert!(
            events.iter().all(|event| in_effect.contains(&event.stamp)) && parked.is_empty(),
            "in effect: {in_effect:?}, parked {parked:?}"
        );
    }

    /// While B serves what a parked event supersedes it refuses a write to the name, and says the event is one it knows ahead of
    /// its position: the first such, `by`.
    fn assert_writes_refused(&self, by: &OplogEntry) {
        let answer = self.cluster.e(CREATOR).resolve_for_write(DB, "orders");
        assert!(
            matches!(
                &answer,
                Err(StorageError::NameSuperseded { event, parked: true, .. }) if *event == by.stamp
            ),
            "refused for the parked {:?}: {answer:?}",
            by.kind
        );
    }

    /// The physical B takes a write of `orders` to, or `None` where the name reads absent.
    fn written_to(&self) -> Option<String> {
        let answer = self.cluster.e(CREATOR).resolve_for_write(DB, "orders");
        found(answer, "resolve_for_write").unwrap().map(|resolved| resolved.physical)
    }

    /// The physical B serves for `orders`, or `None` where it serves nothing.
    fn served(&self) -> Option<String> {
        found(self.cluster.e(CREATOR).resolve(DB, "orders"), "resolve")
            .unwrap()
            .map(|resolved| resolved.physical)
    }

    /// Whether B holds the collection named `physical`.
    fn holds(&self, physical: &str) -> bool {
        found(self.cluster.e(CREATOR).get_collection(DB, physical), "get_collection")
            .unwrap()
            .is_some()
    }

    /// How far B has witnessed the origin `entry` was written under.
    fn witnessed_of(&self, entry: &OplogEntry) -> Hlc {
        self.cluster.e(CREATOR).witnessed_vector().unwrap().get(entry.stamp.origin())
    }

    /// One window from the holder to B as a pull that asks no marked range takes it: how many entries it carried, or `None`
    /// where B is behind on nothing and such a pull asks for nothing.
    fn unmarked_window(&mut self) -> Option<usize> {
        let before = holding(self.cluster.e(CREATOR)).unwrap();
        let mut brought = Brought::default();
        let (to, from) = (self.cluster.e(CREATOR), self.cluster.e(HOLDER));
        let theirs = from.version_vector().unwrap();
        let mine = to.witnessed_vector().unwrap();
        let start = mine.behind(&theirs)?;
        let window = from
            .entries_for_peer_marked(start, 1024, Some(&mine), &[], WalkScope::Background)
            .unwrap();
        brought.entries(&window.entries);
        let mut outcome = SyncOutcome::default();
        to.apply_peer_window_into(
            &theirs,
            Some(&mine),
            &window.entries,
            PeerWindow {
                scanned_to: window.scanned_to,
                exhausted: window.exhausted,
                passed_through: None,
                asked_partial: false,
            },
            &mut outcome,
        )
        .unwrap();
        to.finish_purges_now().unwrap();
        assert!(outcome.unknown.is_none(), "an entry of an unknown collection: {outcome:?}");
        self.arrived(CREATOR, &before, By::Window, &brought);
        Some(window.entries.len())
    }

    /// The end of a row: quiescence by entries, then every name in every column, against the function and between members, twice:
    /// with a member that joins from A by snapshot, and with one that joins from B, the creator. Each physical the facts name has
    /// its options row and its names row on every member. Answers the run with the joiner from A.
    fn end(&mut self) -> Quiet {
        self.end_with(None)
    }

    /// [`World::end`], and where `kept` is a member that joined earlier, the same a third time with it.
    fn end_with(&mut self, kept: Option<Joiner>) -> Quiet {
        assert!(self.cluster.quiesce(Route::Entries).unwrap(), "premise: the members quiesce");
        self.assert_level();
        let mut runs = Vec::new();
        for source in [HOLDER, CREATOR] {
            let joiner = self.joined(source);
            let how = format!("joined from {}", member_letter(source));
            runs.push(self.agrees(&joiner, &how));
        }
        if let Some(joiner) = kept {
            self.agrees(&joiner, "with the member that joined from B while it was parked");
        }
        runs.swap_remove(0)
    }

    fn assert_level(&self) {
        assert_eq!(
            self.not_level(),
            Vec::<String>::new(),
            "every member has taken what the others serve"
        );
    }

    /// Bring `joiner` level and require every column of every name, and both rows of every physical, on all four. `how` says
    /// which joiner a failure was with.
    fn agrees(&mut self, joiner: &Joiner, how: &str) -> Quiet {
        let run = quiet(&mut self.cluster, &self.ledger, joiner, Route::Entries)
            .unwrap_or_else(|e| panic!("at the end, {how}: {e}"));
        let mut failures = Vec::new();
        for (name, want, views) in &run.names {
            for d in compare(want, views) {
                failures.push(format!(
                    "{name}: {} {:?}: {}",
                    member_letter(d.member),
                    d.column,
                    d.detail
                ));
            }
            failures.extend(rows_missing(name, want, views));
        }
        assert!(
            failures.is_empty(),
            "{how}, {} failure(s):\n{}",
            failures.len(),
            failures.join("\n")
        );
        run
    }
}

/// Each physical the facts of `name` name has its options row and its names row on every view.
fn rows_missing(name: &str, want: &Expected, views: &[View]) -> Vec<String> {
    let mut missing = Vec::new();
    for physical in want.physicals.keys() {
        for (m, v) in views.iter().enumerate() {
            let held = v.physicals.get(physical);
            if !held.is_some_and(|p| p.options.is_some() && p.names.is_some()) {
                missing.push(format!(
                    "{name}: {} has not both rows of {physical}: {held:?}",
                    member_letter(m)
                ));
            }
        }
    }
    missing
}

impl World {
    /// The end of a world with a write into the bound-out identity that its author made without having heard of the binding,
    /// and `early`, a member that joined from the stage's creator BEFORE the creator took that write.
    ///
    /// **(i) The member that joins from the creator after it took the write is not stopped.** The creator holds the write as
    /// history and its log keeps it, marked (ADR-275), so what it can serve names the write and its snapshot's grant covers
    /// it: that joiner never pulls it, and it agrees with the members in every column, level included. The member that joins
    /// from A does too.
    ///
    /// **(ii) `early`, which joined before the creator took the write, takes it as history and is level.** Its sender's grant did not
    /// reach the write, and a whole page leaves out the tombstones of the ids the register owns, so it holds neither the
    /// identity nor a tombstone of it. The gone arm asks the register as well (G-d1, leg one): the register's mark under the id says
    /// the identity is ended, and the write is history at any stamp, as it is on every member that held the identity when the
    /// event took effect. It stopped at the write for good before that, and with it everything behind the write from every origin.
    ///
    /// `late` is the write, and `behind` the members `early` is behind before it pulls: exactly those that hold it. The checks
    /// quiescence makes of what is left over are made here for `early` as well.
    fn end_with_the_creators_early_joiner(
        &mut self,
        early: &Joiner,
        late: &OplogEntry,
        behind: &[usize],
    ) {
        assert!(self.cluster.quiesce(Route::Entries).unwrap(), "premise: the members quiesce");
        self.assert_level();
        let creator = self.cluster.e(CREATOR);
        assert!(
            creator.has_oplog_entry(&late.stamp).unwrap() && marked(creator, &late.stamp),
            "premise: the creator has taken the write and keeps it, marked"
        );
        for m in 0..3 {
            assert_eq!(
                self.cluster.e(m).has_oplog_entry(&late.stamp).unwrap(),
                behind.contains(&m),
                "premise: {} holds the write exactly where `behind` says",
                member_letter(m)
            );
        }
        let from_a = self.joined(HOLDER);
        self.agrees(&from_a, "joined from A");
        let from_b = self.joined(CREATOR);
        self.agrees(&from_b, "CLAIM (i): joined from B after it took the write");
        let behind_of: Vec<usize> =
            early.level(&self.cluster).unwrap().behind.iter().map(|(n, _)| *n).collect();
        assert_eq!(
            behind_of, behind,
            "(ii): before it pulls, it is behind those that hold the write"
        );
        self.agrees(early, "(ii): the joiner from the creator, joined before it took the write, takes it as history");
        let members = [self.cluster.e(0), self.cluster.e(1), self.cluster.e(2), &early.engine];
        assert_eq!(self.ledger.unknown_to_it(&members).unwrap(), Vec::<String>::new());
        let expected: Vec<(&str, Expected)> =
            NAMES.into_iter().map(|name| (name, self.ledger.expected(name))).collect();
        let wants: Vec<(&str, &Expected)> =
            expected.iter().map(|(name, want)| (*name, want)).collect();
        for (m, e) in members.iter().enumerate() {
            assert_eq!(leftovers(e, &wants).unwrap(), Vec::<String>::new(), "member {m}");
        }
    }
}

/// Every member holds, of `physical`, the live document and the tombstone [`World::write_what_is_served`] left.
fn assert_rows_to_compare(run: &Quiet, physical: &str) {
    let (_, _, views) = &run.names[0];
    for (m, v) in views.iter().enumerate() {
        let held = &v.physicals[physical];
        assert!(
            held.rows.contains_key(&1) && held.tombstones.contains_key(&2),
            "premise: {} holds a live row and a tombstone of {physical}: {held:?}",
            member_letter(m)
        );
    }
}

/// The stamp pin applies to the stage in `run`: a member is wanted at the drop's stamp, and one that joins after the recreation
/// at the recreation's. Where it did not apply, the stage would be wanted held at any stamp and the row would still pass.
fn assert_stamp_pin_applies(run: &Quiet, dropped: &OplogEntry, recreated: &OplogEntry) {
    let (_, want, _) = &run.names[0];
    let pinned = [Seat::Member, Seat::JoinerAfterRelease]
        .map(|seat| stamp_pin(want, STAGE, seat, LANDED, CONVERTED));
    assert_eq!(pinned, [Some(dropped.stamp), Some(recreated.stamp)], "premise: the pin applies");
}

// -- A creator that lost what it made ----------------------------------------------------------

/// The binding alone is lost. The replay parks it; the next window brings it into effect. And at the end, each read that held
/// nothing for a plain name is shown to find something in a store.
#[test]
fn a_lost_binding_is_parked_and_the_next_window_releases_it() {
    let mut world = World::new();
    let stage = world.stage(120);
    world.spread();
    let backup = world.backup();
    let bind = world.bind(130, &stage);
    world.spread();
    world.lose(&backup, &[&bind]);
    world.replay(&[&bind], None);
    world.assert_parked(&[&bind]);
    assert_eq!(world.served(), Some("orders".into()), "as restored, the identity is served");
    world.assert_writes_refused(&bind);
    assert_eq!(world.witnessed_of(&bind), stage.stamp.hlc, "the vector is below the binding");
    assert_eq!(world.unmarked_window(), Some(1));
    world.assert_released(&[&bind]);
    assert_eq!(world.served(), Some(STAGE.into()));
    assert_eq!(world.written_to(), Some(STAGE.into()));
    let served = world.write_what_is_served(200).0;
    let run = world.end();
    world.assert_tally(LOST_BINDING);
    assert_rows_to_compare(&run, &served);

    let (_, want, views) = &run.names[0];
    assert!(
        pin_p(want, Seat::JoinerAfterRelease, LANDED, CONVERTED),
        "premise: PIN P applies to the bound-out name"
    );
    for (m, v) in views.iter().enumerate() {
        let m = member_letter(m);
        let stages = BTreeMap::from([(STAGE.to_string(), Some(stage.stamp.hlc))]);
        assert_eq!(v.alive, stages, "{m}: premise: the stage held, with its creation's stamp");
        assert!(!v.register.is_empty(), "{m}: premise: a register to compare");
        assert_eq!(
            v.superseded.get("orders"),
            Some(&Some(bind.stamp)),
            "{m}: premise: the identity is superseded at the binding"
        );
        assert!(v.names.is_some(), "{m}: premise: the name's names row");
    }
    // the read of what is held for an invalid fact: asked of a want that calls the binding invalid, it finds the binding
    let mut called_invalid = want.clone();
    called_invalid.answer.invalid.insert(bind.stamp);
    let read = view(Reader::Member(&world.cluster, HOLDER), "orders", &called_invalid).unwrap();
    assert_eq!(read.invalid_held, BTreeSet::from([bind.stamp]), "premise: the read finds a row");
    // `leftovers` told of no physical of `orders` reports the stage's two rows, each by its id
    let mut told_nothing = want.clone();
    told_nothing.physicals.clear();
    let (_, of_items, _) = &run.names[1];
    let wants = [("orders", &told_nothing), ("items", of_items)];
    let left = leftovers(world.cluster.e(HOLDER), &wants).unwrap();
    let id = CollectionId::derive(DB, STAGE).0.to_be_bytes();
    let strays = ["options", "names"].map(|table| {
        format!("the {table} table: a row under the id of no name and no physical: {id:02x?}")
    });
    assert_eq!(left, strays);
}

/// The backup is older than the stage. The replay makes the stage, which is held, and parks the binding.
#[test]
fn a_lost_stage_and_binding_leave_the_stage_held_and_the_binding_parked() {
    let mut world = World::new();
    let backup = world.backup();
    let stage = world.stage(120);
    let bind = world.bind(130, &stage);
    world.spread();
    // another member's write after the backup, which B has never held: the replay is of B's own entries and must leave it
    let others = world.made("A.write(items/1)@135");
    world.lose(&backup, &[&stage, &bind]);
    assert!(!world.holds(STAGE), "premise: the restored member holds no stage");
    assert!(
        !world.cluster.e(CREATOR).has_oplog_entry(&others.stamp).unwrap(),
        "premise: B lacks A's write"
    );
    world.replay(&[&stage, &bind], None);
    world.assert_parked(&[&bind]);
    assert!(world.holds(STAGE), "the stage's creation is applied");
    assert_eq!(world.served(), Some("orders".into()));
    assert_eq!(world.witnessed_of(&bind), stage.stamp.hlc, "the vector is below the binding");
    assert_eq!(world.unmarked_window(), Some(2), "the binding and A's write");
    world.assert_released(&[&bind]);
    assert_eq!(world.served(), Some(STAGE.into()));
    let served = world.write_what_is_served(200).0;
    let run = world.end();
    world.assert_tally(LOST_STAGE_AND_BINDING);
    assert_rows_to_compare(&run, &served);
}

/// The lost entry is the drop of a swapped name. While it is parked the member still serves the stage.
#[test]
fn a_lost_drop_of_a_swapped_name_is_parked_and_the_stage_still_served() {
    let mut world = World::new();
    let stage = world.stage(120);
    world.bind(130, &stage);
    world.spread();
    assert_eq!(world.write_what_is_served(135).0, STAGE);
    world.assert_rows_held(STAGE);
    let backup = world.backup();
    let dropped = world.made("B.drop(orders)@140");
    let (in_effect, _) = register_of(world.cluster.e(CREATOR));
    assert!(in_effect.contains(&dropped.stamp), "premise: the drop is a register event");
    world.spread();
    world.lose(&backup, &[&dropped]);
    world.replay(&[&dropped], None);
    world.assert_parked(&[&dropped]);
    assert_eq!(world.served(), Some(STAGE.into()), "the stage is still served");
    assert!(world.holds(STAGE));
    world.assert_writes_refused(&dropped);
    assert!(world.witnessed_of(&dropped) < dropped.stamp.hlc, "the vector is below the drop");
    assert_eq!(world.unmarked_window(), Some(1));
    world.assert_released(&[&dropped]);
    assert_eq!(world.served(), None);
    assert_eq!(world.written_to(), None);
    assert!(!world.holds(STAGE), "and the stage is buried");
    let run = world.end();
    world.assert_tally(LOST_DROP);
    let (_, want, views) = &run.names[0];
    // no recreation follows the drop, so a member that joins afterwards is wanted at the drop's stamp, as the members are
    assert_eq!(
        stamp_pin(want, STAGE, Seat::JoinerAfterRelease, LANDED, CONVERTED),
        Some(dropped.stamp),
        "premise: the stamp pin's control"
    );
    for (m, v) in views.iter().enumerate() {
        let held = &v.physicals[STAGE];
        assert!(held.rows.is_empty(), "{}: no row of the buried stage: {held:?}", member_letter(m));
    }
}

/// The lost entry is a recreation. While it is parked the name serves nothing, and the recreation's physical is held.
#[test]
fn a_lost_recreation_is_parked_and_the_name_serves_nothing() {
    let mut world = World::new();
    let stage = world.stage(120);
    world.bind(130, &stage);
    world.spread();
    let dropped = world.made("B.drop(orders)@140");
    world.spread();
    let backup = world.backup();
    let recreated = world.made("B.create(orders)@150");
    let Some((_, FoldKind::Recreate { physical })) = name_fact(&recreated) else {
        panic!("premise: B's creation is a recreation: {recreated:?}");
    };
    world.spread();
    world.lose(&backup, &[&recreated]);
    assert!(!world.holds(&physical), "premise: the restored member holds no recreation");
    world.replay(&[&recreated], None);
    world.assert_parked(&[&recreated]);
    assert_eq!(world.served(), None);
    assert!(world.holds(&physical), "the physical is made, and hidden");
    assert_eq!(world.witnessed_of(&recreated), dropped.stamp.hlc, "below the recreation");
    assert_eq!(world.unmarked_window(), Some(1));
    world.assert_released(&[&recreated]);
    assert_eq!(world.served(), Some(physical.clone()));
    assert_eq!(world.write_what_is_served(200).0, physical);
    let run = world.end();
    world.assert_tally(LOST_RECREATION);
    assert_stamp_pin_applies(&run, &dropped, &recreated);
    assert_rows_to_compare(&run, &physical);
}

/// The binding, the drop of the name it swapped and the recreation are all lost. The replay parks the binding and stops at the
/// drop, so the recreation's physical is not made. One window brings all three, each in its place.
#[test]
fn a_replay_of_three_lost_events_stops_at_the_drop_and_one_window_releases_all() {
    let mut world = World::new();
    let stage = world.stage(120);
    world.spread();
    let backup = world.backup();
    let bind = world.bind(130, &stage);
    let dropped = world.made("B.drop(orders)@140");
    let recreated = world.made("B.create(orders)@150");
    let Some((_, FoldKind::Recreate { physical })) = name_fact(&recreated) else {
        panic!("premise: B's creation is a recreation: {recreated:?}");
    };
    world.spread();
    let lost = [&bind, &dropped, &recreated];
    world.lose(&backup, &lost);
    world.replay(&lost, Some(&dropped));
    world.assert_parked(&[&bind]);
    world.assert_left(&[&dropped, &recreated]);
    assert!(!world.holds(&physical), "the recreation is left, so its physical is not made");
    assert_eq!(world.served(), Some("orders".into()), "as restored, the identity is served");
    world.assert_writes_refused(&bind);
    assert_eq!(world.witnessed_of(&bind), stage.stamp.hlc, "the vector is below all three");
    world.replay_while_stalled(&[&dropped, &recreated]);
    assert_eq!(world.unmarked_window(), Some(3));
    world.assert_released(&lost);
    assert_eq!(world.served(), Some(physical.clone()));
    assert_eq!(world.written_to(), Some(physical.clone()));
    assert_eq!(world.write_what_is_served(200).0, physical);
    let run = world.end();
    world.assert_tally(THREE_LOST);
    assert_stamp_pin_applies(&run, &dropped, &recreated);
    assert_rows_to_compare(&run, &physical);
}

/// The binding and a later write of B's own, to another collection, are lost. The replay parks the binding and stops at the
/// write: B stores nothing of it, and its vector stays below the binding. A member that joins from B then is held, with the
/// others, to every column at the end.
#[test]
fn a_later_write_of_the_members_own_is_left_behind_the_parked_binding() {
    let mut world = World::new();
    let stage = world.stage(120);
    world.spread();
    let backup = world.backup();
    let bind = world.bind(130, &stage);
    let write = world.made("B.write(items/1)@135");
    assert!(
        write.stamp > bind.stamp && write.stamp.epoch == bind.stamp.epoch,
        "premise: B's own write, stamped above the binding"
    );
    world.spread();
    world.lose(&backup, &[&bind, &write]);
    world.replay(&[&bind, &write], Some(&write));
    world.assert_parked(&[&bind]);
    world.assert_left(&[&write]);
    assert_eq!(world.records_under("items", &[1]), [0_i64; 0], "no document, and no tombstone");
    assert_eq!(world.served(), Some("orders".into()), "as restored, the identity is served");
    world.assert_writes_refused(&bind);
    assert_eq!(world.witnessed_of(&bind), stage.stamp.hlc, "the vector is below the binding");
    world.replay_while_stalled(&[&write]);
    let parked = world.join_while_parked();
    let (in_effect, _) = register_of(&parked.engine);
    assert!(!in_effect.contains(&bind.stamp), "premise: it joined without the binding in effect");
    let identity = CollectionId::derive(DB, "orders");
    assert!(
        found(parked.engine.get_collection(DB, "orders"), "get_collection").unwrap().is_some()
            && parked.engine.collection_dropped_at(identity).unwrap().is_none(),
        "premise: at the join it holds the identity collection, and no tombstone of it"
    );
    assert_eq!(world.unmarked_window(), Some(2), "the binding and the write");
    world.assert_released(&[&bind]);
    assert_eq!(world.served(), Some(STAGE.into()));
    assert_eq!(world.records_under("items", &[1]), [1], "and B stores the document");
    let served = world.write_what_is_served(200).0;
    let run = world.end_with(Some(parked));
    world.assert_tally(LATER_OWN_WRITE);
    assert_rows_to_compare(&run, &served);
}

/// The binding and what was then written into the stage it bound, two writes and a delete, are lost. The replay parks the
/// binding and stops at the first write: B stores nothing of them under the stage. One window releases the binding and brings
/// the three into it.
#[test]
fn writes_into_a_newly_bound_stage_are_left_behind_the_parked_binding() {
    let mut world = World::new();
    let stage = world.stage(120);
    world.spread();
    let backup = world.backup();
    let bind = world.bind(130, &stage);
    let (served, written) = world.write_what_is_served(135);
    assert_eq!(served, STAGE, "premise: the writes are into the stage");
    let left: Vec<&OplogEntry> = written.iter().collect();
    let lost: Vec<&OplogEntry> = std::iter::once(&bind).chain(&written).collect();
    world.lose(&backup, &lost);
    world.replay(&lost, Some(left[0]));
    world.assert_parked(&[&bind]);
    world.assert_left(&left);
    assert_eq!(world.records_under(STAGE, &[1, 2]), [0_i64; 0], "no row, and no tombstone");
    assert_eq!(world.served(), Some("orders".into()), "as restored, the identity is served");
    world.assert_writes_refused(&bind);
    assert_eq!(world.witnessed_of(&bind), stage.stamp.hlc, "the vector is below the binding");
    assert_eq!(world.unmarked_window(), Some(4));
    world.assert_released(&[&bind]);
    assert_eq!(world.served(), Some(STAGE.into()));
    assert_eq!(world.records_under(STAGE, &[1, 2]), [1, 2], "and B stores both records");
    world.assert_rows_held(STAGE);
    let run = world.end();
    world.assert_tally(WRITES_INTO_A_STAGE);
    assert_rows_to_compare(&run, STAGE);
}

/// A recreation and what was then written into it are lost. The replay parks the recreation, whose physical it makes and hides,
/// and stops at the first write: B stores nothing of them under it. One window releases it and brings the three into it.
#[test]
fn writes_into_a_newly_served_recreation_are_left_behind_the_parked_recreation() {
    let mut world = World::new();
    let stage = world.stage(120);
    world.bind(130, &stage);
    world.spread();
    let dropped = world.made("B.drop(orders)@140");
    world.spread();
    let backup = world.backup();
    let recreated = world.made("B.create(orders)@150");
    let Some((_, FoldKind::Recreate { physical })) = name_fact(&recreated) else {
        panic!("premise: B's creation is a recreation: {recreated:?}");
    };
    world.spread();
    let (served, written) = world.write_what_is_served(155);
    assert_eq!(served, physical, "premise: the writes are into the recreation");
    let left: Vec<&OplogEntry> = written.iter().collect();
    let lost: Vec<&OplogEntry> = std::iter::once(&recreated).chain(&written).collect();
    world.lose(&backup, &lost);
    assert!(!world.holds(&physical), "premise: the restored member holds no recreation");
    world.replay(&lost, Some(left[0]));
    world.assert_parked(&[&recreated]);
    world.assert_left(&left);
    assert!(world.holds(&physical), "the physical is made, and hidden");
    assert_eq!(world.records_under(&physical, &[1, 2]), [0_i64; 0], "no row, and no tombstone");
    assert_eq!(world.served(), None);
    assert_eq!(world.witnessed_of(&recreated), dropped.stamp.hlc, "below the recreation");
    assert_eq!(world.unmarked_window(), Some(4));
    world.assert_released(&[&recreated]);
    assert_eq!(world.served(), Some(physical.clone()));
    assert_eq!(world.records_under(&physical, &[1, 2]), [1, 2], "and B stores both records");
    world.assert_rows_held(&physical);
    let run = world.end();
    world.assert_tally(WRITES_INTO_A_RECREATION);
    assert_stamp_pin_applies(&run, &dropped, &recreated);
    assert_rows_to_compare(&run, &physical);
}

// -- The stamp of a dropped stage's tombstone -------------------------------------------------

/// No member loses anything: a stage, its binding, a drop of the name and a recreation, taken by the members as they are made,
/// then the two joins. The stage's tombstone is wanted at the drop's stamp on A, B and C, and at the recreation's on a member
/// that joins afterwards.
#[test]
fn a_dropped_stage_under_a_recreation_is_held_to_the_stamp_pin() {
    let mut world = World::new();
    let stage = world.stage(120);
    world.bind(130, &stage);
    world.spread();
    let dropped = world.made("B.drop(orders)@140");
    world.spread();
    let recreated = world.made("B.create(orders)@150");
    world.spread();
    let run = world.end();
    world.assert_tally(DROPPED_STAGE_UNDER_A_RECREATION);
    assert_stamp_pin_applies(&run, &dropped, &recreated);
}

// -- What the plain generated run leaves thin -------------------------------------------------

/// Each of `schedules` by both routes, with a joiner from B: its set of kinds is `kinds`, `premise` holds of `orders`, and every
/// column of every name agrees.
fn both_drops(schedules: [&str; 2], kinds: &[Kind], premise: fn(&Expected, &[View]) -> bool) {
    let kinds: Kinds = kinds.iter().copied().collect();
    let mut failures = Vec::new();
    for schedule in schedules {
        let ops = parse(schedule);
        for route in [Route::Entries, Route::Pages] {
            let run = match plain_run(&ops, route, B as usize) {
                Ok(run) => run,
                Err(e) => {
                    failures.push(format!("{route:?} {schedule}: {e}"));
                    continue;
                }
            };
            let (_, want, views) = &run.names[0];
            if want.kinds != kinds {
                failures.push(format!("{route:?} {schedule}: premise: kinds {:?}", want.kinds));
            }
            if !premise(want, views) {
                failures.push(format!("{route:?} {schedule}: the premise does not hold"));
            }
            for (name, want, views) in &run.names {
                for d in compare(want, views) {
                    failures.push(format!(
                        "{route:?} {schedule}: {name} {} {:?}: {}",
                        member_letter(d.member),
                        d.column,
                        d.detail
                    ));
                }
            }
        }
    }
    assert!(failures.is_empty(), "{} failure(s):\n{}", failures.len(), failures.join("\n"));
}

/// A write above both a collection's drop and a database's, by a member that had heard of neither. In the generated run no name
/// with these four kinds had a live document.
#[test]
fn a_write_above_a_collection_drop_and_a_database_drop_survives() {
    both_drops(
        [
            "A.create(orders)@110; A.write(orders/1)@120; B<-A entries; C<-A entries; A.drop(orders)@130; B.dropdb@140; \
             C.write(orders/2)@200",
            "A.create(orders)@110; A.write(orders/1)@120; B<-A entries; C<-A entries; B.dropdb@130; A.drop(orders)@140; \
             C.write(orders/2)@200",
        ],
        &[Kind::Create, Kind::Touch, Kind::Drop, Kind::DatabaseDrop],
        |want, views| !want.documents.is_empty() && views.iter().all(|v| !v.documents.is_empty()),
    );
}

/// A creation above both. In the generated run no name with these three kinds had its collection standing.
#[test]
fn a_creation_above_a_collection_drop_and_a_database_drop_stands() {
    both_drops(
        [
            "A.create(orders)@110; B<-A entries; A.drop(orders)@130; B.dropdb@140; A<-B entries; A.create(orders)@200",
            "A.create(orders)@110; B<-A entries; B.dropdb@130; A.drop(orders)@140; A<-B entries; A.create(orders)@200",
        ],
        &[Kind::Create, Kind::Drop, Kind::DatabaseDrop],
        |want, views| want.answer.identity_stands && views.iter().all(|v| v.identity_stands),
    );
}

// -- Free delivery ------------------------------------------------------------------------------

/// The third member, which no row's creator or holder is.
const THIRD: usize = 2;
/// Every entry of an origin that is left.
const ALL: usize = usize::MAX;

/// C took the creation `made`: it holds the entry, and its position for the origin is at or past it.
fn assert_took(world: &World, made: &OplogEntry) {
    assert!(world.cluster.e(THIRD).has_oplog_entry(&made.stamp).unwrap(), "premise: C holds it");
    assert!(
        world.position(THIRD, made.stamp.origin()) >= made.stamp.hlc,
        "premise: and is past it"
    );
}

/// A takes B's drop, then creates `orders` again and writes. C takes A's origin without B's drop, which no pull and no push
/// allows, or B's drop first and then A's origin, so that a free step makes a collection; and a database drop taken free,
/// then a creation above it.
///
/// Without the drop C TAKES the re-creation and makes nothing anew: a creation that meets a collection standing under the
/// name is held already. Neither `created` is asserted, and neither is compared.
#[test]
fn a_member_takes_a_re_creation_before_the_drop_its_author_had_taken() {
    for (drop_first, counts) in [(false, FREE_RECREATION_ALONE), (true, FREE_DROP_FIRST)] {
        let mut world = World::new();
        world.steps("A.write(orders/1)@120; B<-A entries; C<-A entries");
        let dropped = world.made("B.drop(orders)@130");
        world.steps("A<-B entries");
        let recreated = world.made("A.create(orders)@140");
        world.steps("A.write(orders/2)@150");
        let (a, b) = (world.origin_of(HOLDER), world.origin_of(CREATOR));
        if drop_first {
            world.free(THIRD, CREATOR, b, ALL, &[]);
            assert_eq!(world.created_on(THIRD, "orders"), None, "premise: C took the drop");
        }
        world.free(THIRD, HOLDER, a, ALL, &[]);
        assert_took(&world, &recreated);
        assert_eq!(
            world.position(THIRD, b) >= dropped.stamp.hlc,
            drop_first,
            "premise: C has B's drop only where it took it first"
        );
        world.end();
        world.assert_tally(counts);
    }
    let mut world = World::new();
    world.steps("B.dropdb@130");
    let (a, b) = (world.origin_of(HOLDER), world.origin_of(CREATOR));
    world.free(THIRD, CREATOR, b, ALL, &[]);
    assert!(world.cluster.e(THIRD).database_dropped_at(DB).unwrap().is_some(), "premise");
    assert_eq!(world.created_on(THIRD, "orders"), None, "premise: C took the database's drop");
    world.steps("A<-B entries");
    let recreated = world.made("A.create(orders)@140");
    world.free(THIRD, HOLDER, a, ALL, &[]);
    assert_took(&world, &recreated);
    world.end();
    world.assert_tally(FREE_DATABASE_DROP);
}

/// B makes a stage and binds it. A, having heard of neither, writes into `orders`, stamped between the two or above the
/// binding, and then takes both. C takes the three from A in the three orders that keep B's own. A member then joins from B,
/// before B has taken the write. Six runs, each ending in [`World::end_with_the_creators_early_joiner`]: the member that
/// joins from B once B has taken the write agrees in every column (i), and the one that joined before takes it as history and is
/// level (ii). Where C takes the write last it judges it history and keeps it, marked (ADR-275), so every member holds the
/// write and the early joiner is behind all three.
///
/// **Its control, for a STAGE's id,** stops nobody: A writes into the stage B's drop has not yet reached, and B takes the write
/// as history and keeps it, marked (ADR-275), so B's grant covers it and the member that joins from B inherits B's judgement
/// of it instead of judging it itself, and agrees. A join's last page lists the
/// stages its sender does not hold alive, and the joiner records its own tombstone of each that its own tests bury. Nothing
/// of the kind lists an ended recreation, and none is built here.
#[test]
fn a_stage_and_binding_with_no_drop_agree_in_every_order_and_by_a_join() {
    let mut receipts = BTreeSet::new();
    for write_above in [false, true] {
        // where A's write comes among C's three free steps
        for write_at in 0..3_usize {
            let mut world = World::new();
            let stage = world.stage(120);
            let (write, bind) = if write_above {
                let bind = world.bind(130, &stage);
                (world.made("A.write(orders/1)@135"), bind)
            } else {
                let write = world.made("A.write(orders/1)@125");
                (write, world.bind(130, &stage))
            };
            assert!(
                stage.stamp < write.stamp && (write.stamp > bind.stamp) == write_above,
                "premise: the write is stamped above the stage, and {} the binding",
                if write_above { "above" } else { "below" }
            );
            world.steps("A<-B entries");
            let (a, b) = (world.origin_of(HOLDER), world.origin_of(CREATOR));
            assert!(
                world.position(THIRD, a) < write.stamp.hlc
                    && world.position(THIRD, b) < stage.stamp.hlc,
                "premise: C lacks both origins' entries"
            );
            for entry in [&write, &stage, &bind] {
                assert!(
                    world.cluster.e(HOLDER).has_oplog_entry(&entry.stamp).unwrap(),
                    "premise: A holds all three"
                );
            }
            let mut origins = vec![b, b];
            origins.insert(write_at, a);
            let mut taken = Vec::new();
            for origin in origins {
                // taken after the binding, the write is history, and the log keeps it, marked: none is missing
                taken.extend(world.free(THIRD, HOLDER, origin, 1, &[]));
            }
            let mut wanted = vec![stage.stamp, bind.stamp];
            wanted.insert(write_at, write.stamp);
            assert_eq!(taken, wanted, "premise: one entry a step, in the run's order");
            assert_eq!(
                marked(world.cluster.e(THIRD), &write.stamp),
                write_at == 2,
                "premise: C keeps the write marked exactly where it took it after the binding"
            );
            receipts.insert((write_above, write_at));
            assert!(
                world.position(CREATOR, a) < write.stamp.hlc
                    && !world.cluster.e(CREATOR).has_oplog_entry(&write.stamp).unwrap(),
                "premise: before the end B has not taken the write"
            );
            // joined from B now, before B takes the write; not counted: the row's arrivals are those of its end
            let early = Joiner::join(world.cluster.base, world.cluster.e(CREATOR)).unwrap();
            world.end_with_the_creators_early_joiner(&early, &write, &[0, 1, 2]);
            assert!(
                world.position(CREATOR, a) >= write.stamp.hlc
                    && marked(world.cluster.e(CREATOR), &write.stamp),
                "premise: and quiet, it has taken it, and keeps it as history, marked"
            );
            world.assert_tally(LATE_WRITE_EVERY_RUN);
        }
    }
    assert_eq!(receipts.len(), 6, "premise: three orders, two stamps");

    // the control, for a stage's id
    let mut world = World::new();
    let stage = world.stage(120);
    world.bind(130, &stage);
    world.spread();
    world.cluster.clock(HOLDER, 135);
    let written = world.does(HOLDER, |a| {
        let served = a.resolve(DB, "orders").map_err(|e| err("resolve", e))?;
        assert_eq!(served.physical, STAGE, "premise: A writes into the stage");
        a.replace(&served.meta, &DocId::Int64(1), bson::doc! { "_id": 1_i64 }, true)
            .map(drop)
            .map_err(|e| err("replace", e))
    });
    let dropped = world.made("B.drop(orders)@140");
    assert!(
        written.len() == 1 && written[0].stamp < dropped.stamp,
        "premise: one write, below the drop"
    );
    let late = written[0].stamp;
    world.steps("B<-A entries; A<-B entries; C<-B entries");
    assert!(world.cluster.quiesce(Route::Entries).unwrap(), "premise: the members quiesce");
    assert!(
        world.position(CREATOR, late.origin()) >= late.hlc
            && world.cluster.e(CREATOR).has_oplog_entry(&late).unwrap()
            && marked(world.cluster.e(CREATOR), &late),
        "premise: B has taken the write and keeps it as history, marked"
    );
    // a joiner of its own, not counted: B's grant covers the write it keeps, so the joiner inherits B's judgement of it
    let judge = Joiner::join(world.cluster.base, world.cluster.e(CREATOR)).unwrap();
    let position = |joiner: &Joiner| joiner.engine.witnessed_vector().unwrap().get(late.origin());
    assert!(position(&judge) >= late.hlc, "premise: B's grant reaches the write it keeps");
    world.agrees(&judge, "the control's joiner from B");
    world.end();
    world.assert_tally(LATE_WRITE_INTO_A_STAGE);
}

/// A writes into `items`; B takes it and then makes a stage, binds it, drops the name and creates it again. C takes B's
/// origin alone, so it holds the recreation while A's older write is still to come.
#[test]
fn a_member_takes_a_stage_its_binding_a_drop_and_a_recreation_before_an_older_write() {
    let mut world = World::new();
    let write = world.made("A.write(items/1)@115");
    world.steps("B<-A entries");
    let stage = world.stage(120);
    world.bind(130, &stage);
    let dropped = world.made("B.drop(orders)@140");
    let recreated = world.made("B.create(orders)@150");
    let (a, b) = (world.origin_of(HOLDER), world.origin_of(CREATOR));
    let taken = world.free(THIRD, CREATOR, b, ALL, &[]);
    assert_eq!(taken.len(), 4, "premise: the stage, the binding, the drop and the recreation");
    assert!(world.position(THIRD, a) < write.stamp.hlc, "premise: C lacks A's older write");
    let run = world.end();
    world.assert_tally(FREE_SWAP_BEFORE_AN_OLDER_WRITE);
    assert_stamp_pin_applies(&run, &dropped, &recreated);
}

// -- A release by a whole pull -------------------------------------------------------------------

/// A parked binding, and B's own later write left behind it. A scoped pull of the name changes nothing on B; a whole pull
/// puts the binding in effect. The release is the pull's: from a holder with the event in effect the carry puts it there and
/// clears the parked row in the grant's transaction, so nothing here shows that the grant alone released it. A row after the
/// three does.
#[test]
fn a_parked_binding_is_released_by_a_whole_pull() {
    let mut world = World::new();
    let stage = world.stage(120);
    world.spread();
    let backup = world.backup();
    let bind = world.bind(130, &stage);
    let write = world.made("B.write(items/1)@135");
    world.spread();
    world.lose(&backup, &[&bind, &write]);
    world.replay(&[&bind, &write], Some(&write));
    world.assert_parked(&[&bind]);
    world.assert_left(&[&write]);
    let before = world.state_of_b();
    world.paged(CREATOR, HOLDER, Some(CollectionId::derive(DB, "orders")));
    assert_eq!(world.state_of_b(), before, "control: a scoped pull of the name changes nothing");
    world.paged(CREATOR, HOLDER, None);
    world.assert_released(&[&bind]);
    assert_eq!(world.served(), Some(STAGE.into()));
    assert_eq!(world.records_under("items", &[1]), [1], "and B stores the document");
    world.end();
    world.assert_tally(BINDING_BY_A_WHOLE_PULL);
}

/// A parked drop of a swapped name, released by a whole pull.
#[test]
fn a_parked_drop_is_released_by_a_whole_pull() {
    let mut world = World::new();
    let stage = world.stage(120);
    world.bind(130, &stage);
    world.spread();
    assert_eq!(world.write_what_is_served(135).0, STAGE);
    let backup = world.backup();
    let dropped = world.made("B.drop(orders)@140");
    world.spread();
    world.lose(&backup, &[&dropped]);
    world.replay(&[&dropped], None);
    world.assert_parked(&[&dropped]);
    world.paged(CREATOR, HOLDER, None);
    world.assert_released(&[&dropped]);
    assert_eq!(world.served(), None);
    assert_eq!(world.records_under(STAGE, &[1, 2]), [0_i64; 0], "no record under the stage");
    world.end();
    world.assert_tally(DROP_BY_A_WHOLE_PULL);
}

/// A parked recreation, released by a whole pull. The dropped stage's stamp pin is at the drop on B.
#[test]
fn a_parked_recreation_is_released_by_a_whole_pull() {
    let mut world = World::new();
    let stage = world.stage(120);
    world.bind(130, &stage);
    world.spread();
    let dropped = world.made("B.drop(orders)@140");
    world.spread();
    let backup = world.backup();
    let recreated = world.made("B.create(orders)@150");
    let Some((_, FoldKind::Recreate { physical })) = name_fact(&recreated) else {
        panic!("premise: B's creation is a recreation: {recreated:?}");
    };
    world.spread();
    world.lose(&backup, &[&recreated]);
    world.replay(&[&recreated], None);
    world.assert_parked(&[&recreated]);
    world.paged(CREATOR, HOLDER, None);
    world.assert_released(&[&recreated]);
    assert_eq!(world.served(), Some(physical));
    let run = world.end();
    world.assert_tally(RECREATION_BY_A_WHOLE_PULL);
    assert_stamp_pin_applies(&run, &dropped, &recreated);
}

/// C makes a stage that B takes and A never hears of. B drops the name; A takes that drop alone, by a free step, and so holds
/// it as an ordinary drop with no event of the register. B loses it, replays it and parks it. A whole pull from A then covers
/// the drop and carries nothing of the name, so B's parked event is released **by the grant alone**, and the pass at that
/// release is the only one the name gets: the pass over the carried names has no name to run for. A pull or a push would
/// bring C's older stage to A ahead of B's drop; a free step does not.
///
/// The end holds the pin of a joiner that lacks the identity's tombstone: the register begins with a drop, and neither sender
/// holds the identity.
#[test]
fn a_parked_drop_released_by_a_grant_alone_is_settled() {
    let mut world = World::new();
    world.cluster.clock(THIRD, 120);
    let deadline = Hlc::new(world.cluster.base + 60_120, 0);
    let appended = world.does(THIRD, |c| {
        c.create_stage(DB, STAGE, MergePolicy::Document, deadline)
            .map(drop)
            .map_err(|e| err("create_stage", e))
    });
    let stage = the_one(appended, OpKind::CreateCollection);
    world.steps("B<-C entries");
    let backup = world.backup();
    let dropped = world.made("B.drop(orders)@140");
    assert!(stage.stamp < dropped.stamp, "premise: the stage is below the drop");
    let (in_effect, _) = register_of(world.cluster.e(CREATOR));
    assert!(in_effect.contains(&dropped.stamp), "premise: on B the drop is a register event");
    let b = world.origin_of(CREATOR);
    world.free(HOLDER, CREATOR, b, ALL, &[]);
    assert_eq!(world.created_on(HOLDER, STAGE), None, "premise: A never heard of the stage");
    assert_eq!(register_of(world.cluster.e(HOLDER)), (Vec::new(), Vec::new()), "premise");
    assert_eq!(world.tombstone_on(HOLDER, "orders"), Some(dropped.stamp), "premise");
    world.lose(&backup, &[&dropped]);
    assert!(world.holds(STAGE) && world.holds("orders"), "premise: as restored, B holds both");
    world.replay(&[&dropped], None);
    world.assert_parked(&[&dropped]);

    world.paged(CREATOR, HOLDER, None);
    assert_eq!(register_of(world.cluster.e(CREATOR)), (vec![dropped.stamp], Vec::new()));
    assert_eq!(
        world.created_on(CREATOR, "orders"),
        None,
        "the release's own pass buries the identity"
    );
    assert_eq!(world.tombstone_on(CREATOR, "orders"), Some(dropped.stamp));
    assert_eq!(
        world.created_on(CREATOR, STAGE),
        Some(stage.stamp.hlc),
        "and B still holds the stage"
    );
    assert_eq!(end_lines(&mut world), end_with_no_identity());
    world.assert_tally(RELEASE_BY_A_GRANT_ALONE);
}

// -- The plain kinds by their routes -------------------------------------------------------------

/// A drop, a creation and a database drop by one member, each taken by the others in windows before the next; then the joins.
#[test]
fn the_plain_kinds_arrive_by_windows_and_by_a_join() {
    let mut world = World::new();
    for step in ["A.drop(orders)@130", "A.create(orders)@140", "A.dropdb@150"] {
        world.steps(step);
        world.steps("B<-A entries; C<-A entries");
    }
    world.end();
    world.assert_tally(PLAIN_BY_WINDOWS);
}

/// B loses a creation, a drop and a database drop of its own, a world each, and replays them: nothing parks and the replay
/// does not stop.
#[test]
fn a_replayed_plain_creation_drop_and_database_drop_are_applied() {
    for (before, lost, counts) in [
        (
            "A.drop(items)@120; B<-A entries; C<-A entries",
            "B.create(items)@130",
            PLAIN_REPLAYED_CREATION,
        ),
        ("", "B.drop(items)@130", PLAIN_REPLAYED_DROP),
        ("", "B.dropdb@130", PLAIN_REPLAYED_DATABASE_DROP),
    ] {
        let mut world = World::new();
        if !before.is_empty() {
            world.steps(before);
        }
        let backup = world.backup();
        let made = world.made_all(lost);
        assert!(!made.is_empty(), "premise: {lost} makes facts");
        world.spread();
        let made: Vec<&OplogEntry> = made.iter().collect();
        world.lose(&backup, &made);
        world.replay(&made, None);
        let (_, parked) = register_of(world.cluster.e(CREATOR));
        assert!(parked.is_empty(), "{lost}: nothing parked: {parked:?}");
        world.assert_released(&[]);
        world.end();
        world.assert_tally(counts);
    }
}

/// A member takes by scoped pulls a creation it lacks, the drop of a collection that is gone, and a collection a database
/// drop took.
#[test]
fn the_plain_kinds_arrive_by_scoped_pulls() {
    let mut world = World::new();
    world.steps("A.drop(items)@120; B<-A entries; C<-A entries");
    let items = CollectionId::derive(DB, "items");
    let orders = CollectionId::derive(DB, "orders");
    let created = world.made("B.create(items)@130");
    assert_eq!(world.created_on(THIRD, "items"), None, "premise: C lacks it");
    world.paged(THIRD, CREATOR, Some(items));
    assert_eq!(world.created_on(THIRD, "items"), Some(created.stamp.hlc), "the creation");
    let dropped = world.made("B.drop(orders)@140");
    world.paged(THIRD, CREATOR, Some(orders));
    assert_eq!(world.created_on(THIRD, "orders"), None, "the drop");
    assert_eq!(world.tombstone_on(THIRD, "orders"), Some(dropped.stamp));
    // a scoped pull of a collection the database's drop took records that drop for the one collection: never the database's
    world.steps("B.dropdb@150");
    world.paged(THIRD, CREATOR, Some(items));
    assert_eq!(world.created_on(THIRD, "items"), None, "the collection is gone");
    let buried = world.tombstone_on(CREATOR, "items");
    assert!(buried.is_some(), "premise: B holds its burial");
    assert_eq!(world.tombstone_on(THIRD, "items"), buried, "C holds B's burial of it");
    assert_eq!(
        world.cluster.e(THIRD).database_dropped_at(DB).unwrap(),
        None,
        "a scoped pull never records the database's drop"
    );
    world.end();
    world.assert_tally(PLAIN_BY_SCOPED_PULLS);
}

// -- Decision 13 R1, not enforced ----------------------------------------------------------------

/// The key of the pin of a scoped pull that makes a stage or a recreation.
const R1_NOT_ENFORCED_PIN: Key = Key::on(Lifts::All(&[Change::NoScopedStage]));

/// Where a line of an end was found: between the members, or with the member that joined from A or from B.
type EndLine = (&'static str, &'static str, char, Column);

/// The end of a world as it IS, for a pinned end: quiescence by entries with every member level, the members compared with
/// each other, then the joins from A and from B, each in every column. Answers the differences. Both rows of every physical
/// are required on every view, and the joiners are required to come level.
fn end_lines(world: &mut World) -> BTreeSet<EndLine> {
    assert!(world.cluster.quiesce(Route::Entries).unwrap(), "premise: the members quiesce");
    world.assert_level();
    let mut lines = BTreeSet::new();
    for name in NAMES {
        let want = world.ledger.expected(name);
        let views: Vec<View> =
            (0..3).map(|m| view(Reader::Member(&world.cluster, m), name, &want).unwrap()).collect();
        assert_eq!(rows_missing(name, &want, &views), Vec::<String>::new());
        lines.extend(
            compare(&want, &views)
                .iter()
                .map(|d| ("members", name, member_letter(d.member), d.column)),
        );
    }
    for (source, how) in [(HOLDER, "from A"), (CREATOR, "from B")] {
        let joiner = world.joined(source);
        let run = quiet(&mut world.cluster, &world.ledger, &joiner, Route::Entries)
            .unwrap_or_else(|e| panic!("at the end, joined {how}: {e}"));
        for (name, want, views) in &run.names {
            assert_eq!(rows_missing(name, want, views), Vec::<String>::new(), "{how}");
            lines.extend(
                compare(want, views)
                    .iter()
                    .map(|d| (how, *name, member_letter(d.member), d.column)),
            );
        }
    }
    lines
}

/// **PIN: the stage's creator holds an identity the function says does not stand.** It held the stage when the drop arrived, so
/// the drop was an event of the register; the later creation passed the stamp test and was made, hidden. **It goes with the
/// change that has the creation arm ask whether the name has swap history, not only how the stamp compares.** The members that
/// met the stage after the later life agree with the function because the seed buried that life: if the seed goes before that
/// change, they will show this difference too.
const THE_HIDDEN_IDENTITY_PIN: Key = Key::on(Lifts::All(&[Change::CreationArm]));
const THE_CREATOR_MAKES_A_HIDDEN_IDENTITY: [EndLine; 3] = [
    ("members", "orders", 'B', Column::Identity),
    ("from A", "orders", 'B', Column::Identity),
    ("from B", "orders", 'B', Column::Identity),
];

/// **PIN: a joiner holds no tombstone of an ended identity whose register begins with a drop.** A whole page leaves out the
/// tombstones of the ids the register owns, and the pass at the grant buries only what the joiner holds, so a joiner has the
/// identity's only where its sender still held the identity: here B does, and A does not. [`pin_p`] excuses the same absence
/// only where the register's first event is a binding, and is not widened here. **It goes with the change PIN P goes with:**
/// every ended identity's burial mark taken from the facts, held or not.
const THE_LACKING_JOINER_PIN: Key = Key::on(Lifts::All(&[Change::FirstRow]));
const THE_JOINER_FROM_A_LACKS_THE_TOMBSTONE: EndLine = ("from A", "orders", 'J', Column::Presence);
/// The same pin, where no sender holds the identity.
const THE_JOINER_FROM_B_LACKS_THE_TOMBSTONE: EndLine = ("from B", "orders", 'J', Column::Presence);

/// What the worlds with the stage below the drop and a later life end with, and what the one with no later life ends with.
fn end_below_the_drop() -> BTreeSet<EndLine> {
    THE_CREATOR_MAKES_A_HIDDEN_IDENTITY
        .into_iter()
        .chain([THE_JOINER_FROM_A_LACKS_THE_TOMBSTONE])
        .collect()
}

fn end_with_no_identity() -> BTreeSet<EndLine> {
    BTreeSet::from([THE_JOINER_FROM_A_LACKS_THE_TOMBSTONE, THE_JOINER_FROM_B_LACKS_THE_TOMBSTONE])
}

/// A drops `orders` and creates it again, the others take both, and then B makes a stage.
fn stage_above_the_drop() -> (World, OplogEntry) {
    let mut world = World::new();
    world.steps("A.drop(orders)@120; A.create(orders)@130; B<-A entries; C<-A entries");
    let stage = world.stage(140);
    (world, stage)
}

/// B makes the stage, then A, which has not heard of it, drops the name and creates it again; C takes A's two.
fn stage_below_the_drop() -> (World, OplogEntry) {
    let mut world = World::new();
    let stage = world.stage(120);
    world.steps("A.drop(orders)@130; A.create(orders)@140; C<-A entries");
    (world, stage)
}

/// The same with no creation after the drop.
fn stage_below_a_drop_and_no_identity() -> (World, OplogEntry) {
    let mut world = World::new();
    let stage = world.stage(120);
    world.steps("A.drop(orders)@130; C<-A entries");
    (world, stage)
}

/// What C holds after its one scoped pull: `physical` made at `created`, the identity or not, the tombstone `tombstone` of the
/// identity, and the register `in_effect`, nothing parked.
fn pulled_by_scope(
    world: &mut World,
    physical: &str,
    created: Hlc,
    identity: bool,
    tombstone: Stamp,
    in_effect: &[Stamp],
) {
    assert_eq!(world.created_on(THIRD, physical), None, "premise: C lacks {physical}");
    assert_eq!(world.tombstone_on(THIRD, "orders"), Some(tombstone), "premise: the drop");
    world.tally = Tally::default();
    world.paged(THIRD, CREATOR, Some(CollectionId::derive(DB, physical)));
    assert_eq!(world.created_on(THIRD, physical), Some(created), "the physical is made");
    assert_eq!(world.created_on(THIRD, "orders").is_some(), identity, "the identity");
    assert_eq!(world.tombstone_on(THIRD, "orders"), Some(tombstone));
    assert_eq!(register_of(world.cluster.e(THIRD)), (in_effect.to_vec(), Vec::new()));
}

/// **A PIN of today's behaviour, labelled "R1 not enforced (existence half, unknown-collection fetch, count-repair
/// fallback)".** Decision 13 R1 says no kind of the swap travels by a collection's own pull; the transport plans such pulls
/// and storage takes them. **What the label covers is what the pull does:** a stage is made with its row, a recreation's
/// physical is made with no register row, and a stage made below a drop this member holds may SEED that drop, which nothing
/// carried. It goes with the change that enforces R1.
///
/// Each world is then pinned to the end it has, **and that end is not the pull's:** two controls run the same schedules
/// without it and end with the same differences, each under a pin of its own.
#[test]
fn pin_r1_not_enforced_a_scoped_pull_makes_a_stage_or_a_recreation_and_may_seed_a_drop() {
    // a stage made above the drop of a name whose later life stands: made, and nothing seeded
    let (mut world, stage) = stage_above_the_drop();
    let dropped = world.tombstone_on(THIRD, "orders").expect("premise: C holds the tombstone");
    assert!(stage.stamp > dropped, "premise: the stage is above the drop");
    pulled_by_scope(&mut world, STAGE, stage.stamp.hlc, true, dropped, &[]);
    assert_eq!(end_lines(&mut world), BTreeSet::new());
    world.assert_tally(STAGE_ABOVE_THE_DROP);

    // made below that drop, the later life standing: the drop is seeded, and C's life is buried
    let (mut world, stage) = stage_below_the_drop();
    let dropped = world.tombstone_on(THIRD, "orders").expect("premise: C holds the tombstone");
    assert!(world.created_on(THIRD, "orders").is_some(), "premise: and the later life");
    assert!(stage.stamp < dropped, "premise: the stage is below the drop");
    pulled_by_scope(&mut world, STAGE, stage.stamp.hlc, false, dropped, &[dropped]);
    assert_eq!(end_lines(&mut world), end_below_the_drop());
    world.assert_tally(STAGE_BELOW_THE_DROP);

    // made below the drop, the identity gone: seeded
    let (mut world, stage) = stage_below_a_drop_and_no_identity();
    let dropped = world.tombstone_on(THIRD, "orders").expect("premise: C holds the tombstone");
    assert_eq!(world.created_on(THIRD, "orders"), None, "premise: and no collection");
    assert!(stage.stamp < dropped, "premise: the stage is below the drop");
    pulled_by_scope(&mut world, STAGE, stage.stamp.hlc, false, dropped, &[dropped]);
    assert_eq!(end_lines(&mut world), end_with_no_identity());
    world.assert_tally(STAGE_AND_NO_IDENTITY);

    // a recreation: its physical is made, and no register row
    let mut world = World::new();
    let stage = world.stage(120);
    let bind = world.bind(130, &stage);
    world.spread();
    let dropped = world.made("B.drop(orders)@140");
    world.spread();
    let recreated = world.made("B.create(orders)@150");
    let Some((_, FoldKind::Recreate { physical })) = name_fact(&recreated) else {
        panic!("premise: B's creation is a recreation: {recreated:?}");
    };
    // the identity's tombstone is the binding's burial of it
    let buried = world.tombstone_on(THIRD, "orders").expect("premise: C holds a tombstone");
    assert_eq!(buried, bind.stamp, "premise: at the binding");
    let in_effect = [bind.stamp, dropped.stamp];
    pulled_by_scope(&mut world, &physical, recreated.stamp.hlc, false, buried, &in_effect);
    assert_eq!(end_lines(&mut world), BTreeSet::new());
    world.assert_tally(A_RECREATION_BY_A_SCOPED_PULL);

    // THE CONTROLS: no scoped pull. C takes the stage by an entry, and the same differences stand
    let (mut world, _) = stage_below_the_drop();
    assert_eq!(world.created_on(THIRD, STAGE), None, "premise: C lacks the stage");
    assert_eq!(end_lines(&mut world), end_below_the_drop(), "not the scoped pull's");
    let (mut world, _) = stage_below_a_drop_and_no_identity();
    assert_eq!(world.created_on(THIRD, STAGE), None, "premise: C lacks the stage");
    assert_eq!(end_lines(&mut world), end_with_no_identity(), "not the scoped pull's");
}

// -- Every arrival cell: a row, the seed, or a reason ---------------------------------------------

const KINDS: [Arrived; 7] = [
    Arrived::Stage,
    Arrived::Bind,
    Arrived::SwappedDrop,
    Arrived::Recreate,
    Arrived::Create,
    Arrived::Drop,
    Arrived::DatabaseDrop,
];
const ROUTES: [ArrivalRoute; 8] = [
    ArrivalRoute::Window,
    ArrivalRoute::Free,
    ArrivalRoute::ReplayApplied,
    ArrivalRoute::ReplayParked,
    ArrivalRoute::ReleasedByWindow,
    ArrivalRoute::ReleasedByWholePull,
    ArrivalRoute::WholePull,
    ArrivalRoute::ScopedPull,
];

/// The cell only a SEED fills: a drop put in effect that nothing carried. It is no floor, and it goes with the seed.
const SEED_ONLY: [(Arrived, ArrivalRoute); 1] = [(Arrived::SwappedDrop, ArrivalRoute::ScopedPull)];

const NEVER_PARKED_STAGE: &str =
    "a stage's creation is no event of the register: nothing parks it, so nothing releases it";
const ONLY_PARKS: &str = "with no window behind it an event of the register only parks";
const NO_SCOPED_BINDING: &str =
    "no collection's own pull stores a binding: the register's carry rides whole pulls alone";
const NEVER_PARKED_PLAIN: &str = "a plain fact is never parked, so nothing releases it";
const NEVER_THE_DATABASES: &str = "a collection's own pull never records the database's tombstone, by design: that would sweep \
                                   the database's other collections, which it has no word about";

/// The cells nothing reaches, each with why.
const UNREACHABLE: [(Arrived, ArrivalRoute, &str); 17] = [
    (Arrived::Stage, ArrivalRoute::ReplayParked, NEVER_PARKED_STAGE),
    (Arrived::Stage, ArrivalRoute::ReleasedByWindow, NEVER_PARKED_STAGE),
    (Arrived::Stage, ArrivalRoute::ReleasedByWholePull, NEVER_PARKED_STAGE),
    (Arrived::Bind, ArrivalRoute::ReplayApplied, ONLY_PARKS),
    (Arrived::Bind, ArrivalRoute::ScopedPull, NO_SCOPED_BINDING),
    (Arrived::SwappedDrop, ArrivalRoute::ReplayApplied, ONLY_PARKS),
    (Arrived::Recreate, ArrivalRoute::ReplayApplied, ONLY_PARKS),
    (Arrived::Create, ArrivalRoute::ReplayParked, NEVER_PARKED_PLAIN),
    (Arrived::Create, ArrivalRoute::ReleasedByWindow, NEVER_PARKED_PLAIN),
    (Arrived::Create, ArrivalRoute::ReleasedByWholePull, NEVER_PARKED_PLAIN),
    (Arrived::Drop, ArrivalRoute::ReplayParked, NEVER_PARKED_PLAIN),
    (Arrived::Drop, ArrivalRoute::ReleasedByWindow, NEVER_PARKED_PLAIN),
    (Arrived::Drop, ArrivalRoute::ReleasedByWholePull, NEVER_PARKED_PLAIN),
    (Arrived::DatabaseDrop, ArrivalRoute::ReplayParked, NEVER_PARKED_PLAIN),
    (Arrived::DatabaseDrop, ArrivalRoute::ReleasedByWindow, NEVER_PARKED_PLAIN),
    (Arrived::DatabaseDrop, ArrivalRoute::ReleasedByWholePull, NEVER_PARKED_PLAIN),
    (Arrived::DatabaseDrop, ArrivalRoute::ScopedPull, NEVER_THE_DATABASES),
];

/// **Reachable in the product, and drawn by no row:** so that every cell accounted for is not read as every route covered.
const NOT_DRAWN: [(&str, &str); 3] = [
    (
        "release by a pull that asks a held mark",
        "of an event of the member's own current origin it takes a kept epoch, which no row draws: it is how the product \
         releases one",
    ),
    ("arrival by a restore of a backup", "a row restores a member only to make it lose"),
    (
        "a plain creation that arrives by a remake",
        "a collection made again from its options row, by an entry, a page or the carry; its creation may be no fact's stamp",
    ),
];

/// The cells that are not in exactly one of: some row's counts, the seed's list, the unreachable table. Each with how many of
/// the three hold it.
fn unaccounted(
    rows: &[Counts],
    seed_only: &[(Arrived, ArrivalRoute)],
    unreachable: &[(Arrived, ArrivalRoute, &str)],
) -> Vec<(Arrived, ArrivalRoute, usize)> {
    let met: BTreeSet<(Arrived, ArrivalRoute)> =
        rows.iter().flat_map(|counts| Tally::of(counts).cells_met()).collect();
    let mut wrong = Vec::new();
    for kind in KINDS {
        for route in ROUTES {
            let held = usize::from(met.contains(&(kind, route)))
                + usize::from(seed_only.contains(&(kind, route)))
                + usize::from(unreachable.iter().any(|(k, r, _)| (*k, *r) == (kind, route)));
            if held != 1 {
                wrong.push((kind, route, held));
            }
        }
    }
    wrong
}

/// Every cell of the table, 7 kinds by 8 routes, is met by some row's counts, or filled only by a seed, or unreachable for a
/// reason: exactly one of the three. And what the counts and the rows' ends rest on: a count nothing carried fills no cell,
/// the free step's fifth premise refuses an entry missing from the oplog that the row did not name, and a physical's missing
/// row, a member left behind and a stop the model noted are each reported.
#[test]
fn every_arrival_cell_has_a_row_or_a_reason() {
    assert_eq!(unaccounted(&EVERY_ROW, &SEED_ONLY, &UNREACHABLE), Vec::new());
    assert_eq!(KINDS.len() * ROUTES.len() - SEED_ONLY.len() - UNREACHABLE.len(), 38, "floors");
    assert_eq!(NOT_DRAWN.len(), 3);
    // a cell taken out of the table is reported, as held by none
    let (kind, route, _) = UNREACHABLE[0];
    assert_eq!(unaccounted(&EVERY_ROW, &SEED_ONLY, &UNREACHABLE[1..]), vec![(kind, route, 0)]);
    // counts that hold only what nothing carried fill no cell
    let only_uncarried: Counts =
        &[(Arrived::SwappedDrop, ArrivalRoute::ScopedPull, Sign::InEffect, false, 1)];
    let seeded = (Arrived::SwappedDrop, ArrivalRoute::ScopedPull, 0);
    assert!(unaccounted(&[only_uncarried], &[], &[]).contains(&seeded));

    // a count the delivery did not carry is tallied apart
    let mut world = World::new();
    let dropped = world.made("B.drop(items)@130");
    let before = Holding::default();
    let mut after = Holding::default();
    after.in_effect.insert(dropped.stamp);
    let counted = |brought: &Brought| {
        let mut tally = Tally::default();
        observe(&world.ledger, &before, &after, By::Window, brought, &mut tally);
        tally
    };
    let nothing = counted(&Brought::default());
    let cell = (Arrived::SwappedDrop, ArrivalRoute::Window);
    assert_eq!(
        nothing.0,
        BTreeMap::from([((cell.0, cell.1, Sign::InEffect, false), 1)]),
        "an observation nothing carried"
    );
    assert_eq!(nothing.cells_met(), BTreeSet::new(), "fills no cell");
    let mut brought = Brought::default();
    brought.stamps.insert(dropped.stamp);
    assert_eq!(counted(&brought).cells_met(), BTreeSet::from([cell]), "carried, it fills its own");

    let author = world.cluster.e(HOLDER);
    let [one, two] = [1, 2].map(|n| Stamp::new(Hlc::new(n, 0), author.node_id(), author.epoch()));
    let holds_one = |stamp: &Stamp| *stamp == one;
    assert!(all_taken(&[one, two], holds_one, &[], 1).is_err(), "missing and not named");
    assert!(all_taken(&[one, two], holds_one, &[two], 1).is_ok(), "missing, named and counted");
    assert!(all_taken(&[one, two], holds_one, &[two], 0).is_err(), "named and not counted");
    assert!(all_taken(&[one, two], |_| true, &[two], 1).is_err(), "named late and held");

    // a physical the facts name that a view lacks a row of is reported
    let want = world.ledger.expected("orders");
    let seen = view(Reader::Member(&world.cluster, HOLDER), "orders", &want).unwrap();
    let mut of_a_stage = want.clone();
    of_a_stage.physicals.insert(STAGE.to_string(), BTreeSet::new());
    let missing = rows_missing("orders", &of_a_stage, std::slice::from_ref(&seen));
    assert!(
        missing.len() == 1 && missing[0].contains("has not both rows of"),
        "the physical with no rows is reported: {missing:?}"
    );

    // a member left behind is reported, each by whom it has not taken; so is a stop the model's pulls noted
    let mut world = World::new();
    assert_eq!(world.not_level(), Vec::<String>::new(), "premise: the members start level");
    world.steps("A.write(items/1)@120");
    let behind: Vec<String> = world
        .not_level()
        .iter()
        .map(|line| line.split(", from").next().unwrap().to_string())
        .collect();
    assert_eq!(
        behind,
        ["B has not taken what A serves", "C has not taken what A serves"],
        "the members that have not taken A's write"
    );
    world.steps("B<-A entries; C<-A entries");
    assert_eq!(world.not_level(), Vec::<String>::new(), "taken");
    world.cluster.note("B<-A: stuck at an entry for orders it cannot get".into());
    let noted = world.not_level();
    assert!(noted.len() == 1 && noted[0].contains("stuck at an entry"), "{noted:?}");
}

// -- What each row's deliveries bring ------------------------------------------------------------

const DROPPED_STAGE_UNDER_A_RECREATION: Counts = &[
    (Arrived::Stage, ArrivalRoute::Window, Sign::Row, true, 2),
    (Arrived::Stage, ArrivalRoute::Window, Sign::Made, true, 2),
    (Arrived::Stage, ArrivalRoute::WholePull, Sign::Row, true, 2),
    (Arrived::Bind, ArrivalRoute::Window, Sign::InEffect, true, 2),
    (Arrived::Bind, ArrivalRoute::WholePull, Sign::InEffect, true, 2),
    (Arrived::SwappedDrop, ArrivalRoute::Window, Sign::InEffect, true, 2),
    (Arrived::SwappedDrop, ArrivalRoute::WholePull, Sign::InEffect, true, 2),
    (Arrived::Recreate, ArrivalRoute::Window, Sign::InEffect, true, 2),
    (Arrived::Recreate, ArrivalRoute::Window, Sign::Made, true, 2),
    (Arrived::Recreate, ArrivalRoute::WholePull, Sign::InEffect, true, 2),
    (Arrived::Recreate, ArrivalRoute::WholePull, Sign::Made, true, 2),
    (Arrived::Create, ArrivalRoute::WholePull, Sign::Made, true, 2),
];
const LATER_OWN_WRITE: Counts = &[
    (Arrived::Stage, ArrivalRoute::Window, Sign::Row, true, 2),
    (Arrived::Stage, ArrivalRoute::Window, Sign::Made, true, 2),
    (Arrived::Stage, ArrivalRoute::WholePull, Sign::Row, true, 3),
    (Arrived::Stage, ArrivalRoute::WholePull, Sign::Made, true, 3),
    (Arrived::Bind, ArrivalRoute::Window, Sign::InEffect, true, 2),
    (Arrived::Bind, ArrivalRoute::ReplayParked, Sign::Parked, true, 1),
    (Arrived::Bind, ArrivalRoute::ReleasedByWindow, Sign::InEffect, true, 1),
    (Arrived::Bind, ArrivalRoute::WholePull, Sign::InEffect, true, 2),
    (Arrived::Create, ArrivalRoute::WholePull, Sign::Made, true, 4),
];
const LOST_BINDING: Counts = &[
    (Arrived::Stage, ArrivalRoute::Window, Sign::Row, true, 2),
    (Arrived::Stage, ArrivalRoute::Window, Sign::Made, true, 2),
    (Arrived::Stage, ArrivalRoute::WholePull, Sign::Row, true, 2),
    (Arrived::Stage, ArrivalRoute::WholePull, Sign::Made, true, 2),
    (Arrived::Bind, ArrivalRoute::Window, Sign::InEffect, true, 2),
    (Arrived::Bind, ArrivalRoute::ReplayParked, Sign::Parked, true, 1),
    (Arrived::Bind, ArrivalRoute::ReleasedByWindow, Sign::InEffect, true, 1),
    (Arrived::Bind, ArrivalRoute::WholePull, Sign::InEffect, true, 2),
    (Arrived::Create, ArrivalRoute::WholePull, Sign::Made, true, 2),
];
const LOST_DROP: Counts = &[
    (Arrived::Stage, ArrivalRoute::Window, Sign::Row, true, 2),
    (Arrived::Stage, ArrivalRoute::Window, Sign::Made, true, 2),
    (Arrived::Stage, ArrivalRoute::WholePull, Sign::Row, true, 2),
    (Arrived::Bind, ArrivalRoute::Window, Sign::InEffect, true, 2),
    (Arrived::Bind, ArrivalRoute::WholePull, Sign::InEffect, true, 2),
    (Arrived::SwappedDrop, ArrivalRoute::Window, Sign::InEffect, true, 2),
    (Arrived::SwappedDrop, ArrivalRoute::ReplayParked, Sign::Parked, true, 1),
    (Arrived::SwappedDrop, ArrivalRoute::ReleasedByWindow, Sign::InEffect, true, 1),
    (Arrived::SwappedDrop, ArrivalRoute::WholePull, Sign::InEffect, true, 2),
    (Arrived::Create, ArrivalRoute::WholePull, Sign::Made, true, 2),
];
const LOST_RECREATION: Counts = &[
    (Arrived::Stage, ArrivalRoute::Window, Sign::Row, true, 2),
    (Arrived::Stage, ArrivalRoute::Window, Sign::Made, true, 2),
    (Arrived::Stage, ArrivalRoute::WholePull, Sign::Row, true, 2),
    (Arrived::Bind, ArrivalRoute::Window, Sign::InEffect, true, 2),
    (Arrived::Bind, ArrivalRoute::WholePull, Sign::InEffect, true, 2),
    (Arrived::SwappedDrop, ArrivalRoute::Window, Sign::InEffect, true, 2),
    (Arrived::SwappedDrop, ArrivalRoute::WholePull, Sign::InEffect, true, 2),
    (Arrived::Recreate, ArrivalRoute::Window, Sign::InEffect, true, 2),
    (Arrived::Recreate, ArrivalRoute::Window, Sign::Made, true, 2),
    (Arrived::Recreate, ArrivalRoute::ReplayParked, Sign::Parked, true, 1),
    (Arrived::Recreate, ArrivalRoute::ReplayParked, Sign::Made, true, 1),
    (Arrived::Recreate, ArrivalRoute::ReleasedByWindow, Sign::InEffect, true, 1),
    (Arrived::Recreate, ArrivalRoute::WholePull, Sign::InEffect, true, 2),
    (Arrived::Recreate, ArrivalRoute::WholePull, Sign::Made, true, 2),
    (Arrived::Create, ArrivalRoute::WholePull, Sign::Made, true, 2),
];
const LOST_STAGE_AND_BINDING: Counts = &[
    (Arrived::Stage, ArrivalRoute::Window, Sign::Row, true, 2),
    (Arrived::Stage, ArrivalRoute::Window, Sign::Made, true, 2),
    (Arrived::Stage, ArrivalRoute::ReplayApplied, Sign::Row, true, 1),
    (Arrived::Stage, ArrivalRoute::ReplayApplied, Sign::Made, true, 1),
    (Arrived::Stage, ArrivalRoute::WholePull, Sign::Row, true, 2),
    (Arrived::Stage, ArrivalRoute::WholePull, Sign::Made, true, 2),
    (Arrived::Bind, ArrivalRoute::Window, Sign::InEffect, true, 2),
    (Arrived::Bind, ArrivalRoute::ReplayParked, Sign::Parked, true, 1),
    (Arrived::Bind, ArrivalRoute::ReleasedByWindow, Sign::InEffect, true, 1),
    (Arrived::Bind, ArrivalRoute::WholePull, Sign::InEffect, true, 2),
    (Arrived::Create, ArrivalRoute::WholePull, Sign::Made, true, 2),
];
const FREE_RECREATION_ALONE: Counts = &[
    (Arrived::Create, ArrivalRoute::WholePull, Sign::Made, true, 4),
    (Arrived::Drop, ArrivalRoute::Window, Sign::Tombstone, true, 1),
    (Arrived::Drop, ArrivalRoute::WholePull, Sign::Tombstone, true, 2),
];
const FREE_DROP_FIRST: Counts = &[
    (Arrived::Create, ArrivalRoute::Free, Sign::Made, true, 1),
    (Arrived::Create, ArrivalRoute::WholePull, Sign::Made, true, 4),
    (Arrived::Drop, ArrivalRoute::Window, Sign::Tombstone, true, 1),
    (Arrived::Drop, ArrivalRoute::Free, Sign::Tombstone, true, 1),
    (Arrived::Drop, ArrivalRoute::WholePull, Sign::Tombstone, true, 2),
];
const FREE_DATABASE_DROP: Counts = &[
    (Arrived::Create, ArrivalRoute::Free, Sign::Made, true, 1),
    (Arrived::Create, ArrivalRoute::WholePull, Sign::Made, true, 2),
    (Arrived::DatabaseDrop, ArrivalRoute::Window, Sign::Tombstone, true, 1),
    (Arrived::DatabaseDrop, ArrivalRoute::Free, Sign::Tombstone, true, 1),
    (Arrived::DatabaseDrop, ArrivalRoute::WholePull, Sign::Tombstone, true, 2),
];
const FREE_SWAP_BEFORE_AN_OLDER_WRITE: Counts = &[
    (Arrived::Stage, ArrivalRoute::Free, Sign::Row, true, 1),
    (Arrived::Stage, ArrivalRoute::WholePull, Sign::Row, true, 2),
    (Arrived::Bind, ArrivalRoute::Free, Sign::InEffect, true, 1),
    (Arrived::Bind, ArrivalRoute::WholePull, Sign::InEffect, true, 2),
    (Arrived::SwappedDrop, ArrivalRoute::Free, Sign::InEffect, true, 1),
    (Arrived::SwappedDrop, ArrivalRoute::WholePull, Sign::InEffect, true, 2),
    (Arrived::Recreate, ArrivalRoute::Free, Sign::InEffect, true, 1),
    (Arrived::Recreate, ArrivalRoute::Free, Sign::Made, true, 1),
    (Arrived::Recreate, ArrivalRoute::WholePull, Sign::InEffect, true, 2),
    (Arrived::Recreate, ArrivalRoute::WholePull, Sign::Made, true, 2),
    (Arrived::Create, ArrivalRoute::WholePull, Sign::Made, true, 2),
];
const BINDING_BY_A_WHOLE_PULL: Counts = &[
    (Arrived::Stage, ArrivalRoute::Window, Sign::Row, true, 2),
    (Arrived::Stage, ArrivalRoute::Window, Sign::Made, true, 2),
    (Arrived::Stage, ArrivalRoute::WholePull, Sign::Row, true, 2),
    (Arrived::Stage, ArrivalRoute::WholePull, Sign::Made, true, 2),
    (Arrived::Bind, ArrivalRoute::Window, Sign::InEffect, true, 2),
    (Arrived::Bind, ArrivalRoute::ReplayParked, Sign::Parked, true, 1),
    (Arrived::Bind, ArrivalRoute::ReleasedByWholePull, Sign::InEffect, true, 1),
    (Arrived::Bind, ArrivalRoute::WholePull, Sign::InEffect, true, 2),
    (Arrived::Create, ArrivalRoute::WholePull, Sign::Made, true, 2),
];
const DROP_BY_A_WHOLE_PULL: Counts = &[
    (Arrived::Stage, ArrivalRoute::Window, Sign::Row, true, 2),
    (Arrived::Stage, ArrivalRoute::Window, Sign::Made, true, 2),
    (Arrived::Stage, ArrivalRoute::WholePull, Sign::Row, true, 2),
    (Arrived::Bind, ArrivalRoute::Window, Sign::InEffect, true, 2),
    (Arrived::Bind, ArrivalRoute::WholePull, Sign::InEffect, true, 2),
    (Arrived::SwappedDrop, ArrivalRoute::Window, Sign::InEffect, true, 2),
    (Arrived::SwappedDrop, ArrivalRoute::ReplayParked, Sign::Parked, true, 1),
    (Arrived::SwappedDrop, ArrivalRoute::ReleasedByWholePull, Sign::InEffect, true, 1),
    (Arrived::SwappedDrop, ArrivalRoute::WholePull, Sign::InEffect, true, 2),
    (Arrived::Create, ArrivalRoute::WholePull, Sign::Made, true, 2),
];
const RECREATION_BY_A_WHOLE_PULL: Counts = &[
    (Arrived::Stage, ArrivalRoute::Window, Sign::Row, true, 2),
    (Arrived::Stage, ArrivalRoute::Window, Sign::Made, true, 2),
    (Arrived::Stage, ArrivalRoute::WholePull, Sign::Row, true, 2),
    (Arrived::Bind, ArrivalRoute::Window, Sign::InEffect, true, 2),
    (Arrived::Bind, ArrivalRoute::WholePull, Sign::InEffect, true, 2),
    (Arrived::SwappedDrop, ArrivalRoute::Window, Sign::InEffect, true, 2),
    (Arrived::SwappedDrop, ArrivalRoute::WholePull, Sign::InEffect, true, 2),
    (Arrived::Recreate, ArrivalRoute::Window, Sign::InEffect, true, 2),
    (Arrived::Recreate, ArrivalRoute::Window, Sign::Made, true, 2),
    (Arrived::Recreate, ArrivalRoute::ReplayParked, Sign::Parked, true, 1),
    (Arrived::Recreate, ArrivalRoute::ReplayParked, Sign::Made, true, 1),
    (Arrived::Recreate, ArrivalRoute::ReleasedByWholePull, Sign::InEffect, true, 1),
    (Arrived::Recreate, ArrivalRoute::WholePull, Sign::InEffect, true, 2),
    (Arrived::Recreate, ArrivalRoute::WholePull, Sign::Made, true, 2),
    (Arrived::Create, ArrivalRoute::WholePull, Sign::Made, true, 2),
];
const THREE_LOST: Counts = &[
    (Arrived::Stage, ArrivalRoute::Window, Sign::Row, true, 2),
    (Arrived::Stage, ArrivalRoute::Window, Sign::Made, true, 2),
    (Arrived::Stage, ArrivalRoute::WholePull, Sign::Row, true, 2),
    (Arrived::Bind, ArrivalRoute::Window, Sign::InEffect, true, 2),
    (Arrived::Bind, ArrivalRoute::ReplayParked, Sign::Parked, true, 1),
    (Arrived::Bind, ArrivalRoute::ReleasedByWindow, Sign::InEffect, true, 1),
    (Arrived::Bind, ArrivalRoute::WholePull, Sign::InEffect, true, 2),
    (Arrived::SwappedDrop, ArrivalRoute::Window, Sign::InEffect, true, 3),
    (Arrived::SwappedDrop, ArrivalRoute::WholePull, Sign::InEffect, true, 2),
    (Arrived::Recreate, ArrivalRoute::Window, Sign::InEffect, true, 3),
    (Arrived::Recreate, ArrivalRoute::Window, Sign::Made, true, 3),
    (Arrived::Recreate, ArrivalRoute::WholePull, Sign::InEffect, true, 2),
    (Arrived::Recreate, ArrivalRoute::WholePull, Sign::Made, true, 2),
    (Arrived::Create, ArrivalRoute::WholePull, Sign::Made, true, 2),
];
const PLAIN_REPLAYED_CREATION: Counts = &[
    (Arrived::Create, ArrivalRoute::Window, Sign::Made, true, 2),
    (Arrived::Create, ArrivalRoute::ReplayApplied, Sign::Made, true, 1),
    (Arrived::Create, ArrivalRoute::WholePull, Sign::Made, true, 4),
    (Arrived::Drop, ArrivalRoute::Window, Sign::Tombstone, true, 2),
    (Arrived::Drop, ArrivalRoute::WholePull, Sign::Tombstone, true, 2),
];
const PLAIN_REPLAYED_DROP: Counts = &[
    (Arrived::Create, ArrivalRoute::WholePull, Sign::Made, true, 2),
    (Arrived::Drop, ArrivalRoute::Window, Sign::Tombstone, true, 2),
    (Arrived::Drop, ArrivalRoute::ReplayApplied, Sign::Tombstone, true, 1),
    (Arrived::Drop, ArrivalRoute::WholePull, Sign::Tombstone, true, 2),
];
const PLAIN_REPLAYED_DATABASE_DROP: Counts = &[
    (Arrived::DatabaseDrop, ArrivalRoute::Window, Sign::Tombstone, true, 2),
    (Arrived::DatabaseDrop, ArrivalRoute::ReplayApplied, Sign::Tombstone, true, 1),
    (Arrived::DatabaseDrop, ArrivalRoute::WholePull, Sign::Tombstone, true, 2),
];
const LATE_WRITE_EVERY_RUN: Counts = &[
    (Arrived::Stage, ArrivalRoute::Window, Sign::Row, true, 1),
    (Arrived::Stage, ArrivalRoute::Window, Sign::Made, true, 1),
    (Arrived::Stage, ArrivalRoute::Free, Sign::Row, true, 1),
    (Arrived::Stage, ArrivalRoute::Free, Sign::Made, true, 1),
    (Arrived::Stage, ArrivalRoute::WholePull, Sign::Row, true, 2),
    (Arrived::Stage, ArrivalRoute::WholePull, Sign::Made, true, 2),
    (Arrived::Bind, ArrivalRoute::Window, Sign::InEffect, true, 1),
    (Arrived::Bind, ArrivalRoute::Free, Sign::InEffect, true, 1),
    (Arrived::Bind, ArrivalRoute::WholePull, Sign::InEffect, true, 2),
    (Arrived::Create, ArrivalRoute::WholePull, Sign::Made, true, 2),
];
const STAGE_ABOVE_THE_DROP: Counts = &[
    (Arrived::Stage, ArrivalRoute::WholePull, Sign::Row, true, 2),
    (Arrived::Stage, ArrivalRoute::WholePull, Sign::Made, true, 2),
    (Arrived::Stage, ArrivalRoute::ScopedPull, Sign::Row, true, 1),
    (Arrived::Stage, ArrivalRoute::ScopedPull, Sign::Made, true, 1),
    (Arrived::Create, ArrivalRoute::WholePull, Sign::Made, true, 4),
    (Arrived::Drop, ArrivalRoute::WholePull, Sign::Tombstone, true, 2),
];
const STAGE_BELOW_THE_DROP: Counts = &[
    (Arrived::Stage, ArrivalRoute::WholePull, Sign::Row, true, 2),
    (Arrived::Stage, ArrivalRoute::WholePull, Sign::Made, true, 2),
    (Arrived::Stage, ArrivalRoute::ScopedPull, Sign::Row, true, 1),
    (Arrived::Stage, ArrivalRoute::ScopedPull, Sign::Made, true, 1),
    (Arrived::SwappedDrop, ArrivalRoute::WholePull, Sign::InEffect, true, 2),
    (Arrived::SwappedDrop, ArrivalRoute::ScopedPull, Sign::InEffect, false, 1),
    (Arrived::Create, ArrivalRoute::WholePull, Sign::Made, true, 2),
];
const STAGE_AND_NO_IDENTITY: Counts = &[
    (Arrived::Stage, ArrivalRoute::WholePull, Sign::Row, true, 2),
    (Arrived::Stage, ArrivalRoute::WholePull, Sign::Made, true, 2),
    (Arrived::Stage, ArrivalRoute::ScopedPull, Sign::Row, true, 1),
    (Arrived::Stage, ArrivalRoute::ScopedPull, Sign::Made, true, 1),
    (Arrived::SwappedDrop, ArrivalRoute::WholePull, Sign::InEffect, true, 2),
    (Arrived::SwappedDrop, ArrivalRoute::ScopedPull, Sign::InEffect, false, 1),
    (Arrived::Create, ArrivalRoute::WholePull, Sign::Made, true, 2),
];
const A_RECREATION_BY_A_SCOPED_PULL: Counts = &[
    (Arrived::Stage, ArrivalRoute::WholePull, Sign::Row, true, 2),
    (Arrived::Bind, ArrivalRoute::WholePull, Sign::InEffect, true, 2),
    (Arrived::SwappedDrop, ArrivalRoute::WholePull, Sign::InEffect, true, 2),
    (Arrived::Recreate, ArrivalRoute::WholePull, Sign::InEffect, true, 2),
    (Arrived::Recreate, ArrivalRoute::WholePull, Sign::Made, true, 2),
    (Arrived::Recreate, ArrivalRoute::ScopedPull, Sign::Made, true, 1),
    (Arrived::Create, ArrivalRoute::WholePull, Sign::Made, true, 2),
];
const LATE_WRITE_INTO_A_STAGE: Counts = &[
    (Arrived::Stage, ArrivalRoute::Window, Sign::Row, true, 2),
    (Arrived::Stage, ArrivalRoute::Window, Sign::Made, true, 2),
    (Arrived::Stage, ArrivalRoute::WholePull, Sign::Row, true, 2),
    (Arrived::Bind, ArrivalRoute::Window, Sign::InEffect, true, 2),
    (Arrived::Bind, ArrivalRoute::WholePull, Sign::InEffect, true, 2),
    (Arrived::SwappedDrop, ArrivalRoute::Window, Sign::InEffect, true, 2),
    (Arrived::SwappedDrop, ArrivalRoute::WholePull, Sign::InEffect, true, 2),
    (Arrived::Create, ArrivalRoute::WholePull, Sign::Made, true, 2),
];
const PLAIN_BY_SCOPED_PULLS: Counts = &[
    (Arrived::Create, ArrivalRoute::ScopedPull, Sign::Made, true, 1),
    (Arrived::Drop, ArrivalRoute::Window, Sign::Tombstone, true, 2),
    (Arrived::Drop, ArrivalRoute::WholePull, Sign::Tombstone, true, 2),
    (Arrived::Drop, ArrivalRoute::ScopedPull, Sign::Tombstone, true, 1),
    (Arrived::DatabaseDrop, ArrivalRoute::WholePull, Sign::Tombstone, true, 2),
];
const PLAIN_BY_WINDOWS: Counts = &[
    (Arrived::Create, ArrivalRoute::Window, Sign::Made, true, 2),
    (Arrived::Drop, ArrivalRoute::Window, Sign::Tombstone, true, 2),
    (Arrived::DatabaseDrop, ArrivalRoute::Window, Sign::Tombstone, true, 2),
    (Arrived::DatabaseDrop, ArrivalRoute::WholePull, Sign::Tombstone, true, 2),
];
const WRITES_INTO_A_STAGE: Counts = &[
    (Arrived::Stage, ArrivalRoute::Window, Sign::Row, true, 2),
    (Arrived::Stage, ArrivalRoute::Window, Sign::Made, true, 2),
    (Arrived::Stage, ArrivalRoute::WholePull, Sign::Row, true, 2),
    (Arrived::Stage, ArrivalRoute::WholePull, Sign::Made, true, 2),
    (Arrived::Bind, ArrivalRoute::Window, Sign::InEffect, true, 2),
    (Arrived::Bind, ArrivalRoute::ReplayParked, Sign::Parked, true, 1),
    (Arrived::Bind, ArrivalRoute::ReleasedByWindow, Sign::InEffect, true, 1),
    (Arrived::Bind, ArrivalRoute::WholePull, Sign::InEffect, true, 2),
    (Arrived::Create, ArrivalRoute::WholePull, Sign::Made, true, 2),
];
const WRITES_INTO_A_RECREATION: Counts = &[
    (Arrived::Stage, ArrivalRoute::Window, Sign::Row, true, 2),
    (Arrived::Stage, ArrivalRoute::Window, Sign::Made, true, 2),
    (Arrived::Stage, ArrivalRoute::WholePull, Sign::Row, true, 2),
    (Arrived::Bind, ArrivalRoute::Window, Sign::InEffect, true, 2),
    (Arrived::Bind, ArrivalRoute::WholePull, Sign::InEffect, true, 2),
    (Arrived::SwappedDrop, ArrivalRoute::Window, Sign::InEffect, true, 2),
    (Arrived::SwappedDrop, ArrivalRoute::WholePull, Sign::InEffect, true, 2),
    (Arrived::Recreate, ArrivalRoute::Window, Sign::InEffect, true, 2),
    (Arrived::Recreate, ArrivalRoute::Window, Sign::Made, true, 2),
    (Arrived::Recreate, ArrivalRoute::ReplayParked, Sign::Parked, true, 1),
    (Arrived::Recreate, ArrivalRoute::ReplayParked, Sign::Made, true, 1),
    (Arrived::Recreate, ArrivalRoute::ReleasedByWindow, Sign::InEffect, true, 1),
    (Arrived::Recreate, ArrivalRoute::WholePull, Sign::InEffect, true, 2),
    (Arrived::Recreate, ArrivalRoute::WholePull, Sign::Made, true, 2),
    (Arrived::Create, ArrivalRoute::WholePull, Sign::Made, true, 2),
];

const RELEASE_BY_A_GRANT_ALONE: Counts = &[
    (Arrived::Stage, ArrivalRoute::Window, Sign::Row, true, 1),
    (Arrived::Stage, ArrivalRoute::Window, Sign::Made, true, 1),
    (Arrived::Stage, ArrivalRoute::WholePull, Sign::Row, true, 2),
    (Arrived::Stage, ArrivalRoute::WholePull, Sign::Made, true, 2),
    (Arrived::SwappedDrop, ArrivalRoute::ReplayParked, Sign::Parked, true, 1),
    (Arrived::SwappedDrop, ArrivalRoute::ReleasedByWholePull, Sign::InEffect, true, 1),
    (Arrived::SwappedDrop, ArrivalRoute::WholePull, Sign::InEffect, true, 2),
    (Arrived::Create, ArrivalRoute::WholePull, Sign::Made, true, 2),
];

/// Every row's counts: what [`every_arrival_cell_has_a_row_or_a_reason`] reads the floors from.
const EVERY_ROW: [Counts; 28] = [
    RELEASE_BY_A_GRANT_ALONE,
    DROPPED_STAGE_UNDER_A_RECREATION,
    LATER_OWN_WRITE,
    LOST_BINDING,
    LOST_DROP,
    LOST_RECREATION,
    LOST_STAGE_AND_BINDING,
    FREE_RECREATION_ALONE,
    FREE_DROP_FIRST,
    FREE_DATABASE_DROP,
    FREE_SWAP_BEFORE_AN_OLDER_WRITE,
    BINDING_BY_A_WHOLE_PULL,
    DROP_BY_A_WHOLE_PULL,
    RECREATION_BY_A_WHOLE_PULL,
    THREE_LOST,
    PLAIN_REPLAYED_CREATION,
    PLAIN_REPLAYED_DROP,
    PLAIN_REPLAYED_DATABASE_DROP,
    LATE_WRITE_EVERY_RUN,
    STAGE_ABOVE_THE_DROP,
    STAGE_BELOW_THE_DROP,
    STAGE_AND_NO_IDENTITY,
    A_RECREATION_BY_A_SCOPED_PULL,
    LATE_WRITE_INTO_A_STAGE,
    PLAIN_BY_SCOPED_PULLS,
    PLAIN_BY_WINDOWS,
    WRITES_INTO_A_STAGE,
    WRITES_INTO_A_RECREATION,
];

// -- Pins of whole worlds: the matcher ------------------------------------------------------------------------------

/// A receiver of a pinned world: the member the entries were delivered to, or the joiner taken from it.
const MEMBER: usize = 0;
const JOINER: usize = 1;

/// One line of a pinned world: the view of `seat` differs in `column` and holds exactly `held`, until `key` lifts it. The
/// value is spelled in the world's labels, so that it does not move with the clock.
#[derive(Clone, Copy, Debug)]
struct Line {
    seat: usize,
    column: Column,
    held: &'static str,
    key: Key,
}

/// The world's name of each of its entries.
type Labels = [(&'static str, Stamp)];

fn label(labels: &Labels, stamp: Option<Stamp>) -> String {
    let Some(stamp) = stamp else { return "none".into() };
    labels
        .iter()
        .find(|(_, s)| *s == stamp)
        .map_or_else(|| format!("{stamp:?}"), |(name, _)| (*name).to_string())
}

/// What `view` holds in `column`, as a line spells it. Identity has two values, whether the collection named like the name
/// is held: a view has no creation to spell. Presence is the collection tombstones the view holds, the identity's and then
/// that of each physical the facts name, as they are read, whatever the pins want of them.
fn held_value(labels: &Labels, view: &View, column: Column) -> String {
    let each = |rows: Vec<(String, Option<Stamp>)>| -> String {
        let rows: Vec<String> =
            rows.into_iter().map(|(of, at)| format!("{of}={}", label(labels, at))).collect();
        rows.join(", ")
    };
    match column {
        Column::Identity => {
            if view.identity_stands { "stands" } else { "does not stand" }.to_string()
        }
        Column::Register => {
            let events: Vec<String> = view
                .register
                .iter()
                .map(|(stamp, event)| {
                    let kind = match event {
                        RegisterEvent::Bind { .. } => "Bind",
                        RegisterEvent::Create { .. } => "Create",
                        RegisterEvent::LogicalDrop => "LogicalDrop",
                    };
                    format!("{}:{kind}", label(labels, Some(*stamp)))
                })
                .collect();
            format!("{{{}}}", events.join(", "))
        }
        Column::Superseded => {
            each(view.superseded.iter().map(|(of, at)| (of.clone(), *at)).collect())
        }
        // the collection tombstones a view holds: the identity's, then each physical's
        Column::Presence => each(
            std::iter::once(("orders".to_string(), view.own_tombstone))
                .chain(view.physicals.iter().map(|(of, p)| (of.clone(), p.collection_tombstone)))
                .collect(),
        ),
        // what ended the id, as (through, floor): the floor is a clock reading, spelled as the entry that made it
        Column::Ended => view
            .ended
            .iter()
            .map(|(of, (through, floor, _owned))| {
                let floor = floor.map_or_else(
                    || "none".to_string(),
                    |hlc| {
                        labels
                            .iter()
                            .find(|(_, s)| s.hlc == hlc)
                            .map_or_else(|| format!("{hlc:?}"), |(name, _)| (*name).to_string())
                    },
                );
                format!("{of}=({}, {floor})", label(labels, *through))
            })
            .collect::<Vec<_>>()
            .join(", "),
        other => panic!("no pinned value is spelled for {other:?}"),
    }
}

/// How `views` (the member's, then its joiner's) miss the `lines`, with the changes `landed` in and the kinds `converted`
/// converted: empty where the differences, by receiver and column, are exactly those of the lines not lifted, and each such
/// line's view holds the line's value.
fn pins_missed(
    want: &Expected,
    views: &[View],
    lines: &[Line],
    labels: &Labels,
    (landed, converted): (&[Change], &[Kind]),
) -> Vec<String> {
    let differences = compare(want, views);
    let held: Vec<&Line> =
        lines.iter().filter(|line| !line.key.lifted(landed, converted)).collect();
    let mut missed = Vec::new();
    for d in &differences {
        if !held.iter().any(|line| line.seat == d.member && line.column == d.column) {
            missed.push(format!(
                "no line: receiver {} differs in {:?}: {}",
                d.member, d.column, d.detail
            ));
        }
    }
    for line in held {
        if !differences.iter().any(|d| d.member == line.seat && d.column == line.column) {
            missed
                .push(format!("no difference: receiver {} agrees in {:?}", line.seat, line.column));
            continue;
        }
        let value = held_value(labels, &views[line.seat], line.column);
        if value != line.held {
            missed.push(format!(
                "another value: receiver {} in {:?} holds {value}, pinned {}",
                line.seat, line.column, line.held
            ));
        }
    }
    missed
}

/// A receiver that is no member of the cluster, in `seat`.
fn receiver_view(e: &Engine, seat: Seat, want: &Expected) -> View {
    let mut view = held_by(e, "orders", want).unwrap();
    view.seat = seat;
    view
}

/// A fresh member on the world's clock.
fn fresh_member(base: u64) -> (Engine, tempfile::TempDir) {
    let dir = tempfile::tempdir().unwrap();
    let engine = Engine::open(&dir.path().join("kimmy.redb")).unwrap();
    model_clock(&engine, base);
    (engine, dir)
}

/// Both receivers of a pinned world as their rows need them: the stage served, nothing parked and nothing left over.
/// Answers their views, the member's and then the joiner's it was taken from.
fn receivers(base: u64, member: &Engine, want: &Expected, what: &str) -> [View; 2] {
    let joiner = Joiner::join(base, member).unwrap_or_else(|e| panic!("{what}: no joiner: {e}"));
    let views = [
        receiver_view(member, Seat::Member, want),
        receiver_view(&joiner.engine, joiner.seat, want),
    ];
    for (receiver, (e, view)) in [member, &joiner.engine].iter().zip(&views).enumerate() {
        assert_eq!(
            view.serves,
            Serves::Stage(STAGE.into()),
            "premise: {what}, receiver {receiver}"
        );
        // a parked event is among what may not be left over
        assert_eq!(
            leftovers(e, &[("orders", want)]).unwrap(),
            Vec::<String>::new(),
            "premise: {what}, receiver {receiver}"
        );
    }
    views
}

// -- One history, every causal order --------------------------------------------------------------------------------

/// What an order of the one history ends as.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Shape {
    /// B arrives after C2: equal to the function.
    Equal,
    /// B arrives before D and before C2: D takes effect after the binding, as a logical drop.
    DropAfterBinding,
    /// D arrives before B and B before C2: the binding seeds D, and C2 is made, hidden.
    SeededThenMade,
}

/// The ten interleavings of A's and B's C0 < D < C2 with C's S < B.
const HISTORY_ORDERS: [(&str, Shape); 10] = [
    ("S B C0 D C2", Shape::DropAfterBinding),
    ("S C0 B D C2", Shape::DropAfterBinding),
    ("S C0 D B C2", Shape::SeededThenMade),
    ("S C0 D C2 B", Shape::Equal),
    ("C0 S B D C2", Shape::DropAfterBinding),
    ("C0 S D B C2", Shape::SeededThenMade),
    ("C0 S D C2 B", Shape::Equal),
    ("C0 D S B C2", Shape::SeededThenMade),
    ("C0 D S C2 B", Shape::Equal),
    ("C0 D C2 S B", Shape::Equal),
];

const HISTORY_KINDS: &[Kind] = &[Kind::Create, Kind::Drop, Kind::Stage, Kind::Bind];

const fn history_line(seat: usize, column: Column, held: &'static str, lifts: Lifts) -> Line {
    Line { seat, column, held, key: Key { lifts, kinds: HISTORY_KINDS } }
}

const THE_SEEDED_DROP: &str = "{D:LogicalDrop, B:Bind}";
const SUPERSEDED_AT_THE_DROP: &str = "orders=D, orders.__stg.a1=none";

const BY_THE_DROP_RULE: Lifts = Lifts::All(&[Change::DropRule]);
const BY_THE_SEED: Lifts = Lifts::All(&[Change::NoSeed]);
const BY_THE_CREATION_ARM: Lifts = Lifts::All(&[Change::CreationArm]);
/// The joiner's tombstone of the identity the member holds hidden: whichever of the two lands first reds it.
const BY_THE_CREATION_ARM_OR_THE_FIRST_ROW: Lifts =
    Lifts::Any(&[Change::CreationArm, Change::FirstRow]);

const DROP_AFTER_BINDING: [Line; 4] = [
    history_line(MEMBER, Column::Register, THE_SEEDED_DROP, BY_THE_DROP_RULE),
    history_line(MEMBER, Column::Superseded, SUPERSEDED_AT_THE_DROP, BY_THE_DROP_RULE),
    history_line(JOINER, Column::Register, THE_SEEDED_DROP, BY_THE_DROP_RULE),
    history_line(JOINER, Column::Superseded, SUPERSEDED_AT_THE_DROP, BY_THE_DROP_RULE),
];

const SEEDED_THEN_MADE: [Line; 6] = [
    history_line(MEMBER, Column::Register, THE_SEEDED_DROP, BY_THE_SEED),
    history_line(MEMBER, Column::Superseded, SUPERSEDED_AT_THE_DROP, BY_THE_SEED),
    history_line(MEMBER, Column::Identity, "stands", BY_THE_CREATION_ARM),
    history_line(JOINER, Column::Register, THE_SEEDED_DROP, BY_THE_SEED),
    history_line(JOINER, Column::Superseded, SUPERSEDED_AT_THE_DROP, BY_THE_SEED),
    history_line(
        JOINER,
        Column::Presence,
        "orders=B, orders.__stg.a1=none",
        BY_THE_CREATION_ARM_OR_THE_FIRST_ROW,
    ),
];

fn history_lines(shape: Shape) -> &'static [Line] {
    match shape {
        Shape::Equal => &[],
        Shape::DropAfterBinding => &DROP_AFTER_BINDING,
        Shape::SeededThenMade => &SEEDED_THEN_MADE,
    }
}

/// The one history: A makes `orders` (C0) and drops it (D); B takes both and makes it again (C2); C, having heard nothing,
/// makes a stage (S) and binds it (B).
struct OneHistory {
    world: World,
    entries: [(&'static str, OplogEntry); 5],
    labels: [(&'static str, Stamp); 5],
    want: Expected,
}

impl OneHistory {
    fn new() -> OneHistory {
        let mut world = World::empty();
        let c0 = world.made("A.create(orders)@110");
        let d = world.made("A.drop(orders)@120");
        world.steps("B<-A entries");
        let c2 = world.made("B.create(orders)@130");
        let s = world.stage_by(C as usize, 140);
        let bind = world.bind_by(C as usize, 150, &s);
        let entries = [("C0", c0), ("D", d), ("C2", c2), ("S", s), ("B", bind)];
        let labels = entries.each_ref().map(|(name, entry)| (*name, entry.stamp));
        assert!(
            labels.windows(2).all(|pair| pair[0].1 < pair[1].1),
            "premise: C0 < D < C2 < S < B: {labels:?}"
        );
        let want = world.ledger.expected("orders");
        OneHistory { world, entries, labels, want }
    }

    fn entry(&self, name: &str) -> &OplogEntry {
        &self.entries.iter().find(|(n, _)| *n == name).expect("an entry of the history").1
    }

    /// A fresh member that takes the history in `order`, one window an entry.
    fn member_taking(&self, order: &str) -> (Engine, tempfile::TempDir) {
        let (member, dir) = fresh_member(self.world.cluster.base);
        for name in order.split(' ') {
            deliver(&member, self.entry(name))
                .unwrap_or_else(|e| panic!("premise: {order}: {name} is taken: {e}"));
        }
        (member, dir)
    }
}

/// **PIN: one history in every causal order, and a joiner from each member.** A member differs from the function
/// exactly where the binding arrives before the later creation: its register holds the drop, which the function does not
/// (the drop rule lifts it where the drop arrives after the binding, deleting the seed where the binding seeds it), and
/// where the drop arrived first the later creation is made, hidden (the creation arm). The joiner from such a member
/// holds a tombstone of that identity.
#[test]
fn pin_one_history_in_every_causal_order_and_a_joiner_from_each() {
    let history = OneHistory::new();
    let interleavings: BTreeSet<String> = (0..5)
        .flat_map(|at_s| ((at_s + 1)..5).map(move |at_b| (at_s, at_b)))
        .map(|(at_s, at_b)| {
            let mut chain = ["C0", "D", "C2"].into_iter();
            let order: Vec<&str> = (0..5)
                .map(|i| match i {
                    i if i == at_s => "S",
                    i if i == at_b => "B",
                    _ => chain.next().expect("three of the chain"),
                })
                .collect();
            order.join(" ")
        })
        .collect();
    assert_eq!(
        HISTORY_ORDERS.iter().map(|(order, _)| (*order).to_string()).collect::<BTreeSet<_>>(),
        interleavings,
        "premise: every causal order is a row"
    );
    let mut of_the_recorded_first = None;
    for (order, shape) in HISTORY_ORDERS {
        let (member, dir) = history.member_taking(order);
        let views = receivers(history.world.cluster.base, &member, &history.want, order);
        assert_eq!(
            pins_missed(
                &history.want,
                &views,
                history_lines(shape),
                &history.labels,
                (LANDED, CONVERTED)
            ),
            Vec::<String>::new(),
            "{order}"
        );
        if shape == Shape::SeededThenMade {
            let made = found(member.get_collection(DB, "orders"), "get_collection").unwrap();
            assert_eq!(
                made.map(|c| c.created),
                Some(history.entry("C2").stamp.hlc),
                "{order}: the identity that stands is the later creation's"
            );
        }
        if order == "C0 D C2 S B" {
            of_the_recorded_first = Some((member, dir, views));
        }
    }
    // The joiner of the history as it was first recorded: A, which made C0 and D, joins the member of the recorded first
    // order by pages. It is an old member that holds its own tombstone of the identity, so it is seated as a member.
    let (first, _dir, views) =
        of_the_recorded_first.expect("premise: the recorded first order ran");
    let a = history.world.cluster.e(A as usize);
    a.finish_purges_now().unwrap();
    assert!(pages(a, &first, None).unwrap() > 0, "premise: a page was applied");
    let joined = receiver_view(a, Seat::Member, &history.want);
    assert_eq!(
        pins_missed(
            &history.want,
            &[views[MEMBER].clone(), joined.clone()],
            &[],
            &history.labels,
            (LANDED, CONVERTED)
        ),
        Vec::<String>::new(),
        "the old member that joins"
    );
    assert_eq!(
        label(&history.labels, joined.own_tombstone),
        "B",
        "its tombstone of the identity is at the binding after the join (no column compares its stamp)"
    );
}

/// `view` with `column` made to agree with the function.
fn made_to_agree(want: &Expected, mut view: View, column: Column, first: &View) -> View {
    match column {
        Column::Ended => view.ended = first.ended.clone(),
        Column::Register => view.register = as_stored(&want.answer.register),
        Column::Superseded => view.superseded = want.answer.superseded.clone(),
        Column::Identity => view.identity_stands = want.answer.identity_stands,
        Column::Presence => view.own_tombstone = None,
        other => panic!("no line is of {other:?}"),
    }
    view
}

/// `view` with a third value in `column`: neither the pinned one nor the function's. `None` for a column that has two.
fn made_otherwise(labels: &Labels, mut view: View, column: Column) -> Option<View> {
    let at = |name: &str| labels.iter().find(|(n, _)| *n == name).map(|(_, stamp)| *stamp);
    match column {
        Column::Register => {
            view.register = vec![(at("B")?, RegisterEvent::LogicalDrop)];
        }
        Column::Superseded => {
            view.superseded.insert("orders".into(), Some(at("C2")?));
        }
        Column::Presence => view.own_tombstone = Some(at("D")?),
        Column::Ended => {
            let floor = Some(labels.iter().find(|(n, _)| *n == "C2")?.1.hlc);
            for (_, at_floor, _) in view.ended.values_mut() {
                *at_floor = floor;
            }
        }
        Column::Identity => return None,
        other => panic!("no line is of {other:?}"),
    }
    Some(view)
}

/// What the matcher is for, on the one history's own views: for every line, the receiver made to agree misses it, and so
/// does the receiver holding a third value of the column; and a difference in a column no line names is missed.
#[test]
fn a_member_made_to_agree_or_to_differ_otherwise_misses_its_pin() {
    let history = OneHistory::new();
    let (mut agreed, mut otherwise, mut unnamed) = (0, 0, 0);
    for (order, shape) in HISTORY_ORDERS {
        let (member, _dir) = history.member_taking(order);
        let views = receivers(history.world.cluster.base, &member, &history.want, order);
        let missed_with = |receiver: usize, view: View| {
            let mut views = views.to_vec();
            views[receiver] = view;
            pins_missed(
                &history.want,
                &views,
                history_lines(shape),
                &history.labels,
                (LANDED, CONVERTED),
            )
        };
        assert_eq!(missed_with(MEMBER, views[MEMBER].clone()), Vec::<String>::new(), "{order}");
        let starts =
            |missed: &[String], with: &str| missed.len() == 1 && missed[0].starts_with(with);
        for line in history_lines(shape) {
            let view = &views[line.seat];
            let missed = missed_with(
                line.seat,
                made_to_agree(&history.want, view.clone(), line.column, &views[MEMBER]),
            );
            assert!(starts(&missed, "no difference:"), "{order} {line:?}: {missed:?}");
            agreed += 1;
            if let Some(view) = made_otherwise(&history.labels, view.clone(), line.column) {
                let missed = missed_with(line.seat, view);
                assert!(starts(&missed, "another value:"), "{order} {line:?}: {missed:?}");
                otherwise += 1;
            }
        }
        for receiver in [MEMBER, JOINER] {
            let mut view = views[receiver].clone();
            view.alive.clear();
            let missed = missed_with(receiver, view);
            assert!(starts(&missed, "no line:"), "{order} receiver {receiver}: {missed:?}");
            unnamed += 1;
        }
    }
    // three orders of four lines, three of seven and four of one; of those seven, one is of a column that has two values
    assert_eq!(
        (agreed, otherwise, unnamed),
        (30, 27, 20),
        "every line and every receiver was changed"
    );
}

/// Once a line is lifted the matcher does not hold it: the difference it excused is reported as one with no line, and the
/// lines not lifted are held as before. On the one history's own views, with every line lifted and with some.
#[test]
fn a_lifted_line_is_ignored_and_its_difference_reported() {
    let history = OneHistory::new();
    let (mut lifted_all, mut lifted_some) = (0, 0);
    for (order, shape) in HISTORY_ORDERS {
        let (member, _dir) = history.member_taking(order);
        let views = receivers(history.world.cluster.base, &member, &history.want, order);
        let lines = history_lines(shape);
        let missed = |landed: &[Change], converted: &[Kind]| {
            pins_missed(&history.want, &views, lines, &history.labels, (landed, converted))
        };
        let reported = |missed: &[String]| {
            assert!(missed.iter().all(|m| m.starts_with("no line:")), "{order}: {missed:?}");
            missed.len()
        };
        let of_all = reported(&missed(&EVERY_CHANGE, &EVERY_KIND));
        assert_eq!(of_all, lines.len(), "{order}: every line is lifted, each difference reported");
        lifted_all += of_all;
        if shape == Shape::SeededThenMade {
            // the seed's change alone: the four lines it keys lift, the others are held
            let of_some = reported(&missed(&[Change::NoSeed], HISTORY_KINDS));
            assert_eq!(of_some, 4, "{order}: the register and superseded lines alone");
            lifted_some += of_some;
        }
    }
    // three orders of four lines, three of seven and four of one; the three of seven again with the four of the seed's
    assert_eq!((lifted_all, lifted_some), (30, 12), "premise: every line was lifted");
}

// -- Floor readers (presence first): does any reader see the floor a page joiner lacks? ---------------------------------------------------

/// One entry of `member`'s own that `step` appends.
fn new_of(world: &mut World, member: u8, step: &str) -> OplogEntry {
    let before: BTreeSet<Stamp> =
        own_entries(world.cluster.e(member as usize)).unwrap().keys().copied().collect();
    world.steps(step);
    let mut new: Vec<OplogEntry> = own_entries(world.cluster.e(member as usize))
        .unwrap()
        .into_values()
        .filter(|entry| !before.contains(&entry.stamp))
        .collect();
    assert_eq!(new.len(), 1, "premise: {step} appends one entry: {new:?}");
    new.remove(0)
}

/// The history of the drop `D` of the identity, met as an entry before the name is swapped, with four writes of B's to the identity:
/// two below `D` (B's) and two above it (C's), a write and a delete each, all made by members that never met `D`.
struct FloorWorld {
    world: World,
    /// The entries a member takes before a probe: the creation, two documents, `D`, the recreation, the stage and (if bound) the binding.
    history: Vec<OplogEntry>,
    /// The probes, by name.
    probes: Vec<(&'static str, OplogEntry)>,
    d: Stamp,
}

impl FloorWorld {
    fn new(bound: bool) -> FloorWorld {
        let mut world = World::empty();
        let create = world.made("A.create(orders)@110");
        let one = new_of(&mut world, A, "A.write(orders/1)@111");
        let four = new_of(&mut world, A, "A.write(orders/4)@112");
        world.steps("B<-A entries; C<-A entries");
        let below_write = new_of(&mut world, B, "B.write(orders/2)@115");
        let below_delete = new_of(&mut world, B, "B.delete(orders/1)@116");
        let d = world.made("A.drop(orders)@120");
        let above_write = new_of(&mut world, C, "C.write(orders/3)@125");
        let above_delete = new_of(&mut world, C, "C.delete(orders/4)@126");
        world.steps("B<-A entries");
        let c2 = world.made("B.create(orders)@130");
        let s = world.stage_by(C as usize, 140);
        let mut history = vec![create, one, four, d.clone(), c2, s.clone()];
        if bound {
            history.push(world.bind_by(C as usize, 150, &s));
        }
        assert!(
            below_delete.stamp.hlc < d.stamp.hlc && d.stamp.hlc < above_write.stamp.hlc,
            "premise: two probes below D and two above"
        );
        FloorWorld {
            d: d.stamp,
            world,
            history,
            probes: vec![
                ("write below D", below_write),
                ("delete below D", below_delete),
                ("write above D", above_write),
                ("delete above D", above_delete),
            ],
        }
    }

    /// A member that took the history as entries, and the joiner that took its pages, both then given `probe` (none: neither).
    fn pair(&self, probe: Option<&OplogEntry>) -> (Engine, tempfile::TempDir, Joiner, [String; 2]) {
        let (member, dir) = fresh_member(self.world.cluster.base);
        for entry in &self.history {
            deliver(&member, entry).unwrap();
        }
        let joiner = Joiner::join(self.world.cluster.base, &member).unwrap();
        let mut delivered = [String::new(), String::new()];
        if let Some(probe) = probe {
            for (at, e) in [&member, &joiner.engine].into_iter().enumerate() {
                delivered[at] = match deliver(e, probe) {
                    Ok(()) => "taken".to_string(),
                    Err(stopped) => format!("stopped: {}", stopped.split(':').next().unwrap_or("")),
                };
                e.finish_purges_now().unwrap();
            }
        }
        (member, dir, joiner, delivered)
    }
}

impl FloorWorld {
    /// [`Self::pair`], with `probe` given to the member alone: the joiner has not met it, and is behind the member by it.
    fn pair_member_only(
        &self,
        probe: &OplogEntry,
    ) -> (Engine, tempfile::TempDir, Joiner, [String; 2]) {
        let (member, dir, joiner, _) = self.pair(None);
        let taken = match deliver(&member, probe) {
            Ok(()) => "taken".to_string(),
            Err(stopped) => format!("stopped: {stopped}"),
        };
        member.finish_purges_now().unwrap();
        (member, dir, joiner, [taken, "not delivered".to_string()])
    }
}

/// What the readers of the identity answer on `e`: the floor docs' `floor_of` asks, presence first, the
/// floor the other readers ask (`floor_of_id`, `floor_for` as conflict_winner asks it), the late drop's `removal_time`, the
/// end the gone arm asks (`ended_at`), and the identity's documents 1 to 4 as held (the stamp, and whether it is a delete).
fn what_the_readers_of_the_identity_say(e: &Engine) -> Vec<String> {
    let identity = CollectionId::derive(DB, "orders");
    let mut row = e.get_collection(DB, STAGE).unwrap();
    row.id = identity;
    row.name = "orders".into();
    let docs_floor = {
        let txn = e.begin_write(WriterHolder::Ddl).unwrap();
        let floor = Engine::floor_of(&txn, &row).unwrap();
        drop(txn);
        floor
    };
    let txn = e.db().begin_read().unwrap();
    let mut said = vec![
        format!("docs floor_of (presence first): {docs_floor:?}"),
        format!("floor_of_id: {:?}", e.floor_of_id(identity).unwrap()),
        format!(
            "floor_for (conflict_winner, docs re-pointed): {:?}",
            crate::ended_marks::floor_for(&txn, &row).unwrap()
        ),
        format!("removal_time (late_drop): {:?}", e.removal_time(DB, "orders").unwrap()),
        format!("ended_at (the gone arm re-pointed): {:?}", e.ended_at(identity).unwrap()),
    ];
    let docs = txn.open_table(tables::DOCS).unwrap();
    for n in 1..=4i64 {
        let key = crate::docs::doc_key(&DocId::Int64(n)).unwrap();
        let held = docs.get((identity.0, key.as_slice())).unwrap().map(|raw| {
            let record = codec::decode_doc_record(raw.value()).unwrap();
            (record.stamp.hlc, record.deleted)
        });
        said.push(format!("document {n}: {held:?}"));
    }
    said
}

/// The function's whole answer over what `e` holds of the name, each column spelled.
fn the_fold_of(e: &Engine) -> Vec<String> {
    let txn = e.begin_write(WriterHolder::Ddl).unwrap();
    let (answer, physicals, _) =
        crate::ended_marks::fold_of_what_is_held(&txn, DB, "orders").unwrap();
    drop(txn);
    let register: Vec<String> =
        answer.register.iter().map(|(stamp, ev)| format!("{:?}:{ev:?}", stamp.hlc)).collect();
    vec![
        format!("serves: {:?}", answer.serves),
        format!("floor (the life): {:?}", answer.floor.map(|s| s.hlc)),
        format!("identity_stands: {}", answer.identity_stands),
        format!("alive: {:?}", answer.alive),
        format!(
            "dead: {:?}",
            answer.dead.iter().map(|(k, v)| (k.clone(), v.hlc)).collect::<Vec<_>>()
        ),
        format!("register: {register:?}"),
        format!(
            "superseded: {:?}",
            answer
                .superseded
                .iter()
                .map(|(k, v)| (k.clone(), v.map(|s| s.hlc)))
                .collect::<Vec<_>>()
        ),
        format!("invalid: {:?}", answer.invalid.iter().map(|s| s.hlc).collect::<Vec<_>>()),
        format!("physicals: {physicals:?}"),
    ]
}

/// The cells where the member that met `D` as an entry and the joiner that took its pages answer differently, for the identity `served` (a
/// stage made, not bound) or buried (bound), with nothing delivered after and with each of four writes to the identity delivered (a write
/// and a delete, stamped just below `D` and just above it). Each is "case | what | member | joiner".
fn where_the_pair_differs(bound: bool) -> Vec<String> {
    let w = FloorWorld::new(bound);
    let mut cases: Vec<(&str, Option<&OplogEntry>)> = vec![("no probe", None)];
    cases.extend(w.probes.iter().map(|(name, entry)| (*name, Some(entry))));
    let mut differs = Vec::new();
    for (case, probe) in cases {
        let (member, _dir, joiner, delivered) = w.pair(probe);
        let mut readers = what_the_readers_of_the_identity_say(&member);
        let mut theirs = what_the_readers_of_the_identity_say(&joiner.engine);
        readers.push(format!("the probe: {}", delivered[0]));
        theirs.push(format!("the probe: {}", delivered[1]));
        readers.extend(the_fold_of(&member));
        theirs.extend(the_fold_of(&joiner.engine));
        assert_eq!(readers.len(), theirs.len(), "premise: the same cells");
        for (x, y) in readers.iter().zip(&theirs) {
            if x != y {
                differs.push(format!("{case} | member {x} | joiner {y}"));
            }
        }
    }
    differs
}

/// What of the pair's answers is a floor of the identity, or follows from the joiner's not holding the hidden identity at all: the four
/// floor readers, the write a member takes and a joiner stopped at, and the function's own `floor` (a column no caller reads).
fn is_of_the_floor(cell: &str) -> bool {
    is_a_floor_reader(cell) || cell.contains("member floor (the life)")
}

/// What of the pair's answers is a reader of the floor, or the probe a joiner meets.
fn is_a_floor_reader(cell: &str) -> bool {
    ["docs floor_of", "floor_of_id", "floor_for", "removal_time", "the probe"]
        .iter()
        .any(|reader| cell.contains(&format!("member {reader}")))
}

/// **PageFloor, measured (M3), the identity served.** A member that met `D`, a drop of the identity, as an entry before the name was
/// swapped holds it as a fact; the joiner that took its pages does not (the page's burial of an id the register owns is deferred). With
/// the identity served (a stage made and not bound) every reader of it, the function's whole answer and the documents each of four writes
/// to the identity leaves are the same on both.
#[test]
fn the_readers_of_a_served_identity_agree_whether_the_pre_swap_drop_came_as_an_entry_or_a_page() {
    assert_eq!(where_the_pair_differs(false), Vec::<String>::new());
}

/// **PageFloor, measured (M3), the identity buried (bound).** What the pair still agrees on: the end the gone arm asks, the documents each
/// of the four writes leaves, and every column of the function's answer but its floor: `serves`, `identity_stands`, `alive`, `dead`,
/// `register`, `superseded` and `invalid`. The function's own `floor` is the one column that differs (the member's facts hold `D` and the
/// joiner's do not), and no caller reads it: the readers of a floor are presence first, and agree (the next row).
#[test]
fn the_function_and_the_documents_of_a_buried_identity_agree_between_the_entry_member_and_the_page_joiner()
 {
    let differs: Vec<String> =
        where_the_pair_differs(true).into_iter().filter(|cell| !is_of_the_floor(cell)).collect();
    assert_eq!(differs, Vec::<String>::new());
}

/// **PageFloor, cured by (β), the identity buried (bound).** The floor readers of the identity (`floor_of_id`, `floor_for` as
/// conflict_winner asks it, `removal_time` as late_drop asks it, and docs' `floor_of`) and a write to the identity agree between the entry
/// member and the page joiner, with a write below `D` and above it, and a delete. They were RED before the readers asked the register's
/// mark first: the member answered `D` and the joiner none.
#[test]
fn the_floor_readers_of_a_buried_identity_agree_between_the_entry_member_and_the_page_joiner() {
    let differs: Vec<String> =
        where_the_pair_differs(true).into_iter().filter(|cell| is_a_floor_reader(cell)).collect();
    assert_eq!(differs, Vec::<String>::new());
}

/// **U-presence-floor.** Where the register has put a mark under the identity, each floor reader answers the same on two members whose
/// drop floors differ, and none of them asks the drop floor. The pair is FloorWorld's: M took `D`, a drop of the identity before the swap, as
/// an entry (its drop floor is `D`), and J took M's pages (it holds no drop of the identity, so its drop floor is none), and both hold the
/// register's mark of the identity. One leg for each reader; a reader that consults the drop floor under presence fails its own leg.
#[test]
fn u_presence_floor_each_floor_reader_answers_alike_where_the_drop_floors_of_the_pair_differ() {
    let w = FloorWorld::new(true);
    let (member, _dir, joiner, _) = w.pair(None);
    let identity = CollectionId::derive(DB, "orders");
    let drops_floor = |e: &Engine| {
        crate::ended_marks::drops_floor(&e.db().begin_read().unwrap(), identity).unwrap()
    };
    let by_register = |e: &Engine| {
        crate::ended_marks::marks_of(&e.db().begin_read().unwrap(), identity).unwrap().by_register
    };
    assert!(
        by_register(&member).is_some() && by_register(&joiner.engine).is_some(),
        "premise: the register's mark is present on both"
    );
    assert_eq!(drops_floor(&member), Some(w.d.hlc), "premise: M's drop floor is D");
    assert_eq!(drops_floor(&joiner.engine), None, "premise: J's drop floor is none");
    let said = |e: &Engine| {
        let mut row = e.get_collection(DB, STAGE).unwrap();
        row.id = identity;
        row.name = "orders".into();
        let docs = {
            let txn = e.begin_write(WriterHolder::Ddl).unwrap();
            let floor = Engine::floor_of(&txn, &row).unwrap();
            drop(txn);
            floor
        };
        let txn = e.db().begin_read().unwrap();
        [
            ("floor_of_id", format!("{:?}", e.floor_of_id(identity).unwrap())),
            (
                "conflict_winner's floor_for",
                format!("{:?}", crate::ended_marks::floor_for(&txn, &row).unwrap()),
            ),
            ("late_drop's removal_time", format!("{:?}", e.removal_time(DB, "orders").unwrap())),
            ("docs' floor_of", format!("{docs:?}")),
        ]
    };
    let differs: Vec<String> = said(&member)
        .into_iter()
        .zip(said(&joiner.engine))
        .filter(|((_, m), (_, j))| m != j)
        .map(|((leg, m), (_, j))| format!("leg {leg}: M {m}, J {j}"))
        .collect();
    assert_eq!(
        differs,
        Vec::<String>::new(),
        "M and J answer alike under the register's mark, leg by leg"
    );
}

/// **R1: a dropper before the swap and a receiver after it derive the same end.** The world is the join's first race without the joiner: B
/// makes a stage of `orders` at 120, A, which has not met the stage, drops `orders` at 130, makes it again at 135 and drops it at 140, and
/// B and C then take A's drops as entries. The three members hold the same register rows and the same register mark under the identity,
/// but A recorded its own two drops as FACTS (it did not own the id when it made them), and B and C, which took them once the id was owned,
/// recorded none. A fact is bookkeeping of where a drop was recorded and no entry carries it, so an answer that counts the facts of an
/// owned id differs between A and the two: the derived end of an owned id is the register's value, and facts under it are not read.
#[test]
fn a_dropper_before_the_swap_and_a_receiver_after_it_derive_the_same_end() {
    let mut world = World::new();
    world.stage(120);
    world.made("A.drop(orders)@130");
    world.made("A.create(orders)@135");
    world.made("A.drop(orders)@140");
    world.steps("A<-B entries; C<-B entries; C<-A entries");
    assert!(world.cluster.quiesce(Route::Entries).unwrap(), "premise: the members quiesce");
    let identity = CollectionId::derive(DB, "orders");
    let members = [
        ("A", world.cluster.e(A as usize)),
        ("B", world.cluster.e(B as usize)),
        ("C", world.cluster.e(C as usize)),
    ];
    let facts = |e: &Engine| {
        crate::ended_marks::drop_facts_of(&e.db().begin_read().unwrap(), identity).unwrap().len()
    };
    let mark = |e: &Engine| {
        crate::ended_marks::marks_of(&e.db().begin_read().unwrap(), identity).unwrap().by_register
    };
    for (name, e) in members {
        assert!(mark(e).is_some(), "premise: {name} holds the register's mark of the identity");
    }
    assert!(facts(members[0].1) > 0, "premise: A recorded its own drops as facts");
    assert_eq!(
        facts(members[1].1) + facts(members[2].1),
        0,
        "premise: B and C recorded none (the id was owned when they took the drops)"
    );
    let said = |e: &Engine| {
        let txn = e.db().begin_read().unwrap();
        [
            (
                "ended_through",
                format!("{:?}", crate::ended_marks::ended_through(&txn, identity).unwrap()),
            ),
            (
                "derived floor",
                format!("{:?}", crate::ended_marks::derived_floor(&txn, identity).unwrap()),
            ),
            ("floor_of_id", format!("{:?}", e.floor_of_id(identity).unwrap())),
            ("removal_time", format!("{:?}", e.removal_time(DB, "orders").unwrap())),
        ]
    };
    let of_a = said(members[0].1);
    let mut differs = Vec::new();
    for (name, e) in &members[1..] {
        for ((what, a), (_, theirs)) in of_a.iter().zip(said(e)) {
            if *a != theirs {
                differs.push(format!("{what}: A {a}, {name} {theirs}"));
            }
        }
    }
    assert_eq!(differs, Vec::<String>::new(), "A, B and C derive one end for the identity");
}

/// The definition floor of the physical that takes the identity's definitions is one on every member: stage@120 by B,
/// A.drop@130, A.create@135, A.drop@140, entries to B and C, and a binding of the stage at 150. The floor the taking physical
/// gets (`CollectionMeta::definition_floor`) rides a page and decides which definitions are carried, so A, B, C and a joiner
/// from each hold the same floor and the same definitions.
#[test]
fn the_definition_floor_of_the_physical_that_takes_a_buried_identity_is_one_answer_on_every_member()
{
    let mut world = World::new();
    let stage = world.stage(120);
    world.made("A.drop(orders)@130");
    world.made("A.create(orders)@135");
    world.made("A.drop(orders)@140");
    world.steps("A<-B entries; C<-B entries; C<-A entries");
    world.bind_by(CREATOR, 150, &stage);
    world.steps(
        "A<-B entries; C<-B entries; C<-A entries; B<-A entries; B<-C entries; A<-C entries",
    );
    assert!(world.cluster.quiesce(Route::Entries).unwrap(), "premise: the members quiesce");
    let from_a = world.joined(HOLDER);
    let from_b = world.joined(CREATOR);
    for j in [&from_a, &from_b] {
        j.catch_up(&world.cluster, Route::Entries).unwrap();
    }
    let said = |e: &Engine| {
        let row = e.get_collection(DB, STAGE).expect("the stage is held");
        format!(
            "definition_floor {:?}, indexes {:?}",
            row.definition_floor,
            row.indexes.iter().map(|i| (i.id, i.name.clone())).collect::<Vec<_>>(),
        )
    };
    let of_a = said(world.cluster.e(A as usize));
    let mut differs = Vec::new();
    for (who, e) in [
        ("B", world.cluster.e(B as usize)),
        ("C", world.cluster.e(C as usize)),
        ("joiner from A", &from_a.engine),
        ("joiner from B", &from_b.engine),
    ] {
        let theirs = said(e);
        if theirs != of_a {
            differs.push(format!("{who}: {theirs}, A: {of_a}"));
        }
    }
    assert_eq!(
        differs,
        Vec::<String>::new(),
        "the taking physical's floor and definitions on every member"
    );
}

/// A validator spec for definition-floor convergence tests.
fn floor_test_validator(title: &str) -> kimmy_core::ValidatorSpec {
    kimmy_core::ValidatorSpec {
        schema: bson::doc! { "title": title, "bsonType": "object" },
        action: kimmy_core::ValidationAction::Error,
        level: kimmy_core::ValidationLevel::Strict,
    }
}

/// The served physical, its definition floor, its indexes, its validator, and its index tombstones for a logical name.
#[derive(Debug, PartialEq, Eq)]
struct ServedDefinitions {
    physical: String,
    definition_floor: Option<Hlc>,
    indexes: Vec<String>,
    validator: Option<kimmy_core::ValidatorSpec>,
    tombstones: Vec<(u32, Stamp)>,
}

fn served_definitions_of(e: &Engine, logical: &str) -> ServedDefinitions {
    let resolved = e.resolve(DB, logical).expect("the name resolves");
    let mut indexes: Vec<String> = resolved.meta.indexes.iter().map(|i| i.name.clone()).collect();
    indexes.sort();
    let tombstones: Vec<(u32, Stamp)> = e
        .indexes_dropped(Some(resolved.meta.id))
        .unwrap()
        .into_iter()
        .map(|(_, index_id, stamp)| (index_id, stamp))
        .collect();
    ServedDefinitions {
        physical: resolved.physical,
        definition_floor: resolved.meta.definition_floor,
        indexes,
        validator: resolved.meta.validator,
        tombstones,
    }
}

/// stage@120, bind@130, dbdrop@150, recreate@160: one member receives the recreation before the database drop and another
/// receives the database drop before the recreation. Every member, and a joiner from each, converges to the same definition
/// floor, served indexes, validator, and index tombstones.
#[test]
fn a_database_drop_below_a_recreation_converges_definition_floor_indexes_and_validator_across_members_and_joiners()
 {
    let mut world = World::new();
    let stage = world.stage(120);
    world.bind(130, &stage);
    world.spread();
    // Create an index and a validator on the bound stage before the database drop at 150.
    world.cluster.clock(CREATOR, 135);
    world.does(CREATOR, |b| {
        b.create_index(
            DB,
            "orders",
            vec![crate::meta::IndexField::ascending("k")],
            false,
            Some("before_drop".into()),
        )
        .map(drop)
        .map_err(|e| err("create_index", e))
    });
    world.cluster.clock(CREATOR, 136);
    world.does(CREATOR, |b| {
        b.set_validator(DB, "orders", Some(floor_test_validator("before_drop")))
            .map(drop)
            .map_err(|e| err("set_validator", e))
    });
    world.spread();

    // B drops the database at 150; C takes B's database drop and recreates `orders` at 160 with a post-drop index.
    let dbdrop = world
        .made_all("B.dropdb@150")
        .into_iter()
        .find(|e| e.collection == kimmy_core::database_drop_id(DB))
        .expect("premise: database drop entry");
    world.steps("C<-B entries");
    let recreated = world.made("C.create(orders)@160");
    world.cluster.clock(C as usize, 165);
    world.does(C as usize, |c| {
        c.create_index(
            DB,
            "orders",
            vec![crate::meta::IndexField::ascending("m")],
            false,
            Some("after_drop".into()),
        )
        .map(drop)
        .map_err(|e| err("create_index", e))
    });

    // Deliver C's recreation and post-drop index to A BEFORE B's database drop arrives on A.
    let c_origin = world.origin_of(C as usize);
    world.free(A as usize, C as usize, c_origin, 4, &[]);
    let a_before = served_definitions_of(world.cluster.e(A as usize), "orders");
    assert_eq!(
        a_before.definition_floor, None,
        "premise: before dbdrop arrives, A's recreation has no floor"
    );
    assert!(
        a_before.indexes.contains(&"before_drop".to_string()) && a_before.validator.is_some(),
        "premise: before dbdrop arrives, A inherited the pre-drop index and validator: {a_before:?}"
    );

    // Now B's database drop arrives on A, and all members quiesce.
    world.steps(
        "A<-B entries; B<-C entries; A<-C entries; B<-A entries; C<-A entries; C<-B entries",
    );
    assert!(world.cluster.quiesce(Route::Entries).unwrap(), "premise: members quiesce");

    let from_a = world.joined(A as usize);
    let from_b = world.joined(B as usize);
    let from_c = world.joined(C as usize);
    for j in [&from_a, &from_b, &from_c] {
        j.catch_up(&world.cluster, Route::Entries).unwrap();
    }

    let expected_physical = kimmy_core::recreation_name("orders", &recreated.stamp);
    let want = ServedDefinitions {
        physical: expected_physical,
        definition_floor: Some(dbdrop.stamp.hlc),
        indexes: vec!["after_drop".to_string()],
        validator: None,
        tombstones: Vec::new(),
    };
    for (who, e) in [
        ("A", world.cluster.e(A as usize)),
        ("B", world.cluster.e(B as usize)),
        ("C", world.cluster.e(C as usize)),
        ("joiner from A", &from_a.engine),
        ("joiner from B", &from_b.engine),
        ("joiner from C", &from_c.engine),
    ] {
        assert_eq!(
            served_definitions_of(e, "orders"),
            want,
            "{who}: served physical, definition_floor, indexes, validator, and index tombstones"
        );
    }
}

/// drop@150, touch@155, stage@160, bind@170: one member applies the drop before the stage/binding (re-dating and flooring the
/// identity) while another applies the stage/binding first (inheriting the pre-drop definitions) and receives the drop later.
/// Every member, and a joiner from each, converges to the same definition floor, served indexes, validator, and tombstones.
#[test]
fn a_plain_drop_below_a_stage_and_binding_converges_definition_floor_indexes_and_validator_across_members_and_joiners()
 {
    let mut world = World::new();
    // Pre-drop index and validator on the identity, replicated to all three members.
    world.cluster.clock(HOLDER, 120);
    world.does(HOLDER, |a| {
        a.create_index(
            DB,
            "orders",
            vec![crate::meta::IndexField::ascending("k")],
            false,
            Some("before_drop".into()),
        )
        .map(drop)
        .map_err(|e| err("create_index", e))
    });
    world.cluster.clock(HOLDER, 121);
    world.does(HOLDER, |a| {
        a.set_validator(DB, "orders", Some(floor_test_validator("before_drop")))
            .map(drop)
            .map_err(|e| err("set_validator", e))
    });
    world.steps("B<-A entries; C<-A entries");

    // A drops at 150; C writes a touch at 155; B creates stage@160 and binds@170 before hearing of drop@150.
    let drop_entry = world.made("A.drop(orders)@150");
    world.made("C.write(orders/1)@155");
    let stage = world.stage(160);
    world.bind(170, &stage);

    // Premise on B: B bound before seeing drop@150, so it inherited the pre-drop definitions with no floor.
    let b_before = served_definitions_of(world.cluster.e(B as usize), "orders");
    assert_eq!(b_before.definition_floor, None, "premise: B has no floor before drop@150 arrives");
    assert!(
        b_before.indexes.contains(&"before_drop".to_string()) && b_before.validator.is_some(),
        "premise: B inherited the pre-drop index and validator: {b_before:?}"
    );

    // C sees drop@150 before stage@160/bind@170; B sees drop@150 after bind@170; all quiesce.
    world.steps(
        "C<-A entries; C<-B entries; B<-A entries; B<-C entries; A<-C entries; A<-B entries",
    );
    assert!(world.cluster.quiesce(Route::Entries).unwrap(), "premise: members quiesce");

    let from_a = world.joined(A as usize);
    let from_b = world.joined(B as usize);
    let from_c = world.joined(C as usize);
    for j in [&from_a, &from_b, &from_c] {
        j.catch_up(&world.cluster, Route::Entries).unwrap();
    }

    let want = ServedDefinitions {
        physical: STAGE.to_string(),
        definition_floor: Some(drop_entry.stamp.hlc),
        indexes: Vec::new(),
        validator: None,
        tombstones: Vec::new(),
    };
    for (who, e) in [
        ("A", world.cluster.e(A as usize)),
        ("B", world.cluster.e(B as usize)),
        ("C", world.cluster.e(C as usize)),
        ("joiner from A", &from_a.engine),
        ("joiner from B", &from_b.engine),
        ("joiner from C", &from_c.engine),
    ] {
        assert_eq!(
            served_definitions_of(e, "orders"),
            want,
            "{who}: served physical, definition_floor, indexes, validator, and index tombstones"
        );
    }
}

/// When a swapped name serves nothing (reads dropped), a drop commit raises the post-drop row's `definition_floor` (and
/// floors definitions held in that row) across logical drops, replicated non-logical drops on an absent name, and database
/// drops.
#[test]
fn a_drop_while_a_swapped_name_reads_dropped_raises_the_post_drop_rows_definition_floor() {
    // Leg 1: logical drop while already dropped raises the post-drop row's definition_floor.
    let mut world = World::new();
    let stage = world.stage(120);
    world.bind(130, &stage);
    world.spread();
    let first_drop = world.made("B.drop(orders)@140");
    world.steps("A<-B entries");
    let row_after_first =
        crate::register::post_row_for_tests(world.cluster.e(A as usize), DB, "orders")
            .unwrap()
            .expect("premise: first drop writes the post-drop row");
    assert_eq!(
        row_after_first.definition_floor,
        Some(first_drop.stamp.hlc),
        "first logical drop raises the post-drop row's definition_floor"
    );
    // C (which has not yet seen B's drop@140) makes a concurrent drop@150, which arrives on A and B while `orders`
    // already reads dropped, raising the post-drop row's definition_floor further.
    let second_drop = world.made("C.drop(orders)@150");
    world.steps("A<-C entries; B<-C entries; C<-B entries");
    for (who, m) in [("A", A as usize), ("B", B as usize), ("C", C as usize)] {
        let row = crate::register::post_row_for_tests(world.cluster.e(m), DB, "orders")
            .unwrap()
            .expect("post-drop row stands while dropped");
        assert_eq!(
            row.definition_floor,
            Some(second_drop.stamp.hlc),
            "{who}: second drop raised the post-drop row's definition_floor"
        );
    }

    // Leg 2: a database drop that ends the bound stage leaves the post-drop row's definition_floor at the database drop,
    // and a later recreation inherits it.
    let mut world2 = World::new();
    let stage2 = world2.stage(120);
    world2.bind(130, &stage2);
    world2.spread();
    let dbdrop = world2
        .made_all("B.dropdb@150")
        .into_iter()
        .find(|e| e.collection == kimmy_core::database_drop_id(DB))
        .expect("premise: database drop entry");
    world2.steps("A<-B entries; C<-B entries");
    for (who, m) in [("A", A as usize), ("B", B as usize), ("C", C as usize)] {
        assert!(world2.cluster.e(m).resolve(DB, "orders").is_err(), "premise: {who} reads dropped");
        let row = crate::register::post_row_for_tests(world2.cluster.e(m), DB, "orders")
            .unwrap()
            .expect("database drop raised the post-drop row's definition_floor");
        assert_eq!(
            row.definition_floor,
            Some(dbdrop.stamp.hlc),
            "{who}: post-drop row carries the database drop's floor"
        );
    }
    world2.made("A.create(orders)@160");
    world2.steps("B<-A entries; C<-A entries");
    for (who, m) in [("A", A as usize), ("B", B as usize), ("C", C as usize)] {
        let served = served_definitions_of(world2.cluster.e(m), "orders");
        assert_eq!(
            served.definition_floor,
            Some(dbdrop.stamp.hlc),
            "{who}: recreation inherited the post-drop row's definition_floor"
        );
    }

    // Leg 3: a replicated non-logical drop on an absent name that holds an unbound stage raises the post-drop row's floor.
    let mut world3 = World::new();
    world3.made("A.drop(orders)@115");
    world3.steps("B<-A entries; C<-A entries");
    world3.stage(130);
    world3.spread();
    // Construct an older drop@118 from A (below stage@130, so non-logical, and above drop@115) while `orders` is absent on B.
    let older_drop = OplogEntry {
        stamp: Stamp::new(
            Hlc::new(world3.cluster.base + 118, 0),
            world3.cluster.e(A as usize).node_id(),
            world3.cluster.e(A as usize).epoch(),
        ),
        kind: OpKind::DropCollection,
        collection: CollectionId::derive(DB, "orders"),
        doc_id: None,
        body: Some(bson::serialize_to_vec(&kimmy_core::CollectionRef::new(DB, "orders")).unwrap()),
        meta: None,
    };
    deliver(world3.cluster.e(B as usize), &older_drop).unwrap();
    let row = crate::register::post_row_for_tests(world3.cluster.e(B as usize), DB, "orders")
        .unwrap()
        .expect("non-logical drop on absent swapped name writes post-drop row floor");
    assert_eq!(
        row.definition_floor,
        Some(older_drop.stamp.hlc),
        "non-logical drop on absent swapped name raised the post-drop row's definition_floor"
    );

    // Leg 4: a post-drop row holding definitions stamped while dropped is floored (indexes and validator removed, not just
    // `definition_floor` raised) when a later database drop arrives while the name still reads dropped.
    let mut world4 = World::new();
    let stage4 = world4.stage(120);
    world4.bind(130, &stage4);
    world4.spread();
    world4.made("B.drop(orders)@140");
    world4.steps("A<-B entries");
    assert!(
        world4.cluster.e(A as usize).resolve(DB, "orders").is_err(),
        "premise: A reads dropped"
    );
    // C (which has not yet seen B's drop@140) creates an index at 145 and a validator at 146; delivering them to A while
    // `orders` reads dropped populates A's post-drop row.
    world4.cluster.clock(C as usize, 145);
    world4.does(C as usize, |c| {
        c.create_index(
            DB,
            "orders",
            vec![crate::meta::IndexField::ascending("k")],
            false,
            Some("while_dropped".into()),
        )
        .map(drop)
        .map_err(|e| err("create_index", e))
    });
    world4.cluster.clock(C as usize, 146);
    world4.does(C as usize, |c| {
        c.set_validator(DB, "orders", Some(floor_test_validator("while_dropped")))
            .map(drop)
            .map_err(|e| err("set_validator", e))
    });
    world4.steps("A<-C entries");
    let before_dbdrop =
        crate::register::post_row_for_tests(world4.cluster.e(A as usize), DB, "orders")
            .unwrap()
            .expect("premise: A holds a post-drop row");
    assert!(
        before_dbdrop.indexes.iter().any(|i| i.name == "while_dropped")
            && before_dbdrop.validator.is_some(),
        "premise: A's post-drop row holds the index and validator stamped at 145/146: {before_dbdrop:?}"
    );
    // B drops the database at 150 while `orders` still reads dropped on A.
    let dbdrop4 = world4
        .made_all("B.dropdb@150")
        .into_iter()
        .find(|e| e.collection == kimmy_core::database_drop_id(DB))
        .expect("premise: database drop entry");
    world4.steps("A<-B entries");
    let after_dbdrop =
        crate::register::post_row_for_tests(world4.cluster.e(A as usize), DB, "orders")
            .unwrap()
            .expect("post-drop row stands after database drop while dropped");
    assert_eq!(
        after_dbdrop.definition_floor,
        Some(dbdrop4.stamp.hlc),
        "database drop raised the post-drop row's definition_floor"
    );
    assert!(
        after_dbdrop.indexes.is_empty(),
        "database drop floored pre-drop index out of the post-drop row: {:?}",
        after_dbdrop.indexes
    );
    assert!(
        after_dbdrop.validator.is_none() && after_dbdrop.validator_changed.is_none(),
        "database drop floored pre-drop validator out of the post-drop row: {after_dbdrop:?}"
    );
    // Recreating at 160 inherits the raised floor with none of the floored definitions, and passes backup/restore check.
    world4.made("A.create(orders)@160");
    let recreated = served_definitions_of(world4.cluster.e(A as usize), "orders");
    assert_eq!(recreated.definition_floor, Some(dbdrop4.stamp.hlc));
    assert!(recreated.indexes.is_empty(), "recreation did not inherit floored post-drop index");
    assert!(
        recreated.validator.is_none(),
        "recreation did not inherit floored post-drop validator"
    );
    let mut bytes = Vec::new();
    world4.cluster.e(A as usize).backup_to(&mut bytes, WalkScope::Request).unwrap();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("restored_post_row.redb");
    crate::backup::restore(&path, &mut bytes.as_slice()).unwrap();
}

/// A database drop notes every swapped name in its database, raising the definition floor and flooring held definitions on
/// every swapped name in that database.
#[test]
fn a_database_drop_raises_the_definition_floor_of_every_swapped_name_in_its_database() {
    let mut world = World::new();
    // Swap BOTH `orders` and `items` in DB.
    let orders_stage = world.stage(120);
    world.bind(130, &orders_stage);
    world.cluster.clock(CREATOR, 122);
    let items_stage_name = "items.__stg.a1";
    let deadline = Hlc::new(world.cluster.base + 60_122, 0);
    let items_stage = the_one(
        world.does(CREATOR, |b| {
            b.create_stage(DB, items_stage_name, MergePolicy::Document, deadline)
                .map(drop)
                .map_err(|e| err("create_stage", e))
        }),
        OpKind::CreateCollection,
    );
    let items_bind_stamp = Stamp::new(
        Hlc::new(world.cluster.base + 132, 0),
        items_stage.stamp.node,
        items_stage.stamp.epoch,
    );
    let items_bind = OplogEntry {
        stamp: items_bind_stamp,
        kind: OpKind::BindCollection,
        collection: CollectionId::derive(DB, "items"),
        doc_id: None,
        body: Some(
            bson::serialize_to_vec(&CollectionBind {
                db: DB.into(),
                name: "items".into(),
                physical: items_stage_name.into(),
            })
            .unwrap(),
        ),
        meta: None,
    };
    world.does(CREATOR, |b| {
        deliver(b, &items_bind)?;
        b.advance_clock_past(&items_bind.stamp);
        Ok(())
    });
    world.spread();

    // Add pre-drop indexes and validators to BOTH `orders` and `items`.
    for (name, t) in [("orders", 135_u32), ("items", 136_u32)] {
        world.cluster.clock(CREATOR, t);
        world.does(CREATOR, |b| {
            b.create_index(
                DB,
                name,
                vec![crate::meta::IndexField::ascending("k")],
                false,
                Some("pre_drop".into()),
            )
            .map(drop)
            .map_err(|e| err("create_index", e))?;
            b.set_validator(DB, name, Some(floor_test_validator("pre_drop")))
                .map(drop)
                .map_err(|e| err("set_validator", e))
        });
    }
    world.spread();

    // B drops the database at 150; C takes it and recreates BOTH `orders` and `items` at 160/161.
    let dbdrop = world
        .made_all("B.dropdb@150")
        .into_iter()
        .find(|e| e.collection == kimmy_core::database_drop_id(DB))
        .expect("premise: database drop entry");
    world.steps("C<-B entries");
    world.made("C.create(orders)@160");
    world.made("C.create(items)@161");

    // Deliver C's recreations to A BEFORE B's database drop arrives on A.
    let c_origin = world.origin_of(C as usize);
    world.free(A as usize, C as usize, c_origin, 4, &[]);
    for name in ["orders", "items"] {
        let served = served_definitions_of(world.cluster.e(A as usize), name);
        assert_eq!(served.definition_floor, None, "premise: A's {name} has no floor before dbdrop");
        assert!(
            served.indexes.contains(&"pre_drop".to_string()) && served.validator.is_some(),
            "premise: A's {name} holds pre-drop definitions before dbdrop"
        );
    }

    // Now B's database drop arrives on A: BOTH swapped names must have their floor raised and definitions floored.
    world.steps("A<-B entries");
    for name in ["orders", "items"] {
        let served = served_definitions_of(world.cluster.e(A as usize), name);
        assert_eq!(
            served.definition_floor,
            Some(dbdrop.stamp.hlc),
            "dbdrop raised definition_floor for swapped name {name}"
        );
        assert!(
            served.indexes.is_empty(),
            "dbdrop floored pre-drop index on {name}: {:?}",
            served.indexes
        );
        assert!(served.validator.is_none(), "dbdrop floored pre-drop validator on {name}");
    }
}

/// The definition floor hook raises and never lowers: collecting an older drop fact or applying an older drop never lowers a
/// physical's `definition_floor`.
#[test]
fn a_lower_drop_or_retention_never_lowers_a_physicals_definition_floor() {
    let mut world = World::new();
    let stage = world.stage(120);
    world.bind(130, &stage);
    let drop_high = world.made("A.drop(orders)@140");
    world.steps("B<-A entries; C<-A entries");
    world.made("B.create(orders)@160");
    world.spread();
    let e = world.cluster.e(A as usize);
    let served = served_definitions_of(e, "orders");
    assert_eq!(
        served.definition_floor,
        Some(drop_high.stamp.hlc),
        "premise: recreation holds high floor"
    );

    // Raise the physical's floor further (as page adoption can), then deliver a lower drop and run retention past drop_high.
    let adopted = Hlc::new(drop_high.stamp.hlc.wall_ms + 5, 0);
    e.adopt_definition_floor(DB, &served.physical, adopted).unwrap();
    assert_eq!(
        served_definitions_of(e, "orders").definition_floor,
        Some(adopted),
        "premise: adopted floor stands"
    );

    // Deliver a lower drop at 135 (below adopted and below drop_high) and run retention past drop_high.
    let lower_drop = OplogEntry {
        stamp: Stamp::new(
            Hlc::new(world.cluster.base + 135, 0),
            world.cluster.e(C as usize).node_id(),
            world.cluster.e(C as usize).epoch(),
        ),
        kind: OpKind::DropCollection,
        collection: CollectionId::derive(DB, "orders"),
        doc_id: None,
        body: Some(bson::serialize_to_vec(&kimmy_core::CollectionRef::new(DB, "orders")).unwrap()),
        meta: None,
    };
    deliver(e, &lower_drop).unwrap();
    let cutoff = Hlc::new(adopted.wall_ms + 1_000, 0);
    let expired = e.scan_dropped_collections(cutoff).unwrap();
    e.remove_dropped_collections(&expired, cutoff).unwrap();

    assert_eq!(
        served_definitions_of(e, "orders").definition_floor,
        Some(adopted),
        "a lower drop and retention never lower definition_floor"
    );
}

/// Raising `definition_floor` and flooring held definitions happen in ONE transaction (atomically with the drop): the
/// commit count increases by 1 and a backup taken immediately after passes `register::check_restored`.
#[test]
fn raising_definition_floor_and_flooring_held_definitions_commit_together_and_pass_restore_check() {
    let mut world = World::new();
    let stage = world.stage(120);
    world.bind(130, &stage);
    world.cluster.clock(CREATOR, 135);
    world.does(CREATOR, |b| {
        b.create_index(
            DB,
            "orders",
            vec![crate::meta::IndexField::ascending("k")],
            false,
            Some("before_drop".into()),
        )
        .map(drop)
        .map_err(|e| err("create_index", e))?;
        b.set_validator(DB, "orders", Some(floor_test_validator("before_drop")))
            .map(drop)
            .map_err(|e| err("set_validator", e))
    });
    world.spread();

    let dbdrop = world
        .made_all("B.dropdb@150")
        .into_iter()
        .find(|e| e.collection == kimmy_core::database_drop_id(DB))
        .expect("premise: database drop entry");
    world.steps("C<-B entries");
    world.made("C.create(orders)@160");
    let c_origin = world.origin_of(C as usize);
    world.free(A as usize, C as usize, c_origin, 4, &[]);

    let a = world.cluster.e(A as usize);
    let before = served_definitions_of(a, "orders");
    assert_eq!(before.definition_floor, None, "premise: no floor yet");
    assert!(
        before.indexes.contains(&"before_drop".to_string()) && before.validator.is_some(),
        "premise: pre-drop definitions stand before dbdrop"
    );

    let commits_before = a.commits();
    a.record_database_tombstone(DB, dbdrop.stamp).unwrap();
    let commits_after = a.commits();
    assert_eq!(
        commits_after - commits_before,
        1,
        "raising definition_floor and flooring held definitions happen in ONE commit"
    );

    // A backup taken right after must pass the restore check (including register.rs:3046: no visible physical holds a
    // definition at or below its own floor).
    let mut bytes = Vec::new();
    a.backup_to(&mut bytes, WalkScope::Request).unwrap();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("restored.redb");
    crate::backup::restore(&path, &mut bytes.as_slice()).unwrap();
    let restored = Engine::open(&path).unwrap();

    let after = served_definitions_of(a, "orders");
    assert_eq!(
        after.definition_floor,
        Some(dbdrop.stamp.hlc),
        "definition_floor raised in the single commit"
    );
    assert!(after.indexes.is_empty(), "pre-drop index removed in the same commit");
    assert!(after.validator.is_none(), "pre-drop validator removed in the same commit");
    assert_eq!(
        served_definitions_of(&restored, "orders"),
        after,
        "restored store holds the raised floor and floored definitions"
    );
}

/// **R3: the removal time of a buried identity is a finite stamp, the burial's, on every member.** The PageFloor world with the identity
/// bound (buried at the binding, 150): the member that took the history as entries and the joiner that took its pages tell the same
/// `removal_time`, `Complete` at the binding's stamp, and never a maximum.
#[test]
fn the_removal_time_of_a_buried_identity_is_the_finite_burial_stamp_on_every_member() {
    let w = FloorWorld::new(true);
    let (member, _dir, joiner, _) = w.pair(None);
    let identity = CollectionId::derive(DB, "orders");
    let burial = |e: &Engine| {
        crate::ended_marks::marks_of(&e.db().begin_read().unwrap(), identity)
            .unwrap()
            .by_register
            .expect("the register's mark")
            .hlc
    };
    let at = member.get_collection(DB, STAGE).map(|_| ()).is_ok();
    assert!(at, "premise: the stage is held");
    assert_eq!(burial(&member), burial(&joiner.engine), "premise: the same burial on both");
    for (who, e) in [("member", &member), ("joiner", &joiner.engine)] {
        assert_eq!(
            e.removal_time(DB, "orders").unwrap(),
            RemovalTime::Complete(burial(e)),
            "{who}: T is the burial stamp, finite"
        );
        assert_ne!(
            e.removal_time(DB, "orders").unwrap(),
            RemovalTime::Complete(Hlc::MAX),
            "{who}: never a maximum"
        );
    }
}

/// **R3: a later drop of a buried name moves the removal time.** The same world, then a drop of the name at 200 delivered to both: T is
/// the drop's time on both, as it was at f87131ba (it read the tombstone). A time that stopped at the burial would never be above what a
/// receiver was told, and the later drop would never be told.
#[test]
fn the_removal_time_of_a_buried_name_follows_a_later_drop_on_every_member() {
    let mut w = FloorWorld::new(true);
    let (member, _dir, joiner, _) = w.pair(None);
    let late = w.world.made("B.drop(orders)@200");
    for (who, e) in [("member", &member), ("joiner", &joiner.engine)] {
        let before = e.removal_time(DB, "orders").unwrap();
        deliver(e, &late).unwrap();
        let after = e.removal_time(DB, "orders").unwrap();
        assert_ne!(before, after, "{who}: the drop moved T");
        assert_eq!(
            after,
            RemovalTime::Complete(late.stamp.hlc),
            "{who}: T is the time of the later drop"
        );
    }
}

/// What `e` holds of the identity's drops, as provenance: the facts' hlcs, the register's drop rows' hlcs, the registers' events and
/// the marks' `by_register`.
fn the_provenance_of_the_identity(e: &Engine) -> String {
    use crate::ended_marks::EndedReads;
    let identity = CollectionId::derive(DB, "orders");
    let txn = e.db().begin_read().unwrap();
    let facts: Vec<Hlc> = txn.facts_under(identity).unwrap().iter().map(|f| f.stamp.hlc).collect();
    let rows: Vec<Hlc> =
        txn.register_drop_rows(identity).unwrap().iter().map(|(s, _)| s.hlc).collect();
    let marks = txn.marks_under(identity).unwrap();
    format!(
        "facts {facts:?}, register drop rows {rows:?}, by_register {:?}",
        marks.by_register.map(|s| s.hlc)
    )
}

/// **D4-2, measured.** A drop of the identity met before the name was swapped is a drop FACT and never one of the register's own
/// drop rows: the pass writes a row only for a drop the function names as an event of the register, and the register of
/// this world holds none. Nor does the page carry it as a register event. With the identity served the page's burial is recorded (the
/// register owns nothing under the id yet), so both hold the fact; buried, the page's burial is deferred and the joiner holds no fact, so
/// nothing in its register or its marks stands for `D`. What the two share is `by_register`, the binding's stamp.
#[test]
fn a_pre_swap_drop_is_a_fact_and_no_register_drop_row_and_the_page_joiner_is_given_none_once_the_identity_is_owned()
 {
    for bound in [false, true] {
        let w = FloorWorld::new(bound);
        let (member, _dir, joiner, _) = w.pair(None);
        let (m, j) = (
            the_provenance_of_the_identity(&member),
            the_provenance_of_the_identity(&joiner.engine),
        );
        let d = w.d.hlc;
        let by_register = if bound { "Some(Hlc(".to_string() } else { "None".to_string() };
        assert!(
            m.starts_with(&format!(
                "facts [{d:?}], register drop rows [], by_register {by_register}"
            )),
            "bound {bound}, member: {m}"
        );
        let facts = if bound { "facts []".to_string() } else { format!("facts [{d:?}]") };
        assert!(
            j.starts_with(&format!("{facts}, register drop rows [], by_register {by_register}")),
            "bound {bound}, joiner: {j}"
        );
        assert_eq!(
            m.split("by_register").last(),
            j.split("by_register").last(),
            "bound {bound}: the binding's stamp is the same on both"
        );
    }
}

/// One full round of J's pull from M ([`entries_bringing`], which itself takes a scoped page where it stops at an entry of a collection
/// J lacks): what it answered, the pages it took, and where J stands after it.
struct Round {
    result: Res<()>,
    scoped_pages: u32,
    whole_pages: u32,
    /// Where J is behind M from, if it is.
    behind: Option<Hlc>,
    documents_equal: bool,
    /// The position J witnesses for each origin M holds, and M's own (the inbound window from the one peer there is).
    positions: Vec<(Origin, Hlc, Hlc)>,
}

/// The positions of `joiner` against `member`'s, for every origin `member` holds.
fn the_positions(joiner: &Engine, member: &Engine) -> Vec<(Origin, Hlc, Hlc)> {
    let theirs = member.version_vector().unwrap();
    let mine = joiner.witnessed_vector().unwrap();
    theirs.iter().map(|(origin, held)| (origin, mine.get(origin), held)).collect()
}

/// What [`the_rounds_after_the_stop`] answers: what the delivery said, J's positions before the first round, the positions it was taken
/// from, and each round.
type AfterTheStop = ([String; 2], Option<Hlc>, Vec<(Origin, Hlc, Hlc)>, Vec<Round>);

/// What J does after the stop, round by round, pulling from M by the transport's route ([`entries_bringing`]), with the probe delivered
/// to both first. Answers what the delivery said, J's positions before the first round, and each round.
fn the_rounds_after_the_stop(
    bound: bool,
    probe: impl FnOnce(&mut FloorWorld) -> OplogEntry,
    to_the_joiner: bool,
    rounds: usize,
) -> AfterTheStop {
    let mut w = FloorWorld::new(bound);
    let entry = probe(&mut w);
    let (member, _dir, joiner, delivered) =
        if to_the_joiner { w.pair(Some(&entry)) } else { w.pair_member_only(&entry) };
    let behind_before = joiner.behind(&member).unwrap();
    let positions_before = the_positions(&joiner.engine, &member);
    let documents = |e: &Engine| {
        what_the_readers_of_the_identity_say(e)
            .into_iter()
            .filter(|cell| cell.starts_with("document"))
            .collect::<Vec<_>>()
    };
    let mut level = JoinerLevel::default();
    let mut out = Vec::new();
    for _ in 0..rounds {
        let result = entries_bringing(&joiner.engine, &member, &mut level, &mut Brought::default());
        out.push(Round {
            result,
            scoped_pages: level.scoped_pages,
            whole_pages: level.whole_pages,
            behind: joiner.behind(&member).unwrap(),
            documents_equal: documents(&member) == documents(&joiner.engine),
            positions: the_positions(&joiner.engine, &member),
        });
    }
    (delivered, behind_before, positions_before, out)
}

/// **PageFloor, liveness (M3), the identity buried (bound).** A page joiner J that meets a write to the buried identity (a
/// collection it holds no row of, its burial deferred by the page, and the register's mark its only word on it: G-d1 leg one) is not stuck: within three full rounds of [`entries_bringing`] its round
/// answers `Ok` and not the stop at an entry of an unknown collection, J is level with M (behind nowhere), the identity's documents are
/// equal, and J's position for every origin M holds has reached M's and never moved back between rounds. The write is below `D`, above
/// it, or a delete above it.
///
/// **One peer.** FloorWorld has one source, M; J pulls from nothing else, so "the inbound windows from every peer" is the one window from
/// M: J's witnessed position for each origin M holds, which is what a window from M advances.
///
/// **Two kinds of probe.** The probes FloorWorld holds (`FloorWorld::probes`) were written by origins whose later entries are in the
/// history J took as pages, so each is BELOW J's position for its origin: after the stop J is already level with M and no window of
/// M's carries the entry again, so those rounds are vacuous (the row says so, and asserts it: J is level before the first round, and
/// stays so), and J is given them as well and takes them as history. The fresh probes are written by B after J joined, above J's
/// position for B, and given to M alone, so J is behind M and its pull is what brings them: a write and a delete above `D`.
#[test]
fn a_page_joiner_gets_past_a_write_to_the_buried_identity_within_three_rounds() {
    type Probe = Box<dyn FnOnce(&mut FloorWorld) -> OplogEntry>;
    let held = |name: &'static str| -> (&'static str, bool, Probe) {
        (
            name,
            false,
            Box::new(move |w: &mut FloorWorld| {
                w.probes.iter().find(|(n, _)| *n == name).expect("a probe").1.clone()
            }),
        )
    };
    let fresh = |name: &'static str, step: &'static str| -> (&'static str, bool, Probe) {
        (name, true, Box::new(move |w: &mut FloorWorld| new_of(&mut w.world, B, step)))
    };
    let cases = [
        held("write below D"),
        held("write above D"),
        held("delete above D"),
        fresh("fresh write above D", "B.write(orders/5)@160"),
        // B holds none of the documents of the identity (it made the name afresh at 130), so it writes one and deletes it; the write is
        // not given to anyone, and the delete is the probe
        (
            "fresh delete above D",
            true,
            Box::new(|w: &mut FloorWorld| {
                w.world.steps("B.write(orders/6)@159");
                new_of(&mut w.world, B, "B.delete(orders/6)@161")
            }),
        ),
    ];
    for (probe, behind_expected, make) in cases {
        let (delivered, behind_before, before, rounds) =
            the_rounds_after_the_stop(true, make, !behind_expected, 3);
        assert!(delivered[0] == "taken", "{probe}: premise: M took it: {delivered:?}");
        // a held probe is given to J as well, which takes it as history (G-d1 leg one); a fresh one is for J's pull alone to bring
        let given = if behind_expected { "not delivered" } else { "taken" };
        assert_eq!(delivered[1], given, "{probe}: premise: what J was given: {delivered:?}");
        let level = |positions: &[(Origin, Hlc, Hlc)]| positions.iter().all(|(_, j, m)| j >= m);
        assert_eq!(
            (behind_before.is_some(), !level(&before)),
            (behind_expected, behind_expected),
            "{probe}: premise: J is behind M after the stop only for a fresh probe: {behind_before:?} at {before:?}"
        );
        let mut last = before;
        for (at, round) in rounds.iter().enumerate() {
            for ((origin, then, _), (_, now, _)) in last.iter().zip(&round.positions) {
                assert!(
                    now >= then,
                    "{probe}, round {}: J's position for {origin:?} moved back",
                    at + 1
                );
            }
            last = round.positions.clone();
        }
        let done = rounds.iter().position(|round| round.result.is_ok() && round.behind.is_none());
        let done = done.unwrap_or_else(|| {
            panic!(
                "{probe}: J is not level in three rounds: {:?}",
                rounds
                    .iter()
                    .map(|r| (&r.result, r.behind, r.scoped_pages, r.whole_pages))
                    .collect::<Vec<_>>()
            )
        });
        let round = &rounds[done];
        assert!(
            !round.result.as_ref().is_err_and(|stop| stop.contains("unknown collection")),
            "{probe}: still stopped at an entry of an unknown collection"
        );
        assert!(
            round.documents_equal,
            "{probe}: the identity's documents differ after round {}",
            done + 1
        );
        assert!(
            level(&round.positions),
            "{probe}: a window from M did not carry J past M's position: {:?}",
            round.positions
        );
    }
}

// -- A parked binding above a drop and a write, released ------------------------------------------------------------

const RELEASE_KINDS: &[Kind] = &[Kind::Drop, Kind::Stage, Kind::Bind];

const fn release_line(seat: usize, column: Column, held: &'static str) -> Line {
    Line { seat, column, held, key: Key { lifts: BY_THE_SEED, kinds: RELEASE_KINDS } }
}

const THE_DROP_FIRST_LINES: [Line; 4] = [
    release_line(MEMBER, Column::Register, THE_SEEDED_DROP),
    release_line(MEMBER, Column::Superseded, SUPERSEDED_AT_THE_DROP),
    release_line(JOINER, Column::Register, THE_SEEDED_DROP),
    release_line(JOINER, Column::Superseded, SUPERSEDED_AT_THE_DROP),
];

/// **PIN: a binding held parked while the drop below it and a write above it arrive, then released.** A makes
/// `orders` with a document; B takes it and drops it (D); C makes a stage above D and binds it (B); W is a write of A's
/// above B. **The stage and the parked binding arrive by a batch with no window: a TEST DELIVERY,** no route of a cluster.
/// The member that met the drop while the binding was parked holds the drop in its register after the release; the one that
/// met the write first does not. Each joiner equals its member.
#[test]
fn pin_a_parked_binding_above_a_drop_and_a_write_released() {
    let mut world = World::empty();
    let create = world.made("A.create(orders)@110");
    let new_of_a = |world: &mut World, step: &str| {
        let before: BTreeSet<Stamp> =
            own_entries(world.cluster.e(A as usize)).unwrap().keys().copied().collect();
        world.steps(step);
        let mut new: Vec<OplogEntry> = own_entries(world.cluster.e(A as usize))
            .unwrap()
            .into_values()
            .filter(|entry| !before.contains(&entry.stamp))
            .collect();
        assert_eq!(new.len(), 1, "premise: {step} appends one entry: {new:?}");
        new.remove(0)
    };
    let document = new_of_a(&mut world, "A.write(orders/1)@111");
    world.steps("B<-A entries");
    let d = world.made("B.drop(orders)@120");
    let s = world.stage_by(C as usize, 140);
    let bind = world.bind_by(C as usize, 150, &s);
    let w = new_of_a(&mut world, "A.write(orders/2)@160");
    assert!(
        create.stamp < d.stamp && d.stamp < s.stamp && s.stamp < bind.stamp && bind.stamp < w.stamp,
        "premise: create < D < S < B < W"
    );
    let labels = [("D", d.stamp), ("S", s.stamp), ("B", bind.stamp), ("W", w.stamp)];
    let want = world.ledger.expected("orders");
    let rows: [(&str, [&str; 4], &[Line]); 2] = [
        ("the drop first", ["S", "B", "D", "W"], &THE_DROP_FIRST_LINES),
        ("the write first", ["S", "W", "B", "D"], &[]),
    ];
    for (what, order, lines) in rows {
        let (member, _dir) = fresh_member(world.cluster.base);
        deliver(&member, &create).unwrap();
        deliver(&member, &document).unwrap();
        for step in order {
            match step {
                "S" => {
                    member.apply_batch(std::slice::from_ref(&s)).unwrap();
                }
                "B" => {
                    member.apply_batch(std::slice::from_ref(&bind)).unwrap();
                }
                "D" => deliver(&member, &d).unwrap(),
                "W" => deliver(&member, &w).unwrap(),
                other => panic!("no step {other}"),
            }
            member.finish_purges_now().unwrap();
        }
        let (in_effect, parked) = register_of(&member);
        assert_eq!(
            (in_effect, parked),
            (Vec::new(), vec![bind.stamp]),
            "premise: {what}: the binding is parked before its release"
        );
        deliver(&member, &bind).unwrap();
        member.finish_purges_now().unwrap();
        let views = receivers(world.cluster.base, &member, &want, what);
        assert_eq!(
            pins_missed(&want, &views, lines, &labels, (LANDED, CONVERTED)),
            Vec::<String>::new(),
            "{what}"
        );
    }
}

// -- The keys -------------------------------------------------------------------------------------------------------

/// A pin lifts by its changes and its kinds. And on the tree's own lines of the one history: two of one set of kinds with
/// different changes lift apart.
#[test]
fn a_pin_lifts_by_its_changes_and_its_kinds() {
    use Change::*;
    let both = Key::on(Lifts::All(&[NoSeed, CreationArm]));
    assert!(!both.lifted(&[NoSeed], &[]), "all: one of the two");
    assert!(both.lifted(&[CreationArm, NoSeed], &[]), "all: the two");
    let either = Key::on(Lifts::Any(&[CreationArm, FirstRow]));
    assert!(!either.lifted(&[NoSeed], &[]), "any: neither");
    assert!(either.lifted(&[FirstRow], &[]), "any: the second alone");
    assert!(either.lifted(&[CreationArm], &[]), "any: the first alone");
    let of_a_kind = Key { lifts: Lifts::All(&[NoSeed]), kinds: &[Kind::Drop] };
    assert!(!of_a_kind.lifted(&[NoSeed], &[]), "a kind not converted keeps the pin");
    assert!(!of_a_kind.lifted(&[], &[Kind::Drop]), "the kind converted and the change not in");
    assert!(of_a_kind.lifted(&[NoSeed], &[Kind::Drop]), "both in");
    // The one history's lines with the four kinds they name PASSED AS CONVERTED (the tree has converted none) and one
    // change in: exactly these lift
    let lifted_by = |change: Change| -> Vec<(Shape, usize, Column)> {
        [Shape::DropAfterBinding, Shape::SeededThenMade, Shape::Equal]
            .into_iter()
            .flat_map(|shape| history_lines(shape).iter().map(move |line| (shape, line)))
            .filter(|(_, line)| line.key.lifted(&[change], HISTORY_KINDS))
            .map(|(shape, line)| (shape, line.seat, line.column))
            .collect()
    };
    use Shape::{DropAfterBinding as Late, SeededThenMade as Seeded};
    assert_eq!(
        lifted_by(NoSeed),
        vec![
            (Seeded, MEMBER, Column::Register),
            (Seeded, MEMBER, Column::Superseded),
            (Seeded, JOINER, Column::Register),
            (Seeded, JOINER, Column::Superseded),
        ],
        "S"
    );
    assert_eq!(
        lifted_by(DropRule),
        vec![
            (Late, MEMBER, Column::Register),
            (Late, MEMBER, Column::Superseded),
            (Late, JOINER, Column::Register),
            (Late, JOINER, Column::Superseded),
        ],
        "R"
    );
    assert_eq!(
        lifted_by(CreationArm),
        vec![(Seeded, MEMBER, Column::Identity), (Seeded, JOINER, Column::Presence)],
        "C"
    );
    assert_eq!(
        lifted_by(FirstRow),
        vec![(Seeded, JOINER, Column::Presence)],
        "the marks kept apart"
    );
}

/// The pins of the tree that are lifted with the changes `landed` in and the kinds `converted` converted, each by name,
/// once for each key: every key of the tree is in this one list.
fn pins_lifted(landed: &[Change], converted: &[Kind]) -> Vec<&'static str> {
    let of_single_rows = [
        ("PIN B", PIN_B),
        ("PIN P", PIN_P),
        ("the stamp pin", STAMP_PIN),
        ("the creator's hidden identity", THE_HIDDEN_IDENTITY_PIN),
        ("the joiner that lacks the identity's tombstone", THE_LACKING_JOINER_PIN),
        ("R1 not enforced", R1_NOT_ENFORCED_PIN),
    ];
    let of_lines = DROP_AFTER_BINDING
        .iter()
        .chain(&SEEDED_THEN_MADE)
        .map(|line| ("a line of the one history", line.key))
        .chain(THE_DROP_FIRST_LINES.iter().map(|line| ("a line of the parked release", line.key)));
    of_single_rows
        .into_iter()
        .chain(of_lines)
        .filter(|(_, key)| key.lifted(landed, converted))
        .map(|(what, _)| what)
        .collect()
}

/// The guard: no pin of the tree is lifted. A commit that lands a pin's changes and converts its kinds deletes the pin.
#[test]
fn no_pin_in_the_tree_is_lifted() {
    assert_eq!(pins_lifted(LANDED, CONVERTED), Vec::<&str>::new(), "lifted, and still in the tree");
}

/// The guard, told of one set of changes at a time with the kinds of the one history's lines converted (the parked
/// release's are among them), names exactly the pins that set lifts: every key of the tree is in one of these answers.
#[test]
fn the_guard_names_what_each_change_lifts() {
    use Change::*;
    let line1 = "a line of the one history";
    let line2 = "a line of the parked release";
    let rows: [(&[Change], Vec<&str>); 9] = [
        (&[], vec![]),
        (&[NoSeed], [[line1; 4], [line2; 4]].concat()),
        (&[DropRule], vec![line1; 4]),
        (&[DatabaseBurials], vec!["PIN B"]),
        (&[CreationArm], [&["the creator's hidden identity"][..], &[line1; 2]].concat()),
        (
            &[FirstRow],
            vec!["PIN P", "the stamp pin", "the joiner that lacks the identity's tombstone", line1],
        ),
        (&[Readers], vec![]),
        (
            &[FirstRow, Readers],
            vec!["PIN P", "the stamp pin", "the joiner that lacks the identity's tombstone", line1],
        ),
        (&[NoScopedStage], vec!["R1 not enforced"]),
    ];
    for (landed, named) in rows {
        assert_eq!(pins_lifted(landed, HISTORY_KINDS), named, "{landed:?}");
    }
}

/// A kind not converted keeps the pin, on the tree's own keys: with every change in, no line comes off while a kind it
/// names is not converted. The keys of single rows name no kind and come off with their changes alone.
#[test]
fn a_kind_not_converted_keeps_every_line_that_names_it() {
    let single_rows = [
        "PIN B",
        "PIN P",
        "the stamp pin",
        "the creator's hidden identity",
        "the joiner that lacks the identity's tombstone",
        "R1 not enforced",
    ];
    assert_eq!(pins_lifted(&EVERY_CHANGE, &[]), single_rows, "no kind converted");
    for left_out in HISTORY_KINDS {
        let converted: Vec<Kind> = EVERY_KIND.into_iter().filter(|kind| kind != left_out).collect();
        let mut lifted = single_rows.to_vec();
        // the parked release's lines name every kind of the history's but the creation
        if !RELEASE_KINDS.contains(left_out) {
            lifted.extend(["a line of the parked release"; 4]);
        }
        assert_eq!(pins_lifted(&EVERY_CHANGE, &converted), lifted, "all but {left_out:?}");
    }
}

// -- The pins the comparison consults -------------------------------------------------------------------------------

/// Every change.
const EVERY_CHANGE: [Change; 8] = [
    Change::NoSeed,
    Change::DropRule,
    Change::DatabaseBurials,
    Change::CreationArm,
    Change::FirstRow,
    Change::Readers,
    Change::NoScopedStage,
    Change::ShadowDeferral,
];

/// Every kind of fact.
const EVERY_KIND: [Kind; 7] = [
    Kind::Create,
    Kind::Touch,
    Kind::Drop,
    Kind::DatabaseDrop,
    Kind::Stage,
    Kind::Bind,
    Kind::Recreate,
];

fn every_change_but(change: Change) -> Vec<Change> {
    EVERY_CHANGE.into_iter().filter(|other| *other != change).collect()
}

/// PIN B, PIN P and the stamp pin themselves, each asked with its change in and nothing else, and with every change but
/// its own in and every kind converted: the first takes it away and the second leaves it.
#[test]
fn each_pin_the_comparison_consults_goes_with_its_own_change() {
    // PIN B: a database drop's burial sorts above the drop, which is the function's floor
    let mut world = World::empty();
    world.steps("A.create(orders)@110; B<-A entries");
    world.steps("B.dropdb@130");
    let buried = world.ledger.expected("orders");
    let burial = buried.pinned_at(&[], &[]);
    assert!(burial.is_some() && burial > buried.answer.floor, "premise: PIN B applies: {burial:?}");
    assert_eq!(buried.pinned_at(&[Change::DatabaseBurials], &[]), None, "PIN B: its change alone");
    assert_eq!(
        buried.pinned_at(&every_change_but(Change::DatabaseBurials), &EVERY_KIND),
        burial,
        "PIN B: every kind converted and every change but its own"
    );
    // PIN P and the stamp pin: a binding is the name's first event, and a drop ends what it bound
    let mut world = World::empty();
    let stage = world.stage_by(C as usize, 140);
    world.bind_by(C as usize, 150, &stage);
    let dropped = world.made("C.drop(orders)@160");
    let want = world.ledger.expected("orders");
    let seat = Seat::JoinerAfterRelease;
    assert!(pin_p(&want, seat, &[], &[]), "premise: PIN P applies");
    assert_eq!(
        stamp_pin(&want, STAGE, seat, &[], &[]),
        Some(dropped.stamp),
        "premise: the stamp pin applies"
    );
    assert!(!pin_p(&want, seat, &[Change::FirstRow], &[]), "PIN P: its change alone");
    assert_eq!(
        stamp_pin(&want, STAGE, seat, &[Change::FirstRow], &[]),
        None,
        "the stamp pin: its change alone"
    );
    let others = every_change_but(Change::FirstRow);
    assert!(pin_p(&want, seat, &others, &EVERY_KIND), "PIN P: every change but its own");
    assert_eq!(
        stamp_pin(&want, STAGE, seat, &others, &EVERY_KIND),
        Some(dropped.stamp),
        "the stamp pin: every change but its own"
    );
}
