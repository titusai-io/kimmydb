//! A parked event of a member's own origin takes effect only through what has read behind it (ADR-212, amended). The release
//! of its held mark leaves it behind the member's vector, so what stood above it is asked for by no pull again: a peer that
//! can release it and cannot serve what followed loses that for good.
//!
//! The world: B keeps its epoch and loses writes it made, the binding of a name among them. H holds all of them. S can serve
//! B a pull that names the binding's held mark, and, in the rows that say so, refuses B's replay.

use super::*;

/// How S, the member B dials, came by what it holds.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Fed {
    /// A whole pull from H while H held B's first lost write and not yet the binding, then the rest by a window: S has a
    /// state-held row on B's origin, and the binding and the row after it as entries.
    PagesThenAWindow,
    /// By windows alone: the control, with no row.
    Entries,
    /// By windows, up to B's first lost write; then S writes once and its retention takes all but that newest write, the
    /// first lost write with it; then the rest by a window. S refuses B's replay for what retention removed and still serves
    /// B's pull. B loses one more plain write here, below the binding, which S holds as an entry.
    EntriesThenCollected,
}

/// B keeps its epoch and loses three writes it made, in this order: a plain write (items 7), the binding of `orders` to its
/// stage, and a document of the stage (4); then it writes once more. H holds all of it.
struct Probe {
    b: Engine,
    holder: Engine,
    s: Engine,
    catch_up: Arc<CatchUp>,
    stalls: PeerStalls,
    first: Stamp,
    /// The plain write below the binding that S holds as an entry, where B lost one ([`Fed::EntriesThenCollected`]).
    lower: Option<Stamp>,
    binding: Stamp,
    row: Stamp,
    floor_file: std::path::PathBuf,
    marker_file: std::path::PathBuf,
    _dirs: Vec<tempfile::TempDir>,
}

impl Probe {
    fn new(fed: Fed, wait: Duration) -> Self {
        let b_dir = tempfile::tempdir().unwrap();
        let b_path = b_dir.path().join("kimmy.redb");
        let b = Engine::open(&b_path).unwrap();
        b.create_collection("shop", "orders").unwrap();
        b.create_collection("shop", "items").unwrap();
        a_stage(&b, STAGE);
        for id in 1..=3 {
            put(&b, STAGE, id);
        }
        let holder_dir = tempfile::tempdir().unwrap();
        let holder = Engine::open(&holder_dir.path().join("kimmy.redb")).unwrap();
        take_in_position(&holder, &whole_oplog(&b));

        let save_dir = tempfile::tempdir().unwrap();
        let saved = save_dir.path().join("saved.redb");
        let b = with_its_file(b, &b_path, || {
            std::fs::copy(&b_path, &saved).unwrap();
        });
        let (node, epoch) = (b.node_id(), b.epoch());
        let held_at_the_save = whole_oplog(&b).len();

        // the first lost write, and H takes it
        put(&b, "items", 7);
        take_in_position(&holder, &whole_oplog(&b));

        // S, as far as this: nothing else of B's is anywhere but on B yet
        let s_dir = tempfile::tempdir().unwrap();
        let s = Engine::open(&s_dir.path().join("kimmy.redb")).unwrap();
        if fed == Fed::PagesThenAWindow {
            let mut progress = kimmy_storage::SnapshotProgress::whole_database();
            let mut pages_applied = 0;
            while !progress.is_complete() {
                let page =
                    holder.snapshot_page(progress.after().cloned(), progress.scope()).unwrap();
                let applied = kimmy_storage::test_pull::counted(
                    &mut pages_applied,
                    8,
                    s.apply_snapshot_page(holder.node_id(), &mut progress, &page).unwrap(),
                );
                assert_eq!(
                    applied.purge_pending, None,
                    "premise: S's join waits on nothing: {applied:?}"
                );
            }
        }

        if fed == Fed::EntriesThenCollected {
            take_in_position(&s, &whole_oplog(&holder));
            put(&s, "items", 500);
            collect_all_but_the_newest(&s);
            put(&b, "items", 8);
        }

        bind(&b, STAGE);
        put(&b, STAGE, 4);
        let lost: Vec<OplogEntry> = whole_oplog(&b)
            .into_iter()
            .skip(held_at_the_save)
            .filter(|e| e.stamp.node == node)
            .collect();
        let plain_below = if fed == Fed::EntriesThenCollected { 2 } else { 1 };
        let mut kinds = vec![OpKind::Insert; plain_below];
        kinds.extend([OpKind::BindCollection, OpKind::Insert]);
        assert_eq!(
            lost.iter().map(|e| e.kind).collect::<Vec<_>>(),
            kinds,
            "premise: the lost entries, in order"
        );
        let first = lost[0].stamp;
        let lower = (plain_below == 2).then(|| lost[1].stamp);
        let (binding, row) = (lost[plain_below].stamp, lost[plain_below + 1].stamp);
        take_in_position(&holder, &whole_oplog(&b));
        match fed {
            Fed::PagesThenAWindow => {
                let rest: Vec<OplogEntry> = whole_oplog(&holder)
                    .into_iter()
                    .filter(|e| e.stamp.node == node && e.stamp > first)
                    .collect();
                assert_eq!(
                    rest.iter().map(|e| e.stamp).collect::<Vec<_>>(),
                    vec![binding, row],
                    "premise: what S takes by a window"
                );
                take_in_position(&s, &rest);
            }
            Fed::Entries => take_in_position(&s, &whole_oplog(&holder)),
            Fed::EntriesThenCollected => {
                let rest: Vec<OplogEntry> = whole_oplog(&holder)
                    .into_iter()
                    .filter(|e| e.stamp.node == node && e.stamp > first)
                    .collect();
                take_in_position(&s, &rest);
            }
        }

        let b = with_its_file(b, &b_path, || {
            std::fs::copy(&saved, &b_path).unwrap();
        });
        assert_eq!((b.node_id(), b.epoch()), (node, epoch), "premise: the same node and epoch");
        for stamp in [first, binding, row] {
            assert!(!b.has_oplog_entry(&stamp).unwrap(), "premise: B lost it");
            assert!(holder.has_oplog_entry(&stamp).unwrap(), "premise: H has it");
        }
        let marker_dir = tempfile::tempdir().unwrap();
        let catch_up = CatchUp::open(marker_dir.path(), wait);
        let floor = b.own_position_at_open();
        catch_up.arm_replay(floor, None).unwrap();
        put(&b, "items", 100);
        let origin = row.origin();
        assert!(
            b.witnessed_vector().unwrap().get(origin) > row.hlc,
            "premise: B's vector is above all it lost"
        );

        // what S holds, and the row it has or has not
        assert!(
            s.has_oplog_entry(&binding).unwrap() && s.has_oplog_entry(&row).unwrap(),
            "premise: S holds the binding and the row as entries"
        );
        assert!(s.version_vector().unwrap().get(origin) >= row.hlc, "premise: S can name them");
        assert_eq!(s.resolve("shop", "orders").unwrap().physical, STAGE, "premise: S is bound");
        let s_row = s.state_held().unwrap().get(origin);
        match fed {
            Fed::PagesThenAWindow => {
                assert!(s_row > floor, "premise: S's row on B's origin is above B's replay floor");
                assert!(
                    s_row >= first.hlc && s_row < binding.hlc,
                    "premise: and below the binding"
                );
            }
            Fed::Entries => {
                assert_eq!(s_row, Hlc::ZERO, "premise: the control has no row on B's origin");
            }
            Fed::EntriesThenCollected => {
                assert_eq!(s_row, Hlc::ZERO, "premise: no state-held row on B's origin");
                let collected = s.oplog_collected().unwrap().get(origin);
                assert!(
                    floor < first.hlc && collected >= first.hlc && collected < binding.hlc,
                    "premise: retention took the first lost write, above B's floor and below the binding"
                );
                assert!(
                    lower.is_some_and(|lower| s.has_oplog_entry(&lower).unwrap()),
                    "premise: S holds the lower plain write as an entry"
                );
            }
        }

        Probe {
            b,
            holder,
            s,
            catch_up,
            stalls: PeerStalls::new(),
            first,
            lower,
            binding,
            row,
            floor_file: marker_dir.path().join(crate::catchup::REPLAY_FLOOR_FILE),
            marker_file: marker_dir.path().join(crate::catchup::FILE),
            _dirs: vec![b_dir, holder_dir, s_dir, save_dir, marker_dir],
        }
    }

    fn parked(&self) -> bool {
        matches!(
            self.b.resolve_for_write("shop", "orders"),
            Err(kimmy_storage::StorageError::NameSuperseded { parked: true, .. })
        )
    }

    /// H dials B and serves B's replay on that contact, which parks the binding (T8's first step).
    async fn the_holder_dials_and_the_binding_is_parked(&self) {
        let members = Members::default();
        members.set_catch_up(Arc::clone(&self.catch_up));
        let (mut ours, far) = tokio::io::duplex(MAX_FRAME);
        let serving = serve_peer(
            &self.b,
            far,
            SECRET,
            BINDING,
            None,
            ServeBudgets::serving(),
            Some(&members),
        );
        let mut of_the_holder = PeerStalls::new();
        let asking = async {
            open_handshake(&self.holder, &mut ours, SECRET, BINDING).await.unwrap();
            let outcome = sync_over(
                &self.holder,
                &mut ours,
                addr(),
                self.b.node_id(),
                None,
                &mut of_the_holder,
            )
            .await;
            drop(ours);
            outcome
        };
        let (_, outcome) = tokio::join!(serving, asking);
        outcome.expect("premise: H's contact succeeds");
        assert!(
            self.parked() && !self.catch_up.replay_answered(self.holder.node_id()),
            "premise: the inbound replay stalled behind the binding"
        );
        let witnessed = self.b.witnessed_vector().unwrap();
        assert!(
            witnessed.get(self.binding.origin()) > self.binding.hlc,
            "premise: the parked binding is below B's witnessed vector"
        );
        let spans = self.b.held_marks_covered_by(&witnessed).unwrap();
        assert!(
            spans.iter().any(|(_, marks)| marks.contains(&self.binding.hlc)),
            "premise: the parked binding has a held mark the vector covers"
        );
        assert!(
            self.b.has_oplog_entry(&self.first).unwrap(),
            "premise: H's replay brought the first write"
        );
        assert!(!self.b.has_oplog_entry(&self.row).unwrap(), "premise: and stopped before the row");
    }

    /// B dials S; answers (S's new state-held refusals, the passes B made).
    async fn dials_s(&mut self) -> (u64, usize) {
        let before = self.s.state_held_refusals();
        let (_, asked) =
            contact(&self.b, &self.s, Some(&self.catch_up), &mut self.stalls, REQUEST_TIMEOUT)
                .await;
        let refused = self.s.state_held_refusals() - before;
        (refused, asked.vectors)
    }

    /// (parked, the binding served, B holds the row, S answered, H answered)
    fn state(&self) -> (bool, bool, bool, bool, bool) {
        (
            self.parked(),
            serves(&self.b, STAGE),
            holds(&self.b, STAGE, 4),
            self.catch_up.replay_answered(self.s.node_id()),
            self.catch_up.replay_answered(self.holder.node_id()),
        )
    }
}

/// E1, and E7 (H's replay has read through the binding, by stalling behind it, and S's has not): S has a state-held row on
/// B's origin, so it refuses B's replay and still serves the pull.
#[tokio::test]
async fn a_peer_that_refuses_the_replay_releases_no_parked_event_of_the_members_own() {
    let mut p = Probe::new(Fed::PagesThenAWindow, Duration::from_secs(120));
    p.the_holder_dials_and_the_binding_is_parked().await;
    assert_eq!(
        (
            p.catch_up.behind.vouches(p.holder.node_id(), &p.binding),
            p.catch_up.behind.vouches(p.s.node_id(), &p.binding)
        ),
        (true, false),
        "premise: H's replay has read through the binding, and S's has not"
    );
    let before = p.s.state_held_refusals();
    let asks = contact_noting_the_asks(&p.b, &p.s, &p.catch_up, &mut p.stalls).await;
    let refused = p.s.state_held_refusals() - before;
    let (parked, bound, row_held, s_answered, h_answered) = p.state();
    let ask = "E1: marked spans asked of S that hold the binding";
    let e1 = "E1 (refusals, passes, parked, row held, S answered)";
    let e7 = "E7: H's read-through lets S's contact release nothing (parked, bound, H answered)";
    assert_eq!(
        (
            (ask, asks.spans_holding(&p.binding)),
            (e1, (refused, asks.passes, parked, row_held, s_answered)),
            (e7, (parked, bound, h_answered)),
        ),
        ((ask, 0), (e1, (1, 1, true, false, false)), (e7, (true, false, false))),
    );
}

/// E2, the control: S has no row, so its replay reads through and its pull releases.
#[tokio::test]
async fn a_peer_whose_replay_reads_through_releases_the_parked_event_and_brings_what_followed() {
    let mut p = Probe::new(Fed::Entries, Duration::from_secs(120));
    p.the_holder_dials_and_the_binding_is_parked().await;
    let (refused, passes) = p.dials_s().await;
    // H is answered too: what was kept of its page reached the end of what it held, and is applied
    // once S's contact releases the binding.
    assert_eq!(
        (refused, passes, p.state()),
        (0, 2, (false, true, true, true, true)),
        "(refusals, passes, (parked, bound, row held, S answered, H answered))"
    );
}

/// E3: S is given up on, which counts as its answer and vouches for nothing. H still owes, and one contact with it releases
/// the binding and brings the row.
#[tokio::test]
async fn after_a_refusing_peer_is_given_up_on_a_holder_releases_and_brings_what_followed() {
    let mut p = Probe::new(Fed::PagesThenAWindow, Duration::from_millis(1500));
    p.stalls.whole_pull_gate_mut().set_hold_planned_pulls_for_test(true);
    p.the_holder_dials_and_the_binding_is_parked().await;
    p.dials_s().await;
    tokio::time::sleep(Duration::from_millis(1800)).await;
    p.dials_s().await;
    assert!(
        !p.catch_up.replay_answered(p.s.node_id()) && p.b.snapshots_to_resume().unwrap().is_empty(),
        "premise: after one wait under the hold, S still owes and no state pull started"
    );
    let given_up = p
        .stalls
        .tick_third_door_g(&p.catch_up, std::time::Instant::now() + Duration::from_millis(1800));
    assert_eq!(given_up, vec![p.s.node_id()], "premise: fallback gave up on S after second wait");
    assert!(p.b.snapshots_to_resume().unwrap().is_empty(), "premise: no state pull from S started");
    assert_eq!(
        p.state(),
        (true, false, false, true, false),
        "S given up on: (parked, bound, row held, S answered, H answered)"
    );
    let (_, asked) =
        contact(&p.b, &p.holder, Some(&p.catch_up), &mut p.stalls, REQUEST_TIMEOUT).await;
    assert_eq!(
        (asked.vectors, p.state()),
        (2, (false, true, true, true, true)),
        "after H: (passes, (parked, bound, row held, S answered, H answered))"
    );
}

// -- the flag's rows: a park made while a tick judges ----------------------------------------------------------------

/// `by` dials `b` for one contact; `b`, serving it, asks the replay on it. What `by`'s round came to.
async fn dials_in(
    by: &Engine,
    b: &Engine,
    catch_up: &Arc<CatchUp>,
) -> Result<SyncOutcome, ProtocolError> {
    let members = Members::default();
    members.set_catch_up(Arc::clone(catch_up));
    let (mut ours, far) = tokio::io::duplex(MAX_FRAME);
    let serving =
        serve_peer(b, far, SECRET, BINDING, None, ServeBudgets::serving(), Some(&members));
    let mut of_the_dialler = PeerStalls::new();
    let asking = async {
        open_handshake(by, &mut ours, SECRET, BINDING).await.unwrap();
        let outcome =
            sync_over(by, &mut ours, addr(), b.node_id(), None, &mut of_the_dialler).await;
        drop(ours);
        outcome
    };
    let (_, outcome) = tokio::join!(serving, asking);
    outcome
}

/// [`dials_in`], and what `b` answered each page of the replay it asked: whether it said the replay is done.
async fn dials_in_noting_the_acks(by: &Engine, b: &Engine, catch_up: &Arc<CatchUp>) -> Vec<bool> {
    let members = Members::default();
    members.set_catch_up(Arc::clone(catch_up));
    let (mut ours, far) = tokio::io::duplex(MAX_FRAME);
    let written = Arc::new(std::sync::Mutex::new(Vec::new()));
    let far = Recording { inner: far, written: Arc::clone(&written), broken: None };
    let serving =
        serve_peer(b, far, SECRET, BINDING, None, ServeBudgets::serving(), Some(&members));
    let mut of_the_dialler = PeerStalls::new();
    let asking = async {
        open_handshake(by, &mut ours, SECRET, BINDING).await.unwrap();
        let outcome =
            sync_over(by, &mut ours, addr(), b.node_id(), None, &mut of_the_dialler).await;
        drop(ours);
        outcome
    };
    let (_, outcome) = tokio::join!(serving, asking);
    outcome.expect("premise: the newcomer's contact");
    let written = written.lock().unwrap().clone();
    let mut left = written.as_slice();
    let mut acks = Vec::new();
    while !left.is_empty() {
        if let Message::ReplayAck { done, .. } = read_frame(&mut left).await.expect("it reads back")
        {
            acks.push(done);
        }
    }
    acks
}

fn is_parked(b: &Engine) -> bool {
    matches!(
        b.resolve_for_write("shop", "orders"),
        Err(kimmy_storage::StorageError::NameSuperseded { parked: true, .. })
    )
}

/// Every entry `of` holds, however many pages that is.
fn everything_of(of: &Engine) -> Vec<OplogEntry> {
    of.entries_for_peer(Hlc::ZERO, 100 * MAX_BATCH, kimmy_storage::WalkScope::Background)
        .unwrap()
        .entries
}

/// B keeps its epoch and loses three writes it made, in this order: a write into `shop.late`, a collection H created after
/// B's file was saved (so the restored B lacks it); the binding of `orders` to its stage; and a document of the stage.
struct Late {
    b: Arc<Engine>,
    holder: Arc<Engine>,
    catch_up: Arc<CatchUp>,
    stalls: PeerStalls,
    late_write: Stamp,
    binding: Stamp,
    row: Stamp,
    marker_dir: tempfile::TempDir,
    _dirs: Vec<tempfile::TempDir>,
}

impl Late {
    fn new() -> Self {
        let b_dir = tempfile::tempdir().unwrap();
        let b_path = b_dir.path().join("kimmy.redb");
        let b = Engine::open(&b_path).unwrap();
        b.create_collection("shop", "orders").unwrap();
        a_stage(&b, STAGE);
        for id in 1..=3 {
            put(&b, STAGE, id);
        }
        let holder_dir = tempfile::tempdir().unwrap();
        let holder = Engine::open(&holder_dir.path().join("kimmy.redb")).unwrap();
        take_in_position(&holder, &whole_oplog(&b));

        let save_dir = tempfile::tempdir().unwrap();
        let saved = save_dir.path().join("saved.redb");
        let b = with_its_file(b, &b_path, || {
            std::fs::copy(&b_path, &saved).unwrap();
        });
        let (node, epoch) = (b.node_id(), b.epoch());
        let held_at_the_save = whole_oplog(&b).len();

        // H creates `late`; B takes it, and writes into it
        std::thread::sleep(Duration::from_millis(5));
        holder.create_collection("shop", "late").unwrap();
        let creation: Vec<OplogEntry> = whole_oplog(&holder)
            .into_iter()
            .filter(|e| e.stamp.node == holder.node_id() && e.kind == OpKind::CreateCollection)
            .collect();
        assert_eq!(creation.len(), 1, "premise: H's one creation");
        take_in_position(&b, &creation);
        put(&b, "late", 1);
        bind(&b, STAGE);
        put(&b, STAGE, 4);
        let lost: Vec<OplogEntry> = whole_oplog(&b)
            .into_iter()
            .skip(held_at_the_save)
            .filter(|e| e.stamp.node == node)
            .collect();
        assert_eq!(
            lost.iter().map(|e| e.kind).collect::<Vec<_>>(),
            vec![OpKind::Insert, OpKind::BindCollection, OpKind::Insert],
            "premise: the three lost entries, in order"
        );
        let (late_write, binding, row) = (lost[0].stamp, lost[1].stamp, lost[2].stamp);
        take_in_position(&holder, &whole_oplog(&b));

        let b = with_its_file(b, &b_path, || {
            std::fs::copy(&saved, &b_path).unwrap();
        });
        assert_eq!((b.node_id(), b.epoch()), (node, epoch), "premise: the same node and epoch");
        assert!(b.get_collection("shop", "late").is_err(), "premise: B lacks `late`");
        for stamp in [late_write, binding, row] {
            assert!(!b.has_oplog_entry(&stamp).unwrap(), "premise: B lost it");
            assert!(holder.has_oplog_entry(&stamp).unwrap(), "premise: H has it");
        }
        let marker_dir = tempfile::tempdir().unwrap();
        let catch_up = CatchUp::open(marker_dir.path(), Duration::from_secs(120));
        catch_up.arm_replay(b.own_position_at_open(), None).unwrap();
        put(&b, STAGE, 100);
        assert!(
            b.witnessed_vector().unwrap().get(row.origin()) > row.hlc,
            "premise: B's vector is above all it lost"
        );
        Late {
            b: Arc::new(b),
            holder: Arc::new(holder),
            catch_up,
            stalls: PeerStalls::new(),
            late_write,
            binding,
            row,
            marker_dir,
            _dirs: vec![b_dir, holder_dir, save_dir],
        }
    }

    /// (the late write held, the binding held, the row held, parked)
    fn holds(&self) -> (bool, bool, bool, bool) {
        let has = |stamp| self.b.has_oplog_entry(stamp).unwrap();
        (has(&self.late_write), has(&self.binding), has(&self.row), is_parked(&self.b))
    }

    /// B dials H. The replay runs ahead of the pull, and stops on its first entry for want of `late`; the pull of the
    /// same contact then brings H's creation of `late`.
    async fn first_showing(&mut self) {
        let from = self.catch_up.replay_from(self.holder.node_id(), self.b.node_id());
        let stalled = stalled_here();
        contact(&self.b, &self.holder, Some(&self.catch_up), &mut self.stalls, REQUEST_TIMEOUT)
            .await;
        assert!(stalled_here() > stalled, "premise: the replay page stalled");
        assert_eq!(
            self.holds(),
            (false, false, false, false),
            "premise: nothing of it applied, nothing parked"
        );
        assert!(self.b.get_collection("shop", "late").is_ok(), "premise: the pull brought `late`");
        assert_eq!(
            (self.catch_up.reason(), self.catch_up.replay_answered(self.holder.node_id())),
            (Some(crate::facts::CatchUpReason::Restored), false),
            "premise: the proof marked, and H still owes"
        );
        assert_eq!(
            self.catch_up.replay_from(self.holder.node_id(), self.b.node_id()),
            from,
            "premise: the cursor did not move, so the same page is served again"
        );
        assert_eq!(self.stored_pulls(), 0, "premise: no stored pull after the first showing");
    }

    fn stored_pulls(&self) -> usize {
        self.b.snapshots_to_resume().unwrap().len()
    }

    fn marker_file(&self) -> std::path::PathBuf {
        self.marker_dir.path().join(crate::catchup::FILE)
    }

    fn temporary_marker(&self) -> std::path::PathBuf {
        self.marker_dir.path().join(format!("{}.tmp", crate::catchup::FILE))
    }

    /// A directory where the marker's temporary file goes: every write of the marker fails.
    fn block_marker_writes(&self) {
        std::fs::create_dir(self.temporary_marker()).unwrap();
    }

    fn free_marker_writes(&self) {
        std::fs::remove_dir(self.temporary_marker()).unwrap();
    }
}

/// B keeps its epoch and loses a plain write and, after it, the binding of `orders` to its stage: nothing follows the
/// binding, so a page that parks it ends the replay. A is a member that has answered; N holds what B lost, and no tick
/// has noted it.
struct Newcomer {
    b: Arc<Engine>,
    n: Arc<Engine>,
    a: NodeId,
    /// What B lost: a plain write, the binding, and the row where the world has one.
    lost: Vec<Stamp>,
    /// Holds all that N holds and one more write B lost, which N never got.
    further: Arc<Engine>,
    /// A copy of N's file as it holds all of that, before anything a row does to it.
    n_saved: std::path::PathBuf,
    catch_up: Arc<CatchUp>,
    marker_dir: tempfile::TempDir,
    _dirs: Vec<tempfile::TempDir>,
}

impl Newcomer {
    fn new() -> Self {
        Self::build(false, true)
    }

    /// With `row_after`, B also lost a document of the stage, written after the binding. Without `writes_after`, B has
    /// written nothing since its loss.
    fn build(row_after: bool, writes_after: bool) -> Self {
        Self::build_with_more(row_after, writes_after, 0)
    }

    /// [`Self::build`], B having lost `more` plain writes besides, made after all of [`Self::lost`].
    fn build_with_more(row_after: bool, writes_after: bool, more: usize) -> Self {
        let b_dir = tempfile::tempdir().unwrap();
        let b_path = b_dir.path().join("kimmy.redb");
        let b = Engine::open(&b_path).unwrap();
        b.create_collection("shop", "orders").unwrap();
        b.create_collection("shop", "items").unwrap();
        a_stage(&b, STAGE);
        for id in 1..=3 {
            put(&b, STAGE, id);
        }
        let n_dir = tempfile::tempdir().unwrap();
        let n = Engine::open(&n_dir.path().join("kimmy.redb")).unwrap();
        take_in_position(&n, &whole_oplog(&b));
        let save_dir = tempfile::tempdir().unwrap();
        let saved = save_dir.path().join("saved.redb");
        let b = with_its_file(b, &b_path, || {
            std::fs::copy(&b_path, &saved).unwrap();
        });
        let held_at_the_save = whole_oplog(&b).len();
        put(&b, "items", 7);
        bind(&b, STAGE);
        let mut kinds = vec![OpKind::Insert, OpKind::BindCollection];
        if row_after {
            put(&b, STAGE, 4);
            kinds.push(OpKind::Insert);
        }
        let lost: Vec<OplogEntry> = whole_oplog(&b).into_iter().skip(held_at_the_save).collect();
        assert_eq!(
            lost.iter().map(|e| e.kind).collect::<Vec<_>>(),
            kinds,
            "premise: the lost entries, in order"
        );
        let items = b.get_collection("shop", "items").unwrap();
        for id in 0..more {
            b.insert(&items, bson::doc! { "_id": 10_000 + id as i64 }).unwrap();
        }
        take_in_position(&n, &everything_of(&b));
        let further_dir = tempfile::tempdir().unwrap();
        let further = Engine::open(&further_dir.path().join("kimmy.redb")).unwrap();
        put(&b, "items", 8);
        take_in_position(&further, &everything_of(&b));
        let n_path = n_dir.path().join("kimmy.redb");
        let n_saved = n_dir.path().join("saved.redb");
        let n = with_its_file(n, &n_path, || {
            std::fs::copy(&n_path, &n_saved).unwrap();
        });
        let lost: Vec<Stamp> = lost.iter().map(|e| e.stamp).collect();
        let b = with_its_file(b, &b_path, || {
            std::fs::copy(&saved, &b_path).unwrap();
        });
        let marker_dir = tempfile::tempdir().unwrap();
        let catch_up = CatchUp::open(marker_dir.path(), Duration::from_secs(120));
        catch_up.arm_replay(b.own_position_at_open(), None).unwrap();
        if writes_after {
            put(&b, "items", 100);
        }
        let a = NodeId::from_bytes([7; 16]);
        catch_up.replay_finished(a);
        Newcomer {
            b: Arc::new(b),
            n: Arc::new(n),
            a,
            lost,
            further: Arc::new(further),
            n_saved,
            catch_up,
            marker_dir,
            _dirs: vec![b_dir, n_dir, save_dir, further_dir],
        }
    }

    /// (the replay armed, the floor file there, the binding parked)
    fn replay_state(&self) -> (bool, bool, bool) {
        replay_state(&self.catch_up, &self.floor_file(), &self.b)
    }

    fn floor_file(&self) -> std::path::PathBuf {
        self.marker_dir.path().join(crate::catchup::REPLAY_FLOOR_FILE)
    }
}

/// (the replay armed, the floor file there, the binding parked)
fn replay_state(catch_up: &CatchUp, floor: &std::path::Path, b: &Engine) -> (bool, bool, bool) {
    (catch_up.replay_armed(), floor.exists(), is_parked(b))
}

/// How many replay pages applied on this thread have stalled.
fn stalled_here() -> u64 {
    TEST_STALLED_HERE.with(std::cell::Cell::get)
}

/// A rule holds at a judgement of `b` that reached `reached` at `now`, with `a` alone listed, but for what `b` holds
/// parked: a member marked with nothing of that, handed the same peers and the same vectors, is cleared by dominance. It
/// asks the rules themselves, and reads nothing of what is parked.
fn a_rule_would_hold(
    b: &Engine,
    a: NodeId,
    reached: &[crate::catchup::Reached],
    now: std::time::Instant,
) {
    let dir = tempfile::tempdir().unwrap();
    let other = CatchUp::open(dir.path(), Duration::from_secs(120));
    other.mark(crate::facts::CatchUpReason::Restored).unwrap();
    let (witnessed, servable) = (b.witnessed_figure().unwrap(), b.figure_vector().unwrap());
    let live: std::collections::BTreeSet<NodeId> = [a].into();
    let since = other.marks_seen();
    let decision = other.evaluate(&crate::catchup::Tick {
        me: b.node_id(),
        reached,
        mine_witnessed: &witnessed,
        mine_servable: &servable,
        snapshot_pending: false,
        stalled: &[],
        live: Some(&live),
        expected_members: None,
        now,
        since,
        level: None,
    });
    assert_eq!(
        decision,
        crate::catchup::Decision::Cleared("dominance"),
        "premise: a rule holds at this judgement, but for what is parked"
    );
}

/// How many times a judgement on this thread has read the member's own parked writes.
fn tick_parked_reads() -> u64 {
    crate::peers::TEST_TICK_PARKED_READS.with(std::cell::Cell::get)
}

/// A, reached and covered: what [`judges`] hands a judgement.
fn a_covered(a: NodeId) -> [crate::catchup::Reached; 1] {
    [crate::catchup::Reached {
        node: a,
        servable: kimmy_core::VersionVector::new(),
        witnessed: kimmy_core::VersionVector::new(),
        facts: None,
    }]
}

/// One judgement of `b` that reached A alone, covered, with A alone listed.
fn judges(b: &Engine, catch_up: &CatchUp, a: NodeId) -> crate::catchup::Decision {
    judges_reaching(b, catch_up, a, &a_covered(a))
}

/// One judgement of `b` with `a` alone listed, that reached `reached`.
fn judges_reaching(
    b: &Engine,
    catch_up: &CatchUp,
    a: NodeId,
    reached: &[crate::catchup::Reached],
) -> crate::catchup::Decision {
    judges_at(b, catch_up, a, reached, std::time::Instant::now())
}

/// [`judges_reaching`], judged at `now`.
fn judges_at(
    b: &Engine,
    catch_up: &CatchUp,
    a: NodeId,
    reached: &[crate::catchup::Reached],
    now: std::time::Instant,
) -> crate::catchup::Decision {
    let members = Members::default();
    members.insert_for_test(addr(), a);
    let since = catch_up.marks_seen();
    crate::peers::judge_catch_up_since(
        catch_up,
        b,
        &PeerStalls::new(),
        Some(&members),
        reached,
        None,
        since,
        now,
    )
}

/// A member no row of these makes dial: one that has answered the replay where a row says so.
fn another_member() -> NodeId {
    NodeId::from_bytes([7; 16])
}

/// E34 leg 2: the operator deletes the marker, unread, and every write of it fails while a page shown again parks the
/// binding. The delete answers nothing about that park: once the disk works, a tick marks the member.
#[tokio::test]
async fn a_park_whose_mark_never_reached_the_disk_is_marked_by_a_later_tick() {
    let mut w = Late::new();
    w.first_showing().await;
    std::fs::remove_file(w.marker_file()).unwrap();
    w.block_marker_writes();
    let _ = dials_in(&w.holder, &w.b, &w.catch_up).await;
    assert!(w.holds().3, "premise: the second showing parked the binding");
    judges(&w.b, &w.catch_up, another_member());
    assert_eq!(
        (w.catch_up.is_set(), w.stored_pulls()),
        (false, 0),
        "premise: the delete is read, and no whole pull is stored: (a marker held, stored pulls)"
    );
    w.free_marker_writes();
    judges(&w.b, &w.catch_up, another_member());
    assert_eq!(
        (
            w.catch_up.is_set(),
            w.catch_up.gated(std::time::Instant::now()),
            w.marker_file().exists(),
            w.holds().3
        ),
        (true, true, true, true),
        "one tick with a working disk: (marked, gated, the file there, parked)"
    );
}

/// E34 leg 3: a park whose mark was made is answered by the operator's delete, and no tick marks it again.
#[tokio::test]
async fn a_delete_after_the_parks_mark_is_honoured_while_the_event_stays_parked() {
    let mut w = Late::new();
    w.first_showing().await;
    std::fs::remove_file(w.marker_file()).unwrap();
    w.catch_up.refresh();
    assert!(!w.catch_up.is_set(), "premise: the delete is read");
    let _ = dials_in(&w.holder, &w.b, &w.catch_up).await;
    assert!(w.holds().3, "premise: the second showing parked the binding");
    assert_eq!(
        (w.catch_up.is_set(), w.marker_file().exists()),
        (true, true),
        "the park is marked: (marked, the file there)"
    );
    std::fs::remove_file(w.marker_file()).unwrap();
    judges(&w.b, &w.catch_up, another_member());
    judges(&w.b, &w.catch_up, another_member());
    assert_eq!(
        (
            w.catch_up.is_set(),
            w.catch_up.gated(std::time::Instant::now()),
            w.holds().3,
            w.catch_up.replay_armed()
        ),
        (false, false, true, true),
        "the delete stands: (marked, gated, parked, the replay armed)"
    );
}

/// E37 leg 1: between a tick's reading and its settle, a page of a member no tick has noted, on a contact it opened and on
/// another thread, parks the binding and ends that member's replay. The tick must not settle on what it read before.
#[tokio::test]
async fn a_tick_does_not_settle_on_what_it_read_before_a_newcomers_page_parked() {
    let w = Newcomer::new();
    let inside = Arc::new(std::sync::Mutex::new(None));
    let (b, n, catch_up, seen) =
        (Arc::clone(&w.b), Arc::clone(&w.n), Arc::clone(&w.catch_up), Arc::clone(&inside));
    let reads = tick_parked_reads();
    crate::peers::TEST_BEFORE_SETTLE.with(|slot| {
        *slot.borrow_mut() = Some(Box::new(move || {
            assert_eq!(
                tick_parked_reads(),
                reads + 1,
                "premise: the tick has read the parked rows"
            );
            assert!(!catch_up.own_flag_raised(), "premise: the flag down");
            let before = (catch_up.replay_armed(), catch_up.owed_members(), is_parked(&b));
            std::thread::scope(|scope| {
                scope
                    // UNSUPERVISED: a test's own thread, joined inside this scope, where its panic fails the row.
                    .spawn(|| {
                        let runtime = tokio::runtime::Builder::new_current_thread()
                            .enable_all()
                            .build()
                            .unwrap();
                        runtime
                            .block_on(dials_in(&n, &b, &catch_up))
                            .expect("premise: the newcomer's contact");
                    })
                    .join()
                    .unwrap();
            });
            let after = (is_parked(&b), catch_up.replay_answered(n.node_id()));
            *seen.lock().unwrap() = Some((before, after));
        }));
    });
    judges(&w.b, &w.catch_up, w.a);
    let (before, after) = inside.lock().unwrap().take().expect("premise: the hook ran");
    assert_eq!(before, (true, Vec::new(), false), "premise: armed, nobody owes, nothing parked");
    assert_eq!(after, (true, true), "premise: in the hook the page parked and answered its member");
    assert_eq!(
        w.replay_state(),
        (true, true, true),
        "after the tick: (the replay armed, the floor file there, parked)"
    );
}

/// E37's control: the same world and tick with no page and no park settles, so nothing else holds the settle.
#[tokio::test]
async fn the_same_tick_with_no_page_settles_the_replay() {
    let w = Newcomer::new();
    assert_eq!(w.replay_state(), (true, true, false), "premise: armed, the floor file there");
    judges(&w.b, &w.catch_up, w.a);
    assert_eq!(w.replay_state(), (false, false, false), "the tick settles");
}

/// E37 leg 2: a tick has read the parked rows and found none; an apply on another thread then commits a park and is held
/// after its batch; the tick evaluates. The page is a repeated proof, so no new mark holds a rule off.
#[tokio::test]
async fn no_rule_clears_while_an_apply_has_committed_a_park_and_not_ended() {
    let mut w = Late::new();
    w.first_showing().await;
    w.catch_up.replay_finished(another_member());
    let marks = format!("{:?}", w.catch_up.marks_seen());
    // Before anything is parked, and before the hook is set: the next judgement on this thread takes it.
    a_rule_would_hold(
        &w.b,
        another_member(),
        &a_covered(another_member()),
        std::time::Instant::now(),
    );
    let (committed_tx, committed_rx) = std::sync::mpsc::channel::<()>();
    let (go_tx, go_rx) = std::sync::mpsc::channel::<()>();
    let apply = Arc::new(std::sync::Mutex::new(None));
    let held = Arc::clone(&apply);
    let (b, holder, catch_up) = (Arc::clone(&w.b), Arc::clone(&w.holder), Arc::clone(&w.catch_up));
    let inside = Arc::new(std::sync::Mutex::new(None));
    let seen = Arc::clone(&inside);
    let reads = tick_parked_reads();
    crate::peers::TEST_BEFORE_SETTLE.with(|slot| {
        *slot.borrow_mut() = Some(Box::new(move || {
            assert_eq!(
                tick_parked_reads(),
                reads + 1,
                "premise: the tick has read the parked rows"
            );
            let before = is_parked(&b);
            let (b_there, catch_up_there) = (Arc::clone(&b), Arc::clone(&catch_up));
            // UNSUPERVISED: a test's own thread, joined by the row below, where its panic fails the row.
            let thread = std::thread::spawn(move || {
                TEST_AFTER_REPLAY_BATCH.with(|slot| {
                    *slot.borrow_mut() = Some(Box::new(move || {
                        committed_tx.send(()).unwrap();
                        go_rx.recv_timeout(Duration::from_secs(30)).expect("premise: let go");
                    }));
                });
                let runtime =
                    tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
                runtime.block_on(dials_in(&holder, &b_there, &catch_up_there)).is_ok()
            });
            committed_rx
                .recv_timeout(Duration::from_secs(30))
                .expect("premise: the apply reached its hold");
            *held.lock().unwrap() = Some(thread);
            assert!(!catch_up.own_flag_raised(), "premise: parked, and the flag still down");
            *seen.lock().unwrap() = Some((before, is_parked(&b), catch_up.is_set()));
        }));
    });
    let decision = judges(&w.b, &w.catch_up, another_member());
    assert_eq!(w.catch_up.owed_members(), Vec::new(), "premise: no member owes after the tick");
    let set_while_held = w.catch_up.is_set();
    let marks_after = format!("{:?}", w.catch_up.marks_seen());
    go_tx.send(()).unwrap();
    apply.lock().unwrap().take().expect("premise: the apply ran").join().unwrap();
    let at = inside.lock().unwrap().take().expect("premise: the hook ran");
    assert_eq!(
        at,
        (false, true, true),
        "premise: (parked before the apply, parked while it is held, marked)"
    );
    assert_eq!(marks_after, marks, "premise: the page raised no mark");
    assert_eq!(
        (decision, set_while_held),
        (crate::catchup::Decision::Kept, true),
        "(the tick's decision, marked while the apply is held)"
    );
}

thread_local! {
    /// What [`run_in_the_lookups`] runs, once: the lookup hook takes a bare function.
    static IN_THE_LOOKUPS: std::cell::RefCell<Option<Box<dyn FnOnce()>>> =
        const { std::cell::RefCell::new(None) };
}

fn run_in_the_lookups(_: &Engine) {
    if let Some(run) = IN_THE_LOOKUPS.with(|slot| slot.borrow_mut().take()) {
        run();
    }
}

/// A tick of `w`'s member, kept for the next place a replay page's hook runs: what it saw before and after.
fn a_tick_during_the_page(w: &Newcomer) -> (Box<dyn FnOnce()>, TickSeen) {
    let seen: TickSeen = Arc::new(std::sync::Mutex::new(None));
    let (b, catch_up, floor, a, kept) =
        (Arc::clone(&w.b), Arc::clone(&w.catch_up), w.floor_file(), w.a, Arc::clone(&seen));
    let tick = Box::new(move || {
        let before = replay_state(&catch_up, &floor, &b);
        judges(&b, &catch_up, a);
        let after = replay_state(&catch_up, &floor, &b);
        *kept.lock().unwrap() = Some((before, after));
    });
    (tick, seen)
}

type TickSeen = Arc<std::sync::Mutex<Option<((bool, bool, bool), (bool, bool, bool))>>>;

/// E37 leg 3a: a tick while an inbound page is inside its lookups settles nothing; the page then parks with the replay
/// still armed.
#[tokio::test]
async fn a_tick_during_a_pages_lookups_settles_nothing() {
    let w = Newcomer::new();
    let (tick, seen) = a_tick_during_the_page(&w);
    IN_THE_LOOKUPS.with(|slot| *slot.borrow_mut() = Some(tick));
    TEST_BEFORE_REPLAY_LOOKUPS.with(|hook| hook.set(Some(run_in_the_lookups)));
    dials_in(&w.n, &w.b, &w.catch_up).await.expect("premise: the newcomer's contact");
    let (before, after) = seen.lock().unwrap().take().expect("premise: the tick ran");
    assert_eq!(before, (true, true, false), "premise: armed, the floor file there, nothing parked");
    assert_eq!(after, (true, true, false), "the tick settles nothing: (armed, floor, parked)");
    assert_eq!(w.replay_state(), (true, true, true), "the page then parks, the replay still armed");
}

/// E37 leg 3b: a tick that runs after the inbound arm's test of the replay and before anything of the page's apply may
/// settle; the page then applies nothing.
#[tokio::test]
async fn a_page_that_finds_the_replay_settled_applies_nothing() {
    let w = Newcomer::new();
    let (tick, seen) = a_tick_during_the_page(&w);
    TEST_BEFORE_REPLAY_APPLY.with(|slot| *slot.borrow_mut() = Some(tick));
    let acks = dials_in_noting_the_acks(&w.n, &w.b, &w.catch_up).await;
    let (before, after) = seen.lock().unwrap().take().expect("premise: the tick ran");
    assert_eq!(before, (true, true, false), "premise: past the arm's test, nothing parked");
    assert_eq!(after, (false, false, false), "premise: this tick settles");
    let held: Vec<bool> = w.lost.iter().map(|stamp| w.b.has_oplog_entry(stamp).unwrap()).collect();
    assert_eq!(
        (is_parked(&w.b), held, acks),
        (false, vec![false, false], vec![true]),
        "the page applies nothing, and is answered that the replay is done: (parked, each lost write held, the acks)"
    );
}

/// E42: a tick whose read of the parked rows fails neither lowers the flag nor settles. Read as "nothing parked", it would
/// remove the replay's floor file with the binding still parked.
#[tokio::test]
async fn a_tick_that_cannot_read_the_parked_rows_does_not_settle() {
    let w = Newcomer::new();
    dials_in(&w.n, &w.b, &w.catch_up).await.expect("premise: the newcomer's contact");
    assert_eq!(
        (w.replay_state(), w.catch_up.owed_members(), w.catch_up.gated(std::time::Instant::now())),
        ((true, true, true), Vec::new(), true),
        "premise: ((armed, floor, parked), who owes, gated)"
    );
    assert!(w.catch_up.behind.nothing_kept(), "premise: nothing is kept");
    w.b.fail_next_for_test(kimmy_storage::FailPoint::ParkedStampsRead, 1);
    judges(&w.b, &w.catch_up, w.a);
    assert_eq!(
        (w.replay_state(), w.catch_up.gated(std::time::Instant::now())),
        ((true, true, true), true),
        "the tick neither settles nor opens the gate: ((armed, floor, parked), gated)"
    );
    // The fault was armed for one read: if the tick's read had not taken it, this one would.
    assert!(w.b.own_parked_events().is_ok(), "premise: the tick's read took the fault");
}

// -- the rows of a parked event nobody present has read behind -------------------------------------------------------

/// What the one warning of an episode says of an event no member that was asked has read through.
const NOBODY_READ_THROUGH: &str =
    "no member that has answered the replay vouches now for having read behind it";

impl Probe {
    /// One tick that listed and reached `of` alone, with the vectors it holds now.
    fn ticks_reaching(&self, of: &Engine) -> crate::catchup::Decision {
        let reached = [crate::catchup::Reached {
            node: of.node_id(),
            servable: of.figure_vector().unwrap(),
            witnessed: of.witnessed_figure().unwrap(),
            facts: None,
        }];
        judges_reaching(&self.b, &self.catch_up, of.node_id(), &reached)
    }

    /// E4's world: H dialled once and is gone, and S, which refuses the replay, has been given up on
    /// under the planned-pull hold after two waits (no state pull from S started).
    async fn with_the_holder_gone_and_s_given_up_on() -> Probe {
        let mut p = Probe::new(Fed::PagesThenAWindow, Duration::from_millis(1500));
        p.stalls.whole_pull_gate_mut().set_hold_planned_pulls_for_test(true);
        p.the_holder_dials_and_the_binding_is_parked().await;
        p.dials_s().await;
        tokio::time::sleep(Duration::from_millis(1800)).await;
        p.dials_s().await;
        assert!(
            !p.catch_up.replay_answered(p.s.node_id())
                && p.b.snapshots_to_resume().unwrap().is_empty(),
            "premise: after one wait under the hold, S still owes and no state pull started"
        );
        let given_up = p.stalls.tick_third_door_g(
            &p.catch_up,
            std::time::Instant::now() + Duration::from_millis(1800),
        );
        assert_eq!(
            given_up,
            vec![p.s.node_id()],
            "premise: fallback gave up on S after second wait"
        );
        assert!(p.catch_up.replay_answered(p.s.node_id()), "premise: S has been given up on");
        assert!(
            p.b.snapshots_to_resume().unwrap().is_empty(),
            "premise: no state pull from S started"
        );
        p
    }
}

/// E4: with the holder gone, the binding stays parked and the replay armed with its floor file, and one warning says that only
/// a whole-database pull can end it.
#[tokio::test]
async fn with_the_holder_gone_the_event_stays_parked_and_one_warning_says_so() {
    let seen = Seen::default();
    let lines = Arc::clone(&seen.0);
    let _not_alone = a_second_dispatcher();
    let _recording = tracing::subscriber::set_default(seen);
    let mut p = Probe::with_the_holder_gone_and_s_given_up_on().await;
    for _ in 0..3 {
        p.ticks_reaching(&p.s);
        p.dials_s().await;
    }
    p.ticks_reaching(&p.s);
    // H read through it, on the contact it opened, and never answered: it is not one of those named.
    let (s, h) = (p.s.node_id().to_string(), p.holder.node_id().to_string());
    let said = lines
        .lock()
        .unwrap()
        .iter()
        .filter(|(level, message)| {
            *level == tracing::Level::WARN
                && message.contains(NOBODY_READ_THROUGH)
                && message.contains(&s)
                && !message.contains(&h)
        })
        .count();
    assert_eq!(
        (p.state(), (p.catch_up.replay_armed(), p.floor_file.exists()), said),
        ((true, false, false, true, false), (true, true), 1),
        "((parked, bound, row held, S answered, H answered), (armed, the floor file there), warnings)"
    );
}

/// E4's second leg, in E13's world: the holder's page parked the binding as its last entry, which answered the holder, and
/// it has read through it. While that stands the holder can release it at the next dial, and no warning is said. Once the
/// holder refuses, and so takes back what it vouched for, the warning is said.
#[tokio::test]
async fn no_warning_says_nobody_read_through_while_a_member_that_answered_still_has() {
    let seen = Seen::default();
    let lines = Arc::clone(&seen.0);
    let _not_alone = a_second_dispatcher();
    let _recording = tracing::subscriber::set_default(seen);
    let w = Newcomer::new();
    dials_in(&w.n, &w.b, &w.catch_up).await.expect("premise: the newcomer's contact");
    assert_eq!(
        (
            is_parked(&w.b),
            w.catch_up.replay_answered(w.n.node_id()),
            w.catch_up.behind.vouches(w.n.node_id(), &w.lost[1])
        ),
        (true, true, true),
        "premise: (parked, the holder answered, and it vouches at the binding)"
    );
    let said = || {
        lines
            .lock()
            .unwrap()
            .iter()
            .filter(|(level, message)| {
                *level == tracing::Level::WARN && message.contains(NOBODY_READ_THROUGH)
            })
            .count()
    };
    judges(&w.b, &w.catch_up, w.a);
    assert_eq!(w.catch_up.owed_members(), Vec::new(), "premise: no peer owes");
    let while_it_vouches = said();
    // The holder refuses: what it read is taken back. This is also the control that the tick above could have said it.
    w.catch_up.replay_beyond_horizon(w.n.node_id(), std::time::Instant::now());
    judges(&w.b, &w.catch_up, w.a);
    assert_eq!(
        (while_it_vouches, said(), w.catch_up.replay_armed(), is_parked(&w.b)),
        (0, 1, true, true),
        "(warnings while the holder vouches, warnings after it refused, the replay armed, parked)"
    );
}

/// E4's third leg: retention has moved past the parked write since the replay was armed. The warning says that no
/// replay can read from below it, and the floor it prints is the one it judged, which is not below the write.
#[tokio::test]
async fn once_retention_has_passed_the_event_the_warning_says_so_with_the_floor_it_judged() {
    let seen = Seen::default();
    let lines = Arc::clone(&seen.0);
    let _not_alone = a_second_dispatcher();
    let _recording = tracing::subscriber::set_default(seen);
    let mut w = Newcomer::new();
    let binding = w.lost[1];
    // Armed to keep the oplog a day: a replay can read the binding as the page parks it. The judgement then reads the
    // retention two days ahead of the clock, past the binding by a day.
    let (retention, two_days_ms) = (Duration::from_secs(86_400), 2 * 86_400_000);
    let floor = w.b.own_position_at_open();
    w.catch_up = CatchUp::open(w.marker_dir.path(), Duration::from_secs(120));
    w.catch_up.arm_replay(floor, Some(retention)).unwrap();
    w.catch_up.replay_finished(w.a);
    dials_in(&w.n, &w.b, &w.catch_up).await.expect("premise: the newcomer's contact");
    assert!(
        is_parked(&w.b) && w.catch_up.replay_floor() < binding.hlc,
        "premise: parked, and the floor stored at the arm is below the binding"
    );
    // The holder refuses from here on, so no member that answered vouches.
    w.catch_up.replay_beyond_horizon(w.n.node_id(), std::time::Instant::now());
    assert!(
        kimmy_storage::physical_now_ms() + two_days_ms
            - u64::try_from(retention.as_millis()).unwrap()
            > binding.hlc.wall_ms,
        "premise: read two days ahead, the retention has passed the binding"
    );
    crate::catchup::TEST_RETENTION_CLOCK_AHEAD_MS.with(|ahead| ahead.set(two_days_ms));
    judges(&w.b, &w.catch_up, w.a);
    crate::catchup::TEST_RETENTION_CLOCK_AHEAD_MS.with(|ahead| ahead.set(0));
    let said: Vec<String> = lines
        .lock()
        .unwrap()
        .iter()
        .filter(|(level, message)| {
            *level == tracing::Level::WARN && message.contains(NOBODY_READ_THROUGH)
        })
        .map(|(_, message)| message.clone())
        .collect();
    assert_eq!(said.len(), 1, "premise: the warning is said once");
    let printed: u64 = said[0]
        .split("the replay's floor Hlc(")
        .nth(1)
        .and_then(|rest| rest.split('.').next())
        .and_then(|wall| wall.parse().ok())
        .expect("the warning prints the floor");
    assert_eq!(
        (
            said[0].contains("no replay can read from below it any more"),
            printed >= binding.hlc.wall_ms
        ),
        (true, true),
        "(it says no replay can read from below the write, the floor printed is not below it): {}",
        said[0]
    );
}

/// E16: while its own event is parked the member stays marked and gated past the wait, whether or not a peer that counts was
/// reached; once a holder releases the event, the next tick clears it.
#[tokio::test]
async fn a_member_with_its_own_event_parked_stays_gated_until_it_is_released() {
    let mut p = Probe::with_the_holder_gone_and_s_given_up_on().await;
    assert_eq!(p.catch_up.owed_members(), Vec::new(), "premise: no peer owes");
    // The wait counts from the first sync tick, which the loop notes and a judgement does not.
    let begun = std::time::Instant::now();
    p.catch_up.first_tick(begun);
    let past = begun + Duration::from_millis(1500) + Duration::from_secs(1);
    let free_dir = tempfile::tempdir().unwrap();
    let free = CatchUp::open(free_dir.path(), Duration::from_millis(1500));
    free.mark(crate::facts::CatchUpReason::Restored).unwrap();
    free.first_tick(begun);
    assert!(
        !free.unknown(begun) && free.unknown(past),
        "premise: past this wait, with nobody reached, a marked member that nothing holds serves as unknown"
    );
    let reaching_s = [crate::catchup::Reached {
        node: p.s.node_id(),
        servable: p.s.figure_vector().unwrap(),
        witnessed: p.s.witnessed_figure().unwrap(),
        facts: None,
    }];
    a_rule_would_hold(&p.b, p.s.node_id(), &reaching_s, begun);
    judges_at(&p.b, &p.catch_up, p.s.node_id(), &reaching_s, begun);
    let with_a_peer = (p.catch_up.is_set(), p.catch_up.gated(begun));
    judges_at(&p.b, &p.catch_up, p.s.node_id(), &[], past);
    let past_the_wait = (p.catch_up.is_set(), p.catch_up.gated(past));
    assert_eq!(
        (with_a_peer, past_the_wait),
        ((true, true), (true, true)),
        "(marked, gated): (with a counting peer reached, past the wait with none)"
    );
    contact(&p.b, &p.holder, Some(&p.catch_up), &mut p.stalls, REQUEST_TIMEOUT).await;
    assert!(!p.parked(), "premise: the holder releases the binding");
    let reaching_h = [crate::catchup::Reached {
        node: p.holder.node_id(),
        servable: p.holder.figure_vector().unwrap(),
        witnessed: p.holder.witnessed_figure().unwrap(),
        facts: None,
    }];
    let later = past + Duration::from_secs(1);
    judges_at(&p.b, &p.catch_up, p.holder.node_id(), &reaching_h, later);
    assert_eq!(
        (p.catch_up.is_set(), p.catch_up.gated(later)),
        (false, false),
        "after the release: (marked, gated)"
    );
}

/// E16's override leg: the operator deletes the marker while the event is parked, and the holder shows the same lost writes
/// again, making no new park. The delete stands.
#[tokio::test]
async fn a_delete_is_not_undone_by_lost_writes_a_peer_has_already_shown() {
    let p = Probe::new(Fed::PagesThenAWindow, Duration::from_secs(120));
    p.the_holder_dials_and_the_binding_is_parked().await;
    std::fs::remove_file(&p.marker_file).unwrap();
    judges(&p.b, &p.catch_up, another_member());
    assert!(
        !p.catch_up.is_set(),
        "the operator's delete stands through the tick that reads it: that tick marks nothing"
    );
    assert_eq!(p.b.snapshots_to_resume().unwrap().len(), 0, "premise: no whole pull is stored");
    let stalled = stalled_here();
    dials_in(&p.holder, &p.b, &p.catch_up).await.expect("premise: H's contact succeeds");
    assert!(stalled_here() > stalled, "premise: the holder's page was served again and stalled");
    assert!(
        p.parked() && !p.b.has_oplog_entry(&p.row).unwrap(),
        "premise: no new park, and the row the page re-shows is still lost"
    );
    assert_eq!(
        (p.catch_up.is_set(), p.catch_up.gated(std::time::Instant::now())),
        (false, false),
        "the delete stands: (marked, gated)"
    );
}

/// E5: E1 with S refusing for what its retention removed, in place of a state-held row.
#[tokio::test]
async fn a_peer_past_its_retention_releases_no_parked_event_of_the_members_own() {
    let mut p = Probe::new(Fed::EntriesThenCollected, Duration::from_secs(120));
    p.the_holder_dials_and_the_binding_is_parked().await;
    let (_, passes) = p.dials_s().await;
    // A second refusal said now reads as one more only where one was recorded before.
    assert_eq!(
        p.catch_up.replay_beyond_horizon(p.s.node_id(), std::time::Instant::now()),
        crate::catchup::Horizon::Again,
        "premise: S refused the replay for what its retention removed"
    );
    assert_eq!(
        (passes, p.state()),
        (1, (true, false, false, false, false)),
        "(passes, (parked, bound, row held, S answered, H answered))"
    );
}

/// E6: E4, then a restart, then H. The floor file is still there at the start, and one contact with H releases the binding and
/// brings the row.
#[tokio::test]
async fn a_restart_with_the_event_parked_keeps_the_replay_and_the_holder_heals_it() {
    let mut p = Probe::with_the_holder_gone_and_s_given_up_on().await;
    p.ticks_reaching(&p.s);
    p.dials_s().await;
    p.ticks_reaching(&p.s);
    assert_eq!(p.catch_up.owed_members(), Vec::new(), "premise: no peer owes");
    let floor_at_the_start = p.floor_file.exists();
    // A restart: the store is opened again, so this member's own position at the open stands above all it lost, and only
    // the floor file keeps the replay below it.
    let b_path = p._dirs[0].path().join("kimmy.redb");
    let b = p.b;
    p.b = with_its_file(b, &b_path, || {});
    assert!(
        p.b.own_position_at_open() > p.row.hlc,
        "premise: reopened, this member's position stands above all it lost"
    );
    let marker_dir = p.marker_file.parent().unwrap().to_path_buf();
    p.catch_up = CatchUp::open(&marker_dir, Duration::from_millis(1500));
    p.catch_up.arm_replay(p.b.own_position_at_open(), None).unwrap();
    contact(&p.b, &p.holder, Some(&p.catch_up), &mut p.stalls, REQUEST_TIMEOUT).await;
    assert_eq!(
        (floor_at_the_start, p.state()),
        (true, (false, true, true, false, true)),
        "(the floor file there at the start, after H: (parked, bound, row held, S answered, H answered))"
    );
}

impl Probe {
    /// Which of B's lost writes it holds a mark of, among those its witnessed vector covers.
    fn covered_marks(&self, of: &[Stamp]) -> Vec<bool> {
        covered_marks(&self.b, of)
    }

    /// Hold H's entry stamped `stamp` as state on B, in `collection`: in the oplog with a mark, and not in position.
    fn b_holds_by_hand(&self, stamp: Stamp, collection: &str) {
        let entry = whole_oplog(&self.holder)
            .into_iter()
            .find(|entry| entry.stamp == stamp)
            .expect("premise: H holds the entry");
        let into = self.b.get_collection("shop", collection).unwrap();
        self.b.apply_held_for_test(&into, &entry).unwrap();
    }
}

/// E9: held marks of B's own below and above the parked stamp. A peer that has not read behind the binding is asked only for
/// what stands below it; the holder, which has, is asked for all of it.
#[tokio::test]
async fn an_unvouched_peer_is_asked_only_for_the_marks_below_the_parked_event() {
    let mut p = Probe::new(Fed::EntriesThenCollected, Duration::from_secs(120));
    let lower = p.lower.expect("premise: this world has the lower write");
    // Held before the holder's page, which leaves a write it already holds as it is.
    p.b_holds_by_hand(lower, "items");
    p.the_holder_dials_and_the_binding_is_parked().await;
    p.b_holds_by_hand(p.row, STAGE);
    let marks = [lower, p.binding, p.row];
    assert_eq!(p.covered_marks(&marks), vec![true, true, true], "premise: (below, parked, above)");
    let asks = contact_noting_the_asks(&p.b, &p.s, &p.catch_up, &mut p.stalls).await;
    let spans_end_at: Vec<Hlc> = asks
        .marked
        .iter()
        .filter(|span| span.origin == lower.origin())
        .map(|span| span.through)
        .collect();
    assert_eq!(
        (spans_end_at, p.covered_marks(&marks), p.parked()),
        (vec![lower.hlc], vec![false, true, true], true),
        "after the peer that refuses: (where the spans asked of it end, marks (below, parked, above), parked)"
    );
    contact(&p.b, &p.holder, Some(&p.catch_up), &mut p.stalls, REQUEST_TIMEOUT).await;
    assert_eq!(
        (p.covered_marks(&marks), p.parked()),
        (vec![false, false, false], false),
        "after the holder: (marks (below, parked, above), parked)"
    );
}

/// E13: the holder's page, served on a contact it opened, parks the binding as its last entry and so answers the holder. The
/// round that dials it then asks no replay, and what that page read is what lets its pull release the binding.
#[tokio::test]
async fn what_a_page_a_peer_served_read_through_lets_its_pull_release() {
    let w = Newcomer::new();
    dials_in(&w.n, &w.b, &w.catch_up).await.expect("premise: the newcomer's contact");
    assert_eq!(
        (is_parked(&w.b), w.catch_up.replay_answered(w.n.node_id())),
        (true, true),
        "premise: (parked, the holder answered by its own contact)"
    );
    contact(&w.b, &w.n, Some(&w.catch_up), &mut PeerStalls::new(), REQUEST_TIMEOUT).await;
    assert_eq!(
        (is_parked(&w.b), serves(&w.b, STAGE)),
        (false, true),
        "after the round to the holder: (parked, bound)"
    );
}

/// E17's third leg: the marker is cleared, not by the operator's file, between the mark a page's proof makes and the batch
/// that parks. The park marks, with no tick in between.
#[tokio::test]
async fn a_batch_that_makes_a_park_marks_the_member() {
    let w = Newcomer::new();
    let seen = Arc::new(std::sync::Mutex::new(None));
    let (b, catch_up, kept) = (Arc::clone(&w.b), Arc::clone(&w.catch_up), Arc::clone(&seen));
    TEST_BEFORE_REPLAY_BATCH.with(|slot| {
        *slot.borrow_mut() = Some(Box::new(move || {
            let before = (catch_up.is_set(), is_parked(&b));
            catch_up.clear("the row: between the proof's mark and the park");
            *kept.lock().unwrap() = Some((before, catch_up.is_set()));
        }));
    });
    dials_in(&w.n, &w.b, &w.catch_up).await.expect("premise: the newcomer's contact");
    let at = seen.lock().unwrap().take().expect("premise: the hook ran");
    assert_eq!(at, ((true, false), false), "premise: marked by the proof, nothing parked; cleared");
    assert_eq!(
        (w.catch_up.is_set(), w.catch_up.gated(std::time::Instant::now()), is_parked(&w.b)),
        (true, true, true),
        "after the page, no tick run: (marked, gated, parked)"
    );
}

/// Which of `of` `member` holds a mark of, among those its witnessed vector covers.
fn covered_marks(member: &Engine, of: &[Stamp]) -> Vec<bool> {
    let witnessed = member.witnessed_vector().unwrap();
    let spans = member.held_marks_covered_by(&witnessed).unwrap();
    of.iter()
        .map(|stamp| {
            spans
                .iter()
                .any(|(span, marks)| span.origin == stamp.origin() && marks.contains(&stamp.hlc))
        })
        .collect()
}

// -- what is released as ever: the guards ----------------------------------------------------------------------------

/// E12: a mark of the member's own below the parked event is asked for and released as any mark is, by a peer that has not
/// read behind the event.
#[tokio::test]
async fn a_mark_of_the_members_own_below_the_parked_event_is_released_as_ever() {
    let mut p = Probe::new(Fed::EntriesThenCollected, Duration::from_secs(120));
    let lower = p.lower.expect("premise: this world has the lower write");
    p.b_holds_by_hand(lower, "items");
    p.the_holder_dials_and_the_binding_is_parked().await;
    assert_eq!(p.covered_marks(&[lower]), vec![true], "premise: held, below the parked binding");
    p.dials_s().await;
    assert_eq!(p.covered_marks(&[lower]), vec![false], "released");
}

/// E11: a parked event of another member's origin, marked, is released by any peer's span.
#[tokio::test]
async fn a_parked_event_of_another_member_is_released_by_any_peers_span() {
    let w_dir = tempfile::tempdir().unwrap();
    let w = Engine::open(&w_dir.path().join("kimmy.redb")).unwrap();
    w.create_collection("shop", "orders").unwrap();
    w.create_collection("shop", "items").unwrap();
    a_stage(&w, STAGE);
    let b_dir = tempfile::tempdir().unwrap();
    let b = Engine::open(&b_dir.path().join("kimmy.redb")).unwrap();
    take_in_position(&b, &whole_oplog(&w));
    let before = whole_oplog(&w).len();
    bind(&w, STAGE);
    put(&w, "items", 9);
    let new: Vec<OplogEntry> = whole_oplog(&w).into_iter().skip(before).collect();
    assert_eq!(
        new.iter().map(|entry| entry.kind).collect::<Vec<_>>(),
        vec![OpKind::BindCollection, OpKind::Insert],
        "premise: the binding, then the later write"
    );
    let binding = new[0].stamp;
    b.apply_batch(&new[..1]).unwrap();
    // A window that lacks the binding carries the later write: B's vector for W then covers the parked event's mark.
    take_in_position(&b, &new[1..]);
    assert_eq!(
        (is_parked(&b), covered_marks(&b, &[binding])),
        (true, vec![true]),
        "premise: (parked, its mark covered)"
    );
    let marker_dir = tempfile::tempdir().unwrap();
    let catch_up = CatchUp::open(marker_dir.path(), Duration::from_secs(120));
    catch_up.arm_replay(b.own_position_at_open(), None).unwrap();
    contact(&b, &w, Some(&catch_up), &mut PeerStalls::new(), REQUEST_TIMEOUT).await;
    assert_eq!((is_parked(&b), serves(&b, STAGE)), (false, true), "after: (parked, bound)");
}

/// `member` takes the whole state of `from` by pages, as a join does.
fn takes_the_whole_state(member: &Engine, from: &Engine) {
    let mut progress = kimmy_storage::SnapshotProgress::whole_database();
    let mut pages_applied = 0;
    while !progress.is_complete() {
        let page = from.snapshot_page(progress.after().cloned(), progress.scope()).unwrap();
        // 12 = 4 x 3, the most measured
        let applied = kimmy_storage::test_pull::counted(
            &mut pages_applied,
            12,
            member.apply_snapshot_page(from.node_id(), &mut progress, &page).unwrap(),
        );
        assert_eq!(applied.purge_pending, None, "premise: the join waits on nothing: {applied:?}");
    }
}

/// E14: a whole pull from a sender that holds what followed the binding puts the binding in effect with it.
#[tokio::test]
async fn a_whole_pull_from_a_sender_that_holds_what_followed_releases_both() {
    let w = Newcomer::build(true, true);
    dials_in(&w.n, &w.b, &w.catch_up).await.expect("premise: the newcomer's contact");
    assert!(is_parked(&w.b) && !holds(&w.b, STAGE, 4), "premise: parked, the row not here");
    takes_the_whole_state(&w.b, &w.n);
    assert_eq!(
        (is_parked(&w.b), serves(&w.b, STAGE), holds(&w.b, STAGE, 4), w.b.held_marks().unwrap()),
        (false, true, true, 0),
        "(parked, bound, row held, held marks)"
    );
}

/// E15, the limit, pinned: a whole pull from a sender that holds the binding and not what followed puts the binding in effect
/// without it; a holder that still owes then brings it in one contact.
#[tokio::test]
async fn a_whole_pull_from_a_sender_without_what_followed_leaves_it_to_a_holder_that_owes() {
    let w = Newcomer::build(true, true);
    let row = *w.lost.last().expect("premise: the row is the last of what B lost");
    let sender_dir = tempfile::tempdir().unwrap();
    let sender = Engine::open(&sender_dir.path().join("kimmy.redb")).unwrap();
    let without_the_row: Vec<OplogEntry> =
        whole_oplog(&w.n).into_iter().filter(|entry| entry.stamp != row).collect();
    take_in_position(&sender, &without_the_row);
    dials_in(&w.n, &w.b, &w.catch_up).await.expect("premise: the newcomer's contact");
    assert!(
        is_parked(&w.b) && !w.catch_up.replay_answered(w.n.node_id()),
        "premise: parked, and the holder still owes"
    );
    takes_the_whole_state(&w.b, &sender);
    assert_eq!(
        (
            is_parked(&w.b),
            serves(&w.b, STAGE),
            holds(&w.b, STAGE, 4),
            w.b.own_parked_events().unwrap().is_empty()
        ),
        (false, true, false, true),
        "after the pull: (parked, bound, row held, nothing of its own still recorded as parked)"
    );
    contact(&w.b, &w.n, Some(&w.catch_up), &mut PeerStalls::new(), REQUEST_TIMEOUT).await;
    assert!(holds(&w.b, STAGE, 4), "one contact with the holder brings the row");
}

/// E18: a member that has written nothing since its loss has its own position below the parked event: an ordinary pull from
/// a holder its replay never reached walks from below it, releases it and brings what followed.
#[tokio::test]
async fn a_window_from_below_releases_the_parked_event_and_brings_what_followed() {
    let w = Newcomer::build(true, false);
    let binding = w.lost[1];
    let other_dir = tempfile::tempdir().unwrap();
    let other = Engine::open(&other_dir.path().join("kimmy.redb")).unwrap();
    take_in_position(&other, &whole_oplog(&w.n));
    dials_in(&w.n, &w.b, &w.catch_up).await.expect("premise: the newcomer's contact");
    assert!(
        is_parked(&w.b) && w.b.witnessed_vector().unwrap().get(binding.origin()) < binding.hlc,
        "premise: parked, and what the member's pull says it holds of its own is below it"
    );
    // Without the replay: the ordinary pull alone.
    contact(&w.b, &other, None, &mut PeerStalls::new(), REQUEST_TIMEOUT).await;
    assert_eq!(
        (is_parked(&w.b), serves(&w.b, STAGE), holds(&w.b, STAGE, 4)),
        (false, true, true),
        "(parked, bound, row held)"
    );
}

// -- the guard's pass, the periodic line, and the page kept ----------------------------------------------------------

/// E17's alone leg: a guard that passes alone clears no marker while an event of the member's own is parked. The product all
/// but never makes this world (a guard runs only on an epoch that has met nobody): the row holds the rule, and is no
/// evidence that the state is reached.
#[tokio::test]
async fn a_guard_that_passes_alone_does_not_clear_a_member_with_its_own_event_parked() {
    let w = Newcomer::new();
    dials_in(&w.n, &w.b, &w.catch_up).await.expect("premise: the newcomer's contact");
    assert_eq!((is_parked(&w.b), w.catch_up.is_set()), (true, true), "premise: parked, marked");
    w.catch_up
        .at_guard_pass(
            &w.b,
            &crate::guard_rounds::AtPass { names: Default::default(), alone: true },
        )
        .expect("the pass records");
    assert!(w.catch_up.is_set(), "the marker is held");
}

/// What the periodic line of a member held by its own parked event says.
const HOLDS_A_WRITE_OF_ITS_OWN: &str = "holds a write of its own that is not in effect";

/// How many of `lines` say [`HOLDS_A_WRITE_OF_ITS_OWN`] and name the file whose deletion overrides it.
fn periodic_lines(lines: &std::sync::Mutex<Vec<(tracing::Level, String)>>) -> usize {
    lines
        .lock()
        .unwrap()
        .iter()
        .filter(|(_, message)| {
            message.contains(HOLDS_A_WRITE_OF_ITS_OWN) && message.contains(crate::catchup::FILE)
        })
        .count()
}

/// E24: while the event is parked, a line every `WARN_EVERY` says what holds the member and what overrides it.
#[tokio::test]
async fn a_member_held_by_its_own_parked_event_says_so_periodically() {
    let seen = Seen::default();
    let lines = Arc::clone(&seen.0);
    let _not_alone = a_second_dispatcher();
    let _recording = tracing::subscriber::set_default(seen);
    let p = Probe::with_the_holder_gone_and_s_given_up_on().await;
    // S, and a member that has not answered, which these ticks then hold as owing.
    let owing = another_member();
    assert!(!p.catch_up.replay_answered(owing), "premise: it has not answered");
    let [bare] = a_covered(owing);
    let reached = [
        crate::catchup::Reached {
            node: p.s.node_id(),
            servable: p.s.figure_vector().unwrap(),
            witnessed: p.s.witnessed_figure().unwrap(),
            facts: None,
        },
        bare,
    ];
    let (every, first) = (crate::catchup::WARN_EVERY, std::time::Instant::now());
    for after in [Duration::ZERO, every / 2, every + Duration::from_secs(1)] {
        judges_at(&p.b, &p.catch_up, p.s.node_id(), &reached, first + after);
    }
    let (event, owing) = (format!("{:?}", p.binding), owing.to_string());
    let naming_them = lines
        .lock()
        .unwrap()
        .iter()
        .filter(|(_, message)| {
            message.contains(HOLDS_A_WRITE_OF_ITS_OWN)
                && message.contains(&event)
                && message.contains(&owing)
        })
        .count();
    assert_eq!(
        (periodic_lines(&lines), naming_them),
        (2, 2),
        "once at once, and once a period later: (lines naming the override, lines naming the event and who owes)"
    );
}

/// E38: the same line with nobody reached at all, where a judgement returns before anything else it would say.
#[tokio::test]
async fn the_periodic_line_is_said_where_a_judgement_returns_for_want_of_anybody_reached() {
    let seen = Seen::default();
    let lines = Arc::clone(&seen.0);
    let _not_alone = a_second_dispatcher();
    let _recording = tracing::subscriber::set_default(seen);
    let p = Probe::with_the_holder_gone_and_s_given_up_on().await;
    let left = || crate::catchup::TEST_LEFT_WITH_NOBODY.with(std::cell::Cell::get);
    let before = left();
    let (every, first) = (crate::catchup::WARN_EVERY, std::time::Instant::now());
    for after in [Duration::ZERO, every + Duration::from_secs(1)] {
        assert!(
            p.catch_up.replay_armed() && p.catch_up.reached_within(first + after).is_empty(),
            "premise: the replay armed and nobody reached within the wait, with nobody in the tick"
        );
        judges_at(&p.b, &p.catch_up, p.s.node_id(), &[], first + after);
    }
    assert_eq!(
        (periodic_lines(&lines), left() - before),
        (2, 2),
        "(periodic lines, judgements that returned for want of anybody reached)"
    );
}

impl Newcomer {
    /// E26's world to the release: the holder's served page parks the binding and stops behind it, and then a whole pull from
    /// a member that holds the binding and not the row releases it. The holder is never asked again.
    ///
    /// The pull is applied page by page through storage, not brought on by a refused ordinary pull.
    async fn released_by_a_sender_without_the_row() -> (Newcomer, Engine, tempfile::TempDir) {
        let w = Newcomer::build(true, true);
        let row = *w.lost.last().expect("premise: the row is the last of what B lost");
        let dir = tempfile::tempdir().unwrap();
        let sender = Engine::open(&dir.path().join("kimmy.redb")).unwrap();
        let without_the_row: Vec<OplogEntry> =
            whole_oplog(&w.n).into_iter().filter(|entry| entry.stamp != row).collect();
        take_in_position(&sender, &without_the_row);
        dials_in(&w.n, &w.b, &w.catch_up).await.expect("premise: the newcomer's contact");
        assert!(
            is_parked(&w.b) && !w.catch_up.replay_answered(w.n.node_id()),
            "premise: parked, and the page stopped behind it"
        );
        takes_the_whole_state(&w.b, &sender);
        assert!(
            !is_parked(&w.b) && !holds(&w.b, STAGE, 4) && !sender.has_oplog_entry(&row).unwrap(),
            "premise: released, the row not here, and the sender does not hold it"
        );
        (w, sender, dir)
    }
}

/// E26: the page that stopped behind the binding came on a contact the holder opened and is the only one that carries the
/// row. Once another member's grant releases the binding, what was behind it is applied.
#[tokio::test]
async fn what_stood_behind_the_event_in_a_page_is_applied_once_another_member_releases_it() {
    let (w, sender, _dir) = Newcomer::released_by_a_sender_without_the_row().await;
    let binding = w.lost[1];
    assert!(
        sender.version_vector().unwrap().get(binding.origin()) >= binding.hlc,
        "premise: the sender's grant covers the binding"
    );
    // The holder refuses a replay of this member's from here on too: retention takes what one would ask from. So nothing
    // of what its page carried can be had of it that way.
    put(&w.n, "items", 900);
    collect_all_but_the_newest(&w.n);
    assert!(
        w.n.oplog_collected().unwrap().get(binding.origin()) > w.b.own_position_at_open(),
        "premise: the holder's retention took entries of this member's above the replay's floor"
    );
    let mut stalls = PeerStalls::new();
    stalls.whole_pull_gate_mut().set_hold_planned_pulls_for_test(true);
    contact(&w.b, &sender, Some(&w.catch_up), &mut stalls, REQUEST_TIMEOUT).await;
    assert!(
        w.b.snapshots_to_resume().unwrap().is_empty(),
        "premise: no state pull started from the refusing holder"
    );
    assert!(holds(&w.b, STAGE, 4), "the row is held");
}

/// The count of kept applies that came to `result`, both ways.
fn kept_failures(result: ReplayResult) -> u64 {
    replay_counters().get(true, result) + replay_counters().get(false, result)
}

/// E35: what was kept fails to apply, twice: neither round with the peer fails, the second brings what the peer holds, and a
/// later round applies what was kept. (Its counts are asserted at the fix, which adds them.)
#[tokio::test]
async fn a_failed_apply_of_what_was_kept_fails_no_round_and_is_made_again() {
    let seen = Seen::default();
    let lines = Arc::clone(&seen.0);
    let _not_alone = a_second_dispatcher();
    let _recording = tracing::subscriber::set_default(seen);
    let (w, sender, _dir) = Newcomer::released_by_a_sender_without_the_row().await;
    assert!(
        everything_of(&sender)
            .iter()
            .filter(|entry| entry.stamp.node == w.b.node_id())
            .all(|entry| w.b.has_oplog_entry(&entry.stamp).unwrap()),
        "premise: a replay asked of the sender serves nothing the member lacks, so only a kept apply takes a fault"
    );
    // More failures than any number of tries two rounds can make: how often a fix tries is not the row's.
    const ARMED: usize = 100;
    w.b.fail_next_for_test(kimmy_storage::FailPoint::BatchApply, ARMED);
    // The counters are the process's: no other row of this binary fails a kept apply on this member's own storage.
    let failed_here = kept_failures(ReplayResult::KeptFailedLocal);
    let mut stalls = PeerStalls::new();
    contact(&w.b, &sender, Some(&w.catch_up), &mut stalls, REQUEST_TIMEOUT).await;
    put(&sender, "items", 901);
    contact(&w.b, &sender, Some(&w.catch_up), &mut stalls, REQUEST_TIMEOUT).await;
    let (second_brought_it, held_while_failing) =
        (holds(&w.b, "items", 901), holds(&w.b, STAGE, 4));
    let reached = [crate::catchup::Reached {
        node: sender.node_id(),
        servable: sender.figure_vector().unwrap(),
        witnessed: sender.witnessed_figure().unwrap(),
        facts: None,
    }];
    judges_at(&w.b, &w.catch_up, sender.node_id(), &reached, std::time::Instant::now());
    let named = lines
        .lock()
        .unwrap()
        .iter()
        .filter(|(_, message)| {
            message.contains(HOLDS_A_WRITE_OF_ITS_OWN)
                && message.contains(kimmy_storage::ARMED_FAULT)
                && message.contains("class: local")
        })
        .count();
    // Disarm what is left: each failing apply takes one armed fault, and an empty batch applies nothing. Only faults this
    // row armed may be taken here.
    let mut left_armed = 0;
    while let Err(e) = w.b.apply_batch(&[]) {
        assert!(
            e.to_string().contains(kimmy_storage::ARMED_FAULT),
            "premise: an empty batch fails only on a fault the row armed: {e}"
        );
        left_armed += 1;
        assert!(left_armed <= ARMED, "premise: no more faults than the row armed");
    }
    assert!(w.b.apply_batch(&[]).is_ok(), "premise: no fault is left armed");
    contact(&w.b, &sender, Some(&w.catch_up), &mut stalls, REQUEST_TIMEOUT).await;
    assert_eq!(
        (second_brought_it, held_while_failing, named, holds(&w.b, STAGE, 4)),
        (true, false, 1, true),
        "(the second round brought the peer's write, the row held while the apply fails, the periodic line names the error \
         and its class, the row held once it can be applied)"
    );
    assert!(
        left_armed <= ARMED - 2,
        "premise: what was kept was tried, and failed, at both rounds"
    );
    assert!(
        kept_failures(ReplayResult::KeptFailedLocal) > failed_here,
        "the counter of what is kept failing on this member has risen"
    );
}

// -- what a peer has read behind the event, and what it takes back ---------------------------------------------------

/// E8: a page that starts above the parked event reads nothing behind it. B parks the binding from one holder, and asks
/// another with its place already at the binding: that page stops behind the park without having read from below it.
#[tokio::test]
async fn a_page_that_starts_above_the_parked_event_lets_its_peer_release_nothing() {
    let w = Newcomer::build(true, true);
    let binding = w.lost[1];
    dials_in(&w.n, &w.b, &w.catch_up).await.expect("premise: the newcomer's contact");
    let other_dir = tempfile::tempdir().unwrap();
    let other = Engine::open(&other_dir.path().join("kimmy.redb")).unwrap();
    take_in_position(&other, &whole_oplog(&w.n));
    w.catch_up.replay_advanced(other.node_id(), binding);
    assert_eq!(
        (is_parked(&w.b), w.catch_up.replay_from(other.node_id(), w.b.node_id())),
        (true, binding),
        "premise: parked, and the other holder asked from the binding"
    );
    let stalled = stalled_here();
    let asks = contact_noting_the_asks(&w.b, &other, &w.catch_up, &mut PeerStalls::new()).await;
    assert!(
        stalled_here() > stalled,
        "premise: the other holder's page was asked for and stopped behind the park"
    );
    assert_eq!(
        (asks.spans_holding(&binding), is_parked(&w.b), serves(&w.b, STAGE), holds(&w.b, STAGE, 4)),
        (0, true, false, false),
        "(marked spans asked that hold the binding, parked, bound, row held)"
    );
}

/// E8, the page that advances: asked from the binding, it carries nothing B lacks, since B holds what follows the binding
/// as state, and ends. It leaves its peer's place past the parked event, which it never read.
#[tokio::test]
async fn a_page_that_advances_past_the_parked_event_from_above_it_lets_its_peer_release_nothing() {
    let w = Newcomer::build(true, true);
    let (binding, row) = (w.lost[1], w.lost[2]);
    dials_in(&w.n, &w.b, &w.catch_up).await.expect("premise: the newcomer's contact");
    let other_dir = tempfile::tempdir().unwrap();
    let other = Engine::open(&other_dir.path().join("kimmy.redb")).unwrap();
    take_in_position(&other, &whole_oplog(&w.n));
    let follower = whole_oplog(&w.n)
        .into_iter()
        .find(|entry| entry.stamp == row)
        .expect("premise: the newcomer holds the row");
    let into = w.b.get_collection("shop", STAGE).unwrap();
    w.b.apply_held_for_test(&into, &follower).unwrap();
    w.catch_up.replay_advanced(other.node_id(), binding);
    assert_eq!(
        (
            is_parked(&w.b),
            w.b.has_oplog_entry(&row).unwrap(),
            w.catch_up.replay_from(other.node_id(), w.b.node_id())
        ),
        (true, true, binding),
        "premise: (parked, the row held as state, the other holder asked from the binding)"
    );
    // Of B's writes the other holder holds the row and, from the newcomer's own pull of B, what B has written since: a
    // page asked from the binding runs to the last of them.
    let last_it_holds = whole_oplog(&other)
        .iter()
        .map(|entry| entry.stamp)
        .filter(|stamp| stamp.node == w.b.node_id())
        .max()
        .expect("premise: it holds writes of B's");
    assert!(last_it_holds >= row, "premise: as far as the row at least");
    let asks = contact_noting_the_asks(&w.b, &other, &w.catch_up, &mut PeerStalls::new()).await;
    assert_eq!(
        (
            w.catch_up.replay_answered(other.node_id()),
            w.catch_up.replay_from(other.node_id(), w.b.node_id())
        ),
        (true, last_it_holds),
        "premise: the other holder's page was asked and advanced to its end"
    );
    assert_eq!(
        (asks.spans_holding(&binding), is_parked(&w.b), serves(&w.b, STAGE)),
        (0, true, false),
        "(marked spans asked that hold the binding, parked, bound)"
    );
}

/// B dials N, whose replay page stops behind the binding; and before the pull of that round is applied, N, now refusing
/// the replay for what its retention removed, dials B and is refused to its face. What B held in that instant, and after.
struct TakenBack {
    w: Newcomer,
    stalls: PeerStalls,
    /// How far B's servable vector claimed B's own origin as the pull was about to be applied.
    claimed_then: Hlc,
}

impl TakenBack {
    async fn between_the_ask_and_the_apply() -> TakenBack {
        let w = Newcomer::build(true, true);
        let seen = Arc::new(std::sync::Mutex::new(None));
        let binding = w.lost[1];
        let (b, n, catch_up, kept) =
            (Arc::clone(&w.b), Arc::clone(&w.n), Arc::clone(&w.catch_up), Arc::clone(&seen));
        TEST_BEFORE_THE_WINDOW_APPLIES.with(|slot| {
            *slot.borrow_mut() = Some(Box::new(move || {
                let parked = is_parked(&b);
                assert!(
                    catch_up.behind.vouches(n.node_id(), &binding),
                    "premise: the round's replay has vouched for the holder at the binding"
                );
                let servable = b.version_vector().unwrap();
                put(&n, "items", 900);
                collect_all_but_the_newest(&n);
                std::thread::scope(|scope| {
                    scope
                        // UNSUPERVISED: a test's own thread, joined inside this scope, where its panic fails the row.
                        .spawn(|| {
                            let runtime = tokio::runtime::Builder::new_current_thread()
                                .enable_all()
                                .build()
                                .unwrap();
                            runtime
                                .block_on(dials_in(&n, &b, &catch_up))
                                .expect("premise: the refusing contact");
                        })
                        .join()
                        .unwrap();
                });
                // Read here, after the refusal and ahead of the apply: a release made by the apply lets what is kept of
                // this holder's page be applied, which answers the holder.
                assert!(
                    !catch_up.replay_answered(n.node_id()),
                    "premise: the refusing holder has not answered"
                );
                // A read, so that what takes back what the holder read ahead of the apply is the refusal that came in.
                assert!(
                    catch_up.replay_refusal_recorded(n.node_id()),
                    "premise: the holder's refusal was recorded"
                );
                *kept.lock().unwrap() = Some((parked, servable));
            }));
        });
        let mut stalls = PeerStalls::new();
        let asks = contact_noting_the_asks(&w.b, &w.n, &w.catch_up, &mut stalls).await;
        assert!(
            asks.spans_holding(&w.lost[1]) >= 1,
            "premise: the round built its ask naming the binding"
        );
        let (parked, servable_then) =
            seen.lock().unwrap().take().expect("premise: the pull reached its apply");
        assert!(parked, "premise: the round's replay had parked the binding");
        // A second refusal said now reads as one more only where one was recorded before. Said after the apply: saying
        // one takes back what the holder had read.
        assert_eq!(
            w.catch_up.replay_beyond_horizon(w.n.node_id(), std::time::Instant::now()),
            crate::catchup::Horizon::Again,
            "premise: the refusal said after the apply is not the holder's first"
        );
        let claimed_then = servable_then.get(w.lost[1].origin());
        TakenBack { w, stalls, claimed_then }
    }

    /// (parked, the binding's mark, the row held, B's claim of its own origin as it was). The last cannot move in this
    /// world, whatever is released: B has written above the binding since its loss. The first three tell the release.
    fn untouched(&self) -> (bool, Vec<bool>, bool, bool) {
        (
            is_parked(&self.w.b),
            covered_marks(&self.w.b, &[self.w.lost[1]]),
            holds(&self.w.b, STAGE, 4),
            self.w.b.version_vector().unwrap().get(self.w.lost[1].origin()) == self.claimed_then,
        )
    }
}

/// E21: a refusal recorded after the ask was built and before its answer is applied takes the release back.
#[tokio::test]
async fn a_refusal_recorded_before_the_answer_is_applied_releases_nothing() {
    let t = TakenBack::between_the_ask_and_the_apply().await;
    assert_eq!(
        t.untouched(),
        (true, vec![true], false, true),
        "(parked, its mark held, row held, B's claim of its own origin unchanged)"
    );
}

/// E22: once the holder serves the replay again, the very next round asks for the binding again and releases it.
#[tokio::test]
async fn the_next_round_after_a_declined_release_asks_again_and_releases() {
    let mut t = TakenBack::between_the_ask_and_the_apply().await;
    let declined = is_parked(&t.w.b);
    // The holder as it was before its retention ran: the same node, serving the replay.
    let again = Engine::open(&t.w.n_saved).unwrap();
    assert_eq!(again.node_id(), t.w.n.node_id(), "premise: the same node");
    contact(&t.w.b, &again, Some(&t.w.catch_up), &mut t.stalls, REQUEST_TIMEOUT).await;
    assert_eq!(
        (declined, is_parked(&t.w.b), holds(&t.w.b, STAGE, 4)),
        (true, false, true),
        "(declined at first, parked after the next round, row held)"
    );
}

/// E40: what was kept holds an entry no member can read. Once the binding is released, its apply fails; no round fails with
/// it, and the periodic line says that what is kept fails on the entry, not on this member.
#[tokio::test]
async fn what_was_kept_and_cannot_be_read_fails_no_round_and_is_named() {
    let seen = Seen::default();
    let lines = Arc::clone(&seen.0);
    let _not_alone = a_second_dispatcher();
    let _recording = tracing::subscriber::set_default(seen);
    let w = Newcomer::new();
    let binding = w.lost[1];
    let mut page: Vec<OplogEntry> =
        whole_oplog(&w.n).into_iter().filter(|entry| w.lost.contains(&entry.stamp)).collect();
    let unreadable = OplogEntry {
        stamp: Stamp::new(Hlc::new(binding.hlc.wall_ms + 1, 0), w.b.node_id(), w.b.epoch()),
        kind: OpKind::CreateCollection,
        collection: kimmy_core::CollectionId::derive("shop", "lost"),
        doc_id: None,
        body: Some(vec![0xde, 0xad]),
        meta: None,
    };
    let to = unreadable.stamp;
    page.push(unreadable);
    let from = w.catch_up.replay_from(w.n.node_id(), w.b.node_id());
    let applied = replay_apply(
        &w.b,
        &w.catch_up,
        &"the holder",
        w.n.node_id(),
        from,
        page,
        to,
        true,
        // As a page this member asked for: its failures are counted that way, apart from E35's.
        Via::Outbound,
    );
    assert_eq!(
        applied.expect("premise: the page is applied as far as the park"),
        ReplayPage::Stalled(ReplayStall::ParkedEvent),
        "premise: stopped behind the binding, the entry behind it not read"
    );
    let sender_dir = tempfile::tempdir().unwrap();
    let sender = Engine::open(&sender_dir.path().join("kimmy.redb")).unwrap();
    take_in_position(&sender, &whole_oplog(&w.n));
    takes_the_whole_state(&w.b, &sender);
    assert!(!is_parked(&w.b), "premise: another member's grant releases the binding");
    w.catch_up.replay_finished(sender.node_id());
    assert!(
        w.catch_up.replay_answered(sender.node_id()),
        "premise: the sender has answered, so no replay is asked of it in the round"
    );
    let counted = |result| replay_counters().get(false, result);
    let (entry_before, local_before) =
        (counted(ReplayResult::KeptFailedEntry), counted(ReplayResult::KeptFailedLocal));
    let mut stalls = PeerStalls::new();
    contact(&w.b, &sender, Some(&w.catch_up), &mut stalls, REQUEST_TIMEOUT).await;
    let reached = [crate::catchup::Reached {
        node: sender.node_id(),
        servable: sender.figure_vector().unwrap(),
        witnessed: sender.witnessed_figure().unwrap(),
        facts: None,
    }];
    judges_at(
        &w.b,
        &w.catch_up,
        sender.node_id(),
        &reached,
        std::time::Instant::now() + crate::catchup::WARN_EVERY,
    );
    let decode_error = bson::deserialize_from_slice::<kimmy_core::CollectionCreate>(&[0xde, 0xad])
        .expect_err("premise: the body does not decode")
        .to_string();
    let named = lines
        .lock()
        .unwrap()
        .iter()
        .filter(|(_, message)| {
            message.contains(HOLDS_A_WRITE_OF_ITS_OWN)
                && message.contains("class: entry")
                && message.contains(&decode_error)
        })
        .count();
    assert_eq!(
        named, 1,
        "the periodic line names what is kept as failing on the entry, and the error"
    );
    assert_eq!(
        (
            counted(ReplayResult::KeptFailedEntry) > entry_before,
            counted(ReplayResult::KeptFailedLocal) > local_before,
            w.catch_up.behind.nothing_kept()
        ),
        (true, false, false),
        "(counted as failing on the entry, counted as failing here, nothing kept)"
    );
}

/// E25: the holder serves the replay page that stops behind the binding and refuses every replay asked after it, while the
/// same round's pull releases the binding. What stood behind it in that page is applied.
#[tokio::test]
async fn what_a_holder_served_behind_the_event_is_held_though_it_refuses_every_replay_after() {
    // More than one page: the page that stops behind the binding does not reach the end of what the
    // holder holds, so the holder is not answered by it and is asked again.
    let w = Newcomer::build_with_more(true, true, MAX_BATCH);
    let (floor, row) = (w.b.own_position_at_open(), w.lost[2]);
    let from = w.catch_up.replay_from(w.n.node_id(), w.b.node_id());
    let beyond_the_start = everything_of(&w.n)
        .iter()
        .filter(|entry| entry.stamp.node == w.b.node_id() && entry.stamp > from)
        .count();
    assert!(
        beyond_the_start > MAX_BATCH,
        "premise: one page cannot carry all the holder holds after the replay's start, so the page is not exhausted: \
         {beyond_the_start}"
    );
    assert!(
        w.b.witnessed_vector().unwrap().get(row.origin()) > row.hlc,
        "premise: what stands behind the binding is under B's vector, so no window carries it"
    );
    let seen = Arc::new(std::sync::Mutex::new(None));
    let (b, n, further, kept) =
        (Arc::clone(&w.b), Arc::clone(&w.n), Arc::clone(&w.further), Arc::clone(&seen));
    TEST_AFTER_THE_REPLAY.with(|slot| {
        *slot.borrow_mut() = Some(Box::new(move || {
            let parked = is_parked(&b);
            // N takes the whole state of a member that holds a write of B's it never got: a state-held row, so it refuses
            // B's replay from there on, and serves B's pull.
            takes_the_whole_state(&n, &further);
            let held = n.state_held().unwrap().get(row.origin());
            let witnessed = b.witnessed_vector().unwrap().get(row.origin());
            *kept.lock().unwrap() = Some((parked, held, witnessed));
        }));
    });
    let refusals = w.n.state_held_refusals();
    let mut stalls = PeerStalls::new();
    stalls.whole_pull_gate_mut().set_hold_planned_pulls_for_test(true);
    let asks = contact_noting_the_asks(&w.b, &w.n, &w.catch_up, &mut stalls).await;
    assert!(asks.answered_with_a_window(), "premise: the round's pull was answered with a window");
    assert!(
        w.b.snapshots_to_resume().unwrap().is_empty(),
        "premise: no state pull started from the refusing holder"
    );
    let (parked, held, witnessed) =
        seen.lock().unwrap().take().expect("premise: the round replayed");
    assert!(parked, "premise: the replay parked the binding");
    assert!(
        held > floor && held <= witnessed,
        "premise: the holder's row stands above the replay's floor and within what B has witnessed: {floor:?} {held:?} \
         {witnessed:?}"
    );
    assert_eq!(w.n.state_held_refusals() - refusals, 1, "premise: one later replay was refused");
    assert_eq!(
        (is_parked(&w.b), serves(&w.b, STAGE), holds(&w.b, STAGE, 4)),
        (false, true, true),
        "(parked, bound, row held)"
    );
}

/// What a member asked its peer on one contact.
struct Asks {
    /// The resume position of each ask for entries, in order.
    resumes: Vec<Option<kimmy_core::VersionVector>>,
    /// The marked spans those asks named.
    marked: Vec<kimmy_storage::MarkedRange>,
    /// How often the peer's vectors were asked, which a round does once.
    passes: usize,
    /// Whether a snapshot was asked for.
    snapshot: bool,
}

impl Asks {
    /// How many of the marked spans named hold `stamp`: the peer serves every entry inside one.
    fn spans_holding(&self, stamp: &Stamp) -> usize {
        self.marked.iter().filter(|span| span.contains(stamp)).count()
    }

    /// Whether the round's pull was refused by nothing: it asked for no snapshot, which it would have where the peer
    /// refused a pull. That does the work: a replay's ask sends a resume position too, so the first half says only that
    /// something was asked with one. A round may make no pull at all, its one mark withheld: nothing is refused then.
    fn answered_with_a_window(&self) -> bool {
        self.resumes.iter().any(Option::is_some) && !self.snapshot
    }
}

/// One contact from `member` to `peer` with `stalls`, and what the member asked.
async fn contact_noting_the_asks(
    member: &Engine,
    peer: &Engine,
    catch_up: &Arc<CatchUp>,
    stalls: &mut PeerStalls,
) -> Asks {
    let (mut ours, far) = tokio::io::duplex(MAX_FRAME);
    let serving = serve_peer(peer, far, SECRET, BINDING, None, ServeBudgets::serving(), None);
    let written = Arc::new(std::sync::Mutex::new(Vec::new()));
    let kept = Arc::clone(&written);
    stalls.set_catch_up(Some(Arc::clone(catch_up)));
    let asking = async {
        open_handshake(member, &mut ours, SECRET, BINDING).await.unwrap();
        let stream = Recording { inner: &mut ours, written: kept, broken: None };
        let outcome =
            sync_over_within(member, stream, addr(), peer.node_id(), None, stalls, REQUEST_TIMEOUT)
                .await;
        drop(ours);
        outcome
    };
    let (_, outcome) = tokio::join!(serving, asking);
    outcome.expect("the contact succeeds");
    let written = written.lock().unwrap().clone();
    let mut left = written.as_slice();
    let mut asks = Asks { resumes: Vec::new(), marked: Vec::new(), passes: 0, snapshot: false };
    while !left.is_empty() {
        match read_frame(&mut left).await.expect("what the member wrote reads back") {
            Message::AskEntries { held, marked, .. } => {
                asks.resumes.push(held);
                asks.marked.extend(marked);
            }
            Message::AskVersions { .. } => asks.passes += 1,
            Message::AskSnapshot { .. } => asks.snapshot = true,
            _ => {}
        }
    }
    asks
}

/// E23: a repair replay sends no resume position and walks from below the event with no gap, so it releases the binding with
/// no vouch, and what stood behind it comes in the same window. Its peer has never read behind the binding: it answered the
/// replay before it held anything B lost.
#[tokio::test]
async fn a_repair_replay_from_below_releases_the_parked_event_with_no_vouch() {
    let w = Newcomer::build(true, true);
    let first = w.lost[0];
    let everything = whole_oplog(&w.n);
    let (lost, before): (Vec<OplogEntry>, Vec<OplogEntry>) =
        everything.into_iter().partition(|entry| w.lost.contains(&entry.stamp));
    let late_dir = tempfile::tempdir().unwrap();
    let late = Engine::open(&late_dir.path().join("kimmy.redb")).unwrap();
    take_in_position(&late, &before);
    let mut stalls = PeerStalls::new();
    contact(&w.b, &late, Some(&w.catch_up), &mut stalls, REQUEST_TIMEOUT).await;
    assert!(
        w.catch_up.replay_answered(late.node_id()) && first.hlc > w.b.own_position_at_open(),
        "premise: the peer answered the replay while it held nothing B lost"
    );
    take_in_position(&late, &lost);
    dials_in(&w.n, &w.b, &w.catch_up).await.expect("premise: the newcomer's contact");
    assert!(is_parked(&w.b) && !holds(&w.b, STAGE, 4), "premise: parked, the row not here");
    let items = w.b.get_collection("shop", "items").unwrap().id;
    assert!(
        stalls.plan_repair(late.node_id(), items, Repair::Replay { from: Hlc::ZERO }),
        "premise: the repair is planned"
    );
    assert!(
        !w.catch_up.behind.vouches(late.node_id(), &w.lost[1]),
        "premise: nothing this peer has read vouches for it at the binding"
    );
    let asks = contact_noting_the_asks(&w.b, &late, &w.catch_up, &mut stalls).await;
    assert!(
        !asks.resumes.is_empty() && asks.resumes.iter().all(Option::is_none),
        "premise: every ask of the round sent no resume position: {:?}",
        asks.resumes
    );
    assert!(
        !asks.snapshot,
        "premise: and asked for no snapshot, whose grant would release with no vouch"
    );
    assert_eq!(
        (is_parked(&w.b), serves(&w.b, STAGE), holds(&w.b, STAGE, 4)),
        (false, true, true),
        "(parked, bound, row held)"
    );
}

impl Newcomer {
    /// E7b's first world: the holder's served page stops behind the binding, and the holder then takes the whole state of a
    /// member that holds a write of B's it never got: a state-held row, so it refuses B's replay from there on and serves
    /// B's pull.
    async fn a_holder_that_read_behind_and_now_refuses(wait: Duration) -> Newcomer {
        let mut w = Newcomer::build(true, true);
        let row = w.lost[2];
        let floor = w.b.own_position_at_open();
        w.catch_up = CatchUp::open(w.marker_dir.path(), wait);
        w.catch_up.arm_replay(floor, None).unwrap();
        // Not a contact the holder opens: on that it would pull from B too, and then hold every write of B's the third
        // member could give it a row for.
        let page: Vec<OplogEntry> =
            whole_oplog(&w.n).into_iter().filter(|entry| w.lost.contains(&entry.stamp)).collect();
        w.is_handed(page, row);
        takes_the_whole_state(&w.n, &w.further);
        let held = w.n.state_held().unwrap().get(row.origin());
        let witnessed = w.b.witnessed_vector().unwrap().get(row.origin());
        assert!(
            held > floor && held <= witnessed,
            "premise: the holder's row above the floor and within what B has witnessed: {floor:?} {held:?} {witnessed:?}"
        );
        w
    }

    /// The holder's `page`, ending at `to`, handed to the apply as a contact it opened would hand it. It parks the binding
    /// and stops behind it.
    fn is_handed(&self, page: Vec<OplogEntry>, to: Stamp) {
        let from = self.catch_up.replay_from(self.n.node_id(), self.b.node_id());
        let applied = replay_apply(
            &self.b,
            &self.catch_up,
            &"the holder",
            self.n.node_id(),
            from,
            page,
            to,
            true,
            Via::Inbound,
        );
        assert_eq!(
            applied.expect("premise: the page is applied as far as the park"),
            ReplayPage::Stalled(ReplayStall::ParkedEvent),
            "premise: the holder's page parked the binding and stopped behind it"
        );
    }

    /// The holder writes an entry of its own, numbered `id`, and B dials it once over the product's own round. A replay
    /// serves this member's own entries alone, so only the round's pull, or a snapshot, can bring that write. (Whether the
    /// holder refused a replay on that contact, whether the round's pull was answered with a window, and how many marked
    /// spans asked on it hold the binding.)
    async fn dials_the_holder(&self, stalls: &mut PeerStalls, id: i64) -> (bool, bool, usize) {
        put(&self.n, "items", id);
        let refused = self.n.state_held_refusals();
        let asks = contact_noting_the_asks(&self.b, &self.n, &self.catch_up, stalls).await;
        (
            self.n.state_held_refusals() > refused,
            holds(&self.b, "items", id) && !asks.snapshot,
            asks.spans_holding(&self.lost[1]),
        )
    }
}

/// E7b: a refusal takes back what a peer had read behind the binding. It cannot show that what followed can still be read.
#[tokio::test]
async fn a_refusal_takes_back_what_a_peer_had_read_behind_the_event() {
    let w = Newcomer::a_holder_that_read_behind_and_now_refuses(Duration::from_secs(120)).await;
    assert!(
        w.catch_up.behind.vouches(w.n.node_id(), &w.lost[1]),
        "premise: the holder's page vouched for it at the binding"
    );
    let (refused, by_a_window, naming_the_binding) =
        w.dials_the_holder(&mut PeerStalls::new(), 910).await;
    assert_eq!(
        (refused, by_a_window),
        (true, true),
        "premise: in this round (the replay refused, the pull answered with a window)"
    );
    assert_eq!(
        (naming_the_binding, is_parked(&w.b), serves(&w.b, STAGE), holds(&w.b, STAGE, 4)),
        (0, true, false, false),
        "(marked spans asked that hold the binding, parked, bound, row held)"
    );
}

/// E7b's second leg: the refusal that gives the peer up counts as its answer and still lets it release nothing.
#[tokio::test]
async fn the_give_up_on_a_peer_lets_it_release_nothing() {
    let mut w = Newcomer::build(true, true);
    let (row, floor) = (w.lost[2], w.b.own_position_at_open());
    w.catch_up = CatchUp::open(w.marker_dir.path(), Duration::from_millis(1500));
    w.catch_up.arm_replay(floor, None).unwrap();
    let page: Vec<OplogEntry> =
        whole_oplog(&w.n).into_iter().filter(|entry| w.lost.contains(&entry.stamp)).collect();
    // The holder refuses from the start: a state-held row on B's origin, above the floor.
    takes_the_whole_state(&w.n, &w.further);
    let held = w.n.state_held().unwrap().get(row.origin());
    let witnessed = w.b.witnessed_vector().unwrap().get(row.origin());
    assert!(
        held > floor && held <= witnessed,
        "premise: the holder's row above the floor and within what B has witnessed: {floor:?} {held:?} {witnessed:?}"
    );
    let mut stalls = PeerStalls::new();
    stalls.whole_pull_gate_mut().set_hold_planned_pulls_for_test(true);
    let (refused, by_a_window, _) = w.dials_the_holder(&mut stalls, 910).await;
    assert_eq!(
        (refused, by_a_window),
        (true, true),
        "premise: in the first round (the replay refused, the pull answered with a window)"
    );
    assert!(
        !is_parked(&w.b) && !w.catch_up.replay_answered(w.n.node_id()),
        "premise: nothing parked, and the holder owes: its give-up is counting"
    );
    tokio::time::sleep(Duration::from_millis(1800)).await;
    // Now the holder's page, from a contact it opened before its row: it parks the binding and stops behind it, and a page
    // that stops starts no give-up again.
    w.is_handed(page, row);
    assert!(
        is_parked(&w.b) && !w.catch_up.replay_answered(w.n.node_id()),
        "premise: parked, and the holder still owes"
    );
    assert!(
        w.catch_up.behind.vouches(w.n.node_id(), &w.lost[1]),
        "premise: the holder's page vouched for it at the binding"
    );
    let (refused, by_a_window, naming_the_binding) = w.dials_the_holder(&mut stalls, 911).await;
    assert_eq!(
        (refused, by_a_window),
        (true, true),
        "premise: after one wait under the hold (the replay refused, the pull answered with a window)"
    );
    assert!(
        !w.catch_up.replay_answered(w.n.node_id()) && w.b.snapshots_to_resume().unwrap().is_empty(),
        "premise: under the hold, no state pull started and the holder still owes"
    );
    let given_up = stalls
        .tick_third_door_g(&w.catch_up, std::time::Instant::now() + Duration::from_millis(1800));
    assert_eq!(given_up, vec![w.n.node_id()], "premise: fallback gave up after second wait");
    assert!(
        w.b.snapshots_to_resume().unwrap().is_empty(),
        "premise: no state pull from the refusing holder started"
    );
    let (_, by_a_window_after, naming_after_give_up) = w.dials_the_holder(&mut stalls, 912).await;
    assert!(by_a_window_after, "premise: next ask answered with a window");
    assert_eq!(
        (
            w.catch_up.replay_answered(w.n.node_id()),
            naming_the_binding,
            naming_after_give_up,
            is_parked(&w.b),
            holds(&w.b, STAGE, 4)
        ),
        (true, 0, 0, true, false),
        "(the holder given up on, marked spans asked on refusal, marked spans asked after give-up, parked, row held)"
    );
}

/// E37 leg 4: a park that no apply of the replay answered for is found by a tick, which marks the member.
#[tokio::test]
async fn a_tick_that_finds_a_park_nobody_answered_marks_the_member() {
    let w = Newcomer::new();
    let lost: Vec<OplogEntry> =
        whole_oplog(&w.n).into_iter().filter(|entry| w.lost.contains(&entry.stamp)).collect();
    w.b.apply_batch(&lost).unwrap();
    assert_eq!((is_parked(&w.b), w.catch_up.is_set()), (true, false), "premise: parked, unmarked");
    judges(&w.b, &w.catch_up, w.a);
    assert_eq!(
        (w.catch_up.reason(), w.catch_up.gated(std::time::Instant::now()), is_parked(&w.b)),
        (Some(crate::facts::CatchUpReason::Restored), true, true),
        "after one tick: (the marker's reason, gated, parked)"
    );
}

// -- the rows placed at the fix: what needs the fix's surface, or 1.5 --------------------------------------------------

impl Late {
    /// The holder's page of what B lost, handed to the apply as a contact the holder opened would hand it.
    fn shows_again(&self) -> Result<ReplayPage, ProtocolError> {
        let from = self.catch_up.replay_from(self.holder.node_id(), self.b.node_id());
        let page: Vec<OplogEntry> = whole_oplog(&self.holder)
            .into_iter()
            .filter(|entry| entry.stamp.node == self.b.node_id() && entry.stamp > from)
            .collect();
        let to = page.last().expect("premise: the holder holds what B lost").stamp;
        replay_apply(
            &self.b,
            &self.catch_up,
            &"the holder",
            self.holder.node_id(),
            from,
            page,
            to,
            true,
            Via::Inbound,
        )
    }

    /// The first showing, and then the operator's delete of the marker, read: from here the same page, shown again,
    /// proves nothing that marks.
    async fn shown_once_and_the_marker_deleted() -> Late {
        let mut w = Late::new();
        w.first_showing().await;
        std::fs::remove_file(w.marker_file()).unwrap();
        w.catch_up.refresh();
        assert!(!w.catch_up.is_set(), "premise: the delete is read");
        w
    }

    /// (whether what stood behind the binding in the page is kept, and whether the holder vouches for the binding)
    fn kept_and_vouched(&self) -> (bool, bool) {
        let holder = self.holder.node_id();
        (
            self.catch_up.behind.kept_firsts() == vec![(holder, self.row)],
            self.catch_up.behind.vouches(holder, &self.binding),
        )
    }
}

/// E34 leg 1: with no marker held after the operator's delete, a page shown again parks the binding while every write
/// of the marker fails. The mark is owed: once the disk works, one tick makes it.
#[tokio::test]
async fn a_park_made_with_no_marker_held_is_marked_once_the_disk_works() {
    let w = Late::shown_once_and_the_marker_deleted().await;
    w.block_marker_writes();
    let applied = w.shows_again();
    assert!(
        matches!(applied, Err(ProtocolError::Local(_))),
        "premise: the apply returned the error: {applied:?}"
    );
    assert_eq!(
        (w.holds().3, w.catch_up.is_set(), w.stored_pulls()),
        (true, false, 0),
        "premise: (the binding newly parked, a marker held, stored whole pulls)"
    );
    w.free_marker_writes();
    judges(&w.b, &w.catch_up, another_member());
    assert_eq!(
        (
            w.catch_up.reason(),
            w.catch_up.gated(std::time::Instant::now()),
            w.marker_file().exists()
        ),
        (Some(crate::facts::CatchUpReason::Restored), true, true),
        "one tick with a working disk: (the marker's reason, gated, the file there)"
    );
}

/// E39: one batch parks the binding and stops behind it while the mark cannot be written. What stood behind it in the
/// page is kept and what its peer read is recorded all the same, and it is held once the binding is released.
#[tokio::test]
async fn a_park_whose_mark_fails_loses_nothing_of_its_page() {
    let mut w = Late::shown_once_and_the_marker_deleted().await;
    w.block_marker_writes();
    let applied = w.shows_again();
    assert!(
        matches!(applied, Err(ProtocolError::Local(_))),
        "premise: the apply returned the error: {applied:?}"
    );
    assert_eq!(
        (w.holds(), w.catch_up.is_set()),
        ((true, true, false, true), false),
        "premise: ((the late write, the binding, the row held, parked), a marker held)"
    );
    assert_eq!(
        w.kept_and_vouched(),
        (true, true),
        "(the row kept, the holder vouches for the binding)"
    );
    w.free_marker_writes();
    contact(&w.b, &w.holder, Some(&w.catch_up), &mut w.stalls, REQUEST_TIMEOUT).await;
    assert_eq!(w.holds(), (true, true, true, false), "once released: the row held, nothing parked");
}

/// E39 leg 2: the same batch, the read of the parked writes after it made to fail. Taken as a new park: what stood
/// behind the binding is kept, what its peer read is recorded, and the member is marked.
#[tokio::test]
async fn a_park_whose_after_read_fails_loses_nothing_of_its_page_and_marks() {
    let w = Late::shown_once_and_the_marker_deleted().await;
    let b = Arc::clone(&w.b);
    TEST_AFTER_REPLAY_BATCH.with(|slot| {
        *slot.borrow_mut() = Some(Box::new(move || {
            b.fail_next_for_test(kimmy_storage::FailPoint::ParkedStampsRead, 1);
        }));
    });
    let applied = w.shows_again();
    assert!(
        format!("{applied:?}").contains(kimmy_storage::ARMED_FAULT),
        "premise: the apply returned the after-read's error: {applied:?}"
    );
    assert_eq!(
        w.kept_and_vouched(),
        (true, true),
        "(the row kept, the holder vouches for the binding)"
    );
    assert_eq!(
        (w.catch_up.is_set(), w.catch_up.own_flag_raised(), w.holds().3),
        (true, true, true),
        "(marked, the flag up, parked)"
    );
}

/// E45: a park no apply of the replay answered for, found by a tick while a marker is held whose file the operator has
/// deleted, unread. That delete answers nothing about the park: the same tick marks the member again.
#[tokio::test]
async fn a_park_a_tick_finds_under_a_marker_whose_file_is_gone_is_marked() {
    let w = Newcomer::new();
    w.catch_up.mark(crate::facts::CatchUpReason::Restored).unwrap();
    let marker = w.marker_dir.path().join(crate::catchup::FILE);
    std::fs::remove_file(&marker).unwrap();
    let lost: Vec<OplogEntry> =
        whole_oplog(&w.n).into_iter().filter(|entry| w.lost.contains(&entry.stamp)).collect();
    w.b.apply_batch(&lost).unwrap();
    assert_eq!(
        (is_parked(&w.b), w.catch_up.is_set(), marker.exists(), w.catch_up.own_flag_raised()),
        (true, true, false, false),
        "premise: (parked, a marker held, its file there, the flag up)"
    );
    judges(&w.b, &w.catch_up, w.a);
    assert_eq!(
        (w.catch_up.is_set(), w.catch_up.gated(std::time::Instant::now()), marker.exists()),
        (true, true, true),
        "after one tick: (marked, gated, the file there)"
    );
}

/// B keeps its epoch and loses, in this order: the binding of `orders` to its stage; a write into `shop.late`, a
/// collection H created after B's file was saved, so the restored B lacks it; and a write into `shop.items`.
struct BehindAMissingCollection {
    b: Arc<Engine>,
    holder: Arc<Engine>,
    /// Holds the binding, and neither `late` nor the two writes after it.
    sender: Engine,
    catch_up: Arc<CatchUp>,
    binding: Stamp,
    late_write: Stamp,
    items_write: Stamp,
    marker_dir: tempfile::TempDir,
    _dirs: Vec<tempfile::TempDir>,
}

impl BehindAMissingCollection {
    fn new() -> Self {
        let b_dir = tempfile::tempdir().unwrap();
        let b_path = b_dir.path().join("kimmy.redb");
        let b = Engine::open(&b_path).unwrap();
        b.create_collection("shop", "orders").unwrap();
        b.create_collection("shop", "items").unwrap();
        a_stage(&b, STAGE);
        for id in 1..=3 {
            put(&b, STAGE, id);
        }
        let holder_dir = tempfile::tempdir().unwrap();
        let holder = Engine::open(&holder_dir.path().join("kimmy.redb")).unwrap();
        take_in_position(&holder, &whole_oplog(&b));
        let save_dir = tempfile::tempdir().unwrap();
        let saved = save_dir.path().join("saved.redb");
        let b = with_its_file(b, &b_path, || {
            std::fs::copy(&b_path, &saved).unwrap();
        });
        let held_at_the_save = whole_oplog(&b).len();

        std::thread::sleep(Duration::from_millis(5));
        holder.create_collection("shop", "late").unwrap();
        let creation: Vec<OplogEntry> = whole_oplog(&holder)
            .into_iter()
            .filter(|e| e.stamp.node == holder.node_id() && e.kind == OpKind::CreateCollection)
            .collect();
        take_in_position(&b, &creation);
        bind(&b, STAGE);
        put(&b, "late", 1);
        put(&b, "items", 7);
        let lost: Vec<OplogEntry> = whole_oplog(&b)
            .into_iter()
            .skip(held_at_the_save)
            .filter(|e| e.stamp.node == b.node_id())
            .collect();
        assert_eq!(
            lost.iter().map(|e| e.kind).collect::<Vec<_>>(),
            vec![OpKind::BindCollection, OpKind::Insert, OpKind::Insert],
            "premise: the three lost entries, in order"
        );
        let (binding, late_write, items_write) = (lost[0].stamp, lost[1].stamp, lost[2].stamp);
        take_in_position(&holder, &whole_oplog(&b));

        let sender_dir = tempfile::tempdir().unwrap();
        let sender = Engine::open(&sender_dir.path().join("kimmy.redb")).unwrap();
        let without: Vec<OplogEntry> = whole_oplog(&holder)
            .into_iter()
            .filter(|e| {
                e.stamp != late_write && e.stamp != items_write && e.stamp != creation[0].stamp
            })
            .collect();
        take_in_position(&sender, &without);
        assert!(sender.get_collection("shop", "late").is_err(), "premise: the sender lacks `late`");

        let b = with_its_file(b, &b_path, || {
            std::fs::copy(&saved, &b_path).unwrap();
        });
        let marker_dir = tempfile::tempdir().unwrap();
        let catch_up = CatchUp::open(marker_dir.path(), Duration::from_secs(120));
        catch_up.arm_replay(b.own_position_at_open(), None).unwrap();
        put(&b, STAGE, 100);
        assert!(b.get_collection("shop", "late").is_err(), "premise: B lacks `late`");
        BehindAMissingCollection {
            b: Arc::new(b),
            holder: Arc::new(holder),
            sender,
            catch_up,
            binding,
            late_write,
            items_write,
            marker_dir,
            _dirs: vec![b_dir, holder_dir, save_dir, sender_dir],
        }
    }

    /// (the write into `late` held, the write into `items` held)
    fn writes_held(&self) -> (bool, bool) {
        let has = |stamp| self.b.has_oplog_entry(stamp).unwrap();
        (has(&self.late_write), has(&self.items_write))
    }
}

/// E27: what is kept stops again, for a collection this member lacks, once the binding is released. It stays kept, and
/// while it does the member is not ready and its replay is not settled, whoever else refuses; once the collection has
/// come by the ordinary pull, both writes are applied.
#[tokio::test]
async fn what_was_kept_and_stops_for_another_cause_holds_the_member_until_it_is_applied() {
    let seen = Seen::default();
    let lines = Arc::clone(&seen.0);
    let _not_alone = a_second_dispatcher();
    let _recording = tracing::subscriber::set_default(seen);
    let w = BehindAMissingCollection::new();
    let holder = w.holder.node_id();
    let from = w.catch_up.replay_from(holder, w.b.node_id());
    let page: Vec<OplogEntry> = whole_oplog(&w.holder)
        .into_iter()
        .filter(|entry| entry.stamp.node == w.b.node_id() && entry.stamp > from)
        .collect();
    let applied = replay_apply(
        &w.b,
        &w.catch_up,
        &"the holder",
        holder,
        from,
        page,
        w.items_write,
        true,
        Via::Inbound,
    );
    assert_eq!(
        applied.expect("premise: the page is applied as far as the park"),
        ReplayPage::Stalled(ReplayStall::ParkedEvent),
        "premise: stopped behind the binding"
    );
    // The holder refuses from here on; under the planned-pull hold, two waits pass to the
    // fallback so no state pull from the holder starts and it owes nothing.
    let mut stalls = PeerStalls::new();
    stalls.whole_pull_gate_mut().set_hold_planned_pulls_for_test(true);
    let (started, wait) = (std::time::Instant::now(), w.catch_up.wait());
    assert_eq!(w.catch_up.replay_beyond_horizon(holder, started), crate::catchup::Horizon::First);
    assert_eq!(
        w.catch_up.replay_beyond_horizon(holder, started + wait),
        crate::catchup::Horizon::PlanStatePull
    );
    assert!(stalls.tick_third_door_g(&w.catch_up, started + wait).is_empty());
    assert_eq!(
        stalls.tick_third_door_g(&w.catch_up, started + wait + wait),
        vec![holder],
        "premise: fallback gave up on holder after second wait under the hold"
    );
    assert!(
        w.catch_up.replay_answered(holder) && w.b.snapshots_to_resume().unwrap().is_empty(),
        "premise: holder answered by fallback and no state pull started"
    );
    takes_the_whole_state(&w.b, &w.sender);
    assert!(
        !is_parked(&w.b) && w.writes_held() == (false, false),
        "premise: another member's grant releases the binding, and brings neither write"
    );
    w.catch_up.replay_finished(w.sender.node_id());
    let counted_stalled = stalled_here();
    contact(&w.b, &w.sender, Some(&w.catch_up), &mut stalls, REQUEST_TIMEOUT).await;
    let reached = [crate::catchup::Reached {
        node: w.sender.node_id(),
        servable: w.sender.figure_vector().unwrap(),
        witnessed: w.sender.witnessed_figure().unwrap(),
        facts: None,
    }];
    assert_eq!(w.catch_up.owed_members(), Vec::new(), "premise: no peer owes");
    let judged_at = started + wait + wait;
    judges_at(&w.b, &w.catch_up, w.sender.node_id(), &reached, judged_at);
    judges_at(
        &w.b,
        &w.catch_up,
        w.sender.node_id(),
        &reached,
        judged_at + crate::catchup::WARN_EVERY,
    );
    let floor = w.marker_dir.path().join(crate::catchup::REPLAY_FLOOR_FILE);
    let named = lines.lock().unwrap().iter().any(|(_, message)| {
        message.contains(HOLDS_A_WRITE_OF_ITS_OWN)
            && message.contains(crate::catchup::FILE)
            && message.contains(&format!("2 from {holder}"))
            && message.contains("UnknownCollection")
    });
    assert_eq!(
        (
            w.writes_held(),
            w.catch_up.is_set(),
            w.catch_up.gated(judged_at),
            w.catch_up.replay_armed(),
            floor.exists(),
            named
        ),
        ((false, false), true, true, true, true, true),
        "held back: (the writes held, marked, gated, the replay armed, the floor file, the line names what is kept)"
    );
    assert_eq!(
        stalled_here(),
        counted_stalled,
        "a try of what is kept, which stopped again, counts no page as stalled once more"
    );
    // The ordinary machinery brings the collection, from the member that refuses the replay: it is asked none.
    contact(&w.b, &w.holder, Some(&w.catch_up), &mut stalls, REQUEST_TIMEOUT).await;
    assert!(w.b.get_collection("shop", "late").is_ok(), "premise: the pull brought `late`");
    let reached = [crate::catchup::Reached {
        node: w.holder.node_id(),
        servable: w.holder.figure_vector().unwrap(),
        witnessed: w.holder.witnessed_figure().unwrap(),
        facts: None,
    }];
    let later = judged_at + crate::catchup::WARN_EVERY + wait + wait;
    judges_at(&w.b, &w.catch_up, w.holder.node_id(), &reached, later);
    assert_eq!(
        (w.writes_held(), w.catch_up.gated(later), w.b.has_oplog_entry(&w.binding).unwrap()),
        ((true, true), false, true),
        "after a later round: (both writes held, gated, the binding held)"
    );
}

/// E28: a later page of the same peer, cut short before the end of what is kept of its earlier one, also stops behind
/// the binding. What is kept is both together: nothing in hand is thrown away for a shorter page.
#[tokio::test]
async fn a_shorter_page_that_stops_again_takes_nothing_from_what_is_kept() {
    let w = Newcomer::build_with_more(true, true, 2);
    let holder = w.n.node_id();
    let from = w.catch_up.replay_from(holder, w.b.node_id());
    let all: Vec<OplogEntry> = everything_of(&w.n)
        .into_iter()
        .filter(|entry| entry.stamp.node == w.b.node_id() && entry.stamp > from)
        .collect();
    // (the first write, the binding, the row, and two more)
    assert_eq!(all.len(), 5, "premise: what the holder holds of B's after the replay's start");
    let (first_ends, short_ends) = (all[4].stamp, all[2].stamp);
    w.is_handed(all.clone(), first_ends);
    // As a contact the holder opens cuts a page it serves, by time or by rows: made here by hand, ending at the row.
    let applied = replay_apply(
        &w.b,
        &w.catch_up,
        &"the holder",
        holder,
        w.catch_up.replay_from(holder, w.b.node_id()),
        all[..3].to_vec(),
        short_ends,
        false,
        Via::Inbound,
    );
    assert_eq!(
        applied.expect("premise: the short page is applied as far as the park"),
        ReplayPage::Stalled(ReplayStall::ParkedEvent),
        "premise: the short page stopped behind the binding"
    );
    assert!(
        short_ends > w.lost[1] && short_ends < first_ends,
        "premise: it carried an entry behind the binding, and ended below the first page's last"
    );
    let sender_dir = tempfile::tempdir().unwrap();
    let sender = Engine::open(&sender_dir.path().join("kimmy.redb")).unwrap();
    let up_to_the_binding: Vec<OplogEntry> = everything_of(&w.n)
        .into_iter()
        .filter(|entry| !(entry.stamp.node == w.b.node_id() && entry.stamp > w.lost[1]))
        .collect();
    take_in_position(&sender, &up_to_the_binding);
    takes_the_whole_state(&w.b, &sender);
    assert!(!is_parked(&w.b), "premise: another member's grant releases the binding");
    w.catch_up.replay_finished(sender.node_id());
    let mut stalls = PeerStalls::new();
    stalls.whole_pull_gate_mut().set_hold_planned_pulls_for_test(true);
    contact(&w.b, &sender, Some(&w.catch_up), &mut stalls, REQUEST_TIMEOUT).await;
    assert!(
        w.b.snapshots_to_resume().unwrap().is_empty(),
        "premise: no state pull started from the refusing holder"
    );
    let held: Vec<bool> =
        all.iter().map(|entry| w.b.has_oplog_entry(&entry.stamp).unwrap()).collect();
    assert_eq!(held, vec![true; 5], "every entry of the first page held");
}
