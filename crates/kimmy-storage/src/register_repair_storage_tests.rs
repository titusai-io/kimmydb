//! Storage-layer tests for durable register repair records, confirmation state-held rows,
//! per-pull carry notes, discharge at the grant, backup/restore persistence and refusal, and
//! stored cursor live reasons / begin timestamp.

#[cfg(test)]
mod tests {
    use std::time::{SystemTime, UNIX_EPOCH};

    use bson::doc;
    use kimmy_core::{
        CollectionBind, CollectionId, Epoch, Hlc, MergePolicy, NodeId, OpKind, OplogEntry,
        RegisterEvent, Stamp, VersionVector,
    };
    use redb::ReadableDatabase;

    use crate::backup;
    use crate::ended_marks;
    use crate::engine::{Engine, WriterHolder};
    use crate::error::StorageError;
    use crate::format::BuildVersions;
    use crate::register;
    use crate::register_detector::{RegisterFact, RegisterFactKind};
    use crate::snapshot::{
        CARRY_DROP_FACTS, CARRY_REGISTER_EVENTS, CARRY_REGISTER_PARKED, CARRY_REGISTER_STAGES,
        CarriedRow, ServeVerdict, SnapshotPage, SnapshotProgress,
    };
    use crate::sync::{PeerWindow, SyncOutcome};
    use crate::walk::WalkScope;

    const DB: &str = "shop";
    const ORDERS: &str = "orders";
    const STAGE: &str = "orders.__stg.s1";
    const STAGE2: &str = "orders.__stg.s2";

    fn open_engine() -> (Engine, tempfile::TempDir) {
        let dir = tempfile::tempdir().unwrap();
        let engine = Engine::open(&dir.path().join("kimmy.redb")).unwrap();
        (engine, dir)
    }

    fn now_ms() -> u64 {
        SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_millis() as u64
    }

    fn future_deadline() -> Hlc {
        Hlc::new(now_ms() + 600_000, 0)
    }

    fn all_entries(engine: &Engine) -> Vec<OplogEntry> {
        engine.entries_for_peer(Hlc::ZERO, 100_000, WalkScope::Background).unwrap().entries
    }

    fn apply_in_window(target: &Engine, entries: &[OplogEntry], peer_versions: &VersionVector) {
        let mine = target.witnessed_vector().unwrap();
        let scanned_to = entries.iter().map(|e| e.stamp.hlc).max().unwrap_or(Hlc::ZERO);
        let mut outcome = SyncOutcome::default();
        target
            .apply_peer_window_into(
                peer_versions,
                Some(&mine),
                entries,
                PeerWindow {
                    scanned_to,
                    exhausted: true,
                    passed_through: None,
                    asked_partial: false,
                },
                &mut outcome,
            )
            .unwrap();
        assert!(outcome.unknown.is_none(), "unexpected unknown collection: {outcome:?}");
    }

    fn bind_stage(author: &Engine, db: &str, logical: &str, physical: &str) -> Stamp {
        let last_hlc = all_entries(author).iter().map(|e| e.stamp.hlc).max().unwrap_or(Hlc::ZERO);
        let hlc = Hlc::new(last_hlc.wall_ms.max(now_ms()) + 1, 0);
        let stamp = Stamp::new(hlc, author.node_id(), author.epoch());
        let entry = OplogEntry {
            stamp,
            kind: OpKind::BindCollection,
            collection: CollectionId::derive(db, logical),
            doc_id: None,
            body: Some(
                bson::serialize_to_vec(&CollectionBind {
                    db: db.to_string(),
                    name: logical.to_string(),
                    physical: physical.to_string(),
                })
                .unwrap(),
            ),
            meta: None,
        };
        let mut vv = author.version_vector().unwrap();
        vv.observe(stamp);
        apply_in_window(author, &[entry], &vv);
        stamp
    }

    fn pull_whole(joiner: &Engine, sender: &Engine) -> crate::SnapshotApplied {
        let mut progress = SnapshotProgress::whole_database();
        let mut last = crate::SnapshotApplied::default();
        for _ in 0..200 {
            if progress.is_complete() {
                return last;
            }
            let page = sender.snapshot_page(progress.after().cloned(), None).unwrap();
            last = joiner.apply_snapshot_page(sender.node_id(), &mut progress, &page).unwrap();
        }
        panic!("whole-database pull did not complete in 200 pages");
    }

    fn collect_whole_pages(sender: &Engine, page_bytes: Option<usize>) -> Vec<SnapshotPage> {
        let mut pages = Vec::new();
        let mut after = None;
        sender.set_snapshot_page_bytes_for_test(page_bytes);
        for _ in 0..200 {
            let page = sender.snapshot_page(after.clone(), None).unwrap();
            let next = page.next.clone();
            pages.push(page);
            if next.is_none() {
                sender.set_snapshot_page_bytes_for_test(None);
                return pages;
            }
            after = next;
        }
        sender.set_snapshot_page_bytes_for_test(None);
        panic!("sender snapshot did not finish in 200 pages");
    }

    fn fact_bind(logical: &str, wall_ms: u64, node: u8) -> RegisterFact {
        RegisterFact {
            name_id: CollectionId::derive(DB, logical),
            stamp: Stamp::new(Hlc::new(wall_ms, 0), NodeId::from_bytes([node; 16]), Epoch::ZERO),
            kind: RegisterFactKind::Binding,
        }
    }

    /// D1b, D5, D6, D7, D17, D17b, D18 (storage halves):
    /// - D1b: parked-only confirmation writes state-held row and ZERO records.
    /// - D5 & D6: foreign origin row is written at THIS member's own witnessed position (NOT event
    ///   stamp), refusing a requester below own witnessed position (`StateHeld`) and serving one
    ///   at or above it (`Serve`).
    /// - D7: a requester behind at an unrelated origin receives `Serve`.
    /// - D17b & D18: own origin row is written at highest confirmed lost fact stamp (NEVER own
    ///   position); requester below confirmed fact gets `StateHeld`, requester at/above it (still
    ///   below newer own writes) gets `Serve`.
    /// - D17: state-held row written at confirmation remains after an ordinary whole pull heals.
    #[test]
    fn d1b_d5_d6_d7_d17_d17b_d18_confirmation_state_held_rows_and_verdicts() {
        let (author, _da) = open_engine();
        let (other_author, _do) = open_engine();
        let (member, _dm) = open_engine();
        let (healer, _dh) = open_engine();

        // Author writes bind at B, then a later write at W > B.
        let c = author.create_collection(DB, ORDERS).unwrap();
        author.insert(&c, doc! { "_id": 1 }).unwrap();
        let _s = author.create_stage(DB, STAGE, MergePolicy::Document, future_deadline()).unwrap();
        let bind_stamp = bind_stage(&author, DB, ORDERS, STAGE);
        let c2 = author.create_collection(DB, "later").unwrap();
        author.insert(&c2, doc! { "_id": 2 }).unwrap();
        let author_entries = all_entries(&author);
        let author_vv = author.version_vector().unwrap();
        let author_latest = author_vv.get(author.origin());
        assert!(author_latest > bind_stamp.hlc, "D6 premise: own witnessed > bind stamp");

        // Unrelated origin `other_author` writes too.
        let oc = other_author.create_collection(DB, "unrelated").unwrap();
        other_author.insert(&oc, doc! { "_id": 1 }).unwrap();
        let other_entries = all_entries(&other_author);
        let other_vv = other_author.version_vector().unwrap();

        // Member receives everything from `author` except `bind_stamp`, plus `other_author`.
        let without_bind: Vec<OplogEntry> =
            author_entries.iter().filter(|e| e.stamp != bind_stamp).cloned().collect();
        apply_in_window(&member, &without_bind, &author_vv);
        apply_in_window(&member, &other_entries, &other_vv);
        apply_in_window(&healer, &author_entries, &author_vv);

        // Member also makes two local writes of its OWN origin (T1 < T2).
        let own_c = member.create_collection(DB, "own_col").unwrap();
        member.insert(&own_c, doc! { "_id": 1 }).unwrap();
        let own_entries = all_entries(&member);
        let own_first_stamp = own_entries
            .iter()
            .find(|e| e.stamp.origin() == member.origin() && e.kind == OpKind::CreateCollection)
            .unwrap()
            .stamp;
        std::thread::sleep(std::time::Duration::from_millis(5));
        member.insert(&own_c, doc! { "_id": 2 }).unwrap();
        let member_own_pos = member.witnessed_vector().unwrap().get(member.origin());
        assert!(
            member_own_pos > own_first_stamp.hlc,
            "D18 premise: member's own position is strictly above own_first_stamp"
        );

        let foreign_fact = RegisterFact {
            name_id: CollectionId::derive(DB, ORDERS),
            stamp: bind_stamp,
            kind: RegisterFactKind::Binding,
        };
        let peer_p = NodeId::from_bytes([0xAA; 16]);

        // D1b: parked-only confirmation writes foreign state-held row and ZERO pending records.
        let out_d1b = member.confirm_register_finding(peer_p, &[foreign_fact], &[]).unwrap();
        assert!(out_d1b.created_record_ids.is_empty(), "D1b: no record for parked-only fact");
        assert!(member.pending_register_repair_records().unwrap().is_empty());
        assert_eq!(
            member.state_held().unwrap().get(author.origin()),
            author_latest,
            "D6: foreign origin row is at member's own witnessed position, NOT event stamp"
        );
        assert_eq!(
            member.state_held().unwrap().get(other_author.origin()),
            Hlc::ZERO,
            "D7: unrelated origin gets no state-held row"
        );

        // D5 & D6 verdict checks:
        // Requester AT bind_stamp.hlc (still below author_latest) MUST get StateHeld!
        let mut req_at_event = VersionVector::new();
        req_at_event.insert(author.origin(), bind_stamp.hlc);
        req_at_event.insert(other_author.origin(), other_vv.get(other_author.origin()));
        req_at_event.insert(member.origin(), member_own_pos);
        assert_eq!(
            member.serve_verdict(&req_at_event).unwrap(),
            ServeVerdict::StateHeld,
            "D6: requester at event stamp (< own witnessed) is answered StateHeld"
        );

        // Requester AT author_latest (and behind at unrelated origin `other_author`) gets Serve!
        let mut req_at_pos_behind_other = VersionVector::new();
        req_at_pos_behind_other.insert(author.origin(), author_latest);
        req_at_pos_behind_other.insert(other_author.origin(), Hlc::new(1, 0));
        req_at_pos_behind_other.insert(member.origin(), member_own_pos);
        assert_eq!(
            member.serve_verdict(&req_at_pos_behind_other).unwrap(),
            ServeVerdict::Serve,
            "D5 & D7: requester at foreign position and behind unrelated origin gets Serve"
        );

        // D17b & D18: confirm an OWN-origin fact at `own_first_stamp` (< member_own_pos).
        let own_fact = RegisterFact {
            name_id: CollectionId::derive(DB, "own_col"),
            stamp: own_first_stamp,
            kind: RegisterFactKind::Binding,
        };
        let out_own = member.confirm_register_finding(peer_p, &[own_fact], &[]).unwrap();
        assert_eq!(out_own.state_held_raised, vec![(member.origin(), own_first_stamp.hlc)]);
        assert_eq!(
            member.state_held().unwrap().get(member.origin()),
            own_first_stamp.hlc,
            "D17b/D18: own origin row is strictly at highest confirmed fact, NOT own position"
        );

        // D17b: requester BELOW own_first_stamp gets StateHeld.
        let mut req_below_own = VersionVector::new();
        req_below_own.insert(author.origin(), author_latest);
        req_below_own.insert(other_author.origin(), other_vv.get(other_author.origin()));
        req_below_own.insert(member.origin(), Hlc::new(own_first_stamp.hlc.wall_ms - 1, 0));
        assert_eq!(
            member.serve_verdict(&req_below_own).unwrap(),
            ServeVerdict::StateHeld,
            "D17b: requester below confirmed own-origin fact gets StateHeld"
        );

        // D18: third member AT own_first_stamp (needing member's newer own writes) gets Serve!
        let mut req_at_own_fact = VersionVector::new();
        req_at_own_fact.insert(author.origin(), author_latest);
        req_at_own_fact.insert(other_author.origin(), other_vv.get(other_author.origin()));
        req_at_own_fact.insert(member.origin(), own_first_stamp.hlc);
        assert_eq!(
            member.serve_verdict(&req_at_own_fact).unwrap(),
            ServeVerdict::Serve,
            "D18: requester at confirmed own-origin fact needing newer own writes gets Serve"
        );

        // D17: ordinary whole pull from healer heals `member`; foreign state-held row STILL stands.
        let _ = pull_whole(&member, &healer);
        assert!(
            member.state_held().unwrap().get(author.origin()) >= author_latest,
            "D17: foreign state-held row survives ordinary whole pull"
        );
        assert_eq!(
            member.serve_verdict(&req_at_event).unwrap(),
            ServeVerdict::StateHeld,
            "D17: requester behind foreign origin still refused after ordinary whole pull"
        );
    }

    /// D22c & D22e:
    /// - Second confirmation with additional fact adds a second record (never replaces or merges).
    /// - Exact same set confirmed again adds nothing.
    /// - Confirmation exceeding the bound, repeated in a different order that moves facts across
    ///   a slice boundary, creates ZERO additional records.
    #[test]
    fn d22c_and_d22e_record_addition_exact_dedup_and_canonical_slicing() {
        let (engine, _d) = open_engine();
        let peer = NodeId::from_bytes([0x11; 16]);
        let a = fact_bind("a", 100, 1);
        let b = fact_bind("b", 200, 1);
        let c = fact_bind("c", 300, 1);
        let d = fact_bind("d", 400, 1);

        // D22c: {A} then {A, B} -> two distinct records, neither replaced nor merged.
        let o1 = engine.confirm_register_finding(peer, &[a], &[a]).unwrap();
        assert_eq!(o1.created_record_ids.len(), 1);
        let o2 = engine.confirm_register_finding(peer, &[a, b], &[a, b]).unwrap();
        assert_eq!(o2.created_record_ids.len(), 1);
        assert_eq!(engine.pending_register_repair_records().unwrap().len(), 2, "D22c: two records");

        // Subset {B} also adds a new record (never ignored as a subset of {A, B}).
        let o3 = engine.confirm_register_finding(peer, &[b], &[b]).unwrap();
        assert_eq!(o3.created_record_ids.len(), 1);
        assert_eq!(engine.pending_register_repair_records().unwrap().len(), 3);

        // D22e (same set): {B, A} is the exact same set as {A, B} -> adds nothing.
        let o_dup = engine.confirm_register_finding(peer, &[b, a], &[b, a]).unwrap();
        assert!(o_dup.created_record_ids.is_empty(), "D22e: same set adds nothing");
        assert_eq!(engine.pending_register_repair_records().unwrap().len(), 3);

        // D22e (large confirmation across bound = 2, reordered so facts cross the cut):
        let peer2 = NodeId::from_bytes([0x22; 16]);
        let o_cut1 = engine
            .confirm_register_finding_with_bound(peer2, &[a, b, c, d], &[a, b, c, d], 2)
            .unwrap();
        assert_eq!(o_cut1.created_record_ids.len(), 2, "4 facts with bound 2 -> 2 records");
        let before = engine.pending_register_repair_records().unwrap();
        // Scrambled input order moves facts across the midpoint if not canonically sorted first!
        let scrambled = [d, b, c, a];
        let mut first_half_raw = scrambled[..2].to_vec();
        first_half_raw.sort();
        let mut first_half_canon = [a, b, c, d];
        first_half_canon.sort();
        assert_ne!(
            first_half_raw.as_slice(),
            &first_half_canon[..2],
            "D22e premise: scrambled order moves facts across the cut"
        );
        let o_cut2 =
            engine.confirm_register_finding_with_bound(peer2, &scrambled, &scrambled, 2).unwrap();
        assert!(
            o_cut2.created_record_ids.is_empty(),
            "D22e: reordered confirmation across bound adds zero new records"
        );
        assert_eq!(engine.pending_register_repair_records().unwrap(), before);
    }

    /// D13: `backup_to` refuses with `ParkedRegisterEventCovered` while a parked register event
    /// is at or below the witnessed vector (writing zero bytes), succeeds once released, and
    /// STILL backs up and restores when a parked register event sits strictly ABOVE the witnessed
    /// vector (control).
    #[test]
    fn d13_backup_refuses_covered_parked_event_and_allows_above_vector() {
        let (author, _da) = open_engine();
        let (above_member, _dab) = open_engine();
        let (covered_member, _dcov) = open_engine();

        let c = author.create_collection(DB, ORDERS).unwrap();
        author.insert(&c, doc! { "_id": 1 }).unwrap();
        let _s = author.create_stage(DB, STAGE, MergePolicy::Document, future_deadline()).unwrap();
        let bind_stamp = bind_stage(&author, DB, ORDERS, STAGE);
        let other = author.create_collection(DB, "other").unwrap();
        author.insert(&other, doc! { "_id": 99 }).unwrap();

        let entries = all_entries(&author);
        let author_vv = author.version_vector().unwrap();
        let bind_entry = entries.iter().find(|e| e.stamp == bind_stamp).unwrap().clone();
        let before_bind: Vec<OplogEntry> =
            entries.iter().filter(|e| e.stamp < bind_stamp).cloned().collect();
        let without_bind: Vec<OplogEntry> =
            entries.iter().filter(|e| e.stamp != bind_stamp).cloned().collect();

        // Control: parked event strictly ABOVE witnessed vector -> backup_to + restore SUCCEED.
        above_member.apply_batch(&before_bind).unwrap();
        above_member.apply_batch(std::slice::from_ref(&bind_entry)).unwrap();
        {
            let txn = above_member.db().begin_read().unwrap();
            assert!(register::is_parked(&txn, &bind_stamp).unwrap(), "control premise: parked");
            assert!(
                above_member.witnessed_vector().unwrap().get(bind_stamp.origin()) < bind_stamp.hlc,
                "control premise: parked event is strictly ABOVE witnessed vector"
            );
        }
        let mut above_bytes = Vec::new();
        above_member.backup_to(&mut above_bytes, WalkScope::Request).unwrap();
        let restore_dir = tempfile::tempdir().unwrap();
        let restore_path = restore_dir.path().join("restored.redb");
        backup::restore(&restore_path, &mut above_bytes.as_slice()).unwrap();
        let _reopened = Engine::open(&restore_path).unwrap();

        // Covered parked event (at or below witnessed vector): backup_to REFUSES, 0 bytes written.
        covered_member.apply_batch(&without_bind).unwrap();
        covered_member.apply_batch(std::slice::from_ref(&bind_entry)).unwrap();
        {
            let txn = covered_member.db().begin_read().unwrap();
            assert!(register::is_parked(&txn, &bind_stamp).unwrap(), "D13 premise: parked");
            assert!(
                covered_member.witnessed_vector().unwrap().get(bind_stamp.origin())
                    >= bind_stamp.hlc,
                "D13 premise: parked event is at or below witnessed vector"
            );
        }
        let mut refused_bytes = Vec::new();
        let err = covered_member
            .backup_to(&mut refused_bytes, WalkScope::Request)
            .expect_err("D13: backup_to must refuse covered parked event");
        assert!(
            matches!(err, StorageError::ParkedRegisterEventCovered { stamp } if stamp == bind_stamp),
            "D13: expected ParkedRegisterEventCovered({bind_stamp:?}), got {err:?}"
        );
        assert!(refused_bytes.is_empty(), "D13: refused backup writes zero bytes");

        // After release (in-window): backup_to + restore SUCCEED.
        apply_in_window(&covered_member, &entries, &author_vv);
        let mut ok_bytes = Vec::new();
        covered_member.backup_to(&mut ok_bytes, WalkScope::Request).unwrap();
        let restore_dir2 = tempfile::tempdir().unwrap();
        let restore_path2 = restore_dir2.path().join("restored2.redb");
        backup::restore(&restore_path2, &mut ok_bytes.as_slice()).unwrap();
        let _reopened2 = Engine::open(&restore_path2).unwrap();
    }

    /// D28b: A backup taken with a pending repair record restores with it, and the record
    /// survives the restored store's first open even when open raises `tombstone_horizon` above
    /// the named fact.
    #[test]
    fn d28b_pending_record_survives_backup_restore_and_horizon_jump_at_open() {
        let (src, _ds) = open_engine();
        let peer = NodeId::from_bytes([0x33; 16]);
        let old_fact = fact_bind(ORDERS, 1_000, 9);
        let out = src.confirm_register_finding(peer, &[old_fact], &[old_fact]).unwrap();
        assert_eq!(out.created_record_ids.len(), 1);
        let orig_rec =
            src.pending_register_repair_record(out.created_record_ids[0]).unwrap().unwrap();

        let mut bytes = Vec::new();
        src.backup_to(&mut bytes, WalkScope::Request).unwrap();
        let restored_dir = tempfile::tempdir().unwrap();
        let restored_path = restored_dir.path().join("restored.redb");
        backup::restore(&restored_path, &mut bytes.as_slice()).unwrap();

        let other_build =
            BuildVersions { written_by: "0.99.0-d28b-reopen".to_string(), ..BuildVersions::ours() };
        let restored = Engine::open_as(&restored_path, None, &other_build).unwrap();
        assert!(
            restored.tombstone_horizon().unwrap().is_some_and(|h| h > old_fact.stamp.hlc),
            "D28b premise: first open raised horizon strictly above the named fact"
        );
        let records = restored.pending_register_repair_records().unwrap();
        assert_eq!(
            records,
            vec![orig_rec.clone()],
            "D28b: pending record survived backup+restore+open"
        );

        // Next confirmation allocates a strictly higher monotonic record ID.
        let newer_fact = fact_bind(ORDERS, 2_000, 9);
        let out2 = restored.confirm_register_finding(peer, &[newer_fact], &[newer_fact]).unwrap();
        assert!(out2.created_record_ids[0] > orig_rec.id);
    }

    /// D9b & D29:
    /// - Ordinary whole pull carrying every named fact (with one already held here) clears the
    ///   record and writes the own-origin grant row in the grant transaction.
    /// - Whole pull carrying only 1 of 2 named facts keeps the record and STILL writes the
    ///   own-origin grant row (D9b / D29).
    #[test]
    fn d9b_and_d29_whole_pull_discharge_and_unconditional_own_origin_grant_row() {
        let (author_a, _da) = open_engine();
        let (receiver, _dr) = open_engine();
        let (full_sender, _dfs) = open_engine();
        let (partial_sender, _dps) = open_engine();

        // Receiver creates stage S1 and binds S1 locally (own-origin fact F1).
        let c = receiver.create_collection(DB, ORDERS).unwrap();
        receiver.insert(&c, doc! { "_id": 1 }).unwrap();
        let _s1 =
            receiver.create_stage(DB, STAGE, MergePolicy::Document, future_deadline()).unwrap();
        let own_bind_stamp = bind_stage(&receiver, DB, ORDERS, STAGE);
        // Receiver makes one more local write so its own position > own_bind_stamp.
        std::thread::sleep(std::time::Duration::from_millis(5));
        let later_c = receiver.create_collection(DB, "later_own").unwrap();
        receiver.insert(&later_c, doc! { "_id": 1 }).unwrap();
        let rec_entries = all_entries(&receiver);
        let rec_vv = receiver.version_vector().unwrap();
        let own_grant_target = rec_vv.get(receiver.origin());
        assert!(own_grant_target > own_bind_stamp.hlc);

        // Foreign author creates stage S2 and binds S2 (foreign fact F2).
        apply_in_window(&author_a, &rec_entries, &rec_vv);
        let _s2 =
            author_a.create_stage(DB, STAGE2, MergePolicy::Document, future_deadline()).unwrap();
        let foreign_bind_stamp = bind_stage(&author_a, DB, ORDERS, STAGE2);
        let all_a = all_entries(&author_a);
        let all_a_vv = author_a.version_vector().unwrap();

        // `full_sender` holds both F1 and F2; `partial_sender` holds F1 (and own_grant_target) only.
        apply_in_window(&full_sender, &all_a, &all_a_vv);
        apply_in_window(&partial_sender, &rec_entries, &rec_vv);

        let f1 = RegisterFact {
            name_id: CollectionId::derive(DB, ORDERS),
            stamp: own_bind_stamp,
            kind: RegisterFactKind::Binding,
        };
        let f2 = RegisterFact {
            name_id: CollectionId::derive(DB, ORDERS),
            stamp: foreign_bind_stamp,
            kind: RegisterFactKind::Binding,
        };

        // Confirm pending record {F1, F2} (receiver ALREADY holds F1!).
        let conf =
            receiver.confirm_register_finding(full_sender.node_id(), &[f1, f2], &[f1, f2]).unwrap();
        assert_eq!(conf.created_record_ids.len(), 1);
        let rec_id = conf.created_record_ids[0];
        assert_eq!(
            receiver.state_held().unwrap().get(receiver.origin()),
            own_bind_stamp.hlc,
            "premise: own-origin row starts at confirmed fact stamp"
        );

        // 1. D9b & D29 partial pull (carries ONLY F1, missing F2): record STAYS, own-origin row
        //    STILL rises to `own_grant_target`!
        let partial_res = pull_whole(&receiver, &partial_sender);
        assert!(
            partial_res.discharged_register_records.is_empty(),
            "D29: partial pull (1 of 2 facts) must NOT discharge record"
        );
        assert_eq!(
            receiver.pending_register_repair_records().unwrap().len(),
            1,
            "D29: record stays after partial pull"
        );
        assert_eq!(
            receiver.state_held().unwrap().get(receiver.origin()),
            own_grant_target,
            "D9b/D29: own-origin grant row written even when pull did not discharge"
        );

        // 2. D29 full ordinary pull (carries F1 [already held!] AND F2): record CLEARS!
        let full_res = pull_whole(&receiver, &full_sender);
        assert_eq!(
            full_res.discharged_register_records,
            vec![rec_id],
            "D29: ordinary whole pull carrying every named fact discharges the record"
        );
        assert!(receiver.pending_register_repair_records().unwrap().is_empty());
    }

    /// D29b (storage half):
    /// - Receiver holds fact B via replay, then completes a whole pull from a new member whose
    ///   pages do NOT carry B and whose horizon is above B -> record STAYS.
    /// - Whole pull whose page carries B marked `parked` (`CARRY_REGISTER_PARKED`) -> record STAYS.
    #[test]
    fn d29b_brought_not_held_and_parked_on_sender_do_not_discharge() {
        let (author, _da) = open_engine();
        let (receiver, _dr) = open_engine();
        let (empty_newer, _de) = open_engine();

        let c = author.create_collection(DB, ORDERS).unwrap();
        author.insert(&c, doc! { "_id": 1 }).unwrap();
        let _s = author.create_stage(DB, STAGE, MergePolicy::Document, future_deadline()).unwrap();
        let bind_stamp = bind_stage(&author, DB, ORDERS, STAGE);
        let entries = all_entries(&author);
        let author_vv = author.version_vector().unwrap();

        let bind_fact = RegisterFact {
            name_id: CollectionId::derive(DB, ORDERS),
            stamp: bind_stamp,
            kind: RegisterFactKind::Binding,
        };
        let conf = receiver
            .confirm_register_finding(author.node_id(), &[bind_fact], &[bind_fact])
            .unwrap();
        assert_eq!(conf.created_record_ids.len(), 1);

        // Give `receiver` the binding by replay (in-window), so `receiver` HOLDS it!
        apply_in_window(&receiver, &entries, &author_vv);

        // Complete an ordinary whole pull from `empty_newer` (lacks B, higher horizon).
        std::thread::sleep(std::time::Duration::from_millis(10));
        let higher_h = Hlc::new(bind_stamp.hlc.wall_ms + 5, 0);
        empty_newer.test_set_tombstone_horizon(higher_h).unwrap();
        receiver.test_set_tombstone_horizon(Hlc::new(1, 0)).unwrap();
        let res1 = pull_whole(&receiver, &empty_newer);
        assert!(
            receiver.tombstone_horizon().unwrap().is_some_and(|h| h >= higher_h),
            "D29b premise: receiver adopted horizon above B"
        );
        assert!(res1.discharged_register_records.is_empty());
        assert_eq!(
            receiver.pending_register_repair_records().unwrap().len(),
            1,
            "D29b: holding B via replay + pull without B must NOT discharge record"
        );

        // Leg 2: a page carrying B in `CARRY_REGISTER_PARKED` (`parked = true`) must NOT discharge.
        let mut key = Vec::with_capacity(8 + Stamp::KEY_LEN);
        key.extend_from_slice(&CollectionId::derive(DB, ORDERS).0.to_be_bytes());
        key.extend_from_slice(&bind_stamp.to_key_bytes());
        let parked_row = CarriedRow {
            table: CARRY_REGISTER_PARKED,
            key: serde_bytes::ByteBuf::from(key),
            value: serde_bytes::ByteBuf::from(
                RegisterEvent::Bind { physical: STAGE.to_string() }.encode(),
            ),
        };
        let mut page = empty_newer.snapshot_page(None, None).unwrap();
        page.carried.push(parked_row);
        let mut prog = SnapshotProgress::whole_database();
        let res2 = receiver.apply_snapshot_page(empty_newer.node_id(), &mut prog, &page).unwrap();
        assert!(res2.discharged_register_records.is_empty());
        assert_eq!(
            receiver.pending_register_repair_records().unwrap().len(),
            1,
            "D29b: fact carried parked on sender must NOT discharge record"
        );
    }

    /// D30f (storage half, legs 3, 4, 5):
    /// - Leg 3: carried drop X NOT recorded by receiver at grant (sender's coverage doesn't name X,
    ///   receiver holds no standing life under X's id) -> record STAYS!
    /// - Leg 4: staged binding noted on page 1 discharges at page 2's grant -> record CLEARS!
    /// - Leg 5: ordinary pull carrying a later life over `incarnation_floor` at X (coverage still
    ///   does NOT name X!) where receiver holds earlier standing life -> second floor branch
    ///   records X -> record CLEARS!
    #[test]
    fn d30f_legs_3_4_5_carried_and_recorded_discharge() {
        let orders_id = CollectionId::derive(DB, ORDERS);
        let foreign = NodeId::from_bytes([0x77; 16]);
        let base = now_ms();
        let drop_stamp = Stamp::new(Hlc::new(base + 20, 0), foreign, Epoch::ZERO);
        let drop_fact = RegisterFact {
            name_id: orders_id,
            stamp: drop_stamp,
            kind: RegisterFactKind::CollectionDrop,
        };

        // Leg 3: candidate records DROP_FACTS(orders, X), serving vector does NOT name X;
        // receiver holds NO standing life under orders -> pull carries X, receiver does NOT record
        // X at grant -> record STAYS!
        {
            let (candidate, _dc) = open_engine();
            let (receiver, _dr) = open_engine();
            {
                let txn = candidate.begin_write(WriterHolder::Ddl).unwrap();
                ended_marks::set_fact_for_test(&txn, orders_id, &drop_stamp, Some((DB, ORDERS)))
                    .unwrap();
                txn.commit().unwrap();
            }
            let conf = receiver
                .confirm_register_finding(candidate.node_id(), &[drop_fact], &[drop_fact])
                .unwrap();
            assert_eq!(conf.created_record_ids.len(), 1);

            let pages = collect_whole_pages(&candidate, None);
            assert!(
                pages.iter().any(|p| p.dropped_collections.contains(&(orders_id, drop_stamp))
                    || p.carried.iter().any(|r| r.table == CARRY_DROP_FACTS)),
                "D30f leg 3 premise: candidate's page carries X"
            );
            assert!(
                pages[0].versions.get(drop_stamp.origin()) < drop_stamp.hlc,
                "D30f leg 3 premise: candidate's serving vector does NOT name X"
            );

            let res = pull_whole(&receiver, &candidate);
            {
                let txn = receiver.db().begin_read().unwrap();
                assert!(
                    !ended_marks::has_fact_read(&txn, orders_id, &drop_stamp).unwrap(),
                    "D30f leg 3 premise: receiver does NOT record X after grant"
                );
            }
            assert!(res.discharged_register_records.is_empty());
            assert_eq!(
                receiver.pending_register_repair_records().unwrap().len(),
                1,
                "D30f leg 3: carried-but-not-recorded drop must NOT discharge record"
            );
        }

        // Leg 4: staged binding noted on page 1 (before carry ends), grant on later page -> CLEARS!
        {
            let (sender, _ds) = open_engine();
            let (receiver, _dr) = open_engine();
            let c = sender.create_collection(DB, ORDERS).unwrap();
            sender.insert(&c, doc! { "_id": 1 }).unwrap();
            let _s =
                sender.create_stage(DB, STAGE, MergePolicy::Document, future_deadline()).unwrap();
            let bind_stamp = bind_stage(&sender, DB, ORDERS, STAGE);
            let bind_fact = RegisterFact {
                name_id: orders_id,
                stamp: bind_stamp,
                kind: RegisterFactKind::Binding,
            };
            let conf = receiver
                .confirm_register_finding(sender.node_id(), &[bind_fact], &[bind_fact])
                .unwrap();
            let rec_id = conf.created_record_ids[0];

            // Small page budget forces register carry onto an early page before the grant page.
            let pages = collect_whole_pages(&sender, Some(1024));
            assert!(
                pages.len() >= 2,
                "D30f leg 4 premise: multi-page pull ({} pages)",
                pages.len()
            );
            let mut prog = SnapshotProgress::whole_database();
            let mut last = crate::SnapshotApplied::default();
            for page in &pages {
                last = receiver.apply_snapshot_page(sender.node_id(), &mut prog, page).unwrap();
            }
            assert!(prog.is_complete());
            assert_eq!(
                last.discharged_register_records,
                vec![rec_id],
                "D30f leg 4: staged binding noted on early page discharges at grant"
            );
            assert!(receiver.pending_register_repair_records().unwrap().is_empty());
        }

        // Leg 5 (control — second floor branch): receiver holds earlier standing life (created < X);
        // candidate holds later life (created > X, incarnation_floor = Some(X.hlc)) + DROP_FACTS(X),
        // while candidate's serving vector STILL does NOT name X -> receiver records X via
        // Cause::Floor -> record CLEARS!
        {
            let (candidate, _dc) = open_engine();
            let (receiver, _dr) = open_engine();

            // Receiver holds earlier life created at base (< drop_stamp.hlc = base + 20).
            let _early = receiver.create_collection(DB, ORDERS).unwrap();
            {
                let mut meta = receiver.get_collection(DB, ORDERS).unwrap();
                meta.created = Hlc::new(base, 0);
                let txn = receiver.begin_write(WriterHolder::Ddl).unwrap();
                Engine::put_collection_meta(&txn, &meta).unwrap();
                txn.commit().unwrap();
            }

            // Candidate holds later life created at base + 40 with incarnation_floor = Some(drop_stamp.hlc)
            // and DROP_FACTS[(orders_id, drop_stamp)], WITHOUT `foreign` in candidate's version_vector!
            let _late = candidate.create_collection(DB, ORDERS).unwrap();
            {
                let mut meta = candidate.get_collection(DB, ORDERS).unwrap();
                meta.created = Hlc::new(base + 40, 0);
                meta.incarnation_floor = Some(drop_stamp.hlc);
                let txn = candidate.begin_write(WriterHolder::Ddl).unwrap();
                Engine::put_collection_meta(&txn, &meta).unwrap();
                ended_marks::set_fact_for_test(&txn, orders_id, &drop_stamp, Some((DB, ORDERS)))
                    .unwrap();
                txn.commit().unwrap();
            }
            assert!(
                candidate.version_vector().unwrap().get(drop_stamp.origin()) < drop_stamp.hlc,
                "D30f leg 5 premise: candidate's serving vector does NOT name X"
            );

            let conf = receiver
                .confirm_register_finding(candidate.node_id(), &[drop_fact], &[drop_fact])
                .unwrap();
            let rec_id = conf.created_record_ids[0];

            let res = pull_whole(&receiver, &candidate);
            {
                let txn = receiver.db().begin_read().unwrap();
                assert!(
                    ended_marks::has_fact_read(&txn, orders_id, &drop_stamp).unwrap(),
                    "D30f leg 5 premise: second floor branch recorded X in DROP_FACTS"
                );
            }
            assert_eq!(
                res.discharged_register_records,
                vec![rec_id],
                "D30f leg 5: record clears when receiver recorded X via second floor branch"
            );
            assert!(receiver.pending_register_repair_records().unwrap().is_empty());
        }
    }

    /// D32: Record naming two bindings that arrive on two different pages, with the first before
    /// the carry's walk ends and a store close + reopen between pages (resuming from the stored
    /// cursor in `SNAPSHOT_PROGRESS`): clears at the grant.
    #[test]
    fn d32_two_facts_across_pages_and_store_restart_discharges_at_grant() {
        let (sender, _ds) = open_engine();
        let rec_dir = tempfile::tempdir().unwrap();
        let rec_path = rec_dir.path().join("receiver.redb");

        // Create two distinct swapped names so two bindings split cleanly across two carry pages.
        let c1 = sender.create_collection(DB, "alpha").unwrap();
        sender.insert(&c1, doc! { "_id": 1 }).unwrap();
        let _s1 = sender
            .create_stage(DB, "alpha.__stg.s1", MergePolicy::Document, future_deadline())
            .unwrap();
        let b1 = bind_stage(&sender, DB, "alpha", "alpha.__stg.s1");

        let c2 = sender.create_collection(DB, "zeta").unwrap();
        sender.insert(&c2, doc! { "_id": 2 }).unwrap();
        let _s2 = sender
            .create_stage(DB, "zeta.__stg.s1", MergePolicy::Document, future_deadline())
            .unwrap();
        let b2 = bind_stage(&sender, DB, "zeta", "zeta.__stg.s1");

        // Add a few extra stages so small page budget separates b1 and b2 onto different pages!
        for i in 0..8 {
            let name = format!("mid{i}");
            let stg = format!("{name}.__stg.s1");
            let _ = sender.create_collection(DB, &name).unwrap();
            let _ =
                sender.create_stage(DB, &stg, MergePolicy::Document, future_deadline()).unwrap();
            let _ = bind_stage(&sender, DB, &name, &stg);
        }

        let f1 = RegisterFact {
            name_id: CollectionId::derive(DB, "alpha"),
            stamp: b1,
            kind: RegisterFactKind::Binding,
        };
        let f2 = RegisterFact {
            name_id: CollectionId::derive(DB, "zeta"),
            stamp: b2,
            kind: RegisterFactKind::Binding,
        };

        let pages = collect_whole_pages(&sender, Some(1024));
        let p_f1 = pages
            .iter()
            .position(|p| {
                p.carried.iter().any(|r| {
                    r.table == CARRY_REGISTER_EVENTS
                        && r.key.len() == 8 + Stamp::KEY_LEN
                        && r.key[..8] == f1.name_id.0.to_be_bytes()
                })
            })
            .expect("D32 premise: page carrying f1");
        let p_f2 = pages
            .iter()
            .position(|p| {
                p.carried.iter().any(|r| {
                    r.table == CARRY_REGISTER_EVENTS
                        && r.key.len() == 8 + Stamp::KEY_LEN
                        && r.key[..8] == f2.name_id.0.to_be_bytes()
                })
            })
            .expect("D32 premise: page carrying f2");
        assert_ne!(p_f1, p_f2, "D32 premise: f1 and f2 arrive on two different pages");
        let split_at = p_f1.min(p_f2);
        let first_fact = if p_f1 < p_f2 { f1 } else { f2 };
        assert!(split_at + 1 < pages.len(), "D32 premise: grant is on a later page");

        // Run 1: confirm record {f1, f2}, apply pages 0..=split_at, then CLOSE the store!
        let rec_id = {
            let receiver = Engine::open(&rec_path).unwrap();
            let conf =
                receiver.confirm_register_finding(sender.node_id(), &[f1, f2], &[f1, f2]).unwrap();
            let mut prog = SnapshotProgress::whole_database();
            for page in &pages[..=split_at] {
                receiver.apply_snapshot_page(sender.node_id(), &mut prog, page).unwrap();
            }
            assert!(!prog.is_complete(), "D32 premise: pull paused mid-way");
            conf.created_record_ids[0]
        };

        // Run 2: REOPEN store, resume strictly from stored cursor, apply remaining pages.
        let receiver = Engine::open(&rec_path).unwrap();
        let resumed = receiver.snapshots_to_resume().unwrap();
        let (peer, mut prog) = resumed
            .into_iter()
            .find(|(p, _)| *p == sender.node_id())
            .expect("D32 premise: stored cursor resumed after restart");
        assert_eq!(peer, sender.node_id());
        assert!(prog.pages() > 0, "D32 premise: pull resumed with pages > 0");
        assert!(
            prog.carried_facts().iter().any(|n| n.fact == first_fact && !n.parked),
            "D32 premise: first fact's note survived store restart"
        );
        let mut last = crate::SnapshotApplied::default();
        sender.set_snapshot_page_bytes_for_test(Some(1024));
        for _ in 0..200 {
            if prog.is_complete() {
                break;
            }
            let page = sender.snapshot_page(prog.after().cloned(), None).unwrap();
            last = receiver.apply_snapshot_page(sender.node_id(), &mut prog, &page).unwrap();
        }
        sender.set_snapshot_page_bytes_for_test(None);
        assert!(prog.is_complete());
        assert_eq!(
            last.discharged_register_records,
            vec![rec_id],
            "D32: record clears at grant after resuming from stored cursor across restart"
        );
        assert!(receiver.pending_register_repair_records().unwrap().is_empty());
    }

    /// D32b: Per-pull isolation of carry notes:
    /// (a) P1 brings F on page 1, then restarts at page 1 without F -> record STAYS.
    /// (b) P1 brings F on page 1, then `forget_snapshot_progress(P1, None)` -> no cursor/notes on
    ///     disk, then P2 completes without F -> record STAYS.
    /// (c) Two pulls at once: P2 starts page 1, THEN P1 brings F on page 1, THEN P2 completes
    ///     without F (record STAYS), THEN P2 starts AGAIN at page 1 (after P1's note and before
    ///     P1 completes!), THEN P1 completes -> record CLEARS!
    #[test]
    fn d32b_per_pull_isolation_restart_forget_and_two_concurrent_pulls() {
        let (sender_with, _d1) = open_engine();
        let (sender_empty, _d2) = open_engine();
        let (receiver, _dr) = open_engine();

        // Build multi-page snapshot on `sender_with` containing binding `bind_fact`.
        let c = sender_with.create_collection(DB, ORDERS).unwrap();
        sender_with.insert(&c, doc! { "_id": 1 }).unwrap();
        let _s =
            sender_with.create_stage(DB, STAGE, MergePolicy::Document, future_deadline()).unwrap();
        let bind_stamp = bind_stage(&sender_with, DB, ORDERS, STAGE);
        let pad = sender_with.create_collection(DB, "pad").unwrap();
        for i in 0..15i64 {
            sender_with.insert(&pad, doc! { "_id": i, "blob": "x".repeat(400) }).unwrap();
        }
        // Multi-page snapshot on `sender_empty` (does NOT hold `bind_fact`).
        let pad2 = sender_empty.create_collection(DB, "other_pad").unwrap();
        let mut pad2_first_id = None;
        for i in 0..15i64 {
            let id =
                sender_empty.insert(&pad2, doc! { "_id": i, "blob": "y".repeat(400) }).unwrap();
            if pad2_first_id.is_none() {
                pad2_first_id = Some(id);
            }
        }
        let pad2_first_id = pad2_first_id.unwrap();

        let bind_fact = RegisterFact {
            name_id: CollectionId::derive(DB, ORDERS),
            stamp: bind_stamp,
            kind: RegisterFactKind::Binding,
        };
        let conf = receiver
            .confirm_register_finding(sender_with.node_id(), &[bind_fact], &[bind_fact])
            .unwrap();
        let rec_id = conf.created_record_ids[0];

        let with_pages = collect_whole_pages(&sender_with, Some(2048));
        let empty_pages = collect_whole_pages(&sender_empty, Some(2048));
        assert!(with_pages.len() >= 2, "D32b premise: sender_with has >= 2 pages");
        assert!(empty_pages.len() >= 2, "D32b premise: sender_empty has >= 2 pages");
        let p_bind = with_pages
            .iter()
            .position(|p| p.carried.iter().any(|r| r.table == CARRY_REGISTER_EVENTS))
            .expect("D32b premise: page carrying bind");
        assert!(p_bind + 1 < with_pages.len(), "D32b premise: bind arrives before last page");

        let p1 = sender_with.node_id();
        let p2 = sender_empty.node_id();

        // (a) P1 brings F on early page(s), then restarts at page 1 using pages lacking F -> STAYS!
        {
            let mut prog1 = SnapshotProgress::whole_database();
            for page in &with_pages[..=p_bind] {
                receiver.apply_snapshot_page(p1, &mut prog1, page).unwrap();
            }
            assert!(
                prog1.carried_facts().iter().any(|n| n.fact == bind_fact),
                "D32b(a) premise: P1 noted F on early page"
            );
            // Restart P1 at page 1 using `restarted()` and feed `empty_pages` (no F), reloading
            // from the stored cursor after page 1 to prove the page-1 commit replaced prior notes
            // on disk rather than inheriting them.
            let mut prog1_restart = prog1.restarted();
            assert!(
                prog1_restart.carried_facts().is_empty(),
                "D32b(a): restarted progress drops in-memory carry notes"
            );
            receiver.apply_snapshot_page(p1, &mut prog1_restart, &empty_pages[0]).unwrap();
            let stored_after_restart =
                receiver.snapshot_progress_for(p1).unwrap().expect("D32b(a): cursor stored");
            assert!(
                !stored_after_restart.carried_facts().iter().any(|n| n.fact == bind_fact),
                "D32b(a): restarting P1 at page 1 must clear old carry notes on disk"
            );
            let mut prog1_resumed = stored_after_restart;
            for page in &empty_pages[1..] {
                receiver.apply_snapshot_page(p1, &mut prog1_resumed, page).unwrap();
            }
            assert_eq!(
                receiver.pending_register_repair_records().unwrap().len(),
                1,
                "D32b(a): restarting P1 at page 1 without F must NOT discharge record"
            );

            // (a2) Receiver ALREADY holds every document and base-option row on `empty_pages[0]`,
            // and `p1`'s earlier cursor holds a `CollectionDrop` carry note with EMPTY staging
            // tables (`SNAPSHOT_CARRY_STAGE` empty). Restarting `p1` at page 1 with `empty_pages[0]`
            // writes ZERO new docs/carry rows, so `restart_clears_old_cursor` MUST still commit
            // and clear the old pull's `carried_facts` on disk.
            let drop_coll_id = CollectionId::derive(DB, "ephemeral_drop");
            let drop_stamp =
                Stamp::new(Hlc::new(50_000, 0), NodeId::from_bytes([0xD4; 16]), Epoch::ZERO);
            let drop_fact = RegisterFact {
                name_id: drop_coll_id,
                stamp: drop_stamp,
                kind: RegisterFactKind::CollectionDrop,
            };
            let mut page_with_drop = empty_pages[0].clone();
            page_with_drop.dropped_collections.push((drop_coll_id, drop_stamp));
            let mut prog1_drop = SnapshotProgress::whole_database();
            receiver.apply_snapshot_page(p1, &mut prog1_drop, &page_with_drop).unwrap();
            assert!(
                receiver
                    .snapshot_progress_for(p1)
                    .unwrap()
                    .expect("D32b(a2) premise: cursor stored")
                    .carried_facts()
                    .iter()
                    .any(|n| n.fact == drop_fact),
                "D32b(a2) premise: P1 drop carry note stored on disk with empty carry stage"
            );
            let mut prog1_zero_write_restart = SnapshotProgress::whole_database();
            let applied_zero = receiver
                .apply_snapshot_page(p1, &mut prog1_zero_write_restart, &empty_pages[0])
                .unwrap();
            assert_eq!(
                applied_zero.applied, 0,
                "D32b(a2) premise: restarted page 1 writes zero new documents"
            );
            let stored_after_zero = receiver
                .snapshot_progress_for(p1)
                .unwrap()
                .expect("D32b(a2): restarted cursor stored");
            assert!(
                !stored_after_zero.carried_facts().iter().any(|n| n.fact == drop_fact),
                "D32b(a2): zero-write page-1 restart must still clear prior carry notes on disk"
            );
        }

        // (b) P1 brings F, then forget clears cursor & notes on disk; P2 completes without F -> STAYS!
        {
            let mut prog1 = SnapshotProgress::whole_database();
            for page in &with_pages[..=p_bind] {
                receiver.apply_snapshot_page(p1, &mut prog1, page).unwrap();
            }
            assert!(receiver.snapshot_progress_for(p1).unwrap().is_some());
            receiver.forget_snapshot_progress(p1, None).unwrap();
            assert!(
                receiver.snapshot_progress_for(p1).unwrap().is_none(),
                "D32b(b): forget removes cursor and carry notes from disk"
            );
            let mut prog2 = SnapshotProgress::whole_database();
            for page in &empty_pages {
                receiver.apply_snapshot_page(p2, &mut prog2, page).unwrap();
            }
            assert_eq!(
                receiver.pending_register_repair_records().unwrap().len(),
                1,
                "D32b(b): after P1 forgotten, P2 without F leaves record intact"
            );
        }

        // (c) Two pulls at once:
        // 1. P2 starts page 1
        let mut prog2_first = SnapshotProgress::whole_database();
        receiver.apply_snapshot_page(p2, &mut prog2_first, &empty_pages[0]).unwrap();
        // 2. P1 lands early page(s) bringing F
        let mut prog1 = SnapshotProgress::whole_database();
        for page in &with_pages[..=p_bind] {
            receiver.apply_snapshot_page(p1, &mut prog1, page).unwrap();
        }
        assert!(prog1.carried_facts().iter().any(|n| n.fact == bind_fact));
        // 3. P2 completes without F -> record STAYS!
        for page in &empty_pages[1..] {
            receiver.apply_snapshot_page(p2, &mut prog2_first, page).unwrap();
        }
        assert_eq!(
            receiver.pending_register_repair_records().unwrap().len(),
            1,
            "D32b(c): P2 completing without F must NOT use P1's notes"
        );
        // 4. P2 starts AGAIN at page 1 with a fresh write to `_id: 0` (the first doc on page 1)
        //    so page 1 actually commits its cursor to `SNAPSHOT_PROGRESS` (after P1's note and
        //    before P1 completes!).
        let _ = sender_empty
            .replace(&pad2, &pad2_first_id, doc! { "_id": 0i64, "blob": "z".repeat(400) }, false)
            .unwrap();
        let empty_pages_v2 = collect_whole_pages(&sender_empty, Some(2048));
        assert!(empty_pages_v2.len() >= 2, "D32b(c) premise: P2 second pull has >= 2 pages");
        let mut prog2_second = SnapshotProgress::whole_database();
        receiver.apply_snapshot_page(p2, &mut prog2_second, &empty_pages_v2[0]).unwrap();
        assert!(
            receiver.snapshot_progress_for(p2).unwrap().is_some(),
            "D32b(c) premise: P2's second pull persisted its page-1 cursor"
        );
        assert!(
            receiver
                .snapshot_progress_for(p1)
                .unwrap()
                .expect("P1 cursor still on disk")
                .carried_facts()
                .iter()
                .any(|n| n.fact == bind_fact),
            "D32b(c): P2's second start at page 1 must NOT clear P1's notes"
        );
        // 5. P1 resumes from disk and completes -> record CLEARS!
        let mut prog1_resumed = receiver.snapshot_progress_for(p1).unwrap().unwrap();
        let mut last = crate::SnapshotApplied::default();
        for page in &with_pages[p_bind + 1..] {
            last = receiver.apply_snapshot_page(p1, &mut prog1_resumed, page).unwrap();
        }
        assert_eq!(
            last.discharged_register_records,
            vec![rec_id],
            "D32b(c): P1 completing after P2's second page-1 start still discharges record"
        );
        assert!(receiver.pending_register_repair_records().unwrap().is_empty());
    }

    /// D37 (storage half): A never-swapped drop still recorded on the sender below the sender's
    /// raised horizon is carried on served whole pages by BOTH routes (`CARRY_DROP_FACTS` AND
    /// act-now `dropped_collections`) and discharges a pending record on the receiver.
    #[test]
    fn d37_recorded_drop_below_senders_raised_horizon_travels_both_routes_and_discharges() {
        let (sender, _ds) = open_engine();
        let (receiver, _dr) = open_engine();

        let c = sender.create_collection(DB, ORDERS).unwrap();
        sender.insert(&c, doc! { "_id": 1 }).unwrap();
        assert!(sender.drop_collection(DB, ORDERS).unwrap());
        let drop_stamp = all_entries(&sender)
            .into_iter()
            .find(|e| e.kind == OpKind::DropCollection)
            .unwrap()
            .stamp;
        let orders_id = CollectionId::derive(DB, ORDERS);

        // Raise sender's tombstone horizon above drop_stamp WITHOUT collecting DROP_FACTS!
        let raised = Hlc::new(drop_stamp.hlc.wall_ms + 50_000, 0);
        sender.test_set_tombstone_horizon(raised).unwrap();
        {
            let txn = sender.db().begin_read().unwrap();
            assert!(
                ended_marks::has_fact_read(&txn, orders_id, &drop_stamp).unwrap(),
                "D37 premise: sender still records drop fact"
            );
            assert!(
                sender.tombstone_horizon().unwrap().is_some_and(|h| h > drop_stamp.hlc),
                "D37 premise: sender horizon is above drop"
            );
        }

        let pages = collect_whole_pages(&sender, None);
        let in_fact_list = pages.iter().any(|p| {
            p.carried.iter().any(|r| {
                r.table == CARRY_DROP_FACTS
                    && r.key.len() == 8 + Stamp::KEY_LEN
                    && r.key[..8] == orders_id.0.to_be_bytes()
            })
        });
        let in_act_now =
            pages.iter().any(|p| p.dropped_collections.contains(&(orders_id, drop_stamp)));
        assert!(in_fact_list, "D37 claim 1: page's own fact list names the drop");
        assert!(in_act_now, "D37 claim 2: act-now drop list names the drop");

        let drop_fact = RegisterFact {
            name_id: orders_id,
            stamp: drop_stamp,
            kind: RegisterFactKind::CollectionDrop,
        };
        let conf = receiver
            .confirm_register_finding(sender.node_id(), &[drop_fact], &[drop_fact])
            .unwrap();
        let rec_id = conf.created_record_ids[0];
        let res = pull_whole(&receiver, &sender);
        assert_eq!(
            res.discharged_register_records,
            vec![rec_id],
            "D37: whole pull discharges drop record even when sender horizon is above drop"
        );
        assert!(receiver.pending_register_repair_records().unwrap().is_empty());
    }

    /// D39d (storage half): A pending `StageCreation` record discharges from BOTH routes that
    /// carry a stage: (1) `CARRY_REGISTER_STAGES` (even for a buried stage with no
    /// `CollectionState`), and (2) `CollectionState { stage: Some(...) }` with no
    /// `CARRY_REGISTER_STAGES` row.
    #[test]
    fn d39d_stage_creation_discharges_from_both_carry_and_collection_definition() {
        // Leg 1: buried stage carried ONLY in `CARRY_REGISTER_STAGES` (no `CollectionState`).
        {
            let (sender, _ds) = open_engine();
            let (receiver, _dr) = open_engine();
            let _s =
                sender.create_stage(DB, STAGE, MergePolicy::Document, future_deadline()).unwrap();
            let stage_stamp = all_entries(&sender)
                .into_iter()
                .find(|e| {
                    e.kind == OpKind::CreateCollection
                        && e.collection == CollectionId::derive(DB, STAGE)
                })
                .unwrap()
                .stamp;
            // Drop DB so the stage is buried (no CollectionState standing), while REGISTER_STAGES keeps it!
            assert!(sender.drop_database(DB).unwrap());
            let pages = collect_whole_pages(&sender, None);
            assert!(
                !pages.iter().any(|p| p.collections.iter().any(|c| c.name == STAGE)),
                "D39d leg 1 premise: buried stage has no CollectionState"
            );
            assert!(
                pages.iter().any(|p| p.carried.iter().any(|r| r.table == CARRY_REGISTER_STAGES)),
                "D39d leg 1 premise: CARRY_REGISTER_STAGES carries the stage row"
            );

            let stage_fact = RegisterFact {
                name_id: CollectionId::derive(DB, STAGE),
                stamp: stage_stamp,
                kind: RegisterFactKind::StageCreation,
            };
            let conf = receiver
                .confirm_register_finding(sender.node_id(), &[stage_fact], &[stage_fact])
                .unwrap();
            let res = pull_whole(&receiver, &sender);
            assert_eq!(
                res.discharged_register_records, conf.created_record_ids,
                "D39d leg 1: stage row in CARRY_REGISTER_STAGES discharges StageCreation record"
            );
            assert!(receiver.pending_register_repair_records().unwrap().is_empty());
        }

        // Leg 2: standing stage carried ONLY via `CollectionState { stage: Some(...) }` (strip
        // `CARRY_REGISTER_STAGES` from the page!).
        {
            let (sender, _ds) = open_engine();
            let (receiver, _dr) = open_engine();
            let _s =
                sender.create_stage(DB, STAGE, MergePolicy::Document, future_deadline()).unwrap();
            let stage_stamp = all_entries(&sender)
                .into_iter()
                .find(|e| {
                    e.kind == OpKind::CreateCollection
                        && e.collection == CollectionId::derive(DB, STAGE)
                })
                .unwrap()
                .stamp;
            let mut page = sender.snapshot_page(None, None).unwrap();
            assert!(page.next.is_none());
            page.carried.retain(|r| r.table != CARRY_REGISTER_STAGES);
            assert!(
                page.collections.iter().any(|c| c.name == STAGE && c.stage.is_some()),
                "D39d leg 2 premise: CollectionState carries stage metadata"
            );
            assert!(
                !page.carried.iter().any(|r| r.table == CARRY_REGISTER_STAGES),
                "D39d leg 2 premise: CARRY_REGISTER_STAGES stripped from page"
            );

            let stage_fact = RegisterFact {
                name_id: CollectionId::derive(DB, STAGE),
                stamp: stage_stamp,
                kind: RegisterFactKind::StageCreation,
            };
            let conf = receiver
                .confirm_register_finding(sender.node_id(), &[stage_fact], &[stage_fact])
                .unwrap();
            let mut prog = SnapshotProgress::whole_database();
            let res = receiver.apply_snapshot_page(sender.node_id(), &mut prog, &page).unwrap();
            assert_eq!(
                res.discharged_register_records, conf.created_record_ids,
                "D39d leg 2: CollectionState.stage discharges StageCreation record"
            );
            assert!(receiver.pending_register_repair_records().unwrap().is_empty());
        }
    }

    /// QE-4, QE-9, and D41 (storage halves):
    /// - `mark_snapshot_progress_by_refusal` persists `by_refusal = true` and `begin_ms` across a
    ///   restart even BEFORE any page writes, and preserves both across page 1, page 2, and page 3!
    /// - Discharging record `R1` inside a pull from `peer_b` removes `R1` from EVERY stored cursor
    ///   row (`peer_a` and `peer_c`) in the grant transaction, while leaving an un-discharged `R2`
    ///   and `count_repair_hidden_collection` intact!
    /// - A subsequent page 3 applied on `peer_a` with the same in-memory `SnapshotProgress` (which
    ///   still held `[R1, R2]` before `R1` discharged and `R3` was attached) treats disk as
    ///   authoritative: never resurrects `R1`, never drops `R3`, and preserves `by_refusal` and
    ///   `begin_ms`!
    /// - An ordinary whole pull with no prior `mark_*`/`attach_*` stamps `begin_ms` on page 1 and
    ///   preserves the exact same `begin_ms` on page 2 (`D41`).
    #[test]
    fn qe4_qe9_and_d41_cursor_live_reasons_and_begin_ms_persist_and_strip_on_discharge() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("member.redb");
        let (sender_a, _da) = open_engine();
        let peer_a = sender_a.node_id();
        let peer_c = NodeId::from_bytes([0xC3; 16]);
        let (sender_b, _db) = open_engine();
        let hidden_id = CollectionId::derive(DB, STAGE);

        // Pad `sender_a` to >= 4 pages of its own docs so pages 1, 2, and 3 are all non-final and
        // each commits a fresh document write to `SNAPSHOT_PROGRESS` independently of `sender_b`.
        let pad_a = sender_a.create_collection(DB, "pad_a").unwrap();
        for i in 0..24i64 {
            sender_a.insert(&pad_a, doc! { "_id": i, "blob": "a".repeat(350) }).unwrap();
        }
        let pages_a = collect_whole_pages(&sender_a, Some(2048));
        assert!(
            pages_a.len() >= 4,
            "QE-4/QE-9/D41 premise: sender_a has >= 4 pages (got {})",
            pages_a.len()
        );

        // Build binding F1 on `sender_b`.
        let c = sender_b.create_collection(DB, ORDERS).unwrap();
        sender_b.insert(&c, doc! { "_id": 1 }).unwrap();
        let _s =
            sender_b.create_stage(DB, STAGE, MergePolicy::Document, future_deadline()).unwrap();
        let b1 = bind_stage(&sender_b, DB, ORDERS, STAGE);
        let f1 = RegisterFact {
            name_id: CollectionId::derive(DB, ORDERS),
            stamp: b1,
            kind: RegisterFactKind::Binding,
        };
        let f2 = fact_bind("other_name", b1.hlc.wall_ms + 100, 0xEE);
        let f3 = fact_bind("third_name", b1.hlc.wall_ms + 200, 0xDD);

        // Run 1: mark `peer_a` by refusal BEFORE any page writes -> record `begin_ms`, close store!
        let (begin_ms_a, r1, r2) = {
            let member = Engine::open(&path).unwrap();
            assert!(member.mark_snapshot_progress_by_refusal(peer_a).unwrap());
            let cursor_a = member.snapshot_progress_for(peer_a).unwrap().unwrap();
            assert!(cursor_a.live_reasons().by_refusal);
            let begin_ms = cursor_a.begin_ms().expect("D41: begin_ms recorded on cursor");

            // Confirm R1 ({f1}) and R2 ({f2}); attach [R1, R2] to peer_a and [R1] + hidden_id to peer_c.
            let r1 =
                member.confirm_register_finding(peer_a, &[f1], &[f1]).unwrap().created_record_ids
                    [0];
            let r2 =
                member.confirm_register_finding(peer_a, &[f2], &[f2]).unwrap().created_record_ids
                    [0];
            assert!(member.attach_snapshot_progress_register_records(peer_a, &[r1, r2]).unwrap());
            assert!(member.attach_snapshot_progress_register_records(peer_c, &[r1]).unwrap());
            assert!(member.attach_snapshot_progress_count_hidden(peer_c, hidden_id).unwrap());
            (begin_ms, r1, r2)
        };

        // Run 2: REOPEN store (before any page ever wrote on peer_a!):
        std::thread::sleep(std::time::Duration::from_millis(5));
        let member = Engine::open(&path).unwrap();
        let loaded_a =
            member.snapshot_progress_for(peer_a).unwrap().expect("QE-4: cursor survived restart");
        assert!(
            loaded_a.live_reasons().by_refusal,
            "QE-4: by_refusal survived restart before page 1"
        );
        assert_eq!(loaded_a.begin_ms(), Some(begin_ms_a), "D41: begin_ms survived restart");
        assert_eq!(loaded_a.live_reasons().register_record_ids, vec![r1, r2]);

        // Apply page 1 AND page 2 on `peer_a` using the SAME `&mut fresh_a` (started fresh from
        // `whole_database()`!) and verify `by_refusal`, `[r1, r2]`, and `begin_ms_a` survive BOTH
        // page 1 AND page 2 on disk and in memory!
        let mut fresh_a = SnapshotProgress::whole_database();
        member.apply_snapshot_page(peer_a, &mut fresh_a, &pages_a[0]).unwrap();
        let after_p1 = member.snapshot_progress_for(peer_a).unwrap().unwrap();
        assert_eq!(after_p1.pages(), 1);
        assert!(after_p1.live_reasons().by_refusal, "QE-4: by_refusal preserved on page 1");
        assert_eq!(after_p1.begin_ms(), Some(begin_ms_a), "D41: begin_ms preserved on page 1");
        assert_eq!(after_p1.live_reasons().register_record_ids, vec![r1, r2]);
        assert_eq!(fresh_a.live_reasons().register_record_ids, vec![r1, r2]);

        std::thread::sleep(std::time::Duration::from_millis(5));
        member.apply_snapshot_page(peer_a, &mut fresh_a, &pages_a[1]).unwrap();
        let after_p2 = member.snapshot_progress_for(peer_a).unwrap().unwrap();
        assert_eq!(after_p2.pages(), 2);
        assert!(after_p2.live_reasons().by_refusal, "QE-4: by_refusal preserved on page 2");
        assert_eq!(after_p2.begin_ms(), Some(begin_ms_a), "D41: begin_ms preserved on page 2");
        assert_eq!(
            after_p2.live_reasons().register_record_ids,
            vec![r1, r2],
            "QE-4: register_record_ids preserved on page 2"
        );

        // Complete a whole pull from `sender_b` that brings F1 (discharges R1, leaves R2 pending),
        // AND concurrently attach a new R3 to `peer_a` while `fresh_a` still holds stale `[r1, r2]`.
        let grant_res = pull_whole(&member, &sender_b);
        assert_eq!(grant_res.discharged_register_records, vec![r1]);
        let r3 =
            member.confirm_register_finding(peer_a, &[f3], &[f3]).unwrap().created_record_ids[0];
        assert!(member.attach_snapshot_progress_register_records(peer_a, &[r3]).unwrap());

        // QE-9: R1 removed from BOTH peer_a and peer_c in the grant txn; R2 + R3 on peer_a;
        // `count_repair_hidden_collection` stays on peer_c!
        let after_a = member.snapshot_progress_for(peer_a).unwrap().unwrap();
        assert!(after_a.live_reasons().by_refusal, "by_refusal stays until cursor ends");
        assert_eq!(
            after_a.live_reasons().register_record_ids,
            vec![r2, r3],
            "QE-9: R1 stripped from peer_a cursor in grant txn, R2 stays and R3 attached"
        );
        let after_c = member.snapshot_progress_for(peer_c).unwrap().unwrap();
        assert!(
            after_c.live_reasons().register_record_ids.is_empty(),
            "QE-9: R1 stripped from peer_c cursor in grant txn"
        );
        assert_eq!(
            after_c.live_reasons().count_repair_hidden_collection,
            Some(hidden_id),
            "QE-9: count_repair_hidden_collection preserved"
        );

        // Now apply page 3 using the SAME `&mut fresh_a` (whose in-memory `register_record_ids`
        // is still stale `[r1, r2]`) -> disk MUST remain `[r2, r3]` (discharged `r1` NOT
        // resurrected, newly attached `r3` NOT dropped, `by_refusal` and `begin_ms_a` intact!).
        assert_eq!(
            fresh_a.live_reasons().register_record_ids,
            vec![r1, r2],
            "premise: in-memory progress still holds stale [r1, r2] before page 3"
        );
        member.apply_snapshot_page(peer_a, &mut fresh_a, &pages_a[2]).unwrap();
        let after_p3 = member.snapshot_progress_for(peer_a).unwrap().unwrap();
        assert_eq!(after_p3.pages(), 3);
        assert!(after_p3.live_reasons().by_refusal, "QE-4: by_refusal preserved on page 3");
        assert_eq!(after_p3.begin_ms(), Some(begin_ms_a), "D41: begin_ms preserved on page 3");
        assert_eq!(
            after_p3.live_reasons().register_record_ids,
            vec![r2, r3],
            "QE-9: page 3 must not resurrect discharged r1 or drop concurrently attached r3"
        );
        assert_eq!(
            fresh_a.live_reasons().register_record_ids,
            vec![r2, r3],
            "QE-9: in-memory progress synced to disk's authoritative live_reasons on page 3"
        );

        // Ordinary whole pull (D41): NO prior `mark_*` or `attach_*` on `peer_ord` -> page 1
        // stamps `begin_ms: Some(t_ord)` and page 2 preserves the exact same `Some(t_ord)`.
        let (ord_member, _do) = open_engine();
        let mut ord_prog = SnapshotProgress::whole_database();
        ord_member.apply_snapshot_page(peer_a, &mut ord_prog, &pages_a[0]).unwrap();
        let ord_p1 = ord_member.snapshot_progress_for(peer_a).unwrap().unwrap();
        let t_ord = ord_p1.begin_ms().expect("D41: ordinary whole pull stamps begin_ms on page 1");
        assert_eq!(ord_prog.begin_ms(), Some(t_ord));
        std::thread::sleep(std::time::Duration::from_millis(5));
        ord_member.apply_snapshot_page(peer_a, &mut ord_prog, &pages_a[1]).unwrap();
        let ord_p2 = ord_member.snapshot_progress_for(peer_a).unwrap().unwrap();
        assert_eq!(
            ord_p2.begin_ms(),
            Some(t_ord),
            "D41: ordinary whole pull preserves exact begin_ms across page 2"
        );
    }
}
