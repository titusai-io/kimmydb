//! Storage-layer tests for the read-only register divergence detector.

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;
    use std::time::{SystemTime, UNIX_EPOCH};

    use bson::doc;
    use kimmy_core::{
        CollectionBind, CollectionCreate, CollectionId, CollectionRef, Epoch, Hlc, MergePolicy,
        NodeId, OpKind, OplogEntry, StageInfo, Stamp, VersionVector, database_drop_id,
    };
    use redb::ReadableDatabase;

    use crate::ended_marks;
    use crate::engine::{Engine, WriterHolder};
    use crate::format::BuildVersions;
    use crate::register;
    use crate::register_detector::{
        DropCompareReply, PassedMarks, RegisterDropKind, RegisterFact, RegisterFactAnswer,
        RegisterFactKind, drop_covered_by_serving_vector, fact_eligible_for_peer_record,
    };
    use crate::snapshot::SnapshotProgress;
    use crate::sync::{PeerWindow, SyncOutcome};
    use crate::walk::WalkScope;

    const DB: &str = "shop";
    const ORDERS: &str = "orders";
    const STAGE: &str = "orders.__stg.s1";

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

    /// Deliver `entries` into `target` in-window (position `InWindow`) so register events take
    /// effect rather than parking.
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

    /// Mint and apply a `BindCollection` entry on `author` in-window (returning its stamp).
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

    /// Replicate all entries from `from` into `to` in-window so register events take effect.
    fn sync_window(to: &Engine, from: &Engine) {
        let entries = all_entries(from);
        let theirs = from.version_vector().unwrap();
        apply_in_window(to, &entries, &theirs);
    }

    /// Complete a whole-database snapshot pull from `sender` into `joiner`.
    fn pull_whole(joiner: &Engine, sender: &Engine) {
        let mut progress = SnapshotProgress::whole_database();
        for _ in 0..200 {
            if progress.is_complete() {
                return;
            }
            let page = sender.snapshot_page(progress.after().cloned(), None).unwrap();
            joiner.apply_snapshot_page(sender.node_id(), &mut progress, &page).unwrap();
        }
        panic!("whole-database pull did not complete in 200 pages");
    }

    /// Run one full ask -> reply -> finding exchange between `asker` and `responder`.
    fn exchange(
        asker: &Engine,
        responder: &Engine,
        known_peer_horizon: Option<Hlc>,
        asked_facts: &[RegisterFact],
        passed_marks: &PassedMarks,
    ) -> (
        crate::register_detector::RegisterDetectorAsk,
        crate::register_detector::RegisterDetectorReply,
        crate::register_detector::RegisterDetectorFinding,
    ) {
        let peer_witnessed = responder.witnessed_vector().unwrap();
        let ask =
            asker.register_detector_ask(&peer_witnessed, known_peer_horizon, passed_marks).unwrap();
        let reply = responder
            .register_detector_reply(&ask.cut, ask.drop_bound, &ask.hashes, asked_facts)
            .unwrap();
        let finding = asker
            .register_detector_finding(&ask.cut, ask.drop_bound, &reply, passed_marks)
            .unwrap();
        (ask, reply, finding)
    }

    /// Build a database drop entry at `stamp`.
    fn db_drop_entry(db: &str, stamp: Stamp) -> OplogEntry {
        OplogEntry {
            stamp,
            kind: OpKind::DropCollection,
            collection: database_drop_id(db),
            doc_id: None,
            body: Some(
                bson::serialize_to_vec(&CollectionRef::new(db, kimmy_core::DATABASE_DROP_NAME))
                    .unwrap(),
            ),
            meta: None,
        }
    }

    /// Build a collection drop entry at `stamp`.
    fn col_drop_entry(db: &str, name: &str, stamp: Stamp) -> OplogEntry {
        OplogEntry {
            stamp,
            kind: OpKind::DropCollection,
            collection: CollectionId::derive(db, name),
            doc_id: None,
            body: Some(bson::serialize_to_vec(&CollectionRef::new(db, name)).unwrap()),
            meta: None,
        }
    }

    /// Build a stage creation entry at `stamp`.
    fn stage_create_entry(db: &str, physical: &str, stamp: Stamp, deadline: Hlc) -> OplogEntry {
        OplogEntry {
            stamp,
            kind: OpKind::CreateCollection,
            collection: CollectionId::derive(db, physical),
            doc_id: None,
            body: Some(
                bson::serialize_to_vec(&CollectionCreate {
                    db: db.to_string(),
                    name: physical.to_string(),
                    validator: None,
                    merge_policy: MergePolicy::Document,
                    join_retention_ms: None,
                    loss_limits: None,
                    stage: Some(StageInfo { deadline }),
                })
                .unwrap(),
            ),
            meta: None,
        }
    }

    /// Build an arbitrary dummy document write entry at `stamp` to advance witnessed/version vectors.
    fn dummy_write_entry(db: &str, col: &str, doc_id: i64, stamp: Stamp) -> OplogEntry {
        OplogEntry {
            stamp,
            kind: OpKind::Insert,
            collection: CollectionId::derive(db, col),
            doc_id: Some(kimmy_core::DocId::Int64(doc_id)),
            body: Some(bson::serialize_to_vec(&doc! { "_id": doc_id, "v": 1 }).unwrap()),
            meta: None,
        }
    }

    /// Collect `DROP_FACTS` for `id` below `cutoff` and raise `tombstone_horizon` to `cutoff`.
    fn collect_drops_below(engine: &Engine, id: CollectionId, cutoff: Hlc) {
        let txn = engine.begin_write(WriterHolder::Ddl).unwrap();
        ended_marks::collect_id(&txn, id, Some(cutoff)).unwrap();
        txn.commit().unwrap();
        engine.test_set_tombstone_horizon(cutoff).unwrap();
    }

    /// D1: A lost binding is silent before the cut passes it, detected once the cut passes it
    /// against a holder, and reported as `peer_lacks_uncollected` when the holder asks the
    /// poisoned member.
    #[test]
    fn d1_lost_binding_fires_once_cut_passes_and_silent_before() {
        let (author, _da) = open_engine();
        let (holder, _dh) = open_engine();
        let (poisoned, _dp) = open_engine();

        let col = author.create_collection(DB, ORDERS).unwrap();
        author.insert(&col, doc! { "_id": 1 }).unwrap();
        let stage =
            author.create_stage(DB, STAGE, MergePolicy::Document, future_deadline()).unwrap();
        author.insert(&stage, doc! { "_id": 2 }).unwrap();
        let bind_stamp = bind_stage(&author, DB, ORDERS, STAGE);
        let after_col = author.create_collection(DB, "other").unwrap();
        author.insert(&after_col, doc! { "_id": 99 }).unwrap();

        let entries = all_entries(&author);
        let author_vv = author.version_vector().unwrap();
        apply_in_window(&holder, &entries, &author_vv);

        // Before the cut passes bind_stamp: poisoned has only entries strictly before bind_stamp.
        let before_bind: Vec<OplogEntry> =
            entries.iter().filter(|e| e.stamp < bind_stamp).cloned().collect();
        let mut before_vv = VersionVector::new();
        for e in &before_bind {
            before_vv.observe(e.stamp);
        }
        apply_in_window(&poisoned, &before_bind, &before_vv);

        let (ask_before, reply_before, finding_before) =
            exchange(&poisoned, &holder, None, &[], &PassedMarks::default());
        assert!(
            ask_before.cut.get(bind_stamp.origin()) < bind_stamp.hlc,
            "premise: cut has not yet reached bind_stamp"
        );
        assert!(reply_before.uncollected_differing.is_empty(), "silent before cut passes bind");
        assert!(finding_before.asker_lacks.is_empty(), "no finding before cut passes bind");

        // Now advance poisoned past bind_stamp while omitting the bind entry itself.
        let without_bind: Vec<OplogEntry> =
            entries.iter().filter(|e| e.stamp != bind_stamp).cloned().collect();
        apply_in_window(&poisoned, &without_bind, &author_vv);

        let bind_fact = RegisterFact {
            name_id: CollectionId::derive(DB, ORDERS),
            stamp: bind_stamp,
            kind: RegisterFactKind::Binding,
        };
        let (ask_after, reply_after, finding_after) =
            exchange(&poisoned, &holder, None, &[bind_fact], &PassedMarks::default());
        assert!(
            ask_after.cut.get(bind_stamp.origin()) >= bind_stamp.hlc,
            "premise: cut is now at or above bind_stamp"
        );
        assert_eq!(reply_after.fact_answers, vec![RegisterFactAnswer::RecordedUnparked]);
        assert_eq!(finding_after.asker_lacks.len(), 1);
        assert_eq!(finding_after.asker_lacks[0].fact, bind_fact);
        assert!(!finding_after.asker_lacks[0].parked_on_peer);
        assert!(finding_after.asker_lacks[0].stage_created.is_some());
        assert!(!finding_after.peer_lacks_uncollected);

        // Reverse direction (D21): healthy holder asks poisoned -> peer_lacks_uncollected, asker lacks nothing.
        let (_ask_rev, reply_rev, finding_rev) =
            exchange(&holder, &poisoned, None, &[bind_fact], &PassedMarks::default());
        assert!(!reply_rev.uncollected_differing.is_empty(), "hashes differ in reverse too");
        assert_eq!(reply_rev.fact_answers, vec![RegisterFactAnswer::NotRecorded]);
        assert!(finding_rev.asker_lacks.is_empty(), "holder lacks nothing");
        assert!(finding_rev.peer_lacks_uncollected, "peer lacks flagged");
    }

    /// D1b & D14a/D14b (storage half): parked facts are included in the hash on both sides,
    /// carried marked `parked: true` on mismatch, answered `RecordedParked`, refused for peer
    /// repair records, and excused on the asker only until `PassedMarks` passes the stamp.
    #[test]
    fn d1b_parked_fact_in_hash_marked_parked_and_bounded_parked_excuse() {
        let (author, _da) = open_engine();
        let (parked_holder, _dh) = open_engine();
        let (poisoned, _dp) = open_engine();

        let col = author.create_collection(DB, ORDERS).unwrap();
        author.insert(&col, doc! { "_id": 1 }).unwrap();
        let _stage =
            author.create_stage(DB, STAGE, MergePolicy::Document, future_deadline()).unwrap();
        let bind_stamp = bind_stage(&author, DB, ORDERS, STAGE);
        // One later entry after bind_stamp so both peers' witnessed vectors pass bind_stamp while
        // `parked_holder` still holds `bind_stamp` parked.
        let other = author.create_collection(DB, "other").unwrap();
        author.insert(&other, doc! { "_id": 99 }).unwrap();
        let entries = all_entries(&author);
        let author_vv = author.version_vector().unwrap();

        // First deliver all entries except `bind_stamp` so `parked_holder` witnesses past `bind_stamp`;
        // then deliver `bind_stamp` out of position (`apply_batch` = `Position::Raise`) so it parks in
        // `REGISTER_INFO` while `parked_holder.witnessed >= bind_stamp` (the real D1b/K2 state).
        let without_bind: Vec<OplogEntry> =
            entries.iter().filter(|e| e.stamp != bind_stamp).cloned().collect();
        let bind_entry = entries.iter().find(|e| e.stamp == bind_stamp).unwrap().clone();
        parked_holder.apply_batch(&without_bind).unwrap();
        parked_holder.apply_batch(&[bind_entry]).unwrap();
        {
            let txn = parked_holder.db().begin_read().unwrap();
            assert!(
                register::is_parked(&txn, &bind_stamp).unwrap(),
                "premise: holder holds bind parked"
            );
            assert!(
                parked_holder.witnessed_vector().unwrap().get(bind_stamp.origin())
                    >= bind_stamp.hlc,
                "premise: parked_holder's witnessed vector passed bind_stamp"
            );
        }

        // Poisoned holds everything except the bind, in-window, with witnessed >= bind_stamp.
        apply_in_window(&poisoned, &without_bind, &author_vv);

        let bind_fact = RegisterFact {
            name_id: CollectionId::derive(DB, ORDERS),
            stamp: bind_stamp,
            kind: RegisterFactKind::Binding,
        };
        let (_ask, reply, finding) =
            exchange(&poisoned, &parked_holder, None, &[bind_fact], &PassedMarks::default());
        assert!(
            reply.uncollected_differing.contains_key(DB),
            "D1b: hashes must differ when holder has fact parked"
        );
        let listed = reply.uncollected_differing[DB]
            .iter()
            .find(|item| item.fact == bind_fact)
            .expect("D1b: reply carries the parked binding");
        assert!(listed.parked, "D1b: binding is marked parked on reply");
        assert_eq!(reply.fact_answers, vec![RegisterFactAnswer::RecordedParked]);
        assert!(
            !fact_eligible_for_peer_record(
                &bind_fact,
                listed.parked,
                &parked_holder.version_vector().unwrap(),
            ),
            "D1b: parked holder is not eligible for a repair record"
        );
        assert_eq!(finding.asker_lacks.len(), 1);
        assert_eq!(finding.asker_lacks[0].fact, bind_fact);
        assert!(finding.asker_lacks[0].parked_on_peer);

        // Bounded parked excuse on the asker (`PassedMarks`), tested end-to-end via real
        // `exchange` (ask -> reply -> finding) with zero synthetic replies:
        // 1. D14a (before mark asked/passed): hashes agree, nothing paged, silent.
        let (_ask_eq, reply_eq, finding_eq) =
            exchange(&parked_holder, &author, None, &[], &PassedMarks::default());
        assert!(
            reply_eq.uncollected_differing.is_empty(),
            "D14a: parked fact is in the hash on both sides while excused -> hashes agree"
        );
        assert!(finding_eq.asker_lacks.is_empty(), "D14a: parked fact excused before mark passes");
        assert!(!finding_eq.peer_lacks_uncollected);

        // 2. D14b (after mark walked past): asker omits parked fact from its ask hash, hashes
        //    differ, author lists `bind_fact`, and finding reports `parked_excuse_ended = true`.
        let mut walked = PassedMarks::default();
        walked.walked_past.observe(bind_stamp);
        let (_ask_w, reply_w, finding_w) =
            exchange(&parked_holder, &author, None, &[bind_fact], &walked);
        assert!(
            reply_w.uncollected_differing.contains_key(DB),
            "D14b: real ask hash differs once mark walked past"
        );
        assert_eq!(reply_w.fact_answers, vec![RegisterFactAnswer::RecordedUnparked]);
        assert_eq!(
            finding_w.asker_lacks.len(),
            1,
            "D14b: counted missing end-to-end once mark walked past"
        );
        assert_eq!(finding_w.asker_lacks[0].fact, bind_fact);
        assert!(!finding_w.asker_lacks[0].parked_on_peer);
        assert!(finding_w.asker_lacks[0].parked_excuse_ended);
        assert!(!finding_w.peer_lacks_uncollected);

        // 3. D14b / D38 (withheld or declined for want of a vouch): also ends excuse end-to-end.
        let mut withheld = PassedMarks::default();
        withheld.withheld_or_declined.insert(bind_stamp);
        let (_ask_wh, reply_wh, finding_wh) =
            exchange(&parked_holder, &author, None, &[bind_fact], &withheld);
        assert!(
            reply_wh.uncollected_differing.contains_key(DB),
            "D14b/D38: real ask hash differs for withheld/declined mark"
        );
        assert_eq!(
            finding_wh.asker_lacks.len(),
            1,
            "D14b/D38: withheld/declined mark ends parked excuse end-to-end"
        );
        assert_eq!(finding_wh.asker_lacks[0].fact, bind_fact);
        assert!(finding_wh.asker_lacks[0].parked_excuse_ended);
        assert!(!finding_wh.peer_lacks_uncollected);

        // 4. Parked logical collection drop also honors `PassedMarks` in `drops_in_range` end-to-end.
        {
            let (drop_author, _da2) = open_engine();
            let (drop_parked, _dp2) = open_engine();
            let c = drop_author.create_collection(DB, ORDERS).unwrap();
            drop_author.insert(&c, doc! { "_id": 1 }).unwrap();
            let _s = drop_author
                .create_stage(DB, STAGE, MergePolicy::Document, future_deadline())
                .unwrap();
            assert!(drop_author.drop_collection(DB, ORDERS).unwrap());
            let other2 = drop_author.create_collection(DB, "other2").unwrap();
            drop_author.insert(&other2, doc! { "_id": 7 }).unwrap();

            let entries2 = all_entries(&drop_author);
            let drop_entry =
                entries2.iter().find(|e| e.kind == OpKind::DropCollection).unwrap().clone();
            let without_drop: Vec<OplogEntry> =
                entries2.iter().filter(|e| e.stamp != drop_entry.stamp).cloned().collect();
            drop_parked.apply_batch(&without_drop).unwrap();
            drop_parked.apply_batch(std::slice::from_ref(&drop_entry)).unwrap();

            let low = Hlc::new(1, 0);
            drop_author.test_set_tombstone_horizon(low).unwrap();
            drop_parked.test_set_tombstone_horizon(low).unwrap();
            {
                let txn = drop_parked.db().begin_read().unwrap();
                assert!(
                    register::is_parked(&txn, &drop_entry.stamp).unwrap(),
                    "premise: logical drop is parked on drop_parked"
                );
            }

            let drop_fact = RegisterFact {
                name_id: CollectionId::derive(DB, ORDERS),
                stamp: drop_entry.stamp,
                kind: RegisterFactKind::CollectionDrop,
            };
            // Excused: drop hashes agree, silent.
            let (_a1, r1, f1) =
                exchange(&drop_parked, &drop_author, None, &[], &PassedMarks::default());
            assert_eq!(
                r1.drops,
                DropCompareReply::Compared { differing: Default::default() },
                "parked logical drop excused -> drop hashes agree"
            );
            assert!(f1.asker_lacks.is_empty());

            // Passed mark: drop hashes differ and CollectionDrop is reported with parked_excuse_ended.
            let mut drop_passed = PassedMarks::default();
            drop_passed.walked_past.observe(drop_entry.stamp);
            let (_a2, r2, f2) =
                exchange(&drop_parked, &drop_author, None, &[drop_fact], &drop_passed);
            assert!(
                matches!(&r2.drops, DropCompareReply::Compared { differing } if differing.contains_key(DB)),
                "parked logical drop past PassedMarks -> drop hashes differ"
            );
            assert!(
                f2.asker_lacks.iter().any(|m| m.fact == drop_fact && m.parked_excuse_ended),
                "parked logical drop past PassedMarks reported missing with parked_excuse_ended"
            );
        }
    }

    /// D2: Healthy contacts (including one side ahead of the other, and a member joined by
    /// whole-database snapshot pages after a drop, a recreation, and a second drop of one name)
    /// produce equal hashes and zero findings.
    #[test]
    fn d2_healthy_contacts_and_joiner_after_drop_recreate_drop_are_silent() {
        let (a, _da) = open_engine();
        let (b, _db) = open_engine();
        let (joiner, _dj) = open_engine();

        let col = a.create_collection(DB, ORDERS).unwrap();
        a.insert(&col, doc! { "_id": 1 }).unwrap();
        let _stage = a.create_stage(DB, STAGE, MergePolicy::Document, future_deadline()).unwrap();
        let _bind = bind_stage(&a, DB, ORDERS, STAGE);
        sync_window(&b, &a);

        // A performs drop -> recreate -> drop while B has not seen them yet.
        assert!(a.drop_collection(DB, ORDERS).unwrap());
        let recreated = a.create_collection(DB, ORDERS).unwrap();
        a.insert(&recreated, doc! { "_id": 2 }).unwrap();
        assert!(a.drop_collection(DB, ORDERS).unwrap());

        // Contact while B has not yet heard the drop/recreate/drop: cut excludes them -> EQUAL.
        let (ask_lag, reply_lag, finding_lag) =
            exchange(&b, &a, None, &[], &PassedMarks::default());
        assert!(!ask_lag.hashes.is_empty(), "premise: examined non-empty hashes");
        assert!(reply_lag.uncollected_differing.is_empty());
        assert_eq!(reply_lag.drops, DropCompareReply::Compared { differing: Default::default() });
        assert!(finding_lag.asker_lacks.is_empty());
        assert!(!finding_lag.peer_lacks_uncollected && !finding_lag.peer_lacks_drops);

        // Bring B level, then join a fresh member by whole-database pages AFTER drop+recreate+drop.
        sync_window(&b, &a);
        pull_whole(&joiner, &a);

        for (lhs, rhs, label) in
            [(&joiner, &a, "joiner->A"), (&a, &joiner, "A->joiner"), (&joiner, &b, "joiner->B")]
        {
            let known_peer_h = rhs.tombstone_horizon().unwrap();
            let (ask, reply, finding) =
                exchange(lhs, rhs, known_peer_h, &[], &PassedMarks::default());
            assert!(!ask.hashes.is_empty(), "{label}: premise non-empty hashes");
            assert!(
                reply.uncollected_differing.is_empty(),
                "{label}: uncollected hashes equal after drop+recreate+drop join: {:?}",
                reply.uncollected_differing
            );
            assert_eq!(
                reply.drops,
                DropCompareReply::Compared { differing: Default::default() },
                "{label}: drop hashes equal after drop+recreate+drop join"
            );
            assert!(finding.asker_lacks.is_empty(), "{label}: no finding");
            assert!(!finding.peer_lacks_uncollected && !finding.peer_lacks_drops);
        }
    }

    /// D2b: A stage creation is in flight to one member, so a drop of the name is logical on
    /// holder A and plain on peer B; both uncollected and drop fact hashes are EQUAL and nothing
    /// is paged in either direction.
    #[test]
    fn d2b_stage_creation_in_flight_logical_vs_plain_drop_hashes_equal() {
        let (a, _da) = open_engine();
        let (b, _db) = open_engine();
        let (dropper, _dd) = open_engine();

        // Both A and B hold plain `orders`.
        let c = dropper.create_collection(DB, ORDERS).unwrap();
        dropper.insert(&c, doc! { "_id": 1 }).unwrap();
        sync_window(&a, &dropper);
        sync_window(&b, &dropper);

        // A creates stage S locally (so A holds stage S; B has NOT received stage S yet).
        let _s = a.create_stage(DB, STAGE, MergePolicy::Document, future_deadline()).unwrap();
        // Dropper (who does not know about S) drops `orders` at a stamp above S.
        std::thread::sleep(std::time::Duration::from_millis(5));
        assert!(dropper.drop_collection(DB, ORDERS).unwrap());
        let drop_entry =
            all_entries(&dropper).into_iter().find(|e| e.kind == OpKind::DropCollection).unwrap();
        let dropper_vv = dropper.version_vector().unwrap();

        // Deliver the drop to both A (logical drop!) and B (plain drop!).
        apply_in_window(&a, std::slice::from_ref(&drop_entry), &dropper_vv);
        apply_in_window(&b, std::slice::from_ref(&drop_entry), &dropper_vv);

        // Premises: A has a REGISTER_DROPS row for the drop; B has a DROP_FACTS row and NO stage row.
        {
            let txn_a = a.db().begin_read().unwrap();
            let reg_drops_a = ended_marks::all_register_drops_read(&txn_a).unwrap();
            assert!(
                reg_drops_a.iter().any(|(id, st, kind)| {
                    *id == CollectionId::derive(DB, ORDERS)
                        && *st == drop_entry.stamp
                        && *kind == ended_marks::KIND_DROP
                }),
                "premise: drop is logical (in REGISTER_DROPS) on A"
            );
            let txn_b = b.db().begin_read().unwrap();
            assert!(
                ended_marks::all_register_drops_read(&txn_b).unwrap().is_empty(),
                "premise: drop is plain (no REGISTER_DROPS) on B"
            );
            assert!(
                ended_marks::has_fact_read(
                    &txn_b,
                    CollectionId::derive(DB, ORDERS),
                    &drop_entry.stamp
                )
                .unwrap(),
                "premise: drop is in DROP_FACTS on B"
            );
        }

        // Compare in both directions: cut covers dropper's drop, NOT A's stage creation.
        // Align horizons below drop_entry so the drop part is actively compared (not NotCompared).
        let low = Hlc::new(1, 0);
        a.test_set_tombstone_horizon(low).unwrap();
        b.test_set_tombstone_horizon(low).unwrap();
        for (lhs, rhs, label) in [(&a, &b, "A->B"), (&b, &a, "B->A")] {
            let (ask, reply, finding) = exchange(lhs, rhs, None, &[], &PassedMarks::default());
            assert!(
                ask.cut.get(drop_entry.stamp.origin()) >= drop_entry.stamp.hlc,
                "{label}: premise cut covers the drop"
            );
            assert!(
                ask.hashes.contains_key(DB),
                "{label}: premise DB hash is present (drop is in range)"
            );
            assert!(
                reply.uncollected_differing.is_empty(),
                "{label}: D2b uncollected hashes must be equal"
            );
            assert_eq!(
                reply.drops,
                DropCompareReply::Compared { differing: Default::default() },
                "{label}: D2b drop hashes must be equal even though drop is logical on A and plain on B"
            );
            assert!(finding.asker_lacks.is_empty());
            assert!(!finding.peer_lacks_uncollected && !finding.peer_lacks_drops);
        }
    }

    /// D2c: One author A creates `x` and writes, creates stage `S` of `x`, binds `S` at `B`, and
    /// drops the database at `D > B`. `H` takes all of A's entries; `N` takes all except `B`;
    /// `N'` takes all. Every premise is asserted; `B` is the ONLY difference; `N` vs `H` lists
    /// `B` and `N'` vs `H` is silent.
    #[test]
    fn d2c_dead_binding_under_database_drop_is_still_compared_and_found() {
        let (author, _da) = open_engine();
        let (h, _dh) = open_engine();
        let (n, _dn) = open_engine();
        let (n_prime, _dnp) = open_engine();

        let col = author.create_collection(DB, ORDERS).unwrap();
        author.insert(&col, doc! { "_id": 1 }).unwrap();
        let _stage =
            author.create_stage(DB, STAGE, MergePolicy::Document, future_deadline()).unwrap();
        let bind_stamp = bind_stage(&author, DB, ORDERS, STAGE);
        assert!(author.drop_database(DB).unwrap());
        let db_drop_stamp = all_entries(&author)
            .into_iter()
            .find(|e| e.kind == OpKind::DropCollection && e.collection == database_drop_id(DB))
            .unwrap()
            .stamp;
        assert!(db_drop_stamp > bind_stamp, "premise: D > B");

        let entries = all_entries(&author);
        let author_vv = author.version_vector().unwrap();

        // H and N' take all entries; N takes all except the binding at B.
        apply_in_window(&h, &entries, &author_vv);
        apply_in_window(&n_prime, &entries, &author_vv);
        let without_bind: Vec<OplogEntry> =
            entries.iter().filter(|e| e.stamp != bind_stamp).cloned().collect();
        apply_in_window(&n, &without_bind, &author_vv);

        let logical_id = CollectionId::derive(DB, ORDERS);
        let bind_fact = RegisterFact {
            name_id: logical_id,
            stamp: bind_stamp,
            kind: RegisterFactKind::Binding,
        };

        // Assert ALL D2c premises explicitly!
        {
            let txn_h = h.db().begin_read().unwrap();
            let snap_h = register::detector_read_snapshot(&txn_h).unwrap();
            assert!(
                snap_h.events.iter().any(|(id, st, ev, parked)| {
                    *id == logical_id
                        && *st == bind_stamp
                        && matches!(ev, kimmy_core::RegisterEvent::Bind { .. })
                        && !*parked
                }),
                "D2c premise: H holds REGISTER row at B and no parked row after D"
            );
            assert!(
                !snap_h.events.iter().any(|(_, st, _, parked)| *st == bind_stamp && *parked),
                "D2c premise: H holds no parked row at B"
            );

            let txn_n = n.db().begin_read().unwrap();
            let snap_n = register::detector_read_snapshot(&txn_n).unwrap();
            assert!(
                !snap_n.events.iter().any(|(_, st, _, _)| *st == bind_stamp),
                "D2c premise: N holds no row at B in REGISTER or REGISTER_INFO"
            );
            assert!(
                snap_n.stages.iter().any(|s| s.db == DB && s.physical == STAGE),
                "D2c premise: N holds S's stage row"
            );
            assert!(
                ended_marks::has_fact_read(&txn_n, database_drop_id(DB), &db_drop_stamp).unwrap(),
                "D2c premise: N holds the database's drop fact D"
            );
            assert!(
                n.witnessed_vector().unwrap().get(bind_stamp.origin()) >= bind_stamp.hlc,
                "D2c premise: N's witnessed vector for A is at or above B"
            );

            // On H and N alike, the register function holds S dead at D.
            for (eng, label) in [(&h, "H"), (&n, "N")] {
                let wtxn = eng.begin_write(WriterHolder::Ddl).unwrap();
                let (ans, _, _) = ended_marks::fold_of_what_is_held(&wtxn, DB, ORDERS).unwrap();
                wtxn.abort().unwrap();
                assert_eq!(
                    ans.dead.get(STAGE).copied(),
                    Some(db_drop_stamp),
                    "D2c premise: on {label} the function holds S dead at D"
                );
            }

            // B is the ONLY difference in what D compares (drop facts, register drop rows, stage rows equal).
            assert_eq!(
                ended_marks::all_drop_facts_read(&txn_h).unwrap(),
                ended_marks::all_drop_facts_read(&txn_n).unwrap(),
                "D2c premise: drop facts equal on H and N"
            );
            assert_eq!(
                ended_marks::all_register_drops_read(&txn_h).unwrap(),
                ended_marks::all_register_drops_read(&txn_n).unwrap(),
                "D2c premise: register drop rows equal on H and N"
            );
            assert_eq!(
                snap_h.stages.len(),
                snap_n.stages.len(),
                "D2c premise: stage rows equal on H and N"
            );
        }

        // N against H: B is listed and asker_lacks == [B]; drops equal.
        let (_ask_nh, reply_nh, finding_nh) =
            exchange(&n, &h, None, &[bind_fact], &PassedMarks::default());
        assert_eq!(reply_nh.drops, DropCompareReply::Compared { differing: Default::default() });
        assert_eq!(reply_nh.fact_answers, vec![RegisterFactAnswer::RecordedUnparked]);
        assert_eq!(finding_nh.asker_lacks.len(), 1);
        assert_eq!(finding_nh.asker_lacks[0].fact, bind_fact);
        assert!(!finding_nh.asker_lacks[0].parked_on_peer);

        // N' against H: silent.
        let (_ask_np, reply_np, finding_np) =
            exchange(&n_prime, &h, None, &[bind_fact], &PassedMarks::default());
        assert!(reply_np.uncollected_differing.is_empty());
        assert_eq!(reply_np.drops, DropCompareReply::Compared { differing: Default::default() });
        assert!(finding_np.asker_lacks.is_empty());
    }

    /// D2e: Two members with the same stage creations, where one member took the stage creation
    /// as history (Leg 1: refused by database drop; Leg 2: refused by stage's own tombstone).
    /// Fact hashes are EQUAL and nothing is paged.
    #[test]
    fn d2e_stage_creation_taken_as_history_leaves_stage_row_and_hashes_equal() {
        // Leg 1: refused by database drop.
        {
            let (author, _da) = open_engine();
            let (live_order, _dl) = open_engine();
            let (history_order, _dh) = open_engine();

            let _stage =
                author.create_stage(DB, STAGE, MergePolicy::Document, future_deadline()).unwrap();
            let db_drop = author.drop_database(DB).unwrap();
            let entries = all_entries(&author);
            let author_vv = author.version_vector().unwrap();

            // live_order takes stage then db drop.
            apply_in_window(&live_order, &entries, &author_vv);

            // history_order takes db drop FIRST, then stage creation (refused as history).
            let mut reversed = entries.clone();
            reversed.reverse();
            apply_in_window(&history_order, &reversed, &author_vv);

            assert!(
                history_order.get_collection(DB, STAGE).is_err(),
                "D2e leg 1 premise: stage is not standing on history_order"
            );
            {
                let txn = history_order.db().begin_read().unwrap();
                let snap = register::detector_read_snapshot(&txn).unwrap();
                assert!(
                    snap.stages.iter().any(|s| s.db == DB && s.physical == STAGE),
                    "D2e leg 1 premise: history-taken stage creation still left a REGISTER_STAGES row"
                );
            }
            let _ = db_drop;
            let (_ask, reply, finding) =
                exchange(&history_order, &live_order, None, &[], &PassedMarks::default());
            assert!(reply.uncollected_differing.is_empty(), "D2e leg 1: uncollected hashes equal");
            assert_eq!(
                reply.drops,
                DropCompareReply::Compared { differing: Default::default() },
                "D2e leg 1: drop hashes equal"
            );
            assert!(finding.asker_lacks.is_empty());
        }

        // Leg 2: refused by stage's own tombstone.
        {
            let (live_order, _dl) = open_engine();
            let (history_order, _dh) = open_engine();
            let origin_node = NodeId::from_bytes([0x42; 16]);
            let epoch = Epoch::ZERO;
            let base = now_ms();
            let s_stamp = Stamp::new(Hlc::new(base, 0), origin_node, epoch);
            let drop_stamp = Stamp::new(Hlc::new(base + 10, 0), origin_node, epoch);

            let stage_e = stage_create_entry(DB, STAGE, s_stamp, future_deadline());
            let drop_e = col_drop_entry(DB, STAGE, drop_stamp);
            let mut vv = VersionVector::new();
            vv.observe(drop_stamp);

            // live_order takes stage creation then stage drop.
            apply_in_window(&live_order, &[stage_e.clone(), drop_e.clone()], &vv);
            // history_order takes stage drop FIRST, then stage creation (ended_as_history).
            apply_in_window(&history_order, &[drop_e, stage_e], &vv);

            assert!(
                history_order.get_collection(DB, STAGE).is_err(),
                "D2e leg 2 premise: stage is not standing on history_order"
            );
            {
                let txn = history_order.db().begin_read().unwrap();
                let snap = register::detector_read_snapshot(&txn).unwrap();
                assert!(
                    snap.stages.iter().any(|s| s.db == DB && s.physical == STAGE),
                    "D2e leg 2 premise: tombstone-refused stage creation left a REGISTER_STAGES row"
                );
            }
            let (_ask, reply, finding) =
                exchange(&history_order, &live_order, None, &[], &PassedMarks::default());
            assert!(reply.uncollected_differing.is_empty(), "D2e leg 2: uncollected hashes equal");
            assert_eq!(
                reply.drops,
                DropCompareReply::Compared { differing: Default::default() },
                "D2e leg 2: drop hashes equal"
            );
            assert!(finding.asker_lacks.is_empty());
        }
    }

    /// D20: A lost logical drop and a lost recreation (in place of a binding) are each found in
    /// `asker_lacks` and answered `RecordedUnparked` by the holder.
    #[test]
    fn d20_lost_logical_drop_and_lost_recreation_are_found() {
        let (author, _da) = open_engine();
        let (holder, _dh) = open_engine();
        let (missing_drop, _dmd) = open_engine();
        let (missing_recreate, _dmr) = open_engine();

        let col = author.create_collection(DB, ORDERS).unwrap();
        author.insert(&col, doc! { "_id": 1 }).unwrap();
        let _stage =
            author.create_stage(DB, STAGE, MergePolicy::Document, future_deadline()).unwrap();
        let _bind = bind_stage(&author, DB, ORDERS, STAGE);
        assert!(author.drop_collection(DB, ORDERS).unwrap());
        let recreated = author.create_collection(DB, ORDERS).unwrap();
        author.insert(&recreated, doc! { "_id": 2 }).unwrap();

        let entries = all_entries(&author);
        let author_vv = author.version_vector().unwrap();
        let logical_drop_entry = entries
            .iter()
            .find(|e| {
                e.kind == OpKind::DropCollection && e.collection == CollectionId::derive(DB, ORDERS)
            })
            .unwrap()
            .clone();
        let recreate_entry = entries
            .iter()
            .find(|e| {
                e.kind == OpKind::CreateCollection
                    && e.body.as_deref().is_some_and(|b| {
                        bson::deserialize_from_slice::<CollectionCreate>(b).ok().is_some_and(|c| {
                            kimmy_core::logical_of_recreation(&c.name) == Some(ORDERS)
                        })
                    })
            })
            .unwrap()
            .clone();

        apply_in_window(&holder, &entries, &author_vv);

        // 1. Missing logical drop:
        let without_drop: Vec<OplogEntry> =
            entries.iter().filter(|e| e.stamp != logical_drop_entry.stamp).cloned().collect();
        apply_in_window(&missing_drop, &without_drop, &author_vv);

        let drop_fact = RegisterFact {
            name_id: CollectionId::derive(DB, ORDERS),
            stamp: logical_drop_entry.stamp,
            kind: RegisterFactKind::CollectionDrop,
        };
        let reg_drop_fact = RegisterFact {
            name_id: CollectionId::derive(DB, ORDERS),
            stamp: logical_drop_entry.stamp,
            kind: RegisterFactKind::RegisterDrop(RegisterDropKind::Drop),
        };
        let (_ask_d, reply_d, finding_d) = exchange(
            &missing_drop,
            &holder,
            None,
            &[drop_fact, reg_drop_fact],
            &PassedMarks::default(),
        );
        assert_eq!(
            reply_d.fact_answers,
            vec![RegisterFactAnswer::RecordedUnparked, RegisterFactAnswer::RecordedUnparked]
        );
        assert!(
            finding_d.asker_lacks.iter().any(|m| m.fact == drop_fact),
            "D20: lost logical drop found in drops part"
        );
        assert!(
            finding_d.asker_lacks.iter().any(|m| m.fact == reg_drop_fact),
            "D20: lost logical drop also found in uncollected register drops"
        );

        // 2. Missing recreation:
        let without_recreate: Vec<OplogEntry> = entries
            .iter()
            .filter(|e| {
                e.stamp != recreate_entry.stamp && e.collection != recreate_entry.collection
            })
            .cloned()
            .collect();
        apply_in_window(&missing_recreate, &without_recreate, &author_vv);

        let recreate_fact = RegisterFact {
            name_id: CollectionId::derive(DB, ORDERS),
            stamp: recreate_entry.stamp,
            kind: RegisterFactKind::Recreation,
        };
        let (_ask_r, reply_r, finding_r) =
            exchange(&missing_recreate, &holder, None, &[recreate_fact], &PassedMarks::default());
        assert_eq!(reply_r.fact_answers, vec![RegisterFactAnswer::RecordedUnparked]);
        assert!(
            finding_r.asker_lacks.iter().any(|m| m.fact == recreate_fact),
            "D20: lost recreation found"
        );
    }

    /// D33, D34, D35: A lost binding older than every member's horizon (D33), after a reopen on a
    /// new build that raises the horizon above the binding (D34), and after adopting a higher
    /// horizon from a newer member's whole pull (D35) is STILL found in every case.
    #[test]
    fn d33_d34_d35_old_binding_above_or_below_horizon_is_always_found() {
        let (author, _da) = open_engine();
        let (holder, _dh) = open_engine();
        let poisoned_dir = tempfile::tempdir().unwrap();
        let poisoned_path = poisoned_dir.path().join("kimmy.redb");
        let poisoned = Engine::open(&poisoned_path).unwrap();

        let col = author.create_collection(DB, ORDERS).unwrap();
        author.insert(&col, doc! { "_id": 1 }).unwrap();
        let _stage =
            author.create_stage(DB, STAGE, MergePolicy::Document, future_deadline()).unwrap();
        let bind_stamp = bind_stage(&author, DB, ORDERS, STAGE);
        let entries = all_entries(&author);
        let author_vv = author.version_vector().unwrap();

        apply_in_window(&holder, &entries, &author_vv);
        let without_bind: Vec<OplogEntry> =
            entries.iter().filter(|e| e.stamp != bind_stamp).cloned().collect();
        apply_in_window(&poisoned, &without_bind, &author_vv);

        let bind_fact = RegisterFact {
            name_id: CollectionId::derive(DB, ORDERS),
            stamp: bind_stamp,
            kind: RegisterFactKind::Binding,
        };

        // D33: Both members' horizons raised far above bind_stamp.
        let high_horizon = Hlc::new(bind_stamp.hlc.wall_ms + 100_000, 0);
        holder.test_set_tombstone_horizon(high_horizon).unwrap();
        poisoned.test_set_tombstone_horizon(high_horizon).unwrap();
        let (ask33, _reply33, finding33) =
            exchange(&poisoned, &holder, None, &[bind_fact], &PassedMarks::default());
        assert!(
            ask33.drop_bound.is_some_and(|b| b > bind_stamp.hlc),
            "D33 premise: drop_bound is above bind_stamp"
        );
        assert!(
            finding33.asker_lacks.iter().any(|m| m.fact == bind_fact),
            "D33: old binding below horizon is still found"
        );

        // D34: Reopen poisoned on a different build so open resets horizon to start time (> bind_stamp).
        drop(poisoned);
        std::thread::sleep(std::time::Duration::from_millis(5));
        let other_build =
            BuildVersions { written_by: "0.99.0-test-reopen".to_string(), ..BuildVersions::ours() };
        let reopened = Engine::open_as(&poisoned_path, None, &other_build).unwrap();
        assert!(
            reopened.tombstone_horizon().unwrap().is_some_and(|h| h > bind_stamp.hlc),
            "D34 premise: reopen reset horizon above bind_stamp"
        );
        let (_ask34, _reply34, finding34) =
            exchange(&reopened, &holder, None, &[bind_fact], &PassedMarks::default());
        assert!(
            finding34.asker_lacks.iter().any(|m| m.fact == bind_fact),
            "D34: binding below post-reopen horizon is still found"
        );

        // D35: Fresh member with a higher (non-future) horizon; poisoned2 adopts that horizon via
        // whole pull, then still finds bind_stamp against holder.
        std::thread::sleep(std::time::Duration::from_millis(10));
        let (newer, _dn) = open_engine();
        let adopted_horizon = Hlc::new(bind_stamp.hlc.wall_ms + 5, 0);
        newer.test_set_tombstone_horizon(adopted_horizon).unwrap();
        let (poisoned2, _dp2) = open_engine();
        apply_in_window(&poisoned2, &without_bind, &author_vv);
        // Set poisoned2 horizon lower first, then adopt newer's horizon via whole pull.
        poisoned2.test_set_tombstone_horizon(Hlc::new(1, 0)).unwrap();
        pull_whole(&poisoned2, &newer);
        assert!(
            poisoned2.tombstone_horizon().unwrap().is_some_and(|h| h >= adopted_horizon),
            "D35 premise: poisoned2 adopted higher horizon from whole pull"
        );
        let (_ask35, _reply35, finding35) =
            exchange(&poisoned2, &holder, None, &[bind_fact], &PassedMarks::default());
        assert!(
            finding35.asker_lacks.iter().any(|m| m.fact == bind_fact),
            "D35: binding below adopted horizon is still found"
        );
    }

    /// D36 (storage half): When the peer's horizon has moved above the ask's drop bound, the
    /// drop part answers `NotCompared { peer_horizon }` while a lost binding is STILL found in
    /// the exact same contact; the next contact with the updated peer horizon compares drops.
    #[test]
    fn d36_moved_peer_horizon_leaves_drops_not_compared_while_uncollected_still_finds_binding() {
        let (author, _da) = open_engine();
        let (holder, _dh) = open_engine();
        let (poisoned, _dp) = open_engine();

        let col = author.create_collection(DB, ORDERS).unwrap();
        author.insert(&col, doc! { "_id": 1 }).unwrap();
        let _stage =
            author.create_stage(DB, STAGE, MergePolicy::Document, future_deadline()).unwrap();
        let bind_stamp = bind_stage(&author, DB, ORDERS, STAGE);
        let entries = all_entries(&author);
        let author_vv = author.version_vector().unwrap();

        apply_in_window(&holder, &entries, &author_vv);
        let without_bind: Vec<OplogEntry> =
            entries.iter().filter(|e| e.stamp != bind_stamp).cloned().collect();
        apply_in_window(&poisoned, &without_bind, &author_vv);

        // Holder's horizon is strictly above poisoned's horizon.
        let low = Hlc::new(1_000, 0);
        let high = Hlc::new(bind_stamp.hlc.wall_ms + 50_000, 0);
        poisoned.test_set_tombstone_horizon(low).unwrap();
        holder.test_set_tombstone_horizon(high).unwrap();

        let bind_fact = RegisterFact {
            name_id: CollectionId::derive(DB, ORDERS),
            stamp: bind_stamp,
            kind: RegisterFactKind::Binding,
        };

        // Contact 1: known_peer_horizon = None -> drop_bound = low < high.
        let (_ask1, reply1, finding1) =
            exchange(&poisoned, &holder, None, &[bind_fact], &PassedMarks::default());
        assert_eq!(
            reply1.drops,
            DropCompareReply::NotCompared { peer_horizon: high },
            "D36: drop part answers NotCompared with peer's horizon"
        );
        assert_eq!(finding1.peer_horizon_not_compared, Some(high));
        assert!(
            finding1.asker_lacks.iter().any(|m| m.fact == bind_fact),
            "D36: lost binding is STILL found in the same contact"
        );
        assert!(!finding1.peer_lacks_drops);

        // Contact 2: asker passes known_peer_horizon = Some(high) -> drops ARE compared now.
        let (_ask2, reply2, finding2) =
            exchange(&poisoned, &holder, Some(high), &[bind_fact], &PassedMarks::default());
        assert_eq!(
            reply2.drops,
            DropCompareReply::Compared { differing: Default::default() },
            "D36: second contact with updated peer horizon compares drops"
        );
        assert_eq!(finding2.peer_horizon_not_compared, None);
        assert!(finding2.asker_lacks.iter().any(|m| m.fact == bind_fact));
    }

    /// D42 (storage half): A member lacking a `REGISTER_DROPS` row whose plain drop fact every
    /// member has collected (and whose horizon is above the drop) is found at any age.
    #[test]
    fn d42_missing_register_drop_row_found_at_any_age_after_plain_fact_collected() {
        let (author, _da) = open_engine();
        let (holder, _dh) = open_engine();
        let (poisoned, _dp) = open_engine();

        let col = author.create_collection(DB, ORDERS).unwrap();
        author.insert(&col, doc! { "_id": 1 }).unwrap();
        let _stage =
            author.create_stage(DB, STAGE, MergePolicy::Document, future_deadline()).unwrap();
        assert!(author.drop_collection(DB, ORDERS).unwrap());

        let entries = all_entries(&author);
        let author_vv = author.version_vector().unwrap();
        let drop_stamp = entries.iter().find(|e| e.kind == OpKind::DropCollection).unwrap().stamp;
        let logical_id = CollectionId::derive(DB, ORDERS);

        apply_in_window(&holder, &entries, &author_vv);
        apply_in_window(&poisoned, &entries, &author_vv);

        // Collect DROP_FACTS below cutoff and raise tombstone_horizon above drop_stamp on both.
        let cutoff = Hlc::new(drop_stamp.hlc.wall_ms + 50_000, 0);
        collect_drops_below(&holder, logical_id, cutoff);
        collect_drops_below(&poisoned, logical_id, cutoff);

        // Hand-remove ONLY the REGISTER_DROPS row on poisoned.
        {
            let txn = poisoned.begin_write(WriterHolder::Ddl).unwrap();
            assert!(
                ended_marks::remove_register_drop_for_test(&txn, logical_id, &drop_stamp).unwrap(),
                "D42 premise: poisoned held the register drop row before removal"
            );
            txn.commit().unwrap();
        }
        // Assert premises: DROP_FACTS empty on both, horizon > drop_stamp on both.
        for eng in [&holder, &poisoned] {
            let txn = eng.db().begin_read().unwrap();
            assert!(
                !ended_marks::has_fact_read(&txn, logical_id, &drop_stamp).unwrap(),
                "D42 premise: plain drop fact collected"
            );
            assert!(eng.tombstone_horizon().unwrap().is_some_and(|h| h > drop_stamp.hlc));
        }

        let reg_drop_fact = RegisterFact {
            name_id: logical_id,
            stamp: drop_stamp,
            kind: RegisterFactKind::RegisterDrop(RegisterDropKind::Drop),
        };
        let (_ask, reply, finding) =
            exchange(&poisoned, &holder, None, &[reg_drop_fact], &PassedMarks::default());
        assert_eq!(
            reply.drops,
            DropCompareReply::Compared { differing: Default::default() },
            "D42: drop part is equal because drop is below horizon"
        );
        assert_eq!(reply.fact_answers, vec![RegisterFactAnswer::RecordedUnparked]);
        assert_eq!(finding.asker_lacks.len(), 1);
        assert_eq!(finding.asker_lacks[0].fact, reg_drop_fact);
    }

    /// D42b: A healthy peer whose vector covers a drop and NOT yet the stage that makes it a
    /// register event produces NO finding (the register drop row is counted only when BOTH the
    /// drop and a stage row that makes it an event are at or below the cut).
    #[test]
    fn d42b_register_drop_row_requires_both_drop_and_stage_creation_at_or_below_cut() {
        let (holder, _dh) = open_engine();
        let (peer, _dp) = open_engine();
        let (dropper, _dd) = open_engine();

        let col = dropper.create_collection(DB, ORDERS).unwrap();
        dropper.insert(&col, doc! { "_id": 1 }).unwrap();
        sync_window(&holder, &dropper);
        sync_window(&peer, &dropper);

        // Holder creates stage S locally (different origin from dropper).
        let _s = holder.create_stage(DB, STAGE, MergePolicy::Document, future_deadline()).unwrap();
        std::thread::sleep(std::time::Duration::from_millis(5));
        assert!(dropper.drop_collection(DB, ORDERS).unwrap());
        let drop_entry =
            all_entries(&dropper).into_iter().find(|e| e.kind == OpKind::DropCollection).unwrap();
        let dropper_vv = dropper.version_vector().unwrap();

        apply_in_window(&holder, std::slice::from_ref(&drop_entry), &dropper_vv);
        apply_in_window(&peer, std::slice::from_ref(&drop_entry), &dropper_vv);

        // Raise horizon above drop_stamp on both so only the uncollected part is in play.
        let cutoff = Hlc::new(drop_entry.stamp.hlc.wall_ms + 50_000, 0);
        collect_drops_below(&holder, CollectionId::derive(DB, ORDERS), cutoff);
        collect_drops_below(&peer, CollectionId::derive(DB, ORDERS), cutoff);

        // Premise: holder HAS the REGISTER_DROPS row, peer does NOT, and cut covers drop_entry but NOT stage.
        {
            let txn = holder.db().begin_read().unwrap();
            assert!(
                !ended_marks::all_register_drops_read(&txn).unwrap().is_empty(),
                "D42b premise: holder has REGISTER_DROPS row"
            );
        }

        for (lhs, rhs, label) in
            [(&peer, &holder, "peer->holder"), (&holder, &peer, "holder->peer")]
        {
            let (ask, reply, finding) = exchange(lhs, rhs, None, &[], &PassedMarks::default());
            assert!(
                ask.cut.get(drop_entry.stamp.origin()) >= drop_entry.stamp.hlc,
                "{label}: D42b premise cut covers the drop"
            );
            assert!(
                ask.cut.get(kimmy_core::Origin::new(holder.node_id(), holder.epoch())) == Hlc::ZERO,
                "{label}: D42b premise cut does NOT cover holder's stage creation"
            );
            assert!(
                reply.uncollected_differing.is_empty(),
                "{label}: D42b no finding when stage is above cut"
            );
            assert!(finding.asker_lacks.is_empty());
        }
    }

    /// D42c: Same-HLC tie where a collection drop is a register event ONLY because a database
    /// drop at its own HLC (sorting strictly below it) is one, while the only stage creation at
    /// that HLC sorts strictly above the collection drop (`db_drop < col_drop < stage.created`,
    /// all at HLC `T`). Two healthy members agree; one lacking the collection-drop row is found;
    /// a healthy peer behind the stage creation has no finding.
    #[test]
    fn d42c_same_hlc_database_drop_tie_counted_and_found() {
        let (h1, _d1) = open_engine();
        let (h2, _d2) = open_engine();
        let (poisoned, _dp) = open_engine();
        let (behind_stage, _db) = open_engine();

        // Three distinct origins ordered strictly: o1 < o2 < o3 at the EXACT same Hlc T.
        let t = Hlc::new(now_ms(), 0);
        let db_drop_stamp = Stamp::new(t, NodeId::from_bytes([1; 16]), Epoch::ZERO);
        let col_drop_stamp = Stamp::new(t, NodeId::from_bytes([2; 16]), Epoch::ZERO);
        let stage_stamp = Stamp::new(t, NodeId::from_bytes([3; 16]), Epoch::ZERO);
        assert!(db_drop_stamp < col_drop_stamp && col_drop_stamp < stage_stamp);
        assert_eq!(db_drop_stamp.hlc, col_drop_stamp.hlc);
        assert_eq!(col_drop_stamp.hlc, stage_stamp.hlc);

        let e_db = db_drop_entry(DB, db_drop_stamp);
        let e_col = col_drop_entry(DB, ORDERS, col_drop_stamp);
        let e_stage = stage_create_entry(DB, STAGE, stage_stamp, future_deadline());

        let mut full_vv = VersionVector::new();
        full_vv.observe(db_drop_stamp);
        full_vv.observe(col_drop_stamp);
        full_vv.observe(stage_stamp);

        // Apply in opposite orders on H1 vs H2.
        apply_in_window(&h1, &[e_db.clone(), e_col.clone(), e_stage.clone()], &full_vv);
        apply_in_window(&h2, &[e_stage.clone(), e_col.clone(), e_db.clone()], &full_vv);
        apply_in_window(&poisoned, &[e_db.clone(), e_col.clone(), e_stage.clone()], &full_vv);

        // behind_stage covers db_drop and col_drop, NOT stage_stamp.
        let mut no_stage_vv = VersionVector::new();
        no_stage_vv.observe(db_drop_stamp);
        no_stage_vv.observe(col_drop_stamp);
        apply_in_window(&behind_stage, &[e_db, e_col], &no_stage_vv);

        let logical_id = CollectionId::derive(DB, ORDERS);
        let cutoff = Hlc::new(t.wall_ms + 50_000, 0);
        for eng in [&h1, &h2, &poisoned, &behind_stage] {
            collect_drops_below(eng, logical_id, cutoff);
            collect_drops_below(eng, database_drop_id(DB), cutoff);
        }

        // Premises on H1 and H2: both hold DatabaseDrop@db_drop_stamp AND Drop@col_drop_stamp in
        // REGISTER_DROPS, and NO stage of `orders` has `stage.created < col_drop_stamp`.
        for (eng, label) in [(&h1, "H1"), (&h2, "H2")] {
            let txn = eng.db().begin_read().unwrap();
            let reg_drops: BTreeSet<(CollectionId, Stamp, u8)> =
                ended_marks::all_register_drops_read(&txn).unwrap().into_iter().collect();
            assert!(
                reg_drops.contains(&(logical_id, db_drop_stamp, ended_marks::KIND_DATABASE_DROP)),
                "D42c premise ({label}): DatabaseDrop row present"
            );
            assert!(
                reg_drops.contains(&(logical_id, col_drop_stamp, ended_marks::KIND_DROP)),
                "D42c premise ({label}): tie Drop row present"
            );
            let snap = register::detector_read_snapshot(&txn).unwrap();
            assert!(
                !snap.stages.iter().any(|s| s.meta.created < col_drop_stamp),
                "D42c premise ({label}): no stage created strictly below col_drop_stamp"
            );
        }

        // Healthy H1 vs H2: EQUAL.
        let (_ask_hh, reply_hh, finding_hh) =
            exchange(&h1, &h2, None, &[], &PassedMarks::default());
        assert!(reply_hh.uncollected_differing.is_empty(), "D42c: healthy pair equal");
        assert!(finding_hh.asker_lacks.is_empty());

        // Poisoned missing ONLY the tie Drop row in REGISTER_DROPS -> FOUND!
        {
            let txn = poisoned.begin_write(WriterHolder::Ddl).unwrap();
            assert!(
                ended_marks::remove_register_drop_for_test(&txn, logical_id, &col_drop_stamp)
                    .unwrap()
            );
            txn.commit().unwrap();
        }
        let tie_fact = RegisterFact {
            name_id: logical_id,
            stamp: col_drop_stamp,
            kind: RegisterFactKind::RegisterDrop(RegisterDropKind::Drop),
        };
        let (_ask_p, reply_p, finding_p) =
            exchange(&poisoned, &h1, None, &[tie_fact], &PassedMarks::default());
        assert_eq!(reply_p.fact_answers, vec![RegisterFactAnswer::RecordedUnparked]);
        assert_eq!(finding_p.asker_lacks.len(), 1, "D42c: missing tie drop row must be found");
        assert_eq!(finding_p.asker_lacks[0].fact, tie_fact);

        // Healthy peer behind stage_stamp: neither db_drop nor col_drop counted -> EQUAL.
        let (_ask_b, reply_b, finding_b) =
            exchange(&behind_stage, &h1, None, &[], &PassedMarks::default());
        assert!(
            reply_b.uncollected_differing.is_empty(),
            "D42c: peer behind stage sees neither row counted"
        );
        assert!(finding_b.asker_lacks.is_empty());
    }

    /// Ended marks (`by_floor`, `by_database`, `by_parent`, `by_register`) are NEVER recorded
    /// facts, and a peer's per-fact answer for a `CollectionDrop` is gated by its serving vector
    /// (`version_vector()`), NOT its witnessed vector (`witnessed_vector()`).
    #[test]
    fn ended_marks_not_recorded_facts_and_drop_answer_uses_serving_vector_not_witnessed() {
        // Part 1: Member holding ONLY `ENDED_MARKS` (`by_floor`, `by_database`, `by_parent`, `by_register`)
        // with NO `DROP_FACTS` row lacks the fact and answers `NotRecorded`.
        {
            let (holder, _dh) = open_engine();
            let (mark_only, _dm) = open_engine();

            let col = holder.create_collection(DB, ORDERS).unwrap();
            holder.insert(&col, doc! { "_id": 1 }).unwrap();
            sync_window(&mark_only, &holder);

            assert!(holder.drop_collection(DB, ORDERS).unwrap());
            let drop_entry = all_entries(&holder)
                .into_iter()
                .find(|e| e.kind == OpKind::DropCollection)
                .unwrap();
            let orders_id = CollectionId::derive(DB, ORDERS);
            let drop_fact = RegisterFact {
                name_id: orders_id,
                stamp: drop_entry.stamp,
                kind: RegisterFactKind::CollectionDrop,
            };

            // Give mark_only a witnessed vector past drop_entry.stamp and ONLY ENDED_MARKS (all 4 slots!).
            let after_stamp = Stamp::new(
                Hlc::new(drop_entry.stamp.hlc.wall_ms + 10, 0),
                drop_entry.stamp.node,
                drop_entry.stamp.epoch,
            );
            let dummy = dummy_write_entry(DB, "other_col", 1, after_stamp);
            let _ = mark_only.create_collection(DB, "other_col").unwrap();
            let mut vv = holder.version_vector().unwrap();
            vv.observe(after_stamp);
            apply_in_window(&mark_only, &[dummy], &vv);
            {
                let txn = mark_only.begin_write(WriterHolder::Ddl).unwrap();
                ended_marks::set_marks_for_test(&txn, orders_id, |m| {
                    m.by_floor = Some(drop_entry.stamp);
                    m.by_database = Some(drop_entry.stamp);
                    m.by_parent = Some(drop_entry.stamp);
                    m.by_register = Some(drop_entry.stamp);
                })
                .unwrap();
                txn.commit().unwrap();
            }
            // Lower horizons so drop_entry is strictly above drop_bound.
            let low = Hlc::new(1, 0);
            holder.test_set_tombstone_horizon(low).unwrap();
            mark_only.test_set_tombstone_horizon(low).unwrap();

            assert_eq!(
                mark_only.register_detector_answer_facts(&[drop_fact]).unwrap(),
                vec![RegisterFactAnswer::NotRecorded],
                "ended marks (including by_floor) must answer NotRecorded"
            );
            let (_ask, reply, finding) =
                exchange(&mark_only, &holder, None, &[drop_fact], &PassedMarks::default());
            assert_eq!(reply.fact_answers, vec![RegisterFactAnswer::RecordedUnparked]);
            assert_eq!(
                finding.asker_lacks.len(),
                1,
                "member holding only by_floor/ended marks lacks the drop fact"
            );
            assert_eq!(finding.asker_lacks[0].fact, drop_fact);
        }

        // Part 2: Drop per-fact answer & peer record eligibility read `version_vector()` (serving),
        // NOT `witnessed_vector()` (D30f storage coverage gate).
        {
            let (candidate, _dc) = open_engine();
            let orders_id = CollectionId::derive(DB, ORDERS);
            let foreign = NodeId::from_bytes([0x99; 16]);
            let drop_stamp = Stamp::new(Hlc::new(now_ms(), 0), foreign, Epoch::ZERO);
            let drop_fact = RegisterFact {
                name_id: orders_id,
                stamp: drop_stamp,
                kind: RegisterFactKind::CollectionDrop,
            };

            // Candidate records DROP_FACTS[(orders_id, drop_stamp)] AND witnesses drop_stamp
            // (in OPLOG_WITNESSED), while its serving vector (OPLOG_VERSIONS) does NOT cover drop_stamp!
            {
                let txn = candidate.begin_write(WriterHolder::Ddl).unwrap();
                ended_marks::set_fact_for_test(&txn, orders_id, &drop_stamp, Some((DB, ORDERS)))
                    .unwrap();
                txn.commit().unwrap();
            }
            // Raise ONLY witnessed_vector (via an entry witnessed and not appended — e.g. empty-body DDL).
            let empty_ddl = OplogEntry {
                stamp: drop_stamp,
                kind: OpKind::CreateCollection,
                collection: orders_id,
                doc_id: None,
                body: None,
                meta: None,
            };
            candidate.apply_batch(&[empty_ddl]).unwrap();

            let witnessed = candidate.witnessed_vector().unwrap();
            let serving = candidate.version_vector().unwrap();
            assert!(
                witnessed.get(drop_stamp.origin()) >= drop_stamp.hlc,
                "D30f gate premise: candidate's WITNESSED vector covers drop_stamp"
            );
            assert!(
                serving.get(drop_stamp.origin()) < drop_stamp.hlc,
                "D30f gate premise: candidate's SERVING vector does NOT cover drop_stamp"
            );

            assert!(
                !drop_covered_by_serving_vector(&drop_stamp, &serving),
                "shared coverage gate rejects drop above serving vector"
            );
            assert!(
                !fact_eligible_for_peer_record(&drop_fact, false, &serving),
                "peer record eligibility rejects drop above serving vector"
            );
            assert_eq!(
                candidate.register_detector_answer_facts(&[drop_fact]).unwrap(),
                vec![RegisterFactAnswer::NotRecorded],
                "per-fact answer must return NotRecorded when serving vector does not cover drop"
            );

            // Once serving vector covers drop_stamp (e.g. at a grant), it answers RecordedUnparked.
            let mut grant = VersionVector::new();
            grant.observe(drop_stamp);
            candidate.absorb_version_vector(&grant).unwrap();
            let serving_after = candidate.version_vector().unwrap();
            assert!(drop_covered_by_serving_vector(&drop_stamp, &serving_after));
            assert!(fact_eligible_for_peer_record(&drop_fact, false, &serving_after));
            assert_eq!(
                candidate.register_detector_answer_facts(&[drop_fact]).unwrap(),
                vec![RegisterFactAnswer::RecordedUnparked],
                "per-fact answer returns RecordedUnparked once serving vector covers drop"
            );
        }
    }

    /// A member holding a nameless `DROP_FACTS` row (`names: None`, bucketed under `""`) and a
    /// peer holding the exact same `(id, stamp)` with `names: Some(("app", "temp"))` (bucketed
    /// under `"app"`) must NOT raise a false `peer_lacks_drops` in either direction, while a real
    /// missing drop on a peer still reports `peer_lacks_drops == true`.
    #[test]
    fn nameless_drop_fact_bucket_split_does_not_raise_false_peer_lacks_drops() {
        let (named, _dn) = open_engine();
        let (nameless, _dl) = open_engine();
        let (missing, _dm) = open_engine();

        let scope = CollectionId::derive("app", "temp");
        let origin_node = NodeId::from_bytes([0x55; 16]);
        let drop_stamp = Stamp::new(Hlc::new(now_ms(), 0), origin_node, Epoch::ZERO);
        let witness_entry = OplogEntry {
            stamp: drop_stamp,
            kind: OpKind::CreateCollection,
            collection: scope,
            doc_id: None,
            body: None,
            meta: None,
        };

        // All three members witness `drop_stamp` and hold a low horizon below `drop_stamp`.
        let low = Hlc::new(1, 0);
        for eng in [&named, &nameless, &missing] {
            eng.apply_batch(std::slice::from_ref(&witness_entry)).unwrap();
            eng.test_set_tombstone_horizon(low).unwrap();
        }
        // `named` holds DROP_FACTS(scope, drop_stamp) with names = Some(("app", "temp")).
        {
            let txn = named.begin_write(WriterHolder::Ddl).unwrap();
            ended_marks::set_fact_for_test(&txn, scope, &drop_stamp, Some(("app", "temp")))
                .unwrap();
            txn.commit().unwrap();
        }
        // `nameless` holds the EXACT SAME DROP_FACTS(scope, drop_stamp) with names = None and no
        // local catalogue/register rows for "app".
        {
            let txn = nameless.begin_write(WriterHolder::Ddl).unwrap();
            ended_marks::set_fact_for_test(&txn, scope, &drop_stamp, None).unwrap();
            txn.commit().unwrap();
        }

        // Premise: DB buckets differ (`"app"` vs `""`), so drop hashes differ by bucket.
        for (lhs, rhs, label) in
            [(&named, &nameless, "named->nameless"), (&nameless, &named, "nameless->named")]
        {
            let (_ask, reply, finding) = exchange(lhs, rhs, None, &[], &PassedMarks::default());
            assert!(
                matches!(&reply.drops, DropCompareReply::Compared { differing } if !differing.is_empty()),
                "{label}: premise bucket split produces differing drop buckets"
            );
            assert!(finding.asker_lacks.is_empty(), "{label}: neither side lacks the drop");
            assert!(
                !finding.peer_lacks_drops,
                "{label}: identical drop fact under different DB buckets must NOT set peer_lacks_drops"
            );
        }

        // Control: `named` against `missing` (which genuinely lacks the drop) MUST set peer_lacks_drops = true.
        let (_ask_m, reply_m, finding_m) =
            exchange(&named, &missing, None, &[], &PassedMarks::default());
        assert!(
            matches!(&reply_m.drops, DropCompareReply::Compared { differing } if differing.contains_key("app")),
            "control premise: missing peer differs on app"
        );
        assert!(finding_m.asker_lacks.is_empty());
        assert!(
            finding_m.peer_lacks_drops,
            "control: genuinely missing drop on peer must set peer_lacks_drops = true"
        );
    }
}
