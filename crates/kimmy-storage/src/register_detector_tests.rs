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
    use redb::{ReadableDatabase, ReadableTable};

    use crate::ended_marks;
    use crate::engine::{Engine, WriterHolder};
    use crate::format::BuildVersions;
    use crate::register;
    use crate::register_detector::{
        DropCompareReply, PassedMarks, RegisterDetectorAsk, RegisterDetectorReplyWithState,
        RegisterDropKind, RegisterFact, RegisterFactAnswer, RegisterFactKind, RegisterStateDbHash,
        RegisterStateReply, drop_covered_by_serving_vector, fact_eligible_for_peer_record,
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

    /// Exchange peer-sync windows between `a` and `b` so member-local observations (such as
    /// `CollectionReplaced` minted on `BindCollection`) enter both witnessed vectors.
    fn sync_pair(a: &Engine, b: &Engine) {
        for (to, from) in [(a, b), (b, a)] {
            let mine = to.witnessed_vector().unwrap();
            let theirs = from.version_vector().unwrap();
            let window = from
                .entries_for_peer_holding(Hlc::ZERO, 100_000, Some(&mine), WalkScope::Background)
                .unwrap();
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
            assert!(outcome.unknown.is_none(), "unexpected unknown collection: {outcome:?}");
        }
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
                    indexes: Vec::new(),
                    validator_changed: None,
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
        let (_ask_rev, reply_rev, finding_rev) = exchange(
            &holder,
            &poisoned,
            poisoned.tombstone_horizon().unwrap(),
            &[bind_fact],
            &PassedMarks::default(),
        );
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

    /// D33, D34, D35 (post-compaction R1 contract): compactable register facts at or below
    /// `drop_bound` — after GC raises horizons above the binding (D33), after a reopen on a new
    /// build resets horizon above the binding (D34), or after adopting a higher horizon from a
    /// whole pull (D35) — are gated out of `uncollected` (`finding.asker_lacks` empty) while
    /// `RegisterStateDbHash` at equal cut still detects the visible-head divergence at any age.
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

        // D33: Both members' horizons raised far above bind_stamp -> fact detector gates
        // `bind_stamp <= drop_bound`, while equal-cut applied state hash still catches it.
        let high_horizon = Hlc::new(bind_stamp.hlc.wall_ms + 100_000, 0);
        author.test_set_tombstone_horizon(high_horizon).unwrap();
        holder.test_set_tombstone_horizon(high_horizon).unwrap();
        poisoned.test_set_tombstone_horizon(high_horizon).unwrap();
        let (ask33, reply33, finding33) =
            exchange(&poisoned, &holder, Some(high_horizon), &[bind_fact], &PassedMarks::default());
        assert!(
            ask33.drop_bound.is_some_and(|b| b > bind_stamp.hlc),
            "D33 premise: drop_bound is above bind_stamp"
        );
        assert!(
            finding33.asker_lacks.is_empty() && reply33.uncollected_differing.is_empty(),
            "D33 (R1): binding at/below drop_bound is gated out of uncollected"
        );
        let (_ask_s33, rep_s33) = exchange_with_state(&poisoned, &author);
        assert!(
            matches!(&rep_s33.state, RegisterStateReply::Compared(cmp) if cmp.differs == vec![DB.to_string()]),
            "D33 (R1): RegisterStateDbHash still detects missing visible head below horizon: {:?}",
            rep_s33.state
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
        let (_ask34, _reply34, finding34) = exchange(
            &reopened,
            &holder,
            holder.tombstone_horizon().unwrap(),
            &[bind_fact],
            &PassedMarks::default(),
        );
        assert!(
            finding34.asker_lacks.is_empty(),
            "D34 (R1): binding below post-reopen horizon is gated out of uncollected"
        );
        let (_ask_s34, rep_s34) = exchange_with_state(&reopened, &author);
        assert!(
            matches!(&rep_s34.state, RegisterStateReply::Compared(cmp) if cmp.differs == vec![DB.to_string()]),
            "D34 (R1): RegisterStateDbHash still detects missing visible head after reopen: {:?}",
            rep_s34.state
        );

        // D35: Fresh member with a higher (non-future) horizon; poisoned2 adopts that horizon via
        // whole pull, gating `bind_stamp <= adopted_horizon` while RegisterStateDbHash still detects it.
        std::thread::sleep(std::time::Duration::from_millis(10));
        let (newer, _dn) = open_engine();
        let adopted_horizon = Hlc::new(bind_stamp.hlc.wall_ms + 5, 0);
        newer.test_set_tombstone_horizon(adopted_horizon).unwrap();
        let (poisoned2, _dp2) = open_engine();
        apply_in_window(&poisoned2, &without_bind, &author_vv);
        poisoned2.test_set_tombstone_horizon(Hlc::new(1, 0)).unwrap();
        pull_whole(&poisoned2, &newer);
        assert!(
            poisoned2.tombstone_horizon().unwrap().is_some_and(|h| h >= adopted_horizon),
            "D35 premise: poisoned2 adopted higher horizon from whole pull"
        );
        let (_ask35, _reply35, finding35) = exchange(
            &poisoned2,
            &holder,
            holder.tombstone_horizon().unwrap(),
            &[bind_fact],
            &PassedMarks::default(),
        );
        assert!(
            finding35.asker_lacks.is_empty(),
            "D35 (R1): binding below adopted horizon is gated out of uncollected"
        );
        let (_ask_s35, rep_s35) = exchange_with_state(&poisoned2, &author);
        assert!(
            matches!(&rep_s35.state, RegisterStateReply::Compared(cmp) if cmp.differs == vec![DB.to_string()]),
            "D35 (R1): RegisterStateDbHash still detects missing visible head after horizon adoption: {:?}",
            rep_s35.state
        );
    }

    /// D36 (storage half, R1 contract): When the peer's horizon has moved above the ask's drop
    /// bound, Contact 1 returns `DropCompareReply::NotCompared { peer_horizon }` and skips
    /// `uncollected` comparison (zero false diffs across mismatched bounds); Contact 2 with the
    /// updated peer horizon compares both parts and finds a lost binding strictly above that bound.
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

        // Holder's horizon is strictly above poisoned's horizon, and strictly below `bind_stamp`.
        let low = Hlc::new(1_000, 0);
        let mid = Hlc::new(bind_stamp.hlc.wall_ms.saturating_sub(1), 0);
        assert!(low < mid && mid < bind_stamp.hlc);
        poisoned.test_set_tombstone_horizon(low).unwrap();
        holder.test_set_tombstone_horizon(mid).unwrap();

        let bind_fact = RegisterFact {
            name_id: CollectionId::derive(DB, ORDERS),
            stamp: bind_stamp,
            kind: RegisterFactKind::Binding,
        };

        // Contact 1: known_peer_horizon = None -> drop_bound = low < mid -> NotCompared, 0 false diffs.
        let (_ask1, reply1, finding1) =
            exchange(&poisoned, &holder, None, &[bind_fact], &PassedMarks::default());
        assert_eq!(
            reply1.drops,
            DropCompareReply::NotCompared { peer_horizon: mid },
            "D36: drop part answers NotCompared with peer's horizon"
        );
        assert_eq!(finding1.peer_horizon_not_compared, Some(mid));
        assert!(
            reply1.uncollected_differing.is_empty(),
            "D36 (R1): uncollected comparison skipped on Contact 1 while peer horizon > drop_bound"
        );
        assert!(!finding1.peer_lacks_drops);

        // Contact 2: asker passes known_peer_horizon = Some(mid) -> both parts compare and find bind_fact (> mid).
        let (_ask2, reply2, finding2) =
            exchange(&poisoned, &holder, Some(mid), &[bind_fact], &PassedMarks::default());
        assert_eq!(
            reply2.drops,
            DropCompareReply::Compared { differing: Default::default() },
            "D36: second contact with updated peer horizon compares drops"
        );
        assert_eq!(finding2.peer_horizon_not_compared, None);
        assert!(
            finding2.asker_lacks.iter().any(|m| m.fact == bind_fact),
            "D36 (R1): lost binding strictly above raised drop_bound is found on Contact 2"
        );
    }

    /// D42 (storage half, R1 contract): A member lacking a `REGISTER_DROPS` row whose plain drop
    /// fact was collected is found by `uncollected` when strictly above `drop_bound`; once
    /// `drop_bound` passes the drop stamp, `uncollected` gates it cleanly while
    /// `RegisterStateDbHash` at equal cut still flags the applied-state difference.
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

        // Remove DROP_FACTS on both while keeping horizons strictly below drop_stamp first.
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
        // Leg 1: With horizon > drop_stamp (R1 drop_bound), fact comparison gates the old
        // RegisterDrop (no false diff against compacted peers), while per-fact query still
        // answers RecordedUnparked.
        let (_ask, reply, finding) =
            exchange(&poisoned, &holder, Some(cutoff), &[reg_drop_fact], &PassedMarks::default());
        assert_eq!(
            reply.drops,
            DropCompareReply::Compared { differing: Default::default() },
            "D42: drop part is equal because drop is below horizon"
        );
        assert_eq!(reply.fact_answers, vec![RegisterFactAnswer::RecordedUnparked]);
        assert!(
            finding.asker_lacks.is_empty(),
            "D42 (R1): RegisterDrop at/below drop_bound is gated out of uncollected"
        );

        // Leg 2: With drop_bound strictly below drop_stamp (plain DROP_FACTS absent), the missing
        // REGISTER_DROPS row IS found in uncollected (and also as CollectionDrop since drop_bound
        // is below drop_stamp).
        let low = Hlc::new(drop_stamp.hlc.wall_ms.saturating_sub(1), 0);
        holder.test_set_tombstone_horizon(low).unwrap();
        poisoned.test_set_tombstone_horizon(low).unwrap();
        let (_ask_low, reply_low, finding_low) =
            exchange(&poisoned, &holder, Some(low), &[reg_drop_fact], &PassedMarks::default());
        assert_eq!(reply_low.fact_answers, vec![RegisterFactAnswer::RecordedUnparked]);
        assert!(
            finding_low.asker_lacks.iter().any(|m| m.fact == reg_drop_fact),
            "D42 (R1): missing REGISTER_DROPS row above drop_bound must be found: {:?}",
            finding_low.asker_lacks
        );
        assert!(
            finding_low
                .asker_lacks
                .iter()
                .all(|m| m.fact.name_id == logical_id && m.fact.stamp == drop_stamp),
            "D42 (R1): only the missing drop stamp is reported: {:?}",
            finding_low.asker_lacks
        );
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
        let low = Hlc::new(t.wall_ms.saturating_sub(1), 0);
        for eng in [&h1, &h2, &poisoned, &behind_stage] {
            // Keep drop_bound strictly below `t` so the tie RegisterDrop is in the active
            // comparison window above `drop_bound`.
            eng.test_set_tombstone_horizon(low).unwrap();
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

    fn exchange_with_state(
        asker: &Engine,
        peer: &Engine,
    ) -> (RegisterDetectorAsk, RegisterDetectorReplyWithState) {
        let peer_vv = peer.witnessed_vector().unwrap();
        let peer_horizon = peer.tombstone_horizon().unwrap();
        let ask =
            asker.register_detector_ask(&peer_vv, peer_horizon, &PassedMarks::default()).unwrap();
        let reply = peer
            .register_detector_reply_with_state(
                &ask.cut,
                ask.drop_bound,
                &ask.hashes,
                &[],
                ask.witnessed_equals_cut,
                ask.state_by_db.as_ref(),
            )
            .unwrap();
        (ask, reply)
    }

    /// D16 (core legs):
    /// - Equal cut, healthy plain + swapped pair: `compared > 0`, `differs` empty (and member-local
    ///   raw `by_floor` does not affect the state hash).
    /// - Equal cut, equal facts, hand-made different applied state: `compared > 0`, `differs == [DB]`.
    /// - Database drop on one side (ahead of cut), in-flight stage creation on one side (ahead of
    ///   cut), and plain collection creation with ZERO covered register facts above cut on either
    ///   asker or peer: ALL answer `RegisterStateReply::NotAtCut` (`compared == 0`, nothing
    ///   counted).
    /// - Responder checks BOTH `asker_witnessed_equals_cut` AND its own `witnessed == cut`.
    #[test]
    fn d16_state_hash_equal_cut_differing_state_and_ahead_gates() {
        let (a, _da) = open_engine();
        let (b, _db) = open_engine();

        // Build plain + swapped collection on `a` and replicate cleanly to `b`.
        let orders = a.create_collection(DB, ORDERS).unwrap();
        a.insert(&orders, doc! { "_id": 1 }).unwrap();
        let _stage = a.create_stage(DB, STAGE, MergePolicy::Document, future_deadline()).unwrap();
        let _bind = bind_stage(&a, DB, ORDERS, STAGE);
        let entries = all_entries(&a);
        let vv = a.version_vector().unwrap();
        apply_in_window(&b, &entries, &vv);
        sync_pair(&a, &b);

        // Leg 1: Healthy equal-cut pair -> compared > 0, differs empty.
        let (ask_eq, rep_eq) = exchange_with_state(&a, &b);
        assert!(ask_eq.witnessed_equals_cut, "D16 premise: equal cut");
        assert!(ask_eq.state_by_db.is_some());
        match &rep_eq.state {
            RegisterStateReply::Compared(cmp) => {
                assert!(cmp.compared > 0, "D16: healthy equal-cut pair must compare > 0 DBs");
                assert_eq!(cmp.skipped_owed_sweep, 0);
                assert!(cmp.differs.is_empty(), "D16: healthy pair must have 0 differs");
            }
            other => panic!("D16: expected Compared, got {other:?}"),
        }

        // Control: raw `by_floor` (member-local) set ONLY on `b` must NEVER change the state hash.
        {
            let txn = b.begin_write(WriterHolder::Ddl).unwrap();
            ended_marks::set_marks_for_test(&txn, CollectionId::derive(DB, ORDERS), |m| {
                m.by_floor = Some(Stamp::new(Hlc::new(999_999, 0), b.node_id(), b.epoch()));
            })
            .unwrap();
            txn.commit().unwrap();
        }
        let (_ask_bf, rep_bf) = exchange_with_state(&a, &b);
        match &rep_bf.state {
            RegisterStateReply::Compared(cmp) => {
                assert!(cmp.compared > 0);
                assert!(cmp.differs.is_empty(), "D16: raw by_floor must never be hashed");
            }
            other => panic!("D16: expected Compared after by_floor, got {other:?}"),
        }

        // Leg 2: Hand-made different applied answer with EQUAL facts and BOTH at exact cut.
        {
            let (m1, _d1) = open_engine();
            let (m2, _d2) = open_engine();
            apply_in_window(&m1, &entries, &vv);
            apply_in_window(&m2, &entries, &vv);
            sync_pair(&m1, &m2);
            // Corrupt m2's applied collection metadata (change `definition_floor` on standing
            // stage row) WITHOUT changing any register fact, drop fact, or witnessed vector!
            {
                let txn = m2.begin_write(WriterHolder::Ddl).unwrap();
                let mut colls = txn.open_table(crate::tables::COLLECTIONS).unwrap();
                let raw = colls.get((DB, STAGE)).unwrap().unwrap().value().to_vec();
                let mut meta: crate::meta::CollectionMeta = serde_json::from_slice(&raw).unwrap();
                meta.definition_floor = Some(Hlc::new(777_777, 0));
                let updated = serde_json::to_vec(&meta).unwrap();
                colls.insert((DB, STAGE), updated.as_slice()).unwrap();
                drop(colls);
                txn.commit().unwrap();
            }
            let (ask_diff, rep_diff) = exchange_with_state(&m1, &m2);
            assert!(ask_diff.witnessed_equals_cut);
            assert!(
                rep_diff.facts.uncollected_differing.is_empty(),
                "D16 leg 2 premise: uncollected facts are equal"
            );
            assert!(
                matches!(&rep_diff.facts.drops, DropCompareReply::Compared { differing } if differing.is_empty()),
                "D16 leg 2 premise: drop facts are equal"
            );
            match &rep_diff.state {
                RegisterStateReply::Compared(cmp) => {
                    assert!(cmp.compared > 0, "D16 leg 2: compared > 0");
                    assert_eq!(
                        cmp.differs,
                        vec![DB.to_string()],
                        "D16 leg 2: hand-made differing applied state counted"
                    );
                }
                other => panic!("D16 leg 2: expected Compared with differs, got {other:?}"),
            }
        }

        // Leg 3: Plain collection creation on `ahead` -> ZERO covered register facts above cut,
        // yet applied state differs AND `ahead.witnessed > cut`!
        // Kills M1 ("no covered fact above cut"), M2 (ignore asker flag), and M3 (skip peer cut check).
        {
            let (ahead, _d1) = open_engine();
            let (behind, _d2) = open_engine();
            apply_in_window(&ahead, &entries, &vv);
            apply_in_window(&behind, &entries, &vv);
            sync_pair(&ahead, &behind);
            let _extra = ahead.create_collection(DB, "plain_ahead_only").unwrap();
            assert_ne!(
                ahead.register_state_hash_ignoring_sweep_for_test(DB).unwrap(),
                behind.register_state_hash_ignoring_sweep_for_test(DB).unwrap(),
                "D16 leg 3 premise: applied state actually differs"
            );
            // Asker ahead of cut:
            let (ask_a, rep_a) = exchange_with_state(&ahead, &behind);
            assert!(!ask_a.witnessed_equals_cut, "D16 leg 3: asker is ahead of cut");
            assert!(ask_a.state_by_db.is_none());
            assert_eq!(rep_a.state, RegisterStateReply::NotAtCut);

            // Direct responder check for M2 (flag = false even if a state map is passed):
            let fake_state = behind
                .register_detector_ask(
                    &behind.witnessed_vector().unwrap(),
                    None,
                    &PassedMarks::default(),
                )
                .unwrap()
                .state_by_db
                .unwrap();
            let rep_flag_false = behind
                .register_detector_reply_with_state(
                    &ask_a.cut,
                    ask_a.drop_bound,
                    &ask_a.hashes,
                    &[],
                    false,
                    Some(&fake_state),
                )
                .unwrap();
            assert_eq!(
                rep_flag_false.state,
                RegisterStateReply::NotAtCut,
                "D16: responder must honour asker_witnessed_equals_cut == false"
            );

            // Peer ahead of cut (`behind` asks `ahead`: behind.witnessed == cut, ahead > cut):
            let (ask_p, rep_p) = exchange_with_state(&behind, &ahead);
            assert!(
                ask_p.witnessed_equals_cut,
                "D16 leg 3 premise: asker (behind) is at cut, peer (ahead) is not"
            );
            assert!(ask_p.state_by_db.is_some());
            assert_eq!(
                rep_p.state,
                RegisterStateReply::NotAtCut,
                "D16: peer ahead of cut must answer NotAtCut"
            );
        }

        // Leg 4: Database drop on one side (both directions) -> NotAtCut.
        {
            let (dropped_side, _d1) = open_engine();
            let (other, _d2) = open_engine();
            apply_in_window(&dropped_side, &entries, &vv);
            apply_in_window(&other, &entries, &vv);
            sync_pair(&dropped_side, &other);
            assert!(dropped_side.drop_database(DB).unwrap());
            let (ask1, rep1) = exchange_with_state(&dropped_side, &other);
            assert!(!ask1.witnessed_equals_cut);
            assert_eq!(rep1.state, RegisterStateReply::NotAtCut);
            let (ask2, rep2) = exchange_with_state(&other, &dropped_side);
            assert!(ask2.witnessed_equals_cut);
            assert_eq!(rep2.state, RegisterStateReply::NotAtCut);
        }

        // Leg 5: In-flight stage creation on one side (both directions) -> NotAtCut.
        {
            let (stage_side, _d1) = open_engine();
            let (other, _d2) = open_engine();
            apply_in_window(&stage_side, &entries, &vv);
            apply_in_window(&other, &entries, &vv);
            sync_pair(&stage_side, &other);
            let _s2 = stage_side
                .create_stage(DB, "orders.__stg.inflight", MergePolicy::Document, future_deadline())
                .unwrap();
            let (ask1, rep1) = exchange_with_state(&stage_side, &other);
            assert!(!ask1.witnessed_equals_cut);
            assert_eq!(rep1.state, RegisterStateReply::NotAtCut);
            let (ask2, rep2) = exchange_with_state(&other, &stage_side);
            assert!(ask2.witnessed_equals_cut);
            assert_eq!(rep2.state, RegisterStateReply::NotAtCut);
        }
    }

    /// D16 (owed-sweep legs, both asker and peer):
    /// Two healthy members at the EXACT SAME witnessed vector (`witnessed == cut`) where one
    /// member stopped mid-sweep (leaving a vector shadow still standing with `sweep_owed` set)
    /// while the other completed the sweep (burying the vector shadow under Rule 2):
    /// - Premise asserted: the two read DIFFERENT in a hashed field (the standing vector shadow).
    /// - Stopped sweep on ASKER: DB answers `OwedSweep` -> `compared == 0`, `skipped_owed_sweep == 1`,
    ///   `differs` empty.
    /// - Stopped sweep on PEER: DB answers `OwedSweep` -> `compared == 0`, `skipped_owed_sweep == 1`,
    ///   `differs` empty.
    /// - Once `reconcile_late_drops()` finishes on the stopped member: both hash identically and
    ///   `compared == 1`, `skipped_owed_sweep == 0`, `differs` empty!
    #[test]
    fn d16_state_hash_owed_sweep_on_asker_and_peer_answers_not_compared() {
        let (author, _da) = open_engine();
        let (other, _do) = open_engine();
        let (stopped, _ds) = open_engine();
        let (settled, _dt) = open_engine();

        // `author` creates `orders`, configures BYO vectors (creating shadow `orders.__vectors`),
        // inserts a doc, then drops `orders` at D.
        let orders = author.create_collection(DB, ORDERS).unwrap();
        let vcfg = kimmy_core::VectorConfig {
            fields: vec!["title".into()],
            provider: kimmy_core::ProviderConfig::Byo {},
            dim: 4,
            metric: Default::default(),
            document_prefix: None,
            query_prefix: None,
            chunk: Default::default(),
        };
        author.configure_vectors(DB, ORDERS, vcfg).unwrap();
        author.insert(&orders, doc! { "_id": 1, "title": "old" }).unwrap();
        assert!(author.drop_collection(DB, ORDERS).unwrap());
        // One ordinary entry from `author` after the drop so both members reach the exact same
        // witnessed vector even though `stopped`'s sweep stopped mid-way on `orders`.
        let _ping = author.create_collection(DB, "ping").unwrap();

        // `other` creates a newer life of `orders` (strictly after the drop, WITHOUT vectors) and
        // inserts a doc so the drop re-dates the standing life and sweeps + buries the old shadow.
        std::thread::sleep(std::time::Duration::from_millis(5));
        let newer = other.create_collection(DB, ORDERS).unwrap();
        other.insert(&newer, doc! { "_id": 2, "title": "new" }).unwrap();

        let author_entries = all_entries(&author);
        let drop_entry = author_entries
            .iter()
            .find(|e| e.kind == OpKind::DropCollection)
            .cloned()
            .expect("premise: drop entry exists");
        let ping_entry = author_entries
            .iter()
            .find(|e| {
                e.kind == OpKind::CreateCollection
                    && e.collection == CollectionId::derive(DB, "ping")
            })
            .cloned()
            .expect("premise: ping entry exists");
        let pre_drop: Vec<OplogEntry> = author_entries
            .iter()
            .filter(|e| e.stamp != drop_entry.stamp && e.stamp != ping_entry.stamp)
            .cloned()
            .collect();
        let other_entries = all_entries(&other);

        // Apply pre-drop entries + newer life to BOTH `settled` and `stopped`.
        let mut combined_vv = author.version_vector().unwrap();
        combined_vv.merge(&other.version_vector().unwrap());
        settled.apply_batch(&pre_drop).unwrap();
        settled.apply_batch(&other_entries).unwrap();
        stopped.apply_batch(&pre_drop).unwrap();
        stopped.apply_batch(&other_entries).unwrap();

        let shadow_name = kimmy_core::vector_meta::shadow_name(ORDERS);
        assert!(
            settled.get_collection(DB, &shadow_name).is_ok()
                && stopped.get_collection(DB, &shadow_name).is_ok(),
            "D16 sweep premise: shadow stands on both before drop arrives"
        );

        // `settled` applies the late drop and ping to completion -> shadow is buried!
        settled.apply_batch(std::slice::from_ref(&drop_entry)).unwrap();
        settled.apply_batch(std::slice::from_ref(&ping_entry)).unwrap();
        settled.reconcile_late_drops().unwrap();
        assert!(
            settled.get_collection(DB, &shadow_name).is_err(),
            "D16 sweep premise: settled member buried the vector shadow"
        );

        // `stopped` applies the SAME late drop with a stop hook right after the `sweep_owed`
        // marker commit -> drop & marker committed, sweep stopped before burying the shadow!
        crate::late_drop::hooks::run_after_the_next_marker_commit(|| {
            Err(crate::StorageError::Stopping(crate::StopReason::Shutdown))
        });
        let stop_res = stopped.apply_batch(std::slice::from_ref(&drop_entry));
        assert!(
            matches!(stop_res, Err(crate::StorageError::Stopping(_))),
            "D16 sweep premise: sweep stopped mid-way, got {stop_res:?}"
        );
        // Apply the later unrelated `ping` entry so both members stand at the exact same witnessed
        // vector (`witnessed == cut`) while `orders` still owes its stopped sweep on `stopped`.
        stopped.apply_batch(std::slice::from_ref(&ping_entry)).unwrap();
        // Ensure both hold the exact same witnessed vector (the drop entry committed before sweep).
        assert_eq!(
            stopped.witnessed_vector().unwrap(),
            settled.witnessed_vector().unwrap(),
            "D16 sweep premise: both members are at exact cut"
        );
        assert!(
            stopped.get_collection(DB, &shadow_name).is_ok(),
            "D16 sweep premise: stopped member still holds standing shadow"
        );
        assert!(
            stopped.get_collection(DB, ORDERS).unwrap().sweep_owed.is_some()
                || stopped.get_collection(DB, &shadow_name).unwrap().sweep_owed.is_some(),
            "D16 sweep premise: sweep_owed marker is set on stopped member"
        );

        // Key draft-22 premise: if the owed-sweep gate were bypassed, the two WOULD hash
        // differently in a hashed field!
        let raw_stopped = stopped.register_state_hash_ignoring_sweep_for_test(DB).unwrap();
        let raw_settled = settled.register_state_hash_ignoring_sweep_for_test(DB).unwrap();
        assert_ne!(
            raw_stopped, raw_settled,
            "D16 sweep premise: stopped and settled members genuinely differ in a hashed field"
        );

        // Leg A: Stopped sweep on ASKER (`stopped -> settled`).
        let (ask_a, rep_a) = exchange_with_state(&stopped, &settled);
        assert!(ask_a.witnessed_equals_cut);
        assert_eq!(
            ask_a.state_by_db.as_ref().and_then(|m| m.get(DB)),
            Some(&RegisterStateDbHash::OwedSweep),
            "D16: asker reports OwedSweep for DB with stopped sweep"
        );
        match &rep_a.state {
            RegisterStateReply::Compared(cmp) => {
                assert_eq!(cmp.compared, 0, "D16 asker sweep: DB must not be compared");
                assert_eq!(cmp.skipped_owed_sweep, 1);
                assert!(cmp.differs.is_empty(), "D16 asker sweep: nothing counted as differing");
            }
            other => panic!("D16 asker sweep: expected Compared(skipped=1), got {other:?}"),
        }

        // Leg B: Stopped sweep on PEER (`settled -> stopped`).
        let (ask_p, rep_p) = exchange_with_state(&settled, &stopped);
        assert!(ask_p.witnessed_equals_cut);
        assert!(
            matches!(
                ask_p.state_by_db.as_ref().and_then(|m| m.get(DB)),
                Some(RegisterStateDbHash::Hash(_))
            ),
            "D16: settled asker hashes DB normally"
        );
        match &rep_p.state {
            RegisterStateReply::Compared(cmp) => {
                assert_eq!(cmp.compared, 0, "D16 peer sweep: DB must not be compared");
                assert_eq!(cmp.skipped_owed_sweep, 1);
                assert!(cmp.differs.is_empty(), "D16 peer sweep: nothing counted as differing");
            }
            other => panic!("D16 peer sweep: expected Compared(skipped=1), got {other:?}"),
        }

        // Finish the owed sweep on `stopped` -> both converge and compare cleanly!
        stopped.reconcile_late_drops().unwrap();
        assert!(stopped.get_collection(DB, &shadow_name).is_err());
        assert_eq!(
            stopped.register_state_hash_ignoring_sweep_for_test(DB).unwrap(),
            settled.register_state_hash_ignoring_sweep_for_test(DB).unwrap(),
            "D16 post-sweep: raw state hashes now match"
        );
        for (lhs, rhs, label) in
            [(&stopped, &settled, "stopped->settled"), (&settled, &stopped, "settled->stopped")]
        {
            let (_ask, rep) = exchange_with_state(lhs, rhs);
            match &rep.state {
                RegisterStateReply::Compared(cmp) => {
                    assert_eq!(cmp.compared, 1, "{label}: post-sweep compared == 1");
                    assert_eq!(cmp.skipped_owed_sweep, 0);
                    assert!(cmp.differs.is_empty(), "{label}: post-sweep differs empty");
                }
                other => panic!("{label}: expected Compared(1, 0, []), got {other:?}"),
            }
        }
    }

    /// Rewrite the standing row of `db.name` on `engine` with `change`, and hand back the bytes it
    /// held, for [`put_raw_meta`] to restore.
    fn rewrite_meta(
        engine: &Engine,
        db: &str,
        name: &str,
        change: impl FnOnce(&mut crate::meta::CollectionMeta),
    ) -> Vec<u8> {
        let txn = engine.begin_write(WriterHolder::Ddl).unwrap();
        let mut colls = txn.open_table(crate::tables::COLLECTIONS).unwrap();
        let raw = colls.get((db, name)).unwrap().unwrap().value().to_vec();
        let mut meta: crate::meta::CollectionMeta = serde_json::from_slice(&raw).unwrap();
        change(&mut meta);
        let updated = serde_json::to_vec(&meta).unwrap();
        colls.insert((db, name), updated.as_slice()).unwrap();
        drop(colls);
        txn.commit().unwrap();
        raw
    }

    fn put_raw_meta(engine: &Engine, db: &str, name: &str, raw: &[u8]) {
        let txn = engine.begin_write(WriterHolder::Ddl).unwrap();
        txn.open_table(crate::tables::COLLECTIONS).unwrap().insert((db, name), raw).unwrap();
        txn.commit().unwrap();
    }

    /// Run `check` at the burial point (`Race::Burial`, a collection read and the writer not yet
    /// taken) after `burials` burials on this thread have passed it.
    fn at_burial_after(burials: usize, check: Box<dyn FnOnce()>) {
        use crate::sync::race_hooks::{Race, at};
        if burials == 0 {
            at(Race::Burial, check);
        } else {
            at(Race::Burial, move || at_burial_after(burials - 1, check));
        }
    }

    fn compared(
        reply: &RegisterDetectorReplyWithState,
    ) -> crate::register_detector::RegisterStateComparison {
        match &reply.state {
            RegisterStateReply::Compared(cmp) => cmp.clone(),
            other => panic!("expected Compared, got {other:?}"),
        }
    }

    const GONE: &str = "gone";
    const GONE_COLLECTIONS: [&str; 5] = ["byo", "docs", "load", "probe", "scratch"];
    const KEPT: &str = "kept";
    const STAYS: &str = "stays";

    /// `author` holding `GONE` with five collections, a document in each, and `KEPT.stays`; and
    /// the entries that made them.
    fn five_collections_and_a_kept_database() -> (Engine, tempfile::TempDir, Vec<OplogEntry>) {
        let (author, dir) = open_engine();
        for name in GONE_COLLECTIONS {
            let coll = author.create_collection(GONE, name).unwrap();
            author.insert(&coll, doc! { "_id": 1, "name": name }).unwrap();
        }
        let stays = author.create_collection(KEPT, STAYS).unwrap();
        author.insert(&stays, doc! { "_id": 1 }).unwrap();
        let entries = all_entries(&author);
        (author, dir, entries)
    }

    fn standing_in(engine: &Engine, db: &str) -> usize {
        engine.list_collections(db).unwrap().len()
    }

    /// What the state check saw at a burial point, in both directions, with a genuine difference
    /// in `KEPT` made and taken away again in between.
    struct MidDrop {
        standing: usize,
        same_witnessed: bool,
        raw_differs: bool,
        clean: [RegisterDetectorReplyWithState; 2],
        asker_gone: Option<RegisterStateDbHash>,
        kept_differs: [RegisterDetectorReplyWithState; 2],
    }

    /// The check `mid` and `settled` run at a burial point of `mid`'s apply of a database drop.
    fn check_mid_drop(mid: &Engine, settled: &Engine) -> MidDrop {
        let standing = standing_in(mid, GONE);
        let same_witnessed = mid.witnessed_vector().unwrap() == settled.witnessed_vector().unwrap();
        let raw_differs = mid.register_state_hash_ignoring_sweep_for_test(GONE).unwrap()
            != settled.register_state_hash_ignoring_sweep_for_test(GONE).unwrap();
        let (ask, from_mid) = exchange_with_state(mid, settled);
        let asker_gone = ask.state_by_db.as_ref().and_then(|m| m.get(GONE)).copied();
        let (_, from_settled) = exchange_with_state(settled, mid);
        // A genuine difference in a database no drop touches is still counted, mid-drop.
        let raw = rewrite_meta(mid, KEPT, STAYS, |meta| {
            meta.definition_floor = Some(Hlc::new(777_777, 0));
        });
        let (_, kept_from_mid) = exchange_with_state(mid, settled);
        let (_, kept_from_settled) = exchange_with_state(settled, mid);
        put_raw_meta(mid, KEPT, STAYS, &raw);
        MidDrop {
            standing,
            same_witnessed,
            raw_differs,
            clean: [from_mid, from_settled],
            asker_gone,
            kept_differs: [kept_from_mid, kept_from_settled],
        }
    }

    fn assert_mid_drop(seen: &MidDrop, standing: usize, label: &str) {
        assert_eq!(
            seen.standing, standing,
            "{label} premise: the drop is partway through its burials"
        );
        assert!(
            seen.same_witnessed,
            "{label} premise: both members are at the same witnessed vector"
        );
        assert!(
            seen.raw_differs,
            "{label} premise: the standing collections differ in a hashed field"
        );
        assert_eq!(
            seen.asker_gone,
            Some(RegisterStateDbHash::OwedSweep),
            "{label}: a database partway through its drop's burials is not hashed"
        );
        for (reply, direction) in seen.clean.iter().zip(["mid asks", "settled asks"]) {
            let cmp = compared(reply);
            assert!(
                cmp.differs.is_empty(),
                "{label}, {direction}: a database partway through its drop is counted as differing: {cmp:?}"
            );
            assert_eq!(
                cmp.skipped_owed_sweep, 1,
                "{label}, {direction}: the dropped database is skipped"
            );
            assert_eq!(
                cmp.compared, 1,
                "{label}, {direction}: the untouched database is still compared"
            );
        }
        for (reply, direction) in seen.kept_differs.iter().zip(["mid asks", "settled asks"]) {
            let cmp = compared(reply);
            assert_eq!(
                cmp.differs,
                vec![KEPT.to_string()],
                "{label}, {direction}: a genuine difference outside the drop is still counted"
            );
            assert_eq!(cmp.skipped_owed_sweep, 1, "{label}, {direction}");
        }
    }

    fn assert_settled_after(a: &Engine, b: &Engine, label: &str) {
        assert_eq!(standing_in(a, GONE), 0, "{label}: every burial landed");
        assert_eq!(standing_in(b, GONE), 0, "{label}: every burial landed");
        for (lhs, rhs) in [(a, b), (b, a)] {
            let (ask, reply) = exchange_with_state(lhs, rhs);
            assert!(ask.witnessed_equals_cut, "{label}: equal cut after the drop");
            let cmp = compared(&reply);
            assert!(
                cmp.differs.is_empty(),
                "{label}: nothing differs once the drop is done: {cmp:?}"
            );
            assert_eq!(
                cmp.skipped_owed_sweep, 0,
                "{label}: nothing is skipped once the drop is done"
            );
            assert_eq!(cmp.compared, 1, "{label}: the untouched database is compared");
        }
    }

    /// D16 (a database's drop between its burials, on a member that applies it): the drop's
    /// entry is witnessed in the commit that records the database's tombstone, and the collections
    /// it covers are buried after it, one commit each. A state check that meets the member
    /// between two of those commits finds it at the same witnessed vector as a member that has
    /// finished, still holding collections the other no longer holds. The database is not
    /// compared then (it answers `OwedSweep`), a genuine difference in another database is
    /// still counted, and once the burials are done the two compare equal.
    #[test]
    fn d16_state_hash_skips_a_database_between_its_drops_burials_on_a_receiver() {
        let (author, _da, before) = five_collections_and_a_kept_database();
        let (settled, _ds) = open_engine();
        let (mid, _dm) = open_engine();
        let vv = author.version_vector().unwrap();
        apply_in_window(&settled, &before, &vv);
        apply_in_window(&mid, &before, &vv);

        assert!(author.drop_database(GONE).unwrap());
        let held: BTreeSet<Stamp> = before.iter().map(|e| e.stamp).collect();
        let drop_entries: Vec<OplogEntry> =
            all_entries(&author).into_iter().filter(|e| !held.contains(&e.stamp)).collect();
        assert!(
            drop_entries.iter().any(|e| e.collection == database_drop_id(GONE)),
            "premise: the database's drop is an entry"
        );
        let vv = author.version_vector().unwrap();
        apply_in_window(&settled, &drop_entries, &vv);
        assert_eq!(standing_in(&settled, GONE), 0, "premise: the settled member buried them all");

        // `mid` applies the same drop, and the check runs after two of its five burials. The fence
        // keeps the check from hashing while the drop applies; this looks at the drop's own skip
        // behind it.
        mid.ignore_state_check_fence_for_test(true);
        let mid = std::rc::Rc::new(mid);
        let settled = std::rc::Rc::new(settled);
        let seen = std::rc::Rc::new(std::cell::RefCell::new(None));
        {
            let (mid, settled, seen) = (mid.clone(), settled.clone(), seen.clone());
            at_burial_after(
                2,
                Box::new(move || *seen.borrow_mut() = Some(check_mid_drop(&mid, &settled))),
            );
        }
        apply_in_window(&mid, &drop_entries, &vv);
        let seen = seen.borrow_mut().take().expect("the check ran between two burials");
        assert_mid_drop(&seen, 3, "receiver");
        assert_settled_after(&mid, &settled, "receiver");
    }

    /// D16 (a database's drop between its burials, on the member that makes it): the same window
    /// on the dropper, whose drop commits its tombstone and entry first and then buries each
    /// collection in a commit of its own, checked against a member that took the drop whole.
    #[test]
    fn d16_state_hash_skips_a_database_between_its_drops_burials_on_the_dropper() {
        let (author, _da, before) = five_collections_and_a_kept_database();
        let (settled, _ds) = open_engine();
        let vv = author.version_vector().unwrap();
        apply_in_window(&settled, &before, &vv);

        // The drop's own skip, behind the fence its drop holds (as on the receiver).
        author.ignore_state_check_fence_for_test(true);
        let author = std::rc::Rc::new(author);
        let settled = std::rc::Rc::new(settled);
        let seen = std::rc::Rc::new(std::cell::RefCell::new(None));
        {
            let (author, settled, seen) = (author.clone(), settled.clone(), seen.clone());
            let held: BTreeSet<Stamp> = before.iter().map(|e| e.stamp).collect();
            at_burial_after(
                3,
                Box::new(move || {
                    // The peer takes the drop whole while the dropper is between its burials.
                    let drop_entries: Vec<OplogEntry> = all_entries(&author)
                        .into_iter()
                        .filter(|e| !held.contains(&e.stamp))
                        .collect();
                    apply_in_window(&settled, &drop_entries, &author.version_vector().unwrap());
                    *seen.borrow_mut() = Some(check_mid_drop(&author, &settled));
                }),
            );
        }
        assert!(author.drop_database(GONE).unwrap());
        let seen = seen.borrow_mut().take().expect("the check ran between two burials");
        assert_mid_drop(&seen, 2, "dropper");
        assert_settled_after(&author, &settled, "dropper");
    }

    /// D16 (the skip is no wider than the burials a database's drop still owes): a database
    /// whose drop is done holds the drop's tombstone, and a life made after it stands. A genuine
    /// difference in that database is counted. So it is when the standing life is dated at the
    /// drop with its floor at the drop, which no burial of that drop touches.
    #[test]
    fn d16_state_hash_counts_a_difference_in_a_database_whose_drop_is_done() {
        const AGAIN: &str = "again";
        const NAME: &str = "a";
        let (author, _da) = open_engine();
        let first = author.create_collection(AGAIN, NAME).unwrap();
        author.insert(&first, doc! { "_id": 1 }).unwrap();
        assert!(author.drop_database(AGAIN).unwrap());
        author.finish_purges_now().unwrap();
        std::thread::sleep(std::time::Duration::from_millis(5));
        let again = author.create_collection(AGAIN, NAME).unwrap();
        author.insert(&again, doc! { "_id": 2 }).unwrap();
        let entries = all_entries(&author);
        let vv = author.version_vector().unwrap();

        let (m1, _d1) = open_engine();
        let (m2, _d2) = open_engine();
        // The drop's purge is done on each member before the name is made again there.
        let at = entries.iter().position(|e| e.collection == database_drop_id(AGAIN)).unwrap();
        for member in [&m1, &m2] {
            apply_in_window(member, &entries[..=at], &vv);
            member.finish_purges_now().unwrap();
            apply_in_window(member, &entries[at + 1..], &vv);
        }
        let dropped = m1.database_dropped_at(AGAIN).unwrap().expect("premise: tombstone held");
        assert_eq!(m2.database_dropped_at(AGAIN).unwrap(), Some(dropped));
        let meta_of = |member: &Engine| {
            member.list_collections(AGAIN).unwrap().into_iter().find(|c| c.name == NAME).unwrap()
        };
        assert!(meta_of(&m1).created > dropped.hlc, "premise: a life made after the drop");

        let (_, clean) = exchange_with_state(&m1, &m2);
        let cmp = compared(&clean);
        assert_eq!((cmp.compared, cmp.skipped_owed_sweep), (1, 0), "{cmp:?}");
        assert!(cmp.differs.is_empty(), "{cmp:?}");

        rewrite_meta(&m2, AGAIN, NAME, |meta| meta.definition_floor = Some(Hlc::new(777_777, 0)));
        for (lhs, rhs) in [(&m1, &m2), (&m2, &m1)] {
            let (_, reply) = exchange_with_state(lhs, rhs);
            let cmp = compared(&reply);
            assert_eq!(cmp.skipped_owed_sweep, 0, "a life made after the drop owes it nothing");
            assert_eq!(cmp.differs, vec![AGAIN.to_string()], "a genuine difference is counted");
        }

        // Dated at the drop, with its floor at the drop: the drop's burial leaves it standing.
        for member in [&m1, &m2] {
            rewrite_meta(member, AGAIN, NAME, |meta| {
                meta.created = dropped.hlc;
                meta.incarnation_floor = Some(dropped.hlc);
            });
            assert!(crate::sync::aims_at_a_previous_incarnation(&meta_of(member), dropped.hlc));
        }
        for (lhs, rhs) in [(&m1, &m2), (&m2, &m1)] {
            let (_, reply) = exchange_with_state(lhs, rhs);
            let cmp = compared(&reply);
            assert_eq!(cmp.skipped_owed_sweep, 0, "a life the drop's burial leaves is compared");
            assert_eq!(cmp.differs, vec![AGAIN.to_string()], "a genuine difference is counted");
        }
    }

    /// The entries `author` has that `held` does not name.
    fn entries_after(author: &Engine, held: &[OplogEntry]) -> Vec<OplogEntry> {
        let held: BTreeSet<Stamp> = held.iter().map(|e| e.stamp).collect();
        all_entries(author).into_iter().filter(|e| !held.contains(&e.stamp)).collect()
    }

    fn byo_vectors() -> kimmy_core::VectorConfig {
        kimmy_core::VectorConfig {
            fields: vec!["title".into()],
            provider: kimmy_core::ProviderConfig::Byo {},
            dim: 4,
            metric: Default::default(),
            document_prefix: None,
            query_prefix: None,
            chunk: Default::default(),
        }
    }

    /// Whether a state reply counted `db` as differing.
    fn counted_differing(reply: &RegisterDetectorReplyWithState, db: &str) -> bool {
        matches!(&reply.state, RegisterStateReply::Compared(cmp) if cmp.differs.iter().any(|d| d == db))
    }

    /// A vector configuration on `author`, as a member applies it: the shadow's creation entry
    /// first, its effect in a commit of its own and its witness in the next, then the
    /// configuration. A check between `mid`, met between the shadow's two commits, and `behind`,
    /// which has not begun, finds them at one witnessed vector with `mid` holding the shadow: the
    /// difference the state check counted on a member applying a vector configuration. Not
    /// compared, and not counted, in either direction; the two compare equal once both are done.
    #[test]
    fn d16_state_check_does_not_compare_a_member_between_a_shadows_creation_and_its_witness() {
        const VEC: &str = "vec";
        let (author, _da) = open_engine();
        let docs = author.create_collection(VEC, "docs").unwrap();
        author.insert(&docs, doc! { "_id": 1, "title": "t" }).unwrap();
        let before = all_entries(&author);
        let vv = author.version_vector().unwrap();
        let (mid, _dm) = open_engine();
        let (behind, _db) = open_engine();
        apply_in_window(&mid, &before, &vv);
        apply_in_window(&behind, &before, &vv);

        author.configure_vectors(VEC, "docs", byo_vectors()).unwrap();
        let configure = entries_after(&author, &before);
        let shadow = kimmy_core::vector_meta::shadow_name("docs");
        assert_eq!(
            configure.first().map(|e| (e.kind, e.collection)),
            Some((OpKind::CreateCollection, CollectionId::derive(VEC, &shadow))),
            "premise: the shadow's creation is the configuration's first entry"
        );

        let mid = std::rc::Rc::new(mid);
        let behind = std::rc::Rc::new(behind);
        let seen = std::rc::Rc::new(std::cell::RefCell::new(None));
        {
            let (mid, behind, seen) = (mid.clone(), behind.clone(), seen.clone());
            let shadow = shadow.clone();
            crate::sync::race_hooks::at(crate::sync::race_hooks::Race::DdlAppend, move || {
                let holds = mid.get_collection(VEC, &shadow).is_ok();
                let same_witnessed =
                    mid.witnessed_vector().unwrap() == behind.witnessed_vector().unwrap();
                let (_, from_mid) = exchange_with_state(&mid, &behind);
                let (_, from_behind) = exchange_with_state(&behind, &mid);
                *seen.borrow_mut() = Some((holds, same_witnessed, from_mid, from_behind));
            });
        }
        let vv = author.version_vector().unwrap();
        apply_in_window(&mid, &configure, &vv);
        let (holds, same_witnessed, from_mid, from_behind) =
            seen.borrow_mut().take().expect("the check ran between the shadow's two commits");
        assert!(holds, "premise: the shadow's creation has committed on `mid`");
        assert!(same_witnessed, "premise: its witness has not, so the two are at one cut");
        assert!(
            !counted_differing(&from_mid, VEC),
            "a member between a shadow's creation and its witness is counted as differing: {:?}",
            from_mid.state
        );
        assert!(
            !counted_differing(&from_behind, VEC),
            "a member between a shadow's creation and its witness is counted as differing: {:?}",
            from_behind.state
        );

        apply_in_window(&behind, &configure, &vv);
        for (lhs, rhs) in [(&*mid, &*behind), (&*behind, &*mid)] {
            let (_, reply) = exchange_with_state(lhs, rhs);
            let cmp = compared(&reply);
            assert!(cmp.compared >= 1 && cmp.differs.is_empty(), "{cmp:?}");
        }
    }

    /// The fence the shadow's window meets: with it set aside the same check counts the
    /// difference (the window is real), and with it the member asks with no state, answers
    /// `NotAtCut`, and counts each such check in `kimmy_register_state_skipped_busy_total`.
    #[test]
    fn d16_state_check_skips_busy_while_a_schema_change_applies() {
        const VEC: &str = "vec";
        let (author, _da) = open_engine();
        let docs = author.create_collection(VEC, "docs").unwrap();
        author.insert(&docs, doc! { "_id": 1, "title": "t" }).unwrap();
        let before = all_entries(&author);
        let vv = author.version_vector().unwrap();
        let (mid, _dm) = open_engine();
        let (behind, _db) = open_engine();
        apply_in_window(&mid, &before, &vv);
        apply_in_window(&behind, &before, &vv);
        author.configure_vectors(VEC, "docs", byo_vectors()).unwrap();
        let configure = entries_after(&author, &before);

        let mid = std::rc::Rc::new(mid);
        let behind = std::rc::Rc::new(behind);
        let seen = std::rc::Rc::new(std::cell::RefCell::new(None));
        {
            let (mid, behind, seen) = (mid.clone(), behind.clone(), seen.clone());
            crate::sync::race_hooks::at(crate::sync::race_hooks::Race::DdlAppend, move || {
                mid.ignore_state_check_fence_for_test(true);
                let (_, unfenced) = exchange_with_state(&mid, &behind);
                mid.ignore_state_check_fence_for_test(false);
                let busy_before = mid.state_skipped_busy();
                let (ask, from_mid) = exchange_with_state(&mid, &behind);
                let (_, from_behind) = exchange_with_state(&behind, &mid);
                let busy = mid.state_skipped_busy() - busy_before;
                *seen.borrow_mut() = Some((unfenced, ask, from_mid, from_behind, busy));
            });
        }
        let vv = author.version_vector().unwrap();
        apply_in_window(&mid, &configure, &vv);
        let (unfenced, ask, from_mid, from_behind, busy) =
            seen.borrow_mut().take().expect("the check ran inside the apply");
        assert!(counted_differing(&unfenced, VEC), "premise: the window is real: {unfenced:?}");
        assert!(ask.witnessed_equals_cut, "premise: at one cut");
        assert!(ask.state_by_db.is_none(), "a busy asker sends no state");
        assert_eq!(from_mid.state, RegisterStateReply::NotAtCut);
        assert_eq!(
            from_behind.state,
            RegisterStateReply::NotAtCut,
            "a busy answerer compares nothing"
        );
        assert_eq!(busy, 2, "one skipped check as asker and one as answerer");
        assert_eq!(behind.state_skipped_busy(), 0, "a member applying nothing is not busy");

        // Once the window is applied the fence is down and the members compare.
        apply_in_window(&behind, &configure, &vv);
        let quiet = mid.state_skipped_busy();
        let (_, reply) = exchange_with_state(&mid, &behind);
        assert!(compared(&reply).compared >= 1);
        assert_eq!(mid.state_skipped_busy(), quiet);
    }

    /// A window of document writes alone takes no guard: a check between two of its runs, at one
    /// witnessed vector, compares and is not skipped busy. Under a steady write load the check
    /// still sees what it should.
    #[test]
    fn d16_state_check_runs_while_a_window_of_documents_alone_applies() {
        let (author, _da) = open_engine();
        let orders = author.create_collection(DB, ORDERS).unwrap();
        author.insert(&orders, doc! { "_id": 0 }).unwrap();
        let before = all_entries(&author);
        let vv = author.version_vector().unwrap();
        let (mid, _dm) = open_engine();
        let (other, _do) = open_engine();
        apply_in_window(&mid, &before, &vv);
        apply_in_window(&other, &before, &vv);
        for i in 1..=20 {
            author.insert(&orders, doc! { "_id": i, "v": i }).unwrap();
        }
        let writes = entries_after(&author, &before);
        assert!(writes.iter().all(|e| e.kind.is_document()), "premise: documents alone");

        let mid = std::rc::Rc::new(mid);
        let other = std::rc::Rc::new(other);
        let seen = std::rc::Rc::new(std::cell::RefCell::new(None));
        {
            let (mid, other, seen) = (mid.clone(), other.clone(), seen.clone());
            crate::sync::race_hooks::at(crate::sync::race_hooks::Race::DocumentRun, move || {
                let (ask, reply) = exchange_with_state(&mid, &other);
                *seen.borrow_mut() =
                    Some((ask.witnessed_equals_cut, reply, mid.state_skipped_busy()));
            });
        }
        let vv = author.version_vector().unwrap();
        apply_in_window(&mid, &writes, &vv);
        let (at_cut, reply, busy) =
            seen.borrow_mut().take().expect("the check ran inside the window");
        assert!(at_cut, "premise: at one cut inside the window");
        let cmp = compared(&reply);
        assert!(cmp.compared >= 1, "the check compares inside a window of documents: {cmp:?}");
        assert!(cmp.differs.is_empty(), "{cmp:?}");
        assert_eq!(busy, 0, "a window of documents alone is not busy");
    }

    /// A snapshot pull restores state whose coverage is granted only when its last page lands:
    /// between two pages the member holds collections a member at its witnessed vector does not.
    /// Not compared until the pull is done.
    #[test]
    fn d16_state_check_skips_busy_between_a_snapshot_pulls_pages() {
        let (sender, _ds) = open_engine();
        let orders = sender.create_collection(DB, ORDERS).unwrap();
        let docs: Vec<_> =
            (0..(crate::SNAPSHOT_PAGE as i64 + 15)).map(|i| doc! { "_id": i }).collect();
        sender.insert_many(&orders, docs).unwrap();
        let (mid, _dm) = open_engine();
        let (other, _do) = open_engine();
        let mut progress = SnapshotProgress::whole_database();
        let page = sender.snapshot_page(progress.after().cloned(), None).unwrap();
        mid.apply_snapshot_page(sender.node_id(), &mut progress, &page).unwrap();
        assert!(!progress.is_complete(), "premise: the pull is between two pages");
        assert_eq!(mid.witnessed_vector().unwrap(), other.witnessed_vector().unwrap());

        mid.ignore_state_check_fence_for_test(true);
        let (_, unfenced) = exchange_with_state(&mid, &other);
        mid.ignore_state_check_fence_for_test(false);
        assert!(counted_differing(&unfenced, DB), "premise: the pages hold state: {unfenced:?}");
        for (lhs, rhs) in [(&mid, &other), (&other, &mid)] {
            let (_, reply) = exchange_with_state(lhs, rhs);
            assert_eq!(reply.state, RegisterStateReply::NotAtCut, "compared between two pages");
        }
        assert_eq!(mid.state_skipped_busy(), 2);

        while !progress.is_complete() {
            let page = sender.snapshot_page(progress.after().cloned(), None).unwrap();
            mid.apply_snapshot_page(sender.node_id(), &mut progress, &page).unwrap();
        }
        let (_, reply) = exchange_with_state(&mid, &sender);
        let cmp = compared(&reply);
        assert!(cmp.compared >= 1 && cmp.differs.is_empty(), "{cmp:?}");
    }

    /// A restart between two pages of a pull: the pull in flight is gone with the process, and
    /// its pages stand above the witnessed vector. The progress row the pages wrote marks the
    /// member busy, read in the check's own transaction, until the pull completes.
    #[test]
    fn d16_state_check_skips_busy_after_a_restart_between_a_snapshot_pulls_pages() {
        let (sender, _ds) = open_engine();
        let orders = sender.create_collection(DB, ORDERS).unwrap();
        let docs: Vec<_> =
            (0..(crate::SNAPSHOT_PAGE as i64 + 15)).map(|i| doc! { "_id": i }).collect();
        sender.insert_many(&orders, docs).unwrap();
        let (mid, dir) = open_engine();
        let (other, _do) = open_engine();
        let mut progress = SnapshotProgress::whole_database();
        let page = sender.snapshot_page(progress.after().cloned(), None).unwrap();
        mid.apply_snapshot_page(sender.node_id(), &mut progress, &page).unwrap();
        assert!(!progress.is_complete(), "premise: the pull is between two pages");
        drop(mid);
        let mid = Engine::open(&dir.path().join("kimmy.redb")).unwrap();
        assert!(
            mid.pulls_in_flight.lock().is_empty(),
            "premise: no pull in flight after a restart"
        );
        assert_eq!(mid.witnessed_vector().unwrap(), other.witnessed_vector().unwrap());

        mid.ignore_state_check_fence_for_test(true);
        let (_, unfenced) = exchange_with_state(&mid, &other);
        mid.ignore_state_check_fence_for_test(false);
        assert!(counted_differing(&unfenced, DB), "premise: the pages hold state: {unfenced:?}");
        let (ask, reply) = exchange_with_state(&mid, &other);
        assert!(ask.witnessed_equals_cut, "premise: at one cut");
        assert!(ask.state_by_db.is_none(), "a member part way through a pull sends no state");
        assert_eq!(reply.state, RegisterStateReply::NotAtCut);
        let (_, reply) = exchange_with_state(&other, &mid);
        assert_eq!(reply.state, RegisterStateReply::NotAtCut, "compared part way through a pull");
        assert_eq!(mid.state_skipped_busy(), 2);

        while !progress.is_complete() {
            let page = sender.snapshot_page(progress.after().cloned(), None).unwrap();
            mid.apply_snapshot_page(sender.node_id(), &mut progress, &page).unwrap();
        }
        let (_, reply) = exchange_with_state(&mid, &sender);
        let cmp = compared(&reply);
        assert!(cmp.compared >= 1 && cmp.differs.is_empty(), "{cmp:?}");
    }

    /// An apply that begins and ends while the check hashes, with nothing in flight when the
    /// check read the fence: the fence's sequence shows it, and the check skips busy.
    #[test]
    fn d16_state_check_skips_busy_when_an_apply_begins_and_ends_while_it_hashes() {
        let (author, _da) = open_engine();
        let orders = author.create_collection(DB, ORDERS).unwrap();
        author.insert(&orders, doc! { "_id": 1 }).unwrap();
        let entries = all_entries(&author);
        let vv = author.version_vector().unwrap();
        let (mid, _dm) = open_engine();
        let (other, _do) = open_engine();
        apply_in_window(&mid, &entries, &vv);
        apply_in_window(&other, &entries, &vv);
        let (ask, reply) = exchange_with_state(&mid, &other);
        assert!(ask.state_by_db.is_some(), "premise: a quiet member sends its state");
        assert!(compared(&reply).compared >= 1, "premise: {reply:?}");

        let mid = std::rc::Rc::new(mid);
        {
            let mid = mid.clone();
            crate::sync::race_hooks::at(crate::sync::race_hooks::Race::StateHashed, move || {
                mid.pass_through_the_state_check_fence_for_test();
            });
        }
        let (ask, reply) = exchange_with_state(&mid, &other);
        assert!(ask.witnessed_equals_cut, "premise: at one cut");
        assert!(ask.state_by_db.is_none(), "an apply that came and went while hashing is busy");
        assert_eq!(reply.state, RegisterStateReply::NotAtCut);
        assert_eq!(mid.state_skipped_busy(), 1);
    }

    /// Storage helpers for hidden-physical stops:
    /// - `ScopedRegisterAnswer::Physical` carries `recreation_logical: Some(logical_id)` for a
    ///   recreation physical and `None` for a stage physical.
    /// - `Engine::has_record_of_physical_for_stop` ignores a bare tombstone without a
    ///   `COLLECTION_BASE_OPTIONS` row when `is_loss_record == true`, returns `true` once a base
    ///   options row exists, and keeps the existing tombstone check when `is_loss_record == false`.
    #[test]
    fn scoped_physical_recreation_logical_and_loss_record_stop_check() {
        // 1. ScopedRegisterAnswer::Physical: stage -> None, recreation -> Some(logical_id).
        let (eng, _de) = open_engine();
        let orders = eng.create_collection(DB, ORDERS).unwrap();
        eng.insert(&orders, doc! { "_id": 1 }).unwrap();
        let stage = eng.create_stage(DB, STAGE, MergePolicy::Document, future_deadline()).unwrap();
        let _bind = bind_stage(&eng, DB, ORDERS, STAGE);
        assert!(eng.drop_collection(DB, ORDERS).unwrap());
        let rec = eng.create_collection(DB, ORDERS).unwrap();
        assert!(kimmy_core::logical_of_recreation(&rec.name).is_some());

        let stage_page = eng.snapshot_page(None, Some(stage.id)).unwrap();
        assert_eq!(
            stage_page.register_answer,
            Some(crate::ScopedRegisterAnswer::Physical {
                created: stage.stage.unwrap().created,
                parked: false,
                recreation_logical: None,
            }),
            "stage scoped answer must carry recreation_logical: None"
        );
        let rec_page = eng.snapshot_page(None, Some(rec.id)).unwrap();
        let rec_stamp = kimmy_core::recreation_stamp(&rec.name).unwrap();
        assert_eq!(
            rec_page.register_answer,
            Some(crate::ScopedRegisterAnswer::Physical {
                created: rec_stamp,
                parked: false,
                recreation_logical: Some(CollectionId::derive(DB, ORDERS)),
            }),
            "recreation scoped answer must carry recreation_logical: Some(logical_id)"
        );

        // 2. has_record_of_physical_for_stop: bare tombstone without base-options row is FALSE for
        //    is_loss_record == true (and TRUE for is_loss_record == false), then becomes TRUE once
        //    a base-options row is recorded.
        let (member, _dm) = open_engine();
        let phys_id = CollectionId::derive(DB, "orders.__stg.loss_phys");
        let drop_stamp =
            Stamp::new(Hlc::new(10_000, 0), NodeId::from_bytes([0x77; 16]), Epoch::ZERO);
        let created = Stamp::new(Hlc::new(20_000, 0), NodeId::from_bytes([0x77; 16]), Epoch::ZERO);
        {
            let txn = member.begin_write(WriterHolder::Ddl).unwrap();
            ended_marks::set_fact_for_test(&txn, phys_id, &drop_stamp, None).unwrap();
            txn.commit().unwrap();
        }
        assert!(
            member.has_record_of_physical_for_stop(phys_id, created, false).unwrap(),
            "non-loss-record stop counts existing tombstone as a record"
        );
        assert!(
            !member.has_record_of_physical_for_stop(phys_id, created, true).unwrap(),
            "loss-record stop must NOT count bare tombstone without base-options row as a record"
        );

        // Record a base-options row for `phys_id` -> now loss-record stop counts it as a record!
        {
            let txn = member.begin_write(WriterHolder::Ddl).unwrap();
            let opts = register::BaseOptions {
                db: DB.to_string(),
                name: "orders.__stg.loss_phys".to_string(),
                at: created.hlc,
                merge_policy: MergePolicy::Field,
                join_retention_ms: None,
                loss_limits: None,
                stage: Some(StageInfo { deadline: future_deadline() }),
            };
            register::note_base_options(&txn, &opts).unwrap();
            txn.commit().unwrap();
        }
        assert!(
            member.has_record_of_physical_for_stop(phys_id, created, true).unwrap(),
            "loss-record stop counts COLLECTION_BASE_OPTIONS row as a record"
        );
    }

    /// D16 (GC clock-skew regression):
    /// Two healthy members at exact equal `witnessed == cut` with identical history where only one
    /// member has run tombstone GC (collecting `DROP_FACTS` and `by_database`/`by_parent` marks)
    /// MUST still compare cleanly with `compared > 0` and `differs.is_empty()`.
    #[test]
    fn d16_state_hash_ignores_gc_clock_skew_and_collected_marks() {
        // Leg 1: Plain `create(orders) -> drop(orders) -> create(orders)`, one side collects DROP_FACTS.
        let (author, _da) = open_engine();
        let (m_gc, _dg) = open_engine();
        let (m_uncollected, _du) = open_engine();

        let _c1 = author.create_collection(DB, ORDERS).unwrap();
        assert!(author.drop_collection(DB, ORDERS).unwrap());
        let drop_stamp = all_entries(&author)
            .into_iter()
            .find(|e| e.kind == OpKind::DropCollection)
            .unwrap()
            .stamp;
        std::thread::sleep(std::time::Duration::from_millis(2));
        let _c2 = author.create_collection(DB, ORDERS).unwrap();

        let entries = all_entries(&author);
        let vv = author.version_vector().unwrap();
        apply_in_window(&m_gc, &entries, &vv);
        apply_in_window(&m_uncollected, &entries, &vv);

        let orders_id = CollectionId::derive(DB, ORDERS);
        let cutoff = Hlc::new(drop_stamp.hlc.wall_ms + 50_000, 0);
        collect_drops_below(&m_gc, orders_id, cutoff);

        // Premise: `m_gc` has `drops_floor == None`, `m_uncollected` has `drops_floor == Some(...)`.
        {
            let tg = m_gc.db().begin_read().unwrap();
            let tu = m_uncollected.db().begin_read().unwrap();
            assert_eq!(
                ended_marks::drops_floor(&tg, orders_id).unwrap(),
                None,
                "1A premise: GC collected DROP_FACTS on m_gc"
            );
            assert_eq!(
                ended_marks::drops_floor(&tu, orders_id).unwrap(),
                Some(drop_stamp.hlc),
                "1A premise: m_uncollected still holds DROP_FACTS"
            );
        }
        assert_eq!(
            m_gc.witnessed_vector().unwrap(),
            m_uncollected.witnessed_vector().unwrap(),
            "1A premise: exact equal witnessed vectors"
        );

        for (lhs, rhs, label) in
            [(&m_gc, &m_uncollected, "gc->uncollected"), (&m_uncollected, &m_gc, "uncollected->gc")]
        {
            let (ask, rep) = exchange_with_state(lhs, rhs);
            assert!(ask.witnessed_equals_cut, "{label}: equal cut");
            match &rep.state {
                RegisterStateReply::Compared(cmp) => {
                    assert!(cmp.compared > 0, "{label}: compared > 0");
                    assert!(
                        cmp.differs.is_empty(),
                        "{label}: GC clock skew on DROP_FACTS must NOT report differs: {:?}",
                        cmp.differs
                    );
                }
                other => panic!("{label}: expected Compared, got {other:?}"),
            }
        }

        // Leg 2: Swapped name where `by_database` and `by_parent` marks exist on one member only
        // (simulating retention collecting those marks on one member's clock first).
        let (sw_a, _dsa) = open_engine();
        let (sw_b, _dsb) = open_engine();
        let (sw_author, _dsauth) = open_engine();
        let c = sw_author.create_collection(DB, ORDERS).unwrap();
        sw_author.insert(&c, doc! { "_id": 1 }).unwrap();
        let _s =
            sw_author.create_stage(DB, STAGE, MergePolicy::Document, future_deadline()).unwrap();
        let _b = bind_stage(&sw_author, DB, ORDERS, STAGE);
        let sw_entries = all_entries(&sw_author);
        let sw_vv = sw_author.version_vector().unwrap();
        apply_in_window(&sw_a, &sw_entries, &sw_vv);
        apply_in_window(&sw_b, &sw_entries, &sw_vv);
        sync_pair(&sw_a, &sw_b);
        {
            let txn = sw_b.begin_write(WriterHolder::Ddl).unwrap();
            let mark_stamp = Stamp::new(Hlc::new(5_000, 0), sw_b.node_id(), sw_b.epoch());
            ended_marks::set_marks_for_test(&txn, CollectionId::derive(DB, ORDERS), |m| {
                m.by_database = Some(mark_stamp);
            })
            .unwrap();
            let shadow_id = CollectionId::derive(DB, &kimmy_core::vector_meta::shadow_name(ORDERS));
            ended_marks::set_marks_for_test(&txn, shadow_id, |m| {
                m.by_parent = Some(mark_stamp);
            })
            .unwrap();
            txn.commit().unwrap();
        }
        let (_ask_sw, rep_sw) = exchange_with_state(&sw_a, &sw_b);
        match &rep_sw.state {
            RegisterStateReply::Compared(cmp) => {
                assert!(cmp.compared > 0);
                assert!(
                    cmp.differs.is_empty(),
                    "1A leg 2: collected by_database/by_parent marks must NOT cause differs: {:?}",
                    cmp.differs
                );
            }
            other => panic!("1A leg 2: expected Compared, got {other:?}"),
        }
    }

    /// D16 (nameless `DROP_FACTS` regression, zero GC):
    /// `m_live` applies `create(orders) + create(gone) + drop(gone)` live (storing `DROP_FACTS`
    /// with `names: Some((DB, "gone"))`). `m_scoped` applies `create(orders)`, takes `gone`'s drop
    /// via a scoped snapshot page (`snapshot_page(None, Some(gone_id))`, storing `DROP_FACTS` with
    /// `names: None`), and reaches the exact same witnessed vector with ZERO GC. Both are healthy
    /// at exact cut and MUST compare with `compared > 0` and `differs.is_empty()`.
    #[test]
    fn d16_state_hash_ignores_nameless_drop_facts_from_scoped_snapshot() {
        let (author, _da) = open_engine();
        let (m_live, _dl) = open_engine();
        let (m_scoped, _ds) = open_engine();

        let _orders = author.create_collection(DB, ORDERS).unwrap();
        let _gone = author.create_collection(DB, "gone").unwrap();
        assert!(author.drop_collection(DB, "gone").unwrap());

        let entries = all_entries(&author);
        let vv = author.version_vector().unwrap();
        let gone_id = CollectionId::derive(DB, "gone");

        // `m_live` takes every entry live -> DROP_FACTS(gone_id) carries `names: Some((DB, "gone"))`.
        apply_in_window(&m_live, &entries, &vv);

        // `m_scoped` takes `orders` live, receives `gone`'s drop via a scoped snapshot page (which
        // stores `names: None`), and advances its witnessed vector to `vv` (zero GC!).
        let orders_only: Vec<OplogEntry> =
            entries.iter().filter(|e| e.collection != gone_id).cloned().collect();
        apply_in_window(&m_scoped, &orders_only, &vv);
        let scoped_page = author.snapshot_page(None, Some(gone_id)).unwrap();
        let mut sp = SnapshotProgress::of_collection(gone_id);
        m_scoped.apply_snapshot_page(author.node_id(), &mut sp, &scoped_page).unwrap();

        // Premises: identical witnessed vector, zero GC, and `names: Some` vs `names: None` in DROP_FACTS.
        assert_eq!(
            m_live.witnessed_vector().unwrap(),
            m_scoped.witnessed_vector().unwrap(),
            "1B premise: identical witnessed vectors"
        );
        {
            let tl = m_live.db().begin_read().unwrap();
            let ts = m_scoped.db().begin_read().unwrap();
            let live_facts = ended_marks::all_drop_facts_read(&tl).unwrap();
            let scoped_facts = ended_marks::all_drop_facts_read(&ts).unwrap();
            assert!(
                live_facts.iter().any(|f| f.scope == gone_id && f.names.is_some()),
                "1B premise: m_live holds named DROP_FACTS row for gone"
            );
            assert!(
                scoped_facts.iter().any(|f| f.scope == gone_id && f.names.is_none()),
                "1B premise: m_scoped holds nameless DROP_FACTS row for gone"
            );
        }

        for (lhs, rhs, label) in
            [(&m_live, &m_scoped, "live->scoped"), (&m_scoped, &m_live, "scoped->live")]
        {
            let (ask, rep) = exchange_with_state(lhs, rhs);
            assert!(ask.witnessed_equals_cut, "{label}: equal cut");
            match &rep.state {
                RegisterStateReply::Compared(cmp) => {
                    assert!(cmp.compared > 0, "{label}: compared > 0");
                    assert!(
                        cmp.differs.is_empty(),
                        "{label}: nameless DROP_FACTS from scoped snapshot must NOT cause differs: {:?}",
                        cmp.differs
                    );
                }
                other => panic!("{label}: expected Compared, got {other:?}"),
            }
        }
    }

    /// The abandon's residual, and that the detector SEES it (ADR-272, decision 9). A writer put back to a copy of its store from before it
    /// bound a stage, whose own-origin replay settled without the binding, abandons the stage; the abandon is final there, and when the
    /// binding reaches it later the stage stays buried. A replica stands for that member here: it takes the stage's abandon and then the
    /// binding stamped below it, while another takes them in stamp order. The two hold the same facts at the same cut, so no fact differs
    /// and nothing is repaired; the first serves the identity and the second the stage, and the observe-only state check counts the
    /// database as differing (`kimmy_register_state_differs_total`). It stays so when the binding is delivered again.
    #[test]
    fn a_member_that_applied_an_abandon_before_the_binding_below_it_differs_in_state_and_the_state_check_sees_it()
     {
        let (w, _dw) = open_engine();
        let orders = w.create_collection(DB, ORDERS).unwrap();
        w.insert(&orders, doc! { "_id": 1 }).unwrap();
        w.create_stage(DB, STAGE, MergePolicy::Document, future_deadline()).unwrap();
        let made = all_entries(&w);
        let above = made.iter().map(|e| e.stamp.hlc.wall_ms).max().unwrap();
        let stamp = |wall_ms: u64| Stamp::new(Hlc::new(wall_ms, 0), w.node_id(), w.epoch());
        let bound = OplogEntry {
            stamp: stamp(above + 5),
            kind: OpKind::BindCollection,
            collection: CollectionId::derive(DB, ORDERS),
            doc_id: None,
            body: Some(
                bson::serialize_to_vec(&CollectionBind {
                    db: DB.into(),
                    name: ORDERS.into(),
                    physical: STAGE.into(),
                })
                .unwrap(),
            ),
            meta: None,
        };
        let abandoned = OplogEntry {
            stamp: stamp(above + 10),
            kind: OpKind::AbandonStage,
            collection: CollectionId::derive(DB, ORDERS),
            doc_id: None,
            body: Some(
                bson::serialize_to_vec(&kimmy_core::StageAbandon {
                    db: DB.into(),
                    physical: STAGE.into(),
                })
                .unwrap(),
            ),
            meta: None,
        };
        let mut all = w.version_vector().unwrap();
        let all = {
            all.observe(bound.stamp);
            all.observe(abandoned.stamp);
            all
        };
        let (lost, _dl) = open_engine();
        let (kept, _dk) = open_engine();
        for (member, order) in [(&lost, [&abandoned, &bound]), (&kept, [&bound, &abandoned])] {
            apply_in_window(member, &made, &all);
            for entry in order {
                apply_in_window(member, std::slice::from_ref(entry), &all);
            }
        }
        // `kept` minted a member-local `CollectionReplaced` when its binding took effect; exchange
        // an empty peer window so both members sit at one witnessed cut without changing facts or state.
        sync_pair(&lost, &kept);
        let served = |m: &Engine| m.resolve(DB, ORDERS).map(|r| r.physical.clone()).ok();
        assert_eq!(served(&lost), Some(ORDERS.to_string()), "premise: the abandon is final there");
        assert_eq!(served(&kept), Some(STAGE.to_string()), "premise: the other serves the stage");

        for round in ["at once", "after the binding is delivered again"] {
            let (ask, reply) = exchange_with_state(&lost, &kept);
            assert!(ask.witnessed_equals_cut, "{round}: premise: the two are at one cut");
            assert!(
                reply.facts.uncollected_differing.is_empty(),
                "{round}: the facts agree, so no fact differs and nothing is repaired: {:?}",
                reply.facts.uncollected_differing
            );
            match &reply.state {
                RegisterStateReply::Compared(cmp) => {
                    assert_eq!(
                        cmp.differs,
                        vec![DB.to_string()],
                        "{round}: the state check sees it"
                    )
                }
                other => panic!("{round}: expected Compared, got {other:?}"),
            }
            // the binding delivered again settles the name again on the member where the abandon took effect: it stays buried
            apply_in_window(&lost, std::slice::from_ref(&bound), &all);
            assert_eq!(served(&lost), Some(ORDERS.to_string()), "{round}: the abandon stays final");
        }
    }
}
