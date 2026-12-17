//! Storage tests for page drops, scoped register answers, scoped hidden-physical refusal,
//! binding logical-name checks, paged register carry, chunked purge-hold release, and
//! shadow-before-parent page ordering.

#[cfg(test)]
mod inner {
    use std::path::PathBuf;
    use std::time::{Duration, SystemTime, UNIX_EPOCH};

    use bson::doc;
    use kimmy_core::{
        ChunkConfig, CollectionBind, CollectionId, DocId, Epoch, Hlc, MergePolicy, Metric, OpKind,
        OplogEntry, ProviderConfig, RegisterEvent, Stamp, VectorConfig, VectorRecord,
        VersionVector,
    };
    use redb::{ReadableDatabase, ReadableTable};

    use crate::engine::{Engine, FailPoint};
    use crate::snapshot::{
        CARRY_DROP_FACTS, CARRY_NAMES, CARRY_REGISTER_DROPS, CARRY_REGISTER_EVENTS,
        CARRY_REGISTER_PARKED, CARRY_REGISTER_STAGES, CarriedRow, CollectionState,
        ScopedRegisterAnswer, SnapshotPage, SnapshotProgress,
    };
    use crate::sync::{PeerWindow, SyncOutcome};
    use crate::tables;
    use crate::walk::WalkScope;

    const DB: &str = "shop";

    fn open_engine() -> (Engine, tempfile::TempDir) {
        let dir = tempfile::tempdir().unwrap();
        let engine = Engine::open(&dir.path().join("kimmy.redb")).unwrap();
        (engine, dir)
    }

    fn now_ms() -> u64 {
        SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_millis() as u64
    }

    fn sleep_ms(ms: u64) {
        std::thread::sleep(Duration::from_millis(ms));
    }

    fn byo_config() -> VectorConfig {
        VectorConfig {
            fields: vec!["body".into()],
            provider: ProviderConfig::Byo {},
            dim: 3,
            metric: Metric::Cosine,
            chunk: ChunkConfig::default(),
            document_prefix: None,
            query_prefix: None,
        }
    }

    fn encode_names_row(db: &str, logical: &str, physical: &str) -> Vec<u8> {
        let mut value = Vec::with_capacity(4 + db.len() + logical.len() + physical.len());
        value.extend_from_slice(&(db.len() as u16).to_be_bytes());
        value.extend_from_slice(db.as_bytes());
        value.extend_from_slice(&(logical.len() as u16).to_be_bytes());
        value.extend_from_slice(logical.as_bytes());
        value.extend_from_slice(physical.as_bytes());
        value
    }

    fn encode_stage_row(db: &str, physical: &str, created: Stamp, deadline: Hlc) -> Vec<u8> {
        let mut value = Vec::new();
        value.extend_from_slice(&created.to_key_bytes());
        value.extend_from_slice(&deadline.to_bytes());
        value.extend_from_slice(&(db.len() as u16).to_be_bytes());
        value.extend_from_slice(db.as_bytes());
        value.extend_from_slice(physical.as_bytes());
        value
    }

    fn pull_whole(joiner: &Engine, sender: &Engine) -> SnapshotProgress {
        let mut progress = SnapshotProgress::whole_database();
        for _ in 0..200 {
            if progress.is_complete() {
                return progress;
            }
            let page = sender.snapshot_page(progress.after().cloned(), None).unwrap();
            joiner.apply_snapshot_page(sender.node_id(), &mut progress, &page).unwrap();
        }
        panic!("whole-database pull did not complete in 200 pages");
    }

    fn pull_all_entries(to: &Engine, from: &Engine) {
        let entries = from.entries_for_peer(Hlc::ZERO, 100_000, WalkScope::Background).unwrap();
        if !entries.entries.is_empty() {
            to.apply_batch(&entries.entries).unwrap();
        }
    }

    fn creation_entry(engine: &Engine, db: &str, name: &str) -> OplogEntry {
        let id = CollectionId::derive(db, name);
        engine
            .entries_for_peer(Hlc::ZERO, 100_000, WalkScope::Background)
            .unwrap()
            .entries
            .into_iter()
            .find(|e| e.kind == OpKind::CreateCollection && e.collection == id)
            .expect("premise: creation entry exists")
    }

    fn bind_entry(
        by: &Engine,
        db: &str,
        logical: &str,
        physical: &str,
        wall_ms: u64,
    ) -> OplogEntry {
        OplogEntry {
            stamp: Stamp::new(Hlc::new(wall_ms, 0), by.node_id(), by.epoch()),
            kind: OpKind::BindCollection,
            collection: CollectionId::derive(db, logical),
            doc_id: None,
            body: Some(
                bson::serialize_to_vec(&CollectionBind {
                    db: db.into(),
                    name: logical.into(),
                    physical: physical.into(),
                })
                .unwrap(),
            ),
            meta: None,
        }
    }

    fn write_entry(
        by: &Engine,
        db: &str,
        coll: &str,
        doc_id: i64,
        val: &str,
        wall_ms: u64,
    ) -> OplogEntry {
        OplogEntry {
            stamp: Stamp::new(Hlc::new(wall_ms, 0), by.node_id(), by.epoch()),
            collection: CollectionId::derive(db, coll),
            kind: OpKind::Insert,
            doc_id: Some(DocId::Int64(doc_id)),
            body: Some(bson::serialize_to_vec(&doc! { "_id": doc_id, "v": val }).unwrap()),
            meta: None,
        }
    }

    fn apply_window(engine: &Engine, entries: &[OplogEntry]) -> SyncOutcome {
        let mut theirs = VersionVector::default();
        for e in entries {
            theirs.observe(e.stamp);
        }
        let mine = engine.witnessed_vector().unwrap();
        let mut outcome = SyncOutcome::default();
        engine
            .apply_peer_window_into(
                &theirs,
                Some(&mine),
                entries,
                PeerWindow {
                    scanned_to: entries.last().map_or(Hlc::ZERO, |e| e.stamp.hlc),
                    exhausted: true,
                    passed_through: None,
                    asked_partial: false,
                },
                &mut outcome,
            )
            .unwrap();
        outcome
    }

    fn total_writer_holds(engine: &Engine) -> u64 {
        engine.writer_hold().count.iter().sum()
    }

    fn carried_ids_of_table(engine: &Engine, table: u8) -> Vec<CollectionId> {
        let page = engine.snapshot_page(None, None).unwrap();
        page.carried
            .iter()
            .filter(|r| r.table == table && r.key.len() >= 8)
            .map(|r| CollectionId(u64::from_be_bytes(r.key[..8].try_into().unwrap())))
            .collect()
    }

    fn carried_count_of_table(engine: &Engine, table: u8) -> usize {
        let page = engine.snapshot_page(None, None).unwrap();
        page.carried.iter().filter(|r| r.table == table).count()
    }

    fn purge_not_before_entries(engine: &Engine) -> Vec<(CollectionId, u64)> {
        let txn = engine.db().begin_read().unwrap();
        let table = txn.open_table(tables::PURGE_NOT_BEFORE).unwrap();
        table
            .iter()
            .unwrap()
            .map(|r| {
                let (k, v) = r.unwrap();
                (CollectionId(k.value()), v.value())
            })
            .collect()
    }

    /// Page-drop handling:
    /// 1. Collection drop + recreate on sender -> receiver holding pre-drop life keeps answering
    ///    after EVERY page with no purge owed, ending on the sender's life.
    /// 2. Database drop + recreate on sender -> same guarantee.
    /// 3. Collection dropped and NOT recreated on sender -> buried on receiver.
    /// 4. Swapped logical name and its shadow are filtered out of `dropped_collections`.
    #[test]
    fn page_drop_redated_life_keeps_collection_answering_without_purge() {
        // Leg 1: collection drop + re-dated life (keep_by_page_tests world, over a WHOLE pull)
        {
            let (origin, _do) = open_engine();
            let c = origin.create_collection(DB, "items").unwrap();
            origin.insert(&c, doc! { "_id": 1, "v": "before" }).unwrap();
            let (dropper, _dd) = open_engine();
            pull_all_entries(&dropper, &origin);
            let (sender, _ds) = open_engine();
            pull_all_entries(&sender, &origin);
            let (receiver, _dr) = open_engine();
            pull_all_entries(&receiver, &origin);
            assert!(
                receiver.get_collection(DB, "items").is_ok(),
                "premise: receiver holds pre-drop life"
            );

            sleep_ms(5);
            dropper.drop_collection(DB, "items").unwrap();
            let drops: Vec<OplogEntry> = dropper
                .entries_for_peer(Hlc::ZERO, 10_000, WalkScope::Background)
                .unwrap()
                .entries
                .into_iter()
                .filter(|e| e.kind == OpKind::DropCollection)
                .collect();
            let drop_hlc = drops[0].stamp.hlc;
            sleep_ms(5);
            let on_s = sender.get_collection(DB, "items").unwrap();
            sender.insert(&on_s, doc! { "_id": 2, "v": "after" }).unwrap();
            sender.apply_batch(&drops).unwrap();
            let kept = sender.get_collection(DB, "items").unwrap();
            assert!(kept.is_redated(), "premise: sender's life is re-dated by the drop");

            let mut progress = SnapshotProgress::whole_database();
            let mut pages = 0;
            while !progress.is_complete() {
                let page = sender.snapshot_page(progress.after().cloned(), None).unwrap();
                let applied =
                    receiver.apply_snapshot_page(sender.node_id(), &mut progress, &page).unwrap();
                pages += 1;
                assert!(
                    applied.purge_pending.is_none(),
                    "re-dated life must not wait on purge at page {pages}"
                );
                assert!(
                    receiver.get_collection(DB, "items").is_ok(),
                    "collection must remain readable after page {pages}"
                );
                assert!(!receiver.purge_pending(c.id).unwrap(), "no purge owed after page {pages}");
            }
            let live = receiver.get_collection(DB, "items").unwrap();
            assert_eq!(live.created, kept.created, "receiver ends on sender's re-dated life");
            assert_eq!(live.incarnation_floor, Some(drop_hlc), "with the drop as its floor");
            assert!(receiver.get(&live, &DocId::Int64(2)).unwrap().is_some());
            assert!(receiver.get(&live, &DocId::Int64(1)).unwrap().is_none());
        }

        // Leg 2: database drop + re-dated life (whole pull)
        {
            let (origin, _do) = open_engine();
            let c = origin.create_collection(DB, "items").unwrap();
            origin.insert(&c, doc! { "_id": 1, "v": "before" }).unwrap();
            let (dropper, _dd) = open_engine();
            pull_all_entries(&dropper, &origin);
            let (sender, _ds) = open_engine();
            pull_all_entries(&sender, &origin);
            let (receiver, _dr) = open_engine();
            pull_all_entries(&receiver, &origin);

            sleep_ms(5);
            dropper.drop_database(DB).unwrap();
            let db_drops: Vec<OplogEntry> = dropper
                .entries_for_peer(Hlc::ZERO, 10_000, WalkScope::Background)
                .unwrap()
                .entries
                .into_iter()
                .filter(|e| {
                    e.kind == OpKind::DropCollection
                        && e.collection == kimmy_core::database_drop_id(DB)
                })
                .collect();
            sleep_ms(5);
            let on_s = sender.get_collection(DB, "items").unwrap();
            sender.insert(&on_s, doc! { "_id": 2, "v": "after_db_drop" }).unwrap();
            sender.apply_batch(&db_drops).unwrap();
            let kept = sender.get_collection(DB, "items").unwrap();
            assert!(kept.is_redated(), "premise: sender's life is re-dated by the database drop");

            let mut progress = SnapshotProgress::whole_database();
            while !progress.is_complete() {
                let page = sender.snapshot_page(progress.after().cloned(), None).unwrap();
                let applied =
                    receiver.apply_snapshot_page(sender.node_id(), &mut progress, &page).unwrap();
                assert!(
                    applied.purge_pending.is_none(),
                    "db-drop re-dated life must not wait on purge"
                );
                assert!(
                    receiver.get_collection(DB, "items").is_ok(),
                    "collection must keep answering"
                );
                assert!(!receiver.purge_pending(c.id).unwrap(), "no purge owed");
            }
            let live = receiver.get_collection(DB, "items").unwrap();
            assert_eq!(live.created, kept.created);
            assert!(receiver.get(&live, &DocId::Int64(2)).unwrap().is_some());
            assert!(receiver.get(&live, &DocId::Int64(1)).unwrap().is_none());
        }

        // Leg 3: negative leg — dropped and NOT recreated must still be buried
        {
            let (sender, _ds) = open_engine();
            let (receiver, _dr) = open_engine();
            let gone = sender.create_collection(DB, "gone").unwrap();
            sender.insert(&gone, doc! { "_id": 1, "v": "old" }).unwrap();
            pull_all_entries(&receiver, &sender);
            assert!(receiver.get_collection(DB, "gone").is_ok());

            sleep_ms(5);
            sender.drop_collection(DB, "gone").unwrap();
            pull_whole(&receiver, &sender);
            assert!(
                receiver.get_collection(DB, "gone").is_err(),
                "dropped collection with no recreated life must be buried"
            );
        }

        // Leg 4: sender filters swapped logical names and their shadows from `dropped_collections`
        // even when `DROP_FACTS` holds real drop facts for both the logical name and its shadow.
        {
            let (sender, _ds) = open_engine();
            let (maker, _dm) = open_engine();
            let orders = sender.create_collection(DB, "orders").unwrap();
            sender.configure_vectors(DB, "orders", byo_config()).unwrap();
            let shadow = sender.vector_collection(DB, "orders").unwrap().unwrap();
            let plain = sender.create_collection(DB, "plain_gone").unwrap();
            sender.drop_collection(DB, "plain_gone").unwrap();

            // Drop both `orders.__vectors` (via disable_vectors(drop_vectors = true)) and `orders`
            // BEFORE swapping `orders`, so `DROP_FACTS` holds real drop facts for both ids.
            sleep_ms(5);
            sender.disable_vectors(DB, "orders", true).unwrap();
            sleep_ms(5);
            sender.drop_collection(DB, "orders").unwrap();
            while sender.purge_dropped_collection(orders.id).unwrap() > 0 {}
            while sender.purge_dropped_collection(shadow.id).unwrap() > 0 {}
            {
                let txn = sender.db().begin_read().unwrap();
                assert!(
                    !crate::ended_marks::drop_facts_of(&txn, orders.id).unwrap().is_empty(),
                    "premise: DROP_FACTS holds a real drop fact for orders before swap"
                );
                assert!(
                    !crate::ended_marks::drop_facts_of(&txn, shadow.id).unwrap().is_empty(),
                    "premise: DROP_FACTS holds a real drop fact for orders.__vectors before swap"
                );
            }

            // Now swap `orders` to a stage so the register owns `orders` and its shadow.
            let stage = "orders.__stg.s1";
            let deadline = Hlc::new(now_ms() + 60_000, 0);
            maker.create_stage(DB, stage, MergePolicy::Document, deadline).unwrap();
            let c_entry = creation_entry(&maker, DB, stage);
            let b_entry = bind_entry(&maker, DB, "orders", stage, c_entry.stamp.hlc.wall_ms + 5);
            sender.apply_batch(&[c_entry]).unwrap();
            let out = apply_window(&sender, &[b_entry]);
            assert_eq!(out.unknown_collection, 0);
            sleep_ms(5);
            sender.drop_collection(DB, "orders").unwrap();

            let page = sender.snapshot_page(None, None).unwrap();
            let orders_id = orders.id;
            let shadow_id = shadow.id;
            let stage_id = CollectionId::derive(DB, stage);
            let carried_ids: Vec<CollectionId> =
                page.dropped_collections.iter().map(|(id, _)| *id).collect();
            assert!(
                carried_ids.contains(&plain.id),
                "never-swapped drop fact must stay in dropped_collections"
            );
            assert!(
                !carried_ids.contains(&orders_id),
                "swapped logical name's drop fact must be filtered from dropped_collections"
            );
            assert!(
                !carried_ids.contains(&shadow_id),
                "shadow of swapped parent's drop fact must be filtered from dropped_collections"
            );
            assert!(
                !carried_ids.contains(&stage_id),
                "stage drop must not be served in dropped_collections"
            );
        }
    }

    /// Receiver records many unheld carried drops in one batched write transaction (not one per drop).
    #[test]
    fn carried_drop_page_records_unheld_drops_in_one_write_commit() {
        let (sender_one, _ds1) = open_engine();
        sender_one.create_collection(DB, "d0").unwrap();
        sender_one.drop_collection(DB, "d0").unwrap();
        let page_one = sender_one.snapshot_page(None, None).unwrap();

        let (sender_many, _ds2) = open_engine();
        for i in 0..10 {
            let name = format!("d{i}");
            sender_many.create_collection(DB, &name).unwrap();
            sender_many.drop_collection(DB, &name).unwrap();
        }
        let page_many = sender_many.snapshot_page(None, None).unwrap();
        assert_eq!(page_many.dropped_collections.len(), 10, "premise: 10 carried drops");

        let (recv_one, _dr1) = open_engine();
        let before_one = total_writer_holds(&recv_one);
        let mut p1 = SnapshotProgress::whole_database();
        recv_one.apply_snapshot_page(sender_one.node_id(), &mut p1, &page_one).unwrap();
        let commits_one = total_writer_holds(&recv_one) - before_one;

        let (recv_many, _dr2) = open_engine();
        let before_many = total_writer_holds(&recv_many);
        let mut p2 = SnapshotProgress::whole_database();
        recv_many.apply_snapshot_page(sender_many.node_id(), &mut p2, &page_many).unwrap();
        let commits_many = total_writer_holds(&recv_many) - before_many;

        assert_eq!(
            commits_many, commits_one,
            "10 unheld carried drops must commit in the same single batch as 1 drop"
        );
        let recorded: std::collections::HashSet<CollectionId> =
            recv_many.collections_dropped().unwrap().into_iter().map(|(id, _)| id).collect();
        for i in 0..10 {
            let id = CollectionId::derive(DB, &format!("d{i}"));
            assert!(recorded.contains(&id), "drop d{i} must be recorded");
        }
    }

    /// Post-grant database tombstone sweep:
    /// 1. Runs once after grant, burying collections below the drop while keeping recreated ones.
    /// 2. Bounded retry recovers when `FailPoint::PostGrantDatabaseSweep` fails twice.
    /// 3. Exhausting retries is non-fatal (grant stands), and `collect_garbage_at` completes sweep.
    /// 4. A sweep failure inside `collect_garbage_at` is non-fatal to GC.
    #[test]
    fn post_grant_database_sweep_runs_once_retries_and_falls_back_to_gc() {
        let build_pair = || {
            let (sender, ds) = open_engine();
            let (receiver, dr) = open_engine();
            let stale = receiver.create_collection(DB, "stale").unwrap();
            receiver.insert(&stale, doc! { "_id": 1, "v": "old" }).unwrap();
            sleep_ms(5);
            sender.advance_clock_past(&Stamp::new(stale.created, receiver.node_id(), Epoch::ZERO));
            let tmp = sender.create_collection(DB, "tmp").unwrap();
            sender.insert(&tmp, doc! { "_id": 1 }).unwrap();
            sleep_ms(5);
            sender.drop_database(DB).unwrap();
            sleep_ms(5);
            let fresh = sender.create_collection(DB, "fresh").unwrap();
            sender.insert(&fresh, doc! { "_id": 2, "v": "new" }).unwrap();
            (sender, ds, receiver, dr)
        };

        // Leg 1: normal post-grant sweep
        {
            let (sender, _ds, receiver, _dr) = build_pair();
            pull_whole(&receiver, &sender);
            assert!(
                receiver.get_collection(DB, "stale").is_err(),
                "stale buried by post-grant sweep"
            );
            assert!(receiver.get_collection(DB, "fresh").is_ok(), "fresh above db drop survives");
        }

        // Leg 2: fails 2 times, succeeds on 3rd retry
        {
            let (sender, _ds, receiver, _dr) = build_pair();
            receiver.fail_next_for_test(FailPoint::PostGrantDatabaseSweep, 2);
            pull_whole(&receiver, &sender);
            assert!(receiver.get_collection(DB, "stale").is_err(), "stale buried on retry 3");
            assert!(receiver.get_collection(DB, "fresh").is_ok());
        }

        // Leg 3: fails all 3 attempts -> non-fatal, grant stands, GC completes sweep
        {
            let (sender, _ds, receiver, _dr) = build_pair();
            receiver.fail_next_for_test(FailPoint::PostGrantDatabaseSweep, 3);
            let progress = pull_whole(&receiver, &sender);
            assert!(progress.is_complete(), "pull must still complete when post-grant sweep fails");
            assert!(
                receiver.get_collection(DB, "fresh").is_ok(),
                "grant and fresh collection stand"
            );
            assert!(
                receiver.get_collection(DB, "stale").is_ok(),
                "premise: post-grant sweep exhausted its 3 retries"
            );
            receiver
                .collect_garbage_at(now_ms() + 10_000, crate::RetentionPolicy::new(3600, 3600))
                .unwrap();
            assert!(
                receiver.get_collection(DB, "stale").is_err(),
                "GC fallback completes the database tombstone sweep"
            );
        }

        // Leg 4: failure inside GC fallback is non-fatal to GC
        {
            let (sender, _ds, receiver, _dr) = build_pair();
            receiver.fail_next_for_test(FailPoint::PostGrantDatabaseSweep, 4);
            let _ = pull_whole(&receiver, &sender);
            let gc_res = receiver
                .collect_garbage_at(now_ms() + 10_000, crate::RetentionPolicy::new(3600, 3600));
            assert!(gc_res.is_ok(), "sweep failure during GC must be non-fatal: {gc_res:?}");
        }
    }

    /// Scoped `register_answer` (`Identity` vs `Physical`), coverage gate, whole-page refusal,
    /// and wire required-field checks.
    #[test]
    fn scoped_name_swapped_answer_and_guards() {
        let (sender, _ds) = open_engine();
        let (maker, _dm) = open_engine();
        let (other, _do) = open_engine();
        let (joiner, _dj) = open_engine();

        // Maker creates orders + stage and binds orders -> orders.__stg.s1 on sender.
        sender.create_collection(DB, "orders").unwrap();
        let stage = "orders.__stg.s1";
        let deadline = Hlc::new(now_ms() + 60_000, 0);
        maker.create_stage(DB, stage, MergePolicy::Document, deadline).unwrap();
        let c_stage = creation_entry(&maker, DB, stage);
        let b_stage = bind_entry(&maker, DB, "orders", stage, c_stage.stamp.hlc.wall_ms + 5);
        sender.apply_batch(std::slice::from_ref(&c_stage)).unwrap();
        let out = apply_window(&sender, &[b_stage]);
        assert_eq!(out.unknown_collection, 0);

        let orders_id = CollectionId::derive(DB, "orders");
        let stage_id = CollectionId::derive(DB, stage);

        // Leg 1: covered late write into swapped identity stops before scoped answer, becomes
        // history after `Identity` answer.
        let covered_write =
            write_entry(&maker, DB, "orders", 1, "late", c_stage.stamp.hlc.wall_ms + 2);
        let before = joiner.apply_batch(std::slice::from_ref(&covered_write)).unwrap();
        assert_eq!(
            before.unknown_collection, 1,
            "premise: unknown logical collection stops before scoped answer"
        );
        assert_eq!(before.unknown.as_ref().map(|u| u.id), Some(orders_id));

        let scoped_identity = sender.snapshot_page(None, Some(orders_id)).unwrap();
        assert_eq!(
            scoped_identity.register_answer,
            Some(ScopedRegisterAnswer::Identity),
            "swapped logical name answers Identity"
        );
        assert!(scoped_identity.dropped.is_none(), "no dropped flag on swapped identity");
        assert!(
            scoped_identity.dropped_database.is_none(),
            "no dropped_database on swapped identity"
        );
        assert!(scoped_identity.collections.is_empty());

        let mut sp = SnapshotProgress::of_collection(orders_id);
        let applied =
            joiner.apply_snapshot_page(sender.node_id(), &mut sp, &scoped_identity).unwrap();
        assert_eq!(applied.register_answer, Some(ScopedRegisterAnswer::Identity));
        assert!(sp.is_complete());

        let after = joiner.apply_batch(&[covered_write]).unwrap();
        assert_eq!(
            after.unknown_collection, 0,
            "covered late write into swapped identity is now history"
        );
        assert_eq!(after.applied, 0);

        // Leg 2: write stamped ABOVE sender's coverage still stops.
        let uncovered_write = write_entry(&other, DB, "orders", 2, "above", now_ms() + 1_000);
        let above = joiner.apply_batch(&[uncovered_write]).unwrap();
        assert_eq!(above.unknown_collection, 1, "entry above sender coverage must still stop");
        assert_eq!(above.unknown.as_ref().map(|u| u.id), Some(orders_id));

        // Leg 3: `Physical` answer does NOT populate `answered_name_swapped`.
        let scoped_physical = sender.snapshot_page(None, Some(stage_id)).unwrap();
        assert!(
            matches!(
                scoped_physical.register_answer,
                Some(ScopedRegisterAnswer::Physical { parked: false, .. })
            ),
            "stage answers Physical, got {:?}",
            scoped_physical.register_answer
        );
        let mut sp2 = SnapshotProgress::of_collection(stage_id);
        joiner.apply_snapshot_page(sender.node_id(), &mut sp2, &scoped_physical).unwrap();

        let stage_write =
            write_entry(&maker, DB, stage, 3, "in_stage", c_stage.stamp.hlc.wall_ms + 3);
        let on_stage = joiner.apply_batch(&[stage_write]).unwrap();
        assert_eq!(
            on_stage.unknown_collection, 1,
            "Physical answer must not treat writes into stage as history"
        );
        assert_eq!(on_stage.unknown.as_ref().map(|u| u.id), Some(stage_id));

        // Leg 4: whole-database page carrying `register_answer: Some(_)` is refused as corrupt.
        let mut forged_whole = sender.snapshot_page(None, None).unwrap();
        forged_whole.register_answer = Some(ScopedRegisterAnswer::Identity);
        let (recv, _dr) = open_engine();
        let mut wp = SnapshotProgress::whole_database();
        let err = recv.apply_snapshot_page(sender.node_id(), &mut wp, &forged_whole).unwrap_err();
        assert!(
            matches!(err, crate::StorageError::Corrupt(_)),
            "whole page with register_answer must be refused: {err:?}"
        );

        // Leg 5: BSON round-trip and required-field refusal when `register_answer` is missing.
        for sample in [&scoped_identity, &scoped_physical] {
            let bytes = bson::serialize_to_vec(sample).unwrap();
            let decoded: SnapshotPage = bson::deserialize_from_slice(&bytes).unwrap();
            assert_eq!(decoded.register_answer, sample.register_answer);
        }
        let mut raw_doc = bson::serialize_to_document(&scoped_identity).unwrap();
        raw_doc.remove("register_answer");
        let missing_bytes = bson::serialize_to_vec(&raw_doc).unwrap();
        assert!(
            bson::deserialize_from_slice::<SnapshotPage>(&missing_bytes).is_err(),
            "missing register_answer field must fail deserialization"
        );
    }

    /// Scoped pages never define a stage or recreation and never run register seeding.
    #[test]
    fn scoped_page_never_defines_hidden_physical_or_seeds() {
        let (sender, _ds) = open_engine();
        let (receiver, _dr) = open_engine();

        // Create a stage and bind it so it stands on sender.
        let stage = "orders.__stg.s1";
        let deadline = Hlc::new(now_ms() + 60_000, 0);
        sender.create_stage(DB, stage, MergePolicy::Document, deadline).unwrap();
        let c_stage = creation_entry(&sender, DB, stage);
        let b_stage = bind_entry(&sender, DB, "orders", stage, c_stage.stamp.hlc.wall_ms + 5);
        apply_window(&sender, &[b_stage]);
        let stage_id = CollectionId::derive(DB, stage);

        // Sender's scoped page for stage returns Physical with empty collections/docs.
        let page = sender.snapshot_page(None, Some(stage_id)).unwrap();
        assert!(matches!(page.register_answer, Some(ScopedRegisterAnswer::Physical { .. })));
        assert!(page.collections.is_empty());
        assert!(page.documents.is_empty());

        // Receiver refuses a forged scoped page defining a stage.
        let stage_meta = sender.get_collection(DB, stage).unwrap();
        let mut forged_stage = page.clone();
        forged_stage.register_answer = None;
        forged_stage.collections.push(CollectionState::from(stage_meta.clone()));
        let mut sp = SnapshotProgress::of_collection(stage_id);
        let err =
            receiver.apply_snapshot_page(sender.node_id(), &mut sp, &forged_stage).unwrap_err();
        assert!(
            matches!(err, crate::StorageError::Corrupt(_)),
            "forged scoped page defining a stage must be refused: {err:?}"
        );

        // Receiver also refuses a forged scoped page defining a recreation.
        let rec_stamp = Stamp::new(Hlc::new(now_ms(), 0), sender.node_id(), Epoch::ZERO);
        let rec_name = kimmy_core::swap::recreation_name("orders", &rec_stamp);
        let rec_id = CollectionId::derive(DB, &rec_name);
        let mut rec_state = CollectionState::from(stage_meta);
        rec_state.name = rec_name.to_string();
        rec_state.stage = None;
        let mut forged_rec = page.clone();
        forged_rec.register_answer = None;
        forged_rec.collections.push(rec_state);
        let mut sp_rec = SnapshotProgress::of_collection(rec_id);
        let err_rec =
            receiver.apply_snapshot_page(sender.node_id(), &mut sp_rec, &forged_rec).unwrap_err();
        assert!(
            matches!(err_rec, crate::StorageError::Corrupt(_)),
            "forged scoped page defining a recreation must be refused: {err_rec:?}"
        );

        // Applying a legitimate scoped page of a plain collection never runs register seeding.
        let plain = sender.create_collection(DB, "plain").unwrap();
        let plain_page = sender.snapshot_page(None, Some(plain.id)).unwrap();
        let mut sp_plain = SnapshotProgress::of_collection(plain.id);
        receiver.apply_snapshot_page(sender.node_id(), &mut sp_plain, &plain_page).unwrap();
        assert!(
            carried_ids_of_table(&receiver, CARRY_REGISTER_STAGES).is_empty(),
            "scoped page must never write register stage rows"
        );
        assert_eq!(
            carried_count_of_table(&receiver, CARRY_REGISTER_EVENTS),
            0,
            "scoped page must never seed register events"
        );
    }

    /// Binding door and paged carry both check that the stage's logical prefix matches the group
    /// name, and carry refuses any `Bind` in an unnamed group.
    #[test]
    fn binding_must_match_stage_logical_name_at_door_and_carry() {
        // Door leg: Bind under `invoices` naming `orders.__stg.s1` is refused.
        let (maker, _dm) = open_engine();
        let (receiver, _dr) = open_engine();
        let stage = "orders.__stg.s1";
        let deadline = Hlc::new(now_ms() + 60_000, 0);
        maker.create_stage(DB, stage, MergePolicy::Document, deadline).unwrap();
        let c_stage = creation_entry(&maker, DB, stage);
        let bad_bind = bind_entry(&maker, DB, "invoices", stage, c_stage.stamp.hlc.wall_ms + 5);
        receiver.apply_batch(std::slice::from_ref(&c_stage)).unwrap();
        receiver.apply_batch(std::slice::from_ref(&bad_bind)).unwrap();
        assert_eq!(
            carried_count_of_table(&receiver, CARRY_REGISTER_EVENTS),
            0,
            "mismatched Bind must be refused at the door"
        );

        // Carry leg 1: Bind in an unnamed group (no CARRY_NAMES row) is refused.
        let (sender, _ds) = open_engine();
        let mut page = sender.snapshot_page(None, None).unwrap();
        let logical_id = CollectionId::derive(DB, "invoices");
        let stamp = bad_bind.stamp;
        let mut event_key = Vec::with_capacity(52);
        event_key.extend_from_slice(&logical_id.0.to_be_bytes());
        event_key.extend_from_slice(&stamp.to_key_bytes());
        let event = RegisterEvent::Bind { physical: stage.to_string() };
        page.versions.observe(stamp);
        page.carried.push(CarriedRow {
            table: CARRY_REGISTER_EVENTS,
            key: serde_bytes::ByteBuf::from(event_key),
            value: serde_bytes::ByteBuf::from(event.encode()),
        });
        let (joiner1, _dj1) = open_engine();
        let mut p1 = SnapshotProgress::whole_database();
        let err1 = joiner1.apply_snapshot_page(sender.node_id(), &mut p1, &page).unwrap_err();
        assert!(
            matches!(err1, crate::StorageError::Corrupt(_)),
            "Bind in unnamed group must be refused: {err1:?}"
        );

        // Carry leg 2: Bind with CARRY_NAMES for `invoices` AND a real CARRY_REGISTER_STAGES row
        // for `orders.__stg.s1` is refused because the stage belongs to `orders`, not `invoices`.
        let name_val = encode_names_row(DB, "invoices", "invoices");
        page.carried.push(CarriedRow {
            table: CARRY_NAMES,
            key: serde_bytes::ByteBuf::from(logical_id.0.to_be_bytes().to_vec()),
            value: serde_bytes::ByteBuf::from(name_val),
        });
        let stage_id = CollectionId::derive(DB, stage);
        let stage_val = encode_stage_row(DB, stage, c_stage.stamp, deadline);
        page.carried.push(CarriedRow {
            table: CARRY_REGISTER_STAGES,
            key: serde_bytes::ByteBuf::from(stage_id.0.to_be_bytes().to_vec()),
            value: serde_bytes::ByteBuf::from(stage_val),
        });
        let (joiner2, _dj2) = open_engine();
        let mut p2 = SnapshotProgress::whole_database();
        let err2 = joiner2.apply_snapshot_page(sender.node_id(), &mut p2, &page).unwrap_err();
        assert!(
            matches!(err2, crate::StorageError::Corrupt(_)),
            "Bind naming stage of another logical name must be refused in carry: {err2:?}"
        );
    }

    /// A stage row carried in `CARRY_REGISTER_STAGES` created above page 1's grant is dropped.
    #[test]
    fn stage_created_above_grant_is_not_applied() {
        let (sender, _ds) = open_engine();
        let (joiner, _dj) = open_engine();
        let s1 = "orders.__stg.s1";
        let deadline = Hlc::new(now_ms() + 60_000, 0);
        sender.create_stage(DB, s1, MergePolicy::Document, deadline).unwrap();
        let c1 = creation_entry(&sender, DB, s1);
        let b1 = bind_entry(&sender, DB, "orders", s1, c1.stamp.hlc.wall_ms + 5);
        apply_window(&sender, &[b1]);

        let mut page = sender.snapshot_page(None, None).unwrap();
        // Inject a second stage row created strictly above page.versions (the grant).
        let s2 = "orders.__stg.s2";
        let s2_id = CollectionId::derive(DB, s2);
        let future_hlc = Hlc::new(now_ms() + 500_000, 0);
        let future_stamp = Stamp::new(future_hlc, sender.node_id(), Epoch::ZERO);
        let stage_val = encode_stage_row(DB, s2, future_stamp, deadline);
        page.carried.push(CarriedRow {
            table: CARRY_REGISTER_STAGES,
            key: serde_bytes::ByteBuf::from(s2_id.0.to_be_bytes().to_vec()),
            value: serde_bytes::ByteBuf::from(stage_val),
        });

        let mut progress = SnapshotProgress::whole_database();
        joiner.apply_snapshot_page(sender.node_id(), &mut progress, &page).unwrap();
        assert!(progress.is_complete());
        let held = carried_ids_of_table(&joiner, CARRY_REGISTER_STAGES);
        assert!(held.contains(&CollectionId::derive(DB, s1)), "in-grant stage s1 applied");
        assert!(!held.contains(&s2_id), "above-grant stage s2 must not be applied");
    }

    /// Paged register carry:
    /// - Multi-page carry with crash/resume preserves `carried_facts` and clears on grant.
    /// - Lost-progress restart from page 1 converges cleanly.
    /// - Row written between pages above grant is ignored.
    /// - Half-joined joiner serving a snapshot leaks no staged carry rows.
    /// - Restart from page 1 against a second peer converges on plain and vector collections.
    /// - Chunked apply (`chunk=1`) holds `PURGE_NOT_BEFORE = u64::MAX`, preserves it across
    ///   page 1, releases it in the grant txn, and keeps every `ENDED_MARKS.by_register` mark
    ///   and `REGISTER_DROPS` row.
    /// - Multiple drops of a collection are carried in `DROP_FACTS` regardless of horizon, and
    ///   parked events ride `CARRY_REGISTER_PARKED`.
    #[test]
    fn paged_register_carry_resume_isolation_restart_and_chunked_purge_hold() {
        let (sender, _ds) = open_engine();
        let (maker, _dm) = open_engine();

        // Build several swaps + drops so register carry has multiple stages, events, drop facts,
        // and register drops.
        let mut prev_wall = now_ms();
        let mut buried_stages = Vec::new();
        for i in 0..4 {
            let logical = format!("grp{i}");
            let s1 = format!("{logical}.__stg.a1");
            let s2 = format!("{logical}.__stg.a2");
            let deadline = Hlc::new(prev_wall + 120_000, 0);
            maker.create_stage(DB, &s1, MergePolicy::Document, deadline).unwrap();
            let c1 = creation_entry(&maker, DB, &s1);
            let w1 = c1.stamp.hlc.wall_ms.max(prev_wall) + 2;
            let b1 = bind_entry(&maker, DB, &logical, &s1, w1);
            sender.apply_batch(&[c1]).unwrap();
            apply_window(&sender, &[b1]);

            maker.create_stage(DB, &s2, MergePolicy::Document, deadline).unwrap();
            let c2 = creation_entry(&maker, DB, &s2);
            let w2 = c2.stamp.hlc.wall_ms.max(w1) + 2;
            let b2 = bind_entry(&maker, DB, &logical, &s2, w2);
            sender.apply_batch(&[c2]).unwrap();
            apply_window(&sender, &[b2]);
            buried_stages.push(CollectionId::derive(DB, &s1));
            prev_wall = w2 + 2;
        }
        // Drop one swapped logical name so sender records a real REGISTER_DROPS row.
        sleep_ms(3);
        sender.drop_collection(DB, "grp1").unwrap();
        assert!(
            carried_count_of_table(&sender, CARRY_REGISTER_DROPS) > 0,
            "premise: sender holds REGISTER_DROPS row after dropping swapped grp1"
        );
        // Drop + recreate + drop again on a plain collection (two drops carried in DROP_FACTS).
        let p = sender.create_collection(DB, "reborn").unwrap();
        sleep_ms(3);
        sender.drop_collection(DB, "reborn").unwrap();
        sleep_ms(3);
        let _ = sender.create_collection(DB, "reborn").unwrap();
        sleep_ms(3);
        sender.drop_collection(DB, "reborn").unwrap();
        // Also park a register event on sender (stage created, bind stamped ahead of position).
        let parked_stage = "grp0.__stg.parked";
        let deadline = Hlc::new(prev_wall + 120_000, 0);
        maker.create_stage(DB, parked_stage, MergePolicy::Document, deadline).unwrap();
        let c_park = creation_entry(&maker, DB, parked_stage);
        sender.apply_batch(std::slice::from_ref(&c_park)).unwrap();
        let parked_bind =
            bind_entry(&maker, DB, "grp0", parked_stage, c_park.stamp.hlc.wall_ms + 50);
        // Apply as a non-window batch (beyond peer vector) or via apply_batch without advancing window.
        sender.apply_batch(&[parked_bind]).unwrap();

        let full_page = sender.snapshot_page(None, None).unwrap();
        assert!(
            full_page.carried.iter().any(|r| r.table == CARRY_DROP_FACTS),
            "premise: DROP_FACTS carried"
        );
        // Check whether DROP_FACTS carries BOTH drop timestamps for `reborn`.
        {
            let txn = sender.db().begin_read().unwrap();
            let facts = crate::ended_marks::drop_facts_of(&txn, p.id).unwrap();
            assert_eq!(facts.len(), 2, "premise: sender holds both drops of reborn in DROP_FACTS");
        }

        // Multi-page carry + crash/resume + half-joined snapshot isolation + carried_facts.
        sender.set_snapshot_room_for_test(Some(900));
        let (joiner, _dj) = open_engine();
        let mut progress = SnapshotProgress::whole_database();

        // Apply page 1.
        let page1 = sender.snapshot_page(progress.after().cloned(), None).unwrap();
        assert!(page1.next.is_some(), "premise: room forces multiple carry pages");
        joiner.apply_snapshot_page(sender.node_id(), &mut progress, &page1).unwrap();
        assert!(
            !progress.carried_facts().is_empty(),
            "carried_facts recorded in progress on carry page"
        );

        // Half-joined joiner serving a snapshot must not leak staged carry rows (neither register
        // events nor buried stages that exist only in REGISTER_CARRY).
        let half_page = joiner.snapshot_page(None, None).unwrap();
        assert!(
            half_page.carried.iter().all(|r| r.table != CARRY_REGISTER_EVENTS),
            "half-joined joiner must not leak staged register events"
        );
        let half_stage_ids: Vec<CollectionId> = half_page
            .carried
            .iter()
            .filter(|r| r.table == CARRY_REGISTER_STAGES && r.key.len() >= 8)
            .map(|r| CollectionId(u64::from_be_bytes(r.key[..8].try_into().unwrap())))
            .collect();
        for buried in &buried_stages {
            assert!(
                !half_stage_ids.contains(buried),
                "half-joined joiner must not leak staged buried stage {buried}"
            );
        }

        // Write a new stage + bind on sender BETWEEN page 1 and page 2 (above grant).
        // Advance `maker`'s clock past `prev_wall` (earlier synthetic bind entries pushed
        // `sender.versions[maker]` ahead of wall clock) so `c_late` is strictly above `page1`'s grant.
        // The stage is of a name no earlier stage lives under: a bind of `grp0` would bury a stage the first page read,
        // above its grant, and the join restarts for that by design, its new grant covering the late stage. Both entries
        // cross in a window: with no window, an entry of `maker`'s stamped above the parked bind stands behind it and is
        // not applied, so whether the sender held the late stage at all turned on the wall time since `c_park`.
        let late_stage = "fresh.__stg.late";
        maker.advance_clock_past(&Stamp::new(
            Hlc::new(prev_wall + 100, 0),
            maker.node_id(),
            maker.epoch(),
        ));
        maker.create_stage(DB, late_stage, MergePolicy::Document, deadline).unwrap();
        let c_late = creation_entry(&maker, DB, late_stage);
        assert!(
            c_late.stamp.hlc > page1.versions.get(c_late.stamp.origin()),
            "premise: late stage creation is strictly above page 1's grant"
        );
        let b_late = bind_entry(&maker, DB, "fresh", late_stage, c_late.stamp.hlc.wall_ms + 5);
        let late_window = apply_window(&sender, &[c_late, b_late]);
        assert_eq!(late_window.ddl, 2, "premise: the sender takes the late stage and its bind");

        // Simulate crash/resume by round-tripping `SnapshotProgress` through BSON.
        let saved = bson::serialize_to_vec(&progress).unwrap();
        let mut resumed: SnapshotProgress = bson::deserialize_from_slice(&saved).unwrap();
        assert_eq!(
            resumed.carried_facts(),
            progress.carried_facts(),
            "carried_facts survives restart"
        );

        // Finish pull with chunk=1 so every chunk boundary and purge-hold release is exercised.
        joiner.set_register_apply_chunk_for_test(Some(1));
        for _ in 0..200 {
            if resumed.is_complete() {
                break;
            }
            let page = sender.snapshot_page(resumed.after().cloned(), None).unwrap();
            let applied =
                joiner.apply_snapshot_page(sender.node_id(), &mut resumed, &page).unwrap();
            assert_eq!(
                applied.restarts, 0,
                "premise: the late stage buries nothing the first page read"
            );
        }
        assert!(resumed.is_complete(), "resumed pull completed");
        assert!(resumed.carried_facts().is_empty(), "carried_facts cleared on grant");
        sender.set_snapshot_room_for_test(None);
        assert!(
            carried_ids_of_table(&sender, CARRY_REGISTER_STAGES)
                .contains(&CollectionId::derive(DB, late_stage)),
            "premise: the sender carries the late stage"
        );
        sender.set_snapshot_room_for_test(Some(900));
        assert!(
            !carried_ids_of_table(&joiner, CARRY_REGISTER_STAGES)
                .contains(&CollectionId::derive(DB, late_stage)),
            "stage created between pages above grant must not be applied"
        );
        {
            let txn = joiner.db().begin_read().unwrap();
            let j_facts = crate::ended_marks::drop_facts_of(&txn, p.id).unwrap();
            assert_eq!(j_facts.len(), 2, "both DROP_FACTS rows for reborn carried to joiner");
            for buried in &buried_stages {
                assert!(
                    crate::ended_marks::register_mark_present(&txn, *buried).unwrap(),
                    "ENDED_MARKS.by_register preserved across 1-row chunked carry for {buried}"
                );
            }
        }
        assert!(
            carried_count_of_table(&joiner, CARRY_REGISTER_DROPS) > 0,
            "REGISTER_DROPS preserved across 1-row chunked carry"
        );
        // Verify a historical REGISTER_DROPS row whose DROP_FACTS row was already collected is
        // preserved directly from CARRY_REGISTER_DROPS across chunked apply.
        {
            sender.set_snapshot_room_for_test(None);
            let mut stripped_page = sender.snapshot_page(None, None).unwrap();
            stripped_page.carried.retain(|r| r.table != CARRY_DROP_FACTS);
            assert!(
                stripped_page.carried.iter().any(|r| r.table == CARRY_REGISTER_DROPS),
                "premise: page still carries REGISTER_DROPS after DROP_FACTS collection"
            );
            let (j_rd, _djrd) = open_engine();
            j_rd.set_register_apply_chunk_for_test(Some(1));
            let mut prd = SnapshotProgress::whole_database();
            j_rd.apply_snapshot_page(sender.node_id(), &mut prd, &stripped_page).unwrap();
            assert!(
                carried_count_of_table(&j_rd, CARRY_REGISTER_DROPS) > 0,
                "collected-fact REGISTER_DROPS row must be preserved by carry apply"
            );
            sender.set_snapshot_room_for_test(Some(900));
        }
        assert!(
            purge_not_before_entries(&joiner).iter().all(|(_, until)| *until != u64::MAX),
            "no u64::MAX purge hold may remain after grant commits"
        );

        // Lost-progress restart from page 1 converges cleanly.
        let (joiner_restart, _djr) = open_engine();
        let mut p_lost = SnapshotProgress::whole_database();
        let p1 = sender.snapshot_page(None, None).unwrap();
        joiner_restart.apply_snapshot_page(sender.node_id(), &mut p_lost, &p1).unwrap();
        sender.set_snapshot_room_for_test(None);
        let done = pull_whole(&joiner_restart, &sender);
        assert!(done.is_complete());
        {
            let txn = joiner_restart.db().begin_read().unwrap();
            for buried in &buried_stages {
                assert!(crate::ended_marks::register_mark_present(&txn, *buried).unwrap());
            }
        }

        // Real product-code chunked purge hold (`u64::MAX` written by `settle_register_with_hold_in_txn`
        // even when `purge_deferral == 0`), preserved across page 1 of a restarted pull, and
        // released in the grant transaction. Tested for both `purge_deferral == 0` and `> 0`.
        for deferral in [Duration::ZERO, Duration::from_secs(30)] {
            let (j_hold, _djh) = open_engine();
            j_hold.set_purge_deferral(deferral);
            // Stand up `grp0` on the joiner with a live document so the prefix chunk's burial of
            // `grp0` queues a real purge with rows.
            let standing_grp0 = j_hold.create_collection(DB, "grp0").unwrap();
            j_hold.insert(&standing_grp0, doc! { "_id": 1, "v": "held_before_swap" }).unwrap();
            let grp0_id = standing_grp0.id;

            // Build a single-page snapshot from `sender` and append a corrupt unnamed-group `Bind`
            // at the tail so `chunk = 1` commits `grp0`'s prefix chunk (burying `grp0` with
            // `hold_purge = true`) and then aborts in the grant transaction before release.
            sender.set_snapshot_room_for_test(None);
            let mut interrupted_page = sender.snapshot_page(None, None).unwrap();
            let tail_stamp = Stamp::new(Hlc::new(prev_wall + 1, 0), maker.node_id(), maker.epoch());
            let mut bad_key = Vec::with_capacity(52);
            bad_key.extend_from_slice(&u64::MAX.to_be_bytes());
            bad_key.extend_from_slice(&tail_stamp.to_key_bytes());
            let bad_event = RegisterEvent::Bind { physical: "ghost.__stg.z1".into() };
            interrupted_page.versions.observe(tail_stamp);
            interrupted_page.carried.push(CarriedRow {
                table: CARRY_REGISTER_EVENTS,
                key: serde_bytes::ByteBuf::from(bad_key),
                value: serde_bytes::ByteBuf::from(bad_event.encode()),
            });

            j_hold.set_register_apply_chunk_for_test(Some(1));
            let mut p_abort = SnapshotProgress::whole_database();
            let err = j_hold
                .apply_snapshot_page(sender.node_id(), &mut p_abort, &interrupted_page)
                .unwrap_err();
            assert!(
                matches!(err, crate::StorageError::Corrupt(_)),
                "premise: corrupt tail aborts grant after prefix chunks commit: {err:?}"
            );
            assert!(
                j_hold.get_collection(DB, "grp0").is_err(),
                "premise: prefix chunk buried standing grp0"
            );
            assert!(
                j_hold.purge_pending(grp0_id).unwrap(),
                "premise: buried grp0 still has unpurged rows"
            );
            assert!(
                purge_not_before_entries(&j_hold).contains(&(grp0_id, u64::MAX)),
                "prefix chunk apply must write (grp0, u64::MAX) into PURGE_NOT_BEFORE (deferral={deferral:?})"
            );
            assert_eq!(
                j_hold.purge_deferred_until(grp0_id).unwrap(),
                Some(u64::MAX),
                "purger must hold grp0 indefinitely while carry is uncommitted"
            );

            // Restart a clean multi-page pull: page 1 must NOT clear the u64::MAX hold.
            sender.set_snapshot_room_for_test(Some(900));
            let mut pr = SnapshotProgress::whole_database();
            let first = sender.snapshot_page(None, None).unwrap();
            assert!(first.next.is_some(), "premise: restarted pull spans multiple pages");
            j_hold.apply_snapshot_page(sender.node_id(), &mut pr, &first).unwrap();
            assert!(
                purge_not_before_entries(&j_hold).contains(&(grp0_id, u64::MAX)),
                "page 1 must not clear a carry-held u64::MAX purge hold"
            );
            assert_eq!(
                j_hold.purge_deferred_until(grp0_id).unwrap(),
                Some(u64::MAX),
                "purger still defers grp0 across page 1 of restarted pull"
            );

            // Complete the clean pull through the grant transaction -> hold is released/lowered.
            while !pr.is_complete() {
                let pg = sender.snapshot_page(pr.after().cloned(), None).unwrap();
                j_hold.apply_snapshot_page(sender.node_id(), &mut pr, &pg).unwrap();
            }
            let after_grant = purge_not_before_entries(&j_hold);
            assert!(
                after_grant.iter().all(|(_, u)| *u != u64::MAX),
                "grant txn must release/lower every u64::MAX hold"
            );
            if deferral.is_zero() {
                assert_eq!(
                    j_hold.purge_deferred_until(grp0_id).unwrap(),
                    None,
                    "zero deferral removes the PURGE_NOT_BEFORE row in the grant txn"
                );
                assert!(
                    j_hold.purge_dropped_collection(grp0_id).unwrap() > 0,
                    "purging grp0's rows proceeds once grant releases the hold"
                );
                assert!(!j_hold.purge_pending(grp0_id).unwrap(), "grp0 rows fully purged");
            } else {
                assert!(
                    after_grant.iter().any(|(id, u)| *id == grp0_id && *u > 0 && *u < u64::MAX),
                    "non-zero deferral lowers u64::MAX to a finite deadline"
                );
            }
            sender.set_snapshot_room_for_test(None);
        }

        // Verify CARRY_REGISTER_PARKED carries parked register events (G3).
        {
            let (s_park, _dsp) = open_engine();
            let (m_park, _dmp) = open_engine();
            let stg = "parkme.__stg.p1";
            let dl = Hlc::new(now_ms() + 120_000, 0);
            m_park.create_stage(DB, stg, MergePolicy::Document, dl).unwrap();
            let c_p = creation_entry(&m_park, DB, stg);
            let b_p = bind_entry(&m_park, DB, "parkme", stg, c_p.stamp.hlc.wall_ms + 5);
            // Applying via `apply_batch` (outside a contiguous peer window) leaves `m_park`'s
            // advertised position below `b_p`, so `b_p` is parked in `REGISTER_INFO`.
            s_park.apply_batch(&[c_p, b_p]).unwrap();
            let pg = s_park.snapshot_page(None, None).unwrap();
            assert!(
                pg.carried.iter().any(|r| r.table == CARRY_REGISTER_PARKED),
                "parked register event must ride CARRY_REGISTER_PARKED"
            );
        }

        // Restart from page 1 against a second peer holding plain life + vector collection above drop.
        {
            let (peer1, _dp1) = open_engine();
            let (peer2, _dp2) = open_engine();
            let (j2, _dj2) = open_engine();

            let plain_old = peer2.create_collection(DB, "notes").unwrap();
            peer2.insert(&plain_old, doc! { "_id": 1, "v": "old" }).unwrap();
            let docs_old = peer2.create_collection(DB, "docs").unwrap();
            peer2.configure_vectors(DB, "docs", byo_config()).unwrap();
            let docs_old_sh = peer2.vector_collection(DB, "docs").unwrap().unwrap();
            sleep_ms(5);
            peer2.drop_collection(DB, "notes").unwrap();
            peer2.drop_collection(DB, "docs").unwrap();
            while peer2.purge_dropped_collection(plain_old.id).unwrap() > 0 {}
            while peer2.purge_dropped_collection(docs_old.id).unwrap() > 0 {}
            while peer2.purge_dropped_collection(docs_old_sh.id).unwrap() > 0 {}
            sleep_ms(5);
            let plain_new = peer2.create_collection(DB, "notes").unwrap();
            peer2.insert(&plain_new, doc! { "_id": 2, "v": "live" }).unwrap();
            let docs_new = peer2.create_collection(DB, "docs").unwrap();
            peer2.configure_vectors(DB, "docs", byo_config()).unwrap();
            let shadow = peer2.vector_collection(DB, "docs").unwrap().unwrap();
            let v_hlc =
                Hlc::new(peer2.logical_clock_wall_ms().max(docs_new.created.wall_ms) + 5, 0);
            let rec = VectorRecord {
                source: DocId::Int64(10),
                chunk: 0,
                source_hlc: v_hlc,
                source_node: peer2.node_id(),
                source_epoch: Epoch::ZERO,
                source_lives: Vec::new(),
                marker: false,
                set: v_hlc,
                source_oldest: None,
                vector: vec![1.0, 0.0, 0.0],
                text: "hello".into(),
                config: None,
                text_fp: None,
            };
            peer2.put_vectors(&shadow, &DocId::Int64(10), &[rec]).unwrap();

            peer1.create_collection(DB, "temp_p1").unwrap();
            let mut p = SnapshotProgress::whole_database();
            let p1_page = peer1.snapshot_page(None, None).unwrap();
            j2.apply_snapshot_page(peer1.node_id(), &mut p, &p1_page).unwrap();

            let done2 = pull_whole(&j2, &peer2);
            assert!(done2.is_complete());
            let notes_on_j2 = j2.get_collection(DB, "notes").unwrap();
            assert!(j2.get(&notes_on_j2, &DocId::Int64(2)).unwrap().is_some());
            assert!(j2.get(&notes_on_j2, &DocId::Int64(1)).unwrap().is_none());
            let shadow_on_j2 = j2.vector_collection(DB, "docs").unwrap().unwrap();
            assert_eq!(
                j2.count(&shadow_on_j2, WalkScope::Background).unwrap(),
                1,
                "vector chunk above drop arrived cleanly"
            );
        }
    }

    /// Swap join variants (sender-only with database drop above binding, joiner-only)
    /// converge cleanly and destroy no late body.
    #[test]
    fn swap_join_variants_preserve_late_bodies() {
        // Variant 1: swap known to sender only, with database drop above binding (read after post-grant sweep).
        {
            let (sender, _ds) = open_engine();
            let (joiner, _dj) = open_engine();
            let (maker, _dm) = open_engine();

            let pre_drop_orders = joiner.create_collection(DB, "orders").unwrap();
            sleep_ms(5);
            sender.advance_clock_past(&Stamp::new(
                pre_drop_orders.created,
                joiner.node_id(),
                Epoch::ZERO,
            ));

            let s1 = "orders.__stg.s1";
            let deadline = Hlc::new(now_ms() + 60_000, 0);
            maker.create_stage(DB, s1, MergePolicy::Document, deadline).unwrap();
            let c1 = creation_entry(&maker, DB, s1);
            let b1 = bind_entry(&maker, DB, "orders", s1, c1.stamp.hlc.wall_ms + 5);
            sender.apply_batch(&[c1]).unwrap();
            apply_window(&sender, &[b1]);
            sleep_ms(5);
            sender.drop_database(DB).unwrap();
            sleep_ms(5);
            let after = sender.create_collection(DB, "after_drop").unwrap();
            sender.insert(&after, doc! { "_id": 1, "v": "kept" }).unwrap();

            pull_whole(&joiner, &sender);
            assert!(
                joiner.get_collection(DB, "orders").is_err(),
                "pre-drop orders buried by post-grant sweep"
            );
            assert!(
                joiner.get_collection(DB, "after_drop").is_ok(),
                "post-drop collection survives"
            );
        }

        // Variant 2: swap known to joiner only; sender has a write to another collection.
        {
            let (sender, _ds) = open_engine();
            let (joiner, _dj) = open_engine();
            let (maker, _dm) = open_engine();

            let s1 = "orders.__stg.s1";
            let deadline = Hlc::new(now_ms() + 60_000, 0);
            maker.create_stage(DB, s1, MergePolicy::Document, deadline).unwrap();
            let c1 = creation_entry(&maker, DB, s1);
            let b1 = bind_entry(&maker, DB, "orders", s1, c1.stamp.hlc.wall_ms + 5);
            joiner.apply_batch(&[c1]).unwrap();
            apply_window(&joiner, &[b1]);
            let stg = joiner.get_collection(DB, s1).unwrap();
            joiner.insert(&stg, doc! { "_id": 99, "v": "late_body" }).unwrap();

            let other = sender.create_collection(DB, "other").unwrap();
            sender.insert(&other, doc! { "_id": 1, "v": "from_sender" }).unwrap();
            pull_whole(&joiner, &sender);

            let stg_after = joiner.get_collection(DB, s1).unwrap();
            assert_eq!(
                joiner.get(&stg_after, &DocId::Int64(99)).unwrap().unwrap().get_str("v").unwrap(),
                "late_body",
                "join destroys no late body on joiner's bound stage"
            );
            assert!(joiner.get_collection(DB, "other").is_ok());
        }
    }

    /// End-to-end page-order test: when a shadow page arrives BEFORE its parent page carrying a
    /// drop floor `D`, the receiver converges with ONLY chunks made from versions `> D`.
    #[test]
    fn shadow_page_before_parent_page_with_floor_converges() {
        // Pick a collection name whose shadow id sorts strictly BEFORE its parent id so that a
        // whole-database snapshot delivers the shadow before the parent naturally.
        let parent_name = (0..1000)
            .map(|i| format!("articles_{i}"))
            .find(|name| {
                CollectionId::derive(DB, &format!("{name}.__vectors")).0
                    < CollectionId::derive(DB, name).0
            })
            .expect("premise: find a name whose shadow id < parent id");
        let shadow_name = format!("{parent_name}.__vectors");

        let (sender, _ds) = open_engine();
        let (joiner, _dj) = open_engine();

        // Both start with incarnation 1 and a chunk from incarnation 1 (below future floor D).
        let p1 = sender.create_collection(DB, &parent_name).unwrap();
        sender.configure_vectors(DB, &parent_name, byo_config()).unwrap();
        let sh1 = sender.vector_collection(DB, &parent_name).unwrap().unwrap();
        let old_hlc = Hlc::new(sender.logical_clock_wall_ms().max(p1.created.wall_ms) + 2, 0);
        let old_rec = VectorRecord {
            source: DocId::Int64(1),
            chunk: 0,
            source_hlc: old_hlc,
            source_node: sender.node_id(),
            source_epoch: Epoch::ZERO,
            source_lives: Vec::new(),
            marker: false,
            set: old_hlc,
            source_oldest: None,
            vector: vec![1.0, 0.0, 0.0],
            text: "old".into(),
            config: None,
            text_fp: None,
        };
        sender.put_vectors(&sh1, &DocId::Int64(1), &[old_rec]).unwrap();
        pull_all_entries(&joiner, &sender);
        assert_eq!(
            joiner.count(&sh1, WalkScope::Background).unwrap(),
            1,
            "premise: joiner holds old chunk"
        );

        // Sender drops parent at D, recreates it, and writes a fresh chunk strictly above D.
        sleep_ms(5);
        sender.drop_collection(DB, &parent_name).unwrap();
        while sender.purge_dropped_collection(p1.id).unwrap() > 0 {}
        while sender.purge_dropped_collection(sh1.id).unwrap() > 0 {}
        sleep_ms(5);
        let p2 = sender.create_collection(DB, &parent_name).unwrap();
        sender.configure_vectors(DB, &parent_name, byo_config()).unwrap();
        let sh2 = sender.vector_collection(DB, &parent_name).unwrap().unwrap();
        let new_hlc = Hlc::new(sender.logical_clock_wall_ms().max(p2.created.wall_ms) + 5, 0);
        let new_rec = VectorRecord {
            source: DocId::Int64(2),
            chunk: 0,
            source_hlc: new_hlc,
            source_node: sender.node_id(),
            source_epoch: Epoch::ZERO,
            source_lives: Vec::new(),
            marker: false,
            set: new_hlc,
            source_oldest: None,
            vector: vec![0.0, 1.0, 0.0],
            text: "new".into(),
            config: None,
            text_fp: None,
        };
        sender.put_vectors(&sh2, &DocId::Int64(2), &[new_rec]).unwrap();

        // Leg 1: scoped shadow page applied FIRST, then scoped parent page carrying floor D.
        {
            let (j_scoped, _djs) = open_engine();
            j_scoped.create_collection(DB, &parent_name).unwrap();
            j_scoped.configure_vectors(DB, &parent_name, byo_config()).unwrap();
            let j_sh = j_scoped.vector_collection(DB, &parent_name).unwrap().unwrap();
            let old_rec_j = VectorRecord {
                source: DocId::Int64(1),
                chunk: 0,
                source_hlc: old_hlc,
                source_node: sender.node_id(),
                source_epoch: Epoch::ZERO,
                source_lives: Vec::new(),
                marker: false,
                set: old_hlc,
                source_oldest: None,
                vector: vec![1.0, 0.0, 0.0],
                text: "old".into(),
                config: None,
                text_fp: None,
            };
            j_scoped.put_vectors(&j_sh, &DocId::Int64(1), &[old_rec_j]).unwrap();

            let shadow_id = CollectionId::derive(DB, &shadow_name);
            let parent_id = CollectionId::derive(DB, &parent_name);
            let shadow_page = sender.snapshot_page(None, Some(shadow_id)).unwrap();
            let parent_page = sender.snapshot_page(None, Some(parent_id)).unwrap();
            let mut sp_sh = SnapshotProgress::of_collection(shadow_id);
            j_scoped.apply_snapshot_page(sender.node_id(), &mut sp_sh, &shadow_page).unwrap();
            let mut sp_pa = SnapshotProgress::of_collection(parent_id);
            j_scoped.apply_snapshot_page(sender.node_id(), &mut sp_pa, &parent_page).unwrap();

            let sh_after = j_scoped.vector_collection(DB, &parent_name).unwrap().unwrap();
            assert_eq!(
                j_scoped.count(&sh_after, WalkScope::Background).unwrap(),
                1,
                "only the post-floor chunk survives"
            );
            let chunks = j_scoped.get_vectors(&sh_after, &DocId::Int64(2)).unwrap();
            assert_eq!(chunks.len(), 1, "post-floor chunk for doc 2 is held");
            let gone = j_scoped.get_vectors(&sh_after, &DocId::Int64(1)).unwrap();
            assert!(gone.is_empty(), "pre-floor chunk for doc 1 was swept");
        }

        // Leg 2: whole-database pull where shadow id < parent id (shadow page arrives first).
        pull_whole(&joiner, &sender);
        let sh_after = joiner.vector_collection(DB, &parent_name).unwrap().unwrap();
        assert_eq!(
            joiner.count(&sh_after, WalkScope::Background).unwrap(),
            1,
            "whole pull converges to only post-floor chunk"
        );
        assert_eq!(joiner.get_vectors(&sh_after, &DocId::Int64(2)).unwrap().len(), 1);
        assert!(joiner.get_vectors(&sh_after, &DocId::Int64(1)).unwrap().is_empty());
    }

    /// On a half-joined sender that has restored a standing recreation collection before its
    /// `RegisterEvent::Create` has been applied from the staged carry, `scoped_register_answer`
    /// decodes the real author `Stamp` from the recreation's name instead of synthesizing a
    /// zero-node stamp.
    #[test]
    fn scoped_register_answer_decodes_standing_recreation_stamp_before_register_event_lands() {
        let (sender, _ds) = open_engine();
        let (maker, _dm) = open_engine();

        // Create and bind a stage for `orders`, drop `orders`, then recreate `orders` so `sender`
        // holds a real recreation physical (`orders.__recreate.<hex>`).
        let stage = "orders.__stg.s1";
        let deadline = Hlc::new(now_ms() + 60_000, 0);
        maker.create_stage(DB, stage, MergePolicy::Document, deadline).unwrap();
        let c_stage = creation_entry(&maker, DB, stage);
        let b_stage = bind_entry(&maker, DB, "orders", stage, c_stage.stamp.hlc.wall_ms + 5);
        sender.apply_batch(std::slice::from_ref(&c_stage)).unwrap();
        let out = apply_window(&sender, &[b_stage]);
        assert_eq!(out.unknown_collection, 0);
        sleep_ms(5);
        sender.drop_collection(DB, "orders").unwrap();
        sleep_ms(5);
        let rec = sender.create_collection(DB, "orders").unwrap();
        let expected_stamp = kimmy_core::recreation_stamp(&rec.name)
            .expect("premise: recreated swapped collection uses a stamped recreation name");
        assert_ne!(
            expected_stamp.node,
            kimmy_core::NodeId::from_bytes([0u8; 16]),
            "premise: recreation stamp carries a real author node id"
        );

        // Apply only page 1 of a multi-page pull into `half_joiner` so the standing recreation
        // collection is restored while `RegisterEvent::Create` remains staged (not in REGISTER).
        sender.set_snapshot_room_for_test(Some(900));
        let (half_joiner, _dh) = open_engine();
        let mut progress = SnapshotProgress::whole_database();
        let page1 = sender.snapshot_page(None, None).unwrap();
        assert!(page1.next.is_some(), "premise: multi-page pull leaves register staged on page 1");
        half_joiner.apply_snapshot_page(sender.node_id(), &mut progress, &page1).unwrap();
        assert!(
            half_joiner.get_collection(DB, &rec.name).is_ok(),
            "premise: standing recreation collection restored on page 1"
        );
        assert_eq!(
            carried_count_of_table(&half_joiner, CARRY_REGISTER_EVENTS),
            0,
            "premise: REGISTER is still empty on half-joined sender"
        );

        let scoped = half_joiner.snapshot_page(None, Some(rec.id)).unwrap();
        assert_eq!(
            scoped.register_answer,
            Some(ScopedRegisterAnswer::Physical {
                created: expected_stamp,
                parked: false,
                recreation_logical: Some(CollectionId::derive(DB, "orders")),
            }),
            "half-joined standing recreation must answer with the real decoded author stamp"
        );
    }

    /// Source guard: no production code outside `Engine::create_stage`'s own definition and
    /// `Engine::begin_out_stage` (which mints the move-only `PendingBind` token) calls
    /// `create_stage(`.
    #[test]
    fn no_production_caller_of_create_stage() {
        let workspace_root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .parent()
            .unwrap()
            .parent()
            .unwrap()
            .to_path_buf();
        let crates_dir = workspace_root.join("crates");
        let mut violations = Vec::new();

        fn walk_rs(dir: &std::path::Path, out: &mut Vec<PathBuf>) {
            for entry in std::fs::read_dir(dir).unwrap() {
                let path = entry.unwrap().path();
                if path.is_dir() {
                    walk_rs(&path, out);
                } else if path.extension().and_then(|e| e.to_str()) == Some("rs") {
                    out.push(path);
                }
            }
        }

        for crate_entry in std::fs::read_dir(&crates_dir).unwrap() {
            let src_dir = crate_entry.unwrap().path().join("src");
            if !src_dir.is_dir() {
                continue;
            }
            let mut files = Vec::new();
            walk_rs(&src_dir, &mut files);
            for file in files {
                let name = file.file_name().and_then(|n| n.to_str()).unwrap_or("");
                if name.ends_with("_tests.rs") || name.ends_with("_bench.rs") {
                    continue;
                }
                let text = std::fs::read_to_string(&file).unwrap();
                let mut in_cfg_test = false;
                let mut brace_depth: usize = 0;
                let mut test_start_depth: Option<usize> = None;
                let mut saw_cfg_test_attr = false;
                for (idx, line) in text.lines().enumerate() {
                    let trimmed = line.trim();
                    if trimmed.starts_with("//") {
                        continue;
                    }
                    if trimmed == "#[cfg(test)]" {
                        saw_cfg_test_attr = true;
                        continue;
                    }
                    let opens = line.matches('{').count();
                    let closes = line.matches('}').count();
                    if saw_cfg_test_attr {
                        if opens > 0 {
                            in_cfg_test = true;
                            test_start_depth = Some(brace_depth);
                            saw_cfg_test_attr = false;
                        } else if trimmed.ends_with(';') {
                            saw_cfg_test_attr = false;
                            continue;
                        }
                    }
                    if !in_cfg_test && line.contains("create_stage(") {
                        let is_def = trimmed.starts_with("pub fn create_stage(")
                            || trimmed.starts_with("pub(crate) fn create_stage(")
                            || trimmed.starts_with("fn create_stage(");
                        let is_begin_out_stage = name == "engine.rs"
                            && trimmed
                                == "let stage_meta = self.create_stage(db, &physical, policy, deadline)?;";
                        if !is_def && !is_begin_out_stage {
                            violations.push(format!(
                                "{}:{}: {}",
                                file.strip_prefix(&workspace_root).unwrap().display(),
                                idx + 1,
                                trimmed
                            ));
                        }
                    }
                    brace_depth = brace_depth.saturating_add(opens).saturating_sub(closes);
                    if in_cfg_test && test_start_depth.is_some_and(|start| brace_depth <= start) {
                        in_cfg_test = false;
                        test_start_depth = None;
                    }
                }
            }
        }
        assert!(
            violations.is_empty(),
            "production callers of create_stage found:\n{}",
            violations.join("\n")
        );
    }

    /// A stage's names row crosses a join with no grant filter, while its stage row is held to the grant. A joiner that has the row of
    /// a stage created at the sender between pages, and not the stage, does not take the stage for ended: a record of it waits, untold,
    /// and when the stage's creation then arrives the stage lives here with no loss told.
    #[test]
    fn a_names_row_that_crosses_a_join_above_the_grant_does_not_tell_a_record_before_its_stage_lives()
     {
        let (sender, _ds) = open_engine();
        let (maker, _dm) = open_engine();
        let mut prev_wall = now_ms();
        for i in 0..4 {
            let logical = format!("grp{i}");
            let s1 = format!("{logical}.__stg.a1");
            let s2 = format!("{logical}.__stg.a2");
            let deadline = Hlc::new(prev_wall + 120_000, 0);
            maker.create_stage(DB, &s1, MergePolicy::Document, deadline).unwrap();
            let c1 = creation_entry(&maker, DB, &s1);
            let w1 = c1.stamp.hlc.wall_ms.max(prev_wall) + 2;
            let b1 = bind_entry(&maker, DB, &logical, &s1, w1);
            apply_window(&sender, &[c1, b1]);
            maker.create_stage(DB, &s2, MergePolicy::Document, deadline).unwrap();
            let c2 = creation_entry(&maker, DB, &s2);
            let w2 = c2.stamp.hlc.wall_ms.max(w1) + 2;
            let b2 = bind_entry(&maker, DB, &logical, &s2, w2);
            apply_window(&sender, &[c2, b2]);
            prev_wall = w2 + 2;
        }
        sender.set_snapshot_room_for_test(Some(900));
        let (joiner, _dj) = open_engine();
        let mut progress = SnapshotProgress::whole_database();
        let page1 = sender.snapshot_page(progress.after().cloned(), None).unwrap();
        assert!(page1.next.is_some(), "premise: several pages");
        assert!(
            page1.carried.iter().all(|r| r.table != CARRY_NAMES),
            "premise: page 1 carries no names row"
        );
        joiner.apply_snapshot_page(sender.node_id(), &mut progress, &page1).unwrap();

        let late_stage = "fresh.__stg.late";
        let deadline = Hlc::new(prev_wall + 120_000, 0);
        maker.advance_clock_past(&Stamp::new(
            Hlc::new(prev_wall + 100, 0),
            maker.node_id(),
            maker.epoch(),
        ));
        maker.create_stage(DB, late_stage, MergePolicy::Document, deadline).unwrap();
        let c_late = creation_entry(&maker, DB, late_stage);
        assert!(
            c_late.stamp.hlc > page1.versions.get(c_late.stamp.origin()),
            "premise: above the grant"
        );
        let w = apply_window(&sender, std::slice::from_ref(&c_late));
        assert_eq!(w.ddl, 1, "premise: the sender takes the late stage");
        let mut names_carried = 0;
        for _ in 0..200 {
            if progress.is_complete() {
                break;
            }
            let page = sender.snapshot_page(progress.after().cloned(), None).unwrap();
            names_carried += page
                .carried
                .iter()
                .filter(|r| {
                    r.table == CARRY_NAMES
                        && r.key.as_slice()
                            == CollectionId::derive(DB, late_stage).0.to_be_bytes().as_slice()
                })
                .count();
            joiner.apply_snapshot_page(sender.node_id(), &mut progress, &page).unwrap();
        }
        assert!(progress.is_complete());
        assert!(
            names_carried > 0,
            "premise: the stage's names row crossed the join after the first page"
        );
        assert!(
            joiner.get_collection(DB, late_stage).is_err(),
            "premise: the stage was never created at the joiner"
        );
        let named = {
            let txn = joiner.begin_write(crate::WriterHolder::Ddl).unwrap();
            let named = crate::register::physical_named(
                &txn,
                CollectionId::derive(DB, late_stage),
                DB,
                "fresh",
            )
            .unwrap();
            txn.abort().unwrap();
            named
        };
        assert_eq!(
            named.as_deref(),
            Some(late_stage),
            "premise: the joiner holds the stage's names row"
        );
        // a record of a write lost to the late stage, minted elsewhere, reaches the joiner in a window
        let (a, _da) = open_engine();
        let loss = kimmy_core::OutLoss {
            db: DB.into(),
            name: "fresh".into(),
            physical: CollectionId::derive(DB, late_stage),
            loser: Stamp::new(
                Hlc::new(50, 0),
                kimmy_core::NodeId::from_bytes([3; 16]),
                Epoch::ZERO,
            ),
            image: None,
            cut: false,
            cell: None,
        };
        let rec = {
            let txn = a.begin_write(crate::WriterHolder::Replication).unwrap();
            let e = a.mint_out_loss_in_txn(&txn, &DocId::Int64(7), loss).unwrap().unwrap();
            txn.commit().unwrap();
            e
        };
        apply_window(&joiner, std::slice::from_ref(&rec));
        let count = |table| {
            let txn = joiner.db().begin_read().unwrap();
            crate::out_loss::carried_rows(&txn, table).unwrap().len()
        };
        let told = || {
            joiner.entries_for_peer(Hlc::ZERO, 100_000, WalkScope::Background).unwrap();
            let txn = joiner.db().begin_read().unwrap();
            let t = txn.open_table(tables::OPLOG).unwrap();
            t.iter()
                .unwrap()
                .filter(|r| {
                    let (k, v) = r.as_ref().unwrap();
                    crate::codec::decode_oplog_entry(k.value(), v.value()).unwrap().kind
                        == OpKind::OutReplaced
                })
                .count()
        };
        assert_eq!(
            (count(crate::out_loss::Carried::Records), count(crate::out_loss::Carried::Pending)),
            (0, 1),
            "the record waits: nothing here says the stage ended"
        );
        assert_eq!(told(), 0, "and is untold");
        apply_window(&joiner, std::slice::from_ref(&c_late));
        assert!(joiner.get_collection(DB, late_stage).is_ok(), "the stage lives at the joiner");
        assert_eq!(told(), 0, "not told while the stage lives here");
    }
}
