//! Storage tests for `append_only` collections, schema 15 -> 16 upgrade,
//! backup/restore and snapshot preservation, concurrent creation convergence,
//! divergence detection, and replicated mutation handling.

use bson::doc;
use kimmy_core::{
    CollectionCreate, CollectionId, DocId, Epoch, Hlc, MergePolicy, NodeId, OpKind, OplogEntry,
    Stamp,
};

use crate::format::{BuildVersions, read_sidecar};
use crate::migrate::{SCHEMA_VERSION, UPGRADES_FROM};
use crate::{Engine, RefusedKind, StorageError, WalkScope};

fn open_temp() -> (tempfile::TempDir, Engine) {
    let dir = tempfile::tempdir().unwrap();
    let engine = Engine::open(&dir.path().join("kimmy.redb")).unwrap();
    (dir, engine)
}

fn schema_15_build() -> BuildVersions {
    BuildVersions {
        schema: UPGRADES_FROM,
        upgrades_from: UPGRADES_FROM,
        written_by: kimmy_core::build::UPGRADES_FROM_RELEASE.into(),
        ..BuildVersions::ours()
    }
}

#[test]
fn schema_15_store_upgrades_in_place_with_existing_collections_defaulting_append_only_false() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("kimmy.redb");
    {
        let old = Engine::open_as(&path, None, &schema_15_build()).unwrap();
        let c = old.create_collection("shop", "orders").unwrap();
        old.insert(&c, doc! { "_id": "o1", "amount": 42 }).unwrap();
    }
    assert_eq!(read_sidecar(&path).unwrap().schema, 15);

    {
        let upgraded = Engine::open(&path).expect("schema 15 store upgrades cleanly to schema 16");
        let orders = upgraded.get_collection("shop", "orders").unwrap();
        assert!(!orders.append_only, "existing schema-15 collection defaults to append_only=false");
        let kept = upgraded.get(&orders, &DocId::String("o1".into())).unwrap().unwrap();
        assert_eq!(kept.get_i32("amount").unwrap(), 42);

        let events = upgraded
            .create_collection_with_options("shop", "events", MergePolicy::Document, None, true)
            .unwrap();
        assert!(events.append_only);
        assert_eq!(events.merge_policy, MergePolicy::Document);
    }

    assert_eq!(read_sidecar(&path).unwrap().schema, SCHEMA_VERSION);

    // Schema-15 build refuses the upgraded schema-16 store and writes nothing.
    match Engine::open_as(&path, None, &schema_15_build()) {
        Err(StorageError::RefusedStore { kind: RefusedKind::Newer, why }) => {
            assert!(why.contains("storage schema 16"), "{why}");
        }
        Err(other) => panic!("expected Newer refusal, got {other}"),
        Ok(_) => panic!("expected schema-15 build to refuse schema-16 store"),
    }
}

#[test]
fn backup_restore_and_snapshot_preserve_append_only_without_counting_replicated_mutations() {
    let (_d_src, src) = open_temp();
    let ao = src
        .create_collection_with_options("shop", "events", MergePolicy::Document, None, true)
        .unwrap();
    let plain = src
        .create_collection_with_options("shop", "orders", MergePolicy::Field, None, false)
        .unwrap();
    src.insert(&ao, doc! { "_id": "e1", "seq": 1 }).unwrap();
    src.insert(&plain, doc! { "_id": "o1", "seq": 1 }).unwrap();

    // 1. Backup and restore round-trip.
    let mut backup = Vec::new();
    src.backup_to(&mut backup, WalkScope::Request).unwrap();
    let restore_dir = tempfile::tempdir().unwrap();
    let restore_path = restore_dir.path().join("restored.redb");
    crate::backup::restore(&restore_path, &mut backup.as_slice()).unwrap();
    let restored = Engine::open(&restore_path).unwrap();
    assert!(restored.get_collection("shop", "events").unwrap().append_only);
    assert!(!restored.get_collection("shop", "orders").unwrap().append_only);
    assert_eq!(restored.append_only_replicated_mutations(), 0);

    // 2. Whole-database snapshot transfer round-trip.
    let (_d_dst, dst) = open_temp();
    let mut progress = crate::SnapshotProgress::whole_database();
    let mut cursor = None;
    loop {
        let page = src.snapshot_page(cursor, None).unwrap();
        let next = page.next.clone();
        dst.apply_snapshot_page(src.node_id(), &mut progress, &page).unwrap();
        if next.is_none() {
            break;
        }
        cursor = next;
    }
    assert!(
        dst.get_collection("shop", "events").unwrap().append_only,
        "snapshot transfer preserves append_only=true"
    );
    assert!(
        !dst.get_collection("shop", "orders").unwrap().append_only,
        "snapshot transfer preserves append_only=false"
    );
    assert_eq!(
        dst.append_only_replicated_mutations(),
        0,
        "snapshot documents (Position::Hold) must not count as replicated append-only mutations"
    );
}

#[test]
fn replicated_update_and_replace_on_append_only_are_applied_warned_and_counted() {
    let (_d_a, a) = open_temp();
    let (_d_b, b) = open_temp();

    // Member B holds `events` as append_only=true; Member A creates it non-append_only and mutates.
    let ao_b = b
        .create_collection_with_options("shop", "events", MergePolicy::Document, None, true)
        .unwrap();
    let plain_a = a
        .create_collection_with_options("shop", "events", MergePolicy::Document, None, false)
        .unwrap();

    // Initial insert on A replicated to B: NOT counted as mutation.
    a.insert(&plain_a, doc! { "_id": "e1", "v": 1 }).unwrap();
    let insert_entries = a.entries_for_peer(Hlc::ZERO, 100, WalkScope::Request).unwrap();
    let insert_entry =
        insert_entries.entries.iter().find(|e| e.kind == OpKind::Insert).unwrap().clone();
    let (applied, insert_logs) =
        crate::log_capture::logged(|| b.apply_remote(&ao_b, &insert_entry).unwrap());
    assert!(applied);
    assert_eq!(b.append_only_replicated_mutations(), 0);
    assert!(!insert_logs.contains("applied replicated mutation to append-only collection"));

    // Replace on A replicated to B: applied, warned, counted once.
    a.replace(&plain_a, &DocId::String("e1".into()), doc! { "_id": "e1", "v": 2 }, false).unwrap();
    let all_a = a.entries_for_peer(Hlc::ZERO, 100, WalkScope::Request).unwrap();
    let replace_entry = all_a.entries.iter().find(|e| e.kind == OpKind::Replace).unwrap().clone();

    let (applied, logs) =
        crate::log_capture::logged(|| b.apply_remote(&ao_b, &replace_entry).unwrap());
    assert!(applied, "replicated replace must be applied, never refused");
    assert_eq!(b.append_only_replicated_mutations(), 1);
    assert!(
        logs.contains("applied replicated mutation to append-only collection"),
        "expected WARN log, got: {logs}"
    );
    let doc_on_b = b.get(&ao_b, &DocId::String("e1".into())).unwrap().unwrap();
    assert_eq!(doc_on_b.get_i32("v").unwrap(), 2);

    // Duplicate resend of the same Replace entry must NOT double-count.
    assert!(!b.apply_remote(&ao_b, &replace_entry).unwrap());
    assert_eq!(b.append_only_replicated_mutations(), 1);

    // Synthesized replicated Update entry on B: applied, warned, counted.
    let update_stamp = Stamp::new(
        Hlc::new(replace_entry.stamp.hlc.wall_ms + 10, 0),
        NodeId::generate(),
        Epoch::ZERO,
    );
    let update_entry = OplogEntry {
        stamp: update_stamp,
        kind: OpKind::Update,
        collection: ao_b.id,
        doc_id: Some(DocId::String("e1".into())),
        body: Some(bson::serialize_to_vec(&doc! { "_id": "e1", "v": 3 }).unwrap()),
        meta: None,
    };
    let (applied, logs2) =
        crate::log_capture::logged(|| b.apply_remote(&ao_b, &update_entry).unwrap());
    assert!(applied, "replicated update must be applied, never refused");
    assert_eq!(b.append_only_replicated_mutations(), 2);
    assert!(logs2.contains("applied replicated mutation to append-only collection"), "{logs2}");

    // Replicated Delete (e.g. from ddl erasure or TTL expiry): applied, NOT counted or warned.
    let delete_stamp =
        Stamp::new(Hlc::new(update_stamp.hlc.wall_ms + 10, 0), NodeId::generate(), Epoch::ZERO);
    let delete_entry = OplogEntry {
        stamp: delete_stamp,
        kind: OpKind::Delete,
        collection: ao_b.id,
        doc_id: Some(DocId::String("e1".into())),
        body: None,
        meta: None,
    };
    let (applied, del_logs) =
        crate::log_capture::logged(|| b.apply_remote(&ao_b, &delete_entry).unwrap());
    assert!(applied);
    assert_eq!(b.append_only_replicated_mutations(), 2, "replicated delete does not increment");
    assert!(!del_logs.contains("applied replicated mutation to append-only collection"));
}

#[test]
fn concurrent_create_with_conflicting_append_only_converges_in_both_orders() {
    let base = crate::physical_now_ms();
    let coll_id = CollectionId::derive("shop", "events");

    let make_create =
        |wall_ms: u64, node: NodeId, policy: MergePolicy, append_only: bool| OplogEntry {
            stamp: Stamp::new(Hlc::new(wall_ms, 0), node, Epoch::ZERO),
            kind: OpKind::CreateCollection,
            collection: coll_id,
            doc_id: None,
            body: Some(
                bson::serialize_to_vec(&CollectionCreate {
                    db: "shop".into(),
                    name: "events".into(),
                    merge_policy: policy,
                    validator: None,
                    join_retention_ms: None,
                    loss_limits: None,
                    stage: None,
                    indexes: Vec::new(),
                    validator_changed: None,
                    append_only,
                })
                .unwrap(),
            ),
            meta: None,
        };

    // Case 1: Same exact (Hlc, merge_policy) tie, differing only in append_only.
    let c_false = make_create(base - 1_000, NodeId::generate(), MergePolicy::Document, false);
    let c_true = make_create(base - 1_000, NodeId::generate(), MergePolicy::Document, true);

    let (_d1, m1) = open_temp();
    m1.apply_batch(&[c_false.clone(), c_true.clone()]).unwrap();
    let (_d2, m2) = open_temp();
    m2.apply_batch(&[c_true.clone(), c_false.clone()]).unwrap();

    let meta1 = m1.get_collection("shop", "events").unwrap();
    let meta2 = m2.get_collection("shop", "events").unwrap();
    assert_eq!(
        meta1.append_only, meta2.append_only,
        "same-HLC tie must converge identically in both apply orders"
    );
    // On equal (Hlc, merge_policy), options_rise compares serialized JSON bytes (`}` = 0x7D > `,` = 0x2C).
    assert!(
        !meta1.append_only,
        "greater JSON encoding wins deterministically on equal (Hlc, policy)"
    );

    // Case 2: Later HLC wins regardless of apply order (later non-append_only beats earlier append_only).
    let earlier_true = make_create(base - 2_000, NodeId::generate(), MergePolicy::Document, true);
    let later_false = make_create(base - 1_000, NodeId::generate(), MergePolicy::Document, false);

    let (_d3, m3) = open_temp();
    m3.apply_batch(&[earlier_true.clone(), later_false.clone()]).unwrap();
    let (_d4, m4) = open_temp();
    m4.apply_batch(&[later_false, earlier_true]).unwrap();

    assert_eq!(
        m3.get_collection("shop", "events").unwrap().append_only,
        m4.get_collection("shop", "events").unwrap().append_only
    );
    assert!(!m3.get_collection("shop", "events").unwrap().append_only);
}

#[test]
fn register_detector_state_hash_detects_append_only_divergence() {
    let (_d1, e1) = open_temp();
    let (_d2, e2) = open_temp();

    e1.create_collection_with_options("shop", "events", MergePolicy::Document, None, false)
        .unwrap();
    e2.create_collection_with_options("shop", "events", MergePolicy::Document, None, true).unwrap();

    let v1 = e1.version_vector().unwrap();
    let v2 = e2.version_vector().unwrap();
    let ask1 = e1.register_detector_ask(&v1, None, &Default::default()).unwrap();
    let ask2 = e2.register_detector_ask(&v2, None, &Default::default()).unwrap();
    assert_ne!(
        ask1.state_by_db.unwrap().get("shop"),
        ask2.state_by_db.unwrap().get("shop"),
        "divergence detector must distinguish differing append_only flags"
    );
}

#[test]
fn system_and_shadow_collections_are_never_append_only() {
    let opts_sys = crate::register::BaseOptions::of_creation(
        "__kimmy",
        "__webhooks",
        Hlc::new(10, 0),
        MergePolicy::Document,
        None,
        None,
        None,
        true,
    );
    assert!(!opts_sys.append_only, "system collections cannot be append_only");

    let opts_shadow = crate::register::BaseOptions::of_creation(
        "shop",
        "events.__vectors",
        Hlc::new(10, 0),
        MergePolicy::Document,
        None,
        None,
        None,
        true,
    );
    assert!(!opts_shadow.append_only, "vector shadows cannot be append_only");
}
