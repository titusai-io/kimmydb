//! A standing vector shadow that owes a sweep of its own, by the marker on its row and with no drop record under its id,
//! is not moved below what it owes when its parent's drop is kept. The sibling of the shadow with a record of its own:
//! the amount a shadow owes is the greater of its record and its marker, and each is read.

use kimmy_core::vector_meta::shadow_name;
use kimmy_core::{CollectionId, Hlc, OpKind, ProviderConfig, Stamp, VectorConfig};

use redb::ReadableTable;

use crate::gone_arm_guard_tests::{engine, everything};
use crate::{Engine, tables};

fn later() {
    std::thread::sleep(std::time::Duration::from_millis(5));
}

fn orders_id() -> CollectionId {
    CollectionId::derive("shop", "orders")
}

fn byo_config() -> VectorConfig {
    VectorConfig {
        fields: vec!["text".into()],
        provider: ProviderConfig::Byo {},
        dim: 4,
        metric: Default::default(),
        document_prefix: None,
        query_prefix: None,
        chunk: Default::default(),
    }
}

fn floor_of_row(e: &Engine, name: &str) -> Option<Hlc> {
    e.get_collection("shop", name).unwrap().incarnation_floor
}

/// Say, in the stored row of `shop.<name>`, that a sweep up to `owed` is owed.
fn plant_marker(e: &Engine, name: &str, owed: Stamp) {
    let txn = e.begin_write(crate::WriterHolder::Ddl).unwrap();
    {
        let mut collections = txn.open_table(tables::COLLECTIONS).unwrap();
        let mut row: serde_json::Value = serde_json::from_slice(
            collections.get(("shop", name)).unwrap().expect("premise: the row").value(),
        )
        .unwrap();
        row.as_object_mut()
            .unwrap()
            .insert("sweep_owed".into(), serde_json::to_value(owed).unwrap());
        let bytes = serde_json::to_vec(&row).unwrap();
        collections.insert(("shop", name), bytes.as_slice()).unwrap();
    }
    txn.commit().unwrap();
}

#[test]
fn keeping_the_parent_does_not_move_a_shadow_below_the_sweep_its_own_row_says_is_owed() {
    let shadow = shadow_name("orders");
    let (a, _da) = engine();
    let (m, dm) = engine();
    let (d, _dd) = engine();
    a.create_collection("shop", "orders").unwrap();
    m.apply_batch(&everything(&a)).unwrap();
    later();
    a.drop_collection("shop", "orders").unwrap();
    let dropped = a.collection_dropped_at(orders_id()).unwrap().expect("premise: the record");
    let the_drop = everything(&a)
        .into_iter()
        .find(|e| e.kind == OpKind::DropCollection && e.collection == orders_id())
        .expect("premise: the drop's entry");
    later();
    d.create_collection("shop", "other").unwrap();
    let owed = everything(&d).last().expect("premise: an entry").stamp;
    assert!(owed.hlc > dropped.hlc.successor(), "premise: well above the parent's drop");
    later();
    m.configure_vectors("shop", "orders", byo_config()).unwrap();
    plant_marker(&m, &shadow, owed);
    let before = m.get_collection("shop", &shadow).unwrap();
    assert_eq!(
        (
            m.collection_dropped_at(CollectionId::derive("shop", &shadow)).unwrap(),
            before.sweep_owed
        ),
        (None, Some(owed)),
        "premise: no record under the shadow's id, and the marker on its row"
    );
    assert!(before.created > owed.hlc, "premise: the shadow stands above what it owes");
    m.apply_batch(std::slice::from_ref(&the_drop)).unwrap();
    assert_eq!(
        m.get_collection("shop", "orders").unwrap().created,
        dropped.hlc.successor(),
        "premise: the parent is kept and re-dated"
    );
    let created = m.get_collection("shop", &shadow).unwrap().created;
    assert!(created > owed.hlc, "the shadow stays above what it owes: {created:?}");
    m.close().unwrap();
    let m = Engine::open(&dm.path().join("kimmy.redb")).unwrap();
    m.reconcile_late_drops().unwrap();
    assert_eq!(
        floor_of_row(&m, &shadow),
        Some(owed.hlc),
        "a start sweeps the shadow at what its row says is owed"
    );
}
