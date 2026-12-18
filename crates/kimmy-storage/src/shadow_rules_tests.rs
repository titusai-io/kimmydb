//! Vector shadow standing and chunk rules:
//!
//! - Rule 1 (the chunk rule): a non-empty chunk is dead iff its source version is at or below its
//!   parent's floor, on every route (never reading the parent's document row). An empty set is a
//!   delete fact, not a chunk, and is judged by its own row stamp against the shadow's floor.
//! - Rule 2 (one predicate for whether a shadow stands): a shadow stands iff its parent holds a
//!   vector configuration above the floor, OR it holds a non-empty chunk made from a version above
//!   the floor, OR it holds a delete fact (a chunk tombstone or an empty set) above the floor, OR
//!   it holds a definition of the shadow's own (ordinary index or index tombstone) above the floor.
//!   Member-local removal records and the empty-sets collected cutoff are never read by Rule 2.
//! - A fact of those kinds arriving where the shadow is gone remakes the shadow and applies the
//!   fact with no stop where the parent stands; where the parent is gone the row is left.

use bson::doc;
use kimmy_core::{
    ChunkSource, CollectionId, DocId, Epoch, Hlc, IndexField, NodeId, OpKind, OplogEntry,
    ProviderConfig, VectorConfig, VectorRecord, vector_meta,
};
use redb::{ReadableDatabase, ReadableTable};

use crate::{Engine, WalkScope, codec, tables};

const DB: &str = "shop";
const COLL: &str = "orders";
const BATCH: usize = 1024;

fn engine() -> (Engine, tempfile::TempDir) {
    let dir = tempfile::tempdir().unwrap();
    (Engine::open(&dir.path().join("kimmy.redb")).unwrap(), dir)
}

fn later() {
    std::thread::sleep(std::time::Duration::from_millis(6));
}

fn shadow_name() -> String {
    vector_meta::shadow_name(COLL)
}

fn orders_id() -> CollectionId {
    CollectionId::derive(DB, COLL)
}

fn shadow_id() -> CollectionId {
    CollectionId::derive(DB, &shadow_name())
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

fn chunk_of(source: i64, source_hlc: Hlc, text: &str) -> VectorRecord {
    VectorRecord {
        source: DocId::Int64(source),
        chunk: 0,
        source_hlc,
        source_node: NodeId::from_bytes([0; 16]),
        source_epoch: Epoch::ZERO,
        source_lives: Vec::new(),
        marker: false,
        set: source_hlc,
        source_oldest: Some(source_hlc),
        vector: vec![1.0, 0.0, 0.0, 0.0],
        text: text.into(),
        config: None,
        text_fp: None,
    }
}

fn chunk_without_oldest(source: i64, source_hlc: Hlc, text: &str) -> VectorRecord {
    let mut r = chunk_of(source, source_hlc, text);
    r.source_oldest = None;
    r
}

fn empty_set_of(source: i64, source_hlc: Hlc, set_id: Hlc) -> VectorRecord {
    VectorRecord {
        source: DocId::Int64(source),
        chunk: 0,
        source_hlc,
        source_node: NodeId::from_bytes([0; 16]),
        source_epoch: Epoch::ZERO,
        source_lives: Vec::new(),
        marker: false,
        set: set_id,
        source_oldest: None,
        vector: Vec::new(),
        text: String::new(),
        config: None,
        text_fp: None,
    }
}

fn everything(from: &Engine) -> Vec<OplogEntry> {
    from.entries_for_peer(Hlc::ZERO, BATCH, WalkScope::Background).unwrap().entries
}

fn pull(into: &Engine, from: &Engine) {
    let mine = into.version_vector().unwrap();
    let theirs = from.version_vector().unwrap();
    if let Some(start) = mine.behind(&theirs) {
        let entries = from.entries_for_peer(start, BATCH, WalkScope::Background).unwrap().entries;
        into.apply_batch(&entries).unwrap();
    }
}

fn quiesce(engines: &[&Engine]) {
    for _ in 0..5 {
        for i in 0..engines.len() {
            for j in 0..engines.len() {
                if i != j {
                    pull(engines[i], engines[j]);
                }
            }
        }
    }
}

fn holds_shadow(e: &Engine) -> bool {
    e.get_collection(DB, &shadow_name()).is_ok()
}

fn shadow_entries_of(e: &Engine) -> Vec<OplogEntry> {
    everything(e)
        .into_iter()
        .filter(|entry| entry.collection == shadow_id() && entry.kind.is_document())
        .collect()
}

fn drop_entry_of(e: &Engine) -> OplogEntry {
    everything(e)
        .into_iter()
        .find(|entry| entry.kind == OpKind::DropCollection && entry.collection == orders_id())
        .expect("premise: drop entry for orders")
}

/// Two members A and B sharing an initial life of `shop.orders` with vectors configured and doc 1
/// embedded.
fn a_and_b_with_vectors() -> (Engine, Engine, tempfile::TempDir, tempfile::TempDir) {
    let (a, da) = engine();
    let (b, db) = engine();
    let orders = a.create_collection(DB, COLL).unwrap();
    a.configure_vectors(DB, COLL, byo_config()).unwrap();
    let (_, s1) = a.insert_stamped(&orders, doc! { "_id": 1i64, "text": "old" }).unwrap();
    let shadow = a.get_collection(DB, &shadow_name()).unwrap();
    a.put_vectors(&shadow, &DocId::Int64(1), &[chunk_of(1, s1.hlc, "old")]).unwrap();
    quiesce(&[&a, &b]);
    assert!(holds_shadow(&b), "premise: B holds shadow");
    (a, b, da, db)
}

/// R2-a: parent holds a vector configuration stamped above the floor -> shadow stands even when
/// empty after the sweep.
#[test]
fn r2a_parent_config_above_floor_keeps_shadow_standing() {
    let (a, b, _da, _db) = a_and_b_with_vectors();
    later();
    assert!(a.drop_collection(DB, COLL).unwrap());
    later();
    // B configures vectors above the drop and writes no new chunks.
    b.configure_vectors(DB, COLL, byo_config()).unwrap();
    quiesce(&[&a, &b]);
    assert!(b.get_collection(DB, COLL).unwrap().vector.is_some(), "premise: config above floor");
    assert!(holds_shadow(&b), "CLAIM (R2-a): shadow stands when parent config is above the floor");
    let shadow = b.get_collection(DB, &shadow_name()).unwrap();
    assert!(b.get_vectors(&shadow, &DocId::Int64(1)).unwrap().is_empty(), "old chunk removed");
}

/// R2-b (chunk tombstone leg): a re-dated shadow, no parent configuration above the floor, holding
/// ONLY a chunk tombstone stamped above the floor -> after the sweep it STANDS.
#[test]
fn r2b_redated_shadow_with_only_chunk_tombstone_above_floor_stands() {
    let (a, b, _da, _db) = a_and_b_with_vectors();
    later();
    assert!(a.drop_collection(DB, COLL).unwrap());
    later();
    let on_b = b.get_collection(DB, COLL).unwrap();
    let (_, s5) = b.insert_stamped(&on_b, doc! { "_id": 5i64, "text": "five" }).unwrap();
    let shadow_b = b.get_collection(DB, &shadow_name()).unwrap();
    b.put_vectors(&shadow_b, &DocId::Int64(5), &[chunk_of(5, s5.hlc, "five")]).unwrap();
    let key = VectorRecord::id(&ChunkSource::from(&DocId::Int64(5)), 0);
    assert!(b.delete(&shadow_b, &key).unwrap(), "premise: chunk tombstone stamped above drop");

    let drop_entry = drop_entry_of(&a);
    b.apply_batch(std::slice::from_ref(&drop_entry)).unwrap();

    let parent = b.get_collection(DB, COLL).expect("premise: parent kept");
    assert!(parent.vector.is_none(), "premise: parent config from before drop was turned off");
    assert!(
        holds_shadow(&b),
        "CLAIM (R2-b): re-dated shadow with only a chunk tombstone above the floor stands"
    );
}

/// R2-b (VS empty-set leg): a re-dated shadow, no parent configuration above the floor, holding
/// ONLY an empty set stamped above the floor -> after the sweep it STANDS.
#[test]
fn r2b_redated_shadow_with_only_empty_set_above_floor_stands() {
    let (a, b, _da, _db) = a_and_b_with_vectors();
    later();
    assert!(a.drop_collection(DB, COLL).unwrap());
    later();
    let on_b = b.get_collection(DB, COLL).unwrap();
    let (_, s5) = b.insert_stamped(&on_b, doc! { "_id": 5i64, "text": "five" }).unwrap();
    let shadow_b = b.get_collection(DB, &shadow_name()).unwrap();
    // Write a VS empty set stamped above the drop (no non-empty chunk).
    let set_id = b.next_stamp().hlc;
    b.put_vectors(&shadow_b, &DocId::Int64(5), &[empty_set_of(5, s5.hlc, set_id)]).unwrap();

    let drop_entry = drop_entry_of(&a);
    b.apply_batch(std::slice::from_ref(&drop_entry)).unwrap();

    let parent = b.get_collection(DB, COLL).expect("premise: parent kept");
    assert!(parent.vector.is_none(), "premise: parent config from before drop was turned off");
    assert!(
        holds_shadow(&b),
        "CLAIM (R2-b empty set): re-dated shadow with only an empty set above the floor stands"
    );
    let shadow_after = b.get_collection(DB, &shadow_name()).unwrap();
    let key = VectorRecord::id(&ChunkSource::from(&DocId::Int64(5)), 0);
    assert!(b.get(&shadow_after, &key).unwrap().is_some(), "empty set itself survived the sweep");
}

/// R2-c: a re-dated shadow, no parent configuration above the floor, holding a chunk made from a
/// version above the floor -> after the sweep it STANDS and keeps that chunk.
#[test]
fn r2c_chunk_made_from_version_above_floor_keeps_shadow_standing() {
    let (a, b, _da, _db) = a_and_b_with_vectors();
    later();
    assert!(a.drop_collection(DB, COLL).unwrap());
    later();
    let on_b = b.get_collection(DB, COLL).unwrap();
    let (_, s5) = b.insert_stamped(&on_b, doc! { "_id": 5i64, "text": "five" }).unwrap();
    let shadow_b = b.get_collection(DB, &shadow_name()).unwrap();
    b.put_vectors(&shadow_b, &DocId::Int64(5), &[chunk_of(5, s5.hlc, "five")]).unwrap();

    let drop_entry = drop_entry_of(&a);
    b.apply_batch(std::slice::from_ref(&drop_entry)).unwrap();

    let parent = b.get_collection(DB, COLL).expect("premise: parent kept");
    assert!(parent.vector.is_none(), "premise: parent config turned off");
    assert!(
        holds_shadow(&b),
        "CLAIM (R2-c): shadow stands when it holds a chunk made from a version above the floor"
    );
    let shadow_after = b.get_collection(DB, &shadow_name()).unwrap();
    assert!(b.get_vectors(&shadow_after, &DocId::Int64(1)).unwrap().is_empty());
    assert_eq!(b.get_vectors(&shadow_after, &DocId::Int64(5)).unwrap().len(), 1);
}

/// Fourth clause of Rule 2 (ordinary non-unique index on shadow): a re-dated shadow with no parent
/// config, no chunks, and no delete facts above the floor, holding an ordinary index of its own
/// created above the floor -> after the sweep it STANDS.
#[test]
fn r2_own_index_above_floor_keeps_shadow_standing() {
    let (a, b, _da, _db) = a_and_b_with_vectors();
    later();
    assert!(a.drop_collection(DB, COLL).unwrap());
    later();
    let on_b = b.get_collection(DB, COLL).unwrap();
    b.insert(&on_b, doc! { "_id": 5i64, "text": "five" }).unwrap();
    // Create an ordinary non-unique index on the shadow stamped above the drop.
    b.create_index(
        DB,
        &shadow_name(),
        vec![IndexField::ascending("text")],
        false,
        Some("by_text".into()),
    )
    .unwrap();

    let drop_entry = drop_entry_of(&a);
    b.apply_batch(std::slice::from_ref(&drop_entry)).unwrap();

    let parent = b.get_collection(DB, COLL).expect("premise: parent kept");
    assert!(parent.vector.is_none(), "premise: parent config turned off");
    assert!(
        holds_shadow(&b),
        "CLAIM (R2 clause 4): shadow stands when it holds an index definition of its own above floor"
    );
}

/// Boundary row: source_version == floor is DEAD (removed by sweep, refused on local write and
/// replicated entry, does NOT keep shadow standing); source_version == floor.successor() is ALIVE
/// (kept by sweep, accepted on local write and replicated entry, keeps shadow standing).
#[test]
fn r1_and_r2_boundary_at_floor_is_dead_and_above_floor_stands() {
    // Part 1: sweep boundary with `source_hlc == dropped.hlc` (no `source_oldest`) vs `successor`.
    let (a, b, _da, _db) = a_and_b_with_vectors();
    later();
    assert!(a.drop_collection(DB, COLL).unwrap());
    let drop_entry = drop_entry_of(&a);
    let floor = drop_entry.stamp.hlc;
    later();

    // B keeps parent alive with doc 9, and puts a chunk with `source_hlc == floor` (tie = dead!).
    let on_b = b.get_collection(DB, COLL).unwrap();
    b.insert(&on_b, doc! { "_id": 9i64, "text": "nine" }).unwrap();
    let shadow_b = b.get_collection(DB, &shadow_name()).unwrap();
    b.put_vectors(&shadow_b, &DocId::Int64(10), &[chunk_without_oldest(10, floor, "at-floor")])
        .unwrap();

    // Apply the drop to B: the chunk with `source_hlc == floor` must be removed and the shadow
    // must be buried (nothing strictly above `floor`).
    b.apply_batch(std::slice::from_ref(&drop_entry)).unwrap();
    assert!(
        !holds_shadow(&b),
        "CLAIM (boundary ==): a chunk with source_hlc == floor is dead and does not keep shadow standing"
    );

    // Part 2: `source_hlc == floor.successor()` IS alive and keeps the shadow standing.
    let (a2, b2, _da2, _db2) = a_and_b_with_vectors();
    later();
    assert!(a2.drop_collection(DB, COLL).unwrap());
    let drop2 = drop_entry_of(&a2);
    let floor2 = drop2.stamp.hlc;
    later();
    let on_b2 = b2.get_collection(DB, COLL).unwrap();
    b2.insert(&on_b2, doc! { "_id": 9i64, "text": "nine" }).unwrap();
    let shadow_b2 = b2.get_collection(DB, &shadow_name()).unwrap();
    b2.put_vectors(
        &shadow_b2,
        &DocId::Int64(11),
        &[chunk_without_oldest(11, floor2.successor(), "above-floor")],
    )
    .unwrap();
    b2.apply_batch(std::slice::from_ref(&drop2)).unwrap();
    assert!(
        holds_shadow(&b2),
        "CLAIM (boundary >): a chunk with source_hlc == floor.successor() keeps shadow standing"
    );
    let shadow_after = b2.get_collection(DB, &shadow_name()).unwrap();
    assert_eq!(b2.get_vectors(&shadow_after, &DocId::Int64(11)).unwrap().len(), 1);

    // Part 3: Local write boundary (`source_hlc == floor2` refused even with `source_oldest: None`,
    // `source_hlc == floor2.successor()` stored).
    let stored_at = b2
        .put_vectors(
            &shadow_after,
            &DocId::Int64(12),
            &[chunk_without_oldest(12, floor2, "local-at-floor")],
        )
        .unwrap();
    assert_eq!(stored_at, 0, "CLAIM (R1 local ==): chunk at floor is refused locally");
    let stored_above = b2
        .put_vectors(
            &shadow_after,
            &DocId::Int64(13),
            &[chunk_without_oldest(13, floor2.successor(), "local-above-floor")],
        )
        .unwrap();
    assert_eq!(stored_above, 1, "CLAIM (R1 local >): chunk above floor is stored locally");
}

/// R2-d (`Kept::Creation` world): A holds `orders` + shadow from before D; B drops at D and
/// creates `orders` again at T2 > D (with NO vector configuration). A learns T2's creation (so its
/// options row has `at = T2 > D` -> `Kept::Creation(T2)`, `shadow.redated == None`) and then takes
/// D. After the drop, NEITHER member holds a shadow.
#[test]
fn r2d_kept_creation_world_leaves_neither_member_holding_a_shadow() {
    let (a, b, _da, _db) = a_and_b_with_vectors();
    later();
    assert!(b.drop_collection(DB, COLL).unwrap());
    b.finish_purges_now().unwrap();
    let drop_entry = drop_entry_of(&b);
    later();
    // B creates a fresh life of `orders` at T2 > D, with NO vectors configured.
    b.create_collection(DB, COLL).unwrap();
    let create_entry = everything(&b)
        .into_iter()
        .find(|e| {
            e.kind == OpKind::CreateCollection
                && e.collection == orders_id()
                && e.stamp.hlc > drop_entry.stamp.hlc
        })
        .expect("premise: B's creation above drop");

    // Deliver B's Create(T2) to A first (raises A's base options row to T2 > D), then deliver D.
    a.apply_batch(std::slice::from_ref(&create_entry)).unwrap();
    a.apply_batch(std::slice::from_ref(&drop_entry)).unwrap();
    a.finish_purges_now().unwrap();

    assert!(a.get_collection(DB, COLL).is_ok(), "premise: A's parent stands (Kept::Creation)");
    assert!(
        !a.get_collection(DB, COLL).unwrap().is_redated(),
        "premise: A's parent took Kept::Creation (not redated)"
    );
    assert!(
        !holds_shadow(&a),
        "CLAIM (R2-d): A buried the old shadow even under Kept::Creation (not redated)"
    );
    assert!(!holds_shadow(&b), "CLAIM (R2-d): B holds no shadow either");
}

/// R2-f (chunk leg): parent stands with floor D, shadow is gone (with drop record D); a chunk made
/// from a version above D arrives ahead of the shadow -> shadow is made again, chunk is applied,
/// NO stop (`unknown_collection == 0`). Meanwhile a dead chunk (`source_hlc <= D`, `stamp > D`)
/// does NOT remake the shadow.
#[test]
fn r2f_parent_standing_chunk_above_floor_remakes_shadow_without_stop() {
    let (a, b, _da, _db) = a_and_b_with_vectors();
    let (c, _dc) = engine();
    quiesce(&[&a, &c]);
    later();

    // A drops orders at D; C takes D and purges both parent and shadow.
    assert!(a.drop_collection(DB, COLL).unwrap());
    a.finish_purges_now().unwrap();
    let drop_entry = drop_entry_of(&a);
    let floor = drop_entry.stamp.hlc;
    c.apply_batch(std::slice::from_ref(&drop_entry)).unwrap();
    c.finish_purges_now().unwrap();
    assert!(c.get_collection(DB, COLL).is_err(), "premise: C dropped parent");
    assert!(!holds_shadow(&c), "premise: C dropped shadow");

    later();
    // B has not heard D: writes doc 5 (above D), puts a live chunk for doc 5 (source > D), AND
    // puts a dead chunk for doc 1 (source <= D, stamp > D).
    let on_b = b.get_collection(DB, COLL).unwrap();
    let s1 = b.document_stamp(&on_b, &DocId::Int64(1)).unwrap().unwrap().hlc;
    assert!(s1 <= floor, "premise: doc 1 is before D");
    let (_, s5) = b.insert_stamped(&on_b, doc! { "_id": 5i64, "text": "five" }).unwrap();
    assert!(s5.hlc > floor, "premise: doc 5 is after D");
    let shadow_b = b.get_collection(DB, &shadow_name()).unwrap();
    b.put_vectors(&shadow_b, &DocId::Int64(1), &[chunk_of(1, s1, "dead-chunk")]).unwrap();
    b.put_vectors(&shadow_b, &DocId::Int64(5), &[chunk_of(5, s5.hlc, "live-chunk")]).unwrap();

    // First make the parent stand on C (deliver doc 5's insert above D -> remakes `orders`,
    // leaving `orders.__vectors` still GONE).
    let doc5_entry: Vec<OplogEntry> = everything(&b)
        .into_iter()
        .filter(|e| e.collection == orders_id() && e.stamp.hlc > floor)
        .collect();
    assert_eq!(doc5_entry.len(), 1, "premise: doc 5 entry");
    c.apply_batch(&doc5_entry).unwrap();
    assert!(c.get_collection(DB, COLL).is_ok(), "premise: parent stands on C");
    assert!(!holds_shadow(&c), "premise: shadow is still gone on C");

    // Extract B's two shadow entries stamped > floor.
    let mut b_chunks: Vec<OplogEntry> = shadow_entries_of(&b)
        .into_iter()
        .filter(|e| e.stamp.node == b.node_id() && e.stamp.hlc > floor)
        .collect();
    b_chunks.sort_by_key(|e| e.stamp);
    assert_eq!(b_chunks.len(), 2, "premise: dead chunk + live chunk");
    let (dead_chunk, live_chunk) = (&b_chunks[0], &b_chunks[1]);

    // Dead chunk (`source <= D`, `stamp > D`) must NOT remake the shadow!
    let dead_out = c.apply_batch(std::slice::from_ref(dead_chunk)).unwrap();
    assert!(!holds_shadow(&c), "CLAIM (R1+R2-f): dead chunk does not remake shadow");
    assert_eq!(dead_out.unknown_collection, 0, "dead chunk does not stop");
    assert_eq!(dead_out.superseded, 1, "dead chunk is history");

    // Live chunk (`source > D`, `stamp > D`) arriving with parent standing MUST remake the shadow
    // and apply with NO stop!
    let live_out = c.apply_batch(std::slice::from_ref(live_chunk)).unwrap();
    assert_eq!(
        (live_out.unknown_collection, live_out.superseded),
        (0, 0),
        "CLAIM (R2-f): live chunk applied with no stop"
    );
    assert!(holds_shadow(&c), "CLAIM (R2-f): shadow was made again");
    let shadow_c = c.get_collection(DB, &shadow_name()).unwrap();
    let vecs = c.get_vectors(&shadow_c, &DocId::Int64(5)).unwrap();
    assert_eq!(vecs.len(), 1, "CLAIM (R2-f): chunk is stored");
    assert_eq!(vecs[0].text, "live-chunk");
}

/// R2-f (delete-fact leg): parent stands with floor D, shadow is gone; an empty set stamped above
/// D arrives -> shadow is made again and empty set applied with no stop.
#[test]
fn r2f_parent_standing_empty_set_above_floor_remakes_shadow_without_stop() {
    let (a, b, _da, _db) = a_and_b_with_vectors();
    let (c, _dc) = engine();
    quiesce(&[&a, &c]);
    later();

    assert!(a.drop_collection(DB, COLL).unwrap());
    a.finish_purges_now().unwrap();
    let drop_entry = drop_entry_of(&a);
    let floor = drop_entry.stamp.hlc;
    c.apply_batch(std::slice::from_ref(&drop_entry)).unwrap();
    c.finish_purges_now().unwrap();

    later();
    let on_b = b.get_collection(DB, COLL).unwrap();
    let (_, s5) = b.insert_stamped(&on_b, doc! { "_id": 5i64, "text": "five" }).unwrap();
    let shadow_b = b.get_collection(DB, &shadow_name()).unwrap();
    let set_id = b.next_stamp().hlc;
    b.put_vectors(&shadow_b, &DocId::Int64(5), &[empty_set_of(5, s5.hlc, set_id)]).unwrap();

    // Parent stands on C, shadow still gone.
    let doc5: Vec<OplogEntry> = everything(&b)
        .into_iter()
        .filter(|e| e.collection == orders_id() && e.stamp.hlc > floor)
        .collect();
    c.apply_batch(&doc5).unwrap();
    assert!(c.get_collection(DB, COLL).is_ok(), "premise: parent stands");
    assert!(!holds_shadow(&c), "premise: shadow gone");

    let empty_entry: Vec<OplogEntry> = shadow_entries_of(&b)
        .into_iter()
        .filter(|e| e.stamp.node == b.node_id() && e.stamp.hlc > floor)
        .collect();
    assert_eq!(empty_entry.len(), 1);
    let out = c.apply_batch(&empty_entry).unwrap();
    assert_eq!((out.unknown_collection, out.superseded), (0, 0), "CLAIM (R2-f empty): no stop");
    assert!(holds_shadow(&c), "CLAIM (R2-f empty): shadow remade");
}

/// R2-f': parent is GONE and shadow is GONE (with drop record D); a chunk above the floor arrives
/// -> row is LEFT (`unknown_collection == 1`, not witnessed), shadow stays GONE.
#[test]
fn r2f_prime_parent_gone_chunk_above_floor_is_left() {
    let (a, b, _da, _db) = a_and_b_with_vectors();
    let (c, _dc) = engine();
    quiesce(&[&a, &c]);
    later();

    assert!(a.drop_collection(DB, COLL).unwrap());
    a.finish_purges_now().unwrap();
    let drop_entry = drop_entry_of(&a);
    let floor = drop_entry.stamp.hlc;
    c.apply_batch(std::slice::from_ref(&drop_entry)).unwrap();
    c.finish_purges_now().unwrap();
    assert!(c.get_collection(DB, COLL).is_err(), "premise: parent is GONE");
    assert!(!holds_shadow(&c), "premise: shadow is GONE");

    later();
    let on_b = b.get_collection(DB, COLL).unwrap();
    let (_, s5) = b.insert_stamped(&on_b, doc! { "_id": 5i64, "text": "five" }).unwrap();
    let shadow_b = b.get_collection(DB, &shadow_name()).unwrap();
    b.put_vectors(&shadow_b, &DocId::Int64(5), &[chunk_of(5, s5.hlc, "five")]).unwrap();
    let live_chunk: Vec<OplogEntry> = shadow_entries_of(&b)
        .into_iter()
        .filter(|e| e.stamp.node == b.node_id() && e.stamp.hlc > floor)
        .collect();
    assert_eq!(live_chunk.len(), 1, "premise: one live chunk");

    let out = c.apply_batch(&live_chunk).unwrap();
    assert_eq!(out.unknown_collection, 1, "CLAIM (R2-f'): row is left when parent is gone");
    assert_eq!(out.superseded, 0, "CLAIM (R2-f'): not silently dropped as history");
    assert!(!holds_shadow(&c), "CLAIM (R2-f'): shadow is NOT remade when parent is gone");
    assert!(c.get_collection(DB, COLL).is_err(), "parent stays gone");
}

/// R2-V1: two members hold identical facts, except one holds a `VECTOR_REMOVALS` record (and a
/// `META_EMPTY_SETS_COLLECTED_THROUGH` cutoff) while the other does not. After a drop where the
/// parent keeps a later write and loses its vector configuration, BOTH members bury the shadow
/// (Rule 2 never reads member-local removal records or the collected-empty-sets key).
#[cfg(test)]
#[test]
fn r2v1_vector_removal_record_and_cutoff_do_not_keep_shadow_standing() {
    let (a, b, _da, _db) = a_and_b_with_vectors();
    let (c, _dc) = engine();
    quiesce(&[&a, &c]);

    // On B ONLY, replace doc 1's vector with a 1-chunk set after writing a 2-chunk set, so B
    // holds a `VECTOR_REMOVALS` record (and write `META_EMPTY_SETS_COLLECTED_THROUGH` on B).
    later();
    let shadow_b = b.get_collection(DB, &shadow_name()).unwrap();
    let on_b = b.get_collection(DB, COLL).unwrap();
    let s1 = b.document_stamp(&on_b, &DocId::Int64(1)).unwrap().unwrap().hlc;
    let mut c0 = chunk_of(1, s1, "a");
    let mut c1 = chunk_of(1, s1, "b");
    c1.chunk = 1;
    let set_two = b.next_stamp().hlc;
    c0.set = set_two;
    c1.set = set_two;
    b.put_vectors(&shadow_b, &DocId::Int64(1), &[c0, c1]).unwrap();
    let mut c0_only = chunk_of(1, s1, "a-only");
    c0_only.set = b.next_stamp().hlc;
    b.put_vectors(&shadow_b, &DocId::Int64(1), &[c0_only]).unwrap();
    // Sync the doc writes to C via A? No — give B and C the exact same doc 5 after drop, and
    // verify B holds a VECTOR_REMOVALS record while C holds none!
    let removals_on_b = {
        let txn = b.db().begin_read().unwrap();
        txn.open_table(tables::VECTOR_REMOVALS).unwrap().iter().unwrap().count()
    };
    assert!(removals_on_b > 0, "premise: B holds a VECTOR_REMOVALS record");
    let removals_on_c = {
        let txn = c.db().begin_read().unwrap();
        txn.open_table(tables::VECTOR_REMOVALS).unwrap().iter().unwrap().count()
    };
    assert_eq!(removals_on_c, 0, "premise: C holds no VECTOR_REMOVALS record");

    // Also set `META_EMPTY_SETS_COLLECTED_THROUGH` on B only.
    {
        let future_cutoff = Hlc::new(crate::physical_now_ms() + 60_000, 0);
        let txn = b.begin_write(crate::WriterHolder::Drop).unwrap();
        txn.open_table(tables::META)
            .unwrap()
            .insert(tables::META_EMPTY_SETS_COLLECTED_THROUGH, future_cutoff.to_bytes().as_slice())
            .unwrap();
        txn.commit().unwrap();
    }

    later();
    assert!(a.drop_collection(DB, COLL).unwrap());
    let drop_entry = drop_entry_of(&a);
    later();
    // Both B and C keep parent `orders` alive via a post-drop write to doc 9, with NO vector
    // config, NO chunks, NO tombstones, and NO own index above the drop.
    let on_b = b.get_collection(DB, COLL).unwrap();
    b.insert(&on_b, doc! { "_id": 9i64, "text": "nine" }).unwrap();
    let on_c = c.get_collection(DB, COLL).unwrap();
    c.insert(&on_c, doc! { "_id": 9i64, "text": "nine" }).unwrap();

    b.apply_batch(std::slice::from_ref(&drop_entry)).unwrap();
    c.apply_batch(std::slice::from_ref(&drop_entry)).unwrap();

    assert_eq!(
        (holds_shadow(&b), holds_shadow(&c)),
        (false, false),
        "CLAIM (R2-V1): neither member holds a shadow; VECTOR_REMOVALS and cutoff never keep a shadow"
    );
}

/// EQR-5: shadow equality in causal and free delivery orders, and after a rescan:
/// compares shadow existence, chunks served above the floor, chunk tombstones and empty sets above
/// the floor, parent vector configuration, and base options rows across members.
#[cfg(test)]
#[test]
fn eqr5_shadow_equality_in_causal_and_free_orders_and_after_rescan() {
    #[derive(Debug, PartialEq, Eq)]
    struct ShadowView {
        parent_stands: bool,
        parent_vector_configured: bool,
        shadow_stands: bool,
        /// (doc_key, live, text_if_live, is_empty_set) for rows stamped above `floor`.
        rows_above_floor: Vec<(Vec<u8>, bool, Option<String>, bool)>,
        /// Parent base options row bytes.
        parent_options: Option<Vec<u8>>,
    }

    let snapshot = |e: &Engine, floor: Hlc| -> ShadowView {
        let parent = e.get_collection(DB, COLL).ok();
        let shadow = e.get_collection(DB, &shadow_name()).ok();
        let mut rows_above_floor = Vec::new();
        let txn = e.db().begin_read().unwrap();
        if let Some(s) = &shadow {
            let docs = txn.open_table(tables::DOCS).unwrap();
            for row in docs.range(crate::engine::doc_range(s.id)).unwrap() {
                let (key, val) = row.unwrap();
                let rec = codec::decode_doc_record(val.value()).unwrap();
                if rec.stamp.hlc > floor {
                    let (text, empty) = match rec.document().unwrap() {
                        Some(doc) => match bson::deserialize_from_document::<VectorRecord>(doc) {
                            Ok(vr) => (Some(vr.text.clone()), vr.is_empty_set()),
                            Err(_) => (None, false),
                        },
                        None => (None, false),
                    };
                    rows_above_floor.push((key.value().1.to_vec(), rec.is_live(), text, empty));
                }
            }
        }
        let parent_options = crate::register::base_options_of(&txn, orders_id())
            .unwrap()
            .map(|r| serde_json::to_vec(&r).unwrap());
        ShadowView {
            parent_stands: parent.is_some(),
            parent_vector_configured: parent.as_ref().is_some_and(|p| p.vector.is_some()),
            shadow_stands: shadow.is_some(),
            rows_above_floor,
            parent_options,
        }
    };

    // Build a rich world on origin A (dropper) and origin B (writer):
    // - Shared initial life: orders with vectors, doc 1 embedded.
    // - A drops orders at D.
    // - B (unaware of D) writes after D:
    //   * doc 5 + live chunk for doc 5 (source > D)
    //   * doc 6 + chunk for doc 6 + deletes doc 6's chunk (chunk tombstone > D)
    //   * doc 7 + VS empty set for doc 7 (> D)
    //   * dead chunk for doc 1 (source <= D, stamp > D)
    let (a, b, _da, _db) = a_and_b_with_vectors();
    let (causal_drop_first, _d1) = engine();
    let (causal_write_first, _d2) = engine();
    let (free_chunk_first, _d3) = engine();
    for m in [&causal_drop_first, &causal_write_first, &free_chunk_first] {
        quiesce(&[&a, m]);
    }

    later();
    assert!(a.drop_collection(DB, COLL).unwrap());
    a.finish_purges_now().unwrap();
    let drop_entry = drop_entry_of(&a);
    let floor = drop_entry.stamp.hlc;

    later();
    let on_b = b.get_collection(DB, COLL).unwrap();
    let s1 = b.document_stamp(&on_b, &DocId::Int64(1)).unwrap().unwrap().hlc;
    let (_, s5) = b.insert_stamped(&on_b, doc! { "_id": 5i64, "text": "five" }).unwrap();
    let (_, s6) = b.insert_stamped(&on_b, doc! { "_id": 6i64, "text": "six" }).unwrap();
    let (_, s7) = b.insert_stamped(&on_b, doc! { "_id": 7i64, "text": "seven" }).unwrap();
    let shadow_b = b.get_collection(DB, &shadow_name()).unwrap();
    b.put_vectors(&shadow_b, &DocId::Int64(1), &[chunk_of(1, s1, "dead")]).unwrap();
    b.put_vectors(&shadow_b, &DocId::Int64(5), &[chunk_of(5, s5.hlc, "five")]).unwrap();
    b.put_vectors(&shadow_b, &DocId::Int64(6), &[chunk_of(6, s6.hlc, "six")]).unwrap();
    let key6 = VectorRecord::id(&ChunkSource::from(&DocId::Int64(6)), 0);
    assert!(b.delete(&shadow_b, &key6).unwrap());
    let set7 = b.next_stamp().hlc;
    b.put_vectors(&shadow_b, &DocId::Int64(7), &[empty_set_of(7, s7.hlc, set7)]).unwrap();

    let b_after: Vec<OplogEntry> = everything(&b)
        .into_iter()
        .filter(|e| e.stamp.node == b.node_id() && e.stamp.hlc > floor)
        .collect();
    let (b_parent_after, b_shadow_after): (Vec<_>, Vec<_>) =
        b_after.iter().cloned().partition(|e| e.collection == orders_id());

    // Member 1 (causal, drop first): drop -> purge -> parent writes -> shadow writes.
    causal_drop_first.apply_batch(std::slice::from_ref(&drop_entry)).unwrap();
    causal_drop_first.finish_purges_now().unwrap();
    causal_drop_first.apply_batch(&b_after).unwrap();

    // Member 2 (causal, write first): writes -> drop -> purge.
    causal_write_first.apply_batch(&b_after).unwrap();
    causal_write_first.apply_batch(std::slice::from_ref(&drop_entry)).unwrap();
    causal_write_first.finish_purges_now().unwrap();

    // Member 3 (free order): drop -> purge -> parent writes (remakes parent, shadow gone) ->
    // shadow writes in reverse order (empty set arrives first, remakes shadow; then tombstone, then
    // live chunk, then dead chunk!).
    free_chunk_first.apply_batch(std::slice::from_ref(&drop_entry)).unwrap();
    free_chunk_first.finish_purges_now().unwrap();
    free_chunk_first.apply_batch(&b_parent_after).unwrap();
    let mut reversed_shadow = b_shadow_after.clone();
    reversed_shadow.reverse();
    for entry in &reversed_shadow {
        let out = free_chunk_first.apply_batch(std::slice::from_ref(entry)).unwrap();
        assert_eq!(out.unknown_collection, 0, "EQR-5 free delivery must not stop: {entry:?}");
    }

    let v1 = snapshot(&causal_drop_first, floor);
    let v2 = snapshot(&causal_write_first, floor);
    let v3 = snapshot(&free_chunk_first, floor);
    assert!(v1.shadow_stands, "premise: shadow stands");
    assert_eq!(v1, v2, "CLAIM (EQR-5): causal drop-first equals causal write-first");
    assert_eq!(v1, v3, "CLAIM (EQR-5): free delivery equals causal orders");

    // After rescan: owner re-enables vectors and embeds doc 5, then all three quiesce.
    later();
    causal_drop_first.configure_vectors(DB, COLL, byo_config()).unwrap();
    let shadow1 = causal_drop_first.get_collection(DB, &shadow_name()).unwrap();
    let mut refreshed = chunk_of(5, s5.hlc, "five-rescanned");
    refreshed.set = causal_drop_first.next_stamp().hlc;
    causal_drop_first.put_vectors(&shadow1, &DocId::Int64(5), &[refreshed]).unwrap();
    causal_drop_first.clear_vector_rescan(orders_id()).unwrap();
    quiesce(&[&causal_drop_first, &causal_write_first, &free_chunk_first]);

    let r1 = snapshot(&causal_drop_first, floor);
    let r2 = snapshot(&causal_write_first, floor);
    let r3 = snapshot(&free_chunk_first, floor);
    assert!(r1.parent_vector_configured, "premise: vectors configured after rescan");
    assert_eq!(r1, r2, "CLAIM (EQR-5 rescan): members agree after rescan (1 vs 2)");
    assert_eq!(r1, r3, "CLAIM (EQR-5 rescan): members agree after rescan (1 vs 3)");
}

fn disable_and_shadow_drop_entries(from: &Engine, after: Hlc) -> Vec<OplogEntry> {
    everything(from)
        .into_iter()
        .filter(|e| {
            e.stamp.node == from.node_id()
                && e.stamp.hlc > after
                && ((e.kind == OpKind::ConfigureVectors && e.collection == orders_id())
                    || (e.kind == OpKind::DropCollection && e.collection == shadow_id()))
        })
        .collect()
}

fn own_entries_after(from: &Engine, after: Hlc) -> Vec<OplogEntry> {
    everything(from)
        .into_iter()
        .filter(|e| e.stamp.node == from.node_id() && e.stamp.hlc > after)
        .collect()
}

fn empty_set_marker_of(source: i64, source_hlc: Hlc, set_id: Hlc) -> VectorRecord {
    let mut rec = empty_set_of(source, source_hlc, set_id);
    rec.marker = true;
    rec
}

fn assert_register_state_matches_with_digest_walk(
    label: &str,
    a: &Engine,
    b: &Engine,
    check_digest_walk: bool,
) {
    let a_witnessed = a.witnessed_vector().unwrap();
    let b_witnessed = b.witnessed_vector().unwrap();
    assert!(
        a_witnessed.covers(&b_witnessed) && b_witnessed.covers(&a_witnessed),
        "{label}: members must be at equal witnessed cut (a={a_witnessed:?}, b={b_witnessed:?})"
    );
    let ask = a
        .register_detector_ask(
            &b_witnessed,
            None,
            &crate::register_detector::PassedMarks::default(),
        )
        .unwrap();
    assert!(ask.witnessed_equals_cut, "{label}: asker must be at exact cut");
    let reply = b
        .register_detector_reply_with_state(
            &ask.cut,
            ask.drop_bound,
            &ask.hashes,
            &[],
            ask.witnessed_equals_cut,
            ask.state_by_db.as_ref(),
        )
        .unwrap();
    match reply.state {
        crate::register_detector::RegisterStateReply::Compared(cmp) => {
            assert!(cmp.compared >= 1, "{label}: expected at least 1 database compared: {cmp:?}");
            assert_eq!(cmp.skipped_owed_sweep, 0, "{label}: unexpected owed sweep: {cmp:?}");
            assert!(cmp.differs.is_empty(), "{label}: register applied state diverged: {cmp:?}");
        }
        other => panic!("{label}: expected RegisterStateReply::Compared, got {other:?}"),
    }
    assert_eq!(
        a.register_state_hash_ignoring_sweep_for_test(DB).unwrap(),
        b.register_state_hash_ignoring_sweep_for_test(DB).unwrap(),
        "{label}: raw register state hash must match"
    );
    assert_eq!(
        a.count_by_id(shadow_id()).unwrap(),
        b.count_by_id(shadow_id()).unwrap(),
        "{label}: shadow live count must match"
    );
    if check_digest_walk {
        crate::live_count::test_support::assert_counts_exact(a, label);
        crate::live_count::test_support::assert_counts_exact(b, label);
    }
}

fn assert_register_state_matches(label: &str, a: &Engine, b: &Engine) {
    assert_register_state_matches_with_digest_walk(label, a, b, true);
}

#[test]
fn direct_shadow_drop_vs_concurrent_empty_set_marker_converges_in_both_orders() {
    let (a, b, _da, _db) = a_and_b_with_vectors();
    let (order_a, _d1) = engine();
    let (order_b, _d2) = engine();
    quiesce(&[&a, &order_a]);
    quiesce(&[&a, &order_b]);
    let base_hlc = everything(&a).last().unwrap().stamp.hlc;

    later();
    assert!(a.disable_vectors(DB, COLL, true).unwrap());
    a.finish_purges_now().unwrap();
    let a_entries = disable_and_shadow_drop_entries(&a, base_hlc);
    assert_eq!(a_entries.len(), 2, "premise: ConfigureVectors(None) + DropCollection(shadow)");
    let drop_hlc = a_entries.iter().find(|e| e.kind == OpKind::DropCollection).unwrap().stamp.hlc;

    later();
    let on_b = b.get_collection(DB, COLL).unwrap();
    let s1 = b.document_stamp(&on_b, &DocId::Int64(1)).unwrap().unwrap().hlc;
    let shadow_b = b.get_collection(DB, &shadow_name()).unwrap();
    let set_id = b.next_stamp().hlc;
    assert_eq!(
        b.put_vectors(&shadow_b, &DocId::Int64(1), &[empty_set_marker_of(1, s1, set_id)]).unwrap(),
        1
    );
    let b_entries = own_entries_after(&b, drop_hlc);
    assert_eq!(b_entries.len(), 1, "premise: one empty-set marker write above shadow drop");

    // Order A: concurrent marker arrives first, then disable + direct shadow drop.
    order_a.apply_batch(&b_entries).unwrap();
    order_a.apply_batch(&a_entries).unwrap();
    order_a.finish_purges_now().unwrap();

    // Order B: disable + direct shadow drop arrives first, then concurrent marker.
    order_b.apply_batch(&a_entries).unwrap();
    order_b.finish_purges_now().unwrap();
    order_b.apply_batch(&b_entries).unwrap();

    assert!(order_a.get_collection(DB, COLL).unwrap().vector.is_none());
    assert!(order_b.get_collection(DB, COLL).unwrap().vector.is_none());
    assert!(holds_shadow(&order_b), "premise: order B remade the shadow on empty-set marker");
    assert!(
        holds_shadow(&order_a),
        "order A must keep the shadow on direct shadow drop when an empty-set marker is stamped above it"
    );
    let key = VectorRecord::id(&ChunkSource::from(&DocId::Int64(1)), 0);
    for (label, m) in [("order_a", &order_a), ("order_b", &order_b)] {
        let s = m.get_collection(DB, &shadow_name()).unwrap();
        let doc = m.get(&s, &key).unwrap().expect("marker document must survive");
        let rec: VectorRecord = bson::deserialize_from_document(doc).unwrap();
        assert!(rec.is_empty_set() && rec.marker, "{label}: expected empty-set marker");
    }
    assert_register_state_matches("direct shadow drop vs empty-set marker", &order_a, &order_b);
}

#[test]
fn direct_shadow_drop_vs_clause1_parent_reconfigure_converges_in_both_orders() {
    for with_initial_chunk in [true, false] {
        let (a, _da) = engine();
        let (b, _db) = engine();
        let (order_a, _d1) = engine();
        let (order_b, _d2) = engine();

        let orders = a.create_collection(DB, COLL).unwrap();
        a.configure_vectors(DB, COLL, byo_config()).unwrap();
        if with_initial_chunk {
            let (_, s1) = a.insert_stamped(&orders, doc! { "_id": 1i64, "text": "old" }).unwrap();
            let shadow = a.get_collection(DB, &shadow_name()).unwrap();
            a.put_vectors(&shadow, &DocId::Int64(1), &[chunk_of(1, s1.hlc, "old")]).unwrap();
        }
        quiesce(&[&a, &b, &order_a, &order_b]);
        let base_hlc = everything(&a).last().unwrap().stamp.hlc;

        later();
        assert!(a.disable_vectors(DB, COLL, true).unwrap());
        a.finish_purges_now().unwrap();
        let a_entries = disable_and_shadow_drop_entries(&a, base_hlc);
        let drop_hlc =
            a_entries.iter().find(|e| e.kind == OpKind::DropCollection).unwrap().stamp.hlc;

        later();
        let mut cfg2 = byo_config();
        cfg2.fields = vec!["title".into()];
        b.configure_vectors(DB, COLL, cfg2.clone()).unwrap();
        let b_entries = own_entries_after(&b, drop_hlc);
        assert!(!b_entries.is_empty(), "premise: reconfigure above drop");

        // Order A: reconfigure first, then disable + direct shadow drop.
        order_a.apply_batch(&b_entries).unwrap();
        order_a.apply_batch(&a_entries).unwrap();
        order_a.finish_purges_now().unwrap();

        // Order B: disable + direct shadow drop first, then reconfigure.
        order_b.apply_batch(&a_entries).unwrap();
        order_b.finish_purges_now().unwrap();
        order_b.apply_batch(&b_entries).unwrap();

        let label =
            if with_initial_chunk { "clause1 with old chunk" } else { "clause1 empty shadow" };
        assert_eq!(order_a.get_collection(DB, COLL).unwrap().vector, Some(cfg2.clone()));
        assert_eq!(order_b.get_collection(DB, COLL).unwrap().vector, Some(cfg2));
        assert!(holds_shadow(&order_b), "{label}: premise: order B stands");
        assert!(
            holds_shadow(&order_a),
            "{label}: order A must keep shadow under parent config above drop"
        );
        if with_initial_chunk {
            let sa = order_a.get_collection(DB, &shadow_name()).unwrap();
            let sb = order_b.get_collection(DB, &shadow_name()).unwrap();
            assert!(order_a.get_vectors(&sa, &DocId::Int64(1)).unwrap().is_empty());
            assert!(order_b.get_vectors(&sb, &DocId::Int64(1)).unwrap().is_empty());
        }
        assert_register_state_matches(label, &order_a, &order_b);
    }
}

#[test]
fn direct_shadow_drop_vs_clause2_live_chunk_converges_in_both_orders() {
    let (a, b, _da, _db) = a_and_b_with_vectors();
    let (order_a, _d1) = engine();
    let (order_b, _d2) = engine();
    quiesce(&[&a, &order_a]);
    quiesce(&[&a, &order_b]);
    let base_hlc = everything(&a).last().unwrap().stamp.hlc;

    later();
    assert!(a.disable_vectors(DB, COLL, true).unwrap());
    a.finish_purges_now().unwrap();
    let a_entries = disable_and_shadow_drop_entries(&a, base_hlc);
    let drop_hlc = a_entries.iter().find(|e| e.kind == OpKind::DropCollection).unwrap().stamp.hlc;

    later();
    let on_b = b.get_collection(DB, COLL).unwrap();
    let (_, s5) = b.insert_stamped(&on_b, doc! { "_id": 5i64, "text": "five" }).unwrap();
    let shadow_b = b.get_collection(DB, &shadow_name()).unwrap();
    b.put_vectors(&shadow_b, &DocId::Int64(5), &[chunk_of(5, s5.hlc, "five")]).unwrap();
    let b_entries = own_entries_after(&b, drop_hlc);

    order_a.apply_batch(&b_entries).unwrap();
    order_a.apply_batch(&a_entries).unwrap();
    order_a.finish_purges_now().unwrap();

    order_b.apply_batch(&a_entries).unwrap();
    order_b.finish_purges_now().unwrap();
    order_b.apply_batch(&b_entries).unwrap();

    assert!(holds_shadow(&order_b), "premise: order B remade shadow");
    assert!(holds_shadow(&order_a), "order A must keep shadow with live chunk above drop");
    for m in [&order_a, &order_b] {
        let s = m.get_collection(DB, &shadow_name()).unwrap();
        assert!(m.get_vectors(&s, &DocId::Int64(1)).unwrap().is_empty(), "old chunk swept");
        assert_eq!(m.get_vectors(&s, &DocId::Int64(5)).unwrap().len(), 1, "new chunk kept");
    }
    assert_register_state_matches("direct shadow drop vs live chunk", &order_a, &order_b);
}

#[test]
fn direct_shadow_drop_vs_clause3_chunk_tombstone_converges_in_both_orders() {
    let (a, b, _da, _db) = a_and_b_with_vectors();
    let (order_a, _d1) = engine();
    let (order_b, _d2) = engine();
    quiesce(&[&a, &order_a]);
    quiesce(&[&a, &order_b]);
    let base_hlc = everything(&a).last().unwrap().stamp.hlc;

    later();
    assert!(a.disable_vectors(DB, COLL, true).unwrap());
    a.finish_purges_now().unwrap();
    let a_entries = disable_and_shadow_drop_entries(&a, base_hlc);
    let drop_hlc = a_entries.iter().find(|e| e.kind == OpKind::DropCollection).unwrap().stamp.hlc;

    later();
    let shadow_b = b.get_collection(DB, &shadow_name()).unwrap();
    let key1 = VectorRecord::id(&ChunkSource::from(&DocId::Int64(1)), 0);
    assert!(b.delete(&shadow_b, &key1).unwrap(), "premise: chunk delete above shadow drop");
    let b_entries = own_entries_after(&b, drop_hlc);
    assert_eq!(b_entries.len(), 1);

    order_a.apply_batch(&b_entries).unwrap();
    order_a.apply_batch(&a_entries).unwrap();
    order_a.finish_purges_now().unwrap();

    order_b.apply_batch(&a_entries).unwrap();
    order_b.finish_purges_now().unwrap();
    order_b.apply_batch(&b_entries).unwrap();

    assert!(holds_shadow(&order_b), "premise: order B remade shadow on chunk delete");
    assert!(holds_shadow(&order_a), "order A must keep shadow with chunk tombstone above drop");
    for m in [&order_a, &order_b] {
        let s = m.get_collection(DB, &shadow_name()).unwrap();
        assert!(m.get_vectors(&s, &DocId::Int64(1)).unwrap().is_empty());
    }
    assert_register_state_matches("direct shadow drop vs chunk tombstone", &order_a, &order_b);
}

#[test]
fn direct_shadow_drop_vs_clause4_own_index_and_index_tombstone_converge_in_both_orders() {
    for drop_index_after in [false, true] {
        let (a, b, _da, _db) = a_and_b_with_vectors();
        let (order_a, _d1) = engine();
        let (order_b, _d2) = engine();
        quiesce(&[&a, &order_a]);
        quiesce(&[&a, &order_b]);
        let base_hlc = everything(&a).last().unwrap().stamp.hlc;

        later();
        assert!(a.disable_vectors(DB, COLL, true).unwrap());
        a.finish_purges_now().unwrap();
        let a_entries = disable_and_shadow_drop_entries(&a, base_hlc);
        let drop_hlc =
            a_entries.iter().find(|e| e.kind == OpKind::DropCollection).unwrap().stamp.hlc;

        later();
        b.create_index(
            DB,
            &shadow_name(),
            vec![IndexField::ascending("text")],
            false,
            Some("by_text".into()),
        )
        .unwrap();
        if drop_index_after {
            later();
            assert!(b.drop_index(DB, &shadow_name(), "by_text").unwrap());
        }
        let b_entries = own_entries_after(&b, drop_hlc);

        order_a.apply_batch(&b_entries).unwrap();
        order_a.apply_batch(&a_entries).unwrap();
        order_a.finish_purges_now().unwrap();

        order_b.apply_batch(&a_entries).unwrap();
        order_b.finish_purges_now().unwrap();
        order_b.apply_batch(&b_entries).unwrap();

        let label = if drop_index_after {
            "direct shadow drop vs index tombstone"
        } else {
            "direct shadow drop vs own index"
        };
        assert!(holds_shadow(&order_b), "{label}: premise: order B remade shadow");
        assert!(holds_shadow(&order_a), "{label}: order A must keep shadow");
        for m in [&order_a, &order_b] {
            let s = m.get_collection(DB, &shadow_name()).unwrap();
            assert!(
                m.get_vectors(&s, &DocId::Int64(1)).unwrap().is_empty(),
                "{label}: old chunk swept"
            );
            let has_idx = s.indexes.iter().any(|idx| idx.name == "by_text");
            assert_eq!(has_idx, !drop_index_after, "{label}: index presence mismatch");
        }
        assert_register_state_matches(label, &order_a, &order_b);
    }
}

#[test]
fn direct_shadow_drop_without_rule2_facts_buries_shadow_in_both_orders() {
    // Case A: shadow only holds rows stamped at or below the direct drop.
    let (a, _da) = engine();
    let (b, _db) = engine();
    let orders = a.create_collection(DB, COLL).unwrap();
    a.configure_vectors(DB, COLL, byo_config()).unwrap();
    let (_, s1) = a.insert_stamped(&orders, doc! { "_id": 1i64, "text": "old" }).unwrap();
    let shadow = a.get_collection(DB, &shadow_name()).unwrap();
    a.put_vectors(&shadow, &DocId::Int64(1), &[chunk_of(1, s1.hlc, "old")]).unwrap();
    quiesce(&[&a, &b]);
    let base_hlc = everything(&a).last().unwrap().stamp.hlc;

    later();
    assert!(a.disable_vectors(DB, COLL, true).unwrap());
    a.finish_purges_now().unwrap();
    let a_entries = disable_and_shadow_drop_entries(&a, base_hlc);
    b.apply_batch(&a_entries).unwrap();
    b.finish_purges_now().unwrap();

    assert!(!holds_shadow(&a), "case A: A buried shadow");
    assert!(!holds_shadow(&b), "case A: B buried shadow");
    assert_register_state_matches("direct shadow drop burial case A", &a, &b);

    // Case B: parent dropped at D (kept by doc 9), shadow holds only a dead chunk (source <= D)
    // stamped after a direct shadow drop at T1 > D -> direct shadow drop must bury the shadow.
    let (p1, p2, _dp1, _dp2) = a_and_b_with_vectors();
    let (order_a, _d1) = engine();
    let (order_b, _d2) = engine();
    quiesce(&[&p1, &order_a]);
    quiesce(&[&p1, &order_b]);

    later();
    assert!(p1.drop_collection(DB, COLL).unwrap());
    p1.finish_purges_now().unwrap();
    let parent_drop = drop_entry_of(&p1);
    let parent_floor = parent_drop.stamp.hlc;

    later();
    let on_p2 = p2.get_collection(DB, COLL).unwrap();
    let s1_old = p2.document_stamp(&on_p2, &DocId::Int64(1)).unwrap().unwrap().hlc;
    assert!(s1_old <= parent_floor, "premise: doc 1 is below parent drop");
    p2.insert(&on_p2, doc! { "_id": 9i64, "text": "nine" }).unwrap();
    let doc9_entries: Vec<OplogEntry> = own_entries_after(&p2, parent_floor)
        .into_iter()
        .filter(|e| e.collection == orders_id())
        .collect();
    // Apply disable_vectors(drop_vectors=true) at T1 > parent_floor on a copy of p2, while p2
    // writes a dead chunk (source <= parent_floor) at T2 > T1.
    let (dropper, _dd) = engine();
    quiesce(&[&p2, &dropper]);
    let before_t1 = everything(&dropper).last().unwrap().stamp.hlc;
    later();
    assert!(dropper.disable_vectors(DB, COLL, true).unwrap());
    dropper.finish_purges_now().unwrap();
    let shadow_drop_entries = disable_and_shadow_drop_entries(&dropper, before_t1);
    let t1 =
        shadow_drop_entries.iter().find(|e| e.kind == OpKind::DropCollection).unwrap().stamp.hlc;

    later();
    let shadow_p2 = p2.get_collection(DB, &shadow_name()).unwrap();
    p2.put_vectors(&shadow_p2, &DocId::Int64(1), &[chunk_of(1, s1_old, "dead-chunk")]).unwrap();
    let dead_chunk_entries: Vec<OplogEntry> =
        own_entries_after(&p2, t1).into_iter().filter(|e| e.collection == shadow_id()).collect();
    assert_eq!(dead_chunk_entries.len(), 1, "premise: dead chunk stamped > T1");

    // Order A: doc 9 + dead chunk arrive before parent drop, followed by the direct shadow drop.
    order_a.apply_batch(&doc9_entries).unwrap();
    order_a.apply_batch(&dead_chunk_entries).unwrap();
    order_a.apply_batch(std::slice::from_ref(&parent_drop)).unwrap();
    order_a.finish_purges_now().unwrap();
    order_a.apply_batch(&shadow_drop_entries).unwrap();
    order_a.finish_purges_now().unwrap();
    assert!(!holds_shadow(&order_a), "order A must stay without shadow");

    // Order B: parent drop arrives first, then doc 9, direct shadow drop, and dead chunk.
    order_b.apply_batch(std::slice::from_ref(&parent_drop)).unwrap();
    order_b.finish_purges_now().unwrap();
    order_b.apply_batch(&doc9_entries).unwrap();
    order_b.apply_batch(&shadow_drop_entries).unwrap();
    order_b.finish_purges_now().unwrap();
    order_b.apply_batch(&dead_chunk_entries).unwrap();
    assert!(!holds_shadow(&order_b), "order B must stay without shadow");
    assert_register_state_matches("direct shadow drop burial case B", &order_a, &order_b);

    // Direct call to drop_keeping_later_writes on a shadow with dropped.hlc <= parent.created and
    // no standing facts above dropped must return Dropped::Buried(true) (not Dropped::Kept).
    let (m, _dm) = engine();
    let c0 = m.create_collection(DB, COLL).unwrap();
    m.configure_vectors(DB, COLL, byo_config()).unwrap();
    let (_, sc0) = m.insert_stamped(&c0, doc! { "_id": 1i64, "text": "old" }).unwrap();
    let sh0 = m.get_collection(DB, &shadow_name()).unwrap();
    m.put_vectors(&sh0, &DocId::Int64(1), &[chunk_of(1, sc0.hlc, "old")]).unwrap();
    later();
    let drop_stamp = m.next_stamp();
    // Simulate parent recreated after drop_stamp with no vector config, while old shadow stands
    // from before drop_stamp.
    later();
    let mut parent_meta = m.get_collection(DB, COLL).unwrap();
    parent_meta.created = m.next_stamp().hlc;
    parent_meta.vector = None;
    parent_meta.vector_changed = Some(drop_stamp);
    let txn = m.begin_write(crate::WriterHolder::Ddl).unwrap();
    Engine::put_collection_meta(&txn, &parent_meta).unwrap();
    txn.commit().unwrap();
    let dropped_res = m
        .drop_keeping_later_writes(
            DB,
            &shadow_name(),
            drop_stamp,
            &|| Ok(()),
            crate::database_tombstone::Notify::Each,
        )
        .unwrap();
    assert_eq!(
        dropped_res,
        crate::late_drop::Dropped::Buried(true),
        "direct shadow drop with dropped <= parent.created and no standing facts must bury and report Buried(true)"
    );
    assert!(!holds_shadow(&m), "shadow must be buried");

    // Case C: parent already has floor D (from an earlier drop) and vector config is off;
    // shadow stands holding ONLY a dead chunk (`source_hlc <= D`, row stamp > T1 > D).
    // A direct shadow drop at T1 takes the survivors path (digest maxw > T1), sweeps the dead
    // chunk out, evaluates shadow_stands == false, and buries the shadow returning Buried(true).
    let (dc, _ddc) = engine();
    let dc_orders = dc.create_collection(DB, COLL).unwrap();
    dc.configure_vectors(DB, COLL, byo_config()).unwrap();
    let (_, old_s1) = dc.insert_stamped(&dc_orders, doc! { "_id": 1i64, "text": "old" }).unwrap();
    let dc_shadow = dc.get_collection(DB, &shadow_name()).unwrap();
    // Write a chunk whose source_hlc is old_s1 (below the parent's floor we plant below).
    later();
    let t1_drop = dc.next_stamp();
    later();
    dc.put_vectors(&dc_shadow, &DocId::Int64(1), &[chunk_of(1, old_s1.hlc, "dead-chunk")]).unwrap();
    // Plant parent floor at old_s1 (so chunk is dead under parent floor) and disable parent vector.
    let mut dc_parent = dc.get_collection(DB, COLL).unwrap();
    dc_parent.incarnation_floor = Some(old_s1.hlc);
    dc_parent.vector = None;
    dc_parent.vector_changed = Some(t1_drop);
    let txn = dc.begin_write(crate::WriterHolder::Ddl).unwrap();
    Engine::put_collection_meta(&txn, &dc_parent).unwrap();
    txn.commit().unwrap();
    let dead_drop = dc
        .drop_keeping_later_writes(
            DB,
            &shadow_name(),
            t1_drop,
            &|| Ok(()),
            crate::database_tombstone::Notify::Each,
        )
        .unwrap();
    assert_eq!(
        dead_drop,
        crate::late_drop::Dropped::Buried(true),
        "direct shadow drop whose sweep leaves only dead chunks must bury and report Buried(true)"
    );
    assert!(!holds_shadow(&dc), "shadow holding only dead chunks must be buried");

    // Case D: boundary tie where `parent.vector.is_some()` and `parent.vector_changed.hlc == drop.hlc`
    // (same HLC tie goes to the drop -> shadow must be buried, not kept).
    let (tie, _dtie) = engine();
    tie.create_collection(DB, COLL).unwrap();
    tie.configure_vectors(DB, COLL, byo_config()).unwrap();
    let cfg_stamp = tie.get_collection(DB, COLL).unwrap().vector_changed.unwrap();
    let tie_drop = tie
        .drop_keeping_later_writes(
            DB,
            &shadow_name(),
            cfg_stamp,
            &|| Ok(()),
            crate::database_tombstone::Notify::Each,
        )
        .unwrap();
    assert_eq!(
        tie_drop,
        crate::late_drop::Dropped::Buried(true),
        "direct shadow drop at exact parent vector_changed HLC tie must bury the shadow"
    );
    assert!(!holds_shadow(&tie), "shadow must be buried on exact HLC tie");
}

#[test]
fn snapshot_page_kept_shadow_drop_above_parent_created_keeps_and_sweeps_in_place() {
    let (sender, writer, _ds, _dw) = a_and_b_with_vectors();
    let (receiver, _dr) = engine();
    quiesce(&[&sender, &receiver]);
    let base_hlc = everything(&sender).last().unwrap().stamp.hlc;

    // Sender disables vectors with drop_vectors=true at T1 > parent.created.
    later();
    assert!(sender.disable_vectors(DB, COLL, true).unwrap());
    sender.finish_purges_now().unwrap();
    let drop_hlc = disable_and_shadow_drop_entries(&sender, base_hlc)
        .iter()
        .find(|e| e.kind == OpKind::DropCollection)
        .unwrap()
        .stamp
        .hlc;

    // Writer emits an empty-set marker at T2 > T1 and replicates it to sender, so sender holds
    // BOTH the shadow drop tombstone at T1 AND a remade shadow dated at T1.successor() > T1.
    later();
    let on_w = writer.get_collection(DB, COLL).unwrap();
    let s1 = writer.document_stamp(&on_w, &DocId::Int64(1)).unwrap().unwrap().hlc;
    let shadow_w = writer.get_collection(DB, &shadow_name()).unwrap();
    let set_id = writer.next_stamp().hlc;
    writer.put_vectors(&shadow_w, &DocId::Int64(1), &[empty_set_marker_of(1, s1, set_id)]).unwrap();
    let marker_entries = own_entries_after(&writer, drop_hlc);
    sender.apply_batch(&marker_entries).unwrap();
    assert!(holds_shadow(&sender), "premise: sender remade shadow above T1");
    assert!(
        sender.get_collection(DB, &shadow_name()).unwrap().created > drop_hlc,
        "premise: sender's shadow is dated above T1"
    );

    // Receiver still holds the pre-drop shadow (created < T1) with old chunk 1 and has NOT
    // received the marker or drop yet. Pull whole-database snapshot pages from sender.
    let mut progress = crate::SnapshotProgress::whole_database();
    for _ in 0..20 {
        if progress.is_complete() {
            break;
        }
        let page = sender.snapshot_page(progress.after().cloned(), progress.scope()).unwrap();
        let applied = receiver.apply_snapshot_page(sender.node_id(), &mut progress, &page).unwrap();
        assert!(
            applied.purge_pending.is_none(),
            "kept_by_the_page on direct shadow drop must sweep in place without waiting on a purge: {applied:?}"
        );
    }
    assert!(progress.is_complete(), "snapshot catch-up must finish");
    assert!(holds_shadow(&receiver), "receiver must hold the shadow after snapshot catch-up");
    let key = VectorRecord::id(&ChunkSource::from(&DocId::Int64(1)), 0);
    let sh_r = receiver.get_collection(DB, &shadow_name()).unwrap();
    let doc = receiver.get(&sh_r, &key).unwrap().expect("marker doc must be present on receiver");
    let rec: VectorRecord = bson::deserialize_from_document(doc).unwrap();
    assert!(rec.is_empty_set() && rec.marker, "receiver must hold the empty-set marker");
    // Sweeping old key 1#0 wrote a bare tombstone (raising rise-only bare_max) which the page's
    // live marker at 1#0 then overwrote, so verify live count + digest + register state directly.
    assert_eq!(
        sender.digest_row(shadow_id()).unwrap().unwrap().digest,
        receiver.digest_row(shadow_id()).unwrap().unwrap().digest,
        "shadow live digest must match after snapshot catch-up"
    );
    assert_register_state_matches_with_digest_walk(
        "snapshot kept_by_the_page shadow drop",
        &sender,
        &receiver,
        false,
    );
}

#[test]
fn direct_shadow_drop_mixed_clauses_equality_and_register_hash_match_across_orders() {
    let (a, b, _da, _db) = a_and_b_with_vectors();
    let (drop_first, _d1) = engine();
    let (write_first, _d2) = engine();
    let (reversed_shadow, _d3) = engine();
    for m in [&drop_first, &write_first, &reversed_shadow] {
        quiesce(&[&a, m]);
    }
    let base_hlc = everything(&a).last().unwrap().stamp.hlc;

    later();
    assert!(a.disable_vectors(DB, COLL, true).unwrap());
    a.finish_purges_now().unwrap();
    let a_entries = disable_and_shadow_drop_entries(&a, base_hlc);
    let drop_hlc = a_entries.iter().find(|e| e.kind == OpKind::DropCollection).unwrap().stamp.hlc;

    // Concurrent writes on B after the direct shadow drop: live chunk (doc 5), chunk tombstone
    // (doc 6), empty-set marker (doc 7), and an index on the shadow.
    later();
    let on_b = b.get_collection(DB, COLL).unwrap();
    let (_, s5) = b.insert_stamped(&on_b, doc! { "_id": 5i64, "text": "five" }).unwrap();
    let (_, s6) = b.insert_stamped(&on_b, doc! { "_id": 6i64, "text": "six" }).unwrap();
    let (_, s7) = b.insert_stamped(&on_b, doc! { "_id": 7i64, "text": "seven" }).unwrap();
    let shadow_b = b.get_collection(DB, &shadow_name()).unwrap();
    b.put_vectors(&shadow_b, &DocId::Int64(5), &[chunk_of(5, s5.hlc, "five")]).unwrap();
    b.put_vectors(&shadow_b, &DocId::Int64(6), &[chunk_of(6, s6.hlc, "six")]).unwrap();
    let key6 = VectorRecord::id(&ChunkSource::from(&DocId::Int64(6)), 0);
    assert!(b.delete(&shadow_b, &key6).unwrap());
    let set7 = b.next_stamp().hlc;
    b.put_vectors(&shadow_b, &DocId::Int64(7), &[empty_set_marker_of(7, s7.hlc, set7)]).unwrap();
    b.create_index(
        DB,
        &shadow_name(),
        vec![IndexField::ascending("text")],
        false,
        Some("by_text".into()),
    )
    .unwrap();
    let b_entries = own_entries_after(&b, drop_hlc);

    // Order 1: drop first, then B's entries.
    drop_first.apply_batch(&a_entries).unwrap();
    drop_first.finish_purges_now().unwrap();
    drop_first.apply_batch(&b_entries).unwrap();

    // Order 2: B's entries first, then drop.
    write_first.apply_batch(&b_entries).unwrap();
    write_first.apply_batch(&a_entries).unwrap();
    write_first.finish_purges_now().unwrap();

    // Order 3: drop first, then B's entries with shadow entries applied in reverse order.
    reversed_shadow.apply_batch(&a_entries).unwrap();
    reversed_shadow.finish_purges_now().unwrap();
    let (b_parent, mut b_shadow): (Vec<_>, Vec<_>) =
        b_entries.iter().cloned().partition(|e| e.collection == orders_id());
    reversed_shadow.apply_batch(&b_parent).unwrap();
    b_shadow.reverse();
    for entry in &b_shadow {
        let out = reversed_shadow.apply_batch(std::slice::from_ref(entry)).unwrap();
        assert_eq!(out.unknown_collection, 0, "reversed shadow delivery must not stop");
    }

    for (label, m) in [
        ("drop_first", &drop_first),
        ("write_first", &write_first),
        ("reversed_shadow", &reversed_shadow),
    ] {
        assert!(holds_shadow(m), "{label}: shadow must stand");
        let s = m.get_collection(DB, &shadow_name()).unwrap();
        assert!(m.get_vectors(&s, &DocId::Int64(1)).unwrap().is_empty(), "{label}: old chunk gone");
        assert_eq!(m.get_vectors(&s, &DocId::Int64(5)).unwrap().len(), 1, "{label}: doc 5 kept");
        assert!(
            m.get_vectors(&s, &DocId::Int64(6)).unwrap().is_empty(),
            "{label}: doc 6 tombstoned"
        );
        let key7 = VectorRecord::id(&ChunkSource::from(&DocId::Int64(7)), 0);
        assert!(m.get(&s, &key7).unwrap().is_some(), "{label}: doc 7 marker kept");
        assert!(s.indexes.iter().any(|i| i.name == "by_text"), "{label}: own index kept");
    }
    assert_register_state_matches("direct shadow drop mixed (1 vs 2)", &drop_first, &write_first);
    assert_register_state_matches(
        "direct shadow drop mixed (1 vs 3)",
        &drop_first,
        &reversed_shadow,
    );
}

#[test]
fn shadow_kept_by_the_page_does_not_spare_empty_redated_parent() {
    let (m, _d) = engine();
    let orders = m.create_collection(DB, COLL).unwrap();
    m.configure_vectors(DB, COLL, byo_config()).unwrap();
    later();
    let drop_d = m.next_stamp();
    // Parent was re-dated by a drop at D with sweep_owed = D and holds nothing above D, so its
    // own sweep must bury it. Shadow stands from before T1 < D.
    let mut parent = m.get_collection(DB, COLL).unwrap();
    parent.created = drop_d.hlc.successor();
    parent.redated = Some(crate::meta::Redated {
        created: parent.created,
        first_arrival: None,
        arrivals_from: None,
    });
    parent.sweep_owed = Some(drop_d);
    parent.vector = None;
    parent.vector_changed = Some(drop_d);
    let mut shadow = m.get_collection(DB, &shadow_name()).unwrap();
    let t1 = kimmy_core::Stamp::new(Hlc::new(drop_d.hlc.wall_ms - 1, 0), drop_d.node, drop_d.epoch);
    shadow.created = Hlc::new(orders.created.wall_ms, 0);
    let txn = m.begin_write(crate::WriterHolder::Ddl).unwrap();
    Engine::put_collection_meta(&txn, &parent).unwrap();
    Engine::put_collection_meta(&txn, &shadow).unwrap();
    crate::ended_marks::record_collection_drop_in(
        &txn,
        crate::ended_marks::Cause::Drop,
        parent.id,
        Some((DB, COLL)),
        &drop_d,
    )
    .unwrap();
    txn.commit().unwrap();

    // Keeping the shadow on a snapshot page must not forward kept_by_the_page to the parent's
    // prerequisite sweep.
    let dropped = m
        .drop_keeping_later_writes_with(
            DB,
            &shadow_name(),
            t1,
            &|| Ok(()),
            crate::database_tombstone::Notify::Each,
            true,
            crate::ended_marks::Cause::Drop,
        )
        .unwrap();
    assert_eq!(
        dropped,
        crate::late_drop::Dropped::Buried(true),
        "burying the empty re-dated parent must bury the shadow too"
    );
    assert!(
        m.get_collection(DB, COLL).is_err(),
        "empty re-dated parent must be buried, not spared by shadow's kept_by_the_page"
    );
    assert!(!holds_shadow(&m), "shadow must be buried with its empty re-dated parent");
}
