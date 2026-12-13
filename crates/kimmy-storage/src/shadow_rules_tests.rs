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
