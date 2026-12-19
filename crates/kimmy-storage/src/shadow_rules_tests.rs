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
            crate::late_drop::PageHold::self_only(true),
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

#[test]
fn direct_shadow_drop_vs_reconfigure_then_disable_without_drop_converges_in_all_orders() {
    for with_initial_chunk in [true, false] {
        let (a, _da) = engine();
        let (b, _db) = engine();
        let (order_a, _d1) = engine();
        let (order_b, _d2) = engine();
        let (order_c, _d3) = engine();
        let (order_d, _d4) = engine();

        let orders = a.create_collection(DB, COLL).unwrap();
        a.configure_vectors(DB, COLL, byo_config()).unwrap();
        if with_initial_chunk {
            let (_, s1) = a.insert_stamped(&orders, doc! { "_id": 1i64, "text": "old" }).unwrap();
            let shadow = a.get_collection(DB, &shadow_name()).unwrap();
            a.put_vectors(&shadow, &DocId::Int64(1), &[chunk_of(1, s1.hlc, "old")]).unwrap();
        }
        quiesce(&[&a, &b, &order_a, &order_b, &order_c, &order_d]);
        let base_hlc = everything(&a).last().unwrap().stamp.hlc;

        later();
        assert!(a.disable_vectors(DB, COLL, true).unwrap());
        a.finish_purges_now().unwrap();
        let a_entries = disable_and_shadow_drop_entries(&a, base_hlc);
        assert_eq!(a_entries.len(), 2, "premise: disable + direct shadow drop");
        let drop_hlc =
            a_entries.iter().find(|e| e.kind == OpKind::DropCollection).unwrap().stamp.hlc;

        later();
        let mut cfg2 = byo_config();
        cfg2.fields = vec!["title".into()];
        b.configure_vectors(DB, COLL, cfg2).unwrap();
        let b_reconfig = own_entries_after(&b, drop_hlc);
        assert_eq!(b_reconfig.len(), 1, "premise: reconfigure above drop");
        let t2 = b_reconfig[0].stamp.hlc;

        later();
        assert!(b.disable_vectors(DB, COLL, false).unwrap());
        let b_disable = own_entries_after(&b, t2);
        assert_eq!(b_disable.len(), 1, "premise: disable without drop above reconfigure");

        // Order A: reconfigure + disable first, then direct shadow drop.
        order_a.apply_batch(&b_reconfig).unwrap();
        order_a.apply_batch(&b_disable).unwrap();
        order_a.apply_batch(&a_entries).unwrap();
        order_a.finish_purges_now().unwrap();

        // Order B: direct shadow drop first, then reconfigure, then disable without drop.
        order_b.apply_batch(&a_entries).unwrap();
        order_b.finish_purges_now().unwrap();
        order_b.apply_batch(&b_reconfig).unwrap();
        order_b.apply_batch(&b_disable).unwrap();
        order_b.finish_purges_now().unwrap();

        // Order C: direct shadow drop first, then disable, then reconfigure (loses LWW).
        order_c.apply_batch(&a_entries).unwrap();
        order_c.finish_purges_now().unwrap();
        order_c.apply_batch(&b_disable).unwrap();
        order_c.apply_batch(&b_reconfig).unwrap();
        order_c.finish_purges_now().unwrap();

        // Order D: reconfigure, then direct shadow drop (keeps shadow via parent config and
        // sweeps old chunk to a bare tombstone), then disable without drop.
        order_d.apply_batch(&b_reconfig).unwrap();
        order_d.apply_batch(&a_entries).unwrap();
        order_d.finish_purges_now().unwrap();
        order_d.apply_batch(&b_disable).unwrap();
        order_d.finish_purges_now().unwrap();

        let label = if with_initial_chunk {
            "reconfig+disable with initial chunk"
        } else {
            "reconfig+disable empty shadow"
        };
        for (name, m) in [
            ("order_a", &order_a),
            ("order_b", &order_b),
            ("order_c", &order_c),
            ("order_d", &order_d),
        ] {
            assert!(m.get_collection(DB, COLL).unwrap().vector.is_none(), "{label} {name}: off");
            assert!(
                !holds_shadow(m),
                "{label} {name}: shadow must be buried when vectors are disabled without post-drop facts"
            );
        }
        assert_register_state_matches(&format!("{label} (a vs b)"), &order_a, &order_b);
        assert_register_state_matches(&format!("{label} (a vs c)"), &order_a, &order_c);
        assert_register_state_matches(&format!("{label} (a vs d)"), &order_a, &order_d);
    }
}

#[test]
fn direct_shadow_drop_vs_reconfigure_with_post_drop_facts_then_disable_keeps_shadow() {
    for delete_chunk_before_disable in [false, true] {
        let (a, b, _da, _db) = a_and_b_with_vectors();
        let (order_a, _d1) = engine();
        let (order_b, _d2) = engine();
        let (order_d, _d3) = engine();
        quiesce(&[&a, &order_a, &order_b, &order_d]);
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
        b.configure_vectors(DB, COLL, cfg2).unwrap();
        let on_b = b.get_collection(DB, COLL).unwrap();
        let (_, s5) = b.insert_stamped(&on_b, doc! { "_id": 5i64, "title": "five" }).unwrap();
        let shadow_b = b.get_collection(DB, &shadow_name()).unwrap();
        b.put_vectors(&shadow_b, &DocId::Int64(5), &[chunk_of(5, s5.hlc, "five")]).unwrap();
        if delete_chunk_before_disable {
            let key5 = VectorRecord::id(&ChunkSource::from(&DocId::Int64(5)), 0);
            assert!(b.delete(&shadow_b, &key5).unwrap(), "premise: post-drop chunk tombstone");
        }
        let b_before_disable = own_entries_after(&b, drop_hlc);
        let before_disable_hlc = b_before_disable.last().unwrap().stamp.hlc;

        later();
        assert!(b.disable_vectors(DB, COLL, false).unwrap());
        let b_disable = own_entries_after(&b, before_disable_hlc);

        order_a.apply_batch(&b_before_disable).unwrap();
        order_a.apply_batch(&b_disable).unwrap();
        order_a.apply_batch(&a_entries).unwrap();
        order_a.finish_purges_now().unwrap();

        order_b.apply_batch(&a_entries).unwrap();
        order_b.finish_purges_now().unwrap();
        order_b.apply_batch(&b_before_disable).unwrap();
        order_b.apply_batch(&b_disable).unwrap();
        order_b.finish_purges_now().unwrap();

        order_d.apply_batch(&b_before_disable).unwrap();
        order_d.apply_batch(&a_entries).unwrap();
        order_d.finish_purges_now().unwrap();
        order_d.apply_batch(&b_disable).unwrap();
        order_d.finish_purges_now().unwrap();

        let label = if delete_chunk_before_disable {
            "reconfig+chunk-tombstone+disable"
        } else {
            "reconfig+live-chunk+disable"
        };
        for (name, m) in [("order_a", &order_a), ("order_b", &order_b), ("order_d", &order_d)] {
            assert!(m.get_collection(DB, COLL).unwrap().vector.is_none(), "{label} {name}: off");
            assert!(
                holds_shadow(m),
                "{label} {name}: shadow must stand when post-drop facts exist"
            );
            let s = m.get_collection(DB, &shadow_name()).unwrap();
            assert_eq!(
                m.get_vectors(&s, &DocId::Int64(5)).unwrap().len(),
                usize::from(!delete_chunk_before_disable),
                "{label} {name}: doc 5 vector state"
            );
        }
        assert_register_state_matches(&format!("{label} (a vs b)"), &order_a, &order_b);
        assert_register_state_matches(&format!("{label} (a vs d)"), &order_a, &order_d);
    }
}

#[test]
fn direct_shadow_drop_then_create_shadow_reconfigure_disable_converges_in_all_orders() {
    let (a, b, _da, _db) = a_and_b_with_vectors();
    let (order_1, _d1) = engine();
    let (order_2, _d2) = engine();
    let (order_3, _d3) = engine();
    quiesce(&[&a, &order_1, &order_2, &order_3]);
    let base_hlc = everything(&a).last().unwrap().stamp.hlc;

    later();
    assert!(a.disable_vectors(DB, COLL, true).unwrap());
    a.finish_purges_now().unwrap();
    let a_entries = disable_and_shadow_drop_entries(&a, base_hlc);
    let drop_hlc = a_entries.iter().find(|e| e.kind == OpKind::DropCollection).unwrap().stamp.hlc;

    // B sees A's drop first so B's reconfigure emits CreateCollection(shadow) + ConfigureVectors.
    b.apply_batch(&a_entries).unwrap();
    b.finish_purges_now().unwrap();
    later();
    let mut cfg2 = byo_config();
    cfg2.fields = vec!["title".into()];
    b.configure_vectors(DB, COLL, cfg2).unwrap();
    let b_reconfig = own_entries_after(&b, drop_hlc);
    assert_eq!(b_reconfig.len(), 2, "premise: CreateCollection(shadow) + ConfigureVectors(Some)");
    let b_create_shadow: Vec<_> =
        b_reconfig.iter().filter(|e| e.kind == OpKind::CreateCollection).cloned().collect();
    let b_cfg: Vec<_> =
        b_reconfig.iter().filter(|e| e.kind == OpKind::ConfigureVectors).cloned().collect();
    let t2 = b_reconfig.last().unwrap().stamp.hlc;

    later();
    assert!(b.disable_vectors(DB, COLL, false).unwrap());
    b.finish_purges_now().unwrap();
    let b_disable = own_entries_after(&b, t2);
    assert_eq!(b_disable.len(), 1);

    // Order 1: T1 -> CreateCollection(shadow) -> ConfigureVectors(Some) -> ConfigureVectors(None).
    order_1.apply_batch(&a_entries).unwrap();
    order_1.finish_purges_now().unwrap();
    order_1.apply_batch(&b_reconfig).unwrap();
    order_1.apply_batch(&b_disable).unwrap();
    order_1.finish_purges_now().unwrap();

    // Order 2: T1 -> ConfigureVectors(None) -> ConfigureVectors(Some) -> CreateCollection(shadow).
    order_2.apply_batch(&a_entries).unwrap();
    order_2.finish_purges_now().unwrap();
    order_2.apply_batch(&b_disable).unwrap();
    order_2.apply_batch(&b_cfg).unwrap();
    order_2.apply_batch(&b_create_shadow).unwrap();
    order_2.finish_purges_now().unwrap();

    // Order 3: CreateCollection(shadow) -> ConfigureVectors(Some) -> ConfigureVectors(None) -> T1.
    order_3.apply_batch(&b_reconfig).unwrap();
    order_3.apply_batch(&b_disable).unwrap();
    order_3.apply_batch(&a_entries).unwrap();
    order_3.finish_purges_now().unwrap();

    for (name, m) in
        [("b", &b), ("order_1", &order_1), ("order_2", &order_2), ("order_3", &order_3)]
    {
        assert!(m.get_collection(DB, COLL).unwrap().vector.is_none(), "{name}: off");
        assert!(!holds_shadow(m), "{name}: empty shadow under drop floor must be buried");
    }
    assert_register_state_matches("create+reconfig+disable (1 vs 2)", &order_1, &order_2);
    assert_register_state_matches("create+reconfig+disable (1 vs 3)", &order_1, &order_3);
    assert_register_state_matches("create+reconfig+disable (1 vs b)", &order_1, &b);
}

#[test]
fn parent_drop_vs_reconfigure_then_disable_without_drop_converges_in_all_orders() {
    let (a, b, _da, _db) = a_and_b_with_vectors();
    let (order_a, _d1) = engine();
    let (order_b, _d2) = engine();
    let (order_c, _d3) = engine();
    quiesce(&[&a, &order_a, &order_b, &order_c]);

    later();
    assert!(a.drop_collection(DB, COLL).unwrap());
    a.finish_purges_now().unwrap();
    let parent_drop = drop_entry_of(&a);
    let drop_hlc = parent_drop.stamp.hlc;

    later();
    let mut cfg2 = byo_config();
    cfg2.fields = vec!["title".into()];
    b.configure_vectors(DB, COLL, cfg2).unwrap();
    let b_reconfig = own_entries_after(&b, drop_hlc);
    let t2 = b_reconfig.last().unwrap().stamp.hlc;

    later();
    assert!(b.disable_vectors(DB, COLL, false).unwrap());
    let b_disable = own_entries_after(&b, t2);

    // Order A: reconfigure -> disable -> parent drop.
    order_a.apply_batch(&b_reconfig).unwrap();
    order_a.apply_batch(&b_disable).unwrap();
    order_a.apply_batch(std::slice::from_ref(&parent_drop)).unwrap();
    order_a.finish_purges_now().unwrap();

    // Order B: parent drop -> reconfigure -> disable.
    order_b.apply_batch(std::slice::from_ref(&parent_drop)).unwrap();
    order_b.finish_purges_now().unwrap();
    order_b.apply_batch(&b_reconfig).unwrap();
    order_b.apply_batch(&b_disable).unwrap();
    order_b.finish_purges_now().unwrap();

    // Order C: parent drop -> disable -> reconfigure.
    order_c.apply_batch(std::slice::from_ref(&parent_drop)).unwrap();
    order_c.finish_purges_now().unwrap();
    order_c.apply_batch(&b_disable).unwrap();
    order_c.apply_batch(&b_reconfig).unwrap();
    order_c.finish_purges_now().unwrap();

    for (name, m) in [("order_a", &order_a), ("order_b", &order_b), ("order_c", &order_c)] {
        let p = m.get_collection(DB, COLL).expect("parent kept by post-drop vector_changed");
        assert!(p.vector.is_none(), "{name}: vectors off");
        assert!(!holds_shadow(m), "{name}: empty shadow buried");
    }
    assert_register_state_matches("parent drop reconfig+disable (a vs b)", &order_a, &order_b);
    assert_register_state_matches("parent drop reconfig+disable (a vs c)", &order_a, &order_c);
}

#[test]
fn snapshot_stale_shadow_after_drop_and_disable_converges() {
    let (a, b, _da, _db) = a_and_b_with_vectors();
    let (sender_at_t2, _ds1) = engine();
    let (receiver_at_t3, _dr1) = engine();
    let (receiver_at_t2, _dr2) = engine();
    quiesce(&[&a, &sender_at_t2, &receiver_at_t3, &receiver_at_t2]);
    let base_hlc = everything(&a).last().unwrap().stamp.hlc;

    later();
    assert!(a.disable_vectors(DB, COLL, true).unwrap());
    a.finish_purges_now().unwrap();
    let a_entries = disable_and_shadow_drop_entries(&a, base_hlc);
    let drop_hlc = a_entries.iter().find(|e| e.kind == OpKind::DropCollection).unwrap().stamp.hlc;

    later();
    let mut cfg2 = byo_config();
    cfg2.fields = vec!["title".into()];
    b.configure_vectors(DB, COLL, cfg2).unwrap();
    let b_reconfig = own_entries_after(&b, drop_hlc);
    let t2 = b_reconfig.last().unwrap().stamp.hlc;

    later();
    assert!(b.disable_vectors(DB, COLL, false).unwrap());
    let b_disable = own_entries_after(&b, t2);

    // Direction 1: sender is at T1+T2 (holds empty shadow), receiver already has T1+T3 (no shadow).
    sender_at_t2.apply_batch(&a_entries).unwrap();
    sender_at_t2.finish_purges_now().unwrap();
    sender_at_t2.apply_batch(&b_reconfig).unwrap();
    assert!(holds_shadow(&sender_at_t2), "premise: sender holds shadow at T2");

    receiver_at_t3.apply_batch(&a_entries).unwrap();
    receiver_at_t3.finish_purges_now().unwrap();
    receiver_at_t3.apply_batch(&b_disable).unwrap();
    assert!(!holds_shadow(&receiver_at_t3), "premise: receiver has no shadow at T3");

    let mut progress = crate::SnapshotProgress::whole_database();
    for _ in 0..20 {
        if progress.is_complete() {
            break;
        }
        let page = sender_at_t2.snapshot_page(progress.after().cloned(), progress.scope()).unwrap();
        let applied = receiver_at_t3
            .apply_snapshot_page(sender_at_t2.node_id(), &mut progress, &page)
            .unwrap();
        assert!(applied.purge_pending.is_none());
    }
    assert!(progress.is_complete());
    assert!(
        !holds_shadow(&receiver_at_t3),
        "stale snapshot page from T2 must not resurrect empty shadow on receiver at T3"
    );

    // Direction 2: receiver is at T1+T2 (holds empty shadow), pulls snapshot from T1+T2+T3 sender.
    receiver_at_t2.apply_batch(&a_entries).unwrap();
    receiver_at_t2.finish_purges_now().unwrap();
    receiver_at_t2.apply_batch(&b_reconfig).unwrap();
    assert!(holds_shadow(&receiver_at_t2), "premise: receiver holds shadow at T2");

    let mut progress2 = crate::SnapshotProgress::whole_database();
    for _ in 0..20 {
        if progress2.is_complete() {
            break;
        }
        let page =
            receiver_at_t3.snapshot_page(progress2.after().cloned(), progress2.scope()).unwrap();
        let applied = receiver_at_t2
            .apply_snapshot_page(receiver_at_t3.node_id(), &mut progress2, &page)
            .unwrap();
        assert!(applied.purge_pending.is_none());
    }
    assert!(progress2.is_complete());
    receiver_at_t2.finish_purges_now().unwrap();
    assert!(
        !holds_shadow(&receiver_at_t2),
        "snapshot disable at T3 must retire empty floored shadow on receiver at T2"
    );
    assert_register_state_matches(
        "snapshot stale shadow convergence",
        &receiver_at_t3,
        &receiver_at_t2,
    );
}

#[test]
fn orphan_shadow_source_walk_emptying_shadow_buries_it_and_matches_reverse_order() {
    let (origin, _do) = engine();
    let (dropper, _dd) = engine();
    let (writer, _dw) = engine();
    let (orphan_order, _d1) = engine();
    let (normal_order, _d2) = engine();

    let orders = origin.create_collection(DB, COLL).unwrap();
    origin.configure_vectors(DB, COLL, byo_config()).unwrap();
    let (_, s1) = origin.insert_stamped(&orders, doc! { "_id": 1i64, "text": "old" }).unwrap();
    quiesce(&[&origin, &dropper, &writer]);

    // Extract the initial CreateCollection(shadow) entry.
    let create_shadow: Vec<OplogEntry> = everything(&origin)
        .into_iter()
        .filter(|e| e.kind == OpKind::CreateCollection && e.collection == shadow_id())
        .collect();
    assert_eq!(create_shadow.len(), 1, "premise: CreateCollection(shadow)");

    // Origin drops orders at P (covering doc 1 at s1 <= P), then recreates orders at R > P.
    later();
    assert!(origin.drop_collection(DB, COLL).unwrap());
    origin.finish_purges_now().unwrap();
    let parent_drop = drop_entry_of(&origin);
    let p_hlc = parent_drop.stamp.hlc;
    assert!(s1.hlc <= p_hlc, "premise: doc 1 is at or below parent drop P");

    later();
    origin.create_collection(DB, COLL).unwrap();
    let parent_recreate: Vec<OplogEntry> = everything(&origin)
        .into_iter()
        .filter(|e| {
            e.kind == OpKind::CreateCollection && e.collection == orders_id() && e.stamp.hlc > p_hlc
        })
        .collect();
    assert_eq!(parent_recreate.len(), 1, "premise: CreateCollection(orders) at R > P");

    // Dropper (unaware of P) directly drops the shadow at T1 > P.
    later();
    let before_t1 = everything(&dropper).last().unwrap().stamp.hlc;
    assert!(dropper.disable_vectors(DB, COLL, true).unwrap());
    dropper.finish_purges_now().unwrap();
    let direct_shadow_drop: Vec<OplogEntry> = own_entries_after(&dropper, before_t1)
        .into_iter()
        .filter(|e| e.kind == OpKind::DropCollection && e.collection == shadow_id())
        .collect();
    assert_eq!(direct_shadow_drop.len(), 1, "premise: direct DropCollection(shadow) at T1");
    let t1 = direct_shadow_drop[0].stamp.hlc;
    assert!(t1 > p_hlc, "premise: T1 > P");

    // Writer (unaware of P and T1) writes chunk W with source_hlc = s1 <= P and stamp T2 > T1.
    later();
    let shadow_w = writer.get_collection(DB, &shadow_name()).unwrap();
    assert_eq!(
        writer.put_vectors(&shadow_w, &DocId::Int64(1), &[chunk_of(1, s1.hlc, "old")]).unwrap(),
        1
    );
    let chunk_w: Vec<OplogEntry> = own_entries_after(&writer, t1)
        .into_iter()
        .filter(|e| e.collection == shadow_id())
        .collect();
    assert_eq!(chunk_w.len(), 1, "premise: chunk W stamped T2 > T1");

    // Orphan order: parent is absent when CreateCollection(shadow), W, and Drop(shadow, T1) apply.
    orphan_order.apply_batch(&create_shadow).unwrap();
    orphan_order.apply_batch(&chunk_w).unwrap();
    orphan_order.apply_batch(&direct_shadow_drop).unwrap();
    orphan_order.finish_purges_now().unwrap();
    assert!(holds_shadow(&orphan_order), "premise: orphan shadow kept W while parent was absent");
    assert_eq!(
        orphan_order.get_collection(DB, &shadow_name()).unwrap().incarnation_floor,
        Some(t1),
        "premise: orphan shadow took incarnation_floor = T1"
    );

    // Now parent drop P and recreation R arrive on orphan_order -> source walk removes W and
    // must bury the resulting empty shadow.
    orphan_order.apply_batch(std::slice::from_ref(&parent_drop)).unwrap();
    orphan_order.apply_batch(&parent_recreate).unwrap();
    orphan_order.finish_purges_now().unwrap();

    // Normal order: parent drop P and recreation R arrive before shadow drop and W.
    normal_order.apply_batch(std::slice::from_ref(&parent_drop)).unwrap();
    normal_order.finish_purges_now().unwrap();
    normal_order.apply_batch(&parent_recreate).unwrap();
    normal_order.apply_batch(&create_shadow).unwrap();
    normal_order.apply_batch(&direct_shadow_drop).unwrap();
    normal_order.finish_purges_now().unwrap();
    normal_order.apply_batch(&chunk_w).unwrap();
    normal_order.finish_purges_now().unwrap();

    assert!(
        orphan_order.get_collection(DB, COLL).is_ok(),
        "premise: parent stands on orphan_order"
    );
    assert!(
        normal_order.get_collection(DB, COLL).is_ok(),
        "premise: parent stands on normal_order"
    );
    assert!(!holds_shadow(&normal_order), "premise: normal order buried shadow");
    assert!(
        !holds_shadow(&orphan_order),
        "orphan shadow emptied by walk_the_shadows_sources must be buried to match normal order"
    );
    assert_register_state_matches(
        "orphan shadow empty after source walk",
        &orphan_order,
        &normal_order,
    );
}

#[test]
fn orphan_shadow_source_walk_keeping_live_chunk_or_empty_set_still_stands() {
    for keep_empty_set in [false, true] {
        let (origin, _do) = engine();
        let (dropper, _dd) = engine();
        let (writer, _dw) = engine();
        let (orphan_order, _d1) = engine();
        let (normal_order, _d2) = engine();

        let orders = origin.create_collection(DB, COLL).unwrap();
        origin.configure_vectors(DB, COLL, byo_config()).unwrap();
        let (_, s1) = origin.insert_stamped(&orders, doc! { "_id": 1i64, "text": "old" }).unwrap();
        quiesce(&[&origin, &dropper, &writer]);

        let create_shadow: Vec<OplogEntry> = everything(&origin)
            .into_iter()
            .filter(|e| e.kind == OpKind::CreateCollection && e.collection == shadow_id())
            .collect();

        later();
        assert!(origin.drop_collection(DB, COLL).unwrap());
        origin.finish_purges_now().unwrap();
        let parent_drop = drop_entry_of(&origin);
        let p_hlc = parent_drop.stamp.hlc;

        later();
        origin.create_collection(DB, COLL).unwrap();
        let parent_recreate: Vec<OplogEntry> = everything(&origin)
            .into_iter()
            .filter(|e| {
                e.kind == OpKind::CreateCollection
                    && e.collection == orders_id()
                    && e.stamp.hlc > p_hlc
            })
            .collect();

        later();
        let before_t1 = everything(&dropper).last().unwrap().stamp.hlc;
        assert!(dropper.disable_vectors(DB, COLL, true).unwrap());
        dropper.finish_purges_now().unwrap();
        let direct_shadow_drop: Vec<OplogEntry> = own_entries_after(&dropper, before_t1)
            .into_iter()
            .filter(|e| e.kind == OpKind::DropCollection && e.collection == shadow_id())
            .collect();
        let t1 = direct_shadow_drop[0].stamp.hlc;

        later();
        let shadow_w = writer.get_collection(DB, &shadow_name()).unwrap();
        // Dead chunk W (source <= P, stamp > T1) AND a surviving fact above T1.
        writer.put_vectors(&shadow_w, &DocId::Int64(1), &[chunk_of(1, s1.hlc, "old")]).unwrap();
        if keep_empty_set {
            let set_id = writer.next_stamp().hlc;
            writer
                .put_vectors(&shadow_w, &DocId::Int64(2), &[empty_set_marker_of(2, s1.hlc, set_id)])
                .unwrap();
        } else {
            let on_w = writer.get_collection(DB, COLL).unwrap();
            let (_, s2) =
                writer.insert_stamped(&on_w, doc! { "_id": 2i64, "text": "new" }).unwrap();
            writer.put_vectors(&shadow_w, &DocId::Int64(2), &[chunk_of(2, s2.hlc, "new")]).unwrap();
        }
        let shadow_writes: Vec<OplogEntry> = own_entries_after(&writer, t1)
            .into_iter()
            .filter(|e| e.collection == shadow_id())
            .collect();
        assert_eq!(shadow_writes.len(), 2);

        orphan_order.apply_batch(&create_shadow).unwrap();
        orphan_order.apply_batch(&shadow_writes).unwrap();
        orphan_order.apply_batch(&direct_shadow_drop).unwrap();
        orphan_order.finish_purges_now().unwrap();
        orphan_order.apply_batch(std::slice::from_ref(&parent_drop)).unwrap();
        orphan_order.apply_batch(&parent_recreate).unwrap();
        orphan_order.finish_purges_now().unwrap();

        normal_order.apply_batch(std::slice::from_ref(&parent_drop)).unwrap();
        normal_order.finish_purges_now().unwrap();
        normal_order.apply_batch(&parent_recreate).unwrap();
        normal_order.apply_batch(&create_shadow).unwrap();
        normal_order.apply_batch(&direct_shadow_drop).unwrap();
        normal_order.finish_purges_now().unwrap();
        normal_order.apply_batch(&shadow_writes).unwrap();
        normal_order.finish_purges_now().unwrap();

        let label = if keep_empty_set {
            "orphan shadow walk keeping empty set"
        } else {
            "orphan shadow walk keeping live chunk"
        };
        assert!(holds_shadow(&orphan_order), "{label}: orphan shadow must still stand");
        assert!(holds_shadow(&normal_order), "{label}: normal shadow must still stand");
        for m in [&orphan_order, &normal_order] {
            let s = m.get_collection(DB, &shadow_name()).unwrap();
            assert!(
                m.get_vectors(&s, &DocId::Int64(1)).unwrap().is_empty(),
                "{label}: dead chunk removed"
            );
            let key2 = VectorRecord::id(&ChunkSource::from(&DocId::Int64(2)), 0);
            assert!(m.get(&s, &key2).unwrap().is_some(), "{label}: surviving fact kept");
        }
        assert_register_state_matches_with_digest_walk(label, &orphan_order, &normal_order, false);
    }
}

#[test]
fn parent_drop_reconfig_with_swept_dead_chunk_then_disable_retires_shadow() {
    let (a, b, _da, _db) = a_and_b_with_vectors();
    let (order_b, _d1) = engine();
    let (order_d, _d2) = engine();
    quiesce(&[&a, &order_b, &order_d]);

    later();
    assert!(a.drop_collection(DB, COLL).unwrap());
    a.finish_purges_now().unwrap();
    let parent_drop = drop_entry_of(&a);
    let p_hlc = parent_drop.stamp.hlc;

    later();
    let on_b = b.get_collection(DB, COLL).unwrap();
    let s1 = b.document_stamp(&on_b, &DocId::Int64(1)).unwrap().unwrap().hlc;
    assert!(s1 <= p_hlc, "premise: doc 1 is at or below parent drop P");
    let mut cfg2 = byo_config();
    cfg2.fields = vec!["title".into()];
    b.configure_vectors(DB, COLL, cfg2).unwrap();
    let shadow_b = b.get_collection(DB, &shadow_name()).unwrap();
    // Write a dead chunk (source <= P, stamp > P) so shadow's LIVE_DIGESTS.maxw rises above P.
    b.put_vectors(&shadow_b, &DocId::Int64(1), &[chunk_of(1, s1, "dead-after-drop")]).unwrap();
    let b_before_disable = own_entries_after(&b, p_hlc);
    let before_disable_hlc = b_before_disable.last().unwrap().stamp.hlc;

    later();
    assert!(b.disable_vectors(DB, COLL, false).unwrap());
    let b_disable = own_entries_after(&b, before_disable_hlc);

    // Order D: reconfigure + dead chunk arrive first, then parent drop (keeps shadow via parent
    // config and sweeps the dead chunk to a bare tombstone at P while rise-only maxw stays > P),
    // then disable without drop triggers the bounded Rule 2 recheck and retires the shadow.
    order_d.apply_batch(&b_before_disable).unwrap();
    order_d.apply_batch(std::slice::from_ref(&parent_drop)).unwrap();
    order_d.finish_purges_now().unwrap();
    assert!(holds_shadow(&order_d), "premise: shadow kept by parent config before disable");
    assert_eq!(order_d.count_by_id(shadow_id()).unwrap(), Some(0), "premise: dead chunk swept");
    order_d.apply_batch(&b_disable).unwrap();
    order_d.finish_purges_now().unwrap();

    // Order B: parent drop first, then reconfigure + dead chunk (refused by Rule 1), then disable.
    order_b.apply_batch(std::slice::from_ref(&parent_drop)).unwrap();
    order_b.finish_purges_now().unwrap();
    order_b.apply_batch(&b_before_disable).unwrap();
    order_b.apply_batch(&b_disable).unwrap();
    order_b.finish_purges_now().unwrap();

    assert!(order_d.get_collection(DB, COLL).unwrap().vector.is_none());
    assert!(order_b.get_collection(DB, COLL).unwrap().vector.is_none());
    assert!(!holds_shadow(&order_b), "premise: order B has no shadow");
    assert!(
        !holds_shadow(&order_d),
        "disable without drop must retire shadow whose rise-only maxw > floor came only from a swept dead chunk"
    );
    assert_register_state_matches("swept dead chunk maxw recheck on disable", &order_d, &order_b);
}

#[test]
fn parent_kept_by_page_does_not_spare_empty_shadow_on_sweep_or_source_walk() {
    let (sender, _ds) = engine();
    let (receiver, _dr) = engine();

    let orders = sender.create_collection(DB, COLL).unwrap();
    sender.configure_vectors(DB, COLL, byo_config()).unwrap();
    let (_, s1) = sender.insert_stamped(&orders, doc! { "_id": 1i64, "text": "old" }).unwrap();
    let shadow_s = sender.get_collection(DB, &shadow_name()).unwrap();
    sender.put_vectors(&shadow_s, &DocId::Int64(1), &[chunk_of(1, s1.hlc, "old")]).unwrap();
    quiesce(&[&sender, &receiver]);

    // Sender drops parent at P and recreates parent at R > P (no vectors, no shadow).
    later();
    assert!(sender.drop_collection(DB, COLL).unwrap());
    sender.finish_purges_now().unwrap();
    let p_hlc = drop_entry_of(&sender).stamp.hlc;

    later();
    sender.create_collection(DB, COLL).unwrap();
    assert!(sender.get_collection(DB, COLL).is_ok());
    assert!(!holds_shadow(&sender), "premise: sender has no shadow");

    // Receiver (unaware of P) writes a chunk from dead doc 1 at T2 > P.
    later();
    let shadow_r = receiver.get_collection(DB, &shadow_name()).unwrap();
    receiver
        .put_vectors(&shadow_r, &DocId::Int64(1), &[chunk_of(1, s1.hlc, "stale-after-p")])
        .unwrap();
    assert!(
        receiver
            .document_stamp(&shadow_r, &VectorRecord::id(&ChunkSource::from(&DocId::Int64(1)), 0))
            .unwrap()
            .unwrap()
            .hlc
            > p_hlc
    );

    let mut progress = crate::SnapshotProgress::whole_database();
    for _ in 0..20 {
        if progress.is_complete() {
            break;
        }
        let page = sender.snapshot_page(progress.after().cloned(), progress.scope()).unwrap();
        let applied = receiver.apply_snapshot_page(sender.node_id(), &mut progress, &page).unwrap();
        if let Some(id) = applied.purge_pending {
            receiver.purge_dropped_collection(id).unwrap();
        }
    }
    assert!(progress.is_complete(), "premise: snapshot completed");
    receiver.finish_purges_now().unwrap();

    assert!(
        !holds_shadow(&receiver),
        "parent's kept_by_the_page must not spare an empty shadow on sweep or source walk"
    );
    // Quiesce sender with receiver's dead chunk entry so both reach equal witnessed cut.
    quiesce(&[&sender, &receiver]);
    sender.finish_purges_now().unwrap();
    receiver.finish_purges_now().unwrap();
    assert!(!holds_shadow(&sender), "sender must still have no shadow after dead chunk arrives");
    assert!(!holds_shadow(&receiver), "receiver must still have no shadow after quiesce");
    assert_register_state_matches("parent kept_by_the_page vs absent shadow", &sender, &receiver);
}

#[test]
fn behind_sender_unfloored_empty_shadow_does_not_block_retiring_floored_shadow() {
    let (a, b, _da, _db) = a_and_b_with_vectors();
    let (r, _dr) = engine();
    quiesce(&[&a, &r]);
    let base_hlc = everything(&a).last().unwrap().stamp.hlc;

    // A disables vectors with drop_vectors=true at T1.
    later();
    assert!(a.disable_vectors(DB, COLL, true).unwrap());
    a.finish_purges_now().unwrap();
    let a_entries = disable_and_shadow_drop_entries(&a, base_hlc);
    let drop_hlc = a_entries.iter().find(|e| e.kind == OpKind::DropCollection).unwrap().stamp.hlc;

    // B (unaware of T1, so unfloored) reconfigures at T2 > T1 and disables without drop at T3 > T2.
    later();
    let mut cfg2 = byo_config();
    cfg2.fields = vec!["title".into()];
    b.configure_vectors(DB, COLL, cfg2).unwrap();
    let b_reconfig = own_entries_after(&b, drop_hlc);

    later();
    assert!(b.disable_vectors(DB, COLL, false).unwrap());
    assert!(holds_shadow(&b), "premise: unfloored B keeps empty shadow on disable(false)");

    // R has T1 + T2 (floored empty shadow), then pulls whole-database snapshot from behind B.
    r.apply_batch(&a_entries).unwrap();
    r.finish_purges_now().unwrap();
    r.apply_batch(&b_reconfig).unwrap();
    assert!(holds_shadow(&r), "premise: R holds empty floored shadow at T2");

    let mut progress = crate::SnapshotProgress::whole_database();
    for _ in 0..20 {
        if progress.is_complete() {
            break;
        }
        let page = b.snapshot_page(progress.after().cloned(), progress.scope()).unwrap();
        let applied = r.apply_snapshot_page(b.node_id(), &mut progress, &page).unwrap();
        if let Some(id) = applied.purge_pending {
            r.purge_dropped_collection(id).unwrap();
        }
    }
    assert!(progress.is_complete(), "premise: snapshot from behind B completed on R");
    r.finish_purges_now().unwrap();

    // B later receives T1 and buries its shadow.
    b.apply_batch(&a_entries).unwrap();
    b.finish_purges_now().unwrap();
    assert!(!holds_shadow(&b), "premise: B buried shadow once T1 arrived");
    assert!(
        !holds_shadow(&r),
        "behind sender's unfloored empty shadow must not prevent retiring R's floored empty shadow"
    );
    assert_register_state_matches("behind sender unfloored empty shadow", &b, &r);
}

#[test]
fn snapshot_with_disabled_parent_and_post_floor_shadow_facts_preserves_shadow() {
    for with_own_index in [false, true] {
        let (a, b, _da, _db) = a_and_b_with_vectors();
        let (r, _dr) = engine();
        quiesce(&[&a, &r]);
        let base_hlc = everything(&a).last().unwrap().stamp.hlc;

        later();
        assert!(a.disable_vectors(DB, COLL, true).unwrap());
        a.finish_purges_now().unwrap();
        let a_entries = disable_and_shadow_drop_entries(&a, base_hlc);
        let drop_hlc =
            a_entries.iter().find(|e| e.kind == OpKind::DropCollection).unwrap().stamp.hlc;

        // B sees T1, reconfigures at T2 > T1, writes post-T1 facts (live chunk or own index),
        // then disables without drop at T3 > T2.
        b.apply_batch(&a_entries).unwrap();
        b.finish_purges_now().unwrap();
        later();
        let mut cfg2 = byo_config();
        cfg2.fields = vec!["title".into()];
        b.configure_vectors(DB, COLL, cfg2).unwrap();
        let b_reconfig = own_entries_after(&b, drop_hlc);
        if with_own_index {
            b.create_index(
                DB,
                &shadow_name(),
                vec![IndexField::ascending("text")],
                false,
                Some("by_text".into()),
            )
            .unwrap();
        } else {
            let on_b = b.get_collection(DB, COLL).unwrap();
            let (_, s5) = b.insert_stamped(&on_b, doc! { "_id": 5i64, "title": "five" }).unwrap();
            let shadow_b = b.get_collection(DB, &shadow_name()).unwrap();
            b.put_vectors(&shadow_b, &DocId::Int64(5), &[chunk_of(5, s5.hlc, "five")]).unwrap();
        }
        later();
        assert!(b.disable_vectors(DB, COLL, false).unwrap());
        assert!(holds_shadow(&b), "premise: B keeps shadow with post-drop fact");

        // R holds T1 + T2 (floored empty shadow) and catches up from B via whole-db snapshot.
        r.apply_batch(&a_entries).unwrap();
        r.finish_purges_now().unwrap();
        r.apply_batch(&b_reconfig).unwrap();
        assert!(holds_shadow(&r), "premise: R holds floored empty shadow before snapshot");

        let mut progress = crate::SnapshotProgress::whole_database();
        for _ in 0..20 {
            if progress.is_complete() {
                break;
            }
            let page = b.snapshot_page(progress.after().cloned(), progress.scope()).unwrap();
            let applied = r.apply_snapshot_page(b.node_id(), &mut progress, &page).unwrap();
            if let Some(id) = applied.purge_pending {
                r.purge_dropped_collection(id).unwrap();
            }
        }
        assert!(progress.is_complete(), "premise: snapshot completed");
        r.finish_purges_now().unwrap();

        let label = if with_own_index {
            "snapshot disabled parent + post-floor shadow index"
        } else {
            "snapshot disabled parent + post-floor live chunk"
        };
        assert!(holds_shadow(&r), "{label}: receiver must preserve shadow with post-floor fact");
        let sr = r.get_collection(DB, &shadow_name()).unwrap();
        if with_own_index {
            assert!(sr.indexes.iter().any(|i| i.name == "by_text"), "{label}: index preserved");
        } else {
            assert_eq!(
                r.get_vectors(&sr, &DocId::Int64(5)).unwrap().len(),
                1,
                "{label}: live chunk preserved"
            );
        }
        assert_register_state_matches(label, &b, &r);
    }
}

#[test]
fn recheck_interrupted_by_stop_walks_resumes_on_restart_reconcile() {
    let (a, b, _da, _db) = a_and_b_with_vectors();
    let (order_b, _d1) = engine();
    let dir_d = tempfile::tempdir().unwrap();
    let path_d = dir_d.path().join("kimmy.redb");
    let order_d = Engine::open(&path_d).unwrap();
    quiesce(&[&a, &order_b, &order_d]);

    later();
    assert!(a.drop_collection(DB, COLL).unwrap());
    a.finish_purges_now().unwrap();
    let parent_drop = drop_entry_of(&a);
    let p_hlc = parent_drop.stamp.hlc;

    later();
    let on_b = b.get_collection(DB, COLL).unwrap();
    let s1 = b.document_stamp(&on_b, &DocId::Int64(1)).unwrap().unwrap().hlc;
    let mut cfg2 = byo_config();
    cfg2.fields = vec!["title".into()];
    b.configure_vectors(DB, COLL, cfg2).unwrap();
    let shadow_b = b.get_collection(DB, &shadow_name()).unwrap();
    b.put_vectors(&shadow_b, &DocId::Int64(1), &[chunk_of(1, s1, "dead-after-drop")]).unwrap();
    let b_before_disable = own_entries_after(&b, p_hlc);
    let before_disable_hlc = b_before_disable.last().unwrap().stamp.hlc;

    later();
    assert!(b.disable_vectors(DB, COLL, false).unwrap());
    let b_disable = own_entries_after(&b, before_disable_hlc);

    order_b.apply_batch(std::slice::from_ref(&parent_drop)).unwrap();
    order_b.finish_purges_now().unwrap();
    order_b.apply_batch(&b_before_disable).unwrap();
    order_b.apply_batch(&b_disable).unwrap();
    order_b.finish_purges_now().unwrap();
    assert!(!holds_shadow(&order_b), "premise: order B has no shadow");

    order_d.apply_batch(&b_before_disable).unwrap();
    order_d.apply_batch(std::slice::from_ref(&parent_drop)).unwrap();
    order_d.finish_purges_now().unwrap();
    assert!(holds_shadow(&order_d), "premise: shadow kept by parent config");

    // Simulate graceful shutdown drain stopping background walks while disable commits.
    order_d.stop_walks();
    let stopped = order_d.apply_batch(&b_disable);
    assert!(stopped.is_err(), "premise: post-commit recheck stopped by stop_walks");
    assert!(
        order_d.get_collection(DB, &shadow_name()).unwrap().sweep_owed.is_some(),
        "premise: durable recheck marker recorded on shadow before recheck stopped"
    );

    // Reopen from disk, run startup reconcile, and replay disable.
    drop(order_d);
    let order_d = Engine::open(&path_d).unwrap();
    order_d.reconcile_late_drops().unwrap();
    order_d.finish_purges_now().unwrap();
    order_d.apply_batch(&b_disable).unwrap();
    order_d.finish_purges_now().unwrap();

    assert!(order_d.get_collection(DB, COLL).unwrap().vector.is_none());
    assert!(
        !holds_shadow(&order_d),
        "interrupted post-commit recheck must resume on reconcile_late_drops and bury empty shadow"
    );
    assert_register_state_matches("restart after stopped recheck", &order_d, &order_b);
}

#[test]
fn multichunk_source_walk_detects_concurrent_snapshot_bare_tombstone_and_ignores_unrelated_writes()
{
    // Part 1: concurrent snapshot bare tombstone landing in chunk 1 keeps the shadow standing.
    let (m, _dm) = engine();
    let (peer, _dp) = engine();

    let orders = m.create_collection(DB, COLL).unwrap();
    m.configure_vectors(DB, COLL, byo_config()).unwrap();
    m.insert_stamped(&orders, doc! { "_id": 1i64, "text": "old" }).unwrap();
    quiesce(&[&m, &peer]);

    later();
    let p_stamp = m.next_stamp();
    let shadow = m.get_collection(DB, &shadow_name()).unwrap();
    {
        let txn = m.begin_write(crate::WriterHolder::Drop).unwrap();
        let tomb = codec::encode_doc_record(&kimmy_core::DocRecord::tombstone(p_stamp));
        {
            let mut docs = txn.open_table(tables::DOCS).unwrap();
            for i in 0..(crate::late_drop::SWEEP_CHUNK as i64 + 10) {
                let key = crate::docs::doc_key(&VectorRecord::id(
                    &ChunkSource::from(&DocId::Int64(i)),
                    0,
                ))
                .unwrap();
                crate::live_count::put_bare_tombstone(
                    &txn,
                    &mut docs,
                    shadow.id.0,
                    &key,
                    &tomb,
                    crate::vector_removal::Why::Dropped,
                )
                .unwrap();
            }
        }
        let mut parent_meta = m.get_collection(DB, COLL).unwrap();
        parent_meta.vector = None;
        parent_meta.vector_changed = Some(m.next_stamp());
        parent_meta.incarnation_floor = Some(p_stamp.hlc);
        Engine::put_collection_meta(&txn, &parent_meta).unwrap();
        let mut s_meta = shadow.clone();
        s_meta.incarnation_floor = Some(p_stamp.hlc);
        s_meta.source_walk_owed = Some(p_stamp);
        Engine::put_collection_meta(&txn, &s_meta).unwrap();
        txn.commit().unwrap();
    }

    later();
    let shadow_peer = peer.get_collection(DB, &shadow_name()).unwrap();
    let doc0_id = VectorRecord::id(&ChunkSource::from(&DocId::Int64(0)), 0);
    peer.put_vectors(&shadow_peer, &DocId::Int64(0), &[chunk_of(0, peer.next_stamp().hlc, "tmp")])
        .unwrap();
    assert!(peer.delete(&shadow_peer, &doc0_id).unwrap(), "premise: post-floor delete on peer");
    let peer_page = peer.snapshot_page(None, Some(shadow.id)).unwrap();
    assert!(peer_page.next.is_none(), "premise: single-page scoped snapshot");

    let calls = std::cell::Cell::new(0usize);
    let stop = || {
        let n = calls.get();
        calls.set(n + 1);
        if n == 1 {
            let mut prog = crate::SnapshotProgress::of_collection(shadow.id);
            m.apply_snapshot_page(peer.node_id(), &mut prog, &peer_page).unwrap();
        }
        Ok(())
    };
    m.walk_the_shadows_sources(DB, &shadow_name(), p_stamp, &stop, false).unwrap();
    assert!(calls.get() > 2, "premise: walk restarted after detecting concurrent bare tombstone");
    assert!(
        holds_shadow(&m),
        "multi-chunk walk_the_shadows_sources must keep shadow when a concurrent snapshot bare tombstone lands in chunk 1"
    );

    // Part 2: concurrent writes to an unrelated collection must NOT cause false-positive restarts
    // or prevent burying an empty shadow.
    let (m2, _dm2) = engine();
    m2.create_collection(DB, COLL).unwrap();
    m2.configure_vectors(DB, COLL, byo_config()).unwrap();
    let other = m2.create_collection(DB, "unrelated").unwrap();
    later();
    let p2 = m2.next_stamp();
    let shadow2 = m2.get_collection(DB, &shadow_name()).unwrap();
    {
        let txn = m2.begin_write(crate::WriterHolder::Drop).unwrap();
        let tomb = codec::encode_doc_record(&kimmy_core::DocRecord::tombstone(p2));
        {
            let mut docs = txn.open_table(tables::DOCS).unwrap();
            for i in 0..(crate::late_drop::SWEEP_CHUNK as i64 + 10) {
                let key = crate::docs::doc_key(&VectorRecord::id(
                    &ChunkSource::from(&DocId::Int64(i)),
                    0,
                ))
                .unwrap();
                crate::live_count::put_bare_tombstone(
                    &txn,
                    &mut docs,
                    shadow2.id.0,
                    &key,
                    &tomb,
                    crate::vector_removal::Why::Dropped,
                )
                .unwrap();
            }
        }
        let mut parent_meta = m2.get_collection(DB, COLL).unwrap();
        parent_meta.vector = None;
        parent_meta.vector_changed = Some(m2.next_stamp());
        parent_meta.incarnation_floor = Some(p2.hlc);
        Engine::put_collection_meta(&txn, &parent_meta).unwrap();
        let mut s_meta = shadow2.clone();
        s_meta.incarnation_floor = Some(p2.hlc);
        s_meta.source_walk_owed = Some(p2);
        Engine::put_collection_meta(&txn, &s_meta).unwrap();
        txn.commit().unwrap();
    }
    let calls2 = std::cell::Cell::new(0usize);
    let stop2 = || {
        let n = calls2.get();
        calls2.set(n + 1);
        m2.insert(&other, doc! { "_id": n as i64, "v": "noise" }).unwrap();
        Ok(())
    };
    m2.walk_the_shadows_sources(DB, &shadow_name(), p2, &stop2, false).unwrap();
    assert_eq!(calls2.get(), 2, "unrelated writes must not trigger shadow walk restarts");
    assert!(!holds_shadow(&m2), "empty shadow must be buried despite unrelated collection writes");
}

#[test]
fn retiring_shadow_without_prior_end_mark_records_parent_mark_for_owed_purges() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("kimmy.redb");
    let m = Engine::open(&path).unwrap();
    let orders = m.create_collection(DB, COLL).unwrap();
    m.configure_vectors(DB, COLL, byo_config()).unwrap();
    let (_, s1) = m.insert_stamped(&orders, doc! { "_id": 1i64, "text": "old" }).unwrap();
    let shadow = m.get_collection(DB, &shadow_name()).unwrap();
    m.put_vectors(&shadow, &DocId::Int64(1), &[chunk_of(1, s1.hlc, "old")]).unwrap();

    // Plant parent.incarnation_floor >= s1 without any DROP_FACTS / ENDED_MARKS row for shadow.id
    // (as happens when a snapshot adopts a parent floor after drop-tombstone retention GC).
    later();
    let floor = m.next_stamp().hlc;
    {
        let mut parent = m.get_collection(DB, COLL).unwrap();
        parent.incarnation_floor = Some(floor);
        let txn = m.begin_write(crate::WriterHolder::Ddl).unwrap();
        Engine::put_collection_meta(&txn, &parent).unwrap();
        txn.commit().unwrap();
    }
    assert!(m.ended_at(shadow_id()).unwrap().is_none(), "premise: no prior end mark for shadow");

    // Disable without drop retires the shadow while its old chunk remains unpurged on disk.
    assert!(m.disable_vectors(DB, COLL, false).unwrap());
    assert!(!holds_shadow(&m), "shadow retired under parent.incarnation_floor");

    // Reopen without having run purges: owed_purges() must still discover the unpurged shadow!
    drop(m);
    let m = Engine::open(&path).unwrap();
    let owed = m.owed_purges().unwrap();
    assert!(
        owed.contains(&shadow_id()),
        "owed_purges() must discover retired shadow after restart even with no prior drop fact: {owed:?}"
    );
    m.finish_purges_now().unwrap();
    assert!(m.owed_purges().unwrap().is_empty(), "purger cleaned all rows");
}

#[test]
fn four_op_drop_reconfig_disable_reconfig_and_unfloored_disable_converge() {
    let (a, b, _da, _db) = a_and_b_with_vectors();
    let (c, _dc) = engine();
    let (o1, _d1) = engine();
    let (o2, _d2) = engine();
    let (o3, _d3) = engine();
    let (o4, _d4) = engine();
    let (unfloored, _du) = engine();
    quiesce(&[&a, &c, &o1, &o2, &o3, &o4, &unfloored]);
    let base_hlc = everything(&a).last().unwrap().stamp.hlc;

    // Unfloored disable(false) always keeps the shadow standing.
    assert!(unfloored.disable_vectors(DB, COLL, false).unwrap());
    unfloored.finish_purges_now().unwrap();
    assert!(holds_shadow(&unfloored), "unfloored disable(false) must keep shadow standing");

    later();
    assert!(a.disable_vectors(DB, COLL, true).unwrap());
    a.finish_purges_now().unwrap();
    let t1_entries = disable_and_shadow_drop_entries(&a, base_hlc);
    let t1_hlc = t1_entries.iter().find(|e| e.kind == OpKind::DropCollection).unwrap().stamp.hlc;

    later();
    let mut cfg2 = byo_config();
    cfg2.fields = vec!["title".into()];
    b.configure_vectors(DB, COLL, cfg2).unwrap();
    let t2_entries = own_entries_after(&b, t1_hlc);
    let t2_hlc = t2_entries.last().unwrap().stamp.hlc;

    later();
    assert!(b.disable_vectors(DB, COLL, false).unwrap());
    let t3_entries = own_entries_after(&b, t2_hlc);
    let t3_hlc = t3_entries.last().unwrap().stamp.hlc;

    later();
    let mut cfg3 = byo_config();
    cfg3.fields = vec!["body".into()];
    c.configure_vectors(DB, COLL, cfg3).unwrap();
    let t4_entries = own_entries_after(&c, t3_hlc);

    for batch in [&t1_entries, &t2_entries, &t3_entries, &t4_entries] {
        o1.apply_batch(batch).unwrap();
        o1.finish_purges_now().unwrap();
    }
    for batch in [&t1_entries, &t4_entries, &t3_entries, &t2_entries] {
        o2.apply_batch(batch).unwrap();
        o2.finish_purges_now().unwrap();
    }
    for batch in [&t4_entries, &t3_entries, &t2_entries, &t1_entries] {
        o3.apply_batch(batch).unwrap();
        o3.finish_purges_now().unwrap();
    }
    for batch in [&t3_entries, &t1_entries, &t4_entries, &t2_entries] {
        o4.apply_batch(batch).unwrap();
        o4.finish_purges_now().unwrap();
    }

    for (name, m) in [("o1", &o1), ("o2", &o2), ("o3", &o3), ("o4", &o4)] {
        assert!(m.get_collection(DB, COLL).unwrap().vector.is_some(), "{name}: T4 wins");
        assert!(holds_shadow(m), "{name}: shadow must stand under T4");
    }
    assert_register_state_matches("4op o1 vs o2", &o1, &o2);
    assert_register_state_matches("4op o1 vs o3", &o1, &o3);
    assert_register_state_matches("4op o1 vs o4", &o1, &o4);
}
