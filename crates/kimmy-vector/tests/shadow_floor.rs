//! A collection's vector shadow is judged by its parent's life: a new one takes the parent's bound, a drop is recorded
//! under the shadow's id too, and a vector made from a document of the dropped life is history (ADR-231).
//!
//! A member that had taken a drop's floor without holding the old vector shadow recorded nothing under the shadow's id.
//! The standing life's new shadow was then made with no floor, and the dropped life's vector rows entered it from a
//! member that was behind: search answered with text the client had deleted. The same came of a drop made by a member
//! before it had pulled the collection's vector configuration, with no page and no member cut off: its own drop
//! recorded nothing under the shadow's id.
//!
//! A third way needs no missing record. A member that has not heard a drop goes on writing the old documents' vectors
//! after it: each row is stamped above the drop, so every test of the row's own stamp passes it, and only what it was
//! made from says which life it belongs to.
//!
//! A fourth: a member that makes a name again before it has heard of the drop takes the dropped life's history
//! afterwards, its vector shadow with it, and the drop, when it comes, leaves that shadow as it is.
//!
//! The same rule says what a member does with a vector row where the drop is recorded and no shadow stands: at or below
//! the record it is history, and above it the row is left, for the shadow that may be on its way.
//!
//! The rows here are SWS-1, SWS-4's two entry legs, SWS-6, SWN-1, SWN-2's two entry routes, SWN-6, SWN-7 to SWN-10,
//! SWN-13, SWV-1 (with its database leg), SWV-2, SWV-3, SWV-5, SWV-6's two sides of the bound and SWG-1 to SWG-5
//! (SWG-2 with its leg where no record is held).

use std::time::Duration;

use bson::doc;
use kimmy_core::{
    CollectionId, DocId, Epoch, Hlc, NodeId, OpKind, OplogEntry, Stamp, VectorConfig, VectorRecord,
};
use kimmy_storage::{CollectionMeta, Engine, RetentionPolicy, SnapshotProgress, WalkScope};
use kimmy_vector::search::{SearchOptions, vector_search};

const OLD_TEXT: &str = "OLD CONTENT, DELETED BY THE CLIENT";

fn engine() -> (Engine, tempfile::TempDir) {
    let dir = tempfile::tempdir().unwrap();
    (Engine::open(&dir.path().join("kimmy.redb")).unwrap(), dir)
}

fn later() {
    std::thread::sleep(Duration::from_millis(5));
}

fn config() -> VectorConfig {
    VectorConfig {
        fields: vec!["text".into()],
        provider: kimmy_core::ProviderConfig::Byo {},
        dim: 4,
        metric: Default::default(),
        document_prefix: None,
        query_prefix: None,
        chunk: Default::default(),
    }
}

fn orders_id() -> CollectionId {
    CollectionId::derive("shop", "orders")
}

fn shadow_id() -> CollectionId {
    CollectionId::derive("shop", &kimmy_core::vector_meta::shadow_name("orders"))
}

fn shadow_of(e: &Engine) -> Option<CollectionMeta> {
    e.get_collection("shop", &kimmy_core::vector_meta::shadow_name("orders")).ok()
}

fn entries(e: &Engine) -> Vec<OplogEntry> {
    e.entries_for_peer(Hlc::ZERO, 10_000, WalkScope::Background).unwrap().entries
}

fn record_under_the_shadow(e: &Engine) -> Option<Stamp> {
    e.collection_dropped_at(shadow_id()).unwrap()
}

/// A client's vector for a document, made from the version `source_hlc`.
fn chunk(id: i64, source_hlc: Hlc, vector: [f32; 4], text: &str) -> VectorRecord {
    VectorRecord {
        source: DocId::Int64(id),
        chunk: 0,
        source_hlc,
        source_node: kimmy_core::NodeId::from_bytes([0; 16]),
        source_epoch: kimmy_core::Epoch::ZERO,
        source_lives: Vec::new(),
        marker: false,
        set: source_hlc,
        source_oldest: Some(source_hlc),
        vector: vector.to_vec(),
        text: text.into(),
        config: None,
        text_fp: None,
    }
}

fn put(e: &Engine, id: i64, vector: [f32; 4], text: &str) {
    let source_hlc = e.version_vector().unwrap().get(e.origin());
    let record = chunk(id, source_hlc, vector, text);
    e.put_vectors(&shadow_of(e).expect("premise: a shadow"), &DocId::Int64(id), &[record]).unwrap();
}

/// The documents 1, 2, 3 and 5 for which the member's shadow holds a row of the dropped life.
fn old_rows(e: &Engine) -> Vec<i64> {
    let Some(shadow) = shadow_of(e) else { return Vec::new() };
    [1i64, 2, 3, 5]
        .into_iter()
        .filter(|id| {
            e.get_vectors(&shadow, &DocId::Int64(*id)).unwrap().iter().any(|r| r.text == OLD_TEXT)
        })
        .collect()
}

fn pages(into: &Engine, from: &Engine, id: CollectionId) {
    let mut progress = SnapshotProgress::of_collection(id);
    let mut waited = 0;
    let mut pages_applied = 0;
    while !progress.is_complete() {
        let page = from.snapshot_page(progress.after().cloned(), progress.scope()).unwrap();
        let outcome = kimmy_storage::test_pull::counted(
            &mut pages_applied,
            8,
            into.apply_snapshot_page(from.node_id(), &mut progress, &page).unwrap(),
        );
        assert!(outcome.clock_refused.is_none(), "premise: no clock refusal: {outcome:?}");
        if outcome.purge_pending.is_some() {
            waited += 1;
            assert!(waited < 3, "premise: the purge finishes");
            into.finish_purges_now().unwrap();
        }
    }
}

/// As the API serves it: a search near the old content, hits whose document the collection does not hold left out.
fn served(e: &Engine) -> Vec<(String, String)> {
    let orders = e.get_collection("shop", "orders").unwrap();
    let shadow = shadow_of(e).expect("premise: a shadow");
    vector_search(e, &shadow, &[1.0, 0.0, 0.0, 0.0], &SearchOptions::default(), None)
        .unwrap()
        .iter()
        .filter(|h| e.get(&orders, &h.id).unwrap().is_some())
        .map(|h| (format!("{:?}", h.id), h.text.clone()))
        .collect()
}

struct Floored {
    /// The member under test: its own life of `orders`, made after the drop. It has taken the drop's floor by a page,
    /// and holds no shadow, nothing of the old life and no record under the shadow's id.
    b: Engine,
    /// A member that holds the old shadow and has not heard the drop.
    w: Engine,
    dropped: Stamp,
    /// The dropping member's entries from before the drop.
    before: Vec<OplogEntry>,
    /// One old vector row of `w`'s own origin, for document 3.
    late: Vec<OplogEntry>,
    _dirs: [tempfile::TempDir; 4],
}

fn floored_by_a_page() -> Floored {
    let (a, da) = engine();
    let (b, db) = engine();
    let (c, dc) = engine();
    let (w, dw) = engine();
    let orders = a.create_collection("shop", "orders").unwrap();
    a.configure_vectors("shop", "orders", config()).unwrap();
    w.apply_batch(&entries(&a)).unwrap();
    a.insert(&orders, doc! { "_id": 1i64, "text": "old one" }).unwrap();
    put(&a, 1, [1.0, 0.0, 0.0, 0.0], OLD_TEXT);
    later();
    put(&w, 3, [0.8, 0.2, 0.0, 0.0], OLD_TEXT);
    let late: Vec<OplogEntry> =
        entries(&w).into_iter().filter(|e| e.stamp.node == w.node_id()).collect();
    assert_eq!(late.len(), 1, "premise: one entry of W's own: {late:?}");
    later();
    a.drop_collection("shop", "orders").unwrap();
    a.finish_purges_now().unwrap();
    let (the_drop, before): (Vec<OplogEntry>, Vec<OplogEntry>) = entries(&a)
        .into_iter()
        .partition(|e| e.kind == OpKind::DropCollection && e.collection == orders_id());
    assert_eq!(the_drop.len(), 1, "premise: one entry for the drop");
    let dropped = the_drop[0].stamp;
    assert!(late[0].stamp.hlc < dropped.hlc, "premise: W's row is below the drop");
    later();
    b.create_collection("shop", "orders").unwrap();
    // C takes the drop and the next life by scoped pages: it holds the drop and cannot vouch for it.
    pages(&c, &a, orders_id());
    later();
    a.create_collection("shop", "orders").unwrap();
    pages(&c, &a, orders_id());
    let on_c = c.get_collection("shop", "orders").unwrap();
    c.insert(&on_c, doc! { "_id": 9i64, "text": "from C" }).unwrap();
    pages(&b, &c, orders_id());
    let standing = b.get_collection("shop", "orders").unwrap();
    assert_eq!(
        standing.incarnation_floor,
        Some(dropped.hlc),
        "premise: B took the floor by the page"
    );
    assert!(standing.created > dropped.hlc, "premise: B's life is newer than the drop");
    assert_eq!(b.collection_dropped_at(orders_id()).unwrap(), None, "premise: no drop record");
    assert_eq!(record_under_the_shadow(&b), None, "premise: nothing under the shadow's id");
    assert!(shadow_of(&b).is_none(), "premise: B holds no shadow");
    Floored { b, w, dropped, before, late, _dirs: [da, db, dc, dw] }
}

/// What was found after rows of the dropped life were offered to a new shadow.
struct Offered {
    floor: Option<Hlc>,
    old: Vec<i64>,
    after: Vec<(String, String)>,
    /// What the search served before the rows were offered.
    control: Vec<(String, String)>,
}

/// The standing life turns vectors on (a new shadow) and writes; then `offered` arrives.
fn offered_to_the_new_shadow(on: &Engine, dropped: Stamp, offered: &[OplogEntry]) -> Offered {
    let shadow = shadow_of(on).expect("premise: a new shadow");
    assert!(shadow.created > dropped.hlc, "premise: the new shadow is above the drop");
    let orders = on.get_collection("shop", "orders").unwrap();
    // The standing life uses the ids again. Documents 1 and 3 have no vector yet; document 5 has one.
    on.insert(&orders, doc! { "_id": 1i64, "text": "new one" }).unwrap();
    on.insert(&orders, doc! { "_id": 3i64, "text": "new three" }).unwrap();
    on.insert(&orders, doc! { "_id": 5i64, "text": "new five" }).unwrap();
    put(on, 5, [0.0, 0.0, 1.0, 0.0], "new five");
    assert!(old_rows(on).is_empty(), "premise: no old row yet");
    let control = served(on);
    on.apply_batch(offered).unwrap();
    Offered { floor: shadow.incarnation_floor, old: old_rows(on), after: served(on), control }
}

fn claim_nothing_old_enters(got: Offered, dropped: Stamp) {
    assert_eq!(
        (got.floor, got.old, got.after),
        (Some(dropped.hlc), Vec::new(), got.control),
        "CLAIM: the new shadow's floor is the drop, no row of the dropped life enters it, and the search serves what it \
         served"
    );
}

// SWN-1

fn a_new_shadow_over_a_floor_taken_by_a_page(from_the_third_member: bool) {
    let w = floored_by_a_page();
    w.b.configure_vectors("shop", "orders", config()).unwrap();
    let offered = if from_the_third_member { &w.late } else { &w.before };
    claim_nothing_old_enters(offered_to_the_new_shadow(&w.b, w.dropped, offered), w.dropped);
}

#[test]
fn a_new_shadow_takes_its_parents_floor_against_the_droppers_rows() {
    a_new_shadow_over_a_floor_taken_by_a_page(false);
}

#[test]
fn a_new_shadow_takes_its_parents_floor_against_a_third_members_row() {
    a_new_shadow_over_a_floor_taken_by_a_page(true);
}

// SWN-7

/// An old row first, with no shadow standing, stops the batch as unknown. The scoped pull of the shadow that such a stop
/// plans, from a member that still holds the old one, must not make it again.
#[test]
fn a_pull_for_an_old_vector_row_does_not_make_the_ended_lifes_shadow() {
    let w = floored_by_a_page();
    let b = &w.b;
    let first = b.apply_batch(&w.late).unwrap();
    assert_eq!(first.unknown_collection, 1, "premise: the row alone stops the batch as unknown");
    pages(b, &w.w, shadow_id());
    let made = shadow_of(b).is_some();
    let recorded = record_under_the_shadow(b).map(|stamp| stamp.hlc);
    let again = b.apply_batch(&w.late).unwrap();
    assert_eq!(
        (made, recorded, again.unknown_collection, again.superseded, old_rows(b)),
        (false, Some(w.dropped.hlc), 0, 1, Vec::new()),
        "CLAIM: no shadow is made, the drop is recorded under the shadow's id, and the row is superseded"
    );
}

// The route with no page: a member drops the collection before it has pulled its vector configuration.

struct Unconfigured {
    /// The member that drops.
    x: Engine,
    /// What the other member wrote of its own: the vector configuration, the shadow and one old row.
    of_w: Vec<OplogEntry>,
    dropped: Stamp,
    _dirs: [tempfile::TempDir; 2],
}

/// Two healthy members. W turns vectors on and embeds document 1. Before X has pulled that, a client drops the
/// collection on X.
fn dropped_before_the_configuration_arrived() -> Unconfigured {
    let (x, dx) = engine();
    let (w, dw) = engine();
    let orders = x.create_collection("shop", "orders").unwrap();
    x.insert(&orders, doc! { "_id": 1i64, "text": "old one" }).unwrap();
    w.apply_batch(&entries(&x)).unwrap();
    assert!(w.get_collection("shop", "orders").is_ok(), "premise: W holds orders");
    later();
    w.configure_vectors("shop", "orders", config()).unwrap();
    put(&w, 1, [1.0, 0.0, 0.0, 0.0], OLD_TEXT);
    let of_w: Vec<OplogEntry> =
        entries(&w).into_iter().filter(|e| e.stamp.node == w.node_id()).collect();
    assert!(!of_w.is_empty(), "premise: W has entries of its own");
    later();
    assert!(shadow_of(&x).is_none(), "premise: X has not pulled the vector configuration");
    assert!(x.drop_collection("shop", "orders").unwrap(), "premise: the client's drop on X");
    let dropped = x.collection_dropped_at(orders_id()).unwrap().expect("premise: X's drop record");
    assert!(
        of_w.iter().all(|e| e.stamp.hlc < dropped.hlc),
        "premise: every entry of W's is older than the drop"
    );
    x.finish_purges_now().unwrap();
    Unconfigured { x, of_w, dropped, _dirs: [dx, dw] }
}

// SWN-8

#[test]
fn a_drop_is_recorded_under_the_shadows_id_by_the_member_that_makes_it() {
    let w = dropped_before_the_configuration_arrived();
    let recorded = record_under_the_shadow(&w.x);
    let outcome = w.x.apply_batch(&w.of_w).unwrap();
    assert_eq!(
        (recorded, outcome.unknown_collection, shadow_of(&w.x).is_some()),
        (Some(w.dropped), 0, false),
        "CLAIM: the drop is recorded under the shadow's id, and the dropped life's entries are passed over as history"
    );
}

// SWN-9

/// The old vector row alone, ahead of its shadow's creation: no creation is refused first to leave a record.
#[test]
fn an_old_vector_row_that_comes_first_is_passed_over() {
    let w = dropped_before_the_configuration_arrived();
    let row: Vec<OplogEntry> = w
        .of_w
        .iter()
        .filter(|e| e.collection == shadow_id() && e.kind.is_document())
        .cloned()
        .collect();
    assert_eq!(row.len(), 1, "premise: one old vector row: {row:?}");
    let outcome = w.x.apply_batch(&row).unwrap();
    assert_eq!(
        (outcome.unknown_collection, shadow_of(&w.x).is_some(), old_rows(&w.x)),
        (0, false, Vec::new()),
        "CLAIM: the row is passed over as history, and no shadow is made for it"
    );
}

// SWN-10, a guard: the name is made again with vectors before the old entries arrive.

#[test]
fn a_name_made_again_with_vectors_takes_nothing_of_the_dropped_life() {
    let w = dropped_before_the_configuration_arrived();
    later();
    w.x.create_collection("shop", "orders").unwrap();
    w.x.configure_vectors("shop", "orders", config()).unwrap();
    claim_nothing_old_enters(offered_to_the_new_shadow(&w.x, w.dropped, &w.of_w), w.dropped);
}

// A vector made from the dropped life, written after the drop.

struct Unheard {
    /// The member that dropped the collection and made the name again with vectors.
    x: Engine,
    /// A member that has not heard the drop.
    w: Engine,
    dropped: Stamp,
    _dirs: [tempfile::TempDir; 2],
}

/// Both members hold the collection and its vector shadow. X drops the collection and makes the name again with vectors,
/// its new life holding documents 1, 3 and 5, with a vector for document 5 alone.
fn dropped_where_one_member_has_not_heard() -> Unheard {
    let (x, dx) = engine();
    let (w, dw) = engine();
    let orders = x.create_collection("shop", "orders").unwrap();
    x.insert(&orders, doc! { "_id": 1i64, "text": "old one" }).unwrap();
    x.insert(&orders, doc! { "_id": 3i64, "text": "old three" }).unwrap();
    w.apply_batch(&entries(&x)).unwrap();
    later();
    w.configure_vectors("shop", "orders", config()).unwrap();
    let configured: Vec<OplogEntry> =
        entries(&w).into_iter().filter(|e| e.stamp.node == w.node_id()).collect();
    x.apply_batch(&configured).unwrap();
    assert!(shadow_of(&x).is_some(), "premise: X holds the vector shadow");
    later();
    assert!(x.drop_collection("shop", "orders").unwrap(), "premise: the drop on X");
    x.finish_purges_now().unwrap();
    let dropped = x.collection_dropped_at(orders_id()).unwrap().expect("premise: X's drop record");
    later();
    let orders = x.create_collection("shop", "orders").unwrap();
    x.configure_vectors("shop", "orders", config()).unwrap();
    for (id, text) in [(1i64, "new one"), (3, "new three"), (5, "new five")] {
        x.insert(&orders, doc! { "_id": id, "text": text }).unwrap();
    }
    put(&x, 5, [0.0, 0.0, 1.0, 0.0], "new five");
    later();
    Unheard { x, w, dropped, _dirs: [dx, dw] }
}

/// W writes one chunk for a document, as made from the version `source_hlc`.
fn written_unheard(w: &Engine, id: i64, source_hlc: Hlc, vector: [f32; 4], text: &str) {
    let shadow = shadow_of(w).expect("premise: W holds the shadow");
    let mut record = chunk(id, source_hlc, vector, text);
    record.set = w.new_vector_set();
    w.put_vectors(&shadow, &DocId::Int64(id), &[record]).unwrap();
}

/// W writes the old documents' vectors after the drop, each made from the version it still holds.
fn embeds_the_old_documents(world: &Unheard) {
    let orders = world.w.get_collection("shop", "orders").unwrap();
    for (id, vector) in [(1i64, [1.0, 0.0, 0.0, 0.0]), (3, [0.8, 0.2, 0.0, 0.0])] {
        let made_from = world
            .w
            .document_stamp(&orders, &DocId::Int64(id))
            .unwrap()
            .expect("premise: W still holds the old document")
            .hlc;
        assert!(made_from <= world.dropped.hlc, "premise: made from the dropped life");
        written_unheard(&world.w, id, made_from, vector, OLD_TEXT);
    }
}

/// The entries `w` made under the shadow's id that are rows, each checked to be stamped above the drop.
fn late_rows(world: &Unheard, expected: usize) -> Vec<OplogEntry> {
    let rows: Vec<OplogEntry> = entries(&world.w)
        .into_iter()
        .filter(|e| e.stamp.node == world.w.node_id())
        .filter(|e| e.collection == shadow_id() && e.kind.is_document())
        .collect();
    assert_eq!(rows.len(), expected, "premise: W's rows: {rows:?}");
    assert!(
        rows.iter().all(|e| e.stamp.hlc > world.dropped.hlc),
        "premise: each row is stamped above the drop"
    );
    rows
}

// SWV-1

#[test]
fn a_vector_written_after_the_drop_from_the_dropped_life_is_not_taken() {
    let world = dropped_where_one_member_has_not_heard();
    assert!(old_rows(&world.x).is_empty(), "premise: no old row yet");
    let control = served(&world.x);
    embeds_the_old_documents(&world);
    let rows = late_rows(&world, 2);
    world.x.apply_batch(&rows).unwrap();
    assert_eq!(
        (old_rows(&world.x), served(&world.x)),
        (Vec::new(), control),
        "CLAIM: no vector made from the dropped life is taken, and the search serves what it served"
    );
}

// SWV-2

#[test]
fn a_vector_made_from_the_dropped_life_is_not_taken_from_a_page() {
    let world = dropped_where_one_member_has_not_heard();
    assert!(old_rows(&world.x).is_empty(), "premise: no old row yet");
    let control = served(&world.x);
    embeds_the_old_documents(&world);
    late_rows(&world, 2);
    assert_eq!(old_rows(&world.w), [1, 3], "premise: W's shadow, which the page is of, holds them");
    pages(&world.x, &world.w, shadow_id());
    assert_eq!(
        (old_rows(&world.x), served(&world.x)),
        (Vec::new(), control),
        "CLAIM: no vector made from the dropped life is taken from a page, and the search serves what it served"
    );
}

// SWV-6, the bound's edge

/// A vector made from a version in the drop's own time is history: the tie is the drop's. One made from a version above
/// it is accepted, its document not yet here.
#[test]
fn a_vector_made_in_the_drops_own_time_is_history_and_one_made_above_it_is_taken() {
    let world = dropped_where_one_member_has_not_heard();
    written_unheard(&world.w, 2, world.dropped.hlc, [1.0, 0.0, 0.0, 0.0], "tied");
    written_unheard(&world.w, 7, world.dropped.hlc.successor(), [1.0, 0.0, 0.0, 0.0], "above");
    let rows = late_rows(&world, 2);
    let orders = world.x.get_collection("shop", "orders").unwrap();
    for id in [2i64, 7] {
        assert_eq!(
            world.x.document_stamp(&orders, &DocId::Int64(id)).unwrap(),
            None,
            "premise: X holds no document {id}"
        );
    }
    world.x.apply_batch(&rows).unwrap();
    let shadow = shadow_of(&world.x).expect("premise: X's shadow");
    let held = |id: i64| !world.x.get_vectors(&shadow, &DocId::Int64(id)).unwrap().is_empty();
    assert_eq!(
        (held(2), held(7)),
        (false, true),
        "CLAIM: the vector made in the drop's own time is not taken, and the one made above it is"
    );
}

// SWS-1: the dropped life's own shadow, on a member that made the name again before it heard of the drop.

struct MadeAgainUnheard {
    /// The member that dropped the old life.
    a: Engine,
    /// Its own life of `orders`, made after the drop, with the old `_id` 1 in it. It has not heard of the drop.
    b: Engine,
    drop_entry: Vec<OplogEntry>,
    dropped: Stamp,
    /// What the dropping member logged of the old life.
    before: Vec<OplogEntry>,
    /// One old vector row of a third member's own origin, for document 3.
    late: Vec<OplogEntry>,
    _dirs: [tempfile::TempDir; 3],
}

fn made_again_before_the_drop_was_heard() -> MadeAgainUnheard {
    let (a, da) = engine();
    let (b, db) = engine();
    let (w, dw) = engine();
    let orders = a.create_collection("shop", "orders").unwrap();
    a.configure_vectors("shop", "orders", config()).unwrap();
    w.apply_batch(&entries(&a)).unwrap();
    a.insert(&orders, doc! { "_id": 1i64, "text": "old one" }).unwrap();
    put(&a, 1, [1.0, 0.0, 0.0, 0.0], OLD_TEXT);
    a.insert(&orders, doc! { "_id": 2i64, "text": "old two" }).unwrap();
    put(&a, 2, [0.9, 0.1, 0.0, 0.0], OLD_TEXT);
    put(&w, 3, [0.8, 0.2, 0.0, 0.0], OLD_TEXT);
    let late: Vec<OplogEntry> =
        entries(&w).into_iter().filter(|e| e.stamp.node == w.node_id()).collect();
    assert_eq!(late.len(), 1, "premise: one entry of the third member's own: {late:?}");
    later();
    a.drop_collection("shop", "orders").unwrap();
    a.finish_purges_now().unwrap();
    assert!(shadow_of(&a).is_none(), "premise: the dropper holds no shadow");
    later();
    let on_b = b.create_collection("shop", "orders").unwrap();
    b.insert(&on_b, doc! { "_id": 1i64, "text": "new one" }).unwrap();
    let (drop_entry, before): (Vec<OplogEntry>, Vec<OplogEntry>) = entries(&a)
        .into_iter()
        .partition(|e| e.kind == OpKind::DropCollection && e.collection == orders_id());
    assert_eq!(drop_entry.len(), 1, "premise: one entry for the drop");
    let dropped = drop_entry[0].stamp;
    assert!(late[0].stamp.hlc < dropped.hlc, "premise: the third member's row is below the drop");
    MadeAgainUnheard { a, b, drop_entry, dropped, before, late, _dirs: [da, db, dw] }
}

/// The dropped life's history arrives on B and makes its shadow, which began at or before the drop.
fn takes_the_old_life(world: &MadeAgainUnheard) {
    world.b.apply_batch(&world.before).unwrap();
    let standing = world.b.get_collection("shop", "orders").unwrap();
    assert!(standing.created > world.dropped.hlc, "premise: B's life is newer than the drop");
    let shadow = shadow_of(&world.b).expect("premise: B made the old life's shadow");
    assert!(shadow.created <= world.dropped.hlc, "premise: made at or below the drop");
    assert_eq!(old_rows(&world.b), [1, 2], "premise: the old rows are held");
}

/// Vectors on, a vector for document 5, and what a search then serves.
fn with_vectors_on(e: &Engine) -> Vec<(String, String)> {
    e.configure_vectors("shop", "orders", config()).unwrap();
    let orders = e.get_collection("shop", "orders").unwrap();
    e.insert(&orders, doc! { "_id": 5i64, "text": "new five" }).unwrap();
    put(e, 5, [0.0, 0.0, 1.0, 0.0], "new five");
    served(e)
}

#[test]
fn the_dropped_lifes_shadow_does_not_outlive_the_drop_on_a_life_made_again() {
    let world = made_again_before_the_drop_was_heard();
    takes_the_old_life(&world);
    world.b.apply_batch(&world.drop_entry).unwrap();
    let after_the_drop = old_rows(&world.b);
    assert!(
        world.b.version_vector().unwrap().get(world.late[0].stamp.origin())
            < world.late[0].stamp.hlc,
        "premise: B does not cover the late row"
    );
    // The row's own outcome: once the old shadow is gone, there is nowhere to look for a row that was taken.
    let outcome = world.b.apply_batch(&world.late).unwrap();
    let late_row = (outcome.unknown_collection, outcome.superseded);
    // The old life's vector collection, left with nothing and its parent with no vectors, is buried with the drop, and
    // vectors are not turned on over a collection still being removed: the purge runs first, as a node's does.
    world.b.finish_purges_now().unwrap();
    let after = with_vectors_on(&world.b);

    // The control: a member that never took the old life, made the same way.
    let (m, _dm) = engine();
    let on_m = m.create_collection("shop", "orders").unwrap();
    m.insert(&on_m, doc! { "_id": 1i64, "text": "new one" }).unwrap();
    let control = with_vectors_on(&m);

    assert_eq!(
        (after_the_drop, late_row, after),
        (Vec::new(), (0, 1), control),
        "CLAIM: no old row is held after the drop, a late one is superseded, and the search serves what a member without \
         the old life serves"
    );
}

/// The leg where the newer life turns vectors on before the drop arrives, and so reuses the old shadow: the drop takes
/// the old life's rows from it and leaves the newer life's.
#[test]
fn the_drop_takes_the_old_rows_from_a_shadow_the_newer_life_reuses_and_leaves_its_own() {
    let world = made_again_before_the_drop_was_heard();
    // The old life first, so that the shadow is made with the old life's stamps; then B's own configuration.
    takes_the_old_life(&world);
    later();
    // The same width, so that the shadow is reused, and another field list, so that this is a configuration of B's own
    // and not the one it already holds.
    let mut own_config = config();
    own_config.fields = vec!["text".into(), "title".into()];
    world.b.configure_vectors("shop", "orders", own_config).unwrap();
    assert!(
        entries(&world.b).iter().any(|e| e.kind == OpKind::ConfigureVectors
            && e.stamp.node == world.b.node_id()
            && e.stamp.hlc > world.dropped.hlc),
        "premise: B logged a configuration of its own, newer than the drop"
    );
    let shadow = shadow_of(&world.b).expect("premise: the shadow stands");
    assert!(shadow.created <= world.dropped.hlc, "premise: the old shadow is reused");
    let orders = world.b.get_collection("shop", "orders").unwrap();
    world.b.insert(&orders, doc! { "_id": 5i64, "text": "new five" }).unwrap();
    put(&world.b, 1, [0.0, 1.0, 0.0, 0.0], "new one");
    put(&world.b, 5, [0.0, 0.0, 1.0, 0.0], "new five");
    assert_eq!(old_rows(&world.b), [2], "premise: B's vector for document 1 replaced the old one");

    world.b.apply_batch(&world.drop_entry).unwrap();
    let shadow = shadow_of(&world.b);
    let text_of = |id: i64| -> Vec<String> {
        shadow.as_ref().map_or_else(Vec::new, |shadow| {
            let held = world.b.get_vectors(shadow, &DocId::Int64(id)).unwrap();
            held.into_iter().map(|r| r.text).collect()
        })
    };
    assert_eq!(
        (old_rows(&world.b), text_of(1), text_of(5)),
        (Vec::new(), vec!["new one".to_string()], vec!["new five".to_string()]),
        "CLAIM: the old life's row goes and the newer life's vectors stay"
    );
}

// SWS-5, a drop of a vector collection on a whole page.

/// A whole page of `from`'s applied to `into`, with the vector collection's drop listed ahead of its collection's
/// where the page lists both.
fn takes_a_whole_page_with_the_shadows_drop_first(into: &Engine, from: &Engine) {
    let mut progress = SnapshotProgress::whole_database();
    let mut waited = 0;
    let mut pages_applied = 0;
    while !progress.is_complete() {
        let mut page = from.snapshot_page(progress.after().cloned(), progress.scope()).unwrap();
        if !page.dropped_collections.iter().any(|(id, _)| *id == shadow_id())
            && let Some(shadow_drop) = from.collection_dropped_at(shadow_id()).unwrap()
        {
            page.dropped_collections.insert(0, (shadow_id(), shadow_drop));
        }
        page.dropped_collections.sort_by_key(|(id, _)| *id != shadow_id());
        assert_eq!(
            page.dropped_collections.first().map(|(id, _)| *id),
            Some(shadow_id()),
            "premise: the vector collection's drop comes first"
        );
        let outcome = kimmy_storage::test_pull::counted(
            &mut pages_applied,
            8,
            into.apply_snapshot_page(from.node_id(), &mut progress, &page).unwrap(),
        );
        if outcome.purge_pending.is_some() {
            waited += 1;
            assert!(waited < 3, "premise: the purge finishes");
            into.finish_purges_now().unwrap();
        }
    }
}

/// The vector collection's drop is met first, on a member whose newer life reuses it. The collection decides: its
/// drop ends the old life, so the old rows go and the newer life's vectors stay.
#[test]
fn a_pages_drop_of_a_vector_collection_listed_first_leaves_the_newer_lifes_vectors() {
    let world = made_again_before_the_drop_was_heard();
    takes_the_old_life(&world);
    later();
    let mut own_config = config();
    own_config.fields = vec!["text".into(), "title".into()];
    world.b.configure_vectors("shop", "orders", own_config).unwrap();
    let orders = world.b.get_collection("shop", "orders").unwrap();
    world.b.insert(&orders, doc! { "_id": 5i64, "text": "new five" }).unwrap();
    put(&world.b, 1, [0.0, 1.0, 0.0, 0.0], "new one");
    put(&world.b, 5, [0.0, 0.0, 1.0, 0.0], "new five");
    assert_eq!(old_rows(&world.b), [2], "premise: one old row is held beside the new ones");

    takes_a_whole_page_with_the_shadows_drop_first(&world.b, &world.a);
    let shadow = shadow_of(&world.b);
    let text_of = |id: i64| -> Vec<String> {
        shadow.as_ref().map_or_else(Vec::new, |shadow| {
            let held = world.b.get_vectors(shadow, &DocId::Int64(id)).unwrap();
            held.into_iter().map(|r| r.text).collect()
        })
    };
    assert_eq!(
        (old_rows(&world.b), text_of(1), text_of(5)),
        (Vec::new(), vec!["new one".to_string()], vec!["new five".to_string()]),
        "CLAIM: the old life's row goes and the newer life's vectors stay"
    );
}

/// A client turned vectors off and dropped them, within the collection's life: the page's drop of the vector
/// collection is met while this member's collection still has its configuration, and removes it all the same.
#[test]
fn a_pages_drop_of_the_vector_collection_alone_removes_it_though_the_collection_is_configured() {
    let (a, _da) = engine();
    let (b, _db) = engine();
    a.create_collection("shop", "orders").unwrap();
    a.configure_vectors("shop", "orders", config()).unwrap();
    b.apply_batch(&entries(&a)).unwrap();
    later();
    assert!(a.disable_vectors("shop", "orders", true).unwrap(), "premise: off, and dropped");
    a.finish_purges_now().unwrap();
    assert!(
        b.get_collection("shop", "orders").unwrap().vector.is_some(),
        "premise: B's collection is configured as the page arrives"
    );
    assert!(shadow_of(&b).is_some(), "premise: B holds the vector collection");

    takes_a_whole_page_with_the_shadows_drop_first(&b, &a);
    assert!(shadow_of(&b).is_none(), "CLAIM: the vector collection is gone");
}

// SWN-2, the routes that bring a shadow from another member.

/// On the member that took the drop's floor by a page, the standing life's shadow arrives from another member by one
/// entry of that member's vector configuration, of the kind asked. The new shadow's floor.
fn floor_of_a_shadow_brought_by(kind: OpKind) -> (Option<Hlc>, Hlc) {
    let w = floored_by_a_page();
    let (other, _dir) = engine();
    later();
    other.create_collection("shop", "orders").unwrap();
    other.configure_vectors("shop", "orders", config()).unwrap();
    let brought: Vec<OplogEntry> = entries(&other)
        .into_iter()
        .filter(|e| e.kind == kind)
        .filter(|e| kind != OpKind::CreateCollection || e.collection == shadow_id())
        .collect();
    assert_eq!(brought.len(), 1, "premise: one entry of that kind: {brought:?}");
    assert!(brought[0].stamp.hlc > w.dropped.hlc, "premise: stamped above the drop");
    let outcome = w.b.apply_batch(&brought).unwrap();
    assert_eq!(outcome.unknown_collection, 0, "premise: the entry goes through");
    let shadow = shadow_of(&w.b).expect("premise: the entry made the shadow");
    (shadow.incarnation_floor, w.dropped.hlc)
}

#[test]
fn a_shadow_made_by_a_vector_configuration_from_elsewhere_takes_the_parents_floor() {
    let (floor, dropped) = floor_of_a_shadow_brought_by(OpKind::ConfigureVectors);
    assert_eq!(floor, Some(dropped), "CLAIM: the shadow's floor is its parent's");
}

#[test]
fn a_shadow_made_by_its_creation_entry_from_elsewhere_takes_the_parents_floor() {
    let (floor, dropped) = floor_of_a_shadow_brought_by(OpKind::CreateCollection);
    assert_eq!(floor, Some(dropped), "CLAIM: the shadow's floor is its parent's");
}

// SWN-6, the first guard

#[test]
fn a_shadow_of_a_parent_that_no_drop_bounds_has_no_floor() {
    let (e, _dir) = engine();
    e.create_collection("shop", "orders").unwrap();
    e.configure_vectors("shop", "orders", config()).unwrap();
    assert_eq!(e.collection_dropped_at(orders_id()).unwrap(), None, "premise: no drop record");
    let shadow = shadow_of(&e).expect("premise: a shadow");
    assert_eq!(shadow.incarnation_floor, None, "CLAIM: no floor");
}

// SWN-13: the drop of an earlier life, arriving by its entry where a newer life stands.

#[test]
fn a_drop_of_an_earlier_life_is_recorded_under_the_shadows_id_too() {
    let (a, _da) = engine();
    let (m, _dm) = engine();
    a.create_collection("shop", "orders").unwrap();
    later();
    assert!(a.drop_collection("shop", "orders").unwrap(), "premise: the drop");
    let dropped = a.collection_dropped_at(orders_id()).unwrap().expect("premise: its record");
    let drop_entry: Vec<OplogEntry> = entries(&a)
        .into_iter()
        .filter(|e| e.kind == OpKind::DropCollection && e.collection == orders_id())
        .collect();
    assert_eq!(drop_entry.len(), 1, "premise: one entry for the drop");
    later();
    let standing = m.create_collection("shop", "orders").unwrap();
    assert!(standing.created > dropped.hlc, "premise: M's life is newer than the drop");
    assert!(shadow_of(&m).is_none(), "premise: M holds no shadow");
    m.apply_batch(&drop_entry).unwrap();
    assert!(m.get_collection("shop", "orders").is_ok(), "premise: M's life stands");
    assert_eq!(
        (m.collection_dropped_at(orders_id()).unwrap(), record_under_the_shadow(&m)),
        (Some(dropped), Some(dropped)),
        "CLAIM: the drop is recorded under the collection's id and under its shadow's"
    );
}

// SWS-4, the old life's shadow arriving by an entry. Its page leg is SWN-7.

/// On the member that took the drop's floor by a page, the old life's shadow arrives by one entry of the kind asked, and
/// the old vector row follows it. No drop record is held there, so the record that the refusal leaves is built from the
/// floor.
fn the_old_shadow_arrives_by(kind: OpKind) {
    let w = floored_by_a_page();
    let arrived: Vec<OplogEntry> = w
        .before
        .iter()
        .filter(|e| e.kind == kind)
        .filter(|e| kind != OpKind::CreateCollection || e.collection == shadow_id())
        .cloned()
        .collect();
    assert_eq!(arrived.len(), 1, "premise: one entry of that kind: {arrived:?}");
    assert!(arrived[0].stamp.hlc < w.dropped.hlc, "premise: of the dropped life");
    let rows: Vec<OplogEntry> = w
        .before
        .iter()
        .filter(|e| e.collection == shadow_id() && e.kind.is_document())
        .cloned()
        .collect();
    assert_eq!(rows.len(), 1, "premise: one old vector row: {rows:?}");
    let first = w.b.apply_batch(&arrived).unwrap();
    let made = shadow_of(&w.b).is_some();
    let recorded = record_under_the_shadow(&w.b);
    let then = w.b.apply_batch(&rows).unwrap();
    let built = Stamp::new(w.dropped.hlc, NodeId::from_bytes([0; 16]), Epoch::ZERO);
    assert_eq!(
        (
            made,
            recorded,
            first.unknown_collection,
            then.unknown_collection,
            then.superseded,
            old_rows(&w.b),
        ),
        (false, Some(built), 0, 0, 1, Vec::new()),
        "CLAIM: no shadow is made, a record built from the floor stands under the shadow's id, and the old row that \
         follows is history"
    );
}

#[test]
fn the_ended_lifes_shadow_creation_leaves_a_record_and_what_follows_is_history() {
    the_old_shadow_arrives_by(OpKind::CreateCollection);
}

#[test]
fn the_ended_lifes_vector_configuration_leaves_a_record_and_what_follows_is_history() {
    the_old_shadow_arrives_by(OpKind::ConfigureVectors);
}

// SWS-6 and SWN-6, guards: healthy shadows pass the new tests, and a start's reconcile leaves them as they are.

/// The shadow's catalogue row and the rows it holds for documents 1 and 5.
fn shadow_state(e: &Engine) -> (CollectionMeta, String) {
    let shadow = shadow_of(e).expect("premise: a shadow");
    let held: Vec<Vec<VectorRecord>> =
        [1i64, 5].iter().map(|id| e.get_vectors(&shadow, &DocId::Int64(*id)).unwrap()).collect();
    let held = format!("{held:?}");
    (shadow, held)
}

/// The shadow's state before and after a start's reconcile.
fn across_a_start(e: Engine, dir: &tempfile::TempDir) -> [(CollectionMeta, String); 2] {
    let before = shadow_state(&e);
    drop(e);
    let e = Engine::open(&dir.path().join("kimmy.redb")).unwrap();
    e.reconcile_late_drops().unwrap();
    [before, shadow_state(&e)]
}

#[test]
fn healthy_shadows_are_left_as_they_are_by_a_start() {
    let (local, local_dir) = engine();
    let orders = local.create_collection("shop", "orders").unwrap();
    local.configure_vectors("shop", "orders", config()).unwrap();
    local.insert(&orders, doc! { "_id": 1i64, "text": "new one" }).unwrap();
    put(&local, 1, [0.0, 1.0, 0.0, 0.0], "new one");
    let (by_entry, by_entry_dir) = engine();
    by_entry.apply_batch(&entries(&local)).unwrap();
    let (by_page, by_page_dir) = engine();
    pages(&by_page, &local, orders_id());
    pages(&by_page, &local, shadow_id());
    for (name, e) in [("by entry", &by_entry), ("by a page", &by_page)] {
        assert!(!shadow_state(e).1.starts_with("[[]"), "premise: {name} holds the row");
    }

    // Under a floored parent, made by this build, with a row of another member's above the floor.
    let Floored { b, dropped, _dirs: floored_dirs, .. } = floored_by_a_page();
    b.configure_vectors("shop", "orders", config()).unwrap();
    let (other, _other_dir) = engine();
    let of_b: Vec<OplogEntry> =
        entries(&b).into_iter().filter(|e| e.stamp.node == b.node_id()).collect();
    other.apply_batch(&of_b).unwrap();
    let on_other = other.get_collection("shop", "orders").unwrap();
    later();
    other.insert(&on_other, doc! { "_id": 5i64, "text": "new five" }).unwrap();
    put(&other, 5, [0.0, 0.0, 1.0, 0.0], "new five");
    let above: Vec<OplogEntry> =
        entries(&other).into_iter().filter(|e| e.stamp.node == other.node_id()).collect();
    assert!(above.iter().all(|e| e.stamp.hlc > dropped.hlc), "premise: above the floor");
    b.apply_batch(&above).unwrap();
    let held = !b
        .get_vectors(&shadow_of(&b).expect("premise: a shadow"), &DocId::Int64(5))
        .unwrap()
        .is_empty();

    let states = [
        across_a_start(local, &local_dir),
        across_a_start(by_entry, &by_entry_dir),
        across_a_start(by_page, &by_page_dir),
        across_a_start(b, &floored_dirs[1]),
    ];
    let (before, after): (Vec<_>, Vec<_>) =
        states.into_iter().map(|[before, after]| (before, after)).unzip();
    assert_eq!(
        (held, after),
        (true, before),
        "CLAIM: a row above the floor is applied, and a start leaves each shadow's catalogue row and its rows as they \
         were"
    );
}

// SWV-1, the database leg.

/// A planted state. X made its life of the name before it heard of the database's drop, and now holds that drop with no
/// record under the collection's id and no floor that includes it: what stands between the commit that records a
/// database's drop and the one that spares the collection. A row made from the life the drop ended must be refused by
/// the database's drop itself.
#[test]
fn a_vector_made_from_a_life_that_a_database_drop_ended_is_not_taken() {
    let (x, _dx) = engine();
    let (w, _dw) = engine();
    let (d, _dd) = engine();
    let on_w = w.create_collection("shop", "orders").unwrap();
    w.insert(&on_w, doc! { "_id": 1i64, "text": "old one" }).unwrap();
    w.configure_vectors("shop", "orders", config()).unwrap();
    let made_from = w
        .document_stamp(&on_w, &DocId::Int64(1))
        .unwrap()
        .expect("premise: W holds the old document")
        .hlc;
    later();
    d.create_collection("shop", "other").unwrap();
    assert!(d.drop_database("shop").unwrap(), "premise: the database drop");
    let dropped = d.database_dropped_at("shop").unwrap().expect("premise: its record");
    assert!(made_from <= dropped.hlc, "premise: made from the life the drop ended");
    later();
    let on_x = x.create_collection("shop", "orders").unwrap();
    x.configure_vectors("shop", "orders", config()).unwrap();
    for (id, text) in [(1i64, "new one"), (5, "new five")] {
        x.insert(&on_x, doc! { "_id": id, "text": text }).unwrap();
    }
    put(&x, 5, [0.0, 0.0, 1.0, 0.0], "new five");
    x.record_database_tombstone_for_test(kimmy_core::database_drop_id("shop"), dropped).unwrap();
    let standing = x.get_collection("shop", "orders").unwrap();
    assert_eq!(
        (
            x.database_dropped_at("shop").unwrap(),
            x.collection_dropped_at(orders_id()).unwrap(),
            standing.incarnation_floor,
        ),
        (Some(dropped), None, None),
        "premise: the database's drop is held, with no record of the collection and no floor"
    );
    assert!(standing.created > dropped.hlc, "premise: X's life is newer than the drop");
    let control = served(&x);
    later();
    written_unheard(&w, 1, made_from, [1.0, 0.0, 0.0, 0.0], OLD_TEXT);
    let rows = shadow_rows_of(&w);
    assert_eq!(rows.len(), 1, "premise: W's row: {rows:?}");
    assert!(rows[0].stamp.hlc > dropped.hlc, "premise: stamped above the drop");
    x.apply_batch(&rows).unwrap();
    assert_eq!(
        (old_rows(&x), served(&x)),
        (Vec::new(), control),
        "CLAIM: no vector made from the life the database's drop ended is taken"
    );
}

/// The vector rows a member wrote itself.
fn shadow_rows_of(e: &Engine) -> Vec<OplogEntry> {
    entries(e)
        .into_iter()
        .filter(|entry| entry.stamp.node == e.node_id())
        .filter(|entry| entry.collection == shadow_id() && entry.kind.is_document())
        .collect()
}

/// Apply a whole history, which may end a window to wait for the purge of a life it dropped.
fn taken_whole(e: &Engine, history: &[OplogEntry]) {
    for _ in 0..4 {
        if e.apply_batch(history).unwrap().purge_pending == 0 {
            e.finish_purges_now().unwrap();
            return;
        }
        e.finish_purges_now().unwrap();
    }
    panic!("premise: the history goes through");
}

// SWV-3, a guard: the shadow's own drop is not the bound.

#[test]
fn a_shadows_own_drop_does_not_refuse_a_vector_of_a_live_document() {
    let (x, _dx) = engine();
    let (y, _dy) = engine();
    x.create_collection("shop", "orders").unwrap();
    later();
    assert!(x.drop_collection("shop", "orders").unwrap(), "premise: a first life, dropped");
    x.finish_purges_now().unwrap();
    let bound = x.collection_dropped_at(orders_id()).unwrap().expect("premise: its record");
    later();
    let orders = x.create_collection("shop", "orders").unwrap();
    x.insert(&orders, doc! { "_id": 1i64, "text": "new one" }).unwrap();
    let made_from =
        x.document_stamp(&orders, &DocId::Int64(1)).unwrap().expect("premise: the document").hlc;
    x.configure_vectors("shop", "orders", config()).unwrap();
    put(&x, 1, [0.0, 1.0, 0.0, 0.0], "new one");
    later();
    assert!(x.disable_vectors("shop", "orders", true).unwrap(), "premise: vectors off");
    x.finish_purges_now().unwrap();
    later();
    x.configure_vectors("shop", "orders", config()).unwrap();
    let floor = shadow_of(&x)
        .expect("premise: a new shadow")
        .incarnation_floor
        .expect("premise: it has a floor");
    assert!(floor > bound.hlc, "premise: above the parent's bound");
    assert!(made_from < floor, "premise: the live document was last written below it");
    taken_whole(&y, &entries(&x));
    assert!(shadow_of(&y).is_some(), "premise: the second member holds the new shadow");
    later();
    let text_of = |e: &Engine| -> Vec<String> {
        let Some(shadow) = shadow_of(e) else { return Vec::new() };
        e.get_vectors(&shadow, &DocId::Int64(1)).unwrap().into_iter().map(|r| r.text).collect()
    };
    assert_eq!(text_of(&x), Vec::<String>::new(), "premise: the new shadow holds nothing yet");
    written_unheard(&x, 1, made_from, [1.0, 0.0, 0.0, 0.0], "new one");
    assert_eq!(text_of(&x), ["new one"], "CLAIM: the member that writes the vector stores it");
    let row: Vec<OplogEntry> =
        shadow_rows_of(&x).into_iter().filter(|e| e.stamp.hlc > floor).collect();
    assert_eq!(row.len(), 1, "premise: one row written to the new shadow: {row:?}");
    y.apply_batch(&row).unwrap();
    assert_eq!(
        (text_of(&x), text_of(&y), served(&x), served(&y)),
        (
            vec!["new one".to_string()],
            vec!["new one".to_string()],
            vec![("Int64(1)".to_string(), "new one".to_string())],
            vec![("Int64(1)".to_string(), "new one".to_string())],
        ),
        "CLAIM: the vector is taken and served, on the member that wrote it and on a second one"
    );
}

// SWV-5: the local write.

#[test]
fn a_local_write_of_a_vector_made_from_the_dropped_life_is_not_stored() {
    let world = dropped_where_one_member_has_not_heard();
    let shadow = shadow_of(&world.x).expect("premise: X's shadow");
    assert!(old_rows(&world.x).is_empty(), "premise: no old row yet");
    let record = chunk(1, world.dropped.hlc, [1.0, 0.0, 0.0, 0.0], OLD_TEXT);
    let written = world.x.put_vectors(&shadow, &DocId::Int64(1), &[record]);
    assert_eq!(
        (written.is_ok(), old_rows(&world.x)),
        (true, Vec::new()),
        "CLAIM: the write is no error, and the vector is not stored"
    );
}

// SWG: a vector row for a shadow that does not stand, under a drop recorded for it.

struct GoneShadow {
    /// Took the drop by its entry: the drop is recorded under the shadow's id, and no shadow stands.
    m: Engine,
    /// The member that dropped.
    x: Engine,
    /// A member that holds the old life and has not heard the drop.
    w: Engine,
    dropped: Stamp,
    drop_entry: Vec<OplogEntry>,
    /// W's own vector row from before the drop, which M never had.
    early: Vec<OplogEntry>,
    _dirs: [tempfile::TempDir; 3],
}

fn dropped_by_its_entry() -> GoneShadow {
    let (x, dx) = engine();
    let (m, dm) = engine();
    let (w, dw) = engine();
    let orders = x.create_collection("shop", "orders").unwrap();
    for id in [1i64, 3] {
        x.insert(&orders, doc! { "_id": id, "text": "old" }).unwrap();
    }
    x.configure_vectors("shop", "orders", config()).unwrap();
    // Made from the version of document 1 itself, so that a later vector made from it is not below this one.
    let made = made_from_on(&x, 1);
    let first = chunk(1, made, [1.0, 0.0, 0.0, 0.0], OLD_TEXT);
    x.put_vectors(&shadow_of(&x).expect("premise: a shadow"), &DocId::Int64(1), &[first]).unwrap();
    w.apply_batch(&entries(&x)).unwrap();
    m.apply_batch(&entries(&x)).unwrap();
    later();
    written_unheard(&w, 3, made_from_on(&w, 3), [0.8, 0.2, 0.0, 0.0], OLD_TEXT);
    let early = shadow_rows_of(&w);
    assert_eq!(early.len(), 1, "premise: W's early row: {early:?}");
    later();
    assert!(x.drop_collection("shop", "orders").unwrap(), "premise: the drop on X");
    x.finish_purges_now().unwrap();
    let drop_entry: Vec<OplogEntry> = entries(&x)
        .into_iter()
        .filter(|e| e.kind == OpKind::DropCollection && e.collection == orders_id())
        .collect();
    assert_eq!(drop_entry.len(), 1, "premise: one entry for the drop");
    let dropped = drop_entry[0].stamp;
    assert!(early[0].stamp.hlc < dropped.hlc, "premise: the early row is below the drop");
    later();
    m.apply_batch(&drop_entry).unwrap();
    m.finish_purges_now().unwrap();
    assert!(m.get_collection("shop", "orders").is_err(), "premise: M holds no orders");
    assert!(shadow_of(&m).is_none(), "premise: M holds no shadow");
    assert_eq!(
        record_under_the_shadow(&m),
        Some(dropped),
        "premise: the drop is recorded under the shadow's id"
    );
    GoneShadow { m, x, w, dropped, drop_entry, early, _dirs: [dx, dm, dw] }
}

/// The version of the document that a member holds.
fn made_from_on(e: &Engine, id: i64) -> Hlc {
    let orders = e.get_collection("shop", "orders").unwrap();
    e.document_stamp(&orders, &DocId::Int64(id)).unwrap().expect("premise: the document").hlc
}

/// Whether the member's witnessed position is still below the entry.
fn not_witnessed(e: &Engine, entry: &OplogEntry) -> bool {
    e.witnessed_vector().unwrap().get(entry.stamp.origin()) < entry.stamp.hlc
}

fn vectors_of(e: &Engine, id: i64) -> Vec<String> {
    let Some(shadow) = shadow_of(e) else { return Vec::new() };
    e.get_vectors(&shadow, &DocId::Int64(id)).unwrap().into_iter().map(|r| r.text).collect()
}

/// A later life of the name, made by `maker`, with vectors and a vector for document 5; `on` takes the parent's
/// creation, then that row ahead of the shadow's creation, then all of it. What was found at each step.
fn the_row_ahead_of_its_shadow(maker: &Engine, on: &Engine, dropped: Stamp) {
    later();
    let orders = maker.create_collection("shop", "orders").unwrap();
    maker.configure_vectors("shop", "orders", config()).unwrap();
    maker.insert(&orders, doc! { "_id": 5i64, "text": "new five" }).unwrap();
    put(maker, 5, [0.0, 0.0, 1.0, 0.0], "new five");
    let of_the_life: Vec<OplogEntry> = entries(maker)
        .into_iter()
        .filter(|e| e.stamp.node == maker.node_id() && e.stamp.hlc > dropped.hlc)
        .filter(|e| e.collection == orders_id() || e.collection == shadow_id())
        .filter(|e| e.kind != OpKind::DropCollection)
        .collect();
    let creation: Vec<OplogEntry> = of_the_life
        .iter()
        .filter(|e| e.collection == orders_id() && e.kind == OpKind::CreateCollection)
        .cloned()
        .collect();
    assert_eq!(creation.len(), 1, "premise: the parent's creation: {creation:?}");
    let row: Vec<OplogEntry> = of_the_life
        .iter()
        .filter(|e| e.collection == shadow_id() && e.kind.is_document())
        .cloned()
        .collect();
    assert_eq!(row.len(), 1, "premise: one row of the later life: {row:?}");
    assert!(made_from_on(maker, 5) > dropped.hlc, "premise: made from the later life");
    on.apply_batch(&creation).unwrap();
    assert!(on.get_collection("shop", "orders").is_ok(), "premise: the parent stands");
    assert!(shadow_of(on).is_none(), "premise: no shadow yet");
    let first = on.apply_batch(&row).unwrap();
    let left = (first.unknown_collection, first.superseded, not_witnessed(on, &row[0]));
    on.apply_batch(&of_the_life).unwrap();
    assert_eq!(
        (left, vectors_of(on, 5), served(on)),
        (
            (0, 0, false),
            vec!["new five".to_string()],
            vec![("Int64(5)".to_string(), "new five".to_string())],
        ),
        "CLAIM: where the parent stands, the row ahead of its shadow remakes the shadow and is applied without stopping"
    );
}

#[test]
fn a_later_lifes_vector_row_ahead_of_its_shadow_is_left_and_then_applied() {
    let world = dropped_by_its_entry();
    the_row_ahead_of_its_shadow(&world.x, &world.m, world.dropped);
}

/// The same where the record is the dropping member's own, which holds it though it never held the shadow.
#[test]
fn the_dropping_member_leaves_a_later_lifes_vector_row_ahead_of_its_shadow() {
    let u = dropped_before_the_configuration_arrived();
    assert_eq!(
        record_under_the_shadow(&u.x),
        Some(u.dropped),
        "CLAIM: the dropping member records the drop under the shadow's id"
    );
    let (maker, _dir) = engine();
    maker.apply_batch(&entries(&u.x)).unwrap();
    maker.finish_purges_now().unwrap();
    the_row_ahead_of_its_shadow(&maker, &u.x, u.dropped);
}

// SWG-2: the stop ends where no life of the id is left.

#[test]
fn a_row_left_for_a_shadow_that_never_comes_is_history_after_a_page_from_a_member_without_it() {
    let world = dropped_by_its_entry();
    let made_from = made_from_on(&world.w, 1);
    assert!(made_from <= world.dropped.hlc, "premise: made from the dropped life");
    written_unheard(&world.w, 1, made_from, [1.0, 0.0, 0.0, 0.0], OLD_TEXT);
    let late: Vec<OplogEntry> =
        shadow_rows_of(&world.w).into_iter().filter(|e| e.stamp.hlc > world.dropped.hlc).collect();
    assert_eq!(late.len(), 1, "premise: W's late row: {late:?}");
    let first = world.m.apply_batch(&late).unwrap();
    let left = (first.unknown_collection, not_witnessed(&world.m, &late[0]));
    // W hears the drop: it then holds no life of the id, and its position names its own row.
    world.w.apply_batch(&world.drop_entry).unwrap();
    world.w.finish_purges_now().unwrap();
    assert!(shadow_of(&world.w).is_none(), "premise: W holds no shadow");
    assert!(!not_witnessed(&world.w, &late[0]), "premise: W's position names the row");
    pages(&world.m, &world.w, shadow_id());
    assert!(shadow_of(&world.m).is_none(), "premise: the page brought no shadow");
    let again = world.m.apply_batch(&late).unwrap();
    assert_eq!(
        (left, (again.unknown_collection, not_witnessed(&world.m, &late[0]), old_rows(&world.m)),),
        ((1, true), (0, false, Vec::new())),
        "CLAIM: the row is left, and after the page it is history and the window goes on"
    );
}

/// The same stop where the member holds no record at all under the shadow's id. The page's sender holds none either, its
/// retention having removed it, so the page carries no drop. A drop record is kept while the log holds an entry of its
/// collection (ADR-275), and retention keeps the log's newest entry: the sender writes into another collection last,
/// and one pass takes every older entry, and then the records.
#[test]
fn a_row_left_with_no_record_is_history_after_a_page_from_a_member_without_the_shadow() {
    let world = dropped_by_its_entry();
    let (n, _dir) = engine();
    let made_from = made_from_on(&world.w, 1);
    written_unheard(&world.w, 1, made_from, [1.0, 0.0, 0.0, 0.0], OLD_TEXT);
    let late: Vec<OplogEntry> =
        shadow_rows_of(&world.w).into_iter().filter(|e| e.stamp.hlc > world.dropped.hlc).collect();
    assert_eq!(late.len(), 1, "premise: W's late row: {late:?}");
    let first = n.apply_batch(&late).unwrap();
    let left = (first.unknown_collection, not_witnessed(&n, &late[0]));
    world.w.apply_batch(&world.drop_entry).unwrap();
    world.w.finish_purges_now().unwrap();
    later();
    let elsewhere = world.w.create_collection("shop", "elsewhere").unwrap();
    world.w.insert(&elsewhere, doc! { "_id": 1 }).unwrap();
    // Every entry but the newest, and every drop record, past its age.
    let an_hour_on = kimmy_storage::physical_now_ms() + 3_600_000;
    world.w.collect_garbage_at(an_hour_on, RetentionPolicy::new(1, 1)).unwrap();
    let held = world.w.read_oplog_from(Hlc::ZERO, 10_000, WalkScope::Background).unwrap();
    assert!(
        held.iter().all(|e| e.collection != shadow_id() && e.collection != orders_id()),
        "premise: W's log holds no entry of the shadow or of its parent: {held:?}"
    );
    assert_eq!(record_under_the_shadow(&world.w), None, "premise: W's record is gone");
    assert!(shadow_of(&world.w).is_none(), "premise: W holds no shadow");
    assert!(!not_witnessed(&world.w, &late[0]), "premise: W's position names the row");
    pages(&n, &world.w, shadow_id());
    assert_eq!(
        (record_under_the_shadow(&n), shadow_of(&n).is_some()),
        (None, false),
        "premise: the page brought no record and no shadow"
    );
    let again = n.apply_batch(&late).unwrap();
    assert_eq!(
        (left, (again.unknown_collection, not_witnessed(&n, &late[0]))),
        ((1, true), (0, false)),
        "CLAIM: the row is left, and after the page it is history and the window goes on"
    );
}

// SWG-3, a guard.

#[test]
fn a_vector_row_at_or_below_the_record_is_history_at_once() {
    let world = dropped_by_its_entry();
    let outcome = world.m.apply_batch(&world.early).unwrap();
    assert_eq!(
        (outcome.unknown_collection, outcome.superseded, shadow_of(&world.m).is_some()),
        (0, 1, false),
        "CLAIM: the row is history"
    );
}

// SWG-4: an ordinary collection, and what the rule for deletes costs it.

struct GoneTickets {
    m: Engine,
    w: Engine,
    id: CollectionId,
    drop_entry: Vec<OplogEntry>,
    /// W's writes after the drop, in order: a new document, and the deletes of `plain-ticket` and of `order#12`.
    after: [OplogEntry; 3],
    _dirs: [tempfile::TempDir; 3],
}

fn tickets_dropped_where_one_member_has_not_heard() -> GoneTickets {
    let (x, dx) = engine();
    let (m, dm) = engine();
    let (w, dw) = engine();
    let tickets = x.create_collection("shop", "tickets").unwrap();
    for key in ["plain-ticket", "order#12"] {
        x.insert(&tickets, doc! { "_id": key }).unwrap();
    }
    // M NEVER HOLDS `tickets`, it takes the drop alone. A member that held it keeps its base options, and makes it
    // again for a write stamped above the drop: that write is applied, and the answer for a gone collection is not asked.
    w.apply_batch(&entries(&x)).unwrap();
    later();
    assert!(x.drop_collection("shop", "tickets").unwrap(), "premise: the drop on X");
    let id = CollectionId::derive("shop", "tickets");
    let drop_entry: Vec<OplogEntry> = entries(&x)
        .into_iter()
        .filter(|e| e.kind == OpKind::DropCollection && e.collection == id)
        .collect();
    assert_eq!(drop_entry.len(), 1, "premise: one entry for the drop");
    later();
    m.apply_batch(&drop_entry).unwrap();
    m.finish_purges_now().unwrap();
    assert!(m.get_collection("shop", "tickets").is_err(), "premise: M holds no tickets");
    assert_eq!(
        m.collection_dropped_at(id).unwrap(),
        Some(drop_entry[0].stamp),
        "premise: M's drop record"
    );
    let on_w = w.get_collection("shop", "tickets").unwrap();
    w.insert(&on_w, doc! { "_id": 7i64 }).unwrap();
    for key in ["plain-ticket", "order#12"] {
        assert!(w.delete(&on_w, &DocId::String(key.into())).unwrap(), "premise: W deletes {key}");
    }
    let after: Vec<OplogEntry> = entries(&w)
        .into_iter()
        .filter(|e| e.stamp.node == w.node_id() && e.kind.is_document())
        .collect();
    let after: [OplogEntry; 3] = after.try_into().expect("premise: three writes of W's");
    assert!(
        after.iter().all(|e| e.stamp.hlc > drop_entry[0].stamp.hlc),
        "premise: each is stamped above the drop"
    );
    GoneTickets { m, w, id, drop_entry, after, _dirs: [dx, dm, dw] }
}

/// A guard: the rule is for vector rows. A document of an ordinary collection, and a delete whose key is no chunk's,
/// pass as history.
#[test]
fn an_ordinary_collections_write_above_its_drop_record_passes_as_history() {
    let world = tickets_dropped_where_one_member_has_not_heard();
    let found: Vec<(usize, usize)> = world.after[..2]
        .iter()
        .map(|entry| {
            let outcome = world.m.apply_batch(std::slice::from_ref(entry)).unwrap();
            (outcome.unknown_collection, outcome.superseded)
        })
        .collect();
    assert_eq!(found, [(0, 1), (0, 1)], "CLAIM: the document and the delete are history");
}

/// The cost: a delete has no body, so one whose key reads as a chunk's is left like a vector row's. Here the stop ends
/// as the collection arrives: the member that wrote the delete keeps the collection when it hears the drop.
#[test]
fn a_delete_whose_key_reads_as_a_chunks_is_left_until_the_collection_arrives() {
    let world = tickets_dropped_where_one_member_has_not_heard();
    world.m.apply_batch(&world.after[..2]).unwrap();
    assert!(
        world.m.get_collection("shop", "tickets").is_err(),
        "premise: M still holds no tickets"
    );
    let entry = &world.after[2];
    let first = world.m.apply_batch(std::slice::from_ref(entry)).unwrap();
    let left = (first.unknown_collection, not_witnessed(&world.m, entry));
    taken_whole(&world.w, &world.drop_entry);
    assert!(world.w.get_collection("shop", "tickets").is_ok(), "premise: W keeps tickets");
    pages(&world.m, &world.w, world.id);
    assert!(world.m.get_collection("shop", "tickets").is_ok(), "premise: the page brought it");
    let again = world.m.apply_batch(std::slice::from_ref(entry)).unwrap();
    assert_eq!(
        (left, (again.unknown_collection, not_witnessed(&world.m, entry))),
        ((1, true), (0, false)),
        "CLAIM: the delete is left, and once the collection stands the window goes on"
    );
}

// SWG-5: the shadow's own drop is a bound for a row, and says nothing about its source.

#[test]
fn a_new_shadows_row_made_from_before_the_shadows_drop_is_left_and_then_applied() {
    let (x, _dx) = engine();
    let (m, _dm) = engine();
    let orders = x.create_collection("shop", "orders").unwrap();
    x.insert(&orders, doc! { "_id": 1i64, "text": "one" }).unwrap();
    x.configure_vectors("shop", "orders", config()).unwrap();
    put(&x, 1, [0.0, 1.0, 0.0, 0.0], "one");
    let made_from = made_from_on(&x, 1);
    m.apply_batch(&entries(&x)).unwrap();
    later();
    assert!(x.disable_vectors("shop", "orders", true).unwrap(), "premise: vectors off");
    x.finish_purges_now().unwrap();
    m.apply_batch(&entries(&x)).unwrap();
    m.finish_purges_now().unwrap();
    assert!(m.get_collection("shop", "orders").is_ok(), "premise: M's parent stands");
    assert!(shadow_of(&m).is_none(), "premise: M holds no shadow");
    let off = record_under_the_shadow(&m).expect("premise: the shadow's drop is recorded");
    assert!(made_from < off.hlc, "premise: the document is older than the shadow's drop");
    later();
    x.configure_vectors("shop", "orders", config()).unwrap();
    written_unheard(&x, 1, made_from, [0.0, 1.0, 0.0, 0.0], "one");
    let again: Vec<OplogEntry> =
        entries(&x).into_iter().filter(|e| e.stamp.hlc > off.hlc).collect();
    let row: Vec<OplogEntry> = again
        .iter()
        .filter(|e| e.collection == shadow_id() && e.kind.is_document())
        .cloned()
        .collect();
    assert_eq!(row.len(), 1, "premise: one row of the new shadow: {row:?}");
    let first = m.apply_batch(&row).unwrap();
    let left = (first.unknown_collection, first.superseded, not_witnessed(&m, &row[0]));
    m.apply_batch(&again).unwrap();
    assert_eq!(
        (left, vectors_of(&m, 1)),
        ((0, 0, false), vec!["one".to_string()]),
        "CLAIM: where the parent stands, the row ahead of its shadow remakes the shadow and is applied without stopping"
    );
}
