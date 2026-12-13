//! A delete and a write of one document that share an Hlc: the cleanup after the delete must remove only the vectors
//! of the document that is gone.
//!
//! Two members mint the same Hlc, one for a delete and the other for a write of the document; the node breaks the tie
//! and the write wins. A member that holds the delete and takes the winner's vectors before the winner's document
//! cleans up after the delete. The vectors it removes are of a version that won, and every member must in the end
//! hold the whole set. Public API only; the members exchange by hand.

use std::sync::Arc;
use std::time::Duration;

use bson::doc;
use kimmy_core::{
    DocId, Epoch, Hlc, MergePolicy, OpKind, OplogEntry, ProviderConfig, Stamp, VectorConfig,
    VectorRecord,
};
use kimmy_storage::{CollectionMeta, Engine, WalkScope};

fn config() -> VectorConfig {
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

fn later() {
    std::thread::sleep(Duration::from_millis(10));
}

struct Member {
    engine: Arc<Engine>,
    _dir: tempfile::TempDir,
}

fn member() -> Member {
    let dir = tempfile::tempdir().unwrap();
    let engine = Arc::new(Engine::open(&dir.path().join("kimmy.redb")).unwrap());
    Member { engine, _dir: dir }
}

fn everything(e: &Engine) -> Vec<OplogEntry> {
    e.entries_for_peer(Hlc::ZERO, 10_000, WalkScope::Background).unwrap().entries
}

fn orders(e: &Engine) -> CollectionMeta {
    e.get_collection("shop", "orders").unwrap()
}

fn shadow(e: &Engine) -> CollectionMeta {
    e.vector_collection("shop", "orders").unwrap().expect("premise: a vector collection")
}

fn one() -> DocId {
    DocId::Int64(1)
}

fn takes(m: &Member, entries: &[OplogEntry]) {
    m.engine.apply_batch(entries).expect("premise: the batch is applied");
}

fn texts(m: &Member) -> Vec<String> {
    m.engine.get_vectors(&shadow(&m.engine), &one()).unwrap().into_iter().map(|r| r.text).collect()
}

/// The rows of the vector collection that `m` wrote itself, in stamp order.
fn own_vector_rows(m: &Member) -> Vec<OplogEntry> {
    let shadow_id = shadow(&m.engine).id;
    let mut own: Vec<OplogEntry> = everything(&m.engine)
        .into_iter()
        .filter(|e| e.collection == shadow_id && e.stamp.node == m.engine.node_id())
        .collect();
    own.sort_by_key(|e| e.stamp);
    own
}

/// The set of two chunks `m` makes from the document as it stores it now.
fn two_chunks_made_by(m: &Member) -> Vec<VectorRecord> {
    let read = m
        .engine
        .read_source(&orders(&m.engine), &one(), &[])
        .unwrap()
        .expect("premise: document 1 is held");
    let set = m.engine.new_vector_set();
    [(0u32, "zero"), (1, "one")]
        .into_iter()
        .map(|(chunk, text)| VectorRecord {
            source: one(),
            chunk,
            source_hlc: read.stamp.hlc,
            source_node: read.stamp.node,
            source_epoch: read.stamp.epoch,
            source_lives: read.lives.clone(),
            marker: false,
            set,
            vector: vec![chunk as f32, 1.0, 0.0, 0.0],
            text: text.to_string(),
            config: None,
            source_oldest: read.oldest,
            text_fp: None,
        })
        .collect()
}

struct World {
    /// The member that makes the winner's vectors (it holds the delete and the write, the document live).
    a: Member,
    /// A member that takes everything in the order it is sent.
    b: Member,
    /// The member that holds the delete and cleans up after it.
    c: Member,
    delete: OplogEntry,
    write: OplogEntry,
    /// The chunks A made, as entries.
    made: Vec<OplogEntry>,
}

/// The delete and the write carry one Hlc, and the write is of the node that wins it. A has taken both and made the set
/// of two chunks from the write's version.
fn the_tie() -> World {
    the_tie_won_by(false)
}

/// The same world, where the node that decides the tie is the deleter's when `delete_wins`. A then holds the write and
/// the set made from it, and has not yet taken the delete.
fn the_tie_won_by(delete_wins: bool) -> World {
    let (p, q) = (member(), member());
    let probe = Hlc::new(1, 0);
    let p_is_lower = Stamp::new(probe, p.engine.node_id(), Epoch::ZERO)
        < Stamp::new(probe, q.engine.node_id(), Epoch::ZERO);
    let (deleter, writer) = if p_is_lower != delete_wins { (p, q) } else { (q, p) };

    deleter
        .engine
        .create_collection_with_policy("shop", "orders", MergePolicy::Document, None)
        .unwrap();
    deleter.engine.configure_vectors("shop", "orders", config()).unwrap();
    deleter.engine.insert(&orders(&deleter.engine), doc! { "_id": 1i64, "text": "old" }).unwrap();
    let base = everything(&deleter.engine);
    takes(&writer, &base);
    later();
    assert!(
        deleter.engine.delete(&orders(&deleter.engine), &one()).unwrap(),
        "premise: the delete"
    );
    writer
        .engine
        .replace(&orders(&writer.engine), &one(), doc! { "_id": 1i64, "text": "new" }, false)
        .unwrap();
    let last_of = |m: &Member| {
        everything(&m.engine)
            .into_iter()
            .filter(|e| e.collection == orders(&m.engine).id && e.stamp.node == m.engine.node_id())
            .max_by_key(|e| e.stamp)
            .expect("premise: an entry")
    };
    let (mut delete, mut write) = (last_of(&deleter), last_of(&writer));
    assert_eq!(delete.kind, OpKind::Delete, "premise: the delete's entry");
    // One Hlc for both: the node decides.
    let shared = delete.stamp.hlc.max(write.stamp.hlc);
    delete.stamp.hlc = shared;
    write.stamp.hlc = shared;
    assert_eq!(write.stamp > delete.stamp, !delete_wins, "premise: the node decides the tie");

    let a = member();
    takes(&a, &base);
    if delete_wins {
        takes(&a, &[write.clone()]);
    } else {
        takes(&a, &[delete.clone(), write.clone()]);
    }
    assert_eq!(
        a.engine.get(&orders(&a.engine), &one()).unwrap(),
        Some(doc! { "_id": 1i64, "text": "new" }),
        "premise: the write stands on A"
    );
    later();
    let records = two_chunks_made_by(&a);
    assert_eq!(records[0].source_hlc, shared, "premise: made from the write's version");
    a.engine.put_vectors(&shadow(&a.engine), &one(), &records).unwrap();
    let made = own_vector_rows(&a);
    assert_eq!(made.len(), 2, "premise: two chunks: {made:?}");

    let (b, c) = (member(), member());
    takes(&b, &base);
    takes(&c, &base);
    World { a, b, c, delete, write, made }
}

/// C holds the delete, takes the first chunk of the winner's set (the vectors come before the document), and cleans up
/// after the delete as the worker does; it then takes the winner's write and the second chunk. Returns the rows C wrote.
fn c_cleans_up_and_takes_the_rest(w: &World) -> Vec<OplogEntry> {
    takes(&w.c, std::slice::from_ref(&w.delete));
    assert!(w.c.engine.get(&orders(&w.c.engine), &one()).unwrap().is_none(), "premise: gone on C");
    takes(&w.c, &[w.made[0].clone()]);
    assert_eq!(texts(&w.c), ["zero"], "premise: C holds the first chunk");
    later();
    w.c.engine
        .delete_vectors_of_a_gone_document(&orders(&w.c.engine), &shadow(&w.c.engine), &one())
        .unwrap();
    later();
    takes(&w.c, std::slice::from_ref(&w.write));
    takes(&w.c, &[w.made[1].clone()]);
    own_vector_rows(&w.c)
}

fn chunk_zero() -> DocId {
    VectorRecord::id(&kimmy_core::ChunkSource::from(&one()), 0)
}

fn the_whole_set() -> Vec<String> {
    vec!["zero".to_string(), "one".to_string()]
}

/// after everything has been exchanged, every member holds the whole set, and C's log holds no delete of it.
#[test]
fn a_cleanup_after_a_delete_that_lost_the_tie_removes_none_of_the_winners_vectors() {
    let w = the_tie();
    let _ = c_cleans_up_and_takes_the_rest(&w);
    for _ in 0..3 {
        for (to, from) in
            [(&w.a, &w.c), (&w.c, &w.a), (&w.b, &w.a), (&w.b, &w.c), (&w.a, &w.b), (&w.c, &w.b)]
        {
            takes(to, &everything(&from.engine));
        }
    }
    let deletes_by_c = own_vector_rows(&w.c).iter().filter(|e| e.kind == OpKind::Delete).count();
    assert_eq!(
        (texts(&w.a), texts(&w.b), texts(&w.c), deletes_by_c),
        (the_whole_set(), the_whole_set(), the_whole_set(), 0),
        "CLAIM: every member holds the whole set, and C's log holds no delete of it"
    );
}

/// the deliveries one by one. A takes C's rows; B takes C's rows in the order C wrote them and then A's chunks. All
/// three members hold the same records.
#[test]
fn the_three_members_hold_the_same_records_after_a_cleanup_that_met_a_tie() {
    let w = the_tie();
    let c_rows = c_cleans_up_and_takes_the_rest(&w);
    // A takes C's removal and C's empty set.
    for row in &c_rows {
        takes(&w.a, std::slice::from_ref(row));
    }
    // B takes the delete and the write, then C's rows in the order they were written, then A's chunks.
    takes(&w.b, &[w.delete.clone(), w.write.clone()]);
    for row in &c_rows {
        takes(&w.b, std::slice::from_ref(row));
    }
    takes(&w.b, &w.made);
    let held = (texts(&w.a), texts(&w.b), texts(&w.c));
    assert_eq!(
        held,
        (the_whole_set(), the_whole_set(), the_whole_set()),
        "CLAIM: A, B and C hold the same records, the whole set"
    );
}

/// the deleter's own worker reads its own `Delete` entry after the winner's document and whole set have reached
/// it. The arm for a `Delete` entry cleans up as the stored record says: the document is live, from a version above
/// this delete, so no vector of it goes. The set stands on every member.
#[test]
fn the_deleters_own_cleanup_of_a_delete_that_lost_the_tie_leaves_the_winners_set() {
    let w = the_tie();
    takes(&w.b, &[w.delete.clone(), w.write.clone()]);
    takes(&w.b, &w.made);
    assert_eq!(texts(&w.b), the_whole_set(), "premise: B holds the document and the whole set");
    later();
    // The worker's arm for a `Delete` entry, as it calls the storage layer.
    let parent = orders(&w.b.engine);
    let gone = w.b.engine.delete_vectors_of_a_gone_document(&parent, &shadow(&w.b.engine), &one());
    let cleaned = w.b.engine.delete_vectors_a_delete_ends(
        &parent,
        &shadow(&w.b.engine),
        &one(),
        w.delete.stamp,
    );
    for _ in 0..3 {
        for (to, from) in [(&w.a, &w.b), (&w.c, &w.b), (&w.b, &w.a), (&w.b, &w.c)] {
            takes(to, &everything(&from.engine));
        }
    }
    assert_eq!(
        (gone.is_ok(), cleaned.is_ok(), texts(&w.a), texts(&w.b), texts(&w.c)),
        (true, true, the_whole_set(), the_whole_set(), the_whole_set()),
        "CLAIM: the set of the winning write stands on every member"
    );
}

/// the mirror. The delete wins the tie, A made its set from the write that lost, and the cleanup after the delete
/// removes the whole set: no chunk is left on any member, and each holds the empty set of the delete at the first
/// chunk's key.
#[test]
fn a_cleanup_after_a_delete_that_won_the_tie_removes_the_set_of_the_write_that_lost() {
    let w = the_tie_won_by(true);
    takes(&w.a, std::slice::from_ref(&w.delete));
    assert!(w.a.engine.get(&orders(&w.a.engine), &one()).unwrap().is_none(), "premise: gone on A");
    later();
    let parent = orders(&w.a.engine);
    w.a.engine.delete_vectors_of_a_gone_document(&parent, &shadow(&w.a.engine), &one()).unwrap();
    w.a.engine
        .delete_vectors_a_delete_ends(&parent, &shadow(&w.a.engine), &one(), w.delete.stamp)
        .unwrap();
    takes(&w.b, &[w.delete.clone(), w.write.clone()]);
    takes(&w.b, &w.made);
    takes(&w.c, std::slice::from_ref(&w.write));
    takes(&w.c, &w.made);
    for _ in 0..3 {
        for (to, from) in
            [(&w.b, &w.a), (&w.c, &w.a), (&w.a, &w.b), (&w.c, &w.b), (&w.a, &w.c), (&w.b, &w.c)]
        {
            takes(to, &everything(&from.engine));
        }
    }
    let first = |m: &Member| {
        let row = m.engine.get(&shadow(&m.engine), &chunk_zero()).unwrap().expect("an empty set");
        let set = row.get_document("set").ok().and_then(|h| h.get_i64("wall_ms").ok());
        let empty = row.get_array("vector").is_ok_and(|v| v.is_empty());
        (empty, set)
    };
    let the_delete = Some(w.delete.stamp.hlc.wall_ms as i64);
    assert_eq!(
        (texts(&w.a), texts(&w.b), texts(&w.c)),
        (Vec::<String>::new(), Vec::<String>::new(), Vec::<String>::new()),
        "CLAIM: no chunk of the write that lost is left on any member"
    );
    assert_eq!(
        (first(&w.a), first(&w.b), first(&w.c)),
        ((true, the_delete), (true, the_delete), (true, the_delete)),
        "CLAIM: each holds the empty set of the delete at the first chunk's key"
    );
}

/// under merge policy `field` an edit stamped above a delete that its member had not heard shows until the delete
/// arrives, and is vectored meanwhile. The document is then removed under a tombstone that carries the newest stamp, and
/// every vector of it goes: the one made from the newer edit, which no `Delete` entry of the delete's own stamp reaches.
#[test]
fn a_delete_that_removes_a_document_under_field_takes_the_vectors_of_the_newer_edit() {
    let (a, b, c) = (member(), member(), member());
    a.engine.create_collection_with_policy("shop", "orders", MergePolicy::Field, None).unwrap();
    a.engine.configure_vectors("shop", "orders", config()).unwrap();
    a.engine.insert(&orders(&a.engine), doc! { "_id": 1i64, "text": "old" }).unwrap();
    takes(&b, &everything(&a.engine));
    takes(&c, &everything(&a.engine));
    later();
    assert!(b.engine.delete(&orders(&b.engine), &one()).unwrap(), "premise: the delete");
    later();
    c.engine
        .replace(&orders(&c.engine), &one(), doc! { "_id": 1i64, "text": "new" }, false)
        .unwrap();
    let own = |m: &Member| {
        everything(&m.engine)
            .into_iter()
            .filter(|e| e.collection == orders(&m.engine).id && e.stamp.node == m.engine.node_id())
            .max_by_key(|e| e.stamp)
            .expect("premise: an entry")
    };
    let (delete, edit) = (own(&b), own(&c));
    assert_eq!(delete.kind, OpKind::Delete, "premise: the delete's entry");
    assert!(edit.stamp.hlc > delete.stamp.hlc, "premise: the edit is above the delete");
    takes(&a, std::slice::from_ref(&edit));
    later();
    let records = two_chunks_made_by(&a);
    assert_eq!(records[0].source_hlc, edit.stamp.hlc, "premise: made from the edit's version");
    a.engine.put_vectors(&shadow(&a.engine), &one(), &records).unwrap();
    assert_eq!(texts(&a), the_whole_set(), "premise: the edit's set is held");
    takes(&a, std::slice::from_ref(&delete));
    assert!(a.engine.get(&orders(&a.engine), &one()).unwrap().is_none(), "premise: gone");
    later();
    // The worker's arm for a `Delete` entry, with the entry of the delete's own stamp.
    let parent = orders(&a.engine);
    a.engine.delete_vectors_of_a_gone_document(&parent, &shadow(&a.engine), &one()).unwrap();
    a.engine
        .delete_vectors_a_delete_ends(&parent, &shadow(&a.engine), &one(), delete.stamp)
        .unwrap();
    assert_eq!(
        texts(&a),
        Vec::<String>::new(),
        "CLAIM: no vector of the document is held, the newer edit's included"
    );
}

/// the vectors of a NEW document reach a member before the document does. Nothing is removed on any member, and
/// each ends holding the whole set. (The embedding worker reads a document only under an entry of the document, so it
/// has nothing to read until the document arrives.)
#[test]
fn the_vectors_of_a_new_document_that_reach_a_member_before_it_are_all_kept() {
    let w = the_tie();
    // A fresh document, 2, inserted on A with a set of two chunks.
    let two = DocId::Int64(2);
    w.a.engine.insert(&orders(&w.a.engine), doc! { "_id": 2i64, "text": "fresh" }).unwrap();
    let read = w.a.engine.read_source(&orders(&w.a.engine), &two, &[]).unwrap().expect("premise");
    let set = w.a.engine.new_vector_set();
    let records: Vec<VectorRecord> = [(0u32, "fresh zero"), (1, "fresh one")]
        .into_iter()
        .map(|(chunk, text)| VectorRecord {
            source: two.clone(),
            chunk,
            source_hlc: read.stamp.hlc,
            source_node: read.stamp.node,
            source_epoch: read.stamp.epoch,
            source_lives: read.lives.clone(),
            marker: false,
            set,
            vector: vec![chunk as f32, 1.0, 0.0, 0.0],
            text: text.to_string(),
            config: None,
            source_oldest: read.oldest,
            text_fp: None,
        })
        .collect();
    w.a.engine.put_vectors(&shadow(&w.a.engine), &two, &records).unwrap();
    let all = everything(&w.a.engine);
    let own_vectors: Vec<OplogEntry> = all
        .iter()
        .filter(|e| {
            e.collection == shadow(&w.a.engine).id
                && e.doc_id.as_ref().is_some_and(|d| *d != one() && format!("{d:?}").contains("2#"))
        })
        .cloned()
        .collect();
    assert_eq!(own_vectors.len(), 2, "premise: the two chunks: {own_vectors:?}");
    let the_document: Vec<OplogEntry> = all
        .iter()
        .filter(|e| e.collection == orders(&w.a.engine).id && e.doc_id.as_ref() == Some(&two))
        .cloned()
        .collect();
    assert_eq!(the_document.len(), 1, "premise: the document's entry");

    // C takes the vectors first, and then the document.
    takes(&w.c, &own_vectors);
    let held = |m: &Member| {
        m.engine
            .get_vectors(&shadow(&m.engine), &two)
            .unwrap()
            .into_iter()
            .map(|r| r.text)
            .collect::<Vec<_>>()
    };
    assert_eq!(held(&w.c), ["fresh zero", "fresh one"], "premise: C holds the vectors first");
    takes(&w.c, &the_document);
    takes(&w.b, &the_document);
    takes(&w.b, &own_vectors);
    let removals: usize = [&w.a, &w.b, &w.c]
        .iter()
        .map(|m| own_vector_rows(m).iter().filter(|e| e.kind == OpKind::Delete).count())
        .sum();
    assert_eq!(
        (held(&w.a), held(&w.b), held(&w.c), removals),
        (
            vec!["fresh zero".to_string(), "fresh one".to_string()],
            vec!["fresh zero".to_string(), "fresh one".to_string()],
            vec!["fresh zero".to_string(), "fresh one".to_string()],
            0
        ),
        "CLAIM: nothing is removed on any member"
    );
}

// -- Three members that settle one delete by entries, in an order that leaves one of them with none ---------------

/// What a member holds at the two keys of document 1's run, as stored: for each, `None` or `(empty vector, the id of
/// its set's wall time)`.
fn run_of(m: &Member) -> Vec<Option<(bool, i64)>> {
    (0..2u32)
        .map(|n| {
            let key = VectorRecord::id(&kimmy_core::ChunkSource::from(&one()), n);
            m.engine.get(&shadow(&m.engine), &key).unwrap().map(|row| {
                let set = row.get_document("set").ok().and_then(|h| h.get_i64("wall_ms").ok());
                (row.get_array("vector").is_ok_and(|v| v.is_empty()), set.unwrap_or(-1))
            })
        })
        .collect()
}

/// The worker's arm for a `Delete` entry, as it calls the storage layer.
fn cleans_up(m: &Member, delete: &OplogEntry) {
    let parent = orders(&m.engine);
    m.engine.delete_vectors_of_a_gone_document(&parent, &shadow(&m.engine), &one()).unwrap();
    m.engine
        .delete_vectors_a_delete_ends(&parent, &shadow(&m.engine), &one(), delete.stamp)
        .unwrap();
}

/// `b` made a set of two chunks from `document` and holds it; `a` made `delete` and holds it. Seven steps, each an
/// exchange of entries. A cleanup removes the chunks physically and logs only its empty set: no member's log holds a
/// delete of a chunk.
///
/// - 1. C takes B's document and set, then A's delete.
/// - 2. C cleans up.
/// - 3. B takes C's empty set, then the delete; B still holds chunk 1 and its own cleanup has not run.
/// - 4. A takes C's empty set, then B's document and set.
/// - 5. A cleans up; C takes A's empty set.
/// - 6. B takes A's empty set.
/// - 7. B takes C's empty set again, the older of the two.
///
/// Returns what each member holds of the run at the end, A, B, C.
fn seven_steps(
    (a, b, c): (&Member, &Member, &Member),
    document: &OplogEntry,
    delete: &OplogEntry,
    made: &[OplogEntry],
) -> [Vec<Option<(bool, i64)>>; 3] {
    // 1
    takes(c, std::slice::from_ref(document));
    takes(c, made);
    takes(c, std::slice::from_ref(delete));
    assert!(c.engine.get(&orders(&c.engine), &one()).unwrap().is_none(), "premise: gone on C");
    assert_eq!(texts(c), the_whole_set(), "premise: C holds the set until it cleans up");
    later();
    // 2
    cleans_up(c, delete);
    let from_c = own_vector_rows(c);
    let kinds: Vec<OpKind> = from_c.iter().map(|e| e.kind).collect();
    assert_eq!(
        kinds,
        [OpKind::Insert],
        "premise: C wrote the empty set and nothing else: no delete of a chunk stands in its log"
    );
    // 3
    takes(b, &from_c);
    takes(b, std::slice::from_ref(delete));
    // 4
    takes(a, &from_c);
    takes(a, std::slice::from_ref(document));
    takes(a, made);
    later();
    // 5
    cleans_up(a, delete);
    let from_a = own_vector_rows(a);
    takes(c, &from_a);
    later();
    // 6
    takes(b, &from_a);
    // 7
    takes(b, &from_c);
    [run_of(a), run_of(b), run_of(c)]
}

/// Under merge policy `field`, a delete ends the document's life even when a concurrent edit on
/// that life carries a higher HLC, and the tombstone takes the edit's stamp. Three members settle
/// the delete by entries, and every one of them must converge on the cleanup's empty-set marker
/// with no chunks standing.
#[test]
fn three_members_settling_a_delete_under_field_by_entries_hold_the_same_records() {
    let (a, b, c) = (member(), member(), member());
    a.engine.create_collection_with_policy("shop", "orders", MergePolicy::Field, None).unwrap();
    a.engine.configure_vectors("shop", "orders", config()).unwrap();
    a.engine.insert(&orders(&a.engine), doc! { "_id": 1i64, "text": "old" }).unwrap();
    takes(&b, &everything(&a.engine));
    takes(&c, &everything(&a.engine));
    later();
    assert!(a.engine.delete(&orders(&a.engine), &one()).unwrap(), "premise: the delete");
    later();
    b.engine
        .replace(&orders(&b.engine), &one(), doc! { "_id": 1i64, "text": "new" }, false)
        .unwrap();
    let own = |m: &Member| {
        everything(&m.engine)
            .into_iter()
            .filter(|e| e.collection == orders(&m.engine).id && e.stamp.node == m.engine.node_id())
            .max_by_key(|e| e.stamp)
            .expect("premise: an entry")
    };
    let (delete, document) = (own(&a), own(&b));
    assert_eq!(delete.kind, OpKind::Delete, "premise: the delete's entry");
    assert!(document.stamp.hlc > delete.stamp.hlc, "premise: the edit is above the delete");
    later();
    let records = two_chunks_made_by(&b);
    b.engine.put_vectors(&shadow(&b.engine), &one(), &records).unwrap();
    let made = own_vector_rows(&b);
    assert_eq!(made.len(), 2, "premise: two chunks: {made:?}");
    let [at_a, at_b, at_c] = seven_steps((&a, &b, &c), &document, &delete, &made);
    // The delete ended the life (tombstone stamped with the edit's stamp), so all three members
    // converge on the cleanup's empty-set marker at chunk 0 and nothing at chunk 1.
    let ended: Vec<Option<(bool, i64)>> =
        vec![Some((true, document.stamp.hlc.wall_ms as i64)), None];
    assert_eq!(
        [&at_a, &at_b, &at_c],
        [&ended, &ended, &ended],
        "CLAIM: all three hold the cleanup's empty set and no chunk: A {at_a:?}, B {at_b:?}, C {at_c:?}"
    );
}

/// The same seven steps where the delete wins a tie: the write and the delete carry one Hlc, and the delete's node is
/// the higher.
#[test]
fn three_members_settling_a_delete_that_won_a_tie_by_entries_hold_the_same_records() {
    let w = the_tie_won_by(true);
    // The member that made the set holds the write and the set; A holds the delete, C the base only.
    takes(&w.b, std::slice::from_ref(&w.delete));
    let [at_a, at_b, at_c] = seven_steps((&w.b, &w.a, &w.c), &w.write, &w.delete, &w.made);
    // The delete won, so the run is its empty set where the first chunk was, and nothing at the second: not merely
    // alike on the three, which two empty runs would also be.
    let ended: Vec<Option<(bool, i64)>> =
        vec![Some((true, w.delete.stamp.hlc.wall_ms as i64)), None];
    assert_eq!(
        [&at_a, &at_b, &at_c],
        [&ended, &ended, &ended],
        "CLAIM: all three hold the delete's empty set and no chunk: A {at_a:?}, B {at_b:?}, C {at_c:?}"
    );
}
