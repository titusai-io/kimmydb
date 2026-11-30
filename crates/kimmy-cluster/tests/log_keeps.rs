//! A member's log keeps every write its vectors come to cover, whether or not it applies it.
//!
//! A sender that does not log a write it superseded or refused still serves later writes of the same writer. The member
//! that takes them has its vectors raised over the missing write, and from then on no member sends it: it claims a write
//! it was never handed. Every arrival here is the transport's own pull. Claims are written as what should hold; a
//! failure at a "premise:" line says nothing about the product.

use std::sync::Arc;
use std::time::Duration;

use bson::doc;
use kimmy_cluster::transport::{serve_with, sync_once};
use kimmy_core::{CollectionId, DocId, MergePolicy, OpKind, OplogEntry, Stamp};
use kimmy_storage::{CollectionMeta, Engine, WalkScope};
use tokio::net::TcpListener;

const SECRET: &str = "a-shared-cluster-secret";
const BASE: &str = "base";
const S_TEXT: &str = "s, written on C, the oldest of the three";
const U_TEXT: &str = "u, written on O";
const V_TEXT: &str = "v, written on B, the newest";
/// More than one pull's window.
const FILLERS: i64 = 1_100;

struct Member {
    engine: Arc<Engine>,
    addr: std::net::SocketAddr,
    serving: tokio::task::JoinHandle<()>,
    _dir: tempfile::TempDir,
}

async fn member() -> Member {
    let dir = tempfile::tempdir().unwrap();
    let engine = Arc::new(Engine::open(&dir.path().join("kimmy.redb")).unwrap());
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let tls = Arc::new(kimmy_cluster::tls::ClusterTls::new().expect("cluster TLS"));
    let serving = tokio::spawn(serve_with(
        Arc::clone(&engine),
        listener,
        SECRET.to_string(),
        None,
        None,
        None,
        tls,
        None,
    ));
    Member { engine, addr, serving, _dir: dir }
}

fn later() {
    std::thread::sleep(Duration::from_millis(5));
}

/// The transport's own pull, until `to` has nothing left to take from `from`.
async fn pull(to: &Member, from: &Member) {
    for _ in 0..30 {
        let theirs = from.engine.version_vector().unwrap();
        if to.engine.witnessed_vector().unwrap().behind(&theirs).is_none() {
            return;
        }
        sync_once(&to.engine, from.addr, SECRET, None).await.expect("premise: a pull");
    }
    panic!("premise: the pull reaches the sender's tail");
}

/// One pull, which the transport's own cap cuts short of the sender's tail.
async fn one_cut_pull(to: &Member, from: &Member) {
    let outcome = sync_once(&to.engine, from.addr, SECRET, None).await.expect("premise: a pull");
    assert!(outcome.truncated, "premise: the window was cut: {outcome:?}");
}

fn orders(e: &Engine) -> CollectionMeta {
    e.get_collection("shop", "orders").unwrap()
}

fn other(e: &Engine) -> CollectionMeta {
    e.get_collection("shop", "other").unwrap()
}

fn one() -> DocId {
    DocId::Int64(1)
}

fn text_of(e: &Engine) -> String {
    let held = e.get(&orders(e), &one()).unwrap().expect("premise: document 1");
    held.get_str("text").unwrap().to_string()
}

fn stamp_of(e: &Engine) -> Stamp {
    e.document_stamp(&orders(e), &one()).unwrap().expect("premise: document 1")
}

fn holds(e: &Engine, stamp: &Stamp) -> bool {
    e.has_oplog_entry(stamp).unwrap()
}

/// Whether `e`'s witnessed vector covers `write`.
fn claims(e: &Engine, write: &Stamp) -> bool {
    e.witnessed_vector().unwrap().get(write.origin()) >= write.hlc
}

fn writes(m: &Member, text: &str) -> Stamp {
    m.engine
        .replace(&orders(&m.engine), &one(), doc! { "_id": 1i64, "text": text }, false)
        .unwrap();
    stamp_of(&m.engine)
}

/// The entry `m` wrote itself that inserts `_id` into the collection `collection`.
fn own_insert(m: &Member, collection: CollectionId, id: i64) -> OplogEntry {
    m.engine
        .entries_for_peer(kimmy_core::Hlc::ZERO, 10_000, WalkScope::Background)
        .unwrap()
        .entries
        .into_iter()
        .find(|entry| {
            entry.stamp.node == m.engine.node_id()
                && entry.kind == OpKind::Insert
                && entry.collection == collection
                && entry.doc_id == Some(DocId::Int64(id))
        })
        .expect("premise: its own insert")
}

fn fills(m: &Member) {
    let coll = other(&m.engine);
    for n in 0..FILLERS {
        m.engine.insert(&coll, doc! { "_id": 1_000 + n }).unwrap();
    }
}

// -- A write that lost on arrival -----------------------------------------------------------------------------------

/// One document, three writes that have not heard each other, in time order: s (on C), u (on O), v (on B). S takes v and
/// only then O's log, so u loses there. O writes more than a pull's window of other documents after u and before v.
struct Lost {
    o: Member,
    b: Member,
    s_member: Member,
    m1: Member,
    r: Member,
    c: Member,
    /// Holds the base alone.
    alone: Member,
    older: Stamp,
    u: Stamp,
    v: Stamp,
}

async fn a_write_that_lost_on_the_sender() -> Lost {
    let (o, b, c) = (member().await, member().await, member().await);
    let (s_member, m1, r) = (member().await, member().await, member().await);
    let alone = member().await;
    o.engine.create_collection_with_policy("shop", "orders", MergePolicy::Document, None).unwrap();
    o.engine.create_collection("shop", "other").unwrap();
    o.engine.insert(&orders(&o.engine), doc! { "_id": 1i64, "text": BASE }).unwrap();
    for to in [&b, &c, &s_member, &m1, &r, &alone] {
        pull(to, &o).await;
        assert_eq!(text_of(&to.engine), BASE, "premise: every member holds the base");
    }
    later();
    let older = writes(&c, S_TEXT);
    later();
    let u = writes(&o, U_TEXT);
    pull(&m1, &o).await;
    fills(&o);
    later();
    let v = writes(&b, V_TEXT);
    assert!(older.hlc < u.hlc && u.hlc < v.hlc, "premise: s, then u, then v");
    pull(&s_member, &b).await;
    assert!(holds(&s_member.engine, &v), "premise: S takes v first");
    pull(&s_member, &o).await;
    assert_eq!(text_of(&s_member.engine), V_TEXT, "premise: S stores v");
    Lost { o, b, s_member, m1, r, c, alone, older, u, v }
}

/// R stores s, and takes ONE pull from S, cut ahead of v.
async fn r_takes_one_cut_pull_from_s(world: &Lost) {
    pull(&world.r, &world.c).await;
    assert_eq!(text_of(&world.r.engine), S_TEXT, "premise: R stores s");
    assert!(!claims(&world.r.engine, &world.u), "premise: R does not claim u yet");
    one_cut_pull(&world.r, &world.s_member).await;
    assert!(!holds(&world.r.engine, &world.v), "premise: cut ahead of v");
    assert!(claims(&world.r.engine, &world.u), "premise: R's vector covers u");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_member_that_comes_to_claim_a_write_that_lost_on_the_sender_holds_it() {
    let world = a_write_that_lost_on_the_sender().await;
    r_takes_one_cut_pull_from_s(&world).await;
    assert_eq!(
        (holds(&world.r.engine, &world.u), stamp_of(&world.r.engine)),
        (true, world.u),
        "CLAIM: R's log holds u, and R's record of the document is u (s is {:?})",
        world.older
    );
}

/// The same from a member that holds the base alone, and pulls from S alone.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_member_that_pulls_from_the_sender_alone_holds_the_write_that_lost_there() {
    let world = a_write_that_lost_on_the_sender().await;
    let alone = &world.alone;
    assert_eq!(text_of(&alone.engine), BASE, "premise: it holds the base alone");
    one_cut_pull(alone, &world.s_member).await;
    assert!(!holds(&alone.engine, &world.v), "premise: cut ahead of v");
    assert!(claims(&alone.engine, &world.u), "premise: its vector covers u");
    assert!(holds(&alone.engine, &world.u), "CLAIM: its log holds u");
}

/// S and B are gone before R pulls on. What R takes from the members that hold u cannot bring u once R claims it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn with_the_sender_gone_two_members_still_end_with_one_document() {
    let world = a_write_that_lost_on_the_sender().await;
    r_takes_one_cut_pull_from_s(&world).await;
    world.s_member.serving.abort();
    world.b.serving.abort();
    pull(&world.r, &world.o).await;
    pull(&world.r, &world.m1).await;
    for from in [&world.o, &world.m1] {
        sync_once(&world.r.engine, from.addr, SECRET, None).await.expect("premise: a later pull");
    }
    assert_eq!(text_of(&world.m1.engine), U_TEXT, "premise: M1 stores u");
    assert_eq!(
        (text_of(&world.r.engine), text_of(&world.m1.engine)),
        (U_TEXT.to_string(), U_TEXT.to_string()),
        "CLAIM: R and M1 hold the same document"
    );
}

// -- A write answered as history ------------------------------------------------------------------------------------

/// W writes, Q drops `shop.orders`, X hears the drop and then takes W's log; R holds the collections alone.
struct Dropped {
    w: Member,
    q: Member,
    x: Member,
    r: Member,
}

async fn four_that_hold_the_collections() -> Dropped {
    let (w, q) = (member().await, member().await);
    let (x, r) = (member().await, member().await);
    w.engine.create_collection("shop", "orders").unwrap();
    w.engine.create_collection("shop", "other").unwrap();
    for to in [&q, &x, &r] {
        pull(to, &w).await;
    }
    later();
    Dropped { w, q, x, r }
}

fn q_drops_orders(world: &Dropped) {
    assert!(world.q.engine.drop_collection("shop", "orders").unwrap(), "premise: the drop on Q");
    world.q.engine.finish_purges_now().unwrap();
}

fn id_of(name: &str) -> CollectionId {
    CollectionId::derive("shop", name)
}

/// A write of the dropped life, made before the drop, reaches X after it. A later write of the same writer to another
/// collection raises R over it, in a pull cut short of the drop: R, which has not heard the drop, is never sent it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_write_of_a_dropped_life_that_a_member_answers_as_history_is_kept_and_served() {
    let world = four_that_hold_the_collections().await;
    world.w.engine.insert(&orders(&world.w.engine), doc! { "_id": 7i64 }).unwrap();
    let w = own_insert(&world.w, id_of("orders"), 7);
    later();
    world.w.engine.insert(&other(&world.w.engine), doc! { "_id": 1i64 }).unwrap();
    let after = own_insert(&world.w, id_of("other"), 1);
    later();
    fills(&world.q);
    later();
    q_drops_orders(&world);
    let drop = world.q.engine.collection_dropped_at(id_of("orders")).unwrap().expect("premise");
    assert!(w.stamp.hlc < after.stamp.hlc && after.stamp.hlc < drop.hlc, "premise: the order");

    pull(&world.x, &world.q).await;
    assert!(world.x.engine.get_collection("shop", "orders").is_err(), "premise: X heard the drop");
    pull(&world.x, &world.w).await;
    assert!(holds(&world.x.engine, &after.stamp), "premise: X takes the writer's later write");

    one_cut_pull(&world.r, &world.x).await;
    assert!(
        world.r.engine.get_collection("shop", "orders").is_ok(),
        "premise: R has not heard the drop"
    );
    assert!(claims(&world.r.engine, &w.stamp), "premise: R's vector covers the write");
    assert!(holds(&world.r.engine, &w.stamp), "CLAIM: R's log holds the write of the dropped life");
}

/// W, Q and R hold the collections, and X holds nothing yet. The creation of `shop.orders` is taken out of Q's log, as
/// retention would take an old entry, so that a member that learns of the collections from Q hears of that one only when
/// it is dropped. Returns the creation's stamp with them.
async fn four_of_which_one_will_not_hear_orders_created() -> (Dropped, Stamp) {
    let (w, q) = (member().await, member().await);
    let (x, r) = (member().await, member().await);
    w.engine.create_collection("shop", "orders").unwrap();
    w.engine.create_collection("shop", "other").unwrap();
    for to in [&q, &r] {
        pull(to, &w).await;
    }
    let creation = w
        .engine
        .entries_for_peer(kimmy_core::Hlc::ZERO, 10_000, WalkScope::Background)
        .unwrap()
        .entries
        .into_iter()
        .find(|e| e.kind == OpKind::CreateCollection && e.collection == id_of("orders"))
        .expect("premise: the creation")
        .stamp;
    q.engine.collect_oplog_entry_for_test(&creation);
    later();
    (Dropped { w, q, x, r }, creation)
}

/// A write made after the drop by a member that has not heard it reaches X, which holds the drop and never heard the
/// collection created. X so keeps no row of the name that it could make the collection again from, and the write is
/// history there. (A member that holds the row makes the collection again for such a write, and applies it.)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_write_into_a_collection_a_member_does_not_hold_is_kept_and_served() {
    let (world, creation) = four_of_which_one_will_not_hear_orders_created().await;
    q_drops_orders(&world);
    let drop = world.q.engine.collection_dropped_at(id_of("orders")).unwrap().expect("premise");
    later();
    world.w.engine.insert(&orders(&world.w.engine), doc! { "_id": 7i64 }).unwrap();
    let w = own_insert(&world.w, id_of("orders"), 7);
    later();
    world.w.engine.insert(&other(&world.w.engine), doc! { "_id": 1i64 }).unwrap();
    let after = own_insert(&world.w, id_of("other"), 1);
    assert!(drop.hlc < w.stamp.hlc, "premise: the write is made after the drop");

    pull(&world.x, &world.q).await;
    assert_eq!(
        world.x.engine.collection_dropped_at(id_of("orders")).unwrap(),
        Some(drop),
        "premise: X holds the drop"
    );
    pull(&world.x, &world.w).await;
    assert!(!holds(&world.x.engine, &creation), "premise: X never heard the collection created");
    assert!(
        world.x.engine.get_collection("shop", "orders").is_err(),
        "premise: X does not hold the collection, the write notwithstanding"
    );
    assert!(holds(&world.x.engine, &after.stamp), "premise: X takes the writer's later write");

    // R holds the collection's row. Should the write reach it, it makes the collection again once what the drop buried
    // is purged, and a window that meets the purge still pending ends ahead of the write.
    sync_once(&world.r.engine, world.x.addr, SECRET, None).await.expect("premise: a pull");
    world.r.engine.finish_purges_now().unwrap();
    pull(&world.r, &world.x).await;
    assert!(claims(&world.r.engine, &w.stamp), "premise: R's vector covers the write");
    assert!(holds(&world.r.engine, &w.stamp), "CLAIM: R's log holds the write");
}
