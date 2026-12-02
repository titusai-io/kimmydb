//! The later-life stop a page holding no life answers (F7), and a relayed drop of an earlier
//! life in a collection stream (F4).

use std::collections::BTreeSet;
use std::time::Duration;

use bson::doc;
use kimmy_core::{CollectionId, IndexField};

use crate::sync::SyncOutcome;
use crate::watch::{ChangeEvent, WatchOptions, WatchScope};
use crate::{Engine, SnapshotProgress, WalkScope};

const BATCH: usize = 1024;

fn engine() -> (Engine, tempfile::TempDir) {
    let dir = tempfile::tempdir().unwrap();
    (Engine::open(&dir.path().join("kimmy.redb")).unwrap(), dir)
}

/// A transport-shaped round, as `sync::tests::round` runs it.
fn round(into: &Engine, from: &Engine) -> SyncOutcome {
    let mine = into.witnessed_vector().unwrap();
    let theirs = from.version_vector().unwrap();
    match mine.behind(&theirs) {
        Some(start) => {
            let window = from.entries_for_peer(start, BATCH, WalkScope::Background).unwrap();
            into.apply_peer_batch(&theirs, &window.entries, window.scanned_to, window.exhausted)
                .unwrap()
        }
        None => SyncOutcome::default(),
    }
}

/// The ADR-148 scoped page an `unknown` stop asks for.
fn scoped(into: &Engine, from: &Engine, id: CollectionId) {
    let mut progress = SnapshotProgress::of_collection(id);
    let mut pages_applied = 0;
    while !progress.is_complete() {
        let page = from.snapshot_page(progress.after().cloned(), progress.scope()).unwrap();
        crate::test_pull::counted(
            &mut pages_applied,
            8,
            into.apply_snapshot_page(from.node_id(), &mut progress, &page).unwrap(),
        );
    }
}

/// A whole-database snapshot, every page.
fn whole(into: &Engine, from: &Engine) {
    let mut progress = SnapshotProgress::whole_database();
    let mut pages_applied = 0;
    while !progress.is_complete() {
        let page = from.snapshot_page(progress.after().cloned(), progress.scope()).unwrap();
        let outcome = crate::test_pull::counted(
            &mut pages_applied,
            8,
            into.apply_snapshot_page(from.node_id(), &mut progress, &page).unwrap(),
        );
        assert!(
            outcome.clock_refused.is_none(),
            "a page refused until due by the clock bound never completes: {outcome:?}"
        );
    }
}

/// Rounds of `into <- from` with the protocol's answer to a stop; how many stopped.
fn settle(into: &Engine, from: &Engine) -> usize {
    let mut stops = 0;
    for _ in 0..6 {
        let outcome = round(into, from);
        if let Some(stopped) = outcome.unknown {
            stops += 1;
            scoped(into, from, stopped.id);
        }
    }
    stops
}

fn ids_on(engine: &Engine, db: &str, name: &str) -> BTreeSet<String> {
    let Ok(coll) = engine.get_collection(db, name) else {
        return BTreeSet::new();
    };
    engine
        .snapshot_page(None, Some(coll.id))
        .unwrap()
        .documents
        .iter()
        .map(|d| d.id.to_string())
        .collect()
}

fn field() -> Vec<IndexField> {
    vec![IndexField { path: "n".into(), descending: false }]
}

/// F7, all members on this build. An index created after a concurrent collection drop
/// and dropped again before the drop arrives left nothing stamped after the drop, so
/// the creating member buried the life, and still held and served the `CreateIndex`;
/// a member that lacked the collection stopped at it (`defines_a_later_life`), asked for the
/// scoped page, got the same tombstone back, and stopped again on every round: nothing
/// past the index in that peer's window, in any collection, reached it by entries.
/// UNIT P (P8): the tombstone of the dropped index is itself a fact stamped above the drop, so
/// the keep test spares the life (re-dated, empty), and a member that holds the row of the
/// name makes the collection again at the `CreateIndex` and does not stop.
#[test]
fn finding_f7_an_index_created_and_dropped_after_a_drop_wedges_the_window() {
    let (a, _da) = engine();
    let (c, _dc) = engine();
    a.create_collection("shop", "orders").unwrap();
    let items = a.create_collection("shop", "items").unwrap();
    round(&c, &a);
    assert!(c.drop_collection("shop", "orders").unwrap());
    std::thread::sleep(Duration::from_millis(2));
    let index = a.create_index("shop", "orders", field(), false, None).unwrap();
    assert!(a.drop_index("shop", "orders", &index.name).unwrap());
    round(&a, &c);
    let kept = a.get_collection("shop", "orders").expect("the index's tombstone keeps the life");
    assert!(kept.is_redated(), "re-dated above the drop: {kept:?}");
    a.insert(&items, doc! { "_id": 1i64 }).unwrap();

    let stops = settle(&c, &a);
    assert_eq!(stops, 0, "no stop for a member that holds the row");
    assert_eq!(
        ids_on(&c, "shop", "items"),
        ids_on(&a, "shop", "items"),
        "C took A's acknowledged write behind the index ({stops} stops in 6 rounds)"
    );
    assert!(c.get_collection("shop", "orders").is_ok(), "and holds the life");
    assert!(c.witnessed_vector().unwrap().covers(&a.version_vector().unwrap()));
}

/// F7 in a mixed roll. A 0.49.x member applies a database's drop to a life it holds by
/// burying it writes and all (ADR-229's D-3 guard), an index stamped after the drop
/// with it, and still serves the `CreateIndex`. Simulated here with the burial 0.49.x
/// makes (`bury_collection_as` at the drop's stamp). A 0.50.0 member that lacks the
/// collection stops at the index on every round, as above.
#[test]
fn finding_f7_a_049_burial_of_a_later_definition_wedges_a_050_puller() {
    let (s, _ds) = engine(); // stands for a 0.49.x member
    let (r, _dr) = engine(); // 0.50.0
    s.create_collection("shop", "orders").unwrap();
    round(&r, &s);
    assert!(r.drop_database("shop").unwrap());
    std::thread::sleep(Duration::from_millis(2));
    s.create_index("shop", "orders", field(), false, None).unwrap();
    // What 0.49.x does on the drop's arrival: the database's tombstone, then the
    // covered life buried at the drop's stamp whatever is stamped after it.
    let dropped = r.database_dropped_at("shop").unwrap().expect("the database's tombstone");
    s.record_database_tombstone_for_test(kimmy_core::database_drop_id("shop"), dropped).unwrap();
    s.bury_collection_as(
        "shop",
        "orders",
        Some(dropped),
        crate::engine::Continuing::No,
        crate::database_tombstone::Notify::Each,
    )
    .unwrap()
    .expect("premise: buried");
    round(&s, &r);
    assert!(s.get_collection("shop", "orders").is_err(), "premise: S holds no life");
    let things = s.create_collection("other", "things").unwrap();
    s.insert(&things, doc! { "_id": 1i64 }).unwrap();

    let stops = settle(&r, &s);
    assert_eq!(
        ids_on(&r, "other", "things"),
        ids_on(&s, "other", "things"),
        "R never took S's acknowledged write behind the index ({stops} stops in 6 rounds)"
    );
}

/// F18 (ADR-236 item 4), on the whole-page route. A whole page carrying a life this member
/// refuses (created before its drop, from a sender that has not heard the drop) refused the
/// life's definition made after the drop with the life, and granted the coverage of the
/// definition's entry all the same. C, which keeps the life (re-dated by that drop, with a
/// write made after it) and takes A's whole page, was granted the same coverage and never
/// received the definition; nothing replays one. UNIT P's premise: a member that holds the row of
/// the name takes the definition (and the write) above its drop from the page, as a fact above the
/// floor that makes the collection again, so the coverage the page grants A is a coverage A HOLDS:
/// "a page grants a definition's coverage only where the receiver holds it". A's page then carries
/// the definition to C, and the three members hold one life with it.
fn a_whole_page_grants_no_later_definition_of_a_life_it_refuses(
    define: impl Fn(&Engine) -> kimmy_core::Stamp,
    holds: impl Fn(&crate::meta::CollectionMeta) -> bool,
) {
    let (a, _da) = engine();
    let (b, _db) = engine();
    let (c, _dc) = engine();
    a.create_collection("shop", "orders").unwrap();
    std::thread::sleep(Duration::from_millis(2));
    c.create_collection("shop", "orders").unwrap();
    whole(&b, &c);
    std::thread::sleep(Duration::from_millis(2));
    assert!(a.drop_collection("shop", "orders").unwrap());
    a.finish_purges_now().unwrap();
    std::thread::sleep(Duration::from_millis(2));
    let on_b = b.get_collection("shop", "orders").unwrap();
    b.insert(&on_b, doc! { "_id": 1i64 }).unwrap();
    round(&c, &b);
    std::thread::sleep(Duration::from_millis(2));
    let made = define(&b);

    whole(&a, &b);
    let on_a = a.get_collection("shop", "orders").expect("A takes the remains of B's life");
    assert!(holds(&on_a), "A holds the definition the page granted it: {on_a:?}");
    assert!(
        a.witnessed_vector().unwrap().get(made.origin()) >= made.hlc,
        "and the page granted its coverage, which A holds"
    );
    whole(&c, &a);
    let kept = c.get_collection("shop", "orders").expect("premise: C keeps its life");
    assert!(kept.is_redated(), "premise: re-dated by A's drop: {kept:?}");
    assert!(holds(&kept), "C takes the definition from A's page, which holds it: {kept:?}");

    round(&b, &a);
    assert!(b.get_collection("shop", "orders").unwrap().is_redated(), "premise: B kept it");
    settle(&c, &b);
    settle(&a, &b);
    for (member, e) in [("A", &a), ("B", &b), ("C", &c)] {
        let standing = e.get_collection("shop", "orders").expect("the life stands");
        assert!(holds(&standing), "{member} lacks the definition: {standing:?}");
        assert_eq!(ids_on(e, "shop", "orders"), BTreeSet::from(["1".to_string()]), "{member}");
    }
    for (x, y) in [(&a, &b), (&a, &c), (&c, &a), (&c, &b)] {
        assert!(x.witnessed_vector().unwrap().covers(&y.version_vector().unwrap()));
    }
}

#[test]
fn finding_f18_a_whole_page_grants_no_later_index_of_a_life_it_refuses() {
    a_whole_page_grants_no_later_definition_of_a_life_it_refuses(
        |b| b.create_index("shop", "orders", field(), false, None).unwrap().created.unwrap(),
        |standing| standing.indexes.len() == 1,
    );
}

/// The same for a vector configuration made after the drop.
#[test]
fn finding_f18_a_whole_page_grants_no_later_vector_configuration_of_a_life_it_refuses() {
    a_whole_page_grants_no_later_definition_of_a_life_it_refuses(
        |b| {
            let config = kimmy_core::VectorConfig {
                fields: vec!["text".into()],
                provider: kimmy_core::ProviderConfig::Byo {},
                dim: 4,
                metric: Default::default(),
                document_prefix: None,
                query_prefix: None,
                chunk: Default::default(),
            };
            b.configure_vectors("shop", "orders", config).unwrap().vector_changed.unwrap()
        },
        |standing| standing.vector.is_some(),
    );
}

/// F18's boundary: what the drop ended is granted. A definition of the refused life stamped
/// at or before the later of the collection's tombstone and its database's is the ended
/// life's, history by entries too, and the page grants its entry: here, an index made after
/// the collection's drop and before its database's.
#[test]
fn a_whole_page_grants_a_refused_lifes_definition_its_databases_later_drop_ended() {
    let (a, _da) = engine();
    let (b, _db) = engine();
    a.create_collection("shop", "orders").unwrap();
    a.create_collection("shop", "other").unwrap();
    whole(&b, &a);
    std::thread::sleep(Duration::from_millis(2));
    assert!(a.drop_collection("shop", "orders").unwrap());
    std::thread::sleep(Duration::from_millis(2));
    let made = b.create_index("shop", "orders", field(), false, None).unwrap().created.unwrap();
    std::thread::sleep(Duration::from_millis(2));
    assert!(a.drop_database("shop").unwrap());
    a.finish_purges_now().unwrap();

    whole(&a, &b);
    assert!(a.get_collection("shop", "orders").is_err(), "premise: A refused B's life");
    assert!(
        a.witnessed_vector().unwrap().get(made.origin()) >= made.hlc,
        "the page withheld a definition the database's drop ended"
    );
    assert!(a.witnessed_vector().unwrap().covers(&b.version_vector().unwrap()));
}

/// And a definition in the drop's own `Hlc`, from a node that sorts above the dropper's: the
/// tie is the drop's (ADR-236 item 2), so the page grants it.
#[test]
fn a_whole_page_grants_a_refused_lifes_definition_in_the_drops_own_hlc() {
    let (a, _da) = engine();
    let (b, _db) = engine();
    a.create_collection("shop", "orders").unwrap();
    whole(&b, &a);
    std::thread::sleep(Duration::from_millis(2));
    assert!(a.drop_collection("shop", "orders").unwrap());
    a.finish_purges_now().unwrap();
    let dropped = a.collection_dropped_at(CollectionId::derive("shop", "orders")).unwrap().unwrap();
    std::thread::sleep(Duration::from_millis(2));
    b.create_index("shop", "orders", field(), false, None).unwrap();
    // The index's stamp moved into the drop's own `Hlc`, as a member whose clock tied with
    // the dropper's would have made it.
    let mut meta = b.get_collection("shop", "orders").unwrap();
    let tied = kimmy_core::Stamp::new(dropped.hlc, b.node_id(), b.epoch());
    meta.indexes[0].created = Some(tied);
    let txn = b.begin_write(crate::WriterHolder::Ddl).unwrap();
    Engine::put_collection_meta(&txn, &meta).unwrap();
    txn.commit().unwrap();
    assert!(b.version_vector().unwrap().get(b.origin()) > tied.hlc, "premise: named, and below");

    whole(&a, &b);
    assert!(a.get_collection("shop", "orders").is_err(), "premise: A refused B's life");
    assert!(
        a.witnessed_vector().unwrap().covers(&b.version_vector().unwrap()),
        "the page withheld a definition in the drop's own Hlc"
    );
}

/// F4. A drop this member ignores (its own life is newer) is now appended and published,
/// and a collection stream open on the live collection takes it as the collection's drop:
/// `Invalidate{CollectionDropped}` for a collection that stands, holding its documents.
/// Before ADR-236 the ignored drop was neither appended nor published.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn finding_f4_a_relayed_ignored_drop_ends_a_stream_on_the_live_collection() {
    let (c, _dc) = engine();
    let (m, _dm) = engine();
    c.create_collection("shop", "orders").unwrap();
    assert!(c.drop_collection("shop", "orders").unwrap());
    std::thread::sleep(Duration::from_millis(2));
    let live = m.create_collection("shop", "orders").unwrap();
    m.insert(&live, doc! { "_id": 1i64 }).unwrap();
    let mut stream = m.watch(WatchScope::Collection(live.id), WatchOptions::default()).unwrap();
    round(&m, &c);
    let standing = m.get_collection("shop", "orders").expect("premise: the drop is ignored");
    assert_eq!(standing.created, live.created, "premise: the same life");
    m.insert(&live, doc! { "_id": 2i64 }).unwrap();
    loop {
        let heard = tokio::time::timeout(Duration::from_secs(2), stream.next(&m))
            .await
            .expect("the stream answered");
        match heard {
            Some(ChangeEvent::Change { entry, .. }) if entry.kind.is_document() => break,
            Some(ChangeEvent::Change { .. }) => continue,
            other => panic!("a stream on a live collection ended: {other:?}"),
        }
    }
}
