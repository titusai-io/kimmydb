//! The side, widened (AS-6, AS-7): lives that end with no delete, and two sets of lives that are both alive.
//!
//! Of two first inserts of one `_id` that did not see each other, the newer wins and the older life is lost, with no
//! delete; an upsert's life is not. A member that held a set of the lost life, or ranked a set of another life below
//! it, kept the wrong set for good. Each world below is delivered to a fresh member B in every order of its facts (the
//! writers' entries of the document and of its vectors), and every order must end alike: a member that ends with the
//! same facts as another holds what it holds.
//!
//! The worlds, with the stamps in the order the writers made them:
//! - **W1.** Lf: a first insert. Lu: an upsert. Lf2: a first insert, newer than Lf, which it ends. N, a set of [Lu]; S,
//!   a set of [Lf] made from an edit of Lf newer than everything else, so S ranks above N.
//! - **W1t.** W1 with S and no N: S must not stand once Lf2 is heard of.
//! - **W2.** W1's lives, with S and X, a set of [Lu, Lf2] made by a member that holds both.
//! - **W3.** Two upserts Lx and Ly, both alive for good: H of [Lx] above R of [Ly]. R stays aside: the side at rest.
//! - **W4.** W1 and W2 together: S, N and X.
//! - **W5.** The delete race of `vector_lives_tests::the_race`, with two sets of L2: N and a newer N2.

use bson::doc;
use kimmy_core::{MergePolicy, OpKind, OplogEntry};
use redb::{ReadableDatabase, ReadableTable};

use crate::vector_lives_tests::{
    Member, a_client_puts, config, everything, later, member, one, orders, own_vector_entries,
    shadow, takes, texts,
};

/// One fact of a world: what a writer sent of the document or of its vectors.
struct Fact {
    name: &'static str,
    entries: Vec<OplogEntry>,
}

/// The entries `m` wrote of the document itself.
fn own_document_entries(m: &Member) -> Vec<OplogEntry> {
    let orders = orders(&m.engine).id;
    everything(&m.engine)
        .into_iter()
        .filter(|e| {
            e.collection == orders && e.kind.is_document() && e.stamp.node == m.engine.node_id()
        })
        .collect()
}

/// The texts of the records `m` holds aside of the document.
fn aside_texts(m: &Member) -> Vec<String> {
    m.engine
        .vector_records_aside(&shadow(&m.engine), &one())
        .unwrap()
        .into_iter()
        .map(|entry| {
            bson::deserialize_from_slice::<kimmy_core::VectorRecord>(entry.body.as_deref().unwrap())
                .unwrap()
                .text
        })
        .collect()
}

/// An upsert that matches nothing: it creates the document as an upsert's life, which a first insert does not end.
struct Upsert(&'static str);

impl crate::ModifySpec for Upsert {
    fn matches(&self, _: &bson::Document) -> kimmy_core::Result<bool> {
        Ok(false)
    }
    fn compare(&self, _: &bson::Document, _: &bson::Document) -> std::cmp::Ordering {
        std::cmp::Ordering::Equal
    }
    fn apply(&self, _: &bson::Document) -> Result<Option<bson::Document>, String> {
        Ok(None)
    }
    fn upsert(&self) -> Option<Result<bson::Document, String>> {
        Some(Ok(doc! { "_id": 1i64, "text": self.0 }))
    }
    fn upsert_effects(
        &self,
        _: &bson::Document,
    ) -> Option<Result<kimmy_core::effects::UpsertEffects, String>> {
        use kimmy_core::merge_state::{Path, Value};
        Some(Ok(kimmy_core::effects::UpsertEffects {
            set: vec![(Path::flat("text").unwrap(), Value::String(self.0.to_owned()))],
            ..Default::default()
        }))
    }
}

/// `m` upserts the document with `text`, as a life of its own.
fn upserts(m: &Member, text: &'static str) {
    let out = m
        .engine
        .find_and_modify(&orders(&m.engine), &crate::Candidates::Scan, &Upsert(text))
        .unwrap();
    assert!(out.upserted.is_some(), "premise: the upsert creates the document: {out:?}");
}

/// Every order of `facts`.
fn orders_of(n: usize) -> Vec<Vec<usize>> {
    fn go(left: &mut Vec<usize>, done: &mut Vec<usize>, out: &mut Vec<Vec<usize>>) {
        if left.is_empty() {
            out.push(done.clone());
            return;
        }
        for i in 0..left.len() {
            let next = left.remove(i);
            done.push(next);
            go(left, done, out);
            done.pop();
            left.insert(i, next);
        }
    }
    let mut out = Vec::new();
    go(&mut (0..n).collect(), &mut Vec::new(), &mut out);
    out
}

/// Deliver `facts` to a fresh member in every order, after `setup` (the collection's definitions and anything every
/// member holds), run `then` on it, and claim it stores `stored` and holds `aside` aside.
fn every_order_ends_with(
    setup: &[OplogEntry],
    facts: &[Fact],
    then: impl Fn(&Member),
    stored: &[&str],
    aside: &[&str],
) {
    for order in orders_of(facts.len()) {
        let b = member();
        takes(&b, setup);
        for &i in &order {
            takes(&b, &facts[i].entries);
        }
        then(&b);
        let names: Vec<&str> = order.iter().map(|&i| facts[i].name).collect();
        assert_eq!(texts(&b.engine), stored, "CLAIM: B stores {stored:?} (order {names:?})");
        assert_eq!(aside_texts(&b), aside, "CLAIM: B holds {aside:?} aside (order {names:?})");
        assert_eq!(
            b.engine.vector_rows_aside(),
            aside.len() as u64,
            "CLAIM: the count reads the side ({names:?})"
        );
    }
}

/// The writers of W1, W2 and W4: each has the collection, and none has heard of another's life.
struct Writers {
    setup: Vec<OplogEntry>,
    lf: Member,
    lu: Member,
    lf2: Member,
    x: Member,
}

fn writers() -> Writers {
    let lf = member();
    lf.engine.create_collection_with_policy("shop", "orders", MergePolicy::Field, None).unwrap();
    lf.engine.configure_vectors("shop", "orders", config()).unwrap();
    let setup: Vec<OplogEntry> =
        everything(&lf.engine).into_iter().filter(|e| e.doc_id.is_none()).collect();
    let (lu, lf2, x) = (member(), member(), member());
    for m in [&lu, &lf2, &x] {
        takes(m, &setup);
    }
    lf.engine.insert(&orders(&lf.engine), doc! { "_id": 1i64, "text": "first" }).unwrap();
    later();
    upserts(&lu, "upserted");
    later();
    lf2.engine.insert(&orders(&lf2.engine), doc! { "_id": 1i64, "text": "second" }).unwrap();
    later();
    // N, of [Lu], made from Lu's write.
    a_client_puts(&lu, ["n zero", "n one"], 0.2);
    // X, of [Lu, Lf2], made by a member that holds both: from Lf2's write, above N.
    takes(&x, &own_document_entries(&lu));
    takes(&x, &own_document_entries(&lf2));
    let read = x.engine.read_source(&orders(&x.engine), &one(), &[]).unwrap().unwrap();
    assert_eq!(read.lives.len(), 2, "premise: X is made from two alive lives: {read:?}");
    a_client_puts(&x, ["x zero", "x one"], 0.4);
    later();
    // S, of [Lf], made from an edit of Lf above everything else.
    lf.engine
        .replace(&orders(&lf.engine), &one(), doc! { "_id": 1i64, "text": "first, edited" }, false)
        .unwrap();
    a_client_puts(&lf, ["s zero", "s one"], 0.6);
    Writers { setup, lf, lu, lf2, x }
}

impl Writers {
    fn states(&self) -> Vec<Fact> {
        vec![
            Fact { name: "Lf", entries: own_document_entries(&self.lf) },
            Fact { name: "Lu", entries: own_document_entries(&self.lu) },
            Fact { name: "Lf2", entries: own_document_entries(&self.lf2) },
        ]
    }
    fn s(&self) -> Fact {
        Fact { name: "S", entries: own_vector_entries(&self.lf) }
    }
    fn n(&self) -> Fact {
        Fact { name: "N", entries: own_vector_entries(&self.lu) }
    }
    fn x(&self) -> Fact {
        Fact { name: "X", entries: own_vector_entries(&self.x) }
    }
}

/// W1, which must pass: N of the upsert's life ranks below S of a first insert that a newer first insert ends with no
/// delete. Every order stores N: S is kept from N by AS-6 until Lf2 ends Lf, and then AS-7 removes S.
#[test]
fn w1_a_set_of_a_life_lost_with_no_delete_gives_way_to_the_set_of_the_life_that_stands() {
    let w = writers();
    let mut facts = w.states();
    facts.push(w.s());
    facts.push(w.n());
    every_order_ends_with(&w.setup, &facts, |_| {}, &["n zero", "n one"], &[]);
}

/// W1t: S alone. Once Lf2 is heard of, S is made from a life that is lost, and no member holds it.
#[test]
fn w1t_a_set_of_a_life_lost_with_no_delete_does_not_stand() {
    let w = writers();
    let mut facts = w.states();
    facts.push(w.s());
    every_order_ends_with(
        &w.setup,
        &facts,
        |b| assert_eq!(live_rows(b), 0, "CLAIM: no row of S is left, and no marker is written"),
        &[],
        &[],
    );
}

/// W2, a pin: X names the upsert's life and the newer first insert, and stands in every order.
#[test]
fn w2_a_set_of_both_standing_lives_stands_in_every_order() {
    let w = writers();
    let mut facts = w.states();
    facts.push(w.s());
    facts.push(w.x());
    every_order_ends_with(&w.setup, &facts, |_| {}, &["x zero", "x one"], &[]);
}

/// W4: S, N and X. X stands; N, whose life X names too, is refused, not kept.
#[test]
fn w4_the_set_that_names_every_standing_life_stands_and_a_subset_is_not_kept() {
    let w = writers();
    let mut facts = w.states();
    facts.push(w.s());
    facts.push(w.n());
    facts.push(w.x());
    every_order_ends_with(&w.setup, &facts, |_| {}, &["x zero", "x one"], &[]);
}

/// The writers of W3: HX and RY each upsert the document, and neither has heard of the other's life. RY's client puts
/// R of [Ly]; then HX edits its life and its client puts H of [Lx], above R.
fn two_upserts() -> (Vec<OplogEntry>, Member, Member) {
    let hx = member();
    hx.engine.create_collection_with_policy("shop", "orders", MergePolicy::Field, None).unwrap();
    hx.engine.configure_vectors("shop", "orders", config()).unwrap();
    let setup: Vec<OplogEntry> =
        everything(&hx.engine).into_iter().filter(|e| e.doc_id.is_none()).collect();
    let ry = member();
    takes(&ry, &setup);
    upserts(&hx, "x");
    later();
    upserts(&ry, "y");
    later();
    a_client_puts(&ry, ["r zero", "r one"], 0.2);
    later();
    hx.engine
        .replace(&orders(&hx.engine), &one(), doc! { "_id": 1i64, "text": "x, edited" }, false)
        .unwrap();
    a_client_puts(&hx, ["h zero", "h one"], 0.6);
    (setup, hx, ry)
}

/// W3: two upserts, both alive for good. H stands and R is kept aside: the side is not empty at rest, and holds one set
/// per list of lives.
#[test]
fn w3_of_two_lives_alive_for_good_the_lower_set_stays_aside() {
    let (setup, hx, ry) = two_upserts();
    let facts = vec![
        Fact { name: "Lx", entries: own_document_entries(&hx) },
        Fact { name: "Ly", entries: own_document_entries(&ry) },
        Fact { name: "H", entries: own_vector_entries(&hx) },
        Fact { name: "R", entries: own_vector_entries(&ry) },
    ];
    every_order_ends_with(&setup, &facts, |_| {}, &["h zero", "h one"], &["r zero", "r one"]);
}

/// A member that holds W3 whole: H stored, R aside.
fn w3_on_a_member() -> Member {
    let (setup, hx, ry) = two_upserts();
    let b = member();
    takes(&b, &setup);
    for entries in [
        own_document_entries(&hx),
        own_document_entries(&ry),
        own_vector_entries(&hx),
        own_vector_entries(&ry),
    ] {
        takes(&b, &entries);
    }
    assert_eq!(texts(&b.engine), ["h zero", "h one"], "premise: H is stored");
    assert_eq!(aside_texts(&b), ["r zero", "r one"], "premise: R is aside");
    b
}

/// W3 at rest: R stays aside, and neither a retention pass nor a write of the document takes it off the side, counts
/// it again, or starts its time aside again.
#[test]
fn w3_the_set_kept_aside_at_rest_is_left_alone_by_a_retention_pass_and_a_write() {
    let b = w3_on_a_member();
    let counts = b.engine.vector_aside_counts();
    assert_eq!(counts.held, 2, "premise: R's two records were held once each");
    let arrivals = crate::vector_aside::arrivals_for_test(&b.engine);
    let policy = crate::RetentionPolicy::new(365 * 86_400, 365 * 86_400);
    b.engine.collect_garbage_at(crate::physical_now_ms() + 10 * 86_400_000, policy).unwrap();
    assert_eq!(b.engine.vector_aside_counts(), counts, "CLAIM: a retention pass counts nothing");
    assert_eq!(
        crate::vector_aside::arrivals_for_test(&b.engine),
        arrivals,
        "CLAIM: R's rows are untouched"
    );
    b.engine
        .replace(&orders(&b.engine), &one(), doc! { "_id": 1i64, "text": "x, again" }, false)
        .unwrap();
    assert_eq!(
        b.engine.vector_aside_counts(),
        counts,
        "CLAIM: a write of the document counts nothing"
    );
    assert_eq!(
        crate::vector_aside::arrivals_for_test(&b.engine),
        arrivals,
        "CLAIM: R's rows are untouched"
    );
    assert_eq!(aside_texts(&b), ["r zero", "r one"], "CLAIM: R is still aside");
}

/// A rewind that restores a set a higher one had displaced aside leaves no copy of it aside: R is stored at the
/// target, HX's edit and H come after it and H displaces R aside, and the rewind to the target stores R again. The
/// rewind removes the copy itself: with the commit's promotion off, nothing else would.
#[test]
fn a_rewind_that_restores_a_displaced_set_leaves_no_copy_of_it_aside() {
    let (setup, hx, ry) = two_upserts();
    let hx_writes = own_document_entries(&hx);
    assert_eq!(hx_writes.len(), 2, "premise: HX's upsert and its edit");
    let b = member();
    takes(&b, &setup);
    takes(&b, &hx_writes[..1]);
    takes(&b, &own_document_entries(&ry));
    let r = own_vector_entries(&ry);
    takes(&b, &r);
    assert_eq!(texts(&b.engine), ["r zero", "r one"], "premise: R is stored");
    // R's own stamp: a loss record this member writes as it takes the entries is stamped by its own clock, later.
    let target = r.iter().map(|e| e.stamp.hlc).max().unwrap();
    takes(&b, &hx_writes[1..]);
    takes(&b, &own_vector_entries(&hx));
    assert_eq!(aside_texts(&b), ["r zero", "r one"], "premise: H displaced R aside");
    let counts = b.engine.vector_aside_counts();
    b.engine.promotion_at_commit_off.store(true, std::sync::atomic::Ordering::Relaxed);
    b.engine.rewind_to(target).unwrap();
    b.engine.promotion_at_commit_off.store(false, std::sync::atomic::Ordering::Relaxed);
    assert_eq!(texts(&b.engine), ["r zero", "r one"], "CLAIM: the rewind stores R");
    assert_eq!(b.engine.vector_aside_counts(), counts, "CLAIM: the copy left uncounted");
    assert!(aside_texts(&b).is_empty(), "CLAIM: no copy of R is left aside");
    assert_eq!(b.engine.vector_rows_aside(), 0, "CLAIM: the count reads the side");
    assert_eq!(crate::vector_aside::documents_aside_for_test(&b.engine), 0);
}

/// One row of the documents aside that does not decode is logged, counted and skipped: it stops neither a write of the
/// document nor a retention pass.
#[test]
fn an_unreadable_row_of_the_documents_aside_is_skipped() {
    let b = w3_on_a_member();
    {
        let db = b.engine.db();
        let txn = db.begin_write().unwrap();
        {
            let mut table = txn.open_table(crate::tables::VECTOR_ASIDE_DOCS).unwrap();
            let keys: Vec<(u64, Vec<u8>)> = table
                .iter()
                .unwrap()
                .map(|row| {
                    let (key, _) = row.unwrap();
                    (key.value().0, key.value().1.to_vec())
                })
                .collect();
            for (parent, key) in keys {
                table.insert((parent, key.as_slice()), b"not bson".as_slice()).unwrap();
            }
        }
        txn.commit().unwrap();
    }
    b.engine
        .replace(&orders(&b.engine), &one(), doc! { "_id": 1i64, "text": "x, again" }, false)
        .unwrap();
    assert!(b.engine.vector_aside_unreadable() > 0, "CLAIM: the row is counted");
    let policy = crate::RetentionPolicy::new(365 * 86_400, 365 * 86_400);
    b.engine.collect_garbage_at(crate::physical_now_ms(), policy).unwrap();
    assert_eq!(texts(&b.engine), ["h zero", "h one"], "CLAIM: H is still stored");
}

/// AS-6 and AS-7 through a snapshot page. B holds H; Q stores R; B takes a whole snapshot of Q, whose page carries R,
/// and keeps it aside. B2 stores S of [Lf]; Q2 holds Lf2's state; B2 takes a whole snapshot of Q2, whose page of the
/// document ends Lf with no delete, and S goes, with no marker.
#[test]
fn as6_and_as7_through_a_snapshot_page() {
    let (setup, hx, ry) = two_upserts();
    let b = member();
    takes(&b, &setup);
    takes(&b, &own_document_entries(&hx));
    takes(&b, &own_document_entries(&ry));
    takes(&b, &own_vector_entries(&hx));
    let q = member();
    takes(&q, &setup);
    takes(&q, &own_document_entries(&hx));
    takes(&q, &own_document_entries(&ry));
    takes(&q, &own_vector_entries(&ry));
    assert_eq!(texts(&q.engine), ["r zero", "r one"], "premise: Q stores R");
    crate::vector_aside_tests::snapshot_into(&b, &q);
    assert_eq!(texts(&b.engine), ["h zero", "h one"], "CLAIM: B stores H");
    assert_eq!(aside_texts(&b), ["r zero", "r one"], "CLAIM: the page's R is kept aside");

    let w = writers();
    let b2 = member();
    takes(&b2, &w.setup);
    takes(&b2, &own_document_entries(&w.lf));
    takes(&b2, &own_document_entries(&w.lu));
    takes(&b2, &w.s().entries);
    assert_eq!(texts(&b2.engine), ["s zero", "s one"], "premise: B2 stores S");
    let q2 = member();
    takes(&q2, &w.setup);
    for m in [&w.lf, &w.lu, &w.lf2] {
        takes(&q2, &own_document_entries(m));
    }
    crate::vector_aside_tests::snapshot_into(&b2, &q2);
    assert!(texts(&b2.engine).is_empty(), "CLAIM: S, of the life Lf2 ended, is gone");
    assert_eq!(live_rows(&b2), 0, "CLAIM: no marker is written");
}

/// A set a higher one displaced aside goes back to the log as the entry that wrote it: N is stored, S displaces it
/// aside, Lf2 ends S's life with no delete, and N is stored again. B's log holds each of N's entries once, as it came,
/// and as applied.
#[test]
fn a_displaced_set_promoted_again_is_in_the_log_once_as_it_came() {
    let w = writers();
    let b = member();
    takes(&b, &w.setup);
    takes(&b, &own_document_entries(&w.lf));
    takes(&b, &own_document_entries(&w.lu));
    let n = w.n().entries;
    takes(&b, &n);
    assert_eq!(texts(&b.engine), ["n zero", "n one"], "premise: N is stored");
    takes(&b, &w.s().entries);
    assert_eq!(aside_texts(&b), ["n zero", "n one"], "premise: S displaced N aside");
    takes(&b, &own_document_entries(&w.lf2));
    assert_eq!(texts(&b.engine), ["n zero", "n one"], "premise: N is stored again");
    let log = everything(&b.engine);
    let txn = b.engine.db().begin_read().unwrap();
    let unapplied = txn.open_table(crate::tables::OPLOG_UNAPPLIED).unwrap();
    for entry in &n {
        let logged: Vec<&OplogEntry> = log.iter().filter(|e| e.stamp == entry.stamp).collect();
        assert_eq!(logged.len(), 1, "CLAIM: the entry is in the log once");
        assert_eq!(logged[0], entry, "CLAIM: the log holds the entry as it came");
        assert!(
            unapplied.get(crate::codec::oplog_key(&entry.stamp).as_slice()).unwrap().is_none(),
            "CLAIM: the entry is applied"
        );
    }
}

/// "Any", pinned: before Lf2 is heard of, X2, which names it and ranks above S, waits aside, and S is served. A rule
/// of "every" would judge X2 by Lu, store it, and put S aside.
#[test]
fn any_a_set_naming_a_life_not_heard_of_waits_aside_though_it_ranks_above_the_set_held() {
    let w = writers();
    let x2 = member();
    takes(&x2, &w.setup);
    takes(&x2, &own_document_entries(&w.lu));
    takes(&x2, &own_document_entries(&w.lf2));
    later();
    x2.engine
        .replace(&orders(&x2.engine), &one(), doc! { "_id": 1i64, "text": "second, edited" }, false)
        .unwrap();
    let read = x2.engine.read_source(&orders(&x2.engine), &one(), &[]).unwrap().unwrap();
    assert_eq!(read.lives.len(), 2, "premise: X2 is made from two alive lives: {read:?}");
    a_client_puts(&x2, ["x2 zero", "x2 one"], 0.8);
    let b = member();
    takes(&b, &w.setup);
    takes(&b, &own_document_entries(&w.lf));
    takes(&b, &own_document_entries(&w.lu));
    takes(&b, &w.s().entries);
    takes(&b, &own_vector_entries(&x2));
    assert_eq!(texts(&b.engine), ["s zero", "s one"], "CLAIM: S is served");
    assert_eq!(aside_texts(&b), ["x2 zero", "x2 one"], "CLAIM: X2 waits aside");
}

/// The live rows of `m`'s vector collection, markers included.
fn live_rows(m: &Member) -> usize {
    let id = shadow(&m.engine).id.0;
    let txn = m.engine.db().begin_read().unwrap();
    let docs = txn.open_table(crate::tables::DOCS).unwrap();
    docs.range((id, [].as_slice())..)
        .unwrap()
        .map(|row| row.unwrap())
        .take_while(|(key, _)| key.value().0 == id)
        .filter(|(_, value)| crate::codec::decode_doc_record(value.value()).unwrap().is_live())
        .count()
}

/// W5: the delete race with two sets of L2. N2 stands in every order, with the cleanup after the delete run at the end.
#[test]
fn w5_of_two_sets_of_the_new_life_the_higher_stands_after_the_race() {
    let crate::vector_lives_tests::Race { a, c, d, .. } = crate::vector_lives_tests::the_race();
    let n = own_vector_entries(&d);
    later();
    a_client_puts(&d, ["n2 zero", "n2 one"], 0.9);
    let n2: Vec<OplogEntry> =
        own_vector_entries(&d).into_iter().filter(|e| !n.contains(e)).collect();
    let base: Vec<OplogEntry> = everything(&a.engine)
        .into_iter()
        .filter(|e| {
            e.doc_id.is_none() || e.kind == OpKind::Insert && e.stamp.node == a.engine.node_id()
        })
        .collect();
    // B holds what every member held before the race: the collection and the first life.
    let first_insert = base.iter().filter(|e| e.doc_id.is_some()).map(|e| e.stamp).min().unwrap();
    let setup: Vec<OplogEntry> =
        base.into_iter().filter(|e| e.doc_id.is_none() || e.stamp == first_insert).collect();
    let a_writes: Vec<OplogEntry> =
        own_document_entries(&a).into_iter().filter(|e| e.stamp != first_insert).collect();
    let delete: Vec<OplogEntry> =
        a_writes.iter().filter(|e| e.kind == OpKind::Delete).cloned().collect();
    let reinsert: Vec<OplogEntry> =
        a_writes.iter().filter(|e| e.kind != OpKind::Delete).cloned().collect();
    let facts = vec![
        Fact { name: "d", entries: delete.clone() },
        Fact { name: "L2", entries: reinsert },
        Fact { name: "edit", entries: own_document_entries(&c) },
        Fact { name: "S", entries: own_vector_entries(&c) },
        Fact { name: "N", entries: n },
        Fact { name: "N2", entries: n2 },
    ];
    let cleanup = |b: &Member| {
        b.engine
            .delete_vectors_a_delete_ends(
                &orders(&b.engine),
                &shadow(&b.engine),
                &one(),
                delete[0].stamp,
            )
            .unwrap();
    };
    every_order_ends_with(&setup, &facts, cleanup, &["n2 zero", "n2 one"], &[]);
}

/// An upsert as [`Upsert`], whose document carries a field that only its own life wrote.
struct UpsertWithOld;

impl crate::ModifySpec for UpsertWithOld {
    fn matches(&self, _: &bson::Document) -> kimmy_core::Result<bool> {
        Ok(false)
    }
    fn compare(&self, _: &bson::Document, _: &bson::Document) -> std::cmp::Ordering {
        std::cmp::Ordering::Equal
    }
    fn apply(&self, _: &bson::Document) -> Result<Option<bson::Document>, String> {
        Ok(None)
    }
    fn upsert(&self) -> Option<Result<bson::Document, String>> {
        Some(Ok(doc! { "_id": 1i64, "text": "x", "old": "gone" }))
    }
    fn upsert_effects(
        &self,
        _: &bson::Document,
    ) -> Option<Result<kimmy_core::effects::UpsertEffects, String>> {
        use kimmy_core::merge_state::{Path, Value};
        Some(Ok(kimmy_core::effects::UpsertEffects {
            set: vec![
                (Path::flat("text").unwrap(), Value::String("x".to_owned())),
                (Path::flat("old").unwrap(), Value::String("gone".to_owned())),
            ],
            ..Default::default()
        }))
    }
}

/// A sweep holds the mark's lock and hands it to its commit, and the commit promotes a record from aside, which owes a
/// mark too. The commit took the lock again, on the thread that held it, and the member never wrote again.
///
/// Two lives of a `field` document stand, the set of the first above the set of the second. A drop learned late ends the
/// first: its sweep thins the document and takes the first's set, and the same commit promotes the second's.
#[test]
fn a_sweeps_commit_that_promotes_a_record_from_aside_marks_under_the_lock_it_holds() {
    let first = member();
    let orders_of_first = || orders(&first.engine);
    first.engine.create_collection_with_policy("shop", "orders", MergePolicy::Field, None).unwrap();
    first.engine.configure_vectors("shop", "orders", config()).unwrap();
    let setup: Vec<OplogEntry> =
        everything(&first.engine).into_iter().filter(|e| e.doc_id.is_none()).collect();
    let (second, dropper, b) = (member(), member(), member());
    for m in [&second, &dropper, &b] {
        takes(m, &setup);
    }
    let none = crate::Candidates::Scan;
    first.engine.find_and_modify(&orders_of_first(), &none, &UpsertWithOld).unwrap();
    later();
    dropper.engine.drop_collection("shop", "orders").unwrap();
    let the_drop = everything(&dropper.engine)
        .into_iter()
        .find(|e| e.kind == OpKind::DropCollection && e.stamp.node == dropper.engine.node_id())
        .unwrap();
    later();
    upserts(&second, "y");
    later();
    a_client_puts(&second, ["r zero", "r one"], 0.2);
    later();
    let edited = doc! { "_id": 1i64, "text": "x", "old": "gone", "new": 1 };
    first.engine.replace(&orders_of_first(), &one(), edited, false).unwrap();
    a_client_puts(&first, ["h zero", "h one"], 0.6);
    for entries in [
        own_document_entries(&first),
        own_document_entries(&second),
        own_vector_entries(&first),
        own_vector_entries(&second),
    ] {
        takes(&b, &entries);
    }
    let read = || b.engine.get(&orders(&b.engine), &one()).unwrap().expect("a document stands");
    assert!(read().contains_key("old"), "premise: both lives stand: {:?}", read());
    assert_eq!(texts(&b.engine), ["h zero", "h one"], "premise: the first's set is stored");
    assert_eq!(aside_texts(&b), ["r zero", "r one"], "premise: the second's set is aside");
    assert_eq!(shadow(&b.engine).mark, Default::default(), "premise: no mark stands");

    let (tx, rx) = std::sync::mpsc::channel();
    let engine = std::sync::Arc::clone(&b.engine);
    std::thread::spawn(move || {
        let _ = tx.send(engine.apply_batch(std::slice::from_ref(&the_drop)).map(|_| ()));
    });
    rx.recv_timeout(std::time::Duration::from_secs(20))
        .expect("CLAIM: the sweep's commit does not wait for the lock its own thread holds")
        .unwrap();
    assert!(!read().contains_key("old"), "the first life ended with the drop: {:?}", read());
    // The drop ended the embedding too, so the vector collection is found by its name.
    let vectors = kimmy_core::vector_meta::shadow_name("orders");
    let marked = b.engine.get_collection("shop", &vectors).unwrap().mark;
    assert!(
        marked.swept.is_some() && marked.applied.is_some(),
        "CLAIM: the set taken and the set promoted each raise their mark: {marked:?}"
    );
}
