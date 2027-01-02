//! Whether a member writes the version that an expiry ended (ADR-335), and what the member that made an expiry tells the others.

use bson::doc;
use kimmy_core::{DocId, MergePolicy, OpKind, OplogEntry};

use crate::expiry_form_tests::{Set, engine};
use crate::out_loss_record_tests::of_kind;
use crate::{Candidates, CollectionMeta, Engine, WriterHolder, codec, tables};

const POLICIES: [MergePolicy; 2] = [MergePolicy::Document, MergePolicy::Field];

struct Member {
    engine: Engine,
    coll: CollectionMeta,
    dir: tempfile::TempDir,
}

impl Member {
    /// A member with the collection, which expires its documents by the date in `at`.
    fn new(policy: MergePolicy, from: Option<&Member>) -> Self {
        let (engine, dir) = engine();
        let coll = match from {
            None => {
                engine.create_collection_with_policy("shop", "orders", policy, None).unwrap();
                let by = vec![kimmy_core::IndexField::ascending("at")];
                let name = Some("by_age".into());
                let of = Default::default();
                engine
                    .create_index_with("shop", "orders", by, false, of, name, Some(1), None)
                    .unwrap();
                engine.get_collection("shop", "orders").unwrap()
            }
            Some(from) => {
                let page = from.engine.snapshot_page(None, None).unwrap();
                let progress = &mut crate::SnapshotProgress::whole_database();
                engine.apply_snapshot_page(from.engine.node_id(), progress, &page).unwrap();
                engine.get_collection("shop", "orders").unwrap()
            }
        };
        engine.name_expired_versions(true);
        Self { engine, coll, dir }
    }

    fn takes(&self, entries: &[&OplogEntry]) {
        for entry in entries {
            self.engine.apply_batch(std::slice::from_ref(entry)).unwrap();
        }
    }

    fn expires(&self) {
        pause();
        let index = &self.coll.indexes[0];
        let outcome = self.engine.expire_documents(&self.coll, index, 10_000_000).unwrap();
        assert_eq!(outcome.deleted, 1);
    }

    fn doc(&self) -> Option<bson::Document> {
        self.engine.get(&self.coll, &DocId::Int64(1)).unwrap()
    }

    fn last(&self, kind: OpKind) -> OplogEntry {
        of_kind(&self.engine, kind).pop().unwrap()
    }

    /// The store as it is after the process has ended and another one has opened it.
    fn starts_again(self) -> Self {
        let Self { engine, dir, .. } = self;
        drop(engine);
        let engine = Engine::open(&dir.path().join("kimmy.redb")).unwrap();
        let coll = engine.get_collection("shop", "orders").unwrap();
        Self { engine, coll, dir }
    }
}

fn pause() {
    std::thread::sleep(std::time::Duration::from_millis(3));
}

fn order(text: &str) -> bson::Document {
    doc! { "_id": 1i64, "text": text, "at": bson::DateTime::from_millis(1_000) }
}

/// The TTL pass writes the version it ended where the members have agreed on it, and a newer version that arrives after it
/// stands. Where they have not it writes the delete of an older build, which ends what it had not seen.
#[test]
fn an_expiry_names_the_version_it_ended_once_every_member_can_read_it() {
    for policy in POLICIES {
        for named in [true, false] {
            let a = Member::new(policy, None);
            a.engine.insert(&a.coll, order("v1")).unwrap();
            let b = Member::new(policy, Some(&a));
            pause();
            b.engine.replace(&b.coll, &DocId::Int64(1), order("v2"), false).unwrap();
            a.engine.name_expired_versions(named);
            a.expires();
            assert!(a.doc().is_none());
            let expiry = a.last(OpKind::Delete);
            let saw = a.last(OpKind::Insert).stamp;
            match policy {
                MergePolicy::Document => {
                    assert_eq!(expiry.place().expired_version(), named.then_some(saw));
                    assert_eq!(expiry.meta.is_some(), named);
                }
                MergePolicy::Field => {
                    let state = crate::field_write::load(expiry.meta.as_deref()).unwrap();
                    assert_eq!(state.has_expiry(), named);
                }
            }
            a.takes(&[&b.last(OpKind::Replace)]);
            b.takes(&[&expiry]);
            for member in [&a, &b] {
                let stands = member.doc().map(|doc| doc.get_str("text").unwrap().to_string());
                assert_eq!(stands.as_deref(), named.then_some("v2"), "{policy:?}");
            }
        }
    }
}

/// A store starts with the answer it was closed with. A restore starts without one: its epoch is new.
#[test]
fn a_store_starts_with_its_answer() {
    let m = Member::new(MergePolicy::Document, None);
    let names = |m: &Member| m.engine.names_expired_versions();
    m.engine.name_expired_versions(true);
    let m = m.starts_again();
    assert!(!names(&m), "never written");
    m.engine.name_expired_versions(true);
    m.engine.persist_names_expired_versions().unwrap();
    let mut backup = Vec::new();
    m.engine.backup_to(&mut backup, crate::WalkScope::Request).unwrap();
    let m = m.starts_again().starts_again();
    assert!(names(&m));
    m.engine.name_expired_versions(false);
    m.engine.persist_names_expired_versions().unwrap();
    let m = m.starts_again();
    assert!(!names(&m), "written as no");

    let restored = m.dir.path().join("restored.redb");
    crate::backup::restore(&restored, &mut backup.as_slice()).unwrap();
    assert!(
        !Engine::open(&restored).unwrap().names_expired_versions(),
        "a new epoch has no answer"
    );
}

fn set(m: &Member, field: &'static str, value: i64) -> OplogEntry {
    pause();
    m.engine.modify_where(&m.coll, &Candidates::Scan, &Set(field, value), None).unwrap();
    m.last(OpKind::Replace)
}

/// A member that has the document from a page, made again after it expired, has no entry of the expiry. A late write to the old
/// life wakes that there without what the expiry had seen of it. The member that made the expiry has the entry, takes the rest
/// from there, and tells the others, once: then all hold the same.
#[test]
fn the_member_that_made_an_expiry_tells_the_others_what_a_page_left_out() {
    let a = Member::new(MergePolicy::Field, None);
    let b = Member::new(MergePolicy::Field, Some(&a));
    let c = Member::new(MergePolicy::Field, Some(&a));
    a.engine.insert(&a.coll, order("v1")).unwrap();
    let first = a.last(OpKind::Insert);
    b.takes(&[&first]);
    let seen = set(&a, "seen", 1);
    let unseen = set(&b, "unseen", 2);
    a.expires();
    let expiry = a.last(OpKind::Delete);
    c.takes(&[&first, &seen, &expiry]);
    pause();
    c.engine.insert(&c.coll, order("again")).unwrap();
    let again = c.last(OpKind::Insert);

    // `d` starts from a page of `c`, and `e` hears of all by entries
    let d = Member::new(MergePolicy::Field, Some(&c));
    let e = Member::new(MergePolicy::Field, Some(&b));
    let lacks = |m: &Member| {
        let doc = m.doc().unwrap();
        (
            doc.get_str("text").unwrap().to_string(),
            doc.get_i64("seen").ok(),
            doc.get_i64("unseen").ok(),
        )
    };
    e.takes(&[&first, &seen, &expiry, &again, &unseen]);
    assert_eq!(lacks(&e), ("again".into(), Some(1), Some(2)), "from the entry of the expiry");
    d.takes(&[&unseen]);
    assert_eq!(lacks(&d), ("again".into(), None, Some(2)), "premise: it has not got that");

    let told = |m: &Member| of_kind(&m.engine, OpKind::Replace).len();
    let before = told(&a);
    a.takes(&[&again, &unseen]);
    assert_eq!((lacks(&a), told(&a)), (lacks(&e), before + 2), "the write it took, and its own");
    a.takes(&[&again, &unseen]);
    assert_eq!(told(&a), before + 2, "once");
    let own = a.last(OpKind::Replace);
    assert_eq!(own.stamp.node, a.engine.node_id());
    let digest = |m: &Member| m.engine.digest_row(m.coll.id).unwrap().unwrap().digest;
    for member in [&b, &c, &d, &e] {
        let count = told(member);
        member.takes(&[&first, &seen, &expiry, &again, &unseen, &own]);
        assert_eq!(lacks(member), lacks(&a));
        assert_eq!(digest(member), digest(&a));
        assert!(of_kind(&member.engine, OpKind::Replace).len() <= count + 3, "they send none");
        assert_eq!(of_kind(&member.engine, OpKind::Replace).last(), Some(&own));
    }
}

/// One whole-document pull of `into` from `from`, of the whole database or as the document repair makes it.
fn pulls(into: &Member, from: &Member, repairs: bool) {
    let page = from.engine.snapshot_page(None, repairs.then_some(from.coll.id)).unwrap();
    let mut progress = match repairs {
        true => crate::SnapshotProgress::of_collection_converging(
            from.coll.id,
            kimmy_core::VersionVector::new(),
        ),
        false => crate::SnapshotProgress::whole_database(),
    };
    into.engine.apply_snapshot_page(from.engine.node_id(), &mut progress, &page).unwrap();
}

fn digest(m: &Member) -> u128 {
    m.engine.digest_row(m.coll.id).unwrap().unwrap().digest
}

/// A write that the expiry did not see had lost to one that it saw, so the old version is gone. A member that holds the older
/// of the two shows the old version until it hears of the newer one. Whoever has left that version out had seen both: what it
/// says ends the version, by a page and by the document repair, and a repair in the other direction brings nothing back.
#[test]
fn a_version_that_was_left_out_does_not_come_back_from_a_member_that_knew_less() {
    for repairs in [false, true] {
        let a = Member::new(MergePolicy::Field, None);
        let [b, m] = [(); 2].map(|()| Member::new(MergePolicy::Field, Some(&a)));
        let mut first = order("v1");
        first.insert("old", true);
        b.engine.insert(&b.coll, first).unwrap();
        let first = b.last(OpKind::Insert);
        a.takes(&[&first]);
        let beaten = set(&b, "text", 1);
        set(&a, "text", 2);
        a.expires();
        pause();
        a.engine.insert(&a.coll, order("again")).unwrap();
        a.takes(&[&beaten]);
        assert_eq!(a.doc(), Some(order("again")), "both writes of `text` are over");
        m.takes(&[&first, &beaten]);
        let shown = m.doc().unwrap();
        assert!(shown.get_i64("text").unwrap() == 1 && shown.contains_key("old"), "premise");

        pulls(&m, &a, repairs);
        assert_eq!((m.doc(), digest(&m)), (a.doc(), digest(&a)), "repairs {repairs}");
        pulls(&a, &m, true);
        assert_eq!(a.doc(), Some(order("again")));
    }
}

/// A member that made an expiry and the document again takes a page from one that had heard of neither, with a write that the
/// expiry did not see. It takes what it had left out from its own entry of the expiry, as it does when the write comes as an
/// entry: nobody else would tell it.
#[test]
fn a_page_that_wakes_a_version_is_joined_with_what_the_expiry_had_seen() {
    for repairs in [false, true] {
        let a = Member::new(MergePolicy::Field, None);
        let b = Member::new(MergePolicy::Field, Some(&a));
        a.engine.insert(&a.coll, order("v1")).unwrap();
        b.takes(&[&a.last(OpKind::Insert)]);
        set(&a, "seen", 1);
        set(&b, "unseen", 2);
        a.expires();
        pause();
        a.engine.insert(&a.coll, order("again")).unwrap();
        pulls(&a, &b, repairs);
        let doc = a.doc().unwrap();
        let fields = ["seen", "unseen"].map(|field| doc.get_i64(field).ok());
        assert_eq!(fields, [Some(1), Some(2)], "repairs {repairs}");
    }
}

/// The member that made an expiry may find by a page that another one lacks what the expiry had seen, where the page brings
/// nothing new to itself. What it tells then is kept: here it told it before, and that entry has left its log since.
#[test]
fn what_a_member_tells_for_a_page_is_kept_where_the_page_changes_nothing() {
    let a = Member::new(MergePolicy::Field, None);
    let b = Member::new(MergePolicy::Field, Some(&a));
    a.engine.insert(&a.coll, order("v1")).unwrap();
    b.takes(&[&a.last(OpKind::Insert)]);
    set(&a, "seen", 1);
    let unseen = set(&b, "unseen", 2);
    a.expires();
    pause();
    a.engine.insert(&a.coll, order("again")).unwrap();
    let m = Member::new(MergePolicy::Field, Some(&a));
    m.takes(&[&unseen]);
    assert_eq!(m.doc().unwrap().get_i64("seen").ok(), None, "premise: it has not got that");
    a.takes(&[&unseen]);
    let told = a.last(OpKind::Replace);
    assert_eq!(told.stamp.node, a.engine.node_id(), "premise");
    let txn = a.engine.begin_write(WriterHolder::Replication).unwrap();
    let key = codec::oplog_key(&told.stamp);
    assert!(txn.open_table(tables::OPLOG).unwrap().remove(key.as_slice()).unwrap().is_some());
    txn.commit().unwrap();

    let (doc, before) = (a.doc(), digest(&a));
    pulls(&a, &m, true);
    assert_eq!(a.doc(), doc, "premise: the page changes nothing");
    let own = a.last(OpKind::Replace);
    assert!(own.stamp.node == a.engine.node_id() && own.stamp.hlc > told.stamp.hlc);
    assert_ne!(digest(&a), before, "(the state has seen its own entry)");
    m.takes(&[&own]);
    assert_eq!((m.doc(), digest(&m)), (doc, digest(&a)));
}
