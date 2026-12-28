//! A plan is held to what redb says of the same tree, and then made from files that are damaged, half written or changing:
//! it may come out shorter, and never panics, reads outside the file or names a leaf that the sound file does not have.

use std::cell::{Cell, RefCell};
use std::collections::BTreeSet;
use std::sync::atomic::{AtomicBool, Ordering::SeqCst};
use std::time::Duration;

use bson::doc;
use kimmy_core::{CollectionId, IndexField};
use proptest::prelude::*;
use redb::{
    Key as _, ReadableDatabase, ReadableTable as _, ReadableTableMetadata as _, Value as _,
};

use crate::commit_log::in_a_test::{Hooks, with};
use crate::leaf_order::{ANY_PAGE_HOLDS, MOST, Most, Pages, Plan, Planned, plan};
use crate::purge_order::{documents_of, entries_of};
use crate::tables::{DOCS, INDEX_ENTRIES, IndexKey};
use crate::{CollectionMeta, Engine};

type DocKey = (u64, &'static [u8]);
type EntryKey = IndexKey<'static>;
type Ends = (Vec<u8>, Vec<u8>);

/// Sets it at the end of a scope, and at a panic in it: whoever waits for it in a thread ends as well.
pub(crate) struct Over<'a>(pub &'a AtomicBool);

impl Drop for Over<'_> {
    fn drop(&mut self) {
        self.0.store(true, SeqCst);
    }
}

/// Numbers that are the same in every run.
pub(crate) struct Seeded(pub u64);

impl Seeded {
    pub(crate) fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut n = self.0;
        n = (n ^ (n >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        n = (n ^ (n >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        n ^ (n >> 31)
    }

    pub(crate) fn below(&mut self, n: usize) -> usize {
        (self.next() % n.max(1) as u64) as usize
    }
}

pub(crate) fn indexed(e: &Engine, name: &str) -> CollectionMeta {
    e.create_collection("shop", name).unwrap();
    e.create_index("shop", name, vec![IndexField::ascending("f")], false, None).unwrap();
    e.get_collection("shop", name).unwrap()
}

/// `rows` documents in `coll`, and a few in each of `beside` between them. The values of the index are in another order than
/// the documents were written in: its leaves do not lie in the file in the order of its keys.
pub(crate) fn fill(e: &Engine, coll: &CollectionMeta, beside: &[CollectionMeta], rows: usize) {
    for from in (0..rows).step_by(250) {
        let docs = (from..rows.min(from + 250)).map(|i| {
            let f = format!("v{:05}-{}", i * 7919 % rows, "y".repeat(120));
            doc! { "_id": format!("r{i:07}"), "f": f, "pad": "x".repeat(60) }
        });
        e.insert_many(coll, docs.collect()).unwrap();
        for other in beside {
            e.insert(other, doc! { "_id": from as i64, "f": "z" }).unwrap();
        }
    }
}

/// A store with a collection of `rows` rows and others on either side of it in the tree, whichever ids they have. All of it
/// is in the file.
pub(crate) fn a_store(
    rows: usize,
) -> (Engine, CollectionMeta, Vec<CollectionMeta>, tempfile::TempDir) {
    let dir = tempfile::tempdir().unwrap();
    let e = Engine::open(&dir.path().join("kimmy.redb")).unwrap();
    let beside: Vec<_> = (0..4).map(|n| indexed(&e, &format!("beside{n}"))).collect();
    let coll = indexed(&e, "orders");
    fill(&e, &coll, &beside, rows);
    in_the_file(&e);
    (e, coll, beside, dir)
}

/// Everything committed is in the database file, and durable.
pub(crate) fn in_the_file(e: &Engine) {
    let begun = std::time::Instant::now();
    while !e.checkpoint().unwrap() || e.log.checkpoints().file().backlog().flushing {
        assert!(begun.elapsed() < Duration::from_secs(60));
        std::thread::sleep(Duration::from_millis(1));
    }
}

fn of_documents(file: &impl Pages, (from, to): &Ends, most: Most) -> Option<Plan> {
    plan::<DocKey, &'static [u8]>(file, "docs", (from, to), most, &mut || true)
}

fn of_entries(file: &impl Pages, (from, to): &Ends, most: Most) -> Option<Plan> {
    plan::<EntryKey, ()>(file, "index_entries", (from, to), most, &mut || true)
}

/// The file as it was at one time, and what is done to it. It holds whoever reads it to its length, and to a page as long as
/// a page above the leaves may be.
pub(crate) struct Copy {
    bytes: RefCell<Vec<u8>>,
    /// After so many more reads it is changed.
    after: Cell<usize>,
    change: RefCell<Option<Change>>,
    reads: Cell<usize>,
    /// What was read whole, and what was asked for ahead: which read it was, the offset and the length.
    whole: RefCell<Vec<(usize, u64, u64)>>,
    pub(crate) ahead: RefCell<Vec<(u64, u64)>>,
}

type Change = Box<dyn FnOnce(&mut Vec<u8>)>;

impl Copy {
    pub(crate) fn of(e: &Engine) -> Self {
        let file = &**e.log.checkpoints().file();
        let mut bytes = vec![0; Pages::len(file).unwrap() as usize];
        Pages::read(file, 0, &mut bytes).unwrap();
        Self::holding(bytes)
    }

    pub(crate) fn holding(bytes: Vec<u8>) -> Self {
        Self {
            bytes: RefCell::new(bytes),
            after: Cell::default(),
            change: RefCell::default(),
            reads: Cell::default(),
            whole: RefCell::default(),
            ahead: RefCell::default(),
        }
    }

    fn changed_after(bytes: Vec<u8>, reads: usize, change: Change) -> Self {
        let copy = Self::holding(bytes);
        copy.after.set(reads);
        *copy.change.borrow_mut() = Some(change);
        copy
    }
}

impl Pages for Copy {
    fn len(&self) -> Option<u64> {
        Some(self.bytes.borrow().len() as u64)
    }

    fn read(&self, offset: u64, out: &mut [u8]) -> Option<()> {
        self.reads.set(self.reads.get() + 1);
        if self.reads.get() > self.after.get()
            && let Some(change) = self.change.borrow_mut().take()
        {
            change(&mut self.bytes.borrow_mut());
        }
        assert!(out.len() <= 4 << 20, "a page of {} bytes", out.len());
        if out.len() >= 4096 {
            let read = (self.reads.get() - 1, offset, out.len() as u64);
            self.whole.borrow_mut().push(read);
        }
        let from = usize::try_from(offset).ok()?;
        out.copy_from_slice(self.bytes.borrow().get(from..from.checked_add(out.len())?)?);
        Some(())
    }

    fn will_need(&self, offset: u64, len: u64) {
        assert!(offset.checked_add(len).is_some(), "{len} bytes at {offset}");
        assert!(len <= 128 << 10, "one read of {len} bytes");
        self.ahead.borrow_mut().push((offset, len));
    }
}

fn spans_of(plan: &mut Plan, file: &impl Pages) -> Vec<crate::leaf_order::Span> {
    let mut all = Vec::new();
    loop {
        let some = plan.next(file, 1_000, &mut || true);
        assert!(some.iter().map(|s| s.rows).sum::<usize>() <= 1_000);
        if some.is_empty() {
            return all;
        }
        all.extend(some);
    }
}

/// **If this fails after an upgrade of redb, `leaf_order.rs` no longer reads the pages that redb writes.** The layout there
/// has to be read again from redb's source. Until then a purge finds no plan, or a wrong one, which costs it its order and no
/// row.
#[test]
fn a_plan_of_a_whole_table_has_the_leaves_and_the_rows_that_redb_says_the_table_has() {
    let (e, ..) = a_store(3_000);
    let file = &**e.log.checkpoints().file();
    let txn = e.db().begin_read().unwrap();
    let docs = txn.open_table(DOCS).unwrap();
    let entries = txn.open_table(INDEX_ENTRIES).unwrap();
    let everything = |from: Ends, to: Ends| (from.0, to.1);
    let ends = everything(
        documents_of(CollectionId(0)).unwrap(),
        documents_of(CollectionId(u64::MAX - 1)).unwrap(),
    );
    let mut of_docs = of_documents(file, &ends, MOST).expect("a plan of the documents");
    let ends = everything(
        entries_of(CollectionId(0)).unwrap(),
        entries_of(CollectionId(u64::MAX - 1)).unwrap(),
    );
    let mut of_entries = of_entries(file, &ends, MOST).expect("a plan of the index entries");
    for (of, plan, stats, rows) in [
        ("documents", &mut of_docs, docs.stats().unwrap(), docs.len().unwrap()),
        ("index entries", &mut of_entries, entries.stats().unwrap(), entries.len().unwrap()),
    ] {
        assert!(
            stats.tree_height() >= 3,
            "premise: branches over branches, {}",
            stats.tree_height()
        );
        assert_eq!(plan.len() as u64, stats.leaf_pages(), "the leaves of the {of}");
        assert_eq!(plan.goes_on_from(), None);
        let bytes: u64 = plan.lies().iter().map(|(_, len, _)| len).sum();
        assert!(bytes >= stats.stored_bytes(), "the leaves of the {of} are {bytes} bytes long");
        let spans = spans_of(plan, file);
        assert_eq!(spans.iter().map(|s| s.rows as u64).sum::<u64>(), rows, "the rows of the {of}");
    }
}

/// A plan holds every row of its range, each in one span, and nothing else, in the order the leaves have in the file.
#[test]
fn a_plan_of_a_range_has_each_of_its_rows_once() {
    let rows = 3_000;
    let (e, coll, ..) = a_store(rows);
    let file = &**e.log.checkpoints().file();
    let txn = e.db().begin_read().unwrap();
    let entries = txn.open_table(INDEX_ENTRIES).unwrap();
    let ends = entries_of(coll.id).unwrap();
    let mut plan = of_entries(file, &ends, MOST).unwrap();
    let mut seen = BTreeSet::<Vec<u8>>::new();
    let (mut out_of_order, mut last, mut shared) = (0, None, 0);
    for span in spans_of(&mut plan, file) {
        let keys: Vec<Vec<u8>> = entries
            .range(crate::purge_order::within::<EntryKey>(&span, &ends).unwrap())
            .unwrap()
            .map(|row| EntryKey::as_bytes(&row.unwrap().0.value()).to_vec())
            .collect();
        // The first and the last leaf hold rows of the collections beside it as well.
        shared += usize::from(keys.len() != span.rows);
        assert!((1..=span.rows).contains(&keys.len()), "{span:?}");
        let first = Some(keys[0].clone());
        out_of_order += usize::from(first < last);
        last = first;
        for key in keys {
            assert_eq!(EntryKey::from_bytes(&key).0, coll.id.0, "a row of another collection");
            assert!(seen.insert(key), "a row in two spans");
        }
    }
    assert_eq!(seen.len(), rows, "every entry is in a span");
    assert!(shared <= 2, "{shared} spans hold other rows than their leaf");
    assert!(out_of_order > 20, "{out_of_order}: the leaves came in the order of their keys");
    let lies = plan.lies();
    assert!(lies.is_sorted() && lies.windows(2).all(|two| two[0].0 + two[0].1 <= two[1].0));

    // What is not there has no leaves, and a range that is upside down has no plan.
    let (from, to) = (&ends.0, &ends.1);
    let none = crate::leaf_order::plan::<EntryKey, ()>(file, "no", (from, to), MOST, &mut || true);
    assert_eq!(none.unwrap().len(), 0);
    assert!(of_entries(file, &(to.clone(), from.clone()), MOST).is_none());
    assert!(of_entries(file, &(from.clone(), from.clone()), MOST).is_none());
}

/// A plan is no larger than it may be, by its leaves or by its keys, and the ones after it go on where it ends.
#[test]
fn a_range_of_any_size_is_planned_in_parts() {
    let (e, coll, ..) = a_store(3_000);
    let file = &**e.log.checkpoints().file();
    let (from, to) = entries_of(coll.id).unwrap();
    let whole = of_entries(file, &(from.clone(), to.clone()), MOST).unwrap();
    let longest = whole.keys().iter().map(Vec::len).max().unwrap();
    for most in [
        Most { leaves: 1, ..MOST },
        Most { leaves: 17, ..MOST },
        Most { keys: 1, ..MOST },
        Most { keys: 5_000, ..MOST },
        Most { leaves: 40, keys: 5_000, bytes: 100_000 },
        Most { bytes: 1, ..MOST },
        Most { bytes: 60_000, ..MOST },
    ] {
        let (mut from, mut keys, mut lies) = (from.clone(), Vec::new(), Vec::new());
        loop {
            let part = of_entries(file, &(from, to.clone()), most).unwrap();
            assert!((1..=most.leaves).contains(&part.len()), "{most:?}: {}", part.len());
            let bytes: usize = part.keys().iter().map(Vec::len).sum();
            assert!(bytes < most.keys + longest, "{most:?}: {bytes} bytes of keys");
            keys.extend_from_slice(part.keys());
            lies.extend(part.lies().into_iter().map(|(at, len, _)| (at, len)));
            match part.goes_on_from() {
                Some(next) => from = next,
                None => break,
            }
        }
        assert_eq!(keys, whole.keys(), "{most:?}");
        lies.sort_unstable();
        let all: Vec<_> = whole.lies().into_iter().map(|(at, len, _)| (at, len)).collect();
        assert_eq!(lies, all, "{most:?}");
    }
    let none = Most { leaves: 0, ..MOST };
    assert!(of_entries(file, &(from, to), none).is_none(), "not even the first one");
}

/// What `go_on` refuses ends it, and nothing is read after that.
#[test]
fn a_stop_ends_the_plan_and_what_it_reads_ahead() {
    let (e, coll, ..) = a_store(3_000);
    let copy = Copy::of(&e);
    let (from, to) = entries_of(coll.id).unwrap();
    let asked = |n: usize| {
        let (mut left, mut reads_then) = (n, 0);
        let mut go_on = || {
            reads_then = copy.reads.get();
            left = left.saturating_sub(1);
            left > 0
        };
        let plan = plan::<EntryKey, ()>(&copy, "index_entries", (&from, &to), MOST, &mut go_on);
        (plan.map(|plan| plan.len()), left, reads_then)
    };
    let (whole, left, _) = asked(1_000_000);
    let questions = 1_000_000 - left;
    assert!(questions >= 4, "{questions} questions for {whole:?} leaves");
    assert_eq!(asked(1).0, None);
    for n in 1..questions {
        let (leaves, _, reads_then) = asked(n);
        assert!(leaves <= whole, "stopped at {n} of {questions}: {leaves:?}");
        assert_eq!(copy.reads.get(), reads_then, "stopped at {n}: it read on");
    }
    // And between the leaves of a plan that was made.
    let mut plan = of_entries(&copy, &(from, to), MOST).unwrap();
    let before = copy.reads.get();
    assert!(plan.next(&copy, 1_000, &mut || false).is_empty());
    assert_eq!(copy.reads.get(), before);
}

#[test]
#[cfg(debug_assertions)]
#[should_panic(expected = "the writer is held")]
fn a_plan_is_not_made_by_whoever_holds_the_writer() {
    let (e, coll, ..) = a_store(300);
    let _txn = e.begin_write(crate::engine::WriterHolder::Drop).unwrap();
    of_documents(&**e.log.checkpoints().file(), &documents_of(coll.id).unwrap(), MOST);
}

/// Damage of every kind, before the plan and while it is made: pages with other bytes, zeroed ones, ones that another page
/// was written over, a file that was cut off or ends within a page.
fn a_damage(seed: u64) -> Change {
    Box::new(move |file: &mut Vec<u8>| {
        let mut n = Seeded(seed);
        let pages = file.len() / 4096;
        match n.below(5) {
            0 => {
                for _ in 0..1 + n.below(40) {
                    let at = n.below(file.len());
                    file[at] ^= 1 << n.below(8);
                }
            }
            1 => {
                for _ in 0..1 + n.below(pages / 4) {
                    let at = n.below(pages) * 4096;
                    file[at..at + 4096].fill([0, 0xff][n.below(2)]);
                }
            }
            2 => {
                for _ in 0..1 + n.below(pages / 4) {
                    let (from, to) = (n.below(pages) * 4096, n.below(pages) * 4096);
                    file.copy_within(from..from + 4096, to);
                }
            }
            3 => file.truncate(n.below(file.len())),
            // The first bytes of many pages, which say what they are and how much they hold.
            _ => {
                for page in 0..pages {
                    if n.below(3) == 0 {
                        let at = page * 4096 + n.below(200);
                        let bytes = n.next().to_le_bytes();
                        let len = 1 + n.below(8);
                        file[at..at + len].copy_from_slice(&bytes[..len]);
                    }
                }
            }
        }
    })
}

/// The header is what says where the tree is, and has two of them: a damage that makes it name the older one gives a plan
/// of that.
fn with_the_header_of(sound: &[u8], damage: Change) -> Change {
    let header = sound[..320].to_vec();
    Box::new(move |file| {
        damage(file);
        let kept = header.len().min(file.len());
        file[..kept].copy_from_slice(&header[..kept]);
    })
}

/// Where a plan of a file that is damaged while it is made ends: it is always the first leaves of the sound one.
struct Sound {
    file: Vec<u8>,
    ends: Ends,
    keys: Vec<Vec<u8>>,
    /// In the order of the keys.
    lies: Vec<(u64, u64, usize)>,
    /// Which reads of the plan were of whole pages, and of which.
    pages: Vec<(usize, u64, u64)>,
    reads: usize,
    /// The first read of a page after some leaves were found.
    found_from: usize,
}

impl Sound {
    fn of(e: &Engine, coll: &CollectionMeta) -> Self {
        let copy = Copy::of(e);
        let ends = entries_of(coll.id).unwrap();
        let plan = of_entries(&copy, &ends, MOST).unwrap();
        let mut lies = plan.lies();
        lies.sort_unstable_by_key(|&(.., nth)| nth);
        let (pages, reads) = (copy.whole.take(), copy.reads.get());
        // A read that is not of a page is one of the leaves', which are brought in once a page has named them.
        let named = (pages[0].0..reads).find(|n| pages.iter().all(|page| page.0 != *n)).unwrap();
        let (file, keys) = (copy.bytes.into_inner(), plan.keys().to_vec());
        Self { file, ends, keys, lies, pages, reads, found_from: named }
    }

    /// How many leaves the plan has if the file is changed after so many of its reads.
    fn changed_after(&self, reads: usize, change: Change, what: &str) -> Option<usize> {
        let copy = Copy::changed_after(self.file.clone(), reads, change);
        let mut plan = of_entries(&copy, &self.ends, MOST)?;
        let n = plan.len();
        assert_eq!(plan.keys(), &self.keys[..n], "{what}");
        let mut lies = plan.lies();
        lies.sort_unstable_by_key(|&(.., nth)| nth);
        assert_eq!(lies, self.lies[..n], "{what}");
        spans_of(&mut plan, &copy);
        Some(n)
    }
}

/// Every page that a plan reads is damaged in turn, in every way, just before it is read. Before the first leaf is found
/// that leaves no plan, and after it the leaves that were found until then. A page that it does not read changes nothing.
#[test]
fn a_damaged_page_ends_the_plan_where_it_is() {
    let (e, coll, ..) = a_store(6_000);
    let sound = Sound::of(&e, &coll);
    let first_read = |page: &(usize, u64, u64)| {
        let first = sound.pages.iter().find(|read| read.1 == page.1).unwrap();
        first.0 == page.0
    };
    let later: Vec<_> = sound.pages.iter().filter(|page| page.0 > sound.found_from).collect();
    assert!(later.len() >= 2, "premise: branches after the first: {later:?}");
    assert!(sound.pages.iter().any(|page| page.0 < sound.found_from), "premise: and some before");
    let mut found = 0;
    for page in sound.pages.iter().filter(|page| first_read(page)) {
        let (nth, at, len) = *page;
        let (from, to) = (at as usize, (at + len) as usize);
        let other = sound.lies.last().unwrap().0 as usize;
        assert_ne!(other, from, "premise: a page of another place");
        let damages: [(&str, Change); 5] = [
            ("zeroes", Box::new(move |file| file[from..to].fill(0))),
            ("ones", Box::new(move |file| file[from..to].fill(0xff))),
            ("another kind", Box::new(move |file| file[from] ^= 1)),
            ("another page", Box::new(move |file| file.copy_within(other..other + 4096, from))),
            ("cut off", Box::new(move |file| file.truncate(from + 100))),
        ];
        let mut leaves = Vec::new();
        for (what, damage) in damages {
            leaves.push(sound.changed_after(nth, damage, &format!("read {nth}: {what}")));
        }
        assert!(leaves.iter().all(|n| *n == leaves[0]), "read {nth}: {leaves:?}");
        if nth < sound.found_from {
            assert_eq!(leaves[0], None, "read {nth}");
            continue;
        }
        // The pages over the leaves are read in the order of the keys: each later one finds more.
        let n = leaves[0].unwrap_or_else(|| panic!("read {nth}: no plan"));
        assert!(found <= n && 0 < n && n < sound.keys.len(), "read {nth}: {n} after {found}");
        found = n;
    }
    let read: BTreeSet<u64> = sound.pages.iter().map(|page| page.1).collect();
    let mut leaves = sound.lies.iter().filter(|leaf| !read.contains(&leaf.0));
    let &(at, len, _) = leaves.next().unwrap();
    let damage = Box::new(move |file: &mut Vec<u8>| {
        file[at as usize..(at + len) as usize].fill(0);
    });
    assert_eq!(sound.changed_after(0, damage, "a leaf"), Some(sound.keys.len()));
}

/// The same for damage of any kind and size, at any time.
#[test]
fn a_damaged_file_gives_the_first_leaves_of_the_plan() {
    let (e, coll, ..) = a_store(3_000);
    let sound = Sound::of(&e, &coll);
    for seed in 0..600 {
        let damage = with_the_header_of(&sound.file, a_damage(seed));
        let after = Seeded(!seed).below(sound.reads * 5 / 4);
        sound.changed_after(after, damage, &format!("seed {seed}"));
    }
}

/// Documents of some hundred kilobytes have a leaf each, of up to a megabyte. What is asked for ahead is counted in bytes, and
/// so are the leaves of a chunk: neither has to be in the file cache for longer than the purger needs to come to it.
#[test]
fn large_leaves_are_read_ahead_by_their_bytes() {
    crate::capture::equivalence::not_in_this_test();
    const MIB: u64 = 1 << 20;
    let dir = tempfile::tempdir().unwrap();
    let e = Engine::open(&dir.path().join("kimmy.redb")).unwrap();
    let coll = indexed(&e, "orders");
    let rows = 120;
    for i in 0..rows {
        e.insert(&coll, doc! { "_id": i, "f": i, "pad": "x".repeat(300_000) }).unwrap();
    }
    in_the_file(&e);
    let ends = documents_of(coll.id).unwrap();
    let copy = Copy::of(&e);
    let mut plan = of_documents(&copy, &ends, MOST).unwrap();
    let all: u64 = plan.lies().iter().map(|leaf| leaf.1).sum();
    assert_eq!(all, plan.bytes());
    assert!(all > 30 * MIB && plan.len() < 1_024, "premise: {} leaves of {all} bytes", plan.len());
    copy.ahead.take();
    let asked = || copy.ahead.borrow().iter().map(|read| read.1).sum::<u64>();
    let (mut spans, mut at_last_question, mut most) = (0, 0, 0);
    let (mut before, mut purged) = (0, 0);
    loop {
        let some = plan.next(&copy, 1_000, &mut || {
            most = most.max(asked() - at_last_question);
            at_last_question = asked();
            true
        });
        if some.is_empty() {
            break;
        }
        // All leaves of this store are as long as the first one.
        let bytes = some.len() as u64 * plan.lies()[0].1;
        assert!(bytes <= 8 * MIB, "a chunk of {bytes} bytes");
        assert!(asked() - before <= 8 * MIB, "{} bytes for one chunk", asked() - before);
        (before, purged) = (asked(), purged + bytes);
        assert!(before <= purged + 8 * MIB, "{before} bytes asked for, and {purged} purged");
        spans += some.len();
    }
    assert!((1..=MIB).contains(&most), "{most} bytes between two questions");
    assert_eq!((asked(), spans), (all, plan.len()), "each leaf is asked for once");

    // One leaf that is longer than all of that, and a stop in the middle of it.
    let one = (vec![0; 9], vec![0; 10]);
    let lies = vec![(0, 100 * MIB, 0)];
    let mut plan = Plan::of_anything(one.clone(), vec![one.1.clone()], lies.clone());
    copy.ahead.take();
    plan.next(&copy, 1_000, &mut || true);
    assert_eq!(asked(), 8 * MIB);
    let mut plan = Plan::of_anything(one.clone(), vec![one.1], lies);
    copy.ahead.take();
    let mut left = 4;
    plan.next(&copy, 1_000, &mut || {
        left -= 1;
        left > 0
    });
    assert_eq!(asked(), 3 * MIB);

    // The purge of it takes a plan, though it has few leaves, and all of its rows.
    assert!(e.drop_collection("shop", "orders").unwrap());
    let mut order = crate::purge_order::InFileOrder::default();
    let (mut removed, mut planned) = (0, 0);
    loop {
        let chunk = e.purge_step(coll.id, &mut order).unwrap();
        planned += usize::from(order.planned() > 0);
        removed += chunk.rows;
        if chunk.last {
            break;
        }
    }
    assert!(planned >= 4, "{planned} chunks of a plan");
    assert_eq!((removed, e.rows_under(coll.id).unwrap()), (rows as usize * 2, 0));
}

/// The checksums keep nonsense away from the rest of the reader. Without them it has to read nonsense, and to come to an end
/// with it: every length and every offset is checked by itself.
#[test]
fn pages_of_nonsense_are_read_without_a_panic() {
    let (e, coll, ..) = a_store(1_000);
    let sound = Copy::of(&e).bytes.into_inner();
    ANY_PAGE_HOLDS.set(true);
    let mut plans = 0;
    for seed in 0..3_000 {
        let after = Seeded(!seed).below(60);
        for (table, ends) in [entries_of(coll.id), documents_of(coll.id)].into_iter().enumerate() {
            let copy = Copy::changed_after(sound.clone(), after, a_damage(seed));
            let make = [of_entries, of_documents][table];
            let Some(mut plan) = make(&copy, &ends.unwrap(), MOST) else { continue };
            plans += 1;
            assert!(plan.len() <= MOST.leaves);
            for span in spans_of(&mut plan, &copy) {
                assert!(span.rows <= 1_000);
            }
        }
    }
    ANY_PAGE_HOLDS.set(false);
    assert!(plans > 1_000, "{plans}");
}

/// The pages of a checkpoint are in memory until the disk has them, and reach the file a piece at a time. redb reads through
/// that, and so does a plan: it is of the tree the checkpoint made, all the while. The file on the disk alone has its header
/// before it has its pages.
#[test]
fn a_checkpoint_that_is_not_on_the_disk_yet_is_read_whole() {
    let shape = Some(crate::wal::Shape::default());
    let hooks = Hooks { seeks: Some(Duration::from_millis(100)), shape, ..Default::default() };
    with(hooks, || {
        let (e, coll, _, dir) = a_store(1_000);
        let file = &**e.log.checkpoints().file();
        let ends = documents_of(coll.id).unwrap();
        let before = of_documents(file, &ends, MOST).unwrap();
        for from in (0..6_000).step_by(500) {
            let docs = (from..from + 500).map(|i| {
                doc! { "_id": format!("s{i:07}"), "f": format!("w{i}"), "pad": "p".repeat(900) }
            });
            e.insert_many(&coll, docs.collect()).unwrap();
        }
        let flushing = || file.backlog().flushing;
        let whole = |plan: Option<Plan>| plan.is_some_and(|plan| plan.goes_on_from().is_none());
        let old =
            |plan: &Option<Plan>| plan.as_ref().is_some_and(|plan| plan.keys() == before.keys());
        let (mut plans, mut not_on_disk) = (0, 0);
        std::thread::scope(|threads| {
            let made = threads.spawn(|| while !e.checkpoint().unwrap() {});
            while !made.is_finished() {
                let now = of_documents(file, &ends, MOST);
                if !flushing() || old(&now) {
                    continue;
                }
                let mut plan = now.expect("a plan of the checkpoint");
                assert_eq!(plan.goes_on_from(), None);
                let rows: usize = spans_of(&mut plan, file).iter().map(|s| s.rows).sum();
                assert!((7_000..7_100).contains(&rows), "{rows} rows in the leaves");
                let disk = Copy::holding(std::fs::read(dir.path().join("kimmy.redb")).unwrap());
                let on_disk = of_documents(&disk, &ends, MOST);
                if flushing() {
                    plans += 1;
                    not_on_disk += usize::from(old(&on_disk) || !whole(on_disk));
                }
            }
        });
        println!("{plans} plans, {not_on_disk} of them of what the disk did not have");
        assert!(not_on_disk > 3, "premise: {not_on_disk} of {plans} plans");
    });
}

/// Plans of rows that nobody changes, while others write and checkpoints give out pages again: each is the first part of the
/// one that a quiet file gives, or none.
#[test]
fn a_file_that_changes_meanwhile_gives_a_part_of_the_plan() {
    crate::capture::equivalence::not_in_this_test();
    let (e, coll, beside, _dir) = a_store(3_000);
    let file = &**e.log.checkpoints().file();
    let ends = documents_of(coll.id).unwrap();
    let over = AtomicBool::new(false);
    let quiet = of_documents(file, &ends, MOST).unwrap();
    let inner = |plan: &Plan| plan.lies().into_iter().map(|(at, len, _)| (at, len)).collect();
    let leaves: BTreeSet<(u64, u64)> = inner(&quiet);
    let (mut whole, mut other) = (0, 0);
    std::thread::scope(|threads| {
        let _over = Over(&over);
        threads.spawn(|| {
            let mut round = 100_000i64;
            while !over.load(SeqCst) {
                for other in &beside {
                    let docs = (0..40).map(|i| {
                        doc! { "_id": round * 100 + i, "f": "w", "pad": "z".repeat(900) }
                    });
                    e.insert_many(other, docs.collect()).unwrap();
                    for i in 0..40i64 {
                        let id = kimmy_core::DocId::Int64((round - 2) * 100 + i);
                        e.delete(other, &id).ok();
                    }
                }
                e.checkpoint().unwrap();
                round += 1;
            }
        });
        for _ in 0..4_000 {
            let Some(plan) = of_documents(file, &ends, MOST) else {
                other += 1;
                continue;
            };
            // The first leaf and the last are shared with the collections beside it, and move.
            let now: BTreeSet<_> = inner(&plan);
            let strange = now.difference(&leaves).count();
            assert!(strange <= 2, "{strange} of {} leaves are not the range's", now.len());
            assert!(plan.len() <= quiet.len() + 1);
            if plan.goes_on_from().is_none() {
                whole += 1
            } else {
                other += 1
            };
        }
    });
    println!("{whole} whole plans, {other} parts or none");
    assert!(whole > 1_000, "{whole} whole plans, {other} parts or none");
    in_the_file(&e);
    assert_eq!(of_documents(file, &ends, MOST).unwrap().goes_on_from(), None);
}

/// Whatever is taken for a key can be compared, which is all that is done with one before redb itself has it.
fn is_safe_to_read<K: Planned>(bytes: &[u8], with: &[u8]) {
    if K::is_one(bytes) {
        _ = K::compare(bytes, with);
        _ = K::compare(with, bytes);
        _ = K::from_bytes(bytes);
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(4_096))]

    #[test]
    fn bytes_that_are_taken_for_a_key_are_one(
        mut bytes in prop::collection::vec(any::<u8>(), 0..80),
        first in prop::option::of(prop_oneof![0u8..90, 250u8..=255]),
    ) {
        if let (Some(first), Some(at)) = (first, bytes.first_mut()) {
            *at = first;
        }
        is_safe_to_read::<DocKey>(&bytes, &documents_of(CollectionId(7)).unwrap().0);
        is_safe_to_read::<EntryKey>(&bytes, &entries_of(CollectionId(7)).unwrap().0);
    }

    /// And every key there is, is taken for one. The first key after it is the same with a zero at its end.
    #[test]
    fn every_key_is_taken_for_one(
        id in any::<u64>(),
        index in any::<u32>(),
        value in prop::collection::vec(any::<u8>(), 0..400),
        key in prop::collection::vec(any::<u8>(), 0..40),
    ) {
        let doc: DocKey = (id, Box::leak(key.clone().into_boxed_slice()));
        let entry: EntryKey = (id, index, Box::leak(value.into_boxed_slice()), doc.1);
        let (doc, entry) = (DocKey::as_bytes(&doc), EntryKey::as_bytes(&entry));
        prop_assert!(DocKey::is_one(&doc) && EntryKey::is_one(&entry));
        let next = [&entry[..], &[0]].concat();
        prop_assert!(EntryKey::is_one(&next) && EntryKey::compare(&entry, &next).is_lt());
        prop_assert_eq!(EntryKey::from_bytes(&next).3, [&key[..], &[0]].concat());
    }
}
