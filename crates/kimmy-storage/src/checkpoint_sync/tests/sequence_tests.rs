//! What redb asks of the file, which the order in this module rests on. **A failure here after an
//! upgrade of redb is a reason to read its commit again, and not to change the test**: the module's
//! documentation says what to look for.

use redb::{Database, Durability, TableDefinition};

use super::super::LIMITS;
use super::disk::{Op, SimDisk};
use super::open;

const T: TableDefinition<u64, &[u8]> = TableDefinition::new("t");
/// More than any test here changes, so that no page is written before its commit.
const CACHE: usize = 64 << 20;

/// The calls, in letters: `p` for the pages, however many, `H` for the header, `+` and `-` for a
/// longer and a shorter file, `S` for a sync. The header may come anywhere among the pages that
/// one sync makes durable, so it is put first there.
fn letters(journal: &[Op], mut len: u64) -> String {
    let mut all = String::new();
    let (mut header, mut pages) = (0, false);
    let flush = |header: &mut usize, pages: &mut bool, all: &mut String| {
        all.push_str(&"H".repeat(std::mem::take(header)));
        if std::mem::take(pages) {
            all.push('p');
        }
    };
    for op in journal {
        match op {
            Op::Write { at: 0, data } => {
                assert!(data.len() <= 512, "a header that a power cut can tear: {}", data.len());
                header += 1;
            }
            Op::Write { at, data } => {
                assert!(at + data.len() as u64 <= len, "a page past the end of the file");
                pages = true;
            }
            Op::SetLen(to) => {
                flush(&mut header, &mut pages, &mut all);
                all.push(if *to > len { '+' } else { '-' });
                len = *to;
            }
            Op::Sync { .. } => {
                flush(&mut header, &mut pages, &mut all);
                all.push('S');
            }
            Op::Allocate(..) => {}
            other => panic!("no checkpoint is made here: {other:?}"),
        }
    }
    flush(&mut header, &mut pages, &mut all);
    // A large transaction grows the file in several steps.
    while all.contains("+S+S") {
        all = all.replace("+S+S", "+S");
    }
    all
}

struct Watched {
    disk: SimDisk,
    db: Option<Database>,
}

impl Watched {
    fn new() -> Self {
        let disk = SimDisk::default();
        let db = Some(open(&disk, LIMITS, CACHE).unwrap().0);
        Self { disk, db }
    }

    /// The calls that `f` makes.
    fn calls(&mut self, f: impl FnOnce(&mut Option<Database>)) -> String {
        let (from, len) = (self.disk.calls(), self.disk.now().len() as u64);
        f(&mut self.db);
        letters(&self.disk.journal()[from..], len)
    }

    /// The calls of a transaction's body and those of its end.
    fn transaction(
        &mut self,
        body: impl FnOnce(&redb::WriteTransaction),
        end: impl FnOnce(redb::WriteTransaction),
    ) -> (String, String) {
        let mut txn = None;
        let of_the_body = self.calls(|db| {
            txn = Some(db.as_ref().unwrap().begin_write().unwrap());
            body(txn.as_ref().unwrap());
        });
        (of_the_body, self.calls(|_| end(txn.unwrap())))
    }
}

fn put(rows: std::ops::Range<u64>) -> impl FnOnce(&redb::WriteTransaction) {
    move |txn| {
        let mut table = txn.open_table(T).unwrap();
        for key in rows {
            table.insert(key, vec![7; 3_000].as_slice()).unwrap();
        }
    }
}

fn remove(rows: std::ops::Range<u64>) -> impl FnOnce(&redb::WriteTransaction) {
    move |txn| {
        let mut table = txn.open_table(T).unwrap();
        for key in rows {
            table.remove(key).unwrap();
        }
    }
}

fn commit(txn: redb::WriteTransaction) {
    txn.commit().unwrap();
}

fn commit_without_a_flush(mut txn: redb::WriteTransaction) {
    txn.set_durability(Durability::None).unwrap();
    txn.commit().unwrap();
}

/// A store with room for what the tests put into it.
fn with_room() -> Watched {
    let mut store = Watched::new();
    store.transaction(put(1_000..1_100), commit);
    store.transaction(remove(1_000..1_090), commit);
    store
}

fn text(calls: &(String, String)) -> (&str, &str) {
    (&calls.0, &calls.1)
}

#[test]
fn a_durable_commit_writes_its_pages_and_the_header_once_and_syncs_once() {
    let mut store = with_room();
    assert_eq!(text(&store.transaction(put(0..10), commit)), ("", "HpS"));
    assert_eq!(text(&store.transaction(put(5..15), commit)), ("", "HpS"));
    assert_eq!(text(&store.transaction(remove(0..3), commit)), ("", "HpS"));
}

#[test]
fn a_commit_without_a_flush_and_an_abort_ask_for_nothing() {
    let mut store = with_room();
    assert_eq!(text(&store.transaction(put(0..10), commit_without_a_flush)), ("", ""));
    assert_eq!(text(&store.transaction(put(5..9), |t| t.abort().unwrap())), ("", ""));
    // The next durable one brings the pages of the first.
    assert_eq!(text(&store.transaction(|_| {}, commit)), ("", "HpS"));
}

#[test]
fn a_file_that_grows_is_synced_before_a_header_can_name_its_length() {
    let mut store = Watched::new();
    assert_eq!(text(&store.transaction(put(0..700), commit)), ("+S", "HpS"));
    // Without a flush too, and an abort gives the space back.
    let grown = store.transaction(put(700..1_600), commit_without_a_flush);
    assert_eq!(text(&grown), ("+S", ""));
    let grown = store.transaction(put(1_600..4_000), |t| t.abort().unwrap());
    assert_eq!(text(&grown), ("+S", "-"));
}

/// While a checkpoint is on its way redb makes the same calls, and none of them waits but the sync
/// of a commit. The disk gets them in the order in which it gets them without one.
#[test]
fn a_growth_behind_a_checkpoint_reaches_the_disk_as_without_one() {
    let run = |behind: bool| {
        let disk = SimDisk::default();
        let (db, file) = open(&disk, LIMITS, CACHE).unwrap();
        let mut store = Watched { disk: disk.clone(), db: Some(db) };
        store.transaction(put(0..100), commit);
        let (from, len) = (disk.calls(), disk.now().len() as u64);
        let begin = |body: Box<dyn FnOnce(&redb::WriteTransaction)>| {
            let txn = store.db.as_ref().unwrap().begin_write().unwrap();
            body(&txn);
            txn
        };
        let first = begin(Box::new(put(50..60)));
        let checkpoint = behind.then(|| {
            disk.stick(true);
            file.next_checkpoint().unwrap().commit(first, ()).unwrap()
        });
        if !behind {
            commit(begin(Box::new(put(50..60))));
        }
        // On this thread, which would never get further if one of these waited.
        commit_without_a_flush(begin(Box::new(put(100..700))));
        begin(Box::new(put(700..2_600))).abort().unwrap();
        commit_without_a_flush(begin(Box::new(put(700..1_600))));
        disk.stick(false);
        commit(begin(Box::new(put(0..10))));
        if let Some(checkpoint) = checkpoint {
            checkpoint.wait().unwrap();
        }
        let mut journal = disk.journal().split_off(from);
        journal.retain(|op| !matches!(op, Op::WriteOut(..)));
        letters(&journal, len)
    };
    let without = run(false);
    assert_eq!(without, "HpS+S-+SHpS");
    assert_eq!(run(true), without);
}

#[test]
fn a_file_shrinks_after_the_sync_of_the_commit_that_gave_the_space_up() {
    let mut store = Watched::new();
    let mut ends = Vec::new();
    for round in 0..4 {
        let rows = || round * 1_000..round * 1_000 + 400;
        ends.push(store.transaction(put(rows()), commit).1);
        ends.push(store.transaction(remove(rows()), commit).1);
        ends.push(store.transaction(|_| {}, commit).1);
        ends.push(store.transaction(|_| {}, commit).1);
    }
    assert!(ends.iter().any(|end| end == "HpS-"), "it never shrank: {ends:?}");
    assert!(ends.iter().all(|end| end == "HpS-" || end == "HpS"), "{ends:?}");
}

#[test]
fn opening_and_closing_sync_what_came_before_the_mark_and_the_mark() {
    let store = Watched::new();
    // Laid out without its magic number, then with it, then marked as in use.
    assert_eq!(letters(&store.disk.journal(), 0), "+HSHSHS");
    let mut store = with_room();
    store.transaction(put(0..10), commit_without_a_flush);
    // The last commit has two phases: the pages and the new slot, and then the header that
    // names it. It cuts off what is free at the end of the file, if anything is.
    let close = store.calls(|db| drop(db.take()));
    assert_eq!(close.replace("S-S", "SS"), "HpSHSSHS", "{close}");
    let disk = store.disk.clone();
    assert_eq!(store.calls(|db| *db = Some(open(&disk, LIMITS, CACHE).unwrap().0)), "HS");
}
