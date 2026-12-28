//! What a merge state takes in memory: an update of one field reads the state of the whole
//! document, so what a state holds for each field is what a wide document costs every update of it.
//!
//! The heap is measured by an allocator that counts, for each thread, the bytes asked for. This
//! binary is its own because a global allocator is.

use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;

use bson::{Bson, Document, doc};
use kimmy_core::NodeId;
use kimmy_core::merge_state::bridge::document_to_fields;
use kimmy_core::merge_state::{Epoch, JoinOptions, MergeState, Writer, WriterId};

thread_local! {
    static LIVE: Cell<isize> = const { Cell::new(0) };
    static MOST: Cell<isize> = const { Cell::new(0) };
}

struct Counting;

fn count(bytes: isize) {
    // A thread that ends frees after its cells are gone.
    let _ = LIVE.try_with(|live| {
        live.set(live.get() + bytes);
        let _ = MOST.try_with(|most| most.set(most.get().max(live.get())));
    });
}

// SAFETY: every call goes to the system's allocator with the layout it came with.
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        count(layout.size() as isize);
        // SAFETY: as the caller promises.
        unsafe { System.alloc(layout) }
    }

    unsafe fn dealloc(&self, at: *mut u8, layout: Layout) {
        count(-(layout.size() as isize));
        // SAFETY: as the caller promises.
        unsafe { System.dealloc(at, layout) }
    }
}

#[global_allocator]
static ALLOCATOR: Counting = Counting;

/// What `work` gives, the most it had on the heap at once and what it left there.
fn measured<T>(work: impl FnOnce() -> T) -> (T, usize, usize) {
    let before = LIVE.get();
    MOST.set(before);
    let out = work();
    (out, (MOST.get() - before) as usize, (LIVE.get() - before) as usize)
}

/// The state of `fields` fields that lie `levels` deep, as one insert leaves it.
fn encoded(fields: usize, levels: usize) -> Vec<u8> {
    let mut doc: Document = (0..fields).map(|i| (format!("{i}"), Bson::Int32(1))).collect();
    for _ in 1..levels {
        doc = doc! { "a": doc };
    }
    let writer = WriterId { node: NodeId::from_bytes([1; 16]), epoch: Epoch::ZERO };
    let mut writer = Writer::new(writer, JoinOptions::default());
    writer.insert(&document_to_fields(&doc).unwrap(), 0).expect("an insert writes");
    writer.state.encode_compact()
}

/// A field whose encoding is some sixty bytes took 2.5 KB once it was read, and 17 KB at a hundred
/// levels: its path was held twice, as its names and as a key, and the first write of its one
/// writer was in a map with room for eleven.
#[test]
fn a_state_that_is_read_holds_less_than_a_kilobyte_and_its_names_for_a_field() {
    let fields = 20_000;
    for (levels, most) in [(1, 1_000), (97, 1_000 + 4 * 2 * 97)] {
        let bytes = encoded(fields, levels);
        let (state, peak, held) = measured(|| MergeState::decode_compact(&bytes).unwrap());
        assert!(held / fields < most, "at level {levels} it holds {} a field", held / fields);
        assert!(peak / fields < most + 500, "at level {levels} it had {} a field", peak / fields);
        let (copy, peak, _) = measured(|| state.clone());
        assert!(peak / fields < 1_000, "at level {levels} a copy holds {} a field", peak / fields);
        assert!(copy == state && copy.encode_compact() == bytes);
    }
}
