//! The late cells of a state ([`late_cells`]): which cells a swap made late, and that the value each keeps is the one a Q7 loss record of
//! the same cell keeps, byte for byte, whichever way the cell is read.

use super::loss_cut::{cut_fields, encoded_len};
use super::tests::{Mem, fresh_observer, h, i, p, s, wid};
use super::*;

/// "Minus infinity": every write is after it.
fn neg() -> MStamp {
    MStamp { hlc: h(0), writer: wid('0', 0) }
}

/// The record a state's loss entry is made of, as bytes: what two members compare.
fn bytes_of(key: &LossKey, value: &LossValue) -> Vec<u8> {
    MergeState::encode_loss_record(key, value)
}

#[test]
fn the_late_cells_of_a_state_are_its_registers_slots_lives_deletes_and_recorded_losers() {
    let o = JoinOptions::default();
    let mut m = Mem::new('A', &o);
    let ins = m.ins(&[("v", s("m5"))], 0).unwrap();
    let a = m.w.state.clone();
    let set = m.set("v", s("m9"), 0).unwrap();
    let inc = m.inc("n", 1, 0).unwrap();
    let c = m.w.state.clone();
    let del = m.del().unwrap();
    let d = m.w.state.clone();
    // an entry's own write: the cells stamped with its stamp
    let own = late_cells(&c, &neg(), Some(&set), 4096);
    assert_eq!(own.len(), 1, "{own:?}");
    assert_eq!(own[0].at, LossAt::Field(p("v")));
    assert_eq!(own[0].value, Some(LossValue::Value(s("m9"))));
    let own = late_cells(&c, &neg(), Some(&inc), 4096);
    assert_eq!(own.len(), 1, "an increment is one slot");
    assert_eq!(own[0].at, LossAt::Field(p("n")));
    assert!(matches!(own[0].value, Some(LossValue::Total(_))), "{own:?}");
    // an insert is a write of the field and of the whole document, which keeps the field order
    let own = late_cells(&a, &neg(), Some(&ins), 4096);
    assert_eq!(own.len(), 2, "{own:?}");
    assert_eq!(own[0].at, LossAt::Document);
    assert_eq!(own[0].value, Some(LossValue::Fields(vec![p("v")])));
    assert_eq!(own[1].at, LossAt::Field(p("v")));
    // a delete is the document-level write, and keeps nothing; the dead life's cells are gone from the state
    let own = late_cells(&d, &neg(), Some(&del), 4096);
    assert_eq!(own.len(), 1, "{own:?}");
    assert_eq!((own[0].at.clone(), own[0].value.clone()), (LossAt::Document, None));
    // so does an expiry, which keeps in the state what was written after the insert (ADR-335)
    let mut w = Writer::from_state(m.w.id, c.clone(), o.clone());
    let expiry = w.write_expiry(1).unwrap().stamp;
    assert!(w.state.regs.values().any(|reg| reg.stamp == set), "premise");
    let all = late_cells(&w.state, &ins, None, 4096);
    assert_eq!(all.len(), 1, "{all:?}");
    assert_eq!((all[0].at.clone(), all[0].stamp), (LossAt::Document, expiry));
    // a stored state: every cell after the event, whoever wrote it
    let all = late_cells(&c, &ins, None, 4096);
    assert!(all.iter().all(|cell| cell.stamp > ins) && all.len() == 2, "{all:?}");
    // nothing is late at or below the event
    assert!(late_cells(&c, &inc, None, 4096).is_empty());
}

#[test]
fn a_record_the_state_holds_is_a_late_cell_of_a_stored_state_and_never_of_an_entrys_own_write() {
    let mut st = MergeState::default();
    let lost = MStamp { hlc: h(7), writer: wid('B', 0) };
    st.losses.insert(LossKey::field(LossKind::Clash, p("x"), lost), LossValue::Value(i(3)));
    let all = late_cells(&st, &neg(), None, 4096);
    assert_eq!(all.len(), 1, "{all:?}");
    assert_eq!(all[0].at, LossAt::Field(p("x")));
    assert_eq!(all[0].value, Some(LossValue::Value(i(3))));
    assert!(late_cells(&st, &neg(), Some(&lost), 4096).is_empty(), "an own write holds no record");
    assert!(late_cells(&st, &lost, None, 4096).is_empty(), "a record at the event is not late");
}

/// The insert of a document whose field list is longer than `cut` reads from its state as the `insertLost` record a join makes of the
/// same insert lost: cut to its leading paths, with the flag that says so.
#[test]
fn an_insert_read_from_a_state_is_byte_for_byte_the_insert_lost_record_a_join_makes() {
    let o = JoinOptions::default().with_loss_limits_unchecked(4, 64);
    let names: Vec<String> = (0..40).map(|n| format!("field{n:03}")).collect();
    let fields: Vec<(&str, Value)> = names.iter().map(|n| (n.as_str(), i(1))).collect();
    let (mut a, mut b) = (Mem::new('A', &o), Mem::new('B', &o));
    b.w.clock = h(9);
    let lost = a.ins(&fields, 0).unwrap();
    let won = b.ins(&[("x", i(2))], 0).unwrap();
    let (ea, eb) = (a.ent(lost), b.ent(won));
    let observer = fresh_observer(&o, &[ea, eb]);
    let (key, joined) = observer
        .w
        .state
        .losses
        .iter()
        .find(|(k, _)| k.kind == LossKind::InsertLost && k.at == LossAt::Document)
        .expect("the older insert is reported lost");
    assert!(matches!(joined, LossValue::CutFields(kept) if kept.len() < names.len()), "{joined:?}");

    let cells = late_cells(&a.w.state, &neg(), Some(&lost), 64);
    let cell =
        cells.iter().find(|c| c.at == LossAt::Document).expect("an insert is a document cell");
    assert_eq!(cell.stamp, key.stamp);
    let read = cell.value.as_ref().expect("an insert keeps its field order");
    assert_eq!(read, joined);
    assert_eq!(bytes_of(key, read), bytes_of(key, joined), "equal bytes, not only equal values");
    assert!(encoded_len(read) <= 64, "the cut holds");
    // the same cut by the function the join uses, and a whole order under a cut that fits it
    let order: Vec<Path> = names.iter().map(|n| p(n)).collect();
    assert_eq!(read, &cut_fields(&order, 64));
    let whole = late_cells(&a.w.state, &neg(), Some(&lost), 4096);
    let whole = whole.iter().find(|c| c.at == LossAt::Document).unwrap();
    assert_eq!(whole.value, Some(LossValue::Fields(order)));
}

/// The twin for a register: a long value that lost to a concurrent write reads from its writer's state as the `clash` record keeps it.
#[test]
fn a_register_read_from_a_state_is_byte_for_byte_the_clash_record_a_join_makes() {
    let o = JoinOptions::default().with_loss_limits_unchecked(4, 64);
    let long = s(&"w".repeat(400));
    let (mut a, mut b) = (Mem::new('A', &o), Mem::new('B', &o));
    let i0 = a.ins(&[("x", i(0))], 0).unwrap();
    b.receive_entry(&a.ent(i0));
    let wa = a.set("x", long, 0).unwrap();
    b.w.clock = h(9);
    let wb = b.set("x", i(2), 0).unwrap();
    let observer = fresh_observer(&o, &[a.ent(i0), a.ent(wa), b.ent(wb)]);
    let (key, joined) = observer.w.state.losses.iter().next().expect("a clash record");
    assert_eq!(key.kind, LossKind::Clash);
    assert!(matches!(joined, LossValue::CutValue(Value::String(_))), "{joined:?}");

    let cells = late_cells(&a.w.state, &neg(), Some(&wa), 64);
    assert_eq!(cells.len(), 1, "{cells:?}");
    assert_eq!((&cells[0].at, cells[0].stamp), (&key.at, key.stamp));
    let read = cells[0].value.as_ref().unwrap();
    assert_eq!(read, joined);
    assert_eq!(bytes_of(key, read), bytes_of(key, joined));
}

/// A cell can be lost under two of Q7's kinds at one place and stamp (a register that lost a clash and a type clash): the state holds two
/// records, and the cell is one, with one body.
#[test]
fn a_cell_lost_under_two_q7_kinds_at_one_place_and_stamp_reads_as_one_cell_with_one_body() {
    let lost = MStamp { hlc: h(7), writer: wid('B', 0) };
    let value = LossValue::CutValue(s("abc"));
    let mut st = MergeState::default();
    for kind in [LossKind::Clash, LossKind::TypeClash] {
        st.losses.insert(LossKey::field(kind, p("x"), lost), value.clone());
    }
    let cells = late_cells(&st, &neg(), None, 64);
    assert_eq!(cells.len(), 1, "{cells:?}");
    assert_eq!(cells[0].value.as_ref(), Some(&value));
    // the register that holds the same cell reads as the same body when it fits the cut
    let mut held = MergeState::default();
    held.regs.insert(
        (MStamp { hlc: h(1), writer: wid('A', 0) }, p("x")),
        Reg { stamp: lost, value: s("abc"), generation: None, soi: false },
    );
    let from_reg = late_cells(&held, &neg(), None, 64);
    assert_eq!(from_reg[0].value, Some(LossValue::Value(s("abc"))));
}

fn stamp(wall: u64) -> crate::hlc::Stamp {
    crate::hlc::Stamp::new(
        crate::hlc::Hlc::new(wall, 0),
        crate::NodeId::from_bytes([1; 16]),
        crate::Epoch::ZERO,
    )
}

fn cell(wall: u64, at: &LossAt) -> (crate::hlc::Stamp, LossAt) {
    (stamp(wall), at.clone())
}

fn field(name: &str) -> LossAt {
    LossAt::Field(p(name))
}

/// A window keeps one cell of each lost write before a second cell of any: the newest writes first, and within a write the whole
/// document and then the fields by name, whatever `LossAt`'s own order says of a field that starts with a capital.
#[test]
fn a_window_keeps_one_cell_of_each_write_before_a_second_of_any() {
    let doc = LossAt::Document;
    // a late insert of `Z`, `a`, `b`, `c`, `d`: the insert, then the first fields by name
    let insert: Vec<_> = [doc.clone(), field("Z"), field("a"), field("b"), field("c"), field("d")]
        .iter()
        .map(|at| cell(10, at))
        .collect();
    assert_eq!(
        window_keeps(insert, 4),
        [cell(10, &doc), cell(10, &field("Z")), cell(10, &field("a")), cell(10, &field("b"))]
            .into()
    );
    // three older one-field writes and a newer write of six cells: one cell of each of the four
    let mut cells = vec![cell(1, &field("x")), cell(2, &field("x")), cell(3, &field("x"))];
    cells.extend(["a", "b", "c", "d", "e", "f"].iter().map(|name| cell(9, &field(name))));
    let kept = window_keeps(cells, 4);
    for wall in [1, 2, 3, 9] {
        assert!(
            kept.iter().any(|(s, _)| *s == stamp(wall)),
            "the write at {wall} has a cell: {kept:?}"
        );
    }
    // a four-field update over an older delete keeps the delete
    let mut cells = vec![cell(5, &doc)];
    cells.extend(["a", "b", "c", "d"].iter().map(|name| cell(8, &field(name))));
    assert!(window_keeps(cells, 4).contains(&cell(5, &doc)));
    // fewer than the window: all of them, and a cell given twice is one
    assert_eq!(window_keeps([cell(1, &doc), cell(1, &doc)], 4).len(), 1);
}

/// The cells a member holds are the window of what reached it, whatever the order: `window_keeps(window_keeps(a) + b)` is
/// `window_keeps(a + b)`, so a member that applies the rule to what it holds and what arrives ends where one that saw everything at once
/// does; and a cell the window refused is refused again on any larger set.
#[test]
fn a_window_over_a_window_and_more_cells_is_the_window_of_all_of_them() {
    let ats = [LossAt::Document, field("a"), field("b")];
    let all: Vec<_> =
        (1..=3u64).flat_map(|wall| ats.iter().map(move |at| cell(wall, at))).collect();
    let subset = |mask: usize| -> Vec<_> {
        all.iter().enumerate().filter(|(n, _)| mask >> n & 1 == 1).map(|(_, c)| c.clone()).collect()
    };
    for cap in [1usize, 2, 4] {
        for a in 0..1usize << all.len() {
            let kept_a = window_keeps(subset(a), cap);
            for b in (0..1usize << all.len()).step_by(7) {
                let both: Vec<_> = subset(a).into_iter().chain(subset(b)).collect();
                let again: Vec<_> = kept_a.iter().cloned().chain(subset(b)).collect();
                let want = window_keeps(both.clone(), cap);
                assert_eq!(window_keeps(again, cap), want, "cap {cap}, sets {a} and {b}");
                for refused in subset(a).iter().filter(|c| !kept_a.contains(*c)) {
                    assert!(!want.contains(refused), "a refused cell stays refused: {refused:?}");
                }
            }
        }
    }
}

/// `_id` is no cell of a late write: every event names the document by its key. An insert of `_id` alone is still the document.
#[test]
fn the_id_of_a_late_insert_is_no_cell_of_it() {
    let o = JoinOptions::default();
    let mut m = Mem::new('A', &o);
    m.ins(&[("_id", i(1)), ("v", s("x"))], 0).unwrap();
    let cells = late_cells(&m.w.state, &neg(), None, 4096);
    let at: Vec<&LossAt> = cells.iter().map(|c| &c.at).collect();
    assert!(!at.contains(&&LossAt::Field(p("_id"))), "{at:?}");
    assert!(at.contains(&&LossAt::Document) && at.contains(&&LossAt::Field(p("v"))), "{at:?}");
}

/// A write that set `m` to `{ a: 0 }` never set it to `{}`. When a later write sets or unsets `m.a`, the marker the first write left is
/// alone at its own stamp, and is still no cell: whatever the state holds below a marker, of any write, is why the marker is no cell.
/// Only a marker with nothing below it at all is the empty document some write set.
#[test]
fn a_marker_whose_cell_a_later_write_overwrote_is_no_empty_document() {
    let o = JoinOptions::default();
    let ma = p("m").child("a").unwrap();
    let marker_of = |cells: &[LateCell], stamp: &MStamp| {
        cells.iter().any(|c| c.at == LossAt::Field(p("m")) && c.stamp == *stamp)
    };
    // an insert of `{ m: { a: 0 } }`, then a set of `m.a`
    let mut m = Mem::new('A', &o);
    let ins = m.ins(&[("m", Value::Document(vec![("a".to_string(), i(0))]))], 0).unwrap();
    m.set_at(&ma, i(1), 0).unwrap();
    let cells = late_cells(&m.w.state, &neg(), None, 4096);
    assert!(!marker_of(&cells, &ins), "an insert, then a set of m.a: {cells:?}");
    // a set of `m` to `{ a: 0 }`, then a set of `m.a`, and then an unset of it
    let mut n = Mem::new('B', &o);
    n.ins(&[("v", i(0))], 0).unwrap();
    let set = n.set("m", Value::Document(vec![("a".to_string(), i(0))]), 0).unwrap();
    n.set_at(&ma, i(1), 0).unwrap();
    let cells = late_cells(&n.w.state, &neg(), None, 4096);
    assert!(!marker_of(&cells, &set), "a set, then a set of m.a: {cells:?}");
    n.unset_at(&ma, 0).unwrap();
    let cells = late_cells(&n.w.state, &neg(), None, 4096);
    assert!(!marker_of(&cells, &set), "a set, then an unset of m.a: {cells:?}");
    // a set of `m` to `{ a: 0 }`, then an unset of `m.a` alone
    let mut u = Mem::new('C', &o);
    u.ins(&[("v", i(0))], 0).unwrap();
    let set = u.set("m", Value::Document(vec![("a".to_string(), i(0))]), 0).unwrap();
    u.unset_at(&ma, 0).unwrap();
    let cells = late_cells(&u.w.state, &neg(), None, 4096);
    assert!(!marker_of(&cells, &set), "a set, then an unset of m.a: {cells:?}");
    // a set of `m` to `{}` with nothing under it is the empty document, whoever wrote it
    let mut e = Mem::new('D', &o);
    e.ins(&[("v", i(0))], 0).unwrap();
    let empty = e.set("m", Value::Document(vec![]), 0).unwrap();
    let cells = late_cells(&e.w.state, &neg(), None, 4096);
    assert!(marker_of(&cells, &empty), "a set of m to {{}}: {cells:?}");
}

/// A write that sets `m` to `{}` when `m` is not a map, over a field whose sub-fields an earlier write unset (or made
/// a scalar over, or incremented), leaves only its marker; the tombstones and slots of the earlier writes lie below it. The
/// write is still found, from its own entry and from the stored state.
#[test]
fn an_empty_document_over_the_tombstones_of_an_earlier_map_is_a_cell() {
    let o = JoinOptions::default();
    let ma = p("m").child("a").unwrap();
    let mc = p("m").child("c").unwrap();
    let marker_of = |cells: &[LateCell], stamp: &MStamp| {
        cells.iter().any(|c| c.at == LossAt::Field(p("m")) && c.stamp == *stamp)
    };
    let mut misses = Vec::new();
    let mut check = |form: &str, m: &Mem, empty: MStamp| {
        let own = late_cells(&m.w.state, &neg(), Some(&empty), 4096);
        let all = late_cells(&m.w.state, &neg(), None, 4096);
        if !marker_of(&own, &empty) || !marker_of(&all, &empty) {
            misses.push(format!(
                "{form}: own {own:?}; regs {:?}; slots {}",
                m.w.state
                    .regs
                    .iter()
                    .map(|((_, q), r)| (q.to_string(), r.stamp.hlc, r.value.clone()))
                    .collect::<Vec<_>>(),
                m.w.state.slots.len()
            ));
        }
    };
    // insert { m: { a: 0 } }, unset m, set m to {}
    let mut m = Mem::new('A', &o);
    m.ins(&[("v", i(0)), ("m", Value::Document(vec![("a".to_string(), i(0))]))], 0).unwrap();
    m.unset_at(&p("m"), 0).unwrap();
    let e = m.set("m", Value::Document(vec![]), 0).unwrap();
    check("unset m, then {}", &m, e);
    // set m.a, set m to a scalar, set m to {}
    let mut n = Mem::new('B', &o);
    n.ins(&[("v", i(0))], 0).unwrap();
    n.set_at(&ma, i(1), 0).unwrap();
    n.set("m", i(5), 0).unwrap();
    let e = n.set("m", Value::Document(vec![]), 0).unwrap();
    check("m.a, m = 5, then {}", &n, e);
    // increment m.c, unset m, set m to {}
    let mut c = Mem::new('C', &o);
    c.ins(&[("v", i(0))], 0).unwrap();
    c.inc_at(&mc, 1, 0).unwrap();
    c.unset_at(&p("m"), 0).unwrap();
    let e = c.set("m", Value::Document(vec![]), 0).unwrap();
    check("inc m.c, unset m, then {}", &c, e);
    assert!(misses.is_empty(), "missed: {misses:#?}");
}
