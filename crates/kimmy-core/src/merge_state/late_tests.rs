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
