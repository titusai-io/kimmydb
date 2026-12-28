//! What is told or made without building a state again is what building it gives (ADR-318): each
//! short way beside the long one, over the states of random histories of three writers.

use bson::{Bson, Document};

use super::bridge::{document_to_fields, ordered_to_document};
use super::compact::Extent;
use super::prop_tests::Rng;
use super::tests::{opts, wid};
use super::*;
use crate::hlc::Hlc;

fn a_name(rng: &mut Rng) -> String {
    (*rng.pick(&["a", "b", "c", "d", "", "a.b", "$e", "with space", "é"])).to_string()
}

fn a_value(rng: &mut Rng, depth: usize) -> Bson {
    match rng.below(if depth < 4 { 12 } else { 8 }) {
        0 => Bson::Null,
        1 => Bson::Boolean(rng.below(2) == 0),
        2 => Bson::Int32(rng.below(5) as i32),
        3 => Bson::Int64(rng.next() as i64),
        4 => Bson::Double(rng.below(9) as f64 / 2.0),
        5 => Bson::DateTime(bson::DateTime::from_millis(rng.below(1000) as i64)),
        6 => Bson::Timestamp(bson::Timestamp { time: 7, increment: rng.below(3) as u32 }),
        7 => Bson::String("text ".repeat(rng.below(4))),
        8 => Bson::Array((0..rng.below(4)).map(|_| a_value(rng, depth + 1)).collect()),
        _ => Bson::Document(a_document(rng, depth + 1)),
    }
}

fn a_document(rng: &mut Rng, depth: usize) -> Document {
    (0..rng.below(6)).map(|_| (a_name(rng), a_value(rng, depth))).collect()
}

fn a_path(rng: &mut Rng) -> Path {
    let names: Vec<String> = (0..1 + rng.below(3)).map(|_| a_name(rng)).collect();
    Path::new(names).unwrap()
}

/// A write that makes no delete, with the one stamp it asks for.
#[derive(Clone, Debug)]
enum Write {
    Replace(Vec<(Path, Value)>),
    Set(Path, Value),
    Unset(Path),
    Inc(Path, i64),
}

impl Write {
    fn any(rng: &mut Rng, w: &Writer) -> Self {
        match rng.below(8) {
            // The document as it stands with a field moved, dropped or added.
            0..=2 => {
                let stood = w.state.ordered_document(&w.opts).unwrap_or_default();
                let mut doc = ordered_to_document(&stood).unwrap();
                if !doc.is_empty() && rng.below(2) == 0 {
                    let name = doc.keys().nth(rng.below(doc.len())).unwrap().clone();
                    let moved = doc.remove(&name).unwrap();
                    if rng.below(3) > 0 {
                        doc.insert(name, moved);
                    }
                }
                if rng.below(2) == 0 {
                    doc.insert(a_name(rng), a_value(rng, 1));
                }
                Self::Replace(document_to_fields(&doc).unwrap())
            }
            3 => Self::Replace(document_to_fields(&a_document(rng, 1)).unwrap()),
            4 => Self::Unset(a_path(rng)),
            5 => Self::Inc(a_path(rng), rng.below(9) as i64 - 4),
            _ => Self::Set(a_path(rng), super::bridge::bson_to_value(&a_value(rng, 1)).unwrap()),
        }
    }

    fn make(&self, w: &mut Writer, stamp: &mut dyn FnMut() -> MStamp) -> bool {
        match self {
            Self::Replace(doc) => w.write_replace_stamped(doc, stamp),
            Self::Set(path, value) => w.write_set_stamped(path, value.clone(), stamp),
            Self::Unset(path) => w.write_unset_stamped(path, stamp),
            Self::Inc(path, by) => w.write_inc_stamped(path, *by, stamp),
        }
        .unwrap()
        .is_some()
    }
}

/// Every state of a random history: writes, deletes, inserts over them and joins.
fn histories(seeds: std::ops::Range<u64>, mut each: impl FnMut(&mut Rng, &Writer)) {
    for seed in seeds {
        let mut rng = Rng(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1);
        let retention = *rng.pick(&[86_400_000, 86_400_000, 40, 0]);
        let o = opts().with_retention(retention);
        let mut ws: Vec<Writer> = ('A'..='C').map(|c| Writer::new(wid(c, 0), o.clone())).collect();
        for _ in 0..30 {
            let m = rng.below(3);
            match rng.below(12) {
                0 => drop(ws[m].write_delete(rng.below(3) as u64)),
                1..=3 => {
                    let other = ws[rng.below(3)].state.clone();
                    ws[m].receive(&other);
                }
                4..=5 => {
                    let doc = document_to_fields(&a_document(&mut rng, 1)).unwrap();
                    ws[m].insert(&doc, rng.below(30) as u64);
                }
                _ => {
                    let write = Write::any(&mut rng, &ws[m]);
                    let hlc = Hlc::new(ws[m].state.max_vv().wall_ms + 1 + rng.below(20) as u64, 0);
                    let stamp = MStamp { hlc, writer: ws[m].id };
                    write.make(&mut ws[m], &mut || stamp);
                }
            }
            each(&mut rng, &ws[m]);
        }
    }
}

fn items(v: &Value) -> usize {
    match v {
        Value::Array(vs) => vs.len() + vs.iter().map(items).sum::<usize>(),
        Value::Document(fs) => fs.len() + fs.iter().map(|(_, v)| items(v)).sum::<usize>(),
        _ => 0,
    }
}

fn documents(v: &Value) -> usize {
    match v {
        Value::Array(vs) => vs.iter().map(documents).sum(),
        Value::Document(fs) => 1 + fs.iter().map(|(_, v)| documents(v)).sum::<usize>(),
        _ => 0,
    }
}

fn arrays(v: &Value) -> usize {
    match v {
        Value::Array(vs) => 1 + vs.iter().map(arrays).sum::<usize>(),
        Value::Document(fs) => fs.iter().map(|(_, v)| arrays(v)).sum(),
        _ => 0,
    }
}

#[test]
fn what_is_read_of_an_encoded_state_is_what_decoding_it_gives() {
    let (mut cells, mut inner, mut nested) = (0, 0, 0);
    histories(1..80, |rng, w| {
        let s = &w.state;
        let bytes = s.encode_compact();
        assert_eq!(MergeState::vv_of(&bytes).unwrap(), s.vv);
        let depth = |path: &Path| path.segments().len();
        let extent = Extent {
            cells: s.regs.len() + s.slots.len() + s.ords.len(),
            names: s.regs.keys().map(|(_, path)| depth(path)).sum::<usize>()
                + s.slots.keys().map(|(_, path, ..)| depth(path)).sum::<usize>()
                + s.ords
                    .keys()
                    .map(|(_, at)| match at {
                        OrdAt::Field(path) => depth(path),
                        OrdAt::Root => 0,
                    })
                    .sum::<usize>()
                + s.lives.values().flat_map(|l| &l.order).map(depth).sum::<usize>(),
            items: s.regs.values().map(|r| items(&r.value)).sum(),
            documents: s.regs.values().map(|r| documents(&r.value)).sum(),
            arrays: s.regs.values().map(|r| arrays(&r.value)).sum(),
        };
        assert_eq!(MergeState::extent_of(&bytes).unwrap(), extent);
        cells += extent.cells;
        inner += extent.documents;
        nested += extent.arrays;
        // Damage is refused or read, and never more: whatever decodes has the version vector that is told.
        let mut bad = bytes;
        let at = rng.below(bad.len());
        match rng.below(3) {
            0 => bad.truncate(at),
            1 => bad[at] = rng.next() as u8,
            _ => bad.insert(at, rng.next() as u8),
        }
        let (vv, _) = (MergeState::vv_of(&bad), MergeState::extent_of(&bad));
        let _ = MergeState::decode_without_cells(&bad);
        if let Ok(s) = MergeState::decode_compact(&bad) {
            assert_eq!(vv.unwrap(), s.vv);
        }
    });
    assert!(cells > 10_000 && inner > 100 && nested > 100, "premise: {cells}, {inner}, {nested}");
}

#[test]
fn a_delete_of_a_state_read_without_its_cells_leaves_the_same_bytes() {
    let (mut deletes, mut with_records) = (0, 0);
    histories(100..200, |rng, w| {
        let bytes = w.state.encode_compact();
        let hlc = Hlc::new(w.state.max_vv().wall_ms + 1 + rng.below(100) as u64, 0);
        let deleted = |state| {
            let mut w = Writer::from_state(wid('B', 0), state, w.opts.clone());
            let made = w.write_delete_stamped(&mut || MStamp { hlc, writer: wid('B', 0) }).unwrap();
            (made.is_some(), w.state.encode_compact())
        };
        let whole = deleted(MergeState::decode_compact(&bytes).unwrap());
        assert_eq!(deleted(MergeState::decode_without_cells(&bytes).unwrap()), whole);
        deletes += usize::from(whole.0);
        with_records += usize::from(whole.0 && !w.state.losses.is_empty());
    });
    assert!(deletes > 1000 && with_records > 50, "premise: {deletes}, {with_records}");
}

#[test]
fn a_stamp_put_into_an_encoded_state_leaves_the_bytes_of_a_write_with_that_stamp() {
    let (mut made, mut joined) = (0, 0);
    histories(200..500, |rng, w| {
        if !w.state.stamps_are_only_compared() || w.state.lives.is_empty() {
            return;
        }
        let write = Write::any(rng, w);
        let id = w.id;
        let run = |hlc| {
            let mut w = Writer::from_state(id, w.state.clone(), w.opts.clone());
            let changed = write.make(&mut w, &mut || MStamp { hlc, writer: id });
            changed.then_some(w.state)
        };
        let top = w.state.max_vv();
        let stand_in = Hlc::new(top.wall_ms + 1, 0);
        let real = match rng.below(3) {
            0 => Hlc::new(top.wall_ms, top.counter + 1),
            1 => Hlc::new(top.wall_ms + 1, 3),
            _ => Hlc::new(top.wall_ms + (1 << rng.below(40)), rng.below(9) as u16),
        };
        let (first, second) = (run(stand_in), run(real));
        assert_eq!(first.is_some(), second.is_some());
        let (Some(first), Some(second)) = (first, second) else { return };
        let (mut bytes, places) = first.encode_to_stamp(stand_in);
        assert_eq!(bytes, first.encode_compact());
        places.put(real, &mut bytes);
        assert_eq!(bytes, second.encode_compact(), "{write:?} into {:?}", w.state);
        // The document does not say when it was written.
        assert_eq!(first.ordered_document(&w.opts), second.ordered_document(&w.opts));
        made += 1;
        joined += usize::from(w.state.vv.len() > 1);
    });
    assert!(made > 1000 && joined > 300, "premise: {made}, {joined}");
}

#[test]
fn a_state_that_is_absorbed_leaves_what_one_that_is_received_does() {
    let (mut joins, mut fresh) = (0, 0);
    let mut before: Vec<MergeState> = Vec::new();
    histories(500..620, |rng, w| {
        before.push(w.state.clone());
        let other = before[before.len() - 1 - rng.below(before.len().min(8))].clone();
        let mut kept = Writer::from_state(w.id, w.state.clone(), w.opts.clone());
        let mut taken = Writer::from_state(w.id, w.state.clone(), w.opts.clone());
        let report = kept.receive_report(&other);
        let (keys, counts) = taken.absorb(other);
        assert_eq!((keys, counts), (report.fresh, report.counts));
        assert_eq!(taken.state, kept.state);
        let same = taken.state.encode_compact() == w.state.encode_compact();
        assert_eq!(same, !report.changed, "one state has one form");
        assert_eq!(taken.tick(0), kept.tick(0));
        joins += usize::from(report.changed);
        fresh += kept.state.losses.len() - w.state.losses.len().min(kept.state.losses.len());
    });
    assert!(joins > 300 && fresh > 20, "premise: {joins}, {fresh}");
}

#[test]
fn a_document_that_is_written_at_once_has_the_bytes_of_the_one_that_is_built() {
    let mut alive = 0;
    histories(700..900, |_, w| {
        let built = w
            .state
            .ordered_document(&w.opts)
            .map(|level| bson::serialize_to_vec(&ordered_to_document(&level).unwrap()).unwrap());
        let written = w.state.ordered_body(&w.opts).map(Result::unwrap);
        assert_eq!(written, built);
        alive += usize::from(built.is_some());
    });
    assert!(alive > 1000, "premise: {alive}");
}
