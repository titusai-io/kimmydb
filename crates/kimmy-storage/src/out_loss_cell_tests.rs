//! The form of a loss record of a `field` collection's cell (ADR-272, decision 8): the cell and the window it carries, how it keys, and
//! that the record of a `document` collection keeps the form it had.

use bson::doc;
use kimmy_core::merge_state::{LossAt, LossValue, Path, Value};
use kimmy_core::{CollectionId, DocId, Epoch, Hlc, NodeId, OpKind, OplogEntry, OutLoss, Stamp};

use crate::out_loss::{RECORD_KEY_LEN, Record};

const DB: &str = "app";
const NAME: &str = "orders";

fn identity() -> CollectionId {
    CollectionId::derive(DB, NAME)
}

fn lost(wall_ms: u64) -> Stamp {
    Stamp::new(Hlc::new(wall_ms, 0), NodeId::from_bytes([3; 16]), Epoch::ZERO)
}

fn field(name: &str) -> LossAt {
    LossAt::Field(Path::flat(name).unwrap())
}

fn cell(cap: u16, wall_ms: u64, at: &LossAt, value: Option<&LossValue>) -> OutLoss {
    OutLoss::of_cell(DB, NAME, identity(), lost(wall_ms), cap, at, value)
}

/// The entry that tells `loss` of document `id`, under a stamp of its own.
fn entry_of(loss: &OutLoss, id: i64) -> OplogEntry {
    OplogEntry {
        stamp: Stamp::new(Hlc::new(900, 0), NodeId::from_bytes([1; 16]), Epoch::ZERO),
        kind: OpKind::OutLossRecord,
        collection: identity(),
        doc_id: Some(DocId::Int64(id)),
        body: Some(bson::serialize_to_vec(loss).unwrap()),
        meta: None,
    }
}

fn key_of(loss: &OutLoss, id: i64) -> [u8; RECORD_KEY_LEN] {
    Record::of_entry(&entry_of(loss, id)).unwrap().key
}

fn value(n: i64) -> LossValue {
    LossValue::Value(Value::Int64(n))
}

/// The cell, its place and its value come back from the body as they went in, whichever of the cell forms it is: a register, a slot's
/// total, a whole document's field order, a cut value, and a delete, which keeps none.
#[test]
fn a_cells_record_round_trips_its_place_value_and_window() {
    let paths = vec![Path::flat("a").unwrap(), Path::flat("b").unwrap()];
    let cells = [
        (field("v"), Some(value(7))),
        (field("n"), Some(LossValue::Total(kimmy_core::merge_state::Num::Int64(3)))),
        (LossAt::Document, Some(LossValue::Fields(paths.clone()))),
        (field("long"), Some(LossValue::CutValue(Value::String("abc".into())))),
        (LossAt::Document, Some(LossValue::CutFields(paths))),
        (LossAt::Document, None),
    ];
    for (at, kept) in cells {
        let loss = cell(8, 50, &at, kept.as_ref());
        let back: OutLoss =
            bson::deserialize_from_slice(&bson::serialize_to_vec(&loss).unwrap()).unwrap();
        assert_eq!(back, loss);
        let held = back.cell.as_ref().expect("a cell");
        assert_eq!(held.cap, 8);
        assert_eq!(held.parts().unwrap(), (at, kept.clone()));
        assert_eq!(
            loss.cut,
            matches!(kept, Some(LossValue::CutValue(_) | LossValue::CutFields(_))),
            "a cut value says so"
        );
        assert!(loss.image.is_none(), "a cell names no image");
        Record::of_entry(&entry_of(&loss, 1)).expect("the record's row derives");
    }
}

/// A record of a `document` collection is the body it always was, byte for byte, and one that carries no cell decodes as one.
#[test]
fn a_document_collections_record_keeps_the_form_it_had() {
    let image = bson::serialize_to_vec(&doc! { "_id": 1_i64, "v": "late" }).unwrap();
    let loss = OutLoss::of_document(DB, NAME, identity(), lost(50), Some(image), false);
    let bytes = bson::serialize_to_vec(&loss).unwrap();
    let doc: bson::Document = bson::deserialize_from_slice(&bytes).unwrap();
    assert_eq!(
        doc.keys().collect::<Vec<_>>(),
        ["db", "name", "physical", "loser", "image", "cut"],
        "no field of a cell is written"
    );
    let back: OutLoss = bson::deserialize_from_slice(&bytes).unwrap();
    assert_eq!(back.cell, None);
    let record = Record::of_entry(&entry_of(&back, 1)).unwrap();
    assert_eq!(record.window().unwrap(), None, "a document record is in no window");
}

/// The key of a cell's record is the logical name, the document, the window, the lost write and the place: another document, window,
/// stamp or place is another key; the same cell is the same key whatever value it was cut to, and the key of a document record is
/// not the key of a cell of the same document and stamp.
#[test]
fn a_cells_key_names_the_document_the_window_the_lost_write_and_the_place() {
    let v = value(1);
    let base = key_of(&cell(4, 50, &field("v"), Some(&v)), 1);
    assert_eq!(
        base,
        key_of(&cell(4, 50, &field("v"), Some(&value(2))), 1),
        "the value is no part of it"
    );
    assert_ne!(base, key_of(&cell(4, 50, &field("v"), Some(&v)), 2), "the document");
    assert_ne!(base, key_of(&cell(8, 50, &field("v"), Some(&v)), 1), "the window");
    assert_ne!(base, key_of(&cell(4, 51, &field("v"), Some(&v)), 1), "the lost write");
    assert_ne!(base, key_of(&cell(4, 50, &field("w"), Some(&v)), 1), "the place");
    assert_ne!(
        key_of(&cell(4, 50, &LossAt::Document, None), 1),
        key_of(&cell(4, 50, &field("_"), Some(&v)), 1),
        "the whole document is not a field named `_`"
    );
    let image = bson::serialize_to_vec(&doc! { "_id": 1_i64 }).unwrap();
    let whole = OutLoss::of_document(DB, NAME, identity(), lost(50), Some(image), false);
    assert_ne!(key_of(&whole, 1), key_of(&cell(4, 50, &LossAt::Document, None), 1));
    // a window is one range of the table: the keys of one document and one `K` share their first bytes, and the others do not
    let (a, b, c) = (
        key_of(&cell(4, 50, &field("v"), Some(&v)), 1),
        key_of(&cell(4, 90, &field("w"), Some(&v)), 1),
        key_of(&cell(8, 50, &field("v"), Some(&v)), 1),
    );
    assert_eq!(a[..26], b[..26]);
    assert_ne!(a[..26], c[..26]);
}

/// A record that names a cell with no window, a cell and an image, or a cell that does not decode is damaged, not guessed at.
#[test]
fn a_cell_that_cannot_be_read_is_a_damaged_record() {
    let ok = cell(4, 50, &field("v"), Some(&value(1)));
    assert!(Record::of_entry(&entry_of(&ok, 1)).is_ok());
    let mut no_window = ok.clone();
    no_window.cell.as_mut().unwrap().cap = 0;
    assert!(Record::of_entry(&entry_of(&no_window, 1)).is_err(), "no window");
    let mut garbled = ok.clone();
    garbled.cell.as_mut().unwrap().cell = vec![9, 9, 9];
    assert!(Record::of_entry(&entry_of(&garbled, 1)).is_err(), "a cell that does not decode");
    let mut both = ok;
    both.image = Some(bson::serialize_to_vec(&doc! { "_id": 1_i64 }).unwrap());
    assert!(Record::of_entry(&entry_of(&both, 1)).is_err(), "a cell beside an image");
}
