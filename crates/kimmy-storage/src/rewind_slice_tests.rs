//! The rewind's reading of the removal records: the cases the integration rows cannot build by the
//! public API.

use kimmy_core::{
    ChunkSource, DocId, Epoch, Hlc, NodeId, ProviderConfig, Removal, RemovedRow, SetRank, Stamp,
    VectorConfig, VectorRecord,
};

use crate::Engine;

fn engine() -> (Engine, tempfile::TempDir) {
    let dir = tempfile::tempdir().unwrap();
    let engine = Engine::open(&dir.path().join("kimmy.redb")).unwrap();
    engine.create_collection("shop", "orders").unwrap();
    let config = VectorConfig {
        fields: vec!["text".into()],
        provider: ProviderConfig::Byo {},
        dim: 2,
        metric: Default::default(),
        document_prefix: None,
        query_prefix: None,
        chunk: Default::default(),
    };
    engine.configure_vectors("shop", "orders", config).unwrap();
    (engine, dir)
}

fn chunk(n: u32, stamp: Stamp, set: Hlc, text: &str) -> VectorRecord {
    VectorRecord {
        source: DocId::Int64(1),
        chunk: n,
        source_hlc: stamp.hlc,
        source_node: stamp.node,
        source_epoch: stamp.epoch,
        source_lives: Vec::new(),
        marker: false,
        set,
        vector: vec![n as f32, 1.0],
        text: text.into(),
        config: None,
        source_oldest: Some(stamp.hlc),
        text_fp: None,
    }
}

fn id(n: u32) -> DocId {
    VectorRecord::id(&ChunkSource::from(&DocId::Int64(1)), n)
}

fn the_text(engine: &Engine) -> Vec<String> {
    let shadow = engine.vector_collection("shop", "orders").unwrap().unwrap();
    engine.get_vectors(&shadow, &DocId::Int64(1)).unwrap().into_iter().map(|r| r.text).collect()
}

/// A removal record at `ahead`, a time after every stamp the engine holds, naming `rows`.
fn name_the_removal(engine: &Engine, rows: Vec<RemovedRow>) -> Hlc {
    let shadow = engine.vector_collection("shop", "orders").unwrap().unwrap();
    let ahead = Hlc::new(crate::physical_now_ms() + 5_000, 0);
    crate::vector_removal::put_by_hand(
        engine,
        ahead,
        shadow.id,
        &Removal { source: DocId::Int64(1), rows, refused: Vec::new() },
    )
    .unwrap();
    ahead
}

fn row(n: u32, stamp: Stamp, set: Hlc) -> RemovedRow {
    RemovedRow {
        id: id(n),
        stamp,
        rank: SetRank { source_stamp: stamp, set, lives: Vec::new(), marker: false },
        oldest: None,
        empty_set: None,
        // The record is minted at `ahead`, and a removal by this member's own write has its time for its cause.
        cause: Some(Hlc::new(crate::physical_now_ms() + 5_000, 0)),
    }
}

#[test]
fn a_removed_key_with_no_entry_at_or_below_the_target_stops_the_rewind_and_names_the_document() {
    let (engine, _dir) = engine();
    let early = Stamp::new(Hlc::new(1, 0), NodeId::from_bytes([1; 16]), Epoch::ZERO);
    name_the_removal(&engine, vec![row(5, early, Hlc::new(1, 0))]);
    let answer = engine.rewind_to(Hlc::new(crate::physical_now_ms(), 0));
    let message = answer.expect_err("CLAIM: the rewind stops").to_string();
    assert!(
        message.contains("cannot rewind") && message.contains("shop.orders 1"),
        "CLAIM: it stops with a missing-vectors refusal and names the source document: {message}"
    );
}

#[test]
fn of_rows_from_two_sets_in_one_record_only_the_higher_set_is_put_back_from_the_log() {
    let (engine, _dir) = engine();
    let shadow = engine.vector_collection("shop", "orders").unwrap().unwrap();
    let stamp =
        Stamp::new(Hlc::new(crate::physical_now_ms() - 2_000, 0), engine.node_id(), engine.epoch());
    let set = Hlc::new(crate::physical_now_ms() - 1_900, 0);
    let held = [chunk(0, stamp, set, "zero"), chunk(1, stamp, set, "one")];
    assert_eq!(engine.put_vectors(&shadow, &DocId::Int64(1), &held).unwrap(), 2);
    let t = Hlc::new(crate::physical_now_ms(), 0);
    std::thread::sleep(std::time::Duration::from_millis(5));
    // Both rows go, with no entry, and the record names them under two different sets.
    engine
        .write_batch(crate::WriterHolder::Embedding, |scope| {
            let run = engine.read_run_in(scope.txn(), &shadow, &DocId::Int64(1))?;
            engine.remove_vector_rows_in(
                scope.txn(),
                &shadow,
                &DocId::Int64(1),
                crate::vector_removal::Cause::ThisWrite,
                run.rows.iter(),
            )?;
            scope.note_written();
            Ok(())
        })
        .unwrap();
    assert_eq!(the_text(&engine), Vec::<String>::new(), "premise: both rows are gone");
    let mut record = engine.vector_removals().unwrap().remove(0);
    assert_eq!(record.removal.rows.len(), 2, "premise: one record names both");
    record.removal.rows[1].rank.set = Hlc::new(set.wall_ms + 7, 0);
    crate::vector_removal::put_by_hand(&engine, record.time, record.collection, &record.removal)
        .unwrap();
    engine.rewind_to(t).unwrap();
    assert_eq!(
        the_text(&engine),
        ["one"],
        "CLAIM: document-scoped rewind puts back only the highest set at the target, never rows from two sets"
    );
}

/// An engine whose two rows of one document were removed after `t` by a write of its own, and the record naming them.
fn two_rows_removed_after_t() -> (Engine, tempfile::TempDir, Hlc, kimmy_core::RemovalRecord) {
    let (engine, dir) = engine();
    let shadow = engine.vector_collection("shop", "orders").unwrap().unwrap();
    let stamp =
        Stamp::new(Hlc::new(crate::physical_now_ms() - 2_000, 0), engine.node_id(), engine.epoch());
    let set = Hlc::new(crate::physical_now_ms() - 1_900, 0);
    let held = [chunk(0, stamp, set, "zero"), chunk(1, stamp, set, "one")];
    assert_eq!(engine.put_vectors(&shadow, &DocId::Int64(1), &held).unwrap(), 2);
    let t = Hlc::new(crate::physical_now_ms(), 0);
    std::thread::sleep(std::time::Duration::from_millis(5));
    engine
        .write_batch(crate::WriterHolder::Embedding, |scope| {
            let run = engine.read_run_in(scope.txn(), &shadow, &DocId::Int64(1))?;
            engine.remove_vector_rows_in(
                scope.txn(),
                &shadow,
                &DocId::Int64(1),
                crate::vector_removal::Cause::ThisWrite,
                run.rows.iter(),
            )?;
            scope.note_written();
            Ok(())
        })
        .unwrap();
    let record = engine.vector_removals().unwrap().remove(0);
    assert_eq!(record.removal.rows.len(), 2, "premise: one record names both");
    assert!(record.time > t, "premise: the record is above the target");
    (engine, dir, t, record)
}

/// The cause is compared to the target with "above": a removal whose cause is the target itself had happened at it.
#[test]
fn a_row_whose_cause_is_at_the_target_is_not_put_back_and_one_above_it_is() {
    let (engine, _dir, t, mut record) = two_rows_removed_after_t();
    record.removal.rows[0].cause = Some(t);
    crate::vector_removal::put_by_hand(&engine, record.time, record.collection, &record.removal)
        .unwrap();
    engine.rewind_to(t).unwrap();
    assert_eq!(
        the_text(&engine),
        ["one"],
        "CLAIM: the row ended at the target stays ended; the row ended above it is put back"
    );
}

/// A cause that cannot be known is never guessed: the rewind stops and names the document.
#[test]
fn a_row_whose_cause_cannot_be_known_stops_the_rewind_and_names_the_document() {
    let (engine, _dir, t, mut record) = two_rows_removed_after_t();
    record.removal.rows[1].cause = None;
    crate::vector_removal::put_by_hand(&engine, record.time, record.collection, &record.removal)
        .unwrap();
    let message = engine.rewind_to(t).expect_err("CLAIM: the rewind stops").to_string();
    assert!(
        message.contains("cannot rewind") && message.contains("#1"),
        "CLAIM: it stops with today's refusal and names the row whose cause it cannot read: {message}"
    );
    assert_eq!(the_text(&engine), Vec::<String>::new(), "CLAIM: and it put nothing back");
}
