//! `$documents`: where it parses, what it gives, and what it refuses.

use bson::{Bson, Document, doc};

use crate::aggregate::{self, Limits, Stage};

fn refused_database(pipeline: &[Document]) -> String {
    aggregate::parse_database(pipeline).expect_err("must be refused").to_string()
}

fn refused(pipeline: &[Document]) -> String {
    aggregate::parse(pipeline).expect_err("must be refused").to_string()
}

/// Run a database-level pipeline over the empty input it starts from.
fn run(pipeline: &[Document]) -> Vec<Document> {
    run_with(pipeline, &Limits::default()).unwrap()
}

fn run_with(pipeline: &[Document], limits: &Limits) -> kimmy_core::Result<Vec<Document>> {
    let stages = aggregate::parse_database(pipeline)?;
    let mut docs = Vec::new();
    for stage in &stages {
        docs = aggregate::apply(stage, docs, limits)?;
    }
    Ok(docs)
}

#[test]
fn literal_documents_are_the_input_in_order() {
    let out = run(&[
        doc! {"$documents": [{"a": 2}, {"a": 1}, {"a": 3}]},
        doc! {"$match": {"a": {"$gte": 2}}},
    ]);
    assert_eq!(out, vec![doc! {"a": 2}, doc! {"a": 3}]);
}

#[test]
fn an_expression_is_evaluated_once_with_no_input_document() {
    let out = run(&[doc! {"$documents": {"$map": {
        "input": {"$range": [0, 3]}, "as": "i", "in": {"n": "$$i", "missing": "$field"}
    }}}]);
    assert_eq!(out, vec![doc! {"n": 0}, doc! {"n": 1}, doc! {"n": 2}]);
}

#[test]
fn an_empty_array_is_a_pipeline_over_nothing() {
    assert!(run(&[doc! {"$documents": []}]).is_empty());
    assert_eq!(run(&[doc! {"$documents": []}, doc! {"$count": "n"}]), vec![doc! {"n": 0}]);
}

#[test]
fn a_value_that_is_not_an_array_or_an_element_that_is_not_a_document_is_refused() {
    let err = run_with(&[doc! {"$documents": {"a": 1}}], &Limits::default()).unwrap_err();
    assert!(err.to_string().contains("an array of documents"), "{err}");
    let err = run_with(&[doc! {"$documents": "$x"}], &Limits::default()).unwrap_err();
    assert!(err.to_string().contains("it gave"), "{err}");
    let err = run_with(&[doc! {"$documents": [{"a": 1}, 2]}], &Limits::default()).unwrap_err();
    assert!(err.to_string().contains("element 1 is"), "{err}");
}

#[test]
fn the_documents_count_against_the_document_limit() {
    let limits = Limits { max_documents: Some(2), ..Default::default() };
    let err =
        run_with(&[doc! {"$documents": [{"a": 1}, {"a": 2}, {"a": 3}]}], &limits).unwrap_err();
    assert!(matches!(err, kimmy_core::Error::Limit(_)), "{err:?}");
    assert!(err.to_string().contains("$documents produced 3 documents"), "{err}");
}

#[test]
fn a_database_pipeline_begins_with_documents() {
    for pipeline in [vec![], vec![doc! {"$match": {}}], vec![doc! {"$limit": 1}]] {
        let err = refused_database(&pipeline);
        assert!(err.contains("begins with $documents"), "{pipeline:?}: {err}");
    }
}

#[test]
fn documents_anywhere_else_is_refused() {
    let later = refused_database(&[doc! {"$documents": []}, doc! {"$documents": []}]);
    assert!(later.contains("first stage of a database-level pipeline"), "{later}");
    // The collection route's pipeline.
    let on_collection = refused(&[doc! {"$documents": []}]);
    assert!(on_collection.contains("first stage of a database-level pipeline"), "{on_collection}");
    let in_facet =
        refused_database(&[doc! {"$documents": []}, doc! {"$facet": {"f": [{"$documents": []}]}}]);
    assert!(in_facet.contains("first stage of a database-level pipeline"), "{in_facet}");
    let in_lookup = refused_database(&[
        doc! {"$documents": []},
        doc! {"$lookup": {"from": "c", "pipeline": [{"$documents": []}], "as": "j"}},
    ]);
    assert!(in_lookup.contains("first stage of a database-level pipeline"), "{in_lookup}");
    // A `$unionWith` that names a collection reads it: its pipeline is not a source.
    let union_with_coll =
        refused(&[doc! {"$unionWith": {"coll": "c", "pipeline": [{"$documents": []}]}}]);
    assert!(union_with_coll.contains("first stage"), "{union_with_coll}");
}

#[test]
fn a_union_with_no_coll_takes_a_pipeline_that_begins_with_documents() {
    let stages =
        aggregate::parse(&[doc! {"$unionWith": {"pipeline": [{"$documents": [{"a": 1}]}]}}])
            .unwrap();
    match &stages[..] {
        [Stage::UnionWith(spec)] => {
            assert_eq!(spec.coll, None);
            assert!(matches!(spec.stages[..], [Stage::Documents(_)]));
        }
        other => panic!("{other:?}"),
    }
    assert!(aggregate::foreign_collections(&stages).is_empty());
    let without = refused(&[doc! {"$unionWith": {"pipeline": [{"$match": {}}]}}]);
    assert!(without.contains("begins with $documents"), "{without}");
    let neither = refused(&[doc! {"$unionWith": {}}]);
    assert!(neither.contains("needs `coll`"), "{neither}");
}

#[test]
fn a_lookup_without_from_stays_refused() {
    let err = refused_database(&[
        doc! {"$documents": []},
        doc! {"$lookup": {"pipeline": [{"$documents": [{"a": 1}]}], "as": "j"}},
    ]);
    assert!(err.contains("from"), "{err}");
}

#[test]
fn a_database_pipeline_may_end_in_a_write() {
    let stages = aggregate::parse_database(&[
        doc! {"$documents": [{"_id": 1}]},
        doc! {"$merge": {"into": "daily"}},
    ])
    .unwrap();
    assert!(matches!(stages.last(), Some(Stage::Merge(_))));
    let stages =
        aggregate::parse_database(&[doc! {"$documents": [{"_id": 1}]}, doc! {"$out": "daily"}])
            .unwrap();
    assert!(matches!(stages.last(), Some(Stage::Out(_))));
}

#[test]
fn the_stage_is_named_documents() {
    let stages =
        aggregate::parse_database(&[doc! {"$documents": [Bson::Document(doc! {})]}]).unwrap();
    assert_eq!(stages[0].name(), "$documents");
}

#[test]
fn a_union_with_no_coll_is_refused_inside_a_facet_or_a_lookup_at_any_depth() {
    let in_facet = refused_database(&[
        doc! {"$documents": []},
        doc! {"$facet": {"f": [{"$unionWith": {"pipeline": [{"$documents": [{"a": 1}]}]}}]}},
    ]);
    assert!(in_facet.contains("not taken inside a $facet or a $lookup"), "{in_facet}");
    let in_lookup = refused(&[doc! {"$lookup": {
        "from": "c", "let": {"x": [{"a": 1}]}, "as": "j",
        "pipeline": [{"$unionWith": {"pipeline": [{"$documents": "$$x"}]}}]
    }}]);
    assert!(in_lookup.contains("not taken inside a $facet or a $lookup"), "{in_lookup}");
    // Deeper: a `$unionWith` of a collection inside the `$lookup`, and the one without a `coll`
    // inside that.
    let deeper = refused(&[doc! {"$lookup": {
        "from": "c", "as": "j",
        "pipeline": [{"$unionWith": {"coll": "d", "pipeline": [
            {"$unionWith": {"pipeline": [{"$documents": []}]}}
        ]}}]
    }}]);
    assert!(deeper.contains("not taken inside a $facet or a $lookup"), "{deeper}");
    // Outside them, at any depth of `$unionWith`, it is taken.
    aggregate::parse(&[doc! {"$unionWith": {"coll": "d", "pipeline": [
        {"$unionWith": {"pipeline": [{"$documents": [{"a": 1}]}]}}
    ]}}])
    .unwrap();
}

#[test]
fn an_unknown_variable_in_documents_is_refused_at_parse() {
    let err = refused_database(&[doc! {"$documents": "$$unknown"}]);
    assert!(err.contains("unknown"), "{err}");
}

#[test]
fn the_documents_are_held_to_the_memory_limit() {
    let limits =
        Limits { buffer: crate::budget::BufferBudget::new(16 << 10), ..Default::default() };
    let pad = "x".repeat(1024);
    let docs: Vec<Bson> = (0..64).map(|i| Bson::Document(doc! {"i": i, "pad": &pad})).collect();
    let err = run_with(&[doc! {"$documents": docs}], &limits).unwrap_err();
    assert!(matches!(err, kimmy_core::Error::ValueTooLarge { .. }), "{err:?}");
    let small: Vec<Bson> = (0..4).map(|i| Bson::Document(doc! {"i": i, "pad": &pad})).collect();
    assert_eq!(run_with(&[doc! {"$documents": small}], &limits).unwrap().len(), 4);
}

#[test]
fn the_documents_of_an_array_are_expressions() {
    let out = run(&[doc! {"$documents": [{"p": "$5", "q": {"$literal": "$5"}, "r": 1}]}]);
    assert_eq!(out, vec![doc! {"q": "$5", "r": 1}]);
}
