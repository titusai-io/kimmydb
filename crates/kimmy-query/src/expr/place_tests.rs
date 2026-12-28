//! What an operator only looks at is read where it is, and answers what a copy of it does; and a
//! variable that one place reads goes there, and is evaluated as often as one that is kept.

use bson::{Bson, Document, doc};
use proptest::prelude::*;

use super::*;

fn parsed(expr: impl Into<Bson>) -> Expr {
    Expr::parse(&expr.into()).unwrap()
}

/// The operand `x`, copied for the operator that has it.
fn made(x: Bson) -> Bson {
    doc! { "$cond": [true, x, 1] }.into()
}

#[test]
fn a_field_and_a_constant_are_read_where_they_are() {
    let doc = doc! { "a": "text", "d": { "x": { "y": [1, 2] } }, "v": [{ "x": 1 }], "n": 5 };
    let inner = doc.get_document("d").unwrap().get("x").unwrap();
    let y = inner.as_document().unwrap().get("y").unwrap();
    let scope = Scope::with_bindings(&doc, &[]);
    for (expr, at) in [
        ("$a".into(), doc.get("a").unwrap()),
        ("$d.x".into(), inner),
        ("$d.x.y".into(), y),
        ("$$ROOT.d.x".into(), inner),
        ("$$CURRENT.a".into(), doc.get("a").unwrap()),
        (doc! { "$ifNull": ["$gone", "$d.gone", "$d.x"] }.into(), inner),
        (doc! { "$ifNull": ["$gone", "$n.x", "$a.x"] }.into(), &NOTHING),
        ("$gone".into(), &NOTHING),
        ("$gone.x".into(), &NOTHING),
        ("$n.x".into(), &NOTHING),
    ] {
        let expr: Bson = expr;
        let expr = parsed(expr);
        let place = expr.place(&scope).unwrap().unwrap();
        assert!(std::ptr::eq(place, at), "{expr:?}: {place}");
    }
    for expr in [doc! { "$literal": { "a": 1 } }.into(), Bson::Int32(1)] {
        let expr: Bson = expr;
        assert_eq!(
            parsed(expr.clone()).place(&scope).unwrap(),
            Some(&parsed(expr).eval(&doc).unwrap())
        );
    }
    // What has to be made has no place.
    for expr in ["$v.x".into(), "$$ROOT".into(), "$$REMOVE".into(), made("$a".into())] {
        assert_eq!(parsed(expr).place(&scope).unwrap(), None);
    }
}

#[test]
fn a_variable_is_read_where_it_is_kept() {
    let (doc, value) = (doc! {}, Bson::from(doc! { "x": [1, 2], "v": [{ "x": 1 }] }));
    let bindings = [("p", &value)];
    let scope = Scope::with_bindings(&doc, &bindings);
    let place = |of: &str| {
        let expr = Expr::parse_with_vars(&of.into(), &["p".to_string()]).unwrap();
        expr.place(&scope).unwrap().map(std::ptr::from_ref)
    };
    let x = value.as_document().unwrap().get("x").unwrap();
    assert_eq!(place("$$p"), Some(std::ptr::from_ref(&value)));
    assert_eq!(place("$$p.x"), Some(std::ptr::from_ref(x)));
    assert_eq!(place("$$p.gone"), Some(std::ptr::from_ref(&NOTHING)));
    assert_eq!(place("$$p.v.x"), None);
}

/// For each variable of the outermost `$let`, in order, whether its value goes to what reads it.
fn once(expr: Document) -> Vec<bool> {
    let Expr::Let { once, .. } = parsed(expr) else { panic!("a `$let`") };
    once
}

#[test]
fn a_variable_goes_to_the_one_place_that_reads_it() {
    let of = |body: Bson| once(doc! { "$let": { "vars": { "x": "$a", "y": "$b" }, "in": body } });
    assert_eq!(of(doc! { "$size": "$$x" }.into()), [true, true]);
    assert_eq!(of(doc! { "$add": ["$$x", "$$y", "$$x.z"] }.into()), [false, true]);
    // Of two branches only one is evaluated: it is counted as two all the same.
    assert_eq!(of(doc! { "$cond": ["$$y", "$$x", "$$x"] }.into()), [false, true]);
    // What is evaluated for each element reads it as often; what goes in does once.
    for repeated in [
        doc! { "$map": { "input": "$$y", "in": "$$x" } },
        doc! { "$filter": { "input": "$$y", "cond": "$$x" } },
        doc! { "$filter": { "input": "$v", "limit": "$$y", "cond": "$$x" } },
        doc! { "$reduce": { "input": "$$y", "initialValue": 0, "in": "$$x" } },
        doc! { "$reduce": { "input": [1], "initialValue": "$$y", "in": "$$x" } },
        doc! { "$map": { "input": "$$y", "in": { "$let": { "vars": { "z": 1 }, "in": "$$x" } } } },
        doc! { "$map": { "input": "$$y", "in": { "$let": { "vars": { "z": "$$x" }, "in": 1 } } } },
    ] {
        assert_eq!(of(repeated.clone().into()), [false, true], "{repeated}");
    }
    // The loop is over behind it.
    let behind = doc! { "$add": [{ "$size": { "$map": { "input": [1], "in": 1 } } }, "$$x"] };
    assert_eq!(of(behind.into()), [true, true]);
    // The name bound again is another variable.
    let hidden = doc! { "$let": { "vars": { "x": "$$x" }, "in": { "$add": ["$$x", "$$x"] } } };
    assert_eq!(of(hidden.into()), [true, true]);
    let element = doc! { "$map": { "input": "$$x", "as": "x", "in": { "$add": ["$$x", "$$x"] } } };
    assert_eq!(of(element.into()), [true, true]);

    // One bound for each element is read once for each.
    let inner = parsed(doc! { "$map": { "input": "$v", "in": {
        "$let": { "vars": { "z": "$$this" }, "in": { "$size": "$$z" } }
    } } });
    let Expr::Map { body, .. } = inner else { panic!("a `$map`") };
    assert!(matches!(*body, Expr::Let { once, .. } if once == [true]));
}

/// Values, wide and nested enough that every operator below has something to do and to refuse.
fn a_value() -> impl Strategy<Value = Bson> {
    let leaf = prop_oneof![
        (-2..4i32).prop_map(Bson::Int32),
        (-2..4i32).prop_map(|n| Bson::Double(f64::from(n))),
        "[ab]{0,2}".prop_map(Bson::String),
        Just(Bson::Null),
        any::<bool>().prop_map(Bson::Boolean),
    ];
    let array = |inner| prop::collection::vec(inner, 0..5).prop_map(Bson::Array);
    let value = leaf.prop_recursive(3, 24, 4, move |inner| {
        let field = (prop::sample::select(vec!["a", "b"]), inner.clone());
        prop_oneof![
            3 => array(inner.boxed()),
            1 => prop::collection::vec(field, 0..3).prop_map(|fields| Bson::Document(
                fields.into_iter().map(|(k, v)| (k.into(), v)).collect()
            )),
        ]
    });
    prop_oneof![1 => value.clone(), 2 => array(value.boxed())]
}

/// Every operator that reads its operands where they are, over `x` and `y`.
fn readers(x: &Bson, y: &Bson, n: i32) -> Vec<Document> {
    let mut all = Vec::new();
    for op in ["$eq", "$ne", "$gt", "$gte", "$lt", "$lte", "$cmp", "$in", "$indexOfArray"] {
        all.push(doc! { op: [x, y] });
    }
    for op in ["$setEquals", "$setIsSubset", "$min", "$max", "$sum", "$avg", "$stdDevPop"] {
        all.push(doc! { op: [x, y] });
    }
    for op in ["$not", "$strLenCP", "$strLenBytes", "$size", "$first", "$last", "$isArray"] {
        all.push(doc! { op: [x] });
    }
    for op in ["$anyElementTrue", "$allElementsTrue", "$isNumber", "$binarySize", "$bsonSize"] {
        all.push(doc! { op: [x] });
    }
    for op in ["$min", "$max", "$sum", "$avg", "$stdDevPop", "$stdDevSamp"] {
        all.push(doc! { op: x });
    }
    for op in ["$firstN", "$lastN", "$minN", "$maxN"] {
        all.push(doc! { op: { "input": x, "n": 2 } });
    }
    all.push(doc! { "$arrayElemAt": [x, n] });
    all.push(doc! { "$slice": [x, n] });
    all.push(doc! { "$slice": [x, n, 2] });
    all.push(doc! { "$indexOfArray": [x, y, 1, n.abs()] });
    all.push(doc! { "$map": { "input": x, "in": ["$$this", y] } });
    all.push(doc! { "$filter": { "input": x, "cond": { "$gte": ["$$this", y] } } });
    all.push(doc! { "$filter": { "input": x, "cond": "$$this", "limit": 2 } });
    all.push(doc! { "$reduce": { "input": x, "initialValue": y, "in": ["$$this", "$$value"] } });
    all.push(doc! { "$sortArray": { "input": x, "sortBy": 1 } });
    all.push(doc! { "$zip": { "inputs": [x, y] } });
    all.push(doc! { "$zip": { "inputs": [x, y], "useLongestLength": true, "defaults": [y, x] } });
    all
}

/// Expressions over the variables x, y and z, each of which has a number for a value.
fn a_number() -> impl Strategy<Value = Bson> {
    let names = prop::sample::select(vec!["$$x", "$$y", "$$z"]);
    let leaf = prop_oneof![1 => (0..3i32).prop_map(Bson::Int32), 4 => names.prop_map(Bson::from)];
    leaf.prop_recursive(5, 40, 3, |inner| {
        let name = prop::sample::select(vec!["x", "y", "z"]);
        let two = (inner.clone(), inner.clone());
        prop_oneof![
            two.clone().prop_map(|(a, b)| doc! { "$add": [a, b] }),
            (two.clone(), two.clone(), name.clone()).prop_map(|((a, b), (c, _), name)| doc! {
                "$let": { "vars": { name: a, "w": b }, "in": { "$add": [c, "$$w"] } }
            }),
            (two.clone(), name.clone())
                .prop_map(|((a, b), name)| doc! { "$let": { "vars": { name: a }, "in": b } }),
            (two.clone(), inner.clone())
                .prop_map(|((a, b), c)| doc! { "$cond": [{ "$gt": [a, 2] }, b, c] }),
            (two.clone(), name.clone()).prop_map(|((a, b), name)| doc! {
                "$sum": { "$map": { "input": [a, 1], "as": name, "in": b } }
            }),
            (two.clone(), name).prop_map(|((a, b), name)| doc! { "$size": {
                "$filter": { "input": [1, 2, 3], "as": name, "limit": 2, "cond": { "$gt": [a, b] } }
            } }),
            (two, inner).prop_map(|((a, b), c)| doc! { "$reduce": {
                "input": [a, 1], "initialValue": b, "in": { "$add": ["$$value", c] }
            } }),
        ]
        .prop_map(Bson::from)
    })
}

/// `expr` with two more places in each `$let` that read its variables, and are never evaluated.
fn kept(expr: &Bson) -> Bson {
    match expr {
        Bson::Array(items) => items.iter().map(kept).collect::<Vec<_>>().into(),
        Bson::Document(doc) => {
            let mut doc: Document = doc.iter().map(|(k, v)| (k.clone(), kept(v))).collect();
            if let Ok(spec) = doc.get_document_mut("$let") {
                let names = spec.get_document("vars").unwrap().keys();
                let read: Vec<String> = names.map(|name| format!("$${name}")).collect();
                let body = spec.get("in").unwrap().clone();
                let read = doc! { "$add": ([&read[..], &read[..]].concat()) };
                spec.insert("in", doc! { "$cond": [true, body, read] });
            }
            doc.into()
        }
        other => other.clone(),
    }
}

proptest! {
    #![proptest_config(ProptestConfig { cases: 400, failure_persistence: None, ..ProptestConfig::default() })]

    #[test]
    fn what_is_read_in_place_answers_what_a_copy_does(a in a_value(), b in a_value(), n in -6..6i32) {
        let doc = doc! { "a": &a, "d": { "b": &b, "v": [{ "a": &a }, { "a": &b }, 1] } };
        let places = ["$a", "$d.b", "$$ROOT.a", "$$CURRENT.d.v", "$d.v.a", "$gone", "$a.b"];
        let mut places: Vec<Bson> = places.into_iter().map(Bson::from).collect();
        places.push(doc! { "$literal": &b }.into());
        places.push(doc! { "$ifNull": ["$gone", "$a.b", "$d.b"] }.into());
        for x in &places {
            for y in &places[..2] {
                let here = readers(x, y, n);
                let copied = readers(&made(x.clone()), &made(y.clone()), n);
                for (here, copied) in here.into_iter().zip(copied) {
                    let got = parsed(here.clone()).eval(&doc).map_err(|e| e.to_string());
                    let want = parsed(copied).eval(&doc).map_err(|e| e.to_string());
                    // As text: one NaN is the other.
                    prop_assert_eq!(format!("{got:?}"), format!("{want:?}"), "{} of {}", here, doc);
                }
            }
        }
    }

    #[test]
    fn a_variable_that_is_not_kept_is_evaluated_as_often_as_one_that_is(body in a_number()) {
        let expr = doc! { "$let": { "vars": { "x": 1, "y": 2, "z": 3 }, "in": body } }.into();
        let run = |expr: &Bson| {
            let before = NEEDED_EVALUATIONS.with(std::cell::Cell::get);
            let answer = Expr::parse(expr).unwrap().eval(&doc! {}).unwrap();
            (answer, NEEDED_EVALUATIONS.with(std::cell::Cell::get) - before)
        };
        prop_assert_eq!(run(&expr), run(&kept(&expr)), "{}", expr);
    }
}
