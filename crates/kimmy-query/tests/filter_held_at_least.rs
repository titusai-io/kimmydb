//! `held_at_least` says how much a filter takes without parsing it. It must never be over what the
//! parsed filter is counted for, and for long lists it must be most of it.

use bson::Document;
use kimmy_query::filter::{held_at_least, parse_subscription_filter};

fn list(item: &str) -> String {
    vec![item; 4_000].join(",")
}

/// A short one, for the places where a filter may have 256 parts only.
fn few(item: &str) -> String {
    vec![item; 100].join(",")
}

#[test]
fn a_filter_takes_at_least_what_it_is_said_to_before_it_is_parsed() {
    // The filter, and whether the bound is to be at least half of what the filter is counted for.
    let mut shapes: Vec<(String, bool)> = Vec::new();
    for item in ["1", "[1]", "[]", "[[1]]", r#""abcdef""#, r#"{"b":1}"#] {
        for op in ["$in", "$nin", "$all"] {
            shapes.push((format!(r#"{{"a":{{"{op}":[{}]}}}}"#, list(item)), true));
        }
    }
    let long = "x".repeat(60_000);
    // A schema's `enum` may not list a value twice.
    let each = (0..4_000).map(|n| n.to_string()).collect::<Vec<_>>().join(",");
    shapes.extend([
        (format!(r#"{{"a":"{long}"}}"#), true),
        (format!(r#"{{"a":{{"$gt":"{long}"}}}}"#), true),
        (format!(r#"{{"a":[{}]}}"#, list("[1]")), true),
        (format!(r#"{{"$or":[{{"a":{{"$in":[{}]}}}},{{"b":1}}]}}"#, list("[1]")), true),
        (format!(r#"{{"$and":[{{"$nor":[{{"a":{{"$eq":[{}]}}}}]}}]}}"#, list("1")), true),
        (format!(r#"{{"$expr":{{"$in":["$a",[{}]]}}}}"#, few("1")), false),
        (format!(r#"{{"$jsonSchema":{{"properties":{{"a":{{"enum":[{}]}}}}}}}}"#, each), false),
        (format!(r#"{{"a":{{"$not":{{"$in":[{}]}}}}}}"#, list("1")), false),
        (format!(r#"{{"a":{{"$all":[{}]}}}}"#, [r#"{"$elemMatch":{"b":1}}"#; 4].join(",")), false),
        (r#"{"a":{"$in":[{"$regex":"a"},1]}}"#.to_string(), false),
        // Of these the parsed filter keeps next to nothing of what is written.
        (format!(r#"{{"a":{{"$bitsAllSet":[{}]}}}}"#, list("0")), false),
        (format!(r#"{{"a":{{"$exists":[{}]}}}}"#, list("1")), false),
    ]);
    for (text, most_of_it) in shapes {
        let json: serde_json::Value = serde_json::from_str(&text).unwrap();
        let doc: Document = bson::serialize_to_document(&json).unwrap();
        let parsed = parse_subscription_filter(&doc);
        let held =
            parsed.unwrap_or_else(|e| panic!("{}: {e}", &text[..text.len().min(60)])).held_bytes();
        let at_least = held_at_least(&doc);
        let name = &text[..text.len().min(60)];
        assert!(at_least <= held, "{name}: {at_least} of {held}");
        assert!(!most_of_it || at_least >= held / 2, "{name}: {at_least} of {held}");
    }
}
