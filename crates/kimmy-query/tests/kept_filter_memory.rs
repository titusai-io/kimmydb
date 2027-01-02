//! What a filter takes for as long as it is kept, as the filter of an open change stream is, against
//! the figure that it is counted for (`Filter::held_bytes`), measured with a counting allocator.
//!
//! The figure must be at least what is held, for every shape: a smaller one would let watches take
//! more than their account. It may not be much more either, or the account would be full of nothing.
//!
//! One test function, so nothing else allocates while a filter is measured.

use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicIsize, Ordering};

use bson::Document;
use kimmy_query::filter::{Filter, SearchScope, held_at_least, matches, parse_subscription_filter};

struct Counting;

static LIVE: AtomicIsize = AtomicIsize::new(0);

fn block(ptr: *mut u8) -> isize {
    // SAFETY: `ptr` came from the system allocator and is live.
    (unsafe { libc::malloc_usable_size(ptr.cast()) } + 8) as isize
}

unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let ptr = unsafe { System.alloc(layout) };
        if !ptr.is_null() {
            LIVE.fetch_add(block(ptr), Ordering::Relaxed);
        }
        ptr
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        LIVE.fetch_sub(block(ptr), Ordering::Relaxed);
        unsafe { System.dealloc(ptr, layout) };
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        let ptr = unsafe { System.alloc_zeroed(layout) };
        if !ptr.is_null() {
            LIVE.fetch_add(block(ptr), Ordering::Relaxed);
        }
        ptr
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        let before = block(ptr);
        let new = unsafe { System.realloc(ptr, layout, new_size) };
        if !new.is_null() {
            LIVE.fetch_add(block(new) - before, Ordering::Relaxed);
        }
        new
    }
}

#[global_allocator]
static ALLOC: Counting = Counting;

fn live() -> isize {
    LIVE.load(Ordering::Relaxed)
}

/// `item` as often as it goes into 60,000 bytes with a comma behind each: about what a URL holds.
fn many(item: &str) -> String {
    vec![item; 60_000 / (item.len() + 1)].join(",")
}

/// `n` documents that `clause` makes of their numbers.
fn each(n: usize, clause: impl Fn(usize) -> String) -> String {
    (0..n).map(clause).collect::<Vec<_>>().join(",")
}

/// Name, the filter, and the most that its figure may be of what it takes.
fn shapes() -> Vec<(&'static str, String, f64)> {
    let listed = |item: &str| format!(r#"{{"a":{{"$in":[{}]}}}}"#, many(item));
    let schema = |inside: &str| format!(r#"{{"$jsonSchema":{{{inside}}}}}"#);
    let expr = |inside: &str| format!(r#"{{"$expr":{inside}}}"#);
    let mut out = vec![
        ("one field", r#"{"a":1}"#.to_string(), 2.0),
        ("numbers", listed("1"), 1.5),
        (
            "other numbers",
            format!(r#"{{"a":{{"$nin":[{}]}}}}"#, each(9_000, |i| i.to_string())),
            1.5,
        ),
        ("texts", listed(r#""abcdef""#), 1.5),
        ("lists of one", listed("[1]"), 1.5),
        ("empty lists", listed("[]"), 1.5),
        ("documents of one", listed(r#"{"b":1}"#), 1.5),
        ("all", format!(r#"{{"a":{{"$all":[{}]}}}}"#, many("7")), 1.5),
        ("an equal list", format!(r#"{{"a":[{}]}}"#, many("1")), 1.5),
        ("a long text", format!(r#"{{"a":"{}"}}"#, "x".repeat(60_000)), 1.5),
        ("a long path", format!(r#"{{"{}":1}}"#, "x.".repeat(30_000)), 1.5),
        ("types", format!(r#"{{"a":{{"$type":[{}]}}}}"#, many(r#""int""#)), 2.0),
        (
            "branches",
            format!(r#"{{"$or":[{}]}}"#, each(120, |i| format!(r#"{{"f{i}":{i}}}"#))),
            2.5,
        ),
        ("nor", format!(r#"{{"$nor":[{}]}}"#, each(120, |i| format!(r#"{{"f{i}":{i}}}"#))), 2.5),
        (
            "elemMatch",
            format!(r#"{{"a":{{"$elemMatch":{{"b":{{"$in":[{}]}}}}}}}}"#, many("1")),
            1.5,
        ),
        ("not", format!(r#"{{"a":{{"$not":{{"$in":[{}]}}}}}}"#, many("1")), 1.5),
        (
            "properties",
            schema(&format!(r#""properties":{{{}}}"#, each(5_000, |i| format!(r#""{i:x}":{{}}"#)))),
            1.8,
        ),
        ("items", schema(&format!(r#""items":[{}]"#, many("{}"))), 1.5),
        ("any of", schema(&format!(r#""anyOf":[{}]"#, many(r#"{"type":"object"}"#))), 1.8),
        (
            "enum",
            schema(&format!(
                r#""properties":{{"a":{{"enum":[{}]}}}}"#,
                each(9_000, |i| i.to_string())
            )),
            1.8,
        ),
        (
            "enum of lists",
            schema(&format!(
                r#""properties":{{"a":{{"enum":[{}]}}}}"#,
                each(6_000, |i| format!("[{i}]"))
            )),
            1.8,
        ),
        (
            "required",
            schema(&format!(r#""required":[{}]"#, each(6_000, |i| format!(r#""{i:x}""#)))),
            2.0,
        ),
        (
            "dependencies",
            schema(&format!(
                r#""dependencies":{{{}}}"#,
                each(3_000, |i| format!(r#""{i:x}":["a"]"#))
            )),
            2.0,
        ),
        (
            "a constant",
            expr(&format!(r#"{{"$in":["$a",[{}]]}}"#, each(240, |i| i.to_string()))),
            2.0,
        ),
        (
            "a list of fields",
            expr(&format!(r#"{{"$eq":["$a",[{}]]}}"#, each(200, |i| format!(r#""$f{i}""#)))),
            2.0,
        ),
        (
            "an object",
            expr(&format!(
                r#"{{"$eq":["$a",{{{}}}]}}"#,
                each(200, |i| format!(r#""f{i}":"$f{i}""#))
            )),
            2.0,
        ),
        (
            "a switch",
            expr(&format!(
                r#"{{"$switch":{{"branches":[{}],"default":1}}}}"#,
                each(80, |i| format!(r#"{{"case":"$f{i}","then":{i}}}"#))
            )),
            2.5,
        ),
        (
            "let",
            expr(&format!(
                r#"{{"$let":{{"vars":{{{}}},"in":"$$v0"}}}}"#,
                each(200, |i| format!(r#""v{i}":"$f{i}""#))
            )),
            2.0,
        ),
        (
            "dates",
            expr(&format!(r#"{{"$add":[{}]}}"#, each(100, |i| format!(r#"{{"$year":"$f{i}"}}"#)))),
            3.0,
        ),
        (
            "trims",
            expr(&format!(
                r#"{{"$concat":[{}]}}"#,
                each(80, |i| format!(r#"{{"$trim":{{"input":"$f{i}"}}}}"#))
            )),
            3.0,
        ),
        (
            "fields by name",
            expr(&format!(
                r#"{{"$add":[{}]}}"#,
                each(60, |i| format!(r#"{{"$getField":{{"field":"f{i}","input":"$$ROOT"}}}}"#))
            )),
            3.0,
        ),
    ];
    // The caches of each search went with the scope it was in.
    let patterns =
        each(32, |i| format!(r#"{{"a":{{"$regex":"(a|b)*a(a|b){{{}}}x"}}}}"#, 5 + i % 8));
    out.push(("patterns", format!(r#"{{"$or":[{patterns}]}}"#), 4.0));
    let words = each(12, |i| format!(r#""{i}":{{"pattern":"[a-z]{{{}}}"}}"#, 5 + i));
    out.push(("patterns of a schema", schema(&format!(r#""properties":{{{words}}}"#)), 4.0));
    out
}

fn parsed(text: &str) -> Filter {
    let json: serde_json::Value = serde_json::from_str(text).unwrap();
    let doc: Document = bson::serialize_to_document(&json).unwrap();
    parse_subscription_filter(&doc).unwrap()
}

#[test]
fn a_kept_filter_takes_no_more_than_it_is_counted_for() {
    let mut wrong = Vec::new();
    let text: String = (0..4_000_u32).map(|i| if i * i % 7 < 3 { 'a' } else { 'b' }).collect();
    let mut event = bson::doc! { "a": &text };
    event.extend((0..12).map(|i| (i.to_string(), bson::Bson::from(text.as_str()))));
    for (name, text, most) in shapes() {
        // What the first of a kind makes for all, such as a table of time zones.
        drop(parsed(&text));
        let before = live();
        let filter = parsed(&text);
        // An event on each of two threads: a pattern would keep a cache for each of them.
        for _ in 0..2 {
            std::thread::scope(|threads| {
                let thread = threads.spawn(|| {
                    let _caches = SearchScope::open();
                    matches(&filter, &event).unwrap_or_default();
                });
                // The end of the scope waits for the closure alone. What the thread had for itself
                // can still be there then, and is more than half of the smallest filter.
                thread.join().unwrap();
            });
        }
        let holds = (live() - before) as usize + std::mem::size_of::<Filter>();
        let figure = filter.held_bytes();
        let of = figure as f64 / holds as f64;
        println!(
            "{name:20} {:7} bytes of JSON hold {holds:9}, counted {figure:9}: {of:.2}",
            text.len()
        );
        let json: serde_json::Value = serde_json::from_str(&text).unwrap();
        let at_least = held_at_least(&bson::serialize_to_document(&json).unwrap());
        assert!(at_least <= figure, "{name}: at least {at_least}, counted {figure}");
        if of < 1.0 || of > most {
            wrong.push(format!("{name}: {of:.2}"));
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
}
