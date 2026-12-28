//! A search in steps answers as the engine does, and it ends at the deadline.

use std::time::{Duration, Instant};

use proptest::prelude::*;

use super::{ALWAYS_IN_STEPS, RegexMatch, RegexPattern};
use crate::deadline::{Deadline, looks_of};
use crate::error::Error;

type Answers = (bool, Option<RegexMatch>, Vec<RegexMatch>);

/// Whether there is a match is asked of the engine by its search for the first: its quicker test
/// goes on behind a match of no width that lies inside a character, and overlooks one that began
/// before it, as that of `é` for the pattern `\B|é`.
fn answers(pattern: &RegexPattern, text: &str) -> Answers {
    let first = pattern.first_match(text).unwrap();
    (first.is_some(), first, pattern.find_all(text).unwrap())
}

fn in_steps(pattern: &RegexPattern, text: &str) -> Answers {
    ALWAYS_IN_STEPS.set(true);
    let found = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        (pattern.is_match(text).unwrap(), answers(pattern, text))
    }));
    ALWAYS_IN_STEPS.set(false);
    let (matches, (_, first, all)) = found.expect("a search in steps");
    (matches, first, all)
}

/// Every pattern over every text, those whose matches have no width among them: such a match counts
/// between two characters and not inside one, and `\B` and `$` look at what stands beside it.
#[test]
fn a_search_in_steps_answers_as_the_engine_over_every_pair() {
    let patterns = [
        "",
        "a",
        "a*",
        "a+?",
        "a*?",
        "(a)|(b)",
        "(a|ab)(c|bcd)(d*)",
        "^",
        "$",
        "^$",
        "(?m)^",
        "(?m)$",
        "(?m)^a$",
        r"\b",
        r"\B",
        r"\ba",
        r"a\b",
        r"\Bb\B",
        r"\B|(é)",
        "é",
        "[^a]",
        ".",
        "(?s).",
        ".*b",
        ".*?b",
        "(a*)+",
        "(a*)*b",
        "(|a)+",
        "(a|b)*a(a|b){3}[^ab]",
        "日|é+",
        r"\d{2,3}?",
        "(?i)É",
        "(x*)(y?)(z+)?",
        r"(\b)(a?)(\B)",
        "a{0}",
        "[[:^ascii:]]",
        r"\W\w",
        "(?R)$",
        "(?mR)^$",
        r"\A",
        r"a\z",
    ];
    let texts = [
        "",
        "a",
        "b",
        "é",
        "日",
        "ab",
        "aab",
        "abcd",
        "aé",
        "éa",
        "a é b",
        "日本",
        "a\nb",
        "\n",
        "\r\n",
        "a\r\nb\r\n",
        "abababab",
        "aaaa!",
        "bbabab\u{e9}",
        "bébéb",
        "12 1234",
        "xxyz",
        " a b ",
        "a😀b",
        "😀",
        "ÉÉ é",
        "aa\n\naa",
    ];
    for pattern in patterns {
        let compiled = RegexPattern::new(pattern, "").unwrap();
        for text in texts {
            let (one, other) = (answers(&compiled, text), in_steps(&compiled, text));
            assert_eq!(one, other, "{pattern:?} over {text:?}");
        }
    }
}

fn a_pattern() -> impl Strategy<Value = String> {
    let leaf = prop_oneof![
        8 => prop::sample::select(vec!["a", "b", "c", "é", "日", " ", "1", "\\n", "\\r"]),
        4 => prop::sample::select(vec![
            ".", "[ab]", "[^a]", "\\w", "\\W", "\\d", "[a-é]", "[^\\x00-\\x7f]", "(?s:.)", "(?i:A)",
        ]),
        3 => prop::sample::select(vec![
            "^", "$", "\\b", "\\B", "(?m:^)", "(?m:$)", "\\A", "\\z", "", "\\b{start}", "\\b{end}",
        ]),
    ]
    .prop_map(str::to_string);
    leaf.prop_recursive(5, 24, 4, |inner| {
        let of =
            prop::sample::select(vec!["*", "+", "?", "*?", "+?", "??", "{2}", "{1,3}", "{0,2}?"]);
        prop_oneof![
            4 => prop::collection::vec(inner.clone(), 1..4).prop_map(|parts| parts.concat()),
            3 => prop::collection::vec(inner.clone(), 2..4)
                .prop_map(|parts| format!("(?:{})", parts.join("|"))),
            2 => inner.clone().prop_map(|p| format!("({p})")),
            3 => (inner, of).prop_map(|(p, times)| format!("(?:{p}){times}")),
        ]
    })
}

fn a_text() -> impl Strategy<Value = String> {
    let part = prop::sample::select(vec![
        "a", "a", "a", "b", "b", "c", "é", "日", " ", "1", "\n", "\r", "\r\n", "A", "😀",
    ]);
    prop::collection::vec(part, 0..24).prop_map(|parts| parts.concat())
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(3000))]

    #[test]
    fn a_search_in_steps_answers_as_the_engine(
        pattern in a_pattern(),
        texts in prop::collection::vec(a_text(), 1..6),
        options in prop::sample::select(vec!["", "", "i", "m", "s", "ims"]),
    ) {
        let Ok(compiled) = RegexPattern::new(&pattern, options) else { return Ok(()) };
        for text in &texts {
            let (one, other) = (answers(&compiled, text), in_steps(&compiled, text));
            prop_assert_eq!(one, other, "{:?} {:?} over {:?}", pattern, options, text);
        }
    }
}

/// `a` and `b` in no order, for which the automaton of the pattern below has a state of its own at
/// nearly every byte.
fn mixed(bytes: usize) -> String {
    let mut seed = 7_u64;
    let mut next = || {
        seed = seed.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1);
        if seed >> 63 == 0 { 'a' } else { 'b' }
    };
    (0..bytes).map(|_| next()).collect()
}

/// A pattern of forty bytes over a long text took over a minute, and nothing could end it.
#[test]
fn a_long_search_ends_at_the_deadline() {
    let pattern = RegexPattern::new("(a|b)*a(a|b){3000}[^ab]", "").unwrap();
    let text = mixed(4 << 20);
    for search in [
        (|p, t| p.is_match(t).map(|_| ())) as fn(&RegexPattern, &str) -> crate::Result<()>,
        |p, t| p.first_match(t).map(|_| ()),
        |p, t| p.find_all(t).map(|_| ()),
    ] {
        let began = Instant::now();
        let _scope = Deadline::scope(Some(Duration::from_millis(300)));
        assert!(matches!(search(&pattern, &text), Err(Error::DeadlineExceeded)));
        assert!(began.elapsed() < Duration::from_secs(5), "{:?}", began.elapsed());
    }
}

/// A thousand groups in a loop are carried along a thousand ways at every byte. The text is short
/// for the pattern alone, and the engine was at it for minutes.
#[test]
fn a_search_for_many_groups_ends_at_the_deadline() {
    let groups = vec!["(a)|(b)"; 500].join("|");
    let pattern = RegexPattern::new(&format!("(?:{groups})*"), "").unwrap();
    let text = mixed(80_000);
    assert!(pattern.is_match(&text).unwrap());
    for search in [
        (|p, t| p.first_match(t).map(|_| ())) as fn(&RegexPattern, &str) -> crate::Result<()>,
        |p, t| p.find_all(t).map(|_| ()),
    ] {
        let began = Instant::now();
        let _scope = Deadline::scope(Some(Duration::from_millis(300)));
        assert!(matches!(search(&pattern, &text), Err(Error::DeadlineExceeded)));
        assert!(began.elapsed() < Duration::from_secs(5), "{:?}", began.elapsed());
    }
    // Within the bound the places are the same whoever finds them.
    let short = &text[..40];
    assert_eq!(answers(&pattern, short), in_steps(&pattern, short));
}

/// The places of the groups are looked for in steps too, and a long text is looked at as often as
/// it is long whatever the pattern.
#[test]
fn a_long_search_looks_at_the_deadline_all_along_the_text() {
    let text = mixed(64 << 10);
    for (pattern, times) in [("(a|b)*a(a|b){30}[^ab]", 1), ("((a|b)*)a(a|b){30}$", 3)] {
        let pattern = RegexPattern::new(pattern, "").unwrap();
        ALWAYS_IN_STEPS.set(true);
        let (found, looks) = looks_of(|| pattern.first_match(&text));
        ALWAYS_IN_STEPS.set(false);
        found.unwrap();
        let least = times * (text.len() / 4096) as u64;
        assert!(looks >= least, "{looks} of {least}");
    }
}

/// A short text, or an ordinary pattern over a long one, is given to the engine.
#[test]
fn an_ordinary_search_is_the_engines() {
    let ordinary = RegexPattern::new("^[a-z0-9._]+@example\\.com$", "").unwrap();
    assert!(!ordinary.is_match(&mixed(64 << 10)).unwrap());
    assert!(ordinary.stepped.get().is_none());
}
