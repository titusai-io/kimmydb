//! A search in steps answers as the engine does, and it ends at the deadline.

use std::time::{Duration, Instant};

use proptest::prelude::*;

use super::{ENGINE_LIMIT, RegexMatch, RegexPattern, TEST_LIMIT};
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
    let (matches, (_, first, all)) =
        with_limit(0, || (pattern.is_match(text).unwrap(), answers(pattern, text)));
    (matches, first, all)
}

/// `work` with another bound of what is left to the engine.
fn with_limit<T>(limit: u64, work: impl FnOnce() -> T) -> T {
    TEST_LIMIT.set(limit);
    let done = std::panic::catch_unwind(std::panic::AssertUnwindSafe(work));
    TEST_LIMIT.set(ENGINE_LIMIT);
    done.unwrap_or_else(|panic| std::panic::resume_unwind(panic))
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
        let each = each_way(pattern, "").unwrap();
        for text in texts {
            let answers = all_the_same(&each, text);
            assert!(answers.is_ok(), "{pattern:?} over {text:?}: {}", answers.unwrap_err());
        }
    }
}

/// A pattern built to test with, with its groups, and with so many more groups that what a search
/// needs for them is given back after it. The last are not in any text here.
fn each_way(pattern: &str, options: &str) -> crate::Result<[RegexPattern; 3]> {
    let more = "(q)".repeat(130);
    let many = RegexPattern::with_groups(&format!("(?:{pattern})|{more}"), options)?;
    assert!(many.search_bytes() > super::REGEX_CACHE_LIMIT_BYTES);
    let grouped = RegexPattern::with_groups(pattern, options)?;
    Ok([RegexPattern::new(pattern, options)?, grouped, many])
}

/// The three give one answer, by the engine and in steps: the first has no groups to tell.
fn all_the_same([tested, grouped, many]: &[RegexPattern; 3], text: &str) -> Result<(), String> {
    let same = |what: &str, one: Answers, other: Answers| {
        if one == other { Ok(()) } else { Err(format!("{what}: {one:?} and {other:?}")) }
    };
    let cut = |(is, first, all): Answers, groups: usize| {
        let cut = |mut m: RegexMatch| {
            assert!(m.groups.len() >= groups, "{} groups", m.groups.len());
            assert!(m.groups[groups..].iter().all(Option::is_none) || groups == 0);
            m.groups.truncate(groups);
            m
        };
        (is, first.map(cut), all.into_iter().map(cut).collect())
    };
    let want = answers(grouped, text);
    let groups = grouped.groups - 1;
    assert!(tested.search_bytes() == 0 && tested.groups == 1);
    same("in steps", want.clone(), in_steps(grouped, text))?;
    same("with many groups", want.clone(), cut(answers(many, text), groups))?;
    same("with many groups, in steps", want.clone(), cut(in_steps(many, text), groups))?;
    same("without groups", cut(want.clone(), 0), answers(tested, text))?;
    same("without groups, in steps", cut(want, 0), in_steps(tested, text))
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
        let Ok(each) = each_way(&pattern, options) else { return Ok(()) };
        for text in &texts {
            let answers = all_the_same(&each, text);
            prop_assert!(answers.is_ok(), "{:?} {:?} {:?}: {:?}", pattern, options, text, answers);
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
    let pattern = RegexPattern::with_groups(&format!("(?:{groups})*"), "").unwrap();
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
        let pattern = RegexPattern::with_groups(pattern, "").unwrap();
        let (found, looks) = with_limit(0, || looks_of(|| pattern.first_match(&text)));
        found.unwrap();
        let least = times * (text.len() / 4096) as u64;
        assert!(looks >= least, "{looks} of {least}");
    }
}

/// The search back from the end of a match, for where it starts, looks at the deadline too: it is
/// what a search for the match does more than a test, here over a match of the whole text.
#[test]
fn the_search_for_the_start_of_a_match_looks_at_the_deadline() {
    let text = "a".repeat(64 << 10);
    let pattern = RegexPattern::new("a+$", "").unwrap();
    let (tested, there) = with_limit(0, || looks_of(|| pattern.is_match(&text)));
    let (found, all) = with_limit(0, || looks_of(|| pattern.first_match(&text)));
    assert!(tested.unwrap());
    assert_eq!(found.unwrap().map(|m| (m.start, m.end)), Some((0, text.len())));
    let least = (text.len() / 4096) as u64;
    assert!(there >= least && all - there >= least, "{there} and {all} of {least}");
}

/// The engine carries the places of the groups along, so they count in what is left to it: here the
/// match is still the engine's to find, and its groups are not.
#[test]
fn the_groups_count_in_what_is_left_to_the_engine() {
    let text = mixed(1_000);
    let groups = vec!["(a)|(b)"; 20].join("|");
    let grouped = RegexPattern::with_groups(&format!("(?:{groups})*"), "").unwrap();
    let tested = RegexPattern::new(&format!("(?:{groups})*"), "").unwrap();
    let again = if grouped.again { text.len() } else { 0 };
    let (limit, looked) = ((text.len() * (grouped.size + again)) as u64, answers(&grouped, &text));
    assert!(grouped.stepped.get().is_none(), "the engine's, by its own bound");
    let bounded = with_limit(limit, || {
        assert!(tested.is_match(&text).unwrap() && grouped.is_match(&text).unwrap());
        assert!(tested.stepped.get().is_none() && grouped.stepped.get().is_none());
        answers(&grouped, &text)
    });
    assert!(grouped.stepped.get().is_some(), "the groups are looked for in steps");
    assert_eq!(bounded, looked);
}

/// A short text, or an ordinary pattern over a long one, is given to the engine.
#[test]
fn an_ordinary_search_is_the_engines() {
    let ordinary = RegexPattern::new("^[a-z0-9._]+@example\\.com$", "").unwrap();
    assert!(!ordinary.is_match(&mixed(64 << 10)).unwrap());
    assert!(ordinary.stepped.get().is_none());
}
