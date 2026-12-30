//! The `$regex` facility: a pattern compiled once under its flags, and the budget
//! that bounds what a filter, a pipeline, an update or a schema may hold of them.
//!
//! It lives here, beside the `$jsonSchema` engine that compiles `pattern`s with it
//! (ADR-257), so that `kimmy-storage` can parse a validator without depending on
//! the query crate (ADR-181). `kimmy-query` re-exports it from `filter`.

use std::sync::{Arc, Mutex, OnceLock};

use regex_automata::nfa::thompson::{Compiler, NFA, WhichCaptures};
use regex_automata::util::captures::Captures;
use regex_automata::{Anchored, Input, Match, meta};
use regex_syntax::ast::{self, Ast};
use regex_syntax::hir::{self, Hir};

use crate::deadline;
use crate::error::{Error, Result};

mod stepped;
#[cfg(test)]
mod stepped_tests;
use stepped::{Search, Stepped};

/// The most memory one `$regex` pattern may compile to: 1 MiB, as the engine
/// counts the automaton it builds (`regex`'s own default is 10 MiB).
///
/// A compiled pattern is kept in the parsed filter for the life of the
/// request, so its size is held, not passed through. Most patterns compile to
/// a few kilobytes; what reaches the limit is a Unicode class repeated many
/// times — a Unicode word class such as `[\p{Alphabetic}\p{M}\p{Nd}\p{Pc}]` (what
/// `\w` meant before it became ASCII, ADR-260) is some 55 KiB, so twenty of them
/// are about 1 MiB and two hundred and nine would be 11 MiB.
pub const REGEX_PATTERN_LIMIT_BYTES: usize = 1 << 20;

/// The most a compiled pattern's lazy DFA may grow to while it matches:
/// 256 KiB (`regex`'s default is 2 MiB).
///
/// The cache stays with the pattern once grown, so a filter can hold one per
/// `$regex` until the request ends: a hundred patterns of the shape
/// `[ab]*a[ab]{14}[^ab]` over strings of `a` and `b` held 92 MiB after matching
/// at 1 MiB each. Past the capacity the engine clears the cache or falls back
/// to a slower search, and the answer is the same. Measured on 10,000 short
/// strings, only a pattern near [`REGEX_PATTERN_LIMIT_BYTES`] slows down
/// (twenty Unicode word classes from 0.3 ms to 6 ms); an ordinary one is as fast
/// as at 2 MiB.
pub const REGEX_CACHE_LIMIT_BYTES: usize = 256 << 10;

/// The most `$regex` conditions one filter may hold.
///
/// Every `$match` of a pipeline, its `$lookup` sub-pipelines included, counts
/// as one filter, and so do all the entries of an update's `arrayFilters`; an
/// update's or a `find_and_modify`'s query filter is a budget of its own,
/// apart from its `arrayFilters`.
///
/// Each pattern that has matched keeps its search caches until the request
/// ends: up to two lazy DFA caches of [`REGEX_CACHE_LIMIT_BYTES`], one for
/// each direction it searches in, and the smaller caches of the slower
/// engines. So this is what limits a request's memory after matching, not
/// only after parse. **Measured, not bounded:** the most measured for
/// thirty-two patterns is 17.7 MiB after matching, about 0.53 MiB of caches
/// per pattern, from reverse-anchored alternations such as
/// `(a|b)*a(a|b){13}(a|b)*$` over long strings of `a` and `b`
/// (`tests/regex_memory.rs`). A filter of more than a couple of dozen
/// patterns is not a workload this serves; alternatives fit in one pattern,
/// `"^(abc|def)"`.
pub const REGEX_CONDITIONS_LIMIT: usize = 32;

/// The most memory the compiled patterns of one filter may hold together,
/// counted over the same scope as [`REGEX_CONDITIONS_LIMIT`]: 2 MiB.
///
/// The two programs of a search in steps (see [`stepped`]) are not counted. A pattern has them once
/// it has met a text long enough for one, and they are about as large as what is counted.
pub const REGEX_TOTAL_LIMIT_BYTES: usize = 2 << 20;

/// What the `$regex` conditions parsed so far under one budget have cost.
#[derive(Clone, Copy, Default)]
struct RegexSpend {
    conditions: usize,
    bytes: usize,
}

thread_local! {
    /// The budget being charged, while one is open on this thread.
    ///
    /// Parsing is synchronous and never yields, so a thread-local scope is
    /// exactly one parse; it lets a pipeline or an update charge every filter
    /// it parses to one budget without threading it through each parser.
    static REGEX_SPEND: std::cell::Cell<Option<RegexSpend>> =
        const { std::cell::Cell::new(None) };
}

/// One budget for the `$regex` conditions parsed until it is dropped.
///
/// Opening one while another is open joins it, so a filter parsed inside a
/// pipeline charges the pipeline's budget. Only the outermost closes it.
pub struct RegexBudget {
    outermost: bool,
}

impl RegexBudget {
    pub fn open() -> Self {
        REGEX_SPEND.with(|spend| {
            let outermost = spend.get().is_none();
            if outermost {
                spend.set(Some(RegexSpend::default()));
            }
            Self { outermost }
        })
    }
}

impl Drop for RegexBudget {
    fn drop(&mut self) {
        if self.outermost {
            REGEX_SPEND.with(|spend| spend.set(None));
        }
    }
}

/// A `$regex` pattern under its flags, compiled once, when the filter is
/// parsed, and kept in the condition.
///
/// Matching used to compile the pattern again for every document it was
/// tested against — after parsing had already compiled it once to check it
/// and thrown the result away. Compiling is the expensive half of a regex
/// match, so a scan paid for it once per document. Now nothing compiles after
/// parse: the matcher only runs the compiled program, which the engine shares
/// between clones, so cloning a filter copies no program either.
///
/// Keeping it means holding it, so what one pattern and one filter may hold
/// is bounded: [`REGEX_PATTERN_LIMIT_BYTES`], [`REGEX_CACHE_LIMIT_BYTES`],
/// [`REGEX_CONDITIONS_LIMIT`] and [`REGEX_TOTAL_LIMIT_BYTES`].
///
/// The fields are private, so the only way to build one is [`Self::new`],
/// which refuses what the matcher cannot use. A condition carrying a flag
/// nothing implements, or a pattern that does not compile, cannot exist.
///
/// Two patterns are equal when their source and flags are: the compiled form
/// is a function of those two.
#[derive(Clone)]
pub struct RegexPattern {
    pattern: String,
    options: String,
    compiled: meta::Regex,
    /// The bytes it compiled to.
    size: usize,
    /// Whether a match of no width depends on what stands beside it, as that of `\B` does. The
    /// engine looks for one again from every byte before one that lies inside a character.
    again: bool,
    /// Whether it was compiled with its groups, how many a match has then, itself counted as one,
    /// and the bytes of the tables a search needs for them (see [`Self::search_bytes`]).
    grouped: bool,
    groups: usize,
    tables: usize,
    /// What a search in steps reads, made by the first one and shared by the clones.
    stepped: Arc<OnceLock<Stepped>>,
    /// The cache of the last search under a [`SearchScope`], if it is small ([`SPARE_BYTES`]).
    spare: Arc<Mutex<Option<Box<meta::Cache>>>>,
}

/// The cache of a search that a pattern keeps for the next [`SearchScope`]: one for all threads. To
/// make one takes longer than most searches, and that of an ordinary pattern has a few kilobytes.
/// It grows with the texts searched, and is let go when it has more than this.
const SPARE_BYTES: usize = 8 * 1024;

/// The most the engine is asked to do in one call, which no deadline can interrupt: the bytes of
/// the text times the bytes of the compiled pattern. What a call takes follows from it, as each
/// byte of the text costs at most one walk over the pattern: a second or two at this bound, and
/// far less for all but the patterns made for it.
///
/// It is past any ordinary search. A pattern of ten kilobytes, larger than most, reads eight
/// hundred kilobytes of text within it. A search past it is run in steps (see [`stepped`]), with
/// the same answer; an ordinary pattern over sixteen megabytes takes some tens of milliseconds
/// there.
const ENGINE_LIMIT: u64 = 1 << 33;

impl RegexPattern {
    /// Compile `pattern` under `options`.
    ///
    /// Both are decided here, when the filter is parsed, so a pattern the
    /// matcher cannot use is a `400` naming what is wrong with it. It used to
    /// match nothing, which reads as an empty result: a backreference or a
    /// lookaround, which the engine does not support, and a plain typo look
    /// the same as "no document matches". While a filter is being parsed the
    /// pattern is charged to its budget, and refused past it.
    ///
    /// The pattern is one to test a text with, and its groups are no more than brackets: they are
    /// not compiled, and no match of it has any. A pattern whose groups are asked for is built with
    /// [`Self::with_groups`].
    pub fn new(pattern: &str, options: &str) -> Result<Self> {
        Self::compile(pattern, options, false, false)
    }

    /// [`Self::new`], for a pattern whose groups are asked for. To find them takes memory in
    /// proportion to the groups times the size of the pattern, whatever the text is: the caller
    /// has to answer for [`Self::search_bytes`] while it searches.
    pub fn with_groups(pattern: &str, options: &str) -> Result<Self> {
        Self::compile(pattern, options, false, true)
    }

    /// Compile a pattern that is already stored, which the build that stored it
    /// accepted: it differs from [`Self::new`] only in letting a possessive
    /// quantifier (`a*+`) through, read as a repetition of a repetition. A pattern
    /// that enters now, in a filter, an expression or a validator being set, is
    /// built with [`Self::new`] and refused if it holds one; a validator written
    /// before that rule must still load (ADR-257), and this is how it does.
    pub fn new_stored(pattern: &str, options: &str) -> Result<Self> {
        Self::compile(pattern, options, true, false)
    }

    fn compile(pattern: &str, options: &str, stored: bool, grouped: bool) -> Result<Self> {
        let spent = REGEX_SPEND.with(std::cell::Cell::get);
        // Counted before compiling, so a filter of many patterns stops at the
        // limit rather than compiling them all first.
        if spent.is_some_and(|s| s.conditions >= REGEX_CONDITIONS_LIMIT) {
            return Err(Error::InvalidQuery(format!(
                "a filter may hold at most {REGEX_CONDITIONS_LIMIT} $regex conditions, the stages \
                 of a pipeline counting as one filter and the arrayFilters of an update as \
                 another, apart from its query filter; this one holds more: write alternatives \
                 as one pattern, as in \"^(abc|def)\""
            )));
        }
        REGEX_COMPILATIONS.with(|n| n.set(n.get() + 1));
        let hir = parse(pattern, options, stored)?;
        let compiled = build_regex(pattern, &hir, grouped)?;
        let size = compiled.memory_usage();
        // The engine counts the groups of a pattern also where it does not compile them.
        let groups = if grouped { compiled.captures_len() } else { 1 };
        let tables = if groups > 1 { table_bytes(&program(&hir)?) } else { 0 };
        let properties = hir.properties();
        let again = properties.minimum_len() == Some(0) && !properties.look_set().is_empty();
        if let Some(spent) = spent {
            let bytes = spent.bytes + size;
            if bytes > REGEX_TOTAL_LIMIT_BYTES {
                return Err(Error::InvalidQuery(format!(
                    "the $regex patterns of this filter compile to more than {} MiB together, \
                     the limit for one filter, the stages of a pipeline counting as one filter \
                     and the arrayFilters of an update as another, apart from its query \
                     filter; {pattern:?} is the one past it: a Unicode class \
                     repeated many times, such as \\p{{L}}{{20}}, is the usual cause, and an ASCII \
                     class such as [A-Za-z0-9_] compiles far smaller",
                    REGEX_TOTAL_LIMIT_BYTES >> 20
                )));
            }
            REGEX_SPEND.with(|s| {
                s.set(Some(RegexSpend { conditions: spent.conditions + 1, bytes }));
            });
        }
        Ok(Self {
            pattern: pattern.to_string(),
            options: options.to_string(),
            compiled,
            size,
            again,
            grouped,
            groups,
            tables,
            stepped: Arc::default(),
            spare: Arc::default(),
        })
    }

    /// Whether a match has its groups, as one of [`Self::with_groups`] has.
    pub fn has_groups(&self) -> bool {
        self.grouped
    }

    /// The memory a search for the groups takes beside the pattern and the text, in bytes: two
    /// tables with a place for each end of each group in each state of the pattern, made before the
    /// text is looked at. A group has states of its own, so this is the square of the groups.
    ///
    /// They are given back when the search is over, but for those of a pattern that needs little,
    /// at most [`REGEX_CACHE_LIMIT_BYTES`]: like the cache of that size, they stay with the pattern
    /// for each thread that has searched with it.
    pub fn search_bytes(&self) -> usize {
        self.tables
    }

    /// The memory the pattern takes in a filter that is kept, beside its own place there, in bytes:
    /// its texts, what it compiled to, and three times as much for the programs of a search in steps,
    /// which were measured at up to 2.4 times that. The caches of a search are not in it, but for the
    /// small one that stays: who keeps a filter evaluates it under a [`SearchScope`].
    pub fn held_bytes(&self) -> usize {
        self.pattern.capacity() + self.options.capacity() + 4 * self.size + SPARE_BYTES
    }

    /// The pattern as the filter wrote it.
    pub fn pattern(&self) -> &str {
        &self.pattern
    }

    /// The flags it was compiled under.
    pub fn options(&self) -> &str {
        &self.options
    }

    /// Whether the pattern matches somewhere in `s`. The one error is
    /// [`Error::DeadlineExceeded`], from a search long enough to look at the deadline.
    pub fn is_match(&self, s: &str) -> Result<bool> {
        if self.is_quick(s.len())? {
            return Ok(Engine::of(self).is_match(s));
        }
        self.stepped()?.is_match(s)
    }

    /// The first match in `s`, with its capture groups, or none.
    pub fn first_match(&self, s: &str) -> Result<Option<RegexMatch>> {
        let mut first = None;
        self.scan(s, true, &mut |m| {
            first = Some(m.clone());
            Ok(())
        })?;
        Ok(first)
    }

    /// Every match in `s`, left to right and not overlapping, with the capture
    /// groups of each. See [`Self::try_for_each_match`] for the loop.
    pub fn find_all(&self, s: &str) -> Result<Vec<RegexMatch>> {
        let mut found = Vec::new();
        self.scan(s, false, &mut |m| {
            found.push(m.clone());
            Ok(())
        })?;
        Ok(found)
    }

    /// Calls `f` with every match in `s` in order, stopping at the first error
    /// it returns, so that a caller can bound what it collects.
    ///
    /// This is the reference's `$regexFindAll` loop, not `regex`'s iterator:
    /// each search starts where the previous match ended, and after a match of
    /// no width one code point past it. The loop runs once for any input, and
    /// again only while the next search would start before the end of `s`; so
    /// an empty match at the end of `s` is found only when the search that
    /// found it began earlier. `a*` over `"abc"` matches `"a"` at 0, then `""`
    /// at 1 and at 2 (not at 3); `a*` over `"aaa"` matches `"aaa"` only; and
    /// `""` over `""` matches once.
    pub fn try_for_each_match(
        &self,
        s: &str,
        mut f: impl FnMut(&RegexMatch) -> Result<()>,
    ) -> Result<()> {
        self.scan(s, false, &mut f)
    }

    fn scan(
        &self,
        s: &str,
        first_only: bool,
        f: &mut dyn FnMut(&RegexMatch) -> Result<()>,
    ) -> Result<()> {
        let mut caps = self.compiled.create_captures();
        let (mut engine, mut search) = (Engine::of(self), None);
        let mut at = 0;
        loop {
            let Some(found) = self.match_from(s, at, &mut caps, &mut engine, &mut search)? else {
                return Ok(());
            };
            f(&found)?;
            if first_only {
                return Ok(());
            }
            at = if found.start == found.end {
                // One code point past an empty match.
                found.end + s[found.end..].chars().next().map_or(1, char::len_utf8)
            } else {
                found.end
            };
            if at >= s.len() {
                return Ok(());
            }
        }
    }

    /// The first match in `s` at or after `at`. `search` is the search in steps, once there is one.
    fn match_from<'a>(
        &'a self,
        s: &str,
        at: usize,
        caps: &mut Captures,
        engine: &mut Engine<'a>,
        search: &mut Option<Search<'a>>,
    ) -> Result<Option<RegexMatch>> {
        let input = Input::new(s).span(at..s.len());
        let groups = self.groups;
        let (start, end) = if self.is_quick(s.len() - at)? {
            if self.is_quick_with(groups, s.len() - at)? {
                engine.captures(&input, caps);
                return Ok(caps.get_match().map(|whole| found(whole.start(), whole.end(), caps)));
            }
            let Some(whole) = engine.find(&input) else { return Ok(None) };
            (whole.start(), whole.end())
        } else {
            let search = match search {
                Some(search) => search,
                none => none.insert(self.stepped()?.search()?),
            };
            let Some(whole) = search.find(s, at)? else { return Ok(None) };
            whole
        };
        if groups <= 1 {
            return Ok(Some(RegexMatch { start, end, groups: Vec::new() }));
        }
        // The match is these bytes, and where the groups are in them is a search of them alone.
        if self.is_quick_with(groups, end - start)? {
            engine.captures(&input.span(start..end).anchored(Anchored::Yes), caps);
            return Ok(Some(found(start, end, caps)));
        }
        // It has two tables as large as the engine's.
        engine.give_back();
        Ok(Some(RegexMatch { start, end, groups: self.stepped()?.groups(s, start, end)? }))
    }

    /// Whether the engine finds the places of `groups` groups, the whole match counted as one, in
    /// `bytes` of text within [`ENGINE_LIMIT`]. It may carry all of them along each way through
    /// the pattern, sixteen bytes for a group, and a state of the pattern is some thirty bytes.
    fn is_quick_with(&self, groups: usize, bytes: usize) -> Result<bool> {
        if groups <= 1 {
            return self.is_quick(bytes);
        }
        self.is_quick(bytes.saturating_mul(1 + groups / 2))
    }

    /// Whether the engine searches `bytes` of text within [`ENGINE_LIMIT`]. Looks at the deadline
    /// before a search that may take a millisecond, the more often the more it may take.
    fn is_quick(&self, bytes: usize) -> Result<bool> {
        let bytes = bytes as u64;
        let again = if self.again { bytes } else { 0 };
        let most = bytes.saturating_mul(self.size as u64 + again);
        let dear = usize::try_from(most >> 20).unwrap_or(usize::MAX);
        if dear > 0 {
            deadline::tick_n(dear)?;
        }
        Ok(most <= engine_limit())
    }

    fn stepped(&self) -> Result<&Stepped> {
        if let Some(stepped) = self.stepped.get() {
            return Ok(stepped);
        }
        // Read as a stored pattern is: what is refused in a new one was refused then.
        let made = Stepped::new(&parse(&self.pattern, &self.options, true)?, self.grouped)?;
        Ok(self.stepped.get_or_init(|| made))
    }
}

/// The program of `hir` that finds its groups, as the engine compiles it.
fn program(hir: &Hir) -> Result<NFA> {
    Compiler::new()
        .configure(NFA::config().utf8(true).which_captures(WhichCaptures::All))
        .build_from_hir(hir)
        .map_err(|e| Error::Internal(format!("a pattern that compiled does not compile: {e}")))
}

/// The bytes of the two tables a search for the groups of `program` has: a row for each state and
/// one to spare, in it two places for each group and for the whole match.
fn table_bytes(program: &NFA) -> usize {
    let row = program.group_info().slot_len().saturating_mul(std::mem::size_of::<usize>());
    row.saturating_mul(1 + program.states().len()).saturating_mul(2)
}

/// The engine, with what it needs for a search. It keeps that in the pattern, one for each thread
/// that has searched, for as long as there is the pattern: a computed pattern is held by its thread,
/// and one of a validator by its collection. Where that is large it is held here, for one search.
struct Engine<'a> {
    pattern: &'a RegexPattern,
    regex: &'a meta::Regex,
    own: bool,
    cache: Option<Box<meta::Cache>>,
}

/// The caches of the searches on this thread, for as long as it lasts: a pattern keeps none but a
/// small one, and one that is searched with many times in between has the same again.
///
/// It is for a filter that outlives the request it came with, as that of a change stream does. Each
/// of its patterns would keep up to two caches of [`REGEX_CACHE_LIMIT_BYTES`] for each thread that
/// has evaluated it, from the first event on until the stream ends.
pub struct SearchScope {
    outermost: bool,
}

/// A pattern, by what its clones share, and a cache for it.
/// It is handed on several times in an evaluation, and is 1,400 bytes without what it points to.
type ScopedCache = (Arc<Mutex<Option<Box<meta::Cache>>>>, Box<meta::Cache>);

thread_local! {
    static SCOPED: std::cell::RefCell<Option<Vec<ScopedCache>>> =
        const { std::cell::RefCell::new(None) };
}

impl SearchScope {
    /// Opening one while another is open joins it. Only the outermost closes it.
    pub fn open() -> Self {
        SCOPED.with_borrow_mut(|caches| {
            let outermost = caches.is_none();
            caches.get_or_insert_default();
            Self { outermost }
        })
    }

    fn is_open() -> bool {
        SCOPED.with_borrow(Option::is_some)
    }

    fn take(pattern: &RegexPattern) -> Option<Box<meta::Cache>> {
        SCOPED.with_borrow_mut(|caches| {
            let caches = caches.as_mut()?;
            match caches.iter().position(|(of, _)| Arc::ptr_eq(of, &pattern.spare)) {
                Some(at) => Some(caches.swap_remove(at).1),
                None => pattern.spare.try_lock().ok()?.take(),
            }
        })
    }

    /// As many are kept as a filter has patterns. Patterns that are computed may be more.
    fn put(pattern: &RegexPattern, cache: Box<meta::Cache>) {
        SCOPED.with_borrow_mut(|caches| {
            if let Some(caches) = caches.as_mut().filter(|c| c.len() < REGEX_CONDITIONS_LIMIT) {
                caches.push((Arc::clone(&pattern.spare), cache));
            }
        });
    }
}

impl Drop for SearchScope {
    fn drop(&mut self) {
        if !self.outermost {
            return;
        }
        for (spare, cache) in SCOPED.with_borrow_mut(Option::take).unwrap_or_default() {
            // Another thread that has it now is about to leave one there itself.
            if std::mem::size_of::<meta::Cache>() + cache.memory_usage() <= SPARE_BYTES
                && let Ok(mut spare) = spare.try_lock()
            {
                *spare = Some(cache);
            }
        }
    }
}

impl<'a> Engine<'a> {
    fn of(pattern: &'a RegexPattern) -> Self {
        let own = Self::is_large(pattern) || SearchScope::is_open();
        Self { pattern, regex: &pattern.compiled, own, cache: None }
    }

    /// Whether the tables for the groups are too large to stay.
    fn is_large(pattern: &RegexPattern) -> bool {
        pattern.tables > REGEX_CACHE_LIMIT_BYTES
    }

    fn own(&mut self) -> Option<&mut meta::Cache> {
        let (pattern, regex) = (self.pattern, self.regex);
        let cache = || SearchScope::take(pattern).unwrap_or_else(|| Box::new(regex.create_cache()));
        self.own.then(|| &mut **self.cache.get_or_insert_with(cache))
    }

    fn is_match(&mut self, text: &str) -> bool {
        let regex = self.regex;
        match self.own() {
            Some(cache) => regex.is_match_with(cache, &Input::new(text)),
            None => regex.is_match(text),
        }
    }

    fn find(&mut self, input: &Input<'_>) -> Option<Match> {
        let regex = self.regex;
        match self.own() {
            Some(cache) => regex.search_with(cache, input),
            None => regex.search(input),
        }
    }

    fn captures(&mut self, input: &Input<'_>, caps: &mut Captures) {
        let regex = self.regex;
        match self.own() {
            Some(cache) => regex.search_captures_with(cache, input, caps),
            None => regex.search_captures(input, caps),
        }
    }

    fn give_back(&mut self) {
        self.cache = None;
    }
}

impl Drop for Engine<'_> {
    fn drop(&mut self) {
        if let Some(cache) = self.cache.take().filter(|_| !Self::is_large(self.pattern)) {
            SearchScope::put(self.pattern, cache);
        }
    }
}

/// The match of `caps`, which is at `start..end`.
fn found(start: usize, end: usize, caps: &Captures) -> RegexMatch {
    let span = |g: usize| caps.get_group(g).map(|m| (m.start, m.end));
    RegexMatch { start, end, groups: (1..caps.group_len()).map(span).collect() }
}

/// What of a search is left to the engine.
#[cfg(not(test))]
fn engine_limit() -> u64 {
    ENGINE_LIMIT
}

/// [`ENGINE_LIMIT`], or what a test sets in its place: with 0 every search is run in steps.
#[cfg(test)]
fn engine_limit() -> u64 {
    TEST_LIMIT.get()
}

#[cfg(test)]
thread_local! {
    static TEST_LIMIT: std::cell::Cell<u64> = const { std::cell::Cell::new(ENGINE_LIMIT) };
}

/// One match of a [`RegexPattern`]: byte offsets into the searched string.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RegexMatch {
    pub start: usize,
    pub end: usize,
    /// Capture groups 1.., `None` for one that took no part in the match.
    pub groups: Vec<Option<(usize, usize)>>,
}

impl PartialEq for RegexPattern {
    fn eq(&self, other: &Self) -> bool {
        self.pattern == other.pattern && self.options == other.options
    }
}

impl std::fmt::Debug for RegexPattern {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RegexPattern")
            .field("pattern", &self.pattern)
            .field("options", &self.options)
            .finish()
    }
}

/// Refuse a `$regex` flag this database does not implement. The flags it does
/// are `i`, `m`, `s` and `x`, and `u`, which the reference accepts and which
/// changes nothing here: a pattern is always matched as UTF-8 text. An unknown
/// letter used to be dropped, so `"I"` compiled the pattern case-sensitively
/// and answered an empty result with nothing said.
pub fn check_regex_options(options: &str) -> Result<()> {
    match options.chars().find(|flag| !matches!(flag, 'i' | 'm' | 's' | 'x' | 'u')) {
        Some(flag) => Err(unknown_regex_flag(flag)),
        None => Ok(()),
    }
}

fn unknown_regex_flag(flag: char) -> Error {
    Error::InvalidQuery(format!("unknown $regex flag {flag:?}; the flags are i, m, s, x and u"))
}

/// The pattern under its flags, compiled within [`REGEX_PATTERN_LIMIT_BYTES`]
/// and [`REGEX_CACHE_LIMIT_BYTES`].
///
/// The flags are checked here, before anything is compiled, and this is the
/// check a `$regex` meets; a lone `$options` meets [`check_regex_options`].
/// The engine is `regex`'s own, configured as `regex::RegexBuilder` configures
/// it but for the two limits and for the classes (see [`ascii_classes`]), and
/// used directly because it reports how much memory a compiled pattern holds,
/// which the filter's budget counts.
///
/// Called only when a pattern is made: once per `$regex` in a filter, when
/// it is parsed, and never while matching.
///
/// Without `grouped` its groups are not compiled: the tables of a search would have places for them
/// though nobody asks (see [`RegexPattern::search_bytes`]).
fn build_regex(pattern: &str, hir: &Hir, grouped: bool) -> Result<meta::Regex> {
    let captures = if grouped { WhichCaptures::All } else { WhichCaptures::Implicit };
    meta::Builder::new()
        .configure(
            meta::Config::new()
                .which_captures(captures)
                .nfa_size_limit(Some(REGEX_PATTERN_LIMIT_BYTES))
                .hybrid_cache_capacity(REGEX_CACHE_LIMIT_BYTES),
        )
        .build_from_hir(hir)
        .map_err(|e| match e.size_limit() {
            Some(limit) => cannot_be_used(
                pattern,
                format!(
                    "it compiles to more than {} MiB, the limit for one pattern; a Unicode class \
                     repeated many times, such as \\p{{L}}{{100}}, is the usual cause, and an ASCII \
                     class such as [A-Za-z0-9_] or a smaller count compiles far smaller",
                    limit >> 20
                ),
            ),
            None => cannot_be_used(pattern, e.to_string()),
        })
}

fn cannot_be_used(pattern: &str, reason: String) -> Error {
    Error::InvalidQuery(format!("$regex pattern {pattern:?} cannot be used: {reason}"))
}

/// The pattern under its flags, as the engine compiles it: its classes rewritten
/// ([`ascii_classes`]) and its flags in it.
fn parse(pattern: &str, options: &str, stored: bool) -> Result<Hir> {
    let mut parser = ast::parse::ParserBuilder::new();
    let mut translator = hir::translate::TranslatorBuilder::new();
    for flag in options.chars() {
        match flag {
            'i' => {
                translator.case_insensitive(true);
            }
            'm' => {
                translator.multi_line(true);
            }
            's' => {
                translator.dot_matches_new_line(true);
            }
            'x' => {
                parser.ignore_whitespace(true);
            }
            // Accepted, as the reference does, and nothing to set.
            'u' => {}
            other => return Err(unknown_regex_flag(other)),
        }
    }
    let cannot_be_used = |reason: String| cannot_be_used(pattern, reason);
    // The engine's message is a multi-line rendering of the pattern with a caret
    // under the fault. The reason is its last line.
    let last_line = |e: regex_syntax::Error| {
        e.to_string().lines().last().unwrap_or_default().trim_start_matches("error: ").to_string()
    };
    let parsed = parser
        .build()
        .parse(pattern)
        .map_err(|e| cannot_be_used(last_line(regex_syntax::Error::from(e))))?;
    let ast = ascii_classes(parsed, stored).map_err(cannot_be_used)?;
    translator
        .build()
        .translate(pattern, &ast)
        .map_err(|e| cannot_be_used(last_line(regex_syntax::Error::from(e))))
}

/// What `\d`, `\w`, `\s` and the word boundaries `\b` and `\B` mean in a
/// pattern: ASCII only, as in the reference, where `\d` does not match
/// U+0663, `\w` does not match `é` and `\s` does not match U+00A0. `regex`
/// reads them as Unicode classes, so each is rewritten, in the parsed pattern
/// and before it is compiled, to the ASCII class it stands for. Everything
/// else keeps its Unicode meaning: `.` is one code point, `\p{L}` is a
/// Unicode property, and `i` folds `é` with `É`, as the reference's does.
///
/// A class outside brackets becomes `(?-i:[0-9A-Za-z_])`, with case folding
/// off, so that `\w` under `i` does not take in `ſ` (U+017F) and `K`
/// (U+212A), which fold to ASCII letters. Inside brackets no flag can be
/// set, and under `i` a `[\w]` does match those two.
///
/// The same walk finds a possessive quantifier, which `regex` reads as a
/// repetition of a repetition (`a*+` is `(?:a*)+`), where the reference never
/// gives back what it took: `a*+a` matches nothing there. The engine cannot
/// honour that, so a pattern holding one is refused, unless `stored` says it was
/// accepted before (a validator already set).
fn ascii_classes(mut ast: Ast, stored: bool) -> std::result::Result<Ast, String> {
    rewrite_node(&mut ast, stored)?;
    Ok(ast)
}

fn snippet(pattern: &str) -> Ast {
    ast::parse::Parser::new().parse(pattern).expect("a fixed pattern parses")
}

fn ascii_class(kind: &ast::ClassPerlKind, negated: bool) -> &'static str {
    use ast::ClassPerlKind::{Digit, Space, Word};
    match (kind, negated) {
        (Digit, false) => "[0-9]",
        (Digit, true) => "[^0-9]",
        (Word, false) => "[0-9A-Za-z_]",
        (Word, true) => "[^0-9A-Za-z_]",
        // Space, horizontal tab, line feed, vertical tab, form feed, carriage return.
        (Space, false) => r"[\x20\x09\x0A\x0B\x0C\x0D]",
        (Space, true) => r"[^\x20\x09\x0A\x0B\x0C\x0D]",
    }
}

fn is_word_assertion(kind: &ast::AssertionKind) -> bool {
    use ast::AssertionKind::{
        NotWordBoundary, WordBoundary, WordBoundaryEnd, WordBoundaryEndAngle, WordBoundaryEndHalf,
        WordBoundaryStart, WordBoundaryStartAngle, WordBoundaryStartHalf,
    };
    matches!(
        kind,
        WordBoundary
            | NotWordBoundary
            | WordBoundaryStart
            | WordBoundaryEnd
            | WordBoundaryStartAngle
            | WordBoundaryEndAngle
            | WordBoundaryStartHalf
            | WordBoundaryEndHalf
    )
}

fn rewrite_node(node: &mut Ast, stored: bool) -> std::result::Result<(), String> {
    match node {
        Ast::ClassPerl(class) => {
            let source = format!("(?-i:{})", ascii_class(&class.kind, class.negated));
            *node = snippet(&source);
        }
        Ast::Assertion(assertion) if is_word_assertion(&assertion.kind) => {
            let span = assertion.span;
            let flags = ast::Flags {
                span,
                items: vec![
                    ast::FlagsItem { span, kind: ast::FlagsItemKind::Negation },
                    ast::FlagsItem { span, kind: ast::FlagsItemKind::Flag(ast::Flag::Unicode) },
                ],
            };
            let inner = std::mem::replace(node, Ast::empty(span));
            *node = Ast::group(ast::Group {
                span,
                kind: ast::GroupKind::NonCapturing(flags),
                ast: Box::new(inner),
            });
        }
        Ast::ClassBracketed(class) => rewrite_set(&mut class.kind),
        Ast::Repetition(repetition) => {
            // `+` straight on another repetition: `*+`, `++`, `?+`, `{n,m}+`.
            // (`(?:a*)+` has a group between, and `a+?` is one lazy repetition.)
            if !stored
                && matches!(repetition.op.kind, ast::RepetitionKind::OneOrMore)
                && matches!(repetition.ast.as_ref(), Ast::Repetition(_))
            {
                return Err("possessive quantifiers (`*+`, `++`, `?+`, `{n,m}+`) are not \
                            supported; write the repetition without the extra `+`"
                    .to_string());
            }
            rewrite_node(&mut repetition.ast, stored)?;
        }
        Ast::Group(group) => rewrite_node(&mut group.ast, stored)?,
        Ast::Alternation(alternation) => {
            alternation.asts.iter_mut().try_for_each(|ast| rewrite_node(ast, stored))?;
        }
        Ast::Concat(concat) => {
            concat.asts.iter_mut().try_for_each(|ast| rewrite_node(ast, stored))?;
        }
        _ => {}
    }
    Ok(())
}

fn rewrite_set(set: &mut ast::ClassSet) {
    match set {
        ast::ClassSet::Item(item) => rewrite_item(item),
        ast::ClassSet::BinaryOp(op) => {
            rewrite_set(&mut op.lhs);
            rewrite_set(&mut op.rhs);
        }
    }
}

fn rewrite_item(item: &mut ast::ClassSetItem) {
    match item {
        ast::ClassSetItem::Perl(class) => {
            let Ast::ClassBracketed(ref nested) = snippet(ascii_class(&class.kind, class.negated))
            else {
                unreachable!("a bracketed class parses to one")
            };
            *item = ast::ClassSetItem::Bracketed(nested.clone());
        }
        ast::ClassSetItem::Bracketed(class) => rewrite_set(&mut class.kind),
        ast::ClassSetItem::Union(union) => union.items.iter_mut().for_each(rewrite_item),
        _ => {}
    }
}

thread_local! {
    /// How many regexes this thread has compiled, for the tests that hold
    /// matching to compiling none.
    static REGEX_COMPILATIONS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// The Unicode word class, spelled out: what `\w` meant before it became ASCII.
/// It compiles to some 55 KiB, which the tests of the size limits and the budgets
/// repeat to reach them.
#[doc(hidden)]
pub const UNICODE_WORD_CLASS: &str = r"[\p{Alphabetic}\p{M}\p{Nd}\p{Pc}\p{Join_Control}]";

/// Regexes this thread has compiled so far.
#[doc(hidden)]
pub fn regex_compilations() -> usize {
    REGEX_COMPILATIONS.with(std::cell::Cell::get)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn matches(pattern: &str, options: &str, text: &str) -> bool {
        RegexPattern::new(pattern, options).expect("pattern compiles").is_match(text).unwrap()
    }

    fn found(pattern: &str, text: &str) -> Vec<(usize, usize)> {
        RegexPattern::new(pattern, "")
            .expect("pattern compiles")
            .find_all(text)
            .unwrap()
            .iter()
            .map(|m| (m.start, m.end))
            .collect()
    }

    #[test]
    fn a_scope_lends_each_pattern_its_own_cache_and_ends_with_the_outermost() {
        let texts = ["abab", "aab12", "", "12-34", "baaaaaaaaaaaaaaab"];
        let of = |p: &str| RegexPattern::new(p, "").unwrap();
        let patterns = [of(r"[ab]*a[ab]{3}[^ab]"), of(r"\d{2}-\d{2}"), of("(a|b)*a(a|b){2}$")];
        let all = || -> Vec<_> {
            let one = |p: &RegexPattern, t: &str| (p.is_match(t).unwrap(), p.find_all(t).unwrap());
            texts.iter().flat_map(|t| patterns.iter().map(move |p| one(p, t))).collect()
        };
        let plain = all();
        let kept = || SCOPED.with_borrow(|caches| caches.as_ref().map(Vec::len));
        {
            let _outer = SearchScope::open();
            assert_eq!(all(), plain);
            assert_eq!(kept(), Some(patterns.len()));
            drop(SearchScope::open());
            assert_eq!(all(), plain, "with the caches of the searches before");
            assert_eq!(kept(), Some(patterns.len()));
            assert!(patterns.iter().all(|p| p.spare.lock().unwrap().is_none()), "they are lent");
        }
        assert_eq!(kept(), None);

        // A small one stays for the next scope, on whatever thread that is.
        let spare = |p: &RegexPattern| p.spare.lock().unwrap().as_ref().map(|c| c.memory_usage());
        assert!(spare(&patterns[1]).is_some_and(|bytes| bytes <= SPARE_BYTES));
        std::thread::scope(|threads| {
            threads.spawn(|| {
                let _scope = SearchScope::open();
                assert_eq!(all(), plain);
                assert_eq!(spare(&patterns[1]), None, "it was taken");
            });
        });
        // One that has grown does not.
        let grows = of("[ab]*a[ab]{10}[^ab]");
        // Without a period, so that the search meets many states.
        let drawn = |n: &u32| Some(n.wrapping_mul(1_664_525).wrapping_add(1_013_904_223));
        let draws = std::iter::successors(Some(1_u32), drawn).take(20_000);
        let text: String = draws.map(|n| if n >> 31 == 0 { 'a' } else { 'b' }).collect();
        {
            let _scope = SearchScope::open();
            grows.is_match(&text).unwrap();
        }
        assert_eq!(spare(&grows), None);
    }

    #[test]
    fn digit_word_and_space_classes_are_ascii() {
        // The reference: `\d` does not match U+0663, `\w` not `é`, `\s` not U+00A0.
        assert!(!matches(r"\d", "", "\u{663}"));
        assert!(matches(r"\d", "", "x7"));
        assert!(matches(r"\D", "", "\u{663}"));
        assert!(!matches(r"\w", "", "é"));
        assert!(matches(r"\w", "", "_"));
        assert!(matches(r"^\w+$", "", "Az09_"));
        assert!(matches(r"\W", "", "é"));
        assert!(!matches(r"\s", "", "\u{a0}"));
        assert!(!matches(r"\s", "", "\u{2003}"));
        assert!(matches(r"^\s+$", "", " \t\n\u{b}\u{c}\r"));
        assert!(matches(r"\S", "", "\u{a0}"));
        // The same inside brackets, and negated.
        assert!(!matches(r"[\d]", "", "\u{663}"));
        assert!(!matches(r"[\w-]", "", "é"));
        assert!(matches(r"[\w-]", "", "-"));
        assert!(matches(r"[^\w]", "", "é"));
        assert!(matches(r"[\W]", "", "é"));
        assert!(matches(r"[\D]", "", "\u{663}"));
        assert!(!matches(r"[^\S]", "", "\u{a0}"));
        assert!(matches(r"[a[\d]]", "", "5"));
        assert!(!matches(r"[a[\d]]", "", "\u{663}"));
        // An escaped backslash before a `d` is not a class.
        assert!(matches(r"\\d", "", r"\d"));
        // Properties stay Unicode.
        assert!(matches(r"\p{L}", "", "é"));
        assert!(matches(r"\p{Nd}", "", "\u{663}"));
    }

    #[test]
    fn word_boundaries_are_ascii() {
        // `é` is not a word character, so a boundary sits before the `x` after it.
        assert!(matches(r"\bx", "", "éx"));
        assert!(!matches(r"\Bx", "", "éx"));
        assert!(matches(r"\Bx", "", "ax"));
        assert!(!matches(r"\b", "", "é"));
        assert!(matches(r"\B", "", "é"));
        // Boundaries of "ab cd" in the reference's order.
        assert_eq!(found(r"\b", "ab cd"), vec![(0, 0), (2, 2), (3, 3), (5, 5)]);
        // `a`, then `é` (two bytes, not a word character), a space, `b`: the
        // boundary at the very end is not searched for.
        assert_eq!(found(r"\b", "aé b"), vec![(0, 0), (1, 1), (4, 4)]);
    }

    #[test]
    fn case_insensitive_matching_stays_unicode_and_the_classes_stay_ascii() {
        assert!(matches("É", "i", "é"));
        assert!(matches("é", "i", "É"));
        assert!(matches("k", "i", "\u{212a}"));
        assert!(matches("σ", "i", "ς"));
        assert!(matches(r"\w", "i", "k"));
        // `\w` under `i` does not take in the letters that fold to ASCII ones.
        assert!(!matches(r"\w", "i", "\u{17f}"));
        assert!(!matches(r"\w", "i", "\u{212a}"));
        assert!(!matches(r"\W", "i", "k"));
        assert!(matches(r"\W", "i", "\u{17f}"));
    }

    #[test]
    fn the_u_flag_is_accepted_and_changes_nothing() {
        assert!(check_regex_options("u").is_ok());
        assert!(check_regex_options("imsxu").is_ok());
        assert!(matches("a", "u", "a"));
        assert!(!matches(r"\d", "u", "\u{663}"));
        assert!(check_regex_options("I").is_err());
        assert!(RegexPattern::new("a", "q").is_err());
        let message = check_regex_options("q").unwrap_err().to_string();
        assert!(message.contains("i, m, s, x and u"), "{message}");
    }

    #[test]
    fn still_refused_are_what_the_engine_cannot_run() {
        for pattern in [
            r"\Qa.b\E", "(?>a)", r"(a)\1", "(?=a)", "(?<!a)b", r"\Z", r"\G",
            // PCRE escapes that work in the reference and are not in `regex`'s syntax.
            r"\h", r"\H", r"\R", r"\X", r"\K", r"\C",
        ] {
            assert!(RegexPattern::new(pattern, "").is_err(), "{pattern}");
        }
    }

    #[test]
    fn a_possessive_quantifier_is_refused_where_a_pattern_enters() {
        // The reference never gives back what a possessive quantifier took, so
        // `a*+a` matches nothing there; the engine cannot do that.
        for pattern in
            ["a*+a", "a++", "a?+", "a{1,2}+", "a{2}+", "(ab)*+", "[a-c]++x", "x(?:a|b++)"]
        {
            let err = RegexPattern::new(pattern, "").unwrap_err().to_string();
            assert!(
                err.contains("possessive quantifiers") && err.contains(&format!("{pattern:?}")),
                "{pattern}: {err}"
            );
        }
        // A group between the two, a lazy quantifier and a plain `+` are not possessive.
        for pattern in ["(?:a*)+", "a+?", "a*?", "(a+)+", "a+", r"a\++", "[+]+", "a{2}", "a+b+"] {
            RegexPattern::new(pattern, "").unwrap_or_else(|e| panic!("{pattern}: {e}"));
        }
    }

    #[test]
    fn a_stored_pattern_with_one_still_loads_as_a_nested_repetition() {
        let p = RegexPattern::new_stored("a*+a", "").unwrap();
        assert!(p.is_match("aa").unwrap());
        assert!(RegexPattern::new_stored("a++", "").unwrap().is_match("aa").unwrap());
        // Nothing else is let through.
        assert!(RegexPattern::new_stored("(", "").is_err());
        assert!(RegexPattern::new_stored(r"(a)\1", "").is_err());
    }

    #[test]
    fn find_all_stops_when_the_next_search_would_start_at_the_end() {
        // Each row is the reference's answer for `$regexFindAll`.
        type Case<'a> = (&'a str, &'a str, &'a [(usize, usize)]);
        let cases: &[Case] = &[
            ("abc", "", &[(0, 0), (1, 1), (2, 2)]),
            ("abc", "a*", &[(0, 1), (1, 1), (2, 2)]),
            ("aaa", "a*", &[(0, 3)]),
            ("ab", "b*", &[(0, 0), (1, 2)]),
            ("ab", "a|", &[(0, 1), (1, 1)]),
            ("é", "x*", &[(0, 0)]),
            ("", "", &[(0, 0)]),
            ("", "x*", &[(0, 0)]),
            ("a", "a", &[(0, 1)]),
            ("aaaa", "aa", &[(0, 2), (2, 4)]),
            // An empty match straight after a non-empty one is found.
            ("baac", "a*", &[(0, 0), (1, 3), (3, 3)]),
            ("éa", "", &[(0, 0), (2, 2)]),
        ];
        for (text, pattern, want) in cases {
            assert_eq!(found(pattern, text), want.to_vec(), "{pattern:?} over {text:?}");
        }
    }

    #[test]
    fn the_match_callback_can_stop_the_scan() {
        let p = RegexPattern::new("a", "").unwrap();
        let mut seen = 0;
        let out = p.try_for_each_match("aaaa", |_| {
            seen += 1;
            if seen == 2 { Err(Error::Limit("stop".into())) } else { Ok(()) }
        });
        assert!(matches!(out, Err(Error::Limit(why)) if why == "stop"));
        assert_eq!(seen, 2);
        assert_eq!(p.first_match("xxa").unwrap().map(|m| m.start), Some(2));
        assert_eq!(p.first_match("xxx").unwrap(), None);
    }
}
