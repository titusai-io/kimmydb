//! A search that can be stopped.
//!
//! The regex engine answers one call at a time and looks at no deadline. Most searches end within
//! microseconds, but the time of one is only bounded by the size of the compiled pattern times the
//! length of the text: the automaton of `(a|b)*a(a|b){3000}[^ab]` over sixteen megabytes of `a`
//! and `b` has a new state of thousands of positions at every byte. An update runs its filter
//! while it holds the one writer of the node, so such a search held every write back.
//!
//! So a search whose bound is past what is quick ([`super::RegexPattern::is_match`] decides) is
//! run here: the same automaton, of the same crate, taken through the text a few bytes at a time
//! by us, with a look at the deadline between them. The answer is that of the engine's search,
//! whatever the text and however it is cut, because nothing is cut: the state of the automaton is
//! carried from one byte to the next. (Only whether there is a match at all, of a pattern such as
//! `\B|é` that can match nothing inside a character, is answered better here: the engine's test for
//! that alone overlooks a match its search finds.)
//!
//! Nothing here gives up for the memory it needs. The states are kept in a cache of
//! [`super::REGEX_CACHE_LIMIT_BYTES`], or of the least the pattern needs, which is cleared when it
//! is full, and it is dropped with the search.

use std::num::NonZeroUsize;

use regex_automata::hybrid::LazyStateID;
use regex_automata::hybrid::dfa::{Cache, Config, DFA};
use regex_automata::nfa::thompson::{Compiler, NFA, State, WhichCaptures};
use regex_automata::util::prefilter::Prefilter;
use regex_automata::util::primitives::StateID;
use regex_automata::{Anchored, Input, MatchKind, Span};
use regex_syntax::hir::Hir;

use super::{REGEX_CACHE_LIMIT_BYTES, program};
use crate::deadline;
use crate::error::{Error, Result};

/// The two programs of a pattern that a search in steps reads: one that reads the text forward, and
/// one that finds, from the end of a match, where it starts.
#[derive(Debug)]
pub(super) struct Stepped {
    forward: NFA,
    back: NFA,
    /// Finds the texts one of which every match starts with, where the pattern has such: the
    /// engine's own way to pass over what cannot be a match. It takes some milliseconds for the
    /// longest text.
    starts: Option<Prefilter>,
}

/// The bytes of a compiled program that are walked, at worst, between two ticks. A byte of the
/// text costs no more than a walk over the program.
const PROGRAM_BYTES_A_TICK: usize = 1 << 20;

/// The most bytes of the text between two ticks.
const TEXT_BYTES_A_TICK: usize = 4096;

fn broken(what: impl std::fmt::Display) -> Error {
    Error::Internal(format!("a pattern that compiled cannot be searched in steps: {what}"))
}

impl Stepped {
    /// Compile the programs of `hir`, which the engine has compiled within its limits, with what
    /// [`Self::groups`] needs if the pattern is `grouped`.
    pub(super) fn new(hir: &Hir, grouped: bool) -> Result<Self> {
        let compile = |back: bool| {
            Compiler::new()
                .configure(
                    NFA::config().utf8(true).reverse(back).which_captures(WhichCaptures::None),
                )
                .build_from_hir(hir)
                .map_err(broken)
        };
        let starts = Prefilter::from_hir_prefix(MatchKind::LeftmostFirst, hir);
        let forward = if grouped { program(hir)? } else { compile(false)? };
        Ok(Self { forward, back: compile(true)?, starts })
    }

    /// A place at or after `from` that no match starts before, or none if there is no match.
    fn first_start(&self, text: &str, from: usize) -> Option<usize> {
        match &self.starts {
            Some(starts) => {
                let found = starts.find(text.as_bytes(), Span { start: from, end: text.len() });
                found.map(|found| found.start)
            }
            None => Some(from),
        }
    }

    /// Whether the pattern matches somewhere in `text`.
    pub(super) fn is_match(&self, text: &str) -> Result<bool> {
        let Some(mut at) = self.first_start(text, 0) else { return Ok(false) };
        // Every match is followed, not the first alone: one of no width can lie inside a
        // character, where it is none, and be followed by one that counts.
        let Walked { dfa, mut cache, stride } = Walked::new(&self.forward, MatchKind::All)?;
        let input = Input::new(text).span(at..text.len());
        let mut state = dfa.start_state_forward(&mut cache, &input).map_err(broken)?;
        for bytes in text.as_bytes()[at..].chunks(stride) {
            deadline::tick()?;
            for &byte in bytes {
                state = dfa.next_state(&mut cache, state, byte).map_err(broken)?;
                // A state says that a match ended before the byte that led to it.
                match told(state)? {
                    Told::Match if text.is_char_boundary(at) => return Ok(true),
                    Told::Dead => return Ok(false),
                    Told::Match | Told::Nothing => {}
                }
                at += 1;
            }
        }
        state = dfa.next_eoi_state(&mut cache, state).map_err(broken)?;
        Ok(matches!(told(state)?, Told::Match))
    }

    /// A search for one match after the other.
    pub(super) fn search(&self) -> Result<Search<'_>> {
        let forward = Walked::new(&self.forward, MatchKind::LeftmostFirst)?;
        Ok(Search { pattern: self, forward, back: None })
    }

    /// The places of the capture groups, from the first, in the match `start..end` that
    /// [`Search::find`] found.
    ///
    /// Every way through the pattern is followed at once, each with the places its groups have, in
    /// the order the pattern prefers them; the first to reach the end is the match. This is what
    /// the engine does for a pattern too large for its quicker ways.
    pub(super) fn groups(
        &self,
        text: &str,
        start: usize,
        end: usize,
    ) -> Result<Vec<Option<(usize, usize)>>> {
        let nfa = &self.forward;
        let slots = nfa.group_info().slot_len();
        let mut found = vec![None; slots];
        let mut now = Ways::new(nfa.states().len(), slots);
        let mut next = Ways::new(nfa.states().len(), slots);
        let mut stack = Vec::new();
        let mut blank = vec![None; slots];
        self.follow(&mut stack, &mut blank, &mut now, text, start, nfa.start_anchored());
        // A byte of the text costs a walk over the program and, at worst, a copy of the places of
        // every state.
        let a_byte = nfa.memory_usage() + std::mem::size_of_val(&now.places[..]);
        let (stride, ticks) = (stride(a_byte), a_byte.div_ceil(PROGRAM_BYTES_A_TICK));
        for at in start..=end {
            if (at - start).is_multiple_of(stride) {
                deadline::tick_n(ticks)?;
            }
            if now.order.is_empty() {
                break;
            }
            for way in 0..now.order.len() {
                let state = now.order[way];
                // A state that takes no text has been gone on from already.
                let to = match nfa.state(state) {
                    State::ByteRange { trans } => {
                        trans.matches(text.as_bytes(), at).then_some(trans.next)
                    }
                    State::Sparse(sparse) => sparse.matches(text.as_bytes(), at),
                    State::Dense(dense) => dense.matches(text.as_bytes(), at),
                    State::Match { .. } => {
                        found.copy_from_slice(now.places(state));
                        // What the pattern prefers less than this is not followed further.
                        break;
                    }
                    _ => None,
                };
                if let Some(to) = to {
                    self.follow(&mut stack, now.places(state), &mut next, text, at + 1, to);
                }
            }
            std::mem::swap(&mut now, &mut next);
            next.clear();
        }
        let place = |slot: usize| found[slot].map(|place: NonZeroUsize| place.get() - 1);
        Ok((1..slots / 2).map(|group| place(2 * group).zip(place(2 * group + 1))).collect())
    }

    /// Follow the pattern from `state` through all that takes no text, into the states that wait
    /// for a byte or are a match.
    fn follow(
        &self,
        stack: &mut Vec<Step>,
        places: &mut [Place],
        into: &mut Ways,
        text: &str,
        at: usize,
        state: StateID,
    ) {
        stack.push(Step::Go(state));
        while let Some(step) = stack.pop() {
            let mut state = match step {
                Step::Restore(slot, place) => {
                    places[slot] = place;
                    continue;
                }
                Step::Go(state) => state,
            };
            while into.enter(state) {
                state = match self.forward.state(state) {
                    State::Look { look, next } => {
                        let looks = self.forward.look_matcher();
                        if !looks.matches(*look, text.as_bytes(), at) {
                            break;
                        }
                        *next
                    }
                    State::Union { alternates } => {
                        let Some((first, rest)) = alternates.split_first() else { break };
                        stack.extend(rest.iter().rev().map(|state| Step::Go(*state)));
                        *first
                    }
                    State::BinaryUnion { alt1, alt2 } => {
                        stack.push(Step::Go(*alt2));
                        *alt1
                    }
                    State::Capture { next, slot, .. } => {
                        let slot = slot.as_usize();
                        stack.push(Step::Restore(slot, places[slot]));
                        places[slot] = Some(NonZeroUsize::MIN.saturating_add(at));
                        *next
                    }
                    State::ByteRange { .. }
                    | State::Sparse(_)
                    | State::Dense(_)
                    | State::Fail
                    | State::Match { .. } => {
                        into.places(state).copy_from_slice(places);
                        break;
                    }
                };
            }
        }
    }
}

/// An automaton of a program, with the states it has met so far.
struct Walked {
    dfa: DFA,
    cache: Cache,
    /// The bytes of the text between two ticks.
    stride: usize,
}

impl Walked {
    fn new(nfa: &NFA, kind: MatchKind) -> Result<Self> {
        let config = Config::new()
            .match_kind(kind)
            .cache_capacity(REGEX_CACHE_LIMIT_BYTES)
            .skip_cache_capacity_check(true);
        let dfa = DFA::builder().configure(config).build_from_nfa(nfa.clone()).map_err(broken)?;
        Ok(Self { cache: dfa.create_cache(), dfa, stride: stride(nfa.memory_usage()) })
    }
}

/// The automata that find the matches of a text one after the other, kept from one to the next.
pub(super) struct Search<'a> {
    pattern: &'a Stepped,
    forward: Walked,
    back: Option<Walked>,
}

impl Search<'_> {
    /// The first match in `text` at or after `from`, as the engine finds it: the leftmost, and of
    /// those the one the pattern prefers.
    pub(super) fn find(&mut self, text: &str, mut from: usize) -> Result<Option<(usize, usize)>> {
        loop {
            let Some(first) = self.pattern.first_start(text, from) else { return Ok(None) };
            let Some(end) = self.end_of_first(text, first)? else { return Ok(None) };
            if text.is_char_boundary(end) {
                return Ok(Some((self.start_of(text, first, end)?, end)));
            }
            // Only a match of no width ends inside a character, where there is none. No match
            // starts before it, or it would have been the first.
            from = end + 1;
        }
    }

    /// Where the first match at or after `from` ends.
    fn end_of_first(&mut self, text: &str, from: usize) -> Result<Option<usize>> {
        let Walked { dfa, cache, stride } = &mut self.forward;
        let input = Input::new(text).span(from..text.len());
        let mut state = dfa.start_state_forward(cache, &input).map_err(broken)?;
        let mut end = None;
        let mut at = from;
        for bytes in text.as_bytes()[from..].chunks(*stride) {
            deadline::tick()?;
            for &byte in bytes {
                state = dfa.next_state(cache, state, byte).map_err(broken)?;
                match told(state)? {
                    Told::Match => end = Some(at),
                    Told::Dead => return Ok(end),
                    Told::Nothing => {}
                }
                at += 1;
            }
        }
        state = dfa.next_eoi_state(cache, state).map_err(broken)?;
        if matches!(told(state)?, Told::Match) {
            end = Some(text.len());
        }
        Ok(end)
    }

    /// Where the match that ends at `end` starts, of those that start at or after `from`: the
    /// furthest to the left.
    fn start_of(&mut self, text: &str, from: usize, end: usize) -> Result<usize> {
        let back = match &mut self.back {
            Some(back) => back,
            none => none.insert(Walked::new(&self.pattern.back, MatchKind::All)?),
        };
        let Walked { dfa, cache, stride } = back;
        let input = Input::new(text).span(from..end).anchored(Anchored::Yes);
        let mut state = dfa.start_state_reverse(cache, &input).map_err(broken)?;
        let bytes = text.as_bytes();
        let mut start = None;
        let mut at = end;
        for stretch in bytes[from..end].rchunks(*stride) {
            deadline::tick()?;
            for &byte in stretch.iter().rev() {
                state = dfa.next_state(cache, state, byte).map_err(broken)?;
                match told(state)? {
                    Told::Match => start = Some(at),
                    Told::Dead => return start.ok_or_else(|| broken("no start")),
                    Told::Nothing => {}
                }
                at -= 1;
            }
        }
        // What stands before the text searched decides a boundary at its start.
        state = match from.checked_sub(1) {
            Some(before) => dfa.next_state(cache, state, bytes[before]).map_err(broken)?,
            None => dfa.next_eoi_state(cache, state).map_err(broken)?,
        };
        if matches!(told(state)?, Told::Match) {
            start = Some(from);
        }
        start.ok_or_else(|| broken("no start"))
    }
}

/// What is still to do of [`Stepped::follow`].
enum Step {
    Go(StateID),
    Restore(usize, Place),
}

/// A place in the text, one more than it is, so that none takes no room.
type Place = Option<NonZeroUsize>;

/// The ways through a pattern that are open at one place of the text, by the state each is in, with
/// the places of the groups on each.
struct Ways {
    /// The states entered, in the order the pattern prefers them.
    order: Vec<StateID>,
    entered: Vec<bool>,
    places: Vec<Place>,
    slots: usize,
}

impl Ways {
    fn new(states: usize, slots: usize) -> Self {
        Self {
            order: Vec::new(),
            entered: vec![false; states],
            places: vec![None; states * slots],
            slots,
        }
    }

    /// Whether `state` was not entered before: the first way to it is the one preferred.
    fn enter(&mut self, state: StateID) -> bool {
        let new = !std::mem::replace(&mut self.entered[state.as_usize()], true);
        if new {
            self.order.push(state);
        }
        new
    }

    fn places(&mut self, state: StateID) -> &mut [Place] {
        let at = state.as_usize() * self.slots;
        &mut self.places[at..at + self.slots]
    }

    fn clear(&mut self) {
        for state in self.order.drain(..) {
            self.entered[state.as_usize()] = false;
        }
    }
}

/// What a state of the automaton says.
enum Told {
    Nothing,
    Match,
    Dead,
}

fn told(state: LazyStateID) -> Result<Told> {
    if !state.is_tagged() {
        return Ok(Told::Nothing);
    }
    if state.is_match() {
        Ok(Told::Match)
    } else if state.is_dead() {
        Ok(Told::Dead)
    } else {
        // The automaton leaves a text to another engine only for a Unicode word boundary, and a
        // pattern has none (`super::ascii_classes`).
        Err(broken("a state it does not go on from"))
    }
}

/// The bytes of the text between two ticks, where each may cost a walk over so many of a program.
fn stride(a_byte: usize) -> usize {
    (PROGRAM_BYTES_A_TICK / a_byte.max(1)).clamp(1, TEXT_BYTES_A_TICK)
}
