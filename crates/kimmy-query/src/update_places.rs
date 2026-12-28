//! The places an update writes to in one document.
//!
//! A path with positional segments (`$`, `$[]`, `$[<identifier>]`) writes to a place for each
//! element they select, and an array can have a million elements while the path is as long as the
//! request may be. So no path is made for each place: a place is held as the positions its
//! segments take, a few bytes each, and only so many of them ([`MOST_HELD`]); past that they are
//! found again in the document as they are written. Two operations that write to one place are
//! found by following all the paths through the document together, which holds nothing for the
//! places it leaves.

use std::fmt::Write;
use std::sync::Arc;

use bson::{Bson, Document};
use kimmy_core::{Error, Result, deadline};

use crate::filter::{self, ArrayPosition};
use crate::path;
use crate::shape::ID_FIELD;
use crate::update::{ArrayFilter, Operation, conflict, has_positional, written_paths};

/// The most positions held for one update of one document, over all its operations: 256 KiB.
const MOST_HELD: usize = 65_536;

/// The places one operation writes to in one document.
pub(crate) struct Places<'a> {
    op: &'a Operation,
    held: Held,
}

enum Held {
    /// The operation does not apply.
    None,
    /// The path as it is written, which has no positional segment.
    AsWritten,
    /// The positions of each place, one after the other in element order: as many for each as the
    /// path has positional segments.
    Positions(Vec<u32>),
    /// More than are held.
    FoundAgain,
}

/// Each operation's places in `doc`, in operation order, and none for an operation that does not
/// apply. Every positional segment is followed, so a path that leads to none is refused here.
pub(crate) fn places_of<'a>(
    operations: &'a [Operation],
    doc: &Document,
    at: Option<&ArrayPosition>,
    applies: impl Fn(&Operation) -> bool,
) -> Result<Vec<Places<'a>>> {
    let mut room = MOST_HELD;
    operations
        .iter()
        .map(|op| {
            let held = if !applies(op) {
                Held::None
            } else if !has_positional(&op.path) {
                Held::AsWritten
            } else {
                let mut positions = Vec::new();
                let mut all = true;
                Selection::new(op, at).each(doc, &mut |place| {
                    all &= place.len() <= room;
                    if all {
                        room -= place.len();
                        positions.extend_from_slice(place);
                    }
                    Ok(())
                })?;
                if all { Held::Positions(positions) } else { Held::FoundAgain }
            };
            Ok(Places { op, held })
        })
        .collect()
}

impl Places<'_> {
    /// Whether [`Self::each`] reads the document it is given.
    pub(crate) fn are_found_again(&self) -> bool {
        matches!(self.held, Held::FoundAgain)
    }

    /// Give `f` the path of each place, in element order: `items.$[line].qty` over a document
    /// whose second and fourth line items satisfy `line` is `items.1.qty` and `items.3.qty`.
    /// None means that no element was selected, and the operation leaves the document as it found
    /// it. `before` is the document the places are of, as it was before the update.
    pub(crate) fn each(
        &self,
        before: &Document,
        at: Option<&ArrayPosition>,
        f: &mut dyn FnMut(&str) -> Result<()>,
    ) -> Result<()> {
        let mut path = Filled { segments: path::segments(&self.op.path), text: String::new() };
        match &self.held {
            Held::None => Ok(()),
            Held::AsWritten => {
                deadline::tick()?;
                f(&self.op.path)
            }
            Held::Positions(positions) => {
                let each = path.segments.iter().filter(|segment| is_positional(segment)).count();
                positions.chunks_exact(each).try_for_each(|place| {
                    deadline::tick()?;
                    f(path.at(place))
                })
            }
            Held::FoundAgain => {
                Selection::new(self.op, at).each(before, &mut |place| f(path.at(place)))
            }
        }
    }
}

fn is_positional(segment: &str) -> bool {
    segment == "$" || segment.starts_with("$[")
}

/// A path with a position in the place of each of its positional segments.
struct Filled<'a> {
    segments: Vec<&'a str>,
    text: String,
}

impl Filled<'_> {
    /// The path as far as `positions` go: up to the next positional segment.
    fn at(&mut self, positions: &[u32]) -> &str {
        self.text.clear();
        let mut positions = positions.iter();
        for (n, segment) in self.segments.iter().enumerate() {
            let position = if is_positional(segment) {
                let Some(position) = positions.next() else { break };
                Some(position)
            } else {
                None
            };
            if n > 0 {
                self.text.push('.');
            }
            match position {
                Some(position) => {
                    let _ = write!(self.text, "{position}");
                }
                None => self.text.push_str(segment),
            }
        }
        &self.text
    }
}

/// The elements the positional segments of one path select in a document.
struct Selection<'a> {
    path: &'a str,
    segments: Vec<&'a str>,
    filters: &'a [Arc<ArrayFilter>],
    /// The element the filter matched, for a `$` segment.
    at: Option<&'a ArrayPosition>,
}

impl<'a> Selection<'a> {
    fn new(op: &'a Operation, at: Option<&'a ArrayPosition>) -> Self {
        Self { path: &op.path, segments: path::segments(&op.path), filters: &op.array_filters, at }
    }

    /// Give `f` the positions of each place, in element order.
    fn each(&self, doc: &Document, f: &mut dyn FnMut(&[u32]) -> Result<()>) -> Result<()> {
        // For the message when an array filter's `$expr` cannot be evaluated.
        let id = doc.get(ID_FIELD);
        self.follow(doc.get(self.segments[0]), 1, id, &mut Vec::new(), f)
    }

    /// The path up to `segment`, as it is in this place.
    fn prefix(&self, segment: usize, positions: &[u32]) -> String {
        let segments = self.segments[..segment].to_vec();
        Filled { segments, text: String::new() }.at(positions).to_string()
    }

    fn follow(
        &self,
        mut value: Option<&Bson>,
        mut from: usize,
        id: Option<&Bson>,
        positions: &mut Vec<u32>,
        f: &mut dyn FnMut(&[u32]) -> Result<()>,
    ) -> Result<()> {
        // A plain segment descends when it can; when it cannot, the remaining
        // segments are carried along as they are, and the operator decides what
        // an absent path means (`$set` creates it, `$pull` ignores it).
        let Some(plain) = self.segments[from..].iter().position(|segment| is_positional(segment))
        else {
            return f(positions);
        };
        for segment in &self.segments[from..from + plain] {
            value = step(value, segment);
        }
        from += plain;
        let (head, path) = (self.segments[from], self.path);

        if head == "$" {
            let here = self.prefix(from, positions);
            let Some(at) = self.at else {
                return Err(Error::InvalidUpdate(format!(
                    "the `$` positional operator in {path:?} needs the query to have matched an \
                     element of an array: the filter must match on an array field, and the update \
                     path must go through that same array"
                )));
            };
            if at.path != here {
                return Err(Error::InvalidUpdate(format!(
                    "the `$` in {path:?} follows {here:?}, but the filter matched an element of \
                     {:?}; the update path must go through the array the filter matched on",
                    at.path
                )));
            }
            let Some(Bson::Array(items)) = value else {
                return Err(Error::InvalidUpdate(format!(
                    "the path {here:?} must be an array to apply \"$\" in {path:?}"
                )));
            };
            let Some(item) = items.get(at.index) else {
                return Err(Error::InvalidUpdate(format!(
                    "the element {} the filter matched is not in {here:?} (in {path:?})",
                    at.index
                )));
            };
            return self.enter(item, at.index, from, id, positions, f);
        }

        // A positional segment has nothing to select from unless there is an
        // array here. Creating one, or treating a scalar as a one-element
        // array, would write somewhere the caller did not point at.
        let Some(Bson::Array(items)) = value else {
            let at = self.prefix(from, positions);
            return Err(Error::InvalidUpdate(match value {
                None => format!("the path {at:?} must exist to apply {head:?} in {path:?}"),
                Some(_) => {
                    format!("the path {at:?} must be an array to apply {head:?} in {path:?}")
                }
            }));
        };
        let selector = selector(head, self.filters)?;
        for (index, item) in items.iter().enumerate() {
            deadline::tick()?;
            if selects(selector, item, id)? {
                self.enter(item, index, from, id, positions, f)?;
            }
        }
        Ok(())
    }

    fn enter(
        &self,
        item: &Bson,
        index: usize,
        from: usize,
        id: Option<&Bson>,
        positions: &mut Vec<u32>,
        f: &mut dyn FnMut(&[u32]) -> Result<()>,
    ) -> Result<()> {
        positions.push(u32::try_from(index).expect("a document has fewer elements"));
        let entered = self.follow(Some(item), from + 1, id, positions, f);
        positions.pop();
        entered
    }
}

/// Where a plain segment leads: to a field of a document, or to an element of an array.
fn step<'d>(value: Option<&'d Bson>, segment: &str) -> Option<&'d Bson> {
    match value? {
        Bson::Document(child) => child.get(segment),
        Bson::Array(items) => path::array_index(segment).and_then(|i| items.get(i)),
        _ => None,
    }
}

/// The filter that a `$[<identifier>]` segment names, and none for `$[]`.
fn selector<'a>(segment: &str, filters: &'a [Arc<ArrayFilter>]) -> Result<Option<&'a ArrayFilter>> {
    let named = segment.strip_prefix("$[").and_then(|s| s.strip_suffix(']')).unwrap_or_default();
    if named.is_empty() {
        return Ok(None);
    }
    filters
        .iter()
        .find(|f| f.identifier == named)
        .map(|f| Some(&**f))
        .ok_or_else(|| Error::InvalidUpdate(format!("no array filter for identifier {named:?}")))
}

fn selects(selector: Option<&ArrayFilter>, item: &Bson, id: Option<&Bson>) -> Result<bool> {
    selector.map_or(Ok(true), |f| filter::matches_element(&f.filter, &f.identifier, item, id))
}

/// Refuse operations that write to one place, or one inside a place of another; returns how
/// often a path was taken a segment further. With no document the paths are compared as they are
/// written, and with one by what they reach in it.
///
/// All the paths are followed together, and at each step only those that are still in one place:
/// a path that no other shares a segment with is left at once. A digit segment is the index it
/// spells (`a.01` is `a.1`, by [`path::array_index`]) only where the value it steps into is an
/// array; where that value is a document, or is not there, it is a field name and stays as
/// written, so `o.01` and `o.1` are two fields (q7s2y 34 to 59, q7s2u, q7s2v), and two writes to
/// one array element are one path written twice, which the reference's server aborts on (q7s2y 1
/// to 33 and 64). `a.+1` is not an index: a sign makes the segment a field name. The first
/// segment names a field of the document itself, which is never an array.
///
/// Two paths of the same operation are not compared: a positional operation's paths reach distinct
/// elements, and a `$rename` whose source and destination overlap is not this rule's business.
/// Of several conflicts the one refused is that of the first operation, in the order they are
/// written, that writes where one before it does, at the first of its places.
pub(crate) fn refuse_overlap(
    operations: &[Operation],
    against: Option<(&Document, Option<&ArrayPosition>)>,
    applies: impl Fn(&Operation) -> bool,
) -> Result<usize> {
    let mut paths = Vec::new();
    for (op, operation) in operations.iter().enumerate() {
        if applies(operation) {
            for (nth, path) in written_paths(operation).into_iter().enumerate() {
                paths.push(Path { op, nth, segments: path::segments(path) });
            }
        }
    }
    let (doc, at) = against.unzip();
    let mut search = Search {
        operations,
        paths: &paths,
        read: doc.is_some(),
        at: at.flatten(),
        id: doc.and_then(|doc| doc.get(ID_FIELD)),
        way: Vec::new(),
        first: None,
        steps: 0,
    };
    let mut all: Vec<usize> = (0..paths.len()).collect();
    search.by_name(&mut all, 0, |name| doc.and_then(|doc| doc.get(name)))?;
    let Some(found) = search.first else { return Ok(search.steps) };
    let where_ = if doc.is_some() { " in this document" } else { "" };
    Err(conflict(
        &operations[found.earlier.0],
        &operations[found.later.0],
        &spelled(&found.theirs),
        &spelled(&found.place),
        where_,
    ))
}

/// One path that an operation writes.
struct Path<'a> {
    op: usize,
    /// Which of the operation's: a `$rename` has a second.
    nth: usize,
    segments: Vec<&'a str>,
}

/// A step of the way through a document. The steps of one path at one depth are all of one kind
/// that matters to their order: names it spells once, or positions in element order.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Step<'a> {
    Name(&'a str),
    Position(usize),
}

fn spelled(way: &[Step<'_>]) -> String {
    let mut out = String::new();
    for (n, step) in way.iter().enumerate() {
        if n > 0 {
            out.push('.');
        }
        match step {
            Step::Name(name) => out.push_str(name),
            Step::Position(at) => {
                let _ = write!(out, "{at}");
            }
        }
    }
    out
}

/// Two paths in one place, ordered by which is refused: the least.
#[derive(PartialEq, Eq, PartialOrd, Ord)]
struct Overlap<'a> {
    /// The later operation, and which of its paths.
    later: (usize, usize),
    /// The place it writes to.
    place: Vec<Step<'a>>,
    /// What the other writes to: the same place, one inside it, or one it is inside.
    kind: u8,
    /// Of the places it is inside, the outermost.
    outer: usize,
    earlier: (usize, usize),
    theirs: Vec<Step<'a>>,
}

struct Search<'a> {
    operations: &'a [Operation],
    paths: &'a [Path<'a>],
    /// Whether the paths are read in a document.
    read: bool,
    at: Option<&'a ArrayPosition>,
    id: Option<&'a Bson>,
    /// The steps to where the search is.
    way: Vec<Step<'a>>,
    first: Option<Overlap<'a>>,
    steps: usize,
}

impl<'a> Search<'a> {
    /// `here` are the paths that all lead to `value`, by their first `depth` segments.
    fn at(&mut self, value: Option<&'a Bson>, here: &[usize], depth: usize) -> Result<()> {
        let paths = self.paths;
        let (ended, mut going): (Vec<usize>, Vec<usize>) =
            here.iter().copied().partition(|&path| paths[path].segments.len() == depth);
        self.compare(value, &ended, &going)?;
        let Some((&one, rest)) = going.split_first() else { return Ok(()) };
        if rest.iter().all(|&path| paths[path].op == paths[one].op) {
            return Ok(());
        }
        match value {
            Some(Bson::Array(items)) if self.read => self.in_array(items, going, depth),
            Some(Bson::Document(doc)) => self.by_name(&mut going, depth, |name| doc.get(name)),
            _ => self.by_name(&mut going, depth, |_| None),
        }
    }

    /// Go on with the paths whose next segment is one name.
    fn by_name(
        &mut self,
        going: &mut [usize],
        depth: usize,
        under: impl Fn(&str) -> Option<&'a Bson>,
    ) -> Result<()> {
        let paths = self.paths;
        let name = |path: usize| paths[path].segments[depth];
        self.steps += going.len();
        going.sort_by_key(|&path| name(path));
        for here in going.chunk_by(|&a, &b| name(a) == name(b)) {
            if here.len() > 1 {
                self.enter(Step::Name(name(here[0])), under(name(here[0])), here, depth)?;
            }
        }
        Ok(())
    }

    fn in_array(&mut self, items: &'a [Bson], going: Vec<usize>, depth: usize) -> Result<()> {
        // The paths that lead to one element, by its position, and those that select some.
        let (mut to_one, mut names, mut selecting) = (Vec::new(), Vec::new(), Vec::new());
        for path in going {
            let segment = self.paths[path].segments[depth];
            if segment == "$" {
                to_one.extend(self.at.map(|at| (at.index, path)));
            } else if is_positional(segment) {
                let filters = &self.operations[self.paths[path].op].array_filters;
                selecting.push((selector(segment, filters)?, path));
            } else if let Some(index) = path::array_index(segment) {
                to_one.push((index, path));
            } else {
                names.push(path);
            }
        }
        self.by_name(&mut names, depth, |_| None)?;
        self.steps += to_one.len();
        to_one.sort_by_key(|(index, _)| *index);
        let mut to_one = to_one.chunk_by(|a, b| a.0 == b.0).peekable();
        let mut here = Vec::new();
        let mut index = 0;
        loop {
            // Two paths that select elements can meet in any, and one only where another leads.
            if selecting.len() < 2 || index >= items.len() {
                match to_one.peek() {
                    Some(next) => index = index.max(next[0].0),
                    None => return Ok(()),
                }
            }
            deadline::tick()?;
            here.clear();
            if let Some(next) = to_one.next_if(|next| next[0].0 == index) {
                here.extend(next.iter().map(|(_, path)| *path));
            }
            if let Some(item) = items.get(index) {
                self.steps += selecting.len();
                for (selector, path) in &selecting {
                    if selects(*selector, item, self.id)? {
                        here.push(*path);
                    }
                }
            }
            if here.len() > 1 {
                self.enter(Step::Position(index), items.get(index), &here, depth)?;
            }
            index += 1;
        }
    }

    fn enter(
        &mut self,
        step: Step<'a>,
        value: Option<&'a Bson>,
        here: &[usize],
        depth: usize,
    ) -> Result<()> {
        self.way.push(step);
        let entered = self.at(value, here, depth + 1);
        self.way.pop();
        entered
    }

    /// Note each path that ends here with each other operation's that ends here too or goes on.
    fn compare(&mut self, value: Option<&'a Bson>, ended: &[usize], going: &[usize]) -> Result<()> {
        for (n, &a) in ended.iter().enumerate() {
            for &b in &ended[n + 1..] {
                if self.is_wanted(a, b) {
                    self.note(a, b, self.way.clone(), self.way.clone());
                }
            }
        }
        if ended.is_empty() {
            return Ok(());
        }
        for &b in going {
            if !ended.iter().any(|&a| self.is_wanted(a, b)) {
                continue;
            }
            // An operation writes nowhere where its path selects nothing further on.
            let mut inside = self.way.clone();
            if !self.first_place(value, &self.paths[b], &mut inside)? {
                continue;
            }
            for &a in ended {
                if self.is_wanted(a, b) {
                    self.note(a, b, self.way.clone(), inside.clone());
                }
            }
        }
        Ok(())
    }

    /// Whether two paths are of two operations whose overlap would be refused before the one
    /// found so far, or at another place of the same operation.
    fn is_wanted(&self, a: usize, b: usize) -> bool {
        let (a, b) = (self.paths[a].op, self.paths[b].op);
        a != b && self.first.as_ref().is_none_or(|first| a.max(b) <= first.later.0)
    }

    fn note(&mut self, a: usize, b: usize, at_a: Vec<Step<'a>>, at_b: Vec<Step<'a>>) {
        let of = |path: usize| (self.paths[path].op, self.paths[path].nth);
        let ((later, place), (earlier, theirs)) = if of(a) > of(b) {
            ((of(a), at_a), (of(b), at_b))
        } else {
            ((of(b), at_b), (of(a), at_a))
        };
        let (kind, outer) = match place.len().cmp(&theirs.len()) {
            std::cmp::Ordering::Equal => (0, 0),
            std::cmp::Ordering::Less => (1, 0),
            std::cmp::Ordering::Greater => (2, theirs.len()),
        };
        let found = Overlap { later, place, kind, outer, earlier, theirs };
        if self.first.as_ref().is_none_or(|first| found < *first) {
            self.first = Some(found);
        }
    }

    /// The first place at or below `value` that the rest of `path` leads to, if there is one:
    /// `place` is the way to `value` and is left at what was found.
    fn first_place(
        &self,
        mut value: Option<&'a Bson>,
        path: &Path<'a>,
        place: &mut Vec<Step<'a>>,
    ) -> Result<bool> {
        for &segment in &path.segments[place.len()..] {
            let items = match value {
                Some(Bson::Array(items)) if self.read => items,
                _ => {
                    place.push(Step::Name(segment));
                    value = step(value, segment);
                    continue;
                }
            };
            if is_positional(segment) && segment != "$" {
                let selector = selector(segment, &self.operations[path.op].array_filters)?;
                for (index, item) in items.iter().enumerate() {
                    deadline::tick()?;
                    let depth = place.len();
                    if selects(selector, item, self.id)? {
                        place.push(Step::Position(index));
                        if self.first_place(Some(item), path, place)? {
                            return Ok(true);
                        }
                        place.truncate(depth);
                    }
                }
                return Ok(false);
            }
            let index = match self.at {
                Some(at) if segment == "$" => Some(at.index),
                _ => path::array_index(segment),
            };
            place.push(index.map_or(Step::Name(segment), Step::Position));
            value = index.and_then(|index| items.get(index));
        }
        Ok(true)
    }
}
