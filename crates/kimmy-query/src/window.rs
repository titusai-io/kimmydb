//! `$setWindowFields` (ADR-264): a value computed for every document from a window of the
//! documents around it in its partition.
//!
//! ```text
//! {$setWindowFields: {
//!   partitionBy: <expression>,            // optional; absent or constant = one partition
//!   sortBy: {<field>: 1 | -1, ...},       // optional; required by anything order-dependent
//!   output: {<field>: {<operator>: <args>, window: {documents: [lo, hi]}
//!                                                | {range: [lo, hi], unit: <unit>}}, ...}
//! }}
//! ```
//!
//! # How a run goes
//!
//! The stage is blocking. Every input document is buffered and filed under its partition
//! (the value of `partitionBy`, compared as `$group` compares keys); each partition is sorted
//! by `sortBy` (stable, the order `$sort` uses); then every output is computed for every
//! document of the partition from the **original** documents, so an output cannot read
//! another output of the same stage, and written into the document at the end. Documents leave
//! partition by partition, the partitions in ascending order of the value of `partitionBy`
//! (null and missing are one partition; `1` and `1.0` are one), and within a partition in
//! `sortBy` order (arrival order when there is no `sortBy`).
//!
//! # Windows
//!
//! A window is a pair of bounds, each `"unbounded"`, `"current"` or a number, and the documents
//! of the partition between them, ends included. A `documents` window counts positions from the
//! current document. A `range` window counts distance in the one ascending `sortBy` field (a
//! number, or a date with a `unit`): a numeric bound includes every document tied with the
//! current one at that distance, and `"current"` is the current document itself, so
//! `[unbounded, current]` takes the tied documents that come before it and not those after.
//!
//! Because the bounds are relative to the current document, both ends of the window only ever
//! move forward as the current document does, so each document is added to the running state once
//! and removed once ([`crate::window_acc`] holds the states). The loops that walk a partition
//! tick the request's deadline (ADR-266) once for each document they pass, on the count the
//! thread shares (`deadline::tick`): the partition and sort-key build, each output's
//! computation, and the write-back. A sort looks at it as the sort of a pipeline does
//! ([`shape::sort_by_until_deadline`]). A loop added here does the same.
//!
//! # Memory
//!
//! Whatever is as long as the input is charged to the request's byte budget
//! ([`crate::budget`]), before it is made or as it grows, and the stage is refused `413` at the
//! first byte over (ADR-314): the documents, which stay in the one list they came in; the table
//! of the partitions, until the documents are in their order; the sort keys of a partition,
//! until it is sorted; for each output the column its values wait in, until they are in the
//! documents, and the lists it reads the partition into; what it keeps of the documents in its
//! window; and every value produced. A cumulative `$push` over a large partition, whose output
//! is quadratic, is refused while it is made and not after.

use std::cmp::Ordering;
use std::collections::VecDeque;

use bson::{Bson, Document};
use kimmy_core::cmp::canonical_cmp;
use kimmy_core::decimal::arith;
use kimmy_core::decimal::{Raw, decode_raw, pack_raw};
use kimmy_core::limits::check_path_names;
use kimmy_core::{Error, Result, path};

use crate::accumulators::{self, Kind};
use crate::aggregate::{Accumulator, Limits, group_key, parse_accumulators};
use crate::budget::{Lease, held_entry, held_slots};
use crate::deadline;
use crate::expr::{Binding, Expr, add_to_date, as_integer, type_name, unit_millis};
use crate::shape::{self, SortKey};
use crate::window_acc::{
    BestSlider, CovSlider, DoubleSum, ExtremeSlider, Kept, Queue, QueueSlider, RankedSlider,
    SetSlider, Slider, StdDevSlider, SumSlider, eval, eval_present,
};

/// How a stage splits its input.
#[derive(Clone, Debug)]
pub enum Partition {
    /// Everything is one partition.
    Whole,
    /// By the value of an expression.
    Expr(Expr),
    /// By the values of these fields (a missing field is not the same partition as a null one).
    Fields(Vec<String>),
}

/// One end of a `range` window.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum RangeBound {
    Unbounded,
    /// The current document itself.
    Current,
    /// A distance from the current document's sort value.
    Offset(f64),
}

/// The bounds of a window, in the units of the window kind.
#[derive(Clone, Debug, PartialEq)]
pub enum Window {
    /// The whole partition.
    Whole,
    /// Positions around the current document; `None` is `"unbounded"`.
    Documents(Option<i64>, Option<i64>),
    /// Distances in the `sortBy` value. `unit` is set for a date.
    Range { lo: RangeBound, hi: RangeBound, unit: Option<String> },
}

impl Window {
    /// Whether the window starts at the first document of the partition for every
    /// document: the whole partition, or a lower bound that is `"unbounded"`. The reference
    /// computes such a window with the plain accumulator and any other with one that can
    /// take a document out, and the two answer a one-value deviation differently.
    pub(crate) fn starts_unbounded(&self) -> bool {
        match self {
            Window::Whole | Window::Documents(None, _) => true,
            Window::Range { lo, .. } => matches!(lo, RangeBound::Unbounded),
            Window::Documents(Some(_), _) => false,
        }
    }
}

/// What one output field computes.
#[derive(Clone, Debug)]
pub enum Func {
    /// A `$group` accumulator over a window.
    Acc {
        acc: Accumulator,
        window: Window,
    },
    /// `$covariancePop` and `$covarianceSamp` over a window.
    Covariance {
        exprs: Box<[Expr; 2]>,
        sample: bool,
        window: Window,
    },
    Rank,
    DenseRank,
    DocumentNumber,
    Shift {
        output: Expr,
        by: i64,
        default: Option<Expr>,
    },
    Derivative {
        input: Expr,
        unit: Option<String>,
        window: Window,
    },
    Integral {
        input: Expr,
        unit: Option<String>,
        window: Window,
    },
    ExpMovingAvg {
        input: Expr,
        /// The weight of the newest value, as a `Decimal128`: the reference works the
        /// average in decimal, which is why `N: 2` over `[1, 2]` is `1.6666666666666667`
        /// and not the `...65` that a double's `prev + alpha * (x - prev)` gives.
        alpha: Raw,
    },
    Locf(Expr),
    LinearFill(Expr),
}

/// One output field.
#[derive(Clone, Debug)]
pub struct Output {
    pub name: String,
    pub func: Func,
}

/// A parsed `$setWindowFields`.
#[derive(Clone, Debug)]
pub struct WindowSpec {
    /// The stage that runs it: `$setWindowFields`, or `$fill` for a `$fill` with a method.
    pub stage: &'static str,
    pub partition: Partition,
    pub sort: Vec<SortKey>,
    pub outputs: Vec<Output>,
}

// ---------------------------------------------------------------------------
// Parsing
// ---------------------------------------------------------------------------

fn bad<T>(message: impl Into<String>) -> Result<T> {
    Err(Error::InvalidQuery(message.into()))
}

/// The window accumulators: the `$group` ones without `$mergeObjects`, which the reference
/// refuses too.
const ACCUMULATORS: [&str; 19] = [
    "$sum",
    "$avg",
    "$min",
    "$max",
    "$count",
    "$push",
    "$addToSet",
    "$first",
    "$last",
    "$stdDevPop",
    "$stdDevSamp",
    "$top",
    "$bottom",
    "$topN",
    "$bottomN",
    "$firstN",
    "$lastN",
    "$maxN",
    "$minN",
];

/// Parse `sortBy`: a document of `1` and `-1`; `{}` is no sort.
pub(crate) fn parse_sort_by(stage: &str, value: &Bson) -> Result<Vec<SortKey>> {
    let Some(doc) = value.as_document() else {
        return bad(format!("{stage} `sortBy` must be a document, found {}", type_name(value)));
    };
    for (field, direction) in doc {
        if field.is_empty() || field.starts_with('$') {
            return bad(format!("{stage} `sortBy` names a field, not {field:?}"));
        }
        if shape::direction_of(direction).is_none() {
            return bad(format!("{stage} `sortBy` direction for {field:?} must be 1 or -1"));
        }
    }
    shape::parse_sort(doc)
}

/// Parse a field name an operator writes: not empty, no `$` start, no empty path segment, and
/// no more names than a value in a query has levels, each of which can become a document.
pub(crate) fn check_output_name(stage: &str, name: &str) -> Result<()> {
    if let Err(why) = check_path_names(name) {
        return bad(format!("{stage} output field name: {why}"));
    }
    if name.is_empty()
        || name.starts_with('$')
        || name.contains('\0')
        || name.split('.').any(str::is_empty)
    {
        return bad(format!(
            "{stage} output field names cannot be empty, start with `$`, or hold an empty path \
             segment: {name:?}"
        ));
    }
    Ok(())
}

/// `{$setWindowFields: {partitionBy, sortBy, output}}`.
pub fn parse(spec: &Document, vars: &[String]) -> Result<WindowSpec> {
    for key in spec.keys() {
        if !matches!(key.as_str(), "partitionBy" | "sortBy" | "output") {
            return bad(format!(
                "$setWindowFields does not take `{key}`; its fields are partitionBy, sortBy and \
                 output"
            ));
        }
    }
    let partition = match spec.get("partitionBy") {
        None | Some(Bson::Null) => Partition::Whole,
        Some(value) => match Expr::parse_with_vars(value, vars)? {
            Expr::Literal(_) => Partition::Whole,
            expr => Partition::Expr(expr),
        },
    };
    let sort = match spec.get("sortBy") {
        None => Vec::new(),
        Some(value) => parse_sort_by("$setWindowFields", value)?,
    };
    let Some(output) = spec.get("output") else {
        return bad("$setWindowFields needs `output`: {<field>: {<operator>: <args>, window: ..}}");
    };
    let Some(output) = output.as_document() else {
        return bad(format!(
            "$setWindowFields `output` must be a document, found {}",
            type_name(output)
        ));
    };
    let mut outputs = Vec::with_capacity(output.len());
    for (name, value) in output {
        check_output_name("$setWindowFields", name)?;
        let sort_given = spec.contains_key("sortBy");
        outputs.push(Output {
            name: name.clone(),
            func: parse_output(name, value, &sort, sort_given, vars)?,
        });
    }
    Ok(WindowSpec { stage: "$setWindowFields", partition, sort, outputs })
}

/// A whole number that fits an `Int32`: how far a `documents` bound, a `$shift` and a date
/// `range` bound may reach.
fn small_integer(value: &Bson, what: &str) -> Result<i64> {
    let n = as_integer(value, what)?;
    if i32::try_from(n).is_err() {
        return bad(format!("{what} must be an integer that fits 32 bits, found {n}"));
    }
    Ok(n)
}

fn parse_output(
    name: &str,
    value: &Bson,
    sort: &[SortKey],
    sort_given: bool,
    vars: &[String],
) -> Result<Func> {
    let Some(spec) = value.as_document() else {
        return bad(format!(
            "$setWindowFields output `{name}` must be a document naming a window operator, found {}",
            type_name(value)
        ));
    };
    let mut op: Option<(&String, &Bson)> = None;
    let mut window: Option<&Bson> = None;
    for (key, arg) in spec {
        if key == "window" {
            window = Some(arg);
        } else if key.starts_with('$') {
            if let Some((first, _)) = op {
                return bad(format!(
                    "$setWindowFields output `{name}` names two window operators, {first} and {key}"
                ));
            }
            op = Some((key, arg));
        } else {
            return bad(format!(
                "$setWindowFields output `{name}` has the unknown field `{key}`; it is one window \
                 operator and an optional `window`"
            ));
        }
    }
    let Some((op, arg)) = op else {
        return bad(format!("$setWindowFields output `{name}` names no window operator"));
    };
    // A `sortBy` is needed, and `sortBy: {}` is one: no order, so the documents are taken
    // in the order they arrive, as the reference takes them.
    let need_sort = |why: &str| -> Result<()> {
        if !sort_given {
            return bad(format!("{op} requires a `sortBy`: {why}"));
        }
        Ok(())
    };
    let refuse_window = || -> Result<()> {
        if window.is_some() {
            return bad(format!(
                "{op} does not take a `window`: it is computed over the whole partition"
            ));
        }
        Ok(())
    };
    let single_sort = || -> Result<()> {
        if sort.len() != 1 {
            return bad(format!("{op} requires a `sortBy` of exactly one field"));
        }
        Ok(())
    };
    match op.as_str() {
        "$rank" | "$denseRank" | "$documentNumber" => {
            if !matches!(arg, Bson::Document(d) if d.is_empty()) {
                return bad(format!("{op} takes no arguments, i.e. {op}: {{}}"));
            }
            refuse_window()?;
            single_sort()?;
            Ok(match op.as_str() {
                "$rank" => Func::Rank,
                "$denseRank" => Func::DenseRank,
                _ => Func::DocumentNumber,
            })
        }
        "$shift" => {
            let d = argument(op, arg, &["output", "by", "default"], &["output", "by"])?;
            refuse_window()?;
            need_sort("it counts documents in the sort order")?;
            let by = small_integer(&d["by"], "$shift `by`")?;
            let default = match d.get("default") {
                None => None,
                Some(v) => {
                    let expr = Expr::parse_with_vars(v, vars)?;
                    if expr.reads_document() {
                        return bad(
                            "$shift `default` must be a constant: it cannot read the document",
                        );
                    }
                    // A `$rand` reads no document but is not a constant either: it would be
                    // drawn for each document that needs the default.
                    if expr.draws_random() {
                        return bad(
                            "$shift `default` must be a constant: it cannot draw a random number",
                        );
                    }
                    Some(expr)
                }
            };
            Ok(Func::Shift { output: Expr::parse_with_vars(&d["output"], vars)?, by, default })
        }
        "$derivative" | "$integral" => {
            let d = argument(op, arg, &["input", "unit"], &["input"])?;
            single_sort()?;
            let unit = match d.get("unit") {
                None => None,
                Some(Bson::String(u))
                    if matches!(
                        u.as_str(),
                        "week" | "day" | "hour" | "minute" | "second" | "millisecond"
                    ) =>
                {
                    Some(u.clone())
                }
                Some(other) => {
                    return bad(format!(
                        "{op} `unit` must be one of week, day, hour, minute, second or \
                         millisecond, found {}",
                        match other {
                            Bson::String(u) => format!("{u:?}"),
                            other => type_name(other).to_string(),
                        }
                    ));
                }
            };
            let Some(window) = window else {
                return bad(format!("{op} requires a `window`"));
            };
            let window = parse_window(op, window, sort, sort_given)?;
            let input = Expr::parse_with_vars(&d["input"], vars)?;
            Ok(if op == "$derivative" {
                Func::Derivative { input, unit, window }
            } else {
                Func::Integral { input, unit, window }
            })
        }
        "$expMovingAvg" => {
            let d = argument(op, arg, &["input", "N", "alpha"], &["input"])?;
            refuse_window()?;
            need_sort("it weights documents by their position")?;
            let alpha = match (d.get("N"), d.get("alpha")) {
                (Some(_), Some(_)) => {
                    return bad("$expMovingAvg takes exactly one of `N` and `alpha`, found both");
                }
                (None, None) => return bad("$expMovingAvg requires `N` or `alpha`"),
                (Some(n), None) => {
                    let n = as_integer(n, "$expMovingAvg `N`")?;
                    if n < 1 {
                        return bad(format!("$expMovingAvg `N` must be at least 1, found {n}"));
                    }
                    // 2 / (N + 1) in decimal, to 34 digits, as the reference computes it.
                    arith::div(&arith::from_i64(2), &arith::from_i64(n.saturating_add(1)))
                        .map_err(|_| Error::Internal("N + 1 is zero".into()))?
                }
                (None, Some(a)) => match accumulators::numeric(a) {
                    Some(x) if x > 0.0 && x < 1.0 => match a {
                        Bson::Decimal128(d) => decode_raw(d),
                        _ => ema_decimal(x),
                    },
                    Some(a) => {
                        return bad(format!(
                            "$expMovingAvg `alpha` must be greater than 0 and less than 1, found {a}"
                        ));
                    }
                    None => {
                        return bad(format!(
                            "$expMovingAvg `alpha` must be a number, found {}",
                            type_name(a)
                        ));
                    }
                },
            };
            Ok(Func::ExpMovingAvg { input: Expr::parse_with_vars(&d["input"], vars)?, alpha })
        }
        "$locf" | "$linearFill" => {
            refuse_window()?;
            // `$locf` carries a value forward in the order the documents arrive when there
            // is no `sortBy`; `$linearFill` needs the one field to interpolate along.
            if op == "$linearFill" {
                single_sort()?;
            }
            let expr = Expr::parse_with_vars(arg, vars)?;
            Ok(if op == "$locf" { Func::Locf(expr) } else { Func::LinearFill(expr) })
        }
        "$covariancePop" | "$covarianceSamp" => {
            let exprs = match arg {
                Bson::Array(items) if items.len() == 2 => [
                    Expr::parse_with_vars(&items[0], vars)?,
                    Expr::parse_with_vars(&items[1], vars)?,
                ],
                _ => return bad(format!("{op} takes an array of two expressions, [x, y]")),
            };
            let window = match window {
                None => Window::Whole,
                Some(w) => parse_window(op, w, sort, sort_given)?,
            };
            Ok(Func::Covariance { exprs: Box::new(exprs), sample: op == "$covarianceSamp", window })
        }
        op if ACCUMULATORS.contains(&op) => {
            let mut call = Document::new();
            call.insert(op, arg.clone());
            let mut wrapper = Document::new();
            wrapper.insert("x", call);
            let mut parsed = parse_accumulators("$setWindowFields", &wrapper, vars, false)?;
            let acc = parsed.remove(0).1;
            let window = match window {
                None => Window::Whole,
                Some(w) => parse_window(op, w, sort, sort_given)?,
            };
            Ok(Func::Acc { acc, window })
        }
        other => bad(format!(
            "{other} is not a window operator; supported: {}, $covariancePop, $covarianceSamp, \
             $rank, $denseRank, $documentNumber, $shift, $derivative, $integral, \
             $expMovingAvg, $locf, $linearFill",
            ACCUMULATORS.join(", ")
        )),
    }
}

/// The argument document of an operator: the `allowed` fields only, and all of `required`.
fn argument<'a>(
    op: &str,
    arg: &'a Bson,
    allowed: &[&str],
    required: &[&str],
) -> Result<&'a Document> {
    let Some(d) = arg.as_document() else {
        return bad(format!("{op} requires an object as its argument, found {}", type_name(arg)));
    };
    for key in d.keys() {
        if !allowed.contains(&key.as_str()) {
            return bad(format!("{op} found an unknown argument: {key}"));
        }
    }
    for key in required {
        if !d.contains_key(key) {
            return bad(format!("{op} requires `{key}` to be specified"));
        }
    }
    Ok(d)
}

fn parse_window(op: &str, value: &Bson, sort: &[SortKey], sort_given: bool) -> Result<Window> {
    let Some(w) = value.as_document() else {
        return bad(format!("{op} `window` must be a document, found {}", type_name(value)));
    };
    for key in w.keys() {
        if !matches!(key.as_str(), "documents" | "range" | "unit") {
            return bad(format!(
                "{op} `window` does not take `{key}`; it is `documents` or `range` (with `unit`)"
            ));
        }
    }
    match (w.get("documents"), w.get("range")) {
        (Some(_), Some(_)) => {
            bad(format!("{op} `window` takes one of `documents` and `range`, found both"))
        }
        // An empty window is the whole partition, as the reference reads it.
        (None, None) if w.is_empty() => Ok(Window::Whole),
        (None, None) => bad(format!("{op} `window` needs `documents` or `range`")),
        (Some(docs), None) => {
            if w.contains_key("unit") {
                return bad(format!("{op} `window` `unit` goes with `range`, not `documents`"));
            }
            let [lo, hi] = bound_pair(op, "documents", docs)?;
            let one = |b: &Bson| -> Result<Option<i64>> {
                match b {
                    Bson::String(s) if s == "unbounded" => Ok(None),
                    Bson::String(s) if s == "current" => Ok(Some(0)),
                    Bson::String(s) => bad(format!(
                        "{op} `window` bound must be \"unbounded\", \"current\" or a whole \
                         number, found {s:?}"
                    )),
                    other => {
                        small_integer(other, &format!("{op} `window` documents bound")).map(Some)
                    }
                }
            };
            let (lo, hi) = (one(lo)?, one(hi)?);
            if let (Some(l), Some(h)) = (lo, hi)
                && l > h
            {
                return bad(format!(
                    "{op} `window` lower bound {l} must not be above the upper bound {h}"
                ));
            }
            // A position needs an order to be a position in: only the whole partition does
            // not. A `sortBy` that is there but empty is accepted, as the reference accepts
            // it: it is no sort, and the positions are those of arrival.
            if !sort_given && (lo.is_some() || hi.is_some()) {
                return bad(format!("{op} with a documents window requires a `sortBy`"));
            }
            Ok(Window::Documents(lo, hi))
        }
        (None, Some(range)) => {
            let unit = match w.get("unit") {
                None => None,
                Some(Bson::String(u)) if crate::expr::is_date_unit(u) => Some(u.clone()),
                Some(other) => {
                    return bad(format!(
                        "{op} `window` `unit` must be one of year, quarter, month, week, day, \
                         hour, minute, second, millisecond, found {}",
                        match other {
                            Bson::String(u) => format!("{u:?}"),
                            other => type_name(other).to_string(),
                        }
                    ));
                }
            };
            if sort.len() != 1 {
                return bad(format!(
                    "{op} with a range window requires a `sortBy` of exactly one field"
                ));
            }
            if sort[0].descending {
                return bad(format!(
                    "{op} with a range window requires an ascending `sortBy`; the reference \
                     refuses a range window over a descending one"
                ));
            }
            let [lo, hi] = bound_pair(op, "range", range)?;
            let one = |b: &Bson| -> Result<RangeBound> {
                match b {
                    Bson::String(s) if s == "unbounded" => Ok(RangeBound::Unbounded),
                    Bson::String(s) if s == "current" => Ok(RangeBound::Current),
                    Bson::String(s) => bad(format!(
                        "{op} `window` bound must be \"unbounded\", \"current\" or a number, \
                         found {s:?}"
                    )),
                    other => match accumulators::numeric(other) {
                        // An infinite bound is no bound.
                        Some(x) if x.is_infinite() => Ok(RangeBound::Unbounded),
                        Some(x) if x.is_finite() => {
                            if unit.is_some() {
                                small_integer(other, &format!("{op} `window` range bound"))?;
                            }
                            Ok(RangeBound::Offset(x))
                        }
                        _ => bad(format!(
                            "{op} `window` range bound must be \"unbounded\", \"current\" or a \
                             number, found {}",
                            type_name(other)
                        )),
                    },
                }
            };
            let (lo, hi) = (one(lo)?, one(hi)?);
            let value = |b: RangeBound, unbounded: f64| match b {
                RangeBound::Unbounded => unbounded,
                RangeBound::Current => 0.0,
                RangeBound::Offset(x) => x,
            };
            let (l, h) = (value(lo, f64::NEG_INFINITY), value(hi, f64::INFINITY));
            if l > h {
                return bad(format!(
                    "{op} `window` lower bound {l} must not be above the upper bound {h}"
                ));
            }
            Ok(Window::Range { lo, hi, unit })
        }
    }
}

fn bound_pair<'a>(op: &str, kind: &str, value: &'a Bson) -> Result<[&'a Bson; 2]> {
    match value {
        Bson::Array(items) if items.len() == 2 => Ok([&items[0], &items[1]]),
        _ => bad(format!("{op} window `{kind}` must be an array of two bounds, [lower, upper]")),
    }
}

// ---------------------------------------------------------------------------
// The byte budget
// ---------------------------------------------------------------------------

/// What a stage names itself in a refusal for its buffer.
pub(crate) fn buffer_name(stage: &str) -> &'static str {
    match stage {
        "$fill" => "the documents $fill buffers",
        "$densify" => "the documents $densify buffers and generates",
        _ => "the documents $setWindowFields buffers",
    }
}

/// What a field adds to a document: the estimate of the memory it holds parsed
/// ([`crate::budget::held_element`]).
pub(crate) fn element_bytes(name: &str, value: &Bson) -> usize {
    crate::budget::held_element(name, value)
}

// ---------------------------------------------------------------------------
// Running
// ---------------------------------------------------------------------------

/// How many values a [`Blocks`] has in one block.
const BLOCK: usize = 1024;

/// A list as long as the input at the most, in blocks: it grows without a move, and a block that
/// was read to its end is given back while the rest is still read. Each is charged before it is
/// made.
struct Blocks<T> {
    blocks: VecDeque<VecDeque<T>>,
    /// The values the last block has room for, and those that may come after it.
    room: usize,
    left: usize,
    held: Lease,
}

impl<T> Blocks<T> {
    /// An empty list for `n` values at the most, charged beside `account`.
    fn new(n: usize, account: &Lease) -> Self {
        let held = account.beside(account.what());
        Blocks { blocks: VecDeque::new(), room: 0, left: n, held }
    }

    fn push(&mut self, value: T) -> Result<()> {
        if self.room == 0 {
            self.room = self.left.clamp(1, BLOCK);
            self.left = self.left.saturating_sub(self.room);
            self.held.charge(held_slots::<T>(self.room))?;
            self.blocks.push_back(VecDeque::with_capacity(self.room));
        }
        if let Some(block) = self.blocks.back_mut() {
            block.push_back(value);
            self.room -= 1;
        }
        Ok(())
    }

    fn last(&self) -> Option<&T> {
        self.blocks.back()?.back()
    }

    /// Take the first value out.
    fn pop(&mut self) -> Option<T> {
        let block = self.blocks.front_mut()?;
        let value = block.pop_front();
        if block.is_empty() {
            let made = held_slots::<T>(block.capacity());
            self.blocks.pop_front();
            self.held.release(made);
        }
        value
    }
}

/// Of a list nothing was taken from.
impl<T> std::ops::Index<usize> for Blocks<T> {
    type Output = T;

    fn index(&self, i: usize) -> &T {
        &self.blocks[i / BLOCK][i % BLOCK]
    }
}

impl<T> std::ops::IndexMut<usize> for Blocks<T> {
    fn index_mut(&mut self, i: usize) -> &mut T {
        &mut self.blocks[i / BLOCK][i % BLOCK]
    }
}

/// The values an output has computed, one for each document until the partition is written;
/// `None` leaves the field out. A place is as large as the largest value, whatever is in it.
type Column = Blocks<Option<Bson>>;

/// The values one output takes, a document each.
enum Cells {
    /// The same for each document, and for how many more.
    Same(Option<Bson>, usize),
    Per(Column),
}

impl Cells {
    /// The value of the next document. It is taken out of here, so there is no second copy of it
    /// beside the one in the document.
    fn take_next(&mut self) -> Option<Bson> {
        match self {
            Cells::Same(value, left) => {
                *left = left.saturating_sub(1);
                if *left == 0 { value.take() } else { value.clone() }
            }
            Cells::Per(column) => column.pop().flatten(),
        }
    }
}

/// Where an output puts what it computes, and what it is charged to (ADR-314).
struct Sink<'a> {
    /// The documents of the stage, which the values go into and stay in.
    lease: &'a mut Lease,
    /// The columns the values wait in until they are written, and the lists beside them.
    columns: &'a Lease,
    name: &'a str,
}

/// What the lists an output reads its partition into take for each document: the ends of its
/// window and its place on the axis, the numbers of its input and how many before it are none, the
/// areas between two of them, or for a line its value and the nearest on either side.
fn list_bytes(func: &Func) -> usize {
    use std::mem::size_of;
    let (ends, axis) = (size_of::<(usize, usize)>(), size_of::<f64>());
    match func {
        Func::Acc { .. } | Func::Covariance { .. } => ends + axis,
        Func::Derivative { .. } | Func::Integral { .. } => {
            ends + 2 * axis + 2 * size_of::<f64>() + size_of::<usize>()
        }
        Func::LinearFill(_) => 2 * axis + size_of::<Bson>() + 2 * size_of::<Option<usize>>(),
        Func::Rank
        | Func::DenseRank
        | Func::DocumentNumber
        | Func::Shift { .. }
        | Func::ExpMovingAvg { .. }
        | Func::Locf(_) => 0,
    }
}

impl Sink<'_> {
    fn charge(&mut self, value: &Option<Bson>) -> Result<()> {
        match value {
            Some(v) => self.lease.charge(element_bytes(self.name, v)),
            None => Ok(()),
        }
    }
}

struct Run<'a, 'v> {
    vars: &'a [Binding<'v>],
    /// The most bytes a document the stage completes may take.
    max_document_bytes: usize,
}

/// The partition key of a document: its encoded bytes, and the value it stands for.
pub(crate) fn partition_key(
    partition: &Partition,
    doc: &Document,
    vars: &[Binding<'_>],
) -> Result<(Vec<u8>, Rep)> {
    Ok(match partition {
        Partition::Whole => (Vec::new(), Rep::One(Bson::Null)),
        Partition::Expr(e) => {
            let value = eval(e, doc, vars)?;
            if matches!(value, Bson::Array(_)) {
                return bad("an expression used to partition cannot evaluate to an array");
            }
            (group_key(&value), Rep::One(value))
        }
        Partition::Fields(fields) => {
            let held = fields_of(doc, fields);
            let values = fields.iter().map(|f| held_value(&held, f)).collect();
            (group_key(&Bson::Document(held)), Rep::Fields(values))
        }
    })
}

fn held_value(held: &Document, field: &str) -> Option<Bson> {
    path::resolve(held, field).into_iter().next().cloned()
}

/// What a partition stands for, for ordering partitions.
pub(crate) enum Rep {
    One(Bson),
    /// The value of each partition field, `None` where the document has none.
    Fields(Vec<Option<Bson>>),
}

/// Partitions order by their values in the canonical order. A field a document does not
/// have sorts as a null: after a null that is there when `missing_first` is false
/// (`$densify`), before it when it is true (`$fill`), as the reference orders each.
pub(crate) fn compare_fields(
    a: &[Option<Bson>],
    b: &[Option<Bson>],
    missing_first: bool,
) -> Ordering {
    let (before, after) = if missing_first {
        (Ordering::Less, Ordering::Greater)
    } else {
        (Ordering::Greater, Ordering::Less)
    };
    for (x, y) in a.iter().zip(b) {
        let o = match (x, y) {
            (Some(x), Some(y)) => canonical_cmp(x, y),
            (None, None) => Ordering::Equal,
            (None, Some(y)) => canonical_cmp(&Bson::Null, y).then(before),
            (Some(x), None) => canonical_cmp(x, &Bson::Null).then(after),
        };
        if o.is_ne() {
            return o;
        }
    }
    Ordering::Equal
}

impl Rep {
    /// The estimate of what the value holds beside its place in a list.
    fn held(&self) -> usize {
        match self {
            Rep::One(value) => crate::budget::held_element("", value),
            Rep::Fields(values) => crate::budget::held_options(values),
        }
    }

    fn compare(&self, other: &Rep) -> Ordering {
        match (self, other) {
            (Rep::One(a), Rep::One(b)) => canonical_cmp(a, b),
            (Rep::Fields(a), Rep::Fields(b)) => compare_fields(a, b, true),
            _ => Ordering::Equal,
        }
    }
}

/// The partition fields a document has, as a document of them (nested for a dotted name).
pub(crate) fn fields_of(doc: &Document, fields: &[String]) -> Document {
    let mut out = Document::new();
    for field in fields {
        if let Some(v) = path::resolve(doc, field).into_iter().next() {
            // A dotted name addresses a place, so it is set as one; the encoded key of
            // `{a: {b: 1}}` is the same whichever document it came from.
            let _ = path::set(&mut out, field, v.clone());
        }
    }
    out
}

/// Run a parsed `$setWindowFields`.
pub fn apply(
    spec: &WindowSpec,
    input: Vec<Document>,
    limits: &Limits,
    vars: &[Binding<'_>],
) -> Result<Vec<Document>> {
    let mut lease = limits.buffer.lease(buffer_name(spec.stage));
    apply_in(spec, input, limits.max_document_bytes, vars, &mut lease)
}

/// [`apply`], charging to a lease the caller keeps: `$fill` goes on to write its `value`
/// fields into the documents this returns, and they stay charged until it is done.
///
/// A document the stage adds fields to is held to `max_document_bytes` as a whole, as it is
/// completed (`the document the stage builds`, as `$addFields` refuses it).
pub(crate) fn apply_in(
    spec: &WindowSpec,
    input: Vec<Document>,
    max_document_bytes: usize,
    vars: &[Binding<'_>],
    lease: &mut Lease,
) -> Result<Vec<Document>> {
    // The documents stay in the one list they came in: put in order in it, partition by
    // partition, and their fields added where they are.
    let mut docs = input;
    let mut table = lease.beside(buffer_name(spec.stage));
    let ends = partitions(&spec.partition, &mut docs, vars, lease, &mut table)?;
    let run = Run { vars, max_document_bytes };
    let mut start = 0;
    for end in ends {
        deadline::tick()?;
        run_partition(spec, &mut docs[start..end], &run, lease)?;
        start = end;
    }
    Ok(docs)
}

/// Charge the documents to `lease` and put them in the order of their partitions, which ascend by
/// their values (stably: equal partitions cannot be two). Where each partition ends; the list of
/// that is charged to `table`.
fn partitions(
    partition: &Partition,
    docs: &mut [Document],
    vars: &[Binding<'_>],
    lease: &mut Lease,
    table: &mut Lease,
) -> Result<Vec<usize>> {
    let n = docs.len();
    if matches!(partition, Partition::Whole) {
        for doc in docs {
            deadline::tick()?;
            lease.charge_doc(doc)?;
        }
        return Ok(if n == 0 { Vec::new() } else { vec![n] });
    }
    // The number of the partition of each document, given as they come, and of each partition
    // what it stands for and how many documents it has.
    let mut filing = table.beside(table.what());
    filing.charge(held_slots::<usize>(n))?;
    let mut of: Vec<usize> = Vec::with_capacity(n);
    let mut found: Blocks<(Rep, usize)> = Blocks::new(n, table);
    let mut number_of: std::collections::HashMap<Vec<u8>, usize> = std::collections::HashMap::new();
    let mut numbers = table.beside(table.what());
    let mut count = 0;
    for doc in docs.iter() {
        deadline::tick()?;
        lease.charge_doc(doc)?;
        let (key, rep) = partition_key(partition, doc, vars)?;
        let number = match number_of.get(&key) {
            Some(&number) => number,
            None => {
                filing.charge(rep.held())?;
                found.push((rep, 0))?;
                let entry = held_entry::<(Vec<u8>, usize)>();
                numbers.charge(entry.saturating_add(held_slots::<u8>(key.len())))?;
                number_of.insert(key, count);
                count += 1;
                count - 1
            }
        };
        found[number].1 += 1;
        of.push(number);
    }
    drop(number_of);
    drop(numbers);
    // The numbers in the order of the partitions; twice, for the sort.
    filing.charge(held_slots::<usize>(count).saturating_mul(2))?;
    table.charge(held_slots::<usize>(count))?;
    let order: Vec<usize> = (0..count).collect();
    let order = shape::sort_by_until_deadline(order, |&a, &b| found[a].0.compare(&found[b].0))?;
    let mut ends = Vec::with_capacity(order.len());
    let mut end = 0;
    for number in order {
        // From here on where the next document of the partition goes.
        let len = std::mem::replace(&mut found[number].1, end);
        end += len;
        ends.push(end);
    }
    for of in &mut of {
        let next = &mut found[*of].1;
        *of = *next;
        *next += 1;
    }
    arrange(docs, of)?;
    Ok(ends)
}

/// Put each of `docs` where `to` says it goes, each place once.
fn arrange(docs: &mut [Document], mut to: Vec<usize>) -> Result<()> {
    for i in 0..docs.len() {
        deadline::tick()?;
        while to[i] != i {
            let place = to[i];
            docs.swap(i, place);
            to.swap(i, place);
        }
    }
    Ok(())
}

/// The value at `path` as the document holds it: `None` when it is missing.
fn raw(doc: &Document, path: &str) -> Option<Bson> {
    path::resolve(doc, path).into_iter().next().cloned()
}

/// Put the documents of one partition in the order of `sortBy`, and the outputs into them.
fn run_partition(
    spec: &WindowSpec,
    docs: &mut [Document],
    run: &Run<'_, '_>,
    lease: &mut Lease,
) -> Result<()> {
    let n = docs.len();
    let columns = lease.beside(buffer_name(spec.stage));
    if !spec.sort.is_empty() && n > 1 {
        // Sorted once, on the values taken once, which are charged while they are held, each
        // with the place its document has now. The sort has two such lists at a time.
        let mut held = columns.beside(columns.what());
        let list = held_slots::<(Vec<Bson>, usize)>(n);
        held.charge(list.saturating_mul(2))?;
        let mut keyed: Vec<(Vec<Bson>, usize)> = Vec::with_capacity(n);
        for (at, doc) in docs.iter().enumerate() {
            deadline::tick()?;
            let keys = shape::sort_keys(&spec.sort, doc)?;
            held.charge(keys.iter().map(crate::budget::held_bytes_bson).sum())?;
            keyed.push((keys, at));
        }
        let keyed = shape::sort_by_until_deadline(keyed, |a, b| {
            shape::compare_keys(&spec.sort, &a.0, &b.0)
        })?;
        let mut to = vec![0; n];
        for (place, (_, at)) in keyed.into_iter().enumerate() {
            to[at] = place;
        }
        arrange(docs, to)?;
    }

    let mut results: Vec<Cells> = Vec::with_capacity(spec.outputs.len());
    for output in &spec.outputs {
        let mut sink = Sink { lease, columns: &columns, name: &output.name };
        results.push(compute(&output.func, docs, &spec.sort, run, &mut sink)?);
    }
    for doc in docs.iter_mut() {
        deadline::tick()?;
        let mut added = false;
        for (output, cells) in spec.outputs.iter().zip(&mut results) {
            if let Some(v) = cells.take_next() {
                // The values were charged as they were computed; what the document's table
                // grows by to hold the field is charged as it is written.
                if path::resolve(doc, &output.name).is_empty() {
                    lease.charge(crate::budget::held_frame_growth(doc.len(), 1))?;
                }
                crate::aggregate::set_path(doc, &output.name, v)?;
                added = true;
            }
        }
        // Each value is held to 16 MiB on its own; the document they make together is not.
        if added {
            crate::aggregate::check_built_document(doc, run.max_document_bytes)?;
        }
    }
    Ok(())
}

/// A double as the reference reads it into a `Decimal128`: rounded to 15 significant digits
/// (`0.5` is `0.500000000000000`). An infinity and a NaN stay what they are.
fn ema_decimal(x: f64) -> Raw {
    if !x.is_finite() {
        return arith::from_binary64(x.to_bits()).0;
    }
    match kimmy_core::decimal::parse(&format!("{x:.14e}")) {
        Ok(d) => decode_raw(&d),
        Err(_) => arith::from_binary64(x.to_bits()).0,
    }
}

/// The number `$expMovingAvg` takes from a value, or `None` for anything that is not a
/// number: an integer exactly, a double to 15 digits, a `Decimal128` read as the double of
/// its value (the deviation of every window operator over decimals).
fn ema_term(value: &Bson) -> Option<Raw> {
    match value {
        Bson::Int32(n) => Some(arith::from_i64(i64::from(*n))),
        Bson::Int64(n) => Some(arith::from_i64(*n)),
        other => accumulators::numeric(other).map(ema_decimal),
    }
}

fn per(out: Column) -> Result<Cells> {
    Ok(Cells::Per(out))
}

fn compute(
    func: &Func,
    docs: &[Document],
    sort: &[SortKey],
    run: &Run<'_, '_>,
    sink: &mut Sink<'_>,
) -> Result<Cells> {
    let n = docs.len();
    // The lists it reads the partition into, which are gone when it has its values.
    let mut lists = sink.columns.beside(sink.columns.what());
    lists.charge(list_bytes(func).saturating_mul(n))?;
    match func {
        Func::Acc { acc, window } => {
            let ends = endpoints(acc_name(acc), window, docs, sort)?;
            accumulator(acc, docs, &ends, run, sink, window.starts_unbounded())
        }
        Func::Covariance { exprs, sample, window } => {
            let op = if *sample { "$covarianceSamp" } else { "$covariancePop" };
            let ends = endpoints(op, window, docs, sort)?;
            let mut slider = CovSlider::new(exprs, *sample, run.vars);
            slide(&mut slider, docs, &ends, sink)
        }
        Func::Rank | Func::DenseRank | Func::DocumentNumber => {
            let path = &sort[0].path;
            let (mut rank, mut dense) = (0i64, 0i64);
            let mut previous: Option<Option<Bson>> = None;
            let mut out = Column::new(n, sink.columns);
            for (i, doc) in docs.iter().enumerate() {
                deadline::tick()?;
                // Documents tie when the value is the same; a missing one is not a null one.
                let value = raw(doc, path);
                let tie = match (&previous, &value) {
                    (Some(None), None) => true,
                    (Some(Some(a)), Some(b)) => canonical_cmp(a, b).is_eq(),
                    _ => false,
                };
                if !tie {
                    rank = i as i64 + 1;
                    dense += 1;
                }
                previous = Some(value);
                let v = Some(Bson::Int32(clamp32(match func {
                    Func::Rank => rank,
                    Func::DenseRank => dense,
                    _ => i as i64 + 1,
                })));
                sink.charge(&v)?;
                out.push(v)?;
            }
            per(out)
        }
        Func::Shift { output, by, default } => {
            let default = match default {
                Some(e) => Some(eval(e, &docs[0], run.vars)?),
                None => Some(Bson::Null),
            };
            let mut out = Column::new(n, sink.columns);
            for i in 0..n {
                deadline::tick()?;
                let at = i as i128 + i128::from(*by);
                let v = if at >= 0 && (at as usize) < n {
                    // A shifted document that has no value leaves the field out.
                    eval_present(output, &docs[at as usize], run.vars)?
                } else {
                    default.clone()
                };
                sink.charge(&v)?;
                out.push(v)?;
            }
            per(out)
        }
        Func::Derivative { input, unit, window } => {
            let ends = endpoints("$derivative", window, docs, sort)?;
            let x = Axis::of("$derivative", docs, &sort[0].path, unit.as_deref())?;
            let y = numeric_inputs(input, docs, run.vars)?;
            let mut out = Column::new(n, sink.columns);
            for &(s, e) in &ends {
                deadline::tick()?;
                let v = if e - s < 2 {
                    Bson::Null
                } else {
                    y.check("$derivative", s, e)?;
                    let dx = x.delta(s, e - 1);
                    if dx == 0.0 {
                        Bson::Null
                    } else {
                        Bson::Double((y.values[e - 1] - y.values[s]) / dx)
                    }
                };
                let v = Some(v);
                sink.charge(&v)?;
                out.push(v)?;
            }
            per(out)
        }
        Func::Integral { input, unit, window } => {
            let ends = endpoints("$integral", window, docs, sort)?;
            let x = Axis::of("$integral", docs, &sort[0].path, unit.as_deref())?;
            let y = numeric_inputs(input, docs, run.vars)?;
            integral(&ends, &x, &y, sink)
        }
        Func::ExpMovingAvg { input, alpha } => {
            // The average is kept in decimal, to 34 digits, as the reference keeps it, and
            // each update is `x * alpha + (1 - alpha) * prev`; it is answered as the nearest
            // double.
            let one_minus = arith::sub(&arith::from_i64(1), alpha);
            let mut ema: Option<Raw> = None;
            let mut out = Column::new(n, sink.columns);
            for doc in docs {
                deadline::tick()?;
                // A value that is not a number leaves the average where it is.
                let value = eval(input, doc, run.vars)?;
                if let Some(x) = ema_term(&value) {
                    ema = Some(match &ema {
                        None => x,
                        Some(prev) => {
                            arith::add(&arith::mul(&x, alpha), &arith::mul(&one_minus, prev))
                        }
                    });
                }
                let v =
                    Some(ema.as_ref().map_or(Bson::Null, |e| {
                        Bson::Double(f64::from_bits(arith::to_binary64(e)))
                    }));
                sink.charge(&v)?;
                out.push(v)?;
            }
            per(out)
        }
        Func::Locf(expr) => {
            let mut last = Bson::Null;
            let mut out = Column::new(n, sink.columns);
            for doc in docs {
                deadline::tick()?;
                let v = eval(expr, doc, run.vars)?;
                if !matches!(v, Bson::Null) {
                    last = v;
                }
                let v = Some(last.clone());
                sink.charge(&v)?;
                out.push(v)?;
            }
            per(out)
        }
        Func::LinearFill(expr) => linear_fill(expr, docs, sort, run, sink),
    }
}

/// A rank as an `Int32`, which the reference answers; a long past it.
fn clamp32(n: i64) -> i32 {
    i32::try_from(n).unwrap_or(i32::MAX)
}

fn acc_name(acc: &Accumulator) -> &'static str {
    match acc {
        Accumulator::Sum(_) => "$sum",
        Accumulator::Avg(_) => "$avg",
        Accumulator::Min(_) => "$min",
        Accumulator::Max(_) => "$max",
        Accumulator::First(_) => "$first",
        Accumulator::Last(_) => "$last",
        Accumulator::Push(_) => "$push",
        Accumulator::AddToSet(_) => "$addToSet",
        Accumulator::MergeObjects(_) => "$mergeObjects",
        Accumulator::Ext(_) => "a window accumulator",
    }
}

// ---------------------------------------------------------------------------
// The sort axis, and the endpoints of a window
// ---------------------------------------------------------------------------

/// The sort values of a partition as numbers on one axis.
enum Axis {
    /// Numbers.
    Num(Vec<f64>),
    /// Dates, in milliseconds, and the milliseconds one unit of the axis is.
    Date(Vec<i64>, f64),
}

impl Axis {
    /// The one sort field of `docs` read as an axis: a number or a date in every document,
    /// and not an array. A date takes `unit` (milliseconds when there is none).
    fn of(op: &str, docs: &[Document], path: &str, unit: Option<&str>) -> Result<Axis> {
        // One of the two is filled, and that one is made to its length.
        let mut nums: Vec<f64> = Vec::new();
        let mut dates: Vec<i64> = Vec::new();
        for doc in docs {
            deadline::tick()?;
            let found = raw(doc, path);
            match &found {
                Some(Bson::DateTime(_)) if !nums.is_empty() => {
                    return bad(format!(
                        "{op} needs the sortBy field to be all numbers or all dates, found both"
                    ));
                }
                Some(Bson::DateTime(d)) => {
                    if dates.is_empty() {
                        dates.reserve_exact(docs.len());
                    }
                    dates.push(d.timestamp_millis());
                }
                other if dates.is_empty() => match other.as_ref().and_then(accumulators::numeric) {
                    Some(x) if !x.is_nan() => {
                        if nums.is_empty() {
                            nums.reserve_exact(docs.len());
                        }
                        nums.push(x);
                    }
                    _ => {
                        return bad(format!(
                            "{op} needs the sortBy field to be a number or a date in every \
                             document, found {}",
                            match other {
                                None | Some(Bson::Null) => "null or a missing value",
                                Some(other) => type_name(other),
                            }
                        ));
                    }
                },
                _ => {
                    return bad(format!(
                        "{op} needs the sortBy field to be all numbers or all dates, found both"
                    ));
                }
            }
        }
        if dates.is_empty() {
            if unit.is_some() {
                return bad(format!(
                    "{op} `unit` is for a date sortBy field, and this one is numeric"
                ));
            }
            Ok(Axis::Num(nums))
        } else {
            let per = unit.and_then(unit_millis).unwrap_or(1) as f64;
            Ok(Axis::Date(dates, per))
        }
    }

    /// How far `b` is from `a` along the axis: dates are subtracted in milliseconds first,
    /// then scaled to the unit.
    fn delta(&self, a: usize, b: usize) -> f64 {
        match self {
            Axis::Num(v) => v[b] - v[a],
            // In 128 bits: two dates a span over 2^63 ms apart do not wrap.
            Axis::Date(v, per) => (i128::from(v[b]) - i128::from(v[a])) as f64 / per,
        }
    }

    /// How far `b` is from `a` in the units of the values themselves: milliseconds for a date.
    fn raw_delta(&self, a: usize, b: usize) -> f64 {
        match self {
            Axis::Num(v) => v[b] - v[a],
            Axis::Date(v, _) => (i128::from(v[b]) - i128::from(v[a])) as f64,
        }
    }

    /// What one unit of the axis is in the values themselves: 1 for a number.
    fn per(&self) -> f64 {
        match self {
            Axis::Num(_) => 1.0,
            Axis::Date(_, per) => *per,
        }
    }

    fn is_date(&self) -> bool {
        matches!(self, Axis::Date(..))
    }
}

/// For each position, the half-open run `[start, end)` of the partition its window covers.
/// Both ends never decrease as the position moves on.
fn endpoints(
    op: &str,
    window: &Window,
    docs: &[Document],
    sort: &[SortKey],
) -> Result<Vec<(usize, usize)>> {
    let n = docs.len();
    match window {
        Window::Whole => Ok(vec![(0, n); n]),
        Window::Documents(lo, hi) => {
            let mut out = Vec::with_capacity(n);
            for i in 0..n {
                deadline::tick()?;
                let clamp = |v: i128| v.clamp(0, n as i128) as usize;
                let s = lo.map_or(0, |l| clamp(i as i128 + i128::from(l)));
                let e = hi.map_or(n, |h| clamp(i as i128 + i128::from(h) + 1));
                out.push((s, e.max(s)));
            }
            Ok(out)
        }
        Window::Range { lo, hi, unit } => {
            let axis = range_axis(op, docs, &sort[0].path, unit.as_deref())?;
            let mut out = Vec::with_capacity(n);
            match &axis {
                Axis::Num(v) => {
                    for i in 0..n {
                        deadline::tick()?;
                        let s = match lo {
                            RangeBound::Unbounded => 0,
                            RangeBound::Current => i,
                            RangeBound::Offset(l) => {
                                let t = v[i] + l;
                                v.partition_point(|&x| x < t)
                            }
                        };
                        let e = match hi {
                            RangeBound::Unbounded => n,
                            RangeBound::Current => i + 1,
                            RangeBound::Offset(h) => {
                                let t = v[i] + h;
                                v.partition_point(|&x| x <= t)
                            }
                        };
                        out.push((s, e.max(s)));
                    }
                }
                Axis::Date(v, _) => {
                    let Some(unit) = unit else {
                        return bad(format!(
                            "{op}: a range window over a date sortBy field needs a `unit`"
                        ));
                    };
                    for i in 0..n {
                        deadline::tick()?;
                        let s = match lo {
                            RangeBound::Unbounded => 0,
                            RangeBound::Current => i,
                            RangeBound::Offset(l) => {
                                let t = shift_date(v[i], *l, unit, op)?;
                                v.partition_point(|&x| x < t)
                            }
                        };
                        let e = match hi {
                            RangeBound::Unbounded => n,
                            RangeBound::Current => i + 1,
                            RangeBound::Offset(h) => {
                                let t = shift_date(v[i], *h, unit, op)?;
                                v.partition_point(|&x| x <= t)
                            }
                        };
                        out.push((s, e.max(s)));
                    }
                }
            }
            Ok(out)
        }
    }
}

/// The axis of a range window: numbers, or dates with the `unit`.
fn range_axis(op: &str, docs: &[Document], path: &str, unit: Option<&str>) -> Result<Axis> {
    // A date sort field takes a `unit` here; the check below tells which it is.
    match Axis::of(op, docs, path, None) {
        Ok(axis) => {
            if unit.is_some() && !axis.is_date() {
                return bad(format!(
                    "{op}: a range window `unit` is for a date sortBy field, and this one is \
                     numeric"
                ));
            }
            Ok(axis)
        }
        Err(e) => Err(e),
    }
}

/// `from` moved by `offset` units: a calendar step for a month, quarter or year, a length of
/// time for the rest.
fn shift_date(from: i64, offset: f64, unit: &str, op: &str) -> Result<i64> {
    match unit_millis(unit) {
        Some(len) => add_to_date(from, "millisecond", (offset * len as f64).round() as i64, op),
        None => add_to_date(from, unit, offset as i64, op),
    }
}

// ---------------------------------------------------------------------------
// Accumulators over windows
// ---------------------------------------------------------------------------

fn accumulator(
    acc: &Accumulator,
    docs: &[Document],
    ends: &[(usize, usize)],
    run: &Run<'_, '_>,
    sink: &mut Sink<'_>,
    from_start: bool,
) -> Result<Cells> {
    let vars = run.vars;
    let edge = |expr: &Expr, at: Option<usize>| -> Result<Option<Bson>> {
        match at {
            // A value that is missing leaves the field out; no document gives `null`.
            Some(i) => eval_present(expr, &docs[i], vars),
            None => Ok(Some(Bson::Null)),
        }
    };
    match acc {
        Accumulator::First(expr) | Accumulator::Last(expr) => {
            let first = matches!(acc, Accumulator::First(_));
            let mut out = Column::new(docs.len(), sink.columns);
            for &(s, e) in ends {
                deadline::tick()?;
                let at = (s < e).then(|| if first { s } else { e - 1 });
                let v = edge(expr, at)?;
                sink.charge(&v)?;
                out.push(v)?;
            }
            return per(out);
        }
        Accumulator::Ext(spec) if spec.kind == Kind::Count => {
            let mut out = Column::new(docs.len(), sink.columns);
            for &(s, e) in ends {
                deadline::tick()?;
                let count = e - s;
                let v = Some(match i32::try_from(count) {
                    Ok(c) => Bson::Int32(c),
                    Err(_) => Bson::Int64(count as i64),
                });
                sink.charge(&v)?;
                out.push(v)?;
            }
            return per(out);
        }
        _ => {}
    }
    let mut slider = make_slider(acc, docs, vars, from_start)?;
    slide(slider.as_mut(), docs, ends, sink)
}

/// The slider for an accumulator that is not a closed form of the ends.
fn make_slider<'a, 'v>(
    acc: &'a Accumulator,
    docs: &[Document],
    vars: &'a [Binding<'v>],
    from_start: bool,
) -> Result<Box<dyn Slider + 'a>> {
    Ok(match acc {
        Accumulator::Sum(e) => Box::new(SumSlider::new(e, false, vars)),
        Accumulator::Avg(e) => Box::new(SumSlider::new(e, true, vars)),
        Accumulator::Min(e) => Box::new(ExtremeSlider::new(e, false, vars)),
        Accumulator::Max(e) => Box::new(ExtremeSlider::new(e, true, vars)),
        Accumulator::Push(e) => Box::new(QueueSlider::new(e, Queue::Push, usize::MAX, vars)),
        Accumulator::AddToSet(e) => Box::new(SetSlider::new(e, vars)),
        Accumulator::Ext(spec) => match spec.kind {
            Kind::StdDevPop => Box::new(StdDevSlider::new(&spec.value, false, vars, from_start)),
            Kind::StdDevSamp => Box::new(StdDevSlider::new(&spec.value, true, vars, from_start)),
            Kind::Top | Kind::Bottom | Kind::TopN | Kind::BottomN => {
                Box::new(RankedSlider::new(spec, docs, vars)?)
            }
            Kind::MaxN | Kind::MinN => Box::new(BestSlider::new(spec, docs, vars)?),
            Kind::FirstN | Kind::LastN => {
                let n = spec.resolve(&crate::expr::Scope::with_bindings(&docs[0], vars))?;
                let kind = if spec.kind == Kind::FirstN { Queue::First } else { Queue::Last };
                Box::new(QueueSlider::new(&spec.value, kind, n, vars))
            }
            Kind::Count => {
                return bad("$count is answered from the ends of the window and has no state");
            }
        },
        Accumulator::First(_) | Accumulator::Last(_) | Accumulator::MergeObjects(_) => {
            return bad(format!("{} is not a window operator", acc_name(acc)));
        }
    })
}

/// What the values an accumulator keeps for its window are named in a refusal.
const WINDOW_STATE: &str = "the values a window of $setWindowFields holds";

/// Drive a slider over the windows of a partition.
fn slide(
    slider: &mut dyn Slider,
    docs: &[Document],
    ends: &[(usize, usize)],
    sink: &mut Sink<'_>,
) -> Result<Cells> {
    let n = docs.len();
    let mut kept = Kept::on(sink.lease.beside(WINDOW_STATE));
    if ends.iter().all(|&e| e == (0, n)) {
        // The same answer for every document: computed once, charged for every copy.
        for i in 0..n {
            deadline::tick()?;
            slider.add(i, docs, &mut kept)?;
        }
        let v = Some(slider.value(docs, 0, n)?);
        if let Some(b) = &v {
            sink.lease.charge(element_bytes(sink.name, b).saturating_mul(n))?;
        }
        return Ok(Cells::Same(v, n));
    }
    let mut out = Column::new(n, sink.columns);
    let mut at = (0usize, 0usize);
    let mut previous = None;
    for &(s, e) in ends {
        deadline::tick()?;
        if previous == Some((s, e))
            && let Some(Some(v)) = out.last()
        {
            // Charged before the copy is made.
            sink.lease.charge(element_bytes(sink.name, v))?;
            let v = v.clone();
            out.push(Some(v))?;
            continue;
        }
        if s >= at.1 {
            slider.reset(s);
            kept.clear();
            at = (s, s);
        }
        while at.1 < e {
            deadline::tick()?;
            slider.add(at.1, docs, &mut kept)?;
            at.1 += 1;
        }
        while at.0 < s {
            deadline::tick()?;
            slider.remove(at.0, docs, &mut kept)?;
            at.0 += 1;
        }
        let v = Some(slider.value(docs, s, e)?);
        previous = Some((s, e));
        sink.charge(&v)?;
        out.push(v)?;
    }
    per(out)
}

// ---------------------------------------------------------------------------
// $derivative, $integral, $linearFill
// ---------------------------------------------------------------------------

/// The numeric input of every document, and which are not numeric.
struct Inputs {
    values: Vec<f64>,
    /// `bad_before[i]` is how many of the first `i` are not numeric.
    bad_before: Vec<usize>,
    first_bad: Option<String>,
}

impl Inputs {
    fn check(&self, op: &str, s: usize, e: usize) -> Result<()> {
        if self.bad_before[e] > self.bad_before[s] {
            return bad(format!(
                "{op} needs a numeric input in every document of its window, found {}",
                self.first_bad.as_deref().unwrap_or("a non-numeric value")
            ));
        }
        Ok(())
    }
}

fn numeric_inputs(input: &Expr, docs: &[Document], vars: &[Binding<'_>]) -> Result<Inputs> {
    let mut values = Vec::with_capacity(docs.len());
    let mut bad_before = Vec::with_capacity(docs.len() + 1);
    bad_before.push(0);
    let mut first_bad = None;
    let mut count = 0;
    for doc in docs {
        deadline::tick()?;
        let v = eval(input, doc, vars)?;
        match accumulators::numeric(&v) {
            Some(x) => values.push(x),
            None => {
                count += 1;
                values.push(0.0);
                first_bad.get_or_insert_with(|| match &v {
                    Bson::Null => "null or a missing value".to_string(),
                    other => type_name(other).to_string(),
                });
            }
        }
        bad_before.push(count);
    }
    Ok(Inputs { values, bad_before, first_bad })
}

/// `$integral`: the area of each trapezoid between neighbours, summed exactly over the
/// window so a large area that has left cannot take the small ones with it.
fn integral(ends: &[(usize, usize)], x: &Axis, y: &Inputs, sink: &mut Sink<'_>) -> Result<Cells> {
    let n = y.values.len();
    // Each area in milliseconds times the value for a date, and divided into the unit once at
    // the end, as the reference does: the epoch's milliseconds are never scaled and subtracted.
    let mut areas: Vec<f64> = Vec::with_capacity(n);
    for k in 1..n {
        deadline::tick()?;
        areas.push(x.raw_delta(k - 1, k) * (y.values[k - 1] + y.values[k]) / 2.0);
    }
    let unit_len = x.per();
    let mut sum = DoubleSum::default();
    let (mut a_lo, mut a_hi) = (0usize, 0usize);
    let mut out = Column::new(n, sink.columns);
    for &(s, e) in ends {
        deadline::tick()?;
        let v = if e - s < 2 {
            // The reference answers an integer zero over a number line, a double over dates.
            if x.is_date() { Bson::Double(0.0) } else { Bson::Int32(0) }
        } else {
            y.check("$integral", s, e)?;
            // The areas between the documents of the window.
            let (lo, hi) = (s, e - 1);
            if lo >= a_hi {
                sum.clear();
                a_lo = lo;
                a_hi = lo;
            }
            while a_hi < hi {
                sum.apply(areas[a_hi], true);
                a_hi += 1;
            }
            while a_lo < lo {
                sum.apply(areas[a_lo], false);
                a_lo += 1;
            }
            Bson::Double(sum.value() / unit_len)
        };
        let v = Some(v);
        sink.charge(&v)?;
        out.push(v)?;
    }
    per(out)
}

/// `$linearFill`: a null or missing value is the point on the line between the nearest
/// numbers on either side of it along the one sort field; `Decimal128` endpoints are
/// interpolated in decimal.
fn linear_fill(
    expr: &Expr,
    docs: &[Document],
    sort: &[SortKey],
    run: &Run<'_, '_>,
    sink: &mut Sink<'_>,
) -> Result<Cells> {
    let n = docs.len();
    let x = Axis::of("$linearFill", docs, &sort[0].path, None)?;
    // The value of the sort field at each position, as the decimal the line is drawn in.
    let xs: Vec<f64> = match &x {
        Axis::Num(v) => v.clone(),
        Axis::Date(v, _) => v.iter().map(|&ms| ms as f64).collect(),
    };
    for pair in xs.windows(2) {
        deadline::tick()?;
        if pair[0] == pair[1] {
            return bad("$linearFill: there can be no repeated values in the sort field");
        }
    }
    let mut values = Vec::with_capacity(n);
    for doc in docs {
        deadline::tick()?;
        let v = eval(expr, doc, run.vars)?;
        if !matches!(v, Bson::Null) && accumulators::numeric(&v).is_none() {
            return bad(format!("$linearFill needs numbers, found {}", type_name(&v)));
        }
        values.push(v);
    }
    // The nearest value before each position and after it.
    let mut before: Vec<Option<usize>> = vec![None; n];
    let mut last = None;
    for i in 0..n {
        deadline::tick()?;
        if !matches!(values[i], Bson::Null) {
            last = Some(i);
        }
        before[i] = last;
    }
    let mut after: Vec<Option<usize>> = vec![None; n];
    let mut next = None;
    for i in (0..n).rev() {
        deadline::tick()?;
        if !matches!(values[i], Bson::Null) {
            next = Some(i);
        }
        after[i] = next;
    }
    let sort_decimal = |i: usize, docs: &[Document]| -> Option<Raw> {
        match raw(&docs[i], &sort[0].path)? {
            Bson::DateTime(d) => Some(arith::from_i64(d.timestamp_millis())),
            other => decimal_of(&other),
        }
    };
    let mut out = Column::new(n, sink.columns);
    for i in 0..n {
        deadline::tick()?;
        let v = if !matches!(values[i], Bson::Null) {
            values[i].clone()
        } else if let (Some(a), Some(b)) = (before[i], after[i]) {
            let decimal = matches!(values[a], Bson::Decimal128(_))
                || matches!(values[b], Bson::Decimal128(_));
            if decimal {
                match (
                    decimal_of(&values[a]),
                    decimal_of(&values[b]),
                    sort_decimal(a, docs),
                    sort_decimal(b, docs),
                    sort_decimal(i, docs),
                ) {
                    (Some(y0), Some(y1), Some(x0), Some(x1), Some(xi)) => {
                        // y0 + (y1 - y0) (x - x0) / (x1 - x0): multiply, then divide once.
                        let rise = arith::mul(&arith::sub(&y1, &y0), &arith::sub(&xi, &x0));
                        match arith::div(&rise, &arith::sub(&x1, &x0)) {
                            Ok(q) => Bson::Decimal128(pack_raw(arith::add(&y0, &q))),
                            Err(_) => values[a].clone(),
                        }
                    }
                    _ => Bson::Null,
                }
            } else {
                let num = |j: usize| accumulators::numeric(&values[j]).unwrap_or(f64::NAN);
                let (y0, y1) = (num(a), num(b));
                Bson::Double(y0 + (y1 - y0) * (xs[i] - xs[a]) / (xs[b] - xs[a]))
            }
        } else {
            Bson::Null
        };
        let v = Some(v);
        sink.charge(&v)?;
        out.push(v)?;
    }
    per(out)
}

/// A number as a decimal operand: an integer exactly, a double by its exact binary value.
fn decimal_of(v: &Bson) -> Option<Raw> {
    match v {
        Bson::Int32(n) => Some(arith::from_i64(i64::from(*n))),
        Bson::Int64(n) => Some(arith::from_i64(*n)),
        Bson::Double(d) => Some(arith::from_binary64(d.to_bits()).0),
        Bson::Decimal128(d) => Some(decode_raw(d)),
        _ => None,
    }
}
