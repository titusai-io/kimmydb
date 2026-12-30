//! The effects of an update, as the merge layer takes them (Q7 Step 2, query side).
//!
//! [`apply_with_effects`] runs the update with the engine of [`crate::update`] (so the
//! post-image, every refusal and every message are the ones the `document` policy has), then
//! classifies what each operation did into the per-leaf effects of
//! [`kimmy_core::effects::Effects`]: the operator names the effect, never a diff (`$inc 5` is
//! `Inc(path, 5)`, not `Set(path, old + 5)`). The operator-by-effect table is in the module docs
//! of `kimmy_core::effects`.
//!
//! # How an operation becomes effects
//!
//! * `$inc` on a path that crosses no array: `Inc(path, operand)`, the operand as written (an
//!   `Int32`, `Int64`, `Double` or `Decimal128`), unless the update leaves the value as it was
//!   (`$inc: {n: 0}` over a number of the operand's type): then no effect.
//! * `$rename`: [`Effects::rename`] (`Unset(from)` and `Set(to, value)`), none when the source is
//!   absent.
//! * `$unset`: `Unset(path)` when the field was there.
//! * every other operator (`$set`, `$mul`, `$bit`, `$min`, `$max`, `$currentDate`, `$push`,
//!   `$addToSet`, `$pull`, `$pullAll`, `$pop`): `Set(path, result)` when the result differs from
//!   the stored value by representation ([`Value`] equality), none otherwise.
//! * a path that CROSSES an array (an index, `$`, `$[]`, `$[id]`, nested arrays): ONE
//!   `Set(outermost_array, whole_array)` per array, whatever the number of operations that touch
//!   it. Which paths cross an array is decided from the stored document, not from the spelling
//!   (`x.0` over an absent `x` is a field named `0`).
//!
//! # Order
//!
//! The effects are listed in the order of the post-image the engine builds: an effect whose field
//! is new takes the place its field has there, so `field` and `document` collections show the
//! same field order. A plain `$unset` comes first, in operator order; a `$rename` is its `Unset`
//! and its `Set` together ([`Effects::rename`]), at the place of the DESTINATION in the post-image.
//!
//! # `field` collections only
//!
//! [`apply_with_effects`] and [`plan_upsert`] are for collections under the `field` merge policy.
//! They run the engine first, so every refusal of the `document` path is theirs too, and they can
//! refuse where the `document` path succeeds: a BSON type the merge state cannot hold (the
//! bridge), and the writer's own refusals once the effects are applied. A `document` collection
//! keeps using [`crate::update::apply`] and its siblings.
//!
//! # Pending
//!
//! * Costs to measure with L34-B B2-1 (no change now): the update runs on a clone of the
//!   document, and the effects convert before and after values to merge-state values twice.

use bson::{Bson, Document};
use kimmy_core::effects::{Effects, UpsertEffects};
use kimmy_core::merge_state::bridge::bson_to_value;
use kimmy_core::merge_state::{Path, Value};
use kimmy_core::{Error, Result};
use std::collections::{HashMap, HashSet};

use crate::filter::{self, Filter};
use crate::path;
use crate::update::{OpKind, Operand, Operation, Target, Update, apply_to_at, has_positional};
use crate::update_places::places_of;

/// The plan of one update on an existing document.
#[derive(Debug)]
pub enum Plan {
    /// An operator or pipeline update: the effects (empty when nothing changes) and the document
    /// the update produces (what a `document` collection stores, and what validators, indexes
    /// and size limits look at).
    Effects { effects: Effects, post_image: Document },
    /// A replacement document: not an effect list; it stays the replace path of the storage layer.
    Replace { post_image: Document },
}

/// One classified write, before the order is fixed.
enum Item {
    Set(Path, Value),
    Unset(Path),
    Inc(Path, Value),
    Rename(Path, Path, Value),
}

/// Plan the effects of `update` on `doc`, for a `field` collection ONLY (see the module docs):
/// it can refuse where [`crate::update::apply`] succeeds. `filter` is what matched the document: it resolves a
/// `$` positional segment (as [`crate::update::apply_matched`]); `None` for an update with none.
/// `now_ms` is the one date of `$currentDate`.
pub fn apply_with_effects(
    update: &Update,
    filter: Option<&Filter>,
    doc: &Document,
    now_ms: i64,
) -> Result<Plan> {
    let at = position_of(update, filter, doc)?;
    let mut post_image = update.starts_from(doc);
    apply_to_at(update, &mut post_image, now_ms, Target::Existing, at.as_ref())?;
    Ok(match effects_between(update, filter, doc, &post_image)? {
        Some(effects) => Plan::Effects { effects, post_image },
        None => Plan::Replace { post_image },
    })
}

fn position_of(
    update: &Update,
    filter: Option<&Filter>,
    doc: &Document,
) -> Result<Option<filter::ArrayPosition>> {
    match filter {
        Some(f) if update.uses_matched_position() => filter::position(f, doc),
        _ => Ok(None),
    }
}

/// The effects of `update` on `doc`, of which it has made `next`: [`apply_with_effects`] for a caller
/// that has the document after the update already. `None` for a replacement.
pub fn effects_between(
    update: &Update,
    filter: Option<&Filter>,
    doc: &Document,
    next: &Document,
) -> Result<Option<Effects>> {
    let at = position_of(update, filter, doc)?;
    let operations = match update {
        Update::Replace(_) => return Ok(None),
        Update::Pipeline(_) => return Ok(Some(build(pipeline_items(doc, next)?, next))),
        Update::Operators(ops) => ops,
    };
    let places =
        places_of(operations, doc, at.as_ref(), |op| !matches!(op.kind, OpKind::SetOnInsert(_)))?;
    let mut items = Vec::new();
    let mut hoisted = HashSet::new();
    for (op, places) in operations.iter().zip(&places) {
        places.each(doc, at.as_ref(), &mut |p| {
            classify(op, p, doc, next, &mut hoisted, &mut items)
        })?;
    }
    Ok(Some(build(items, next)))
}

/// The effects of a pipeline update (ADR-265): one `Set` per top-level field the stages changed
/// or added, one `Unset` per field they removed, each a [`Path`] of ONE segment (a field named
/// `a.b` or `$x` is one field: the name is never split). The writer's diff writes only the
/// changed leaves and unsets only what it saw, so this is not a replace: the stored order of the
/// fields that stay is the writer's, and a result that only reorders fields is no effect. `_id`
/// is never an effect (it is the document's identity: a result that restates it, even as another
/// type of the same id, leaves the stored one).
fn pipeline_items(doc: &Document, next: &Document) -> Result<Vec<Item>> {
    let mut items = Vec::new();
    for (name, after) in next {
        if name == "_id" || same(doc.get(name), Some(after))? {
            continue;
        }
        items.push(Item::Set(Path::flat(name).map_err(bad)?, value_of(after)?));
    }
    for name in doc.keys() {
        if name != "_id" && !next.contains_key(name) {
            items.push(Item::Unset(Path::flat(name).map_err(bad)?));
        }
    }
    Ok(items)
}

fn bad(e: impl std::fmt::Display) -> Error {
    Error::InvalidUpdate(e.to_string())
}

fn to_path(segs: &[&str]) -> Result<Path> {
    Path::new(segs.iter().copied()).map_err(bad)
}

fn value_of(b: &Bson) -> Result<Value> {
    bson_to_value(b).map_err(bad)
}

/// The value a set wrote at `segs` of `post`: read there, so that one that is kept packed is not
/// built once more beside it.
fn operand_of(operand: &Operand, post: &Document, segs: &[&str]) -> Result<Value> {
    match (operand, get_in(post, segs)) {
        (Operand::Packed(_), Some(written)) => value_of(written),
        _ => value_of(&operand.value()),
    }
}

/// The value at `segs` through documents only.
fn get_in<'a>(doc: &'a Document, segs: &[&str]) -> Option<&'a Bson> {
    let (last, parents) = segs.split_last()?;
    let mut cur = doc;
    for seg in parents {
        match cur.get(*seg) {
            Some(Bson::Document(d)) => cur = d,
            _ => return None,
        }
    }
    cur.get(*last)
}

/// How many leading segments name the outermost array on the way down `segs` in `doc`.
fn outermost_array(doc: &Document, segs: &[&str]) -> Option<usize> {
    let mut cur = doc;
    for (i, seg) in segs.iter().enumerate() {
        match cur.get(*seg) {
            Some(Bson::Array(_)) => return Some(i + 1),
            Some(Bson::Document(d)) => cur = d,
            _ => return None,
        }
    }
    None
}

/// Whether both are the same value of a merge state. Neither is made whole for it: a long list
/// would be there twice more. What a merge state cannot hold is refused wherever it stands.
fn same(before: Option<&Bson>, after: Option<&Bson>) -> Result<bool> {
    match (before, after) {
        (None, None) => Ok(true),
        (Some(b), Some(a)) => {
            check_held(b)?;
            check_held(a)?;
            equal(b, a)
        }
        _ => Ok(false),
    }
}

/// Whether a merge state can hold `value`, as [`value_of`] says it.
fn check_held(value: &Bson) -> Result<()> {
    match value {
        Bson::Array(items) => items.iter().try_for_each(check_held),
        Bson::Document(fields) => fields.iter().try_for_each(|(_, value)| check_held(value)),
        Bson::String(_) => Ok(()),
        plain => value_of(plain).map(drop),
    }
}

fn equal(b: &Bson, a: &Bson) -> Result<bool> {
    match (b, a) {
        (Bson::String(b), Bson::String(a)) => return Ok(b == a),
        (Bson::Array(b), Bson::Array(a)) if b.len() == a.len() => {
            for (b, a) in b.iter().zip(a) {
                if !equal(b, a)? {
                    return Ok(false);
                }
            }
        }
        (Bson::Document(b), Bson::Document(a)) if b.len() == a.len() => {
            for ((b_name, b), (a_name, a)) in b.iter().zip(a) {
                if b_name != a_name || !equal(b, a)? {
                    return Ok(false);
                }
            }
        }
        (Bson::Array(_) | Bson::Document(_), _) | (_, Bson::Array(_) | Bson::Document(_)) => {
            return Ok(false);
        }
        (b, a) => return Ok(value_of(b)? == value_of(a)?),
    }
    Ok(true)
}

/// The write that takes `segs` from its stored value to its value in `next`, as a leaf, or as the
/// whole outermost array when the path crosses one (once per array).
fn write_of(
    segs: &[&str],
    doc: &Document,
    next: &Document,
    hoisted: &mut HashSet<Path>,
    items: &mut Vec<Item>,
) -> Result<()> {
    let target = match outermost_array(doc, segs) {
        Some(n) if n < segs.len() => &segs[..n],
        _ => segs,
    };
    let path = to_path(target)?;
    if target.len() < segs.len() && !hoisted.insert(path.clone()) {
        return Ok(());
    }
    let (before, after) = (get_in(doc, target), get_in(next, target));
    if same(before, after)? {
        return Ok(());
    }
    items.push(match after {
        Some(a) => Item::Set(path, value_of(a)?),
        None => Item::Unset(path),
    });
    Ok(())
}

fn classify(
    op: &Operation,
    concrete: &str,
    doc: &Document,
    next: &Document,
    hoisted: &mut HashSet<Path>,
    items: &mut Vec<Item>,
) -> Result<()> {
    debug_assert!(!has_positional(concrete));
    let segs = path::segments(concrete);
    let crosses = |segs: &[&str]| outermost_array(doc, segs).is_some_and(|n| n < segs.len());
    match &op.kind {
        OpKind::Inc(by) if !crosses(&segs) => {
            if !same(get_in(doc, &segs), get_in(next, &segs))? {
                items.push(Item::Inc(to_path(&segs)?, value_of(by)?));
            }
        }
        // the engine refused a rename that goes through an array or a scalar (its source rule,
        // `q7s2f.out`): what is left is a plain move of a document field
        OpKind::Rename(target) => {
            if let Some(source) = get_in(doc, &segs) {
                let to_segs = path::segments(target);
                items.push(Item::Rename(to_path(&segs)?, to_path(&to_segs)?, value_of(source)?));
            }
        }
        _ => write_of(&segs, doc, next, hoisted, items)?,
    }
    Ok(())
}

/// The places of the fields of the post-image. A level many effects lead through is numbered once:
/// a scan for each would be the square of the fields.
#[derive(Default)]
struct Ranks<'a> {
    levels: HashMap<*const Document, Level<'a>>,
}

#[derive(Default)]
struct Level<'a> {
    scans: usize,
    numbered: HashMap<&'a str, usize>,
}

/// How often a level is scanned for a field before it is numbered, which takes as long as some tens
/// of scans.
const SCANS: usize = 16;

impl<'a> Level<'a> {
    fn place(&mut self, fields: &'a Document, name: &str) -> Option<usize> {
        if self.scans < SCANS {
            self.scans += 1;
            return fields.keys().position(|field| field == name);
        }
        if self.numbered.is_empty() {
            self.numbered = fields.keys().enumerate().map(|(at, k)| (k.as_str(), at)).collect();
        }
        self.numbered.get(name).copied()
    }
}

impl<'a> Ranks<'a> {
    /// The place of a path in the post-image: the index of its field at each level. A field that
    /// is not there sorts last.
    fn of(&mut self, next: &'a Document, p: &Path) -> Vec<usize> {
        let mut out = Vec::new();
        let mut cur = next;
        for seg in p.names() {
            match self.levels.entry(std::ptr::from_ref(cur)).or_default().place(cur, seg) {
                Some(at) => out.push(at),
                None => {
                    out.push(usize::MAX);
                    break;
                }
            }
            match cur.get(seg) {
                Some(Bson::Document(d)) => cur = d,
                _ => break,
            }
        }
        out
    }
}

/// The effects in post-image order; unsets first, in operator order.
fn build(mut items: Vec<Item>, next: &Document) -> Effects {
    let mut ranks = Ranks::default();
    items.sort_by_cached_key(|i| match i {
        Item::Unset(_) => Vec::new(),
        Item::Set(p, _) | Item::Inc(p, _) | Item::Rename(_, p, _) => ranks.of(next, p),
    });
    let mut fx = Effects::new();
    for item in items {
        match item {
            Item::Set(p, v) => fx.set(p, v),
            Item::Unset(p) => fx.unset(p),
            Item::Inc(p, by) => fx.inc(p, by),
            Item::Rename(from, to, v) => fx.rename(from, to, v),
        };
    }
    fx
}

// ---------------------------------------------------------------------------------------------
// Upserts
// ---------------------------------------------------------------------------------------------

/// The plan of an upsert that matched no document.
#[derive(Debug)]
pub enum UpsertPlan {
    /// An operator or pipeline update: the creation as [`UpsertEffects`] (the filter's equality
    /// fields, `$setOnInsert`, `$set` and the computed values of the register operators, `$inc`),
    /// already checked ([`UpsertEffects::check`] and [`UpsertEffects::check_creation`]), and the
    /// document the engine inserts (what a `document` collection stores).
    Effects { effects: UpsertEffects, post_image: Document },
    /// A replacement document: the creation is the replacement, not an effect list.
    Replace { post_image: Document },
}

fn dotted(p: &str) -> Result<Path> {
    to_path(&path::segments(p))
}

/// What [`plan_upsert`] says to a `filter` with an equality on a path deeper than a merge state
/// holds, before anything is made of it: each name of such a path is a document in the seed and in
/// every copy of it, so a filter of 2 MB would take 2 GB to be refused.
pub fn refuse_deep_seed(filter: &Filter) -> Result<()> {
    let mut paths = Vec::new();
    crate::seed::seeded_paths(filter, &mut paths);
    // A path that no filter may have is refused by the seed itself, in its own words.
    if paths.iter().any(|path| kimmy_core::limits::check_path_names(path).is_err()) {
        return Ok(());
    }
    paths
        .into_iter()
        .filter(|path| path.split('.').next() != Some("_id"))
        .try_for_each(|path| dotted(path).map(drop))
}

/// Plan the creation of an upsert whose `filter` matched nothing, for a `field` collection ONLY
/// (see the module docs): it can refuse where [`crate::update::apply_on_insert`] succeeds. The
/// engine builds the inserted
/// document as it always did (the filter's equalities, then the update); the effects are the
/// layers of the creation, each as written: `from_filter` (an `_id` path is left out, the upsert's
/// `_id` logic owns it), `set_on_insert`, `set` (including the creation value of `$mul`, `$min`,
/// `$max`, `$currentDate`, `$push`, `$addToSet`, `$bit` and the other register operators) and
/// `inc`. New fields of `set_on_insert` and `set` are listed in the order of the inserted
/// document. A positional `$` is refused by the engine on an insert, as before.
pub fn plan_upsert(update: &Update, filter: &Filter, now_ms: i64) -> Result<UpsertPlan> {
    let mut seed = Document::new();
    // the shared seed (`crate::seed`, the one `kimmy-api` uses): the filter's equalities at their
    // paths, the levels a dotted key makes in name order; `claimed` lists the paths as written
    let mut claimed = Vec::new();
    crate::seed::implied_equalities(filter, &mut seed, &mut claimed)
        .map_err(Error::InvalidUpdate)?;
    // `from_filter` is built from it, as written: each claimed path with the value found at it
    let mut equalities: Vec<(String, Bson)> = Vec::new();
    for p in claimed {
        if let Some(v) = path::resolve(&seed, &p).first() {
            equalities.push((p, (*v).clone()));
        }
    }
    // the seed's top-level fields are in name order, `_id` first, whichever order the filter
    // wrote them in (q7s2.out u1, u2); the fields the update adds follow them. The shared
    // function leaves this to its callers, as `kimmy-api` does.
    let mut fields: Vec<(String, Bson)> = std::mem::take(&mut seed).into_iter().collect();
    fields.sort_by(|a, b| (a.0 != "_id", &a.0).cmp(&(b.0 != "_id", &b.0)));
    seed.extend(fields);
    let mut post = seed.clone();
    apply_to_at(update, &mut post, now_ms, Target::Inserted, None)?;
    let mut fx = UpsertEffects::default();
    for (p, v) in &equalities {
        if p.split('.').next() != Some("_id") {
            fx.from_filter.push((dotted(p)?, value_of(v)?));
        }
    }
    match update {
        Update::Replace(_) => return Ok(UpsertPlan::Replace { post_image: post }),
        Update::Pipeline(_) => {
            for item in pipeline_items(&seed, &post)? {
                fx.set.push(match item {
                    Item::Set(p, v) => (p, v),
                    Item::Unset(p) => (p, Value::Unset),
                    _ => unreachable!("a pipeline diff holds sets and unsets"),
                });
            }
        }
        Update::Operators(operations) => {
            let places = places_of(operations, &seed, None, |_| true)?;
            let mut hoisted = HashSet::new();
            let written: HashMap<Path, bool> = fx
                .from_filter
                .iter()
                .map(|(p, v)| (p.clone(), matches!(v, Value::Document(_))))
                .collect();
            for (op, places) in operations.iter().zip(&places) {
                places.each(&seed, None, &mut |p| {
                    creation_of(op, p, &seed, &post, &written, &mut hoisted, &mut fx)
                })?;
            }
        }
    }
    // An `_id` the update names is the upsert's key, and the engine's insert owns it (S2b): it is the id
    // the document in `post` ends with, judged as any insert's is (the same as the filter's is no change,
    // another is the insert's refusal, an existing one a duplicate). It is no effect.
    let names_id = |(p, _): &(Path, Value)| p.names().next() == Some("_id");
    fx.set.retain(|entry| !names_id(entry));
    fx.set_on_insert.retain(|entry| !names_id(entry));
    let mut ranks = Ranks::default();
    let mut rank_of =
        |p: &Path, v: &Value| if *v == Value::Unset { Vec::new() } else { ranks.of(&post, p) };
    fx.set.sort_by_cached_key(|(p, v)| rank_of(p, v));
    fx.set_on_insert.sort_by_cached_key(|(p, v)| rank_of(p, v));
    fx.check().map_err(bad)?;
    fx.check_creation().map_err(bad)?;
    Ok(UpsertPlan::Effects { effects: fx, post_image: post })
}

/// `written` is each path of `from_filter`, and whether its value is a Document.
///
/// Whether an `$inc` at `at` is routed to `set_on_insert` (amendment 7 of the Q7 design): `at`
/// equals a path the filter wrote, whose value is not a Document, or lies strictly below one
/// whose value is a Document (the empty one included). Decided on `from_filter` AS WRITTEN, never
/// on the seed: filter `{"a.b": 1}` with `$inc a.c` is not routed, it stays a counter slot beside
/// the leaf (the seed would have made `a` a Document). An `$inc` above a filter path, or below a
/// scalar one, is the engine's refusal.
fn inc_on_filter_path(written: &HashMap<Path, bool>, at: &Path) -> bool {
    written.get(at) == Some(&false)
        || (!written.is_empty() && at.ancestors().any(|a| written.get(&a) == Some(&true)))
}

/// One operation's part of the creation.
fn creation_of(
    op: &Operation,
    concrete: &str,
    seed: &Document,
    post: &Document,
    written: &HashMap<Path, bool>,
    hoisted: &mut HashSet<Path>,
    fx: &mut UpsertEffects,
) -> Result<()> {
    let segs = path::segments(concrete);
    let crosses = |segs: &[&str]| outermost_array(seed, segs).is_some_and(|n| n < segs.len());
    let generic = |segs: &[&str], hoisted: &mut HashSet<Path>, fx: &mut UpsertEffects| {
        let mut items = Vec::new();
        write_of(segs, seed, post, hoisted, &mut items)?;
        for item in items {
            fx.set.push(match item {
                Item::Set(p, v) => (p, v),
                Item::Unset(p) => (p, Value::Unset),
                _ => unreachable!("a write is a set or an unset"),
            });
        }
        Ok::<(), Error>(())
    };
    match &op.kind {
        OpKind::SetOnInsert(v) if !crosses(&segs) => {
            fx.set_on_insert.push((to_path(&segs)?, operand_of(v, post, &segs)?));
        }
        OpKind::Set(v) if !crosses(&segs) => {
            fx.set.push((to_path(&segs)?, operand_of(v, post, &segs)?));
        }
        OpKind::Unset if !crosses(&segs) => fx.set.push((to_path(&segs)?, Value::Unset)),
        // Amendment 7: an `$inc` on a path the filter wrote is the engine's post-image value at
        // that path, as a creation-tagged `$setOnInsert`: no slot, nothing silent when an
        // explicit insert wins (it drops it and reports `insertLost`)
        OpKind::Inc(_) if !crosses(&segs) && inc_on_filter_path(written, &to_path(&segs)?) => {
            if let Some(after) = get_in(post, &segs) {
                fx.set_on_insert.push((to_path(&segs)?, value_of(after)?));
            }
        }
        OpKind::Inc(by) if !crosses(&segs) => fx.inc.push((to_path(&segs)?, value_of(by)?)),
        OpKind::Rename(target) => {
            if let Some(source) = get_in(seed, &segs) {
                let to_segs = path::segments(target);
                fx.set.push((to_path(&segs)?, Value::Unset));
                fx.set.push((to_path(&to_segs)?, value_of(source)?));
            }
        }
        _ => generic(&segs, hoisted, fx)?,
    }
    Ok(())
}
