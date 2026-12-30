//! An update is applied to a copy of the document that lacks the long values it writes over
//! ([`crate::update::applied`]). What it answers is what it answered on a copy of all of it, over
//! random documents, filters and updates.

use bson::{Bson, Document, doc};
use kimmy_core::Result;
use rand::rngs::StdRng;
use rand::seq::IndexedRandom;
use rand::{RngExt, SeedableRng};

use crate::filter::{self, Filter};
use crate::update::{self, Update};
use crate::update_effects::{Plan, apply_with_effects, effects_between};

const NOW: i64 = 1_700_000_000_000;

/// As it was: the update changes a copy of the whole document, and reads the position in it.
fn on_a_whole_copy(update: &Update, filter: &Filter, doc: &Document) -> Result<Document> {
    let mut copy = doc.clone();
    update::apply_matched(update, filter, &mut copy, NOW)?;
    Ok(copy)
}

fn bytes(made: &Result<Document>) -> std::result::Result<Vec<u8>, String> {
    made.as_ref().map(|doc| bson::serialize_to_vec(doc).unwrap()).map_err(ToString::to_string)
}

/// Both ways answer the same, for a collection of whole documents and for one of fields. Gives
/// back what they answered.
fn same(update: &Update, filter: &Filter, doc: &Document) -> Result<Document> {
    let whole = on_a_whole_copy(update, filter, doc);
    let now = update::applied(update, filter, doc, NOW);
    let of = || {
        format!(
            "{update:?}\nwhere {filter:?}\non {}",
            doc.keys().cloned().collect::<Vec<_>>().join(", ")
        )
    };
    assert!(bytes(&now) == bytes(&whole), "another document, or refusal, for {}", of());
    if let Ok(whole) = &whole {
        let was = effects_between(update, Some(filter), doc, whole).map_err(|e| e.to_string());
        let is = apply_with_effects(update, Some(filter), doc, NOW).map_err(|e| e.to_string());
        let is = is.map(|plan| match plan {
            Plan::Effects { effects, post_image } => {
                assert!(bytes(&Ok(post_image)) == bytes(&now), "{}", of());
                Some(effects)
            }
            Plan::Replace { .. } => None,
        });
        assert!(is == was, "other effects for {}", of());
    }
    now
}

const NAMES: [&str; 5] = ["a", "b", "c", "items", "n"];

struct Random(StdRng);

impl Random {
    fn up_to(&mut self, n: usize) -> usize {
        self.0.random_range(0..n)
    }

    fn one_in(&mut self, n: usize) -> bool {
        self.up_to(n) == 0
    }

    fn of<T: Clone>(&mut self, these: &[T]) -> T {
        these.choose(&mut self.0).unwrap().clone()
    }

    fn name(&mut self) -> &'static str {
        self.of(&NAMES)
    }

    /// The list of documents, most of the time.
    fn listed(&mut self) -> &'static str {
        if self.one_in(4) { self.name() } else { "items" }
    }

    fn items(&mut self, n: usize) -> Bson {
        let ids = 0..i32::try_from(n).unwrap();
        Bson::Array(ids.map(|id| doc! {"id": id, "q": [1, 2], "v": 1}.into()).collect())
    }

    /// One that both sorts of values have, and now and then one that few have.
    fn number(&mut self) -> i32 {
        let below = if self.one_in(8) { 1_002 } else { 8 };
        i32::try_from(self.up_to(below)).unwrap()
    }

    fn value(&mut self, n: usize) -> Bson {
        let numbers = (0..i32::try_from(n).unwrap()).map(Bson::Int32);
        match self.up_to(8) {
            0..=2 => Bson::Array(numbers.collect()),
            3 | 4 => Bson::Document(numbers.map(|i| (format!("f{i}"), i)).collect()),
            5 => Bson::Int32(self.number()),
            _ => self.items(n),
        }
    }

    fn short(&mut self) -> Bson {
        let n = self.up_to(8);
        self.value(n)
    }

    /// With a few elements or fields, and in one field just below or above what is long.
    fn document(&mut self) -> Document {
        let long = self.name();
        let mut doc = doc! {"_id": 1};
        for name in NAMES {
            if name == long {
                let n = 998 + self.up_to(5);
                doc.insert(name, self.value(n));
            } else if !self.one_in(8) {
                let short = match name {
                    "items" => self.items(8),
                    "n" => self.number().into(),
                    _ => self.short(),
                };
                doc.insert(name, short);
            }
        }
        doc
    }

    fn clause(&mut self, depth: usize) -> Document {
        let (name, k) = (self.name(), self.number());
        let n = if self.one_in(2) { k } else { 998 + k % 5 };
        match self.up_to(if depth == 0 { 10 } else { 13 }) {
            0..=2 => doc! {name: k},
            3 | 4 => doc! {format!("{}.id", self.listed()): k},
            5 => doc! {self.listed(): {"$elemMatch": {"id": {"$gte": k}}}},
            6 => doc! {format!("{name}.{k}"): {"$exists": true}},
            7 => doc! {name: {"$in": [k, k + 1, 1_000]}},
            8 => doc! {name: {"$size": n}},
            9 => {
                let size = doc! {"$cond": [{"$isArray": format!("${name}")}, {"$size": format!("${name}")}, 0]};
                doc! {"$expr": {"$gte": [size, n]}}
            }
            10 => doc! {"$nor": [self.clause(depth - 1)]},
            many => {
                let clauses: Vec<Document> = (0..2).map(|_| self.filter(depth - 1)).collect();
                doc! {if many == 11 { "$or" } else { "$and" }: clauses}
            }
        }
    }

    fn filter(&mut self, depth: usize) -> Document {
        let mut all = self.clause(depth);
        if self.one_in(2) {
            all.extend(self.clause(depth));
        }
        all
    }

    fn path(&mut self) -> String {
        let (name, k) = (self.name(), self.number());
        match self.up_to(12) {
            0..=2 => name.to_string(),
            3 | 4 => format!("{}.$", self.listed()),
            5 | 6 => format!("{}.$.{}", self.listed(), self.of(&["v", "hit"])),
            7 => format!("{}.$[].v", self.listed()),
            8 => format!("{}.$[e].{}", self.listed(), self.of(&["v", "q", "hit"])),
            9 => format!("{name}.{k}"),
            10 => format!("{name}.f{k}"),
            _ => self.of(&["new", "new.x", "_id"]).to_string(),
        }
    }

    /// An operator, a path and an operand that is of its sort most of the time.
    fn operation(&mut self) -> (&'static str, String, Bson) {
        let (path, k) = (self.path(), self.number());
        let (op, operand) = match self.up_to(21) {
            0 | 1 => ("$set", self.short()),
            2 => ("$unset", Bson::from("")),
            3 => ("$inc", Bson::from(k)),
            4 => ("$mul", Bson::from(k)),
            5 => ("$bit", Bson::from(doc! {"or": k})),
            6 => ("$min", Bson::from(k)),
            7 => ("$max", Bson::from(k)),
            8 => ("$push", Bson::from(k)),
            9 => {
                let each = doc! {"$each": [k, 3], "$position": 1, "$slice": -1_000, "$sort": -1};
                ("$push", Bson::from(each))
            }
            10 => ("$addToSet", Bson::from(k)),
            11 => ("$pull", Bson::from(k)),
            12 => ("$pull", Bson::from(doc! {"id": {"$gte": k}})),
            13 => ("$pull", Bson::from(doc! {"$gte": k})),
            14 => ("$pullAll", Bson::from(vec![k, k + 1])),
            15 => ("$pop", Bson::from(1)),
            16 => ("$rename", Bson::from(self.of(&["a", "b", "items", "new", "a.x"]))),
            17 => (self.of(&["$currentDate", "$setOnInsert"]), Bson::from(true)),
            _ => ("$set", Bson::from(k)),
        };
        (op, path, operand)
    }

    /// An update, most of the time with a `$set` of a whole field, and its array filters.
    fn update(&mut self, of: &Document) -> (Bson, Vec<Document>) {
        if self.one_in(20) {
            let mut other = self.document();
            other.remove("_id");
            return (Bson::Document(other), Vec::new());
        }
        if self.one_in(20) {
            let (from, to) = (format!("${}", self.name()), self.name());
            return (Bson::from(vec![doc! {"$set": {to: self.short(), "was": from}}]), Vec::new());
        }
        let mut operations = Vec::new();
        for _ in 0..1 + self.up_to(2) {
            // The long one, most of the time.
            let many = |(_, value): &(&String, &Bson)| match value {
                Bson::Array(items) => items.len() > 900,
                Bson::Document(fields) => fields.len() > 900,
                _ => false,
            };
            let long = of.iter().find(many).filter(|_| !self.one_in(4));
            let name = long.map_or_else(|| self.name().to_string(), |(name, _)| name.clone());
            let value = match of.get(&name) {
                Some(held) if self.one_in(6) => held.clone(),
                _ => self.short(),
            };
            operations.push(("$set", name, value));
        }
        for _ in 0..self.up_to(3) {
            let at = self.up_to(operations.len() + 1);
            let operation = self.operation();
            operations.insert(at, operation);
        }
        let named = operations.iter().any(|(_, path, _)| path.contains("$[e]"));
        let mut update = Document::new();
        for (op, path, operand) in operations {
            let of_op = update.entry(op.to_string()).or_insert_with(|| Bson::Document(doc! {}));
            of_op.as_document_mut().unwrap().insert(path, operand);
        }
        let filters = if named { vec![doc! {"e.id": {"$gte": self.number()}}] } else { vec![] };
        (Bson::Document(update), filters)
    }
}

fn parsed(update: Bson, filters: &[Document]) -> Option<Update> {
    match update {
        Bson::Array(stages) => {
            crate::update_pipeline::UpdatePipeline::parse(&stages).ok().map(Update::Pipeline)
        }
        Bson::Document(update) => update::parse_owned(update, filters).ok(),
        _ => None,
    }
}

#[test]
fn what_an_update_makes_does_not_depend_on_what_of_the_document_is_copied() {
    let mut random = Random(StdRng::seed_from_u64(331));
    // Of the updates that have a long value to leave out: those with a `$` that was found, and
    // those that were refused.
    let (mut left_out, mut found, mut refused) = (0, 0, 0);
    for _ in 0..2_000 {
        let doc = random.document();
        let (update, filters) = random.update(&doc);
        let Some(update) = parsed(update, &filters) else { continue };
        // An update is applied to a document that its filter matched.
        let matching = (0..20).find_map(|_| {
            let filter = filter::parse(&random.filter(2)).unwrap();
            filter::matches(&filter, &doc).is_ok_and(|matches| matches).then_some(filter)
        });
        let Some(filter) = matching else { continue };
        let made = same(&update, &filter, &doc);
        if update.copies_less_than(&doc) {
            left_out += 1;
            found += usize::from(update.uses_matched_position() && made.is_ok());
            refused += usize::from(made.is_err());
        }
    }
    assert!(left_out > 400 && found > 20 && refused > 100, "{left_out} {found} {refused}");
}

/// The filter finds the position of `$` in a field that the update writes over.
#[test]
fn a_position_is_that_of_the_stored_document() {
    let filter = doc! {"$or": [{"tags": 5, "items.id": 3}, {"items.id": 4}]};
    let update = doc! {"$set": {"tags": [1, 2], "items.$.hit": true}};
    let (filter, update) = (filter::parse(&filter).unwrap(), update::parse(&update).unwrap());
    for long in [999, 1_000] {
        let tags: Vec<i32> = (0..long).collect();
        let items: Vec<Document> = (0..8).map(|id| doc! {"id": id}).collect();
        let made = same(&update, &filter, &doc! {"_id": 1, "tags": tags, "items": items}).unwrap();
        let hit = |item: &Bson| item.as_document().unwrap().contains_key("hit");
        assert_eq!(made.get_array("items").unwrap().iter().position(hit), Some(3), "{long}");
    }
}
