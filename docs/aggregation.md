# Aggregation

[← Documentation index](README.md)

Grouping, reshaping and joining, done in the database rather than in the client.

```
POST /v1/db/{db}/coll/{coll}/aggregate
{ "pipeline": [ { "$match": … }, { "$group": … } ] }
```

A pipeline is an array of stages applied in order. Each stage takes the previous
stage's output, so ordering is the main thing that decides what a pipeline
costs: **put `$match` first**, so every later stage sees less — and so an index
can answer it, which only a *leading* `$match` gets (see
[Performance](#performance)).

A pipeline that starts from documents it gives, and reads no collection first, runs on the
database: `POST /v1/db/{db}/aggregate`, with the same body, and a first stage of
[`$documents`](#documents).

---

## Stages

| Stage | Notes |
|---|---|
| `$documents` | The documents a pipeline on the database starts from, given in the stage. **First stage of a database pipeline, or of the sub-pipeline of a `$unionWith` with no `coll`, only**. [Below](#documents) |
| `$match` | The same filter language as `find` — every operator it has, `$expr`, `$mod` and `$jsonSchema` included. **Planned like `find` when it is the first stage** |
| `$project` | The same [projection language](query-language.md#sort-and-projection) as `find`, a path through an array included, **plus computed fields**. Below |
| `$addFields`, `$set` | Add computed fields, keeping everything else. Two names for one stage |
| `$replaceRoot` | `{$replaceRoot: {newRoot: <expression>}}` — the computed document becomes the document |
| `$replaceWith` | `{$replaceWith: <expression>}` — `$replaceRoot` with the expression given directly; same semantics and errors. [Below](#replacewith) |
| `$unset` | `{$unset: "path"}` or `{$unset: ["a", "b.c"]}` — a `$project` that excludes those paths. [Below](#unset) |
| `$sort` | The same [sort language](query-language.md#sort-and-projection), down to which element a key through an array reads. [Holds its whole input](#the-memory-limit), unless a `$limit` follows it, when it holds the first `skip + limit` documents |
| `$skip`, `$limit` | Non-negative whole numbers |
| `$unwind` | One output document per array element. Below |
| `$group` | [Holds its groups, not its input](#the-memory-limit). **One row per distinct key**, so an empty input produces no rows at all. Accumulators below |
| `$count` | `{$count: "name"}` — a document holding the count, **always**: over an empty input it is one document holding `0`, not no document. [Holds a counter](#the-memory-limit) |
| `$lookup` | Join another collection, by one key or by a sub-pipeline. **Authorized separately** |
| `$unionWith` | Append another collection's documents, through a sub-pipeline if given, after the input. **Authorized separately**. [Below](#unionwith) |
| `$sortByCount` | `$group` by an expression, counting, then `$sort` by the count, largest first. [Holds its groups](#the-memory-limit). [Below](#sortbycount) |
| `$sample` | `{$sample: {size: N}}` — `N` documents chosen at random. [Holds the sample](#the-memory-limit). [Below](#sample) |
| `$redact` | Keep, prune or descend into each document and each embedded document by an expression that answers `$$KEEP`, `$$PRUNE` or `$$DESCEND`. [Below](#redact) |
| `$bucket`, `$bucketAuto` | A histogram: documents counted into ranges you give (`$bucket`, which holds its buckets), or into about equal parts (`$bucketAuto`, which [holds its whole input](#the-memory-limit)). Below |
| `$facet` | Several sub-pipelines over the same input, answered as **one document** of arrays. Below |
| `$graphLookup` | Walk another collection (or the same one) link by link from each document, to a depth you give. **Authorized separately**. Below |
| `$setWindowFields` | A value for every document computed from a **window** of the documents around it in its partition: running totals, moving averages, ranks, shifts, derivatives. [Holds its whole input](#the-memory-limit). [Below](#setwindowfields) |
| `$densify` | Documents generated to close the gaps in a numeric or date field. [Holds its whole input](#the-memory-limit). [Below](#densify) |
| `$fill` | Null and missing values filled from a constant, an expression or the neighbouring documents. [Below](#fill) |
| `$merge` | Write the pipeline's output into a collection, each document matched to a stored one by `_id`. **Last stage only; writes**. [Below](#merge) |
| `$out` | Write the pipeline's output into a collection: inserts into a new or empty target, or atomically replaces a populated target on each member. **Last stage only; writes**. [Below](#out) |
| `$vectorSearch` | Semantic search as the pipeline's **source**: the hits, as documents, flow into the rest of the pipeline. **First stage only**. [Below](#vectorsearch) |

**Stage operands with a fixed key set are closed; field-path maps stay
open.** `$unwind`'s document form, `$lookup`'s both forms and `$replaceRoot`
refuse a key they do not define — `400`, naming it — the same closure
[ADR-121](decisions.md) gives the request body and the shapes nested in it. A
`$match` filter and a `$project` specification are **not** put through this:
every key in either is a document field name the caller chose, not vocabulary
this database defines, so there is no fixed list to check a key against —
closing them would refuse ordinary pipelines rather than typos. See
[ADR-129](decisions.md).

**An empty input stream is not an empty answer, and `$count` and `$group`
answer it differently.** `$count` computes one number over the whole stream,
and that number is defined when the stream holds nothing: it is `0`. So a
`$count` over an empty input emits **one document holding `0`**, never no
document, and it does not matter how the stream came to be empty — a `$match`
that selected nothing, an `$unwind` that dropped every row, a `$skip` past the
end. All of them answer `[{"n": 0}]`. `$group` over
that same stream emits **nothing at all**, `{"_id": null}` included, because it
produces one row per distinct key and an empty stream has no keys to produce a
row for.

Neither is a special case — each stage is answering its own question about a
stream that happens to hold nothing — but the difference decides how the answer
is read. `[0]["n"]` after a `$count` is always there, so a total needs no
defensive read; `[0]` after a `$group` may not be, so a pipeline ending in
`$group` can legitimately answer `[]`, and `{"_id": null}` is not a promise of
one row.

### `$graphLookup`

```json
{ "$graphLookup": { "from": "employees", "startWith": "$reportsTo",
                    "connectFromField": "reportsTo", "connectToField": "name",
                    "as": "chain", "maxDepth": 10, "depthField": "level",
                    "restrictSearchWithMatch": { "active": true } } }
```

For each input document, walks `from`: the documents whose `connectToField` equals a
`startWith` value are the first step (`level: 0`), those matched by the
`connectFromField` values of the documents just found are the next, and so on, **to
`maxDepth` steps after the first**; the documents reached, each once, are attached as
the array `as` ([ADR-254](decisions.md)). `maxDepth: 0` is the first match alone, an
equality join.

- **`maxDepth` is required**, a whole number from 0 to 1000: a walk with no bound the
  caller chose is not run (`400`). The depth is the one thing that ends a walk early,
  and it is yours; nothing else cuts a walk off. **A walk that stops at `maxDepth` is
  complete for that depth**: every document within `maxDepth` steps is there, and only
  those further out are not. A document is visited once per walk, so a cycle ends.
- **Memory is a budget, refused when over, never silently cut off.** The foreign
  collection is read once and held, as a `$lookup`'s is, with the values it is filed under,
  and what a walk has reached is held with the input; all of it is charged to the memory the
  request may hold ([The memory limit](#the-memory-limit)), `413`. **The read stops at the
  first document past the limit**, not at the end of the collection, so a very large one is
  refused promptly. Narrow the
  foreign side with `restrictSearchWithMatch` (it applies as the collection is read, so
  what it declines is not held or counted), the input with an earlier `$match`, or the
  walk with `maxDepth`.
- `startWith` is an expression: a value, or an array of values to start from each. A
  `null` or missing one starts nothing, a `null` in an array starts nothing, and a
  `null` link is not followed (a `null` is not a key to look up). Values match by the
  equality join's rule (numbers of every type by value, an array field by its elements).
- `connectFromField`, `connectToField`, `as` and `depthField` are field names, not
  expressions; one beginning with `$` is `400`, and so is a dotted `as` or `depthField`
  (each is the name of one field, not a path). `depthField` holds the step as a long.
  `restrictSearchWithMatch` is a filter document over the foreign documents; one it does
  not admit is neither reached nor followed. It is parsed with no `let` variables, so
  inside a `$lookup` sub-pipeline a `"$$name"` string in it is `400` (not read as the
  variable, and not the literal text), and `$expr` there cannot read one either: restrict
  with a field condition and compare against the variable in a stage after the
  `$graphLookup`.
- **Order**: step 0 first, then step 1, and so on; within a step, the order of the
  foreign scan. (Other systems leave the order unspecified; sort the array if you rely
  on it.) A key not listed above is `400`.
- Run inside a `$facet` and a `$lookup` sub-pipeline like any stage. `from` needs read
  access, like a `$lookup`'s. A `from` that does not exist reads as empty on a node with no peers, and
  is a `404` with a retry hint on a node with peers, as for `$lookup`.

### A `$group` key over null and missing

A missing value and a `null` are one group (`_id: "$v"` is `null` for both, and `["$v"]` is
`[null]`). An `_id` object of **exactly one field** reads a missing value as `null` too:
`{_id: {k: "$v"}}` over `v: null` and no `v` is one group, `{k: null}`, whichever is scanned
first (q7s4g:106, 114). With **two fields or more**, or a field that is itself an object
(`{a: {k: "$v"}}`), a missing value stays apart and is left out of the key: `{k: "$v", j:
"$w"}` makes `{k: null, j: 1}`, `{j: 1}`, `{k: null}` and `{}` four groups (q7s4g:107, 110,
112, 113).

### `$bucket` and `$bucketAuto`

```json
{ "$bucket": { "groupBy": "$price", "boundaries": [0, 10, 100, 1000], "default": "other",
               "output": { "n": { "$sum": 1 }, "top": { "$max": "$price" } } } }
```

**`$bucket`** puts each document in the range `[b_i, b_i+1)` its `groupBy` value
falls in (the lower boundary is included, the upper is not) and answers one
document per range **that received one**, in boundary order: `_id` is the lower
boundary as written, then the `output` accumulators (the `$group` ones), or
`count` if there is no `output` ([ADR-254](decisions.md)). A range nothing fell
in is not answered.

- **`boundaries`** are constants, at least two, **of one kind** (every number
  type is one kind and compares by value; or all strings, all dates, all
  ObjectIds, all booleans) and **strictly ascending**; anything else is `400`, as
  is a `NaN`, a `null`, an array or a document, and a string starting with `$`.
- **A value that falls in no range is refused**, `400` naming the value, **unless
  there is a `default`**: a constant, which must be below the first boundary or at
  or above the last (not inside), and which takes every such value and also a
  `null`, a missing field and a value of another kind than the boundaries'. The
  `default` bucket is answered last, with `_id` the `default`.
- `output` is a non-empty document of accumulators and **may not name `_id`**
  (`400`: it is the bucket's key); a key the stage does not define (`buckets`,
  `granularity`) is `400`. A `default` is a constant like a boundary: one beginning
  with `$` is `400`.

**`$bucketAuto`** sorts the documents by `groupBy` (the order `$sort` uses) and
cuts them into `buckets` runs of about equal size:

```json
{ "$bucketAuto": { "groupBy": "$price", "buckets": 4 } }
```

Each bucket is `{_id: {min, max}, count}` (or the `output` accumulators): `min` is
its first value and `max` the **next bucket's first value**, the last bucket's its
own largest. With `r` documents and `b` buckets left, the next bucket takes
`ceil(r / b)` documents and then every further document holding the value of its
last: **a value is never split across two buckets**, so buckets are as even as
the values allow and there are fewer than asked for when values repeat (four
distinct values in 3 buckets of `[1, 1, 1, 1, 2, 3]` are `[1×4] [2] [3]`). An
empty input answers nothing. **`granularity` is refused**, `400`: no
preferred-number series rounds the boundaries here, and a stage that ignored it
would answer boundaries the caller did not ask for. `buckets` is a whole number of
at least 1.

`$bucketAuto` holds the input, since it cuts the sorted run of every value; `$bucket` holds one
group for each range, as `$group` does.

### `$facet`

```json
{ "$facet": {
    "total":  [ { "$count": "n" } ],
    "byCity": [ { "$group": { "_id": "$city", "sum": { "$sum": "$qty" } } }, { "$sort": { "_id": 1 } } ],
    "newest": [ { "$sort": { "placed": -1 } }, { "$limit": 5 }, { "$project": { "sku": 1 } } ] } }
```

answers **one document**, `{total: [{n: 3}], byCity: [...], newest: [...]}`: each name
is a field, holding the array of documents its sub-pipeline produced
([ADR-254](decisions.md)). Every sub-pipeline reads the **same input**, the documents
that reached the stage, and none sees another's output. The stages after a `$facet`
see its one document (`$unwind` a facet and `$replaceRoot` it to continue with its
rows). Over an empty input every facet runs over nothing: `$count` still answers
`[{n: 0}]` and the others `[]`, and the answer is still one document.

- **A facet is an array of stages**, as long as you like, empty included (an empty
  one answers the input as it is). Any stage but the two below, `$lookup` among them
  (authorized like any other), and a `$lookup` `let` name is readable inside.
- **Refused, `400`, at parse**: a `$facet` inside a facet, and a `$vectorSearch`
  inside one at any depth, a `$lookup` sub-pipeline of one included (a `$vectorSearch`
  is a pipeline's source, and a facet's source is the stage's input);
  no facets; more than 64; a name that is empty, starts with `$` or holds a `.` or a
  NUL (it becomes a field of the answer); a facet that is not an array of stage
  documents. A stage that is wrong inside a facet is refused as it is anywhere.
- **Bounded, and refused when over, never cut short.** The facets' outputs are together
  charged to the memory the request may hold, because they are held while
  the next facet runs; and the answer is one document, so it may not encode to more
  than a stored document may (16 MiB), `413 answer_too_large`. The size is counted as each facet
  finishes and the request is refused at the first document that passes it, so a
  later facet does not run for an answer that cannot be returned (one document that
  holds a whole facet, a `$group` with `$push: "$$ROOT"`, counts for its bytes, not
  for one). A pipeline that needs more takes the facets as separate requests, or
  narrows each with `$limit` and `$project`.
- **`$$NOW` is the same date in every facet**: it is read once when the pipeline is
  parsed. A facet that fails fails the request.
- **Facets run one after the other.** One copy of the input is alive while a facet
  runs (the last facet takes the input itself), and the outputs of the facets that
  finished are held, up to the limits above; put the `$match` that narrows the input
  before the `$facet`.

### `$sortByCount`

```json
{ "$sortByCount": "$category" }
```

is `{$group: {_id: "$category", count: {$sum: 1}}}` followed by `{$sort: {count: -1}}`
([ADR-263](decisions.md)): one document per distinct value, `{_id, count}`, the commonest
first. The operand is a field path (`"$category"`, `"$$ROOT"`) or an expression document
whose first key is an operator, such as `{$toUpper: "$category"}`. Refused, `400`, in the
reference's words: a number, a boolean, an array or `null` (`the sortByCount field must be
specified as a string or as an object`); a string that is not a path, an empty document and
a document that is not an operator expression such as `{who: "$k"}` (`must be defined as a
$-prefixed path or an expression inside an object`); and `"$"` alone. A missing field and
`null` are one group, `_id: null`. **`count` is an int** (a long only past 2^31-1), as the
reference's is, and as `$group`'s `{$sum: 1}` is ([ADR-268](decisions.md#adr-268--integer-results-keep-the-references-width)). **The order of equal
counts is unspecified**, as it is in the reference (two runs of it differ): this build
happens to keep the order each value was first seen, and that is not a promise. It holds its groups, one for each distinct value, as `$group` does.

### A `$sort` on `_id` alone

A sort whose **only key is `_id`**, `{_id: 1}` or `{_id: -1}`, compares the `_id` values
**whole**, wherever the `_id` came from (`$group`, `$sortByCount`, `$replaceWith`,
`$project`, `$addFields`, `$set`) and with any stages between the source and the sort
(`$match`, `$limit`, `$skip`, `$addFields`, `$project`), in a pipeline, a `$facet` branch, a
sub-pipeline and the bounded sort of a `$sort` with a `$limit`; q7s4j (147 cases), q7s4f:31
to 48, q7s4a:65, 277, 303. The order is that of [comparison](query-language.md#sort-and-projection):
`null`, numbers, strings, documents, then arrays; documents by the type of each field's
value, then its name, then the value, recursively; an array element by element, a shorter
one first, `[]` the least array. `[1]` is after `"b"` and `{a: 1}`, and `[]` is not below
`null` (q7s4f:31: `null < 0 < 2 < "b" < {a: 1} < [] < [0, 9] < [1] < [1, 2] < [3, 1] < [5] <
["a"] < [[2]]`; q7s4j:1 to 8 for sixteen document shapes, q7s4j:17 for documents beside
arrays). **Every other sort**, with a second key (`{_id: 1, n: 1}`: q7s4j:99), a path inside
the key (`{"_id.a": 1}`: q7s4j:43) or another field (`{x: 1}`: q7s4j:97), reads an array by
its least element ascending and its greatest descending, and keeps `[]` below `null`.
A `find` `sort: {_id: 1}` follows the same rule, with no effect on a stored `_id`, which
is never an array or a document here. `$bucket` and `$bucketAuto` keys are scalars and
`{min, max}` documents that both rules order alike (q7s4f:39, 48).

**Keys that read arrays.** Two sort keys that meet **different arrays** of one document are
refused, `400`, `cannot sort with keys that are parallel arrays`, in a `$sort` stage and in a
`find` `sort` alike (q7s4k, 140 cases). An empty array counts, a position does not help
(`a.0` with `b.0`), `{a: [1, 2], b: [[3, 4]]}` is parallel, and so are two arrays inside one
element or one sub-document (`a.b` and `a.c` over `a: [{b: [1, 2], c: [3, 4]}]`). One document
among those the sort sees refuses the whole sort, whatever `skip` and `limit` say. Not refused:
one array and a scalar, null or missing key; two paths through **one** array (`a.x`, `a.y`);
arrays in **different elements** (`a: [{b: [1, 2]}, {c: [3, 4]}]`); `a.0` with `a.1` or `a`; a
collection where one document has its array in `a` and another in `b`; a filter that leaves the
offending document out. A filter that is **exactly one key `_id` with a literal value** reads the one document by its
key and sorts nothing, so its document is returned: in `find` (with or without `limit`, `skip`,
a projection or `_id` among the sort keys), in `findAndModify` (update, upsert and remove) and in a
pipeline whose first stage is that `$match` with the `$sort` right after it or only a `$skip`
between (q7s4k 103, 104; q7s4l). Every other filter that selects the document is refused, with
the same text: `{_id: {$eq: v}}`, `{_id: {$in: [v]}}`, `{_id: v, a: {$exists: true}}`,
`{$and: [{_id: v}]}`, `{_id: {$gte: v, $lte: v}}`, no filter, and `{_id: v}` followed by `$limit`,
`$addFields` or `$project` before the `$sort`. The value is exempt of **every type but `null`**
(q7s4m, 72 cases): a string, an ObjectId, a Long, a Double, a Decimal128, a boolean, a date, a
document, a binary, a UUID and the empty string; `{_id: null}`, a regular expression in either
spelling (`/^s/`, `{$regex: ...}`) and an operator document are refused, as is a second key beside
`_id`; an array as the value (`[1, 2]`, `[]`, `[2]`) selects nothing and raises nothing, and
`{_id: {}}` is exempt where `{_id: {$eq: {}}}` is refused (q7s2z 13 to 27). A `$match` that stands right after a `$sort` is
applied before it, so the sort reads only what the match keeps (q7s4l 32), and a `$limit` before
the `$sort` that keeps the document out leaves nothing to refuse (q7s4l 34, 35).

**Keys that read one array together** make one tuple per element, and a document sorts by the
tuple that comes first under the whole pattern with its directions, not by a minimum per key
(q7s4k (d): `a.x, a.y` over `{a: [{x: 1, y: 2}, {x: 3, y: 0}]}` is `(1, 2)`, `a.y, a.x` is
`(0, 3)`; (g): `a.0, a` over `{a: [0, 9]}` is `(0, 0)`). With at most one array among the keys,
each key is its own least element ascending and greatest descending, as before.

### `$replaceWith`

`{$replaceWith: "$address"}` is `{$replaceRoot: {newRoot: "$address"}}`
([ADR-263](decisions.md)): the expression's value becomes the document, and a value that
is not a document (including a missing field) is `400`, `$replaceRoot needs a document`.
`{$replaceWith: {$mergeObjects: [{country: "unknown"}, "$address"]}}` gives a document
default.

### `$unset`

`$addFields`/`$set`, `$project`/`$unset` and `$replaceRoot`/`$replaceWith` are also
the three stages an [update written as an array](query-language.md#pipeline-updates)
may use, which run them over each document it updates.

`{$unset: "secret"}` removes one field, `{$unset: ["a", "b.c", "items.price"]}` several;
it is `{$project: {a: 0, "b.c": 0, ...}}` ([ADR-263](decisions.md)), so a dotted path
removes the field in the embedded document and a path through an array removes it from
every element that has it. `_id` may be unset. A path that is not there is nothing to do.
Refused, `400`: an empty array, an element that is not a string, an empty path, a path
with an empty part or a part starting with `$`, the same path twice, and a path inside
another (`"a"` with `"a.b"`).

### `$sample`

```json
{ "$sample": { "size": 5 } }
```

returns `size` documents chosen at random from the input, each document at most once and
every set of `size` equally likely ([ADR-263](decisions.md)). `size` is a number: a double
**truncates toward zero** (`1.5` is `1`), a decimal **rounds half to even** (`2.5` is `2`),
**`0` and `NaN` answer no documents**, and a `size` over the input is the whole input. A
negative (`size argument to $sample must not be negative`), a value that is not a number
(`must be a number`), a missing `size` and any other key (there is no seed) are `400`.
**The answer is in a random order**, `size` over the input included, so `{$sample: {size:
<large>}}` shuffles, and a `$limit` after it picks at random.

`$sample` keeps a reservoir of `size` documents and takes the source a document at a time, so
**a collection of any size can be sampled**: what the reservoir keeps is charged to the
request's memory (`the reservoir of $sample`), not the input it reads. The random
source is the operating system's, seeded afresh for every run.

### `$redact`

```json
{ "$redact": { "$cond": { "if":   { "$gt": [ { "$size": { "$setIntersection": [ "$tags", ["STLW", "G"] ] } }, 0 ] },
                          "then": "$$DESCEND",
                          "else": "$$PRUNE" } } }
```

decides each document, and then each embedded document below it, by what the expression
answers ([ADR-263](decisions.md)). Fields are read from the level being decided (`$$CURRENT`),
and `$$ROOT` is always the top document.

| Answer | Effect |
|---|---|
| `$$KEEP` | The level is kept whole; nothing below it is looked at |
| `$$PRUNE` | The level is left out. At the top that drops the document |
| `$$DESCEND` | The level is kept; each document among its fields, and among the elements of its arrays (an array inside an array included), is decided in turn |

An array element that is not a document or an array is kept. A document pruned from an
array is dropped from it, leaving the array empty if that was all it held. **Any other
answer is `400`**: `$redact's expression must answer $$DESCEND, $$PRUNE or $$KEEP`.

The three names are variables **only inside a `$redact` expression**; anywhere else
(`$project`, `$match`'s `$expr`, ...) they are refused, `unsupported operator "$$PRUNE":
Use of undefined variable: PRUNE ($$DESCEND, $$PRUNE and $$KEEP are valid only inside a
$redact expression; ...)`, which starts with the reference's own words. Their values are the strings `"descend"`,
`"prune"` and `"keep"`, as in the reference, so an expression that answers one of those
strings has the same effect. `$$CLUSTER_TIME`, `$$USER_ROLES` and `$$SEARCH_META` are
**refused** everywhere, by name. `$cond` takes both its forms, the array
`[if, then, else]` and the named `{if, then, else}`.

### `$documents`

```
POST /v1/db/{db}/aggregate
{ "pipeline": [ { "$documents": [ { "sku": "a", "qty": 2 }, { "sku": "b", "qty": 5 } ] },
                { "$lookup": { "from": "prices", "localField": "sku", "foreignField": "sku", "as": "price" } } ] }
```

is the source of a pipeline that reads no collection first: the documents it gives, in
order, are the pipeline's input.

- **Its operand** is an array of documents, or an expression that gives one, evaluated
  once with no input document (`$$NOW`, `$range` and a `$map` over it are fine; a field
  path reads nothing). A value that is not an array, and an element that is not a
  document, are `400`. An empty array is a pipeline over nothing.
- **The documents of an array are expressions too**: a string that begins with `$` is a
  field path, so `{"p": "$5"}` reads the field `5` of no document and leaves `p` out, and
  `$$name` is a variable (an unknown one is `400`). Write a string that begins with `$` as
  `{"$literal": "$5"}`.
- **Where it may be**: first in a pipeline sent to the database route, and first in the
  sub-pipeline of a `$unionWith` with no `coll`. A database pipeline that does not begin
  with it is `400`, and so is `$documents` anywhere else: later in a pipeline, on the
  collection route, and anywhere inside a `$facet` or a `$lookup` sub-pipeline, at any
  depth, a `$unionWith` with no `coll` under one included (a `$lookup` without `from` is
  refused too; see the [deviations register](deviations.md)).
- **Bounded like a collection's read**: the documents are charged to the request's memory
  (`413`), as the documents read from a collection are.
- **Authorized on the database**: the route needs `read` on the database. Every
  collection a later stage reads (`$lookup`, `$graphLookup`, `$unionWith`) is in that
  database, so the `read` the route needs already covers it, and the check each stage
  makes, as on the collection route, never refuses here. A pipeline ending in `$merge` or `$out` writes
  under the same rules as on the collection route, and `explain: true` plans it.

### `$unionWith`

```json
{ "$unionWith": "archive" }
{ "$unionWith": { "coll": "archive", "pipeline": [ { "$match": { "year": { "$gte": 2020 } } } ] } }
```

outputs every input document, **then** the documents of `coll` in the pipeline's database,
run through `pipeline` if there is one ([ADR-263](decisions.md)). It has an answer when the
input is empty (the other collection's). A `coll` that does not exist reads as empty on a node with no peers; on a node in a cluster it is `404` with the retry hint `elsewhere`, since another member may have just created it. `$lookup` and `$graphLookup` follow the same rule (the [deviations register](deviations.md)).
The operand is a collection name or `{coll, pipeline}`. Without a `coll` it appends what its
`pipeline` gives, and that pipeline must begin with [`$documents`](#documents):
`{"$unionWith": {"pipeline": [{"$documents": [{"a": 1}]}]}}` appends `{a: 1}`. Neither
`coll` nor `pipeline`, another key, a `pipeline` that is not an array of stage documents and
an empty name are `400`, and so is the form without `coll` inside a `$facet` or a `$lookup`
sub-pipeline, at any depth.

- **Authorized separately**: `read` on the named collection, as for `$lookup`, checked
  before the collection is looked at, so a denied caller learns nothing about whether it
  exists (`403`). The plan (`explain`) is checked the same way.
- **The sub-pipeline** may use any stage but `$out`, `$merge` and `$vectorSearch` (`400`
  at parse, at any depth under it); a `$facet` (answering one document appended after the
  input, `{f: [...]}`; its own caps apply), a `$unionWith`, `$lookup` and `$graphLookup`
  in it are fine, a `$facet` inside that `$facet` is not. A `$lookup` `let` name is
  readable in it.
- **Bounded, and refused when over, never cut short.** The collection is read whole, in
  one walk, as a `$lookup`'s foreign collection is. A leading `$match` of the sub-pipeline
  is applied as it is read, so what it declines is not held. The documents that
  reach the sub-pipeline are charged to the request's memory
  ([The memory limit](#the-memory-limit)) as they are read, `413` at the first one over. The
  documents the stage **appends** (what it holds and answers) are also held to 16 MiB, `413`,
  at the document that passes it: a 20 MB collection that its sub-pipeline projects down to a
  few KB is answered. End the sub-pipeline with a `$project` or a `$limit` to answer less.
- **It may not read what the pipeline writes**: a `$unionWith` of the `$merge` or `$out`
  target, at any depth of sub-pipeline, is `400` before anything is read.
- Run inside a `$facet`, a `$lookup` sub-pipeline and another `$unionWith` like any stage.

### `$merge`

```json
[ { "$match": { "status": "paid" } },
  { "$group": { "_id": "$day", "total": { "$sum": "$amount" }, "n": { "$sum": 1 } } },
  { "$merge": { "into": "daily_sales", "on": "_id" } } ]
```

writes the pipeline's output into `daily_sales` instead of returning it ([ADR-255](decisions.md)):
a rollup that can be run again. The spec is `{into, on, whenMatched, whenNotMatched}`:

| Field | Values |
|---|---|
| `into` | A collection name in the pipeline's database, or `{db, coll}` for one in another. **Required** |
| `on` | `"_id"`, or left out. Nothing else (below) |
| `whenMatched` | What a document does when a stored one has its `_id`. `"merge"` (the default): the incoming document's top-level fields are laid over the stored one, fields only the stored one has are kept, the others overwritten. `"replace"`: the stored document is replaced whole, its `_id` kept. `"keepExisting"`: the stored document is left alone |
| `whenNotMatched` | `"insert"` (the default), or `"discard"`: the document is dropped |

A document with no `_id` (a `$project` took it out) cannot match, so it is inserted
with a generated `_id`, or discarded. Two output documents with one `_id` are applied
in order: the second sees the first. The answer carries counts and **no documents**:

```json
{ "documents": [], "count": 0,
  "merge": { "matched": 1, "inserted": 1, "replaced": 0, "merged": 1, "kept": 0,
             "discarded": 0, "commits": 1 } }
```

The counts are the decisions taken, so `matched` is always `replaced + merged + kept`;
a `merge` over a stored document that already held those values is counted `merged`
and writes nothing. `commits` is the write transactions that committed something.

- **The key is `_id`, and only `_id`.** `on` as another field, or as an array (an
  array of `["_id"]` too), is `400` with the reason: a match on another key is a read
  then a write, no uniqueness is enforced across members, and two members running the
  same `$merge` at the same time would each find no match and each insert. `_id` is
  the key the store keeps one document per.
- **Refused, `400`, each naming what and why**: `whenMatched: "fail"` and
  `whenNotMatched: "fail"` (neither can be checked across members), a pipeline-form
  `whenMatched` (an array), and `let` (it only serves the pipeline form).
- **Last stage only.** In any other position, and inside a `$facet` or a `$lookup`
  sub-pipeline, it is `400` at parse.
- **It may not write a collection the pipeline reads**: the source, and every
  `$lookup`, `$graphLookup` and `$unionWith` collection, nested sub-pipelines and `$facet`
  branches included, compared by database and collection. `400`, before anything is read. A
  pipeline that reads what it writes has no answer, because every stage reads storage
  when it runs.
- **Permissions.** `read` on the source and on every collection it joins, as for any
  aggregation, **and `write` on the target**. A target in another database (`{db,
  coll}`) needs `write` there; a grant on the same name in the pipeline's database is
  not one. **A target that does not exist is created, which needs `ddl` on it as well**:
  an insert never creates a collection, and `write` is not a grant to shape the data.
  Neither is checked after the pipeline has run: a refused request has read and written
  nothing, and a refused creation leaves nothing behind.
- **The output's `_id` must be one a document can have**: an ObjectId, string,
  integer, binary or finite decimal. Any other type, `null` (the `_id` of a `$group`
  on a key some documents lack), a document (a compound `$group` key), an array and
  a double included, is `400`. Build a compound key with `$concat` first. Every `_id`
  of the output is checked, in both stages, before the target is created and before
  the first chunk is written, so a refused output writes nothing and creates nothing.
  (A string or binary `_id` over the size cap is refused in the same place.) A replacing
  `$out` makes its hidden stage before it reads, so one refused here has made that stage
  and abandons it: it leaves the stage's creation and its abandon in the oplog, and the
  target and its name are untouched.
- **The output is checked against the target's indexes before anything is written.**
  A document that an index of the target cannot key (parallel arrays in a compound
  index, or more than 1,000 index keys) is `400` with the message a client
  write of it gets, naming the index, the `_id` and the document's place in the output,
  and the request writes nothing; a target that does not exist yet has no index, so a
  refusal never leaves one created. It covers what is stored as it stands: every
  document of `$out`, and of a `$merge` the documents inserted because the target holds
  none with their `_id` and, under `whenMatched: "replace"`, the matched ones. A matched
  document under `merge` is stored as the stored document with the incoming fields laid
  over it, which only the write knows, so the write checks it, and a refusal there can
  come after earlier chunks committed (`partially_applied`). A document the stage never
  writes (kept, or unmatched under `whenNotMatched: "discard"`) is not checked.
- **It is the ordinary write path.** Each document is an ordinary insert or replace
  inside a write transaction: the unique and other indexes, the document and `_id` size
  caps, the oplog, change streams, webhooks, expiry and replication see the same writes
  a client's would. A document that violates a unique index is refused the way an
  insert is (`409 unique_violation`).
- **Not atomic.** The documents are written in transactions of at most
  `storage.multi_chunk_docs` (default 1,000), or fewer where they are large, as a
  `multi: true` update is, and the
  writer is released between them. A failure aborts the chunk it is in and **leaves
  the earlier chunks written, published and replicating**; the answer is then
  `500 partially_applied`, whose `applied` holds the counts of what landed and
  `cause` why it stopped. A failure in the first chunk writes nothing and is the
  plain error (a `409` for a unique violation, `413` for a document over the cap).
  Run it again: a `$merge` that is idempotent for its documents (`merge`, `replace`,
  `keepExisting`) lands the rest when every output document carries its `_id`; a
  document without one is given a new ObjectId each time it is inserted.
- **The pipeline's output obeys the request's memory limit**
  ([The memory limit](#the-memory-limit)), however many documents it is; what is written
  obeys the stored document's caps.
- **`explain: true` plans it and writes nothing**: the stage is listed with
  `runs: "write"`, `into`, `on` and the modes, and the target is not created. It
  applies a run's refusals (a target the pipeline reads, a pipeline that does not
  parse) and needs the grants a run needs, `write` and `ddl` on the target included.

### `$out`

```json
[ { "$match": { "year": 2026 } },
  { "$out": "orders_2026" } ]
```

writes the pipeline's output into `orders_2026`, or into `{db, coll}` of another
database ([ADR-255](decisions.md), [ADR-272](decisions.md)).

- **New or empty target (insert-only).** When this member holds the target as missing
  or empty (including one emptied by deletes), `$out` creates it if missing and inserts
  in chunks of `storage.multi_chunk_docs`, or fewer documents where they are large
  (not atomic). The pipeline may not read its
  own target (`400`). Across members the target can already hold documents, and an `_id`
  written elsewhere meets the output by last-writer-wins ([ADR-006](decisions.md)).
- **Populated target (replacing `$out`).** When this member holds at least one live
  document in the target, `$out` stages the output into a hidden physical collection
  inheriting the target's merge policy, conflict settings, validator, and indexes, then
  binds the logical name to the stage in one replicated register event (`BindCollection`).
  On each member the swap is atomic: readers see either the whole old collection or the
  whole new one. Because it writes only to the hidden stage, a replacing `$out` **may
  read its own target** (as its source or through `$lookup`, `$graphLookup`, or
  `$unionWith`). A populated target with a vector configuration is refused (`400`). If
  the target is dropped, created, or has its options or indexes changed while the stage
  is built, the stage is abandoned and the request answers `409 out_target_changed`
  (`retry: "no"`); a concurrent replacing `$out` succeeds and the later binding wins. If
  this member's logical clock is ahead of what the cluster will accept, it fails closed
  with `503 clock_ahead`.

Last stage only, never inside a `$facet` or a `$lookup` sub-pipeline, `write` on the
target (and `ddl` when creating a missing target). The answer is
`{"documents": [], "count": 0, "out": {"inserted": 2, "commits": 1}}`; on a clustered
member a replacing `$out` also carries a top-level `confirmation` object (`confirmed`,
`refused`, `pending`) reporting how live peers took the binding (a pending peer never
stops the local bind).

Two output documents with one `_id` are refused **before anything is written**
(`409 duplicate_key`, as a bulk insert refuses them, and the target is not
created). For an insert-only `$out`, a writer that slips in between the check and
the write can cause a `409` in the first chunk or `partially_applied` after it; for a
replacing `$out`, a validation, unique-index, size, or deadline failure during staging
abandons the hidden stage and leaves the live target untouched. The `timeseries` form,
`{db, coll, timeseries: ...}`, is refused by name.

### Names and paths a stage refuses

A stage that takes a field name or a field path refuses one that is no path, `400`, at parse,
as the reference does (q7s4d, q7s4a: 22 cases). Before, each was applied, and a pipeline update
stored the result.

- A `$project`, `$addFields` or `$set` name that is empty (`""`), ends in a `.` (`"a."`), has an
  empty segment (`"a..b"`, `".a"`) or a segment that starts with `$` (`"$a"`, `"a.$b"`); a `$sort`
  key of any of those. A segment that is exactly `$` or `$ref` is a name, as it is in a find
  projection.
- A field path written as an expression (`"$"`, `"$a."`, `"$.a"`, `"$a..b"`), in every stage
  and operator that reads one. An empty segment and a `$`-led segment inside it are UNRECORDED in an
  expression; they are refused as a projection name is.
- `$project {}` and `$sort {}`. A find's empty projection and empty sort are no change.
- `$set` or `$addFields` naming a path and one inside it (`{a: 1, "a.b": 2}`), which wrote one
  or the other by the order they were written in. `$project` is unchanged: of two such paths the
  shorter one wins.
- A `$group` output name with a `.` or a leading `$`; a `$count` name with a `.` or a leading
  `$`. A `$bucket` or `$bucketAuto` output name is UNRECORDED and is not refused.

### `$project`

The flags are `find`'s projection, rule for rule — one implementation serves
both — so **a path through an array keeps the array and reduces every
element** ([Query language](query-language.md#sort-and-projection)):

```json
// Stored: { "_id": 7, "p": [ { "_id": 1, "name": "a" }, 5, { "_id": 2, "name": "b" } ] }

{ "$project": { "p._id": 1 } }
// { "_id": 7, "p": [ { "_id": 1 }, { "_id": 2 } ] }

{ "$project": { "p.name": 0 } }
// { "_id": 7, "p": [ { "_id": 1 }, 5, { "_id": 2 } ] }

{ "$project": { "p._id": 1, "count": { "$size": "$p" } } }
// { "_id": 7, "p": [ { "_id": 1 }, { "_id": 2 } ], "count": 3 }
```

A computed field reads the input document, not the projection's output, and
is written after the flags are applied.

**A document with no operator is its dotted spelling.** In `$project`, `$addFields` and
`$set`, `{o: {z: 1}}` is `{"o.z": 1}` (q7s4g:1 and 7, 31 and 35): the stage merges it into
the sub-document already there, two and three levels nest the same way, a dotted key of the
same parent sits beside it in either order, and the leaves are written in the order they are
given. In `$project` a `1` or `true` leaf includes, a `0` or `false` leaf excludes and any
other leaf is computed. An empty document as a value is refused (`$addFields`/`$set`: "an
empty object is not a valid value"; `$project`: "an empty sub-projection is not a valid
value"), and so is a path that is a prefix of another (`{a: 1, "a.b": 2}`).

**Every segment of a written path is a field name**, a run of digits included, and the write
goes into **every element of an array** on the way (q7s4g:61 to 84). A document is entered,
an existing field keeps its place and a new one is appended; an array is entered element by
element, a nested array too, and an empty array stays `[]`; a scalar, a null or a missing
value before the last segment is replaced by a new document, so a scalar element of an
array becomes one. `{"arr.0": 9}` over `arr: [1, 2]` is `arr: [{"0": 9}, {"0": 9}]`, over
`arr: 5` it is `arr: {"0": 9}`, and `{"arr.p": 9}` over `[{"p": 1}, 5]` is
`[{"p": 9}, {"p": 9}]`. `$$REMOVE` as a leaf takes the field out and still makes a document
of each parent it passes (`{o: {z: "$$REMOVE"}}` over `o: 5` is `o: {}`). Beside a computed
leaf of `$project`, a scalar element of the array it is written into is kept, as an empty
document that receives the field (q7s4g:33, 34).

**A pipeline update stores exactly what the stage answers** (q7s4g:40 to 56, 85 to 96), so
`[{$set: {address: {city: "X"}}}]` merges `city` into the stored `address`, and `"items.0"`
writes a field named `0` into every element of `items`. The update operators keep their own
rule for a digit (a position), which is [Update operators](query-language.md#update-operators)'.

### `$unwind`

```json
{ "$unwind": "$tags" }
{ "$unwind": { "path": "$tags", "preserveNullAndEmptyArrays": true, "includeArrayIndex": "i" } }
```

The shorthand string form takes only a path. The document form takes:

| Key | Default | Meaning |
|---|---|---|
| `path` | required | The field to expand, `"$"`-prefixed |
| `preserveNullAndEmptyArrays` | `false` | Keep a document whose path is missing, `null` or an empty array, as one row with the path unset, instead of dropping it. Wrong-typed is a `400`, not read as `false` |
| `includeArrayIndex` | none | The name of a field to hold the position of the element that produced each row, or `null` on a row that was not produced by fanning one out. Cannot begin with `$` (this language cannot read such a field back) or name `path` itself (it would overwrite the unwound element) |

**`path` is read as field names only** (q7s4i 316, 317, 392, 411): every segment is a name, a
run of digits included, and a path that meets an **array before its last segment is
missing**. It is never read as a position, never traversed and never refused. `$unwind:
"$items.sku"` over `items: [{sku: "a"}, {sku: "b"}]` drops the document, and with
`preserveNullAndEmptyArrays` keeps it unchanged; `$unwind: "$a.0.b"` over `a: [{b: [1, 2]}]`
does the same, where it used to read `0` as a position and unwind `b`. A path through
documents only unwinds as before. (Until this release a path that crossed an array by a name
was a `400` for every such document, and a path with a position unwound it.)

What is found at `path` decides what happens:

| Value at `path` | Without `preserveNullAndEmptyArrays` | With it |
|---|---|---|
| A non-empty array | One row per element, `path` set to that element | Same |
| Missing or `[]` | Dropped | Kept once, `path` unset (removed) |
| `null` | Dropped | Kept once, as the `null` it is (q7s4a:233, 235, 237) |
| Any other scalar | One row, unchanged — the value unwinds to itself | Same |

`includeArrayIndex` is `null` on every row in the second and third cases: a
row that was not produced by an array element has no index to report.

### `$setWindowFields`

```json
{ "$setWindowFields": {
    "partitionBy": "$state",
    "sortBy": { "day": 1 },
    "output": {
      "running":  { "$sum": "$qty", "window": { "documents": ["unbounded", "current"] } },
      "average":  { "$avg": "$qty", "window": { "range": [-7, 0], "unit": "day" } },
      "rank":     { "$rank": {} },
      "yesterday": { "$shift": { "output": "$qty", "by": -1, "default": 0 } }
    } } }
```

([ADR-264](decisions.md#adr-264--setwindowfields-densify-and-fill).) The input is split into
**partitions** by `partitionBy` (an expression, compared as `$group` compares keys: `1` and `1.0` are
one partition, `null` and a missing field are one; absent, `null` or a constant is one partition; a
value that is an array is `400`), each partition is sorted by `sortBy` (the `$sort` language, `1` and
`-1` only; `{}` is no sort), and each `output` field is computed for every document from its
**window**. Outputs are computed from the documents as they arrived, so one output cannot read another
of the same stage. A field name may be a dotted path, written as `$addFields` writes it.

**The order of the answer.** Documents leave partition by partition, the **partitions in ascending
order of the value of `partitionBy`** in the [canonical order](key-encoding.md#type-ordering) (null
and missing first, then numbers, strings, documents, booleans, dates), and within a partition in
`sortBy` order (arrival order when there is no `sortBy`). That is the reference's order.

**Windows.** `window` is `{documents: [lo, hi]}` or `{range: [lo, hi]}` (with `unit` for dates), and
`{}` is the whole partition. Each bound is `"unbounded"`, `"current"` or a number, the lower not above
the upper (`400`).

| Window | Counts | Number |
|---|---|---|
| `documents` | positions around the current document in the sorted partition, clipped at its ends | a whole number that fits 32 bits; `-1` is the one before |
| `range` | distance in the one `sortBy` field | any number, `±Infinity` meaning unbounded; with `unit`, a whole number of it that fits 32 bits |

- A `documents` window needs a `sortBy`, except `["unbounded", "unbounded"]`, which is the whole
  partition (`400` otherwise). `sortBy: {}` counts as one: it is no sort, and the positions are those of
  arrival, as the reference accepts it.
- A `range` window needs a `sortBy` of **exactly one ascending field**, whose value is a number in every
  document, or a date in every document with a `unit` (`year`, `quarter`, `month`, `week`, `day`, `hour`,
  `minute`, `second`, `millisecond`). A descending `sortBy` is `400`, as the reference refuses it. A
  document whose sort value is missing, null, an array or of another type is `400`.
- In a `range` window a **numeric bound takes in every document tied** at that distance, and
  **`"current"` is the current document itself**: with days 1, 1, 2, 2, 3, `[0, 0]` takes both of day 1
  for each of them, and `["current", "current"]` takes only the one. `["unbounded", "current"]` is the
  documents up to and including this one, the tied ones after it left out.
- A month, quarter or year is a calendar step, clamped to the end of a shorter month (one month before
  31 March is 28 February); the others are lengths of time; all in UTC.
- With no `window`, an accumulator's window is the whole partition.

**Operators.**

| Operator | Window | Answer |
|---|---|---|
| `$sum`, `$avg`, `$min`, `$max`, `$count` (`{}`), `$push`, `$addToSet`, `$first`, `$last`, `$stdDevPop`, `$stdDevSamp`, `$top`, `$bottom`, `$topN`, `$bottomN`, `$firstN`, `$lastN`, `$maxN`, `$minN` | optional, default the whole partition | what the same [accumulator](#accumulators) answers over the documents of the window; an empty window answers what an empty group does (`0` for `$sum` and `$count`, `[]` for `$push`, `null` for the rest). `$push` and `$addToSet` skip a missing value; `$first` and `$last` of a missing value **leave the field out**; `$max` of equal values keeps the last and `$min` the first. A deviation of one value is an integer `0` |
| `$covariancePop`, `$covarianceSamp` `[x, y]` | optional | the covariance of the pairs of the window; a pair with a member that is not a number is skipped, one value is `0` (population, a double) or `null` (sample), none is `null` |
| `$rank`, `$denseRank`, `$documentNumber` (`{}`) | none | an int: the rank with gaps after ties (`1, 2, 2, 4`), without (`1, 2, 2, 3`), the position (`1, 2, 3, 4`; ties in arrival order). Documents tie when the one `sortBy` value is the same (a missing value is not a null one). Need a `sortBy` of **exactly one field** |
| `$shift` `{output, by, default}` | none | `output` evaluated on the document `by` places after the current one (`-1` before) in the partition, or `default` (a constant; `null` if absent) beyond its ends; a document with no value leaves the field out. `by` is a whole number that fits 32 bits. Needs `sortBy`, and `sortBy: {}` is one (the documents are taken in the order they arrive) |
| `$derivative` `{input, unit}` | **required** | the slope between the first and the last document of the window: a double, `null` if the window has one document or the two sort values are equal. A date `sortBy` takes `unit` (`week` to `millisecond`) for the time axis, milliseconds if absent; a numeric `sortBy` refuses it |
| `$integral` `{input, unit}` | **required** | the trapezoid-rule area under `input` over the window, summed exactly: a double; over a number line, an integer `0` for fewer than two documents (a double `0.0` over dates) |
| `$expMovingAvg` `{input, N}` or `{input, alpha}` | none | the exponentially weighted mean to the current document, `alpha = 2/(N+1)`, worked in `Decimal128` to 34 digits as `x * alpha + (1 - alpha) * previous` and answered as the nearest double (a double read as a decimal is rounded to 15 digits, as the reference reads it), so `N: 2` over `[1, 2]` is `1.6666666666666667`; exactly one of `N` (a whole number, at least 1) and `alpha` (above 0, below 1). `sortBy: {}` is accepted and the documents are taken in the order they arrive. A document whose input is not a number answers the average it has (`null` before the first number) and does not move it |
| `$locf` `<expression>`, `$linearFill` `<expression>` | none | `$locf`: the last non-null value so far (`null` before one), **in arrival order when there is no `sortBy`**. `$linearFill`: for a null or missing value, the straight line between the nearest non-null values on each side by the one numeric or date `sortBy` field (`null` outside them); `400` if two documents have the same sort value; a `Decimal128` end interpolates in decimal. Both are what [`$fill`](#fill) runs |

`$derivative` and `$integral` need a `sortBy` of one field that is numeric or a date in every
document, and a numeric `input` in every document of the window (`400` on anything else, `null` and
missing included).

**Not operators:** `$mergeObjects` is not a window operator (the reference refuses it too). A key the
stage does not define, two operators in one output, an operator that is not a window operator, an
operator given a `window` it does not take, an operator that needs a `sortBy` without one, a bound that
is not a bound: all `400`, naming it.

**Cost.** Both ends of a window only move forward, so every operator keeps a state that takes a document
in once and out once, and no window is rebuilt: `$sum` and `$avg` keep an exact integer total, an exact
sum of the doubles (a 68-digit integer accumulator, so a sum may pass the largest double and come back, and is rounded once when read) and, once a `Decimal128` has been seen, an exact decimal total, with
counts of NaN and the infinities; `$min` and `$max` a monotone deque; `$push`, `$firstN`, `$lastN` a
queue; `$addToSet`, `$top` and its family, `$maxN` and `$minN` an ordered set, O(log w) a step;
`$stdDevPop`, `$stdDevSamp` and the covariances running moments about the first value, over finite
values only, with the non-finite ones counted and the state rebuilt from the window every so many
removals (at once for a window of 16 or fewer) to bound the drift of subtracting. What an answer costs is
what it holds: a `$push` over a window of `w` documents is an array of `w`. The stage holds every
document of its input, every sort key it takes and every value it adds against **the request's memory
budget** (`aggregate.memory_limit_bytes`, derived from the container's memory; see [The memory limit](#the-memory-limit)), shared with everything
else the request holds,
refused `413 answer_too_large` as soon as the running total passes it (a cumulative `$push` whose output is quadratic is
refused while it is built). Inside a `$facet` and a `$lookup` sub-pipeline like any stage.

### `$densify`

```json
{ "$densify": { "field": "ts", "partitionByFields": ["sensor"],
                "range": { "step": 1, "unit": "hour", "bounds": "full" } } }
```

([ADR-264](decisions.md#adr-264--setwindowfields-densify-and-fill).) Generates a document wherever a
numeric or date `field` has a gap of more than `step`. A generated document holds the
`partitionByFields` and then `field`, **and nothing else**.

- The range has a start, and from it a **grid**: the start, then the step added to the point before, and
  so on. A document is generated at every grid point of the range that no document of the partition is at;
  a document off the grid does not move it. The grid is built by adding, so a date stepped by months from
  the 31st drifts: 31 Jan, 28 Feb, 28 Mar, 28 Apr, as the reference does, and a fractional step adds up as
  doubles add.
- `bounds`: `"full"` starts every partition at the lowest value of the **whole input** and ends it at the
  highest (included); `"partition"` (needs `partitionByFields`) at each partition's own; `[lo, hi]` from
  `lo` **included** to `hi` **excluded** (`[lo, lo]` is `lo`), with documents outside it passed through.
- `unit` is required for dates and refused for numbers; with a `unit` the step is a whole number of it.
  `step` is above zero. A generated number is of the type the start has added to the step: an int while
  both are ints and it fits, a long if the step is a long or the start is, a double otherwise. With explicit
  bounds the two bounds and the step are one numeric type (int, long or double), or `400`.
- A document whose `field` is **missing or null is passed through**, ahead of all the others in the
  order it arrived. A `field` that is a string, an array or another type is `400`, as is a field that is a
  number in one document and a date in another; so are a `Decimal128` field or step (not built), a
  `partitionByFields` entry that is `field` or begins with `$`, and a key the stage does not define. A field
  named twice in `partitionByFields` is one field.
- **Order**: with `"full"`, one sequence in ascending order of `field`, the partitions interleaved (before
  each document, the grid points of its partition below it), then the rest of each partition's grid, partition
  by partition in ascending order of the partition values (the reference ends in a hash order). With
  `"partition"` and `[lo, hi]`, partition by partition in ascending order of the partition values (null
  before a missing field), each in ascending order of `field`. Documents of one value keep the order they
  arrived in.
- **Limits**: the documents the range would generate are counted **before any is made**, and what they
  would take is held, with the input, to the request's memory (`413`, naming the stage): there is no limit
  on their number (the reference refuses more than 500,000 generated). A range of a billion points over a
  few small documents is refused at once, with nothing built. A step too small to move the grid is `400`.

### `$fill`

```json
{ "$fill": { "partitionByFields": ["sensor"], "sortBy": { "ts": 1 },
             "output": { "temp": { "method": "linear" }, "status": { "method": "locf" },
                         "unit": { "value": "C" } } } }
```

([ADR-264](decisions.md#adr-264--setwindowfields-densify-and-fill).) Each `output` field is
`{value: <expression>}` or `{method: "locf" | "linear"}`; at most one of `partitionBy` (an **object**
expression, as the reference needs) and `partitionByFields` (field paths).

- `value` replaces a field that is **null or missing** with the expression, evaluated on the document.
  Values are read from the document as the `method` fields left it, all before any is written.
- `locf` carries the last non-null value forward within the partition, **in arrival order when there is no
  `sortBy`**; `linear` interpolates between the nearest non-null numbers on either side by the position in
  the one `sortBy` field (a number or a date; `400` for two documents with the same value, or for a value
  that is not a number; a `Decimal128` end interpolates in decimal). Leading and trailing gaps stay `null`.
  `linear` needs `sortBy` of exactly one field; `sortBy: {}` is no sort.
- A `value` that **reaches nothing** (a field path to a field the document lacks, or `$$REMOVE`) fills
  nothing: a **missing** field stays missing, and a field that holds an explicit **`null` is removed**, as
  the reference does.
- With `partitionByFields`, a document that **lacks** a partition field is in a different partition from
  one that holds `null` there, and the missing partition leaves **first**, then the null one (the
  reference's order). [`$densify`](#densify) keeps `null` first.
- Methods run as a [`$setWindowFields`](#setwindowfields) with `$locf` and `$linearFill`: the documents
  leave partition by partition, the partitions in ascending order of their values, each sorted. A `$fill`
  with only `value` fields buffers nothing and **keeps the order of its input**.
- A field of neither kind, both kinds in one field, an unknown method or key, are `400`.

### Accumulators

`$sum`, `$avg`, `$min`, `$max`, `$first`, `$last`, `$push`, `$addToSet`, `$mergeObjects`,
`$count`, `$stdDevPop`, `$stdDevSamp`, `$top`, `$bottom`, `$topN`, `$bottomN`, `$firstN`, `$lastN`,
`$maxN`, `$minN`. The last group is described [below](#the-remaining-accumulators).

```json
[ { "$match":  { "status": "shipped" } },
  { "$group":  { "_id": "$city",
                 "revenue": { "$sum": "$total" },
                 "orders":  { "$sum": 1 },
                 "biggest": { "$max": "$total" } } },
  { "$sort":   { "revenue": -1 } },
  { "$limit":  10 } ]
```

`{"_id": null}` groups everything into one bucket.

**A missing field is `null` to every accumulator but `$push` and `$addToSet`**,
which skip it — a missing field is null everywhere else in this language — so
what each one does with `null` is also what it does with a field half the
collection lacks. That is where they differ, and the differences are the ones a report gets
wrong quietly:

| | Over non-numeric values | Over `null` and missing | When nothing was usable |
|---|---|---|---|
| `$sum` | **Ignored** — a string, a bool, an array, a document contributes nothing. A field holding `42` on some documents and `"42"` on others sums only the first kind. **A group that holds a `Decimal128` is summed exactly** ([Decimal128 arithmetic](#decimal128-arithmetic)): a `Decimal128`, rounded once to 34 digits, the same bytes in any document order; an array or a document holding one is ignored like any other | Ignored | `0` |
| `$avg` | Ignored, in the numerator **and** the count — a field present on half the documents gives the mean of that half, not half the mean. **A group that holds a `Decimal128` is averaged exactly**: the exact sum divided by the count of numeric values, rounded once | Ignored | `null` |
| `$min` `$max` | **Compared**, across types, in the [canonical order](key-encoding.md#type-ordering) — numbers below strings below documents below arrays below binary below ObjectIds below bools below dates | **Skipped**, both of them | `null` |
| `$first` `$last` | Taken as they are | Taken as they are — `null` is a value here | — every group has a first and a last |
| `$push` `$addToSet` | Taken as they are | An explicit `null` is appended (`$addToSet` keeps one of them, and `undefined` is that same member); **a missing field is skipped**, as the reference skips it | — nothing is unusable |

**`$sum` of integers is typed by its exact total and by whether a long was added, as the
reference types it.** `{$sum: 1}` counts as an `Int32` and widens to an `Int64` past
2^31-1. A sum of `Int32`s is an `Int32` while the exact total fits one and an `Int64`
past that. A sum that added an `Int64` is an `Int64` whatever the total (the longs
`1` and `2` sum to the long `3`; `{$sum: NumberLong(1)}` counts as a long). A total
past `Int64`, or any double, is a double, and the total is exact, so the order of the
values cannot change the answer (`[LMAX, 1, -1]` is the long `LMAX` either way). **A
`$setWindowFields` `$sum` follows the same rule** over a cumulative or whole-partition window,
and over a sliding window is typed by what the window holds now: any long in it makes a
long, any double a double, ints alone the narrowest width that holds the total. (The
reference types a sliding sum by its history, so `[LMAX, 1, 2]` over `[-1, 0]` is a long,
a double, then the `Int32` `3`; see [deviations](deviations.md).)
[ADR-268](decisions.md#adr-268--integer-results-keep-the-references-width).
See [the width table](#integer-result-widths).

`$first` evaluates its expression for the first document of a group only, and
`$last` fails only when the last document's value cannot be evaluated: an
earlier document's value is not part of the answer, so its failure is not
either ([ADR-211](decisions.md)).

Two consequences worth spelling out. **`$sum` and `$avg` disagree about a
group with nothing to work on**: `0` against `null`, because a total of
nothing is zero and a mean of nothing is not a number — so a `$sum` reading
`0` cannot be told apart from a genuine total of zero, where `$avg` says
plainly that it had nothing. And **`$min`/`$max` over a mixed-type field
answer across types rather than refusing**, so the maximum of a field holding
integers, strings, arrays and booleans is a boolean — the highest rank in the
order, not the largest number. Neither is a bug to work around; both are
reasons to `$match` the type you mean first, or to `$group` after a
`{"$type": …}` filter.

Both of those are about a group that **exists** and had nothing usable in it.
A `$group` whose whole input is empty has no group to report at all — not a
bucket holding `0`, no bucket — while a `$count` over the same input still
answers one document holding `0`. See [Stages](#stages).

`$sum` **stays integral** while every value it has seen is an integer,
promoting to a double only when a double arrives or an `i64` sum would
overflow. `$avg` is a double whenever it has an answer at all — it never
returns an integer, and the one thing it returns that is not a double is the
`null` above. `$addToSet` identifies its members the way `$group` identifies a bucket
([ADR-186](decisions.md#adr-186--a-sets-members-are-identified-the-way-group-identifies-a-bucket)),
keeping the first of each in input order: `5`, `5.0`, `{"$numberLong": "5"}`
and `{"$numberDecimal": "5.00"}` are one member, every `NaN` (a decimal one
too) is one, every zero (`0.0`, `-0.0`, a decimal zero of any exponent) is one,
and `null` and `undefined` are one. `0.1` the decimal and `0.1` the double are
two members: they are different numbers. Two documents are one member only with
their keys in the same order, and a decimal nested in a document or array is
identified by its value as any nested number is. `$group` buckets by the same
identity, and a bucket's `_id` is the first member seen: `$group` over
`[Decimal128("1.00"), 1]` reports `_id: Decimal128("1.00")`. `$max` and `$min`
rank a decimal by its value: over `[Decimal128("1.5"), 5]`, `$max` is `5`.

---

## Expressions

Anywhere a value is computed — a `$project` field, `$addFields`, `$replaceRoot`,
a `$group` key, an accumulator's argument — takes an **expression**, not just a
field path.

| Group | Operators |
|---|---|
| Arithmetic | `$add` `$subtract` `$multiply` `$divide` `$mod` |
| Math | `$abs` `$ceil` `$floor` `$round` `$trunc` `$pow` `$sqrt` `$exp` `$ln` `$log10` — see [Math](#math) |
| Trigonometry and logarithms | `$sin` `$cos` `$tan` `$asin` `$acos` `$atan` `$atan2` `$sinh` `$cosh` `$tanh` `$asinh` `$acosh` `$atanh` `$degreesToRadians` `$radiansToDegrees` `$log` — see [Trigonometry and logarithms](#trigonometry-and-logarithms) |
| Totals and extremes | `$sum` `$avg` `$min` `$max` — over an array or a list of operands; see [Totals and extremes](#totals-and-extremes) |
| Sizes and timestamps | `$binarySize` `$bsonSize` `$tsSecond` `$tsIncrement` — see [Sizes and timestamps](#sizes-and-timestamps) |
| Random | `$rand` — see [Random numbers and `$sampleRate`](#random-numbers-and-samplerate) |
| Strings | `$concat` `$toUpper` `$toLower` `$substr` (`$substrCP`) `$split` `$strLenCP` — and, see [Strings](#strings): `$trim` `$ltrim` `$rtrim` `$indexOfCP` `$indexOfBytes` `$regexMatch` `$regexFind` `$regexFindAll` `$replaceOne` `$replaceAll` `$strcasecmp` `$strLenBytes` `$substrBytes` |
| Conditional | `$cond` (both `[if, then, else]` and `{if, then, else}`) `$ifNull` `$switch` |
| Comparison | `$eq` `$ne` `$gt` `$gte` `$lt` `$lte` `$cmp` |
| Boolean | `$and` `$or` `$not` |
| Dates | `$year` `$month` `$dayOfMonth` `$hour` `$minute` `$second` `$millisecond` `$dayOfWeek` `$dayOfYear` `$week` `$isoWeek` `$isoWeekYear` `$isoDayOfWeek` `$dateToString` `$dateFromString` `$dateFromParts` `$dateToParts` `$dateAdd` `$dateSubtract` `$dateDiff` `$dateTrunc` — each takes a `timezone`; see [Dates and time zones](#dates-and-time-zones) |
| Arrays | `$size` `$arrayElemAt` `$first` `$last` `$slice` `$concatArrays` `$in` `$indexOfArray` `$isArray` `$reverseArray` `$range` `$sortArray` `$zip` |
| Sets | `$setUnion` `$setIntersection` `$setDifference` `$setEquals` `$setIsSubset` `$anyElementTrue` `$allElementsTrue` |
| Documents | `$objectToArray` `$arrayToObject` `$mergeObjects` `$getField` `$setField` `$unsetField` — see [Documents as pairs](#documents-as-pairs) and [Getting, setting and merging fields](#getting-setting-and-merging-fields) |
| Types | `$type` `$isNumber` — see [Types](#types) |
| Iteration | `$filter` `$map` `$reduce` — each binds a variable per element |
| Variables | `$$ROOT` `$$CURRENT` `$$NOW` `$$REMOVE` `$let` |
| Type conversion | `$convert` `$toString` `$toInt` `$toLong` `$toDouble` `$toDecimal` `$toBool` `$toDate` `$toObjectId` |
| Escape | `$literal` |

```json
[ { "$addFields": {
      "value": { "$multiply": ["$qty", "$price"] },
      "label": { "$toUpper": "$city" },
      "band":  { "$cond": [ { "$gte": ["$qty", 10] }, "bulk", "single" ] },
      "month": { "$dateToString": { "date": "$placed", "format": "%Y-%m" } } } },
  { "$group": { "_id": "$month", "revenue": { "$sum": "$value" } } } ]
```

**The named-argument operators are closed the same way stage operands are**
(see [Stages](#stages)): `$filter`, `$map`, `$reduce`, `$let`, `$convert`,
`$switch` (and each of its branches) and `$dateToString` refuse a key they do
not define — `{"input": "$items", "condition": …}` inside `$filter` is a
`400` naming `condition`, not a silently unfiltered array. **That holds for
all of them, on purpose** ([ADR-217](decisions.md#adr-217--the-refusals-and-differences-ruled-to-stay-are-recorded-as-a-set)): a pipeline carrying an extra key
is refused, and the message names the key to drop. A refused typo is better
than an answer that is wrong without a sign. (See [Deviations](deviations.md)
for a pipeline ported from elsewhere.)


#### The remaining accumulators

([ADR-262](decisions.md#adr-262--the-remaining-group-accumulators).) All work in `$group`, `$bucket` and `$bucketAuto`.

| Accumulator | Argument | Answer |
|---|---|---|
| `$count` | `{}` | The number of documents in the group, every document counted: an int, a long past 2^31-1 |
| `$stdDevPop`, `$stdDevSamp` | an expression | A **double**. Only ints, longs, doubles and decimals are counted (a decimal is converted to a double); everything else, `null` and missing included, is ignored. `null` when nothing was counted, and for `$stdDevSamp` when only one value was. One value gives `0` for `$stdDevPop`. Computed with Welford's update, so `1e9 + 4, 1e9 + 7, ...` keeps its spread |
| `$top`, `$bottom` | `{sortBy, output}` | The `output` of the first / last row in `sortBy` order |
| `$topN`, `$bottomN` | `{n, sortBy, output}` | An array of the first / last `n` outputs, in `sortBy` order |
| `$firstN`, `$lastN` | `{n, input}` | The first / last `n` values in input order; `null` and missing are values (a missing one is `null`) |
| `$maxN`, `$minN` | `{n, input}` | The `n` largest, largest first / the `n` smallest, smallest first, in the canonical type order; `null` and missing are skipped. Fewer than `n` values give all of them, and none gives `[]` |

`sortBy` is a `$sort` document over the group's input documents, and may be
empty (every row then ties and the rows keep their order of arrival). The
**whole value** at each key's path is compared in the canonical order, an array
element by element, so an array sorts after a string and `[2, 9]` before `[3, 1]`
whichever way the key runs; one exception, an empty array sorts below `null`
(and `MinKey` below it). A path through an array of documents is the array of
what each holds. A missing key sorts as `null`. Rows that sort equal stay in
input order, and **the first of them wins**: `$top` and `$bottom` of three equal
rows `a`, `b`, `c` are both `a`, and `$bottomN` with `n: 2` is `["a", "b"]`.
`$bottomN` answers its rows in `sortBy` order. A missing `output` is `null`.
(The `$sort` stage reads an array key differently; see
[deviations.md](deviations.md).)

`n` is a positive integer constant (or an expression that needs no document, or
a variable), refused for a group when its first document arrives, so no input
means no group and no error: `0`, a negative, a fraction, a string, `null` or a
field path is then a `400`. No `n` is refused for its size: `n: 1000000` over six documents answers
the six. A buffer grows with the rows it receives, and a row costs O(log n). Like
those of `$push`, the values a buffer keeps are charged to the request's memory as
they are kept.
Where this differs from the reference see [deviations.md](deviations.md).

**As expressions.** `$firstN`, `$lastN`, `$maxN` and `$minN` also work in
`$project`, `$addFields` and any other expression over an array,
`{$maxN: {n: 2, input: [1, 3, 2, null]}}` being `[3, 2]` (`n` is read for each
document), and `$stdDevPop` / `$stdDevSamp` take one array,
`{$stdDevPop: [1, 2, 3, 4]}` being `1.118033988749895`, or a list of operands;
non-numbers among them are ignored. An `input` that is not an array, `null` and
missing included, is `400`, and `n` is read before it. `$top`, `$bottom`, `$topN`,
`$bottomN` and `$count` are accumulators only. `$sum`, `$avg`, `$min` and `$max` are both: as expressions they take an array or a list of operands ([Totals and extremes](#totals-and-extremes)).

In a `$group` (and `$bucket`, `$bucketAuto`), `$sum`, `$avg`, `$min`, `$max`,
`$first`, `$last`, `$push`, `$addToSet`, `$stdDevPop`, `$stdDevSamp` and
`$mergeObjects` take one expression: an array literal of any length, `[1, 2]`,
`[1]` and `[]` alike, is `400` (`The $stdDevPop accumulator is a unary operator`),
as the reference's 40237. To push a list, write it as a `$literal`,
`{$push: {$literal: [1, 2]}}`, or as an expression that builds one,
`{$push: {$concatArrays: [["$a", "$b"]]}}`.

### How a value is read

- `"$field"` is a **field path**; a bare string is a literal. A path that
  crosses an array is the array of what it found — see [Arrays](#arrays).
- `"$$name"` is a **variable** — see below — and `"$$name.path"` reads into its
  value.
- A document whose **first key starts with `$`** is an **operator**, and it may
  not carry any other key.
- **Any other document is computed** — its values are expressions. This is what
  makes a compound `$group` key work.
- **An array is computed** — its elements are expressions. See
  [Arrays and `$literal`](#arrays-and-literal).
- `{$literal: x}` yields `x` untouched, which is how you produce the *string*
  `"$total"`, a document with a `$`-prefixed key, or an array that holds either.

### Arrays and `$literal`

An array written inside an expression is an **array of expressions**: each
element is read as an expression, in the same scope, and the result is the
array of their values
([ADR-215](decisions.md#adr-215--an-array-written-inside-an-expression-is-an-array-of-expressions)).

```javascript
{ "$project": {
    "pair":  ["$a", "$b"],                              // [1, 2]
    "u":     { "$setUnion": ["$tags", ["$extra"]] },    // ["x", "y"]
    "dims":  [{ "w": "$w", "h": "$h" }, { "$multiply": ["$w", "$h"] }],
    "text":  { "$literal": ["$a", "$b"] } } }           // ["$a", "$b"]
```

over `{a: 1, b: 2, tags: ["x"], extra: "y", …}`. The rules:

- **An operator's argument list is not an array value.** `{"$size": ["$tags"]}`
  is `$size` of the field; `{"$size": [["$a", "$b"]]}` is `$size` of a
  two-element array, `2`. An array nested as one argument, or written where a
  single expression goes — a `$project` or `$addFields` value, a `$group` key or
  accumulator, `$map`'s `in` — is read as above.
- **Variables reach inside.** `{"$map": {"input": "$xs", "as": "x", "in":
  ["$$x", {"$multiply": ["$$x", 10]}]}}` pairs each element with ten times it,
  and a `$lookup` `let` name, `$$this` and `$$value` read the same way. Arrays
  nest, and a document inside one is computed too.
- **A missing field is `null` in its place.** `["$a", "$missing"]` is
  `[1, null]`, so positions never shift: `{"$concatArrays": [["$missing"],
  [1]]}` is `[null, 1]`, and `{"$size": [["$missing"]]}` is `1`. An array
  holding a null is an array, so an operator that answers null for a null
  argument does not here.
- **An element that cannot be evaluated fails the array**, with its own error,
  the first in written order. It is a value error like any other, so an
  `$and` or `$or` with a deciding argument still answers.
- **`{"$literal": [...]}` keeps an array as written** — the only way to get the
  string `"$a"` or an operator-shaped document inside an array. An array whose
  elements are all constants (`["new", "paid"]`, `[1, [2, 3]]`, `[{"a": 1}]`)
  needs no `$literal`: it reads as itself.
- **A document in an array is read like any other.** One whose first key starts
  with `$` is an operator, so `[{"$gt": 1}]` is refused (`$gt` takes two
  arguments) and `[{"a": 1, "$b": 2}]` is refused as mixing an operator with a
  field; both were kept as written before. Write them under `$literal`.

### Behaviours worth knowing

**What reads as false.** Wherever an expression asks whether a value is true —
`$cond`, `$switch`'s `case`, `$and`, `$or`, `$not`, `$filter`'s `cond`,
`$anyElementTrue`, `$allElementsTrue`, `$toBool` and a filter's `$expr` — the
false values are `false`, `null`, a missing field, and a zero of any numeric
type: `0`, `0.0` and `-0.0`, and a stored `Decimal128` zero whatever its sign
or exponent (`0`, `-0`, `0.000`, `0E-6176`). **Everything else is true**: `""`,
`[]`, `{}`, a `NaN` and an infinity, of a double or a `Decimal128`, included.

**`$cond` and `$ifNull` do not evaluate the branch they do not take.** A guard
like `{$cond: [{$gt: ["$n", 0]}, {$divide: [100, "$n"]}, null]}` works, rather
than failing on exactly the inputs it exists to protect.

**`$ifNull` takes two or more arguments**, `[e1, ..., en, replacement]`: the first `ei`
that is neither `null` nor missing, and the replacement when there is none
(`{$ifNull: [null, null, 3]}` is `3`, `{$ifNull: [null, 2, 3]}` is `2`; q7s4b:3657, 3658,
3661). The arguments are read in order and no further than the one that answers, so a
later one that would fail is not read (UNRECORDED in the reference: whether an erroring
replacement that is not taken refuses). One argument and none are refused (q7s4b:3659,
3660).

**`$and` and `$or` fail only when the answer depends on the failure**
([ADR-211](decisions.md)). An `$and` is `false` if any argument is false, and
an `$or` `true` if any is true, beside an argument that cannot be evaluated and
in whatever order they are written. So the guard works with `$and` too:
`{$and: [{$isArray: "$tags"}, {$gt: [{$size: "$tags"}, 2]}]}` is `false` over
a document whose `tags` is a string. Only when no argument decides does the
failure stand, with the error of the earliest-written argument that failed.
The result is always a boolean. Evaluation stops at the argument that decides,
so writing the cheap guard first gives the same answer with less work. This
holds wherever an expression is evaluated: a `$match`'s `$expr`, `$project`,
`$addFields`, `$group`, `$filter`'s `cond`, a `$lookup`'s `let` and the rest. An error that is not
about a value, a bug in the server, is never held back this way. `$let` binds
by need ([ADR-219](decisions.md)): a variable that cannot be evaluated fails the
expression only if the body reads it.

**Null propagates; a type violation refuses.** `{$add: ["$typo", 1]}` is null
because a missing field is null. `{$add: ["text", 1]}` is a 400. Returning null
for both would make a typo and a type error indistinguishable in the output.
The same holds for a `$match` stage's `$expr`: a document it cannot be
evaluated against fails the pipeline, it is not dropped
([ADR-206](decisions.md)).

**Integer arithmetic is exact, and keeps the width it was given.** `$add`,
`$subtract` and `$multiply` compute in integers whenever every operand is
integral: an `Int32` with an `Int32` is an `Int32` and widens to an `Int64` only
when the total does not fit (a chain is typed by its **final** total, so
`[2147483647, 1, -1]` is an `Int32` in any order), an `Int64` operand makes an
`Int64`, and the result becomes a double only past `Int64` or when a double is involved
([ADR-268](decisions.md#adr-268--integer-results-keep-the-references-width)).
`$divide` is always a double — an integer result would make `{$divide: [1, 2]}`
zero.
The double a sum starts from is `+0.0`: `{$add: [-0.0, -0.0]}` and `{$add: [-0.0]}` are `0.0`, where a product keeps its sign (`{$multiply: [-0.0, 1]}` is `-0.0`; q7s4g:670 to 672).
A `null` or missing operand of `$subtract`, `$divide` or `$mod` makes the answer `null` in either position, before the type of the other operand is looked at: `{$divide: ["s", null]}` is `null`, not a refusal (q7s4b:1556, 1576, 1596, 1956, 1976, 1996 and the missing-path lines after each).

#### Integer result widths

The width of an integer result is the reference's, so `$type` of a computed
integer says `"int"` or `"long"` where the reference does, and a pipeline-style
update that stores one stores the reference's type.

| Operator | Result |
|---|---|
| `$add`, `$subtract`, `$multiply` | `Int32` with `Int32` is an `Int32`, an `Int64` when the final total does not fit `Int32` (`[2147483647, 1, -1]` is an `Int32`, `[65536, 65536, 0]` an `Int32` `0`); any `Int64` operand gives an `Int64`, and a long `$add` chain is summed exactly (`[LMAX, 1, -1]` is the long `LMAX`); a total past `Int64`, or any double operand, gives a double; a decimal operand gives a decimal. `$subtract` of two dates is an `Int64` (milliseconds) |
| `$divide` | A double (a decimal with a decimal operand) |
| `$mod` | `Int32` with `Int32` is an `Int32` (`x % -1` is `0`, the smallest `Int32` included); an `Int64` operand gives an `Int64`; an integer by a whole-number double that fits `Int32` is an integer in the dividend's width (`7 % 2.0` is the `Int32` `1`); a double dividend, a divisor with a fraction, or a whole divisor past `Int32` (`7 % 1e10`) gives a double |
| `$abs` | The operand's width. `$abs` of the smallest `Int32` is the `Int64` `2147483648`; of the smallest `Int64`, `400` (the reference's `28680`) |
| `$ceil`, `$floor` | The operand's width |
| `$round`, `$trunc` | The operand's width (an `Int32` rounded up past `Int32` is an `Int64`; an `Int64` rounded up past `Int64` is `400`, the reference's `51080`) |
| `$pow` | Two `Int32`s give an `Int32` while the power fits one, an `Int64` after; an `Int64` operand gives an `Int64`; past `Int64`, a double. `1` and `-1` to a negative whole power are an `Int32` (an `Int64` with an `Int64` operand), not a double |
| `$size`, `$strLenCP`, `$strLenBytes`, `$indexOfArray`, `$indexOfCP`, `$indexOfBytes` | `Int32` (`-1` for no match is an `Int32`) |
| `idx` of `$regexFind` and `$regexFindAll` | `Int32` |
| `$range` | `Int32` elements; a bound or a step past `Int32` is `400` (the reference's `34444`, `34446`, `34448`) |
| `$cmp`, `$strcasecmp` | `Int32` |
| `$year`, `$month`, `$dayOfMonth`, `$hour`, `$minute`, `$second`, `$millisecond`, `$dayOfWeek`, `$dayOfYear`, `$week`, `$isoWeek`, `$isoDayOfWeek` | `Int32` |
| `$isoWeekYear`, `$dateDiff` | `Int64` |
| `$toInt`, `$toLong` | `Int32`, `Int64` |
| `$sum` (`$group`, `$bucket`, `$bucketAuto`) | By the exact total and whether a long was added: an `Int32` while every integer was an `Int32` and the total fits; an `Int64` once an `Int64` was added or the total left `Int32`; a double past `Int64` or once a double is added; a decimal once a decimal is. A group with nothing numeric is the `Int32` `0` |
| `$sum` (`$setWindowFields`) | As a group sum over a cumulative or whole-partition window (`[1, 2, 2147483647]` run up is `1`, `3`, the `Int64` `2147483650`; the longs `1`, `2` the longs `1`, `3`); over a sliding window by what the window holds now: a long in it, an `Int64`; a double, a double; ints alone, the narrowest width that holds the total |
| `$rank`, `$denseRank`, `$documentNumber`, `$count` and `{$sum: 1}` in a window | `Int32` |
| `$avg`, `$derivative`, `$expMovingAvg` in a window; `$integral` after the first document; `$linearFill` between two ints | A double (`$integral` of fewer than two documents over numbers is the `Int32` `0`) |
| `$densify` | A generated value is the field's width for an `Int32` step on an `Int32` field and an `Int64` for an `Int64` step or field; a double step gives a double; the existing documents are untouched |
| `{$sum: 1}`, `$count` (accumulator), the `$count` stage, the default `count` of `$bucket` and `$bucketAuto` | `Int32`, an `Int64` past 2^31-1 |
| `$avg` | A double (a decimal with a decimal in the group) |
| `includeArrayIndex` of `$unwind`, `depthField` of `$graphLookup` | `Int64` |

Stored values are never rewritten: a document keeps the types it was written
with, and the rule applies to what an expression computes from now on.

**Date arithmetic works.** `$add` shifts a date by milliseconds, `$subtract`
between two dates gives the interval in milliseconds, and `$subtract` of a
number from a date shifts it back.
A double shift is cut toward zero (`Date(0) + 1.5` is `Date(1)`, `Date(0) - 1.5` is
`Date(-1)`), and the shift is exact: a long is not read through a double. **A shift that
no date can hold is refused, `400`**, as the reference refuses it: a `NaN` or an infinity
(`date overflow in $add`; `Can't coerce out of range value nan to long` for `$subtract`),
`Date - Int64.MIN` (`Cannot negate the minimum duration`), and, UNRECORDED, a finite
double or a sum that is past the range of a long. It answered `Date(0)` for a `NaN` and
saturated for the rest. Dates past &plusmn;8.64e15 ms are valid dates, whose
shift answers a date that most clients cannot print (q7s4b:140, 387).

**`$substrCP`, `$strLenCP` and `$indexOfCP` count code points; the legacy `$substr` counts
bytes**, as `$substrBytes` does (q7s4g:674: `$substr` of `"aéb"` from 1 for 2 is `"é"`, and
`$substrCP` of it is `"éb"`). A range that splits a character is refused by `$substr` and
`$substrBytes` alike, so neither can produce invalid UTF-8; a negative length reads "to the end"
for both (q7s4g:678), and `$substrCP` refuses it, `400`, as the reference does (q7s4d:137,
code 34454). A negative start is refused by all of them.

### Dates and time zones

Every date operator takes a `timezone` (ADR-261), as a constant or an
expression. The one-argument operators take `{$year: "$d"}`,
`{$year: ["$d"]}` or `{$year: {date: "$d", timezone: "America/New_York"}}`; the
rest take a document of named arguments, and a name an operator does not define
is a `400`.

| Operator | Arguments | Result |
|---|---|---|
| `$year` `$month` `$dayOfMonth` `$hour` `$minute` `$second` `$millisecond` | `date`, `timezone` | int |
| `$dayOfWeek` | | 1 (Sunday) to 7 |
| `$isoDayOfWeek` | | 1 (Monday) to 7 |
| `$dayOfYear` | | 1 to 366 |
| `$week` | | 0 to 53; weeks begin on Sunday and days before the year's first Sunday are week 0 |
| `$isoWeek` | | 1 to 53 |
| `$isoWeekYear` | | long |
| `$dateToString` | `date`, `format`, `timezone`, `onNull` | string |
| `$dateFromString` | `dateString`, `format`, `timezone`, `onError`, `onNull` | date |
| `$dateFromParts` | `year` `month` `day` `hour` `minute` `second` `millisecond`, or `isoWeekYear` `isoWeek` `isoDayOfWeek` with the time parts; `timezone` | date |
| `$dateToParts` | `date`, `timezone`, `iso8601` | document |
| `$dateAdd`, `$dateSubtract` | `startDate`, `unit`, `amount`, `timezone` | date |
| `$dateDiff` | `startDate`, `endDate`, `unit`, `timezone`, `startOfWeek` | long |
| `$dateTrunc` | `date`, `unit`, `binSize`, `timezone`, `startOfWeek` | date |

A date argument may be a date, a Timestamp (its seconds) or an ObjectId (its
creation time). A null or missing argument gives `null`; any other type is a
`400`. What an error beside a null does follows the reference's order of
reading the arguments:

- `$year`, `$month`, `$hour` and the other one-date operators read the date
  first. A null date is `null` whatever the zone is (a bad zone beside it is not
  looked at), a date of the wrong type is a `400` even beside a null `timezone`,
  and only then is the zone read (null is `null`, a bad name or a non-string is a
  `400`).
- `$dateAdd`, `$dateSubtract`, `$dateDiff`, `$dateTrunc` and `$dateFromParts`
  answer `null` as soon as any argument is null, before any type, unit, range
  or zone is judged (`{startDate: "x", unit: null}` is `null`). `$dateFromParts`
  reads `hour`, `minute`, `second` and `millisecond`, then the zone, then the
  year, month and day, and the first null answers.
- `$dateToString` reads the zone and a given `format` even beside a null date (a
  bad one is a `400`) and then a null date answers `onNull`, also when the
  `format` is null.

`unit` is one of `year quarter month week day hour minute
second millisecond`, in lower case. `startOfWeek` is a day name (`monday`) or
its three-letter form, in any case, and is read only when `unit` is `week`; the
default is Sunday.

**Time zones.** `timezone` is one of:

- an IANA name from the tz database compiled into the binary (`America/New_York`,
  `Asia/Kolkata`, `Etc/GMT+5`, the legacy links such as `US/Eastern`), spelt in
  the database's own case (`america/new_york`, `Utc` and `Gmt` are refused, as
  the reference refuses them);
- `UTC` or `GMT` (`Z` is not a zone);
- a fixed offset `+hh`, `+hhmm` or `+hh:mm` (and `-`) with any two digits for
  each field, as the reference reads them: `+24:00` is 24 hours, `+05:60` is 6
  hours, `+99` is 99 hours.

Anything else, a name or an offset alike, is a `400`, `unrecognized time zone
identifier`. A constant zone is read when the operator reaches it, like a
computed one, so a bad constant beside a null date is `null`, as in the
reference. No system tz database is
read: the data is built in, so a name means the same on every host. It is
**version 2026f** (`jiff-tzdb` 1.0.0, which `jiff` reads); it changes only when
that dependency is bumped, which is a normal dependency update and is recorded in
the changelog. A date in an old year uses the zone's historical offset, including
the seconds of local mean time (`-04:56:02` for New York before 1883); `%z` and
`%Z` print whole minutes. Past the years the tz library represents (before year -9999 or after 9999) the offset at the nearest edge applies.

**Daylight saving.** The offset is looked up at each instant, so `$hour` and
`$dateToString` follow the clock changes. Going the other way, from a wall clock
to an instant (`$dateFromParts`, `$dateFromString`, and the wall-clock result of
`$dateAdd` in days or longer), a local time that happens twice (clocks going
back) takes its **later** occurrence, standard time, and one that never happens
(clocks going forward) moves forward by the length of the gap: `02:30` on
2024-03-10 in `America/New_York` is `03:30 EDT`, and `01:30` on 2024-11-03 is
`01:30 EST` (06:30Z). Two operators differ on the repeated time: `$dateAdd` and
`$dateSubtract` land in a repeated hour with the **start date's offset** (a day
added to an EDT date gives the EDT occurrence, to an EST date the EST one), and
`$dateTrunc` to a day whose midnight repeats (Havana on 2024-11-03) answers the
later midnight.

**`$dateAdd` and `$dateSubtract`:** `year`, `quarter` and `month` clamp to the
last day of a shorter month (31 January plus a month is 29 February 2024), `week`
and `day` keep the wall-clock time across a clock change (a day can be 23 or 25
hours), and `hour`, `minute`, `second` and `millisecond` are elapsed time.
`amount` is an integer; a result outside what a date holds is a `400`.

**`$dateDiff`** counts the unit **boundaries** crossed, not whole units
elapsed: 23:59 on 31 December to 00:01 on 1 January is `1` year, `1` day, `1`
hour and `2` minutes. A negative result means the end is earlier.

**`$dateTrunc`** rounds down to the start of the unit in the zone. With `binSize`
the bins are counted from 2000-01-01 00:00 local time (from the first
`startOfWeek` day on or after it for `week`), so `{unit: "year", binSize: 5}`
gives 2020 for 2024. For `hour`, `minute`, `second` and `millisecond` the bins
are fixed lengths cut in UTC from the instant the zone's clock read 2000-01-01
00:00 with the offset it had then; in New York in July (EDT, where 2000-01-01
was EST) a `binSize` of 2 hours therefore starts on an odd UTC hour (13:00Z for
13:30Z), and a zone whose offset changed since 2000 (Lord Howe, Caracas,
Kathmandu) has bins that are not on its local hour. `$dateDiff` counts the clock's
own boundaries at each instant instead. A `binSize` larger than the unit can count
in the whole range of a date (292,471,208 years, 106,751,991,167 days) is `400`
`dateTrunc unsupported binSize value`, a bin or a result no date can hold in
`hour`, `minute`, `second` or `millisecond` is `dateTrunc overflowed`.

**`$dateFromParts`** carries a part outside its range into the next unit, in
both directions (`month: 14` is February of the next year, `day: 0` is the last
day of the previous month); `year` and `isoWeekYear` must be 1 to 9999 and
`month`, `day`, `hour`, `minute`, `isoWeek` and `isoDayOfWeek` must fit a 16-bit
integer. `second` and `millisecond` have no range (`millisecond: 40000` is 40
seconds); a sum no date can hold is a `400`.

**`$dateToString` specifiers:** `%Y` (four digits, 0000 to 9999) `%G` (ISO
year) `%m` `%d` `%H` `%M` `%S` `%L` (millisecond) `%j` (day of year, 001) `%w`
(1 is Sunday) `%u` (1 is Monday) `%U` (week, 00) `%V` (ISO week, 01) `%z`
(`+0530`) `%Z` (the offset as signed minutes with no `+`: `330`, `0`, `-240`)
`%%`. The default is `%Y-%m-%dT%H:%M:%S.%LZ` **in every zone**: the fields are
the zone's local time and the `Z` is printed all the same, as the reference does
(`2024-03-15T09:45:07.250Z` for 13:45:07Z in New York). An unknown specifier is an
error rather than being copied through.

**`$dateFromString` specifiers:** `%Y` (four digits) `%m` `%d` `%H` `%M` `%S`
(two digits) `%L` (three) `%G` `%V` `%u` (ISO week date) `%z` (`+hh`, `+hhmm` or
`+hh:mm`) `%Z` (offset in minutes) `%%`; every other character must match (`%j`
is not a specifier here, as in the reference). The format has to give a whole
date: `%Y`, `%m` and `%d` together, or `%G` (the week and the day default to 1);
`%Y`, `%Y-%m`, `%m-%d` and `%H:%M` alone are `an incomplete date/time string`,
which `onError` takes, as it takes a format that mixes ISO week fields (`%G` `%V` `%u`) with calendar ones. `%z` and `%Z` may both appear. The time fields the format omits are 00:00:00. With no
`format` the string is `YYYY-MM-DD`, optionally followed
by `T` or a space and `HH:MM[:SS[.fff]]` (a point, not a comma), optionally
followed by `Z` or an offset. A string that carries its own offset beside a `timezone` argument is
refused. A string that cannot be read is an error, or `onError` when it is given;
`onError` does not catch a bad `format` or `timezone`. See
[deviations](deviations.md#date-operators-and-time-zones-adr-261) for what is not
read.

### Math

`$abs`, `$ceil`, `$floor`, `$round`, `$trunc`, `$pow`, `$sqrt`, `$exp`, `$ln` and
`$log10` take an `Int32`, `Int64`, double or `Decimal128` ([ADR-253](decisions.md)).
A `null` or missing argument gives `null`, as in the rest of arithmetic; a value
that is not a number is `400`.

| Operator | Result |
|---|---|
| `{$abs: x}` | The absolute value; an integer keeps its width, except that `$abs` of the smallest `Int32` is an `Int64` and of the smallest `Int64` is `400`, as in the reference. A decimal keeps its exponent: `$abs` of `-1.50` is `1.50` |
| `{$ceil: x}`, `{$floor: x}` | The integer nearest toward `+∞` or `-∞`. An integer is itself, in its own width; a double stays a double; a decimal has exponent 0 (`$ceil` of `1.20` is `2`) |
| `{$round: [x, place]}`, `{$trunc: [x, place]}` | `place` digits after the point, default 0. **`$round` rounds half to even** (`$round: [2.5]` is `2`, `[3.5]` is `4`, `[-2.5]` is `-2`); `$trunc` cuts toward zero. A negative `place` rounds to tens, hundreds, and so on (`$round: [1250, -2]` is `1200`, an integer of the operand's width). `place` is a whole number from `-20` to `100`, a `null` place gives `null`, and any other is `400`. An integer is exact, and a decimal result has exponent `-place` (`$round: [2.5, 2]` over `Decimal128("2.5")` is `2.50`), unless that needs more than 34 digits, when it is returned as it was. A double is rounded on its **exact binary value**: `$round: [2.675, 2]` is `2.67`, because the double nearest 2.675 is below it, and `$round: [0.125, 2]` is `0.12`, an exact tie |
| `{$pow: [base, exponent]}` | An integer base and a non-negative integer exponent give an integer while it fits `Int64` (an `Int32` when both are `Int32` and the power fits one), a double after; otherwise a double, or a decimal with a decimal operand. `0` to a negative power, and a negative base to a power that is not a whole number, are `400` (not an infinity or a `NaN`) |
| `{$sqrt: x}` | The square root. A negative argument is `400` |
| `{$exp: x}`, `{$ln: x}`, `{$log10: x}` | `e^x`, the natural logarithm and the base-10 logarithm. `$ln` and `$log10` of zero or a negative are `400`; `$log10` of an exact power of ten is exact |
| `{$log: [x, base]}` | The logarithm of `x` in `base`; see [Trigonometry and logarithms](#trigonometry-and-logarithms) |

An integer or a double argument to `$sqrt`, `$exp`, `$ln` and `$log10` gives a
double; a `Decimal128` gives a `Decimal128`. A `NaN` is a `NaN` out, and `$exp`,
`$sqrt` and `$ln` of an infinity are the infinity or zero the limit gives.
**A refused argument is never turned into a `NaN` or an infinity.**

**A `Decimal128` is exact to one rule**: the result is the true value rounded
once to 34 digits, half to even, in ADR-252's context, computed in integers, so
it is the same bytes on every member and architecture. Overflow is `Infinity` and
underflow is gradual, as in the rest of the decimal arithmetic. The result of
`$pow`, `$sqrt`, `$exp`, `$ln` and `$log10` has its trailing zeros stripped
(`$sqrt` of `4.00` is `2`, `$pow: [1.1, 2]` is `1.21`), because a quantum means
nothing for them; `$abs`, `$ceil`, `$floor`, `$round` and `$trunc` keep the
scale rules in the table. Where the true value is within 10^-75 of a rounding
midpoint (a case that needs a coincidence of 40 digits) the last digit can differ
from the correctly rounded one.

**A double uses the platform's math library** for `$sqrt`, `$exp`, `$ln`,
`$log10` and a non-integer `$pow`, so the last digit of a double result can
differ between architectures ([Deviations](deviations.md)). Use a `Decimal128`
where the digits must agree.

```json
{ "$project": {
    "cents":  { "$round": [ { "$multiply": ["$price", 100] }, 0 ] },
    "fee":    { "$trunc": [ { "$multiply": ["$amount", 0.029] }, 2 ] },
    "growth": { "$pow": [ 1.07, "$years" ] },
    "decibel": { "$multiply": [ 10, { "$log10": "$ratio" } ] } } }
```

### Trigonometry and logarithms

`$sin`, `$cos`, `$tan`, `$asin`, `$acos`, `$atan`, `$atan2`, `$sinh`, `$cosh`, `$tanh`, `$asinh`, `$acosh`, `$atanh`, `$degreesToRadians` and `$radiansToDegrees` take an `Int32`, `Int64`, double or `Decimal128`, and `$log` takes a number and a base. Each answers what the reference answers for every operand type: a `null` or missing operand is `null`, a value that is not a number is `400` (`$sin only supports numeric types, not string`), and an operand outside the function's domain is `400`, never a `NaN` or an infinity made out of it. Any integer width or a double gives a **double**; a `Decimal128` gives a `Decimal128`; a `NaN` is a `NaN`. A list of operands or the one operand bare, `{$sin: [x]}` or `{$sin: x}`, is the same; the number of operands is checked when the expression is parsed.

| Operator | Result |
|---|---|
| `{$sin: x}`, `{$cos: x}`, `{$tan: x}` | `x` in radians. An infinity is `400` (`cannot apply $sin to inf, value must be in (-inf,inf)`) |
| `{$asin: x}`, `{$acos: x}` | The arcsine and arccosine, in radians; `x` outside `[-1, 1]`, an infinity included, is `400` (`cannot apply $asin to 2, value must be in [-1,1]`) |
| `{$atan: x}` | The arctangent; `±Infinity` is `±π/2` |
| `{$atan2: [y, x]}` | The angle of the point `(x, y)` in `(-π, π]`. A `null` or missing `y` is `null` before `x` is read, and a `y` that is not a number is `400` before a `null` `x` is `null`; a double and a decimal make both decimals. A zero `y` keeps its sign |
| `{$sinh: x}`, `{$cosh: x}`, `{$tanh: x}`, `{$asinh: x}` | Defined for every number; an infinity gives the infinity or, for `$tanh`, `±1` |
| `{$acosh: x}` | `x` below 1 is `400` (`value must be in [1,inf]`); `+Infinity` is `Infinity` |
| `{$atanh: x}` | `x` outside `[-1, 1]` is `400`; `1` is `Infinity` and `-1` is `-Infinity` |
| `{$degreesToRadians: x}`, `{$radiansToDegrees: x}` | `x` times π/180, or 180/π |
| `{$log: [x, base]}` | The logarithm of `x` in `base`. See below |

**A refusal names the number as the reference prints it**: six significant digits, `1e+30`, `1.23457e+08`, `-inf`, `2` for an integer of any width; a `Decimal128` as a decimal prints (`1E+30`). The doubles are the platform's math library's and can differ in the last digit between platforms and between versions of one platform's library, as `$exp` and `$ln` can; the recorded answers the tests hold them to are compared to within one unit in the last place for those operators, and bit for bit for `$degreesToRadians` and `$radiansToDegrees`.

**A `Decimal128` operand is computed in integers to 34 digits** (`kimmy-core`, the same machinery as `$exp`, `$ln` and `$pow`): rounded once, half to even, so the same bytes on every member. `$sin`, `$cos` and `$tan` reduce the operand modulo π/2 at a width that follows its exponent, so `1E+6000` is reduced exactly. The reference's own decimal library is within a unit of the last place but is not always the nearest: of 1,478 recorded calls 1,253 are identical to the last digit and the rest are within three units of it, and the exact points (`0`, `-0`, `0E+3`, `NaN`, the infinities) answer the reference's cohort (`$sin` of `0E+3` is `0E+3`, `$tan` of it `0E-37`, `$asinh` of it `0E-6176`). The register has the cases ([deviations.md](deviations.md)). That the answers are the nearest value is held by a table of 351 true values, correctly rounded and generated off-line at 250 digits (`kimmy-core/tests/data/gen_trig_oracle.py`, each cross-checked by a second computation that differs in algorithm from the first: π against the Chudnovsky series to the full width used (6,500 digits), `sin`, `cos` and `tan` through a reduction modulo 2π and triple-angle steps, `atan` by Newton's iteration on `tan`, `cosh` by its own series, `atan2` by the sine and cosine of the angle, and the other inverse and hyperbolic functions by sending the answer back through the forward function or by the series, which share the correctly rounded `exp` and `ln` of Python's `decimal` with the first), and for the hyperbolic functions by decNumber at 120 digits: the reference is one unit away from the nearest value on about one call in seven (`$cos` of `1E+100` ends …559 here and …560 there, `$tan` of `1E+6000` ends …600 and …601). `$degreesToRadians` and `$radiansToDegrees` multiply by the constant to 34 digits, as the reference does.

**`$log`** checks, in the reference's order: a `null` or missing number or base is `null` before anything else; then both types (`$log's argument must be numeric, not string`, and the same for `base`); then the number (`$log's argument must be a positive number, but is -1`; zero, a negative and `-Infinity` are refused); then the base (`must be a positive number not equal to 1`); with a `Decimal128` among the operands these are decided on the decimals, so `{$log: [Decimal128("1E-400"), 10]}` is `-400` and a base of `1.000000000000000000000000000000001` is a base, the double in the words of a refusal being only the reference's way of naming the number. A `NaN` gives a double `NaN`. Doubles give `ln(x) / ln(base)`, so `{$log: [1000, 10]}` is `2.9999999999999996`, as there. With a `Decimal128` in either operand both become decimals (a double is read to 15 significant digits: `0.1` is `0.1`) and the answer is a decimal: base 2 and base 10 are the decimal `log2` and `log10` (exact for a power: `{$log: [Decimal128("1000"), Decimal128("10")]}` is `3`), and any other base is `ln(x) / ln(base)` computed in one fixed point and rounded once to 34 digits, so the decimal answer agrees with the double one: `{$log: [Decimal128("2"), Decimal128("3")]}` is `0.6309297535714574370995271143427609`. **This differs from the reference**, which divides `ln(x)` by the base itself for a decimal base other than 2 and 10 and answers `0.2310490601866484364724107071527255` (`ln 2 / 3`) there; [deviations.md](deviations.md) records it.

### Totals and extremes

`$sum`, `$avg`, `$min` and `$max` are expressions as well as accumulators. The argument is one array, `{$sum: "$prices"}` or `{$sum: [[1, 2, 3]]}`, or a list of operands, `{$sum: ["$a", "$b", 10]}`, or one value. One operand that is an array is its elements; an element that is itself an array is a value (not a number, so not summed; ordered by `$min` and `$max` as an array); any other single operand is itself. They run the same code as the `$group` accumulators, so the widths, the decimal rule and the order across types are the accumulators', with one difference the reference has and this build follows: of **equal** values (`1` and `1.0`, `0.0` and `-0.0`, `1.0` and `1.00`) the expression forms keep the **first**, in every form (a list of operands, an array, one value: recorded on the reference), and a `$group` keeps the **last**, as the reference's does when it runs straight over a collection or after a `$sort`; the reference keeps the first when its group is not pushed down (after `$addFields`, over `$documents`), which this build does not follow ([deviations.md](deviations.md)).

| Operator | Answer |
|---|---|
| `$sum` | The total of the numbers; anything else (a string, `null`, a date, a boolean) adds nothing. The width of ADR-268: an `Int32` while every number was an `Int32` and the total fits one, an `Int64` once an `Int64` was added or the total left `Int32`, a double once a double was added or the total passed `Int64`, a `Decimal128` once a decimal was. Nothing to add is the `Int32` `0` |
| `$avg` | The mean of the numbers, a double (a `Decimal128` when one was among them); `null` when there was nothing to average |
| `$min`, `$max` | The least / greatest value in the canonical order across types (`null` and a missing value skipped; a string above a number for `$max`, a number above a string for `$min`); `null` when there is none. Of two equal values the first stays in an expression, in whatever type it was (`{$max: [1, 1.0]}` is the `Int32` `1`), and the last in a `$group` over a collection or after a `$sort` (the reference's other group shapes keep the first: [deviations.md](deviations.md)); a `NaN` is below every number |

```json
{ "$project": { "total": { "$sum": ["$net", "$tax"] }, "best": { "$max": "$scores" }, "mean": { "$avg": "$scores" } } }
```

Recorded against the reference for 392 calls, every width and type among them. The differences are the accumulators' own: a double sum adds the values one at a time where the reference keeps a double-double, so `{$sum: [Long(2^53 + 1), 1.0]}` is `9007199254740992.0` and not `…994.0`, and a decimal sum is exact and rounded once where the reference rounds each partial sum to 34 digits ([deviations.md](deviations.md)). In a `$group` an array literal for these four is still `400` (the accumulators are unary).

### Sizes and timestamps

| Operator | Answer |
|---|---|
| `{$binarySize: x}` | An `Int32`: the length in bytes of a string (its UTF-8 bytes: `"é"` is 2, `"😀"` 4) or of binary data. `null` and missing are `null`; any other type is `400` (`$binarySize requires a string or BinData argument, found: int`) |
| `{$bsonSize: x}` | An `Int32`: the bytes of a document encoded as BSON (`{}` is 5). `null` and missing are `null`; any other type is `400` (`$bsonSize requires a document input, found: string`). `{$bsonSize: "$$ROOT"}` is the size of the document being read |
| `{$tsSecond: x}`, `{$tsIncrement: x}` | An `Int64`: the seconds and the increment of a timestamp, each up to 4,294,967,295. `null` and missing are `null`; any other type is `400` (`Argument to $tsSecond must be a timestamp, but is date`) |

### Random numbers and `$sampleRate`

`{$rand: {}}` is a double in `[0, 1)`, drawn afresh each time it is evaluated: twice in one document are two draws, and each document of a stage has its own. Its argument is an empty document or an empty array; any other is `400` (`$rand does not currently accept arguments`, or `invalid parameter: expected an object ($rand)`). There is no seed to give and none to read: the source is the operating system's, one generator for each thread.

`$rand` in a pipeline-style update is evaluated once, for each document, on the member that accepts the write, and the number is stored: it is a value of the document like any other, the same on every read, and what replicates is the document that resulted (the oplog entry carries the post-image), exactly as `$$NOW` does. It is not drawn again on another member, on a read, or when a later update rewrites other fields.

`{$match: {$sampleRate: 0.33}}` is the filter form: a clause of a document filter that matches when a draw from `[0, 1)` is below the rate, so about that share of the documents it is tried on. It is documented with the other [filter operators](query-language.md#samplerate).

### Variables

An expression evaluates in a **scope**: the document, plus whatever the
constructs around it have bound. A variable is written `$$name`, and
`$$name.path` reads a field out of its value.

| Variable | Bound by | Value |
|---|---|---|
| `$$ROOT` | always | the document the expression is evaluated against |
| `$$CURRENT` | always | the same document — nothing here rebinds it |
| `$$NOW` | always | the date of the request: one value, read from the clock of the member running it |
| `$$REMOVE` | always | no value: the field it would be written to is left out |
| `$$this` | `$filter`, `$map` (or the name given as `as`), `$reduce` | the current element |
| `$$value` | `$reduce` | the accumulator so far |
| any lowercase name | `$let`, a `$lookup` `let` | what its expression evaluated to |

```json
{ "$addFields": {
    "bulk":  { "$filter": { "input": "$items", "as": "it",
                            "cond": { "$gte": ["$$it.qty", "$min"] } } },
    "skus":  { "$map":    { "input": "$items", "in": "$$this.sku" } },
    "total": { "$reduce": { "input": "$items", "initialValue": 0,
                            "in": { "$add": ["$$value", "$$this.qty"] } } },
    "net":   { "$let":    { "vars": { "gross": { "$multiply": ["$qty", "$price"] } },
                            "in": { "$subtract": ["$$gross", "$discount"] } } } } }
```

**Scopes nest lexically.** A `$map` inside a `$map` sees its own element as
`$$this`; the outer element is shadowed, and the way to reach both is to name
them — `as: "row"` outside and `as: "cell"` inside. `$let` inside `$let` shadows
the same way, and the outer binding is back once the inner construct closes.

**An unknown variable is a parse error, not null.** `$$this` outside anything
that binds it, `$$order` where the `let` said `oid`, or a typo in either, is
refused before a single document is read. Reading it as a field called `$this`
would silently yield null in every row. The other
system variables are refused with a message that says they are unsupported rather than
misspelled: `$$CLUSTER_TIME`, `$$USER_ROLES` and `$$SEARCH_META` anywhere, and
`$$DESCEND`, `$$PRUNE` and `$$KEEP` everywhere but inside a [`$redact`](#redact)
expression, where they are the three answers it takes.

**`$$NOW` is one date for the whole request.** The pipeline is parsed once, on
the member that runs it, and every `$$NOW` in it is the wall-clock time of that
moment: the same date in every document, every stage and every `$lookup`
sub-pipeline, and a date a long pipeline cannot move past
([ADR-253](decisions.md)). It is a `Date` with millisecond precision, from the
executing member's clock, so two members answering the same request a second
apart disagree, as any two clocks do. `$$NOW.path` is refused: a date has no
fields. `$$NOW` is a value in an expression; a `$match` takes it through
`$expr`, `{$expr: {$lt: ["$expires", "$$NOW"]}}`, because the filter language
has no variables.

**A missing field path leaves a field out too.** As the value of a field in
`$project`, `$addFields`/`$set` or an object expression, a path that finds nothing
(`"$nope"`, `"$$ROOT.nope"`, `"$o.nope"`) is a missing value, not `null`: the field is
not added, and an existing field of that name is removed (`{$set: {p: "$nope"}}` over
`{p: 5}` gives `{}`), as in the reference. Inside an array it is `null`
(`["$nope", 2]` is `[null, 2]`), and every operator reads it as `null`
(`{$ifNull: ["$nope", 1]}` is `1`); a field that is there and holds `null` is stored as
`null`.

**`$$REMOVE` leaves a field out.** As the value of a field in `$project` or
`$addFields`, or in a document an expression builds, it drops that field, and in
`$addFields` it removes a field the document already had:
`{$addFields: {secret: "$$REMOVE"}}`. A path through an array removes the field from every element, and a scalar element becomes an empty document (`a.b` and `a.0` alike: every segment is a field name; q7s4g 71, 72). It works through the result position of
`$cond`, `$switch` and `$let`, so `{$cond: [{$gt: ["$qty", 0]}, "$qty", "$$REMOVE"]}`
keeps the field only when it is positive. Anywhere else it reads as `null`, the
same as a path to a missing field does in this engine (an expression always
produces a value), so `{$ifNull: ["$$REMOVE", 1]}` is `1`, an element of an array
expression is `null`, and `$$REMOVE.path` is refused ([Deviations](deviations.md)).

**`$let` values see the enclosing scope, not each other.** `{vars: {a: 1, b:
"$$a"}}` is refused; nest a second `$let` to build on the first. **A `$let`
variable is evaluated when the body first reads it** ([ADR-219](decisions.md)),
once, and not at all if nothing reads it: `{$let: {vars: {r: {$divide: [1,
"$n"]}}, in: {$cond: [{$eq: ["$n", 0]}, 0, "$$r"]}}}` answers `0` over `n: 0`.
When two variables would fail, the error is the one the body read first, not the
one written first. A `$lookup` `let` is not lazy: it evaluates every variable it
declares, for each input document. **A user
variable name** starts with a lowercase letter and continues with letters,
digits and underscores — MongoDB's rule, which also keeps user names from ever
colliding with the uppercase system ones.

### Arrays

**Null in, null out; a non-array refuses.** Every array operator returns null
when its array is null or the field is missing, so a sparse collection does not
fail the pipeline, and errors when it is any other type, so `{$size: "$name"}`
on a string is a 400 rather than a silent null. `$isArray` is the exception and
answers `false` for anything that is not an array.

**That is the rule on purpose** ([ADR-217](decisions.md#adr-217--the-refusals-and-differences-ruled-to-stay-are-recorded-as-a-set)). A null or missing argument to
`$size`, `$in`, `$range`, `$slice`, `$arrayElemAt`, `$indexOfArray`, the set
operators and `$anyElementTrue` / `$allElementsTrue` answers null, because a
sparse collection is the norm here. `{$addFields: {n: {$size: "$tags"}}}` over a
document with no `tags` gives `n: null`, not a failed request. A pipeline that needs to catch bad data tests for
the bad value, for example `{$match: {$expr: {$eq:
[{$isArray: "$tags"}, false]}}}`, which finds the documents whose `tags` is
not an array, a missing one included. (See [Deviations](deviations.md).)

**`$arrayElemAt` counts from the end when negative** (`-1` is the last element)
and is null when the index is out of range on either side. **`$first`** and
**`$last`** are `$arrayElemAt` at `0` and `-1`; on an empty array they are null.
**Null here is the rule, on purpose**
([ADR-217](decisions.md#adr-217--the-refusals-and-differences-ruled-to-stay-are-recorded-as-a-set)): an expression always yields a value, so `{$addFields: {head:
{$first: "$lines"}}}` over `lines: []` writes `head: null` and the field is
*present*. A later `$match` on `{head: {$exists:
true}}` keeps the document here, and the same holds for an index out of range
and for a field path that resolves to nothing.
**A fractional index is refused**, not truncated. So is an index that is not a 32-bit integer (an `Int64` of `2147483648`), as the reference refuses it (q7s4c:136, code 28691); a 32-bit index past the array is still null.

**A whole-number argument may be any number of whole value**: an integer, a
double such as `2.0`, or a decimal such as `{"$numberDecimal": "2"}` or
`"2.00"`. That holds for `$arrayElemAt`'s index, `$slice`'s position and count,
`$range`, `$filter`'s `limit`, `$indexOfArray`'s bounds, `$limit`, `$skip` and
`$vectorSearch`'s `k`; a decimal with a fraction is refused as a double with
one is. `$substr` truncates a fractional start or length, the double's and the
decimal's alike. A projection's flag and a sort direction read a decimal as
the number it is too. Until 0.51.0 each refused a decimal, `Decimal128("1")`
included. A `$vectorSearch` query vector still takes only doubles and
integers: a decimal component would have to be rounded to a 32-bit float
([Deviations](deviations.md)).

**`$slice` has two shapes.** `[array, n]` takes the first `n`, or the last
`|n|` when `n` is negative. `[array, position, n]` takes `n` from `position`,
counted from the end when negative, and `n` must be positive there. A window
past either end is empty rather than an error.

**`$in`** is `[value, array]` — the value first, the opposite order from the
filter's `$in` — and tests membership in the canonical order, so `5` is in
`[5.0]`. **`$indexOfArray`** is `[array, value, start?, end?]` and answers `-1`
when nothing matches. **`$concatArrays`** is null if any input is, as `$concat`
is for strings.

**`$filter` takes an optional `limit`**, stops once it has that many matches,
and treats a null limit as no limit. Zero or a negative limit is refused.

**A field path through an array is the array of what it found.** `$items.sku`
over `items: [{sku: "a"}, {sku: "b"}]` is `["a", "b"]`, so `{$size:
"$items.sku"}` is 2 and `{$in: ["a", "$items.sku"]}` is true — MongoDB's rule,
applied in every expression context: `$project`, `$addFields`, a `$group` key
(which then buckets by the whole array), an accumulator argument, `$expr`, and
a path into `$$ROOT` or a variable. An element that is not a document, or that
lacks the field, is skipped rather than filled with null, and an array none of
whose elements had it is `[]`. **Each array crossed adds one level, and nothing
is flattened further:** `$a.b` over `a: [{b: [1, 2]}, {b: 3}]` is `[[1, 2], 3]`
— the last segment returns each `b` as it is — and `$a.b.c` over `a: [{b: [{c:
1}, {c: 2}]}]` is `[[1, 2]]`. `$reduce` with `$concatArrays` flattens a level
when that is what you want. **A numeric segment is a field name here, never an
index:** `$items.0.sku` reads the field called `0` of each element and finds
nothing; `{$arrayElemAt: ["$items", 0]}` is the element. A
[projection](query-language.md#sort-and-projection) path — `$project`'s flags,
and `find`'s — reads it the same way, as a field name in each element. The
filter language and a sort key read `items.0` both ways, and an update path
writes by position; that is where an expression path and a filter path
disagree — and `$unwind`, `$sort` and `$lookup`'s `localField` and
`foreignField` name a field rather than compute one, so they do not fan out.
**`$unwind` and `$densify` read a field name, not an expression**: a path that meets an
array before its last segment is missing (see [`$unwind`](#unwind)). A `$lookup`
`localField` takes a digit segment as a position only where the element is a document, and
its `foreignField` follows the filter rule and keeps an array it reached by a position whole
(q7s4i 321, 340, 359, 360, 417).

**`$range`** is bounded as every array an expression builds is, to 16 MiB of
BSON, which is 1,376,024 integers: `{$range: [0, 1000000000]}` is a memory
exhaustion written as an expression, and it is a `413` before anything is
allocated, its size worked out from the two ends and the step. `[0, 200000]`
answers, as in the reference. The reference's own limit is 100 MB of memory, at
16 bytes an element about 6.5 million integers, so `[0, 2000000]` answers there
and is a `413` here. Its elements are `Int32`, as the reference's are, so `$type` of an
element is `"int"`, and a bound or a step past `Int32` is a `400`
([ADR-268](decisions.md#adr-268--integer-results-keep-the-references-width)).

### Sorting and zipping arrays

```json
{ "$project": {
    "ranked": { "$sortArray": { "input": "$players", "sortBy": { "points": -1, "name": 1 } } },
    "pairs":  { "$zip": { "inputs": [ "$keys", "$values" ] } }
} }
```

Over `{keys: ["a", "b", "c"], values: [1, 2]}` the `pairs` are `[["a", 1], ["b", 2]]`.

| Operator | Specification | Result |
|---|---|---|
| `$sortArray` | `{input: <array>, sortBy: 1 \| -1 \| {path: 1 \| -1, ...}}` | the array in order |
| `$zip` | `{inputs: [<array>, ...], useLongestLength: <bool>, defaults: [<expr>, ...]}` | an array of arrays, element `i` holding each input's element `i` |

**`$sortArray` orders by the `$sort` stage's order** ([ADR-238](decisions.md)), so a
sorted array and a sorted collection agree: null, then numbers (a `Decimal128`
by its exact value), strings, documents, arrays, booleans. `sortBy: 1` or `-1`
compares the elements whole, a document element included. A sort document
orders document elements by those keys, dotted paths allowed, the first key
deciding and the next breaking its ties; an element that is not a document, or
lacks a key, reads as null for it. The sort is **stable**: elements that compare
equal keep their input order, in both directions. `input` is an expression; null
or missing gives null and any other non-array is a `400`. `sortBy` is written
out, not computed, and a missing `input` or `sortBy`, another key, a number
other than `1` or `-1`, an empty sort document and a direction other than `1`
or `-1` are each a `400` naming `$sortArray`.

**`$zip` stops at the shortest input** by default. With
`useLongestLength: true` it runs to the longest, and an input that has run out
contributes `null`, or its entry of `defaults` (one expression per input, in
order). `defaults` without `useLongestLength: true`, or of another length than
`inputs`, is a `400`, as is a `useLongestLength` that is not a boolean. `inputs`
is an array written out, not computed, and must not be empty. If any input is
null or missing the result is null; a non-array input is a `400` even beside a
null. A result is at most 1,000,000 values (rows times inputs), counted before
anything is built, so a larger one is a `400` naming the limit.

Both read variables as their siblings do (`{$map: {input: "$pairs", in:
{$zip: {inputs: ["$$this.k", "$$this.v"]}}}}`) and work wherever an expression
does. Where they differ from the reference system is in
[Deviations](deviations.md). To order by something an element does not hold,
or to pair by a computed rule, `$map` over a `$range` of indexes with
`$arrayElemAt`, or `$unwind` with `$sort` and `$group`, still works.

### Sets

```json
{ "$project": { "all": { "$setUnion": [ "$tags", "$wants" ] } } }
```

Over `{tags: ["vip", "eu"], wants: ["eu", "newsletter"]}` that is
`["vip", "eu", "newsletter"]`.

| Operator | Arguments | Result |
|---|---|---|
| `$setUnion` | one or more arrays | every member of any of them |
| `$setIntersection` | one or more arrays | the members of the first that every other holds |
| `$setDifference` | two arrays | the members of the first the second does not hold |
| `$setEquals` | two or more arrays | `true` when all have the same members |
| `$setIsSubset` | two arrays | `true` when every member of the first is in the second |
| `$anyElementTrue` | one array | `true` when any element is true |
| `$allElementsTrue` | one array | `true` when no element is false |

**A member is what `$eq` calls equal.** Each array is read as the set of its
distinct members, and two values are one member exactly when `$eq` and `$in`
would call them equal — the canonical order's equality. So `1`, `1.0` and
`{"$numberLong": "1"}` are one member, every `NaN` is one, `0.0` and `-0.0` are
one, and `null` and `undefined` are one. An array or a document element is a
member as a whole and is compared whole, never flattened: `[1, 2]` and
`[1.0, 2]` are one member, and two documents are one only with their keys in
the same order, as `find` compares them. These are the members `$addToSet`
keeps too ([ADR-186](decisions.md#adr-186--a-sets-members-are-identified-the-way-group-identifies-a-bucket)).

**Results come back first-seen, without duplicates.** A set result lists the
members in the order they first appear, reading the arguments left to right
and each array from its start, and the element kept is that first appearance,
untouched: `{$setUnion: [[3, 1, 3], [1.0, 2]]}` is `[3, 1, 2]`, its `1` still
the integer. `$setIntersection` and `$setDifference` keep the first array's
order. The order is fixed so the same input always gives the same output; a
pipeline that needs another order sorts after.

**Null in, null out; a non-array refuses wherever it stands.** A null or
missing argument makes the result null, the boolean operators included. A
non-array is a `400` even beside a null — a set has no first argument that
could hide the others, so the refusal does not depend on where the bad value
is written.

**A `Decimal128` in a set input is a member by its value**, as `$eq` compares
it: `[Decimal128("5")]` is not a subset of `[1]` and is a subset of `[5.0]`, and
`Decimal128("1.0")` and `Decimal128("1.00")` are one member. Until 0.51.0 a
decimal anywhere in a set input was refused, because the canonical order ranked
one equal to every other number ([ADR-207](decisions.md#adr-207--a-set-operators-member-is-what-eq-calls-equal-its-result-is-first-seen-and-what-it-cannot-compare-it-refuses)).

**`$anyElementTrue` and `$allElementsTrue` read truthiness** as `$and` and
`$or` do: `false`, `null`, `0` and missing are false, and everything else is
true, the empty array included, and an array element is not looked inside.
An empty array is `false` for `$anyElementTrue` and `true` for
`$allElementsTrue`. A stored `Decimal128` element is read like any other
number, false when it is a zero. The argument is one
array, so a literal is written inside the argument list:
`{"$anyElementTrue": [[true, false]]}`, not `{"$anyElementTrue": [true,
false]}`, which is two arguments and refused.

**No cap of their own.** None of these builds more than its inputs already
hold, so the 16 MiB limit on what an expression builds (see
[Strings](#strings)) is not checked here, and the memory limit of the
aggregation still applies.

### Documents as pairs

```json
{ "$addFields": {
    "pairs":   { "$objectToArray": "$attrs" },
    "renamed": { "$arrayToObject": { "$map": { "input": { "$objectToArray": "$attrs" },
                   "in": { "k": { "$toUpper": "$$this.k" }, "v": "$$this.v" } } } } } }
```

**`$objectToArray`** turns a document into `[{"k": name, "v": value}, ...]`,
in the document's field order. Only the top level is turned over; a value that
is a document stays one. An empty document is `[]`; null or missing is null;
anything else is a `400`.

**`$arrayToObject`** is the reverse, and reads two forms: `[["name", value],
...]` and `[{"k": "name", "v": value}, ...]` (the `k` and `v` in either
order). The first element decides the form and every element must use it.
Each of these is a `400` naming the element by its index:

- a form mixed with the other (`element 0 is a [key, value] array, element 1
  is a {k, v} document`);
- an array pair with other than two elements, or a document pair with a field
  besides `k` and `v`, or without both;
- an element that is neither, `null` included;
- a key that is not a string;
- a key holding a NUL, which a BSON field name cannot.

**Any other string is a key, taken as written**: an empty key, a dotted one
(`"a.b"`) and one starting with `$` are accepted, as an object expression,
`$literal` and a stored document accept them, so `{"$arrayToObject":
{"$objectToArray": "$o"}}` gives back `o` whatever its keys. A field path
cannot read such a field (`"$a.b"` is a path, not a name), but
`$objectToArray` can.

**A repeated key keeps its first place and takes its last value**:
`[["a", 1], ["b", 2], ["a", 3]]` is `{"a": 3, "b": 2}`. An empty array is
`{}`; null or missing is null.

### Strings

Beyond `$concat`, `$toUpper`, `$toLower`, `$substr`/`$substrCP`, `$split` and
`$strLenCP`, these are all pure functions of one document ([ADR-260](decisions.md)),
and answer what the reference does. A null or missing operand is null unless the
line says otherwise; a value of the wrong type is a `400` naming the operator.

| Operator | Form | Notes |
|---|---|---|
| `$trim` `$ltrim` `$rtrim` | `{input, chars}` | `chars` is a **set of code points** to strip, not a prefix. Without it: NUL, space, U+0009 to U+000D, U+00A0, U+1680 and U+2000 to U+200A (not U+0085, U+2028, U+2029, U+202F, U+205F, U+3000). `chars: ""` strips nothing; a null `chars` gives null |
| `$indexOfCP` `$indexOfBytes` | `[string, substring, start?, end?]` | Position of the first match, or `-1`; counted in code points or in bytes. `start` and `end` must be non-negative whole numbers. A null string is null; the substring must be a string. **`end` means different things.** `$indexOfBytes` searches the bytes `[start, end)` and finds the substring only when it lies wholly inside them. `$indexOfCP` bounds where a match may *start*: it tries each position from `start` up to, not including, `end` or the end of the string, and the match may run past `end`. So `["abcabc", "bc", 0, 2]` is `1` for `$indexOfCP` and `-1` for `$indexOfBytes`. An empty substring is found at `start` only while `start` is before `end` and before the end of the string for `$indexOfCP` (`["abc", "", 2]` is `2`, `["abc", "", 3]` and `["abc", "", 1, 1]` are `-1`), and up to the end for `$indexOfBytes` (`["abc", "", 3]` is `3`); `["", ""]` is `0` for both |
| `$regexMatch` | `{input, regex, options}` | `true`/`false`; null input or regex is `false` |
| `$regexFind` | same | `{match, idx, captures}` or null; `idx` in **code points**, `captures` one string per group (null for a group that took no part). Each group can be a copy of the whole input, and what is answered counts as in hand, see below |
| `$regexFindAll` | same | An array of those documents, left to right, not overlapping; null input or regex is `[]`. After an empty match the search resumes one code point on, and the search stops when the next one would start at the end of the input, so an empty match at the end is found only when the search that found it began earlier: `a*` over `"abc"` finds `"a"` at 0 and empty matches at 1 and 2 (not 3), `a*` over `"aaa"` finds `"aaa"` only, `b*` over `"ab"` finds empty at 0 and `"b"` at 1, `\b` over `"ab cd"` is 0, 2, 3 and 5, and an empty pattern over `""` finds one empty match. The answer is refused (`413`) when its documents pass 64 MiB as BSON |
| `$replaceOne` `$replaceAll` | `{input, find, replacement}` | `find` is literal text, not a pattern. Any of the three null gives null; an empty `find` matches before the first code point (`$replaceAll`: between every one and at both ends). A result of 16 MiB or more is refused (`413`), worked out before anything is built |
| `$strcasecmp` | `[a, b]` | `-1`, `0` or `1`. **Folds ASCII only**, to upper case: `é` and `É` differ, and `_` sorts above `a`. Null is `""`; a number is read as its text, an integer in full and a double with **six significant digits** as C's `%g` prints it (`1e+21`, `0.3` for `0.1 + 0.2`, `1.23457e+11`, `nan`, `inf`), which is not what `$toString` prints |
| `$strLenBytes` | `string` | UTF-8 length. Null is refused, as `$strLenCP` refuses it |
| `$substrBytes` | `[string, start, length]` | Byte offsets that must fall **between** code points: one inside a character is a `400` (starting or ending index is a UTF-8 continuation byte). A start past the end is `""`; a negative start, and a NaN, infinite or out-of-range start or length, is a `400`; a negative length is "to the end"; a null string is `""`; a number is read as its text, as for `$strcasecmp` |

The regex operators run the engine of the `$regex` filter ([regex
compatibility](query-language.md#regex-compatibility)): no backreferences or
lookaround, the flags `i`, `m`, `s`, `x` and `u` (accepted, and changing
nothing), `\d`, `\w`, `\s` and `\b` read as ASCII, a size limit per pattern, and
the patterns of one pipeline counted against the filter budget of 32. `regex` is a
string (with `options`) or a regex value; flags given in both places are a
`400`. A `regex` that is a constant is compiled, and refused if it is bad, when
the pipeline is parsed; one computed from the document is compiled when it is
evaluated. All three type-check `input`, `regex` and `options` before they
answer null, as the reference does. A regex value can be sent over HTTP as the
Extended JSON `{"$regularExpression": {"pattern": "ab+c", "options": "i"}}`.

**No expression builds a string of 16 MiB or more, or an array over 16 MiB of
BSON.** `$concat`, `$replaceOne` and `$replaceAll` work out the length of their
result first and answer `413` when it is 16,777,216 bytes or more (a string of
16,777,215 passes, as the reference's does; the message names the limit as
16777215 bytes), so a `$reduce` that doubles a
string at each step stops at the limit. `$concatArrays` (and so a `$reduce` that
doubles an array), `$map`, `$zip`, an array literal, `$split` and `$objectToArray`
count what they collect and answer the same `413` past 16 MiB. `$regexFindAll`
answers `413` past 64 MiB of match documents (counted as BSON), the reference's
own limit. The message names what hit which limit, for example `the array $map
builds is 20971520 bytes, over the 16 MiB array limit`. `$range` is bounded by its
bytes, which are worked out before it builds anything; `$zip` is also bounded by
its cells (1,000,000), a `400`.

**No expression builds a document over 16 MiB either.** An object literal,
`$mergeObjects` (also the accumulator), `$setField` and `$arrayToObject` count the
document as they build it and answer `413` at the field that takes it past 16 MiB
(`the document an object literal builds is 18874393 bytes, over the 16 MiB
document limit`), and so do the fields `$addFields`, `$set` and `$project` write. A
computed name that goes through an array (`items.total`) writes its value to every element,
and it is counted at each, before the first is written.
A `$reduce` that doubles an object (`{l: "$$value", r: "$$value"}`) therefore
stops at the step that would pass the limit. The reference shares the copies and
refuses a document only when it is written out; here the copies are real, so the
limit is earlier (see [Deviations](deviations.md)).

**A document a stage completes by adding fields is held to 16 MiB as a whole.** Each value a
`$fill` (values and methods), a `$setWindowFields`, a `$lookup` or a `$graphLookup` adds is held to
16 MiB on its own; two together can make a document no collection could hold. The document is checked
as it is completed and refused `413` at the one that passes the limit, as `$addFields` refuses it:
`the document the stage builds is N bytes, over the 16 MiB document limit`.

**What expressions have in hand is counted, for the whole member.** An operator has all its
operands before it begins, so `{$concatArrays: ["$items", "$items", ...]}` holds a copy of the
field for each. An operator that only looks at its operands (a comparison, `$size`, `$in`, `$sum`,
`$setEquals` and the like), or takes a part of one, reads a field or a variable where it is and
has no copy of it, and neither have `$map`, `$filter`, `$reduce` and `$zip` of what they walk. The
other operands of an operator before its last, what is made to be walked, the variables of a
`$lookup`, those of a `$let` that are read in more than one place, what has been built so far and
the values a document is sorted by are counted together, as an estimate of the memory they take (a
document of many small fields takes many times its BSON). They are drawn from
`aggregate.expression_memory_bytes`, a quarter of the member's memory by default. A request that
needs more is refused with a `413` that names the setting; one that other requests leave too
little to waits for its turn, up to five seconds, and is then refused with `503 timeout`,
`retry: wait`.
`$regexFind` and `$regexFindAll` count here what a search for the groups of their pattern takes,
before they search: it grows with the square of the groups, and a pattern of a few groups takes some
kilobytes ([ADR-317](decisions.md#adr-317--the-work-of-one-small-update-is-not-the-product-of-its-parts-and-ends-at-the-deadline)).
This holds wherever an expression is evaluated, also in the filter of a `find` or a write. See
[Operations](operations.md#memory-of-expressions).

**No value a query builds is deeper than 256 levels** of documents and arrays within each other.
A `$reduce` that nests its value (`{v: "$$value"}`, `["$$value"]`) stops at the step that would pass
the limit, and so do an object or array literal, `$map`, `$zip`, `$objectToArray` and `$setField`, an
accumulator, and a stage that puts its input inside another document, with a `400`: `the document an
object literal builds would be nested deeper than 256 levels, the limit for a value in a query`. A
dotted path has at most 256 names. See [the HTTP reference](http-api.md) for what is counted.

### Getting, setting and merging fields

```json
{ "$addFields": {
    "price":  { "$getField": { "field": { "$literal": "$price" }, "input": "$meta" } },
    "meta2":  { "$setField":  { "field": "tier", "input": "$meta", "value": "gold" } },
    "meta3":  { "$unsetField": { "field": "tmp", "input": "$meta" } },
    "all":    { "$mergeObjects": ["$defaults", "$overrides"] } } }
```

**`$getField`** takes a field name (`{"$getField": "a"}`, which reads
`$$CURRENT`) or `{field, input}`, where `input` is required. The name is a
**name**, never a path: `"x.y"` is a field called `x.y`, and a name that starts
with `$` is written `{"$literal": "$price"}`. It is also a **constant**, as it is
for `$setField` and `$unsetField`: a field path (`{"$getField": "$s"}`), a
computed name (`{"$concat": [...]}`) and a value that is not a string are a `400`
when the pipeline is parsed. A field the document lacks is *missing*: `$type`
says `"missing"` and `$addFields`/`$project` leave the field out. An `input` that
is **missing or is not a document** (a string, an array, a number) is missing, with
no error, so a field that is sometimes a document does not fail the pipeline; a
null `input` is null.

**`$setField`** `{field, input, value}` returns `input` with `field` set: an
existing field keeps its place, a new one goes last. `value` as `$$REMOVE` (or a
missing field path) removes it; null is stored. **`$unsetField`** `{field,
input}` removes. Both give null for a null or missing `input`, and refuse an
`input` that is not a document.

**`$mergeObjects`** merges documents left to right: a later value wins, a key
keeps the place it first had, a nested document is replaced whole, and null and
missing operands are skipped (no operand left is `{}`). A non-document operand
is a `400`. It is also a `$group` accumulator over one expression per document,
with the same rules; a group with nothing to merge gives `{}`.

### Types

**`$type`** answers the type's name: `double`, `string`, `object`, `array`,
`binData`, `undefined`, `objectId`, `bool`, `date`, `null`, `regex`, `dbPointer`,
`javascript`, `symbol`, `javascriptWithScope`, `int`, `timestamp`, `long`,
`decimal`, `minKey`, `maxKey`, and `missing` for a field path that reaches
nothing (or `$$REMOVE`). An integer computed here keeps the reference's width, an `int` or a `long` (see [Integer result widths](#integer-result-widths)).
**`$isNumber`** is true for an `int`, `long`, `double` or `decimal`, and false
for anything else, null and missing included.

### Type conversion

```json
{ "$convert": { "input": "$qty", "to": "int", "onError": 0, "onNull": 0 } }
{ "$toInt": "$qty" }
```

`to` is a type name or its numeric BSON code, as `$type` spells them:
`"double"` (1), `"string"` (2), `"objectId"` (7), `"bool"` (8), `"date"` (9),
`"int"` (16), `"long"` (18). The `$toX` shorthands are the same operator with
the target fixed and no fallbacks. Both exist for two situations that come up
as soon as data arrives from more than one source:

- **A `$lookup` whose keys differ in type across collections** — an order's
  `customerId` stored as text, the customer's `_id` as a number. Convert in an
  `$addFields` before the join: `{ "$addFields": { "cid": { "$toLong":
  "$customerId" } } }`, then `localField: "cid"`.
- **A `$group` by a date that was stored as a string.** `{ "$group": { "_id":
  { "$month": { "$toDate": "$placed" } } } }` — the date operators need a date,
  and `$toDate` makes one out of ISO 8601 text.

**Null in, null out, unless `onNull` says otherwise.** A missing field is null.
**A value with no conversion is a 400, unless `onError` gives a value** — the
error names both types, so `$toInt` of a document says so rather than yielding
null. Neither fallback is evaluated unless it is needed. `onError` covers the
*conversion*, not the `input` expression: `{ "$convert": { "input": { "$divide":
[1, 0] }, ... } }` still fails, because hiding a broken expression behind a
fallback would make a typo look like data.

What converts to what:

| To | From |
|---|---|
| `double` | any number; bool (`0`/`1`); date (epoch milliseconds); string, parsed strictly — `"1.5"`, `"-1e3"`; not `"1.5kg"` |
| `int`, `long` | any number, **truncated toward zero** and refused when out of range — `$toInt` of 2^40 is an error, not a wrap; bool; string as a base-10 integer — `"42"`, not `"1.5"`; date to `long` only (epoch milliseconds never fit an int) |
| `string` | number (a whole double prints as `"2"`, not `"2.0"`; a double prints every digit and never in exponent form, where the reference keeps six significant digits and prints `1e20` as `"1e+20"`: [deviations.md](deviations.md) names it); bool; date as ISO 8601 with milliseconds, `"2026-08-12T13:45:07.250Z"`; ObjectId as 24 hex characters |
| `bool` | a number is `false` when zero, a stored `Decimal128` zero of any sign or exponent included; **everything else present is `true`** — including `""` and `"false"`, which is MongoDB's rule and a trap worth knowing |
| `date` | a number as epoch milliseconds (a double is truncated); a string in RFC 3339 / ISO 8601 with an offset or `Z`, or the looser forms `"2026-08-12"`, `"2026-08-12 13:45:07"` and a missing zone, all read as UTC; an ObjectId's creation time |
| `objectId` | a string of 24 hex characters |

Everything not in the table — an array to a number, a document to a date — is
an error.

**Four rules of the table, on purpose**
([ADR-217](decisions.md#adr-217--the-refusals-and-differences-ruled-to-stay-are-recorded-as-a-set), [Deviations](deviations.md)):

- **An `int` converts to a `date`** (as epoch milliseconds, like a `long` or a
  double): `{$toDate: 1500}` is `1970-01-01T00:00:01.500Z`.
- **`to` is a constant**: a type name or a numeric code. A field path or
  other expression there is a `400` at parse, before any document is read.
- **A string converts to a date in these spellings and no others**: RFC 3339
  with `Z` or a `±hh:mm` offset; a date alone (midnight UTC); a space for the
  `T`; and a time with no zone, read as UTC. `+0500`, `13:45` with no seconds,
  month names and `20260812` are errors.
- **A double converts to a string in plain decimal digits, never exponent
  form**: `1e21` is `"1000000000000000000000"` and `1e-7` is `"0.0000001"`.
  The engine's JSON output prints doubles the same way.

**`decimal` (`Decimal128`)** is a target ([Decimal128 arithmetic](#decimal128-arithmetic)):

- An integer, a boolean and a date (its epoch milliseconds) convert exactly.
- A **double** converts to its exact binary value rounded once to 34 digits,
  half to even (IEEE 754 `convertFormat`): `0.1` is
  `0.1000000000000000055511151231257827`, because that is the double 0.1, not
  the decimal one tenth. To get one tenth, send `{"$numberDecimal": "0.1"}` or
  convert the string `"0.1"`. `2.5` is `2.5`, `100.0` is `100`, `-0.0` is `-0`.
- A **string** is read by the strict parser and is exact or an error: `"1.50"`
  is `1.50` with its two places, and `""`, `"."`, `" 1"`, `"1e"` and a value that
  would need rounding (a nonzero 35th digit, or below `1E-6176`) are conversion
  errors, which `onError` answers.
- A `Decimal128` is itself, the same bytes. A `null` or missing input answers
  `onNull`. Anything else is a conversion error.

A `Decimal128` converts to `double` (the nearest, half to even; `1E+400` is
`Infinity`, `1E-400` is `0.0`), to `long` and `int` (truncated toward zero from
the exact value; `NaN`, an infinity and a value outside the range are
conversion errors), to `string` (BSON's text form, which keeps the cohort:
`2.30`, `1E+3`, `-0`), to `bool` (a zero of any sign or exponent is `false`)
and to `date` (the exact value truncated toward zero to whole milliseconds;
`NaN`, an infinity and a value outside `i64` are conversion errors). To an
`ObjectId` it is a conversion error.

---

## Four behaviours worth knowing

**Field references are `"$field"`; a bare string is a literal.** `{$sum: "$qty"}`
sums the field, `{$sum: "qty"}` sums the constant string. This matches MongoDB,
and the alternative — guessing which was meant — is worse.

**An integer sum stays an integer.** Widening every total to a double would lose
precision above 2^53 and change what `$type` reports, the same reasoning that
keeps documents' integer types intact ([ADR-002](decisions.md)).

**`$avg` skips non-numeric and missing values rather than counting them as
zero.** A field present on half the documents would otherwise halve the mean,
silently. A `Decimal128` is a number and is counted and summed, exactly
([Decimal128 arithmetic](#decimal128-arithmetic)).

**`$group` buckets by value, not by type.** `5`, `5.0` and `5i64` share a
bucket, because they share an index entry everywhere else in this database. The
grouping key goes through the same encoder the indexes use.

---

## Decimal128 arithmetic

`$add`, `$subtract`, `$multiply` and `$divide`, the `$sum` and `$avg`
accumulators, and `$inc` and `$mul` in an update ([Query language](query-language.md#decimal128-arithmetic-in-updates))
do arithmetic on a `Decimal128` ([ADR-252](decisions.md)). It is IEEE 754
decimal128 arithmetic under one fixed context: 34 digits, the format's exponent
range, round half to even, and IEEE's preferred exponents. There is no setting
to change it. It is not a full implementation of the standard, which also asks
for a selectable rounding direction and exposed flags; kimmydb has neither.

**If a decimal is an operand, the result is a decimal.** With no decimal
operand, every result is what it always was.

- **An integer enters exactly.** `Int32` and `Int64` count as themselves, at
  exponent 0.
- **A double enters as its exact binary value, rounded once to 34 digits, half to
  even** (IEEE 754 `convertFormat`), which is also what `$toDecimal` gives. The
  double `0.1` is `0.1000000000000000055511151231257827`; the double's binary
  error is in the digits, where it can be seen. To compute with one tenth, send
  `{"$numberDecimal": "0.1"}`. This rule never reverses an order the comparator
  gives, which the shortest round-trip text of a double (`0.3`) and MongoDB's 15
  digits both can. `{$add: ["$bal", 0.01]}` over `Decimal128("10.00")` shows
  `10.01000000000000000020816681711722`.
- A `null`, `undefined` or missing operand makes the result `null`, as before. A
  string is `400`, `$add needs numbers, found a string`.

**A sum, a quotient and a mean are exact over their operands as converted, and rounded once. A product is a chain of rounded steps.**

- `$add` of any number of operands is one exact sum, and `$subtract` the exact
  sum of `a` and `-b`: `{$add: [1E+34, 0.5, 0.5, -1E+34]}` is `1.0` in every
  order, where adding left to right gives `0E+1`.
- `$multiply` of any number of operands **multiplies left to right and rounds
  each step**, to 34 digits half to even, as MongoDB does and as IEEE 754 defines a
  sequence of operations. It is linear in the number of operands, with no limit
  beyond the request size, and **it depends on the order** where an intermediate
  overflows or rounds: `[1E+5000, 1E+5000, 1E-5000]` is `Infinity` (the first
  step overflows), `[1E+5000, 1E-5000, 1E+5000]` is `1E+5000`, and three factors
  of 34 digits can differ in the last digit from the exact product rounded once.
  An integer is exact and a double enters by the rule above at its position.
- `$divide` rounds the exact quotient once. `$avg` divides the **exact** sum by
  the count and rounds once; it is not `$sum` followed by `$divide`, which
  rounds twice.
- **`$sum` and `$avg` over a group with a decimal give the same bytes under any
  document order, plan and member.** Integers and doubles in such a group are
  converted as above and joined to the exact sum. A group with no decimal sums as
  it always did, in the width of the total: an `Int32` while it fits, an `Int64` past that,
  a double on overflow of `Int64`, or a double.
- Values that are not numbers are skipped, as ever, and an array or a document is
  not read inside.

**The result keeps IEEE's preferred quantum**, so a money field keeps its scale:

| | |
|---|---|
| `1.10 + 1.20` | `2.30` |
| `1.5 + 0.00` | `1.50` |
| `10.00 - 0.50` | `9.50` |
| `1.5 × 1.0` | `1.50` |
| `2.30 / 2` | `1.15` |
| `$sum` of `1.10`, `1.20`, `3` | `5.30` (the least exponent of all the terms; an integer's is 0) |
| `$avg` of `1.10`, `1.20` | `1.15` |

Equal values still compare, group and key as one, so `2.30` and `2.3` are one
`$group` bucket, one `$addToSet` member and one unique-index entry. The bytes
differ, the JSON text differs (`"2.30"` against `"2.3"`), and an update that
changes only which member is stored counts in `modified`
([Query language](query-language.md#decimal128-arithmetic-in-updates)). `$group`'s `_id`, `$min`,
`$max` and `$first` report the first member seen, as they always did, so which
of `2.3` and `2.30` they show depends on document order; `$sum` and `$avg` do not.

**`$round` and `$trunc` quantize** ([Math](#math)): an inexact result shows all 34
digits unless the pipeline cuts it, so `$avg` of `1.00`, `2.00`, `2.00` is
`1.666666666666666666666666666666667`, `{$round: [<that>, 2]}` is `1.67`, and
`1 / 3` is `0.3333333333333333333333333333333333`. `$abs`, `$ceil`, `$floor`,
`$pow`, `$sqrt`, `$exp`, `$ln` and `$log10` take a decimal too and give a decimal,
rounded once.

**Special values follow IEEE 754.** Every NaN result is the one quiet NaN, with
no payload (a signalling or payload NaN in gives the plain NaN out, so a `$sum`
cannot depend on which NaN came first). `Infinity - Infinity`, `Infinity × 0` and
`Infinity / Infinity` are `NaN`; `Infinity + 5` is `Infinity`; `5 / Infinity` is
`-0E-6176` or `0E-6176`. The sum of two zeros is `-0` only if both are. **Any
zero divisor is `400`, `$divide by zero`**, whatever its spelling (`0`, `-0`,
`0E-100`, `0.0`) and whatever the dividend: IEEE would give an infinity or a
NaN, and kimmydb refuses every zero divisor for every number.

**Overflow is `Infinity` in an expression or an accumulator**
(`9.999…E+6144 × 10`), as double arithmetic is, and **refused in `$inc` and
`$mul`**, as an `Int64` overflow is. **Underflow is gradual** and not refused: a
result below `1E-6143` becomes a subnormal, or a zero with exponent `-6176`.

Two things that look like bugs and are not:

- `{$eq: [{$add: ["$bal", {"$numberDecimal": "0.1"}]}, 10.1]}` is `false` when
  `bal` is `10.00`: the sum `10.10` is a decimal, and the double `10.1` is not
  10.1 but `10.0999999999999996447286321199499070644378662109375`.
- `$toDecimal(d)` equals the double `d` only when the double's exact binary
  expansion has at most 34 significant digits (`2.5` does, `0.1` does not).

**Cost.** In a release build a two-operand operation takes about a quarter of a
microsecond for money-sized values (under 20 µs at the extremes of the exponent
range), a `$sum` over 100,000 decimal prices costs about 1.3 times the same over
`Int64`, and a `$multiply` of 100,000 operands takes about 15 ms (a chain of
rounded steps is linear).

---

## `$lookup`

Two forms. The first joins on one key and is a single pass; the second runs a
sub-pipeline per input document and is a nested loop. Reach for the first
whenever the join *is* an equality.

```json
[ { "$lookup": { "from": "customers", "localField": "customerId",
                 "foreignField": "_id", "as": "customer" } } ]
```

`as` is **always an array**, empty when nothing matched. A field whose type
depends on whether anything matched would force every caller to handle two
shapes.

**It is authorized against the collection it names.** A caller with `read` on
`orders` and nothing else is refused — with the same uniform 403 as any other
denial, so a pipeline cannot be used to probe which collections exist. Without
that check a join would be a privilege escalation shaped like a query, routing
around the single authorization point ([ADR-024](decisions.md)).

**A `from` that does not exist reads as empty** (`as` is `[]` for every document) on a node
with no peers, as the reference answers. On a node **with peers** it is a `404` with the
retry hint `elsewhere`, since the collection may have been created through another member
and not have arrived yet; the check for `read` comes first in both cases. `$graphLookup` and
`$unionWith` follow the same rule ([deviations register](deviations.md)).

**The foreign collection is scanned once**, not once per input document. A
per-document join is O(n·m), which on any real pair of collections is the
difference between a query and an outage.

**A document joins under every value its path yields, and under every element
of an array it holds** ([ADR-210](decisions.md#adr-210--a-lookup-key-joins-on-every-value-its-path-yields-and-on-every-element-of-an-array)).
`localField: "items.sku"` over `items: [{sku: "a"}, {sku: "b"}]` joins on `"a"`
and on `"b"`, and `as` holds the union of what each matched; `localField:
"productIds"` over `productIds: [10, 20]` joins on `10` and on `20` (and on the
list itself, for a foreign key that is that list). The foreign side is read the
same way, so a foreign document whose `foreignField` crosses an array, or holds
one, is a candidate under each element, and the two always agree about what a
key is. A field is read as a filter reads it: `{tags: "a"}` matches a document
whose `tags` is `"a"`, is `["a", "b"]`, or is any array holding `"a"`, and a join
on `tags` matches under the same three. Two documents join when a value of one
equals a value of the other, where a value is what the path resolves to and,
if that is an array, each of its elements, **one level down**: an array inside an
array is an element and is not opened. The fields are field paths, not
expressions (`items.sku` is every element's `sku`, and a numeric segment is both
an index and a field name). Four rules decide the rest:

- **A foreign document is attached once.** Met through two elements of one
  input document, or through two of its own, it appears once in `as`, in the
  order the foreign collection is scanned, not the order the elements name
  them in. The reference behaviour does not promise an order here.
- **Nothing at the path joins nothing.** An input document without the field
  attaches nothing, and a foreign document without it is never a candidate; an
  explicit `null` joins an explicit `null`, and **a local `[]` joins as `null`**, so it
  meets a foreign `null` and a foreign `[null]` and not a foreign `[]`, which only a local
  `[[]]` meets (q7s4g:627). A stored `Decimal128` joins by its
  value, like any number: `Decimal128("5.00")` joins `5`, and `[Decimal128("5.0"),
  5]` joins under the one key `5`. (Until 0.51.0 a decimal could not be a key
  and joined nothing.)
- **What is held and what is attached are both charged.** The foreign
  collection is scanned once, and the documents any key of the input needs
  are held in memory, each once, with the keys they join by, charged to the memory
  the request may hold ([The memory limit](#the-memory-limit)). Each document
  attached is a copy, charged before it is made: a join that fans out can attach one
  foreign document to every element of every input document, and is refused, `413`
  naming the array `$lookup` builds, at the first copy the limit does not cover.
  There is no limit on how many documents are attached.

To get one row per element instead, `$unwind` the array first and join each row,
which is a stage more and says what it means: the stage then joins each
element's key alone and `as` holds that element's matches.

**A key is a value, so a missing key is not `null` here.** An input document
that lacks `localField` gets an empty `as` and joins nothing, and a foreign
document that lacks `foreignField` is never a candidate — an explicit `null`
on both sides joins, an absent field on either does not. The [filter rule
that `null` matches a missing
field](query-language.md#1-null-matches-missing-fields) does not reach here:
that rule is about selecting documents, and a join is about matching two
stored values to each other.

### The `let` / `pipeline` form

```json
[ { "$lookup": {
      "from": "lines",
      "let": { "oid": "$_id", "min": "$minQty" },
      "pipeline": [
        { "$match": { "kind": "line" } },
        { "$addFields": { "mine": { "$eq": ["$order", "$$oid"] },
                          "over": { "$gte": ["$qty", "$$min"] } } },
        { "$match": { "mine": true } },
        { "$project": { "_id": 1, "over": 1 } } ],
      "as": "lines" } } ]
```

`let` evaluates each expression **against the input document** and binds the
result under that name; `pipeline` then runs **over the foreign collection**
with those names in scope, and whatever comes out is the `as` array for that
document. Inside the sub-pipeline `$field` and `$$ROOT` are the *foreign*
document, the `let` names are the only way to reach the local one, and every
stage takes them — `$project`, `$addFields`, `$group`, `$replaceRoot` and a
nested `$lookup`'s own `let` included. `let` may be omitted for an uncorrelated
join, and a `$lookup` may not carry both `localField`/`foreignField` and
`pipeline` (or `let`): that is a `400`, kept on purpose ([ADR-217](decisions.md#adr-217--the-refusals-and-differences-ruled-to-stay-are-recorded-as-a-set)). Join
on the key, then reshape the attached array with `$filter` or `$map` in the
following `$addFields`: `{"$addFields": {"unpaid": {"$filter": {"input":
"$unpaid", "as": "i", "cond": {"$eq": ["$$i.paid", false]}}}}}` after an
equality `$lookup` into `unpaid`. The equality join attaches every match
before the filter drops any, so the memory limit below counts what the join
attached. The refusal is revisited if a caller meets that limit.

**A correlated equality is a join; anything else is a nested loop**
([ADR-222](decisions.md)). The sub-pipeline may do anything at all with the
variables, so in general there is no one key to index the foreign side by, and
the stage runs once per input document over the foreign collection, which is
O(local × foreign). The common case is recognised and is not that: when the
leading `$match` holds a clause

```json
{ "$expr": { "$eq": [ <an expression of the foreign document>, <an expression of the let variables> ] } }
```

(either argument first, any expressions, at the top of the `$match` or inside
`$and`, however deeply nested), the stage files the foreign collection in memory
by the first side, once, and looks each input document up by the second. The
first input document is run as a nested loop, so a `$lookup` with a single input
document pays for no table; the table is built for the second. What the join
returns is what the nested loop returns: the same documents, in the foreign
collection's scan order. The cost goes from O(local × foreign) to O(local +
foreign) plus what is attached: 10,000 inputs against 100,000 foreign documents
took 104 s as a nested loop and 86 ms as the join. The other clauses of the
`$match` stay: the ones that name no variable are applied once to the foreign
collection, before the loop, as a `$match` with no variable always was, and
the rest (further `$eq` terms, `$gt`, anything under `$or`) are checked on the
documents the key finds.

The equality is `$expr`'s `$eq`, not the filter's and not the `localField` form's:
numbers are equal across types (`5`, `5.0`), `null` and a missing field are the
same value (so a foreign document without the field joins an input whose variable
is `null`, where the `localField` form joins nothing), `NaN` equals `NaN`, an array
is compared whole (never opened) and a document field by field in order, and a
`Decimal128` is equal to the numbers of its value (`0.1` the decimal is not `0.1`
the double). Every value is filed by its key, which is equal for two values
exactly when `$eq` calls them equal, a decimal included. Any input document whose
evaluation raises runs as the nested loop, which raises exactly what the loop
would, or nothing. A join never raises an error the loop would not.

What does not join runs as the nested loop, bounded by the request's memory and its
[deadline](#the-request-deadline): an `$or` or `$nor` with a variable in it, a comparison other than `$eq`
(`$gt`, `$ne`), a variable read inside an `$elemMatch` body, an `$eq` whose two
sides both read the document and a variable, a `$match` that is not first. For
an equality on one field, the `localField`/`foreignField` form is still the
simplest; the `$expr` form is for a join that has more to say (a key that is
computed, an extra range, a filter on the foreign side) and keeps the pipeline.
A nested `$lookup` inside a sub-pipeline is run for each outer input, so its table
is built again for each. An input document that falls back to the nested loop
costs one scan of the foreign collection.

**The memory limit applies throughout.** The foreign collection, what each sub-pipeline
stage holds and everything attached across all input documents
are charged to the one [memory limit](#the-memory-limit) of the request, so the nested loop
cannot be used to occupy a node's memory by degrees.

**Where `$match` meets `let`.** A `$match` in the sub-pipeline reads the `let`
names (this `$lookup`'s and any enclosing one's) through `$expr`, and only
there: `{"$match": {"$expr": {"$eq": ["$order", "$$oid"]}}}`, at any depth of the
filter, an `$elemMatch` body included, where the element is the document and the
names are bound beside it. The filter language itself has no variables, so a
`$$oid` as a *value* of a clause is refused: any string value beginning with `$$`,
anywhere in a sub-pipeline `$match` outside an `$expr` (a plain equality, inside
`$in` or `$elemMatch`, under `$and`/`$or`/`$nor`, a `$regex` pattern) is a 400
naming it, whether or not the `$lookup` has a `let`. The scope is the
sub-pipeline: a top-level `$match`, and a `find` filter, read `"$$oid"` as the
literal string a stored document may hold and bind no names. There is no
plain-value escape inside a sub-pipeline `$match`, and the register records
that as a deliberate difference from MongoDB ([ADR-217](decisions.md#adr-217--the-refusals-and-differences-ruled-to-stay-are-recorded-as-a-set)). **A stored string
that begins with `$$` is matched there through `$expr` and `$literal`**, which
the expression parser reads as a string and never as a reference:
`{"$match": {"$expr": {"$eq": ["$code", {"$literal": "$$promo"}]}}}`. That
comparison is `$expr`'s `$eq`, not the filter's. A name that is not in scope is
refused, naming it. Variables still bind by need ([ADR-219](decisions.md)): a
name nothing reads is never evaluated, except in a `$lookup`'s own `let`.

**No cross-collection snapshot.** A `$lookup` sees the foreign collection as of
when the stage runs. There are no multi-document transactions in a leaderless
store ([ADR-006](decisions.md)), so there is no consistent snapshot to take —
inherent, not an omission.

---

## `$vectorSearch`

Search a collection by meaning and keep working on the hits. The stage takes the
fields of the [`vector_search` endpoint](vectors.md) and no others: `query` (text,
embedded by the collection's provider) or `vector` (required under `byo`), `k`,
`per_document` and `filter`.

```json
POST /v1/db/shop/coll/products/aggregate
{
  "pipeline": [
    { "$vectorSearch": { "query": "lightweight running footwear", "k": 10 } },
    { "$match": { "price": { "$lt": 100 } } },
    { "$group": { "_id": "$brand", "n": { "$sum": 1 } } }
  ]
}
```

```json
{ "documents": [ { "_id": "acme", "n": 1 } ], "count": 1 }
```

- **It is the source, so it is first.** Anywhere else, and inside a `$lookup`
  sub-pipeline, is a `400` that says so.
- **What enters the pipeline.** Each hit is its source document with two fields
  added, `_score` and `_chunk`, in rank order. If the stored document has a
  field of either name, the stage's value replaces it. With `per_document` above
  1 the same source document enters once per matching chunk, each time with its
  own `_chunk`; the default is one chunk per document. `k` (default 10, at most 1,000, as
  on the endpoint) bounds how many enter; they are charged to the request's
  [memory](#the-memory-limit) as they are read. A document deleted since it was ranked is dropped,
  as on the endpoint.
- **Authorization.** The stage needs `read` on the collection, which carries
  `search`. A caller granted only `search` can use the endpoint but is refused
  by `aggregate`, because a pipeline reads documents. Every refusal is the same
  uniform `403`, naming no action.
- **Embedding.** The same checks and messages as the endpoint: `query` needs a
  server-side provider, and under `byo` the stage needs a `vector` of the
  collection's width.
- **The names of other systems are refused, not aliased.** `queryVector` should
  be `vector` and `limit` should be `k`; `numCandidates` and `index` have no
  equivalent, because KimmyDB has no candidate knob and one vector index per
  collection. Each is a `400` saying so. See [ADR-216](decisions.md).
- **`explain`.** `explain: true` plans the pipeline and reports the vector search as its source; see [Performance](#performance).

---

## Performance

**A leading `$match` is planned exactly as `find` is.** When the first stage is
`$match` — or the first several are, which run as one conjunction — its filter
goes through the same planner and the same access paths: a primary-key lookup
for `_id`, an index for an equality, range or `$in` on an indexed field, a
collection scan otherwise. An indexed leading `$match` reads its candidates and
nothing else, so a pipeline over a large collection costs what its `$match`
admits, not what the collection holds.

```json
[ { "$match": { "city": "London", "placed": { "$gte": "2026-08-01" } } },
  { "$group": { "_id": "$sku", "n": { "$sum": 1 } } } ]
```

With an index on `[city, placed]`, the group sees London's August orders and
the rest of the collection is never touched.

**Only the leading `$match` is pushed down.** A `$match` after `$project`,
`$unwind`, `$group` or any other stage reads the documents *that stage
produced*, and moving it to the source would change what it matches — so it
stays where it was written and runs as an ordinary in-memory filter over what
reaches it. The rule is the same one MongoDB's optimizer follows, and it is
what keeps a pipeline's meaning independent of whether an index exists.

**`explain: true` plans a pipeline and runs nothing** ([ADR-221](decisions.md)).
Send `{"pipeline": [...], "explain": true}`: the answer is `{"explain": {...}}`
with `"executed": false`, **no documents and no count**. It is the only `explain`
that does not run what it explains, and so the only one with no
`documentsExamined`, `documentsMatched` or `indexEntriesRead`: nothing was
examined or read.

```json
{ "explain": { "executed": false,
    "source": { "strategy": "index", "index": "city_1", "indexFieldsUsed": 1,
                "stages": 1, "streams": true,
                "holds": "nothing: each document is passed to the first stage as it is read, ..." },
    "stages": [ { "stage": "$group", "runs": "inMemory", "hold": "state", "state": "groups",
                  "detail": "groups the documents that reach it by the `_id` expression, ...; holds a state, not its input: its groups, one for each distinct key" } ],
    "memory": { "limitBytes": 107374182, "poolBytes": 214748364, "poolUsedBytes": 0 } } }
```

`memory` is what a run may hold (`aggregate.memory_limit_bytes`) and how much of the node's pool
(`aggregate.memory_pool_bytes`) running aggregations have reserved now; a plan reserves nothing.

**`explain` describes the pipeline that runs, and says how each stage runs.** The stages listed are
the ones the executor runs, after it has moved a `$skip` and a `$limit` ahead of the stages they may
pass ([Deviations](deviations.md#skipped-documents-adr-270)) and a `$match` that stands right after a
`$sort` ahead of it, so `[$sort, $match]` is shown as `[$match, $sort]` with the match planned as the
leading match; `explain` shows the pipeline after the documented stage moves. The `hold` of each is not written apart from
the executor: the executor builds its chain of stages from the same function (`pipeline::segments`)
that `explain` reads, so the two do not differ; a test pins what each stage kind and each fused
shape holds, written out apart from that function. The field names that were there are unchanged; the fields below are **new**.

- **`source`** is the plan `find` would make for the leading `$match` (the same
  planner: `strategy`, `index`, `indexFieldsUsed`, `probes`), with `stages` saying
  how many leading stages it took. When a non-multikey index satisfies a `$sort`
  immediately following the leading `$match`, the source absorbs that `$sort` as
  well (`sortByIndex: true`, `stages` incremented by 1, `$sort` omitted from
  `stages`, and no `indexRange`), and streams candidates in index order directly
  to the remaining stages; a `note` says the scan re-checks multikey and unkeyed
  status at run time and falls back to sorting in memory if needed. What a run
  holds of the source is said by:
  - `streams` (new): `true` when the first stage after the leading `$match` (and any index-ordered
    `$sort`) streams or keeps a state, so the source is read a document at a time and none of it is
    held; `false` when that stage blocks (or there is none), when the source is read whole and
    charged to the request's memory as `the source read`. There is no `maxDocuments`: until
    0.76.0 it reported a limit on the number of documents, which there no longer is
    ([ADR-315](decisions.md)); `explain.memory.limitBytes` is the limit a run is held to.
  - `holds` (new): in words, what the read holds; for a pipeline that takes no document of the
    source (a window the reordering made of `$limit` then `$skip`) it says that none is read,
    and there is no `indexRange`.
  - `sourceBound` (new, only when `streams`): the number of documents the pipeline takes of the
    source when that is known before it runs, because a `$skip` and a `$limit` are at its head
    (`skip + limit`, a window moved to the head included). The read ends there, and an inexact
    index range wants that many.
  - `indexRange` (new, only for an index range that is not one complete key or a union of them):
    that the range is read whole to deliver its documents in `_id` order, in time proportional to
    the range, and what its keys are held as: charged to the request's memory as `the index range
    of $match`. With a `sourceBound` the range is read in passes of that many keys, and in larger
    ones while the filter rejects what they find, up to the whole range; with none, every key of
    the range is held while it is read. When the source is read whole (`streams` is `false`) the
    range is read in passes too: the first holds 100,000 keys, or fewer where the memory limit is
    small, and each of the others twice as many as the one before, so a range of which the filter
    leaves little can be larger than what may be held at once. A range too large is refused
    `413`. A `find` over the same range holds its keys as `the index range of the filter`.

  A range plan that used both ends carries a `note`: the scan re-checks the index
  when it runs and falls back to a collection scan if it has become multikey since.
- **`stages`** has one entry for each later stage: it runs in memory, and says what
  it does and how it runs. No counts and no timings: nothing ran. Each entry has (all new):
  - `hold`: `"streams"` (passes one document at a time and holds one), `"state"` (needs all of its
    input but holds a state and not the input) or `"blocks"` (holds its whole input before it emits
    any output). The `detail` ends with the same words.
  - `state` (only for `hold: "state"`): `"counter"` (`$count`), `"groups"` (`$group`, `$bucket`,
    `$sortByCount`: one group for each distinct key, and what each accumulator keeps),
    `"heap"` (a `$sort` followed by a `$limit`, with an optional `$skip` between them) or
    `"reservoir"` (`$sample`, of its `size`).
  - `heapDocuments` (only for a heap): `skip + limit`, the most documents it holds. The `$skip` and
    the `$limit` the heap stands for are listed as stages of their own with `foldedInto` (new)
    naming the `$sort`: they hold nothing more. `[$sort, $project, $limit]` is listed as
    `$sort`, `$limit` and then `$project`, a heap, because the limit has been moved ahead.
  - A `$merge` or `$out` is `"blocks"`: the documents it writes are all held while it writes them.
  - The leading `$match` of a `$lookup` or `$unionWith` sub-pipeline has no `hold`: the stage
    applies it to the foreign documents as it reads them, and its `detail` says so. The stages
    after it are laid out as a pipeline, for each input document of a `$lookup`; a `$facet`
    branch is laid out as a pipeline too.
  - A stage that streams in a `$facet` branch, a sub-pipeline, or after a stage that blocks is
    handed its documents in a `Vec` the stage before it holds; it holds one more at a time, and
    the `Vec` is charged on arrival as `the input` of the first of them and given back as each
    document is taken.
- **`$lookup`** says what it will do: the `localField`/`foreignField` form scans
  the foreign collection once and files it in memory by the key
  (`foreignScanHashed`; no index on the foreign field is used), and the
  `let`/`pipeline` form scans it once and runs its sub-pipeline for each input
  document (`foreignScanNestedLoop`), reading nothing when no document reaches it.
  When the leading `$match` holds a correlated `$eq` ([ADR-222](decisions.md)) the
  strategy is `foreignScanHashJoin`, with `joinKey` (`foreign` and `local`, as
  `$field`, `$$name` or `an expression`), `residualClauses` (how many other clauses
  that read a `let` variable are checked on what the key finds) and `fallback` (the
  run-time conditions under which it runs as the nested loop instead). The
  sub-pipeline's own stages are listed, marked `perInputDocument`. A leading `$match`
  that reads no variable is applied once, in memory, and is never planned. One that
  reads a variable is two entries when part of it does not: `part: independent`
  (`perInputDocument: false`, applied once) and `part: variable` (`true`, per input
  document, or answered from the hash table); with nothing independent it is one
  entry.
- **`$vectorSearch`** is the source: `strategy: vectorIndex`, the collection's
  vector configuration and `queryUsable`, whether a run would take the query as
  sent. It calls no embedding provider and reads no vector, so it cannot say
  whether any is stored.
- **It needs what a run needs**: `read` on the collection and on every `$lookup`
  collection, nested ones included (so it can ask for more than a run that no
  document reaches), and `search` for `$vectorSearch`. Pipelines that fail on data
  when run still plan. There is no `$out` or `$merge`: nothing is written.

---

## The memory limit

What a stage holds decides what a request costs ([ADR-270](decisions.md); the table is in
[Aggregation memory](operations.md#aggregation-memory)). A stage **streams** when it passes one
document at a time (`$match` after the first, `$project`, `$addFields`, `$replaceRoot`, `$unset`,
`$redact`, `$unwind`, `$skip`, `$limit`), **holds a state** when it needs all of its input but not
to keep it (`$group`, `$bucket`, `$sortByCount` keep their groups, `$count` a counter, `$sort`
followed by a `$limit` a heap of `skip + limit` documents, `$sample` a reservoir of its size), and
**blocks** when it holds its whole input (`$sort` with no `$limit` after it, `$bucketAuto`,
`$setWindowFields`, `$densify`, `$fill`, `$facet`, `$lookup`, `$graphLookup`, `$unionWith`, and a
`$merge` or `$out`): a sort has no first element until the last is seen. `$unwind` and `$lookup`
can *grow* their input, which is the other way a stage can cost more than it was given. `find` is
bounded by `MAX_LIMIT`, but a pipeline's input is a whole collection, and a stage that blocks holds
all of it, so without a limit one request could take all the memory on a node. [`explain`](#performance)
says which a stage does.

**The limit is memory, and nothing else.** There is no limit on the number of documents a stage
takes, makes or attaches, or on the number a pipeline answers (until 0.76.0 there was one of
100,000, on every machine and with no setting; [ADR-315](decisions.md)). A machine with more
memory runs larger pipelines, and `aggregate.memory_limit_bytes` says how large.

```json
{ "error": "answer_too_large",
  "message": "the buckets of $group is 107374406 bytes, over the limit of 107374182 bytes one
              aggregation may hold at once (aggregate.memory_limit_bytes); a leading $match
              narrows what is read; $project, $limit or $match after it reduce what later
              stages hold; or raise aggregate.memory_limit_bytes" }
```

**It refuses rather than truncating.** A `$group` over 90% of the input looks
exactly like a `$group` over all of it — the caller has no way to detect the
difference, so a partial answer would be worse than none. It also does not spill
to disk: a pipeline that cannot run should say so immediately rather than
becoming slow in a way that is harder to diagnose than a refusal.

### What one request may hold, in bytes

**Everything a request
holds is charged, as an estimate of the bytes it takes parsed, to one budget of `aggregate.memory_limit_bytes` (half the pool by default; about 100 MiB in a 2 GiB container)**
as it grows, and the request is refused `413 answer_too_large` at the first byte over, naming what held the memory:

| What | Charged | Until |
|---|---|---|
| **The source read** | for a pipeline whose first stage after the leading `$match` blocks (or that has none): each document the leading `$match` or the scan admits, as it is read; the read stops at the one that passes the limit. A pipeline whose first stage streams or keeps a state holds none of its source | the first stage takes the documents (which charges them as its input) |
| **A stage's input** | a stage that blocks: the documents it is given, as they arrive | the stage returns |
| **A stage's output** | a stage that streams holds one document, which is charged as `what the pipeline holds with the document it works on` while the stage has it if it takes more than 64 KiB, and with it the one that is made of it (a fan of `$unwind` charges the document and the elements it has still to hand on); a stage that blocks charges what it builds, as it builds it; a `$sort` with no `$limit` after it also charges the sort keys it reads from each document (the vector of them and each value, at the price a `$sort` followed by a `$limit` charges them for the documents it keeps), as `the sort keys of $sort` | the stage returns |
| **`$group`, `$bucket`, `$sortByCount`; a `$sort` with a `$limit`; `$sample`** | the state: each bucket when it is made, and what `$push`, `$addToSet`, `$firstN`, `$lastN`, `$top*`, `$bottom*`, `$maxN`, `$minN`, `$mergeObjects`, `$min`, `$max`, `$first` and `$last` keep, as it is kept (a `$top` that drops a row gives its bytes back), the first `skip + limit` documents with their keys, the documents of the sample | the stage returns |
| **`$lookup`, `$graphLookup`, `$unionWith`** | the foreign documents read (the read stops at the one that passes the limit) and the keys they are filed under, the keys the input joins by, the values a walk has reached, a copy of the foreign documents for each run of a `$lookup` sub-pipeline (charged before it is made), the arrays attached (each document before it is copied) and the documents appended | the stage returns |
| **`$facet`** | its input, a copy of it for each branch but the last (charged before the copy is made), and what each branch answered; the stages inside a branch charge as any stage does, and each run of a sub-pipeline gives its bytes back when it ends | the stage returns |
| **`$setWindowFields`, `$densify`, `$fill`** | the documents they buffer, the sort keys they take and the values they add; `$densify` charges the documents it would generate before it makes the first | the stage returns; the sort keys of a partition of `$setWindowFields`, and of `$fill` with a method, until it is sorted |
| **The windows of `$setWindowFields`** | what a sliding window keeps of the rows in it, as they come in | the row leaves the window |
| **The columns of `$setWindowFields`, and of `$fill` with a method** | a place for each document and output, and the lists the outputs are worked out from, before they are made: some 130 bytes for each document and output, whatever the document holds; the table of the partitions | the values are in the documents; the lists, until the output is worked out; the table, until the documents are in order |
| **The answer** | the output documents and the JSON each becomes (an estimate of what it takes in memory, and its serialised length), document by document, so an answer that would pass the limit is refused before the rest is built; once built, the documents' bytes are given back and the JSON's are kept. Over MCP the answer is charged as the value it is, and then as all that is written from it: the text for the model, and the response, in which that text and the answer both are, escaped as JSON needs it | the response body has been written or dropped (the client went away) |

A stage's input stays charged until it returns, so `$addFields` over 100,000 documents of 4 KB
peaks at about 1.07 GB charged (input and output, each at the estimate of the parsed size: 1.3 times
the BSON of a 4 KB string document). Exactly, for documents of 4,094 bytes of BSON with one boolean field
added the peak is 1,070,800,000, so they run through `$addFields` under an explicit limit of 1 GiB
(1,073,741,824) and under the derived limit from a container of 19.95 GiB; with a string of 4,096
characters (4,120 bytes) the peak is 1,078,000,000, over 1 GiB, and they need an explicit limit of 2 GiB or
a container of 20.1 GiB. A 2 GiB member refuses them at the source read, an 8 GiB one at `$addFields`. **The source read is
charged whole before any stage runs** for a pipeline that begins with a stage that blocks, and only a leading `$match` narrows it; `[{$count}]`, `[{$limit: 5}]`, `[{$sort}, {$limit}]` and `[{$group}]` over a collection above the limit (about 102 MiB
of BSON on a 2 GiB member) are answered, since their first stage streams or keeps a state; [Operations](operations.md#aggregation-memory) has the
figures and what to do, and [Deviations](deviations.md) the reference's behaviour. The `413` carries
the total held and the limit, and says what to do: `a leading $match narrows what is read;
$project, $limit or $match after it reduce what later stages hold; or raise aggregate.memory_limit_bytes`.
`$facet`'s own 16 MiB cap on its answer, and the 16 MiB bound on one string, array or document an
expression builds, are unchanged: they are per value.

**The node's pool.** Requests also draw on a pool shared by every aggregation on the node,
`aggregate.memory_pool_bytes` (a tenth of the container's memory limit, or of the RAM, by default): a request reserves from it as its own total
grows and returns it when it ends, however it ends (an answer, a refusal, the request deadline,
a panic). A request the pool cannot cover (the node's aggregation memory pool is in use) is **granted
oldest first**: if another request that holds bytes is younger, it waits for bytes to be freed, until its
request deadline; if it is the youngest holder, or its deadline comes first, it is refused `503 timeout` with
`retry: wait` and `Retry-After: 1`. A request that alone would pass the whole pool is refused at once.
The refusal is the same either way: the request is within its own limit, nothing was done, and the same
request is answered when the others have finished. (So three equal requests ramping up against a pool
that holds two answer two and refuse the youngest, where each refused while holding a share could
refuse all three.) Both refusals are counted on `/metrics`
(`kimmy_aggregate_memory_limit_refusals_total`, `kimmy_aggregate_memory_pool_refusals_total`), and
the bytes the pool holds now are `kimmy_aggregate_memory_pool_used_bytes`.

**The unit is an estimate of the memory a parsed document takes, not its BSON size.** A long
string is charged about its BSON size (a 4 KiB string document, 1.3 times); a document of many small
fields is charged what it costs parsed: 100 fields (50 integers and 50 strings of 60 bytes) about 7
times its BSON, **400 integer fields about 24 times**, because each field costs a table bucket, a key
and a value slot whatever the value. So a 2 GiB member (a limit of about 102 MiB) reads about 1,160
such 400-field documents (4 KB of BSON each), not 25,000 ([Operations](operations.md#what-the-limit-refuses-today)).
Per-value limits (16 MiB for a string, an array or a document) stay in BSON bytes. The reference streams documents
through a pipeline and spills its blocking stages to disk; this server holds a pipeline's documents and
refuses what does not fit (see [Deviations](deviations.md)). Streaming the stages that do not block
is planned.

What a stage makes from little is charged before it is made, because a handful of small
documents can become very many: each document `$unwind` emits, each point of a `$densify` range,
each copy a `$lookup` attaches. So are the things a stage keeps beside the documents: the keys
`$lookup` and `$graphLookup` file their foreign documents under, and the values a walk has
reached.

## The request deadline

The memory limit bounds what a pipeline holds, not the time it takes: an
expression that iterates (`$reduce` over `$range` inside a `$map`) can cost
millions of evaluations a document within every cap. A pipeline therefore runs
under the request's deadline, `server.request_timeout_secs` (30 s by default,
[ADR-266](decisions.md)). Every stage looks at the clock as it starts, every
loop in a stage looks at it about every 1 to 10 milliseconds of work, whatever an
iteration costs (the interval adapts: it reads at every iteration that is dear
and every few hundred that are cheap; `$map`, `$filter` and `$reduce` count their
elements, every operator node of an expression counts one and charges what its
arguments hold, nested values included (and so do `$sortArray`, `$zip`, `$trim`,
`$replaceOne`, `$replaceAll` and the array forms of `$firstN`, `$maxN` and
`$stdDevPop`), `$range` counts what it is about to make, and `$sort` is done in
runs of 4,096 documents
with a look between them), and the reads of other collections by `$lookup` and
`$graphLookup` look at it per row; `$unionWith` looks at it per document it
reads and per document it appends, `$sample` in its reservoir and its shuffle,
`$redact` for every document it decides at any depth, `$sortByCount` as
`$group` and `$sort` do, `$bucketAuto` in its sort, `$setWindowFields` in every loop that walks a partition,
`$densify` for each document read and each point it generates (the count of
points it makes before it makes any included), and `$fill` for each document. A pipeline-style update is checked at each of its
stages for each document, until the update's first commit. Past the deadline the pipeline stops and the
request is answered `503 timeout`, the answer the server gives a request it
abandons while waiting, over REST and `/mcp`; its worker is free at once. A
single operation that cannot be split, such as the sort of an array, is charged
by its size before it runs and then runs to its end, so a request is late by that
one operation, never by the number of nodes in an expression or the size of its
body. A regular expression whose size times that of its text is large is run in
steps, with a look between them, and answers the same
([ADR-317](decisions.md#adr-317--the-work-of-one-small-update-is-not-the-product-of-its-parts-and-ends-at-the-deadline)). When the node is stopping, a request still
running ends at the drain deadline's next look, answered `503 node_stopping`.

A trailing `$merge` or `$out` follows ADR-192's rule for a write that commits
more than once: the deadline cuts it only before its first commit. The pipeline
that computes the output and the checks before the target is created are under
the deadline, and a request cut there creates no target and writes nothing
(`503 timeout`). Once the write has begun it goes to its end and is answered
with its counts, even if the deadline has passed ([`$merge`](#merge)). A query
that needs longer than 30 s needs the setting raised.

---

## Not supported

| | Why |
|---|---|
| System variables other than `$$ROOT`, `$$CURRENT`, `$$NOW` and `$$REMOVE` — `$$CLUSTER_TIME`, `$$USER_ROLES`, `$$SEARCH_META`; and `$$DESCEND`, `$$PRUNE`, `$$KEEP` outside a `$redact` | Not built, or valid only inside `$redact`. Refused with a message saying so, rather than as an unknown name |
| `$out`, `$merge` and `$vectorSearch` inside a `$unionWith` sub-pipeline | Refused, `400`. See [`$unionWith`](#unionwith) |
| `$lookup` without `from` (a sub-pipeline that begins with `$documents`) | Refused, `400`. Put the documents in the `$lookup`'s `let` and read them with an expression, or join from a `$documents` pipeline on the database. See [`$documents`](#documents) |
| `$lookup` with both `localField`/`foreignField` and `pipeline` | Refused, by decision ([ADR-217](decisions.md#adr-217--the-refusals-and-differences-ruled-to-stay-are-recorded-as-a-set)). Join on the key, then `$filter`/`$map` the attached array in the next stage |
| Date arithmetic with a `Decimal128` | Refused, `400` (`$add needs numbers or one date, found a Decimal128`) |
| `$merge` with `on` other than `_id`, `whenMatched`/`whenNotMatched: "fail"`, a pipeline `whenMatched`, `let`; `$out` with `timeseries`; a replacing `$out` into a collection with a vector configuration | Refused, `400`, each naming what and why. [`$merge`](#merge), [`$out`](#out), and the [deviations register](deviations.md) |
| `$vectorSearch` anywhere but first, or inside a `$lookup` sub-pipeline | `400`, naming the rule: it is the pipeline's source, in place of the collection scan |
| `$vectorSearch` fields from other systems — `queryVector`, `numCandidates`, `limit`, `index` | Refused, each naming the KimmyDB spelling (`vector`, `k`) or saying there is no such knob: KimmyDB has one vector index per collection ([ADR-216](decisions.md)) |
| `Decimal128` in `$densify`'s field or step | Not built. Refused, `400`; `$setWindowFields` reads a `Decimal128` as a double in `$derivative` and `$integral` and in the standard deviations |
| Index use by a `$match` that is not first | Deliberate — see [Performance](#performance). Only the leading `$match` reads through the planner; a later one filters what reaches it |

---

## From MCP

The `aggregate` tool takes the same pipeline and runs through the same executor
as this route, so an agent cannot reach anything the REST API would refuse it —
including through `$lookup`, which is asserted at both edges.

---

## Next

- [HTTP API](http-api.md) — the endpoint reference
- [Query Language](query-language.md) — the `$match` and `$project` languages
- [Decisions](decisions.md) — ADR-024 on why both edges share one executor,
  ADR-105 on the expression scope
