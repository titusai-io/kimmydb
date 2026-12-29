# Query Language

[← Documentation index](README.md)

MongoDB-style query and update documents. Implemented in `kimmy-query`.

> **Performance note.** Secondary indexes exist — see [Indexes](indexes.md). A
> query with no usable index is still a full collection scan.

---

## How a filter is evaluated

A filter document is parsed into an AST **once**, then evaluated per document —
rather than re-walking BSON for every candidate. The AST is also what the index
planner will read, so parsing is the shared representation, not just a speed-up.

```mermaid
graph LR
    J["JSON filter"] --> B["BSON"] --> P["parse → Filter AST"]
    P --> E["evaluate per document"]
    P --> I["index planner"]
    I --> C["candidates"] --> E
```

---

## Filter operators

### Comparison

| Operator | Meaning |
|---|---|
| `$eq` `$ne` | Equal / not equal |
| `$gt` `$gte` `$lt` `$lte` | Ordered comparison, **within a type group** |
| `$in` `$nin` | Membership in a list |
| `$mod` | `[divisor, remainder]` — a numeric value leaves this remainder |

```javascript
{ "qty": { "$gt": 4, "$lt": 100 } }     // both must hold
{ "status": { "$in": ["new", "paid"] } }
{ "seq": { "$mod": [4, 0] } }           // every fourth
```

**A regular expression among the members of `$in`, `$nin` and `$all` is a pattern.**
A regex literal, `{"$regex": ...}` with or without `$options`, or the Extended
JSON `{"$regularExpression": ...}` in the list matches the strings the field
holds (or the elements of an array field) that match it, united with the field
equalling any of the other members; it also matches a stored regex of the same
pattern and flags, compared as written. `{"s": {"$in": [/^a/, "banana"]}}` matches
`"apple"`, `["apple", "cherry"]` and `"banana"`. `$nin` is the exact complement:
a document whose field is missing or null is in it, unless `null` is listed. In
`$all` every pattern is a clause of its own, beside the values: `{"$all": [/^a/,
/^c/]}` matches `["apple", "cherry"]`. A regex inside an array member
(`{"$in": [[/^a/]]}`) is part of that value and matches nothing. An invalid
pattern is a `400`. A filter that holds one is never answered from an index
(`explain` shows a collection scan), and as the filter of an upsert it seeds
nothing from a pattern. A stored document shaped exactly `{"$regex": ...}`
cannot be found through these operators; `$eq` finds it.

**`$ne` takes no regular expression.** As the operand of `$ne` it is a **`400`**
before any document is read, as it is in the reference; to exclude what a pattern
matches, write `{"s": {"$not": {"$regex": "abc"}}}`. `$eq` compares a regex as a
value. See [Deviations](deviations.md).

**A regular expression written as a field's value is a pattern.** `{"s": /ab/i}`,
which over HTTP is `{"s": {"$regularExpression": {"pattern": "ab", "options":
"i"}}}`, matches the strings `s` holds that match it, as `{"s": {"$regex": "ab",
"$options": "i"}}` does, with the same refusals (an invalid pattern, a possessive
quantifier, a construct the engine does not have: a `400`). Like `$regex`, it matches
the strings that match the pattern and also a stored regex value of the same pattern
and flags, **compared as written** (`{"$regex": "ab", "$options": "mi"}` does not match a stored `/ab/im`,
as in the reference, which compares the two flag strings); no other type matches. `$eq` compares a
regex as a value, `{"s": {"$eq": /ab/}}`.

### Logical

| Operator | Meaning |
|---|---|
| `$and` `$or` `$nor` | Top-level, take arrays of filter documents |
| `$not` | Applied to a **field's** operators, not at the top level. Its document must hold at least one operator: `{"$not": {"score": 8}}` is a `400`: write `$ne` for an equality, `{"$not": {"$elemMatch": {...}}}` for an array of documents (or inside `$pull`), and a dotted path for one embedded document, `{"r.score": {"$ne": 8}}` (`$elemMatch` matches arrays only, so over a single document `{"$not": {"$elemMatch": ...}}` matches it) |
| `$expr` | Top-level, takes an [aggregation expression](aggregation.md#expressions); matches when it is truthy |
| `$jsonSchema` | Top-level, takes a schema document; matches the documents the schema accepts — see [`$jsonSchema`](#jsonschema) |
| `$sampleRate` | Top-level, takes a number from 0 to 1; matches a document when a random draw is below it — see [`$sampleRate`](#samplerate) |

```javascript
{ "$or": [ { "qty": { "$lt": 5 } }, { "status": "urgent" } ] }
{ "qty": { "$not": { "$gt": 100 } } }
```

Top-level fields are implicitly `$and`-ed.

### Element and type

| Operator | Meaning |
|---|---|
| `$exists` | Field is present (an explicit `null` counts as present); a flag of `false`, `0` or a Decimal128 zero means absent |
| `$type` | BSON type, by alias (`"string"`), numeric code (`2`), or an array of either — see [`$type`](#type) |
| `$regex` / `$options` | Pattern match against string values |

### Array

| Operator | Meaning |
|---|---|
| `$all` | Every listed value is equal to the field, or to an element of it: the `$and` of one equality per value |
| `$size` | Array has exactly this length |
| `$elemMatch` | **One** element satisfies all the conditions |

**`$all` is an `$and` of plain equalities.** `{"v": {"$all": [x1, x2]}}` selects what
`{"$and": [{"v": x1}, {"v": x2}]}` selects, each member read as `{"v": x}` is: a scalar
field equal to every member matches (`{"$all": [1, 1]}` matches `v: 1`), a member that
is an array is compared as the whole array (`{"$all": [[1, 2]]}` matches `v: [1, 2]`
and `v: [[1, 2], [3]]`), `null` matches a missing field, and through an array of
documents each member may be held by a different element
(`{"items.sku": {"$all": ["a", "b"]}}` matches `items: [{sku: "a"}, {sku: "b"}]`). It
used to ask that every member be an element of one array value, which matched
nothing for a scalar field, a whole-array member and the documents above.

**`$all` of `$elemMatch` documents holds when the field has an element for each.**
`{"items": {"$all": [{"$elemMatch": {"qty": 5}}, {"$elemMatch": {"sku": "a"}}]}}`
needs an element with `qty: 5` and an element with `sku: "a"`, which may be
different elements; it is the `$and` of the two `$elemMatch` clauses. Every
member has to be an `$elemMatch`: a list that starts with one and holds a value,
a document or a regex is a **`400`** ("$all/$elemMatch has to be consistent"),
and one that holds a value before an `$elemMatch` is a `400` ("no $ expressions
in $all"). A document with another key beside `$elemMatch` is still a value. An
`$elemMatch` reads an element that is itself an array as one value, so
`{"$elemMatch": {"$gt": 1}}` does not look into `[[2, 3]]`, and
`{"$elemMatch": {}}` holds for a document or an array element and for no scalar.
See [Deviations](deviations.md).

**A member document of `$in` or `$nin` with a `$`-led key is a `400`.**
`{"a": {"$in": [{"$options": "i"}]}}` is refused, `cannot nest $ under $in`, as the
reference refuses it; the refusal covers any `$`-led key in a member document
(UNRECORDED beyond `$options`). A regex in one of its shapes is still a pattern. `$eq` of
the whole document is unchanged, and finds a stored document with a `$`-led key.

**An operator document inside `$all` is a `400`.** `{"v": {"$all": [{"$eq": 1}]}}`
(or `$gt`, `$in`, any operator, alone or beside values) is refused, `no $ expressions
in $all`, as the reference refuses it; `$all` lists values to be equal to, and it
used to compare `{$eq: 1}` as a literal document and match nothing. A regex in one
of its shapes is a pattern, an `$elemMatch` member is read as above, and a
document that starts with a plain field is a value.

**A negative `$size` is a `400`.** `{"a": {"$size": -1}}` is refused (`Failed to parse
$size. Expected a non-negative number`), as the reference refuses it; it used to match
nothing. A whole double (`2.0`) is a length, a fractional one is still refused.

**An empty `$all` matches no document.** `{"tags": {"$all": []}}` selects
nothing, as the reference answers it, where "every one of no values" would hold
for any array; a `multi` update or delete by it touches nothing, an upsert by it
seeds nothing, and under `$not` it matches every document. See
[Deviations](deviations.md).

### `$expr` — comparing fields of the same document

Every operator above compares a field with a **constant**. `$expr` takes an
expression from the [aggregation language](aggregation.md#expressions) instead,
evaluates it against the whole document, and matches when the result is truthy
— `false`, `null`, a zero of any numeric type (a stored `Decimal128` zero,
whatever its sign or exponent, included) and a missing field are false,
everything else is true
([Aggregation](aggregation.md#behaviours-worth-knowing)).
That makes it the one clause that can put two fields on either side of a
comparison:

```javascript
{ "$expr": { "$gt": ["$spent", "$budget"] } }                          // over budget
{ "$expr": { "$gt": [ { "$multiply": ["$qty", "$price"] }, 100 ] } }   // line total over 100
{ "status": "open", "$expr": { "$gt": ["$spent", "$budget"] } }        // beside ordinary clauses
```

It goes anywhere a filter clause goes: top level, inside `$and` / `$or` /
`$nor`, and in `$match`. Negation is the expression's own `$not`; the filter
`$not` applies to a field's operators and has nothing to wrap here.

> **Two comparison semantics in one document.** `$gt` inside `$expr` is the
> *expression* `$gt`, not the filter one, and the two disagree in exactly the
> places [rule 3](#3-comparisons-do-not-cross-type-groups) below describes:
>
> - it compares in the **canonical cross-type order** — null below numbers
>   below strings below documents below arrays — so `{$expr: {$lt: ["$a", 0]}}`
>   matches a document with **no** `a`, where `{a: {$lt: 0}}` does not;
> - it compares an array **as a whole**, never element by element, so
>   `{$expr: {$eq: ["$tags", "b"]}}` does not find `"b"` inside `["a", "b"]`,
>   where `{tags: "b"}` does.
>
> The rule of thumb: write `{field: {$op: constant}}` whenever you can, and
> reach for `$expr` when the right-hand side is itself a field or a
> computation.

**An array inside the expression is read element by element.** `{"$expr":
{"$in": ["$status", ["$primary", "$fallback"]]}}` matches when `status` equals
either field's value, and `{"$in": ["$status", ["new", "paid"]]}` compares
against the two constants. To compare against a string that begins with `$`,
write the array as `{"$literal": ["$primary"]}`
([Aggregation](aggregation.md#arrays-and-literal)). An `arrayFilters` entry's
`$expr` reads arrays the same way, `$$<identifier>` inside one included.

**`$expr` inside `$elemMatch` reads the element.** In a document-form
`$elemMatch`, the element is an ordinary document and the body is an ordinary
filter over it, so `{"lines": {"$elemMatch": {"$expr": {"$gt": ["$qty",
"$min"]}}}}` finds the orders where some line's own `qty` is above its own
`min`, and `"$$ROOT"` and `"$$CURRENT"` there name the element. **This is a
KimmyDB extension and stays supported**; a top-level `$expr` with `$map` and
`$anyElementTrue` says the same thing. An evaluation error inside it fails the
request like any other `$expr` ([Deviations](deviations.md), [ADR-217](decisions.md#adr-217--the-refusals-and-differences-ruled-to-stay-are-recorded-as-a-set)).

**Never indexed.** An expression names no field the planner can put bounds on,
so a filter that is only `$expr` is a collection scan. An equality or range
beside it — `{account: "acme", $expr: …}` — still uses the index on `account`,
and the expression is applied to each candidate. `explain` shows which.

**An evaluation error fails the request.** A type violation inside the
expression — `{$add: ["$qty", 1]}` where `qty` is a string — has no truth
value, so the request is refused with a `400` naming the document, the
operator and the type it could not take, and no documents are returned
([ADR-206](decisions.md#adr-206--a-filters-expr-that-cannot-be-evaluated-fails-the-request)):

```
invalid query: $expr cannot be evaluated for the document with _id 3: $add needs numbers, found a string
```

Reading it as "no match", as releases before this one did, made a document
holding bad data indistinguishable from one that does not qualify. The rule
holds wherever a filter is taken: `find`, `count`, `update`, `delete`,
`find_and_modify`, a pipeline `$match` (leading, later, or in a `$lookup`
pipeline), a vector search's `filter`, and the MCP tools. A write it fails
writes nothing, except that a `multi` write keeps the chunks it committed
before reaching the document and answers `500 partially_applied` with this as
the cause (see [HTTP API](http-api.md)).

What counts as an error is the expression language's: a missing field is null
and null propagates, so `{$add: ["$missing", 1]}` is null and the clause is
false, not an error.

**A request fails exactly when its answer depends on a document whose `$expr`
cannot be evaluated**, at the level of filter clauses and inside one `$expr`
alike. For one document: an `$and` (the implicit one between
top-level fields included) is false if any clause is false, an `$or` is true
if any branch is true, `$nor` is the inverse, and `$elemMatch` is true if any
element matches, whatever an expression that could not be evaluated would
have said. Only when nothing else decides does the expression fail the
document. So `{"$expr": …, "kind": "b"}` and `{"kind": "b", "$expr": …}` are
the same request, and over a document whose `kind` is `"a"` neither fails,
whether the collection is scanned or an index on `kind` leaves the document
out: an index can only leave out what a clause without `$expr` excludes.
Within each of these, the clauses without `$expr` are evaluated first and
evaluation stops at the first that decides, so an expression is not even
evaluated where a cheaper clause has answered.

The expression's own `$and` and `$or` follow the same rule, by the same code
([ADR-211](decisions.md)): an `$and` is false if any argument is false, an
`$or` true if any is true, in whatever order they are written, and only when
no argument decides does one that cannot be evaluated fail the document, with
the error of the earliest-written argument that has one. So
`{"$expr": {"$or": [{"$eq": ["$kind", "c"]}, <bad>]}}` and the filter
`{"$or": [{"kind": "c"}, {"$expr": <bad>}]}` are the same question with the
same answer: true on a document whose `kind` is `"c"`, a failure on one whose
`kind` is anything else. `$cond` evaluates only the branch it takes, and a
condition it cannot evaluate fails it, even when both branches are equal.

Which documents the answer depends on is the request's own business:

- **`count`, and a `sort`** (`find_and_modify`'s included), read every document the
  filter admits, so a document whose expression cannot be evaluated, among those
  the other clauses admit, fails them.
- **A `find` with a `limit` and no `sort`, a page, a single-document
  `update` or `delete`, and a `find_and_modify` with no `sort`** stop once they
  have what they return, and a document after that point is not part of the
  answer and is not evaluated.
- **An aggregation** evaluates each `$match` over what reaches it; a
  `$lookup` with no input documents runs nothing of its pipeline. A
  `$limit` that is full ends the read of the source, so
  `[{"$match": {"$expr": <bad>}}, {"$limit": 1}]` answers the first document
  when that one matches; with a `$sort`, or another stage that needs its whole
  input, before the `$limit`, every document is read and the request fails.

### `$mod`

```javascript
{ "n": { "$mod": [4, 1] } }     // n % 4 == 1
```

Exactly two numbers, `[divisor, remainder]`. MongoDB's rules, all of them
tested:

- **Numeric values only.** A string, a null or a missing field never matches —
  and `$not` inverts that, so `{ "$not": { "$mod": [4, 0] } }` matches them.
- **Doubles are truncated toward zero**, on both sides: `8.5` satisfies
  `[4, 0]`, and `[4.9, 0.7]` means `[4, 0]`. A value with no integer at all —
  `NaN`, infinity, past 2^63 — is a `400` in the argument and a non-match in a
  document. A `Decimal128` is truncated the same way, by its exact value:
  `{"$numberDecimal": "8.5"}` satisfies `[4, 0]` and is a divisor of `8`.
  (Until 0.51.0 a decimal argument was refused and a stored decimal never
  matched.)
- **The remainder keeps the dividend's sign**, as in C: `-7` satisfies
  `[3, -1]`, not `[3, 2]`.
- **A zero divisor is a `400`** at parse, rather than a filter that quietly
  matches nothing. So is an array of the wrong length.
- **Arrays match element-wise**, like the comparison operators: `[1, 10, 3]`
  satisfies `[5, 0]` through the `10`.

`$mod` is never index-eligible. A remainder is not a range, so the planner
leaves it to the residual re-check every candidate goes through; an equality or
range beside it still uses the index.

### Bit tests

| Operator | Matches when, of the bits the mask names |
|---|---|
| `$bitsAllSet` | every one is `1` |
| `$bitsAnySet` | at least one is `1` |
| `$bitsAllClear` | every one is `0` |
| `$bitsAnyClear` | at least one is `0` |

```javascript
{ "flags": { "$bitsAllSet": 5 } }         // bits 0 and 2 are both set
{ "flags": { "$bitsAnySet": [1, 3] } }    // bit 1 or bit 3 is set
{ "flags": { "$not": { "$bitsAllClear": 6 } } }
{ "items": { "$elemMatch": { "$bitsAnyClear": 1 } } }
```

The argument is either a **mask**, a non-negative whole number that fits in
63 bits (an `Int32`, an `Int64`, or a double or `Decimal128` with that value),
or an **array of bit positions**, each a whole number from `0` (least
significant) to `63`. Anything else is a `400` naming the operator and what was
found: a negative or fractional mask, a position of `64` or `-1`, a string.
**A BinData mask is refused** ("BinData bitmasks are not supported").

- **The value is read as 64-bit two's complement**: `-1` has all 64 bits set.
  It must be an integer, or a double or `Decimal128` with a whole value that fits an
  `Int64`. A string, `null`, a missing field, a fraction and BinData **never
  match**, with no error (`$not` inverts that).
- **An empty mask (`0`) or position list**: `$bitsAllSet` and `$bitsAllClear`
  match every number; `$bitsAnySet` and `$bitsAnyClear` match none.
- **Arrays match element-wise**, like the comparison operators: `[8, 4]`
  satisfies `{"$bitsAllSet": 4}` through the `4`.
- Never index-eligible. A bit test is a residual predicate every candidate
  goes through; an equality or range beside it still uses an index. It cannot
  appear in a partial index's filter.

### `$jsonSchema`

```javascript
{ "$jsonSchema": {
    "required": ["email", "age"],
    "properties": {
      "email": { "bsonType": "string", "pattern": "@" },
      "age":   { "bsonType": ["int", "long"], "minimum": 0, "maximum": 150 }
    }
} }

// the documents that break it: wrap it in $nor
{ "$nor": [ { "$jsonSchema": { "required": ["email", "age"], "properties": { "age": { "bsonType": "int" } } } } ] }
```

A document matches when the schema accepts it. It stands at the **top** of a
filter, alone or beside other conditions, and inside `$and`, `$or`, `$nor` and
an `$elemMatch` over documents; `{"age": {"$jsonSchema": ...}}` is a `400`,
because a schema describes a whole document (describe the field in
`properties`). It works in `find`, `count`, `update`, `delete`, `$match`, and
anywhere else a filter does.

The dialect is draft-4 JSON Schema with `bsonType`, as other systems read it.

| Keywords | Meaning |
|---|---|
| `bsonType` | A type alias or an array of them (any one holds): `double`, `string`, `object`, `array`, `binData`, `undefined`, `objectId`, `bool`, `date`, `null`, `regex`, `javascript`, `int`, `timestamp`, `long`, `decimal`, `minKey`, `maxKey`, `symbol`, `dbPointer`, and `number` for the four numeric types. `int` does not accept a double of whole value |
| `type` | `object`, `array`, `number`, `boolean`, `string`, `null`, or an array of them. Not on the same level as `bsonType`: both together are a `400`, and so is a name listed twice |
| `enum` | A non-empty array of distinct values; the value must equal one, by the sort order, so `1` equals `1.0` and `Decimal128("1.00")`. Embedded documents are equal when they hold the same fields with equal values **in any order**: `{x: 1, y: 2}` equals `{y: 2, x: 1}`. Listing a value twice (`1` and `1.0` are one value) is a `400` |
| `required` | A non-empty array of distinct property names that must be present |
| `properties` | A schema for each named property. **A property the document lacks is not tested**: only `required` asks for it |
| `additionalProperties` | `false`, `true`, or a schema for the properties that neither `properties` nor `patternProperties` names |
| `patternProperties` | A schema for every property whose name the pattern matches (a search, not a full match); a property both named and matched answers to both |
| `minProperties` `maxProperties` | The number of properties |
| `dependencies` | For a property that is present: an array of properties that must be too, or a schema the whole document must satisfy |
| `minimum` `maximum` | Inclusive bounds on a number; with `exclusiveMinimum: true` or `exclusiveMaximum: true` beside it, exclusive. The flag needs its bound |
| `multipleOf` | A number above zero. The remainder is taken exactly, a double read to 15 significant digits first; see below |
| `minLength` `maxLength` | The length of a string in characters (code points) |
| `pattern` | A string pattern, searched for in the value: `"b"` matches `"abc"`, `"^b$"` does not |
| `items` | A schema for every element, or an array of schemas for the elements by position |
| `additionalItems` | With an `items` array, `false`, `true` or a schema for the elements past it. Ignored beside a single `items` schema |
| `minItems` `maxItems` | The number of elements |
| `uniqueItems` | `true`: no two elements are equal, by the sort order, so `1` and `1.0` are one element, and two documents with the same fields and values in another order are one element |
| `allOf` `anyOf` `oneOf` | A non-empty array of schemas: all, at least one, exactly one |
| `not` | The value must not satisfy the schema |
| `title` `description` | A string, read and ignored |

**What each keyword tests depends on the value.** A keyword written for one
type, such as `minLength`, `items` or `required`, does not apply to a value of
another type and is ignored for it, as in draft 4: `{"minLength": 3}` accepts
the number `5`. Put `bsonType` beside it to require the type.

**Everything else is refused when the filter is parsed**, by name, with a `400`
that says the keyword is not supported and where it stands: `$ref`, `$schema`,
`default`, `definitions`, `format`, `id`, `contentMediaType`, and any keyword
not in the table, wherever it is nested (`properties`, `items`, `allOf`, ...).
A keyword is never skipped, so a schema that parses is a schema that is
evaluated in full. A property named `format` or `$ref` is a name, not a keyword.
Every argument is checked as well: `required` is an array of distinct strings,
`minLength` a non-negative whole number, an unknown `bsonType` is refused with
the list of names, and so on.

- **Numbers compare by value across types**, `Decimal128` included, as the
  comparison operators do: `{"minimum": 1}` accepts `Int32(1)`, `Double(1.0)`
  and `Decimal128("1.00")`; the double `0.1` is above the decimal `0.1`. A NaN
  sorts below every number, so it is below every `minimum` and under every `maximum`.
- **`multipleOf`**: both numbers are read as decimals and the remainder is taken
  exactly. An `int`, a `long` and a `Decimal128` are read as they are
  (`Decimal128("0.30")` is a multiple of `Decimal128("0.1")`; an `Int64` is never
  read through a double). A double is first rounded to 15 significant decimal
  digits, so the double `0.3` **is** a multiple of the double `0.1`, `19.99` of
  `0.01` and `4.35` of `0.05`, as they read when written, and `0.35` is not a
  multiple of `0.1`. A cents rule written with doubles therefore accepts every
  price to the cent. A NaN or infinity is a multiple of nothing, and a huge double
  such as `1e300` is a multiple of `0.5` (it is a whole number) and of nothing that
  does not divide a power of ten.
- **Limits.** A schema nests at most 32 levels (the outermost is level 1), a `400`
  beyond. Evaluation follows the schema, so a deeply nested document costs no more
  depth. `pattern` and `patternProperties` use the same engine and the same limits
  as [`$regex`](#regex-compatibility), `\d`, `\w` and `\s` read as ASCII included: a pattern
  with a backreference or a lookaround, or one over the size limit, is a `400`, and a filter's patterns, `$regex` and schema together,
  are counted against its 32. `uniqueItems` sorts a reference to each element, so
  it takes time n log n and at most 8 bytes per element, bounded by the 16 MiB
  document limit.
- **Never index-eligible.** A schema is a residual predicate every candidate goes
  through, so it neither selects a key range nor narrows one; an equality or range
  beside it still uses an index. It cannot appear in a partial index's filter.
- Inside an `$elemMatch` or a `$pull` condition it tests an element that is a
  document; a scalar element never satisfies it. An `arrayFilters` entry
  **refuses** it, both as `{"$jsonSchema": ...}` and under the identifier
  (`{"e": {"$jsonSchema": ...}}`): an entry takes field conditions, `$expr` and
  `$and`/`$or`/`$nor`, and a schema under a field is the field-level use that is
  a `400` everywhere. Filter the elements with `$elemMatch` in the query filter.

### `$sampleRate`

```javascript
{ "$sampleRate": 0.33 }
```

Matches a document when a draw from `[0, 1)` is below the rate, so about a third of the documents it is tried on here: a different third each time. A rate of `0` matches nothing and `1` everything. The rate is an int, long, double or decimal from 0 to 1 (a decimal is read as its nearest double); a number outside it, a `NaN`, and anything that is not a number are `400` (`numeric argument to $sampleRate must be in [0, 1]`, `argument to $sampleRate must be a numeric type`).

It stands at the **top** of a filter, alone or beside other conditions, and inside `$and`, `$or` and `$nor`, in `find`, `count`, `update`, `delete`, a `$match` and a `$lookup` sub-pipeline. It is a clause on the whole document, not on a field: `{"g": {"$sampleRate": 0.5}}` is a `400`, as is one inside an `$elemMatch` (`$sampleRate can only be applied to the top-level document`), in `$expr` (it is a filter operator; the expression is [`$rand`](aggregation.md#random-numbers-and-samplerate)) and in an `arrayFilters` entry. The draw is taken for each document each time the filter is tried on it, from the same source as `$rand`; there is no seed. It is never index-eligible and cannot appear in a partial index's filter.

### `$type`

```javascript
{ "mixed": { "$type": "int" } }
{ "mixed": { "$type": 16 } }                  // the same, by code
{ "mixed": { "$type": ["int", "string"] } }   // either — the array unions
{ "mixed": { "$type": "number" } }            // int, long, double or decimal
```

The argument is an **alias, a numeric BSON code, or an array of them**. An
array is a union: the document matches when the value is any one of the listed
types, and aliases and codes may be mixed in it. An empty array is a `400`,
because it lists no type. A code is a whole number of any numeric type, so `2.0`
and `Decimal128("2")` are the code `2`; anything else — a fractional or non-finite
number, a bool, a nested array — is a `400` at parse.

| Kind | Alias and code |
|---|---|
| Numbers | `int` 16, `long` 18, `double` 1, `decimal` 19; and `number`, which is all four and has no code |
| Text and bytes | `string` 2, `binData` 5 |
| Structure | `object` 3, `array` 4 |
| Identity and time | `objectId` 7, `date` 9, `timestamp` 17 |
| Other | `bool` 8, `null` 10, `regex` 11, `javascript` 13, `javascriptWithScope` 15, `undefined` 6, `minKey` −1, `maxKey` 127 |
| Legacy | `dbPointer` 12, `symbol` 14 |

`javascript` (code 13) matches code with no scope, and `javascriptWithScope` (code 15)
matches code with a scope, each only itself, as the reference answers them; `javascript`
used to hold for both forms. Code 12 matches nothing a client can store. **`number` is an alias
for the four numeric types at once**: it is expanded when the filter is
parsed, so `{"$type": "number"}` and `{"$type": ["int", "long", "double",
"decimal"]}` are the same filter, and it mixes with other aliases and codes in
an array. It is a `$type` alias only: `$convert` takes a single target type
and does not accept it. And **`int` and `long` are different types**, so a value written
as `{"$numberLong": "42"}` is not matched by `{"$type": "int"}`; see [The JSON
boundary](http-api.md#the-json-boundary) for which one a plain JSON number
becomes.

**An unknown alias is refused, as an unknown code is.** `{"$type": "boolean"}`
is a `400` — `unknown $type alias "boolean"`, followed by the aliases there
are — as `{"$type": 999}` is a `400` naming the code. Names are
**case-sensitive and exactly as spelled above**, so `"Int"` and `"bindata"`
are each refused too. An empty result therefore means that nothing is that
type, and never that the spelling was wrong. The aliases are the names a
stored value can report, which include `symbol` and `dbPointer`, plus
`number`. [`$options`](#regex-compatibility) is checked the same way: a flag
other than `i`, `m`, `s`, `x` and `u` is a `400`. Earlier releases accepted both,
and matched nothing, or compiled without the flag.

**The quoted slot in `unsupported operator "…"` holds the operator and nothing
else**, as the request spelled it, so a client can match or log it. Where there
is more to say, it follows after a colon: a partial index's filter refuses `$or`
as `unsupported operator "$or": it cannot appear in a partialFilterExpression:
…`, and an expression refuses `$$CLUSTER_TIME` as `unsupported operator "$$CLUSTER_TIME": a
system variable this build does not have; …`. Before 0.41.0 some refusals put
that whole sentence inside the quotes.

**`$type` is applied to array elements as well as to the value**, which
follows from [rule 2](#2-paths-traverse-into-arrays) and is the consequence
worth stating: `{"mixed": [1, 2, 3]}` matches `{"$type": "array"}` **and**
`{"$type": "int"}` at once. So `$type` does not partition a collection —
summing the counts of every type over a field double-counts every
array-valued document. The descent is one level: an element of an element is
not examined, so `{"mixed": [[1]]}` is an `array` and not an `int`. Use
`$elemMatch` when the question is about one element rather than any of them.

A **missing** field matches no type at all, `"null"` included; `{"$type":
"null"}` is how an explicit `null` is told apart from an absent field, where
`{"mixed": null}` matches both ([rule 1](#1-null-matches-missing-fields)).

`$type` is never index-eligible — a type is not a key range — so it is left
to the residual re-check, exactly as `$mod` is.

---

## The three rules that surprise people

Everything below is standard MongoDB behaviour, faithfully reproduced — and each
is the kind of thing that quietly produces wrong results if you assume
otherwise. All three are covered directly by tests.

### 1. `null` matches missing fields

```javascript
{ "a": null }
```

matches `{ "a": null }` **and** `{ "b": 1 }` — a document where `a` is absent
entirely. It does not match `{ "a": 1 }`.

Use `$exists` when you need the distinction:

```javascript
{ "a": { "$exists": true  } }   // present, possibly null
{ "a": { "$exists": false } }   // genuinely absent
```

`$ne` inherits this: `{ "a": { "$ne": 1 } }` matches documents with no `a` at
all.

Through an array of documents, **an element that lacks the field reads as `null`**:
`{"a.c": null}` matches `{a: [{c: 5}, {d: 1}]}`, because the second element has no
`c`. A parent that is missing, a scalar, or itself `null` lacks the field the same
way. What contributes nothing, and so is neither a value nor a `null`, is an empty
array and an array element that is not a document (a number, a string, a `null`, a
nested array): `{a: []}` and `{a: [1, 2]}` do not match `{"a.c": null}`, and `{a:
[{c: []}]}` does not either (its `c` is an empty array, not a missing one).
`$exists: true` asks whether any value was reached, so it is the complement of
`$exists: false` and of none of the null forms. `$gte: null` and `$lte: null` read
a lacking field as `null` as an equality does; `$gt: null` and `$lt: null` match
nothing. See [Sort and projection](#sort-and-projection) and
[Indexes](indexes.md#what-gets-indexed) for what a sort and an index make of the same
path.

### 2. Paths traverse into arrays

```javascript
// Document
{ "items": [ { "sku": "a", "qty": 1 }, { "sku": "b", "qty": 9 } ] }

{ "items.sku": "b" }        // ✓ matches — any element may satisfy it
{ "tags": "b" }             // ✓ matches { "tags": ["a","b","c"] }
{ "qty": { "$gt": 8 } }     // ✓ matches { "qty": [1, 5, 9] }
```

Which leads directly to the `$elemMatch` distinction:

```javascript
// ✓ matches — conditions satisfied by DIFFERENT elements
{ "items.sku": "a", "items.qty": 9 }

// ✗ does NOT match — requires ONE element to satisfy both
{ "items": { "$elemMatch": { "sku": "a", "qty": 9 } } }
```

`$elemMatch` also has a scalar form for arrays of primitives:

```javascript
{ "n": { "$elemMatch": { "$gt": 5, "$lt": 10 } } }
// ✓ [1, 7, 20]  — 7 is inside the range
// ✗ [1, 20]     — they straddle it, but neither is inside
```

**A position is `0`, or a digit from 1 to 9 followed by digits, in every read.** `00`,
`01`, `+0` and `-1` are field names, not positions (`{"a.01": 5}` reads the field
named `01`); a run of digits too long for a number is a position past every end,
never an error. An [update](#update-operators) path writes by position and reads
`00` and `01` as positions, so the two rules differ there by design. Then:

- **A filter reads a position both ways**: `{"items.0.sku": "a"}` matches when the
  first element's `sku` is `"a"` *or* when any element has a field named `0` whose
  `sku` is, whether the position is inside the array or past its end. A leaf array
  reached by a position is compared **whole** (`{"a.0": 1}` does not match
  `{a: [[1, 2]]}`), where one reached by a name is searched by its elements.
- **A [sort](#sort-and-projection) key reads a position inside the array as that
  element only**, and past the end as the field of that name in each element. A
  position inside an array beside a document element that holds a field of that name
  is refused: see [Sort and projection](#sort-and-projection).
- **An index key** reads a position as a sort key does ([Indexes](indexes.md#what-gets-indexed)).
- **Every other reader of a field path now reads a position by the same rule**, a behaviour
  change that no recording covers (UNRECORDED for each): the `path` of `$unwind`, the
  `localField` and `foreignField` of `$lookup` and the `connectToField` of `$graphLookup`, the `field` of `$densify`
  and `$fill`, the `partitionBy`, `sortBy` and `output` fields of `$setWindowFields`, the array
  of a positional projection (`items.$`), the vector index's source field, and the date field of
  a TTL index when it re-checks a document before deleting it, so that its recheck reads what
  its keys were taken from. `{"$unwind": "$a.01"}` reads a field named `01` where it read the
  second element. **`$graphLookup`'s `connectFromField` is the exception: it keeps `00` and `01` as positions** (`a.00` over `[[1]]` links to 1: q7s4i 343; UNRECORDED beyond that case). An update path is not one of them: it reads and writes `00` and `01` as
  positions.
- A [projection](#sort-and-projection) path and an aggregation expression read a
  numeric segment as a field name only, never a position — `{"items.0": 1}` and
  `$items.0.sku` both name a field called `0` in each element; see
  [aggregation.md](aggregation.md#arrays).

### 3. Comparisons do not cross type groups

```javascript
{ "a": { "$gt": 1 } }        // ✗ does NOT match { "a": "text" }
{ "a": { "$lt": "m" } }      // ✗ does NOT match { "a": 5 }
```

Strings sort after numbers in canonical order (used for *sorting*), but
comparison operators are type-restricted. Equality, by contrast, *does* span
numeric types — `5`, `5i64`, and `5.0` are all equal.

**A NaN is ordered against no number.** `{"v": {"$lt": 5}}` and `{"v": {"$gt": -Infinity}}`
do not match a document holding `NaN` (a double's or a decimal's), `{"v": {"$gt": NaN}}`
matches nothing, and `$gte` and `$lte` of `NaN` match the NaNs and nothing else, as the
reference answers them. A NaN used to sort below every number in a comparison as well, so
every `$lt` and `$lte` returned the NaN documents. A **sort**, and the order of an
index, still place a NaN below `-Infinity`: only the comparison operators changed, and a
partial index's filter holds a NaN exactly where the same filter's `find` returns it.

**`MinKey` and `MaxKey` are ordered against every type.** As the bound of `$gt`,
`$gte`, `$lt` or `$lte` they compare with a number, a string, `null`, a regular
expression, an array and a document alike, and a missing field reads as `null`:
`{"v": {"$gt": MinKey}}` matches every document except one whose `v` is a `MinKey`
(a document without `v` included), `{"v": {"$lte": MaxKey}}` matches every document, and
`$lt` of `MinKey` and `$gt` of `MaxKey` match none. They used to share a type group with the
regular expressions and the code types and so matched those and nothing else. A partial
index's filter takes the same rule, and a bound of this kind no longer proves that
the field is present.

**`$gte` and `$lte` of `null` match a missing field.** `{"v": {"$gte": null}}` and
`{"v": {"$lte": null}}` match a `null`, a `[null]` and a document without `v`, as
equality with `null` does; `$gt` and `$lt` of `null` match nothing. A partial index's
filter holds the same documents, and such a bound does not prove that the field is
present.

**A regular expression is not a range operand.** `{"v": {"$gt": /a/}}` (and `$gte`,
`$lt`, `$lte`) is a `400`, `Can't have RegEx as arg to predicate over field 'v'.`, as
the reference answers it. It was read as a value of its own group, ordered among the
other regular expressions, `MinKey` and `MaxKey`, and a partial index's filter takes
the same refusal. `$eq` and a regex written as a field's value are unchanged.

**Numbers compare by their exact values, a `Decimal128` included.** Every
number — `int`, `long`, `double` and `decimal` — denotes one exact value, and
equality, the comparison operators and the [sort order](#sort-and-projection)
compare those values: `5`, `5i64`, `5.0` and `{"$numberDecimal": "5.00"}` are
equal, and a decimal sits among the integers and doubles where its value puts
it. A `Decimal128` is an operand like any other number — a bare equality,
`$eq`, `$ne`, `$gt`, `$gte`, `$lt`, `$lte`, `$in`, `$nin` and `$all`, inside a
document or array literal, under `$not` and `$elemMatch`, as an `_id`, and as
a literal in a `$expr` — and an index over a path holding decimals keys them,
so a range with decimal bounds is answered from the index.

**`0.1` the decimal is not `0.1` the double.** A double holds a binary
fraction: the double written `0.1` is exactly
0.1000000000000000055511151231257827021181583404541015625. So, against a
document holding `{"v": {"$numberDecimal": "0.1"}}`:

| filter | result |
|---|---|
| `{"v": {"$numberDecimal": "0.1"}}`, `{"v": {"$numberDecimal": "0.10"}}` | matches: one value, two spellings |
| `{"v": 0.1}` | does not match |
| `{"v": {"$lt": 0.1}}`, `{"v": {"$ne": 0.1}}` | matches: the decimal is below the double |

A value a double holds exactly does match: `{"v": {"$numberDecimal": "1.5"}}`
matches `{"v": 1.5}`. Comparing exact values is the only rule that is
transitive — rounding the double to the decimal's precision first would make
`0.1` the decimal equal `0.1` the double, and that double equal
`0.10000000000000001` the decimal, while the two decimals differ — and a sort
and an index need a transitive order. MongoDB compares the same way. Store a
decimal where a value is decimal by nature (money), and compare it with
decimal operands.

**Before 0.51.0** the order ranked a stored `Decimal128` equal to every number,
so `{"v": {"$eq": 999999}}`, `{"v": {"$gte": 999999}}` and `{"v": {"$in": [42]}}`
matched one and `{"v": {"$ne": 999999}}` could not exclude it, and a
`Decimal128` operand was refused (`cannot be compared in a filter`). Both are
gone: the results of such filters change, under every command that takes a
filter — `find`, `count`, `update`, `delete` and `$match`
([Compatibility](compatibility.md)). `deleteMany({"v": {"$ne": 999999}})`
now deletes the documents holding a decimal, where it kept them.

---

## Update operators

An update is **either** operators **or** a whole replacement document, never
both — mixing them is rejected rather than guessed at. A third form, an
**array of aggregation stages**, computes the new document from the old one:
see [Pipeline updates](#pipeline-updates).

| Operator | Behaviour |
|---|---|
| `$set` `$unset` | Set / remove, at any dot path |
| `$setOnInsert` | Set only when an upsert inserts; ignored on a match |
| `$inc` `$mul` | Arithmetic; a missing field starts at `0` (`$inc` creates it as its operand, `-0.0` included). A `Decimal128` on either side makes the result one: see [Decimal128 arithmetic in updates](#decimal128-arithmetic-in-updates) |
| `$min` `$max` | Set only if smaller / larger, in the [canonical order](#3-comparisons-do-not-cross-type-groups), a `Decimal128` by its exact value: `$max: {v: 5}` over a stored `Decimal128("1.5")` sets `5` |
| `$push` | Append; `{"$each": [...]}` appends several, with `$position`, `$sort`, `$slice` |
| `$addToSet` | Append only if not already present, where a member is identified as `$group` identifies a bucket ([ADR-186](decisions.md#adr-186--a-sets-members-are-identified-the-way-group-identifies-a-bucket)), by value: `2`, `2.0` and `{"$numberDecimal": "2.00"}` are one member, and `0.1` the decimal and `0.1` the double are two; takes `$each` |
| `$bit` | Bitwise `and`, `or`, `xor` of an integer field: `{"$bit": {"flags": {"or": 4}}}`. See [`$bit`](#bit) |
| `$pull` `$pop` | Remove matching elements / one end (`$pop` takes `1` or `-1`, as an integer or as the double `1.0` or `-1.0`; any other number is a `400`). A plain value matches by value, a `Decimal128` included: `$pull: {t: 5}` over `[Decimal128("1"), 2]` keeps both, and `$pull: {t: Decimal128("1")}` removes `1`, `1.0` and `Decimal128("1.00")`. A document of operators is a condition, `$pull: {scores: {$gte: 6}}`, and a document of fields is a query on each element, `$pull: {results: {score: 8}}`. See [`$pull`](#pull-a-value-a-condition-or-a-query) |
| `$pullAll` | Remove every element equal to **any** value in a list, by value as `$pull` matches |
| `$rename` | Move a field |
| `$currentDate` | Set to the server's current time |
| `$`, `$[]` / `$[<identifier>]` in a path | Address array elements — see [Positional updates](#positional-updates) |

```javascript
{ "$inc": { "qty": -1 }, "$push": { "history": "shipped" } }
{ "$pullAll": { "tags": ["draft", "stale"] } }
```

**New fields are sorted.** A field an update adds goes after the fields the
document already had, and the new fields of a level are sorted, whichever
operator adds them and in whatever order the request writes them:
`{"$set": {"b": 1, "a": 2}, "$inc": {"c": 1}}` over `{_id: 1}` gives `{_id, a,
b, c}`, and `{"$set": {"b.y": 1, "b.x": 2}}` gives `b: {x, y}`. Fields already
there keep their place, and a document given as a value keeps its own order.
Sorted means by bytes, except that two names that both begin with a digit from `1` to
`9` are ordered by length first (the shorter first) and then by bytes; nothing else is
read, no numeric value and no class of digit-only names (q7s2u, q7s2v, q7s2w). So
`{"$set": {"10": 1, "9": 1, "1": 1, "a": 1, "B": 1}}` gives `{_id, 1, 9, 10, B, a}`,
`s.10`, `s.9`, `s.b` give `s: {9, 10, b}`, `2`, `10`, `1a` give `2, 10, 1a`, `010` and `-a`
are before every name led by `1` to `9` (`010, 2, 10, 1a`; `-a, 1`), `1a` is before `100`, and
`01` is before `1`. The length counts bytes (`1é` is three: `99, 1é`, `100, 1é` and `1a, 1é` in q7s4k (h)). The order is the same whatever order the request lists the names in.
An upsert stores `_id` first, then the fields its filter implies, sorted, then
every field the update adds (`$set`, `$setOnInsert`, `$inc`, the other
operators), sorted together. The nested fields a dotted filter key seeds are
sorted at every level too (`{"a.c": 1, "a.b": 2}` seeds `a: {b, c}`), while a
whole document given as the value of a key (`{"a": {"c": 1, "b": 2}}`) keeps
its own order. The filter's own fields at the top level are in plain byte order
(`10` before `9`), and the fields the update creates follow them. A [pipeline update](#pipeline-updates) adds the
fields its stages write in the order they are written, but an upsert's seed is
sorted for it as for operators (`_id`, then the filter's fields by name); a
replacement upsert keeps none of the filter's fields but `_id`.

**A numeric segment addresses an array element, at any depth, and nothing is
written below a scalar.** `{"$set": {"grid.0.1": 9}}` over `grid: [[1, 2], [3,
4]]` sets the inner element, and `$inc`, `$unset` and `$push` reach it the same
way; writing past the end of an array pads it with `null`, and a position past
the end of an outer array appends a document keyed by the next segment
(`grid.2.0` adds `{"0": 9}`). Where the field is absent or a document, a
numeric segment is a field name, as in `{"$set": {"x.0": 1}}` giving `x: {"0":
1}`. A `$set`, `$inc` or `$push` whose path goes **below a scalar, a `null` or
an array element that is not a document** is a `400`, `cannot create field 'y'
in element {a: 5}`, and the document is unchanged; before, the scalar was
replaced by a document. `$unset` below a scalar changes nothing.

**What an index is, and how far past the end a write may go.** A segment is an
index when it is a non-empty run of ASCII digits, leading zeros allowed (`00`
and `01` are indexes 0 and 1); a segment with a sign (`+0`, `+5`) is a field
name. On an array a field name cannot be created: `$set` and `$inc` are a `400`
(`cannot create field '+0' in element {arr: [ 7, 8 ]}`), `$unset` changes
nothing, and a `$rename` source through it is the traverse refusal. A write
through an index into an array is refused, with the document unchanged, when the
index is more than 1500000 past the end of the array (`can't backfill more than
1500000 elements`); a gap of exactly 1500000 is written. A run of digits too
large to be an index (one that does not fit a 32-bit integer) is refused as a
field that cannot be created in the array. Over a field that is absent the
digits are a key whatever their size (`{"$set": {"arr.1500001": 1}}` gives
`arr: {"1500001": 1}`), never a backfill.

**`$rename` does not move a field into or out of an array element.** A source
or a destination that goes through an array in the document is a `400`: the
source `items.0.sku` or `arr.0` is refused (`the source field cannot be an array
element`), the destination `arr.1` or `items.0.s` is refused (`the destination
field cannot be an array element`), and a source that goes through an array
without an index (`items.sku`) or through a scalar (`a.y` over `a: 5`) is
refused (`cannot use the part (items of items.sku) to traverse the element`); a
destination through an array by a field name (`items.s`) is refused as an array
element, and one below a scalar (`a.y` over `a: 5`) is refused before anything
moves. A
whole array (`items` to `lines`), a field of a sub-document (`o.p` to `o.q`)
and a rename beside a write to an array still apply. A source that is missing
is still a no-op, through an array index too (`items.0.nope`, `items.5.sku`,
`arr.5`), and its destination is not checked. The source is walked
through documents by key and arrays by index, and a path that goes through a
scalar or `null` (`arr.0.x` over `[1, 2]`, `items.0.sku.x` over a string), or
through an array by a field name, is refused as a traverse whether or not
anything lies beyond it, naming the part that holds the value, and without
looking at the destination.

**Under the `field` merge policy, `$rename` of a number that has been incremented
is a `400`.** An increment keeps its own slot per member, and a slot cannot move,
so a field that is an integer or decimal now and has been incremented (or a
sub-document that holds one) keeps its name, even after a numeric `$set` has
replaced its value. An integer or decimal field that was only inserted, set or
replaced is renamed like any other, and so is an incremented field that is no
longer a number (set to a string, a document or an array, or unset), until it
holds a number again: a name that was incremented, freed and used as a number
again in the same document is refused again, because the slot lives as long as
the document does (a delete and re-insert clears it). To move an
incremented field, `$set` the new name and `$unset` the old one. Under the
`document` policy the rename always applies.

`$pull` of a value and `$pullAll` match by **canonical equality** — `2`
removes `2.0`, and a document matches whole, field order included. `$pull`
also takes a condition or a query (below); `$pullAll` does not, and compares an
operator document in its list as the plain document it is. `$pullAll` on a field that
is missing does nothing; on a field that is not an array it is a `400`,
because the caller believes the field is an array and it is not. **So is `$pull`,
of a value or a condition**: `cannot apply $pull to non-array field "v"`.
**So is `$pop`**: a field that holds a string, a number, `null` or a document
is a `400` (`cannot apply $pop to non-array field "v"`), and `$pop` of an empty
array or of a missing field changes nothing.

**`$pull`, `$pullAll` and `$pop` do not look through a value they cannot
enter.** A path that goes through a scalar or `null` by any segment (`f.a` or
`f.0` over `f: 5`), or through an array by a field name (`f.a` over
`f: [{a: [1, 2]}]`), is a `400` as a `$rename` source is
(`cannot use the part (a of f.a) to traverse the element`), whether or not
anything lies beyond it. A path that reaches nothing (`f.a` over a missing `f`,
`f.0` over `f: []`) is no change, and an index into an array works
(`f.0` over `f: [[1, 2], [3]]`). A `$min` or `$max` that would leave the field
as it is refuses the same paths, as one that writes does.

### `$pull`: a value, a condition or a query

What `$pull` does with an operand depends on its shape. A scalar or an array
operand always removes the elements equal to it, as `$pull: {tags: "a"}` does.

| Operand | Reading | Example |
|---|---|---|
| A document whose keys **all** start with `$` | A **condition**, tested against each element with the filter language: a comparison, `$in`, `$nin`, `$ne`, `$exists`, `$type`, `$size`, `$all`, `$mod`, `$regex` and the rest of the field operators, each as it reads a stored value (an element that is an array matches by its members: `{$gt: 1}` removes `[1, 2]`) | `{ "$pull": { "scores": { "$gte": 6 } } }` over `[1, 6, 9]` leaves `[1]` |
| `$and`, `$or` or `$nor` of queries | A query, tested on the elements that are documents only: no scalar, array or `null` element is removed, a `$nor` included | `{ "$pull": { "r": { "$or": [{ "a": 1 }, { "a": 2 }] } } }` |
| A document with **no** key starting with `$`, the empty document too | A **query** on each element: every element that is a document the query matches is removed, whatever else it holds and in whatever field order. A scalar, an array or a `null` element is never removed. The empty document is a query every document satisfies | `{ "$pull": { "results": { "score": 8 } } }` over `[{score: 8}, {score: 8, item: "B"}, {score: 7}]` leaves `[{score: 7}]` |
| A regular expression value (`{"$regularExpression": {...}}` in Extended JSON) | A pattern: the string elements it matches are removed | `{ "$pull": { "words": {"$regularExpression": {"pattern": "^tmp", "options": ""}} } }` |
| A document with **some** keys starting with `$` and some not | Refused with a `400`: say which you mean | `{ "$pull": { "results": { "$gt": 1, "score": 8 } } }` is a `400` |

```javascript
{ "$pull": { "scores": { "$gt": 1, "$lt": 5 } } }            // [1, 2, 4, 5] -> [1, 5]
{ "$pull": { "tags": { "$in": ["draft", "stale"] } } }
{ "$pull": { "words": { "$regex": "^tmp" } } }
{ "$pull": { "flags": { "$bitsAllSet": 4 } } }                // see the bit operators
{ "$pull": { "results": { "score": { "$gte": 8 } } } }        // a query on each document element
{ "$pull": { "grid": { "$elemMatch": { "$gt": 1 } } } }       // removes each array holding a member over 1
```

To remove the elements **equal to a whole document**, field order included, use
`$pullAll` with that document in the list: `{ "$pullAll": { "results": [{ "score":
8, "item": "A" }] } }` removes `{score: 8, item: "A"}` and neither `{score: 8}` nor an
element with more fields. `$pull` of the same document is the query above, and
removes by its fields.

A top-level `$elemMatch` searches an element that is an **array** for a member
that satisfies its body; a scalar element and a document element are not
searched, so `{ "$pull": { "v": { "$elemMatch": { "$gt": 1 } } } }` over
`[1, 2, 3]` removes nothing, and neither does `{ "$elemMatch": { "score": 8 } }`
over an array of documents: write the fields as a query, `{ "score": 8 }`. A
`$not` at the top of the operand is a `400` (`unknown top level operator:
$not`), whatever it holds; an operator inside `$and`, `$or` or `$nor`
(`{ "$or": [{ "$gt": 2 }] }`) is a `400` too, for the clauses are queries. The
condition is parsed once, with the update: an unknown operator or a bad
argument (`{ "$in": 3 }`) is a `400` before any element is looked at. `$pull`
from a field that is missing does nothing, and from one that is not an array is
a `400`.

### `$bit`

```javascript
{ "$bit": { "flags": { "or": 4 } } }               // set bit 2
{ "$bit": { "flags": { "and": 12, "xor": 1 } } }    // and 12, then xor 1: in the order written
```

`and`, `or` and `xor` take an `Int32` or an `Int64`; a spec document holds
one or more of them and applies them in the order written. Negative numbers
are 64-bit two's complement, so `{"and": 255}` on `-1` leaves `255`.

- **The operand must be an integer.** A double is refused even when it is
  whole (`{"and": 6.0}` is a `400`), as is a `Decimal128`, a string or any
  other type. An unknown key (`nand`), an empty spec and a spec that is not a
  document are `400`s too, naming the three operations.
- **The field must be an integer or missing.** A double, a decimal, a string,
  an array or `null` is a `400` naming the field and its type. A **missing**
  field is read as `0` and created: `and` gives `0`, `or` and `xor` give the
  operand.
- **The result follows [integer arithmetic](#integers-stay-integral):** two
  32-bit integers give a 32-bit integer, and a 64-bit stored value or operand
  gives a 64-bit integer. A result equal to the stored value counts as no
  change, as `$inc: 0` does ([`modified`](#modified-counts-changes)).
- It takes part in [one write per path](#one-write-per-path) and works through
  `$[]` and `$[<identifier>]` paths as `$inc` does.

### `$push` modifiers

With `$each`, `$push` takes the three modifiers that turn an append into a
bounded, ordered list. They apply in a fixed order — **`$position`, then
`$sort`, then `$slice`** — so the last one always decides what is kept:

```javascript
// A capped history: add an event, keep the newest 100 in time order
{ "$push": { "events": {
    "$each":  [ { "t": 1725000000, "kind": "shipped" } ],
    "$sort":  { "t": 1 },
    "$slice": -100 } } }
```

| Modifier | Meaning |
|---|---|
| `$position: n` | Insert the `$each` values at index `n`; negative counts from the end; past either end clamps to it |
| `$sort: 1 \| -1` | Order whole elements, in the [canonical order](#3-comparisons-do-not-cross-type-groups) |
| `$sort: {field: 1 \| -1, …}` | Order elements that are documents by these fields, dotted paths allowed; an element missing a field sorts as `null`, and a path that reaches several values inside an element is reduced the way [a sort key is](#sort-and-projection) |
| `$slice: n` | Keep the first `n` elements; negative keeps the last `n`; `0` empties the array |

A modifier without `$each` is an error, as is a clause `$push` does not know —
a document argument with any `$`-prefixed key is read as modifiers, never
pushed as a value, so `{"sku": "b", "$each": [1]}` is a **`400`**
(`$push: unrecognized clause "sku"`) and nothing is written. **That is kept on
purpose**: a `$`-prefixed key is never a value anyone meant to store, and the
refusal turns a misfiling into an error ([Deviations](deviations.md), [ADR-217](decisions.md#adr-217--the-refusals-and-differences-ruled-to-stay-are-recorded-as-a-set)). A document with no
`$`-prefixed key is a value, pushed as written. `{"$each": []}` with `$sort`
or `$slice` reshapes the array
without adding to it. `$addToSet` takes `$each` and no other modifier: a set
has no order to sort or position in.

### `$setOnInsert`

Written only to the document an upsert *creates*; on a match the operator does
nothing and the field keeps whatever it held. The inserted document is built as
the filter's equalities, then `$setOnInsert`, then every other operator:

```javascript
// find_and_modify with upsert: true
{ "filter": { "_id": "hits" },
  "update": { "$setOnInsert": { "created_at": 1725000000 }, "$inc": { "n": 1 } } }
// first call creates { _id: "hits", created_at: 1725000000, n: 1 }
// every later call increments n and leaves created_at alone
```

A `$setOnInsert` path that another operator in the same update also writes is
refused, as every such pair is: see the next section.

### One write per path

An update writes each path once. Two writes to the same path, or to a path and
a path inside it, are **refused with a `400` and nothing is written**, whichever
operators they come from and in whichever order they were written
([ADR-205](decisions.md#adr-205--an-update-writes-each-path-once-and-two-writes-that-overlap-are-refused)):

```javascript
{ "$set": { "a": 1 }, "$inc": { "a": 5 } }        // 400: both write "a"
{ "$inc": { "a": 5 }, "$set": { "a": 1 } }        // 400: the same, written the other way
{ "$set": { "a": {} }, "$unset": { "a.b": "" } }  // 400: "a.b" lies inside "a"
{ "$set": { "a": { "b": 1 }, "a.b": 2 } }         // 400: two paths under one operator count too
{ "$rename": { "x": "b" }, "$set": { "b": 1 } }   // 400: a rename writes its destination
{ "$set": { "a": 1 }, "$inc": { "b": 5 } }        // fine: separate paths
{ "$set": { "ab": 1 }, "$inc": { "a": 1 } }       // fine: a shared prefix of the name is not a shared path
```

Applied one after the other, two such writes would leave a result decided by
which ran first, and the only thing that orders them is the order of the keys
in the request body, which a client's JSON encoder may not keep. The message
names both operators and their paths, in the order written, and the field the
conflict is at:

```
invalid update: $set on "a" conflicts with $inc on "a.b": updating the path "a.b" would create a conflict at "a"; an update may write each path once
```

A `$rename` counts as writing both its source and its destination. A
`$setOnInsert` counts as a write whether or not the request inserts. **A
digit segment is read by its value where it steps into an array**: over an
array an update reads `a.01` as `a.1`, so `{"$set": {"a.1": 5}, "$inc":
{"a.01": 1}}` writes one element twice and is refused as a path conflict (a
`400`, `in this document`), with the conflict named at `"a.1"`. A path spelled
that way alone is not refused. Over a field holding a document, or where the
field is missing, `01` and `1` are two fields and both writes apply (q7s2y,
q7s2u, q7s2v). `a.+1` is a field name always.

**Positional paths are checked twice.** As written, a path with a `$[]` or
`$[<identifier>]` segment is compared segment by segment like any other, so
`items.$[l]` and `items.$[l].qty` are refused at parse. Two that differ only in
their positional segments — `items.$[a].qty` and `items.$[].qty`, or
`items.$[a].qty` and `items.1.qty` — may or may not reach the same element,
depending on the document, so they are checked again against the concrete
paths they reach in each document the update is applied to. Every positional
path is expanded against the document **as it was before the update**, and
every concrete path checked, before anything is written: an array filter
never sees what another operation in the same update wrote, so `{"$set":
{"items.0.sku": "b"}, "$inc": {"items.$[m].qty": 1}}` with `m.sku` equal to
`"b"` selects by the old sku, in either order. Where two concrete paths meet,
the document is refused, the request fails as for any document an operator
cannot be applied to, and nothing of the update is written to it. The
refusal names the two operations in the order written and the element, and,
like every refusal an operator meets in a document, arrives over HTTP inside
an `invalid query:` prefix:

```
invalid query: invalid update: $set on "items.$[l].qty" conflicts with $inc on "items.$[].qty" in this document: updating the path "items.1.qty" would create a conflict at "items.1.qty"; an update may write each path once
```

Where they reach separate elements, the update applies. On a match,
`$setOnInsert` writes nothing and so reaches nothing.

### Positional updates

A path may address the elements of an array, not only the array itself or a
numeric index into it. `$[]` names every element; `$[<identifier>]` names the
elements an `arrayFilters` entry on the request selects. This is how one line
item is changed without replacing the order — and without losing whatever a
concurrent update did to the order's other fields:

```javascript
// POST /v1/db/shop/coll/orders/update — mark one line shipped, touch nothing else
{
  "filter": { "_id": 42 },
  "update": { "$set": { "items.$[line].shipped": true } },
  "arrayFilters": [ { "line.sku": "gasket" } ]
}

// Every element
{ "$inc": { "items.$[].qty": 1 } }

// Nested: one order's one line, with one filter per identifier
{ "$set": { "orders.$[o].items.$[i].qty": 0 } }      // arrayFilters: [ { "o.id": 2 }, { "i.sku": "b" } ]
```

The rules, which are MongoDB's:

- **One identifier per filter document.** Every top-level field of an
  `arrayFilters` entry starts with the same identifier, and the filter is
  evaluated against each element with that prefix removed: `{"line.qty":
  {"$gt": 5}}` tests `{"qty": {"$gt": 5}}` against each element. Any filter
  operator works, and several fields test the same element, as `$elemMatch`
  would. A bare `{"line": {"$gte": 80}}` tests the element itself, which is
  how an array of scalars is addressed. `$and`, `$or` and `$nor` may group
  conditions on the identifier.
- **`$expr` compares fields of the same element** (a KimmyDB extension: MongoDB
  refuses `$expr` in an `arrayFilters` entry, [Deviations](deviations.md)). It reads the element as
  `$$<identifier>`: `{"$expr": {"$lt": ["$$line.qty", "$$line.min"]}}` selects
  the lines whose quantity is below their own minimum. It may stand alone, beside
  field conditions, or inside `$and`, `$or` and `$nor`, and the identifier is the
  one the entry's other conditions use, or the one the expression names. An
  element may be a scalar (`$$n` is the number). The expression cannot read the
  document: a field (`"$qty"`), `$$ROOT` and `$$CURRENT` are a `400` there, as is
  an `$expr` that names no identifier or a second one. An element it cannot be
  evaluated against fails the update, naming the document
  ([ADR-206](decisions.md#adr-206--a-filters-expr-that-cannot-be-evaluated-fails-the-request),
  [ADR-209](decisions.md#adr-209--an-arrayfilters-entry-takes-expr-reading-the-element-as-identifier)); one a cheaper condition of the entry has decided is
  never evaluated.
- **Every identifier used needs exactly one filter, and every filter must be
  used.** An identifier without a filter, a filter no path uses, or two filters
  for one identifier is a `400`. A filter nothing refers to is almost always a
  misspelt identifier, and applying the update regardless would change
  elements the caller never selected.
- **Identifiers** start with a lowercase letter and contain only letters and
  digits.
- **There must be an array to select from.** A positional segment where the
  field is missing, or holds something other than an array, is an error for
  that document and the request fails. It does not create an array or treat a
  scalar as a one-element one.
- **No element selected is not an error.** The operator has nothing to do; the
  document is left as it was, so it is not written and does not count in
  `modified` ([`modified` counts changes](#modified-counts-changes)).
- **Every operator that takes a path accepts one**, except `$rename`, whose
  source and destination are fixed places. `$unset` of an element leaves
  `null` in its position rather than closing the gap, so the other elements
  keep their indices — the same rule as `$unset` of `items.1`.

**`$` — the element the query matched.** `items.$.shipped` writes the element
of `items` that the update's filter matched, which `$[<identifier>]` cannot say
because it does not look at the query:

```javascript
// {_id: 7, items: [{sku: "bolt"}, {sku: "gasket"}, {sku: "gasket"}]}
update({_id: 7, "items.sku": "gasket"}, {$set: {"items.$.shipped": true}})
// sets shipped on the FIRST gasket line (index 1) only

update({_id: 7}, {$set: {"items.$[line].shipped": true}},
       {arrayFilters: [{"line.sku": "gasket"}]})
// sets it on both
```

The position is worked out per document, from that document, so `multi`
updates each order's own first match. Which element:

- **The array** is the last one the filter matched on, in the order its
  clauses are written. `{scores: {$gte: 6}, "items.sku": "gasket"}`
  positions `items`; written the other way round it positions `scores`. A
  clause holding a `$expr` counts where it is written, though the filter
  evaluates it last. Inside one field's conditions the order is the one the
  filter holds them in, which puts a condition holding a `$expr` (only an
  `$elemMatch` can) after the others. For a path that runs through nested
  arrays (`orders.lines.sku`) it is the outermost, `orders`.
- **The element** is the first one that satisfied the condition, tested as the
  filter itself tests it: one level into the array and no further. An element
  that is itself an array is one value, so `{tags: "red"}` over
  `{tags: [["red", "blue"], "red"]}` names index 1, and `tags.$` writes the
  `"red"`, not the nested array. The element is the one that satisfied the
  sub-filter for `$elemMatch`, the first whose `sku` satisfies
  `items.sku: "gasket"`, the first scalar for `scores: {$gte: 6}`. With
  several conditions on one array path (`{s: {$gt: 2, $lt: 9}}`, or clauses of
  an `$and`), it is the first element satisfying the one evaluated last.
- **`$or`** records from the first branch, in the order written, that held.
  `$nor`, `$not`, `$ne`, `$nin`, `$exists`, `$size`, `$all` and `$expr`
  record no position, and neither does an explicit index in the filter
  (`items.0.sku`).

Refused, each a **`400`** that writes nothing:

- a `$` when the filter matched no array element, or went through a different
  array than the path does (`items.$.x` under a filter on `scores`); the
  message names both;
- more than one `$` in a path, `$` as the first segment, or a `$` after a `$[]`
  or `$[<identifier>]` segment (`items.$[].tags.$`), at parse time;
- `$rename` of a path with a `$`;
- any `$` in an upsert that inserts a document, because the filter matched no
  existing one. An upsert whose filter finds a document updates it, with that
  document's position.

`$` may be followed by `$[]` or `$[<identifier>]` (`orders.$.lines.$[].done`),
but not the other way round, and may sit beside paths that use them. The update pipeline form takes none
of these. Replacement updates do not read the filter at all. Recorded in
[Deviations](deviations.md); the decision is
[ADR-256](decisions.md).

### Integers stay integral

```javascript
{ "$inc": { "n": 1 } }   //  on n = 9007199254740992 (2^53)
                          //  →  9007199254740993, exactly
```

Arithmetic stays integral when both operands are integers, and keeps the
narrowest type that holds the result:

| Stored | Operand | Result |
|---|---|---|
| 32-bit integer | 32-bit integer | 32-bit integer, unless the result leaves the 32-bit range, then a 64-bit integer |
| absent | 32-bit integer | 32-bit integer (an absent field starts as a 32-bit `0`) |
| either a 64-bit integer | | 64-bit integer |
| either a double | | double |

On overflow of a 64-bit integer it **refuses** with an error rather than
silently widening to `f64` — widening loses precision quietly, which is worse
than failing. So `$inc` and `$mul` do not change a field's type behind the
caller: `$type: "int"` keeps finding a counter that stays small.

**The aggregation expressions use the same widths** ([ADR-268](decisions.md#adr-268--integer-results-keep-the-references-width)):
`{$add: ["$n", 1]}` over a 32-bit `n` is a 32-bit integer, widening to a 64-bit
one on overflow, so a pipeline that stores its result (`$merge`, `$out`) stores
what `$inc` would. The one difference is the end of the range: a 64-bit overflow
in an expression is a double, where `$inc` and `$mul` refuse. The widths of every
expression and accumulator are in [aggregation](aggregation.md#integer-result-widths).

### Decimal128 arithmetic in updates

`$inc` and `$mul` take a `Decimal128` operand, and a stored `Decimal128`
([ADR-252](decisions.md)). The arithmetic is the one described under
[Decimal128 arithmetic](aggregation.md#decimal128-arithmetic): exact, rounded
once to 34 digits half to even, at IEEE's preferred quantum. Rows are the stored
value, columns the operand:

| Stored | `Int32`, `Int64` | `Double` | `Decimal128` |
|---|---|---|---|
| absent (starts as the integer `0`) | the integer | the double | `Decimal128` |
| an integer | the integer | the double | `Decimal128` |
| a double | the double | the double | `Decimal128`; the **stored** double by its exact binary value rounded once to 34 digits, exact or not |
| `Decimal128` | `Decimal128` | `Decimal128` if the double is exactly a decimal, **otherwise `400`** | `Decimal128` |

**A double operand that is not exactly a decimal is refused on a decimal
field.** An operand double is almost always the parse of decimal text, and the
double `0.01` is `0.01000000000000000020816681711721685…`; adding it would store
that noise in a field that kept `19.99` to the cent. So

```javascript
{ "$inc": { "bal": 0.01 } }                       // on Decimal128("10.00")
// 400 $inc on field "bal": the double 0.01 is not exactly a decimal
//     (it is 0.01000000000000000020816681711721685…); send {"$numberDecimal": "0.01"}
{ "$inc": { "bal": { "$numberDecimal": "0.01" } } }   // -> 10.01
{ "$inc": { "bal": 0.25 } }                       // -> 10.25: 0.25 is exact
{ "$inc": { "bal": 1 } }                          // -> 11.00
{ "$mul": { "price": 1.1 } }                      // on 100.00: 400, as 1.1 is not exact
{ "$mul": { "price": { "$numberDecimal": "1.1" } } }  // -> 110.000
```

`0.5`, `0.25`, `2.0`, `1e20`, an infinity and a NaN are exact doubles and are
applied, as is every integer and every decimal. Under an array path
(`items.$[].qty`) each element is checked, and one refusal refuses the whole
update, as every update refusal does. In a `multi` update the refusal of a later
chunk ends the request `500 partially_applied`, with the chunks before it
applied ([ADR-192](decisions.md)), as any per-document refusal does. A stored
double is **not** guarded: its exact value is the one the database already
holds and compares by.

**Overflow is refused, underflow is accepted.** A result whose adjusted exponent
exceeds 6144 from finite inputs is a `400`, `arithmetic on field "v" overflowed
a Decimal128`, as an `Int64` overflow is. An infinite input gives its IEEE
result (`Infinity × 10` is stored as `Infinity`). A result below `1E-6143` is a
subnormal, or a zero at `-6176`: `$mul` of `1E-6000` by `1E-6000` stores
`0E-6176`.

**A stored non-number is refused as ever** (`cannot apply arithmetic to
non-numeric field`), and `_id` is still immutable.

**Which cohort member is stored is a write.** `1.5 + 0` is `1.5` and counts as
no change, but `1.5 + 0.00` is `1.50`: another member of the same cohort, other
bytes ([`modified` counts changes](#modified-counts-changes)). It mints a stamp
and can win last-writer-wins over a concurrent real change made on another
member, which is the harm ADR-208 names, so do not send value-preserving decimal
updates as no-ops. Two concurrent `$inc`s on two members still lose one to
whole-document last-writer-wins, as they do for integers: the oplog carries the
post-image, so the operator is evaluated once, by the member that took the
request, and a peer stores the bytes it is sent.

### Pipeline updates

An `update` that is an **array** is a pipeline update ([ADR-265](decisions.md)): the
stages run over each document the filter matched and the result is stored. It is how
a new value is computed from other fields of the same document, which the operators
cannot do.

```javascript
// POST /v1/db/shop/coll/orders/update
{ "filter": { "status": "open" },
  "update": [ { "$set": { "total": { "$add": ["$subtotal", "$tax"] }, "closedAt": "$$NOW" } },
              { "$unset": "draft" } ],
  "multi": true }
```

- **Three stage families only**: `$addFields` (`$set`), `$project` (`$unset`) and
  `$replaceRoot` (`$replaceWith`). Any other stage and an element that is not a
  document are `400`, `invalid update: …`. They are the aggregation
  stages, so an expression, `null` and missing propagation, `$$ROOT`, `$$CURRENT`
  and `$$REMOVE` mean what they mean in an [aggregation](aggregation.md#expressions).
  Each stage sees the document the one before it left.
- **`$$NOW` is one date for the request**: every document and every stage of one
  request sees the same instant.
- **`arrayFilters` are `400` with a pipeline** (and a positional `$` has nothing to
  name). Address elements with `$map` and `$filter` in an expression.
- **`_id` does not move, and is judged on the final result.** A pipeline whose result
  has no `_id` (`$unset: "_id"`, a `$project` without it, `$set: {_id: "$$REMOVE"}`,
  a `$replaceWith` of a document without one) gets the stored `_id` back, first; a
  result with another document's `_id` is `400`, `_id is immutable and cannot be
  updated`. Between stages `_id` is whatever the stages made it: after
  `$replaceWith: {a: "$a"}` a later stage reads no `_id`. The same id as another type
  (`Int32` to `Int64`) is stored as written. An empty array `[]` is an update that
  changes nothing.
- **A missing field path as a stage value leaves the field out**, as in an aggregation's
  `$addFields`: `{$set: {p: "$nope"}}` adds nothing when `p` is absent and **removes** an
  existing `p`.
- **Integer arithmetic stores the reference's width** ([ADR-268](decisions.md#adr-268--integer-results-keep-the-references-width)):
  `{$set: {n: {$add: ["$n", 1]}}}` over an `Int32` field stores an `Int32` (an `Int64` only
  when it overflows `Int32`), so a result equal to the stored value is byte-equal and
  is not a change.
- **It is an update like any other** once the stages have run: the result is held to
  the document size and depth caps, the collection's [validator](validation.md), the
  index keying checks and the unchanged-document rule (a result byte-equal to the
  stored document is not written: `modified` stays `0`). It replicates as every
  update does, the whole stored result.
- **On `update` (one or many), `find_and_modify` (with `upsert` too) and the MCP
  `update` tool.** An upsert seeds the document from the filter's equality fields
  exactly as for operators, then runs the stages over it only if it inserts (a document
  that matches is updated, whatever the seed would have done); there is no
  `$setOnInsert`, and a pipeline cannot give the inserted document an `_id` of its
  own. A positional projection on `find_and_modify` with `returnDocument: "after"` is
  `400`.

### `_id` is immutable

A replacement (`PUT`) stores `_id` as the document was keyed. An integer id in
the path finds the document whatever integer type it was stored with, and the
stored type is kept, so a `PUT` over a document inserted with a 32-bit `_id`
leaves it a 32-bit integer. A `PUT` with `upsert` that creates the document
keeps the body's own `_id` when it names the same id, as an insert does, and
otherwise stores the narrowest integer type that holds the path id: a 32-bit
integer when it fits, as a JSON insert of the same number does.

A **replacement as the update of an upsert** that inserts creates the document
from the body alone: the filter's fields are not carried into it (`{filter:
{k: 1}, update: {v: 2}}` creates `{v: 2}`; the operator form `{$set: {v: 2}}`
keeps `k`). Its `_id` is the filter's `_id` when the filter has one and the body
has none, the body's `_id` when the filter has none, and a generated one
otherwise. A filter `_id` and a body `_id` that differ are refused with a `400`
naming the immutable field, and nothing is inserted. A replacement of a
document that exists replaces every field but `_id`, and its own `_id` must be
the stored one: a body `_id` that differs is refused with a `400` and the
document is unchanged, an equal one is applied (equal as a document id: of
another numeric type it is stored as written, `NumberLong(1)` over the 32-bit
`1` gives the 64-bit `1`), a body `_id` that is no document id, a double such
as `1.0`, is refused, and a body with no `_id` keeps the stored one.

`_id` is identity, not content. Neither operators nor replacements can move a
document, and a document that matched is **judged by the result**, in one place for
every route (`update`, `multi`, `find_and_modify`, an operator update and a pipeline
update):

```javascript
// Accepted, and no change (modified 0): the result is the stored _id, in value and type
{ "$set": { "_id": 1 } }            // over _id: 1
{ "$inc": { "_id": 0 } }  { "$mul": { "_id": 1 } }  { "$max": { "_id": 1 } }
{ "$setOnInsert": { "_id": 2 } }    // skipped on a document that matched, whatever it holds
{ "$rename": { "y": "_id" } }       // y is not there: nothing is moved
[ { "$set": { "_id": 1 } } ]

// Refused, 400: another value, another type of the same number (operators), a lost _id, a write below it
{ "$set": { "_id": 2 } }  { "$set": { "_id": NumberLong(1) } }  { "$set": { "_id": 1.0 } }
{ "$unset": { "_id": "" } }  { "$rename": { "_id": "y" } }  { "$rename": { "a": "_id" } }
{ "$inc": { "_id": 1 } }  { "$max": { "_id": 5 } }  { "$set": { "_id.x": 1 } }
[ { "$set": { "_id": 2 } } ]

// A pipeline that leaves no _id has the stored one put back
[ { "$unset": "_id" } ]

// A replacement keeps the same _id as a document id, stored as the body wrote it
{ "_id": 1, "item": "widget" }      // and {_id: NumberLong(1)} over _id: 1 stores the long
// A replacement naming another _id is a 400 — the document is not relocated
{ "_id": 999, "item": "widget" }
```

The comparison of an operator result is of the value and its type as stored, so the
same number of another type is a change of `_id` and is refused; a replacement and a
pipeline update read `1` and `NumberLong(1)` as one id and store it as written (a result
that is a double is refused, as a double `_id` is everywhere), and a pipeline that removes
`_id` has the stored one put back.

**An upsert's operators may name `_id`, so long as the id the filter gives
holds.** With `upsert`, an operator update of `_id` is applied to the document
that would be inserted, and judged by the result. Where the filter pins an `_id`
(`{_id: 5}`, `{_id: {$in: [5]}}`), `{"$set": {"_id": 5}}` and `{"$setOnInsert":
{"_id": 5}}` leave the document as it is, and any operator that would make it
another id, or another type of the same number (`5` over a 64-bit `5`), is a
`400` naming the immutable field: `{"$set": {"_id": 6}}`, `$inc`, `$unset`,
`$min` or `$max` that moves it, and `{"$set": {"_id.x": 1}}` below a number. Where the filter pins none
(`{}`, `{a: 5}`, `{_id: {$regex: "x"}}`), the operators' result is the id:
`{"$set": {"_id": 6}}` inserts `{_id: 6, a: 5}`, `$inc` and `$min` create one,
and `$unset` leaves a generated one. The id the document ends with is judged as an insert's (a double or a document is
a `400`), and one that already exists is `409 duplicate_key`. A document that matched is never given an
id this way: it is the same `400`. A `$rename` of a field that is not there onto
`_id` changes nothing, as for any destination; of one that is there it is a
`400`.

### `modified` counts changes

A document the update leaves exactly as it was is **not written**, and counts
in `matched` but not in `modified`:

```javascript
// Both documents already have g: "x"
{ "filter": {}, "update": { "$set": { "g": "x" } }, "multi": true }
// -> { "matched": 2, "modified": 0, "commits": 0 }
```

Nothing happens for it: no new version (`stamp`) is made, no oplog entry is
written, no change event is published, nothing is sent to other nodes, and a
`multi` chunk in which nothing changed spends no commit. A single-document
update that changed nothing reports no `stamp`, and the document keeps the one
it had, so an `if_stamp` that named it still does ([ADR-208](decisions.md)).

**"Exactly as it was" means the stored bytes**, not equal values:

| Update | Stored | Counts in `modified` |
|---|---|---|
| `$set: {a: 1}` | `a: 1` | no |
| `$set: {a: 1}` | `a: 1.0` (a double) | **yes**: another type |
| `$set: {a: -0.0}` | `a: 0.0` | **yes**: another value, though equal as numbers |
| `$set: {"n.x": 1}` | `n: {x: 1, y: 2}` | no: `$set` of an existing field keeps its place |
| `$set: {n: {y: 2, x: 1}}` | `n: {x: 1, y: 2}` | **yes**: another field order |
| `$unset`, `$rename` of a missing field; `$setOnInsert` on a match | | no |
| `$addToSet` of a present value; `$pull` of an absent one; `$push` with an empty `$each` onto an array | | no |
| `$inc: {n: 0}` | `n` a 64-bit integer or a double | no |
| `$inc: {n: 0}` | `n` a 32-bit integer | no: [integer arithmetic](#integers-stay-integral) keeps it a 32-bit integer |
| `$mul: {n: -1}` or `{n: -0.0}` | `n: -0.0` or `n: 0.0` (a double) | no: the result is a double equal to the one stored, so a stored zero keeps its sign. A `NaN` is never equal, so it is written |
| `$bit: {n: {or: 0}}`, `{and: -1}`, `{xor: 0}`, or any operation that leaves the bits as they are | `n` a 32-bit integer, 32-bit operands | no |
| `$bit: {n: {or: NumberLong(0)}}` | `n` a 32-bit integer | **yes**: a 64-bit operand makes the result a 64-bit integer |
| `$pull` with a condition no element satisfies | | no |
| `$inc: {n: 0}` or `{n: 0.0}` or `{n: -0.0}` | `n: Decimal128("1.5")` | no: `1.5 + 0` is `1.5` |
| `$mul: {n: 1}` | `n: Decimal128("1.5")` | no |
| `$inc: {n: Decimal128("0.00")}` | `n: Decimal128("1.5")` | **yes**: `1.50`, another member of the cohort |
| `$mul: {n: Decimal128("1.0")}` | `n: Decimal128("1.5")` | **yes**: `1.50` |
| `$inc: {n: 0}` | `n: Decimal128("-0")` | **yes**: `+0` |
| `$inc: {n: 0}` | `n: Decimal128("0.00")` | no |
| `$inc: {n: 0}` | `n:` a NaN with a payload, or a signalling NaN | **yes**: the plain NaN |
| `$inc: {n: 0}` | `n: Decimal128("NaN")` | no |
| `$inc: {n: 0}` | `n:` a non-canonical decimal | **yes**: a canonical zero |
| `$inc: {n: Decimal128("0")}` | `n: 5` (a 32-bit integer) | **yes**: the field becomes `Decimal128("5")` |
| `$currentDate` | an earlier time | **yes** |

A replacement (`PUT`, or a whole document as the `update` of `/update` or
`find_and_modify`) follows the same rule: the stored body, field order
included, is no change. A replacement keeps `_id` first, where every write
stores it, whether or not it names `_id` and wherever it names it, so sending a
document's own fields back is no change.

---

## `find_and_modify` — atomic claim-and-return

`POST /v1/db/{db}/coll/{coll}/find_and_modify` finds one document, changes it,
and returns it — **atomically**. It is the primitive behind job queues,
counters and claim-a-row patterns.

```javascript
{ "filter":  { "status": "pending" },
  "sort":    { "created": 1 },              // which one, when several match
  "update":  { "$set": { "status": "claimed" } },
  "returnDocument": "before",               // or "after"; "before" is default
  "upsert":  false,
  "remove":  false,
  "projection": { "payload": 1 } }
```

```javascript
// -> matched 0 or 1; document is null when nothing matched
{ "document": { "_id": 2, "status": "pending", ... }, "matched": 1, "modified": 1,
  "upserted": false }
```

`modified` is `1` when an existing document was changed or removed, and `0`
when the update left it as it was, which writes nothing and so reports no
`stamp`; the document is returned either way
([`modified` counts changes](#modified-counts-changes)). A document an upsert
creates is `upserted: true` with `modified: 0`, as on `PUT`: `modified` counts
changes to documents that were there.

**Why this exists rather than read-then-write.** Two clients running
`find` then `update` both see the same pending job and both claim it. Here the
match happens **inside the write transaction**, and redb has a single writer —
so nothing can take the document between the match and the commit. Draining a
queue never hands out the same job twice.

### The rules

- **`update` or `remove: true`, not both**, and not neither. `update` takes
  operators or a whole replacement document, exactly as `/update` does.
- **`remove` cannot be combined with `upsert`**, and cannot ask for
  `returnDocument: "after"` — there is no document after a removal.
- **`sort` decides which match wins.** Without it the choice is the scan's own
  order, which is [unspecified](deviations.md). A FIFO queue wants a sort.
- **`upsert` seeds the filter's equalities.** `{filter: {_id: "hits", scope:
  "global"}, update: {$inc: {n: 1}}, upsert: true}` creates
  `{_id: "hits", scope: "global", n: 1}`. An equality is taken from `$eq`, from
  a `$in` or an `$all` of exactly one value, from a `$or` of exactly one branch,
  and from an `$and` of any of those; not from a `$in` of two values, a `$or` of
  two branches or a `$gte` with a `$lte`, because a match does not imply them. Two
  equalities that overlap, the same path twice or one path inside another
  (`{a: 1, "a.b": 2}`, `{$and: [{a: 1}, {a: 2}]}`), name no one document to seed
  and are a `400` when the upsert would insert, through every one of those forms
  (`{a: {$in: [5]}, "a.b": 1}`); `{"a.b": 1, "a.c": 2}` is fine. An `$all` of two or
  more values is the same refusal (`path 'a' is matched twice`), where an `$all` of
  one seeds. A filter with an `$expr` anywhere in it, beside other conditions or
  under `$or`, is a `400` when the upsert would insert (`$expr is not allowed in
  the query predicate for an upsert`). `$setOnInsert` fields are added
  to that seed before the other operators run, and only on the insert.
- **A removal is an ordinary delete** in the change stream and to replication.
- **`if_stamp` makes it conditional** on the chosen document being at that
  version — `409 stale` and nothing written otherwise. Cannot be combined
  with `upsert`. The response's `stamp` is the version the write produced,
  so a loop of read → decide → `find_and_modify` needs no separate read
  ([ADR-084](decisions.md)).

### The cost, stated plainly

The writer is held for the *match* as well as the commit: that is the price of
atomicity on a single writer. With a `sort`, every document the filter matches is
looked at and the best one so far is kept, one document however many match. Without
one, the first match is taken and the scan stops there:

| Filter | Writer held |
|---|---|
| Index-backed | ~0.003 ms + commit |
| Collection scan, 10,000 documents | ~8 ms + commit |

**Any number of matches is allowed** (until 0.76.0 more than 10,000 were refused).
The time grows with them, about half a second for 100,000 small documents and four
seconds for a million on a busy machine, and every other write on the member waits
for it, so narrow the filter or add an index when a sort chooses among very many.
The [request timeout](operations.md) ends a scan that takes longer, with nothing
written.

`update` and `delete` go through the same in-transaction path since ADR-083,
so the same table applies to each chunk of them. A
`multi: true` request commits in chunks of `storage.multi_chunk_docs`
documents, or fewer where they are large, releasing the writer between chunks, so any number of matches is
allowed and the response reports `commits` (ADR-086). A failure after the
first chunk answers `partially_applied` with what landed (ADR-192).

`update` and `delete` plan too, so an index applies to all three. Pass
`"explain": true` on any of `find`, `count`, `update` or `delete` to see which
access path was chosen.

---

## Sort and projection

```javascript
{ "sort": { "qty": -1, "name": 1 } }
```

`1` ascending, `-1` descending; anything else is rejected — `sort direction
for "qty" must be 1 or -1`. A direction is read as a **number**, the same way a
projection value is (below), so a whole double equal to either passes: `1.0`
and `-1.0` sort exactly as `1` and `-1` do, which is what an encoder that
renders every JSON number as a float produces. `1.5`, `2`, `true` and the
string `"1"` are all refused. A missing field sorts as `null`, putting absent
values at one end rather than in arbitrary positions.

**Sorting by an array uses its elements: the smallest ascending, the largest
descending.** A sort key names a field rather than computing one, so a path
that reaches several values is reduced to a single key before anything is
compared. Ascending, that key is the least of them in [canonical
order](#3-comparisons-do-not-cross-type-groups); descending, it is the
greatest. The two ways of reaching several values behave alike: `{"tags": 1}`
over `tags: ["c", "a"]` sorts by `"a"`, `{"tags": -1}` by `"c"`, and
`{"items.qty": -1}` over `items: [{qty: 9}, {qty: 1}]` sorts by `9`. So
`[0, 5]` sorts before `3` both ways (by its `0` ascending, by its `5`
descending), and `[1, 100]` comes before `[2, 3]` descending. **An empty array
that the path reaches has no element to use, and sorts below `null`**: after a `MinKey`
and before a missing field, a `null` and a `[null]`, ascending, and, descending, just
above a `MinKey` and so second to last, as the reference orders it. This is the path's own
value at any depth (`tags` over `tags: []`, `items.sku` over `items: [{sku: []}]`); an empty
array that is an *element* of the array reached (`tags: [[]]`, `[null, []]`) is an
array like another, ranked among the arrays by their own order, where `[]` is the least.
It used to be compared as the array itself, at the rank arrays hold in the [type
ordering](key-encoding.md#type-ordering), after the documents. An index keeps its order,
and nothing here reads one. One comparison serves `find`, `find_and_modify`, `$sortArray` and the
pipeline's [`$sort`](aggregation.md#stages), so they order a collection
identically. ([ADR-264](decisions.md#adr-264--setwindowfields-densify-and-fill)
changed the descending rule from the smallest element.) It is not the rule `$lookup` follows for a join key, which reads the *first*
element of a path that crosses an array rather than the least
([Aggregation](aggregation.md#lookup)).

**Two keys through one array take one tuple per element.** When two sort keys reach values
of the same array (`{"a.c": 1, "a.d": 1}` over `a: [{c: 5}, {d: 1}]`), each element gives
one tuple of the keys, `(5, null)` and `(null, 1)` here, and the document's key is its
least tuple ascending, compared key by key; it is not the
least of each key taken apart, which would be `(null, null)` and would sort the document
third. The recorded order of q7s3f0035 (`[7, 1, 3, 4, ...]`, document 2 after documents 1
and 3) is this rule, and q7s4k (d) records it for the aggregation `$sort`.

**What a sort key reaches, exactly.** The candidates are every value the path
reaches; a `null` for a document that lacks the next field and for each element of an
array on the path that is not a document (a number, a `null`, a nested array); and a
`null` if there is nothing else. `{"a.c": 1}` over `a: [5, {c: 9}]` sorts by the
`null` of the scalar element ascending, and by `9` descending. A leaf array is expanded one level, unless a position
reached it, which keeps it whole (`{"a.0": 1}` over `a: [[1, 2]]` sorts by `[1, 2]`);
an empty leaf array sorts as described above.

**A position beside a field of that name is refused at sort time**, with `400` and
the reference's wording: `Ambiguous field name found in array (do not use numeric
field names in embedded elements in an array)`. It is raised when a sort key has a
position that is inside the array (`{"a.0": 1}` over `a: [{"0": 9}]`, and over `a:
[[5], {"0": 9}]`, where the element at the position is not even a document) and
some direct element of that array is a document holding that field, in either
direction and in any place of a compound key. It is judged on the documents the sort
reads: a filter that removes them first, or a `$match` before a `$sort`, raises
nothing, and a `limit` or `skip` does not hide a document the sort read. A position
past the end of the array is a field name and never refuses (`{"a.1": 1}` over `a:
[{"1": 5}]`), and neither does `{"a.00": 1}`, which is a field name. `find`,
`find_and_modify`, `$sort`, the bounded sort and `$setWindowFields` and `$fill`
`sortBy` refuse it; `$top`, `$bottom`, `$topN`, `$bucketAuto`, `$sortByCount`, an
index build, a change stream and TTL do not.

**`$sortArray` and `$push`'s `$sort` read an element by a path into it and never
refuse.** A segment of digits is a position and nothing else, a name is not looked
up through an array, and the value the path ends at is compared **whole** (an array
as an array), where a sort key takes the least of an array's elements.

**A positional projection of a document that has no value at the array's path
returns the document without the field** (`{"items.$": 1}` with a filter that
matched through another field); one that has the array and for which the filter
recorded no element is still `400`.

**A `Decimal128` at a sort path takes its place among the numbers**, by its
exact value: `Decimal128("1.5")` sorts between `1` and `2`, and
`Decimal128("0.1")` just before the double `0.1`. The order is total, so
`find`, `find_and_modify`, an aggregation `$sort` and `$push`'s `$sort` order
every document and element. Until 0.51.0 each of them refused a sort that met
a decimal, naming the document, because the order ranked one equal to every
number.

```javascript
{ "projection": { "item": 1, "qty": 1 } }          // inclusion (+ _id)
{ "projection": { "item": 1, "_id": 0 } }          // inclusion, drop _id
{ "projection": { "internal_notes": 0 } }          // exclusion
```

Inclusion and exclusion cannot be mixed — the result would be ambiguous about
unnamed fields — with one exception, and it runs **one way only**: `_id` may
be *excluded* beside inclusions (`{"item": 1, "_id": 0}`), because `_id` is
included by default and this is how to turn that off. The other direction,
`{"_id": 1, "note": 0}`, is refused — `a projection cannot mix inclusion and
exclusion (except excluding _id)` — since an exclusion projection already
keeps `_id`, and naming it adds an inclusion to a list of exclusions.
Projection reaches nested paths (`"a.b": 1`). An inclusion answers its fields
in the order the document holds them, at every level, not the order the
projection names them, and `_id` stays where the document has it.

**A path through an array keeps the array and applies the rest of the path
to every element**, the way a [filter path](#2-paths-traverse-into-arrays)
reaches every element. A projection never turns an array into something
else, and never answers part of one:

```javascript
// Stored
{ "_id": 7, "p": [ { "_id": 1, "name": "a", "qty": 3 }, 5, { "qty": 4 }, { "_id": 2, "name": "b" } ] }

{ "projection": { "p._id": 1 } }
// { "_id": 7, "p": [ { "_id": 1 }, {}, { "_id": 2 } ] }

{ "projection": { "p._id": 1, "p.name": 1, "_id": 0 } }
// { "p": [ { "_id": 1, "name": "a" }, {}, { "_id": 2, "name": "b" } ] }

{ "projection": { "p.qty": 0 } }
// { "_id": 7, "p": [ { "_id": 1, "name": "a" }, 5, {}, { "_id": 2, "name": "b" } ] }
```

- **Inclusion** reduces each element that is a document to the included
  sub-paths. An element holding none of them stays, as `{}`, so the array
  keeps one entry per document it held. An element that is not a document —
  a number, a string, `null` — has no such sub-path and is **dropped**, so an
  array of scalars alone comes back `[]`.
- **Exclusion** removes the sub-path from each element that is a document,
  and leaves every other element, and every element without the field, as it
  was.
- **Nested arrays recurse**: an element that is itself an array is reduced, or
  has the path removed from its elements, by the same rules, and stays an
  array. Two levels of array (`"a.b.c"` with `a` and `b` both arrays) keep
  both.
- **Several paths into one array are one array.** `{"p._id": 1, "p.name": 1}`
  gives each element both fields, in the element's own order, and names
  beside it at the top level (`{"name": 1, "p._id": 1}`) are unaffected.
- **A shorter path wins.** `{"p": 1, "p._id": 1}` includes `p` whole, and
  `{"p": 0, "p._id": 0}` removes it, whichever is written first.
- **A numeric segment is a field name, never a position.** `{"a.0": 1}`
  names a field called `0` inside each element of `a`, so over `a: [10, 20]`
  it answers `a: []`, and `{"a.1": 0}` leaves `[10, 20]` as it was. A filter
  reads a numeric segment both ways; a projection keeps every element, so it
  takes only the field-name reading, which is also the one an [aggregation
  expression](aggregation.md#arrays) takes. No projection selects an element
  by position; `$slice` in a pipeline does that.
- **An included path keeps its parent whatever it finds inside**, in a
  `find` projection and in a `$project` stage alike: `{"a.b": 1}` over
  `{a: {c: 1}}` answers `a: {}`, an array keeps one projected document per
  document element (empty ones included, scalar elements dropped, nested
  arrays walked the same way), and an empty document stays `{}` and an empty
  array `[]`. Only a parent that cannot be continued through — a scalar, a
  `null` or a missing field, where `a.b` needs a document — is left out.

A value is read as a flag, not as the literal `0` or `1`: any non-zero number
or `true` includes, `0`, `0.0` and `false` exclude, and a string, `null`, an
array or a document is refused `400` — `projection value for "x" must be 0 or
1`. A document whose key is an operator — `{"items": {"$slice": 3}}`,
`{"items": {"$elemMatch": {…}}}` — is refused by name: `projection operator
$slice is not supported for "items"; a projection value must be 0 or 1`. There
are no projection operators besides the positional `$` below; reshape an array in an
[aggregation](aggregation.md) pipeline, where `$slice` exists as an expression.

**A projection field name has to be a path.** The empty name, a name that ends in a
`.` (`"a."`), an empty segment (`".a"`, `"a..b"`) and a segment that starts with a `$`
(`"$a"`, `"a.$b"`) are each a `400` (`projection field "a.": FieldPath must not end
with a '.'.`), as the reference refuses them; they answered `_id` alone, or an empty
array where the path met one. They are refused in an exclusion (`{"a.": 0}`) and in an
exclusion beside another (`{"a.": 0, "d": 0}`) alike, as recorded. A `$` inside or at the end of a
segment is a name, and so is the segment `$ref`: `{"a.$ref": 1}` and `{"a.b$": 0}` project. `a.$`
with `1` is the positional projection below, and with `0` is refused. A `$project`
stage is not a find projection and reads names as before.

**`{"items.$": 1}` is the positional projection.** A `find` or
`find_and_modify` projection with a path ending in `$` returns the document
with that array reduced to the first element the filter matched, chosen by the
rules of [positional updates](#positional-updates) (the last array the filter
matched on, the first element that satisfied it). Other inclusions behave as
usual: `{"items.$": 1, "n": 1}` keeps `_id`, `n` and the one element, and
`"_id": 0` drops `_id`. It is a `400` when:

- the filter did not match an element of that array (or matched on a different
  array), or the request has no filter;
- the value is not an inclusion (`{"items.$": 0}`), or it is beside an
  exclusion;
- `$` is not the last segment (`items.$.sku`), or there is more than one;
- another entry names the same array, including `$slice` and `$elemMatch`
  documents.

On `find_and_modify` the element is the one the filter matched in the
document as it was before the write, at the same index in the document
returned. `returnDocument: "before"` (the default) and `remove: true` return
the matched element of the document as it was. `"after"` returns the element
at that index of the updated document, so `items.$.qty` incremented and
returned shows the incremented element. With `"after"`, an update is a `400`
unless every path it writes is under `items.$` or shares no prefix with
`items`: a write to `items` itself, to a parent of it (`$set` of the document
that holds it), or to a descendant of it that does not go through `$`
(`items.0.qty`, `items.$[].qty`, `items.$[<id>].qty`) is refused, whatever the
operator (`$set`, `$unset`, `$rename`, `$push`, `$pull`, `$pop`, `$addToSet`,
`$sort` inside `$push`), because the index could then name an element the
filter did not match. `$[]` and `$[<id>]` cannot move elements, but can change
which one matched, and are refused with the rest. `"before"` is not affected.
The check runs inside the write transaction, so a refused request writes
nothing: not the update, not an upsert's insert, not a removal. An `upsert`
with `returnDocument: "after"` is refused for every request, since an upsert
may insert and an inserted document has no matched element; with
`"before"` it is accepted.

A sorted `find` judges the documents it returns. A document the sort window
drops, or that `skip` steps over, cannot make the request a `400`, so the
answer does not depend on the order the scan met the documents in.

A `$project` stage in an [aggregation](aggregation.md) is not a find projection:
there `items.$` is still a path to a field called `$`, which an element rarely
has, so it answers `items: [{}, …]` over an array of documents.

---

## Regex compatibility

Patterns are compiled with the Rust [`regex`](https://docs.rs/regex) crate,
**not** PCRE. A pattern is compiled once, when the filter is parsed, and the
compiled form is what every document is matched against.

| | |
|---|---|
| ✅ Supported | Character classes, anchors, quantifiers, groups, alternation; flags `i` `m` `s` `x` `u` |
| ⛔ Not supported | Backreferences (`\1`), lookahead/lookbehind (`(?=)`, `(?<=)`), atomic groups (`(?>)`), possessive quantifiers (`a*+`, `a++`), `\Q…\E`, and the PCRE escapes `\Z`, `\G`, `\h`, `\R` and `\X` |

The tradeoff is deliberate: `regex` guarantees that one search takes a time that grows
with the text and not with its square or worse, so a pathological pattern cannot become a
denial of service against the database. The time also grows with the pattern: one with
large counted repetitions (`a{3000}`) can take minutes over a text of megabytes. And
`$regexFindAll` is many searches, one after each match: where each of them has to read on
to the end of the text before it knows its match, as with `a.*z|a` over a text of `a`,
that is the square of the text. Either ends at the request's deadline with `503 timeout`,
like any other work.

**`\d`, `\w`, `\s` and the word boundaries `\b` and `\B` are ASCII.** `\d` is
`[0-9]`, `\w` is `[0-9A-Za-z_]`, `\s` is space, tab, line feed, vertical tab,
form feed and carriage return, and `\b` sits between an ASCII word character and
anything else, so `\d` does not match `٣` (U+0663), `\w` does not match `é` and `\s`
does not match U+00A0 (and `\D`, `\W` and `\S` match them), which is what the
reference does. Before 0.59.0 these were Unicode classes. Everything else keeps
its Unicode meaning: `.` is one code point, `\p{L}` and the other properties are
Unicode, and the `i` flag folds `é` with `É` and the Kelvin sign with `k`. One
edge: under `i`, a `\w` written *inside* brackets (`[\w-]`) also takes in U+017F
(which folds to `s`); the reference takes in U+212A (which folds to `k`) there, as
this does, but not U+017F. Outside brackets neither takes in either, here and
there. The
same engine runs the `$regex` filter, the `$regexMatch`, `$regexFind` and
`$regexFindAll` expression operators, and the `pattern` and `patternProperties`
of a [collection validator](validation.md) and of the `$jsonSchema` filter, so a
pattern such as `^\w+$` or `^\d{3}$` in a validator now refuses a write holding
`é` or Arabic-Indic digits where it accepted it. Documents already stored are not
checked again, and the validator violations listing, which tests the stored
documents on request, reports the ones a pattern now rejects. A pattern that
needs the Unicode meaning writes it out: `\p{L}`, `\p{Nd}`, or
`[\p{Alphabetic}\p{M}\p{Nd}\p{Pc}]` for the old `\w`.

**Possessive quantifiers** (`a*+`, `a++`, `a?+`, `a{n,m}+`) are a **`400`** naming the construct, wherever a pattern is written: the filter, the expression operators, a `$jsonSchema` filter and a validator being set or created. The reference never gives back what such a quantifier took, so `a*+a` matches nothing there; this engine would read it as a repetition of a repetition and match `aa`. Write the pattern without the extra `+`, or a group (`(?:a*)+`) if the nested repetition is what you mean. A validator that is **already stored** with one still loads and is read as it was read before; replacing it applies the rule.

A pattern the engine cannot use is a **`400`**, naming the pattern and what is
wrong with it, before any document is read: an unclosed group, and also a
backreference or a lookahead, which are not supported. `$options` must be a
string. Earlier releases let an invalid pattern match nothing, and ignored an
`$options` that was not a string, so a bad pattern inside an `$or` returned a
plausible result with one branch silently gone.

**`$options` without a `$regex` is refused.** `{"a": {"$options": "i"}}` is a `400`
(`$options needs a $regex`), as the reference answers it. It used to constrain nothing, so
as the filter of a multi update or a delete it selected every document; a client that
drops an `undefined` `$regex` while serialising (`JSON.stringify`) is left with exactly
that filter. It is refused in every position it can stand in, as the reference
refuses it: beside another operator, under `$not`, inside an `$elemMatch`, and inside
`$and`, `$or` and `$nor`.

**A flag other than `i`, `m`, `s`, `x` and `u` is refused.** `u` is accepted, as
the reference accepts it, and changes nothing: a pattern is always matched as
Unicode text. The five are the whole set, and any other character in `$options` —
or in the flags of a regex literal — is a `400` naming
it, before any document is read: `{"$regex": "S", "$options": "I"}` fails on the
`I`, because `$options` is case-sensitive. Earlier releases dropped an unknown flag and the pattern
compiled without it, so `"I"` returned a case-sensitive result and `"iz"`
swallowed the `z`. This is the same rule as for an unknown
[`$type` alias](#type).

**What a filter's patterns may hold.** A compiled pattern is kept in the parsed
filter until the request ends, so its size is held, and it is bounded. Past
any of these limits the request is a **`400`** naming the limit, before any
document is read:

| Limit | Value |
|---|---|
| One pattern, compiled | 1 MiB |
| `$regex` conditions in one filter | 32 |
| All the patterns of one filter, compiled | 2 MiB |
| One pattern's lazy DFA cache, per search direction, while matching | 256 KiB (a cap, not a refusal) |

A pattern is only tested here, so its groups are no more than brackets and cost nothing
([ADR-317](decisions.md#adr-317--the-work-of-one-small-update-is-not-the-product-of-its-parts-and-ends-at-the-deadline)).

Every `$match` of a pipeline, its `$lookup` sub-pipelines included, counts as
one filter, and all the entries of an update's or a `find_and_modify`'s
`arrayFilters` count as another, apart from its query filter, which has its
own. A pattern that has matched keeps its search caches until the request ends:
the most measured for thirty-two patterns is 17.7 MiB after matching, about
0.53 MiB per pattern; that is a measurement of the shapes that fill the caches
most, not a guaranteed bound. Most
patterns compile to a few kilobytes. What reaches the limits is a Unicode class
repeated many times: the class `\w` was before it became ASCII,
`[\p{Alphabetic}\p{M}\p{Nd}\p{Pc}\p{Join_Control}]`, compiles to some 55 KiB, so
twenty of it are about 1 MiB and a hundred are refused, where `[A-Za-z0-9_]{100}`
and `\w{100}` compile to a few kilobytes. Many alternatives fit better as one pattern, `"^(abc|def|ghi)"`,
than as an `$or` of one `$regex` each.

---

## Not implemented

| Feature | Status |
|---|---|
| `$vectorSearch` | ✅ Built as the first [aggregation](aggregation.md#vectorsearch) stage, with the fields of the [vector search endpoint](vectors.md); other systems' field names are refused |
| `$` positional update operator (`items.$.qty`) and positional projection (`items.$`) | ✅ Built — the last array the filter matched on, the first element that satisfied it; see [Positional updates](#positional-updates) and [Sort and projection](#sort-and-projection) |
| `$where`, JavaScript execution | ⛔ Never — an obvious injection surface |
| `$jsonSchema` | ✅ Built as a filter operator — see [`$jsonSchema`](#jsonschema) |
| Geospatial operators | ⛔ Not planned |
| Text indexes / `$text` | ⛔ Superseded by [vector and hybrid search](vectors.md) |
| The trigonometric expression operators `$sin`, `$cos`, `$tan`, `$asin`, `$acos`, `$atan`, `$atan2`, `$sinh`, `$cosh`, `$tanh`, `$asinh`, `$acosh`, `$atanh`, `$degreesToRadians` and `$radiansToDegrees` | ✅ Built — see [Trigonometry and logarithms](aggregation.md#trigonometry-and-logarithms) |
| `$log` (a number and a base); `$ln` and `$log10` are built | ✅ Built — see [Trigonometry and logarithms](aggregation.md#trigonometry-and-logarithms) |
| `$sum`, `$avg`, `$min` and `$max` as expression operators (over an array, or over several arguments); the `$group`, `$bucket`, `$bucketAuto` and window forms are built, and `$stdDevPop`, `$stdDevSamp`, `$firstN`, `$lastN`, `$maxN` and `$minN` already take an array | ✅ Built — see [Totals and extremes](aggregation.md#totals-and-extremes) |
| `$binarySize`, `$bsonSize` | ✅ Built — see [Sizes and timestamps](aggregation.md#sizes-and-timestamps) |
| `$tsSecond`, `$tsIncrement` | ✅ Built — see [Sizes and timestamps](aggregation.md#sizes-and-timestamps) |
| `$rand`, `$sampleRate` | ✅ Built — see [Random numbers and `$sampleRate`](aggregation.md#random-numbers-and-samplerate) and [`$sampleRate`](#samplerate) |
| `$documents` (a pipeline that starts from literal documents, with no collection) | ✅ Built — see [`$documents`](aggregation.md#documents) |
| `$collStats`, `$indexStats` | ⏳ Not built |
| `$accumulator`, `$function` | ⛔ Never — JavaScript execution, as `$where` |
| `$meta` | ⛔ Not applicable — there is no text or Atlas Search score to read; see [vector and hybrid search](vectors.md) |
| `$search`, `$searchMeta` | ⛔ Superseded by [vector and hybrid search](vectors.md) |
| `$geoNear` | ⛔ Not planned, with the geospatial operators |
| `$changeStream` | ⛔ Not a stage — see [Change streams](change-streams.md) |
| `$currentOp`, `$listSessions`, `$listLocalSessions`, `$planCacheStats`, `$shardedDataDistribution` | ⛔ Not planned — administration stages of a sharded MongoDB |

---

## Paging

`find` defaults to **100** documents and caps at **10,000**, so an unbounded
query cannot accidentally pull an entire collection into memory.

**Both are silent.** Omitting `limit` returns 100 documents, not all of them,
and asking for more than 10,000 is *clamped rather than refused* — the request
succeeds and returns fewer than were asked for. A client that reads an
unlimited `find` as "the whole collection" processes a prefix and is told
nothing. `count` has no cap, because a count that stopped early would be a
wrong number rather than a short list. `limit: 0` is a **window of nothing**,
not a request for the default: an empty page with no `nextCursor`, on every
access path and every sort order.

```json
{ "filter": {}, "limit": 50, "skip": 100 }
```

**`limit` and `skip` are numbers that are not negative, and a double is truncated.**
`"limit": 2.0`, `2.5` and `2.99` are all `2`, and `"skip": 2.7` skips `2`, as the
reference reads them; a double used to be refused with the error for a field of the wrong
type. A negative one of any kind (`-1`, `-2.0`, `-2.5`), a `NaN`, a string and
`null` are still refused, with a `4xx`. A double that truncates to `0` (`0.0`, `0.5`) is the
count `0`: for `limit`, the window of nothing above.

> **Sharp edge.** `skip` is O(n) even with an index: skipped documents are still
> visited. Deep paging over a large collection is expensive — **use a cursor
> instead.**
>
> **Order without a sort is unspecified.** Which documents a `limit` returns can
> differ between an index-backed query and a scan, because they visit documents
> in different orders. Add an explicit `sort` when the subset matters — this
> matches MongoDB.

**Binary `_id`s order by length, then subtype, then bytes** (MongoDB's order), for
`sort: {"_id": 1}`, its reverse `{"_id": -1}` and cursor paging; two binary `_id`s that
differ only by subtype are two documents ([ADR-251](decisions.md#adr-251--binary-_id-subtypes)).

An unsorted query — or one sorted by `{"_id": 1}`, the order every access path
already delivers — stops scanning once it has `skip + limit` matches and holds
only the page: what it skips is counted past, not kept. A sorted query must see
every match before it can page, but it holds only the `skip + limit` least of
them, and **that window may not exceed 10,000**. A sorted `find` asking for
more is refused with `400` rather than clamped — a clamped `skip` would return
a different page and say nothing. To go deeper through a sorted order, narrow
the filter on the sort field to where the last page ended, which costs a page
instead of everything before it; or sort by `_id` and use a cursor
([ADR-098](decisions.md)).

### Cursors

A full page comes back with a **`nextCursor`**. Send it as `cursor` to get the
page after it, and keep going until no cursor comes back.

```javascript
// first request — no cursor
{ "filter": { "status": "active" }, "limit": 100 }

// -> { "documents": [ ... ], "count": 100,
//      "nextCursor": "AoAAAAAAAAAq" }

// next request
{ "filter": { "status": "active" }, "limit": 100,
  "cursor": "AoAAAAAAAAAq" }
```

**A cursor costs the size of the page, not the size of everything before it.**
Where `skip` re-visits every document it steps over, a cursor is a range bound
handed to storage — so walking a whole collection is linear in the collection
rather than quadratic in it.

| Paging 1,000,000 documents at 100 per page | Total documents visited |
|---|---:|
| `skip` | ~5,000,000,000 |
| `cursor` | ~1,000,000 |

### What a cursor is, and what it is not

- **Opaque.** It is the encoded key of the page's last document, base64url —
  the same convention change-stream resume tokens use. Do not parse it; the
  encoding is free to change.
- **Portable between nodes**, and this is *tested* rather than argued: a
  cluster-harness test walks a collection changing node on every page and
  requires the walk to see every document exactly once. It carries no server
  state, so a page fetched from one node continues correctly on another — which
  matters because [`/v1/topology`](http-api.md#topology) exists to give a client
  somewhere else to go when a node stops answering mid-walk.
- **`_id` order or an index-backed sort.** With no `sort` or `{"_id": 1}`, a
  cursor pages in `_id` order. With any other `sort`, a cursor pages in that
  sort's order (with deterministic `_id` tie-breaking) whenever a non-multikey
  index with no unkeyed documents satisfies the sort. An unindexed, multikey,
  or unkeyed sort gets **no `nextCursor`** on page 1 (falling back to
  in-memory sorting) and refuses a passed `cursor` with `400`. Changing `sort`,
  mixing an `_id` cursor with a sorted query (or vice versa), or dropping or
  altering the backing index also refuses the cursor with `400`.
- **Not a snapshot.** A document inserted ahead of the cursor in the walk's
  order is seen; one inserted behind it is not. What is guaranteed is that a
  document present and unchanged for the whole walk is returned exactly once —
  never skipped, never repeated.
- **`skip` and `cursor` cannot be combined**; both claim to say where to
  resume. A page reached by a non-zero `skip` also carries **no
  `nextCursor`**, full or not: `skip` is for jumping to an offset and a
  cursor is for walking, and a client that mixed the two would be paging
  from a position it did not choose. Start a walk at `skip: 0`, or jump with
  `skip` and treat that page as a one-off.
- **A position in its walk order, not a filter.** For `_id` cursors, sending
  the token with a *different* filter resumes that filter after the same key.
  For sorted cursors, the token carries a fingerprint of the normalized sort
  and backing index, so changing the sort or index is refused with `400`.
- **It does not expire**, and nothing on the server holds it. There is no
  session to keep alive and none to lose.
- **Bound to the collection's visible replacement.** On a name a replacing
  `$out` has replaced, or that was dropped and recreated after one, the token
  carries the stamp of the replacement the name was served by when it was
  issued. After the name is served by another one, the token is refused with
  `400 bad_request`, the message names the collection, and the walk restarts
  without a cursor: a walk never silently crosses a replacement. A member that
  has not yet made visible the replacement the token was issued on (it is
  behind the member that issued it) answers `503 swap_in_progress` instead:
  send the same request again, here or on another member. A member that
  holds no replacement of the name at all answers the same for a token that
  carries one, as it cannot tell it from a replacement it has not yet heard of;
  a token that is not well formed stays a `400 bad_request`. A token
  issued on a replacement is still node-portable across every member serving
  it. A token from a collection with no replacement is the key alone, so a
  plain collection, or a whole database, that is dropped and recreated
  continues it: the walk then reads the new collection from that key on.

`nextCursor` appears when the page filled, `skip` is `0`, *and* the query is
one a cursor can continue — no sort, `{"_id": 1}`, or a sort served directly by
a non-multikey index with no unkeyed documents. All three: a full page in
`_id` or index order asked for with `skip: 5` carries no token.

> **End the walk on a short or empty page, not on a missing token.** A
> collection of exactly 200 documents read 100 at a time hands back a token on
> the second page too — the server cannot know it is the last without looking
> further, and looking further is work the caller did not ask for. The next
> request returns zero documents and no token.

---

## Next

- [HTTP API](http-api.md) — how to send these
- [Key Encoding](key-encoding.md) — the ordering these comparisons rest on
- [Roadmap](roadmap.md) — indexes and the aggregation pipeline
