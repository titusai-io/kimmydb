# Deviations Register

[← Documentation index](README.md)

Where the implementation differs from what was planned or requested, why, and
what it would take to close.

Individual notes live near the code they affect, but scattered notes are not
reviewable — this is the single place to see the whole picture. **Every entry
here is a debt, not a decision that has been quietly retired.**

Status meanings:

- 🔴 **Open drift** — differs from an explicit request, not yet agreed
- 🟡 **Agreed deferral** — differs from the plan, explicitly accepted
- 🟢 **Superseded** — the plan changed for a recorded reason

---

<a id="field-merge-refusals-q7"></a>

## 🟡 Under the `field` merge policy four kinds of update are refused with a 400 where the reference applies them (Q7 step 2)

**Shipped with the Q7 step 2 storage half.** The writer refuses the whole update, changing nothing, for: (1) a 65th contributing writer to a counter; (2) a double increment of an integer or decimal counter that is MATCHED (an upsert that creates the document from a filter naming the field makes a Double register instead, with no deviation), which the reference accepts (an `Int32` or `Int64` field becomes a `Double`, `5` + `1.5` gives `6.5`, recorded in `q7s2-probes/reference-6.0.5/q7s2.out` lines 230-247; a `Decimal128` field stays a `Decimal128`, at 15 digits, line 252); (3) an increment of a MATCHED counter whose `Decimal128` total cannot be represented exactly: the reference ROUNDS the total to 34 digits (34 nines + 0.5 gives `1.000000000000000000000000000000000E+34`, lines 331-335, where the true sum is 10^34 - 0.5) or STORES `Infinity` on overflow (lines 341-345), where ours is refused with `IncOutOfRange`, because a counter must stay exact to merge (Chris's ruling, item 9: a deviation); the rule is that **a sum that would round is refused, for the visible value and for the writer's own running total** (a sum whose exact value is a `Decimal128` at some exponent is accepted: 34 nines + 1 is exactly 10^34, lines 326-330 and 336-340, and is stored as `1.000000000000000000000000000000000E+34`, as there) (see `counter-gain-after-absorb-q7`); this is the design's D5, "exact or 400", and the first implementation refused only the overflow; and (4) a document that already has 256 writers when a 257th writes (`WriterCap`). The reference has neither the 65-contributor nor the 256-writer limit. Not listed: an `$inc` past the Int64 range is refused by the reference too (line 277), so it is not a deviation. The no-match case (`NoLife`) is not a 400: it is "matched 0" and takes the upsert path. A refusal reaches the request as a `400` (`invalid update`) with the writer's own text, and nothing is written, no stamp minted and no clock moved; the same refusals apply to a creation by an upsert. A write refused for the 256-writer cap is told apart from one that changes nothing, and is the `400` too.

**To close:** none planned; the limits are the design's (D5, Q11).

---

<a id="counter-type-q7"></a>

## 🟡 Under the `field` merge policy a counter's type is read from the merged state, so a sequential history that leaves the 32-bit range and comes back ends as an `Int32` where the reference stays an `Int64`

**Raised with the Q7 step 2 counter rule R1.** Concurrent increments have no order, so the type of a counter cannot depend on the order or the partial sums they were added in. The type of a counter here is the narrowest of `Int32` and `Int64` that holds its TOTAL, never narrower than the widest type among the base and every increment operand the counter has seen (an `Int64` operand keeps it an `Int64`; a `Decimal128` makes it a `Decimal128`). This gives the reference's answer in every recorded case: an `Int32` plus an `Int64` is an `Int64`, an `Int32` maximum plus 1 is an `Int64`, an `Int32` 5 plus an `Int64` 0 is the long 5 and counts as modified (`q7s2.out`, d8, d9, z2).

**What differs.** The reference remembers the type a running value has had. A single writer who adds `2000000000` to the `Int32` `2000000000` (the cell is now the long `4000000000`) and then adds `-2000000000` and `-1000000000` leaves the long `1000000000` in the reference, and the `Int32` `1000000000` here, because every operand was an `Int32` and the total fits. Two writers who add `7` and `2147483647` to the `Int32` minimum, concurrently or one after the other, get the `Int32` `6`, the same as the engine's update. Recorded directly in `q7s5d.out` (R1 to R3: once an `Int32` overflow made the stored number an `Int64`, every later step keeps it an `Int64`). Two writers that, concurrently, create an absent field or add to it with zeros of different forms (a `-0` and a `0E+3`) read the canonical sum, `0`, where either serial order keeps the first zero's form: the value is equal and only the form of the zero differs.

**Workaround:** none needed for a counter that is read as a number; `$set` the value as a long (`NumberLong`) or add a long operand when the type matters.

<a id="counter-gain-after-absorb-q7"></a>

## 🟡 Under the `field` merge policy a `Decimal128` increment whose sum would round is refused, and after a base write absorbed the counter a decimal gain read from totals that cancel can differ from the reference

**Raised with Amendment 9 of the Q7 design (the independent review of the typed counters).** A base write absorbs the slots it has seen; what a slot gained since is read as its total minus the total the base absorbed. A `Decimal128` slot total is exact (see (a)), so for the INTEGER operands added after the absorb the difference is the integer sum itself, which a correctly rounded subtraction returns exactly: an `Int32` or `Int64` operand after the absorb reads the reference's integer and type.

(a) **A sum that would round is refused, for the visible value and for the writer's own running total** (`IncOutOfRange`, the 400 of `field-merge-refusals-q7` item 3), where the reference rounds it and applies it. This is the design's D5, "exact or 400" (Chris's Q6 ruling), which that entry already stated: the code refused only an overflow, and now refuses every sum whose exact value is not representable as a `Decimal128` (34 nines + 0.5, recorded in `q7s2.out` lines 331-335, which rounds; the overflow of lines 341-345 was refused already). A sum that is exact at a higher exponent is accepted (34 nines + 1, lines 326-330, is exactly 10^34). The writer's slot total is checked as well as the visible value: a slot total that rounded at the write would read a wrong value once a base write absorbed it, and under a merge each writer's slot would round separately, so the visible value would depend on who added what. `{n: Int32 0}`, `$inc` by `Decimal128("1E+33")`, `$set` `Int32 0`, `$inc` by `Decimal128("0.5")` read a `Decimal128` `0` where the reference reads `0.5`, because the slot's `1E+33 + 0.5` has 35 digits; that last `$inc` is refused. The same `$inc` is accepted, and reads `0.5`, in a new generation of the counter (a non-numeric base was written in between) and on a writer whose slot does not hold the `1E+33`, because the slot there holds the operand alone. The refusal covers a third place: a single writer's increment is accepted only if the counter, read from its own state with the planned slot, equals the visible sum (the read is `base + (total - absorbed)` per slot, and that gain can round although the visible sum and the slot total are exact: `{n: Int32 0}`, `$inc` -1E+34, `$set` the decimal -1E+34, `$inc` +1E+34, `$inc` +1E-34 would read 0, not 1E-34, and is refused; the way out is a `$set`). The same check refuses an increment at a writer whose counter a join of concurrent writers already rounded, when the result would not be what it read plus the operand. A JOIN of concurrent writers, each exact at home, still adds the gains in the canonical order and may round: deterministic and convergent, not the reference's. The `document` merge policy does its arithmetic in the engine and rounds as the reference does; it is not affected.

**Workaround:** `$set` the value the decimal counter should have.

(b) **The residual.** A `Decimal128` operand added after an absorb is still read as the difference of two 34-digit totals. When both the slot total and the absorbed total are exact but their DIFFERENCE needs more than 34 digits, and a new base cancels the high digits, the visible `Decimal128` differs from the reference (deterministic, the same on every member). Worked case: `$inc` by `1E+35`; `$set` to the `Decimal128` `1E+35`; `$inc` by `-1E+35`; `$inc` by `1`. The reference reads `1`. Here the slot's totals are exact (`1E+35`, then `0`, then `1`), their difference `1 - 1E+35` has 35 digits and rounds to `-1E+35`, and the counter reads `1E+35 - 1E+35 = 0`. The case shows that exact totals do not make the gain exact when the totals are far apart; it is the one such case recorded, not a bound on how far apart they must be.

**To close:** keep the exact decimal gain with the slot (a second `Decimal128` per slot and pair), a change of the compact form; not planned.

<a id="rename-of-a-counter-q7"></a>

## 🟡 Under the `field` merge policy `$rename` of a number that has been incremented, or of a sub-document holding one, is refused with a 400

**Raised with the Q7 step 2 effects interface, narrowed by the owner (Q7 amendment 8, revised).** A counter's slots cannot move. A `$rename` is refused (`RenameOfCounter`, 400) only when the source path, or a path below it, is at this moment an integer or decimal cell that an `$inc` has written a slot for, in an alive life the member sees (any generation, absorbed or not): a numeric field that has been incremented keeps its name, and a numeric `$set` over it does not free it. The answer reads "{path}, or a field below it, is a number that has been incremented and cannot be renamed ($set the new name and $unset the old one)". An integer or decimal field with a value and no slot (inserted, `$set`, replaced, or created by an upsert's filter, `$set` or `$setOnInsert`) is renamed like any other field, and so is a field that was incremented and is no longer a number (set to a string, a document or an array, unset, replaced away), or a parent whose incremented child is gone. The slot lives as long as the document's life, so a name that was incremented, freed and holds a number again in the same document is refused again; only a delete and re-insert clears it. The reference renames every field. A rename onto a counter is a `$set` and is allowed. Every rename that is accepted writes the register operations of `$set` new + `$unset` old, so the refusal protects no merge invariant; it only spares a developer the surprise of increments reappearing under the old name. Three cases are stated, not hidden:

- Two concurrent renames of one source (`$rename a b` and `$rename a c`) leave `{b: v, c: v}` on every member; no serial order of the reference gives both. One `clash` record is kept on `a`.
- A rename that races a first `$inc` of the source reads `{a: 5, b: v}` (the reference's order "rename, then increment"), but only when both writers saw the same winning base. If the renamer had seen a newer non-numeric generation, the increment shows in the hidden figure, and the type of the reappearing `a` is the slot's (an `Int32` operand on an `Int64` base reads `Int64` 5).
- A renamed creation cell loses its tag: renaming a `$setOnInsert` or upsert-filter field writes an untagged register, so if an explicit insert of the same `_id` wins, the copy survives beside the insert's fields with no `insertLost` on members that already hold the rename (Step 4 checklist).

**Workaround:** `$set` the new name to the value read and `$unset` the old one.

**To close:** a rename that carries the slots, and the creation tag on the rename's `Set` (Step 4).

---

<a id="field-merge-unsupported-bson-types-q7"></a>

## 🟡 Under the `field` merge policy six BSON types are refused with a 400 where the reference stores them (Q7 step 2)

**Raised with the Q7 step 2 bridge between BSON and the merge state's value type.** The field-level merge state has a value variant for every BSON type except JavaScript code (with and without scope), symbol, DB pointer, min key, max key and undefined. A write that carries one of them, at any depth (a field, an element of an array, a field of a sub-document), is refused whole with a `400` (`BadValue`, naming the type) and changes nothing. The `document` policy stores them as before. The reference stores all six.

**Workaround:** store the value as a string or a number, or keep the collection under the `document` policy.

**To close:** give the merge state a variant for each of the six (a codec change, so a format decision).

---

<a id="pipeline-reorder-only-q7"></a>

## 🟡 Under the `field` merge policy a pipeline update that only reorders the fields of a document is not written, and a new field goes after the fields the document had

**Raised with the Q7 step 2 pipeline-update effects.** A pipeline update (ADR-265) is diffed against the stored document, field by field: a changed or new top-level field is one write, a removed one an unset, and the order of the fields that stay is the writer's (the order they were first written in), not the order the pipeline's result lists them in. So over `{_id: 1, a: 1, b: 2}`, `[{$replaceWith: {_id: "$_id", b: "$b", a: "$a"}}]` changes nothing (`modified: false`), where the reference answers `modified: true` and stores `{_id, b, a}`; and `[{$replaceWith: {n: 9, b: "$b", _id: "$_id"}}]` stores `{_id, b, n}` (the kept field `b` first, then the new `n`), where the reference stores `{_id, n, b}`. A `document` collection stores the pipeline's result as it is. A reorder INSIDE a sub-document is a write (the writer counts an order-only change of a sub-document as a change), under both policies.

**Workaround:** `replaceOne` with the document in the wanted order sets the order.

**To close:** none planned; a pipeline update is a diff, not a replace (the 2026-11-04 ruling).

---

<a id="pipeline-id-type-q7"></a>

## 🟡 Under the `field` merge policy a pipeline update that restates `_id` as another numeric type of the same id keeps the stored `_id`

**Raised with the Q7 step 2 pipeline-update effects.** ADR-265 stores a pipeline result whose `_id` is the same id of another type (`Int32 1` and `Int64 1` are one id) as the result gives it. On a `field` collection `_id` is never an effect: the document's identity is the one it was created with, so `[{$set: {_id: NumberLong(1)}}]` over `{_id: 1}` leaves `_id: 1` (an `Int32`) and answers `modified: false`, where a `document` collection stores the `Int64` and answers `modified: true`. A result with another document's id is refused under both policies.

**Workaround:** none needed; the id is the same id.

**To close:** none planned.

---

## 🟡 The reference's constant folding changes which operand it reads first, and ours reads the operands in the order they are written

**Raised 2026-11-14, from the aggregation sweep q7s4b and q7s4g.** The reference folds the constants of an expression at optimize time, moving them behind the field paths and evaluating them, so the written order is lost. Four visible effects, none followed:

- **A constant that is no number beside a missing path.** `{$add: ["s", "$nope"]}`, `{$add: [true, "$nope"]}`, `{$multiply: ["s", "$nope"]}`, `{$multiply: [true, "$nope"]}` and `{$multiply: [Date(0), "$nope"]}` over a document with no `nope` answer `null` (`q7s4b.jsonl` 357, 377, 1157, 1177, 1197; `q7s4g.jsonl` 602, 606, 607), and `{$add: [Date(0), null]}` is `null` (b:396), while the same constant beside a constant `null` is refused (`{$add: ["s", null]}` code 16554, `{$multiply: ["s", null]}` and `[Date(0), null]` code 14, "Failed to optimize pipeline": b:356, 1156, 1196). Ours reads left to right: `["$nope", "s"]` is `null` and `["s", "$nope"]` is a `400`.
- **A leading null beside a field of a bad type.** `{$add: [null, "$s"]}` and `{$add: [null, 1, "$s"]}` with `s: "x"` are refused by the reference (q7s4g:605, 610); ours answers `null`, the first operand deciding.
- **An `$ifNull` replacement that is not taken.** `{$ifNull: ["$a", {$divide: [1, 0]}]}` over a document where `a` is set is refused by the reference, which evaluated the replacement at optimize time (q7s4g:619 to 623); ours does not read it, as `$cond` does not read the branch it does not take.
- The order between two **field** paths at run time is as written in both: `[$n, $s]` is `null` and `[$s, $n]` is refused (q7s4g:280 to 599, which agree).

**Why.** The order is an artifact of an optimizer, not a rule of the language, and following it would mean this engine folding constants in the same way, for a difference that only a pipeline written with a constant first can meet.

**To close:** none planned.

---


## 🟡 A date plus or minus a `Decimal128` is a `400`, where the reference answers

**Raised 2026-11-14, from the aggregation sweep q7s4g.** `$add [date, Decimal]` works in the reference: the decimal is rounded to a whole number of milliseconds (`Decimal(1000)` is `+1000`, `Decimal(1.5)` is `+2`: q7s4g:212 to 220, 242), and a Decimal `NaN` gives the date `Long.MIN` for every date (221, 222, 224, 225, 227, 228); `$subtract [date, Decimal NaN]` is code 159. Ours refuses a decimal beside a date (`$add needs numbers or one date, found a decimal`), as the entry "Arithmetic on a `Decimal128` differs from MongoDB's in four places" records ("Date arithmetic with a decimal stays refused"). The other date rows fit: a double, a long, an overflow and a `NaN` or an infinity (q7s4g:140 to 246).

**Why.** Following it needs a rule for the half (unrecorded beyond 1.5) and for the `NaN`, which is a date that no client can print; the refusal says what is not supported.

**To close:** a ruling on the rounding and on the `NaN` row.

---

## 🟡 An empty argument list of `$add`, `$multiply`, `$and` and `$or` is a `400`, where the reference answers `0`, `1`, `true` and `false`

**Raised 2026-11-14, from the aggregation sweep q7s4b.** `{$add: []}` is `0`, `{$multiply: []}` is `1`, `{$and: []}` is `true` and `{$or: []}` is `false` in the reference (`q7s4b.jsonl` 2516, 2524, 3540, 3541). Each is refused here for needing at least one argument, as `$concatArrays: []` and `$setUnion: []` are (see "Set operators answer in a fixed order": q7s4c:158, 228).

**Why.** An empty list is a pipeline built by a program that forgot its input; the answer that is the identity of the operator hides it. Kept strict.

**To close:** none planned. A pipeline that builds the list from data wraps it: `{$add: [0, ...]}`.

---

## 🟡 An empty `$addFields` or `$set`, and an `includeArrayIndex` that names the unwound path, are a `400`, where the reference answers

**Raised 2026-11-14, from the aggregation sweep q7s4a.** `{$addFields: {}}` and `{$set: {}}` answer the documents unchanged in the reference (`q7s4a.jsonl` 42, 55), and `{$unwind: {path: "$arr", includeArrayIndex: "arr"}}` writes the index over the element (244). Here the first two are refused (`needs at least one field`) and the third is refused (`includeArrayIndex cannot be the same field as path`: it would overwrite the unwound element with its index on every row, which [aggregation.md](aggregation.md#unwind) states). The refused combined `$lookup` (q7s4a:265) is under "Array expression operators are lenient about null where MongoDB errors". `$project {}` is refused by both.

**Why.** A stage that does nothing, and a field that is written and then overwritten, are mistakes; a refusal says so.

**To close:** none planned.

---

## 🟡 A `find` is bounded: no `limit` is 100, more than 10,000 is 10,000, and `limit: 0` is an empty page, where the reference returns every match for a missing limit and for 0

**Raised 2026-11-14, from the query sweep q7s3c and q7s3f.** In the reference a `find` with no `limit`, with `limit: 0` and with `limit: 0.0` returns every document it matches: `skip 10 limit 0` over 40 documents answers the remaining 30 in sort order (`q7s3c.out` c0031 line 1384, c0032 line 1430), and a `limit` of `0`, `0.0` and `0.5` (a double is truncated, so the last is `0` too), with and without a `skip`, answers all eight documents (`q7s3f.jsonl` lines 192 to 199). Here a find is bounded by design ([ADR-098](decisions.md)): a missing `limit` is **100**, a `limit` over **10,000** is clamped to 10,000, both silently, and `limit: 0`, or a double that truncates to `0`, is a window of nothing, an empty page with no `nextCursor` on every access path and every sort order. A client that passes `0` as the driver idiom for "no limit" gets an empty `200` and no error. The rest of the reference's rule is followed: a negative `limit` or `skip` of any type is refused (its code 51024, a `4xx` here: `q7s3c.out` c0048 line 2166, c0049 line 2212; `q7s3f.jsonl` lines 180 to 191), and a double that is not negative is truncated (`2.0`, `2.5`, `2.7` and `2.99` are `2`: lines 168 to 179, c0050 line 2258, c0051 line 2304).

**To close:** reading `0` as "no limit" is not planned, since it would make a value that is more often a bug the unbounded one; a client that reads everything walks with a cursor ([Cursors](query-language.md#cursors)). Refusing `0` with a `400`, so that the difference is loud, is open.

---

## 🟡 An `$inc` or `$mul` that leaves a NaN, and a `$push` whose `$slice` leaves the array as it was, count as modified in the reference and not here

**Raised 2026-11-14, from the update probes q7s2j and q7s2k on the reference (6.0.5).** A write that leaves the stored bytes as they were is not written and is not counted in `modified` ([ADR-208](decisions.md)). The reference counts two kinds of such write as modified (`nModified` 1), and answers the same document. **A stored NaN**: `$inc` and `$mul` of a number over a stored double or decimal `NaN` give `NaN` again, which the reference compares as unequal to itself, so it counts and writes it (`q7s2k.out` k0277 line 1661, k0376 line 2255, k0726 line 4355, k0826 line 4955: 64 cases over the integer, long, double and decimal operands). **A `$push` whose `$slice` leaves the array unchanged**: `{$each: [8, 9], $slice: 0}` over `[]` (`q7s2j.out` j1017 line 6098), `$slice: 2.0` over `[1, 2]`, `[{a: 1}, {a: 2}]` and `[[1, 2], [3]]` (j1039 line 6230 to j1041), and `$slice: 0` with `$sort: 1` over `[]` (j1115 line 6686), and an empty `$each` with a `$sort` that leaves the array in the order it had (q7s3j0201, q7s3m0031, q7s3m0032 and q7s3m0035, each `nModified` 1): the reference does not compare the array it built with the one it held. Here nothing is written and `modified` is 0 for all those forms and all 64 NaN cases; the document, the stamp and the oplog are as they were.

**Why.** The count and the write are one decision here, made on the stored bytes. Counting a write that changes no byte would mean writing it, minting a stamp and replicating it, which is the cost [ADR-208](decisions.md) removed, for a number that says "something happened" about nothing.

**To close:** none planned.

---

## 🟡 An invalid sort direction is refused on every `find_and_modify`, where the reference refuses it only when it has to sort

**Raised 2026-11-14, from the `findAndModify` probe q7s2p.** `sort: {a: 2}` is a `400` here whatever the filter is. The reference refuses it (code 15975, `$sort key ordering must be 1 (for ascending) or -1 (for descending)`) for a filter that matches nothing, one document, several or all of them (`q7s2p.out` p0019 line 182 and the seven cases beside it), and **applies** the update, ignoring the sort, when the filter is a point lookup on `_id`: `query: {_id: 3}, sort: {a: 2}` updates the document and answers it (p0107 line 1054, p0108). The cause is not recorded; a point lookup on `_id` needs no sort. Here the sort is parsed with the request, before any plan, so a bad direction is refused the same way for every filter.

**Why.** Here the sort is parsed with the request, before any plan, so its validity does not depend on the plan. The refusal stays (kept, as the reference's answer for a point lookup is not worth a plan-dependent refusal).

**To close:** none planned.

---

## 🟡 `arrayFilters` with a replacement document is a `400`, where the reference ignores it

**Raised 2026-11-14, from the positional probe q7s2l.** `{update: {arr: []}, arrayFilters: [{x: 2}]}` replaces the document in the reference, which reads `arrayFilters` as meaningful to operators only and does not look at it (`q7s2l.out` l0297 line 1778: `nModified` 1, `arr: []`; the update table's row `q7s2l0297`). Here it is `400` (`arrayFilters apply to update operators, not to a replacement document`), as it is for a pipeline update (the reference refuses that one too, and an empty list is accepted by both). The filters name identifiers a replacement cannot use, so a request that sends them has misunderstood its update, and applying it silently would hide that.

**To close:** none planned.

---

## 🟡 A `null` `query` of `find_and_modify` is a `422`, where the reference reads it as no filter

**Raised 2026-11-14, from the `findAndModify` probe q7s2p.** `{query: null, update: {$set: {z: 1}}}` updates the first document in the reference (`q7s2p.out` p0291 line 2903). A `null` `filter` is refused here at the body (`422`, `filter: invalid type: null, expected a non-null value`): a filter is a document, and `{}` says "every document" in the one way the API reads.

**To close:** none planned.

---

## 🟡 A `find` or `find_and_modify` projection that names a path and a path below it lets the shorter path decide, where the reference refuses it

**Raised 2026-11-14, from the `findAndModify` probe q7s2p.** `fields: {c: 1, "c.d": 1}` is refused by the reference (code 31249, `Path collision at c.d remaining portion d`) and the update is not applied (`q7s2p.out` p0179 line 1770, p0180 line 1779). Here the projection is applied: where one path is a prefix of another the shorter one decides, so `c` is included whole ([ADR-214](decisions.md)). The other order and an exclusion pair are not recorded; the same reading holds for them here. A `find` is: `{c: 1, "c.d": 1}`, its other order and an exclusion pair over four documents are refused with 31249 or 31250 (`q7s3d.out` q7s3d0027 line 236, d0028 line 245, d0029 line 254), and here the shorter path decides.

**To close:** a refusal of an ancestor and its descendant in the projection parse, which is small. Not planned until the reference's answer is wanted.

---

## 🟡 A projection value that is a `$slice` or an expression (a string, a `"$field"`) is a `400`, where the reference applies it

**Raised 2026-11-14, from the probes q7s2p (`findAndModify`) and q7s3d (`find`).** The projection of a `find` and of a `find_and_modify` takes `0`, `1` or a boolean for a path. The reference also takes two other values, and answers them; here each is a `400`.

**`{path: {$slice: n}}` and `{path: {$slice: [skip, n]}}`** (the refdiff's group of 22 cases: 18 finds of `q7s3d`, 4 `findAndModify` of `q7s2p`). The reference keeps the document whole and cuts the array at `path`: `{arr: {$slice: 2}}` over `[5, 6, 7, 8]` answers `[5, 6]` (`q7s3d0052`), `{$slice: [1, 2]}` answers `[6, 7]` (`q7s3d0056`), `{$slice: [-2, 1]}` answers `[7]` (`q7s3d0057`), `{$slice: 0}` answers `[]` (`q7s3d0054`), a Double count reads as its whole part (`q7s3d0061`, `q7s3d0062`: `2.5` answers two elements), a path through a document works (`{"c.e": {$slice: 2}}`, `q7s3d0066`), and a value that is not an array is left as it is (`{a: {$slice: 1}}`, `q7s3d0070`). It refuses `[1, 0]`, `[1, -1]` and a list of three (code 28724, `q7s3d0058`, `q7s3d0060`, `q7s3d0065`), and a string count or a list of one (code 28667, `q7s3d0063`, `q7s3d0064`); those refusals are also `400` here, with other words. A `findAndModify` that carries one applies its update (`q7s2p` p0185 to p0188: `fields: {"c.e": {$slice: 1}}` and `{a: {$slice: 1}}`, with `new` true and false); the recording holds the effect on the stored documents and `lastErrorObject` only. **`q7s2z`** records the three forms of `$slice` (`2`, `[1, 2]`, `-1`) over `a = [1, 2, 3, 4]` through `findAndModify` with `new` true, `new` false and `remove` (z0031 to z0033, z0035 to z0037, z0039 to z0041) and through `find` (z0034 answers `a: [1, 2]`, z0038 `[2, 3]`, z0042 `[4]`, the other fields whole), a `$slice` beside an inclusion (`{b: 1, a: {$slice: 2}}` answers `{_id, a: [1, 2], b}`, z0043 to z0046), and a path (`{"c.d": {$slice: 1}}` answers `c: {d: [5]}`, z0067 to z0070). The three `findAndModify` rows of each form apply (`lastErrorObject.n` 1, the update stored with `z` added), and the returned document is the top-level `value` of each record, the same shape as the `find` row: with `new` true the projection of the updated document (z0031 returns `{_id: 1, a: [1, 2], b: "x", c: {d: [5, 6]}, z: 1}`), with `new` false and with `remove` the projection of the document as it was (z0032, z0033: the same without `z`; z0036, z0037 `a: [2, 3]`; z0040, z0041 `a: [4]`), and `{b: 1, a: {$slice: 2}}` returns `{_id, a: [1, 2], b}` in all three (z0044, z0045; z0043). `{"c.d": {$slice: 1}}` returns the whole document with `c.d` cut to `[5]` (z0067 to z0069).

**A literal or an expression as the value** (10 cases: 8 finds of `q7s3d`, 2 `findAndModify` of `q7s2p`). `{a: "x"}` answers `a: "x"` for every document (`q7s3d0021`), and `{a: "$b"}` answers `a` as the value of `b`, with no `a` where the document has no `b` (`q7s3d0087`). A `findAndModify` with `fields: {a: "$b"}` applies its update (`q7s2p` p0191, p0192); the document it returns is in `q7s2z` (below). **`q7s2z` (`find`, and its `findAndModify` twins, whose returned `value` has the shape of the `find` row, in `new` true, `new` false and `remove`):** `{a: "x"}` answers `a: "x"` (z0050; z0047 to z0049), `{a: "$b"}` answers `a: "x"`, the value of `b` (z0054; z0051 to z0053), `{a: {$add: [1, 2]}}` answers `a: 3` (z0058; z0055 to z0057), `{a: {$literal: 5}}` answers `a: 5` (z0062; z0059 to z0061), and `{a: 1, b: "$b"}` answers `a` whole with `b: "x"` (z0066; z0063 to z0065). A projection that mixes inclusion and exclusion (`{a: true, b: false}`) is refused with code 31254 in `find` and in the three `findAndModify` forms (z0071 to z0074), as an `$elemMatch` projection is answered (`{a: {$elemMatch: {$gt: 2}}}` answers `a: [3]`, z0078, and the `value` of z0075 to z0077 is `{_id: 1, a: [3]}`) and the positional `{"a.$": 1}` is refused: code 51246 on `find` and on `findAndModify` with `new` false and `remove` (z0080 to z0082), and code 2 ("cannot use a positional projection and return the new document") with `new` true (z0079). These are the cases of the same entry; every other expression the projection takes is not recorded.

Here a `find_and_modify` that carries either value is the `400` as a whole, where the reference applies the update.

**To close:** the `$slice` cut over the projected array is small and the forms above are recorded; the expression value is the aggregation `$project` engine over a single document and is larger. Not planned until the reference's answer is wanted.

---

<a id="memory-limit-adr-269"></a>

## 🟡 The stages that block hold their input and the answer is one body, refused past a memory limit, where the reference spills to disk and answers in cursor batches

The reference streams documents through a pipeline into 16 MB cursor batches, holds each blocking stage (`$group`, `$sort`, `$bucket`, `$bucketAuto`, `$setWindowFields`) to 100 MB and, since 6.0, spills past it to disk; the same pipeline is constant-memory there. This server holds what a stage keeps, and refuses what does not fit, with `413 answer_too_large` past `aggregate.memory_limit_bytes` (derived from the memory the member runs under: half of a pool that is a tenth of the container's memory limit or the RAM, about 100 MiB in a 2 GiB container) and `503` (`retry: wait`) when the node's pool, `aggregate.memory_pool_bytes`, is held by other requests, where the reference answers (ADR-269). The unit is an estimate of the memory a parsed document takes (ADR-269), not its BSON size: about the BSON size for a long string, and many times it for a document of many small fields (400 integer fields: about 24 times), so the limits are bounds proportional to memory and not ceilings on it. The reference's `getMore` is not offered: the answer is one body, documents and the JSON built from them held until it is sent.

**What streams (closed by ADR-270, P1 and P2).** The stages that hold one document (`$match` after the first, `$project`, `$addFields`/`$set`, `$replaceRoot`/`$replaceWith`, `$unset`, `$redact`, `$unwind`, `$skip`, `$limit`) pass it on and hold nothing, and the stages that keep a state hold the state and not their input: `$count` a counter, `$group`, `$bucket` and `$sortByCount` their groups, a `$sort` with a `$limit` after it (and an optional `$skip` between them) the first `skip + limit` documents, `$sample` its sample. So `[{$count: "n"}]`, `[{$limit: 5}]`, `[{$sort: ..}, {$limit: 10}]`, `[{$group: {_id: "$k", n: {$sum: 1}}}]` and `[{$sample: {size: 5}}]` over a collection above the per-request limit (about 102 MiB of BSON in a 2 GiB container) are answered, as the reference answers them, and `[{$addFields: ..}, {$match: ..}]` over documents it cannot hold at once likewise. A `$skip` and a `$limit` are moved ahead of the stages that neither filter nor change the count, so `[{$sort: ..}, {$project: ..}, {$limit: 10}]` is a heap of ten.

**What is left.** (1) A **stage that blocks** holds its input, charged as it arrives and refused past the limit: a `$sort` with no `$limit` right after it, `$bucketAuto` (it cuts the sorted run of every value), `$setWindowFields`, `$densify`, `$fill`, `$facet`, `$lookup`, `$graphLookup` and `$unionWith`. A pipeline that begins with one of them reads its source whole (`the source read`, with the 100,000-document ceiling and its `400`). (2) A state that grows with the input: a `$group` over keys that never repeat holds a bucket for each document, and `$push` and `$addToSet` hold every value, the same as in the reference but where it spills; they are held to the 100,000-document ceiling by the number of groups and to the byte limit. (3) The **answer**, one body, is held until it is sent: an answer of more than about half the limit is refused, where the reference sends it in batches. Everyday figures and the remedies: `docs/operations.md#what-the-limit-refuses-today`.

**To close:** a spill to disk for the stages that block, and the answer in cursor batches (a contract of its own, since a status cannot change once a batch is sent; ADR-270 item 4). Neither is planned.

---

<a id="pipeline-stage-limit-adr-270"></a>

## 🟡 A pipeline is held to 1,000 stages, counted as the reference counts the stages it measured

**Raised 2026-11-02, with ADR-270; counting measured on the reference the same day.** An aggregation is refused with `400` (`a pipeline has 1001 stages, over the limit of 1000 (a stage that expands, such as $count, counts as two). A $facet branch and a $lookup or $unionWith sub-pipeline are each counted on their own`) when its stages weigh more than `MAX_PIPELINE_STAGES` (1,000), and a pipeline-style update likewise (`an update pipeline has 1001 stages, over the limit of 1000`). Any length was accepted before: the 2 MiB body limit allows about 170,000 stages of `{"$skip": 0}`, and the stages of a run now take each document through a loop that does not grow the stack with them (ADR-270), so the bound is a limit on what a client may send, not what keeps a worker standing. The reference refuses with "Pipeline length must be no longer than 1000 stages".

**What is counted.** The elements of the array a client sends, each as one, with five that weigh two because the reference counts what they expand to (`aggregate::stage_weight`): `$count`, `$sortByCount`, `$bucket`, `$setWindowFields` and `$densify`. Measured: with 999 `$skip` stages those five are refused and with 998 they are accepted. Everything else probed weighs one: `$bucketAuto`, `$group`, `$unset`, `$set`, `$addFields`, `$replaceWith`, `$replaceRoot`, `$project`, `$match`, `$sort`, `$limit`, `$unwind`, `$sample`, `$redact`, `$lookup`, `$unionWith`, `$facet`, `$fill`, `$graphLookup`, and a `$merge` or `$out` as the last stage. Every pipeline is counted on its own: the top level, each `$facet` branch, and the sub-pipeline of a `$lookup` or a `$unionWith`, so a pipeline of 1,000 stages may hold a `$facet` whose branches have 1,000 each, as in the reference. A pipeline-style update (an array of `$set`, `$unset` and `$replaceRoot` stages) is counted in the same way; all its stages weigh one.

**What could differ.** A stage that was not probed counts one here: a `$fill` with a method, the variants of `$densify`, `$geoNear` (not built). If the reference expands any of them, a pipeline of 999 other stages and one of those is accepted here and refused there. The probes are `q8-probes/q8d-weights.js` and `q8-probes/adr270-p1.js`.

**To close:** probe the remaining stage variants and give each its weight.

---

<a id="skipped-documents-adr-270"></a>

## 🟢 An error from a document that a later `$skip` or `$limit` would drop was raised, where the reference answers

**Was** (raised 2026-11-02, with ADR-270). A stage that streams takes each document through the whole run of them, so a `$limit` that is full ends the scan and an error in a document past it is not raised, as in the reference. A `$skip` before the failing stage did not do the same: `[{$addFields: {x: {$divide: [1, "$d"]}}}, {$skip: 5}, {$limit: 2}]` over documents of which a skipped one has `d: 0` was a `400` (`can't $divide by zero`), where the reference answers the two documents after the skip. The reference's optimizer moves a `$skip` and a `$limit` ahead of the stages that neither filter nor change the number of documents, so the skipped documents are never evaluated, and this build evaluated every document that reached the skip.

**Now** (closed 2026-11-02, ADR-270 P2). The parse does the reference's reordering (`aggregate::move_windows`): a run of `$skip` and `$limit` is one window (`$skip: 2, $skip: 3` is `$skip: 5`, `$limit: 10, $limit: 3` is `$limit: 3`, `$limit: 8, $skip: 5` is `$skip: 5, $limit: 3`, a `$skip` of 0 is no stage), and the window moves ahead of `$project` (and `$unset`), `$addFields`/`$set`, `$replaceRoot`/`$replaceWith` and `$lookup`, repeatedly, and ahead of a `$match` of nothing that is not the filter of the source. Measured on the reference (`q8-probes/adr270-reorder.js` and `adr270-reorder2.js`, outputs `q8-probes/reference-6.0.5/phaseB-q8d/20261102T1809Z/adr270-reorder.out` and `adr270-reorder2.out`), 20 documents with `d: 0` in the fourth: `[$addFields (divide), $skip 5, $limit 2]` answers `[5,6]`, and so do `$project`, `$set`, `$replaceRoot`, `$replaceWith` and a `$lookup` whose sub-pipeline fails on that document; `[$addFields, $limit 8, $skip 5]` answers `[5,6,7]`, `[$addFields, $limit 10, $limit 3, $skip 5]` answers `[]`, `[$addFields, $skip 2, $skip 3, $limit 4]` answers `[5,6,7,8]`; the window stays behind `$match`, `$redact`, `$group`, `$sort`, `$unwind`, `$sample`, `$sortByCount`, `$setWindowFields` and `$graphLookup`, so that an error in a stage before one of them is raised (`[$addFields (divide), $sort, $skip 5, $limit 2]` and the same with `$unwind` are `400` in the reference), and both agree. An error inside the window is raised by both. The same rows are tests (`aggregate::reorder_tests`, `exec::stream_tests`, `tests/pipeline_differential.rs`).

**An empty `$match`, a `$skip: 0`, and a window that takes nothing.** A `$skip: 0` is no stage, as the reference drops it (`q8-probes/reference-6.0.5/phaseB-q8d/20261102T1809Z/adr270-skip0.out`: neither it nor an empty `$match` is in the optimized plan of `[$addFields, $skip 0]`, `[$skip 0, $sort]`, `[$skip 0]`, `[$sort, $skip 0]` or `[$match {}, $sort]`); `[$skip: 0, $sort]` therefore begins with the `$sort` and reads its source whole, with the 100,000-document ceiling. An empty `$match: {}` is passed by the window as well, unless it belongs to the pipeline's leading `$match` run (those stages are the filter of the source and stay first). The reference drops an empty `$match`: its recorded row `movable, then $match, then skip => [5,6]` (`[$addFields (divide), $match: {}, $skip 5, $limit 2]` over the same documents) answers, where a `$match` that filters raises the error (`q8-probes/reference-6.0.5/phaseB-q8d/20261102T1809Z/adr270-reorder.out`). The rewrite can also produce a `Stage::Limit(0)` that no request can write (`$limit: 0` is a `400`): `[$limit 3, $skip 5]` becomes a `$limit 0` alone, a window that takes nothing (a `$skip` before it would only be documents for a `$sort` to keep). The chain treats it as a limit that is full before any document, so the pipeline reads nothing from the source (no index walk, no document examined, behind a `$sort` as well) and answers an empty set, as the reference answers `[]` for `[$addFields, $limit 10, $limit 3, $skip 5]`.

**What could differ.** The reference's optimizer is a cost choice, and the rules above are the ones measured: a stage the probes did not cover (`$unionWith` is not moved, though a window after it answers in the reference where the union's sub-pipeline would fail; `$facet`, `$merge`, `$out`) keeps the window behind it here. Where the reference moves a window and this build does not, an error that the reference never raises is raised here.

---

## 🟡 `$setWindowFields`, `$densify` and `$fill`: Decimal128 read as doubles, a date `unit` that defaults, a sliding deviation that is NaN, and a few edges

**Raised 2026-10-31, with ADR-264; revised after review.** `$setWindowFields`, `$densify` and `$fill` are built ([aggregation.md](aggregation.md#setwindowfields)). The order of the partitions, `"current"` in a range window, `$expMovingAvg`, `$locf` without a sort, a missing or null `$densify` field, the `$densify` grid and the months' drift, the covariance operators and the documents a window refuses all follow the reference. Where they differ:

- **`Decimal128`.** `$derivative`, `$integral`, `$expMovingAvg`, the standard deviations and the covariances read a `Decimal128` as a double and answer a double, where the reference answers a `Decimal128` for a decimal input. `$densify` refuses a `Decimal128` field or step; the reference densifies it. A `range` window compares sort values and bounds as doubles, so a long beyond 2^53 is compared by its nearest double (the reference compares exactly). `$sum`, `$avg` and the interpolation of `$linearFill` and `$fill` `linear` are exact in decimal, as the reference's are.
- **A date `unit` that is left out.** `$derivative` and `$integral` over a date `sortBy` with no `unit` are milliseconds here; the reference refuses them (error 5624901, 5423902). A date as the **input** of `$derivative` is refused here (`400`); the reference answers the difference in milliseconds.
- **A sliding deviation with a NaN or an infinity in the window** answers NaN while it is in the window (null for one value of a sample) and the deviation of the rest after it has left. That is what `$group` answers over the same documents. The reference answers null while it is in the window and then a wrong constant (1.89 for every later row) until the end of the partition.
- **Last digits.** A sliding `$stdDevPop`, `$stdDevSamp`, `$covariancePop` or `$covarianceSamp` is a running sum about the first value of the window that is rebuilt from the window every so many steps (at every step for a window of 16 or fewer), so a window of equal values is exactly `0` where the reference leaves `7e-9`, and a covariance is within a few units of the last digit of the reference's. A sliding `$sum` and `$avg` of doubles is the exact sum rounded once (the reference rounds a few sums wrongly: `0.7 + 0.1 + 3.3` is `4.0` there and `4.1` here). `$integral` is the exact sum of the trapezoids. The sum of the doubles of a window is the **exact** sum rounded once, with an infinity where it rounds past the largest double; a `$group` adds them one at a time, so over `[1.7e308, 1.7e308, -1.7e308]` it is infinite where a window's `$sum` is `1.7e308`.
- **Covariance with an infinite pair.** A pair with an infinity in a sliding window answers NaN here while the pair is in the window (as `$group` would over the same documents); the reference skips the pair in a sliding window (its answers are `0.0, 0.0, 0.5` where this build's are NaN) and answers Infinity over the whole partition.
- **Sums and integrals near the double maximum.** `$sum`, `$avg` and `$integral` are exact here and rounded once: over `[1.7e308, -1.7e308]` a sliding `$sum` is `0.0` and a later window holds its own sum. The reference answers Infinity for every later window once a partial sum has passed the largest double (and `0.0` for an area of 1.5 after it).
- **A deviation of one value.** `$stdDevPop` of one value is a **double** `0.0` over the whole partition (no `window`, or a lower bound of `"unbounded"`) and an **integer** `0` in a window that can lose a document (`[-1, 0]`, `[0, 0]`), as the reference answers each; a window with an `"unbounded"` lower bound and an upper bound at the current document (a cumulative deviation) is answered as the whole partition is, which is the reference's accumulator for it by its source and was not probed.
- **Integer sums are as wide as their total needs, as in the reference** (ADR-268). `$sum` of integers in a window is an `Int32` while ints are added and the total fits, and an `Int64` once a long is added or the total leaves `Int32`. Only a sliding window differs, in the bullet below.
- **`$addToSet` answers in the order its members first appear in the window.** The reference answers in sorted order once the window has dropped a document (and in the order of appearance before that); the order is unspecified in both.
- **`$densify` after a `"full"` range** ends each partition's grid in ascending order of the partition values; the reference ends in a hash order. The generated count is held to the pipeline's 100,000 documents in all, with the input, where the reference holds the generated documents to 500,000; the bytes are held to the request's memory budget (`aggregate.memory_limit_bytes`, ADR-269), `413` past it, where the reference has its own memory limit.
- **A sliding window `$sum` is typed by what the window holds now, not by its history** (ADR-268). The reference's `RemovableSum` remembers: `$sum` of the longs `[LMAX, 1, 2]` over `[-1, 0]` is the long `LMAX`, then a **double** `9223372036854775808.0`, then the int `3`, so integer inputs can turn into a double and an int. Here the third window holds the longs `1` and `2` and the answer is the long `3`; any long in the window makes a long, any double a double, ints alone the narrowest width that holds the total, and a total past `Int64` is a double. A cumulative or whole-partition window is typed as a `$group` sum is, as the reference types it.
- **The byte budget.** `$setWindowFields`, `$densify` and a `$fill` method hold what they buffer to the request's memory budget (`aggregate.memory_limit_bytes`, derived from the memory the member runs under: about 100 MiB of BSON in a 2 GiB container, ADR-269), shared with everything else the request holds, refused `413` as the total passes it. The reference spills to disk.
- **Strictness.** A `documents` bound, a `$shift` `by` and a `range` bound with a `unit` must be whole numbers that fit 32 bits, as in the reference; a `range` bound of a date `unit` is refused for a fraction.

- **`$fill` with `value` reading a field path that reaches nothing** (or `$$REMOVE`) fills nothing: a missing field stays missing and a field that holds an explicit `null` is removed, as the reference does (it was `null` before).

**To close:** a `Decimal128` path through the deviations and the derivative family, and exact comparison of longs beyond 2^53 in a range window. Neither is planned.

---

## 🟡 The string, document and type operators: a few edge cases are read narrowly, and a missing value is told apart only where the reference makes it matter

**Raised 2026-10-31, with ADR-260.** `$trim`, `$ltrim`, `$rtrim`, `$indexOfCP`, `$indexOfBytes`, `$regexMatch`, `$regexFind`, `$regexFindAll`, `$replaceOne`, `$replaceAll`, `$strcasecmp`, `$strLenBytes`, `$substrBytes`, `$mergeObjects` (expression and accumulator), `$getField`, `$setField`, `$unsetField`, `$type` and `$isNumber` follow the reference; these are the differences.

- **The regex operators are not PCRE.** They use the `$regex` filter's engine: no backreferences or lookaround (a `400` when the pattern is parsed or evaluated), no atomic groups (`(?>)`), no `\Q..\E`, no `\Z`, `\G`, `\h` or `\R` (and no other PCRE escape outside `regex`'s syntax: `\H`, `\X`, `\K`, `\C`), which work in the reference, **no possessive quantifiers** (`a*+`, `a++`, `a?+`, `a{n,m}+`: the engine would read them as a repetition of a repetition, so `a*+a` would match `aa` where the reference matches nothing), a size limit per pattern, and a count shared with the pipeline's other patterns (32). The two refusals of the engine's own kind are a `400` naming the construct, in the `$regex` filter, the three operators, a `$jsonSchema` filter and a validator being set; a validator **already stored** whose pattern holds a possessive quantifier still loads, read as the repetition of a repetition it was read as before, so it keeps validating until it is replaced. The flags are `i`, `m`, `s`, `x` and `u` (`u` is accepted and changes nothing). `\d`, `\w`, `\s` and `\b` are ASCII, as the reference's are; the rest is Unicode, and `i` folds `é` with `É`, as the reference does. Under `i`, a `\w` written inside brackets (`[\w-]`) also takes in U+017F, which the reference's does not (it takes in U+212A there, as this does; outside brackets neither takes in either, here and there). `$` and `\Z` differ in the way the `$regex` filter's do (`$` matches only at the very end, not before a final newline). Matching is by code point, and `idx` counts code points. The same engine now reads `\d`, `\w` and `\s` as ASCII in the `$regex` filter and in a validator's `pattern`, which is a change from 0.58.0 (CHANGELOG, "Breaking").
- **A computed `regex` is compiled per document** (the last pattern is kept), outside the pipeline's budget; each pattern is still bounded by the per-pattern size limit.
- **`$strcasecmp` and `$substrBytes` coerce only strings, null and numbers** to text, a double as `%g` prints it, as the reference does. The reference also renders a date, a timestamp, code and a symbol; here those are a `400`.
- **`$regexFindAll`'s 64 MiB limit is counted as BSON bytes of the documents it would return**, which is this server's reading of the reference's output-buffer limit; the two counts agree to within the documents' framing, not byte for byte, so an answer within a few percent of 64 MiB may be refused by one and not the other. The error is the `413` `ValueTooLarge` (code `answer_too_large`), where the reference's is `51151`; its message names the output and the limit. A string of 16 MiB or more built by `$concat`, `$replaceOne` or `$replaceAll` is the same `413` ("the string $concat builds is N bytes, over the 16 MiB string limit"), where the reference's codes are `16493` and `13548`. What a search needs to find the groups of the pattern counts as in hand, and so does what a `$regexFind` answers ([ADR-317](decisions.md#adr-317--the-work-of-one-small-update-is-not-the-product-of-its-parts-and-ends-at-the-deadline)): the engine makes room for every group in every state of the pattern.
- **An array or a document an expression builds is held to 16 MiB of BSON,** with the same `413` ([ADR-267](decisions.md#adr-267--the-documents-an-expression-builds-are-held-to-16-mib-an-accumulator-takes-one-expression-a-regex-as-a-fields-value-is-a-pattern)). Arrays: `$concatArrays` (a `$reduce` that doubles an array stops there), `$map`, `$zip`, an array literal, `$split`, `$objectToArray`, `$range` and the `N` forms of `$firstN`, `$lastN`, `$maxN` and `$minN`. Documents: an object literal, `$mergeObjects` (the expression and the `$group` accumulator), `$setField`, `$arrayToObject`, and the fields `$addFields`, `$set` and `$project` write (a `{copy: "$$ROOT"}` repeated would double the document). A `$reduce` that doubles a document (`{l: "$$value", r: "$$value"}`, or a `$mergeObjects` of two copies) stops at the step that would pass the limit; before this it copied the document twice a step, reached 5.3 GiB in 21 steps and ended a member at `$range: [0, 30]`. The size is counted as the value is built and a field is refused before it is stored, so what is held is the limit and one element; counted as BSON, a document of many tiny nested documents takes several times its BSON size in memory, so a refused doubling still holds a few copies of a document just under the limit; what expressions have in hand together is counted in memory and held to `aggregate.expression_memory_bytes` ([ADR-314](decisions.md#adr-314--what-one-request-may-nest-name-and-repeat)). The reference shares the values (the same pipeline at 40 steps answers in 15 ms) and refuses only when a document is written out, at 64 MB, so a document between 16 MiB and that is answered there and refused here. `$range` has no count cap of its own now: its bytes are worked out first, so `[0, 200000]` answers, as there, and `[0, 2147483647]` is a `413` before anything is allocated. Its limit is the array's 16 MiB, which is **1,376,024 integers**; the reference's is 100 MB of memory (`ExceededMemoryLimit`, 16 bytes an element in its message), about **6.5 million**, so `[0, 2000000]` answers there and is a `413` here. `$zip` keeps its 1,000,000 cells, a `400` raised before anything is built. The arrays a `$group` (and `$bucket`, `$bucketAuto`) builds with `$push`, `$addToSet`, `$firstN`, `$lastN`, `$maxN`, `$minN`, `$topN` and `$bottomN` are held to the same 16 MiB, counted as the group grows (a buffer that gives rows back is counted for what it keeps) and refused at the row that takes the array over it, and so are the `as` arrays of `$lookup` and `$graphLookup`, counted before each document is copied in; the reference refuses only the document that carries the result, past 16 MB, at the end. A group's document is the sum of its accumulators' arrays, each held to the limit, so it can pass 16 MiB by the number of accumulators.
- **A value a query builds is held to 256 levels** of documents and arrays within each other, itself included, whether an expression, a stage or an update pipeline builds it, and refused with a `400` that names the limit. What copies, compares or encodes a value goes down it by recursion, so a deeper one could take the stack of the thread it runs on. A dotted path that is projected, computed, sorted by or written, or that an expression or a stage reads, has at most 256 names, for the same reason; the paths of a filter, an index and a join, and the `sortBy` of `$sortArray`, are not limited ([ADR-314](decisions.md#adr-314--what-one-request-may-nest-name-and-repeat)).
- **`$replaceAll` with an empty `find`** inserts between every code point and at both ends (`"abc"`, `""`, `"-"` gives `"-a-b-c-"`). The reference inserts between the *bytes* of a multi-byte character and builds invalid UTF-8, which its own client refuses to read (`Invalid UTF-8 string in BSON document`); on ASCII text the two agree.
- **Missing versus null.** The expression layer reads a missing field as null (the array operators' entry), and so does a `$expr` in a filter: `{$expr: {$eq: ["$a", null]}}` matches a document without `a` here and only one with `a: null` there, and `{$expr: {$ne: ["$a", null]}}` leaves the document without `a` out here and includes it there (`q7s3b.out` b0256 line 7400, b0274 line 7922; for `$$REMOVE` as the operand, b0257 line 7429, see the `$$REMOVE` entry). `$type`, `$setField`'s `value`, `$getField` and the `$cond`/`$switch`/`$let` that choose among them keep the difference, as the reference does; every other operator, `$ifNull` included, sees null. As the value of a field in `$addFields`/`$set`, `$project` or an object expression a missing path leaves the field out, as there (see the small stages' entry).
- **`$mergeObjects` with a single array operand** (`{"$mergeObjects": "$arr"}`) is a `400`, because an array is not a document, as the reference refuses it (`40400`).
- **`$trim`'s default set** is the reference's list (see aggregation.md): it does not strip U+0085, U+2028, U+202F or U+3000, and nor does this.

**Why.** These refuse or choose narrowly where the reference's behaviour cannot be honoured, or is not worth honouring (invalid UTF-8). The integer results of `$indexOfCP`, `$indexOfBytes`, `$strLenBytes` and `idx` of `$regexFind` are `Int32`, as the reference's are ([ADR-268](decisions.md#adr-268--integer-results-keep-the-references-width)); they were `Int64` until 0.59.0. Every case the review ran against a reference server is in `q8-probes/`, and the delta review re-runs it.

**What it costs.** A pipeline ported from the reference server that relies on a backreference, a possessive quantifier or a date coerced to a string by `$strcasecmp` will be refused or differ.

---

<a id="date-operators-and-time-zones-adr-261"></a>

## 🟡 Date operators and time zones (ADR-261)

Where these differ from the reference (MongoDB 6.0), they differ on purpose:

- **`$dateFromString` reads fewer shapes without a `format`.** The reference
  hands the string to a general date parser that also reads `Jan 1 2018`,
  `2018/02/08`, week dates and the like. Here it is `YYYY-MM-DD` with an optional
  `T` or space and `HH:MM[:SS[.fff]]` and an optional `Z`, `UTC`, `GMT` or
  offset. Anything else is the conversion error (which `onError` takes). Give a
  `format` for another layout. Fractions of a second are cut to milliseconds.
- **`$dateFromString` with a `format` reads fixed-width fields** (`%Y` four
  digits, `%d` two, `%L` three, ...). The reference also reads a shorter field:
  `24-01-01` with `%Y-%m-%d` is the year 24 there, `5/03/2024` with `%d/%m/%Y` is
  the 5th, and `.5` with `%L` is 500 ms. Here each is a conversion error (which
  `onError` takes).
- **Dates outside the tz database's years** use the zone's earliest or latest
  offset. The reference applies a zone's daylight-saving rule through the year
  2400 and answers garbage past it (an offset of -08 for New York in the year
  12000); here the rule of the last year the database represents, 9999, applies
  from then on. A date before the database's first year uses the zone's earliest
  (local mean time) offset.
- **The reference 6.0.5's own tz data is older than 2022f.** For a date after
  the rule changes of 2022 to 2024 the two disagree: Mexico City in July 2024
  (-05 there, -06 here), Nuuk, Almaty, Cairo and Asuncion. Nothing is done about
  it here: the built-in database is current (2026f) on purpose.
- **`$dateTrunc` bounds `binSize` by what the unit can count.** A year, quarter,
  month, week or day bin larger than the number of that unit (counted with its
  shortest length) that 64 bits of milliseconds hold (292,471,208 years,
  106,751,991,167 days) is `dateTrunc unsupported binSize value`, and a bin or a
  result no 64-bit date can hold is `dateTrunc overflowed`. The reference
  refuses the same bins in the same class at every probed size (year 1e8
  answers, 3e8 does not; day 1e11 answers, 2e11 does not; the largest long for
  every unit), but it words some refusals as `dateAdd overflowed` or `invalid
  dateAdd 'amount' parameter value` and the exact threshold is not probed, so a
  bin just beside the bound may differ.
- **Results past the 64-bit date range are refused here, and are garbage in the
  reference.** `$dateDiff` in milliseconds between the smallest and largest date
  (the reference answers 0), `$dateTrunc` of a date near the 64-bit limits (it
  answers the date 0) and a `$dateFromParts` sum of that size are
  `Overflow occurred` / `dateTrunc overflowed` here. A `$dateFromParts`
  `millisecond` whose finer-unit count overflows is refused (`9e18` is
  `DurationOverflow` in the reference; `1e9` and a `second` of `9e15` answer); the
  exact threshold here, 9.2e15, is derived from that one probe.
- **`$dateTrunc` of an hour, minute, second or millisecond bin** is cut from the
  instant the zone's clock read 2000-01-01 00:00 (with the offset it had then),
  as the reference does, so in New York in July a 2-hour bin starts on an odd
  UTC hour. `$dateDiff` counts the clock's own boundaries at each instant, also
  as the reference does.
- **Offsets above 23:59 are accepted** (`+24:00`, `+05:60`, `+99`) because the
  reference accepts them, and `%z`/`%Z` print them as it does (`+9900 5940`,
  `+2400 1440`, `-9900 -5940`).
- **The order of null and bad arguments** follows the reference for `$year` and
  the other one-date operators, `$dateAdd`, `$dateSubtract`, `$dateDiff`,
  `$dateTrunc`, `$dateFromParts`, `$dateToParts` (a bad zone is read before a
  null date) and `$dateToString` (a null `timezone` beside a null date answers
  `onNull`, beside a date it is `null`); a null `startOfWeek` beside
  `unit: "week"` is `null`.
- **A format given as an expression** (`$dateToString`'s `format`) is accepted
  as the reference accepts it; a constant one is checked when the pipeline is
  parsed.
- **Error messages** carry the reference's wording where it is known, without
  its numeric codes, and every date error is a `400`.
- **The tz database is the one built in** (2026f), not the host's. A zone whose
  rules changed after the build keeps the old rules until the dependency is
  bumped.

---

## 🟡 The `$stdDev*`, `$top*`, `$bottom*`, `$firstN`, `$lastN`, `$maxN`, `$minN` and `$count` accumulators: decimal as double and the array forms

**Raised 2026-10-31, with ADR-262; revised after the review of PR #276.** Where these differ from, or rest on a reading of, the reference:

- **`$stdDevPop`/`$stdDevSamp` convert a `Decimal128` to the nearest double** before accumulating, so a decimal with more than 15 significant digits can differ from the reference in the last printed digit of the double result.
- **`n` is one value for the group.** An `n` that needs no document is read to a constant when the pipeline is parsed, and checked for a group when its first document arrives, so a bad constant `n` over no input answers `[]` and no error, as the reference does. An `n` that reads a document field reads it as missing and is refused for the group, as the reference refuses it. The messages differ.
- **`$count` answers an int** (a long past 2^31-1), as `{$sum: 1}` does in the reference and in this server since ADR-268.
- **The array forms of `$firstN`, `$lastN`, `$maxN`, `$minN`, `$stdDevPop` and `$stdDevSamp`** (as `$project` or `$addFields` expressions) answer as the reference does in every probed case (65 for the four `N` forms, 32 operand shapes for `$stdDev*`): an `input` that is not an array, `null` and missing included, is refused, `n` is read first, and `$stdDev*` reads a single operand that is an array as its elements and any other list as the operands. The error texts differ.
- **Every accumulator that is unary in the reference refuses an array literal of any length** (`The $push accumulator is a unary operator`, the reference's 40237): `$sum`, `$avg`, `$min`, `$max`, `$first`, `$last`, `$push`, `$addToSet`, `$stdDevPop`, `$stdDevSamp` and `$mergeObjects`, for `[1, 2]`, `[1]` and `[]` alike, as probed (ADR-267). Before, `$sum` and `$avg` answered `0` and `null` for a list, `$min: [1, 2]` answered `[1, 2]` and `$push: ["$a"]` pushed a list. A breaking change for a pipeline that passed a list; a list is pushed with `$literal`.
- **An empty `sortBy`** in `$bottom`/`$bottomN` keeps the first arrivals, as `$top` does, and an empty array inside a sort key (`[[]]`) is an ordinary array below `[[1]]`: both are probed and match.

---

## 🟡 The trigonometric operators, two-argument `$log`, `$sum`/`$avg`/`$min`/`$max` as expressions, the sizes and `$rand`: Decimal128 last digits, a double sum, and a few readings

**Raised 2026-11-02.** Each of these was probed against the reference (version 6.0.5; the scripts and the recorded answers are in `q8-probes/q8d*.js` and `reference-6.0.5/q8d*.out`) for the null, missing, int, long, double, `NaN`, infinite, decimal, string, array and out-of-domain operand, and the error messages are the reference's words. Where they differ, or rest on a reading:

- **A `Decimal128` trigonometric or hyperbolic result is the nearest 34-digit value; the reference's decimal library is within a unit of its last place and is not always the nearest.** Of 1,478 recorded calls (`kimmy-core/tests/data/trig_reference.tsv`) 1,253 are identical to the last digit and every other is within three units of it. The build is held to the nearest value by `decimal_trig_oracle` (351 true values generated off-line at 250 digits, each cross-checked by a second computation that differs in algorithm from the first: π against the Chudnovsky series to the full width used (6,500 digits), `sin`, `cos` and `tan` through a reduction modulo 2π and triple-angle steps, `atan` by Newton's iteration on `tan`, `cosh` by its own series, `atan2` by the sine and cosine of the angle, and the other inverse and hyperbolic functions by sending the answer back through the forward function or by the series, which share the correctly rounded `exp` and `ln` of Python's `decimal` with the first) and, for the hyperbolic functions, by `decimal_func_oracle` (decNumber at 120 digits); the count of identical answers is pinned exactly. Known cases: the reference rounds `$cos` of `1E+100` and `$tan` of `1E+6000` and `1E+100` one unit from the nearest value (…560, …601 and …949 where the nearest end …559, …600 and …950), rounds `$sin` and `$tan` of `1E-20` down to `9.999999999999999999999999999999999E-21` where the nearest value is `1.000000000000000000000000000000000E-20`; `$sin` of `1` ends `…2991` there and `…2990` here (the true value is `0.84147098480789650665250232163029899962…`, so the nearest ends `…2990`); `$asinh` of `1E-6000` is `0` there; and the cohort of a result that rounds to exactly one (`1` or `1.000000000000000000000000000000000`) and of an `$atanh` of a tiny operand follow a rule fitted to the recorded calls. The exact points (`0`, `-0`, `0E+3`, `NaN`, the infinities) answer the reference's cohort; the cohorts of the other zero-input answers are those of the reference (`$sin` of `0E+3` is `0E+3`, `$tan` `0E-37`, `$asinh` `0E-6176`).
- **A double result uses the platform's math library**, as `$sqrt`, `$exp` and `$ln` do (see the entry for math on doubles above): the last digit can differ between architectures. All 403 recorded double answers (the trigonometric operators, `$atan2` and `$log`) are bit for bit the reference's on the machine they were checked on.
- **A double beside a decimal in `$log` and `$atan2` is read to 15 significant digits** (`0.1` is `0.1`), which is how the reference converts it there; `$sum` converts it by its exact binary value. A decimal `$log` is the logarithm, which the reference's is not: see the next entry.
- **`$sum`, `$avg`, `$min` and `$max` as expressions are the `$group` accumulators' code, with their differences.** A double sum adds the values one at a time where the reference keeps a double-double, so `{$sum: [Long(9007199254740993), 1.0]}` is `9007199254740992.0` here and `9007199254740994.0` there (and `$avg` of the same pair the same one unit apart); a decimal sum is exact and rounded once (ADR-252) where the reference rounds each partial sum to 34 digits, so `{$sum: [Decimal128("1E+6000"), 1, Decimal128("-1E+6000")]}` is `1` here and `0` there, `$avg` of that is `0.333…` here and `0` there, and `$avg` of two `9.999999999999999999999999999999999E+6144` is that number here and `Infinity` there. Five calls of the 392 recorded, each pinned in `fold_tests.rs`. A lone `-0.0` summed is `0.0` as there (it was `-0.0` before, in a group as well).
- **`$bsonSize` is the length of the document as this server encodes it**, the same bytes the stored document has (old-style binary, subtype 2, counts the 4-byte length it carries, as `$binarySize` of it does and the reference's does: a six-byte payload is 10), so a document read from another system's store is measured as this server re-encodes it. The refusal of `$tsSecond` and `$tsIncrement` has no leading space (`Argument to $tsSecond must be a timestamp, but is int`).
- **`$rand` and `$sampleRate` draw from a generator the operating system seeds, one for each thread, and cannot be replayed.** `$sampleRate` is refused in an `arrayFilters` entry (`Cannot use an expression without a top-level field name in arrayFilters`), under a field and inside an `$elemMatch`, as the reference refuses them; the reference also refuses it in a partial index and `$rand` in a collection validator (the validator here is `$jsonSchema` only, and a partial filter takes none of them). The share a rate keeps is statistical, so a count over a small collection varies from run to run, as there.
- **The domain of a decimal `$log` is decided on the decimals** (`{$log: [Decimal128("1E-400"), 10]}` is `-400`, and a base of `1.000000000000000000000000000000001` is a base), where the number and the base were first refused on the doubles they convert to. The reference's decision on these inputs is **not recorded**: the probe is `q8-probes/q8d-m2.js`, written for the next round of probes and not yet run, and if the reference decides on the double conversion this is a difference this entry stands for. The double is used for the wording of a refusal, which is the reference's.
- **A `$lookup` sub-pipeline's leading `$sampleRate`, or `$expr` holding `$rand`, is drawn for each outer document.** Two outer documents get two independent samples of the foreign documents, not one sample shared; the part of the leading `$match` that draws nothing is still applied once. This is the reading of the reference's per-document execution of the sub-pipeline and is **not recorded** against it: the probe is `q8-probes/q8d-m3.js`, written for the next round of probes and not yet run, and this entry stands until it has been.
- **Wording.** An error from these operators carries the reference's text without its location prefix and error code; the arity of an operator is checked when the expression is parsed and says `takes exactly 1 argument(s), found 2` where the reference says `takes exactly 1 arguments. 2 were passed in`. A `Decimal128` named in a `$log` refusal is printed as a double (`-inf`), as the reference prints it, and a decimal written with a small negative exponent is named with the exponent's sign wrong (`-2E-5` as `-200000`), which is not copied.

---

## 🟡 A decimal `$log` is the logarithm, where the reference divides `ln(x)` by the base

**Raised 2026-11-02, ruled the same day.** The reference computes `{$log: [number, base]}` for a `Decimal128` operand (or a double beside one) as `ln(number)` divided by the **base itself** for every base other than 2 and 10, where its double form, and its base-2 and base-10 cases, answer `ln(number) / ln(base)`. This is a defect of the reference's, probed for eleven decimal bases and for a decimal beside a double (`q8-probes/q8d-log.js`), and it makes a decimal answer disagree with the double answer of the same call. Here a decimal `$log` is `ln(number) / ln(base)`, both logarithms kept in one fixed point and the quotient rounded once to 34 digits, checked against decNumber at 120 digits for 4,200 pairs (`kimmy-core/tests/decimal_func_oracle.rs`). Base 2 and base 10 are as the reference answers them.

- **Worked example.** `{$log: [Decimal128("2"), Decimal128("3")]}` is `0.6309297535714574370995271143427609` here, agreeing with `{$log: [2.0, 3.0]}` (`0.6309297535714574`), where the reference answers `0.2310490601866484364724107071527255` (`ln 2 / 3`). `{$log: [Decimal128("8"), Decimal128("0.5")]}` is `-3` here and `4.15888308335967185650339272874906` there.
- **Edges.** A number of 1 is `0` (the reference's cohort is `0E+1` or `0E+2`, the zero of its division). An infinite number is an infinity of the sign of `ln(base)` (`-Infinity` for a base below one, where the reference answers `Infinity`); an infinite base is a zero of the smallest exponent, as there.
- The recorded answers of the reference stay in the fourth column of `kimmy-query/tests/data/q8d_reference.tsv` beside the logarithm the test holds (130 rows).

---

## 🟡 A `$group` `$min` and `$max` keep the last of equal values, where the reference keeps the first when its group is not pushed down

**Raised 2026-11-02, from the phase B probe on the reference.** Of values that compare equal (`1` and `1.0`, `0.0` and `-0.0`, `1.0` and `1.00`, an int and a long, a double `NaN` and a decimal one) the reference's `$min` and `$max` expressions keep the **first** in every form: a list of operands, an array and one value (all 13 tie pairs of `q8d-ties.out`). Its `$group` accumulator keeps the **last to arrive** when the group runs straight over a collection or after a `$sort`, and the **first to arrive** when the group is not pushed down: after `$addFields`, with `$_internalInhibitOptimization`, or over `$documents`. That is the reference's two execution engines. The group was measured by `q8-probes/q8d-ties2.js` (output `q8d-ties2.out`) on the pairs int then double, double then int, `-0.0` then `0.0` and `0.0` then `-0.0`, over a plain collection, after `$sort` ascending and descending (the last to arrive is then the first by `_id`), after `$addFields`, with `$_internalInhibitOptimization` and over `$documents`, with a wider set of pairs over a plain collection in `q8d-agg.out` and over `$documents` in `q8d-ties.out`; all under `reference-6.0.5/phaseB-q8d/20261102T1809Z/`. Here the `$group`, `$bucket` and `$bucketAuto` accumulators keep the **last** always, because that is the common shape, and the expression forms keep the first.

- **What differs:** a group that the reference does not push down (a pipeline with `$addFields` before the `$group`, say) answers the first of equal values and this build the last. The values are numerically equal; only their type (int against double against long, or the scale of a decimal) or the sign of a zero differs: `{v: 1}` then `{v: 1.0}` under `{$min: "$v"}` is the int `1` there after an `$addFields` and the double `1.0` here (the double `1.0` in both when the group runs straight over the collection).
- **Why it stays:** matching the straight shape matches the reference where a collection is grouped directly, and following the other would need an engine switch with no counterpart here.

---

## 🟡 The field-level merge state keeps counter totals exact to 2^119, and refuses a total past it

**Raised 2026-11-01, with the field-level merge state (Q7 phase 0). Nothing in 0.59.0 stores, replicates or serves it, so no answer of 0.59.0 depends on this bound; it is recorded now, as this register asks, so that the release that wires the state does not have to remember it.** The merge state is a pure module that nothing stores, replicates or serves yet. It keeps one total per writer for every `$inc` counter, in an `i128`. What a client sees of a counter is bounded by the 64-bit integer range: a read saturates, and a local `$inc` that would leave that range is refused. Underneath, a writer's total is bounded at 2^119, so that the sum over 64 writers stays exact in an `i128` (each read-side term is below 2^120, and 64 of them sum below 2^126).

- **A total past 2^119 is refused where it enters:** a local `$inc` that would take the writer's own slot past it, a replicated loss record carrying a total past it, and a decode of any stored or received state holding one. A member therefore never stores a state it cannot decode.
- **It is not reachable in practice.** Reaching 2^119 takes more than 2^56 increments of the largest size a client can send, and a client never sees a refusal at this bound, only at the 64-bit one. It is recorded here so that it is not read as a limit the design forgot.
- **The read side saturates as a backstop** if a hand-built state ever holds more.

**To close:** none planned. The bound is the price of exact arithmetic across 64 writers; raising it means a wider integer on every slot.

---

## 🟡 A `$setOnInsert` cell that an insert suppressed is reported as lost, and is never a side of a conflict

**Raised 2026-11-19, with the loss records of the field-level merge (Q7 Step 4).** When an upsert and an explicit insert of one `_id` race, the insert's document is the base and the upsert's `$setOnInsert` cells are dropped. The dropped cell is reported (at least once) as an `insertLost` at its path. It is not also a `clash` or a `typeClash`: a conflict is between values the document could have shown, and the insert's own value, which it shows, is never named as the loser of one against a cell that is not in it. Two upserts that meet before the insert reaches a member can still have reported a `clash` between their cells, which stands (records are a union).

**To close:** none planned.

---

## 🟡 A loss record can name a write that is alive, and `retiredWriter` is reserved

**Raised 2026-11-19, with the loss records of the field-level merge (Q7 Step 4).**

- **A record can name a write that is alive.** A converged field state can hold a live register and an `insertLost` record that names it (a join made before the collection's floor was known, then the filter). The record is kept: dropping it would make the record set shrink other than from the oldest end, which the horizon and the cap on a document's records rely on, and hiding it at delivery needs a rule about when the loser's cell is alive that the merge does not have. A `conflictResolved` event can therefore name a write whose value is in the document. A consumer that needs to know reads the document.
- **`retiredWriter` is reserved and never reported in this release.** Its kind tag (3) is kept, since kinds are append-only; nothing emits it.

**To close:** none planned.

---

## 🟡 A document keeps at most K loss records, each value cut, and a loss beyond them may go unreported

**Raised 2026-11-20, with the cap and the cut of the loss records of the field-level merge (Q7 Step 4).**

- **A `field` collection keeps, for each document, the `K` loss records whose loser's stamp is newest.** `K` is `storage.loss_records_per_document` (`4` to `64`, default `4`) when the collection is created, fixed for its life and replicated with its definition, so every member keeps the same `K` greatest. **`K` counts records, not lost writes:** a write that a later write overwrote after seeing it, and a second kind for one write (a `clash`, then an `insertLost` or a `deleteWon` of the same write), each take a slot. A document that lost more than `K` writes reports at most `K` of them: a record refused because `K` greater ones are held, or displaced by a newer one, is not in the state and is never reported, which is what "every losing head is reported, up to `K`" means. `kimmy_loss_records_refused_total{reason}` counts them, as events on a member and not as distinct records.
- **A lost value is cut at `storage.loss_value_cut_bytes`** (`64` to `4096`, default `64`, fixed at creation like `K`): a string at a character boundary, binary data and an array at a whole element, a list of paths to its leading paths; a number, a date, an id and a marker are never cut. A cut value is flagged as cut, so a client can tell it from a whole one. A record that arrives with a value over the collection's cut is refused (`oversize`), never cut again, so two members never hold one key with two values.
- **The settings apply to collections created afterwards.** A collection keeps the `K` and the cut it was created with; changing the setting changes no collection that exists.
- **Records that age out of a state with the retention window are not refusals** and are not counted.
- **A replacing `$out` reports at most `K` lost cells of one document** (`outReplaced`, [Change streams](change-streams.md#outreplaced)), chosen as above: one cell of each lost write before a second of any, newest writes first, `K` being that of the collection the lost write was addressed to. A document's other lost cells are not reported by a member that has met what leaves them out, and a cell reported before a better one came is told and then no longer held. `kimmy_out_loss_records_dropped_total{reason}` counts them on each member. Each of the `K` newest lost writes any member finds for a document is told by at least one event, and an older one may be told by none. A `document` collection reports every lost version it holds.

**To close:** none planned. The bound is what keeps a document's state and a replicated entry small; raise `K` for the collections that need more.

---

## 🟡 The loss records are at least once: the set a member holds depends on the order it met the writes in

**Raised 2026-11-20, with the join-law check of the field-level merge (Q7 Step 4).**

- **The state is exact; the records are a union.** Merging two states of a `field` collection is commutative, associative and idempotent on everything a read shows and on the state a member keeps. A loss record is made when two writes, or a write and the news that its document was deleted, meet at a merge, and which of them meet first depends on the order a member received them in. Two members that received the same writes in different orders hold different records until they have exchanged them, and then hold the same ones: the `K` greatest of the union.
- **What every order guarantees.** A lost write that no later write overwrote after seeing it has a record of some kind, up to `K`; no record names a write that did not lose. A member can hold a record for a write that a later write overwrote after seeing it, and a write can carry a `clash` on one member and an `insertLost` or a `deleteWon` on another.
- **A rewind keeps them as it keeps every other state: from the retained history.** The state a rewind rebuilds holds the records the joins of the retained entries derive and the loss entries at or below the target, and no more. A record whose loss entries retention has collected, and that no retained state entry carries, may be dropped; a lost write that is a required head is never in that position (a retained state that saw both writes carries its record, and a collected write that no retained state covers makes the rewind refuse the document). The rewind reads no clock, so it can keep a record the live member had expired by its wall clock while it was parked.
- **The `conflictResolved` event is per member and at least once.** A member tells a record when it enters its own state, within the retention time of the lost write, so a consumer of one member's stream can miss a record that member never held, and the same `eventId` can come from each member and again from one member after a rewind. It is not withdrawn when a later write overwrites the lost write after seeing it, and a record kept beside a live register is told with the loser itself as the winner at delivery ([Change streams](change-streams.md#conflictresolved)).
- **A consumer that needs the exact set of conflicts reads the documents.**

**To close:** none planned.

---

## 🟡 The `outReplaced` event is per member and at least once: a consumer of one member's stream can miss a write another member observed

**What you will see.** A write that a replacing `$out` made late is told by each member that takes its record into its own state, as an observation of that member's own, and no member is ever sent another's. A consumer of one member's change stream, or a webhook that member delivers, hears the writes that member observed, within the retention time of the lost write. The same `eventId` can come from each member, and again from one member after a webhook changes owner: the member that takes a subscription over sends its own observations whatever place the member before it had reached, and does not send again the document writes that place had delivered. It does not send an observation at or below what the registering member held when it registered the subscription, which is recorded for the purpose, where the place it plans from is at or above that (the registration never raises a place); a subscription registered before that was recorded sends them, within the retention time. The event is not withdrawn when a later write overwrites the lost one. In a `field` collection "at least once" holds up to the `K` bound: each of the `K` newest lost writes any member finds for a document is told by at least one event, and an older lost write may be told by no member.

**Why.** An observation is a fact about one member's state, so a vector that another member issued or scanned says nothing of whether it was told ([Webhooks](webhooks.md#lost-writes-outreplaced), [Change streams](change-streams.md#outreplaced)).

**Workaround.** Deduplicate on `eventId`, which is the same on every member and in every redelivery.

**To close:** none planned.

---

## 🟡 A change stream's event is what the member holds, an ended life's event carries no document, and a find and a stream are not one snapshot

**Raised 2026-12-01, with unit ST (change streams; ADR-277, ADR-279, ADR-280).**

- **A `field` collection's event is what the member holds, not the write.** The reference's `fullDocument:
  "updateLookup"` reads the document as it is when the event is sent, and sends the operation the write was. Here a
  `field` event carries the member's stored document, and where none stands the event is `delete`, whatever the write
  was: a write that a concurrent one merged away cannot be shown as the write. A consumer applies events by `_id`, not
  by operation name ([Change streams](change-streams.md#using-them)).
- **An event of an ended life carries no document**, whatever the collection's merge policy: an entry of a collection
  dropped here, or one at or below its floor, is sent bare, with its own operation name and `documentKey`. The
  reference's `insert` always carries `fullDocument`; an `insert` of an ended life here does not.
- **A find and a stream are not one snapshot.** The reference lets a client bind the two by starting the stream at the
  find's operation time (`startAtOperationTime`). The watch route here takes `resume_after`, `from_start` and
  `full_document` alone, so a stream's guarantee (never an older document after a newer one, ADR-279) covers what the
  STREAM showed, not what a find read: a list from one member followed by a resume on another that is behind it can be
  followed by an older document. A client opens the stream first and reads the collection second, on the same member.

**To close:** none planned. A start at an operation time would need the find to carry the member's vectors.

---

## 🟡 A replacing `$out` whose target changes while it runs

**Raised with the replacing `$out` executor ([ADR-272](decisions.md)).** The reference compares the target's options and indexes at its rename with the ones it copied at the start, and fails the `$out` with code 125 (CommandFailed, "... changed during processing") when they differ, which includes a target that was dropped or renamed away, and a target that did not exist when the `$out` began and was created while it ran; a database dropped while it runs fails it with 215 (DatabaseDropPending); a target dropped and recreated with the same options and indexes passes. Here the member that runs the `$out` makes the same comparison when it binds, against what it holds at that moment, and answers `409 out_target_changed` with nothing replaced. No one member's view is the cluster's, so a drop or an index change made through another member, which the writer had not received when it bound, does not fail the `$out`: both succeed and every member converges on one result by stamp, the one the reference gives when the `$out` starts after the change. The output is served, without the indexes of a collection dropped below it, and with an index change made during the job applied.

- **The stage is made before the pipeline reads.** The comparison's snapshot is the target as it stood when the stage was made, which is before the first read. A definition made on the target while the pipeline reads, on this member, is a change the `$out` meets at its bind. An output the request then refuses (a bad `_id` or index key) has made its stage by then and abandons it, so it leaves a creation and an abandon in the oplog, and no collection or document.
- **A database dropped while the `$out` runs is `409 out_target_changed`**, not the reference's 215: the label is the same as for a dropped target, and the message says the database was dropped.
- **A name this member knows is about to be dropped or recreated is `503 swap_in_progress`**, retryable, and is not counted as a changed target. An identical recreation that this member still holds only as news ahead of its position fails here, where the reference passes it.
- **`200` means the binding has committed on this member.** The answer lists each live member as confirmed, pending (with why) or refused, and a pending member never holds the bind back; it converges through replication. If this member is lost for good before any peer received the binding, the replacement never happens anywhere: the peers keep the old collection and an unbound stage, and the client holds a `200`. That is the durability any acknowledged write has here.
- **A write another member accepted above the binding, before it received the binding, is not applied to the new collection.** It is lost to the swap, as [ADR-272](decisions.md) decides.
- **Vector collections are refused (`400`)**, at the start and again when the binding is made.
- **A stage a `$out` leaves is abandoned by this member**, by the `$out` itself where it can, and otherwise by the scan of this member's own stages as soon as this member may mint again. A stage whose member is lost for good is buried on every other member once its deadline has passed and a later `$out`, drop or creation of the name made after that deadline is seen (at most one hour plus five minutes after the failed `$out`); a drop within that window leaves it until a later replace or drop. It is never listed or served, and, unlike the reference's `tmp.agg_out` collection, it cannot be dropped by name.

**To close:** none planned.

---

## 🟡 A webhook is told of its collection's drop by one `invalidate` and goes on, where the reference's stream ends, and a late change from before the drop is not sent

**Raised 2026-12-05, with webhooks' drop notice.**

- **One `invalidate`, and the subscription goes on.** The reference tells a stream that watches a dropped collection
  with a `drop` event and then an `invalidate`, and closes the cursor. A webhook here is sent one `invalidate`, reason
  `CollectionDropped`, after the dropped collection's own changes, and its subscription stays registered: the changes
  of a new collection of the same name follow the event. A webhook has no cursor to close, and a subscription the drop
  ended would have to be registered again with nothing to say where its receiver stood
  ([Webhooks](webhooks.md#when-the-collection-is-dropped-invalidate)).
- **A late change from before the drop is not sent.** With no leader, a change stamped before the drop can reach the
  delivering node after the receiver was told. It cannot be put ahead of the event any more, and sent after it, it would
  put a removed document back into a copy just read again, so it is not sent, to either kind of receiver
  ([Webhooks](webhooks.md#delivery-is-at-least-once)).

**To close:** none planned.

---

## 🟡 A map marker is not reported beside its own children, and an implicit map is never reported as a loser

**Raised 2026-11-19, with the loss records of the field-level merge (Q7 Step 4).** The merge state keeps a marker for every map (an explicit `a: {…}`, or the implicit one a write to `a.y` makes where `a` is absent).

- **An explicit map that loses to a concurrent write is reported as a `clash` at the map's path, even when the winner is also a map whose children merge.** The map's cell does not survive the merge, so this is the only record of that write's map if a later delete wins. An implicit map (one a write to `a.y` creates) is never reported as a loser; its write is reported through the field it wrote. Which of two racing maps is reported depends on which stamp is older (an older explicit map against a newer implicit one is reported, an older implicit one against a newer explicit one is not).
- **A write that is lost whole is reported through its own child records, and its marker is not reported beside them.** `$set a.y 2` or `$set a {x: 1}` lost to a delete or to a newer insert is recorded at `a.y` (or `a.x`) with its value, and not also at `a`. The record that reports the write can be the removal of a field the write cleared (a `$set a {}` over a visible `{x: 1}` is recorded only as the loss of `a.x`, with no value), or a counter of the write that a later `$unset` did not see (recorded although the field was unset in sequence; a write superseded in sequence may be reported). A marker that is the only thing the write left (`$set a {}` over an absent or empty map) is recorded, since otherwise that write would leave no record.
- **A marker can still be reported beside a child of another write**: a child overwritten in sequence by a newer write of the same life leaves the older marker reported. Such a record is sound (a write superseded in sequence may be reported) and is not suppressed.

**To close:** none planned. The report follows what a person would call a lost write.

---

## 🟡 A collection validator is enforced by the member that accepts the write, so a non-conforming document can be stored and kept

**Raised 2026-10-29, with ADR-257 part 2.** A collection's validator ([validation.md](validation.md)) is replicated metadata and a guard on client writes. A leaderless cluster cannot make a schema change atomic, and a replicated write is never refused, so two gaps are accepted as the price:

- **A member that has not yet received the validator (or its change) accepts a write the validator would refuse.** The window is the time the change takes to reach that member. A collection created with a validator is one replicated entry that carries the validator, so a member that applies the creation holds the collection and the validator together; the one gap left is a member that made the same name itself before the entry reached it, which holds that collection without the validator, and accepts what it forbids, until the creation entry arrives (the validator then applies by its stamp).
- **A document accepted that way replicates to members that hold the validator, and is kept.** Replication, a snapshot page, a repair, a catch-up and a restore are never validated, and a change of the validator does not re-examine what is stored, so a collection can hold documents that fail its validator. `GET …/validator/violations` lists them, by a scan of the member that answers.

Also recorded here, so they are not read as bugs:

- **`validationAction: "warn"`** accepts the write, logs it at `WARN` (at most one line a second per collection) and counts it in `kimmy_validation_warnings_total`, a total for the member with no collection named, because `/metrics` is unauthenticated.
- **`validationLevel: "moderate"`** checks inserts, and updates only of a document that conformed before the write; a document that does not conform may be changed to anything.
- **A `$merge` of a matched document is validated in its final form inside the transaction that writes it**, so a refusal there can come after earlier chunks committed (`partially_applied`); an `$out`, and a `$merge` that replaces and inserts under `strict`, are refused whole before the first chunk.
- **One validator holds at most 32 `pattern`s and 2 MiB of compiled pattern**, the `$jsonSchema` parser's own budget; a schema over it is `400` when set.
- **A refusal is `422 validation_failed`** (retry `no`, never logged); TTL expiry, deletes, index builds and every replicated path bypass the validator.
- **A stored validator that does not parse** (only possible if a build changed the dialect) leaves the collection writable and unvalidated, logged at `ERROR` and counted in `kimmy_validator_unparseable_total`.
- **A definition-digest difference in the validator is a finding, not a repair**: like any definition that is not a missing plain index, the definition repair does not apply it. Ordinary replication and snapshot pages are what converge it.

**Why.** Coordinating the change would give up availability on every write to the collection, and refusing replicated documents would make members diverge permanently: a document one member holds and another refuses is never reconciled. Accepting both is the choice every other replicated constraint here makes (a `local` unique index, [ADR-020](decisions.md)).

**What it costs.** A schema is a strong guard on one member and an eventually-true property of the cluster. A reader must not assume every stored document conforms.

**Closing it** means a coordinated schema change that every member acknowledges before the guard is enforced, and a decision about documents that arrive failing it. Not planned.

---

## 🟡 `$jsonSchema` refuses the keywords it does not implement

**Raised 2026-10-28, with ADR-257.** `$jsonSchema` is built as a filter operator ([query-language.md](query-language.md#jsonschema)), with draft-4 semantics and `bsonType`, as MongoDB reads it. Where it differs:

- **A keyword outside the supported list is a `400` at parse**, naming it and where it stands, wherever it is nested: `$ref`, `$schema`, `default`, `definitions`, `format`, `id`, `contentMediaType`, and any unknown one. The only keywords read and ignored are `title` and `description`; nothing else is skipped silently.
- **`pattern` and `patternProperties` use the `$regex` engine**, not PCRE: no backreferences or lookaround, a size limit per pattern, and a count shared with the filter's other patterns (32).
- **`required`, `enum`, `allOf`, `anyOf`, `oneOf`, a property dependency's array and `bsonType`/`type` arrays must be non-empty**, and `required` and a dependency's array hold distinct names, as the draft-4 meta-schema says. `exclusiveMinimum` and `exclusiveMaximum` are the draft-4 booleans and need `minimum` / `maximum` beside them.
- **A schema nests at most 32 levels.**

**Why.** A validator that ignored a keyword it did not understand would accept documents its author meant to reject, and a `$ref` or `format` that is quietly skipped looks like a schema that works. A refusal can be relaxed later without changing an answer anyone relied on.

**What it costs.** A schema generated by a tool that emits `$schema`, `default` or `format` has to have them removed first.

**Closing it** means implementing a keyword, one at a time; a `$ref` needs a decision about where references resolve. Not planned.

---

## 🟡 Pipeline updates: an upsert may not give the inserted document an `_id`

**Raised 2026-10-31, with ADR-265; revised 2026-11-01 after the reference's answers.** An `update` that is an array of stages is built ([query-language.md](query-language.md#pipeline-updates)). Where it differs from the reference:

- **`_id` is judged on the final result, as in the reference** (settled by its answers): a pipeline that removes it (`$unset: "_id"`, `$project` without it, `$set: {_id: "$$REMOVE"}`) is accepted and the stored `_id` is put back, first; a result with another document's `_id` is `400`; between stages `_id` is whatever the stages made it (after `$replaceWith: {a: "$a"}` a later stage reads no `_id`). An `_id` changed to the same id of another type (`Int32` to `Int64`, an integral `Decimal128`) is stored as written; a **double** `_id` is refused, since this build has no double document id (the reference stores it).
- **An upsert's pipeline cannot give the inserted document an `_id` the filter did not name**, `400`, as `$set: {_id: ...}` is refused for operators; the reference inserts it with that `_id`.
- **A positional projection with `returnDocument: "after"` on `find_and_modify` is `400` with a pipeline update**; the reference refuses it too (`cannot use a positional projection and return the new document`), in its own words. `arrayFilters` with an array update is `400`, as there; an empty list is accepted, as there.
- **A path that is missing leaves the field out**, as in the reference: `{$set: {p: "$nope"}}` adds nothing when `p` is absent and **removes** an existing `p`; `{"o.p": "$nope"}` leaves `o: {}`; the same for computed fields of `$project` and `$replaceWith`, and for a key of an embedded object expression. Inside an array it is `null`, as there. (Before this release it stored `null`.)
- **The result is stored whole.** A pipeline that leaves the document byte-equal (including key order and number types) is a no-op; one that changes a number's type (`1` to `1.0`) is a change, as for operators.
- **An `_id` refusal is raised when the update runs** (the result is known only then), with the other write-time refusals, not when the body is parsed.
- **A pipeline that removes `_id` and changes nothing else reports `modified: 0` and writes nothing.** The stored `_id` is put back first, so the result equals the stored document and is a no-op; the reference reports `modified: 1` for the same update. An upsert refused by its seed is worded as the same refusal on a matched document is (`invalid query: invalid update: _id is immutable and cannot be updated`).

**To close:** none planned.

---

## 🟡 The small stages: `$sortByCount`, `$sample`, `$redact`, `$unset` and `$unionWith`

**Raised 2026-10-31, with ADR-263; revised 2026-11-01 after the reference's answers.** `$sortByCount`, `$replaceWith`, `$unset`, `$sample`, `$redact` and `$unionWith` are built ([aggregation.md](aggregation.md#sortbycount)). Where they differ from, or rest on a reading of, the reference:

- **`$unionWith` of the `$merge`/`$out` target (self-read refusal) is refused here at parse; the reference runs it to completion** (`$merge` merges the union into the target, `$out` replaces it; the `Cursor is exhausted` an earlier probe showed was the shell's message after the server had finished). A pipeline that reads what it writes has no answer here (each stage reads storage when it runs), so the `$lookup` and `$graphLookup` self-read rule is applied: `400` before anything is read or written, at any depth of sub-pipeline. This is a pure deviation, not a difference in when the same failure happens.
- **`$unionWith` is held to the pipeline's document limit on what it reads** (100,000, `400` at the first document over, as `$lookup`'s foreign read is; a leading `$match` of the sub-pipeline is applied as it is read), and **the documents it appends are held to 16 MiB** (`413`), a cap the reference does not have; what is scanned is never charged in bytes. The sub-pipeline refuses `$out`, `$merge` and `$vectorSearch`, as the reference does (it accepts a `$facet`, and so does this). The pipeline-only form (`coll` left out) is accepted when its pipeline begins with `$documents`, as there.
- **`$sample` samples what the pipeline already holds.** The input of every pipeline is held to the document limit (100,000 documents; a leading `$match` is applied first), so a collection over that cannot be sampled (`400`, `the source collection admits more than 100000 documents`); the reference serves it with a random cursor. This is the general pipeline limit and applies to every pipeline's input, `$sample` included. A `size` over the input is the whole input, in a random order (the reference's answer too). `size` is truncated toward zero for a double, rounded half to even for a decimal, `0` and `NaN` answer nothing, and a negative is `400`, as there. The order of the sample is random, as there; it has no byte cap of its own.
- **`$sortByCount` orders ties by first appearance** of the value; the reference's order of equal counts is unspecified (two of its runs differ), and so is this build's. Its `count` is an int, as the reference's, and as `$group`'s `{$sum: 1}` is since ADR-268.
- **Refusal wording differs** from the reference's in the stages' errors (`$replaceWith` of a non-document says `$replaceRoot needs a document`, the reference `'replacement document' must evaluate to an object ...`; `$unset`'s path collisions and bad paths are named in this build's words). The set of refusals is the reference's, including `$$DESCEND`, `$$PRUNE` and `$$KEEP` outside `$redact` (`Use of undefined variable: PRUNE`, which this build's message begins with) and `$$CLUSTER_TIME`, `$$USER_ROLES` and `$$SEARCH_META` on a single server. Inside `$redact` the three are the strings `"descend"`, `"prune"` and `"keep"`, so a string of that spelling has the effect of the variable, as there.
- **`$unset` refuses the same path twice and a path inside another** (`["a", "a.b"]`), and a path part that starts with `$` or is empty, `400`, as the reference does (`Path collision at a`).
- **`$cond` also takes its named form** `{if, then, else}` (all three required), which a `$redact` expression is usually written in; it was not accepted before.
- **`$set: {p: "$nope"}` removes an existing `p` and adds nothing** in `$addFields`/`$set`, as the reference does; before this release it stored `null`. A missing path as the value of a `$project` computed field or of a key of an object expression is left out too; inside an array it is `null`.

**To close:** none planned.

---

## 🟡 `$documents` is not taken in a `$facet` or a `$lookup` sub-pipeline, so a `$lookup` without `from` is refused

**Raised 2026-12-14, with `$documents`.** `$documents` is built ([aggregation.md](aggregation.md#documents)): first in a pipeline on the database route (`POST /v1/db/{db}/aggregate`) and first in the sub-pipeline of a `$unionWith` with no `coll`. The reference also takes it first in the sub-pipeline of a `$lookup` with no `from`; here a `$lookup` without `from` is `400`. Here `$documents` is also refused anywhere inside a `$facet` or a `$lookup` sub-pipeline, at any depth, and so is a `$unionWith` without `coll` there, which reads its own `$documents`: `{$facet: {f: [{$unionWith: {pipeline: [{$documents: [..]}]}}]}}` and a `$lookup` whose sub-pipeline holds such a `$unionWith` are `400`. The documents of a `$lookup` that would be its own source can be passed in its `let` and read with an expression, or the pipeline can be turned round: a `$documents` pipeline on the database with a `$lookup` of the collection. The documents `$documents` gives count against the pipeline's document limit (100,000) and its memory limit, as a collection's read does; the reference has no such count on them.

**To close:** none planned; a `$lookup` that reads no collection would need its own source in the join.

---

## 🟡 A collection another stage reads that is not there: empty on a single node, a `404` with a retry hint on a node with peers

**Raised 2026-11-01, with ADR-263.** `$lookup`, `$graphLookup` and `$unionWith` follow one rule for a `from`/`coll` that does not exist. The reference reads it as empty. **On a node with no peers this build does too.** On a node **with peers** it cannot tell "does not exist" from "has not arrived from another member yet" (a collection created through one member reaches the others a sync round later), so it answers the `404` with the `elsewhere` retry hint any read of a missing collection gets there, and the same request can succeed a moment later. `read` on the collection is checked first in every case, so a caller who may not read it gets the uniform `403` and learns nothing about whether it exists.

**To close:** none planned; it ends when collection definitions reach every member before a write is acknowledged.

---

## 🟡 A document `_id` is refused at insert

**Recorded 2026-11-01.** Only an ObjectId, string, integer, `Decimal128` and binary value can be a document `_id`; an embedded document, an array, a double, a boolean, a date or `null` is refused at insert (`400 invalid document id`), where the reference stores any type but an array. A pipeline update that sets `_id` to a double is refused for the same reason (see the pipeline-update entry). An existing design decision on the key type; not changed by the query-language work.

**Recorded 2026-11-14 (`q7s2o`), the routes the reference accepts and this refuses.** An upsert whose replacement names `_id: 5.0` (`q7s2o.out` o0592 line 3473, 6 cases; with a filter `_id` that equals it, o0599 line 3514, 4 cases) is stored under `5` there and is `400 invalid _id type` here; an upsert whose filter pins `_id` to `5.0` or to a document (`{_id: {k: 1}}`, `{"_id.k": 1}`) inserts there (o0723 line 4240, o0767 line 4487, 4 cases) and is `400` here. A pipeline update that makes `_id` a double (`$toDouble`, a double literal, a `$replaceWith` naming one) stores it there (`q7s2s.jsonl` cases 3-4, 13-14, 47-48) and is refused here; the same number in a long or a decimal is accepted on both.

**The cases the refdiff counts as eleven (`q7s2o`, the update operators, an upsert that inserts, refused here as `invalid _id type`).** A `Double` `_id`: o0722 (`$rename y -> _id`, filter `{_id: 5.0}`) and o0723 (`$set z`, the same filter); the reference stores `_id: 5.0`, and `{_id: 5.0, z: 1}` for o0723. A document `_id`, six cases: o0765 (`$max _id 9`), o0766 (`$rename y -> _id`) and o0767 (`$set z 1`) over the filter `{_id: {k: 1}}`, and o0776, o0777, o0778 (the same three operators) over the filter `{"_id.k": 1}`; the reference stores `_id: {k: 1}` in all six, with `z: 1` for o0767 and o0778. **A `null` `_id`, three cases:** o0786 (`$min _id 1`), o0788 (`$rename y -> _id`) and o0789 (`$set z 1`), over the filter `{_id: null}`; the reference stores `_id: null` for the first two and `{_id: null, z: 1}` for o0789, where this is `400 invalid _id type "Null"`.
**`$set "_id.x"` on an upsert that inserts** (the refdiff's three cases, `q7s2o`: o0746 over the filter `{}`, o0757 over `{a: 5}`, o0801 over `{_id: /x/}`). The reference inserts `{_id: {x: 1}}` (`{_id: {x: 1}, a: 5}` for o0757): the path creates an `_id` that is a document. Here the update is refused as a change of the immutable `_id` (`400`). That route is the same refusal as the document `_id` above, and is closed with it.

**To close:** none planned.

---

## 🟡 `$graphLookup` requires `maxDepth`, caps it at 1000, holds its collection against the document limit and orders its result

**Raised 2026-10-26, with ADR-254.** `$graphLookup` is built
([aggregation.md](aggregation.md#graphlookup)). Where it differs from other systems':

- **`maxDepth` is required** and at most 1000 (`400` without or over). Elsewhere it is
  optional and a walk runs to exhaustion.
- **The foreign collection is held whole against the pipeline's document limit**
  (100,000), `400` over, and so is what the walks reach in all. Elsewhere a walk is
  bounded by a memory budget in bytes, spilling or failing; here nothing is cut off and
  a larger hierarchy takes `restrictSearchWithMatch`, an earlier `$match` or a lower
  `maxDepth`.
- **The result is ordered** (step by step, each step in scan order); elsewhere it is
  unspecified.
- **A `null` or missing `startWith` starts nothing**, as a missing `localField` joins
  nothing in `$lookup`; a `null` in a `startWith` array and a `null` link are not
  followed either.
- `connectFromField`, `connectToField`, `as` and `depthField` must be names without a `$`
  part, `as` and `depthField` are one field each (a dotted one is `400`), and `depthField`
  is a long.

**To close:** none planned.

---

## 🟡 `$bucketAuto` refuses `granularity`, cuts by its own rule, and `$bucket` leaves empty ranges out

**Raised 2026-10-26, with ADR-254.** `$bucket` and `$bucketAuto` are built
([aggregation.md](aggregation.md#bucket-and-bucketauto)). Where they differ from other
systems' versions:

- **`granularity` is a `400`** in `$bucketAuto`. The preferred-number series (E6 to E192,
  powers of two, 1-2-5) that round its boundaries are not built, and the option is refused
  rather than ignored.
- **`$bucketAuto` cuts by a documented rule**: `ceil(r / b)` documents of what is left,
  extended to the end of a run of equal values. Other systems divide by their own rule, so
  a port can see different `min`/`max` and counts where values repeat or the count does
  not divide evenly. Every value is in exactly one bucket and a value is never split, in
  both.
- **`$bucket` answers only the ranges that received a document.** A port that expects a
  row of `count: 0` for an empty range fills the gap from its boundaries.
- **A `$bucket` `default` must be outside the ranges** (below the first boundary or at or
  above the last), and boundaries must be constants of one kind, strictly ascending (a
  `NaN`, a `null` and a `$`-string are refused).

**To close:** the series would close the first point; the cut is a choice. Not planned.

---

## 🟡 `$facet` refuses a nested `$facet` and a `$vectorSearch`, takes at most 64 facets, and counts its outputs against the document limit

**Raised 2026-10-26, with ADR-254.** `$facet` is built: several sub-pipelines over one
input, answered as one document ([aggregation.md](aggregation.md#facet)). Where it differs
from other systems' version of the stage:

- **A `$facet` inside a facet, and a `$vectorSearch` inside one, are `400`s** naming the
  stage and the facet. Other systems refuse the same family (a facet cannot hold a stage
  that writes, reads storage statistics or is a source), and refuse `$facet` in a facet
  as well; the list here is the two stages this server has that fit the description.
- **At most 64 facets** (`400` over it): each is a pipeline over the whole input, run in
  turn, and the number is the bound on the work one stage can ask for.
- **The facets' outputs together count against the pipeline's document limit** (100,000),
  and the answer may not exceed 16 MiB (`413`), both refused rather than truncated. A
  system with a larger memory budget answers a pipeline that holds more than that in
  facets; here it is two requests, or `$limit` and `$project` inside the facets.
- **An empty facet (`[]`) answers the input as it is.**

**To close:** none planned.

---

## 🟡 `$merge` matches on `_id` only and has no `fail` modes, pipeline form or `let`; `$merge`, and an `$out` into a collection that holds no document, write in chunks and are not atomic

**Raised 2026-10-28, with ADR-255.** `$merge` and `$out` are built
([aggregation.md](aggregation.md#merge)). Where they differ from other systems':

- **`$merge` `on` can only be `_id`** (or absent), `400` for another field or an array
  of fields. Elsewhere a unique index on the `on` fields lets the system find the match
  and refuse a duplicate. Here no uniqueness is enforced across members, so a match on
  another key is a read then a write that two members can do at the same moment, each
  finding no match and each inserting; the duplicate the key was meant to prevent is the
  result. `_id` is the key one document per is kept for.
- **`whenMatched: "fail"` and `whenNotMatched: "fail"`, a pipeline-form `whenMatched`
  and `let` are `400`s** naming what is refused. The two `fail` modes are checks that
  cannot hold across members, which can each accept the write the other would have
  failed on; the pipeline form and `let` are not built.
- **`$merge`, and an `$out` into a collection that holds no document, write in chunks of `storage.multi_chunk_docs` and are not atomic.** A failure
  leaves the earlier chunks written and replicating, and is `partially_applied` with
  the counts that landed. Elsewhere a failed `$out` leaves the target as it was. An `$out` into a collection that holds documents replaces it and is atomic on each member, and its target is compared when it binds, as the entry on a replacing `$out` says.
- **A `$merge`, and an `$out` into a collection that holds no document, may not write a collection the pipeline reads**, `400`. Elsewhere a `$merge`
  into its own source is allowed.
- **A missing target is created, which needs `ddl` on it in addition to `write`.**
  An ordinary insert never creates a collection here.

**To close:** none planned. A matching key other than `_id` would need uniqueness
enforced across members ([ADR-006](decisions.md)).

---

## 🟡 `$$REMOVE` outside a field-dropping position reads as null, and a path on `$$NOW` or `$$REMOVE` is refused

**Raised 2026-10-26, with ADR-253.** `$$NOW` and `$$REMOVE` are built.
`$$REMOVE` as the value of a field in `$project` or `$addFields`, or in a
document an expression builds, drops the field, and it reaches the field through
the chosen result of `$cond`, `$switch` and `$let`. **Anywhere else it reads as
`null`**: as an operand (`{$add: ["$$REMOVE", 1]}` is `null`), under `$ifNull`
(which takes its replacement), as an element of an array expression, and as the
value of a `$let` variable that a field is later set from
(`{$let: {vars: {x: "$$REMOVE"}, in: "$$x"}}` writes `null`, where the variable
itself would have to carry "missing" to drop the field). That is how a missing
field path reads in this engine, which has no missing value inside an
expression: an expression always produces a value, as the array operators' entry
below records. A pipeline that relies on `$$REMOVE` surviving a variable keeps
the `$cond` at the field instead.

**`{$ifNull: ["$a", "$$REMOVE"]}` writes `null`**, not a missing field, when `a` is missing: the replacement is read in a value position, where `$$REMOVE` is `null`. A path that names a field through an array by a name is refused (`$$REMOVE` there is the same `400` a value written to it is), and a numeric position (`"a.0": "$$REMOVE"`) leaves a `null` in the array, which is what `$unset` does here so that the other positions keep their index.

**`$$NOW.x` and `$$REMOVE.x` are `400`** (`has no fields to read into`), where a
path under either is "missing" elsewhere. A date has no fields, and a path under
a value that is not there is a typo worth refusing.

**`$$NOW` is one date for the request, read from the clock of the member that
runs it when the pipeline is parsed.** The same date in every stage and in every
`$lookup` sub-pipeline; a long pipeline does not see time pass, and two requests
a millisecond apart read different dates. It has millisecond precision.

**To close:** none planned.

---

## 🟡 Math on doubles uses the platform's library, `$round` of a double reads its exact value, and a decimal result of the five functions has no quantum

**Raised 2026-10-26, with ADR-253.** `$abs`, `$ceil`, `$floor`, `$round`,
`$trunc`, `$pow`, `$sqrt`, `$exp`, `$ln` and `$log10` are built for integers,
doubles and `Decimal128` ([aggregation.md](aggregation.md#math)). Where they
differ from other systems' versions of the same names:

- **A double's `$sqrt`, `$exp`, `$ln`, `$log10` and non-integer `$pow` are the
  platform's math library's.** The last digit can differ between architectures,
  which a `Decimal128` result never does. A result is computed on the member that
  runs the request and is never replicated by itself, so two members can disagree
  in a last digit only about the same request, never about stored data.
- **`$round` and `$trunc` of a double act on its exact binary value**, rounding
  half to even: `{$round: [2.675, 2]}` is `2.67` because the double nearest 2.675
  is `2.67499999999999982…`, and `{$round: [0.125, 2]}` is `0.12`. A system that
  rounds a double through its shortest text answers `2.68` for the first. The
  rule is ADR-252's for a double meeting a decimal: its value is the exact one.
- **`$round` of an `Int32` at the bottom of the range is the correct long.**
  `{$round: [-2147483648, -1]}` is the long `-2147483650` here; the reference
  answers the int `2147483646`, a `static_cast` wrap that checks only the top of
  the range (ADR-268). The widths of every other integer result are the
  reference's, and `$abs` of the smallest `Int64`, `$round` of an `Int64` rounded
  up past `Int64` and a `$range` bound past `Int32` are `400`, as there.
- **A negative base to a power that is not a whole number is `400`**, where a
  math library answers `NaN`. So are `$sqrt` of a negative number and `$ln` and
  `$log10` of zero or less; a `NaN` argument gives `NaN`, and the refusal is for
  an argument outside the domain, never a way to ask for one.
- **The result of `$pow`, `$sqrt`, `$exp`, `$ln` and `$log10` on a `Decimal128`
  has its trailing zeros stripped** (`$sqrt` of `4.00` is `2`), because IEEE 754
  gives these functions no preferred exponent. It is the value rounded once to
  34 digits, half to even, to within 10^-75 of a rounding midpoint: a true value
  that close to one can round the wrong way, which no input a person types does.
  `$round` and `$trunc` of a decimal give exponent `-place`.
- **`$round` and `$trunc` take a place of -20 to 100**, a whole number, and a
  `null` place gives `null`; anything else is `400`.

**To close:** none planned. A correctly rounded double library would make the
first point go away at the price of a dependency; the sixth is the range other
systems use.

---

## 🟡 A BinData mask is refused by `$bitsAllSet` and its three siblings, and a BinData field value never matches, where MongoDB reads the bytes

**Raised 2026-10-26, with ADR-253.** MongoDB accepts a BinData value as the mask of `$bitsAllSet`, `$bitsAnySet`, `$bitsAllClear` and `$bitsAnyClear`, reading its bytes as a bit string, and tests a BinData field against an integer mask the same way. KimmyDB takes an integer mask (a non-negative whole number in 63 bits) or an array of bit positions, and a BinData mask is a `400` saying that BinData bitmasks are not supported. A BinData **field** value is not an integer, so it does not match any of the four operators (no error; `$not` inverts that).

**Why.** Reading bytes as a bit string needs a byte order, a width and a rule for a mask longer than the value, and none of them has been chosen; an answer from a guessed rule would be wrong for whoever guessed otherwise. A refusal can be relaxed later without changing an answer anyone has relied on.

**What it costs.** A port that sends a BinData mask gets a `400` and sends the integer or the positions it stands for.

**Closing it** means deciding the byte order and width and reading BinData on both sides. Not planned.

---

## 🟡 A bit position above 63 is refused by the four `$bits*` operators, where MongoDB accepts the positions a longer value reaches

**Raised 2026-10-26, with ADR-253.** An array of positions is limited to `0` to `63`, bit 0 the least significant, because a value is read as one 64-bit two's complement integer. `{"$bitsAllSet": [64]}` and `[-1]` are `400`s naming the position and the range; MongoDB accepts positions past 63, which are meaningful when the field holds BinData.

**Why.** With no BinData reading (previous entry) there is no value for which a position past 63 means anything but sign extension, and silently answering by it would hide a typo.

**What closes it.** Reading BinData (previous entry). Not planned.

---

## 🟡 `$zip` refuses an empty `inputs` and a result over a million values

**Raised 2026-10-28, with ADR-255.** `{$zip: {inputs: []}}` is a `400` here; the reference answers `[]`. A `$zip` whose result would hold more than 1,000,000 values (rows times inputs) is a `400` naming the limit, counted before anything is built. (This entry also held `$sortArray`'s and `$sort`'s reading of a descending key through an array by its smallest element; that now takes the largest, as the reference does, since ADR-264.)

**Why.** An empty `inputs` is nearly always a typo for a computed list, which `inputs` does not accept. The limit stops an expression from multiplying the size of the arrays it reads.

**What it costs.** A port that zips no arrays, or zips past the limit, gets a `400`.

**What closes it.** Answering `[]` for an empty `inputs`. Not planned.

---

## 🟡 `$bit` takes an integer operand and an integer field only

**Raised 2026-10-26, with ADR-253.** `{"$bit": {"n": {"and": 6.0}}}` is a `400` here: the operand must be an `Int32` or `Int64`. A field holding a double (`2.0` included), a decimal, a string, an array or `null` is a `400` naming the field and its type; a missing field is read as `0` and created.

**Why.** A bitwise operand is a bit pattern, and which pattern a double stands for is a guess nobody asked KimmyDB to make; JSON has one number type, so `6.0` is as likely to be a computation's rounding as a pattern. A refusal costs the caller one cast.

**What it costs.** A client that serialises every number as a double (some JSON encoders do for a whole value) must send an integer type; Extended JSON `{"$numberInt": "6"}` or `{"$numberLong": "6"}` does.

**Closing it** means accepting a whole double and reading it as an integer. Not planned.

---

## 🟢 An inclusion projection left out a sub-document that held none of its paths, where MongoDB answers it empty

**Raised 2026-10-01, with ADR-214; closed 2026-11-15 (`q7s4q`, q7s3d0025, q7s4g0099).** A projection through an array does what MongoDB's does: the array is kept, each document element is reduced to the included sub-paths (or has the excluded ones removed), an element that is not a document is dropped from an inclusion, an element holding none of the paths is `{}`, nested arrays recurse, and a numeric segment names a field rather than a position. A **sub-document outside an array** was the exception: `{"a.b": 1}` over `{a: {c: 1}}` answered no `a`, where MongoDB answers `a: {}` (and `p: [{}]` where MongoDB answers `p: [{q: {}}]` for `{"p.q.r": 1}` over `p: [{q: {x: 1}}]`).

**What changed.** An included dotted path keeps its parent whatever it finds inside, for a `find` projection and for a `$project` stage alike (both go through `shape::project`): a sub-document stays a document holding only what was selected, empty if nothing was; an array keeps one projected document per document element; only a parent that is a scalar, null or missing is left out. The recorded rows are the table `projection_included.tsv`. It is recorded under **Fixed** in the changelog.

---

## 🟡 A projection accepts a path overlap MongoDB refuses, and `$project` reads `items.$` and a computed path into an array differently

**Raised 2026-10-01, with ADR-214.** `{"a": 1, "a.b": 1}` is accepted and
includes `a` whole, where MongoDB refuses the overlap as a path collision; a
request MongoDB refuses means something here, so nothing ported changes
meaning. In a `$project` stage `{"items.$": 1}` is a field called `$`, not the
positional projection a `find` takes
([Query language](query-language.md#sort-and-projection)), so it answers
`items: [{}, …]` over an array of documents. And a `$project` or `$addFields` field computed
into an array through a named segment — `{"p.total": …}` with `p` an array —
is refused `400`, where MongoDB writes it into each element; through a
numeric segment (`"p.0"`) it replaces that element by position.

---

## 🟡 A `$vectorSearch` stage takes KimmyDB's field names and refuses Atlas's

**Raised 2026-10-01, with ADR-216.** MongoDB Atlas spells the stage's fields
`queryVector`, `numCandidates`, `limit` and `index`. KimmyDB's stage takes the
spelling of its own `vector_search` endpoint, `query` or `vector`, `k`,
`per_document` and `filter`, and a pipeline ported from Atlas that carries any
of the four Atlas names is a `400` naming the KimmyDB spelling to use instead
(`vector` for `queryVector`, `k` for `limit`) or saying there is no such knob
(`numCandidates`, `index`: KimmyDB has one vector index per collection).

**Why.** The endpoint is the contract clients already know; a stage with a
second vocabulary for the same feature would have made every KimmyDB client
learn two. Aliasing the Atlas names was considered and declined: refusing loudly
costs a port one rename, and an alias would have accepted `numCandidates` while
doing nothing with it.

**What closes it.** Nothing needs to: rename the fields.

---

## 🟡 A compound index over two array fields is refused on the member that takes the write, as MongoDB does, but a document another member accepted is filed unkeyed

**Raised 2026-09-06, with ADR-139; changed with ADR-258 and ADR-259.** MongoDB refuses a write that would put
arrays at two of a compound index's paths ("cannot index parallel arrays"),
and refuses to build such an index over existing documents. KimmyDB refused
both from the start, then stopped for a while (ADR-139), and refuses them again
now, on the member that takes the request. A local insert, bulk insert, replace,
upsert, update, `find_and_modify` or `$merge`/`$out` write, and a local
`createIndex` over documents already stored, answers `400 bad_request`:
`invalid query: cannot index parallel arrays [sizes] [tags] (index …)`, or a message naming the cap for a
document that would produce more than 1,000 keys. The `createIndex` message
counts the documents, lists the first ten `_id`s and says how many more; nothing
is created. (Since 0.51.0 a `Decimal128` has an exact key and is indexed like any
number, ADR-238.) The arrays are counted by their place in the path, so a path that
fans out through an array of documents (`x.a` over `x: [{a: 1}, {a: 2}]`) is an array
beside an array at `c`, as in the reference; two paths through one array are not
parallel (ADR-259), and an array inside the elements of an array the path already
went through is not parallel to it. **One over-refusal:** two paths that meet inner
arrays in different elements of one outer array (`{x.a, x.b}` over
`{x: [{a: [1, 2]}, {b: [3, 4]}]}`) are refused here and keyed by MongoDB, which checks
the arrays level by level inside each element. Reshape the document, or index one of
the two paths.

**What is left of the gap.** The refusal is made by the member that accepts the
write against the indexes that member holds, which is all a leaderless store can
do. A member that has not yet received an index definition accepts a document the
definition cannot key; a member that holds the definition and then receives that
document by replication, or receives a definition over a document it holds, cannot
refuse it without diverging from the member that accepted it (ADR-139). So it is
accepted and filed under the index's *unkeyed* run, which every scan of that index
reads beside its ranges and rechecks like any other candidate: every query still
finds it and none finds it wrongly. The member says so: an `unkeyedDocument`
change-stream event when it files the document, `GET …/indexes/{name}/unkeyed`
listing what stands, the `unkeyed` count on the index listing, and
`kimmy_index_unkeyed_total`, which counts replicated writes, the backfill of a replicated, restored or repaired definition and a rewind's filings alike. A rewind (`kimmyd restore --until`) that puts a
document back in a form an index cannot key files it unkeyed and says so the same
way, in its own transaction; it still refuses for a unique index. A rewind that trims the report of a document it leaves unkeyed announces that document again, so a standing filing keeps a retained report through a rewind (retention still collects a report by age while its filing stands). A client that is refused on one member and
accepted on another is the same difference as a unique index's.

**What else differs.** A `$merge` or `$out` output is checked against the target's
indexes before the first chunk, for the documents stored as they stand, so a refused
output writes nothing and creates nothing; a matched `$merge` document is stored as
the stored document with the incoming fields laid over it, known only inside the
transaction, so the write refuses it and a refusal there can follow earlier chunks
(`partially_applied`), as for a validator (ADR-257). A local write that would leave an already-unkeyed document
unkeyed is refused too, including an update of an unrelated field: the check is on
the document the write would store. The remedy is a replace that reshapes it.

**Why.** A refusal that depends on an index is a constraint, and a leaderless
store cannot hold a constraint across members without coordination
(ADR-020). A member that had not yet received a definition legally accepted
a document the definition's holder could then neither apply nor skip, and
the holder's replication stopped for the life of the process (ADR-139). The
refusal on the accepting member keeps what MongoDB gives a client; the filing on
the others keeps the cluster convergent.

**What closes it.** The remaining gap closes only with a coordination step that
asks the other members before a write commits, which costs the availability the
design is built on and is not scheduled. The report and the list are what the
design offers instead. (From 0.34.0 to 0.50.x the listing also reported
`undecidable`, the documents a partial filter could not decide,
[ADR-185](decisions.md); a filter decides a `Decimal128` by its exact value since
0.51.0, and the field is removed, [ADR-238](decisions.md).)

---

## 🟢 A `$lookup` join key read one value, where MongoDB joins on every element

**Was** (raised 2026-09-04, by the 2026-09 test round, which asked which value
joins and found no doc that answered). `localField` and `foreignField` are
field paths and the join needed one key per document, so a path whose
non-terminal segment is an array — `items.sku` over `items: [{sku: "ef-9"},
{sku: "gh-3"}]` — resolved to every element's value and then kept the
**first**. MongoDB fans the key out and attaches the union of every element's
matches. So a stage that read as "attach the product of every line" attached
the first line's product, and said nothing about the rest: a `200` that looked
complete and was not. A field that *holds* an array joined on the whole array
and nothing else, so an order's `productIds: [10, 20]` against products' `_id`
attached no product. The register held the first-element reading as a default
to keep, on the argument that fanning out silently multiplies a join by an
array's length and the ceiling and cost both change with it.

**Now** (closed 2026-10-01, [ADR-210](decisions.md#adr-210--a-lookup-key-joins-on-every-value-its-path-yields-and-on-every-element-of-an-array)).
Both sides read a field as a filter reads it: every value the path yields and,
for one that is an array, each of its elements, one level down. The local side
attaches the union of the matches of every such value, the foreign side is a
candidate under every one of its own, and a foreign document met through more
than one is attached once, in the foreign collection's scan order. A field that
holds an array joins on the list itself and on each element, so `productIds`
finds the products. A path with nothing at it joins nothing, as before. The
foreign collection is still scanned once, and the ceiling counts the foreign
documents held and the documents attached in all, so a pipeline that fit under it
before can now be over it and is refused, which was the honest answer: the old
stage returned less than it claimed. There is no opt-in key, because a key
MongoDB does not have would leave the partial result as the default and a ported
pipeline still wrong. **Breaking** for a caller that read the first element or
relied on a list joining as a list alone; `$unwind` first is still the way to
one row per element. This now agrees with MongoDB on a crossed path and on an
array-valued field.

---

## 🟡 A `$lookup` whose `localField` is missing joins nothing, where MongoDB joins it as `null`

**Raised 2026-10-01, reviewing the array fan-out of ADR-210; the behaviour is
older.** An input document that lacks `localField` gets an empty `as` and
joins nothing, and a foreign document that lacks `foreignField` is never a
candidate. MongoDB joins a missing `localField` as `null`, so such a document
matches a foreign document whose `foreignField` is `null` or absent. An explicit
`null` on both sides joins here as it does there; what differs is absence, on
either side.

**Why.** A join matches two stored values to each other, and an absent field
holds none. The filter rule that `null` matches a missing field is about selecting
documents by a condition, not about pairing two documents by a key, and carrying
it into the join would pair every input document that lacks the field with every
foreign document that lacks its own: a join that attaches the whole of one
collection to the other for the want of a field. `docs/aggregation.md` says so
beside the rule.

**To close**, if a ported pipeline needs it: treat a path with no value as a
`null` key on both sides, which attaches the documents that lack the field to
each other, and say so in the aggregation page. Nobody has asked, and the
alternative is the pairing described above.

---

## 🟢 A filter accepted a `$type` alias and a `$regex` flag it had never heard of, and matched nothing with either

**Was** (raised 2026-09-04). `{"$type": 999}` was a `400` naming the unknown
code, but `{"$type": "boolean"}`, `{"$type": "Int"}` and `{"$type": []}` were
each a `200` with no matches: the argument was taken as a type *name*, and no
stored value reports a name it does not have. `$options` dropped every flag but
`i`, `m`, `s` and `x`, so `"I"` compiled the pattern case-sensitively and
answered an empty or a short result with nothing said. It was the failure
[ADR-121](decisions.md) closed for request fields and [ADR-124](decisions.md)
for query parameters, still standing inside the filter, where an empty result
cannot be told from a real one.

**Now** (closed 2026-09-29, [ADR-196](decisions.md)). An unknown alias, and an
empty list, are a `400` at parse, naming the alias; the aliases are the names a
stored value can report (which include `symbol` and `dbPointer`, codes 14 and
12 since the codes were widened) and `number`. A `$regex` flag other than `i`, `m`, `s` and `x` is a
`400` naming it, wherever it is written: a sibling `$options`, the flags of a
regex literal. A `$options` with no `$regex` is refused as well. `number`, which matched nothing (it was
never refused), is now the alias for `double`, `int`, `long` and `decimal`, expanded
when the filter is parsed.

**Also closed in the same change.** A `$regex` pattern the engine cannot
use (an unclosed group, and the backreferences and lookarounds it does not
support) is a `400` naming the pattern and the fault, in a string `$regex`, a
regex literal and a literal under `$not`; it used to match nothing. A
`$options` that is not a string is a `400`; it used to be ignored.

**Kept, and documented.** A regex literal written directly as a field's value
(`{"name": /^s/}`) was an equality match against a regex value, not a pattern
match. That changed with ADR-267: it is a pattern, as `$regex` is, and `$eq` is
the spelling that compares the regex as a value. Like `$regex`, it also matches a stored regex of the same
pattern and flags (the flags compared as written, as the reference compares them), as the reference's regex match does. A `partialFilterExpression` refuses a regex as a field's value at creation (it is a pattern, and the partial filter language has none, as it refuses `$regex`; `{$eq: <regex>}` is allowed), over HTTP and over MCP, which reads the same JSON; no stored definition can hold one, and a replicated or snapshot definition that does is skipped and counted (`ddl_refused`) like any definition this build refuses.

---

## 🟢 A regular expression inside `$in`, `$nin` or `$all` was refused; it is a pattern, and under `$ne` it is refused as the reference refuses it

**Was** (raised 2026-10-01, by the review of the change that keeps a `$regex`
compiled). The operators compare values, and a regex among them was compared as
one: `{"s": {"$in": [/abc/]}}` matched only a stored regex `/abc/` and never the
string `"xabcx"`, and `$nin` matched every string. Over HTTP it was worse,
because the JSON decoder had no `$regularExpression` form:
`{"$in": [{"$regex": "abc"}]}` arrived as an ordinary document, matched nothing
under `$in` and everything under `$nin`, and answered `200`. The decoder reads
`$regularExpression` since 0.59.0. Rather than answer that, a regex among the
members of `$in`, `$nin` or `$all`, or as the operand of `$ne`, was a `400`.

**Now** (closed 2026-11-14). A regex literal, a document whose keys are `$regex`
and optionally `$options`, or a document whose only key is
`$regularExpression`, among the members of `$in`, `$nin` or `$all`, is a
pattern, as the reference reads it. In `$in` the field, or an element of the
field, equals one of the other members or matches the pattern, and a stored
regex of the same pattern and flags matches it too (`q7s2r.out` r0006 to
r0022). `$nin` is the exact complement, a missing or null field included unless
`null` is listed (r0023 to r0027). In `$all` each pattern is a clause of its
own that the field, or an element of it, must match, beside the values it holds
(r0028 to r0032). A regex inside an array member is part of that value and
matches nothing (r0022). A filter holding one is never answered from an index
(`explain` shows a collection scan), and an upsert it filters seeds nothing from
a pattern. An invalid pattern is a `400`, where the reference answers its code
51091.

**What stays.** A regex as the operand of `$ne` is refused, as the reference
refuses it (code 2, "Can't have regex as arg to $ne.", r0033), pointing to
`{"$not": {"$regex": ...}}`; `$eq` compares a regex as a value. The cost of the
change: a stored document shaped exactly `{"$regex": ...}` (or
`{"$regularExpression": ...}`) cannot be found through `$in`, `$nin` or `$all`;
`$eq` still finds it, and a document of any other shape, a
`{"$regex": ..., "kind": ...}` among them, is still compared as a value. The
options `z` and `g` cannot be recorded from the client and are refused as
before (UNRECORDED).

---

## 🟢 An `$elemMatch` inside `$all` was refused; each is read as an `$elemMatch` of its own

**Was** (raised 2026-10-01, by the same review). `$all` compared values, so
`{"items": {"$all": [{"$elemMatch": {"qty": 5}}]}}` compared each element with
the document `{"$elemMatch": {"qty": 5}}` and matched nothing, even over an
element holding `qty: 5`; it answered `200`. A document whose only key is
`$elemMatch` among the values of `$all` was a `400` instead.

**Now** (closed 2026-11-14). An `$all` whose members are all `$elemMatch`
documents holds when the field has an element for each, each by an element of
its own: `{"$all": [{"$elemMatch": {"a": 1}}, {"$elemMatch": {"a": 2}}]}` over
`[{a: 1}, {a: 2}]` (`q7s2r.out` r0049 to r0066). The bodies are an
`$elemMatch`'s: documents and conditions on scalars, `$elemMatch` and `$size`
among them. A list that mixes an `$elemMatch` with another member is refused
with the reference's own text: one that starts with an `$elemMatch` and holds a
value, a document or a regex is "$all/$elemMatch has to be consistent" (r0054,
r0056, r0063), one that starts with a value and holds an `$elemMatch` is "no $
expressions in $all" (r0055). A document with another key beside `$elemMatch` is
a value, as before. As the filter of an upsert it seeds nothing (r0118, r0120).
Along with it, an `$elemMatch` reads an element that is an array as one value
(the comparisons, `$in`, `$regex` and `$type` are made on the array and not on
its members: r0040, r0052), and `{"$elemMatch": {}}` holds for a document or an
array element and for no scalar (r0059).

**UNRECORDED.** The positional `$` of an update after an `$all` of `$elemMatch`
documents: with one member it is the position of the `$elemMatch`, as if that were
written alone; with several none is recorded.

---

## 🟢 An empty `$all` was refused; it matches no document

**Was** (raised 2026-10-01). `{"tags": {"$all": []}}` matched every document
whose `tags` holds an array, since every one of no values is in any array, and
under `$not` every document whose `tags` does not; it answered `200`. A list
that arrives empty is far more often a client's bug than a question, and on a
`multi` update or delete it reached every such document, so an empty list was a
`400` naming the field.

**Now** (closed 2026-11-14). An empty `$all` matches no document, as the
reference answers it (`q7s2r.out` r0067, r0135, r0136): a find returns nothing, a
`multi` update or delete touches nothing, and an upsert by it inserts a document
seeded with nothing. Under `$not` it matches every document.

---

## 🟡 Type conversion is a strict superset of MongoDB's table, and `decimal` converts a double differently

**Raised 2026-08-30, with `$convert` and the `$toX` shorthands.** The
conversion pairs follow MongoDB's table, and every pipeline MongoDB accepts
means the same thing here. Four places are more lenient or differently
spelled, and one target converts a double by a different rule.

**Ruled 2026-09-29, kept ([ADR-217](decisions.md#adr-217--the-refusals-and-differences-ruled-to-stay-are-recorded-as-a-set)).** The four differences stay,
recorded exactly below and in [aggregation.md](aggregation.md#type-conversion).
**Changed in 0.54.0 (ADR-252): `decimal` is a target**, and `$toDecimal` an
operator; the entry below records how the conversion differs from MongoDB's.

- **`int` → `date` is accepted.** MongoDB refuses it — its table admits
  `long`, `double` and `decimal` to `date` but not `int`, for no reason the
  documentation states — so `{$toDate: 1500}` is an error there and
  `1970-01-01T00:00:01.500Z` here. An Int32 is a small Int64; refusing one and
  not the other would be a rule nobody could predict.
- **`to` is a constant.** MongoDB lets it be an expression, evaluated per
  document. Nothing here needs a per-row target type, and a constant is what
  lets the unsupported `decimal` be refused before a document is read. A type
  name or a numeric code is accepted; a field path, or any other expression,
  is a `400` at parse (`$convert cannot target "$want"; supported: double,
  string, objectId, bool, date, int, long`), so a pipeline that picks its
  target from the document must be split into one `$convert` per target.
- **A string to a date accepts RFC 3339 and three looser spellings.** The
  accepted forms are exactly these: RFC 3339 with a `Z` or a `±hh:mm` offset
  (`2026-08-12T13:45:07Z`, `2026-08-12T13:45:07.25-05:00`); a date alone
  (`2026-08-12`, midnight UTC); a space for the `T`
  (`2026-08-12 13:45:07`); and a time with no zone
  (`2026-08-12T13:45:07`, read as UTC). Surrounding white space is ignored.
  Everything else is a `400` that says to use RFC 3339: an offset without the
  colon (`+0500`), a time without seconds (`13:45`), unpadded fields
  (`2026-8-12`), month names (`07 Sep 2026 10:00:00 GMT`) and `20260812`.
  MongoDB's parser accepts those and more, and a `timezone` argument applied
  to a zoneless string. A string neither accepts is an error in both.
- **A double to a string keeps every digit, in plain decimal, where the reference keeps
  six significant digits and uses exponent form for a large or a small value.** The
  reference's text is a `%g`, six significant digits and no trailing zeros. Recorded
  (q7s4c:531, 532 and q7s4g:629 to 650): `1e20` is `"1e+20"` there and
  `"100000000000000000000"` here; `-2147483649.0` is `"-2.14748e+09"` there and
  `"-2147483649"` here; `1234567.5` is `"1.23457e+06"` there and `"1234567.5"` here;
  `123456.7` is `"123457"` and `"123456.7"`; `3.14159265358979` is `"3.14159"` and
  `"3.14159265358979"`; `1/3` is `"0.333333"` and `"0.3333333333333333"`;
  `0.30000000000000004` is `"0.3"` and `"0.30000000000000004"`; `2^53` is `"9.0072e+15"` and
  `"9007199254740992"`; `1e15` is `"1e+15"` and `"1000000000000000"`; `1e-7` is `"1e-07"`
  and `"0.0000001"`; `5e-324` is `"4.94066e-324"` and a decimal of 324 places. So every
  digit past the sixth is dropped there, for every double, and none is here, and the exponent form is used
  there for `1234567.5` and up and for `1e-7`, never here (`123456.7` and `100000` are not
  in the exponent form there; where it starts between `1e-7` and `0.1` is UNRECORDED). Ours is Rust's shortest round-trip digits. The two agree
  where six digits and no exponent say the whole value: `0.1` is `"0.1"`, `2.5` is `"2.5"`,
  `5.0` is `"5"`, `-0.0` is `"-0"`, `NaN` is `"NaN"` and `Infinity` is `"Infinity"`
  (q7s4c:525 to 530, q7s4g:629, 641, 642, 645, 649, 650). The engine's own JSON edge prints
  doubles as ours does, so a converted string and a returned double read alike. A string
  built from a double therefore differs from the same string built there, and two doubles
  that differ past the sixth digit are two strings here and one there.
- **`decimal` converts a double by its exact binary value, rounded once to 34
  digits (ADR-252); MongoDB rounds it to 15 significant digits.** `{$toDecimal:
  0.1}` is `0.1000000000000000055511151231257827` here and `Decimal128("0.100000000000000")`
  there (`q7s5h.out` 0004), `{$toDecimal: 5.0}` is `5` here and `5.00000000000000`
  there (0005), and `{$toDecimal: 1234567890123465.0}` is `1234567890123465` here and
  `1.23456789012346E+15` there (0006). The
  15-digit rule reverses orders the comparator gives (`0.3` against
  `0.29999999999999999`), merges distinct doubles (`0.1 + 0.2` with `0.3`) and
  pads. This conversion is IEEE 754 `convertFormat`, never reverses an order,
  and keeps the double's own value: to get one tenth, convert the string
  `"0.1"` or send `{"$numberDecimal": "0.1"}`. A **string** converts exactly or
  is an error, where IEEE 754 §5.12.2 asks for correct rounding of character
  input: rounding a 40-digit string would turn a data error into a number, and
  `onError` is the escape. A `Decimal128` converts to `double` (the nearest, half
  to even), `int` and `long` (truncated toward zero from the exact value; `NaN`,
  an infinity and a value out of range are errors), `string` (BSON's text form,
  which keeps the cohort), `bool` and `date` (truncated to milliseconds).

**`$mod` and `$pullAll` have no entry.** Both follow MongoDB — `$mod`
truncates doubles toward zero, refuses a zero divisor, and refuses a `NaN` or
unrepresentable operand at parse as MongoDB 5.1 and later do; `$pullAll` on a
non-array field is an error, as it is there. **The leading `$match` pushdown is not a deviation either**: it changes
what a pipeline costs and what the 100,000-document ceiling is measured
against, not what it returns, and the rule — only a *leading* `$match` may be
planned — is the one MongoDB's own optimizer follows.

**Closing the first would mean refusing something harmless**, so it is
recorded rather than scheduled. The third and fourth close by widening the
date parser and adding an exponent threshold to the double renderer, if a
ported pipeline ever needs either; the second by evaluating `to` per document,
which a `decimal` target would then have to be refused at run time. None is
planned: the four are kept on purpose. (`decimal` was refused until a rounding
rule for a double was chosen; 0.54.0 chose one, ADR-252.)

---

## 🟡 Arithmetic on a `Decimal128` differs from MongoDB's in four places

**Raised 2026-10-16 (refused, not skipped, with 0.51.0); built in 0.54.0
([ADR-252](decisions.md)).** `$add`, `$subtract`, `$multiply`, `$divide`, the
`$sum` and `$avg` accumulators, and `$inc` and `$mul` compute on a `Decimal128`,
and a decimal among the operands makes the result a decimal, as in MongoDB
("integer → long → double → decimal"). The arithmetic is IEEE 754 decimal128
under one fixed context, in [aggregation.md](aggregation.md#decimal128-arithmetic)
and [query-language.md](query-language.md#decimal128-arithmetic-in-updates).
It differs from MongoDB's in four places (verified against its source and manual
on 2026-10-16, except the n-ary `$add`, which is by reading):

- **A double converts exactly, where the reference rounds it at 15 digits in six places.**
  The reference converts a double that meets a `Decimal128` to a decimal rounded to 15 significant
  digits, half to even, in the update operators `$inc` and `$mul`, in `$subtract`, `$multiply` and
  `$divide`, and in `$toDecimal`: `{$subtract: [0.1, Decimal128("0")]}`, `{$multiply: [0.1,
  Decimal128("1")]}`, `{$divide: [0.1, Decimal128("1")]}` and `{$toDecimal: 0.1}` are
  `0.100000000000000` there (`q7s5h.out` 0001-0004), `{$toDecimal: 5.0}` is `5.00000000000000`
  (0005), and `$inc` of `Decimal128("0")` over a stored `5.0` or `0.1` stores `5.00000000000000` or
  `0.100000000000000` (`q7s5e.out` 0001-0006, `q7s5f.out` 0001-0005, 0007 and 0009). The update
  operators fold a positive exponent into the coefficient (exponent 0) and make a negative zero
  positive: a stored `1234567890123465.0`, a tie at the 15th digit, becomes `1234567890123460`
  (`q7s5g.out` 0001 and 0003), where `{$toDecimal: 1234567890123465.0}` keeps the exponent,
  `1.23456789012346E+15` (`q7s5h.out` 0006). Here a double converts by its exact binary value
  rounded once to 34 digits, half to even (ADR-252, Chris's ruling, which rejects the 15-digit
  convention: it can reverse an ordering and merges distinct doubles), so the same operations give
  `0.1000000000000000055511151231257827`, `5`, and `1234567890123465`. In `$add` and `$sum` the
  reference keeps the exact value as well, so there is no difference there (`q7s5e.out` 0007-0011:
  `$add` of a double and a decimal, also inside a pipeline update, and `$sum`).
- **`$sum` and `$avg` are exact and independent of order.** MongoDB's `$sum`
  rounds decimals at each document (`decimalTotal.add`), so the total depends on
  document order: over `1E+34`, `0.5`, `0.5`, `-1E+34` one order gives `0E+1`
  and another `1.0`. Here the exact sum is rounded once, at the end, and `$avg`
  divides the exact sum rather than a rounded one.
- **An n-ary `$add` is one exact sum, rounded once.** MongoDB's `$add` adds
  decimals one operand at a time, so each step rounds and the result depends on
  the order: `{$add: [1E+34, 0.5, 0.5, -1E+34]}` is `0E+1` there (by reading, not
  run) and `1.0` here, in every order. `$multiply` is the other way round and
  agrees: it multiplies left to right and rounds each step, as MongoDB does
  (Chris's ruling, ADR-252).
- **`$inc` and `$mul` refuse a double operand on a decimal field that is not
  exactly a decimal.** MongoDB widens it at 15 digits and stores the result.
  Here `$inc: {bal: 0.01}` on `Decimal128("19.99")` is a `400` that names
  `{"$numberDecimal": "0.01"}`, because widening the double exactly would store
  `20.00000000000000000020816681711722` in a field that kept cents. The
  exact doubles (`0.5`, `0.25`, `2.0`, integers) and every decimal are applied.
  Recorded 2026-11-14 (`q7s2k.out`): `$inc: {f: 1e308}` over `Decimal128("5.5")`
  (k0364 line 2183) and `$mul` (k0814 line 4883) apply there, 4 cases each, and
  are the `400` here.

Recorded 2026-11-14 (`q7s2k.out`): an overflow applies in the reference and
stores `Infinity`, `$inc` of the largest decimal over itself (k0443 line 2657)
and 18 `$mul` cases such as k0493 (line 2957); here each is the `400`.

**The exponent a result over a stored zero or a seeded decimal is stored with can differ from the
reference's.** The same number is stored as another member of its cohort: `$mul` of
`Decimal128("1E+3")`, `100E-2`, `1.50E+1`, `0E+3`, `-0E-2` or `1.000` over a stored
`Decimal128("0")` is `0E+3`, `0.00`, `0.0`, `0E+3`, `-0.00` or `0.000` here and `0` there
(`q7s4h.jsonl` 121-126); and an upsert that seeds a `Decimal128("2")` and applies `$mul` of
`100E-2` stores `2.00` here and `2` there (221). An `$inc` of a decimal zero that leaves the stored
decimal equal leaves it as it is, as the reference does (29 and 206 matched since `q7s5c.out`
E1-E5). A representation difference, not a value
difference: the values are equal and compare equal. The rows are pinned both ways in
`decimal_arith_tests.rs` (ours and the recorded text), so a change on either side fails the test.
`$inc` over an absent field stores the operand as given, as the reference does (1-6, 193-208).

Also decided with it: a zero divisor of any spelling is a `400` for a decimal as
for every number (IEEE would give an infinity or a NaN), an overflow in `$inc` and
`$mul` is a `400` as an `Int64` overflow is (the double path still stores
`Infinity`), and every NaN result is the one quiet NaN. Date
arithmetic with a decimal stays refused (`$add needs numbers or one date, found a
Decimal128`); `$mod` takes a decimal and answers the exact remainder as a decimal. `$round`, `$trunc`, `$abs`, `$ceil`, `$floor`, `$pow`, `$sqrt`, `$exp`,
`$ln` and `$log10` take a decimal since 0.56.0 ([ADR-253](decisions.md)); a decimal
mean or quotient shows 34 digits until the pipeline rounds it.

A filter's `$mod` is not arithmetic on the value but a test of its integer
part: it truncates a decimal toward zero, operand and stored value alike, as
it truncates a double. So does every operator that takes a whole number
(`$arrayElemAt`, `$slice`, `$range`, `$limit`, `$skip`, `$push`'s `$position`
and `$slice`, `$size`): it takes a decimal of whole value as it takes the
double of that value.

**One numeric argument stays refused for a decimal: a `$vectorSearch` query
vector's components.** The engine searches 32-bit floats; a double or an
integer is converted the way it always was, and a decimal would be rounded a
second time on the way to one. The refusal says so: `a Decimal128 would have to
be rounded to a 32-bit float`. ADR-252 converts a decimal to a double only.

**To close:** none planned. The three differences are the point of the design.

---

## 🟢 The `$` positional operator, in updates and in a find projection, is built (ADR-256)

**Was.** MongoDB has three ways to address array elements in an update path:
`$[<identifier>]` (the elements an `arrayFilters` entry selects), `$[]` (every
element) and `$` (the first element the *query* matched). `$` was refused at
parse time ([ADR-104](decisions.md), kept by
[ADR-217](decisions.md#adr-217--the-refusals-and-differences-ruled-to-stay-are-recorded-as-a-set))
because the matcher answered a `bool`. The find projection `{"items.$": 1}`
read `$` as a field name.

**Now.** Built ([ADR-256](decisions.md)). `filter::matches_at` answers the
matcher's own yes or no and, for a document that matched, the array and the
index of the element that satisfied the filter: the **last array the filter
matched on**, and in it the **first element that satisfied the condition**.
`items.$.shipped` writes that element, on every operator that takes a path
except `$rename`, and `{"items.$": 1}` returns the document with `items` cut to
that element. The worked rules, with the `items.sku: "gasket"` example, are
under [Positional updates](query-language.md#positional-updates) and
[Sort and projection](query-language.md#sort-and-projection).

**What still differs.**

- **A `$` the filter did not earn is a `400`.** The filter must match on an
  array field, and the `$` path must go through that same array; `items.$.x`
  under a filter positioned on `scores` is refused, naming both arrays. The
  reference answers a `$` over a match that is not an array element: `{"a.$": 1}`
  under `{a: 1}` returns `a: 1` for a scalar and `[1]` for `[1, 2]`, and `{"c.d.$": 1}`
  returns `c: {d: 1}` and `c: [{d: 1}]` (`q7s3d.out` d0110 line 983, d0108 line 965); here
  that request is the `400`.
  **The update recorded for it (15 cases by the refdiff).** Where the filter
  holds a condition that records no position, the reference still takes a `$`
  and writes an element: `{arr: {$exists: true}}` over `[1, 2, 3, 2]` writes
  index 0 (`q7s2l` l0034 to l0036: `$set` gives `[9, 2, 3, 2]`, `$unset` leaves
  `null` at 0, `$inc` gives `[2, 2, 3, 2]`); `{arr: {$all: [2, 3]}}` writes
  index 2 (l0052 to l0054), and `{arr: {$all: [6, 1]}}` over `[5, 1, 6, 2, 7]`
  writes index 1 (`q7s2q` q0015): in both, the position of the last value
  listed.
  **The rows of the update table that keep this are `q7s2q0015`, `q7s2q0079`,
  `q7s2q0080`, `q7s2l0052`, `q7s2l0053`, `q7s2l0054` and, below, `q7s2l0138`.** A condition on an element of an array that is itself an array,
  `{"arr.0": {$elemMatch: {$gt: 1}}}` over `[[1, 2], [3, 4], [3, 5]]`, writes
  index 1 (q0079, and `arr.$.0` gives `[X, 4]` at index 1, q0080); and
  `{"items.c": {$exists: true}, "items.d": {$exists: true}}` and its
  `$exists: false` pair apply with a `$` too (`q7s3i` 182 and 184). A `$` over `g = [[1, 2], [3, 4]]` under
  `{"g.1": 4}`, which matches no document, is `n: 0` and no refusal there
  (l0131, l0136, l0141, l0151); here it is the `400` above, because the filter
  is not on an array that the path goes through. All of these are the `400`
  here. Where the filter names no array at all (`{_id: 1}`, l0046 to l0048), or
  holds `$size` or an index (`{"arr.0": 1}`, l0055 to l0063), the reference
  refuses too, as here.
- **`$` after an index, under a filter that matched an element of the array
  before it, is applied there and refused here** (l0137 and l0138, `q7s2l`).
  `{$set: {"g.0.$": 9}}` under `{g: [3, 4]}` over `g = [[1, 2], [3, 4]]`
  writes `[[1, 9], [3, 4]]`: the matched element of `g` is index 1, and the
  reference reads that 1 as the `$` inside `g.0`. Under `{g: {$elemMatch: {$gt:
  3}}}` the same update matches nothing (`n: 0`). Here both are `400` (the `$` follows `g.0`
  but the filter matched an element of `g`). Which index the reference takes for
  `$` after other paths than these two is unrecorded.
- **Several conditions on one array path** leave the first element satisfying
  the *last* condition evaluated. `$nor`, `$not`, `$ne`, `$nin`, `$exists`,
  `$size`, `$all` and `$expr` record no position; an explicit index in the
  filter (`items.0.sku`) records none either. The clauses of a filter are
  ordered as written for "the last array"; the conditions inside one field
  are in the filter's evaluation order, which puts one holding a `$expr` last.
- **`$` under `$or`: equal for equalities on one array, applied here and refused there for
  the rest.** What is **equal** (recorded in `q7s2ab`, 102 rows, and the update table's
  `q7s2q0001`, `q7s2q0003`, `q7s2l0040`, `q7s2l0041` and `q7s2l0042`): an `$or` whose
  branches are all one equality on the same array path is one `$in` of their values, so `$`
  takes the **smallest index** of an element equal to any of them, in whatever order the
  branches are written, and a branch that matches nothing is ignored (`q7s2ab0001` to
  `q7s2ab0036`); `{arr: {$in: [...]}}` takes the first element that matches any of the values
  (`q7s2ab0037` to `q7s2ab0042`); an `$or` of that shape beside another condition on the same
  array decides the position, whichever is written first (`{arr: 2, $or: [{arr: 7}, {arr: 1}]}`
  and its swap, `q7s2ab0049` to `q7s2ab0054`; any other shape of that kind is UNRECORDED); an
  explicit `$and` of conditions on the array takes the last one written (`q7s2ab0055` to
  `q7s2ab0060`). The find projection `items.$` chooses its element by the same code
  (`filter::position`); the reference's refusal of the projection under `$or` is the **kept**
  difference below. **Kept:** every other `$or` records from the first branch, in the order
  written, that held, **passing over a branch
  that draws a random number** (`$sampleRate`, `$rand`), which cannot be asked
  again after the match: the position can then come from a later branch, and a
  document that matched only through a random branch gives none, so the
  positional `$` is a `400` for it (`{$or: [{a: 2, $sampleRate: 0.9}, {b: 1}]}`
  over `{a: [1, 2, 3]}` with no `b`). That is not recorded against the
  reference either (`q8-probes/q8d-m3.js`, not run). For every shape but the
  equalities above, an update that uses `$` under `$or` fails in the reference
  (*the positional operator did not find the match needed from the query*, code
  2). A filter written for this engine that relies on it does not port. **The find projection is the same:** `{"items.$": 1}` under
  `{$or: [{"items.c": 2}, {"items.d": 1}]}` is refused by the reference (code 51246, the
  positional operator could not find a matching element; q7s3i0173, q7s3i0175) and answered
  here.
  **Recorded in `q7s2ab` (30 rows of the table, kept; refused by the reference with
  code 2 and applied here, each `$set`, `$inc` and `$unset` of `arr.$`):** an `$or` with a
  range branch (`{$gt: 6}` and `{$lt: 2}`, in either order: `q7s2ab0043` to `q7s2ab0048`), an
  `$or` with a branch on another field (`q7s2ab0061` to `q7s2ab0072`), a nested `$or`
  (`q7s2ab0073` to `q7s2ab0078`) and `$or` branches of `$elemMatch` (`q7s2ab0088` to
  `q7s2ab0093`): `q7s2ab0043`, `q7s2ab0044`, `q7s2ab0045`, `q7s2ab0046`, `q7s2ab0047`, `q7s2ab0048`, `q7s2ab0061`, `q7s2ab0062`, `q7s2ab0063`, `q7s2ab0064`, `q7s2ab0065`, `q7s2ab0066`, `q7s2ab0067`, `q7s2ab0068`, `q7s2ab0069`, `q7s2ab0070`, `q7s2ab0071`, `q7s2ab0072`, `q7s2ab0073`, `q7s2ab0074`, `q7s2ab0075`, `q7s2ab0076`, `q7s2ab0077`, `q7s2ab0078`, `q7s2ab0088`, `q7s2ab0089`, `q7s2ab0090`, `q7s2ab0091`, `q7s2ab0092`, `q7s2ab0093`.
  **Recorded (11 cases by the refdiff, still applying):** `q7s2q` q0010,
  q0014, q0021, q0022, q0029 and q0030 (six), among them `$set arr.$` under
  `{$or: [{arr: {$gt: 5}}, {arr: {$lt: 2}}]}` (q0010) and
  `{$or: [{arr: {$gt: 6}}, {x: 1}]}` (q0014) over `arr = [5, 1, 6, 2, 7]`, and
  `$set arr.$.z` under `{$or: [{"arr.a": 2}, {"arr.b": 5}]}` over an array of
  documents (q0021), refused by the reference with code 2 and applied here; the
  other five are `q7s3g` (3 cases) and `q7s3i` (2 cases), which this entry
  does not list (the two projection rows of `q7s3i` above are not among them).
- **An upsert that inserts is a `400`** for a `$` path: there was no existing
  document to match, so no element. An upsert whose filter finds a document
  updates it and the `$` reads that document.
- **`$` comes before any `$[]` or `$[<identifier>]` in a path.** `items.$.sub.$[]`
  and `items.$.sub.$[id]` are accepted; `$` after another positional segment
  (`items.$[].tags.$`), or twice, is refused when the update is parsed.
- **A positional projection is a find feature.** `$project` and `$addFields`
  still read `items.$` as a field called `$`. `findAndModify` takes the element
  from the document the filter matched, at the same index in the returned
  document; `returnDocument: "after"` is a `400` when the update writes the
  array, a parent of it, or a descendant of it not reached through `$`
  (`items.0.qty`, `items.$[].qty`); only `items.$...` and unrelated fields are
  allowed. So is an `upsert` with it.
- **A positional projection that cannot name an element is a `400`** for the
  request, not an empty array for that document. On `findAndModify` it is
  refused inside the write transaction, so nothing is written. A sorted find
  judges only the documents it returns.
- **Two smaller points, both on the strict side, remain from the refusal.** An
  `arrayFilters` document that names no identifier (`{"$and": []}`) is refused
  rather than read as always-true, and only field conditions, `$expr` and
  `$and`/`$or`/`$nor` are accepted at the top of one.
- **Breaking, accepted.** `{"items.$": 1}` used to answer `items: [{}, …]`.


---

## 🟢 The violations report over-stated after a rewrite (was a documented limit in ADR-087)

**Was.** `GET …/violations` derived "still standing" from "every named
document still exists". [ADR-087](decisions.md) recorded the gap in so many
words — a rewrite that changes the colliding value *also* resolves the
collision, but the route did not notice, because it did not re-evaluate index
keys — and argued that re-evaluation would mean re-running index maintenance
in order to read. The recipe in `indexes.md` told an application to *delete or
rewrite*, and only one of the two cleared the report.

**Now.** Closed 2026-08-30. The pass already read every named document to
know it exists; it now also computes that document's keys under the index as
currently defined, with the same function the write path uses, and keeps a
member only if some other member shares one of its keys. A group left with
fewer than two members is not reported, and an index that is gone or no longer
unique contributes none. Deletion and rewrite are one case. Nothing is stored
or written, retention still bounds the pass, and the ADR carries a dated note
correcting its cost argument.

**Kept, and documented.** `merged` names the recorded arrival, so after that
document's own value is rewritten it can name an `_id` outside the group's
`ids`. Also unchanged: a collision is recorded once per merge, so three
documents arriving one after another produce a two-member record and then a
three-member one, and both are reported while both still collide — the
surviving-set deduplication collapses them once they shrink to the same group,
but does not collapse a subset into its superset.

---

## 🟢 `describe` said nothing about durability (hardening item 4.5)

**Was.** [ADR-088](decisions.md) put the node's durability class on
`GET /v1/version` as `durability` and nowhere else. A client that follows the
documented sequence — list, describe, then write — learned everything about a
collection except what an acknowledged write to it means, and the MCP tool
that forwards `describe` had no way to say it either.

**Now.** Closed 2026-08-30. `describe` carries `nodeDurability`, the same
value from the same source, and the MCP `describe_collection` tool forwards
it as it forwards the rest of the document. Named for what it is: a fact about
the node that answered, not a per-collection setting. Specified, and the
conformance test drives it.

---

## 🟡 Array expression operators are lenient about null where MongoDB errors

**Raised 2026-08-30, with the expression scope (ADR-105).** The array operators
follow the expression layer's standing rule — *null propagates, a type violation
refuses* — and in six places that is a strict superset of MongoDB, which
errors instead.

**Ruled 2026-09-29, four of the five points in this entry kept, and the fifth, `$range`'s `Int64`, superseded by [ADR-268](decisions.md#adr-268--integer-results-keep-the-references-width) ([ADR-217](decisions.md#adr-217--the-refusals-and-differences-ruled-to-stay-are-recorded-as-a-set)).**
The null leniency, the missing-versus-null difference,
the closed key sets and the refused combined `$lookup` each stay, and each is
stated plainly in [aggregation.md](aggregation.md#arrays) and below. Nothing
here is scheduled to change.

| Operator | Here | MongoDB |
|---|---|---|
| `$size` on null or a missing field | null | error |
| `$in` with a null array | null | error |
| `$range` with a null bound or step | null | error |
| `$slice`, `$arrayElemAt`, `$indexOfArray` with a null count, index or bound | null | error |
| `$setEquals`, `$setIsSubset` with a null or missing array | null | error |
| `$anyElementTrue`, `$allElementsTrue` on null or a missing field | null | error |

A pipeline MongoDB accepts means the same thing here; a pipeline that errors
there may succeed here with a null in the row. Chosen because a sparse
collection is the norm in this database and `{$size: "$tags"}` on a document
without `tags` failing the whole request is the wrong trade; recorded because
someone porting a pipeline that *relies* on the error to catch bad data will
not get it. A pipeline that wants the error tests for the bad value instead,
for example `{"$match": {"$expr": {"$eq": [{"$isArray": "$tags"}, false]}}}`
finds the documents whose `tags` is not an array, a missing one included.

**Two smaller divergences, same entry.** `$arrayElemAt` out of range and
`$first`/`$last` on an empty array are **null** rather than MongoDB's *missing*
— an expression here always yields a value, and a projected field is therefore
present with null rather than absent. And `$filter`, `$map`, `$reduce` and `$let`
**refuse a key they do not know** (`condition` for `cond`), where MongoDB
ignores it; that is stricter, and only turns a silently wrong pipeline into an
error (`{"$filter": {"input": "$items", "condition": …}}` is a `400` naming
`condition`, where there it would return the whole array). `$unwind`'s
document form, `$lookup`'s both forms, `$replaceRoot`, `$switch` (and each of
its branches), and `$dateToString` refuse an unknown
key the same way (ADR-129) — the same closure, not a new one. Whether MongoDB
itself ignores or refuses an unknown key on each of *those* five is not
verified here, so no claim is made about it either way; the "where MongoDB
ignores it" clause above is scoped to the original four.

**`$lookup` refuses the combined form.** MongoDB 5.0 accepts
`localField`/`foreignField` *and* `pipeline` in one stage — the "concise
correlated subquery". Here it is a 400 (recorded: q7s4a:265, which the reference answers) that points at the equivalent: join on
the key with the equality form, then `$filter` or `$map` the attached array in
the following stage, which keeps the single pass. Closing this would mean
combining the indexed pass with the per-document loop; not planned until
someone needs it.

**`$range` and the other integer results** are the reference's widths since
ADR-268 (0.59.0): `$range`'s elements, `$size` and `$indexOfArray` are `Int32`,
where they were `Int64`, and a `$range` bound or step past `Int32` is a `400`, as
there (the earlier ruling that kept `$range`'s `Int64` is superseded; nothing here
differs from the reference any more). Nothing is migrated: a stored value keeps its
own type.

**Missing is null in an expression.** `{$addFields: {head: {$first:
"$lines"}}}` over a document whose `lines` is `[]` writes `head: null`, where
MongoDB leaves `head` out. A following `{$match: {head: {$exists: true}}}`
keeps that document here and drops it there, and a `$project` that includes
`head` emits a key MongoDB does not. A field path that resolves to nothing is
the same. Kept: a missing field is null everywhere in the expression language,
and this is the one rule it states without an exception.

**`$lookup`'s combined form.** The refusal stays. The equivalent is the
equality join followed by `{$addFields: {unpaid: {$filter: {input: "$unpaid",
as: "i", cond: …}}}}`, which attaches every joined document before it drops
any, so the 100,000-document ceiling counts what the join attached. Revisit
only if a caller meets that ceiling.

**Closing the null leniency** would mean a per-operator strictness flag in the
evaluator for the sake of matching an error, at the cost of the one rule the
expression layer has been able to state in a sentence. Not planned.

---

## 🟡 Set operators answer in a fixed order

**Raised 2026-10-01, with the set operators, `$objectToArray` and
`$arrayToObject` (ADR-207).** Two choices a pipeline ported from MongoDB can
meet. None changes the answer to a pipeline both accept, apart from the order
of a set result, which MongoDB leaves unspecified.

- **A set result is first-seen.** MongoDB does not promise an order for
  `$setUnion`, `$setIntersection` or `$setDifference`. Here the members come
  back in the order they first appear, arguments left to right, and the
  element kept is that first appearance. A port that sorted the result keeps
  working; one that relied on whatever order MongoDB happened to give may see
  a different one.
- **A `Decimal128` in a set input was a `400`** until 0.51.0, because the
  canonical order ranked one equal to every other number. It is now a member by
  its exact value, as MongoDB compares it, so this is no longer a deviation.
  `$anyElementTrue` and `$allElementsTrue` read a `Decimal128` element by its
  value, a zero as false, as MongoDB does.

`$arrayToObject` takes every string key but one holding a NUL, the empty,
dotted and `$`-prefixed ones included, so it is not an entry here.

**Two smaller ones, same entry.** `$setUnion` and `$setIntersection` need at
least one argument, the same minimum `$concatArrays` has here, where MongoDB
accepts an empty list (`$concatArrays: []` and `$setUnion: []` answer `[]` there,
q7s4c:158 and 228; `$setIntersection: []` is UNRECORDED). A non-array argument is refused even beside a null, so the
outcome does not depend on which argument is written first; what MongoDB
answers for that pair is not verified here, so no claim is made about it.

**To close:** the order is a promise, not a debt, and stays. The `Decimal128`
refusal went in 0.51.0, when the canonical order came to place one.

---

## 🟡 An expression's `$and`/`$or` that one argument decides answers beside an argument that cannot be evaluated, in any order

**Raised 2026-10-01, with ADR-211.** MongoDB documents its expression `$and`
and `$or` as short-circuiting: they stop at the first false (true) argument in
the order written, so `{$and: [false, <bad>]}` answers and `{$and: [<bad>,
false]}` fails. Here both answer `false`: an argument that cannot be evaluated
fails an `$and` only when no argument is false, and an `$or` only when none is
true, whatever the order, with the error of the earliest-written failing
argument. The reading of MongoDB is from its documentation and was not checked
against a live server; its optimiser may also evaluate an argument early (by
folding constants), so its own error behaviour does not necessarily follow the
written order either.

**Why.** The filter level already answers this way (ADR-206), so the same
question asked with filter clauses or inside one `$expr` gets the same answer,
and the outcome never depends on the order arguments are written in. It only
relaxes an error into an answer: a pipeline written for MongoDB that answers
there answers the same here.

**Closing it** would mean making the outcome depend on argument order again.
Not planned.

---

## 🟢 `$expr` treated an evaluation error as no match

**Was** (raised 2026-08-30, while adding `$expr` to the filter language,
ADR-106). A type violation inside the expression was a document that did not
match, not a failed request. `{$expr: {$gt: [{$add: ["$name", 1]}, 0]}}` over a
collection where one document's `name` is a string: MongoDB fails the whole
query on reaching that document; here the document was skipped and the rest of
the result returned, which could not be told from a correct result.
`filter::matches` answered a `bool` for every caller — the scan, `$elemMatch`,
the executor's residual re-check after an index probe — so a failure that
depends on the data, found mid-scan, had nowhere to go. Parse-time errors (an
unknown operator, a wrong arity, a `$$name` nothing binds) were already a
`400`. A pipeline's `$addFields` with the same expression already refused.

**Now** (closed 2026-10-01, [ADR-206](decisions.md)). `filter::matches`
returns a `Result`, and an evaluation error fails the request with a `400`
naming the document's `_id`, the operator and the type, on every route that
takes a filter: `find`, `count`, `update`, `delete`, `find_and_modify`, a
pipeline `$match` (leading, later, or in a `$lookup` pipeline), a vector
search's `filter`, and the MCP tools. A `multi` write that meets one after a
committed chunk answers `500 partially_applied` with it as the cause, as any
later refusal does. Nothing evaluates a `$expr` in the background or on
replication: a partial index's filter (and so a TTL index's) is the bounded
language of `kimmy_core::partial`, which refuses `$expr` at index creation, and
change streams and webhooks take no query filter. A request fails exactly
when its answer depends on a document whose expression cannot be evaluated: a
clause without `$expr` that decides the document (a false `$and` clause, a
true `$or` branch) spares it wherever it is written, so the outcome does not
depend on the plan. MongoDB evaluates in its own order and can fail a query
whose answer the expression did not decide; here it does not. Breaking for
callers, in a `0.MINOR`.

---

## 🟡 `$expr` is accepted under `$elemMatch` and in an `arrayFilters` entry, where MongoDB refuses both

**Raised 2026-08-30, while adding `$expr` to the filter language (ADR-106)**,
and recorded with the evaluation-error entry above until that closed; the
second place was added 2026-10-01 ([ADR-209](decisions.md#adr-209--an-arrayfilters-entry-takes-expr-reading-the-element-as-identifier)).
Two places where the filter's `$expr` is accepted and MongoDB's is not, both
by design and both small. An evaluation error in either fails the request like
any other (ADR-206).

**Ruled 2026-09-29, both kept ([ADR-217](decisions.md#adr-217--the-refusals-and-differences-ruled-to-stay-are-recorded-as-a-set)).** Neither is withdrawn; both
are documented extensions, the `$elemMatch` one in
[query-language.md](query-language.md#expr--comparing-fields-of-the-same-document)
and the `arrayFilters` one under
[positional updates](query-language.md#positional-updates). A filter that uses
either does not port.

**`$expr` is accepted inside a document-form `$elemMatch`.** MongoDB refuses
`{lines: {$elemMatch: {$expr: …}}}` outright. Here the element is a document
and `$elemMatch`'s body is an ordinary filter over it, so the expression reads
the element's fields — `{$elemMatch: {$expr: {$gt: ["$qty", "$min"]}}}`
compares two fields of one element, which MongoDB needs `$map` and
`$anyElementTrue` for (both exist here too, since ADR-207). A strict superset:
a filter MongoDB accepts means the same thing here.

**`$expr` is accepted in an `arrayFilters` entry.** MongoDB refuses it there
too. An entry takes `$expr` at its top level or under `$and`/`$or`/`$nor`, and
the expression reads the element as `$$<identifier>`: `{"$expr": {"$lt":
["$$line.qty", "$$line.min"]}}` flags the lines below their own minimum, which
a field condition cannot say, since it compares a field with a constant. The
identifier is the one the entry's field conditions use, or the one the
expression names when it has none; naming two is a `400`, as two in field
conditions are. A strict superset again: an entry MongoDB accepts means the
same thing here. Where an `$elemMatch` body reads the element *as the
document* (`"$qty"` is the element's field), an entry's expression has the
element under a name, and **a field (`"$qty"`), `$$ROOT` and `$$CURRENT` in it
are a `400`**: answering `"$qty"` with the document's field here and the
element's field under `$elemMatch` would be a null in one place nobody asked
for. An `$expr` that reads no `$$<identifier>` at all is a `400` too, since it
says nothing about the element. The document is not readable from an entry,
which a later release can change without breaking a request that works. A
scalar element is `$$n` like any other. Inside the entry, an `$elemMatch` on a
field of the element is a filter over the elements of another array: its
`$expr` reads *those* elements' fields as above, and `$$<identifier>` is not
bound there and is refused as an unknown variable.

**To close:** both are features, and would be withdrawn only if the operator
set gained the pipeline-side spelling, which a request MongoDB refuses would
have to be rewritten into.

---

## 🟡 A `$$` string in a `$lookup` sub-pipeline `$match` is refused, where MongoDB reads it as a literal

**Raised 2026-09-02, fixing a documented refusal that did not happen.**
`docs/aggregation.md` had said a `$$oid` in a sub-pipeline `$match` was
refused. It was not: the filter language has no variables, so
`{$match: {_id: "$$oid"}}` was the five-character string, matched nothing,
and the join came back as an empty array on every input with a 200. The
refusal now exists, and it is stricter than MongoDB.

**The rule.** Inside a `$lookup` sub-pipeline — with or without a `let`, at
any nesting depth — any string value beginning with `$$`, at any depth of a
`$match` (a plain equality, `$eq`/`$ne`/`$gt`, `$in`/`$nin`/`$all`, `$not`,
`$elemMatch`, the arrays under `$and`/`$or`/`$nor`, a `$regex` pattern), is
a 400 naming the variable and the idiom that works: write the
comparison in `$expr`, which reads the name (ADR-222), or bind it in an
`$addFields` stage and `$match` on the computed field. The subtree under
`$expr` is exempt; the expression parser owns variables there and refuses an
unbound one by its own rule.

**Ruled 2026-09-29, the refusal kept ([ADR-217](decisions.md#adr-217--the-refusals-and-differences-ruled-to-stay-are-recorded-as-a-set)).** It stays a `400`, and
the way to match a stored string that begins with `$$` from inside a
sub-pipeline is the one the expression language already has, checked rather
than assumed: `{$match: {$expr: {$eq: ["$code", {$literal: "$$promo"}]}}}`.
The `$expr` subtree is exempt from the refusal and the expression parser reads
a string a `$literal` holds as a string, never as a reference; a test pins both
halves. The comparison is `$expr`'s `$eq`: the [canonical order, not the filter's
array-element matching](query-language.md#expr--comparing-fields-of-the-same-document).

**What that costs.** MongoDB does not substitute variables in a sub-pipeline
`$match` either — `{_id: "$$oid"}` matches nothing there too — but it accepts
the string as a literal, so a stored value that begins with `$$` can be
matched there with a plain value. Here the plain value is refused and the
`$expr` and `$literal` form is the spelling. A top-level `$match` and a `find`
filter keep the literal reading, so such a document is reachable by a plain
value there.

**Why the stricter side.** The two readings of `"$$oid"` inside a
sub-pipeline are a `let` name the author expected substituted and a literal
that happens to look like one, and the first is overwhelmingly the one
written. Under the lenient reading the first produces an empty join with no
error — a result indistinguishable from a correct one, which is the worse
failure. Closing it would mean a second escape for a literal `$$` string in a
sub-pipeline filter, one the filter language has nowhere else; not planned,
since the `$expr` form says it.

---

## 🟢 Update operators were not checked for conflicting paths, except `$setOnInsert`

**Was** (raised 2026-08-30, while adding `$setOnInsert` and the `$push`
modifiers). MongoDB rejects any update in which two operators write the same
path, or one writes inside the other — `{$set: {a: 1}, $inc: {a: 1}}` fails
with *"Updating the path 'a' would create a conflict at 'a'"*. Here the
operators applied in the order their keys arrived on the wire and the last one
won: `{"$set": {"a": 1}, "$inc": {"a": 5}}` on `a: 0` left `6`, and `{"$inc":
{"a": 5}, "$set": {"a": 1}}` left `1`. Before the release that recorded
ADR-120 every request body was decoded into a JSON map that sorted its keys, so
the operators ran in alphabetical order whatever the body said and both left
`1`; after it, the order was the order the bytes arrived in, which a client
whose JSON encoder does not keep insertion order does not control. Only pairs
involving `$setOnInsert` were refused, because widening the check to every
pair turned an update that worked into a `400`, a break a patch release does
not carry.

**Now** (closed 2026-10-01, [ADR-205](decisions.md)). Any two writes in one
update whose paths are the same, or one inside the other, are a `400` at parse
time, whichever operators they come from — two paths under one operator
included — and nothing is written. The message keeps MongoDB's fragment
(`updating the path "a.b" would create a conflict at "a"`) after naming both
operators and their paths in the order written. A `$rename` writes both its
source and its destination. Positional paths are compared as written at parse,
as MongoDB does, and the concrete paths they reach are checked again in each
document, where MongoDB reports *"Update created a conflict at 'items.1.qty'"*
and this reports the same message as at parse, ending `in this document`;
every positional path is expanded against the document before the update, so
array filters select the same elements in any key order. A digit segment is
compared as written at parse and, in each document, by its value where it
steps into an array (`a.01` is `a.1` there) and as a field name where it steps
into a document or into nothing (the entry on `a.01` and `a.1`, below).
`$setOnInsert` is checked as before. Breaking for callers, in a `0.MINOR`.

---

## 🟡 Two `$push` to one array element under two spellings of its index are refused, where the reference applies both

**Raised 2026-11-14, from the probe q7s2y (reference 6.0.5).** `{$push: {"a.01": 5, "a.1": 6}}` over `a = [[1], [2, 3], [4]]` appends both to the element at index 1 and leaves `[[1], [2, 3, 5, 6], [4]]`, in either order of the two keys (`q7s2y` y0060, y0061); each alone appends one (y0062, y0063). Here the pair is refused as a path conflict (`in this document`: where `a` is an array, `01` and `1` are one index, and two writes to one element are refused whatever the operator). The same two spellings under `$set` or `$inc` over an array abort the reference's server (`q7s2y` y0001 to y0016, y0025 to y0033, recorded with `serverAborted`), and are refused here too; a `$set` of one spelling with a `$push` of the other aborts it as well (y0064). Where the container is a document or is missing the two are two fields and both apply, as there (see the `update_table` test).

**To close:** none planned; it is a kept difference, on the side of refusing a pair that names one element twice.

---

## 🟡 Two choices in the `$push` modifiers

**Raised 2026-08-30, with the `$push` modifiers**, and recorded with the
conflicting-paths entry above until that closed. Neither is a debt; they are
recorded so they are visible. **Ruled 2026-09-29, kept ([ADR-217](decisions.md#adr-217--the-refusals-and-differences-ruled-to-stay-are-recorded-as-a-set)):** the
second is a loud refusal that stays, and this entry is its own record now that
the conflicting-paths entry has closed.

- **`$push`'s `$sort` on elements that are not documents.** With a
  `{field: direction}` sort, an element that is not a document sorts as though
  every named field were missing — `null`, at the low end — rather than being
  an error. MongoDB does the same. A whole-element sort (`1` / `-1`) uses the
  canonical cross-type order, so mixed arrays sort by type group first.
- **A document argument to `$push` with any `$`-prefixed key is modifiers.**
  MongoDB decides by the *first* key. Deciding by *any* key means
  `{"$each": [1], "x": 2}` and `{"x": 2, "$each": [1]}` are both refused as an
  unrecognized clause, where MongoDB would push the second literally. Nothing
  that starts with `$` is a value anyone meant to store, so the stricter
  reading only ever turns a silent misfiling into an error. The refusal is a
  `400` naming the key: `{"$push": {"items": {"sku": "b", "$each": [1]}}}`
  fails with `$push: unrecognized clause "sku"`, and nothing is written, where
  MongoDB appends the document literally with its `$each` key. A document with
  no `$`-prefixed key is a value, as before. `$addToSet` reads its argument the
  same way. A document with a `$`-prefixed key cannot be pushed as a value.
- **A modifier document with no `$each` is refused, where the reference pushes it
  as a value.** `{"$push": {"f": {"$slice": 1}}}` is `400` (`$push: a modifier
  document requires $each (an array of values)`); the reference appends the
  document `{$slice: 1}` to `f` literally, over an absent field, an empty array or
  a longer one (`q7s2j.out` j1133 line 6794, j1136 line 6812 and the rest of the ten
  cases). Raised 2026-11-14. The same reading of "any `$` key is a modifier" as
  above, and kept for the same reason: a document that starts with `$` is not a
  value anyone meant to store, and a `$slice` with no `$each` is almost always
  a misspelt modifier.

---

## 🟢 `modified` counted documents written, not documents changed

**Was** (raised 2026-08-21, found by sweeping the CLI against a running
cluster). `update` wrote back every document the filter matched, whether or
not the operators changed it, and counted it in `modified`, so `modified`
always equalled `matched`. A `$set` to the value a field already held counted:

```
$ kimmy update dev.mod '{"g":"x"}' '{"$set":{"g":"x"}}' --multi
{"matched":2,"modified":2}
```

So did an `$unset` of a field that was never there, and a `PUT` of a
byte-identical body. MongoDB's `nModified` excludes documents that were
already in the requested state, so the two disagreed on exactly the question
a caller tends to ask, "did this change anything?", and a client ported from
MongoDB got a number that looked right and was not. Each such write also
minted a stamp, wrote the record and its index entries, appended an oplog
entry, replicated it to every peer, published a change event and spent a
commit, and its new stamp could win a last-writer-wins conflict against a
real change made concurrently on a peer. Deferred at first on the grounds
that closing it meant a serialize-and-compare per document on the write path
to sharpen a number nothing acted on; the write path already held both
images, and the cost was not the number but the write.

**Now** (closed 2026-10-01, [ADR-208](decisions.md)). A document whose new
image is byte for byte the stored one is not written: no stamp, no record,
no index maintenance, no oplog entry, nothing replicated or published.
`modified` counts the documents written, on `update`, `PUT`, and
`find_and_modify`, which now reports it too, and the response carries no
`stamp` for a write that wrote nothing. A `multi` chunk that changed nothing
is not committed and not counted in `commits`. "The same" is the stored
bytes: a `1` over a `1.0`, or the same fields in another order, is a change,
which is also MongoDB's rule. Two places differed because a value's stored
type changed, `$inc` and `$mul` on a 32-bit integer and a `PUT` over a 32-bit
integer `_id`; both now keep the stored type and are closed. Breaking for callers
who relied on `modified == matched`, in a `0.MINOR`.

---

## 🟢 An authenticated node without a JWT secret signed tokens with a source-visible constant

**Was.** `Config::validate` required `auth.jwt_secret` only under
`cluster.enabled` (`crates/kimmyd/src/config.rs`). A **single** authenticated
node started without one was accepted, and `node::run` then fell back to a
literal signing key — `"insecure-no-auth-unused-signing-key"` — that ships in
the source. The comment above the fallback claimed it was reached only with auth
off; the validation did not hold that claim, and nothing tested the single-node
case.

**Why it mattered.** The fallback is a public constant, so anyone could forge a
`root` token (HS256 over `{sub, iat, exp, grants, tv}`) and skip login
entirely — and `docker run -p 7878:7878` binds `0.0.0.0`, so the node is
reachable from the LAN. The documented run paths all set `KIMMY_JWT_SECRET`,
which is the only reason this stayed hidden. **Confirmed on a real node before
the fix**: a hand-forged token returned `200` from `/v1/auth/whoami` as `root`
with `[{db:*, collection:*, actions:[admin]}]` and created a collection; both
`whoami` and the write became `401` once a real secret was set.

**Now.** The JWT-secret requirement moved out of the `cluster.enabled` block: an
auth-on node with no configured secret is **refused at startup**, single node or
not, with an error that names the hazard. The constant is reachable only through
`node::signing_key`, which returns the throwaway key for the auth-off path and
an **error** otherwise — a second enforcement point rather than an assertion,
because `debug_assert!` is compiled out of the `--release` build the Dockerfile
ships. The length rule moved to `Config::validate` too (sharing
`kimmy_auth::MIN_SECRET_LEN`), so `check-config` refuses what the server refuses
instead of blessing a configuration that dies after bootstrapping the superuser.
Covered by `auth_requires_a_jwt_secret` and
`auth_on_with_no_secret_refuses_rather_than_signing_with_the_constant`, and
listed in [Operations](operations.md#refused-at-startup).

**The first attempt at the second half was itself the register's recurring
mistake**, caught in review before merge: it was a `debug_assert`, with a comment
claiming it meant a future weakening of the validation "trips a test". It could
not — assertions are compiled out of release, and no test drove that path at all.
A claim about a mechanism, with no mechanism.

**Alternative considered:** generating a random secret when one is unset.
Rejected — it would invalidate every live token on restart and give each node of
a cluster a different key, turning one silent failure into two. Requiring the
operator to supply the key is the same shape as the existing root-password and
`cluster_secret` refusals.

**The lesson is the register's recurring one:** a claim in a comment that the
code does not enforce. The question that finds these is "what fails if this stops
being true?" — here, nothing did, which is why a forged-token drive was the check
that mattered.

## 🟢 The reachability check was sized on a fixture whose shape did not generalize

**Was.** PR #81 added a build-time check that a finished HNSW graph can find
its own data, which closed a real defect: about one build in 250 orphaned 10–24%
of a collection, silently. Its threshold — three sampled misses — was sized
against a **400-vector, 16-dimensional** fixture, and both of those turned out to
matter.

**The problem.** A missed probe is two events added together: a search that ran
out of budget, and a point the graph cannot reach. An ordinary search explores a
fixed amount, so the first grows with collection size and width while the second
does not. At 384 dimensions — the realistic embedding width — misses ran to a
median of 8 in a sample of 128 at 4,000 vectors, against a threshold of 3.

**Seven builds in ten at that size were discarded, rebuilt twice, and then
reported to the operator as losing data.** Three times the build cost, and a
`searches on this collection may be incomplete` warning, on a healthy graph.
It was found by `scripts/bench-baseline.py check` during unrelated work:
`hnsw_build/4000` at 3.00×, `hnsw_build/2000` at 2.03×, exactly
`MAX_BUILD_ATTEMPTS + 1`.

**Now.** The probe counts *unreachable* points rather than missed searches — a
miss is re-probed with the budget removed, and only a point still missing then
counts. Threshold 8, sized from both sides of the gap rather than one:
599 healthy builds scored 0–5 (median 1), and the one catastrophic build
observed scored 22. [ADR-061](decisions.md) has the reasoning and the
alternatives.

**A false explanation was corrected with it.** The old comment said a healthy
miss was a vector among near-duplicates being edged out — approximation working
as designed. Measured, that is wrong: with the budget removed those points are
still not found. **Every graph this builds orphans between 0.8% and 3.0% of the
collection**, and the check has always been separating routine orphaning from
catastrophic orphaning rather than noise from signal.

**The lesson is the one #81 recorded twice and this makes three:** a constant
sized without knowing the shape of what it bounds. The new one ships with the
measurement that produced it — two `#[ignore]`d tests that re-derive both
distributions — so the next person can check rather than trust.

## 🟡 Routine HNSW orphaning of up to 3% is accepted and not reported

**Raised 2026-08-15 by [ADR-061](decisions.md).** Measuring the reachability
threshold established that a healthy graph at these parameters leaves 0.8%–3.0%
of a collection unreachable from the entry point. Those documents are returned
by no approximate vector search, at any `k`. Exact search is unaffected, and
collections under the approximate-index threshold use it.

**Not a build defect and not fixable by rebuilding** — it is a property of
`MAX_CONNECTIONS` and `EF_CONSTRUCTION`, so every draw has it. Closing it means
changing those with recall measurements to hand, which trades build time and
memory for it.

**Recorded because it was previously believed to be zero**, and described in a
comment as approximation rather than loss. The number is now known rather than
waiting to be discovered.

---

## 🟢 HNSW implemented (was an open drift)

**Requested.** During planning the choice was *"HNSW from the start"*. It was
then deferred three times across sessions, each time to land something else
end to end — no single decision, which is exactly how this kind of drift
happens.

**Now built.** `HnswIndex` over `hnsw_rs`, with recall measured against the
exact path rather than assumed: the tests assert ≥ 90% recall at k=10 and that
the nearest neighbour agrees with an exact scan exactly.

**Two findings from building it:**

- The crate the roadmap originally named, `hnswlib-rs`, **requires nightly
  Rust** — its `corenn-kernels` dependency uses `#![feature(f16)]`. Naming it
  without checking was my error. `hnsw_rs` builds on stable.
- **The `Dot` metric has no approximate index.** `anndists::DistDot` computes
  `1 - dot` and *asserts the result is non-negative*, which only holds for
  unit-length vectors; a real embedding would abort the process. Dot-product
  collections use the exact scan. Normalizing on the way in would make it work
  but would silently change what a dot-product search means.

---

## 🟢 HNSW is wired into search (was an open drift)

**Was.** The index existed and was tested, but `vector_search` always ran the
exact scan — nothing chose the approximate path. Wiring it needed a
cache-and-invalidate policy that no component owned.

**Now.** `kimmy_vector::IndexCache` owns that decision, held in `AppState` so
one graph is shared across requests. `access()` returns `Approximate` or
`Exact`, and both search endpoints dispatch through it.

The policy, and why each part of it is what it is:

| Question | Answer | Because |
|---|---|---|
| When is a graph worth building? | ≥ `min_vectors_for(dim)` (`2,000–10,000`, e.g. `10,000` at 384D, `8,000` at 768D, `4,000` at 1536D) | **Measured** ([ADR-298](decisions.md)). With warm generation-pinned `PackedVectors` (ADR-294), exact search beats HNSW in latency, 8-thread throughput, RAM (2×–4× lower), and recall (100%) with zero build cost below ~24 MiB of packed floats |
| How is staleness detected? | A per-collection generation counter, bumped on every vector write and delete | Counting is O(n); a count also cannot see a delete-then-add that leaves the total unchanged |
| When does a stale graph rebuild? | After 30s | Rebuilding per write would rebuild continuously under load, and each rebuild is O(n log n) |
| What happens if a build fails? | Fall back to the exact scan | An optimisation that cannot be built must not fail the query |

**Why bounded staleness is safe here, when a stale secondary index is not.**
The graph only supplies *candidates*. Scores are recomputed from the currently
stored vector, and a candidate whose record no longer exists is skipped. So a
deleted document cannot surface and an updated one scores by its new vector —
the only effect of staleness is that a document written in the last 30 seconds
may not be found yet. That is bounded recall loss on new data, never incorrect
data. `the_approximate_path_agrees_with_the_exact_one` asserts the two paths
return the same nearest neighbour with a byte-identical score.

**Still open:** no on-disk snapshot persistence — see below.

---

## 🟢 Vector indexes survive a restart (was a 🟡 deferral since M2)

**Was.** The cache was in-memory only: the first search of a large collection
after a restart paid a full O(n log n) build, served by the exact scan until
then. Slower, never wrong — which is why it waited from M2 to M8.

**Now.** Every successful build is persisted beside the database file
(`<data_dir>/hnsw/<collection-id>/`, staged and renamed so a crash mid-save
leaves the previous snapshot rather than a torn one), and a process's first
look at a collection loads the snapshot before paying the build. Validity
across a restart cannot use the generation counter — it is in-memory and
resets — so the check is the vector *count* the snapshot covered: equal
counts adopt it as fresh; unequal counts serve it once (bounded recall loss,
instantly) and rebuild on the next access. The corner accepted, on purpose: a
delete-and-add while the node was down leaves the count equal, and that
snapshot serves as fresh until the next vector write — the same class of
bound as the 30-second staleness window, on a longer clock. A restore does
not carry snapshots and rebuilds, which is always correct.

**Found on the way, by testing the failure path:** `hnsw_rs` *panics* on a
corrupt graph file — an `unwrap` on its magic check — so the load runs under
`catch_unwind`. The same species as `DistDot`'s assert in M2: the library's
failure behaviour was checked rather than trusted, and it needed containing.

**And the containment was not enough, found in 0.52.0** ([ADR-241](decisions.md)).
The loader also *ends the process*: `std::process::exit(1)` on a vector it
cannot read, so a data file cut short (which a crash after a save could leave,
since the save did not sync) took the node down at that collection's first
search, and again after every restart, because the snapshot stayed; and in
`hnsw_rs` 0.3.5 on a format-2 dump as well. A count or length the file declares
is allocated before it is read, and a corrupt one aborts the process. No unwind
sees either. Every snapshot's two files are now read by kimmydb first, the way
the loader reads them, and refused when the loader would exit, abort, read out
of bounds or panic; the save syncs before and after its rename. The audit — 36
spoiled dumps handed to the raw loader in child processes — is a test.

---

## 🟢 `byo` now has an ingest route (was an open drift)

**Was.** `byo` — "the client supplies the vectors" — is the default provider,
and there was **no endpoint for supplying them**. Search on a `byo` collection
returned nothing, always. The only working path was writing raw records into
the shadow collection using the internal `VectorRecord` serde shape: the `#`
chunk separator in `_id`, the externally-tagged `DocId`, the internal HLC
shape. An implementation detail acting as a public contract.

**Now.** `PUT /v1/db/{db}/coll/{coll}/docs/{id}/vectors` taking
`[{chunk, vector, text}]`, with `GET` and `DELETE` alongside it. Replace-all
per document, matching what the embedding worker does — the only semantics that
stops a shortened document from leaving orphan chunks. The server supplies
`source` and `source_hlc` from the document it already holds, so no internal
shape crosses the boundary and staleness detection keeps working.

Requires `write` on the collection, and the document must exist: without it
there is no HLC for staleness to compare against.

**And the failure is no longer silent.** Searching a collection with no vectors
stored at all now returns `409 no_vectors` naming the remedy, rather than an
empty result that reads as "nothing matched". That was the more damaging half:
M3 exposed `vector_search` to agents, which would retry a query forever against
a collection that could never answer it.

**Shape chosen by the maintainer** rather than unilaterally, since it is
public API.

---

## 🟢 A malformed shadow document no longer breaks search (was a live bug)

**Was.** A shadow collection is an ordinary collection, so anyone with write
access could insert a document into one. Any document that did not decode as a
`VectorRecord` made `for_each_vector` fail — turning **every subsequent search
on that collection into a 500**. One insert could brick search.

**Now.** Undecodable documents are skipped and logged at `warn`. Search stays
available; the operator still sees the problem. Same principle as the index
skipping records that no longer exist.

**Found by** the same manual verification as the entry above.

---

## 🟢 Index ranges use both bounds on scalar-only indexes (was the register's last 🔴)

**Was.** A real bug, found by property testing: `{a: [2, 0]}` matches
`{$gte: 1, $lte: 1}` because *different array elements* satisfy each bound.
Intersecting both into one key range excluded the document. The fix used one
bound only — correct, but `{qty: {$gte: 5, $lte: 9}}` scanned the index from 5
upward rather than stopping at 9, and this register carried it as its only 🔴
from M1 to M7.

**Now.** Multikey-ness is tracked per index, as MongoDB does: a `multikey`
flag on the definition, set in the same transaction as the index entries the
first time any document contributes more than one key — by write, by backfill,
or by applying a peer's write. Scalar-only indexes get both bounds; multikey
ones keep the one-bound superset. One-way, because clearing it safely is a
full scan for the sake of a planner hint. [Indexes](indexes.md).

**Two things the closing surfaced, both fixed in the same change:**

- A plan that intersected both bounds is only sound for the snapshot whose
  flag approved it — so the scan **re-validates the flag in its own snapshot**
  and falls back to a collection scan if a write flipped it in between. A
  stale `false` proving nothing about the present is the same lesson the
  register's native-toolchain entry teaches about claims generally.
- **Index maintenance trusted the caller's index list**, so a write through a
  `CollectionMeta` handle fetched before an index existed silently skipped
  that index — no entries, no unique check. Found by this branch's own tests
  tripping over it. Maintenance now re-reads the definitions inside the
  write's transaction.

---

## 🟢 `$in` uses the index (was a 🟡 deferral)

**Was.** `$in` needs a *union* of point lookups rather than a single range,
so it fell back to a collection scan — the most common operator to do so.

**Now.** An `IndexPlan` carries a list of `(lower, upper)` ranges rather than
one: a single entry for a contiguous range, one per distinct value for `$in`.
The executor scans each and unions the candidates, deduplicating by document
key — one document can appear under two probes when an array holds two listed
values. Values are deduplicated on the *encoded* key, so `[5, 5.0]` probes
once, exactly as the index collapses them. Probes are equalities, so they are
sound on multikey indexes with no flag interaction, and an empty `$in` plans
an empty union — zero probes for a filter nothing can match. Visible in
`explain` as `"strategy": "indexUnion"` with a `"probes"` count.

---

## 🟢 Ranges on descending index fields are planned (was a 🟡 deferral)

**Was.** The planner fell back to the equality prefix. Inverted encoding swaps
which end each bound belongs to, and getting it backwards produces a range that
is too **narrow** — silently wrong. Deliberately slow rather than possibly
wrong, until the swap had its own tests.

**Now.** The swap is implemented: a descending component's inverted bytes
reverse order, so the value-space lower bound caps the key-space *top*. Held
down three ways — encoded-key assertions on the planner (the key for a value
inside the range falls inside the plan's bounds, outside falls outside),
equivalence and selectivity tests against a real engine including the compound
ascending-prefix-descending-range shape, and the equivalence property test,
which already generated descending indexes and two-sided ranges and began
exercising this path the moment the planner stopped refusing it. Multikey
descending indexes use one bound, exactly as ascending ones do — the multikey
rule is about the data, not the direction.

---

## 🟡 The "no C toolchain" property has not held since M2 — now enforced

**Claimed.** ADR-001 chose redb over RocksDB and ADR-016 chose `rust_crypto`
over `aws_lc_rs` to keep the build free of a native toolchain. This register
repeated that as a live property, and the `local-embeddings` gating below cites
it as a reason.

**Actually.** `kimmy-vector` depends on `reqwest` with `rustls-tls`,
**non-optionally**, for the remote embedding providers — so
`reqwest → hyper-rustls → rustls → ring` has been in every default build since
M2. `ring` ships C and assembly and builds with `cc`.

**How it was found.** Planning TLS, by running `cargo tree -i ring` instead of
trusting this document. Two milestones of a stated property being false is
exactly the drift this register exists to catch, and it did not catch it — a
claim was recorded once and never re-checked against the build.

**Decided.** Accept the cost and correct the record, rather than gating
`reqwest` behind a feature. The individual choices in ADR-001 and ADR-016 were
still right; only the claim about the whole build was wrong. Recorded 🔴 rather
than 🟢 because what closes it is not code — it is *checking*, and there is no
mechanism that would catch the next such drift.

**The rule that replaces it.** Do not add a *second* native crypto stack.
`ring` is already paid for; `aws-lc-rs` would add CMake for the same primitives.
That is what selected the TLS provider in [ADR-039](decisions.md).

**Closed as far as it can be.** `scripts/check-native-deps.sh` runs in CI and
fails when the default build gains a package matching a native-toolchain
indicator — `cc`, `cmake`, `bindgen`, `pkg-config`, `*-sys`, `*-src` — that is
not on `scripts/allowed-native-deps.txt`. The allowlist currently holds one
entry, `cc`, with the reason beside it.

Downgraded from 🔴 to 🟡 rather than 🟢 because the *claim* was wrong for two
milestones and nothing brought it back to true; what changed is that the next
such drift now fails a build instead of sitting in prose. Adding native code is
still allowed — it just has to be a deliberate line in a diff.

**Worth noting about the check itself:** its first version exited 1 for the
wrong reason. With `set -e`, an allowlist holding only comments made `grep`
return non-zero and killed the script *before it printed anything* — a passing
failure, which is precisely the class of bug this register exists to catch. It
was found by running the failure path rather than only the happy one.

---

## 🟡 Local embeddings are feature-gated, not the default

**Planned.** `fastembed` local ONNX as the zero-config default provider.

**Built.** Behind a `local-embeddings` cargo feature, off by default.

**Why.** `fastembed`'s dependencies default to native ONNX Runtime *and*
OpenSSL; kimmydb's `default-features = false` plus its rustls variants keep
`local-embeddings` off OpenSSL, but ONNX Runtime alone still roughly triples
the image. Raised and agreed before building.

**One of the original reasons no longer holds.** This was justified partly by
preserving a pure-Rust build, which the entry above shows was already untrue
when it was written. The decision still stands on the other reason: ONNX Runtime
is hundreds of megabytes of native binaries and a separate runtime, which is a
different order of cost from a crate that builds some C with `cc`. Downgraded
from 🟢 to 🟡 because the stated rationale was partly wrong, not the outcome.

**Consequence.** Out of the box, embedding needs a remote provider or
client-supplied vectors. `--features local-embeddings` restores it.

---

## 🟢 Unique indexes are single-node only by default

Uniqueness is a global invariant and provably not maintainable without
coordination. `local` enforcement is the default; `coordinated` is reserved and
refused until M4. Raised and agreed. See [ADR-020](decisions.md).

---

## 🟢 Bulk insert exists (was a deferral the register never wrote down)

**Was.** `POST /docs` took one document per request, so loading N documents
cost N durable commits. Carried as known debt since M1 and named in the M8
plan — but, found while closing it, **the register never held an entry for
it**. The handoff's debt table pointed at a 🟡 in this file that was not here.
Recorded now on the way out, because the gap in the register is the more
useful lesson: a debt tracked only in a document that gets rewritten each
branch is a debt that can quietly stop being tracked.

**Now.** `POST /v1/db/{db}/coll/{coll}/bulk` takes an array and writes it in
one transaction, capped at 1000 documents ([ADR-048](decisions.md)). A document
inside a batch of 1000 costs about 1/175th of one inserted alone — 291
documents/sec becoming ~51,300 — because the durable commit was very nearly the
whole cost, which is what M8 task 3's flat concurrent-writer curve predicted.

**Consequence.** Bulk insert is atomic and *says* it is atomic, which is a
stronger promise than `update` and `delete` make. That asymmetry is now a
documented part of the surface rather than an accident: see the row below.

---

## 🟢 A renewed certificate no longer needs a restart (was a 🟡 deferral since M5)

**Was.** TLS certificates were read once, before the socket was bound
([ADR-039](decisions.md)), so rotating one meant restarting the node.

**Now.** SIGHUP, or a change to either file noticed within 60 seconds, swaps
the certificate on a running node ([ADR-049](decisions.md)). Both triggers
exist because neither covers both deployments: there is no convenient way to
signal PID 1 of a Kubernetes pod, and a poll alone leaves an operator who has
just replaced a file waiting out the interval.

**Almost none of this was new machinery.** `axum-server` already held the
certificate behind a handle the acceptor reads per handshake and already
exposed a reload; what was missing was something to call it. The branch is
therefore about triggers, and the ADR is mostly about why there are two.

**The startup rule and the reload rule now differ, on purpose.** A bad
certificate at startup is still fatal — there is nothing to fall back to. A bad
certificate at reload is refused and the one already serving stays, because
there is. Verified on a live node: a truncated certificate and a
certificate-without-its-key each left the node serving and healthy, counted a
failure, and the following trigger completed the rotation.

**To close, still open:** a failed reload is visible as
`kimmy_tls_reloads_total{outcome="failed"}`, but a certificate **nobody ever
tried to rotate** reports nothing, because no reload was attempted. That wants
`kimmy_tls_cert_expiry_seconds` parsed from `notAfter` — the metric actually
worth alerting on. Left out here because it needs `x509-parser` as a new
runtime dependency, and a branch about triggers should not also be a branch
about dependencies. See the row below.

---

## 🟢 SRV discovery resolves (was a 🟡 deferral since M4)

**Was.** `dns-srv:` parsed and was tested, and then returned an error when
asked to resolve. The standard library resolves *names*, not record types, and
SRV's whole purpose is the port inside the record — so this needed a resolver
crate, and the open question was never difficulty but which dependency.

**Now.** `hickory-resolver`, with `default-features = false` and exactly
`system-config` + `tokio` ([ADR-050](decisions.md)). The feature list is the
decision: every transport beyond plain DNS — DoT, DoH, QUIC, h3 — and DNSSEC
each ship a `-ring` and an `-aws-lc-rs` flavour, and the aws-lc-rs ones would
add CMake for primitives `ring` already provides. `check-native-deps.sh` still
reports `cc` alone, and the default build still has no `aws-lc-rs` and no
`openssl` — checked, not asserted, since the last prose claim about this was
false for two milestones before anyone noticed.

**Verified on two live nodes on ports 7911 and 7922**, neither the 7900
default, seeded only by `dns-srv:` against a real DNS server. That arrangement
is the point: with both on the default port, an implementation that resolved
the names and ignored the ports would have looked identical.

**Found while building it:** the resolver reports an empty answer as an
**error**, and the discovery loop warns on every error once per tick. A name
with no SRV records yet is what a cluster looks like before its first node
registers — so the obvious mapping would have logged a warning every few
seconds forever while nothing was wrong. `NoRecordsFound` is translated to an
empty set, with a test on it.

---

## 🟢 Webhook ownership follows the node, not the address (was a 🟡 deferral since M6)

**Was.** Rendezvous hashing took the `SocketAddr` SWIM publishes, so
re-addressing a node reshuffled its subscriptions. The register accepted that
as "the same disruption as that node leaving and another joining."

**That justification was wrong, and measuring it is what showed it.** Over
100,000 subscriptions across three members: a node genuinely leaving moves
**25.0%**, while re-addressing one node moves **50.8%** — twice as much,
because it is a departure and an arrival at once. The old address's share
scatters, then the new address claims a fresh share from everyone. For a node
that never went anywhere, which in Kubernetes is what a rescheduled pod is.

**Now.** The node id travels inside the SWIM identity foca already gossips, and
ownership hashes that ([ADR-051](decisions.md)). The id lives in the database
file, so it survives restarts and moves with a restore. Driven live: a node
moved from port 8203 to 8303 with the same data directory, and **all twelve
subscriptions kept their owner** while the cluster reformed and replication
continued.

**Found while building it — the M8 plan's expectation was wrong.** The plan
said a mixed-version cluster "produces duplicates, which at-least-once
tolerates". foca encodes identities with postcard, which is not
self-describing, so the added field is a wire break: a new node **rejects** an
old identity outright. A mixed-version cluster does not double-deliver, it
fails to form membership. That makes this a stop-the-cluster upgrade, like
ADR-040's, and it is recorded in [Operations](operations.md) beside it.

---

## 🟢 Tokens can be revoked (was 🟡 "not planned")

**Was.** Deleting a user, disabling one, or narrowing a role did nothing until
the token expired — up to an hour. The register listed rotating
`KIMMY_JWT_SECRET` as the only remedy, which logs out the entire cluster.

**Now.** The user record carries a token version and the token carries the one
it was issued under; a mismatch is a 401 ([ADR-052](decisions.md)). Deleting or
disabling a user needs no version at all — the absent or disabled record is the
refusal. Changing a password or grants bumps it.

**The grants half is the one that mattered.** Grants ride inside the token, so
a permission that was *taken away* kept working for the rest of the token's
hour. That was the actual exposure, rather than the untidiness of a deleted
account lingering.

**Verification is still a pure function.** `TokenIssuer::verify` does no I/O:
the version check lives in the `Auth` extractor, which already holds state, and
reads through a per-node cache that an oplog consumer keeps honest. Reading the
user record per request would have put a storage read on a path that had none.

**Found while building it — the consumer alone fails quietly.** The integration
tests build a router without spawning background tasks, and happily kept
honouring revoked tokens until the admin routes were changed to evict
synchronously as well. Correctness that depends on remembering to spawn a task
is the same shape as the M6 webhook bug. Now a single node is correct with no
background task, and a missing consumer delays *cluster-wide* revocation rather
than disabling revocation.

**Measured on two live nodes:** the node taking the change refuses immediately,
the other within about two seconds.

---

## 🟢 M8 closed with a mutation pass over the whole milestone diff

**227 mutants, 47 escapes, 32 closed.** `cargo-mutants --in-diff` over
everything M8 changed, run per crate so each mutant scores against a fast
relevant suite. Seventeen new tests killed 31; one restructuring removed
another by construction. The full account, including why the remaining 15 are
left alive, is in [Testing](testing.md).

**The M7 lesson held again: escapes cluster in new callers, not new logic.**
`backfill_from_entry` — task 5's addition — inherited the retry classification
written for the streaming path, and nothing exercised it. Forced one way a
permanent failure retries forever and the whole scan stalls on one document;
forced the other, a transient blip silently drops one. The fake provider could
only fail *retryably*, so neither direction was reachable.

**Worst coverage was `kimmy-core`: 8 escapes out of 9.** All of them in the
provider config added by task 6. The dialects were verified against documented
shapes with fixtures over in `kimmy-vector`, and that left the type beside them
— wire tags, default key variables, validation for Cohere and Gemini — with no
tests at all. It now scores 9 of 9.

**Two escapes were closed by changing the code rather than by adding a test.**
`should_reload` was extracted out of the certificate-reload loop so the
decision could be tested at all, and the `!` at its call site was removed by
inverting the condition — a mutant that cannot be written is better than one a
test has to chase.

**Four were proven equivalent rather than chased**, per the standing rule.
`hlc > held` → `>=` in `lag_behind_ms` contributes `wall_ms − wall_ms` = 0 when
the two are equal, which cannot change a `max()` that already defaults to 0;
and the node-id tiebreak in `win_addr_conflict` is *deliberately* arbitrary, so
flipping its direction preserves the only property that matters — that every
node computes the same answer.

---

## 🟢 SWIM membership is authenticated (was an open drift, found by driving a cluster)

**Was.** Only the TCP replication handshake verified `cluster_secret`;
`membership.rs` never referenced it. A node holding a *different* secret joined
a real cluster's SWIM member set. Replication rejected it correctly and it
could read nothing — so it looked contained.

**It was not contained.** Webhook ownership is rendezvous-hashed over the live
member set, so the impostor became an ownership candidate, won roughly
`1/(N+1)` of subscriptions, and delivered none of them. Measured on a
three-node cluster with twelve subscriptions: **eight delivered, four delivered
nothing**, with every real node believing it had correctly stood down. The same
failure shape as the M8 task-1 bug, reached from the other side.

**The realistic trigger is a rolling `cluster_secret` rotation**, not an
attacker — which is what makes it likely rather than theoretical.

**Now.** Every membership datagram carries `HMAC-SHA256(cluster_secret,
payload)` as a 32-byte prefix, verified in constant time before foca sees it
([ADR-053](decisions.md)). Rejections are counted and logged at powers of two,
so a misconfigured peer says so once rather than every probe interval.

**Found by driving a five-node cluster, not by the suite.** Every automated
test builds its cluster with one shared secret, so nothing ever presented a
wrong one. There is now an integration test that does.

**A wire break, and the third of its kind** — nodes must be upgraded together,
like ADR-040 and ADR-051. Recorded in [Operations](operations.md).

**Not fixed here: the datagrams are still readable.** Authentication was the
missing property and the one the failure needed; encryption needs a key
schedule, nonces and replay handling, and would not have changed the outcome.
Membership topology remains visible to anyone on the path — see the row in
[Security](security.md).

---

## 🟢 The HTTP reference lists every route again

**Was.** `docs/http-api.md` presents a table titled **Endpoints** that reads as
complete. It was missing **six of twenty-eight routes**: `aggregate`, `vector`
(configure), `vector_search`, `hybrid_search`, and both `webhooks` routes. Each
was documented on its own page, so nothing looked wrong — a reader of the API
reference simply could not learn they existed.

**Found the same way**, by reaching for `/vector_search` while driving a
cluster and not finding it in the reference.

**Now.** All twenty-eight are listed, each linking to its own page for detail.
And the claim is **checked rather than asserted**:
`every_route_is_in_the_http_reference` parses the router's own source and fails
naming any route absent from the document — the lesson M8 spent twelve tasks
relearning.

**Corrected while there:** the same document's coverage table said node-to-node
replication was "still plaintext", twenty lines above a section explaining that
replication runs over TLS always. It had been wrong since ADR-040.

---

## 🟢 A converged cluster stops re-syncing, and the lag gauge stops lying

**Was.** The version vector advances only when an oplog entry is appended, but
`behind` and `lag_behind_ms` both read it as "what I have seen". Two things a
node processes correctly append nothing: a document that **loses
last-writer-wins**, and an entry the sender holds but never ships — a
`UniqueViolation`, which is logged locally so it reaches change streams but is
excluded from `entries_for_peer` by design ([ADR-029](decisions.md)).

Either leaves a permanent hole, and `behind` then re-requests everything from
that point on every round, forever.

**The universal trigger is the bootstrap user.** Every node creates its own
`__users` collection and inserts `root` locally. Each peer's `root` insert
loses last-writer-wins on arrival — so **every cluster ever run** has had a
permanent hole from the moment it formed.

**Measured on an idle, fully converged three-node cluster:** 60 merge rounds in
20 seconds with no user data at all, each re-fetching and re-applying the same
entries. The re-sent range grows with everything written after the hole, so the
cost grows with the database. After the fix: **zero**.

**The visible symptom was the gauge.** After concurrent updates to one
document, `kimmy_replication_lag_seconds` pinned at **1204 seconds** on all
five nodes of a converged idle cluster and stayed there — clearing only when a
winning write from each origin finally advanced past the discarded stamps.
Operators are told to alert on this metric and that zero is the caught-up
steady state, so it was both a permanent false alarm and a real signal nobody
could distinguish from one.

The gauge stayed silent in the universal case only because `lag_behind_ms`
ignores an origin it has never seen — the "fifty-year lie" rule. So the loop
ran everywhere while the metric read zero.

**Now.** A second durable vector records what has been **processed**, and
`behind`/`lag` read that; the oplog-derived vector keeps its meaning — what
this node can *serve* — and is still what a peer receives
([ADR-054](decisions.md)).

**Found by driving a cluster, and only after fixing my own test.** The earlier
evaluation reported this area clean because its conflict test used `PUT`
without `?upsert=true` and therefore wrote nothing at all. A test that asserts
five nodes agree can pass because they agree on an error.

**Corrected during the work:** the first draft of ADR-054 claimed replicated
DDL was one of the unlogged paths. It is not — `apply_ddl` appends the
originating entry deliberately, to advance the vector. Reading the code rather
than trusting the draft is what found the real universal trigger.

---

## 🟢 A collection can be paged without `skip` (M9 task 5)

**Two decisions settled before code.** The token is **opaque**, following the
`ResumeToken` convention next door — a client treats it as a blob, so the
encoding can change without breaking anyone. And a cursor pages in **`_id`
order only**, because that is the order both access paths already produce.

**The implementation is smaller than the feature**, which is the point. A
cursor is the encoded document key of the page's last row, and nothing else.
`keyenc` is order-preserving, so byte order *is* `_id` order — "the next page"
becomes a range bound the storage engine already knows how to take. No new
comparison logic, no sorting, no server state, and portability between nodes
falls out because the token is a pure function of the `_id`.

The honest numbers, paging 1,000,000 documents at 100 per page: `skip` visits
~5×10⁹ documents, a cursor ~10⁶.

**Arbitrary sort keys were deliberately excluded**, and the reason is worth
keeping. A token *can* bound the start of a sorted scan — but index candidates
come back in document-key order (`scan_range_in` ends with `out.sort()`), so a
sorted page still materialises and sorts whatever remains. That is roughly 2×
better than `skip` rather than a fix, and shipping it would have promised
efficient sorted paging while delivering a constant factor. Making sorted
paging genuinely cheap needs index-ordered scans, which would also make every
sorted `find` cheaper — it is the obvious next thing, and it is not in M9.

**A design fault was found by writing the test.** The first draft returned
`nextCursor` only when a cursor had been *sent*, so the test had to invent a
magic first-page constant to start a walk — something no client could have
discovered. `nextCursor` is now offered whenever the page filled and the query
is one a cursor can continue, so a client's first request needs no cursor and
no flag. The test that needed a magic constant was the design review.

---

## 🟢 Partial indexes exist, and sparse falls out of them (M9 task 4)

**Two decisions settled before code.** Partial only — a sparse index is
`{field: {$exists: true}}`, which is where MongoDB has been steering for years,
so there is one mechanism rather than two overlapping ones. And the partial
filter language is **deliberately bounded**: `$exists: true`, equality, the four
comparisons against a literal, conjunction. Nothing else.

**The bound is the safety property, not a shortcut.** A partial index may answer
only a query provably contained by its filter, and general implication between
filters is not decidable — so a general language forces a best-effort
containment check whose mistakes return a *subset* with nothing to indicate it.
That is the multikey failure again, and it is the one this codebase is least
able to notice. Restricting the language makes containment a decision. The
refusal lands at index creation, where an operator can act on it, rather than at
query time where the symptom would be a plan that quietly stopped applying.

**Two things were verified rather than assumed**, both of which would have been
silent bugs:

- **`bson::Document` round-trips losslessly through the collection metadata's
  JSON**, as canonical Extended JSON — checked with a date and an integer above
  2^53 before choosing to store the filter as a document. The standing rule is
  that a type crossing a format boundary needs a *chosen* representation, and
  `NodeId` has cost a replication outage by inheriting one.
- **A comparison never matches an absent field**, because `condition_matches`
  evaluates over resolved values that are empty when the path is missing. That
  is what makes `$gt`/`$lt` safe to treat as proving existence. The exception is
  **`{a: null}`, which matches an explicit null *and* a missing field** — so it
  contributes nothing to containment. Answering it from a presence-filtered
  index would drop exactly the documents it is meant to find.

**`impl Eq for Bson`** exists in `bson` despite the `f64`, which is what lets
`IndexMeta` keep its derives with a `Document` inside. Checked, because the
obvious assumption was the opposite.

---

## 🟢 `update` and `delete` use the planner (was a 🟡 raised one branch earlier)

**Raised while building `find_and_modify`, fixed here.** `exec::update` and
`exec::delete` collected their targets with `for_each_doc` — a straight
collection scan — so **an index never sped up a filtered update or delete**,
however selective the filter was. Both now go through `collect_matching`, the
same helper `find` uses, which brings the index plan, the `$in` union with its
per-document deduplication, and the multikey both-bounds re-check with them.

Measured on 200 documents, ten of which match:

| | Documents examined |
|---|---|
| Before | 200 |
| After, index applies | 10 |
| After, no index | 200 (unchanged, and it must be) |

**`explain` came with it**, on both routes, mirroring `find`. That is what
turns "an index applies here now" from a sentence into something a test
asserts and an operator can check — the standing lesson from ADR-016, where a
claim nothing verified stayed false for two milestones.

**"Mirroring `find`" was true of the output shape only, and not of the
behaviour — until [ADR-131](decisions.md).** `explain: true` on `update` and
`delete` still performed the write it described; `find`'s `explain` never
writes anything, because `find` never does. A `multi: true` `delete` with
`explain: true` deleted every document in the collection, which a 2026-09
test round found. ADR-131 closes the gap by having `update` and `delete`
run the same read-only scan `find` uses when `explain: true` is set, so the
sentence above is now true of the behaviour as well as the shape.

**A second, quieter bug went with it.** `update` counted `modified` by
incrementing per target rather than reading the write's own answer, so a
document deleted between the read pass and the write was still reported as
modified. It now counts `WriteOutcome::modified`. `delete` already did the
equivalent, which is why only one of the two was wrong.

**What deliberately did not change:** both still apply document by document and
can stop partway. That is the atomicity limitation recorded below, and it is a
separate question from which access path finds the targets.

---

## 🟢 `findAndModify` exists (M9 task 3)

**Three decisions settled before code**, and the second is the substance.

**One `/find_and_modify` route** carrying Mongo's flags, rather than three
`find_one_and_*` routes or an option on `/update`: every existing route is named
for a server operation, and `findAndModify` is the server command all three
driver methods map onto — which matters for the first-party clients M10 builds.

**The match happens inside the write transaction.** `update` collects targets in
a read pass and writes them one at a time, so two callers claiming the same job
both succeed. redb has a single writer, so a match found *inside* the write
cannot be taken between the match and the commit: atomic by construction, with
no retry loop and no way to report "nothing matched" while something did. The
cost is that the writer is held for the match; an unindexed filter over a large
collection blocks every other write for the length of the scan.

**Sort is supported**, so FIFO job queues work — which is most of why the
operation exists. It materialises every match inside the transaction to do it.

**`MAX_CANDIDATES` bounds the damage those two combine into.** Ten thousand,
matching `find`'s `MAX_LIMIT` and the ~8 ms scan it was chosen from — as a
**refusal**, not a truncation, because choosing from a prefix would return a
document the sort did not pick and no caller could tell.

**The crate boundary held.** `kimmy-query` is a dev-only dependency of
`kimmy-storage` on purpose, so filtering, ordering and update operators could
not move into the engine. They arrive as `ModifySpec` — pure functions over
documents that the engine calls inside its transaction — which is the same shape
as the guard `delete_guarded` took for TTL, one step further.

---

## 🟢 Documents can expire (M9 task 2)

**Three decisions were settled before any code**, and each is recorded where it
is enforced rather than only here.

**The trigger is a TTL index**, not a collection setting or a magic document
field, because the pass has to *find* expired documents every tick: a collection
scan is ~8 s per pass at ten million documents whether or not anything expired,
against ~1.66 µs per candidate through an index range scan. The index is both
the policy and the mechanism.

**One node expires a given collection**, by rendezvous hashing over live
members — the webhook ownership machinery, reused. Every node expiring
independently is convergent but produces N deletes per document, of which N-1
are superseded entries that still cost oplog, replication and change-stream
bandwidth. The cost is that expiry stalls for a collection whose owner is
partitioned; TTL is best-effort by nature and that was judged the better trade.
Since ADR-201 the candidates are the members known to hold the collection's TTL
index and able to expire, and one owner holds only once their blocks have
settled: for about one sync interval after a TTL index is created, while a
member's sync contacts fail and SWIM keeps it up, and for every collection past
the 256 a block lists, more than one holder deletes the same document.

**An expiry is an ordinary `OpKind::Delete`.** A dedicated op kind would be a
**stop-the-cluster upgrade**: `op_kind_from_tag` (`codec.rs`) rejects an unknown
tag as *corruption*, so an old node would treat a new node's expiry as a corrupt
oplog rather than tolerating it — the same class as ADR-040 and ADR-051. The
audit value did not justify it, and MongoDB does not distinguish either.

**Two things came out of building it.**

**The obvious middle path on the third decision was a data-loss bug.** Marking
an expiry by putting a payload in the delete's body looks harmless, and
`apply_remote` branches on exactly that: a delete carrying a body is decoded as
a **live document**. Every "marked" expiry would have resurrected itself on
every node. Found by reading the apply path before offering the option, not
after taking it.

**The scan and the delete cannot share a transaction**, so a document refreshed
in between — a session heartbeat, which is the main reason to have a TTL at
all — would be deleted while live. `delete_guarded` re-reads inside the write
transaction and declines. The ordinary delete shares that body rather than
having a second one beside it, for the same reason `insert` and `insert_many`
share `insert_in_txn`.

**`kimmy_ttl_expired_total` was added** so "one document, one delete" is
measured rather than asserted: the cluster harness sums it across three nodes
and requires exactly 1, once the members' blocks have settled and the document
has reached all three before it falls due. Correctness alone cannot distinguish
the two designs, because N deletes converge. It is the settled state's
property; the windows above read high by their duplicates (ADR-201).

---

## 🟢 The pipeline can derive (was the largest gap against MongoDB)

**M9 task 1.** Expressions were a field path or a literal, so a pipeline could
filter, group and join but could not *compute*. `kimmy-query/src/expr.rs` is now
a recursive tree over the agreed operator list — arithmetic, strings,
conditionals, comparison, boolean and date parts — plugged into `$project`,
`$group` keys, accumulator arguments and the new `$addFields`/`$set` and
`$replaceRoot` stages.

**Three things came out of building it that were not in the plan.**

**A latent `$sum` bug, found by reading the code the decision touched.**
`finish()` carried an `all_int` flag and a comment citing ADR-002 about not
losing precision above 2^53 — while accumulating in `f64` and casting back, which
loses precision above 2^53. A sum of `2^53 + 1` and `1` returned
`9007199254740992`. Fixed by accumulating in `i64` and widening only on a double
operand or an overflow; both the unit test and a pipeline-level test pin it.
**The comment was right and the code was wrong, and nothing failed when they
disagreed** — the same shape as the "no C toolchain" claim (ADR-016).

**A deliberate behaviour change.** A document-valued expression now *computes*
its values, so `{$group: {_id: {c: "$city"}}}` groups by city. Previously that
was a constant document and **every input landed in one bucket** — a wrong answer
rather than a refusal. `$literal` is the escape hatch and exists because the rule
requires one: without it there is no way to produce the string `"$city"`.

**`$literal` was not on the agreed list** and was added anyway, because the list
is incomplete without it. Noted rather than slipped in.

**Deliberately excluded**, and recorded in the table below: arrays and sets,
variable binding (`$$ROOT`, `$map`, `$filter`, `$reduce`, `$let`), and type
conversion. `$$`-prefixed strings are **refused** rather than parsed as a field
named `$ROOT`, which would silently evaluate to null.

---

## 🟢 The client story — settled on 2026-08-12 by ADR-055

**Raised and postponed on 2026-08-11, decided on 2026-08-12.** The protocol is
the HTTP/JSON and WebSocket API KimmyDB already serves, promoted to a
specified and versioned contract with first-party clients for Rust, Python and
Go. The MongoDB wire protocol, gRPC and GraphQL are all rejected as
client-facing protocols. M10 is the milestone that carries it out.

**The framing in the original entry was wrong, and worth preserving as the
lesson.** It read "there is no wire protocol", which conceded a premise that
was never true — HTTP framing, Extended JSON v2 encoding, bearer-token
authentication, a typed error envelope and WebSocket streaming are a complete
protocol, and `kimmy-cli` is 464 lines of working client against it. What was
actually missing was that **nothing specified, versioned or tested it**. That
is a documentation gap wearing an architecture gap's clothes, and describing it
correctly is what made the decision small. Full reasoning, including why each
alternative was rejected, is in [ADR-055](decisions.md).

**Left open on purpose:** a narrow, read-mostly wire shim presenting as a
*standalone* server, purely so Compass and `mongosh` can inspect a database.
Not rejected — a smaller, separate decision, to be made after M10.

---

## 🟢 The protocol is specified, and the specification is checked (M10 task 1)

**Was.** The protocol existed and nothing wrote it down. `docs/http-api.md` said
so itself: "a *reference*, not yet a *specification* — nothing here is
versioned or machine-checked against the routes, so it can drift."

**Now.** `docs/openapi.yaml`, hand-written, with `crates/kimmy-api/tests/openapi.rs`
as the gate. The approach was the task's reserved decision and the maintainer
chose hand-written over generated; the reasoning, including why generation is
weaker *here* specifically, is [ADR-056](decisions.md).

**The test checks two different things**, because a specification can be wrong
two ways. Inventory — every registered route is described and every described
operation is registered — and behaviour: every documented operation is driven
against a real server and its response validated against the declared schema.
It ends by asserting every documented operation was exercised, so an entry
nothing executes cannot be added.

**Three findings, all from the behavioural half:**

- **`PUT /docs/{id}` returned booleans where every sibling route returns
  counts.** `{"matched": true, "modified": true}` against `/update`'s
  `{"matched": 3, "modified": 2}` — one field name carrying two types on one
  protocol, because the route serialized `WriteOutcome`'s three bools straight
  to the wire. Nothing had stated the type, so nothing disagreed, and the route
  had **no integration test at all**. `docs/handoff.md` described it as
  `{"matched": 0}`, which was wrong in a way nothing could contradict.
  Normalized to counts by decision — the cheapest possible moment, since no
  client exists yet and nothing in-tree reads the fields. `upserted` stays a
  boolean because it genuinely is one, and the route now has a test naming both
  behaviours.
- **`GET /v1/users` returns names, not user objects.** The specification's
  first draft said objects, written from the handler's shape rather than the
  store's return type. Caught on the first run.
- **The M8 inventory test had a hole.** `every_route_is_in_the_http_reference`
  matched `.route("` at the start of a line, which skips the three
  registrations rustfmt breaks across lines — `/docs/{id}`, `/docs/{id}/vectors`
  and `/vector`. It had been green while never checking the busiest route on
  the API. There is now one scanner, in the new test, and it checks the prose
  reference as well.

**The pattern is the milestone's own thesis, one task in:** every claim that
mattered and had no mechanism behind it was false. The two documents describing
this protocol both described it wrongly, and it took driving it to notice.

---

## 🟢 The error codes are a closed set, and say what to do about them (M10 task 2)

**Was.** Codes were `&'static str` literals written at call sites across five
modules. Nothing enumerated them, so both documents that tried to list them
were wrong, and nothing said what a client should *do* about any of them.

**Now.** `ErrorCode` is an enum; the wire string and the retry class both come
from exhaustive matches on it, so a new code does not compile until both are
answered. The specification carries the full set and the class of each, checked
against the enum by the contract test. [ADR-057](decisions.md) has the
reasoning, including why the retry class is three-valued.

**`no` / `wait` / `elsewhere`, not a boolean**, because every node accepts
writes and holds a full copy — so "ask a different node" is a real answer, and
the right one for `internal`, `misconfigured` and `snapshot`, which are
conditions of the node rather than of the request. A boolean would tell a
client that `internal` is retryable and have it retry the machine that just
failed.

**The class travels in the envelope**, so a client that acts on `retry` handles
a code released after it was written. That is what has to be true for "adding a
code" to be additive under task 3's compatibility policy.

**Two omissions found while enumerating**, both of the kind that only a list
compared against the code can find:

- **`no_vectors` was in neither document.** A 409 returned when searching a
  collection whose vectors were never ingested — deliberately a refusal rather
  than an empty result, because an empty result is indistinguishable from
  "nothing matched", which is how a `byo` collection can look like it works
  while returning nothing forever. It is in `vectors.rs`, and both lists had
  been written by reading `error.rs`.
- **422 was documented in the prose reference and specified nowhere.** A body
  that is valid JSON of the wrong shape is a different failure from a body that
  is not JSON, and seventeen operations can return it. All seventeen now
  declare it.

**And four more, every one of them found by driving a real node** rather than by
the suite — which had passed the whole time:

- **Sixteen routes were outside the taxonomy.** Axum's body rejection is bare
  text with no code, and the M5 mapping that fixes it is only reached by a
  handler taking `Result<Json<T>, JsonRejection>`. **One handler of nineteen
  did.** Every other typed body answered `422 text/plain`. The mapping now
  lives in an extractor — `json::JsonBody<T>` — which cannot be used without
  it. The conformance test had exercised a wrong-shaped body only against
  `/bulk`, the one route that was right.
- **`/watch` refused non-upgrade requests with no envelope at all**, for the
  same reason and with the same fix. It was the single refusal on the API a
  client could not branch on.
- **The specification said the OpenAI provider's tag was `openai`.** It is
  **`open_ai`** — `openai` is the display name from `ProviderConfig::name()`,
  which is what the spec was written from. `docs/vectors.md` had it right all
  along, and the project had already been caught by this exact distinction once
  before.
- **`no` is not a string in YAML 1.1.** `enum: [no, wait, elsewhere]` reads as
  `[False, "wait", "elsewhere"]` in PyYAML while Rust's reader gives the
  string, so **two readers of the specification disagreed about a value on the
  wire**. Quoted now, with the reason beside it. This is the whole argument for
  the live drive being a second, independently written reader: nothing inside
  the Rust test could have seen it.

---

## 🟢 `/v1` has a written promise, and a node says what it can do (M10 task 3)

**Was.** The path said `v1` and nothing said what that meant. No document
stated what could change under a client, and **nothing exposed a version over
HTTP at all** — the build version was in the startup log and in the MCP
handshake, so a client could not ask what it was talking to.

**Now.** [Compatibility](compatibility.md) is the policy: `/v1` does not break,
additive changes ship in it, anything breaking mints `/v2` served alongside for
a stated window. `GET /v1/version` reports the protocol, the build, the node
that answered, and a **capability list**. [ADR-058](decisions.md) has the
reasoning, including why date-versioned requests were rejected.

**Capabilities rather than a version number**, because nodes are upgraded one
at a time and a client that fails over between nodes can reach an older node
right after a newer one. A number answers "can I use this feature" only if the client also carries
a table mapping versions to features — the table this replaces, and the table
that goes stale in every client independently. `Capability` is an enum, checked
against the specification like the error codes.

**Four claims became mechanism**, which is what separates this from the last
time a compatibility property lived in prose:

- Every versioned route is under `/v1/`, and the prefix agrees with the
  server's reported protocol *and* the specification's `info.version`.
- The advertised capability set is exactly the documented one, and every
  capability has an explanation rather than only a name.
- **No response schema forbids unknown properties.** Without this, "a new
  response field is additive" is false for any client that validates — it would
  break on the next field added, silently, and only for them.
- The default build must *not* advertise `local-embeddings`, which is what
  proves the list is answered per build rather than asserted.

**Two things stay prose, and are marked as such**: the six-month `/v2` window,
which is a promise about calendar time, and "changing what a route means is
breaking", which nothing that reads shapes can detect.

---

## 🟢 A token can be refreshed without re-sending credentials (M10 task 4)

**Was.** `/v1/auth/login` was the only way to get a token, and tokens expire —
so a client library's only options were to hold the password and re-send it
every hour, or to hand every application an hourly outage.

**Now.** `POST /v1/auth/refresh` exchanges a valid token for a fresh one.
**Sliding re-issue, not a second credential**: nothing new to store, no second
lifetime to reason about, nothing kept server-side.
[ADR-059](decisions.md) has the reasoning, including why a stored, rotating
refresh token fits a leaderless store badly — rotation is a compare-and-set on
a replicated record, and two concurrent rotations resolve by last-writer-wins,
discarding a credential a client is holding.

**The security half is a property of the route's shape.** Refresh takes the
`Auth` extractor, so the token goes through the same ADR-052 check every route
applies and a revoked session is refused *before the handler runs*. That is the
difference between "cannot launder a revocation" and "does not, as long as
nobody deletes a line".

**Three things it deliberately does not do**, each written down rather than
discovered later:

- **It does not recall the old token**, which keeps working until it expires. A
  stateless token cannot be recalled; ending a session early is what the
  version bump is for.
- **It does not survive a grant change.** Grants live in the token, so changing
  them bumps the version and refresh is refused along with everything else —
  the cost of grants being carried rather than looked up.
- **It offers no grace for an expired token**, so `exp` means one thing on
  every route. A client idle past the lifetime logs in again, which is a thing
  a library may ask of an application where doing it hourly is not.

**Login and refresh both report `expiresIn`**, so a client schedules renewal
without decoding a token it is told to treat as opaque. An added response field
is additive under the policy written one task earlier, which is the first time
that promise was spent.

---

## 🟢 A client can discover the cluster (M10 task 5)

**Was.** A client was handed one address and could not learn the others. It
could not fail over, and the one capability a MongoDB driver's SDAM would have
given free was missing — while being *easier* here, because every node accepts
writes and there is no primary to find.

**Now.** `GET /v1/topology`. **Addresses** come from a replicated registry each
node writes itself into; **liveness** comes from SWIM. [ADR-060](decisions.md)
has the reasoning.

**Reading addresses from SWIM was not available.** `Member` carries the
*gossip* address and is postcard-encoded, so adding a client address to it is a
stop-the-cluster upgrade — the fourth in three milestones — and would put
client-facing configuration inside the cluster's internal wire. Deriving a
client address from a gossip address is a guess that breaks on separate
interfaces, TLS termination and container networking.

**Both known traps were inherited deliberately rather than met by accident:**

- `Members` holds **peers only**, so the answering node is added explicitly. A
  list derived from membership alone would tell a client the cluster does not
  include the node it is talking to — the shape of the bug that silently
  undelivered every clustered webhook.
- The member set must contain **only authenticated peers** (ADR-053), and that
  invariant now protects more than ownership: an unauthenticated peer in the
  set would be advertised to clients as a node to send credentials to.

**Verified on real nodes, not only in-process.** A cluster-harness test boots
three nodes and requires every one to list all three as `live` with its real
address — including a node whose seed list never named it, which only
replication can explain — then checks a token from one node works at every
advertised address, then kills a node and requires it to be reported `unknown`
rather than vanishing. The in-process tests prove the assembly; only the
harness proves the assembled thing, which is the distinction M8 task 1 was
built on.

**`status` is `live` or `unknown`, never `down`**, because a node whose gossip
is partitioned while its HTTP works is a real state here and hiding it removes
an option exactly when a client wants one.

---

## 🟡 A decommissioned node stays in the topology

**Raised 2026-08-13, with M10 task 5.** A node's registry record outlives the
node: a machine that is removed from the cluster keeps appearing in
`/v1/topology` as `unknown` forever.

**Not solvable by age.** Records are written at startup and only when their
content changes — deliberately, so an idle cluster does not append to the oplog
every tick — so a record's age measures uptime, and collecting old ones would
delete the longest-running healthy nodes first.

**The workaround needs no new surface**, which is why it is a 🟡 rather than a
task: the registry is an ordinary collection, so removing a decommissioned node
is deleting its document. An explicit route belongs with whatever operational
tooling comes after M10, not inside the client protocol.

**Documents that have to say this, kept in step (2026-08-27):** this entry,
ADR-060's "what is not solved", and `openapi.yaml`'s `Node.status` — which
until 2026-08-27 described `unknown` accurately but said nothing about it
being permanent for a decommissioned node, the one fact a client writing
failover logic needs. The sweep that found the `modified` drift flagged it;
it now says so.

---

## 🟢 Cursors are a protocol promise, and the promise is tested (M10 task 6)

**Was.** M9 built cursors and documented them well, but as *engine* behaviour.
The wire contract carried three claims nothing checked — node portability,
never-repeat-never-miss, and what a full page means — and the specification
said nothing at all about page size.

**Now.** The specification carries the contract a client may rely on, and the
three claims are checked.

**Node portability is verified on real nodes**, which is the one that mattered.
It was argued from the design — a token is a pure function of the `_id`, so any
node computes the same bound — and inherited from change-stream resume tokens,
which *had* been verified on a cluster. A cluster-harness test now walks a
collection changing node on every page and requires the walk to see every
document exactly once, in order. The protocol tells clients to fail over between
nodes ([ADR-060](decisions.md)); paging that broke when they did would be a data
bug reached by following the protocol's own advice.

**Two silent behaviours were specified nowhere**, and both are the kind a
client author discovers in production:

- **A `find` with no `limit` returns 100 documents, not all of them.** The
  prose reference said so; the machine-readable specification a client is
  generated from did not, so a generated client had no way to know. A caller
  treating an unlimited `find` as "the collection" processes a prefix and is
  told nothing. `count` has no cap, and is the honest source for a total.
- **A `limit` over 10,000 is clamped rather than refused.** The request
  succeeds and returns less than was asked for.

**And one that is a real trap:** a final page that is exactly full still
carries a token, because the server cannot know it is the last without looking
further, and looking further is work the caller did not ask for. A client must
end its walk on a short or empty page, not on a token no longer being offered.
Now stated in both documents and tested.

**One property is documented rather than enforced, deliberately.** A token
encodes a position, not a query: sending it with a different filter resumes
that filter after the same key, and the server does not check that the token
came from the query it is used with. Enforcing it would mean putting the query
in the token, which would make it large, node-specific in spirit, and a place
for a client to depend on structure it is told to treat as opaque.

---

## 🟢 Client-facing throughput is measured (M10 task 7)

**Was.** Every figure in [Benchmarks](benchmarks.md) was taken at the storage
engine, so JSON and Extended JSON conversion, per-request token verification,
HTTP framing, TLS and concurrent clients were all outside the published
numbers. There was **no honest answer to "what throughput can a client
expect"** — and that file's retracted-figure note is what happened the last
time one was quoted anyway.

**Now.** `cargo bench -p kimmyd --bench http` spawns the **shipped binary** and
drives it with concurrent clients over a real socket, plaintext and TLS, reads
and writes. Recorded rather than gated, like every benchmark here.

**Four findings**, all of which needed the socket to be visible:

- **TLS is close to free** — within noise at one client, about 10% at
  thirty-two. Whatever the reason to terminate TLS elsewhere, throughput is not
  it.
- **The protocol costs about 0.1 ms per request.** A point read, end to end
  through HTTP, token verification, storage and Extended JSON, has a p50 of
  0.09 ms. That is the number "what does the API cost" was missing.
- **Reads scale with clients (8,001/s → 70,660/s) and writes do not**
  (143/s → 602/s), with p99 rising from 10 ms to 246 ms. redb has one writer;
  concurrency queues rather than parallelizes. The engine benchmarks said this;
  the socket confirms a client experiences it as tail latency.
- **`count` is a collection scan** — 30 requests a second over 10,000
  documents, and it barely scales. A client polling a count asks the server to
  read everything, every time.

---

## 🟢 A write no longer costs twice as much through the daemon as at the engine (was a 🟡 "explained, not yet fixed")

**Raised 2026-08-14 by M10 task 7. Explained 2026-08-15 by M11 task 1. Fixed
by ADR-125, after the cluster form of it was measured.** A
single insert was **7.0 ms** over HTTP against **~3.4 ms** for the same insert
at the engine on the same machine, and the cause was recorded as unknown
because a cause that has not been measured is not a cause.

**The cause.** The daemon spends **two durable commits** on an insert where the
engine spends one. The second is the embedding worker's: `EmbeddingWorker::run`
records its oplog position after *every* entry, including entries it skips in
collections with no vector configuration, and `put_consumer_position` is its own
write transaction and its own fsync. redb has a single writer, so that commit is
a queue position in front of the next write — which is why the penalty was fixed
per request rather than per document: a request waits behind at most one
in-flight commit however many documents it carried.

**Measured, on a node, through `kimmy_commits`** — added for this and now on
`/metrics`: 200 inserts cost **2.00 commits each** as shipped and **1.00** with
the worker not started, at 156/s against 226/s. The HTTP benchmark's `insert
one` cell goes **54 → 236 req/s** (p50 11.00 → 4.05 ms). The webhook
dispatcher, the other named candidate, is **not** implicated: it wakes on a
two-second tick, and removing it changes nothing. The third candidate — fsync
on a runtime worker thread — cannot explain a gap present at one client, where
the runtime has nothing else to schedule; whether it costs anything under
concurrency is unmeasured.

**The larger finding is the amplification behind the batch API.** The client
waits behind one commit, but the worker commits once per *document*: 4,000
documents in 40 bulk requests took 0.39 s and left the node committing for
another **12.3 s**, 4,041 commits in total. Bulk exists so that 100 documents
cost one fsync instead of 100; the worker pays the 100 anyway, deferred. This
holds on every node whether or not any collection uses vectors.

**Was 🟡 because it was explained and not fixed.** The fix — coalescing a
consumer's position writes — trades a crash replaying a few idempotent entries
for an fsync per write, which changes the oplog-consumer contract and was
**reserved for a decision**. It was not to become "record only when there was
work to do": a position that advances only on work is killed by retention.

**Now.** The decision was forced by the cluster form of the same cost,
measured on a three-member cluster running 0.20.0: a 1,000-document bulk
converged on every member in 3–5 s and then every member, the writer
included, committed at a steady ~18/s for about 75 s — one checkpoint per
replicated entry, on top of the one-transaction sync batch of ADR-119. The
worker now holds its position beside its batches and writes it by deadline
(ADR-125): with a batch, at stream end, before a reconfiguration's backfill,
or after at most one second — and the deadline is checked per entry as well
as on the idle timer, so it holds during a drain, not only once the stream
goes quiet. A burst the worker has nothing to do with is one position write
however many entries it holds; a lone entry's position lands within about a
second; a steady trickle costs at most one checkpoint a second. A restart
re-processes up to a second of the stream, which idempotent embedding makes
a handful of reads. The measured numbers in [Benchmarks](benchmarks.md) are
left as taken, with a note.

**Pinned by tests rather than by this entry.**
`kimmy-storage`'s `one_insert_is_one_commit` still fails if the engine's own
cost changes, and `commits_are_counted_at_one_chokepoint` fails if a new
write path stops being counted. `kimmy-vector`'s
`a_burst_of_writes_the_worker_skips_costs_one_position_write_not_one_each`
fails if the worker goes back to one commit per entry;
`a_lone_skipped_entrys_position_is_recorded_within_the_position_wait` and
`a_held_position_is_checkpointed_during_a_long_drain_not_only_after_it` fail
if holding turns into never writing, on a quiet stream or during a backlog;
`a_burst_of_skipped_entries_does_not_delay_the_embeddable_document_behind_it`
fails if the held position ever delays an embed.

---

## 🟢 There is a Rust client, and the CLI is its first consumer (M10 task 8)

**Was.** KimmyDB had a specified protocol and nobody to speak it. `kimmy-cli`
hand-rolled every HTTP call — building URLs, reading statuses, deciding what an
error meant — which meant every one of those decisions existed once, in a tool,
where no other client could benefit from it being right.

**Now.** `kimmy-client`, and the CLI is a consumer of it: nothing in
`kimmy-cli` builds a URL or reads a status code any more.

**It depends on no `kimmy-*` crate, and a test keeps it that way.** That is the
property that makes it useful as a check rather than only as a convenience: it
sees exactly what the Python and Go clients will see, so it cannot quietly rely
on something the specification never promised.

**What it does, and each of them is a server promise from an earlier task:**
holds a token and refreshes it before expiry using `expiresIn` (task 4); fails
over between nodes discovered from `/v1/topology` (task 5); pages with cursors,
ending the walk on an empty page rather than a missing token (task 6); returns
typed errors carrying the retry class (task 2); and resumes change streams from
the last token seen, which is safe only because tokens are portable (M4 and
task 6).

**Retries are conservative on purpose.** A read moves to another node on
`elsewhere`; **a write does not**, because `elsewhere` means *this node* did not
answer, not that the work did not happen — and no status distinguishes an
insert that failed before the commit from one that failed after it. Callers who
know their request is idempotent say so.

**Three things the conversion found**, which is exactly why the roadmap made
the CLI the first consumer:

- **`Client::request` took a `reqwest::Method`**, so every consumer had to
  depend on `reqwest` to name a verb — the HTTP stack in the public API, where
  changing it would be a breaking change for everyone. The crate has its own
  `Method` now.
- **Login did not fail over.** It only tried the first endpoint, so a client
  handed a list whose first address was dead could not authenticate at all —
  the one failure that makes every other endpoint useless. Found by a test that
  put a dead address in front of a live one.
- **The CLI could not create a collection.** On a fresh database the first
  `insert` fails with "collection not found" and the tool offered nowhere to go
  but `curl`. It has `create-collection` now, and `watch` and `topology` while
  there.

---

## 🟢 There is a Python client (M10 task 9)

**Now.** `clients/python`, package `kimmydb`, synchronous, on `httpx` and
`websockets` — both chosen because each has a sync *and* an async API behind
nearly the same surface, so "sync first" costs nothing later. The stdlib was
considered and rejected for one measured reason: `urllib` opens a connection
per request, and against a ~0.1 ms request a handshake per call would dominate
everything the client does.

**It shares no code with the Rust client**, which is the point. Two independent
readers of one specification make a disagreement between them mean something.
The test suites are deliberately the same scenario list.

**The surface is Python, not a translation.** Iteration where a Python caller
expects it, `documents()` for the shape most people actually want, exceptions
rather than returned errors, and `.code` as a plain string rather than an enum
— because codes are additive and an enum would make an unfamiliar one an error
in itself.

**One thing had to fight the idiom.** A change stream connects when it is
asked for, not on the first read. Python's natural shape is a lazy generator,
which would open the socket at the first `next()` — so anything written between
`watch()` and that read would be missed, silently. Found by a test that wrote a
document immediately after opening a stream and then waited for it forever.

**CI runs it** against a real `kimmyd`, like every other client test here: a
mocked server would only assert what the client already believes.

---

## 🟢 A dropped collection now ends the streams watching it (was a 🟡, one day old)

**Was.** A change stream whose collection was dropped received no event, no
close and no error: it waited for changes to something that no longer existed.
And because ids are derived from `(database, name)` ([ADR-031](decisions.md)),
a collection recreated under the same name has the *same id* — so the stream
would silently resume delivering for it, bridging two different collections
with nothing in between. The stall was the visible half; the bridge was the
dangerous one.

**Now.** `InvalidateReason::CollectionDropped`, decided in storage rather than
at the HTTP edge, because storage is where the other two reasons live and where
`finished` is set — an in-process consumer of `Engine::watch` would otherwise
keep a stream it believes is live. **Scoped deliberately**: only a stream
watching *that* collection ends. A `Cluster` or `Database` stream keeps going,
and a test says so, because ending those would take the embedding worker down
with the first dropped collection anywhere.

**Fixing it exposed a second defect that had been invisible.** A replicated
schema change was appended to the receiving node's oplog but **never
published**, while a replicated *document* was — so a drop ended its own
node's watchers immediately and left every other node's waiting for an
unrelated write to wake them. Change streams filter schema entries out, so
"delivered late" and "not delivered" had looked the same for as long as the
asymmetry existed. It stopped looking the same the moment a drop became
something a stream cares about.

**The cluster harness is what found it**, and nothing else could have: a single
node applies its own drop directly, so every in-process test passed. This is
the third time that harness has caught a cluster behaviour that every
transport-free test agreed was fine.

**One representation fixed while there.** The invalidate reason was rendered
onto the wire with `{:?}` — a `Debug` derive, so renaming a variant would have
silently renamed a value clients branch on. It has an `as_str` now, with the
two existing names kept exactly as `Debug` produced them, so nothing already on
the wire changed. That is the same invariant `NodeId` and `CollectionId` each
cost a replication outage to learn.

**Both clients assert the new behaviour**, and the specification documents all
three reasons with what a client should do about each.

**And a third defect, older than both.** Because ids are derived from
`(database, name)`, a collection recreated under the same name reuses its id —
so the oplog still held the dead incarnation's entries and streams still
matched them. `from_start` on a healthy recreated collection replayed a dead
collection's documents and then invalidated immediately, never showing the live
data. A stream now never reads across a drop, and a resume token from before
one is **refused** rather than moved forward silently: the gap between that
token and this collection's first event is exactly what a client must not be
left unaware of.

**All three were found by asking a running node rather than reading the code.**
The first came from a client test that hung; the second from the cluster
harness; the third from a probe written to check a claim in a pull request
description, which turned out to describe behaviour the server did not have.

---

## 🟢 There is a Go client (M10 task 10)

**Now.** `clients/go`, package `kimmydb`, import path
`github.com/titusai-io/kimmydb/clients/go/kimmydb`. **One dependency**, and it
is the WebSocket framing: Go's `net/http` pools connections, so the argument
that ruled out Python's standard library does not apply.

**`coder/websocket` rather than `gorilla/websocket`**, for a reason specific to
this design rather than a preference: it handshakes through an ordinary
`*http.Client`, so a change stream inherits the same client, TLS configuration,
proxy and timeouts as every other request. `gorilla` dials with its own
`Dialer`, which is two configurations that can drift — the split this project
has been bitten by before.

**Idioms, not a translation.** Paging and streaming are range-over-function
iterators, so the error is the second loop variable rather than something to
remember to check; everything takes a `context.Context`, including the change
stream, and cancelling it is how a caller stops watching. `Code` is a plain
string rather than a constant set, for the same reason it is in Python — codes
are additive, and an unfamiliar one must not be an error in itself.

**Three clients now pass the same scenario list**, written three times against
one specification, sharing no code. That is the arrangement task 11 was waiting
for: the conformance suite becomes a matter of running one set of scenarios
three ways rather than inventing them.

**It found nothing new**, which the roadmap predicted: Go was placed third
because it is the least likely to surface a protocol gap the other two missed.
That prediction holding is itself worth recording — the specification and the
two earlier clients had already taken the surprises.

---

## 🟢 Three clients are held to one set of scenarios (M10 task 11)

**Was.** Three clients passed matching scenarios because they were *written* to
match. Nothing enforced it. The drift would have been found by a user.

**Now.** `clients/conformance`: one declared scenario list with the
observations a correct client must produce, a small driver per client, and a
runner that starts a fresh node per scenario and compares. Sixteen scenarios,
three clients, forty-eight runs.

**Two checks, not one.** Coverage — every driver must implement every declared
scenario — and behaviour, which is the half a per-language suite cannot do:
three suites can each have a `failover` test and disagree about what failover
means.

**A driver reports; it never judges.** Three clients that each decided whether
they had passed would be three opinions rather than one oracle and three
answers.

**Verified by breaking a client on purpose.** The Python driver made to stop
one page early produced `documents_seen: expected 250, observed 200` while the
other two passed. A suite that has never gone red is a suite nobody has tested.

---

## 🟢 Collection creation is not idempotent, and the specification said it was

**Found by the conformance suite's first full run**, indirectly: the runner
reused its work directory, so a second run started a node on the first run's
data and every client failed to create a collection that already existed. The
runner bug was real and is fixed — but the error message was the finding.

**`POST /v1/db/{db}/collections` returns `409 conflict` when the collection
exists.** It always has: `create_collection_inner` returns `CollectionExists`.
`docs/openapi.yaml` had said "Created, or already present — creation is
idempotent" since M10 task 1, and both the Python and Go clients repeated the
claim in a comment.

**Nothing caught it because nothing ever created a collection twice.** Every
test in the repository — the contract test, three client suites, every drive
script — creates each collection exactly once. The specification's coverage
assertion checks that every *operation* is exercised, not every documented
*outcome*, so a false sentence about a second call sat unchallenged.

**Now**: the specification says what happens, both clients say it correctly,
the contract test creates a collection twice, and it is a conformance scenario.
Four places, because the claim was in four places.

---

## 🟢 One application, written three times, and run (M10 task 12)

**Now.** `examples/shelf` — a small library catalogue in Rust, Python and Go.
It uses what KimmyDB exists for rather than what every database has: bulk
insert in one commit, cursor paging, an aggregation, semantic search over
client-supplied vectors, and a change stream watching the collection while it
is written to.

**They run in CI**, against a real node, all three in sequence — so the second
and third exercise the "already stocked" path and re-runnability is checked
rather than assumed. An example nobody runs rots into a document that used to
be true.

**The embedding is a toy and says so**: a deterministic bag-of-words hash, the
same algorithm in all three languages, so the pipeline is real without an API
key or a model download. All three produce identical scores, which is a
pleasant way to notice that nothing language-specific leaks into the protocol.

**Why an application rather than three snippets.** The deferred decision that
became M10 named *running KimmyDB on something real* as the trigger for judging
whether the client direction was right. A snippet that inserts one document
does not test that; something that has to find, page and react does.

---

## 🟢 The M10 server-side mutation pass is done (was a 🟡)

**Narrowed on 2026-08-14.** M10 task 12 called for a mutation pass over the
milestone diff and covered `kimmy-client` only, leaving 90 mutants in
`kimmy-api`, `kimmy-storage` and `kimmy-auth` unclassified. The original run was
misconfigured — every mutant re-ran all three crates' suites at a parallelism
that pushed each past the timeout, producing 3 caught and 15 timeouts out of 47
before being abandoned.

The scope splits **76 / 12 / 2**, which sums to exactly the 90 recorded.

| Crate | | |
|---|---|---|
| `kimmy-auth` | ✅ 2 caught | Both first read as misses and **both were scoping artefacts** — see below |
| `kimmy-storage` | ✅ 10 caught, 2 unviable | One real gap: `InvalidateReason::as_str` |
| `kimmy-api` | ✅ 76 tested | 36 caught, 32 unviable, **8 missed** on the first clean run; 6 were real and are fixed, 2 are artefacts |

**`kimmy-api`'s eight misses sorted into three different categories**, which is
the result worth keeping — "missed" is not one thing.

**Category 1, a genuine gap: `capabilities()` could return `vec![]`.** The
contract test compared the wire against *the same function that produced it*,
then asserted `!served.contains("local-embeddings")` — and both hold for an
empty list. A node advertising **no capabilities at all** passed every check.
Since [ADR-058](decisions.md) makes capabilities the thing clients branch on
*instead of* a version number, a node that silently claims to support nothing
is the exact failure the mechanism exists to prevent. The unconditionally
present capabilities are now named and required, and the fixture is asserted
non-empty so the test cannot go vacuous again.

**Category 2, covered only by an `#[ignore]`d test: the four `topology.rs`
mutants.** The cluster harness does catch them — three real nodes, `count == 3`,
exactly one `self` — but harness tests are `#[ignore]`, so they are invisible
to `cargo test --workspace` *and* to every mutation pass. **A mutation run sees
only the tests that run by default**, which means anything whose only coverage
is the harness reads as uncovered forever.

**And a real gap was hiding inside that category.** `register`'s docstring
claims it is *"idempotent, and silent when nothing changed — a node that
restarts twice an hour should not append to a log every other node then
replicates."* **Nothing tested it, and the harness structurally cannot**: it
starts each node once and never restarts one on an unchanged address. The
registry is replicated, so a spurious rewrite is an oplog entry every peer then
carries. Two in-process tests now cover it — `register` is entirely local, and
only the *replication* half ever needed real nodes.

**Category 3, a cross-crate artefact: the two `render` mutants.** `render` is
never called in `kimmy-api`'s own suite, because the contract test checks the
`101` handshake and never reads a frame. It is driven by the Rust, Python and
Go client suites and by the conformance runner. Confirmed by re-running with
`-p kimmy-client` in scope, where both die. Classified, not chased.

**The verification was run twice on purpose.** The first widened-scope run was
confounded — the test files were edited while it was in flight, so it could not
separate "the wider scope caught it" from "the new tests caught it". The clean
re-run at the natural `-p kimmy-api` scope reports **25 caught, 5 unviable, 2
missed**, which is what establishes that the six are closed where it matters
rather than only under a scope nobody uses.

**The `kimmy-storage` finding is the one that mattered.**
`InvalidateReason::as_str` could return `""` or `"xyzzy"` with nothing failing.
That method exists *precisely* so a variant rename cannot silently rename a
value clients branch on — and the strings were pinned only downstream, in the
three client suites, the cluster harness and the conformance scenarios, and
only for `CollectionDropped`. `ConsumerLagged` and `ResumeTokenExpired` were
held by prose in `docs/openapi.yaml` and by nothing that fails. They are pinned
now in the crate that chooses them.

**And a methodological finding worth more than either.** Both `kimmy-auth`
misses were caught once `-p kimmy-api` joined the test scope: `ttl_secs` is
asserted in the consumer's suite, not the owner's. **Per-crate scoping — M10's
own documented lesson, and the thing that makes these runs twenty minutes
instead of nine hours — systematically hides cross-crate killers.** A miss in a
crate whose surface is consumed by another may only mean the test lives one
crate up. Verify with a widened scope before believing a gap is real. A local
test was still added, because a crate's public accessor should not depend on a
consumer to pin it.

**Contention had to be learned twice.** Running the `kimmy-api` pass beside an
ordinary `cargo test --workspace` stretched that suite from ~2 minutes past 10.
It does not only ruin the mutation run — it ruins whatever shares the machine.
On an idle box the same 76 mutants finished in 31 minutes with **zero
timeouts**, against the original run's 15 timeouts out of 47. Run these alone.

---

## 🟢 The client's `retry: wait` path is tested — and was broken (was a 🟡)

**Closed on 2026-08-14, and the untested branch turned out to be wrong.** The
🟡 recorded a missing test. Writing it found that `Client::send` did not do
what the comment directly above it said, which is the failure mode this project
keeps meeting: a claim with nothing that fails when it stops being true.

The comment read *"The same node, after the delay it named."* The code slept
and then `break`, and that `break` left the inner `loop` — advancing the outer
`for endpoint`. So `wait` moved to the **next node**, exactly like `elsewhere`
and only slower; with a single endpoint it slept and then returned the error,
so the wait bought a delayed failure and nothing else. That is precisely the
outcome the three-valued taxonomy (ADR-057) exists to prevent: `wait` means
*this* node will serve the request shortly, so failing over abandons the one
node that said how long to wait.

`wait` now retries the same endpoint, **bounded to one wait per endpoint**, and
a node that refuses twice is left for the next one.

**Four tests, and the second endpoint is what makes three of them tests at
all.** With one node, "gave up" and "failed over and found nowhere to go"
produce the same error, so the mutation pass could rewrite the guards either
way unnoticed. Adding a second stub separated them — including the sharpest
case, an **unsafe write** that must not be repeated to a peer that might commit
it a second time. All nine mutants in the changed region are now caught, from
zero.

The harness is `Stalling` in `crates/kimmy-client/tests/client.rs`: a stub that
answers `429` a fixed number of times and counts its hits. It is not
`kimmy_api::router` because a real node's rate limiter bounds *login*, so no
arrangement of one makes an ordinary request answer `rate_limited` on demand —
which is also why this path has no live drive, and the conformance suite's 48
runs stand as the regression instead.

The rest of the residue is classified in [Testing](testing.md): reconnect
backoff arithmetic that needs fault injection to reach, and a handful of
provably equivalent mutants.

---

## 🟡 Sharding is deferred until there is experience

**Raised and explicitly postponed on 2026-08-11**, after the surface was
compared against MongoDB's. Not dropped: a decision the maintainer wants to
make from operational experience rather than from a comparison table. **A
future session should not re-open it unasked.**

Every node holds a full copy, so capacity is bounded by one machine and write
throughput by one redb writer — ~300 documents/sec single-write, ~51,300/sec
batched ([Benchmarks](benchmarks.md)).
**Replicated-not-partitioned is the current position and is considered
correct for now.** Partitioning would be a milestone-sized architectural change
and arguably against the leaderless simplicity that makes the rest of the
design work.

**To close.** Run KimmyDB on something real for a while, then decide. Recorded
here so that the absence of a decision is visible as a decision.

---

## 🟡 Not yet implemented, and known

| Gap | Consequence | Milestone |
|---|---|---|
| Client certificates (mTLS) | Server TLS authenticates the *server* to clients; clients still authenticate with a bearer token only | not planned |
| No certificate expiry metric | A failed reload is counted, but a certificate nobody ever tried to rotate reports nothing. `kimmy_tls_cert_expiry_seconds` needs `x509-parser` as a new runtime dependency (pure Rust — not a second crypto stack, so `check-native-deps.sh` would still pass) | not scheduled |
| Rate limiting beyond login | Only `/v1/auth/login` is limited. Every other route is unbounded — see the entry below | M5 |
| Per-session revocation | Revocation is per user — all of that user's tokens or none. Killing one session while leaving another needs a per-token deny-list, which fails open when an entry has not reached the node handling the request | not planned |
| Multi-document atomicity | Uneven, on purpose. **Bulk insert is atomic** — one transaction, all or nothing ([ADR-048](decisions.md)). `update` and `delete` with `multi: true` are **atomic per chunk** of `storage.multi_chunk_docs` documents (default 1,000): each chunk is one transaction, the writer is released between chunks, and a failure in a later chunk leaves the earlier ones committed — so a `multi` can stop partway, at a chunk boundary, and a concurrent reader can see the state between two chunks ([ADR-086](decisions.md)). An `aggregate` ending in `$merge` or `$out` is **atomic per chunk** of `storage.multi_chunk_docs`, not atomic overall; a later failure is `500 partially_applied` ([ADR-255](decisions.md)). Nothing spans two requests. The full table is [What each operation guarantees](compatibility.md#what-each-operation-guarantees) | by design |
| Benchmarks | The vector index, the write path, batched writes, concurrent writers and the planner are measured ([Benchmarks](benchmarks.md)), against a recorded baseline that is advisory rather than gating | M8 |
| No published protocol specification | The HTTP/WebSocket API is the client contract ([ADR-055](decisions.md)) but nothing specifies or versions it, so every client is hand-written and nothing fails when a route drifts | **M10 task 1** |
| No token refresh | `/v1/auth/login` is the only way to obtain a token and it expires. A long-running client has no option but to re-send credentials, which no driver should ask of an application | **M10 task 4** |
| Clients cannot discover the cluster | SRV discovery serves *nodes finding each other*. A client is given one address and has no way to learn the others or fail over — the one thing a MongoDB driver's SDAM would have provided free | **M10 task 5** |
| Client-facing throughput is unmeasured | Every figure in [Benchmarks](benchmarks.md) is taken at the storage engine in a release build. Nothing measures the socket: JSON and Extended JSON conversion, token verification per request, TLS, and concurrent HTTP clients are all outside the numbers. The single end-to-end figure (500 documents, 0.16 s bulk against 11.6 s individually) came from a **debug** node and is a ratio, not a rate | **M10 task 7** |

---

## 🟢 `find` by `_id` uses the primary key (was a 🟡 since M8)

Found while measuring latency-histogram buckets (ADR-046): `{_id: 500}`
through `find` was a full collection scan — ~7 ms over 10k documents — because
the planner consults *secondary* indexes only. The primary key is not in its
candidate set. `GET /v1/db/{db}/coll/{coll}/docs/{id}` is the O(1) path and
runs p50 ≈ 250 µs on the same data.

**Consequence.** Correct but slow, the register's favourite shape. Any client
that filters on `_id` through `find` — including via the MCP `find` tool,
where an agent has no reason to know a second route is the fast one — paid a
scan.

**Closed on 2026-08-14.** `plan::choose_primary_key` resolves an `_id` equality
or `$in` straight into document keys, which is the same candidate shape an
index scan produces — so the executor's existing "re-apply the full filter to
every candidate" rule carries over untouched. Measured on a release build, 10k
documents, before and after on the same data:

| | `find({_id})` p50 | examined | strategy | unindexed scan (control) |
|---|---|---|---|---|
| before | 7.328 ms | 10,000 | `collectionScan` | 7.242 ms |
| after | **0.540 ms** | **1** | `idLookup` | 7.065 ms |

**13.6× faster, and the control is unchanged** — which is what says the gain is
this path rather than a warmer machine. The remaining 1.77× against
`GET /docs/{id}` (0.306 ms) is real work `find` still does: parse a filter,
plan, re-apply the filter, wrap the result.

**`update`, `delete` and `count` inherit it**, because M9's #60 made all three
go through `collect_matching`. A targeted write on `_id` stops costing a scan
too, and a test asserts it rather than leaving it implied.

**The trap, and why the conversion is not decoration.** A stored document key
is `keyenc::encode(DocId::try_from_bson(id).to_bson())`, and that conversion
**normalizes `Int32` into `Int64`**. Encoding the filter's raw `Bson` instead
would build a different key for `{_id: 5}` depending on how the JSON parsed,
match nothing, and report a stored document as absent — a candidate set that is
*too narrow*, the one error the planner's safety rule forbids. Routing every
value through the same function the write path uses makes probe and stored key
agree by construction.

**And why a value it refuses falls back rather than being dropped.**
`try_from_bson` rejects `Double`, a `Decimal128` NaN or infinity, and null (a
finite `Decimal128` is an id since 0.51.0, normalized as the write path
normalizes it, so it probes its own key). That is not merely
unhelpful: filter equality is cross-type *within* the numeric group, so
`{_id: 5.0}` genuinely matches a document stored under `Int64(5)`. Probing only
the values that normalize would lose it silently, so a single unusable value
abandons the fast path for the whole filter. There is a test that inserts under
an integer key, queries with a double, and requires both `collectionScan` *and*
the document.

**Deliberately not included:** ranges on `_id` (`$gt`, `$lt`). The documents
table is ordered by encoded key and `keyenc` is order-preserving, so a range
scan is available and would be a real further win — but it is a different shape
of work from a set of probes, and saying so is cheaper than a wrong answer. An
`_id` inside an `$or` is not a lookup either, for the reason `extract` already
encodes: a disjunction constrains nothing that must universally hold.

**Built.** A token bucket per key, on `/v1/auth/login`, keyed on the client
address. Closes the 🔴 that made a password guessable at network speed.

**Deliberately not more than that.** On login a limit is a *security* control:
the route is unauthenticated by necessity, and every attempt runs a full
Argon2id verification — including for a user that does not exist, since
equalising that is what stops timing from revealing whether one does. At the
configured work factor an unthrottled endpoint hands an anonymous caller ~19 MB
and milliseconds of CPU per request.

Everywhere else a limit would be a *capacity* control, and a capacity number
picked without a measurement is a guess of exactly the kind M5's benchmarks
exist to remove. Agreed with the maintainer: build the mechanism
route-agnostic, apply it
where it is a security property, and let the benchmark work decide the rest.

**To close.** `kimmy_api::Limiter` takes an arbitrary key and knows nothing
about login, so another route is a field on `RateLimits`, a config knob, and a
`check_at` call — in the handler when the key depends on the body, or in a
`tower` layer when it is just the caller.

---

## 🟡 Per-username login limiting is off by default

`login_per_user` is implemented and defaults to `0`, which disables it.

**Why it exists.** It is the only defence against a brute force spread across
many source addresses, which per-address limiting cannot see.

**Why it is off.** It introduces a lockout: anyone who can reach the endpoint
can spend a *named* user's budget and keep the legitimate holder out for the
rest of the window. Enabling it trades a remote-guessing risk for a
denial-of-service one, and which of those matters more is a property of a
deployment, not something a default should assume. Turning it on is one config
value, and the behaviour is tested either way.

---

## 🟡 A shared egress address shares a login budget

Per-address limiting keys on the peer address, so callers behind one NAT or one
egress gateway draw on one budget. An address that is over its budget is refused
**even with correct credentials** — the check has to precede authentication or
it would not prevent the Argon2 work it exists to prevent.

**Consequence.** On a shared egress, one client guessing passwords can lock out
its neighbours for the rest of the window. Raise `login_per_ip`, or set
`trusted_proxy_header` so the limiter sees the real client.

**Not closed by** trusting a forwarded header by default — that is client-
supplied data, so trusting it unasked would let anyone defeat the limit by
varying a header, which is worse than having no limiter, because it would look
like one was working.

---

## 🟢 An HNSW build could orphan a tenth of a collection (was a 🟡 "flaky test")

**2026-08-15. The recall test was not flaky. It was correctly reporting silent
data loss, and the first attempt at a fix would have hidden it.**

`recall_against_exact_search_is_high` failed CI at **0.865** against a `>= 0.90`
bar, on a pull request whose diff could not reach `kimmy-vector`. The obvious
reading — a randomised structure makes a hard threshold unreliable — was wrong,
and acting on it would have been the worst available outcome.

**What was actually happening.** Over 1,500 builds the distribution is
**bimodal**: median 0.995, and about **one build in 250** collapsing as low as
**0.545**. In a collapsed build, 19 of 20 queries degrade together — a global
property, not one hard query. Probing every stored vector with *its own exact
value* found the cause: a healthy build fails to self-retrieve ~2 of 400 points,
while a bad one fails **40 to 96 — 10% to 24% of the collection**. Those
documents were unreachable from the graph's entry point, so **no search at any
`k` could ever return them**, until something happened to rebuild the index.

**Everything else was eliminated by measurement, not argument:**

| Candidate | Verdict |
|---|---|
| SIMD divergence between machines | `anndists` builds without `simdeez_f`; scalar path everywhere |
| Core count / rayon scheduling | rayon is only in `parallel_insert`/`parallel_search`; this code calls the sequential ones |
| Misconfigured graph | `Hnsw::new` argument order checked against the crate source |
| Unusually tall graph | failures occur at the **modal** top level, not rare ones |
| Poor connectivity (`keep_pruned`) | improves the bulk (median 0.990 → 1.000), leaves failures untouched |
| Too-narrow search (`ef`) | helps then **plateaus**: 5/800 at ef=50, 2/800 at ef=100, 2/800 at ef=200 |

The `ef` plateau is the tell: more exploration recovers hard-to-reach points but
cannot cross into a disconnected component.

**The fix is at build time, where the defect is.** `HnswIndex::build` asks a
sample of the stored vectors to retrieve themselves and rebuilds a graph that
cannot. Draws are independent, so the failure rate falls off geometrically.
Measured over 1,500 builds with the check in place: **minimum recall 0.9600,
nothing below 0.95, zero failures**, against a floor of 0.5350 before. It never
fails the build — a poor index still answers, with a warning, because taking
vector search down over a quality problem would be worse than serving it.

**Both constants are sized from measured distributions**, because two earlier
attempts at this were wrong for exactly the reason this register keeps
recording — a number chosen without knowing the shape of what it bounds:

- The **sample** is 128, not 32. At 32 the catastrophic builds were caught but
  *mild* orphaning of a few percent slipped through: detection is `1-0.97^n`,
  62% at 32 and 98% at 128.
- The **trigger** is 3 sampled misses, not "any miss". A healthy graph
  legitimately misses ~2 of 400 (median 3, p99 9), so retrying on any miss at
  all rebuilt most collections twice for nothing — **a 3× build-cost regression
  that no recall measurement could see**, since every rebuild is fine and only
  the wasted work differs. The measured cost at 3 is one rebuild for **11.2%**
  of builds, ~1.11× overall.

**The rejected fix is worth recording.** The first attempt averaged recall over
three graphs. It would have smeared a data-loss bug into an acceptable-looking
statistic — and, because a mean of three draws three chances at a bad graph, it
would have failed CI *more* often, not less (~1 in 300 → ~1 in 100). Its
supporting measurement was real but irrelevant: it sampled the bulk of the
distribution and never observed the rare mode that actually breaks the test.

**The test is restored unchanged.** Fixing the defect made the original
assertion honest rather than lenient, which is the outcome to prefer whenever a
test looks flaky: ask what it is reporting before making it quieter.

**Operational note.** The fix prevents new bad builds; it does not repair one
already cached in a running node or persisted as a snapshot. See
[Operations](operations.md) — a collection whose vector search looks
incomplete should have its index rebuilt.

---

## 🟢 Closed

**Reindexing is `POST /vector` again — and the old escape hatch never worked.**
The register carried "changing model or dimension needs a
disable-with-`drop_vectors` and re-enable, which backfills from the oplog."
The second half of that sentence was **false, and had always been false**: the
embedding worker's backfill was its first-ever run starting from the
beginning of the oplog, and a worker whose position has ever advanced is past
old entries forever. Enabling embedding on a collection that already held
documents embedded *nothing* — on any node whose worker had previously run —
and re-enabling after a drop embedded nothing either. A claim in this
register, recorded once and never re-checked against the code: the
native-toolchain lesson, again.

Now the worker treats every `ConfigureVectors` oplog entry as a reindex
trigger: it scans the **collection** — the documents are the durable source;
the oplog may have collected their entries — and re-embeds what the
configuration demands. Idempotency is layered: per document, the HLC
staleness check; per scan, a fingerprint of the configuration written only
after the scan completes, because a configuration change is invisible to
per-document HLCs (configurations do not touch documents). A crash mid-scan
replays the entry; a replay after completion costs a scan and no embedding.
Dimension changes are now legal in place for server-embedded collections —
both search paths already skip width-mismatched records, so old vectors are
invisible while the backfill replaces them — and still refused for `byo`,
whose vectors the server can never regenerate.

**Also found and fixed on the way:** the worker's provider cache had no
eviction, so a collection reconfigured to a new model would have kept
embedding through the *old* provider for the life of the process. The cache
now stores the configuration each provider was built from and rebuilds on
mismatch.

**No webhook was ever delivered in any clustered deployment — found by the
cluster harness on its first run.** The live set SWIM maintains contains
*peers only*: it is populated by foca's `MemberUp` notifications, which never
fire for the node holding it. Rendezvous ownership computed an owner over
that set — so `owner == me` was false on every node, for every subscription,
and every node stood down. Three real nodes, gossip formed, webhook
registered, document inserted: zero deliveries. Single-node worked (an empty
set means "own everything"), which is why the whole M6 suite, every mutation
run, and every live single-node drive passed while ADR-045's central claim —
"when the owner dies, another takes over" — described machinery that had
never once delivered in a cluster.

Fixed in `ownership::owns`: the candidate set is the live peers **plus this
node**, which also dissolves the empty-set special case. The trade, stated:
a node SWIM has declared dead still considers itself a candidate, so a
flapping node can deliver alongside its replacement — a duplicate, which
at-least-once already promises, where the alternative was silence.
`peer_only_views_still_elect_exactly_one_owner` now models what production
actually looks like; the original unit tests all hand-built member sets that
included the owner, which is precisely how the assumption survived.

Two lessons, both already in the register in other clothes: a unit test that
hand-builds its input can encode an assumption the real feed violates — the
fixture lesson again — and a feature verified only in the topology where its
hard path cannot occur has not been verified. The harness exists so the
second one stops recurring.

**The three findings from the M6 code review.** Recorded 2026-08-10, closed in
the M7 warm-up branch:

- **Webhook events carried empty `database` and `collection` fields.**
  `render_without_document` emitted both as `""`, always — for the whole of M6,
  with every test passing, because every test asserted on fields that were
  right and none looked at these two. They are now filled from the
  subscription, the delivery test asserts them **on the wire** rather than on
  `render`'s output, and the docs show them. The lesson is the fixture one
  again, in a new shape: a payload assertion that lists what must be present
  says nothing about what else is being sent.
- **The egress check and the dial resolved DNS separately.**
  `EgressPolicy::check` resolved and checked every address — and then `reqwest`
  resolved *again* to connect, so a rebinding attacker with a zero TTL could
  pass the check and flip the record before the dial. The documented rule
  ("checked before each delivery") was true; it just checked addresses nobody
  was obliged to dial. Closed by `CheckedResolver`: the delivery client's own
  DNS resolver runs `permits_addrs` on what it resolves, so the approved
  addresses are, by construction, the dialled ones. The pre-delivery `check`
  stays — it is what refuses literal addresses, which never reach a resolver.
  Found on the way: the client was built with `unwrap_or_default()`, whose
  fallback is a default client that follows redirects and resolves unchecked —
  a build failure would have silently shed both egress protections. Now the
  dispatcher refuses to start without its client, loudly.
- **Backoff state outlived its subscription.** Failure state was only cleared
  by a successful delivery, which a removed subscription can never have. The
  map is now pruned against the registry each pass.

**The webhook "saturation" risk did not exist, and the real one was its
opposite.** M6 task notes and the roadmap's open questions both asked for a
"per-node delivery cap, so a webhook on a hot collection cannot saturate a
node's outbound connections". That risk was never reachable. `dispatch_once`
delivered inside a `for` loop with one `.await` per subscription, so the node
had **at most one HTTP request in flight at any moment**, no matter how many
subscriptions existed or how hot the collection was. A bound of one cannot be
exceeded, so a cap would have capped nothing.

The premise came from reasoning about the design as described — "the dispatcher
is an oplog consumer that dials out for each owned subscription" — rather than
from the loop as written. Nothing in the code contradicted it out loud, and the
serial `.await` is one character of syntax, so it survived three branches and a
plan review.

What the serial loop *did* cause is the inverse failure, and a worse one: one
endpoint that stopped answering held the entire pass for the full ten-second
`DELIVERY_TIMEOUT`, delaying **every subscription queued behind it in the loop**.
That is exactly the cross-subscription interference the per-subscription
`Backoff` was built to prevent, reappearing one layer up — and it means a
webhook the operator does not control decides when the ones they do control
fire. Backoff hid how bad it was, because a repeatedly-failing endpoint is
skipped after its first failure; the lasting damage is from an endpoint that is
*slow* rather than dead, which never backs off and pays the timeout every pass.

Both are now addressed by the same change: deliveries run concurrently under a
semaphore of `webhooks.max_concurrent_deliveries` (default 8). Concurrency
removes the head-of-line blocking; the bound makes the original request true
rather than vacuous, since there is now something that could saturate. See
[ADR-045](decisions.md) and `a_slow_endpoint_does_not_hold_up_another_subscription`.

**The lesson worth keeping:** a risk asserted in a plan is a hypothesis about
the code, not a fact about it. This one was written down three times and
reviewed each time without anyone reading the loop. Before building a mitigation,
confirm the failure it mitigates can actually occur — the check costs one
reading and would have reframed the whole task.

**Backup and restore.** The only answer was a cold file copy, which meant
stopping the node — and copying `kimmy.redb` from a running one captures a torn
file. Now `GET /v1/admin/backup` takes a consistent snapshot inside a read
transaction while the node serves, and `kimmyd restore --from` writes it into a
fresh data directory. [ADR-041](decisions.md). The residual sharp edge is
inherent: a backup carries the node's identity, so restoring one onto two nodes
gives them the same id.

**TLS between nodes.** Replication frames were plaintext; `cluster_secret`
authenticated peers without hiding what they exchanged. Now TLS, always on,
with the handshake bound to the secret through the TLS exporter rather than to
a certificate — so there is no PKI to run and a man-in-the-middle cannot relay
the handshake. [ADR-040](decisions.md). The residual limit is unchanged and
inherent: a node's identity is still only "holds the cluster secret".

**Collection ids above `i64::MAX` broke replication.** A live bug, not a
deferral, and the most serious thing found since the collection-id fix itself.
Ids are derived by hashing, so they use the whole `u64` range; BSON has no
unsigned 64-bit type; and `CollectionId` used a derived `Serialize`. Any id in
the upper half — **about 48% of collection names** — could not be encoded, so
every oplog entry naming that collection was unsendable and the collection
never replicated. The write succeeded locally; the peer logged one
`malformed frame` warning per round.

Found by running three containers, not by the suite, which used a single
collection name that happens to hash low. Fixed by giving `CollectionId` one
fixed representation (bit-cast to `i64`), matching what `NodeId` already needed
for the same class of bug. On-disk format untouched — ids are persisted by the
hand-rolled codec, not serde. [ADR-031](decisions.md).

**SWIM was silently degraded under the shipped container defaults.** Not a code
bug: `cluster.bind` defaults to a wildcard, and the node correctly refuses to
advertise one, falling back to loopback with a warning ([ADR-037](decisions.md)).
But `docker-compose.yml` — the documented way to run a cluster — never set a
per-node bind, so all three nodes advertised `127.0.0.1` and gossip never
formed. Replication still converged via discovery, which is what made it look
fine. Compose now pins a subnet and a per-node address; Kubernetes uses the
downward API. Verified: both survivors now declare a killed node down within
17 ms of each other, where before nothing was ever declared down.

**TLS for clients.** Was 📋 M5 and the reason "terminate at a proxy" appeared in
every deployment note: tokens and passwords crossed the wire in plaintext
otherwise, including the bootstrap login that sets the first password. The
listener now terminates TLS itself — `axum-server` over `rustls`, on the `ring`
provider already in the build. Set `server.tls.cert_file` and
`server.tls.key_file`. [ADR-039](decisions.md). A proxy is still a fine
deployment; it is no longer the only one. **Node-to-node replication is still
plaintext** — that is a separate piece with its own trust question, and it stays
📋 in the table above.

**Login rate limiting.** Was a 🔴 in [Security](security.md) and a 📋 in this
register: `/v1/auth/login` had no limit, so a password was guessable as fast as
the network allowed, and each guess cost a full Argon2id hash. Now a token
bucket per client address, refusing with `429` and a `Retry-After` **before**
authentication runs. Only failed attempts are recorded, so a client with correct
credentials is never throttled for succeeding. What remains is scope, not the
mechanism — see the three 🟡 entries above.

**Oplog and tombstone GC.** Was the most serious 🟡 in this register —
retention was configured but not enforced, so both tables grew without bound.
Enforced now by a background pass every `storage.gc_interval_secs`. The design
constraint that mattered was not the collection itself but that **the newest
oplog entry must never be collected**: the logical clock resumes from the oplog
tail, so an aged-out tail would reset the clock on restart and make every later
write lose to its own older version, silently. [ADR-028](decisions.md).

---

## 🟢 Deliberate departures in M3

**`kimmy-mcp` depends on `kimmy-api`, not the reverse.** The crate graph
carried a placeholder arrow from M0 pointing the other way. Inverted so both
edges share one executor with the authorization check inside it; the
alternative was duplicating Extended JSON conversion, the query planner path,
and vector search dispatch into a second crate. [ADR-024](decisions.md).

**Tools are not filtered by grant.** A read-only token sees every write tool and
is refused when it calls one. Hiding is not an enforcement boundary, and a
filtered list makes refusals unexplainable. [ADR-025](decisions.md).

**`rmcp`'s `Host` allow-list is off by default.** It is DNS-rebinding
protection for unauthenticated local servers; `/mcp` verifies a bearer token
before the transport runs. The SDK default would have rejected every client
connecting by a real hostname. Operators can re-enable it via
`server.mcp_allowed_hosts`. [ADR-026](decisions.md).

**MCP resources exclude `__kimmy` and `.__vectors`.** A resource is material an
agent attaches to its context, and the user store is a column of password
hashes. Tools still reach them under the ordinary access check, so this is a
default rather than a control. [ADR-027](decisions.md).

**The MCP listing tools exclude them too.** `list_databases` and
`list_collections` omit the same internals resources do — a listing is an
invitation to open what it names — while `find`, `count` and
`describe_collection` reach an internal by name as before. The REST listing
stays complete: the CLI and operators target `orders.__vectors` on purpose.
[ADR-092](decisions.md).

**Sessions are disabled.** Stateless, so a token that expires mid-conversation
stops working rather than riding an already-open session. The cost is that a
long-running agent must re-authenticate.

---

## 🟡 Simplifications inside working features

**Keyword search computes Okapi BM25 on the fly rather than from an inverted index.**
The lexical half of `hybrid_search` scores admitted chunks in a single scan with
Okapi BM25 (`k1 = 1.2`, `b = 0.75`, Lucene non-negative IDF) over lowercased
alphanumeric tokens, with no persistent inverted index, language-specific
stemming, or stopword removal. Corpus statistics (`N`, `avgdl`, `df`) are exact
for the admitted set, and the scan is O(n) in stored chunks. Per-request
`weights` and `min_overlap` remain available to tune fusion ([ADR-094](decisions.md),
[Vectors](vectors.md)).

**Chunking counts characters, not tokens.** A token count depends on the
model's tokenizer, which the storage layer has no business knowing. The default
(2000 chars ≈ 512 tokens) assumes prose and overshoots for dense text — a
2000-character chunk of a transcript came to 1073 tokens on a live cluster and
was refused by a 1024-token provider on every scan. `chunk.max_tokens` bounds
that with a deliberately pessimistic estimate (two bytes per token); it is a
ceiling on an estimate, not a tokenizer, and a model with an unusually dense
tokenization can still be overshot. Set it below the provider's limit.

**No minimum score threshold on search.** k-NN returns the `k` nearest even
when nothing is genuinely similar, so a query against unrelated content still
returns results with near-zero scores. Callers must threshold themselves.

**A repeated `query` is not guaranteed the same scores.** A server-embedded
query goes through the provider on every request, and a provider may return a
slightly different vector for the same text; the scores then differ in the
low decimals and the ranking normally does not. Stored vectors and scoring are
deterministic, so a request that supplies `vector` is reproducible on every
call and every member ([Vectors](vectors.md#a-repeated-query-is-not-guaranteed-the-same-scores)).

**`skip` is O(n)** even with an index. Deep paging stays expensive.

**Result order without an explicit `sort` is unspecified**, and differs between
an index-backed query and a scan. Matches MongoDB, still a footgun.

---

## 🟢 Replicated writes now reach change streams (was the 🔴 M4 blocker)

**Was.** An applied remote entry keeps its originating stamp, so it entered the
oplog *behind* the local tail and a subscriber past that point never saw it.
Single-node streams were unaffected, which is why it had not bitten.

**Now.** A second ordering — `oplog_arrival` — over local arrival sequence, with
the oplog still keyed by origin stamp for conflict resolution and anti-entropy.
The maintainer chose this over restamping on arrival or documenting the
limitation.
Resume tokens are unchanged; they are translated to an arrival position at watch
time, because tokens live in clients where no migration can reach them. Detail
in [Oplog](oplog.md).

**Two bugs closed on the way.** Streams de-duplicated by comparing stamps, which
discarded exactly the replicated entries this was meant to deliver; and they
trusted publication order, which can differ from commit order under concurrency.
Both dissolved once the broadcast became a wake-up rather than a data path —
[ADR-030](decisions.md).

---

## 🟢 Reads are bounded by what they return, not by what they scan (ADR-098)

**Was.** Three read paths held something proportional to the collection.
`count` collected every matching document and took the vector's length — over
a `__vectors` shadow, every vector and its text. An index-backed `find`
gathered every candidate key in the range, sorted and deduplicated, before
rechecking the first, so an unselective equality with `limit: 1` held the whole
range and a `$in` union added a set on top. A sorted `find` collected every
match as a `(stamp, document)` pair to sort it, and `skip` was unbounded. Each
was the likeliest way for one ordinary request to take a small host over its
memory.

**Now.** One visitor behind `find` and `count`. A count counts. Index
candidates stream out of one read transaction and are rechecked as they
arrive — an exact probe as one run already in `_id` order, a `$in` as a merge
of such runs, a range in `_id` order by keeping the `skip + limit` smallest
keys of a pass. A sorted `find` keeps a heap of the `skip + limit` least, with
`_id` ascending as the final key so the page is the one the stable sort gave,
and that window may not exceed 10,000: refused with `400`, not clamped.
`explain` reports `indexEntriesRead` beside `documentsExamined`, so an exact
probe stopped early and a range read in full can be told apart.

**What still scans.** `count` is O(n) in time and O(1) in memory. A range plan
in `_id` order still reads its whole range; it no longer holds it. `update` and
`delete` with `multi` use the engine's own in-transaction scan, which gathers
keys per chunk and is unchanged here.

**The behaviour change** is the sort window, recorded in
[ADR-098](decisions.md) and in [Compatibility](compatibility.md).

## 🟡 A sparse unique index is the partial `{$exists: true}`, which keeps the null key of an array's other elements, so it refuses what the reference's sparse unique index accepts

**Raised with the path resolver rule (0.61.0).** On a path through an array, an element
that lacks the field keys `null` beside the values the other elements hold, here and in
the reference. The reference's sparse unique index leaves that `null` out and accepts
`[{c: 1}, {d: 1}]` beside `[{c: 2}, {d: 2}]` (q7s3g 18-34, 77-84); here a sparse index is
the partial `{c: {$exists: true}}`, whose documents keep every key they have, the `null`
of the lacking element included, so the second is refused as the reference's own unique
partial index refuses it (q7s3g 35-51, 85-92). There is no `sparse` flag to close this
with. To close it: key a partial index's documents by the values its filter selected
only, which is a different index.

## 🟡 An index whose path has a digit position is not used for a predicate a `null` satisfies

**Raised with the path resolver rule (0.61.0).** `{"a.0": null}` matches `{a: [{b: 1}]}`:
the element at `0` is a document that lacks the field `0`, which a filter reads as `null`.
The index on `a.0` keys that document under the element, not under `null`, so an index
answer would miss it. The reference answers such a query from its index and returns less
than a collection scan does (q7s3g 133: it returns `[6]` alone); KimmyDB's planner scans
for an equality with `null`, a `$in` holding `null`, and a `$gte` or `$lte` of `null` on
such a path, and answers what the filter says. Performance, not correctness: the query is
a scan. To close it: key the lacked `null` of an in-range position in the index.

## 🟡 A positional update over a matched document without the array is atomic per chunk, where the reference applies the earlier documents of the batch

**Raised with the path resolver rule (0.61.0).** `{$set: {"items.$.z": 1}}` with `multi`
over documents of which one has no `items` fails at that document in both. The reference
had applied documents 1, 2, 4 and 5 (q7s3g 293); here the chunk holding the failing
document is aborted whole, earlier chunks stay committed, and the reply is `500
partially_applied` with their counts (or `400` with nothing written when no chunk
committed): the chunk rule of [`multi` writes](http-api.md). The projection of a document
with no array is not refused, as the reference's is not (q7s3g 291).

## 🟡 A TTL index on a path with a position never expires a replicated document that is ambiguous there

**Raised with the path resolver rule (0.61.0).** A document with a position beside a field of
that name (`{a: [{"0": d}]}` under a TTL index on `a.0`) is refused by the member that takes
the write, so it can only arrive replicated, where it is filed unkeyed. The TTL pass reads the
index's keys and excludes the unkeyed run, so that document is never expired, on any member.
To close it: have the TTL pass read the unkeyed run and decide by the filter.

## 🟡 `{c: [[]]}` collides with `{c: []}` in a unique index, where the reference keeps them apart

**Raised with the path resolver rule (0.61.0).** An array indexes its elements and itself,
so `{c: [[]]}` is keyed under its element `[]` and under `[[]]`, and collides with a
document holding `[]`. The reference does not (q7s3i 5). To close it: key an empty array
element as a nested array only.

---

## 🟡 A positional update with two conditions on one array follows the last written; the reference's update chooses otherwise

**Raised with the path resolver rule (0.61.0).** A find projection `items.$` follows the
last condition as written (q7s3i 161-185), and so does ADR-256's update. The reference's
update does not (q7s3i 162-172, 186: for some orders it takes the first; the rows of the resolver table that differ are q7s3g0328 to q7s3g0330 and q7s3i0164, q7s3i0168, q7s3i0172, q7s3i0186). KimmyDB keeps one
rule for both. UNRECORDED beyond those cases. To close it: record more cases and give the
update its own rule.

## 🟡 With full or explicit bounds the order of the output of `$densify` is not a promise of the reference; ours is one order, and a `$sort` fixes it

**Recorded 2026-11-15 (`q7s4t0015`, `q7s4t0017`, `q7s4v`, `q7s4v2`).** With bounds `"partition"` the reference's order is stable and this build keeps it: the partitions come in the order of their keys (the order of a sort on the key, document order for document keys), and inside one the documents with no numeric value for the field (absent or null) come first in stored order, then the values ascending with the generated rows between them (`q7s4t0016`, `q7s4t0018`, `q7s4v0001`, `q7s4v0007`). With bounds `"full"` and with explicit bounds `[lo, hi]`, with or without `partitionByFields`, the reference's own order is NOT reliable: the two full-bounds rows of `q7s4t` came out in a different order in two containers running the same script, and the rows of `q7s4v` that agree between its two containers (3 to 6 and 9 to 12) agreed by chance, so the tables compare those rows as a set (`q7s4t0015` and `q7s4t0017` are listed as unstable; the rest of `q7s4v` is not, and the generator marks them by rule). What this build does there: the documents with no value come first, all of them, as they arrived. With `"full"` the documents with a value follow in the order of the field across all partitions, the generated rows between them, and then the tail of each partition's grid, partition by partition in key order. With explicit bounds the partitions follow in key order, each with its values ascending and the generated rows between them, then the rest of its grid to the upper bound. How the reference places the tail of a partition (at the end of the stage, or before the next partition that has a value) is unexplained, which is why no order is built. **What to do:** add a `$sort` after the stage. **To close:** a recording that settles the order of the tails.

## 🟡 A query hinted to a partial index that cannot answer it answers only what that index holds in the reference; this engine has no `hint` and answers the whole collection

**Recorded 2026-11-15 (`q7s3k`, lines 67 to 74).** Over `{v: {$lt: 3}}`, `{v: {$lte: 1.0}}`, `{v: {$gte: NaN}}` and `{v: {$gt: -Infinity}}` as partial indexes, a query the filter does not contain (`{v: {$exists: true}}`, a bound outside it, a sort) answers from the index alone when it is hinted to it: 7 documents against the 15 an unhinted query returns in q7s3k0067. Here the planner uses a partial index only for a query it contains, and there is no `hint`, so the answer is the collection scan's, which the unhinted answer of the reference is too. The membership of those indexes is asserted by `nan_inf_index.rs`; the hinted answers are not compared. **To close:** a `hint` that names a partial index and answers from it.

## 🟡 Ties in a sort with no unique key: ours keeps stored order in both directions; the reference reverses the ties when a descending sort is served by a backward index scan

**Recorded 2026-11-15 (`q7s3n`, three containers; `q7s3k0001` and `q7s3k0008`).** A sort with no unique last key leaves the order of tied documents to the engine. Ours keeps the stored order, ascending and descending alike, for `find` and for a `$sort` stage. The reference does the same when it sorts in memory: with no index on `v`, `{v: -1}` answers `[1, 2, 13, 14, 3, 4, 5, 6, 7, 8, 11, 12, 9, 10]` and `{v: 1}` answers `[9, 10, 11, 12, 7, 8, 5, 6, 3, 4, 13, 14, 1, 2]`, the same lists as with `_id: 1` added. With an index on `v`, `{v: 1}` gives that same ascending list, and a sort that ends in `_id` gives the in-memory lists whatever the index. The reference reverses ties only when a descending sort without a unique key is served by a backward index scan: `{v: -1}` then answers `[2, 1, 14, 13, 4, 3, 6, 5, 8, 7, 12, 11, 10, 9]`, the exact reverse of the ascending list, ties included. Unhinted and hinted answers agree. `sort_ties.rs` compares the no-index rows and every row that ends in `_id` exactly, and the index-served `{v: -1}` rows (find and `$sort` stage) group by group: the sequence of distinct key values equal, each group of equal keys the same ids as a set. `nan_inf_index.rs` does the same for a sorted row of q7s3k whose sort has no unique last key. A kept difference: no engine change, since the order of ties is unspecified. **To close:** none planned; a descending read of an index would have to reverse its ties.

When members write one document concurrently, every member serves the same order, and that order is the outcome of some order the writes could have been applied in, one the writes' causal order allows (the field-order D-item, 2026-10-31). It need not be the order of the write timestamps. The five entries are the cases where the order is NOT the outcome of any such order. In all of them the VALUES are what the merge rules give; only the position of a field differs, the same on every member.

<a id="order-noop-unset-q7"></a>

## 🟡 An update that `$unset`s a field it never saw can still move that field

**What you will see.** An `$unset` removes what its writer saw. If the writer never saw the field, the `$unset` removes nothing, and a concurrent write to that field survives. When that `$unset` sits in an update that changes something else, the field is also re-placed: it is shown after the fields the updating member knew, as if it had been created after the update.

**Example.** A document `{k: 0, a: {c: 1}}` is on members A, B and C. B runs `$set a {d: 1, c: 2}`, so `a` reads `{d, c}`. C, which has not seen `a.d`, runs `update {$unset: {"a.d": ""}, $inc: {k: 1}}`. The `$unset` removes nothing at C; only the `$inc` is a change. Every member serves `a = {c: 2, d: 1}`: `d` is kept and shown after `c`. Had C's update run first, `a` would read `{d, c}`; had it run second, `d` would be gone.

**Why.** The update records where the field's place restarts, so that the same field ends up in the same place on every member.

**Workaround.** None needed for values. If the order of a document's fields must be exact, write the whole document with one whole-document replace (a `PUT` of the document by id): it names the order.

<a id="order-r-floor-q7"></a>

## 🟡 When two writers replace or set a document at the same time, the replace that is newest names the order of the fields it names

**What you will see.** A replace (or a `$set` of a whole sub-document) re-assigns the positions of the fields it names, in the order it names them. When another member changed some of those fields at the same time, the fields the newest replace names keep ITS order, even where the order the writes could have run in would give another.

**Example.** A document `{a: {b: 0, c: 2, d: {e: 1}}}` is on members A, B and C. A runs `$set a {c: 2, b: 1}` (so `c` before `b`). C, which saw A's write, runs `$set a.b "s"`. B, which saw neither, replaces the document with `{a: {b: 0, d: {e: 1}, c: 2}, z: 1}` (so `b` before `c`) and then runs `$set a.c 2.5`. Every member serves `a = {b: "s", c: 2.5}`: `b` before `c`, the order B's replace names. No order the writes could have run in gives these values together with that order: the orders that keep `b: "s"` and `c: 2.5` list `c` before `b` or keep `d`.

**Why.** The newest replace re-assigns the positions of what it names, whatever other members did to those fields.

**Workaround.** A client that needs an order under concurrency makes one member write it.

<a id="order-survivors-q7"></a>

## 🟡 A field written at the same time as a replace or an unset survives it, and is shown after the fields the replace names

**What you will see.** A replace (or `$unset`) removes what its writer saw. A field that another member wrote at the same time, which the writer had not seen, stays. It is shown after the fields the replace names and before any field made later. Fields that survive together are ordered by when they were written and, when that ties (they came from one write, or from before what the replacing member knew), by path name.

**Example.** A document `{x: 1, z: 0}` is on members A, B, C and D. C runs `update {$set: {y: 0, z: 1}}`. B, which has not seen C's write, replaces the document with `{x: 2, z: 9}`; its `z` is newer and wins. D, which saw both, runs `$set w 1` and then `$set y 5`. Every member serves `{x: 2, z: 9, y: 5, w: 1}`. The replace never saw `y`, so `y` survives it and keeps its place before `w`, which D made later. Replaying the writes in any order that gives the same values puts `y` after `w`.

**Why.** An unset removes only what its writer saw; what remains is placed as if it were created just after the replace.

**Workaround.** To drop every field of a document and keep none that another member adds at the same time, serialize the replace through one member.

<a id="order-counter-summing-q7"></a>

## 🟡 A counter that is added to while another member sets it keeps the place of the first addition

**What you will see.** Under the `field` merge policy a `$set` does not erase an increment its writer did not see: the counter reads the set value plus the increment. The counter's field keeps the place of the FIRST write that made it, even where the value only comes out right if the `$set` ran before the increment.

**Example.** A document `{k: 2}` is on members A, B and C. A runs `$inc a.b 2` (which creates `a`). B runs `$set c 0`. C, which saw B's write but not A's, runs `$set a.b 7`. Every member serves `{k: 2, a: {b: 9}, c: 0}`. The value 9 needs the `$set` to run before the `$inc`, and then `a` would be created after `c`; the document shows `a` before `c`, where A's increment made it.

**Why.** A field's place is the stamp of the write that made it, and a stamp cannot say "as if it ran later".

**Workaround.** None needed for values. Do not rely on the order of fields that are created through counters by members writing at the same time.

<a id="order-surviving-counter-q7"></a>

## 🟡 Increments that survive a replace sit at the time they were made, and by path name when that ties

**What you will see.** A counter has no position of its own. When a replace removes a field but leaves increments another member made at the same time, those increments are the field. The field sits where the increment was made. Two such fields made by ONE write tie, and go by path name, not in the order the write named them.

**Example.** A document `{k: 0, a: {c: 1, d: 1}}` is on members A and B. A runs `update {$inc: {"a.d": 1, "a.c": 1}}` (naming `d` first). B, which has not seen it, replaces the document with `{k: 5}`. Every member serves `{k: 5, a: {c: 1, d: 1}}`: the replace removed what B saw, and the increments survive as `c: 1`, `d: 1`, shown `c` then `d`. Replaying A's update after the replace names them `d` then `c`.

**Why.** A surviving counter is placed at the time of its last increment with position 0, so two of them from one write tie, and a tie is broken by path (the rule for every field of a level, `(born, path)`).

**Workaround.** None needed for values. Do not rely on the order of two counters under a field that another member replaces.

<a id="own-clock-ahead-u1"></a>

## 🟡 A member whose clock is far ahead still makes one change before a peer's refusal reaches it

**What you will see.** Every replicated stamp is held to `storage.max_clock_skew_secs` before it is witnessed, so a member whose own clock runs ahead cannot drag the others' clocks forward, and a schema change made on a member whose logical clock leads its own clock by more than the bound, or that a live peer says it is refusing for its clock, is refused with `503 clock_ahead` and nothing is written. A member that is far ahead and has not yet heard a peer's refusal does not know: its first schema change is accepted, and the rest of the cluster holds it back until it is due. Within the bound this is the existing skew contract.

**Why.** The refusal is decided on two local signals (the member's own clock lead, and a peer's answer to a push), and neither exists before the member has pushed something to a peer and been answered.

**Workaround.** Fix the member's clock. `kimmy_clock_hlc_lead_seconds` and `kimmy_clock_own_stamps_refused_seconds` say which signal a member has.

**To close:** none planned.

---

<a id="containment-newest-epoch-in-memory-d13"></a>

## 🟡 Containment holds the newest epoch of each node in memory and writes it with the next commit, and a backup carries no row of it, where the plan made it durable at belief and carried the own node's row (D13)

**What the plan said.** [ADR-274](decisions.md#adr-274--a-host-that-is-told-a-newer-epoch-of-its-node-exists-halts-and-the-newest-epoch-of-a-node-wins): record the newest epoch of a peer's node in a table at the moment it is believed, and let a backup carry the own node's row so a restore mints above it.

**What was built, and why.** A handshake must never wait on the writer, and the first form, which wrote the row in a transaction inside the handshake, turned three replay tests red (a held writer during a contact; under `coalesced` durability the commit waits at a barrier whose leader takes the gate with no budget). The newest epoch is held in memory (loaded from the table at the end of an open) and written by the **next write transaction the member commits, of any holder**; the table is created by the first row written to it and never at an open, so a store that has met no other epoch has the layout it had. A backup carries **no row of the table**, and this member's own epoch is read from its epoch row and held in memory. The floor a recovery restore needs lives in the containment file (`kimmy.containment`), so the own node's row would have had no reader.

**What you will see.** A member that restarts before its next write forgets a newer epoch it had only heard in a handshake, and runs rounds with the older host again until its next contact with the newer one, which tells it again. A backup restored into a staging cluster does not carry production's newest epochs into it.

**To close:** none planned; a durable row at belief would need a path to the disk that does not take the writer, which the engine does not have.

---

<a id="containment-halted-start-d13"></a>

## 🟡 A halted start of a store that lacks the `__users` or `__roles` collection fails closed, and a halted start does not record that it reached serving (D13)

**What you will see.** A halted host builds the API state, which opens the user and role collections; opening one that exists is a read, so every store that has run starts. A store that lacks either (a very old backup, from before `__roles` was created on demand, restored and then halted by the containment file at its first start) is refused with `opening the user store: this host is halted`, because the halt does not allow the write that would create it. A halted start also skips `lifecycle::record_start`, so the next start does not read it as a run whose length it can judge.

**Workaround.** Start the store once on 0.62 tooling unhalted, or restore a newer backup.

**To close:** a halted start that builds its state without the two stores, which the halted router never reads.

---

<a id="containment-writer-slot-per-restore-d13"></a>

## 🟡 Each restore keeps one writer slot per counter and per document for good (D13)

A restore is a new epoch, so a new origin, and a counter or a document that the restored host writes again carries one more of the 64 writer slots per counter and the 256 per document, and 44 bytes per version vector, for the life of the cluster ([ADR-273](decisions.md#adr-273--an-origin-is-a-node-and-an-epoch-and-a-stamp-carries-both), [ADR-274](decisions.md#adr-274--a-host-that-is-told-a-newer-epoch-of-its-node-exists-halts-and-the-newest-epoch-of-a-node-wins)). Containment stops a second host of the node from writing; it does not retire the epoch of the host it replaced, and closure (retiring an origin), the vector drop and the counter-slot fold were ruled out of 0.62.0 (Chris, 2026-11-14, "Narrow").

**To close:** the retirement work, which needs a decision about who may say a member is gone.

---

<a id="containment-untested-guarantees-d13"></a>

## 🟡 Two guarantees of the halt are held by the code's order and by the model, and no test of this repository can observe them (D13)

**What they are.** (1) **The halt's row is durable at the moment the halt returns:** it is committed `Immediate`, so a crash after the halt does not lose it. A mutant that commits it without the fsync is not killed, because the process would have to die between the commit and the fsync, and no test kills it there. (2) **`flush_pending_epochs` clears its flag before it takes the pending rows:** a row noted in between sets the flag again and is written by the next commit, where the other order could clear a flag that a concurrent note had just set and lose the row until the next contact. Both orders pass every test, because the loss is a race no unit test schedules, and the cost of the wrong one is a belief forgotten until the next handshake.

**Where they are checked instead.** The order of the halt (mirror, then the gate, then the row) is by the plan review and the model row (crash windows are not in the model, so by the review); the race is by reading the code, and the model row's crash that loses unwritten rows (99,355 and 20,574 states, nothing broken).

**To close:** a crash-injection test of the halt (a kill between the commit and the fsync) and a loom-style schedule of a note against a flush, neither of which the harness has.

---

## How to use this document

When something here is closed, move it to 🟢 with a note on what changed —
don't delete it. The record of *why* a thing was once wrong is worth more than
a clean list.

When a new deferral is made, add it **at the time**, not later. Every 🔴 above
became one because it was recorded somewhere local and never surfaced.
