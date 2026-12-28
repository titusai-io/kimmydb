//! The effects of one update, as the merge layer takes them (Q7 Step 2, interface only).
//!
//! `kimmy-query` computes an update's effects from the operators and the document it sees; the
//! storage layer hands them to [`Writer::write_update`] under the `field` merge policy. A diff of
//! before and after cannot tell `$inc 5` from `$set old+5` (one adds to a counter slot, the other
//! writes a register), so the effects are produced by the operator, not recovered afterwards.
//!
//! # What is reused
//!
//! [`UpdateOp`] (in `merge_state::writer`) already is the effect kind: `Set(path, value)`,
//! `Unset(path)`, `Inc(path, operand)`, with the writer's own overlap, below-scalar and counter
//! checks and its [`UpdateRefused`] error. This module does not duplicate it. [`Effects`] is the
//! ordered list of them for ONE update, [`Outcome`] names the three ways a write ends, and
//! [`UpsertEffects`] is the shape of an upsert. `kimmy-query` already depends on `kimmy-core`
//! (`crates/kimmy-query/Cargo.toml`), and `kimmy-core` depends on neither `kimmy-query` nor
//! `kimmy-storage`, so S2b can name every type here.
//!
//! # Invariants
//!
//! 1. A no-op yields no effects and no write: an update whose operators change nothing produces an
//!    empty [`Effects`] (or effects the writer finds unchanged, [`Outcome::Unchanged`]); neither
//!    mints a stamp, writes a record or an entry (`modified: false`, ADR-208).
//!    This is the effects layer's, in one place: it emits nothing for an `$inc` whose result is
//!    unchanged by representation (`$inc` 0 that keeps the type), and the writer records every
//!    increment it is given.
//! 2. Effects are per LEAF path. A path is a [`Path`] of segments, never a dotted string split on
//!    `.`: a pipeline `$setField` can name a field `a.b` or `$x`, which is a one-segment path.
//! 3. One stamp per update. The list is one write; the paths are pairwise disjoint (none equal to
//!    or below another) or the whole update is [`UpdateRefused::Overlap`], atomically.
//! 4. Arrays are atomic: every array operator sends the whole new array as one `Set`. Any operator
//!    whose path CROSSES an array (a numeric index, `$`, `$[]`, `$[id]`, nested arrays) becomes
//!    ONE `Set` of the OUTERMOST array: all such operators of one update are combined by the
//!    product into that one final value. `$inc` on an element is a register write (the array is
//!    rewritten); `$unset` of an element writes `null` (as the reference does). So `$set {"a.0": 1,
//!    "a.1": 2}` is `Set(a, [1, 2, ..])`; expressed as two leaf `Set`s of `a.0` and `a.1` it is
//!    `BelowScalar`, and `Set(a)` beside `Set(a.0)` is `Overlap`.
//! 5. Order is the POST-IMAGE order: S2b lists the effects (and the new fields of an upsert) in the
//!    order of the engine's post-image (`apply_to_at` in `kimmy-query/src/update.rs`, and the
//!    `UpsertPlan`'s `post_image` for an upsert), so `field` and `document` collections give the
//!    same field order; the same update on the same document yields the same list. RECORDED
//!    (`q7s2-probes/reference-6.0.5/q7s2.out`): the reference adds new fields in SORTED order at
//!    each level (`_id` first, existing fields in place; lines 143-173); in an upsert the filter's
//!    equality fields come first, sorted, then every new field from `$set`, `$setOnInsert`, `$inc`
//!    and the register operators, sorted TOGETHER (lines 189-204). The engine is being fixed on
//!    main to do this (separate PRs: new-field order; numeric path components and `$set` below a
//!    scalar; `$rename` inside arrays), so ONE engine stays the source of truth and the effects
//!    follow its (fixed) post-image order. No sorting here, no guessing.
//! 6. `Set(path, Value::Unset)` is an `Unset`; the writer normalises it.
//! 7. A refusal changes nothing (no stamp, no clock move): the whole update is refused.
//! 8. A [`Path`]'s `Display` is LOSSY (it joins the segments with `.`, so `a.b` as one segment and
//!    `a`, `b` as two print alike): never use it as a key (for example when grouping operators).
//!    Compare and sort [`Path`]s themselves.
//!
//! # Operator by effect
//!
//! "Product" is `kimmy-query` (S2b); "writer" is `merge_state::Writer`. A refusal named
//! `UpdateRefused::..` comes from the writer (HTTP 400); a product refusal comes from
//! `kimmy-query` before any effect is sent (also 400).
//!
//! | Operator | Effect(s) | Notes and refusals |
//! |---|---|---|
//! | `$set p v` | `Set(p, v)` | a document `v` is expanded by the writer, only changed leaves are written; below a scalar or array: `BelowScalar`; illegal value: `BadValue`/`BadPath` |
//! | `$unset p` | `Unset(p)` | absent path: no write of its own |
//! | `$inc p n` | `Inc(p, n)` | counter slot on an Int32/Int64/Decimal128 base, register write on a Double base (the writer decides); refusals `IncOperandNotANumber`, `IncTargetNotANumber`, `IncTargetIsAContainer`, `IncDoubleOnCounter`, `IncOutOfRange`, `TooManyContributors`; absent target: a counter is created for an Int32, Int64 or Decimal128 operand, but a Double operand creates a Double REGISTER (not a counter) |
//! | `$mul`, `$bit` | `Set(p, computed)` | register write (a base write); computed by the product |
//! | `$min`, `$max` | `Set(p, v)` only if it changes, else no effect | register write; "changes" is the reference's numeric comparison, see "No-op test" |
//! | `$currentDate` | `Set(p, now)` | ONE `now` per update, from the product clock as today's `apply(update, doc, now_ms)`; NOT derived from the stamp (the `document` policy stays byte-identical to 0.59) |
//! | `$push`, `$addToSet`, `$pull`, `$pullAll`, `$pop` | `Set(p, whole_array)` | arrays atomic; no effect if the array is unchanged |
//! | positional `$`, `$[]`, `$[id]` (with `arrayFilters`), or any path through an array (`a.0`, `a.0.b`, nested arrays) | ONE `Set(outermost_array, whole_array)` per array | the product resolves the position and combines every operator of the update on that array into its final value (invariant 4); `$inc` on an element is a register write; `$unset` of an element writes `null` |
//! | `$rename a b` | `Unset(a)` + `Set(b, value)` (source recorded); NO effects when the source is absent (a no-op, as in the reference) | disjoint paths required (else `Overlap`); `a` or a path below it that is, at this moment, a number holding a counter SLOT in an alive life the WRITER sees is `RenameOfCounter(a)` (400), see below; a target that is a counter is just a `Set` (folds), allowed |
//! | `$setOnInsert` | none on update; `UpsertEffects::set_on_insert` on an insert | no-op on an existing document |
//! | pipeline update (ADR-265) | `Set(top_field, Document)` per CHANGED top-level field (or `Unset(top_field)`), one list, never an ancestor and a descendant together | not `write_replace` (a replace reorders fields); the writer's diff writes only the changed leaves and unsets only what it saw; each path is a [`Path`] of one segment per name (S2b item below) |
//! | replace-style update | not an effect list | stays the replace path of the storage layer; RECORDED (`q7s2b.out` 112-158, `runCommand`): a replacement upsert creates `{_id: generated}` plus the body, the filter field is NOT carried (q `{k: 1}`, u `{v: 2}` gives `{_id: generated, v: 2}`), an `_id` in the filter or the body is used, a different `_id` in both is code 66, a replacement of an existing document drops the other fields, the operator form `{$set: {v: 2}}` keeps the filter field |
//! | any operator on a missing document | `UpdateRefused::NoLife` | not a 400: matched 0 (see "Outcome mapping"); an upsert goes through [`UpsertEffects`] |
//! | any two operators on overlapping paths | `UpdateRefused::Overlap` | whole update refused |
//! | a new writer past the caps | `UpdateRefused::WriterCap` | whole update refused |
//!
//! Note on `$rename` in arrays: the reference refuses a `$rename` whose source or destination is an
//! array element, or goes through an array (`q7s2.out` lines 101-121, 586). Once the engine refuses
//! it too (a separate PR on main), the array-crossing `$rename` decomposition is dead code and S2b
//! removes it.
//!
//! # Counters: `$rename`, and `$mul`/`$min`/`$max` over a counter
//!
//! A path is a COUNTER when, in the writer's state, its visible cell in an alive life is an
//! `Int32`, `Int64` or `Decimal128` (its base and/or slots, design D5/NB1); a `Double` is not.
//! Only the writer's state knows this, so it is decided at the writer
//! ([`Writer::sees_counter`], read-only), never inferred from the `Document` by the product.
//!
//! `$rename` has its own, narrower test. It is leaf effects (D4): a numeric register that no
//! `$inc` has written a slot for carries nothing that cannot move, and is renamed as
//! `Unset(source)` + `Set(target, value)`, like any register (an insert, a `$set`, a replace, or a
//! creating upsert's filter, `$set` or `$setOnInsert` writes such a register). A slot cannot move,
//! so the rename is refused when the source path, or a path below it, is AT THIS MOMENT a visible
//! `Int32`, `Int64` or `Decimal128` cell AND holds a counter slot in an alive life, of any
//! generation, absorbed or not ([`Writer::is_incremented_number_at_or_under`]): in words, a
//! numeric field that an integer or decimal `$inc` has written a slot for keeps its name, and so
//! does a sub-document that holds one. A field that was incremented and is no longer a number (set
//! to a string, a document or an array, unset, or replaced away) is renamed like any other, and
//! so is a parent whose incremented child is gone; a numeric `$set` over an incremented field does
//! not free it, and neither does time: the slot lives as long as the document's life, so a name
//! that was incremented, freed and holds a number again in the same life is refused again (only a
//! delete and re-insert clears it). An array holding ints is an atomic register. The TARGET side is unchanged: a
//! rename onto a counter path is a `Set`, which folds, and is allowed. Every rename the writer
//! accepts writes exactly the register operations of `$set b v` + `$unset a`, so the refusal
//! protects no merge invariant: it spares a developer the surprise of increments reappearing
//! under the old name.
//! The check lives IN THE WRITER ([`Writer::write_update_renaming`] and its `_stamped` form take
//! the ops plus the rename sources and refuse first); [`Effects::apply`] and
//! [`Effects::apply_stamped`] call them. A rename enters an [`Effects`] only through
//! [`Effects::rename`], and the ops list is not exposed, so a rename of an incremented number
//! cannot be written around the check: S2a MUST use `apply*`, never `write_update` with the ops.
//! The whole update is refused with [`UpdateRefused::RenameOfCounter`] (400) BEFORE writing or
//! moving the clock when a rename source is one (the deviation `rename-of-a-counter-q7` records
//! this and the cases below).
//! Race (U2, Q7 amendment 8): a member renames the plain `a` to `b` while another, which has not
//! seen the rename, makes the first `$inc a 5`; when the two writers saw the same winning base,
//! every member reads `{a: 5, b: v}`, the reference's serial order "rename, then increment" (an
//! increment of an absent field creates it), with no loss record. Stated, not hidden: a renamer that had seen a
//! newer non-numeric generation leaves the increment in the hidden figure, and the type of the
//! reappearing `a` is the slot's (an `Int32` operand on an `Int64` base reads `Int64` 5);
//! concurrent `$rename a b` and `$rename a c` leave `{b: v, c: v}` on every member (one clash
//! record on `a`); and a renamed creation cell (a `$setOnInsert` or upsert-filter field) loses its
//! creation tag, so an explicit insert of the same `_id` that wins leaves the copy beside the
//! insert's fields with no `insertLost` (Step 4 checklist).
//!
//! `$mul`, `$min`, `$max` (and `$bit`) over a counter path are a register write, a base write:
//! `Set(path, computed)`. The fold rule applies (it folds every slot of the path that it holds in
//! an alive life); increments it has not seen add on top (design line 117). Nothing new in the API.
//!
//! # Upserts
//!
//! [`UpsertEffects`] is `{ from_filter, set_on_insert, set, inc }` (the effects when no document
//! matches). Rulings:
//!
//! * (a) Creation works with no `$inc`: `$set` only, `$setOnInsert` only, and `{}` (an empty
//!   upsert) all create the document. The creation entry must accept an empty `inc` list (S2a).
//! * (b) The filter's equality fields (any path whose FIRST segment is `_id`, `{"_id.x": 1}`
//!   included, is left out: the existing upsert `_id` logic owns `_id`) go in `from_filter`, TAGGED
//!   as creation cells like `$setOnInsert`. They are the LOWEST layer: a `$set` or `$setOnInsert`
//!   on the same path overrides them, and that is NOT an overlap.
//! * (b1) Two checks, in two places. [`UpsertEffects::check`] runs at PARSE time on every update
//!   (matched or not): the overlap among `set_on_insert`, `set` and `inc` (the reference refuses
//!   it at parse, so none of those cases is a deviation). [`UpsertEffects::check_creation`] (also
//!   run by `creation_cells`) runs ONLY on the creation path: `from_filter` entries that overlap
//!   EACH OTHER, as written or by their leaves (the same path twice, an ancestor and a
//!   descendant), are [`UpdateRefused::Overlap`] (as the reference); and an `$inc` is
//!   [`UpdateRefused::Overlap`] when its path is EQUAL to, ABOVE or BELOW the path of a composed
//!   creation cell, a Document cell included. This MIRRORS the writer exactly: `upsert_soi_create_m`
//!   (`merge_state/writer.rs`) sorts the cell paths and the `inc` path together and refuses when
//!   two are equal or one is below the other; `upsert_inc_on_m` refuses an increment on a path the
//!   creation wrote as a register. So `$set {"a.x": 1}` with `$inc {"a.n": 1}` is accepted (the
//!   cell `a.x` is a leaf beside `a.n`), and so is filter `{"a.b": 1}` with `$inc a.c`; filter
//!   `{a: {b: 1}}` with `$inc a.c` is refused (`a` is one Document cell and `a.c` is below it). The
//!   two filters are different queries in the reference (whole-document equality against field
//!   equality). RECORDED (`q7s2.out`, `q7s2b.out`, `q7s2g.out`, same directory): the reference
//!   accepts `{a: 5}` with `$inc a 1` and gives `a: 6` (`q7s2.out` line 435), `{"a.b": 1}` with
//!   `$inc a.b` and gives `a: {b: 2}` (`q7s2b.out` line 204), and `{a: {b: 1}}` with `$inc a.c`
//!   and gives `{b: 1, c: 1}` (`q7s2.out` line 440); `{"a.b": 1}` with `$inc a.c` gives the same
//!   (`q7s2.out` line 445). Amendment 7 of the Q7 design (no deviation is left): on the creation
//!   path an `$inc p n` where `p` equals a `from_filter` path whose value is not a Document, or
//!   lies strictly below one whose value is a Document (the empty Document included), IS a
//!   `$setOnInsert p: <the engine's post-image value at p>`: S2b's `plan_upsert` puts it in
//!   `set_on_insert`, creation-tagged, with no counter slot (the decision is on `from_filter` as
//!   written, never on the seed). The creation value follows the engine's typing: `{a: 5}` with
//!   `$inc a 1.5` creates a Double `6.5` register. An explicit insert that wins drops it and
//!   reports `insertLost`. By the time an `$inc` reaches this check on a filter path it has been
//!   routed away, so [`UpsertEffects::check_creation`] keeps the refusal below only as a guard
//!   (a hand-built list). The `$inc` that stays an `$inc`: a path the filter does not name, and
//!   filter `{"a.b": 1}` with `$inc a.c` (a counter slot beside the leaf). Not
//!   routed, the reference refuses them too: an `$inc` ABOVE a filter cell, `{"a.b": 1}` with
//!   `$inc a` (code 14, `q7s2b.out` line 163) and `{"a.b.c": 1}` with `$inc a.b` (line 208), also
//!   `{a: {b: 1}}` with `$inc a` (`q7s2.out` line 454); and an `$inc` below a scalar, `{a: 5}` with
//!   `$inc a.x` ("Cannot create field", `q7s2.out` line 449). A MATCHED upsert is an
//!   ordinary update and is never refused for it (`updateOne({v: 3}, {$inc: {v: 1}}, {upsert: true})`).
//!   In short, for a list as it stands (a hand-built one, or S2b's after the routing): an `$inc`
//!   equal to, above or below ANY creation cell is `Overlap`, only "beside" passes.
//!   A Document-valued `$setOnInsert` or `$set` with an `$inc` below it is refused by the reference
//!   at parse time too (code 40, "would create a conflict", upsert or matched, and in a plain
//!   update: `q7s2b.out` lines 5, 10, 15, 20, 25, 30, 45), so it is no deviation: RECORDED.
//!   Leaves beside leaves are accepted: `$set a.x` with `$inc a.n` gives `{a: {n: 1, x: 1}}` (lines
//!   35-36), `$setOnInsert a.x` with `$set a.y` and `$inc a.n` gives `{n: 1, x: 1, y: 2}` (40-41).
//! * (b2) Composition, before the writer ([`UpsertEffects::creation_cells`]), at AS-WRITTEN
//!   granularity: each cell sits at the path its layer wrote it at. A dotted leaf (`$set
//!   {"a.x": 1}`, filter `{"a.b": 1}`) stays a LEAF cell (D4); a Document-valued entry
//!   (`$setOnInsert {a: {x: 1}}`, filter `{a: {x: 1}}`) stays ONE Document cell, so the writer's
//!   `expand` writes its map markers as for an insert. The layers compose in order, filter first,
//!   then `$setOnInsert` and `$set`, and only merge where they meet: a higher-layer path EQUAL to
//!   or ABOVE a cell overrides it (the cells below it are dropped; filter `{"a.b": 1}` with `$set
//!   {a: {c: 2}}` gives the cell `a` = `{c: 2}`); a higher-layer path BELOW a Document cell merges
//!   into it (filter `{a: {x: 1}}` with `$set {"a.y": 2}` gives the cell `a` = `{x: 1, y: 2}`); an
//!   empty Document gives way; below any other cell it is [`UpdateRefused::BelowScalar`] (the
//!   reference cannot create a field in a non-document). A cell is tagged `Creation` only when it
//!   came entirely from the filter and/or `$setOnInsert`, `Plain` when any part came from `$set`
//!   (`$set` data is never dropped by a later insert; the filter part surviving is the safe side;
//!   `$setOnInsert` with `$set` in one subtree is already an `Overlap`). The rules are RECORDED
//!   (`q7s2b.out`): `{"a.b": 1}` with `$set a: 2` gives `a: 2` (168-169), `{a: {b: 1}}` with
//!   `$set a: 2` gives `a: 2` (173-174), with `$set a: {c: 2}` gives `a: {c: 2}` (178-179, the
//!   dotted filter the same, 183-184), `{"a.b": 1}` with `$setOnInsert a: 2` gives `a: 2`
//!   (188-189), `{a: {b: 1}}` with `$setOnInsert a.c` merges into `{b: 1, c: 2}` (193-194),
//!   `{"a.b": 1}` with `$unset a` removes `a` and keeps the other filter field (198-199), and
//!   `$setOnInsert {a: {x: 1}}` with `$set a.y` is a conflict (45). An `$unset`
//!   (`Set(p, Value::Unset)`) in a higher layer removes the cell at or below `p`, or the nested field
//!   of a Document cell, and is a NO-OP, with no refusal, when absent or below a scalar (`{a: 5}`
//!   with `$unset a.y`). `_id`: any filter path whose FIRST segment is `_id` (`{"_id.x": 1}`
//!   included) is left out, the existing upsert `_id` logic owns it. A `$set` or `$setOnInsert`
//!   (an `Unset` too) whose path starts with `_id` is refused by the composition as `BadPath`. That
//!   is a defensive check only: the update parse (`kimmy-query/src/update.rs`) refuses ANY write to
//!   `_id`, for both merge policies, so it never fires from the product. Every value of every layer, and every composed cell, passes
//!   `Value::check_input` (a repeated or NUL field name, a map marker, nesting past the depth
//!   limit are `BadValue`), so the writer is never the first to see them. `$inc` is not a cell.
//!   Field ORDER is NOT the layer order of [`UpsertEffects::creation_cells`] (filter, then
//!   `$setOnInsert`, then `$set`): that would be wrong, because the reference interleaves them
//!   sorted (invariant 5, `q7s2.out` lines 189-204): the filter's equality fields, sorted, come
//!   first, then every new field from `$set`, `$setOnInsert`, `$inc` and the register operators,
//!   sorted together; an override keeps its place. The ORDER comes from the post-image
//!   (`apply_to_at`, the `UpsertPlan`'s `post_image`), WHOLE: S2b passes the path of every cell,
//!   the filter's cells included, and [`UpsertEffects::creation_list`] follows it exactly (an
//!   order that leaves a cell out is refused); `creation_cells` composes the layers and its
//!   own order is only deterministic. The cells go to the writer as `fields` (the `Creation` cells)
//!   and `sets` (the `Plain` cells) of `upsert_soi_create` in the tests; the S2a item below makes
//!   the entry one ordered list.
//! * (c) Creation values of `$mul`, `$min`, `$max`, `$currentDate`, `$push`, `$addToSet` and `$bit`
//!   are computed by S2b and go in `set`.
//! * (d) One write or two, from the existing code (`merge_state/writer.rs`): `upsert_inc` is ONE
//!   write (creation and slot under one stamp, `insert = true`); `upsert_soi` is TWO sequential
//!   writes (the creation, then the increment, each with its own stamp, the second dropped if the
//!   first is refused). So an upsert carrying `$setOnInsert` is two writes (design); an upsert with
//!   `$inc` and neither `$setOnInsert` nor `$set` is the one-write `upsert_inc`; one with `$set`
//!   (or a filter field) and `$inc` but no `$setOnInsert` has no one-write entry today and takes
//!   the `upsert_soi` two-write shape with empty `fields`. No new semantics here.
//! * (e) The overlap check runs at PARSE time on every update and upsert, matched or not (the
//!   reference refuses at parse): `$inc` plus `$setOnInsert` (or `$set`) on the same path, or any
//!   overlap among the three lists `set_on_insert`, `set`, `inc` (a path equal to or below another),
//!   is [`UpdateRefused::Overlap`] ([`UpsertEffects::check`]); there is no splitting logic.
//!   Several `$inc` on DISTINCT paths are allowed. RECORDED (`q7s2b.out`): every overlap in one
//!   update is refused with code 40, matched or upserted, whatever the operator pair, nothing
//!   written (lines 51-101: `$set a` with `$inc a`, `$set a.b` with `$inc a`, `$set {a: {b: 1}}`
//!   with `$inc a.b`, `$setOnInsert a` with `$inc a`, `$set a` with `$unset a.b`, `$set a.b` with
//!   `$set a`, `$inc a` with `$inc a.b`); the control with distinct paths works (106-107).
//!
//! # S2a work item (implemented in `Writer::upsert_create`, `Writer::upsert_cells`)
//!
//! `Writer::upsert_soi*` takes exactly one `(inc_path, n)`. S2a generalises the two-write upsert to
//! a list of `(path, n)` at ONE stamp for the increments, validated as a whole together with the
//! creation before anything is written or the clock moves. One write = one stamp, as
//! `write_update` already does, so no model rerun; extend the Rust oracle and property generator
//! to multi-`$inc` upserts. It also accepts an empty `inc` list (a), and the `from_filter` layer
//! (b).
//!
//! The same item fixes the creation FIELD ORDER: `upsert_soi_create_m` takes `fields` (the tagged
//! cells) and `sets` as two lists and feeds all fields before all sets, so filter `{a: 1, b: 2}`
//! with `$set {a: 5}` would come out `b`, `a`. The creation entry must take the cells as ONE ordered
//! list with a per-cell tag ([`CellTag`]), in the order of the `UpsertPlan`'s `post_image`
//! (including the `$inc` entries, which the reference sorts in with the other new fields), NOT the
//! layer order `creation_cells` returns; S2a adds a test of the order at the writer. The writer is
//! not changed here (the tests below split the cells by tag, so they do not see the order).
//!
//! The same item widens `upsert_soi*` and `upsert_inc_on` from `i64` to typed operands (as
//! [`UpdateOp::Inc`] already is: Int32, Int64, Double or Decimal128; the 2026-11-03 ruling already
//! says to extend `upsert_inc` to Decimal128 operands). On a counter, an Int or Decimal operand is
//! a counter increment and a Double is a 400 (`IncDoubleOnCounter`); on a Double base it is a
//! register write; on creation the operand's type sets the cell's type. Implemented: [`Writer::upsert_create`]
//! takes typed operands, a LIST of increments (one stamp for all of them, validated with the
//! creation before anything is written), an empty list, the cells in list order and the filter layer
//! (as `Creation` cells); the `i64` entries (`upsert_soi*`, `upsert_inc*`) stay for the model harness.
//!
//! Typed-`$inc` tests of that item, against the recording (`q7s2.out`): `Int32` + `Int64` gives
//! `Int64`; `Int32` max + 1 gives `Int64` (lines 264-273); `Int64` max + 1 is refused (code 2, line
//! 277); `Int32` 5 + `Int64` 0 gives `5L` and counts as MODIFIED (lines 378-382, reply on 381);
//! `Int32` 5 + `Double` 0 gives `5.0d` and counts as MODIFIED (lines 383-387, reply on 386). If the
//! writer's counter does not promote `Int32` to `Int64` like this, that is a writer bug for W3 to
//! fix, not a deviation, unless the merge model cannot express it, in which case it goes to the
//! manager.
//!
//! # Outcome mapping (for S2a)
//!
//! | Writer result | [`Outcome`] | Response |
//! |---|---|---|
//! | `Ok(Some)` | `Modified` | 200, `modified: true`, the stamp |
//! | `Ok(None)`, or empty effects with a life | `Unchanged` | 200, `modified: false` |
//! | `NoLife` | `Refused(NoLife)` | NOT a 400: no match (matched 0), then the upsert path or `n: 0`. It takes precedence over `Unchanged`: empty effects and no life is `NoLife` |
//! | `Overlap`, `BelowScalar`, `BadValue`, `BadPath`, `RenameOfCounter`, `IncOperandNotANumber`, `IncTargetNotANumber`, `IncTargetIsAContainer`, `IncDoubleOnCounter`, `IncOutOfRange`, `TooManyContributors` (the 65th contributor) | `Refused` | 400 |
//! | `WriterCap` (the 257th writer; 256 allowed) | `Refused(WriterCap)` | 400; goes in `docs/deviations.md` as an S2a item with the item-9 refusals |
//!
//! # S2b item: pipeline updates and field order
//!
//! After `$replaceWith` or `$project` the product emits `Set(top_field, Document)` per changed
//! top-level field and relies on the writer's diff. Check the resulting FIELD ORDER against
//! ADR-265 and the reference recordings, with a test.
//!
//! # No-op test
//!
//! By representation, as for every write ([`Value::same`]): doubles compare by bit pattern
//! (`-0.0` is not `0.0`; a NaN over the same NaN is a no-op), a `Decimal128` by its 16 bytes, an
//! `Int` never equals a `Double`, a type change is a write, `Null` is distinct from unset.
//!
//! That is the test of the WRITER's diff. Whether `$min`, `$max` and `$addToSet` change anything is
//! decided by the product BEFORE emitting an effect, by the reference's own comparison (numeric
//! comparison across types; set membership), NOT by `Value::same`: `$max {n: 5.0}` over `Int 5`
//! changes nothing and yields no effect.
//!
//! # Questions: resolved by ruling, and still open
//!
//! * RESOLVED: `$rename` of a counter is decided at the writer, see above.
//! * RESOLVED: `$mul`/`$min`/`$max` over a counter is `Set(computed)`, see above.
//! * RESOLVED: upserts refuse overlap, several `$inc` on distinct paths; generalisation is S2a's.
//! * RESOLVED: pipeline no-op is by representation (`Value::same`).
//! * RESOLVED: `$currentDate` is one product-clock `now` per update.
//! * RESOLVED: `$rename` of a sub-document holding counters is refused (source or any descendant).
//! * RESOLVED: upsert `$inc` operands stay `Value` (Int32, Int64, Double, Decimal128); the bridge
//!   to the writer is S2a's (next section).
//! * RESOLVED: bypass of the rename check (it is in the writer), `$rename` of a missing source (no
//!   effects), arrays (one outermost `Set`), the upsert contract (a) to (e), the outcome mapping.
//! * RESOLVED: `from_filter` overlap among itself is an `Overlap` on the creation path (as the
//!   reference); the layers compose filter, then `$setOnInsert`, then `$set`, see (b1), (b2).
//! * RESOLVED: a higher-layer path below a NON-document filter value is `BelowScalar` (400, as the
//!   reference); an empty-document filter value gives way to what is set below it.
//! * RESOLVED: `$inc` on a path the filter writes is an `Overlap` refusal on the creation path; the
//!   reference accepts `{a: 5}` with `$inc a` (gives 6) and `{a: {b: 1}}` with `$inc a.c`, recorded
//!   (lines 435, 440) and kept as a deviation.
//! * RESOLVED (supersedes the one-cell-per-top-level-field ruling): creation cells are AS WRITTEN, and
//!   `check_creation` mirrors the writer, see (b1), (b2).
//! * RECORDED (`q7s2-probes/reference-6.0.5/q7s2.out`, with `NOTES.md`): the new-field ORDER of
//!   updates and upserts (lines 143-173, 189-204, invariant 5); the double `$inc` on an integer
//!   field (a Double result, lines 230-247) and on a `Decimal128` (stays `Decimal128`, 15 digits,
//!   line 252); the unrepresentable `Decimal128` total (rounds to 34 digits, or stores `Infinity`,
//!   lines 330-355); `Int64` overflow is refused (line 277). The deviations text follows them.
//! * RECORDED besides (`q7s2b.out`): the Document-valued `$setOnInsert`/`$set` with an `$inc`
//!   below it, `$set` with `$inc` on overlapping paths, the replacement upserts, and `{"a.b": 1}`
//!   with `$inc a`; see (b1), (b2), (e) and the operator table. Probes are `mongosh --quiet
//!   <probe>.js` scripts (see `q8-probes/acc.js` and `q8-probes/pipeline-updates.js`) run against a
//!   MongoDB 6.0 reference server, the output saved under `reference-6.0.5/`.
//! * OPEN, not recorded: the pair `a.1` / `a.01` in one update: the product refuses it as a path
//!   conflict (engine fix pending on main); no reference answer is recorded.

pub use crate::merge_state::{InvalidPath, MStamp, Path, UpdateOp, UpdateRefused, Value, Written};
use crate::merge_state::{UpdateError, Writer};
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::ops::Bound;

/// The effects of one update: an ordered list of per-leaf [`UpdateOp`]s that make ONE write with
/// ONE stamp. See the module docs for the operator table and the invariants.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Effects {
    ops: Vec<UpdateOp>,
    /// The source paths of the renames recorded by [`Effects::rename`], in order.
    renames: Vec<Path>,
}

impl Effects {
    /// No effects: an update that changes nothing.
    pub fn new() -> Self {
        Self::default()
    }

    /// Effects from a ready list, kept in order. A rename cannot come in this way: only
    /// [`Effects::rename`] records one.
    pub fn from_ops(ops: Vec<UpdateOp>) -> Self {
        Self { ops, renames: Vec::new() }
    }

    /// Append an effect, after the ones already there.
    pub fn push(&mut self, op: UpdateOp) -> &mut Self {
        self.ops.push(op);
        self
    }

    /// Append `Set(path, value)`: `$set`, and the computed result of every register operator.
    pub fn set(&mut self, path: Path, value: Value) -> &mut Self {
        self.push(UpdateOp::Set(path, value))
    }

    /// Append `Unset(path)`.
    pub fn unset(&mut self, path: Path) -> &mut Self {
        self.push(UpdateOp::Unset(path))
    }

    /// Append `Inc(path, by)`: the operand as written (never `old + by`).
    pub fn inc(&mut self, path: Path, by: Value) -> &mut Self {
        self.push(UpdateOp::Inc(path, by))
    }

    /// Append `$rename from to`: `Unset(from)` then `Set(to, value)`, where `value` is what the
    /// product read at `from`; `Value::Unset` means the source is absent, and a rename of an absent
    /// source is a no-op: NO effects (a `Set(to, Unset)` would delete the target). The source is
    /// recorded ([`Effects::renames`]) so that `apply` refuses it at the writer when it is, or
    /// holds, a counter ([`UpdateRefused::RenameOfCounter`]).
    pub fn rename(&mut self, from: Path, to: Path, value: Value) -> &mut Self {
        if value == Value::Unset {
            return self;
        }
        self.renames.push(from.clone());
        self.unset(from).set(to, value)
    }

    /// The sources of the recorded renames, in order.
    /// The operators, in order (read-only: a rename enters only through [`Effects::rename`]).
    pub fn ops(&self) -> impl Iterator<Item = &UpdateOp> {
        self.ops.iter()
    }

    pub fn renames(&self) -> &[Path] {
        &self.renames
    }

    /// No effect at all: nothing to write, no stamp.
    pub fn is_empty(&self) -> bool {
        self.ops.is_empty()
    }

    pub fn len(&self) -> usize {
        self.ops.len()
    }

    /// Write the effects as one update with the writer's own clock, through
    /// [`Writer::write_update_renaming`] (the rename check is the writer's). Empty effects write
    /// nothing: [`Outcome::Unchanged`], or `Refused(NoLife)` when no life exists (that takes
    /// precedence).
    pub fn apply(&self, writer: &mut Writer, skew: u64) -> Outcome {
        if self.is_empty() {
            return Self::empty_outcome(writer);
        }
        writer.write_update_renaming(&self.ops, &self.renames, skew).into()
    }

    /// [`Effects::apply`] with the stamp taken from `stamp` (not called for a refusal or a no-op);
    /// a rejected stamp is the `Err`.
    pub fn apply_stamped(
        &self,
        writer: &mut Writer,
        stamp: &mut dyn FnMut() -> MStamp,
    ) -> Result<Outcome, UpdateError> {
        if self.is_empty() {
            return Ok(Self::empty_outcome(writer));
        }
        match writer.write_update_renaming_stamped(&self.ops, &self.renames, stamp) {
            Err(UpdateError::Refused(r)) => Ok(Outcome::Refused(r)),
            Err(e) => Err(e),
            Ok(w) => Ok(Outcome::from(Ok(w))),
        }
    }

    fn empty_outcome(writer: &Writer) -> Outcome {
        if writer.alive().is_empty() {
            Outcome::Refused(UpdateRefused::NoLife)
        } else {
            Outcome::Unchanged
        }
    }
}

impl FromIterator<UpdateOp> for Effects {
    fn from_iter<I: IntoIterator<Item = UpdateOp>>(it: I) -> Self {
        Self { ops: it.into_iter().collect(), renames: Vec::new() }
    }
}

/// How an update ends at the writer: `Ok(Some)`, `Ok(None)` and `Err` of
/// `Result<Option<Written>, UpdateRefused>`, named.
#[derive(Debug, PartialEq)]
pub enum Outcome {
    /// One write, one stamp: the response carries the stamp (`modified: true`).
    Modified(Box<Written>),
    /// Nothing changed: no stamp, no entry (`modified: false`, a 200).
    Unchanged,
    /// Refused, nothing changed: HTTP 400 with the refusal, except `NoLife` (no match, see "Outcome
    /// mapping" in the module docs).
    Refused(UpdateRefused),
}

impl Outcome {
    /// The `modified` flag of the response.
    pub fn modified(&self) -> bool {
        matches!(self, Outcome::Modified(_))
    }

    /// The refusal, when it is one.
    pub fn refusal(&self) -> Option<&UpdateRefused> {
        match self {
            Outcome::Refused(r) => Some(r),
            _ => None,
        }
    }
}

impl From<Result<Option<Written>, UpdateRefused>> for Outcome {
    fn from(r: Result<Option<Written>, UpdateRefused>) -> Self {
        match r {
            Ok(Some(w)) => Outcome::Modified(Box::new(w)),
            Ok(None) => Outcome::Unchanged,
            Err(e) => Outcome::Refused(e),
        }
    }
}

/// The effects of an upsert (`update` with `upsert: true`) when no document matches; the contract
/// is in the module docs, "Upserts". `from_filter` are the filter's equality fields (not `_id`),
/// written as creation cells like `$setOnInsert` and the lowest layer; `set_on_insert` the
/// `$setOnInsert` fields; `set` the `$set` fields and the computed values of the register
/// operators; `inc` the `$inc` operands (an `Int32`, `Int64`, `Decimal128` or `Double`, as
/// [`UpdateOp::Inc`]). On an existing document `from_filter` and `set_on_insert` are ignored and
/// `set`/`inc` are an ordinary update. Several `$inc` on distinct paths are allowed; the storage
/// side (S2a) generalises `Writer::upsert_soi*` (module docs, "S2a work item").
#[derive(Clone, Debug, Default)]
pub struct UpsertEffects {
    pub from_filter: Vec<(Path, Value)>,
    pub set_on_insert: Vec<(Path, Value)>,
    pub set: Vec<(Path, Value)>,
    pub inc: Vec<(Path, Value)>,
}

/// Who wrote a creation cell: a cell that came entirely from the filter and/or `$setOnInsert` is a
/// creation cell (it can be dropped by a later merge); any `$set` part makes it `Plain`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CellTag {
    /// Only from the filter and/or `$setOnInsert`: tagged as a creation cell (`fields` of
    /// `Writer::upsert_soi_create`).
    Creation,
    /// Some part from `$set` (`sets` of `Writer::upsert_soi_create`): untagged.
    Plain,
    /// An `$inc`: the cell's value is the typed operand, no register is written; the field takes
    /// its place in the creation order, the slot is written by the increment write that follows.
    /// Only [`UpsertEffects::creation_list`] produces it.
    Inc,
}

/// One cell of the composed creation, AS WRITTEN: a dotted leaf is a leaf cell at its own path, a
/// Document-valued entry is one Document cell (the writer expands it, map markers included).
#[derive(Clone, Debug, PartialEq)]
pub struct CreationCell {
    pub path: Path,
    pub value: Value,
    pub tag: CellTag,
}

/// What [`UpsertEffects::apply`] wrote: the creation and, when there were increments beside
/// creation cells, the increment write (its own stamp: the later one is the document's).
#[derive(Clone, Debug, PartialEq)]
pub struct UpsertWritten {
    pub created: Written,
    pub incremented: Option<Written>,
}

impl UpsertEffects {
    /// The creation as ONE ordered list, the increments in it: [`UpsertEffects::creation_cells`]
    /// followed by an [`CellTag::Inc`] cell per `inc` entry, then put in the post-image order the
    /// caller names. `order` is the FULL post-image order the product computed (S2b's
    /// `UpsertPlan` `post_image`, new fields sorted at each level, the filter's equality fields
    /// first): it lists the path of EVERY cell, the filter's cells included (a filter field that
    /// a `$set` overrides is one cell, at its place in the post-image, not behind the others).
    /// Empty means the default sequence (filter cells, then `set_on_insert`, `set`, `inc`). With
    /// an order, the cells follow it exactly; an order that leaves out the path of any cell is
    /// [`UpdateRefused::BadPath`], so no cell is placed by a guess.
    pub fn creation_list(&self, order: &[Path]) -> Result<Vec<CreationCell>, UpdateRefused> {
        let mut list = self.creation_cells()?;
        list.extend(self.inc.iter().map(|(p, v)| CreationCell {
            path: p.clone(),
            value: v.clone(),
            tag: CellTag::Inc,
        }));
        if order.is_empty() {
            return Ok(list);
        }
        let mut places: HashMap<&Path, usize> = HashMap::with_capacity(order.len());
        for (at, p) in order.iter().enumerate() {
            places.entry(p).or_insert(at);
        }
        let rank = |c: &CreationCell| places.get(&c.path).copied();
        if list.iter().any(|c| rank(c).is_none()) {
            return Err(UpdateRefused::BadPath(InvalidPath(
                "the field order of the creation leaves out a cell",
            )));
        }
        list.sort_by_key(|c| rank(c));
        Ok(list)
    }

    /// Create the document: [`UpsertEffects::creation_list`] (the checks included), then
    /// [`Writer::upsert_create`]. On a document that already exists the caller applies the
    /// `set` and `inc` lists as an ordinary update ([`Effects`]) and never calls this.
    pub fn apply(
        &self,
        writer: &mut Writer,
        order: &[Path],
        skew: u64,
    ) -> Result<UpsertWritten, UpdateRefused> {
        let cells = self.creation_list(order)?;
        let (created, incremented) = writer.upsert_create(&cells, skew)?;
        Ok(UpsertWritten { created, incremented })
    }

    /// [`UpsertEffects::apply`] with the stamps taken from `stamp` (two for creation cells plus
    /// increments, one otherwise); a rejected stamp is the `Err` and nothing has moved.
    pub fn apply_stamped(
        &self,
        writer: &mut Writer,
        order: &[Path],
        stamp: &mut dyn FnMut() -> MStamp,
    ) -> Result<UpsertWritten, UpdateError> {
        let cells = self.creation_list(order)?;
        let (created, incremented) = writer.upsert_create_stamped(&cells, stamp)?;
        Ok(UpsertWritten { created, incremented })
    }

    /// The PARSE-time check, run on every update and upsert, matched or not: refuse any two paths
    /// of `set_on_insert`, `set` and `inc`, in or across the lists, where one is equal to or below
    /// the other ([`UpdateRefused::Overlap`], the first pair found, in sorted order). It never
    /// looks at `from_filter`: see [`UpsertEffects::check_creation`].
    pub fn check(&self) -> Result<(), UpdateRefused> {
        let mut all: Vec<&Path> =
            self.set_on_insert.iter().chain(&self.set).chain(&self.inc).map(|(p, _)| p).collect();
        first_overlap(&mut all)
    }

    /// The checks of the CREATION path only (no document matched), the writer's own
    /// (`upsert_soi_create_m`): `from_filter` entries that overlap each other, as written or by
    /// their leaves, and an `$inc` equal to, above or below a composed creation cell, are
    /// [`UpdateRefused::Overlap`]; the composition's own refusals (`BelowScalar`) too. Filter
    /// paths starting with `_id` are left out.
    pub fn check_creation(&self) -> Result<(), UpdateRefused> {
        self.compose().map(|_| ())
    }

    /// The creation as cells, AS WRITTEN, in a deterministic order: the composition of "Upserts"
    /// (b2). Runs [`UpsertEffects::check`] and [`UpsertEffects::check_creation`] first. `inc` is not
    /// part of the cells. The `Creation` cells are the `fields`, the `Plain` ones the `sets`, of
    /// `Writer::upsert_soi_create`.
    pub fn creation_cells(&self) -> Result<Vec<CreationCell>, UpdateRefused> {
        self.check()?;
        self.compose()
    }

    /// The composition and the creation-only checks.
    fn compose(&self) -> Result<Vec<CreationCell>, UpdateRefused> {
        let filter: Vec<&(Path, Value)> =
            self.from_filter.iter().filter(|(p, _)| !is_id(p)).collect();
        // filter entries that overlap each other, as written or by their leaves
        let mut written: Vec<&Path> = filter.iter().map(|(p, _)| p).collect();
        first_overlap(&mut written)?;
        let mut leaves = Vec::new();
        for (p, v) in &filter {
            v.check_input_under(p.segments().len())
                .map_err(|e| UpdateRefused::BadValue((*p).clone(), e))?;
            leaf_paths(p, v, &mut leaves)?;
        }
        let mut sorted: Vec<&Path> = leaves.iter().collect();
        first_overlap(&mut sorted)?;

        let mut cells = Cells::default();
        for (p, v) in filter {
            v.check_input_under(p.segments().len())
                .map_err(|e| UpdateRefused::BadValue(p.clone(), e))?;
            cells.place(p, v, CellTag::Creation)?;
        }
        let higher = self
            .set_on_insert
            .iter()
            .map(|(p, v)| (p, v, CellTag::Creation))
            .chain(self.set.iter().map(|(p, v)| (p, v, CellTag::Plain)));
        for (q, v, tag) in higher {
            if is_id(q) {
                return Err(UpdateRefused::BadPath(InvalidPath(
                    "_id is the upsert's key: S2b owns it, not the effects",
                )));
            }
            v.check_input_under(q.segments().len())
                .map_err(|e| UpdateRefused::BadValue(q.clone(), e))?;
            if *v == Value::Unset {
                cells.unset(q);
            } else {
                cells.place(q, v, tag)?;
            }
        }
        let cells = cells.into_list();
        // a merge can nest deeper than either part: check the composed values too
        for c in &cells {
            c.value
                .check_input_under(c.path.segments().len())
                .map_err(|e| UpdateRefused::BadValue(c.path.clone(), e))?;
        }
        // the writer's rule: an `$inc` path must not be equal to, above or below a cell path
        let meets = |q: &Path, c: &Path| q == c || q.is_below(c) || c.is_below(q);
        let incs: BTreeSet<&Path> = self.inc.iter().map(|(q, _)| q).collect();
        let first = cells.iter().find(|c| {
            // those at or below a path are the first ones after it in order
            let from = (Bound::Included(&c.path), Bound::Unbounded);
            incs.range::<Path, _>(from).next().is_some_and(|q| meets(q, &c.path))
                || c.path.ancestors().any(|a| incs.contains(&a))
        });
        if let Some(c) = first
            && let Some((q, _)) = self.inc.iter().find(|(q, _)| meets(q, &c.path))
        {
            return Err(UpdateRefused::Overlap(c.path.clone(), q.clone()));
        }
        Ok(cells)
    }
}

/// The cells of a creation while it is composed: no two of them meet, so a path is below at most
/// one. They are found by their path, and hold their place in the list when one is replaced or
/// removed, so that composing them is not the square of their number.
#[derive(Default)]
struct Cells {
    list: Vec<Option<(Path, Composed, CellTag)>>,
    at: BTreeMap<Path, usize>,
}

impl Cells {
    /// The cell `q` is below.
    fn above(&mut self, q: &Path) -> Option<&mut (Path, Composed, CellTag)> {
        let at = q.ancestors().find_map(|a| self.at.get(&a).copied())?;
        self.list[at].as_mut()
    }

    /// Take out the cells at or below `q`, and answer the place of the first of them.
    fn take(&mut self, q: &Path) -> Option<usize> {
        let gone: Vec<Path> = self
            .at
            .range(q.clone()..)
            .take_while(|(p, _)| *p == q || p.is_below(q))
            .map(|(p, _)| p.clone())
            .collect();
        let places = gone.iter().filter_map(|p| self.at.remove(p));
        places.inspect(|at| self.list[*at] = None).min()
    }

    /// Put `v` at `q`: below a Document cell it merges into it (the cell becomes `Plain` for
    /// `$set`); equal to or above cells it replaces them, in place of the first.
    fn place(&mut self, q: &Path, v: &Value, tag: CellTag) -> Result<(), UpdateRefused> {
        if let Some((path, value, held)) = self.above(q) {
            let below = &q.segments()[path.segments().len()..];
            if !value.put(below, v) {
                return Err(UpdateRefused::BelowScalar(q.clone()));
            }
            if tag == CellTag::Plain {
                *held = CellTag::Plain;
            }
            return Ok(());
        }
        let at = self.take(q).unwrap_or_else(|| {
            self.list.push(None);
            self.list.len() - 1
        });
        self.list[at] = Some((q.clone(), Composed::Whole(v.clone()), tag));
        self.at.insert(q.clone(), at);
        Ok(())
    }

    /// An `$unset` of `q`: the cells at or below it go; inside a Document cell the nested field
    /// goes; absent, or below a scalar, it is a no-op.
    fn unset(&mut self, q: &Path) {
        if let Some((path, value, _)) = self.above(q) {
            let below = &q.segments()[path.segments().len()..];
            value.unset(below);
            return;
        }
        self.take(q);
    }

    fn into_list(self) -> Vec<CreationCell> {
        let cell = |(path, value, tag): (Path, Composed, CellTag)| CreationCell {
            path,
            value: value.into_value(),
            tag,
        };
        self.list.into_iter().flatten().map(cell).collect()
    }
}

/// The value of a cell while it is composed.
enum Composed {
    Whole(Value),
    /// A Document something was put into or taken out of.
    Open(Opened),
}

/// The fields of a Document, found by name. A removed one leaves its place empty.
struct Opened {
    fields: Vec<Option<(String, Composed)>>,
    at: HashMap<String, usize>,
}

impl Composed {
    /// The fields of a Document, opened; `None` for any other value.
    fn open(&mut self) -> Option<&mut Opened> {
        if let Composed::Whole(Value::Document(fields)) = self {
            let fields = std::mem::take(fields);
            let mut at = HashMap::with_capacity(fields.len());
            for (i, (name, _)) in fields.iter().enumerate() {
                at.entry(name.clone()).or_insert(i);
            }
            let whole = |(name, v)| Some((name, Composed::Whole(v)));
            *self = Composed::Open(Opened { fields: fields.into_iter().map(whole).collect(), at });
        }
        match self {
            Composed::Open(opened) => Some(opened),
            Composed::Whole(_) => None,
        }
    }

    /// Put `v` at `segs` inside a Document: an existing field is replaced in place, a new one is
    /// appended, a missing map is created. `false` for a scalar on the way.
    fn put(&mut self, segs: &[String], v: &Value) -> bool {
        let Some((first, rest)) = segs.split_first() else {
            *self = Composed::Whole(v.clone());
            return true;
        };
        let Some(Opened { fields, at }) = self.open() else { return false };
        let i = *at.entry(first.clone()).or_insert_with(|| {
            fields.push(Some((first.clone(), Composed::Whole(Value::Document(Vec::new())))));
            fields.len() - 1
        });
        fields[i].as_mut().is_some_and(|(_, inner)| inner.put(rest, v))
    }

    fn unset(&mut self, segs: &[String]) {
        let Some((first, rest)) = segs.split_first() else { return };
        let Some(Opened { fields, at }) = self.open() else { return };
        if rest.is_empty() {
            if let Some(i) = at.remove(first) {
                fields[i] = None;
            }
        } else if let Some((_, inner)) = at.get(first).and_then(|i| fields[*i].as_mut()) {
            inner.unset(rest);
        }
    }

    fn into_value(self) -> Value {
        match self {
            Composed::Whole(v) => v,
            Composed::Open(Opened { fields, .. }) => {
                let whole = |(name, v): (String, Composed)| (name, v.into_value());
                Value::Document(fields.into_iter().flatten().map(whole).collect())
            }
        }
    }
}

/// Any path whose first segment is `_id`: the upsert's `_id` logic owns it.
fn is_id(p: &Path) -> bool {
    p.segments().first().is_some_and(|s| s == "_id")
}

/// The first pair, in sorted order, where one path is equal to or below the other.
fn first_overlap(paths: &mut [&Path]) -> Result<(), UpdateRefused> {
    // sorted, a path is followed by its extensions, so an overlap is between neighbours
    paths.sort();
    for w in paths.windows(2) {
        if w[0] == w[1] || w[1].is_below(w[0]) {
            return Err(UpdateRefused::Overlap(w[0].clone(), w[1].clone()));
        }
    }
    Ok(())
}

/// The leaf paths of `v` at `p` (a non-empty document is expanded; everything else is a leaf).
fn leaf_paths(p: &Path, v: &Value, out: &mut Vec<Path>) -> Result<(), UpdateRefused> {
    match v {
        Value::Document(fields) if !fields.is_empty() => {
            for (name, fv) in fields {
                let child = Path::new(p.segments().iter().cloned().chain([name.clone()]))
                    .map_err(UpdateRefused::BadPath)?;
                leaf_paths(&child, fv, out)?;
            }
        }
        Value::Unset => {}
        _ => out.push(p.clone()),
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::hlc::Hlc;
    use crate::ids::NodeId;
    use crate::merge_state::{Epoch, JoinOptions, StampError, WriterId};

    fn p(x: &str) -> Path {
        Path::flat(x).unwrap()
    }
    fn np(segs: &[&str]) -> Path {
        Path::new(segs.iter().copied()).unwrap()
    }
    fn i(n: i64) -> Value {
        Value::Int64(n)
    }
    fn st(x: &str) -> Value {
        Value::String(x.into())
    }
    fn wid(b: u8) -> WriterId {
        WriterId { node: NodeId::from_bytes([b; 16]), epoch: Epoch::from_u64(0) }
    }
    fn writer_of(b: u8) -> Writer {
        Writer::new(wid(b), JoinOptions::default())
    }
    fn writer() -> Writer {
        let mut w = writer_of(7);
        w.insert(&[(p("x"), i(1)), (p("n"), i(10))], 0).unwrap();
        w
    }
    /// A refusal leaves the state and the clock as they were.
    fn untouched(w: &Writer, before: &(crate::merge_state::MergeState, Hlc)) {
        assert_eq!(w.state, before.0);
        assert_eq!(w.clock, before.1);
    }
    fn snap(w: &Writer) -> (crate::merge_state::MergeState, Hlc) {
        (w.state.clone(), w.clock)
    }

    #[test]
    fn effects_keep_operator_order_and_are_deterministic() {
        let build = || {
            let mut e = Effects::new();
            e.set(p("b"), i(1)).inc(p("n"), i(5)).unset(p("a"));
            e
        };
        let (a, b) = (build(), build());
        assert_eq!(a.len(), 3);
        assert!(matches!(a.ops[0], UpdateOp::Set(..)));
        assert!(matches!(a.ops[1], UpdateOp::Inc(..)));
        assert!(matches!(a.ops[2], UpdateOp::Unset(..)));
        assert_eq!(format!("{:?}", a.ops), format!("{:?}", b.ops));
    }

    #[test]
    fn rename_is_unset_then_set_on_disjoint_paths() {
        let mut e = Effects::new();
        e.rename(p("a"), p("b"), i(3));
        match e.ops.as_slice() {
            [UpdateOp::Unset(from), UpdateOp::Set(to, Value::Int64(3))] => {
                assert_eq!((from, to), (&p("a"), &p("b")));
            }
            o => panic!("{o:?}"),
        }
        assert_eq!(e.renames(), &[p("a")]);
    }

    #[test]
    fn a_rename_of_a_missing_source_has_no_effects_and_keeps_the_target() {
        let mut w = writer();
        w.write_set(&p("t"), st("keep"), 0).unwrap();
        let before = snap(&w);
        let mut e = Effects::new();
        e.rename(p("gone"), p("t"), Value::Unset);
        assert!(e.is_empty());
        assert!(e.renames().is_empty());
        assert_eq!(e.apply(&mut w, 0), Outcome::Unchanged);
        untouched(&w, &before);
        assert_eq!(w.visible().unwrap()[&p("t")], st("keep"));
    }

    #[test]
    fn a_dotted_name_is_one_segment() {
        let path = Path::new(["a.b"]).unwrap();
        assert_eq!(path.segments().len(), 1);
        let mut e = Effects::new();
        e.set(path.clone(), i(1));
        assert!(matches!(&e.ops[0], UpdateOp::Set(q, _) if *q == path));
    }

    #[test]
    fn empty_effects_write_nothing_and_no_life_wins() {
        let mut w = writer();
        let before = snap(&w);
        let o = Effects::new().apply(&mut w, 0);
        assert_eq!(o, Outcome::Unchanged);
        assert!(!o.modified());
        untouched(&w, &before);
        // no life: NoLife takes precedence over Unchanged, plain and stamped
        let mut empty = writer_of(1);
        assert_eq!(Effects::new().apply(&mut empty, 0), Outcome::Refused(UpdateRefused::NoLife));
        let mut called = false;
        let mut stamp = || {
            called = true;
            unreachable!()
        };
        let o = Effects::new().apply_stamped(&mut empty, &mut stamp).unwrap();
        assert_eq!(o, Outcome::Refused(UpdateRefused::NoLife));
        assert!(!called);
    }

    #[test]
    fn outcomes_map_modified_unchanged_and_refused() {
        let mut w = writer();
        let mut e = Effects::new();
        e.inc(p("n"), i(5)).set(p("y"), i(2));
        assert!(e.apply(&mut w, 0).modified());
        // the same value again is a no-op, not a refusal
        let again = Effects::from_ops(vec![UpdateOp::Set(p("y"), i(2))]).apply(&mut w, 0);
        assert_eq!(again, Outcome::Unchanged);
        // overlapping paths refuse the whole update, the clock does not move
        let before = snap(&w);
        let mut bad = Effects::new();
        bad.set(p("y"), i(3)).set(np(&["y", "z"]), i(1));
        let o = bad.apply(&mut w, 0);
        assert!(matches!(o.refusal(), Some(UpdateRefused::Overlap(..))));
        untouched(&w, &before);
        // a double against an integer counter is a refusal
        let o = Effects::from_ops(vec![UpdateOp::Inc(p("n"), Value::Double(1.5))]).apply(&mut w, 0);
        assert!(matches!(o.refusal(), Some(UpdateRefused::IncDoubleOnCounter(_))));
        untouched(&w, &before);
    }

    #[test]
    fn a_counter_rename_is_refused_before_any_write_or_clock_move() {
        let mut w = writer(); // n is a plain Int64 until it is incremented
        w.write_inc(&p("n"), 1, 0).unwrap(); // n now holds a slot
        let before = snap(&w);
        let mut e = Effects::new();
        e.rename(p("n"), p("m"), i(11));
        assert_eq!(e.len(), 2);
        let o = e.apply(&mut w, 0);
        assert_eq!(o.refusal(), Some(&UpdateRefused::RenameOfCounter(p("n"))));
        untouched(&w, &before);
        // stamped: refused, the stamp closure is never called
        let mut called = false;
        let mut stamp = || {
            called = true;
            unreachable!()
        };
        let o = e.apply_stamped(&mut w, &mut stamp).unwrap();
        assert_eq!(o.refusal(), Some(&UpdateRefused::RenameOfCounter(p("n"))));
        assert!(!called);
        untouched(&w, &before);
        // a string, a double: renamed
        w.write_set(&p("s"), st("v"), 0).unwrap();
        w.write_set(&p("d"), Value::Double(1.5), 0).unwrap();
        let mut r = Effects::new();
        r.rename(p("s"), p("s2"), st("v"));
        assert!(r.apply(&mut w, 0).modified());
        let mut r = Effects::new();
        r.rename(p("d"), p("d2"), Value::Double(1.5));
        assert!(r.apply(&mut w, 0).modified());
    }

    #[test]
    fn apply_stamped_passes_a_stamp_error_through_and_refusals_never_call_it() {
        let mut w = writer();
        let before = snap(&w);
        let other = MStamp { hlc: Hlc::new(1, 0), writer: wid(9) };
        let mut stamp = || other;
        let mut e = Effects::new();
        e.set(p("y"), i(2));
        let r = e.apply_stamped(&mut w, &mut stamp);
        assert!(matches!(
            r,
            Err(UpdateError::Stamp(StampError::OtherWriter { stamp, .. })) if stamp == wid(9)
        ));
        untouched(&w, &before);
        // an overlap is refused before the closure is asked for a stamp
        let mut called = false;
        let mut stamp = || {
            called = true;
            other
        };
        let mut bad = Effects::new();
        bad.set(p("y"), i(1)).set(np(&["y", "z"]), i(1));
        let o = bad.apply_stamped(&mut w, &mut stamp).unwrap();
        assert!(matches!(o.refusal(), Some(UpdateRefused::Overlap(..))));
        assert!(!called);
    }

    #[test]
    fn rename_of_a_sub_document_with_an_incremented_field_is_refused_and_onto_a_counter_is_a_set() {
        let mut w = writer();
        let doc = Value::Document(vec![("c".into(), i(1)), ("t".into(), st("v"))]);
        w.write_set(&p("sub"), doc.clone(), 0).unwrap();
        // the sub-document holds only plain numbers: it is renamed (on a copy)
        let mut plain = w.clone();
        let mut e = Effects::new();
        e.rename(p("sub"), p("moved"), doc.clone());
        assert!(e.apply(&mut plain, 0).modified());
        let got = plain.visible().unwrap();
        assert!(
            got.keys().all(|k| *k != p("sub") && !k.is_below(&p("sub"))),
            "the source stays: {got:?}"
        );
        assert_eq!(got.get(&np(&["moved", "c"])), Some(&i(1)));
        // one incremented field below it makes the whole sub-document a refusal
        w.write_inc(&np(&["sub", "c"]), 1, 0).unwrap();
        let before = snap(&w);
        let mut e = Effects::new();
        e.rename(p("sub"), p("moved"), doc);
        let o = e.apply(&mut w, 0);
        assert_eq!(o.refusal(), Some(&UpdateRefused::RenameOfCounter(p("sub"))));
        untouched(&w, &before);
        // onto a counter path: allowed (a Set folds), the source is a string
        w.write_set(&p("s"), st("v"), 0).unwrap();
        let mut r = Effects::new();
        r.rename(p("s"), p("n"), st("v"));
        assert!(r.apply(&mut w, 0).modified());
        assert_eq!(w.visible().unwrap()[&p("n")], st("v"));
        // onto an INCREMENTED counter, the source a plain number: a `Set` that folds, so the
        // target reads the source's value and not the base plus the slot
        let mut w = writer();
        w.write_inc(&p("n"), 5, 0).unwrap();
        assert_eq!(w.visible().unwrap()[&p("n")], i(15));
        w.write_set(&p("k"), i(7), 0).unwrap();
        let mut r = Effects::new();
        r.rename(p("k"), p("n"), i(7));
        assert!(r.apply(&mut w, 0).modified());
        let got = w.visible().unwrap();
        assert_eq!(got[&p("n")], i(7));
        assert_eq!(got.get(&p("k")), None);
    }

    #[test]
    fn a_one_segment_dotted_field_holding_an_int_does_not_block_renaming_its_prefix() {
        let mut w = writer_of(3);
        w.insert(&[(p("a"), st("s")), (np(&["a.b"]), i(1))], 0).unwrap();
        // the one-segment `a.b` is incremented: it is not below `a`, so `a` is renamed
        w.write_inc(&np(&["a.b"]), 1, 0).unwrap();
        assert!(w.is_incremented_number_at_or_under(&np(&["a.b"])));
        assert!(!w.is_incremented_number_at_or_under(&p("a")));
        let mut e = Effects::new();
        e.rename(p("a"), p("z"), st("s"));
        assert!(e.apply(&mut w, 0).modified());
    }

    #[test]
    fn a_plain_field_inserted_again_after_a_delete_is_renamed() {
        // `n` is incremented, the document is deleted and inserted again with a plain `n`. The
        // deleted life's slot is not in the state any more: a join drops the cells of dead lives
        // (`join.rs`, `out.slots.retain` over the alive lives) and a local write normalises its
        // result as a join does (D11), so the `alive` filter of
        // `is_incremented_number_at_or_under` cannot be observed through a writer: a mutant that
        // counts the slots of dead lives is EQUIVALENT for every normalised state (every state a writer
        // or a join produces), and a hand-built state would be dishonest.
        let mut w = writer();
        w.write_inc(&p("n"), 1, 0).unwrap();
        w.write_delete(0).unwrap();
        w.insert(&[(p("x"), i(2)), (p("n"), i(2))], 0).unwrap();
        assert!(w.state.slots.keys().all(|k| k.1 != p("n")), "no slot of the dead life is held");
        assert!(!w.is_incremented_number_at_or_under(&p("n")));
        let mut e = Effects::new();
        e.rename(p("n"), p("m"), i(2));
        assert!(e.apply(&mut w, 0).modified());
        assert_eq!(w.visible().unwrap().get(&p("m")), Some(&i(2)));
        // the source is absent: the rename has no effects
        let mut e = Effects::new();
        e.rename(p("gone"), p("m2"), Value::Unset);
        assert_eq!(e.apply(&mut w, 0), Outcome::Unchanged);
    }

    #[test]
    fn u2_unseen_increments_that_reappear_make_the_rename_a_refusal() {
        let mut w2 = writer();
        let mut w1 = writer_of(8);
        w1.receive(&w2.state);
        // w1 makes the first increment of `u`; w2 has not seen it and sees no `u`
        w1.write_inc(&p("u"), 1, 0).unwrap();
        let mut gone = Effects::new();
        gone.rename(p("u"), p("v"), Value::Unset);
        assert_eq!(gone.apply(&mut w2, 0), Outcome::Unchanged);
        // the increment reaches w2: it now sees a counter at `u`
        w2.receive(&w1.state);
        let before = snap(&w2);
        let mut e = Effects::new();
        e.rename(p("u"), p("v"), i(1));
        assert_eq!(e.apply(&mut w2, 0).refusal(), Some(&UpdateRefused::RenameOfCounter(p("u"))));
        untouched(&w2, &before);
    }

    #[test]
    fn paths_through_an_array_are_one_set_of_the_outermost_array() {
        let mut w = writer();
        w.write_set(&p("a"), Value::Array(vec![i(5), i(6)]), 0).unwrap();
        // `$set {"a.0": 1, "a.1": 2}` as one Set of the array: accepted
        let mut ok = w.clone();
        let mut one = Effects::new();
        one.set(p("a"), Value::Array(vec![i(1), i(2)]));
        assert!(one.apply(&mut ok, 0).modified());
        assert_eq!(ok.visible().unwrap()[&p("a")], Value::Array(vec![i(1), i(2)]));
        // two leaf Sets are below an array
        let before = snap(&w);
        let mut naive = Effects::new();
        naive.set(np(&["a", "0"]), i(1)).set(np(&["a", "1"]), i(2));
        let o = naive.apply(&mut w, 0);
        assert!(matches!(o.refusal(), Some(UpdateRefused::BelowScalar(_))));
        // the array and an element together are an overlap
        let mut both = Effects::new();
        both.set(p("a"), Value::Array(vec![i(1)])).set(np(&["a", "0"]), i(1));
        assert!(matches!(both.apply(&mut w, 0).refusal(), Some(UpdateRefused::Overlap(..))));
        untouched(&w, &before);
    }

    #[test]
    fn upsert_effects_shape_and_overlap_refusal() {
        let u = UpsertEffects {
            from_filter: vec![(p("f"), i(5))],
            set_on_insert: vec![(p("a"), i(1))],
            set: vec![(p("b"), i(2))],
            inc: vec![(p("c"), i(1)), (p("d"), Value::Double(0.5))],
        };
        assert!(u.check().is_ok(), "several $inc on distinct paths are allowed");
        assert!(UpsertEffects::default().check().is_ok(), "an empty upsert is valid");
        let same = UpsertEffects { inc: vec![(p("a"), i(1))], ..u.clone() };
        assert!(matches!(same.check(), Err(UpdateRefused::Overlap(..))));
        let below = UpsertEffects { set: vec![(np(&["c", "x"]), i(1))], ..u.clone() };
        assert!(matches!(below.check(), Err(UpdateRefused::Overlap(..))));
        let twice = UpsertEffects { inc: vec![(p("c"), i(1)), (p("c"), i(2))], ..u.clone() };
        assert!(matches!(twice.check(), Err(UpdateRefused::Overlap(..))));
        // the filter layer is the lowest: a $set or a $setOnInsert on its path is fine, and an
        // $inc on an unrelated path
        let over = UpsertEffects {
            set: vec![(p("f"), i(9))],
            set_on_insert: vec![(p("g"), i(1))],
            from_filter: vec![(p("f"), i(5)), (p("g"), i(5)), (p("h"), i(5))],
            inc: vec![(p("k"), i(1))],
        };
        assert!(over.check().is_ok());
    }

    #[test]
    fn the_no_op_test_is_by_representation() {
        let same = |a: Option<&Value>, b: &Value| Value::same(a, b);
        assert!(!same(Some(&Value::Double(0.0)), &Value::Double(-0.0)));
        let nan = Value::Double(f64::NAN);
        assert!(same(Some(&nan), &nan));
        assert!(!same(Some(&Value::Decimal128([1; 16])), &Value::Decimal128([2; 16])));
        assert!(!same(Some(&i(2)), &Value::Double(2.0)));
        assert!(!same(Some(&Value::Int32(2)), &i(2)));
        assert!(!same(None, &Value::Null));
        assert!(same(None, &Value::Unset));
    }

    fn cell(path: Path, value: Value, tag: CellTag) -> CreationCell {
        CreationCell { path, value, tag }
    }
    fn filter(f: Vec<(Path, Value)>) -> UpsertEffects {
        UpsertEffects { from_filter: f, ..Default::default() }
    }
    fn dc(f: Vec<(&str, Value)>) -> Value {
        Value::Document(f.into_iter().map(|(k, v)| (k.to_string(), v)).collect())
    }

    /// Create the document through the writer's creation entries, as S2a will: the `Creation`
    /// cells are `fields`, the `Plain` ones `sets`, the first `$inc` follows. With no `$inc` the
    /// writer still wants an `inc_path` to validate (S2a item (a)): a path that meets nothing.
    /// `None` when the writer refuses any step.
    fn through_the_writer(u: &UpsertEffects, cells: &[CreationCell]) -> Option<Writer> {
        let mut w = writer_of(5);
        let part = |t: CellTag| -> Vec<(Path, Value)> {
            cells.iter().filter(|c| c.tag == t).map(|c| (c.path.clone(), c.value.clone())).collect()
        };
        let none = p("__no_inc__");
        let inc_path = u.inc.first().map(|(q, _)| q).unwrap_or(&none);
        let made =
            w.upsert_soi_create(&part(CellTag::Creation), inc_path, &part(CellTag::Plain), 0)?;
        for (q, by) in &u.inc {
            let Value::Int64(n) = by else { panic!("tests use Int64 operands") };
            w.upsert_inc_on(made.stamp, q, *n, 0)?;
        }
        Some(w)
    }

    #[test]
    fn composition_is_as_written_one_cell_per_entry_with_its_tag() {
        let u = UpsertEffects {
            from_filter: vec![(np(&["a", "b"]), i(1)), (p("d"), dc(vec![("x", i(1))]))],
            set_on_insert: vec![(p("s"), i(2)), (p("m"), dc(vec![("x", i(1))]))],
            set: vec![(p("t"), i(3)), (np(&["u", "v"]), i(4))],
            inc: vec![],
        };
        let cells = u.creation_cells().unwrap();
        assert_eq!(
            cells,
            vec![
                cell(np(&["a", "b"]), i(1), CellTag::Creation),
                cell(p("d"), dc(vec![("x", i(1))]), CellTag::Creation),
                cell(p("s"), i(2), CellTag::Creation),
                cell(p("m"), dc(vec![("x", i(1))]), CellTag::Creation),
                cell(p("t"), i(3), CellTag::Plain),
                cell(np(&["u", "v"]), i(4), CellTag::Plain),
            ]
        );
        let w = through_the_writer(&u, &cells).expect("the writer accepts the creation");
        let v = w.visible().unwrap();
        assert_eq!((v[&np(&["a", "b"])].clone(), v[&np(&["d", "x"])].clone()), (i(1), i(1)));
        assert_eq!((v[&np(&["m", "x"])].clone(), v[&np(&["u", "v"])].clone()), (i(1), i(4)));
        assert!(UpsertEffects::default().creation_cells().unwrap().is_empty());
    }

    #[test]
    fn a_higher_layer_equal_to_or_above_a_cell_overrides_it_in_place() {
        let eq = UpsertEffects { set: vec![(p("f"), i(9))], ..filter(vec![(p("f"), i(5))]) };
        let cells = eq.creation_cells().unwrap();
        assert_eq!(cells, vec![cell(p("f"), i(9), CellTag::Plain)]);
        assert_eq!(through_the_writer(&eq, &cells).unwrap().visible().unwrap()[&p("f")], i(9));
        let soi =
            UpsertEffects { set_on_insert: vec![(p("f"), i(8))], ..filter(vec![(p("f"), i(5))]) };
        assert_eq!(soi.creation_cells().unwrap(), vec![cell(p("f"), i(8), CellTag::Creation)]);
        // filter {"a.b": 1} with $set {a: {c: 2}} gives the cell a = {c: 2}
        let anc = UpsertEffects {
            set: vec![(p("a"), dc(vec![("c", i(2))]))],
            ..filter(vec![(np(&["a", "b"]), i(1))])
        };
        let cells = anc.creation_cells().unwrap();
        assert_eq!(cells, vec![cell(p("a"), dc(vec![("c", i(2))]), CellTag::Plain)]);
        let v = through_the_writer(&anc, &cells).unwrap().visible().unwrap();
        assert_eq!(v[&np(&["a", "c"])], i(2));
        assert!(!v.contains_key(&np(&["a", "b"])));
    }

    #[test]
    fn a_higher_layer_below_a_document_cell_merges_into_it() {
        // filter {a: {x: 1}} with $set {"a.y": 2}: the cell a = {x: 1, y: 2}, Plain
        let u = UpsertEffects {
            set: vec![(np(&["a", "y"]), i(2))],
            ..filter(vec![(p("a"), dc(vec![("x", i(1))]))])
        };
        let cells = u.creation_cells().unwrap();
        assert_eq!(cells, vec![cell(p("a"), dc(vec![("x", i(1)), ("y", i(2))]), CellTag::Plain)]);
        let v = through_the_writer(&u, &cells).unwrap().visible().unwrap();
        assert_eq!((v[&np(&["a", "x"])].clone(), v[&np(&["a", "y"])].clone()), (i(1), i(2)));
        // $setOnInsert below a filter Document stays a creation cell
        let soi = UpsertEffects {
            set_on_insert: vec![(np(&["a", "y"]), i(2))],
            ..filter(vec![(p("a"), dc(vec![("x", i(1))]))])
        };
        assert_eq!(soi.creation_cells().unwrap()[0].tag, CellTag::Creation);
        // an empty filter document gives way
        let e = UpsertEffects {
            set: vec![(np(&["a", "y"]), i(2))],
            ..filter(vec![(p("a"), dc(vec![]))])
        };
        assert_eq!(
            e.creation_cells().unwrap(),
            vec![cell(p("a"), dc(vec![("y", i(2))]), CellTag::Plain)]
        );
        // below a scalar is refused
        let bad =
            UpsertEffects { set: vec![(np(&["a", "y"]), i(2))], ..filter(vec![(p("a"), i(5))]) };
        assert_eq!(bad.creation_cells(), Err(UpdateRefused::BelowScalar(np(&["a", "y"]))));
    }

    #[test]
    fn an_unset_through_a_scalar_is_a_no_op_and_an_unset_of_a_cell_removes_it() {
        let through = UpsertEffects {
            set: vec![(np(&["a", "y"]), Value::Unset)],
            ..filter(vec![(p("a"), i(5))])
        };
        assert_eq!(through.creation_cells().unwrap(), vec![cell(p("a"), i(5), CellTag::Creation)]);
        let missing = UpsertEffects {
            set: vec![(np(&["q", "y"]), Value::Unset)],
            ..filter(vec![(p("a"), i(5))])
        };
        assert_eq!(missing.creation_cells().unwrap(), vec![cell(p("a"), i(5), CellTag::Creation)]);
        let removes = UpsertEffects {
            set: vec![(p("a"), Value::Unset)],
            ..filter(vec![(p("a"), i(5)), (p("b"), i(6))])
        };
        assert_eq!(removes.creation_cells().unwrap(), vec![cell(p("b"), i(6), CellTag::Creation)]);
        // inside a Document cell
        let inner = UpsertEffects {
            set: vec![(np(&["a", "x"]), Value::Unset)],
            ..filter(vec![(p("a"), dc(vec![("x", i(1)), ("y", i(2))]))])
        };
        assert_eq!(
            inner.creation_cells().unwrap(),
            vec![cell(p("a"), dc(vec![("y", i(2))]), CellTag::Creation)]
        );
    }

    #[test]
    fn the_order_is_filter_order_overrides_in_place_and_new_cells_as_listed() {
        let u = UpsertEffects {
            from_filter: vec![(p("z"), i(1)), (p("a"), i(2)), (p("m"), i(3))],
            set_on_insert: vec![(p("c"), i(4))],
            set: vec![(p("a"), i(9)), (p("b"), i(5))],
            inc: vec![],
        };
        let cells = u.creation_cells().unwrap();
        let names: Vec<String> = cells.iter().map(|c| c.path.segments()[0].clone()).collect();
        assert_eq!(names, ["z", "a", "m", "c", "b"]);
        assert_eq!(cells[1].value, i(9));
    }

    #[test]
    fn any_filter_path_starting_with_id_is_left_out() {
        let u = filter(vec![(p("_id"), i(1)), (np(&["_id", "x"]), i(1)), (p("a"), i(2))]);
        assert!(u.check_creation().is_ok());
        assert_eq!(u.creation_cells().unwrap(), vec![cell(p("a"), i(2), CellTag::Creation)]);
    }

    #[test]
    fn filter_entries_that_overlap_each_other_are_refused_on_creation_only() {
        let twice = filter(vec![(p("a"), i(1)), (p("a"), i(2))]);
        assert!(matches!(twice.check_creation(), Err(UpdateRefused::Overlap(..))));
        assert!(twice.check().is_ok(), "the parse-time check never looks at the filter");
        let nested = filter(vec![(p("a"), i(1)), (np(&["a", "b"]), i(2))]);
        assert!(matches!(nested.creation_cells(), Err(UpdateRefused::Overlap(..))));
        // by their leaves: a: {b: 1} with "a.b"
        let spelled = filter(vec![(p("a"), dc(vec![("b", i(1))])), (np(&["a", "b"]), i(2))]);
        assert!(matches!(spelled.check_creation(), Err(UpdateRefused::Overlap(..))));
        let disjoint = filter(vec![(np(&["a", "b"]), i(1)), (np(&["a", "c"]), i(2))]);
        assert!(disjoint.check_creation().is_ok());
    }

    /// Every case the contract accepts the writer accepts, and every case it refuses for an `$inc`
    /// the writer would refuse on the same cells, or the case is refused up front.
    #[test]
    fn the_checks_and_the_writer_agree_on_every_inc_case() {
        let ab = np(&["a", "b"]);
        let (ax, an, ac) = (np(&["a", "x"]), np(&["a", "n"]), np(&["a", "c"]));
        // (name, upsert, accepted)
        let cases: Vec<(&str, UpsertEffects, bool)> = vec![
            (
                "$set a.x + $inc a.n",
                UpsertEffects {
                    set: vec![(ax.clone(), i(1))],
                    inc: vec![(an.clone(), i(1))],
                    ..Default::default()
                },
                true,
            ),
            (
                "filter a.b + $inc a.c",
                UpsertEffects { inc: vec![(ac.clone(), i(1))], ..filter(vec![(ab.clone(), i(1))]) },
                true,
            ),
            (
                "filter {a:{b:1}} + $inc a.c",
                UpsertEffects {
                    inc: vec![(ac.clone(), i(1))],
                    ..filter(vec![(p("a"), dc(vec![("b", i(1))]))])
                },
                false,
            ),
            (
                "filter a:5 + $inc a",
                UpsertEffects { inc: vec![(p("a"), i(1))], ..filter(vec![(p("a"), i(5))]) },
                false,
            ),
            (
                "filter a.b + $inc a (above)",
                UpsertEffects { inc: vec![(p("a"), i(1))], ..filter(vec![(ab.clone(), i(1))]) },
                false,
            ),
            (
                "filter a.b + $inc a.b (equal)",
                UpsertEffects { inc: vec![(ab.clone(), i(1))], ..filter(vec![(ab.clone(), i(1))]) },
                false,
            ),
            (
                "filter a.b + $inc a.b.k (below a leaf)",
                UpsertEffects {
                    inc: vec![(np(&["a", "b", "k"]), i(1))],
                    ..filter(vec![(ab.clone(), i(1))])
                },
                false,
            ),
            (
                "unrelated $inc",
                UpsertEffects { inc: vec![(p("n"), i(1))], ..filter(vec![(p("f"), i(2))]) },
                true,
            ),
        ];
        for (name, u, accepted) in cases {
            if accepted {
                let cells = u.creation_cells().unwrap_or_else(|e| panic!("{name}: {e}"));
                let w = through_the_writer(&u, &cells)
                    .unwrap_or_else(|| panic!("{name}: the writer refuses what the check accepts"));
                if name.starts_with("$set a.x") {
                    // created and read back
                    let v = w.visible().unwrap();
                    assert_eq!((v[&ax].clone(), v[&an.clone()].clone()), (i(1), i(1)));
                }
            } else {
                assert!(u.creation_cells().is_err(), "{name}: refused up front");
                // the writer refuses the same cells (composed without the inc check)
                let mut bare = u.clone();
                let inc = std::mem::take(&mut bare.inc);
                let cells = bare.creation_cells().unwrap();
                let mut w = writer_of(5);
                let fields: Vec<_> = cells
                    .iter()
                    .filter(|c| c.tag == CellTag::Creation)
                    .map(|c| (c.path.clone(), c.value.clone()))
                    .collect();
                let refused = w.upsert_soi_create(&fields, &inc[0].0, &[], 0).is_none();
                assert!(refused, "{name}: the writer accepts what the check refuses");
            }
        }
    }

    #[test]
    fn an_inc_on_a_path_the_filter_writes_is_refused_on_creation_but_not_when_matched() {
        let on = UpsertEffects { inc: vec![(p("a"), i(1))], ..filter(vec![(p("a"), i(5))]) };
        assert_eq!(on.check_creation(), Err(UpdateRefused::Overlap(p("a"), p("a"))));
        assert!(on.creation_cells().is_err());
        // a MATCHED upsert is an ordinary update: the parse-time check accepts it
        assert!(on.check().is_ok());
    }

    #[test]
    fn a_value_the_writer_would_refuse_is_refused_before_it() {
        let bad = |v: Value| UpsertEffects { set: vec![(p("a"), v)], ..Default::default() };
        // a repeated field name
        let repeated = bad(dc(vec![("x", i(1)), ("x", i(2))]));
        assert!(matches!(repeated.creation_cells(), Err(UpdateRefused::BadValue(..))));
        // a NUL in a field name
        let nul = bad(dc(vec![("x\0y", i(1))]));
        assert!(matches!(nul.creation_cells(), Err(UpdateRefused::BadValue(..))));
        // a map marker inside a value
        let marker = bad(dc(vec![("x", Value::Map)]));
        assert!(matches!(marker.creation_cells(), Err(UpdateRefused::BadValue(..))));
        // nesting past the depth limit (101 levels)
        let mut deep = i(1);
        for _ in 0..101 {
            deep = dc(vec![("k", deep)]);
        }
        assert!(matches!(bad(deep.clone()).creation_cells(), Err(UpdateRefused::BadValue(..))));
        // the same in the filter and in $setOnInsert
        let f = filter(vec![(p("a"), deep.clone())]);
        assert!(matches!(f.creation_cells(), Err(UpdateRefused::BadValue(..))));
        let soi =
            UpsertEffects { set_on_insert: vec![(p("a"), marker_doc())], ..Default::default() };
        assert!(matches!(soi.creation_cells(), Err(UpdateRefused::BadValue(..))));
        // a legal value passes, and the writer agrees
        let ok = bad(dc(vec![("x", i(1))]));
        let cells = ok.creation_cells().unwrap();
        assert!(through_the_writer(&ok, &cells).is_some());
    }
    fn marker_doc() -> Value {
        Value::Document(vec![("x".to_string(), Value::Map)])
    }

    #[test]
    fn an_id_in_a_higher_layer_is_refused_as_a_bad_path() {
        for path in [p("_id"), np(&["_id", "x"])] {
            let set = UpsertEffects { set: vec![(path.clone(), i(1))], ..Default::default() };
            assert!(matches!(set.creation_cells(), Err(UpdateRefused::BadPath(_))));
            let soi =
                UpsertEffects { set_on_insert: vec![(path.clone(), i(1))], ..Default::default() };
            assert!(matches!(soi.creation_cells(), Err(UpdateRefused::BadPath(_))));
            let unset = UpsertEffects { set: vec![(path, Value::Unset)], ..Default::default() };
            assert!(matches!(unset.creation_cells(), Err(UpdateRefused::BadPath(_))));
        }
        // a filter on _id stays silently left out
        assert!(filter(vec![(p("_id"), i(1))]).creation_cells().unwrap().is_empty());
    }
}
