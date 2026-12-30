# Change Streams

[← Documentation index](README.md)

Subscribe to changes as they happen — on a single node, with no replica set.

> **Looking for webhooks?** A change stream needs the client to open and hold a
> WebSocket. Registering a URL and having the node **push** to it is
> [Webhooks](webhooks.md). The events are the same; the direction is not.

Implemented in `kimmy-storage/src/watch.rs` and `kimmy-api/src/watch.rs`.

---

## Using them

```bash
# One collection
websocat "ws://localhost:7878/v1/db/shop/coll/orders/watch?full_document=true" \
  -H "Authorization: Bearer $TOKEN"

# Every collection in one database
websocat "ws://localhost:7878/v1/db/shop/watch?full_document=true" \
  -H "Authorization: Bearer $TOKEN"

# Every database on the node
websocat "ws://localhost:7878/v1/watch?full_document=true" \
  -H "Authorization: Bearer $TOKEN"
```

Database- and cluster-scoped streams include `"database"` and `"collection"` on
each change event so the consumer knows which collection changed. Dropping a
single collection does not invalidate a database- or cluster-scoped stream.
Database scope requires `watch` over `db.*` (`collection: "*"`), and cluster
scope requires `watch` over `*.*` (or `admin`). A database that does not exist
yet can be watched, deliberately: the stream opens, and delivers the database's
writes once there are any.

- **The system database.** On cluster scope, events from `__kimmy` are omitted
  unless the caller is authorized to watch `__kimmy`
  ([ADR-079](decisions.md)), and so are events of a collection the member can no
  longer name (one dropped since), unless the caller may watch all of
  `__kimmy`. Database scope leaves out a collection it can no longer name. A
  stream that met a collection before it was dropped may go on naming the events
  it reads of it afterwards by the name it had then (below).
- **Names a client uses.** An event is named by the name a client uses for its
  collection, as a listing names it. Where a name is served by a hidden physical
  collection (the stage a replacing `$out` bound to it, or the physical
  collection of a recreated name, [ADR-272](decisions.md)), its events carry the
  name, not the physical one. A collection whose definition is gone (one
  dropped) is one the member can no longer name (above) to a stream that first
  meets it after that, as a replay does: a database stream leaves its events
  out, and a cluster stream sends them only to a caller who may watch all of
  `__kimmy`, with no `"database"` or `"collection"`. A stream keeps the name of
  a collection that is not hidden from when it first meets it, so one that met
  such a collection before it was dropped may go on delivering the events it
  reads of it afterwards under that name.
- **Staging traffic is never delivered.** A database or cluster stream delivers
  an entry of a hidden physical collection only while it is the one its name is
  served by on this member, and only one stamped above the event that made it so
  (the bind, or the recreation). A stage being filled, a stage that never serves
  its name (one that lost, one abandoned) and one bound away by a later `$out`
  say nothing, and neither do a stage's writes made before its bind, whenever a
  stream reads them: before the bind, after it, or in a replay. A bind or an
  abandon is never an event. Nor does the collection a bind or a recreation
  replaced say anything once the bind or the recreation is visible on this
  member: what a stream reads of it after that is left out, even for a caller
  who may watch `__kimmy`, and that includes its writes stamped below the bind.
  Streams deliver the entries of the physical collection the name is served by,
  and of no other. So whether such a write was delivered depends on whether this
  member read it before it applied the bind: read before, it was; read after, it
  is not. Each member judges by its own state, so two members' streams differ
  while one has made a bind visible and the other has not. **A replacing `$out`
  delivers a non-terminal `collectionReplaced` event on these streams**
  ([below](#collectionreplaced)): when a replacing `$out`'s binding takes effect
  and becomes visible on this member, database and cluster streams emit one
  `collectionReplaced` event naming the logical collection and the binding's
  stamp, and stay open for writes made to the new collection afterwards. A
  recreation after a drop still changes the name without an event.
- **Vectors.** A vector collection's (`<collection>.__vectors`) events are
  carried, including while it is settling, when a read of it by its name is
  refused `503 vectors_settling`. Where a stage or a recreation's physical collection
  serves a name, its vector collection is that name's: its events are named
  `<name>.__vectors`, as a plain collection's are; those of one that serves no
  name are left out, as its own are.
- **Not ended by a collection's mark, or by a swap.** A collection's stream ends
  when the member changes the collection with no event it was handed (a sweep, a
  snapshot page, a repair: `Invalidate{StateApplied}` or
  `Invalidate{CollectionDropped}`, [below](#a-change-a-stream-was-never-handed-ends-it)),
  or when a replacing `$out` swaps it (`Invalidate{CollectionReplaced}`). A
  database or cluster stream is not ended by either. For a replacing `$out`,
  these streams deliver one non-terminal `collectionReplaced` event per visible
  binding ([below](#collectionreplaced)) so a mirroring consumer knows to re-read
  that collection and continue applying events after the event's `resumeToken`.
  A collection's mark (or a recreation after a drop) still emits no event on
  these streams: a client that must be told of a mark watches each collection
  instead, and resyncs that collection when its stream ends.

Each event is one JSON text frame:

```json
{
  "operationType": "insert",
  "documentKey": { "_id": 42 },
  "resumeToken": "AAABn9nAG7sAAAAAAAAAAAAAAAAAAAAA",
  "clusterTime": "1762300000000.0",
  "fullDocument": { "_id": 42, "item": "widget", "qty": 5 }
}
```

| Parameter | Meaning |
|---|---|
| `resume_after=<token>` | Resume immediately **after** that event (mutually exclusive with `cursor_name`) |
| `cursor_name=<name>` | Collection scope only: resume from the named durable cursor if present, or start per `from_start` / live tail |
| `from_start=true` | Replay the whole retained oplog |
| `full_document=true` | Include the post-image on every event |
| `filter=<json>` | Optional URL-encoded JSON filter evaluated server-side |
| `operations=<csv>` | Optional comma-separated list of operation names to deliver |
| `semantic=<json>` | Optional URL-encoded JSON semantic subscription (`{ query \| vector, minScore }`); collection scope only |

`operationType` is `insert`, `update`, `replace`, `delete`, `uniqueViolation`,
`unkeyedDocument`, `conflictResolved`, `outReplaced`, `collectionReplaced`,
`semanticMatch`, `checkpoint`, or `invalidate`. Requires the `watch` action on
the collection — which is **not** implied by `read` (and also requires `search`
when `semantic` is supplied). See [Security](security.md).

### Server-side filtering (`filter` and `operations`)

Collection, database, and cluster `watch` streams accept optional `filter` and
`operations` query parameters, validated upfront at handshake (`400 bad_request`
on malformed JSON, unsupported operators, `$expr` depth/complexity violations,
or unknown operation names).

- **`operations`** is a comma-separated list of operation names: `insert`,
  `update`, `replace`, `delete`, `conflictResolved`, `outReplaced`,
  `uniqueViolation`, `unkeyedDocument`, `collectionReplaced`, or
  `semanticMatch`. `invalidate` is always delivered regardless of `operations`
  and cannot be listed (`400`).
- **`filter`** is an ordinary KimmyDB filter (JSON-encoded and URL-escaped),
  subject to depth and node-count bounds (including `$expr`).
  - On `insert`, `update`, and `replace`, the filter is evaluated against the
    event's document (what the member holds under `field` merge; the write's
    post-image under `document` merge), even when `full_document=false`.
  - On `delete` and other events without a document (such as ended-life bare
    events or `outReplaced`), KimmyDB never fabricates a pre-image (pre-images
    are member-local and disagree under concurrent replication orders). If the
    filter reads `_id` only, it is evaluated against `documentKey`; otherwise
    the event passes through whenever its operation is included in `operations`.
    Subscribers that do not want deletes omit `delete` from `operations`.
  - **An event whose filter could not be evaluated is sent without its document.**
    The filter has `server.request_timeout_secs` for each event, and draws on
    `aggregate.expression_memory_bytes` for what its expressions have in hand. Where that is not
    enough, the event may match or not, and it is neither held back nor sent as a match:

```json
{
  "operationType": "update",
  "documentKey": { "_id": 42 },
  "resumeToken": "…",
  "clusterTime": "1762300000000.0",
  "fullDocumentOmitted": true,
  "omittedReason": "filterNotEvaluated"
}
```

    Read the document by its key and decide. The stream goes on with the next event. A filter
    that has no answer for a document, because an expression in it does not take a value of
    that type, does not match it. The evaluation ends when the client leaves.
  - **The filters of all open streams have a share of the member's memory together**
    ([Operations](operations.md#memory-of-the-filters-that-are-kept)), because a list of 30,000
    numbers in one takes about 4 MB for as long as the stream is open. A stream whose filter finds no room
    is refused at the handshake with `503 timeout`, `retry: wait` and `Retry-After`, and one whose filter takes
    more than the whole share with `413 payload_too_large`. A filter that takes less than 16 KiB
    is not counted and is never refused for this.
  - **Notification feed, not a materialized view:** a filtered stream announces
    matching events as they arrive. Updating a document so that it stops
    matching the filter does not emit a synthetic leave/delete event.
- **Resume tokens and `checkpoint` frames:** skipping non-matching events still
  advances the stream's resume token. Across long stretches of skipped events
  (every 100 skipped events, or after 60 seconds without sending a frame when
  another skipped event arrives), a filtered stream emits a lightweight
  `checkpoint` frame carrying the latest `resumeToken` and `clusterTime` so a
  quiet filtered consumer does not fall behind oplog retention:

```json
{
  "operationType": "checkpoint",
  "resumeToken": "…",
  "clusterTime": "1762300000000.0"
}
```

Unfiltered streams never emit `checkpoint` frames.

### Semantic subscriptions (`semantic` and `semanticMatch`)

Collection-scoped `watch` (`/v1/db/{db}/coll/{coll}/watch`) accepts an optional
`semantic` JSON query parameter (`400 bad_request` on database or cluster watch,
or on a collection with no vector configuration):

```json
{ "query": "shipping delay", "minScore": 0.8 }
```

or with a pre-computed query vector matching the collection's configured `dim`:

```json
{ "vector": [0.12, -0.45, 0.88], "minScore": 0.8 }
```

- **Authorization:** requires both `watch` and `search` on the collection (`403 forbidden` otherwise).
- **Query input:** supply either `query` (non-empty text, embedded once at handshake using the collection's server-side provider; `400` on `byo`-only collections) or `vector` (finite values with length matching `VectorConfig.dim`; `400` on width mismatch or non-finite values), never both or neither.
- **`minScore`:** mandatory finite threshold evaluated with the same higher-is-better similarity convention as [Vector search](vectors.md) (`cosine`, `dot`, or negated `euclidean`).
- **`operations`:** when `semantic` is supplied and `operations` is omitted, `operations` defaults to `semanticMatch` alone. Supplying `operations` with `semantic` requires `semanticMatch` to be listed (`400` otherwise); listing `semanticMatch` without `semantic` is also `400`.
- **Combined scalar `filter`:** when both `filter` and `semantic` are set, a `semanticMatch` is emitted only when both `score >= minScore` and the parent document satisfies `filter`.
- **Parent-collection events & multi-chunk deduplication:** newly embedded chunks (local or replicated) are scored against active semantic subscriptions in O(active subscriptions) without exposing the internal `{coll}.__vectors` shadow collection. A multi-chunk document emits at most once per embedding write using its highest-scoring chunk:

```json
{
  "operationType": "semanticMatch",
  "database": "app",
  "collection": "messages",
  "documentKey": { "_id": "msg-1" },
  "document": { "_id": "msg-1", "body": "shipment delayed at port" },
  "score": 0.94,
  "chunkIndex": 1,
  "vectorStamp": "1762300000000.0-…",
  "resumeToken": "…",
  "clusterTime": "1762300000000.1"
}
```

- **Full oplog replay:** `from_start=true` and `resume_after=<token>` replay retained vector oplog entries using the same at-least-once resume-token contract as regular change streams, emitting `checkpoint` frames across skipped records.
- **Vector configuration changes:** changing or disabling the collection's vector configuration invalidates active semantic streams with `{"operationType": "invalidate", "reason": "vectorConfigChanged"}` and closes the socket so clients re-subscribe with an updated `minScore` or query.
- **Per-collection cap:** active semantic subscriptions (WebSocket semantic watches plus registered semantic webhooks) are bounded per collection by `vector.max_semantic_subscriptions` (default `64`; `429 rate_limited` past the cap).

**On a `field` collection an event is what the member holds, not the write**
([ADR-277](decisions.md#adr-277--a-field-event-is-what-the-member-holds-and-an-ended-lifes-entry-is-sent-bare)). The
member reads its stored document as it hands the event over: where the document stands, the event carries it (a delete
that left it standing is sent as `replace`, with the document); where it does not, the event is `delete`. So a consumer
that keeps a copy from the events ends holding what the member holds, after two members wrote the document at once.
An event is not that write's image, and `clusterTime` is the write's while the document can be newer: **apply events
by `_id`, not by operation name** (an `insert` can name a document the consumer already holds). A `document`
collection's event is the write's image, as before. A resume replays the same entries, each carrying what the member
holds at the replay.

**To keep a copy of a collection, open the stream first and read the collection second, on the same member.**
Opened first, the stream hears every change after the read ([The splice](#the-splice)). On the same member, the read
holds nothing the stream will not hear of. A member can take state it holds without an entry (part of a snapshot, a
delete it never held the document for), and a stream already open on it is not told of that state, since its client
could not have read what the member did not hold. A read from another member can hold what this member has not taken,
or lack what it holds, and the stream tells only of what reaches this member ([ADR-284](decisions.md#adr-284--a-bare-tombstone-is-a-held-span-and-a-repair-that-gives-back-a-write-the-member-claimed-ends-its-streams)).

**A read that fails closes the stream** with nothing of the entry sent and no `invalidate`, as a failed replay of the
log does: the connection ends, and a client reconnects with its last token.

**An entry of a life that has ended is sent bare:** its own operation name and `documentKey`, with no `fullDocument`,
whatever the policy, and never as `delete`. That is an entry of a collection dropped here (or with no collection here at
all), or one at or below its collection's floor. The events of a dropped collection's backlog, read before the drop's
`invalidate`, are of this kind, and so is the backlog of a name made again: no event carries the new life's document.
**A deviation from MongoDB:** MongoDB always includes `fullDocument` on an `insert`; an insert of an ended life carries
none here.

**An event is a change.** An update, replace or `find_and_modify` that leaves
a document byte for byte as it was writes nothing and produces no event — the
same request reports `modified: 0` — and a `multi` update produces one event
per document it changed, not per document it matched
([ADR-208](decisions.md)). A value of another type (`1` over `1.0`) or a new
field order is a change, and has its event.

A `uniqueViolation` event reports that merging a replicated write broke a unique
constraint. It carries no `documentKey` — nothing was lost, and no single
document is *the* problem — but names the index and every colliding id:

```json
{
  "operationType": "uniqueViolation",
  "index": "email_1",
  "merged": "remote-doc",
  "documentKeys": [{ "_id": "local-doc" }, { "_id": "remote-doc" }],
  "resumeToken": "…",
  "clusterTime": "…"
}
```

Both documents still exist. Uniqueness cannot be enforced across nodes without
coordination, so this converts a silent constraint break into something an
application can reconcile. See [ADR-020](decisions.md).

An `unkeyedDocument` event reports that **this member** filed a document under an
index's unkeyed run, because the index could not key it: arrays at two of a
compound index's paths, or more than 1,000 keys. A write a client sends to a
member is refused instead (`400`), so the event is for what a member accepts
without being asked: a replicated write, a replicated index definition built
over a document it cannot key, a snapshot or catch-up, and a rewind
(`kimmyd restore --until`) that puts back a document in a form the index cannot
key. It names the index,
the document and why:

```json
{
  "operationType": "unkeyedDocument",
  "index": "tags_1_sizes_1",
  "documentKey": { "_id": 1 },
  "reason": "parallel_arrays",
  "resumeToken": "…",
  "clusterTime": "…"
}
```

`reason` is `parallel_arrays`, `too_many_keys` or `ambiguous_position`. The event is **per member and
not replicated**, like `uniqueViolation`: each member that files the document
reports it under its own stamp, so a watcher on any member sees one event per
index per document on that member. It is sent on the **move into the unkeyed
run**: when a write leaves a document unkeyed under an index it was not unkeyed
under (new to the index, keyed before, or not there), and when a backfill finds
it. A write that leaves it unkeyed, a re-save or an update to another field, is
not announced again, and neither is a re-delivery of an entry already applied. The
document is stored and every query still finds it. `GET
…/indexes/{name}/unkeyed` lists what stands. See [ADR-139](decisions.md) and
[ADR-258](decisions.md).

### `conflictResolved`

A `conflictResolved` event reports a **lost write** of a `field` collection: two writes met and one did not survive (a `clash` of two
values at a field, a `deleteWon`, an `insertLost`, a `typeClash`, an `arrayClash`). It names the document, the place, the kind, the
write that lost and what stands there now:

```json
{
  "operationType": "conflictResolved",
  "eventId": "cr1-7df2d7135d7d8698fe8b2c57609cac761da42af817fd440c72a08c11610fe812",
  "documentKey": { "_id": 1 },
  "path": "a.b",
  "kind": "clash",
  "loser":  { "stamp": "…", "value": 3, "truncated": false },
  "winner": { "stamp": "…", "value": 4 },
  "resumeToken": "…",
  "clusterTime": "…"
}
```

- **`path`** is `null` for `insertLost` of a whole document, and then `winner` is `{ "stamp": <the standing life>, "value": null }`:
  read the document. `loser.value` is the lost value as the record kept it: `truncated: true` says it was cut to the collection's cut
  (`storage.loss_value_cut_bytes`, [Storage](storage.md)). A counter's lost value is its total.
- **`winner` is the winner at delivery.** A loss record names the write that lost, never the one that won, so the winner is the cell
  now at the path, read from the stored document when the event is sent. A replayed event can therefore show another winner than its
  first delivery; a deleted document has `"winner": null`; and a record can name a write that is alive (a record kept beside a live
  register: [Deviations](deviations.md)), so `winner.stamp` can equal `loser.stamp`. The event is not withdrawn then. Read the document
  for the state of record.
- **The winner is read with the event, and its token waits for what it shows**
  ([ADR-283](decisions.md#adr-283--a-conflictresolved-is-a-shown-image-and-a-report-of-an-ended-life-shows-no-life)). The stream reads
  the winner in the same read as the event, and the event's `resumeToken` carries, in `H`, the vector of the record the winner was read
  from (with no record, the member's figure, as a `delete` with no record standing does). A resume elsewhere waits until that member
  holds it, so a winner made of several writes (a sub-document, a counter's total) is never followed by an older one. A mark that rose
  under the stream ends it before the event is sent.
- **A report of an ended life shows no life.** Where the report's own entry, or the write that lost, is history of a life that has
  ended (the collection was dropped, and perhaps made again), or the collection is gone, no value of any life is sent:
  `"winner": { "valueOmitted": true, "omittedReason": "historyEntry" }` (not `null`, which means deleted) and
  `"loser": { "stamp": "…", "valueOmitted": true, "omittedReason": "historyEntry" }`. The rest of the event stays, and its token's `H`
  is unchanged.
- **It is per member and at least once.** A member reports a loss **when the loss reaches it**: it makes the event for each loss
  record that enters its own state, by any route (a write it applies, a snapshot or Converge page, a loss record sent to it), within the
  retention time of the lost write by its own clock, and for no other. Over the **union of the members' streams** every loss that
  entered any member's state inside that time is reported at least once. **A consumer of one member's stream can miss a record that
  member never held**: the member reports what entered its state, and two members' states differ in which records they hold (the
  records are a union, not a join: [Deviations](deviations.md)). Not reported: a rewind's (it reports none, and the records of the rewound
  state are not announced), a record older than the retention time by the member's clock, and a record the cap refused on arrival.
- **Deduplicate on `eventId`.** It is the same on every member and in every process and build (a SHA-256 over the collection, the document
  key, the path, the kind and the loser's stamp, behind `cr1-`; it is not the stamp-shaped `eventId` of a webhook). The server does not
  deduplicate. The same `eventId` can come **from each member's stream**, and **twice from one member**: a rewind discards the member's
  own record of a loss, and the record can enter its state again by a later pull and be reported again. The lost write is
  `(documentKey, path, loser.stamp)`; one write can carry **two kinds** (a `clash` where the other write met it first, an `insertLost`
  where the news of its life's supersession did: the same write has a different kind on another member), and so has two `eventId`s.
- **Order and resume.** The event comes after the change that caused it, in the order of the member's own log, and its `resumeToken`
  resumes like any other: a token this member issued skips what it already sent, and a token another member issued resumes here without
  skipping this member's own events that the other stream never sent.

The `kimmy_conflicts_resolved_total{kind}` counter on `/metrics` counts the events a member has made ([Operations](operations.md)).

A [webhook](webhooks.md#lost-writes-conflictresolved) subscription that lists `conflictResolved` in its `operations` is sent the same
event too, without the resume token and with `database` and `collection`. Its delivery is cluster-wide and at least once, so one lost write can arrive up to once per member under one `eventId`: deduplicate on it.

### `outReplaced`

A replacing `$out` swaps a collection for a new one. A write that a member took for the old collection **after** the swap's place in
the order of writes is **late**: the new collection does not hold it, and without a report it would be lost without a trace. The member
that finds a late write keeps a record of it, and an `outReplaced` event tells a client of that record, once, when the record
enters the member's state, which is when the replaced collection is buried there. It names the document and the version that was lost:

```json
{
  "operationType": "outReplaced",
  "eventId": "or1-5c1f0a6e0e5ad4a6cb3f1b3c2b43ec3f6b9c0f2c5a9d3e7b1f0a2c4d6e8f1a3b",
  "name": "orders",
  "documentKey": { "_id": 1 },
  "loser": { "stamp": "…" },
  "image": { "_id": 1, "v": "late" },
  "truncated": false,
  "resumeToken": "…",
  "clusterTime": "…"
}
```

- **`name`** is the collection the lost write was addressed to, as a client names it. A stream of a database or of the whole node
  delivers the event under `database` and `collection` like any other event of those streams, and a stream of one collection delivers
  it when that collection serves the name (the one the swap made the name answer from). The collection the swap replaced is gone
  by the time the event is sent, and a stream on it has ended.
- **`image`** is the lost document as the record keeps it: its leading whole top-level fields, in stored order, up to 4096 bytes of
  BSON, with `truncated: true` when a field was left out (and the empty document when not even the first fits). It is `null` for a lost
  delete.
- **A document's lost version is reported in a `document` collection**: the newest lost version of each document, and every
  lost version that a member holds.
- **A `field` collection reports each lost cell, not the document.** A write that a swap made late can have written several
  fields, a counter, the whole document (an insert) or a delete, and the report is one event for each cell it made. The event
  carries **`path`** (the field's path, written `a.b`; `null` for an insert or a delete, which are the whole document) and
  **`loser.value`** (what the cell held: the value of a field, the total of a counter, the list of field paths of an insert,
  `null` for a delete) in place of `image`. A value is cut as every lost value of the collection is, at `storage.loss_value_cut_bytes`
  fixed at its creation, and **`truncated`** says it was cut. The cells of one write have one `loser.stamp`, except that a late upsert that creates its document and increments carries two, its creation's and its increments', and is told, and counted in the window, as two writes; the `eventId` names the
  cell too, so two cells of one write are two events.
- **A `field` collection reports at most `K` lost cells of one document**, where `K` is the collection's
  `storage.loss_records_per_document` (4 by default) fixed when it was created. The `K` are chosen so that each lost write has one
  cell before any has a second: of each write the whole document (an insert or a delete) comes first and then its fields by name,
  the newest write's cells first among those of one place, and the document's `_id` is no cell. So a late write that touched many
  fields cannot hide an older one. A cell that the window leaves out, once this member has met the cells that leave it out, is one
  **this member makes no record of**, and it tells nothing of it; a member that has not met them yet may hold it, and drops it when it
  does. One that a better cell later puts out of the window is no longer held, though it stays told if it was told. Every member ends with the same
  cells whatever order the writes reached it in. `kimmy_out_loss_records_dropped_total{reason}` counts, on a member, the cells it did
  not keep ([Operations](operations.md)). A `document` collection has no such limit.
- **It is per member and at least once, up to the `K` bound.** A member reports a late write when it finds it, by the write's arrival or
  by the swap's, and not before the replaced collection is buried on that member. A member that is sent the record by another keeps
  it, and tells it when the burial reaches it. Over the union of the members' streams every lost write of a `document` collection is
  reported at least once. In a `field` collection, each of the `K` newest lost writes any member finds for a document is told by at least
  one event: the insert or the delete if it was one, else one of its fields. Any room left up to `K` goes to more of their fields. An
  older lost write may be told by no member.
- **Deduplicate on `eventId`.** It is the same on every member and in every build (a SHA-256 over the name's id, the document key and the
  lost write's stamp, and for a `field` collection the cell, behind `or1-`; it is not the stamp-shaped `eventId` of a webhook). The server does not deduplicate.
- **A rewind reports none**, and the record a rewound member holds is not announced again.

A [webhook](webhooks.md#lost-writes-outreplaced) subscription that lists `outReplaced` in its `operations` is sent the same event too.

### `collectionReplaced`

When a replacing `$out` binding takes effect and becomes visible on this member ([ADR-272](decisions.md), decision 10), database- and cluster-scoped change streams emit a non-terminal `collectionReplaced` event and stay open for writes to the replacement collection:

```json
{
  "operationType": "collectionReplaced",
  "database": "shop",
  "collection": "orders",
  "resumeToken": "…",
  "clusterTime": "1762300000000.0",
  "bindingStamp": "1762300000000.0-9d5200f2-…-0000…"
}
```

- **Database and cluster streams only.** A collection-scoped stream ends with `Invalidate{CollectionReplaced}` ([below](#a-replacing-out-ends-collection-streams-with-collectionreplaced)) and never receives `collectionReplaced`. Webhooks receive `invalidate` (`reason: "CollectionReplaced"`) instead.
- **Once per visible binding on this member.** The event is recorded as a member-local observation when a binding takes effect and becomes the name's visible physical (at a local bind, an in-position replicated bind, or when a parked binding is released and takes effect). A parked binding emits nothing while parked, and an abandoned, superseded, or losing binding emits nothing; a snapshot join emits nothing.
- **Non-terminal and resumable.** The WebSocket stays open and continues delivering subsequent writes to the replacement collection. Resuming with `resume_after` set to the event's `resumeToken` does not repeat `collectionReplaced` and continues with later writes; opening with `from_start=true` delivers each retained flip's `collectionReplaced` once in history order.
- **Per-member observation.** Because each member records the observation when the binding becomes visible on that member, two members that flip at different times emit `collectionReplaced` at their own `clusterTime` with the same `bindingStamp`.

---

## Why they work on one node

MongoDB change streams are a byproduct of the replication oplog, so they require
a replica set — a real operational cost for a single-instance deployment.

KimmyDB writes its oplog **unconditionally**, in the same transaction as every
mutation, whether or not the node has ever seen a peer. Clustering *consumes*
the log; it does not cause it. So a single `docker run` has fully working,
resumable change streams.

---

## The splice

A change stream is a durable oplog replay joined onto a live in-memory
broadcast. Joining them without a gap or a duplicate is the entire difficulty.

```mermaid
sequenceDiagram
    participant C as Client
    participant S as ChangeStream
    participant B as broadcast channel
    participant O as oplog (disk)

    C->>S: watch(resume_after)
    rect rgb(40, 70, 40)
        Note over S,B: STEP 1 — subscribe FIRST
        S->>B: subscribe()
        Note right of B: every commit from<br/>this instant on wakes us
    end
    rect rgb(40, 55, 80)
        Note over S,O: STEP 2 — then replay from disk
        S->>O: read from the arrival index<br/>(at most 1,024 entries or 4 MiB)
        O-->>S: batch
        Note right of S: repeat until a batch<br/>reaches the tail
    end
    rect rgb(70, 60, 35)
        Note over S,B: STEP 3 — then go live
        S->>B: recv()
        Note right of S: discard anything with<br/>stamp ≤ last delivered
    end
```

### Why the order matters

Doing it the intuitive way — read the oplog, then subscribe — leaves a window
between the read and the subscription in which committed events reach nobody:

```mermaid
graph LR
    subgraph BAD["❌ read then subscribe"]
        R1["read oplog<br/>to tail"] --> G["⚠️ GAP<br/>writes here<br/>are lost"] --> S1["subscribe"]
    end
    subgraph GOOD["✅ subscribe then read"]
        S2["subscribe"] --> R2["read oplog<br/>to tail"] --> D["overlap<br/>deduped by stamp"]
    end
```

That gap is silent, intermittent, and load-dependent — it only appears when a
write lands in exactly the wrong microsecond. It is the kind of bug that ships.

So it gets a dedicated test rather than a comment:
`resuming_under_continuous_writes_has_no_gaps_and_no_duplicates` runs 500 writes
on a background thread while a subscriber reads a prefix, disconnects, and
resumes from its token — then asserts the delivered sequence is exactly
`0..500`, in order, with nothing missing or repeated.

### Only what is on the disk

A stream never delivers an event this node could still lose. A commit, a
client's or a peer's, is durable in the node's commit log before anyone can
read it, a stream included ([ADR-305](decisions.md)). The same holds when a stream is opened from the
start or resumed at any moment, for webhooks, and for durable cursors. So after
a crash this node still holds every event its streams delivered, and their
tokens resume without a gap.

### Deduplicating the overlap

Replay and the live channel overlap by construction. Every delivered event
advances a high-water mark, and anything at or below it is discarded:

```rust
if let Some(last) = self.last_delivered
    && entry.stamp <= last { return None; }
```

Filtered-out events (wrong collection, wrong database) also advance the mark —
otherwise they would be re-examined forever.

---

## Lag recovery

`tokio::sync::broadcast` buffers 1024 signals per subscriber, and a consumer
slower than the write rate falls off the back of it. That is a non-event here,
because **the broadcast channel is only a wake-up**: it carries no entry, and
every delivered entry is read from the oplog. So a stream whose client does not
read holds nothing of what is written meanwhile
([ADR-323](decisions.md#adr-323--a-reader-of-the-log-that-is-behind-does-not-end-a-member)).

**What a stream holds** is the event that it sends and what it has read ahead: at
most 1,024 entries, and no more than 4 MiB of documents and the entry that
passes it. All streams of a member that read at the same time read ahead about
an eighth of the memory that the store leaves (56 MiB with 1 GB), and with more
streams than that each reads less. A stream whose client does not read keeps the
batch that it has, also when more streams are opened after it.

**Streams that are behind take turns.** As many work at one time as the member has
processors, and no more than one for each 4 MiB of those 56 (14 with 1 GB). A stream has
its turn from the read of a batch until it waits for something, such as a client that
does not read or the end of the log, and stands at the end of the line for the next
batch. None is refused. Streams that have caught up have turns of their own, as many
again, so an event that comes now does not wait for those that read old ones
([ADR-327](decisions.md#adr-327--streams-that-are-behind-take-turns)).

```mermaid
graph TB
    L["broadcast::recv()"] --> R["read from the arrival index<br/>at the stream's position"]
    R --> C["deliver, advance, repeat"]
    C -.->|"position already collected<br/>by retention"| I["Invalidate"]

    style R fill:#2d3748,color:#fff
```

So a `Lagged` receiver is just a wake-up that arrived late — the data is on disk
either way. Tested by writing 2,500 events with nobody reading, then draining
and asserting all 2,500 arrive in order.

**A stream is handed what happened on this member.** The log also keeps writes
this member took and never applied (a write that lost, or one of a collection
since dropped), so that a peer can be served them
([Oplog](oplog.md), [ADR-275](decisions.md#adr-275--a-members-log-keeps-every-write-its-vectors-come-to-cover-marked-where-it-was-not-applied)).
No stream is handed one, however it starts, and no webhook is sent one.

Recovery is bounded by a **resume floor** — the position the stream started at —
so a stream that deliberately skipped history cannot resurrect it by lagging.

> **`Invalidate` is reachable three ways, and they mean different things.**
> Retention removing an event at or ahead of where the stream reads, in a pass
> after the stream began (or after the batch its resume token came from), is a
> **gap**: events existed and cannot be read, so the stream emits
> `ConsumerLagged` rather than skipping it silently. What retention removed
> before a stream began, it reads over (ADR-275). The collection being dropped
> or replaced is an **end**: there is nothing left on that collection to watch,
> and the stream emits `CollectionDropped` for a drop or `CollectionReplaced`
> when a replacing `$out` binds a new physical collection under the name. A
> change the stream was never handed (below) is the third: `CollectionDropped`
> for a sweep, `StateApplied` for state applied with no event.
>
> The second was added after a client author found the alternative: a dropped
> collection used to leave its streams open and silent — no event, no close,
> no error. Worse than the stall, **ids are derived from `(database, name)`**
> ([ADR-031](decisions.md)), so a collection recreated under the same name has
> the same id and the old stream would silently resume delivering for it,
> bridging two different collections with nothing in between.
>
> Only a stream scoped to *that* collection ends. A `Database` or `Cluster`
> stream keeps going, because for those a dropped collection is one of the
> things being watched rather than the end of what is watched — and ending
> them would take the embedding worker down with the first drop anywhere.

### A recreated collection is not the old one

Ids are derived from `(database, name)` ([ADR-031](decisions.md)), so a
collection dropped and recreated under the same name **reuses its id** — and
the oplog is keyed by id, so the dead incarnation's entries are still there and
still match.

Two consequences, both fixed rather than documented (and a third, further down,
for a member that does not hold the drop's tombstone):

- **`from_start` means the start of *this* collection.** It used to replay the
  previous incarnation's history and then invalidate immediately: a healthy
  collection handing back documents that no longer exist, and never showing the
  live ones.
- **A resume token from before the drop is refused** with `410
  resume_token_expired`, rather than quietly resuming at the boundary. Between
  that token and this collection's first event is a gap the client would
  otherwise never learn about, and hiding a gap is what the invalidate
  machinery exists to prevent.

**Only a resume token is refused.** The drop's tombstone can outlive its oplog
entry — collected under an `oplog_retention_secs` shorter than
`tombstone_retention_secs`, or never held where a snapshot recorded a peer's
tombstone. An open without a token still succeeds then: the tail opens at the
tail, and `from_start` begins at the first retained entry stamped after the
drop. A token is compared with the tombstone's stamp instead, and one from at or
before it is still `410`. The bound is by stamp, so on a tombstone a snapshot
installed, a local write stamped below it under clock skew is outside the
incarnation and not replayed — the same side of the line the engine puts that
write on everywhere else. Through 0.29.0 both kinds of open were refused with
`410 resume_token_expired` until the tombstone was collected.

Found by driving a real node and asking what actually happened, after a written
claim about it turned out to describe something else entirely.

**The collection's floor bounds a stream too** (from 0.62.0,
[ADR-173](decisions.md#adr-173--a-resume-token-carries-its-issuing-members-delivered-vector-and-resumes-on-any-member),
addendum). A collection made again after a drop keeps the time of that drop as its
floor, and so does one a snapshot page tells of a drop its member never received.
Nothing stamped at or below the floor is part of the collection, and the member
may hold no tombstone to say so. So, on a collection stream:

- **A resume token stamped at or below the floor is `410 resume_token_expired`**,
  whether this member or another issued it. The test is the time alone: a tie is
  the drop's. A client that had in fact seen the drop on another member can be
  refused once, and reads the collection again.
- **No stream replays anything stamped at or below it:** not `from_start`, not
  `start_at`, not a resume the member accepts.
- While a member is still removing what a drop ended, the time it is removing up
  to counts as the floor.

**A collection stream on a name a replacing `$out` bound begins above the bind**
([ADR-272](decisions.md)). The stream follows the stage the name is bound to, and
nothing the stage held at or below the bind (its creation, its staged writes) is
the name's: `from_start` begins with the first write above the bind, and a resume
token is `410 resume_token_expired`, as a token from before a drop is, where it is
stamped at or below the bind or its stream began or delivered anything at or
below it. Every token from a stream of the collection the bind replaced is one of
these, even one stamped above the bind: read the collection again and open a new
stream.

**Another member's token resumes past a drop tombstone only where it is stamped
after the drop.** Before 0.62.0 it also resumed where its record of what had been
delivered covered the drop.

This holds for **every collection made again after a drop**, whether or not the
tombstone is still held. It does **not** reach a stream that is already open when
a member removes records, a client that listed the documents and has no token, or
a token stamped above the floor that is held by a client of a removed record.

### A drop that arrives by replication ends streams too

Fixing the local case exposed a second one. A replicated schema change was
appended to the receiving node's oplog but **never published**, while a
replicated *document* was — so a drop on one node ended its own watchers at
once and left every other node's waiting for some unrelated write to nudge
them.

It had been invisible because change streams filter schema entries out, so
"delivered late" and "not delivered" looked identical. It stopped being
invisible the moment a drop became something a stream cares about. The
cluster harness is what found it: a single node applies its own drop directly,
so no in-process test could have.

### A replacing `$out` ends collection streams with `CollectionReplaced`

When a replacing `$out` binds a stage to a collection name ([ADR-272](decisions.md)),
the physical collection that previously served the name is buried as replaced. Any
open collection stream on that physical collection ends with a single
`Invalidate{CollectionReplaced}` event and is never handed a raw bind entry. A stream
that lagged behind the member's burial notices is judged from the member's register
instead, and ends with the same reason where the replacement is the name's latest
removal on that member. Database- and cluster-scoped streams are not ended by a
replacement; they receive a non-terminal [`collectionReplaced`](#collectionreplaced)
event instead and continue delivering writes to the replacement collection.

**The reason is the member's own.** A member tells the end of a stream from what its
register holds when the stream ends. A member that holds the bind and no later removal
of the name says `CollectionReplaced`. A member that has also learned of a later drop
of the name (the replacement dropped, or its database dropped) before it told the end
says `CollectionDropped`, for the same stream and the same bind. So does a stream of a
collection that a recreation of the name took the place of, as a webhook of the name is
told. Streams of one
collection on two members can therefore end with different reasons, and the reason
carries no more than that. What the client does is the same for both: read the
collection again, and open a new stream. A resume token from before the end is
refused as expired (`410 resume_token_expired`), because the stream's chain followed the
collection the bind replaced.

### A collection a database's drop buries ends streams too

A database's drop (ADR-229) buries, on every member, the collections the
database held when it was stamped, including ones the dropping member never
held, and a member that buries one has no entry of its own to end the stream on
it: the sweep, a snapshot page and a start bury without minting one. The engine
sends a notice instead, and a stream of that collection ends with
`Invalidate{CollectionDropped}` as it does for an entry. A stream opened while
the sweep runs, or after a notice was missed, is ended too. A collection the drop
covers that holds writes stamped after it is kept with them (ADR-236) and
re-dated just above the drop, as a collection's own drop keeps it; its streams
end the same way, at the first commit, as at a burial.

A collection that **stands** under a database's drop (created after it) keeps
its streams and its resume tokens, including a token issued before the drop
reached the member: the stream's incarnation is bounded by the drop's stamp,
which every entry of the live collection is above, and not by the position the
drop's entry arrived at.

### A change a stream was never handed ends it

A member can change what a read of a collection returns with no entry a stream
is handed: a sweep removes or rewrites a live document under a drop it learned
late, a snapshot page applies state, an entry the member already held
arrives again and changes a document, and a repair gives back a `document`
write the member's own witnessed vector already claimed (a token this member
issued covers it, so a stream resumed from that token would pass it over,
[ADR-284](decisions.md#adr-284--a-bare-tombstone-is-a-held-span-and-a-repair-that-gives-back-a-write-the-member-claimed-ends-its-streams)). Each such commit raises a **mark** on the
collection, minted by the member in that commit: `swept` for a sweep, `applied`
for the rest. A stream of the collection reads the mark with every batch, in the
same read as the batch, and ends before it hands anything of that batch where a
time has risen since it opened: `Invalidate{CollectionDropped}` for a sweep,
`Invalidate{StateApplied}` for the rest (the sweep's reason wins where both
rose). An open waits for a marking commit in flight, so it is never opened above
a time it did not see.

A resume of a chain opened at or before either time is refused as an expired
token (`410`), on whichever member it is offered: each member judges its own
mark, by the `opened` the token carries ([Oplog](oplog.md)). Read the collection
again and open a new stream. A database or cluster stream is not ended, and its
token is judged by its own stamp. The mark is the member's own: it is on no
snapshot page and in no digest
([ADR-276](decisions.md#adr-276--a-collection-stream-is-told-a-change-it-was-never-handed)).

### A drop a member ignored and passed on does not end the collection's streams

A member that holds a newer life of a collection than the one a replicated drop
ended ignores the drop, and since 0.50.0 (ADR-236) appends it and serves it on, so
that its peers hear the drop; it does the same for a creation its database's drop
refused. A stream of the collection that stands on that member **passes over** such
a drop, where it would otherwise end with `Invalidate{CollectionDropped}` on a
collection that still holds its documents. The test is the stream's own: the drop is
stamped below the `created` of the life the stream opened on, and below the token it
resumed from and every change it has delivered. A stream that has delivered a change
at or before the drop holds history of the life the drop ended, and still ends
there (a `from_start` stream replaying the earlier life, which needs a life with no
floor of its own and no tombstone to floor it: one made before its member held any
drop of the name), and so does a stream at a drop in its life's own millisecond,
which the drop wins.

Wider scopes on the relaying member show the relayed entries as they show any entry.
A `Cluster` stream delivers a `dropCollection` for a collection that still stands
there, and a `createCollection` for a creation a drop refused there, the drop of the
collection or of its database. A `Database` stream delivers the drop (the collection
stands in the database), and the refused creation only where the member holds a
collection of that name: a collection the member does not hold matches no database,
as for any entry of a collection it lacks. A stream on a later life of the name does
not show the refused creation: it passes over one stamped at or before the drop its
life followed, and one in the drop's own millisecond and counter, which the drop wins.
A stream opened on a life before the member held any drop of the name has no such
floor, and shows a relayed creation as any entry of its collection.

---

## Scopes

| Scope | Status | Notes |
|---|---|---|
| `Collection(id)` | ✅ Exposed over HTTP | `GET /v1/db/{db}/coll/{coll}/watch` |
| `Database(name)` | ✅ Exposed over HTTP | `GET /v1/db/{db}/watch` (requires `watch` over `db.*`) |
| `Cluster` | ✅ Exposed over HTTP | `GET /v1/watch` (requires `watch` over `*.*`; `__kimmy` gated per ADR-079) |

**Every scope a client is given is SHOWN:** its `field` events are what the
member holds, as above. The one reader that is not is the embedding worker's (WAKE-UP), which acts on each entry and is
shown no document. The summary worker reads in the same way. Entries that cannot concern the worker are passed over
for it unread ([ADR-309](decisions.md#adr-309--a-worker-passes-over-what-is-not-its-own-without-reading-it)); a client's
stream passes over nothing in this way.

---

## Starting positions

```mermaid
graph LR
    A["no parameters"] --> A1["start at the tail<br/>— only new events"]
    B["from_start=true"] --> B1["replay the whole<br/>retained oplog"]
    C["resume_after=token"] --> C1["resume strictly after<br/>that event"]
```

Resumption is **exclusive** of the token. Resuming *at* it would redeliver the
last event the client already acknowledged.

### Expired tokens

A token older than the oldest retained oplog entry gets **410 Gone** — as does a
token from another member whose delivered vector is below what this member's
retention has collected, and one naming an entry a rewind discarded:

```json
{ "error": "resume_token_expired",
  "message": "change stream resume token is no longer available; the oplog has advanced past it" }
```

**A snapshot that stops between pages can leave a delete held as state.** A member
that took part of another member's snapshot holds such a delete with no entry of it,
so it cannot send it. A token that does not cover the delete is refused there with
`410`; a token that does is served, or waits for what the member lacks
([ADR-284](decisions.md#adr-284--a-bare-tombstone-is-a-held-span-and-a-repair-that-gives-back-a-write-the-member-claimed-ends-its-streams)). **A client whose last event is that delete itself may be refused
`410` by such a member:** its token carries the vector from before its event, so it
does not cover the delete. Read the collection again and open a new stream; nothing
wrong is shown.

Silently restarting from the beginning would hide the fact that events were
missed. A token *newer* than everything on disk is fine — nothing has happened
since — and is accepted.

**A quiet stream's own last event can expire its token.** A token carries the stream's
delivered vector from before the batch its event came in, so it does not cover that
event. A client that resumes after its last event is older than
`oplog_retention_secs` (24 hours by default) is told the token expired, on the member
that issued it and on any other, even when nothing was written since. Resume within
the retention period, or start a new stream. 0.61.0 does the same.

The check happens **before** the WebSocket upgrade, so the client gets a real
HTTP status rather than an unexplained socket close after a successful
handshake. Authorization happens before the upgrade for the same reason.

**A stream ends when its member stops serving.** An open stream is closed with the
going-away code, WebSocket 1001, and a reason a client reads as `retry: elsewhere`:
`catching_up` when the member has started refusing requests because it is behind
([ADR-202](decisions.md)), and `halted` when the member was told that a newer epoch of
its node exists and halted ([ADR-274](decisions.md#adr-274--a-host-that-is-told-a-newer-epoch-of-its-node-exists-halts-and-the-newest-epoch-of-a-node-wins)).
Resume on another member with the last token you saw
([Resuming on another member](#resuming-on-another-member)).

---

## Resuming on another member

A stream follows its member's **arrival order**, and every member orders the
same writes differently: a write reaches each member at its own moment, a write
that loses to a newer one is never appended where it lost, and a member built
from a snapshot holds each document as it is now rather than the writes that
made it. So a position in one member's order means nothing on another.

A token therefore carries two things ([ADR-173](decisions.md)):

- the **last delivered entry**, a position in the issuing member's own order;
  and
- that member's **delivered vector**: per origin, a stamp at or below which its
  stream had taken every entry the member holds.

| Resumed on | Starts | Guarantee |
|---|---|---|
| The member that issued the token | Just after the token's entry | **Every change the stream had not sent, once**, but a `field` event carries what the member holds at the replay ([ADR-277](decisions.md#adr-277--a-field-event-is-what-the-member-holds-and-an-ended-lifes-entry-is-sent-bare)), and a `document` write of a document the member holds a newer version of is passed over ([ADR-280](decisions.md#adr-280--a-resume-is-judged-against-the-document-the-member-stores)) |
| Any other member | At its first entry above the vector | **At-least-once**: every event the stream had not sent, and possibly some it had |

**A resume never passes over a `field` document write that arrives after it.** The vector says what the client
has, and a member can hold under it an entry it took later than the client's stream (a repair, or a write that reached
this member after another). On a `field` collection such an entry, at or after the point the resume began (the token's
own entry on its issuer; the member's tail at the resume elsewhere), is sent, carrying what the member holds: applied by
`_id` it can only bring the client to the member's document. A `document` collection's is passed over by the vector as
before ([ADR-277](decisions.md#adr-277--a-field-event-is-what-the-member-holds-and-an-ended-lifes-entry-is-sent-bare)).
A resume on another member starts no later than its tail at the resume, so an entry the token covers that arrived while
the resume was being opened is read, and judged so.

**A token remembers the oldest thing its chain delivered** ([ADR-278](decisions.md#adr-278--a-collection-streams-token-remembers-the-oldest-thing-its-chain-delivered)).
A collection stream's token carries `lowest`: the lowest stamp its chain (the streams resumed one from another) delivered
for the collection, creations apart, and under `field` the oldest cell of what each event showed. A resume whose
`lowest` is at or below the floor in force of the member it is offered to is refused (`410`): what it delivered may be
what that floor took away, with no event. A database or cluster token, used on a collection stream, counts its own
stamp as its `lowest`. A drop that reaches the member after the resume by its entry ends such a stream too.

**A resume waits for what its client was shown** ([ADR-279](decisions.md#adr-279--a-resume-elsewhere-waits-until-the-member-holds-what-its-client-was-shown)).
A stream's event shows the member's document as it is now, which can hold writes another member has not taken yet. So
every token of a stream whose events are shown carries a vector, `H`, at or above every write that shaped a document
its client was shown: for a `field` document the vector of the stored state it was made from, for a `document` event
its own stamp (and on a delete the stored tombstone's), and where no record stands the member's version vector, with
its own origins at the figure: the vector as it would stand had the member appended no observation
([ADR-282](decisions.md#adr-282--where-no-record-stands-h-takes-the-members-figure-which-stands-on-no-observation)). A
member serves a resume from ANOTHER member's token only once what it has processed covers `H`; until then it answers
`503 resume_not_yet`, retry `wait`, with `Retry-After` and `behind`: for each member whose writes it lacks, its node
id (`node`) and whether this member's cluster list has it (`member`; left out where the node is not clustered).
Retry the same token: it is served once replication brings those writes. Nothing is lost, so it is never a `410`; a
`410` that applies is answered first. The member that issued the token holds everything it showed, and its own token
never waits. A token with no `H` (the embedding worker's) is judged by its delivered vector. **If the member the client
was on showed it a write no other member holds and is down, every other member waits for it:** the client can wait, or
start again from a fresh read.

**A resume is never sent a `document` write the member has since overwritten** ([ADR-280](decisions.md#adr-280--a-resume-is-judged-against-the-document-the-member-stores)).
Every member orders the same writes by arrival, and a member can log an older write of a document before a newer one.
So at every resume, on its own token or another member's, a `document` collection's write that arrived before the
resume is checked against the record the member stores for that `_id`. Where a document stands, the write is sent only
if it is that document's latest; older writes, deletes among them, are passed over. Where none stands, every delete is
sent and nothing else is. A write that arrives after the resume, and every write of a stream opened with no token, is
sent as before. A client can be sent two deletes of one document.

**A member skips, and hands on, only what it holds** ([ADR-281](decisions.md#adr-281--a-resume-skips-and-hands-on-only-what-the-member-holds)).
A token's delivered vector says what the client has, and a member may not hold all of it yet. So at a resume from an
issued token (a single-stamp token carries no vector), the vector the stream skips by, and the one its own tokens
carry, is the token's lowered to what this member has processed, origin by origin. A write the token covers and this
member lacks is sent when it arrives here, as any arrival is, and a drop of the collection among such arrivals ends
the stream. A client can be sent again what the last member held and this one did not. The embedding worker's stream
is not lowered.

A token such a stream hands on understates what its client has, until the member takes what it lacked: its vector
rises only by what this member has processed. A third member whose retention has collected an origin past that
lowered vector, or that holds a snapshot's span above it, refuses the token with `410 resume_token_expired`, where the
client's earlier token would have been served. The client reads afresh and opens a new stream; nothing is lost.
Serving it from the client's own vector instead could pass over the very entries the member lacked, which the third
member has collected.

**A token issued before a rewind or a restore is another member's token once the member is
reopened.** The issuer in a token is an origin, a node and its epoch. A plain restart keeps
the epoch, so the token still resumes exactly. A rewind clears the epoch and a restore does not
carry it, so the open that follows mints a new one: the member is no longer the one that
issued the token, and the token resumes as on any other member, at-least-once. A stream
resumed this way may deliver again events it had already delivered.

**What can repeat, precisely.** The vector moves only once the stream has
handed over everything up to the end of the arrival index as one read found it.
The events it sent after that read — at most one read, up to 1,024 events, or
one live wake-up's worth — are above the vector, so another member may deliver
them again, the token's own event included. A stream that has not caught up
since it opened claims only what it opened with (nothing, for `from_start`), so
its repeats reach back to there. Everything at or below the vector is passed
over for the life of the resumed stream, including writes that reach the member
later.

**A repair ends the collection's streams.** A divergence repair appends entries the member's
witnessed vector already claimed ([ADR-148](decisions.md), and since 0.50.0 the
document repair of a cut-digest finding, [ADR-237](decisions.md)), and a token
issued after that claim passes over them wherever it resumes. So where such an entry
changes a `document` collection's document, the commit raises the collection's mark:
its streams on that member end `Invalidate{StateApplied}`, and a resume there of a
chain opened before it is refused (`410`) ([ADR-284](decisions.md#adr-284--a-bare-tombstone-is-a-held-span-and-a-repair-that-gives-back-a-write-the-member-claimed-ends-its-streams)). Read the collection again. A repair follows a
divergence the check has already reported (`kimmy_sync_divergent_collections`).
In a `document` collection, a row a repair writes that this member's vector did
not already cover is published as a `replace`, whether it is a newer version of a
document the member held or a young lost insert (a snapshot page builds every
document as a replace); one its vector covered ends the streams instead (above). In
a `field` collection the rows a repair brings **by page** are state, which ends the
collection's streams (`StateApplied`) rather than being published. An entry that a
repair replays and that this member's log did not hold is handed to the streams as any
entry is: its event carries the document as this member holds it, so the stream goes on.

**How long a resume takes to answer.** On the member that issued the token,
finding the start is one lookup. On any other member, two searches race and the
first to finish answers ([ADR-173](decisions.md)'s addendum of 2026-09-26):

- **a seek by stamp**, over only the entries stamped above the vector. For a
  client that was caught up with the member there are none, and it answers
  having read only the member's state marks (`kimmy_sync_held_marks`): nothing,
  when there are none, and about twice their number at most otherwise;
- **a walk in arrival order** from the oldest retained entry, which wins when
  the vector names no position for an origin the member holds. Every stream
  opened with `from_start` or `start_at` is like that until it catches up.

Either runs before the upgrade is answered, off the request workers. The walk
measured over 30 s on a multi-gigabyte store just after a restart, before the
seek existed. A search over 1 s is logged at `info` as `a change stream was
slow to find where it starts`, and one over 10 s at `warn` as `a change stream
took over 10 s to find where it starts; a client waiting on its upgrade may
have given up`. Both carry `elapsed_ms`, the kind of open (`token_kind`),
`rows_examined`, and which search answered (`found_by`). A client whose upgrade
timeout is shorter than that gives up and retries, and the retry searches
again.

**A token in the pre-0.30.0 single-stamp form is refused as malformed**
(`400`), as any string that is not a token a member issued is. It names only an
entry, so a member other than the one that issued it could not tell what the
client had.

Verified by the cluster harness: a stream cut mid-flow on one member under
concurrent writers, with the members paused in turn so their arrival orders
differ, delivers every missed id when resumed on another member and exactly the
missed ids when resumed on the one that issued the token.

---

## Durable cursors

A **durable cursor** is a named, server-held resume bookmark stored in the
replicated system collection `__kimmy.__durable_cursors` (keyed deterministically
by `(database, collection, name)`). Because it lives in `__kimmy`, it replicates
across cluster members, is included in backups, and survives restarts and
failovers.

> **Named bookmark, not work sharding.** A durable cursor is a shared bookmark
> for a collection stream. Two clients connecting with the same `cursor_name`
> both receive every event from that position; KimmyDB does not shard or split
> events across multiple readers sharing a `cursor_name`.

All durable cursor endpoints require the **`watch`** action on `(db, coll)` — a
`read`-only principal receives `403 forbidden`. Cursor names must match
`[A-Za-z0-9._-]`, be 1–128 bytes long, and not be `.` or `..`.

| Method | Route | Purpose |
|---|---|---|
| `GET` | `/v1/db/{db}/coll/{coll}/cursors` | List durable cursors on the collection |
| `PUT` | `/v1/db/{db}/coll/{coll}/cursors/{name}` | Create, monotonically advance, or quiet-topic refresh a durable cursor |
| `GET` | `/v1/db/{db}/coll/{coll}/cursors/{name}` | Read stored `resumeToken`, `lagSeconds`, `pendingEntries`, `updatedAt`, and `invalidated` / `readAgain` status |
| `DELETE` | `/v1/db/{db}/coll/{coll}/cursors/{name}` | Delete a durable cursor bookmark |

**Resuming with `cursor_name`.** Pass `?cursor_name=<name>` on
`GET /v1/db/{db}/coll/{coll}/watch`:

- If the cursor exists and is valid, the stream resumes immediately after its
  stored `resumeToken`.
- If the cursor does not exist yet, the stream starts per `from_start` (or at
  the live tail when `from_start` is omitted).
- Supplying both `resume_after` and `cursor_name` is rejected with `400 bad_request`.

**Monotonic commit protection.** Committing a token older than the stored
bookmark via `PUT` does not regress the cursor (the response returns
`"advanced": false` with the newer stored `resumeToken`). After a rewind or
invalidation, committing a fresh `resumeToken` (or passing `"reset": true` with
a `resumeToken`) replaces the bookmark and clears the invalidation state.

**Quiet-topic refresh.** If a collection receives no writes for longer than
`storage.oplog_retention_secs`, a static resume token can age out of the oplog
and fail with `410 resume_token_expired`. Calling
`PUT /v1/db/{db}/coll/{coll}/cursors/{name}` with `{"refresh": true}` (or
committing a periodic `checkpoint` token from a filtered stream) proves no new
events arrived on the collection and advances the cursor's anchor watermark to
the current oplog tip without skipping any event.

**Rewind invalidation.** When a member undergoes a point-in-time rewind, it
records a replicated rewind marker in `__kimmy.__durable_cursors` (just as
`__kimmy.__webhook_progress` does). Until the client commits a fresh token:

- `GET /v1/db/{db}/coll/{coll}/cursors/{name}` reports `"invalidated": true`,
  `"readAgain": true`, and `"invalidationReason": "Rewound"`.
- `GET /v1/db/{db}/coll/{coll}/watch?cursor_name=<name>` upgrades and emits a
  single `invalidate` frame (`"operationType": "invalidate"`,
  `"reason": "Rewound"`, `"readAgain": true`, `"cursorName": "<name>"`) before
  closing cleanly.

**Observability.** `GET /metrics` exposes `kimmy_durable_cursor_lag_seconds`
(and OTLP exports `kimmy.durable_cursor.lag_seconds`), reporting the maximum lag
in seconds across active durable cursors on this member (`0` when none exist or
all are caught up).

---

## Verified behaviour

Beyond unit tests, the following was exercised against the running server with a
WebSocket client:

| Check | Result |
|---|---|
| Subscriber attaches, three inserts follow | All three delivered, in order, with `fullDocument` |
| Resume from the first event's token | Delivered events 2 and 3; event 1 **not** redelivered |
| Well-formed but ancient token | `410 resume_token_expired` |
| Malformed token | `400 bad_request` |

---

## Sharp edges

**Cancel safety.** `ChangeStream::next()` may be abandoned at either of its
awaits and called again without losing an event. It reads every event from the
arrival index and uses the live channel only as a wake-up. When it waits on
that wake-up, or at the budget point before each replay batch read, the last
batch it read has been handed over in full, and where to read next is kept on
the stream. An abandoned call costs a wake-up, which the next call makes up by
reading the index again.

The WebSocket pump relies on this. It races `next()` against the socket, so
that it sees the client leave, and abandons the call whenever the client sends
any frame, not only a close. Since the budget point, that can also happen
between two batches of a long replay. The embedding worker's timed wait
abandons it the same way.

**Replicated writes reach subscribers.** This was once a real gap: an applied
remote entry keeps its *originating* stamp, so it lands in the oplog behind the
local tail, and a subscriber past that point would never have seen it. Streams
now follow a second ordering over local arrival sequence (`oplog_arrival`) while
the oplog stays keyed by origin stamp for conflict resolution and anti-entropy.
A resume token is translated to an arrival position at watch time on the member
that issued it, and resumed from its delivered vector on any other — see
[Resuming on another member](#resuming-on-another-member).
[ADR-030](decisions.md), and [Oplog](oplog.md) for the mechanism.

**Collection DDL is filtered out.** Create and drop append `kind = Collection`
entries with no document. The WebSocket layer drops them rather than emitting
malformed document events.

---

## Next

- [Messaging](messaging.md) — plain-word pub/sub contract, `appendOnly` event topics, push-notify latency, and 3-node benchmarks
- [Oplog](oplog.md) — the log being consumed
- [HTTP API](http-api.md) — the endpoint reference
- [Security](security.md) — why `watch` is a separate action from `read`
