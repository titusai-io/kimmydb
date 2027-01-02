# Webhooks

[← Documentation index](README.md)

Register a URL and the cluster pushes change events to it. The same events a
[change stream](change-streams.md) carries, for consumers that cannot hold a
WebSocket open — so an update that leaves a document as it was delivers
nothing ([ADR-208](decisions.md)).

```bash
curl -X POST https://node:7878/v1/db/shop/coll/orders/webhooks \
  -H "Authorization: Bearer $TOKEN" \
  -d '{"url":"https://example.com/hook","operations":["insert","delete"]}'

{"id":"wh_…","url":"https://example.com/hook","secret":"…",
 "note":"the secret is shown once and cannot be retrieved later"}
```

`operations` is optional: absent or empty is `insert`, `update`, `replace` and `delete` (or `["semanticMatch"]` when `semantic` is supplied). `conflictResolved`, `outReplaced` and `semanticMatch` are the
operations that are never implied by an ordinary subscription: name one to be told of [lost writes](#lost-writes-conflictresolved), [writes a replacing `$out`
made late](#lost-writes-outreplaced), or [semantic matches](#semantic-webhooks).

`filter` is optional: an ordinary KimmyDB filter object evaluated server-side
before delivery, using the exact same predicate rules and `$expr` depth and
complexity bounds as WebSocket [change streams](change-streams.md#server-side-filtering-filter-and-operations).
On `insert`, `update`, and `replace`, the filter is evaluated against the
event's document (member-held state under `field` merge; post-image under
`document` merge). On `delete` and other events without a document, there is no
pre-image: a filter reading `_id` only is evaluated against `documentKey`; any
other filter passes the event through whenever its operation is included in
`operations` (omit `delete` from `operations` if you do not want deletes).
Filtered-out events are not delivered, while delivery progress still advances
past them without sending empty batches. A filtered webhook is a notification
feed, not a materialized view: an update that causes a document to stop matching
is simply skipped. An event whose filter could not be evaluated, for want of time (two seconds
for the events of one delivery) or of memory (`aggregate.expression_memory_bytes`), is not skipped: it is sent [without its
document](#when-the-filter-could-not-be-evaluated).

The filters of all webhooks have [a share of the member's memory](operations.md#memory-of-the-filters-that-are-kept)
together. Registering or updating one whose filter finds no room there is refused with `503 timeout` and
`retry: wait`, and one whose filter takes more than the whole share with `413 payload_too_large`. Nothing is
written then. Filters that take less than 16 KiB are not counted. A member that has more registered filters than
it has room for, from an earlier release or from a larger member of the cluster, keeps those that fit and reads each
of the others when its events are due, so deliveries to those are slower and no event is skipped.
Changes to a very large webhook, listings of it, and registrations or changes that send a large filter beside it wait
for one another on a small member: one that waits longer than a request may take (`server.request_timeout_secs`) is
answered `503 timeout` and can be sent again.

An existing subscription's `url`, `operations`, `filter`, `semantic`,
`maxAttempts`, or `deadLetterCollection` can be updated in place without
rotating its signing secret or resetting delivery progress:

```bash
curl -X PATCH https://node:7878/v1/db/shop/coll/orders/webhooks/$ID \
  -H "Authorization: Bearer $TOKEN" \
  -d '{"filter":{"status":"paid"},"maxAttempts":5,"deadLetterCollection":"orders_dlq"}'
```

Pass `null` on `PATCH` for `filter`, `semantic`, `maxAttempts`, or
`deadLetterCollection` to clear that field (`maxAttempts` cannot be cleared
while `deadLetterCollection` is still set). Invalid filters, semantic
specifications, or give-up settings are refused `400 bad_request`.

### Semantic webhooks

A webhook on a collection with a [vector configuration](vectors.md) may include
a `semantic` object (`{ "query": "...", "minScore": 0.8 }` or
`{ "vector": [...], "minScore": 0.8 }`):

```bash
curl -X POST https://node:7878/v1/db/app/coll/alerts/webhooks \
  -H "Authorization: Bearer $TOKEN" \
  -d '{"url":"https://example.com/hook","semantic":{"query":"disk outage","minScore":0.8},"filter":{"channel":"ops"}}'
```

- **Authorization:** requires both `webhook` and `search` on the collection (`403 forbidden` if `search` is missing, on both `POST` and `PATCH`).
- **One-time query embedding:** when `semantic.query` is supplied, the server embeds it once at registration or `PATCH` time and stores the resolved vector and the collection's `VectorConfig` fingerprint in `__kimmy.__webhooks` so the dispatcher never calls the embedding provider during delivery.
- **Event payload:** matching embeddings emit `operationType: "semanticMatch"` on the parent collection (never `{coll}.__vectors`), carrying `eventId`, `database`, `collection`, `documentKey`, `document` (omitted with `documentOmitted: "payloadTooLarge"` only if a lone event exceeds `webhooks.max_payload_bytes`), `score`, `chunkIndex`, `vectorStamp`, and `clusterTime`. Multi-chunk documents emit at most once per embedding write using the best-scoring chunk, and optional `filter` is applied with `AND` semantics.
- **Vector configuration changes:** if the collection's vector configuration changes or is removed, the dispatcher stops scoring under the stale configuration, delivers a single `{"operationType": "invalidate", "reason": "vectorConfigChanged"}` event, marks `semanticInvalidated` in `GET /webhooks`, and pauses the subscription until updated via `PATCH`.
- **Per-collection cap:** counted together with active WebSocket semantic watches against `vector.max_semantic_subscriptions` (default `64`; `429 rate_limited` past the cap).

`receiverToken` is optional. `true` registers a receiver that keeps a token: every
delivery names where the receiver stands ([Keeping a token](#keeping-a-token)), and it
is sent documents and the values of a lost write ([What an event
shows](#what-an-event-shows)). Absent or `false`, the receiver keeps no token and
is sent neither. The listing shows it as registered. New in 0.62.0: before it, a
registration could not carry it.

Registering requires the **`webhook`** action on the collection. It is separate
from `watch` on purpose: a change stream ends when the client disconnects and
dies with its token, while a webhook keeps sending to an address the grant never
named. Only `admin` implies it.

---

## Verifying a delivery

Every request carries three headers:

| Header | |
|---|---|
| `X-Kimmy-Event-Id` | The `eventId` of the **first** event in the batch; empty on a delivery with no events. Never drop a whole request by it ([below](#delivery-is-at-least-once)) |
| `X-Kimmy-Timestamp` | Milliseconds since the epoch |
| `X-Kimmy-Signature` | `HMAC-SHA256(secret, timestamp + "." + body)`, hex |

```python
expected = hmac.new(secret, f"{timestamp}.".encode() + body, hashlib.sha256).hexdigest()
if not hmac.compare_digest(signature, expected):
    return 401
```

The timestamp is **inside** the signature. Signing the body alone would leave it
free to change, so a captured delivery could be replayed later with a fresh
timestamp and still verify.

The body is a batch. To a receiver that keeps a token (`receiverToken: true`, [Keeping
a token](#keeping-a-token)) an event carries the document, and the body also carries the
`from` and `to` tokens:

```json
{ "subscription": "wh_…", "from": "<the token you hold>", "to": "<the next one>",
  "events": [ { "eventId": "1786…-ec4c…-0000…", "operationType": "insert",
                "database": "shop", "collection": "orders",
                "clusterTime": "1786…", "documentKey": {"_id": 1},
                "fullDocument": {"_id": 1, "item": "widget"} } ] }
```

To a receiver that keeps no token the same event carries no document ([What an
event shows](#what-an-event-shows)):

```json
{ "eventId": "1786…-ec4c…-0000…", "operationType": "insert",
  "database": "shop", "collection": "orders", "clusterTime": "1786…",
  "documentKey": {"_id": 1}, "documentOmitted": "noReceiverToken" }
```

Every event names its database and collection, so one receiver fed by several
subscriptions routes on the body rather than on which URL was called.

---

## Delivery is at-least-once

**Deduplicate on `eventId`, unless the receiver keeps a token.** Exactly-once is
not achievable over a network by any design, so the id is stable across
redeliveries and identical on every node — a set-membership test is all a
receiver needs. A receiver that keeps a token judges each delivery by the token
instead, and must not drop events by their id ahead of it ([Keeping a
token](#keeping-a-token)).

**Drop events one by one, never a whole request by its header.**
`X-Kimmy-Event-Id` names the first event alone. A request that is sent again can
open with the same event and carry more behind it, so a receiver that drops the
request by its header can lose what follows.

The id is the change's stamp, `{hlc}-{node}-{epoch}`: the HLC as
`<wall ms>.<counter>`, the node id as its hyphenated UUID, and the epoch as 36
lowercase hex digits, so the epoch is always the last 36 characters. For
example:

```
1794482424658.0-92182685-4a9c-4903-9123-223d2c353993-000001a1ca93180000005c1e9a07d2b4f836
```

The epoch is in it since 0.61.0 (the id was `{hlc}-{node}` before): a node's
epoch changes when it is restored or rewound, and a change made after that can
share an HLC with one made before, so the epoch is what keeps the two ids apart.
**A receiver that deduplicates on the id needs no change other than accepting
the longer id.** Treat it as an opaque string.

Duplicates should be rare rather than routine: a crash mid-delivery, or a brief
disagreement about cluster membership. Answer `2xx` and the batch is marked
delivered; answer anything else, or time out, and it is retried.

**Ordering holds per subscription per origin node.** There is no total order
across nodes, which is what the leaderless design says everywhere else.

**A change is sent at least once, or the receiver is told to read the collection
again, and the read shows that document at least as new.** The limits of that are
[below](#what-a-webhook-does-not-promise). Where a change is not sent:

- **After an `invalidate`, whatever its reason, a receiver that keeps a token is
  not sent a change the node already held if the node holds a newer version of
  that document** (`document` collections). Sent, it would put an older document
  on top of the one the receiver has just read. Where the node holds no document,
  its deletes are sent and its other changes are not. So a receiver that records
  every change, or that lists only some `operations`, can miss an event.
- **The same holds when delivery moves to another node, with no read.** An older
  change is not sent where the new node holds a newer version. The receiver has
  been shown that version, or will be sent it.
- **A late change of a dropped or replaced collection is not sent,** to either kind of
  receiver. Once a receiver has been told a collection was dropped or replaced (an
  `invalidate`, reason `CollectionDropped` or `CollectionReplaced`,
  [below](#when-the-collection-is-dropped-invalidate)), a change stamped at or
  before that drop or replacement that reaches the delivering node only afterwards is
  never sent to it. Sent, it would put a removed document back into a copy the receiver
  has just read again.
- **A write that had already lost when it reached the delivering node is not
  sent,** to either kind of receiver (`document` collections): the node held a
  newer version of the document, and nothing changed there. The newer version is
  sent, or the receiver is told to read again. This happens in ordinary running,
  where two nodes write the same document, so a receiver that records every
  version can miss this one.

**A new subscription starts from now.** Registering does not replay history —
otherwise a webhook on a busy collection would be answered with up to a whole
`oplog_retention_secs` of events nobody asked for. It can be sent one
`invalidate`, reason `StateApplied`, at its first delivery, for state the node
took in before the subscription was registered
([below](#when-a-node-holds-state-without-its-changes-stateapplied)), and on a
database that was ever rewound it is told once to read again
([In a cluster](#in-a-cluster)).

**To keep a copy, register first, then read the collection,** and apply the
events on top of what was read. Read first, and a change made after the read and
before the registration is never sent.

---

## What an event shows

**To a receiver that keeps a token, a document event is what a [change
stream](change-streams.md) shows**, read by the delivering node when it sends the
event, never the write's own copy of the document:

- In a `field` collection the event carries the document as the delivering node
  holds it, under the write's name. Where the document stands, a delete is sent as
  `replace`; where it does not, any write of it is sent as `delete`. So a receiver
  that applies each event's document in order ends holding what that node holds.
- `operations` is judged on the name **sent**: a subscription that lists `delete`
  alone is told a removal that arrives under an update's entry.
- In a `document` collection the event carries the write's own document.
- A write of a collection that was dropped, and perhaps made again, is sent
  **bare**: its own name, `documentKey`, and no `fullDocument`. Nothing of its
  content is sent in any form. Every such write is still sent, in order.
- A stored document that cannot be read sends nothing for the subscription in that
  pass: never the write's own copy, and never a bare event. A later pass delivers it
  once it can be read.

**A receiver that keeps no token is sent no document, in any collection.** Each
document event is bare, under the write's own name, with `documentKey` and
`documentOmitted: "noReceiverToken"`. The name says what was written, not what
stands now: **on such an event, read the document; do not apply the name.**
`operations` is judged on that name. Its
[`conflictResolved`](#lost-writes-conflictresolved) events carry no value of either
write.

**Changed in 0.62.0, for receivers.** A receiver that keeps no token was sent
`fullDocument`, and `conflictResolved`'s `winner.value`, `loser.value` and
`loser.truncated`; it is now sent none of them. Registration now takes
`receiverToken`: register with `"receiverToken": true` to be sent documents.
The reason an oversized event gives (`omittedReason`) was a sentence; it is now
the token `payloadTooLarge`.

---

## Keeping a token

A receiver that keeps a copy of a collection registers with `"receiverToken":
true` and stores one string, the **token**, beside that copy. Every delivery then
says which token it starts `from` and which one it leads `to`, both inside the
signed body. Treat a token as opaque.

**On each delivery, in one transaction of its own, the receiver:**

1. compares `from` with the token it holds. The first delivery of a subscription
   has an empty `from`, and a receiver that holds no token yet matches that;
2. where they are the same, applies the events in order and stores `to`;
3. answers `2xx` with the header `X-Kimmy-Token: <to>`.

**Where they differ, it applies nothing** and answers `412` with the token it
holds in `X-Kimmy-Token`, or `none` if it holds none. The node goes on from the
token named, at its next pass. After `none` the receiver is told to read the
collection again, and the delivery that tells it has an empty `from`.

- **A `2xx` that does not echo `to` is a failed delivery,** and is tried again. So
  is a `412` that names no token, or one that cannot be read or belongs to another
  subscription.
- **A token belongs to one subscription.** A receiver that is registered again has to
  forget the token it holds first. While it holds it, it refuses every delivery of the
  new subscription, and each one is a failed delivery.
- **Do not drop events by `eventId` ahead of the token.** A receiver restored from a
  backup holds an old token, and is sent what came after it once more. With a newer
  set of ids it would drop events it has to apply again.
- **A delivery can have no events** (`events: []`). It only moves the token
  ([In a cluster](#in-a-cluster)), and is accepted like any other.
- **A token can be several KB.** It names every node whose writes the delivering node
  has looked through, in any collection, up to four times over: about 7 KB with 30 of
  them, for a receiver of one quiet collection too. A node that was
  restored counts again. The token comes back in a **response header**, so the
  receiver's server, and any proxy in front of it, must allow a header that long.

---

## In a cluster

One node delivers each subscription. It is chosen by hashing the subscription id
over the **node ids** in the live SWIM member set — a pure function every node
computes independently, so there is no leader, no election, and no coordination.

**When that node dies, another takes over** and resumes from replicated
progress, so a change that can no longer be sent is told, and nothing is sent
five times. What is not sent, and what the receiver is told instead, is under
[Delivery is at-least-once](#delivery-is-at-least-once). [ADR-045](decisions.md)
has the reasoning.

**A takeover can send again what an earlier node sent.** The node that takes
over plans from what it holds itself: it reads another node's progress, or
any token a receiver holds, its own or another node's, only lowered to what
it has received. A change the
earlier node sent and the new one has not yet received is therefore sent again
once it arrives, rather than passed over. The same holds for a subscription's
first delivery, which starts from the progress recorded when it was registered.
That is a repeat, never a loss: a receiver with no token knows it by its `eventId`,
and one that keeps a token applies it. The receiver can also be told to read again
once more: a node that has itself taken state into the collection tells a receiver of
it once, even where the earlier node had told it of its own ([below](#when-a-node-holds-state-without-its-changes-stateapplied)).

**A node waits for a write the receiver was shown and the node lacks.** A
receiver that keeps a token has been shown the writes its token names. A node
that lacks one of them sends that subscription nothing until it holds it, and
the listing names the nodes it waits for in `waitingOn` (each
`{ node, since, listed }`). The wait has no time limit: where the node that made the
write is gone for good, see [below](#what-a-webhook-does-not-promise).

**After a rewind** (`kimmyd restore --until`), **every receiver is told once to
read the collection again,** with a token or without, whatever `operations`
lists: one `invalidate`, `StateApplied`, or `EventsNotRetained` where its token
cannot be continued. The node that delivers the subscription sends it at its
first pass, also where there is no change to send, so the receivers of a rewound
database all read at about the same time. A receiver that has accepted it is
marked as told of that rewind, in its token, or in the progress records where it
keeps none, and no node tells it of the same rewind again. Where two nodes were
rewound and each told a receiver of its own rewind before either had heard of
the other's, it is told once more.

- **Until it is told, nothing is waited for.** A node that lacks a write the
  receiver was shown does not wait for it while the receiver has not been told of
  a rewind of the database: the receiver is told as soon as the node that
  delivers to it does webhook work again, and delivery goes on. If a write the
  receiver was shown is then held only by a node that is down, the copy it reads
  lacks that write until that node is back, however short the outage. Then the
  write is sent. A rewound node delivers nothing while it is catching up
  ([operations](operations.md#a-member-that-is-catching-up)); a node that was not
  rewound tells at its next pass once it has the rewind's document. Where every
  node was restored, the receivers are told when you delete `kimmy.catching-up` on
  one of them: bring every node up, let them catch up with each other, then
  delete it ([operations](operations.md#two-hosts-of-one-node-and-the-host-that-halts)).
  A node that lacks such a write logs it at `INFO`, naming the nodes whose
  writes it lacks. Once the receiver has been told, a node waits as above.
- **A write the rewind discarded is never waited for:** a rewound database runs
  alone or seeds a new cluster, and no node will send that write back to it. A
  rewound node put back into a cluster that still holds the discarded writes
  ([ADR-044](decisions.md) says it must not be) can therefore tell a receiver to
  read again while the node holding them is down.
- **The other nodes learn of the rewind** from a document the rewound node leaves
  in `__webhook_progress` (below). A node that joins it later, or that takes a
  subscription over from it, tells the receiver too. The rewound node writes the
  document at its start and at each pass of its dispatcher, once a webhook has
  been registered: it does not make the collection. While it cannot write it, its
  own dispatcher sends nothing, and the log says why
  ([operations](operations.md#point-in-time-restore)); the other nodes deliver as
  if there had been no rewind ([below](#what-a-webhook-does-not-promise)).
- **A webhook registered after a rewind is told once too,** at its first pass,
  however long after the rewind it is registered: one read it may not need. A
  webhook registered between the rewind's target and the rewind is undone with
  the rest of the database: register it again, and its receiver is told to read.
- **A rewind that discarded nothing** can rejoin its cluster
  ([operations](operations.md#point-in-time-restore)). Every subscription of that
  cluster is then told once: no node can tell that rewind apart from one that took
  something away.

**A receiver with no token can be told a change again after delivery moves.**
If the new node has delivered or recorded progress since it took over, a change
it lacked at that time is told when it arrives, even if the earlier node told
it already. **A receiver that needs its copy to end right across a change of
the delivering node keeps a token** (`receiverToken: true`): every delivery
then names where the receiver stands, and the node plans from that.

**A quiet subscription's token is moved before retention reaches it.** A
receiver that keeps a token on a collection with no wanted change for a long
time holds a token that grows old while the oplog moves on in other
collections. Before retention can collect what lies between that token and
the present, the delivering node sends it a delivery with **no events**:
`from` the token it holds, `to` a token for as far as the node has looked,
and `events: []`. The receiver accepts it as it accepts any delivery: it
applies nothing, stores `to`, and answers `2xx` with `X-Kimmy-Token: <to>`.
A node sends one at most once per margin (below), where the token is within
the margin of `storage.oplog_retention_secs`, or names nothing for a node
whose writes it has looked through (once for each such node, for example
just after a node joins and takes a subscription over); a failed one is
retried under backoff like any delivery. On a quiet pass the node also
records how far it looked from the token the receiver holds and, before
its first delivery, how far it looked from nothing (`coverage`,
below), so that the node that delivers next plans from there and does not
look through it again (what it looked through from the token, that is: how far it looked from nothing is read by the node that wrote it only,
below): at every pass while a long run of writes the
subscription does not want lies ahead, and once per progress heartbeat once
it has looked through to the present.

Progress is kept in the system collection `__webhook_progress`, one record per
subscription and node (`_id` = `{subscription}:{node}`), whose `delivered` document is
keyed by origin, `<node uuid>/<36 hex digits of the epoch>`, with the position as 10
bytes of HLC. **An entry the reader cannot use counts as nothing delivered**: a key that
is not an origin (for example the bare node id written before 0.61.0), a value that is
not binary, or a value that is not 10 bytes. The events it covered are sent again
(at-least-once, as before), not skipped. The node logs it once per process for each
subscription and key, at `WARN`, naming the subscription, the record and the key and
what is wrong with it (`a webhook progress entry cannot be read`); further hits are
`DEBUG`. No metric counts it. A subscription whose receiver keeps a token
also records, after a quiet pass, `coverage`: `{ of, through }`, where `of`
is the first 8 bytes of the SHA-256 of the token the receiver holds, in hex,
and `through` is how far the node looked from it, keyed as `delivered` is.
Every node's coverage of the token a receiver holds counts; a coverage of any
other token is ignored. Before a first delivery, `of` names no token, and only the node
that wrote it reads it. The collection also holds one document for each subscription, `_id` `registered:<subscription>`, with a `delivered` document of the
version the registering node held when it registered, written in the registration's commit and never replaced; removing the subscription
removes it. A subscription that lists `outReplaced` reads it, so that no node sends a lost write another node's registration already held.
It also holds one document for each rewind of
a node, `_id` `rewind:<origin>`, with no other field, where `<origin>` is the origin
the rewound database writes under, keyed as `delivered` is. It is never replaced,
and removing a subscription leaves it: about 80 bytes for each rewind, for good.

**Moving a node does not move its subscriptions.** Ownership follows the node
id, which lives in the database file — so a pod rescheduled onto a new IP, a
changed port, or a renumbered host keeps every subscription it had. Until M8
the address was the hash input, and re-addressing one node of three moved
**50.8%** of all subscriptions: worse than that node dying outright (25%),
because it counted as a departure *and* an arrival at once
([ADR-051](decisions.md)).

**Outside the cases [below](#what-a-webhook-does-not-promise), no change is skipped in
silence.** Where one cannot be sent, because retention has collected it or the node
holds it only as state, the receiver is told to read the collection again instead. A
write that never replicated off the node that accepted it is never sent if that node
is lost: the data is gone from the database too, and webhooks are not what failed.

---

## When an endpoint stops answering

**Backoff is per subscription**, doubling to a five-minute ceiling. One dead
endpoint delays only its own deliveries; every other subscription on the node
keeps its cadence. An `invalidate` waits for it as a change does: a subscription
whose last delivery failed is sent nothing, a read-again included, until its
backoff has run out, and the first pass after that sends what is owed then.

**While its endpoint cannot be reached, a subscription waits and stays
active.** Its place does not move, and a listing says why, for as long as it
lasts:

```json
{ "id": "wh_…",
  "unreachable": { "since": 1764720000000,
                   "lastAnswer": "endpoint returned 503 Service Unavailable",
                   "owes": { "events": 12, "readAgain": null } } }
```

`since` is this node's clock (ms) at the first failed delivery of the run,
`lastAnswer` the last failure as the delivery saw it, and `owes` what the
delivery it could not make carries: its events, and the reason of the
read-again it carries, alone or ahead of its events, else `null`; that reason
is `EventsNotRetained` or `StateApplied`. `events` counts the change events
in the delivery that failed (an `invalidate` is not one), not the backlog
behind it. The field goes once a delivery lands or the receiver names the
token it holds, or `none`. Between two attempts `lastAnswer` and `owes` stay as
the last attempt left them, so `owes` can name a change while a read-again is
owed by now. The next attempt brings them up to date.

**No subscription is stopped for falling behind retention.** If events it still
owes have been collected under `storage.oplog_retention_secs`, they no longer
exist anywhere, so resuming from whatever is left would silently skip them, a
gap the receiver could never detect. Instead the receiver is told to **read
again**: once its backoff, if its last delivery failed, has run out, it is sent
one delivery carrying one `invalidate` event, reason `EventsNotRetained`, alone,
and nothing else is sent before it.

- A receiver that keeps a token (`receiverToken: true`) gets it as a
  conditional delivery, `from` the token it holds, like any other: it applies
  it only where `from` is the token it holds, and otherwise answers `412`,
  naming that token.
- A receiver with no token gets one bare `invalidate`. It stands for what the node
  held when it was **first** sent, and every retry of it stands for the same. A
  change that lands later is sent after it. If retention takes that one too
  before the receiver answers, a second `invalidate` follows, with its own id.

The receiver reads the collection again, and delivery goes on from the place the
event stands for: what the node held there is not sent, and what came later is. A
receiver that reads late is therefore also sent changes its read already showed,
and applies them on top. A node decides this per origin, and only where something
was collected above the place the subscription has reached and at or below what
the node holds. What was collected need not have been a change the subscription
wanted, so a receiver can be told to read again when it missed nothing: one read
more, never a change fewer.

A receiver that keeps a token on a quiet subscription is spared this by the
delivery with no events (above), provided the margin, the progress heartbeat,
a dispatcher pass, one retry and `storage.max_clock_skew_secs`, and one
second over (379 s at the defaults), is below `storage.oplog_retention_secs`,
and **every node keeps the same oplog retention**: a node that takes over
with a shorter one can have collected what the token still needs. A node
whose margin is not below its retention says so at start
([operations](operations.md#configuration)).

### Give-up policy and dead-letter collection (`maxAttempts` and `deadLetterCollection`)

By default (`maxAttempts` absent), a failing endpoint backs off and retries
indefinitely so no event is ever skipped silently. For work-dispatch
subscriptions where a poison message must not stall subsequent events forever,
configure `maxAttempts` (an integer `>= 1`) and optionally
`deadLetterCollection` (a collection name in the same database):

```bash
curl -X POST https://node:7878/v1/db/shop/coll/orders/webhooks \
  -H "Authorization: Bearer $TOKEN" \
  -d '{"url":"https://example.com/hook","maxAttempts":5,"deadLetterCollection":"orders_dlq"}'
```

- **Validation and permissions.** Setting `maxAttempts: 0` or setting
  `deadLetterCollection` without `maxAttempts` is refused `400 bad_request`.
  `deadLetterCollection` must be a valid non-system, non-vector-shadow,
  non-stage collection name in the same database and cannot target the webhook's
  own source collection. Authorization matches `$out`/`$merge`: the caller must
  hold `write` on `deadLetterCollection` if it already exists, or `write` and
  `ddl` to create it at registration or update (`403 forbidden` otherwise).
  Dead-letter writes are insert-only.
- **With `deadLetterCollection`.** After `maxAttempts` consecutive delivery
  failures on a batch of change events (excluding local DNS resolver saturation),
  the dispatcher inserts one dead-letter document per event under a
  deterministic `_id` (`dlq:{subscriptionId}:{eventId}`, which equals
  `dlq:{subscriptionId}:{eventStamp}` for document operations and uses the
  canonical `cr1-…` or `or1-…` `eventId` for `conflictResolved` and
  `outReplaced`) so concurrent owners during failover and replicated
  conflict/swap-loss entries deduplicate cleanly to a single document:
  ```json
  {
    "_id": "dlq:wh_…:1794482424658.0-92182685-…",
    "subscriptionId": "wh_…",
    "sourceCollection": "orders",
    "eventStamp": "1794482424658.0-92182685-…",
    "operationType": "insert",
    "documentKey": { "_id": 42 },
    "document": { "_id": 42, "item": "widget" },
    "attempts": 5,
    "lastStatus": 500,
    "lastError": "endpoint returned 500 Internal Server Error",
    "deadLetteredAt": 1794482430000
  }
  ```
  `document` is `null` for deletes and other events without a document;
  `lastStatus` is `null` for transport, timeout, or egress failures. If
  embedding the source document would exceed the 16 MiB maximum document size,
  or in a collection with the merge policy `field` the 40 MiB for a document
  with its merge state, `document` is stored as `null` alongside `"documentOmitted": true` and
  `"omittedReason": "documentTooLarge"`. A dead letter is also one level deeper
  than its document. Where the collection does not take that (128 levels, or 100
  with the merge policy `field`), the reason is `"documentTooDeep"`. So neither a large
  nor a deep document permanently stalls the subscription. Keep the merge policy
  `document`, which registration gives the collection: one made by hand with `field`
  also refuses a document that holds a value of the types min key, max key, undefined,
  symbol or code, and the subscription then waits at it. Only after all dead-letter writes
  succeed does the dispatcher advance progress, clear backoff, increment
  `kimmy_webhook_dead_lettered_total`, and move on to the next events. If
  writing to `deadLetterCollection` fails (for example, if the collection was
  dropped or a storage error occurs), progress does **not** advance and the
  batch stays in backoff so events are never silently lost.
- **Updating `url` or `maxAttempts`.** Updating a subscription's `url` or
  `maxAttempts` via `PATCH` resets its in-memory failure count and backoff
  delay on the delivering member so a new endpoint starts with a fresh attempt
  budget.
- **Without `deadLetterCollection`.** After `maxAttempts` consecutive failures,
  the dispatcher advances progress, logs a `WARN` entry for each dropped event
  carrying the subscription, source collection, event stamp, operation type,
  document key, attempt count, and last error, increments
  `kimmy_webhook_dropped_total`, and moves on.
- **Control notices.** Standalone `invalidate` and empty token-heartbeat
  deliveries carry no change events and are never dead-lettered or dropped.

---

## When a node holds state without its changes: `StateApplied`

A node can come to hold a write with no change left to send for it:

- a snapshot page from another node brought a document of a `field` collection,
  or a **delete in a collection of any policy**, as it stands;
- a repair gave the node back a write it had counted as received and did not
  have, so the receiver's place was already past it;
- retention removed a change that a page had brought and that the node could not
  send yet;
- a change the node already held was delivered to it again, after the record of a
  drop had moved, and changed a document (`field` collections).

The documents hold the write, and no event will ever show it. So the receiver, with
a token or without, is sent **one `invalidate`, reason `StateApplied`: read the
collection again.** It comes **ahead of** the changes in the same delivery, or alone
where there are none, and delivery goes on behind it: apply the events that follow
it on top of what was read. Where the drop of the collection or a read-again for
collected events is owed as well, that one event tells both. A receiver that has
answered `none` ([Keeping a token](#keeping-a-token)) is told with the same reason.

**What was told is kept** in the receiver's token, or in the progress records for a
receiver with no token, once it has accepted the event. A restart does not tell it
again. These cost a read that the receiver may not have needed:

- **A page of another collection.** A node keeps the newest such write for each
  node that wrote one, not for each collection.
- **A new subscription,** once, for state the node took in before it was registered.
- **A change of the delivering node,** once for each node that took state into the
  collection itself and has not told the receiver yet.
- **Retention.** Each batch of up to 1,000 entries it removes can cost one, where the
  batch has a change that a page had brought and the node never sent. It goes to
  every subscription of that collection, whatever `operations` lists, and also to a
  receiver that another node has already sent the change to. If the collection was
  dropped and made again, a change from before the drop can cost one too. An
  `EventsNotRetained` can follow for the same change.

Each is one read more, never a change fewer.

---

## When the collection is dropped: `invalidate`

**Every subscription is told when its collection is dropped**, by itself or with
its database: one event, sent whatever `operations` lists (`invalidate` cannot
be listed; registering with it is `400`), to a receiver that keeps a token and to
one that does not. **The subscription goes on.** If the name is made again, the
new collection's changes follow the event.

```json
{ "eventId": "invalidate-<collection id, 16 hex>-<B>-<point>",
  "operationType": "invalidate", "reason": "CollectionDropped",
  "clusterTime": "<B>", "database": "shop", "collection": "orders" }
```

**It comes in order, not in place of what came before.** The node first sends
every change of the dropped collection it holds and has not sent, then the
`invalidate`, alone, then what follows. It is sent once the drop's removal is
complete on the delivering node: while the node is still removing the dropped
documents, no `invalidate` is sent, and the subscription's other changes still
go. A subscription registered after the removal was complete is not told it.

**A receiver that keeps a token can be told of one drop twice,** with the same
`clusterTime` and another `eventId`. After it was told, delivery can move to a node
that has not removed the collection yet, and a read-again sent by that node has the
receiver read the dropped documents back in. The drop is then told once more by a
node that has finished the removal. **Read again both times.**

**The receiver's part is the same for every reason** (`CollectionDropped`,
`CollectionReplaced`, and the read-again reasons `EventsNotRetained` and
`StateApplied`): read the collection again, replace its copy with what it reads,
and apply the events that follow on top. The reason only says why.
`CollectionDropped` does not mean "delete your copy and wait": the read may find
a new collection of the same name.

**Answer first, then read.** A delivery that is not answered within ten seconds has
failed, and reading a large collection can take longer. Record that a read is due,
in the same transaction as the token where the receiver keeps one, answer, and then
read. Apply the events behind the `invalidate`, in the same delivery and in later
ones, only after the read.

**The id and `clusterTime`.** Every `invalidate` a webhook is sent carries an
`eventId` and a `clusterTime`. `<B>` is an HLC, written as `clusterTime` is on
every event:

| The event | `<B>` |
|---|---|
| a drop or replacement | the drop's or bind's time |
| a read-again that tells of state held without its changes, or of a rewind | the time of the newest such write; else the time the node took the state in, where no such write is owed; else the time the newest rewind the receiver was not told of began |
| any other read-again | the newest position the delivery continues from: in the last token the receiver accepted or named, or, where there is none, in the recorded progress |

`<point>` names what the delivery continues from. It is the first 16 hex characters
of a SHA-256:

- **to a receiver that keeps a token,** of the `from` token sent. A retry repeats the
  id while what it tells is the same, and so does another node that takes the
  subscription over from the same token and has the same to tell;
- **to a receiver with no token,** of the progress every node has recorded for the
  subscription, merged (the highest each node's record reached, origin by origin);
  then of the state the event tells of, where it tells of any; and, for
  `EventsNotRetained`, of the place the event stands for. A retry repeats the id
  while these are the same and the node runs. State that lands between two sends
  gives a new id. So can another node that takes over, a restart, or progress of
  another node that arrives before the retry, and the receiver then reads once more.

**With no token, dropping an `invalidate` you have already acted on never loses a
change:** an event that tells more than the last one has another id. A receiver that
keeps a token goes by `from` instead, which already says whether it has accepted the
delivery.

**While a change from before the drop is held back, so is the event.** In a
`document` collection a node can hold a change of the dropped collection that it
cannot send yet (a change it received only as a page of another node's state, until
a pull brings the entry that covers it). The `invalidate` waits for that change, and
nothing after the drop is sent meanwhile. In a `field` collection a page brings
documents and no changes, so there is nothing to wait for: what the node held only as
a page's state is never sent, and the drop alone is told. A listing shows a wait for
as long as it lasts:

```json
{ "id": "wh_…",
  "dropNoticeHeld": { "since": 1764720000000,
                      "entry": "1794482424658.0-92182685-…" } }
```

`since` is this node's clock (ms) when the wait began, and `entry` the change
it waits for, as an `eventId` names it. The wait ends when a pull brings the
change's cover, or when retention takes the change; the event is then sent, and
the field goes.

A drop's `invalidate` is not a read-again: in `unreachable.owes`, a delivery
that carries one says `readAgain: null`.

**A drop and state held without its changes** are told by one event, the drop's: no
`StateApplied` goes beside it.

**When the collection is replaced in one step (`CollectionReplaced`).** When a
replacing `$out` binds a new physical collection under the logical name
([ADR-272](decisions.md)), every subscription on that name — with or without a
token, whatever `operations` lists — is sent one `invalidate` with reason
`CollectionReplaced` and `clusterTime` set to the bind's HLC, after any
remaining changes of the replaced collection and alone in its delivery. Writes
made into a hidden stage before it is bound are never delivered. A write into the
replacement from another node, made where the name already answered from it, that
reaches a node before that node holds the binding holds the subscription's delivery on
that node until the binding arrives or the stage is abandoned or buried, and is then
sent; a stage's own writes from before its binding never hold anything. A write to
the replaced collection that is stamped above the bind is not sent, however late it
reaches the delivering node: it is not a change of the collection the name answers
with ([ADR-272](decisions.md), decision 8). The
subscription goes on: writes to the visible replacement collection after the
bind are delivered under the logical collection name, and a subsequent
replacement sends another `CollectionReplaced`. A subscription registered after
the replacement is not sent a stale `CollectionReplaced` for it.

---

## What a webhook does not promise

- **The read has an ordinary read's guarantees.** It shows what the node that serves
  it holds. Read from the node that sent the `invalidate`, or from one at least as
  far on, it shows every document at least as new as the changes that are not sent. A
  node that lags can show an older document, and the receiver is not told again for
  that. The same holds for the read of one document that a receiver with no token
  makes for an event.
- **After the read a receiver can be sent a version older than the one it read.** It
  read late, or from a node that is further on. The newer version follows once the
  delivering node holds it and can send it, or the receiver is told to read again.
- **A node that dies for good can leave a subscription waiting.** If a receiver that
  keeps a token was shown a write that had not replicated, and the node holding it
  never comes back, every other node waits for that write and sends the receiver
  nothing. `waitingOn` in the listing names the node. Remove the subscription, have
  the receiver forget its token, register again, and read the collection.
- **A node that dies for good before a replacement's binding reaches a node can leave
  that node's delivery waiting.** A write into the replacement that reaches a node
  before the node holds the binding holds the subscription's delivery there until the
  binding arrives or the replacement is abandoned or buried. If every node that holds
  the binding is lost for good, and no later replacement or drop of the collection
  ends the replacement, the node waits until oplog retention collects the write: the
  receiver is then sent an `invalidate` with reason `EventsNotRetained`, reads again,
  and the delivery moves past the write. To end the wait sooner, remove the
  subscription, register again, and read the collection.
- **A node that dies for good can take a drop with it.** If the delivering node holds
  a drop that has not replicated, and never comes back, no other node knows of it. A
  receiver that was already told has read an empty collection, and is told nothing
  more. One that was not told yet can miss a write which that node held only as state.
- **A receiver that moved away before a repair.** When a node is given back a write it
  had counted and did not have, it tells its own receivers. A receiver that has
  already moved to another node, one that held that write all along, is not told, and
  keeps the older document until that document is next written.
- **With no token, a drop or a replacement is told once.** If delivery then moves to a
  node that has not removed the collection yet (or has not yet bound its replacement),
  and that node sends a read-again, the receiver can read the dropped documents, or the
  replaced collection, back in and keep them. A receiver that keeps a token is told
  again.
- **A rewound node that leaves for good before a webhook is registered** leaves no
  document of its rewind, so no other node learns of it. A receiver that still holds a
  copy from before the rewind, and that is registered on another node, is not told.
  Read the collection again after a rewind.
- **A rewound node that cannot leave its document** leaves the other nodes as if there
  had been no rewind until it can: they do not tell the receivers they deliver. If it
  stops for good before it can, they never do. Its log says so, at the start and at
  each pass.
- **With cluster membership off, a second rewind of one node may not be told by the
  other nodes.** The other nodes count the rewind whose epoch is the newest. A second rewind
  from a backup older than the first, on a host whose clock is behind, can have the
  older epoch, and then the other nodes do not tell it. The rewound node always tells
  its own. With membership on, such a host halts ([ADR-274](decisions.md)).
- **A repair of `__webhook_progress` itself** can bring a node a record that names a
  rewind before the rewind's document, where the collection holds more records than
  one snapshot page does. Until the document arrives, that node can plan a delivery
  from a record made before the rewind, and a change that wins only because of the
  rewind can go unsent.
- **A drop can wait for a held change until retention takes that change,** up to about
  `oplog_retention_secs` ([above](#when-the-collection-is-dropped-invalidate)). The drop
  is then told, and that one change is not sent. After a rewind the notice of the
  rewind waits with it.
- **An endpoint that is down for longer than tombstones are kept** can miss a drop, if the
  name was not made again: the record of the drop is gone before it was told. The record
  is kept for longer while the node's log still holds a change of that collection. Where
  retention has also passed the receiver's place, it is told to read again.
- **There is no one order across nodes** ([above](#delivery-is-at-least-once)).

Only a receiver that keeps a token can keep a copy that ends right, within these
limits.

---

## Where a webhook may point

Loopback, link-local (`169.254.0.0/16` — cloud metadata), RFC1918, carrier NAT
and reserved ranges are **refused**. Without that, anyone who can register a
webhook could make the database probe its own network and read the instance's
cloud credentials.

```toml
[webhooks]
allowed_hosts = ["internal.corp"]   # exempt specific hosts
```

The host is resolved and **every** address checked, at registration *and* before
each delivery — a name that resolves publicly today can resolve inward tomorrow.
Redirects are refused for the same reason.

The delivery check runs **inside the HTTP client's own resolver**, so the
addresses it approves are, by construction, the addresses the connection uses.
Checking on one resolution and dialling on another would leave a zero-TTL name
a window between the two. The check before the send stays as well: behind
`HTTP_PROXY` or `HTTPS_PROXY` the client resolves only the proxy's name, and
that check is then the only one of the target's addresses.

**A host that does not resolve is a failed delivery, not a stalled node.** The
lookup runs off the node's async workers and inside the ten-second delivery
timeout, so a resolver that has stopped answering fails that delivery at the
timeout and the subscription backs off, exactly as for an endpoint that has
stopped answering. Lookups are shared and bounded: deliveries to one host wait
on one lookup, a failed lookup is reused for 5 s, and at most 16 run at once
across the node ([Operations](operations.md#discovery-formats)). A delivery
refused because all 16 were busy is tried again at the next pass and does not
count against the subscription's backoff: what fills them need not be its own.
Registration resolves the host the same way, under the request's deadline,
from 4 slots of its own, so registrations cannot take the deliveries'; a
registration refused because those are busy is answered `503 resolver_busy`
with `Retry-After`, and a host that does not resolve is a `400`.

---

## How much a node will spend on delivery

```toml
[webhooks]
max_concurrent_deliveries = 8        # in flight at once, all subscriptions
max_payload_bytes = 1048576          # largest request body
```

Deliveries run **concurrently up to the bound**. That is not a throughput
tweak: a node that delivered one at a time would let a single endpoint that has
stopped answering hold everything else for the full ten-second timeout, so a
webhook you do not control would decide when the ones you do control fire. The
bound is the other half — a webhook on a hot collection cannot consume every
outbound connection the node has.

Ordering is unaffected. Each subscription still sends one batch at a time, so
events arrive in oplog order per subscription per origin node, exactly as
before.

When a subscription has backlog or filtered/unwanted oplog entries ahead of it,
the dispatcher drains multiple bounded batches within a single two-second tick
(up to its per-subscription round cap and per-tick time budget, yielding between
rounds) instead of waiting a full tick after every batch. Draining stops
immediately for any subscription that catches up, fails a delivery (entering
backoff), waits for a replacement binding, or sends an `invalidate` notice.

### When a document is too large

Batches are trimmed to fit `max_payload_bytes`; whatever does not fit goes in
the next request. The size is the size of what is sent: in a `field` collection,
the document the delivering node holds. A **single** event whose document alone
exceeds the cap is delivered without it:

```json
{
  "eventId": "1754923010455.0-9f2c…",
  "operationType": "update",
  "documentKey": { "_id": 42 },
  "fullDocumentOmitted": true,
  "omittedReason": "payloadTooLarge"
}
```

`omittedReason` is a token. Until 0.62.0 it was the sentence `"document exceeds
webhooks.max_payload_bytes; fetch it from the collection"`, which
`payloadTooLarge` replaces.

The change is still delivered — only the copy of the document is not, and the
receiver can read it from the collection. Dropping the event instead would
leave a gap the receiver could never detect, which is the whole reason
a receiver behind retention is told to read again rather than silently resumed.

### When the filter could not be evaluated

An event is sent the same way, to a receiver that is sent no documents as well, when the
subscription's `filter` ran out of time or memory over its document:

```json
{
  "eventId": "1754923010455.0-9f2c…",
  "operationType": "update",
  "documentKey": { "_id": 42 },
  "fullDocumentOmitted": true,
  "omittedReason": "filterNotEvaluated"
}
```

The document may match the filter or not. Read it from the collection and
decide. The events behind it are delivered as always. A `semanticMatch` event is marked the same
way and has no `document`. New in 0.76.0.

---

## Observability

| Series | |
|---|---|
| `kimmy_webhook_deliveries_total{outcome}` | `delivered` / `failed` batches |
| `kimmy_webhook_events_total` | Events pushed. A `conflictResolved` event counts each time it is sent, and one lost write can be sent more than once |
| `kimmy_webhook_dead_lettered_total` | Events written to a `deadLetterCollection` after reaching `maxAttempts` |
| `kimmy_webhook_dropped_total` | Events dropped after reaching `maxAttempts` with no `deadLetterCollection` |
| `kimmy_webhook_subscriptions{state}` | `active` / `unreadable`, as this node sees the registry. `unreadable` counts records that do not decode as a subscription, and should read 0 |
| `kimmy_webhook_subscriptions_stalled{cause}` | Subscriptions this node delivers whose events are held up: `waiting` for a write another node holds (`waitingOn` in the listing), or `unreachable`. One can count in both |
| `kimmy_webhook_backlog_seconds` | Age of the oldest undelivered event |

**`kimmy_webhook_backlog_seconds` is the one to alert on.** It answers "how far
behind is this node's delivery", which is the question a failing endpoint,
a slow one and a saturated one all show up in. It covers only the subscriptions
this node **owns** — a node that has stood down reports nothing, so summing
across a cluster does not multiply one subscription's lag by the number of
nodes.

**A subscription that waits for another node's write is not in it.** Alert on
`kimmy_webhook_subscriptions_stalled{cause="waiting"}` as well, where it stays
above 0 for longer than a few `cluster.sync_interval_secs`: the wait has no time
limit, and the receiver is sent nothing while it lasts. A shorter one is ordinary
after a takeover. Only the node that delivers a subscription counts it, so take
the sum of this series across nodes, for each cause by itself.

`kimmy_webhook_subscriptions` is per node and counts the whole registry, which
replicates; take the max across nodes rather than the sum.

Registering and removing a subscription are recorded on
the `kimmy::audit` target — registering one grants ongoing egress, so it belongs
in the same stream as authorization decisions.

---

## Lost writes: `conflictResolved`

A `field` collection merges two writes to different fields of one document instead of keeping only the newer document. When the merge
has to choose (two writes to one field, a delete against a write, an insert against another insert) it keeps one and records what it
dropped. A subscription that **lists** `conflictResolved` is sent that record as an event:

```bash
curl -X POST https://node:7878/v1/db/shop/coll/orders/webhooks \
  -H "Authorization: Bearer $TOKEN" \
  -d '{"url":"https://example.com/hook","operations":["conflictResolved"]}'
```

It is **opt-in**. An absent or empty `operations` is `insert`, `update`, `replace` and `delete`, and never this one, so a subscription
registered before the event existed does not start receiving a new kind of event. Only a collection created with `"mergePolicy":
"field"` can be subscribed to it: the policy cannot change, a `document` collection never loses a write to a merge, and registering is
refused with `400` rather than accepted and left silent.

```json
{ "subscription": "wh_…",
  "events": [ { "eventId": "cr1-77950a6b…", "operationType": "conflictResolved",
                "database": "shop", "collection": "orders", "clusterTime": "1795…",
                "documentKey": {"_id": 1}, "path": "x", "kind": "clash",
                "loser":  {"stamp": "1795…-1a2b…-0000…", "value": 1, "truncated": false},
                "winner": {"stamp": "1795…-9f3c…-0000…", "value": 2} } ] }
```

The fields are the ones a [change stream](change-streams.md#conflictresolved) carries, without the resume token. `loser` names the write
that was dropped (its stamp, its value, cut to `storage.loss_value_cut_bytes` (64 by default) and marked `truncated` when longer). `winner` is what stands **at the moment of
delivery**, read by the node that delivers: the stamp and value of the cell now at `path`, or `null` when the document is gone.

**To a receiver that keeps no token, neither value is sent.** `loser` is `{"stamp": …, "valueOmitted": true, "omittedReason":
"noReceiverToken"}`, with no `truncated` (which describes the value), and `winner` is the same with the winner's stamp (`null` stays
`null`). `path`, `kind`, `documentKey` and the ids stay. **A report of a life that has ended** (the collection was dropped, and
perhaps made again) leaves both values out for every receiver, as a [change stream](change-streams.md#conflictresolved) does:
`"winner": {"valueOmitted": true, "omittedReason": "historyEntry"}` with no stamp, and `loser` with its stamp and `"omittedReason":
"historyEntry"`. That reason is kept over `noReceiverToken`.

### What to do with it

**Deduplicate on `eventId`, and never compare bodies.** The `eventId` is `cr1-` and a SHA-256 of the collection, the document key, the
kind, the path and the lost write's stamp. It is the same on every node and in every redelivery, and it never looks like the stamp
`eventId` of a document event. Two deliveries of one `eventId` carry the same `loser` and may carry a different `winner`, because
each is read when it is sent and a write may have landed in between. The `X-Kimmy-Event-Id` header of a batch is the `eventId` of its
first event, so a batch that opens with a lost write has a `cr1-` id there.

**Expect a lost write more than once, up to once per member.** Every member that takes the record into its state keeps an entry of its
own for it, and the node that delivers a subscription sends every such entry it holds, its own and the ones it was sent by other
members, so that a record is not lost when the delivering node never held it itself. In a cluster of *M* members one lost write can
therefore arrive up to *M* times under one `eventId`, and more after the delivering node changes. That is the at-least-once contract
above, and the reason for the id. Each carries the `clusterTime` of the entry that carried it, so that is the one field of copies that differs. A delivery's order is, as for every event, per subscription per origin node.

**A lost write the cluster dropped never arrives.** A member keeps at most `storage.loss_records_per_document` records for a document
(4 by default) and cuts the values it keeps; a record past that is not kept, so no event is made of it.

### When the winner is too large

The loser's value is cut, but the winner can be a whole subdocument or array. An event that alone exceeds
`webhooks.max_payload_bytes` is sent with the winner's value left out, and says so, never dropped:

```json
"winner": { "stamp": "1795…-9f3c…-0000…", "valueOmitted": true,
            "omittedReason": "payloadTooLarge" }
```

Until 0.62.0 this `omittedReason` was the sentence `"value exceeds webhooks.max_payload_bytes; read the cell from the
collection"`, which the token `payloadTooLarge` replaces.

---


## Lost writes: `outReplaced`

A replacing `$out` swaps a collection for a new one. A write to the old collection that lands after the swap is late: the new collection
does not hold it. A subscription that **lists** `outReplaced` is sent a record of each, once the replaced collection is buried:

```bash
curl -X POST https://node:7878/v1/db/shop/coll/orders/webhooks \
  -H "Authorization: Bearer $TOKEN" \
  -d '{"url":"https://example.com/hook","operations":["outReplaced"]}'
```

It is **opt-in**, like `conflictResolved`: an absent or empty `operations` never includes it. It is sent for the name the subscription is
registered on, whichever collection the name serves now.

A subscription on a collection that merges `field` by `field` is sent one event for each **cell** a late write made (a field, a
counter, an insert, a delete), with `path` and `loser.value` where a `document` collection's event has `image`; see
[change streams](change-streams.md#outreplaced) for what each carries and for the `K` cells of a document that are kept.

```json
{ "subscription": "wh_…",
  "events": [ { "eventId": "or1-5c1f0a6e…", "operationType": "outReplaced",
                "database": "shop", "collection": "orders", "name": "orders", "clusterTime": "1795…",
                "documentKey": {"_id": 1}, "loser": {"stamp": "1795…-1a2b…-0000…"},
                "image": {"_id": 1, "v": "late"}, "truncated": false } ] }
```

The fields are the ones a [change stream](change-streams.md#outreplaced) carries, without the resume token. **To a receiver that keeps
no token, no image is sent**: `"imageOmitted": true, "omittedReason": "noReceiverToken"`, with no `truncated` (which describes the
image). An event that alone exceeds `webhooks.max_payload_bytes` is sent the same way with `"omittedReason": "payloadTooLarge"`; an event
is never dropped for its size. A `field` cell's event leaves out `loser.value` in the same cases, and keeps `path`.

**Deduplicate on `eventId`**, which is `or1-` and a SHA-256 of the name's id, the document key, the cell (a `field` collection's) and the lost write's stamp. It is the same
on every node and in every redelivery, and it never looks like the stamp `eventId` of a document event. Every member that reports the write
keeps an entry of its own for it, and the node that delivers a subscription sends every such entry it holds: expect one lost write up to
once per member, under one `eventId`. That entry is the member's own observation and no member is ever sent another's, so a node that
takes a subscription over, with or without a receiver token, sends its own, whatever the place the node before it had reached: where the old owner delivered later writes
of this node's, the new owner still sends this node's observations, and may send once more one the old owner's receiver already heard,
under the same `eventId`. **The registration is a floor under what a node sends, and never raises the place:** the node that registered it recorded
what it held then, and an observation of this node's at or below that is left out, on a takeover and on a first delivery by a node that
did not register it, where the place it plans from is at or above that floor. A place below the registration at this node's origin (the member that delivered first lagged this node) stays where it is, and the observations between it and the registration are still sent. A subscription registered by a build that did not record it sends such an observation, within the retention time. The document writes that owner had delivered are not sent again, except that the new owner's first delivery, if it stops short of the end of
what the node holds, may send some of them once more.

## Next

- [Messaging](messaging.md) — plain-word pub/sub contract, scope boundaries, and 3-node benchmarks
- [Change streams](change-streams.md) — the same events, client-held
- [Decisions](decisions.md) — ADR-045 on ownership and progress
- [Security](security.md) — the `webhook` action among the others
