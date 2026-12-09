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

`operations` is optional: absent or empty is `insert`, `update`, `replace` and `delete`. `conflictResolved` is the one operation that is
never implied: name it to be told of [lost writes](#lost-writes-conflictresolved).

`receiverToken` is optional. `true` registers a receiver that keeps a token: every
delivery names where the receiver stands ([In a cluster](#in-a-cluster)), and it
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
| `X-Kimmy-Event-Id` | Stable, globally unique id of the first event in the batch |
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

The body is a batch. To a receiver that keeps a token (`receiverToken: true`, [In a
cluster](#in-a-cluster)) an event carries the document, and the body also carries the
`from` and `to` tokens:

```json
{ "subscription": "wh_…",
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

**Deduplicate on `eventId`.** Exactly-once is not achievable over a network by
any design, so the id is stable across redeliveries and identical on every node
— a set-membership test is all a receiver needs.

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

**The one exception: a late change of a dropped collection is not sent.** Once
a receiver has been told a collection was dropped (an `invalidate`, reason
`CollectionDropped`, [below](#when-the-collection-is-dropped-invalidate)), a
change stamped at or before that drop that reaches the delivering node only
afterwards is never sent to it. Sent, it would put a removed document back into
a copy the receiver has just read again.

**A new subscription starts from now.** Registering does not replay history —
otherwise a webhook on a busy collection would be answered with up to a whole
`oplog_retention_secs` of events nobody asked for.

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

## In a cluster

One node delivers each subscription. It is chosen by hashing the subscription id
over the **node ids** in the live SWIM member set — a pure function every node
computes independently, so there is no leader, no election, and no coordination.

**When that node dies, another takes over** and resumes from replicated
progress, so nothing is lost and nothing is sent five times.
[ADR-045](decisions.md) has the reasoning.

**A takeover can send again what an earlier node sent.** The node that takes
over plans from what it holds itself: it reads another node's progress, or
any token a receiver holds, its own or another node's, only lowered to what
it has received. A change the
earlier node sent and the new one has not yet received is therefore sent again
once it arrives, rather than passed over. The same holds for a subscription's
first delivery, which starts from the progress recorded when it was registered.
That is a repeat, which `eventId` deduplicates, never a loss.

**A node waits for a write the receiver was shown and the node lacks.** A
receiver that keeps a token has been shown the writes its token names. A node
that lacks one of them sends that subscription nothing until it holds it, and
the listing names the nodes it waits for in `waitingOn` (each
`{ node, since, listed }`).

**After a rewind** (`kimmyd restore --until`), a write the rewind discarded is
not waited for: a rewound database runs alone or seeds a new cluster, and no
node will send that write back to it. Where that is all a node lacks, the
receiver is told to read again (one `invalidate`, `EventsNotRetained`, as
below), and delivery goes on. Where the node also lacks another node's write, it
still waits, and names that node only. A rewound node put back into a cluster
that still holds the discarded writes ([ADR-044](decisions.md) says it must not
be) can therefore tell a receiver to read again while the node holding them is
down.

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
records how far it looked from the token the receiver holds (`coverage`,
below), so that the node that delivers next plans from there and does not
look through it again: at every pass while a long run of writes the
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
other token is ignored.

**Moving a node does not move its subscriptions.** Ownership follows the node
id, which lives in the database file — so a pod rescheduled onto a new IP, a
changed port, or a renumbered host keeps every subscription it had. Until M8
the address was the hash input, and re-addressing one node of three moved
**50.8%** of all subscriptions: worse than that node dying outright (25%),
because it counted as a departure *and* an arrival at once
([ADR-051](decisions.md)).

The only way an event is never delivered is if the write never replicated off
the node that accepted it — in which case the data is gone from the database
too, and webhooks are not what failed.

---

## When an endpoint stops answering

**Backoff is per subscription**, doubling to a five-minute ceiling. One dead
endpoint delays only its own deliveries; every other subscription on the node
keeps its cadence.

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
token it holds, or `none`.

**No subscription is stopped for falling behind retention.** If events it still
owes have been collected under `storage.oplog_retention_secs`, they no longer
exist anywhere, so resuming from whatever is left would silently skip them, a
gap the receiver could never detect. Instead the receiver is told to **read
again**: it is sent one delivery carrying one `invalidate` event, reason
`EventsNotRetained`, alone, and nothing else is sent before it.

- A receiver that keeps a token (`receiverToken: true`) gets it as a
  conditional delivery, `from` the token it holds, like any other: it applies
  it only where `from` is the token it holds, and otherwise answers `412`,
  naming that token.
- A receiver with no token gets one bare `invalidate`.

The receiver reads the collection again, and delivery goes on from there: what
the read covers is not sent. A node decides this per origin, and only where
something was collected above the place the subscription has reached and at or
below what the node holds, so a subscription that has missed nothing is never
told to read again.

A receiver that keeps a token on a quiet subscription is spared this by the
delivery with no events (above), provided the margin, the progress heartbeat,
a dispatcher pass, one retry and `storage.max_clock_skew_secs`, and one
second over (379 s at the defaults), is below `storage.oplog_retention_secs`,
and **every node keeps the same oplog retention**: a node that takes over
with a shorter one can have collected what the token still needs. A node
whose margin is not below its retention says so at start
([operations](operations.md#configuration)).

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

**The receiver's part is the same for every reason** (`CollectionDropped`, and
the read-again reasons `EventsNotRetained` and `StateApplied`): read the
collection again, replace its copy with what it reads, and apply the events
that follow on top. The reason only says why. `CollectionDropped` does not mean
"delete your copy and wait": the read may find a new collection of the same
name.

**The id and `clusterTime`.** Every `invalidate` a webhook is sent carries an
`eventId` and a `clusterTime`. `<B>` is an HLC, written as `clusterTime` is on
every event: for a drop, the drop's time; for a read-again, the place the
delivery continues from. `<point>` names where the delivery continues from: the
first 16 hex characters of a SHA-256 of the `from` token sent, or, to a receiver
with no token, of the progress every node has recorded for the subscription,
merged (the highest each node's record reached, origin by origin). A retry
repeats the id, and so does another node that takes the subscription over from
the same token. A receiver that has acted on an id can drop it when it arrives
again.

**While a change from before the drop is held back, so is the event.** A node
can hold a change of the dropped collection that it cannot send yet (a change
it received only as a page of another node's state, until a pull brings the
entry that covers it). The `invalidate` waits for that change, and nothing
after the drop is sent meanwhile. A listing says so for as long as it lasts:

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

**Not told yet: a name replaced in one step.** A collection replaced under its
name in one step ([ADR-272](decisions.md)'s replacing `$out`) is to be told with
its own reason when that writer comes. Until it comes, `$out` writes only into a
new or empty collection, and nothing replaces a name that way.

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

---

## Observability

| Series | |
|---|---|
| `kimmy_webhook_deliveries_total{outcome}` | `delivered` / `failed` batches |
| `kimmy_webhook_events_total` | Events pushed. A `conflictResolved` event counts each time it is sent, and one lost write can be sent more than once |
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

## Next

- [Change streams](change-streams.md) — the same events, client-held
- [Decisions](decisions.md) — ADR-045 on ownership and progress
- [Security](security.md) — the `webhook` action among the others
