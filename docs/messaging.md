# Messaging

[← Documentation index](README.md)

Reactive eventing, low-latency cross-member delivery, semantic push
subscriptions, and bounded-retry webhook dispatch — built directly on
KimmyDB's [oplog](oplog.md), with no separate broker and no change to the
leaderless architecture.

This page is the plain-word contract: what KimmyDB messaging promises, where
its ceilings sit, what it deliberately does **not** build, and what a real
three-node cluster measures.

---

## The messaging stack

Every mutation in KimmyDB writes one durable entry to the oplog in the same
redb transaction as the document change. Six pieces compose on top of that
spine:

1. **Filtered change streams (`filter` and `operations`).** Collection-,
   database-, and cluster-scoped WebSocket `watch` streams evaluate ordinary
   KimmyDB filters and operation lists server-side before framing, advancing
   the stream's resume token across skipped entries and emitting periodic
   `checkpoint` frames so quiet filtered consumers stay ahead of retention.
   See [Change Streams](change-streams.md#server-side-filtering-filter-and-operations).
2. **Named durable cursors (`cursor_name`).** Server-held resume bookmarks
   replicated via `__kimmy.__durable_cursors` (`GET`/`PUT`/`DELETE
   /v1/db/{db}/coll/{coll}/cursors/{name}`), with monotonic commit protection,
   quiet-topic refresh (`{"refresh": true}`), rewind invalidation, and
   `kimmy_durable_cursor_lag_seconds` lag reporting.
   See [Durable cursors](change-streams.md#durable-cursors).
3. **`appendOnly` event collections.** Setting `"appendOnly": true` at
   collection creation defaults `mergePolicy` to `document` (avoiding per-field
   merge-state overhead for write-once facts), refuses local `update`,
   `replace`, `find_and_modify`, `$out`, and `$merge` (`400
   append_only_collection`), restricts explicit `delete` to `ddl` holders for
   operational erasure, and permits TTL expiry.
   See [HTTP API](http-api.md).
4. **Push-notify cross-member sync.** On local commit, members send a
   best-effort authenticated `Notify` wake-up hint immediately on the leading
   edge when idle and coalesce follow-up burst commits within a trailing-edge
   `cluster.push_notify_debounce_ms` window (default `25 ms`, at most one hint
   in flight per peer, [ADR-292](decisions.md)) so live peers wake their pull
   loops immediately instead of waiting for the `cluster.sync_interval_secs`
   timer (default `5 s`). Periodic pull anti-entropy remains the sole
   correctness guarantee.
   See [Operations](operations.md#configuration).
5. **Collection-scoped semantic subscriptions (`semanticMatch`).** Push vector
   matching on both WebSocket `watch` and webhooks at collection scope.
   Subscribers supply a `query` string (embedded once at handshake or
   registration) or a raw `vector` plus a mandatory `minScore` threshold and
   optional scalar `filter`. Newly embedded local and replicated chunks are
   scored in O(active subscriptions) per document embedding, emitting at most
   one `semanticMatch` event per document embedding (using the best-scoring
   chunk) without exposing `{coll}.__vectors`. Supports full oplog replay
   (`from_start` and `resume_after`), explicit `vectorConfigChanged`
   invalidation when the collection's vector configuration changes, and a
   per-collection cap (`vector.max_semantic_subscriptions`, default `64`).
   See [Change Streams](change-streams.md#semantic-subscriptions-semantic-and-semanticmatch),
   [Webhooks](webhooks.md#semantic-webhooks), and
   [Vectors](vectors.md#semantic-subscriptions).
6. **Webhook give-up policy and dead-letter collection (`maxAttempts`,
   `deadLetterCollection`).** Webhooks use rendezvous-hash ownership so one
   healthy member delivers each subscription, draining multiple bounded batches
   per tick when behind. Setting `maxAttempts` stops a poison message from
   stalling a subscription forever: after `maxAttempts` consecutive delivery
   failures, the dispatcher either writes each failed event to
   `deadLetterCollection` under a deterministic `_id`
   (`dlq:{subscriptionId}:{eventId}`) before advancing progress, or (when
   `deadLetterCollection` is omitted) logs a `WARN`, increments
   `kimmy_webhook_dropped_total`, and advances.
   See [Webhooks](webhooks.md#give-up-policy-and-dead-letter-collection-maxattempts-and-deadlettercollection).

---

## Plain-word contract

Read this table before choosing KimmyDB as an event transport. Every row is a
direct consequence of a leaderless, single-writer-per-member store.

| Property | Contract |
|---|---|
| **Delivery** | **At-least-once everywhere** (WebSocket `watch`, durable cursors, semantic subscriptions, and webhooks). Deduplicate on `(documentKey, stamp)` or webhook `eventId`, on `(documentKey, vectorStamp)` for `semanticMatch`, or by publishing with a deterministic publisher-minted `_id`. |
| **Ordering** | **Per-document causal / LWW order only** (and per-subscription, per-origin order on webhooks). No global total order and no cross-producer order across members. |
| **Publish throughput** | Bounded by **one member's single redb writer** (~21 single durable inserts/s or ~681 docs/s in bulk-100 on a shared spinning SATA disk; higher on SSD/NVMe — see [Measured 3-node performance](#measured-3-node-performance)). Batching (`POST .../bulk`) and adaptive group commit (`storage.durability = "coalesced"`, the default) under concurrency are the throughput levers. |
| **Ack durability** | **One member's disk** at HTTP `200`/`201` acknowledgement. Replication to peers is asynchronous (accelerated by push-notify, guaranteed by periodic pull). There is no write quorum. |
| **Retention & catch-up** | **24 h default oplog window** (`storage.oplog_retention_secs = 86400`, per member). Documents in an `appendOnly` event collection survive until TTL expiry (or explicit `ddl` delete), outliving the oplog. Consumers that outlive retention catch up with an index-ordered `find` sorted by time-ordered `_id` or indexed `created` timestamp using `nextCursor`, then open a fresh stream. |
| **Failover** | **Uniform `503 resume_not_yet` — never silent skip.** Failing over to another member with a token naming a write that member has not received yet returns `503 resume_not_yet` (even on `appendOnly` collections). Retry with the same token once replication catches up, or catch up via `find` if the dead member is gone for good. |
| **Noisy neighbors** | **Single writer shared per member.** A heavy publish burst on one collection queues behind and ahead of ordinary business writes on other collections on the same member. |

### Delivery and idempotency

Exactly-once delivery across a network does not exist without end-to-end
coordination. KimmyDB delivers every event **at least once** across reconnects,
restarts, and member failovers:

- **Publishers:** mint a deterministic `_id` (such as a ULID or UUIDv7) on
  each event before calling `POST .../docs` or `POST .../bulk`. Retrying an
  ambiguous HTTP timeout on the same member returns `409 duplicate_key`, and
  retrying on another member converges to one surviving document cluster-wide.
- **Change-stream consumers:** deduplicate on `(documentKey, stamp)` (or on the
  publisher-minted `_id` for `appendOnly` event collections).
- **Semantic consumers:** deduplicate on `(documentKey, vectorStamp)`. A
  multi-chunk document emits at most one `semanticMatch` per embedding write,
  carrying its highest-scoring chunk.
- **Webhook receivers:** deduplicate per event on `eventId` (never drop a whole
  batch by `X-Kimmy-Event-Id`), or enable `receiverToken: true` and gate
  application on the delivery's `from`/`to` tokens.

### Ordering

Every member assigns Hybrid Logical Clock stamps to its own writes and appends
replicated writes in its own **arrival order**
([Time & Conflicts](time-and-conflicts.md)). Consequently:

- Two writes to the **same document** converge by stamp order (last-writer-wins
  under `document` merge; per-field/counter merge under `field`).
- Two writes published concurrently to **different members** (or to different
  documents) have **no global total order** — subscribers attached to different
  members can observe them in different orders.
- Each webhook subscription delivers one batch at a time in oplog order per
  origin node.

### Throughput, durability, and noisy neighbors

Every member embeds a single-writer redb store. Three operational facts follow
directly:

1. **Ack means durable on one member.** When `POST .../docs` or `POST .../bulk`
   returns `201`, the write and its oplog entry are durable on the accepting
   member (under both `durable` and `coalesced`). Peers receive it
   asynchronously — typically in tens of milliseconds with
   `cluster.push_notify_enabled = true`, or within `cluster.sync_interval_secs`
   under timer pull. If the accepting member loses its disk before peers pull,
   unreplicated writes are lost.
2. **Batching and adaptive group commit.** Under `storage.durability = "coalesced"`
   (the default, [ADR-291](decisions.md)), a lone writer commits at once with
   no idle wait, while concurrent single-message writers share a commit, and
   with it one durable write to the commit log (waiting for each other
   `storage.commit_coalesce_ms` at most). Under `durable`, every message is a
   commit of its own, one after another. For maximum ingest throughput, batch with `POST .../bulk` (up to
   1,000 documents per commit).
3. **Isolate noisy publishers from latency-sensitive collections.** Because all
   collections on a member share one redb write transaction queue, an
   unthrottled publish burst to an event collection increases write latency on
   every other collection hosted on that member. On a multi-member cluster,
   route high-volume event bursts and latency-sensitive OLTP writes to
   different members, or batch event publishes into fewer commits.

### Retention, quiet topics, and catch-up past the oplog

The oplog keeps history for `storage.oplog_retention_secs` (default `86400`,
24 hours) per member. Attempting to resume with a token older than retained
history returns `410 resume_token_expired` rather than silently skipping events.

Two mechanisms handle quiet topics and long outages cleanly:

- **Staying ahead of retention on quiet topics:**
  - A filtered WebSocket `watch` emits a lightweight `checkpoint` frame every
    100 skipped events (or after 60 s without sending a frame when another
    skipped event arrives) carrying the latest `resumeToken`.
  - A consumer using a named durable cursor can call
    `PUT /v1/db/{db}/coll/{coll}/cursors/{name}` with `{"refresh": true}` (or
    commit the latest `checkpoint` token) to advance the cursor's watermark to
    the current oplog tip without skipping any event, preventing spurious `410`
    expiry after 24 h of zero writes on a quiet topic.
- **Catching up after a `410` (or cold-starting past 24 h):**
  - On an `appendOnly` event collection with a [TTL index](indexes.md#ttl-indexes--expiring-documents),
    events remain queryable in the collection for as long as the TTL allows,
    even after their oplog entries age out.
  - Use a time-ordered `_id` (such as a ULID or UUIDv7) or create a secondary
    index on a monotonic `created` timestamp. To catch up without gaps:
    1. Open a new `watch` stream (recording its arrival stream from now) **before**
       scanning, on the same member, or note the last processed key.
    2. Page forward with `POST /v1/db/{db}/coll/{coll}/find` filtered by
       `{"created": {"$gt": last_seen}}` (or `{"_id": {"$gt": last_id}}`),
       sorted ascending, using [index-ordered scans and sorted cursors](query-language.md#paging)
       (`nextCursor`) so each page costs O(page size) regardless of backlog depth.
    3. Deduplicate the overlap between the `find` scan and the live stream on
       `_id` (or `(documentKey, stamp)`), then commit the stream's `resumeToken`
       to your durable cursor.

### Failover and `503 resume_not_yet`

When a WebSocket client disconnects from Member A and reconnects to Member B
with a `resume_after` token (or `cursor_name`) issued by Member A, Member B
checks whether it has processed every write that Member A already showed the
client (`H` in the resume token; see
[Resuming on another member](change-streams.md#resuming-on-another-member)).

- **If Member B is behind Member A:** Member B refuses the upgrade before
  switching protocols with **`503 resume_not_yet`** (`retry: wait`,
  `Retry-After`, and `behind` naming the missing origin node(s)).
- **This rule is uniform across all collections — including `appendOnly`.**
  KimmyDB never silently skips an unreplicated event on failover.
- **What the client should do:**
  - In a normal transient failover (Member A restarted or is momentarily slow
    to replicate), retry the same token on Member B with backoff; once
    anti-entropy delivers the missing writes, the upgrade succeeds cleanly.
  - If Member A suffered permanent disk loss while holding an unreplicated
    event the client already saw, no peer will ever receive that write. Fall
    back to the catch-up pattern above (fresh `find` scan + new `watch` stream)
    and reset the cursor with `PUT .../cursors/{name}` (`"reset": true`).

---

## Explicit scope boundaries

KimmyDB messaging is intentionally lean. These boundaries are deliberate design
choices, not accidental omissions:

- **Durable cursors are shared bookmarks, never competing-consumer groups.**
  Two clients connecting with `?cursor_name=billing` both receive **every**
  event from that bookmark. KimmyDB does not partition or load-balance stream
  events across multiple WebSocket readers sharing a cursor name.
- **Filtered streams are notification feeds, not materialized views.**
  A filtered `watch` or webhook announces matching writes as they arrive.
  Updating a document so that it no longer matches `filter` does **not** emit a
  synthetic leave/delete event, and `delete` events carry **no pre-image**
  (pre-images are member-local and disagree across members under concurrent
  replication orders). A filter that reads `_id` alone evaluates against
  `documentKey`; any other filter passes `delete` through whenever `delete` is
  listed in `operations`. Omit `delete` from `operations` if you do not want
  deletes.
- **Webhook DLQ covers lightweight async work dispatch, not a full broker.**
  Rendezvous-hash ownership gives single-owner delivery in steady state,
  multi-batch draining per tick, exponential backoff, `maxAttempts` give-up,
  and deterministic-`_id` dead-lettering. It does not implement partitioned
  topics, competing pull-lease queues, or multi-megabyte firehose ingestion.
- **One storage engine, leaderless throughout.** There is no second
  append-only log engine, no leader election for partitions, and no write
  quorum. If your workload needs tens of thousands of unbatched writes per
  second per topic, strict global ordering, or competing-consumer shard
  rebalancing, put a dedicated message broker beside KimmyDB rather than asking
  an embedded leaderless document store to become one.

---

## Measured 3-node performance

Fresh 0.67.0 measurements taken on a three-member release cluster to replace
guesswork with real numbers.

| | |
|---|---|
| Host | x86_64 Linux 6.8, 4 cores / 8 threads (3.4 GHz), 31 GiB RAM, **spinning SATA disk** |
| Topology | 3 release `kimmyd` members on loopback sharing the host and disk (`expected_members = 3`, `sync_interval_secs = 5`) |
| Date | 2026-12-20 |
| Payloads | ~200-byte JSON event documents; 384-dimensional unit vectors (`cosine`, BYO) for semantic runs |

**Read the absolute rates beside the disk.** All three members shared one
spinning SATA platter — every durable commit and every peer's replication apply
competed for the same spindle (`~15–40 ms` per fsync vs `~0.5–3 ms` on local
SSD/NVMe). On SSD or NVMe hardware the absolute rates scale up roughly an order
of magnitude; the **ratios** (batching gain, coalescing gain under concurrency,
push-notify latency reduction, linear semantic CPU scaling, and noisy-neighbor
queueing) are structural and carry across hardware.

### 1. HTTP publish throughput (3 members, active cross-member WebSocket subscriber)

Published to Member 1 while a WebSocket subscriber on Member 2 continuously
drained live events (`push_notify_enabled = true`, `push_notify_debounce_ms = 25`).

| Durability | Merge policy | Mode | Throughput | HTTP p50 | HTTP p95 |
|---|---|---|---:|---:|---:|
| `durable` | `document` (`appendOnly`) | single (1 client) | 21.4 docs/s | 37.9 ms | 118.4 ms |
| `durable` | `document` (`appendOnly`) | single (8 clients) | 21.0 docs/s | 358.4 ms | 653.6 ms |
| `durable` | `document` (`appendOnly`) | bulk-100 (1 client) | **680.7 docs/s** | 136.7 ms | 208.1 ms |
| `durable` | `field` | single (1 client) | 11.7 docs/s | 75.2 ms | 173.6 ms |
| `durable` | `field` | single (8 clients) | 10.3 docs/s | 741.9 ms | 1,030.0 ms |
| `durable` | `field` | bulk-100 (1 client) | **644.1 docs/s** | 147.1 ms | 241.6 ms |
| `coalesced` (5 ms) | `document` (`appendOnly`) | single (1 client) | 20.8 docs/s | 41.6 ms | 107.1 ms |
| `coalesced` (5 ms) | `document` (`appendOnly`) | single (8 clients) | **71.9 docs/s** | 108.7 ms | 172.8 ms |
| `coalesced` (5 ms) | `document` (`appendOnly`) | bulk-100 (1 client) | **879.4 docs/s** | 108.6 ms | 169.2 ms |
| `coalesced` (5 ms) | `field` | single (1 client) | 15.4 docs/s | 66.5 ms | 108.3 ms |
| `coalesced` (5 ms) | `field` | single (8 clients) | **65.9 docs/s** | 114.5 ms | 159.1 ms |
| `coalesced` (5 ms) | `field` | bulk-100 (1 client) | **845.5 docs/s** | 121.9 ms | 175.9 ms |

What the numbers say:

- **Batching (`bulk-100`) is a 32×–55× win** over single-document publishes
  under `durable` because one fsync covers 100 events.
- **`document` (`appendOnly`) is ~1.8× faster than `field`** on single durable
  inserts (21.4 vs 11.7 docs/s) because it avoids per-field merge-state writes —
  the exact reason `appendOnly: true` defaults to `document`. Under `bulk-100`,
  the two converge within 5% (681 vs 644 docs/s).
- **`coalesced` bends the concurrent-writer curve:** at 8 concurrent single-doc
  publishers, throughput rises **3.4×** on `document` (21.0 → 71.9 docs/s) and
  **6.4×** on `field` (10.3 → 65.9 docs/s), while HTTP p50 drops 3.3×–6.5×. A
  lone single-doc publisher gains nothing from `coalesced`.

### 2. Delivery latency: push-notify on vs off

End-to-end latency from HTTP `POST .../docs` start on Member 1 to JSON frame
arrival on a WebSocket `watch` subscriber (`appendOnly: true`, `durable`):

| Sync mode | Path | Samples | p50 | p95 | p99 |
|---|---|---:|---:|---:|---:|
| `push_notify_enabled = true` (`25 ms` debounce) | Same-member | 60 | **19.9 ms** | 56.6 ms | 78.7 ms |
| `push_notify_enabled = true` (`25 ms` debounce) | Cross-member | 60 | **83.1 ms** | **156.8 ms** | **187.1 ms** |
| `push_notify_enabled = false` (`sync_interval_secs = 5`) | Same-member | 16 | 13.1 ms | 21.2 ms | 21.3 ms |
| `push_notify_enabled = false` (`sync_interval_secs = 5`) | Cross-member | 16 | 2,754.6 ms | 4,797.1 ms | 4,801.7 ms |

Push-notify cuts cross-member median delivery latency by **33×** (2.75 s →
83 ms) and p95 by **31×** (4.80 s → 157 ms) without changing the underlying
pull anti-entropy correctness model. Same-member WebSocket dispatch tracks the
local commit time directly (HTTP p50 was 19.8 ms with push-notify on and
13.0 ms with it off; WebSocket fan-out adds less than 0.1 ms after commit).

### 3. Semantic subscription latency and per-event CPU cost

384-dimensional cosine BYO vectors (`dim = 384`, `minScore = 0.8`), 60 events
per row on Member 1 (1 matching subscription + `S − 1` non-matching orthogonal
subscriptions, all evaluating every incoming vector). Server CPU is measured
from `/proc/<pid>/stat` (`utime + stime`) on Member 1 across the full run and
normalized per event.

| Active semantic subs | Server CPU / event | Marginal CPU vs 0 subs | Same-member `PUT /vectors → WS` p50 | Same-member `PUT /vectors → WS` p95 |
|---:|---:|---:|---:|---:|
| 0 (write baseline) | 20.50 ms | — | — | — |
| 1 | 23.33 ms | +2.83 ms | **110.0 ms** | 186.6 ms |
| 10 | 26.67 ms | +6.17 ms | **131.4 ms** | 203.1 ms |
| 64 (default cap) | 58.50 ms | +38.00 ms | **141.2 ms** | 195.1 ms |

At `S = 1`, cross-member `PUT /vectors → semanticMatch` delivery on Member 2
measured **289.1 ms** p50 / **423.9 ms** p95 (with push-notify enabled). From
10 to 64 active subscriptions, marginal CPU scales cleanly at **~0.59 ms per
active subscription per newly embedded 384-d document**, while same-member p50
delivery latency shifts by only 31 ms from 1 subscription to the default 64-cap.

### 4. Noisy-neighbor impact on concurrent business writes

Sequential single-document writes to a business collection (`orders`, `field`
merge policy) on Member 1, measured quiet vs during a concurrent publish burst
to a separate `appendOnly` event collection (`events`) on the same member
(`durable`, active WebSocket subscriber on Member 2):

| Scenario on Member 1 | Business write rate (`orders`) | `orders` p50 | `orders` p95 | `orders` p99 |
|---|---:|---:|---:|---:|
| Quiet (no publish traffic on `events`) | 18.9 docs/s | **42.1 ms** | 108.3 ms | 111.5 ms |
| During 4× single-doc publish burst on `events` (249 docs) | 3.4 docs/s | **284.4 ms** (6.8×) | 441.6 ms (4.1×) | 543.8 ms (4.9×) |
| During continuous `bulk-100` burst on `events` (6,300 docs) | 4.4 docs/s | **222.6 ms** (5.3×) | 313.7 ms (2.9×) | 426.8 ms (3.8×) |

Both burst shapes contend for the same single redb writer, raising business
write p50 by 5×–7×. Notably, continuous `bulk-100` publishing moved **25× more
events** than 4 single-doc publishers while imposing *less* latency penalty on
business writes (p50 223 ms vs 284 ms, p95 314 ms vs 442 ms), because batching
occupies one writer queue slot per 100 events instead of packing the queue with
competing individual commits.

---

## Next

- [Change Streams](change-streams.md) — filtering, durable cursors, semantic `watch`, and cross-member resume semantics
- [Webhooks](webhooks.md) — signed HTTP push, semantic webhooks, `maxAttempts`, and `deadLetterCollection`
- [Vectors](vectors.md) — embedding providers, similarity metrics, and semantic subscriptions
- [Benchmarks](benchmarks.md) — full storage, HTTP, allocator, and 3-node messaging benchmarks
- [Operations](operations.md) — `cluster.push_notify_*`, `vector.max_semantic_subscriptions`, `storage.durability`, and metrics
- [Time & Conflicts](time-and-conflicts.md) — HLC stamps, merge policies, and eventual consistency
