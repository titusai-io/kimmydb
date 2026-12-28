# Roadmap

[← Documentation index](README.md)

Milestone status, and the planned design for what remains. This document exists
so that development can be picked up later without re-deriving decisions.

---

## Status

```mermaid
graph LR
    M0["<b>M0</b> ✅<br/>skeleton · config<br/>container · CI"]
    M1["<b>M1</b> ✅<br/>storage · query<br/>streams · auth · API"]
    IDX["<b>indexes</b> ✅<br/>the last<br/>M1 item"]
    M2["<b>M2</b> ✅<br/>vectors and<br/>auto-embeddings"]
    M3["<b>M3</b> ✅<br/>built-in<br/>MCP server"]
    M4["<b>M4</b> ✅<br/>clustering and<br/>replication"]
    M5["<b>M5</b> ✅<br/>hardening"]
    M6["<b>M6</b> ✅<br/>webhooks"]
    M7["<b>M7</b> ✅<br/>query engine<br/>completion"]
    M8["<b>M8</b> ✅<br/>prove, persist,<br/>polish"]
    M9["<b>M9</b> ✅<br/>finish the<br/>query engine"]
    M10["<b>M10</b> ✅<br/>client protocol<br/>and clients"]
    M11["<b>M11</b> 🚧<br/>index-ordered<br/>scans"]

    M0 --> M1 --> IDX --> M2 --> M3 --> M4 --> M5 --> M6 --> M7 --> M8 --> M9 --> M10 --> M11

    style M0 fill:#2f5d3a,color:#fff
    style M1 fill:#2f5d3a,color:#fff
    style IDX fill:#2f5d3a,color:#fff
    style M2 fill:#2f5d3a,color:#fff
    style M3 fill:#2f5d3a,color:#fff
    style M4 fill:#2f5d3a,color:#fff
    style M5 fill:#2f5d3a,color:#fff
    style M6 fill:#2f5d3a,color:#fff
    style M7 fill:#2f5d3a,color:#fff
    style M8 fill:#2f5d3a,color:#fff
    style M9 fill:#2f5d3a,color:#fff
    style M10 fill:#2f5d3a,color:#fff
    style M11 fill:#6b5b2f,color:#fff
```

| Milestone | Scope | Status |
|---|---|---|
| **M0** | Workspace, core types, HLC, config, Docker, CI | ✅ Complete |
| **M1** | Storage, CRUD, query, indexes, oplog, change streams, auth, HTTP API | ✅ Complete |
| **M2** | Auto-embeddings, HNSW, vector and hybrid search | ✅ Complete |
| **M3** | Built-in MCP server | ✅ Complete |
| **M4** | Discovery, replication transport, anti-entropy, snapshot resync, peer health, SWIM membership | ✅ Complete |
| **M5** | Rate limiting, TLS both fronts, benchmarks, aggregation, backup and point-in-time restore, audit log, metrics, CLI | ✅ Complete |
| **M6** | Webhooks — registration and push delivery of change events | ✅ Complete |
| **M7** | Query engine completion — the planner's carried gaps, and the M6 review findings | ✅ Complete |
| **M8** | Prove, persist, polish — the cluster harness, vector durability, observability, and the API ergonomics backlog | ✅ Complete |
| **M9** | Finish the query engine — computed expressions, TTL, `findAndModify`, partial indexes, cursors | ✅ Complete |
| **M10** | The client protocol, formalized — a specified and versioned HTTP/WebSocket contract, and first-party Rust, Python and Go clients ([ADR-055](decisions.md)) | ✅ Complete |
| **M11** | Index-ordered scans — sorted queries that stop early, and cursors that can sort by something other than `_id` | ✅ Complete |

Ordering note: vectors and MCP come **before** clustering, deliberately. The
AI-facing features are the differentiator and are useful on a single node;
clustering is the largest and riskiest piece.

---

## M1 complete

Secondary indexes landed last: compound and descending keys, multikey arrays,
unique constraints, a blocking backfill, a rule-based planner, and `explain`.
See [Indexes](indexes.md). (The two planner gaps originally carried forward from
M1 — `$in` equality-probe unions and range scans on descending fields — were
both completed in M7.)

---

## M2 — Vectors and auto-embeddings ✅

**Built.** Full detail in [Vectors](vectors.md); this section records what the
plan said and where the build departed from it.

Enabling embedding on a collection creates a shadow collection
`{coll}.__vectors`, maintained by a worker that is an ordinary change-stream
subscriber:

```mermaid
graph LR
    W["Document write"] --> O[("Oplog")]
    O --> S["Embedding worker<br/><i>an ordinary change-stream subscriber</i>"]
    S --> X["extract configured fields"]
    X --> C["chunk"]
    C --> E["embed"]
    E --> V[("{coll}.__vectors")]
    V --> H["HNSW index"]

    style S fill:#2d3748,color:#fff
```

The worker being a plain change-stream subscriber was the payoff from the oplog
design, and it held: "keep vectors in sync" reduced to "consume the log", which
already worked, including resume-after-restart and backfill of a collection that
predates the configuration.

**Off the write path,** as planned. The API returns as soon as the oplog entry
is durable. Each vector record carries its source document's HLC, so staleness
is a comparison rather than a state machine, and re-embedding is idempotent.

| Piece | Planned | Built |
|---|---|---|
| Providers | `fastembed` local ONNX as the zero-config default | ✅ trait + OpenAI / Ollama / custom HTTP. **`byo` is the default; local is feature-gated** — its native ONNX Runtime dependency is hundreds of megabytes and a separate runtime, a different order of cost from the rest of the build ([Deviations](deviations.md)) |
| Index | HNSW via `hnswlib-rs` | ✅ HNSW via **`hnsw_rs`** — `hnswlib-rs` requires nightly Rust (`#![feature(f16)]` in a dependency) |
| Index selection | — | ✅ `IndexCache` chooses approximate above **500** vectors (originally 2000, lowered once measured — [Benchmarks](benchmarks.md)), exact below, with a 30 s rebuild interval |
| Persistence | Snapshot the graph, replay newer entries on startup | ✅ **Built in M8**, with count-validated adoption instead of entry replay. Correctness still does not depend on it: a corrupt snapshot is discarded, a behind one serves once and rebuilds |
| Deletes | Tombstone in the graph, rebuild past a ratio threshold | ✅ Handled differently: the graph supplies candidates only, and a candidate whose record is gone is skipped. No tombstoning needed |
| Search | `vector_search` + `hybrid_search` with RRF | ✅ Both, with filter composition against the query language |
| Replication | Vectors ride the oplog as data | 📋 M4 — the records are stored like any document, so this needs no vector-specific work |
| `$vectorSearch` stage | A pipeline stage | ✅ The first stage of an aggregation pipeline, with the endpoint's own fields ([ADR-216](decisions.md)) |

**Resolved open questions.** Filtered k-NN post-filters, widening the graph
search 8× to compensate — a pre-filter would need the graph to know about
document state it deliberately does not track. The slim-image question dissolved
once local embeddings became opt-in: the default image carries no model at all.

**The one thing that surprised.** `anndists::DistDot` asserts `1 - dot >= 0`,
which only holds for unit vectors — a real embedding would have aborted the
process. Dot-product collections take the exact path. Found by testing the
metric rather than trusting it.

---

## M3 — Built-in MCP server ✅

**Built.** Full detail in [MCP](mcp.md); this section records what the plan said
and where the build departed from it.

`rmcp` with `transport-streamable-http-server`, mounted at `/mcp` on the same
axum router, sharing storage handles directly — no separate process, no loopback
hop. That held exactly as planned.

**Every tool call runs as the authenticated principal**, through the same
`Principal::can()` the REST routes use. Write tools exist but simply fail
authorization for a read-only token: capability is controlled by the role, not
by build flags or a second permission system.

| Piece | Planned | Built |
|---|---|---|
| Transport | `rmcp` streamable HTTP at `/mcp` | ✅ **Stateless** — no MCP session, so an expired token stops working immediately rather than riding a session opened while it was valid |
| Read tools | `list_databases`, `list_collections`, `describe_collection`, `find`, `count`, `aggregate` | ✅ all six — `aggregate` landed with the pipeline in M5 |
| Search tools | `vector_search`, `hybrid_search` | ✅ Both, with filter composition |
| Write tools | `insert`, `update`, `delete`, `create_collection`, `create_index` | ✅ All five |
| Resources | Collections with inferred schema and samples | ✅ `kimmy://{db}/{coll}`, grant-filtered, **excluding `__kimmy` and shadow collections** ([ADR-027](decisions.md)) |
| Enforcement | One `Principal::can()`, shared with REST | ✅ Stronger than planned — both edges share `kimmy_api::exec`, so the check is *inside* each operation rather than repeated beside it ([ADR-024](decisions.md)) |

**The dependency arrow was inverted.** The crate graph had `kimmy-api` depending
on `kimmy-mcp`, from a placeholder written at M0. It is now the other way. The
milestone's stated constraint — "there must not be a second, weaker enforcement
point" — is not achieved by co-location alone, only made possible by it; sharing
the executor is what makes the check unskippable. The REST handlers collapsed
into thin adapters in the same change, which is the evidence the extraction was
real rather than shaped around MCP.

**Two things were found by driving a real server, not by tests.**
`describe_collection` reported a `presence` of 2.0 — above 1.0, and meaningless
— because array elements were counted per element rather than per document. And
the first `resources/list` offered `kimmy://__kimmy/__users`, the password-hash
collection, as attachable context. Neither had a test, because neither had
occurred to anyone.

**One deliberate deviation from the SDK's default.** `rmcp` enables a `Host`
allow-list as DNS-rebinding protection; it is off by default here, because the
attack needs an unauthenticated server and `/mcp` verifies a bearer token before
the transport runs. Keeping the default would have refused every client
connecting by a real hostname. [ADR-026](decisions.md).

---

## M4 — Clustering and replication ✅

The largest remaining piece. Membership via [`foca`](https://github.com/caio/foca)
(SWIM + suspicion) over UDP, with TCP for oversized payloads.

```mermaid
sequenceDiagram
    participant A as Node A
    participant B as Node B

    Note over A,B: periodic DNS re-resolution finds peers
    A->>B: SWIM probe + version vector {node → max_hlc}
    Note over B: compares against its own vector
    B->>A: TCP: request oplog range
    A-->>B: entries
    loop each entry
        B->>B: apply_remote() — LWW via merge()
    end
    Note over A,B: converged
```

Already implemented and tested: `apply_remote`, conflict resolution, convergence
of concurrent writes applied in opposite orders on two engines, and discovery
string parsing. **Missing: the transport.**

### Solved: replicated writes reaching change streams ✅

An applied remote entry keeps its *originating* stamp, so it lands in the oplog
**behind** the local tail, and a subscriber past that point would never see it.
Resolved with option 1 — a second index over local arrival order, which streams
follow while replication keeps origin order. See [Oplog](oplog.md).

### Solved: collection identity across nodes ✅

Not in the original plan, and found while starting the transport. Collection
ids came from a **node-local counter**, and every oplog entry names its
collection by id — so two nodes that created the same collection in a different
order disagreed about which collection an entry referred to, and a replicated
write would land in the wrong one. Silently, and only for peers whose creation
order differed.

Ids are now derived from `(database, name)`, so every node computes the same
answer with no coordination. [ADR-031](decisions.md).

### Built: version vectors and anti-entropy ✅

`oplog_versions` tracks `{node → max_hlc}`, maintained on every oplog append and
rebuilt on open if it disagrees with the log. `VersionVector::behind` answers
"where must a peer start sending", `entries_for_peer` produces the range, and
`apply_batch` merges it. Unique-violation entries are excluded, as they must be.

All of it is **transport-free** and tested between engines in one process:
two-node convergence, three-node transitive convergence through a middle peer,
conflicting writes agreeing on a winner, deletes replicating, and a stable
second round that transfers nothing.

### Built: DDL replication ✅

Five entry kinds — `CreateCollection`, `DropCollection`, `CreateIndex`,
`DropIndex`, `ConfigureVectors` — each with its own payload and its own
idempotency rule. Operations rather than a metadata snapshot, so two nodes
adding *different* indexes during a partition both keep theirs.
[ADR-033](decisions.md).

### Built: the replication transport ✅

TCP, length-prefixed BSON, mutually authenticated with `cluster_secret`. Every
node periodically asks every discovered peer what it holds and pulls what it
lacks. Verified between two real daemons: a collection, a unique index and a
document replicated with no configuration beyond a seed address; writes
converged in both directions; a partition healed; and a cross-node unique
violation left both documents in place while both nodes reported it.
[ADR-035](decisions.md).

### Built: snapshot resync ✅

A peer below the sender's retention horizon is told so and sent current state
instead of history. Without it, a node added to a cluster older than
`oplog_retention_secs` received nothing it could apply and retried forever —
which, at the default retention, is any node added to a running cluster.
[ADR-036](decisions.md).

### Built: SWIM membership, over local peer health ✅

Two layers. Local bookkeeping — exponential backoff for peers that fail, and a
fixed fanout per round — keeps this node's costs bounded. SWIM via `foca` over
UDP gives the *cluster* a shared opinion about who is alive, with suspicion and
indirect probing, and learns members that were never configured.
[ADR-037](decisions.md).

Verified on three daemons: the third was told only about the first and learned
the second by gossip; killing one had both survivors agree it was down within
milliseconds of each other.

### Resolved in M8: SRV discovery ✅
`dns-srv:` now resolves, via `hickory-resolver` stripped to `system-config` +
`tokio` so no second native crypto stack comes with it ([ADR-050](decisions.md)).
All four discovery forms work.


### Resolved: dropped collections leave a tombstone ✅

They were protected only by the `DropCollection` oplog entry, so past
`oplog_retention_secs` a rejoining partitioned peer resurrected the collection
and every document in it. Now `collections_dropped` records the drop's stamp
and is collected under `tombstone_retention_secs`, matching how document
deletes already worked. [ADR-034](decisions.md).

**Still inherent:** a peer partitioned for longer than
`tombstone_retention_secs` can still resurrect, for collections and documents
alike. That is the documented trade of tombstone-based deletion in an
eventually-consistent store, not a bug — but it is why the setting must exceed
your worst tolerable partition.

### Uniqueness violation detection — committed for M4

Unique indexes carry an `enforcement` mode. The `local` default enforces on the
accepting node only; two nodes can each accept a conflicting write during a
partition, and last-writer-wins would otherwise discard one **silently**.

M4 must therefore detect violations at merge time and surface them:

- a `uniqueViolation` change-stream event naming the index and the colliding ids — ✅ **built**
- the losing document recorded rather than lost, so it can be reconciled — ✅ **moot, see below**
- a metric, so the condition is visible without watching a stream — ✅ **built** (`kimmy_unique_violations`)

**Correction found while building it: there is no losing document.** The two
colliding documents have different `_id`s, so last-writer-wins never runs on
them — both are applied and both survive. Only the constraint is broken. So
nothing needs recording to avoid being lost; what needed deciding was what to
do when maintaining the index at merge finds the key already held. The answer
is to add the entry anyway and report: skipping it would keep the index
formally unique at the cost of an index-backed query being unable to find a
document that exists, trading a reported problem for a silent wrong answer.

**Still to do in M4:** `OpKind::UniqueViolation` entries are a node's own
observation, not replicated facts — every node detects the same collision when
it merges. Anti-entropy must **exclude them** when shipping oplog ranges to
peers, or the same violation is reported once per node.

This does not *prevent* the violation — that is provably impossible without
coordination (see [ADR-020](decisions.md)) — but it converts silent corruption
into an actionable event, which is most of the value.

`coordinated` enforcement (value-ownership routing, real cluster-wide guarantee,
CP for those writes) stays reserved and is refused at index-creation time until
it exists.

Also open: whether `drop_collection` should replicate as a tombstone (a
partitioned peer could otherwise resurrect a dropped collection), and how to
handle a node whose tombstones were collected while it was partitioned.

---

## M5 — Hardening ✅

| | |
|---|---|
| Backup / restore | ✅ Done — online snapshot over `GET /v1/admin/backup`, offline `kimmyd restore`. [ADR-041](decisions.md). Point-in-time restore rewinds a restored backup with `--until`, refusing what the oplog cannot reconstruct — [ADR-044](decisions.md) |
| TLS | ✅ Done, both fronts. Clients: — `axum-server` over `rustls` on the `ring` provider already in the build, enabled by naming a cert and key. [ADR-039](decisions.md). Node↔node: TLS bound to `cluster_secret` by channel binding rather than to certificates, so there is no PKI to run — [ADR-040](decisions.md) |
| Rate limiting | ✅ Done — failed-login token buckets per IP and per username on `/v1/auth/login` checked *before* Argon2 verify ([ADR-038](decisions.md)), plus opt-in per-principal rate limiting across all authenticated REST, `/mcp`, and WebSocket routes ([ADR-099](decisions.md)) |
| Oplog & tombstone GC | ✅ Done — background pass, `storage.gc_interval_secs`. [ADR-028](decisions.md) |
| Aggregation pipeline | ✅ Done — those six plus `$skip`, `$count` and `$lookup`, with a hard memory limit on what the stages hold. Also lands the MCP `aggregate` tool. [Aggregation](aggregation.md) |
| `kimmy` CLI | ✅ Done — one-shot subcommands over the HTTP API, JSON on stdout. An interactive shell was considered and deferred: it is the same command surface plus a terminal UI. Since moved to its own repository with the client libraries, frozen and not currently distributed ([ADR-193](decisions.md)). [CLI](cli.md) |
| Benchmarks | 🚧 Vector index, write path and query planner measured. With warm `PackedVectors` (ADR-294) and SIMD HNSW distances (ADR-298), the exact-vs-HNSW threshold is dimension-aware (`min_vectors_for(dim)`: `2,000–10,000`, e.g. `10,000` at 384D, `8,000` at 768D, `4,000` at 1536D); and every write costs one durable commit, which makes secondary indexes free on the write path. [Benchmarks](benchmarks.md) |
| Audit log | ✅ Done — emitted from the single authorization point, four modes, `kimmy::audit` target. [ADR-042](decisions.md) |
| Richer metrics | ✅ Mostly — request rates, response classes, storage size, denial and rate-limit counters. **Latency histograms and oplog lag are not built**, and are documented as such rather than guessed. [ADR-043](decisions.md) |

---

## M6 — Webhooks: registration and push ✅

A developer registers a URL and the cluster **pushes** change events to it.
Change streams already carry these events, but the client must open and hold a
WebSocket; this is for consumers that cannot — serverless functions, queues,
other services.

### The dispatcher is another oplog consumer

```mermaid
graph LR
    W["Document write"] --> O[("Oplog")]
    O --> C1["Change streams<br/><i>client holds a socket</i>"]
    O --> C2["Embedding worker"]
    O --> C3["Anti-entropy"]
    O --> C4["<b>Webhook dispatcher</b><br/><i>the node dials out</i>"]
    C4 --> H1["POST https://…"]

    style C4 fill:#2d3748,color:#fff
```

| Need | Already exists |
|---|---|
| Durable resume point | `Engine::consumer_position`, as the embedding worker uses |
| Crash redelivers rather than skips | Position recorded **after** the work |
| A globally unique event id | `Stamp { hlc, node }` on every entry |
| A registry that replicates, backs up, restores | A collection in `__kimmy`, like `__users` |
| Who is alive right now | SWIM — `Members::snapshot()` ([ADR-037](decisions.md)) |
| "What has not been delivered yet?" | `VersionVector::behind` — the same question anti-entropy asks |

### The problem, and the way out

Two obvious designs both fail, in opposite directions:

- **The originating node delivers.** Exactly one delivery — until that node dies
  before dispatching, and then *nobody* delivers, because its peers hold the
  data but consider it not theirs. A client silently never gets an event.
- **Every node delivers.** Nothing is lost, and a five-node cluster fires five
  identical requests for every write.

Both treat *which node delivers* as fixed in advance. The way out is to stop
fixing it and make **delivery progress replicated state**:

> Each node records, per subscription, a `VersionVector` of what it has
> delivered — "for origin node X, delivered through HLC H". A node writes only
> **its own** record, so there are no write conflicts and nothing to merge by
> last-writer-wins. Any node reads the union to know what the cluster as a whole
> has already sent.

Once progress converges like any other data, *any* node can deliver and every
node knows what is already gone. The question shrinks to "who goes first", which
has a cheap answer that survives a death.

### Who goes first: a derived owner

`owner(subscription) = rendezvous_hash(subscription_id, live_members)`.

A pure function of the SWIM member set. **This is not leader election** — there
is no vote, no term, no consensus, and no cluster-wide coordinator. Each node
computes the same answer independently, different subscriptions land on
different nodes, and a disagreement produces a duplicate rather than a split
brain.

When the owner dies, SWIM removes it, every node recomputes, and the new owner
**resumes from the union of progress** rather than from the beginning. Failover
costs roughly what SWIM detection costs — measured in milliseconds during M4.

**So: does a client miss an event when a node dies?** No. The only way an event
is never delivered is if the write never replicated off the node that accepted
it — in which case the data itself is gone from the database too, and webhooks
are not the thing that failed.

### The guarantee, stated plainly

**At-least-once, ordered per subscription.** Exactly-once is not achievable over
a network by any design, and pretending otherwise would set an expectation the
system cannot keep.

What makes duplicates harmless is that every delivery carries a stable,
globally unique id — the originating `Stamp` — in the body and in a header, so
deduplicating is a set-membership test. Duplicates should be rare (a membership
disagreement, or a redelivery after a crash) rather than routine.

Ordering holds per subscription per origin node. There is no total order across
nodes, which is what the leaderless design says everywhere else.

### Decisions taken

| Decision | Chosen | Why |
|---|---|---|
| Who delivers | Derived owner via rendezvous hash over SWIM members, with replicated progress | Leaderless, loses nothing on node death, one delivery in the normal case |
| Egress | Private ranges blocked by default; `webhooks.allowed_hosts` to permit | Closes the SSRF hole while letting public endpoints work with no configuration |
| Registering requires | A new **`webhook`** action | Handing out an egress path should be explicit, not bundled into reading |

The cost, stated: one small progress write per delivered batch, which
replicates. That is the price of not losing events, and it is why progress is a
high-water mark per batch rather than a record per event.

### Tasks

| # | Task | Notes |
|---|---|---|
| 1 | ✅ **`webhook` RBAC action** | Add to `Action`, decide implication: `admin` implies it; `read`/`write`/`watch` do **not**. Independent, like `watch` ([ADR-014](decisions.md)) |
| 2 | ✅ **Subscription registry** | `__kimmy.__webhooks`: url, collection, operation filter, secret, state, created-by. A collection, so it replicates, backs up and restores unchanged |
| 3 | ✅ **Progress records** | `__kimmy.__webhook_progress`, `_id = {subscription}:{node}`, holding a `VersionVector`. Written only by its own node, so conflict-free by construction |
| 4 | ✅ **Registration API** | `POST/GET/DELETE /v1/db/{db}/coll/{coll}/webhooks`, gated on `webhook`. Deliberately **no MCP tool** at first: registering an egress path is not a reading act |
| 5 | ✅ **Ownership** | Rendezvous hash over `Members::snapshot()`. Must degrade correctly with clustering off — a single node owns everything — and when membership is momentarily empty |
| 6 | ✅ **Dispatcher worker** | One per node. Computes owned subscriptions, reads union progress, uses `VersionVector::behind` to find undelivered entries, batches by size and max delay so a bulk load is not one request per document |
| 7 | ✅ **Delivery** | HTTP POST, change-stream event shape, timeout, `X-Kimmy-Event-Id` and `X-Kimmy-Signature` headers |
| 8 | ✅ **Signing** | HMAC-SHA256 over the body with a per-subscription secret, plus a timestamp against replay. `hmac`/`sha2` are already in the build for the cluster handshake |
| 9 | ✅ **Egress policy** | Resolved address checked, not the name; every address, not the first; redirects refused; loopback, link-local, RFC1918, carrier NAT and reserved ranges blocked unless allowlisted. Enforced at registration **and** before each delivery |
| 10 | ✅ **Failure handling** — per-subscription backoff, and invalidation when progress falls past retention | Exponential backoff; invalidate the subscription when its progress falls past `oplog_retention_secs`, exactly as a lagging change-stream consumer gets `410` |
| 11 | ✅ **Observability** | `kimmy_webhook_deliveries_total{outcome}`, `kimmy_webhook_events_total`, `kimmy_webhook_subscriptions{state}` and `kimmy_webhook_backlog_seconds` — the last is the one an operator alerts on. Plus audit records on register, remove and invalidate |
| 12 | ✅ **Tests** | Against a local receiver over a real socket: delivery, signature verification and tampering, retry after failure, per-subscription backoff, invalidation past retention, no history replay, ownership standing down, egress refused at delivery, batching under load, removal stopping delivery, the concurrency bound, and the payload cap |
| 13 | ✅ **Docs and ADRs** — [Webhooks](webhooks.md), ADR-045 | One ADR for derived ownership plus replicated progress — including why it is not leader election — and one for the egress policy |
| 14 | ✅ **Delivery limits** | `webhooks.max_concurrent_deliveries` and `webhooks.max_payload_bytes`. Bounded concurrency rather than a serial pass, and an oversized document delivered without `fullDocument` rather than dropped |

### Open questions, settled

| Question | Answer |
|---|---|
| **Payload cap** — what happens to a single event that exceeds it | Delivered with `fullDocument` omitted and `fullDocumentOmitted` set. The receiver still learns the change happened; dropping it would leave a gap it could never detect |
| **Per-node delivery cap** | `max_concurrent_deliveries`, default 8 — **but the question was wrong as asked.** See below |
| **Does the registry replicate?** | Yes, being a collection — which is what lets any node take ownership. Confirmed as wanted |
| **Rendezvous input** | Still `SocketAddr`. Hashing node ids would be stabler across a re-address; it needs a member → node-id mapping and has not been worth it. Carried in [Deviations](deviations.md) |

#### Correction: the delivery cap answered a risk that did not exist

This section asked for a cap "so a webhook on a hot collection cannot saturate a
node's outbound connections". **It could not.** The dispatcher delivered inside
a `for` loop with one `.await` per subscription, so the node held at most one
HTTP request in flight at a time regardless of how many subscriptions existed.
There was nothing to cap.

The serial loop caused the opposite problem instead, and a worse one: one
endpoint that stopped answering held the whole pass for the ten-second delivery
timeout and delayed every subscription behind it — a webhook nobody controlled
deciding when the rest fired.

Bounded concurrency fixes that and makes the original request meaningful at the
same time, so the task landed as written even though its stated motivation was
not real. The full account, including why the premise survived three branches
unchallenged, is in [Deviations](deviations.md).

---

## M7 — Query engine completion ✅

The planner carried three known gaps since M1, one of them the register's
only 🔴. Each was *correct but slow* — deliberately, because the wrong
version of each is *fast but silently wrong*. M7 made them fast **and**
correct, and the register now holds zero 🔴.

Chosen over operational maturity and API ergonomics on 2026-08-10; those two
themes remain the leading candidates for M8. Completed 2026-08-11.

### Why these gaps exist, so the fix is not re-derived

All three trace to one fact: **an index key range over a multikey (array)
field cannot use both bounds.** `{a: [2, 0]}` matches `{$gte: 1, $lte: 1}`
because *different elements* satisfy each bound — intersecting the bounds into
one range excluded the document. That was a real bug, found by property
testing; the fix was to use one bound and keep the range a superset.

But the superset penalty is only *necessary* for fields that hold arrays.
MongoDB's answer, and ours: track multikey-ness per index, and give the
scalar-only majority both bounds back.

### Tasks

| # | Task | Notes |
|---|---|---|
| 1 | ✅ **Warm-up: the M6 review findings** | Webhook payloads shipped `"database": ""` and `"collection": ""` — now filled from the subscription and asserted on the wire. `Backoff` entries pruned against the registry each pass |
| 2 | ✅ **Egress: check and dial must share one resolution** | `EgressPolicy::check` resolved the host, then `reqwest` re-resolved to dial — a rebinding attacker with a zero TTL passed the check and flipped the record before the connection. Closed by `CheckedResolver`: the delivery client's `dns_resolver` runs `permits_addrs` inside resolution, so the addresses checked are exactly the addresses dialled. Also caught: the client's `unwrap_or_default()` fallback would have silently shed the redirect refusal; the dispatcher now refuses to start without its client |
| 3 | ✅ **Multikey tracking per index** | `IndexMeta::multikey`, set in the same transaction as the entries — by write, backfill, replication apply, and rewind. One-way. Also covers path fan-out (`a.b` over an array of documents), which is multikey with no array value |
| 4 | ✅ **Both bounds on non-multikey indexes** | The 🔴 closes. A both-bounds plan re-validates the flag **in the same snapshot as the scan** and falls back to a collection scan if it flipped — the plan's metadata was already stale when the scan began. Found and fixed alongside: maintenance trusted the caller's index list, so a write through a stale handle skipped a just-created index entirely — no entries, no unique check. Definitions are now re-read inside the write's transaction |
| 5 | ✅ **Ranges on descending fields** | The swap: a descending component's inverted bytes reverse order, so the value-space lower bound caps the key-space top. Encoded-key planner tests, engine equivalence + selectivity tests (including ascending-prefix + descending-range compounds), and the original equivalence property test began exercising the path the moment the planner stopped refusing it |
| 6 | ✅ **`$in` uses the index** | `IndexPlan` generalized to a list of ranges: one per distinct `$in` value (deduplicated on the encoded key), each carrying the equality prefix. Candidates unioned and deduplicated by document key. Equality probes are sound on multikey indexes, so no flag interaction. `explain` reports `indexUnion` with a probe count |
| 7 | ✅ **Mutation testing** | `cargo-mutants` (now installed; the hand-rolled harness era is over): full runs on `plan.rs` (29 mutants) and `keyenc.rs` (21), plus a diff-scoped run over everything M7 changed (81). **Ten escapes, nine killed with new tests, one proven equivalent** — see [Testing](testing.md) for the account |
| 8 | ✅ **Docs** | [Indexes](indexes.md) rewritten where behaviour changed; the 🔴 and both 🟡 planner entries in [Deviations](deviations.md) moved to 🟢; Handoff replaced |

### Deliberately out of scope

`$vectorSearch` as a pipeline stage was left unbuilt here — it is an API-surface
decision, not a planner gap — and has since been built ([ADR-216](decisions.md)).
Rate limiting beyond login still waits on the benchmark work, as agreed in M5.

---

## M8 — Prove, persist, polish ✅

Everything both declined M7 themes held, plus the two questions that shaped
the milestone: *is the gossip protocol actually maintaining cluster state,
provably?* and *is the vector story finished?* Chosen as one milestone rather
than two on 2026-08-11 — roughly twice M7's size, deliberately.

Three workstreams, ordered so that verification lands first and everything
cluster-adjacent afterwards can be proven with it.

### Why the cluster harness leads

SWIM works — verified by hand on three daemons in M4, down to survivors
agreeing a killed node was dead within 17 ms. But **nothing automated has
ever started two nodes.** The suite's convergence tests are deliberately
transport-free, and the two worst cluster bugs to date were both found only
by hand-driving real processes: the compose file that left every node
advertising loopback so gossip silently never formed, and the collection-id
encoding that broke replication for ~48% of collection names. A risk asserted
nowhere was hiding in both. The harness makes that class of discovery
repeatable instead of heroic.

**Shape:** an integration crate (`kimmy-harness` or `tests/cluster.rs` in
`kimmyd`) that spawns real `kimmyd` processes on scratch ports and asserts:
membership converges; an unseeded member is learned through gossip; a killed
node is declared down by every survivor; a `SIGSTOP`ped node — alive but
unresponsive, which is what a partition looks like to SWIM — is suspected and
then declared down, and recovers on `SIGCONT` without a restart; replication
converges through gossip-discovered (not seeded) peers; and a webhook owned
by a killed node is delivered by its successor. Slow tests, marked
`#[ignore]` for the default run, executed in CI and by the gate.

### Tasks

| # | Workstream | Task | Notes |
|---|---|---|---|
| 1 | Prove | ✅ **Cluster verification harness** | `kimmyd/tests/cluster.rs`: real processes, gossip formation read from the new `kimmy_cluster_members` gauge, stall (`SIGSTOP`) suspicion and recovery, kill detection, replication through gossip-discovered peers with a high-hashing collection name, and webhook ownership across the cluster. **Its first run found that no webhook had ever been delivered in any clustered deployment** — SWIM's live set holds peers only, so an owner could never be the node computing it; every node stood down. Fixed in `ownership::owns` (candidates = peers ∪ self). The account is in [Deviations](deviations.md) |
| 2 | Prove | ✅ **Latency histograms + oplog lag** | ADR-046: `kimmy_request_duration_seconds` with buckets **measured** on a release build (the first draft of the numbers was written from expectation and the measurement corrected it), and `kimmy_replication_lag_seconds` pushed from the replication loop — zero when caught up, holding its last value through an outage; first measured as the span of unapplied peer history by entry timestamps, which ADR-122 replaced with how far behind in time the node is. Found while measuring: `find {_id}` is a collection scan (the planner never consults the primary key) — recorded 🟡 in [Deviations](deviations.md) |
| 3 | Prove | ✅ **Benchmark baseline + concurrent writers** | Throughput is **flat from one writer to eight** (~300 small docs/sec): concurrent clients share the single writer cleanly, losing nothing to contention — so parallelizing a bulk load buys nothing, and a bulk API's win is per-commit overhead. `scripts/bench-baseline.py record/check` turns "did this branch regress anything" into one command; still recorded-not-gated, per [Benchmarks](benchmarks.md) |
| 4 | Persist | ✅ **HNSW snapshot persistence** | Every successful build persists beside the database file, staged-and-renamed; the first access after a restart loads it instead of building. Validity is the vector *count* the snapshot covered (the generation counter is in-memory and cannot vouch across restarts): equal adopts as fresh, unequal serves once and rebuilds next access. Found on the way: **`hnsw_rs` panics on a corrupt graph file** — the load runs under `catch_unwind`; and, found in 0.52.0, it also exits or aborts the process on some corrupt files, so both files are checked before the load and a torn file costs a rebuild, never the process ([ADR-241](decisions.md)). [Deviations](deviations.md) |
| 5 | Persist | ✅ **Vector reindex** | `POST /vector` is the trigger: the worker treats every `ConfigureVectors` entry as a backfill, scanning the **collection** (the durable source — the oplog may be collected). Config fingerprint per scan + HLC per document give layered idempotency. **Found: the old "re-enable backfills from the oplog" claim was always false** — enabling embedding on existing documents embedded nothing on any long-lived worker — and the provider cache never evicted on reconfigure. Both fixed; account in [Deviations](deviations.md) |
| 6 | Persist | ✅ **Provider dialect audit** | **Voyage** is OpenAI-compatible — the existing `openai` dialect with a Voyage endpoint, pinned by a test. **Cohere** (`texts`/`input_type`, nested v2 response) and **Gemini** (`content.parts`, `values`, `x-goog-api-key` header — the reason `HttpProvider` grew an `Auth` enum) each got a dialect. Verified against documented shapes with fixtures, not live endpoints — the bar every dialect has met since M2. [ADR-047](decisions.md) |
| 7 | Polish | ✅ **Bulk insert** | `POST /v1/db/{db}/coll/{coll}/bulk` — a dedicated route (a sibling of `/find` and `/update`, not `/docs/bulk`, which would shadow the document whose `_id` is `"bulk"`), a bare JSON array, one transaction, capped at 1000. **176× per document at batch 1000** — 291 docs/sec becoming ~51,300 — because the durable commit was very nearly the whole cost, exactly as task 3's flat curve predicted. All-or-nothing, promised in the docs: the batch is checked against itself as well as against stored state, and a rejected document names its position. [ADR-048](decisions.md) |
| 8 | Polish | ✅ **Certificate reload** | **Both triggers**, because neither covers both deployments: SIGHUP for systemd and bare metal, and a 60-second mtime poll for where a certificate is rotated by cert-manager rather than by a person. Almost no new machinery — `axum-server` already held the certificate behind a per-handshake handle and already exposed a reload; what was missing was something to call it. **The startup rule and the reload rule now differ on purpose**: a bad certificate is fatal at startup (nothing to fall back to) and refused at reload (something to fall back to), which is also what absorbs the window between writing a new certificate and writing its key. `kimmy_tls_reloads_total{outcome}` makes a failed rotation visible, since its consequence otherwise arrives weeks later. [ADR-049](decisions.md) |
| 9 | Polish | ✅ **SRV discovery** | `hickory-resolver` with `default-features = false` and exactly `system-config` + `tokio`. **The feature list is the decision**: every transport beyond plain DNS and DNSSEC each ship a `-ring` and an `-aws-lc-rs` flavour, and the aws-lc-rs ones would add CMake for primitives `ring` already provides. `check-native-deps.sh` still reports `cc` alone. Resolution is two steps because SRV is two facts — read the records, then resolve each target and pair its addresses with the port from the record that named it. Verified on two live nodes on **7911 and 7922**, neither the default. Found on the way: an empty answer arrives as an *error*, which would have warned every tick forever while nothing was wrong. [ADR-050](decisions.md) |
| 10 | Polish | ✅ **Webhook ownership by node id** | The node id travels inside the SWIM identity foca already gossips, so it costs no second channel and no mapping. **The old justification was wrong, and measuring showed it**: re-addressing one node of three moved **50.8%** of subscriptions against 25% for that node genuinely dying — twice as disruptive, being a departure and an arrival at once. Driven live: a node moved ports with the same data directory and every subscription kept its owner. **And the prediction here was wrong too** — a mixed-version cluster does *not* produce duplicates; postcard is not self-describing, so a new node rejects an old identity and membership does not form at all. Stop-the-cluster upgrade, like ADR-040. [ADR-051](decisions.md) |
| 11 | Polish | ✅ **Token revocation** | A per-user token version, as predicted: the token carries the value it was issued under and a mismatch is a 401. Deleting or disabling needs no bump — the absent record *is* the refusal. **The grants half is the one that mattered**: grants ride inside the token, so a permission that was taken away kept working for the rest of the hour. Verification stays a pure function; the check lives in the `Auth` extractor over a cache an oplog consumer keeps honest. Found while building: the consumer alone fails quietly, so admin routes evict synchronously too. [ADR-052](decisions.md) |
| 12 | Close | **Mutation pass + docs** | `cargo-mutants` diff-scoped over everything M8 changed — the M7 lesson says the escapes will be in the new callers, not the old layers. Deviations, handoff, and this section updated |

### Decisions reserved for the maintainer

Bulk insert's API shape (task 7 — ✅ [ADR-048](decisions.md)), certificate
reload's trigger (task 8 — ✅ [ADR-049](decisions.md)), and token revocation's
semantics (task 11 — ✅ [ADR-052](decisions.md)). Each was public surface or
security behaviour; the plan deliberately did not pre-decide them, and all
three were settled — and their ADRs written — before any code was.

### Explicitly still out of M8

Coordinated unique enforcement (reserved since M4), per-username rate
limiting defaults, and everything in the not-planned table below.

### What M8 actually taught

Twelve tasks, and the recurring finding was not a bug in the code but **a
claim in the plan that nobody had checked**. Four of them:

- Task 1 asked whether gossip was maintaining cluster state "provably". It was
  not: **no webhook had ever been delivered in any clustered deployment**,
  because SWIM's live set holds peers only and an owner computed over it could
  never be the node computing it. Single-node worked, so all of M6 passed.
- Task 5 found the M2 claim that backfills could be re-enabled from the oplog
  had **always been false** — a long-lived worker's position is past the old
  entries, so enabling embedding on existing documents embedded nothing.
- Task 7 found the deviations register **had never held** the bulk-insert debt
  that the handoff's own table pointed at.
- Task 10 found ADR-045's justification for hashing addresses was wrong by a
  factor of two (re-addressing moves 50.8% of subscriptions, a node dying 25%),
  *and* that the M8 plan's prediction about mixed-version clusters was wrong in
  the other direction — postcard is not self-describing, so membership does not
  form at all rather than merely double-delivering.

The pattern is one thing: **an assertion with no mechanism behind it decays
silently.** M8's most durable output is not a feature but the harness, the
benchmark baseline, the native-dependency check and the metric buckets — each
of which turns a sentence somebody wrote into something that fails when it
stops being true.

---

## M9 — Finish the query engine ✅

**The theme: KimmyDB can store, replicate and search documents better than it
can *ask questions about* them.** M8 proved the distributed half works by
driving it. Comparing the surface against MongoDB afterwards put the gap in one
place — aggregation is roughly 30% of Mongo's, against ~85% for filters and
~75% for update operators, and the missing 70% is mostly one thing: there are
no computed expressions at all. A pipeline can filter, group and join, but it
cannot *derive*.

Four of the five tasks are query-engine work with no distributed-systems risk.
Task 2 is the exception and is called out below.

### Tasks

| # | Task | Notes |
|---|---|---|
| 1 | ✅ **Computed expressions**, plus `$addFields`/`$set` and `$replaceRoot` (#57) | The highest-leverage gap by a distance. Arithmetic (`$add`, `$subtract`, `$multiply`, `$divide`, `$mod`), strings (`$concat`, `$toUpper`, `$toLower`, `$substr`, `$split`, `$strLenCP`), conditionals (`$cond`, `$ifNull`, `$switch`), comparison and boolean **as expressions** rather than as filter operators, and enough date handling to format and extract parts. Plugs into `$project` (computed fields), `$group` (`_id` expressions *and* accumulator arguments — today those are "a field path or a literal", which is the limit this removes), and the two new stages. **The operator list is a public-surface decision — reserved.** Deliberately excludes `$where`, which stays not-planned |
| 2 | ✅ **TTL / expiring documents** (#58) | The retention machinery already exists — tombstones, a GC pass on an interval, a horizon — so this is mostly a policy layered on it. **The interesting part is replication, not expiry**: if every node expires independently, one document produces N deletes. Convergent under last-writer-wins, but noisy, and it interacts with the oplog. The likely shape is that whichever node notices first issues an ordinary delete that replicates like any other. **Trigger shape is a decision — reserved** (a TTL index on a date field, Mongo-style; a collection-level `expireAfterSeconds`; or a per-document expiry field) |
| 3 | ✅ **`findAndModify`** (#59) | Atomic read-modify-write returning the document, before or after. The primitive behind job queues, counters and claim-a-row patterns; without it users read-then-write and silently lose atomicity. Nearly free given redb's single writer — **except for one real change**: `exec::update` today collects its targets in a *read* pass and then replaces them one at a time, so a filter-based `findAndModify` needs the match to happen inside the write transaction. That is the part to design, not the API. **Shape reserved** (its own route vs. a `returnDocument` option on update) |
| 4 | ✅ **Partial indexes** (#61), sparse expressible as `{field: {$exists: true}}` | Cheap given the index machinery, and the motivating case is concrete: *unique only when the field is present*, which is a very common real constraint and impossible today. The subtle half is the **planner** — an index carrying a partial filter can only answer a query provably contained by that filter, and getting that wrong silently loses documents, which is the failure mode this codebase has met before with multikey. Mongo treats partial as superseding sparse; whether to build both is **reserved** |
| 5 | ✅ **Cursors / efficient pagination** (#63) | `skip` is O(n) even with an index and `MAX_LIMIT` is 10,000, so there is currently no good way to page a large collection. Range-based continuation over the index or `_id` order fixes it. Interacts with sort: a cursor over an unsorted scan is meaningless, and *result order without an explicit sort is unspecified* (see [Deviations](deviations.md)), so this may need to state an order it did not have to before. **Token shape reserved** (opaque continuation token vs. an explicit "after this key") |

### Decisions reserved for the maintainer — all five settled

Each was settled before its branch started, and each is recorded as a 🟢 entry
in [Deviations](deviations.md) rather than an ADR: they were feature decisions
with reasoning, not architectural choices with alternatives.

| Task | Settled as |
|---|---|
| 1 | The ~25-operator planned list, and integer-preserving `i64` arithmetic |
| 2 | A TTL index; one owner per collection; an ordinary `OpKind::Delete` |
| 3 | One `/find_and_modify` route; match inside the write transaction; sort supported |
| 4 | Partial only, with a bounded filter language so containment is decidable |
| 5 | An opaque token; `_id` order only |

**Two things M9 deliberately did not build**, both recorded with reasons:
arbitrary sort keys for cursors, and array/variable-binding/type-conversion
expression operators. The first needs index-ordered scans, which is the largest
known outstanding performance item.

### Deferred questions — one settled, one still open

Two larger questions were raised and **explicitly postponed on 2026-08-11**.
The first has since been decided; the second stands.

- **The client story — settled on 2026-08-12 by [ADR-055](decisions.md).** The
  protocol is the HTTP/JSON and WebSocket API already served, promoted to a
  specified and versioned contract with first-party clients. The MongoDB wire
  protocol, gRPC and GraphQL are all rejected. **M10 below carries it out.**
- **Sharding**, still open. Every node holds a full copy, so capacity is bounded by one
  machine and writes by one redb writer (~300/s single, ~51,300/s batched).
  **Replicated-not-partitioned is the current position and the maintainer is
  content with it**, with the same reasoning: decide from experience. Worth
  stating as deliberate positioning rather than an unexamined gap, because
  anyone arriving from MongoDB will assume sharding exists.

### Not in M9, and why

Geospatial, full-text and `$where` stay in the not-planned table below.
Multi-document transactions stay out for the reason they always have: they
need coordination, which is what a leaderless design gives up. `$vectorSearch`
as a pipeline stage became *easier* once expressions existed, and was built
later ([ADR-216](decisions.md)).

---

## M10 — The client protocol, formalized ✅

**The theme: KimmyDB has a protocol and has never written it down.** HTTP
framing, Extended JSON v2 encoding, bearer-token authentication, a typed error
envelope and WebSocket streaming are a complete answer to every question a wire
protocol has to answer — and `kimmy-cli` is 464 lines of working client against
it. What is missing is that **nothing specifies, versions or tests it**, so
every client would be hand-written and nothing fails when a route drifts. That
is the same defect shape as ADR-016's native-dependency claim, which lived in
prose that nothing checked and was false for two milestones.

[ADR-055](decisions.md) settled the direction and rejected the MongoDB wire
protocol, gRPC and GraphQL. This milestone was the work, and it is done:
twelve tasks, six ADRs (056–060 plus the corrections), three clients, and a
conformance suite that holds them to one set of scenarios.

**What it changed about the project, rather than about the code.** Every task
found something the code claimed and did not do — and by the end, the finding
mechanism had itself become the deliverable. The specification is checked
against a running server; the error codes are closed by an enum; the
capability list is answered per build; the clients are compared against one
oracle; the examples are executed. Nine defects were found by driving a real
node, and one — a replicated schema change that was never published — by the
cluster harness alone.

**The lesson that generalizes**, and the one worth carrying into whatever comes
next: *a documented outcome that no test produces is where the next false
sentence is hiding.* The specification claimed collection creation was
idempotent for four tasks. Nothing caught it because nothing ever created a
collection twice.

**M10 follows M9, and not only by preference.** Task 6 needs M9's cursors, and
a client is a poor thing to ship against an engine that cannot `findAndModify`
or derive a computed field. Tasks 1–5 and 7 have no M9 dependency and could
start earlier if that ever matters.

**Only task 5 carries distributed-systems risk**, and it carries two known
traps at once: `Members` holds *peers only* — an owner computed over it can
never be `me`, the bug that silently undelivered every clustered webhook — and
the set must contain only authenticated peers (ADR-053). Anything new reading
it inherits both.

### Tasks

| # | Task | Notes |
|---|---|---|
| 1 | ✅ **Protocol specification, and a test that fails on drift** | `docs/openapi.yaml` — OpenAPI 3.1 over every route, the Extended JSON v2 conventions, the auth flow and the error envelope. **The test is the point, not the document**, so it checks inventory *and* drives every documented operation against a running server, validating each response against its declared schema; a documented operation nothing exercises fails the suite. Hand-written rather than generated ([ADR-056](decisions.md)) — 38 of 39 handlers return `Json<Value>`, so generation would automate only the half a text scan already checks. It found the `PUT /docs/{id}` type inconsistency on its first run |
| 2 | ✅ **The error taxonomy becomes public surface** | `ErrorCode` is an enum, so the code set is closed by the compiler and a new one cannot be added without declaring its retry class in the same commit. **Retryability is three-valued** — `no` / `wait` / `elsewhere` — because leaderless replication makes "ask a different node" a real answer, and it rides in the envelope so a client handles codes released after it was written ([ADR-057](decisions.md)). Enumerating found `no_vectors` in no document and 422 specified nowhere |
| 3 | ✅ **Versioning and compatibility policy** | `docs/compatibility.md`: the path carries the major, `/v1` does not break, additive changes ship in it, anything breaking mints `/v2` served alongside for a stated window. `GET /v1/version` reports the protocol, build, node and a **capability list** — which is what a client branches on, because a round-robin client meets nodes of different ages during a rolling upgrade. Four of the claims are enforced by the contract test; the two that cannot be are marked as prose ([ADR-058](decisions.md)) |
| 4 | ✅ **Token refresh** | `POST /v1/auth/refresh`: sliding re-issue of the access token, no second credential and nothing stored. The security half is structural — the route takes `Auth`, so a revoked session is refused before the handler runs and refresh cannot launder one by construction. No grace for an expired token, so `exp` means one thing everywhere; `expiresIn` is reported at login and refresh so a client never decodes a token ([ADR-059](decisions.md)) |
| 5 | ✅ **Client-visible topology and node discovery** | `GET /v1/topology`. **Addresses from a replicated registry, liveness from SWIM** — reading addresses out of membership was not available, because `Member` carries the *gossip* address and is postcard-encoded, so adding one is a stop-the-cluster upgrade ([ADR-060](decisions.md)). Both known traps handled deliberately: the answering node is added explicitly because `Members` holds peers only, and the authenticated-peers invariant now also stops an unauthenticated node being advertised to clients. Verified on three real nodes in the cluster harness |
| 6 | ✅ **Cursors at the protocol level** | The engine shape was M9's; this settled what crosses the wire and what a client may assume — opacity, node portability, never-repeat-never-miss, and a token being a *position* rather than a query. **Node portability is now tested on three real nodes** rather than argued from the encoding. Found two silent behaviours the specification never carried: an unlimited `find` returns 100 documents rather than all, and an over-cap `limit` is clamped rather than refused |
| 7 | ✅ **An HTTP-level benchmark harness** | `cargo bench -p kimmyd --bench http` spawns the **shipped binary** and drives it with concurrent clients over a real socket, plaintext and TLS, reads and writes. TLS turns out to be close to free and the protocol costs ~0.1 ms per request; reads scale with clients and writes do not. It also found a gap nothing else could see — a write costs about twice as much through the daemon as at the engine — recorded as a question rather than an answer |
| 8 | ✅ **The Rust client — `kimmy-client`** | Auth with refresh, cursor iteration, change streams with reconnect and resume, typed errors carrying the retry class, and multi-node failover. **It depends on no `kimmy-*` crate**, so it sees what the Python and Go clients will see. `kimmy-cli` is a consumer of it — nothing there builds a URL or reads a status code — and the conversion found three real defects, including a public API that forced every consumer to depend on `reqwest`, and a login that could not fail over Since moved to its own repository, frozen and not currently distributed ([ADR-193](decisions.md)). |
| 9 | ✅ **The Python client** | `clients/python`, package `kimmydb`, synchronous on `httpx` + `websockets` — both have async APIs behind nearly the same surface, so async stays a decision rather than a rewrite. Shares no code with the Rust client and passes the same scenario list. Found that a lazy change stream misses everything written before the first read, and that **a dropped collection leaves a stream open and silent**, which is a server behaviour neither client can paper over Since moved to its own repository, frozen and not currently distributed ([ADR-193](decisions.md)). |
| 10 | ✅ **The Go client** | `clients/go`, package `kimmydb`, one dependency — `net/http` pools connections, so only WebSocket framing is missing from the standard library. `coder/websocket` because it handshakes through an ordinary `*http.Client`, so a stream inherits one TLS configuration rather than a second that can drift. Paging and streaming are range-over-function iterators, which makes the error the second loop variable rather than something to remember. Passes the same scenario list as the other two Since moved to its own repository, frozen and not currently distributed ([ADR-193](decisions.md)). |
| 11 | ✅ **A conformance suite every client must pass** | `clients/conformance`: one declared scenario list with the observations a correct client must produce, a driver per client, and a runner that starts a fresh node per scenario and compares. Checks coverage *and* behaviour — three per-language suites can each have a `failover` test and disagree about what failover means. Verified by breaking a client on purpose. Found on its first full run that the specification had claimed collection creation was idempotent since task 1, while the server has always returned 409 Its drivers have since moved with the clients, and this repository's CI no longer runs it; the scenarios stay as the protocol's contract ([ADR-193](decisions.md)). |
| 12 | **One example application per language, and docs closeout** | Something real end to end — documents, a change stream, a vector search — not a snippet that inserts one record. The deferred decision named *running KimmyDB on something real* as the trigger for judging this direction; these are that. Plus the mutation pass over the milestone diff, as M7 and M8 both closed |

### Decisions reserved for the maintainer

Task 1's specification approach, task 2's retryable classification, task 3's
version policy, task 4's refresh shape, task 5's topology source, and the
HTTP and async stack chosen for each client in 8–10. Each is public surface;
settle them before the relevant branch starts, as M8 did with all three of its
reserved decisions and as M9 is set up to do with five.

### Deliberately not in M10

- **A MongoDB wire shim of any kind**, including the narrow read-mostly one
  ADR-055 leaves open. That decision waits on experience from the clients this
  milestone builds — deciding it now would be deciding it from a comparison
  table again.
- **More languages.** Java, C# and TypeScript are all defensible next; none is
  worth committing to before the conformance suite has proved it can hold three
  clients honest.
- **mTLS**, which stays in the not-planned table. It is client *authentication*,
  not client *protocol*, and nothing here changes the argument.

---

## M11 — Index-ordered scans

**The theme: the query engine knows how to find rows and not how to hand them
back in order.** `scan_range_in` and `scan_range_in_write` in
`kimmy-storage/src/index.rs` both end `out.sort(); out.dedup();`, so index
candidates arrive in `_id` order rather than index order. Everything downstream
pays for it: every sorted `find` materialises its whole match set before
sorting, `kimmy-api/src/exec.rs` only sets `stop_after` when the sort is empty,
and a cursor refuses any sort but `{"_id": 1}`. It is the largest single
performance item known to be outstanding, and M9 named it without building it.

**The sort is not gratuitous** and cannot simply be deleted: `dedup` removes
only *adjacent* duplicates, and duplicates are real — a multikey index stores
one document under several keys, and a `$in` union produces several ranges.
Preserving index order needs a seen-set that keeps first occurrence, not a
cheaper sort.

**Chosen on 2026-08-14**, with the write-gap measurement first so the
performance work starts from an explained baseline rather than an unexplained
one.

### Tasks

| # | Task | Notes |
|---|---|---|
| 1 | ✅ **Explain the daemon-versus-engine write gap** | Measured, not argued. The daemon spends **two durable commits** on an insert where the engine spends one: the embedding worker records its oplog position after every entry, including ones it skips, and redb's single writer puts that commit in front of the next write. `kimmy_commits` on `/metrics` is the instrument, and it found the larger problem behind the gap — the worker commits once per *document*, so 4,000 documents ingested in 0.39 s leave the node committing for 12.3 s. Numbers and method in [Benchmarks](benchmarks.md). ✅ **Fixed** once the cluster form of it was measured on a three-member cluster running 0.20.0 — every member, the writer included, committed at ~18/s for about 75 s after a 1,000-document bulk had converged in 3–5 s, one checkpoint per replicated entry. The worker now holds its position and writes it by deadline, at most once a second ([ADR-125](decisions.md)) |
| 2 | ✅ **`IndexPlan` carries the order it yields** | `plan::choose_for_sort` attaches `IndexSortOrder` (`reverse`, `tie_descending`) when a non-multikey index's leading equality prefix and remaining fields match the query's sort and `_id` tie-break (forward or uniformly reversed), including unfiltered sorts and equality-sort-range prefixes |
| 3 | ✅ **Index-ordered scans in storage** | `CandidateOrder::IndexOrder` streams forward, reverse, and opposite-tie-direction runs directly off `INDEX_ENTRIES` in O(1) memory, refusing in the read snapshot (`Ok(None)`) whenever the index is multikey or holds any unkeyed document so the executor falls back safely |
| 4 | ✅ **Sorted `find` and leading `$sort` in `aggregate` stop early** | `exec::find` streams index-ordered sorts directly with `stop_after = Some(skip + limit)` without materializing matches in `TopK`, and `scan_pipeline` elides a leading `$sort` satisfied by an index so downstream streaming stages (such as `$skip` + `$limit`) stop the scan early; both report `"sortByIndex": true` in `explain` |
| 5 | ✅ **Sorted cursors** | Additive `[0xFF, 0x02]` cursor framing (`kimmy-core/src/cursor.rs`) carrying `(sort_fingerprint, optional bound_at, index_key, doc_key)` alongside existing raw `_id` and `[0xFF, 0x01]` bound `_id` tokens. `CandidateOrder::IndexOrder` resumes strictly past `(index_key, doc_key)` across all four `(reverse, tie_descending)` directions in O(1) memory, refusing multikey and unkeyed indexes in the read snapshot; `exec::find` emits and resumes sorted cursors on eligible index-ordered sorts (`skip: 0`), refusing sort/index/format mismatches, multikey/unkeyed indexes, and swap replacements cleanly |

### Decisions reserved for the maintainer

- ✅ **The write gap's fix** (from task 1). Coalescing a consumer's position writes
  removes one fsync per write and costs a crash replaying a few idempotent
  entries. It changes the oplog-consumer contract, which is where this project
  has had three separate bugs, so it was a decision rather than a follow-up
  commit. **Not** "record only when there was work to do" — a position that
  advances only on work is killed by retention. Note that `Sync::apply_batch`
  already coalesces witnessing across a batch for this exact reason, so the
  shape has precedent here rather than being invented for the occasion.
  **Decided in [ADR-125](decisions.md)**: the position is pending work with
  a deadline, like a partial batch — held, and written with a batch or after
  at most one second, never per entry.
- ✅ **The sorted cursor token's shape** (task 5). Settled as additive
  `[0xFF, 0x02]` framing carrying `(sort_fingerprint, optional bound_at,
  index_key, doc_key)` while preserving raw `keyenc` and `[0xFF, 0x01]`
  `_id` cursors unchanged ([ADR-058](decisions.md)).

Next ADR number: **ADR-062**.

---

## Planned, not scheduled

Designed or wanted, with no milestone or version set. Nothing at present.

---

## Explicitly not planned

| | Why |
|---|---|
| Multi-document transactions | Requires coordination — the thing a leaderless design forgoes |
| Idempotency keys | Shipped in 0.52.0 and removed in 0.53.0 ([ADR-249](decisions.md#adr-249--idempotency-keys-are-removed)): a key can promise that a retry is applied once only on the members that hold its record, and in a cluster where any member takes any write no member is the one every retry reaches. |
| `$where` / JavaScript execution | An obvious injection surface |
| MongoDB wire protocol | Considered and rejected twice — ADR-011, and again in [ADR-055](decisions.md) with the alternative examined rather than assumed. The deciding reason is topology: drivers presented with a replica set funnel every write to one `isWritablePrimary`, which a leaderless cluster cannot express |
| gRPC | Rejected in ADR-011 and again in [ADR-055](decisions.md). Protobuf is schema-first against a schemaless store, code generation comes from OpenAPI anyway, the efficiency case is answered by the commit being the cost, and `protoc` plus `tonic`'s TLS provider land on the native-dependency discipline |
| GraphQL | Rejected in [ADR-055](decisions.md). Its value is the typed selection set, which arbitrary documents reduce to a `JSON` scalar; generating a schema from sampled inference would make valid documents unqueryable. Belongs in a service in front of the database, as Hasura and PostGraphile are |
| Geospatial indexes | Out of scope |
| Field-level encryption | Use an encrypted volume |
| Full-text indexes | Superseded by vector and hybrid search |

---

## Next

- [Decisions](decisions.md) — the choices already settled
- [Testing](testing.md) — the invariants any change must preserve
