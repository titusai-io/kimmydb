# Time & Conflicts

[← Documentation index](README.md)

How KimmyDB orders writes without a leader, and what that costs you.

Implemented in `kimmy-core/src/hlc.rs` and `kimmy-core/src/record.rs`.

---

## Why not wall-clock time

Last-writer-wins needs a total order over writes. Wall-clock timestamps look
like an order but are not one:

- Clocks on different machines disagree by milliseconds to seconds.
- NTP corrections move a clock **backwards**.
- Two writes in the same millisecond are indistinguishable.
- VM migration and suspend can jump a clock arbitrarily.

Any of these makes "latest wins" mean "whichever machine's clock was fast wins",
and a backwards jump can make a node lose to its *own* earlier write.

---

## Hybrid Logical Clocks

An HLC keeps a timestamp close to wall-clock time while guaranteeing strict
monotonicity and causal consistency.

```rust
struct Hlc {
    wall_ms: u64,   // physical: milliseconds since the Unix epoch
    counter: u16,   // logical: disambiguates within one millisecond
}
```

Three operations, in `kimmy-core/src/hlc.rs`:

```mermaid
graph TB
    T["tick(physical_ms)<br/><i>local write</i>"] --> TD{"physical &gt; last.wall?"}
    TD -->|yes| TA["wall = physical, counter = 0"]
    TD -->|no| TB["counter += 1<br/>(clock stalled or jumped back)"]

    O["observe(physical_ms, remote)<br/><i>issue after seeing a peer</i>"] --> OD["high = max(last, remote)"]
    OD --> OE["result strictly &gt; high"]

    W["witness(remote)<br/><i>apply a replicated write</i>"] --> WD["last = max(last, remote)<br/>no new stamp issued"]
```

- **`tick`** issues a timestamp for a local write. Strictly greater than
  everything previously issued *or observed*, whatever the physical clock does.
- **`observe`** folds in a peer's timestamp and issues one above both. Calling
  it on every inbound message is what makes causality transitive.
- **`witness`** advances past a remote timestamp without issuing one — used when
  applying a replicated write, which keeps its originating stamp.

### Physical time is a parameter

```rust
pub fn tick(&mut self, physical_ms: u64) -> Hlc
```

The clock never reads `SystemTime::now()` itself. Backwards jumps, stalls, and
counter exhaustion are exactly what an HLC exists to survive, and they are
nearly impossible to test against a real clock. As parameters they are ordinary
unit tests:

```rust
let a = clock.tick(5_000);
let b = clock.tick(4_000);   // NTP yanks the clock back a full second
assert!(b > a);              // still monotonic
```

`kimmy-storage::engine::physical_now_ms()` is the only place the wall clock is
read.

### Counter exhaustion

2¹⁶ writes in one millisecond on one node exhausts the counter. It rolls into
the next millisecond rather than wrapping — the clock runs slightly ahead of
physical time and catches up, which is always safe.

### Encoding

10 bytes: `wall_ms` big-endian (8) then `counter` big-endian (2). The byte order
matches `Ord`, so the storage layer range-scans the oplog by raw bytes. This is
property-tested, because the oplog scan silently depends on it.

---

## Stamps

An `Hlc` alone is not enough — two nodes can legitimately produce the same one.

```rust
struct Stamp {
    hlc: Hlc,
    node: NodeId,   // breaks ties deterministically
    epoch: Epoch,   // which life of the node wrote it (since 0.61.0)
}
```

Ordering is `(wall_ms, counter, node_id, epoch)`: a **total order** over every
write in the cluster. The node id makes ties deterministic, so every replica
picks the same winner regardless of the order updates arrive in.

The node and the epoch together are an **origin**, and an origin is what a
version vector is keyed by. An epoch is 18 bytes, the start HLC of the open that
minted it and 8 random bytes. A member mints one at the first open of a store,
and again after `kimmyd restore` or a rewind, because neither keeps the epoch (a
volume rolled back by other means does). The point is the restored member's new
writes: they cannot be taken as covered by a peer's record of the old life's
writes under the same node id, so the writes the restored member lost stay owed
under the old origin, and its ordinary pull from a peer brings them back like
any other origin's. The replay of its own origin, which matches on the node
across every epoch, is what marks it `restored` while it reads them back
([ADR-273](decisions.md#adr-273--an-origin-is-a-node-and-an-epoch-and-a-stamp-carries-both)).
A stamp is 44 bytes as a key and 45 bytes as the token a client sees (a format
byte `0x01`, then the key); the token is opaque, as before.

> This is why node identity must survive restarts, and why it lives inside the
> database file rather than beside it. A node that forgot its id would become a
> stranger to its own prior writes.

### Strictly greater wins

```rust
pub fn wins_over(&self, other: &Stamp) -> bool {
    self > other      // strict
}
```

The strictness is load-bearing. An equal stamp means *the same logical write*,
so re-applying it must be a no-op.

> A bug found by test: `apply_remote` originally decided by comparing the merge
> result's stamp to the incoming stamp, which cannot distinguish "incoming won"
> from "identical stamp, existing kept". Peers resend overlapping ranges
> routinely, so this re-published a duplicate change-stream event on every
> redelivery. Now it asks `wins_over` directly.

---

## Last-writer-wins

One function defines the merge rule, in `kimmy-core/src/record.rs`:

```rust
pub fn merge(self, incoming: DocRecord) -> DocRecord {
    if incoming.stamp.wins_over(&self.stamp) { incoming } else { self }
}
```

Local writes, replication, and repair all route through it, so they cannot
disagree.

```mermaid
graph TB
    subgraph N1["Node A"]
        A1["write 'one'<br/>stamp (100, node-1)"]
    end
    subgraph N2["Node B"]
        B1["write 'two'<br/>stamp (100, node-2)"]
    end

    A1 --> M["merge"]
    B1 --> M
    M --> R["'two' wins<br/><i>same HLC → node id decides</i>"]
    R --> C["Both replicas agree,<br/>whatever the arrival order"]

    style R fill:#2d3748,color:#fff
```

Merge is **commutative** and **idempotent**, which is what makes replicas
converge. Both properties are tested directly, including applying the same two
conflicting writes in opposite orders on two separate engines and asserting
byte-identical results.

### Granularity: whole document

The losing write is **discarded, not merged**.

```javascript
// Starting from { name: "ada", email: "a@x.com" }
// Node A:  { $set: { email: "new@x.com" } }
// Node B:  { $set: { name: "Ada" } }      ← concurrent
// Result:  ONE of these. The other field change is lost.
```

Per-field LWW or a CRDT would preserve both. The tradeoff was made explicitly —
see [Decisions](decisions.md) — and `merge_policy` is the intended extension
point if the semantics need to change later.

### Granularity: field

A `field` collection merges per field. Merging states is commutative, associative and idempotent; the loss records it reports are at least once ([Deviations](deviations.md)).

---

## Tombstones

A delete writes a record with `deleted = true` rather than removing the key.

```mermaid
sequenceDiagram
    participant A as Node A
    participant B as Node B

    Note over A,B: doc exists, stamp T1
    Note over A: delete at T3 → tombstone
    A->>B: replicate tombstone T3
    Note over B: key holds tombstone T3

    Note over B: delayed insert at T2 arrives
    B->>B: T2 &lt; T3 → discarded ✓

    rect rgb(90, 40, 40)
        Note over B: Without the tombstone the key<br/>would be empty, T2 would look<br/>brand new, and the delete would<br/>silently undo itself.
    end
```

**Retention.** Tombstones are kept for `storage.tombstone_retention_secs`
(default the oplog window plus the clock bound: 24 h and 5 min) and collected past that age by the retention pass in
`kimmy-storage/src/gc.rs`, alongside oplog entries older than
`storage.oplog_retention_secs`.

> **Sharp edge — resurrection.** If a partition outlasts the retention window,
> documents deleted during it resurrect when it heals. Set the window longer
> than any partition you would tolerate. This is inherent to tombstone-based
> deletion in an AP store, not a bug awaiting a fix.
>
> The same limit holds for vectors. Deleting a document's vectors leaves
> one empty marker, and a member collects that marker after the retention
> window. A set of vectors that is older than the marker and arrives at a
> member only after that member collected the marker is kept, because the
> member no longer remembers what ended it. Keep the window longer than any
> partition you would tolerate here as well.

Two things bound it operationally ([ADR-085](decisions.md)). The node
**refuses to start** with `tombstone_retention_secs` shorter than
`oplog_retention_secs` plus `max_clock_skew_secs` — the setting under which a partition *shorter*
than the oplog window, or a clock wrong by the bound, resurrects data, because a peer replays the delete's
entry after the tombstone it needs to lose against is gone. And a peer that
comes back trailing this node by **more than tombstone retention** is named:
one `WARN` from the replication loop the round it is noticed, and
`staleSince` / `behindSecs` on its entry in `GET /v1/topology` until it is
back within the window. The merge is *not* refused — that is a policy the
operator owns — but the recommended action for a stale rejoiner is to stop
it, reset its data directory, and let anti-entropy refill it from members
that never left; merging it as-is can bring back what the cluster deleted
while it was away.

The span alone is not the verdict ([ADR-097](decisions.md)). It is measured
between the peer's coverage of an origin and this node's, and an origin that
wrote nothing for longer than retention and then wrote once leaves every peer
trailing it by the whole silence until their next round — which is what a
member does when it re-registers itself after a restart. The verdict therefore
also requires that the gap hold something retention has already removed here
(the per-origin record the collector keeps, `oplog_collected`). A peer that can
still be served every entry it lacks has nothing to resurrect, and is not
named.

---

## Clock resumption

On open, the engine reads the last oplog key and resumes the HLC from it:

```rust
let resumed = Self::last_oplog_hlc(&db)?;
HlcClock::resuming_from(resumed)
```

Without this, a restart would mint stamps *below* ones already on disk, and a
document rewritten after the restart could lose to its own older version.

---

## The consistency model

| Property | Guarantee |
|---|---|
| Single-document write | Atomic and durable on the accepting node |
| Read-modify-write via `update` / `find_and_modify` | Atomic on the accepting node — the operators run inside the write transaction, so concurrent `$inc`s never lose one (ADR-083) |
| Read-your-writes | **Only on the node you wrote to** |
| Cross-node reads | No guarantee — a peer may not have converged yet |
| Conflict resolution | Whole-document LWW; losing write discarded |
| Multi-document atomicity | **None across requests, and per chunk within a `multi: true` request.** A `multi: true` update or delete commits in chunks of `storage.multi_chunk_docs` documents (default 1,000), or fewer where they are large for the memory of the member, each chunk one transaction on the accepting node with the writer released between chunks ([ADR-086](decisions.md)). What a client can rely on: each chunk lands whole or not at all; a failure loses at most the chunk in flight, the earlier chunks stay committed and the response is an error; a concurrent reader can observe the state between two chunks, a partially applied `multi`, exactly as it can between any two requests. Nothing spans two operations. The per-operation rows are in [Compatibility](compatibility.md#what-each-operation-guarantees) |
| Convergence | Eventual, given the partition is shorter than tombstone retention |
| Monotonic reads | Not guaranteed across nodes |

This is the cluster's side. The per-operation table — each route, its
guarantee, and the test that defends it — is
["What each operation guarantees"](compatibility.md#what-each-operation-guarantees)
in Compatibility.

### What a stamp makes possible

Every write reports the stamp it produced, and every single-document write
accepts `if_stamp`: write only if the document is still at that version,
otherwise `409 stale` and nothing written ([ADR-084](decisions.md)). That is
check-then-act on one document without the server coordinating anything —
optimistic concurrency, node-local. It is **not** a cross-node guarantee: two
nodes can each accept a conditional write against the same version during a
partition, and last-writer-wins decides when they meet. What it rules out is
the single-node race — two clients reading the same version and both
"winning".

### In CAP terms

KimmyDB is **AP**: available and partition-tolerant, not linearizable. Every
node accepts writes during a partition, and they merge on heal.

```mermaid
graph LR
    subgraph P["During a partition"]
        A["Node A<br/>accepts writes ✓"]
        B["Node B<br/>accepts writes ✓"]
        A -.->|no communication| B
    end
    P --> H["On heal:<br/>anti-entropy exchanges oplogs,<br/>LWW resolves conflicts,<br/>replicas converge"]
```

That is the right tradeoff for the use case — a document store where
availability matters more than strict ordering — but it means these are *not*
available: unique constraints across nodes, read-modify-write without lost
updates, counters that never lose an increment, or "check then act" logic.

If you need any of those, you need coordination, and coordination is exactly
what a leaderless design forgoes.

### Unique indexes are a per-index choice

Uniqueness is the sharpest example. It is a *global* invariant — legality
depends on what every other node is concurrently doing — and is provably not
maintainable without coordination. So it is an explicit per-index mode:

| `enforcement` | Reach | Availability |
|---|---|---|
| `local` (default) | The accepting node. Cross-node violations are **detected after merge**, not prevented | Full |
| `coordinated` (reserved, not implemented) | Cluster-wide, by reserving the value at its owning node | That value's writes fail while its owner is unreachable |

**`_id` needs none of this.** Two nodes inserting the same `_id` collide on the
same key and converge to one document, so primary-key uniqueness holds by
construction. The residue is that the losing insert's content is discarded
where a client might have expected a `409` — a lost-update, not a duplicate.

Full reasoning in [ADR-020](decisions.md). What still stands is queryable:
`GET …/violations` reports the collisions whose documents all still exist,
per index or as groups with their documents ([ADR-087](decisions.md)).

---

## Status

Everything above is **implemented and tested**, including `apply_remote`,
convergence across independent engines, and the transport that carries
oplog entries between nodes — SWIM membership and anti-entropy in
`kimmy-cluster`, see [Architecture](architecture.md). What is still open is
recorded in the [Roadmap](roadmap.md).

---

## Next

- [Oplog](oplog.md) — the log these stamps order
- [Storage](storage.md) — how records and tombstones are stored
- [Decisions](decisions.md) — why LWW rather than CRDTs
