# Benchmarks

[← Documentation index](README.md)

What has been measured, what it changed, and how to reproduce it.

This file exists because three constants in the code were chosen by reasoning
and labelled as guesses. A guess that is never checked becomes a fact by
repetition — these are the checks.

---

## How to run

```bash
cargo bench -p kimmy-vector                  # vector search and index build
cargo bench -p kimmy-storage                 # write path and query path
cargo bench -p kimmy-vector -- hnsw_build    # one group
cargo bench -p kimmyd --bench http           # what a client gets, over a socket
```

The last one is not a Criterion benchmark. It **spawns the shipped `kimmyd`
binary** and drives it with concurrent HTTP clients for a fixed duration per
cell, because throughput under contention is not a shape Criterion measures.
`KIMMY_BENCH_MS` and `KIMMY_BENCH_CONCURRENCY` change the duration and the
client counts, and `KIMMY_BENCH_PARTS` picks the parts to run: `requests` (the
matrix of requests), `collections` (a load on a node with 200 collections),
`large` (a dataset larger than the page cache) and `cluster` (three nodes). All
four run by default and take several minutes.

**The live-count control** (ADR-174's addendum) is a `cfg`, not a feature, so
`--all-features` never builds it. Give it a target directory of its own, since
a build with it keeps no live counts:

```bash
RUSTFLAGS="--cfg kimmy_bench_no_live_counts" CARGO_TARGET_DIR=target/bench-control \
    cargo bench -p kimmy-storage --bench write_path
```

**Recorded, not gated.** Numbers land here by hand rather than failing CI.
Criterion on a shared runner is noisy enough that a threshold gate produces
false failures, and a check people learn to ignore is worse than no check —
the same reasoning that keeps rate limiting off routes nobody has measured.

Results below are from one machine and are useful as *ratios*, not absolutes.
The conclusions drawn are all order-of-magnitude, which is what survives moving
to different hardware.

| | |
|---|---|
| Machine | Linux 7.0.11, `cargo bench` release profile |
| Date | 2026-08-08 |
| Fixture | 384 dimensions — the width of `all-MiniLM-L6-v2` |
| Metric | Cosine |
| Query | `k = 10`, one chunk per document |

Dimension matters: the cost of one comparison scales with width, so a toy width
would flatter the graph. 384 is the smallest width anyone realistically uses.

---

## Vector search: exact scan vs HNSW

| Vectors | Exact scan | HNSW | Saved per query | One build | Queries to repay the build |
|---:|---:|---:|---:|---:|---:|
| 250 | 7.6 ms | **1.41 ms** | 6.2 ms | 50 ms | 8 |
| 500 | 15.5 ms | **1.54 ms** | 14.0 ms | 161 ms | 12 |
| 1,000 | 31.3 ms | **1.86 ms** | 29.4 ms | 498 ms | 17 |
| 2,000 | 63.0 ms | **2.41 ms** | 60.5 ms | 1,678 ms | 28 |
| 4,000 | 126.2 ms | **3.10 ms** | 123.2 ms | 5,393 ms | 44 |

### There is no crossover

The threshold was set to 2,000 on the reasoning that "below this, scanning beats
building *and* walking a graph". The graph is faster at **every size measured**,
including the smallest. The premise was wrong, not just the number.

### Why — and this is the more useful finding

An exact scan costs **~31 µs per vector**, flat across the whole range. That is
far too slow for 384 floating-point multiply-adds, which is nanoseconds. The
cost is the storage read and the record decode: `vector_search` walks every
stored record through `for_each_vector`.

That single number explains both columns:

- the exact path is linear in collection size, because it loads every record;
- the graph path is nearly flat, because it loads only the ~40 candidates it
  over-fetches — 40 × 31 µs ≈ 1.3 ms, which is exactly the floor observed at
  250 vectors.

So the two paths are not "arithmetic vs graph traversal". They are **"load
everything" vs "load forty things"**, and the graph wins as soon as the
collection is bigger than the over-fetch.

**The optimisation this points at** is not the threshold at all: it is that
scoring does not need the whole record. Storing vectors so they can be scanned
without decoding text and metadata would move the exact path by an order of
magnitude and change where every line above sits. Not done — recorded because
the measurement is what makes it visible.

> **Done in 0.70.0.** Raw-BSON vector scanning, single-transaction batched HNSW
> candidate hydration, and single-pass SIMD similarity scoring moved exact scans
> down from ~31–38 µs/vector to **~3.1 µs/vector** (**10.1×–12.5×** faster) and
> accelerated all 15 vector search and HNSW build cells. See
> [0.70.0 performance baseline](#0700-performance-baseline) below.

### What a resident graph costs, and what parallel insertion would buy

Measured on 2026-08-30 for [ADR-103](decisions.md), with a scratch harness
around `hnsw_rs` 0.3.4 alone — pseudo-random vectors, the graph parameters
`index.rs` uses, a counting global allocator — on a ten-core host in the
release profile. Three rounds each; the ranges are the spread.

| Vectors × dim | Sequential build | `parallel_insert`, 4 threads | `parallel_insert`, all cores | Bytes per node |
|---:|---:|---:|---:|---:|
| 4,000 × 384 | 4.3–7.0 s | 1.4–2.2 s | 1.1–2.1 s | 6,491–6,591 |
| 20,000 × 384 | 40–53 s | 12.5–15 s | 9–14 s | 6,477–6,518 |
| 20,000 × 64 | 11.6–13.5 s | 7.6–10.9 s | 5.8–9.8 s | 5,280–5,346 |

Two things fall out. **The per-node cost barely depends on width**: take the
vector out (1,536 bytes at 384 dimensions, 256 at 64) and about 5,000 bytes
remain either way — `hnsw_rs`'s neighbour lists and per-layer tables. That is
the `dim × 4 + 5,000` the index cache budgets by, and it means a
384-dimensional chunk costs 6.5 KB resident, twice what the vector alone
suggests. **Parallel insertion is a 3–4× win that saturates at four
threads**: contention inside the graph means ten cores buy little over four.
Recall@10 against a brute-force scan and the 128-probe reachability score were
indistinguishable between the three variants at every size. It is not adopted
— the reasoning is beside the insertion loop in `index.rs` — and the numbers
are here so that decision can be reopened with a rebuild backlog in hand
rather than re-measured.

> The saturation at four threads no longer holds: see
> [the threads of a graph build](#the-threads-of-a-graph-build-0760).

The recall figures themselves — 0.72–0.81 at 4,000 and 0.50–0.58 at 20,000
*uniform random* 384-dimensional vectors, at the `ef = 50` a `k = 10` search
uses — are a property of uniform random data at that width, where distances
concentrate, not of real embeddings, which cluster; the recall tests in
`index.rs` hold ≥ 0.90 on the fixtures they define. They are recorded because
they were seen, and because at 20,000 such vectors the reachability score ran
7–14 against a threshold of 8, so a synthetic load test at that scale would
see some builds discarded and rebuilt. Real data has not shown this; if a
synthetic one looks slow, that is where to look first.

---

## What changed

| Constant | Was | Now | Why |
|---|---|---|---|
| `MAX_LIMIT` | 10,000 | **10,000** | Unchanged, now checked: a full scan of exactly 10,000 documents is ~8 ms, so the cap bounds an unindexed query at single-digit milliseconds |
| `MIN_VECTORS_FOR_INDEX` | 2,000 | **500** | No crossover exists; the graph wins from 250 up. 500 keeps a build from being paid by a collection that is barely queried — below it a scan is ≤ 15 ms, which is not worth 161 ms of build to improve |
| `MAX_STALENESS` | 30 s | **30 s** | Unchanged, but now for a reason. A rebuild is 1.7 s at 2,000 vectors and 5.4 s at 4,000, so on a continuously written collection this window is what caps rebuild cost at ~18% of a core rather than exceeding 100% |

`MIN_VECTORS_FOR_INDEX` was not lowered further because the build is real work
that grows faster than linearly, and a collection queried a handful of times
between rebuilds never repays it. The break-even column above is the number to
re-read if that judgement needs revisiting.

### The threads of a graph build (0.76.0)

A build takes half of the processors of the member, and up to four threads where
there are eight or fewer ([ADR-316](decisions.md#adr-316--vector-builds-and-the-two-caches-follow-the-machine)).
Measured on 2026-12-27 on a workstation of 8 cores and 16 processors that other
work used too (a load of 15 to 20), in the release profile: one graph of 10,000
vectors of 384 dimensions, inserted as a build inserts them. In turns, three of
them; vectors a second. The last column is the same number of threads, each with a
graph of its own of 1,500 vectors, which share nothing but the machine:

| Threads | One graph, uniform | One graph, 24 dimensions and noise | A graph for each thread |
|---:|---:|---:|---:|
| 1 | 283–312 | 312–383 | 768–1,135 |
| 2 | 457–608 | 611–750 | 1,279–1,626 |
| 4 | 959–1,208 | 1,122–1,498 | 2,465–2,973 |
| 8 | 2,016–2,247 | 2,295–2,447 | 4,250–5,491 |
| 16 | 2,211–3,167 | 2,483–3,475 | 5,309–7,563 |

Turn by turn, eight threads were 1.6 to 2.1 times as fast as four. Sixteen were
1.1 to 1.4 times as fast as eight, and separate graphs 1.2 to 1.6 times: the
machine has eight cores. The saturation at four threads that
[an earlier measurement](#what-a-resident-graph-costs-and-what-parallel-insertion-would-buy)
found is not there. That one was made with `hnsw_rs` 0.3.4 and its own
`parallel_insert`, on another machine. The recall by the number of threads is in
the decision record. To run both again:

```sh
cargo test -p kimmy-vector --lib --release -- --ignored --nocapture --exact \
  index::tests::the_time_of_a_build_by_its_threads
cargo test -p kimmy-vector --lib --release -- --ignored --nocapture --exact \
  index::tests::a_graph_by_the_threads_that_built_it
```

### The build-cost regression this page caught

Worth recording as a use of the baseline rather than as a number. Running
`scripts/bench-baseline.py check` during unrelated work reported
`hnsw_build/4000` at **3.00×** and `hnsw_build/2000` at **2.03×** against the
M8 baseline — and 3.00× is exactly `MAX_BUILD_ATTEMPTS + 1`, the signature of a
graph being discarded and rebuilt the maximum number of times, every time.

The reachability check added with the vector data-loss fix was counting a
search that ran out of budget as a point the graph had lost. Its threshold was
sized on a 400-vector, 16-dimensional fixture; at 384 dimensions the count
climbs with collection size, so at 4,000 vectors it fired on essentially every
build. [ADR-061](decisions.md) has the split that fixed it.

| | before | after | baseline |
|---|---:|---:|---:|
| `hnsw_build/2000` | 3,342 ms | **1,702 ms** | 1.03× |
| `hnsw_build/4000` | 15,955 ms | **5,354 ms** | 1.01× |

The residual 1.28× at 250 vectors and 1.14× at 500 are the check itself — 128
probes against a build measured in tens of milliseconds — and are the cost the
data-loss fix was always going to carry.

**The point is that a tolerance nobody was gating on still caught it.** The
±50% band is loose on purpose, to catch a change of *shape* rather than a
wobble, and a 3× is a shape. Nothing else would have: every recall measurement
was fine, because every rebuilt graph was fine, and only the wasted work
differed.

---

## Not yet measured

| | Why it matters |
|---|---|
| Dimensions other than 384 | 768 and 1536 are both common, and the crossover depends on width |
| Larger-than-memory collections | Every figure here fits in page cache |
| A multi-host NVMe cluster under saturation | The [0.67.0 three-node messaging measurements](#messaging-and-push-notify-on-a-three-node-cluster-0670) below measure a three-member cluster on one spinning-disk host; separate hosts with dedicated NVMe storage are not yet measured |
| Peak memory of a read against collection size | `count`, an index-backed `find` with a small `limit`, and a sorted `find` are bounded by what they return rather than by what they scan ([ADR-098](decisions.md)). The bound is argued from the code and tested for what is held; resident memory under those requests has not been measured |

**Recall was the gap, and it is now closed.** Lowering the threshold routes more
collections through the graph, so the ≥ 90% recall claim covers more traffic
than before. The existing test measured recall at **16 dimensions**, which is
the flattering case — approximate search gets harder as width grows, because
distances concentrate and a greedy walk has less signal to follow.
`recall_holds_at_a_realistic_embedding_width` now pins it at 384 dimensions and
exactly 500 vectors: the boundary case, the smallest collection the graph is
trusted to serve. It passes.

---

## The write path

| Operation | Cost | Rate |
|---|---:|---:|
| `insert`, no secondary index | 3.52 ms | 284/s |
| `insert`, one secondary index | 3.37 ms | 297/s |
| `insert`, two secondary indexes | 3.53 ms | 283/s |
| `replace` | 3.38 ms | 296/s |
| `delete` + `insert` | 6.81 ms | 147/s |

`put_vectors` used to have two rows here, 5.67 ms for one chunk and 18.51 ms
for four, from the same 2026-08-08 run. They were taken when each chunk was a
commit of its own; the re-measurement after that changed is
["Storing a document's vectors"](#storing-a-documents-vectors-is-one-commit-however-many-chunks-it-holds)
below, on a different machine, so it is not a row in this table.

### Secondary indexes are free on the write path

Zero, one and two indexes all cost the same within noise. That is worth stating
plainly because the usual intuition — and the usual advice — is that indexes
make writes slower, which shapes how people design schemas.

Here they do not, and the reason is the row below.

### Everything costs one durable commit

Every mutation lands in a single transaction that also appends its oplog entry
([ADR-008](decisions.md)), and that transaction is committed durably. At ~3.4 ms
apiece, the commit *is* the write: index maintenance, document size and record
shape all disappear underneath it. `delete` + `insert` is 6.8 ms because it is
two commits, not because deleting is expensive.

So the lever for ingest throughput is **batching mutations into one
transaction**, not tuning anything inside a write. When this was first
written nothing in the API offered that; `POST .../bulk` (`insert_many`) now
does, and "Batching into one commit" below is what it was worth. The other
lever, sharing one fsync between concurrent commits, is the `coalesced`
durability class measured further down — and it is for concurrent writers
only; a lone writer is slower under it, which is spelled out there. The
embedding worker used to run against a ceiling of one commit per chunk of
every document it stored, plus one each time it checkpointed its position; a
document's chunks are now one commit however many there are
([ADR-149](decisions.md), the section below), and the worker commits once per
provider batch of about 32 documents with its position checkpoint folded into
the same transaction (the amendment to [ADR-125](decisions.md)), so the
ceiling it runs against is one commit per batch.

### Storing a document's vectors is one commit, however many chunks it holds

Re-measured 2026-09-07 on a different machine from the table above (an
Apple-silicon laptop, `cargo bench -p kimmy-storage --bench write_path --
put_vectors`; Criterion medians over 30 samples, two runs of each tree on a
quiet machine, the mean of the two; 384-dimensional vectors), so read the
two columns against each other rather than against the rows above. "Before"
is the tree in which `put_vectors` wrote each chunk, and removed each stale
tail chunk, as a commit of its own; "after" is the tree as shipped, where the
whole replacement is one scoped write ([ADR-149](decisions.md)). The 32-chunk
case was added to the bench for this measurement, because one chunk cannot
show a per-chunk cost and four barely can.

| Chunks | Before: one commit per chunk | After: one commit per document | Ratio |
|---:|---:|---:|---:|
| 1 | 6.08 ms, 164 docs/s | 6.30 ms, 159 docs/s | 1.0× |
| 4 | 25.20 ms, 40 docs/s | 7.76 ms, 129 docs/s | 3.2× |
| 32 | 183.8 ms, 5.4 docs/s | 13.07 ms, 77 docs/s | **14×** |

**The old rows hid a multiplier of one commit per chunk.** Before, the
marginal chunk cost 5.7 ms — a durable commit on this machine — so a
document's cost was its chunk count times the commit, and the 3.3× step from
the one-chunk row to the four-chunk row was that multiplier without a name.
After, the marginal chunk is ~0.22 ms: the record and its oplog entry, with
the commit paid once; 32 chunks land at 2,400 chunks a second against 170
before.

**The one-chunk row does not move, and is not supposed to.** With one chunk
there is nothing to amortise, the same way `bulk` at batch size 1 lands on the
single-insert number. On a corpus of about one chunk per document — the last
real one embedded was 12,789 documents in 12,829 chunks — this change saves
nothing per document; what it saves there is at the worker, whose batch of
~32 documents plus its position is now one commit rather than 33.

`scripts/bench-baseline.json` originally held the one- and four-chunk medians
from before the change; it was refreshed on 2026-12-22 with the
[0.70.0 performance baseline](#0700-performance-baseline), including the
32-chunk entry.

---

## Index-backed lookup vs a collection scan

10,000 documents, one equality filter, selectivity as the dial.

| Matching documents | Indexed | Scan | |
|---:|---:|---:|---|
| 1 | **0.003 ms** | 8.085 ms | index ~2,700× faster |
| 100 | **0.171 ms** | 8.133 ms | index 48× faster |
| 1,000 | **1.670 ms** | 7.905 ms | index 4.7× faster |
| 5,000 | 8.288 ms | **7.911 ms** | scan wins |

### The scan is flat; the index is not

A scan costs the same regardless of how many documents match — it reads all
10,000 either way, at **~0.8 µs per document**. The indexed path costs
**~1.66 µs per candidate** and reads only the candidates.

A random read is therefore about **twice** a sequential one, which is the whole
story: an index wins exactly when it eliminates more than half the collection.
The measured crossover sits right at 50% selectivity, which is what that ratio
predicts.

### What this means alongside the write-path numbers

Maintaining a secondary index costs nothing on a write, and reading through one
is enormously faster on any selective query. So an index is close to free in
both directions, and the remaining costs are disk and the
[one-bound range limitation](deviations.md).

The exception is real but narrow: a filter that matches most of a collection is
better off scanning, and the planner does not know selectivity — it has no
statistics, so it will use an index whenever one applies. On a filter matching
most documents that is a modest loss (5,000 of 10,000 cost 8.3 ms instead of
7.9 ms), which is why statistics have not been worth building.

### `find` on `_id` is a primary-key read, not a scan

Measured 2026-08-14, release build, 10,000 documents, over HTTP — the same
question asked three ways on the same data, first sample discarded.

| | `find({_id})` p50 | p99 | examined | strategy |
|---|---:|---:|---:|---|
| before | 7.328 ms | 20.188 ms | 10,000 | `collectionScan` |
| after | **0.540 ms** | **1.212 ms** | **1** | `idLookup` |
| `GET /docs/{id}` | 0.306 ms | 0.703 ms | 1 | — |
| unindexed filter (control) | 7.065 ms | 19.733 ms | 10,000 | `collectionScan` |

**13.6× faster, and the control is unchanged**, which is what makes this the
fast path rather than a warmer machine. The planner consults *secondary*
indexes, and the primary key is not among them, so `find({_id: n})` read the
whole collection while `GET /docs/{id}` answered the same question with one
read.

The residual **1.77×** against the point route is honest overhead rather than a
mystery: `find` parses a filter, plans, re-applies the filter to the candidate
and wraps the result in a documents array. Worth knowing that the point route
is still the cheaper way to ask, and no longer worth restructuring an
application around.

`update`, `delete` and `count` inherit it, because all three go through
`collect_matching`.

### `MAX_LIMIT = 10_000` is defensible

The cap on `find` was a guess. A full scan of exactly 10,000 documents is
**~8 ms**, so the cap bounds an unindexed query at single-digit milliseconds of
storage work. That is a reasonable ceiling — big enough not to surprise, small
enough that a pathological query cannot occupy a core. Not changed; now checked.

---

## Concurrent writers — flat, which is the answer

The two measurements M5 left open, taken 2026-08-11 on the same machine class
as the rest of this page (`cargo bench -p kimmy-storage -- writers`; a small
three-field document, one durable commit per insert).

| Writers | Aggregate throughput |
|---:|---:|
| 1 | 296 docs/sec |
| 2 | 299 docs/sec |
| 4 | 303 docs/sec |
| 8 | 304 docs/sec |

**Throughput is flat from one writer to eight.** redb has a single writer, so
commits serialize — the question this run answers is whether concurrent
clients merely *share* that writer's throughput or actively lose some of it
to contention. They share it cleanly: within noise, eight writers cost
nothing over one.

What that decides:

- **Parallelizing a bulk load buys nothing and costs nothing.** An operator
  with a slow ingest should not reach for more connections.
- **The single-writer rate is the sustained-ingest baseline**: ~300 small
  documents/sec, ~3.4 ms per durable commit (the larger write-path fixture
  above runs ~5–6 ms — document size is most of the difference).
- **A bulk-insert API's win is per-commit overhead**, not concurrency — the
  number that shapes M8's bulk-insert design when it lands. It landed; the
  next section is what it was worth.

---

## Coalesced durability — the flat line bends

Taken 2026-08-26 on a different machine from the rest of this page (an
Apple-silicon laptop, `cargo bench -p kimmy-storage --bench
concurrent_writes`; Criterion medians over 10 samples, the same three-field
document, ten inserts per writer per iteration), so compare the two columns
with each other rather than with the tables above. `durable` is every commit
fsyncing for itself; `coalesced` is `storage.durability = "coalesced"` with
a 5 ms window ([ADR-088](decisions.md)).

| Writers | `durable` | `coalesced` | Ratio |
|---:|---:|---:|---:|
| 1 | 170 docs/s | 79 docs/s | 0.46× |
| 2 | 177 docs/s | 137 docs/s | 0.77× |
| 4 | 176 docs/s | 327 docs/s | 1.9× |
| 8 | 177 docs/s | 536 docs/s | 3.0× |
| 16 | 182 docs/s | 1,114 docs/s | 6.1× |

Two things to read off it, and the unflattering one first. **A lone writer
is slower under `coalesced`** — each commit waits a full window for company
that never comes, so it pays the fsync *and* the wait. The class is for
concurrency; a single ingest loop should stay on `durable` or batch. **From
four writers up, the fsync is shared**: sixteen concurrent writers land
1,114 documents a second through the same single writer that gives 182 with
one fsync each. Every one of those documents was on disk when its call
returned — the class changes who pays for the fsync, not whether it happens.

> **Superseded in 0.70.0 ([ADR-291](decisions.md#adr-291--adaptive-group-commit-coalesced-flushes-immediately-when-uncontended-and-is-the-default-storagedurability-mode)).**
> Adaptive group commit replaces the unconditional 5 ms sleep with a
> queue-aware condvar wait that flushes immediately when no other writer is
> queued, bringing solo HTTP writes to parity with `durable` and making
> `coalesced` the default `storage.durability` mode in `kimmyd`. See
> [0.70.0 performance baseline](#0700-performance-baseline) below.

## Batching into one commit — 176×

Taken 2026-08-11 on the same machine (`cargo bench -p kimmy-storage --bench
write_path -- bulk`; Criterion medians over 30 samples, ~200-byte documents,
no secondary indexes). The `bulk` group inserts N documents in one
transaction; the first row is the same document through the ordinary
one-commit-each path, for the comparison.

| Batch | Total | Per document | Throughput |
|---:|---:|---:|---:|
| 1, own commit | 3.43 ms | 3.43 ms | 291 docs/sec |
| `bulk` 1 | 3.41 ms | 3.41 ms | 293 docs/sec |
| `bulk` 10 | 4.68 ms | 0.468 ms | 2,137 docs/sec |
| `bulk` 100 | 7.66 ms | 0.077 ms | 13,060 docs/sec |
| `bulk` 1000 | 19.48 ms | 0.019 ms | **51,320 docs/sec** |

**The commit was almost the entire cost.** Fitting the 100- and 1000-document
points puts the marginal document at ~13 µs against a fixed per-commit cost of
several milliseconds — a ratio of roughly 260:1. That is why the concurrent
writer curve was flat and why this one is not: the previous section measured
more clients sharing one commit rate, and this one measures needing far fewer
commits.

Two things worth reading off it directly:

- **`bulk` at batch size 1 lands on the single-insert number.** The batch path
  costs nothing when there is nothing to amortize, so it is not a trade.
- **The returns flatten but do not stop.** 1→10 is 7.3×, 10→100 another 6.1×,
  100→1000 another 3.9×. The 1000-document cap sits where the curve has mostly
  levelled, and in practice the 2 MB request body limit binds first for any
  document over ~2 KB ([ADR-048](decisions.md)).

**End to end, over HTTP, it holds.** Driving a debug node over loopback — not
a release build, so the absolute numbers are slower than the table above —
500 documents took **0.16 s** in one bulk request against **11.6 s** as 500
separate requests. A 72× gap where the storage measurement predicts ~90×, the
difference being per-request HTTP and auth work the batch pays once.

---

## Over a socket: what a client actually gets

**Every other number on this page is taken at the storage engine.** This one is
taken at the client's end of a TCP connection, which is the only place a
question like "how many writes a second" has an answer someone can act on. It
includes JSON and Extended JSON conversion both ways, per-request token
verification, HTTP framing, TLS when on, and the contention of several clients
at once.

| | |
|---|---|
| Machine | Linux 7.0.11, same as every table above |
| Date | 2026-08-14 |
| Build | `cargo bench` profile — the **shipped `kimmyd` binary**, spawned as a child process |
| Fixture | 10,000 documents of six fields, the same shape the write-path benchmarks use |
| Method | 3 s per cell after 200 discarded warm-up requests; the load generator shares the machine with the server |

### Reads

| Scenario | Clients | Plaintext req/s | TLS req/s | p50 ms | p99 ms |
|---|---:|---:|---:|---:|---:|
| point read by `_id` | 1 | 8,001 | 7,651 | 0.09 | 0.31 |
| point read by `_id` | 8 | 42,665 | 37,928 | 0.17 | 0.43 |
| point read by `_id` | 32 | **70,660** | 63,401 | 0.41 | 1.14 |
| `find`, page of 100 | 1 | 1,276 | 1,119 | 0.71 | 1.98 |
| `find`, page of 100 | 8 | 5,016 | 4,710 | 1.52 | 3.05 |
| `find`, page of 100 | 32 | **7,149** | 6,308 | 4.34 | 8.54 |
| `count`, whole collection | 1 | 30 | 29 | 32.38 | 61.91 |
| `count`, whole collection | 32 | 154 | 148 | 203.26 | 342.29 |

### Writes

| Scenario | Clients | Plaintext req/s | TLS req/s | p50 ms | p99 ms |
|---|---:|---:|---:|---:|---:|
| insert one | 1 | 143 | 138 | 7.00 | 10.01 |
| insert one | 8 | 383 | 322 | 23.15 | 82.12 |
| insert one | 32 | 602 | 529 | 1.62 | 246.06 |
| bulk of 100 | 1 | 73 (7,300 docs/s) | 71 | 12.20 | 33.88 |
| bulk of 100 | 32 | 244 (**24,400 docs/s**) | 248 | 27.91 | 482.08 |

### What it says

**TLS is close to free.** Within noise at one client and about 10% at
thirty-two. Whatever the reason to terminate TLS elsewhere, throughput is not
it.

**The protocol costs about 0.1 ms per request.** A point read — HTTP framing,
token verification, a storage read, BSON to Extended JSON and back out — has a
p50 of 0.09 ms. That is the honest number for "what does going through the API
cost", and it is small.

**Reads scale with clients and writes do not.** Reads go from 8,001/s to
70,660/s across thirty-two clients. Writes go from 143/s to 602/s — better than
flat, because commits batch opportunistically, but nothing like linear, and the
tail pays for it: p99 rises from 10 ms to 246 ms. redb has one writer, and
concurrency queues rather than parallelizes ([ADR-001](decisions.md)). This is
the socket-level confirmation of what
[Concurrent writers](#concurrent-writers--flat-which-is-the-answer) measured at
the engine.

**Batching is still the answer, and by more than the engine numbers suggest.**
Through the same socket, one client gets 143 documents a second inserting one
at a time and **7,300 a second in batches of 100** — a 51× difference that
costs a client nothing but a loop. At thirty-two clients it is 24,400/s.

**`count` is a collection scan.** 30 requests a second over 10,000 documents,
and it is the one read that barely scales. A client that polls a count is
asking the server to read everything, every time.

> **Superseded in 0.70.0.** Whole-collection `count` now reads the O(1) live
> document count ([ADR-174](decisions.md#adr-174--a-collection-keeps-its-live-document-count-and-the-divergence-check-reads-it))
> and index-covered filters count index keys without reading document bodies,
> raising whole-collection HTTP `count` to 5,598–56,875 req/s (**233×–257×**
> faster). See [0.70.0 performance baseline](#0700-performance-baseline) below.

### The write gap, explained

The tables above were published with an open question: a single insert took
**7.0 ms** through the API against **~3.4 ms** for the same insert at the
engine, and neither protocol overhead nor per-document encoding accounted for
it. M11 task 1 measured it.

**The daemon spends two durable commits on an insert where the engine spends
one.** The second is the embedding worker's. It records its oplog position
after *every* entry — including entries it has nothing to do with, in
collections with no vector configuration — and `put_consumer_position` is its
own write transaction and therefore its own fsync. redb has a single writer, so
that commit is not merely extra work on the same disk: it is a queue position
in front of the *next* write.

That last part is why the gap looked fixed per request. A request waits behind
at most one in-flight commit however many documents it carried, so a batch of
100 paid the same penalty as an insert of one — which is exactly the shape
recorded above, and which had made per-document encoding look like the wrong
answer for the right reason.

> **The second commit is gone.** The worker holds its position
> and writes it by deadline — with a batch, or after at most one second —
> rather than after every entry (ADR-125). The numbers in this section are
> left as they were measured against the per-entry write; what replaces it is
> one position checkpoint per second while entries arrive, however many
> arrive, so a burst of N skipped entries is N commits plus one.

#### The evidence

**A running node reports it.** `kimmy_commits` on `/metrics`, over 200 inserts
into a collection with no vector configuration:

| | inserts/s | ms each | commits per insert |
|---|---:|---:|---:|
| as shipped | 156 | 6.39 | **2.00** |
| embedding worker not started | 226 | 4.42 | **1.00** |
| webhook dispatcher not started | 156 | 6.40 | 2.00 |
| neither started | 215 | 4.65 | 1.00 |

**The HTTP benchmark agrees, and more strongly**, one client, plaintext,
`insert one`: **54 req/s at p50 11.00 ms** as shipped against **236 req/s at
p50 4.05 ms** with the worker not started — 4.4× the throughput. It is a larger
effect here than in the table above because that cell runs after 10,000
documents have been seeded, and the worker is still working through them: its
backfill competes with foreground writes for the same single writer.

The dispatcher was a named candidate and is **not** implicated: it wakes on a
two-second tick rather than on a write, and removing it changes nothing.

**And it reproduces at the engine, with no HTTP anywhere.** `cargo bench -p
kimmy-storage --bench write_path -- insert_with_consumer` runs the same insert
loop with and without a thread that records an oplog position after every
entry:

| `insert_with_consumer` | median |
|---|---:|
| `consumers/0` | 3.51 ms |
| `consumers/1` | **6.58 ms** |

An iteration there ends when the consumer has caught up, not when the insert
returns — which is the only honest unit, and worth stating because the first
version of this benchmark did not do it. Timing the insert alone reported
**+0.2 ms** for a cost that is **+3.1 ms**: the consumer's commit simply fell
outside the window. A consumer that lags has not made the write cheaper.

**Scale, for what the commit costs.** On this machine a raw redb commit of one
small row is **3.00 ms** p50 and an engine insert is **3.17 ms** — so an insert
is very nearly all fsync, and a second commit is close to a second insert. The
per-request work the daemon does and a bare `Engine` call does not is
negligible beside it: `get_collection`'s read transaction is **0.001 ms**,
Extended JSON → BSON is **0.001 ms**, and authentication is bounded by the
0.07 ms point read that includes it.

**The remaining candidate is not eliminated, only shown not to apply here.** A
commit's fsync does land on a runtime worker thread rather than a dedicated
one — there is no `spawn_blocking` on this path — but at one client the runtime
has nothing else to schedule, so it has no victim, and the gap is present at one
client. Whether it costs anything at concurrency is a different question and
has not been measured.

#### The part that is worse than the gap

The penalty a client sees is one commit, because it only ever waits behind one.
The work is not one commit. **The worker commits once per document, so a bulk
request is amplified by its batch size** — and the amplification is deferred,
which is why no latency figure showed it:

> 4,000 documents in 40 bulk requests: **0.39 s**, 84 commits while the
> requests were in flight. The node then went on committing for another
> **12.3 s**, reaching **4,041** — one per document, plus one per request.

A third of a second of ingest bought twelve seconds of saturated writer. The
bulk API exists so that 100 documents cost one fsync rather than 100
([Batching into one commit](#batching-into-one-commit--176)); behind it, the worker
pays the 100 anyway. Sustained ingest is bounded by the worker's per-document
commit rate, not by the batch path — and this holds on every node, whether or
not any collection uses vectors.

**No fix was included here.** Making a consumer's position writes cheaper trades
a crash replaying a few idempotent entries for an fsync per write, which is a
change to the oplog-consumer contract and was reserved for a decision. What
this section changed is that the trade became one between two measured numbers.

> **The decision was taken in ADR-125**, after the cluster form of the same
> cost was measured on a three-member cluster running 0.20.0: a 1,000-document
> bulk converged everywhere in 3–5 s and was followed by about 75 s of
> committing at ~18/s on every member, the writer included — the worker
> checkpointing once per replicated entry. The position is now held and
> written by deadline, at most once a second, so the 4,000-document ingest
> above would leave the node committing for about a second rather than twelve.
> The figures in this section are not re-measured.

Worth knowing before that decision: **the replication path already made the
other choice.** `Sync::apply_batch` in `kimmy-storage/src/sync.rs` witnesses a
whole batch in one transaction — "one transaction for the batch rather than one
per entry", with the reasoning in a comment beside it — and it keeps the
after-the-work ordering that makes a replay safe. So the shape a fix would take
already exists in this codebase, applied to the same problem, by an author who
was thinking about batch size at the time.

#### How to reproduce it

```bash
# The mechanism, at the engine, with no HTTP involved:
cargo bench -p kimmy-storage --bench write_path -- insert_with_consumer
# The cost, on a node: read kimmy_commits off /metrics either side of N inserts.
```

`kimmy_commits` is on `/metrics` for this reason — see
[Operations](operations.md). Commits per client-visible write is the number
that matters, and it is not derivable from a latency figure.

---

## What tracing costs

Telemetry is off unless `telemetry.endpoint` is set, so the tables above are
what a node without it does. This one is the same benchmark run twice on the
same machine, minutes apart: once with no endpoint, once pointed at an
OpenTelemetry Collector on loopback with `sample_ratio = 1.0` — **every span
exported, which is the worst case**.

| | |
|---|---|
| Machine | Darwin 25.6.0, Apple silicon, 10 cores |
| Date | 2026-08-23 |
| Build | `cargo bench` profile — the shipped `kimmyd` binary, spawned as a child process |
| Fixture | 10,000 documents of six fields |
| Method | 2 s per cell after 200 discarded warm-up requests |
| Collector | `docker run --rm -p 4318:4318 otel/opentelemetry-collector:latest`, default config, **on the same machine** |

```bash
cargo bench -p kimmyd --bench http                                      # off
KIMMY_OTLP_ENDPOINT=http://127.0.0.1:4318 cargo bench -p kimmyd --bench http
```

### Reads, plaintext

| Scenario | Clients | Off req/s | On req/s | Change | p99 off → on |
|---|---:|---:|---:|---:|---|
| point read by `_id` | 1 | 23,723 | 16,373 | −31% | 0.08 → 0.21 ms |
| point read by `_id` | 8 | 64,048 | 54,784 | −14% | 0.32 → 0.30 ms |
| point read by `_id` | 32 | 93,297 | 77,343 | −17% | 1.15 → 1.39 ms |
| `find`, page of 100 | 1 | 2,505 | 2,367 | −6% | 0.50 → 0.60 ms |
| `find`, page of 100 | 32 | 13,993 | 12,506 | −11% | 4.63 → 5.87 ms |
| `count`, whole collection | 32 | 360 | 302 | −16% | 149.60 → 217.90 ms |

### Writes, plaintext

| Scenario | Clients | Off req/s | On req/s | Change |
|---|---:|---:|---:|---:|
| insert one | 1 | 90 | 74 | −18% |
| insert one | 32 | 369 | 328 | −11% |
| bulk of 100 | 1 | 72 | 64 | −11% |
| bulk of 100 | 32 | 290 | 334 | +15% |

### What it says

**The cost is real and it is span construction, not export.** Nothing on the
request path waits for the collector — spans go to a batch processor on its own
threads — so what these numbers measure is building three to five spans per
request and handing them to a queue. A point read is ~0.04 ms of work, so
attaching spans to it is a large *fraction* of a very small number; the same
absolute cost is 6% of a `find` and invisible against a `count`.

**Read the −31% at one client as the ceiling, not the expectation.** The
collector shares ten cores with both the server and the load generator, and the
single-client cell is the one where the server is otherwise idle enough to be
dominated by that. The write rows move by roughly the run-to-run jitter this
benchmark already has — the `bulk of 100` row went *up* by 15%, which is not a
finding about tracing.

**`sample_ratio` is the dial, and 1.0 is not the recommended setting for a node
serving 90,000 reads a second.** Sampling is parent-based, so lowering it still
records whole traces rather than fragments of them
([ADR-069](decisions.md)) — you get fewer traces, not worse ones.

**An unreachable collector costs nothing measurable.** Pointed at a closed port,
2,000 point reads measured p50 0.153 ms / p99 0.311 ms against 0.159 / 0.315 with
telemetry off, and the node kept serving throughout. Export failures are logged
from the exporter's own threads and never reach the request path.

---

## The allocator: musl, glibc and mimalloc

Every release binary is a static musl build ([ADR-063](decisions.md)), and
since 0.17.0 the container ships that same file ([ADR-107](decisions.md))
rather than a glibc build of its own. ADR-107 named the one thing an operator
could observe in that change — musl's malloc where glibc's had been — and said
a measurement would decide whether it mattered. This is that measurement,
taken for [ADR-117](decisions.md), which set the allocator. **Every number
above this section came from a glibc or macOS build**, which is why none of
them showed what follows.

| | |
|---|---|
| Machine | A Linux arm64 container on Apple silicon, Docker Desktop's `linux/arm64` daemon, `--cpus 4 --memory 4g`; the load generator shares those four cores with the server |
| Date | 2026-09-01 |
| Image | `rust:1-slim-trixie` with `musl-tools`; rustc 1.98.0; targets `aarch64-unknown-linux-gnu` and `aarch64-unknown-linux-musl` |
| Build | `cargo bench` profile — the release profile plus debug info; `mimalloc` 0.1.52 (mimalloc 3.3.2), default features |
| Fixture | 10,000 documents of six fields, as every socket table above |
| Method | 3 s per cell after 200 discarded warm-up requests; 1, 8, 32 and 64 clients; plaintext (TLS was run too and orders the three the same way in every cell) |
| Runs | Two of each configuration, interleaved; the better run is shown. Spread — the two runs' difference as a share of the better — was 1–11% for glibc, 1–23% for musl and 0–10% for mimalloc on plaintext at eight clients and up |
| Load generator | One binary, the harness built for the glibc target, driving all three servers with the server binary swapped underneath it — so the client's own allocator does not move between columns |
| Peak RSS | `VmHWM` from `/proc/<pid>/status`, sampled every 200 ms while the node ran |

Three servers, one commit:

- **glibc** — `aarch64-unknown-linux-gnu`, no allocator set: what the
  container shipped before 0.17.0.
- **musl** — `aarch64-unknown-linux-musl`, no allocator set: every release
  tarball, and the container from 0.17.0 through 0.19.0.
- **musl + mimalloc** — the same musl target with `mimalloc::MiMalloc` as the
  global allocator: what ships from the next release.

### Reads, plaintext

| Scenario | Clients | glibc req/s | musl req/s | mimalloc req/s | p50 ms, glibc / musl / mimalloc | p99 ms, glibc / musl / mimalloc |
|---|---:|---:|---:|---:|---|---|
| point read by `_id` | 1 | 10,718 | 9,714 | 10,779 | 0.09 / 0.10 / 0.09 | 0.15 / 0.18 / 0.16 |
| point read by `_id` | 8 | 45,116 | **18,345** | 48,217 | 0.15 / 0.44 / 0.15 | 0.28 / 0.78 / 0.28 |
| point read by `_id` | 32 | 52,303 | **18,930** | 57,588 | 0.33 / 1.63 / 0.31 | 0.71 / 4.24 / 0.66 |
| point read by `_id` | 64 | 51,956 | **19,682** | 54,686 | 0.65 / 3.22 / 0.65 | 45.25 / 6.20 / 39.23 |
| `find`, page of 100 | 1 | 1,576 | 1,111 | 2,012 | 0.62 / 0.87 / 0.48 | 0.77 / 1.19 / 0.70 |
| `find`, page of 100 | 8 | 6,381 | **477** | 8,289 | 1.17 / 16.44 / 0.89 | 6.12 / 31.37 / 2.12 |
| `find`, page of 100 | 32 | 6,369 | **483** | 7,951 | 4.67 / 62.43 / 3.46 | 13.55 / 138.71 / 16.40 |
| `find`, page of 100 | 64 | 6,257 | **537** | 8,304 | 9.32 / 116.02 / 6.78 | 22.96 / 239.23 / 21.38 |
| `count`, whole collection | 1 | 49 | 43 | 59 | 20.38 / 23.40 / 16.80 | 21.95 / 25.24 / 18.18 |
| `count`, whole collection | 8 | 171 | **19** | 201 | 46.95 / 415.61 / 39.75 | 70.18 / 546.95 / 59.25 |
| `count`, whole collection | 32 | 175 | **22** | 207 | 164.49 / 1,282.92 / 146.82 | 326.42 / 2,129.66 / 305.71 |
| `count`, whole collection | 64 | 174 | **20** | 211 | 337.88 / 2,638.86 / 277.90 | 728.31 / 5,223.35 / 540.21 |

### Writes, plaintext

| Scenario | Clients | glibc req/s | musl req/s | mimalloc req/s | p50 ms, glibc / musl / mimalloc | p99 ms, glibc / musl / mimalloc |
|---|---:|---:|---:|---:|---|---|
| insert one | 1 | 1,016 | 984 | 1,076 | 0.86 / 0.87 / 0.80 | 2.13 / 2.67 / 2.47 |
| insert one | 8 | 2,439 | 2,214 | 2,450 | 4.85 / 4.72 / 4.46 | 7.54 / 9.04 / 8.66 |
| insert one | 32 | 3,626 | 3,283 | 3,756 | 1.63 / 3.24 / 1.51 | 31.73 / 30.47 / 26.27 |
| insert one | 64 | 4,766 | 4,104 | 5,056 | 2.79 / 7.60 / 2.22 | 54.23 / 52.69 / 47.43 |
| bulk of 100 | 1 | 230 | 216 | 257 | 3.80 / 4.12 / 3.36 | 6.28 / 6.98 / 5.99 |
| bulk of 100 | 8 | 508 | **360** | 567 | 23.51 / 18.89 / 22.19 | 33.89 / 48.91 / 29.69 |
| bulk of 100 | 32 | 771 | **418** | 808 | 5.84 / 67.69 / 4.15 | 114.73 / 170.60 / 123.66 |
| bulk of 100 | 64 | 992 | **462** | 1,058 | 11.14 / 125.76 / 6.72 | 325.29 / 344.28 / 208.14 |

### Resident memory

| | glibc | musl | musl + mimalloc |
|---|---:|---:|---:|
| Peak `VmHWM`, two runs | 273–300 MB | 125–147 MB | 546–576 MB |

The peak is reached in the write cells in every column — sixty-four clients
each sending hundred-document batches — and until then all three sit between
35 and 80 MB.

### What it says

**musl's malloc is the regression, and it is large.** At one client the musl
binary is within 10–30% of glibc. At eight, point reads run at 0.4× the rate,
a page of 100 documents at 0.07× and `count` at 0.11×, and the ratio follows
how many allocations a request makes rather than how many requests arrive: a
point read allocates a handful of times, decoding and re-encoding a hundred
documents allocates hundreds. musl's allocator serialises every allocation on
one lock, and four tokio workers stand in one queue for it. The tail says the
same: a paged `find` at eight clients has a p99 of 31 ms on musl and 6 ms on
glibc, and a `count` at sixty-four clients waits five seconds where glibc
waits 0.7.

**mimalloc recovers it and passes glibc.** Reads are 8–30% above glibc at
every client count, one included — the allocator is on the single-request path
as well as the contended one — and the p99 on a paged `find` at eight clients
is 2 ms, a third of glibc's.

**Writes barely move**, as they should: an insert is mostly fsync ([The write
gap, explained](#the-write-gap-explained)), and no allocator changes that. The
bulk path is the exception, because decoding a hundred-document batch
allocates, and at sixty-four clients musl does 462 batches a second to glibc's
992.

**The cost is resident memory.** mimalloc's peak is about twice glibc's and
four times musl's. That is retained heap rather than live data — musl's figure
bounds what was in use — and it is not the purge timer: a run with
`MIMALLOC_PURGE_DELAY=0` peaked at 608 MB. Where it goes was not chased
further; mimalloc keeps a heap per thread and hands memory back in whole
segments, and the burst has sixty-four requests in flight across every worker.
[Operations](operations.md#capacity) carries the figure, because a container
sized to the old peak wants headroom.

**The 40 ms p99 on point reads at sixty-four clients** appears with glibc and
mimalloc alike and not with musl, which never gets that far. It is the load
generator — sixty-four tasks on four cores — and not the server: a server that
answers fast enough exposes the client's own scheduling.

### How to reproduce it

Inside a Linux container with `musl-tools` and the musl target installed:

```bash
cargo bench -p kimmyd --bench http --no-run                       # the harness, glibc, and target/release/kimmyd
cargo build --profile bench --target aarch64-unknown-linux-musl -p kimmyd --bin kimmyd
# The harness embeds the path of the binary it was built beside. Copy the
# musl kimmyd over target/release/kimmyd and run the harness executable that
# `--no-run` printed, then again with the glibc one; the load generator is
# then the same binary for every row.
KIMMY_BENCH_CONCURRENCY=1,8,32,64 KIMMY_BENCH_MS=3000 target/release/deps/http-<hash> --bench
```

To measure the musl binary without mimalloc, remove the `#[global_allocator]`
in `crates/kimmyd/src/main.rs` for that build. Peak memory is `VmHWM` in
`/proc/<pid>/status` of the spawned node, read before the harness kills it.

---

## Messaging and push-notify on a three-node cluster (0.67.0)

Measured on 2026-12-20 against a three-member release cluster to ground the
0.67.0 messaging contract in real numbers rather than extrapolating from
single-node storage benchmarks. See [Messaging](messaging.md) for the full
delivery, ordering, retention, and failover contract these figures sit beside.

| | |
|---|---|
| Host | x86_64 Linux 6.8, 4 cores / 8 threads (3.4 GHz), 31 GiB RAM, **spinning SATA disk** |
| Topology | 3 release `kimmyd` processes on loopback sharing the host and disk (`expected_members = 3`, `sync_interval_secs = 5`) |
| Fixture | ~200-byte JSON event documents; 384-dimensional unit vectors (`cosine`, BYO) for semantic subscriptions |
| Method | 4 s sustained windows per throughput cell after warm-up; 60 latency samples with push-notify on and 16 spread across sync intervals with push-notify off; `/proc/<pid>/stat` CPU ticks on Member 1 for semantic scaling |

Because all three members shared one spinning SATA disk, every member's durable
commits and replicated batch applies competed on one spindle (`~15–40 ms` per
fsync). On SSD or NVMe hardware, absolute rates move up roughly an order of
magnitude; the ratios below are structural.

### Publish throughput (active cross-member WebSocket subscriber attached)

Published to Member 1 while a WebSocket subscriber on Member 2 continuously
drained live events (`push_notify_enabled = true`, `push_notify_debounce_ms = 25`):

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

### Delivery latency: push-notify on vs off

End-to-end from HTTP `POST .../docs` start on Member 1 to WebSocket frame
arrival (`appendOnly: true`, `durable`):

| Sync mode | Path | Samples | p50 | p95 | p99 |
|---|---|---:|---:|---:|---:|
| `push_notify_enabled = true` (`25 ms` debounce) | Same-member | 60 | **19.9 ms** | 56.6 ms | 78.7 ms |
| `push_notify_enabled = true` (`25 ms` debounce) | Cross-member | 60 | **83.1 ms** | **156.8 ms** | **187.1 ms** |
| `push_notify_enabled = false` (`sync_interval_secs = 5`) | Same-member | 16 | 13.1 ms | 21.2 ms | 21.3 ms |
| `push_notify_enabled = false` (`sync_interval_secs = 5`) | Cross-member | 16 | 2,754.6 ms | 4,797.1 ms | 4,801.7 ms |

### Semantic subscriptions: latency and CPU scaling (384-d cosine)

60 BYO vector writes per row on Member 1 (`dim = 384`, `minScore = 0.8`, 1
matching + `S − 1` orthogonal active WebSocket subscriptions):

| Active semantic subs | Server CPU / event | Marginal CPU vs 0 subs | Same-member `PUT /vectors → WS` p50 | Same-member `PUT /vectors → WS` p95 |
|---:|---:|---:|---:|---:|
| 0 (write baseline) | 20.50 ms | — | — | — |
| 1 | 23.33 ms | +2.83 ms | **110.0 ms** | 186.6 ms |
| 10 | 26.67 ms | +6.17 ms | **131.4 ms** | 203.1 ms |
| 64 (default cap) | 58.50 ms | +38.00 ms | **141.2 ms** | 195.1 ms |

Cross-member `PUT /vectors → semanticMatch` delivery at 1 subscription measured
**289.1 ms** p50 / **423.9 ms** p95. Marginal evaluation cost scales linearly
at ~0.59 ms of server CPU per active subscription per embedded 384-d document.

### Noisy-neighbor impact (shared single writer)

Sequential single-document business writes to `orders` (`field` merge policy) on
Member 1 while a publish burst runs against `events` (`appendOnly: true`) on
the same member (`durable`, active WebSocket subscriber on Member 2):

| Scenario on Member 1 | `orders` throughput | `orders` p50 | `orders` p95 | `orders` p99 |
|---|---:|---:|---:|---:|
| Quiet (no publish traffic on `events`) | 18.9 docs/s | **42.1 ms** | 108.3 ms | 111.5 ms |
| During 4× single-doc publish burst on `events` (249 docs) | 3.4 docs/s | **284.4 ms** | 441.6 ms | 543.8 ms |
| During continuous `bulk-100` burst on `events` (6,300 docs) | 4.4 docs/s | **222.6 ms** | 313.7 ms | 426.8 ms |

---

## 0.70.0 performance baseline

Before-and-after measurements comparing `0.69.2` against `0.70.0` on the same
machine with identical fixtures, covering O(1) live count and index-covered
`count`, queue-aware adaptive group commit and the `coalesced` default
([ADR-291](decisions.md#adr-291--adaptive-group-commit-coalesced-flushes-immediately-when-uncontended-and-is-the-default-storagedurability-mode)),
and raw-BSON vector scanning with batched HNSW hydration and SIMD similarity
scoring.

| | |
|---|---|
| Machine | Linux, AMD Ryzen 7 PRO 4750U (8C/16T), NVMe ext4, `cargo bench` release profile |
| Date | 2026-12-22 |
| Comparison | `0.69.2` vs `0.70.0` (all `0.70.0` storage, query, vector, and durability changes combined), run back-to-back on the same host |
| Suites | `kimmy-storage` (`query_path`, `write_path`, `concurrent_writes`), `kimmy-vector` (`vector_index`, 384-d cosine, `k = 10`), `kimmyd` (`http`, 10,000 docs, 2 s/cell after 200 warm-up requests), and controlled writer-fairness (`tmpfs` and NVMe ext4, 5 s/cell) |

### O(1) live count and index-covered `count`

Unfiltered `count` now reads the collection's maintained `liveCount` in O(1)
time instead of scanning every document, and equality/range filters covered by
a secondary index count matching index keys directly without reading or
decoding document bodies.

**Storage engine (`count_10k`, 10,000 documents, Criterion medians):**

| Query shape | Scan path | Fast path (`0.70.0`) | Speedup |
|---|---:|---:|---:|
| Unfiltered (`live_count` vs `unfiltered_scan`) | 7.207 ms | **0.485 µs** | **14,860×** |
| Index-covered, 1 matching document | 9.387 ms | **3.76 µs** | **2,497×** |
| Index-covered, 100 matching documents | 9.022 ms | **9.55 µs** | **945×** |
| Index-covered, 1,000 matching documents | 8.124 ms | **63.66 µs** | **128×** |
| Index-covered, 5,000 matching documents (50% selectivity) | 9.409 ms | **300.25 µs** | **31.3×** |

Because covered `count` never touches document records, it beats a full scan by
**31×** even at 50% selectivity (where `find` crosses over at ~50%).

**Over HTTP (`count`, whole collection, 10,000 documents):**

| Transport | Clients | `0.69.2` req/s | `0.70.0` req/s | Speedup | p50 (`0.69.2` → `0.70.0`) | p99 (`0.69.2` → `0.70.0`) |
|---|---:|---:|---:|---:|---:|---:|
| Plaintext | 1 | 24 | **5,598** | **233×** | 45.16 → **0.19 ms** | 53.54 → **0.33 ms** |
| Plaintext | 8 | 170 | **34,170** | **201×** | 47.68 → **0.22 ms** | 73.11 → **0.47 ms** |
| Plaintext | 32 | 222 | **56,875** | **256×** | 140.69 → **0.52 ms** | 277.01 → **1.23 ms** |
| TLS | 1 | 25 | **6,414** | **257×** | 44.83 → **0.11 ms** | 54.06 → **0.34 ms** |
| TLS | 8 | 171 | **30,409** | **178×** | 46.51 → **0.24 ms** | 66.23 → **0.51 ms** |
| TLS | 32 | 225 | **50,256** | **223×** | 136.58 → **0.60 ms** | 246.00 → **1.36 ms** |

### Adaptive group commit and `coalesced` default (ADR-291)

[ADR-291](decisions.md#adr-291--adaptive-group-commit-coalesced-flushes-immediately-when-uncontended-and-is-the-default-storagedurability-mode)
replaces `coalesced`'s fixed 5 ms idle sleep with a queue-aware condvar wait
that flushes as soon as `active_writers` drops to zero (bounding continuous
contention to `commit_coalesce_ms = 5`) and makes `coalesced` the default
`storage.durability` mode in `kimmyd`.

**Storage engine (`concurrent_writes`, 10 inserts per writer per iteration):**

| Writers | `0.69.2` `coalesced` | `0.70.0` `coalesced` | `0.70.0` vs `0.69.2` | `0.70.0` `durable` |
|---:|---:|---:|---:|---:|
| 1 | 99.1 elem/s | **137.2 elem/s** | **1.38×** | 268.7 elem/s |
| 2 | 170.3 elem/s | **189.5 elem/s** | **1.11×** | 256.4 elem/s |
| 4 | 418.9 elem/s | **746.0 elem/s** | **1.78×** | 255.5 elem/s |
| 8 | 793.0 elem/s | **941.8 elem/s** | **1.19×** | 285.3 elem/s |
| 16 | 915.7 elem/s | **1,661.0 elem/s** | **1.81×** | 184.5 elem/s |

In a bare tight storage loop, `writers_coalesced/1` improves by **38.5%** over
`0.69.2` by removing the 5 ms sleep, while remaining below `writers/1` because
an uncontended coalesced commit still runs two redb transactions (write +
barrier marker) for its single fsync. Over HTTP, solo `coalesced` matches
`durable` directly (see the control rows in
[Writer fairness under competing 500-document bulk ingest](#writer-fairness-under-competing-500-document-bulk-ingest):
**179.1 vs 180.4 req/s** on NVMe and **603.1 vs 587.4 req/s** on `tmpfs`).

**Out-of-the-box HTTP writes (`kimmyd` default config: `durable` in `0.69.2` → `coalesced` in `0.70.0`):**

| Scenario | Transport | Clients | `0.69.2` req/s | `0.70.0` req/s | Ratio | p50 (`0.69.2` → `0.70.0`) | p99 (`0.69.2` → `0.70.0`) |
|---|---|---:|---:|---:|---:|---:|---:|
| `insert one` | Plaintext | 1 | 210 | 188 | 0.90× | 4.62 → 5.17 ms | 6.47 → 7.37 ms |
| `insert one` | Plaintext | 8 | 446 | **879** | **1.97×** | 24.83 → **10.48 ms** | 36.10 → **16.89 ms** |
| `insert one` | Plaintext | 32 | 705 | **2,081** | **2.95×** | 4.17 → 23.93 ms | 138.46 → **34.87 ms** |
| `insert one` | TLS | 1 | 205 | 185 | 0.90× | 4.78 → 5.28 ms | 6.29 → 8.58 ms |
| `insert one` | TLS | 8 | 433 | **866** | **2.00×** | 31.77 → **10.61 ms** | 37.94 → **18.85 ms** |
| `insert one` | TLS | 32 | 641 | **2,061** | **3.22×** | 2.87 → 24.05 ms | 140.95 → **34.04 ms** |
| `bulk insert 100` | Plaintext | 1 | 14 | **39** | **2.79×** | 38.33 → **25.80 ms** | 692.14 → **27.62 ms** |
| `bulk insert 100` | Plaintext | 8 | 42 | **86** | **2.05×** | 279.41 → **150.68 ms** | 359.26 → **191.28 ms** |
| `bulk insert 100` | Plaintext | 32 | 59 | **132** | **2.24×** | 71.64 → **8.40 ms** | 1,175.09 → **961.46 ms** |
| `bulk insert 100` | TLS | 1 | 12 | **38** | **3.17×** | 33.78 → **26.19 ms** | 1,632.80 → **31.61 ms** |
| `bulk insert 100` | TLS | 8 | 47 | **85** | **1.81×** | 225.03 → **117.70 ms** | 251.86 → **189.00 ms** |
| `bulk insert 100` | TLS | 32 | 76 | **130** | **1.71×** | 32.85 → **7.69 ms** | 913.88 → **611.19 ms** |

Concurrent `insert one` throughput increases **1.97×–3.22×** out of the box
with p99 dropping from `138–141 ms` to `34–35 ms` at 32 clients, and
`bulk insert 100` increases **1.71×–3.17×** across 1–32 clients (up to 13,200
docs/s at 32 clients).

### Raw-BSON vector scan, batched HNSW hydration, and SIMD similarity

Zero-copy live record slicing, single-pass raw-BSON vector validation and
scoring with snapshot-consistent top-k hydration (`scan_vectors_and_hydrate`),
batched HNSW candidate loading (`get_vectors_by_ids`), raw vector iteration for
graph builds (`for_each_vector_raw`), and 4-way unrolled single-pass similarity
scoring improved **15 of 15** cells in `kimmy-vector` (384-d cosine, `k = 10`):

| Vectors | Exact (`0.69.2` → `0.70.0`) | Exact speedup | HNSW (`0.69.2` → `0.70.0`) | HNSW speedup | Build (`0.69.2` → `0.70.0`) | Build speedup |
|---:|---:|---:|---:|---:|---:|---:|
| 250 | 8.17 → **0.812 ms** | **10.1×** | 1.93 → **0.812 ms** | **2.38×** | 78.5 → **65.3 ms** | **1.20×** |
| 500 | 19.23 → **1.539 ms** | **12.5×** | 1.94 → **0.949 ms** | **2.05×** | 236.0 → **200.8 ms** | **1.18×** |
| 1,000 | 34.54 → **3.227 ms** | **10.7×** | 2.28 → **1.275 ms** | **1.79×** | 813.0 → **599.5 ms** | **1.36×** |
| 2,000 | 74.61 → **6.270 ms** | **11.9×** | 2.69 → **1.847 ms** | **1.46×** | 2,765.8 → **1,978.9 ms** | **1.40×** |
| 4,000 | 152.57 → **12.423 ms** | **12.3×** | 3.50 → **2.551 ms** | **1.37×** | 8,434.8 → **6,326.2 ms** | **1.33×** |

Exact scan cost dropped from `~35–38 µs` per vector to **`~3.1 µs` per vector**.
At 250 vectors, exact scan now matches HNSW (`0.812 ms` each); from 500 vectors
up, HNSW remains faster (`0.95 ms` vs `1.54 ms` at 500; `2.55 ms` vs `12.42 ms`
at 4,000), keeping `MIN_VECTORS_FOR_INDEX = 500` well-placed.

### Writer fairness under competing 500-document bulk ingest

Controlled single-node measurement: one foreground client sends sequential
single-document `POST /docs` requests for 5 s, both alone (`control`) and while
a second client fires continuous 500-document `POST /bulk` batches to another
collection (`under_bulk_500`). Run on both NVMe ext4 and `tmpfs` (which
isolates writer-gate scheduling from disk fsync cost):

| Backing | Durability | Cell | `0.69.2` req/s | `0.70.0` req/s | Throughput | p50 (`0.69.2` → `0.70.0`) | p99 (`0.69.2` → `0.70.0`) |
|---|---|---|---:|---:|---:|---:|---:|
| NVMe ext4 | `durable` | `control` | 169.1 | **180.4** | 1.07× | 5.01 → 5.37 ms | 23.22 → **7.86 ms** |
| NVMe ext4 | `durable` | `under_bulk_500` | 6.5 | **25.1** | **3.87×** | 158.32 → **44.91 ms** (−71.6%) | 266.83 → **82.00 ms** (−69.3%) |
| NVMe ext4 | `coalesced` (5 ms) | `control` | 62.7 | **179.1** | **2.86×** | 15.06 → **5.26 ms** (−65.1%) | 38.15 → **9.47 ms** (−75.2%) |
| NVMe ext4 | `coalesced` (5 ms) | `under_bulk_500` | 9.9 | **33.6** | **3.41×** | 139.44 → **7.89 ms** (**−94.3%**) | 429.64 → **72.64 ms** (**−83.1%**) |
| `tmpfs` | `durable` | `control` | 633.4 | 587.4 | 0.93× | 1.55 → 1.68 ms | 1.94 → 1.95 ms |
| `tmpfs` | `durable` | `under_bulk_500` | 55.5 | **59.6** | 1.07× | 1.88 → 1.77 ms | 75.27 → **68.89 ms** |
| `tmpfs` | `coalesced` (5 ms) | `control` | 146.9 | **603.1** | **4.10×** | 6.81 → **1.73 ms** (−74.5%) | 7.19 → **2.03 ms** (−71.8%) |
| `tmpfs` | `coalesced` (5 ms) | `under_bulk_500` | 27.0 | **61.2** | **2.27×** | 49.25 → **2.43 ms** (**−95.1%**) | 76.35 → **66.18 ms** (−13.3%) |

Three conclusions fall out:

- **Solo parity holds on both media.** Under `control`, `0.70.0` `coalesced`
  matches `durable` on NVMe (`179.1` vs `180.4 req/s`, p50 `5.26` vs `5.37 ms`)
  and `tmpfs` (`603.1` vs `587.4 req/s`, p50 `1.73` vs `1.68 ms`).
- **Competing foreground writes recover dramatically on NVMe.** Under
  continuous 500-document bulk load, NVMe `coalesced` foreground throughput
  rose **3.41×** (`9.9 → 33.6 req/s`), p50 dropped **−94.3%** (`139.44 → 7.89
  ms`), and p99 dropped **−83.1%** (`429.64 → 72.64 ms`), while the competing
  bulk stream simultaneously rose from 25 batches (12,500 docs) to 69 batches
  (34,500 docs) in the same 5 s window (`245` commits in `171` fsyncs).
- **The residual `~66–73 ms` p99 is the atomic bulk transaction hold.** On
  both `tmpfs` (`66.2 ms` foreground p99 vs `65.5 ms` bulk p50) and NVMe
  (`72.6 ms` foreground p99 vs `74.2 ms` bulk p50), a single-document write
  that arrives just after a 500-document `POST /bulk` acquires redb's single
  writer waits for that atomic batch transaction to finish.

### Non-regression summary

Paths not targeted by `0.70.0` remained stable or improved on the same host:

| Workload | `0.69.2` | `0.70.0` | Notes |
|---|---:|---:|---|
| HTTP point read by `_id` (1 / 8 / 32 clients, plaintext) | 2,945 / 15,480 / 28,643 req/s | **7,581 / 28,318 / 49,723 req/s** | TLS: 6,001 / 20,045 / 36,537 → **7,061 / 24,715 / 43,773 req/s** |
| HTTP `find`, page of 100 (1 / 8 / 32 clients, plaintext) | 501 / 3,637 / 5,331 req/s | **583 / 5,270 / 6,951 req/s** | TLS: 518 / 4,316 / 6,180 → **534 / 4,909 / 6,853 req/s** |
| Engine `find_10k/indexed` (1 / 100 / 1,000 / 5,000) | 5.84 µs / 115.5 µs / 1.102 ms / 7.02 ms | **5.76 µs / 113.8 µs / 1.098 ms / 5.27 ms** | `find_10k_concurrent/indexed/1000x8`: 5.44 → **4.67 ms**; scans flat at 8.05–8.17 ms |
| Engine `insert/secondary_indexes` (0 / 1 / 2 indexes) | 5.35 / 3.78 / 3.64 ms | **3.77 / 3.80 / 3.87 ms** | Secondary indexes remain flat within noise |
| Engine `bulk/batch_size` (100 / 1,000 docs) | 10.07 / 46.09 ms | **9.73 / 32.45 ms** | `bulk/1000` at 30.8k docs/s; `put_vectors/chunks/{1,4,32}`: 7.17 / 12.06 / 17.41 → **5.55 / 6.37 / 14.39 ms** |

---

## 0.71.0 performance baseline

Before-and-after measurements comparing `0.70.0` against `0.71.0` on the same
machine with identical fixtures, covering local insert fast paths and
multi-writer single-transaction group commit
([ADR-295](decisions.md#adr-295--local-insert-fast-path-bulkwritetables--fresh-field-compact-encoder-and-multi-writer-single-transaction-group-commit-writecombiner),
alongside `0.70.1`'s inline durable flush for solo and wave-tail commits),
direct JSON streaming and bounded scan concurrency for `find`
([ADR-293](decisions.md#adr-293--bounded-inline-covered-exact-key-find-fast-path-zero-copy-raw-bson-json-streaming-and-bounded-walk_permits-for-general-scans)),
and the vector fast path with 8-lane SIMD similarity, zero-copy in-RAM HNSW
re-scoring, and bounded parallel HNSW build
([ADR-294](decisions.md#adr-294--vector-fast-path-generation-pinned-packed-f32-cache-zero-copy-in-ram-hnsw-re-scoring-bounded-parallel-build-and-bulk-byo-vector-ingest)).

| | |
|---|---|
| Machine | Linux, AMD Ryzen 7 PRO 4750U (8C/16T), NVMe ext4, `cargo bench` release profile |
| Date | 2026-12-22 |
| Comparison | `0.70.0` baseline vs `0.71.0` (`b9192a95`), run sequentially on the same quiet NVMe host |
| Suites | `kimmy-storage` (`concurrent_writes`, `field_policy_cost`, `query_path`, `write_path`), `kimmy-vector` (`vector_index`, 384-d cosine, `k = 10`), and `kimmyd` (`http`, 10,000 docs, 2 s/cell after 200 warm-up requests, default `coalesced` durability) |

### HTTP writes (`insert one` and `bulk insert 100`)

Single-pass fresh `Field` encoding, `BulkWriteTables` table reuse, and
`WriteCombiner` single-transaction group commit (ADR-295) combine concurrent
local writes into one redb transaction and one fsync per wave:

| Scenario | Transport | Clients | `0.70.0` req/s | `0.71.0` req/s | Ratio | p50 (`0.70.0` → `0.71.0`) | p99 (`0.70.0` → `0.71.0`) |
|---|---|---:|---:|---:|---:|---:|---:|
| `insert one` | Plaintext | 1 | 188 | **199** | 1.06× | 5.17 → **4.96 ms** | 7.37 → **7.02 ms** |
| `insert one` | Plaintext | 8 | 879 | **921** | 1.05× | 10.48 → **10.22 ms** | 16.89 → **15.14 ms** |
| `insert one` | Plaintext | 32 | 2,081 | **3,426** | **1.65×** | 23.93 → **11.89 ms** | 34.87 → **14.17 ms** |
| `insert one` | TLS | 1 | 185 | **190** | 1.03× | 5.28 → **5.14 ms** | 8.58 → **7.04 ms** |
| `insert one` | TLS | 8 | 866 | **925** | 1.07× | 10.61 → **10.13 ms** | 18.85 → **14.41 ms** |
| `insert one` | TLS | 32 | 2,061 | **3,344** | **1.62×** | 24.05 → **12.06 ms** | 34.04 → **17.03 ms** |
| `bulk insert 100` | Plaintext | 1 | 39 | **89** | **2.28×** | 25.80 → **10.67 ms** | 27.62 → **12.76 ms** |
| `bulk insert 100` | Plaintext | 8 | 86 | **279** | **3.24×** | 150.68 → **38.25 ms** | 191.28 → **49.37 ms** |
| `bulk insert 100` | Plaintext | 32 | 132 | **511** | **3.87×** | 8.40 → 8.70 ms | 961.46 → **172.86 ms** |
| `bulk insert 100` | TLS | 1 | 38 | **85** | **2.24×** | 26.19 → **10.97 ms** | 31.61 → **14.29 ms** |
| `bulk insert 100` | TLS | 8 | 85 | **275** | **3.24×** | 117.70 → **37.61 ms** | 189.00 → **51.75 ms** |
| `bulk insert 100` | TLS | 32 | 130 | **510** | **3.92×** | 7.69 → 8.63 ms | 611.19 → **177.07 ms** |

At 32 clients, `insert one` rises **1.62×–1.65×** (`3,344–3,426 req/s`) while
halving both p50 (`24 ms → 12 ms`) and p99 (`34–35 ms → 14–17 ms`). `bulk
insert 100` rises **2.24×–3.92×** across every concurrency level, reaching
**51,100 docs/s** plaintext (**51,000 docs/s** TLS) at 32 clients with p99
dropping **−71.0% to −82.0%**.

### HTTP reads (`find` page of 100, `point read`, and `count`)

The `http` harness runs `find, page of 100` with an unindexed range predicate
(`{"qty": {"$gte": 0}}`, `limit: 100`), exercising ADR-293's direct `DocJson`
response streaming, `walk_permits`, and lock-free `Engine::halted()` fast path
(bounded exact-key indexed queries additionally take the inline zero-copy
`RawDocJson` fast path without `block_in_place`):

| Scenario | Transport | Clients | `0.70.0` req/s | `0.71.0` req/s | Ratio | `0.71.0` p50 / p99 |
|---|---|---:|---:|---:|---:|---:|
| `find`, page of 100 | Plaintext | 1 | 583 | **763** | **1.31×** | 1.29 / 1.44 ms |
| `find`, page of 100 | Plaintext | 8 | 5,270 | **7,588** | **1.44×** | 1.00 / 1.85 ms |
| `find`, page of 100 | Plaintext | 32 | 6,951 | **10,416** | **1.50×** | 2.92 / 6.32 ms |
| `find`, page of 100 | TLS | 1 | 534 | **750** | **1.40×** | 1.38 / 1.61 ms |
| `find`, page of 100 | TLS | 8 | 4,909 | **6,884** | **1.40×** | 1.11 / 1.95 ms |
| `find`, page of 100 | TLS | 32 | 6,853 | **9,831** | **1.43×** | 3.08 / 6.66 ms |
| `point read` | Plaintext | 1 / 8 / 32 | 7,581 / 28,318 / 49,723 | 7,840 / 24,992 / 42,131 | 1.03× / 0.88× / 0.85× | 0.10–0.72 / 0.40–1.60 ms |
| `point read` | TLS | 1 / 8 / 32 | 7,061 / 24,715 / 43,773 | 6,527 / 22,401 / 38,440 | 0.92× / 0.91× / 0.88× | 0.11–0.77 / 0.40–1.73 ms |
| `count`, whole collection | Plaintext | 1 / 8 / 32 | 5,598 / 34,170 / 56,875 | 8,374 / 29,421 / 49,569 | 1.50× / 0.86× / 0.87× | 0.09–0.60 / 0.30–1.42 ms |
| `count`, whole collection | TLS | 1 / 8 / 32 | 6,414 / 30,409 / 50,256 | 6,082 / 27,800 / 45,374 | 0.95× / 0.91× / 0.90× | 0.13–0.66 / 0.36–1.49 ms |

`find, page of 100` gains **1.31×–1.50×** across all plaintext and TLS cells
(breaking 10,400 req/s plaintext at 32 clients). Single-client `point read`
and whole-collection `count` improve (`7,840` and `8,374 req/s` plaintext),
while 8- and 32-client shared-host loopback read cells sit within normal
run-to-run scheduling variance (p99 `<= 1.73 ms`).

### Storage engine (`kimmy-storage`, Criterion medians)

**Concurrent writers (`concurrent_writes`, 10 inserts per writer per iteration):**

| Writers | `0.70.0` `coalesced` | `0.71.0` `coalesced` | Speedup | `0.71.0` `durable` |
|---:|---:|---:|---:|---:|
| 1 | 72.39 ms (138.1 elem/s) | **37.11 ms (269.5 elem/s)** | **1.95×** | 37.73 ms (265.0 elem/s) |
| 2 | 115.56 ms (173.1 elem/s) | **40.34 ms (495.8 elem/s)** | **2.86×** | 79.88 ms (250.4 elem/s) |
| 4 | 55.11 ms (725.9 elem/s) | 67.47 ms (592.9 elem/s) | 0.82× | 160.05 ms (249.9 elem/s) |
| 8 | 70.05 ms (1,142.0 elem/s) | **53.76 ms (1,488.1 elem/s)** | **1.30×** | 320.31 ms (249.8 elem/s) |
| 16 | 97.98 ms (1,633.0 elem/s) | **56.36 ms (2,838.8 elem/s)** | **1.74×** | 639.49 ms (250.2 elem/s) |

Inline `Durability::Immediate` closes the bare-storage solo gap completely
(`37.11 ms` coalesced vs `37.73 ms` durable, **1.95×** over `0.70.0`), and
`WriteCombiner` pushes 16 concurrent writers to **2,839 elem/s** (**1.74×**
over `0.70.0`, **11.3×** over `durable`).

**`write_path` and `query_path` (Criterion medians):**

| Benchmark | `0.70.0` | `0.71.0` | Ratio | Notes |
|---|---:|---:|---:|---|
| `bulk/batch_size/1` / `10` | 7.37 / 9.25 ms | **3.83 / 4.98 ms** | **1.92× / 1.86×** | `BulkWriteTables` + single-pass `Field` insert |
| `bulk/batch_size/100` / `1000` | 9.89 / 32.44 ms | 14.38 / 52.46 ms | 0.69× / 0.62× | Durable fsync / file-growth variance on single growing DB; `bulk_new/trial_{1,2}` ran at **13.46 / 13.35 ms** (73.9k docs/s, 5.7×–5.9× vs `0.70.0`) |
| `insert/secondary_indexes/{0,1,2}` | 3.84 / 3.83 / 3.94 ms | 3.89 / 3.88 / 3.92 ms | 0.99×–1.00× | Flat within fsync noise |
| `put_vectors/chunks/{1,4,32}` | 5.36 / 6.46 / 13.38 ms | **5.28 / 6.34 / 12.37 ms** | 1.02×–1.08× | Slightly faster across all chunk counts |
| `count_10k/live_count` | 0.486 µs | 0.494 µs | 0.99× | Flat O(1) read |
| `count_10k/covered/{1,100,1000,5000}` | 3.76 / 9.45 / 62.60 / 297.23 µs | **3.72 / 8.84 / 55.54 / 262.53 µs** | **1.01×–1.13×** | Faster across all selectivities |
| `find_10k/indexed/{1,100,1000,5000}` | 5.76 / 113.48 / 1,111.43 / 5,280.73 µs | **5.68 / 111.90 / 1,098.49** / 5,310.47 µs | 0.99×–1.01× | `find_10k_concurrent/indexed/1000x8`: 4.66 → **4.53 ms**; scans 8.06–8.09 → **7.71–7.97 ms** |

### Vector search and HNSW build (`kimmy-vector`, 384-d cosine, `k = 10`)

Zero-copy in-RAM HNSW candidate re-scoring (`point.get_v()`), right-sized `ef`,
8-lane SIMD similarity, lightweight raw-BSON `HydratedVectorHit` hydration, and
bounded parallel HNSW build (`>= 500` vectors, up to 4 threads) accelerated
every approximate search and parallel build cell (Criterion medians):

| Vectors | Exact cold (`0.70.0` → `0.71.0`) | Exact speedup | HNSW (`0.70.0` → `0.71.0`) | HNSW speedup | Build (`0.70.0` → `0.71.0`) | Build speedup |
|---:|---:|---:|---:|---:|---:|---:|
| 250 | 0.814 → **0.671 ms** | **1.21×** | 0.819 → **0.161 ms** | **5.08×** | 65.70 → 67.01 ms | 0.98× |
| 500 | 1.535 → **1.355 ms** | **1.13×** | 0.955 → **0.275 ms** | **3.47×** | 200.83 → **127.41 ms** | **1.58×** |
| 1,000 | 3.226 → **3.033 ms** | **1.06×** | 1.282 → **0.452 ms** | **2.84×** | 598.56 → **250.35 ms** | **2.39×** |
| 2,000 | 6.289 → **6.137 ms** | **1.02×** | 1.851 → **0.752 ms** | **2.46×** | 1,977.51 → **667.67 ms** | **2.96×** |
| 4,000 | 12.416 → **12.294 ms** | **1.01×** | 2.559 → **1.153 ms** | **2.22×** | 6,326.37 → **1,865.57 ms** | **3.39×** |

HNSW search now runs in **0.161–1.153 ms** (**2.22×–5.08×** faster than
`0.70.0`, and **4.2×–10.7×** faster than cold exact scans), while parallel HNSW
builds drop from **6.33 s to 1.87 s** at 4,000 vectors (**3.39×**; 250 vectors
stays sequential below `PARALLEL_BUILD_MIN_VECTORS = 500`). Note that the
`vector_search/exact/*` Criterion cells invoke `vector_search()` directly
against storage without `IndexCache`, so they measure the cold raw-BSON +
8-lane SIMD scan; warm unfiltered exact queries served through `IndexCache`
additionally hit the generation-pinned `PackedVectors` cache.

`scripts/bench-baseline.json` was refreshed from this run across all 102
Criterion benchmarks (including the 24 `field_policy_cost` cells alongside the
78 `0.70.0` entries).

---

## 0.72.0 performance baseline

Before-and-after measurements comparing `0.71.0` against `0.72.0` on the same
machine with identical fixtures, covering the verified JWT token TTL cache and
single-snapshot raw-BSON point-read fast path
([ADR-296](decisions.md#adr-296--verified-jwt-token-ttl-cache-and-single-snapshot-raw-bson-point-read-fast-path)),
persistent pooled peer streams for replication
([ADR-297](decisions.md#adr-297--persistent-pooled-peer-streams-for-replication-push_notify-and-sync_pull)),
the calibrated dimension-aware exact-vs-HNSW crossover (`min_vectors_for`) and
snapshot-compatible 8-lane SIMD HNSW distances with `ef >= 200`
([ADR-298](decisions.md#adr-298--calibrated-exact-vs-hnsw-crossover-min_vectors_for-snapshot-compatible-simd-hnsw-distances-and-search-path-tuning)),
and wave-wide sorted `CursorMut` bulk-splicing, off-lock `Field` compact
templates, async combiner follower waits, EWMA wave cap, and the `vectors/bulk`
fast path
([ADR-299](decisions.md#adr-299--single-node-bulk-write-optimization-wave-wide-sorted-cursormut-bulk-splicing-off-lock-field-compact-templates-async-combiner-follower-wait-ewma-hold-budgeted-wave-cap-and-vectorsbulk-fast-path)).

| | |
|---|---|
| Machine | Linux, AMD Ryzen 7 PRO 4750U (8C/16T), NVMe ext4, `cargo bench` release profile |
| Date | 2026-12-23 |
| Comparison | `0.71.0` (`850932ae`) vs `0.72.0` (`c86c0651`), run sequentially on the same quiet NVMe host |
| Suites | `kimmy-storage` (`concurrent_writes`, `field_policy_cost`, `query_path`, `write_path`), `kimmy-vector` (`vector_index`, 384-d cosine, `k = 10`, including the 5 new `exact_packed` cells), and `kimmyd` (`http`, 10,000 docs, 2 s/cell after 200 warm-up requests, default `coalesced` durability) |

### HTTP reads (`point read`, `find` page of 100, and `count`)

The bounded verified JWT token TTL cache and single-snapshot raw-BSON
point-read fast path (ADR-296) lift concurrent HTTP read throughput across
every multi-client cell and push TLS single-client `point read` to `9,555 req/s`:

| Scenario | Transport | Clients | `0.71.0` req/s | `0.72.0` req/s | Ratio | `0.72.0` p50 / p99 |
|---|---|---:|---:|---:|---:|---:|
| `point read` | Plaintext | 1 | 7,840 | 6,963 | 0.89× | 0.16 / 0.31 ms |
| `point read` | Plaintext | 8 | 24,992 | **39,640** | **1.59×** | 0.19 / 0.42 ms |
| `point read` | Plaintext | 32 | 42,131 | **70,150** | **1.67×** | 0.42 / 1.04 ms |
| `point read` | TLS | 1 | 6,527 | **9,555** | **1.46×** | 0.08 / 0.32 ms |
| `point read` | TLS | 8 | 22,401 | **35,759** | **1.60×** | 0.20 / 0.44 ms |
| `point read` | TLS | 32 | 38,440 | **62,167** | **1.62×** | 0.47 / 1.14 ms |
| `find`, page of 100 | Plaintext | 1 / 8 / 32 | 763 / 7,588 / 10,416 | **799 / 8,478 / 12,044** | **1.05× / 1.12× / 1.16×** | 1.27–2.51 / 1.44–5.45 ms |
| `find`, page of 100 | TLS | 1 / 8 / 32 | 750 / 6,884 / 9,831 | **809 / 7,931 / 11,303** | **1.08× / 1.15× / 1.15×** | 1.31–2.69 / 1.46–5.75 ms |
| `count`, whole collection | Plaintext | 1 / 8 / 32 | 8,374 / 29,421 / 49,569 | 7,456 / **37,760 / 61,516** | 0.89× / **1.28× / 1.24×** | 0.16–0.48 / 0.29–1.18 ms |
| `count`, whole collection | TLS | 1 / 8 / 32 | 6,082 / 27,800 / 45,374 | 5,052 / **34,129 / 55,909** | 0.83× / **1.23× / 1.23×** | 0.20–0.53 / 0.35–1.27 ms |

At 32 clients, `point read` reaches **70,150 req/s** plaintext (**1.67×**, p99
`1.04 ms`) and **62,167 req/s** TLS (**1.62×**, p99 `1.14 ms`), `find, page of
100` reaches **12,044 req/s** plaintext / **11,303 req/s** TLS (**1.15×–1.16×**),
and whole-collection `count` reaches **61,516 req/s** plaintext / **55,909 req/s**
TLS (**1.23×–1.24×**).

### HTTP writes (`insert one` and `bulk insert 100`)

Wave-wide sorted `CursorMut::insert_before` bulk-splicing, off-lock `Field`
compact templates (`PreparedFreshTemplate`), async combiner follower waits, and
the EWMA hold-budgeted wave cap (ADR-299) accelerate every `bulk insert 100`
cell while holding `insert one` flat-to-faster:

| Scenario | Transport | Clients | `0.71.0` req/s | `0.72.0` req/s | Ratio | p50 (`0.71.0` → `0.72.0`) | p99 (`0.71.0` → `0.72.0`) |
|---|---|---:|---:|---:|---:|---:|---:|
| `insert one` | Plaintext | 1 | 199 | **201** | 1.01× | 4.96 → **4.91 ms** | 7.02 → **6.61 ms** |
| `insert one` | Plaintext | 8 | 921 | 916 | 0.99× | 10.22 → 10.46 ms | 15.14 → **13.44 ms** |
| `insert one` | Plaintext | 32 | 3,426 | **3,450** | 1.01× | 11.89 → **11.84 ms** | 14.17 → 14.65 ms |
| `insert one` | TLS | 1 | 190 | **196** | 1.03× | 5.14 → **4.97 ms** | 7.04 → 9.00 ms |
| `insert one` | TLS | 8 | 925 | 916 | 0.99× | 10.13 → 10.34 ms | 14.41 → **12.66 ms** |
| `insert one` | TLS | 32 | 3,344 | **3,437** | 1.03× | 12.06 → **11.88 ms** | 17.03 → **14.19 ms** |
| `bulk insert 100` | Plaintext | 1 | 89 | **99** | **1.11×** | 10.67 → **9.32 ms** | 12.76 → **11.42 ms** |
| `bulk insert 100` | Plaintext | 8 | 279 | **354** | **1.27×** | 38.25 → **27.32 ms** | 49.37 → **35.61 ms** |
| `bulk insert 100` | Plaintext | 32 | 511 | **707** | **1.38×** | 8.70 → 47.29 ms | 172.86 → **112.86 ms** |
| `bulk insert 100` | TLS | 1 | 85 | **98** | **1.15×** | 10.97 → **9.39 ms** | 14.29 → **13.64 ms** |
| `bulk insert 100` | TLS | 8 | 275 | **352** | **1.28×** | 37.61 → **27.85 ms** | 51.75 → **34.44 ms** |
| `bulk insert 100` | TLS | 32 | 510 | **580** | **1.14×** | 8.63 → **8.16 ms** | 177.07 → 263.89 ms |

Plaintext `bulk insert 100` reaches **70,700 docs/s** at 32 clients (**+38.4%**
over `0.71.0`'s 51,100 docs/s) with p99 dropping **−34.7%** (`172.86 →
112.86 ms`), while 8-client bulk insert improves **1.27×–1.28×** across both
plaintext and TLS (`352–354 req/s`, p99 `−27.9%` to `−33.4%`).

### Storage engine (`kimmy-storage`, Criterion medians)

**Concurrent writers (`concurrent_writes`, 10 inserts per writer per iteration):**

| Writers | `0.71.0` `coalesced` | `0.72.0` `coalesced` | Ratio | `0.72.0` `durable` |
|---:|---:|---:|---:|---:|
| 1 | 37.11 ms (269.5 elem/s) | 38.72 ms (258.2 elem/s) | 0.96× | 38.89 ms (257.1 elem/s) |
| 2 | 40.34 ms (495.8 elem/s) | 74.60 ms (268.1 elem/s) | 0.54× | 81.03 ms (246.8 elem/s) |
| 4 | 67.47 ms (592.9 elem/s) | 81.60 ms (490.2 elem/s) | 0.83× | 162.92 ms (245.5 elem/s) |
| 8 | 53.76 ms (1,488.1 elem/s) | **49.60 ms (1,612.9 elem/s)** | **1.08×** | 323.91 ms (247.0 elem/s) |
| 16 | 56.36 ms (2,838.8 elem/s) | 57.65 ms (2,775.1 elem/s) | 0.98× | 643.67 ms (248.6 elem/s) |

**`write_path` and `query_path` (Criterion medians):**

| Benchmark | `0.71.0` | `0.72.0` | Ratio | Notes |
|---|---:|---:|---:|---|
| `bulk/batch_size/1` / `10` | 3.83 / 4.98 ms | **3.69** / 5.10 ms | **1.04×** / 0.98× | Solo single-doc bulk slightly faster |
| `bulk_new/trial_{1,4,5}` | 13.46 / 49.45 / 58.85 ms | **11.38 / 10.96 / 11.42 ms** | **1.18×–5.16×** | Steady-state 1,000-doc batches reach **87.6k–91.3k docs/s** (vs 73.9k in `0.71.0`); `trial_{2,3}` hit NVMe file-growth spikes at 46.95 / 45.22 ms |
| `insert/secondary_indexes/{0,1,2}` | 3.89 / 3.88 / 3.92 ms | **3.79 / 3.77 / 3.82 ms** | **1.02×–1.03×** | Consistent slight gain across index counts |
| `count_10k/live_count` | 0.494 µs | **0.485 µs** | **1.02×** | Flat O(1) read |
| `count_10k/covered/{1,100,1000,5000}` | 3.72 / 8.84 / 55.54 / 262.53 µs | **3.71 / 8.74** / 55.56 / 266.38 µs | 0.99×–1.01× | Flat within noise |
| `find_10k/indexed/{1,100,1000,5000}` | 5.68 / 111.90 / 1,098.49 / 5,310.47 µs | 5.75 / 114.27 / 1,106.10 / 5,375.17 µs | 0.98×–0.99× | `find_10k_concurrent/indexed/1000x8`: 4.53 → 4.57 ms |

### Vector search, warm packed exact crossover, and SIMD HNSW (`kimmy-vector`, 384-d cosine, `k = 10`)

ADR-298 adds 5 new `vector_search/exact_packed/*` Criterion cells measuring the
warm `PackedVectors` cache directly, switches `hnsw_rs` distance scoring to
snapshot-compatible 8-lane SIMD `DistCosine` / `DistL2`, raises the HNSW beam
floor to `MIN_EF_SEARCH_WALK = 200` (lifting 10k isotropic 384-d Recall@10 from
`0.760` to `0.918` and latent-24D Recall@10 to `0.999`), and calibrates the
exact-vs-HNSW crossover to `min_vectors_for(dim)` (`10,000` at 384-d, `8,000`
at 768-d, `6,000` at 1024-d, `4,000` at 1536-d, `2,000` at 3072-d):

| Vectors | Exact cold (`0.71.0` → `0.72.0`) | Exact packed (`0.72.0`) | HNSW (`0.71.0` `ef=50` → `0.72.0` `ef=200`) | Build (`0.71.0` → `0.72.0`) | Build speedup |
|---:|---:|---:|---:|---:|---:|
| 250 | 0.671 → **0.585 ms** (1.15×) | **0.024 ms** (24.3 µs) | 0.161 → **0.105 ms** (**1.54×**) | 67.01 → **27.93 ms** | **2.40×** |
| 500 | 1.355 → **1.211 ms** (1.12×) | **0.036 ms** (36.0 µs) | 0.275 → **0.173 ms** (**1.59×**) | 127.41 → **83.68 ms** | **1.52×** |
| 1,000 | 3.033 → **2.790 ms** (1.09×) | **0.056 ms** (56.1 µs) | 0.452 → **0.353 ms** (**1.28×**) | 250.35 → **153.19 ms** | **1.63×** |
| 2,000 | 6.137 → **5.581 ms** (1.10×) | **0.120 ms** (120.1 µs) | 0.752 → 0.809 ms (0.93×) | 667.67 → **375.83 ms** | **1.78×** |
| 4,000 | 12.294 → **11.082 ms** (1.11×) | **0.437 ms** (437.1 µs) | 1.153 → 1.308 ms (0.88×) | 1,865.57 → **1,110.51 ms** | **1.68×** |

At 4,000 × 384-d vectors, warm `exact_packed` delivers **100% recall** in
**0.437 ms** with zero graph build cost — **2.99× faster than HNSW** (`1.308 ms`)
and **25.4× faster than a cold raw-BSON scan** (`11.082 ms`) — which is why
`min_vectors_for(384)` keeps corpora below `10,000` vectors on the packed exact
path. Above the crossover, 8-lane SIMD HNSW cuts build time **1.52×–2.40×**
(`1.87 s → 1.11 s` at 4,000 vectors) and absorbs the `4×` wider `ef = 200`
search beam while staying **1.28×–1.59× faster** at 250–1,000 vectors and within
`1.08×–1.13×` at 2,000–4,000 vectors.

### 3-node replication convergence (ADR-297)

With persistent pooled peer streams for both `push_notify` and `sync_pull`
(ADR-297, eliminating per-hop TCP + TLS 1.3 + HMAC handshakes after warm-up),
release-build 3-node loopback spaced write convergence (TLS 1.3 + HMAC,
converging to both peers) measures **`4.11 ms` total p50**
(**`3.57 ms` post-commit p50**, **`4.51 ms` post-commit p95**), with **0**
additional TLS handshakes and **0** serve failures after initial pool warm-up.

`scripts/bench-baseline.json` was refreshed from this run across all 107
Criterion benchmarks (the 102 `0.71.0` entries plus the 5 new
`vector_search/exact_packed/*` cells).

---

## 0.73.0 performance baseline

Before-and-after measurements comparing `0.72.0` against `0.73.0` on the same
machine with identical fixtures, covering the collection lookup from memory
([ADR-300](decisions.md#adr-300--a-collection-is-found-by-its-id-from-memory-and-background-workers-are-told-which-collections-concern-them)),
the shared commit of replaces, deletes and one-document updates
([ADR-301](decisions.md#adr-301--replaces-deletes-and-one-document-updates-share-a-transaction-with-the-writes-waiting-beside-them)),
the open tables of a replicated run
([ADR-302](decisions.md#adr-302--a-replicated-run-keeps-its-tables-open-from-one-entry-to-the-next)),
and the earlier view of a replicated document
([ADR-303](decisions.md#adr-303--a-peer-shows-a-replicated-document-before-it-flushes-it-and-no-stream-webhook-or-cursor-sees-it-until-then)).

| | |
|---|---|
| Machine | Linux, AMD Ryzen 7 PRO 4750U (8C/16T), NVMe ext4 under disk encryption, `schedutil` CPU governor, `cargo bench` release profile |
| Date | 2026-12-24 and 2026-12-25 |
| Comparison | `0.72.0` (`dd0eb705`) vs `0.73.0` (`26ea25e2`), on the same quiet host, in alternating runs except for the full Criterion suites, which ran once each. Both were driven by the `0.73.0` harnesses |
| Suites | `kimmyd` (`http`, 10,000 docs, 2 to 6 s/cell after 200 warm-up requests, default `coalesced` durability), `kimmy-storage` (`concurrent_writes`, `field_policy_cost`, `query_path`, `write_path`) and, for the baseline, `kimmy-vector` (`vector_index`) |

The harness of the `0.72.0` section used the same ids again from one cell to the
next and counted the inserts that were refused for it, so its write figures at 8
and 32 clients are too high. This one never inserts an id twice or replaces a
document with the body it has, and counts only what succeeded. Compare the
columns here with each other, and not with that section.

### HTTP writes

At 32 clients each figure is the median of three runs; at 1 and 8 clients it is
one run.

| Scenario | Transport | Clients | `0.72.0` req/s | `0.73.0` req/s | Ratio |
|---|---|---:|---:|---:|---:|
| `replace one` | Plaintext | 1 / 8 / 32 | 173 / 598 / 998 | 179 / **851** / **1,717** | 1.03× / **1.42×** / **1.72×** |
| `replace one` | TLS | 1 / 8 / 32 | 177 / 599 / 1,006 | 171 / **826** / **1,681** | 0.97× / **1.38×** / **1.67×** |
| `replace one`, always the same document | Plaintext | 1 / 8 / 32 | 183 / 613 / 1,020 | 187 / **862** / **1,797** | 1.02× / **1.41×** / **1.76×** |
| `replace one`, always the same document | TLS | 1 / 8 / 32 | 214 / 603 / 1,026 | 180 / **867** / **1,740** | 0.84× / **1.44×** / **1.70×** |
| `delete one` | Plaintext | 1 / 8 / 32 | 206 / 768 / 1,375 | 208 / **1,202** / **2,900** | 1.01× / **1.57×** / **2.11×** |
| `delete one` | TLS | 1 / 8 / 32 | 202 / 758 / 1,369 | 198 / **1,151** / **2,855** | 0.98× / **1.52×** / **2.09×** |
| three point reads to one replace | Plaintext | 1 / 8 / 32 | 627 / 2,388 / 3,708 | 616 / **2,980** / **5,882** | 0.98× / **1.25×** / **1.59×** |
| `insert one` | Plaintext | 1 / 8 / 32 | 195 / 714 / 2,604 | 198 / 732 / 2,675 | 1.02× / 1.03× / 1.03× |
| `insert one` | TLS | 1 / 8 / 32 | 196 / 722 / 2,556 | 200 / 736 / 2,647 | 1.02× / 1.02× / 1.04× |
| `bulk insert 100` | Plaintext | 1 / 8 / 32 | 98 / 293 / 404 | 100 / 277 / 357 | 1.02× / 0.95× / **0.88×** |
| `bulk insert 100` | TLS | 1 / 8 / 32 | 95 / 295 / 400 | 97 / 269 / 359 | 1.02× / 0.91× / **0.90×** |

At 32 clients, plaintext, the p99 of `replace one` falls from 42–44 ms to 22–26 ms and that
of `delete one` from 34–39 ms to 12–15 ms.

Reads at 8 and 32 clients (`point read`, `find` and `count`) are within 5% of
`0.72.0`. At 1 client the harness gives a lower rate for `0.73.0` over plaintext
in each of three rounds (medians: `point read` 0.82×, `count` 0.74×, `find`
0.95×), and over TLS for `find` (0.92×), with no steady difference for the other
two. Why it does is not known. A direct comparison does not show it: both
versions running side by side over plaintext, and one client that asked them in
turns, in 12 slices of 1 s or 24 slices of 0.6 s each:

| 1 client | `0.72.0` req/s | `0.73.0` req/s | Node CPU per request, `0.72.0` → `0.73.0` |
|---|---:|---:|---:|
| `point read`, 12 slices | 12,552 | 12,857 | 51 → 51 µs |
| `find`, 24 slices | 831 | 869 | 1,177 → 1,128 µs |
| `count`, 12 slices | 10,622 | 9,554 | 75 → 82 µs |
| `count`, 24 slices | 9,924 | 10,491 | 79 → 77 µs |

### Bulk inserts, and a CPU that is kept awake

`bulk insert 100` is about 10% slower here at 32 clients, and 18% in one set of
runs; `insert one` is about 10% slower on a node with 200 collections. The
likely reason is the CPU and not the write path. `0.72.0` spends 3.6 cores on
the bulk load and `0.73.0` spends 2.2. The difference is what the background
workers did for collections that use neither vectors nor summaries, and on this
machine that work kept the CPU at a high clock and out of its deep sleep states.
Five set-ups in turns, three rounds, 32 clients, plaintext, req/s from the
lowest to the highest:

| | `bulk insert 100`, 2 collections | `bulk insert 100`, 200 collections | `insert one`, 200 collections |
|---|---:|---:|---:|
| `0.72.0` | 382 / 385 / 395 | 301 / 410 / 432 | 2,963 / 3,022 / 3,025 |
| `0.73.0` | 303 / 316 / 358 | 272 / 355 / 361 | 2,648 / 2,671 / 2,720 |
| `0.72.0`, both background workers turned off | 341 / 358 / 364 | 281 / 310 / 356 | 2,663 / 2,705 / 2,723 |
| `0.72.0` beside two processes that keep a CPU busy | 373 / 392 / 400 | 320 / 361 / 367 | 2,828 / 3,100 / 3,142 |
| `0.73.0` beside two processes that keep a CPU busy | 399 / 408 / 423 | 376 / 392 / 405 | 2,994 / 3,023 / 3,059 |

Without its background workers `0.72.0` is slower too: by 10% for `insert one`,
where `0.73.0` is 12% slower, and by 7% and 24% for the bulk loads, where
`0.73.0` is 18% and 13% slower. Beside the busy processes `0.73.0` is level with
`0.72.0` or ahead of it. Earlier runs are less clear: `0.73.0` beside the busy
processes gave 365 and 380 req/s with two collections, and two builds from
between the versions gave 335 to 370 although their workers still used the CPU.
So this probably explains much of the difference, but not certainly all of it.

In an earlier run the other writes gained as well beside the busy processes, on
both versions: `replace one` reached 1,942 and 2,056 req/s against 1,219 and
1,279, and `delete one` 3,328 and 3,569 against 1,633 and 1,764. A server whose
CPU governor is `performance` should be nearer to those figures; that was not
measured.

### A node that holds many collections

32 clients, one collection written to, median of six runs:

| Collections | Scenario | `0.72.0` req/s | `0.73.0` req/s | `0.72.0` cores | `0.73.0` cores | Cores in the 2 s after, `0.72.0` → `0.73.0` |
|---:|---|---:|---:|---:|---:|---:|
| 2 | `insert one` | 2,619 | 2,668 | 1.57 | **1.29** | 0.00 → 0.00 |
| 2 | `bulk insert 100` | 398 | 363 | 3.56 | **2.21** | 0.04 → 0.00 |
| 200 | `insert one` | 3,024 | 2,696 | 3.06 | **1.29** | 0.02 → 0.00 |
| 200 | `bulk insert 100` | 399 | 355 | 3.50 | **2.18** | 2.00 → 0.00 |

What a write costs no longer depends on how many collections the node holds,
and nothing is left to work off when the load ends. The rate itself is about a
tenth lower for bulk inserts, and for `insert one` at 200 collections, probably
for the reason given above.

### Three members

Three nodes on one host, their peer traffic over TLS as always; the median of
six runs with 300 spaced writes in each:

| A write readable on both peers | `0.72.0` p50 / p95 / p99 | `0.73.0` p50 / p95 / p99 |
|---|---:|---:|
| after its answer | 8.62 / 10.98 / 12.71 ms | **2.66 / 3.08 / 5.73 ms** |
| after the request was sent | 13.95 / 17.07 / 19.12 ms | **7.93 / 9.41 / 12.10 ms** |

A member that was killed, and started again 100,000 documents behind, held them
all after a median of 13.9 s with `0.72.0` (13.5 to 15.0 s) and of **10.9 s**
with `0.73.0` (10.4 to 12.7 s, and one run of 15.2 s), its start included.

### Storage engine (`kimmy-storage`, Criterion medians)

**A batch from a peer (`write_path`, 1,024 entries in one commit, 15 trials each):**

| Benchmark | `0.72.0` | `0.73.0` | Ratio |
|---|---:|---:|---:|
| `batch_new`, documents new to the node | 27.94 ms (36,650 entries/s) | **14.50 ms (70,620 entries/s)** | **1.93×** |
| `batch_update`, replacements | 30.58 ms (33,480 entries/s) | **16.74 ms (61,150 entries/s)** | **1.83×** |

The median of a trial was 27.7 to 34.6 ms and 14.2 to 44.1 ms for `batch_new`;
two of the fifteen trials of `0.73.0` met a stall of the drive.

**These two benchmarks measured nothing from `0.62.0` to `0.72.0`.** They stamped
their entries 1,000 s ahead of the clock. Since `0.62.0` a node refuses an entry
of a `document` collection more than
`storage.max_clock_skew_secs` (300 s) ahead, so every batch was refused, in about
1.3 ms, and that is what `scripts/bench-baseline.json` held for them. They now
stay inside the bound and fail unless every entry was written. Their entries in
the baseline rise from 1.3 ms to 14 to 17 ms for that reason and no other.

**The rest of the storage suites is level.** Client writes at the engine
(`insert`, `insert_one`, `bulk`, `bulk_new`, `mutation`, `writers_coalesced` at
1 to 16 writers) and reads (`find_10k`, `count_10k`, `point_read`) show no clear
difference in one full run, apart from four groups that took up to 58% longer:
`count_10k/scan`, `bulk/batch_size/1000`, `put_vectors/chunks/32` and
`replace_one_field/field`. Three more rounds of each version in turns did not
repeat that, so the baseline holds the median of those rounds for them. Five of
the nine benchmarks in those groups; the others are as close:

| Benchmark | `0.72.0`, three rounds | `0.73.0`, three rounds |
|---|---:|---:|
| `count_10k/scan/100` | 8.31 / 8.03 / 8.77 ms | 8.99 / 7.91 / 8.13 ms |
| `bulk/batch_size/1000` | 14.91 / 15.29 / 15.78 ms | 14.81 / 15.11 / 15.09 ms |
| `put_vectors/chunks/32` | 13.09 / 13.56 / 13.72 ms | 13.30 / 12.60 / 13.78 ms |
| `replace_one_field/field/5` | 4.06 / 4.04 / 4.21 ms | 4.15 / 4.15 / 3.99 ms |
| `replace_one_field/field/100` | 9.49 / 9.49 / 9.83 ms | 9.66 / 9.41 / 9.39 ms |

`delete_then_insert/field` gives no answer here: `0.73.0` moved between 43 and
119 ms from one size to the next, in no order, and `0.72.0` between 83 and 96
ms.

`scripts/bench-baseline.json` was refreshed from this run across all 107
Criterion benchmarks. The vector ones ran on `0.73.0` only, whose search and
graph code is that of `0.72.0`; each is within 25% of its earlier entry.

---

## 0.74.0 performance baseline

Before-and-after measurements comparing `0.73.1` against `0.74.0` on the same
machine with identical fixtures. What changed between them is how a commit
reaches the disk: into a log first
([ADR-305](decisions.md#adr-305--a-commit-is-durable-in-a-preallocated-log-before-it-is-in-the-database-file)),
and into the database file with a later checkpoint
([ADR-306](decisions.md#adr-306--a-checkpoints-sync-does-not-hold-the-writer-and-the-files-blocks-are-there-before-they-are-needed)).
Small writes are 1.2 to 3.4 times as fast over HTTP. The slowest ones among them
take longer than before, and so does the first start of a store.

| | |
|---|---|
| Machine | Linux, AMD Ryzen 7 PRO 4750U (8C/16T), NVMe ext4 under disk encryption without discard, `schedutil` CPU governor |
| Date | 2026-12-26 |
| Comparison | `0.73.1` (`1ebd52a2`) vs `0.74.0` (`8ff8dcf9`, whose engine is that of the release), nothing else running, in alternating runs except for the full Criterion suites, which ran once each. Both were driven by the `0.74.0` harnesses |
| Suites | The storage engine alone (15 s/cell after 1 s, 240-byte documents with scattered ids, 1 GiB cache); `kimmyd` (`http`, 10,000 docs, 4 to 5 s/cell after 200 warm-up requests), as an ordinary release build; `kimmy-storage` (`concurrent_writes`, `field_policy_cost`, `query_path`, `write_path`). All with `coalesced` durability, the default, except the `writers` group of Criterion, which has `durable` |

**The drive is part of these figures, and both versions ran on it in turns.** It
takes a burst quickly and a long load slowly. Rested, it wrote and synced 1 GiB
at 1.0 GB/s. After hours of these benchmarks it wrote the zeros of a new log at
27 to 75 MB/s, 41 in the median, and every write figure of both versions fell,
those of bulk loads the most. So the HTTP tables are of a drive that had
rested for 4 to 12 minutes, and for one minute before each run. The second node
of a run (TLS, or 200 collections) had no rest of its own. What the tired drive
gave is said beside the tables. The engine and Criterion runs had only seconds of
rest, for both versions alike. Compare the columns with each other, and not with
another section.

**`cargo bench` gave `kimmyd` the small commit log of a test build**, 4 MiB
instead of 256 MiB, because it builds the daemon with the test features of its
development dependencies. The `http` harness now asks for the full size. No
figure here is from the small one.

### The engine alone

Inserts by 1 and by 32 writers, each of 1, 32 or 1,000 documents in a call,
without HTTP. Median of three rounds; the last column is the CPU time of the
whole process for each document.

| Writers × documents | Docs/s | Ratio | p50 | p99 | Longest | CPU per document |
|---|---:|---:|---:|---:|---:|---:|
| 1 × 1 | 239 → **776** | **3.2×** | 4.0 → 1.0 ms | 8.1 → 5.6 ms | 21 → **61 ms** | 1,030 → 450 µs |
| 1 × 32 | 3,696 → **10,388** | **2.8×** | 7.7 → 2.1 ms | 25.9 → 27.6 ms | 37 → **113 ms** | 109 → 58 µs |
| 1 × 1,000 | 11,303 → **24,715** | **2.2×** | 41 → 24 ms | 308 → 177 ms | 544 → 296 ms | 35 → 34 µs |
| 32 × 1 | 2,988 → **7,601** | **2.5×** | 8.4 → 2.9 ms | 25.3 → **29.7 ms** | 67 → **102 ms** | 174 → 125 µs |
| 32 × 32 | 10,044 → **21,862** | **2.2×** | 62 → 38 ms | 507 → 163 ms | 820 → 413 ms | 55 → 50 µs |
| 32 × 1,000 | 11,668 → **20,177** | **1.7×** | 2.9 → 1.4 s | 4.0 → 2.8 s | 4.0 → 2.9 s | 49 → 46 µs |

**What got slower is the longest single small write.** It took 33 to 68 ms with
one writer of single documents, 20 to 32 ms before, and up to 186 ms with
batches of 32, 38 ms before. Two things cause it. A checkpoint holds the writer
while the pages that changed are copied in memory, about 1 ms for each MiB. And
the drive pauses while it takes the pages of a checkpoint, which an append then
waits for. The p99 of these writes is about what it was. No case takes more CPU
for a document.

### HTTP writes

At 32 clients each figure is the median of three runs; at 1 and 8 clients it is
one run.

| Scenario | Transport | Clients | `0.73.1` req/s | `0.74.0` req/s | Ratio |
|---|---|---:|---:|---:|---:|
| `replace one` | Plaintext | 1 / 8 / 32 | 170 / 816 / 1,655 | **400** / **1,374** / **2,020** | **2.35×** / **1.68×** / **1.22×** |
| `replace one` | TLS | 1 / 8 / 32 | 177 / 656 / 1,637 | **340** / **1,175** / **2,013** | **1.92×** / **1.79×** / **1.23×** |
| `replace one`, always the same document | Plaintext | 1 / 8 / 32 | 179 / 834 / 1,722 | **409** / **1,411** / **2,104** | **2.28×** / **1.69×** / **1.22×** |
| `replace one`, always the same document | TLS | 1 / 8 / 32 | 181 / 846 / 1,700 | **317** / **1,300** / **2,078** | **1.75×** / **1.54×** / **1.22×** |
| `delete one` | Plaintext | 1 / 8 / 32 | 216 / 1,058 / 2,825 | **497** / **2,223** / **4,160** | **2.30×** / **2.10×** / **1.47×** |
| `delete one` | TLS | 1 / 8 / 32 | 151 / 1,193 / 1,796 | **431** / **2,167** / **4,148** | **2.85×** / **1.82×** / **2.31×** |
| three point reads to one replace | Plaintext | 1 / 8 / 32 | 427 / 2,223 / 5,867 | **996** / **3,375** / **7,217** | **2.33×** / **1.52×** / **1.23×** |
| three point reads to one replace | TLS | 1 / 8 / 32 | 587 / 2,053 / 4,518 | **1,011** / **4,737** / **7,147** | **1.72×** / **2.31×** / **1.58×** |
| `insert one` | Plaintext | 1 / 8 / 32 | 195 / 712 / 2,659 | **542** / **2,423** / **7,892** | **2.78×** / **3.40×** / **2.97×** |
| `insert one` | TLS | 1 / 8 / 32 | 195 / 719 / 2,633 | **538** / **2,371** / **5,492** | **2.76×** / **3.30×** / **2.09×** |
| `bulk insert 100` | Plaintext | 1 / 8 / 32 | 98 / 289 / 362 | **162** / **411** / **454** | **1.65×** / **1.42×** / **1.25×** |
| `bulk insert 100` | TLS | 1 / 8 / 32 | 98 / 289 / 363 | **161** / **346** / **190** | **1.64×** / **1.20×** / **0.52×** |

At 32 clients, plaintext, the p99 of `insert one` falls from 14 to 15 ms to 7 to
8 ms. That of `replace one` was 27 ms and is 27 to 35 ms. Over TLS two of the
three runs of `insert one` had a p99 of 47 and 49 ms, 14 ms before.

**`bulk insert 100` at 32 clients depends on what the drive can still take.**
Rested, `0.74.0` is ahead by a quarter: 439, 456 and 454 req/s over plaintext,
where `0.73.1` had 358, 366 and 362. In the same runs the load over TLS comes
minutes later. There `0.73.1` kept its 344 to 364 req/s, and `0.74.0` fell to
160 and 190 in two of three runs and had 394 in the third. TLS is not the cause:
over plaintext it falls in the same way once enough was written before it, as
the next section shows. The likely cause is how much each version writes. For a
document of a bulk insert `0.74.0` writes about 3.6 KB to the disk, log and
checkpoints together, and `0.73.1` wrote 2.3 KB. So a bulk load without pause,
on a drive that is the limit, can be slower than it was. For a document of
`insert one` it is the other way: 3.5 KB, and 8.3 KB before. On the tired drive
both versions gave between 86 and 306 req/s over plaintext, the median of three
88 for `0.73.1` and 167 for `0.74.0`.

On the tired drive the other writes were faster than on `0.73.1` too, by 1.2 to
3.0 times at 32 clients, with a higher p99 in most: 54 to 56 ms for `replace
one` over plaintext, 27 to 42 ms before.

Reads (`point read`, `find` and `count`) at 8 and 32 clients are within 3% of
`0.73.1`. At 1 client single runs differ by up to a quarter in both directions:
`point read` had 9,875 → 7,445 req/s over plaintext and 5,698 → 7,206 over TLS.

With 100,000 documents of 4 KiB, more than the page cache holds, reads are level
at 8 and 32 clients too, and replacing any one of them is faster: 86 → 277 req/s
with 1 client, 297 → 619 with 8 and 558 → 700 with 32, one run each on the tired
drive. Storing the documents took 73.6 s with `0.73.1` and **85.1 s** with
`0.74.0`: a load that keeps the drive busy pays for the log's copy of each
document.

### A node that holds many collections

32 clients, one collection written to, median of three runs, in the order of the
loads:

| Collections | Scenario | `0.73.1` req/s | `0.74.0` req/s | `0.73.1` cores | `0.74.0` cores |
|---:|---|---:|---:|---:|---:|
| 2 | `insert one` | 2,640 | **8,788** | 1.28 | 3.31 |
| 2 | `bulk insert 100` | 363 | **459** | 2.23 | 2.83 |
| 200 | `insert one` | 2,669 | **8,602** | 1.30 | 3.30 |
| 200 | `bulk insert 100` | 365 | **234** | 2.24 | 1.48 |

The number of collections makes no difference to `insert one`. The last row is
the drive again: by then `0.74.0` has written about half as many documents again
as `0.73.1` in the same time, and its three runs gave 234, 340 and 191 req/s.
The cores rise less than the requests do: `insert one` takes 0.38 ms of CPU for
a request and took 0.49. At rest, 2 s after a load, both versions use next to
none.

### Three members

Three nodes on one host, their peer traffic over TLS as always; 300 spaced
writes in each run, the median of three on the rested drive:

| A write readable on both peers | `0.73.1` p50 / p95 / p99 | `0.74.0` p50 / p95 / p99 |
|---|---:|---:|
| after its answer | 2.68 / 3.10 / 6.06 ms | **3.75 / 4.29 / 7.52 ms** |
| after the request was sent | 7.62 / 8.82 / 11.64 ms | **5.91 / 6.68 / 9.86 ms** |

**A write reaches the peers later after its answer, by about 1 ms, and sooner
after its request.** The answer comes earlier now, and a peer no longer shows a
document that is not on its own disk yet
([ADR-305](decisions.md#adr-305--a-commit-is-durable-in-a-preallocated-log-before-it-is-in-the-database-file),
point 2).

On the tired drive the slow ones are slower still. The p95 after the answer was
7.2 and 11.8 ms in the two runs of `0.74.0` there, and 3.1 ms in each of the
three of `0.73.1`. The p95 after the request was 9.8 and 14.1 ms, against 12.6
to 16.2 ms. A third run of `0.74.0` ended before it measured anything, because a
node was not ready within the 30 s that the harness gave it. Its log was not
kept; the next section has the likely reason. The harness now gives a first
start 180 s.

A member that was killed, and started again 100,000 documents behind, held them
all after a median of 10.9 s with `0.73.1` and of 10.2 s with `0.74.0`, its
start included, on the rested drive; on the tired one after 15.7 to 19.5 s and
after 13.9 and 15.3 s.

### The first start of a store takes as long as writing 256 MiB

A node that finds no commit log writes it in full, 256 MiB, before it serves.
Three members started together on empty stores on this one drive, 40 times with
each version, when the drive was tired:

| | `0.73.1` | `0.74.0` |
|---|---:|---:|
| Opening the store | 0.0 to 0.3 s | 10.7 to 29.4 s, median 19.7 s |
| All three members ready | 5.4 to 10.7 s, median 10.4 s | 20.9 to 39.6 s, median 30.3 s |

Every member became ready in all 80 starts. Up to 10 s of the time until then is
the members' waiting for each other, as before. While the log is written
`/readyz` answers 503 `opening`. A restart uses the log that is there. On the
rested drive all three members were ready after 11.1 s in each of three runs,
and after 5.3 to 10.3 s with `0.73.1`.

### Storage engine (`kimmy-storage`, Criterion medians)

These run without the thread that makes a node's checkpoints. A commit goes to the
log, and the database file is flushed only when the log or the memory held for it is
full. So they show what a commit costs, and not the checkpoints beside it, which the
two sections on the engine and on HTTP do. The median of the runs of each benchmark:
one, two, or for `bulk` four, in turns:

| Benchmark | `0.73.1` | `0.74.0` | Ratio |
|---|---:|---:|---:|
| `insert/document/5` | 3.94 ms | **1.16 ms** | 3.4× |
| `insert/field/100` | 7.27 ms | **2.17 ms** | 3.3× |
| `insert/secondary_indexes/0` | 3.62 ms | **1.80 ms** | 2.0× |
| `insert/secondary_indexes/2` | 3.77 ms | **1.21 ms** | 3.1× |
| `insert_with_consumer/consumers/1` | 10.51 ms | **2.12 ms** | 5.0× |
| `mutation/delete_then_insert` | 6.67 ms | **2.31 ms** | 2.9× |
| `mutation/replace` | 4.49 ms | **1.26 ms** | 3.6× |
| `bulk/batch_size/1` | 6.18 ms | **1.63 ms** | 3.8× |
| `bulk/batch_size/100` | 7.01 ms | **3.12 ms** | 2.2× |
| `bulk/batch_size/1000` | 17.36 ms | **13.18 ms** | 1.3× |
| `replace_one_field/document/5` | 3.79 ms | **1.53 ms** | 2.5× |
| `replace_one_field/field/100` | 10.75 ms | **4.88 ms** | 2.2× |
| `delete_then_insert/document/20` | 9.06 ms | **2.18 ms** | 4.2× |
| `writers/1` | 46.23 ms | **16.73 ms** | 2.8× |
| `writers/16` | 824.35 ms | **204.93 ms** | 4.0× |
| `writers_coalesced/1` | 52.83 ms | **17.58 ms** | 3.0× |
| `writers_coalesced/16` | 58.69 ms | **31.93 ms** | 1.8× |
| `put_vectors/chunks/1` | 7.34 ms | **2.40 ms** | 3.1× |
| `put_vectors/chunks/32` | 16.34 ms | **10.82 ms** | 1.5× |

- **A batch from a peer takes about as long, or less.** `batch_new` took 14.6 ms (five trials,
  14.1 to 22.1) and takes 16.3 ms (13.4 to 17.7), which is level. `batch_update` took
  37.1 ms (16.8 to 39.5) and takes 16.5 ms (13.5 to 18.2); the drive explains part of
  that, since the same benchmark gave 16.7 ms for `0.73.0`.
- **`bulk_new` is not slower.** The one full run had it at 13.8 ms, 11.3 ms before.
  Three more rounds in turns gave a median of 12.4 ms (8.0 to 25.1) and of 30.7 ms (11.1
  to 42.3) before.
- **`delete_then_insert/field` looks slower and is not.** Criterion has it at 66 → 119 ms
  with 20 fields and at 110 → 195 ms with 100. A round of it costs more the
  more rounds there were before it on the same document, and the faster version makes
  more of them in the time that Criterion gives. For the same 400 rounds, by hundreds,
  `0.74.0` took 10, 22, 45 and 131 ms for each at 100 fields and `0.73.1` 21, 71, 107
  and 185 ms (medians of three).
- **Reads are level**: `find_10k`, `count_10k` and `point_read` are within 5%,
  `find_10k_concurrent` 13% slower in one run.

`scripts/bench-baseline.json` was refreshed from this run for the 87 benchmarks
of `kimmy-storage`, with the median of the rounds where there were more. The 20
of `kimmy-vector` stay as they were: nothing in that crate changed.

### What was not measured

A disk with rotating heads, a drive with power-loss protection, members on
separate machines, `durable` durability over HTTP, and the first start after an
upgrade, which writes the log too.

---

## 0.75.0 performance baseline

Before-and-after measurements comparing `0.74.0` against `0.75.0` on the same
machine with identical fixtures. What changed between them is how a new document
is stored
([ADR-308](decisions.md#adr-308--the-merge-state-of-a-document-as-it-was-inserted-is-not-stored)),
what the background workers read
([ADR-309](decisions.md#adr-309--a-worker-passes-over-what-is-not-its-own-without-reading-it))
and what a bulk insert does while it holds the writer
([ADR-310](decisions.md#adr-310--what-a-bulk-wave-can-do-without-the-writer-it-does-before-it-takes-the-writer-or-after-it-hands-it-on)).
Bulk inserts from 8 and 32 clients are about twice as fast. Inside the storage
engine a scan of 10,000 documents is 3 to 8% slower, and a read through an index 2
to 3%. During a bulk load the peers of a cluster fall further behind than before.

| | |
|---|---|
| Machine | Linux, AMD Ryzen 7 PRO 4750U (8C/16T), NVMe ext4 under disk encryption without discard, `schedutil` CPU governor |
| Date | 2026-12-27 |
| Comparison | `0.74.0` (`775296db`) vs `0.75.0` (`e5c1acb9`, whose code is that of the release), nothing else running, in alternating runs. Both were driven by the `0.75.0` harnesses |
| Suites | `kimmyd` (`http`, 10,000 docs, 3 to 5 s/cell after 200 warm-up requests), as an ordinary release build; `kimmy-storage` (`concurrent_writes`, `field_policy_cost`, `query_path`, `write_path`). All with `coalesced` durability, the default, except the `writers` group of Criterion, which has `durable`, and the merge policy `field`, the default, over HTTP and in the Criterion benchmarks named `field`. All others of Criterion have `document` |

The HTTP suites ran twice: with the data on the drive, which had rested for an
hour and for one minute before each run, and with the data in memory (`tmpfs`),
which shows what the code costs with nothing to wait for.

### HTTP writes

Data on the drive. At 32 clients each figure is the median of three runs; at 1
and 8 clients it is one run.

| Scenario | Transport | Clients | `0.74.0` req/s | `0.75.0` req/s | Ratio |
|---|---|---:|---:|---:|---:|
| `bulk insert 100` | Plaintext | 1 / 8 / 32 | 163 / 414 / 457 | **204** / **752** / **991** | **1.25×** / **1.82×** / **2.17×** |
| `bulk insert 100` | TLS | 1 / 8 / 32 | 160 / 404 / 462 | **202** / **721** / **993** | **1.26×** / **1.78×** / **2.15×** |
| `insert one` | Plaintext | 1 / 8 / 32 | 536 / 2,426 / 7,918 | 517 / **2,775** / **9,348** | 0.96× / **1.14×** / **1.18×** |
| `insert one` | TLS | 1 / 8 / 32 | 518 / 2,392 / 7,882 | 505 / **2,618** / **9,519** | 0.97× / **1.09×** / **1.21×** |
| `replace one` | Plaintext | 1 / 8 / 32 | 402 / 1,393 / 2,092 | 414 / 1,439 / 2,163 | 1.03× / 1.03× / 1.03× |
| `replace one` | TLS | 1 / 8 / 32 | 399 / 1,389 / 2,076 | 407 / 1,427 / 2,166 | 1.02× / 1.03× / 1.04× |
| `delete one` | Plaintext | 1 / 8 / 32 | 478 / 2,255 / 4,301 | 497 / 2,319 / 4,617 | 1.04× / 1.03× / 1.07× |
| `delete one` | TLS | 1 / 8 / 32 | 469 / 1,822 / 4,251 | 476 / 2,277 / 4,568 | 1.01× / 1.25× / 1.07× |
| three point reads to one replace | Plaintext | 1 / 8 / 32 | 1,085 / 5,325 / 7,457 | 1,120 / 5,396 / 7,563 | 1.03× / 1.01× / 1.01× |
| three point reads to one replace | TLS | 1 / 8 / 32 | 904 / 4,555 / 7,365 | 1,072 / 5,412 / 7,436 | 1.19× / 1.19× / 1.01× |

**The slowest requests of a load became faster too.** At 32 clients the p99 of
`bulk insert 100` falls from 102 to 108 ms to 50 to 52 ms, and that of `insert
one` from 8 to 10 ms to about 6 ms. With one client the p99 of `bulk insert 100`
was 17 ms and is 6 ms.

The three runs at 32 clients lie within 3% of each other for both kinds of
insert. The ratios above 1.1 for `delete one` and for the mixed load over TLS are
single runs in which `0.74.0` had some long pauses. Replacing always the same
document is level. **With one client `insert one` was 3 to 4% slower on the drive**,
one run each, and 2 to 12% faster with the data in memory.

With the data in memory:

| Scenario, plaintext | Clients | `0.74.0` req/s | `0.75.0` req/s | Ratio |
|---|---:|---:|---:|---:|
| `bulk insert 100` | 1 / 8 / 32 | 211 / 468 / 525 | **255** / **896** / **1,172** | **1.21×** / **1.91×** / **2.23×** |
| `insert one` | 1 / 8 / 32 | 1,049 / 5,102 / 13,850 | **1,171** / **5,665** / **17,212** | **1.12×** / **1.11×** / **1.24×** |
| `replace one` | 1 / 8 / 32 | 697 / 1,689 / 2,258 | 713 / 1,745 / 2,345 | 1.02× / 1.03× / 1.04× |
| `delete one` | 1 / 8 / 32 | 933 / 3,079 / 5,061 | 998 / 3,182 / 5,472 | 1.07× / 1.03× / 1.08× |

Over TLS bulk inserts gain as much (1.17×, 1.95× and 2.14×), and `insert one` only at
32 clients (1.02×, 1.00× and 1.27×).

**A bulk load of three minutes, on a drive that cannot keep up,** is where `0.74.0`
could fall behind `0.73.1`. One node with 4 cores and 4 GiB, 32 clients that insert
100 documents of 357 bytes a request, two runs of each version in turns, each after
five minutes of rest:

| | `0.74.0` | `0.75.0` |
|---|---:|---:|
| Documents each second | 17,000 and 17,900 | **41,400** and **44,800** |
| p50 of a request | 156 and 163 ms | **75** and **76 ms** |
| p99 of a request | 697 and 856 ms | **156** and **236 ms** |
| Longest request | 1.25 and 1.34 s | **0.29** and **0.41 s** |
| Written to the drive for each document | 4.6 and 4.8 KB | **2.3 KB** |
| CPU of the node for each document | 57 µs | **31 µs** |

### HTTP reads

| Scenario | Transport | Clients | `0.74.0` req/s | `0.75.0` req/s | Ratio |
|---|---|---:|---:|---:|---:|
| `find`, page of 100 | Plaintext | 1 / 8 / 32 | 816 / 8,654 / 12,254 | **896** / **9,388** / **13,303** | **1.10×** / **1.08×** / **1.09×** |
| `find`, page of 100 | TLS | 1 / 8 / 32 | 750 / 8,006 / 11,274 | **841** / **8,867** / **12,106** | **1.12×** / **1.11×** / **1.07×** |
| `point read` | Plaintext | 8 / 32 | 37,972 / 69,168 | 39,011 / 69,849 | 1.03× / 1.01× |
| `point read` | TLS | 8 / 32 | 33,236 / 61,485 | 33,764 / 62,464 | 1.02× / 1.02× |
| `count` | Plaintext | 8 / 32 | 35,983 / 60,116 | 36,378 / 60,217 | 1.01× / 1.00× |

A page of documents that were only inserted has no merge state to pass over. At 1
client `point read` and `count` differ by up to a quarter from run to run in both
versions, in both directions.

With 100,000 documents of 4 KiB, more than the page cache holds, point reads are
level at 8 and 32 clients (31,699 → 33,113 and 53,437 → 55,573 req/s), and gave 6,657
→ 5,679 with 1 client, one run each, which is within what one client gives from run to
run. Replacing
any one of them runs at 422 → 414 req/s with 1 client, **887 → 1,393** with 8 and
**693 → 2,229** with 32, one run each, and storing the documents took **10.5 s**
where it took 13.1 s.

### Three members

Three nodes on one host, their peer traffic over TLS as always; 300 spaced writes
in each run, the median of three, on the drive:

| A write readable on both peers | `0.74.0` p50 / p95 / p99 | `0.75.0` p50 / p95 / p99 |
|---|---:|---:|
| after its answer | 3.73 / 4.30 / 7.29 ms | 3.59 / 4.14 / 7.78 ms |
| after the request was sent | 5.90 / 6.96 / 9.81 ms | 5.77 / 6.63 / 10.07 ms |

A member that was killed, and started again 100,000 documents behind, held them
all after 9.8 to 10.0 s with both versions, its start included. Three members on
empty stores were ready after 11.0 to 11.1 s.

**During a bulk load the peers fall further behind than before**, because the member
that is written to became much faster and applying became only a little faster: a
peer takes 84 to 85 µs of one core for a document, 97 to 100 before, about 12,000
documents each second. Measured with two members on one host, their data in memory,
and 32 clients that insert into one of them for 10 s, three runs of each version in
turns:

| | `0.74.0` | `0.75.0` |
|---|---:|---:|
| Documents each second, on the member written to | 32,000, 32,700 and 41,400 | 47,800, 49,800 and 96,200 |
| The peer had them all after another | 20, 20 and 29 s | 32, 32 and 73 s |

### Storage engine (`kimmy-storage`, Criterion medians)

With the data in memory, each version twice in turns; the first of the two rounds,
which the second confirms:

| Benchmark | `0.74.0` | `0.75.0` | Ratio |
|---|---:|---:|---:|
| `bulk/batch_size/10` | 0.138 ms | **0.128 ms** | 1.08× |
| `bulk/batch_size/100` | 0.583 ms | **0.498 ms** | 1.17× |
| `bulk/batch_size/1000` | 5.72 ms | **4.74 ms** | 1.21× |
| `bulk_new` (1,000 inserts into a large store) | 6.14 ms | **5.28 ms** | 1.16× |
| `insert/field/20` | 0.095 ms | **0.086 ms** | 1.11× |
| `insert/field/5` | 0.080 ms | **0.075 ms** | 1.06× |
| `replace_one_field/field/100` | 2.80 ms | 2.83 ms | 0.99× |
| `mutation/replace` | 0.062 ms | 0.061 ms | 1.02× |
| `find_10k/scan/1000` | 8.10 ms | 8.38 ms | 0.97× |
| `count_10k/scan/1000` | 8.08 ms | 8.31 ms | 0.97× |
| `find_10k/indexed/1000` | 1.128 ms | 1.150 ms | 0.98× |

- **A scan of 10,000 documents takes 3 to 5% longer with `find` and 3 to 8% with
  `count`** (0.2 to 0.6 ms), and a `find` through an index 2 to 3%. A page of `find`
  over HTTP is faster all the same.
- **`writers/1` had 1.9 ms with `0.74.0` and 2.4 ms with `0.75.0` in both rounds, and is
  level all the same.** Single samples lie between 1.0 and 2.5 ms in both versions. In
  14 more runs of each, in turns, the medians were 2.40 and 2.42 ms, and in 14 that were
  held to two cores 2.05 and 1.98 ms.
- The engine alone shows less than HTTP does, because one call at a time fills no wave
  with the requests of others.

`scripts/bench-baseline.json` was refreshed for the 87 benchmarks of
`kimmy-storage`, from a run of `0.75.0` on the drive, where `cargo bench` puts its
stores by default. So its figures are higher than those of this table. The 20 of
`kimmy-vector` stay as they were: the code they measure did not change.

### What was not measured

A disk with rotating heads, a drive with power-loss protection, members on
separate machines, bulk inserts into a collection with the merge policy
`document`, `durable` durability over HTTP, and vector search, whose code
did not change.

---

## 0.76.0 performance baseline

Before-and-after measurements comparing `0.75.0` against `0.76.0` on the same
machine with identical fixtures. `0.76.0` is a release about memory: what one
request, one reader or one document may take of a node. What changed the times is
how a peer applies a new document
([ADR-312](decisions.md#adr-312--a-new-document-from-a-peer-is-applied-as-it-came)),
how often the merge state of a document is decoded and copied for one write
([ADR-318](decisions.md#adr-318--the-merge-state-of-a-wide-document-does-not-end-a-member))
and that a page of `find` writes each document as it is read and no longer holds all of
them decoded
([ADR-322](decisions.md#adr-322--a-page-of-documents-costs-once-what-it-answers)).
A member that was away catches up about three times as fast, replacing a document is
1.5 times as fast at 32 clients, and a page of `find` 1.2 times. Point reads, counts and
single inserts are level over HTTP. A bulk insert is 2 to 5% slower with one client and
level with 32. Inside the storage engine, inserting a document of 100 fields takes 6%
longer.

| | |
|---|---|
| Machine | Linux, AMD Ryzen 7 PRO 4750U (8C/16T), `schedutil` CPU governor |
| Date | 2026-12-29 |
| Comparison | `0.75.0` (`ad118236`) vs `0.76.0` (`71da7497`), nothing else running, in alternating runs. Both were driven by the `0.76.0` harnesses |
| Suites | As for `0.75.0`: `kimmyd` (`http`, 10,000 docs, 3 s/cell after 200 warm-up requests, and three members) and `kimmy-storage` (`concurrent_writes`, `field_policy_cost`, `query_path`, `write_path`), `coalesced` durability except the `writers` group of Criterion, which has `durable`. The merge policy is `field`, the default, over HTTP and in the Criterion benchmarks named `field`, and `document` in all others of Criterion |

**The data was in memory (`tmpfs`) for all of them,** so these figures show what the
code costs and nothing of a drive. The drive of this machine, encrypted and without
discard, was much slower than two days before: the same `0.75.0`
loaded 8,000 to 19,000 documents a second where it had loaded 68,000. Compare the
absolute figures with the tables of `0.75.0` that say "in memory", not with those on
the drive.

### Members that are behind

Three nodes on one host, their peer traffic over TLS as always, three runs of each
version in turns:

| | `0.75.0` | `0.76.0` |
|---|---:|---:|
| A member that was killed and started again 100,000 documents behind held them all after | 9.6, 9.7 and 9.7 s | **2.8**, **3.0** and **3.1 s** |
| A write readable on both peers after its answer, p50 / p95 / p99 | 2.96 / 4.01 / 5.13 ms | 2.69 / 3.95 / 5.74 ms |
| The same after the request was sent | 4.37 / 5.34 / 7.73 ms | 4.13 / 5.28 / 7.87 ms |

The time of the start is included in the first row. The other two are the medians of
three runs with 300 spaced writes each.

**During a bulk load the peers keep up better than before**, which `0.75.0` had made
worse. Measured as for `0.75.0`, with two members on one host and 32 clients that
insert into one of them for 10 s, three runs of each version in turns, here with the
released binaries:

| | `0.75.0` | `0.76.0` |
|---|---:|---:|
| Documents loaded | 348,000, 352,000 and 766,000 | 443,000, 985,000 and 992,000 |
| The peer had them all after another | 24, 24 and 67 s | **8**, **31** and **32 s** |
| CPU of the peer for each document | 90 µs | **50 µs** |

Counted with the 10 s of the load, the peer took over some 24,000 documents a second where
it took over 10,000. A load at full speed still goes faster than one peer applies it.

### HTTP writes

Each figure is the median of three runs.

| Scenario, plaintext | Clients | `0.75.0` req/s | `0.76.0` req/s | Ratio |
|---|---:|---:|---:|---:|
| `replace one` | 1 / 8 / 32 | 686 / 1,719 / 2,315 | **815** / **2,265** / **3,562** | **1.19×** / **1.32×** / **1.54×** |
| `replace one`, always the same document | 1 / 8 / 32 | 705 / 1,731 / 2,339 | **815** / **2,377** / **3,679** | **1.16×** / **1.37×** / **1.57×** |
| three point reads to one replace | 1 / 8 / 32 | 1,727 / 6,105 / 8,009 | 1,779 / **8,288** / **12,306** | 1.03× / **1.36×** / **1.54×** |
| `delete one` | 1 / 8 / 32 | 976 / 3,148 / 5,439 | 1,037 / **3,529** / **6,466** | 1.06× / **1.12×** / **1.19×** |
| `insert one` | 1 / 8 / 32 | 1,138 / 5,605 / 16,731 | 1,117 / 5,632 / 17,159 | 0.98× / 1.00× / 1.03× |
| `bulk insert 100` | 1 / 8 / 32 | 247 / 920 / 1,142 | 242 / 898 / 1,143 | 0.98× / 0.98× / 1.00× |

The p99 of `replace one` at 32 clients falls from 20.4 to 13.0 ms.

**`bulk insert 100` with one client is a little slower**: 2% over plaintext and 5% over TLS
(244 → 233 req/s, with all three runs of `0.76.0` below all three of `0.75.0`). With 8
clients it is 1 to 2% slower and with 32 level. There its p95 goes from 34 to 38 ms over
plaintext and from 35 to 37 ms over TLS, and its p99 from 48 to 59 ms and from 49 to 48 ms.

Otherwise the ratios over TLS are those of the table within 0.03, except with one client
for `replace one` and for `three point reads to one replace`, 1.12× each.

The published images, with 4 cores and 4 GiB, in four longer comparisons in turns of
bulk inserts by 32 clients: 77,100 to 79,000 documents a second with `0.75.0`, 76,200
to 79,200 with `0.76.0`, at 39 to 40 and 40 to 41 µs of CPU for each document.

### HTTP reads

| Scenario | Transport | Clients | `0.75.0` req/s | `0.76.0` req/s | Ratio |
|---|---|---:|---:|---:|---:|
| `find`, page of 100 | Plaintext | 1 / 8 / 32 | 895 / 9,437 / 13,130 | 919 / **10,894** / **16,061** | 1.03× / **1.15×** / **1.22×** |
| `find`, page of 100 | TLS | 1 / 8 / 32 | 802 / 8,552 / 12,212 | **891** / **9,955** / **14,774** | **1.11×** / **1.16×** / **1.21×** |
| `point read` | Plaintext | 8 / 32 | 38,254 / 66,891 | 38,245 / 67,531 | 1.00× / 1.01× |
| `point read` | TLS | 8 / 32 | 33,094 / 59,933 | 32,947 / 59,794 | 1.00× / 1.00× |
| `count` | Plaintext | 8 / 32 | 35,189 / 59,283 | 35,422 / 59,212 | 1.01× / 1.00× |
| `count` | TLS | 8 / 32 | 31,868 / 53,679 | 32,190 / 53,405 | 1.01× / 0.99× |

Why a page is faster was not measured. The number of instructions for one is about what it
was (ADR-322), and the gain grows with the clients.

With one client `point read` and `count` are left out: a cell of the same version
differed by up to 1.9 times from run to run, as in earlier releases.

### Storage engine (`kimmy-storage`, Criterion medians)

The mean of two rounds of each version, in turns:

| Benchmark | `0.75.0` | `0.76.0` | Ratio |
|---|---:|---:|---:|
| `replace_one_field/field/100` | 2.82 ms | **0.84 ms** | 3.4× |
| `replace_one_field/field/20` | 0.586 ms | **0.233 ms** | 2.5× |
| `replace_one_field/field/5` | 0.193 ms | **0.122 ms** | 1.6× |
| `replace_one_field/document/100` | 0.131 ms | 0.130 ms | 1.01× |
| `point_read/field/100` | 0.028 ms | 0.026 ms | 1.07× |
| `put_vectors/chunks/32` | 2.93 ms | 2.73 ms | 1.07× |
| `count_10k/unfiltered_scan` | 7.52 ms | 7.04 ms | 1.07× |
| `find_10k/scan/1000` | 8.40 ms | 8.36 ms | 1.00× |
| `find_10k/indexed/1000` | 1.155 ms | 1.127 ms | 1.02× |
| `bulk/batch_size/1000` | 4.77 ms | 4.77 ms | 1.00× |
| `insert/field/5` | 0.075 ms | 0.076 ms | 0.99× |
| `insert/field/20` | 0.086 ms | 0.088 ms | 0.97× |
| `insert/field/100` | 0.140 ms | 0.149 ms | 0.94× |

- **A changed field costs much less in a wide document.** The merge state is decoded
  once for a write and not copied.
- **An insert of a wide document takes a little longer**, 9 µs with 100 fields, 3 µs
  with 20. Both rounds show it.
- **`batch_new` is level (10.1 → 9.9 ms), although a peer applies new documents much
  faster.** The collection of that benchmark has the merge policy `document`, which has
  no merge state to save. The gain is in the catch-up times above and in the
  measurement of the apply alone in ADR-312.
- **A scan with a filter is level.** The changelog of `0.76.0` first said that reading
  whole documents takes 4 to 5% less time. In the finished release that holds for a
  point read inside the engine and for a scan without a filter, not for `find_10k/scan`.

`scripts/bench-baseline.json` was brought up to date for the 61 of the 87 benchmarks of
`kimmy-storage` that a run of `0.76.0` on the drive reached before it was stopped. Each
has the lower of two figures now: the one it had, from `0.75.0`, and the one of this run.
A drive that is slow for a time only adds to a figure, so what became faster is recorded
and what the drive added is not. What became a few percent slower is not recorded either,
such as `insert/field/100`; the check allows 50%. The others, `batch_new` and
`put_vectors` among them, and the 20 of `kimmy-vector` stay as they were.

### What was not measured

Writes on a drive in good order, a disk with rotating heads, a drive with power-loss
protection, members on separate machines, a dataset larger than the page cache,
`durable` durability over HTTP, and the benchmarks of `kimmy-vector`.

---

## The baseline

`scripts/bench-baseline.py` records every Criterion median to
`scripts/bench-baseline.json` and compares a later run against it:

```bash
cargo bench -p kimmy-storage -p kimmy-vector
scripts/bench-baseline.py check     # or `record`, to reset it
```

The tolerance is a deliberate ±50%: durable commits on a development machine
jitter tens of percent between runs, and the baseline exists to catch a
*shape* change — a 2×, an accidental O(n) — not a five-percent wobble.
Still **recorded, not gated**, for the reason at the top of this page; what
the script changes is that "check the branch didn't regress anything" is one
command on the machine the baseline was recorded on, instead of an eyeball
diff against these tables. Numbers from a different machine compare the
machines.

---

## A retracted figure

An earlier revision of this file carried a `put_vectors` cost and an ingest rate
that were **not measured** — they were inferred from how long a test took,
divided by the writes inside it. That test was a debug binary while every
benchmark here runs in release, and its timing also contained a graph build and
ten searches. The inferred figures were about six times too slow.

**The measured values are the ones in [The write path](#the-write-path) above.
Nothing else on this page is derived from that estimate.**

The retraction is noted rather than silently dropped because the figure had
already been quoted elsewhere, and because of the rule it produced:

> A timing taken as a by-product of measuring something else inherits the other
> thing's build profile and whatever else shared the clock. It is an anecdote,
> not a measurement. Anything quoted as a rate lives in a harness that states
> its own conditions.

---

## Method notes

**Fixtures are deterministic.** Vectors come from a fixed pseudo-random
sequence, so a re-run compares against the same data. A benchmark whose input
changes between runs measures the input.

**Setup is excluded from measurement** but dominates wall-clock: building a
fixture is one storage write per vector. That is why the sweep stops at 4,000 —
8,000 pushed a full run past twenty minutes, and a benchmark too slow to rerun
is one nobody reruns. The exact path is linear, so larger sizes are
extrapolation rather than information.

**Build and query are measured separately** because they amortise differently:
a rebuild is paid once per staleness window, a query on every request. A single
blended number would answer neither question.

---

## Next

- [Messaging](messaging.md) — plain-word delivery, ordering, retention, and failover contract
- [Vectors](vectors.md) — what the index is for
- [Decisions](decisions.md) — ADR-022 on why a stale graph is safe
- [Testing](testing.md) — the recall invariants these numbers sit beside
