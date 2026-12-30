# Vectors and Auto-Embeddings

[← Documentation index](README.md)

Every collection can have embeddings maintained for it automatically. Enable it
once, and inserts, updates and deletes keep the vectors in step with no
pipeline, no scheduler, and nothing on the write path.

This document explains how that works, what it costs, and where it is
deliberately approximate.

---

## The idea

A vector-enabled collection gets a **shadow collection** — an ordinary
collection named `{coll}.__vectors`, stored the same way as any other, holding
one document per *chunk* of one source document.

The shadow collection is the server's. **A write to it by its name is refused**
with `400 bad_request` (an insert, a bulk insert, a replace, an update, a delete,
a find and modify, a TTL index, or a unique index), whatever state it is in, and
nothing is written: a chunk carries the set it belongs to and the version of the
document it was made from, and a write by name could set either to anything; and
a unique index would let a client fail the server's own writes of vectors. An
index that is not unique is taken. `$out` and `$merge` into the shadow
collection's name are refused too, as any name ending in `.__vectors` is refused
as a target: `400 bad_request`, the message naming the reserved suffix. Put or
delete a document's vectors through its own `…/docs/{id}/vectors` route. Reading,
aggregating, watching and dropping the shadow collection by its name still work.

Each chunk is stored under a String `_id` built from its source `_id` and its
chunk number, `{source}#{chunk}`. Since 0.51.0 the `{source}` part is an
encoding that tells every two documents apart ([ADR-239](decisions.md)): an
ObjectId is its hex, an integer its decimal and a String itself, as before, but
a binary `_id` is `~b:`, its bytes in hex, `.` and its subtype (a UUID's
ends `.04`), and a String that could be read as another type (one that begins
with `~`, is 24 lowercase hex digits, or is an integer's decimal) is `~s:` and
itself. Since 0.53.0 the binary `_id` the chunk names and the `_id` a hit returns are the
same exact id, subtype included ([ADR-251](decisions.md#adr-251--binary-_id-subtypes)): two
documents that differ only by subtype have separate chunks and separate hits.

Nothing special maintains it. A background worker subscribes to the oplog as an
ordinary change-stream consumer and reacts to what it sees:

```mermaid
graph LR
    W["POST /docs"] --> T["One redb transaction"]
    T --> D[("docs")]
    T --> O[("oplog")]
    T -->|"200 OK"| C["Client"]

    O -.->|"subscribes"| EW["Embedding worker"]
    EW -->|"embed"| P["Provider"]
    P --> EW
    EW --> V[("docs.__vectors")]

    style O fill:#4a5568,color:#fff
    style C fill:#2f855a,color:#fff
```

Two properties fall out of that shape, and both matter:

**Writes never wait on a model.** The request returns as soon as the oplog entry
is durable. Embedding is *observed* work, not *inline* work. A slow or
unavailable provider delays search freshness; it cannot delay or fail a write.

**Backfill is not a special case.** The worker starts from its recorded oplog
position, or from the beginning of the log on first run. Enabling embedding on a
collection that already holds a million documents is the same code path as
embedding the next insert — the worker is simply behind.

**What it does not embed costs little.** The worker passes over the entries of a
collection with no vector configuration by the first bytes of their rows. While
no collection has one, it moves its position to the end of the log without
looking at the entries ([ADR-309](decisions.md#adr-309--a-worker-passes-over-what-is-not-its-own-without-reading-it)).

This is the same reuse described in [Architecture](architecture.md): the oplog
was built for change streams, and the embedding pipeline is its second consumer.

---

## Enabling it

```http
POST /v1/db/{db}/coll/{coll}/vector
```

```json
{
  "fields": ["title", "body"],
  "provider": { "kind": "ollama",
                "model": "nomic-embed-text",
                "endpoint": "http://localhost:11434" },
  "dim": 768,
  "metric": "cosine",
  "chunk": { "max_chars": 2000, "overlap": 200 }
}
```

> An endpoint on `localhost` or a LAN address is refused unless the node lists
> the host in `vector.provider.allowed_hosts` — see
> [The provider policy](#the-provider-policy). The example above needs
> `allowed_hosts = ["localhost"]`.

| Field | Meaning |
|---|---|
| `fields` | Which document paths to embed. Joined with a blank line, so a chunk boundary between two fields cannot glue unrelated sentences together |
| `provider` | Where vectors come from. A tagged object — `{"kind": "..."}` plus whatever that provider needs — because the remote ones carry an endpoint and a model name alongside the choice |
| `dim` | Vector width. Pinned here; changing it requires reconfiguring |
| `metric` | `cosine`, `euclidean`, or `dot` |
| `chunk` | How long documents are split |
| `document_prefix` | Text put in front of every chunk before the provider sees it — the task marker many models are trained on (`passage: ` for E5 and BGE, `title: none \| text: ` for EmbeddingGemma, an instruction line for Nemotron). Never stored, never returned in a hit; changing it reindexes |
| `query_prefix` | The same for `query` text on a search (`query: `, `task: search result \| query: `). Not applied to a caller-supplied `vector` |

`GET` returns the current configuration; `DELETE` disables embedding, with
`?drop_vectors=true` to discard the stored vectors as well as the config.

### Providers

| Provider | Needs | Notes |
|---|---|---|
| `byo` | nothing | **The default.** The client supplies vectors through [the ingest route](#supplying-your-own-vectors); the server never embeds. "Nothing" is literal — `{"kind":"byo"}` takes no other field |
| `open_ai` | an API key | Any OpenAI-compatible `/v1/embeddings` endpoint. **Voyage is this** — `{"kind":"open_ai","model":"voyage-3","endpoint":"https://api.voyageai.com","api_key_env":"VOYAGE_API_KEY"}` |
| `ollama` | a reachable Ollama | Local or remote |
| `cohere` | an API key | Cohere `/v2/embed`. Sends `input_type: search_document`; accepts both v1 and v2 response shapes ([ADR-047](decisions.md)) |
| `gemini` | an API key | Google `:batchEmbedContents`. Key goes in the `x-goog-api-key` header ([ADR-047](decisions.md)) |
| `custom_http` | an endpoint | Accepts `{"input": [...]}`, returns `{"embeddings": [[...]]}`. The escape hatch for anything the named dialects miss |
| `local` | `--features local-embeddings` | In-process ONNX. **Not in the default build** — see below |
| `profile` | a `[vector.providers.<name>]` in the node's configuration | `{"kind":"profile","name":"corp"}`. The endpoint, model and key variable are the operator's; the collection carries the name and nothing else. The only remote kind accepted when the node sets `endpoints_locked` — see [The provider policy](#the-provider-policy) |

A `provider` object is closed, like the rest of the request body
([ADR-121](decisions.md)): a field the named `kind` does not define is refused
`422` and named. That holds for `byo` too, which defines none —
`{"kind":"byo","model":"text-embedding-3-small"}` is refused rather than
configured as a collection that embeds nothing, which is what it did before
([ADR-134](decisions.md)).

For `open_ai`, `endpoint` is a base URL and `/v1/embeddings` is appended —
unless the setting already names the embeddings route, in which case it is
used verbatim. That is how providers that mount the compatible API under a
prefix are reached: `"endpoint": "https://api.deepinfra.com/v1/openai/embeddings"`
or Azure's `…/openai/deployments/<name>/embeddings?api-version=…`.

`open_ai` also takes an optional `dimensions`, sent as the request field of
that name for Matryoshka-trained models (OpenAI `text-embedding-3-*`,
Nemotron-3-Embed, Qwen3-Embedding, EmbeddingGemma, Voyage): the provider
returns that width instead of the model's native one, and `dim` must equal
it. Left out, the model's native width is what comes back and `dim` must
match that. A provider that ignores the field fails the dimension check on
the first embed rather than storing the wrong shape.

Default key variables: `OPENAI_API_KEY`, `COHERE_API_KEY`, `GEMINI_API_KEY`;
override with `api_key_env`. The dialects were audited against each provider's
documented API shape and pinned with fixture tests ([ADR-047](decisions.md)),
which is where a shape drift shows up.

> **Cohere embeds asymmetrically.** The server always uses
> `input_type: search_document`, because it only ever embeds documents. If you
> embed a *query* to search with — client-side, since queries arrive here as
> raw vectors — use `search_query`, or recall suffers.

API keys are read from the environment by *variable name*. The name is stored in
collection metadata; the key itself never is, so a metadata dump cannot leak a
credential. Which names a provider may be given, and where it may be sent, is
the node's policy rather than the collection's — next.

### The provider policy

The provider sends the named variable's value to the named endpoint, and both
are chosen by whoever holds `ddl` on the collection. So the node decides what
it will accept ([ADR-115](decisions.md); the reasoning is in
[Security](security.md#embedding-providers)):

| Setting | Default | What it does |
|---|---|---|
| `vector.provider.allowed_key_env` | `["OPENAI_API_KEY", "COHERE_API_KEY", "GEMINI_API_KEY", "DEEPINFRA_API_KEY", "KIMMY_PROVIDER_*"]` | The variables a provider may be handed: exact names, or a prefix with one trailing `*`. An `api_key_env` outside the list is refused `400` by name. **Every `KIMMY_*` variable other than `KIMMY_PROVIDER_*` is refused whatever this says**, and listing one here stops the node at startup |
| `vector.provider.allowed_hosts` | `[]` | Hosts a provider may be sent to beyond the public internet, exactly as `webhooks.allowed_hosts`: loopback, link-local and private ranges are refused unless the host is named here, every resolved address is checked, and the client checks again at connect time. **An Ollama or llama.cpp on `localhost` or a LAN address needs its host listed** |
| `vector.provider.endpoints_locked` | `false` | Accept only `profile`, `byo` and `local` when a collection is configured. The places this node sends text are then the profiles below and no others |
| `[vector.providers.<name>]` | none | A provider defined server-side, with the same fields a collection's `provider` object takes (`kind`, `model`, `endpoint`, `api_key_env`, `dimensions`) as TOML keys. Held to the two rules above at startup and by `kimmyd check-config`, and closed the same way a request body is: a key the named `kind` does not define — including anything beside `kind = "byo"` — stops the node there. A collection uses it as `{"kind":"profile","name":"<name>"}` |

Keys for a provider are simplest under the `KIMMY_PROVIDER_` prefix — `KIMMY_PROVIDER_VOYAGE`, say — which the default allows without a line of configuration. A dialect's default endpoint (`api.openai.com`, `api.cohere.com`, `generativelanguage.googleapis.com`) is public and passes.

The policy is asked twice: when the configuration is accepted, and again when
the provider is built — by the worker for documents and by a search that
embeds a `query` — because a configuration also arrives by replication from
another member. Building a provider resolves nothing: the endpoint's host is
resolved, and every address checked, before each call to it, off the node's
async workers and within the 10 s connect timeout. A host that does not resolve
is a `connect` failure of that call, retried, with the provider kept; one that
resolves to a refused address is refused as below. A stored configuration this
node refuses is a permanent failure for that collection until it is
reconfigured, logged once with the variable's name or the host; a search that
needs it answers `500 misconfigured`.

**One answer inward is enough to stop embedding on that member.** The
addresses are checked before each call, and a refusal is remembered for the
configuration, so an endpoint whose name resolves to a private address even
once (a split-horizon resolver, a record changed for a moment) stops the
collection's embedding on that member until the collection is reconfigured or
the node restarts, even if the name resolves publicly again. That fails
closed, on purpose. The `ERROR` line names the host; if the address is meant,
list the host in `vector.provider.allowed_hosts`, otherwise fix the record, and
then reconfigure the collection or restart the member.
Every configure and disable writes an audit record with the provider kind, the
endpoint host or profile name, and the key variable's name.

`local` is rejected at configuration time in a default build rather than
failing later on the first write — a misconfiguration should surface when you
make it, not when traffic arrives. The reason it is not the default at all is
recorded in [Deviations](deviations.md): its dependencies pull native ONNX
Runtime — hundreds of megabytes and a separate runtime. (`fastembed` defaults
to OpenSSL too, but the `local-embeddings` feature builds it with
`default-features = false` and rustls variants instead, so this build never
pulls it.) Note the default build is **not** free of a native toolchain and
has not been since M2; that claim was corrected in [ADR-016](decisions.md).
ONNX is still gated because it is a different order of cost, not because the
build is otherwise pristine.

### Chunking

Long documents are split into overlapping windows, each embedded separately, so
a match can point at the passage that matched rather than the whole document.

Chunks overlap by `overlap` characters so a sentence spanning a boundary is
still wholly present in one of them.

The default is 2000 characters ≈ 512 tokens. **It counts characters, not
tokens** — a real token count depends on the model's tokenizer, which the
storage layer has no business knowing — and that proxy assumes prose at about
four characters per token. Dense text runs at one to two: code, JSON, CJK.
Seen live: a chunk cut at 2000 characters came to 1073 tokens and was refused
by a provider with a 1024-token input limit, on every scan, with one `WARN`
per scan as the only trace.

`max_tokens` closes that gap. When set, a chunk is also cut once its
*estimated* token count reaches it, estimated as one token per two bytes of
UTF-8 — conservative for every common script (prose ≈ 4 bytes/token, code ≈
2.5, CJK ≈ 3), so the estimate errs toward shorter chunks. Set it to the
provider's per-input limit:

```json
{ "chunk": { "max_chars": 2000, "overlap": 200, "max_tokens": 1024 } }
```

Overlap stays in characters. Existing configurations without the field keep
the character rule alone, exactly as before. A document that still cannot be
embedded is skipped and named — database, collection and `_id` are on the
`WARN`, and `kimmy_embed_failures_total` counts it (with
`kimmy_embed_provider_errors_total{kind}` naming what failed to connect,
time out or reset) — rather than stalling the
rest of the collection.

### Batching

The worker does not call the provider once per document. It gathers the
chunks of consecutive documents from the same collection into one call,
bounded three ways ([ADR-095](decisions.md)): at most `vector.batch.max_chunks`
chunks (32), at most `vector.batch.max_tokens` estimated tokens (32 768, by
the same estimate `max_tokens` above cuts on), and at most
`vector.batch.max_wait_ms` (100 ms) of waiting for company once the stream is
idle. On a backlog the next document is already there, so a batch fills
without waiting; on a quiet collection one document waits out the timer and
goes alone. A backfill has no timer — the set is known — and sends each batch
as it fills.

Why it matters is arithmetic. Measured against a llama.cpp CPU server with
~43-character inputs, 32 calls of one input took 394 ms and one call of 32
inputs took 18 ms: a round trip, tokenisation and the server's own
scheduling are paid per *call*, and a one-chunk document was a call of one.
That put a floor of one round trip under every document, and a stream of
writes arriving slightly faster than the floor allows grows its backlog
without bound — Little's law, and what a live ingest showed. Batching removes
the floor.

What batching changes on the storage side: a batch's documents land in one
commit (ADR-149), with the worker's position folded into it (ADR-125), where
each document used to be a commit of its own and the position another. What it
does not change: `put_vectors` still replaces one document's chunks,
staleness is one document's HLC, and the oplog position is recorded once the
batch has landed — or, with no batch to land, after at most a second
(ADR-125) — so a crash replays rather than skips exactly as before. A
document's chunks always share one call, so a document larger than the token
bound goes alone rather than being split. Only one collection's documents
share a call, because the collection names the provider, the model and the
prefix. A batch that fails *permanently* — a `400` for one input the model
cannot take, which the provider does not name — is taken apart and each
document sent alone, so the one at fault is skipped and named and the rest
land; a *retryable* failure holds the whole batch for its collection's next
attempt ([When a provider keeps failing](#when-a-provider-keeps-failing)).

`kimmy_embed_documents_total` and `kimmy_embed_chunks_total` still count
documents and chunks. `kimmy_embed_provider_requests_total` counts calls, so
it now climbs more slowly than chunks, and chunks over requests is the batch
size the worker is achieving. The settings are the node's (`[vector.batch]`
in `kimmy.toml`, see [Operations](operations.md#settings)), not the
collection's, because they describe the round trip this node makes. One
caveat: the `ollama` provider sends one request per input, because its
embeddings endpoint takes one, so batching saves it nothing on the wire;
every other provider takes the batch whole.

### When a provider keeps failing

A node has one embedding worker for all its collections, so a provider that
fails must not hold the worker. When a call fails in a way a later attempt may
fix (a provider that is down, a `5xx`, a `429`, a `408` or `425`, a connect or
timeout failure, a host that does not resolve, or a node whose lookups are all
busy), the worker **holds the batch for that collection and goes on with the
others**. The collection's next attempt is made from the worker's own loop,
after a delay that starts at 5 s and doubles with each failed attempt up to
300 s, and starts over at 5 s after one call is answered. Each attempt is one
provider call, bounded by the provider's own timeout; between attempts the
worker holds nothing open, so a stop does not wait on a collection that is
backing off.

While a collection backs off, its other new batches are not sent and not kept:
when its provider answers, the held batch goes first and a scan of the
collection embeds what the skipped ones would have, finding it stale the way a
rescan does. Other collections, including other tenants' on the same node,
embed as usual.

**What is held is in memory, so the debt is also written down.** A collection
that holds a batch, or has skipped one, is **marked in the store** as owing a
scan before the oplog position is recorded past the entries the work came from.
The position then advances as it always does, and a restart reads the marks and
scans the marked collections, finding what is stale and embedding it: the cost
of a restart is a scan per marked collection, and does not depend on how long
the provider has been down or how far back the oplog goes. The mark is cleared
once the collection's scan has run, or when the collection is reconfigured (its
own backfill covers it), dropped, or no longer owned by this member (its new
owner's rescan covers it; a collection that comes back to this member is a
gain and is rescanned). If a mark cannot be written the worker says so at `WARN`
and holds the position back instead, which a restart answers by replaying the
entries since; it goes on as soon as the mark is written.
`kimmy_task_progress_age_seconds{task="embedding_worker"}` rises while a
collection backs off and nothing else embeds, as it did for the old retry (see
[Operations](operations.md#a-gauge-is-only-as-fresh-as-its-writer)); a flush
that only held a failing collection's batch does not reset it.
Documents are only held for a **retryable** failure: a failure that will not
clear by itself is skipped and named, as below.

---

## Supplying your own vectors

With `byo`, nothing populates the shadow collection unless you do. Embed
however you like, then store the result against the document it came from:

```bash
curl -XPUT localhost:7878/v1/db/shop/coll/orders/docs/42/vectors -H "$A" -d '[
  { "chunk": 0, "vector": [0.01, -0.22, …], "text": "first chunk of the document" },
  { "chunk": 1, "vector": [0.44,  0.10, …], "text": "second chunk" }
]'
```

```json
{ "stored": 2, "_id": "42" }
```

To ingest client-supplied vectors for many documents in one atomic commit, send
an array of up to 1,000 `{ "_id", "chunks" }` entries to the bulk route
([ADR-294](decisions.md)):

```bash
curl -XPOST localhost:7878/v1/db/shop/coll/orders/vectors/bulk -H "$A" -d '[
  { "_id": "42", "chunks": [{ "chunk": 0, "vector": [0.01, -0.22, …], "text": "order 42" }] },
  { "_id": "43", "chunks": [{ "chunk": 0, "vector": [0.44,  0.10, …], "text": "order 43" }] }
]'
```

```json
{ "documents": 2, "stored": 2 }
```

The bulk route is **all or nothing**: every `_id` (JSON or Extended JSON),
duplicate `_id`, vector width, searchability, and source-document existence is
checked up front, all chunk records are encoded outside the write lock, and the
batch lands in one transaction. One thing can be left out of it: the set of a
document whose text changed meanwhile, in a collection that the server embeds
(see below). An empty array `[]` returns
`{"documents": 0, "stored": 0}` once the collection's vector configuration is
verified.

**The body is the complete set of chunks for that document.** Anything
previously stored under it and not named here is removed — the same replace-all
semantics the embedding worker uses, and the only ones that stop a shortened
document from leaving orphan chunks that still match text it no longer contains.
The replacement is one transaction, however many chunks the body holds: a
failure part way through leaves the previous chunk set untouched, never a
document holding some chunks from each version.

The server fills in the rest of each record: which document it belongs to, and
the document's current HLC. That second part is why staleness detection keeps
working for `byo` exactly as it does for a server-side provider — the version a
chunk was derived from is the document's own, not something a client could get
wrong. It also stamps each record with the `byo` configuration's fingerprint, so
if the collection later switches to a server-side provider, every member reads
the client's vectors as made under another configuration and the new provider
replaces them ([ADR-203](decisions.md)). Vectors stored this way into a
collection the server embeds carry no configuration fingerprint, and carry the
fingerprint of the text the document held when they were stored: they stay
until the document, its text among it, or the collection's configuration
changes.

| | |
|---|---|
| `GET` | Read back what is stored for one document |
| `PUT` | Replace the whole set |
| `DELETE` | Remove every chunk for that document (see below) |

In a collection the server embeds, the vectors are the server's: a `DELETE`
served by a member that holds all of a document's chunks is followed by the
server's own vectors of the stored text. So is a `PUT` of no chunks served by
such a member, and a `PUT` whose document's text had moved by the time it was
stored. In a `byo`
collection deleted vectors stay deleted. A `DELETE` and a `PUT` made on two
members at once are concurrent writes, and the newest stamp wins: a `DELETE`
served by a member that has not yet received a newer `PUT`, and whose clock is
behind, loses to it, and the newer set stands.

**A document's vectors are one set at a time on every member.** Each `PUT` makes one set, with an id of its own,
and a set is ordered by the version of the document it was made from and then by that id. A member that holds a
set refuses a lower one that arrives from another member, and a higher one replaces it whole, so a later `PUT` of
fewer chunks leaves no chunk of the longer set behind on any member. A `DELETE`, or a `PUT` of no chunks, leaves an
empty set in the first chunk's place that says this version of the document has none; a read of the vectors never
shows it. A `PUT` or a `DELETE` that would be lower than the set a member holds, because the vectors came before the
document, is answered `503 document_not_here` (retry class `wait`) and changes nothing, and so is a `DELETE` through a
member that holds no record of the document at all.

**`PUT`s of one document at the same time** are all answered `200` where the document is there, and the set that was
stored last stands, whole. So it is with a change of the document between them: the set is stored for the version that
the member holds when it stores it. **Where the server embeds the collection and the text changed in between**, the set
is not stored for the new text. The answer is `200`, the set is not in the count of `stored`, and the vectors are the
server's own: those of the new text, or the older ones until it has made them. In a batch that goes for each document by
itself, and the answer does not say for which one: `stored` is less than the number of chunks that were sent.

Requires `write` on the collection — this is derived data about a document you
can already write, not an administrative act. The document must exist (there is
no HLC to attach otherwise, so a missing one is `404`), and every vector must
match the configured `dim` or the request is `400`. So is a vector whose
squared length is not a finite 32-bit float (a component of 2^64, about
1.8e19, or more, or squares summing past `f32::MAX`): the exact scan scores it
0, and the graph's distance between two vectors with a component of 2^64 or
more is NaN, on which the library panics at a search for such a vector
itself. A query vector is held to the same test,
and a provider's answer holding one is refused as unusable
([ADR-241](decisions.md)).

`stored` in the answer is what was stored. It is `0`, with status `200`, where
the document still holds data that a drop of the collection removed and this
member has not yet swept, and where the text changed while the request ran in a
collection that the server embeds; a document that is gone answers `404`. A
client's vectors that were made from removed data are removed
([What a drop removes from the vectors](#what-a-drop-removes-from-the-vectors)).
**The server cannot make a `byo` vector again: such a document has no vector
until you write one.** `GET` answers no chunks for a deleted document. During a
point-in-time restore (`kimmyd restore --until`), if a `byo` document's vectors
at the target cannot be put back, the restore stops and lists every affected
document unless `--allow-missing-vectors` is passed; see
[Vectors during a point-in-time restore](operations.md#vectors-during-a-point-in-time-restore).

---

## Staleness, and why re-embedding is idempotent

Each `VectorRecord` carries the **HLC of the source document** it was made from,
and the **fingerprint of the configuration** it was made under:

```rust
struct VectorRecord {
    source: DocId,       // the source document
    chunk: u32,          // which chunk
    source_hlc: Hlc,     // the version this was embedded from
    source_oldest: Option<Hlc>, // the oldest data the text was made from
    source_lives: Vec<Stamp>, // the lives of the document it was made from
    vector: Vec<f32>,
    text: String,
    config: Option<u64>, // the configuration this was embedded under (0.43.0)
    text_fp: Option<[u8; 16]>, // the text this was made from (0.62.0)
}
```

`config` is internal: no API response carries it. A client that reads the
shadow collection directly sees it as an `int64`, which may be negative: it
holds the fingerprint's 64 bits in a signed integer, since BSON has no unsigned
64-bit type.

`text_fp` is a fingerprint of the whole text the document's embedded fields
gave, before it was cut into chunks (XXH3, 128 bits; every chunk of a set
carries the same one). It is `null` in a `byo` collection, and a record without
the field does not read. It is needed because a version does not always say
what the text is: under merge policy `field` a record's HLC is the newest write
merged into it, so an older edit of the text that arrives after a newer edit of
another field changes the text and leaves the HLC.

`source_lives` says which lives of the document a set of chunks was made from,
and it is the same on every chunk of a set. A document of merge policy `field`
can have more than one life: an `_id` that is deleted and inserted again begins
a new one, and a delete ends every life that had not seen it. A record's version
is the newest write merged into the document, which can be a write to a life a
delete had ended, so the version alone does not say which life a vector is of;
the list does. It holds the whole stamp of every life that was alive in the
state the set was made from (usually one), and it is empty in a collection of
merge policy `document`, which has no lives. The server fills it from the same
read that gives the version and the text, and a client never supplies it: a
`PUT` of vectors whose body names it is refused (`422 bad_request`, as any
field the route does not define is), and the vectors of a client are
stored with the lives of the document as the server reads it. Like `text_fp`, a
record without the field does not read.

**A vector record of a life this member has not heard of is held aside**
([ADR-287](decisions.md)). Under the `field` merge policy a member that lags
can meet two sets of one document that it cannot rank: a set made from a life
it holds, and a set made from a life that began after a delete or an insert it
has not received yet. The order of sets would rank them by version, and the set
of the life the member lacks could lose there and never be offered again. So a
record that arrives from another member, by an entry, a snapshot page or a
converge, and names a life this member has not heard of is not stored: it is
kept aside, with its entry, which this member serves onward. It is not searched
and it removes nothing; only the rules below take it off the side. While it
waits, a search on this member serves the document's older set, if it holds
one. A life is heard of when the stored
state of the document holds it, alive or ended, or when it is older than what
the state still records. A member that holds no state of the document has heard
of none of its lives. A client's put on this member is never held aside.

- **Once every life it names is heard of,** in the same commit as the write
  that brought them or at the next retention pass, a record aside is offered to
  the vector collection as if it had just arrived: it is stored, or it is
  refused and named, and it leaves the side either way, unless it would be kept
  aside again (below).
- **The side holds one set of a document for each list of lives:** a lower set
  of the same lives is refused and named `LowerThanTheSetHeld`.
- **A whole-database snapshot carries the side,** in the form of stored rows,
  and so does a backup. A page never ends between a stored row and the rows aside
  at its key. A scoped snapshot and a converge do not carry it; they grant no
  coverage of the entries.
- **The retention pass**, in short transactions and a bounded number of rows a
  pass, stores what can be stored, and removes a record aside whose collection
  or parent is gone or that is made from what a drop ended. While a snapshot
  pull is in flight it does only the latter. Of a document this member holds no
  state of, it removes one only after it has been aside on this member longer
  than the join retention and the clock bound, with no snapshot pull in flight,
  and names it `MadeFromEndedLives`; its time aside starts again at a restore.
  The records of one document are judged by the newest arrival among them and
  removed together, so no part of a set is left to be stored alone.
  It never judges a life by its stamp. A record of a document whose state this
  member holds, naming a life newer than what the state has dropped, waits
  until the document is written again, its collection goes, or a drop makes it
  history: that life may yet arrive.
- **A drop** of the vector collection, its parent or the database removes what
  it held aside.
- **A rewind** removes the records aside stamped above its target, and those it
  restores as stored, and never stores a set of a life the document, as the
  rewind leaves it, has not heard of.

Where two sets name different lives and neither's lives are a subset of the
other's, the lower is kept aside too, and offered again at the next write of the
document, when the higher one's life may have ended. A write that ends a life
with no delete (of two first inserts of one `_id`, the older is lost) removes a
held set whose lives are all ended, with no marker. **The side is therefore not
empty at rest:** while both lives stand, as two upserts' lives do for good, the
lower set stays aside. It holds at most one set per list of lives of a
document, and only until the winning set goes, a set naming both lives is
stored, the lives end, or the collection goes. `kimmy_vector_rows_aside` counts
it, so a member can read non-zero with nothing wrong, and
`kimmy_vector_aside_total{outcome}` says what became of each record:
`collected` counts the records the retention pass removed (their collection or
parent gone, history, or their lives never heard of) and those a drop's purge
removed. A row of the side that does not decode is logged, skipped and counted
in `kimmy_vector_aside_unreadable_total`, which reads 0 unless a side row is
damaged.

A set a member refused or lost this way under 0.63.x, before its upgrade to
0.64.0, is not judged again: the upgrade starts the side empty. Putting that
document's vectors again through the client route heals it across the cluster,
as it did on 0.63.x.

The version does the work of a queue:

- **Staleness is a comparison, not a state machine.** If a document's current
  HLC exceeds its vectors' `source_hlc`, or equals it and its text is not the
  one `text_fp` names, the vectors are stale. A vector made from an HLC above
  the document's is left: this member has yet to take the write it was made
  from. Nothing tracks pending work; the answer is derivable at any moment from
  what is stored.
- **A vector that arrives from another member is checked too.** A member that
  lags can make or remove a vector from the older text, under the same HLC.
  Where a vector's record arrives, by replication or in a snapshot, and leaves
  a document's set stale on this member, the collection is marked and the member
  that makes its vectors embeds the stored text again. No member refuses a
  chunk for its text. While two members both take themselves for the owner and
  one of them lags, each can embed over the other; it ends when the lagging one
  receives the edit it lacks.
- **Re-processing is free.** Replay the same oplog entry twice and the second
  pass sees vectors already at that HLC and does nothing. That is what makes the
  worker safe to restart, and safe to run behind an at-least-once log.
- **A configuration change is visible on every member.** The document's HLC
  cannot see one, since configurations do not touch documents, so a record
  also says which configuration made it: a fingerprint of the whole
  configuration (provider and model, `dim`, `fields`, chunking, prefixes,
  metric, and the provider's `endpoint` and `api_key_env` too, so moving an
  Ollama server to another host or renaming the key's variable re-embeds the
  whole collection). A record whose fingerprint is not the collection's
  current one is stale wherever it is read, so a reindex that stopped part-way
  is finished by whichever member next scans the collection, and what it had
  already re-embedded is not sent again ([ADR-203](decisions.md)).
- **A record with no configuration fingerprint** (written by a client into a
  collection the server embeds) is judged by its HLC and its text
  alone, except in a *forced* scan, which re-embeds it: a configuration
  change's own backfill on the member that owns the collection, and the
  recovery of a lost stream position, each unless this member has already
  completed a scan under the current configuration (a replayed entry, say);
  and an ownership rescan on a member that completed a scan under an earlier
  configuration and has not yet processed the change. Nowhere else: not on the
  stream, not in a deferred re-check, and not in an ownership rescan on a
  member with nothing recorded.

**What is embedded is the document this member stores.** A change in the
stream only wakes the worker and names the document: the worker reads it once
and embeds that, not the copy the change carried, which under merge policy
`field` can differ from what the member holds
([ADR-077](decisions.md), addendum). A delete removes a document's vectors where
nothing live stands under the `_id`; where the document was inserted again, it
removes only the vectors older than the delete.

The worker records its oplog position **after** doing the work, never before.
Crashing mid-embed replays the entry; crashing after writing vectors but before
recording the position also replays it — and the HLC check makes that a no-op.
Recording the position first would silently skip documents instead.

It also records it **by deadline, not per entry** (ADR-125). The position is
held alongside the batches and written with one — or, when there is nothing
to embed, after at most one second. Every entry moves the position, including
the ones the worker has nothing to do with: a collection with no vector
configuration, a document another member owns, a delete. Written per entry,
each of those was a commit and an fsync of its own on every member — a
1,000-document bulk on a three-member cluster running 0.20.0 converged in
3–5 s and then had every member committing at ~18/s for about 75 s. Held, a
burst of any size is one position write. What holding costs is that a
restart re-processes up to a second of the stream, which the idempotence
above makes a handful of reads.

A provider failure that could plausibly succeed on retry — a transport error, a
rate limit, a `5xx`, a `408` or a `425` — is retried after a delay rather than advanced past
([When a provider keeps failing](#when-a-provider-keeps-failing)).
A failure that will fail identically forever — a wrong dimension, a missing API
key — does not, because retrying it would stall every document queued behind it.
A document the provider refuses **as input** (`400`, `413` or `422`) also loses
the vectors it held from another configuration, but only when its batch, once
refused and taken apart to send each document alone, stored successes on both
sides of it: the provider was taking this configuration's input just before
the document and again just after, so the refusal is the document's, and its
old vectors can never be replaced. A success on one side only, or in another
batch, does not count, since a provider can go bad or come good at any call (a
key that expires answers `400` to everything from then on), and while it is
failing nearly every call it receives is inside such a split. A refused
document that is first or last in its split therefore keeps its vectors. They may be
another model's, in another vector space; they may also be perfectly good (the
fingerprint also moves with the endpoint, the key's variable, the metric or
the query prefix), which is why nothing less than a refusal of the document
itself removes them. Every other failure removes nothing: a missing key, an
authentication or `404` answer, a wrong width, an unusable answer, a refusal
every document meets, and a document refused on its own (a deferred re-check,
a collection of one), where nothing shows the provider works. Vectors from the
current configuration, only behind the document, always stay. A `WARN` names
the document and the chunks removed. The refused document then has no vectors,
so every later scan sends it again, as it does any document that has never
been embedded.

---

## What a drop removes from the vectors

A member that has not yet heard of a collection's drop can go on writing vectors
of the old documents. So each chunk records the oldest data its text was made
from (`source_oldest`), and a member takes no chunk made from data its drop of
the collection removed, whenever the chunk was written and however it arrives: a
client's write, replication, a snapshot or a restore. A sweep after a late drop
removes such chunks too, and a new vector collection starts from its
collection's drop ([ADR-231](decisions.md), addendum).

- **Vectors the server makes** are made again from what is stored.
- **Vectors a client supplies (`byo`) are not.** The document has none until the
  client writes them again. Each such document is logged at `INFO` with its
  database, collection and `_id`, and counted
  (`kimmy_vector_client_vectors_removed_total`).
- **A document that holds only its `_id`** (merge policy `field`) is judged by
  when it was made. A `byo` vector of one made before the drop goes with the
  document, or is refused where the drop has been heard. Where a later write
  keeps such a document, it loses the vector written before that, as a document
  with older fields does; the client writes it again.
- **A member that makes a collection over vectors it already held,** or raises
  the floor that collection is made with over them, checks them before they can
  be read. Until it has, a search leaves out what the check will
  remove, so it can answer fewer than `k` hits, reading a document's vectors
  leaves them out too, and reading `<collection>.__vectors` by name (a
  `find`, a `$lookup`, a change stream's open, a webhook's registration) is
  refused with `503 vectors_settling`; retry.
- **The same refusal answers where the vector collection stands and its
  collection does not.** Nothing bounds how long that lasts. A schema change
  addressed to the name is not refused, so where the collection never arrives,
  drop the vector collection by its name.
- **A drop that reaches a member late, on a collection that stands, refuses
  nothing.** The member's sweep removes a document's old vectors in the commit
  that removes or thins the document. Until the sweep, or its pass over the
  vector collection, reaches a vector, a read by name, a search or a vectors read
  can still answer it.
- **What still holds the text** until retention removes it: the operation log, so
  a change stream on the vector collection can replay it, and backups.

---

## Throughput, and why more nodes do not embed one collection faster

A collection is embedded by exactly one node at a time: the member its
`"{db}/{collection}"` key assigns by rendezvous hash, the same function that
assigns webhook delivery and TTL expiry ([ADR-077](decisions.md)), among the
members that may own it: not one that is catching up, and not one whose worker
is switched off ([ADR-201](decisions.md)). A collection whose ownership moves to
a member is rescanned there once the move has held for thirty seconds, so what
the previous owner had deferred is not lost; so is every collection a member
owns when its worker starts, since what was deferred before a restart went with
the process and the recorded position has passed it (in a cluster only: a
single node never defers). A rescan embeds what each document's own check says
is stale or missing, so a collection the previous owner kept up costs reads, not
provider calls. Those reads hold in memory only the collection's document ids
while the scan runs, and leave redb's page cache holding the pages they touched:
about 1.65 times the collection's stored bytes (measured, 16.9 MiB for 2,000
documents of 5 KiB), whatever the size of the rest of the store, and never more
than the `storage.cache_bytes` bound. A rescan is not what makes a member's
resident memory climb after a restart; the cache filling for the divergence
checks and the serve walks is, and the rescan only happens to run in the same
minute. That check sees a configuration change as well as a document
change, since each record says which configuration made it, so a reindex the
previous owner left unfinished, because it stopped or left part-way through, is
finished by the member that takes the collection over, and the documents the
owner had reached are not sent again ([ADR-203](decisions.md)). A scan asks
again, before each batch, whether this member still owns the collection, and one
that no longer does stops there without recording anything, so a reindex under
way when ownership moves is not sent twice, beyond the batch in flight; a forced
one goes on only for records with no fingerprint, which the new owner's rescan
trusts. A member that owns the collection again at its next ownership check,
after losing it for a moment, counts that as a gain and rescans it once the
gain has held, which finishes what its scan left. Two members that each believe
they own the collection, across a partition, both scan it. Records with no
fingerprint cannot say, and a rescan re-embeds them only on a member that
completed a scan under an earlier configuration and has not yet processed the
change itself (a member that sees a change backfilled by another member forgets
which configuration it last scanned under); otherwise, an unfinished reindex of
such records is not finished until each document changes or the configuration
is set again. Every
member sees every write, but only the owner calls the provider for it; the
others hold the write against the owner leaving and otherwise let replication
bring them the vectors. That is what keeps a three-member cluster's provider
bill at one times the corpus instead of three.

The consequence for sizing is structural. **Adding members does not raise the
rate at which one collection is embedded.** Its owner's worker is the whole
pipeline — one batch in flight at a time, against one provider — and the
provider is the bound. What more members buy is more *collections* embedding
at once, because ownership spreads them across the member set. A deployment
whose load is one large collection should size the provider for that
collection's arrival rate and, if the provider is local, give it the cores;
a deployment with many collections can spread them by adding members, or pin
embedding to designated members with `[vector] worker_enabled = false`
everywhere else.

---

## Search

```http
POST /v1/db/{db}/coll/{coll}/vector_search
POST /v1/db/{db}/coll/{coll}/hybrid_search
```

```json
{
  "query": "how do I rotate a token",
  "k": 10,
  "filter": { "status": "published" },
  "per_document": 1
}
```

Send `query` text to have the server embed it, or `vector` to supply a
pre-computed one. A `byo` collection must send `vector` — the server has no
provider to embed the query with, and says so rather than returning an empty
result that looks like "no matches".

`k` defaults to 10 and is clamped to the range 1 to 1,000 rather than refused:
`0` is read as `1`, and a larger value succeeds and answers with 1,000 hits at
most. A search has no "window of nothing" the way `find`'s `limit: 0` does.

Two refusals look alike from a distance and answer different questions. A
collection with **no vector configuration** — `POST …/vector` was never called
on it — is refused **`400 bad_request`**, and the message names that route:
no search can succeed there, however many documents it holds, until embedding
is enabled. A collection that **is configured but has no vectors stored** —
ingestion never ran, or has not caught up — is refused **`409 no_vectors`**
rather than answered with an empty result: an empty result and "nothing
matched" are indistinguishable to a caller, and the difference is between
refining a query forever and learning that ingestion never happened. The first
is fixed by configuring the collection; the second by letting the worker catch
up or, on a `byo` collection, by supplying vectors.

**A third, `500 misconfigured`, sits behind the second and is easy to mistake
for it.** The provider is built only after those two checks pass, so a node
that cannot build it — the environment variable named by `api_key_env` is
unset here, the stored configuration is one this node's policy refuses, or it
names a profile this node does not define — still answers `409 no_vectors`
while the collection is empty, and the same missing key is why it is empty:
the worker needs the provider too. `500 misconfigured` appears once vectors
exist and a search asks the server to embed `query` text — after a client
`PUT` them, after they replicate in from a member that could embed, or after
a key that used to be set goes away. So a `409` on a collection that never
fills is a provider question, not an ingestion one, which is what its message
means by *check the server log for embedding provider errors*: the refusal to
build is logged there with the variable's name or the host. A request that
carries its own `vector` never builds a provider and never sees this at all.

`filter` is an ordinary query-language document. It runs first, and its matching
ids restrict the search — which is what lets semantic search compose with
structured querying instead of being a separate world. A `$expr` in it that
cannot be evaluated against a document fails the search with a `400`, as it
fails a `find` ([Query language](query-language.md)).

It is planned the way a `find` is: a filter that pins `_id` is a primary-key
read, a filter on an indexed field uses the index, anything else scans the
collection — every candidate rechecked against the full filter either way —
and only the ids are kept. The filter is read once, in the order the access path
finds cheapest, so a filter that rejects most of a large index range does not hold
its keys or read it again. The ids a filter admits are held in the node's
aggregation memory pool past the first 10,000 (about 126 bytes an id for an integer
or ObjectId `_id`): a filter that admits more than a request may hold is refused
`413 answer_too_large`, and a full pool is waited for by a search that is the older
holder, up to the request's deadline, and then `503 timeout`; the youngest holder is
refused at once ([Operations](operations.md#aggregation-memory)).
Narrow the filter. An index on a field that searches
filter by speeds the search up exactly as it speeds up `find`, and `find` with
`explain: true` on the same filter shows which strategy the search will get
([Indexes](indexes.md#did-it-get-used)).

What happens next depends on how many documents the filter admitted:

- **At most 1,000**: the search reads those documents' chunks from the shadow
  collection by key — a document's chunks are one contiguous run under its
  encoded id, and a chunk counts as the document's when its record names the
  document — and scores them exactly. The cost is the size of the admitted set, not the
  collection, and the answer is exact whichever path the collection would
  otherwise take.
- **More than 1,000**: the search runs as it would without a filter, exact
  scan or graph walk, and discards hits outside the set. On the graph the walk
  is widened by the share of the collection the filter admits — about
  `2 × k × chunks / admitted` candidates, never fewer than eight times the
  unfiltered walk and at most 8,000 — so that discarding still leaves `k`; a
  walk that comes back short is retried once, widened by the share of its own
  candidates the filter admitted (at least four times the first width, and the
  widest when it admitted none), and a second short one gives way to reading
  the admitted documents by key, so the search returns `k` whenever `k`
  admitted documents have vectors ([ADR-241](decisions.md)). Measured at
  100,000 documents of 384 dimensions, with 1% to 10% of them admitted: `k` of
  `k`, recall 1.000 against the exact filtered answer, 9 to 33 ms. An
  unselective filter discards little, which is what makes this the right
  direction for it — unless it refuses what is nearest the query: with the
  fifth of 100,000 documents nearest the query refused and the rest admitted,
  even the widest walk comes back short, and the search reads the 80,000
  admitted documents by key, exactly, in about 2.5 s. Reading by key stops at
  the request's deadline and answers `503` `timeout`, as a request that ran
  out of time does.

The boundary is a count rather than a fraction of the collection because the
first direction's cost does not depend on the collection: a thousand
documents' chunks read by key is the same work over a million documents as
over two thousand. Below it the join is bounded and exact; above it the set is
large enough that a graph walk finds mostly admitted candidates. A filter that
admits nothing returns nothing without touching a vector. The rule and its
alternatives are [ADR-102](decisions.md).

`per_document` caps how many chunks of one document may occupy result slots.
Without it, a single long document can fill every slot with its own chunks.

### Hybrid search

`hybrid_search` runs a dense (vector) and a lexical (Okapi BM25) search, then
fuses them with weighted **Reciprocal Rank Fusion**:

```
score(d) = w_dense / (60 + rank_dense(d))  +  w_lexical / (60 + rank_lexical(d))
```

RRF ranks by *position*, not raw score, which is what makes it work across two
signals whose scores are not comparable — a cosine similarity and a BM25 score
have no shared scale.

Each half is retrieved 4× wider than `k` before fusing, so a document ranked
moderately by both can beat one ranked first by only one.

`filter` restricts both halves: each ranks only the chunks of the documents the
filter admits, so a hybrid search never returns a document its filter excludes.

The lexical half scores chunks with **Okapi BM25** (`k1 = 1.2`, `b = 0.75`)
using Lucene non-negative IDF (`ln(1 + (N - df + 0.5) / (df + 0.5))`),
computed in a single scan over the admitted non-empty chunks. Pre-filtering
runs before tokenization, so excluded documents never leak into corpus
statistics (`N`, `avgdl`, `df`). Chunks are tokenized by lowercasing
alphanumeric runs without a persistent inverted index or language-specific
stemmer. Recorded in [Deviations](deviations.md).

#### Tuning the fusion

Two optional request fields adjust how the halves are combined:

```json
{
  "query": "how do I rotate a token",
  "k": 10,
  "weights": { "dense": 0.85, "lexical": 0.15 },
  "min_overlap": 1
}
```

`weights` scales each half's contribution before the sum. Both weights must be
`>= 0` and they must not both be zero; anything else is a `400`. Only their
ratio matters — `0.85/0.15` and `17/3` rank identically — since the scores are
compared with each other and never against a threshold. The default is
`{ "dense": 0.85, "lexical": 0.15 }` (omitting either field inherits its own
default). Pass `{ "dense": 1.0, "lexical": 1.0 }` explicitly for equal-weight
RRF. A weight of `0` switches a half off entirely, which is a convenient way to
see what the other one is contributing.

`min_overlap` is the number of **distinct query terms** a chunk must contain
before it counts as lexical evidence at all. A chunk sharing fewer terms than
that with the query is dropped from the lexical ranking before fusion (while
still contributing to BM25 corpus statistics `N`, `avgdl`, and `df`); if the
query itself has fewer distinct terms than `min_overlap`, the query's count is
used instead, so a one-word query is never gated to nothing. Must be `>= 1`
(a `400` otherwise); the default is `1`.

The gate removes *evidence*, not documents: a document dropped from the lexical
half that the dense half ranked still receives its full dense contribution and
still appears in the result. Only the lexical term of its score is gone.

**Why the defaults are 0.85 / 0.15 and `min_overlap = 1`.** Under the earlier
term-overlap scorer and equal-weight RRF, frequent words carried the same
weight as rare identifiers and hybrid search recalled less than dense-only
vector search. Replacing term overlap with Okapi BM25 (IDF + TF saturation +
length normalization against `avgdl`) and weighting RRF toward the dense half
at `0.85 / 0.15` with `min_overlap = 1` improved hybrid Recall@10 over
dense-only search across tested embedding models — see [ADR-094](decisions.md)
and [ADR-289](decisions.md).

### There is no minimum score

k-NN returns the `k` nearest vectors, and "nearest" does not mean "similar". A
query against wholly unrelated content still returns `k` results, with scores
near zero. **Callers must threshold themselves.**

### A repeated `query` is not guaranteed the same scores

A search that sends `query` text embeds it through the provider on every
request, and a provider may return a slightly different vector for the same
text on repeated calls. The stored vectors and the scoring are deterministic;
the query vector is the one input the server does not control. So two
identical searches, on identical data, can answer with scores that differ in
the low decimals — the whole result set shifted together, since one query
vector scored every candidate — and a ranking that is normally unchanged. On
a cluster this shows as one member's scores differing from the others' on
one repetition and agreeing on the next: whichever member embedded the query
that time is the one that shifted, not the one that holds different data.
Nothing here promises otherwise, and a test that compared two such searches
byte for byte would be testing the provider, not the server.

**A client that needs reproducible scores supplies the query vector itself.**
A request carrying `vector` never builds a provider ([above](#search)); the
same vector against the same data scores identically on every call and on
every member, by construction — that is `client-supplied-vectors`, and it is
the form to use for a regression suite or for comparing members. The one
determinism the server *does* promise about a server-embedded query is
within the request: the approximate and the exact path agree on the nearest
neighbour with a byte-identical score for the same query vector
([below](#how-this-is-verified)).

---

## The two search paths

Search is either an exhaustive scan or an approximate graph walk. Callers do not
choose, and cannot tell which ran except by speed.

```mermaid
graph TD
    Q["vector_search"] --> A{"IndexCache::access"}
    A -->|"metric is dot"| E["Exact scan<br/>score every vector"]
    A -->|"< min_vectors_for(dim)"| E
    A -->|"build failed"| E
    A -->|"otherwise"| H["HNSW walk<br/>candidates only"]
    H --> S["Rescore from storage"]
    E --> R["Top k"]
    S --> R

    style E fill:#4a5568,color:#fff
    style H fill:#2b6cb0,color:#fff
```

The exact path scores every stored vector — O(n), no recall loss, no index to
keep consistent. It is both the path small collections take and the **oracle**
the approximate path is tested against. It holds only the best `k` while it
scans: a bounded set with the per-document cap applied as chunks arrive, so
its memory is the size of the answer rather than of the collection. After a
cold unfiltered exact scan, `IndexCache` caches the collection's vectors in a
contiguous generation-pinned `f32` buffer with precomputed L2 norms under the
same `vector.index_cache.max_bytes` budget (capped at half the budget and
evicted LRU before any HNSW graph), so repeated exact searches score directly
in RAM with zero staleness and hydrate only the winning `<= k` rows
([ADR-294](decisions.md)). One search at a time packs a collection, and only
when the budget has room for the whole buffer, which it takes before the first
vector is read; the other searches scan as they would without it, and none
waits. Where the buffers of all collections do not fit, one that is in use stays
for eight times as long as it took to pack before another takes its place, and
none makes way for a collection that was last written to while it was packed
([ADR-316](decisions.md)). The lexical half of hybrid search is ranked the same
way. Ties on score are broken by the chunk's key, so equal scores come back in
a stable order.

The approximate path walks an HNSW graph. Crucially, the graph only supplies
*candidates*: every candidate is then re-scored using the exact metric, and a
candidate whose record no longer exists is skipped. When the in-memory graph is
fresh (`built_generation == vector_generation`), candidate re-scoring reads the
vector directly from the graph's in-RAM point table and hydrates only the
winning `<= k` rows from storage in one generation-checked read transaction
(skipping the stored `"vector"` array in O(1)); when a write has landed since
the build or the graph was reloaded from a disk snapshot, candidates are
re-scored from raw BSON in storage and only the winning `<= k` rows are
hydrated ([ADR-294](decisions.md)).

### When each is used

`kimmy_vector::IndexCache` owns that decision — one place, not scattered through
the search path. It is held in the server's shared state, so one graph serves
every request rather than being rebuilt per query.

| Rule | Threshold | Why |
|---|---|---|
| Minimum size | Dimension-aware `min_vectors_for(dim)` (`2,000–10,000`: 10,000 at 384D, 8,000 at 768D, 6,000 at 1024D, 4,000 at 1536D, 2,000 at 3072D) | **Measured** ([ADR-298](decisions.md)). With the warm generation-pinned `PackedVectors` cache, exact search beats HNSW in latency, concurrent throughput, RAM (2×–4× lower), and recall (100%) with zero build cost up to ~24 MiB of packed floats |
| Staleness detection | a per-collection generation counter | Counting vectors would be O(n) per query, and a count cannot see a delete-then-add that leaves the total unchanged. A counter is exact and free |
| Rebuild interval | 30 s | Rebuilding per write would rebuild continuously under load, and each rebuild is O(n log n) |
| Build failure | fall back to exact | An optimisation that cannot be built must not fail a query |
| Memory budget | an eighth of the member's memory, at least 512 MiB, across collections | `vector.index_cache.max_bytes`. When a new graph would exceed it, packed vectors go first, and the least recently searched graphs only where that is not enough; a graph larger than the whole budget is held anyway, once, with a warning |

The "too small" verdict is cached under the same rule as the graph. The count
behind it is O(n), so recomputing it per query would make the check that exists
to *avoid* a full scan perform one.

### What a build costs, and where it runs

A build reads only each chunk's key and vector — never its text — and lets
each vector go as the graph copies it in, so its peak is one copy of the
vectors plus the graph's own bookkeeping, and a sample of 128 vectors kept
back for the reachability probe. Earlier it materialised every record whole
and held the lot until the probe had run, which made a rebuild's peak the
graph plus the entire shadow collection, every staleness window under writes.

It runs **off the request** ([ADR-245](decisions.md)). A search that finds no
usable graph queues a build and is answered at once; the build — 4.3 s at
4,000 vectors of 384 dimensions, minutes at tens of thousands
([Benchmarks](benchmarks.md)) — the count that decides whether the collection
is worth one, and the save run on builder threads, at most
`vector.index_cache.build_concurrency` at once (one by default), one build per
collection, under a per-collection lock. The lock every collection's entry
lives in is taken only to look and to install. Meanwhile a search is answered
by the graph the collection already has, under the staleness rule above, and
only with none at all by an **exact scan**: at most two scans of one
collection at once, a fixed number rather than a setting, since each scan of
100,000 vectors of 384 dimensions takes about 1.4 s of a core and the
build needs the rest; a search awaits a turn, holding no thread, and the scan
reads, only until the request's deadline, and answers `503` `timeout` past it.
A graph a previous process saved is served at once and judged by a builder,
which counts the collection and either re-stamps it at the generation the
process started at, before any write it made, or rebuilds it. A builder lets go of the store before it saves, so
the node's stop never waits for a save. Before 0.52.0
the build ran in the search that asked for it, which waited for it, and so did
every other search of that collection, past the request's timeout; before
that, the build held the cache lock, and a rebuild of one collection stalled
vector and hybrid search on every collection the node serves.

The graph is built by `hnsw_rs` 0.3.5, kimmydb's copy of it with two functions
added and one changed ([ADR-241](decisions.md), [ADR-316](decisions.md)). After the inserts the build reads layer 0 and
links every point the library's insertion left with no edge into it, or
outside the entry point's component, from its nearest linked points: such a
point is one no search returns. A component whose searches return only one
another, so that no search offers it a linked point, is bridged both ways to
the nearest linked points found by reading them all. Then it asks a sample of 128 stored vectors
to find themselves, and warns when 8 or more do not. A build is retried, in
another insertion order, only if the linking leaves a point cut off, which no
measured build has. Each attempt's order is a shuffle of the chunk keys seeded
by the attempt, so below 500 vectors a collection's graph is the same on every
member and every run. From 500 on several threads insert at once, and two graphs
of the same vectors differ in some of their links, as two orders would.

For collections of at least 500 vectors, insertion seeds the first 64 points
sequentially to build a clean upper-layer skeleton and then fans out across the
threads of a `std::thread::scope` pulling 16-point chunks with stop checks on
every chunk, using snapshot-compatible 8-lane SIMD `DistCosine`/`DistL2` distance
kernels without adding a `rayon` dependency ([ADR-294](decisions.md),
[ADR-298](decisions.md)). **The threads follow the processors of the member**: all
but one up to four threads, and half of the processors where there are more than
eight ([ADR-316](decisions.md#adr-316--vector-builds-and-the-two-caches-follow-the-machine)), and a build goes on without the
threads that the system refuses.
Below 500 vectors, insertion stays sequential so small graphs remain completely
deterministic.

### What a resident graph costs, and the budget it lives under

A graph costs, approximately,

```text
bytes ≈ chunks × (dim × 4 + 5,000) + Σ (key length + 24)
```

— the vectors the graph copies in, about 5 KB of `hnsw_rs` bookkeeping per
node (neighbour lists and per-layer tables; **measured** under a counting
allocator at 64 and 384 dimensions, and the same at both — it does not vary
with width), and the key table that names each node. That is **6.5 KB per
chunk at 384 dimensions and 11 KB at 1,536** — roughly twice what the vector
alone suggests, which is why a budget was needed at all.

`vector.index_cache.max_bytes` (unset, an eighth of the memory the process may
use and at least 512 MiB; `0` lifts the bound; [Operations](operations.md#the-two-caches)) bounds
the total across collections, covering both resident HNSW graphs and
generation-pinned packed `f32` exact-scan caches. When installing a graph would
exceed it, the least recently *searched* graphs go where the graphs alone leave
no room for it, and then the least recently used packed caches until all of it
fits, so no graph goes where a packed cache is enough; a single packed cache is
capped at half the budget and is evicted automatically when an HNSW graph
installs for the same collection. A collection's rebuild is charged its new
size, not both. A single graph larger than the whole budget is still installed,
once every other graph has gone, and warned about once —
**a search is never refused over a memory policy**, and refusing would only
turn that collection's searches into exact scans. An evicted collection's next
search comes back through its snapshot when there is one, and rebuilds
otherwise. The searches of many collections at once after a start read their
graphs from the snapshots only as far as the budget has room for those being
read together; the others are answered by a scan, and a later search reads the
graph ([ADR-316](decisions.md)). `kimmy_vector_index_cache_bytes` reports the
total by the same estimate, and `kimmy_vector_index_cache_max_bytes` the bound
([ADR-103](decisions.md)).

### What a page over the shadow collection costs

The shadow is an ordinary collection, so an ordinary `find` reads it (but see
[What a drop removes from the vectors](#what-a-drop-removes-from-the-vectors)
for when it is refused) — and its
documents are the largest this server stores. A chunk's vector is a BSON array
of doubles: `dim × 8` bytes stored, **32 KB per chunk at 4,096 dimensions**,
12 KB at 1,536. As JSON a number takes some 20 bytes, so those 32 KB are about
**80 KB of the answer**. A page of 10,000 unprojected chunks, the largest one
`limit` allows, is therefore some 800 MB, more than
[one page may take](operations.md#memory-of-pages-of-documents) on a member of
2 GB, where it is refused with `413 answer_too_large`.

**Project, and page with a cursor.** Ask for the fields you want — `{"_id": 1}`
to see what is there, `{"text": 1}` to read the chunks back — and walk with a
modest `limit` and `nextCursor` rather than taking one large page. Since
[ADR-150](decisions.md) a page holds what it *returns*: the projection is
applied where each match is visited, so a projected walk costs its page plus
the one document in hand, whatever the collection holds. An unprojected page
costs the text of every document in it.

### Why a stale vector index is safe when a stale secondary index is not

A stale secondary index returns **wrong documents** — it is the source of truth
for what matched. A stale vector index does not, because of the two properties
above:

- **Scores are recomputed** from the current stored vector, never taken from the
  graph's distances. An updated document scores by its new vector.
- **Missing records are skipped.** A chunk whose record is gone is dropped from
  the candidates, even though its node is still in the graph.
- **A deleted document cannot surface.** The chunks themselves outlive the
  document: a delete commits, and the embedding worker removes the chunks when
  it reaches that entry in the stream — later, or much later if the worker is
  behind. So every hit is checked against the source collection after ranking,
  and one whose document no longer exists is dropped. A result can therefore be
  shorter than `k` by the number of deletions the worker has not caught up with
  ([ADR-091](decisions.md)).

So the only effect of staleness is that a document written in the last 30
seconds may not be found yet. That is **bounded recall loss on new data, never
incorrect data** — which is what makes a rebuild interval an acceptable trade
rather than a silent correctness hole.

This asymmetry is the whole justification for the caching policy. If it did not
hold, the index would have to be maintained transactionally like a secondary
index, on the write path.

### The `dot` metric has no index

`anndists::DistDot` computes `1 - dot` and *asserts the result is
non-negative*, which only holds for unit-length vectors. A real embedding would
abort the process. Dot-product collections therefore always take the exact path.

Normalizing vectors on the way in would make it work, but would silently change
what a dot-product search means — so it is refused rather than redefined.

---

## Semantic subscriptions

In addition to on-demand search, collections with a vector configuration support
push **semantic subscriptions** on both collection-scoped WebSocket
[change streams](change-streams.md#semantic-subscriptions-semantic-and-semanticmatch)
and [webhooks](webhooks.md#semantic-webhooks). Each subscription supplies
either a `query` string (embedded once at subscribe/register time via the
collection's server-side provider) or a raw `vector` of length `dim`, together
with a mandatory `minScore` threshold (using the same higher-is-better
`similarity` scale as `vector_search`) and an optional scalar `filter`. Newly
embedded local and replicated chunks are evaluated in O(active subscriptions)
per document embedding, emitting at most one `semanticMatch` event per document
embedding (using the best-scoring chunk) on the parent collection without
exposing `{coll}.__vectors`. Active semantic subscriptions support full oplog
replay (`from_start` and `resume_after`), invalidate explicitly with
`vectorConfigChanged` when the collection's `VectorConfig` changes or is
removed, require `search` alongside `watch` or `webhook`, and are capped per
collection by `vector.max_semantic_subscriptions` (default `64`).

---

## What is not built

Search also runs as the first stage of an [aggregation](aggregation.md#vectorsearch)
pipeline, `$vectorSearch`, with this endpoint's fields (`query` or `vector`, `k`,
`per_document`, `filter`), so the hits can be filtered further, joined and grouped
inside the database. Each hit enters the pipeline as its source document with
`_score` and `_chunk` added.

Tracked in [Deviations](deviations.md). Two former entries here are built:
graphs **persist across restarts** (M8 — loaded before any rebuild is paid,
validated by the incarnation they were built for and then by vector count),
and **reindexing is just `POST /vector` again** —
every configuration change triggers a backfill that scans the collection and
re-embeds what the new configuration demands. Changing the dimension in place
is legal for server-embedded collections (old-width vectors are invisible to
search while the backfill replaces them) and refused for `byo`, whose vectors
the server cannot regenerate — drop those first. That refusal is for a request
made on this member: a change another member made, which turned the
configuration off and configured the new width, is applied here as that one
change (the later change wins, as for every configuration change), and the
stored vectors of the old width stay in the collection's shadow, skipped by
search, until `?drop_vectors=true` discards them. Either change takes effect on
every member, not only the one that took the request: each member's index
cache records the metric and width a graph was built for and rebuilds on the
first search that asks for another.

---

## How this is verified

The exact path is the oracle for everything approximate:

| Invariant | How |
|---|---|
| The graph finds what a scan finds | Recall measured, not assumed: ≥ 90% at k=10, and the nearest neighbour agrees with an exact scan exactly |
| No stored vector is out of every search's reach | Every vector of eight builds at 400 × 16 finds itself, and the graph's layer 0 leaves none without an edge into it or outside the entry point's component; the same of three builds at 1,000 × 384 in release; a build links what its insertion cut off (300 copies of one vector, two thirds cut off before); a component the entry point does not reach is linked, judged from the entry point the library dumps, and one no search's candidates reach is bridged |
| A filtered search returns `k` | 1%, 2% and 3% of a collection admitted return `k` through the graph, at 5,000 documents and, in release, 100,000; a first walk short of `k` is retried wider and answers `k`; a filter that refuses what is nearest the query is retried at the width its first walk's own admitted share asks for; a walk short at its widest gives way to the keyed join's exact answer, which stops at the request's deadline |
| A snapshot cannot take the node down | 39 spoilings of a snapshot's two files are refused before the library reads them, a vector too large to square among them; the three the library answers by ending the process are run in child processes, which the library alone ends and the cache survives, rebuilding |
| Dispatch does not change results | `the_approximate_path_agrees_with_the_exact_one` asserts both paths return the same nearest neighbour with a **byte-identical score** |
| No search waits for a build | A build of one collection is parked and a search of it, and of another, is answered at once, by exact scan; two searches on an unbuilt collection produce exactly one build; a search arriving mid-rebuild is served the previous graph; at most two exact scans of one collection run at once, a third waiting only to its deadline; a scan holds its turn while it reads and stops at its deadline; a build that panics costs that build, not the builder; a stop during a save finds the store free, and one during the bridge's pass ends the build; a write between adopting a snapshot and judging it is not lost; a drop or a reconfiguration fences a queued build; the API's first search of a collection is answered by scan and the next by the graph built behind it, and searches waiting for a turn hold no thread |
| The budget evicts least recently searched first, and never refuses | Three graphs under a budget for two: the untouched one goes, and comes back rebuilt on its next search; a graph larger than the whole budget still loads; a rebuild is charged once; `0` evicts nothing; among packed vectors, a copy in use stays for a time and then makes way however often it is searched, and none goes for a collection that was packed for nothing |
| Dropping the data drops the graph | A collection drop, a database drop and a drop arriving by replication each leave the cache without the graph and the snapshot directory gone; a drop re-delivered after the name was created again leaves the live graph alone |
| A snapshot cannot outlive the collection it describes | A collection dropped and recreated under the same name derives the same id and the same snapshot path; the graph records the incarnation it was built for and is refused when that does not match, and a sweep — at startup, and whenever the change-feed consumer falls behind — removes snapshots for collections the node no longer holds and any a previous collection of the same name left behind; the startup sweep also removes the staging directories of builds a previous process did not finish |
| Re-embedding is idempotent | Replaying an oplog entry after vectors exist at that HLC is a no-op |
| A reindex that stopped part-way is finished elsewhere | An owner stopped after four of ten documents under a new configuration; the member taking over sends exactly the other six, and a restarted owner replaying the change sends the same six; records with no fingerprint are trusted by their HLC |
| A crash does not lose embeddings | The recorded position always trails completed work |
| Retry does not stall the queue | Retryable and terminal provider failures are distinguished and tested apart |
| Batching changes the calls, not the writes | 100 one-chunk documents backfill in at most four provider calls and write 100 documents; a poisoned document in a batch of five is skipped alone while four land; at every observation of a streamed backlog, the recorded position has never passed an entry whose vectors are not on disk |

See [Testing](testing.md) for the philosophy behind measuring rather than
assuming.

---

## Related

- [Architecture](architecture.md) — why the oplog makes this need no scheduler
- [Oplog](oplog.md) — the log and its three consumers
- [Storage](storage.md) — how shadow collections are stored
- [Summaries](summaries.md) — LLM-maintained summary shadows (`{coll}.__summaries`), which can themselves be server-side vector-indexed (`{coll}.__summaries.__vectors`; `byo` is refused on summary shadows)
- [HTTP API](http-api.md) — endpoint reference
- [Deviations](deviations.md) — every simplification named above, in one place
