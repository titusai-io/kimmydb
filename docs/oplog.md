# The Oplog

[← Documentation index](README.md)

The operation log is the spine of KimmyDB. Understanding it explains most of the
system's shape.

Implemented in `kimmy-storage/src/engine.rs` and `kimmy-storage/src/codec.rs`.

---

## What it is

An append-only, totally-ordered record of every mutation. Each entry is written
in the **same redb transaction** as the change it describes:

```rust
docs.insert((coll_id, key), encode_doc_record(&record))?;
append_oplog(&txn, &entry)?;
txn.commit()?;          // both, or neither
self.publish(vec![entry]);   // only after commit
```

A write that would leave a document byte for byte as it was — an update
whose operators change nothing, a replace with the stored body — is not a
mutation, and appends nothing: no entry, no stamp, nothing to replicate or
publish ([ADR-208](decisions.md)).

There is no window in which a document is changed but unlogged, or logged but
not applied. That is what makes the log trustworthy enough to build on.

---

## Three consumers, one log

```mermaid
graph TB
    W["Every mutation"] --> O[("Oplog<br/>(hlc ‖ node ‖ epoch) → OplogEntry")]

    O --> C1["<b>Change streams</b><br/>WebSocket subscribers<br/>resumable by token<br/><i>✅ working</i>"]
    O --> C2["<b>Embedding pipeline</b><br/>extract → chunk → embed<br/>an ordinary subscriber<br/><i>✅ working</i>"]
    O --> C3["<b>Cluster anti-entropy</b><br/>peers pull missing ranges<br/><i>✅ built</i>"]

    style O fill:#4a5568,color:#fff
```

Build the log once, get three features. This is the central design bet, and it
pays out in specific ways:

**Change streams need no replica set.** The log is written whether or not the
node has ever seen a peer, so a single container has fully working change
streams. In MongoDB they are a byproduct of replication and therefore require
one.

**Auto-embeddings need no scheduler.** "Keep vectors in sync with documents"
becomes "consume the log", which is already solved. The embedding worker is a
change-stream subscriber with no special privileges.

**Replication needs no separate write path.** Anti-entropy pulls oplog ranges
and applies them through `apply_remote`, which routes conflict resolution
through the same `DocRecord::merge` that local writes use.

---

## Entry format

```
┌────────┬────────────┬──────────┬───────────┬──────────────┬────────────┐
│ ver(1) │ stamp(26)  │ kind(1)  │ coll(8)   │ doc_id opt   │ body opt   │
└────────┴────────────┴──────────┴───────────┴──────────────┴────────────┘
```

```rust
struct OplogEntry {
    stamp: Stamp,               // (Hlc, NodeId) — the total order
    kind: OpKind,               // Insert | Update | Replace | Delete | Collection
    collection: CollectionId,
    doc_id: Option<DocId>,      // absent for Collection ops
    body: Option<Vec<u8>>,      // full post-image; absent for deletes
}
```

### Full post-images, not diffs

Entries carry the whole document, not a delta. Three reasons:

1. **Idempotent application.** Applying an entry is "compare stamps, overwrite" —
   safe to repeat, which matters because peers resend overlapping ranges.
2. **Order independence.** A replica can apply entries out of order and still
   converge, because each is self-contained.
3. **`fullDocument` for free.** A change-stream subscriber gets the post-image
   without a second read.

The cost is size. A collection of large documents under heavy update produces a
large log — bounded by retention, but worth knowing.

### `Some(vec![])` is not `None`

Optional fields use `u32::MAX` as the absent sentinel rather than a zero length,
so an empty body stays distinct from no body. A replicated *replace with an
empty document* must not be applied as a *delete*. Covered by
`an_empty_body_is_distinct_from_no_body`.

---

## Keys and ordering

The oplog key is a flat 44-byte slice (26 bytes before 0.61.0):

```
┌──────────────────┬─────────────────┬──────────────────┐
│  Hlc (10 bytes)  │  NodeId (16)    │  Epoch (18)      │
└──────────────────┴─────────────────┴──────────────────┘
```

The node and the epoch together are the entry's **origin** (34 bytes). An epoch
is minted when a member opens a store that holds none (its start HLC, 10 bytes,
then 8 random bytes), so a node that is restored from a backup, or rewound,
writes under a new epoch, and an old epoch's writes stay distinct from its
new ones. See [ADR-273](decisions.md#adr-273--an-origin-is-a-node-and-an-epoch-and-a-stamp-carries-both).

Because every part is an order-preserving big-endian encoding, `memcmp` on this
key yields exactly the total write order `(wall_ms, counter, node_id, epoch)`. So:

- **Scanning the log forward** is a plain redb range scan.
- **"Everything since time T"** is a range from an encoded lower bound.
- **A resume token** names a position in this key space.

```rust
pub fn read_oplog_from(&self, from: Hlc, limit: usize) -> Result<Vec<OplogEntry>>
```

### The second ordering, for change streams

That key is the **origin** stamp, which is what conflict resolution and
anti-entropy compare. But it is the wrong order for a change stream: an applied
remote entry keeps its originating stamp, so it lands *behind* the local tail,
and a subscriber already past that point would never see it.

So a second index maps a monotonic local counter — assigned when an entry is
appended *here* — to its stamp:

```
oplog_arrival:      arrival_seq -> (hlc || node || epoch)
oplog_arrival_seq:  (hlc || node || epoch) -> arrival_seq
```

```rust
pub fn read_arrival_from(&self, from: u64, limit: usize) -> Result<Vec<OplogEntry>>
```

| Consumer | Order it needs | Why |
|---|---|---|
| Conflict resolution | Origin stamp | The stamp *is* the input to last-writer-wins |
| Anti-entropy (M4) | Origin stamp, per node | Version vectors ask "what do you hold after this logical time" |
| Change streams | Arrival | Must be append-only *locally*, whatever the entry's origin |

On a single node the two orderings are identical, which is why single-node
semantics did not change. Both index tables are **derived** from the oplog:
`Engine::open` compares their size against it and rebuilds when they disagree,
so a database written before they existed is repaired rather than refused.

A resume token names an entry by stamp, and the member that issued it translates
it to an arrival position by point lookup when a stream opens. Any other member
resumes from the delivered vector the token also carries, because its own
arrival order is different ([ADR-173](decisions.md)).

---

## Resume tokens

A resume token is opaque and URL-safe. Since 0.30.0 it names the last delivered
entry, the member that issued it, and that member's delivered vector
([ADR-173](decisions.md)). Since 0.61.0 the entry, the issuer and every vector
entry carry the epoch ([ADR-273](decisions.md#adr-273--an-origin-is-a-node-and-an-epoch-and-a-stamp-carries-both)):

```
base64url( 0x05 ‖ hlc(10) ‖ node(16) ‖ epoch(18) ‖ issued-by(node(16) ‖ epoch(18))
           ‖ pass(u64) ‖ origins(u16) ‖ (node(16) ‖ epoch(18) ‖ hlc(10))*
           ‖ fields(u8) ‖ [opened(10)] ‖ [lowest(10)] ‖ [origins(u16) ‖ (node(16) ‖ epoch(18) ‖ hlc(10))*] )
    →   296 characters on a three-member cluster (222 bytes; 295 characters in version 4)
        for a database or cluster stream; 323 characters (242 bytes) for a collection
        stream that has delivered a change
```

The single-stamp form, `hlc ‖ node ‖ epoch` (44 bytes, 59 characters), is a
background consumer's stored position and is never issued to a client. `pass` is the issuing member's retention pass, read with the batch the entry came
from: a resume on that member is ended where a later pass removed an event at or
ahead of it ([ADR-275](decisions.md#adr-275--a-members-log-keeps-every-write-its-vectors-come-to-cover-marked-where-it-was-not-applied)).
`fields` says which of the last three follow (bit 1 `opened`, bit 2 `lowest`,
bit 4 the third, a vector). A collection stream's token carries `opened`, the
issuing member's clock when the first stream of its chain was opened: a resume
on any member is refused as expired where `opened` is at or before that
member's mark of the collection, a change no stream was handed
([ADR-276](decisions.md#adr-276--a-collection-stream-is-told-a-change-it-was-never-handed)).
A database or cluster stream's token carries none, and is judged by its own
stamp. `lowest` (the lowest stamp the chain delivered) and the vector are
carried, and not yet read. A token
in any earlier layout (the pre-0.30.0 26-byte single-stamp form, 35 characters,
or an issued token of version 2, 3 or 4) is refused as malformed, as any other string
that is not an issued token is, and the refusal says what was sent (its length
and first byte) and what is accepted.

**A token issued before a rewind may redeliver events after the member reopens.**
A plain restart keeps the member's epoch, so a token it issued still resumes
exactly. A rewind (`kimmyd restore --until`) clears the epoch, and a restore does
not carry it: when the member is reopened it mints a new one, so it is no longer
the member that issued the token. Only then is the token resumed through the
foreign-member path: at-least-once, and events the stream had already delivered
may be delivered again.

```rust
pub fn exclusive_start(&self) -> Hlc {
    self.hlc.successor()      // resuming is EXCLUSIVE of the token itself
}
```

Returning the *successor* is what makes resumption deliver each event exactly
once. Resuming *at* the token would redeliver the last event the client already
acknowledged. `successor()` is property-tested to be the immediate next value,
so nothing can sort between a timestamp and its successor — a gap there would
silently skip an event.

Tokens serialize as plain JSON strings, so clients see an opaque blob rather
than a structure they might be tempted to interpret.

---

## Schema-change entries

Five kinds carry schema changes between nodes:

| Kind | Body |
|---|---|
| `CreateCollection` | `{ db, name }` |
| `DropCollection` | `{ db, name }`; with `name` = `__dropped_database`, the drop of the database `db` (ADR-229) |
| `CreateIndex` | the full `IndexMeta`, including its derived id and its creation stamp |
| `DropIndex` | `{ db, collection, index }` |
| `ConfigureVectors` | `{ db, collection, config }` — `config: null` disables |

Each names its target by **name**, not only by the entry's collection id: ids
are derived from names by a hash, and a hash cannot be inverted, so a node
meeting a collection for the first time could not otherwise learn what to call
it.

They are *operations*, not a metadata snapshot, so two nodes adding different
indexes during a partition both keep theirs — see [ADR-033](decisions.md). Two
nodes adding a different definition under the *same name* is the other case,
and is settled by the creation stamp below.

**Applying one must not log a new entry.** The originating entry is appended as
received; minting a local one would send the change back to the peer, which
would apply it and mint another, trading the same change forever.

**A database's drop is a `DropCollection` entry that names the reserved
collection `__dropped_database`** (`validate_name` refuses every `__` name, so
no client can create it). Its tombstone is the row `collections_dropped` holds
for that name's id, and it means: every collection of `db` created at or before
its stamp is dropped, and none can be created at or before it.

**A drop outlives its entry.** `DropCollection` and `DropIndex` each leave a
tombstone — `collections_dropped` and `indexes_dropped`, see
[Storage](storage.md#tombstones) — kept for `tombstone_retention_secs` rather
than `oplog_retention_secs`. A creation stamped before the tombstone is
history and is not applied, however many times a peer re-serves the window
holding it; without the tombstone the drop's own entry was the only record,
and a create replayed after it aged out rebuilt what it removed. For an index
the rebuild also backfills over this node's current documents, which is why
the tombstone was needed before retention ever ran (ADR-034, ADR-123).

**A drop knows which index it was aimed at.** The tombstone records when an
index was *dropped*; the index's own `created` stamp records when the one now
standing under that name began. A `DropIndex` older than that is history: it
leaves its tombstone and leaves the index alone, so a window re-served across
a recreation of the same name stops removing an index nobody dropped. The
`DropCollection` arm's incarnation rule, one level down (ADR-081,
[ADR-132](decisions.md)).

**Two definitions under one name settle on the later creation stamp**, on
every member, the way two concurrent writes to one document do — the loser's
entries are removed in the transaction that builds the winner. Where either
definition carries no creation stamp there is nothing to compare, and the
arrival is refused as below.

**One that cannot be applied is skipped, not retried.** A replicated index
definition this build cannot apply, or a name taken here by a different
definition that cannot be settled against a stamp, is refused by this node's
own state, and re-delivering the entry unchanged could never succeed. (A
definition this node's *documents* do not fit is not in this class: it is
built, and those documents are filed unkeyed under it — [ADR-139](decisions.md).) So the entry is witnessed, not appended, counted in
`kimmy_sync_ddl_refused_total`, and logged at warning with the reason; the
round goes on. Any *other* error still fails the round — a round that skips
what it cannot understand is how corruption becomes convergence
([ADR-123](decisions.md)).

The older payload-free `Collection` kind is still decoded so existing oplogs
load, but is never written and cannot be applied — it names nothing.

---

## Swap entries (ADR-272)

A replacing `$out` writes into a hidden physical collection and binds the logical name to it. Three kinds carry that
between members. Each names its target by name, and the body is BSON; a field or a tag is the stored and wire format,
so a rename, a reorder or a renumbering is a format change (storage schema 12), never an edit.

**A replacing `$out` writes these kinds:** a stage's creation, the binding of the name to the stage, and the abandon of a stage it
did not bind. An `$out` into a new or empty collection writes none of them.

| Kind (tag) | Body | Decided by |
|---|---|---|
| `BindCollection` (15) | `{ db, name, physical }`: the logical `name` is bound to the physical collection | the schema-change dispatch, as a schema change |
| `AbandonStage` (16) | `{ db, physical }`: the writer gives up a stage it never bound | the schema-change dispatch, as a schema change |
| `OutLossRecord` (17) | `{ db, name, physical, loser, image, cut }`: a write the swap made late is lost and reported; `physical` is the id of the physical collection the write was addressed to, `image` is the lost post-image cut at the collection's cut (absent for a lost delete) and `cut` says whether it was cut; the entry's `collection` is the logical name's id and its `doc_id` the document's `_id` | its own arm of the batch step: not a schema change, not a document write, and not a `LossRecord`. It takes effect only in position: in a window it enters the member's state, with no window behind it it is held as information, and a route that holds its entry refuses it |

One more kind tells of these records and is never carried between members: `OutReplaced` (18, storage schema
15), a member's own observation, like `UnkeyedDocument`, written under its own stamp in the transaction where a record
enters its state (its own mint, a record taken in position, or the burial of the physical a record waited for). Its
body is the record's, and its `collection` and `doc_id` are the record's. A replicated record's arrival is never what
tells of it.

Another member-local observation tells database and cluster change streams when a replacing `$out` binding becomes
visible on this member: `CollectionReplaced` (19, storage schema 15), never replicated to peers and never delivered to
webhooks. Its body is `{ db, name, binding_stamp }`, its `collection` is the logical name's id, and `doc_id` is absent.

A stage is created by an ordinary `CreateCollection` whose body also carries `stage: { deadline }`: the hidden
physical's creation, with the target's merge policy, and the deadline a binding of it may not pass. No new kind.

What a member keeps of a name's timeline is a register: each event is a stamp and one of a binding (`1`, the physical),
a logical drop (`2`) or a recreation (`3`, the new physical), stored as `tag ‖ [length (u16 big endian) ‖ name]`.

Every one of them is refused until due when its stamp is more than `storage.max_clock_skew_secs` ahead of the member's
clock, before anything is written ([ADR-272](decisions.md), decision 14).

---

## Collection-level entries

DDL appends entries too, with `kind = Collection`, no `doc_id`, and no `body`.
They exist so that a future replica can learn about collections through the same
channel as documents.

> Consumers must filter these out when they expect document events. The
> WebSocket layer does (`kimmy-api/src/watch.rs`), and so does the change-stream
> test helper — which was itself a test bug at first: counting collection-create
> entries as document events made two tests fail confusingly.

---

## Retention

Configured by `storage.oplog_retention_secs` (default 24 h) and enforced by a
background pass every `storage.gc_interval_secs` (default 10 min). Set the
interval to `0` to disable collection; validation refuses an interval *longer*
than the retention window, since that would make the retention number mean
"the window, plus up to one interval".

Retention bounds two things:

| Bounded thing | Consequence when exceeded |
|---|---|
| How long a disconnected subscriber can be away and still resume | `410 Gone`, must resubscribe |
| How far a peer can fall behind and still catch up incrementally | The sender says so and ships a snapshot instead ([ADR-036](decisions.md)) |

The expiry check exists already:

```rust
// A token NEWER than everything on disk is fine — nothing has happened since.
// Only a token OLDER than the oldest retained entry is expired.
if token.to_stamp() < oldest { return Err(ResumeTokenExpired) }
```

Returning `410 Gone` rather than silently restarting from the beginning is
deliberate: a silent restart would hide the fact that events were missed.

### The newest entry is never collected

Whatever its age. The logical clock is not stored separately — it is resumed on
startup from the oplog tail. Collect the last entry and a restart reads an empty
log, resumes at `Hlc::ZERO`, and begins minting stamps *below* ones already on
disk; every later write to an existing document would then lose to its own older
version under last-writer-wins, silently.

An idle node is where this would bite, because no writes means every entry
eventually ages out — so the naive rule empties the log exactly when nothing is
happening to reveal the damage. See [ADR-028](decisions.md).

One consequence ([ADR-272](decisions.md) decision 16): the newest entry can
outlive the tombstone and the options row of the collection it names, because
retention collects those by their own rules and keeps this entry whatever its
age. It matters only to a member that has been absent for longer than tombstone
retention, which is unsupported.

---

## Growth characteristics

Because entries carry full post-images:

| Workload | Log growth |
|---|---|
| Insert-heavy | ≈ data size |
| Update-heavy, large documents | ≈ document size × update count |
| Delete-heavy | Small (deletes carry no body) |

Retention bounds this, but only up to the window: a collection of 10 KB
documents updated once a second produces roughly 860 MB of log per day, so a
24-hour window means provisioning for about that much log on top of the data.
Shorten `oplog_retention_secs` to trade resume range for disk.

---

## Version vectors

A third derived index summarizes coverage: the highest `Hlc` held from each
*originating* node.

```
oplog_versions:  node id (16 bytes) -> Hlc (10 bytes)
```

Maintained on every append rather than computed, because deriving it would mean
scanning the whole log for a max-per-node — for a value read on every sync
round. It is **not purely derived**: `Engine::open` raises it to cover the oplog
when it does not already, but never lowers it, and it skips the entries this
node holds as state, so a completed snapshot's grant is in the vector and not
in the oplog. This is the **servable** vector, one of five that answer five
different questions; see [Which vector answers which question](#which-vector-answers-which-question).

Two peers exchange vectors and each works out what to ask for:

```rust
match mine.behind(&theirs) {
    Some(from) => {
        let window = peer.entries_for_peer(from, limit)?;
        apply_peer_batch(&theirs, &window.entries, window.scanned_to, window.exhausted)?
    }
    None => { /* already covered */ }
}
```

**The request is a single threshold, not a range per node.** The oplog sorts by
time first, so "everything from node N after H" would be a scan and filter,
while "everything after H" is one range read. `behind` therefore returns the
*lowest* point this node is deficient at — starting any later would silently
skip whatever the furthest-behind peer was missing.

The cost is over-fetching entries already held, and that is deliberately cheap:
`apply_remote` requires the incoming stamp to *strictly* win, so a re-delivered
entry is compared and discarded without touching the document or republishing an
event.

**Unique-violation entries are never sent.** They record what one node observed
when it merged, and every node observes the same collision independently. The
batch limit counts the entries that survive that exclusion, not the entries
read, so a window truncated at the limit really does carry `limit` entries
([ADR-126](decisions.md)).

**The sender says where its window ended.** A batch answers with `scanned_to` —
the last stamp its scan examined, an entry it withheld included — and
`exhausted`, whether it stopped there because the oplog ran out. The receiver
raises its witnessed vector to the peer's whole advertised vector when the
window was exhausted, and otherwise to the lower of the peer's own coverage and
the stamp the window reached, per origin: never past what the peer holds, and
never past what it read. It does **not**
work this out from how many entries arrived. That inference was true only while
nothing could shorten a batch for another reason, and when it stopped being
true the receiver witnessed every entry behind a truncated window without ever
applying one — silent, permanent divergence with every health signal reading
normal ([ADR-127](decisions.md), and [ADR-082](decisions.md) for why an
unshippable stamp must still be claimed).

**A window's claim is worth no more than what it carried.** The end is now the
sender's assertion rather than the receiver's deduction, so a window that is
not a tail is clamped to the last stamp it delivered, and one that delivered
nothing claims nothing. A sender that trimmed a batch in place therefore
cannot witness away what it dropped, which is why `BatchTooLarge` is a retry
rather than a short answer. The clamp is arithmetic that changes nothing for a
correct sender. `exhausted` itself is not checkable — a node cannot know how
much oplog its peer has — and is taken on trust.

**A window is trusted only up to the vector that introduced it.** The threshold
is one stamp, so a window need not begin where the receiver's history of any
*particular* origin ends — and the sender answers `AskVersions` and
`AskEntries` in two read transactions, replicating between them. An entry the
sender appended in that gap sits in the window above what it advertised for
that entry's origin; observing it would raise the receiver's position for that
origin over everything of it the window never carried. Such an entry is left
where it is: not applied, not witnessed, taken by the next window, and counted
on `kimmy_sync_entries_skipped_total{reason="beyond_advertised"}`. The window's
end is a full `Stamp` for the same reason — the oplog sorts by the whole stamp,
`(hlc, node, epoch)`, so an origin (a node and an epoch) sorting after the end's
origin is raised only to the end's predecessor, its entry at that same `Hlc`
never having been examined ([ADR-148](decisions.md),
[ADR-273](decisions.md#adr-273--an-origin-is-a-node-and-an-epoch-and-a-stamp-carries-both)).

**A collection the receiver has no record of stops the batch.** A replicated
entry naming a collection this node neither holds nor has a tombstone for is
not skipped: nothing after it is applied, nothing past it is witnessed, and the
same window is re-served every round while the node pulls a snapshot from the
peer to bring the collection. ADR-123 skips a schema change this node can never
apply; this one succeeds the moment the collection arrives, and witnessing it
away is the same hole in a different dress.

**A tombstone makes the same entry history, whichever way the stamps fall.** A
collection dropped here is not one that may still arrive, so an entry addressed
to it — including a peer's ordinary write made before it heard the drop — is
superseded, witnessed and carried past rather than stopping anything. That is
ADR-123's case: re-delivering it unchanged can never succeed
([ADR-148](decisions.md)). A document is brought back where it belongs by the
count half's replay. **A definition stamped after the tombstone is the one
exception** (an index creation or a vector configuration, [ADR-236](decisions.md)):
it belongs to a life of the name this node has not had yet, a newer one whose
creation sorts after it or the one the drop kept elsewhere, and nothing replays a
definition, so it stops the batch as a collection with no record does and the
scoped snapshot brings the life with it. An index's drop stays history: its
tombstone is recorded, which is all of it the later life needs. **The stop lasts
one scoped snapshot when its sender holds no life of the collection**: a member
that buried the life (nothing stamped after the drop still stood) or a 0.49.x
member that buried it with its database still serves the definition, and a
snapshot that holds no life and leaves the collection absent here makes every
definition its sender's coverage names history, whoever serves it: its first page,
or a page cut after its sender buried the life, which carries the drop.

**A drop this node ignores is held and served onward like one it applies**
([ADR-236](decisions.md)), and so is every replicated creation, whatever becomes of
it, one the collection's drop or its database's refuses included: the vector this
node serves names the origin past them, so withholding them left the next member
never served them by anyone.

**A stamp is minted only under the writer, so `oplog_versions` never names a
stamp the committed oplog does not hold for the local origin.** Every local
write takes redb's single writer first and mints second. A stamp minted before
that wait sorts below every entry that commits while the wait lasts, and under
a long writer queue a member's own oplog then goes non-monotonic in commit
order against stamp order: the vector already names the stamp, the entry is not
there to serve, and a peer that reads the vector and the window in that
interval is served neither the entry nor a reason to come back for it
([ADR-148](decisions.md)).

### Which vector answers which question

A node keeps more than one record of "how far along am I", and they are not
interchangeable. Each is right for one question and wrong for the others;
substituting the one that is in scope for the one that answers is the mistake
this section exists to stop.

| Name | Where | What it is | Raised by |
|---|---|---|---|
| **Servable** | `oplog_versions`, the vector above | The highest `Hlc` per origin this node can *send*: appended to the oplog in position, or granted by a completed snapshot | An in-position append; a snapshot's grant, recorded on completion; a rewind rebuilds it from the oplog it kept |
| **Witnessed** | `oplog_witnessed` | The newest stamp per origin this node has *processed*, appended or not (ADR-054) | Every entry it applies or supersedes, and a batch's coverage; a rewind rebuilds it from the oplog it kept |
| **Granted** | no table of its own | A snapshot's first-page vector, taken into both vectors above when the snapshot completes | Recording the snapshot |
| **Collected** | `oplog_collected` | The highest stamp retention has removed per origin | The retention pass |
| **Held** | `oplog_held` | The *entries*, not a position: those appended as state, not history, by a snapshot or a repair (ADR-160) | Appending out of position; released by a grant, an in-position arrival, retention or a rewind |

Witnessed is always at or above servable, because an append raises both. They
differ for what a node handles without writing an entry: a replicated schema
change (not logged), an entry skipped by design.

**The log keeps every write the vectors come to cover.** A document write or
loss record that a window or a push brings and this member does not apply is
logged all the same, and marked **not applied** (`oplog_unapplied`): one that
lost last-writer-wins, one of a life a drop ended or of a collection that is gone,
a vector chunk made from removed text, a loss record the collection's merge
policy ignores. It changes no document, index or count. It has an arrival
position and raises the vectors as any entry does, and **a peer is served it**,
to judge by what the peer holds. Without it a member that pulled a later write of
the same writer from here was raised over a write nobody would send it
([ADR-275](decisions.md#adr-275--a-members-log-keeps-every-write-its-vectors-come-to-cover-marked-where-it-was-not-applied)).
**No consumer is handed it:** a change stream, the embedding worker and webhook
delivery pass it over, and the pending loss records are not rebuilt from it. **A
rewind reads it** where it is at or below the target and its `document`
collection stands: it is part of what the cluster held then, and the write it
lost to here may be one the rewind takes back, while this member goes on covering
it. At or below the highest state-held stamp of any origin, or at or below the
oplog horizon, where the write that superseded it may be in no log here, it
reads it only over a live anchor, the latest entry it holds of the document at
or before it (a delete is none); otherwise it passes it over and the document's answer is the log's
alone. A vector chunk made from removed text is not put back this way. A marked
entry above the target is removed, and counted in nothing. An entry applied here
and superseded later is not
marked. A marked entry that is applied later loses the mark and takes a new
arrival position, so that every reader by arrival is handed it. A snapshot
page's rows and refusals are state, and are not kept this way.

**Granted coverage is why servable is not the oplog.** A snapshot grants
servable a position whose entries the oplog does not hold, so the vector can
claim more than the oplog proves. Anything that asks "what can I send" and then
reads the oplog sees the difference; anything that asks "what has retention
taken" must not be answered from servable, and the other way round.

**Held is not a vector.** An entry above the servable vector for its origin is
allowed only while it is held: present in the oplog, and withheld from pullers
until it arrives in position. A restore marks the entries above the backup's
vector for each origin, which are the ones the source held as state (ADR-244).

The rule: **choose the pair by the question, and never substitute one vector
for another because it is the one in scope.**

| The question | Compare | Why that pair |
|---|---|---|
| "Has this node taken in everything the peer can send, so should it pull?" | My witnessed against their servable (the pull's own `mine.behind(&theirs)`) | What a peer can send is what it appended; an entry it processed without appending is never sent, and this node reaches it only from the entry's origin |
| "Has the *peer* processed everything this node has?" (the divergence count gate's peer side, ADR-146) | Their witnessed against my witnessed | Processed on both sides: a member that processed an entry without appending it can serve less of an origin than it has processed, for ever, and judged on servable it would read as behind indefinitely and the count half would never run |
| "Had *this node's* count seen everything the peer's can have?" (the gate's own side, ADR-168) | My witnessed, read just before the count, against their servable | The same reason as the first row; judged on their witnessed it would trail an idle peer after every entry the peer processed without appending, ADR-146's trickle in reverse |
| "Does the peer lack an entry retention took, so must it snapshot?" | Its witnessed vector (the `held` field of `AskEntries`) against collected, per origin (ADR-097) | The horizon concerns what has been removed, not what this node never held |
| "Does this entry sit above what I advertise?" | The entry against servable, then `oplog_held` | Present and withheld, not absent |

Two names collide. The `held` field a peer sends with `AskEntries` carries its
**witnessed** vector; it has nothing to do with the `oplog_held` table.

### Past the horizon

A peer can ask for entries the oplog no longer holds. `oplog_collected_through`
records what retention has actually removed, so the sender can tell — and
answers `BeyondHorizon` rather than serving what is left, which would hand the
peer a silent gap: it would apply the remainder, advance its version vector, and
never learn what it missed.

The peer then asks for a **snapshot** — current state rather than history — and
adopts the sender's coverage once it is complete. That is why the version vector
is no longer derived from the oplog: coverage can be granted by a snapshot for
entries this node will never hold, so opening only ever *raises* the vector, and
it raises it to cover **the log minus the entries this node appended as state
rather than as history**. See [ADR-036](decisions.md) and
[ADR-160](decisions.md).

**A snapshot is paged, one transaction a page, and resumes across rounds.**
Documents arrive up to 512 to a page, and **within a byte budget**: 63 MiB
(`SNAPSHOT_PAGE_BYTES`, what a 64 MiB frame holds less 1 MiB), less what the
page's definitions, drops and vector take, shared by its documents and
tombstones, a document's `_id` at the size it crosses in. The cursor the page
ends at is reserved with each row at the size its key crosses in: a binary `_id`
and a cursor's key cross as arrays of integers, about ten bytes a byte. A row
that does not fit goes first on the next page; a row no page can carry is
refused by name, the sender answering with a fault that names the row (a
document's `_id` by its kind, length and first 24 bytes, never whole) and its
size: a document larger than that, which cannot cross in a window either, or a
document whose `_id` is so large (over about 3 MiB of binary or 5 MiB of
string) that the cursor naming it does not fit with it. Before 0.52.0 a page
carried 512 rows whatever their size: 512 averaging over about 128 KiB made a
page over a frame, the sender closed the connection, and the requester asked for
the same page for ever ([ADR-249](decisions.md#adr-249--idempotency-keys-are-removed)).
The receiver applies a page's documents in one
write transaction — none when it already holds every document on the page, and
none for a collection tombstone it already holds ([ADR-162](decisions.md)) — and
records where the next page begins before it asks for it, so a round that runs
out of budget leaves its pages applied and the next round with that peer
continues from the cursor rather than page one. The coverage adopted when the
final page lands is the sender's vector **as served with the first page**,
read before that page's documents, and a snapshot's documents do not move the
receiver's vectors as they land: a snapshot is state in key order, not history
in stamp order, and a document the sender wrote behind the cursor while the
snapshot ran is not in it — its entry is above the first page's vector, so the
next round pulls it from the oplog, where the last page's vector would have
covered it and left a hole. **Short of a refused life's later definitions**
([ADR-236](decisions.md)): a page carrying a life the receiver refuses (created at
or before its drop, from a sender that has not heard the drop) does not grant the
entry of an index creation or vector configuration of that life stamped after the
drop, which the drop keeps; the receiver is served it again, stops at it as above,
and takes it with the life. Granted, it reached no member that keeps the life
through this one. A repair ([ADR-148](decisions.md)) pulls a snapshot
of the **one collection** it was planned for, which grants no coverage — the
position the member already holds carries the rest — and, when the sender has
since dropped the collection, carries the drop instead so the entries the
member was stopped at become history ([ADR-152](decisions.md)).

A member restarted *during* a multi-round snapshot used to come back wrong in
two ways, and both are now closed. Opening re-derived its vectors from the
oplog — over the snapshot documents it already held, which sit in key order,
not stamp order — so its position could jump past the un-walked remainder of
the snapshot and, on a repair, past the window it was stopped at; unless some
origin it trailed was still below the peer's horizon, that remainder was never
asked for. **A node now records the entries it appended as state and the
open-time rebuild skips them** ([ADR-160](decisions.md)), so a restart claims
only what it can serve.

**Where a pull stands is recorded too** ([ADR-161](decisions.md)), in the page's
own transaction and only for a page that wrote something — so a restart resumes
at the last page that wrote, and the no-op pages after it are re-pulled, which
is cheap precisely because they wrote nothing.

**The horizon is judged per origin.** `oplog_collected_through` is one stamp
across every origin, and the threshold a peer asks from is its own coverage of
whichever origin it trails *most* — so an origin that wrote nothing for longer
than retention and then wrote once puts every peer below the horizon at the
next round, for a gap that holds exactly one servable entry. A member
re-registering itself after a restart does this to the whole cluster. The
retention pass therefore also records the highest stamp it removed **per
origin** (`oplog_collected`), and a peer sends its witnessed vector with
`AskEntries` (`held`). The sender then asks the precise question: at any origin
the peer trails, does it lack something collected? If not, it is served from
the threshold, however far below the coarse horizon that is — everything under
it is the peer's own coverage. If so, `BeyondHorizon` as before. A request that
carries no vector (the repair of a collection whose count was found different) is
judged by the threshold alone ([ADR-097](decisions.md)).

The same per-origin record refines the stale-rejoiner verdict ([ADR-085](decisions.md)):
a peer trailing this node by more than tombstone retention is named only at an
origin where it also lacks something collected here. A peer that can still be
served every entry it lacks has nothing to resurrect, whatever the span says.

---

### What a contact says about its sender

Both messages of a contact, `AskVersions` (the request) and `Vectors` (the
reply), carry more than versions. Every field below is optional, decoded on its
own (one of another shape costs that field, never the frame), and absent from a
0.43.0 member, which ignores all of them; the BSON frames need no version
negotiation for this.

| Field | On | Meaning |
|---|---|---|
| `facts` | both | The sender's block about itself: whether it is catching up, which classes it yields (`yielding`), which of expiry and embeddings it has off, its TTL holder list, and, from 0.44.0, `class_state` and `class_cause` (per class: `ok`, `idle`, `suspect`, `stalled`, and why), `responsive` and `started_ms` (its process start, in its own clock). A block that does not decode is no block and is counted |
| `facts_gen` | both | The generation of the sender's block: a counter per process, an `Int64`, that rises each time the block changes. A receiver never replaces a held block with a lower generation from the same process, so a late-decoded older frame cannot undo a newer one |
| `echo` | both | `{ boot, generation }`: the **other** side's block as the sender holds it. On `AskVersions` it is the server's block as the requester holds it; on `Vectors` it is the requester's block as the server holds it after recording the request's, which it does before it replies. A sender that holds nothing of the other side sends an empty `boot` and generation 0 |

An `echo` is how a yield is confirmed: a member that yields a class keeps owning
it until every live peer has sent an echo with the member's current `boot` and a
generation at least the one that set the bit, so confirmation is the reader's, on
the serve path and on the sync path alike, and a frame written but never applied
confirms nothing. A member that sends no `echo` at all (0.43.0) never confirms,
and one that does but holds nothing sends the empty echo, which confirms
nothing either. See Operations, "A member that yields a class of work", and
ADR-213.

## Replication

The intended flow, with the primitives that already exist marked:

```mermaid
sequenceDiagram
    participant A as Node A
    participant B as Node B

    Note over A,B: each round carries version vectors<br/>{node_id → max_hlc_applied}
    A->>B: SWIM message + version vector
    Note over B: B sees A has entries B lacks
    B->>A: open TCP, request range (from_hlc, limit)
    A-->>B: oplog entries + (scanned_to, exhausted)
    loop each entry
        B->>B: apply_remote() ✅ implemented
        Note right of B: compare stamps via merge();<br/>strictly-greater wins;<br/>witness() advances the clock
    end
```

`apply_remote` is implemented and tested, including convergence of concurrent
writes applied in opposite orders on two engines. What is missing is the
transport.

> **Known sharp edge for M4.** An applied remote entry keeps its *originating*
> stamp, so it lands in the local oplog at its original position — which may be
> **behind** the local tail. A change-stream subscriber that has already read
> past that point will not see it. Local-only streams are unaffected; this
> matters when clustering lands, and the resolution is deferred to M4 by design
> rather than by oversight.

---

## Next

- [Change Streams](change-streams.md) — the log's first consumer, in detail
- [Time & Conflicts](time-and-conflicts.md) — what orders these entries
- [Storage](storage.md) — where the log physically lives
