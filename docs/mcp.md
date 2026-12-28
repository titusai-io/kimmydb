# MCP Server

[← Documentation index](README.md)

KimmyDB speaks the [Model Context Protocol](https://modelcontextprotocol.io)
from inside the database process, at `/mcp` on the same listener as the REST
API. An agent can list databases, infer a collection's shape, query it, and
search it semantically — as whichever user its token identifies.

---

## The one rule

**Every tool call runs as the authenticated principal, through the same
authorization check as the REST route beside it.**

That is the entire reason MCP lives in this process rather than in a sidecar. A
separate MCP server would need its own copy of the rules, and a second copy is
how an agent tool ends up quietly more permissive than the endpoint next to it —
usually months later, when someone adds a tool and forgets a check.

Co-location alone does not achieve this; it only makes it possible. The property
is enforced structurally:

```mermaid
graph TD
    REST["REST route<br/>POST /v1/db/…/find"]
    TOOL["MCP tool<br/>tools/call → find"]
    EXEC["kimmy_api::exec::find"]
    CAN["Principal::can"]
    ENG[("Engine")]

    REST --> EXEC
    TOOL --> EXEC
    EXEC --> CAN
    CAN -->|"authorized"| ENG

    style EXEC fill:#2d3748,color:#fff
    style CAN fill:#744210,color:#fff
```

`exec` performs the check *inside* each operation, not beside it. There is no
path from either edge to the engine that skips it — a new tool cannot forget to
authorize, because it never had the option. See [ADR-024](decisions.md).

**Write tools are always registered.** A read-only token sees `insert` in
`tools/list` and gets an authorization error if it calls one. Capability is a
property of the role, not of the build or of a filtered tool list — see
[ADR-025](decisions.md) for why hiding would cost more than it buys.

---

## Connecting

The endpoint is streamable HTTP, stateless, and requires a bearer token.

```bash
TOKEN=$(curl -sX POST http://localhost:7878/v1/auth/login \
  -H 'Content-Type: application/json' \
  -d '{"user":"root","password":"…"}' | jq -r .token)

curl -X POST http://localhost:7878/mcp \
  -H "Authorization: Bearer $TOKEN" \
  -H 'Content-Type: application/json' \
  -H 'Accept: application/json, text/event-stream' \
  -d '{"jsonrpc":"2.0","id":1,"method":"tools/list"}'
```

The `Accept` header must name **both** media types; the protocol requires it,
and omitting one gets a `406`.

An unauthenticated request is rejected with `401` by middleware, before the MCP
transport runs — so a missing token fails at the door rather than inside twelve
separate tools.

### Protocol version

A client naming `2025-11-25` or earlier on `initialize` has its version echoed.
A client naming a later version is answered `2025-11-25`, the newest version
that has an `initialize` handshake; a client that cannot accept the answered
version fails at connect time. A client on `2026-07-28` or later that sends no
`initialize`, and instead carries its version in each request's `_meta` and
the `MCP-Protocol-Version` header, is served request by request.

### Discovering where to authenticate

The `401` above carries a `WWW-Authenticate` challenge, and when the node
federates with an identity provider under an https `audience`, that challenge
names its metadata document:

```
WWW-Authenticate: Bearer realm="kimmydb",
  resource_metadata="https://kimmydb.example.com/.well-known/oauth-protected-resource"
```

This is what the MCP authorization specification asks of a server acting as an
OAuth 2.0 resource server, and it is the whole discovery path: a client with no
configuration reads that document, learns the resource identifier and the
authorization server, and runs its own OAuth flow against them. Without it an
MCP client has to be told the issuer by hand.

```bash
curl http://localhost:7878/.well-known/oauth-protected-resource
# {"resource":"https://kimmydb.example.com",
#  "authorization_servers":["https://auth.example.com"],
#  "bearer_methods_supported":["header"]}
```

`kimmy login --url <node>` uses exactly the same path, so what an MCP
client does automatically is what the CLI does for a person (the `kimmy` CLI
is not currently distributed; see [cli.md](cli.md)). Full detail:
[http-api.md](http-api.md#protected-resource-metadata) and
[security.md](security.md#naming-this-node-the-audience-is-the-resource-identifier).

A node with no federation, or with an opaque audience, answers `404` there and
sends a challenge without the pointer — the token then has to come from
somewhere the client already knows about.

### In a client config

```json
{
  "mcpServers": {
    "kimmydb": {
      "type": "http",
      "url": "http://localhost:7878/mcp",
      "headers": { "Authorization": "Bearer <token>" }
    }
  }
}
```

Issue the agent its own user with the narrowest grants that do the job, rather
than handing it a root token:

```bash
curl -X POST http://localhost:7878/v1/users \
  -H "Authorization: Bearer $ROOT_TOKEN" -H 'Content-Type: application/json' \
  -d '{
    "user": "agent",
    "password": "…",
    "grants": [{"db": "shop", "collection": "orders", "actions": ["read", "search"]}]
  }'
```

**`search` is grantable without `read`**, so an agent can be given semantic
search over a collection without raw document access. See
[Security](security.md).

---

## Sessions and token lifetime

The server runs **stateless**: no MCP session is created, and every POST is
authenticated on its own.

This has a consequence worth knowing. A token that expires mid-conversation
stops working immediately, rather than riding a session opened while it was
still valid. That is the correct behaviour — a session that outlives its
credential is a credential that cannot be revoked — but a long-running agent
will need to re-authenticate rather than assuming a connection stays good.

---

## Tools

### Read

| Tool | |
|---|---|
| `list_databases` | Databases the caller may read; `__kimmy` omitted ([ADR-092](decisions.md)) |
| `list_collections` | Collections in a database, filtered by grant; `.__vectors` and `.__summaries` shadows omitted ([ADR-092](decisions.md)) |
| `describe_collection` | **Sampled schema.** See below |
| `get_summary_status` | Summary shadow status (`enabled`, `shadow`, `configFingerprint`, `ownedByThisNode`, `majorityBlocked`, and materialized group counts by `current`/`stale`/`error`; requires `read` on the source collection; [Summaries](summaries.md)) |
| `find` | Query with the full filter language, with `sort`, `projection`, paging, and `explain` |
| `count` | Match count without returning documents |
| `aggregate` | Group, reshape, join. See [Aggregation](aggregation.md) |

### Search

| Tool | |
|---|---|
| `vector_search` | Semantic k-NN, optionally composed with a filter |
| `hybrid_search` | Dense + Okapi BM25 lexical, fused with weighted reciprocal rank fusion (defaults `weights: {dense: 0.85, lexical: 0.15}`, `min_overlap: 1`). Scores are fusion ranks (around 0.01–0.02), not similarities, and not comparable with `vector_search` scores — see [Vectors](vectors.md) |

Both require the collection to have embeddings configured — see
[Vectors](vectors.md). To query or search LLM-maintained summaries, pass `{collection}.__summaries` as the collection name (`read`/`search` grants inherit from the source collection; `resources/list` also notes `summary shadow enabled ({collection}.__summaries)` on summary-enabled collections — see [Summaries](summaries.md)).

### Write

| Tool | |
|---|---|
| `insert` | One document |
| `insert_many` | Up to 1000 documents in one commit, all or nothing |
| `update` | Update operators against a filter, or an array of `$set`/`$unset`/`$project`/`$replaceWith` stages to compute the new document; `arrayFilters` for `$[<identifier>]` paths (operators only) |
| `delete` | Delete against a filter |
| `create_collection` | Required before inserting; a write to a missing collection fails rather than creating it. Needs `ddl` |
| `create_index` | Secondary index. Needs `ddl` |

`ddl` is its own action, and it federates ([ADR-090](decisions.md)): an agent
authenticating through an identity provider can be given the right to create
the collection it writes to without being given the server. Before 0.14.0 both
tools needed `admin`, which a federated principal cannot hold, so an agent
following the instructions above was refused at its first write to anything
new.

`aggregate` is the one an agent should reach for when it wants a *number*
rather than rows. Left to `find`, a model pulls documents into its context and
reduces them there — slower, lossy past a page, and expensive. A `$group` does
the work in the database and returns the answer.

Its `$lookup` stage is authorized against the collection it joins, at this edge
as well as the REST one, so a tool call cannot reach a collection the caller's
grants exclude.

---

## `describe_collection` is the important one

A schemaless store is hostile to an agent that has never seen the data. It can
list collections and then has to *guess* field names, which produces empty
results that look like "no matching data" rather than "wrong field".

`describe_collection` samples documents and reports what is actually there:

```json
{
  "database": "shop",
  "collection": "orders",
  "documentCount": 3,
  "sampled": 3,
  "fields": [
    { "path": "customer.tier", "types": ["string"], "presence": 1.0, "example": "gold" },
    { "path": "tags",          "types": ["array"],  "presence": 1.0 },
    { "path": "tags[]",        "types": ["string"], "presence": 1.0, "example": "web" },
    { "path": "total",         "types": ["int"],    "presence": 1.0, "example": 25 }
  ],
  "indexes": [],
  "vector": null,
  "nodeDurability": "coalesced"
}
```

Points worth understanding:

- **Nested documents become dotted paths**, matching what you write in a filter.
- **Array elements appear under `path[]`**, mirroring how a multikey index
  treats them: a query on `tags` matches an *element*, so the element's type is
  what a caller needs. Reporting only `"array"` would be useless.
- **`presence` is a fraction of the sample, not of the collection**, and counts
  *documents* — a field absent from the sample may still exist. It is inference,
  not a schema, and nothing here is enforced.
- **Recursion is bounded**: fields are expanded six levels below the top-level
  ones, so a path has at most seven components and one pathological document
  cannot produce a field list longer than the documents it describes.
- **`nodeDurability` is about the node, not the collection**: `coalesced` (the
  default in `kimmyd`, writes that wait together share a commit) or `durable`
  (every write is a commit of its own), the class the node that answered
  commits under, the same value `GET /v1/version` reports. Both are durable
  when a write returns; it is here so a client that describes a
  collection before writing to it learns that in the same call.
- **A staging copy of a replacing `$out` is not in MCP.** The REST answer lists this
  member's unbound stages (`unboundStages`) and names the physical the name is served
  from (`physicalId`); neither is in the tool's answer or in a resource's `schema`, and
  the member reads no stage to make either.

The same information, with those two keys, is available over REST at
`GET /v1/db/{db}/coll/{coll}/describe`.

---

## Resources

Each collection is also published as an MCP *resource* at
`kimmy://{database}/{collection}`. Reading one returns its inferred schema plus
three whole documents — the same material `describe_collection` gives, offered
through the channel clients use for "here is what you are working with" rather
than "go and do this".

Listing is filtered by the caller's grants, exactly as `list_collections` is.
Guessing a URI does not help: `resources/read` runs the same check.

**KimmyDB's own internals are omitted** — the `__kimmy` system database and the
`.__vectors` shadow collections. Not as an access control (a superuser can still
read them through `find`, exactly as through REST) but because a resource is
material an agent attaches to its context, and the user store is a column of
password hashes. [ADR-027](decisions.md) has the reasoning. The two *listing*
tools apply the same default, for the same reason — a listing is an invitation
— while every tool still reaches an internal by name ([ADR-092](decisions.md)).

---

## Configuration

```toml
[server]
mcp = true
mcp_allowed_hosts = []
```

| | |
|---|---|
| `mcp` | Serve `/mcp`. Also `--no-mcp` / `KIMMY_NO_MCP` |
| `mcp_allowed_hosts` | `Host` values to accept. Empty accepts any |

Turning `mcp` off removes surface area; it does not remove a privilege, because
MCP never had one of its own.

`mcp_allowed_hosts` is DNS-rebinding protection, **off by default**. The attack
it prevents needs a server with no authentication, and `/mcp` requires a bearer
token checked before the transport runs. Leaving the SDK's loopback-only default
in place would have rejected every client connecting by a real hostname. If you
set it, list every name clients actually use — anything else is refused. See
[ADR-026](decisions.md).

---

## What an agent is told

The server sends `instructions` at initialize, and they are load-bearing —
they are the only documentation a model gets:

> Start with `list_databases`, then `list_collections`, then
> `describe_collection` […] Guessing field names without it is the usual cause
> of an empty result.
>
> Tools you are not authorized for still appear in this list; calling one
> returns an authorization error rather than being hidden. Reading needs the
> `read` action, writing `write`, searching `search`, and creating a collection
> or an index `ddl` — if `create_collection` is refused, ask an operator for
> `ddl` rather than retrying.

The second paragraph matters as much as the first. Without it a model reads an
authorization error as a malfunction and retries; with it, the refusal is a fact
about its own permissions, and it moves on.

### Errors

Errors are returned with their message intact for anything that is the caller's
fault — a rejected filter names the operator it did not recognize — so an agent
can correct itself instead of retrying blindly. Storage faults return a generic
message, as they do over REST.

A failed call is a JSON-RPC error: `invalid_params` for the caller's fault,
`internal_error` for the server's. Its `data` is the REST error envelope
([ADR-057](decisions.md)), so an MCP client reads the same code and retry class
a REST client does:

```json
{"code": -32602, "message": "unsupported operator \"$nope\"",
 "data": {"error": "bad_request", "message": "unsupported operator \"$nope\"", "retry": "no"}}
```

`retry` is `no`, `wait`, `elsewhere` or `verify`, as in the
[HTTP API](http-api.md), and a class a client does not know reads as `no`.
`retry_after_secs` is present where REST would send a `Retry-After` header.
The size caps hold here too: a write that would store a document over 16 MiB, or over
40 MiB with its merge state in a collection with the merge policy `field`, or one whose merge
state takes more memory than the member has for it, or name an `_id` over 4096 bytes, is `invalid_params` with `document_too_large` or
`id_too_large` in `data`, retry `no` ([ADR-250](decisions.md#adr-250--size-caps-at-client-admission)). A query
that would build more than a cap allows is `answer_too_large` there and in REST.
A write to a collection whose validator it fails is `invalid_params` with `validation_failed`
in `data`, retry `no`, the message naming the keyword path ([Validators](validation.md)).

**A write whose outcome is unknown is a tool result, not an error.** Its retry
class is `verify`: the write may have been applied, and if it was, it
replicates. Answered as a protocol error, it would reach the client, which
often stops there; the MCP specification reports a tool's execution errors in
its result so that the model sees them and can act. So it comes back with
`isError: true`, text telling the model to read the target back before writing
again, and the envelope as `structuredContent`:

```json
{"isError": true,
 "content": [{"type": "text", "text": "the write reached the storage engine's durability step … (outcome_unknown, retry: verify). Do not repeat this write until you have read the target back and found that it was not applied."}],
 "structuredContent": {"error": "outcome_unknown", "message": "…", "retry": "verify"}}
```

More often the node stops before it can answer (a storage I/O error stops the
process, [ADR-188](decisions.md)), and the MCP client sees a transport error
after it sent the call. **An agent must treat a write whose call failed in
transport the same way**: its outcome is unknown, and it reads the target back
before writing again. See [retrying after an unknown
outcome](clients.md#retrying-after-an-unknown-outcome).

**A call that runs out of time is a tool result too.** An MCP request has the same deadline
as a REST request (`server.request_timeout_secs`, [ADR-099](decisions.md)), and it covers the
request body's arrival and the call together: a call, and its wait for the storage writer, get
what the body left of it, as on REST (the write-wait budget is what is left of the
request's deadline when the write begins). A write that
cannot take the storage writer inside it, a search or an aggregation that sees the deadline pass (ADR-266), or a call
still pending at it, comes back with `isError: true` and the REST `503` envelope as
`structuredContent`:

```json
{"isError": true,
 "content": [{"type": "text", "text": "the request was not completed within 30 seconds (server.request_timeout_secs) and was abandoned (timeout, retry: wait)"}],
 "structuredContent": {"error": "timeout", "message": "…", "retry": "wait"}}
```

`retry` is `wait`. A write answered `timeout` because it could not get the writer wrote
nothing; any other timeout says what REST says and no more. Storage work already running
(a scan, a bulk commit, an index build) is not cut and is answered with its result, as on
REST. **A schema-change confirmation is not a timeout**: it is capped to the time left, the
change is answered as made (`create_index` returns the index) and the members not yet
heard from are listed in `confirmation.pending`. A request body that does not arrive in time
is answered `503` with the same envelope as an HTTP response, before any tool runs.

An argument a tool does not define is refused the same way, by name: `limt`
where `limit` was meant is an error result that names the field and lists the
ones the tool takes, not a call that ran without it. Each tool's `inputSchema`
says so with `additionalProperties: false`, so a client that validates before
calling learns it first ([ADR-121](decisions.md)).

An optional argument set to `null` is refused the same way REST refuses it —
the call does not run — though the tool's error text does not name the
field the way an unknown argument's does: rmcp deserializes tool arguments
without the path-tracking the HTTP body gets from `serde_path_to_error`, so
a value error of any kind, this one included, reads as
`"failed to deserialize parameters: invalid type: null, expected a non-null
value"` rather than naming which field. `{"filter": null, "multi": true}` on
`delete` does not empty a collection any more than it does over REST, which
is the property that matters ([ADR-128](decisions.md)); an agent whose
serializer writes an unset argument as `null` gets an error back, not a
silent write.

---

## Next

- [Security](security.md) — roles, grants, and what `search` means
- [Query Language](query-language.md) — what `find` accepts
- [Vectors](vectors.md) — configuring the search tools
- [Decisions](decisions.md) — ADR-024 through ADR-027
