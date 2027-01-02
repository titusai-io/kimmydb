# Operations

[← Documentation index](README.md)

Configuring, deploying, and running KimmyDB.

---

## Configuration

Three sources, lowest precedence first:

```mermaid
graph LR
    D["Built-in defaults"] --> F["TOML file<br/>--config"] --> E["CLI flags<br/>(each also reads KIMMY_*)"]
    style E fill:#2d3748,color:#fff
```

Flags win because they are the most specific thing the operator typed. Every
flag also reads an environment variable, so containers need no config file.

Check what a combination actually resolves to, without starting the server:

```bash
kimmyd --config kimmy.example.toml check-config
```

This validates and prints the effective configuration, then exits non-zero if
anything is wrong — useful as a container entrypoint check or a CI step, and it
fails fast on a bad volume mount.

### Settings

| TOML | Env | Default | Notes |
|---|---|---|---|
| `server.bind` | `KIMMY_BIND` | `0.0.0.0:7878` | HTTP, WebSocket, and MCP |
| `server.advertise` | — | derived from `bind` | The URL clients should use to reach *this* node, published to the cluster so `/v1/topology` can hand it out. It cannot be inferred from a wildcard bind, so a node on `0.0.0.0` with this unset advertises nothing and says so at startup; with a concrete bind it defaults to that address, the scheme following whether this node terminates TLS |
| `storage.data_dir` | `KIMMY_DATA_DIR` | `/var/lib/kimmy` | Holds `kimmy.redb` |
| `storage.tombstone_retention_secs` | — | `86700` | **At least `oplog_retention_secs` plus `max_clock_skew_secs` (the node refuses to start with less), and it must exceed your worst tolerable partition.** Governs deleted documents, dropped collections, dropped indexes *and* dropped databases. **A roll or a rollback must finish within it of any database drop made during it** ([ADR-229](decisions.md)). For a swapped name ([ADR-272](decisions.md)), register drop rows remain outside drop-fact retention once recorded; if a member goes without a stage's creation for longer than its tombstone retention after a drop that ends that stage and then receives the creation from a change log, while a valid binding stands below the drop that member can serve a collection the others dropped until a register-divergence whole-database pull repairs it |
| `storage.loss_records_per_document` | — | `4` | How many loss records (the conflicts a merge settled: a `clash`, a `deleteWon`, an `insertLost`, a `typeClash`) a `field` collection keeps for one document: the `K` records whose loser's stamp is newest. `4` to `64`; the node refuses to start outside that. Applies to collections created **afterwards**: a collection's `K` is fixed when it is created and travels with its definition to every member, like `R`, so a member never caps by its own setting what another created. A loss beyond `K` records of one document may go unreported, and the metric `kimmy_loss_records_refused_total` counts them. `K` also bounds the lost cells of one document that a replacing `$out` reports (`outReplaced`): one cell of each lost write before a second of any, newest first, so each of the `K` newest lost writes is told by at least one event and an older one may be told by none; counted by `kimmy_out_loss_records_dropped_total` |
| `storage.loss_value_cut_bytes` | — | `64` | How many bytes of a lost value a loss record keeps (a string is cut at a character boundary, binary data and an array at a whole element; a number, date or id is never cut). `64` to `4096`. Applies to collections created **afterwards**, fixed at creation and replicated with the definition, like `storage.loss_records_per_document` |
| `storage.oplog_retention_secs` | — | `86400` | Bounds resume and peer catch-up. **Keep it the same on every member, and above the webhook margin**: a quiet webhook subscription whose receiver keeps a token has its token moved by a delivery with no events while the token is within the margin of this retention, where the margin is the progress heartbeat (60 s), a dispatcher pass (2 s), one retry (16 s) and `storage.max_clock_skew_secs`, and one second over: 379 s at the defaults. A member whose margin is at least its retention still starts, but logs one `WARN` naming the four terms, the margin and the retention (`the webhook margin is at least storage.oplog_retention_secs`), and its own `/v1/topology` entry carries `webhookMarginWarning` with the same numbers; such a receiver can then be told to read again (`EventsNotRetained`). A member that takes over a subscription with a shorter retention than the member before it can have collected what the token still needs, with the same result |
| `storage.gc_interval_secs` | — | `600` | How often retention is enforced. `0` disables it (with it off the collected-through horizon of the divergence repair never advances and every row newer than the last start is admissible, which is safe for that repair, as nothing is collected). **Disable it on one member only while it is needed:** a member that collects nothing keeps every drop tombstone, and once another member has collected a drop before every member heard it (a partition longer than retention), a member still holding the drop's tombstone stops for good at an index or vector configuration made after that drop by a member that never heard it, and nothing behind that entry in that peer's window, in any collection, reaches it by entries ([ADR-236](decisions.md) item 4); with collection on, its own pass collects the tombstone at the same age and the stop clears. The signal is `kimmy_sync_entries_skipped_total{reason="unknown_collection"}` climbing on that member. A pass holds the single writer only to remove what it found, a thousand records per commit, and for one short commit that moves the unique-violations table's `through` when something was written since the last pass ([ADR-200](decisions.md)), never for its scans, and visits at most 100,000 documents of the tombstone scan per pass; a pass that overruns the interval is logged at `WARN` and the next runs a full interval after it finished ([ADR-151](decisions.md)). The pass also removes the options rows nothing holds: a row goes only when no collection stands under it, neither its own tombstone nor its database's is held, no names row exists for it, and no snapshot pull is under way ([ADR-272](decisions.md) decision 16); names rows are never collected. The newest oplog entry is kept whatever its age, so it can outlive its tombstone and row; that matters only to a member absent for longer than tombstone retention, which is unsupported |
| `storage.durability` | — | `coalesced` | `coalesced` (the default; adaptive group commit — concurrent local inserts, replaces, deletes and one-document updates combine into a single durable transaction with per-request error isolation ([ADR-295](decisions.md), [ADR-301](decisions.md)), and every other write is a commit of its own) or `durable` (every write is a commit of its own). In both, **a commit is one durable write to the [commit log](storage.md#the-commit-log)**, made before the response returns and before anyone can read the write; there is no class that is not durable, and no way to run without the log ([ADR-088](decisions.md), [ADR-305](decisions.md)) |
| `storage.commit_coalesce_ms` | — | `5` | How long, at most, the first of the writes that share a commit under `coalesced` waits for others to join it, 1–1000 ms ([ADR-291](decisions.md), [ADR-295](decisions.md)). A write that is alone commits at once. Ignored under `durable` |
| `storage.ttl_interval_secs` | — | `60` | How often TTL indexes are checked for expired documents. Separate from `gc_interval_secs`: that reclaims *garbage*, this deletes *live documents* a policy says are due. `0` leaves any TTL index defined but inert |
| `storage.multi_chunk_docs` | — | `1000` | Documents a `multi: true` update or delete commits per transaction, 1–10,000. The single writer is released between chunks, so this bounds how long one request can hold it and a failure loses at most the chunk in flight; larger spreads the cost of a commit over more documents, smaller lets other writers in sooner ([ADR-086](decisions.md)). A chunk of large documents ends sooner, when they take an eighth of the memory that the store leaves (56 MiB with 1 GiB, 184 MiB with 2 GiB). After its first chunk a request waits for the writer with no time limit, and a failure after it is answered `partially_applied` ([ADR-192](decisions.md)) |
| `cluster.sync_interval_secs` | — | `5` | How often to contact each peer for an anti-entropy round. A tick makes **several pulls** from a peer while it is behind: a pull that came back full, at 1,024 entries or 16 MiB, is followed by another, round-robin across the tick's peers, until every pull comes back short of the cap or the tick has spent this interval ([ADR-157](decisions.md)). So the interval is what bounds a tick's own length, not what bounds how fast a backlog drains: another pull is started only when the pull before it would have fitted in what is left of the interval, so a draining tick stops short of its own period rather than one pull past it. A tick that overruns anyway — one stuck behind the single writer, or a pull slower than every pull before it — is logged at `WARN` and the next follows a full interval after it. **A tick that spends its whole budget while still advancing on a peer does not wait out that interval**: it resumes at once instead, and keeps resuming, tick after tick, for as long as it stays advancing ([ADR-195](decisions.md)) — so a deep, actively draining backlog produces `merged from peer` lines for that peer back-to-back rather than one every `cluster.sync_interval_secs`, and `kimmy_sync_reset_ticks_total` counts how many of a node's ticks were one of these resumptions. A tick that instead hits the pull ceiling (`MAX_PULLS_PER_CONTACT`) is never resumed this way, whether or not it was advancing, and does wait out the interval. **The line names where the time went**: `serve_ms`, `wait_ms` and `apply_ms` are this tick's pulls summed by phase (the peer's walk and the wire; queued for this node's single writer; the commits and their fsync — the same three [`kimmy_sync_pull_seconds`](#metrics) phases, added up rather than read as a histogram), and `slowest_peer`/`slowest_peer_ms` name the contact whose pulls accounted for the most of the tick, which is not always the contact with the single slowest pull. Read together they answer "why" without a sampler: a tick logged with `wait_ms` far above `apply_ms` and `serve_ms` is queued behind the writer, not slow to walk or slow on the wire |
| `cluster.discovery_interval_secs` | — | `30` | How often to re-resolve seeds. Must repeat, or a node never sees peers that joined later |
| `cluster.fanout` | — | `3` | Peers contacted per round. A cap, not a quota — a smaller cluster contacts everyone. While this member holds a whole-database snapshot pull ([A stalled snapshot pull](#a-member-that-is-catching-up)), the peer of one such pull is asked last in the round: one of these contacts where the choice had taken it already, otherwise one more. Several held pulls take turns ([ADR-202](decisions.md)) |
| `cluster.catch_up_wait_secs` | — | `120` | How long a member whose catching-up marker is set waits with no peer reached that could say whether it is behind before it serves, marked `unknown` ([ADR-202](decisions.md)). Must be greater than zero. Owner work stays off past it. It is also how long a member that owes the replay of this member's own origin holds the clear (then the member serves as `unknown`), and the start-race guard's window from the first contact; how long an owing member must be gone to be treated as having left is the longer of this and 600 s ([ADR-212](decisions.md)). See [A member that is catching up](#a-member-that-is-catching-up) |
| `cluster.expected_members` | `KIMMY_CLUSTER_EXPECTED_MEMBERS` | unset | The number of members the cluster is meant to have (the StatefulSet's `replicas`). Members that start from nothing together clear their markers against each other only once this many have been reached. Unset trusts discovery. The members also wait for this many before they drop [the spent lives](#documents-that-are-made-and-deleted-over-and-over) of merge states, so set it before the upgrade to 0.76.0. Must be at least 1 when set |
| `cluster.ddl_confirm_timeout_secs` | — | `10` | How long `createIndex` and `dropIndex` wait for every live member to apply or refuse the change before answering ([ADR-140](decisions.md)). A member that does not answer in time, is too far behind for one push to reach, or did not answer the last push and is not pushed to for a while, is named `pending` in the response and receives the change through anti-entropy ([ADR-143](decisions.md), [ADR-191](decisions.md)). A request whose deadline passes does not cancel the push it was waiting on. `0` turns the confirmation off. Needs `membership` |
| `cluster.divergence_repair` | — | `true` | Whether this member repairs what the divergence check finds: the document repair of a confirmed cut-digest finding and the definition repair of a confirmed definition finding. The detectors run either way; `false` makes the member detect only, as 0.49.0 does, and counts each skipped plan `disabled`. Does not touch the count half's repair. Read at start. **A rollback effect:** a 0.49.0 binary refuses to start on a config that names this key (or the two below) at any value, so remove them before rolling back |
| `cluster.repair_max_documents` | — | `2000000` | The most live documents a collection may hold for the document repair to pull it; above it the repair is counted `too_large` and left to you. Must be greater than zero |
| `cluster.repair_max_index_documents` | — | `250000` | The most live documents a collection may hold for the definition repair to build an index in it. The build holds the single writer for its whole length, so this is lower than the key above. Must be greater than zero |
| `cluster.register_repair_cooldown_secs` | — | `600` | How long a repair that pulls a whole database waits before it is tried again with that peer, after the pull failed or was released for not moving; and how long a peer's answer that it holds a fact parked is remembered. With clustering on it must be at least `cluster.catch_up_wait_secs` |
| `cluster.push_notify_enabled` | — | `true` | Whether this member sends best-effort `Notify` wake-up hints to live peers on local commit and wakes its pull loop early on inbound hints ahead of its witnessed watermark. Set `false` to revert to pure timer-driven pulls (`cluster.sync_interval_secs`). Periodic pull anti-entropy remains the sole correctness mechanism either way |
| `cluster.push_notify_debounce_ms` | — | `25` | Trailing-edge burst coalescing window in milliseconds for best-effort `Notify` hints on local commit, and minimum spacing between wake-triggered pull ticks (`0` to `10000`, [ADR-292](decisions.md)). When idle (no hint sent within the window), the first local commit fires immediately on the leading edge; follow-up commits within the window coalesce into a single trailing hint. At most one hint is kept in flight per peer |
| `cluster.membership` | — | `true` | Gossip liveness over UDP. Off falls back to discovery-only peers |
| `server.tls.cert_file` | `KIMMY_TLS_CERT` | — | PEM chain, leaf first. TLS is on when this and the key are both set. Re-read on SIGHUP, or within 60s of changing |
| `server.tls.key_file` | `KIMMY_TLS_KEY` | — | PEM private key (PKCS#8, PKCS#1 or SEC1) |
| `server.rate_limit.login_per_ip` | — | `10` | Failed logins per client address per window. `0` disables |
| `server.rate_limit.login_per_ip_window_secs` | — | `60` | |
| `server.rate_limit.login_per_user` | — | `0` | Failed logins per username across all addresses. Off by default — it is a real defence and a real lockout, see [Security](security.md#login-rate-limiting) |
| `server.rate_limit.login_per_user_window_secs` | — | `300` | |
| `server.rate_limit.trusted_proxy_header` | — | — | Unset means use the socket peer. **Only set it if a proxy you control rewrites the header** |
| `server.rate_limit.max_tracked_keys` | — | `100000` | Bounds the limiters' own memory; the key space is attacker-controlled |
| `server.rate_limit.per_principal` | `KIMMY_RATE_LIMIT_PER_PRINCIPAL` | `0` | Requests per authenticated principal per window, on every route that takes a token. `0` disables — the default. See [Security](security.md#limits-on-authenticated-requests) |
| `server.rate_limit.per_principal_window_secs` | `KIMMY_RATE_LIMIT_PER_PRINCIPAL_WINDOW_SECS` | `60` | |
| `server.request_timeout_secs` | `KIMMY_REQUEST_TIMEOUT_SECS` | `30` | Deadline for a request still waiting for its body, for an embedding provider, or for the lookup of a webhook's or provider's host; `503 timeout` past it. It also ends an aggregation, a `find` or `count` scan and an update, delete or find-and-modify that has not yet written anything (ADR-266), which stop themselves at their next look at the clock; an index build, a bulk insert, a backup, a restore and a database drop run to completion and are answered however late ([Limits on a request](#limits-on-a-request)). Change streams and `GET /v1/admin/backup` are exempt. An `/mcp` tool call has the same deadline (a write that cannot take the storage writer in time is answered as a tool result, `isError: true` with `error: timeout`, `retry: wait`, nothing written), and it covers the request body and the call together (a call gets what the body left; a body still arriving at the deadline is answered `503 timeout`) |
| `server.max_body_bytes` | `KIMMY_MAX_BODY_BYTES` | `2097152` | Largest request body; `413 payload_too_large` over it. The default is what every release has enforced. Decided first, while the body is read: a document that a small body would grow past 16 MiB is refused after it, `413 document_too_large` ([ADR-250](decisions.md#adr-250--size-caps-at-client-admission)) |
| `aggregate.memory_limit_bytes` | `KIMMY_AGGREGATE_MEMORY_LIMIT_BYTES` | half the pool | The most bytes (an estimate of what the documents take parsed, [below](#what-the-limit-refuses-today)) one aggregation may hold at once: the documents it reads, each stage's input and output while the stage runs, the groups and joined arrays it builds, and its answer ([Aggregation](aggregation.md#what-one-request-may-hold-in-bytes)); also what one `find`, one indexed write or one filtered vector search holds of the keys of an index range, the documents a write matches and the ids a filter admits ([below](#aggregation-memory)). Over it, `413 answer_too_large` naming what held the memory, at the first byte over. At least 1 MiB. **Unset, it is derived** (see [Aggregation memory](#aggregation-memory)); an explicit value wins. **Breaking in 0.59.0**: a pipeline whose held bytes pass the limit ran before and is refused now |
| `aggregate.memory_pool_bytes` | `KIMMY_AGGREGATE_MEMORY_POOL_BYTES` | a tenth of the memory | The most bytes (the same estimate) all aggregations on this node, and the finds, writes and filtered vector searches that hold the keys of an index range, the ids a filter admits or the answers to `covers`, may hold together. A request reserves from it as its own total grows and returns it when it ends; one the pool cannot cover is answered `503 timeout` with `retry: wait` and `Retry-After: 1`. At least `aggregate.memory_limit_bytes`. **Unset, it is a tenth of the memory limit of the process's cgroup** (the tightest cgroup v2 `memory.max` or `memory.high`, else v1 `memory.limit_in_bytes`, from its own cgroup up to the root) **or, with none, of the machine's RAM**; the startup log names the file or says which. See [Aggregation memory](#aggregation-memory) |
| `aggregate.expression_memory_bytes` | `KIMMY_AGGREGATE_EXPRESSION_MEMORY_BYTES` | a quarter of the memory | The most bytes (the same estimate) that the values in hand of expressions, filters and sort keys may take on this member, of all requests together: in a stage, a `find`, a write, `arrayFilters`, the filter of a watch or a webhook ([Memory of expressions](#memory-of-expressions)). It is an account beside the pool. One request may take all of it; over it, `413 answer_too_large`; requests that need much of it have it one after the other, and one that has waited five seconds for its turn is answered `503 timeout` with `retry: wait`. At least 1 MiB. Unset, it is worked out from the memory that `aggregate.memory_pool_bytes` is worked out from. New in 0.76.0 |
| `storage.cache_bytes` | — | an eighth of the memory, at least `268435456` | Bound on redb's page cache — most of the node's resident memory. Unset, it follows the memory the process may use ([The two caches](#the-two-caches)). Filled by reads and never released on a timer, so RSS settles at the busiest period's level; lower it on a machine shared with other programs or members. Budget ~1.25× this value in resident memory when full: each cached page is held in an `Arc<[u8]>` whose 16-byte header places power-of-two pages into mimalloc's 1.25× size class (so a 256 MiB cache occupies ~320 MiB resident when full) |
| `vector.index_cache.max_bytes` | — | an eighth of the memory, at least `536870912` | Bound on the HNSW graphs and the packed vectors kept in memory across vector collections, those being read or packed by a search among them; the least recently searched are evicted first, packed vectors before graphs. Unset, it follows the memory the process may use ([The two caches](#the-two-caches)). About `dim × 4 + 5,000` bytes per chunk (6.5 KB at 384 dimensions, 11 KB at 1,536); size it so the routinely searched collections fit, or their searches pay a rebuild. A single graph over the whole bound is held anyway. `0` lifts the bound (ADR-103) |
| `vector.index_cache.build_concurrency` | — | `1` | How many HNSW graphs are built at once, on builder threads off the request path (ADR-245). A search of a collection whose graph is being built is answered by the graph it had, or by an exact scan under `server.request_timeout_secs`. A build is CPU and memory bound (a 100,000 × 384 graph peaks at about 1.3 GiB, and one build takes half of the processors, or up to 4 where there are 8 or fewer, so **a value above 1 multiplies that**: 4 builds on 64 processors are 128 threads, where 0.75.0 took 16), and the first start of 0.52.0 asks for every collection's, so they queue. At least `1`. 0.51.x refuses a configuration that names it: remove it before rolling back |
| `auth.root_user` | `KIMMY_ROOT_USER` | `root` | First start only |
| `auth.root_password` | `KIMMY_ROOT_PASSWORD` | — | Required unless `--insecure-no-auth`. Off loopback, an example's value (`changeme`, `hunter2`, …) is refused |
| `auth.jwt_secret` | `KIMMY_JWT_SECRET` | — | **Required whenever auth is on**, single node or cluster — without it the node refuses to start rather than sign tokens with a built-in constant. ≥32 bytes (was 16 up to 0.16.x), and **identical on every node** of a cluster |
| `auth.jwt_previous_secret` | `KIMMY_JWT_PREVIOUS_SECRET` | — | The secret being retired, accepted for verification only while a rotation is in progress; tokens are never signed with it. Same length floor and the same placeholder refusal; must differ from `jwt_secret`. Remove it one `token_ttl_secs` after the roll — see [Rotating the signing secret](security.md#rotating-the-signing-secret) |
| `auth.token_ttl_secs` | — | `3600` | Also the revocation delay, and how long a previous secret has to stay configured after a rotation |
| `auth.insecure_no_auth` | `KIMMY_INSECURE_NO_AUTH` | `false` | Loopback binds only. Refused together with `auth.oidc` |
| `auth.local.login` | `KIMMY_LOCAL_LOGIN` | `always` | `always`, `loopback_only` or `disabled`. Where `/v1/auth/login` and `/v1/auth/refresh` answer; `loopback_only` judges the **TCP peer**, never a forwarded header, so a same-host proxy makes everyone look local. Governs minting only — issued tokens keep verifying. `disabled` needs `auth.oidc` — see [Security](security.md#local-login-is-a-mode) |
| `auth.oidc.issuer` | `KIMMY_OIDC_ISSUER` | — | Federate with one external OIDC provider. `https` only — the signing keys come down this URL. Setting it obliges `audience` |
| `auth.oidc.audience` | `KIMMY_OIDC_AUDIENCE` | — | The `aud` a federated token must carry. Required: a provider signs for every application that trusts it |
| `auth.oidc.roles_claim` | `KIMMY_OIDC_ROLES_CLAIM` | `roles` | `groups` for Entra ID. Getting it wrong is quiet — every federated caller arrives with no grants |
| `auth.oidc.subject_claim` | `KIMMY_OIDC_SUBJECT_CLAIM` | — | A claim (`preferred_username`, `email`, `upn`) carried as a federated principal's **display** name in `whoami` and the audit record. Display only: `sub` stays the identity for everything that decides anything. Unset keeps `sub` — see [Federation](federation.md#a-readable-subject-subject_claim) |
| `auth.oidc.refresh_interval_secs` | `KIMMY_OIDC_REFRESH_INTERVAL_SECS` | `300` | How often the provider's JWKS is re-fetched. An unknown `kid` triggers one rate-limited refetch besides |
| `auth.oidc.role_mappings` | — | `[]` | File-only. A claim value and the grants it is worth. **`admin` is refused** — see [Security](security.md) |
| `auth.oidc.allow_federated_admin` | — | `false` | Whether a stored role a federated principal holds may grant `admin`. Off, the action is dropped and the drop is logged once naming this setting; on, the startup summary announces it. File-only, like `role_mappings` ([ADR-067](decisions.md) makes `admin` local-only, [ADR-074](decisions.md) adds this setting; [Security](security.md)) |
| `cluster.enabled` | `KIMMY_CLUSTER_ENABLED` | `false` | Naming seeds implies it. In containers also set `cluster.bind` |
| `cluster.bind` | `KIMMY_CLUSTER_BIND` | `0.0.0.0:7900` | Gossip |
| `cluster.seeds` | `KIMMY_SEEDS` | `[]` | Naming seeds implies `enabled` |
| `cluster.cluster_secret` | `KIMMY_CLUSTER_SECRET` | — | Required when clustering |
| `webhooks.allowed_hosts` | — | `[]` | Hosts a webhook may target beyond the public internet. Empty means public addresses only |
| `webhooks.max_concurrent_deliveries` | — | `8` | Deliveries in flight at once. A bound, and what stops one dead endpoint delaying the others |
| `webhooks.max_payload_bytes` | — | `1048576` | Largest request body. Batches are trimmed; a single oversized document is sent without `fullDocument` |
| `vector.worker_enabled` | `KIMMY_DISABLE_VECTOR_WORKER` (inverse) | `true` | Run the embedding worker on this node. Off makes the node a consumer of embeddings by replication rather than a producer of provider calls; search is unaffected |
| `vector.batch.max_chunks` | — | `32` | The most chunks one embedding provider call carries ([ADR-095](decisions.md)). Below every hosted provider's per-request input cap |
| `vector.batch.max_tokens` | — | `32768` | The most *estimated* tokens one call carries, by the estimate a collection's `chunk.max_tokens` uses (one token per two bytes). 32 default-sized chunks, about 64 KiB of text. A single document over this goes alone |
| `vector.batch.max_wait_ms` | — | `100` | How long a partial batch waits for more documents once the stream is idle. A backlog fills batches without waiting; a quiet collection's document is delayed by at most this. `0` sends whatever has queued; refused above `10000` |
| `vector.provider.allowed_key_env` | — | `["OPENAI_API_KEY", "COHERE_API_KEY", "GEMINI_API_KEY", "DEEPINFRA_API_KEY", "KIMMY_PROVIDER_*"]` | Environment variables an embedding provider may be handed as its key: exact names or prefixes with one trailing `*`. Every `KIMMY_*` other than `KIMMY_PROVIDER_*` is refused regardless, and listing one is a startup error ([ADR-115](decisions.md)) |
| `vector.provider.allowed_hosts` | — | `[]` | Hosts a provider may be sent to beyond the public internet, with `webhooks.allowed_hosts` semantics. An Ollama or llama.cpp on `localhost` or the LAN needs its host here |
| `vector.provider.endpoints_locked` | — | `false` | Refuse every provider kind but `profile`, `byo` and `local` when a collection is configured |
| `vector.providers.<name>` | — | none | A server-defined provider — the fields a collection's `provider` takes, as TOML keys — that a collection uses as `{"kind":"profile","name":"<name>"}`. Held to the two rules above at startup and by `check-config` |
| `vector.max_semantic_subscriptions` | — | `64` | Maximum active semantic subscriptions per collection, counted across active WebSocket semantic `watch` streams and registered semantic webhooks. Refuses new registrations past the cap with `429 rate_limited`. Must be at least `1` |
| `audit.mode` | — | `denials` | `off`, `denials`, `writes` or `all`. Records go to the `kimmy::audit` target |
| `log.level` | `KIMMY_LOG_LEVEL` | `info` | `RUST_LOG` overrides |
| `log.format` | `KIMMY_LOG_FORMAT` | `pretty` | `pretty` or `json` |

[`kimmy.example.toml`](../kimmy.example.toml) documents every setting inline.

### Limits on a request

Three of the settings above bound what one authenticated caller can cost the
node ([ADR-099](decisions.md)), and each defaults to what the server already
did. `request_timeout_secs` is a deadline on *waiting*: a request whose body
is still trickling in, or whose embedding-provider call or lookup of a
webhook's or provider's host has stalled, is abandoned with `503 timeout` at
30 s. It is also a deadline on the synchronous work that checks it
([ADR-266](decisions.md)): an aggregation (every stage, the expression
iteration operators, `$lookup`, `$graphLookup`, the reads of other collections
and the pipeline of a `$merge` or `$out`), the scan under a `find` or `count`,
and an update, delete or find-and-modify until its first commit. Each looks at
the clock every millisecond or so of work and, past the deadline, stops with the same
`503 timeout`, freeing its worker; a read or a pure computation is simply
abandoned. A request that commits more than once follows ADR-192: the
deadline cuts it only before its first commit. A `$merge` or `$out` is cut
while its pipeline runs and before its target is created, and a multi-document
update or delete before its first chunk commits; after that they keep going to
their end and are answered with what landed. An index build, a bulk
insert, a backup, a restore and a database drop are not cut: they run to
completion and are answered however late. So a query that must run longer than
30 s needs the setting raised; one that is merely forgotten no longer holds a
worker. `max_body_bytes` is the ceiling axum always applied, now yours to
move; `/mcp` reads its bodies under rmcp's own 4 MiB limit. `per_principal` is
off until you set it; when you do, `kimmy_rate_limited_principal_total` is the
series that tells you whether the number is right, and `3000` over `60`
seconds (fifty a second, sustained, per principal) is a defensible place to
start. Two principals behind one address are limited separately; one principal
across many addresses is limited once. Details and the reasoning are in
[Security](security.md#limits-on-authenticated-requests).

### Aggregation memory

A pipeline holds its documents whole, so one aggregation can hold more than a member has: a
thousand documents each given an 8 MiB string by `$addFields` are 8 GB, and every value of
it is legal. Two settings bound it ([ADR-269](decisions.md)), both in an estimate of the memory the held documents take parsed, not in their BSON size (see below):

- **`aggregate.memory_limit_bytes`** is what **one request** may hold at once. Over it the
  request is refused `413 answer_too_large`, naming what held the memory (the source read, a stage's
  output, a join, the answer), the bytes and the limit. It is a fact about the request: sending it
  again changes nothing until the pipeline asks for less (a leading `$match` narrows what is read;
  `$project`, `$limit` or `$match` after it reduce what later stages hold) or the limit is raised.
- **`aggregate.memory_pool_bytes`** is what **all aggregations on the node**, the index-range keys
  of the `find`s that hold them, the keys and documents of an indexed write, and the ids a filtered
  vector search admits (below), may hold together.
  A request takes from it as it grows and returns it however it ends; an answer still being sent keeps its bytes until the last of them is written. One that finds it full is
  **granted oldest first**: it waits for bytes to be freed, up to its request deadline
  (`server.request_timeout_secs`), when another request that holds bytes is younger, and is refused
  `503 timeout`, `retry: wait`, `Retry-After: 1` when it is the youngest holder, when its deadline comes,
  or when it alone would pass the whole pool: nothing was done, and the same request is answered when
  the others have finished. Equal requests ramping up together against a pool that holds two answer two
  and refuse the youngest; a wait is not counted as a refusal in
  `kimmy_aggregate_memory_pool_refusals_total`.

**A `find` over an index range draws on the same pool, past its window.** A `find` whose filter
uses an index for a range (`{t: {$gt: x}}`, anything that is not one complete key or a union of
them) and that is not sorted, or is sorted by `{_id: 1}`, returns its page in `_id` order, which
the index does not give: it reads the range and keeps the smallest document keys of it, `skip +
limit` of them at first, and while the rest of the filter rejects what it finds it goes back for
twice as many. **The keys of a pass that stays within the window are not charged** (at most
`skip + limit` of them, and no more than the 10,000 a page may hold, with the one a smaller key
replaces for a moment), as the page of documents the `find` holds is not: a `find {created:
{$gte: x}} limit 20` over a range its filter accepts holds 21 keys, never asks the pool, and is
answered when aggregations have filled it. The first key past that makes a lease named `the index
range of the filter` on the pool, charged for every key held from then on, under the same
per-request limit (`aggregate.memory_limit_bytes`), at about 82 bytes a key for an `_id` of up to
24 bytes (an integer or an ObjectId) and 100 for one of up to 40. Past the limit the answer is
`413 answer_too_large` naming the lease, the bytes and the limit; the pool's `503` is as above
(the youngest holder is refused, an older one waits up to the deadline). The keys are given back
when the `find` ends, however it ends. What a member's limit holds:

| Container memory | One request | Keys of one pass | A range that is always answered (a filter that rejects every candidate) | Always refused |
|---|---|---|---|---|
| 2 GiB | 107,374,182 | 1,309,441 | up to about 2.6 million entries, less the window | over about 3.9 million |
| 8 GiB | 429,496,729 | 5,237,764 | up to about 10.5 million, less the window | over about 15.7 million |
| 16 GiB | 858,993,459 | 10,475,529 | up to about 21 million, less the window | over about 31 million |

The largest pass holds between a third and a half of a range that is many times the window; a
pass can be larger when the window is large against the range, so between the two columns it
depends on the window (`skip + limit`), and a `skip` of more than the keys of a pass is refused at
its first pass whatever the filter, if the range holds that many entries past the cursor. **Any
other path of a `find` holds no keys and never asks the pool**: an exact probe of one key or of
several (`{t: 5}`, `{t: {$in: [..]}}`), a lookup by `_id`, a scan of the collection, and a `find`
sorted by anything but `{_id: 1}` (which reads the range in index order and holds `skip + limit`
documents); so does `count`. To avoid the `413`: narrow the filter on the indexed field so that
its range is smaller; sort by anything but `{_id: 1}` (`{_id: -1}` included) when `skip + limit`
is at most 10,000, the most a sorted `find` accepts; use a smaller `skip` and page with `cursor`;
or raise `aggregate.memory_limit_bytes`. (Sorting by `{_id: 1}` and paging does not help: the
first page is the one that reads the range.) A `find` that does hold keys is counted with the
aggregations: its refusals in `kimmy_aggregate_memory_limit_refusals_total` and
`kimmy_aggregate_memory_pool_refusals_total`, and its keys in
`kimmy_aggregate_memory_pool_used_bytes`, and **it competes with them for the pool**, which bears
on sizing `aggregate.memory_pool_bytes` for a node that serves large range queries. A `find` over
a range this large still reads the whole range for every page, which is slow; a paged walk that
holds no keys is planned ([ADR-270](decisions.md), "For later").

**A write over an inexact index range draws on the same pool, and never waits for it.** An `update`,
`delete` or `find_and_modify` whose filter uses an index with an inexact range (a range predicate or
a leading prefix of a compound index) gathers the document key of every entry of its range under the
node's single writer before it reads a document, and a `multi` write gathers the whole range again
for each `storage.multi_chunk_docs` documents (for each commit, where it is of 10,000 entries or fewer). **An exact index plan** — an equality pinning every field of the index (such as a
queue claim `{status: "pending"}` on `{status: 1}`), or a `$in` on its last field behind equalities
on the rest — **streams directly inside the write transaction** without gathering keys or touching
the pool ([ADR-270](decisions.md), second addendum, item 11(b)), seeking past the previous chunk's
last `_id` on each chunk of a `multi` write. **The first 10,000 keys of an inexact gather are not
charged**, so an ordinary indexed write never asks the
pool; the 10,001st makes a lease named `what the write holds` on the pool, charged for every key
held then and every one after, at about 82 bytes a key (the same estimate as a `find`'s: 100 for an
`_id` of up to 40 bytes), and for the documents the write then matches (up to `multi_chunk_docs` a
chunk, with their stored bodies; one for a `find_and_modify`, the best it has met). A write that
takes no lease (a scan, an `_id` lookup, an exact index plan, or an inexact range within the 10,000)
holds what it always has and touches nothing. **Where the limit or the pool has no room for one
more document, the chunk ends and the `multi` write goes on in the next commit.** Refused are a range
whose keys alone are too many and a first document that finds no room beside them. Past the limit the answer is `413 answer_too_large`;
**the lease never waits**: a write holds the writer, and a wait there would stall every other write,
a replica's apply and the shutdown, so a full pool is refused `503 timeout` (`retry: wait`) at once,
whoever is older, and nothing is written in either case. The lease is kept at the most the request
held until the request ends, so that a later chunk of a `multi` write is not asked to take the whole
again from a full pool: it asks the pool only for what its keys and matched documents together come
to past the most an earlier chunk held, and for nothing if they come to no more. A later chunk whose
first document finds no room when the pool is full is refused `503 timeout` after a
first commit, which is `500 partially_applied` with the counts that landed and the refusal as
`cause`; a range that grows past the limit is the same with the `413` as `cause`, as
any failure after a first commit is ([ADR-192](decisions.md)). The gather also ends at the request
deadline (`503 timeout`) and at the node's stop, with nothing written; after a first commit only the
node's stop reaches it (`partially_applied`, cause `stopping`). To avoid the `413` on an inexact
range: narrow the filter on the indexed field so that its range is smaller, which can be done in
several writes, each over part of the range, or raise `aggregate.memory_limit_bytes`.

| Container memory | One request | Keys of a gather (82 bytes) | Ids a filtered vector search admits (126 bytes for an integer or ObjectId `_id`) |
|---|---|---|---|
| 2 GiB | 107,374,182 | 1,309,441 | 852,176 |
| 8 GiB | 429,496,729 | 5,237,764 | 3,408,704 |
| 16 GiB | 858,993,459 | 10,475,529 | 6,817,408 |

**A filtered vector search draws on it too.** A `vector_search`, `hybrid_search` or `$vectorSearch`
with a `filter` collects the ids the filter admits (a set the join consults, and a list of them while
there are no more than 1,000, for the join that reads their chunks by key). The filter is read once,
in the order the access path finds cheapest, and holds no key and no page of documents; the ids are
the one thing kept. **The first 10,000 are not charged**; the one past them makes a lease named `the
documents the filter admits`, charged for all of them and every one after, under the same limit, at
about 126 bytes an id for an integer or ObjectId `_id`, 162 for a string of 24 characters and 180
for a binary of 40. A full pool is waited for, oldest first, as for an aggregation, since a read holds
no writer; a `$vectorSearch` stage draws on the budget of its pipeline, so a pipeline has no second
limit. To avoid the `413`: narrow the filter so that it admits fewer documents, or raise
`aggregate.memory_limit_bytes`. The hits are the same as before: the join ranks by score, then key,
whatever order the ids arrive in.

**The defaults are derived, not fixed.** The budget counts an estimate of the memory the
held documents take parsed (a document of many small fields is charged many times its BSON size),
and a request takes a little more than that while it builds its answer, so a
fixed 1 GiB a request would end a member in a 2 GiB container. Unset, the settings are worked out at
startup from the memory the process may use: **the memory limit of the cgroup it runs in**, which
is the tightest `memory.max` or `memory.high` from the process's own cgroup (the path in `/proc/self/cgroup`, as under
systemd with `MemoryMax=` or `MemoryHigh=`, or in a host cgroup namespace) up through its parents to
`/sys/fs/cgroup` (cgroup v2; `memory.high`, past which the kernel slows a process down, counts since 0.76.0), else the same walk over `memory.limit_in_bytes` under
`/sys/fs/cgroup/memory` (cgroup v1, the `memory` controller's path); at any level, `max`, a missing
file, an unreadable value, `0` and a limit above the machine's RAM are no limit. In a private cgroup
namespace (the usual container) the process's path is `/` and the root file is the container's own
limit, as before. With no limit anywhere: the machine's RAM (`MemTotal`), else 2 GiB assumed. **The pool is a tenth of it and one request may hold half the pool**
(at least 2 MiB and 1 MiB). A 2 GiB container gets a pool of 214,748,364 bytes (about 200 MiB) and
107,374,182 a request; a member with 8 GiB of RAM and no limit, about 820 MiB and 410 MiB. The startup
log has the summary (`aggregate=[limit=..B pool=..B]`) and an `INFO` line, `aggregate memory: pool ..
bytes (derived from the cgroup memory limit in ..), per-request limit .. bytes (..)`, that says where
each figure came from: the cgroup file, the RAM, or set explicitly. **An explicit value always wins**
(the file, the environment or a flag); set alone, a limit raises the derived pool to at least that
limit, and a pool alone gives half of it to a request. A limit under 1 MiB, a pool under 1 MiB, or a
pool under an explicit limit is refused at startup.

**Sizing.** Raise them only knowing what a request costs: take the memory you can give
aggregations, divide by about 4 for the parsed overhead and by the two copies a stage holds, and that
is the pool; the request limit is the share of it you are willing to give one caller, usually a half
or a quarter. `storage.cache_bytes` and `vector.index_cache.max_bytes` are
separate ([The two caches](#the-two-caches)). `kimmy_aggregate_memory_pool_used_bytes` is the pool in use now, and a rise in
`kimmy_aggregate_memory_pool_refusals_total` is more concurrent large requests (aggregations,
finds, writes and filtered vector searches) than the pool holds;
`kimmy_aggregate_memory_limit_refusals_total` is pipelines that need more than a request may
have. A pipeline that ran under 0.58 and holds more than the limit is refused now: that is the
breaking line in the CHANGELOG.

#### What the limit refuses today

What the derived figures are, for the usual container sizes (in estimated parsed bytes, see
below):

| Container memory | Pool (`aggregate.memory_pool_bytes`) | One request (`aggregate.memory_limit_bytes`) |
|---|---|---|
| 2 GiB | 214,748,364 (205 MiB) | 107,374,182 (102 MiB) |
| 8 GiB | 858,993,459 (819 MiB) | 429,496,729 (410 MiB) |
| 16 GiB | 1,717,986,918 (1.6 GiB) | 858,993,459 (819 MiB) |

**What a document is charged is what it costs parsed, not its BSON size.** A parsed document keeps
a table bucket, a key and a value slot for every field, whatever the value: about 190 bytes a field
on top of the value itself. So a document of one long string is charged about its BSON size, and a
document of many small fields many times it: **a document of 400 integer fields counts about 24 times
its BSON size.** What a few shapes are charged (measured with a counting allocator, ADR-269 has the
table), and how many of each a request can read before the source read is refused:

| Document | BSON | Charged | Read by a 2 GiB member | by an 8 GiB member |
|---|---|---|---|---|
| one 4 KiB string | 4,120 | 5,372 (1.3 x) | 19,987 | 79,950 |
| 10 integer fields | 94 | 2,978 (32 x) | 36,055 | 144,223 |
| 100 fields (50 integers, 50 strings of 60 bytes) | 3,944 | 27,728 (7 x) | 3,872 | 15,489 |
| **400 integer fields** | 3,904 | 92,348 (24 x) | **1,162** | **4,650** |

**What is charged is what a stage holds** (ADR-270). A pipeline takes its source a document at a
time and each stage passes it on, so a stage that holds nothing between documents (`$match` after the
first, `$project`, `$addFields`, `$replaceRoot`, `$unset`, `$redact`, `$unwind`, `$skip`, `$limit`)
charges nothing that lasts, and the stages that keep a state charge the state as it grows:

| Stage | Holds, and is refused as | Charged |
|---|---|---|
| `$count` | a counter | nothing |
| `$group`, `$bucket`, `$sortByCount` | `the buckets of $group` (`$bucket`, `$sortByCount`): the groups and what each accumulator keeps | a group when it is made, a value when it is kept |
| `$sort` followed by `$limit` (and a `$skip` between them) | `the heap of $sort`: the first `skip + limit` documents and their keys | a document when it is kept, given back when it is turned out |
| `$sample` | `the reservoir of $sample`: the documents it will answer | a document when it is kept, given back when it is replaced |
| `$sort` with no `$limit` after it | `the input of $sort`: all its input, and `the sort keys of $sort`: the keys it reads from each document, at the price the heap charges them | each document as it reaches it, its keys as they are read |
| `$bucketAuto`, `$setWindowFields`, `$densify`, `$fill`, `$facet`, `$lookup`, `$graphLookup`, `$unionWith` | `the input of $sort` (and so on): all their input | each document as it reaches them |
| the answer | `the output of the pipeline` as the documents arrive, then `the answer` (the same lease, renamed: the documents are charged once and not walked again) | the documents, and the JSON built from them |
| the output of a `$facet` branch, of a `$lookup` or `$unionWith` sub-pipeline | `the output of a $facet branch`, `the output of a sub-pipeline` | the documents the branch or sub-pipeline answers |

**`explain: true` says which of these a stage is** (`hold`: `streams`, `state` or `blocks`, with the `state`, and for a heap its `heapDocuments`), derived from the chain the executor builds, and says whether the source streams (`source.streams`) or is read whole ([Aggregation](aggregation.md#performance)); it also says when a `$skip` and `$limit` at the head bound the index walk (`source.sourceBound`) and how an inexact index range is read, whole or in passes, with its keys held under the pool (`source.indexRange`: `the index range of $match`).

So `[{$count: "n"}]`, `[{$limit: 5}]`, `[{$sort: ..}, {$limit: 10}]`, `[{$group: {_id: "$k", n:
{$sum: 1}}}]` and `[{$sample: {size: 5}}]` over a collection above the per-request limit are answered,
in the memory of what they keep, and so is `[{$addFields: ..}, {$match: ..}]`. Only a pipeline that
**begins with a stage that blocks** (the last row but one) reads its source whole, charged as `the
source read`, and so does a pipeline whose first stage after a leading `$match` is one of them. A leading `$match` narrows the source (an indexed equality or range reads its
candidates and not the collection). A `$group` over keys that never repeat holds one bucket for each
document, and a `$push` or `$addToSet` holds every value it is given: streaming does not help them and
they are refused at the limit, as is a `$sort` with no `$limit`. A `$skip` and a `$limit` are moved
ahead of the stages that neither filter nor change the number of documents, so `[{$project: ..},
{$sort: ..}]` is held where it is and `[{$sort: ..}, {$project: ..}, {$limit: 10}]` is a heap of ten.

The answer is one body. The documents it is made of and the JSON built from them are held until it is
sent, so an answer of more than about half the limit is refused whatever built it (`the output of the
pipeline`): `$project` the fields that are wanted, or `$limit`.

What to do about a `413` from the limit:

- **Narrow the source with a leading `$match`** (`{_id: {$gte: .., $lt: ..}}` or an indexed field).
  Only the leading run of `$match` stages narrows the read; a `$match`, `$project` or `$limit` after
  another stage reduces what the **later** stages hold and not what was read. To process a large
  collection, run the pipeline over `_id` ranges and combine the answers in the client.
- **Reduce what the later stages hold**: a `$project` that drops large fields before a `$group`,
  `$sort` or `$lookup`, a `$limit` before a stage that builds.
- **Raise `aggregate.memory_limit_bytes`** (and `aggregate.memory_pool_bytes` with it, which must be at
  least the limit), knowing that the figures are in estimated parsed bytes and a request takes a little more than it is charged while it builds its answer.

The stages that stream hold a source of any size, as the executor takes it one document at a time
([Deviations](deviations.md#memory-limit-adr-269)
keeps what is left: the stages that block, and the answer as one body).

#### Memory of expressions

An expression holds copies while it is evaluated: the operands of an operator that makes something
out of them, a variable of a `$let` that is read in two places, what a `$map` has made so far.
Each is at most 16 MiB as BSON, and an array of small documents takes up to eighty times that in
memory, so a few of them are more than a small member has. `aggregate.expression_memory_bytes` is
what all of them may take together on the member, wherever an expression, a filter or a sort key
is evaluated, reads and writes alike. It is a quarter of the memory where it is not set:

| Container memory | Memory of expressions |
|---|---|
| 1 GiB | 268,435,456 (256 MiB) |
| 2 GiB | 536,870,912 (512 MiB) |
| 8 GiB | 2,147,483,648 (2 GiB) |

It is an account beside the pool above, and the startup log says what it is and where it comes
from. The documents that are read are not counted, nor is one copy of a part of each. So a request
can take more than the setting: with documents near 16 MiB that hold a million small values,
several hundred MB more for each.

- **`413 answer_too_large`** is for a request that needs more than all of it. Keep fewer large
  values in hand at one time: name the parts that are needed (`"$items.price"` and not
  `"$items"`), or `$project` or `$unwind` the document first. Or raise the setting, if the member
  has the memory.
- **`503 timeout`, `retry: wait`** is for a request that other requests left too little to. Requests
  that need much of the memory have it one after the other: half of it is for the oldest request
  alone, and the others share the rest until it is their turn. One that has waited five seconds
  is refused, and so is the youngest where the oldest needs more than its half and all of them
  wait for each other. A write that already has the storage writer does not wait, because every
  other write would wait with it.

An ordinary expression has a few hundred bytes in hand, and the first MiB of each thread is not
drawn from the account.

### The two caches

A member keeps pages of the database file in one cache (`storage.cache_bytes`) and in another (`vector.index_cache.max_bytes`)
the graphs of its vector collections, and the packed vectors of those that are searched without a graph. **Unset, each may grow to an eighth of the memory the process may use, and to no less
than 256 and 512 MiB** ([ADR-316](decisions.md#adr-316--vector-builds-and-the-two-caches-follow-the-machine)). That memory is
found as for [aggregations](#aggregation-memory): the tightest limit of the process's cgroup and its parents, `MemoryMax=` or
`MemoryHigh=`, else the machine's RAM. A value that is set always wins. Up to 0.75.0 the defaults were 256 and 512 MiB on every machine.

The startup log has both sizes in its summary (`caches=[pages=..B graphs=..B]`) and an `INFO` line, `caches:
storage.cache_bytes .. (an eighth of the cgroup memory limit in ..), vector.index_cache.max_bytes .. (..)`, that says where
each came from: an eighth of what, the least by default, or set explicitly. `kimmyd check-config` prints the same line for the
machine it runs on. On a running member `kimmy_storage_cache_max_bytes` and `kimmy_vector_index_cache_max_bytes` are the sizes
that its caches have.

**The sizes are ceilings, not allocations.** A member with a page cache of 256 MiB, 4 GiB or 8 GiB takes the same 50 to 100 MiB
when it is ready, a tenth of a second after its start. The cache then fills with what is read and written, up to 1.25 to
1.3 times the setting, and stays there: 5.2 GiB of resident memory at 4 GiB. What the page
cache does not hold can still be in the kernel's file cache, which has what is left of the memory.

**The second one counts what is still being made.** A search of a collection without a graph packs the vectors it scans, so that
the next search has them in memory. It takes room for all of them first, one search at a time for each collection, and scans
without packing where there is none. A graph takes its room before it is read from its snapshot. So however many searches come
at once, they do not pass the bound. Up to 0.75.0 each of them could hold up to half of it for itself, uncounted. Only a graph
that is being built is not in it: see [the setting](#configuration) `vector.index_cache.build_concurrency`.

What the defaults add up to, with everything full: the page cache at 1.25 times its size, the graphs, the aggregation pool
(a tenth), and what can be held for the database file on a disk that is slow ([256 MiB, and 128 MiB with 1 GiB](#how-writes-wait-for-checkpoints)):

| Memory of the member | `storage.cache_bytes` | `vector.index_cache.max_bytes` | All together |
|---|---|---|---|
| 1 GiB | 256 MiB | 512 MiB | **1,062 MiB, 104 %** |
| 1.5 GiB | 256 MiB | 512 MiB | **1,178 MiB, 77 %** |
| 2 GiB | 256 MiB | 512 MiB | 1,293 MiB, 63 % |
| 3 GiB | 384 MiB | 512 MiB | 1,555 MiB, 51 % |
| 4 GiB | 512 MiB | 512 MiB | 1,818 MiB, 44 % |
| 8 GiB | 1 GiB | 1 GiB | 3.3 GiB, 41 % |
| 64 GiB | 8 GiB | 8 GiB | 24.6 GiB, 38 % |
| 512 GiB | 64 GiB | 64 GiB | 195.5 GiB, 38 % |

[Expressions](#memory-of-expressions) are not in this table: while they are evaluated they may take up to a quarter of the
memory more. The rest is for requests, for what the allocator keeps, and for the rebuild of a graph, which needs the new graph and a copy
of its vectors beside the old one.

**A member of 1 GiB cannot fill everything at once.** The least sizes are those of 0.75.0 and earlier, so nothing changes
there, and a member only gets to them after it has read that many pages and searched that many vectors. One of 1 GiB, with
600 MB of documents read and 80,000 vectors of 384 dimensions searched in four collections, held 800 MiB with both caches full,
and ran. When clients then loaded as many documents again, one grouped them all, and the four graphs were built again, all at
the same time, the kernel ended it for lack of memory. A member of 2 GiB went through the same with a peak of 1.3 GiB. So on a
member of less than 2 GiB that has vector collections, set the caches:

| Memory of the member | `storage.cache_bytes` | `vector.index_cache.max_bytes` | All together |
|---|---|---|---|
| 1 GiB | `134217728` (128 MiB) | `100663296` (96 MiB) | 486 MiB, 47 % |
| 1.5 GiB | leave it unset (256 MiB) | `201326592` (192 MiB) | 858 MiB, 56 % |

```toml
# A member of 1 GiB
[storage]
cache_bytes = 134217728
[vector.index_cache]
max_bytes = 100663296
```

With these the member of 1 GiB went through the same load with a peak of 820 MiB. It keeps the graphs of some 15,000 vectors of
384 dimensions in memory, or one larger graph alone, and loads the others from their snapshots when they are searched.

**Several members on one host, or a member beside other programs.** A member without a memory limit of its own sees the RAM of
the whole machine and takes an eighth of it for each cache, and so does every other member there. Three of them on one host can
grow to more than the host has. Give each a limit (`docker run --memory`, `MemoryMax=` in a systemd unit, `resources.limits.memory`
in Kubernetes), which all these defaults then follow, or set both values yourself in `[storage]` and `[vector.index_cache]`,
and `aggregate.memory_pool_bytes` with them. The limit is the better way, because it also holds what no setting bounds.

**The processors are shared in the same way.** A graph build takes half of the processors that the process may use, or up to 4
where there are 8 or fewer, and without a limit each member on the host counts all of them. To give a member fewer, limit them: `docker run --cpus` or `--cpuset-cpus`, `CPUQuota=` in a systemd
unit, `resources.limits.cpu` in Kubernetes. A member under a limit of 4 processors builds with 3 threads. A weight does not do it
(`--cpu-shares`, `CPUWeight=`, `resources.requests.cpu`): the member then still counts all of them.

### Memory of the merge state of a wide document

A write of a document in a collection with the merge policy `field` (the default) decodes the merge state of the document,
and decoded a state takes more than 20 times what it takes stored. For an ordinary document that is nothing. For one of 200,000
fields it is some 500 MB, for as long as the write lasts. So **a client's write may take a quarter of the memory that the
store leaves and no more** ([ADR-318](decisions.md#adr-318--the-merge-state-of-a-wide-document-does-not-end-a-member)). What the write will
take is worked out before the state is decoded. Over that it is refused with `413 document_too_large`, with nothing
stored.

The memory is found as for [aggregations](#aggregation-memory): the limit of the cgroup, or the RAM. The startup log says
the figure: `merge state memory: one write may take .. bytes (a quarter of what the store leaves of .., .. bytes)`. The store
counts with 1.25 times `storage.cache_bytes`, a full page cache, and with 256 MiB held for the database file. A member with
less than 2 GiB [holds less](#how-writes-wait-for-checkpoints), and what that leaves stays free.
There is no setting for it, but a larger page cache makes it less. It is never less than a sixteenth of the memory. What it
comes to with the default page cache, for a document of short fields in one map:

| Container memory | One write | Fields that a document can grow to |
|---|---|---|
| 1 GiB | 117,440,512 | about 46,000 |
| 2 GiB | 385,875,968 | about 150,000 |
| 4 GiB | 838,860,800 | about 330,000 |
| 8 GiB | 1,744,830,464 | about 600,000 (40 MiB) |

Where 40 MiB is given, the limit of [ADR-311](decisions.md#adr-311--a-write-whose-merge-state-could-not-be-sent-is-refused) on
what a member can send is met first. Longer names and deeper paths make a field take more, and arrays make it less.

- **A write that adds no field and no element of an array may take twice as much.** So a document that is over the figure can still be changed. This
  happens when the members of a cluster do not have the same memory, or when a member is given less than before. Fields that
  are removed stay in the state. To let the document grow again, delete it and insert it anew.
- **A delete is never refused.**
- **What a peer sends is never refused**, whatever it takes: a refused entry would be a write lost. So **give the members of a
  cluster the same memory**. The largest member decides how wide a document can become, and a much smaller one can run out of
  memory when it takes the document over. A member of 2 GB took 1.3 GB to join a write into a document of 400,000 fields.
- Writes and joins take this memory one at a time. A `find`, an aggregation, a backup and a start do not decode the state.
- **A collection with the merge policy `document` has no merge state, but an update there has the document in memory twice.**
  It may take twice the figure of one write, half of what the store leaves, and two and a half times if it adds no field and no
  element of an array. That matters for long arrays of small documents: `{"x": 1}` takes 19 bytes stored and about 740 in
  memory. Over it is `413 document_too_large` as well. An insert, a replace, a delete and what a peer sends are not refused.
  To read such a document takes one copy of it.

### Memory of the bodies of requests

A body is limited in its bytes (`server.max_body_bytes`, 2 MiB), but JSON is far smaller than what is made of it. A body of
1.9 MB can take 240 MB as a filter and more as an update, if it is nothing but very small values. So **all requests together may
take a quarter of the memory that the store leaves for their bodies**
([ADR-319](decisions.md#adr-319--the-bodies-of-requests-do-not-end-a-member)). What a body will take is worked out from its bytes
before it is parsed. The request takes that from the account and gives it back when it has been answered. One that finds
too little there waits for its turn, in the order of arrival, and holds no thread.

The startup log says the figure: `request body memory: all requests together may take .. bytes for their bodies`. It is the same
as that of [the merge state of one write](#memory-of-the-merge-state-of-a-wide-document), and an account of its own:
112 MiB with 1 GiB of memory, 368 MiB with 2 GiB, 800 MiB with 4 GiB. There is no setting for it, but a larger page cache makes it less.

- **No request is refused for what is in its body.** One that takes more than the account runs when no other holds anything.
- **An operation on one document or a small batch takes nothing from the account and never waits.** That is any body that takes less than
  256 KiB, such as an insert of 100 documents of 8 short fields.
- **A request that did not get its turn in nine tenths of its time** (27 of the 30 s of `server.request_timeout_secs`) is answered
  `503 timeout` with `retry: wait` and `Retry-After: 1`. Nothing was read or written.
- **What clients send is not read before there is room for it.** The bytes of the bodies that arrive or wait have half as much memory as
  the account, beside it. All that wait may have twice the account, which grows with the memory: 112 bodies of 2 MiB with 1 GiB, 368 with
  2 GiB, 800 with 4 GiB. New documents have a third of that beside it. The next one is answered `503` at once. Over HTTP/2 a body counts
  there for 256 KiB at most, because no more of it is sent before the member reads it.
- **What a client has sent and nobody has read counts to the memory of the member as well**, up to all of a large body for each connection, and
  over HTTP/2 up to 256 KB for each request. No account of the member holds it. One read of a connection brings at most 64 KiB, so the member's own
  buffer for one over HTTP/1.1 stays at 128 KiB. What still comes of a refused body is read and dropped at once. A member of 1 GiB with
  200,000 documents stood, in three runs of three, a thousand connections that had each sent a large body before and then all sent the next in
  the same second, a thousand clients that send bulk inserts of 1.9 MB, and 200 HTTP/2 connections of five such inserts each. It does not stand
  every such moment: one of three runs with a thousand clients that send filters of 1.9 MB ended it
  ([ADR-332](decisions.md#adr-332--one-read-of-a-connection-brings-at-most-64-kib)).
  For that many large bodies at one time give a member more memory, or put a proxy in front of it that limits the connections.
- **An HTTP/2 connection takes 512 requests at one time, and 448 bodies may wait on it.** The next body that would have to wait is answered `503`
  at once, so small requests get through beside those that wait. A client that has more large bodies under way takes a second connection.
- **Give small requests a connection of their own beside a hundred or more large bodies on a slow link.** Some HTTP/2 clients send the heads of
  their requests one after the other, each behind a part of every body that is on its way. With 150 bodies of 1.8 MB over 40 MB/s a small
  `find` on the same connection waited up to 7 s at such a client before it was sent. With 32 it was 0.4 and 0.6 s.
- **A quarter of the account, and of those that wait, is for new documents and vectors only**, so that reads that go on for long do not
  keep them out.
- **The update of a very large document takes from this account too**
  ([ADR-334](decisions.md#adr-334--a-small-member-holds-less-for-its-file-and-very-large-updates-share-the-memory-of-the-bodies)).
  An `update` or a `find_and_modify` that names its document by `_id` takes what the copies of the document take in memory, or three
  quarters of the account where that is more, before it waits for the writer. It does so from an eighth of the account on: with 1 GiB of
  memory 14 MiB of copies, which is some 250 KiB of order lines, with 4 GiB 100 MiB or 1.7 MiB of them. It waits for nine tenths of its
  time at most and is then answered `503 timeout`, with nothing written. It does not wait for reads that have no more than a quarter of the
  account together, and while it waits for those that have more, no insert waits behind it. Otherwise large bodies that come after it may
  wait for it, a `find` with a filter of thousands of ids as long as the update itself. Small requests never do. The update of any smaller document takes nothing. Neither does one whose own body
  has a share already, from 256 KiB on by the count above, which is some 70 fields or 200 values in a list: such an update of a very large
  document meets the bodies of other requests as it did before.
- `kimmy_request_body_memory_held_bytes` is what is held now, and `kimmy_request_body_memory_refusals_total` counts the requests that
  were refused. A rise in it is more large bodies at one time than the member has memory for. Send smaller ones, or fewer at once, or give the
  member more memory.
- **One request alone still takes much, if its body is nothing but very small values.** A body of 1.9 MB of nothing but
  lists of one number takes some 240 MB as a filter and 370 MB as an update. A member of 1 GiB with its page cache full has room for one of them
  at a time, and they wait for each other.
  In proportion to its bytes a body takes less, so `server.max_body_bytes` at 1 MiB halves that.

### Memory of the filters that are kept

A change stream has its `filter` in memory for as long as it is open, and a webhook for as long as it is registered. A
filter is far larger there than in its text: a number in a list takes more than a hundred bytes. So **the filters of all open change
streams together may take half as much memory as the bodies of requests, and those of all webhooks a quarter**
([ADR-330](decisions.md#adr-330--the-filters-that-are-kept-do-not-end-a-member)). With 1 GiB of memory that is 56 and 28 MiB, with 2 GiB 184 and 92 MiB, and with 4 GiB 400
and 200 MiB. The startup log says both: `filter memory: the filters of all open change streams together may take .. bytes`. There is no setting.

- **A filter that takes less than 16 KiB is not counted and never refused for this.** That is a list of some 120 numbers.
- **Count your streams before you upgrade from 0.76.0 or earlier, if there are hundreds with longer filters.** Those releases had no bound, so a member
  may have more of them than fit now. A list takes about 130 bytes for each number in it, and more for a string:

  | Numbers in the list of each filter | Each takes | Streams with 1 GiB | with 2 GiB | with 4 GiB |
  |---:|---:|---:|---:|---:|
  | up to 120 | under 16 KiB | no bound | no bound | no bound |
  | 500 | 64 KiB | 896 | 2,944 | 6,400 |
  | 5,000 | 640 KiB | 89 | 294 | 640 |

  Where yours do not fit, spread them over the members, give the members more memory, or read all events and choose from them in the client.
- **The amount is one for all who use the member.** One client that opens many streams with long filters can take all of it, and then nobody opens
  another stream with a filter of 16 KiB or more there until some of those have closed. Smaller ones always open. To keep one user from it, give the
  right to watch only to those who need it.
- **A stream whose filter finds no room is refused at the handshake** with `503 timeout`, `retry: wait` and `Retry-After`. The
  room comes back when a stream ends, however it ends. Open it on another member, or with a smaller filter: a stream that filters
  by a long list of ids can read all events and choose from them itself.
- **A webhook whose filter finds no room is not registered**, with the same answer. The other filters that count are those of the
  whole cluster, since a registration reaches every member. A filter that is larger than the whole share is always refused with
  `413 payload_too_large`, also when it is the one that the webhook has. One that fits the share and takes no more than the webhook's filter does now
  is never refused for the others. So where an earlier release has left too many webhooks, or too large ones, each can still be changed in any way that
  leaves its filter out, be given a filter that fits the share and is no larger than its own, or be removed.
- **What reads a very large webhook waits its turn on a small member.** A registration of more than 256 KiB takes memory to read,
  so a change to one, a listing of its collection, a registration or change that sends a filter of 16 KiB or more, and the delivery pass wait
  until there is room, and hold no thread meanwhile. A request that waits longer than it may take (`server.request_timeout_secs`) is answered
  `503 timeout` and can be sent again. A larger member runs more of them at once. A removal waits for none of this.
- **A registered webhook is never dropped for this.** A member that has more of them than it has room for keeps the filters that fit, reads
  each of the others from its registration when its events are due, and lets it go again. Those deliveries are slower, and none is skipped.
- A filter that takes more than the whole share is refused with `413 payload_too_large`, because waiting would not help.

### Documents that are made and deleted over and over

A lock or a session that is inserted and deleted under the same `_id` keeps, in a collection with the merge policy `field`
(the default), one delete for each round of the join retention, which is `storage.tombstone_retention_secs` as it was when the
collection was created: a day by default. That is 34 bytes for each round with one writing member and 56 with three
([ADR-321](decisions.md#adr-321--a-document-that-is-made-and-deleted-over-and-over-keeps-its-deletes-and-not-its-dead-lives)),
and every write of the document writes all of it, to the store and to the oplog. One round a minute comes to some 50 KB for a
write and 120 MB of oplog in a day. It goes with the square: one round in ten seconds is 4 GB of oplog, and one a second more than
a store can take. **For a lock that is taken that often, keep the document and update a field of it, or put it in a collection with the merge policy `document`:** neither grows.
A shorter retention for the collection makes it smaller too, but it is also how long a member may be away.

**In a cluster the members do this once all of them can,** and until then the state also keeps the lives that have ended, as
0.75.0 does, and grows with the square of the rounds: 2 MB after 600. The members agree on it by what each says in its contacts
with the others. Each logs a line when its answer changes, and when it starts with the answer that it drops them: `every member can drop the
spent lives of merge states: this one drops them now`, or `a member runs a build before 0.76.0, which cannot drop the spent lives of
merge states: this one keeps them too`. One that has only heard of such a member from another writes `a member says that another one runs a
build before 0.76.0, …`; when the last member has been upgraded, that line can appear for a moment, with the first one right after it. A node with
`cluster.enabled = false` drops them from its start and logs nothing.
Once they drop them, a member that stops, starts, joins, or comes with an empty store or a restored one changes nothing. They keep them

- while a member runs 0.75.0, also one that is down or was taken away for good. **After such a member is removed for good,** take its
  address out of `cluster.seeds` (or lower `cluster.expected_members`) and restart each of the others once. They drop the lives when the
  last write of that member is as old as `storage.tombstone_retention_secs`: until then they cannot tell it from one that is down;
- in a new cluster, and at the end of an upgrade, until one member has met every other one: each node that wrote within
  `storage.tombstone_retention_secs`, and one behind each address in `cluster.seeds`, or in place of that as many as
  `cluster.expected_members`. A node that was replaced, by one with an empty store, counts until its last write is that old, unless
  this member has heard from it on 0.76.0 since its own start. Take seeds that are gone out of `cluster.seeds`, and set
  `cluster.expected_members` where a seed is the address of a service and not of a member;
- on a member that knows no other one, unless `cluster.expected_members` is 1 or `cluster.enabled` is false;
- on a member with `cluster.membership = false`, always, since no member says there what it can.

**For whom a member waits** it says itself: `GET /v1/topology` has `spentLivesWaitFor` on the entry of the node that answers, with the id of
each such node and the reason, and `kimmy_spent_lives_waits_for{reason}` counts them. Each member has its own view, so ask each. The reasons are
`older_build`, `knows_older_build`, `not_heard`, `never_met`, and `unnamed` where there may be one that it cannot name. A node
that is named `never_met` and is gone for good counts until its last write is old. One that this process has known counts until the process
is started again without it, and then as `never_met` until its last write is old, as above.

**Set `cluster.expected_members` before the upgrade.** The members find out for themselves who is missing from the writes they hold. They
cannot know of a member that is down, that no seed names (a DNS name does not list it), and that wrote nothing within the retention, or
never, or whose writes had not reached any other member. If it comes back on 0.75.0 after the others began to drop the lives, they stop when they meet it, with a finding of the digest as
below.

Where two members are both up and can never reach each other, one of them can drop the lives and the other keep them, for as long as only
one of them has heard from a member of 0.75.0, also when that one is down since. The digest finds such documents different until that member is
upgraded, or, while it is down, the one that has heard from it is restarted. No document is lost.

### Memory of pages of documents

A `find` writes each document into its answer when it reads it, so a page takes the bytes of its answer and not a multiple of
them. **All pages together may take three eighths of the memory that the store leaves, and one page all of that**, over which it is
refused ([ADR-322](decisions.md#adr-322--a-page-of-documents-costs-once-what-it-answers)). A page is counted until the answer has been
sent, or the client has left. The startup log says the figure: `page memory: the pages of all finds together may take .. bytes, and one of
them all of it (three eighths of what the store leaves of .., .. bytes)`. There is no setting for it, but a larger page cache makes it less.

| Container memory | Pages | A write beside them, without asking |
|---|---|---|
| 1 GiB | 176,160,768 | 132,120,576 |
| 2 GiB | 578,813,952 | 434,110,464 |
| 4 GiB | 1,258,291,200 | 943,718,400 |

- **An ordinary page is not counted there**: up to 1 MiB, which is the default page of 100 documents of 10 KB.
- **What waits to be sent has its own bound, for each connection and for all**: an eighth of the figure for the pages, and half of it. With
  1 GiB of memory these are 21 and 84 MiB, with 2 GiB 69 and 276. Answers of more than 64 KiB to a `find` or to a read of one document count
  until they have been sent, and those over 1 MiB in the account above instead. **A large read past the bound is not refused. It waits**, for as
  long as a request may take. A small answer does not wait for it: a `find`, also a scan and that of MCP, is begun without room where there is
  none, and only one that comes to more than 64 KiB waits and is then made again. What such a read holds beside its answer, as a sort does,
  is charged to the account above past 1 MiB, and where that has no room the read waits or is refused as a large page is.
  Answers from 12 to 64 KiB have a bound of their own, 42 MiB with 1 GiB of memory, where a connection waits only for what it has not read
  itself. A client that has many large answers
  under way on one HTTP/2 connection and does not read them holds up its own large reads, so read them as they come, or take fewer at one time
  ([ADR-326](decisions.md#adr-326--what-waits-to-be-sent-has-a-bound-for-each-connection)).
- **`413 answer_too_large`** that names `the page of documents` is for one page over the limit. A smaller `limit` with `nextCursor`
  reads the same documents, and a `projection` leaves out what is not needed. A sort that no index serves holds the documents that `skip`
  passes over as well. The `find` tool of MCP writes each page more than once, and what it makes of a page is counted.
- **`503 timeout`** that names `memory for pages of documents and large writes` is for a page while others have the memory, or for a
  write. Large pages that clients read slowly are the usual cause.
- **A page that its client has not read for 30 s gives its room to who needs it.** The log has a line at `WARN` for each, `a page of documents
  that its client did not read any more was ended`, with `client`, `bytes` and `unread_secs`. The client sees a connection that ends in the
  middle of the answer. If nobody needs the room, no page is ended. Answers of more than 64 KiB are ended in the same way when others
  wait because all connections together have no room to send.
- **The 30 s are fixed, and are not `server.request_timeout_secs`**: with a shorter time, clients that do read would lose their pages. The
  member sees only when the connection takes more, and up to 2 MB go by between. For a client that slows down after a fast beginning the 30 s
  come to some 70 KB in a second. One that reads 100 KB in a second does not lose its page.
- **Metrics**: `kimmy_page_memory_held_bytes` is what is held now, `kimmy_page_memory_refusals_total` counts the requests answered `503`, and
  `kimmy_page_memory_taken_back_total` the pages that were ended.
- **An update or a replace of a very large document takes room there too**, for what it takes more than the figure on the right, and is
  answered `503` at once where there is none. That is an update of a list of some 13,000 order lines or more with 1 GiB of memory, and a
  change of a document that is over [what one write may take](#memory-of-the-merge-state-of-a-wide-document). Nothing was written, and it can
  be sent again. (A `multi` update that has committed a part before is `500 partially_applied`, as with any failure there.) Other writes never
  ask.
- **A member with 1 GiB of memory can still be ended by updates of very large documents** (lists of some 30,000 order lines) that run
  together with bulk requests of several megabytes, if its disk is so busy that one append to the commit log takes seconds. 0.75.0 has the
  same limit. Give such a member 2 GiB of memory or a disk that syncs quickly, and do not send many of these updates beside large bulk
  requests.

### Refused at startup

These are configuration errors, caught before serving rather than surfacing as
runtime confusion:

| Combination | Why |
|---|---|
| `insecure_no_auth` + non-loopback bind | Would expose an unauthenticated database to the network |
| No root password, no `insecure_no_auth` | Nothing could authenticate |
| `auth.local.login = "disabled"` with no `auth.oidc` | The same: no password door and no identity provider leaves nobody who can log in |
| An unknown `auth.local.login`, or an empty `auth.oidc.subject_claim` | A typo in either would silently mean "the default", which for the first is the most permissive mode |
| Auth on with no `jwt_secret` | The node would sign tokens with a constant compiled into the binary, so anyone could forge one. Required for a single node, not just a cluster — and in a cluster the *same* value everywhere, or a token issued by one node is rejected by the next |
| A `jwt_secret` shorter than 32 bytes | The HS256 key floor RFC 7518 §3.2 sets, and the whole cluster shares this one value, so a short one makes offline brute force cheap. Checked here as well as at startup, so `check-config` gives the answer the server would. Was 16 up to 0.16.x (ADR-093) |
| A `jwt_previous_secret` shorter than 32 bytes, or equal to `jwt_secret` | It still verifies tokens while it is set, so it is held to the same floor; and the same value twice is not a rotation, it is a configuration edited halfway |
| A placeholder secret on a non-loopback bind | `root_password`, `jwt_secret`, `jwt_previous_secret` or `cluster_secret` equal to a value this repository's own examples use — `changeme`, `change-me`, `hunter2`, the compose file's former defaults, `password`, `secret`, and the rest of `PLACEHOLDER_SECRETS` in `kimmyd`'s `config.rs`. A value every reader of the repository holds is not a secret. Loopback binds accept them, so the examples stay runnable; the error names the setting, not the value (ADR-093) |
| `cluster.enabled` with no seeds | A node with no discovery source can never find peers |
| `cluster.enabled` with no `cluster_secret` | Peers would accept replication from anyone |
| `vector.provider.allowed_key_env` naming a `KIMMY_*` variable other than `KIMMY_PROVIDER_*`, or a malformed pattern | The node's own secrets are never handed to an embedding provider, and an entry that would reach one is refused rather than silently ignored; a `*` anywhere but trailing is a typo, not a wildcard ([ADR-115](decisions.md)) |
| A `[vector.providers.<name>]` the provider policy refuses | A profile naming a denied or unlisted variable, or a host that is private and not in `vector.provider.allowed_hosts`, is held to the same rule a collection's own provider is, where the operator can see it |
| `oplog_retention_secs = 0` | Change streams could never resume |
| `tombstone_retention_secs = 0` | A peer that never saw a delete could resurrect the document immediately |
| `tombstone_retention_secs` < `oplog_retention_secs` + `max_clock_skew_secs` | The oplog would still offer a delete to peers after its tombstone was collected, or the tombstone goes inside the margin a clock can be wrong by; a peer replaying the entry has nothing to lose against and its older image wins. Tombstones must outlive the oplog window by the clock bound (ADR-085) |
| `durability` not `durable` or `coalesced`; `commit_coalesce_ms` outside 1–1000 | There is deliberately no class under which an acknowledged write can be lost, and a window of zero would never coalesce |
| `gc_interval_secs` > `oplog_retention_secs` | Records would outlive their window by up to a whole interval, so the retention setting would not mean what it says |
| An unknown `audit.mode` | A typo would produce a server recording nothing, which looks exactly like a server nobody has attacked |
| A rate-limit window of `0` with a non-zero burst | The burst would divide by a clamped one-millisecond window, making the limit decorative. Disable a limiter by setting its burst to `0` |
| `max_tracked_keys = 0` | A limiter that can remember nothing cannot limit anything |
| `request_timeout_secs = 0` | A deadline of zero would abandon every request that has to wait for its own body |
| `max_body_bytes = 0` | A ceiling of zero refuses every request that carries a body, login included |
| `aggregate.memory_limit_bytes` or `aggregate.memory_pool_bytes` under 1 MiB | A request that may hold less than a megabyte, or a pool that cannot hold one, refuses every aggregation that reads a document |
| `aggregate.expression_memory_bytes` under 1 MiB | Expressions over ordinary documents would be refused |
| `aggregate.memory_pool_bytes` under an explicitly set `aggregate.memory_limit_bytes` | A request could be within its limit and never fit the pool |
| Exactly one of `server.tls.cert_file` / `key_file` | The node would start and serve plaintext on a port an operator believes is encrypted |
| A TLS certificate or key that is missing or unreadable | The failure would otherwise land on the first client to connect, not on the operator watching the boot |
| An empty `trusted_proxy_header` | Reads as a header whose name is empty, so it never matches — an operator would believe forwarding was configured when it was not |

Boolean flags are one-way: passing `--insecure-no-auth` turns it on, but
omitting it does **not** turn off what the config file asked for.

---

## Running

```bash
# From source. The signing key is 32 bytes minimum; an example's value for
# either secret is refused off loopback, so pick your own.
export KIMMY_ROOT_PASSWORD=$(openssl rand -base64 18)
KIMMY_JWT_SECRET=$(openssl rand -base64 32) \
  cargo run --bin kimmyd -- --bind 127.0.0.1:7878 --data-dir ./data

# Local development, no auth (loopback only)
cargo run --bin kimmyd -- --insecure-no-auth --bind 127.0.0.1:7878 --data-dir ./data
```

### Docker

```bash
docker build -t kimmydb .
docker run -d --name kimmy -p 7878:7878 \
  -e KIMMY_ROOT_PASSWORD \
  -e KIMMY_JWT_SECRET="$(openssl rand -base64 32)" \
  -v kimmy-data:/var/lib/kimmy \
  kimmydb
```

Image is ~106 MB (Debian slim runtime). Notes:

- Runs as **uid 10001**, not root. **Anything you mount must be readable by that
  uid** — a TLS key at mode `0600` owned by you makes the node refuse to start
  with `Permission denied`, naming the file. Either `chown 10001` the key or
  give it a group the container can read.
- `kimmyd` is PID 1 with **no shell wrapper**, so it receives `SIGTERM` directly
  from `docker stop` and Kubernetes. Measured: `docker stop` returns in ~290 ms
  with exit code 0. It also takes **`SIGHUP` to reload the TLS certificate**
  (`docker kill -s HUP`) — though under an orchestrator you rarely need to,
  since a changed file is picked up within 60 seconds either way
  ([Security](security.md)).
- `/var/lib/kimmy` is a volume. **Losing it loses node identity**, not just data. It also holds the member's SWIM incarnation (`kimmy.swim-incarnation`), whose loss costs the next start one walk ([ADR-242](decisions.md)).
- Ports: `7878/tcp` (HTTP), `7900/tcp` (replication) **and** `7900/udp` (SWIM membership). Both are needed when clustering.

> **Rotating `cluster_secret`.** A node holding a different secret is refused by
> membership as well as by replication, so it cannot join the member set and take
> a share of the webhook subscriptions it cannot deliver. Roll the secret with the
> cluster stopped, not one node at a time.

**Clustering in containers needs an explicit `KIMMY_CLUSTER_BIND`.** It defaults
to the wildcard `0.0.0.0:7900`, and a wildcard is a listening instruction rather
than an identity, so the node refuses to announce it and advertises loopback
with a warning ([ADR-037](decisions.md)). Inside a container that tells every
peer to reach this node at `127.0.0.1`, which is their own container.

The symptom is specific and easy to misread as working: **replication still
converges**, because anti-entropy dials the addresses discovery resolved. What
is lost is SWIM — learning peers nobody configured, and a shared opinion about
which nodes are alive. Nothing is ever declared down; only each node's private
backoff notices. Set it to the container's routable address:

```bash
docker run ... -e KIMMY_CLUSTER_BIND=172.28.0.11:7900 ...
```

`cluster.bind` is a socket address and takes an IP literal, not a hostname,
which is why [`docker-compose.yml`](../docker-compose.yml) pins a subnet and
gives each node a fixed address. On Kubernetes use the downward API — see below.

### Kubernetes

Use a **StatefulSet** with a headless Service — stable identity and per-pod
storage both matter here.

```yaml
apiVersion: v1
kind: Service
metadata:
  name: kimmy-headless
spec:
  clusterIP: None          # headless: one A record per pod
  # Ready or not. Peers find each other through this Service, so if it
  # published only ready pods, readiness could never wait on anything a peer
  # provides without deadlocking a whole-cluster cold start: no pod ready, so
  # none discoverable, so none ever ready.
  publishNotReadyAddresses: true
  selector: { app: kimmy }
  ports:
    - { name: http,   port: 7878 }
    - { name: cluster,    port: 7900, protocol: TCP }
    - { name: membership, port: 7900, protocol: UDP }
---
apiVersion: apps/v1
kind: StatefulSet
metadata:
  name: kimmy
spec:
  serviceName: kimmy-headless
  # Not the default `OrderedReady`, which would not create pod N+1 until pod N
  # is Ready: a pod that is catching up is not ready by design (`/readyz` says
  # so), so a wiped pod-0 would hold every other pod down, with nobody to catch
  # up from. `Parallel` starts them together. It is immutable on an existing
  # StatefulSet: move a deployment to it with
  #   kubectl delete statefulset kimmy --cascade=orphan
  # (the pods keep running) and then apply this manifest again. It changes only
  # how pods are created and deleted at scale-up and scale-down; a rolling
  # update still replaces them one at a time, which is `updateStrategy`.
  podManagementPolicy: Parallel
  replicas: 3
  selector: { matchLabels: { app: kimmy } }
  template:
    metadata: { labels: { app: kimmy } }
    spec:
      terminationGracePeriodSeconds: 30
      containers:
        - name: kimmy
          image: kimmydb:latest
          ports:
            - { containerPort: 7878 }
            - { containerPort: 7900 }
          env:
            # Required for gossip. `cluster.bind` defaults to the wildcard
            # 0.0.0.0:7900, and a wildcard is a listening instruction rather
            # than an identity, so the node refuses to announce it and falls
            # back to advertising loopback with a warning (ADR-037). In a pod
            # that means every peer is told to reach this node at 127.0.0.1 —
            # which is their own container. Replication still converges via
            # discovery; SWIM does not.
            - name: POD_IP
              valueFrom: { fieldRef: { fieldPath: status.podIP } }
            - name: KIMMY_CLUSTER_BIND
              value: "$(POD_IP):7900"
            - name: KIMMY_SEEDS
              value: "k8s:kimmy-headless.default.svc.cluster.local"
            # The StatefulSet's `replicas`. Members that start from nothing together
            # clear their catching-up markers against each other only once this many
            # have been reached; without it they trust discovery to be complete
            # (see "A member that is catching up"). Keep it equal to `replicas`.
            - name: KIMMY_CLUSTER_EXPECTED_MEMBERS
              value: "3"
            - name: KIMMY_JWT_SECRET
              valueFrom: { secretKeyRef: { name: kimmy, key: jwt-secret } }
            - name: KIMMY_ROOT_PASSWORD
              valueFrom: { secretKeyRef: { name: kimmy, key: root-password } }
            - name: KIMMY_CLUSTER_SECRET
              valueFrom: { secretKeyRef: { name: kimmy, key: cluster-secret } }
          # The node binds its port before it opens the database (ADR-198), so
          # `/healthz` answers from the first moment and stays green through an
          # open of any length, and `/readyz` answers 503 with what the node is
          # doing (`phase`, how long it has lasted, how far through it is) until
          # the store is open and the node is serving. Every other route answers
          # 503 `starting` until then, so a load balancer and `/v1/version` see
          # a node that is not up.
          #
          # The startupProbe is on `/healthz`, not `/readyz`, on purpose: while
          # a startupProbe is configured Kubernetes runs neither the liveness
          # nor the readiness probe until it has succeeded, and one on `/readyz`
          # would hold both off for the whole of a long open or a long catch-up
          # and kill a node that is doing exactly what it should, over and over.
          # `/healthz` passes within seconds of the bind. Nothing in the product
          # ends an open that is slow, however long it takes: a node whose open
          # never finishes is visible on `/readyz` (`phase_age_seconds`) and in
          # its log, which writes a progress line for each phase, and an
          # operator who wants a ceiling watches for it.
          startupProbe:
            httpGet: { path: /healthz, port: 7878 }
            periodSeconds: 2
            failureThreshold: 30
          livenessProbe:
            httpGet: { path: /healthz, port: 7878 }
          readinessProbe:
            httpGet: { path: /readyz, port: 7878 }
          volumeMounts:
            - { name: data, mountPath: /var/lib/kimmy }
  volumeClaimTemplates:
    - metadata: { name: data }
      spec:
        accessModes: [ReadWriteOnce]
        resources: { requests: { storage: 10Gi } }
```

> **`KIMMY_CLUSTER_BIND` is not optional here.** Without it the node advertises
> loopback and SWIM never forms — replication still converges through discovery,
> which is what makes the misconfiguration look healthy. The downward-API
> snippet above is the fix.

A headless Service resolving to every pod IP is exactly the seed set a SWIM
member needs, which is why `k8s:` discovery is a one-liner. It resolves every
pod, not only the ready ones, because of `publishNotReadyAddresses: true`: a
Service that published only ready pods would make readiness a precondition of
being found, and a cluster starting from cold would have no pod ready to find.

**A node that is opening is not a node that is down.** It binds its port first
(ADR-198), so a liveness probe on `/healthz` passes through an open of any
length, and a start that used to be killed and begun again for ever, because
nothing listened until the open finished and Kubernetes' defaults restart a
container after about 30 seconds of failed liveness checks, now finishes. What
the open is doing is on `/readyz`: `phase` is one of `repairing`, `opening`,
`upgrading` (the first start of a release on a store the previous release wrote, one
transaction with no count, see [Upgrades](#upgrades)),
`verifying` (`done` of `total` oplog rows, which may stand still for a minute or more on a slow disk and then goes up by some 250,000 at once), `counting`, `starting` and `reconciling` (`done` of `total` databases whose
drop the node is burying before it serves, [ADR-229](decisions.md), or collections it is sweeping of what a
drop that reached them late left behind, [ADR-231](decisions.md); absent when
there is none), with `phase_age_seconds`. **That sweep finds its work through the drop tombstones the
member holds, so it heals what is within `storage.tombstone_retention_secs` of a drop and not a store that
stayed divergent for longer.** **A start that cannot bury what a
database's drop covers for any reason but a stop (a damaged collection row, say) fails**, logging
`burying what a database's drop covers` with the cause, and the next start fails the same way: run
[`kimmyd check-store`](#checking-a-store) on the stopped member, and if the store is damaged, wipe its data
directory and let it catch up from its peers ([A member that is catching up](#a-member-that-is-catching-up)). The open's cost is
the walk of the retained oplog: about 46 s per 10 million entries
with the store in the page cache and far more cold; a node logs a line for each phase as it goes.
**A start after an unclean stop repairs the database file first**, before the
open's own work: about 0.4 s per GiB of `kimmy.redb`, measured at 1.3 s for a
4 GiB file and 5.2 s for 12 GiB on an NVMe disk ([ADR-188](decisions.md)). It
logs `repairing the database after an unclean stop` at `WARN`, then `database
repaired after an unclean stop` with how long it took and `rolled_back`: `true`
when the database file's latest commit failed verification and was discarded, which is the
commit the stop interrupted or damage to it, and which after a clean shutdown
means the store is damaged ([Checking a store](#checking-a-store)). **Then it
applies from the [commit log](storage.md#the-commit-log) the commits that the
database file does not have**, whatever the repair rolled back included, and logs
`applied the commit log` with `commits`, `bytes` and `elapsed_ms`. That is
usually a few MiB, because a checkpoint is made about every 4 MiB, and never more
than the log's 256 MiB. A start also makes the log ready for its own run, which
at the very first start of a data directory means writing 256 MiB of zeros:
on a slow disk that can take half a minute or more, in which `/healthz` answers
and `/readyz` says `503`, so allow for it where a probe is on `/readyz`. It logs `writing the
commit log's files in full` before that, and once the log can be used `the commit log is
ready` with `appends`, how a commit reaches the disk: `direct synchronous writes`,
or `a write and a data sync` where the filesystem takes no direct ones.
`kimmy_commit_log_applied_at_start` is the same count of commits.
`kimmy_store_repairs_total{rolled_back}` is the outcome of both steps together, and
so can differ from the `rolled_back` of the log line, which is the database file's
repair alone: where that rolled a checkpoint back and the log had its commits, the
line says `true` and the metric `false`, because nothing is gone.

### Discovery formats

| Form | Meaning |
|---|---|
| `k8s:kimmy-headless.default.svc.cluster.local` | Headless Service, one A record per pod |
| `dns:seeds.example.com` | A/AAAA records, port defaults to 7900 |
| `dns-srv:_kimmy._tcp.example.com` | SRV records carry their own ports |
| `static:10.0.0.1:7900,10.0.0.2:7900` | Explicit list |
| `10.0.0.1:7900` | Shorthand for one static peer |

All four resolve. Every form is re-resolved each `discovery_interval_secs`, so
a peer that appears later is found without a restart.

**A `dns:` or `k8s:` lookup does not hold a stop.** These resolve with the same
DNS library as `dns-srv:` ([ADR-223](decisions.md)), and a lookup in flight when a
`kimmyd` is stopped is dropped with its task. It used to be `getaddrinfo` on the
blocking pool, which cannot be cancelled, and a stop waited for it, up to the 22 s
stop budget. What differs from the system resolver, so that a seed that resolved
before still does:

- **Each lookup builds its own resolver and keeps nothing.** `/etc/hosts` and
  `/etc/resolv.conf` are read on every lookup, as `getaddrinfo` reads them, and
  no answer is cached between discovery ticks, a "no such name" included. (A
  cache would have answered the early retries at 250 ms, 500 ms … from the first
  "no", for as long as the Service's negative TTL, 30 s on CoreDNS, which is when
  a cluster starting from cold is looking for its first peer.) `dns-srv:` keeps
  one resolver for the process and is not changed by this.
- **From `resolv.conf` it honours the nameservers, `search`/`domain`, and
  `options ndots`, `timeout`, `attempts` and `edns0`**; other options are ignored.
  A name with fewer dots than `ndots` is tried under the search list first and
  then as given, one name after another; a name ending in a dot is tried alone,
  which saves the queries in Kubernetes (`ndots:5`). Both A and AAAA are asked.
- **A missing `resolv.conf`, or one with no nameserver, is an error** on the
  `could not resolve seed` line each tick. `getaddrinfo` falls back to a
  resolver on `127.0.0.1`; this does not.
- **`nsswitch.conf` is not read.** The static musl release build and so the
  container never read it either; a glibc build loses `mdns`, `sssd` and the
  rest, and a macOS build loses the system's scoped resolvers (VPN, `/etc/resolver`),
  because the library reads `/etc/resolv.conf` alone.
- **A seed gets the time its configuration allows, and at least 15 s.** The
  library spends `timeout` × `attempts` on each name, one name after another, so
  a resolver that drops queries could keep one lookup for minutes. The bound is
  that product for each name tried (the name and each search domain, or the name
  alone if it ends in a dot), plus a second, and never less than 15 s: so a
  Kubernetes short name under `ndots:5` and four search domains on a slow name
  server can still be answered, as `getaddrinfo` eventually would, and it is
  still bounded by `resolv.conf`. A seed not answered within it is reported
  (`could not resolve … no answer in …`) and tried again at the next tick or
  early retry. Seeds are resolved together, so several that do not answer cost
  one bound in all, not one each. A stop does not wait for any of it.

A stop between lookups never waited. `dns-srv:` seeds never held a stop.

**Webhook and embedding provider hosts are looked up the same way.** The egress
check before each webhook delivery and each embedding provider call resolves the
host with `getaddrinfo` on the blocking pool, never on a runtime worker. A lookup
that has not answered fails the delivery at its 10 s timeout, or the provider
call at its 10 s connect timeout, and is retried as an endpoint that does not
answer is. The lookups are bounded for a resolver that has stopped answering:
checks of one host share one lookup, a failed lookup is not repeated for that
host for 5 s, and at most 16 run at once, process-wide, for deliveries and
provider calls, past which a check fails at once with `cannot resolve "…" now:
16 lookups are already waiting on the resolver`. A delivery refused that way is
tried again at the next pass and does not count against its subscription's
backoff. Checks made on a client's request (registering a webhook, configuring
a provider) have **4 slots of their own**, so a client registering names that
never answer cannot take the node's; past them the request is answered `503
resolver_busy` with `Retry-After: 5`, as is a search whose query's provider
lookup is refused for busy lookups. A stop waits for a lookup in flight, up to the
22 s stop budget, which `resolv.conf`'s `timeout` and `attempts` bound as they do the
lookup. (Unlike a `dns:` seed, which a stop does not wait for.)

**`dns-srv:` is the one form where peers need not agree on a port**, because
each record carries its own:

```
_kimmy._tcp.example.com. 60 IN SRV 0 10 7911 node-a.example.com.
_kimmy._tcp.example.com. 60 IN SRV 0 10 7922 node-b.example.com.
```

Each target is then resolved to addresses, and every address is paired with the
port from the record that named it. Priority and weight are read but not acted
on — every peer is contacted, because this is a peer set rather than a
failover list.

Resolution uses `/etc/resolv.conf`, so a container inherits its cluster's
resolver with nothing configured. A target that will not resolve is skipped and
the rest are kept: one pod mid-restart should not cost a node every other peer.
A name that exists with no SRV records is an empty set rather than an error —
the normal state of a cluster before its first node registers
([ADR-050](decisions.md)).

---

## Observability

### Logs

`tracing`, with `RUST_LOG` taking precedence over `log.level` — that is what an
operator reaches for when debugging a running container.

```bash
RUST_LOG=info,kimmy_storage=debug kimmyd …
KIMMY_LOG_FORMAT=json kimmyd …          # one JSON object per line
```

#### What a failed request logs, and what to alert on

**Alert on `ERROR`.** That rule is meant to be correct as written, on a node
nobody has tuned, and the levels below are chosen so that it is: an `ERROR` line
is something *you* have to fix, and a client cannot produce one by sending a
request this API documents as a refusal.

The level is a property of the **error code**, decided by one question — is the
fix in the operator's hands or the caller's? — and not by the HTTP status
([ADR-136](decisions.md)). Those are different cuts: a `501` for a capability
that is reserved and unbuilt is a `5xx` no operator can act on, and a `500` for
a provider this member cannot build is one only an operator can.

| `error` | Level | What it means for an alert |
|---|---|---|
| `internal` | `ERROR` | A fault on this node — storage failed, or something that cannot happen did. Nothing a caller sends causes it. **Page** |
| `outcome_unknown` | `ERROR` | A write reached the storage engine's durability step and then failed, so it may or may not have been applied. The same storage fault as `internal`, answered honestly: its client is told to read back before resending. Usually followed at once by the storage-failure stop (ADR-188). **Page** |
| `partially_applied` | `ERROR` | A request that commits in more than one transaction — a `multi` update or delete, a database drop — failed after its first commit, and part of it landed ([ADR-192](decisions.md)). The cause is on the line: a storage failure (`internal`, `outcome_unknown`, or `storage_failed`, the storage failure that stops the node). **Page**. **One exception, which logs `WARN`**: a cause that is not this node's fault — the shutdown deadline (`stopping`), or the caller's, such as an operator a later document cannot take |
| `starting` | `WARN` | This node has bound its port and is still starting: its store is opening, or its tasks are, and it answers only the two probes until then ([ADR-198](decisions.md)). Nothing was read or written, and the client is told to go to another member. The node's own answer while it opens is not logged (a probe every few seconds would be a line each); `/readyz` says what it is doing and for how long |
| `halted` | `WARN` | This host was told that a newer epoch of its node exists, and halted ([ADR-274](decisions.md#adr-274--a-host-that-is-told-a-newer-epoch-of-its-node-exists-halts-and-the-newest-epoch-of-a-node-wins)): a host of that node now runs elsewhere, and this one serves nothing but its probes and its scrape. It stays up and answers `/healthz` so that an orchestrator does not restart it into a loop; `/readyz` is `503 halted` with the reason. Expected once, on the superseded host; the recovery is in [the runbook](#two-hosts-of-one-node-and-the-host-that-halts) |
| `catching_up` | `WARN` | This member knows it is behind (its catching-up marker is set: it created its store in a cluster it has seeds for, was restored, or fell behind its peers' retention horizon), or it is a restore its mistaken-restore guard holds (state `restore_guard`, [Two hosts of one node](#two-hosts-of-one-node-and-the-host-that-halts)), and refuses every route but `/healthz`, `/readyz`, `/metrics` and `/v1/topology` until it has caught up (a held restore: until its guard lets it in, after which it is refused as any marked member is, or, if it is alone, serves) ([ADR-202](decisions.md)). Nothing was read or written, and the client is told to go to another member. Expected for as long as a wiped member catches up; **alert on `kimmy_catching_up{reason="unknown"}`, on a `restore_guard` that outlasts a restore, or on a `catching_up` that lasts longer than the catch-up should**, not on the line. See [A member that is catching up](#a-member-that-is-catching-up) |
| `node_stopping` | `WARN` | This node was shutting down and refused a write it had not begun; nothing was written, and the client is told to go to another member ([ADR-192](decisions.md)). Expected during every shutdown that meets a write after its drain. **Do not page**; a count that rises outside shutdowns is worth a look |
| `misconfigured` | `ERROR` | This member cannot build the embedding provider a stored vector configuration names, while some other member could: an unset environment variable, an egress policy that refuses it, a profile it does not define. It is silent until somebody searches that collection *on this member*, so the first line is the whole warning you get. **Page** |
| `snapshot` | `ERROR` | A vector index snapshot on this node's disk could not be written or read back. The cache is supposed to absorb this by discarding and rebuilding, so one reaching a response means that did not happen — a fault on top of whatever the disk did. **Page** |
| `timeout` | `WARN` | The request was abandoned at `server.request_timeout_secs` while waiting for the rest of its body or for an embedding provider, or stopped itself there while running (an aggregation or a read scan, ADR-266). One is usually a slow client; a *rise* is worth looking at, and the level does not distinguish the two causes because the deadline is enforced above the code that knows which one it was |
| `resolver_busy` | `WARN` | A host the request had to resolve (a webhook's on registration, an embedding provider's on configuration or on a search's query) was not looked up, because the lookups this node allows at once were all waiting on the resolver ([Discovery formats](#discovery-formats)). Nothing was done; the client is told to wait, with `Retry-After`. One is a resolver slow for a moment or a client registering names that never answer; **a rise is a resolver that has stopped answering**, and that is yours |
| `clock_ahead` | `WARN` | A schema change was refused before anything was written because this member's own changes would be held back by the rest of the cluster until they are due: its logical clock leads its own physical clock by more than `storage.max_clock_skew_secs`, or a live peer is refusing its entries for their clock. The message names which and for how long; the client retries on another member. **A rise is a member with a bad clock**: read it with `kimmy_clock_hlc_lead_seconds` and `kimmy_clock_own_stamps_refused_seconds`, and fix the clock (wipe and rejoin the member if the lead is long). Ordinary writes are not refused. |
| `provider_error` | `WARN` | An upstream embedding provider failed. Nobody needs to act on one; a rise is a quota, a revoked key, or a provider that is down, and those are yours. Pair it with `kimmy_embed_provider_errors_total{kind}`, which says at which layer |
| `not_implemented` | `INFO` | A caller asked for a capability that is reserved and does not exist yet. There is no operator action — no configuration turns it on — so it is recorded and nothing more. **One exception, which logs `ERROR`**: a node that cannot build *local embeddings* returns this same code, and that is a member provisioned unlike its cluster; every search of that collection landing here fails, and behind a load balancer the other members hide it |

**Every other code writes no line at all**, at any level, however `log.level` or
`RUST_LOG` is set. These are the refusals the caller caused and the caller can
already read in full in the response body, so logging them would be an access
log of nothing but the failures — half a record, and one this server has never
kept. They are `bad_request`, `payload_too_large`, `document_too_large`,
`answer_too_large`, `id_too_large`, `validation_failed`, `unsupported_media_type`,
`unauthorized`, `forbidden`, `not_found`, `conflict`, `duplicate_key`,
`unique_violation`, `stage_collection`, `append_only_collection`, `no_vectors`, `resume_token_expired`, `resume_not_yet`, `rate_limited`,
`stale`, `out_target_changed`, `collection_purging`, `swap_in_progress`, `vectors_settling` and `document_not_here`. Count them with `kimmy_responses_total{class="4xx"}`,
except five that are `503`s: `collection_purging`, which the drop purger's own log lines already
account for; `vectors_settling`, which a member answers for a vector collection that cannot yet be read
by its name; `document_not_here`, which a member answers to a client's put or delete of a document's vectors while it does not yet hold the version of the document those vectors were made from; `resume_not_yet`, which a member answers to a change stream resumed from another member's token while it
lacks writes that client was shown (the body's `behind` names whom it waits for); and `swap_in_progress`, which a member answers while it holds a swap's
binding it cannot yet make visible, to a write to the name or to a page of a read whose cursor another member issued on it (`kimmy_register_waiting_for_stage` and its
sync logs say why). `swap_in_progress` is also counted by code, in
`kimmy_api_refused_total{code}`, which counts one refusal that is logged beside them; read the authorization decisions among them in
[the audit log](#the-audit-log), and see [HTTP API](http-api.md#errors) for what
each one means to the client.

**Every line here carries `event: request failed`, at all three levels**, with
the code in a `code` field and the client-facing text — the same text the
response body carries — in a `message` field. Three fields, each written once:
in the JSON format they sit under `fields` beside the `timestamp`, `level` and
`target` the subscriber adds, and in the pretty format they render as
`event="request failed" code=… message=…` ([ADR-144](decisions.md)). The event
name does not soften at `INFO`: one that varied by level would be a second
thing to filter on beside the level itself, and a query written for one
wording would miss the lines written under the other. Filter on the level,
match on `event`, and read `code` for which failure it was.

That list and the levels above are not maintained by hand beside the server: the
levels live on the error-code enum, and
`crates/kimmy-api/tests/docs.rs` fails the build if this section and that enum
disagree — a code given a level and left out here, or listed here as silent
after it started logging, is a test failure rather than an operator finding out
from a page.

#### A snapshot page cannot be served

**`WARN` `a snapshot page cannot be served`**, with `error`: a row of a
snapshot, repair or converge page, a document or the tombstone of one, is larger than a page holds
(63 MiB, what a frame holds less 1 MiB), with the cursor that names it: a
document whose `_id` is over about 3 MiB of binary or 5 MiB of string does not
fit with that cursor, whose key crosses as an array of integers. The sender
answers the request with a fault naming the row (the document's collection and
`_id`) and its size, and the requester's round fails with it
(`kimmy_sync_failures_total`); the pull asks again on its next round, and moves
on once the document is smaller. A document larger than a frame cannot cross in
a window either ([An oplog entry is too large to be sent](#an-oplog-entry-is-too-large-to-be-sent)). The `_id` is named by its kind, its length and its first 24
bytes (binary as hex), never whole, so the line and the fault stay a few
hundred bytes; the `WARN` is said once per row per five minutes (a `DEBUG` line
on the rounds between), though the connection's own `peer connection failed`
follows each round. A page is otherwise bounded by bytes as well as by count,
so a collection of large documents crosses in smaller pages instead of failing
([ADR-249](decisions.md#adr-249--idempotency-keys-are-removed)).

#### An oplog entry is too large to be sent

**`ERROR` `the oplog entry of the document with … of … is too large to be sent to another member`**,
with `collection`, `id`, `stamp`, `bytes` (the document with its merge state) and `peer`: the member
`peer` asked for the entry, and it is larger than a frame between members holds (64 MiB). **Nothing
that this member wrote after it reaches a member that lacks it**, although the writes are answered
with `200`, and `/readyz` too. What the others write still reaches this one. The line is said once
per entry in five minutes, and `kimmy_sync_unsendable_total` counts every ask. An `_id` is named by its
kind and its first bytes. The member that asked logs a failed round, with `exceeds the … byte frame limit
and cannot replicate`; that is also what releases before 0.76.0 log. **In that line `peer` is the member that
holds the entry**, and only that one needs the steps below. The member that holds it can also log `a member did not
confirm a schema change` with `cannot replicate` as the reason, and there `peer` is a healthy member. Neither line
names the document. The `ERROR` above does, and only the member that holds the entry logs it, once it runs 0.76.0.

Since 0.76.0 a write that would leave such an entry is refused with `413 document_too_large`
([ADR-311](decisions.md#adr-311--a-write-whose-merge-state-could-not-be-sent-is-refused)), so one that is
there is from an earlier release, in a collection with the merge policy `field`. An upgrade does not
remove it. There are two ways out:

| | Delete the document | Restore the member |
|---|---|---|
| What is lost | That document, or its collection if you drop that | What only this member has: all that it wrote after the document, until you write it again |
| Who does not answer meanwhile | **The other members**, all at about the same time, each until it has taken a snapshot of the whole database. This one answers | This member. The others answer |

In both, a member has caught up when `/readyz` is `200` **without `catching_up`**. One whose snapshot has not moved
for a while answers `200` as well, with `"catching_up": "unknown"`, and lacks a part. **A member that has not begun
yet answers a plain `200` too.** It asks again only after a wait of up to five minutes. So first see each of them begin,
by its log or by `503 catching_up`, and only then wait for the end.

If several members hold such an entry, do one after the other, and go on when every member has caught up.
Members that all catch up at the same moment clear by themselves once level when every member can read versioned
expiries ([ADR-335](decisions.md#adr-335--an-expiry-ends-only-the-version-it-saw)); otherwise they have nobody to clear
them, and then you have to ([The operator's clear](#a-member-that-is-catching-up)).

**Delete the document.** The entry goes when retention removes it, and the others then take a snapshot, as
after any absence that was longer than retention.

1. Copy what you need out of the document. Only this member has it as it is now. It can be inserted again in a
   shape that [the limit](http-api.md) admits, or into a collection with the merge policy `document`.
2. Delete it on this member, or drop its collection. Removing its fields does not help. If `bytes` is above
   190,000,000, drop the collection: what a delete leaves is up to a third of it, and has to be sent as well.
3. Wait until the entry is older than `storage.oplog_retention_secs`, 24 hours by default, and one
   `storage.gc_interval_secs`. **Or bring it forward:** start this member again with

   ```toml
   [storage]
   oplog_retention_secs = 600
   gc_interval_secs = 60
   ```

   and leave `storage.tombstone_retention_secs` as it is. The entry is then gone about a minute after the
   start, or as soon as it is ten minutes old. While it runs so, a change stream or a webhook that is more
   than ten minutes behind on this member has to read again, and a backup of it reaches ten minutes back.
4. The others now log that they catch up and answer `503 catching_up` until they have the snapshot. Each begins at
   its next attempt, up to five minutes later. Keep this member running until each of them has begun and has caught
   up. They hold everything then.
5. Start this member again with its own settings.

**Do not put it off.** What this member deleted since comes back from the others if the delete is
older than `storage.tombstone_retention_secs` (24 hours and 5 minutes) when they take the snapshot, as after
[any absence that long](time-and-conflicts.md). With step 3 brought forward on the day of the write, none is.
Without that, one of the first minutes after the write can be, because retention runs only every
`storage.gc_interval_secs`.

**If retention removed the entry while the document was still there**, the snapshot has begun and fails at this
document. The others answer `503 catching_up`, and after `cluster.catch_up_wait_secs` from what they have, as
[`unknown`](#a-member-that-is-catching-up); this member logs
[`a snapshot page cannot be served`](#a-snapshot-page-cannot-be-served) at `WARN`. Steps 1 and 2 are enough
then.

**Restore the member**, if the others have to go on answering.

1. Send clients to the other members.
2. Take a [backup](#taking-a-backup) of this member as it is. **It is the only copy of what only this member
   has.**
3. Stop the member, and move everything in its data directory aside.
4. Restore a backup **of this member** from before it wrote the document:
   `kimmyd restore --from before.backup`. Never one of another member, which would give this one the
   other's identity ([The identity comes back with it](#the-identity-comes-back-with-it)). If there is none, leave
   the directory empty: the member then joins as a new one.
5. Start it. It takes from the others what they hold. When it has caught up, it replicates again, and clients can
   use it.
6. Restore the backup of step 2 into another directory, and start it on another port with `cluster.enabled =
   false`. **Never let it join the cluster**: it is the same member a second time. **Start it where it reaches no
   receiver of a webhook**: it delivers events by itself, also ones that were delivered before, and it expires
   documents of collections with a TTL index.
7. Compare it with the cluster and write again what is missing: the documents that were inserted, changed or
   deleted on this member after it wrote the large one. **Where a document was changed on both sides, write only the
   change that this member made.** A whole document put back undoes what clients wrote to the others since.
   Collections, indexes, validators, webhooks, users and roles that were made or changed on this member after the
   large document are missing as well, so make them again. Then stop the copy. The large document is in there too.

#### A start that rebuilds the live document counts

Each collection's live document count is kept in the database, moved by every
document write, so the divergence check reads a number instead of walking a
collection ([ADR-174](decisions.md)). A start rebuilds those counts when it
cannot trust them:
- a start after `kimmyd restore`, since a backup does not carry the counts;
- a start that also rebuilt the arrival index.

A rewind does not force it: the counts' mark moves with the rows a rewind
removes. Opening the database with 0.29.x in between is safe, because 0.29.x
ignores the counts, and the next start of 0.30.0 or later rebuilds them.

The rebuild reads the header of every document record in the store, in one
transaction, **before the node serves anything**, and logs at `INFO` when it is
done:

```text
rebuilt the live document counts before serving  collections=12 records=4803112 elapsed_ms=38211
```

It is a walk of every page that holds documents. On a store larger than the
page cache, or with a cold cache after a host restart, it runs at the disk's
speed and takes minutes, the same dependence as the retention pass and a backup
([Capacity](#capacity)). Plan the first start after upgrading, and the start
after a restore, for that. A readiness probe that gives up sooner takes the
node out of rotation until it is done, and restarts nothing: only a liveness or
a startup probe restarts a container, and both are on `/healthz`. A start that
does not need the rebuild does not read the documents.

#### What a shutdown logs, and what a start says about the last one

Every way out of the process is named. A signal — `SIGTERM` from `docker
stop` or Kubernetes, `SIGINT` from a terminal — logs `shutdown signal
received, draining` and then `shutdown complete`. A start that fails — a port
already bound, a certificate that will not parse — logs `exiting on an error`
with the error's text, beside the one-line error on stderr. Both leave a
marker, `kimmy.last-exit`, in the data directory beside `kimmy.redb`: how the
run ended (`shutdown`, `error`, `storage_not_closed`, or `restore` for a
directory `kimmyd restore` wrote), its pid, its build and the time, as TOML.
**`shutdown` means the store was closed cleanly**: from 0.40.1 it is written
only after the node has closed `kimmy.redb` and read back that redb recorded
the close, so the next start does not repair it. The next start reads it and
sets it aside as `kimmy.last-exit.previous` until it is serving. For a
`shutdown` or a `restore` it logs `previous run ended cleanly` at `INFO` with
those fields. For an `error` it logs, at `WARN` with the error as `cause`,
either `the previous start failed before it served` or `the previous run exited
on an error` ([ADR-147](decisions.md)).

**The drain is 10 seconds, on both listeners, and the clean-exit marker waits
for the last write and for the store's close.** From the signal, requests in flight get 10 s to finish,
and new connections are refused. At 10 s the node stops waiting for them:
each connection still open is closed, a request in flight with it, and the
node logs `requests still in flight at the drain deadline were cut off` at
`WARN`. **Plain HTTP used to wait for every request in flight, with no limit**;
since 0.40.2 plain HTTP and TLS end the drain the same way. The moment the
drain ends the node **closes its storage to writes**: a write that begins from
then on is refused, answered `503 node_stopping` with `retry: elsewhere` ("this
node did not complete the request because it is shutting down"), logged at
`WARN`, with nothing written, and a background loop that commits again and
again, an expiry pass or a replication round, ends at its next commit. A write
already in progress is waited for, up to 10 s more. In what
is left of those 10 s the node waits for its tasks to end, the HTTP
connections' and the background tasks', so that none is still running when
the runtime shuts down; one still running at the end is aborted, with a
`WARN`. Then it waits for its remaining work to end, up to **22 s from the
signal** in all (at least 3 s however long the drain and the close to writes
took), and **closes the store**: a last checkpoint brings the database file up
to the commit log, the node logs `engine closed` with `elapsed_ms`, checks that redb recorded
the close, and only then writes the clean-exit marker and logs `shutdown
complete`. The checkpoint is started at the signal, beside the drain, so that
only what was written during the drain is left for the close. Exported spans and metrics get 2 s more, after the marker.

**A stop that cannot close the store says so, and exits 75.** Four things
prevent the close, and each is logged at `ERROR` as `exiting without closing
the storage engine; the next start repairs the database`, with the reason in
`error`. **No acknowledged write is lost by any of them**: the commit log has it,
and the next start applies it:
- a thread still holds the store 22 s after the signal (`still held by a
  thread …`), which no walk of the store does from 0.40.1: see below;
- a write still in progress 10 s after the drain (`a write was still in
  progress …`);
- a last checkpoint that the disk did not finish in time (`the last checkpoint
  was not on the disk when the stop's time ran out; the next start applies the
  commit log`). It has whatever is left of the 22 s, and 3 s at least. A slow or
  busy disk does this, and the next start then takes the time instead: it logs
  `applied the commit log` with the number of commits and `elapsed_ms`;
- a close that redb did not record, such as after a task panicked inside a
  write transaction (`… needing recovery …`).

**A start that fails after it opened the store closes it as a stop does**, so a
cluster listener that cannot bind, or any other failure past the open, exits 1
with the marker `error`, and the next start repairs nothing. The tasks the start
had spawned are told to stop and waited for, the store is closed to writes, and
it is closed once the runtime is down. It exits 75 for the same reasons,
measured from the failure: a thread that still holds the store 22 s after it, or
a write still open 10 s after, so a failed start whose store is held can take up
to about 22 s to exit, and about 10 s when a write is still open at the cap: the
writes cap runs inside the 22 s, not after it. Before this
a start that failed after the open always left the store marked for recovery on
a store with data to scan, and exited 75 as `storage_not_closed`
([ADR-188](decisions.md)).

The node writes the marker `storage_not_closed` with that reason as its
`cause` and exits with status **75**. The next start logs `the previous
shutdown could not close its storage; repairing the database` at `WARN`, with
the cause, and repairs the store before it serves. Before 0.40.1 the first of
these wrote `shutdown` and logged `shutdown complete` at once, and the process
went on running until the walk ended or the supervisor killed it; the next
start then repaired a store its marker called clean.

**Walks of the store end at the stop.** A walk serves either no client, such
as a pull a peer makes of this node, retention, a change stream finding
where to resume, or TTL expiry, and ends at the signal; or a client's
request, such as a backup, a query or a schema change, and runs on through
the drain like any request, ending at its deadline. A request a stop ends is
answered `503 node_stopping` with `retry: elsewhere`. A peer whose pull a
stopping node ends backs off from it as from any member that went away. So a
member stopped while its peers pull from it exits at once, where before
0.40.1 it served until the walk ended or the supervisor killed it.

**Give a stop 30 s or more, measured from the signal.** The phases above come
to about 27 s at most: 22 s to the runtime's shutdown, 3 s for the store's
close where less than that is left of the 22 s, and 2 s for telemetry. (The
close's time is the `elapsed_ms` on `engine closed`. It grows with the pages in memory, by 0.1 to 0.2 s for each GiB: from
a page cache of some 16 GiB on, the default with 128 GiB of memory, it can be more than the 3 s that are left after requests
that used up the drain. The stop is then an unclean one, loses nothing, and the next start applies the commit log. After the last
line of the log the kernel takes the memory back, some 0.3 s for each GiB resident, and a grace period counts that too: add 5 s
for a member of 16 GiB resident.) Kubernetes' `terminationGracePeriodSeconds` (30 s by
default) includes any `preStop` hook, so a hook's time comes out of it: raise
the grace by as much. Docker's and Compose's default is 10 s, which is too
short: use `docker stop --time 30` or `--stop-timeout 30`, or
`stop_grace_period: 30s`, as both compose files here do. A node killed before
it closes its store leaves no marker, and its next start reports an unclean
stop, repairs the database file and applies the commit log.

At the drain deadline, too, a request that commits in more than one
transaction — a `multi` update or delete, a database drop — stops before its
next transaction and is answered `partially_applied` with what it had
committed, if its connection is still open ([ADR-192](decisions.md)). One that
can finish inside the drain is let finish. Change streams are read-only, so
their upgraded connections are not waited for.

**A start that fails before it serves keeps what it inherited.** An older
build refusing the store, a port already bound, a duty that cannot start: the
failed start writes its `error` marker with the verdict it inherited carried
in it, so the next start reports both, for example `the previous start failed
before it served` and then `and the run before it did not shut down cleanly`.
Repeated failed starts keep the last run that actually ran. A start killed
before it served leaves only `kimmy.last-exit.previous`, and the next start
reads that as an unclean end, with the set-aside verdict reported after it as
what came before.

**A second `kimmyd` on a data directory another one is using leaves it
alone.** From 0.36.0, a node holds its data directory with an exclusive lock
for as long as it runs. A second start on the same directory logs `data
directory … is in use by another kimmyd` and exits, without reading, setting
aside or writing any marker. The running node's next exit is then reported
as its own. If the store is held by a process that doesn't take that lock,
the second start is refused at the database
instead (`… is open in another process`). It puts back the marker it set aside
and writes none of its own. On a filesystem that can't lock a directory (NFS
without lock support, for example, which answers `ENOLCK`), the node logs `could
not hold the data directory` as a warning and starts anyway. The node's own lock
on `kimmy.redb` still refuses a second opener. That lock is a byte-range lock,
and where the filesystem has none (`EINVAL`, `ENOTSUP`) it is a `flock`. Where
the filesystem supports neither, the start fails rather than open the store
unlocked.

A start that finds the database and **no marker** logs at `WARN`:

```text
previous run did not shut down cleanly: the database is here and the exit marker is not, …  last_database_write_secs_ago=612
```

Nothing inside `kimmyd` exits without writing the marker — except a panic
that unwinds out of `main`, which exits 101 with its message on stderr and
leaves none, so that start too reads as unclean, which it was. Otherwise that
line means the previous process was ended from outside by something that did
not send it a signal it could log: the kernel's OOM killer, a runtime that
lost the container, a host that went away. `last_database_write_secs_ago` is the
age, at this start, of the last write to the store: to `kimmy.redb` or to a file
of its commit log, whichever is newer. It is the cheapest clue to when the
process stopped. (Until 0.73.1 it was the database file's age alone, which since
the commit log lags by up to the time between two checkpoints.) It is
when something was last **written**, so on a node that nobody wrote to it can be
well before the stop, and after a power cut the filesystem can have kept an
older time than that of the last write. Look
at the runtime and the kernel log for that time, and at
`kimmy_process_resident_peak_bytes` against the memory limit
([Capacity](#capacity)). **Alert on it** as you alert on `ERROR`: a member
restarting under an orchestrator has no other way of saying it did not choose
to. A first start in an empty directory says nothing about a previous run;
there was none.

**A node whose storage hits an I/O error stops itself.** redb answers every
read and write after the first failed disk call with an error of its own,
until the database is reopened, even when the disk is healthy again at the
next call. So the node logs `the storage engine hit an I/O error` at `ERROR`,
naming the call and the error, writes the marker as `storage_failed`, and exits
with status **70**, the status a stopped background task uses
([ADR-184](decisions.md), [ADR-188](decisions.md)). The next start logs `the
previous run stopped itself because its storage engine hit an I/O error` at
`WARN`, repairs the database file, applies the commit log, and serves. Until the exit, `/readyz` answers 503
naming the error. **Alert on the exit** as on any restart. **When the disk is
full, the marker usually cannot be written**, so the next start reports
`previous run did not shut down cleanly` instead, and the `ERROR` line may be
cut off if the log is a file on the same disk. The exit status, 70, is the
reliable sign, and it comes within five seconds even when the log cannot be
written at all, as when whatever reads the node's stdout has stalled.

**What fails when the disk fills is the database file, not the commit log**,
whose files are allocated once and never grow. The database file allocates its
blocks when it grows. Where the disk has no room for all of the next step, the
node logs `the disk has no room for the whole database file` at `WARN`, sets
`kimmy_storage_blocks_missing` to 1, and makes every commit durable in the
database file before it is acknowledged, as releases before 0.74.0 did for every
commit. **Alert on that gauge**: writes still succeed, slower, for as long as
there is space, and it is the last warning before one fails.

**On a disk that stays full, that is a restart loop, on purpose.** Each start
repairs and serves reads, and the first write that needs space fails and stops
it again. A start that has commits to apply from the log and finds no room for
them refuses instead, says about how much space it needs, and loses nothing
([the refusals of a start](#when-a-start-refuses-the-commit-log)). Your restart policy's backoff paces the loop (Docker's
`restart: unless-stopped` and Kubernetes' `CrashLoopBackOff` both back off),
and the loop is the signal: a node that stayed up would answer every request
with an error while its liveness probe read green. Free the space, and the
next start serves as normal.

#### A write whose outcome is unknown

**A write caught by the stop may have happened.** When a commit's append to the
commit log fails, the disk may have it all the same, and the next start applies
it: the write is present, and it replicates. Its client learns this in one of two ways.

- **Usually, from a dropped connection.** The node stops inside the failing
  call, so it never answers. The client sees its connection close after its
  request was sent.
- **Sometimes, from `500 outcome_unknown`** with `retry: verify`. That is the
  answer when the first I/O error hit another thread, such as a reader, and the
  write's own append failed while that thread was still reporting (up to five
  seconds). The same holds for any other failure once a commit's append has
  begun.

Either way the write **may or may not have happened**. Clients must read it back
before resending it, unless it is idempotent: see
[retrying after an unknown outcome](clients.md#retrying-after-an-unknown-outcome).
`outcome_unknown` is logged at `ERROR`.

**Two things read the same way that are not a storage fault:**

- A request cut off by a graceful shutdown or a restart also sees a dropped
  connection. That is correct: its outcome is unknown too. This includes a
  request still running at the 10-second drain deadline.
- **A proxy or service mesh that retries on a `5xx` or a connection reset**
  must not retry non-idempotent writes, or it turns one write into two. Envoy
  retries only on the policies you configure (`retry_on`). Keep `reset` and
  `5xx` off routes that carry writes, or limit them to idempotent methods.
  nginx does not pass a non-idempotent request to the next upstream unless
  `proxy_next_upstream non_idempotent` is set. Leave it unset.

**The first start after upgrading warns once, on every node.** No release
before this one wrote the marker, so a data directory written by 0.24.0 or
earlier has a database and no marker beside it, and the code cannot tell
that from a crash. Expect one `previous run did not shut down cleanly` per
node on the first start of this release, and read it as the upgrade; the
start after that is the first one the line means what it says.

#### What the drop purger logs

The drop purger removes what a dropped collection held, a chunk at a time
([ADR-189](decisions.md)). Beside the lines its row under
[A gauge is only as fresh as its writer](#a-gauge-is-only-as-fresh-as-its-writer)
names, from 0.64.1 it reports each purge it begins at `INFO`, under the target
`kimmy_storage::purge`, and never once per chunk: one line when the purge
ends, at most one a minute while a long one runs, and at most one a minute
while it is found idle with rows still owed. Each of these three lines
carries the collection id and the purge's totals since the purger first took
it up:
- `rows`, `chunks`;
- `entries`: how many times the purger took the id up;
- `jumped`: how many times it set the id aside for a creation waiting on
  another id;
- `owed_idle_waits`: how many of its idle waits found the id still owing rows,
  not counting those while it held the id back in its queue for its deferral;
- `held_turns` and `held_back_ms`: how many of its turns found the id held
  back for its deferral, and for how long in all, from one such turn to the
  next while each hold lasted (so a hold that lapses and is renewed still
  adds up here);
- `elapsed_ms`, and where that time went: `warm_ms` (reading a chunk's rows
  before taking the writer), `wait_ms` (waiting for the writer), `held_ms`
  (holding it, up to the chunk's commit), and `between_ms` (what those three
  do not account for: the time between chunks and between turns, and the
  remake of a name created again while the purge ran).

A `wait_ms` that grows is a purge queued behind other writers, and
`kimmy_write_lock_held_seconds` says which. A `between_ms` that grows is a
purger that is neither reading nor writing. A `warm_ms` that is most of
`elapsed_ms` is a purge whose pages the operating system's file cache no longer
holds, on a disk that is slow to answer, as a spinning disk or an overloaded one
is. The purger reads the pages of a large collection in the order in which they
lie in the file, and each of them about once
([ADR-307](decisions.md#adr-307--the-purge-of-a-large-collection-goes-in-the-order-of-the-file)),
so a file cache smaller than the collection does not make it read them again. A
collection with less than 4 MiB of pages in a table is removed in the order of its
keys, with its pages read ahead.

A purge that removes no rows logs no end line. The end line usually comes
from the purge's last chunk. When an idle wait is the first to find that a
purge the purger began has nothing left (its own chunks did not see the
end), the line comes from that wait, and `elapsed_ms` then runs to it. A
chunk that comes back empty because a deferral now stands over the id is not
the end: the purge still owes rows. The purger then has the id out of its
queue until its next owed check puts it back, and its idle line says which
deferral stopped it.

A fourth line is about the deferral, not a purge's totals: the purger leaves
the rows of a physical a `$out` swap buried for `server.request_timeout_secs`
(the [`drop_purger` row](#a-gauge-is-only-as-fresh-as-its-writer)), and while
it holds an id back its progress age stays fresh, since a held id is not
work. A short hold that clears says nothing. A hold is said at `INFO`, for
an id that still owes rows, at most once a minute per id (both at idle waits
and between collections during a long turn), when it has no instant (the hold a register
carry puts on a burial until its grant releases it), when its instant is
further ahead than `server.request_timeout_secs` plus one minute, or when the
purger has held the id back for more than a minute without a break, however
near its instant is: a burial that runs again for the same id moves its
instant later each time, so a hold renewed over and over is never far ahead
and never ends. The line carries `hold_state` (`deferred` or `indefinite`),
numeric `ahead_ms` (present when `hold_state=deferred`), `held_for_ms` (how
long this member's purger has held the id back without a break), `queued`, and
`begun` (whether the purger had already started on the id). If more than ten
ids are due in one report pass, the first ten are logged individually and the
rest collapse into one summary line (`the drop purger is holding back
additional ids that still owe rows`, with `suppressed` and `total_held`).

| Line | Level | When | What to do |
|---|---|---|---|
| `the drop purger is still removing an id` | `INFO` | At most once a minute per id, from a chunk of a purge that is running. A purge that ends within a minute does not log it, and an idle purger never does | Nothing. It says how far a long purge has got |
| `the drop purger is still waiting inside one chunk` | `INFO` | Once a minute while a single purge chunk has not returned, with `chunk_elapsed_ms`, `waiting_for_writer`, `rows`, and `chunks` | If `waiting_for_writer=true`, check `kimmy_write_lock_held_seconds` to see which holder has the single writer; if `false`, the chunk is stalled on storage I/O (either read-ahead warming before taking the writer or the chunk's write transaction) |
| `removed what a dropped collection held` | `INFO` | Once per purge that removed rows, when it ends, from its last chunk or from the idle wait after it. Before 0.64.1 it gave `rows` and `elapsed_ms` for the purge's last stretch only, after the last time a creation set the id aside; it now gives the totals over the whole purge | Nothing |
| `the drop purger is waiting idle while an id it began still owes rows` | `INFO` | At most once a minute per id, at an idle wait, with `queued` (whether the id is in the purger's queue), `hold_state` (`none`, `deferred`, `indefinite`, or `unknown`), and numeric `ahead_ms` when `hold_state=deferred` | With `hold_state=none`, **unexpected**: the purger should never go idle while a purge it began has rows left and nothing holds it. Report it, with the drop purger's lines around it and `kimmy_task_progress_age_seconds{task="drop_purger"}` over the same minutes. With a deferral, the hold stopped the purge part way, and it resumes at the purger's next owed check after the hold ends (within a minute), or sooner if a creation of the name is refused; read it as the held-back line below |
| `the drop purger is holding back an id that still owes rows` | `INFO` | At most once a minute per id (at idle waits and between collections during a long turn), for a hold with no instant, one more than `server.request_timeout_secs` plus a minute ahead, or one that has lasted more than a minute without a break (capped at 10 per pass, with `the drop purger is holding back additional ids that still owe rows` summarizing any remainder) | A hold that is not ending, and a creation of that name answers `503 collection_purging` until it does. A near `ahead_ms` with a `held_for_ms` that keeps growing is a hold renewed again and again: something keeps burying the id. `hold_state=indefinite` is the hold a register carry puts on its burials until the carry's snapshot is granted; one said for more than a few minutes is **unexpected**: report it with the drop purger's lines around it. A finite `ahead_ms` well past the deferral is a clock that stepped back; check the member's clock |

At `DEBUG` (`RUST_LOG=info,kimmy_storage::purge=debug`), the purger also logs
each turn:
- `the drop purger waits` at its idle wait, with `queued`, `held_back`,
  `owed`, `owed_ids` and `wait_ms` (`owed` is `-1` when the lookup of the
  owed ids failed);
- `the drop purger woke`, with `woke_by`: `tick` or `notify`;
- `the drop purger takes an id`, with `queued` (the queue's length);
- `the drop purger left an id`, with `ended`, `queued` (the ids then
  queued), the segment's `rows`, `chunks` and `elapsed_ms`, and the same
  split of time. `ended` is `jumped` (a creation moved another id ahead) or
  `done` (a chunk came back short: the rows are gone, or a deferral or a
  collection now stands over the id).

While these lines are on, each idle wait looks up the dropped collections the
member still owes rows for.

### Health

| Endpoint | Meaning | Probe |
|---|---|---|
| `/healthz` | The process is alive, **from the moment it binds its port**, before its store is open | liveness, and the startup probe |
| `/readyz` | The **storage engine responds**, and has not hit an I/O error; **503 while the store is opening**, with what the node is doing, and **503 `catching_up` while the member knows it is behind, or while its mistaken-restore guard holds it** | readiness |

`/readyz` performing a real storage read is the point: a node with a wedged
database is taken out of rotation rather than served traffic it cannot handle.

**While the store opens** ([ADR-198](decisions.md)) the node answers only these
two. `/readyz` is `503` in the error envelope (`error: starting`, `retry:
elsewhere`) with `status: opening`, `phase`, `phase_age_seconds`, and `done` and
`total` when the phase counts. **Every other route answers `503 starting`,
`/v1/version` and `/metrics` included**: a rolling deploy polls `/v1/version`
to decide a member is up, and a member that answered it while it was still
opening would send the roll on to the next one. A stop asked for during the
open is heard, and stops the node at its next safe point (between the
migration's per-index steps, or by abandoning the verification walk); otherwise
the open finishes and the node stops without serving, with a clean exit marker.
A port that cannot be bound, or a certificate that cannot be read, fails the
start **before the store is opened**: the store is not touched,
and the last run's verdict is inherited by the failed start as by any other.

### A member that is catching up

A member that creates its store in a cluster it has seeds for (a new pod, a volume that was wiped) cannot tell whether it is the first node of a new cluster or a wiped member of an old one, and until it has heard from its peers its store is empty or stale. Before this, it answered every read from that store as soon as it opened, with `/readyz` green, and expired, embedded and delivered from it ([ADR-202](decisions.md)). It now writes a **marker file, `kimmy.catching-up`, in its data directory** before the store exists, and while the marker is set:

- **it refuses requests**: `503 catching_up`, `retry: elsewhere`, on every route but `/healthz`, `/readyz`, `/metrics` and `/v1/topology`. `/v1/version`, a login, `/mcp` and a WebSocket upgrade are refused too, so a rolled member that is still catching up does not read as up to the deploy tooling;
- **it is not ready**: `/readyz` is `503 catching_up`, so a readiness probe keeps it out of the Service. `/healthz` is unaffected;
- **it does no owner work of any class**: no TTL expiry, no embeddings (the live worker as well as the backfill), no webhook delivery. A member that expires a document from a stale copy mints a delete stamped *now*, which beats a refreshed copy that arrived with an earlier stamp; its peers do the work meanwhile, since they read the member's block and leave it out of the candidates;
- **open change streams are closed** (WebSocket 1001, reason `catching_up`) when it starts refusing, whether the marker was just set or the gate the wait had opened closed again, and it accepts no new one;
- it **still takes part in replication and SWIM** as a full peer (a restore, once its [guard](#two-hosts-of-one-node-and-the-host-that-halts) has let it in): that is how it catches up. It never counts as a peer to itself: a seed that names it by an address it does not bind (a wildcard bind reached by a loopback or service address) is ended at the handshake and said once in the log, and left out of the peers for five minutes before it is dialled once more (an address that answered as this member is re-checked, since it can come to name another node), and so is a second host started from a copy of this member's data directory, which presents the same node id (give it a data directory of its own);
- every response carries `x-kimmy-catching-up: <state>`, `/v1/topology` marks the member (`catchingUp`) (beside `webhookMarginWarning`, which says the member's webhook margin is not below its oplog retention: see `storage.oplog_retention_secs`) and any peer that says it is catching up (`catchingUp: true`), and `kimmy_catching_up{reason}` is one-hot over `none`, `seeded_empty`, `restored`, `snapshot`, `unknown`, `restore_guard` (a restore that its [guard](#two-hosts-of-one-node-and-the-host-that-halts) holds, marked or not, whose header and topology state read `restore_guard` too) and `halted` (a [halted host](#two-hosts-of-one-node-and-the-host-that-halts), whatever else is true of it). Inspect a gated member through `/metrics`, `/readyz`, `/v1/topology` and its log: they are the routes it answers.

**Three things set it.** A start that **creates its store** in a cluster it has seeds for (`seeded_empty`). A **restore**: `kimmyd restore` writes `restored`, and the restored node, once its [guard](#two-hosts-of-one-node-and-the-host-that-halts) has let it in, is gated until it holds what its peers hold. **A single node restored with clustering and membership on and no other member in its seeds stays not ready until it is restored with `--replace`** (or a member that counts dials it). A restored node that is **alone** when it joins, which only a `--replace` restore can be, discards the mark then, and is marked again if another member contacts it later. With clustering off, or with membership off and seeds that name only itself, the mark is discarded at the start and the node is ready at once. And a peer that can only serve the member with a **whole-database snapshot** because the member fell behind its retention horizon: the pull that gets `BeyondHorizon` marks it `snapshot` as it begins, before the first page lands, and open change streams are closed as for any mark (a repair's snapshot of one collection marks nothing). A pull already under way marks again as each page of it arrives, ahead of the apply, and not at an ask that brings nothing; a mark whose write failed at the begin is made again at each later ask and sync tick until one is written. `restored` clears by the dominance rule or the operator, never the mutual clear; `snapshot` also clears by the level clear below ([ADR-335](decisions.md#adr-335--an-expiry-ends-only-the-version-it-saw)). **A stored member that returns behind every peer's horizon starts unmarked** and serves what it holds until its first pull gets that answer. The first sync tick is the first pull, and a tick that finds no peers (discovery and SWIM have not named one yet) is retried early, 250 ms, 500 ms, 1 s and 2 s after it, so the window is normally a fraction of a second: a peer known within the retries' 3.75 s is pulled at the next retry, and a peer first known after the last retry is pulled within one `cluster.sync_interval_secs`, as before ([ADR-202](decisions.md)). A retry that finds nothing discovered resolves the seeds again, once per retry, so a resolver that failed at the start is not waited on for `cluster.discovery_interval_secs`. `kimmy_sync_*` series are unchanged: the retries are ticks that contact nobody.

**Every clustered start also replays the member's own origin, against each peer.** A member that lost writes it made either writes under a new epoch or under the one it lost them in. **Restored with `kimmyd restore`, or rewound**, it opens under a new epoch (a new origin), so its record of the old origin stays at the backup's position and its ordinary pull from a peer serves the lost writes again, like any other origin's; the replay adds the proof of loss (the `restored` mark) and the floor. **Under the epoch it still has** (a volume or disk snapshot rolled back, or a copy of an old data directory, which keep the epoch, or a disk that lost writes it had confirmed; a crash alone loses nothing that a peer could have pulled, because a commit is durable before anyone can read it) it writes again at start, at a stamp above the lost ones, and no ordinary pull serves them again: only the replay does. The first time it reaches each peer in a run it asks that peer for its entries of this member's origin above the **replay floor**. An entry the member's own oplog does not hold, **and that its own retention has not removed** (it is stamped above what retention has removed of that origin on this member), is proof of loss: the member is marked `restored`. Whether or not it is proof, every entry it does not hold is read back. (A loss below what retention has removed comes back without the mark; that takes `storage.oplog_retention_secs` raised or unequal, retention switched off, a clock set back, or a retention pass during that very contact.) The member moves its clock past every stamp read, so a write made from then on is stamped above the lost ones even when the wall clock is behind them. A plain restart finds nothing and is not marked. A peer that is behind on this origin answers with nothing and settles nothing for the others. **Every member present in the run (listed live, or reached) that has not answered owes the replay** until it answers or has been gone from the cluster, continuously, for the **dwell**: the longer of 600 s and `cluster.catch_up_wait_secs` ([ADR-212](decisions.md)). A shorter absence (its own restart, a network cut, a pause) changes nothing, and a member that comes back owes again at once. An owing member holds the clear, and the member refuses, for `cluster.catch_up_wait_secs` from the later of the replay's arming and the owing member first being present (on a restore that its [guard](#two-hosts-of-one-node-and-the-host-that-halts) held, its release stands for the arming, and the time held counts towards neither this wait nor the dwell); past that the member **serves as `unknown`**, with owner work off, until each owing member has answered or left (below). It keeps the floor throughout, and asks each owing member when it is reached. A peer that has collected the oplog the replay asks from (or holds a state-held row above the replay floor) answers `BeyondHorizon`, which is not an answer: the replay stays owed by that peer, logs one warning naming it, and asks again next round. Once the peer has answered `BeyondHorizon` for `cluster.catch_up_wait_secs` running (an answer in between starts the count again), this member plans a **whole-database state pull** from that peer through the one-at-a-time repair gate (`503 catching_up` from its first page until the pull completes or stalls, not disabled by `cluster.divergence_repair`). Completing a whole-database pull whose first page was asked after the wait ran out answers the replay for that peer. Three remote pull failures in one armed episode give up on that peer with a `WARN` naming the peer and last cause (this member's own storage failures, gate releases, join restarts, and restarts are not strikes; the strike count is kept in memory while the armed episode survives restarts, so a member restarted before every third failure does not give up — a stated limit). If the refusal arrived on an inbound connection from a peer this member cannot dial, and no dialled round starts its pull within one `cluster.catch_up_wait_secs` of the pull falling due (counting only time the gate allows it to start), this member gives up on the peer with a `WARN` and leaves what only that peer holds unread. Pulling from a catching-up peer is permitted so mutually refusing members can recover; **stated limit**: the grant carries the sender's vector for its own origin, which may cover the taker past writes the sender itself lost (the register detector sees a lost register fact so inherited, not a lost document). **Cost:** a replay state pull runs only in an armed episode where a peer holds this member's origin above the floor and refuses for the whole wait (including an unsettled floor carried from an earlier run where nothing was lost), and its grant writes state-held rows on the taker that refuse peers' replays below them. **Keep `storage.oplog_retention_secs` the same on every member**: the replay's floor is clamped by this member's retention, and unequal retention can trigger state pulls or ask from a younger position than a peer could serve. The replay is armed even for a node whose static seeds name only itself (it has no marker to keep, but SWIM may still show it peers); it marks itself then if it finds a loss.

**The replay floor is a file, `kimmy.replay-floor`, in the data directory.** `kimmyd restore` writes the backup's own position there, and every start keeps the lower of it and the position the store has, so a start that wrote before it reached a peer, and stopped, does not lose the entries between. The floor is never older than `storage.oplog_retention_secs` (the peers cannot serve what they have collected), and a file that cannot be read is taken as the oldest floor; if it cannot be written the start fails. A path that can never take the file (a directory where it goes, or a data directory that refuses a new file) is refused before the store is opened, with `the replay floor cannot be written` in the log and the failed start recorded where the start holds the directory lock, so nothing in the store has been touched (a symlink at the path is judged on what it points at); the file's contents are written right after the open, before anything is served. It is removed once **a sync round of the member's own has succeeded in the run**, nobody owes the replay and at least one member has answered it: a member that is gone for good is released by the dwell, whatever its id in the version vectors. A replay answered on a connection a peer opened, or in a round of the member's own that then failed or set a refused pull aside, settles nothing. So a member whose own rounds never succeed (its peers can dial it and it can dial none) keeps the file, as a node with no reachable peer does. Where that is all that keeps it, a `WARN` after `cluster.catch_up_wait_secs` says that `no sync round of its own has succeeded`, once, or every ten minutes while the member is catching up: restore the cluster connection from this member to its peers. Such a member can still learn of a loss from a peer's connection, and a new proof makes it refuse requests again for up to the wait, even if it was serving as `unknown`. For the wait after the first contact of a run the file is also kept while an origin a reached peer's vector names has not been seen in the run, or while fewer members than `cluster.expected_members` are live: SWIM may not list a member yet that holds what was lost. The file also names the members that owe the replay (`owed = <node id>` lines after the floor), so a restart of this member does not forget them: they owe again from the start, each for the dwell. It also keeps the node ids that a restore's [guard](#two-hosts-of-one-node-and-the-host-that-halts) named when it let the member in (`named = <node id>` lines): a run that follows runs no guard once a peer has been met, and still waits, within the window above, to see each of them. The cost until the file goes is one request per peer per run plus the pages that carry this member's own entries above the floor. The floor moves only with the retention, so each start asks every peer again from it: each peer can send up to one retention window of this member's own entries at each start, and with `storage.gc_interval_secs = 0` everything since the floor, where the oplog has no bound either. **Deleting `kimmy.replay-floor` does not stop this run's replay**; it forfeits the replay at the next start, whose floor is then the position the store opens at, above any lost writes. Delete it only when you know no member holds writes this one lost. A node with clustering off removes it at its start.

**It clears by itself**, judged every sync tick from what that tick's successful contacts read:

- **against a peer that is not catching up**, once this member's witnessed vector covers what the peer serves and no whole-database snapshot pull from a listed member is under way, one with no page applied yet included (one that has stalled does not clear the member either, but lets it serve: see below). A wiped member facing populated peers therefore stays gated through the pull, the snapshot and the writes that arrived during it;
- **against its neighbours, when every member of a new cluster started from nothing.** Each is marked `seeded_empty`, and a catching-up peer is never evidence, so this is the rule that lets a whole-cluster cold start finish: it clears once every member the marker has seen (through SWIM, a contact, or an origin named in any peer's vector) has been reached, every one of them is also `seeded_empty`, nothing any of them holds is missing from another, and every origin in their vectors belongs to a member reached. A member that was wiped in a cluster that has other history fails the last condition, and waits for a populated peer. **Set `cluster.expected_members` to the number of members** (the StatefulSet's `replicas`; `KIMMY_CLUSTER_EXPECTED_MEMBERS`) so the clear also needs that many: without it the members trust discovery, and two of three that have never seen the third can clear without it. The setting only adds a requirement, so a value that is too high after scaling down holds an all-fresh cold start until it is corrected or the marker is deleted;
- **against its peers, when every member is marked `snapshot` and level ([ADR-335](decisions.md#adr-335--an-expiry-ends-only-the-version-it-saw)).** A member marked `snapshot` clears once every member it knows of (through its marker, SWIM, or any reached vector) has been reached within the longer of `cluster.catch_up_wait_secs` and one full turn of `cluster.fanout` through the counting members (capped at ten waits), none is ahead of this member, none says `restored` or `seeded_empty`, none lost its own origin, no whole-database pull is moving, `cluster.expected_members` is met if set (with `cluster.expected_members` set and a member gone for good, the level clear never clears), and every member can read the expiry form. An absent member holds the mark until its last write is older than `storage.tombstone_retention_secs`, it has been neither listed nor reached for that long (counted from this process's first judgement at the earliest), this member covered all it last served, and no whole-database pull from it is unfinished;
- **never against a restored cluster's members**: a restore is the operator's, and it is cleared by the operator (below).

**It cannot hold for ever on a guess.** With no peer reached that could say whether the member is behind (reachable, and not itself catching up) for `cluster.catch_up_wait_secs` (120), **counted from the member's first sync tick, after the store has opened** (a slow open does not use it up; an `INFO` line, `the catching-up wait starts`, with `reason` and `wait_s`, says when it starts), the member stops refusing and serves with `x-kimmy-catching-up: unknown`, `/readyz` is 200 with `catching_up: "unknown"`, and `kimmy_catching_up{reason="unknown"}` reads 1. **Owner work stays off**, and a `WARN` is logged every ten minutes for as long as the marker is set past the wait, naming its reason, its age and the members not reached. The wait restarts whenever such a peer is reached, and the member returns to refusing the moment it reaches one that is ahead. **`unknown` has three causes, and `/readyz` says which** ([ADR-202](decisions.md), [ADR-212](decisions.md)): `unknown_because` is `no_counting_peer` (this paragraph), `owed_replay` (a member owes the replay past its hold, below) or `stalled_snapshot` (a snapshot pull has stalled, below), and `owed_members` lists the node ids of the members that owe the replay, sorted. When more than one holds it reads the first of `owed_replay`, `stalled_snapshot` and `no_counting_peer`. They differ in one way that matters: `no_counting_peer` returns to refusing when a peer that is ahead is reached, and the other two do not. `owed_replay` does not (the member covered every peer it reached when it went `unknown`, so only lag can hide behind it, and a proof of loss gates it again). Two wiped members with the third gone end here, and stay until the third returns or the operator clears them. **A member that starts alone.** A fresh member whose static seeds (`static:` or a bare address) name only itself is not marked: nobody else can hold its data. A seed given as a name (`k8s:`, `dns:`, `dns-srv:`) is resolved by the discovery loop and not at the start, so a member that starts with one is marked, and with nobody else running it refuses for the whole wait before it serves as `unknown`: lower `cluster.catch_up_wait_secs` for a deployment that starts one member first, or delete the marker file once it is up.

**A stalled snapshot pull.** A whole-database snapshot pull holds the marker until it completes, and holds the `503` only while it can move. A pull this member keeps for a listed member is **stalled** when both are true: nothing has moved it for `cluster.catch_up_wait_secs`, and a sync round with that member has ended since without moving it (a refused connection, a cut one, a fault, or a page asked for and not landed). A pull is moved by a page that lands, by a join that starts again from its first page, by a page that waits for this member's drop purger, by a page that waits for this member's clock and comes due within the wait (once for a page: a second refusal after the time the first one gave is not movement), by being loaded at a start, and by beginning. A page further ahead of this member's clock than the wait is not movement. A round this member set aside to ask other peers first, and a round that ended **without a failure** before it asked for a page, count for nothing, so a pull whose rounds all end those ways never stalls. (A refused connection or a failed handshake ends before any ask too, but it is a failure, and counts.) A pull that lands a page at every attempt never stalls either.

**A held pull is given a round at its turn.** While this member holds a whole-database pull, the peer of one such pull is contacted at the end of each sync round, unless it is among the round's contacts already as a peer still being drained. Held pulls take turns, the one longest without a round first; one whose peer is backing off or is not listed passes its turn on. So the pull moves, or its peer's failures count against it, while other peers are drained. With several held pulls, a pull's turn comes every so many rounds. A pull of a listed member is contacted from the first rounds after a restart. Without membership, a pull loaded at a start has no address until a round reaches its peer, and holds nothing once that peer has not been reached within the wait, as below; one that is being contacted stays held and is judged by the rule above. **What it costs:** a held pull's round asks for pages for up to 25 s, after the drained peers have had the sync interval. So while a pull brings pages the drains get the interval out of the interval plus that round: about a sixth at the default 5 s where pages apply quickly, and less at a shorter interval. That is no bound: the 25 s is checked between pages, and applying a page is on top. A pull that brings nothing makes a short round only where its peer answers. Each drained peer is still pulled from at least once a round. **A round with a held pull's pages usually takes longer than `cluster.sync_interval_secs`, so `a sync tick took longer than cluster.sync_interval_secs` is logged for it,** in clusters of five members or more as well as in smaller ones.

**With no held pull moving and one stalled, where a clear rule would hold, the member serves as `unknown`** (`unknown_because: "stalled_snapshot"`). So it comes at the later of the wait and the next round that counts, which with the back-off can be up to 300 s after the pull last moved, and later by the turns of any other held pulls. `/readyz` lists `stalled_pulls`: the `peer`, the `pages` applied and `idle_seconds` since anything moved it. The response header reads `unknown`. A `WARN` is logged as it starts and every ten minutes, with the same facts. The member **stays marked and does no expiry, embedding or webhook work**, and its peers take its share. **The exception: a TTL index that only this member holds is expired by nobody until the member clears** (`kimmy_ttl_collections{state="unowned_catching_up"}`). It serves reads that may lack what the pull has not brought. It refuses again (`503`, change streams closed) when a pull begins or one moves again (a page lands, for one, or its rounds turn to failing on this member's own storage), and clears as usual once the pull completes, the peer says there is nothing left to pull, or the peer leaves the list. While a member serving this way applies a page, requests are refused and a change stream opened in that moment is closed; a page that is waiting on a far clock is asked for again at every sync interval, so this recurs for as long as it is not due.

**What to do:** restore the pull. The `WARN` and `/readyz` name the peer; its sync failures say why the rounds end. Deleting `kimmy.catching-up` also ends the state, **at a price: owner work starts while this member knows that a listed member is ahead of it.** The delete stands through attempts that bring no page; a page that then arrives marks the member again. One case is not covered: if a marker write failed after it had already put the file in place, the member does not hold that file, so deleting it leaves no trace, and the member writes the marker again. **A member with a write of its own parked** (below) stays `503` although a snapshot pull has stalled. It leaves that state without help once the parked write has taken effect and what was kept with it has been applied. Deleting `kimmy.catching-up` does not last there: the next page the pull lands, a pull that begins, or a restart marks the member again. **Until then the member is unmarked and does owner work (expiry, embedding, webhooks) over a write of its own not yet in effect and a pull applied in part.** `/readyz` does not name the pull in this state; the line the member logs every ten minutes does.

**This member's own storage is not the peer's fault.** A round that reached the peer and failed on this member's storage (a full disk, an I/O error) counts nothing against the pull and takes back what was counted: the member **stays `503`** for as long as nothing counts against the pull again, and a `WARN` as it starts and every ten minutes names the peer and the error. Where the peer's failures and this member's take turns, the latest of them decides: a round that reached the peer and failed here takes the counts back, and any failure of the peer's after it, a refused connection included, counts again, and leaves the pull stalled at once if nothing has moved it for the wait. The storage `WARN` goes on until a later round reaches the peer and ends otherwise, or the pull moves, so after refused connections it can be logged beside the stalled pull's. **A limit:** a record of this member's own that does not decode is reported as the same error as a bad entry from a peer, so it counts against the pull, and such a member can reach `unknown` and **serve from its damaged store**; that damage shows on other routes too (reads, scans).

Without membership, a pull whose peer has not been reached within the wait holds nothing, as before, and the member clears by dominance. A pull with no page applied is not stored, so after a restart nothing holds for it until that peer is asked again.

**Register-divergence repair, whole-pull gating, cool-down, and cursor lifetime ([ADR-272](decisions.md)).** When the register detector confirms a missing register fact, a batch repeatedly stops at a hidden physical, the existence check escalates a missing stage, a count repair on a hidden physical falls past replay, or an own-origin replay hits `BeyondHorizon` for the catch-up wait, this member plans a whole-database pull through a one-at-a-time gate. From the first page of a whole-database pull that arrives until no held pull is moving (whether it completes or stalls), the member answers `503 catching_up` and closes open change streams, even if it was serving as `unknown (owed_replay)` or `unknown (no_counting_peer)`; `cluster.divergence_repair = false` does **not** disable these pulls. `/readyz`'s `stalled_pulls` lists them like any other held pull, and deleting `kimmy.catching-up` is overridden as soon as the next page arrives. After a repair's pull fails or is released, this member does not pull from that peer for the same facts again until the cool-down (`cluster.register_repair_cooldown_secs`, default 600, at least `cluster.catch_up_wait_secs`) has passed; the cool-down is a time and runs whether or not the peer is reached, and another peer that holds the facts may be tried sooner. A planned repair pull does not wait to start behind peers this member is still draining for more than one reservation period: the number of listed members times `cluster.sync_interval_secs`, counted from when no other repair pull is running; when that passes and the pull's peer has not had a contact, it takes one of the drain's contacts for one sync tick (a drain gives up at most one contact in each period and goes on at the next tick). Each peer has one stored whole-database cursor carrying its live reasons (wire horizon refusal, planned register record ids, hidden-physical count repair, or an owing replay), and a cursor with no live reason is forgotten automatically on the sync tick; after a restart a pending register repair resumes after a settled contact confirms a candidate, and forgetting a partial pull can leave pages already applied as ordinary held state in page order until their entries arrive. A refusal pull or pending register repair whose peer stays listed and cannot be dialled (and which no other peer can discharge) keeps the member `unknown` with owner work off. Confirming a missing register fact writes a rise-only state-held row per affected origin: a client resuming a change stream on this member with a token issued by another member (or a bare-stamp token) below any state-held row receives `410 resume_token_expired` and must start the stream again. `backup_to` refuses with a retryable error while any parked register event sits at or below this member's witnessed vector (a parked event above the vector backs up and restores normally).

**A write of the member's own held parked.** A member that kept its epoch can read back, from its peers, a write it made and lost, and have to hold it parked: not in effect until a member that can also give it what followed lets it through (a peer whose replay has read behind it and has not refused since), a window that walks its writes from below it, or a whole-database pull. What a peer had already sent behind it is kept in memory and applied once it is let through. While the write is parked, or anything kept behind it is not applied, the member **stays marked and `503`**: no clear rule applies, it does not turn to `unknown` however long it lasts, and the replay stays armed with `kimmy.replay-floor` in place. `/readyz` answers `503` with the marker's `reason`, and `owed_members` while members still owe the replay. The member logs a line every ten minutes, `this member holds a write of its own that is not in effect`, naming the write, what is kept behind it and how its last try ended (`class: local` for a failure on this member, `class: entry` for one on the entry), the members that owe, the stalled pulls, and the override. When no member owes any more and no member that has answered vouches now for having read behind the write (none has, or one that had has refused since), one `WARN` says so, names those that have answered and prints the floor the replay can read from now; if that floor is above the write (retention), it says that only a whole-database pull from a member that holds what followed it can end this. A member that is down leaves the owing set after the dwell, so that `WARN` does come; a member the cluster still **lists** and that cannot be contacted stays owing, so the `WARN` stays silent while the member is held, and `/readyz` names that member. Deleting `kimmy.catching-up` is still the override: see *the operator's clear* for what it does not override.

**Serving as `unknown` because a member owes the replay.** Since 0.45.0 a restored member asks for the replay on the connections its peers open to it as well as on the ones it opens, so a filter that drops only what this member opens no longer leaves it owing (`kimmy_replay_total{via="inbound"}` counts it); the case below is the one where neither direction gets through, or the member's writer is held. A restored member whose peers have answered the replay, but which a member the cluster lists live has not answered within its hold (its cluster port is filtered from this member in both directions, or its writer was held past a round's deadline), serves as `unknown` with `unknown_because: "owed_replay"` and `owed_members: ["<id>"]`, does no owner work, and logs a `WARN` on entry and every ten minutes naming the members and their addresses. Writes this member lost may be on them. While it is still within its hold the `503` names them too (`owed_members` beside `reason`). The options, best first:

0. **Nothing, if the owed member can open a connection to this one.** Since 0.45.0 the restored member asks the replay on the connections its peers open too (`kimmy_replay_total{via="inbound"}` rises, and a `served a page of a peer's replay` `INFO` is on the peer), so a filter that drops only what this member opens no longer leaves it owing. If neither direction works, continue below.
1. **Restore the cluster connection from this member to the owed members.** `/readyz` names them by id, the `WARN` names their addresses, and the five-minute sync-failure `WARN` names the address that fails. Once the link is back, the next tick after membership lists that peer as live again dials it at once, whatever its back-off had reached; a peer that SWIM never marked down, or a cluster that runs without membership, is retried on its back-off, so the next attempt can still be **up to 300 s away** (the back-off cap). The replay then runs; if it finds lost writes the member refuses again (`503`, change streams closed) until it has read them back, then clears. This is the only option that recovers the writes, and only **within `storage.oplog_retention_secs` of when they were made**: past that the member clears without them when the link returns, and one `WARN` (`the replay of this member's own origin can no longer read back writes older than storage.oplog_retention_secs`) says so while a member still owes. The divergence check's count half may still repair lost inserts.
2. **Wait.** There is no time bound, by design: a bound would be a guess at how long a lost write may sit on an unreachable member.
3. **Take the owed member out of the cluster for good.** Once it has been gone from the cluster's live set **continuously for the dwell** (600 s, or `cluster.catch_up_wait_secs` if that is longer), it is treated as having left: a `WARN` says the replay against it is forfeited, naming it, its last address and whether SWIM declared it down or it was simply not reached. The member then clears when a clear rule holds, and **resumes owner work from data that lacks whatever only that member held**. If every other member has answered, the replay settles and `kimmy.replay-floor` is removed, so **the member is not asked when it comes back**. A restart of the owed member, or a network cut, shorter than the dwell changes nothing; that is why the dwell has a floor of 600 s however low the wait is set.
4. **Delete `kimmy.catching-up`.** Owner work resumes at once **from data that may lack the lost writes**: a TTL expiry from a stale copy mints a delete stamped now, which beats a newer update everywhere. **The replay stays armed**, and `kimmy.replay-floor` stays: if an owed member later answers with a loss it has not shown in this run, the member is marked `restored` again, `/readyz` goes to `503` and change streams close, possibly hours after the deletion. **Deleting the marker clears it until a peer shows lost writes it has not shown in this run**, or until the member is marked again for another reason and then clears by a rule, after which a loss shown before marks it again. What is remembered is the highest lost write each peer has shown, so lower ones first shown after the delete do not mark; after a restart any loss shown marks. A `WARN` every ten minutes says the member is unmarked and its replay still owed until then.
5. **Deleting `kimmy.replay-floor`** does not end this run's replay (above).

**Restarting a member that is serving as `unknown (owed)` does not help.** It refuses again (`503`) for `cluster.catch_up_wait_secs`, then serves as `unknown` again, and the dwell of every owed member starts over. Restore the link instead.

**`cluster.expected_members` and a member nobody has seen yet.** For a wait after its first contact a marked member does not clear, or go `unknown (owed)`, while an origin named in its peers' version vectors has not been seen in the run, or while fewer members than `cluster.expected_members` are live, counting itself: on the first tick SWIM may list only the peer that answered, and not the one that holds the lost writes. A member that has never written anything and is not listed yet names itself nowhere, so **set `cluster.expected_members` to the StatefulSet's `replicas`**, as for the mutual clear. A member whose peers' vectors still name a member replaced long ago waits out that window once per start before it can clear by dominance. `expected_members` never adds to the members owed: one member down for maintenance does not hold every restored member as `unknown` for the maintenance.

**The operator's clear.** Delete `kimmy.catching-up` in the member's data directory. It is read every sync tick, live, with no restart. **What it does not override:** a loss a peer shows that it has not shown in this run marks the member again, and so does a whole-database pull that begins or lands a page; a write of the member's own that becomes parked, or that a restart finds parked, marks it; and **a delete made after a parked write's mark failed to reach the disk is undone once**, when the mark is made again. **One state needs this clear:** a restored member can be left `503` with nobody to catch up from, if it parked a write of its own and stopped before it recorded that it had met a peer, or still cannot record it (the `WARN` says so), and at its next start no peer answers. It does not turn to `unknown` and a restart does not clear it. Deleting `kimmy.catching-up` lets it serve; a restart marks it again while the write is parked. The delete is the way back when you know the state is fine: after restoring every member from backups of one cluster, or when a member SWIM has forgotten keeps a mutual clear from finishing. A node id that was seen once and never reachable again (a member wiped a second time during bring-up takes a new identity and leaves its first in every other member's set) blocks the mutual clear until then; the set is capped at 1,024 ids, past which both the mutual clear and the level clear are refused and the `WARN` says so. A node started with clustering off discards the file.

**Kubernetes.** The documented StatefulSet uses `podManagementPolicy: Parallel`, and needs to: with the default `OrderedReady`, pod N+1 is not created until pod N is ready, so a wiped pod-0 that is catching up (not ready, by design) would hold every other pod down with nobody to catch up from. The startup probe is on `/healthz` for the same reason: it passes within seconds of the bind, and one on `/readyz` would keep the liveness and readiness probes off for the whole catch-up and kill a member that is doing what it should. **A roll can pass the wait and then gate**: the deploy job waits for `/v1/version`, and a member that becomes gated after it began serving has already passed that wait, as has a catch-up that outlasts the job's start timeout. Wait for the member to clear; do not run the roll again.

**A limit.** A stale but reachable member together with unreachable others cannot be told apart from a current one locally. If the only peers a member reaches are stale it can clear against them. That is what the wait and the operator's clear are for.

**A limit: the peers that answered are as stale as the member.** In the case above, a peer B that answered the replay "nothing lost" did so because its vector already covers the lost writes' stamps without holding them, and it never pulls them, from the holder or from this member once it has read them back. B is unmarked, reads `none`, serves reads without the lost writes, and does owner work from that copy, its own share and the part of this member's share handed to it while this member is `unknown`: its expiry of a copy a lost update had refreshed beats that update on every member. The `unknown (owed)` state stops the restored member from doing that, not B. The divergence check's count half can see and repair lost **inserts** on its own rotation (deferred while either member is behind and advancing, or catching up); lost **updates** to documents B already holds change no count: the cut digest finds them ([The cut digest](#the-cut-digest)) and, since 0.50.0, its document repair applies the newer row over the held one (and writes a young lost insert); an old lost insert the member holds nothing for, or a document it deleted on purpose, are indistinguishable by stamp and are left to you (the operator rule there).

**A limit: a rollback without `kimmyd restore` is protected only by the replay's proof.** A volume or disk-snapshot revert, or a copy of an old data directory, writes no marker, and keeps the member's epoch (the store holds the epoch row; only `kimmyd restore` and a rewind leave it out, so the next open mints a new one): the member goes on writing under the origin it lost writes in, and no ordinary pull serves them back. The member is marked `restored` only when a member that holds the lost writes answers the replay; while that member is reachable over SWIM and not over the cluster port, the rolled-back member serves and does owner work without them, with a `WARN` every ten minutes that its replay is still owed. **Restore with `kimmyd restore`, never by rolling back a volume.** At its start a writer abandons the stages of its own origin that no binding it holds names, once the replay of its own origin has settled. Its own origin is its node under its current epoch: a stage it made under an earlier epoch is never abandoned, so a start after `kimmyd restore`, a rewind, or a wipe and rejoin, each of which changes the epoch, abandons none of the stages made before it; a volume rollback keeps the epoch, and its start does. A rollback can lose a binding of such a stage, and the replay brings it back only from a member that holds it and answers: a member that answers with nothing settles the replay, and one absent for the dwell no longer owes it. If the only members that hold the binding are away for the dwell, the writer abandons a stage the others serve. **The state this leaves, and what you see of it:** the abandon is final on each member that met it before the binding: the writer, and any member that took the abandon before the binding reached it, such as a member that was behind and pulled the rolled-back writer's stream. When the binding reaches such a member later the stage stays buried there, and the member serves the collection it served before the `$out`, while every member that held the binding below the abandon ignores the abandon and serves the `$out`'s result. The members hold the same facts, so `kimmy_register_findings_total` stays 0 and no repair is planned; what moves is **`kimmy_register_state_differs_total`**, at each contact at which a member of each kind are at one cut, and reads of the name on the members that met the abandon first return the old contents. Remove each of those members and add it back empty, and it serves what the others do.

**What a backup carries, and how a restore writes.** A backup carries the swap's register as well as the collections ([ADR-272](decisions.md)); a store that holds no register event carries none. The restore checks the backup whole before anything is kept, and refuses a damaged or hand-made one by the check's own message: a register row that does not decode, a binding without its stage row, a hidden collection the register does not know, a row above the carried vector, a parked row at or below it or without its entry, and a visible physical that holds a definition at or below its own floor. A restore **writes to a temporary file beside the target and publishes it at the target only after every check has passed**, by a hard link that fails if the target exists (so a restore never overwrites, even one that raced it), and then removes the temporary name: a backup that is cut mid-way, or refused, leaves no file at the target and no temporary file. The data directory must allow a hard link. The sidecar is written after the store is published: if that write fails the store at the target is complete and the restore reports the error, and the next open finds a clean store with no sidecar and writes one, as it does for any store without one. (Earlier builds created the target at the first record, so a stream cut mid-way left a half-written file there; a restore that failed that way needed the file removed by hand before the next try.) A restore runs no settle pass and sets no purge deferral.

### A member that took a snapshot, and what it will not serve

A member that catches up by a **whole-database snapshot** (it was below its peers'
retention horizon, or it joined with nothing) holds the sender's state, and its
version vector then claims coverage of the sender's history. It holds the
documents as entries, but it holds no entries for the schema changes, drops and
deletes inside that span: they are in the state, not in its oplog. A peer that
pulled from it could be served the documents and not the changes beside them, and
would then witness past them and never be served them again ([ADR-224](decisions.md)).

So the member **records a hole**: per origin, the highest stamp a snapshot raised its
servable vector over. A peer whose window would begin below a hole is answered
`BeyondHorizon`, as for retention. That peer asks its other contacts first, in the
same tick (up to two more peers than it would have chosen), and takes the snapshot
from the refusing member only if none of them can serve it, or the others do not
answer within the tick; the wait is at most one tick. With no other peer to ask it
snapshots at once. `kimmy_sync_horizon_state_held_total` counts the refusals, and the
refusing member logs the first to each peer in a minute at `WARN`
(`refused a peer a window across history this member holds only as the state a
snapshot gave it`), which tells it from a retention refusal, whose wire answer is the
same.

**Change streams across a hole** ([ADR-173](decisions.md)'s addendum). A member that holds a hole
cannot send the events inside it: a delete of a document it never held, and every intermediate version,
are not there. A client resuming on it with a token **below** the hole's top (bare or vector) gets
`ResumeTokenExpired` (`410`, code `resume_token_expired`) and must re-list, as for history a member no
longer holds. A client whose token covers the hole resumes as before. The record is one maximum per
origin, so the refusal is conservative; it costs a client one re-list, after a member rejoins by
snapshot.

- **A snapshot carries the index drops too** ([ADR-225](decisions.md)): its page lists the
  sender's index-drop tombstones (one per index dropped within tombstone retention), the
  receiver judges each as a replicated drop (an index created after it is left alone), records
  it, and serves it onward. Before, a member that took a snapshot kept an index the sender had
  dropped: a unique index went on refusing inserts, a TTL index on expiring documents.
- **A snapshot carries a vector configuration turned off too** ([ADR-226](decisions.md)): a
  collection's vector state carries the stamp of its latest change, a page says when it was
  turned off, and the receiver applies the later of its own and the page's. The entries path is
  last-writer-wins on the same stamp, and a `disable` of a configuration already off is stamped
  and logged (a retried disable writes and replicates).
- **A snapshot page's vector configuration is settled like an entry's** ([ADR-227](decisions.md)).
  A member that held a client-supplied (`byo`) vector configuration of one width, whose peer
  turned it off and configured another, used to refuse the page in every round: the snapshot
  never completed, the catching-up marker stayed, and the member refused requests until the
  origin changed back or its store was wiped. A dated page now applies the new width in one
  transaction and the stored vectors of the old width are kept and skipped. A configuration a
  page carries that this build cannot hold is skipped with a warning and counted in
  `kimmy_sync_ddl_refused_total`, so that counter now also rises for a vector configuration in a
  snapshot; resolve it as for an index (reconfigure on the origin).
- **A delete reaches a member through one that never held the document** ([ADR-228](decisions.md)).
  A member that took a snapshot recorded nothing for a document it had never held and that the
  sender had deleted, so a member that took *its* snapshot kept the document. It now records the
  tombstone, and a `Delete` entry that arrives for it afterwards (a scoped repair, a later page,
  an interrupted pull) is appended to its oplog instead of being taken as already applied. Not a
  fix for a member whose pull a completed snapshot's grant already covers: that is the hole above.
  No configuration, wire or disk change; the tombstone is an ordinary one and is collected at
  tombstone retention.
- **One maximum per origin, so it is conservative.** A requester behind the member's
  own prefix of an origin is refused too, though the prefix could be served; it asks
  elsewhere or snapshots.
- **It is kept in the store's `META` table** (`state_held:<node id>`), so a backup
  carries it and `kimmyd restore` keeps it: it cannot be derived again. Nothing else
  changed on disk: no table, no backup tag, no schema version.
- **Swapped names on snapshot pages, and the limit while a member does not yet know of a swap** ([ADR-272](decisions.md)).
  A whole-database snapshot omits bare burials of ids the swap register owns and carries the
  register's events, stage rows, drop facts, and register drop rows paged across the pull; the
  receiver applies the carry in bounded chunks with purges held until the join completes, evaluates
  the register function once, and sweeps any standing physical past the grant's floor. A scoped
  snapshot of a swapped name answers that the name is swapped rather than applying a bare burial.
  **Limit:** a member that does not yet know a name was swapped (it holds no stage or register
  event for the name) still treats a drop or creation of that name on a page as a plain collection
  until the swap's facts reach it. Once those facts arrive (by windows or by a whole-database
  snapshot carrying the register), every member evaluates the same register function over its facts
  and converges; a life created before the member knew of a swap whose stage was created below a
  drop is buried when those facts arrive (lost and reported in `kimmy_register_life_burials_total`).
- **A restored member** whose peers all hold a hole at its own origin cannot be told
  what they hold of it: its replay stays owed and gives up after the catching-up wait
  (the log says which kind of refusal it was).

### A member that yields a class of work

Expiry, webhook delivery and embedding are each owned by one member at a time,
chosen over the members SWIM lists live. SWIM says a member is reachable, not
that it can do the work, so a member with a wedged dispatcher, an expiry task
that fails every pass or a held runtime used to keep its share until someone
restarted it. A member now judges its own heartbeats and **yields** a class it
cannot do to a peer that can ([ADR-213](decisions.md)).

**What it watches.** Each class (`ttl`, `webhooks`, `embeddings`) beats as it
works, and a class is overdue when it has not moved for longer than its phase's
bound: 30 s waiting or working for webhooks and embeddings, 75 s for one
provider attempt, `storage.ttl_interval_secs` plus 60 s for expiry between
passes. A dedicated thread, the evaluator, reads the beats and the runtime's
250 ms stall probe every 5 s. A tick in which the evaluator itself ran late is
**void** and counts as nothing, so a paused process, a debugger or a loaded
host is never read as a fault. Only this member's own failures count: a provider
that hangs or answers 5xx, a webhook endpoint that is down, a missing API key or
a refused address do not make a member yield, and show in
`kimmy_yield_faults_total{kind="remote"}` or `"config"`.

**Reading a state.** `kimmy_owner_class_state{class}` is `ok` (working), `idle`
(owns nothing), `suspect` (one bad item: the member is already not a target) or
`stalled` (half of the last minute was bad; expiry: three passes of five), with
the cause on the `stalled` series: `local`, `runtime` (the runtime stalled) or
`probation` (see below). A `stalled` class yields when a **target** exists: a
live peer with a fresh block that is not catching up, is `ok` or `idle` in that
class, is `responsive` (`kimmy_runtime_responsive`), would own the work and does
not itself yield it. On a yield the
member logs a `WARN` naming the class, the evidence and the targets, and
`kimmy_yielding{class}` reads 1.

**A yield takes effect when every live peer confirms it.** `kimmy_yielding` is
what the member advertises. It keeps owning the class until every live peer has
echoed the block back and its own live set has held still for a lease, so
`kimmy_yield_unconfirmed_peers{class}` above 0 for longer than a lease means a
peer is not confirming: a peer whose replication contacts
fail while SWIM stays up, or a peer whose blocks do not decode. Both members own
the class meanwhile, which is a duplicate and never a gap. The member logs a
`WARN` naming each such peer, but only once it has waited on that peer for a
lease, and then at most once per five minutes: a peer that runs this version
confirms within a sync round or two, so a peer named in it is one that is not
confirming, not one that is slow to. The gauge does not wait; it reads the
peers not yet confirmed at once.

**Why it does not yield.** A stalled class that is not yielding says why in
`kimmy_yield_suppressed{class,reason}` and in a `WARN` once per class per five
minutes, naming each live peer that is not a target and the reason:

- `switched_off`: `KIMMY_OWNERSHIP_YIELD=off` (below).
- `shared_fault`: **the latch.** Two or more members are `stalled` in the class
  with a local cause, so the fault probably follows the data (a replicated bad
  record, a defect on every member) and moving the work moves the fault. No
  member yields it, and any that did withdraws and takes its share back. It
  clears after fewer than two have been stalled for 30 minutes.
- `no_target`: no peer qualifies. Common during a restart of the others, in a
  cluster of one, and while every member is loaded.
- `cap`: yielding would exceed `max(1, ⌊(n−1)/2⌋)` members for the class.

**Taking the class back.** The member reclaims after 120 s of good (or idle)
ticks with a responsive runtime, and owns the class again at once. A class
that yields again within 30 minutes doubles the wait, up to 32 minutes, and the
wait resets after 30 minutes without a yield; it is per process, so a restart
resets it. A member that fails only while it does the work therefore holds the
work for a shrinking share of each cycle. `kimmy_yield_transitions_total` counts
`yield`, `reclaim` and `withdraw`.

**Probation.** A start after `storage_failed` or `task_died` begins with every
class `stalled` (cause `probation`) and yields from its first block, to any peer
that qualifies. A start after `unclean` or `storage_not_closed` does so only
when corroborated: the data directory's free space is below the smaller of 1 GiB
and 5% of the filesystem, or the previous run was shorter than 10 minutes, or
the previous start was itself not clean. The previous start's time and verdict
come from `kimmy.last-start` in the data directory, written when a start reaches
serving; it is advisory, a missing or unreadable file only removes the second
and third corroborations. An ordinary roll, a SIGKILL
after a long run or a restart with space on the disk does not start probation.
A whole cluster restarted after a power loss starts every member in probation and
advertising a yield of every class. The latch counts only stalls with a local
cause, and a probation stall is not one, so it does not hold the yields back:
the cap does. It is `max(1, ⌊(n−1)/2⌋)`, which is one at three members, so once
the members have heard each other the ones beyond the cap in node id order
withdraw and the lowest node id keeps yielding.
No member is a target (every one of them is stalled), so the one still
advertising keeps owning, and nothing is left unowned. It takes the work back
after about 24 quiet ticks, two minutes. `kimmy_yield_probation` reads 1 for a
start that began in probation.

**The off switch.** `KIMMY_OWNERSHIP_YIELD=off`, environment only, keeps this
member from setting its own yield bits. It still judges, advertises its states,
honours its peers' yields and can be a target, and a stalled class shows
`suppressed{reason="switched_off"}`; `kimmy_ownership_yield_enabled` reads 0 and
the start logs it at `INFO`. Unset, empty and `on` leave yielding on, the match ignores
case, surrounding whitespace is ignored, and **any other value refuses the start**, naming the variable, so a typo
cannot leave yielding on. There is no configuration key.

**A wedged writer** ([ADR-220](decisions.md)). One hold of the single writer
that lasts more than **60 seconds** is a wedge, unless its holder is an index
build or an index drop (`index_build`, `index_drop`: their length scales with the
data, and a stuck one is not detected). While it lasts the member says so
(`kimmy_writer_wedged` is 1 and `kimmy_writer_hold_age_seconds` is its age, both
read at the evaluator's last judged tick), it counts the wedge against every class
that owns work and so yields them to a peer by the rules above, no peer hands it
work whatever it owns, and `/v1/topology` lists it `degraded: "writer"`. It
reclaims after the hold ends, by the same R good ticks. Read the `WARN` that names
the holder (`held past the wedge bound`) and the `kimmy_write_lock_held_seconds`
histogram for which holder it was. The bound is not a setting. What to do: a wedge
that does not end is a stuck or very slow disk or a bug in the holder it names, and
the remedy is the one for that, usually a restart.

**`degraded` in `/v1/topology`.** Advisory: writes and owner work on that node may
stall; reads may still be served; prefer a node without it. `"writer"` is the wedge
above and `"runtime"` is a stalled async runtime within the last six judged ticks;
`"writer"` wins when both hold. It is present only on a `live` node, for the
answering node from its own evaluator and for a peer from its last block. **Its
absence is not "healthy":** a peer the answering node holds
no block from, and a member in its first thirty seconds have none. When every node
has it (a disk slow for the whole cluster), a client uses them anyway.

**What it does not do.** A stuck index build or index drop is not detected, and a
writer wedged for under a minute is not a wedge. In a build with the optional in-process embedding model, a first-use
model download that takes more than 75 seconds reads as a local fault and can make
the member yield embeddings; that is accepted, because the member cannot embed
while it downloads. Independent faults on two members of one class look like one shared
fault, so neither yields. A fault that shows only as runtime stalls does not set
the latch, so for a record whose reads hold the workers of whichever member owns
it, the work can move between members, at most one hand-off per back-off.
`/v1/topology` shows, per node, `yielding` and `classState` as the answering
member sees them, and `view` names that member; compare members after a lease,
not a single scrape. The `KIMMY_TEST_` switches listed with the metrics exist
for the tests of this behaviour and are never set in a deployment.

### Metrics

Unauthenticated, like the health endpoints, and deliberately **counts only** —
exposing collection *names* would leak your schema to anything that can reach the
port. The table is grouped by topic rather than in the order `/metrics` emits
the series; every series the endpoint exposes has a row.

| Series | |
|---|---|
| `kimmy_up` | Always 1; presence means the node is serving |
| `kimmy_uptime_seconds` | Since this process started |
| `kimmy_task_retries_total{task}` | Times a supervised background task retried its work in place after a transient failure (one instrument per task on the OTLP bridge, `kimmy.task.retries.<task>`). Every supervised task has a row from the first scrape, at 0. A **rising** count is the node recovering by itself and needs no action; a count that **keeps** rising while that task's work does not progress is a task retrying something permanent — alive, and doing nothing. That is the one case this series cannot tell you on its own. For the embedding worker, the only task that retries, read it beside `kimmy_task_progress_age_seconds{task="embedding_worker"}`, which rises through a retry that never succeeds ([ADR-184](decisions.md), [ADR-187](decisions.md)) |
| `kimmy_task_progress_age_seconds{task}` | Seconds since a background writer last completed its work, computed when the page is read (one instrument per writer on the OTLP bridge, `kimmy.task.progress_age.<task>`). Eight writers have one: `ttl_expiry` (the TTL class beat: each index and each candidate a pass examines, and each turn of its loop; [ADR-213](decisions.md)), `yield_evaluator` (the yield evaluator ticked; a thread, not a task), `replication` (a round with a peer completed and measured the lag), `stall_probe` (the probe woke), `webhook_dispatcher` (a pass read the registry and set the backlog), `embedding_worker` (a flush committed, or an idle turn had nothing waiting), `summary_worker` (a compaction turn or idle tick completed; [ADR-290](decisions.md)), and `drop_purger` (a purge chunk committed, an owed check finished, or an idle turn had nothing queued or owed; held, not climbing, while it waits for the storage writer, [ADR-189](decisions.md)). **Before a writer's first completion it reads the time since the process started, never 0**, so a writer that has never run, one that has died, one that is stuck and one retrying something permanent all read the same way: old. **A writer this node does not run has no row**: `replication` with clustering off, `embedding_worker` or `summary_worker` with the respective worker disabled. The rows are fixed at startup, so the set does not change between scrapes. **Alert on this**, per writer, at the threshold in [the table below](#a-gauge-is-only-as-fresh-as-its-writer), which also says which gauges each age covers ([ADR-187](decisions.md)) |
| `kimmy_runtime_stall_seconds` | Worst delay a 250 ms timer on the async runtime saw since the last scrape, then reset. Tens of milliseconds is normal jitter; whole seconds means a worker thread was blocked — the storage lock or an fsync — and peers may have marked this node down in the meantime. **Alert on this** at 1 s |
| `kimmy_embed_provider_requests_total` | Embedding provider calls answered — documents embedded by the worker and search queries embedded for `vector_search`/`hybrid_search` alike. Compare with the provider's own request count. One call carries many documents ([ADR-095](decisions.md)), so `kimmy_embed_chunks_total` over this is the batch size the worker is achieving; there is no separate batch-size series |
| `kimmy_embed_provider_tokens_total` | Input tokens the provider reported billing for (`usage.prompt_tokens` and equivalents). The number a metered provider's invoice is made of; zero for providers that report none |
| `kimmy_embed_documents_total` | Documents whose vectors this node wrote |
| `kimmy_embed_chunks_total` | Provider inputs embedded — the closest proxy for provider spend. Over `kimmy_embed_provider_requests_total` it is the batch size the worker is achieving |
| `kimmy_embed_deferred_total` | Documents this member holds but does not own the embedding of, held for a later re-check rather than embedded on arrival — including a document written here, whose writer holds it until the owner embeds it |
| `kimmy_embed_skipped_not_owned_total` | Documents this node dropped un-embedded because another node owns embedding for the collection ([Vectors](vectors.md#throughput-and-why-more-nodes-do-not-embed-one-collection-faster)). Each is a duplicate provider call not made: before ownership, every member embedded every document, and on a three-member cluster that was three calls for one |
| `kimmy_embed_skipped_no_shadow_total` | Documents, rescans and backfills the embedding worker skipped because a collection is configured for vectors and its shadow collection, where its vectors are stored, is not on this node ([ADR-178](decisions.md)). **Should read 0.** A configuration can stand without its shadow when it was restored from a snapshot page that did not carry the shadow, or applied from an entry older than a drop of the shadow this node holds; the worker skips such a collection, warns once per scan, and goes on, where it used to stop for good. Configuring the collection again makes the shadow |
| `kimmy_embed_removed_text_not_sent_total` | Embeddings the worker **did not ask the provider for** because the text was made from what a drop of the collection removed ([ADR-231](decisions.md)): a stored document can still show such text until this member's sweep reaches it, and the worker does not send it. Counted per embedding not asked for; the worker also logs one line a collection, the first time in its run. The document gets a vector once what is stored of it is clean. Short rises around a drop are expected. One that goes on names a sweep that has not finished: restart the member |
| `kimmy_vector_source_refusals_total` | Vector chunks this member **refused**, from a client's write or from a peer, because they were made from what a drop of their collection removed ([ADR-231](decisions.md)). A refused write is not an error: the answer's `stored` says what was stored. Expected to rise only around a drop that a writer had not yet heard of |
| `kimmy_vector_client_vectors_removed_total` | Documents whose **client-written** vectors this member **removed** because they were made from what a drop of the collection removed ([ADR-231](decisions.md)). **The document has no vector until its client writes one again**, since the server cannot make it; each is logged at `INFO` with the database, the collection and the `_id`. **Alert on any rise** if you supply vectors yourself, and write those documents' vectors again |
| `kimmy_vector_rows_aside` | Vector records this member **holds aside** ([ADR-287](decisions.md)): records from another member, of a document of merge policy `field`, that name a life of the document this member has not heard of, or that rank below the stored set and name a life it does not. A record aside is not stored or searched; it is kept, with its entry, until it can be judged, and then offered to the vector collection as if it had just arrived. **It is not empty at rest**: where two lives of a document both stand (two upserts' lives do for good), the lower set stays aside, so a non-zero value with nothing wrong is normal. It holds at most one set per list of lives of a document, and only until the winning set goes, a set naming both lives is stored, the lives end, or the collection goes. A value that keeps rising, beyond what such documents account for, can name members that do not exchange with the member that wrote the life. Carried by a whole-database snapshot and by a backup. Also on OTLP as `kimmy.vector.rows_aside`. |
| `kimmy_vector_aside_total{outcome}` | What became of the vector records this member held aside, since start: `held` when one went aside, `stored` when its lives were heard of and the vector collection holds it after the door, `refused` when it was refused and named (a higher set of the same lives was held, it lost to the set stored, or its lives had ended; a refusal is counted `refused` though the door removed a held set first), `collected` when it was removed without being stored: by the retention pass (its collection or parent gone, history by a drop, or its lives never heard of: of a document this member holds no state of, only after it has been aside here longer than the join retention and the clock bound with no pull in flight, judged with the document's other records by the newest arrival among them and removed with them), or by the purge of a dropped collection. Also on OTLP as `kimmy.vector.aside.held`, `.stored`, `.refused` and `.collected`. |
| `kimmy_vector_aside_unreadable_total` | Rows of the vector side ([ADR-287](decisions.md)), a record held aside or a row naming a document that has one, that **did not decode and were skipped**, since start. Counted each time a read skips one, so one damaged row can count many times; each skip is logged at `WARN` with the table it was in. **Expected 0: a non-zero value means a damaged side row was skipped.** Writes, promotion and the retention pass go on around it. The record such a row held is neither stored nor collected by time; a drop of its collection removes it. Check the disk and the member's log, and compare the document's vectors with a peer's. Also on OTLP as `kimmy.vector.aside_unreadable`. |
| `kimmy_embed_failures_total` | Failed provider calls, counting each retry. A call whose endpoint lookup failed counts too, though no request was made: the egress check before the call could not resolve the host, timed out, or was refused for busy lookups. Climbing while `kimmy_embed_documents_total` stays flat is a provider outage |
| `kimmy_embed_provider_errors_total{kind}` | Provider calls that failed before any response, by what failed: `connect` (DNS, the egress check's lookup of the endpoint's host included, TCP, TLS), `timeout`, `reset` (the far side closed an open connection), `other`. Where `kimmy_embed_failures_total` says a call failed, this says at which layer |
| `kimmy_summary_provider_requests_total` | Completed outbound LLM chat-completion calls made by the summary worker ([Summaries](summaries.md), [ADR-290](decisions.md)) |
| `kimmy_summary_provider_input_tokens_total` | Prompt/input tokens reported by the summary LLM provider (`usage.prompt_tokens`) |
| `kimmy_summary_provider_output_tokens_total` | Completion/output tokens reported by the summary LLM provider (`usage.completion_tokens`) |
| `kimmy_summary_updates_total{kind}` | Summary documents committed to `{coll}.__summaries`, by compaction kind: `incremental` or `full` |
| `kimmy_summary_deletes_total` | Summary documents deleted from `{coll}.__summaries` because their source group became empty |
| `kimmy_summary_hierarchical_folds_total` | Invocations of bounded hierarchical tree folding when formatted source inputs exceeded `compaction.max_input_chars` |
| `kimmy_summary_failures_total{class}` | Summary compaction failures classified as `retryable` (transient provider/network/5xx/429) or `permanent` (4xx, missing API key, policy refusal, empty reply, schema validation failure, fold cap exceeded) |
| `kimmy_summary_provider_errors_total{kind}` | Outbound summary provider calls that failed before a response, by transport error kind: `connect`, `timeout`, `reset`, `other` |
| `kimmy_summary_skipped_not_owned_total` | Source oplog entries skipped by the summary worker because another cluster member owns the collection |
| `kimmy_summary_skipped_ungrouped_total` | Source documents skipped because `group_by` was absent, `null`, or not a valid KimmyDB document id |
| `kimmy_summary_rate_limited_total` | Summary compaction attempts delayed by a collection's `compaction.max_calls_per_minute` bucket |
| `kimmy_summary_deferred_partition_total` | Summary compaction batches deferred because this member lacked majority visibility under `summary.require_majority` |
| `kimmy_summary_majority_blocked` | Gauge (`0` or `1`): `1` while outbound summary LLM calls are paused by the majority-visibility spend guard (`visible_live * 2 <= cluster_size`), `0` otherwise. Deployments using DNS or Kubernetes discovery that want cold-boot-alone minority deferral should set `cluster.expected_members` |
| `kimmy_summary_stale_groups` | Gauge: number of groups currently marked `status: "stale"` by this node's summary worker after repeated retryable failures |
| `kimmy_databases`, `kimmy_collections` | Counts, not names |
| `kimmy_storage_bytes` | Size of the database file, `kimmy.redb`. The commit log beside it is `kimmy_commit_log_size_bytes` more |
| `kimmy_storage_blocks_missing` | **1 while the disk had no room to allocate all of the database file.** Every commit is then made durable in that file before it is acknowledged, which is as slow as before 0.74.0, and a write that needs space the disk does not have fails and stops the node ([a full disk](#what-a-shutdown-logs-and-what-a-start-says-about-the-last-one)). It goes back to 0 when the file next grows, or at a restart, once there is room. **Alert on 1.** 0 also on a filesystem that cannot allocate ahead, where nobody can say whether there will be room. On the OTLP bridge, `kimmy.storage.blocks_missing` ([ADR-306](decisions.md)) |
| `kimmy_commit_log_uncovered_bytes` | Bytes of the [commit log](storage.md#the-commit-log) that no durable checkpoint of the database file covers: what a start after a crash would apply. It rises to a few MiB, falls with each checkpoint, and reaches 0 within about ten seconds after the last write. **Alert on a third of `kimmy_commit_log_size_bytes`, sustained**: the disk does not keep up with checkpoints, and [writes will wait for it](#how-writes-wait-for-checkpoints). On the OTLP bridge, `kimmy.commit_log.uncovered_bytes` ([ADR-305](decisions.md)) |
| `kimmy_commit_log_size_bytes` | Size of the commit log's ring of files, `kimmy.wal/`: 268,435,456 (256 MiB), allocated once and the same for every node. On the OTLP bridge, `kimmy.commit_log.size_bytes` |
| `kimmy_commit_log_applied_at_start` | Commits that only the commit log had when this process opened the store, and that it applied. 0 after a clean stop. Above 0 the run before was killed, crashed or did not get to its last checkpoint, and nothing acknowledged was lost by it. On the OTLP bridge, `kimmy.commit_log.applied_at_start` |
| `kimmy_commit_log_direct_writes` | 1 when appends go to the disk past the page cache, 0 when the filesystem refuses that and each append is a write followed by `fdatasync`. Either is as durable; decided once, at the start. Look here when one member's appends are slower than the others'. On the OTLP bridge, `kimmy.commit_log.direct_writes` |
| `kimmy_commit_log_append_seconds` | Histogram of how long one append to the commit log took until the disk had it: **the disk's part of a write's latency**. Buckets run from 100 µs to 1 s. Its count is the appends that succeeded; a commit that is not in the log ([which ones](storage.md#the-commit-log)) is not in it. On the OTLP bridge its sum is `kimmy.commit_log.append_seconds` and its count `kimmy.commit_log.appends` |
| `kimmy_commit_log_wait_seconds_total{cause}` | Seconds that writes took for the commit log or a checkpoint beyond their own append. **`crowded`**: a transaction let time pass before it took the writer, because the disk was behind with what was committed. **`barrier`**: an index drop, or the index build of a collection of more than 10,000 documents, had the disk take what was committed so far, before it took the writer. **`no_room`**: commits made durable in the database file instead, because the log was full or `kimmy_storage_blocks_missing` is 1. **`memory`**: a write to the database file waited because as much was held in memory for it as may be. Purges, retention and peers' entries wait and are counted like clients' writes. **Alert on `crowded`, `no_room` and `memory` rising**: the disk does not keep up with what is written. When and how long each waits is in [Capacity](#how-writes-wait-for-checkpoints). On the OTLP bridge, `kimmy.commit_log.wait_seconds.<cause>` |
| `kimmy_checkpoint_seconds` | Histogram of how long a checkpoint took, from its commit until the database file held it durably. Buckets run from 5 ms to 60 s. No client waits for one, so a long one alone is no problem; read it beside `kimmy_commit_log_uncovered_bytes`, which says whether they keep up. Its count is the checkpoints made; the last one of a stop, made while the store closes, is not in it. On the OTLP bridge its sum is `kimmy.checkpoint_seconds` and its count `kimmy.checkpoints` |
| `kimmy_checkpoint_failures_total` | Checkpoints that failed. A storage error [stops the process](#what-a-shutdown-logs-and-what-a-start-says-about-the-last-one), so a node that serves reads 0, and a scrape that catches a 1 is the last one: **alert on the exit, status 70**, not on this. On the OTLP bridge, `kimmy.checkpoint.failures` |
| `kimmy_checkpoint_held_bytes` | Bytes of the database file held in memory until a checkpoint is durable: 256 MiB at most, and [less with less than 2 GiB of memory](#how-writes-wait-for-checkpoints). It is part of `kimmy_process_resident_bytes` and is not in `storage.cache_bytes` ([Capacity](#capacity)). On the OTLP bridge, `kimmy.checkpoint.held_bytes` |
| `kimmy_store_repairs_total{rolled_back}` | What this process had to repair when it opened a store that had not been closed: `rolled_back="false"` kept every commit, and applied from the commit log those that only the log had (`kimmy_commit_log_applied_at_start`); `rolled_back="true"` found a last commit that was not whole and left it out. That is the commit the stop interrupted, which nobody was told had succeeded, or damage to the newest one; the two look the same. At most one per process, so each reads 0 or 1, and **every start after a kill or a crash reads 1 on the first**, also when nothing had to be applied. The start logs the repair of the database file at `WARN`, with a `rolled_back` of its own, and a frame that was left out in a line of its own. **After a clean shutdown either means the store is damaged**: stop the member and run [`kimmyd check-store`](#checking-a-store) ([ADR-204](decisions.md), [ADR-305](decisions.md)) |
| `kimmy_oplog_entries` | Entries in the oplog now, read from the count the table keeps, so a scrape costs nothing however many. What a start that walks the oplog reads; see [Capacity](#capacity) for when one does and what it costs |
| `kimmy_epoch_origins` | Gauge. Origins (node and epoch) in this member's own version vector, counted at the scrape. One per node and epoch that has written, so a restore adds one: the restored member writes under a new epoch. A count that keeps growing on a cluster that is not being restored is worth a look. See [ADR-273](decisions.md#adr-273--an-origin-is-a-node-and-an-epoch-and-a-stamp-carries-both). OTLP: `kimmy.epoch_origins`, unit `{origin}` |
| `kimmy_oplog_verified_entries` | Oplog entries read by the walk that last verified the version vector, at a start or a rewind. It describes that walk, not the oplog now. **0 means no record: the next start walks** |
| `kimmy_oplog_verified_logical_bytes` | Key and value bytes that walk read: **logical bytes, not bytes of the file**, which redb's pages and free space make larger. The figure to divide a cold start's time by. 0 with no record |
| `kimmy_oplog_verified_walk_seconds` | How long that walk took, warm or cold as it happened to be. 0 with no record |
| `kimmy_storage_cache_max_bytes` | How large the page cache may grow: the size this store was opened with, `storage.cache_bytes` or [what is derived](#the-two-caches) where that is unset. Unlike the three below, every `kimmyd` has it. OTLP: `kimmy.storage.cache.max_bytes`, unit `By` |
| `kimmy_storage_cache_bytes` | **Only in a build with the `storage-cache-metrics` feature** ([the page cache's statistics](#the-page-caches-statistics)); absent otherwise. Bytes the storage engine's page cache holds now, from redb's own count: the **read cache and the write buffer together**, filled by reads **and by commits**. Bounded by `storage.cache_bytes`, but **softly**: it can briefly exceed the bound, and can count a page twice after a non-durable commit. Never released on a timer, so it climbs to the busiest period's working set and stays there. **Read it against `storage.cache_bytes` and `kimmy_process_resident_bytes`.** A step in resident memory **matched** by a step here is the cache filling, which is bounded and expected. **A rise in resident memory with this gauge flat is outside redb's page cache**: the rest of the heap — vector graphs, which `kimmy_vector_index_cache_bytes` estimates; requests in flight; memory the allocator keeps after a burst; evicted pages still held by an open reader. **The cache is heap too**, not a mapping of the file, so the kernel's anonymous and file-backed split cannot separate the two; this gauge can |
| `kimmy_storage_cache_evictions_total` | **Only in a build with the `storage-cache-metrics` feature** ([the page cache's statistics](#the-page-caches-statistics)); absent otherwise. Pages the page cache gave up, since the database was opened: **read-cache pages dropped to make room**, and **write-buffer pages written out early** once a transaction's writes pass half of `storage.cache_bytes`. Rising with reads while `kimmy_storage_cache_bytes` sits at the bound means the working set is larger than the cache, so reads that miss go to the file: the miss count below shows it, and so does `kimmy_write_lock_held_component_seconds_total{component="read"}` for the reads made under the writer. Rising with one large bulk write is the write buffer spilling |
| `kimmy_storage_cache_reads_total{result}` | **Only in a build with the `storage-cache-metrics` feature** ([the page cache's statistics](#the-page-caches-statistics)); absent otherwise. Page reads served from the cache (**`hit`**) or from the file (**`miss`**), since the database was opened. `rate(…{result="miss"}) / rate(…)` is the miss ratio: near 0 once a working set that fits is warm, and the first number to read when `storage.cache_bytes` is being sized |
| `kimmy_vector_index_cache_max_bytes` | The bound of the gauge below as the cache has it: `vector.index_cache.max_bytes`, or [what is derived](#the-two-caches) where that is unset; 0 where the bound is lifted. OTLP: `kimmy.vector.index_cache.max_bytes`, unit `By` |
| `kimmy_vector_index_cache_bytes` | Estimated bytes of HNSW graphs and packed vectors held in memory, those being read or packed by a search among them — the figure `vector.index_cache.max_bytes` bounds, by the same estimate. The graph just being built is not in it. Pinned at the bound while vector searches are slow is eviction churn: collections are rebuilding graphs on each other's behalf, and the bound wants raising |
| `kimmy_vector_graphs_stale` | HNSW graphs served while they are rebuilt (ADR-245): adopted from a snapshot that was behind the store, or from one a previous process saved and a builder has not yet judged. At the first start of 0.52.0 it rises to the vector collections a member has searched and falls as their rebuilds land, one at a time by default (`vector.index_cache.build_concurrency`). It counts only graphs resident: a collection with no graph, and an adopted graph evicted while its rebuild waits, are in `kimmy_vector_graph_builds_pending`. One that does not fall is a builder that cannot keep up |
| `kimmy_vector_graph_builds_pending` | HNSW builds queued or running, one per collection (ADR-245), whether or not the collection has a graph meanwhile: what `kimmy_vector_graphs_stale` counts, and also a collection with no graph at all, whose searches are exact scans until its build lands, and an adopted graph the budget evicted while its rebuild waited. After a roll, the next member is rolled once this and `kimmy_vector_graphs_stale` both read 0 |
| `kimmy_vector_graph_unreached_sample` | The highest score among the HNSW graphs this process built and holds: of the 128 stored vectors each build asks to find themselves, how many did not at the build check's search effort (ADR-241). 8 or more is also logged at `WARN`, naming the collection. Every vector is linked into the graph, so a high score is a collection that is hard to search approximately, which recall pays for, not one that lost data; a graph loaded from a snapshot counts 0 |
| `kimmy_process_resident_bytes` | Resident memory of the whole process as the kernel reports it (`VmRSS` from `/proc/self/status`) — the figure a container memory limit is enforced against, which neither `kimmy_storage_bytes` (a file size) nor `kimmy_vector_index_cache_bytes` (an estimate of one part of the heap) is. It holds `storage.cache_bytes`, the graphs, every request in flight and whatever heap the allocator keeps for reuse after a burst, so it does not follow the two byte gauges down; [Capacity](#capacity) says what to expect and what to do. **Alert on this** against the container's limit — at 80% of it, and on a reading still climbing while `kimmy_requests_total` is flat. 0 where there is no `/proc` ([ADR-147](decisions.md)) |
| `kimmy_process_resident_peak_bytes` | The most the process has had resident at any moment since it started (`VmHWM`) — what a limit was reached *by*, readable after the current figure has come back down. It is the most this process has seen, including between the kernel's own updates of `VmHWM`, which can read lower than an earlier `VmRSS`. Never falls within one process life; a restart resets it. 0 where there is no `/proc` |
| `kimmy_requests_total` | HTTP requests handled |
| `kimmy_responses_total{class}` | `2xx`, `4xx`, `5xx` |
| `kimmy_api_refused_total{code}` | API refusals this member answered to a client, by code: **`stage_collection`** (`400`: a schema change addressed to a name that carries the reserved mark `.__stg.`, [ADR-272](decisions.md)), **`swap_in_progress`** (`503`, retry: a write or a vector change to a name whose replacing `$out` is in flight on this member, or a `$out`/`$merge` whose request found a collection it read replaced before it wrote; 0 on a member that has run none) and **`clock_ahead`** (`503`, retry on another member: a schema change refused because this member's own stamps would be refused by the rest of the cluster, see `kimmy_clock_hlc_lead_seconds`). Counted where the answer leaves this member, over HTTP and over MCP alike, so a refusal that was built and never answered is not counted, and one answered over MCP is counted once, not again as the HTTP `200` that carries it. **Always three series, each `0` until it moves; no `other`.** Every other refusal is counted only in `kimmy_responses_total` and writes no line. This member's own count: not part of any state, and not replicated. |
| `kimmy_authz_denied_total` | Refused by RBAC |
| `kimmy_auth_failures_total` | Rejected credentials and tokens |
| `kimmy_rate_limited_total` | Refused by a rate limit — the login limiters and the per-principal one together |
| `kimmy_rate_limited_principal_total` | The part of that total refused by `server.rate_limit.per_principal`; the difference is the login limiters. Zero until the limit is set. A legitimate client appearing here is the measurement the number was waiting for ([ADR-099](decisions.md)) |
| `kimmy_unique_violations` | Constraints broken by merging replicated writes |
| `kimmy_loss_records_refused_total{reason}` | Loss records this member did not keep, by `reason`: `cap` (refused on arrival: the document already held its `K` greater records), `evicted` (a held record a newer one displaced), `floor` and `horizon` (a single record older than the collection's floor or the state's horizon), `oversize` (a value over the collection's cut, never re-cut) and `invalid`. **Each count is an event on this member, not a count of distinct records**: a record refused again by another route counts again. Records that age out of a state with the retention window are not refusals and are not counted. A counter per member, in no state and not replicated; every reason has its sample, at zero, from the start. A rate of `cap` and `evicted` says a document's losses are being capped: raise `storage.loss_records_per_document` for collections created afterwards |
| `kimmy_conflicts_resolved_total{kind}` | `conflictResolved` events this member has made, by `kind` (`clash`, `deleteWon`, `insertLost`, `typeClash`, `arrayClash`; `retiredWriter` is reserved and stays 0): one for each loss record that entered this member's state and that it reported, the same records its change streams send as [`conflictResolved`](change-streams.md#conflictresolved). **Each count is an event on this member**: two members count one lost write separately, a write that carries a second kind counts again, and a record that re-enters after a rewind counts again. A record older than the retention time by this member's clock is in the state but is not reported and not counted, a record refused by the cap on arrival is neither, and a rewind reports none. Counted when the transaction that stores the record's entry commits, so a write that rolled back adds nothing. A counter per member, in no state and not replicated; every kind has its sample, at zero, from the start |
| `kimmy_fsyncs` | Times the disk was asked to make something durable, whether or not that took an `fsync` call: one append to the [commit log](storage.md#the-commit-log) for each commit, or one durable commit of the database file for a commit that is not in the log, and **one for each checkpoint**. Under `coalesced`, writes that waited together share a commit, and so count one between them. So it is `kimmy_commits` − `kimmy_commits_grouped_total` + the checkpoints. (Until 0.73.1 there were no checkpoints, and it equalled `kimmy_commits` under `durable`) |
| `kimmy_commits_grouped_total` | Writes made durable by the one append of a commit they shared, rather than one of their own: a commit that ten writes shared adds nine. Zero under `durable` ([Storage](storage.md#durability-classes)) |
| `kimmy_commits` | Writes committed, each durable before it was acknowledged; writes that shared a commit under `coalesced` count one each. redb has a single writer and every commit is a durable write to the commit log, so this over `kimmy_requests_total` is what a write *costs* — a client-visible write that takes two commits costs twice one that takes one, and no latency figure tells you which is happening. This is the number that explained the daemon-versus-engine write gap; see [Benchmarks](benchmarks.md). On a replica a sync batch is one commit per run of document entries, not one per document (ADR-119), so a replica's commit rate is not its document rate — `applied` on the `cluster.sync` span is. End to end, a replicated batch costs a member one commit per run plus one embedding-worker position checkpoint per second while entries are arriving (ADR-125); before ADR-125 the worker checkpointed once per entry, on every member, and a replica's commit rate *was* its document rate — a 1,000-document bulk that converged in 3–5 s was followed by about 75 s of committing at ~18/s on every member |
| `kimmy_write_lock_wait_seconds` | Histogram of how long each write transaction waited for the single writer before it could begin — the part of a write's latency that is *not* its own work, which `kimmy_request_duration_seconds` folds in. A bulk, a repair or a retention pass holding the writer shows here on every other write ([ADR-151](decisions.md)). It includes the time that a transaction waits for the disk before it asks for the writer, where the disk is slower than the writers (`kimmy_commit_log_wait_seconds_total`, [`crowded` and `barrier`](#how-writes-wait-for-checkpoints)): then this rises on every write and `kimmy_write_lock_held_seconds` does not. **Alert on the `5`-second bucket falling behind `+Inf`**: writes are waiting longer than any single transaction should hold the writer, and the `WARN` logged when the holder lets go names it, as does `kimmy_write_lock_held_seconds` below |
| `kimmy_write_lock_wait_timeouts_total` | Writes refused with `503 timeout` because they did not get the writer within `server.request_timeout_secs`. Nothing was written and the client was told to retry. **The `WARN` logged for each, `a write gave up waiting for the single writer`, says why in its field `room`.** `room=true`: another transaction held the writer for the rest of the time the request had, and the histogram above says by how much; a part of that time can have been a `crowded` wait for the disk. `room=false`: the disk was too far behind with earlier writes ([How writes wait](#how-writes-wait-for-checkpoints)), and not that another transaction held the writer |
| `kimmy_write_lock_held_seconds_max` | The longest any one transaction has held the writer since start. Every other write on the node waited behind it. A value above a few seconds on a member with no bulk traffic is a background pass that walked more than it should have. One number about one moment, and it names nothing: the histogram below is what says which path to go and look at |
| `kimmy_write_lock_held_seconds{holder}` | Histogram of how long each transaction *held* the single writer, by what held it. The cause `kimmy_write_lock_wait_seconds` is the effect of: every other write on the node queues behind the hold, and until this existed nothing on the page could say which of the fourteen holders it was queueing behind. The holders are `write` (one document from a client), `bulk` (a bulk insert, a chunk of a multi-document update, a scoped batch), `ddl` (a schema change that writes metadata alone), `index_build` (an index creation, which files every document of the collection in the transaction that creates it), `index_drop` (an index drop, which removes every entry of the index in the one transaction that drops it, so it scales with the index), `drop` (the destructive half of a collection's drop: one chunk of its purge. The burial that precedes a collection's purge writes metadata alone and is `ddl`; the chunks a creation or a restart's sweep runs to finish an earlier drop are `drop`, because the label names the work and not who asked for it), `replication` (applying a peer's entries), `repair` (a page of a peer's snapshot), `retention` (the pass removing what its scans found, never the scans), `expiry` (a TTL index's delete), `embedding` (the worker writing vectors or checkpointing its position), `durability` (a checkpoint of the database file, while what has changed is copied in memory and not while it is written), `rewind` (a point-in-time rewind, which runs only under `kimmyd restore --until` in a process that serves no metrics, so it reads 0 here), and `violations` (the short write that records what a scan of the oplog found, while the unique-violations table is being completed: [ADR-200](decisions.md); never the scan, which is a read). A holder is what the transaction *does*, not who asked for it, so a collection drop is `drop` whether a client issued it or a peer's entry carried it. **Alert on the `5`-second bucket falling behind `+Inf` for any holder**: that is the same threshold as the `WARN` logged when the holder lets go, so every hold counted there has a log line naming the same holder. Read `_sum` by holder for the other question — which holder is spending the writer's time when no single hold is long enough to warn ([ADR-159](decisions.md)) |
| `kimmy_write_lock_held_component_seconds_total{holder,component}` | Seconds the holds above spent, split by **what the holding thread was doing** ([ADR-176](decisions.md)). The five components add up to `kimmy_write_lock_held_seconds_sum` for the same holder. **`read`**: inside the database file's page reads — pages the engine's cache (`storage.cache_bytes`) did not hold — and its reads of the file's size, which the storage engine makes when it opens the database and, since redb 4.3, once before each time it grows the file, so a hold that grows the file shows a size read under `read` beside the growth under `write`. **`write`**: inside its page writes, and growing the file. A commit that is in the commit log writes no page of the database file: the pages it changed stay in memory, and the next checkpoint hands them over under `holder="durability"`, once for all the commits that changed them. **`sync`**: inside what makes a commit durable, its append to the commit log, or for a commit that is not in the log the sync of the database file (each of the three includes the meter's own clock reads around the call, a few hundred nanoseconds). The sync of a checkpoint is made after the writer is let go, so it is in no hold; `kimmy_checkpoint_seconds` has it. **`cpu`**: on the CPU outside those calls — B-tree work over cached pages, encoding, index keys, the live-count bookkeeping. **`off_cpu`**: the rest — off the CPU outside any file call, which is the scheduler not running the holder, or the holder waiting on a lock inside the storage engine that concurrent readers also take. **How to read it when throughput or the hold moves**: compare each component's `rate(...)` divided by `rate(kimmy_write_lock_held_seconds_count)` across the two periods, and the one whose per-hold share moved is the cause: `read` is store size against cache, `sync` or `write` is the disk, `cpu` is the work itself, `off_cpu` is contention. **A bigger store and a slower release both predict a longer hold**: only the byte counters per hold from `kimmy_write_lock_held_io_bytes_total`, compared across stores of different sizes, separate the two, so a comparison across a release that also grew the store cannot. Write bytes per hold are the less confounded, because read bytes also move with how warm the cache is. **`off_cpu` is a residual, and that matters**: anything inside the hold that no other component captures lands there, so a measurement failure and genuine contention look identical in it. Before reading a rise in `off_cpu` as contention, check it exceeds the growth of `kimmy_write_lock_held_write_estimated_seconds_total` for the same holder, which bounds how much of it the CPU sampling could have misattributed. That is the only error it bounds: a cost inside the hold that nothing measures still lands in `off_cpu` whole. **Read `off_cpu` only from a release build.** An unoptimised build spends real time off the CPU with nothing contending — measured at 430–580 ms of a 1.3–1.5 s uncontended bulk on macOS, against 0–6 ms from a release build of the same code — so a local debugging session shows contention that is not there. `cpu` and `off_cpu` leave out any hold counted in `kimmy_write_lock_held_cpu_unmeasured_total`. On the OTLP bridge, one instrument per holder and component: `kimmy.write_lock.held_component.<holder>.<component>` |
| `kimmy_write_lock_held_phase_seconds_total{holder,phase}` | Seconds the holds spent, split by **where in the transaction** ([ADR-176](decisions.md)); the three add up to `kimmy_write_lock_held_seconds_sum`. **`work`**: from taking the writer to asking to commit — the path's own reads and writes; the whole of a hold that aborted. **`counts`**: writing the collections' live document counts and their mark, once per transaction ([ADR-174](decisions.md)). **`commit`**: the append to the commit log and the storage engine's commit, to letting go. Read beside the components above: a `sync` that grew with the `commit` says the disk got slower, while `counts` growing says the bookkeeping did. On the OTLP bridge, `kimmy.write_lock.held_phase.<holder>.<phase>` |
| `kimmy_write_lock_held_io_bytes_total{holder,io}` | Bytes the holds read from (`io="read"`) and wrote to (`io="write"`) the database file ([ADR-176](decisions.md)); what is appended to the commit log is not in it. Beside the `read` and `write` components: more bytes in more seconds is more pages, and the same bytes in more seconds is each page slower — a busier disk rather than more work. Write seconds also include growing the file, which adds no bytes, so a hold that grows the file shows slightly more write seconds per byte for that reason (about 1% of a bulk's `write`). On the OTLP bridge, `kimmy.write_lock.held_io_bytes.<holder>.read` and `.write` |
| `kimmy_write_lock_held_write_estimated_seconds_total{holder}` | Seconds of page writes whose CPU time was **estimated** rather than read ([ADR-176](decisions.md)). Reading a thread's CPU clock costs a system call on Linux, so the first 32 page writes of a hold are measured exactly and past that one in 32 is, and the rest are credited the sampled writes' ratio of CPU to wall time. If the unsampled writes blocked while the sampled ones did not, `cpu` reads low and `off_cpu` high; the other way round, the reverse. This series is the most the sampling can have moved between them. It bounds nothing else: a cost that no component measures is not in it. 0 for holds of 32 page writes or fewer, which includes a single-document insert. On the OTLP bridge, `kimmy.write_lock.held_write_estimated.<holder>` |
| `kimmy_write_lock_held_overcounted_total{holder}` | Holds whose independently measured components came to more than the hold itself, past the clocks' tolerance of 1 ms plus 1% of the hold: something was counted twice ([ADR-176](decisions.md)). **Should read 0**, and a rise is a defect in the measurement, not in the database. It cannot see the opposite failure, a cost no component captured, which lands in `off_cpu` instead. On the OTLP bridge, `kimmy.write_lock.held_overcounted.<holder>` |
| `kimmy_write_lock_held_cpu_unmeasured_total` | Holds, of any holder, whose thread CPU time could not be read, so they are in `read`, `write` and `sync` but not in `cpu` or `off_cpu` ([ADR-176](decisions.md)). 0 on Linux and macOS, which have a per-thread CPU clock; on any other platform it rises with every hold, and the two components are not recorded rather than recorded as zero. On the OTLP bridge, `kimmy.write_lock.held_cpu_unmeasured` |
| `kimmy_backups_total` | Backups served |
| `kimmy_backup_duration_seconds` | Histogram of how long each backup took to produce: the walk of the whole store and its spill to disk, before any of it was sent. Buckets run from 1 s to 3,600 s. It follows the store's size and whether the database file is in page cache, so a backup several times slower than the last one on the same store is usually a cold cache rather than a fault. Its count is `kimmy_backups_total`; on the OTLP bridge its sum is `kimmy.backup.duration_seconds` ([ADR-170](decisions.md)) |
| `kimmy_ttl_expired_total` | Documents deleted by a TTL index. Summed across members it counts one delete per expired document once membership and the members' blocks have settled. **More than one holder may delete the same expired document**, and the deletes converge ([ADR-201](decisions.md)): for about one sync interval after a TTL index is created (each holder counts only itself until the others' blocks arrive); for as long as a member's sync contacts fail while SWIM keeps it up (its peers' blocks go stale on it, and it counts only itself); and, permanently, for every collection past the 256 a member's block lists, which each holder owns. The last two show in `kimmy_ttl_collections` below |
| `kimmy_ttl_skipped_total` | Expiry candidates the pass declined because the document was refreshed between the scan and the delete — a session heartbeat landing while the pass ran ([TTL indexes](indexes.md#ttl-indexes--expiring-documents)) |
| `kimmy_ttl_skipped_filter_total` | Expiry candidates a TTL index held that its partial filter, read as `find` reads it, did not select when the delete re-read the document — so they were **not** deleted ([ADR-181](decisions.md)). Two causes: a document moved out of the filter while the pass ran, and a document the index held that the filter never selected. The second was a defect in partial-index membership, which compared across type brackets, so `{size: {$gt: 5}}` held strings, documents and booleans and expiry deleted them. That is fixed, and every partial index was rebuilt on the first start of the release carrying [ADR-183](decisions.md), so **on a migrated database only the first cause is left and this should read near zero**. A rate above that on such a database is a genuine race, not the old defect; a rate that stays high is worth reporting. Kept apart from `kimmy_ttl_skipped_total` so that fall can be seen |
| `kimmy_index_unkeyed_total` | Documents stored under an index that could not key them — arrays at two of a compound index's paths, or more than 1,000 keys for one document — and are rechecked on every scan of that index instead ([Indexes](indexes.md#documents-an-index-cannot-key)). Replicated writes, the backfill of a replicated, restored or repaired definition, and a rewind that puts a document back count here; a local write is refused instead and counts in `kimmy_index_unkeyed_refusals_total`. Each filing is logged at warning naming the database, collection, index and document id. Rising steadily is a schema the index does not fit: reshape the documents, or split the index. The standing number per index is `unkeyed` on the index listing, which a collection's owner can read without this endpoint ([ADR-139](decisions.md)). A `Decimal128` at an indexed path was a third reason through 0.50.x; since 0.51.0 it has an exact key. **`kimmy_index_undecidable_total` is gone since 0.51.0** (and its OTLP instrument `kimmy.index.undecidable`): it counted the documents a partial index held because its filter could not decide them, a `Decimal128` at a filtered path, and a partial filter now decides a `Decimal128` by its exact value ([ADR-238](decisions.md)). Remove any dashboard or alert built on it |
| `kimmy_index_unkeyed_refusals_total` | Local writes and local `createIndex` calls this member refused with `400` because an index on it could not key the document, unique indexes included: arrays at two of a compound index's paths, or more than 1,000 keys for one document ([Indexes](indexes.md#documents-an-index-cannot-key)). A rise is a client sending a shape the index cannot hold. A replicated write is never refused and counts in `kimmy_index_unkeyed_total`, so a document that reaches an index by replication moves that counter and this one stays. On the OTLP bridge, `kimmy.index.unkeyed_refusals` ([ADR-258](decisions.md)) |
| `kimmy_webhook_deliveries_total{outcome}` | Webhook delivery attempts, `delivered` or `failed` |
| `kimmy_webhook_events_total` | Change events pushed to endpoints |
| `kimmy_webhook_dead_lettered_total` | Change events written to a `deadLetterCollection` after reaching `maxAttempts` consecutive delivery failures. Unlabelled total for the member (`/metrics` is unauthenticated and names no subscription or collection). On the OTLP bridge, `kimmy.webhook.dead_lettered` |
| `kimmy_webhook_dropped_total` | Change events dropped after reaching `maxAttempts` consecutive delivery failures with no `deadLetterCollection` (each drop is also logged at `WARN` with full event and error metadata). On the OTLP bridge, `kimmy.webhook.dropped` |
| `kimmy_webhook_subscriptions{state}` | Registered subscriptions, counted from this node's registry when the page is read: `active` or `unreadable`. No subscription is stopped (one behind retention has its receiver told to read again, `EventsNotRetained`, [Webhooks](webhooks.md)), so there is no other state. A record the dispatcher cannot load (one missing a field) is counted as `active`: it is registered, even though nothing delivers it. A record that does not decode at all is counted as `unreadable`, and should read 0: above 0, a record in the registry is damaged and nothing delivers it, and the rest of the page still reads. If the registry itself cannot be read, the scrape fails rather than reporting 0 ([ADR-187](decisions.md)) |
| `kimmy_webhook_subscriptions_stalled{cause}` | Subscriptions this node delivers whose events are held up now, counted when the page is read, from what the listing shows. `waiting`: the node lacks a write the receiver was shown and sends nothing until it holds it (`waitingOn` names the nodes). That wait has no time limit, and a waiting subscription adds nothing to `kimmy_webhook_backlog_seconds`, so this is the series that shows it. A node that has just taken a subscription over can wait for a sync round in ordinary running, so alert where `waiting` stays above 0 for longer than a few `cluster.sync_interval_secs`. If the node waited for is gone for good: remove the subscription, have the receiver forget its token, register again and read the collection. `unreachable`: the endpoint did not take the last delivery, which is tried again under backoff (`unreachable` says why). A `412` that names a token of another subscription, or one that cannot be read, is not counted here and is not in the listing, since the endpoint answered. It is a failed delivery all the same: it shows in `kimmy_webhook_deliveries_total{outcome="failed"}` and in the backlog, and the node logs it once for each subscription. A receiver that was registered again and still holds its old token answers so to every delivery, until it forgets that token. A subscription can be both `waiting` and `unreachable`, and then counts in both, so do not add the two causes. Each subscription is counted by the node that delivers it, so take the sum across nodes. Every one is also `active` above. One that is removed is not counted from the next read on; one whose delivery has moved to another node leaves this node's count at its next dispatcher pass. Kept in memory: a restarted node counts again from its first passes ([Webhooks](webhooks.md#in-a-cluster)) |
| `kimmy_webhook_backlog_seconds` | Age of the oldest undelivered event across the subscriptions this node owns, as of the dispatcher's last pass. Climbing means an endpoint this node delivers to is not taking events, and how long it has not been. Read it only while `kimmy_task_progress_age_seconds{task="webhook_dispatcher"}` is fresh |
| `kimmy_durable_cursor_lag_seconds` | Maximum lag in seconds across active (non-invalidated) durable cursors on this member, to the millisecond: age of the oldest undelivered entry behind any durable cursor, bounded per scrape (at most 256 cursors and a 4,096-row / 25 ms oplog scan budget). Reads 0 when no durable cursors exist or all are caught up |
| `kimmy_cluster_members` | Peers SWIM currently considers alive, counted from the member set when the page is read; 0 with clustering off. A formed three-node cluster reads 2 on every node ([ADR-187](decisions.md)) |
| `kimmy_replication_lag_seconds` | How far **behind in time** this node is: seconds since the newest entry it has applied from an origin a peer holds newer entries of, worst peer ([ADR-122](decisions.md)), to the millisecond since [ADR-175](decisions.md) — it was whole seconds, rounded down, before. **It reads 0 while entries are waiting, and that is by design; do not read 0 as "every replica holds every write".** It is computed when it is read, from this node's position now against the vector each peer advertised at the start of its last round with this node, whether that round succeeded or not (ADR-175's addendum of 2026-09-27, in [ADR-194](decisions.md)). Data is not pushed to replicas (only schema changes are, [ADR-143](decisions.md)); it waits for the next tick, up to `cluster.sync_interval_secs`. So a pull that reached what the peer had when it was asked reads 0, and everything the peer wrote after that waits for the next tick with the gauge still at 0. **Non-zero means more than that**: a peer advertised entries this node has not reached, because a tick ended with a pull still truncated, a backlog deeper than the tick could drain, or because the rounds with that peer fail. `kimmy_sync_entry_wait_seconds` below is what shows the wait the gauge reads 0 through. Between rounds it grows with the clock, since the entries it counts get older, and it clears the moment they arrive, by any route, a third member included. **Alert on this**: 0 is the caught-up steady state, and it climbing means the backlog exceeds a sync batch — a node thirty seconds into draining one reads about 30, and keeps climbing until it is through. **How fast it gets through**: a tick keeps pulling from a peer while the pull before it came back full, at 1,024 entries or 16 MiB, until the tick has spent `cluster.sync_interval_secs` ([ADR-157](decisions.md)), so the drain runs at what the member can apply rather than at one batch per interval — the `pulls` field on that peer's `merged from peer` line says how many the tick took. **And while that contact is still advancing when its budget runs out, the next tick starts at once instead of waiting out the rest of the interval** ([ADR-195](decisions.md)), so `merged from peer` lines for a deep, actively draining backlog run back-to-back rather than one every `cluster.sync_interval_secs` — `kimmy_sync_reset_ticks_total` counts how many of this node's ticks were one of these resumptions, and a `DEBUG` line marks each one. A contact that instead hits the pull ceiling is never resumed this way and does wait out the interval, whether or not it was advancing. A member that fell **below a peer's retention horizon** catches up by snapshot instead and is not drained this way: it still applies a round's worth of pages per tick ([ADR-152](decisions.md)). That catch-up is not a repair and does not move `kimmy_sync_repair_rounds_total`. Its pages are written as held state, so `kimmy_sync_held_marks` rises as they land and falls as those entries arrive as history; it counts entries held, not how far the snapshot has to go. Its progress is in the log: a `snapshot left to resume on the next round with this peer` line, with the pages and documents so far and the cursor, from each round that ends on its page budget with the snapshot unfinished, and a `caught up from a snapshot` line when it lands. It used to be one batch per peer per tick whatever the wire could do, about 205 entries a second at the default interval, which left a quarter-million-entry backlog seventy minutes to drain and the divergence check skipped for all of it. **A peer whose rounds fail still counts.** A round that fails after reading the peer's vectors records them, and one that fails before keeps the vector recorded last, so a peer this node cannot pull from, while it holds entries this node lacks, reads as lag that grows with the clock. Before 0.41.0 a failed round did not move the gauge, and a peer that failed every time read as whatever the last good round said, usually 0. A peer membership no longer lists as live, one marked down included, stops counting. Pair it with `kimmy_sync_failures_total`, which says the rounds are failing rather than slow. Measured against what this node has processed rather than what it could re-serve, or entries it correctly discarded would pin it non-zero forever ([ADR-054](decisions.md)). One reading to know about: an origin that was quiet for hours and then writes once shows the length of that silence for one round on each peer, until the entry is pulled. A second: an origin this node has never applied anything from at all — a member that has never written, or a new member's first writes — contributes nothing, not even the length of a silence, so the gauge reads 0 through that backlog too, until its first entry lands here ([ADR-122](decisions.md)). `kimmy_sync_entry_wait_seconds` shows the wait behind it instead, or watch the log for a `merged from peer` line, with `partial` while it is still arriving. Compares a peer's entry timestamps against this node's clock, so member clock skew shifts it by the skew — a peer running ahead makes it under-read |
| `kimmy_sync_failures_total` | Anti-entropy rounds against a peer that failed, any cause: unreachable, handshake refused, a batch this node could not apply. **Alert on this** rising, and read `kimmy_replication_lag_seconds` beside it: since 0.41.1 on `/metrics` the gauge rises too when the failing peer holds entries this node lacks (0.41.0 computed this but a render bug kept the Prometheus page at 0 regardless; see the changelog), and before that it sat at 0. That pairing, failures rising with the gauge at 0, was exactly a silent wedge observed on a three-member cluster running 0.20.0, where a replayed index definition failed every round against one peer for the life of the process, the lag gauge read 0 throughout, and `/v1/topology` showed every member live ([ADR-123](decisions.md)). A peer rebooting produces a handful; a peer that never recovers produces one per backoff interval, up to every 300 s. **A round whose own apply takes long is not a failure** ([ADR-177](decisions.md)): the round's 30 s deadline is the peer's time, not this node's, except that the answer to the round's first request (the peer's version vectors) has 10 s, the handshake's bound: it is answered from two small reads, so a peer that connected, proved itself and then does not answer is frozen or gone, and the round fails as `the first reply timed out` rather than after 30 s. The same holds, for 10 s of silence, for the reply to a pull that can take a partial window (the serving walk ends at its own 2 s budget; an own-origin replay asks for none and keeps 30 s) and for the reply to the divergence check: to the first byte and between the reads of a frame that has begun, so a window that keeps arriving is not cut short by it (the round's 30 s still applies). The divergence check's reply is metadata and kept counts plus a digest scan capped at 200 ms, so its cost follows the number of collections (about 0.4 s at 2,000, measured in review); what can still make it exceed 10 s is cold metadata on slow storage or a starved runtime. A peer that answered the first request and then stops is frozen, and the round fails as `the reply to a pull timed out` or `the reply to the divergence check timed out` after about 10 s instead of 30 s. A snapshot's pages keep the round's 30 s. What it leaves out is the whole apply of a window, the wait for the writer included, which reads in `kimmy_sync_pull_seconds{phase="wait"}` and `{phase="apply"}`, and the apply of each snapshot page, which no series observes: a snapshot round is bounded by its page budget in wall time instead ([ADR-152](decisions.md)). **One exception, and it is not a failure either:** when the apply plus the wait for the writer (a replicated index build, or a wait behind a local one) outlasts about 270 s, the serving side's idle bound (300 s) is near, so the round leaves its follow-up divergence check to the next round instead of sending on a connection that may have been ended; the round succeeds and the check runs next time |
| `kimmy_sync_peers_backing_off` | Peers this node is currently leaving alone after failed rounds, as of the last tick. 0 when every known peer answered its last round, or with clustering off. Non-zero for longer than a restart takes is a peer that is down or one this node cannot sync with; the `sync round failed` warning names it |
| `kimmy_sync_ddl_refused_total` | Replicated schema changes this node could not apply and skipped: a definition this build cannot apply (an index, or a vector configuration, in an entry or a snapshot page), or an index name held here by a different definition that no creation stamp can settle. **Alert on this**: each one is an index definition, or a vector configuration, that the peers hold and this node does not; nothing will retry it, and the warning logged at the time names the database, collection, reason and, for an index, the index. Resolve by dropping the definition on the origin and recreating it ([ADR-123](decisions.md)). It also rises, on every member alike, for a replicated schema change (an index drop, a vector configuration or a validator) that names a stage or a recreation, and for a snapshot page's vector configuration of one ([ADR-272](decisions.md), decisions 6 and 15). An honest member sends neither, so this cause means a member whose own check was bypassed, and the advice above (drop and recreate on the origin) does not apply to it. A vector configuration refused for `validate` was already counted when it arrived as an entry; a snapshot page's is counted now too ([ADR-227](decisions.md)). It no longer rises for a definition this node's *documents* do not fit: such a definition is built, with those documents filed unkeyed under it ([ADR-139](decisions.md)). It does **not** rise for two members creating one name with different definitions, which now settle on the later creation stamp and log a warning on the member whose definition lost ([ADR-132](decisions.md)) |
| `kimmy_sync_ddl_declined_total` | Replicated index drops this node declined because the index standing under the name here was created *after* the drop ([ADR-132](decisions.md)) — **and which it had not already recorded**. A drop it applied when the drop was current left a tombstone, so a re-served window carrying that drop past the recreation it preceded is recognised as a replay and is **not** counted: that case rose on a healthy cluster and sent operators looking for a clock problem that was not there. What is left is the case worth a look, and it counts **once per drop this member had not seen**: declining records the drop's tombstone, so the same drop re-served afterwards is the replay above and is not counted again. That case is a drop this member has never seen, older than the index it names, which means a member whose clock ran ahead when it created the index and which is now the only member still holding it; drop it directly on that member ([ADR-141](decisions.md)). Logged at info with both stamps; the uncounted replay is logged at debug |
| `kimmy_sync_ddl_applied_total{via}` | Replicated schema changes this node applied, by how they arrived: **`pull`**, in a window this node pulled from a peer, or **`push`**, in a window a peer pushed to it to confirm an index create or drop ([ADR-140](decisions.md)). It counts **entries applied, not entries received**. A refused, declined or skipped entry is not counted here. Neither is a replayed drop this node had already recorded, or a change for a collection dropped here (counted only as superseded); no outcome series counts those two. **Nor is a change whose entry this node already held as sent**: it is not applied again and its append commits nothing (a kind's own writes are unchanged), and it is counted in `kimmy_sync_ddl_held_total` instead. A change applied again whose entry was not held — a definition standing here without its entry, or a creation or drop that is history — is counted. A burst of N index creates on one member should raise this by about **N on each other member, summed over both labels**; windows also carry other members' earlier changes, so read it as the **increase over a burst**, compared between builds, not as an absolute. Counted as each apply commits, whether or not the round or push then fails ([ADR-177](decisions.md)); a snapshot restore does not count here. In 0.38.0 and earlier a change already held was counted here too, each time a window carried it, so a burst read higher on earlier builds |
| `kimmy_sync_ddl_held_total{via}` | Replicated schema changes a window carried that this node **already held, entry and all**, by the same `pull` and `push` as `kimmy_sync_ddl_applied_total`. Not applied again, and **the append of the entry commits nothing**: the check is a read, repeated under the writer only when the first look finds the entry missing, and an apply that loses that race aborts rather than commits ([ADR-180](decisions.md)). A kind's own writes are unchanged: a replayed drop of an index already gone still commits its tombstone, as before. Windows overlap by design — a pull that read this node's position before a push landed, or a third member relaying what the origin pushed — and this is how much. It is not a fault; for an index create, the kind a burst carries, a rise costs reads, not fsyncs |
| `kimmy_sync_serve_failures_total{reason}` | Replication connections a peer opened to this node that ended in an error **on this side**, by reason. **`io`**: reading or writing the connection failed mid-exchange, such as a `Connection reset`. **For peers that gave up waiting it is a lower bound**: a pusher that stops waiting usually closes cleanly, this node's answer lands in the socket buffer, and its next read sees an ordinary close, so it is counted only when a reset wins the race. The reliable signal for abandoned pushes is on the pushing member, `kimmy_ddl_confirmations_total{outcome="failed"}` and `{outcome="timeout"}`. **`timeout`**: a bounded wait on the connection ran out in the middle of an exchange: the handshake (10 s); the TLS accept (10 s, logged at debug and not counted); a read of a frame that has begun that makes no progress for 30 s (per read, not for the whole frame); or a write of an answer that makes no progress for 30 s (a dialler that is alive and has stopped reading). **`idle`**: the connection sent no request for 300 s, logged at `INFO` with its own message (`ended a replication connection that sent no request for the idle bound`, not `peer connection failed`), so that an alert on `timeout` does not fire for a dialler busy in a long local apply (an index build); it is also how a peer that died without closing the connection is ended. **TCP keepalive** (first probe after 30 s idle, then every 10 s, three unanswered probes) finds a vanished peer in about a minute **only when this node has nothing unacknowledged in flight**; one that vanished with an answer unacknowledged is governed by the kernel's retransmission limit (about 15 minutes) unless the write bound or the idle bound ends it first, and either counts it as above, not as `io`. **`malformed`**: a frame this node could not read or would not accept. **`local`**: this node's own storage failed while answering the peer — a read to serve it, or a write applying a window it pushed (a pushed entry this node cannot decode is `malformed`); read it beside `kimmy_storage_bytes` and the storage-failure stop (ADR-188), not as a wire problem. **`unauthenticated`**: the peer failed the shared-secret proof, or hung up on reading this node's. That is how a member with a different `cluster_secret` ends the handshake, and also how a member that is shutting down, or gives up mid-handshake, ends one, so **a burst during a rolling restart is expected**; the `WARN` names all three. **`fault`** and **`binding`**: the peer reported a fault of its own, or the TLS session gave no channel binding. A `kimmyd` member produces neither once its handshake has completed, so these come from something that is not a current member, or from before the handshake. **`release`**: this node refused the peer at the handshake because it runs another release (a different cluster protocol): a stray member of an older release, which must be stopped or upgraded. A clean close between requests is how every contact ends, and is not counted; a TLS handshake that never completes is not counted either, because anything that can reach the port can cause one. Each counted failure is also logged at `WARN` as `peer connection failed`, naming the peer and the reason. `kimmy_sync_failures_total` is the other side: rounds this node **pulled** that failed. A steady rise in `unauthenticated` outside a restart is a member with the wrong `cluster_secret`, or something that is not a member |
| `kimmy_accept_errors_total{listener}` | Accept errors that were **the listener's own**, by listener: `cluster` (the replication port) and `http` (the client port). These are the errors that refuse every new connection until they clear, almost always the process running out of file descriptors (`EMFILE`, `ENFILE`) and otherwise out of buffers or memory. A client whose connection went away before it was accepted (aborted, reset, refused) is not counted. Both listeners wait after an error rather than retrying at once: the replication listener backs off from 50 ms to 1 s and starts over after an accept succeeds, and the HTTP listener retries every 50 ms. Each is logged, at `WARN` on the replication listener (naming the OS error number, and at most once every ten seconds while the errors continue) and at `ERROR` on the HTTP listener (at most once a second). **Both series rising together is descriptor exhaustion for the whole process**: raise the limit (`ulimit -n`, `LimitNOFILE`, the container's `nofile`) or find what is holding descriptors; peers and clients reconnect by themselves once accepts succeed again |
| `kimmy_ddl_confirmations_total{outcome}` | Schema-change confirmations on a member: one per member for each index create or drop this node made, by how it ended ([ADR-140](decisions.md), [ADR-191](decisions.md)). **`confirmed`**: the member took the change and did not refuse it. **`refused`**: it could not apply it, or declined a drop older than the index it holds; it counted that itself. The rest are **pending**, and anti-entropy carries the change: **`timeout`**, the request's deadline passed first; **`failed`**, the push errored or hit its timeout; **`unreached`**, the member is more than a batch behind or below the retention horizon; **`purging`**, it is still purging a drop of the name; **`stopped_unknown`**, its batch stopped earlier at a collection it lacks; **`other_member`**, a different node answered at the address; **`task_ended`**, the push task panicked or was aborted at shutdown; **`backoff`**, the member did not answer the last push, and for a while (from `cluster.sync_interval_secs`, doubling to 60 s, ended early when SWIM sees the member come back) nothing is pushed to it. A request that arrives during the back-off is answered `backoff` at once; one that was already waiting behind the push that failed is answered `backoff` when that push fails, so a `backoff` answer can take up to the request timeout; **`cancelled`**, the request went away before any answer, with its client; **`clock_refused`**, its batch stopped at a replicated entry whose clock is past its `max_clock_skew_secs`, and applies once the entry is due. **Alert on** `timeout` and `failed` rising together with the writer-held share of a member: that member's writer is saturated |
| `kimmy_ddl_confirm_pushes_total` | Windows pushed to members to confirm schema changes ([ADR-191](decisions.md)). At most one is in flight per member, and each carries everything queued for it, so in a burst this rises far slower than `kimmy_ddl_confirmations_total`: the ratio between them is the coalescing. About 1 when creates arrive one at a time |
| `kimmy_replay_total{via,result}` | Pages of the restored-member replay ([ADR-212](decisions.md)'s addendum). `via`: `inbound` (a peer served them on a connection it opened) or `outbound` (this member asked on one it dialled). `result`: `served` (this member sent a page to a peer that asked), `applied` (a page carrying this member's own entries; an empty one is not counted), `refused` (a page that was not what was asked for), `ack_timeout` (the acknowledgement did not come, so the contact ended and the ordinary pull and push happen at the next one), `stalled` (a page named a collection this member lacks or is purging, and was not applied: a rising `stalled` means that collection is on its way by an ordinary round with another member, and it clears itself once it arrives; a count that keeps rising with no collection arriving is a member that can reach none that holds it; a page is counted when it is first stopped, and not again at the later tries of what is kept of it behind a write of this member's own), `kept_failed_local` and `kept_failed_entry` (what was kept of a peer's page behind a write of this member's own could not be applied, on this member's own storage or on what the entry is; counted once for each failed try; what is kept stays kept and is tried again, and the member stays gated until it is applied: see the line it logs every ten minutes). Always rendered, all zero on a member that was never restored. A restored member that rises on `outbound` and never on `inbound` is one its peers cannot dial |
| `kimmy_sync_ddl_relogged_total` | Schema changes a snapshot restore appended to this node's oplog so that it can serve them onward ([ADR-180](decisions.md)). **Not an error: a rising value is the restore doing its job.** It reads 0 on a member that has never caught up by snapshot, and rises by one for each index definition a snapshot restores where this node did not already hold the entry behind it. A member that caught up by snapshot, past its peers' retention, and then served a third member is exactly what it makes visible — before it, such a member served windows that left those index definitions out, and nothing counted that |
| `kimmy_sync_horizon_state_held_total` | Pulls this member refused because the window would have crossed history it holds only as the state a snapshot gave it ([ADR-224](decisions.md)), not because retention removed it. The member asking is told `BeyondHorizon`, asks another member first, and takes a snapshot only if none can serve it. Not an error: 0 on a member that never caught up by a whole-database snapshot, and a few after one while members that are behind its grant ask it first. A count that keeps rising means members are repeatedly behind the same member's grant: look at why they are |
| `kimmy_sync_unsendable_total` | Asks of a peer that this member could not answer with what was asked for, because an oplog entry, or a document with its merge state on a page of a snapshot, is larger than a frame between members ([ADR-311](decisions.md#adr-311--a-write-whose-merge-state-could-not-be-sent-is-refused)). **Alert on any rise.** It rises at every round of every member that lacks the entry, and these receive nothing more from this member until retention has removed the entry, or for a page until the document is deleted. The log names the document of an entry at `ERROR` ([An oplog entry is too large to be sent](#an-oplog-entry-is-too-large-to-be-sent), with the ways out) and that of a page at `WARN` ([A snapshot page cannot be served](#a-snapshot-page-cannot-be-served)). 0 in a healthy cluster: no write that would leave such an entry is accepted. On the OTLP bridge, `kimmy.sync.unsendable` |
| `kimmy_sync_divergent_collections` | Collections a periodic cross-member check currently finds disagreeing with a peer, confirmed on two checks running: held there and not here, or held by both with a different document count, or (0.48.0, between two 0.48.0 members) held by both with a different set of `(_id, stamp)` found by the cut digest ([below](#the-cut-digest)), or (0.49.0, between two 0.49.0 members) held by both with different index or vector definitions found by the definition digest ([below](#the-definition-digest)). 0 on a converged cluster. **Alert on this above 0**: it is the one series in this table that moves for a divergence the other three cannot — no round fails, the lag gauge reads 0, nothing is refused. **Its 0 is only as good as the series below**: a 0 while the check is not running means *not checked*, not *not divergent*, so alert on the pair, not on this alone. **And it is only as fresh as `kimmy_sync_divergence_check_age_seconds` says**: the check runs inside the anti-entropy loop, so a 0 beside an age above its threshold is *unknown*, not clean — and a 0 beside an age that reads the same on every scrape is a loop that is not completing ticks, which freezes the age with it: measured on a three-member cluster, one member read 0 while some 30,000 documents behind, its round waiting on the single writer ([ADR-145](decisions.md)). See [below](#the-divergence-check) for what it compares, how often, and what it cannot catch ([ADR-133](decisions.md)). **A count finding stays counted while its probe is deferred** (0.50.0, [ADR-236](decisions.md)): the probe is deferred on every contact with a peer that trails this member and moves, so while this member takes writes a count finding confirmed earlier is neither renewed nor cleared. It stays in this gauge and plans no repair until a compared probe renews or clears it, so a gauge above 0 on a member taking steady writes, with the data equal, can be such a finding; it clears at the first contact the probe is compared, **or leaves the gauge at the first contact the cut digest of the same peer and collection compares equal** (0.50.0, [ADR-237](decisions.md)); it then plans nothing, keeps the cooldown of its last repair, and the next compared count probe clears it or confirms it again. A digest that is deferred or mismatched changes nothing, and a count finding the count probe last compared leaves only through the count probe |
| `kimmy_sync_divergence_checks_total{outcome}` | Contacts with a peer in which the check above **`ran`**, and rounds that did not run it (**`skipped`**): the round completed but the pull was truncated by the batch cap and could not be trusted, or the round left the check to the next round because its connection had been quiet 270 s after a long apply (a replicated index build), or the round failed, or this member holds a replicated creation behind its drop purger ([ADR-189](decisions.md)): its window ends before the creation, so even a contact that ends `caught_up` skips the check until the purge is done. This is what tells a quiet cluster from a blind one. **Alert on `ran` not increasing** while `kimmy_cluster_members` is above 0 — the gauge above is then holding a value nothing has re-examined — and treat any sustained `skipped` rate as the gauge being *unknown* rather than clean, **including while `ran` is also rising**, which is the partly-blind case the alert cannot catch because neither series is labelled by peer. A round that failed is in `kimmy_sync_failures_total` *and* in `skipped` ([ADR-145](decisions.md)), so `ran` + `skipped` is every contact the node attempted, one per peer per tick however many pulls it made. See [below](#the-divergence-check) for the four readings ([ADR-135](decisions.md)) |
| `kimmy_sync_divergence_count_probes_total{outcome}` | Checked contacts in which the count half of the check — the half that catches a run of missing documents in a collection every member holds by name — **`compared`** the probed collection's count against the peer's, and checked contacts in which it was **`deferred`** because one member is behind the other and still catching up: the peer has not *processed* everything this node has ([ADR-146](decisions.md)), or this node, when it read its count, had not processed everything the peer can serve ([ADR-168](decisions.md)), **or either member is catching up**: the peer's block on the contact says its catching-up marker is set, or this member's own is. A member part-way through a snapshot holds state its version vector does not name, so its count is not compared and no count repair is planned from it until its marker clears ([ADR-237](decisions.md), addendum). **Against a member that keeps writing — one document a round is enough — `deferred` rises and `compared` stays flat for as long as the writes go on**: the count half does not compare against it then, by design; the existence half still does. `deferred` rising on a busy cluster is ordinary, and on a converged idle cluster it should not rise at all; **`compared` flat while `ran` rises** is a count half that has not looked at anything, and the gauge's 0 then says nothing about document counts. A peer that is behind but whose position has not moved for 3 consecutive checked contacts and a minute is compared regardless, so a member whose replication has stopped is not deferred for as long as it stays stopped ([ADR-145](decisions.md), [ADR-324](decisions.md)) |
| `kimmy_sync_digest_divergent_collections` | Collections the **cut digest** currently finds disagreeing with a peer ([ADR-230](decisions.md)): the two members hold different `(id, stamp)` sets for the collection once what each had not yet processed is set aside, seen on two compared checks running. **Also counted in `kimmy_sync_divergent_collections`**, which this attributes: it is the half that finds a document updated on one member and not on the other when every count agrees. **Alert on this above 0.** **Since 0.50.0 a confirmed finding plans a document repair** (`cluster.divergence_repair`, on by default); this gauge returns to 0 when the repair worked. What to do, and what the repair leaves, is in [The cut digest](#the-cut-digest) below. |
| `kimmy_sync_divergence_digest_probes_total{outcome,reason}` | What the cut digest did with each collection it looked at. **`compared`**: both digests were taken at one cut and compared; `kimmy_sync_digest_divergent_collections` reading 0 means the members agree only while this rises, and it must be above 0 for each live pair. **`unanswered`**: a checked contact whose peer returned no digest (a build before 0.48.0). **`probed`**: a contact asked with the cut alone, to learn whether the peer answers digests, before this member pays for its own scan. **`deferred{reason}`**: not compared, and none is silent: `bare_tombstone` (a tombstone no oplog entry stands behind sits above the cut on either side, until it ages out), `horizon` (the oplog above the cut cannot be read in full here: retention removed it, or a snapshot gave this member the state without the entries), `database_tombstone` (a database drop is recorded for the collection's database on either side and the cut does not yet cover it, or the collection is not newer than the drop and its sweep has not buried it), `moved` (a write landed between the plan and the comparison), `uncovered_cap` (more uncovered keys than a request or an answer may carry), `budget` (the scan or the point reads that set the uncovered keys aside spent their wall time or their bytes: **expected when the tail of the oplog is cold, and not a finding**), `busy` (the peer was already answering a digest probe; counted once for each collection planned), `incarnation` (this side or the peer holds a **drop tombstone** for the collection's id that the cut does not yet cover, so a member may still hold the life it ended; or the standing collection is not newer than the drop. Once both members have witnessed past the drop the recreated collection is compared, though the tombstone is kept for the retention. A counter's absorbed pair belongs to the life of the write that made it; when the floor removes that life it moves the pair onto the counter slot's own life, so a member that joined a state in which that life was already superseded before it learned the floor reads the pre-floor increments again until a snapshot repair joins it with a member that floored first, which settles on the absorbed value: a transient digest difference of this kind is read as this, not as lost data), `self_check_busy` (a self-check was running or over its budget), `error` (this side failed to plan or to compare, and the contact went on without the digest; the cause is in the log), `malformed` (an entry of the peer's answer did not decode and was dropped), `corrected` (a mismatch was this member's own row drifting from its records: corrected, not reported). A collection that is busy on the peer and that this contact's rotation does not name is not answered and not counted; the rotation names it on another contact. Deferrals are reported, not alerted on. |
| `kimmy_sync_definition_divergent_collections` | Collections the **definition digest** currently finds disagreeing with a peer ([ADR-232](decisions.md)): the two members hold different **index or vector definitions** for the collection (a different TTL, a unique flag one has and the other lacks, a filter, a missing index), seen on two compared checks running. **Also counted in `kimmy_sync_divergent_collections`**, which this attributes. **Alert on this above 0.** **Since 0.50.0 a confirmed finding plans a definition repair for one case only** (a plain index this member lacks and a peer holds); every other kind stays a finding for you ([The definition digest](#the-definition-digest)). A difference a refusal explains is not counted here (it is `explained` below). What to do is in [The definition digest](#the-definition-digest). |
| `kimmy_sync_divergence_definition_probes_total{outcome,reason}` | What the definition digest did with each collection it looked at. **`compared`**: both digests of the collection's index and vector definitions were taken at one cut and compared; the gauge above reading 0 means the members agree only while this rises, and it must be above 0 for each live pair. **`explained`**: the digests differed and a valid refusal hint on one member covers every differing definition (a definition this member or its peer refused, which the member remembers across a restart; the per-process `kimmy_sync_ddl_refused_total` does not), so the difference is known; **never counted as `compared`**, so a refusal masking a collection shows. Read `GET /v1/db/{db}/coll/{coll}/indexes` on both members to see what differs. **`unanswered`**: a checked contact whose peer returned no definition digest (a build before 0.49.0). **`deferred{reason}`**: not compared, and none is silent: `incarnation` and `database_tombstone` (the same rule as the cut digest's: a drop tombstone the cut does not yet cover, or a collection not newer than the drop, or one that still owes the late-drop sweep), `definition_above_cut` (an index or vector configuration of the collection was made or dropped above the cut, so it is in motion), `horizon` (the cut is below what retention removed, so no collection can be judged on either side), `error` (this side failed to compute or to compare, and the contact went on without it), `malformed` (an entry of the peer's answer did not decode, or carried a digest of the wrong width), `format` (the peer's answer is of another format of the digest, which no build in this release produces; it appears during a roll across a release that changes what is hashed, and no collection is compared with that peer until both run the same). Deferrals are reported, not alerted on. |
| `kimmy_sync_digest_drift_total` | Kept digest rows a self-check found disagreeing with the records they summarise, and corrected, since the process started. **A healthy node reads 0.** A rising value is a bug in the digest's maintenance, is logged at `ERROR` (`this node's kept digest of a collection disagreed with its records and has been corrected`), and means no finding was reported for that comparison. |
| `kimmy_sync_divergence_repair_enabled` | 1 when `cluster.divergence_repair` is on, 0 when this member only detects (`cluster.divergence_repair`). A cluster of members reading 0 here is detecting and repairing nothing. |
| `kimmy_sync_digest_repairs_total{outcome}` | Document repairs of a confirmed cut-digest finding ([The cut digest](#the-cut-digest)), by outcome: the end of a repair, or the gate that refused to plan one. **`applied`**: the repair ran to its end (whether it worked is the judgement below). **`too_large`**: the collection holds more live documents than `cluster.repair_max_documents`; left to you. **`abandoned`**: three rounds in a row applied nothing. **`transient`**: a peer error, a stop, a drop, a whole-database pull taking the peer over, or a cancellation; it changes nothing but the five-minute cooldown. **`skipped_count_repair`**: a count repair of the collection is queued, active or cooling, and the replay lands what a document repair would. **`disabled`**: `cluster.divergence_repair` is off. |
| `kimmy_sync_digest_repair_judgements_total{result}` | What the loop guard made of a document repair, at the first **compared** digest after it ended. **`effective`**: the digests matched. **`ineffective`**: they differed, and the repair backs off (5 min, 15 min, 45 min, 2 h 15 min, 6 h; a repair that wrote a row at or below the finding's cut lowers the level to 1). **`unjudged`**: no compared digest arrived within the deadline (three rotation periods, at least 30 minutes); every second one in a row counts as an ineffective step. **`recurring`**: the finding cleared and recurred more than three times in an hour and the collection was stopped (`ERROR`, below). |
| `kimmy_sync_digest_repair_rows_total{result}` | Rows of the pages a document repair pulled. **`applied`**: rows that won last-writer-wins over a row this member held. **`created`**: young lost inserts written (stamped after every tombstone cutoff either member has applied). **`left`**: live rows this member held nothing for and the repair did not write: **read the rule below**. **`left_tombstone`**: tombstone rows this member held nothing for (digest-invisible; they raise no warning). **`superseded`**: rows that addressed a life this member has buried. |
| `kimmy_sync_digest_repair_stopped_collections` | Collections whose document repair the loop guard has stopped for recurring (more than three clear-and-recur episodes in a rolling hour). A stop lasts six hours or until the collection has had no confirmed finding for an hour, then re-arms; a collection that recurs again is stopped again with the `ERROR` repeated. **Alert on this above 0**: a repair that works must not hide a bug that keeps producing the divergence. |
| `kimmy_sync_definition_repairs_total{outcome}` | Definition repairs of a confirmed definition finding ([The definition digest](#the-definition-digest)), by outcome, as for the document repair (no `skipped_count_repair`: a definition repair changes no document). `too_large` is `cluster.repair_max_index_documents`. |
| `kimmy_sync_definition_repair_judgements_total{result}` | The loop guard's judgement of a definition repair at the first compared definition digest after it ended. **`explained`**: this build refused a definition the repair applied, so a refusal hint now covers the difference; not effective, and the finding stops being repaired. The others as for the document repair. |
| `kimmy_sync_definition_repair_indexes_total{result}` | What a definition repair did with the indexes of the page it applied. **`built`**: a plain index this member lacked was built. **`refused`**: this build cannot apply the definition (also in `kimmy_sync_ddl_refused_total`). **`rival`**: the name is held here under a different definition. **`unique`**, **`ttl`**: not built; building a unique index can refuse documents and a TTL index deletes them. **`history`**: the index belongs to a life this member buried. **`tombstoned`**: this member dropped the index after it was made. **`ambiguous`**: the index is at or below the collected-through horizon, so a drop this member made may have been collected. **`gone`**: the collection is gone here. **`too_large`**: over `cluster.repair_max_index_documents`. |
| `kimmy_gc_tombstone_horizon_seconds` | The collected-through horizon as a Unix time: the cutoff of the last retention pass that removed a tombstone (document, collection, database or index) or compacted swap register history, or this build's reset at open. **It moves only when a pass removes something**, so a member that collects nothing holds it indefinitely; it is not now minus retention. It is reset to the start time on every start under a different build than the last (every upgrade and rollback; a store last written by a 0.49.x build counts as another build) and by a restore. A restore's reset is the restore's own wall-clock time: it covers deletes stamped at or below it, and a member whose clock runs behind the cluster's (a fast peer's clock reached it) can have deleted above it; a restored member is catching up, which holds both repairs until a catch-up has delivered those rows by entries. A drop that buries a collection holding a record stamped after the drop raises it to that record's stamp. A fast clock pins it ahead until real time passes it (nothing young is then admitted). The document repair writes a row only when the row is newer than the larger of this member's horizon and the sender's, and the register divergence detector compares compactable register facts strictly above that same bound while checking applied visible heads at equal coverage at any age. With `storage.gc_interval_secs = 0` it never advances, which is safe: nothing is collected. |
| `kimmy_sync_divergence_check_age_seconds` | Seconds since the last contact, with any peer, in which the check ran, computed at the moment it is read; before the first, the time since the process started, never 0 ([ADR-187](decisions.md)). **0 on a node without clustering**, which has nothing to check against, so alert on it only where `kimmy_task_progress_age_seconds` has a `replication` row. Not on `kimmy_cluster_members` above 0: a partitioned member reads 0 members and is exactly the one whose age matters. **Alert on this above *k* × `cluster.sync_interval_secs`** (four is a reasonable *k*, as for the replication age: a tick that runs long delays the next by up to an interval), **but not while this member is draining a backlog** (below): the gauge above is then holding a value nothing has re-examined, whatever it reads — look at `kimmy_sync_failures_total` and `kimmy_sync_peers_backing_off`, and if both are quiet, at `kimmy_write_lock_wait_seconds`. **The check runs only in a contact whose last pull reached the peer's tail**, so every contact that ends `budget` defers it (`skipped` rises once per contact), and on a healthy member draining a large drop or load the age climbs for the whole drain — 71 s measured. The age is at its highest in a deep drain: 187 s was measured on a member applying 289,000 entries in 200 s while 400,000 documents were loaded elsewhere, with the check skipped 74 times and run twice, and `kimmy_task_progress_age_seconds{task="replication"}` never above 4 s. Read the two together: the age climbing while the replication progress age stays low and `skipped` rises is a drain (the check runs only on a contact that ends level, [ADR-133](decisions.md), [ADR-145](decisions.md)), and the age climbing with the progress age climbing too is a stuck loop. That is expected and is covered by the replication lag alert; alert on the age only when `kimmy_sync_contacts_total{ended="budget"}` has not risen over the window, or `kimmy_sync_failures_total` has (a failed round is a skip too, and is what this alert is for). The one divergence series that keeps moving on a member whose every round fails, which leaves `ran` flat and the gauge serving its last value — measured on a three-member cluster, one member's gauge read 0 for half an hour after its last completed round ([ADR-145](decisions.md)) — and equally on a member whose anti-entropy loop has stopped completing ticks and pushes nothing at all: the age is a subtraction against the scrape's own clock, not a number the loop reported, so a stuck loop cannot freeze it. It used to be pushed at the end of each tick, and on a member whose tick waited on the single writer for over an hour it read the same number on every scrape while the member fell some 30,000 documents behind with the gauge at 0 ([ADR-154](decisions.md)). A tick that took longer than the interval is logged at `WARN` when it ends, with how long it took. **A member that holds a replicated creation behind its drop purger** ([ADR-189](decisions.md)) skips the check on every contact, those that end `caught_up` included, for as long as the purge runs: minutes for a 400,000-row collection on a rotational disk. It shows as the `INFO` line `a replicated creation waits for the drop purger`, `skipped` rising with `ran` flat, and `kimmy_sync_entries_skipped_total{reason="purge_pending"}` rising; the purge itself says how far it has got once a minute (`the drop purger is still removing an id`, [What the drop purger logs](#what-the-drop-purger-logs)), and `kimmy_task_progress_age_seconds{task="drop_purger"}` beside it says whether it is moving. It ends when the purge finishes |
| `kimmy_sync_entries_skipped_total{reason}` | Replicated entries a sync round left rather than took ([ADR-148](decisions.md)). **`unknown_collection`**: batches stopped at an entry for a collection this member has *no record of* — it neither holds the collection nor a tombstone for it — because the creation was witnessed here without being applied, or has aged out of the peer's oplog. One per stopped batch, at the entry the warning names. Nothing past the stop is witnessed, the same window is re-served every round, and the round plans a snapshot from that peer to bring the collection. A collection this member *dropped* is history and stops nothing, so an ordinary concurrent drop-and-write does not move this, with **one exception** (0.50.0, [ADR-236](decisions.md)): an index creation or a vector configuration stamped after the drop belongs to a life of the name this member has not had yet, a newer one or the one the drop kept elsewhere, and nothing replays a definition, so it stops the batch as a collection with no record does and is counted here; the scoped snapshot brings the life with it, and a snapshot whose sender holds no life of the collection makes the definition history. **Alert on this sustained**: one or two while a creation propagates is ordinary, a rate that does not stop is a member that cannot place what its peers keep sending it, and `kimmy_sync_repair_rounds_total` is what says the snapshot is being pulled. **`beyond_advertised`**: entries above the vector the peer advertised before serving the window — it appended them in between — left for the next round, which asks for them from the right position. Ordinary and rare on a busy cluster — the counter for a race, not a fault — and, since [ADR-152](decisions.md), routine for the length of a snapshot when this member pulls from a member that is *mid-snapshot*: that member's oplog holds the snapshot's documents above what it advertises until the snapshot completes, so every window it serves carries entries this member must leave, a batch at a time. Harmless — nothing is witnessed — and it stops when that member's `caught up from a snapshot` line lands; only a rate that outlives every snapshot on the cluster is worth a look **`purge_pending`**: batches stopped at a replicated creation, and snapshot pages that would create a collection, of a name whose earlier collection this member's drop purger is still removing ([ADR-189](decisions.md)); a repair waiting on such a page is kept, not abandoned, and it keeps that peer's one repair slot, so a repair of another collection against the same peer waits behind it until the purge is done. It also counts a batch stopped at a replicated creation that was **overtaken while it was applied** ([ADR-257](decisions.md#adr-257--the-jsonschema-filter-and-the-collection-validator), addendum): a drop or another change of the collection committed in between, the next delivery judges the creation again, and nothing need be purging; its log line says so, and it does not last unless changes keep racing it. Nothing is missing, so no snapshot is planned; the window is re-served from the same place until the purge is done, and **nothing stamped after the creation is taken meanwhile, for any database**, from a peer that holds it. How long depends on how large the dropped collection was. While it lasts the divergence-check age alert fires by design, since rounds do not reach the tail: read the two together. **`clock_refused`**: batches stopped at an entry of a `field` collection, and snapshot pages stopped at a document, whose clock is more than `storage.max_clock_skew_secs` ahead of this node's (U1); nothing is missing, so no repair is planned, nothing stamped after it is taken meanwhile, and the window or page is asked for again from the same place and applies once the entry is due. |
| `kimmy_sync_clock_refused_total{origin}` | Replicated entries and snapshot documents, **of every collection and every kind**, that this node **refused until due** because their clock is more than `storage.max_clock_skew_secs` (default 300 s) ahead of its own, by the origin (node id) that sent them. One per stopped batch or page, counted once its commit is final. At most 64 origins are named and the rest are summed under `origin="other"`, which is always present, because the label comes from a peer's stamp. A refused entry is neither applied nor witnessed and applies once it is due: a rising value names a member whose clock is ahead of this one by more than the bound, or a write from the future. The same stops are counted in `kimmy_sync_entries_skipped_total{reason="clock_refused"}`, and `kimmy_ddl_confirmations_total{outcome="clock_refused"}` counts a pushed window that stopped there. It also counts a replicated schema change or a snapshot page that carries a drop or a creation past the bound (refused until due, the same stop), and a peer's claim of what it has processed that was believed only up to the bound (a window's coverage, a snapshot page's coverage, the vectors of a round, a tombstone horizon ahead of this node's clock, a replay position): once for each window, page or frame, under the origin that made the claim. |
| `kimmy_register_waiting_for_stage{origin}` | Replicated **bindings of a swap's stage** (the `$out` swap, [ADR-272](decisions.md)) that **stopped a sync batch** because the stage's creation is not held here, by the origin (node id) that sent the binding. One per stopped batch, counted when the transaction that would have taken the binding aborted. At most 64 origins are named and the rest are summed under `origin="other"`; the series exists at 0 before the first. **Nothing is lost and nothing is repaired by hand:** the batch stops at the binding, is asked for again from the same place, and the creation arriving later releases the batch in the same round. A value that keeps rising for one origin names a member whose stage creation does not reach this node: look at that member's replication before anything else. The OTLP bridge carries the sum as `kimmy.register.waiting_for_stage`; the origin is on the scrape. |
| `kimmy_register_resolve_fallback_total` | Resolutions of a **swapped name** (a replacing `$out`, [ADR-272](decisions.md)) that found the **stored visibility row stale or missing** and answered from the register's events instead. The settle pass keeps one row per name, what the name serves and the newest logical drop in effect, in the pass's own transaction, and a resolution reads it (so a name refreshed once a minute costs the same to resolve on its thousandth swap as on its first) and checks that the physical it names is alive and that the newest event of the name is the one it was decided against. A collection that arrives or leaves deletes the name's row in its own transaction, so a stale row is never left; a name that has events and no row (after a restore, say) is the same fallback until a pass writes it. The answer is right either way, and slower on the fallback. **Expected to read 0 on every member, with one known exception**: a joiner that took a name's events from a member that holds them with no stage row for the name. A snapshot's carry names an event's id from its stage rows and from the collections the joiner already holds, and a fresh joiner holds none, so it stores the events by id, runs no pass and holds no row, and each resolve of that name counts one fallback until the name's next event, taken by a window (the stage's creation, say), runs the pass and writes the row. One route to it is known, and it is narrow: a member that dropped the name, made it again and dropped it again during a replacing `$out` into it, and whose store then went back to before the stage's creation (a volume restored from a backup, or a crash under `coalesced` durability) reads those lost writes back from a peer before its ordinary pull of that round, so until the pull brings the stage's creation it holds the name's events and no stage row; a third member that lacks the stage's creation and pulls a window from it in that interval can take the events with no stage row; and a fresh member that then joins from that third member by a whole-database snapshot is the joiner here. No other route is known: by a window, a push or a snapshot a stage's creation reaches a member, and writes its row, before the events that follow it. Found by reading the code; not yet run. It ends on its own when the stage's creation, or the name's next event, arrives. It is fixed by the id to name table of the next wire change. Otherwise a value that keeps rising names a transaction that changed what a name serves without running the pass for it. Nothing to alert on in itself. This member's own count, not part of any state and not replicated. Also on OTLP as `kimmy.register.resolve_fallback`. |
| `kimmy_snapshot_join_restarts_total` | Whole-database snapshots this member **restarted from their first page**. A snapshot is read in pages and its last page carries the register (the events in effect and every stage row) with the coverage it grants. If the sender buried a stage after the first page read it, by an event that page's coverage does not include, this member holds that stage partly filled and cannot bury it itself, because the event is above what it was granted: the last page is **not applied** (nothing of its carry, no coverage, no burial), the snapshot starts again from page one, and the new coverage includes the event. A stage restarts a snapshot **once**, so the restarts of one snapshot are bounded by the stages the sender buries while it runs; a stage seen a second time completes the snapshot and counts in `kimmy_snapshot_listed_stages_left_total`. **Expected to read 0 on a quiet cluster.** A value that keeps rising names a sender that swaps a name faster than a snapshot of it can be read (a replacing `$out` run in a loop against a member that is joining). The warning that goes with each restart names the number of stages. This member's own count, not part of any state and not replicated. Also on OTLP as `kimmy.snapshot.join_restarts`. |
| `kimmy_snapshot_listed_stages_left_total` | Stages a snapshot's last page **listed as not alive at the sender** that this member **left standing** (it holds the stage's collection after the register's passes, or holds none of it) and did **not** restart the snapshot for, because no event above the coverage explains the sender's burial: the sender buried a hidden collection by a plain drop, or the stage already restarted this snapshot once. The snapshot completes; this member keeps the stage's creation row, and holds no tombstone for it or a collection that no later event will remove. Each is warned about once. **Expected to read 0.** This member's own count, not part of any state and not replicated. Also on OTLP as `kimmy.snapshot.listed_stages_left`. |
| `kimmy_register_life_burials_total{by}` | Standing lives the register **buried**, by the route that buried them ([ADR-272](decisions.md) decision 6). A member that dropped a name, or met its drop, before it knew of a swap may make the name again. When the swap's stage, **created below that drop**, reaches it, the drop is the swap's (as it is on every member that knew of the swap before the drop reached it), and the life it made is buried, with its documents. `seed`: the member met the stage after the drop, and the drop it holds as a tombstone became a logical drop of the name over the life. `drop`: the member held the stage first, made the name again, and then met the drop, in a window, in the register a snapshot carried, or as a drop it had known ahead of its position and a window or a grant released. A newer event of the name that is already in effect above the drop would bury the life all the same, and is counted too. The warning names who asked for the drop (`asker`: `stage_creation`, `binding`, `event_without_a_stage` or `drop`), which tells an ordinary `$out` replacement from the loss of a life made without knowing of one. That is the loss the ADR names (lost and reported), made the same on every member so that members that meet the same entries in different orders end alike: the count and the warning that carries the drop's stamp and the life's creation are the report. A life made after a **database's** drop is never buried this way. **Expected to read 0** on a cluster whose members all know of a swap before a client makes its name again; a value that rises names a name that was made again by a member the swap had not reached, and its warning names which. This member's own count, not part of any state and not replicated. Also on OTLP as `kimmy.register.life_burials.seed` and `kimmy.register.life_burials.drop`. |
| `kimmy_register_hidden_creations_total` | Creations of a collection that this member **took from a peer and whose name the register then hides**: the name answers `NOT FOUND` here for the collection just made, because a drop of the name that is in effect on this member is above it, while a member that did not meet the swap in this order **serves** the collection ([ADR-272](decisions.md) decision 5). The trigger is a three-way race inside one replication lag: one member starts a replacing `$out` into a name, a second member drops the name, and a third, having heard neither, drops the **database** and makes the name again. A member that learned of the swap before the database's drop holds register events (the drop of the name, and the ordinary drop that the database's drop writes beside it, which a member holding events takes as a logical drop), and they hide the new collection; a member that took the database's drop first refuses the stage as history, never learns of the swap, and serves it. The members then disagree for good: the one that answers `NOT FOUND` still holds the collection, so anti-entropy's existence check finds nothing to repair. It is counted on the member that answers `NOT FOUND`, where it takes the creation in a window of entries, and not on the member that serves it; the warning names the collection, the creation's stamp, the stamp of the newest logical drop of the name (the event that hides it) and where the creation came from. A collection made by this member's own client is not counted (a seed that buries one is counted by `kimmy_register_life_burials_total{by="seed"}`), nor is one a drop buries after it was made (`by="drop"`), and a snapshot page cannot make one: a page's definition of a name the register hides is judged through the register, and the carry's burial of a standing life is the `drop` count. **Expected to read 0**; a value above 0 names a member that answers `NOT FOUND` for a name another member serves. **Remedy:** copy the collection's data off the members that serve it, and then re-create the collection on a member that answers `NOT FOUND`. Every member then serves the new, empty collection, and what the other members held is buried, so the copy must come first. Run on three members that held the three states, it brought all three to the one collection. Database drops now settle every swapped name through the register function, so the three-way race above converges without leaving a hidden creation behind; this counter remains as a defensive tripwire expected to stay 0. This member's own count, not part of any state and not replicated. Also on OTLP as `kimmy.register.hidden_creations`. |
| `kimmy_sync_reserved_names_refused_total` | Creations of a collection that this member **refused because the name is one the atomic `$out` swap reserves** ([ADR-272](decisions.md)) and nothing makes it the swap's: a name that contains `.__stg.` and a creation with no stage's information, or one that contains `.__rc.` and no parseable recreation stamp. A client cannot make either name (the API and the engine refuse it on the name alone), so one that arrives, in a replicated entry or in a snapshot page's definition, comes from a member whose own check was bypassed; it would stand as a hidden collection the register knows nothing of, and a backup refuses it as damaged. It is refused where it arrives, with a warning that names the collection and where it came from, and what follows it in the window or the page goes on (the entry counts as a refused entry in the sync outcome). **Expected to read 0.** This member's own count, not part of any state and not replicated. Also on OTLP as `kimmy.sync.reserved_names_refused`. |
| `kimmy_snapshot_documents_skipped_total{within_grant}` | Documents a snapshot page carried that this member **skipped** because it holds no collection for them and has no tombstone to say the collection is gone, by `within_grant`: **`true`** when the document's stamp is at or below the snapshot's grant, so nothing will serve it again (a physical of a swapped name this member never held, or a vector shadow whose parent was buried, are the known cases and are harmless), **`false`** when it is above the grant, which the entries route serves. The page still applies: a skip does not fail a join, because failing would stall it for good. The skip is also logged at `warn` with the collection id. **Expected to read 0 on a join**; a value that rises names a snapshot whose documents arrived without their collection, and `true` is the one that loses data. This member's own count, not part of any state and not replicated. Also on OTLP as `kimmy.snapshot_documents_skipped.true` and `.false`. |
| `kimmy_snapshot_register_carry_bytes` | The size, in bytes, of this member's **swap register carry**, measured directly from its register tables without copying row bytes, on every member (at startup, on every retention pass including right after swap register compaction, and when a snapshot is served, so it is not 0 on a member that has served no snapshot; a scrape reads the value last measured and does not measure the register, so between passes it can trail the register's growth): the events in effect, stage rows, post-drop rows, compacted `OUT_LATE_FROM` rows, and the names rows that ride with them (an uncompacted stage row and binding make about 365 bytes). **The named warning budget is 63 MiB (about 180,000 uncompacted swaps cluster-wide at about 365 bytes each)**; retention compacts buried, superseded `REGISTER`, `REGISTER_STAGES`, and unreferenced `REGISTER_NAMES` rows strictly older than `storage.tombstone_retention_secs` (preserving the visible head, its floor event, parked events, live stages, and compact `OUT_LATE_FROM` rows for late-write detection), shrinking per-swap carry from about 365 bytes to roughly 140 bytes per compacted swap (note that compacted `OUT_LATE_FROM` rows are still retained and carried on the last page, so growth is reduced rather than bounded constant). At a **quarter** and at **half** of that budget the member logs a `warn` (each threshold rate-limited independently to at most once an hour) naming the bytes, stage rows, and events: a join still works and takes longer. A member cannot join by snapshot while the swap register's carry exceeds one page (63 MiB): the join is refused until the register is paged. This member's own measure, not part of any state and not replicated. Also on OTLP as `kimmy.snapshot_register_carry_bytes`. |
| `kimmy_register_compacted_total{table}` | Swap register rows removed by retention compaction, by `table`: **`events`** (`REGISTER`), **`stages`** (`REGISTER_STAGES`), and **`names`** (`REGISTER_NAMES`). Retention runs member-locally under `storage.tombstone_retention_secs`, skipping while an inbound snapshot pull is in flight, and compacts only buried, superseded events strictly below the tombstone cutoff (keeping the currently visible head, its floor event below the cutoff, any parked events, any physical still owed by the drop purger or with pending loss records, any live stage or stage within its effective deadline plus clock skew, and all referenced names rows). Advances `kimmy_gc_tombstone_horizon_seconds` in the same commit and refreshes `kimmy_snapshot_register_carry_bytes` immediately. Always three series, each `0` until compaction removes rows. This member's own count, not part of any state and not replicated. Also on OTLP as `kimmy.register_compacted.events`, `kimmy.register_compacted.stages`, and `kimmy.register_compacted.names`. |
| `kimmy_snapshot_pull_age_seconds{peer}` | Age, in seconds, of each **held whole-database snapshot pull** (register repair, replay state pull, or ordinary snapshot), measured from the commit of its first page and keyed by peer node id. No sample is emitted when no whole-database pull is held; the begin timestamp is stored on the cursor row so the age survives restarts. An old age that keeps rising means the pull is continuously landing pages without completing (for example rows arriving ahead of the cursor faster than the walk, or repeated join restarts), which idle-time stall detection does not catch. Also on OTLP as `kimmy.snapshot.pull_age` (maximum age in seconds across held pulls; 0 when none is held). |
| `kimmy_out_swaps_total` | Replacing `$out` swaps (the binding of a stage to its name, [ADR-272](decisions.md)) that this member **applied live**: a binding that took effect on this member, in a committed transaction, and was the event the name answered from when the register's pass ended. **Counts none** for a binding that took effect and is not visible (its stage is not alive here, or a newer event is already visible), and none for a swap that arrived inside a snapshot grant's settle pass, which was not applied live. **Once per binding**, and a binding is stored once per member for good, so a restart does not count it again. **This member's own count**: a member that meets an older binding after a newer one counts the older, a member that meets them the other way round counts only the newer, so two members can differ and a signal must not compare the count across members. |
| `kimmy_out_buried_total{cause}` | Physicals of a replacing `$out` that this member **buried**, by cause, **one per physical this member held** (a physical it never held counts none). **`bound_out`**: a later event of the name became visible and the loser rule buried this one, the identity of the swapped name included. **`doomed`**: a stage with no binding in effect whose deadline is below the visible event, which no event can ever make visible, buried with the event that proves it. **`drop`**: a drop buried it: a logical drop of the name buried the physical the name answered from (inside the register's pass, a grant's included), and a stage buried by a drop of its **name or of its database** counts here too, **by whichever route the drop arrives** (a local or replicated window, the database's sweep, or a snapshot page), since all of them bury a held stage through the one place a drop is applied. **`orphan`**: a stage its creator abandoned before binding it (`AbandonStage`): its writer found the stage of its own origin unbound at a start, after the replay of its own origin settled; it is buried at the abandon's stamp, here and on every member that meets the abandon in position with no binding of the stage below it. The cause is read from the register when the burial is made and is not stored. **Counted by the commit that finished the burial**, never by the pass that decided it, so a transaction that failed and was delivered again counts once. Always four series, each `0` until it moves; no `other`. A replicated apply and the local path count alike. This member's own count. Also on OTLP as `kimmy.out_buried.bound_out`, `kimmy.out_buried.doomed`, `kimmy.out_buried.orphan` and `kimmy.out_buried.drop`. |
| `kimmy_out_loss_records_total{kind}` | Loss records of a replacing `$out` that this member **minted**, by kind: **`late_write`** (a write addressed to a collection a replacing `$out` replaced, found by this member: it arrived after the replacement or was already held when the replacement arrived) and **`snapshot_delete`** (reserved, always `0`). Both series are present from the first scrape, so a rate over them is defined. An event on this member, not a count of distinct records (`kimmy_loss_records_refused_total` says which records were not kept). |
| `kimmy_out_loss_records_dropped_total{reason}` | Loss records of a replacing `$out`'s lost `field` cells that this member did not keep, by `reason`: `outranked` (a cell that its document's window of `K` leaves out: this member makes no record of it, and tells nothing of it) and `evicted` (a record held that a cell the window prefers put out of it). It counts judgements: a key judged again, by another route, is counted again. `K` is the one the collection the lost write was addressed to was created with (`storage.loss_records_per_document`). A `document` collection's records are never counted here. Both series are present from the first scrape. An event on this member, not a count of distinct records; in no state and not replicated. A steady rate says that late writes are making more lost cells of a document than `K` keeps: raise `storage.loss_records_per_document` for collections created afterwards. Also on OTLP as `kimmy.out_loss_records_dropped.outranked` and `kimmy.out_loss_records_dropped.evicted`. |
| `kimmy_out_vector_config_discarded_total` | Replicated **vector configurations and removals of one** that this member **discarded** because a replacing `$out` ([ADR-272](decisions.md), decision 12) has swapped the name: a swapped name keeps no vector configuration in this release, and the entry is consumed, warned about with the collection's name and not appended, and no shadow is made. **Counts deliveries**: an entry that arrives twice (a push and a pull that overlap can do it, since a discarded entry is not appended) counts twice. A configuration of a name that only has a stage held, or a binding known ahead of its position, is **applied** and counts none, so an abandoned `$out` leaves the configuration where the client put it. This member's own count, in no state and not replicated; `0` until one is discarded. |
| `kimmy_append_only_replicated_mutation_total` | Replicated non-insert mutations (`update` or `replace`) that this member **applied** to an `appendOnly` collection (for example, when a concurrent collection creation race wrote an update on a peer before collection options converged). Leaderless replication never refuses an arriving write; the entry is applied, logged at `WARN`, and counted once when its transaction commits. Replicated inserts, `ddl`-authorized deletes, TTL expiries, and snapshot transfers are not counted here. This member's own count, in no state and not replicated; `0` at rest. Also on OTLP as `kimmy.append_only.replicated_mutation`. |
| `kimmy_out_target_changed_total{what}` | Replacing `$out` binds this member **aborted with `409 out_target_changed`** because the target collection changed while the hidden stage was built ([ADR-272](decisions.md)), by what changed: **`dropped`** (the target collection or its database was dropped), **`options`** (merge policy, `append_only`, conflict retention/cap, or validator changed) and **`indexes`** (an index was added, dropped or changed, or the target was created while absent). Does not count `503 swap_in_progress` refusals when a parked logical drop or recreation supersedes the target. Always three series, each `0` until it moves. This member's own count, not part of any state and not replicated. Also on OTLP as `kimmy.out_target_changed.dropped`, `kimmy.out_target_changed.options` and `kimmy.out_target_changed.indexes`. |
| `kimmy_out_unbound_stages` | Alive **staging copies of a replacing `$out`** ([ADR-272](decisions.md), decision 15) held on this member that no valid binding known here (in effect or parked) names. A stage that this member serves its name from is bound, and is not counted. **Per member**: each member can differ, because a member that holds a valid binding does not count the stage, so read every member. `0` at rest; rises while a replacing `$out` is staging or when a member is lost before binding its stage, and falls back to `0` once the stage is bound, abandoned, or buried by a later `$out`, drop or creation of its name made after its deadline. A scrape reads what the member last measured, which it does at start, in each retention pass and after each commit that changes the register (a stage's creation, binding, abandon or burial, from a client or from a peer), and reads no stage. Also on OTLP as `kimmy.out_unbound_stages`. |
| `kimmy_out_oldest_unbound_stage_age_seconds` | **Seconds past its deadline**, on this member's clock, of the **oldest alive unbound `$out` stage** held on this member ([ADR-272](decisions.md), decision 15): this member's clock minus the earliest deadline held, `0` while every stage is within its deadline, and `0` when none is held. A running `$out` is within its deadline, so it reads `0`; a stage past its deadline is an orphan waiting for a later `$out`, drop or creation of its logical collection. **Per member**: read every member and **alert on this above `0`**, sustained for a few minutes (or above a margin you choose). A stage whose deadline was set low is flagged as soon as it passes it, and one set high is not flagged until it does. Inspect `GET /v1/db/{db}/coll/{coll}/describe` for `unboundStages`. **A stage whose logical name was dropped within its deadline is not in describe, which answers `404`**: only this gauge shows it, and the removal is to create the name again or to run the `$out` again. Also on OTLP as `kimmy.out_oldest_unbound_stage_age`. |
| `kimmy_out_unbound_stage_bytes` | Stored bytes across all **alive unbound `$out` stages** on this member ([ADR-272](decisions.md), decision 15); `0` when none is held. **Per member**, and **as last measured**: the member runs a one-time background measurement of persisted unbound stages right after start (off the open path, so start-up and `/readyz` do not wait for it, including when `storage.gc_interval_secs = 0`) and reads every row of each unbound stage again at the end of each retention pass (`storage.gc_interval_secs`, 10 minutes by default), after the pass has collected what it collects, and never synchronously at open, on a commit or on a scrape. Persisted unbound stages therefore reflect their stored bytes promptly after restart without waiting for a retention interval; a stage created while the node is running reads `0` until the next retention pass (or for as long as retention collection is disabled), and a stage that is still filling reads what it held at the last pass. Which stages are unbound, and so the count and the age, are measured at open and refreshed per touched logical name on each commit that changes the register or a stage. It counts the **keys and values of `DOCS` only**: no index entries, oplog or page overhead, so it is a lower bound of the disk a stage holds and not a figure to size the disk by. Also on OTLP as `kimmy.out_unbound_stage_bytes`. |
| `kimmy_clock_hlc_lead_seconds` | How far this member's **logical clock leads its own physical clock**, in whole seconds rounded up (0 when it does not). A gauge, read at scrape. Replication cannot push it past `storage.max_clock_skew_secs`, because every replicated stamp is held to that bound before it is witnessed; so a value above it is a member whose own clock ran ahead (a clock that was set back, or a restore of a member whose clock was ahead). Every other member holds back its entries until they are due, and this member **refuses its own schema changes** (and a replacing `$out`) with `503 clock_ahead`, naming the lead, so that a client retries on another member; ordinary writes are not refused. **Alert on it above `storage.max_clock_skew_secs`.** The runbook: fix the member's clock, and if the lead is long, wipe the member's data and rejoin it ([ADR-272](decisions.md)). Also on OTLP as `kimmy.clock.hlc_lead`. |
| `kimmy_clock_own_stamps_refused_seconds` | How long, in whole seconds rounded up, a **live peer is still known to refuse this member's entries** because their clock is past that peer's `storage.max_clock_skew_secs`, on this member's clock (0 when none does). A gauge, read at scrape. It is set when a peer's answer to a push says it stopped at an entry of this member for its clock (the answer carries how long, on the peer's clock), and ends when a later push to that peer went through or the time passes. While it is above 0 this member's schema changes (and a replacing `$out`) are refused with `503 clock_ahead`, naming the peer and the time. The usual cause is a peer whose clock is behind: check the clocks. Also on OTLP as `kimmy.clock.own_stamps_refused`. |
| `kimmy_sync_held_marks_released_total` | Entries this member held as *state* — written by a snapshot page, a carried delete or a scoped repair, above the vector it advertises — that then arrived in a sync window served contiguously from this member's position and were **released**: the mark removed and both vectors raised over the entry ([ADR-169](decisions.md)). One per entry, counted when the batch that released it commits, so a release rolled back with a failed batch is not counted and a second delivery of the same entry adds nothing. **Read it beside `beyond_advertised` above.** A member pulling from one that holds entries leaves them under `beyond_advertised` until they are released, and that label also counts the ordinary race, so a few there and a stop cannot say which happened; this series rising on the member that held them, over the same minutes, is the release. 0 on a member that has never held anything as state, and after a snapshot it rises as the snapshot's entries arrive as history. Nothing to alert on: an entry that stays held is not counted here, and shows instead as `beyond_advertised` on its peers that does not stop |
| `kimmy_sync_held_marks` | A gauge: entries this member holds as *state* right now — written by a snapshot page, a carried delete or a scoped repair above the vector it advertises — and still waiting to arrive as history in a sync window contiguous from this member's position, which releases them ([ADR-169](decisions.md)). Read at scrape from the count the table keeps, so it costs nothing however large. **What non-zero means**: this member holds entries it cannot yet serve a contiguous window over. After a snapshot that is ordinary, and it falls as the entries arrive and `kimmy_sync_held_marks_released_total` rises. Non-zero and not falling over many rounds is a member whose peers are not serving those entries; while it is non-zero, each of this member's pulls names the entries to its peers as spans, and a peer walks its oplog across each span to serve it ([ADR-172](decisions.md)), so a member reading non-zero is also one whose peers do that reading. 0 on a member that holds nothing as state. Not split by origin, which would take a walk of the table |
| `kimmy_sync_repair_rounds_total` | Sync **pulls** spent on the **count half's** repair against a peer ([ADR-148](decisions.md)); a document or definition repair ([ADR-237](decisions.md)) is not counted here and has its own series (below), so a divergence the digest repairs does not read as a count repair. A count repair is counted one per tick except while a tick is draining a backlog, when it is one per pull the drain made ([ADR-157](decisions.md)): re-serving its oplog from the lowest of a divergent collection's creation, its incarnation floor and its drop tombstone (0.50.0, [ADR-236](decisions.md)), window by window until it has passed what this member had when the repair began, or pulling its snapshot of that one collection — a page per commit, resumed on the next round from the last page applied when one round's budget is not enough ([ADR-152](decisions.md)). Each of these pulls comes after one for what is new at the peer, so a long repair does not hold that up, and a repair of a collection that both members turn out to hold alike ends early, with the `INFO` line `repair ended early` ([ADR-324](decisions.md)). Rises after `kimmy_sync_divergent_collections` goes above 0, or after a batch stops at a collection this member lacks, and stops when the repair is done — so a burst here followed by the gauge returning to 0 is the repair working. A snapshot of a large collection is several rounds of this with an `INFO` line per round saying how many pages and documents landed and where the cursor stands; that is the repair working too. Rising steadily while the gauge stays above 0 with no page landing is a divergence the repair cannot close: a repair is abandoned after three rounds that apply nothing, the same collection is repaired again at most once every sixty **contacts** with that peer — a contact being a peer per tick however many pulls the tick made at it, so five minutes at the default interval — and the warning at the time names it and the peer. One cause of that state is worth knowing because no other page names it. A count divergence in a collection this member holds is repaired by re-serving the peer's oplog from the lowest of the collection's creation, its incarnation floor and its drop tombstone, and where the peer's delete of a document this member still holds is in that window the repair removes it — the ordinary case. Where it is not, the peer answers below its retention horizon and the fallback is the peer's snapshot of **that collection** (0.50.0, [ADR-236](decisions.md); before it, a whole-database snapshot, which also marked this member catching up), which since [ADR-167](decisions.md) carries, on each page, the peer's document tombstones in the range that page walks, and removes the document here through the same last-writer-wins check a replicated delete goes through. Before it — and on any pair where one end has not rolled, since the field is defaulted — the snapshot carried no document tombstones and granted this member coverage of the peer's history, so the delete was below what any peer would serve, the document stayed here for good, and the count half went on reporting that collection at every probe of it ([ADR-155](decisions.md)). A delete older than the peer's `storage.tombstone_retention_secs` has no tombstone left to carry, so it still does not travel. **A drop does not start a repair round**, by either of the two routes into one, for as long as the tombstone is retained. The check no longer reports a collection this member dropped while a peer still holds the incarnation that was dropped; and a batch cannot stop at one either, because an entry addressed to a collection this member holds a tombstone for is history rather than a member that cannot place it — which is why the `unknown_collection` label above does not move for a drop, save for the definition stamped after it that the label's exception names. So a drop replicating through the cluster moves neither `kimmy_sync_divergent_collections` nor this counter. It used to move both, and the repair it started brought the dropped collection back ([ADR-155](decisions.md)) |
| `kimmy_sync_count_repair_outcomes_total{result}` | Count-repair outcomes of special dispositions. **`hidden_physical_refused`**: count-repair fallbacks on a held hidden physical collection (stage or recreation) that refused to send a scoped snapshot because register physicals never travel by scoped pull ([ADR-272](decisions.md)); where the replay falls past horizon, a whole-database pull is planned instead (answering `503 catching_up` until the pull completes or stalls), one `WARN` per `(peer, collection)` per run, and the finding stays in `kimmy_sync_divergent_collections`. Expected 0. On OTLP as `kimmy.sync.count_repair_outcomes.hidden_physical_refused` |
| `kimmy_sync_register_holes` | Distinct register physical collection ids that the existence half learned this member has no record of while already covered past their creation, and still holds no record of ([ADR-272](decisions.md)). Expected 0; falls as soon as a record arrives by any route. One `WARN` per `(peer, id)` per run. On OTLP as `kimmy.sync.register_holes` |
| `kimmy_sync_register_stops` | `(peer, collection id)` pairs whose replication currently stands stopped at an entry into a missing register physical created within this member's coverage ([ADR-272](decisions.md)). Expected 0; falls when a record arrives by any route or when the peer leaves the live member list. On a member with no member list, or while the list is empty, this gauge cannot tell that a peer has left: a stop with a departed peer stays counted until this member restarts. On OTLP as `kimmy.sync.register_stops` |
| `kimmy_sync_register_answer_above_vector_total` | Scoped register physical answers whose creation stamp sat above this member's witnessed vector; counted apart and not remembered as a hole. Expected 0. On OTLP as `kimmy.sync.register_answer_above_vector` |
| `kimmy_register_findings_total` | Confirmed register divergences found by the register detector, the hidden-physical stop door, or existence-half escalation ([ADR-272](decisions.md)), including confirmations that write state-held rows without queuing a repair because every peer listing the fact holds it parked or holds a drop outside its serving coverage. Expected 0 in health. On OTLP as `kimmy.register.findings` |
| `kimmy_register_repair_failed_total` | Pending register repairs that did not discharge on a completed whole-database pull, were released by the gate for not moving, or stalled on a hidden-physical count repair ([ADR-272](decisions.md)). Expected 0, with one non-fault case: a drop fact collected by retention between a peer's confirmation answer and the pull's page. On OTLP as `kimmy.register.repair_failed` |
| `kimmy_register_peer_lacks_total` | Register detector exchanges where the peer lacked a covered register fact that this member held; the peer runs its own detector. On OTLP as `kimmy.register.peer_lacks` |
| `kimmy_register_not_compared_total` | Register detector exchanges whose drop-fact part was not compared because the peer's tombstone horizon sat above the asked drop bound; uncollected register facts are still compared. On OTLP as `kimmy.register.not_compared` |
| `kimmy_register_state_compared_total` | Databases whose applied register state hash was compared at an equal coverage cut by the observe-only state check (databases where any collection owes a sweep, or still stands awaiting the burial its database's drop owes it, are not compared). On OTLP as `kimmy.register.state_compared` |
| `kimmy_register_state_differs_total` | Databases whose applied register state hash differed at an equal coverage cut in the observe-only state check ([ADR-272](decisions.md)), **counted only when a second comparison with the same peer confirms it**: a first difference makes the database a suspect (logged at `DEBUG`), and the count and the `WARN` come when the next comparison with that peer, at any equal cut, still differs for it. A comparison in which both members hashed the database and found it equal clears the suspect; one that does not run, or that either member skipped for an owed sweep, leaves it. A suspect lapses when the database is dropped here, after an hour with no comparison finding it different, and when the peer has been gone from the member list for the member grace. Expected 0; observe-only and plans no repair. On OTLP as `kimmy.register.state_differs` |
| `kimmy_register_state_skipped_busy_total` | State checks this member did not run, as asker or as answerer, because it was applying a change that can alter the applied register state while it hashed: a sync window or batch holding a schema change, a snapshot pull (from its first page to its last, read from its stored progress, so a pull a restart left part way through counts until it completes), or a local database drop. Such a change lands over more than one commit, so a member in the middle of one sits at the witnessed vector of a member that has finished it, or not begun it, with a different state. A window of document writes alone does not count here. Rising under schema-change load is expected. On OTLP as `kimmy.register.state_skipped_busy` |
| `kimmy_sync_reset_ticks_total` | Sync ticks scheduled by a reset rather than by `cluster.sync_interval_secs` ([ADR-195](decisions.md)): the previous tick ended a peer's contact still draining — truncated, and genuinely advancing — and this one resumed it at once instead of waiting out the rest of the interval. Rising steadily, tick after tick, is a peer with a backlog deep enough to fill every tick's budget; it stops once that peer catches up or the contact instead hits the pull ceiling, which is never resumed this way. Each reset tick also logs a `DEBUG` line |
| `kimmy_cluster_push_notify_sent_total` | Best-effort `Notify` wake-up hints sent to live peers after local commits (`cluster.push_notify_enabled`). Each hint carries only the origin node id and latest HLC, with at most one hint in flight per peer. On the OTLP bridge, `kimmy.cluster.push_notify.sent` |
| `kimmy_cluster_push_notify_coalesced_total` | Local commits or in-flight push-notify hints coalesced into the trailing-edge `cluster.push_notify_debounce_ms` window (or drained together in a single batch, or suppressed while a hint to a peer was already in flight or cooling down after failure) rather than sent individually ([ADR-292](decisions.md)). On the OTLP bridge, `kimmy.cluster.push_notify.coalesced` |
| `kimmy_cluster_push_notify_woke_pull_total` | Pull ticks woken early by an inbound authenticated `Notify` hint whose HLC was strictly ahead of this member's witnessed watermark for that origin, subject to existing backoff, catch-up, drain, and whole-pull gates. Periodic pull anti-entropy remains the sole correctness mechanism. On the OTLP bridge, `kimmy.cluster.push_notify.woke_pull` |
| `kimmy_sync_pull_seconds{phase}` | Histogram of where each sync **pull** of a peer's oplog spent its time, split three ways so that a slow replica can be traced to the right cause ([ADR-175](decisions.md)). **`serve`**: from asking the peer for a window to holding it — the peer walking its oplog, and the wire. **`wait`**: applying the window, time spent queued for this member's single writer behind whatever else was writing on it — client writes, a bulk, a retention pass; `kimmy_write_lock_held_seconds{holder}` names what it queued behind. **`apply`**: applying the window, less that wait — each entry's work, the commits and their appends to the commit log, timed from inside the apply itself so a moment spent handing this node's async worker off to run it (`block_in_place`, on a busy multi-thread runtime) is not misread as the apply path being slow. That handoff, when it takes a measurable moment, reads in neither `apply` nor `wait` — real time, but neither this batch's own work nor a wait for the writer: if a pull's total time grows while none of the three phases accounts for it, look before the apply (the runtime handoff) rather than at the apply path. The three named phases add up to the pull's measured phases, not necessarily its whole wall time. One observation per pull, of each phase, including a pull whose round went on to fail after the window was applied; a snapshot page is not a pull and is not observed, and its apply time reads nowhere: a snapshot's progress is in the log: the `snapshot left to resume on the next round with this peer` line from a round that ends on its page budget with the snapshot unfinished, and the `caught up from a snapshot` line at the end. `kimmy_sync_held_marks` rises as its pages land, counting entries held rather than progress; `kimmy_sync_repair_rounds_total` moves when the snapshot is a repair's, including a replay repair whose floor is below the peer's retention horizon and so falls back to the peer's snapshot of that collection (0.50.0, [ADR-236](decisions.md); before it, a whole-database snapshot), and not for a member catching up from below that horizon with no repair planned. A pull whose apply fails is not observed either ([ADR-177](decisions.md)), and its rounds are bounded by their page budget in wall time ([ADR-152](decisions.md)). Buckets run from 1 ms to 15 minutes: a replicated batch waits for the writer without a time limit, so `wait` can run as long as whatever holds it. **How to read it for a replica that is slow to land writes**: `kimmy_sync_contacts_total{ended="budget"}` rising says the drain ran out of tick; whichever phase's `_sum` grows fastest over the same window is where the tick went. `apply` growing with `kimmy_sync_pulled_entries_total`, and `rate(kimmy_sync_pull_seconds_sum{phase="apply"}) / rate(kimmy_sync_pulled_entries_total)` — the cost of one entry — higher than it was on an earlier release, is the apply path itself. `wait` growing is the writer being busy with something else. `serve` growing is the peer or the network. `budget` rising with every phase's `_sum` flat is time a contact spends outside its pulls — the version exchange before a pull and the divergence check after the last — and no phase measures that. On the OTLP bridge the sums are `kimmy.sync.pull_seconds.serve`, `.wait` and `.apply`, and the count they share is `kimmy.sync.pulls` |
| `kimmy_sync_pulled_entries_total` | Entries sync pulls carried from peers, whatever became of each: applied, superseded, a schema change, or left for a later window ([ADR-175](decisions.md)). Its use is as the divisor above: apply time per entry does not depend on how the entries were batched, so it compares across releases and loads where a per-pull time does not |
| `kimmy_sync_entry_wait_seconds` | Histogram, one observation per pull, of how long the **oldest entry the pull carried that this member did not already have** had been waiting when the pull arrived: its origin's timestamp against this member's clock ([ADR-175](decisions.md)). This is the time an entry spends before any pull picks it up: waiting for the next tick, which `kimmy_replication_lag_seconds` reads 0 through, or behind a backlog. On a keeping-up cluster it sits below `cluster.sync_interval_secs` plus a pull; above that, entries are queuing. Only entries this member lacked count, so a repair re-serving old history does not read as a long wait. Buckets run from 100 ms to an hour. It compares two members' clocks, so skew shifts it by the skew; a wait that would come out negative is not observed here but counted in `kimmy_sync_entry_wait_ahead_total`. On the OTLP bridge its sum is `kimmy.sync.entry_wait_seconds` and its count `kimmy.sync.entry_waits` |
| `kimmy_sync_entry_wait_ahead_total` | Pulls whose oldest lacked entry had a timestamp *later* than this member's clock when it arrived, so its wait could not be measured ([ADR-175](decisions.md)). A peer's clock, or a clock its stamps picked up, runs ahead of this member's. Counted rather than recorded as a wait of zero, which would look like entries arriving instantly. **Rising steadily is clock skew between members**, and `kimmy_sync_entry_wait_seconds` is missing the pulls counted here |
| `kimmy_sync_contacts_total{ended}` | A sync tick's contacts with a peer, by how each ended ([ADR-175](decisions.md)). **`caught_up`**: the last pull did not come back truncated, so there was nothing more to pull at once. It does not mean nothing is waiting: what the peer wrote after its window was served waits for the next tick. A batch stopped at a collection this member lacks also ends here, and `kimmy_sync_entries_skipped_total` says so. **`budget`**: a pull came back truncated and the next would not have fitted in what was left of the tick ([ADR-157](decisions.md)), so a backlog was carried into the next tick. **`ceiling`**: truncated with time left, after the most pulls one contact may make. **`failed`**: a pull failed, which `kimmy_sync_failures_total` counts too. **Alert on `budget` rising for several minutes**: that is a backlog that outlives the tick, and `kimmy_sync_pull_seconds` says where the tick's time went. `caught_up` alone, with a long `kimmy_sync_entry_wait_seconds`, is entries waiting for the tick, not a slow apply. On the OTLP bridge, `kimmy.sync.contacts.caught_up`, `.budget`, `.ceiling` and `.failed` |
| `kimmy_sync_served_windows_total` | Windows of this member's oplog it walked for peers pulling from it ([ADR-176](decisions.md)), including a window too large for one frame, which the peer is then asked to take in fewer entries. The serving half of `kimmy_sync_pull_seconds{phase="serve"}`, measured on the member that did the serving, so a member that every other member pulls from can see what that costs it. On the OTLP bridge, `kimmy.sync.served_windows` |
| `kimmy_sync_served_entries_total` | Entries those windows carried ([ADR-176](decisions.md)). Counted when the walk finishes, so a window too large for one frame, which is walked and then answered by asking the peer for fewer, is counted here and not received by the peer; otherwise it tracks what the pullers' `kimmy_sync_pulled_entries_total` say they received. On the OTLP bridge, `kimmy.sync.served_entries` |
| `kimmy_sync_serve_passed_entries_total` | Entries the walks examined and did **not** serve — almost all passed over because the pulling peer already holds them ([ADR-171](decisions.md)), the rest never served to a peer ([ADR-176](decisions.md)). **A walk costs what it examines, not what it sends**: this plus `kimmy_sync_served_entries_total` is the walk's work, and this growing much faster than the entries served is a member reading its oplog to send little. On the OTLP bridge, `kimmy.sync.serve_passed_entries` |
| `kimmy_sync_serve_walk_seconds` | Histogram, one observation per served window, of how long this member took to walk its oplog for it, the wire not included ([ADR-176](decisions.md)). Buckets from 100 µs to 30 s. Its count is `kimmy_sync_served_windows_total`. On the OTLP bridge its sum is `kimmy.sync.serve_walk_seconds` |
| `kimmy_sync_serve_walk_read_seconds_total` | Seconds the walks spent reading pages of the storage file its cache did not hold ([ADR-176](decisions.md)): **the serving load on this member's disk**, which competes with its own writer's `read` component above. Rising here in the same window as `kimmy_write_lock_held_component_seconds_total{component="read"}` per hold rises is a member whose serving and writing are contending for one disk. On the OTLP bridge, `kimmy.sync.serve_walk_read_seconds` |
| `kimmy_sync_serve_walk_read_bytes_total` | Bytes those reads returned ([ADR-176](decisions.md)). On the OTLP bridge, `kimmy.sync.serve_walk_read_bytes` |
| `kimmy_sync_serve_walk_path_total{path,walk}` | Windows this member served, by the kind of request that asked (`walk`: `serve`, a peer's pull; `push`, the push a schema change's confirmation makes) and the path that read them ([ADR-197](decisions.md)). **`keys`**: from the keys of the arrival index, reading a body only for an entry served or withheld: what a request that names what the peer already holds takes, and about twenty times fewer pages than reading the oplog. **`linear`**: the whole oplog, which a request that names nothing held always takes. **`fallback_length`**, **`fallback_missing_body`** and **`fallback_error`**: the key walk found the oplog and its arrival index disagreeing (a different number of rows; a key with no body; or an index key or a body that could not be read) and the linear walk answered instead, in the time the window had left. A nonzero fallback is a bug or damage, not load: it is logged once per ten minutes, and the window served was correct. A store found damaged by the open's verification walk is repaired in that open (the arrival index is repaired from the oplog before the node serves, every surviving position kept), so a fallback on a running member points at damage that came after. On the OTLP bridge, `kimmy.sync.serve_walk_path.<walk>.<path>` |
| `kimmy_violations_table_ready` | Gauge. `1` when the unique-violations table is complete through the oplog's tail and `GET …/violations` reads it, so a call reads that collection's records and not the retained oplog ([ADR-200](decisions.md)). `0` while the table is being completed: after an open that found it behind, a background pass in the retention collector reads the oplog from where the table stands, a stretch at a time and never inside the writer, and `GET …/violations` calls walk the oplog meanwhile, until the pass is done. **Most restarts find it behind**: `through`, the point the table is complete through, moves only in a retention pass (every `storage.gc_interval_secs`), so any restart of a store with writes since the last pass rescans that stretch, about one pass interval of writes, and a scan that finds nothing makes no commit ([ADR-200](decisions.md)). The other causes are a build that does not know the table having written in between, a rewind by one, and a store from before the table. Alert on `0` for longer than a backfill should take (about the time of one walk of the oplog), not on `0` at start. Not ready when `storage.gc_interval_secs` is 0, because the pass runs in the retention collector. On the OTLP bridge, `kimmy.violations.table_ready` |
| `kimmy_violations_backfill_rows_total` | Oplog rows the completing pass has read since start; flat at 0 on a store whose table was ready at open. On the OTLP bridge, `kimmy.violations.backfill_rows` |
| `kimmy_violations_walk_path_total{path}` | `GET …/violations` calls by how they were answered: `table`, or `oplog` (the walk, while the table is not ready). On the OTLP bridge, `kimmy.violations.walk_path.table` and `.oplog` |
| `kimmy_validation_warnings_total` | Writes this member accepted although they fail their collection's validator, because its `validationAction` is `warn` ([ADR-257](decisions.md), [Validators](validation.md)). A total with no collection named, as every series here is; each is also logged at `WARN` with the collection and the reason, at most one line a second per collection. Nonzero is data that no longer matches what its owner wrote down; find it with `GET …/validator/violations`. On the OTLP bridge, `kimmy.validation.warnings` |
| `kimmy_validation_refusals_total` | Writes this member refused with `422 validation_failed` because they fail their collection's validator and its `validationAction` is `error`. A rise after a deploy is a client sending what the schema forbids; the refusal itself is not logged, as no refusal the caller can read in full is. On the OTLP bridge, `kimmy.validation.refusals` |
| `kimmy_validator_unparseable_total` | Stored validators this build could not parse, each counted when first read. Always 0 unless a build changed the `$jsonSchema` dialect under a stored validator. The collection is then **not validated** (it stays writable) until its validator is replaced or removed, and the cause is logged at `ERROR`. On the OTLP bridge, `kimmy.validator.unparseable` |
| `kimmy_aggregate_memory_limit_refusals_total` | Aggregations, and the finds, updates, deletes, find-and-modifies and filtered vector searches that hold the keys of an index range or the ids a filter admits (one counter for all of them), this member refused with `413 answer_too_large` because what they held (the documents read, each stage's input and output, groups and joined arrays, the answer, the keys of a range, the documents a write matches, the ids a filter admits) passed `aggregate.memory_limit_bytes`. The refusal names what held the memory. A rise is pipelines that read or build more than a request may hold: narrow the source with a leading `$match`, reduce what later stages hold with `$project`, `$limit` or `$match` after it, or raise the setting. On the OTLP bridge, `kimmy.aggregate.memory_limit_refusals` |
| `kimmy_aggregate_memory_pool_refusals_total` | Aggregations, and the finds, writes and filtered vector searches that hold the keys of an index range or the ids a filter admits (one counter for all of them), this member refused with `503 timeout` (`retry: wait`, `Retry-After: 1`) because the node's aggregation memory pool is in use (`aggregate.memory_pool_bytes`, held by other requests). The request was within its own limit and nothing was done; the same request is answered when the others have finished. A rise is more concurrent large requests (of any of those kinds) than the pool is sized for. On the OTLP bridge, `kimmy.aggregate.memory_pool_refusals` |
| `kimmy_aggregate_memory_pool_used_bytes` | The estimated bytes of the pool reserved by running aggregations and by what finds, writes and filtered vector searches hold now: the keys of an index range, the documents a write matches, the ids a filter admits (a gauge, 0 when none runs); compare it with `aggregate.memory_pool_bytes`. On the OTLP bridge, `kimmy.aggregate.memory_pool_used_bytes` |
| `kimmy_request_body_memory_refusals_total` | Requests this member refused with `503 timeout` (`retry: wait`, `Retry-After: 1`) because the bodies of other requests had the memory that parsing and answering theirs, or the update of a very large document, takes ([Memory of the bodies of requests](#memory-of-the-bodies-of-requests)). Nothing was read or written. A rise is more large bodies at one time than the member has memory for. On the OTLP bridge, `kimmy.request.body_memory_refusals` |
| `kimmy_request_body_memory_held_bytes` | The memory held for the bodies of the requests that are parsed or answered now, as worked out from what is in them, and for updates of very large documents (a gauge, 0 when there are only small ones). It is at most the figure in the startup log. On the OTLP bridge, `kimmy.request.body_memory_held_bytes` |
| `kimmy_page_memory_refusals_total` | Requests this member refused with `503 timeout` (`retry: wait`, `Retry-After: 1`) because large pages of documents, or updates of very large documents, had the memory that theirs takes ([Memory of pages of documents](#memory-of-pages-of-documents)). A refused update wrote nothing. A rise is clients that read large pages slowly, or many of them at one time. On the OTLP bridge, `kimmy.page.memory_refusals` |
| `kimmy_page_memory_held_bytes` | The memory held for the pages of documents that are written or sent now, and for the updates of very large documents (a gauge, 0 when there are only pages of up to 1 MiB). It is at most the figure in the startup log. One that stays high is a client that does not read its page. On the OTLP bridge, `kimmy.page.memory_held_bytes` |
| `kimmy_page_memory_taken_back_total` | Pages of documents that were ended before their end, because their clients had not read for 30 s and another request needed the memory, those of 64 KiB to 1 MiB among them. Each has a line at `WARN` with the address of the client. On the OTLP bridge, `kimmy.page.memory_taken_back` |
| `kimmy_ownership_peers{state}` | Live peers as **this member** sees them by the block each last sent on the replication contact ([ADR-201](decisions.md)): `eligible`, `ineligible_catching_up` (the catching-up marker is set; no class overrides it), `ineligible_yielding` (at least one class given up), `unknown` (no block yet: an older version, or not yet heard; after a member comes up or restarts, or this member rejoins, about one contact, since each side asks the other for its block at once, at most once per member per sync interval, and at the interval's end for one that came within it, [ADR-247](decisions.md)) and `stale` (a block past its lease, which keeps saying what it last said: not hearing from a member is not evidence that it recovered). Every state is always present. Views differ while blocks converge, so compare members after a lease, never a single scrape. The lease is `ceil(peers / cluster.fanout) + 2` sync intervals. On the OTLP bridge, `kimmy.ownership.peers.<state>` |
| `kimmy_yield_unconfirmed_peers{class}` | Live peers that have not confirmed this member's yield of `class` (`ttl`, `webhooks`, `embeddings`, `summaries`): those that do not echo the block back and those whose echo is below the generation that set the bit. A member that yields a class keeps owning it until every live peer has echoed the block that says so and its live set has held still for a lease, so a peer that never does keeps it owning; alert on a value that stays above 0. 0 while no class yields. On the OTLP bridge, `kimmy.yield.unconfirmed_peers.<class>` |
| `kimmy_owner_class_state{class,state,cause}` | How this member's own class of owned work stands, one-hot over `ok`, `idle`, `suspect` and `stalled`; only the `stalled` series carries a `cause` (`local`, `runtime`, `probation`). The state last decided, so read it beside `kimmy_task_progress_age_seconds{task="yield_evaluator"}`. On the OTLP bridge, `kimmy.owner.class_state.<class>.<state>` and `.stalled.<cause>` ([ADR-213](decisions.md)) |
| `kimmy_owner_class_owned{class}` | Items the class owned at its last owner check. A negative test that nothing owned work proves nothing: read it beside the state. For embeddings the count is set by the worker's loop, so while a provider call is held (two attempts of 60 s at most) it lags until the call ends; the class is judged by its heartbeat meanwhile. On the OTLP bridge, `kimmy.owner.class_owned.<class>` |
| `kimmy_yielding{class}` | 1 while this member **advertises** that it yields the class. Advertised, not effective: it keeps owning the class until every live peer has echoed the block. On the OTLP bridge, `kimmy.yielding.<class>` |
| `kimmy_yield_transitions_total{class,direction}` | Times this member made a `yield`, a `reclaim` (took the class back after good ticks) or a `withdraw` (took it back while still stalled, for the shared-fault latch or the tie-break). A fault that follows the data costs one yield and one withdraw. On the OTLP bridge, `kimmy.yield.transitions.<class>.<direction>` |
| `kimmy_yield_suppressed{class,reason}` | 1 while a stalled class is not yielding, by the first reason that applies: `switched_off`, `shared_fault`, `no_target`, `cap`. On the OTLP bridge, `kimmy.yield.suppressed.<class>.<reason>` |
| `kimmy_yield_observations_total{class,verdict}` | What each evaluator tick counted the class as: `good`, `bad`, `idle`, `neutral`, `void`. A quiet cluster was really watched when `good`, `idle` or `neutral` rises beside the ticks. On the OTLP bridge, `kimmy.yield.observations.<class>.<verdict>` |
| `kimmy_yield_evaluator_ticks_total` | Ticks the evaluator has made, one every five seconds. Stops rising when the thread is frozen for a stop or wedged. On the OTLP bridge, `kimmy.yield.evaluator.ticks` |
| `kimmy_yield_faults_total{class,kind}` | Faults counted against the class by its own heartbeat: `local` (this member's storage, the registry: the only kind that counts towards yielding), `remote` (a delivery or provider call: an endpoint's) and `config` (a policy refusal, a missing key). On the OTLP bridge, `kimmy.yield.faults.<class>.<kind>` |
| `kimmy_runtime_responsive` | 1 when this member's runtime has not stalled for the last six judged evaluator ticks: quick to 0, slow to 1. Only a responsive member is a target for a peer's yield. On the OTLP bridge, `kimmy.runtime.responsive` |
| `kimmy_writer_wedged` | 1 while the single writer has been held past 60 seconds by one hold ([ADR-220](decisions.md)): a holder whose length is bounded by nature, so an index build or drop is never one. While 1 the member can do no write, its classes that own work count it against them, no peer hands it work, and `/v1/topology` lists it `degraded: "writer"`. Read at the evaluator's last judged tick; a paused process leaves it as it was. On the OTLP bridge, `kimmy.writer.wedged` |
| `kimmy_writer_hold_age_seconds` | How long the hold that has the writer had lasted at the last judged evaluator tick, in seconds; 0 when the writer was free or held by an index build or drop. A hold past the 5 seconds the engine warns at is worth reading; 60 is a wedge. On the OTLP bridge, `kimmy.writer.hold_age` |
| `kimmy_ownership_yield_enabled` | 1 unless `KIMMY_OWNERSHIP_YIELD=off` keeps this member from setting its own yield bits. Off, it still judges, advertises, honours its peers' bits and can be a target. On the OTLP bridge, `kimmy.ownership.yield.enabled` |
| `kimmy_yield_probation` | 1 when this start began in probation: every class starts `stalled` and yields from the first block. Set at start. On the OTLP bridge, `kimmy.yield.probation` |
| `kimmy_ownership_facts_undecodable_total` | Blocks a peer sent about itself that did not decode and were treated as none ([ADR-201](decisions.md)). A peer whose blocks never decode looks exactly like a peer that sends none (`unknown` in `kimmy_ownership_peers`), so a rising count, and the `WARN` that names the peer (once per five minutes each), are how they are told apart. Should stay 0. On the OTLP bridge, `kimmy.ownership.facts_undecodable` |
| `kimmy_catching_up{reason}` | Gauge, one-hot over `none`, `seeded_empty`, `restored`, `snapshot`, `unknown`, `restore_guard` and `halted`: every reason is always present and exactly one is `1` ([ADR-202](decisions.md)). Not `none` means this member's catching-up marker is set, its mistaken-restore guard holds it, or it is halted: it refuses requests (except `unknown`, which serves) and does no expiry, embedding or webhook work. `seeded_empty` is a member that created its store in a cluster it has seeds for; `restored` is a store put back by `kimmyd restore`, or a member a peer shows to have lost writes it made; `snapshot` is a member a peer can only serve with a whole-database snapshot (it fell behind that peer's retention horizon); `unknown` is a marker still set after `cluster.catch_up_wait_secs` with no peer reached that could say, or with a member the cluster lists live still owing the replay of this member's own origin past that wait (`/readyz`'s `unknown_because` says which, [ADR-212](decisions.md)); `restore_guard` is a restore not yet let in, marked or not, and `halted` is a halted host, which covers every other reason, the hold a halt by the guard leaves on among them ([Two hosts of one node](#two-hosts-of-one-node-and-the-host-that-halts)). **Alert on `halted` (it stays 1 until the host is recovered), on `unknown`, on a `restore_guard` that outlasts a restore (it waits for as long as nothing lets the node in), and on any reason other than `none` that outlasts a catch-up.** On the OTLP bridge, `kimmy.catching_up.<reason>` |
| `kimmy_spent_lives_waits_for{reason}` | The nodes this member waits for before it drops the dead lives of documents that are made and deleted over and over ([ADR-321](decisions.md#adr-321--a-document-that-is-made-and-deleted-over-and-over-keeps-its-deletes-and-not-its-dead-lives)): `older_build` (a member of a build before 0.76.0), `knows_older_build` (a member that said last that it knows one), `not_heard` (a member that has not said yet what it can or holds), `never_met` (a node that wrote within the join retention and that this process does not know), and `unnamed`, `1` while there may be one that it cannot name: fewer members were met than `cluster.expected_members` or the seeds say, a seed was not resolved, the store could not say who wrote to it, `cluster.membership` is off, or a restore is held by its guard. All `0` once it drops them, and without a cluster. `GET /v1/topology` names the nodes. Not `0` for long after an upgrade means that a node is down, or gone and still counted, or one of the causes of `unnamed`: see [Documents that are made and deleted over and over](#documents-that-are-made-and-deleted-over-and-over). On the OTLP bridge, `kimmy.spent_lives_waits_for.<reason>` |
| `kimmy_ttl_collections{state}` | The collections this member holds a TTL index on, by how their expiry stands **from this member's view** ([ADR-201](decisions.md)), with or without clustering: `owned` (this member expires it), `owed_elsewhere` (another member does), `unowned_no_holder` (no member is known to hold the index and be able to expire it: every holder has expiry switched off, or none is known to hold it, which is an operator or index-definition problem and is logged as a `WARN` naming the collection, at most once per thirty minutes), and `unowned_catching_up` (every member known to hold it is catching up: a transient, and the expiry waits, since a stale expiry beats a refreshed copy under last-writer-wins). Every state is always present. **The unowned states are reported only by members that are not themselves candidates**: a member with expiry switched off (which checks once a minute for this and nothing else), or one that is catching up (its catching-up marker is set: see [A member that is catching up](#a-member-that-is-catching-up)). A member with expiry on that holds the index is a candidate, so it always sees an owner. A lone member with expiry off reports every TTL collection it holds as `unowned_no_holder`. Each member reports its own view, so **aggregate with `max` across members**, and alert on either `unowned_*` state staying above 0. **Summed across members, `owned` above one member's total of all four states means a collection has more than one owner**: a member whose sync contacts fail (it also shows `kimmy_ownership_peers{state="stale"}`), or more than 256 TTL collections, past which every holder owns each of the rest. On the OTLP bridge, `kimmy.ttl.collections.<state>` |
| `kimmy_request_duration_seconds` | End-to-end latency histogram; buckets measured, not guessed ([ADR-046](decisions.md)). Health and metrics routes are excluded so scrapes do not crowd the buckets real traffic lands in |
| `kimmy_tls_reloads_total{outcome}` | `ok` / `failed` certificate reloads. **Alert on `failed`**: the node keeps serving the certificate it already had, so a botched renewal is invisible until that one expires and every client drops at once ([ADR-049](decisions.md)) |
| `kimmy_jwks_refresh_total{outcome}` | `ok` / `failed` fetches of the OIDC provider's signing keys. **Alert on `failed`** for the same shape of reason: the node keeps verifying perfectly against the keys it already holds, until the provider rotates and every federated caller is refused at once. Zero on a node with no `auth.oidc` configured ([ADR-064](decisions.md)) |

Counters render at zero before their first event, so a dashboard shows "nothing
has gone wrong yet" rather than "no data".

**Test switches of the yield evaluator** are environment variables with a
`KIMMY_TEST_` prefix, present in the shipped binary so that the tests exercise the
binary that ships. Each is announced at `WARN` at start and none has a configuration
key. All of them but `KIMMY_TEST_YIELD_SCALE`, which is applied when the evaluator
is built, wait for the node to serve before they act. Never set one in a
deployment.

| Variable | What it does |
|---|---|
| `KIMMY_TEST_YIELD_SCALE=<k>` | Divides the evaluator's tick, the latch hold and the back-off window by `k` |
| `KIMMY_TEST_KILL_TASK=<task>:<mode>[,...]` | `panic`, `return`, `error`, `stall` or `stall:<secs>` for a named task, with a stall held at the task's own wait |
| `KIMMY_TEST_FAIL_STEP=<class>[:<after_secs>][,...]` | Fails a class's local step without calling the backend |
| `KIMMY_TEST_STALL_RUNTIME=<ms>/<period_s>` | Blocks every runtime worker for `ms` (at most 3000) every `period_s` |
| `KIMMY_TEST_HOLD_WRITER=<ms>,<holder>` | Takes the single writer as `holder` (a label of `kimmy_write_lock_held_seconds`, such as `replication`) once the node serves, and holds it for `ms` (1 to 3,600,000). The member's reads go on; its writes wait. The thread keeps the engine for the whole hold, so a stop that arrives while it lasts waits `WRITES_CLOSE_CAP` (10 s) for the writer after the drain, then exits without closing the storage engine (exit 75): it records `storage_not_closed`, logs `exiting without closing the storage engine`, and the next start repairs the store. That is expected of a deliberate wedge. Any other value refuses the start |
| `KIMMY_TEST_REFUSE_SYNC=1` | The member completes no replication contact in either direction: its listener accepts and drops peers and it dials none. SWIM and the client API are untouched. Any other value refuses the start |
| `KIMMY_TEST_DNS_SERVER=<ip>:<port>` | `dns:` and `k8s:` seeds (**not** `dns-srv:`) resolve against this one name server, from the start, and not the host's `resolv.conf` (which cannot name a port). So a test can stop a real node while a lookup waits on a name server that never answers. Any other value refuses the start |
| `KIMMY_TEST_REFUSE_DIAL=<addr\|node id>[,...]` | The member dials none of the named peers (a cluster `host:port`, or a node id, checked after the handshake); their dials to it go on. A one-way partition per peer. Armed at the start, before the first sync tick, as a partition that exists from the start (the other switches wait for the node to serve). Any other value refuses the start |

**A bad value is not always the same answer.** A malformed or too large
`KIMMY_TEST_STALL_RUNTIME` (more than 3000 ms, or a period under a second) and a
`KIMMY_TEST_REFUSE_SYNC` that is not exactly `1`, a `KIMMY_TEST_DNS_SERVER` that is not `<ip>:<port>`, and a `KIMMY_TEST_HOLD_WRITER` that is not `<ms>,<holder>` **refuse the start**, as does a
`KIMMY_OWNERSHIP_YIELD` that is not `on` or `off`, so that a test never believes it
has armed a switch it has not. A `KIMMY_TEST_YIELD_SCALE` that is not a whole number
of at least 1, a `KIMMY_TEST_FAIL_STEP` entry that does not read, and a
`KIMMY_TEST_KILL_TASK` entry that cannot act (an unknown task, an `error` on a task
that does not retry, a stall on a task with no stall point, a thread asked to
return) are named in the start's `WARN` and **ignored**; the other entries still act.

The two absences ADR-043 recorded — latency histograms and oplog lag — are
filled by `kimmy_request_duration_seconds` and `kimmy_replication_lag_seconds`,
each on the terms that kept it out ([ADR-046](decisions.md)).

#### A gauge is only as fresh as its writer

Most of the gauges above are read when the page is read, from the engine, the
member set or the registry, and cannot be stale. The rest can only be known by
a background pass, which sets them and moves on. If that pass stops, whether it
died, is stuck or keeps retrying, its gauges keep their last value, and that
value was usually a healthy one. **Alert on the age; read the gauge only when
its age says it is fresh** ([ADR-187](decisions.md)):

Each threshold is twice the longest gap a healthy writer leaves between two
completions, so an ordinary slow pass does not fire it.

| Writer, by its age row | The gauges its age bounds | Alert above |
|---|---|---|
| `replication` | `kimmy_replication_lag_seconds` and `kimmy_sync_divergent_collections`. Not `kimmy_sync_peers_backing_off`, which the loop writes on every tick, failed rounds included, so it stays live exactly when rounds are failing and this age is climbing. It freezes too if the loop itself is stuck, as every figure the loop writes does | 4 × `cluster.sync_interval_secs`: a round completes once a tick while any peer answers, and a tick that runs long delays the next by up to an interval |
| `stall_probe` | `kimmy_runtime_stall_seconds` | 2 s or more. The probe wakes every 250 ms, but ages are whole seconds, so a healthy probe reads 0 or 1 |
| `ttl_expiry` | none of its own: it bounds how long expired documents wait to be removed on this member | `2 × (ttl_interval_secs + 12 × 5 s)`: twice the `Waiting` bound the evaluator uses, which is 240 s at the default `storage.ttl_interval_secs` of 60 and grows with it, so a fixed 240 s alert false-fires on a larger interval |
| `yield_evaluator` | every `kimmy_owner_class_*`, `kimmy_yield_*`, `kimmy_runtime_responsive` and `kimmy_writer_*` series, which report what it last decided | 10 s: two evaluator ticks. A member whose evaluator is older than that advertises every class as `unknown` and is no target |
| `webhook_dispatcher` | `kimmy_webhook_backlog_seconds` | 24 s: 2 × (10 s, the longest one delivery may take, the lookup of its host included, + 2 s between passes). A pass delivers `webhooks.max_concurrent_deliveries` at a time, so each further round of that many deliveries in one pass adds 10 s to the gap |
| `embedding_worker` | the `kimmy_embed_*` counters: flat is only "nothing to embed" while this is fresh | 150 s: 2 × (5 s between idle turns + 10 s, the lookup of the endpoint's host before the call, + 60 s, the provider call's timeout). A backfill after a vector configuration change resets it with each batch it stores, so a long one does not trip it |
| `summary_worker` | `kimmy_summary_majority_blocked`, `kimmy_summary_stale_groups`, and the `kimmy_summary_*` counters: flat is only "nothing to summarize" while this is fresh | 250 s: 2 × (5 s between maintenance ticks + 120 s, one LLM provider attempt's timeout, DNS and connect included). Outbound LLM calls run asynchronously while the loop ticks every 5 s, resetting progress on each maintenance turn, position checkpoint, and completed group job |
| `drop_purger` | none of its own: it bounds how long what a collection drop held stays on disk, and how long a creation of that name answers `503 collection_purging`. **A physical a `$out` swap or a drop of a swapped name buried is not purged at once** (a replacing `$out` makes the swap): its rows are left for `server.request_timeout_secs` after the burial (the longest a request that resolved the name before the swap can still be reading it), on this member's own clock; the purger holds those ids back, does not count them as work, and takes them at their instant (a hold that will not end soon is logged, [What the drop purger logs](#what-the-drop-purger-logs)). **The window is member-local**: the instant is a row (`purge_not_before`) written in the burial's own transaction from this member's clock and `server.request_timeout_secs`, it is not replicated, a member configured with another timeout defers for its own, and a restart inside the window keeps it. It is why a buried physical's rows are still on disk after a swap. The purger logs the start (`a collection drop left rows behind; the drop purger is removing them`, with the collection id) and the end (`removed what a dropped collection held`, with the purge's `rows`, `elapsed_ms` and the rest of its totals) at `info`, and reports each purge it begins as [What the drop purger logs](#what-the-drop-purger-logs) describes; there is no metric of completed purges, and `kimmy_storage_bytes` is the file's length, which falls only when freed pages happen to lie at the tail of the file | 15 s: 2 × (5 s between idle turns + 2.5 s for one chunk and one owed check). Its wait for the storage writer is held out of the age, so a purger queued behind an index build reads fresh; a writer that is never released shows on `kimmy_write_lock_wait_seconds` instead ([ADR-189](decisions.md)) |

For the embedding worker, **a provider outage holds this age up**. That shows
as `kimmy_embed_failures_total` climbing beside an age that climbs too. Every
path that calls the provider holds it:

- a streamed batch, the one an outage reaches first, and the backfill after a
  vector configuration change, both hold the batch for that collection when
  the error is retryable, and the worker goes on with other collections
  ([Vectors](vectors.md#when-a-provider-keeps-failing)). No idle turn counts
  while any collection is held, so the age climbs, except that a flush which
  embedded something for another collection resets it;
- a re-check of a document another member wrote and did not embed is put back
  to try again, and no idle turn counts until a later re-check goes through.
  Documents merely waiting out that member's grace period do not hold it up.

Each failed attempt of a held collection logs one `WARN`, `embedding failed for
this collection; it is retried later, after a delay that grows, and other
collections' embedding goes on`, with `db`, `collection`, `documents` (in the
held batch), `attempts` (failed in a row), `retry_in_secs` (5, 10, 20 and so on
to 300) and the `error`. It is said once per attempt, not once per document or
per skipped batch, so a line every few minutes for one collection is a provider
that is still down, and its collection's documents are waiting, not lost. The
collection is marked in the store as owing a scan, so the oplog position goes
on, and a restart scans the marked collections instead of replaying the oplog.
A `WARN` that a collection's scan mark **could not be recorded** means the
position is being held back instead, and a restart in that time replays the
entries since; look at the store's health, since the write that failed is an
ordinary one.

A storage error the worker retries in place holds it up too, with
`kimmy_task_retries_total{task="embedding_worker"}` rising.

A replication lag of 0 beside an age well past `cluster.sync_interval_secs` is
not caught up. It means no round has completed recently, or ever, so the lag
has not been measured. A member whose seeds are all unreachable reads exactly
this from the moment it starts.

### The page cache's statistics

`kimmy_storage_cache_bytes`, `kimmy_storage_cache_evictions_total` and
`kimmy_storage_cache_reads_total{result}` appear only in a `kimmyd` built with
the `storage-cache-metrics` feature:

```bash
cargo build --release -p kimmyd --features storage-cache-metrics
```

**The release artifacts and the Docker image are built without it.**

**Without the feature the series are absent, not zero.** The engine has no
reading to give without it (redb reports zeros), and a zero would read as an
empty cache on a node whose cache is full. A dashboard built on these series
shows "no data" on a standard build, which is the truth.

**Why it is off by default.** redb keeps these statistics in single global
counters that every page access updates. So reads that touch many cached pages
per request, from many clients at once, contend on them. The table below was
measured end to end on one release `kimmyd`, over HTTP. The dataset was 20,000
documents that fit the cache, and each figure is the median of 5 interleaved
rounds, with the p99 in µs:

| Workload | Clients | Throughput cost | p99, off → on |
|---|---|---|---|
| Point read by `_id` | 8 | −0.1% | 112 → 112 |
| Point read by `_id` | 64 | −0.0% | 649 → 649 |
| Indexed find, ~100 documents | 8 | −3.0% | 342 → 362 |
| Indexed find, ~100 documents | 64 | −11.4% | 8,591 → 10,339 |
| Count over an indexed filter | 8 | −6.3% | 270 → 293 |
| Count over an indexed filter | 64 | −17.0% | 7,613 → 10,191 |

Writes are unaffected: they are bounded by the disk. **Build it for a node you
are diagnosing**, where the question is how much of its resident memory is the
cache, not for a node serving heavy range reads.

### The divergence check

Anti-entropy converges by folding entries into a version vector, and that
path cannot see a divergence it produced itself — a member can end up
believing it has witnessed everything a peer holds while a collection, or a
run of documents, that peer has is simply missing here, with
`kimmy_replication_lag_seconds` at 0 and `kimmy_sync_failures_total`,
`kimmy_sync_peers_backing_off` and `kimmy_sync_ddl_refused_total` all
unmoved, because nothing about it fails a round ([ADR-133](decisions.md)).
`kimmy_sync_divergent_collections` exists because that state is otherwise
invisible.

**The signature, stated once.** A hole in a member's *position* — it believes
it has processed entries it was never served — reads `0` on
`kimmy_replication_lag_seconds` by construction: the gauge measures how far
behind the member's position says it is, and the position is exactly what is
wrong. No round fails, so `kimmy_sync_failures_total` is flat and nothing is
backed off; nothing is refused or declined. The three series that move for it
are `kimmy_sync_divergent_collections`, which confirms the collection,
`kimmy_sync_entries_skipped_total`, whose `unknown_collection` label rises
when a member cannot place what it is being sent, and
`kimmy_sync_repair_rounds_total`, which rises while the repair runs and stops
when it is done ([ADR-148](decisions.md)). Since ADR-148 a confirmed
divergence is repaired rather than only reported — the collection is re-served
from its creation, or pulled as a snapshot of that one collection, a page per
commit, across as many rounds as it needs ([ADR-152](decisions.md)). It does not
hold up what that peer writes meanwhile: each round pulls what is new first and
then does one window of the repair ([ADR-324](decisions.md)) — so the
shape to expect is the gauge going above 0, repair rounds rising, and the
gauge returning to 0. A gauge that stays above 0 while repair rounds keep
rising, with no `snapshot left to resume` line saying pages are landing, is a
divergence the repair cannot close, and the warning at the time names the
collection and the peer. Both snapshot lines — `caught up from a snapshot` and
`snapshot left to resume` — carry `superseded` beside `documents`: pages that
landed nothing because everything on them belonged to a collection this member
has since dropped, which is a repair finishing rather than a repair stuck
([ADR-155](decisions.md)).

Two things about these snapshots are worth knowing ([ADR-272](decisions.md)
decision 16). The fetch of a collection this member cannot make, planned when a
batch stops at a write of it, is not held by the repair cooldown: a collection
dropped and made again twice inside five minutes is fetched twice, at once; a
repair that a *finding* plans keeps the cooldown. And a snapshot pull whose peer
the member list has lacked for 12 hours without a break (the loop guard's
bound for a restart, a partition or a maintenance window) is forgotten, with the
`INFO` line `a snapshot pull with a member the cluster no longer lists was
forgotten`; a stored pull is otherwise kept across a restart, because the
member list is empty at start and judging then would forget every pull. A
forgotten pull costs a later pull a start at page one, and while one is stored
or under way the retention pass leaves every options row alone.

**The reading to be careful of is no reading at all.** The check compares this
member against a *peer*, so a hole no peer disagrees about is invisible to it:
if the same run of documents is missing on two of three members, all three
counts agree, the gauge stays at 0, no repair is planned, and no counter here
moves — which looks exactly like a converged cluster. Neither the gauge nor
the repair is a proof of convergence across the cluster; they are a proof
about pairs. When you have independent reason to suspect a loss — a client's
own count, a bulk load whose totals do not match what it wrote — compare the
members' document counts directly rather than reading this page, and repair
with a restore or by removing and re-seeding the odd member out
([ADR-148](decisions.md)).

**A collection only one member holds is invisible to that member's own
check**, and there are two ways to reach that state. The existence
half reports what a *peer* holds and this member does not, never the reverse,
and the count half has nothing to compare when the peer holds no such
collection — so a member holding a collection every other member has dropped
sees a clean gauge, and the members that dropped it now subtract it rather
than reporting it ([ADR-155](decisions.md)). Both ways in are the
**whole-database** snapshot, which **since ADR-162 carries the sender's
collection tombstones on every page** and applies them through the same
incarnation check the rest of the drop machinery uses. On a cluster where every
member has rolled past that, this route is closed.

Before it, the whole-database snapshot
carried no collection drops and, on completing, granted the member coverage of
the sender's history, so the drop entry it never applied was below that coverage
and no peer would serve it. The member keeps the collection, live and writable,
until the dropping member's
tombstone expires, at which point that member's check reports it and repairs it
back onto the cluster.

**The tell is only half reliable, so know which half.** `caught up from a
snapshot` is logged whenever a pull completes, whether it was the whole database
or the one collection of a repair, so on its own it does not say which. The
`WARN` that names the cause — `behind the peer's retention horizon; falling back
to a snapshot` — is logged by a pull of what is new, also by the one that goes
before the window of a repair in each round ([ADR-324](decisions.md)), and not by
the repair itself: one that was re-serving a peer's oplog, found its window below
that peer's horizon and fell back to the whole database logs the completion line
alone. The `WARN` is therefore sufficient and not necessary. **Where it appears,
compare that member's collection list against one that stayed up and drop anything
only it holds** — and do the same on suspicion for a member that has been
repairing against a peer over many rounds, because
nothing will have named that one. Recorded rather than closed
([ADR-155](decisions.md)).

**What runs, and when.** Every anti-entropy round whose pull reaches the
peer's true tail also asks that peer what it holds, on the same connection —
whether the round found nothing left to pull, or the round pulled something
and this round's own batch was not truncated by its cap (1,024 entries or
16 MiB). A round
whose pull *is* truncated by the cap skips the check entirely: that is
precisely the state a truncated window can fake without it being true, and
checking on the strength of a truncated pull would reopen the same hole one
level up. There is no separate interval to configure; the check rides
`cluster.sync_interval_secs` (default 5 s) via the anti-entropy round itself,
and it runs on nearly every round of a converged cluster and on most rounds
of a modestly busy one — a handful of writes between rounds still leaves a
round's own pull comfortably under the cap.

**The check waits for the tick's last pull at a peer**, since a tick may make
several ([ADR-157](decisions.md)). Whether a contact is counted as checked or
as skipped is decided by the pull the tick ends on: one that came back short
of the cap reached the peer's tail and is checked, exactly as a single such
round always was, and a tick that spent its budget with the pull still
truncated counts one skip. Either way it is one check or one skip per peer
per tick, whatever the tick pulled in between — so a backlog now costs the
check the ticks it takes to drain rather than one tick per batch.

**What a `0` reading means, and does not — read this before writing an alert
on the gauge.** On a cluster whose backlog stays deeper than one batch on
*every* tick — sustained write volume the tick's whole budget of pulls
cannot drain — the check does not run at all, and the gauge holds its last value
rather than climbing or falling. A `0` during that state means *not checked*,
not *not divergent*.

**A sustained backlog silences the check, and a sustained backlog is exactly
when you will most want to trust it.** That correlation is real and is not
going away: heavy write load, a member catching up after an outage, and a
partition healing are all times a divergence is plausibly being created, and
all times a member's pull is likeliest to be truncated. So do not read a
quiet gauge as proof of convergence during one.

**`kimmy_sync_divergence_checks_total` is how you tell a quiet cluster from a
blind one** ([ADR-135](decisions.md)). Its `outcome="ran"` count rises once
per contact in which the check actually ran, and its `outcome="skipped"`
count rises once per contact that did not run it — the tick's last pull
from that peer was still truncated, or the round failed
([ADR-145](decisions.md), [ADR-157](decisions.md)). **Write the alert as a pair, with the age gauge as the third
leg:**

- `kimmy_sync_divergent_collections` above 0 — a confirmed divergence, the
  thing to page on.
- `kimmy_sync_divergence_checks_total{outcome="ran"}` not increasing over a
  window comfortably longer than `cluster.sync_interval_secs`, on a node
  whose `kimmy_cluster_members` is above 0 — the gauge is holding a number
  nothing has re-examined, and its `0` is worth nothing until this moves
  again.
- `kimmy_sync_divergence_check_age_seconds` above *k* ×
  `cluster.sync_interval_secs`, with four a reasonable *k* — the same fact
  as the bullet above, as a level rather than a rate, and the one that is
  still readable on a member whose loop is failing every round: `ran` is
  flat there too, but `skipped` rises only once per backoff interval, up to
  every 300 s, and over an alerting window that pair looks like a member
  with no peers. It is also the one that is still readable on a member
  whose loop is not completing ticks at all — stuck behind the single
  writer, say — which pushes nothing, so every other divergence series
  sits at its last value: the age is computed at the scrape, not pushed by
  the loop, so it rises there too ([ADR-154](decisions.md)). **Age above
  the threshold means the gauge is unknown, whatever it reads: look at
  `kimmy_sync_failures_total` and `kimmy_sync_peers_backing_off`, and if
  both are quiet, at `kimmy_write_lock_wait_seconds`**
  ([ADR-145](decisions.md)). It reads true to the second, but the
  threshold is still multiples of the interval: a healthy member's age
  cycles from 0 up to one interval between checks.

  **Write it drain-aware, or it pages on every large drop or load.** The
  check runs only in a contact whose last pull reached the peer's tail
  ([ADR-133](decisions.md)), so every contact that ends `budget` defers it,
  and a healthy member draining a backlog leaves a gap between checks as
  long as the drain: the age climbed to 71 s on a member that was draining
  normally, its lag gauge live and its contacts resuming at once
  ([ADR-195](decisions.md)), and fell to 5 s when the contact caught up. So
  alert on the age above *k* × the interval **only while the member is not
  draining**: `kimmy_sync_contacts_total{ended="budget"}` has not risen over
  the window, **or** `kimmy_sync_failures_total` has. The second leg is
  needed because a failed round is a skip too ([ADR-145](decisions.md)), and
  a member whose every round fails is the one this alert exists for. In
  PromQL, with the default interval of 5 s and a window longer than the
  threshold and several scrapes:

  ```
  kimmy_sync_divergence_check_age_seconds > 4 * 5
    and on (instance) (
        increase(kimmy_sync_contacts_total{ended="budget"}[2m]) == 0
      or
        increase(kimmy_sync_failures_total[2m]) > 0
    )
  ```

  A climbing age during a drain is then expected and is not paged on. Nothing
  is lost by that: a drain that does not end shows in
  `kimmy_replication_lag_seconds` climbing, which is the alert for it, and a
  contact that ends `ceiling` (truncated with time left, the wedge) does not
  raise `budget`, so it is not excused and the age alert still fires on it
  ([ADR-187](decisions.md), addendum).

  **A purge behind a re-creation fires it too, by design.** A member that
  takes a peer's creation of a name whose earlier collection its drop
  purger is still removing holds the creation until the purge is done
  ([ADR-189](decisions.md)), and every contact meanwhile skips the check,
  those that end `caught_up` included, so the drain leg above does not
  excuse it. What you see: the `INFO` line `a replicated creation waits for
  the drop purger` on each window, `kimmy_sync_divergence_checks_total`
  with `skipped` rising and `ran` flat, and
  `kimmy_sync_entries_skipped_total{reason="purge_pending"}` rising. It
  lasts as long as the purge, minutes for a 400,000-row collection on a
  rotational disk. The purge says how far it has got once a minute
  ([What the drop purger logs](#what-the-drop-purger-logs)), and
  `kimmy_task_progress_age_seconds{task="drop_purger"}` staying low says it
  is moving. It ends when the purge finishes, and the next contact runs the
  check.

A rule written only as "gauge above 0", which is what this guide used to
offer on its own, is silent in precisely the state it most needs to speak.
The four readings:

- **`ran` rising, `skipped` flat.** The check is running on every contact.
  This is the only state in which the gauge's `0` means what it says about
  *collection existence*; whether it says anything about *document counts*
  is `kimmy_sync_divergence_count_probes_total`'s question, below.
- **`ran` flat, `skipped` rising.** A node blinded by its own backlog, or a
  node whose rounds are failing — since [ADR-145](decisions.md) a failed
  round is a skip too, and since [ADR-148](decisions.md) so is a round that
  left entries for the next window, which by definition did not reach the
  peer's tail. `kimmy_sync_failures_total` tells them apart: rising
  there is the wedge, flat there is the backlog. For the backlog, pair it
  with `kimmy_replication_lag_seconds` to see how deep, and expect both to
  resolve together as it drains. For the wedge, `sync round failed` names
  the peer and the reason. A third cause, with failures flat and no lag to
  speak of, is a replicated creation held behind this member's drop purger
  (above): its `INFO` line names the collection, and it ends when the purge
  finishes.
- **Both flat.** No round attempted at all: no peers, or every peer backed
  off — a peer that keeps failing while SWIM still lists it as live, or that fails in a cluster without membership, is retried at most every 300 s (a peer that membership lists as live again is dialled at the next tick, whatever its back-off), so a
  member wedged against its only peers shows one `skipped` tick every few
  minutes and nothing else. `kimmy_sync_divergence_check_age_seconds` is the
  reading for this state: it keeps rising while both counters sit still,
  and it is what to alert on ([ADR-145](decisions.md)).
  `kimmy_sync_peers_backing_off` says which of the two it is. A third
  cause, which the age does *not* show: a round that started and has not
  finished — the loop waiting on the single writer to apply what it
  pulled, behind a bulk, a repair or a retention pass. The tick that would
  push the age never ends, so the age holds one number instead of rising,
  `kimmy_sync_failures_total` is flat and nothing is backed off. A live
  loop re-reads the age every tick, so an age that reads the same on every
  scrape is a loop that is not ticking; the tell is on the write side, that
  member's `kimmy_request_duration_seconds` for writes climbing while its
  peers' does not. (Every contact
  one node attempted, in PromQL:
  `sum without (outcome) (rate(kimmy_sync_divergence_checks_total[5m]))` —
  `without`, not a bare `sum()`, which drops `job` and `instance` along with
  the label. `kimmy_sync_failures_total` is no longer added to it: since
  ADR-145 a failed round is already in `skipped`, and adding it would count
  every failed round twice.)
- **Both rising.** *Partly* blind, and the alert above will not fire.
  Some peers are being checked and at least one is not, and **these two
  series are not labelled by peer, so they cannot tell you which** — that
  limit is deliberate ([ADR-135](decisions.md)) and this is the state it
  costs you. On a cluster larger than a few members, one peer permanently
  behind the batch cap leaves `ran` climbing steadily from every other
  contact while that peer is never examined, and nothing here distinguishes
  that from full coverage. Treat any sustained `skipped` rate as the gauge
  being *unknown* for some peer.

  **To find which member, do not reach for the sync warnings — they cannot
  fire here.** A truncated round *succeeds*, so `sync round failed` never
  logs; and the stale-rejoiner warning measures how far a peer trails **this
  node**, which is the opposite direction from a pull this node could not
  finish, so it stays silent too (and `/v1/topology`'s stale-peer list is fed
  from that same hook, so it is no help either).
  `kimmy_replication_lag_seconds` does rise, but it is a max over peers and
  says "some peer", not which. What answers it is **the `cluster.sync` span**,
  emitted once per peer per tick at info level with `peer` and `lag_ms` on
  it — one conversation per peer, covering every pull the tick made from it,
  so the peer whose `lag_ms` stays high tick after tick is the one nothing is
  checking. See [Tracing](#tracing) for
  pointing that at a collector. Without one, the `merged from peer` line
  names the peer, how many pulls the tick made from it and how much they
  applied, and a peer draining a backlog emits it every tick with a large
  `pulls` and a large `applied`.

**A caught-up member can be re-served entries it already holds, and the log
shows it as pulls that apply nothing.** A pull asks from one position for every
origin: this node's position on whichever origin it trails the peer on most.
When a member writes after a long quiet spell, that position is its previous
write, and the peer's oplog above it holds everything every *other* member wrote
since. Before [ADR-171](decisions.md), all of it was served again. The shape on
each peer of the member that wrote is a `merged from peer` line naming that
member every tick, with `pulls` near the tick's budget and `applied 0`, for as
long as the re-read takes. It ends with one line applying the write. Measured on
a three-member cluster: 306 pulls and up to about 313,000 entries per peer (the
pulls times the 1,024-entry cap), over 67 s, for one document. A version roll produced it once per member, because a member
rewrites its topology record when its build changes, and a plain restart did
not. Nothing was applied twice, nothing reached a change stream twice, and
repair and failure counters stayed at 0; the cost was reading and decoding.

Since ADR-171 a window passes over every entry the puller's witnessed vector
already covers for that entry's origin. In the project's harness test the same
write is one pull applying one entry; that is a debug build and one run, not yet
re-measured on a cluster.

On this release, a run of `applied 0` pulls against a peer is not the re-serve.
It is one of three other things:
- **A repair replay** ([ADR-148](decisions.md)). It sends no vector and is
  re-served its whole range on purpose; `kimmy_sync_repair_rounds_total` rises
  with it.
- **A backlog** this member trails the peer on.
- **Entries above the vector the peer advertised**
  (`kimmy_sync_entries_skipped_total{reason="beyond_advertised"}`).

A member holding an entry as state below its own position, such as one a
scoped repair brought to fill a hole, is no longer among them since
[ADR-172](decisions.md). It names the entry in its next pull, the peer serves
it, and the member logs `asking the peer to serve entries this node holds as
state below its own position` at `INFO`. On a healthy cluster that line should
not appear. Entries the peer has already collected stay held until this
member's own retention collects them.

**A peer's walk for a pull is bounded, and a member draining one shows it as
partial windows** ([ADR-194](decisions.md)). A window is served by walking the
peer's oplog from where this member trails most, passing over what it already
holds. After a large load on one member, that walk on a quiet peer can cover
the whole load. Before 0.41.0 the walk had no bound: it outlasted the round's
30 s, the pull kept nothing, and every later pull repeated it, so the quiet
member's writes never reached that member. The shape was `sync round failed;
backing off` against the quiet peer with `sync round timed out`, a `sync tick
took longer than cluster.sync_interval_secs` line every tick, and no `merged
from peer` line for it at all. Now the walk stops after **2 s or 65,536
examined rows**, whichever comes first, and answers a *partial window*: the
entries it found, plus how far it walked. The member takes that as coverage
and asks again from there on the next pull, so each pull makes progress
however few entries it carries. Neither limit is a setting.

- **What you see:** the `merged from peer` line carries `partial`, the pulls in
  this contact that ended at the peer's budget. A drain after a large load reads
  as lines with `partial` near `pulls` and little or nothing `applied`, ending
  with a line whose `partial` is 0 and which applies the write. The line is
  logged whenever `partial` is above 0, even with nothing applied.
- **How fast:** one budget per pull. A member
  behind by R rows of a peer's oplog takes about R / 65,536 pulls, or more on a
  cold store where 2 s covers fewer rows.
- **The confirmation push** of a schema change walks with the same budget. A
  push whose walk runs past it sends nothing, the change's waiters read as
  pending, and anti-entropy carries it.

**Why the check does not simply run anyway on a truncated round.** Because a
truncated pull manufactures the finding. The existence half reports only "the
peer holds it and I do not", and on a round that did not reach the peer's
tail that is indistinguishable from "I have not yet applied the entry that
creates it here" — which is ordinary catch-up, not divergence. Measured on a
three-member cluster: five collections created on one member took 219 s and
227 s to reach the other two under a corpus load, during which one member's
`kimmy_collections` read 38 against 33 on the other two for 245 s, and then
the gap closed by itself. Two consecutive contacts at a 5 s interval is about
10 s, so a check that ran on those truncated rounds would have confirmed
inside the first few percent of that window and held the gauge above zero for
four minutes on a healthy cluster — on every wave of every bulk load. An
alert that cries wolf on ordinary catch-up is the one an operator turns off,
which lands the cluster back in the blind spot the gauge exists to close. The
skip is right; the fix is knowing when it is in effect, which is what the
counter above is for.

One case is not "skipped" at all: a peer that answers with zero entries
while also reporting its tail was not reached. A correct peer cannot produce
this — the scan behind a truncated window always ships at least one entry
before it stops short — so this is a malfunctioning or misbehaving peer, not
an ordinary capped pull. It fails the round as a malformed frame rather than
being read as either a clean check or a skipped one, so it shows up in
`kimmy_sync_failures_total` like any other malformed round.

**What is compared.** Two things, deliberately not everything a full
reconciliation would:

- **Which collections exist**, on this node and on the peer. Metadata only —
  a scan of the database and collection tables, never a document — so it
  costs the same regardless of how much data a collection holds and runs
  whenever the check does. A collection this node **dropped** within
  `storage.tombstone_retention_secs` is not reported as missing while the
  peer still holds the incarnation that was dropped: that peer has not
  applied the drop yet, which is being behind and not being divergent, and
  reporting it meant repairing the drop away and re-seeding the members that
  had it right ([ADR-155](decisions.md)). The peer names the incarnation it
  holds in its answer, so a collection genuinely *recreated* since the drop
  is still reported.
- **One collection's live document count**, chosen in turn from this node's
  own collection list. Since 0.30.0 the count is kept in the database and read
  as one value on each member ([ADR-174](decisions.md)); before, each member
  walked the whole collection for it on every check, reading every page of it. Reaching every collection again after one
  has had its turn takes as many *checked* rounds as there are collections —
  not wall-clock rounds, if some rounds are skipped per the paragraph above.

A finding is confirmed, and counted in the gauge, only once seen twice
running — but "twice running" means something different for each half, and
conflating them is a defect this section used to have. **Existence** is
checked in full on every contact with a peer, so confirming it needs two
consecutive *contacts with the same peer* — not necessarily two consecutive
rounds of the whole loop, since a cluster larger than about twice
`cluster.fanout` does not contact every peer every round. **Count** examines
only whichever one collection the rotation lands on that contact, so
confirming it needs two consecutive *probes of that same collection*
against that same peer — which, once this node holds more than one
collection, are not the same two contacts. A collection probed once every
lap of the rotation and found mismatched every time still confirms; it just
needs its collection's turn to come round twice in a row, not the peer's.
Each half clears the moment its own next relevant check — a contact, for
existence; a probe of that collection, for count — no longer finds it. A
peer simply not contacted, or a contact that probed a *different*
collection, leaves the untouched finding exactly where it was: silence is
not evidence of reconciliation, for either half. The gauge is a level, not a
counter, and a resolved divergence stops moving it rather than leaving a
permanent scar.

**The count half trusts a peer's answer only when the peer is not itself
behind this node.** A peer that has simply not yet pulled this node's own
recent writes answers a probe with a stale, lower count for any collection
those writes touched — ordinary replication lag, not divergence — and a
count comparison alone cannot tell the two apart. Before trusting a count,
this node checks what the peer says it has **processed** — its witnessed
vector, asked for on the same frame as the vector that says what it can
serve ([ADR-146](decisions.md)) — against its own witnessed vector: if the
peer has not processed everything this node has, the count is dropped for
that contact and only the existence half runs. It is the processed vector
on both sides, deliberately. What a member can *serve* is what it has
appended, and a member that processed an entry without appending it — the
loser of a concurrent write to one document, a schema change it refused, a
unique-violation stamp it witnessed through a batch's coverage without ever
being sent the entry — can serve less of that origin than it has
processed, for ever; judged on that vector, as this gate was until
[ADR-146](decisions.md), such a member read as behind indefinitely and its
count was deferred, or compared only once it had "stood still" for three
contacts, on a cluster with nothing to catch up on. Without this a
cluster running with any steady per-peer lag — the round that produced
finding 14 measured 130–260 s between some pairs — would see the gauge
firing continuously on ordinary catch-up, which is worse than not having the
gauge at all: an alert that cries wolf on a healthy cluster is the one an
operator disables, landing back in the exact blind spot this gauge exists to
close.

Which vector each side of this gate reads, and why, is in
[Which vector answers which question](oplog.md#which-vector-answers-which-question).

**Behind and standing still is a different thing from behind and catching
up** ([ADR-145](decisions.md)). A member whose inbound replication has
stopped is behind for good, and the rule above, on its own, deferred the
count half against it on every contact for as long as it stayed stopped:
on a three-member cluster where one member's every round failed for half
an hour, the two healthy members ran the check some 250 times each and the
count half never once compared against the wedged member, while four
collections held different document counts on it under the same fifty
names everywhere — the existence half agreed, the count half never looked,
and every member's gauge read 0 with `ran` climbing. So the count is now
dropped only while the peer is behind **and advancing** — its processed
position on some origin it trails this node on moved since the last
checked contact. Once that position has come back unchanged on **3
consecutive checked contacts and for a minute**
([ADR-324](decisions.md)), the peer is read as standing still and its
count is compared: a backlog draining moves on every round it completes,
and a member that has stopped does not. The minute is there because three
contacts are over in three seconds with a short `cluster.sync_interval_secs`,
and a member that builds an index or is short of processor time takes longer
than that for one round. Up to 0.76.0 its peers took it for stopped, found its
count apart and replayed its whole oplog for nothing. One that takes more than a
minute can still be taken for stopped. The replay is for nothing then too, but it
does not hold up what that member writes. The peer's own local writes do not count
as movement, and neither does this node's own progress; only the peer processing
more of an origin it trails does.

**The same holds the other way round: this node behind the peer**
([ADR-168](decisions.md)). This node reads its own count once per tick,
before that tick's pulls, and uses that one reading against every peer it
contacts that tick; the peer reads its count when the probe reaches it,
after them — so a member taking in a peer's steady writes
compared a count that predated entries the peer's count included, found
its own lag, and after two contacts confirmed a divergence and ran a
repair that found nothing. Measured before this rule, on a healthy
three-member cluster under ordinary bulk ingest: replicas confirmed within
seconds, ran `Replay` repairs of 20–36 s, pushed
`kimmy_sync_repair_rounds_total` into the hundreds, and held this gauge at
1–2 for about three minutes, while walks taken at that moment found only
missing ids and no document at a different version. So the count is also
dropped while **this node**, as of the moment its count was read, had not
processed everything the peer can **serve** — the pull's own question —
and was still moving. What the peer can serve, not what it has processed:
a peer can have processed an entry it can never send, and this node would
otherwise read as behind it on an idle cluster until it pulled from that
entry's origin. A member whose own inbound replication has stopped is still
checked — by its peers, whose side of the rule compares a member standing still
for **3 consecutive checked contacts and a minute**. The rule, in one line: the count
probe is deferred only while either member trails the other on some origin
and is still moving there ([ADR-146](decisions.md), [ADR-168](decisions.md)).
Because this node's reading is taken once for the whole tick, against the
second and later peers of a tick it also predates what the pulls from the
earlier peers brought in, so on a cluster of three or more members taking
writes the count half defers more often than one pair's arithmetic
suggests. That is the safe direction: a stale reading makes this node look
behind and moving, which defers; it cannot make it look level with a peer it
trails. Re-reading it per peer would mean counting the collection again for
every peer.

**The count half does not compare against a member that keeps writing, by
design.** It takes no bulk load: one document a round on one member keeps
every contact against that member deferred, because the member checking
trails it on its origin and is moving; on a cluster where members keep
writing, no count is compared for as long as the writes go on. Contacts
between two members that are level with each other still compare. **In practice that makes the count half an idle-cluster tool:** on a cluster with any continuous traffic it compares only between members that are both quiescent, and will essentially never fire. Counts that are legitimately in motion cannot be compared
honestly, and a gauge that fires on ordinary catch-up is worse than one
that says nothing. **The existence half still runs** — a collection one
member holds and another lacks is still reported under load — but a run of
missing documents inside a collection every member holds is not detected
against a member that keeps writing until its writes pause long enough for a
comparison: `deferred`
rising and `compared` flat during a bulk load is this, not a fault, and an
operator watching this gauge during one should not read its 0 as agreement
on counts.
`kimmy_sync_divergence_count_probes_total{outcome}` counts each checked
contact as `compared` or `deferred`, so a count half that has never
compared against anyone is a flat `compared` beside a rising `ran`, rather
than a 0 on the gauge that looks like agreement. `compared` + `deferred` is
at most `ran`, not equal to it: a checked contact increments neither when
the rotation named no collection, when this node's own count of the named
one failed, or when the peer's answer carried no count because it does not
hold the collection, which the existence half reports. Confirmation is unchanged:
two consecutive probes of the same collection against that peer, both
compared, both mismatched.

**The idle-cluster reading.** On a converged cluster with nothing being
written, `deferred` should not rise: every member has processed everything
every other member has, and each checked contact compares. A steady
trickle of `deferred` on an idle cluster means that the cluster is not as idle as it looks and
some member has a real backlog, which `kimmy_replication_lag_seconds`
shows. A member catching up (`kimmy_catching_up` says so) also defers every probe
against it, and its own, until its marker clears. `deferred` rising on a
*busy* cluster is ordinary either way.

**What it cannot catch.** A document present in equal numbers on every
member but with different content — a lost update that still counts, rather
than a lost document — is invisible to the count and existence halves. From
0.48.0 the cut digest ([below](#the-cut-digest)) compares it, between two
0.48.0 members and at a cut, and only reports it; before that, or against a
member older than 0.48.0, nothing does. A **definition** the members hold
differently (an index one has and the other lacks, a different TTL or filter)
is invisible to all three until 0.49.0, when the definition digest
([below](#the-definition-digest)) compares it, between two 0.49.0 members. **A count divergence until its collection has been
probed twice running against the same peer** — reaching its turn once
detects it but does not confirm it and does not move the gauge; nothing
about a different collection being probed against that peer in between
resets or advances that count, only a clean probe of the *same* collection
does. **A count divergence on a peer that has not processed everything this
node has and is still moving** — the count half is deferred against it
until it either catches up or stands still for 3 consecutive checked
contacts and a minute, and a member wedged on one origin's entries while still pulling
another member's reads as moving until that other origin has drained
([ADR-145](decisions.md), [ADR-146](decisions.md)). **A round
whose pull did not reach the peer's tail — see "what a `0` reading means"
above.** **Anything while this member's own round is stuck** waiting on
the single writer to apply what it pulled: the check runs inside the
round, and the gauge, both counters and the age are pushed at the end of
the tick, so all of them freeze at their last values rather than saying
so — measured on a three-member cluster, a member some 30,000 documents
behind read 0 for as long as its round sat behind the writer (the "both
flat" reading above). Anything on a peer this node is not
currently paired with in a round (`cluster.fanout` bounds the peers contacted
each round, the same bound anti-entropy itself is subject to). A collection
this node holds that a peer does not — the reverse direction is the peer's
own discovery to make when its own loop pulls from this node, so a collection
created moments ago and not yet replicated outward is never flagged from this
side either. And a vector index's own shadow storage **while the collection it
serves is present on the same node**: excluded from both halves of the
comparison because its lifecycle deliberately trails that collection — only
the owning member builds one — so a divergence confined to a shadow that still
has its base collection is as invisible to this check as it is to the
collection listing routes.

An **orphaned** shadow, whose base collection this node does not hold, *is*
compared ([ADR-138](decisions.md)). That is not lifecycle lag — nothing builds
a shadow for a collection that is not there — and excluding it made a whole
database present on one member and absent on another invisible, because a
database left holding nothing but a shadow was filtered out on both sides of
the comparison. The state that found it: a `DELETE /v1/db/{db}` sent to every
member at once, where each peer's local drop raced the owner's still-replicating
shadow, and the database came back on the peers holding only the shadow. Measured
before the fix on a live three-member cluster: over **60 seconds** of a real
one-sided difference with this gauge at `0`, `{ran}` climbing on every member
and `{skipped}` never leaving `0` — the reading that is supposed to mean
*checked and agreed*. **Issue a database drop once and let it replicate**, and
recreate the database on the member that dropped it or after every member lists it
gone; see the drop contract in [HTTP API](http-api.md).

**This is observability, not repair.** The check reports a divergence; it
never resolves one. Recovering a member found to hold less than its peers is
an operator decision — reset it and let anti-entropy or a snapshot refill it
— the same as any other divergence this cluster can report.

**A second wire change in this release.** `AskDivergence`/`Divergence` are
new cluster-protocol messages, alongside the `Entries` shape change this
release also ships ([ADR-127](decisions.md)) — neither a collection list nor
a document count is derivable from the existing version-vector or entry
exchange, so this could not ride the existing wire. See the "Upgrading a
cluster to a version with the divergence check" callout further up this page
for the rollout shape, which differs from `Entries`' in when the failure
surfaces.

#### The cut digest

**0.48.0 adds a third comparison, for the case the count cannot see.** The count half compares how many live documents a collection holds, so a document updated on one member and never on the other (a lost update) leaves every count equal. The **cut digest** compares what each member holds by `(_id, stamp)`: a kept XOR of a hash of each live record's key and stamp, one row per collection, moved in the same transaction as every write ([ADR-230](decisions.md)). It is compared **at a cut**: the highest stamp per origin both members have processed. Anything either member holds above the cut is *uncovered*, and is left out of both digests, so a write one member has and the other has not yet received is never read as a divergence. A collection nothing was written to above the cut is *quiet*, and its digest is one row read; a busy one costs one scan of the oplog above the cut, bounded to 200 ms and 8 MiB per request (**cold, the 200 ms binds first, about 2 MB**; a recent tail is normally in the page cache, where 8 MiB takes milliseconds), one probe answered at a time per member. A scan over its budget defers the collection (`budget`) and is counted, which is expected on a busy collection whose tail is cold.

**The repair (0.50.0).** A confirmed digest finding (two compared mismatches running) moves `kimmy_sync_digest_divergent_collections` and `kimmy_sync_divergent_collections`, logs one `WARN` (`a confirmed digest divergence; a document repair is planned`, again at most every ten minutes while it stays confirmed) and **plans a document repair** from the peer, unless `cluster.divergence_repair` is `false` (then the line says `detect only, no repair is planned` and each skipped plan is counted `disabled`). The repair is a scoped snapshot of the one collection **applied as rows over rows this member already holds**:

- a row is written only if it is **strictly newer** than the row held (live or tombstone), and a delete is applied only over a live document it out-stamps;
- an id this member holds **nothing for** is `left`, not written, **unless it is young**: stamped after every tombstone cutoff either member has applied (`kimmy_gc_tombstone_horizon_seconds` on both), in which case no delete of it can have been collected and it is a lost insert, written and counted `created`. A sender that predates the horizon (a 0.49.0 member) sends none, and then nothing is young;
- no definition is restored, nothing is dropped, no vector state is touched, no cursor is stored, and no coverage is granted. A repair that restored an index would rebuild one an operator removed.

**Rows the repair leaves (`left`).** A live row this member holds nothing for and that is not young is either an insert it never received long ago or a document it deleted whose tombstone has since been collected, and the stamps cannot tell which. The repair therefore writes neither; it logs `a divergence repair left rows it will not write; the operator rule in operations.md decides` with the count and the first ten ids, and the finding stays. **The operator rule:** compare the id on both members; if the member that lacks it never held it (it is on the other's side only because of a lost insert) re-insert it through the member that lacks it; if the member that lacks it deleted it on purpose, delete it on the other. Tombstone rows (`left_tombstone`) are digest-invisible and need nothing.

**The loop guard.** A repair that cannot change anything must not run for ever, and a repair that works must not hide a bug that keeps producing the divergence. Per `(peer, collection)`, in memory (a restart forgets it, so a crash-looping member makes one more pull per finding per start):

- a repair is **judged at the first compared digest after it ends** (`kimmy_sync_digest_repair_judgements_total`): a match is `effective`; a mismatch is `ineffective` and backs off 5 min, 15 min, 45 min, 2 h 15 min, then 6 h (about four a day at the cap). A repair that wrote a **row at or below the finding's cut** lowers the level to 1, so a genuine new divergence waits minutes, not six hours; rows above the cut (the tail that ordinary replication also brings, under live writes) are not progress, so a standing ambiguous id in a written collection climbs to the cap;
- a repair no compared digest judged within three rotation periods (at least 30 minutes) is `unjudged`, changes nothing but the cooldown, and every second one in a row counts as one ineffective step;
- an abandoned repair (three Converge rounds that landed nothing) and a `dropped` page each climb one level at once, so a peer whose pages always fail is repaired on the back-off schedule, about eight times a day, not at every cooldown; a repair that ends without a result to judge (`transient`) because a whole-database pull took over, it was cancelled while queued, or a definition page did not carry the collection changes nothing but the cooldown, and the **third in a row** of those for one peer and collection climbs one level (a peer error or a stop ends a round, not the repair, and reaches here only as an abandon) and logs `WARN` `a divergence repair has ended without a result three times running; backing off`, so a failure that repeats cannot retry at the cooldown for ever;
- more than three clear-and-recur **episodes** in a rolling hour stop the collection for six hours (or an hour with no confirmed finding): `ERROR` `a divergence recurs after repair; repair of this collection is stopped`, `kimmy_sync_digest_repair_stopped_collections` above 0. Episodes are counted per collection and per kind of repair (a digest repair that cleared its finding is no recurrence of a definition finding that stands). Episodes of **different** peers within three rotation periods, capped at 15 minutes, are one: a partition that heals on five members is not a loop. The same peer's recurrence always counts, however many collections the member holds.
- `WARN` `a divergence repair did not clear the finding; backing off` once, on entering level 2.

**Pace.** A document or definition repair never starves the peer's ordinary replication. After any such pull to a peer, the next contact with it is an ordinary one, whichever repair is next; a document repair's round is at most 20 pages (up to 512 documents each, fewer when they are large) or 10 seconds, and it resumes two contacts later where it stopped. So a repair of a large collection takes twice as many contacts as pulls. A document repair also ends, and is judged, once it has walked this member's live count of the collection at planning plus `cluster.repair_max_documents`, counted in the documents and tombstones its pages carried, so a collection under heavy inserts cannot hold it for ever.

**What a restart or a member that is down loses.** The loop guard's state (levels, back-offs, episodes) is kept for a member until it has been absent from the live member list for **12 hours**, not just the tick it is down: the cluster has no configured member set to prune by, and a peer that restarts or is cut for seconds would otherwise be repaired again at level 0 on its return. A member removed for good loses its state after the 12 hours. With `cluster.divergence_repair = false` the findings of a removed member are not pruned at all, and the divergence gauges are exactly 0.49.0's.

**Gates.** Not planned while this member or the peer is catching up, while a whole-database pull is pending for that peer, while a count repair of the collection is queued, active or cooling, or for a collection with more than `cluster.repair_max_documents` live documents (`too_large`; a count that cannot be read refuses too). A refused plan is counted once per standing finding in `kimmy_sync_digest_repairs_total`, not at every contact.

**The check checks itself.** Before a mismatch is reported, this member verifies its own kept row for the collection against a walk of that collection's record headers, in one read transaction (so the row and the walk are one state) and under a time and byte budget, one at a time. A row that drifted is corrected by an XOR delta in a short write transaction (the writer is never held for the walk), `kimmy_sync_digest_drift_total` counts it, an `ERROR` is logged, and nothing is reported for that comparison. A verified row is not walked again for ten minutes while it is unchanged.

**The first start of 0.48.0, the start after any crash or kill of 0.48.x, and the start after a stop that ended before that walk had completed, walk `DOCS` once** to build the digest rows, in the same pass that rebuilds the live counts: chunked, each chunk committed, honouring a stop, with `phase: counting` and `done` and `total` on `/readyz`, and one `rebuilt the live document counts before serving` line with `records`, `bytes`, `chunks`, `elapsed_ms` and why it ran. Cold, on a spinning disk, this ran at about 10 MB/s in measurement, so the walk of a large store takes minutes. **A stop during the walk resumes from where it stopped on the next start; a crash or a kill during it starts the walk again from the beginning.** A stopped walk leaves the counts mark out too, so a rollback to 0.47.2 right after it rebuilds the live counts once, and nothing else.

**A write whose maker is gone, held only as a snapshot page's state (0.62.0).** The comparison sets aside what lies above the cut, and a write that reached a member only as a page's state, its maker lost before any member took it as an entry, stays above every cut for good: before 0.62.0 a delete deferred the collection (`bare_tombstone`) and an update was compared without it, found equal. **An origin is stalled** against a peer where, on every answered probe of the pair over at least 10 minutes and at least three probes, the cut at that origin has not moved, one of the two members holds a record above it (a bare tombstone among them), and neither member's version vector is above it: an entry either holds above the cut is one a window can still bring, which is lag, not loss. A stalled origin is **compared whole**: nothing at it is set aside, on either side, and a difference is a mismatch like any other, so two in a row confirm a finding and plan the document repair above, which brings the newer document or the carried delete to the member that lacks it. The collection goes on being compared while the origin stays stalled, equal once converged. The stall is judged per peer, in memory, so a restart starts its count again. **What it does not do:** no member's vector rises over the write, so a resume's wait still names the lost member and a held span still refuses a resume from another member's token; a document the lacking member never had is written only if young (above), and a tombstone horizon starts at the open of a new or restored store and after a build change, so after a restore or an upgrade the repair leaves it `left` and the finding stands; with `cluster.divergence_repair` off the finding is reported and nothing is repaired; and where the other member of the pair lags too for those 10 minutes, a finding can come early. A delete where the two members' counts differ is mended sooner by the count half's repair: its replay, refused below the bare tombstone's span ([ADR-284](decisions.md#adr-284--a-bare-tombstone-is-a-held-span-and-a-repair-that-gives-back-a-write-the-member-claimed-ends-its-streams)), falls back to the collection's snapshot, whose delete is taken whatever its sender's coverage ([ADR-163](decisions.md#adr-163--a-peer-may-only-deny-what-its-own-coverage-names)'s addendum). See [ADR-230](decisions.md#adr-230--the-cut-digest-a-kept-xor-per-collection-compared-at-the-cut-two-members-have-both-processed-finds-the-lost-update-the-count-cannot-see)'s 0.62.0 addendum on a stalled origin.

**What to do with a digest finding.** It names a pair of members and a collection, **not the member that is behind**, and the API cannot always tell you. Before wiping either member, compare `(id, stamp)` of that collection on both.

1. Read the collection from each member directly with `POST /v1/db/{db}/coll/{coll}/find` and `"stamps": true` in the body (the response carries a `stamps` array parallel to `documents`; page with `nextCursor`), or one document with `GET /v1/db/{db}/coll/{coll}/docs/{id}`, whose `ETag` is the stamp ([HTTP API](http-api.md), conditional writes). Write nothing to the collection while you compare, or read again the ids that differ.
2. **Only an id that both members hold, at different stamps, shows who is behind: the member with the older stamp.** An id that only one member returns is **ambiguous**: the other may never have received it, or may have deleted it at a newer stamp, and a deleted document leaves a tombstone that `find` does not return. What the API shows is therefore not the rule replication applies, and you cannot establish from it that absence loses.
3. **Since 0.50.0 the repair does this for you** for the ids both members hold at different stamps and the young lost inserts; what it leaves is `left` (above). **Wipe a member only if every id that differs is present on both members and that member holds the older stamp on every one of them**, and only if the repair has not cleared it: if any differing id is present on one member only, wipe neither (apply the operator rule above), because wipe discards what only that member holds.
4. Then reseed the member that is behind (and only when step 3 allowed it): wipe its data directory and let it catch up from its peers ([A damaged store](#a-damaged-store)); it starts marked as catching up and refuses requests until it holds what they hold ([A member that is catching up](#a-member-that-is-catching-up)).

#### The definition digest

**0.49.0 adds a fourth comparison, for the schema.** The existence half compares which collections two members hold, the count half how many documents, the cut digest which `(id, stamp)` pairs. None of them looks at what a collection **says about itself**: its indexes and its vector configuration. Two members can hold the same documents and different indexes for good: a member that refused a replicated index (a TTL it could not build; ADR-123) lacks it while its peers hold it, and two members that created one name with different filters can each keep their own. **The definition digest** compares a hash of each collection's definitions between two members, at a cut, on every checked contact. It needs no kept state, no walk at start and no change to the write path.

**What is compared.** Exactly what the engine itself calls "the same definition" when a create meets an existing name: each index's fields (in order), `unique`, its enforcement, `expireAfterSeconds` and its partial filter (the top level of a filter is a conjunction, so its order does not matter; inside a field's operand it does), plus the name; and the vector configuration (what it says, not the stamp of its last change). **Not compared:** `multikey` (a local observation of the documents), the stamps, the collection's own `created` and floor, and vector shadows. `created` is a per-member date by design (ADR-235): two members that created one name independently keep their own for good, and nothing in the cluster treats the difference as a divergence.

**The repair (0.50.0), for one case.** A confirmed finding (two compared mismatches running) that a refusal hint does not explain moves `kimmy_sync_definition_divergent_collections` and `kimmy_sync_divergent_collections`, logs one `WARN` per collection (`a confirmed definition divergence; a definition repair is planned`; again at most every ten minutes; at most twenty per peer per tick, then one summary line) and **plans a definition repair** unless `cluster.divergence_repair` is `false`. The repair pulls **the first page** of the peer's scoped snapshot, ignores its documents, and builds **at most one plain index this member lacks by name and the peer holds**. Everything else stays a finding for you: a **rival** under one name (`rival`), a **unique** index (`unique`: building it can refuse documents), a **TTL** index (`ttl`: the next expiry pass deletes documents), a vector configuration, an index the peer dropped and this member still holds, an index of a life this member buried (`history`), an index this member dropped after it was made (`tombstoned`), and an index at or below the collected-through horizon (`ambiguous`: a drop this member made may have been collected, and rebuilding it would put back an index you removed). Each is counted in `kimmy_sync_definition_repair_indexes_total{result}`; the repair's INFO line says `built 1, skipped 1 unique` in one line. **When a repair skips any index it also logs one `WARN`, `a definition repair left indexes it will not build; the operator rule in operations.md decides`**, with the peer, the collection, `built`, a count for each kind (`unique`, `ttl`, `rival`, `history`, `tombstoned`, `ambiguous`, `gone`, `too_large`) and `left`, the first ten indexes it left as `name (kind)` (a skip that names no index, such as `gone`, adds none). It is not logged for a collection that is gone, which is retried. The finding stays and the gauge stays at 1; the kind says which of the remedies below applies.

**The writer hold.** The build holds the single writer for its whole length (a `WARN` at the start names the collection, the index and the document count). Writes to this member wait, and `kimmy_write_lock_wait_seconds` rises. `cluster.repair_max_index_documents` (default 250,000 live documents) bounds it; the figure is re-read immediately before the build, and at most one index is built per repair. A repaired index is appended at its own stamp and relayed like any restored definition.

**The loop guard** applies as for the document repair (the judgement is the first compared **definition** digest after the repair; `explained` is not effective: the finding stops being repaired).

**What to do with a definition finding.** It names a collection, the peer and the definition. When a definition repair has run, the `WARN` that says it left indexes names the kind of each (`name (kind)`): `unique` and `ttl` are the two to read first, as below. **The finding is about metadata; the remedy is not.** Before recreating anything, read both members' view of the collection's indexes (`GET /v1/db/{db}/coll/{coll}/indexes` on each) and compare the definition the finding names, **`expireAfterSeconds` and `unique` first**: **recreating a TTL index at a shorter value deletes the documents older than it, on every member**, and a recreated unique index files violations for the duplicates that exist (ADR-123, ADR-139). Choosing which of two TTL values is intended is choosing which documents survive. No member is wiped for a definition finding. Dropping the index and creating it again through one member makes a later stamp win on every member that applies the entry; a member that **refused** the definition (the finding or the `explained` outcome shows it; `kimmy_sync_ddl_refused_total` may have risen once, at the time) will refuse it again, and a member holding an index with no creation stamp refuses a rival (`a_rival_definition_with_no_creation_stamp_is_still_refused_and_counted`): the finding is then correct and unrepairable until that member runs a build that can apply it.

**Worked example: a member without the TTL index.** Member B refused a replicated `ttl_created` (a TTL over a field it could not build under its documents). B lacks the index, A and C hold it, and no document expires on B. `kimmy_sync_ddl_refused_total` rose on B once, at that delivery, and has not moved since. B also remembers *what* it refused, and A and C see that B's definitions differ from theirs **because of a refusal B holds**: the collection counts as **`explained`** and not `compared`, the gauge does not move, and the signal is `kimmy_sync_divergence_definition_probes_total{outcome="explained"}` rising, which holds across a restart because the hint is a stored row. Read the indexes on both members (`GET /v1/db/{db}/coll/{coll}/indexes`) to see what differs. When the operator creates the refused index on B (the remedy above), the hint is removed with it, so a later loss of the same index on B is a finding again.

**One true positive to expect in the first round.** A late drop's sweep (ADR-231) removes the indexes and the vector configuration a newer life took in of the life before it, but **leaves an index with no creation stamp and a configuration with no `vector_changed`**, since they cannot be told from the newer life's. If a member holds such a definition and its peer does not, the definition digest reports it as unexplained.

**A stamp that does not advance.** A collection whose definition was made or dropped above the cut is deferred (`definition_above_cut`): it is in motion. If the stamp comes from a node this cluster can no longer hear from (a decommissioned member whose last create reached one member), the cut never covers it and the collection is never compared with that peer. After sixty contacts on which the cut at the stamp's origin did not advance, one `WARN` names the origin and says the stamp has not advanced; a peer that is only lagging never reaches it.

Refusal hints are rows in the member's metadata, so a backup carries them, and they are never trusted without being re-derived: a stale one (a restore, a recreated collection, a definition changed since) explains nothing.

### Tracing

Off unless you point it at a collector. There is no `enabled` flag: setting
`telemetry.endpoint` is what turns it on.

```toml
[telemetry]
endpoint = "http://otel-collector:4318"
```

```bash
KIMMY_OTLP_ENDPOINT=http://otel-collector:4318 kimmyd run
```

Or try it against a collector you throw away:

```bash
docker run --rm -p 4318:4318 otel/opentelemetry-collector:latest
KIMMY_OTLP_ENDPOINT=http://127.0.0.1:4318 kimmyd run
```

The startup summary reports what was read, so a mistyped section is visible
rather than silently inert:

```
… log=info/Pretty otel=http://otel-collector:4318 (http/protobuf, ratio=1, names=off)
```

| Setting | Env | Default | |
|---|---|---|---|
| `endpoint` | `KIMMY_OTLP_ENDPOINT` | unset | Collector **base** URL; `/v1/traces` and `/v1/metrics` are appended |
| `protocol` | `KIMMY_OTLP_PROTOCOL` | `http/protobuf` | Or `http/json`. **No gRPC** ([ADR-069](decisions.md)) |
| `sample_ratio` | `KIMMY_OTLP_SAMPLE_RATIO` | `1.0` | Parent-based; `0.0` is refused rather than treated as off |
| `include_names` | `KIMMY_TELEMETRY_INCLUDE_NAMES` | `false` | See below and [Security](security.md) |
| `service_name` | `KIMMY_OTLP_SERVICE_NAME` | `kimmydb` | One name for the deployment, not one per node. Nodes are told apart by `service.instance.id`, a random UUID per process that changes at every restart; the start logs it beside the node id as `telemetry instance` |
| `export_timeout_secs` | — | `10` | Bounds an exporter thread, never a request |

**Plaintext only, and refused rather than silently broken.** The exporter is
built without a TLS backend, so an `https://` endpoint fails at startup with a
message saying so. A collector is normally a sidecar or an in-cluster service;
if yours is across an untrusted network, run one beside this node and let that
forward over TLS ([ADR-069](decisions.md)).

**An unreachable collector never touches serving.** Spans go to a batch
processor on its own threads, exports are bounded by `export_timeout_secs`, and
nothing on the request path waits for either. A node configured against a dead
port serves at unchanged latency and keeps serving — verified, not asserted;
the numbers are in [Benchmarks](benchmarks.md).

**A failed export is retried.** One that cannot connect, or that the collector
answers 429, 502, 503 or 504, is tried again up to three more times, with
backoff, and a `Retry-After` on a 429 or 503 is honoured. A retry starts only
while time is left in `export_timeout_secs`, and a `Retry-After` that would
run past it ends the export instead; but each attempt may itself take the
whole of it, so one export against a slow collector can take up to about twice
`export_timeout_secs` (20 s at the default), on an exporter thread. Each failed
export logs its retries at `WARN` on the `opentelemetry` target
(`Export.Failed.*`), and a throttled one at `INFO`. **The stop is bounded
regardless:** the exporters get two seconds between them on the way out, on a
thread of their own, and are abandoned after that. A collector that refuses
connections now uses most of those two seconds where it used to fail at once,
and one that throttles with a short `Retry-After` all of them, when the node
logs that it exited without the last spans and metrics.

#### What you get

| Span | Where |
|---|---|
| `/v1/db/{db}/coll/{coll}/docs` and the other route templates | One per request. Health probes and `/metrics` are excluded, for the same reason they are excluded from the latency histogram |
| `find`, `insert`, `update`, `aggregate`, … | One per executor operation, so REST and MCP produce the same spans — they call the same functions |
| `storage.commit` | The append to the commit log, and the commit after it. redb has a single writer and every commit is one, so this is what a write *cost* |
| `cluster.sync` | One per peer per anti-entropy tick, covering every pull the tick made from that peer, with `applied` and `ddl` summed over them and `lag_ms` from the last ([ADR-157](decisions.md)) |
| `vector.process`, `vector.embed` | The embedding worker: one `vector.process` per oplog entry, one `vector.embed` per provider call with its `documents` and `chunks` — a remote provider is a round trip per batch, and this span is that round trip |
| `webhook.deliver` | One per batch, and it **injects `traceparent`** so a receiver can continue the trace |
| `oidc.jwks_refresh` | The signing-key fetch |

Inbound `traceparent` and `tracestate` are honoured, so a request that arrives
from another traced service continues that trace rather than starting its own.
Sampling is parent-based for the same reason: a ratio applied independently per
node produces traces with holes in them.

#### Names are off by default

With `include_names = false` — the default — a span carries no database name,
no collection name and no request path. Span names come from the route
*template* and the operation, so there is nothing in them to redact. Turning
the flag on adds `db.namespace`, `db.collection.name` and `url.path`, which
publishes your schema to whatever holds the traces
([ADR-068](decisions.md), [Security](security.md)).

**Only spans are exported, never log events.** `tracing-opentelemetry` would
otherwise attach every log line inside a request to its span with that line's
own fields — `db`, `collection`, `user`, webhook URLs — none of which was
written with a collector in mind. The cost is that a trace does not carry the
log lines from inside it; correlate on time and node instead
([ADR-068](decisions.md)).

Audit records never reach the collector at any setting: they carry principal
names, and `RUST_LOG` routing of `kimmy::audit` is the surface for them.

#### Metrics over OTLP

The same counters `/metrics` renders are reported through the collector as
observable instruments reading the same atomics — bridged, not duplicated, so
the two surfaces cannot disagree ([ADR-070](decisions.md)). `/metrics` itself
is unchanged and stays the recommended scrape target.

The OTLP names are **not** the Prometheus ones. They drop the `_total` suffix
and use dots — `kimmy.requests`, `kimmy.responses.4xx`,
`kimmy.replication.lag` — because a counter named `kimmy_requests_total`
re-emerges from a collector's Prometheus exporter as
`kimmy_requests_total_total`.

`kimmy.replication.lag` is a floating-point gauge since
[ADR-175](decisions.md), in seconds to the millisecond; it was an integer
gauge of whole seconds. A collector pipeline that typed it as an integer
needs to accept a double.

**One series is measured per surface rather than shared: `kimmy.runtime.stall`.**
It is a high-water mark that resets when it is read, and `/metrics` and the
collector read on unrelated schedules, so a single mark would mean whichever
read first took the value and the other reported a window it never measured.
Each surface keeps its own mark, fed by the same observation, so each reports
*the worst stall since that surface last reported one* — the same meaning on
both, over different intervals. Do not expect the two to print the same number
at the same moment; expect each to be correct about its own window. It is also
in microseconds over OTLP (`us`) where `/metrics` renders seconds, because the
interesting values are well under a second.

Every other bridged series is a counter or a level that a plain read serves, so
for those the two surfaces genuinely cannot disagree.

**The engine's block is bridged too** — `kimmy.databases`, `kimmy.collections`,
`kimmy.unique_violations`, `kimmy.commits`, `kimmy.fsyncs`,
`kimmy.commits.grouped`, `kimmy.storage.bytes`, `kimmy.storage.blocks_missing`, the
`kimmy.commit_log.*` and `kimmy.checkpoint*` ones, `kimmy.storage.cache.max_bytes`,
`kimmy.vector.index_cache.bytes`, `kimmy.vector.index_cache.max_bytes`,
`kimmy.vector.graphs.stale`, `kimmy.vector.graph.builds_pending`,
`kimmy.vector.graph.unreached_sample`,
`kimmy.process.resident.bytes`, `kimmy.process.resident.peak.bytes` and
`kimmy.up` — read fresh at each export exactly as `/metrics` reads them at
each scrape ([ADR-142](decisions.md); the two process gauges since
[ADR-147](decisions.md), unit `By`). Before ADR-142 the engine's series were
on `/metrics` and not on the bridge, so a collector-only deployment could not
see unique violations, what commits cost, storage size or the vector
cache. The two count gauges cost a metadata scan per export, as they cost one
per scrape; the two process gauges cost one read of `/proc/self/status`. An
export whose engine reading fails reports nothing for that interval rather
than zeros.

---

## The audit log

A structured record of **authorization decisions** — who was allowed or refused
what, on which collection.

```toml
[audit]
mode = "denials"   # off | denials | writes | all
```

| Mode | Records |
|---|---|
| `off` | Nothing |
| `denials` | Refusals only. **The default** |
| `writes` | Refusals, plus anything that wrote or administered |
| `all` | Every decision, including reads |

`all` writes one line per authorized operation, which on a read-heavy node is one
per request. That is why it is not the default; a denial is rare and is the event
worth watching for.

Records go to the **`kimmy::audit`** tracing target, so they can be routed
separately from the application log:

```bash
# JSON lines, audit at info, everything else quieter
KIMMY_LOG_FORMAT=json KIMMY_LOG_LEVEL='warn,kimmy::audit=info' kimmyd run
```

Each record carries `user`, `action`, `db`, `collection`, `decision`,
`roles`, `federated` and `unauthenticated` — the last two distinguishing "root
did this" from "somebody the identity provider called root did this" from
"the server was started with authentication disabled". A federated record
also carries `display` when `auth.oidc.subject_claim` resolved to something
other than the subject — a readable name for the person reading the log,
never the identity anything was decided on
([Security](security.md#a-readable-name-that-is-never-an-identity)).

Emitted from the single authorization point rather than from each route, so a new
route is audited by virtue of being authorized at all ([ADR-042](decisions.md)).
An unknown mode is refused at startup, because a typo would otherwise produce a
server that records nothing — indistinguishable from one nobody has attacked.

**Logins are not in this stream.** A failed login is not an authorization
decision; it is logged separately and counted as `kimmy_auth_failures_total`.

---

## Backup and restore

### Taking a backup

The node takes it, while it is serving:

```bash
curl -H "Authorization: Bearer $TOKEN" \
     -o kimmy.backup \
     https://your-node:7878/v1/admin/backup
```

Requires **`admin` over `*`** — a backup is every document on the node, so a
lesser grant would read past its own scope. There is no grant-filtered backup: a
partial backup that looks whole is a restore that silently loses data.

It runs inside a read transaction, so it is a consistent snapshot of one instant
and writers are neither blocked nor affected. The walk writes the backup to a
temporary file in the data directory, beside `kimmy.redb`; the transaction closes
when the walk ends, before the first byte is sent, and the file is then streamed
to the client. A slow client therefore pins neither redb's pages nor the
member's memory. The file is unlinked from the moment it is created, so a
client that disconnects, a crash or a walk that fails leaves nothing behind: the
space comes back when the transfer ends ([ADR-170](decisions.md)).

**What a backup costs, so size for it.**

- **Time**, in proportion to the store and to whether the database file is in
  page cache. Three members of a three-member test cluster with stores identical
  to the byte, 4.29 GB each, took 92 s, 330 s and 1,903 s, the spread being how
  warm each member's cache was; an 808 MB backup took 15 s. The response headers
  arrive only when the walk has finished, so nothing is received for that long.
- **Disk**: free space in the data directory equal to one backup, for the walk and
  the transfer together. A backup that runs out of space answers `500`, and the
  `ERROR` line with `event` `backup failed` names the directory and the operating
  system's error.
- **Memory**: redb's page cache, filled to its cap. The walk reads every page of
  the store through redb's read cache, so on a store larger than
  `storage.cache_bytes` the member's anonymous memory rises to the cache cap
  ([an eighth of the memory](#the-two-caches) by default) during the walk and stays there under the allocator
  afterwards, as any full read does. The spilled backup itself is file-backed
  and not resident; the handler adds one read chunk. Measured on 0.29.0: a
  531 MB backup on a partly warm cache raised resident memory by 91 MiB. Until
  0.29.0 the finished backup was also held in the heap until the client had read
  the last byte, and that was the cost that mattered: an 808 MB backup took a
  member to 1,789 MiB of its 2 GiB container limit, and one of the same size in
  an earlier round to 1,838 MiB.

**The request deadline does not apply to this route**, as it does not apply to a
change stream: `server.request_timeout_secs` would otherwise cut every real
backup at 30 s. Give your client a read-idle timeout rather than a total one —
`curl` has no total unless you set one — and expect it to wait for the walk before
the headers arrive. The response carries `Content-Length`, so once they do, a
client can show progress and size the rest of its wait.
`kimmy_backup_duration_seconds` records how long each backup took to produce.

**A backup holds everything that was acknowledged before it began**, whether the
database file had it durably yet or only the commit log. It is a logical copy, so
there is nothing else to copy beside it. It does not carry the log: `kimmyd restore`
makes a new one, beside the database file it writes ([Restoring](#restoring)).

> **Still do not copy `kimmy.redb` from a running node**, with or without its
> commit log. redb is rewriting pages underneath the copy, and the result is not
> a state the database was ever in. The endpoint above exists so you do not have
> to.

#### Copying, moving or wiping a data directory

**The store is `kimmy.redb`, `kimmy.format` and the directory `kimmy.wal/`,
together.** The log can hold acknowledged writes that the database file does not
have, after any stop that was not clean. So, on a **stopped** node:

- **Copy or move the whole directory**, not the database file. A copy without the
  log starts only if the store was closed cleanly, and is refused otherwise.
- **Never put files of two copies together.** A log belongs to the one database file
  it was used with, so move the two together, always. A start refuses a log of another
  store or of another copy of this one, and a log with commits that the database file
  does not have ([When a start refuses the commit
  log](#when-a-start-refuses-the-commit-log)). It cannot tell whose an `hnsw/` is.
- **Wipe all of it.** An empty data directory that still has the old `kimmy.wal/`
  is refused, because its commits belong to no store that is there.
- A volume snapshot has to take the database file and the log at the same
  instant. One volume for the data directory gives that.

`hnsw/` is derived and can be left behind: the node builds it again. **Never leave one
beside a database file it was not saved from**, an older copy included. A saved graph
is recognised by how many vectors it holds, not by which, so it can be taken for the
store's own, and vector searches are then wrong without an error.

### Restoring

Offline, because redb allows one process to hold a database:

```bash
# The node must not be running, and the data directory must not already
# contain kimmy.redb or kimmy.wal.
kimmyd --data-dir /var/lib/kimmy restore --from kimmy.backup
```

**A restored node is marked as catching up.** The restore command writes the catching-up marker (`restored`, see [A member that is catching up](#a-member-that-is-catching-up)): a node started on the restored store with peers first waits for its [guard](#two-hosts-of-one-node-and-the-host-that-halts), then refuses requests, is not ready and does no owner work until it holds what they hold. **A single node restored with clustering and membership on and no other member in its seeds stays not ready until it is restored with `--replace`** (or a member that counts dials it). A node that is alone when its guard lets it in, which only a `--replace` restore can be, discards the mark then, and with clustering off the mark is discarded at the start. Writes the node made after the backup are read back from a peer at its first contact, and a restored **cluster** clears by the operator's deletion of the file, not by its members' contacts. A member the cluster lists live that has not answered that replay keeps the node from clearing: past its hold the node serves as `unknown` until it answers or has left (see "Serving as `unknown` because a member owes the replay"). **Restore with this command, never by rolling back a volume or a disk snapshot**: only the command marks the node before it serves and leaves the epoch out of the restored store, so the node's first open mints a new one and its ordinary pull reads back what it lost; a node rolled back any other way keeps its epoch and is protected only by the replay's proof of loss.

Restore **refuses to overwrite an existing database**. An in-place restore turns
a mistyped path into data loss; if you mean it, move the old store aside yourself. **It refuses a directory that has only a `kimmy.wal/` for the same reason**
(`… kimmy.wal already exists, the commit log of a store that was here`): that log
may hold acknowledged writes that are nowhere else. Restore into an empty
directory, or move the old store away whole, its log with it. Nothing is written
by a refused restore.

**A restore leaves a whole store: `kimmy.redb` and a new `kimmy.wal/` of 256 MiB**, with or without
`--until` or `--replace`, in an empty directory or in a halted host's. The command opens the store
it has written, and that makes the log, so the directory needs the room for both before the first start.
The new log holds no write that the database file lacks. If the command fails after it has written
`kimmy.redb`, for want of room or because `--until` was refused, do not start the node on what is there:
move everything in the directory aside, except a `kimmy.containment`, and restore again.

### Point-in-time restore

Restore a backup and rewind it to an earlier instant:

```bash
kimmyd --data-dir /var/lib/kimmy restore \
       --from kimmy.backup \
       --until 1786250131859      # milliseconds since the epoch
```

Take the backup **after** the incident — its oplog is what describes the
incident, and the rewind undoes it.

**What it can undo.** Any document change whose *previous* value is still in the
oplog. `storage.oplog_retention_secs` is therefore the real point-in-time
window.

**What it refuses, rather than guessing.**

| Refusal | Why |
|---|---|
| A target before the oplog horizon | Nothing describes the database before that point |
| A schema change after the target | Dropping a collection purges its documents, and purged documents are not in the oplog either. A drop counts whether the member holds its oplog entry or knows it only as a collection or database tombstone, or as a collection's incarnation floor, as a snapshot page leaves it |
| A document whose value at the target the member does not hold | It changed after the target, and the value it had there is not in this member's oplog: retention collected it, the member holds the document only as a snapshot page's state, or its entries at or below the target are of a collection life a drop ended. It is named in the error |
| A document of a `field` collection whose history at the target may be incomplete | A write of some writer at or below the target is not among the entries the member holds, and no retained entry's state covers it (retention collected it, or the member holds the document only as a state a snapshot page gave it). A document held only as such a state that has writes above the target is refused too: there is no entry to discard and nothing to fold. It is named in the same error |
| A document whose vectors at the target cannot be put back (`byo`, vectors turned off while the shadow stands, or a shadow without its parent) | Without `--allow-missing-vectors`, the restore stops without writing anything and lists every affected document. See [Vectors during a point-in-time restore](#vectors-during-a-point-in-time-restore) |

The last one is the important one. The oplog stores what a document *became*,
never what it was, and a delete stores nothing at all — so a document untouched
since before the horizon and then changed cannot be put back. Leaving it at its
later value would produce a database that looks restored and is not, so the
whole rewind is refused instead. **Nothing is written until every check has
passed**, so a refusal leaves the file exactly as the restore wrote it.

**`field` collections.** A document's state at the target is the join of the merge states its entries carry,
folded in stamp order: what two members wrote concurrently of different fields is both put back, a counter has
each writer's total as of the target, and a delete at or below the target is applied with the lives its context
kills. A collected entry is no reason to refuse when a later retained entry carries its writer's whole state; the
member keeps, per document, the newest write of each writer it no longer holds as an entry, and refuses only when
one of those lies at or below the target and above what the retained entries saw. The retention horizon is the
oplog's (`storage.oplog_retention_secs`), as for any collection. Two things a rewind of a `field` collection does
that a `document` one does not need said: a TTL collection's documents whose `expiresAt` passed between the target
and now are deleted again by the next TTL pass, and every rewind starts a new writer identity (the next open mints
a fresh epoch), which uses one more counter slot per counter and per document for good. Members agree on the state
at the target when they hold the same entries at or below it; an entry stamped at or below the target that reaches
a member after its rewind is joined by the ordinary apply, and the cluster converges on the state of all of them.
A rewound document holds the loss records its retained history derives: the records the joins of the entries at or below the target
derive, and the loss entries at or below it, each applied at its own place in the stamp order by the rule the live apply uses
(the collection's own `K` and cut, and its incarnation floor). A loss entry above the target is discarded with the rest of the
future, and a document that only a late loss entry changed after the target is rewritten without that record (one that cannot be
rebuilt from the retained entries is left as it is, not refused). The rewind reads no clock, so it can keep a record the live member had
expired by its wall clock while the record was parked; that is an allowed extra. A record whose entries retention has collected, and
that no retained state entry carries, may be dropped: a loss entry collected leaves no trace for the check above. That drop is only ever of
an extra, because a required head is either re-derived by a retained state that saw both writes or refused by that check. The records
are at least once ([Deviations](deviations.md)); a rewind keeps them between "every lost write has one, up to `K`" and "none names a write
that did not lose".
Across a collection's incarnation floor, a counter whose increments a write before the floor had hidden can read those increments
again in the rewound state when no single entry carried both the slot those increments made and the write that hid them; a later
repair against a member that held both settles it.

> ⚠️ **A rewound database must not rejoin a cluster that still holds the undone
> writes.** Anti-entropy would put them straight back. Run it standalone, or
> rewind every node.

**A resume token issued before a rewind may redeliver events after the member is reopened.**
A rewind clears the member's epoch, and the open that follows mints a new one, so the member
is no longer the one that issued the token (a plain restart would keep the epoch, and the
token would resume exactly). A change stream or a consumer that resumes with such a token is
served at-least-once: events it had already seen may arrive again. The same holds for a token
issued before a restore.

**Every webhook receiver of a rewound database is told once to read again**, at the first pass,
with a token or without ([Webhooks](webhooks.md#in-a-cluster)). A webhook registered between
the rewind's target and the rewind is undone with the rest of the database: register it again,
and its receiver is told to read. The rewound node leaves the other members a document of its
rewind in `__webhook_progress`, at its start and at each pass of the webhook dispatcher, once a
webhook has been registered. Where it cannot, the start logs a `WARN`, `could not leave the
other members the document of this database's rewind; the webhook dispatcher tries again at
each pass, and sends nothing until it can`, and each pass that cannot logs a `WARN`, `could not
leave the other members the document of this database's rewind; nothing was dispatched`, with
the cause. The pass after the cause is gone sends as usual.

**When one member refuses during an every-member rewind**, bring up none of the
rewound members: a cluster's rewind is all or none, and a member that was not
rewound sends the undone writes back to the others. Either pick a target every
member accepts (each refusal says why it refused: a schema change after the
target, the horizon, or the documents it names), and rewind every member again
from its backup to that target, or restore every member from its backup without
`--until`.

#### Vectors during a point-in-time restore

A vector shadow collection is rewound per source document rather than per chunk.
When a chunk of the set that stood at `--until` cannot be put back (retention
collected its entry, or it arrived only by snapshot page and was refused), the
restore judges the document as the rewind leaves it:

- **Deleted at the target (tombstone at or above the lost set's version):**
  nothing is left of its vectors, it is not listed, and nothing is owed.
- **Server-side embedding provider:** the restore goes on, deletes the
  document's vectors, writes an empty set with no fingerprints once the replay
  floor is recorded (or at startup before serving if interrupted), and marks the
  collection so the owner embeds the document again once the cluster runs. The
  command prints how many documents on this member were given up, warns that
  they are missing from vector search until re-embedded and that any vectors a
  client put by hand for them are replaced, and previews the first 20 ids.
- **Client-supplied vectors (`byo`), vectors turned off while the shadow still
  stands, or a shadow without its parent:** by default the restore stops without
  writing anything, advises joining a member whose restore did not stop from an
  empty data directory to take the vectors by snapshot, and lists every affected
  document one per line. Passing **`--allow-missing-vectors`** goes on instead,
  leaving every listed document without vectors on every member (the empty sets
  replicate so the cluster agrees) and printing the full list. The flag applies
  to a single restore run.

A rewind that discarded nothing (the command reports `0 oplog entries
discarded`) undid no writes, so this rule does not apply to it: the member
rejoins its cluster as any restored member does. Every webhook subscription of the
cluster is then told once to read again, as after any rewind. A rewind keeps what the member
covers at or below the target, lowers it to the target above it, and lowers it
further only below a document it put back to an earlier value or removed, so
that the member asks its peers again for writes of that document it had judged
([ADR-243](decisions.md), [ADR-246](decisions.md)). A document the member's
oplog says was created after the target is removed and leaves no tombstone, so a
write of it at or below the target that another member keeps comes back to the
members that removed it.

**When `storage.tombstone_retention_secs` exceeds
`storage.oplog_retention_secs`, reset a member that was out of touch with a
rewound member for longer than the oplog window**, rather than just bringing it
back: stop it, wipe its data directory and let it catch up from its peers, as
[a damaged store](#a-damaged-store) is reseeded. Such a member can hold a
document from before a delete that only the rewound members applied and then
replaced with a write after the target; the rewind removes that write and leaves
no tombstone, so the member would write the deleted document back. It is the
reset ADR-085 recommends for a member that trailed by more than the tombstone
window, applied at the oplog window ([ADR-246](decisions.md)). With the two
windows equal, the default, such a member trailed by more than the tombstone
window as well.

### The identity comes back with it

A backup carries the node's id, and a restore keeps it. That is what you want
when replacing a node: the id is the tiebreak half of every write's stamp, so a
node that restored under a new identity would become a stranger to its own
history.

> ⚠️ **Restoring one backup onto two nodes gives them the same identity**, and
> the cluster cannot tell them apart — which breaks the tiebreak that makes
> convergence deterministic. Restore is for **replacing** a node, not cloning
> one. To add a node, start an empty one and let anti-entropy fill it.

There is deliberately no flag to mint a fresh identity on restore: it would be
one keystroke between recovering and corrupting a cluster's identity space.

### Two hosts of one node, and the host that halts

A restore makes a second host of a node: `kimmyd restore` leaves the node id in the store and mints a new epoch ([ADR-273](decisions.md#adr-273--an-origin-is-a-node-and-an-epoch-and-a-stamp-carries-both)), so the original and its restore are two epochs of one node. **The newest epoch of a node wins** ([ADR-274](decisions.md#adr-274--a-host-that-is-told-a-newer-epoch-of-its-node-exists-halts-and-the-newest-epoch-of-a-node-wins)): the epoch is in the cluster handshake, and a host that is told a newer epoch of its node exists **halts**.

**Never run the old host after a restore.** Stop it first. If it is still running and answers the restored host, the restored host halts itself unless the restore was run with `--replace`, and with `--replace` the old host is told at its first contact and halts: either is the intended end of one host, and not damage. If members that the restore reaches list the old host's address and the restore cannot reach it, then without `--replace` the restore waits while they list it, and neither halts. **The guard cannot see an old host that no member the restore can reach lists**: the restore is then let in without `--replace`, and the old host halts when they meet, and what only it held goes with it.

**A halted host stays up, and is not ready, on purpose.** An orchestrator that restarted it would put it in a loop.

- `/healthz` answers `200` and `/metrics` is served, where `kimmy_catching_up{reason="halted"}` is `1`: **alert on it**, since nothing else on `/metrics` says that a host is halted. `/readyz` is `503 halted`, in the error envelope, with a `reason` that names the epoch it was told of, the epoch it halted and the recovery. Every other route is `503 halted` (`retry: elsewhere`): a read, a write, a login, `/v1/version`, `/v1/topology`, `/mcp` and a WebSocket upgrade. Nothing is read or written.
- A change stream that was open is closed with WebSocket 1001 and the reason `halted`, which a client reads as `retry: elsewhere`.
- It stops its background work (retention, the drop purger, expiry, the embedding worker, the webhook dispatcher, replication, the cluster listener and SWIM), so the log carries the halt once (`WARN`: `this host is halted`) and not a refusal per tick, and peers see it go down within seconds.
- The halt is durable. A restart starts halted and stays up: `kimmy.containment` in the data directory names the newest epoch it was told of, and the store's halt row names the epoch it halts. A halted start runs none of the ordinary start's writers (the user bootstrap, the registry's record, the reconciles, the collector, the purger) and does not record that it reached serving, so it writes nothing to the store.
- Read the reason from `/readyz`, or from the start log.

**Recovery.** Move the store aside, its commit log and its graphs with it (`kimmy.redb`, `kimmy.wal/` and `hnsw/`, together), **leave `kimmy.containment` where it is**, and run `kimmyd restore` from a backup. **Do not delete what you moved** until you know that nothing in it is missing elsewhere: it can be the only copy of writes this host acknowledged and no other member pulled. The restore reads the file's floor before its first open and mints strictly above the epoch it names (every open of `--until` included), so the recovered host is not halted by the marker. A marker whose named epoch is below the store's own is stale and ignored.

**A restore asks before it joins.** A restored or rewound node does not join the cluster until the answers to its guard let it in, or it was restored with `--replace` ([ADR-274](decisions.md#adr-274--a-host-that-is-told-a-newer-epoch-of-its-node-exists-halts-and-the-newest-epoch-of-a-node-wins)). If a running host of its own node answers a node restored without `--replace`, the restored node **halts itself**, with the reason `the mistaken-restore guard found its node live at another address`. It is let in once a member that **counts** has answered (one that has itself been let in, that has met another node or did not create its store, and that has been a member for about 10 s), no running host of its node has, and no member that answered still lists, for its node, an address that stays silent: where members still list an old address of it and nothing answers there, that takes until they have dropped it, however long that is. **Until then it waits, and no passage of time lets it in**: `/healthz` answers, `/readyz` is `503 catching_up` with `reason: restore_guard` and, once a round has decided nothing, `waiting_on` (how many addresses it `asked`, how many answers came from members that are themselves `undecided`, how many are `uncounted`, and the `silent_named` addresses listed for its node), every other client request is refused (`/metrics` and `/v1/topology` answer, and `kimmy_catching_up{reason="restore_guard"}` is 1), and it expires, embeds and delivers nothing. **No history is removed while it waits** (retention is paused), nor for one `storage.gc_interval_secs` after it joins. That covers the wait only: once it has joined and while it is still marked as catching up, retention runs, and a webhook subscription that falls behind it has its receiver told to read again (`EventsNotRetained`, [Webhooks](webhooks.md)), as on any node.

While it waits, check, in this order:

1. **`waiting_on.silent_named`**: addresses that members list for this node and that do not answer. **One may be the old host, still running, and the two ways out do opposite things to this node.** If you open the path so that this node reaches it, it answers, and without `--replace` **this node halts itself**. If you stop it instead, this node is let in once the members drop the address, which is also what to wait for if it is already stopped.
2. That a member in `cluster.seeds` is running and reachable from this node on the cluster port.
3. That its seeds name another member. A node whose seeds name only itself waits until a member that counts dials it (a new node that has met nobody does not count, and a contact with a waiting node does not change that), and a member dials it only if its own seeds name this node or it lists it; the dial of a seed it does not list waits behind a sync tick that is stuck on frozen peers.
4. Where `waiting_on` counts `uncounted` answers: that a member that answered has met another node, or did not create its store, and has been a member for about 10 s.
5. Where it counts `undecided` answers: whether every member was restored. Then one of them needs `--replace`.

If the guard has let it in and the catching-up marker cannot be written, the node stays held, with one `WARN` (`the mistaken-restore guard passed and the catching-up marker cannot be written`) and its membership already started, until it can.

**`kimmyd restore --replace`** means "this copy is the node". Use it to replace a node that is still running (the old one is told and halts), to restore a node when no other member exists or can be reached, and **on one node when restoring every member of a cluster**; the others then get their answer from it. It names the epoch the restore minted and applies to that store only, and a restore without it leaves no such entry. **A recovered host wins only with `--replace`** when the newer host is still running. It does not mark the copy current: unless the node is **alone** when it joins, it keeps the catching-up marker (and is given one if the restore left none) and clears it as any restored member does. Only a restore run with `--replace` can be alone, since without it another member's answer is what lets a node in. It is alone when no other node answered it, no answer listed another node anywhere but at an address where this node itself answered, and every seed resolved and answered as this node or as the one it replaces. So the marker is kept where a seed is silent, where a seed given by name resolves to nothing, and where a seed names a host that has **already halted** (a halted host answers nobody). With no other member to catch up from, such a node serves as `unknown` once the wait runs out, and stays marked until you delete `kimmy.catching-up`. A node that discarded its marker as alone is marked again at its first contact with another node, until it has caught up; if the marker cannot be written then, that contact goes on and the next one tries again.

**To give `--replace` to a node that is already waiting:** it is a flag of the restore, and a restore refuses an existing store, so you stop the node, move the store aside, its commit log included, and restore again. **Stop the node first, and keep what you move aside if it may have served a client since the restore.** It can have: one that was let in without `--replace`, completed no handshake with any member, served as `unknown` once its wait had run out, and was then restarted, is guarded again, and its store holds writes that the backup does not. A waiting node refuses `/v1/admin/backup` with every other request, and there is no offline backup command. **The new restore does not bring those writes back; the directory you moved them to only keeps them.** So move `kimmy.redb`, `kimmy.wal/` and `hnsw/` aside, **leave `kimmy.containment`**, and run `kimmyd restore --replace` from the backup again, **with the same `--until` if you used one**. **Deleting `kimmy.catching-up` does not end the wait**: the guard holds the node whatever the marker says, and a pass that is not alone writes the marker again.

**After restoring every member**, every member stays marked until you delete `kimmy.catching-up` on one of them; the others then clear against it ([The operator's clear](#a-member-that-is-catching-up)). Marked members pull from each other, but the member you clear starts its owner work at once, webhooks included, from what it holds by then, and that is when every webhook receiver of a rewound database is told to read again: **bring every member up, let them catch up with each other, then delete the marker.** A write waits longer where two backups already disagreed on it from before `storage.oplog_retention_secs` and the member that lacks it counts it as held: only a divergence repair brings it, and repairs wait until the markers are gone (a member that is simply further behind than retention takes a whole-database pull, which the marker does not hold off).

**A new member is not guarded.** A node that creates its store is the only host its node id has ever had, and joins as soon as it is up. With `cluster.membership = false` no node is guarded.

**The bound.** A claimed epoch is believed only within `storage.max_clock_skew_secs` (300 s) beyond this member's clock, the later of its wall clock and its logical clock; a peer's epoch beyond it records nothing, ends the contact with a line naming the peer, the epoch's start and the bound, and is not reached until it is due. A bad row, one recorded for an epoch no host minted, can only come from a holder of the cluster secret, within that bound; there is no command to lower a recorded row. A restore carries no row (the table is not in a backup), so a member restored from a backup taken before the row holds none, and any member left holding it relays it back: do it on **every** member, offline, at once.

**What this does not contain.** Containment is not a lock. It does not stop:

- two hosts on one `(node, epoch)`: a copied data directory, a volume or PV clone, a volume rollback;
- both hosts writing until news meets, or a stale host inside a partition; and entries committed before the halt lands can leave through rounds already in progress;
- a host whose clock is behind the new epoch's start by more than the skew bound: **it is not halted.** It refuses the new host's handshake and is not told, the members that know the new epoch run no round with it, so nothing it writes leaves it, and **it stays up and keeps accepting writes until its clock catches up**;
- a member that restarts before its next write forgets a newer epoch it had only heard in a handshake, and runs rounds with the older host again until its next contact with the newer one;
- a halted start of a store that lacks the `__users` or `__roles` collection (a very old backup, restored and halted at its first start): it fails closed with `opening the user store: this host is halted`, because the halt does not allow the write that would create them. Start it once on 0.62 tooling unhalted, or restore a newer backup;
- a winner picked by clock skew, a tie or intent: the newest epoch wins, whichever host you meant;
- the halted host's acknowledged writes: the recovery wipes its store, and there is no export;
- a restore that reaches the seeds halting a member of production, which is what `--replace` authorizes and its absence makes visible;
- an original that no member the restore can reach lists, as a stale host inside a partition: the restore is let in, and the original halts when they meet;
- a restore that has joined and whose first contacts it cannot dial itself: it serves as `unknown` with owner work off, as any marked member;
- cluster membership off, where there is no guard;
- a holder of the cluster secret claiming any `(node, epoch)` within the bound.

Each restore keeps one of the 64 writer slots per counter and one of the 256 per document for good, and 44 bytes per vector.

### What a backup contains

Documents, collection and index metadata, secondary index entries, the oplog and
its arrival index, tombstones for deleted documents, dropped collections and
dropped indexes, the **servable** version vector, the user store, the node
id, and the holes a snapshot left ([a member that took a snapshot](#a-member-that-took-a-snapshot-and-what-it-will-not-serve), which are `META` rows).

**Not everything the node holds.** Three tables are deliberately left out
because each is node-local and re-derived: the witnessed vector and the
per-origin retention record by the first open, and the record of which oplog
entries this node appended as state rather than as history
([ADR-160](decisions.md)) by the restore itself. Every oplog entry above the
backup's version vector for its origin is one the node held as state (a snapshot
page's row, a scoped repair's, a digest repair's), and the restore marks each of
them again ([ADR-244](decisions.md)); the `restored a backup` line says how many
(`held`). So the restored node claims the backup's version vector and no more,
and takes the history around those entries again from its peers, by entries or,
past their horizon, by a snapshot. **A snapshot the node was part-way through
when the backup was taken is not resumed**: its progress is node-local as well,
and the pages it had applied are held like any other.

Restoring an older backup onto a newer build is supported while the format
version matches; a backup from a *newer* build is refused by name rather than
partially read.

---

## Capacity

| Aspect | Behaviour today |
|---|---|
| Query cost | Index-backed where a secondary index applies, otherwise a collection scan. `POST …/find` with `"explain": true` reports which |
| `skip` | O(n) even with an index; deep paging is expensive |
| Oplog growth | Bounded by `oplog_retention_secs`, enforced every `gc_interval_secs` |
| Start time | An open checks that the version vector covers the oplog by walking every retained oplog entry, keys and values. It records that it did, and later starts read the record and skip the walk; a rewind records it too. **A start walks when there is no record it can use:** the first start of this release, and of any later release that raises the schema or `I_EPOCH`; the first start after a restore, since no backup carries the record; and **every** start of a release before this one, which does not read the record, so a rollback to 0.39 or earlier walks at every start as those releases always did. Each start logs which: `checked the version vector against the oplog`, with `elapsed_ms`, `rows` and `logical_bytes`, or `skipped the oplog walk: the version vector is verified`, whose `rows`, `logical_bytes` and `walk_ms` are what the last walk read and took, which may be long ago (a store verified empty and loaded since says `rows=0`), and whose `oplog_entries` is what the oplog holds now. **The walk's time is that of reading the oplog, its index and what lies between their pages**, more than twice the oplog's bytes where this was measured. Since 0.76.0 the pages are read ahead in the order of the file ([ADR-313](decisions.md#adr-313--the-walk-of-a-first-start-reads-the-file-in-its-order)): 103 s for 2.19 million entries, 2.3 GB, from one spinning disk with nothing cached, and about 300 s where three members started at once on that disk (0.75.0: 210 s, and up to 27 minutes for the three). For all of that it needs some 400 to 600 MiB of memory for the file cache beside the 300 MiB that the member itself takes at the default `storage.cache_bytes`; with 200 MiB a start takes about as long as with 0.75.0. With the store in the page cache it is about 46 s per 10 million entries. Cold, after a reboot or once other work has pushed the store out of the cache, it measured, before 0.76.0, **about 30 s per GB of oplog read on the lab host (round 0420: 1.08 GB in 32.3–32.7 s)**; that is that host's disks, so measure yours from the first start's line. `kimmy_oplog_entries` is what the next walk would read; `kimmy_oplog_verified_entries`, `_logical_bytes` and `_walk_seconds` are what the last walk read and took. **`KIMMY_VERIFY_OPLOG_AT_OPEN=1`** makes a start walk anyway and rewrite the record. A skipping start no longer decodes every oplog key, so damage to one is found by the first read that reaches it rather than at the open ([ADR-173](decisions.md)'s addendum of 2026-09-26) |
| Tombstone growth | Bounded by `tombstone_retention_secs`, same pass |
| Commit log | **256 MiB of disk for each node**, in `kimmy.wal/` beside `kimmy.redb`: allocated and written once, at the first start or by `kimmyd restore`, and never larger or smaller ([Storage](storage.md#the-commit-log)). A start that finds no room for it is refused and says so. It wants a disk of the same kind as the database file, and is on the same volume, because it is in the data directory |
| Database file | Takes the disk space of its whole length as soon as it grows, since 0.74.0, so that what is acknowledged from the log finds room in it later. redb doubles a file of up to 4 GiB and then adds 4 GiB at a time, so that much more space is asked for at once. An older store's file is brought to its full length on the disk at its first start on 0.74.0: `du` then says what `ls -l` says. Where there is no room for a step the node goes on, slower, and says so (`kimmy_storage_blocks_missing`, [ADR-306](decisions.md)) |
| Retention pass | Reads the expired oplog prefix by key range and up to 100,000 documents of the tombstone scan per pass, under read transactions; holds the single writer only to remove what it found, 1,000 records per commit, and for one short commit that moves the violations table's `through` when something was written since the last pass. On a member whose container leaves no page cache for the database file, a scan of that size reads from disk — size a container limit for the file's working set as well as for `kimmy_process_resident_bytes`, or the pass, and every read that misses, runs at the disk's speed ([ADR-151](decisions.md)) |
| Backup | Reads the whole store under one read transaction and writes it to an unlinked file in the data directory, so it needs free space there equal to one backup for as long as the walk and the transfer take; the heap holds one read chunk. Its time follows the store and the page cache — the same dependence as the retention pass above — and three identical 4.29 GB stores took 92 s to 1,903 s. No request deadline applies. See [Taking a backup](#taking-a-backup) and `kimmy_backup_duration_seconds` ([ADR-170](decisions.md)) |
| TTL expiry | At most 1,000 documents per collection per pass, so a backlog drains over several ticks rather than holding the single writer. **One node expires a given collection** (for about one sync interval after a TTL index is created, while a member's sync contacts fail and SWIM keeps it up, and for every collection past the 256 a member's block lists, more than one holder may; the deletes converge); if it is partitioned that collection stops expiring until ownership moves. Watch `kimmy_ttl_expired_total`, `kimmy_ttl_skipped_total` and `kimmy_ttl_skipped_filter_total` |
| Collection drop | Two stages ([ADR-158](decisions.md)). One short transaction removes the definition, records the tombstone and mints the entry, and **the drop answers there**, locally or replicated, whatever the collection's size. Everything the collection held is then removed by the node's **drop purger**, 1,000 rows per commit, the vector shadow in the same chunks, with the single writer released between them ([ADR-189](decisions.md)). So no client and no replication round waits for the removal, which still takes as long as it takes: 62 s for 261,000 small documents, about 120 s for 400,000 documents under ten indexes, and **longer on a cold cache, where it is bound by reading pages from disk**. **A chunk reads its rows before it takes the writer, and holds it only for the deletes and the commit** (the guard that no collection stands under the id is in the hold): the read happens first, in a read transaction, so the hold is milliseconds and no queue forms behind it. The removal's total time is unchanged, since the same pages are read, one chunk at a time, by the purger alone. A chunk's pages are its thousand rows' size, so a cache that holds a chunk is the rule for small documents; documents of some kilobytes each can overflow the smallest `storage.cache_bytes` (8 MiB, shared with the write buffer), and the chunk then reads in its hold what the cache dropped. `kimmy_write_lock_held_seconds{holder="drop"}` and the `read` share of `kimmy_write_lock_held_component_seconds_total{holder="drop",component="read"}` say whether a chunk's hold is still reading. A stop ends the read ahead at once. **From the drop's first commit the collection is gone**: it is not listed, not served, not in a snapshot, not reported by the divergence check, and not recreatable by a repair. **Until the removal is done the name cannot be created again**: a client's creation, or a vectors enable over dropped vectors, answers `503 collection_purging` with `Retry-After`, and a member applying a peer's re-creation of the name takes nothing stamped after the creation, for every database, from a peer that holds the creation, until its own removal is done: a peer that does not hold it yet still serves other origins up to what it advertised, so the holdback reaches every peer the member pulls from as the creation does (`kimmy_sync_entries_skipped_total{reason="purge_pending"}`). A restart part-way through a removal does **not** finish it before the member binds: the start names each collection it owes, and the purger finishes them once the node serves. The purger runs whatever `storage.gc_interval_secs` says. Read `kimmy_task_progress_age_seconds{task="drop_purger"}` for it, and the database file does not shrink either way, since redb reuses freed pages rather than returning them **A database drop adds a first commit** that records the database's tombstone and mints the entry that carries it ([ADR-229](decisions.md)), a short transaction like the burial; the burials follow as above. On a member that learns of the drop by that entry, by a snapshot page or at a start, **a sweep drops every collection of the database created at or before the drop** as a collection's drop at the same stamp drops it ([ADR-236](decisions.md)): a collection whose documents and definitions all predate the drop, which is every ordinary drop, is buried with the same burial and the same purger; one that holds a write stamped after the drop (answered `200` by a member that had not yet received the drop) **keeps it**, re-dated just above the drop, removes what was written at or before it a thousand records per commit, and logs `a drop reached a collection holding writes stamped after it; kept them` with `kept=true` (or `kept=false`, when the walk found nothing left to keep and buried it). 0.49.x buried such a collection with the write and warned `written_after_the_drop`; that warning is gone. |
| Embedding throughput | **One node embeds a given collection** — its rendezvous owner ([ADR-077](decisions.md)), the same assignment as TTL and webhooks. Adding members does not raise the rate at which *one* collection is embedded; it raises how many collections embed at once, because ownership spreads them across members. Size the provider for the busiest collection's arrival rate, and see [Vectors](vectors.md#throughput-and-why-more-nodes-do-not-embed-one-collection-faster). Within one owner, `[vector.batch]` decides how many documents share a provider call |
| Change streams | Each holds the event it sends and reads up to 1,024 entries or 4 MiB of documents ahead, whichever is less, and all of a member that read at the same time about an eighth of the memory that the store leaves (56 MiB with 1 GB). A client that does not read keeps one event, with its document, and what was read ahead for it, and nothing of what is written meanwhile. Streams that catch up at once take turns, as many at one time as there are processors and no more than one for each 4 MiB of that eighth: 200 that resumed over 1,000 documents of 1 MB left a member of 1 GB alive (604 MB). **Clients that ask for `full_document` and do not read need more**: each has its document in memory until it is taken, and up to 336 KiB in the system with 1 GiB of memory (more with more memory, and 4 MiB from about 7 GiB on). 200 of them over documents of 1 MB took such a member to 842 MB ([ADR-323](decisions.md#adr-323--a-reader-of-the-log-that-is-behind-does-not-end-a-member), [ADR-327](decisions.md#adr-327--streams-that-are-behind-take-turns), [ADR-333](decisions.md#adr-333--what-the-system-keeps-for-a-client-that-does-not-read)) |
| `find` result cap | 100 default, 10,000 maximum |
| Resident memory | Roughly **~1.25× `storage.cache_bytes`** (each cached storage page is an `Arc<[u8]>` whose 16-byte header places power-of-two pages into mimalloc's 1.25× size class, so a `storage.cache_bytes` of 256 MiB occupies ~320 MiB resident when full; [unset](#the-two-caches), it is an eighth of the memory and at least 256 MiB), plus up to `vector.index_cache.max_bytes` of HNSW graphs (see below), plus the allocator's retained peak — mimalloc's ([ADR-117](decisions.md)), which under a burst of concurrent writes measured about twice what glibc's malloc retained and four times musl's; [Benchmarks](benchmarks.md#the-allocator-musl-glibc-and-mimalloc) has the figures, **plus up to 256 MiB of the database file held until a checkpoint is durable** (`kimmy_checkpoint_held_bytes`): a few MiB on a disk that keeps up, and the whole of it only on one that does not ([ADR-306](decisions.md)). **`kimmyd` disables mimalloc Transparent Huge Pages (`allow_thp`) by default at startup** ([ADR-288](decisions.md)) to prevent Linux's `khugepaged` from refilling purged allocator holes and inflating idle RSS; operators can opt back in with `MIMALLOC_ALLOW_THP=1`. **`kimmy_process_resident_bytes` is the whole of it**, as the kernel counts it; size a container limit from that gauge, not from the two byte gauges, which each bound one part. It does not come down promptly by itself: redb's cache evicts only for room, graphs go only when the budget needs the room, and the allocator hands freed heap back to the kernel in whole segments about a second after it was freed, on an idle node too — a 0.24.0 member sat at its limit for eleven minutes after the load on it ended, came down to a third, and went back up with nothing running (see below). A restart is the certain reset; `kimmy_process_resident_peak_bytes` says what the last run climbed to. A backup adds no more than a full read does: it walks every page through redb's read cache, so on a store larger than `storage.cache_bytes` it fills the cache to its cap (1.25 times `storage.cache_bytes` resident), which then stays under the allocator — a 531 MB backup on a partly warm cache measured +91 MiB on 0.29.0. The backup image itself is spilled to a file and is not resident ([ADR-170](decisions.md)) |

Oplog entries carry full post-images, so update-heavy workloads on large
documents grow the log quickly: 10 KB documents updated once a second is roughly
860 MB/day. Retention caps that at one window's worth, so provision for the data
plus roughly `oplog_retention_secs` of log.

**A single write behind a bulk load waits for the bulk, by design.** A commit is
appended to the commit log before it releases the single writer, and a bulk insert
is one transaction: a bulk of 100 is one commit and one append carrying all hundred
documents, their index entries and their hundred oplog entries. A single write that
arrives behind it waits for all of that. Nothing is failing when it does;
`kimmy_write_lock_held_seconds{holder="bulk"}` and `kimmy_write_lock_wait_seconds`
say it is this. `storage.durability = coalesced` (the default,
[ADR-291](decisions.md)) lets small writes that wait together go in one commit, so it
helps a member with many concurrent writers, and does not make a bulk load free for
the writes queued behind it. (Before 0.74.0 the bulk's hold also contained the
flush of every page it had changed in the database file. That is a checkpoint's work
now, and is done with the writer free.)

#### How writes wait for checkpoints

<!-- The only place in the docs that says when and how long writes and background work wait for a checkpoint.
     The metric kimmy_commit_log_wait_seconds_total and everything else link here. -->

**What the disk has to keep up with is the checkpoints.** A write waits for one
append of what it wrote. The pages of the database file that it changed are written
later, once for the many commits that changed them. While the disk keeps up nobody
waits for that. **Where the disk is slower than the writers, they wait for it before
they take the writer, and all in the same way** ([ADR-305](decisions.md), points 16
and 17): a client's write, a peer's entries, a purge, a retention pass and an index
build. With the writer, everybody else would wait too. Each wait is a `cause` of
`kimmy_commit_log_wait_seconds_total`:

- `crowded`: once three eighths of the log (96 MiB), or half of what may be held in
  memory for the database file, is in use, each commit is charged the time that the disk takes for the
  pages it changed, and whoever wants the writer next lets that time pass first, **at
  most 5 s**. The writers are then as fast as the disk. If there is no room at all, which
  for the log is from three quarters on because its files are used again only whole, a
  request waits for some for as long as it may wait for the writer,
  `server.request_timeout_secs` (30 s by default), and is then refused with `503
  timeout`, with nothing written. What has no request behind it, such as a purge or a retention pass,
  waits until there is room.
- `barrier`: an index drop, or the index build of a collection of more than 10,000
  documents, is made durable in the database file with everything before it. It has
  the disk take that first, without the writer, for at most 30 s or half of the time
  that its request may wait.
- `no_room`: a write that finds the log full all the same is made durable in the
  database file, and waits with the writer for all that a checkpoint waits for. So does
  every write while `kimmy_storage_blocks_missing` is 1.
- `memory`: a write to the database file finds as much held in memory as may be, and
  waits, with the writer, until the disk has taken some of it.

**What may be held for the database file is an eighth of the memory of the member**, 32 MiB
at least and 256 MiB at most ([ADR-334](decisions.md#adr-334--a-small-member-holds-less-for-its-file-and-very-large-updates-share-the-memory-of-the-bodies)):
64 MiB with 512 MiB, 128 MiB with 1 GiB, 256 MiB from 2 GiB up. The startup log says it: `database file
memory: up to .. bytes are held until the disk has them (of .., .. bytes)`. There is no setting.
Where the disk is slow, the writers of a small member therefore wait sooner than those of a large one.

`crowded` and `barrier` are part of `kimmy_write_lock_wait_seconds`, and of no hold:
where that histogram rises and `kimmy_write_lock_held_seconds` does not, the disk is
what is slow. `no_room` and `memory` are part of the hold. While the
disk has room for the database file they are rare, but not ruled out: transactions that are in the queue for the writer already can change more pages than
there was room for.

So a sustained write load is bounded by what the disk can write of changed pages, and
the log and the memory absorb a burst. Rising `kimmy_commit_log_uncovered_bytes` is
the first sign.

**On a rotational disk that bound is far lower. Use SSD or NVMe for write-heavy
single-document workloads.** The pages of a checkpoint lie all over the database
file, and a disk that seeks can take seconds for one: 6 to 11 s with one store
writing to it, and up to 75 s with three members on it under a bulk load, with up to
202 MiB of one member held for a checkpoint. New writes then wait for the disk (`crowded`, up to 5 s
each), and so do the entries of a peer, so a member can fall further behind. While a checkpoint is written, appends to the
log on the same disk wait for the head as well. Checkpoints send their pages in
small pieces so that an append waits for one of them and not for all. No setting
changes where the storage engine puts its pages. A bulk amortises all of it: it is
one commit however many documents it carries.

**Resident memory and the container limit.** `kimmy_process_resident_bytes`
is the number a cgroup limit is enforced against and the only series that
measures it. Budget at least `~1.25 × storage.cache_bytes` for a full page cache
(each cached page is an `Arc<[u8]>` whose 16-byte header lands power-of-two
pages in mimalloc's 1.25× size class: `256 MiB` of configured cache occupies
~320 MiB resident when full; [The two caches](#the-two-caches) says what the
defaults are), plus `vector.index_cache.max_bytes`, plus 256 MiB
for what is held for the database file while a checkpoint is written, plus
headroom for concurrent requests and allocator retention. To stop Linux's
`khugepaged` from refilling purged allocator holes and inflating idle RSS after
traffic drops, `kimmyd` disables mimalloc Transparent Huge Pages (`allow_thp`)
by default before mimalloc initializes its first OS mappings ([ADR-288](decisions.md));
set `MIMALLOC_ALLOW_THP=1` in the environment to opt back in. Nor does a page
of the allocator belong to the thread that filled it any more, which kept what
the page cache had evicted for as long as that thread was idle
([ADR-334](decisions.md#adr-334--a-small-member-holds-less-for-its-file-and-very-large-updates-share-the-memory-of-the-bodies)). Alert on
`kimmy_process_resident_bytes` at 80% of the limit, and on it climbing while
`kimmy_requests_total` is flat. A member that reaches the limit under a read
burst and stays there after the burst is what 0.24.0 showed on a member with
a 2 GiB limit: 110 MiB to exactly 2048 MiB during a concurrent read-heavy
gate, about 2030 MiB for eleven minutes after every request to it had ended,
down to 680 MiB, back to 2045 MiB with nothing running, and then ended
without a log line ([ADR-147](decisions.md) has the record). What holds the
memory there is not settled, and nothing is tuned for it yet — a knob set
before the cause is known is a knob that is wrong for the next cause. In the
order the source supports: the allocator's per-thread heaps (every find,
aggregation, sync round and retention pass allocates on the thread that runs
it — a runtime worker, or that same thread turned blocking under
`block_in_place` for a walk since [ADR-151](decisions.md) and
[ADR-153](decisions.md) — and mimalloc returns a thread's freed segments on
its own delayed schedule — the figure ADR-117 measured and did not chase);
concurrent
aggregations, each of which may hold what
[its memory limit](#aggregation-memory) allows while
it runs, which explains a climb but not a hold; HNSW graphs above the
estimate their budget is enforced by; and sync rounds allocating while the
node is already at the limit. **The gauge is what tests them.** Watch it on
an idle member after a burst across one `storage.gc_interval_secs`: a fall on
that cadence is heap the retention pass's thread let the allocator return; a
fall on no cadence is the allocator's own purge; no fall at all is memory
something still holds, and `kimmy_process_resident_peak_bytes` beside
`kimmy_vector_index_cache_bytes` says whether the graphs are it. Report the
reading, the interval, and the `previous run` line from the next start.

**Vector collections and the graph budget.** A collection that is searched
keeps its HNSW graph resident, at about `dim × 4 + 5,000` bytes per chunk —
6.5 KB at 384 dimensions, 11 KB at 1,536; the 5,000 is the graph's own
bookkeeping and does not shrink with narrower vectors. **The chunks of every
collection that is searched routinely, times that per-chunk cost, must fit
`vector.index_cache.max_bytes`**, or searches on evicted collections pay a
rebuild: 4 s at 4,000 chunks of 384 dimensions, O(n log n) beyond, during
which that collection's searches wait (other collections' do not). A rebuild
also needs roughly one extra copy of the collection's vectors while it runs,
on top of the graph. With snapshots on — the default for `kimmyd` — an
evicted graph comes back by reloading its file rather than rebuilding, which
is cheaper but still a full read. `kimmy_vector_index_cache_bytes` sitting at
the bound while vector searches are slow is the signature of churn; raise the
bound or drop graphs that are not earning their place.

**A collection pass temporarily grows the file before it shrinks it.** redb is
copy-on-write, so the transaction that removes records allocates new pages
before the old ones are freed. Measured on 2,000 documents of 4 KB, all deleted
and then collected:

| | File size |
|---|---|
| Before collection | 52.7 MB |
| Immediately after | 105.4 MB |
| After writing 2,000 fresh documents | 53.3 MB |

So the space *is* reclaimed and the file *does* shrink — but the peak comes
during collection, not before it. **Keep free space at least equal to the
volume a single pass will collect.** A first pass on a database that has never
been collected is the largest one, which is exactly when headroom is tightest;
a shorter `gc_interval_secs` keeps each pass small.

---

## Verifying a release

Every release attaches a `.sha256` beside each archive, written by the same
build; the container image is pushed by digest and then tagged. Two levels of
checking are available, and the second is the one worth knowing about.

**The checksum** proves that the file you have is the file that was attached
to the release, and no more than that: it sits beside the archive, and whoever
could replace one could replace both.

```bash
V=0.76.0; A=kimmyd-x86_64-unknown-linux-musl.tar.xz
curl -LO "https://github.com/titusai-io/kimmydb/releases/download/v$V/$A"
curl -LO "https://github.com/titusai-io/kimmydb/releases/download/v$V/$A.sha256"
shasum -a 256 -c "$A.sha256"
```

**The provenance attestation** proves who built it and from what
([ADR-108](decisions.md)): a [SLSA](https://slsa.dev) provenance statement,
signed keylessly through Sigstore under the release workflow run's own
identity, recorded by GitHub against the artifact's digest. Verifying it
establishes that the archive or image was built by this repository's release
workflow, at a named commit and tag, on GitHub's runners — not on a
maintainer's machine, not by a fork, and not by anyone holding a copied
signing key, because there is none to copy. `gh` performs the check:

```bash
# A release archive
gh attestation verify kimmyd-x86_64-unknown-linux-musl.tar.xz -R titusai-io/kimmydb

# The container image, by tag or by digest
gh attestation verify oci://ghcr.io/titusai-io/kimmydb:0.76.0 -R titusai-io/kimmydb
```

A successful verification prints the workflow that produced the artifact and
the commit it ran at: expect `.github/workflows/release.yml` and the tag you
asked for. `-R` scopes the check to attestations this repository produced;
without it, a valid attestation from any repository would satisfy the
command, which is not the question being asked.

> **From which release.** GitHub generates attestations for a private
> repository only on an Enterprise Cloud plan. No release made while this
> repository was private carries one, and `gh attestation verify` on such a
> release reports that no attestations were found — an honest answer, not a
> failed check. The image's attestation step is in place and conditional on
> the repository being public; the archives' is switched on in
> `dist-workspace.toml` at the same time. Every release from then on carries
> both.

The Homebrew tap is frozen at the last release that published a formula,
and the CLI it installed is not currently distributed ([ADR-193](decisions.md)).

---

## Upgrades

KimmyDB runs one version in a cluster, except while it is upgraded from 0.75.0 to 0.76.0, one member
after the other. **From 0.64.0 an upgrade keeps the data:** a
release opens the store and the backups of the release before it and upgrades them, one
release at a time ([ADR-286](decisions.md)). The on-disk **storage schema** is checked on
open. 0.75.0 and 0.76.0 write schema **19**, open a store of schema 19, and upgrade a store of
schema **18**, which 0.74.x writes (that upgrades schema 17; 0.69.x to 0.73.x upgrade schema 16; 0.68.x and 0.67.x upgrade schema 15; 0.66.x and 0.65.x upgrade schema 14; 0.64.x upgrades schema 13; 0.63.x opens only 13; 0.62.x only 12;
0.61.x only 11):

| Stored version | Behaviour |
|---|---|
| The previous release's (schema 18, 0.74.x) | **Upgraded at the first start.** `kimmy.format` is raised to this build's schema first, so the previous release refuses the store from then on, and then one transaction brings the store to this build's schema; the start logs `upgrading the store` for each step (`from`, `to` and what it changes) and `upgraded the store` once. A stop before that commit leaves the store's rows as they were, and the next start upgrades it again |
| The one before that (schema 17, 0.69.x to 0.73.x) | **Refused to start**, by name, with nothing written, and **not wiped**: the message says `This one is 0.69.x's (storage schema 17), which 0.74.x upgrades: stop every member, start each on 0.74.x until it logs `upgraded the store` (restore a backup with 0.74.x and start it there), then start every member on this build. Nothing is wiped.` |
| Older than that | **Refused to start**, by name: the message names the build that wrote the store and says `This build upgrades a store or backup that 0.74.x wrote (storage schema 18), and none older: stop every member, wipe this data directory, start on an empty one and reseed.` If the store holds collections under names 0.62 reserves (a name that contains `.__stg.` or `.__rc.`, which 0.61 let a client make), the message also **lists them** (twenty, then how many more) and says what to do: 0.61.0 has no rename, so copy each collection to a new name and drop the original **on 0.61.0, before you wipe**, or the reseed will refuse the name. The list is read from the store without writing to it; a store that cannot be opened read-only (it needs repair) gets the message without the list, and the refusal of an older **backup** cannot list names at all. A store of this schema is never scanned: its stages and recreations hold such names legitimately. Nothing is written to the store |
| Equal | Opens normally |
| Newer | **Refuses to start** |

The check reads `kimmy.format` before the database is opened, and runs again
after the open. `kimmyd restore` applies the same rule to a backup's schema: a
backup of the previous release is restored and upgraded in the restore's own
transaction, so the store it writes is this build's schema, and an older or a newer
backup is refused with nothing written. 0.53.0 has no schema 1 to 5
migration (it was removed with [ADR-251](decisions.md#adr-251--binary-_id-subtypes)),
because a schema-5 store's binary `_id` keys mean something else, and a build
cannot know that a layout it never wrote is safe to guess at.

**Cluster protocol 2.** `Hello` and `Welcome` carry the cluster protocol, and
0.53.0 speaks 2. A member refuses a peer that speaks anything else, or none (0.52
and older), at the handshake: it sends a fault naming both protocols and logs
the refusal naming the peer: its address on the accepting member, its node id
on the dialling one. Every member must run one release.

**Cluster protocol 3.** 0.61.0 speaks 3, and refuses a peer that speaks 2 at the handshake as
protocol 2 did one that spoke none. A stamp now carries an epoch, and the frames that name a
node in a version vector, a window's marks or a snapshot page name an origin (a node and an
epoch) instead, so a member of another protocol could not read them. A version vector
travels as a document keyed by the origin's text, `<node uuid>/<36 hex digits of the epoch>`.
Every member must run one release.

**Cluster protocol 4.** 0.62.0 speaks 4, and refuses a peer that speaks 3 at the handshake as
protocol 3 did one that spoke 2. The `Pushed` reply carries how long a peer will refuse an entry for
its clock, and the handshake carries each member's epoch: a peer that names protocol 4 and no epoch
is refused by name too. Every member must run one release.

**Cluster protocol 5.** 0.63.0 speaks 5, and refuses a peer that speaks 4 at the handshake as
protocol 4 did one that spoke 3. A vector record carries the id of its set, `set`, and the whole stamp of the version of the document it
was made from (`source_hlc`, `source_node`, `source_epoch`) and its `source_lives`, in the rows that travel in entries and in snapshot
pages, and a record without them does not decode; snapshot replies also carry paged register carry, `name_swapped`, and register-divergence exchange fields. Every member must run one release.

**Cluster protocol 6.** 0.64.0 speaks 6, and refuses a peer that speaks 5. The handshake
also names each member's storage schema, and a member refuses a peer that keeps another
schema, by name: `refusing a peer: this member keeps storage schema 14 …`. The schema
guards a release that raises the schema without raising the protocol; between 0.63.x and
0.64.0 the protocol alone tells them apart. Neither guards a copy of a member's store put
back on that member alone and started on 0.64.0 (see [Upgrades](#upgrades)).

**Cluster protocol 7.** 0.65.0 speaks 7, and refuses a peer that speaks 6 (0.64.x) at the handshake as protocol 6 did one that
spoke 5. A stage's row in a snapshot page's register keeps the earliest abandon of the stage from its creator that the member that
sends it met in position, and a row that holds one does not decode on an earlier release. Every member must run one release.

**Cluster protocol 8.** 0.67.0 speaks 8, and refuses a peer that speaks 7 at the handshake. Protocol 8 adds the best-effort `Notify` wake-up hint frame on local commit (`cluster.push_notify_enabled`, `cluster.push_notify_debounce_ms`), waking live peers to pull promptly while keeping periodic pull anti-entropy as the sole correctness mechanism. Every member must run one release.

**Storage schema 15.** 0.65.0 writes schema 15. Its step changes no row: a 0.64.x store holds no stage row
with an abandon, and is upgraded at the first start as 0.64.0 upgraded a 0.63.x store. A stage's row this
build writes can hold an abandon, which 0.64.x would read as part of the stage's name; 0.64.x refuses the
upgraded store, and a backup 0.65.0 took, as a newer build's, and writes nothing to it. The handshake says
`this member keeps storage schema 15 (KimmyDB 0.65.0)` to a peer that keeps 14.

**Storage schema 16.** 0.67.0 writes schema 16. Its step changes no row: existing collections from a 0.66.x
(or 0.65.x) schema-15 store omit `append_only` and default to `append_only: false`, upgraded in place on
first start or restore. Because 0.66.x does not enforce `appendOnly`, 0.66.x refuses an upgraded schema-16
store or backup as a newer build's and writes nothing to it. The handshake says
`this member keeps storage schema 16 (KimmyDB 0.67.0)` to a peer that keeps 15.

**Storage schema 17.** 0.69.0 writes schema 17 ([ADR-290](decisions.md)). Its step rewrites no rows: existing
collections from a 0.68.x (or 0.67.x) schema-16 store omit `summary` and `summary_changed` (defaulting to
unconfigured), upgraded in place on first start or restore. Before committing the upgrade, the step refuses
any pre-existing collection whose name matches `*.__summaries` or `*.__summaries.*` so no user collection is
silently turned read-only, undroppable, and hidden (drop or copy those collections on 0.68.x before
upgrading). Because 0.68.x does not know oplog kind `ConfigureSummaries` (tag 20) or summary shadow
enforcement, 0.68.x refuses an upgraded schema-17 store or backup as a newer build's and writes nothing to it.
The handshake says `this member keeps storage schema 17 (KimmyDB 0.69.0)` to a peer that keeps 16.

**Storage schema 18.** 0.74.0 writes schema 18 ([ADR-305](decisions.md)). Its step changes no row. It is there
because a commit is now in the [commit log](storage.md#the-commit-log) before the database file has it: 0.73.x knows
nothing of `kimmy.wal/`, would open the database file without what only the log has, and so must not open it at all. It
refuses an upgraded store or backup as a newer build's and writes nothing to it. The handshake says
`this member keeps storage schema 18 (KimmyDB 0.74.0)` to a peer that keeps 17.

**Storage schema 19.** 0.75.0 writes schema 19 ([ADR-308](decisions.md)). Its step changes no row. It is there because
0.75.0 does not store the merge state of a document as it was inserted, and 0.74.x would call such a record damaged. It
refuses an upgraded store or backup as a newer build's and writes nothing to it. The handshake says
`this member keeps storage schema 19 (KimmyDB 0.75.0)` to a peer that keeps 18.

**Upgrading from 0.76.0 to 0.77.0: one member after the other; no single-member downgrade.** Storage schema stays 19 and cluster protocol stays 8, so members of 0.76.0 and 0.77.0 replicate during a rolling upgrade. While any member runs 0.76.0, 0.77.0 members keep the versioned-expiry gate shut and write expiries as deletes, as 0.76.0 does. Once every member can read versioned expiries, each member opens the gate and logs `every member can read which version of a document an expiry ended: this one writes it from now on, and no single member can go back to a build before 0.77.0` (while waiting on an older build, it logs `a member runs a build before 0.77.0, ...`; unlike `spent_lives`, gate state for `expired_versions` is observed in the logs, with no separate metric or `/v1/topology` wait list). **No single member goes back to 0.76.0** once the upgrade has begun, not even with an empty store: a 0.76.0 member strips the version from expiries it pulls and propagates bare deletes back to the cluster ([ADR-335](decisions.md#adr-335--an-expiry-ends-only-the-version-it-saw)). Before upgrading, copy each data directory aside; to go back, stop every member, restore those copies on all members, and start 0.76.0 on all of them.

**Upgrading from 0.75.0 to 0.76.0: one member after the other, soon after one another.** A member that is still on 0.75.0 can
fall behind while those on 0.76.0 take more writes than it can apply, above all where the same `_id`s are deleted and inserted
over and over. It then logs `a sync tick took longer than cluster.sync_interval_secs` again and again, and the comparison of the
document counts can log `divergence confirmed; planned a repair from this peer on the next round with it` on any member; the
finding ends by itself once that member has caught up and the repair has read the oplog of the peer again. So upgrade the
members soon after one another, and wait until `/readyz` of the one you upgraded answers without `catching_up` before the next.

**What a rolling upgrade to 0.76.0 shows of documents that are made again.** Members of 0.75.0 and
0.76.0 replicate with each other. Until the last member is upgraded, and whenever one goes back to 0.75.0, the members of 0.76.0
write the merge states as 0.75.0 does
([above](#documents-that-are-made-and-deleted-over-and-over)). Members change over a moment apart, when the last one is upgraded and
when one goes back, and a document that was deleted and made again in that moment can be found different by the comparison of the
document digests, though every member shows the same document. **When a member goes back, up to three such findings on each member are
expected**, where documents are made again at that time; when the last member is upgraded, one is possible, and we measured none. It is a `WARN`,
`a confirmed digest divergence; a document repair is planned. The cut digest of a collection differs from this peer's on two
consecutive comparisons, …`, with the `peer`, the `node` and the `collection`, and `kimmy_sync_digest_divergent_collections` is above 0
for one to seven seconds. The repair follows at once: `a divergence repair ended`, with `kind` `digest` and `outcome` `applied`, and the gauge
is 0 again. `kimmy_sync_digest_repairs_total{outcome="applied"}` rises by as many, and `kimmy_sync_digest_repair_rows_total{result="applied"}` by
the documents, 5 to 120 in our runs. Do not let a member go back and forth more than once in an hour: more than three findings that come back in an
hour stop the repair of the collection ([the cut digest](#the-cut-digest)).
**After all members went back and are upgraded a second time,** a member can start with the answer of the first time, that it drops the lives. It
keeps them again when the first member of 0.75.0 reaches it, and then one such finding for each other member is possible once more.
**It is not harmless** when the repair does not end with `applied`, when `a divergence repair did not clear the finding` or
`a divergence recurs after repair` follows, or when the finding comes back while no member changes its version: then read
[the cut digest](#the-cut-digest). If the finding stays after a member went back, the collection can have more documents than
`cluster.repair_max_documents` lets a repair go through, and the next write of each document settles it.

**Do not run `kimmyd restore --until` of 0.75.0 once a member of 0.76.0 has logged that it drops the spent lives,** on no member and with no
backup, until `storage.tombstone_retention_secs` have passed since the last one that dropped them was stopped or logged that it keeps them too.
The same holds for the store of a node with `cluster.enabled = false` that ran on 0.76.0. Use the `kimmyd` of 0.76.0 for it. The rewind of 0.75.0 does not know the
shorter states: it can take away a document that stood at the target, and then says `1 removed` and ends with exit code 0. The member then differs from the
others, and the repair of the digest does not bring the document back in every case. This is so for each member of 0.75.0 that was in contact
with one that drops them, not only for one that went back. Everything else of 0.75.0 reads the shorter states, also from a backup of 0.76.0.

**Upgrading from 0.74.x to 0.75.0: stop all, start all. No wipe.** The cluster protocol stays 8 and the storage
engine redb 5.0.1. **A store that 0.69.x to 0.73.x wrote (schema 17) is refused**, with nothing written: start every
member on 0.74.x first, until each logs `upgraded the store`, and go on from there.

**Do not upgrade one member after the other.** The handshake names the storage schema, and a member of schema 18 and one
of schema 19 refuse each other's: until the last member is upgraded the two halves do not replicate with each other. Each
goes on taking writes, and they converge once all run 0.75.0.
1. Stop every member, each with a clean stop, and **copy each data directory aside**: the whole of it, `kimmy.wal/` with it.
2. Start every member on 0.75.0. Each logs `upgraded the store` once. **The first start under a new release reads the whole
   oplog once**, which on a slow disk can take minutes with a large one; `/readyz` says `503` meanwhile.
3. What was stored before stays as it is. A document takes less space only if it is inserted under 0.75.0.

**There is no downgrade.** To go back, stop every member, move the whole data directory aside, put back the whole copy of
step 1 and start 0.74.x. What was written after the upgrade is lost.

**Upgrading from 0.73.x to 0.74.0: stop all, start all. No wipe.** The cluster protocol stays 8 and the storage
engine redb 5.0.1. A store that 0.69.x to 0.72.x wrote is upgraded the same way. **One that 0.67.x or 0.68.x wrote
(schema 16) is refused**, with nothing written: start every member on 0.73.x first, until each logs `upgraded the
store`, and go on from there.

**Do not upgrade one member after the other.** The protocol number is the same, but the handshake names the storage
schema too, and a member of schema 17 and one of schema 18 refuse each other's. Until the last member is upgraded the
two halves do not replicate with each other and do not confirm each other's schema changes; each goes on taking writes,
and they converge once all run 0.74.0.
1. **Check the free space on every member's data volume.** 0.74.0 needs 256 MiB for `kimmy.wal/`, and it takes the
   disk space of the database file's whole length: the difference between `du -k --apparent-size kimmy.redb` and
   `du -k kimmy.redb` is what it does not have yet. The next time the file grows it doubles, up to 4 GiB, and grows
   by 4 GiB at a time after that, and takes that space at once too. **Add the room for the copy of step 2**, the whole
   data directory, if it goes on the same volume. Without the 256 MiB the start is refused; without the space for the
   database file it goes on, slower, and warns.
2. Stop every member, each with a clean stop, and **copy each data directory aside**: the whole of it.
3. Start every member on 0.74.0. Each logs `upgrading the store` and `upgraded the store`, and makes its log, which on
   a slow disk takes as long as writing 256 MiB does. **This first start also reads the whole retained oplog once**
   (`verifying` on `/readyz`, see "Start time" under [Capacity](#capacity)): 79 to 175 s for 1.86 million entries,
   1.8 GB, with three members reading at once on one disk that seeks. Later starts skip it once it has finished; a
   start that is stopped before that begins it again.
4. Check `/readyz` on each, and that `/v1/topology` lists every member.

**There is no downgrade.** 0.73.x refuses the store from the moment its upgrade begins. **Rolling back:** stop every
member, **move the whole data directory of 0.74.0 aside first**, put back the whole directory copied in step 2 in its
place, and start every member on 0.73.x. Do not put back single files:
- a `kimmy.wal/` of 0.74.0 that stays is not seen by 0.73.x, and a later start of 0.74.0 is
  [refused](#when-a-start-refuses-the-commit-log) for it;
- **an `hnsw/` of 0.74.0 that stays can be taken for the old store's own**, and vector searches are then wrong without
  an error.

What was written after the upgrade is lost: a member that is still on 0.74.0 and holds it cannot replicate it to
0.73.x. Keep the directories you moved aside until you know that you do not need it.

**From now on, whatever copies, moves or wipes a data directory has to include `kimmy.wal/`** ([Copying, moving or
wiping a data directory](#copying-moving-or-wiping-a-data-directory)). Look for scripts and jobs that name `kimmy.redb`.

**Upgrading from 0.52.x or older to 0.53.0: stop all, wipe, start all, reseed.**
1. Stop every member.
2. Move each data directory aside (it is the rollback) and create an empty one
   with the same owner.
3. Start every member on 0.53.0. A member started on an old directory exits with
   the schema refusal and writes nothing to it; one that meets an older peer
   logs the protocol refusal.
4. Check `/readyz` on each member and that `/v1/topology` lists every member
   live, then reseed from your source of truth.

There is no mixed-version cluster and no member-at-a-time roll across this
release. **Rolling back:** stop every member, then start 0.52.x on the data
directories moved aside at the upgrade, or wipe and reseed; 0.52 refuses a
schema-6 store, and nothing a 0.53 store held crosses back.

**Upgrading from 0.57.x to 0.58.0: stop all, wipe, start all, reseed.** 0.58.0
derives index keys under a different rule ([ADR-259](decisions.md)): a
compound index counts the arrays its paths go through, so a document such as
`{x: [{a: 1}, {a: 2}], c: [1, 2]}` under `{x.a, c}` is no longer keyed. A 0.57.0
store holds entries for documents the new rule files unkeyed, and a later write
to one would leave them behind. **The storage schema is 7, so 0.58.0 refuses a 0.57 store and a 0.57 backup by name, and
writes nothing to them: wipe first.** There is no migration code.
1. Stop every member.
2. Move each data directory aside (it is the rollback) and create an empty one
   with the same owner.
3. Start every member on 0.58.0, check `/readyz` on each and that `/v1/topology`
   lists every member live, then reseed from your source of truth.

A backup 0.57.0 wrote carries the old entries too, and `kimmyd restore` refuses it
by the same rule; reseed instead. **Rolling back:** stop every member, then start 0.57.x on the
data directories moved aside at the upgrade.

**Upgrading from 0.58.x to 0.59.0: stop all, start all. No wipe.** The storage
schema is still 7 and the cluster protocol still 2, so 0.59.0 opens a 0.58.0
store and backup as they are. Run one release: stop every member, then start
them all on 0.59.0. Two settings are new and derived from the memory a member runs
under, `aggregate.memory_limit_bytes` and `aggregate.memory_pool_bytes` (see the
settings table): check the startup line `aggregate memory: pool … per-request
limit …` on each member, and raise them if a pipeline you run holds more.
`server.request_timeout_secs` (30 s by default) now also ends a running query:
raise it if one legitimately takes longer. **Rolling back:** stop every member,
then start 0.58.0 on the same data directories.

**Upgrading from 0.59.x to 0.60.0: stop all, start all. No wipe.** The storage
schema is still 7 and the cluster protocol still 2, so 0.60.0 opens a 0.59.0
store and backup as they are. Run one release: stop every member, then start
them all on 0.60.0; two releases in one cluster would disagree on what the
memory limits refuse and on the result types of the new operators. No setting is
new. `aggregate.memory_limit_bytes` and `aggregate.memory_pool_bytes` now also
bound what a `find`, an `update`, `delete` or `find_and_modify` over an index
range and a filtered vector search hold (the keys of the range, the documents a
write matches, the ids a filter admits), so a request that answered over a very
large range can be `413` or `503`: check the startup line `aggregate memory: pool
… per-request limit …` on each member, and raise them if a request you run holds
more. An aggregation over a collection above the per-request limit is answered
now when its first stage is a `$count`, `$group`, `$bucket`, `$sortByCount`,
`$sample`, a `$sort` with a `$limit`, or a stage that streams. **Rolling back:**
stop every member, then start 0.59.0 on the same data directories.

**Upgrading from 0.60.x to 0.61.0: stop all, wipe, start all, reseed.** 0.61.0 keys every
stamp, oplog row, version vector and resume token by an origin, a node and an epoch
([ADR-273](decisions.md#adr-273--an-origin-is-a-node-and-an-epoch-and-a-stamp-carries-both)),
and a stamp is 44 bytes where it was 26. **The storage schema is 11 and the cluster protocol is
3, so 0.61.0 refuses a 0.60 store and a 0.60 backup by name, and writes nothing to them: wipe
first.** There is no migration code, and (ADR-127) no mixed-version cluster: stop every member
before starting any on 0.61.0.
1. Stop every member.
2. Move each data directory aside (it is the rollback) and create an empty one
   with the same owner.
3. Start every member on 0.61.0, check `/readyz` on each and that `/v1/topology`
   lists every member live, then reseed from your source of truth.

The stamps and the resume tokens that clients hold change with it: a stamp (`if_stamp`, an
`etag`) is 60 characters and a resume token on a three-member cluster 284, and a value from
0.60 is refused as malformed, naming what was sent. A client that keeps a stamp or a token
across the upgrade must discard it. **Rolling back:** stop every member, then start 0.60.x on
the data directories moved aside at the upgrade.

**Upgrading from 0.64.x to 0.65.0: stop all, start all. No wipe.** The steps are those
of 0.63.x to 0.64.0 below, with 0.64.x in place of 0.63.x and storage schema 15 in place
of 14: 0.65.0 upgrades a 0.64.x store at its first start and a 0.64.x backup in the
restore, 0.64.x refuses the upgraded store and a backup 0.65.0 took, and rolling back puts
every member back on 0.64.x together. A member still on 0.63.x is started on 0.64.x first,
until it logs `upgraded the store`, and then on 0.65.0.

**Upgrading from 0.64.0 to 0.64.1: stop all, start all. No wipe.** The storage schema
stays 14 and the cluster protocol stays 6, so 0.64.1 opens a 0.64.0 store and backup as they
are. A cluster still runs one release (ADR-127): stop every member before starting any on 0.64.1.
Rolling back to 0.64.0 is the same: stop every member and start them all on 0.64.0.
1. Stop every member.
2. Start every member on 0.64.1, check `/readyz` on each and that `/v1/topology`
   lists every member live.

**Upgrading from 0.63.x to 0.64.0: stop all, start all. No wipe.** 0.64.0 opens a
0.63.x store and upgrades it to storage schema 14 at its first start, and restores a
0.63.x backup the same way. There is no mixed-version cluster: stop every member
before starting any on 0.64.0.
1. Take a backup of each member while it runs (`GET /v1/admin/backup`), as a second
   way back.
2. Stop every member.
3. Copy each data directory aside, the whole directory, `kimmy.redb` with
   `kimmy.format`, while the member is stopped: it is the rollback. Copy it; never
   move it or hard-link it, since the upgrade rewrites the store in place and a link
   shares the rewritten file.
4. Start every member on 0.64.0. Each logs `upgrading the store` and then `upgraded
   the store` with `from=13` and `to=14` once. Check `/readyz` on each and that
   `/v1/topology` lists every member live.

**The first start takes longer than a usual one.** The upgrade itself is one write
transaction, and `/readyz` reports it as the phase `upgrading`. A step that rewrites rows
first checks the volume has room for a second copy of the store, and refuses to begin,
changing nothing, if it has not (0.64.0's step rewrites none). After the upgrade the
first start of a new build re-derives what a store keeps beside its rows, the live counts
and digests (`counting`) and the checks over the oplog (`verifying`), over the whole
store: longer the larger it is. A stop at any moment is safe: the next start on 0.64.0
finishes the upgrade, and 0.63.x refuses the store from the moment the upgrade begins.
Give the first start the time it needs: a supervisor or orchestrator that restarts a member
whose open is slow (a liveness probe on `/readyz`, a start timeout) begins the upgrade again
each time and never lets a long one finish. `/healthz` answers while the store opens.

**There is no downgrade.** 0.63.x refuses a store 0.64.0 has opened, as a store a newer
build wrote (`storage schema 14`), and writes nothing to it; it refuses a backup 0.64.0
took the same way. A backup restores on the release that took it and on the next one, and
on no other.

**Rolling back puts back every member together, on 0.63.x, and loses every write made
after the upgrade:** stop every member, put back the data directories copied aside at
step 3 in place of each one, and start every member on the 0.63.x release they ran. What was written on 0.64.0
is in none of them, and no member brings it back. A 0.63.x backup restored on 0.63.x is
the other way back.

**Never put a set-aside copy back on one member alone, under any build.** Started on
0.64.0, the copy is upgraded again and rejoins under the epoch it kept: the writes that
member made after the copy are lost to the other members, while what it tells them it
holds says they are not. Started on 0.63.x, it is refused by the members on 0.64.0. To
redo one member, wipe its data directory and let it rejoin, or restore a backup with
`kimmyd restore`, which gives the member a new epoch.

**A stream client or webhook receiver can be ahead of a rolled-back cluster.** It was sent
writes made on 0.64.0 that the cluster no longer holds, and nothing retracts them: re-read
what it keeps from the cluster after a rollback.

A resume token issued after the upgrade names entries no member holds, so it cannot resume
where it stood: expect it to be refused (`410 resume_token_expired`) or to wait (`503
resume_not_yet`). Open a new stream from a fresh read instead. A webhook receiver that
keeps its own place (`receiverToken`) holds such a token too; one that keeps no place goes
back with the store to where its webhook stood at the upgrade, keeps what it was sent on
0.64.0, and is then sent every new write.

**A vector set a 0.63.x member lost before the upgrade stays lost.** Under `field`, 0.63.x
could leave a lagging member without a document's vectors (a delete, a re-insert of the
same `_id`, and another member making the new vectors first). 0.64.0 holds such a set aside
instead ([ADR-287](decisions.md)), but the upgrade does not judge again what 0.63.x refused:
the side starts empty. Put that document's vectors again through the client route to heal
it across the cluster, as on 0.63.x.

0.64.0 is built on redb 5.0, as 0.63.x is: a release that moves to another redb minor says
so here, and how its store crosses it.

**Upgrading from 0.63.0 or 0.63.1 to 0.63.2: stop all, start all. No wipe.** The storage schema
stays 13 and the cluster protocol stays 5, so 0.63.2 opens a 0.63.0 or 0.63.1 store and backup as they
are. A cluster still runs one release (ADR-127): stop every member before starting any on 0.63.2.
Rolling back to 0.63.1 or 0.63.0 is the same: stop every member and start them all on that release.
1. Stop every member.
2. Start every member on 0.63.2, check `/readyz` on each and that `/v1/topology`
   lists every member live.

**Upgrading from 0.63.0 to 0.63.1: stop all, start all. No wipe.** The storage schema stays 13
and the cluster protocol stays 5, so 0.63.1 opens a 0.63.0 store and a 0.63.0 backup as they are.
A cluster still runs one release (ADR-127): stop every member before starting any on 0.63.1.
Rolling back to 0.63.0 is the same: stop every member and start them all on 0.63.0.
1. Stop every member.
2. Start every member on 0.63.1, check `/readyz` on each and that `/v1/topology`
   lists every member live.

**Upgrading from 0.62.x to 0.63.0: stop all, wipe, start all, reseed.** **The storage schema is 13,
the cluster protocol is 5, and the storage engine is redb 5.0.1 (upgraded from redb 4.6.0, a storage
engine boundary under ADR-190), so 0.63.0 refuses a 0.62 store and a 0.62 backup by name, and writes
nothing to them: wipe first.** There is no migration code, and (ADR-127) no mixed-version cluster:
stop every member before starting any on 0.63.0. A vector record carries the id of its set, so the
vectors of 0.62 are not read. There is no in-place rollback once wiped and started on 0.63.0:
rolling back requires stopping every member and restoring the pre-wipe 0.62.x data directories moved
aside at the upgrade (or restoring a 0.62.x backup on 0.62.x).
1. Stop every member.
2. Move each data directory aside (it is the rollback) and create an empty one
   with the same owner.
3. Start every member on 0.63.0, check `/readyz` on each and that `/v1/topology`
   lists every member live, then reseed from your source of truth.

**Upgrading from 0.61.x to 0.62.0: stop all, wipe, start all, reseed.** **The storage schema is 12
and the cluster protocol is 4, so 0.62.0 refuses a 0.61 store and a 0.61 backup by name, and writes
nothing to them: wipe first.** There is no migration code, and (ADR-127) no mixed-version cluster:
stop every member before starting any on 0.62.0. Before the wipe, rename on 0.61.0 any collection
whose name contains `.__stg.` or `.__rc.`, or ends with `.__vectors` (copy it to a new name and drop
the original): 0.62.0 refuses a creation under such a name, so a reseed of one fails.
1. Stop every member.
2. Move each data directory aside (it is the rollback) and create an empty one
   with the same owner.
3. Start every member on 0.62.0, check `/readyz` on each and that `/v1/topology`
   lists every member live, then reseed from your source of truth.
4. Register every webhook subscription again, with `"receiverToken": true` to be sent documents.

A resume token is longer (version 5), and one from 0.61 is refused as malformed: a client that
keeps a token across the upgrade must discard it. **Rolling back:** stop every member, then start
0.61.x on the data directories moved aside at the upgrade.

**Each start keeps the member's epoch; a restore and a rewind do not.** A plain restart finds
the epoch the store holds and keeps it, so a resume token the member issued still resumes
exactly. A backup writes the epoch row with the rest of the store's metadata, `kimmyd restore`
skips it, and a rewind clears it; the next open of that store mints a new one. **A volume or
disk-snapshot rollback, or a copied data directory, keeps the epoch**, because the store it
brings back holds the row: the member goes on writing under the origin it lost writes in, and
only the replay of its own origin protects it (see
[A member that is catching up](#a-member-that-is-catching-up)). Restore with `kimmyd restore`.
**Since 0.62.0 the epoch travels in the cluster handshake**, and a host on an older epoch of its node
than a peer has seen is told and halts ([Two hosts of one node, and the host that halts](#two-hosts-of-one-node-and-the-host-that-halts)).
**A resume token issued before the rewind or the
restore may then redeliver events** once the member is reopened: the member is no longer the
one that issued it, so the token resumes at-least-once, as on any other member, and a stream
may deliver again what it had already delivered. See [Change streams](change-streams.md).

### Rolling back, and `kimmy.format`

**A build that refuses a store writes nothing to it** (it does record the failed start in `kimmy.last-exit`, beside the store, and touches nothing else)
([ADR-190](decisions.md)). Before it opens `kimmy.redb` for writing, it reads
redb's file header and `kimmy.format`, a small sidecar file beside the database.
It refuses to start, with the path and what was different, when the storage
schema, the redb major.minor or redb's file format is not the one the build
writes. **The redb major.minor is refused in either direction**: a redb minor
is a format event, so a build opens only a store written under the minor it was
built on. 0.54.0 moved from redb 4.3 to 4.4, so it refuses a store 0.53.0 wrote
(`stop every member, wipe this data directory, start on an empty one and
reseed`), as 0.53.0 refuses one 0.54.0 wrote. The database and its sidecar are
left byte for byte as they were, and nothing re-stamps an older record as the
build's. A redb *patch* alone is not a boundary. A store of a schema older than the
previous release's is refused the same way, and one of the previous release's is
upgraded ([Upgrades](#upgrades)): from the moment its upgrade begins, the release
that wrote it refuses it, so the way back is the data directory copied aside before
the upgrade.

**A store is locked while a node has it open**, and a second start on the same
data directory is refused as in use with nothing written, before the start
reads anything it might act on.

**`kimmy.format` and `kimmy.wal/` travel with the store.** Copy them with `kimmy.redb` whenever
you move or copy a data directory ([Copying, moving or wiping a data
directory](#copying-moving-or-wiping-a-data-directory)).
- **A copy that leaves it behind, taken from a store that was not shut down
  cleanly, is opened by whatever build you start on it.** Without the sidecar,
  and with redb unable to read a dirty file without repairing it, the build
  can't tell whether a newer build wrote it. So it repairs the store. To avoid
  this, start the build that wrote the store, or restore the backup taken before
  the upgrade. If the store records that another redb minor wrote it, older or newer, the start stops
  right after the repair. Nothing is written but redb's own repair and close,
  and the record stays in place, so every later start refuses the store before
  opening it.
- A clean store copied without its sidecar is still checked: the build reads
  the schema and redb version from the database without writing. A store that
  records a schema and no redb version is refused as damaged: this build records
  the redb version in the first commit of a store, ahead of the schema, and in the
  data commit of a restore, so no stop of a first start or a restore leaves one.
- **An unreadable `kimmy.format` refuses the start.** Restore the file from the
  source directory or from the backup. Don't delete it: it records which builds
  may open the store, and without it the check falls back to the weaker
  no-sidecar rules above.

**A logical backup is the way out of a redb refusal.** A backup (`GET
/v1/admin/backup`) holds documents and definitions, not redb's pages, and a
restore (`kimmyd restore`) builds a new file with the restoring build's own
redb. A backup of a newer storage schema, or of one older than the previous
release's, is refused before the restore creates any file; one of the previous
release's is upgraded as it is restored. A restore writes a fresh `kimmy.format`
for the build that ran it.

The start after a refusal still reports the run before it. See
[What a shutdown logs](#what-a-shutdown-logs-and-what-a-start-says-about-the-last-one).

### What corruption a start detects

Know what the engine does and does not find before relying on it:

- **A torn write** after a crash or power loss is repaired at the next open:
  the database file from the commit slot that survived, and what came after that
  from the commit log.
- **A commit log that is damaged, incomplete or another store's** refuses the
  start, whenever the store needs it ([When a start refuses the commit
  log](#when-a-start-refuses-the-commit-log)).
- **Damage to the newest commit in the log** is **not told from a crash**. The log
  says of every commit but the last one that it was on the disk, so if the bytes
  of the very last one do not check out, a start takes it for one that the crash
  interrupted, leaves it out, and logs `the commit log ends after commit … in a
  frame that is not whole` at `WARN`. If the disk is at fault, an acknowledged
  write is gone. On a cluster its peers have it, unless it was made in the last
  moment before the stop.
- **A header, commit slot or root that cannot be right** refuses the start (see
  [A damaged store](#a-damaged-store)).
- **A record that no longer decodes** fails the read that reaches it with a
  storage error (`StorageError::Corrupt`) and does not stop the node. What stops
  the node is an I/O error from the storage backend, which is a different thing
  ([ADR-188](decisions.md)).
- **A flipped bit in a page that still decodes** is **not detected by a
  serving node** on a store that was closed cleanly: redb's page checksums are
  verified only in its repair after an unclean shutdown, in the rebuild of its
  allocator when no saved state exists, and in its own integrity check, which
  a serving node cannot run. An ordinary read verifies nothing, and the
  damaged page is served as data. **`kimmyd check-store` finds it**, on the
  stopped member ([Checking a store](#checking-a-store)).
- **A file changed on purpose** is **not detected**. The checksums are not
  cryptographic, and nothing holds a key.

The last is for the filesystem and the backups to answer, and so is bit rot
between checks: use a filesystem that checksums data, take backups and restore
one now and then, and on a cluster remember that a peer holds the same
documents. The reasoning is in
[Storage: what the storage detects](storage.md#what-the-storage-detects).

### Checking a store

`kimmyd check-store` verifies a **stopped** member's store against redb's page
checksums: every page reachable from the commit slot, and the allocator state
against the tree ([ADR-204](decisions.md)). It writes nothing, to the store or
beside it. Run it with the same configuration, or the same `--data-dir` or
`KIMMY_DATA_DIR`, as the node; none of the serving settings (a root password, a
JWT secret) is needed.

```bash
# Stop the node first: the check refuses a store a node holds.
kimmyd --config /etc/kimmydb/kimmy.toml check-store
```

It prints one JSON line on stdout, and its log on stderr:

```json
{"verdict":"clean","detail":"every page verified","unclean_close":false,"rolled_back":false,"log_only_commits":null,"elapsed_ms":1096,"bytes_read":285540681}
```

**`log_only_commits`** is how many commits only the commit log holds, which the
next start will apply. They are counted and not applied: the check changes neither
the database file nor the log. `0` means that the log was read and has nothing
that the database file has not. `null` means that the store needs no log, because
it was closed cleanly or is from before 0.74.0, or that the log could not be used,
which `detail` then says with the words a start would refuse the store with.

| Exit | `verdict` | What to do |
|---|---|---|
| 0 | `clean` | Nothing. |
| 0 | `clean_after_repair` | Nothing. The store was not closed cleanly (`unclean_close`), and the node's next start repairs it the same way, keeping every commit of the database file, and applies the `log_only_commits`. **Where `detail` says that the log ends in a frame that is not whole**, the start leaves the newest commit out: the one the stop interrupted, which nobody was told had succeeded, or damage to the newest one. |
| 0 | `rolled_back_after_unclean_stop` | The store was not closed cleanly, and the latest commit of the database file failed verification (`rolled_back`): the torn write a kill or a power loss leaves, which the next start rolls back the same way. Where `log_only_commits` is a number, what was rolled back is a checkpoint whose commits the log still has, and nothing is lost, unless `detail` says that the log ends in a frame that is not whole, as above. The check cannot tell a torn write from damage confined to that one commit. |
| 65 | `damaged` | Restore or re-seed it: see [A damaged store](#a-damaged-store). `detail` says what redb found, or which read reached past the end of a file cut short, or, after `the database file verified`, what is wrong with the commit log: see [When a start refuses the commit log](#when-a-start-refuses-the-commit-log). |
| 1 | `not_checked` | No verdict on the store. `detail` says why: the database file verified and its commit log is missing, incomplete or not its own, which a copy that left it behind looks like; a node holds it; there is no store, or an empty file; a newer build wrote it; its `kimmy.format` is unreadable; it changed while it was checked; it is in an older redb file format that a start would upgrade; a read of the file failed (or the file shrank under the check); or the check was stopped. |

**What a repair means depends on how the previous run ended**, which the check
reads from `kimmy.last-exit`, under the store's lock and without moving it.
After a clean shutdown the store needs no repair at all, so one at the check's
open is damage (65). After anything else, a start that failed and a missing
marker included, a rollback is the expected torn write (0).

**Things to know:**
- **The check takes the store's lock**, so a node started during it is refused
  (`is open in another process`) and leaves its exit marker as it was. The
  lock needs the file writable by the user running the check, though nothing
  is written; a read-only copy cannot be checked, so copy it somewhere
  writable first.
- **`SIGTERM` or `SIGINT` ends it** at its next read, exit 1, nothing written.
  So does `kill -9`.
- **It holds up to 64 MiB of redb's own writes in memory** (header pages, and
  the repair of a store that was not closed cleanly), plus a page cache sized
  to the store, up to 1 GiB.
- **To check a copy, copy `kimmy.wal/` with it.** A copy of a store that was
  closed cleanly needs no log.
- **It does not read `hnsw/`.** The vector indexes' snapshots carry no
  checksum; if you suspect them, delete them
  and they are rebuilt.
- **It finds damage only in what redb checksums.** A file changed on purpose,
  with its checksums recomputed, passes.

**Cost.** A full read of the store, once if it fits the 1 GiB cache. Measured
with a release build on a local SSD (a laptop's internal NVMe drive), on a
272 MiB store closed cleanly: 285,540,681 bytes read, the file once, in 1.0 to
1.5 s with the file out of the operating system's page cache and 0.1 to 0.15 s
with it in, at a peak of 381 MiB resident (the cache). A store killed
mid-write, in a 272 MiB file, was read about once over the file's length, and
checked in 0.55 s cold, its repair included; a killed store's file can be twice
the size of a cleanly closed one holding the same data, since the space a
close gives back is still allocated.
A store larger than the cache is read about twice, since the allocator check
re-reads every page the verification read, and one that was not closed cleanly
up to four times. The reads follow the tree rather than the file's order, so a
spinning disk is far slower than these numbers: time one check there before
scheduling them.

Run it when a member is stopped anyway (an upgrade, a host's maintenance), on
a member you suspect after an unexpected storage error or a disk's warning, and
on a copy of a backup's source before relying on it.

### A damaged store

A start refuses a store whose redb header or primary commit slot is damaged,
within a second, with the path and `redb refused it as damaged` followed by
redb's reason. Nothing in the store is written, and `kimmy.format` is left as
it was. Before the redb 4.3 bump, such a store made the start run at full CPU
and grow its memory until it was killed, or abort on Linux, instead of
refusing.

`kimmyd check-store` says the same of a store whose pages fail their
checksums, which a start does not look at ([Checking a store](#checking-a-store)),
with exit 65.

A damaged store is not repaired in place. Either:
- **restore it from a backup** with `kimmyd restore` (see
  [Backup and restore](#backup-and-restore)), or
- **on a cluster member, wipe the data directory** and let the member catch up
  from its peers: it starts marked as catching up and refuses requests until it
  holds what they hold ([A member that is catching up](#a-member-that-is-catching-up)).
  `kimmyd restore` is only for a backup.

Keep a copy of the damaged file if you want to know what happened to it. A
store whose other commit slot alone is damaged opens normally, because redb
reads only the primary slot of a store that was shut down cleanly.

### When a start refuses the commit log

A store that was not closed cleanly needs its commit log, `kimmy.wal/`: writes
that were acknowledged may be in the log and nowhere else on this node. So a start
that cannot use the log, or finds that it is not all there, exits with status 1,
logs why, and **changes nothing**: neither the database file nor the log. The same
start fails the same way until something is done. **There is no option to start
anyway**, because that would throw acknowledged writes away without saying which
([ADR-305](decisions.md)).

What to do, in this order:

1. **Put the log back**, if it is somewhere: a copy or a move that left
   `kimmy.wal/` behind, or a directory that was restored in part. It has to be the
   log that was beside this very database file when the node stopped. Then nothing
   is lost.
2. **A member of a cluster: wipe it and let it join again.** Move the whole data
   directory aside, start the member on an empty one, and it takes the data from
   its peers ([A member that is catching up](#a-member-that-is-catching-up)). What
   this member had acknowledged and no peer had pulled yet is in the directory you
   moved aside and nowhere else; with every member up that is the last seconds
   before the stop.
3. **A single node: restore a backup** into an empty directory with `kimmyd
   restore` ([Restoring](#restoring)). What was written after the backup is lost.

**Two refusals are the other way round:** the database file needs no log, and the one beside it is not its
own, mostly because somebody put an older copy of the database file back. Then it is the log that has to be moved
aside: see the rows that say `is not the one that this database file was used with` and `holds commits that
the database file does not have`.

**Move things aside, never delete them**, and keep the old directory until you know that you do
not need it: its log can be the only copy of acknowledged writes.

| The start says | What happened | What to do |
|---|---|---|
| `the store was not closed cleanly and its commit log is missing` | `kimmy.wal/` is not there, or is empty: the database file was copied or moved without it, or somebody deleted it | 1, or else 2 or 3 |
| `the commit log … was written by another run of this store than the one the database file is from` | The database file and the log were copied at different times, or one of them was put back from an older copy | 1: put back the pair that belongs together; or else 2 or 3 |
| `the commit log … belongs to another store` | The log of another node, or of the store that was here before a restore | 1, or else 2 or 3 |
| `the commit log's file … is missing` | One of the four files `000.wal` to `003.wal` is gone, usually from a partial copy | 1, or else 2 or 3 |
| `… its file … is N bytes long and was made M bytes long` | The file was cut short, by a copy that did not finish or by a damaged filesystem | 1, or else 2 or 3 |
| `… the first block of its file … cannot be read` | Damage to the file | Check the disk; then 2 or 3 |
| `the commit log's file … is from another point in time than the files beside it` | One file was put back from another copy, or the disk lost a write it had confirmed | 1: all four files of one copy; or else 2 or 3, on another disk if nobody copied anything |
| `the commit log is damaged: commit N cannot be read` | A commit in the middle of the log does not check out, and later ones say that it was on the disk | Check the disk; then 2 or 3 |
| `the database file says that it needs no commit log, and the one beside it, …, holds commits that the database file does not have, from commit N on` | The database file is an older copy that was put back beside a newer log; or it never had a log, because the data directory was wiped without its `kimmy.wal/` or the file is from before 0.74.0. Or, if nobody did any of that, the database file has lost its last commits | If a copy was put back or the directory was wiped on purpose, move the `kimmy.wal/` it names aside, and start again. **Do not delete it**: it can be the only place of writes that were acknowledged since the copy was made. The older copy needs its own `kimmy.format` beside it. **An `hnsw/` left from the store of that log has to be moved with it, or vector searches can be wrong.** If no copy was put back, 2 or 3 |
| `the commit log beside the database file, …, is not the one that this database file was used with` | The log is of another store, or of another copy of this one. `META` in the database file keeps which run of which store it was last used with, so this is seen whatever the numbers of the commits are | Move the `kimmy.wal/` it names aside, and start again. **Do not delete it**: it can be the only place of writes that were acknowledged there, and belongs beside the database file that it was written with. **An `hnsw/` left from the store of that log has to be moved with it, or vector searches can be wrong** |
| `commit N was on the disk and is neither in the commit log nor in the database file` | The database file has lost its last commits or is an older copy, or the log is damaged | 1, or else 2 or 3 |
| `the commit log holds commit N with other rows than it says`, or `the store's record … is not one this build writes` | The bytes are whole and wrong, which no crash leaves | 2 or 3, and report it |
| `the commit log's file … is in format N, which this build does not read`, or `… uses a feature this build does not know` | A newer build wrote it | Start that build |
| `there is no room for the commit log: it needs 256 MiB in the data directory, and N MiB are free` | The first start on this data directory found too little free space. Nothing of the log was left behind and no data was changed. Without `and N MiB are free`, a quota or somebody else took the space meanwhile | Free the space and start again. If `kimmyd restore` says it, restore again instead ([Restoring](#restoring)) |
| `there is no room to apply the commit log of …` | The disk filled, and the commits that are only in the log do not fit into the database file. **Nothing is lost** | Free about as much space as the message says, on the same volume, and start again. Do not wipe |
| `the commit log's file …: … failed: …` | The operating system answered with an error: a permission, or a disk that cannot read a block | Read the error. For a permission, set the owner of the whole directory; for `Input/output error`, check the disk, then 2 or 3 |

[`kimmyd check-store`](#checking-a-store) on the stopped member says the same
without starting it, and whether the database file itself is whole.

## What a release contains

A tag `vX.Y.Z` produces, on the GitHub Release page, for each of the two
targets (`aarch64-unknown-linux-musl`, `x86_64-unknown-linux-musl`):

| File | |
|---|---|
| `kimmyd-<target>.tar.xz` | The server, with a `.sha256` beside it and listed in `sha256.sum` |
| `kimmyd-<target>.cdx.json` | The CycloneDX software bill of materials for that binary — every crate compiled into it, with versions, licences and package hashes — with its own `.sha256` |

Plus `source.tar.gz` and the multi-arch image at
`ghcr.io/titusai-io/kimmydb` built from the same tag.

`aarch64-apple-darwin` is **paused, not retired** ([ADR-156](decisions.md)):
a release builds only what the container image needs, so it carries no macOS
archive and no macOS bill of materials. Everything above is
unchanged, because the image is built from the Linux archives and they are
what a release is now for. Restoring the macOS target is an edit to
`dist-workspace.toml` and `dist generate`; the ADR says exactly which lines.

The `kimmy` CLI's archives, its bills of materials and its Homebrew formula are
no longer part of a release at all: the CLI moved to its own repository with
the client libraries, and is not currently distributed
([ADR-193](decisions.md)).

Before an upgrade, the two checks worth the thirty seconds:

```bash
sha256sum -c kimmyd-x86_64-unknown-linux-musl.tar.xz.sha256
grype sbom:kimmyd-x86_64-unknown-linux-musl.cdx.json    # or osv-scanner --sbom …
```

The bill is generated from `Cargo.lock` at the release commit, inside the
release workflow, by `scripts/sbom.sh`; it describes the build, not the running
node. How to read and consume it, and what it does not prove, is in
[Security › Software bill of materials](security.md#software-bill-of-materials).

---

## Troubleshooting

| Symptom | Cause |
|---|---|
| `no root password configured` | Set `KIMMY_ROOT_PASSWORD` or pass `--insecure-no-auth` on loopback |
| `insecure_no_auth is set but the server binds to 0.0.0.0` | Bind to `127.0.0.1` or configure auth |
| `on-disk format version N is not supported` | Data directory written by a **newer** build, or by an older one: 0.58.0 refuses a store older than schema 7 by name ([Upgrades](#upgrades)) |
| 401 on a token that worked a moment ago | Token expired (1 h default), or the node has a different `jwt_secret` |
| 403 where you expected 404 | Deliberate — authorization does not reveal existence |
| `410 resume_token_expired` | Resume point passed out of the retained oplog; resubscribe |
| Second `Engine::open` fails | redb allows one handle per file; share an `Arc<Engine>` |
| Queries slow on a large collection | Check `find` with `"explain": true`; if `strategy` is `collectionScan`, add an index |
| `the store was not closed cleanly and its commit log is missing`, or any other refusal that names the commit log | The database file and `kimmy.wal/` do not belong together, or the log is damaged or not all there: [When a start refuses the commit log](#when-a-start-refuses-the-commit-log) |
| `kimmy.wal already exists` from `kimmyd restore` | The log of a store that was here is still in the data directory ([Restoring](#restoring)) |
| `the previous start failed before it served` | A start failed before it could serve, with its error as `cause`: a store it refused, a port already bound, a duty that could not start. A second line, `and the run before it …` or `and before that …`, says what that failed start inherited ([ADR-147](decisions.md)) |
| `previous run did not shut down cleanly` | The process before this one was ended without getting to log its exit — killed, or its container lost. Look at the runtime and kernel log around `last_database_write_secs_ago` before this start, and at `kimmy_process_resident_peak_bytes` ([Logs](#what-a-shutdown-logs-and-what-a-start-says-about-the-last-one)) |

---

## Next

- [Security](security.md) — the deployment checklist
- [HTTP API](http-api.md) — endpoint reference
- [Roadmap](roadmap.md) — what closes these gaps
