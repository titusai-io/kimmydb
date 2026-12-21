# LLM-Maintained Summary Shadows

KimmyDB can keep a continuously updated, queryable, and vector-searchable compacted summary of any collection inside a companion shadow collection named `{coll}.__summaries` ([ADR-290](decisions.md#adr-290--llm-maintained-summary-shadows-coll__summaries-with-coverage-verified-hybrid-compaction-and-majority-visibility-spend-guard)).

Summarization runs asynchronously behind the oplog on the owning cluster member. **Source writes never wait on an LLM and never fail during a provider outage.**

---

## How it works

Enabling summaries on `{coll}` via `POST /v1/db/{db}/coll/{coll}/summary` stores the `SummaryConfig` on the collection metadata and atomically creates an ordinary replicated shadow collection `{coll}.__summaries` (`mergePolicy: "document"`, `appendOnly: false`, read-only to clients).

- **Whole-collection mode (`group_by` omitted):** Every live document in `{coll}` compacts into a single summary document with `_id: "__all"` and `groupKey: null`.
- **Grouped mode (`group_by: "<dot.path>"`):** Each distinct value at `group_by` that converts to a valid KimmyDB document id (`String` up to 4 KiB, `Int32`/`Int64`, `ObjectId`, `Binary`/UUID, finite `Decimal128`) becomes the `_id` of its summary document, with `groupKey` holding the original BSON value. Source documents whose `group_by` field is absent, `null`, or not a valid document id are skipped and counted in `kimmy_summary_skipped_ungrouped_total`.
- **Deterministic ordering:** Within each group, source documents are ordered by optional `order_by` (canonical BSON order with write-stamp tie-breaking), or by write-stamp `(hlc, node, epoch, _id)` order when `order_by` is omitted. Every member constructs the exact same prompt sequence regardless of replication arrival order.

### Summary document shape

Each document in `{coll}.__summaries` has this shape:

```json
{
  "_id": "conv-123",
  "groupKey": "conv-123",
  "status": "current",
  "summary": "Alice asked about migrating to MCP and confirmed a Friday rollout.",
  "coverage": {
    "sourceCount": 14,
    "sourceDigest": "0123456789abcdef0123456789abcdef",
    "versionVector": {
      "550e8400-e29b-41d4-a716-446655440000@0000000000000001": "1734755400000:0"
    },
    "maxHlc": "1734755400000:0"
  },
  "configFingerprint": "a1b2c3d4e5f60708",
  "incrementalCount": 3,
  "compactionMode": "incremental",
  "updatedAt": { "$date": "2026-12-21T04:30:00Z" },
  "lastError": null
}
```

- `summary` is a string when `output_schema` is omitted, a validated BSON document when `output_schema` is set, or `null` only when initial compaction failed permanently before any summary existed.
- `status` is `"current"`, `"stale"`, or `"error"`:
  - `"current"` — matches the live source group and active `configFingerprint`.
  - `"stale"` — written once on transition when a previously `"current"` summary hits 3 consecutive retryable failures (`STALE_AFTER_RETRYABLE_FAILURES = 3`), preserving the prior `summary` and `coverage` alongside `lastError`. Subsequent retries do not rewrite the document.
  - `"error"` — permanent failure (4xx provider error, missing API key, policy refusal, unknown profile, empty LLM reply, schema validation failure after 1 corrective retry, fold budget/convergence failure). Preserves any prior `summary` and `coverage`, records `lastError`, and suppresses further LLM calls for that `(group_id, sourceDigest, configFingerprint)` until source documents or configuration change.

---

## Configuration API

### Enable or replace summaries

```http
POST /v1/db/{db}/coll/{coll}/summary
Authorization: Bearer <token with ddl on db.coll>
Content-Type: application/json
```

```json
{
  "group_by": "conversation_id",
  "order_by": "ts",
  "fields": ["role", "text"],
  "instructions": "Summarize the conversation factually, highlighting decisions and open action items.",
  "output_schema": {
    "type": "object",
    "required": ["headline", "action_items"],
    "properties": {
      "headline": { "type": "string" },
      "action_items": { "type": "array", "items": { "type": "string" } }
    },
    "additionalProperties": false
  },
  "provider": {
    "kind": "open_ai",
    "model": "gpt-4o-mini",
    "endpoint": "https://api.openai.com/v1",
    "api_key_env": "OPENAI_API_KEY",
    "max_output_tokens": 1024
  },
  "compaction": {
    "debounce_ms": 2000,
    "full_recompact_every": 20,
    "max_input_chars": 32000,
    "max_calls_per_minute": 30
  }
}
```

- System databases and collections (`__*`), shadow collections (`*.__vectors`, `*.__summaries`), `$out` stage names, and swapped names cannot be configured for summaries (`400 bad_request`).
- Replacing `$out` targeting a summary-enabled collection is refused (`400`).
- `fields` is optional; when set, `_id` is always included automatically alongside the listed dot-paths so source attribution remains deterministic.
- `output_schema` must be pure JSON Schema with root `"type": "object"`: `bsonType` and non-JSON BSON values (`ObjectId`, `Binary`, `DateTime`, `Decimal128`, non-finite floats) are refused at configure time so the schema always serializes cleanly as plain JSON for provider `response_format`. Every structured LLM response is validated with `kimmy_core::json_schema::Schema`, with at most one corrective retry on failure. Empty or whitespace-only LLM responses are always rejected.

### Inspect configuration and status

- `GET /v1/db/{db}/coll/{coll}/summary` (requires `read`) returns `{"summary": <SummaryConfig | null>, "shadow": "<coll>.__summaries" | null}`.
- `GET /v1/db/{db}/coll/{coll}/summary/status` (requires `read`) returns:
  ```json
  {
    "enabled": true,
    "shadow": "chats.__summaries",
    "configFingerprint": "a1b2c3d4e5f60708",
    "ownedByThisNode": true,
    "majorityBlocked": false,
    "groups": { "total": 42, "current": 40, "stale": 1, "error": 1 }
  }
  ```
- `GET /v1/db/{db}/coll/{coll}/describe` also exposes `"summary"`.

### Disable and drop summaries

- `DELETE /v1/db/{db}/coll/{coll}/summary` (requires `ddl`) disables ongoing maintenance while keeping existing documents in `{coll}.__summaries` readable.
- `DELETE /v1/db/{db}/coll/{coll}/summary?drop_summaries=true` atomically disables summaries and buries `{coll}.__summaries` (and `{coll}.__summaries.__vectors` if present), invalidating any cached HNSW graph.

---

## Hybrid compaction and hierarchical folding

Every compaction check verifies exact coverage using `MergePolicy::Field`-aware source digests (`live_digest::term_of` over `MergeState::loss_free_hash_of` for `field`-policy collections and `stamp` for `document`-policy collections) and full `record_view.origins` version vectors:

1. **Exact match, no new documents:** No-op (**0 LLM calls** on restarts, ownership handoffs, or periodic digest checks).
2. **Pure append within incremental budget (`incrementalCount < full_recompact_every`):** Incremental update (`previous_summary + newly_arrived`). If the prior summary already consumes half or more of the input character budget, compaction automatically falls back to a full hierarchical fold.
3. **Any edit (including a `field`-policy merge with an older stamp), delete, TTL expiry, `group_by` move, partition-heal gap, remote LWW regression, `incrementalCount >= full_recompact_every`, or config fingerprint change:** Full recompaction over all live documents in the group.
4. **Empty group:** When the last document in a group is deleted or expires, the summary document is deleted cleanly from `{coll}.__summaries` so deleted content never lingers.

### Bounded hierarchical folding

When formatted source documents exceed `compaction.max_input_chars` (default `32000`), KimmyDB **never silently truncates** input:

- Oversized individual documents are split on UTF-8 character boundaries into explicit labeled parts `[doc <_id> part i/k]`.
- Items are packed into ordered batches and reduced via bounded recursive tree folding (`MAX_FOLD_DEPTH = 4`, `MAX_FOLD_CALLS = 64`), applying `output_schema` on the final synthesis step.
- Exceeding the depth/call cap or failing to shrink across reduction levels fails visibly with a permanent error (`fold_budget_exceeded` / `fold_non_convergent`).

### Profile fingerprint semantics

`configFingerprint` is a deterministic FNV-1a-64 hash over semantic configuration fields (`group_by`, `order_by`, `fields`, `instructions`, canonical `output_schema`, `provider`, and `compaction.max_input_chars`). Cadence and rate-limit fields (`debounce_ms`, `full_recompact_every`, `max_calls_per_minute`) and `api_key_env` are excluded so operators can tune pacing or rotate key env variable names without triggering recompaction storms.

When `provider` is `{"kind": "profile", "name": "..."}`, the fingerprint hashes the **profile name** so every replica computes the same fingerprint. Editing a profile's model or endpoint in `kimmyd.toml` without changing its name does not automatically trigger recompaction; introduce a new profile name (for example `gpt4o_mini_v2`) and reconfigure the collection when you want existing summaries rebuilt under the new model.

---

## Vector-indexing summary shadows (`{coll}.__summaries.__vectors`)

Because `{coll}.__summaries` is an ordinary replicated collection, you can enable server-side vector search directly on it (`POST /v1/db/{db}/coll/{coll}.__summaries/vector`), creating `{coll}.__summaries.__vectors`:

- Requires a server-side embedding provider (`byo` is refused with `400` because `{coll}.__summaries` is read-only to client writes).
- Query with `POST /v1/db/{db}/coll/{coll}.__summaries/vector_search` or `hybrid_search` (and the equivalent MCP tools).
- Dropping `{coll}` atomically buries `{coll}.__vectors`, `{coll}.__summaries`, and `{coll}.__summaries.__vectors` in one transaction.

---

## RBAC and read-only enforcement

Permissions inherit from the source collection `{coll}` inside `kimmy_auth::Principal::can`:

| Action on `{coll}` | Inherited on `{coll}.__summaries` | Inherited on `{coll}.__summaries.__vectors` |
|---|---|---|
| `read`, `search`, `watch` | Yes | Yes |
| `ddl` | Yes (configure server-side vectors, add non-unique/non-TTL indexes) | No |
| `write`, `webhook`, `admin` | Never | Never |

Direct client writes (`insert`, `bulk`, `update`, `replace`, `find_and_modify`, `delete`), direct `DELETE /v1/db/{db}/coll/{coll}.__summaries`, validators, unique/TTL indexes, and `$out`/`$merge` targeting `{coll}.__summaries` are always refused with `400 bad_request`.

---

## Server configuration, provider policy, and majority spend guard

```toml
[summary]
worker_enabled = true              # --disable-summary-worker / KIMMY_DISABLE_SUMMARY_WORKER
require_majority = true            # pause outbound LLM calls on isolated minority
max_concurrent_calls = 4           # process-wide concurrent outbound LLM calls (1..=64)

[summary.provider]
allowed_key_env = [
  "OPENAI_API_KEY",
  "ANTHROPIC_API_KEY",
  "DEEPINFRA_API_KEY",
  "OPENROUTER_API_KEY",
  "KIMMY_PROVIDER_*",
]
allowed_hosts = []                 # public addresses only by default
endpoints_locked = false           # true => collections may only use kind = "profile"

[summary.providers.gpt4o_mini]
kind = "open_ai"
model = "gpt-4o-mini"
endpoint = "https://api.openai.com/v1"
api_key_env = "OPENAI_API_KEY"
max_output_tokens = 1024
```

- **Key and egress security:** Every `KIMMY_*` variable outside `KIMMY_PROVIDER_*` is hard-denied regardless of `allowed_key_env`. Endpoints are checked at configure time and again at connect time via `kimmy-egress` with redirects disabled.
- **Majority-visibility spend guard (`summary.require_majority = true`):** In a clustered deployment, each member checks `visible_live * 2 > cluster_size`. An isolated minority continues accepting source writes normally while pausing outbound LLM calls (`kimmy_summary_majority_blocked = 1`, `kimmy_summary_deferred_partition_total`) and advancing its oplog cursor; when the partition heals, it automatically reconciles. Single-node deployments (`1 * 2 > 1`) always run.
- **DNS / Kubernetes guidance:** When `cluster.expected_members` is unset and a previously clustered node cold-boots alone while DNS or Kubernetes discovery is unreachable, it has no peer history yet (`visible_live = 1, cluster_size = 1`). Deployments using DNS/SRV or Kubernetes discovery that want cold-boot-alone minority deferral should set `cluster.expected_members` to match their StatefulSet replica count.
- **2-node clusters:** A 1-vs-1 split pauses outbound LLM calls on both members under `require_majority = true`. Set `summary.require_majority = false` if single-survivor summarization is preferred on a 2-node cluster.
- **Static clustering without SWIM (`cluster.membership = false`):** When `summary.require_majority` is omitted, the spend guard resolves inactive with a startup `WARN` so existing deployments without SWIM upgrade cleanly. Explicitly setting `summary.require_majority = true` while `summary.worker_enabled = true` and `cluster.membership = false` is refused at startup because SWIM peer liveness is unavailable; set `summary.require_majority = false`, disable the summary worker, or enable `cluster.membership`.

---

## Observability

All summary worker metrics are exposed on `/metrics` and over OTLP (`kimmy.summary.*`), alongside `kimmy_task_retries_total{task="summary_worker"}`, `kimmy_task_progress_age_seconds{task="summary_worker"}`, `class="summaries"` ownership/yielding series, and `holder="summary"` writer-lock series. See [Operations](operations.md#metrics) for the full series table.
