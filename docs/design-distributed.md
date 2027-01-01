# Distributed deployment design (roadmap)

## Status

**memsieve v0.1.0 is single-node.** `memsieve-server` embeds one Rust `Engine`
holding all tables in one process's memory. There is no built-in sharding,
replication, membership, or cross-node coordination. What the current design
does provide as foundations:

- a stateless Go HTTP layer that already sits between clients and the engine;
- immutable snapshots with a monotonic `generation` per engine;
- primary keys / cluster keys that give natural partition keys;
- atomic, idempotent-by-primary-key `WriteBatch` apply;
- cheap point/key-aligned lookups, lookup joins against a small dimension table,
  and limit-aware filtering.

This document describes how to add horizontal scaling on top of those pieces
without turning memsieve into a general distributed database.

## Requirements and workload shape

From the ad-targeting benchmark workload:

| query class | example | partition affinity |
|---|---|---|
| point / key-aligned | `id = 1234567` | routed to one shard by primary key |
| multi-attribute filter | `status=1 AND region IN [...]`, limit 100 | **not** aligned: must fan out |
| lookup join | `items JOIN campaigns ON campaign_id = campaigns.id` | dimension table is small (10k–200k rows) |
| batch update | 1k–10k upserts/deletes every few seconds | must split per shard |

Targets (10 shards × 20M rows on 4-vCPU nodes):

- point query: same latency as single node (~0.2 ms HTTP, single shard);
- filter fan-out: p50 ≈ slowest shard p50 + fan-in/merge + network (~1–3 ms at
  20M rows/shard with limit-aware execution);
- updates: gateways/coordinator split batches; each shard applies atomically;
  cross-shard visibility is eventually consistent at a batch version.

## Architecture

```
                 ┌───────────────────────────────┐
  HTTP/JSON ───▶ │  stateless Go gateway(s)      │
                 │  - parse/validate/limits      │
                 │  - shard map + health checks  │
                 │  - route or scatter-gather    │
                 │  - merge/limit/top-k, fan-out cancellation
                 │  - global metrics & load shed │
                 └───────┬───────┬───────┬───────┘
                         │       │       │  internal RPC (HTTP/2 or binary)
                 ┌───────▼─┐ ┌───▼─────┐ ┌─▼───────┐
                 │ shard 0 │ │ shard 1 │ │ shard N │
                 │ memsieve│ │ memsieve│ │ memsieve│
                 │ server  │ │ server  │ │ server  │  (same binary as today)
                 └─────────┘ └─────────┘ └─────────┘
```

- **Shards** are ordinary single-node `memsieve-server` processes (or multiple
  engines per process later). No shared storage is needed.
- **Gateway** is a new stateless Go service in this repo (reusing the existing
  `msffi` only if co-located; otherwise HTTP client). It exposes the same
  `/v1/query` and `/v1/tables/{table}/rows` API so clients don't change.
- **Dimension tables** (`campaigns`): replicate the full table to every shard
  (it is small relative to the fact table). Then `join` stays node-local: each
  shard executes the same lookup join against its replica and returns
  post-join rows. This avoids cross-node joins entirely.
- **Fact tables** (`items`): partitioned by primary key hash (or by a declared
  shard key). Each row lives on exactly one shard.

### Sharding

- Static shard map in config: `shards: [{id, url}]`, `shard_key` per table
  (default primary key), optional `num_shards` with consistent hashing
  (`hash(shard_key) % N` or rendezvous hashing for rebalancing).
- Because v0.1 loads data from NDJSON batches, re-sharding is an offline
  operation: a loader tool splits source NDJSON by `hash(primary_key) % N` and
  ships files/batches to each shard. Online resharding is out of scope.
- Gateway routes:
  - `eq` on primary key (full key) or `in` over a small set of primary keys →
    per-key shard lookup (dedupe by shard, merge).
  - everything else (multi-attribute filters, ranges, residual scans) →
    scatter-gather to all shards.

### Query execution and merging

- Filters: gateway sends the query with `offset = 0, limit = offset + limit`
  to every shard (each shard uses its limit-aware early-stop path, so a
  limit-100 query does not scan full bitmaps). Gateway merges results and
  applies the global `offset`/`limit`.
- Ordering: `RowId` is shard-local and not globally comparable. v0.1-style
  "sorted by RowId" becomes "per-shard order concatenated in shard order" or,
  when a deterministic global order is required, the query must specify an
  order column (e.g. primary key) and gateway performs a k-way merge over
  per-shard sorted results (each shard returns its smallest `offset+limit`
  rows sorted by that key).
- `explain` is aggregated per shard and annotated with shard id.
- `ids` format: gateway should return global keys (primary key values) or
  `{shard, row_id}` pairs instead of raw row ids; prefer returning selected
  columns for cross-shard queries.
- Partial failure: configurable `min_successful_shards` (default: all); if any
  shard fails, return 503 with the failed shard list unless
  `allow_partial=true`. Retries only for idempotent read queries; per-shard
  timeouts + fan-out cancellation via context.
- Fan-out amplification: limit-aware execution makes per-shard work roughly
  O(limit / selectivity), so fan-out cost is dominated by the slowest shard,
  not by `num_shards`, up to the point where gateway/network or dense no-limit
  queries dominate.

### Updates

- `POST /v1/tables/{table}/rows` on the gateway splits the batch by shard key
  (using the primary key of each upsert / delete) and sends one batch per
  shard, in parallel, with a batch id / target version.
- Each shard applies atomically (snapshot swap) and returns its new
  generation. Gateway returns per-shard results; a retried batch is safe
  because upserts/deletes are idempotent by primary key.
- Cross-shard atomicity is **not** provided by default: shards may be at
  slightly different generations for a short window (eventual visibility of
  the batch). For a strict all-or-nothing global view, use blue/green
  versioned batches: load version N+1 into every shard (keeping N queryable),
  then flip a gateway-level routing version once all shards report ready
  (manifest / 2-phase commit on the control plane, not per query).
- Dimension table updates: apply to every shard replica through the same
  batch splitter (broadcast batch), plus the same version/generation scheme.

### Gateway internals

- Shard client: persistent connections (HTTP/2 or a future length-prefixed
  binary protocol over the FFI/engine), connection pooling, per-shard
  circuit breaker and latency EWMA for load-aware routing (optional).
- Concurrency: bounded fan-out goroutines per request, context cancellation
  propagates to all shard calls; global in-flight semaphore for load shedding.
- Metrics: per-shard request count/latency/error, fan-out width, partial
  failures, merge latency, batch split counts; Prometheus on gateway and shards.
- Health: `/healthz` on shards; gateway `/healthz` aggregates readiness;
  `/v1/shards` admin endpoint (config reload).

## What must change in the codebase

1. **Gateway service** (`go/cmd/memsieve-gateway` + `go/internal/gateway`):
   config, shard map, hash routing, scatter-gather, merge/limit, batch split,
   health, metrics, tests with in-process fake shards.
2. **Shard-aware output**: prefer returning selected rows/primary keys for
   cross-shard queries; document that raw `ids` are shard-local
   (`docs/api.md`).
3. **Batch splitter + loader tool** (`go/cmd/memsieve-shard-loader` or script):
   split NDJSON / batch JSON by shard key; broadcast dimension tables.
4. **Internal protocol** (later): replace gateway→shard HTTP/JSON with a
   binary/length-prefixed protocol and length-based FFI calls to keep
   fan-out overhead low.
5. **Versioned batch control plane** (optional): manifest of target generation
   per shard, blue/green flip for cross-shard snapshot consistency.
6. **Replication** (optional): read-only replica per shard with gateway
   fan-out to replicas for capacity; consistency via shared snapshot
   generations and read-your-writes at the gateway if needed.

## Non-goals (explicitly out of scope for a first distributed version)

- Distributed transactions / multi-row ACID across shards.
- Online resharding and automatic failover with consensus (Raft etc.).
- Distributed joins between two large fact tables (only fact→small-dim
  lookup joins; large joins need co-partitioning or an analytical engine).
- Strong cross-shard snapshot consistency for read queries (per-shard
  snapshots only unless versioned batches are enabled).

## Alternatives

- If requirements grow into general distributed SQL/OLAP, the pragmatic path
  is to put memsieve-like in-memory serving under an existing real-time OLAP
  system (Pinot/Druid/ClickHouse) or sharded Redis/roaring index layer rather
  than growing this engine into one.
- For small dimension tables, keeping broadcast replicas is simpler and faster
  than any distributed join implementation.

## Delivery milestones (tracked as issues)

- M7.1 Gateway skeleton + config + hash routing + point queries
- M7.2 Scatter-gather filter queries with limit-aware merge
- M7.3 Broadcast dimension tables + local lookup joins
- M7.4 Batch splitter + shard loader + idempotent retries
- M7.5 Gateway metrics/health/load shedding + integration tests with fake shards
- M7.6 Versioned batch manifest (blue/green flip) — optional
- M7.7 Binary internal protocol — optional
