# memsieve design

## 1. Background and goals

`memsieve` targets the in-memory serving workload of ad targeting / rule
matching / recommendation pre-filtering:

- A **fact table** (`items`, e.g. ads) with 1e5–1e7 rows and 10–30 typed
  columns (ids, flags, tags).
- A **dimension table** (`dims`, e.g. campaigns/accounts) joined by foreign key.
- Each request filters `items` by a conjunction of 0–8 predicates on arbitrary
  columns (equality, inequality, range, `IN`), optionally joins `dims`, and
  returns a bounded set of rows / selected columns.
- A **batch updater** applies insert/update/delete every few seconds without
  blocking readers or exposing torn state to a query.

### Latency targets (single core, dataset 1M rows, ≤ 8 predicates)

| metric | target |
|---|---|
| filter only, p50 | ≤ 20 µs |
| filter only, p99 | ≤ 200 µs |
| filter + lookup join, p50 | ≤ 100 µs |
| filter + lookup join, p99 | ≤ 1 ms |
| batch apply of 1% rows while serving | p99 impact ≤ 2x, no read stalls |

These are engineering targets, to be validated by `area/bench` work.

### Non-goals

- No disk persistence / WAL in v1 (snapshots can be serialized later).
- No distributed sharding or replication in v1.
- No general SQL optimizer; query shapes are fixed (filter conjunction + FK
  lookup join) and specialized for speed.

### Relationship to earlier design / earlier design

earlier design (an early engine, earlier) demonstrated: multiple indexes per table,
compile-time schema, COW data structures, and versioned read snapshots for
single-writer/multi-reader. memsieve keeps the **ideas** (multi-index tables,
immutable snapshots + atomic pointer swap, incremental index maintenance) and
replaces the implementation with a cache-friendly, allocation-free hot path:

- columnar SoA storage instead of row tuples;
- SwissTable hash maps (`hashbrown`) instead of earlier hand-rolled hashes;
- roaring bitmaps as the primary filter representation instead of COW B+ trees;
- runtime query planning (pick smallest posting list first) instead of
  compile-time template metaprogramming;
- Rust's safety + C ABI instead of a C++ template library tied to GCC internals.

## 2. Architecture

```
                ┌──────────────────────────────┐
   HTTP/JSON    │  Go service (net/http)       │
   ──────────▶  │  validation, limits, metrics │
                └──────────────┬───────────────┘
                               │ cgo (C ABI)
                ┌──────────────▼───────────────┐
                │  memsieve-ffi (cdylib/static)│
                └──────────────┬───────────────┘
                ┌──────────────▼───────────────┐
                │  memsieve-core (Rust)        │
                │  Schema / ColumnStore        │
                │  Indexes: Hash | Cluster | Bitmap
                │  Snapshot (immutable) ◀─ ArcSwap │
                │  Query engine (filter + join)│
                │  Writer (single thread, batch)│
                └──────────────────────────────┘
```

Concurrency model:

- **Readers**: each query acquires an `Arc<Snapshot>` via `ArcSwap::load()`
  (a few nanoseconds, lock-free), runs entirely against that immutable
  snapshot, and releases it on drop. No locks, no reader-writer coordination.
- **Writer**: a single writer at a time (serialized by the engine) applies a
  `WriteBatch`, builds a new `Snapshot`, then publishes it with
  `ArcSwap::store`. In-flight queries keep the old snapshot alive until done
  (Arc reference counting), which is the modern replacement for earlier design's
  `version_manager` + COW sharing.
- **Readers on different cores** never contend; memory for obsolete snapshots
  is reclaimed when the last reader drops, optionally with a background GC.

## 3. Data model

### Schema

Columns are statically typed; all values are POD or interned ids so rows live
in flat arrays and can be copied/compared without allocations:

- `U32`, `U64`, `I64`, `F64`, `Bool`
- `Tag32` — interned string id (dictionary per engine; dictionary is
  append-only and shared across snapshots)

Each table declares:

- an ordered list of columns;
- exactly one **primary key** (one or more columns) — unique, backed by a
  hash index, used by upsert/delete-by-key and by joins as the target side;
- zero or more **cluster keys** — `(hash key, cluster key)` sorted grouping,
  with optional reversed cluster ordering, used for range/prefix scans and
  ordered group iteration;
- zero or more **bitmap-indexed columns** — per-value posting lists, used by
  equality filters.

### Storage (columnar SoA)

- Each column owns a contiguous `Vec<T>` plus a liveness bitmap; row ids are
  dense `u32` slots, deleted slots are recycled via a free list.
- Snapshots hold `Arc<ColumnData>` per column/chunk so an incremental batch can
  reuse untouched chunks (v2; v1 may clone columns).
- Predicate evaluation touches only the column(s) referenced by the predicate
  and the row-id bitmap, keeping the hot working set in L1/L2.

## 4. Indexes

1. **Primary hash index** — `hashbrown::HashMap<PrimaryKey, RowId>`.
   O(1) upsert/delete/lookup; also the join probe index on the dimension side.
2. **Cluster index** — ordered map / sorted vector over
   `(hash_key[, cluster_key])` with forward or reversed cluster order. Serves
   equality on `hash_key` and range/prefix on `cluster_key` in key order.
3. **Bitmap index** — for each indexed column value, a `roaring::RoaringBitmap`
   of row ids (`eq` lookups) plus a sorted `(value, RowId)` array for range
   queries. Range queries binary-search the sorted array and build a bitmap,
   or iterate directly when the range is the driver.
4. **Bitmap stats** — per predicate cardinality estimate, used by the planner.

All indexes are derived from the same row set and are validated by invariant
checks in debug/test builds.

## 5. Query engine

A query is:

```json
{
  "table": "items",
  "filters": [
    {"col": "status", "op": "eq", "value": 1},
    {"col": "region", "op": "in", "value": [3, 7, 9]},
    {"col": "bid", "op": "range", "value": [100, 500]}
  ],
  "join": {
    "table": "campaigns",
    "on": {"items.campaign_id": "campaigns.id"},
    "kind": "inner",
    "filters": [{"col": "active", "op": "eq", "value": true}]
  },
  "select": ["items.id", "items.bid", "campaigns.name"],
  "limit": 100
}
```

Execution:

1. **Normalize** predicates; split per table; pick the **driver** predicate as
   the one with the smallest estimated bitmap cardinality (eq/in via bitmap
   index stats, range via sorted-array estimate).
2. **Intersect** remaining predicates by AND-ing roaring bitmaps in ascending
   cardinality order (`a & b` short-circuits when empty).
3. **Residual filter** for predicates without a usable index: scan the
   candidate rows only (never the full table).
4. **Join**: for each surviving row, look up the FK in the target table's
   primary hash index (O(1)); apply the target table's filters to the matched
   row; `inner` drops unmatched rows, `left` (`Maybe`) keeps them.
5. **Project & limit**: collect row ids/values into a caller-provided buffer;
   the hot path is allocation-free.

A `explain` flag returns the chosen driver, index used per predicate,
estimated cardinalities and join order for debugging and benchmarks.

## 6. Incremental updates

- `WriteBatch` = list of upserts (by primary key) and deletes (by primary key).
- Single writer applies a batch:
  1. resolve keys against the current snapshot to get RowIds (new ids from the
     free list or extension) and check uniqueness;
  2. update column arrays and indexes for touched values;
  3. publish a new `Snapshot` via `ArcSwap::store`.
- Two modes:
  - **full rebuild (v1)**: clone current snapshot, apply batch, swap — simple
    and correct; sufficient for ≤ 1M rows with batches of ≤ 10k rows;
  - **structural sharing (v2)**: chunked column storage and persistent bitmap/
    hash structures so only touched chunks are copied.
- Readers pin a snapshot per request, so a batch is observed atomically as a
  whole, never partially.

## 7. FFI and Go service

C ABI (`memsieve-ffi`):

```c
ms_engine_t *ms_engine_new(const char *schema_json);
int          ms_table_create(ms_engine_t *e, const char *table_json);
int          ms_load_ndjson(ms_engine_t *e, const char *table, const char *path);
int          ms_apply_batch(ms_engine_t *e, const char *table, const char *batch_json);
char        *ms_query_json(ms_engine_t *e, const char *req_json); /* malloc'd */
void         ms_string_free(char *s);
char        *ms_stats_json(ms_engine_t *e);
void         ms_engine_free(ms_engine_t *e);
```

Error handling: integer error codes + thread-local last-error string; panics
are caught at the FFI boundary (never unwind into Go/C).

Go service endpoints:

- `POST /v1/query` — execute a query (JSON request/response).
- `POST /v1/tables/{table}/rows` — apply a batch of upserts/deletes.
- `POST /v1/tables` — create a table from schema JSON (admin).
- `GET  /v1/tables/{table}/stats` — rows, indexes, snapshot generation.
- `GET  /healthz`, `GET /metrics` — Prometheus metrics.
- `GET  /debug/pprof/*` — Go profiling.

Request limits (max limit, query timeout, body size) are enforced in the Go
layer; the Rust hot path assumes validated input.

## 8. Testing and benchmarks

- **Correctness oracle**: naive scan implementation of filter+join; every
  query test (including randomized property tests) compares bitmap engine vs
  naive oracle.
- **Snapshot isolation**: concurrent readers + writer applying batches, assert
  each query sees a consistent snapshot (generation never changes mid-query).
- **FFI**: round-trip tests, ownership/leak tests, error propagation tests.
- **Benchmarks**: Rust `criterion` benches for filter/join/apply on 1M rows;
  Go `testing.B` + loadgen binary producing p50/p99/p999 histograms across
  concurrency levels. CI runs a short benchmark smoke to catch regressions.

## 9. Milestones

- **M0 Bootstrap** — repo, build, CI.
- **M1 Storage** — schema, columnar row store, write batch, dataset generator.
- **M2 Indexes** — primary hash, cluster sorted, roaring bitmap + stats.
- **M3 Query** — predicates, planner, join, projection, explain.
- **M4 Snapshots** — ArcSwap snapshots, incremental batch apply, GC.
- **M5 FFI + Go** — C ABI, cgo binding, HTTP service, metrics/limits.
- **M6 Perf & release** — benchmarks, optimizations, docs, v0.1.0.
