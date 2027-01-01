# memsieve-core API notes (owned by the Rust core)

This file documents the JSON wire formats and behavioural decisions owned by
`crates/memsieve-core`. The docs agent can link or copy this into `docs/api.md`.

## Schema JSON (`TableSchema`)

```json
{
  "name": "items",
  "columns": [
    {"name": "id", "type": "u64"},
    {"name": "campaign_id", "type": "u32"},
    {"name": "status", "type": "u32"},
    {"name": "bid", "type": "u64"},
    {"name": "tag", "type": "tag32"},
    {"name": "score", "type": "f64"}
  ],
  "primary_key": ["id"],
  "cluster_keys": [
    {"hash_columns": ["campaign_id"], "cluster_columns": ["bid"], "reversed": false}
  ],
  "bitmap_columns": ["status", "tag"]
}
```

- Types: `u32`, `u64`, `i64`, `f64`, `bool`, `tag32` (case-insensitive variants
  such as `U32` are accepted on deserialization).
- `primary_key` accepts a string or array; exactly one primary key with 1..N
  columns is required.
- `cluster_keys` and `bitmap_columns` default to empty. Bitmap-indexed columns
  are explicit (not inferred).
- All column types are allowed in keys. `f64` keys/ordering/equality use total
  order (`f64::total_cmp` bits): `-0.0 != +0.0`, all NaN compare equal.
- `Tag32` values are append-only dictionary ids per engine; dictionaries are
  shared by tables/snapshots and ids never change.

## Query request JSON (`QueryRequest`)

```json
{
  "table": "items",
  "filters": [
    {"col": "status", "op": "eq", "value": 1},
    {"col": "region", "op": "in", "value": [3, 7, 9]},
    {"col": "bid", "op": "range", "value": [100, 500], "include_lo": true, "include_hi": false},
    {"col": "tag", "op": "eq", "value": "sports"},
    {"col": ["campaign_id"], "op": "eq", "value": [3]}
  ],
  "join": {
    "table": "campaigns",
    "on": {"items.campaign_id": "campaigns.id"},
    "kind": "inner",
    "filters": [{"col": "active", "op": "eq", "value": true}]
  },
  "select": ["items.id", "items.bid", "campaigns.name"],
  "limit": 100,
  "offset": 0,
  "explain": true,
  "format": "rows"
}
```

- `op`: `eq`, `neq`, `in`, `range`.
- `range` takes `"value": [lo, hi]`; either bound may be `null` (unbounded).
  Defaults: `include_lo = include_hi = true`.
- `col` is a string, or an array of strings for composite key equality
  (`{"col": ["k1", "k2"], "op": "eq", "value": [v1, v2]}`). Composite equality
  uses the primary hash index when it covers the full primary key, the cluster
  index when it covers a cluster hash key, and falls back to residual otherwise.
- `join.on` maps local column references to remote columns; the remote columns
  must be exactly the remote primary key (composite keys use multiple entries).
  `kind`: `inner` (default) or `left`. Remote filters are applied to matched
  remote rows. `left` projects unmatched/rejected remote columns as JSON `null`.
- `select`: qualified (`table.col`) or unqualified (local) column references.
- `format`: `ids` (default, fast path returning local row ids only) or `rows`.
- `Tag32` filter literals are strings resolved against the dictionary (numeric
  ids also accepted). Unknown tag strings produce a structured error.

## Query response JSON (`QueryResult`)

```json
{"ids": [1, 2, 3], "rows": [{"items.id": 1, "campaigns.name": "camp-a"}], "explain": {"...": "..."}}
```

- `ids`: matching local row ids after offset/limit, sorted ascending.
- `rows`: present only for `"format": "rows"`; keys are the exact `select`
  expressions; remote columns are `null` for unmatched left rows.
- `explain`: present only when `"explain": true`.

## Explain JSON schema (`Explain`)

```json
{
  "table": "items",
  "driver": {"pred": "status = 1", "index": "bitmap", "est_cardinality": 250000},
  "predicates": [
    {"pred": "status = 1", "index": "bitmap", "est_cardinality": 250000},
    {"pred": "bid >= 100 AND bid <= 500", "index": "bitmap", "est_cardinality": 400000},
    {"pred": "delta != 0", "index": null, "est_cardinality": 1000000}
  ],
  "final_estimate": 250000,
  "join": {
    "table": "campaigns",
    "kind": "inner",
    "on": ["items.campaign_id = campaigns.id"],
    "filters": ["active = true"],
    "key_types_match": true
  }
}
```

- `driver`: the indexed predicate with the smallest estimate (`null` when no
  predicate uses an index, e.g. empty filters); `index` labels are `bitmap`,
  `primary_hash`, `cluster`.
- `predicates`: in original filter order; `index` is `null` for residual
  predicates; `est_cardinality` is the per-predicate estimate (exact posting
  cardinality for bitmap eq/range, sum of distinct value cardinalities for
  bitmap in, group size for cluster prefix, 1 for primary key, live row count
  for residual).
- `final_estimate`: driver estimate, or live row count for full scans.
- `join`: `null` when no join; `on` lists the equality pairs, `filters` the
  remote filter descriptions, `key_types_match` is validated by the planner.

## Semantics and trade-offs

- Driver selection: smallest estimate among indexed predicates, earliest filter
  on ties. Indexed predicates are intersected in ascending estimate order
  (short-circuit on empty). Residual predicates are evaluated last on candidate
  rows only (never on the whole table unless there are no indexed predicates).
- Offset/limit: applied after filtering and joining. As a pushdown, when there
  is no join the candidate scan stops as soon as `offset + limit` matches are
  collected (normalized output is sorted by `RowId`). With a join, offset/limit
  are applied after the probe so `inner` drops and `left` null rows are counted
  correctly.
- `neq` and equality/range on non-indexed columns are residual.
- `WriteBatch`: operations apply in order; duplicate keys are last-wins;
  deleting a missing key is a no-op and not counted. A failing operation leaves
  the table unchanged (previous operations in the batch stay applied).
- `RowStore`: dense `RowId`s; deleted slots are tombstoned in a copy-on-write
  liveness `Bitset` and pushed on a LIFO free list; the next insert reuses the
  most recently freed slot. Snapshots share chunks COW, so a recycled id is
  only visible in newer snapshots. `get_value` returns a copyable `ValueRef`
  without allocating.
- Columns are copy-on-write `Vec<Arc<Chunk>>` of `LEAF_CHUNK_SIZE = 64`-row
  leaves; `CHUNK_SIZE = 8192` remains a coarse structural-sharing helper.
  `Table::apply_batch_cow` shares untouched chunks/index shards and falls back
  to `deep_clone` when the batch touches more than 25% of live rows.
- `PrimaryIndex`: sharded copy-on-write `HashMap<EncodedKey, RowId>`. Composite
  keys are fixed-width sortable bytes; keys up to 32 bytes inline in
  `EncodedKey`; lookup allocates nothing for keys up to 64 bytes;
  `get_single` probes single-column keys with an 8-byte stack buffer.
- `ClusterIndex`: persistent chunked sorted arrays (shards, `CLUSTER_LEAF = 16`
  entries, flat byte buffers), stable `RowId` tie-break, reversed cluster
  ordering via complemented bytes; `seek_group`, `range`, `group_cardinality`,
  `scan_all`. Planner v0.1.0 only selects it for composite equality on the
  declared hash columns.
- `BitmapIndex`: per-value copy-on-write postings (`Arc<RoaringBitmap>` base +
  lazily materialised added/removed delta, compacted above 4096 entries).
  Range queries and estimates union the postings of matching distinct values;
  the former sorted `(sort_key, RowId)` array was removed in #15 (footprint for
  1M rows / 10k distinct values dropped from ~20.2 MiB to ~4.9 MiB). Run
  `cargo test -p memsieve-core -- --ignored` to reproduce the footprint number.
- Benchmarks live in `crates/memsieve-core/benches/core.rs`; measured results
  are recorded in `docs/benchmarks.md`.

## Golden fixtures

`crates/memsieve-core/tests/golden/` contains a small deterministic dataset
(`items.ndjson` 50 rows, `campaigns.ndjson` 5 rows, generated by
`memsieve-gen --seed 7 --items 50 --campaigns 5`) plus request/response pairs:

- `filter_request.json` / `filter_response.json`
- `join_request.json` / `join_response.json` (left join with null remote cols)
- `explain_request.json` / `explain_response.json` (join + explain JSON)

Each `*_response.json` is the exact JSON produced by
`execute_request_json` for the corresponding request against that dataset.
Regenerate intentionally with `UPDATE_GOLDEN=1 cargo test -p memsieve-core --test golden`.
FFI/Go tests can reuse the same NDJSON files and expected responses.

## Engine, snapshots and batches (Rust API)

`memsieve_core::engine` exposes the concurrent engine used by the FFI:

- `Catalog` (aliased as `Snapshot`) is an immutable point-in-time catalog:
  `generation: u64`, `BTreeMap<String, Arc<TableSnapshot>>`, and the engine
  `Dictionary`. `TableSnapshot` wraps an immutable `Table` (`table()`,
  `schema()`, `live_count()`, `memory_usage()`, `unique_memory_usage()`,
  `Deref<Target = Table>`).
- `Engine` owns `ArcSwap<Catalog>`. `engine.snapshot() -> Arc<Catalog>` is a
  lock-free acquire-load (`ArcSwap::load_full`); queries run fully against the
  pinned catalog (`Catalog::query`, `Catalog::query_json`, `Engine::query`,
  `Engine::query_json`) and never take locks.
- Writers are serialized by an internal `Mutex<()>` single-writer gate.
  `create_table(TableSchema) -> Result<u64, EngineError>`,
  `replace_table(Table) -> Result<u64, EngineError>`,
  `drop_table(&str) -> Result<u64, EngineError>` and
  `apply_batch(&str, WriteBatch) -> Result<ApplyStats, EngineError>` build a
  new catalog privately and publish it with `ArcSwap::store` (release
  ordering). Every successful publication increments `generation` by one;
  errors leave the published snapshot and generation unchanged.
- `Engine::stats() -> EngineStats` / `stats_json()` expose `generation`,
  table names/row counts, memory (`memory_usage`, `unique_memory_usage`,
  `shared_memory_usage`), `live_snapshots`, `stale_snapshots` and
  `applied_batches`.
- Snapshot lifecycle: obsolete catalogs stay alive while readers hold their
  `Arc` and are freed on the last drop. The engine tracks weak references to
  published catalogs; `live_snapshots()`, `stale_snapshots()` and `gc()`
  (prunes dead weak entries -> `GcStats { pruned, live_snapshots }`) expose
  this to metrics.
- Memory ordering: `ArcSwap::store` is a release-store and `load_full` an
  acquire-load; the immutable catalog is fully constructed before publish and
  never mutated afterwards, so readers observe a consistent snapshot.

### Binary snapshots (issue #28)

`memsieve_core::snapshot` (re-exported as `SnapshotError` and `SnapshotInfo`)
implements the `MSNP` v1 binary columnar snapshot format:

- `Engine::save_snapshot(path) -> Result<SnapshotInfo, SnapshotError>` —
  streams the current immutable catalog (generation, engine `Dictionary`, all
  tables) to a temporary sibling file and renames it into place on success.
  Peak memory stays bounded (1 MiB write buffer, no serialized copy). Returns
  `SnapshotInfo { generation, tables, live_rows, bytes }`.
- `Engine::load_snapshot(path) -> Result<Engine, SnapshotError>` — associated
  function that parses a snapshot into a brand-new `Catalog`/`Engine` and
  returns it only after all structural checks and the CRC32 footer pass.
  There is no restore-into-existing-engine operation.
- Layout (little-endian): header (`MSNP` magic, version `1`, flags `0`,
  endianness marker `0x01020304`, generation, schema fingerprint), dictionary
  strings (u32 length + UTF-8), tables in name order (schema JSON, raw
  leaf-chunk columns of `LEAF_CHUNK_SIZE = 64` typed values, liveness bitset,
  free list, primary shard entries, cluster shard chunks with flat encoded keys
  + row ids, bitmap postings with typed value + roaring native serialization),
  footer CRC32. `f64` values are stored by bit pattern (NaN payloads and
  `-0.0` preserved).
- Delta bitmap postings are materialized into base `RoaringBitmap`s on save
  and restored as base postings. Cluster shards/chunks are restored directly
  without re-sorting; primary shard maps are pre-sized to their stored entry
  counts. Cached memory accounting (`ColumnData::memory_bytes`,
  `ShardMap::heap_key_bytes`, cluster shard `memory_bytes`) is recomputed from
  actual capacities.
- Validation: magic, version, endianness, embedded schema JSON vs stored
  column type tags/lengths, primary key types/width, cluster key metadata vs
  schema declaration, bitmap column/type, shard counts/placement, live row ids
  in index entries/postings, counts vs live rows, liveness bitset population,
  free-list uniqueness/range, trailing bytes, and CRC32. Errors are
  `SnapshotError::{Io, BadMagic, UnsupportedVersion, BadEndianness, Schema,
  Corrupt, ChecksumMismatch}`. Full `Table::check_invariants()` is not run on
  load (to keep cold start fast) but is exercised by tests; callers can invoke
  it on restored tables if desired.
- Compatibility/limits: format v1 only, no migration between versions, no
  incremental/partial snapshots, no WAL/durability guarantees. `generation`,
  dictionary ids and the free-list order are preserved; `applied_batches`
  restarts at 0. The CRC32 is an integrity check, not an authenticity check.
- Measured locally (1M rows, Apple M2 Pro): ~188 ms restore vs ~1.9 s NDJSON
  preload (10x) with ~228 MiB vs ~319 MiB peak RSS; see
  `docs/benchmarks-snapshot.md`.

### Batch apply semantics on `Engine`

- `Engine::apply_batch(table, WriteBatch) -> Result<ApplyStats, EngineError>`
  clones the current table snapshot, applies the batch with the sequential
  last-wins semantics documented above, and publishes a new catalog at
  `generation + 1`. On any error (bad row width/type, invalid key, missing
  table) the clone is discarded: the published catalog, its data and
  `generation` are unchanged (all-or-nothing) and `applied_batches` is not
  incremented. Successful calls, including an empty batch, publish one new
  generation.
- Readers that pinned the previous catalog keep observing the previous table
  snapshot unchanged until they drop their `Arc`. `live_snapshots`,
  `stale_snapshots` and `gc()` expose retired snapshots; memory is reclaimed
  automatically once the last reader drops.
- `Engine::apply_batch` writes no new tag strings; `Tag32` values in batches
  are dictionary ids.

## Structural sharing for incremental updates (issue #15)

Snapshot cloning and `Engine::apply_batch` are copy-on-write:

- **Chunked columns** (`ColumnData`): each column is a `Vec<Arc<Chunk>>` of
  leaf chunks of `LEAF_CHUNK_SIZE = 64` rows (the coarse `CHUNK_SIZE = 8192`
  remains the documented structural-sharing boundary / `row_chunk` helper).
  `Table::clone` copies only chunk pointers; `set`/`push` clone at most the
  touched leaf chunk via `Arc::make_mut`. The row-store liveness `Bitset` and
  primary/key index shard vectors are also copy-on-write.
- **PrimaryIndex**: sharded hash map (`Vec<Arc<HashMap>>`) by a deterministic
  key hash; shard count grows automatically to keep ~32 entries per shard.
  `get`/`insert`/`erase` touch one shard; cloning is O(1) for the shard
  vector, updates clone only touched shard maps.
- **ClusterIndex**: persistent chunked sorted arrays (leaf 16, fixed-width
  key buffers — no per-key allocations) sharded by hash of the encoded
  hash-key prefix so `seek_group`/`range` still touch one shard. Updates copy
  only touched leaf chunks (no BTreeMap/BTreeSet deep clones).
- **BitmapIndex**: each value maps to a copy-on-write `Posting` — an
  immutable `Arc<RoaringBitmap>` base plus a small `added`/`removed` delta
  (`DeltaPosting`). Modifying a shared posting records only the delta; the
  merged bitmap is materialized lazily (`OnceLock`) on the first query that
  needs `&RoaringBitmap`, and deltas compact into a fresh base when large.
  Range queries and range estimates union/sum the matching distinct values'
  postings directly (the separate sorted row array was removed, improving
  both update allocation and range latency). The `dirty` flag and
  `rebuild_sorted` remain for API compatibility (`rebuild_sorted` simply
  clears the flag). Measured footprint for 1M rows / 10k distinct values:
  ~4.9 MiB (was ~20.2 MiB with the sorted array).
- **Fallback**: `Table::apply_batch_cow` uses copy-on-write for sparse
  batches and falls back to `Table::deep_clone()` (all chunks/shards/posting
  bases unshared) when `batch.len() * 4 > live_rows` (i.e. > 25% of live rows
  touched). `Engine::apply_batch` calls `apply_batch_cow`; errors still leave
  the published snapshot untouched.
- **Memory accounting**: `memory_usage()` reports logical bytes (shared
  chunks counted in full); `unique_memory_usage()` reports bytes exclusively
  owned by this snapshot (unshared `Arc` chunks/shards/posting bases plus
  private metadata); `shared_memory_usage = memory_usage -
  unique_memory_usage`. `EngineStats` exposes all three; after the last stale
  reader drops they converge (`shared == 0`). Accounting is cached/aggregated
  so it scales with the number of shards/chunks rather than rows×entries:
  `PrimaryIndex` shards cache heap-key bytes (and unique accounting respects
  the copy-on-write outer shard-vector `Arc`), `ColumnData`/`ClusterShard`
  cache logical chunk bytes, and `Engine::stats()` uses paired
  `memory_usage_pair()` traversals to collect logical and unique bytes in one
  pass (`BitmapIndex` postings are visited once). At 1M rows `Engine::stats()`
  takes ~1 ms; at 5M rows ~11–18 ms.
- **NDJSON preload**: `load_ndjson_file` parses bounded (1 MiB) line-aligned
  blocks in parallel (`std::thread::scope`) into flat tag-arena batches and
  applies rows sequentially in input order, producing identical results and
  line-numbered errors to the streaming `load_ndjson` reader.
  `Table::reserve_rows(additional)` pre-sizes primary/cluster shard tables;
  single-column primary keys use a zero-allocation insert fast path.
  `Engine::load_ndjson_file` keeps its all-or-nothing clone semantics.
- **Measurements** (debug build, `tests/alloc_sharing.rs`, global allocator):
  1M-row `items` table (`memory_usage` 163,460,130 B / 155 MiB), updating
  1,000 random rows allocated 5,612,861 B / 5,481 KiB in 33,409 allocations
  = **3.43% of table size** (target ≤ 5%). Read-path latency in release vs
  baseline 0138c78 (1M rows, 100 iterations, p50): `eq` on bitmap column
  5.54 µs vs 5.46 µs (+1.5%), `IN` 77.7 µs vs 77.9 µs (-0.3%), bitmap range
  1.02 ms vs 7.49 ms (-86%, maps-based union), primary lookup 458 ns vs
  459 ns, cluster composite lookup 5.79 µs vs 6.79 µs (-15%), residual scan
  454 µs vs 528 µs (-14%) — no regression >5%.
