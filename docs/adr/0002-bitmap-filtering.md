# ADR 0002: Roaring bitmap filtering with copy-on-write postings

## Status

Accepted (implemented in #8, #11, #15, shipped in v0.1.0).

## Context

Ad-targeting queries are conjunctions of several equality / `IN` / range
predicates over attributes with moderate cardinality (flags, regions, tags,
statuses, bids), returning a bounded page of rows. The hot path must:

- intersect several predicates quickly and produce candidate `RowId`s in
  ascending order;
- support incremental batch updates without rebuilding whole indexes;
- keep memory compact at 1M–10M rows;
- provide cardinality estimates so the planner can choose the smallest
  driver predicate first.

classic in-memory table engines represented secondary indexes as COW B+ trees:
`CowHashClusterSet` combines a COW hash map (hash key -> cluster) with
`COW B+ tree` B+ tree leaves (default fanout 32) storing COW row tuples; iteration
and range scans walk the tree in key order. That gives ordered range scans and
group iteration, at the cost of pointer chasing, per-node/leaf copies on
update, and storing tuples inside index leaves.

## Decision

### Posting-list bitmap indexes as the primary filter structure

- A declared bitmap column keeps `HashMap<Value, Posting>` from distinct value
  to a roaring bitmap of row ids.
- `Posting` is copy-on-write:
  - `Base(Arc<RoaringBitmap>)` for unmodified postings;
  - `Delta(DeltaPosting { base: Arc<RoaringBitmap>, added: RoaringBitmap,
    removed: RoaringBitmap, materialized: OnceLock<RoaringBitmap> })` when a
    shared base is modified. Only the small delta is recorded; the merged
    bitmap is materialised lazily on the first query that needs
    `&RoaringBitmap`, and compacted back into a fresh base when the delta
    grows past 4096 entries or half the base size. Empty postings are removed.
- `eq` and `in` read postings directly (`in` unions them); no row scanning.
- **Range queries and range estimates union/sum matching distinct values'
  postings** (`range_bitmap`, `estimate_range`) by iterating the value map.
  For a range that is the sole indexed predicate with a `limit`, the executor
  instead uses `range_iter` — a lazy k-way binary-heap merge over the matching
  values' posting iterators — so only the prefix needed for `offset + limit`
  is visited (criterion `filter/range` 4.66 µs vs 613.8 µs for full union in
  #21). The separate sorted `(value, RowId)` array used earlier was removed in
  #15 because it dominated both memory and update/maintenance cost; the union
  of roaring bitmaps is fast in practice (index footprint ~4.9 MiB vs
  ~20.2 MiB).
- Single-predicate equality borrows the posting bitmap without cloning in the
  executor; multi-predicate intersections start from a borrowed driver and
  allocate only the resulting intersection bitmap (#21).
- The planner uses **exact** posting statistics: `cardinality(value)` for
  `eq`, sum of distinct-value posting lengths capped at live rows for `in`,
  and sum of posting lengths of matching values for `range`.

### Planner trade-offs

- Predicate classification (`plan::classify`): single-column primary-key `eq`
  and full-primary-key composite `eq` use the primary hash index (estimate 1);
  `eq`/`in`/`range` on a bitmap-indexed column use the bitmap index with the
  exact estimates above; composite `eq` matching exactly a cluster index's
  hash columns uses the cluster index (estimate = `group_cardinality`);
  everything else (`neq`, non-indexed columns, non-matching composites) is
  residual with estimate = live row count.
- Indexed predicates are sorted by `(estimate, filter position)`. The driver
  is the smallest estimate; bitmaps are AND-ed in ascending estimate order and
  intersection stops early when empty. Residual predicates run last, only on
  surviving candidates (all live rows only when nothing is indexed).
- With a join, offset/limit are applied after probing; without a join, the
  executor stops scanning once `offset + limit` matches are found because
  candidates are already in ascending `RowId` order.
- The cluster index is a sorted structure (see below) but in v0.1.0 the
  planner only uses it for equality on its hash-column set; range predicates
  do not use cluster range iteration yet. This is documented as a limitation,
  not a silent claim.

### Copy-on-write structural sharing choice (columns 64-row chunks, 25% fallback)

- **Columns** (`ColumnData`) are `Vec<Arc<Chunk>>` with `LEAF_CHUNK_SIZE = 64`
  rows per leaf. Cloning copies chunk pointers; `set`/`push` copy at most one
  64-row leaf via `Arc::make_mut`. 64 rows was chosen to keep sparse random
  updates proportional to touched rows (a 1k-row update over 1M rows copies at
  most ~16 small leaves per touched column) while amortising allocation and
  pointer-vector overhead. The liveness `Bitset` stores `Arc<Vec<u64>>` with
  copy-on-write words.
- **Primary hash index** is a sharded `Arc<Vec<Option<Arc<HashMap>>>>` with
  ~32 entries/shard, so a sparse batch clones only touched shards.
- **Cluster index** replaced `BTreeMap`/`BTreeSet` with persistent chunked
  sorted arrays (`CLUSTER_LEAF = 16`, split at >32 entries), sharded by hash of
  the hash-key prefix, storing flat fixed-width key buffers plus row-id
  vectors. Cloning is O(shards) and updates copy one small leaf.
- **Batch fallback**: `Table::apply_batch_cow` uses the COW clone unless
  `batch.len() * 4 > live_rows` (more than 25% of live rows touched by
  operation count); then it takes `Table::deep_clone()` up front to unshare
  every chunk/shard/posting base and avoid repeated `Arc::make_mut` churn.
  Measured: 1k-row update on 1M rows allocates 5,481 KiB = 3.43% of the
  155 MiB table (target ≤ 5%).

## Consequences

- **Fast multi-predicate filtering**: bitmap intersections are word-parallel
  Roaring operations, and candidates iterate in ascending `RowId` order
  without sorting.
- **Compact memory**: measured 1M rows / 10k distinct values ≈ 4.9 MiB for the
  bitmap index; postings are shared across snapshots and modified via small
  deltas.
- **Range cost is O(distinct values) per indexed column** rather than
  O(log D + k) tree descent. For typical ad attributes (tens to thousands of
  distinct values) this is faster than maintaining a second sorted array, but
  a high-cardinality column (e.g. unique bid values) is a poor bitmap
  candidate: range queries over it touch many tiny postings. Callers choose
  which columns are bitmap-indexed.
- **Posting deltas trade update memory for query materialisation**: a query
  touching a modified posting pays one merge (`OnceLock`) per `Posting`
  instance; compactions bound delta size. Postings retain the `dirty` flag and
  `rebuild_sorted()` API for compatibility, but postings are always accurate
  and `rebuild_sorted` only clears the flag.
- **Copy-on-write fallback threshold is a heuristic** based on batch operation
  count, not distinct touched rows; it is conservative (deep clone is
  correct, just allocates more, and is only slower than COW for batches around
  the threshold). Updates remain all-or-nothing at the `Engine` level because
  they apply to a private clone.
- **Cluster index sorted iteration remains available** for Rust callers
  (`seek_group`, `range`, `scan_all`) and is used for hash-group equality;
  wiring it into filter ranges is future work.

## Alternatives considered

- **COW B+ tree for filter columns (earlier design `COW B+ tree`)**: supports ordered
  range/prefix scans and stores rows in sorted leaves. Rejected as the primary
  filter structure because conjunction filtering needs set intersection, not
  sorted traversal; bitmap intersection is much faster and simpler, and row
  values live columnar in the row store rather than duplicated in index
  leaves. The B+ tree idea survives only conceptually in the cluster index's
  sorted chunked array (fanout 16 chunks rather than pointer-linked nodes).
- **Keeping the sorted `(value, RowId)` range array alongside postings**:
  fast binary-search bounds, but duplicated storage (~12 MiB of the ~20.2 MiB
  footprint) and maintenance work on every update; removed in #15 after
  measurement showed posting union is faster and smaller.
- **Plain sorted vectors for everything / roaring only**: sorted vectors make
  updates O(n) per column; pure roaring postings without COW deltas would
  clone entire posting bitmaps on every shared-snapshot update. The chosen
  hybrid (roaring + COW base/delta) balances both.
- **Compile-time index selection (earlier design)**: rejected in favor of the runtime
  planner using exact statistics; see also ADR 0001 and
  [`docs/notes/earlier design.md`](../notes/earlier design.md).
- **Larger column chunks (e.g. 8192)**: fewer chunk pointers but more bytes
  copied per sparse update; 64 rows measured well under the 5% allocation
  target. Small enough chunks (e.g. 8) would magnify pointer-vector overhead.

## References

- `crates/memsieve-core/src/index/bitmap.rs`, `index/primary.rs`,
  `index/cluster.rs`, `column.rs`.
- `crates/memsieve-core/src/query/plan.rs`, `query/exec.rs`.
- `crates/memsieve-core/API.md` §Structural sharing and §BitmapIndex.
- `crates/memsieve-core/tests/alloc_sharing.rs`,
  `tests/structural_sharing.rs`.
