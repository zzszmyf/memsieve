# ADR 0001: Lock-free reads over `ArcSwap` immutable snapshots

## Status

Accepted (implemented in #13–#15, shipped in v0.1.0).

## Context

memsieve is a single-writer, many-reader in-memory engine. The serving path
runs a query against a consistent point-in-time view of one or two tables
while a batch updater periodically inserts, updates and deletes rows. The
concurrency design must guarantee:

- queries never observe a partially applied batch (no torn reads across rows
  or across the local/remote tables of a join);
- reader latency is dominated by query work, not contention with writers or
  other readers;
- retired snapshot memory is reclaimed without stopping the world;
- the model is simple enough to reason about and to expose through a C ABI
  and Go HTTP service.

classic in-memory table engines solved the same problem with `version_manager`
(`version_manager.hpp`): a table or index holds a fixed-size array of version
slots (`max_ver_num`, typically 2). One writable version is created by the
single writer, frozen to read-only when complete, and readers switch their
local pointer to the latest read-only version between operations. When slots
run out, the manager overwrites the oldest read-only version under the
assumption that no reader still uses it; COW containers (`CowHashSet`,
`CowHashClusterSet`/`COW B+ tree`) let versions share structure to make this
affordable. The comments in `version_manager.hpp` explicitly note that the
slot bound trades safety (dropping a still-used old version) against memory
waste, and that readers must periodically refresh to the latest version.

## Decision

Use an `ArcSwap<Catalog>` in `memsieve-core::engine::Engine` and immutable
snapshots reusing copy-on-write table storage.

- **Snapshot object**: `Catalog` (aliased `Snapshot`) contains
  `generation: u64`, `tables: BTreeMap<String, Arc<TableSnapshot>>` and the
  shared `Arc<Dictionary>`. `TableSnapshot` wraps an immutable `Table`. Once
  published, no field is mutated.
- **Reader path**: `Engine::snapshot()` is `ArcSwap::load_full()` — an
  acquire load plus one `Arc` increment. No mutex, no atomic flag polling, no
  version-slot scan. A query resolves the local table (and optional join
  table) from that single pinned catalog, so all tables come from the same
  generation and remain alive until the query drops its `Arc<Catalog>`.
- **Writer path**: a `Mutex<()>` single-writer gate serializes mutations.
  Under the gate the writer loads the current catalog, clones it (cheap:
  `BTreeMap` of `Arc<TableSnapshot>` plus `Arc<Dictionary>`), builds the next
  table state copy-on-write (`Table::apply_batch_cow`, §6 of the design),
  increments `generation` by one, wraps the catalog in a new `Arc`, and
  commits with `ArcSwap::store` (release store). `create_table`,
  `replace_table`, `drop_table`, `apply_batch` and `load_ndjson_file` follow
  this pattern. Errors discard the private clone, so the published catalog
  and generation are unchanged.
- **Memory reclamation**: reference counting, not version slots. In-flight
  readers keep old catalogs and their shared chunks/shards/posting bases
  alive; when the last reader drops its `Arc`, the old catalog and any unshared
  storage are freed automatically. The engine keeps a
  `Mutex<Vec<Weak<Catalog>>>` registry of published catalogs for
  observability: `live_snapshots`, `stale_snapshots`, `Engine::gc()` (which
  only prunes dead weak entries) and the `memory_usage` /
  `unique_memory_usage` / `shared_memory_usage` accounting exposed through
  stats and Prometheus gauges.
- **Generation**: every successful publication bumps `generation` by exactly
  one; readers can report/compare the generation they saw. `applied_batches`
  counts successful batch publications separately.

## Consequences

- **Readers are lock-free and never blocked by writers or each other.** A
  writer prepares a complete new catalog off to the side; readers keep using
  the old one at full speed. There is no reader-writer lock convoy and no
  quiescence protocol.
- **No assumption about reader durations.** Unlike earlier design's bounded version
  slots, a slow reader (or an abandoned cgo query after a Go timeout) can pin
  an old snapshot for as long as it holds the `Arc`; correctness never
  depends on it refreshing. The trade-off is unbounded (in theory) snapshot
  memory growth if readers or abandoned workers pile up. In the Go service the
  bounded worker semaphore (`--max-concurrent-queries`) also bounds how many
  abandoned calls can exist.
- **Writer cost is bounded by copy-on-write structure.** Building a new
  catalog copies O(#tables) catalog entries plus only the touched leaf
  column chunks (64 rows), index shards and posting deltas; dense batches
  (>25% of live rows) fall back to a full deep clone. The writer gate is the
  only serialization point in the engine.
- **Memory accounting distinguishes shared vs unique bytes.** Operators can
  see when stale readers are holding memory (`shared_memory_usage`,
  `stale_snapshots`); once readers drop, shared bytes return to zero.
- **Weak-registry GC is bookkeeping only.** `gc()` does not free data; a
  retained `Arc` always owns its data. Tests exercise concurrent readers and
  writers to assert every query sees a single generation.
- **`ArcSwap::store`/`load_full` provide release/acquire ordering**, so the
  immutable catalog is fully constructed before any reader can observe it.

## Alternatives considered

- **`RwLock<Catalog>`**: simpler, but every query takes a shared lock; writer
  acquisition blocks new readers and cache-line contention on the lock word
  hurts p50/p99 on multi-core machines. Retired snapshots under the lock
  would also be freed in the writer's critical section.
- **Epoch-based reclamation / hazard pointers**: could reclaim with less
  reference-count traffic, but requires per-reader registration and
  quiescence management, and is hard to combine with a C ABI where foreign
  callers cannot participate in epochs. `Arc` is idiomatically safe across the
  FFI/Go boundary.
- **earlier design-style bounded version slot array**: fixed array with
  overwrite-oldest semantics. Rejected because it silently assumes readers
  finish within a version window and cannot safely coexist with Go cgo calls
  that are not cancellable (timed-out queries may still hold a snapshot).
  Dropping the oldest version while in use would be a use-after-free risk.
- **Double-buffered tables with a seqlock**: readers would retry on write;
  long queries starve under frequent batches and join consistency across two
  tables is harder. Immutable whole-catalog snapshots give atomicity across
  tables for free.

## References

- `crates/memsieve-core/src/engine.rs` — `Catalog`, `Engine`, publish/gc.
- `crates/memsieve-core/tests/engine.rs`, `tests/engine_batch.rs` — snapshot
  isolation, atomic publish, stale lifecycle.
- `~/Code/DATABASE/common/earlier design/version_manager.hpp` — earlier design MVCC
  version slots.
- [`docs/notes/earlier design.md`](../notes/earlier design.md).
