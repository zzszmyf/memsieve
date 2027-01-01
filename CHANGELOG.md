# Changelog

All notable changes to this project are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Added

- Binary columnar snapshot format (`MSNP` v1) for fast cold start (#28):
  `Engine::save_snapshot` / `Engine::load_snapshot`, FFI `ms_save_snapshot` /
  `ms_engine_new_from_snapshot` (`MS_ERR_SNAPSHOT = 12`), Go
  `SaveSnapshot` / `OpenSnapshot`, and server flags `--snapshot`,
  `--save-snapshot`, `--save-snapshot-only` (plus env vars). Streams raw
  column chunks, liveness/free list, primary shards, cluster chunks and
  roaring bitmap postings with a CRC32 footer, schema fingerprint and
  version/endianness validation.

## [0.1.0] - 2027-01-01

Initial release: in-memory table engine with a Rust core, C ABI, Go cgo
binding and Go HTTP/JSON service.

### Added

- **Core data model and storage**
  - Typed column schema (`u32`, `u64`, `i64`, `f64` total order, `bool`,
    interned `tag32`) with builder, JSON (de)serialization, validation and
    primary/cluster/bitmap key declarations (#3).
  - Columnar SoA row store with dense `RowId`s, copy-on-write liveness bitset,
    LIFO free list, structured store errors and invariant checks (#4).
  - `WriteBatch` upsert/delete apply, NDJSON loader (streaming low-level and
    engine-level all-or-nothing), deterministic SplitMix64 dataset generator
    and `memsieve-gen` example (#5).
- **Indexes**
  - Sharded copy-on-write primary hash index over fixed-width sortable
    composite key encodings, with inline keys up to 32 bytes and
    allocation-free lookups up to 64 bytes (#6, #15).
  - Cluster sorted index over `(hash key, cluster key)` with optional reversed
    cluster order, group seeking, group ranges and global scans; persistent
    chunked sorted arrays replacing B+ tree internals (#7, #15).
  - Roaring bitmap index per declared column with copy-on-write postings
    (immutable base + lazy delta), exact cardinality/range estimates and
    ~4.9 MiB footprint for 1M rows / 10k distinct values (#8, #15).
- **Query engine**
  - Predicate model and compiled row evaluation for `eq`, `neq`, `in`,
    `range` and composite-key equality with typed literals and Tag32
    dictionary resolution (#9).
  - Foreign-key lookup join against the remote primary hash index with
    `inner`/`left` semantics, remote filters and projection of `null` for
    unmatched/filtered remote rows (#10).
  - Cost-based planner choosing driver predicate and intersection order from
    exact estimates, residual filtering, limit pushdown without joins and
    explain JSON output (#11).
  - Naive scan oracle, proptest differential suites, golden JSON fixtures,
    index/store invariant checks (#12).
- **Snapshots and incremental updates**
  - Immutable `Catalog`/`Snapshot` (generation, tables, shared dictionary) with
    lock-free `ArcSwap` reads, single-writer gate, atomic publish, stale
    snapshot tracking and `gc()` registry pruning (#13).
  - Atomic incremental `Engine::apply_batch` with stats, all-or-nothing error
    semantics and stale snapshot lifecycle (#14).
  - Copy-on-write structural sharing: 64-row column leaf chunks, sharded
    primary/cluster indexes, COW bitmap posting deltas, 25% deep-clone
    fallback, shared/unique memory accounting; 1k-row update on 1M rows
    allocates 3.43% of table size (#15).
- **C ABI and Go service**
  - Stable C ABI (`cdylib` + `staticlib`): engine handle, `ms_error_code`
    (MS_OK..MS_ERR_INTERNAL), thread-local last error, JSON query/batch/stats,
    ownership rules, UTF-8/null validation, `catch_unwind` panic containment
    and `ms_version` (#16).
  - Go cgo binding package `go/internal/msffi` with error-code mapping,
    raw-JSON preserving query response, concurrency-safe engine handle and
    `ErrClosed` after close (#17).
  - Go HTTP service `go/cmd/memsieve-server`: `POST /v1/query`,
    `POST /v1/tables`, `POST /v1/tables/{table}/rows`,
    `GET /v1/tables/{table}/stats`, `/healthz`, `/metrics`, pprof; flags/env
    config, schema-file and data-dir startup loading, structured JSON access
    logs, graceful shutdown (#18).
  - Hardening: request body size caps, `limit` caps, validation, worker
    semaphore load shedding (`429` + `Retry-After`), query response deadlines
    (`504`) for uncancellable cgo calls, panic recovery, optional gzip and
    Prometheus metrics (#19).
- **Hot-path query optimizations**
  - Streaming lookup-join probes (`JoinProbe` with reusable key scratch) and
    offset/limit pushdown through joins: `join/inner` core median 208.3 µs →
    35.2 µs (#21).
  - Zero-copy driver iteration (borrowed posting list, no bitmap clone for
    single equality), single-row primary-key fast path without bitmap
    allocation, and lazy `BitmapIndex::range_iter` k-way merge for limited
    range-driver queries (#21).
  - Per-thread `QueryScratch` reuse in the default `execute` path, avoiding
    per-query candidate/result-vector allocation (#21).
  - `PrimaryIndex::get_single` zero-allocation single-column key lookup used by
    the PK fast path and single-column join probes (#21).
  - Pre-sized JSON result serialization (`serde_json::to_writer` into a
    capacity-estimated buffer) and JSON-path benchmarks; measured Rust JSON
    overhead is 0.4–2.1 µs per query (<1% of HTTP latency), so a binary FFI
    wire was deferred (#21).
  - Net measured effect (criterion, 1M rows): bitmap range 610.4 µs → 4.06 µs;
    2/4/8-predicate conjunctions 14.9/23.7/24.3 µs → 10.5/13.3/14.2 µs;
    `join/inner` 201.9 µs → 25.7 µs; bitmap `eq` 2.5–5.7 µs → 1.6–2.3 µs;
    PK `eq` 0.58 µs → 0.39 µs (#21).
- **Benchmarks and tooling**
  - Criterion benchmark suite for core query/update paths, Go `memsieve-loadgen`
    with HDR-histogram p50/p90/p99/p999 percentiles, `scripts/loadgen.sh` /
    `make loadgen` orchestration, committed baseline/regression checker, and
    CI benchmark regression smoke (#20).
  - `docs/benchmarks.md` with methodology, baseline results, targets-vs-measured
    status and optimization log (#20, #21).
  - Makefile targets, FFI build/stage script (`scripts/build-ffi.sh`, cross
    compile support), C smoke test, cbindgen header generation/check (#2).
  - GitHub Actions CI: Rust fmt/clippy/test and Go build/vet/race-test plus C
    ABI smoke on macOS arm64 and Linux x86_64, header freshness check (#1).
- **Examples and documentation**
  - Sample schema, NDJSON data, query/join/batch JSON under `examples/`.
  - `docs/design.md` finalized against the implementation, `docs/api.md`
    complete reference (C ABI, Go binding, JSON formats, HTTP semantics,
    limits, metrics).
  - ADRs: 0001 snapshot/MVCC, 0002 bitmap filtering and structural sharing,
    0003 Rust core + Go service, 0004 FFI JSON wire.
  - `docs/notes/earlier design.md`: what was borrowed from classic in-memory table engines and
    what was deliberately dropped.
  - `README.md` quickstart, `docs/benchmarks.md`, this `CHANGELOG.md` (#22).

### Changed

- ci: use `macos-latest` runner and cache Go modules/build cache via
  `actions/cache` (#1).
- Go HTTP service exposes `format: "arrays"` as a reshaping of core
  `format: "rows"` and records schema index metadata for stats responses
  (#18).

### Fixed

- core: drop unused binding in primary index rebuild to satisfy clippy.
- test(core): track golden NDJSON fixtures despite the global `*.ndjson`
  ignore rule.

### Notes

- No persistence/WAL, replication, authentication, general SQL optimizer or
  observer callbacks in v0.1.0; see `docs/design.md` §11 for limitations.
- The committed Go binary `go/memsieve-server` is a build artifact tracked in
  git; prefer building to `go/bin/memsieve-server` as documented in the
  README and do not rely on or overwrite the tracked file.

[Unreleased]: https://github.com/zzszmyf/memsieve/compare/v0.1.0...HEAD
[0.1.0]: https://github.com/zzszmyf/memsieve/releases/tag/v0.1.0
