# memsieve

**Microsecond-level in-memory table engine for multi-attribute filtering, joins and incremental updates.**

`memsieve` is inspired by classic in-memory table engines (in-memory
tables with multiple indexes, snapshots and change observation), reimagined with
a modern Rust core and a Go service layer:

- **Rust core** (`crates/memsieve-core`) — typed columnar tables, multiple
  indexes (primary hash, cluster-sorted, roaring bitmap), conjunction filters,
  hash-lookup joins, and copy-on-write snapshots for lock-free reads.
- **Rust FFI** (`crates/memsieve-ffi`) — stable C ABI (`cdylib` + `staticlib`)
  so the engine can be embedded into any language.
- **Go service** (`go/`) — HTTP/JSON API and operations-friendly server that
  links the Rust core via cgo.

Target workload: ad-serving / targeting style queries — millions of rows kept
hot in memory, per-request filtering by several attributes, an optional lookup
join against a dimension table, and periodic batch updates that never block
readers — with p50 in tens of microseconds and p99 under a millisecond.

See [`docs/design.md`](docs/design.md) for the architecture, data model, query
execution strategy, snapshot/update model and performance targets.

## Status

Bootstrapped. Work is tracked in [issues](https://github.com/zzszmyf/memsieve/issues).

## Repository layout

```
crates/
  memsieve-core/   Rust library: schema, storage, indexes, query, snapshots
  memsieve-ffi/    C ABI wrapper (cdylib + staticlib)
go/
  cmd/memsieve-server/  Go HTTP service (cgo -> libmemsieve_ffi)
docs/              design document, ADRs
scripts/           dev / bench / loadgen scripts
```

## Quickstart (dev)

```sh
# Rust workspace
cargo build
cargo test

# Go service
cd go && go build ./...
```

Toolchain: Rust stable, Go 1.22+, C toolchain (for cgo / linking the Rust static lib).
