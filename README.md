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
# Common one-command targets
make build        # cargo build --workspace
make test         # cargo test --workspace + go test ./...
make fmt lint     # rustfmt/gofmt checks + clippy/go vet
make go-build     # go build ./...
make ci           # local CI: fmt, lint, header check, tests, ffi build

# FFI artifacts -> dist/include/memsieve.h, dist/lib/libmemsieve_ffi.{a,so,dylib}
make ffi-build
# Cross-compile Linux x86_64 from macOS (needs zig + cargo-zigbuild; see script):
make ffi-build TARGET=x86_64-unknown-linux-gnu

# Regenerate the committed C header after changing crates/memsieve-ffi:
make header       # requires: cargo install cbindgen --locked --version 0.29.4
make header-check # verify crates/memsieve-ffi/include/memsieve.h is up to date
```

The generated header is committed at `crates/memsieve-ffi/include/memsieve.h`
and copied to `dist/include/memsieve.h` by `scripts/build-ffi.sh`. `dist/` is
gitignored for binaries.

Toolchain: Rust stable, Go 1.22+, C toolchain (for cgo / linking the Rust static lib).
