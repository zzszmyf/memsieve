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

## Building Go with cgo (Rust FFI prerequisites)

The Go packages link the staged Rust static archive via cgo:

- C header: `dist/include/memsieve.h`
- Static library: `dist/lib/libmemsieve_ffi.a` (default; linked statically so no
  runtime loader path is needed)

Build/stage the library before any `go build`/`go test`:

```sh
make ffi-build      # cargo build -p memsieve-ffi --release + stage dist/
make go-build       # go build ./...
make go-test        # go test -race ./... (depends on ffi-build)
```

The `#cgo` directives in `go/internal/msffi` point at
`${SRCDIR}/../../../dist/include` and `${SRCDIR}/../../../dist/lib/libmemsieve_ffi.a`.
To link a library and header staged elsewhere, set `MS_LIB_DIR` when staging
(`scripts/build-ffi.sh` copies the artifacts to `dist/`) or override the linker
flags for the build with Go's standard cgo environment, for example:

```sh
CGO_CFLAGS="-I/path/to/include" \
CGO_LDFLAGS="-L/path/to/lib /path/to/lib/libmemsieve_ffi.a" \
  go test ./...
```

`scripts/build-ffi.sh` can also cross-compile for `x86_64-unknown-linux-gnu`
(requires zig + cargo-zigbuild or Docker; see the script header). The shared
library (`libmemsieve_ffi.dylib`/`.so`) is staged for non-Go consumers; macOS
release builds set `strip = "none"` to avoid an ld string-pool alignment bug
when linking against the dylib.

HTTP service quickstart, endpoints and curl examples are documented in
[`docs/api.md`](docs/api.md).
